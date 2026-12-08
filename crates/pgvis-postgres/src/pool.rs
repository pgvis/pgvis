//! Bounded backend admission, deadlines and optional AIMD resizing.
//! The raw deadpool ceiling is never raised above the configured size.

use crate::Checkout;
use deadpool_postgres::Pool;
use pgvis_core::backend::{ExecContext, PoolMetrics, PoolStatus, QueryResult};
use pgvis_core::config::{AdaptivePoolConfig, PoolConfig};
use pgvis_core::error::Error;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Counters {
    checkout_attempts: AtomicU64,
    checkout_errors: AtomicU64,
    checkout_rejected: AtomicU64,
    checkout_duration_us: AtomicU64,
    queries: AtomicU64,
    query_errors: AtomicU64,
    query_cancelled: AtomicU64,
    query_duration_us: AtomicU64,
    adaptive_increases: AtomicU64,
    adaptive_decreases: AtomicU64,
}

struct Adaptive {
    config: AdaptivePoolConfig,
    limit: usize,
    last: Instant,
    last_obs: Instant,
    total_obs: u64,
    slow_obs: u64,
    hard_error: bool,
    demand: bool,
    success: bool,
}

impl Adaptive {
    #[cfg(test)]
    fn observe(
        &mut self,
        now: Instant,
        hard_max: usize,
        slow: bool,
        demand: bool,
        success: bool,
    ) -> Option<usize> {
        self.observe_weighted(now, hard_max, slow, false, demand, success)
    }

    fn observe_weighted(
        &mut self,
        now: Instant,
        hard_max: usize,
        slow: bool,
        hard_error: bool,
        demand: bool,
        success: bool,
    ) -> Option<usize> {
        let interval = Duration::from_millis(self.config.adjustment_interval_ms);
        // Discard stale counters from an earlier burst if no observations
        // arrived for a full adjustment interval.
        if now.duration_since(self.last_obs) >= interval {
            self.total_obs = 0;
            self.slow_obs = 0;
            self.hard_error = false;
            self.demand = false;
            self.success = false;
        }
        self.last_obs = now;
        self.total_obs = self.total_obs.saturating_add(1);
        if slow {
            self.slow_obs = self.slow_obs.saturating_add(1);
        }
        self.hard_error |= hard_error;
        self.demand |= demand;
        self.success |= success;
        if now.duration_since(self.last) < interval {
            return None;
        }
        // Require either a backend/checkout error or sustained slowness (>=25%
        // of observations in the window) so a single slow query cannot halve
        // the pool for everyone else.
        let congested =
            self.hard_error || (self.slow_obs > 0 && self.slow_obs.saturating_mul(4) >= self.total_obs);
        let next = if congested {
            (self.limit / 2).max(self.config.min_size)
        } else if self.demand && self.success {
            self.limit.saturating_add(1).min(hard_max)
        } else {
            self.limit
        };
        self.last = now;
        self.total_obs = 0;
        self.slow_obs = 0;
        self.hard_error = false;
        self.demand = false;
        self.success = false;
        let changed = next != self.limit;
        self.limit = next;
        changed.then_some(next)
    }
}

struct Inner {
    config: PoolConfig,
    retired: tokio_util::sync::CancellationToken,
    waiting: AtomicUsize,
    counters: Counters,
    adaptive: Mutex<Option<Adaptive>>,
}

#[derive(Clone)]
pub(crate) struct ManagedPool {
    pub(crate) raw: Pool,
    inner: Arc<Inner>,
}

impl ManagedPool {
    pub(crate) fn new(dsn: &str, config: &PoolConfig) -> Result<Self, Error> {
        Self::from_raw(crate::create_pool(dsn, config)?, config)
    }

    pub(crate) fn from_config(
        pg: tokio_postgres::Config,
        config: &PoolConfig,
    ) -> Result<Self, Error> {
        Self::from_raw(crate::create_pool_config(pg, config)?, config)
    }

    fn from_raw(raw: Pool, config: &PoolConfig) -> Result<Self, Error> {
        if config.size == 0 || config.max_waiters == 0 {
            return Err(Error::Introspection(
                "pool size and max_waiters must be positive".into(),
            ));
        }
        if let Some(adaptive) = &config.adaptive
            && (adaptive.min_size == 0
                || adaptive.min_size > config.size as usize
                || adaptive.target_query_time_ms == 0
                || adaptive.adjustment_interval_ms == 0
                || config.timeout_ms == 0
                || config.query_timeout_ms == 0)
        {
            return Err(Error::Introspection("adaptive pool requires positive deadlines/interval/target and min_size within size".into()));
        }
        let adaptive = config.adaptive.clone().map(|config| {
            raw.resize(config.min_size);
            let now = Instant::now();
            Adaptive {
                limit: config.min_size,
                config,
                last: now,
                last_obs: now,
                total_obs: 0,
                slow_obs: 0,
                hard_error: false,
                demand: false,
                success: false,
            }
        });
        Ok(Self {
            raw,
            inner: Arc::new(Inner {
                config: config.clone(),
                retired: tokio_util::sync::CancellationToken::new(),
                waiting: AtomicUsize::new(0),
                counters: Counters::default(),
                adaptive: Mutex::new(adaptive),
            }),
        })
    }

    pub(crate) async fn checkout(&self) -> Result<Checkout, Error> {
        let counters = &self.inner.counters;
        counters.checkout_attempts.fetch_add(1, Relaxed);
        if self
            .inner
            .waiting
            .fetch_update(Relaxed, Relaxed, |n| {
                (n < self.inner.config.max_waiters).then_some(n + 1)
            })
            .is_err()
        {
            counters.checkout_rejected.fetch_add(1, Relaxed);
            return Err(Error::Introspection(
                "database checkout queue is full".into(),
            ));
        }
        let waiting = Waiting(&self.inner, Instant::now());
        let demand = if self.inner.config.adaptive.is_some() {
            let status = self.raw.status();
            status.available == 0 && status.size >= status.max_size
        } else {
            false
        };
        let get = async {
            tokio::select! {
                biased;
                _ = self.inner.retired.cancelled() => Err(Error::Introspection("reader pool retired".into())),
                result = Checkout::get(&self.raw) => {
                    // A stale topology snapshot must not return a newly acquired
                    // connection after retirement, even when both futures were ready.
                    if self.inner.retired.is_cancelled() {
                        drop(result);
                        Err(Error::Introspection("reader pool retired".into()))
                    } else { result }
                }
            }
        };
        // A single overall checkout deadline, not one full timeout per phase.
        let result = if self.inner.config.timeout_ms == 0 {
            get.await
        } else {
            tokio::time::timeout(Duration::from_millis(self.inner.config.timeout_ms), get)
                .await
                .unwrap_or_else(|_| {
                    Err(Error::Introspection(
                        "database checkout deadline exceeded".into(),
                    ))
                })
        };
        drop(waiting);
        if result.is_err() {
            counters.checkout_errors.fetch_add(1, Relaxed);
        }
        self.feedback(result.is_err(), result.is_err(), demand, false);
        result
    }

    pub(crate) async fn introspect(
        &self,
        cfg: &pgvis_core::backend::IntrospectConfig,
    ) -> Result<pgvis_core::SchemaCache, Error> {
        let checkout = self.checkout().await?;
        let cancel = checkout.client().cancel_token();
        let query = checkout.introspect(cfg);
        if self.inner.config.query_timeout_ms == 0 {
            query.await
        } else {
            tokio::time::timeout(
                Duration::from_millis(self.inner.config.query_timeout_ms),
                query,
            )
            .await
            .unwrap_or_else(|_| {
                spawn_cancel_query(cancel);
                Err(Error::Introspection(
                    "schema introspection deadline exceeded".into(),
                ))
            })
        }
    }

    pub(crate) async fn execute(
        &self,
        checkout: Checkout,
        ctx: &ExecContext,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult, Error> {
        self.execute_mode(checkout, ctx, sql, params, crate::execute::ReadMode::Writer)
            .await
    }

    pub(crate) async fn execute_mode(
        &self,
        checkout: Checkout,
        ctx: &ExecContext,
        sql: &str,
        params: &[Value],
        mode: crate::execute::ReadMode,
    ) -> Result<QueryResult, Error> {
        let mut running = Running {
            pool: self,
            started: Instant::now(),
            completed: false,
            success: false,
        };
        let cancel = checkout.client().cancel_token();
        let query = checkout.execute(ctx, sql, params, mode);
        let deadline_ms = self.inner.config.query_timeout_ms;
        let result = if deadline_ms == 0 {
            query.await
        } else {
            let ms = deadline_ms.max(
                ctx.statement_timeout
                    .map_or(0, |ms| ms.saturating_add(1000)),
            );
            tokio::time::timeout(Duration::from_millis(ms), query)
                .await
                .unwrap_or_else(|_| {
                    spawn_cancel_query(cancel);
                    Err(Error::Execution {
                        message:
                            "database request deadline exceeded; execution outcome is uncertain"
                                .into(),
                        db_code: Some("57014".into()),
                        detail: None,
                        hint: None,
                    })
                })
        };
        running.completed = true;
        running.success = result.is_ok();
        if result.is_err() {
            self.inner.counters.query_errors.fetch_add(1, Relaxed);
        }
        if matches!(&result, Err(Error::Execution { db_code: Some(code), .. }) if code.starts_with("08") || code.starts_with("53") || code.starts_with("57"))
        {
            self.feedback(true, true, false, false);
        }
        // Never retry here: a lost COMMIT acknowledgement can hide a write.
        result
    }

    fn feedback(&self, slow: bool, hard_error: bool, demand: bool, success: bool) {
        if self.inner.config.adaptive.is_none() {
            return;
        }
        let mut adaptive = self
            .inner
            .adaptive
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.inner.retired.is_cancelled() {
            return;
        }
        if let Some(state) = adaptive.as_mut() {
            let old = state.limit;
            if let Some(next) = state.observe_weighted(
                Instant::now(),
                self.inner.config.size as usize,
                slow,
                hard_error,
                demand,
                success,
            ) {
                self.raw.resize(next);
                if next > old {
                    self.inner.counters.adaptive_increases.fetch_add(1, Relaxed);
                } else {
                    self.inner.counters.adaptive_decreases.fetch_add(1, Relaxed);
                }
            }
        }
    }

    pub(crate) fn retire(&self) {
        // Serialize against AIMD resize so feedback cannot reopen admission.
        let _adaptive = self
            .inner
            .adaptive
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.inner.retired.cancel();
        self.raw.close();
    }

    pub(crate) fn drained(&self) -> bool {
        self.raw.status().size == 0 && self.inner.waiting.load(Relaxed) == 0
    }

    pub(crate) fn status(&self) -> PoolStatus {
        let s = self.raw.status();
        let c = &self.inner.counters;
        PoolStatus {
            max_size: s.max_size,
            hard_max_size: self.inner.config.size as usize,
            size: s.size,
            available: s.available,
            waiting: self.inner.waiting.load(Relaxed),
            metrics: PoolMetrics {
                checkout_attempts: c.checkout_attempts.load(Relaxed),
                checkout_errors: c.checkout_errors.load(Relaxed),
                checkout_rejected: c.checkout_rejected.load(Relaxed),
                checkout_duration_us: c.checkout_duration_us.load(Relaxed),
                queries: c.queries.load(Relaxed),
                query_errors: c.query_errors.load(Relaxed),
                query_cancelled: c.query_cancelled.load(Relaxed),
                query_duration_us: c.query_duration_us.load(Relaxed),
                adaptive_increases: c.adaptive_increases.load(Relaxed),
                adaptive_decreases: c.adaptive_decreases.load(Relaxed),
            },
        }
    }
}

struct Waiting<'a>(&'a Inner, Instant);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Relaxed);
        self.0
            .counters
            .checkout_duration_us
            .fetch_add(micros(self.1.elapsed()), Relaxed);
    }
}

struct Running<'a> {
    pool: &'a ManagedPool,
    started: Instant,
    completed: bool,
    success: bool,
}
impl Drop for Running<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        let counters = &self.pool.inner.counters;
        counters.queries.fetch_add(1, Relaxed);
        counters
            .query_duration_us
            .fetch_add(micros(elapsed), Relaxed);
        if !self.completed {
            counters.query_cancelled.fetch_add(1, Relaxed);
        }
        if let Some(adaptive) = &self.pool.inner.config.adaptive {
            let slow = elapsed > Duration::from_millis(adaptive.target_query_time_ms);
            self.pool.feedback(
                slow,
                false,
                self.pool.inner.waiting.load(Relaxed) > 0,
                self.success,
            );
        }
    }
}

/// Best-effort asynchronous Postgres `CancelRequest` when a client-side deadline
/// expires, so CPU/lock-heavy backend queries terminate instead of running on.
fn spawn_cancel_query(cancel: tokio_postgres::CancelToken) {
    tokio::spawn(async move {
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            cancel.cancel_query(crate::tls_connector()),
        )
        .await;
    });
}

fn micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn retirement_cancels_pending_connect_and_stale_clones_cannot_dial() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let pool = ManagedPool::new(
            &format!("host=127.0.0.1 port={port} user=probe dbname=probe sslmode=disable"),
            &PoolConfig {
                size: 1,
                timeout_ms: 10000,
                ..Default::default()
            },
        )
        .unwrap();
        let stale = pool.clone();
        let pending = tokio::spawn(async move { stale.checkout().await });
        let (mut socket, _) = listener.accept().await.unwrap();
        pool.retire();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), pending)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(pool.checkout().await.is_err());
        assert!(pool.drained());
        // The cancelled handshake closes its socket; no new dial from stale clones.
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), socket.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    #[test]
    fn aimd_grows_under_demand_backs_off_and_never_exceeds_its_bounds() {
        let now = Instant::now();
        let mut a = Adaptive {
            config: AdaptivePoolConfig {
                min_size: 1,
                adjustment_interval_ms: 100,
                ..Default::default()
            },
            limit: 1,
            last: now,
            last_obs: now,
            total_obs: 0,
            slow_obs: 0,
            hard_error: false,
            demand: false,
            success: false,
        };
        assert_eq!(a.observe(now, 3, false, true, true), None);
        assert_eq!(
            a.observe(now + Duration::from_millis(100), 3, false, true, true),
            Some(2)
        );
        assert_eq!(
            a.observe(now + Duration::from_millis(200), 3, false, true, true),
            Some(3)
        );
        assert_eq!(
            a.observe(now + Duration::from_millis(300), 3, false, true, true),
            None
        );
        assert_eq!(
            a.observe(now + Duration::from_millis(400), 3, true, true, true),
            Some(1)
        );
        assert_eq!(
            a.observe(now + Duration::from_millis(500), 3, true, true, false),
            None
        );
        assert_eq!(
            a.observe(now + Duration::from_millis(600), 3, false, false, true),
            None
        );
    }
}
