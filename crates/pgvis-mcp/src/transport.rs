//! Transport builders for the pgvis MCP server.
//!
//! Provides ready-to-use functions that wire [`McpServer`](crate::McpServer)
//! to MCP transports provided by the `rmcp` crate.
//!
//! ## Stdio Transport (Claude Desktop / CLI agents)
//!
//! ```rust,no_run
//! # use std::sync::Arc;
//! # use arc_swap::ArcSwap;
//! # use pgvis_core::{Config, SchemaCache, Backend, dialect::POSTGRES};
//! use pgvis_mcp::{McpServer, transport::serve_stdio};
//!
//! # async fn example(backend: Arc<dyn Backend>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//! # let cache = Arc::new(ArcSwap::new(Arc::new(SchemaCache::default())));
//! # let config = Arc::new(Config::default());
//! # let dialect = Arc::new(POSTGRES.clone());
//! let server = McpServer::new(cache, config, dialect, backend);
//! serve_stdio(server).await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Streamable HTTP Transport (hosted deployments)
//!
//! ```rust,no_run
//! # use std::sync::Arc;
//! # use arc_swap::ArcSwap;
//! # use pgvis_core::{Config, SchemaCache, Backend, dialect::POSTGRES};
//! use pgvis_mcp::{McpServer, transport::streamable_http_service};
//!
//! # fn example(backend: Arc<dyn Backend>) {
//! # let cache = Arc::new(ArcSwap::new(Arc::new(SchemaCache::default())));
//! # let config = Arc::new(Config::default());
//! # let dialect = Arc::new(POSTGRES.clone());
//! let server = McpServer::new(cache, config, dialect, backend);
//! let mcp_service = streamable_http_service(server);
//! // Mount `mcp_service` at e.g. `/mcp` alongside your REST routes
//! # }
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::Stream;
use pgvis_core::config::McpConfig;
use rmcp::model::{ClientJsonRpcMessage, ServerJsonRpcMessage};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService,
    session::{
        EventStore, RestoreOutcome, SessionId, SessionManager,
        local::{LocalSessionManager, LocalSessionManagerError},
    },
};
use rmcp::transport::common::server_side_http::ServerSseMessage;
use tokio_util::sync::CancellationToken;

use crate::McpServer;

/// Default maximum HTTP request body size for MCP JSON-RPC payloads (2 MiB).
const MCP_MAX_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

/// Error returned by [`BoundedSessionManager`].
#[derive(Debug)]
pub enum BoundedSessionManagerError {
    /// Underlying `LocalSessionManager` error.
    Inner(LocalSessionManagerError),
    /// Active session cap (`McpConfig::max_sessions`) reached.
    MaxSessionsReached(usize),
}

/// How a refused session reads in the transport's error body. The HTTP layer
/// matches on it to answer `503` instead of the transport's blanket `500`.
pub const SESSION_LIMIT_MESSAGE: &str = "maximum active MCP sessions";

impl std::fmt::Display for BoundedSessionManagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Inner(e) => write!(f, "{e}"),
            Self::MaxSessionsReached(cap) => {
                write!(f, "{SESSION_LIMIT_MESSAGE} ({cap}) exceeded")
            }
        }
    }
}

impl std::error::Error for BoundedSessionManagerError {}

impl From<LocalSessionManagerError> for BoundedSessionManagerError {
    fn from(e: LocalSessionManagerError) -> Self {
        Self::Inner(e)
    }
}

/// Session manager wrapping [`LocalSessionManager`] with an active session cap
/// and idle-session eviction so unclosed/abandoned Streamable HTTP sessions
/// cannot exhaust server memory or file descriptors.
pub struct BoundedSessionManager {
    inner: LocalSessionManager,
    max_sessions: usize,
    idle_timeout: Option<Duration>,
    last_activity: std::sync::Mutex<HashMap<SessionId, Instant>>,
    /// Held from the capacity check until the session exists, so concurrent
    /// requests cannot all take the last slot.
    admission: tokio::sync::Mutex<()>,
}

impl BoundedSessionManager {
    /// Create a bounded session manager with `max_sessions` (`0` = unlimited)
    /// and `idle_timeout_secs` (`0` = no idle sweep).
    pub fn new(max_sessions: usize, idle_timeout_secs: u64) -> Self {
        let mut inner = LocalSessionManager::default();
        let idle_timeout = (idle_timeout_secs > 0).then(|| Duration::from_secs(idle_timeout_secs));
        inner.session_config.keep_alive = idle_timeout;
        Self {
            inner,
            max_sessions,
            idle_timeout,
            last_activity: std::sync::Mutex::new(HashMap::new()),
            admission: tokio::sync::Mutex::new(()),
        }
    }

    fn touch(&self, id: &SessionId) {
        let mut map = self
            .last_activity
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.insert(id.clone(), Instant::now());
    }

    /// Evict sessions that have exceeded `idle_timeout`, closing their workers
    /// and freeing entries in `LocalSessionManager.sessions`.
    async fn sweep_idle(&self) {
        let Some(timeout) = self.idle_timeout else {
            return;
        };
        let now = Instant::now();
        let expired: Vec<SessionId> = {
            let mut map = self
                .last_activity
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut stale = Vec::new();
            map.retain(|id, last| {
                if now.duration_since(*last) >= timeout {
                    stale.push(id.clone());
                    false
                } else {
                    true
                }
            });
            stale
        };
        for id in expired {
            let _ = self.inner.close_session(&id).await;
        }
    }
}

impl SessionManager for BoundedSessionManager {
    type Error = BoundedSessionManagerError;
    type Transport = <LocalSessionManager as SessionManager>::Transport;

    async fn create_session(&self) -> Result<(SessionId, Self::Transport), Self::Error> {
        let _admission = self.admission.lock().await;
        self.sweep_idle().await;
        if self.max_sessions > 0 {
            let active = self.inner.sessions.read().await.len();
            if active >= self.max_sessions {
                return Err(BoundedSessionManagerError::MaxSessionsReached(
                    self.max_sessions,
                ));
            }
        }
        let (id, transport) = self.inner.create_session().await?;
        self.touch(&id);
        Ok((id, transport))
    }

    async fn initialize_session(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<ServerJsonRpcMessage, Self::Error> {
        self.touch(id);
        Ok(self.inner.initialize_session(id, message).await?)
    }

    async fn has_session(&self, id: &SessionId) -> Result<bool, Self::Error> {
        let present = self.inner.has_session(id).await?;
        if present {
            self.touch(id);
        }
        Ok(present)
    }

    async fn close_session(&self, id: &SessionId) -> Result<(), Self::Error> {
        self.last_activity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        Ok(self.inner.close_session(id).await?)
    }

    async fn create_stream(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.touch(id);
        Ok(self.inner.create_stream(id, message).await?)
    }

    async fn accept_message(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<(), Self::Error> {
        self.touch(id);
        Ok(self.inner.accept_message(id, message).await?)
    }

    async fn create_standalone_stream(
        &self,
        id: &SessionId,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.touch(id);
        Ok(self.inner.create_standalone_stream(id).await?)
    }

    async fn resume(
        &self,
        id: &SessionId,
        last_event_id: String,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.touch(id);
        Ok(self.inner.resume(id, last_event_id).await?)
    }

    async fn restore_session(
        &self,
        id: SessionId,
    ) -> Result<RestoreOutcome<Self::Transport>, Self::Error> {
        let _admission = self.admission.lock().await;
        self.sweep_idle().await;
        if self.max_sessions > 0 {
            let active = self.inner.sessions.read().await.len();
            if active >= self.max_sessions {
                return Err(BoundedSessionManagerError::MaxSessionsReached(
                    self.max_sessions,
                ));
            }
        }
        let outcome = self.inner.restore_session(id.clone()).await?;
        if !matches!(outcome, RestoreOutcome::NotSupported) {
            self.touch(&id);
        }
        Ok(outcome)
    }

    fn event_store(&self) -> Option<Arc<dyn EventStore>> {
        self.inner.event_store()
    }
}

/// Start the MCP server over stdio (stdin/stdout).
///
/// Blocks until the transport closes (client disconnects, EOF on stdin, broken
/// pipe on stdout), or a shutdown signal arrives (SIGINT / Ctrl-C, and on Unix
/// also SIGTERM). On signal, the rmcp service is gracefully cancelled so any
/// in-flight tool call has a chance to finish writing its response before the
/// process exits.
///
/// Typically called from the `pgvis mcp` CLI subcommand.
///
/// Reading stdin parks a blocking thread that outlives this call while the
/// client keeps the pipe open. A tokio runtime waits for that thread when it
/// is dropped, so after a signal either exit the process or shut the runtime
/// down with `Runtime::shutdown_background()`, as the CLI does; under
/// `#[tokio::main]` the process would otherwise hang until stdin closes.
///
/// # Errors
///
/// Returns an error if the MCP initialization handshake fails. Transport-level
/// I/O errors (including broken-pipe when the client dies mid-response) are
/// treated as a clean shutdown — they are how stdio MCP normally terminates.
pub async fn serve_stdio(server: McpServer) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let transport = rmcp::transport::io::stdio();

    // One signal listener for the whole session: a signal that arrived between
    // two separate listeners (after `initialize`, before the next one was
    // registered) would be lost, and the server would keep running.
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    // Race the initialize handshake against a shutdown signal. Without this,
    // a SIGINT/SIGTERM arriving before the client sends `initialize` (e.g.
    // because the user pressed Ctrl-C right after launch) would hit the
    // process's default signal disposition — which kills it abruptly.
    let service = tokio::select! {
        // Polled first, so the signal handlers are installed before any I/O.
        biased;
        reason = &mut shutdown => {
            tracing::info!(reason = %reason, "MCP stdio server shut down before initialize");
            return Ok(());
        }
        served = rmcp::serve_server(server, transport) => served?,
    };

    // On a signal, cancel the service: the rmcp event loop finishes the
    // current message, then `waiting()` returns Ok(QuitReason::Cancelled).
    let cancel = service.cancellation_token();
    let waiting = service.waiting();
    tokio::pin!(waiting);
    let quit_reason = tokio::select! {
        quit = &mut waiting => quit?,
        reason = &mut shutdown => {
            tracing::info!(reason = %reason, "shutting down MCP stdio server");
            cancel.cancel();
            waiting.await?
        }
    };
    tracing::info!(?quit_reason, "MCP stdio server stopped");

    Ok(())
}

/// Resolve when the process should shut down: SIGINT (Ctrl-C) on all platforms,
/// or SIGTERM on Unix. Returns the name of the signal that fired so the caller
/// can log it.
async fn shutdown_signal() -> &'static str {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    };

    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        // If we can't install SIGTERM, just wait on Ctrl-C — better than
        // failing to start the server.
        let Ok(mut term) = signal(SignalKind::terminate()) else {
            return ctrl_c.await;
        };
        tokio::select! {
            name = ctrl_c => name,
            _ = term.recv() => "SIGTERM",
        }
    }

    #[cfg(not(unix))]
    {
        ctrl_c.await
    }
}

/// Create a tower `Service` that serves MCP over the Streamable HTTP transport.
///
/// The returned service handles the MCP JSON-RPC protocol over HTTP POST/GET
/// with SSE streaming. Mount it at a path (e.g., `/mcp`) using axum or any
/// tower-compatible router.
///
/// Uses a [`LocalSessionManager`] for in-process session management with
/// sensible defaults. Each incoming session spawns a new handler backed by
/// a clone of the provided [`McpServer`].
///
/// # Example
///
/// ```rust,no_run
/// use axum::Router;
/// # use std::sync::Arc;
/// # use arc_swap::ArcSwap;
/// # use pgvis_core::{Config, SchemaCache, Backend, dialect::POSTGRES};
/// # use pgvis_mcp::{McpServer, transport::streamable_http_service};
///
/// # fn example(backend: Arc<dyn Backend>) {
/// # let cache = Arc::new(ArcSwap::new(Arc::new(SchemaCache::default())));
/// # let config = Arc::new(Config::default());
/// # let dialect = Arc::new(POSTGRES.clone());
/// let server = McpServer::new(cache, config, dialect, backend);
/// let mcp_svc = streamable_http_service(server);
/// // Use with hyper/axum at a specific path
/// # }
/// ```
/// Create a tower `Service` that serves MCP over the Streamable HTTP transport
/// using default [`McpConfig`] hardening (loopback-only `Host`, strict `Origin`
/// validation rejecting unexpected browser origins, bounded sessions, and a
/// 2 MiB request body cap).
pub fn streamable_http_service(
    server: McpServer,
) -> StreamableHttpService<McpServer, BoundedSessionManager> {
    let mcp_cfg = server.config.mcp.clone();
    streamable_http_service_with_config(server, &mcp_cfg, CancellationToken::new())
}

/// Create a hardened Streamable HTTP MCP service with explicit [`McpConfig`]
/// and a shared graceful-shutdown [`CancellationToken`].
pub fn streamable_http_service_with_config(
    server: McpServer,
    mcp_config: &McpConfig,
    shutdown: CancellationToken,
) -> StreamableHttpService<McpServer, BoundedSessionManager> {
    let mut http_config = StreamableHttpServerConfig::default().enforce_origin_validation();
    http_config.cancellation_token = shutdown;
    http_config.max_request_body_bytes = MCP_MAX_REQUEST_BODY_BYTES;
    if !mcp_config.allowed_hosts.is_empty() {
        http_config.allowed_hosts = mcp_config.allowed_hosts.clone();
    }
    if !mcp_config.allowed_origins.is_empty() {
        http_config.allowed_origins = mcp_config.allowed_origins.clone();
    }

    let session_manager = Arc::new(BoundedSessionManager::new(
        mcp_config.max_sessions,
        mcp_config.session_idle_timeout_secs,
    ));

    StreamableHttpService::new(move || Ok(server.clone()), session_manager, http_config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_session_manager_enforces_max_sessions() {
        let mgr = BoundedSessionManager::new(2, 60);
        let (id1, _t1) = mgr.create_session().await.unwrap();
        let (id2, _t2) = mgr.create_session().await.unwrap();
        let err = mgr.create_session().await.err().expect("3rd session must be rejected");
        assert!(matches!(err, BoundedSessionManagerError::MaxSessionsReached(2)));

        mgr.close_session(&id1).await.unwrap();
        let (_id3, _t3) = mgr.create_session().await.unwrap();
        mgr.close_session(&id2).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_requests_cannot_exceed_max_sessions() {
        let mgr = Arc::new(BoundedSessionManager::new(3, 60));
        let attempts = (0..24).map(|_| {
            let mgr = mgr.clone();
            tokio::spawn(async move { mgr.create_session().await.ok() })
        });
        let admitted: Vec<_> = futures::future::join_all(attempts)
            .await
            .into_iter()
            .filter_map(Result::unwrap)
            .collect();
        assert_eq!(admitted.len(), 3, "the cap must hold under concurrency");
        assert_eq!(mgr.inner.sessions.read().await.len(), 3);
    }
}
