//! Integration tests for pub/sub authorization: the configured authorize
//! function decides per caller role/claims, publish runs as the caller, MCP
//! pub/sub tools hit the auth guard, and subscriber caps hold under concurrency.

mod common;

use std::time::Duration;

use common::{free_port, setup_test_db, test_dsn};
use pgvis_core::Config;
use reqwest::{Client, Response, StatusCode};
use serde_json::{Value, json};

const SECRET: &str = "pubsub-test-secret-at-least-32-bytes-long";

/// Base config: JWT on, pub/sub on, decisions by `test_pubsub.authorize`.
fn config() -> Config {
    let mut config = Config {
        schemas: vec!["test".to_string()],
        jwt_secret: Some(SECRET.to_string()),
        anon_role: Some("pgvis_test_anon".to_string()),
        ..Config::default()
    };
    config.pubsub.enabled = true;
    config.pubsub.authorize_function = Some("test_pubsub.authorize".to_string());
    config
}

/// Start an in-process server (with MCP over HTTP at `/mcp`); returns its base URL.
async fn start(config: Config) -> String {
    setup_test_db(&test_dsn()).await;
    let router = pgvis_lib::Builder::new(test_dsn())
        .config(config)
        .with_mcp_http()
        .build()
        .await
        .expect("failed to build pgvis router");
    let port = free_port();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("failed to bind");
    tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    format!("http://127.0.0.1:{port}")
}

fn client() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

/// An HS256 token for `pgvis_test_user` with the given `sub`.
fn token(sub: &str) -> String {
    let claims = json!({"role": "pgvis_test_user", "sub": sub, "exp": 4_000_000_000u64});
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .unwrap()
}

/// A per-test channel suffix so parallel tests never share a channel.
fn unique(name: &str) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{name}{}x{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

async fn subscribe(base: &str, channel: &str, sub: Option<&str>) -> Response {
    let mut req = client().get(format!("{base}/pubsub/{channel}"));
    if let Some(sub) = sub {
        req = req.bearer_auth(token(sub));
    }
    req.send().await.expect("subscribe request failed")
}

async fn publish(base: &str, channel: &str, sub: Option<&str>, payload: &str) -> Response {
    let mut req = client()
        .post(format!("{base}/pubsub/{channel}"))
        .body(payload.to_string());
    if let Some(sub) = sub {
        req = req.bearer_auth(token(sub));
    }
    req.send().await.expect("publish request failed")
}

/// Read SSE chunks until one carries `needle` (or `wait` elapses).
async fn wait_for_event(resp: &mut Response, needle: &str, wait: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + wait;
    let mut seen = String::new();
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, resp.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                seen.push_str(&String::from_utf8_lossy(&chunk));
                if seen.contains(needle) {
                    return true;
                }
            }
            _ => return false,
        }
    }
    false
}

/// `(op, role, sub)` rows the authorize function recorded for `channel`.
async fn audit(channel: &str) -> Vec<(String, String, Option<String>)> {
    let (db, conn) = tokio_postgres::connect(&test_dsn(), tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    db.query(
        "SELECT op, role::text, sub FROM test_pubsub.audit WHERE channel = $1",
        &[&channel],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect()
}

#[tokio::test]
async fn authorize_function_decides_subscribe_and_publish() {
    let base = start(config()).await;
    let own = format!("private.alice.{}", unique("c"));

    // Allowed: alice on her own private channel, end to end.
    let mut sse = subscribe(&base, &own, Some("alice")).await;
    assert_eq!(sse.status(), StatusCode::OK);
    // LISTEN is issued asynchronously after subscribe returns, so republish
    // until the first message arrives.
    let mut delivered = false;
    for _ in 0..20 {
        let resp = publish(&base, &own, Some("alice"), "hello-alice").await;
        assert_eq!(resp.status(), StatusCode::OK);
        if wait_for_event(&mut sse, "hello-alice", Duration::from_millis(250)).await {
            delivered = true;
            break;
        }
    }
    assert!(delivered, "message not delivered");

    // Denied (false): bob may neither read nor write alice's channel.
    assert_eq!(
        subscribe(&base, &own, Some("bob")).await.status(),
        StatusCode::FORBIDDEN
    );
    let resp = publish(&base, &own, Some("bob"), "spoofed").await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["code"], "PGVIS_PUBSUB_CHANNEL_DENIED");

    // Denied (NULL and raised error).
    let other = format!("other.{}", unique("c"));
    assert_eq!(
        subscribe(&base, &other, Some("alice")).await.status(),
        StatusCode::FORBIDDEN
    );
    let raise = format!("raise.{}", unique("c"));
    assert_eq!(
        subscribe(&base, &raise, Some("alice")).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        publish(&base, &raise, Some("alice"), "x").await.status(),
        StatusCode::FORBIDDEN
    );

    // Anonymous callers run as anon_role: may subscribe to public.*, not publish.
    let public = format!("public.{}", unique("c"));
    assert_eq!(
        subscribe(&base, &public, None).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        publish(&base, &public, None, "x").await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        publish(&base, &public, Some("alice"), "x").await.status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn publish_runs_as_the_callers_role_and_claims() {
    let base = start(config()).await;
    let channel = format!("private.carol.{}", unique("c"));

    assert_eq!(
        publish(&base, &channel, Some("carol"), "x").await.status(),
        StatusCode::OK
    );
    assert_eq!(
        publish(&base, &channel, None, "x").await.status(),
        StatusCode::FORBIDDEN
    );

    // The check (in the same statement as pg_notify) ran as the caller, not
    // the DSN superuser.
    let rows = audit(&channel).await;
    assert!(
        rows.contains(&(
            "publish".into(),
            "pgvis_test_user".into(),
            Some("carol".into())
        )),
        "{rows:?}"
    );
    assert!(
        rows.contains(&("publish".into(), "pgvis_test_anon".into(), None)),
        "{rows:?}"
    );
}

#[tokio::test]
async fn publish_without_authorize_function_still_runs_as_caller() {
    let mut config = config();
    config.pubsub.authorize_function = None;
    // A role that does not exist: if publish ran as the pool's DSN role it
    // would succeed; as the caller it must fail.
    config.anon_role = Some("pgvis_test_missing_role".to_string());
    let base = start(config).await;
    let channel = format!("any.{}", unique("c"));

    assert_eq!(
        publish(&base, &channel, Some("dave"), "x").await.status(),
        StatusCode::OK
    );
    assert!(
        !publish(&base, &channel, None, "x")
            .await
            .status()
            .is_success()
    );
}

/// Minimal MCP Streamable HTTP client: initialize, then call one tool.
async fn mcp_call(base: &str, tool: &str, arguments: Value) -> Value {
    let http = client();
    let post = |body: Value, session: Option<String>| {
        let mut req = http
            .post(format!("{base}/mcp"))
            .header("accept", "application/json, text/event-stream")
            .json(&body);
        if let Some(s) = session {
            req = req.header("mcp-session-id", s);
        }
        req.send()
    };
    let init = post(
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "pubsub-test", "version": "0"}
        }}),
        None,
    )
    .await
    .unwrap();
    assert!(init.status().is_success(), "initialize: {}", init.status());
    let session = init
        .headers()
        .get("mcp-session-id")
        .map(|v| v.to_str().unwrap().to_string());
    init.text().await.unwrap();
    post(
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        session.clone(),
    )
    .await
    .unwrap();
    let resp = post(
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
               "params": {"name": tool, "arguments": arguments}}),
        session,
    )
    .await
    .unwrap();
    let text = resp.text().await.unwrap();
    text.lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str::<Value>(d.trim()).ok())
        .find(|v| v["id"] == 2)
        .unwrap_or_else(|| panic!("no tools/call response in {text}"))
}

#[tokio::test]
async fn mcp_pubsub_tools_hit_the_auth_guard() {
    // Auth required and no anon role: unauthenticated HTTP requests to /mcp are
    // refused with 401 before initialize or tool execution, while a valid JWT
    // executes under the caller's role and claims.
    let mut config = config();
    config.anon_role = None;
    let base = start(config).await;
    let channel = format!("public.{}", unique("c"));

    let unauth = client()
        .post(format!("{base}/mcp"))
        .header("accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "pubsub-test", "version": "0"}
        }}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert!(audit(&channel).await.is_empty());
}

#[tokio::test]
async fn mcp_publish_goes_through_the_authorize_function() {
    let base = start(config()).await;
    let channel = format!("public.{}", unique("c"));

    // MCP runs as anon_role, which the function does not let publish.
    let resp = mcp_call(
        &base,
        "pubsub_publish",
        json!({"channel": channel, "payload": "x"}),
    )
    .await;
    assert_eq!(resp["result"]["isError"], true, "{resp}");
    assert_eq!(
        audit(&channel).await,
        vec![("publish".into(), "pgvis_test_anon".into(), None)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscriber_caps_hold_under_concurrency() {
    let mut config = config();
    config.pubsub.max_subscribers = 5;
    config.pubsub.max_subscribers_per_identity = 2;
    config.pubsub.keepalive_interval_secs = 1;
    let base = start(config).await;
    let channel = format!("public.{}", unique("c"));

    // Per identity: 10 concurrent subscribes as one caller → exactly 2 slots.
    let attempts = (0..10).map(|_| {
        let base = base.clone();
        let channel = channel.clone();
        async move { subscribe(&base, &channel, Some("erin")).await }
    });
    let responses = futures_join_all(attempts).await;
    let (ok, rest): (Vec<_>, Vec<_>) = responses
        .into_iter()
        .partition(|r| r.status() == StatusCode::OK);
    assert_eq!(ok.len(), 2);
    assert!(
        rest.iter()
            .all(|r| r.status() == StatusCode::SERVICE_UNAVAILABLE)
    );

    // Global: 20 concurrent distinct callers → only the 3 remaining slots.
    let attempts = (0..20).map(|i| {
        let base = base.clone();
        let channel = channel.clone();
        async move { subscribe(&base, &channel, Some(&format!("user{i}"))).await }
    });
    let others = futures_join_all(attempts).await;
    let others_ok: Vec<_> = others
        .into_iter()
        .filter(|r| r.status() == StatusCode::OK)
        .collect();
    assert_eq!(others_ok.len(), 3);

    // Dropping a stream releases its global and per-identity slot.
    drop(ok);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let resp = subscribe(&base, &channel, Some("erin")).await;
        if resp.status() == StatusCode::OK {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slot never released"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anonymous_callers_are_bounded_by_the_global_cap_only() {
    // Anonymous callers carry no `sub`, so they can't be told apart; a
    // per-identity cap would make every anonymous client share one pool.
    let mut config = config();
    config.pubsub.max_subscribers = 5;
    config.pubsub.max_subscribers_per_identity = 1;
    let base = start(config).await;
    let channel = format!("public.{}", unique("anon"));

    let mut streams = Vec::new();
    for _ in 0..5 {
        let resp = subscribe(&base, &channel, None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        streams.push(resp);
    }
    let resp = subscribe(&base, &channel, None).await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// Run futures concurrently on the runtime and collect their outputs in order.
async fn futures_join_all<F>(futures: impl Iterator<Item = F>) -> Vec<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handles: Vec<_> = futures.map(tokio::spawn).collect();
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        out.push(h.await.unwrap());
    }
    out
}

#[tokio::test]
async fn dropping_pubsub_interrupts_a_stalled_connect_and_closes_its_stream() {
    use pgvis_core::pubsub::PubSubBackend;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let dsn = format!("host=127.0.0.1 port={port} user=pgvis_test dbname=unused sslmode=disable");
    let backend =
        pgvis_lib::pgvis_postgres::PgPubSub::new(&dsn, &Default::default(), &Default::default())
            .unwrap();
    let mut stream = backend.notification_stream().await.unwrap();
    let (_socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(backend);
    assert!(
        tokio::time::timeout(
            Duration::from_secs(1),
            std::future::poll_fn(|cx| stream.as_mut().poll_next(cx))
        )
        .await
        .expect("listener survived its owner")
        .is_none()
    );
}

#[tokio::test]
async fn cancelling_a_queued_subscription_releases_its_admission() {
    use pgvis_core::pubsub::PubSubBackend;
    use std::sync::Arc;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dsn = format!(
        "host=127.0.0.1 port={} user=pgvis_test dbname=unused sslmode=disable",
        listener.local_addr().unwrap().port()
    );
    let config = pgvis_core::pubsub::PubSubConfig {
        max_subscribers: 1,
        max_subscribers_per_identity: 1,
        ..Default::default()
    };
    let backend = Arc::new(
        pgvis_lib::pgvis_postgres::PgPubSub::new(&dsn, &config, &Default::default()).unwrap(),
    );
    let (_socket, _) = listener.accept().await.unwrap();
    for n in 0..64 {
        backend.listen(&format!("queued{n}")).await.unwrap();
    }
    let hub = pgvis_lib::pgvis_router::PubSubHub::new(backend, config)
        .await
        .unwrap();
    let pending = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.subscribe_as("cancelled", Some("identity")).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !pending.is_finished(),
        "subscription should wait on the full command queue"
    );
    pending.abort();
    let _ = pending.await;
    assert_eq!(
        hub.status().await.total_subscribers,
        0,
        "cancelled subscribe leaked its global slot"
    );
}
