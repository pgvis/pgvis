//! MCP over Streamable HTTP, served by the router `pgvis_lib::Builder` builds:
//! the same `with_mcp_http()` path an embedding application uses.
//!
//! The tests share one seeded database and run concurrently. Each writes only
//! rows it marks as its own, and reads of the seed rows say so (`id <= 10`).
#![cfg(feature = "mcp")]

mod common;

use std::time::Duration;

use common::{setup_test_db, test_dsn};
use pgvis_lib::pgvis_core::Config;
use reqwest::StatusCode;
use serde_json::{Value, json};

const SECRET: &str = "mcp-http-test-secret-of-at-least-32-bytes";

/// A pgvis router with `/mcp`, listening on a free loopback port.
struct Served {
    base: String,
    pubsub: Option<std::sync::Arc<pgvis_lib::pgvis_router::PubSubHub>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(config: Config) -> Served {
    let dsn = test_dsn();
    setup_test_db(&dsn).await;
    let open = config.jwt_secret.is_none() && config.anon_role.is_none();
    let mut builder = pgvis_lib::Builder::new(&dsn).config(config).with_mcp_http();
    if open {
        builder = builder.insecure_no_auth();
    }
    let components = builder.build_components().await.expect("build components");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = components.router;
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Served {
        base,
        pubsub: components.pubsub,
        task,
    }
}

fn config(schema: &str) -> Config {
    Config {
        schemas: vec![schema.into()],
        ..Default::default()
    }
}

fn token(role: &str, sub: &str) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &json!({ "role": role, "sub": sub, "exp": 4_000_000_000u64 }),
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .unwrap()
}

/// One MCP session. `rpc` answers `Err` with the JSON-RPC error, or with
/// `{"http_status": ..}` when the request was refused before JSON-RPC.
struct Session {
    http: reqwest::Client,
    url: String,
    id: Option<String>,
    token: Option<String>,
    next: u64,
}

impl Session {
    fn new(base: &str, token: Option<String>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
            url: format!("{base}/mcp"),
            id: None,
            token,
            next: 0,
        }
    }

    async fn open(base: &str, token: Option<String>) -> Self {
        let mut session = Self::new(base, token);
        session.initialize().await.expect("initialize");
        session
    }

    async fn initialize(&mut self) -> Result<Value, Value> {
        let result = self
            .rpc(
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "mcp-http-test", "version": "1" }
                }),
            )
            .await?;
        self.post(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .await;
        Ok(result)
    }

    async fn post(&mut self, body: Value) -> reqwest::Response {
        let mut request = self
            .http
            .post(&self.url)
            .header("accept", "application/json, text/event-stream")
            .json(&body);
        if let Some(id) = &self.id {
            request = request.header("mcp-session-id", id);
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.expect("request failed");
        if let Some(id) = response.headers().get("mcp-session-id") {
            self.id = Some(id.to_str().unwrap().to_string());
        }
        response
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        self.next += 1;
        let id = self.next;
        let response = self
            .post(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .await;
        let status = response.status();
        let sse = response
            .headers()
            .get("content-type")
            .is_some_and(|v| v.to_str().unwrap_or("").contains("text/event-stream"));
        let text = response.text().await.unwrap();
        if !status.is_success() {
            return Err(json!({ "http_status": status.as_u16(), "body": text }));
        }
        let messages: Vec<Value> = if sse {
            text.split("\n\n")
                .filter_map(|event| {
                    let data: Vec<&str> = event
                        .lines()
                        .filter_map(|l| l.strip_prefix("data:"))
                        .map(str::trim_start)
                        .collect();
                    serde_json::from_str(&data.join("\n")).ok()
                })
                .collect()
        } else {
            vec![serde_json::from_str(&text).expect("JSON response")]
        };
        let reply = messages
            .into_iter()
            .find(|m| m["id"] == json!(id))
            .unwrap_or_else(|| panic!("no reply to {method}: {text}"));
        match reply.get("error") {
            Some(error) => Err(error.clone()),
            None => Ok(reply["result"].clone()),
        }
    }

    /// Call a tool: whether it failed, and its parsed JSON content.
    async fn call(&mut self, name: &str, arguments: Value) -> (bool, Value) {
        let result = self
            .rpc(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await
            .unwrap_or_else(|e| panic!("tools/call {name} was refused: {e}"));
        let text = result["content"][0]["text"].as_str().unwrap_or_default();
        (
            result["isError"] == json!(true),
            serde_json::from_str(text).unwrap_or_else(|_| json!(text)),
        )
    }

    async fn tool_names(&mut self) -> Vec<String> {
        let result = self.rpc("tools/list", json!({})).await.unwrap();
        result["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect()
    }

    async fn resource(&mut self, uri: &str) -> Result<Value, Value> {
        let result = self.rpc("resources/read", json!({ "uri": uri })).await?;
        Ok(serde_json::from_str(result["contents"][0]["text"].as_str().unwrap()).unwrap())
    }

    async fn delete(&mut self) -> StatusCode {
        let mut request = self
            .http
            .delete(&self.url)
            .header("mcp-session-id", self.id.as_deref().unwrap());
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        request.send().await.unwrap().status()
    }
}

fn code(result: &Value) -> &str {
    result["error"]["code"].as_str().unwrap_or_default()
}

#[tokio::test]
async fn session_lifecycle_catalogue_and_resources() {
    let served = serve(config("test")).await;
    let mut mcp = Session::new(&served.base, None);

    let init = mcp.initialize().await.unwrap();
    assert_eq!(init["serverInfo"]["name"], "pgvis");
    assert!(init["capabilities"]["tools"].is_object());
    assert!(init["capabilities"]["resources"].is_object());
    assert!(mcp.id.is_some(), "a session id is issued");
    assert_eq!(mcp.rpc("ping", json!({})).await, Ok(json!({})));

    // Names every MCP client accepts, one per (verb, target), and no trigger
    // functions or objects from other schemas.
    let names = mcp.tool_names().await;
    for name in &names {
        assert!(
            name.len() <= 128
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
            "invalid tool name {name}"
        );
        assert!(name.starts_with("test-"), "tool outside the schema: {name}");
    }
    let unique: std::collections::HashSet<_> = names.iter().collect();
    assert_eq!(unique.len(), names.len(), "duplicate tool names");
    for expected in [
        "test-list_items",
        "test-create_items",
        "test-update_items",
        "test-delete_items",
        "test-list_items_view",
        "test-call_add",
        "test-call_overloaded",
    ] {
        assert!(names.iter().any(|n| n == expected), "missing {expected}");
    }

    assert_eq!(mcp.resource("pgvis://schemas").await, Ok(json!(["test"])));
    let tables = mcp.resource("pgvis://test/schema").await.unwrap();
    assert!(
        tables["tables"]
            .as_array()
            .unwrap()
            .contains(&json!("items"))
    );
    let columns = mcp.resource("pgvis://test/items/columns").await.unwrap();
    assert!(
        columns
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "price")
    );
    for uri in [
        "pgvis://test/no_such_table/columns",
        "pgvis://pg_catalog/pg_authid/columns",
        "pgvis://test_mcp/schema",
        "file:///etc/passwd",
    ] {
        let refused = mcp.resource(uri).await.unwrap_err();
        assert_eq!(refused["code"], -32602, "{uri}: {refused}");
    }

    // Sessions end on DELETE; an unknown or ended session is a 404.
    assert!(mcp.delete().await.is_success());
    let gone = mcp.rpc("ping", json!({})).await.unwrap_err();
    assert_eq!(gone["http_status"], 404);
    let mut stranger = Session::new(&served.base, None);
    stranger.id = Some("not-a-session".into());
    assert_eq!(
        stranger.rpc("ping", json!({})).await.unwrap_err()["http_status"],
        404
    );
}

#[tokio::test]
async fn tools_read_write_and_call_like_rest() {
    let served = serve(config("test")).await;
    let mut mcp = Session::open(&served.base, None).await;
    let rest = reqwest::Client::new();

    // A read is the same rows REST returns for the same query.
    let args = json!({
        "select": "id,name,price",
        "filters": { "category": "eq.tools", "price": "lt.50" },
        "order": "price.desc",
        "limit": 3
    });
    let (failed, rows) = mcp.call("test-list_items", args).await;
    assert!(!failed, "{rows}");
    let same: Value = rest
        .get(format!(
            "{}/api/test/items?select=id,name,price&category=eq.tools&price=lt.50&order=price.desc&limit=3",
            served.base
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rows, same);
    assert_eq!(rows.as_array().unwrap().len(), 3);

    let (_, counted) = mcp
        .call(
            "test-list_items",
            json!({ "limit": 2, "count": true, "or": "(id.eq.1,id.eq.2,id.eq.3)" }),
        )
        .await;
    assert_eq!(counted["total"], 3);
    assert_eq!(counted["rows"].as_array().unwrap().len(), 2);

    let (_, embedded) = mcp
        .call(
            "test-list_orders",
            json!({ "select": "id,users(name)", "limit": 1 }),
        )
        .await;
    assert!(embedded[0]["users"]["name"].is_string(), "{embedded}");

    // Write, read back over REST, update, delete.
    let (failed, created) = mcp
        .call(
            "test-create_items",
            json!({ "rows": { "name": "mcp-http-row", "price": 1.5, "category": "mcp-http" }, "select": "id,name" }),
        )
        .await;
    assert!(!failed, "{created}");
    let id = created[0]["id"].as_i64().unwrap();
    let (_, updated) = mcp
        .call(
            "test-update_items",
            json!({ "values": { "price": 2.5 }, "filters": { "id": format!("eq.{id}") }, "return": "minimal" }),
        )
        .await;
    assert_eq!(updated, json!({ "affected": 1 }));
    let seen: Value = rest
        .get(format!(
            "{}/api/test/items?id=eq.{id}&select=price",
            served.base
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(seen, json!([{ "price": 2.5 }]));
    let (_, deleted) = mcp
        .call(
            "test-delete_items",
            json!({ "filters": { "category": "eq.mcp-http" }, "select": "id" }),
        )
        .await;
    assert_eq!(deleted, json!([{ "id": id }]));

    // Functions: scalar, overload by argument names, set-returning with paging.
    assert_eq!(
        mcp.call("test-call_add", json!({ "a": 2, "b": 3 })).await,
        (false, json!(5))
    );
    assert_eq!(
        mcp.call("test-call_overloaded", json!({ "a": 1 })).await,
        (false, json!("one:1"))
    );
    assert_eq!(
        mcp.call("test-call_overloaded", json!({ "a": 1, "b": 2 }))
            .await,
        (false, json!("two:3"))
    );
    let (_, items) = mcp
        .call(
            "test-call_get_items",
            json!({ "select": "id", "filters": { "id": "lte.10" }, "order": "id.desc", "limit": 2 }),
        )
        .await;
    assert_eq!(items, json!([{ "id": 10 }, { "id": 9 }]));
    let (failed, unknown) = mcp
        .call("test-call_add", json!({ "a": 1, "b": 2, "c": 3 }))
        .await;
    assert!(failed && code(&unknown) == "PGRST202", "{unknown}");
}

#[tokio::test]
async fn tools_run_as_the_verified_role_and_obey_row_level_security() {
    let served = serve(Config {
        jwt_secret: Some(SECRET.into()),
        anon_role: Some("pgvis_test_anon".into()),
        ..config("test_mcp")
    })
    .await;

    // No token: the anonymous role, which has no access to the table.
    let mut anon = Session::open(&served.base, None).await;
    let (_, who) = anon.call("test_mcp-call_whoami", json!({})).await;
    assert_eq!(
        (who["role"].as_str(), who["sub"].as_str()),
        (Some("pgvis_test_anon"), None)
    );
    let (failed, denied) = anon.call("test_mcp-list_notes", json!({})).await;
    assert!(failed && code(&denied) == "42501", "{denied}");
    let (failed, denied) = anon
        .call(
            "test_mcp-create_notes",
            json!({ "rows": { "owner": "alice", "body": "anon" } }),
        )
        .await;
    assert!(failed && code(&denied) == "42501", "{denied}");

    // A verified token: its role, and its claims visible to policies.
    let mut alice = Session::open(&served.base, Some(token("pgvis_test_user", "alice"))).await;
    let (_, who) = alice.call("test_mcp-call_whoami", json!({})).await;
    assert_eq!(
        (who["role"].as_str(), who["sub"].as_str()),
        (Some("pgvis_test_user"), Some("alice"))
    );
    let (_, notes) = alice
        .call("test_mcp-list_notes", json!({ "select": "owner" }))
        .await;
    let owners: Vec<&str> = notes
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["owner"].as_str().unwrap())
        .collect();
    assert!(
        !owners.is_empty() && owners.iter().all(|o| *o == "alice"),
        "{notes}"
    );

    let (failed, mine) = alice
        .call(
            "test_mcp-create_notes",
            json!({ "rows": { "body": "mcp-http" }, "select": "owner" }),
        )
        .await;
    assert!(!failed && mine == json!([{ "owner": "alice" }]), "{mine}");
    let (failed, spoofed) = alice
        .call(
            "test_mcp-create_notes",
            json!({ "rows": { "owner": "bob", "body": "spoofed" } }),
        )
        .await;
    assert!(failed && code(&spoofed) == "42501", "{spoofed}");
    // Another user's rows are invisible to writes too.
    let (failed, touched) = alice
        .call(
            "test_mcp-update_notes",
            json!({ "values": { "body": "hijacked" }, "filters": { "owner": "eq.bob" } }),
        )
        .await;
    assert!(!failed && touched == json!([]), "{touched}");
    let (_, removed) = alice
        .call(
            "test_mcp-delete_notes",
            json!({ "filters": { "body": "eq.mcp-http" }, "return": "minimal" }),
        )
        .await;
    assert_eq!(removed, json!({ "affected": 1 }));

    // Identity is the request's token, not the session's creator.
    alice.token = Some(token("pgvis_test_user", "bob"));
    let (_, who) = alice.call("test_mcp-call_whoami", json!({})).await;
    assert_eq!(who["sub"], "bob");
    let (_, notes) = alice
        .call("test_mcp-list_notes", json!({ "select": "body" }))
        .await;
    assert_eq!(notes, json!([{ "body": "bob 1" }]));
    alice.token = None;
    let (_, who) = alice.call("test_mcp-call_whoami", json!({})).await;
    assert_eq!(who["role"], "pgvis_test_anon");

    // A token that does not verify is refused before any session exists.
    for bad in [
        jsonwebtoken::encode(
            &jsonwebtoken::Header::default(),
            &json!({ "role": "pgvis_test_user", "exp": 4_000_000_000u64 }),
            &jsonwebtoken::EncodingKey::from_secret(b"a-different-secret-of-at-least-32-bytes"),
        )
        .unwrap(),
        jsonwebtoken::encode(
            &jsonwebtoken::Header::default(),
            &json!({ "role": "pgvis_test_user", "exp": 1_000_000_000u64 }),
            &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
        )
        .unwrap(),
        "not.a.token".to_string(),
    ] {
        let refused = Session::new(&served.base, Some(bad))
            .initialize()
            .await
            .unwrap_err();
        assert_eq!(refused["http_status"], 401, "{refused}");
    }
}

/// Every string argument is data. None of these may reach the database as SQL
/// text (a syntax error would show that one did), take the server down, or
/// run long enough to have executed the `pg_sleep(5)` they carry.
#[tokio::test]
async fn hostile_arguments_are_never_executed_as_sql() {
    let served = serve(config("test")).await;
    let mut mcp = Session::open(&served.base, None).await;
    // The seed rows: other tests add and remove rows of their own meanwhile.
    let seed = json!({ "limit": 1, "count": true, "filters": { "id": "lte.10" } });
    let (_, before) = mcp.call("test-list_items", seed.clone()).await;

    let payloads = [
        "x'; DROP TABLE test.items; --",
        "x\"; DROP TABLE test.items; --",
        "id); DROP TABLE test.items; --",
        "1; SELECT pg_sleep(5)",
        "eq.1 OR 1=1",
        "$1",
        "\\'; SELECT pg_sleep(5); --",
        "name->>'a'||(SELECT pg_sleep(5))",
        "*/ DROP TABLE test.items /*",
        "\u{0}",
    ];
    let deep = format!("{}id{}", "a(".repeat(4000), ")".repeat(4000));
    let deep_logic = format!("{}id.eq.1{}", "and(".repeat(4000), ")".repeat(4000));

    let mut calls: Vec<(String, Value)> = Vec::new();
    for p in payloads
        .iter()
        .copied()
        .chain([deep.as_str(), deep_logic.as_str()])
    {
        calls.extend([
            ("test-list_items".to_string(), json!({ "select": p })),
            ("test-list_items".to_string(), json!({ "filters": { p: "eq.1" } })),
            ("test-list_items".to_string(), json!({ "filters": { "name": p } })),
            ("test-list_items".to_string(), json!({ "filters": { "name": format!("eq.{p}") } })),
            ("test-list_items".to_string(), json!({ "filters": { "id": format!("in.({p})") } })),
            ("test-list_items".to_string(), json!({ "filters": { "name": format!("like(any).{{{p}}}") } })),
            ("test-list_items".to_string(), json!({ "order": p })),
            ("test-list_items".to_string(), json!({ "or": p })),
            ("test-list_items".to_string(), json!({ "or": format!("({p})") })),
            ("test-list_items".to_string(), json!({ "limit": p })),
            ("test-list_items".to_string(), json!({ p: "x" })),
            ("test-create_items".to_string(), json!({ "rows": { p: 1 } })),
            ("test-create_items".to_string(), json!({ "rows": { "name": "x", "price": 1 }, "on_conflict": p, "resolution": "merge-duplicates" })),
            ("test-update_items".to_string(), json!({ "values": { p: 1 }, "filters": { "id": "eq.-1" } })),
            ("test-update_items".to_string(), json!({ "values": { "name": p }, "filters": { "id": "eq.-1" } })),
            ("test-delete_items".to_string(), json!({ "filters": { "id": "eq.-1" }, "select": p })),
            ("test-call_add".to_string(), json!({ "a": p, "b": 1 })),
            ("test-call_add".to_string(), json!({ p: 1 })),
            (format!("test-list_{p}"), json!({})),
            (format!("{p}-list_items"), json!({})),
        ]);
    }

    for (tool, args) in &calls {
        let started = std::time::Instant::now();
        let (failed, result) = mcp.call(tool, args.clone()).await;
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "{tool} {args} took {:?}: an injected pg_sleep ran",
            started.elapsed()
        );
        let error_code = code(&result);
        assert_ne!(error_code, "42601", "{tool} {args} reached SQL: {result}");
        assert!(
            !failed || !error_code.is_empty(),
            "{tool} {args} failed without a code: {result}"
        );
    }
    for uri in payloads {
        assert!(
            mcp.resource(&format!("pgvis://{uri}/columns"))
                .await
                .is_err()
        );
        assert!(
            mcp.resource(&format!("pgvis://test/{uri}/columns"))
                .await
                .is_err()
        );
    }

    // The table, its rows and the server are as they were.
    let (failed, after) = mcp.call("test-list_items", seed).await;
    assert!(!failed, "{after}");
    assert_eq!(before["total"], 10);
    assert_eq!(after["total"], 10);
}

#[tokio::test]
async fn read_only_serves_reads_and_refuses_every_write() {
    let served = serve(Config {
        read_only: true,
        ..config("test")
    })
    .await;
    let mut mcp = Session::open(&served.base, None).await;
    let names = mcp.tool_names().await;
    assert!(
        names.iter().all(|n| n.starts_with("test-list_")),
        "{names:?}"
    );

    let (failed, rows) = mcp.call("test-list_items", json!({ "limit": 1 })).await;
    assert!(!failed && rows.as_array().unwrap().len() == 1);
    // A client with a stale tool list still cannot write.
    for (tool, args) in [
        (
            "test-create_items",
            json!({ "rows": { "name": "ro", "price": 1 } }),
        ),
        (
            "test-update_items",
            json!({ "values": { "price": 1 }, "filters": { "id": "eq.1" } }),
        ),
        ("test-delete_items", json!({ "filters": { "id": "eq.1" } })),
        ("test-call_add", json!({ "a": 1, "b": 2 })),
    ] {
        let (failed, refused) = mcp.call(tool, args).await;
        assert!(failed && code(&refused) == "PGRST303", "{tool}: {refused}");
    }
}

#[tokio::test]
async fn pubsub_publish_delivers_string_and_object_payloads() {
    let mut cfg = config("test");
    cfg.pubsub.enabled = true;
    cfg.pubsub.channel_prefix = format!("mcp_http_{}:", std::process::id());
    let served = serve(cfg).await;
    let hub = served.pubsub.clone().expect("pub/sub hub");
    let mut mcp = Session::open(&served.base, None).await;
    let names = mcp.tool_names().await;
    assert!(names.iter().any(|n| n == "pubsub_publish"));
    assert!(names.iter().any(|n| n == "pubsub_channels"));
    // The schema must not make a validating client refuse an object payload.
    let tools = mcp.rpc("tools/list", json!({})).await.unwrap();
    let publish = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "pubsub_publish")
        .unwrap();
    assert!(publish["inputSchema"]["properties"]["payload"]["type"].is_null());

    let mut rx = hub.subscribe("events").await.unwrap();
    let (_, channels) = mcp.call("pubsub_channels", json!({})).await;
    assert!(
        channels["channels"]
            .as_array()
            .unwrap()
            .contains(&json!("events"))
    );

    // LISTEN is issued asynchronously after subscribe returns, so republish
    // until a message arrives.
    for payload in [json!("plain text"), json!({ "level": "critical", "n": 1 })] {
        let expected = payload
            .as_str()
            .map_or_else(|| payload.to_string(), str::to_string);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let received = loop {
            let (failed, sent) = mcp
                .call(
                    "pubsub_publish",
                    json!({ "channel": "events", "payload": payload }),
                )
                .await;
            assert!(!failed, "{sent}");
            assert_eq!(sent["payload_bytes"], expected.len());
            if let Ok(Ok(message)) =
                tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
                && message.payload == expected
            {
                break message.payload;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no message for {payload}"
            );
        };
        assert_eq!(received, expected);
    }

    let (failed, missing) = mcp
        .call("pubsub_publish", json!({ "channel": "events" }))
        .await;
    assert!(
        failed,
        "a publish with no payload must be refused: {missing}"
    );
    let (failed, _) = mcp.call("pubsub_publish", json!({ "payload": "x" })).await;
    assert!(failed, "a publish with no channel must be refused");
    // `null` is a JSON value the schema allows: it is published as its text.
    let (failed, sent) = mcp
        .call("pubsub_publish", json!({ "channel": "events", "payload": null }))
        .await;
    assert!(!failed && sent["payload_bytes"] == 4, "{sent}");
}

#[tokio::test]
async fn mcp_writes_invalidate_the_rest_data_cache() {
    let mut cfg = config("test");
    cfg.cache.enabled = true;
    cfg.cache.cache_lists = true;
    cfg.cache.ttl_seconds = 300;
    cfg.diagnostics_enabled = true;
    let served = serve(cfg).await;
    let mut mcp = Session::open(&served.base, None).await;
    let rest = reqwest::Client::new();
    let url = format!(
        "{}/api/test/items?category=eq.mcp-cache&select=price",
        served.base
    );
    let read = || async {
        rest.get(&url)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };

    let (failed, row) = mcp
        .call(
            "test-create_items",
            json!({ "rows": { "name": "mcp-cache-row", "price": 1, "category": "mcp-cache" } }),
        )
        .await;
    assert!(!failed, "{row}");
    // The second read must come from the cache, or the rest proves nothing.
    let hits = || async {
        let info: Value = rest
            .get(format!("{}/pgvis/cache", served.base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        info["stats"]["hits"].as_u64().expect("cache stats")
    };
    assert_eq!(read().await, json!([{ "price": 1.0 }]));
    let before = hits().await;
    assert_eq!(read().await, json!([{ "price": 1.0 }]));
    assert!(hits().await > before, "the repeated read was not a cache hit");

    mcp.call(
        "test-update_items",
        json!({ "values": { "price": 2 }, "filters": { "category": "eq.mcp-cache" } }),
    )
    .await;
    assert_eq!(
        read().await,
        json!([{ "price": 2.0 }]),
        "stale after an MCP update"
    );
    mcp.call(
        "test-delete_items",
        json!({ "filters": { "category": "eq.mcp-cache" } }),
    )
    .await;
    assert_eq!(read().await, json!([]), "stale after an MCP delete");
}

#[tokio::test]
async fn the_session_cap_is_enforced_and_a_closed_session_frees_its_slot() {
    let mut cfg = config("test");
    cfg.mcp.max_sessions = 2;
    let served = serve(cfg).await;
    let mut first = Session::open(&served.base, None).await;
    let _second = Session::open(&served.base, None).await;

    let refused = Session::new(&served.base, None)
        .initialize()
        .await
        .unwrap_err();
    assert_eq!(refused["http_status"], 503, "{refused}");
    // The sessions that exist keep working.
    assert_eq!(first.rpc("ping", json!({})).await, Ok(json!({})));

    assert!(first.delete().await.is_success());
    Session::new(&served.base, None)
        .initialize()
        .await
        .expect("the freed slot is usable");
}
