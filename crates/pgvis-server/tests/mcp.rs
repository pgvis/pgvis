//! MCP tool calls against a real database: write tools must fail closed.

mod common;

use common::{setup_test_db, test_dsn};
use pgvis_lib::pgvis_mcp::{McpToolCall, build_mcp_tools, handle_tool_call};
use serde_json::json;

async fn components() -> pgvis_lib::Components {
    let dsn = test_dsn();
    setup_test_db(&dsn).await;
    pgvis_lib::Builder::new(&dsn)
        .schemas(vec!["test".to_string()])
        .insecure_no_auth()
        .build_components()
        .await
        .expect("failed to build components")
}

fn tool_name(c: &pgvis_lib::Components, suffix: &str) -> String {
    build_mcp_tools(&c.cache.load(), &c.config)
        .into_iter()
        .map(|t| t.name)
        .find(|n| n.ends_with(suffix))
        .unwrap_or_else(|| panic!("no tool ending in {suffix}"))
}

async fn call(c: &pgvis_lib::Components, name: &str, arguments: serde_json::Value) -> bool {
    let call = McpToolCall {
        name: name.to_string(),
        arguments,
    };
    let result = handle_tool_call(&call, &c.cache.load(), &c.dialect, &c.config, &*c.backend).await;
    result.is_error
}

async fn item_count() -> usize {
    let (client, conn) = tokio_postgres::connect(&test_dsn(), tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    let row = client
        .query_one("SELECT count(*) FROM test.items", &[])
        .await
        .unwrap();
    row.get::<_, i64>(0) as usize
}

#[tokio::test]
async fn unfiltered_or_malformed_delete_is_refused_and_deletes_nothing() {
    let c = components().await;
    let delete = tool_name(&c, "delete_items");
    let before = item_count().await;

    for args in [
        json!({}),
        json!({ "filters": {} }),
        json!({ "filters": "id.eq.5" }),
        json!({ "filters": {}, "or": "(id.eq.5,id.eq.6" }),
    ] {
        assert!(
            call(&c, &delete, args.clone()).await,
            "should refuse {args}"
        );
    }
    assert_eq!(item_count().await, before, "no row may be deleted");

    // A real filter still works (matching nothing, so the fixture is intact).
    assert!(!call(&c, &delete, json!({ "filters": { "id": "eq.-1" } })).await);
}

/// Run a tool and return whether it failed and its parsed JSON content.
async fn call_json(
    c: &pgvis_lib::Components,
    name: &str,
    arguments: serde_json::Value,
) -> (bool, serde_json::Value) {
    let call = McpToolCall {
        name: name.to_string(),
        arguments,
    };
    let result = handle_tool_call(&call, &c.cache.load(), &c.dialect, &c.config, &*c.backend).await;
    let pgvis_lib::pgvis_mcp::McpContent::Text { text } = &result.content[0];
    (result.is_error, serde_json::from_str(text).unwrap())
}

#[tokio::test]
async fn scalar_functions_answer_with_the_bare_value_like_rest() {
    let c = components().await;
    let add = tool_name(&c, "call_add");
    assert_eq!(
        call_json(&c, &add, json!({ "a": 2, "b": 3 })).await,
        (false, json!(5))
    );
    // `count` has no rows to count there; the value is still bare.
    assert_eq!(
        call_json(&c, &add, json!({ "a": 2, "b": 3, "count": true })).await,
        (false, json!(5))
    );
    // A set-returning function still answers with rows.
    let (is_error, rows) = call_json(&c, &tool_name(&c, "call_get_items"), json!({})).await;
    assert!(!is_error && rows.as_array().is_some_and(|r| r.len() > 1));
}

#[tokio::test]
async fn function_parameters_named_like_request_keys_are_arguments() {
    let c = components().await;
    let reserved = tool_name(&c, "call_reserved_args");
    assert_eq!(
        call_json(&c, &reserved, json!({ "count": 5 })).await,
        (false, json!(5))
    );
    assert_eq!(
        call_json(&c, &reserved, json!({ "count": 5, "limit": 2 })).await,
        (false, json!(7))
    );

    // Only one overload has a `limit` parameter. For the other, `limit` is
    // still paging: one overload's names must not change how another is read.
    let overloaded = tool_name(&c, "call_limit_overload");
    assert_eq!(
        call_json(&c, &overloaded, json!({ "a": 9, "limit": 1, "select": "id" })).await,
        (false, json!([{ "id": 9 }]))
    );
    assert_eq!(
        call_json(&c, &overloaded, json!({ "b": 3, "limit": 4 })).await,
        (false, json!(12))
    );
}

#[tokio::test]
async fn return_minimal_answers_with_the_affected_count_only() {
    let c = components().await;
    // `count` on a write still answers with the rows and their totals.
    let (is_error, body) = call_json(
        &c,
        &tool_name(&c, "update_items"),
        json!({ "values": { "in_stock": true }, "filters": { "id": "eq.1" }, "count": true }),
    )
    .await;
    assert!(!is_error, "{body}");
    assert_eq!(body["rows"].as_array().map(Vec::len), Some(1), "{body}");
    assert_eq!(body["page_total"], 1, "{body}");

    let (is_error, body) = call_json(
        &c,
        &tool_name(&c, "update_items"),
        json!({ "values": { "in_stock": true }, "filters": { "id": "eq.1" }, "return": "minimal" }),
    )
    .await;
    assert_eq!((is_error, body), (false, json!({ "affected": 1 })));
}

#[tokio::test]
async fn unknown_or_missing_write_arguments_are_refused_and_change_nothing() {
    let c = components().await;
    let update = tool_name(&c, "update_items");
    let before = item_count().await;

    // A misspelled `and` would otherwise be dropped, widening the update from
    // one row to every row matching `filters`.
    let (is_error, body) = call_json(
        &c,
        &update,
        json!({ "values": { "category": "widened" }, "filters": { "id": "gt.0" }, "annd": "(id.eq.1)" }),
    )
    .await;
    assert!(is_error, "{body}");
    assert_eq!(body["error"]["code"], "PGRST100");

    // No `values`: a clean body error, not a SQL syntax error.
    let (is_error, body) = call_json(&c, &update, json!({ "filters": { "id": "eq.1" } })).await;
    assert!(is_error, "{body}");
    assert_eq!(body["error"]["code"], "PGRST102");

    let (is_error, body) =
        call_json(&c, &tool_name(&c, "list_items"), json!({ "selct": "id" })).await;
    assert!(is_error, "{body}");

    // Another tool's argument is unknown here too. `values` on a create used
    // to pass, leaving an INSERT with no rows: a row of defaults.
    let create = tool_name(&c, "create_items");
    for (tool, args) in [
        (&create, json!({ "values": { "name": "x", "price": 1 } })),
        (&create, json!({ "rows": { "name": "x", "price": 1 }, "filters": { "id": "eq.1" } })),
        (&create, json!({})),
        (&tool_name(&c, "create_empty_table"), json!({})),
        (&tool_name(&c, "list_items"), json!({ "rows": { "name": "x" } })),
        (&tool_name(&c, "delete_items"), json!({ "filters": { "id": "eq.-1" }, "values": {} })),
    ] {
        let (is_error, body) = call_json(&c, tool, args.clone()).await;
        assert!(is_error, "{tool} {args}: {body}");
        let code = body["error"]["code"].as_str().unwrap();
        assert!(code == "PGRST100" || code == "PGRST102", "{tool} {args}: {body}");
    }

    let (_, widened) = call_json(
        &c,
        &tool_name(&c, "list_items"),
        json!({ "filters": { "category": "eq.widened" } }),
    )
    .await;
    assert_eq!(widened, json!([]));
    assert_eq!(item_count().await, before);
}

#[tokio::test]
async fn array_parameters_are_described_as_array_literals() {
    let c = components().await;
    let tools = build_mcp_tools(&c.cache.load(), &c.config);
    let variadic = tools
        .iter()
        .find(|t| t.name.ends_with("call_sum_variadic"))
        .unwrap();
    let nums = &variadic.input_schema["properties"]["nums"];
    assert_eq!(nums["type"], "string");
    assert!(nums["description"].as_str().unwrap().contains("array literal"));
}

#[tokio::test]
async fn mcp_metadata_is_not_an_authentication_bypass() {
    let dsn = test_dsn();
    setup_test_db(&dsn).await;
    let secret = "metadata-regression-secret-at-least-32-bytes";
    let config = pgvis_lib::pgvis_core::Config {
        schemas: vec!["test".into()],
        jwt_secret: Some(secret.into()),
        ..Default::default()
    };
    let components = pgvis_lib::Builder::new(&dsn)
        .config(config)
        .with_mcp_http()
        .build_components()
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server =
        tokio::spawn(async move { axum::serve(listener, components.router).await.unwrap() });
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap();

    // Unauthenticated POST /mcp must be rejected at the HTTP auth layer
    // before any MCP session is allocated.
    let unauth = client
        .post(&url)
        .header("accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"auth-regression","version":"1"}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Direct handle_tool_call without auth must also reject BEFORE tool-name parsing.
    let denied = handle_tool_call(
        &McpToolCall {
            name: "totally_nonexistent_tool".into(),
            arguments: json!({}),
        },
        &components.cache.load(),
        &components.dialect,
        &components.config,
        &*components.backend,
    )
    .await;
    assert!(denied.is_error);
    let err_text = match &denied.content[0] {
        pgvis_lib::pgvis_mcp::McpContent::Text { text } => text,
    };
    assert!(
        err_text.contains("Anonymous access is disabled"),
        "expected pre-auth denial, got: {err_text}"
    );

    // Cross-origin requests with an unlisted Origin header are rejected.
    let user = std::env::var("USER").unwrap_or_else(|_| "postgres".into());
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &json!({ "role": user, "exp": exp }),
        &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
    )
    .unwrap();
    let bad_origin = client
        .post(&url)
        .bearer_auth(&token)
        .header("origin", "https://evil.example")
        .header("accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"auth-regression","version":"1"}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), reqwest::StatusCode::FORBIDDEN);

    // Authenticated request without disallowed Origin succeeds.
    let initialized = client
        .post(&url)
        .bearer_auth(&token)
        .header("accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"auth-regression","version":"1"}}}))
        .send()
        .await
        .unwrap();
    assert!(
        initialized.status().is_success(),
        "got {}",
        initialized.status()
    );
    server.abort();
}
