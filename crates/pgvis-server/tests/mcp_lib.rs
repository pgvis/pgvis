//! `Builder::build_mcp_server()`, the embedding path: the server an application
//! gets from the library, driven over an in-memory transport and directly.
#![cfg(feature = "mcp")]

mod common;

use common::{setup_test_db, test_dsn};
use pgvis_lib::pgvis_core::Config;
use pgvis_lib::pgvis_mcp::{McpContent, McpServer, McpToolCall, build_mcp_tools, handle_tool_call};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// A newline-delimited JSON-RPC client over one end of a duplex pipe, with the
/// server (as `serve_stdio` runs it) on the other end.
struct Wire {
    lines: tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    task: tokio::task::JoinHandle<bool>,
    next: u64,
}

impl Wire {
    fn connect(server: McpServer) -> Self {
        let (client, host) = tokio::io::duplex(1 << 20);
        let (from_client, to_client) = tokio::io::split(host);
        // `true` when the service ran and stopped cleanly.
        let task = tokio::spawn(async move {
            match rmcp::serve_server(server, (from_client, to_client)).await {
                Ok(running) => running.waiting().await.is_ok(),
                Err(_) => false,
            }
        });
        let (read, writer) = tokio::io::split(client);
        Self {
            lines: BufReader::new(read).lines(),
            writer,
            task,
            next: 0,
        }
    }

    async fn send(&mut self, message: Value) {
        self.writer
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        self.next += 1;
        let id = self.next;
        self.send(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .await;
        loop {
            let line = self
                .lines
                .next_line()
                .await
                .unwrap()
                .expect("server closed");
            let message: Value = serde_json::from_str(&line).expect("only JSON-RPC on the wire");
            if message["id"] == json!(id) {
                return match message.get("error") {
                    Some(error) => Err(error.clone()),
                    None => Ok(message["result"].clone()),
                };
            }
        }
    }

    async fn initialize(&mut self) -> Value {
        let result = self
            .rpc(
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "mcp-lib-test", "version": "1" }
                }),
            )
            .await
            .unwrap();
        self.send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .await;
        result
    }

    async fn call(&mut self, name: &str, arguments: Value) -> (bool, Value) {
        let result = self
            .rpc(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await
            .unwrap();
        let text = result["content"][0]["text"].as_str().unwrap_or_default();
        (
            result["isError"] == json!(true),
            serde_json::from_str(text).unwrap_or_else(|_| json!(text)),
        )
    }
}

async fn postgres_server(config: Config) -> McpServer {
    let dsn = test_dsn();
    setup_test_db(&dsn).await;
    pgvis_lib::Builder::new(&dsn)
        .config(config)
        .build_mcp_server()
        .await
        .expect("build_mcp_server")
}

#[tokio::test]
async fn the_library_server_speaks_mcp_over_any_transport() {
    let server = postgres_server(Config {
        schemas: vec!["test".into()],
        ..Default::default()
    })
    .await;
    let mut wire = Wire::connect(server);

    let init = wire.initialize().await;
    assert_eq!(init["serverInfo"]["name"], "pgvis");

    let tools = wire.rpc("tools/list", json!({})).await.unwrap();
    let names: Vec<&str> = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"test-list_items") && names.contains(&"test-call_add"));
    // The stdio server attaches no pub/sub backend.
    assert!(!names.iter().any(|n| n.starts_with("pubsub_")));

    let (failed, rows) = wire
        .call(
            "test-list_items",
            json!({ "select": "id", "filters": { "id": "in.(1,2)" }, "order": "id" }),
        )
        .await;
    assert!(
        !failed && rows == json!([{ "id": 1 }, { "id": 2 }]),
        "{rows}"
    );
    assert_eq!(
        wire.call("test-call_add", json!({ "a": 20, "b": 22 }))
            .await,
        (false, json!(42))
    );
    let (failed, refused) = wire.call("test-delete_items", json!({})).await;
    assert!(
        failed && refused["error"]["code"] == "PGRST100",
        "{refused}"
    );

    let columns = wire
        .rpc(
            "resources/read",
            json!({ "uri": "pgvis://test/items/columns" }),
        )
        .await
        .unwrap();
    assert!(
        columns["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("\"price\"")
    );

    // Closing the transport ends the service cleanly.
    let Wire {
        writer,
        lines,
        task,
        ..
    } = wire;
    drop((writer, lines));
    assert!(task.await.unwrap(), "service should stop without an error");
}

#[tokio::test]
async fn the_library_server_honours_read_only_and_the_anonymous_role() {
    // Read-only: the write and function tools are gone and refused.
    let server = postgres_server(Config {
        schemas: vec!["test".into()],
        read_only: true,
        ..Default::default()
    })
    .await;
    let mut wire = Wire::connect(server);
    wire.initialize().await;
    let tools = wire.rpc("tools/list", json!({})).await.unwrap();
    assert!(
        tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["name"].as_str().unwrap().starts_with("test-list_"))
    );
    let (failed, refused) = wire
        .call(
            "test-create_items",
            json!({ "rows": { "name": "x", "price": 1 } }),
        )
        .await;
    assert!(
        failed && refused["error"]["code"] == "PGRST303",
        "{refused}"
    );

    // `anon_role`: every call runs as that role, not as the DSN's login role.
    let server = postgres_server(Config {
        schemas: vec!["test_mcp".into()],
        anon_role: Some("pgvis_test_anon".into()),
        ..Default::default()
    })
    .await;
    let mut wire = Wire::connect(server);
    wire.initialize().await;
    let (_, who) = wire.call("test_mcp-call_whoami", json!({})).await;
    assert_eq!(who["role"], "pgvis_test_anon");
    let (failed, denied) = wire.call("test_mcp-list_notes", json!({})).await;
    assert!(failed && denied["error"]["code"] == "42501", "{denied}");

    // A JWT secret with no anonymous role: stdio has no token, so it is refused.
    let server = postgres_server(Config {
        schemas: vec!["test".into()],
        jwt_secret: Some("mcp-lib-test-secret-of-at-least-32-bytes".into()),
        ..Default::default()
    })
    .await;
    let mut wire = Wire::connect(server);
    wire.initialize().await;
    assert!(wire.rpc("tools/list", json!({})).await.is_err());
    let (failed, refused) = wire.call("test-list_items", json!({})).await;
    assert!(
        failed && refused["error"]["code"] == "PGRST302",
        "{refused}"
    );
}

#[tokio::test]
async fn the_library_server_runs_on_sqlite() {
    let path = std::env::temp_dir().join(format!("pgvis-mcp-lib-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let seed = pgvis_lib::pgvis_sqlite::SqliteBackend::open(path.to_str().unwrap())
        .await
        .unwrap();
    seed.execute_raw(
        "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
         CREATE TABLE books (id INTEGER PRIMARY KEY, author_id INTEGER NOT NULL REFERENCES authors(id), title TEXT, pages INTEGER);
         INSERT INTO authors VALUES (1, 'Le Guin'), (2, 'Banks');
         INSERT INTO books VALUES (1, 1, 'The Dispossessed', 387), (2, 2, 'Consider Phlebas', 471);",
    )
    .await
    .unwrap();
    drop(seed);

    let server = pgvis_lib::Builder::new(format!("sqlite:{}", path.display()))
        .schemas(vec!["main"])
        .build_mcp_server()
        .await
        .unwrap();
    let names: Vec<String> = build_mcp_tools(&server.cache.load(), &server.config)
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(names.contains(&"main-list_books".to_string()), "{names:?}");
    assert!(
        names.contains(&"main-create_authors".to_string()),
        "{names:?}"
    );

    // The tool pipeline, called directly as an embedding application may.
    let run = |name: &'static str, arguments: Value| {
        let server = server.clone();
        async move {
            let call = McpToolCall {
                name: name.to_string(),
                arguments,
            };
            let result = handle_tool_call(
                &call,
                &server.cache.load(),
                &server.dialect,
                &server.config,
                &*server.backend,
            )
            .await;
            let McpContent::Text { text } = &result.content[0];
            (
                result.is_error,
                serde_json::from_str::<Value>(text).unwrap(),
            )
        }
    };
    assert_eq!(
        run(
            "main-list_books",
            json!({ "select": "title,authors(name)", "filters": { "pages": "gt.400" } })
        )
        .await,
        (
            false,
            json!([{ "title": "Consider Phlebas", "authors": { "name": "Banks" } }])
        )
    );
    let (failed, created) = run("main-create_authors", json!({ "rows": { "name": "Lem" } })).await;
    assert!(!failed && created[0]["name"] == "Lem", "{created}");
    let (failed, updated) = run(
        "main-update_authors",
        json!({ "values": { "name": "Stanislaw Lem" }, "filters": { "name": "eq.Lem" } }),
    )
    .await;
    assert!(
        !failed && updated[0]["name"] == "Stanislaw Lem",
        "{updated}"
    );
    let (failed, _) = run("main-delete_authors", json!({})).await;
    assert!(failed, "an unfiltered delete must be refused");
    assert_eq!(
        run(
            "main-delete_authors",
            json!({ "filters": { "name": "like.Stan*" }, "return": "minimal" })
        )
        .await,
        (false, json!({ "affected": 1 }))
    );

    // And over the wire.
    let mut wire = Wire::connect(server);
    wire.initialize().await;
    let (failed, rows) = wire
        .call("main-list_authors", json!({ "order": "id" }))
        .await;
    assert!(!failed && rows.as_array().unwrap().len() == 2, "{rows}");
    let _ = std::fs::remove_file(&path);
}
