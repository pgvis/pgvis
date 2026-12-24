//! The `pgvis mcp` binary over real stdio: protocol purity and shutdown.
#![cfg(all(unix, feature = "mcp"))]

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{setup_test_db, test_dsn};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

struct Cli {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: tokio::io::Lines<BufReader<ChildStdout>>,
    next: u64,
}

impl Cli {
    async fn spawn(extra: &[&str]) -> Self {
        let dsn = test_dsn();
        setup_test_db(&dsn).await;
        let mut command = Command::new(env!("CARGO_BIN_EXE_pgvis"));
        // Only what this test sets: a developer's PGVIS_* must not leak in.
        for (key, _) in std::env::vars() {
            if key.starts_with("PGVIS_") {
                command.env_remove(key);
            }
        }
        let mut child = command
            .args(["--dsn", &dsn, "mcp", "--schema", "test"])
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn pgvis");
        let stdin = child.stdin.take();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Self {
            child,
            stdin,
            lines,
            next: 0,
        }
    }

    async fn send(&mut self, message: Value) {
        let stdin = self.stdin.as_mut().unwrap();
        stdin
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Value {
        self.next += 1;
        let id = self.next;
        self.send(json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .await;
        loop {
            let line = tokio::time::timeout(Duration::from_secs(20), self.lines.next_line())
                .await
                .expect("no reply")
                .unwrap()
                .expect("stdout closed");
            // Anything but JSON-RPC on stdout (a log line, say) breaks clients.
            let message: Value =
                serde_json::from_str(&line).expect("stdout must be JSON-RPC only");
            // A JSON log line would parse too: every line must be a message.
            assert_eq!(message["jsonrpc"], "2.0", "not JSON-RPC: {line}");
            assert!(
                message.get("method").is_some() || message.get("id").is_some(),
                "not JSON-RPC: {line}"
            );
            if message["id"] == json!(id) {
                return message["result"].clone();
            }
        }
    }

    async fn initialize(&mut self) {
        let result = self
            .rpc(
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "mcp-stdio-test", "version": "1" }
                }),
            )
            .await;
        assert_eq!(result["serverInfo"]["name"], "pgvis");
        self.send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .await;
    }

    /// The exit code, or `None` if the process is still running after 10s.
    async fn exit_code(&mut self) -> Option<i32> {
        tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .ok()
            .and_then(|status| status.unwrap().code())
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.id().expect("running").to_string();
        let status = std::process::Command::new("kill")
            .args([signal, &pid])
            .status()
            .unwrap();
        assert!(status.success());
    }
}

#[tokio::test]
async fn the_cli_serves_tools_over_stdio_and_exits_when_stdin_closes() {
    let mut mcp = Cli::spawn(&[]).await;
    mcp.initialize().await;

    let tools = mcp.rpc("tools/list", json!({})).await;
    assert!(
        tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "test-create_items")
    );
    let result = mcp
        .rpc(
            "tools/call",
            json!({ "name": "test-call_add", "arguments": { "a": 2, "b": 3 } }),
        )
        .await;
    assert_eq!(result["content"][0]["text"], "5");

    mcp.stdin = None; // EOF
    assert_eq!(mcp.exit_code().await, Some(0));
}

#[tokio::test]
async fn read_only_flag_removes_the_write_tools() {
    let mut mcp = Cli::spawn(&["--read-only"]).await;
    mcp.initialize().await;
    let tools = mcp.rpc("tools/list", json!({})).await;
    assert!(
        tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["name"].as_str().unwrap().starts_with("test-list_"))
    );
    let result = mcp
        .rpc(
            "tools/call",
            json!({ "name": "test-delete_items", "arguments": { "filters": { "id": "eq.1" } } }),
        )
        .await;
    assert_eq!(result["isError"], true);
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("PGRST303")
    );
}

/// The client keeps stdin open, as an MCP host does. The server used to log
/// that it had stopped and then hang until the pipe closed.
#[tokio::test]
async fn a_signal_stops_the_server_while_stdin_stays_open() {
    for signal in ["-TERM", "-INT"] {
        // Right after `initialize`, and on a session that has been used.
        for warm in [false, true] {
            let mut mcp = Cli::spawn(&[]).await;
            mcp.initialize().await;
            if warm {
                mcp.rpc("tools/list", json!({})).await;
            }
            mcp.signal(signal);
            assert_eq!(
                mcp.exit_code().await,
                Some(0),
                "{signal} (warm session: {warm}) did not stop the server"
            );
        }
    }
}
