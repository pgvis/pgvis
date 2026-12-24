//! Opt-in isolated streaming-replication fixture. Requires PostgreSQL tools in PATH.
//! Run: cargo test -p pgvis-server --test failover -- --ignored --nocapture

use pgvis_core::{
    Backend,
    backend::ExecContext,
    config::{PoolConfig, ReplicaConfig},
};
use pgvis_lib::pgvis_postgres::PgReplicaBackend;
use std::{path::PathBuf, process::Command, time::Duration};

struct Cluster {
    root: PathBuf,
    primary_port: u16,
    standby_port: u16,
}
impl Cluster {
    fn command(program: &str, args: &[&str]) {
        let output = Command::new(program)
            .args(args)
            .output()
            .expect("PostgreSQL test tool missing");
        assert!(
            output.status.success(),
            "{program} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    fn start(&self, name: &str, port: u16) {
        let data = self.root.join(name);
        Self::command(
            "pg_ctl",
            &[
                "-D",
                data.to_str().unwrap(),
                "-l",
                self.root.join(format!("{name}.log")).to_str().unwrap(),
                "-o",
                &format!("-p {port} -h 127.0.0.1 -k {}", self.root.display()),
                "-w",
                "-t",
                "15",
                "start",
            ],
        );
    }
    fn control(&self, name: &str, action: &str) {
        Self::command(
            "pg_ctl",
            &[
                "-D",
                self.root.join(name).to_str().unwrap(),
                "-w",
                "-t",
                "15",
                "-m",
                "fast",
                action,
            ],
        );
    }
    fn new() -> Self {
        fn port() -> u16 {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        }
        // The tests in this file run concurrently: one directory per cluster.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "pgvis-ha-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir(&root).expect("fixture directory must be new");
        let c = Self {
            root,
            primary_port: port(),
            standby_port: port(),
        };
        let primary = c.root.join("primary");
        Self::command(
            "initdb",
            &[
                "-D",
                primary.to_str().unwrap(),
                "-U",
                "pgvis_ha",
                "-A",
                "trust",
                "--no-locale",
            ],
        );
        std::fs::write(
            primary.join("postgresql.auto.conf"),
            "wal_level=replica\nmax_wal_senders=4\nmax_connections=40\nhot_standby=on\n",
        )
        .unwrap();
        c.start("primary", c.primary_port);
        Self::command(
            "pg_basebackup",
            &[
                "-D",
                c.root.join("standby").to_str().unwrap(),
                "-h",
                "127.0.0.1",
                "-p",
                &c.primary_port.to_string(),
                "-U",
                "pgvis_ha",
                "-X",
                "stream",
                "-R",
            ],
        );
        c.start("standby", c.standby_port);
        c
    }
    fn dsn(&self, port: u16) -> String {
        format!("host=127.0.0.1 port={port} user=pgvis_ha dbname=postgres sslmode=disable")
    }
    fn writer_dsn(&self) -> String {
        format!(
            "host=127.0.0.1,127.0.0.1 port={},{} user=pgvis_ha dbname=postgres sslmode=disable target_session_attrs=read-write",
            self.primary_port, self.standby_port
        )
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        for name in ["standby", "primary"] {
            let _ = Command::new("pg_ctl")
                .args([
                    "-D",
                    self.root.join(name).to_str().unwrap(),
                    "-w",
                    "-t",
                    "10",
                    "-m",
                    "immediate",
                    "stop",
                ])
                .output();
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
async fn connect(dsn: &str) -> tokio_postgres::Client {
    let (client, driver) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(driver);
    client
}
async fn eventually(label: &str, mut check: impl AsyncFnMut() -> bool) {
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    while !check().await {
        assert!(tokio::time::Instant::now() < end, "timed out: {label}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
#[ignore = "starts disposable PostgreSQL primary and streaming standby"]
async fn replica_lag_recovery_primary_loss_and_external_promotion() {
    let cluster = Cluster::new();
    let primary = connect(&cluster.dsn(cluster.primary_port)).await;
    let standby = connect(&cluster.dsn(cluster.standby_port)).await;
    primary.batch_execute("CREATE TABLE ha_rows(id int primary key, payload text); CREATE SEQUENCE attempts; CREATE FUNCTION attempted_write() RETURNS json LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval('attempts'); PERFORM pg_sleep(2); RETURN '[1]'::json; END $$;").await.unwrap();
    let pool = PoolConfig {
        size: 3,
        timeout_ms: 500,
        query_timeout_ms: 300,
        ..Default::default()
    };
    let replicas = ReplicaConfig {
        replica_dsns: vec![cluster.dsn(cluster.standby_port)],
        primary_reads: false,
        discovery: None,
        health_check_interval_ms: 50,
        max_replication_lag_bytes: 4096,
    };
    let backend = PgReplicaBackend::new(&cluster.writer_dsn(), &pool, &replicas).unwrap();
    eventually("streaming standby eligible", async || {
        backend.eligible_readers() == 1
    })
    .await;
    let reader = backend.reader_pool_status();
    assert_eq!(reader.len(), 1);
    assert!(reader[0].eligible && !reader[0].is_primary);
    assert_eq!(reader[0].pool.hard_max_size, 3);
    standby
        .batch_execute("SELECT pg_wal_replay_pause()")
        .await
        .unwrap();
    primary
        .batch_execute(
            "INSERT INTO ha_rows SELECT n, repeat(md5(n::text), 50) FROM generate_series(1,1000) n",
        )
        .await
        .unwrap();
    eventually("paused standby excluded", async || {
        backend.eligible_readers() == 0
    })
    .await;
    assert!(!backend.reader_pool_status()[0].eligible);
    let result = backend
        .execute(
            &ExecContext::default(),
            "SELECT json_build_array(count(*)) AS body FROM ha_rows",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(result.body, serde_json::json!([1000]));
    standby
        .batch_execute("SELECT pg_wal_replay_resume()")
        .await
        .unwrap();
    eventually("recovered standby eligible", async || {
        backend.eligible_readers() == 1
    })
    .await;
    let mutation = ExecContext {
        is_mutation: true,
        ..Default::default()
    };
    let failure = backend
        .execute(&mutation, "SELECT attempted_write() AS body", &[])
        .await
        .unwrap_err();
    assert_eq!(failure.http_status(), 504);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(
        primary
            .query_one("SELECT last_value FROM attempts", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1,
        "timed-out mutation was replayed"
    );
    cluster.control("primary", "stop");
    eventually("unknown lag after writer outage excluded", async || {
        backend.eligible_readers() == 0
    })
    .await;
    let failure = backend
        .execute(&mutation, "SELECT '[]'::json AS body", &[])
        .await
        .unwrap_err();
    assert_eq!(failure.http_status(), 503);
    cluster.control("standby", "promote");
    eventually("external promotion available to writer DSN", async || {
        backend
            .execute(
                &mutation,
                "SELECT json_build_array(pg_is_in_recovery()) AS body",
                &[],
            )
            .await
            .is_ok_and(|r| r.body == serde_json::json!([false]))
    })
    .await;
    // Promotion leaves pg_last_wal_replay_lsn non-NULL; it is no longer a
    // replaying standby and must not remain in the replica routing set.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        backend.eligible_readers(),
        0,
        "promoted endpoint still accepted as a standby"
    );
    let result = backend.execute(&mutation, "WITH inserted AS (INSERT INTO ha_rows VALUES (1001, 'after promotion') RETURNING id) SELECT json_agg(id) AS body FROM inserted", &[]).await.unwrap();
    assert_eq!(result.body, serde_json::json!([1001]));
    assert_eq!(
        standby
            .query_one("SELECT count(*) FROM ha_rows", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1001
    );
    drop(backend);
    drop(primary);
    drop(standby);
}

/// The same routing through the library's MCP tools: reads on the standby,
/// writes and volatile functions on the primary, and the primary again when
/// no standby is left.
#[tokio::test]
#[ignore = "starts disposable PostgreSQL primary and streaming standby"]
async fn mcp_tools_read_from_the_standby_and_write_to_the_primary() {
    use pgvis_lib::pgvis_mcp::{McpContent, McpToolCall, handle_tool_call};
    use serde_json::json;

    let cluster = Cluster::new();
    let primary = connect(&cluster.dsn(cluster.primary_port)).await;
    primary
        .batch_execute(
            "CREATE TABLE notes(id int primary key, body text);
             CREATE FUNCTION in_recovery() RETURNS boolean STABLE LANGUAGE sql AS 'SELECT pg_is_in_recovery()';
             CREATE FUNCTION write_note(note_id int) RETURNS boolean VOLATILE LANGUAGE sql AS
               'INSERT INTO notes VALUES (note_id, ''rpc'') RETURNING pg_is_in_recovery()';",
        )
        .await
        .unwrap();
    let config = pgvis_core::Config {
        schemas: vec!["public".into()],
        replica: ReplicaConfig {
            replica_dsns: vec![cluster.dsn(cluster.standby_port)],
            primary_reads: false,
            discovery: None,
            health_check_interval_ms: 50,
            max_replication_lag_bytes: 1 << 20,
        },
        ..Default::default()
    };
    let c = pgvis_lib::Builder::new(cluster.writer_dsn())
        .config(config)
        .insecure_no_auth()
        .build_components()
        .await
        .unwrap();
    let tool = async |name: &str, arguments: serde_json::Value| {
        let call = McpToolCall {
            name: name.to_string(),
            arguments,
        };
        let result =
            handle_tool_call(&call, &c.cache.load(), &c.dialect, &c.config, &*c.backend).await;
        let McpContent::Text { text } = &result.content[0];
        assert!(!result.is_error, "{name}: {text}");
        serde_json::from_str::<serde_json::Value>(text).unwrap()
    };
    let eligible = || c.backend.reader_pool_status().iter().filter(|r| r.eligible).count();
    eventually("standby eligible", async || eligible() == 1).await;

    // A STABLE function is a read: every call lands on the standby.
    for _ in 0..10 {
        assert_eq!(tool("public-call_in_recovery", json!({})).await, json!(true));
    }
    // Writes and VOLATILE functions run on the primary.
    assert_eq!(
        tool("public-create_notes", json!({ "rows": { "id": 1, "body": "tool" }, "select": "id" })).await,
        json!([{ "id": 1 }])
    );
    assert_eq!(tool("public-call_write_note", json!({ "note_id": 2 })).await, json!(false));
    eventually("standby replays the writes", async || {
        tool("public-list_notes", json!({ "select": "id", "order": "id" })).await
            == json!([{ "id": 1 }, { "id": 2 }])
    })
    .await;

    // That read would look the same from the primary. Freeze the standby and
    // write once more: a table read that does not see the row came from the
    // standby (one small write stays well inside the lag limit).
    let standby = connect(&cluster.dsn(cluster.standby_port)).await;
    standby.batch_execute("SELECT pg_wal_replay_pause()").await.unwrap();
    tool("public-create_notes", json!({ "rows": { "id": 3, "body": "unseen" } })).await;
    let third = json!({ "select": "id", "filters": { "id": "eq.3" } });
    for _ in 0..10 {
        assert_eq!(eligible(), 1, "the frozen standby must stay eligible");
        assert_eq!(tool("public-list_notes", third.clone()).await, json!([]));
    }
    standby.batch_execute("SELECT pg_wal_replay_resume()").await.unwrap();
    eventually("standby replays the third write", async || {
        tool("public-list_notes", third.clone()).await == json!([{ "id": 3 }])
    })
    .await;
    drop(standby);

    // With the standby gone, reads fall back to the primary without errors.
    cluster.control("standby", "stop");
    eventually("stopped standby excluded", async || eligible() == 0).await;
    assert_eq!(tool("public-call_in_recovery", json!({})).await, json!(false));
    assert_eq!(
        tool("public-list_notes", json!({ "select": "id", "filters": { "id": "eq.2" } })).await,
        json!([{ "id": 2 }])
    );
    drop(c);
    drop(primary);
}
