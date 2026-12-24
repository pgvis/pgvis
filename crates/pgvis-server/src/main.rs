//! pgvis — narrate a Postgres (or SQLite) database over REST, OpenAPI, and MCP.
//!
//! This binary uses [`pgvis_lib`] as its library, ensuring the same code path
//! that end-users get when embedding pgvis in their own applications.

use clap::Parser;
use pgvis_core::Config;
use tokio_util::sync::CancellationToken;

/// pgvis — narrate a database over REST, OpenAPI, and MCP.
#[derive(Parser)]
#[command(name = "pgvis", version, about)]
struct Cli {
    /// Database DSN (`postgres://...` or `sqlite:///path.db`).
    #[arg(short, long, env = "PGVIS_DSN")]
    dsn: String,

    /// Path to config file (TOML). Falls back to PGVIS_* env vars.
    #[arg(short, long, env = "PGVIS_CONFIG")]
    config: Option<std::path::PathBuf>,

    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(clap::Subcommand)]
enum Cmd {
    /// Start the HTTP server (REST + optional MCP over Streamable HTTP).
    Serve {
        /// Bind address for the HTTP server. Loopback by default; pass e.g.
        /// `0.0.0.0:3000` to expose it.
        #[arg(short, long, default_value = "127.0.0.1:3000", env = "PGVIS_BIND")]
        bind: String,

        /// Serve without `jwt_secret` or `anon_role`. Every request then runs
        /// as the DSN's own role (often the table owner, bypassing RLS), so
        /// this must be asked for explicitly.
        #[arg(long, env = "PGVIS_INSECURE_NO_AUTH")]
        insecure_no_auth: bool,

        /// Which database schemas to expose (comma-separated or repeated).
        /// Defaults to "public".
        #[arg(short, long, env = "PGVIS_SCHEMAS", value_delimiter = ',')]
        schema: Vec<String>,

        /// Also serve MCP over Streamable HTTP at /mcp endpoint.
        #[arg(long, default_value = "false", env = "PGVIS_MCP_HTTP")]
        mcp_http: bool,

        /// Read replica DSNs for load balancing (repeated or comma-separated).
        /// Enables lag-aware read routing across replicas.
        #[arg(long, env = "PGVIS_REPLICA_DSNS", value_delimiter = ',')]
        replica_dsn: Vec<String>,

        /// Enable the in-memory data cache for read queries.
        #[arg(long, env = "PGVIS_CACHE_ENABLED")]
        cache_enabled: bool,

        /// Cache TTL in seconds (how long entries live before expiring).
        #[arg(long, env = "PGVIS_CACHE_TTL")]
        cache_ttl: Option<u64>,

        /// Maximum number of entries the cache can hold.
        #[arg(long, env = "PGVIS_CACHE_MAX_ENTRIES")]
        cache_max_entries: Option<u64>,

        /// Also cache list/collection queries (not just primary key lookups).
        #[arg(long, env = "PGVIS_CACHE_LISTS")]
        cache_lists: bool,

        /// Enable the pub/sub subsystem (Postgres LISTEN/NOTIFY).
        /// Exposes REST SSE endpoints at /pubsub/{channel} and MCP tools.
        #[arg(long, env = "PGVIS_PUBSUB_ENABLED")]
        pubsub_enabled: bool,

        /// Channel name prefix for pub/sub (default: "pgvis:").
        /// All Postgres LISTEN/NOTIFY channels are prefixed with this value.
        #[arg(long, env = "PGVIS_PUBSUB_CHANNEL_PREFIX")]
        pubsub_channel_prefix: Option<String>,
    },
    /// Run MCP server over stdio (for Claude Desktop / agent integrations).
    #[cfg(feature = "mcp")]
    Mcp {
        /// Which database schemas to expose. Defaults to "public" (or "main"
        /// for SQLite). Overrides any `schemas` value from the config file or
        /// `PGVIS_SCHEMAS`.
        #[arg(short, long, env = "PGVIS_SCHEMAS", value_delimiter = ',')]
        schema: Vec<String>,

        /// Expose only read tools (no create/update/delete/RPC). Suitable for
        /// LLMs that should browse but not mutate. Equivalent to setting
        /// `read_only = true` in the config.
        #[arg(long, default_value = "false")]
        read_only: bool,
    },
    /// Print the OpenAPI 3.0 document and exit.
    Openapi,
    /// Dump the introspected schema cache as JSON.
    Inspect,
}

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run());
    // `pgvis mcp` parks a blocking thread on stdin. Waiting for it on drop
    // would hang a SIGTERM/Ctrl-C until the client closed the pipe.
    runtime.shutdown_background();
    result
}

async fn run() -> anyhow::Result<()> {
    // Initialize tracing. We always write to stderr — the `mcp` subcommand
    // uses stdout for the JSON-RPC protocol stream, and `openapi`/`inspect`
    // print their JSON output to stdout. Logs on stdout would corrupt any of
    // those. stderr is the right channel in every case; for `serve` it's
    // equally fine because HTTP responses go over the network, not stdout.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pgvis=info,tower_http=info".into()),
        )
        .with_writer(std::io::stderr)
        .json()
        .init();

    let cli = Cli::parse();
    warn_if_cli_dsn_has_credentials();
    let mut config = load_config(cli.config.as_deref())?;

    match cli.cmd.unwrap_or_else(default_serve_from_env) {
        Cmd::Serve {
            bind,
            insecure_no_auth,
            schema,
            mcp_http,
            replica_dsn,
            cache_enabled,
            cache_ttl,
            cache_max_entries,
            cache_lists,
            pubsub_enabled,
            pubsub_channel_prefix,
        } => {
            // Override schemas from CLI if provided
            if !schema.is_empty() {
                config.schemas = schema;
            }

            // Override replica DSNs from CLI if provided
            if !replica_dsn.is_empty() {
                config.replica.replica_dsns = replica_dsn;
            }

            // Override cache settings from CLI if provided
            if cache_enabled {
                config.cache.enabled = true;
            }
            if let Some(ttl) = cache_ttl {
                config.cache.ttl_seconds = ttl;
            }
            if let Some(max) = cache_max_entries {
                config.cache.max_entries = max;
            }
            if cache_lists {
                config.cache.cache_lists = true;
            }

            // Override pub/sub settings from CLI if provided
            if pubsub_enabled {
                config.pubsub.enabled = true;
            }
            if let Some(prefix) = pubsub_channel_prefix {
                config.pubsub.channel_prefix = prefix;
            }

            if config.jwt_secret.is_none() && config.anon_role.is_none() && !insecure_no_auth {
                anyhow::bail!(
                    "refusing to serve without auth: set jwt_secret and/or anon_role, \
                     or pass --insecure-no-auth to run every request as the DSN's role"
                );
            }

            tracing::info!(
                dsn = %redact_dsn(&cli.dsn),
                bind = %bind,
                schemas = ?config.schemas,
                replicas = config.replica.replica_dsns.len(),
                mcp_http,
                pubsub = config.pubsub.enabled,
                "starting pgvis server",
            );

            let shutdown = CancellationToken::new();
            let mut builder = pgvis_lib::Builder::new(&cli.dsn)
                .config(config)
                .with_shutdown(shutdown.clone());
            if insecure_no_auth {
                builder = builder.insecure_no_auth();
            }

            #[cfg(feature = "mcp")]
            if mcp_http {
                builder = builder.with_mcp_http();
            }

            let components = builder.build_components().await?;

            // SIGUSR1 reloads the schema cache (as PostgREST does).
            #[cfg(unix)]
            {
                let reloader = components.reloader.clone();
                let mut usr1 =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())?;
                tokio::spawn(async move {
                    while usr1.recv().await.is_some() {
                        tracing::info!("SIGUSR1: reloading the schema cache");
                        reloader.reload();
                    }
                });
            }

            // Server-level DDoS & resilience layers:
            // - CatchPanicLayer prevents handler panics from tearing down connections
            // - ConcurrencyLimitLayer caps total concurrent in-flight requests
            // - DefaultBodyLimit caps non-streaming request bodies at 2 MiB
            let app = components
                .router
                .layer(axum::extract::DefaultBodyLimit::max(2 * 1024 * 1024))
                .layer(tower::limit::ConcurrencyLimitLayer::new(1024))
                .layer(tower_http::catch_panic::CatchPanicLayer::new());

            let listener = tokio::net::TcpListener::bind(&bind).await?;
            tracing::info!("listening on {bind}");
            // Cancel SSE/MCP streams and finish in-flight requests on SIGTERM / Ctrl-C.
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    shutdown_signal().await;
                    shutdown.cancel();
                })
                .await?;
        }

        #[cfg(feature = "mcp")]
        Cmd::Mcp { schema, read_only } => {
            // CLI flags override anything coming from the config layer.
            if !schema.is_empty() {
                config.schemas = schema;
            }
            if read_only {
                config.read_only = true;
            }

            tracing::info!(
                dsn = %redact_dsn(&cli.dsn),
                schemas = ?config.schemas,
                read_only = config.read_only,
                "starting pgvis MCP server (stdio)",
            );

            let mcp_server = pgvis_lib::Builder::new(&cli.dsn)
                .config(config)
                .build_mcp_server()
                .await?;

            pgvis_lib::pgvis_mcp::serve_stdio(mcp_server)
                .await
                .map_err(|e| anyhow::anyhow!(e))?;
        }

        Cmd::Openapi => {
            let (cache, config) = pgvis_lib::Builder::new(&cli.dsn)
                .config(config)
                .introspect_only()
                .await?;

            let spec = pgvis_lib::pgvis_router::openapi::generate_spec(&cache, &config);
            let json = serde_json::to_string_pretty(&spec)?;
            println!("{json}");
        }

        Cmd::Inspect => {
            let (cache, _config) = pgvis_lib::Builder::new(&cli.dsn)
                .config(config)
                .introspect_only()
                .await?;

            let json = serde_json::to_string_pretty(&*cache)?;
            println!("{json}");
        }
    }

    Ok(())
}

/// Build the default `Cmd::Serve` when the user omits the `serve` subcommand,
/// honoring all CLI `PGVIS_*` environment variables just as `pgvis serve` does.
fn default_serve_from_env() -> Cmd {
    let parse_bool = |k: &str| {
        std::env::var(k)
            .ok()
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
    };
    let parse_list = |k: &str| {
        std::env::var(k)
            .ok()
            .map(|v| {
                v.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };

    Cmd::Serve {
        bind: std::env::var("PGVIS_BIND").unwrap_or_else(|_| "127.0.0.1:3000".into()),
        insecure_no_auth: parse_bool("PGVIS_INSECURE_NO_AUTH"),
        schema: parse_list("PGVIS_SCHEMAS"),
        mcp_http: parse_bool("PGVIS_MCP_HTTP"),
        replica_dsn: parse_list("PGVIS_REPLICA_DSNS"),
        cache_enabled: parse_bool("PGVIS_CACHE_ENABLED"),
        cache_ttl: std::env::var("PGVIS_CACHE_TTL")
            .ok()
            .and_then(|v| v.parse().ok()),
        cache_max_entries: std::env::var("PGVIS_CACHE_MAX_ENTRIES")
            .ok()
            .and_then(|v| v.parse().ok()),
        cache_lists: parse_bool("PGVIS_CACHE_LISTS"),
        pubsub_enabled: parse_bool("PGVIS_PUBSUB_ENABLED"),
        pubsub_channel_prefix: std::env::var("PGVIS_PUBSUB_CHANNEL_PREFIX").ok(),
    }
}

/// Warn when a database DSN containing credentials was supplied via CLI argv
/// (visible to other local users in `ps` / `/proc/<pid>/cmdline`).
fn warn_if_cli_dsn_has_credentials() {
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        let a = &args[i];
        let val = if a == "--dsn" || a == "-d" || a == "--replica-dsn" {
            i += 1;
            args.get(i).map(String::as_str)
        } else if let Some(v) = a
            .strip_prefix("--dsn=")
            .or_else(|| a.strip_prefix("--replica-dsn="))
        {
            Some(v)
        } else {
            None
        };
        if let Some(dsn) = val {
            let has_pw = dsn.to_ascii_lowercase().contains("password=")
                || dsn
                    .split_once("://")
                    .and_then(|(_, rest)| rest.split_once('@'))
                    .is_some_and(|(userinfo, _)| userinfo.contains(':'));
            if has_pw {
                tracing::warn!(
                    "database credentials were passed via CLI arguments (visible in process listings); \
                     prefer setting PGVIS_DSN / PGVIS_REPLICA_DSNS via environment variables or a secret file"
                );
                return;
            }
        }
        i += 1;
    }
}

/// CLI-flag and test-harness `PGVIS_*` environment variables that are consumed
/// outside `Config` deserialization and must not trigger unknown-key errors.
const CLI_ONLY_ENV_VARS: &[&str] = &[
    "PGVIS_DSN",
    "PGVIS_CONFIG",
    "PGVIS_BIND",
    "PGVIS_INSECURE_NO_AUTH",
    "PGVIS_SCHEMAS",
    "PGVIS_REPLICA_DSNS",
    "PGVIS_CACHE_ENABLED",
    "PGVIS_CACHE_TTL",
    "PGVIS_CACHE_MAX_ENTRIES",
    "PGVIS_CACHE_LISTS",
    "PGVIS_PUBSUB_ENABLED",
    "PGVIS_PUBSUB_CHANNEL_PREFIX",
    "PGVIS_MCP_HTTP",
    "PGVIS_TEST_DSN",
    "PGVIS_DISCOVERY_NETNS",
];

/// Comma-separated sequence `PGVIS_*` env vars that map to `Vec<String>` fields.
const COMMA_LIST_ENV_VARS: &[(&str, &str)] = &[
    ("PGVIS_SCHEMAS", "schemas"),
    ("PGVIS_EXTRA_SEARCH_PATH", "extra_search_path"),
    ("PGVIS_ALLOWED_ROLES", "allowed_roles"),
    ("PGVIS_CORS_ALLOWED_ORIGINS", "cors_allowed_origins"),
    ("PGVIS_MCP__ALLOWED_HOSTS", "mcp.allowed_hosts"),
    ("PGVIS_MCP__ALLOWED_ORIGINS", "mcp.allowed_origins"),
];

/// Load configuration from file and/or environment variables.
///
/// Configuration is layered (later sources override earlier):
/// 1. Defaults from [`Config::default()`]
/// 2. TOML config file (if `--config` flag or `PGVIS_CONFIG` env var is set)
/// 3. Environment variables prefixed with `PGVIS_`
///
/// Unknown TOML keys and unknown `PGVIS_*` environment variables are rejected
/// at startup so a typo (e.g. `PGVIS_JWT_SECRETT` or `PGVIS_PUBSUB_AUTHORIZE_FUNCTION`)
/// can never silently disable authentication or authorization.
fn load_config(path: Option<&std::path::Path>) -> anyhow::Result<Config> {
    load_config_with_env(path, std::env::vars())
}

fn load_config_with_env<I>(path: Option<&std::path::Path>, env_vars: I) -> anyhow::Result<Config>
where
    I: IntoIterator<Item = (String, String)>,
{
    use figment::Figment;
    use figment::providers::{Format, Serialized, Toml};

    let mut figment = Figment::from(Serialized::defaults(Config::default()));

    // Layer 2: TOML config file (if provided)
    if let Some(path) = path {
        let text = read_strict_config(path)?;
        figment = figment.merge(Toml::string(&text));
    }

    // Layer 3: Strict `PGVIS_*` environment variables.
    // Convert non-CLI `PGVIS_*` vars into a nested JSON object (splitting on `__`),
    // validate every key against `Config` via `serde_ignored`, and merge into figment.
    let mut env_root = serde_json::Map::new();
    let mut comma_lists: Vec<(&str, Vec<String>)> = Vec::new();
    for (k, v) in env_vars {
        if !k.starts_with("PGVIS_") {
            continue;
        }
        if let Some((_, target_path)) = COMMA_LIST_ENV_VARS.iter().find(|(ek, _)| *ek == k) {
            let list: Vec<String> = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !list.is_empty() {
                comma_lists.push((target_path, list));
            }
            continue;
        }
        if CLI_ONLY_ENV_VARS.contains(&k.as_str()) {
            continue;
        }
        let suffix = k.trim_start_matches("PGVIS_").to_ascii_lowercase();
        let segments: Vec<&str> = suffix.split("__").collect();
        insert_env_path(&mut env_root, &segments, parse_env_scalar(&v));
    }

    for (path_key, list) in &comma_lists {
        let segments: Vec<&str> = path_key.split('.').collect();
        let json_list = serde_json::Value::Array(
            list.iter()
                .map(|s| serde_json::Value::String(s.clone()))
                .collect(),
        );
        insert_env_path(&mut env_root, &segments, json_list);
    }

    if !env_root.is_empty() {
        // Validate every env-provided key against `Config` (rejecting unknown keys).
        let env_value = serde_json::Value::Object(env_root.clone());
        let mut unknown = Vec::new();
        let merged_for_check = {
            let mut base = serde_json::to_value(Config::default())?;
            merge_json_objects(&mut base, &env_value);
            base
        };
        let _: Config = serde_ignored::deserialize(merged_for_check, |key| {
            unknown.push(key.to_string());
        })
        .map_err(|e| anyhow::anyhow!("parsing PGVIS_* environment variables: {e}"))?;
        if !unknown.is_empty() {
            anyhow::bail!(
                "unknown PGVIS_* environment variable(s): {} (note: nested keys use `__`, e.g. PGVIS_PUBSUB__AUTHORIZE_FUNCTION)",
                unknown.join(", ")
            );
        }

        figment = figment.merge(Serialized::defaults(env_value));
    }

    let config: Config = figment.extract()?;
    Ok(config)
}

fn parse_env_scalar(raw: &str) -> serde_json::Value {
    if raw.eq_ignore_ascii_case("true") {
        return serde_json::Value::Bool(true);
    }
    if raw.eq_ignore_ascii_case("false") {
        return serde_json::Value::Bool(false);
    }
    if let Ok(u) = raw.parse::<u64>() {
        return serde_json::Value::Number(u.into());
    }
    if let Ok(i) = raw.parse::<i64>() {
        return serde_json::Value::Number(i.into());
    }
    serde_json::Value::String(raw.to_string())
}

fn insert_env_path(
    map: &mut serde_json::Map<String, serde_json::Value>,
    segments: &[&str],
    val: serde_json::Value,
) {
    let Some((first, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        map.insert((*first).to_string(), val);
    } else {
        let entry = map
            .entry((*first).to_string())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        if let serde_json::Value::Object(sub) = entry {
            insert_env_path(sub, rest, val);
        }
    }
}

fn merge_json_objects(base: &mut serde_json::Value, overlay: &serde_json::Value) {
    if let (serde_json::Value::Object(b), serde_json::Value::Object(o)) = (base, overlay) {
        for (k, v) in o {
            match b.get_mut(k) {
                Some(existing) if existing.is_object() && v.is_object() => {
                    merge_json_objects(existing, v);
                }
                _ => {
                    b.insert(k.clone(), v.clone());
                }
            }
        }
    }
}

/// Read a config file, failing on anything pgvis would silently ignore.
///
/// figment treats a missing file as empty and drops unknown keys, so a typo'd
/// path or a PostgREST-style key (`jwt-secret`) started the server with
/// defaults: no JWT, every request as the DSN's role.
fn read_strict_config(path: &std::path::Path) -> anyhow::Result<String> {
    use anyhow::Context;

    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading config file {}", path.display()))?;
    let mut unknown = Vec::new();
    let _: Config = serde_ignored::deserialize(toml::Deserializer::new(&text), |key| {
        unknown.push(key.to_string())
    })
    .with_context(|| format!("parsing config file {}", path.display()))?;
    if !unknown.is_empty() {
        anyhow::bail!(
            "unknown keys in config file {}: {}",
            path.display(),
            unknown.join(", ")
        );
    }
    Ok(text)
}

/// Resolves on Ctrl-C or (on Unix) SIGTERM.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
    tracing::info!("shutdown requested: finishing in-flight requests");
}

/// A connection target safe for logs. URL query parameters can contain
/// credentials too; libpq keyword values can be quoted and contain spaces.
/// Avoid an incomplete password parser: omit query/userinfo and redact the
/// entire keyword form. Never fall back to printing an unrecognised DSN.
fn redact_dsn(dsn: &str) -> String {
    if dsn.starts_with("sqlite:") {
        return dsn.split(['?', '#']).next().unwrap_or("sqlite:").to_string();
    }
    if let Some((scheme @ ("postgres" | "postgresql"), rest)) = dsn.split_once("://") {
        let target = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
        let target = target.split(['?', '#']).next().unwrap_or_default();
        return format!("{scheme}://{target}");
    }
    "<PostgreSQL connection details redacted>".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(name: &str, body: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("pgvis-{}-{name}", std::process::id()));
        std::fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn a_missing_config_file_is_an_error() {
        let missing = std::env::temp_dir().join("pgvis-definitely-missing.toml");
        assert!(load_config(Some(&missing)).is_err());
    }

    #[test]
    fn unknown_config_keys_are_an_error() {
        // PostgREST spelling: silently ignored before, which disabled auth.
        let path = write("unknown.toml", "jwt-secret = \"s3cret\"\n");
        let err = load_config(Some(&path)).unwrap_err().to_string();
        assert!(err.contains("jwt-secret"), "got: {err}");

        let nested = write("nested.toml", "[pool]\nsize = 4\nmax_sise = 9\n");
        assert!(load_config(Some(&nested)).is_err());
    }

    #[test]
    fn a_valid_config_file_still_loads() {
        let path = write(
            "valid.toml",
            "jwt_secret = \"s3cret\"\nanon_role = \"web_anon\"\n",
        );
        let config = load_config(Some(&path)).unwrap();
        assert_eq!(config.anon_role.as_deref(), Some("web_anon"));
        assert!(config.jwt_secret.is_some());
    }

    #[test]
    fn query_and_quoted_passwords_never_reach_logs() {
        for dsn in [
            "postgres://app@db/prod?password=topsecret",
            "postgres://app:firstsecret@db/prod?password=secondsecret",
            "host=db password='firstsecret secondsecret' user=app",
            "host=db password = 'firstsecret secondsecret' user=app",
        ] {
            let redacted = redact_dsn(dsn);
            assert!(!redacted.contains("secret"), "password leaked: {redacted}");
        }
    }

    #[test]
    fn dsn_passwords_are_redacted() {
        assert_eq!(
            redact_dsn("postgres://app:hunter2@db:5432/prod"),
            "postgres://db:5432/prod"
        );
        assert_eq!(redact_dsn("postgres://app@db/prod"), "postgres://db/prod");
        assert_eq!(
            redact_dsn("host=db user=app password=hunter2"),
            "<PostgreSQL connection details redacted>"
        );
        assert_eq!(redact_dsn("sqlite:///tmp/x.db"), "sqlite:///tmp/x.db");
        assert_eq!(
            redact_dsn("sqlite:///tmp/x.db?key=secret&mode=rwc"),
            "sqlite:///tmp/x.db"
        );
    }

    #[test]
    fn unknown_env_vars_are_rejected_and_nested_vars_load() {
        let bad = load_config_with_env(
            None,
            vec![("PGVIS_JWT_SECRETT".into(), "oops".into())],
        );
        assert!(bad.is_err(), "typo'd PGVIS_* env var must fail");

        let missing_dunder = load_config_with_env(
            None,
            vec![("PGVIS_PUBSUB_AUTHORIZE_FUNCTION".into(), "public.auth".into())],
        );
        assert!(
            missing_dunder.is_err(),
            "missing `__` on nested pubsub env var must fail"
        );

        let good = load_config_with_env(
            None,
            vec![
                ("PGVIS_DSN".into(), "postgres://localhost/db".into()),
                ("PGVIS_PUBSUB__AUTHORIZE_FUNCTION".into(), "api.auth_pubsub".into()),
                ("PGVIS_ALLOWED_ROLES".into(), "app_user, web_anon".into()),
                ("PGVIS_JWT_REQUIRE_EXP".into(), "true".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            good.pubsub.authorize_function.as_deref(),
            Some("api.auth_pubsub")
        );
        assert_eq!(good.allowed_roles, vec!["app_user", "web_anon"]);
        assert!(good.jwt_require_exp);
    }
}
