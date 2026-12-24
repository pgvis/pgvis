//! `pgvis-lib` — One-liner to get an axum Router from a database DSN.
//!
//! This crate is the **single authoritative way** to construct the pgvis stack.
//! Both end-user applications and `pgvis-server` use this as their library.
//!
//! # Simple: Get a Router
//!
//! ```rust,no_run
//! use pgvis_core::Config;
//! use pgvis_lib::Builder;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let mut config = Config {
//!     schemas: vec!["api".into()],
//!     jwt_secret: Some(std::env::var("PGVIS_JWT_SECRET")?),
//!     anon_role: Some("web_anon".into()),
//!     ..Default::default()
//! };
//! let router = Builder::new(std::env::var("PGVIS_DSN")?)
//!     .config(config)
//!     .build()
//!     .await?;
//! // Mount `router` into your axum app or serve directly
//! # Ok(())
//! # }
//! ```
//!
//! # SQLite Support (local development)
//!
//! ```rust,no_run
//! use pgvis_lib::Builder;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! // Explicit opt-in required when serving without JWT or anon_role
//! let router = Builder::new("sqlite:./mydb.sqlite3")
//!     .insecure_no_auth()
//!     .build()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Advanced: Access Internal Components
//!
//! ```rust,no_run
//! use pgvis_core::Config;
//! use pgvis_lib::Builder;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = Config {
//!     schemas: vec!["api".into()],
//!     jwt_secret: Some(std::env::var("PGVIS_JWT_SECRET")?),
//!     anon_role: Some("web_anon".into()),
//!     ..Default::default()
//! };
//! let components = Builder::new(std::env::var("PGVIS_DSN")?)
//!     .config(config)
//!     .build_components()
//!     .await?;
//!
//! // Access the schema cache, backend, etc.
//! let cache = components.cache.load();
//! println!("Found {} tables", cache.tables.len());
//!
//! // Bind loopback by default; place behind a TLS reverse proxy in production.
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
//! axum::serve(listener, components.router).await?;
//! # Ok(())
//! # }
//! ```
//!
//! # REST + MCP (Streamable HTTP)
//!
//! ```rust,no_run
//! use pgvis_core::Config;
//! use pgvis_lib::Builder;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = Config {
//!     schemas: vec!["api".into()],
//!     jwt_secret: Some(std::env::var("PGVIS_JWT_SECRET")?),
//!     ..Default::default()
//! };
//! let router = Builder::new(std::env::var("PGVIS_DSN")?)
//!     .config(config)
//!     .with_mcp_http()
//!     .build()
//!     .await?;
//! // Serves both REST API and JWT-authenticated MCP at /mcp
//! # Ok(())
//! # }
//! ```
//!
//! # MCP Server (stdio)
//!
//! ```rust,no_run
//! use pgvis_lib::Builder;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//! let mcp_server = Builder::new("postgres://localhost/mydb")
//!     .schemas(vec!["public"])
//!     .build_mcp_server()
//!     .await?;
//! pgvis_mcp::serve_stdio(mcp_server).await?;
//! # Ok(())
//! # }
//! ```

use std::sync::Arc;

mod reload;
pub use reload::SchemaReloader;

use arc_swap::ArcSwap;
use pgvis_core::Config;
use pgvis_core::backend::{Backend, IntrospectConfig};
use pgvis_core::cache::SchemaCache;
use pgvis_core::dialect::Dialect;
use tokio_util::sync::CancellationToken;

// Re-export key types for convenience
pub use pgvis_core;
pub use pgvis_router;

#[cfg(feature = "mcp")]
pub use pgvis_mcp;

#[cfg(feature = "postgres")]
pub use pgvis_postgres;

#[cfg(feature = "sqlite")]
pub use pgvis_sqlite;

// ---------------------------------------------------------------------------
// Components — the assembled pgvis stack
// ---------------------------------------------------------------------------

/// The assembled pgvis components — backend, cache, config, dialect, and router.
///
/// Returned by [`Builder::build_components()`] for consumers that need access to
/// the internal pieces (e.g. for OpenAPI generation, schema inspection, MCP stdio).
///
/// The `router` field is ready to serve with `axum::serve`.
#[non_exhaustive]
pub struct Components {
    /// The database backend (implements query execution).
    pub backend: Arc<dyn Backend>,
    /// The hot-swappable schema cache.
    pub cache: Arc<ArcSwap<SchemaCache>>,
    /// The shared configuration.
    pub config: Arc<Config>,
    /// The SQL dialect (Postgres/SQLite).
    pub dialect: Arc<Dialect>,
    /// The fully-wired axum Router (REST + OpenAPI + optionally MCP HTTP + pub/sub).
    pub router: axum::Router,
    /// The pub/sub hub (if enabled). `None` when pub/sub is disabled or unsupported.
    pub pubsub: Option<Arc<pgvis_router::PubSubHub>>,
    /// Keeps `cache` current after DDL; call `reload()` / `reload_now()` to
    /// refresh it on demand (e.g. after running migrations).
    pub reloader: SchemaReloader,
}

// ---------------------------------------------------------------------------
// DSN Detection
// ---------------------------------------------------------------------------

/// Detected database backend type from a DSN string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbKind {
    /// PostgreSQL (DSN starts with `postgres://` or `postgresql://`)
    Postgres,
    /// SQLite (DSN starts with `sqlite:`, or ends with `.db`/`.sqlite`/`.sqlite3`, or is `:memory:`)
    Sqlite,
}

/// Detect the database kind from a DSN string.
///
/// # Detection rules
///
/// - `postgres://...` or `postgresql://...` → Postgres
/// - `sqlite:...`, `file:...`, or `:memory:` → SQLite
/// - Ends with `.db`, `.sqlite`, `.sqlite3` → SQLite
/// - Otherwise → Postgres (backward compatible default)
pub fn detect_db_kind(dsn: &str) -> DbKind {
    let lower = dsn.to_lowercase();
    if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        DbKind::Postgres
    } else if lower.starts_with("sqlite:") || lower.starts_with("file:") || dsn == ":memory:" {
        DbKind::Sqlite
    } else if lower.ends_with(".db") || lower.ends_with(".sqlite") || lower.ends_with(".sqlite3") {
        DbKind::Sqlite
    } else {
        // Default to Postgres for backward compatibility
        DbKind::Postgres
    }
}

// ---------------------------------------------------------------------------
// Builder
// ---------------------------------------------------------------------------

/// Builder for constructing a pgvis-powered axum Router or MCP server.
///
/// This is the single authoritative way to construct the pgvis stack.
/// Both `pgvis-server` and end-user applications use this builder.
///
/// The builder auto-detects the database backend from the DSN:
/// - `postgres://...` → Postgres backend
/// - `sqlite:./path.db` or `:memory:` → SQLite backend
pub struct Builder {
    dsn: String,
    config: Option<Config>,
    schemas: Option<Vec<String>>,
    insecure_no_auth: bool,
    shutdown: Option<CancellationToken>,
    #[cfg(feature = "mcp")]
    mcp_http: bool,
}

impl Builder {
    /// Create a new builder with the given DSN.
    ///
    /// The DSN determines which backend to use:
    /// - `postgres://...` or `postgresql://...` → Postgres
    /// - `sqlite:path` or `:memory:` → SQLite
    ///
    /// Uses default configuration. Call [`config()`](Self::config) to override.
    pub fn new(dsn: impl Into<String>) -> Self {
        Self {
            dsn: dsn.into(),
            config: None,
            schemas: None,
            insecure_no_auth: false,
            shutdown: None,
            #[cfg(feature = "mcp")]
            mcp_http: false,
        }
    }

    /// Explicitly opt in to serving HTTP routes without `jwt_secret` or
    /// `anon_role`.
    ///
    /// Without this opt-in, [`build()`](Self::build) and
    /// [`build_components()`](Self::build_components) fail closed when neither
    /// `jwt_secret` nor `anon_role` is configured, preventing accidental
    /// deployments where every HTTP request executes as the DSN's connection
    /// role (often a table owner that bypasses RLS).
    ///
    /// Only enable this for local development, tests, or when an outer
    /// application router enforces authentication before delegating to pgvis.
    pub fn insecure_no_auth(mut self) -> Self {
        self.insecure_no_auth = true;
        self
    }

    /// Attach a graceful-shutdown [`CancellationToken`] shared with pub/sub
    /// SSE streams and MCP Streamable HTTP sessions.
    pub fn with_shutdown(mut self, token: CancellationToken) -> Self {
        self.shutdown = Some(token);
        self
    }

    /// Set a full configuration object.
    ///
    /// When set, this takes precedence over [`schemas()`](Self::schemas).
    /// The `schemas` field in the config will be used directly.
    pub fn config(mut self, config: Config) -> Self {
        self.config = Some(config);
        self
    }

    /// Set which schemas to expose (convenience for simple cases).
    ///
    /// If [`config()`](Self::config) is also called, that takes precedence.
    /// For SQLite, schemas are ignored (single `"main"` namespace).
    pub fn schemas(mut self, schemas: Vec<impl Into<String>>) -> Self {
        self.schemas = Some(schemas.into_iter().map(Into::into).collect());
        self
    }

    /// Enable MCP Streamable HTTP transport merged into the router at `/mcp`.
    #[cfg(feature = "mcp")]
    pub fn with_mcp_http(mut self) -> Self {
        self.mcp_http = true;
        self
    }

    /// Build all components: backend, cache, config, dialect, and router.
    ///
    /// Returns a [`Components`] struct giving access to all internal pieces.
    ///
    /// # Errors
    /// Returns an error if neither `jwt_secret` nor `anon_role` is configured
    /// (unless [`insecure_no_auth()`](Self::insecure_no_auth) was called), or
    /// if the database connection or introspection fails.
    pub async fn build_components(self) -> Result<Components, pgvis_core::error::Error> {
        let config = Arc::new(self.resolve_config());
        if config.jwt_secret.is_none() && config.anon_role.is_none() && !self.insecure_no_auth {
            return Err(pgvis_core::error::Error::Config(
                "refusing to build HTTP router without auth: configure `jwt_secret` and/or \
                 `anon_role`, or explicitly opt in with `Builder::insecure_no_auth()`"
                    .into(),
            ));
        }

        let db_kind = detect_db_kind(&self.dsn);
        let backend = self.build_backend(&config).await?;
        let shutdown = self.shutdown.clone().unwrap_or_default();

        let introspect_config = IntrospectConfig {
            schemas: config.schemas.clone(),
            extra_search_path: config.extra_search_path.clone(),
        };
        let cache = Arc::new(ArcSwap::new(Arc::new(
            backend.introspect(&introspect_config).await?,
        )));
        let dialect = Arc::new(backend.dialect().clone());
        let reloader = SchemaReloader::spawn(backend.clone(), cache.clone(), introspect_config);

        // Assemble shared AppState once so REST and MCP share the same data cache.
        let app_state = pgvis_router::AppState::new(
            cache.clone(),
            config.clone(),
            dialect.clone(),
            backend.clone(),
        );
        #[cfg(feature = "mcp")]
        let shared_data_cache = app_state.data_cache.clone();

        // Build REST router
        let mut app = pgvis_router::build_router(app_state);

        // Build pub/sub hub (Postgres only, when enabled)
        #[cfg(feature = "mcp")]
        let mut pubsub_backend: Option<Arc<dyn pgvis_core::pubsub::PubSubBackend>> = None;
        let pubsub = if config.pubsub.enabled && db_kind == DbKind::Postgres {
            #[cfg(feature = "postgres")]
            {
                let pg_pubsub: Arc<dyn pgvis_core::pubsub::PubSubBackend> = Arc::new(
                    pgvis_postgres::PgPubSub::new(&self.dsn, &config.pubsub, &config.pool)?,
                );
                #[cfg(feature = "mcp")]
                {
                    pubsub_backend = Some(pg_pubsub.clone());
                }

                let hub = pgvis_router::PubSubHub::new_with_shutdown(
                    pg_pubsub,
                    config.pubsub.clone(),
                    shutdown.clone(),
                )
                .await?;

                // Mount pub/sub router (config threads JWT settings for auth;
                // the backend authorizes and publishes as the caller's role)
                let pubsub_router =
                    pgvis_router::build_pubsub_router(hub.clone(), config.clone(), backend.clone());
                app = app.nest("/pubsub", pubsub_router);

                Some(hub)
            }
            #[cfg(not(feature = "postgres"))]
            {
                tracing::warn!("pub/sub enabled but Postgres feature not compiled in");
                None
            }
        } else {
            None
        };

        // Optionally merge MCP Streamable HTTP service, wrapped in the same
        // pre-body JWT middleware as REST and pub/sub so verified caller roles
        // and claims flow into MCP tool execution and RLS.
        #[cfg(feature = "mcp")]
        if self.mcp_http {
            let mut mcp_server = pgvis_mcp::McpServer::new(
                cache.clone(),
                config.clone(),
                dialect.clone(),
                backend.clone(),
            );
            if let Some(ps) = pubsub_backend {
                mcp_server = mcp_server.with_pubsub(ps);
            }
            if let Some(dc) = shared_data_cache {
                mcp_server = mcp_server.with_cache_invalidator(Arc::new(DataCacheInvalidator(dc)));
            }
            let mcp_service = pgvis_mcp::streamable_http_service_with_config(
                mcp_server,
                &config.mcp,
                shutdown.clone(),
            );
            let mcp_auth_state = pgvis_router::jwt_middleware_state(config.clone());
            let mcp_router = axum::Router::new()
                .route_service("/mcp", mcp_service)
                .route_layer(axum::middleware::from_fn(session_limit_is_unavailable))
                .route_layer(axum::middleware::from_fn(bridge_auth_to_mcp))
                .route_layer(axum::middleware::from_fn_with_state(
                    mcp_auth_state,
                    pgvis_router::jwt_config_auth_middleware,
                ));
            app = app.merge(mcp_router);
        }

        // Apply opt-in CORS across the full merged router (REST + /pubsub + /mcp).
        if let Some(cors) = pgvis_router::build_cors_layer(&config) {
            app = app.layer(cors);
        }

        Ok(Components {
            backend,
            cache,
            config,
            dialect,
            // Keep automatic reload alive for Builder::build() callers too.
            router: app.layer(axum::Extension(reloader.clone())),
            pubsub,
            reloader,
        })
    }

    /// Connect and run a one-shot schema introspection without starting any
    /// HTTP router, background schema reloader, or pub/sub tasks.
    ///
    /// Intended for CLI subcommands such as `pgvis openapi` and `pgvis inspect`.
    pub async fn introspect_only(
        self,
    ) -> Result<(Arc<SchemaCache>, Arc<Config>), pgvis_core::error::Error> {
        let config = Arc::new(self.resolve_config());
        let backend = self.build_backend(&config).await?;
        let introspect_config = IntrospectConfig {
            schemas: config.schemas.clone(),
            extra_search_path: config.extra_search_path.clone(),
        };
        let cache = Arc::new(backend.introspect(&introspect_config).await?);
        Ok((cache, config))
    }

    /// Build the axum Router directly.
    ///
    /// Convenience method equivalent to `build_components().await?.router`.
    ///
    /// # Errors
    /// Returns an error if the database connection or introspection fails.
    pub async fn build(self) -> Result<axum::Router, pgvis_core::error::Error> {
        Ok(self.build_components().await?.router)
    }

    /// Build a standalone MCP server for stdio transport.
    ///
    /// Use with [`pgvis_mcp::serve_stdio`] to run as a Claude Desktop MCP server.
    ///
    /// # Errors
    /// Returns an error if the database connection or introspection fails.
    #[cfg(feature = "mcp")]
    pub async fn build_mcp_server(self) -> Result<pgvis_mcp::McpServer, pgvis_core::error::Error> {
        let config = Arc::new(self.resolve_config());
        let backend = self.build_backend(&config).await?;

        let introspect_config = IntrospectConfig {
            schemas: config.schemas.clone(),
            extra_search_path: config.extra_search_path.clone(),
        };
        let cache = Arc::new(ArcSwap::new(Arc::new(
            backend.introspect(&introspect_config).await?,
        )));
        let dialect = Arc::new(backend.dialect().clone());
        let reloader = SchemaReloader::spawn(backend.clone(), cache.clone(), introspect_config);

        if config.jwt_secret.is_none() && config.anon_role.is_none() {
            tracing::warn!(
                "MCP stdio server running without anon_role: tool calls execute as the DSN role; \
                 set anon_role and/or --read-only for least privilege"
            );
        }

        Ok(
            pgvis_mcp::McpServer::new(cache, config, dialect, backend)
                .with_lifetime_guard(reloader),
        )
    }

    /// Create the appropriate backend based on DSN detection.
    async fn build_backend(
        &self,
        config: &Config,
    ) -> Result<Arc<dyn Backend>, pgvis_core::error::Error> {
        let db_kind = detect_db_kind(&self.dsn);
        match db_kind {
            DbKind::Postgres => {
                #[cfg(feature = "postgres")]
                {
                    if config.replica.replica_dsns.is_empty() && config.replica.discovery.is_none()
                    {
                        let pg = pgvis_postgres::PgBackend::new(&self.dsn, &config.pool)?;
                        Ok(Arc::new(pg))
                    } else {
                        let pg = pgvis_postgres::PgReplicaBackend::new(
                            &self.dsn,
                            &config.pool,
                            &config.replica,
                        )?;
                        Ok(Arc::new(pg))
                    }
                }
                #[cfg(not(feature = "postgres"))]
                {
                    Err(pgvis_core::error::Error::Internal(
                        "Postgres support not compiled in (enable `postgres` feature)".into(),
                    ))
                }
            }
            DbKind::Sqlite => {
                #[cfg(feature = "sqlite")]
                {
                    let sqlite = pgvis_sqlite::SqliteBackend::open(&self.dsn).await?;
                    Ok(Arc::new(sqlite))
                }
                #[cfg(not(feature = "sqlite"))]
                {
                    Err(pgvis_core::error::Error::Internal(
                        "SQLite support not compiled in (enable `sqlite` feature)".into(),
                    ))
                }
            }
        }
    }

    /// Resolve the effective Config from builder fields.
    fn resolve_config(&self) -> Config {
        if let Some(config) = &self.config {
            config.clone()
        } else {
            let default_schemas = if detect_db_kind(&self.dsn) == DbKind::Sqlite {
                vec!["main".to_string()]
            } else {
                vec!["public".to_string()]
            };
            let schemas = self.schemas.clone().unwrap_or(default_schemas);
            Config {
                schemas,
                ..Default::default()
            }
        }
    }
}

/// Bridges `pgvis_router::VerifiedAuth` (from HTTP JWT middleware) into
/// `pgvis_mcp::McpCallerAuth` so `rmcp` passes it into `RequestContext`.
#[cfg(feature = "mcp")]
async fn bridge_auth_to_mcp(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if let Some(auth) = req.extensions().get::<pgvis_router::VerifiedAuth>().cloned() {
        req.extensions_mut().insert(pgvis_mcp::McpCallerAuth {
            role: auth.role,
            claims: auth.claims,
            authenticated: auth.authenticated,
        });
    }
    next.run(req).await
}

/// The MCP transport answers `500` when it cannot create a session. Hitting
/// `mcp.max_sessions` is a capacity limit, not a server fault: answer `503`
/// so clients back off and monitoring does not page on it.
#[cfg(feature = "mcp")]
async fn session_limit_is_unavailable(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::{StatusCode, header};

    use axum::body::HttpBody as _;

    let response = next.run(req).await;
    // Only a small body of known size is read: the refusal is one line, and
    // any other 500 must reach the client untouched.
    let small = response.body().size_hint().upper().is_some_and(|n| n <= 4096);
    if response.status() != StatusCode::INTERNAL_SERVER_ERROR || !small {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, 4096).await.unwrap_or_default();
    let limit = pgvis_mcp::SESSION_LIMIT_MESSAGE.as_bytes();
    if bytes.windows(limit.len()).any(|w| w == limit) {
        parts.status = StatusCode::SERVICE_UNAVAILABLE;
        parts
            .headers
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    }
    parts.headers.remove(header::CONTENT_LENGTH);
    axum::response::Response::from_parts(parts, axum::body::Body::from(bytes))
}

/// Bridges `pgvis_router::DataCache` to `pgvis_mcp::CacheInvalidator`.
#[cfg(feature = "mcp")]
struct DataCacheInvalidator(Arc<pgvis_router::DataCache>);

#[cfg(feature = "mcp")]
impl pgvis_mcp::CacheInvalidator for DataCacheInvalidator {
    fn invalidate_table(&self, table: &pgvis_core::cache::QualifiedIdentifier) {
        self.0.invalidate_table(table);
    }

    fn invalidate_all(&self) {
        self.0.invalidate_all();
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detect_postgres() {
        assert_eq!(
            detect_db_kind("postgres://localhost/mydb"),
            DbKind::Postgres
        );
        assert_eq!(
            detect_db_kind("postgresql://localhost/mydb"),
            DbKind::Postgres
        );
        assert_eq!(
            detect_db_kind("POSTGRES://localhost/mydb"),
            DbKind::Postgres
        );
    }

    #[test]
    fn test_detect_sqlite() {
        assert_eq!(detect_db_kind("sqlite:./mydb.db"), DbKind::Sqlite);
        assert_eq!(detect_db_kind("sqlite::memory:"), DbKind::Sqlite);
        assert_eq!(detect_db_kind(":memory:"), DbKind::Sqlite);
        assert_eq!(detect_db_kind("./mydb.sqlite3"), DbKind::Sqlite);
        assert_eq!(detect_db_kind("/path/to/file.db"), DbKind::Sqlite);
        assert_eq!(detect_db_kind("data.sqlite"), DbKind::Sqlite);
        // file: URI format (SQLite shared-cache, etc.)
        assert_eq!(
            detect_db_kind("file:mydb?mode=memory&cache=shared"),
            DbKind::Sqlite
        );
        assert_eq!(detect_db_kind("file:/path/to/db.sqlite3"), DbKind::Sqlite);
    }

    #[test]
    fn test_detect_default_postgres() {
        // Unknown formats default to Postgres for backward compatibility
        assert_eq!(
            detect_db_kind("host=localhost dbname=mydb"),
            DbKind::Postgres
        );
    }

    #[tokio::test]
    async fn builder_fails_closed_without_auth_unless_opted_in() {
        let err = Builder::new("sqlite::memory:").build().await;
        assert!(err.is_err(), "Builder must refuse unauthenticated build by default");

        let ok = Builder::new("sqlite::memory:")
            .insecure_no_auth()
            .build()
            .await;
        assert!(ok.is_ok(), "insecure_no_auth opt-in should succeed: {:?}", ok.err());
    }
}

#[cfg(all(test, feature = "mcp"))]
mod session_limit_tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::session_limit_is_unavailable;

    /// `GET path` against `router`; the raw response, headers and body.
    async fn get(router: axum::Router, path: &str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        server.abort();
        response
    }

    #[tokio::test]
    async fn only_the_session_limit_becomes_a_503() {
        use axum::http::StatusCode;
        use axum::routing::get as route;

        let limit = format!("failed: {} (2) exceeded", pgvis_mcp::SESSION_LIMIT_MESSAGE);
        let router = || {
            let limit = limit.clone();
            axum::Router::new()
                .route("/limit", route(move || async move { (StatusCode::INTERNAL_SERVER_ERROR, limit) }))
                .route("/small", route(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }))
                .route("/large", route(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "x".repeat(10_000)) }))
                .layer(axum::middleware::from_fn(session_limit_is_unavailable))
        };

        let refused = get(router(), "/limit").await;
        assert!(refused.starts_with("HTTP/1.1 503"), "{refused}");
        assert!(refused.to_ascii_lowercase().contains("retry-after: 1"), "{refused}");
        assert!(refused.ends_with(&limit), "{refused}");

        // Any other 500 is passed on whole, whatever its size.
        let small = get(router(), "/small").await;
        assert!(small.starts_with("HTTP/1.1 500") && small.ends_with("boom"), "{small}");
        let large = get(router(), "/large").await;
        assert!(large.starts_with("HTTP/1.1 500"), "{}", &large[..80]);
        assert!(large.ends_with(&"x".repeat(10_000)), "the body was dropped");
    }
}
