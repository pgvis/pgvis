//! # Shared configuration types used by backends and adapters.
//!
//! These types define the **common configuration surface** that all pgvis crates
//! agree on. Backend-specific config (pool size, connection timeouts) lives in
//! the driver crates. Adapter-specific config (bind address, CORS) lives in
//! the adapter crates.
//!
//! ## Configuration Hierarchy
//!
//! ```text
//! pgvis-core::Config         — shared by all (schemas, auth, features)
//! pgvis-postgres::PgConfig   — pool settings, LISTEN channel name
//! pgvis-rest::RestConfig     — bind addr, CORS, OpenAPI mode
//! pgvis-server::ServerConfig — CLI args, figment layering
//! ```
//!
//! ## PostgREST Comparison
//!
//! PostgREST has a single flat `AppConfig` with ~60 fields. pgvis splits this
//! across crates so library consumers only see what's relevant to them.

use serde::{Deserialize, Serialize};

/// Configuration for URL routing and namespace mapping.
///
/// Controls how REST routes are structured and how MCP tools are named.
/// Both adapters read this to determine their namespace hierarchy.
///
/// # Routing Modes
///
/// | Mode | Example URL | Config |
/// |------|-------------|--------|
/// | Full path | `/api/public/users` | `schema_in_path = true` |
/// | Prefix only | `/api/users` | `schema_in_path = false` |
/// | Compat | `/users` | `schema_in_path = false, prefix = ""` |
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingConfig {
    /// URL prefix for all API routes.
    ///
    /// Examples: `"api"`, `"v1"`, `""` (empty for PostgREST compat).
    /// Leading/trailing slashes are stripped automatically.
    ///
    /// REST: routes are mounted under `/{prefix}/...`
    /// MCP: prefix is not used in tool names.
    #[serde(default = "default_routing_prefix")]
    pub prefix: String,

    /// Whether the schema name appears in the URL path.
    ///
    /// When `true`: `/{prefix}/{schema}/{table}` (recommended)
    /// When `false`: `/{prefix}/{table}` with schema from header/default (PostgREST compat)
    ///
    /// Defaults to `true` for new projects.
    #[serde(default = "default_schema_in_path")]
    pub schema_in_path: bool,

    /// The default schema used when `schema_in_path = false`.
    ///
    /// Requests without an explicit schema header use this schema.
    /// Must be one of the schemas listed in `Config::schemas`.
    ///
    /// Defaults to `"public"`.
    #[serde(default = "default_default_schema")]
    pub default_schema: String,

    /// Separator character for MCP tool names.
    ///
    /// Tool names are formatted as `{schema}{separator}{verb}_{table}`.
    /// `/` maps cleanly to hierarchical tool discovery.
    /// `.` is an alternative for flat tool lists.
    ///
    /// Defaults to `'/'`.
    #[serde(default = "default_mcp_separator")]
    pub mcp_separator: char,
}

impl RoutingConfig {
    /// Generate an MCP tool name from schema, verb, and target.
    ///
    /// When `schema_in_path = true`, always includes the schema prefix.
    /// When `schema_in_path = false`, omits the prefix for the default schema.
    ///
    /// # Examples
    ///
    /// ```
    /// use pgvis_core::config::RoutingConfig;
    ///
    /// let config = RoutingConfig::default();
    /// assert_eq!(config.mcp_tool_name("public", "list", "users"), "public/list_users");
    /// assert_eq!(config.mcp_tool_name("internal", "call", "rotate"), "internal/call_rotate");
    /// ```
    pub fn mcp_tool_name(&self, schema: &str, verb: &str, target: &str) -> String {
        if self.schema_in_path || schema != self.default_schema {
            format!("{schema}{sep}{verb}_{target}", sep = self.mcp_separator)
        } else {
            format!("{verb}_{target}")
        }
    }

    /// Build the URL path prefix for a given schema.
    ///
    /// Returns the path segment(s) that precede the table/rpc name.
    ///
    /// # Examples
    ///
    /// ```
    /// use pgvis_core::config::RoutingConfig;
    ///
    /// let config = RoutingConfig::default();
    /// assert_eq!(config.schema_path_prefix("public"), "/api/public");
    ///
    /// let compat = RoutingConfig { prefix: String::new(), schema_in_path: false, ..Default::default() };
    /// assert_eq!(compat.schema_path_prefix("public"), "");
    /// ```
    pub fn schema_path_prefix(&self, schema: &str) -> String {
        // Normalise so a configured prefix like `/api/` doesn't produce `//api//`.
        let normalized = self.normalized_prefix();
        let prefix_part = if normalized.is_empty() {
            String::new()
        } else {
            format!("/{normalized}")
        };

        if self.schema_in_path {
            format!("{prefix_part}/{schema}")
        } else {
            prefix_part
        }
    }

    /// Normalize the prefix by stripping leading/trailing slashes.
    pub fn normalized_prefix(&self) -> &str {
        self.prefix.trim_matches('/')
    }
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            prefix: default_routing_prefix(),
            schema_in_path: default_schema_in_path(),
            default_schema: default_default_schema(),
            mcp_separator: default_mcp_separator(),
        }
    }
}

/// Shared configuration consumed by backends and adapters.
///
/// This is the "inner config" that both the REST adapter and the Backend
/// implementation need to agree on. It contains:
/// - Schema selection (which schemas to expose)
/// - Authentication settings (JWT secret, anonymous role)
/// - Feature gates (aggregates, plan endpoint)
/// - Pre-request hook
///
/// # PostgREST equivalents
///
/// | pgvis field | PostgREST config key |
/// |---|---|
/// | `schemas` | `db-schemas` |
/// | `extra_search_path` | `db-extra-search-path` |
/// | `anon_role` | `db-anon-role` |
/// | `jwt_secret` | `jwt-secret` |
/// | `pre_request` | `db-pre-request` |
/// | `aggregates_enabled` | `db-aggregates-enabled` |
/// | `max_rows` | `max-rows` |
/// | `statement_timeout` | `db-plan-enabled` (partially) |
#[derive(Clone, Serialize, Deserialize)]
pub struct Config {
    // --- Schema selection ---
    /// Which schemas to expose as API endpoints.
    ///
    /// Tables, views, and functions in these schemas become REST routes and
    /// MCP tools. Defaults to `["public"]`.
    ///
    /// PostgREST equivalent: `db-schemas`.
    #[serde(default = "default_schemas")]
    pub schemas: Vec<String>,

    /// Additional schemas for type/function resolution (not exposed as endpoints).
    ///
    /// PostgREST equivalent: `db-extra-search-path`.
    #[serde(default)]
    pub extra_search_path: Vec<String>,

    // --- Authentication ---
    /// JWT secret for token verification.
    ///
    /// If `None`, JWT verification is disabled (all requests are anonymous).
    /// For `HS256`/`HS384`/`HS512` this is the symmetric secret (raw bytes;
    /// must be non-empty and at least 32 bytes). For `RS256`/`EdDSA` this is
    /// the PEM-encoded public key text directly (not a file path).
    ///
    /// PostgREST equivalent: `jwt-secret`.
    #[serde(default, skip_serializing)]
    pub jwt_secret: Option<String>,

    /// JWT signing algorithm. Defaults to `HS256`.
    ///
    /// PostgREST equivalent: `jwt-secret-is-base64` + implicit algorithm detection.
    #[serde(default = "default_jwt_algo")]
    pub jwt_algo: JwtAlgorithm,

    /// Required JWT audience (`aud`). When set, tokens without this audience
    /// (including tokens omitting `aud`) are rejected; when `None`, `aud` is not checked.
    ///
    /// Set it when the signing key is shared across applications (one IdP
    /// tenant): otherwise a token minted for any of them is accepted here.
    ///
    /// PostgREST equivalent: `jwt-aud`.
    #[serde(default)]
    pub jwt_aud: Option<String>,

    /// Required JWT issuer (`iss`). When set, tokens without a matching `iss`
    /// claim are rejected.
    #[serde(default)]
    pub jwt_iss: Option<String>,

    /// Whether JWTs must include an `exp` (expiration) claim.
    ///
    /// Defaults to `true` so non-expiring tokens are rejected. Set to `false`
    /// only when integrating with legacy token issuers that omit `exp`.
    #[serde(default = "default_jwt_require_exp")]
    pub jwt_require_exp: bool,

    /// The role used for unauthenticated requests.
    ///
    /// On Postgres, this role's permissions define what anonymous users can access.
    /// On SQLite, this is informational only (no role system).
    ///
    /// PostgREST equivalent: `db-anon-role`.
    pub anon_role: Option<String>,

    /// The JWT claim key that specifies the database role.
    ///
    /// Defaults to `"role"`. The value of this claim in the JWT becomes the
    /// `SET LOCAL role` value for the transaction.
    ///
    /// PostgREST equivalent: `jwt-role-claim-key`.
    #[serde(default = "default_role_claim_key")]
    pub role_claim_key: String,

    /// Optional allow-list of database roles that a JWT `role` claim may switch to.
    ///
    /// When non-empty, any token whose role claim is not in this list is rejected
    /// with 403 (`PGRST303`). Regardless of this setting, `"none"` (PostgreSQL's
    /// `RESET ROLE` sentinel) and empty roles are always rejected.
    #[serde(default)]
    pub allowed_roles: Vec<String>,

    // --- Feature gates ---
    /// Whether aggregate functions (`sum`, `avg`, etc.) are enabled in `select`.
    ///
    /// Disabled by default (matching PostgREST) because aggregates can be
    /// expensive on large tables without proper indexes.
    ///
    /// PostgREST equivalent: `db-aggregates-enabled`.
    #[serde(default)]
    pub aggregates_enabled: bool,

    /// Whether the `EXPLAIN` plan media type is enabled.
    ///
    /// When true, clients can request `Accept: application/vnd.pgrst.plan+json`
    /// to get the query execution plan instead of results.
    ///
    /// PostgREST equivalent: `db-plan-enabled`.
    #[serde(default)]
    pub plan_enabled: bool,

    /// Whether `Prefer: tx=rollback` is allowed.
    ///
    /// When true, clients can force transaction rollback (useful for testing).
    /// When false, the `tx` preference is silently ignored.
    ///
    /// PostgREST equivalent: `db-tx-allow-override`.
    #[serde(default)]
    pub tx_allow_override: bool,

    /// Roll back ALL transactions (testing/dry-run mode).
    ///
    /// When true, no transaction is ever committed regardless of client preference.
    ///
    /// PostgREST equivalent: `db-tx-rollback-all`.
    #[serde(default)]
    pub tx_rollback_all: bool,

    // --- Query limits ---
    /// Maximum number of rows returned per request (`Some(0)` or `None` = unlimited).
    ///
    /// Acts as a server-side cap on `limit` for reads and embedded resources.
    /// Defaults to `Some(1000)` to prevent accidental full-table dumps / OOM.
    ///
    /// PostgREST equivalent: `max-rows`.
    #[serde(default = "default_max_rows")]
    pub max_rows: Option<u64>,

    /// Whether clients may request `Prefer: count=exact`.
    ///
    /// Exact counts execute an unpaginated count scan across matching rows.
    /// Defaults to `true` for PostgREST compatibility; set to `false` on large
    /// public tables where unindexed `count=exact` could be abused for DoS.
    #[serde(default = "default_count_exact_enabled")]
    pub count_exact_enabled: bool,

    /// Default statement timeout in milliseconds (`None` or `Some(0)` omits the
    /// per-transaction override so the database/role default applies).
    ///
    /// Defaults to 30000 (30 seconds) to prevent runaway queries.
    #[serde(default = "default_statement_timeout_ms")]
    pub statement_timeout_ms: Option<u64>,

    /// Reject every mutation (`POST`/`PATCH`/`PUT`/`DELETE` on tables, volatile
    /// RPCs, and `POST /pubsub/{channel}`) across both REST and MCP surfaces.
    ///
    /// MCP tool catalogues omit write and RPC tools entirely when `true`.
    #[serde(default)]
    pub read_only: bool,

    /// Expose the `/pgvis/cache` diagnostic endpoint (pool, reader, and cache
    /// telemetry). Disabled by default so internal telemetry is not mounted on
    /// public API listeners unless opted in.
    #[serde(default)]
    pub diagnostics_enabled: bool,

    /// Include raw database/internal error details in HTTP and MCP responses.
    ///
    /// Disabled by default in production so constraint row values, internal
    /// hostnames/ports, file paths, and driver errors are logged server-side
    /// rather than sent to untrusted clients.
    #[serde(default)]
    pub verbose_errors: bool,

    /// Optional CORS `Access-Control-Allow-Origin` allow-list for HTTP surfaces.
    ///
    /// Empty by default (no cross-origin headers added).
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,

    // --- Connection pool ---
    /// Connection pool settings for Postgres.
    ///
    /// Controls pool size, timeouts, connection keepalive, and recycling behaviour.
    /// These settings apply to the primary pool and all replica pools.
    #[serde(default)]
    pub pool: PoolConfig,

    // --- Hooks ---
    /// Pre-request function to call before every query.
    ///
    /// Called after JWT verification and role switching, before the main query.
    /// Can raise exceptions to abort the request (e.g. rate limiting, audit).
    ///
    /// PostgREST equivalent: `db-pre-request`.
    pub pre_request: Option<String>,

    // --- OpenAPI ---
    /// OpenAPI document title.
    pub openapi_title: Option<String>,

    /// OpenAPI server URL override (for proxied deployments).
    ///
    /// PostgREST equivalent: `openapi-server-proxy-uri`.
    pub openapi_server_url: Option<String>,

    /// OpenAPI generation mode.
    ///
    /// PostgREST equivalent: `openapi-mode`.
    #[serde(default)]
    pub openapi_mode: OpenApiMode,

    // --- Routing ---
    /// URL routing and namespace configuration.
    ///
    /// Controls route URL structure and MCP tool naming.
    #[serde(default)]
    pub routing: RoutingConfig,

    // --- Replicas ---
    /// Read replica configuration for load balancing and failover.
    ///
    /// When `replica.replica_dsns` is non-empty or discovery is configured, the Postgres backend creates
    /// separate connection pools for each replica and distributes read queries
    /// across them using lag-aware round-robin.
    #[serde(default)]
    pub replica: ReplicaConfig,

    // --- Data Cache ---
    /// In-memory response cache for read queries.
    ///
    /// When enabled, caches responses for PK lookups (and optionally list queries)
    /// with a configurable TTL. Auto-invalidates on mutations to the same table.
    #[serde(default)]
    pub cache: CacheConfig,

    // --- Pub/Sub ---
    /// General-purpose pub/sub messaging via Postgres LISTEN/NOTIFY.
    ///
    /// When enabled, exposes pub/sub endpoints (REST SSE, MCP tools, embedded API)
    /// backed by Postgres channels. Multiple pgvis instances on the same database
    /// form a shared message bus automatically.
    #[serde(default)]
    pub pubsub: crate::pubsub::PubSubConfig,

    // --- MCP HTTP transport ---
    /// Security and session settings for the MCP Streamable HTTP endpoint (`/mcp`).
    #[serde(default)]
    pub mcp: McpConfig,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("schemas", &self.schemas)
            .field("extra_search_path", &self.extra_search_path)
            .field(
                "jwt_secret",
                &self.jwt_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("jwt_algo", &self.jwt_algo)
            .field("jwt_aud", &self.jwt_aud)
            .field("jwt_iss", &self.jwt_iss)
            .field("jwt_require_exp", &self.jwt_require_exp)
            .field("anon_role", &self.anon_role)
            .field("role_claim_key", &self.role_claim_key)
            .field("allowed_roles", &self.allowed_roles)
            .field("aggregates_enabled", &self.aggregates_enabled)
            .field("plan_enabled", &self.plan_enabled)
            .field("tx_allow_override", &self.tx_allow_override)
            .field("tx_rollback_all", &self.tx_rollback_all)
            .field("max_rows", &self.max_rows)
            .field("count_exact_enabled", &self.count_exact_enabled)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field("read_only", &self.read_only)
            .field("diagnostics_enabled", &self.diagnostics_enabled)
            .field("verbose_errors", &self.verbose_errors)
            .field("cors_allowed_origins", &self.cors_allowed_origins)
            .field("pool", &self.pool)
            .field("pre_request", &self.pre_request)
            .field("openapi_title", &self.openapi_title)
            .field("openapi_server_url", &self.openapi_server_url)
            .field("openapi_mode", &self.openapi_mode)
            .field("routing", &self.routing)
            .field("replica", &self.replica)
            .field("cache", &self.cache)
            .field("pubsub", &self.pubsub)
            .field("mcp", &self.mcp)
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            schemas: default_schemas(),
            extra_search_path: Vec::new(),
            jwt_secret: None,
            jwt_algo: default_jwt_algo(),
            jwt_aud: None,
            jwt_iss: None,
            jwt_require_exp: default_jwt_require_exp(),
            anon_role: None,
            role_claim_key: default_role_claim_key(),
            allowed_roles: Vec::new(),
            aggregates_enabled: false,
            plan_enabled: false,
            tx_allow_override: false,
            tx_rollback_all: false,
            max_rows: default_max_rows(),
            count_exact_enabled: default_count_exact_enabled(),
            statement_timeout_ms: default_statement_timeout_ms(),
            read_only: false,
            diagnostics_enabled: false,
            verbose_errors: false,
            cors_allowed_origins: Vec::new(),
            pool: PoolConfig::default(),
            pre_request: None,
            openapi_title: None,
            openapi_server_url: None,
            openapi_mode: OpenApiMode::default(),
            routing: RoutingConfig::default(),
            replica: ReplicaConfig::default(),
            cache: CacheConfig::default(),
            pubsub: crate::pubsub::PubSubConfig::default(),
            mcp: McpConfig::default(),
        }
    }
}

/// Security and session limits for MCP Streamable HTTP (`/mcp`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct McpConfig {
    /// Allowed `Host` header values for `/mcp` (DNS-rebinding protection).
    /// Defaults to loopback (`localhost`, `127.0.0.1`, `[::1]`).
    pub allowed_hosts: Vec<String>,
    /// Allowed browser `Origin` headers for `/mcp`. Empty rejects cross-origin
    /// requests carrying an `Origin` header (strict Origin validation).
    pub allowed_origins: Vec<String>,
    /// Maximum concurrent MCP HTTP sessions (bounds memory/task usage).
    pub max_sessions: usize,
    /// Idle timeout in seconds for MCP HTTP sessions.
    pub session_idle_timeout_secs: u64,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            allowed_hosts: vec![
                "localhost".to_string(),
                "127.0.0.1".to_string(),
                "[::1]".to_string(),
            ],
            allowed_origins: Vec::new(),
            max_sessions: 256,
            session_idle_timeout_secs: 120,
        }
    }
}

/// JWT signing algorithm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JwtAlgorithm {
    /// HMAC-SHA256 (symmetric secret).
    HS256,
    /// HMAC-SHA384 (symmetric secret).
    HS384,
    /// HMAC-SHA512 (symmetric secret).
    HS512,
    /// RSA-SHA256 (asymmetric — public key verification).
    RS256,
    /// Ed25519 (asymmetric — public key verification).
    EdDSA,
}

/// OpenAPI generation mode.
///
/// Controls how the OpenAPI spec is generated and what it exposes.
///
/// # PostgREST equivalent
///
/// `openapi-mode` config key: `follow-privileges`, `ignore-privileges`, `disabled`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum OpenApiMode {
    /// Show all tables/functions regardless of role privileges.
    ///
    /// The spec shows everything the anonymous role can see.
    /// Fastest — no per-role filtering needed.
    #[default]
    IgnorePrivileges,

    /// Filter the spec based on the requesting role's `GRANT`ed privileges.
    ///
    /// Requires an additional query per unique role to determine visible tables.
    /// Cached per role, invalidated on schema reload.
    FollowPrivileges,

    /// Disable the OpenAPI endpoint entirely (`GET /` returns 404).
    Disabled,
}

/// Configuration for read replicas and load balancing.
///
/// When `replica_dsns` is non-empty or discovery is configured, pgvis creates a replica-aware backend that:
/// - Routes mutations (`is_mutation = true`) exclusively to the primary
/// - Distributes reads across healthy replicas (and optionally the primary)
/// - Excludes replicas whose replication lag exceeds `max_replication_lag_bytes`
///
/// ## Failover Model
///
/// pgvis does NOT handle promotion. An external tool (Patroni, pg_auto_failover,
/// DNS/VIP flip) promotes a replica to primary. pgvis detects connection loss and
/// reconnects — `deadpool` evicts broken connections and the next checkout resolves
/// the DSN anew.
///
/// ## Example (TOML)
///
/// ```toml
/// [replica]
/// replica_dsns = [
///   "postgres://replica1:5432/mydb",
///   "postgres://replica2:5432/mydb",
/// ]
/// max_replication_lag_bytes = 10485760  # 10 MB
/// health_check_interval_ms = 5000
/// primary_reads = true
/// ```
#[derive(Clone, Serialize, Deserialize)]
pub struct ReplicaConfig {
    /// DSNs of read replicas.
    ///
    /// When non-empty, enables replica-aware routing. Each DSN gets its own
    /// connection pool with the same `pool_size` / `pool_timeout_ms` as the primary.
    ///
    /// Environment variable: `PGVIS_REPLICA_DSNS` (comma-separated).
    #[serde(default, skip_serializing)]
    pub replica_dsns: Vec<String>,

    /// Opt-in discovery of direct physical streaming standbys. Static DSNs remain supported.
    #[serde(default)]
    pub discovery: Option<ReplicaDiscoveryConfig>,

    /// Maximum acceptable replication lag in bytes.
    ///
    /// Replicas whose WAL replay position is more than this many bytes behind
    /// the primary's current WAL position are excluded from the read pool.
    /// Checked by the health monitor on each tick.
    ///
    /// Default: 10 MB (10_485_760 bytes). Set to 0 to disable lag checking.
    #[serde(default = "default_max_replication_lag_bytes")]
    pub max_replication_lag_bytes: u64,

    /// How often to check replica health and replication lag (milliseconds).
    ///
    /// The health monitor queries `pg_current_wal_lsn()` on the primary and
    /// `pg_last_wal_replay_lsn()` on each replica at this interval.
    ///
    /// Default: 5000 (5 seconds).
    #[serde(default = "default_health_check_interval_ms")]
    pub health_check_interval_ms: u64,

    /// Whether the primary should also serve read queries.
    ///
    /// When `true`, the primary participates in read load balancing alongside
    /// replicas. When `false`, reads go exclusively to replicas (primary handles
    /// only writes). If all replicas are unhealthy, reads fall back to the
    /// primary regardless of this setting.
    ///
    /// Default: `true`.
    #[serde(default = "default_primary_reads")]
    pub primary_reads: bool,
}

impl std::fmt::Debug for ReplicaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaConfig")
            .field(
                "replica_dsns",
                &self.replica_dsns.iter().map(|_| "<redacted>").collect::<Vec<_>>(),
            )
            .field("discovery", &self.discovery)
            .field("max_replication_lag_bytes", &self.max_replication_lag_bytes)
            .field("health_check_interval_ms", &self.health_check_interval_ms)
            .field("primary_reads", &self.primary_reads)
            .finish()
    }
}

impl Default for ReplicaConfig {
    fn default() -> Self {
        Self {
            replica_dsns: Vec::new(),
            discovery: None,
            max_replication_lag_bytes: default_max_replication_lag_bytes(),
            health_check_interval_ms: default_health_check_interval_ms(),
            primary_reads: default_primary_reads(),
        }
    }
}

/// Discovery uses the primary's `pg_stat_replication`, never a replication
/// client's ephemeral TCP port. Only directly reachable physical standbys on
/// an explicitly trusted network are supported; cascading/NAT needs static DSNs.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReplicaDiscoveryConfig {
    pub refresh_interval_ms: u64,
    /// Failed refreshes disable discovered routing immediately. Retained pools
    /// are retired after this deadline without successful discovery.
    pub stale_after_ms: u64,
    /// Includes retiring entries until their in-flight connections drain.
    pub max_nodes: usize,
    /// PostgreSQL listening port; otherwise inherit the primary's single port.
    pub port: Option<u16>,
    /// Required allow-list, evaluated before sending credentials to any address.
    pub trusted_cidrs: Vec<String>,
    /// Development-only escape hatch. Normally discovery requires sslmode=require
    /// and a valid platform-trusted certificate for the observed hostname/IP.
    pub allow_insecure: bool,
}

impl Default for ReplicaDiscoveryConfig {
    fn default() -> Self {
        Self {
            refresh_interval_ms: 5000,
            stale_after_ms: 30000,
            max_nodes: 8,
            port: None,
            trusted_cidrs: Vec::new(),
            allow_insecure: false,
        }
    }
}

/// Connection pool configuration for Postgres backends.
///
/// Controls pool size, checkout/create/recycle timeouts, TCP keepalive, and
/// connection recycling strategy. These settings apply to both the primary pool
/// and all replica pools.
///
/// ## Example (TOML)
///
/// ```toml
/// [pool]
/// size = 16
/// timeout_ms = 5000
/// create_timeout_ms = 5000
/// recycle_timeout_ms = 5000
/// keepalives = true
/// keepalives_idle_secs = 60
/// connect_timeout_secs = 10
/// recycling_method = "Verified"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    /// Maximum number of database connections in the pool.
    ///
    /// Each concurrent request holds one connection for its transaction duration.
    /// For replicas, each replica pool gets this many connections independently.
    ///
    /// Default: 16.
    #[serde(default = "default_pool_size")]
    pub size: u32,

    /// Pool checkout timeout in milliseconds.
    ///
    /// If all connections are busy and a new request arrives, it will wait
    /// up to this duration before returning a 503 Service Unavailable error.
    /// Set to 0 for no timeout (not recommended).
    ///
    /// Default: 5000 (5 seconds).
    #[serde(default = "default_pool_timeout_ms")]
    pub timeout_ms: u64,

    /// Timeout for creating a new connection in milliseconds.
    ///
    /// Bounds how long establishing a new TCP connection + TLS handshake +
    /// Postgres auth can take before giving up and returning an error.
    /// Set to 0 for no timeout.
    ///
    /// Default: 5000 (5 seconds).
    #[serde(default = "default_pool_create_timeout_ms")]
    pub create_timeout_ms: u64,

    /// Timeout for recycling (validating) an existing connection in milliseconds.
    ///
    /// When a pooled connection is checked out, the recycling query must
    /// complete within this time or the connection is discarded.
    /// Set to 0 for no timeout.
    ///
    /// Default: 5000 (5 seconds).
    #[serde(default = "default_pool_recycle_timeout_ms")]
    pub recycle_timeout_ms: u64,

    /// Whether TCP keepalive is enabled on connections.
    ///
    /// When true, the OS sends periodic TCP keepalive probes to detect dead
    /// connections (critical for connections through NATs/firewalls/load balancers
    /// that silently drop idle TCP connections).
    ///
    /// Default: true.
    #[serde(default = "default_keepalives")]
    pub keepalives: bool,

    /// TCP keepalive idle time in seconds.
    ///
    /// How long a connection must be idle before the first keepalive probe is sent.
    /// Lower values detect dead connections faster but generate more traffic.
    /// Only effective when `keepalives = true`.
    ///
    /// Default: 60 (1 minute).
    #[serde(default = "default_keepalives_idle_secs")]
    pub keepalives_idle_secs: u64,

    /// TCP connection timeout in seconds.
    ///
    /// Maximum time to wait for a TCP connection to be established with the
    /// Postgres server. This is independent of the pool checkout timeout —
    /// it bounds the underlying socket connect.
    ///
    /// Default: 10 seconds. Set to 0 for no timeout.
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,

    /// Maximum simultaneous backend checkouts waiting on the pool. Further
    /// requests fail with 503 instead of retaining an unbounded queue.
    #[serde(default = "default_pool_max_waiters")]
    pub max_waiters: usize,

    /// Client-side query deadline, including transaction setup and completion.
    /// A configured SQL statement timeout gets an additional second to report
    /// its own error. Zero explicitly disables this network deadline.
    #[serde(default = "default_pool_query_timeout_ms")]
    pub query_timeout_ms: u64,

    /// Optional additive-increase/multiplicative-decrease pool sizing. `size`
    /// remains the hard ceiling; resizing never cancels checked-out work.
    #[serde(default)]
    pub adaptive: Option<AdaptivePoolConfig>,

    /// Connection recycling method.
    ///
    /// Controls how connections are validated when returned to the pool:
    /// - `Fast` — check `is_closed()` only (cheapest, no round-trip)
    /// - `Verified` — execute an empty query (`""`) to ensure the connection
    ///   responds (one round-trip, catches stale/dead connections)
    /// - `Clean` — run DISCARD-like statements (CLOSE ALL, RESET ALL, UNLISTEN *,
    ///   etc.) to ensure a pristine session state (most thorough, several round-trips)
    ///
    /// Default: `Fast`.
    #[serde(default)]
    pub recycling_method: RecyclingMethod,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            size: default_pool_size(),
            timeout_ms: default_pool_timeout_ms(),
            create_timeout_ms: default_pool_create_timeout_ms(),
            recycle_timeout_ms: default_pool_recycle_timeout_ms(),
            keepalives: default_keepalives(),
            keepalives_idle_secs: default_keepalives_idle_secs(),
            connect_timeout_secs: default_connect_timeout_secs(),
            recycling_method: RecyclingMethod::default(),
            max_waiters: default_pool_max_waiters(),
            query_timeout_ms: default_pool_query_timeout_ms(),
            adaptive: None,
        }
    }
}

/// AIMD feedback is measured over a complete query/transaction, excluding
/// checkout wait. Choose a target for this pool's workload, not a global SLO.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AdaptivePoolConfig {
    pub min_size: usize,
    pub target_query_time_ms: u64,
    pub adjustment_interval_ms: u64,
}

impl Default for AdaptivePoolConfig {
    fn default() -> Self {
        Self {
            min_size: 2,
            target_query_time_ms: 100,
            adjustment_interval_ms: 1000,
        }
    }
}

fn default_pool_max_waiters() -> usize {
    1024
}
fn default_pool_query_timeout_ms() -> u64 {
    30_000
}

/// Connection recycling method for pooled Postgres connections.
///
/// Determines how connections are validated when checked out from the pool.
/// Trade-off: cheaper methods are faster but may miss stale connections;
/// thorough methods catch more issues but cost round-trips.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum RecyclingMethod {
    /// Check `is_closed()` only — no database round-trip.
    ///
    /// Cheapest option. Works well when connections are short-lived or when
    /// the network is reliable. May not detect connections silently killed by
    /// NAT/firewall timeouts.
    #[default]
    Fast,

    /// Execute an empty query to verify the connection is alive.
    ///
    /// One round-trip per checkout. Catches stale TCP connections that appear
    /// open but are actually dead. Recommended for production deployments
    /// behind load balancers.
    Verified,

    /// Execute DISCARD-like SQL to reset session state.
    ///
    /// Runs: `CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL;
    /// UNLISTEN *; SELECT pg_advisory_unlock_all(); DISCARD TEMP; DISCARD SEQUENCES;`
    ///
    /// Most thorough — guarantees a pristine connection with no leftover
    /// cursors, locks, or session variables. Use when connections might be
    /// shared across contexts with different session settings.
    Clean,
}

// --- Default value helpers ---

fn default_schemas() -> Vec<String> {
    vec!["public".to_string()]
}

fn default_jwt_algo() -> JwtAlgorithm {
    JwtAlgorithm::HS256
}

fn default_jwt_require_exp() -> bool {
    true
}

fn default_max_rows() -> Option<u64> {
    Some(1_000)
}

fn default_count_exact_enabled() -> bool {
    true
}

fn default_role_claim_key() -> String {
    "role".to_string()
}

fn default_routing_prefix() -> String {
    "api".to_string()
}

fn default_schema_in_path() -> bool {
    true
}

fn default_default_schema() -> String {
    "public".to_string()
}

fn default_mcp_separator() -> char {
    '/'
}

fn default_statement_timeout_ms() -> Option<u64> {
    Some(30_000) // 30 seconds
}

fn default_pool_size() -> u32 {
    16
}

fn default_pool_timeout_ms() -> u64 {
    5_000 // 5 seconds
}

fn default_pool_create_timeout_ms() -> u64 {
    5_000 // 5 seconds
}

fn default_pool_recycle_timeout_ms() -> u64 {
    5_000 // 5 seconds
}

fn default_keepalives() -> bool {
    true
}

fn default_keepalives_idle_secs() -> u64 {
    60 // 1 minute
}

fn default_connect_timeout_secs() -> u64 {
    10
}

fn default_max_replication_lag_bytes() -> u64 {
    10_485_760 // 10 MB
}

fn default_health_check_interval_ms() -> u64 {
    5_000 // 5 seconds
}

fn default_primary_reads() -> bool {
    true
}

fn default_cache_ttl_seconds() -> u64 {
    60 // 1 minute
}

fn default_cache_max_entries() -> u64 {
    10_000
}

fn default_cache_max_entry_bytes() -> usize {
    262_144 // 256 KiB
}

fn default_cache_max_total_bytes() -> usize {
    67_108_864 // 64 MiB
}

// ---------------------------------------------------------------------------
// Data Cache Configuration
// ---------------------------------------------------------------------------

/// In-memory response cache configuration for read queries.
///
/// When enabled, pgvis caches responses for primary-key lookups (and optionally
/// list/collection queries) with a configurable TTL. Cache entries are automatically
/// invalidated when any mutation (INSERT/UPDATE/DELETE) targets the same table.
///
/// ## Example (TOML)
///
/// ```toml
/// [cache]
/// enabled = true
/// ttl_seconds = 60
/// max_entries = 10000
/// cache_lists = true
/// ```
///
/// ## Interaction with Embedded Library
///
/// The cache is created internally by the router's `build_app()` when `enabled = true`.
/// No extra setup is required by `pgvis-lib` consumers — just pass `CacheConfig` in `Config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheConfig {
    /// Whether response caching is enabled.
    ///
    /// When `false` (default), no caching occurs and no memory is allocated.
    /// When `true`, an in-memory cache is created with the configured capacity/TTL.
    #[serde(default)]
    pub enabled: bool,

    /// Time-to-live in seconds for cached entries.
    ///
    /// After this duration, cached entries expire and the next read re-queries
    /// the database. A lower TTL gives fresher data; a higher TTL reduces DB load.
    ///
    /// Default: 60 seconds.
    #[serde(default = "default_cache_ttl_seconds")]
    pub ttl_seconds: u64,

    /// Maximum number of entries the cache can hold.
    ///
    /// When the cache is full, least-recently-used entries are evicted.
    /// Set this based on expected working set size.
    ///
    /// Default: 10000.
    #[serde(default = "default_cache_max_entries")]
    pub max_entries: u64,

    /// Whether to cache list/collection queries (not just PK lookups).
    ///
    /// PK lookups are safe to cache because the cache key is deterministic
    /// (table + PK values). List queries use a SQL+params hash as the key,
    /// which means different filter/order/pagination combos get distinct entries.
    ///
    /// Disabled by default because:
    /// - List queries can have many variations (high cardinality → low hit rate)
    /// - Invalidation is coarse (any mutation clears ALL list entries for the table)
    /// - List responses can be large (memory pressure)
    ///
    /// Default: false (PK-only caching).
    #[serde(default)]
    pub cache_lists: bool,

    /// Maximum serialized body size in bytes for a single cached entry.
    /// Larger responses are served normally but not stored in memory.
    ///
    /// Default: 262144 (256 KiB).
    #[serde(default = "default_cache_max_entry_bytes")]
    pub max_entry_bytes: usize,

    /// Approximate total byte budget across all cached response bodies.
    /// Once reached, new stores are skipped until entries expire or evict.
    ///
    /// Default: 67108864 (64 MiB).
    #[serde(default = "default_cache_max_total_bytes")]
    pub max_total_bytes: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ttl_seconds: default_cache_ttl_seconds(),
            max_entries: default_cache_max_entries(),
            cache_lists: false,
            max_entry_bytes: default_cache_max_entry_bytes(),
            max_total_bytes: default_cache_max_total_bytes(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_debug_and_serialize_redact_secrets() {
        let mut cfg = Config::default();
        cfg.jwt_secret = Some("super-secret-jwt-key-value-32-bytes".into());
        cfg.replica.replica_dsns = vec!["postgres://user:hunter2@replica/db".into()];

        let debug = format!("{cfg:?}");
        assert!(!debug.contains("super-secret"), "jwt_secret leaked in Debug: {debug}");
        assert!(!debug.contains("hunter2"), "replica DSN leaked in Debug: {debug}");
        assert!(debug.contains("<redacted>"));

        let json = serde_json::to_string(&cfg).unwrap();
        assert!(!json.contains("super-secret"), "jwt_secret leaked in Serialize");
        assert!(!json.contains("hunter2"), "replica DSN leaked in Serialize");
    }

    #[test]
    fn schema_cache_serializes_non_empty_maps_for_inspect() {
        let mut cache = crate::cache::SchemaCache::default();
        let ident = crate::cache::QualifiedIdentifier::new("public", "users");
        cache.tables.insert(
            ident.clone(),
            crate::cache::Table {
                ident,
                description: None,
                is_view: false,
                replica_readable: true,
                insertable: true,
                updatable: true,
                deletable: true,
                pk_cols: vec![],
                unique_constraints: vec![],
                columns: Default::default(),
            },
        );
        let json = serde_json::to_string_pretty(&cache)
            .expect("pgvis inspect JSON serialization must succeed on non-empty SchemaCache");
        assert!(json.contains("\"public.users\""));
    }
}
