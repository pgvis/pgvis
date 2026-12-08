//! Schema-driven routing — builds axum routes from the schema cache.
//!
//! The [`build_app`] function is the primary entry point. It takes a [`SchemaCache`],
//! [`Config`], [`Dialect`], and [`Backend`] and produces an `axum::Router` with all routes
//! registered for the exposed schemas.
//!
//! ## Routing Modes
//!
//! Three routing modes controlled by [`RoutingConfig`](pgvis_core::config::RoutingConfig):
//! 1. **Full path** (`schema_in_path=true`): `/{prefix}/{schema}/{table}` and `/{prefix}/{schema}/rpc/{fn}`
//! 2. **Prefix only** (`schema_in_path=false`, `prefix="api"`): `/{prefix}/{table}` (schema from `Accept-Profile` header or default)
//! 3. **PostgREST compat** (`schema_in_path=false`, `prefix=""`): `/{table}` (PostgREST drop-in)

use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use axum::extract::{Extension, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use pgvis_core::backend::{Backend, ExecContext, QueryResult, TxEnd, validate_role_name};
use pgvis_core::config::{JwtAlgorithm, OpenApiMode};
use pgvis_core::plan::{ActionPlan, ApiRequest, RequestBody, RequestMethod, plan_request};
use pgvis_core::preferences::{PreferTx, Preferences};
use pgvis_core::query;
use pgvis_core::query_params::{self, CursorSpec, LogicTree, OrderItem};
use pgvis_core::select_ast::SelectItem;
use pgvis_core::{Config, Dialect, Error, SchemaCache};
use serde::de::DeserializeOwned;
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::data_cache::DataCache;
use crate::openapi;
use crate::response;

/// Minimum length (bytes) for symmetric HMAC JWT secrets (HS256/HS384/HS512).
///
/// Mirrors PostgREST's 32-byte minimum to prevent weak/empty signing secrets.
const MIN_HMAC_SECRET_BYTES: usize = 32;

/// Pre-parsed JWT decoding key and validation rules, built once from [`Config`].
#[derive(Clone)]
pub(crate) struct JwtVerifier {
    decoding_key: jsonwebtoken::DecodingKey,
    validation: jsonwebtoken::Validation,
}

impl JwtVerifier {
    pub(crate) fn from_config(config: &Config) -> Option<Result<Self, String>> {
        let secret = config.jwt_secret.as_ref()?;
        Some(Self::build(secret, config))
    }

    fn build(secret: &str, config: &Config) -> Result<Self, String> {
        use jsonwebtoken::{Algorithm, DecodingKey, Validation};

        let algorithm = match config.jwt_algo {
            JwtAlgorithm::HS256 => Algorithm::HS256,
            JwtAlgorithm::HS384 => Algorithm::HS384,
            JwtAlgorithm::HS512 => Algorithm::HS512,
            JwtAlgorithm::RS256 => Algorithm::RS256,
            JwtAlgorithm::EdDSA => Algorithm::EdDSA,
        };

        let decoding_key = match algorithm {
            Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512 => {
                if secret.len() < MIN_HMAC_SECRET_BYTES {
                    return Err(format!(
                        "HMAC jwt_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes long"
                    ));
                }
                DecodingKey::from_secret(secret.as_bytes())
            }
            Algorithm::RS256 => DecodingKey::from_rsa_pem(secret.as_bytes())
                .map_err(|e| format!("RS256 JWT public key (PEM) failed to parse: {e}"))?,
            Algorithm::EdDSA => DecodingKey::from_ed_pem(secret.as_bytes())
                .map_err(|e| format!("EdDSA JWT public key (PEM) failed to parse: {e}"))?,
            _ => {
                if secret.len() < MIN_HMAC_SECRET_BYTES {
                    return Err(format!(
                        "HMAC jwt_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes long"
                    ));
                }
                DecodingKey::from_secret(secret.as_bytes())
            }
        };

        let mut validation = Validation::new(algorithm);
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.required_spec_claims = std::collections::HashSet::new();
        if config.jwt_require_exp {
            validation.required_spec_claims.insert("exp".to_string());
        }
        match &config.jwt_aud {
            Some(aud) => {
                validation.set_audience(&[aud]);
                validation.required_spec_claims.insert("aud".to_string());
            }
            None => validation.validate_aud = false,
        }
        if let Some(ref iss) = config.jwt_iss {
            validation.set_issuer(&[iss]);
            validation.required_spec_claims.insert("iss".to_string());
        }

        Ok(Self {
            decoding_key,
            validation,
        })
    }
}

/// Shared application state, hot-swappable via `ArcSwap`.
///
/// The [`SchemaCache`] is stored behind `ArcSwap` so it can be atomically
/// updated without rebuilding routes. Handlers load the latest snapshot on
/// each request.
#[derive(Clone)]
pub struct AppState {
    /// The schema cache — hot-swappable for live schema reloads.
    pub cache: Arc<ArcSwap<SchemaCache>>,
    /// The shared configuration (routing, auth, feature gates).
    pub config: Arc<Config>,
    /// The SQL dialect (Postgres or SQLite capability flags).
    pub dialect: Arc<Dialect>,
    /// The database backend for query execution.
    pub backend: Arc<dyn Backend>,
    /// In-memory data cache for read responses (None when caching is disabled).
    pub data_cache: Option<Arc<DataCache>>,
    /// Pre-parsed JWT verifier (None when `config.jwt_secret` is unset).
    jwt_verifier: Arc<Option<Result<JwtVerifier, String>>>,
    /// Cached OpenAPI JSON, lazily populated and invalidated on schema reload.
    /// Tuple: (schema cache the spec was built from, serialized Value). The
    /// `Weak` pins that cache's allocation, so a reloaded cache can never reuse
    /// its address and be mistaken for it.
    openapi_cache: Arc<std::sync::Mutex<(std::sync::Weak<SchemaCache>, Option<serde_json::Value>)>>,
}

// ---------------------------------------------------------------------------
// In-process RPC adapter
// ---------------------------------------------------------------------------

/// Identity for an in-process RPC call.
///
/// Substitutes for JWT verification on the HTTP path: the supplied `role` and
/// `claims` are applied via `SET LOCAL role` / `request.jwt.claims` GUC inside
/// the execution transaction, so row-level security and `current_setting(...)`
/// logic behave exactly as they would for an authenticated HTTP request.
///
/// Use [`CallerIdentity::anonymous`] for trusted in-process callers that run
/// under the database connection's default DSN role (with no `SET LOCAL ROLE`).
/// To impersonate a specific database role (such as an unprivileged `anon`
/// role), use [`CallerIdentity::with_role`].
#[derive(Debug, Clone, Default)]
pub struct CallerIdentity {
    /// Role to `SET LOCAL role` to (e.g. `Some("authenticated")`). `None` keeps
    /// the connection's default DSN role.
    pub role: Option<String>,
    /// Raw JWT claims propagated as the `request.jwt.claims` GUC.
    pub claims: Option<serde_json::Value>,
}

impl CallerIdentity {
    /// A trusted in-process caller using the connection's default DSN role
    /// (no `SET LOCAL ROLE`, no JWT claims).
    pub fn anonymous() -> Self {
        Self::default()
    }

    /// A caller bound to a specific database role.
    pub fn with_role(role: impl Into<String>) -> Self {
        Self {
            role: Some(role.into()),
            claims: None,
        }
    }
}

impl AppState {
    /// Assemble shared application state from its parts.
    ///
    /// The in-memory data cache is created when `config.cache.enabled`. Build the
    /// state once and share it between [`build_router`] (for the HTTP API) and
    /// [`call_rpc`](Self::call_rpc) (for in-process calls) so both observe the
    /// same cache and schema snapshot.
    pub fn new(
        cache: Arc<ArcSwap<SchemaCache>>,
        config: Arc<Config>,
        dialect: Arc<Dialect>,
        backend: Arc<dyn Backend>,
    ) -> Self {
        let data_cache = if config.cache.enabled {
            Some(Arc::new(DataCache::new(&config.cache)))
        } else {
            None
        };
        let jwt_verifier = Arc::new(JwtVerifier::from_config(&config));

        Self {
            cache,
            config,
            dialect,
            backend,
            data_cache,
            jwt_verifier,
            openapi_cache: Arc::new(std::sync::Mutex::new((std::sync::Weak::new(), None))),
        }
    }

    /// Invoke a database function in-process through the full pgvis pipeline
    /// (plan → render → role/GUC-applied execute), returning the raw
    /// [`QueryResult`]. This is the programmatic equivalent of a
    /// `POST /rpc/{function}` request — no HTTP round-trip, and unlike a direct
    /// pool query it honours the auth/RLS context carried by `caller`.
    ///
    /// `args` is the function argument object (named arguments); pass
    /// `serde_json::json!({})` for a no-argument function.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if planning fails (e.g. unknown function/schema) or the
    /// backend execution fails.
    pub async fn call_rpc(
        &self,
        schema: &str,
        function: &str,
        args: serde_json::Value,
        caller: &CallerIdentity,
    ) -> Result<QueryResult, Error> {
        self.call_rpc_inner(schema, function, args, caller, false)
            .await
    }

    async fn call_rpc_inner(
        &self,
        schema: &str,
        function: &str,
        args: serde_json::Value,
        caller: &CallerIdentity,
        raw_body: bool,
    ) -> Result<QueryResult, Error> {
        let cache = self.cache.load();

        // Build the adapter-agnostic request for an RPC POST call. Mirrors the
        // RPC shape produced by `build_api_request` on the HTTP path, minus the
        // HTTP-only concerns (filters, ordering, range, preferences).
        let api_request = ApiRequest {
            schema: schema.to_string(),
            target: function.to_string(),
            method: RequestMethod::Post,
            is_rpc: true,
            select: vec![SelectItem::Star],
            filters: Vec::new(),
            order: Vec::new(),
            range: None,
            preferences: Preferences::default(),
            body: Some(RequestBody::Single(args)),
            on_conflict: None,
            columns: None,
            logic_filters: Vec::new(),
            cursor: None,
        };

        let plan = plan_request(&api_request, &cache, &self.dialect, &self.config)?;

        // Postgres: CTE-wrapped single-row JSON result. SQLite: raw SQL (the
        // backend assembles JSON). Matches the dispatch_request branching.
        let (sql, params) = if self.dialect.supports_set_local {
            query::render(&plan, &self.dialect)?
        } else {
            query::render_inner(&plan, &self.dialect)?
        };

        // Build the execution context from the explicit caller identity rather
        // than from parsed HTTP headers.
        let isolation_level = match &plan {
            ActionPlan::Call(c) => c.function_info.isolation_level,
            _ => None,
        };
        let tx_end = if self.config.tx_rollback_all {
            Some(TxEnd::Rollback)
        } else {
            None
        };
        let exec_ctx = ExecContext {
            role: caller.role.clone(),
            claims: caller.claims.clone(),
            pre_request: self.config.pre_request.clone(),
            statement_timeout: self.config.statement_timeout_ms,
            tx_end,
            is_mutation: plan_writes(&plan),
            require_primary: !pgvis_core::plan::replica_read_eligible(&plan, &cache),
            raw_body,
            max_affected: None,
            single_row: false,
            isolation_level,
            search_path: build_search_path(&self.config),
            timezone: None,
        };

        let result = self.backend.execute(&exec_ctx, &sql, &params).await?;

        // Invalidate the data cache on a committed mutating call, mirroring the
        // HTTP dispatch path. A volatile RPC may touch any table, so clear all.
        if exec_ctx.tx_end != Some(TxEnd::Rollback) {
            if let Some(dc) = &self.data_cache {
                match &plan {
                    ActionPlan::Mutate(mutate_plan) => dc.invalidate_table(&mutate_plan.target),
                    ActionPlan::Call(call_plan)
                        if call_plan.function_info.volatility
                            == pgvis_core::cache::Volatility::Volatile =>
                    {
                        dc.invalidate_all()
                    }
                    _ => {}
                }
            }
        }

        Ok(result)
    }

    /// Call a scalar-returning function and deserialize its single value into `T`.
    ///
    /// Scalar and `RETURNS jsonb`/composite functions render as
    /// `SELECT fn(...) AS result`, so the response body is `[{"result": <value>}]`.
    /// This unwraps that to `<value>` before deserializing. Use it for functions
    /// returning a scalar (e.g. `BIGINT`) or a single JSON object.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on call failure, or if the function produced no row or a
    /// value incompatible with `T`. Use `Option<T>` when SQL `NULL` is valid;
    /// a missing row remains an error even for nullable types.
    pub async fn call_rpc_scalar<T: DeserializeOwned>(
        &self,
        schema: &str,
        function: &str,
        args: serde_json::Value,
        caller: &CallerIdentity,
    ) -> Result<T, Error> {
        let result = self
            .call_rpc_inner(schema, function, args, caller, true)
            .await?;
        if let Some(raw) = result.raw_body {
            if raw
                .iter()
                .find(|b| !b.is_ascii_whitespace())
                .is_some_and(|&b| b == b'[')
            {
                #[derive(serde::Deserialize)]
                struct ScalarRow<T> {
                    result: T,
                }
                let mut rows: Vec<ScalarRow<T>> = serde_json::from_slice(&raw).map_err(|e| {
                    Error::Internal(format!("rpc {schema}.{function} deserialize: {e}"))
                })?;
                if rows.is_empty() {
                    return Err(Error::Internal(format!(
                        "rpc {schema}.{function} returned no scalar value"
                    )));
                }
                return Ok(rows.swap_remove(0).result);
            }
            let body: serde_json::Value = serde_json::from_slice(&raw).map_err(|e| {
                Error::Internal(format!("rpc {schema}.{function} deserialize: {e}"))
            })?;
            let value = unwrap_scalar_body(body).ok_or_else(|| {
                Error::Internal(format!("rpc {schema}.{function} returned no scalar value"))
            })?;
            return serde_json::from_value(value)
                .map_err(|e| Error::Internal(format!("rpc {schema}.{function} deserialize: {e}")));
        }
        let value = unwrap_scalar_body(result.body).ok_or_else(|| {
            Error::Internal(format!("rpc {schema}.{function} returned no scalar value"))
        })?;
        serde_json::from_value(value)
            .map_err(|e| Error::Internal(format!("rpc {schema}.{function} deserialize: {e}")))
    }

    /// Like [`call_rpc_scalar`](Self::call_rpc_scalar) but returns `None` when
    /// the function yields SQL `NULL` or no row (for nullable-scalar functions).
    pub async fn call_rpc_scalar_opt<T: DeserializeOwned>(
        &self,
        schema: &str,
        function: &str,
        args: serde_json::Value,
        caller: &CallerIdentity,
    ) -> Result<Option<T>, Error> {
        let result = self
            .call_rpc_inner(schema, function, args, caller, true)
            .await?;
        if let Some(raw) = result.raw_body {
            if raw
                .iter()
                .find(|b| !b.is_ascii_whitespace())
                .is_some_and(|&b| b == b'[')
            {
                fn none<T>() -> Option<T> {
                    None
                }
                #[derive(serde::Deserialize)]
                struct ScalarRowOpt<T> {
                    #[serde(default = "none")]
                    result: Option<T>,
                }
                let rows: Vec<ScalarRowOpt<T>> = serde_json::from_slice(&raw).map_err(|e| {
                    Error::Internal(format!("rpc {schema}.{function} deserialize: {e}"))
                })?;
                return Ok(rows.into_iter().next().and_then(|r| r.result));
            }
            let body: serde_json::Value = serde_json::from_slice(&raw).map_err(|e| {
                Error::Internal(format!("rpc {schema}.{function} deserialize: {e}"))
            })?;
            let Some(value) = unwrap_scalar_body(body).filter(|value| !value.is_null()) else {
                return Ok(None);
            };
            return serde_json::from_value(value)
                .map(Some)
                .map_err(|e| Error::Internal(format!("rpc {schema}.{function} deserialize: {e}")));
        }
        let Some(value) = unwrap_scalar_body(result.body).filter(|value| !value.is_null()) else {
            return Ok(None);
        };
        serde_json::from_value(value)
            .map(Some)
            .map_err(|e| Error::Internal(format!("rpc {schema}.{function} deserialize: {e}")))
    }

    /// Call a set-returning function (`RETURNS TABLE(...)` / `SETOF`) and
    /// deserialize each row into `T`. The body is a JSON array of row objects.
    pub async fn call_rpc_rows<T: DeserializeOwned>(
        &self,
        schema: &str,
        function: &str,
        args: serde_json::Value,
        caller: &CallerIdentity,
    ) -> Result<Vec<T>, Error> {
        let result = self
            .call_rpc_inner(schema, function, args, caller, true)
            .await?;
        if let Some(raw) = result.raw_body {
            return serde_json::from_slice(&raw).map_err(|e| {
                Error::Internal(format!("rpc {schema}.{function} rows deserialize: {e}"))
            });
        }
        serde_json::from_value(result.body)
            .map_err(|e| Error::Internal(format!("rpc {schema}.{function} rows deserialize: {e}")))
    }

    /// Read rows from a table/view in-process — the programmatic equivalent of a
    /// `GET /{table}?<params>` request against the exposed table API. `params`
    /// uses the same PostgREST-style query syntax as the HTTP endpoint, e.g.
    /// `{"id": "eq.123", "select": "id,email", "deleted_at": "is.null", "limit": "1"}`.
    ///
    /// Runs the full plan → render → role/GUC-applied execute pipeline (no HTTP
    /// round-trip) and returns the raw [`QueryResult`] whose `body` is a JSON
    /// array of row objects. The data cache is bypassed (always a fresh read).
    pub async fn call_read(
        &self,
        schema: &str,
        table: &str,
        params: &HashMap<String, String>,
        caller: &CallerIdentity,
    ) -> Result<QueryResult, Error> {
        self.call_read_inner(schema, table, params, caller, false)
            .await
    }

    async fn call_read_inner(
        &self,
        schema: &str,
        table: &str,
        params: &HashMap<String, String>,
        caller: &CallerIdentity,
        raw_body: bool,
    ) -> Result<QueryResult, Error> {
        let cache = self.cache.load();
        let params = &QueryParams::from(params);

        let select = match params.get("select") {
            Some(s) => {
                let parsed = query_params::parse_select(s)
                    .map_err(|e| Error::invalid_select(e.to_string()))?;
                if parsed.is_empty() {
                    vec![SelectItem::Star]
                } else {
                    parsed
                }
            }
            None => vec![SelectItem::Star],
        };

        let order = match params.get("order") {
            Some(s) => {
                let items = query_params::parse_order(s).map_err(|e| Error::Parse {
                    message: e.to_string(),
                    detail: None,
                    code: pgvis_core::error::ErrorCode::InvalidOrder,
                })?;
                items
                    .into_iter()
                    .filter_map(|it| match it {
                        OrderItem::Term(t) => Some(t),
                        OrderItem::Relation(_) => None,
                    })
                    .collect()
            }
            None => Vec::new(),
        };

        let api_request = ApiRequest {
            schema: schema.to_string(),
            target: table.to_string(),
            method: RequestMethod::Get,
            is_rpc: false,
            select,
            filters: parse_filters_from_params(params)?,
            order,
            range: parse_range_from_params(params)?,
            preferences: Preferences::default(),
            body: None,
            on_conflict: None,
            columns: None,
            logic_filters: parse_logic_filters_from_params(params)?,
            cursor: parse_cursor_from_params(params),
        };

        let plan = plan_request(&api_request, &cache, &self.dialect, &self.config)?;
        let (sql, sql_params) = if self.dialect.supports_set_local {
            query::render(&plan, &self.dialect)?
        } else {
            query::render_inner(&plan, &self.dialect)?
        };

        let exec_ctx = ExecContext {
            role: caller.role.clone(),
            claims: caller.claims.clone(),
            pre_request: self.config.pre_request.clone(),
            statement_timeout: self.config.statement_timeout_ms,
            tx_end: None,
            is_mutation: false,
            require_primary: !pgvis_core::plan::replica_read_eligible(&plan, &cache),
            raw_body,
            max_affected: None,
            single_row: false,
            isolation_level: None,
            search_path: build_search_path(&self.config),
            timezone: None,
        };

        self.backend.execute(&exec_ctx, &sql, &sql_params).await
    }

    /// Typed convenience over [`call_read`](Self::call_read): deserialize each
    /// returned row into `T`.
    pub async fn call_read_rows<T: DeserializeOwned>(
        &self,
        schema: &str,
        table: &str,
        params: &HashMap<String, String>,
        caller: &CallerIdentity,
    ) -> Result<Vec<T>, Error> {
        let result = self
            .call_read_inner(schema, table, params, caller, true)
            .await?;
        if let Some(raw) = result.raw_body {
            return serde_json::from_slice(&raw).map_err(|e| {
                Error::Internal(format!("read {schema}.{table} rows deserialize: {e}"))
            });
        }
        serde_json::from_value(result.body)
            .map_err(|e| Error::Internal(format!("read {schema}.{table} rows deserialize: {e}")))
    }
}

/// Unwrap a scalar/single-object RPC response body to its inner value.
///
/// Scalar functions render as `SELECT fn(...) AS result`, producing a body of
/// `[{"result": <value>}]`. This returns `<value>`, tolerating the bare-object
/// and bare-value shapes too. A missing row/column is distinct from SQL NULL.
fn unwrap_scalar_body(body: serde_json::Value) -> Option<serde_json::Value> {
    use serde_json::Value;
    let row = match body {
        Value::Array(arr) => match arr.into_iter().next() {
            Some(row) => row,
            None => return None,
        },
        other => other,
    };
    match row {
        Value::Object(mut obj) => obj.remove("result"),
        other => Some(other),
    }
}

// ---------------------------------------------------------------------------
// build_app — the main entry point
// ---------------------------------------------------------------------------

/// Build an axum Router from the [`SchemaCache`], configuration, and backend.
///
/// Routes are generated based on `config.routing`:
/// - `schema_in_path = true`: `/{prefix}/{schema}/{table}` and `/{prefix}/{schema}/rpc/{fn}`
/// - `schema_in_path = false`: `/{prefix}/{table}` and `/{prefix}/rpc/{fn}`
///
/// # Hot Reload
///
/// The returned router uses `ArcSwap<SchemaCache>` so handlers always reference the
/// latest schema cache snapshot. Call `ArcSwap::store` to atomically update the cache
/// without rebuilding routes.
///
/// # Approach
///
/// Rather than generating one route per table (which would require rebuilding the router
/// on schema changes), we use wildcard path parameters and resolve the target at
/// request time against the current schema cache snapshot.
pub fn build_app(
    cache: Arc<ArcSwap<SchemaCache>>,
    config: Arc<Config>,
    dialect: Arc<Dialect>,
    backend: Arc<dyn Backend>,
) -> Router {
    build_router(AppState::new(cache, config, dialect, backend))
}

/// Build the axum Router from a pre-assembled [`AppState`].
///
/// Use this (instead of [`build_app`]) when you also need to keep the
/// [`AppState`] for in-process [`call_rpc`](AppState::call_rpc) calls — build
/// the state once via [`AppState::new`], clone it for the router, and retain a
/// clone for RPC, so both share one data cache and schema snapshot.
pub fn build_router(state: AppState) -> Router {
    let routing = &state.config.routing;
    let prefix = routing.normalized_prefix();

    let mut router = Router::new();

    if routing.schema_in_path {
        // Mode 1: /{prefix}/{schema}/{table} and /{prefix}/{schema}/rpc/{fn}
        if prefix.is_empty() {
            router = router
                .route(
                    "/{schema}/rpc/{function}",
                    get(handle_rpc_with_schema).post(handle_rpc_with_schema),
                )
                .route(
                    "/{schema}/{target}",
                    get(handle_table_with_schema)
                        .head(handle_table_with_schema)
                        .post(handle_table_with_schema)
                        .put(handle_table_with_schema)
                        .patch(handle_table_with_schema)
                        .delete(handle_table_with_schema),
                )
                .route("/", get(handle_root));
        } else {
            let rpc_path = format!("/{prefix}/{{schema}}/rpc/{{function}}");
            let table_path = format!("/{prefix}/{{schema}}/{{target}}");
            let root_path = format!("/{prefix}/");

            router = router
                .route(
                    &rpc_path,
                    get(handle_rpc_with_schema).post(handle_rpc_with_schema),
                )
                .route(
                    &table_path,
                    get(handle_table_with_schema)
                        .head(handle_table_with_schema)
                        .post(handle_table_with_schema)
                        .put(handle_table_with_schema)
                        .patch(handle_table_with_schema)
                        .delete(handle_table_with_schema),
                )
                .route(&root_path, get(handle_root));
        }
    } else {
        // Mode 2/3: /{prefix}/{table} or /{table} (schema from header/default)
        if prefix.is_empty() {
            router = router
                .route(
                    "/rpc/{function}",
                    get(handle_rpc_no_schema).post(handle_rpc_no_schema),
                )
                .route(
                    "/{target}",
                    get(handle_table_no_schema)
                        .head(handle_table_no_schema)
                        .post(handle_table_no_schema)
                        .put(handle_table_no_schema)
                        .patch(handle_table_no_schema)
                        .delete(handle_table_no_schema),
                )
                .route("/", get(handle_root));
        } else {
            let rpc_path = format!("/{prefix}/rpc/{{function}}");
            let table_path = format!("/{prefix}/{{target}}");
            let root_path = format!("/{prefix}/");

            router = router
                .route(
                    &rpc_path,
                    get(handle_rpc_no_schema).post(handle_rpc_no_schema),
                )
                .route(
                    &table_path,
                    get(handle_table_no_schema)
                        .head(handle_table_no_schema)
                        .post(handle_table_no_schema)
                        .put(handle_table_no_schema)
                        .patch(handle_table_no_schema)
                        .delete(handle_table_no_schema),
                )
                .route(&root_path, get(handle_root));
        }
    }

    // Admin/diagnostic endpoint: cache stats and pool status (opt-in only).
    if state.config.diagnostics_enabled {
        router = router.route("/pgvis/cache", get(handle_cache_info));
    }

    // Authenticate every data/metadata route BEFORE Axum buffers JSON bodies
    // or runs query/planning extractors.
    let mut authed = router
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            jwt_auth_middleware,
        ))
        .with_state(state.clone());

    // Unauthenticated liveness probe for load balancers / orchestrators.
    authed = authed.route("/healthz", get(handle_healthz));

    if let Some(cors) = build_cors_layer(&state.config) {
        authed = authed.layer(cors);
    }

    authed
}

/// Unauthenticated health check endpoint (`GET /healthz`).
async fn handle_healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        Json(serde_json::json!({ "status": "ok" })),
    )
}

/// Build an opt-in CORS layer when `config.cors_allowed_origins` is non-empty.
pub fn build_cors_layer(config: &Config) -> Option<CorsLayer> {
    if config.cors_allowed_origins.is_empty() {
        return None;
    }

    let allow_origin = if config.cors_allowed_origins.iter().any(|o| o == "*") {
        AllowOrigin::any()
    } else {
        let origins: Vec<HeaderValue> = config
            .cors_allowed_origins
            .iter()
            .filter_map(|o| HeaderValue::from_str(o.trim()).ok())
            .collect();
        if origins.is_empty() {
            return None;
        }
        AllowOrigin::list(origins)
    };

    Some(
        CorsLayer::new()
            .allow_origin(allow_origin)
            .allow_methods([
                Method::GET,
                Method::HEAD,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
                Method::OPTIONS,
            ])
            .allow_headers([
                http::header::AUTHORIZATION,
                http::header::CONTENT_TYPE,
                http::header::ACCEPT,
                http::header::RANGE,
                http::header::HeaderName::from_static("accept-profile"),
                http::header::HeaderName::from_static("content-profile"),
                http::header::HeaderName::from_static("prefer"),
                http::header::HeaderName::from_static("mcp-session-id"),
                http::header::HeaderName::from_static("mcp-protocol-version"),
                http::header::HeaderName::from_static("last-event-id"),
            ])
            .expose_headers([
                http::header::CONTENT_RANGE,
                http::header::LOCATION,
                http::header::HeaderName::from_static("preference-applied"),
                http::header::HeaderName::from_static("x-next-cursor"),
                http::header::HeaderName::from_static("mcp-session-id"),
            ]),
    )
}

/// Pre-body JWT authentication middleware for [`AppState`] routes.
///
/// Rejects unauthenticated/invalid requests before Axum buffers request bodies
/// or parses query parameters, and stores the [`VerifiedAuth`] in request
/// extensions so downstream handlers reuse it without re-verifying.
pub async fn jwt_auth_middleware(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    if req.method() == Method::OPTIONS {
        return next.run(req).await;
    }
    match verify_jwt_with_cache(req.headers(), &state.config, &state.jwt_verifier) {
        Ok(auth) => {
            req.extensions_mut().insert(auth);
            next.run(req).await
        }
        Err(resp) => resp,
    }
}

/// Opaque state for [`jwt_config_auth_middleware`], holding the server config
/// and pre-parsed JWT verifier.
#[derive(Clone)]
pub struct JwtAuthState {
    config: Arc<Config>,
    verifier: Arc<Option<Result<JwtVerifier, String>>>,
}

/// Pre-body JWT authentication middleware backed by a standalone [`Config`]
/// (used by `/pubsub` and `/mcp` mounts that don't hold [`AppState`]).
pub async fn jwt_config_auth_middleware(
    State(auth_state): State<JwtAuthState>,
    mut req: Request,
    next: Next,
) -> Response {
    if req.method() == Method::OPTIONS {
        return next.run(req).await;
    }
    match verify_jwt_with_cache(req.headers(), &auth_state.config, &auth_state.verifier) {
        Ok(auth) => {
            req.extensions_mut().insert(auth);
            next.run(req).await
        }
        Err(resp) => resp,
    }
}

/// Pre-parse the JWT verifier for standalone config-based middleware state.
pub fn jwt_middleware_state(config: Arc<Config>) -> JwtAuthState {
    let verifier = Arc::new(JwtVerifier::from_config(&config));
    JwtAuthState { config, verifier }
}

// ---------------------------------------------------------------------------
// Handlers — schema_in_path = true
// ---------------------------------------------------------------------------

/// Handle table requests when the schema is in the URL path.
async fn handle_table_with_schema(
    State(state): State<AppState>,
    method: axum::http::Method,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
    Query(query_params): Query<Vec<(String, String)>>,
    auth: Option<Extension<VerifiedAuth>>,
    body: Option<Json<serde_json::Value>>,
) -> Response {
    let schema = params.get("schema").cloned().unwrap_or_default();
    let target = params.get("target").cloned().unwrap_or_default();
    let request_method = http_method_to_request_method(&method);

    dispatch_request_with_auth(
        &state,
        schema,
        target,
        request_method,
        false,
        &headers,
        &QueryParams(query_params),
        body.map(|b| b.0),
        auth.map(|Extension(a)| a),
    )
    .await
}

/// Handle RPC requests when the schema is in the URL path.
async fn handle_rpc_with_schema(
    State(state): State<AppState>,
    method: axum::http::Method,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
    Query(query_params): Query<Vec<(String, String)>>,
    auth: Option<Extension<VerifiedAuth>>,
    body: Option<Json<serde_json::Value>>,
) -> Response {
    let schema = params.get("schema").cloned().unwrap_or_default();
    let function = params.get("function").cloned().unwrap_or_default();

    // RPC accepts GET (immutable functions, args from query params) and POST (args from body)
    let request_method = http_method_to_request_method(&method);
    dispatch_request_with_auth(
        &state,
        schema,
        function,
        request_method,
        true,
        &headers,
        &QueryParams(query_params),
        body.map(|b| b.0),
        auth.map(|Extension(a)| a),
    )
    .await
}

// ---------------------------------------------------------------------------
// Handlers — schema_in_path = false
// ---------------------------------------------------------------------------

/// Handle table requests when the schema comes from headers/config.
async fn handle_table_no_schema(
    State(state): State<AppState>,
    method: axum::http::Method,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
    Query(query_params): Query<Vec<(String, String)>>,
    auth: Option<Extension<VerifiedAuth>>,
    body: Option<Json<serde_json::Value>>,
) -> Response {
    let target = params.get("target").cloned().unwrap_or_default();
    let request_method = http_method_to_request_method(&method);
    let schema = resolve_schema_from_headers(&headers, &request_method, &state.config);

    dispatch_request_with_auth(
        &state,
        schema,
        target,
        request_method,
        false,
        &headers,
        &QueryParams(query_params),
        body.map(|b| b.0),
        auth.map(|Extension(a)| a),
    )
    .await
}

/// Handle RPC requests when the schema comes from headers/config.
async fn handle_rpc_no_schema(
    State(state): State<AppState>,
    method: axum::http::Method,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
    Query(query_params): Query<Vec<(String, String)>>,
    auth: Option<Extension<VerifiedAuth>>,
    body: Option<Json<serde_json::Value>>,
) -> Response {
    let function = params.get("function").cloned().unwrap_or_default();
    let request_method = http_method_to_request_method(&method);
    let schema = resolve_schema_from_headers(&headers, &request_method, &state.config);

    // RPC accepts GET (immutable functions, args from query params) and POST (args from body)
    dispatch_request_with_auth(
        &state,
        schema,
        function,
        request_method,
        true,
        &headers,
        &QueryParams(query_params),
        body.map(|b| b.0),
        auth.map(|Extension(a)| a),
    )
    .await
}

// ---------------------------------------------------------------------------
// Root handler
// ---------------------------------------------------------------------------

/// Root endpoint handler — returns available schemas or the OpenAPI spec.
async fn handle_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    auth: Option<Extension<VerifiedAuth>>,
) -> Response {
    // The OpenAPI spec and schema list describe every exposed table and
    // function: authenticate like the data API, so an anonymous caller can't
    // enumerate them on a deployment that requires auth.
    let _auth = match auth {
        Some(Extension(a)) => a,
        None => match verify_jwt_with_cache(&headers, &state.config, &state.jwt_verifier) {
            Ok(a) => a,
            Err(resp) => return resp,
        },
    };

    // When OpenAPI is disabled, hide both the OpenAPI spec and the root schema
    // listing so the root endpoint does not advertise exposed schema names.
    if state.config.openapi_mode == OpenApiMode::Disabled {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "code": "PGRST404",
                "message": "OpenAPI spec is disabled",
                "details": null,
                "hint": null,
            })),
        )
            .into_response();
    }

    // Check if the client accepts OpenAPI JSON
    let accept = headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    if accept.contains("application/openapi+json") {
        // Fail closed if FollowPrivileges was requested rather than silently
        // exposing every table/function regardless of role privileges.
        if state.config.openapi_mode == OpenApiMode::FollowPrivileges {
            return (
                StatusCode::NOT_IMPLEMENTED,
                Json(serde_json::json!({
                    "code": "PGV001",
                    "message": "openapi_mode=FollowPrivileges is not yet implemented",
                    "details": null,
                    "hint": "Use IgnorePrivileges or Disabled until per-role OpenAPI filtering is implemented.",
                })),
            )
                .into_response();
        }

        // Use cached OpenAPI spec, regenerating only when schema cache changes.
        let cache = state.cache.load_full();

        // Fast path: check if we already have a cached spec for this schema version.
        let cached_val = {
            let guard = state
                .openapi_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if std::ptr::eq(guard.0.as_ptr(), Arc::as_ptr(&cache)) {
                guard.1.clone()
            } else {
                None
            }
        };

        if let Some(val) = cached_val {
            return (StatusCode::OK, Json(val)).into_response();
        }

        // Slow path: generate and cache.
        let spec = openapi::generate_spec(&cache, &state.config);
        match serde_json::to_value(&spec) {
            Ok(val) => {
                let mut guard = state
                    .openapi_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *guard = (Arc::downgrade(&cache), Some(val.clone()));
                (StatusCode::OK, Json(val)).into_response()
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to serialize OpenAPI spec");
                let msg = if state.config.verbose_errors {
                    format!("Failed to serialize OpenAPI spec: {e}")
                } else {
                    "Failed to serialize OpenAPI spec".to_string()
                };
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({
                        "code": "PGV500",
                        "message": msg,
                    })),
                )
                    .into_response()
            }
        }
    } else {
        let resp = serde_json::json!({
            "schemas": state.config.schemas,
            "hint": "Append a table/view name to query it. Use Accept: application/openapi+json for the OpenAPI spec.",
        });
        (StatusCode::OK, Json(resp)).into_response()
    }
}

/// Cache info endpoint — returns cache stats, current settings and pool status.
///
/// `GET /pgvis/cache` → JSON with stats (hits, misses, hit_rate, entries, invalidations),
/// current settings (enabled, ttl_seconds, max_entries, cache_lists) and the
/// connection pool's occupancy (`pool`: max_size, size, available, waiting).
/// Mounted only when `config.diagnostics_enabled = true`; authenticated like
/// the data API.
async fn handle_cache_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    auth: Option<Extension<VerifiedAuth>>,
) -> Response {
    if auth.is_none() {
        if let Err(resp) = verify_jwt_with_cache(&headers, &state.config, &state.jwt_verifier) {
            return resp;
        }
    }
    let settings = serde_json::json!({
        "enabled": state.config.cache.enabled,
        "ttl_seconds": state.config.cache.ttl_seconds,
        "max_entries": state.config.cache.max_entries,
        "max_entry_bytes": state.config.cache.max_entry_bytes,
        "max_total_bytes": state.config.cache.max_total_bytes,
        "cache_lists": state.config.cache.cache_lists,
    });

    let stats = state.data_cache.as_ref().map(|dc| dc.stats());

    // Redact internal IP/port identifiers on auto-discovered readers unless
    // verbose_errors is explicitly enabled.
    let mut readers = state.backend.reader_pool_status();
    if !state.config.verbose_errors {
        for (idx, reader) in readers.iter_mut().enumerate() {
            if !reader.is_primary && reader.id.contains(':') {
                reader.id = format!("discovered-{idx}");
            }
        }
    }

    let body = serde_json::json!({
        "settings": settings,
        "stats": stats,
        "pool": state.backend.pool_status(),
        "readers": readers,
        "replica_discovery": state.backend.replica_discovery_status(),
    });

    (
        StatusCode::OK,
        [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        Json(body),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Core dispatch logic — the full pipeline
// ---------------------------------------------------------------------------

/// Core request dispatch — plan → render SQL → execute → format response.
///
/// This is the heart of the pgvis pipeline:
/// 1. Parse HTTP concerns into an [`ApiRequest`]
/// 2. Plan the request against the schema cache → [`ActionPlan`]
/// 3. Render the plan to parameterised SQL via [`query::render`]
/// 4. Execute via [`Backend::execute`] with transaction/role/claims
/// 5. Format the [`QueryResult`] into an HTTP response
#[allow(clippy::too_many_arguments)]
#[cfg_attr(not(test), allow(dead_code))]
async fn dispatch_request(
    state: &AppState,
    schema: String,
    target: String,
    method: RequestMethod,
    is_rpc: bool,
    headers: &HeaderMap,
    params: &QueryParams,
    body: Option<serde_json::Value>,
) -> Response {
    dispatch_request_with_auth(state, schema, target, method, is_rpc, headers, params, body, None)
        .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_request_with_auth(
    state: &AppState,
    schema: String,
    target: String,
    method: RequestMethod,
    is_rpc: bool,
    headers: &HeaderMap,
    params: &QueryParams,
    body: Option<serde_json::Value>,
    verified_auth: Option<VerifiedAuth>,
) -> Response {
    let verbose = state.config.verbose_errors;

    // Authorization first: reuse pre-verified auth from middleware or verify now.
    let auth = match verified_auth {
        Some(a) => a,
        None => match verify_jwt_with_cache(headers, &state.config, &state.jwt_verifier) {
            Ok(auth) => auth,
            Err(response) => return response,
        },
    };

    // Guard against browser simple-request CSRF on bodyless write/RPC calls:
    // reject CORS-safelisted non-JSON Content-Types (text/plain, form-urlencoded,
    // multipart/form-data) on mutating methods.
    if matches!(
        method,
        RequestMethod::Post | RequestMethod::Patch | RequestMethod::Put
    ) {
        if let Some(ct) = headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
        {
            let media = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
            if matches!(
                media.as_str(),
                "text/plain" | "application/x-www-form-urlencoded" | "multipart/form-data"
            ) {
                return (
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
                    Json(serde_json::json!({
                        "code": "PGRST102",
                        "message": "Unsupported Content-Type; use application/json",
                        "details": null,
                        "hint": null,
                    })),
                )
                    .into_response();
            }
        }
    }

    let cache = state.cache.load();

    // Parse all Prefer headers (RFC 7240 allows multiple Prefer header lines).
    // `handling=strict` rejects unknown Prefer tokens with 400 (PGRST122).
    let (mut preferences, unknown_prefs) = Preferences::parse_all(
        headers
            .get_all("prefer")
            .iter()
            .filter_map(|v| v.to_str().ok()),
    );

    // `Prefer: tx=` is ignored unless the server opts in; drop it so it isn't
    // applied (build_exec_context) nor echoed in Preference-Applied.
    if !state.config.tx_allow_override {
        preferences.tx = None;
    }

    if preferences.handling == Some(pgvis_core::preferences::PreferHandling::Strict)
        && !unknown_prefs.is_empty()
    {
        return response::format_error_with_verbosity(
            &Error::Parse {
                message: format!("Invalid preference: {}", unknown_prefs.join(", ")),
                detail: None,
                code: pgvis_core::error::ErrorCode::InvalidPreference,
            },
            verbose,
        );
    }

    // 1. Build the adapter-agnostic ApiRequest. Parse failures (malformed
    //    select/filter/order/logic/range) surface as 400 rather than being
    //    silently dropped (PostgREST fail-closed behaviour).
    let api_request = match build_api_request(
        schema,
        target,
        method.clone(),
        is_rpc,
        headers,
        params,
        body,
        &preferences,
    ) {
        Ok(req) => req,
        Err(err) => return response::format_error_with_verbosity(&err, verbose),
    };

    // 2. Plan the request against the schema cache
    let plan = match plan_request(&api_request, &cache, &state.dialect, &state.config) {
        Ok(plan) => plan,
        Err(err) => return response::format_error_with_verbosity(&err, verbose),
    };

    // For Inspect plans: not yet implemented — return 501 (was misreporting 200).
    if let ActionPlan::Inspect(_) = &plan {
        let resp = serde_json::json!({
            "code": "PGV001",
            "message": "inspect endpoint is not yet implemented",
        });
        return (StatusCode::NOT_IMPLEMENTED, Json(resp)).into_response();
    }

    // GET/HEAD must have no side effects: a link, a crawler or an <img> could
    // otherwise run a volatile function and commit its writes.
    if matches!(method, RequestMethod::Get | RequestMethod::Head) && plan_writes(&plan) {
        let resp = serde_json::json!({
            "code": "PGRST101",
            "message": "Cannot call a volatile function with GET or HEAD; use POST",
            "details": null,
            "hint": null,
        });
        return (StatusCode::METHOD_NOT_ALLOWED, Json(resp)).into_response();
    }

    // 3. Render the plan to SQL + parameters
    //    Postgres: uses CTE wrapper for single-row JSON response + GUC headers
    //    SQLite: uses raw SQL — Rust-side JSON assembly in execute module
    let (sql, params_vec) = if state.dialect.supports_set_local {
        // Postgres path: CTE-wrapped SQL that returns body + page_total in one row
        match query::render(&plan, &state.dialect) {
            Ok(rendered) => rendered,
            Err(err) => return response::format_error_with_verbosity(&err, verbose),
        }
    } else {
        // SQLite path: render without CTE wrapping — executor assembles JSON
        match query::render_inner(&plan, &state.dialect) {
            Ok(rendered) => rendered,
            Err(err) => return response::format_error_with_verbosity(&err, verbose),
        }
    };

    // Parameter values are request data (passwords, tokens, PII): log the count.
    tracing::debug!(sql = %sql, params = params_vec.len(), "executing query");

    // 4. Build ExecContext (JWT already verified above, before planning).
    let is_mutation = plan_writes(&plan);
    let mut exec_ctx = build_exec_context(&state.config, &auth, &preferences, is_mutation);
    exec_ctx.require_primary = !pgvis_core::plan::replica_read_eligible(&plan, &cache);
    if let ActionPlan::Call(ref call_plan) = plan {
        exec_ctx.isolation_level = call_plan.function_info.isolation_level;
    }
    // Table reads are forwarded as the database's JSON text: no parse and
    // re-serialize. (RPC/mutation bodies are reshaped below, so stay parsed.)
    exec_ctx.raw_body = matches!(plan, ActionPlan::Read(_));
    // Mutation guards, enforced by the backend before it commits.
    if let ActionPlan::Mutate(_) = &plan {
        if preferences.handling == Some(pgvis_core::preferences::PreferHandling::Strict) {
            exec_ctx.max_affected = preferences.max_affected;
        }
        exec_ctx.single_row = headers
            .get("accept")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.contains("application/vnd.pgrst.object"));
    }

    // 4b. Data cache: compute key and check for cache hit (reads only).
    //     When a `pre_request` hook is configured we bypass the read cache
    //     entirely, otherwise a cache hit would skip `backend.execute` and the
    //     hook would never run (it must observe every request).
    let cache_key = if state.config.pre_request.is_some() {
        None
    } else if let ActionPlan::Read(ref read_plan) = plan {
        state.data_cache.as_ref().and_then(|dc| {
            if !dc.sync_schema(cache.built_at) {
                return None;
            }
            dc.compute_key(
                read_plan,
                &sql,
                &params_vec,
                auth.role.as_deref(),
                auth.claims.as_ref(),
            )
        })
    } else {
        None
    };

    // Try cache hit — if found, skip backend execution entirely
    if let Some(ref key) = cache_key {
        if let Some(dc) = &state.data_cache {
            if let Some(cached) = dc.get(key) {
                tracing::debug!(cache_key = %key, "data cache hit");

                let cached_result = QueryResult {
                    body: serde_json::Value::Null,
                    total_count: cached.total_count,
                    page_total: cached.page_total,
                    response_status: None,
                    response_headers: None,
                    was_insert: None,
                    raw_body: Some(cached.body),
                };

                let cursor_column = if let ActionPlan::Read(ref read_plan) = plan {
                    read_plan.range.cursor_column.clone()
                } else {
                    None
                };

                let is_singular = headers
                    .get("accept")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.contains("application/vnd.pgrst.object"))
                    .unwrap_or(false);

                let request_offset = params.get("offset").and_then(|s| s.parse::<u64>().ok());

                return response::format_response_for_caller(
                    &cached_result,
                    &method,
                    &preferences,
                    is_singular,
                    request_offset,
                    cursor_column.as_deref(),
                    None,
                    auth.authenticated,
                );
            }
        }
    }

    // 5. Execute via backend
    let result = match state.backend.execute(&exec_ctx, &sql, &params_vec).await {
        Ok(result) => result,
        Err(err) => return response::format_error_with_verbosity(&err, verbose),
    };

    // 5b. A read can set response GUCs through a view or policy even without
    // a pre-request hook. Cached entries contain only body/counts: storing
    // such a result would drop its status or headers (including no-store and
    // cookies) on the next hit. Also skip caching reads that may have been
    // served by a lagging read replica so stale replica data is never pinned
    // in the shared in-memory cache.
    let may_have_hit_replica = !exec_ctx.require_primary
        && state
            .backend
            .reader_pool_status()
            .iter()
            .any(|r| !r.is_primary);
    if result.response_status.is_none()
        && result.response_headers.is_none()
        && !may_have_hit_replica
    {
        if let (Some(key), Some(dc)) = (&cache_key, &state.data_cache) {
            dc.store(
                key,
                result.json_bytes(),
                result.total_count,
                result.page_total,
            );
            tracing::debug!(cache_key = %key, "data cache store");
        }
    }

    // 5c. Data cache: invalidate on committed writes. Mutations target a known
    // table; volatile RPCs can modify anything, so they clear the whole cache.
    if exec_ctx.tx_end != Some(TxEnd::Rollback) {
        if let Some(dc) = &state.data_cache {
            match &plan {
                ActionPlan::Mutate(mutate_plan) => {
                    dc.invalidate_table(&mutate_plan.target);
                    tracing::debug!(table = %mutate_plan.target, "data cache invalidated for table");
                }
                ActionPlan::Call(call_plan)
                    if call_plan.function_info.volatility
                        == pgvis_core::cache::Volatility::Volatile =>
                {
                    dc.invalidate_all();
                    tracing::debug!(function = %call_plan.function, "data cache invalidated (volatile RPC)");
                }
                _ => {}
            }
        }
    }

    // 5d. Scalar RPC: PostgREST returns the bare scalar for a singular,
    // non-set, non-composite function. Our renderer produces `[{"result": v}]`,
    // so unwrap it to `v` in the response layer (core is untouched).
    let mut result = result;
    if let ActionPlan::Call(call_plan) = &plan {
        if call_plan.is_singular
            && !call_plan.function_info.returns_set
            && !call_plan.function_info.returns_table
        {
            result.body = unwrap_result_wrapper(std::mem::take(&mut result.body));
        }
    }

    // 6. Extract cursor column from the plan (for X-Next-Cursor header)
    let cursor_column = match &plan {
        ActionPlan::Read(read_plan) => read_plan.range.cursor_column.clone(),
        _ => None,
    };

    // 6b. Mutation info for status/Location selection (derived from the plan).
    let mutation = match &plan {
        ActionPlan::Mutate(mutate_plan) => {
            let was_insert = matches!(
                mutate_plan.mutation,
                pgvis_core::plan::types::MutationType::Insert { .. }
            );
            Some(response::MutationInfo {
                was_insert,
                primary_key_columns: mutate_plan.table_info.primary_key_columns.clone(),
                table_path: Some(build_table_path(
                    &state.config,
                    &mutate_plan.target.schema,
                    &mutate_plan.target.name,
                )),
            })
        }
        _ => None,
    };

    // 7. Format the QueryResult into an HTTP response
    let is_singular = headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.contains("application/vnd.pgrst.object"))
        .unwrap_or(false);

    let request_offset = params.get("offset").and_then(|s| s.parse::<u64>().ok());

    response::format_response_for_caller(
        &result,
        &method,
        &preferences,
        is_singular,
        request_offset,
        cursor_column.as_deref(),
        mutation.as_ref(),
        auth.authenticated,
    )
}

/// Unwrap a scalar RPC body of shape `[{"result": v}]` (or `{"result": v}`) to
/// the bare inner value. Leaves other shapes untouched. Used to match
/// PostgREST's bare-scalar response for singular scalar functions.
fn unwrap_result_wrapper(body: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    let is_result_wrapper = |v: &Value| {
        v.as_object()
            .map(|o| o.len() == 1 && o.contains_key("result"))
            .unwrap_or(false)
    };
    match body {
        Value::Array(arr) if arr.len() == 1 && is_result_wrapper(&arr[0]) => {
            let mut arr = arr;
            match arr.remove(0) {
                Value::Object(mut o) => o.remove("result").unwrap_or(Value::Null),
                other => other,
            }
        }
        Value::Object(mut o) if o.len() == 1 && o.contains_key("result") => {
            o.remove("result").unwrap_or(Value::Null)
        }
        other => other,
    }
}

/// Build the request path for a table (best-effort, for the `Location` header).
///
/// Mirrors the route shapes in [`build_router`] for the non-`schema_in_path`
/// modes. When `schema_in_path` is set the schema segment is included.
fn build_table_path(config: &Config, schema: &str, table: &str) -> String {
    let routing = &config.routing;
    let prefix = routing.normalized_prefix();
    let base = if prefix.is_empty() {
        String::new()
    } else {
        format!("/{prefix}")
    };
    if routing.schema_in_path {
        format!("{base}/{schema}/{table}")
    } else {
        format!("{base}/{table}")
    }
}

// ---------------------------------------------------------------------------
// build_api_request — parse HTTP concerns into the adapter-agnostic request
// ---------------------------------------------------------------------------

/// Build an [`ApiRequest`] from raw HTTP query parameters, headers, and body.
///
/// This is where the REST adapter converts HTTP-level concerns into the
/// adapter-agnostic `ApiRequest` that the plan layer consumes.
fn build_api_request(
    schema: String,
    target: String,
    method: RequestMethod,
    is_rpc: bool,
    _headers: &HeaderMap,
    params: &QueryParams,
    body: Option<serde_json::Value>,
    preferences: &Preferences,
) -> Result<ApiRequest, Error> {
    let _ = preferences; // Will be used for count strategy, etc.
    params.reject_repeated_reserved()?;

    // Parse select parameter — a malformed select is a 400 (PGRST100), NOT a
    // silent fall back to `SELECT *` (which would over-expose columns).
    let select = match params.get("select") {
        Some(s) => {
            let parsed =
                query_params::parse_select(s).map_err(|e| Error::invalid_select(e.to_string()))?;
            if parsed.is_empty() {
                vec![SelectItem::Star]
            } else {
                parsed
            }
        }
        None => vec![SelectItem::Star],
    };

    // GET-based RPC: query parameters are the function's named arguments, not
    // row filters. Turn them into a `RequestBody::Single` object so the planner
    // resolves them as call params. Filters/order/range don't apply to a call.
    let is_get_rpc = is_rpc && matches!(method, RequestMethod::Get | RequestMethod::Head);
    if is_get_rpc {
        let args = rpc_args_from_params(params);
        return Ok(ApiRequest {
            schema,
            target,
            method,
            is_rpc,
            select,
            filters: Vec::new(),
            order: Vec::new(),
            range: None,
            preferences: preferences.clone(),
            body: Some(RequestBody::Single(args)),
            on_conflict: None,
            columns: None,
            logic_filters: Vec::new(),
            cursor: None,
        });
    }

    // Parse filters from query params (columns not named select/order/limit/offset)
    let filters = parse_filters_from_params(params)?;

    // Parse order — extract only direct OrderTerms (skip relation terms for now).
    // A malformed order is a 400.
    let order = match params.get("order") {
        Some(s) => {
            let items = query_params::parse_order(s).map_err(|e| Error::Parse {
                message: e.to_string(),
                detail: None,
                code: pgvis_core::error::ErrorCode::InvalidOrder,
            })?;
            items
                .into_iter()
                .filter_map(|item| match item {
                    OrderItem::Term(t) => Some(t),
                    OrderItem::Relation(_) => None,
                })
                .collect()
        }
        None => Vec::new(),
    };

    // Parse range (limit/offset) — non-numeric values are a 416 InvalidRange.
    let range = parse_range_from_params(params)?;

    // Parse body into RequestBody
    let request_body = body.map(|v| {
        if v.is_array() {
            RequestBody::Bulk(v.as_array().cloned().unwrap_or_default())
        } else {
            RequestBody::Single(v)
        }
    });

    // On-conflict
    let on_conflict = params.get("on_conflict").cloned();

    // Columns
    let columns = params
        .get("columns")
        .map(|s| s.split(',').map(|c| c.trim().to_string()).collect());

    // Parse logic filters (and=, or=, not.and=, not.or=) — malformed logic → 400.
    let logic_filters = parse_logic_filters_from_params(params)?;

    // Parse cursor pagination (cursor_column, cursor_value)
    let cursor = parse_cursor_from_params(params);

    Ok(ApiRequest {
        schema,
        target,
        method,
        is_rpc,
        select,
        filters,
        order,
        range,
        preferences: preferences.clone(),
        body: request_body,
        on_conflict,
        columns,
        logic_filters,
        cursor,
    })
}

/// The result of HTTP JWT verification — either authenticated claims or anonymous.
#[derive(Debug, Clone)]
pub struct VerifiedAuth {
    /// The role to `SET LOCAL ROLE` to (from JWT claim or `anon_role`).
    pub role: Option<String>,
    /// The full JWT claims as a JSON value (for GUC propagation).
    pub claims: Option<serde_json::Value>,
    /// True when the caller presented a verified Bearer JWT.
    pub authenticated: bool,
}

/// Public entry point to verify HTTP JWT authentication against [`Config`].
pub fn verify_http_jwt(headers: &HeaderMap, config: &Config) -> Result<VerifiedAuth, Response> {
    let verifier = JwtVerifier::from_config(config);
    verify_jwt_with_cache(headers, config, &verifier)
}

/// Internal crate helper (keeps existing call sites compact).
pub(crate) fn verify_jwt(headers: &HeaderMap, config: &Config) -> Result<VerifiedAuth, Response> {
    verify_http_jwt(headers, config)
}

/// Verify the JWT from the Authorization header using a pre-parsed verifier.
pub(crate) fn verify_jwt_with_cache(
    headers: &HeaderMap,
    config: &Config,
    cached_verifier: &Option<Result<JwtVerifier, String>>,
) -> Result<VerifiedAuth, Response> {
    // If no JWT secret is configured, all requests are anonymous.
    let verifier_res = match cached_verifier {
        Some(res) => res,
        None => {
            if let Some(ref anon) = config.anon_role {
                if let Err(e) = validate_role_name(anon) {
                    tracing::error!(error = %e, "configured anon_role is invalid");
                    return Err(jwt_config_error(config.verbose_errors, &e.to_string()));
                }
            }
            return Ok(VerifiedAuth {
                role: config.anon_role.clone(),
                claims: None,
                authenticated: false,
            });
        }
    };

    // Inspect the Authorization header strictly: if present, it MUST be a valid
    // `Bearer <non-empty-token>` (case-insensitive scheme per RFC 6750/9110).
    // Never silently downgrade a malformed Authorization header to `anon_role`.
    let token = match headers.get(http::header::AUTHORIZATION) {
        None => {
            if let Some(ref anon) = config.anon_role {
                if let Err(e) = validate_role_name(anon) {
                    tracing::error!(error = %e, "configured anon_role is invalid");
                    return Err(jwt_config_error(config.verbose_errors, &e.to_string()));
                }
                if !config.allowed_roles.is_empty()
                    && !config.allowed_roles.iter().any(|r| r == anon)
                {
                    return Err(role_forbidden_error());
                }
                return Ok(VerifiedAuth {
                    role: Some(anon.clone()),
                    claims: None,
                    authenticated: false,
                });
            }
            return Err((
                StatusCode::UNAUTHORIZED,
                [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
                Json(serde_json::json!({
                    "code": "PGRST300",
                    "message": "JWT token required but not provided",
                    "details": null,
                    "hint": "Provide an Authorization: Bearer <token> header",
                })),
            )
                .into_response());
        }
        Some(raw) => {
            let Ok(auth_str) = raw.to_str() else {
                return Err(malformed_auth_header_error());
            };
            let Some((scheme, rest)) = auth_str.split_once(' ') else {
                return Err(malformed_auth_header_error());
            };
            let tok = rest.trim();
            if !scheme.eq_ignore_ascii_case("bearer") || tok.is_empty() {
                return Err(malformed_auth_header_error());
            }
            tok
        }
    };

    let verifier = match verifier_res {
        Ok(v) => v,
        Err(reason) => {
            tracing::error!(error = %reason, "JWT verification is misconfigured");
            return Err(jwt_config_error(config.verbose_errors, reason));
        }
    };

    match jsonwebtoken::decode::<serde_json::Value>(
        token,
        &verifier.decoding_key,
        &verifier.validation,
    ) {
        Ok(token_data) => {
            let claims = token_data.claims;
            // Extract role from claims using the configured key
            let role = claims
                .get(&config.role_claim_key)
                .and_then(|v| v.as_str())
                .map(String::from)
                .or_else(|| config.anon_role.clone());
            // No role to switch to would run the request as the DSN's own role
            // (often the table owner). Many IdPs omit a role claim by default.
            let Some(role) = role else {
                return Err((
                    StatusCode::UNAUTHORIZED,
                    [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
                    Json(serde_json::json!({
                        "code": "PGRST301",
                        "message": "JWT has no role claim and no anon_role is configured",
                        "details": null,
                        "hint": null,
                    })),
                )
                    .into_response());
            };

            // Reject invalid or reserved roles such as `NONE` (which would reset
            // the session back to the DSN connection's authenticator/owner role).
            if let Err(e) = validate_role_name(&role) {
                tracing::warn!(error = %e, "rejected invalid JWT role claim");
                return Err((
                    StatusCode::UNAUTHORIZED,
                    [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
                    Json(serde_json::json!({
                        "code": "PGRST301",
                        "message": "JWT role claim is invalid",
                        "details": null,
                        "hint": null,
                    })),
                )
                    .into_response());
            }

            // Enforce explicit role allowlist if configured.
            if !config.allowed_roles.is_empty()
                && !config.allowed_roles.iter().any(|allowed| allowed == &role)
            {
                return Err(role_forbidden_error());
            }

            Ok(VerifiedAuth {
                role: Some(role),
                claims: Some(claims),
                authenticated: true,
            })
        }
        Err(err) => {
            use jsonwebtoken::errors::ErrorKind;
            tracing::debug!(error = %err, "JWT token verification failed");
            let (code, message) = match err.kind() {
                ErrorKind::ExpiredSignature => ("PGRST302", "JWT token has expired"),
                _ => ("PGRST301", "JWT token verification failed"),
            };
            let details = if config.verbose_errors {
                Some(err.to_string())
            } else {
                None
            };
            Err((
                StatusCode::UNAUTHORIZED,
                [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
                Json(serde_json::json!({
                    "code": code,
                    "message": message,
                    "details": details,
                    "hint": null,
                })),
            )
                .into_response())
        }
    }
}

fn jwt_config_error(verbose: bool, reason: &str) -> Response {
    let details = if verbose { Some(reason) } else { None };
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        Json(serde_json::json!({
            "code": "PGRST301",
            "message": "JWT verification is misconfigured",
            "details": details,
            "hint": null,
        })),
    )
        .into_response()
}

fn malformed_auth_header_error() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        Json(serde_json::json!({
            "code": "PGRST301",
            "message": "Invalid Authorization header",
            "details": null,
            "hint": "Provide an Authorization: Bearer <token> header",
        })),
    )
        .into_response()
}

fn role_forbidden_error() -> Response {
    (
        StatusCode::FORBIDDEN,
        [(http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        Json(serde_json::json!({
            "code": "PGRST303",
            "message": "Role is not permitted",
            "details": null,
            "hint": null,
        })),
    )
        .into_response()
}

/// Build the configured Postgres `search_path` (`schemas` + `extra_search_path`).
pub(crate) fn build_search_path(config: &Config) -> Vec<String> {
    let mut path = Vec::with_capacity(config.schemas.len() + config.extra_search_path.len());
    for s in config
        .schemas
        .iter()
        .chain(config.extra_search_path.iter())
    {
        if !s.is_empty() && !path.contains(s) {
            path.push(s.clone());
        }
    }
    path
}

/// Build an [`ExecContext`] from configuration, auth result, and request preferences.
pub(crate) fn build_exec_context(
    config: &Config,
    auth: &VerifiedAuth,
    preferences: &Preferences,
    is_mutation: bool,
) -> ExecContext {
    // Enforce `tx_rollback_all` (server-wide rollback default) and opt-in
    // `Prefer: tx=commit/rollback` when `tx_allow_override` is enabled.
    let tx_end = if config.tx_allow_override {
        match preferences.tx {
            Some(PreferTx::Commit) => Some(TxEnd::Commit),
            Some(PreferTx::Rollback) => Some(TxEnd::Rollback),
            None if config.tx_rollback_all => Some(TxEnd::Rollback),
            None => None,
        }
    } else if config.tx_rollback_all {
        Some(TxEnd::Rollback)
    } else {
        None
    };

    ExecContext {
        role: auth.role.clone(),
        claims: auth.claims.clone(),
        pre_request: config.pre_request.clone(),
        statement_timeout: config.statement_timeout_ms,
        tx_end,
        is_mutation,
        require_primary: false,
        raw_body: false,
        max_affected: None,
        single_row: false,
        isolation_level: None,
        search_path: build_search_path(config),
        timezone: preferences.timezone.clone(),
    }
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

/// Query-string keys that configure the request rather than filter a column.
const RESERVED: &[&str] = &[
    "select",
    "order",
    "limit",
    "offset",
    "on_conflict",
    "columns",
    "cursor_column",
    "cursor_value",
];

/// Query-string pairs in request order.
///
/// Not a map: a repeated key keeps every value, so `id=gte.5&id=lte.10` is two
/// filters. A map kept only the last one, which silently widened a PATCH or
/// DELETE to rows the caller had excluded.
pub(crate) struct QueryParams(pub(crate) Vec<(String, String)>);

impl QueryParams {
    /// The value of a reserved key (see [`Self::reject_repeated_reserved`]).
    fn get(&self, key: &str) -> Option<&String> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.0.iter().map(|(k, v)| (k, v))
    }

    /// A reserved key given twice is ambiguous (which `limit` applies?): 400.
    fn reject_repeated_reserved(&self) -> Result<(), Error> {
        for key in RESERVED {
            if self.0.iter().filter(|(k, _)| k == key).count() > 1 {
                return Err(Error::invalid_filter(format!(
                    "query parameter `{key}` given more than once"
                )));
            }
        }
        Ok(())
    }
}

impl From<&HashMap<String, String>> for QueryParams {
    fn from(map: &HashMap<String, String>) -> Self {
        Self(map.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
    }
}

/// Parse filter expressions from query parameters.
///
/// Any parameter whose key is not in [`RESERVED`] is treated as a column filter;
/// a key repeated with different operators yields one filter per value.
///
/// Filters are sorted by column name for deterministic SQL output,
/// which improves Postgres prepared-statement cache hit rates and
/// makes debugging/logging reproducible.
fn parse_filters_from_params(
    params: &QueryParams,
) -> Result<Vec<pgvis_core::query_params::Filter>, Error> {
    let mut filters = Vec::new();

    for (key, value) in params.iter() {
        if RESERVED.contains(&key.as_str()) {
            continue;
        }
        // Skip logic filter keys — they're handled by parse_logic_filters_from_params
        if is_logic_filter_key(key) {
            continue;
        }
        // Parse as a filter: column=operator.value. A malformed filter is a 400
        // (PGRST100), not silently dropped — dropping would broaden the result set.
        let filter = query_params::parse_filter(key, value)
            .map_err(|e| Error::invalid_filter(e.to_string()))?;
        filters.push(filter);
    }

    // Sort by column name for deterministic SQL output
    filters.sort_by(|a, b| a.field.cmp(&b.field));

    Ok(filters)
}

/// Build the argument object for a GET-based RPC call from query parameters.
///
/// Every non-reserved query parameter becomes a named argument. Values are
/// passed as JSON strings (the function's parameter types drive coercion in the
/// database). [`RESERVED`] keys (`select`, `limit`, …) are not arguments: the
/// planner rejects unknown argument names, so passing them through would 404.
fn rpc_args_from_params(params: &QueryParams) -> serde_json::Value {
    use serde_json::Value;
    let mut obj = serde_json::Map::new();
    for (key, value) in params.iter() {
        if RESERVED.contains(&key.as_str()) {
            continue;
        }
        // Pass the text through untouched: parameters bind as text and the
        // function's declared types cast them. Guessing a JSON type here
        // corrupted values (`02134` → `2134`, `+15551234` → `15551234`).
        obj.insert(key.clone(), Value::String(value.clone()));
    }
    Value::Object(obj)
}

/// Check if a query parameter key is a logic filter operator.
///
/// Logic filter keys are: `and`, `or`, `not.and`, `not.or`.
fn is_logic_filter_key(key: &str) -> bool {
    matches!(key, "and" | "or" | "not.and" | "not.or")
}

/// Parse logic filter expressions (`and=`, `or=`, `not.and=`, `not.or=`) from query parameters.
///
/// Returns parsed `LogicTree` nodes that express boolean combinations of leaf filters.
fn parse_logic_filters_from_params(params: &QueryParams) -> Result<Vec<LogicTree>, Error> {
    let mut trees = Vec::new();

    for (key, value) in params.iter() {
        if !is_logic_filter_key(key) {
            continue;
        }
        // A malformed logic filter is a 400 (PGRST100), not silently dropped.
        let node = query_params::parse_logic_tree(key, value)
            .map_err(|e| Error::invalid_filter(e.to_string()))?;
        // Wrap the top-level LogicNode in a LogicTree
        match node {
            pgvis_core::query_params::LogicNode::Tree(tree) => trees.push(tree),
            pgvis_core::query_params::LogicNode::Not(inner) => {
                // not.and/not.or: wrap in a single-item And with negation
                // The plan layer handles Not nodes within the tree
                trees.push(LogicTree::And(vec![
                    pgvis_core::query_params::LogicNode::Not(inner),
                ]));
            }
            pgvis_core::query_params::LogicNode::Filter(f) => {
                trees.push(LogicTree::And(vec![
                    pgvis_core::query_params::LogicNode::Filter(f),
                ]));
            }
        }
    }

    Ok(trees)
}

/// Parse limit/offset from query parameters into a `RangeSpec`.
///
/// Non-numeric `limit`/`offset` values are a 416 InvalidRange (PGRST103), not
/// silently ignored — silently ignoring an invalid `limit` would return the
/// full unpaginated set.
fn parse_range_from_params(
    params: &QueryParams,
) -> Result<Option<pgvis_core::query_params::RangeSpec>, Error> {
    fn parse_u64(params: &QueryParams, key: &str) -> Result<Option<u64>, Error> {
        match params.get(key) {
            Some(s) => s.parse::<u64>().map(Some).map_err(|_| Error::Parse {
                message: format!("Invalid {key}: {s}"),
                detail: None,
                code: pgvis_core::error::ErrorCode::InvalidRange,
            }),
            None => Ok(None),
        }
    }

    let limit = parse_u64(params, "limit")?;
    let offset = parse_u64(params, "offset")?;

    if limit.is_some() || offset.is_some() {
        Ok(Some(pgvis_core::query_params::RangeSpec { limit, offset }))
    } else {
        Ok(None)
    }
}

/// Parse cursor pagination parameters (`cursor_column`, `cursor_value`).
///
/// Returns `Some(CursorSpec)` if either parameter is present, activating cursor mode.
/// When `cursor_column` is omitted, the planner defaults to the table's primary key.
fn parse_cursor_from_params(params: &QueryParams) -> Option<CursorSpec> {
    let column = params.get("cursor_column").cloned();
    let value = params.get("cursor_value").cloned();

    // Activate cursor pagination if either param is present
    if column.is_some() || value.is_some() {
        Some(CursorSpec { column, value })
    } else {
        None
    }
}

/// Resolve the schema name from headers (when `schema_in_path = false`).
///
/// Follows PostgREST semantics: read methods (`GET`/`HEAD`) check `Accept-Profile`
/// first, while write methods (`POST`/`PUT`/`PATCH`/`DELETE`) check
/// `Content-Profile` first; falls back to `config.routing.default_schema`.
fn resolve_schema_from_headers(
    headers: &HeaderMap,
    method: &RequestMethod,
    config: &Config,
) -> String {
    let is_write = matches!(
        method,
        RequestMethod::Post | RequestMethod::Put | RequestMethod::Patch | RequestMethod::Delete
    );
    let primary = if is_write {
        headers.get("content-profile").or_else(|| headers.get("accept-profile"))
    } else {
        headers.get("accept-profile").or_else(|| headers.get("content-profile"))
    };
    primary
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| config.routing.default_schema.clone())
}

/// Whether executing `plan` can write: a mutation, or a call to a volatile
/// function. Writes must reach the primary (never a read replica), and are
/// refused on GET/HEAD.
fn plan_writes(plan: &ActionPlan) -> bool {
    match plan {
        ActionPlan::Mutate(_) => true,
        ActionPlan::Call(call) => matches!(
            call.function_info.volatility,
            pgvis_core::cache::Volatility::Volatile
        ),
        _ => false,
    }
}

/// Convert an axum HTTP method to our [`RequestMethod`].
fn http_method_to_request_method(method: &axum::http::Method) -> RequestMethod {
    match *method {
        axum::http::Method::GET => RequestMethod::Get,
        axum::http::Method::HEAD => RequestMethod::Head,
        axum::http::Method::POST => RequestMethod::Post,
        axum::http::Method::PATCH => RequestMethod::Patch,
        axum::http::Method::PUT => RequestMethod::Put,
        axum::http::Method::DELETE => RequestMethod::Delete,
        _ => RequestMethod::Get,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};

    struct ResponseBackend {
        result: QueryResult,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl Backend for ResponseBackend {
        fn introspect(
            &self,
            _: &pgvis_core::backend::IntrospectConfig,
        ) -> futures::future::BoxFuture<'_, Result<SchemaCache, Error>> {
            Box::pin(async { Ok(SchemaCache::default()) })
        }

        fn execute(
            &self,
            _: &ExecContext,
            _: &str,
            _: &[serde_json::Value],
        ) -> futures::future::BoxFuture<'_, Result<QueryResult, Error>> {
            Box::pin(async {
                self.calls
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(self.result.clone())
            })
        }

        fn dialect(&self) -> &'static Dialect {
            &pgvis_core::POSTGRES
        }
    }

    // Exercise the actual dispatch/cache/response pipeline, including a normal
    // cache hit as a control. A database may set these overrides while reading
    // a view or evaluating a policy, even without a pre-request hook.
    #[tokio::test]
    async fn cached_reads_do_not_drop_database_response_overrides() {
        use pgvis_core::cache::{QualifiedIdentifier, Table};
        use std::sync::atomic::{AtomicUsize, Ordering};

        for (status, headers) in [
            (None, None),
            (Some(202), None),
            (
                None,
                Some(vec![("cache-control".to_string(), "no-store".to_string())]),
            ),
            (
                Some(403),
                Some(vec![("x-policy".to_string(), "denied".to_string())]),
            ),
        ] {
            let backend = Arc::new(ResponseBackend {
                result: QueryResult {
                    body: serde_json::json!([]),
                    total_count: None,
                    page_total: Some(0),
                    response_status: status,
                    response_headers: headers.clone(),
                    was_insert: None,
                    raw_body: None,
                },
                calls: AtomicUsize::new(0),
            });
            let mut schema = SchemaCache::default();
            let ident = QualifiedIdentifier::new("public", "items");
            schema.tables.insert(
                ident.clone(),
                Table {
                    ident,
                    description: None,
                    is_view: false,
                    replica_readable: false,
                    insertable: true,
                    updatable: true,
                    deletable: true,
                    pk_cols: vec![],
                    unique_constraints: vec![],
                    columns: Default::default(),
                },
            );
            let mut config = Config::default();
            config.cache.enabled = true;
            config.cache.cache_lists = true;
            config.cache.ttl_seconds = 60;
            let state = AppState::new(
                Arc::new(ArcSwap::new(Arc::new(schema))),
                Arc::new(config),
                Arc::new(pgvis_core::POSTGRES.clone()),
                backend.clone(),
            );
            for _ in 0..2 {
                let response = dispatch_request(
                    &state,
                    "public".into(),
                    "items".into(),
                    RequestMethod::Get,
                    false,
                    &HeaderMap::new(),
                    &QueryParams::from(&HashMap::new()),
                    None,
                )
                .await;
                assert_eq!(response.status().as_u16(), status.unwrap_or(200));
                for (name, value) in headers.iter().flatten() {
                    assert_eq!(response.headers().get(name).unwrap(), value);
                }
            }
            let customized = status.is_some() || headers.is_some();
            assert_eq!(
                backend.calls.load(Ordering::Relaxed),
                if customized { 2 } else { 1 }
            );
            assert_eq!(
                state.data_cache.as_ref().unwrap().stats().hits,
                if customized { 0 } else { 1 }
            );
        }
    }

    const SECRET: &str = "a-test-secret-that-is-long-enough";

    fn config(anon_role: Option<&str>, jwt_aud: Option<&str>) -> Config {
        Config {
            jwt_secret: Some(SECRET.into()),
            anon_role: anon_role.map(String::from),
            jwt_aud: jwt_aud.map(String::from),
            ..Default::default()
        }
    }

    fn bearer(claims: serde_json::Value) -> HeaderMap {
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(SECRET.as_bytes()),
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        headers
    }

    fn exp() -> i64 {
        (std::time::SystemTime::now() + std::time::Duration::from_secs(600))
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    }

    #[test]
    fn a_token_without_a_role_claim_is_refused_rather_than_run_as_the_dsn_role() {
        let headers = bearer(serde_json::json!({ "sub": "u1", "exp": exp() }));
        let err = verify_jwt(&headers, &config(None, None))
            .err()
            .expect("401");
        assert_eq!(err.status(), StatusCode::UNAUTHORIZED);

        // With anon_role configured the request falls back to it, as before.
        let auth = verify_jwt(&headers, &config(Some("web_anon"), None)).unwrap();
        assert_eq!(auth.role.as_deref(), Some("web_anon"));
    }

    #[test]
    fn a_role_claim_is_used() {
        let headers = bearer(serde_json::json!({ "role": "app_user", "exp": exp() }));
        let auth = verify_jwt(&headers, &config(None, None)).unwrap();
        assert_eq!(auth.role.as_deref(), Some("app_user"));
    }

    #[test]
    fn jwt_aud_rejects_tokens_for_another_audience() {
        let other = bearer(serde_json::json!({ "role": "r", "aud": "other-app", "exp": exp() }));
        let mine = bearer(serde_json::json!({ "role": "r", "aud": "pgvis", "exp": exp() }));
        let cfg = config(None, Some("pgvis"));
        assert!(verify_jwt(&other, &cfg).is_err());
        assert!(verify_jwt(&mine, &cfg).is_ok());
        // Unset jwt_aud keeps ignoring `aud`.
        assert!(verify_jwt(&other, &config(None, None)).is_ok());
    }

    #[test]
    fn a_token_not_yet_valid_is_rejected() {
        let headers = bearer(serde_json::json!({ "role": "r", "nbf": exp(), "exp": exp() + 60 }));
        assert!(verify_jwt(&headers, &config(None, None)).is_err());
    }

    #[test]
    fn string_typed_exp_and_nbf_cannot_bypass_validation() {
        // CVE-2026-25537 (jsonwebtoken < 10.3): a string `exp` was never
        // treated as expired, and a string `nbf` was ignored.
        let expired = bearer(serde_json::json!({ "role": "r", "exp": "1" }));
        assert!(verify_jwt(&expired, &config(None, None)).is_err());
        let not_yet =
            bearer(serde_json::json!({ "role": "r", "nbf": exp().to_string(), "exp": exp() }));
        assert!(verify_jwt(&not_yet, &config(None, None)).is_err());
    }

    #[test]
    fn without_a_secret_embedders_keep_the_dsn_role() {
        // In-process embedders (no jwt_secret) do their own auth; unchanged.
        let auth = verify_jwt(&HeaderMap::new(), &Config::default()).unwrap();
        assert_eq!(auth.role, None);
    }

    #[tokio::test]
    async fn call_read_rejects_malformed_select_and_order_and_decodes_raw_body() {
        use pgvis_core::cache::{Column, QualifiedIdentifier, Table};
        let backend = Arc::new(ResponseBackend {
            result: QueryResult {
                body: serde_json::Value::Null,
                total_count: None,
                page_total: Some(1),
                response_status: None,
                response_headers: None,
                was_insert: None,
                raw_body: Some(bytes::Bytes::from_static(br#"[{"id":7}]"#)),
            },
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut schema = SchemaCache::default();
        let ident = QualifiedIdentifier::new("public", "items");
        let mut columns = indexmap::IndexMap::new();
        columns.insert(
            "id".into(),
            Column {
                name: "id".into(),
                description: None,
                nullable: false,
                is_generated: false,
                updatable: true,
                typ: "integer".into(),
                nominal_type: None,
                max_len: None,
                default: None,
                enum_values: vec![],
                is_pk: true,
                is_fk: false,
                ordinal: 1,
            },
        );
        schema.tables.insert(
            ident.clone(),
            Table {
                ident,
                description: None,
                is_view: false,
                replica_readable: true,
                insertable: true,
                updatable: true,
                deletable: true,
                pk_cols: vec!["id".into()],
                unique_constraints: vec![],
                columns,
            },
        );
        let state = AppState::new(
            Arc::new(ArcSwap::new(Arc::new(schema))),
            Arc::new(Config::default()),
            Arc::new(pgvis_core::POSTGRES.clone()),
            backend,
        );

        let bad_select = HashMap::from([("select".into(), "id(".into())]);
        assert!(
            state
                .call_read("public", "items", &bad_select, &CallerIdentity::anonymous())
                .await
                .is_err()
        );
        let bad_order = HashMap::from([("order".into(), "id.sideways".into())]);
        assert!(
            state
                .call_read("public", "items", &bad_order, &CallerIdentity::anonymous())
                .await
                .is_err()
        );

        #[derive(serde::Deserialize, Debug, PartialEq)]
        struct Item {
            id: i32,
        }
        let rows: Vec<Item> = state
            .call_read_rows("public", "items", &HashMap::new(), &CallerIdentity::anonymous())
            .await
            .unwrap();
        assert_eq!(rows, vec![Item { id: 7 }]);
    }

    #[test]
    fn build_table_path_uses_target_schema() {
        let mut cfg = Config::default();
        cfg.routing.schema_in_path = true;
        cfg.routing.prefix = "api".into();
        cfg.routing.default_schema = "public".into();
        assert_eq!(build_table_path(&cfg, "audit", "events"), "/api/audit/events");
    }

    #[test]
    fn jwt_rejects_role_none_and_disallowed_roles() {
        for bad_role in ["none", "NONE", "None", "", "bad role"] {
            let headers = bearer(serde_json::json!({ "role": bad_role, "exp": exp() }));
            let err = verify_jwt(&headers, &config(None, None))
                .err()
                .expect("invalid role must be rejected");
            assert_eq!(err.status(), StatusCode::UNAUTHORIZED, "role={bad_role:?}");
        }

        let mut cfg = config(None, None);
        cfg.allowed_roles = vec!["app_user".into()];
        let denied = bearer(serde_json::json!({ "role": "postgres", "exp": exp() }));
        assert_eq!(
            verify_jwt(&denied, &cfg).err().unwrap().status(),
            StatusCode::FORBIDDEN
        );
        let ok = bearer(serde_json::json!({ "role": "app_user", "exp": exp() }));
        assert!(verify_jwt(&ok, &cfg).is_ok());
    }

    #[test]
    fn jwt_requires_exp_by_default_and_aud_when_configured() {
        // Missing exp is rejected when jwt_require_exp = true (default).
        let no_exp = bearer(serde_json::json!({ "role": "app_user" }));
        assert_eq!(
            verify_jwt(&no_exp, &config(None, None)).err().unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        // Missing aud is rejected when jwt_aud is configured.
        let no_aud = bearer(serde_json::json!({ "role": "app_user", "exp": exp() }));
        assert_eq!(
            verify_jwt(&no_aud, &config(None, Some("pgvis")))
                .err()
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        // Missing iss is rejected when jwt_iss is configured.
        let mut iss_cfg = config(None, None);
        iss_cfg.jwt_iss = Some("https://auth.example.com".into());
        assert_eq!(
            verify_jwt(&no_aud, &iss_cfg).err().unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }

    #[test]
    fn jwt_rejects_short_hmac_secret_and_malformed_auth_header() {
        let mut short_cfg = config(Some("web_anon"), None);
        short_cfg.jwt_secret = Some("too-short".into());
        let headers = bearer(serde_json::json!({ "role": "app_user", "exp": exp() }));
        assert_eq!(
            verify_jwt(&headers, &short_cfg).err().unwrap().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );

        // Malformed Authorization header must NOT silently fall back to anon_role.
        let mut bad_headers = HeaderMap::new();
        bad_headers.insert("authorization", "Basic dXNlcjpwYXNz".parse().unwrap());
        assert_eq!(
            verify_jwt(&bad_headers, &config(Some("web_anon"), None))
                .err()
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        // Case-insensitive Bearer scheme works (e.g. BEARER).
        let token = encode(
            &Header::default(),
            &serde_json::json!({ "role": "app_user", "exp": exp() }),
            &EncodingKey::from_secret(SECRET.as_bytes()),
        )
        .unwrap();
        let mut upper = HeaderMap::new();
        upper.insert("authorization", format!("BEARER {token}").parse().unwrap());
        assert_eq!(
            verify_jwt(&upper, &config(None, None))
                .unwrap()
                .role
                .as_deref(),
            Some("app_user")
        );
    }

    #[test]
    fn tx_rollback_all_sets_tx_end_rollback() {
        let mut cfg = Config::default();
        cfg.tx_rollback_all = true;
        let auth = VerifiedAuth {
            role: None,
            claims: None,
            authenticated: false,
        };
        let ctx = build_exec_context(&cfg, &auth, &Preferences::default(), true);
        assert_eq!(ctx.tx_end, Some(TxEnd::Rollback));
    }
}
