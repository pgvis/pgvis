//! # Response formatting — convert [`QueryResult`] into HTTP responses.
//!
//! Maps the unified `QueryResult` (body, page_total, total_count, response_status,
//! response_headers) into axum HTTP responses with correct status codes, headers,
//! and content negotiation.
//!
//! ## PostgREST Compatibility
//!
//! - `Content-Range` header for paginated responses
//! - `Preference-Applied` header echoing honoured preferences
//! - `Location` header for 201 Created (inserts)
//! - Custom headers from `response.headers` GUC

use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use pgvis_core::backend::QueryResult;
use pgvis_core::plan::types::RequestMethod;
use pgvis_core::preferences::{PreferReturn, Preferences};
use serde_json::Value;

/// Characters percent-encoded in `Location` header query components (RFC 3986
/// unreserved characters `ALPHA / DIGIT / "-" / "." / "_" / "~"` pass through).
const QUERY_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'&')
    .add(b'\'')
    .add(b'+')
    .add(b'/')
    .add(b':')
    .add(b';')
    .add(b'<')
    .add(b'=')
    .add(b'>')
    .add(b'?')
    .add(b'@')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

/// Headers that SQL functions MUST NOT inject via the `response.headers` GUC
/// because they control HTTP framing, connection hop-by-hop state, or routing
/// and can enable HTTP response smuggling behind reverse proxies.
const FORBIDDEN_GUC_HEADERS: &[&str] = &[
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "upgrade",
    "proxy-connection",
    "te",
    "trailer",
    "host",
];

/// Mutation-specific context for response formatting.
///
/// Threaded from the plan (not from the dead `QueryResult.was_insert` field) so
/// the formatter can pick 201 vs 200/204 and emit a `Location` header.
#[derive(Debug, Clone, Default)]
pub struct MutationInfo {
    /// True when this response is for an `INSERT` (POST on a table).
    pub was_insert: bool,
    /// Primary-key column names of the target table (for the `Location` header).
    pub primary_key_columns: Vec<String>,
    /// The request path of the target table (for building the `Location` header).
    pub table_path: Option<String>,
}

/// Format a [`QueryResult`] into an HTTP response.
///
/// This handles:
/// - Status code selection (200/201/204/206 depending on context)
/// - Content-Range header for pagination
/// - GUC-override status and headers
/// - Prefer: return=minimal → 204 with empty body
/// - HEAD requests → headers only
pub fn format_response(
    result: &QueryResult,
    method: &RequestMethod,
    preferences: &Preferences,
    is_singular: bool,
    request_offset: Option<u64>,
    cursor_column: Option<&str>,
    mutation: Option<&MutationInfo>,
) -> Response {
    format_response_for_caller(
        result,
        method,
        preferences,
        is_singular,
        request_offset,
        cursor_column,
        mutation,
        false,
    )
}

/// Format a [`QueryResult`] into an HTTP response with caller authentication awareness.
///
/// When `authenticated` is `true`, emits `Cache-Control: private, no-store`
/// unless the database explicitly overrode `cache-control` via `response.headers`.
/// Always emits `X-Content-Type-Options: nosniff`.
#[allow(clippy::too_many_arguments)]
pub fn format_response_for_caller(
    result: &QueryResult,
    method: &RequestMethod,
    preferences: &Preferences,
    is_singular: bool,
    request_offset: Option<u64>,
    cursor_column: Option<&str>,
    mutation: Option<&MutationInfo>,
    authenticated: bool,
) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );

    // Whether the client asked to receive the mutated rows back.
    let return_representation = preferences.return_repr == Some(PreferReturn::Representation);

    // Determine base status code
    let mut status = determine_status(method, mutation);

    // Location header for a single-row INSERT with a primary key.
    if let Some(m) = mutation {
        if m.was_insert {
            if let Some(loc) = build_location_header(&result.json(), m) {
                if let Ok(val) = HeaderValue::from_str(&loc) {
                    headers.insert("location", val);
                }
            }
        }
    }

    // Content-Range header
    let content_range = build_content_range(result, request_offset);
    if let Ok(val) = HeaderValue::from_str(&content_range) {
        headers.insert("content-range", val);
    }

    // X-Next-Cursor header (for cursor-based pagination)
    if let Some(col) = cursor_column {
        if let Some(cursor_val) = extract_next_cursor(&result.json(), col) {
            if let Ok(val) = HeaderValue::from_str(&cursor_val) {
                headers.insert("x-next-cursor", val);
            }
        }
    }

    // If partial content (this page does not cover the full set), set 206.
    // The returned range is `[offset, offset + page)`; it's partial only when
    // there are rows beyond this page (`offset + page < total`). Reaching the
    // end (last/only page) stays 200. Matches PostgREST Content-Range semantics.
    if let (Some(page), Some(total)) = (result.page_total, result.total_count) {
        if let (Ok(page_u), Ok(total_u)) = (u64::try_from(page), u64::try_from(total)) {
            let offset = request_offset.unwrap_or(0);
            if page_u > 0 && offset.saturating_add(page_u) < total_u {
                status = StatusCode::PARTIAL_CONTENT;
            }
        }
    }

    // Content-Type default (applied before GUC overrides so a SQL function's
    // `response.headers` can override it, e.g. for custom media types).
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/json; charset=utf-8"),
    );

    // GUC-override status
    if let Some(override_status) = result.response_status {
        if let Ok(s) = StatusCode::from_u16(override_status) {
            status = s;
        }
    }

    // GUC-override headers: block hop-by-hop and framing headers (anti-smuggling),
    // replace Content-Type if overridden, and append other headers so multi-value
    // headers like Set-Cookie are preserved.
    if let Some(ref guc_headers) = result.response_headers {
        for (name, value) in guc_headers {
            if let (Ok(n), Ok(v)) = (
                HeaderName::try_from(name.as_str()),
                HeaderValue::from_str(value),
            ) {
                if FORBIDDEN_GUC_HEADERS.contains(&n.as_str()) {
                    tracing::warn!(
                        header = %n,
                        "ignoring forbidden framing/hop-by-hop header from response.headers GUC"
                    );
                    continue;
                }
                if n == http::header::CONTENT_TYPE {
                    headers.insert(n, v);
                } else {
                    headers.append(n, v);
                }
            }
        }
    }

    // Prevent shared proxies/CDNs from caching authenticated responses unless
    // the database function explicitly set a Cache-Control header.
    if authenticated && !headers.contains_key(http::header::CACHE_CONTROL) {
        headers.insert(
            http::header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
    }

    // Preference-Applied
    let applied = preferences.applied_header();
    if !applied.is_empty() {
        if let Ok(val) = HeaderValue::from_str(&applied) {
            headers.insert("preference-applied", val);
        }
    }

    // Handle Prefer: return=minimal → 204 No Content
    if preferences.return_repr == Some(PreferReturn::Minimal) {
        return (status, headers).into_response();
    }

    // Mutations without `Prefer: return=representation`/`headers-only` return
    // 204 No Content with an empty body (PostgREST semantics). Inserts keep
    // their 201 status; other mutations return 204.
    if let Some(m) = mutation {
        let headers_only = preferences.return_repr == Some(PreferReturn::HeadersOnly);
        if !return_representation && !headers_only {
            let no_content = if m.was_insert {
                status // 201 Created, empty body
            } else {
                StatusCode::NO_CONTENT
            };
            return (no_content, headers).into_response();
        }
    }

    // Handle HEAD → headers only
    if matches!(method, RequestMethod::Head) {
        return (status, headers).into_response();
    }

    // Build body
    let body: bytes::Bytes = if is_singular {
        // Singular: unwrap first element from array
        match &*result.json() {
            Value::Array(arr) if arr.len() == 1 => {
                serde_json::to_vec(&arr[0]).unwrap_or_default().into()
            }
            Value::Array(arr) if arr.is_empty() => {
                // 406 Not Acceptable for singular with no rows
                status = StatusCode::NOT_ACCEPTABLE;
                serde_json::to_vec(&serde_json::json!({
                    "code": "PGRST116",
                    "message": "JSON object requested, multiple (or no) rows returned",
                }))
                .unwrap_or_default()
                .into()
            }
            Value::Array(arr) if arr.len() > 1 => {
                // 406 for singular with multiple rows
                status = StatusCode::NOT_ACCEPTABLE;
                serde_json::to_vec(&serde_json::json!({
                    "code": "PGRST116",
                    "message": "JSON object requested, multiple (or no) rows returned",
                }))
                .unwrap_or_default()
                .into()
            }
            other => serde_json::to_vec(other).unwrap_or_default().into(),
        }
    } else {
        // Usually the database's JSON text, forwarded without a re-serialize.
        result.json_bytes()
    };

    (status, headers, body).into_response()
}

/// Determine the appropriate status code based on the request method and plan.
///
/// Insert-ness is derived from the plan (via [`MutationInfo`]) rather than the
/// dead `QueryResult.was_insert` field: POST on a table INSERT → 201 Created,
/// POST on an RPC (no `MutationInfo`) → 200 OK.
fn determine_status(method: &RequestMethod, mutation: Option<&MutationInfo>) -> StatusCode {
    match method {
        RequestMethod::Post => {
            if mutation.map(|m| m.was_insert).unwrap_or(false) {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            }
        }
        _ => StatusCode::OK,
    }
}

/// Build a `Location` header for a single-row INSERT with a primary key.
///
/// Format: `<table_path>?<pk>=eq.<value>` (compound PKs joined with `&`), per
/// PostgREST. Returns `None` if the result is not a single row, the table has no
/// PK, or a PK value is missing from the returned row.
fn build_location_header(body: &Value, mutation: &MutationInfo) -> Option<String> {
    if mutation.primary_key_columns.is_empty() {
        return None;
    }
    let table_path = mutation.table_path.as_ref()?;

    // Find the single returned row.
    let row = match body {
        Value::Array(arr) if arr.len() == 1 => &arr[0],
        Value::Object(_) => body,
        _ => return None,
    };
    let obj = row.as_object()?;

    let mut parts = Vec::with_capacity(mutation.primary_key_columns.len());
    for pk in &mutation.primary_key_columns {
        let val = obj.get(pk)?;
        let rendered = match val {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.clone(),
            Value::Bool(b) => b.to_string(),
            _ => return None,
        };
        let encoded_pk = utf8_percent_encode(pk, QUERY_ENCODE_SET);
        let encoded_val = utf8_percent_encode(&rendered, QUERY_ENCODE_SET);
        parts.push(format!("{encoded_pk}=eq.{encoded_val}"));
    }

    Some(format!("{table_path}?{}", parts.join("&")))
}

/// Build the Content-Range header value.
///
/// Format: `{offset}-{offset+page-1}/{total}` or `*/{total}` or `*/*`
fn build_content_range(result: &QueryResult, request_offset: Option<u64>) -> String {
    let page = result.page_total.unwrap_or(0);
    let total = match result.total_count {
        Some(t) => t.to_string(),
        None => "*".to_string(),
    };

    if page <= 0 {
        format!("*/{total}")
    } else {
        let offset = request_offset.unwrap_or(0);
        // `offset` comes straight from the client, so don't let it overflow.
        let range_end = offset.saturating_add(page.cast_unsigned() - 1);
        format!("{offset}-{range_end}/{total}")
    }
}

/// Format an error into an HTTP response matching PostgREST's error shape.
///
/// Uses safe, non-verbose error redaction by default (strips internal details
/// on 5xx errors and row-value constraint leaks on 4xx errors). See
/// [`format_error_with_verbosity`] when `config.verbose_errors` is enabled.
pub fn format_error(err: &pgvis_core::error::Error) -> Response {
    format_error_with_verbosity(err, false)
}

/// Format an error into an HTTP response with configurable verbosity.
///
/// Always logs the full server-side error for operators. When `verbose` is
/// `false` (the production default):
/// - `5xx` errors (`Introspection`, `Config`, `Internal`, and `5xx` `Execution`)
///   return a generic message with `details: null, hint: null` so internal SQL,
///   hostnames, or backend internals are never leaked to untrusted callers.
/// - `4xx` `Execution` errors keep the SQLSTATE code and top-level message but
///   redact Postgres `Key (...)` / `Failing row contains (...)` detail strings
///   that can reveal existing row values to an attacker probing constraints.
pub fn format_error_with_verbosity(err: &pgvis_core::error::Error, verbose: bool) -> Response {
    let status =
        StatusCode::from_u16(err.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

    if status.is_server_error() {
        tracing::error!(code = %err.code(), error = %err, "request failed with 5xx");
    } else {
        tracing::debug!(code = %err.code(), error = %err, "request failed with 4xx");
    }

    let body = match err {
        pgvis_core::error::Error::Execution {
            message,
            db_code,
            detail,
            hint,
        } => {
            let code = db_code.as_deref().unwrap_or(err.code().as_str());
            if !verbose && status.is_server_error() {
                serde_json::json!({
                    "code": code,
                    "message": "Database execution error",
                    "details": null,
                    "hint": null,
                })
            } else {
                let safe_detail = if verbose {
                    detail.as_deref()
                } else {
                    detail.as_deref().filter(|d| !is_row_value_leak_detail(d))
                };
                serde_json::json!({
                    "code": code,
                    "message": message,
                    "details": safe_detail,
                    "hint": hint,
                })
            }
        }
        pgvis_core::error::Error::Plan {
            message,
            detail,
            hint,
            ..
        } => serde_json::json!({
            "code": err.code().as_str(),
            "message": message,
            "details": detail,
            "hint": hint,
        }),
        pgvis_core::error::Error::Introspection(_) if !verbose => serde_json::json!({
            "code": err.code().as_str(),
            "message": "Database introspection error",
            "details": null,
            "hint": null,
        }),
        pgvis_core::error::Error::Config(_) if !verbose => serde_json::json!({
            "code": err.code().as_str(),
            "message": "Server configuration error",
            "details": null,
            "hint": null,
        }),
        pgvis_core::error::Error::Internal(_) if !verbose => serde_json::json!({
            "code": err.code().as_str(),
            "message": "Internal server error",
            "details": null,
            "hint": null,
        }),
        other => serde_json::json!({
            "code": other.code().as_str(),
            "message": other.to_string(),
            "details": null,
            "hint": null,
        }),
    };

    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    headers.insert(
        http::header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );

    (
        status,
        headers,
        serde_json::to_vec(&body).unwrap_or_default(),
    )
        .into_response()
}

/// True when a Postgres error `DETAIL` line echoes row/key values (e.g.,
/// `Key (email)=(alice@example.com) already exists.` or
/// `Failing row contains (1, ...).`).
fn is_row_value_leak_detail(detail: &str) -> bool {
    let trimmed = detail.trim_start();
    trimmed.starts_with("Key (") || trimmed.starts_with("Failing row contains")
}

// ---------------------------------------------------------------------------
// Cursor pagination helpers
// ---------------------------------------------------------------------------

/// Extract the next cursor value from the last row of the response body.
///
/// Looks at the last element of the JSON array result and extracts the value
/// of the specified cursor column. Returns `None` if the body is empty or
/// the column is not present.
fn extract_next_cursor(body: &Value, cursor_column: &str) -> Option<String> {
    let rows = body.as_array()?;
    let last_row = rows.last()?;
    let cursor_val = last_row.get(cursor_column)?;

    Some(match cursor_val {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Null => return None,
        other => other.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(rows: i64) -> QueryResult {
        QueryResult {
            body: Value::Array(vec![]),
            total_count: None,
            page_total: Some(rows),
            response_status: None,
            response_headers: None,
            was_insert: None,
            raw_body: None,
        }
    }

    #[test]
    fn content_range_is_offset_based() {
        assert_eq!(build_content_range(&page(3), Some(10)), "10-12/*");
        assert_eq!(build_content_range(&page(0), Some(10)), "*/*");
    }

    #[test]
    fn content_range_does_not_overflow_on_huge_client_offset() {
        assert_eq!(
            build_content_range(&page(5), Some(u64::MAX - 1)),
            format!("{}-{}/*", u64::MAX - 1, u64::MAX)
        );
    }

    #[test]
    fn format_response_handles_huge_offset_and_preserves_guc_headers() {
        let result = QueryResult {
            body: Value::Array(vec![]),
            total_count: Some(10),
            page_total: Some(5),
            response_status: None,
            response_headers: Some(vec![
                ("content-type".into(), "text/csv".into()),
                ("set-cookie".into(), "a=1".into()),
                ("set-cookie".into(), "b=2".into()),
            ]),
            was_insert: None,
            raw_body: Some(bytes::Bytes::from_static(b"[]")),
        };
        let resp = format_response(
            &result,
            &RequestMethod::Get,
            &Preferences::default(),
            false,
            Some(u64::MAX),
            None,
            None,
        );
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get("content-type").unwrap(), "text/csv");
        let cookies: Vec<_> = resp
            .headers()
            .get_all("set-cookie")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(cookies, vec!["a=1", "b=2"]);
        assert_eq!(
            resp.headers().get("x-content-type-options").unwrap(),
            "nosniff"
        );
    }

    #[test]
    fn forbidden_guc_headers_are_filtered_and_auth_sets_cache_control() {
        let result = QueryResult {
            body: Value::Array(vec![]),
            total_count: None,
            page_total: Some(0),
            response_status: None,
            response_headers: Some(vec![
                ("transfer-encoding".into(), "chunked".into()),
                ("content-length".into(), "9999".into()),
                ("connection".into(), "close".into()),
                ("x-safe".into(), "ok".into()),
            ]),
            was_insert: None,
            raw_body: Some(bytes::Bytes::from_static(b"[]")),
        };
        let resp = format_response_for_caller(
            &result,
            &RequestMethod::Get,
            &Preferences::default(),
            false,
            None,
            None,
            None,
            true,
        );
        assert!(resp.headers().get("transfer-encoding").is_none());
        assert!(resp.headers().get("content-length").is_none());
        assert!(resp.headers().get("connection").is_none());
        assert_eq!(resp.headers().get("x-safe").unwrap(), "ok");
        assert_eq!(
            resp.headers().get("cache-control").unwrap(),
            "private, no-store"
        );
    }

    #[test]
    fn location_header_percent_encodes_pk_values() {
        let m = MutationInfo {
            was_insert: true,
            primary_key_columns: vec!["id".into()],
            table_path: Some("/items".into()),
        };
        let loc = build_location_header(
            &serde_json::json!([{"id": "a&b=c#d/e"}]),
            &m,
        )
        .unwrap();
        assert_eq!(loc, "/items?id=eq.a%26b%3Dc%23d%2Fe");
    }
}
