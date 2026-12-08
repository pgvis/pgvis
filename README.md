# pgvis

**Turn any Postgres database into MCP tools for LLM agents — plus a
PostgREST-compatible REST API and an OpenAPI 3.0 document — from one Rust
engine.**

> **Status:** `v0.1.0` · active development · **Postgres 17/18 & SQLite** ·
> REST, OpenAPI 3.0, Pub/Sub SSE, and MCP (both **stdio** and **Streamable HTTP**
> with JWT authentication) ship today on `main`. See the
> [Production Security & Hardening Guide](website/src/content/docs/guides/security.mdx)
> before deploying.

---

## What it is

Point pgvis at a database. It introspects the schema at startup (and again on
`NOTIFY pgrst` or `SIGUSR1`) and serves that schema **three ways from a single
pipeline** — one query parser, one planner, one SQL builder:

- **MCP** — every table and function becomes a typed [Model Context
  Protocol](https://modelcontextprotocol.io) tool an LLM agent can call. No
  glue code, no hand-written tool schemas.
- **REST** — a PostgREST-compatible HTTP API: the same query DSL, the same
  `Prefer` semantics, the same `PGRST*` error codes, so existing PostgREST
  clients work unchanged.
- **OpenAPI** — an OpenAPI 3.0 document generated from the same introspected
  schema.

Because all three surfaces lower into the same `ApiRequest` → plan → SQL
pipeline, their behavior never diverges. The core engine
([`pgvis-core`](crates/pgvis-core)) does **no I/O** — database drivers
implement a single `Backend` trait — which is what makes pgvis embeddable as a
library and backend-agnostic by design (Postgres and SQLite ship today, from
the same core).

How it differs from PostgREST: an I/O-free backend-agnostic core, a
first-class MCP surface for LLM agents, an embeddable Rust library (not just a
server), and schema-in-URL routing (`/api/{schema}/{table}`) with a
PostgREST-compatible flat mode for drop-in replacement.

## Quick start

**Prerequisites:** a stable Rust toolchain (Rust edition 2024 — see
[rust-toolchain.toml](rust-toolchain.toml)) and a running PostgreSQL 17 or 18 instance.

```bash
# Build the CLI (the `mcp` feature is on by default)
cargo build --release --bin pgvis

# Point it at your database and serve (binds 127.0.0.1:3000).
# Without a JWT secret or anon role the server refuses to start;
# --insecure-no-auth is for local development only.
export PGVIS_DSN="postgres://user@localhost/mydb"
./target/release/pgvis serve --insecure-no-auth

# First request — list rows from a table in the `public` schema
curl "http://localhost:3000/api/public/your_table"
```

Nix users can `nix build` or drop into a dev shell with `nix develop` (see
[flake.nix](flake.nix); the dev shell pre-sets `PGVIS_DSN` and `RUST_LOG`).

The CLI is the source of truth for flags and subcommands
([crates/pgvis-server/src/main.rs](crates/pgvis-server/src/main.rs)):

```text
pgvis --dsn <DSN> [--config <FILE>] <COMMAND>

  serve     Start the HTTP server (REST + optional MCP over Streamable HTTP + Pub/Sub)
              --bind <ADDR>            default 127.0.0.1:3000 (env PGVIS_BIND)
              --insecure-no-auth       start without jwt_secret/anon_role (local dev only)
              --schema <NAME>          repeatable / comma-sep  (env PGVIS_SCHEMAS)
              --mcp-http               also serve MCP at /mcp  (env PGVIS_MCP_HTTP)
              --replica-dsn <DSN>      read replica DSNs       (env PGVIS_REPLICA_DSNS)
              --cache-enabled          in-memory read cache    (env PGVIS_CACHE_ENABLED)
              --pubsub-enabled         LISTEN/NOTIFY SSE       (env PGVIS_PUBSUB_ENABLED)
  mcp       Run an MCP server over stdio (for Claude Desktop / agents)
              --schema <NAME>          repeatable / comma-sep  (env PGVIS_SCHEMAS)
              --read-only              expose only read tools (no create/update/delete/RPC)
  openapi   Print the OpenAPI 3.0 document and exit
  inspect   Dump the introspected schema cache as JSON

env: PGVIS_DSN (required), PGVIS_CONFIG
```

## Usage

### MCP — database as agent tools

```bash
# stdio transport, e.g. for a Claude Desktop MCP server entry
pgvis --dsn "postgres://user@localhost/mydb" mcp

# read-only: catalogue contains only list_/select tools, mutations are rejected
pgvis --dsn "postgres://user@localhost/mydb" mcp --read-only

# or expose MCP over Streamable HTTP at /mcp alongside the REST API
PGVIS_ANON_ROLE=web_anon pgvis --dsn "postgres://user@localhost/mydb" serve --mcp-http
```

The stdio MCP server logs to **stderr** (stdout carries the JSON-RPC stream),
shuts down cleanly on SIGINT/SIGTERM, treats client-side broken pipe as a
clean exit, bounds every tool call by `statement_timeout_ms`, and returns
errors as a structured JSON object (`code`/`message`/`details`/`hint`)
matching the REST surface's PostgREST-compatible shape.

Tools are generated per table/function — e.g. `public-list_users`,
`public-create_users`, `public-update_users`, `public-delete_users`,
`public-call_search_items` (schema-prefixed with `-` by default to satisfy MCP's
`[a-zA-Z0-9_-]` pattern; unprefixed when `routing.schema_in_path = false`) — and
discovery resources (`pgvis://schemas`, `pgvis://{schema}/schema`,
`pgvis://{schema}/{table}/columns`) describe the available surface. Over
Streamable HTTP (`/mcp`), Bearer JWTs are verified before session creation and
propagated to PostgreSQL RLS. See [crates/pgvis-mcp/src/tools.rs](crates/pgvis-mcp/src/tools.rs).

### REST — PostgREST-compatible query DSL

Routes default to `/{prefix}/{schema}/{table}` with `prefix = "api"` (a flat
PostgREST-compatible mode is available via routing config). Examples, all
exercised by the integration tests in
[crates/pgvis-server/tests/query.rs](crates/pgvis-server/tests/query.rs):

```bash
# Select specific columns
curl "http://localhost:3000/api/public/items?select=id,name,price"

# Filters: equality, comparison, pattern, null, set membership, negation
curl "http://localhost:3000/api/public/items?name=eq.Widget"
curl "http://localhost:3000/api/public/items?price=gte.99.99"
curl "http://localhost:3000/api/public/items?name=ilike.*widget*"
curl "http://localhost:3000/api/public/items?description=is.null"
curl "http://localhost:3000/api/public/items?category=in.(gadgets,toys)"
curl "http://localhost:3000/api/public/items?name=neq.Widget"

# Ordering and pagination
curl "http://localhost:3000/api/public/items?order=category.asc,price.desc"
curl "http://localhost:3000/api/public/items?order=id.asc&limit=3&offset=3"

# Combined
curl "http://localhost:3000/api/public/items?select=name,price&category=eq.gadgets&order=price.desc"

# Call a function (RPC)
curl "http://localhost:3000/api/public/rpc/your_function"
```

Writes use `POST` / `PATCH` / `DELETE` on the same routes; the `Prefer` header
controls return representation, count strategy, and transaction behavior.

### OpenAPI

```bash
pgvis --dsn "postgres://user@localhost/mydb" openapi   # prints the 3.0 spec
```

The spec is also served at the API root for clients sending
`Accept: application/openapi+json`.

### Embed in a Rust app

`pgvis-lib` is the single authoritative way to construct the stack — the CLI
uses it too ([crates/pgvis-lib/src/lib.rs](crates/pgvis-lib/src/lib.rs)):

```rust
use pgvis_lib::Builder;
use pgvis_lib::pgvis_core::Config;

// Configure auth before exposing HTTP routes (`Builder` fails closed without
// `jwt_secret` or `anon_role` unless `.insecure_no_auth()` is called explicitly).
let config = Config {
    schemas: vec!["api".into()],
    jwt_secret: Some(std::env::var("PGVIS_JWT_SECRET")?),
    anon_role: Some("web_anon".into()),
    ..Default::default()
};

// REST + JWT-authenticated MCP-over-HTTP router, ready for `axum::serve`
let router = Builder::new(std::env::var("PGVIS_DSN")?)
    .config(config)
    .with_mcp_http()
    .build()
    .await?;

// Or a stdio MCP server (pair with PGVIS_ANON_ROLE / read_only in production)
let mcp = Builder::new(std::env::var("PGVIS_DSN")?)
    .schemas(vec!["api"])
    .build_mcp_server()
    .await?;
pgvis_lib::pgvis_mcp::serve_stdio(mcp).await?;
```

### Configuration

Configuration is the `Config` struct in
[crates/pgvis-core/src/config.rs](crates/pgvis-core/src/config.rs) (PostgREST
config keys map directly — see the table in that file). Most-used fields:

| Field | Purpose | Default |
|---|---|---|
| `schemas` | Schemas exposed as routes / tools | `["public"]` |
| `jwt_secret` / `jwt_algo` | JWT verification (32+ byte HMAC or PEM public key) | none |
| `jwt_aud` / `jwt_iss` / `jwt_require_exp` | Required JWT audience, issuer, and expiration (`exp`) | none / none / `true` |
| `anon_role` / `allowed_roles` | Unauthenticated role and optional JWT role allowlist | none / `[]` |
| `read_only` | Reject mutations/volatile RPCs/publishes on REST, MCP, and Pub/Sub | `false` |
| `aggregates_enabled` / `count_exact_enabled` | Allow `sum()`/`avg()`/… and `Prefer: count=exact` | `false` / `true` |
| `max_rows` | Server-side cap on returned rows (`0` = unlimited) | `1000` |
| `diagnostics_enabled` / `verbose_errors` | Opt-in `/pgvis/cache` and unredacted 5xx/detail errors | `false` / `false` |
| `cors_allowed_origins` | Explicit CORS origin allowlist (disabled when empty) | `[]` |
| `routing.prefix` / `routing.schema_in_path` | URL prefix and `/{prefix}/{schema}/{table}` vs flat | `"api"` / `true` |
| `mcp.*` | Streamable HTTP `allowed_hosts`, `allowed_origins`, `max_sessions`, `session_idle_timeout_secs` | loopback / strict / `256` / `120s` |

> Layering is defaults → TOML file (`--config` / `PGVIS_CONFIG`) → `PGVIS_*`
> env vars (`__` for nested keys, e.g. `PGVIS_POOL__SIZE`) → CLI flags. Both
> the config file **and** `PGVIS_*` environment variables are strict: unknown
> keys stop startup. See the
> [Production Security & Hardening Guide](website/src/content/docs/guides/security.mdx)
> for deployment recommendations.

Replica routing supports static DSNs and opt-in discovery of direct physical
streaming standbys. See the [configuration reference](website/src/content/docs/reference/configuration.mdx)
for trusted networks/TLS, metadata privileges, bounded pool retirement and
consistency limits.

## Advantages

- **Database → LLM tools with zero glue.** Every table and function becomes a
  typed MCP tool automatically — keep the schema as the contract.
- **One engine, three surfaces.** REST, OpenAPI, and MCP share the same
  parser, planner, and SQL builder, so behavior can't drift between them.
- **PostgREST-compatible.** Same query DSL, `Prefer` semantics, and `PGRST*`
  error codes — existing PostgREST clients work unchanged.
- **Backend-agnostic, I/O-free core.** A single `Backend` trait; Postgres
  and SQLite share the core (dialect capability flags drive feature gating).
- **A library, not just a server.** Add a database API to any Rust app with
  the `pgvis-lib` `Builder`.
- **Safe by construction.** Parameterized SQL, JWT auth, role switching / RLS,
  statement timeouts, and hot schema reload.

## Architecture

pgvis is a seven-crate Rust workspace; all dependencies point inward to the
I/O-free core.

| Crate | Role |
|---|---|
| [pgvis-core](crates/pgvis-core) | I/O-free engine: query parser, plan layer, SQL builder, schema cache, `Backend`/`Dialect`/`Config` |
| [pgvis-postgres](crates/pgvis-postgres) | Postgres `Backend`: connection pool, introspection, execution |
| [pgvis-sqlite](crates/pgvis-sqlite) | SQLite `Backend`: introspection and execution via `rusqlite` |
| [pgvis-router](crates/pgvis-router) | axum REST router + OpenAPI generator |
| [pgvis-mcp](crates/pgvis-mcp) | MCP tools & resources (stdio + Streamable HTTP) |
| [pgvis-lib](crates/pgvis-lib) | `Builder` facade — the one way to assemble the stack |
| [pgvis-server](crates/pgvis-server) | The `pgvis` CLI binary |

The authoritative architecture reference lives in **[arch/](arch/README.md)**:

1. [Overview — goals, principles, request lifecycle](arch/01-overview.md)
2. [Core pipeline — parse → plan → SQL](arch/02-core-pipeline.md)
3. [Backends and dialects](arch/03-backends-and-dialects.md)
4. [Surfaces — REST, OpenAPI, MCP](arch/04-surfaces.md)
5. [Schema cache and introspection](arch/05-schema-cache.md)
6. [Errors, configuration, preferences](arch/06-errors-and-config.md)
7. [Design decisions](arch/07-design-decisions.md)
8. [Future scope and known gaps](arch/08-future-scope.md)
9. [Data cache — in-memory read caching](arch/09-data-cache.md)
10. [Pub/sub — LISTEN/NOTIFY over SSE and MCP](arch/10-pubsub.md)
11. [Metrics and health — design and plan (proposed)](arch/11-metrics.md)

## Roadmap

| Milestone | Scope |
|---|---|
| **0.1** *(shipped)* | REST + OpenAPI + MCP (stdio & Streamable HTTP) on Postgres 17/18 & SQLite; JWT auth + RLS across REST/Pub/Sub/MCP; in-memory data cache; lag-aware read replicas & standby discovery; `LISTEN`/`NOTIFY` Pub/Sub |
| **0.2** *(current)* | Security & production hardening: fail-closed `Builder`, strict env/TOML validation, DDoS bounds, HMAC-SHA256 cache keying, MCP Origin/Host/session hardening |
| **0.3** | Per-role OpenAPI (`FollowPrivileges`), Prometheus metrics & readiness probes |
| **1.0** | Stable semver-pinned `pgvis-lib` embed API & first tagged release |

## License

Apache-2.0 OR MIT — see [LICENSE](LICENSE).
