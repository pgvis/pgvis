//! # Read plan → SELECT SQL generation.
//!
//! Renders a [`ReadPlan`] into a SELECT statement with:
//! - Column selection (with JSON paths, casts, aggregates)
//! - Embedded resource subqueries (correlated subqueries with json_agg)
//! - WHERE clause from filters and logic trees
//! - ORDER BY, LIMIT, OFFSET
//! - GROUP BY (synthesised from aggregates)

use crate::cache::Cardinality;
use crate::error::Error;
use crate::plan::types::{EmbeddedResource, ReadPlan, ResolvedJoin};
use crate::select_ast::JoinType;

use super::RenderContext;
use super::fragment;

/// Render a [`ReadPlan`] into the inner SELECT SQL (without CTE wrapper).
///
/// Returns the SQL string for the main query body. The caller wraps it in a CTE.
pub fn render_read(plan: &ReadPlan, ctx: &mut RenderContext<'_>) -> Result<String, Error> {
    let table_ref = ctx.qualified_table(&plan.target.schema, &plan.target.name);
    let table_alias = &plan.target.name;

    // --- SELECT list ---
    let mut select_parts = Vec::new();

    // Regular columns
    let col_list = fragment::render_select_list(&plan.select, Some(table_alias), ctx);
    if !col_list.is_empty() {
        select_parts.push(col_list);
    }

    // Embedded resources as correlated subqueries
    for embed in &plan.embeds {
        let embed_sql = render_embed(embed, table_alias, ctx)?;
        select_parts.push(embed_sql);
    }

    let select_clause = if select_parts.is_empty() {
        format!("{}.*", ctx.quote_ident(table_alias))
    } else {
        select_parts.join(", ")
    };

    // --- FROM ---
    let from_clause = format!("{table_ref} AS {}", ctx.quote_ident(table_alias));

    // --- WHERE ---
    let where_clause =
        fragment::render_where_clause(&plan.filters, &plan.logic_filters, Some(table_alias), ctx);

    // --- Cursor condition (keyset pagination) ---
    let cursor_condition = plan
        .range
        .cursor
        .as_ref()
        .map(|cursor| fragment::render_cursor_condition(cursor, Some(table_alias), ctx));

    // --- Inner-join embeds ---
    // `!inner` restricts the parent to rows that have at least one matching
    // child. With correlated-subquery embedding, that means an EXISTS predicate
    // on the parent. (Rendered after the cursor so bound params stay in order.)
    let mut inner_exists = Vec::new();
    for embed in &plan.embeds {
        if matches!(embed.join_type, Some(JoinType::Inner)) {
            if let Some(pred) = render_embed_exists(embed, table_alias, ctx) {
                inner_exists.push(pred);
            }
        }
    }

    // --- GROUP BY ---
    let group_by = fragment::render_group_by(&plan.select, Some(table_alias), ctx);

    // --- ORDER BY ---
    let order_by = fragment::render_order_clause(&plan.order, Some(table_alias), ctx);

    // --- LIMIT / OFFSET ---
    let limit_offset = fragment::render_limit_offset(plan.range.limit, plan.range.offset);

    // --- Assemble ---
    let mut sql = format!("SELECT {select_clause} FROM {from_clause}");

    // Combine WHERE clause, cursor condition, and inner-join EXISTS predicates.
    let mut where_parts: Vec<&str> = Vec::new();
    if let Some(wc) = &where_clause {
        where_parts.push(wc);
    }
    if let Some(cc) = &cursor_condition {
        where_parts.push(cc);
    }
    for pred in &inner_exists {
        where_parts.push(pred);
    }
    if !where_parts.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_parts.join(" AND "));
    }

    if let Some(gb) = group_by {
        sql.push_str(" GROUP BY ");
        sql.push_str(&gb);
    }

    if let Some(ob) = order_by {
        sql.push_str(" ORDER BY ");
        sql.push_str(&ob);
    }

    if let Some(lo) = limit_offset {
        sql.push(' ');
        sql.push_str(&lo);
    }

    Ok(sql)
}

/// Render the count source query for exact count — same as `render_read` but
/// without LIMIT/OFFSET and without embeds (we only need the WHERE clause to count).
///
/// This produces the SQL that goes into the `pgrst_count` CTE to count all
/// matching rows regardless of pagination.
pub fn render_read_count_source(
    plan: &ReadPlan,
    ctx: &mut RenderContext<'_>,
) -> Result<String, Error> {
    let table_ref = ctx.qualified_table(&plan.target.schema, &plan.target.name);
    let table_alias = &plan.target.name;

    // Use simple star select — we only need to count rows
    let select_clause = format!("{}.*", ctx.quote_ident(table_alias));

    // --- FROM ---
    let from_clause = format!("{table_ref} AS {}", ctx.quote_ident(table_alias));

    // --- WHERE --- (same filters + !inner embeds as the paginated query)
    let where_clause =
        fragment::render_where_clause(&plan.filters, &plan.logic_filters, Some(table_alias), ctx);
    let mut inner_exists = Vec::new();
    for embed in &plan.embeds {
        if matches!(embed.join_type, Some(JoinType::Inner)) {
            if let Some(pred) = render_embed_exists(embed, table_alias, ctx) {
                inner_exists.push(pred);
            }
        }
    }

    // --- GROUP BY --- (needed for correct count when aggregates are used)
    let group_by = fragment::render_group_by(&plan.select, Some(table_alias), ctx);

    // --- Assemble (no ORDER BY, no LIMIT/OFFSET) ---
    let mut sql = format!("SELECT {select_clause} FROM {from_clause}");

    let mut where_parts: Vec<&str> = Vec::new();
    if let Some(wc) = &where_clause {
        where_parts.push(wc);
    }
    for pred in &inner_exists {
        where_parts.push(pred);
    }
    if !where_parts.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_parts.join(" AND "));
    }

    if let Some(gb) = group_by {
        sql.push_str(" GROUP BY ");
        sql.push_str(&gb);
    }

    Ok(sql)
}

// ---------------------------------------------------------------------------
// Embedding subqueries
// ---------------------------------------------------------------------------

/// Render an embedded resource as a correlated subquery column expression.
///
/// Produces SQL like:
/// ```sql
/// COALESCE((SELECT json_agg(_sub) FROM (
///   SELECT "orders"."total" FROM "orders"
///   WHERE "orders"."user_id" = "users"."id"
/// ) _sub), '[]'::json) AS "orders"
/// ```
fn render_embed(
    embed: &EmbeddedResource,
    parent_alias: &str,
    ctx: &mut RenderContext<'_>,
) -> Result<String, Error> {
    let child_plan = &embed.plan;
    let child_table_ref = ctx.qualified_table(&child_plan.target.schema, &child_plan.target.name);
    // Unique alias avoids colliding with `parent_alias` on self-referencing FKs.
    let child_alias = ctx.next_alias(&child_plan.target.name);
    let sub_alias = ctx.next_alias("sub");

    // Build the inner SELECT
    let child_select = fragment::render_select_list(&child_plan.select, Some(&child_alias), ctx);

    // Build the JOIN condition based on relationship type
    let jt_alias = match &embed.join {
        ResolvedJoin::Junction { junction_table, .. } => Some(ctx.next_alias(&junction_table.name)),
        _ => None,
    };
    let join_condition =
        render_join_condition(&embed.join, parent_alias, &child_alias, jt_alias.as_deref(), ctx);

    // Build inner query with child's own filters
    let child_where = fragment::render_where_clause(
        &child_plan.filters,
        &child_plan.logic_filters,
        Some(&child_alias),
        ctx,
    );

    let mut inner_sql = format!(
        "SELECT {child_select} FROM {child_table_ref} AS {}",
        ctx.quote_ident(&child_alias)
    );

    // Add junction table join for M2M
    if let ResolvedJoin::Junction {
        junction_table,
        junction_source_columns: _,
        junction_target_columns,
        target_columns,
        ..
    } = &embed.join
    {
        let jt_ref = ctx.qualified_table(&junction_table.schema, &junction_table.name);
        let jt_alias = jt_alias.as_deref().unwrap_or(&junction_table.name);
        inner_sql.push_str(&format!(
            " INNER JOIN {jt_ref} AS {} ON ",
            ctx.quote_ident(jt_alias)
        ));
        // junction → target condition
        let jt_conditions: Vec<String> = junction_target_columns
            .iter()
            .zip(target_columns.iter())
            .map(|(jc, tc)| {
                format!(
                    "{}.{} = {}.{}",
                    ctx.quote_ident(jt_alias),
                    ctx.quote_ident(jc),
                    ctx.quote_ident(&child_alias),
                    ctx.quote_ident(tc),
                )
            })
            .collect();
        inner_sql.push_str(&jt_conditions.join(" AND "));
    }

    // WHERE clause (join condition + child filters)
    let mut conditions = vec![join_condition];
    if let Some(child_wc) = child_where {
        conditions.push(child_wc);
    }
    inner_sql.push_str(" WHERE ");
    inner_sql.push_str(&conditions.join(" AND "));

    // ORDER BY for child
    if let Some(ob) = fragment::render_order_clause(&child_plan.order, Some(&child_alias), ctx) {
        inner_sql.push_str(" ORDER BY ");
        inner_sql.push_str(&ob);
    }

    // LIMIT for child
    if let Some(lo) = fragment::render_limit_offset(child_plan.range.limit, child_plan.range.offset)
    {
        inner_sql.push(' ');
        inner_sql.push_str(&lo);
    }

    // Determine if this is a to-one (object) or to-many (array) embed
    let is_to_one = is_to_one_relationship(&embed.join);

    // Wrap in json aggregation — dialect-aware
    let output_alias = embed.alias.as_deref().unwrap_or(&embed.name);

    let embed_expr = if ctx.dialect.supports_row_to_json {
        // Postgres path: use row_to_json / json_agg on subquery alias
        let json_agg_fn = ctx.dialect.json_array_agg;
        if is_to_one || embed.is_spread {
            format!(
                "(SELECT row_to_json({sub_alias}) FROM ({inner_sql}) AS {sub_alias} LIMIT 1) AS {}",
                ctx.quote_ident(output_alias)
            )
        } else {
            format!(
                "COALESCE((SELECT {json_agg_fn}({sub_alias}) FROM ({inner_sql}) AS {sub_alias}), '[]') AS {}",
                ctx.quote_ident(output_alias)
            )
        }
    } else {
        // SQLite path: enumerate columns into json_object(...)
        // SQLite cannot serialize row references; must use explicit json_object()
        let json_obj_expr = build_sqlite_json_object(&child_plan.select, ctx);
        let json_agg_fn = ctx.dialect.json_array_agg;
        if is_to_one || embed.is_spread {
            format!(
                "(SELECT {json_obj_expr} FROM ({inner_sql}) LIMIT 1) AS {}",
                ctx.quote_ident(output_alias)
            )
        } else {
            format!(
                "COALESCE((SELECT {json_agg_fn}({json_obj_expr}) FROM ({inner_sql})), '[]') AS {}",
                ctx.quote_ident(output_alias)
            )
        }
    };

    Ok(embed_expr)
}

/// Render an `EXISTS (...)` predicate for an `!inner` embed, correlating the
/// child (and any junction table) back to the parent. Returns `None` for
/// computed relationships, which have no static join condition.
fn render_embed_exists(
    embed: &EmbeddedResource,
    parent_alias: &str,
    ctx: &mut RenderContext<'_>,
) -> Option<String> {
    if matches!(embed.join, ResolvedJoin::Computed { .. }) {
        return None;
    }

    let child_plan = &embed.plan;
    let child_table_ref = ctx.qualified_table(&child_plan.target.schema, &child_plan.target.name);
    let child_alias = ctx.next_alias(&child_plan.target.name);
    let jt_alias = match &embed.join {
        ResolvedJoin::Junction { junction_table, .. } => Some(ctx.next_alias(&junction_table.name)),
        _ => None,
    };

    let join_condition =
        render_join_condition(&embed.join, parent_alias, &child_alias, jt_alias.as_deref(), ctx);

    let mut inner = format!(
        "SELECT 1 FROM {child_table_ref} AS {}",
        ctx.quote_ident(&child_alias)
    );

    // Junction table for M2M (mirrors render_embed).
    if let ResolvedJoin::Junction {
        junction_table,
        junction_target_columns,
        target_columns,
        ..
    } = &embed.join
    {
        let jt_ref = ctx.qualified_table(&junction_table.schema, &junction_table.name);
        let jt_alias = jt_alias.as_deref().unwrap_or(&junction_table.name);
        inner.push_str(&format!(
            " INNER JOIN {jt_ref} AS {} ON ",
            ctx.quote_ident(jt_alias)
        ));
        let jt_conditions: Vec<String> = junction_target_columns
            .iter()
            .zip(target_columns.iter())
            .map(|(jc, tc)| {
                format!(
                    "{}.{} = {}.{}",
                    ctx.quote_ident(jt_alias),
                    ctx.quote_ident(jc),
                    ctx.quote_ident(&child_alias),
                    ctx.quote_ident(tc),
                )
            })
            .collect();
        inner.push_str(&jt_conditions.join(" AND "));
    }

    let child_where = fragment::render_where_clause(
        &child_plan.filters,
        &child_plan.logic_filters,
        Some(&child_alias),
        ctx,
    );

    let mut conditions = vec![join_condition];
    if let Some(cw) = child_where {
        conditions.push(cw);
    }
    inner.push_str(" WHERE ");
    inner.push_str(&conditions.join(" AND "));

    Some(format!("EXISTS ({inner})"))
}

/// Build a `json_object('col1', "col1", 'col2', "col2", ...)` expression
/// from the embed's select list. Used for SQLite which cannot serialize row references.
fn build_sqlite_json_object(
    selects: &[crate::plan::types::ResolvedSelect],
    ctx: &RenderContext<'_>,
) -> String {
    use crate::plan::types::ResolvedSelect;

    let mut pairs = Vec::new();
    for sel in selects {
        match sel {
            ResolvedSelect::Star => {
                // Can't enumerate star without schema info at this point;
                // fall back to json_object() with no args which just returns '{}'
                // In practice, the plan layer should resolve star to columns.
                // This is a safety fallback.
                return "json_object()".to_string();
            }
            ResolvedSelect::Column(col) => {
                let name = col.alias.as_deref().unwrap_or(&col.name);
                pairs.push(format!(
                    "'{}', {}",
                    name.replace('\'', "''"),
                    ctx.quote_ident(&col.name)
                ));
            }
            ResolvedSelect::Aggregate(agg) => {
                let func = agg.function.sql_name();
                let inner = match &agg.column {
                    Some(col_name) => ctx.quote_ident(col_name),
                    None => "*".to_string(),
                };
                let alias_name = agg
                    .alias
                    .as_deref()
                    .unwrap_or_else(|| agg.column.as_deref().unwrap_or(func));
                pairs.push(format!("'{}', {func}({inner})", alias_name.replace('\'', "''")));
            }
            ResolvedSelect::Embed(_) => {
                // Embeds are appended separately by render_embed; not part of the row JSON
            }
        }
    }

    if pairs.is_empty() {
        "json_object()".to_string()
    } else {
        format!("json_object({})", pairs.join(", "))
    }
}

/// Render the JOIN condition between parent and child.
fn render_join_condition(
    join: &ResolvedJoin,
    parent_alias: &str,
    child_alias: &str,
    junction_alias: Option<&str>,
    ctx: &RenderContext<'_>,
) -> String {
    match join {
        ResolvedJoin::Direct {
            source_columns,
            target_columns,
            ..
        } => {
            let conditions: Vec<String> = source_columns
                .iter()
                .zip(target_columns.iter())
                .map(|(src, tgt)| {
                    format!(
                        "{}.{} = {}.{}",
                        ctx.quote_ident(child_alias),
                        ctx.quote_ident(tgt),
                        ctx.quote_ident(parent_alias),
                        ctx.quote_ident(src),
                    )
                })
                .collect();
            conditions.join(" AND ")
        }
        ResolvedJoin::Junction {
            source_columns,
            junction_table,
            junction_source_columns,
            ..
        } => {
            // For M2M: the WHERE condition links parent → junction
            let jt_alias = junction_alias.unwrap_or(&junction_table.name);
            let conditions: Vec<String> = junction_source_columns
                .iter()
                .zip(source_columns.iter())
                .map(|(jc, sc)| {
                    format!(
                        "{}.{} = {}.{}",
                        ctx.quote_ident(jt_alias),
                        ctx.quote_ident(jc),
                        ctx.quote_ident(parent_alias),
                        ctx.quote_ident(sc),
                    )
                })
                .collect();
            conditions.join(" AND ")
        }
        ResolvedJoin::Computed {
            function_name,
            function_schema,
            ..
        } => {
            // Computed relationships use function call
            let fn_ref = ctx.qualified_table(function_schema, function_name);
            format!("TRUE /* computed via {fn_ref} */")
        }
    }
}

/// Determine if a join represents a to-one relationship.
fn is_to_one_relationship(join: &ResolvedJoin) -> bool {
    match join {
        ResolvedJoin::Direct { cardinality, .. } => {
            matches!(cardinality, Cardinality::M2O | Cardinality::O2O)
        }
        ResolvedJoin::Junction { .. } => false, // M2M is always to-many
        ResolvedJoin::Computed { cardinality, .. } => {
            matches!(cardinality, Cardinality::M2O | Cardinality::O2O)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::QualifiedIdentifier;
    use crate::dialect::POSTGRES;
    use crate::plan::types::{
        ReadPlan, ResolvedColumn, ResolvedRange, ResolvedSelect, ResolvedTableInfo,
    };
    use crate::preferences::Preferences;

    fn make_simple_read_plan() -> ReadPlan {
        ReadPlan {
            target: QualifiedIdentifier::new("public", "users"),
            table_info: ResolvedTableInfo {
                is_view: false,
                insertable: true,
                updatable: true,
                deletable: true,
                primary_key_columns: vec!["id".to_string()],
            },
            select: vec![
                ResolvedSelect::Column(ResolvedColumn {
                    name: "id".to_string(),
                    alias: None,
                    json_path: vec![],
                    cast: None,
                    data_type: "integer".to_string(),
                    nullable: false,
                }),
                ResolvedSelect::Column(ResolvedColumn {
                    name: "name".to_string(),
                    alias: None,
                    json_path: vec![],
                    cast: None,
                    data_type: "text".to_string(),
                    nullable: true,
                }),
            ],
            embeds: vec![],
            filters: vec![],
            order: vec![],
            range: ResolvedRange {
                limit: Some(10),
                offset: None,
                cursor: None,
                cursor_column: None,
            },
            logic_filters: vec![],
            aggregates: vec![],
            count: None,
            preferences: Preferences::default(),
        }
    }

    #[test]
    fn test_simple_read() {
        let plan = make_simple_read_plan();
        let mut ctx = RenderContext::new(&POSTGRES);
        let sql = render_read(&plan, &mut ctx).unwrap();

        assert!(sql.contains("SELECT"));
        assert!(sql.contains("\"users\".\"id\""));
        assert!(sql.contains("\"users\".\"name\""));
        assert!(sql.contains("FROM \"public\".\"users\" AS \"users\""));
        assert!(sql.contains("LIMIT 10"));
    }

    #[test]
    fn test_self_join_embed_uses_distinct_alias_and_inner_count_matches() {
        let mut plan = make_simple_read_plan();
        plan.target = QualifiedIdentifier::new("public", "folders");
        let child = ReadPlan {
            target: QualifiedIdentifier::new("public", "folders"),
            ..make_simple_read_plan()
        };
        plan.embeds.push(EmbeddedResource {
            name: "folders".into(),
            alias: Some("children".into()),
            join: ResolvedJoin::Direct {
                source_columns: vec!["id".into()],
                target_columns: vec!["parent_id".into()],
                target_table: QualifiedIdentifier::new("public", "folders"),
                cardinality: Cardinality::O2M,
            },
            join_type: Some(JoinType::Inner),
            plan: child,
            is_spread: false,
        });

        let mut ctx = RenderContext::new(&POSTGRES);
        let sql = render_read(&plan, &mut ctx).unwrap();
        // Child subquery must not reuse the outer `"folders"` alias.
        assert!(!sql.contains("\"folders\".\"parent_id\" = \"folders\".\"id\""), "{sql}");
        assert!(sql.contains("\"parent_id\" = \"folders\".\"id\""), "{sql}");

        let mut count_ctx = RenderContext::new(&POSTGRES);
        let count_sql = render_read_count_source(&plan, &mut count_ctx).unwrap();
        assert!(count_sql.contains("EXISTS ("), "{count_sql}");
    }
}
