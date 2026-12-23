//! Index the built-in Recent Imports query from one SQLite WAL snapshot.
//! Only the normal page hydrator reads full facts, titles and representations.
use super::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AppViewQuery, FILE_TYPE, IMPORT_PATHS, ImportTimes,
    IndexedRow, IndexedRowTarget, ItemReadVersion, MEDIA_ROLE, ProjectedWorkFact,
    WORK_ARTIFACT_RELATION, WORK_TYPE, WorkEvalView, build_work_sort_and_groups, format_day_in_tz,
    is_work_non_content_role, resolve_group_tz,
};
use crate::library::{
    ItemSpaceKey,
    views::{compiler::item_error, engine::canonical_applied_version_key},
};
use serde_json::Value;
use std::collections::HashMap;
use weft_core::{ConnectError, service::Owner};
use weft_storage::{
    Store,
    items::{ItemError, ItemResult, space_exists_in},
    sea_orm::{
        ConnectionTrait, DatabaseConnection, DbBackend, TransactionTrait,
        sea_query::{Expr, ExprTrait, Func, IntoTableRef, Query, SelectStatement},
    },
};

pub(in crate::library::views::engine) async fn index(
    owner: &Owner,
    query: &AppViewQuery,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    applied_key: &[(u64, u32)],
) -> Result<Option<Vec<IndexedRow>>, ConnectError> {
    let read = owner
        .storage(|store| {
            Box::pin(async move {
                let read = store.read_connection();
                Ok::<_, ConnectError>(
                    (!std::ptr::eq(read, store.connection())
                        && read.get_database_backend() == DbBackend::Sqlite)
                        .then(|| read.clone()),
                )
            })
        })
        .await?;
    let Some(read) = read else {
        return Ok(None);
    };
    let times = read_imports(&read, space, version, applied_key)
        .await
        .map_err(item_error)?;
    let tz = resolve_group_tz(query)?;
    let mut rows = Vec::with_capacity(times.len());
    for (work_id, imports) in times.into_values() {
        // Only the ID and import fields participate in this exact query. Never
        // install this temporary sort input in the incremental projection.
        let fact = ProjectedWorkFact {
            work_id,
            ..Default::default()
        };
        let latest_import_ms = imports.resolve_latest_import_ms(&tz);
        let view = WorkEvalView {
            fact: &fact,
            latest_import_ms,
            import_day: latest_import_ms.and_then(|ms| format_day_in_tz(ms, &tz)),
            published_at_ms: None,
            content_created_ms: None,
        };
        let (group_segments, sort_keys) = build_work_sort_and_groups(&view, query);
        rows.push(IndexedRow {
            row_id: fact.work_id,
            target: IndexedRowTarget::Work,
            group_segments,
            sort_keys,
        });
    }
    Ok(Some(rows))
}

async fn read_imports(
    read: &DatabaseConnection,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    applied_key: &[(u64, u32)],
) -> ItemResult<HashMap<i64, (String, ImportTimes)>> {
    let tx = read.begin().await?;
    let state = Store::item_state_in_transaction(&tx, space).await?;
    if ItemReadVersion::from(&state) != *version
        || canonical_applied_version_key(&state.applied_version) != applied_key
    {
        return Err(ItemError::StaleVersion);
    }
    let Some(space_id) = space_exists_in(&tx, space).await? else {
        if state.item_count != 0 {
            return Err(ItemError::Schema);
        }
        tx.commit().await?;
        return Ok(HashMap::new());
    };

    let works = tx.query_all(&live_works(space_id)).await?;
    let mut times = HashMap::with_capacity(works.len());
    for row in works {
        let bytes: Vec<u8> = row.try_get("", "item_id")?;
        let id = uuid::Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
        times.insert(
            row.try_get("", "local_id")?,
            (id.to_string(), ImportTimes::default()),
        );
    }
    let artifacts = tx.query_all(&live_artifacts(space_id)).await?;
    tx.commit().await?;

    for row in artifacts {
        // An edge can outlive its parent. Membership also checks the live Work type.
        let key: i64 = row.try_get("", "parent_key")?;
        let Some((_, imports)) = times.get_mut(&key) else {
            continue;
        };
        let raw: String = row.try_get("", "facts")?;
        let [role, latest, latest_day, first, first_day]: [Value; 5] =
            serde_json::from_str(&raw).map_err(|_| ItemError::Schema)?;
        if !is_work_non_content_role(role.as_str()) {
            imports.include([latest, latest_day, first, first_day].map(|v| v.as_i64()));
        }
    }
    Ok(times)
}

// The Item projection uses space-local dictionary IDs for both types and relations.
fn name_id(space_id: i64, name: &'static str) -> Expr {
    let query = Query::select()
        .column("name_id")
        .from("weft_item_name")
        .and_where(Expr::col("space_id").eq(space_id))
        .and_where(Expr::col("name").eq(name))
        .take();
    Expr::SubQuery(None, Box::new(query.into()))
}

fn typed_items(space_id: i64, item_type: &'static str) -> SelectStatement {
    const ITEM_OWNER_KIND: i64 = 0;
    Query::select()
        .from_as("weft_item_type", "t")
        .and_where(Expr::col(("t", "space_id")).eq(space_id))
        .and_where(Expr::col(("t", "owner_kind")).eq(ITEM_OWNER_KIND))
        .and_where(Expr::col(("t", "type_id")).eq(name_id(space_id, item_type)))
        .take()
}

fn live_works(space_id: i64) -> SelectStatement {
    typed_items(space_id, WORK_TYPE)
        .column(("w", "local_id"))
        .column(("w", "item_id"))
        .cross_join("weft_item".into_table_ref().alias("w"))
        .and_where(Expr::col(("w", "local_id")).equals(("t", "owner_key")))
        .and_where(Expr::col(("w", "space_id")).eq(space_id))
        .and_where(Expr::col(("w", "alive")).eq(true))
        .take()
}

// Drive SQLite from the covering relation index, then look up each endpoint
// by its local primary key. The nested witness stops at the first live File.
fn live_targets(
    space_id: i64,
    edge: &'static str,
    relation: &'static str,
    item: &'static str,
    item_type: &'static str,
) -> SelectStatement {
    let typed = typed_items(space_id, item_type)
        .expr(Expr::val(1))
        .and_where(Expr::col(("t", "owner_key")).equals((item, "local_id")))
        .take();
    Query::select()
        .from_as("weft_item_edge", edge)
        .cross_join("weft_item".into_table_ref().alias(item))
        .and_where(Expr::col((edge, "space_id")).eq(space_id))
        .and_where(Expr::col((edge, "relation_id")).eq(name_id(space_id, relation)))
        .and_where(Expr::col((edge, "alive")).eq(true))
        .and_where(Expr::col((item, "local_id")).equals((edge, "child_key")))
        .and_where(Expr::col((item, "space_id")).eq(space_id))
        .and_where(Expr::col((item, "alive")).eq(true))
        .and_where(Expr::exists(typed))
        .take()
}

fn live_artifacts(space_id: i64) -> SelectStatement {
    let witness = live_targets(space_id, "af", ARTIFACT_FILE_RELATION, "f", FILE_TYPE)
        .expr(Expr::val(1))
        .and_where(Expr::col(("af", "parent_key")).equals(("a", "local_id")))
        .and_where(Expr::col(("f", "kind")).eq("file"))
        .and_where(Expr::col(("f", "file_hash")).is_not_null())
        .and_where(Expr::col(("f", "file_size")).gte(0_i64))
        .and_where(Expr::col(("f", "media_type")).is_not_null())
        .take();
    // Multi-path extraction keeps JSON types intact, including booleans vs
    // integers, without pulling the full Artifact property map into memory.
    let mut facts = Func::cust("json_extract").arg(Expr::col(("a", "properties")));
    for key in std::iter::once(MEDIA_ROLE).chain(IMPORT_PATHS) {
        facts = facts.arg(format!("$.\"{key}\""));
    }
    live_targets(space_id, "wa", WORK_ARTIFACT_RELATION, "a", ARTIFACT_TYPE)
        .column(("wa", "parent_key"))
        .expr_as(facts, "facts")
        .and_where(Expr::exists(witness))
        .take()
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_storage::sea_orm::{
        Statement,
        sea_query::{ExplainStatement, SqliteQueryBuilder},
    };

    #[tokio::test]
    async fn recent_imports_uses_indexed_sqlite_lookups_and_checks_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("recent.db").display());
        let store = Store::open(&url).await.unwrap();
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "recent".into(),
        };
        let state = store.item_state(&space).await.unwrap();
        let version = ItemReadVersion::from(&state);
        let read = store.read_connection();
        assert!(!std::ptr::eq(read, store.connection()));
        assert!(matches!(
            read_imports(read, &space, &version, &[(1, 1)]).await,
            Err(ItemError::StaleVersion)
        ));
        for (query, edge_lookup) in [(live_works(1), false), (live_artifacts(1), true)] {
            let (sql, values) = ExplainStatement::new()
                .statement(query)
                .query_plan()
                .build(SqliteQueryBuilder);
            let plan = read
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Sqlite,
                    sql,
                    values.0,
                ))
                .await
                .unwrap()
                .into_iter()
                .map(|row| row.try_get::<String>("", "detail").unwrap())
                .collect::<Vec<_>>();
            assert!(
                plan.iter().all(|step| !step.starts_with("SCAN ")),
                "{plan:?}"
            );
            if edge_lookup {
                assert!(
                    plan.iter().any(|step| step.starts_with("SEARCH af ") && step.contains("parent_key=?")),
                    "{plan:?}"
                );
            }
        }
        store.close().await.unwrap();
    }
}
