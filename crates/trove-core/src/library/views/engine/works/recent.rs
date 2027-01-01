//! Index the built-in Recent Imports query at one verified SQLite Item version.
//! Only the normal page hydrator reads full facts, titles and representations.
use super::super::{
    AppViewEngine, CachedViewIndex, MAX_INCREMENTAL_SUMMARY_PAGES, MAX_INCREMENTAL_TOUCHED_ITEMS,
    SharedViewProjectionCache,
};
use super::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AppViewQuery, FILE_TYPE, IMPORT_PATHS, ImportTimes,
    IndexedRow, IndexedRowTarget, ItemReadVersion, MEDIA_ROLE, ProjectedWorkFact,
    WORK_ARTIFACT_RELATION, WORK_TYPE, WorkEvalView, build_work_sort_and_groups,
    civil_days_to_midnight_ms, format_day_in_tz, is_work_non_content_role, resolve_group_tz,
};
use crate::library::{
    ItemChangeSummary, ItemSpaceKey,
    views::{compiler::item_error, engine::canonical_applied_version_key},
};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use uuid::Uuid;
use weft_core::ConnectError;
use weft_storage::{
    Store,
    items::{ItemError, ItemResult, indexed_property_paths_in, space_exists_in},
    sea_orm::{
        ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, QueryResult,
        TransactionTrait,
        sea_query::{Expr, ExprTrait, Func, IntoTableRef, Order, Query, SelectStatement},
    },
};

const PREFIX_BUDGET: usize = 8192;
const SQL_BATCH: usize = 512;

// One immutable snapshot per session. These facts cannot satisfy general Work queries.
pub(in crate::library::views::engine) struct RecentFacts {
    space: ItemSpaceKey,
    version: ItemReadVersion,
    applied: Vec<(u64, u32)>,
    times: HashMap<Uuid, ImportTimes>,
}

fn publish(
    cache: &SharedViewProjectionCache,
    observed: Option<&Arc<RecentFacts>>,
    next: Arc<RecentFacts>,
    updated: Option<u64>,
) {
    let mut inner = cache.0.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(current) = &inner.recent {
        // Only compare heads within a single history. Across spaces or epochs,
        // replace only the exact snapshot observed before opening the reader.
        let same_history =
            current.space == next.space && current.version.epoch == next.version.epoch;
        let unchanged = observed.is_some_and(|base| Arc::ptr_eq(base, current));
        if same_history {
            if current.version.change_head > next.version.change_head
                || (current.version == next.version
                    && (!unchanged || current.applied == next.applied))
            {
                return;
            }
        } else if !unchanged {
            return;
        }
    }
    let previous = inner.recent.replace(next);
    if let Some(count) = updated {
        inner.stats.incremental_updates += 1;
        inner.stats.incremental_entities_updated += count;
        inner.stats.last_incremental_entities_updated = count;
    }
    drop(inner);
    drop(previous);
}

pub(in crate::library::views::engine) async fn index(
    engine: &AppViewEngine<'_>,
    query: &AppViewQuery,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    applied_key: &[(u64, u32)],
    first_page: Option<usize>,
) -> Result<Option<CachedViewIndex>, ConnectError> {
    let Some(owner) = engine.library.local_owner() else {
        return Ok(None);
    };
    let tz = resolve_group_tz(query)?;
    let observed = engine
        .projections
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .recent
        .clone();
    let base = observed
        .as_ref()
        .filter(|f| f.space == *space && f.version.epoch == version.epoch);
    if let Some(base) = base
        && base.version == *version
        && base.applied == applied_key
    {
        return Ok(Some(rows(query, &tz, &base.times, None)));
    }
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
    if base.is_none()
        && let Some(limit) = first_page
    {
        let (tx, _) = checked_reader(&read, space, version, applied_key)
            .await
            .map_err(item_error)?;
        let prefix = read_prefix(&tx, space, query, &tz, PREFIX_BUDGET, limit)
            .await
            .map_err(item_error)?;
        tx.commit()
            .await
            .map_err(ItemError::from)
            .map_err(item_error)?;
        if prefix.is_some() {
            return Ok(prefix);
        }
    }
    let delta = if let Some(base) = base
        && base.version.change_head < version.change_head
    {
        engine
            .library
            .change_summary_since(
                &base.version,
                version,
                MAX_INCREMENTAL_SUMMARY_PAGES,
                MAX_INCREMENTAL_TOUCHED_ITEMS,
            )
            .await?
            .map(|summary| (base.as_ref(), summary))
    } else {
        None
    };
    let (times, updated) = read_imports(&read, space, version, applied_key, delta)
        .await
        .map_err(item_error)?;
    let facts = Arc::new(RecentFacts {
        space: space.clone(),
        version: version.clone(),
        applied: applied_key.to_vec(),
        times,
    });
    publish(
        &engine.projections,
        observed.as_ref(),
        Arc::clone(&facts),
        updated,
    );
    Ok(Some(rows(query, &tz, &facts.times, None)))
}

fn rows(
    query: &AppViewQuery,
    tz: &jiff::tz::TimeZone,
    times: &HashMap<Uuid, ImportTimes>,
    after: Option<&str>,
) -> CachedViewIndex {
    let mut rows = Vec::with_capacity(times.len());
    for (work_id, imports) in times {
        let latest_import_ms = imports.resolve_latest_import_ms(tz);
        let import_day = latest_import_ms.and_then(|ms| format_day_in_tz(ms, tz));
        if after.is_some_and(|day| import_day.as_deref() <= Some(day)) {
            continue;
        }
        // Only the ID and import fields participate in this exact query. Never
        // install this temporary sort input in the incremental projection.
        let fact = ProjectedWorkFact {
            work_id: work_id.to_string(),
            ..Default::default()
        };
        let view = WorkEvalView {
            fact: &fact,
            latest_import_ms,
            import_day,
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
    CachedViewIndex::from_rows(rows)
}

fn dated_parents(space_id: i64, path: i64, budget: usize) -> SelectStatement {
    Query::select()
        .column(("t", "time_key"))
        .column(("e", "parent_key"))
        .from_as("weft_item_eav_date", "t")
        .cross_join("weft_item_edge".into_table_ref().alias("e"))
        .and_where(Expr::col(("t", "space_id")).eq(space_id))
        .and_where(Expr::col(("t", "owner_kind")).eq(0))
        .and_where(Expr::col(("t", "path_id")).eq(path))
        .and_where(Expr::col(("e", "space_id")).eq(space_id))
        .and_where(Expr::col(("e", "child_key")).equals(("t", "owner_key")))
        .and_where(Expr::col(("e", "alive")).eq(true))
        .and_where(Expr::col(("e", "relation_id")).eq(name_id(space_id, WORK_ARTIFACT_RELATION)))
        .order_by(("t", "time_key"), Order::Desc)
        .limit(budget as u64 + 1)
        .take()
}

// Every effective scalar date has a matching date-index entry and live edge.
// Extra entries (arrays, invalid witnesses, ignored roles) can only widen the
// candidate set or raise the cutoff. Re-evaluate every candidate in full.
async fn read_prefix(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    query: &AppViewQuery,
    tz: &jiff::tz::TimeZone,
    budget: usize,
    limit: usize,
) -> ItemResult<Option<CachedViewIndex>> {
    let Some(sid) = space_exists_in(tx, space).await? else {
        return Ok(None);
    };
    let count = Query::select()
        .expr_as(Expr::col("local_id").count(), "n")
        .from_subquery(live_works(sid), "works")
        .take();
    let total: i64 = tx
        .query_one(&count)
        .await?
        .ok_or(ItemError::Schema)?
        .try_get("", "n")?;
    if total <= budget as i64 {
        return Ok(None);
    }
    let Some(paths) = indexed_property_paths_in(tx, space, &IMPORT_PATHS).await? else {
        return Ok(None);
    };
    // Shanghai has no clock transitions after 2000. The first omitted key
    // bounds its entire tail. Exclude its whole local day, including all ties.
    let mut cutoff = "2000-01-01".to_owned();
    let mut candidates = HashSet::new();
    for (i, path) in paths.into_iter().enumerate() {
        let Some(path) = path else { continue };
        for (offset, row) in tx
            .query_all(&dated_parents(sid, path, budget))
            .await?
            .into_iter()
            .enumerate()
        {
            if offset == budget {
                let key: i64 = row.try_get("", "time_key")?;
                let ms = if i % 2 == 0 {
                    Some(key)
                } else {
                    civil_days_to_midnight_ms(key, tz)
                };
                let Some(day) = ms.and_then(|ms| format_day_in_tz(ms, tz)) else {
                    return Ok(None);
                };
                cutoff = Ord::max(cutoff, day);
            } else {
                candidates.insert(row.try_get::<i64>("", "parent_key")?);
            }
        }
    }
    let mut times = HashMap::new();
    let keys = candidates.into_iter().collect::<Vec<_>>();
    for batch in keys.chunks(SQL_BATCH) {
        let mut query = live_works(sid);
        query.and_where(Expr::col(("t", "owner_key")).is_in(batch.iter().copied()));
        let mut works = load_works(tx, query).await?;
        let artifacts = read_artifacts(tx, sid, &works).await?;
        include_artifacts(&mut works, artifacts)?;
        times.extend(works.into_values());
    }
    let mut index = rows(query, tz, &times, Some(&cutoff));
    if index.rows.len() <= limit {
        return Ok(None);
    }
    index.total_rows = total as u64;
    Ok(Some(index))
}

async fn read_imports(
    read: &DatabaseConnection,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    applied_key: &[(u64, u32)],
    delta: Option<(&RecentFacts, ItemChangeSummary)>,
) -> ItemResult<(HashMap<Uuid, ImportTimes>, Option<u64>)> {
    let (tx, has_items) = checked_reader(read, space, version, applied_key).await?;
    let Some(space_id) = space_exists_in(&tx, space).await? else {
        if has_items {
            return Err(ItemError::Schema);
        }
        tx.commit().await?;
        return Ok((HashMap::new(), None));
    };

    let patch = if let Some((base, summary)) = delta {
        let changed = summary
            .touched_item_ids
            .union(&summary.edge_endpoint_ids)
            .map(|id| Uuid::parse_str(id).map_err(|_| ItemError::Schema))
            .collect::<ItemResult<Vec<_>>>()?;
        affected_ids(&tx, space_id, changed)
            .await?
            .map(|ids| (base, ids))
    } else {
        None
    };
    let Some((base, ids)) = patch else {
        let mut works = read_works(&tx, space_id, None).await?;
        if works.len() <= SQL_BATCH {
            let artifacts = read_artifacts(&tx, space_id, &works).await?;
            tx.commit().await?;
            include_artifacts(&mut works, artifacts)?;
        } else {
            // Release the first connection before acquiring any more. Split
            // the covering relation index at a live Work key, not at a row
            // offset: fan-out and missing edges must never split a Work.
            tx.commit().await?;
            let mut keys: Vec<_> = works.keys().copied().collect();
            let middle = keys.len() / 2;
            let pivot = *keys.select_nth_unstable(middle).1;
            let partition = |lower: bool| async move {
                let (tx, _) = checked_reader(read, space, version, applied_key).await?;
                let key = Expr::col(("wa", "parent_key"));
                let mut query = live_artifacts(space_id);
                query.and_where(if lower { key.lt(pivot) } else { key.gte(pivot) });
                let rows = tx.query_all(&query).await?;
                tx.commit().await?;
                Ok::<_, ItemError>(rows)
            };
            // Drain both reads on failure and publish only a complete version.
            let (left, right) = futures::join!(partition(true), partition(false));
            include_artifacts(&mut works, left?)?;
            include_artifacts(&mut works, right?)?;
        }
        return Ok((works.into_values().collect(), None));
    };
    let mut batches = Vec::new();
    for batch in ids.chunks(SQL_BATCH) {
        let works = read_works(&tx, space_id, Some(batch)).await?;
        let artifacts = read_artifacts(&tx, space_id, &works).await?;
        batches.push((works, artifacts));
    }
    tx.commit().await?;
    let mut fresh = HashMap::new();
    for (mut works, artifacts) in batches {
        include_artifacts(&mut works, artifacts)?;
        fresh.extend(works.into_values());
    }
    let mut times = base.times.clone();
    // Count live recomputations and actual removals, never non-Work endpoints.
    let mut count = fresh.len() as u64;
    for id in ids {
        if !fresh.contains_key(&id) && times.remove(&id).is_some() {
            count += 1;
        }
    }
    times.extend(fresh);
    Ok((times, Some(count)))
}

fn local_keys(space_id: i64, ids: &[Uuid]) -> SelectStatement {
    Query::select()
        .column("local_id")
        .from("weft_item")
        .and_where(Expr::col("space_id").eq(space_id))
        .and_where(Expr::col("item_id").is_in(ids.iter().map(|id| id.as_bytes().to_vec())))
        .take()
}

fn parents(space_id: i64, relation: &'static str, ids: &[Uuid]) -> SelectStatement {
    Query::select()
        .distinct()
        .column(("p", "item_id"))
        .from_as("weft_item_edge", "e")
        .cross_join("weft_item".into_table_ref().alias("p"))
        .and_where(Expr::col(("e", "space_id")).eq(space_id))
        .and_where(Expr::col(("e", "relation_id")).eq(name_id(space_id, relation)))
        .and_where(Expr::col(("e", "alive")).eq(true))
        .and_where(Expr::col(("e", "child_key")).in_subquery(local_keys(space_id, ids)))
        .and_where(Expr::col(("p", "local_id")).equals(("e", "parent_key")))
        .and_where(Expr::col(("p", "space_id")).eq(space_id))
        .limit(MAX_INCREMENTAL_TOUCHED_ITEMS as u64 + 1)
        .take()
}

// Deleted edges already contribute both endpoints. Follow surviving incoming
// edges without filtering either item's current type or liveness: deleting a
// File or removing its type can invalidate the last witness of an Artifact.
async fn affected_ids(
    tx: &DatabaseTransaction,
    space_id: i64,
    changed: Vec<Uuid>,
) -> ItemResult<Option<Vec<Uuid>>> {
    let mut candidates = HashSet::<Uuid>::from_iter(changed.iter().copied());
    let mut children = changed;
    for relation in [ARTIFACT_FILE_RELATION, WORK_ARTIFACT_RELATION] {
        for batch in children.chunks(SQL_BATCH) {
            for row in tx.query_all(&parents(space_id, relation, batch)).await? {
                let bytes: Vec<u8> = row.try_get("", "item_id")?;
                candidates.insert(Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?);
                if candidates.len() > MAX_INCREMENTAL_TOUCHED_ITEMS {
                    return Ok(None);
                }
            }
        }
        children = candidates.iter().copied().collect();
    }
    Ok(Some(children))
}

type LocalWorks = HashMap<i64, (Uuid, ImportTimes)>;

async fn checked_reader(
    read: &DatabaseConnection,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    applied_key: &[(u64, u32)],
) -> ItemResult<(DatabaseTransaction, bool)> {
    let tx = read.begin().await?;
    let state = Store::item_state_in_transaction(&tx, space).await?;
    if ItemReadVersion::from(&state) != *version
        || canonical_applied_version_key(&state.applied_version) != applied_key
    {
        return Err(ItemError::StaleVersion);
    }
    Ok((tx, state.item_count != 0))
}

async fn read_works(
    tx: &DatabaseTransaction,
    space_id: i64,
    ids: Option<&[Uuid]>,
) -> ItemResult<LocalWorks> {
    let mut work_query = live_works(space_id);
    if let Some(ids) = ids {
        work_query.and_where(Expr::col(("t", "owner_key")).in_subquery(local_keys(space_id, ids)));
    }
    load_works(tx, work_query).await
}

async fn load_works(
    tx: &DatabaseTransaction,
    work_query: SelectStatement,
) -> ItemResult<LocalWorks> {
    let works = tx.query_all(&work_query).await?;
    let mut times = LocalWorks::with_capacity(works.len());
    for row in works {
        let bytes: Vec<u8> = row.try_get("", "item_id")?;
        let id = Uuid::from_slice(&bytes).map_err(|_| ItemError::Schema)?;
        times.insert(row.try_get("", "local_id")?, (id, ImportTimes::default()));
    }
    Ok(times)
}

async fn read_artifacts(
    tx: &DatabaseTransaction,
    space_id: i64,
    works: &LocalWorks,
) -> ItemResult<Vec<QueryResult>> {
    if works.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = live_artifacts(space_id);
    query.and_where(Expr::col(("wa", "parent_key")).is_in(works.keys().copied()));
    Ok(tx.query_all(&query).await?)
}

fn include_artifacts(times: &mut LocalWorks, artifacts: Vec<QueryResult>) -> ItemResult<()> {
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
    Ok(())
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
    async fn recent_imports_prefix_matches_full_pages_across_the_cutoff() {
        use crate::library::{
            ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
            views::{
                engine::{ViewAnchor, ViewQueryRequest},
                presets,
            },
        };
        use weft_core::service::Owner;
        let dir = tempfile::tempdir().unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            dir.path().join("prefix.db").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "prefix");

        let spec = presets::app_builtin_views()
            .into_iter()
            .find(|v| v.id == "recent_imports")
            .unwrap()
            .spec;
        let create =
            |id: &str, kind: &str, properties, file: Option<ItemFile>| ItemMutation::Create {
                temp_id: id.into(),
                title: id.into(),
                types: vec![kind.into()],
                properties,

                kind: if file.is_some() {
                    ItemContentKind::File
                } else {
                    ItemContentKind::Metadata
                },
                file,
            };
        let link = |from: &str, to: &str, relation: &str| ItemMutation::Link {
            temp_id: format!("{from}-{to}"),
            parent: ItemRef::Temp(from.into()),
            child: ItemRef::Temp(to.into()),
            relation: relation.into(),
            types: vec![],
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        };
        let mut seed = vec![create(
            "file",
            FILE_TYPE,
            Default::default(),
            Some(ItemFile {
                hash: "a".repeat(64),
                size: 1,
                media_type: "image/jpeg".into(),
            }),
        )];
        let day = 20000_i64;
        let midnight = day * 86_400_000 - 8 * 3_600_000;
        let [latest, civil, first, first_day] = IMPORT_PATHS;
        // Five latest instants, with the fourth and fifth tied at the cutoff.
        // First-import and civil values must also participate in admission.
        for (i, properties) in [
            serde_json::json!({latest:midnight+1, civil:day+2}),
            serde_json::json!({latest:midnight, first:midnight+10}),
            serde_json::json!({civil:day, first:midnight+20}),
            serde_json::json!({first_day:day+1}),
            serde_json::json!({first:midnight}),
            serde_json::json!({latest:midnight-1}),
            serde_json::json!({latest:midnight-1}),
            serde_json::json!({latest:midnight+30, MEDIA_ROLE:"cover"}),
            serde_json::json!({first:i64::MAX}),
            serde_json::json!({first_day:[day+4, day-5]}),
        ]
        .into_iter()
        .enumerate()
        {
            let w = format!("w{i}");
            let a = format!("a{i}");
            seed.push(create(&w, WORK_TYPE, Default::default(), None));
            seed.push(create(
                &a,
                ARTIFACT_TYPE,
                serde_json::from_value(properties).unwrap(),
                None,
            ));
            seed.push(link(&w, &a, WORK_ARTIFACT_RELATION));
            seed.push(link(&a, "file", ARTIFACT_FILE_RELATION));
        }
        library
            .apply(Uuid::now_v7().to_string(), None, seed)
            .await
            .unwrap();
        let space = library.space();
        let read = owner
            .storage(|store| Box::pin(async move { Ok(store.read_connection().clone()) }))
            .await
            .unwrap();
        let tz = resolve_group_tz(&spec.query).unwrap();
        let tx = read.begin().await.unwrap();
        assert!(
            read_prefix(&tx, &space, &spec.query, &tz, 4, 1)
                .await
                .unwrap()
                .is_none()
        );
        tx.commit().await.unwrap();

        // Permit malformed multi-valued dates while exercising real projection writes.
        use weft_storage::items::{
            ItemPropertyDefinition, ItemSchemaCardinality, ItemSchemaValueType,
            PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
        };
        let definitions = IMPORT_PATHS.map(|name| {
            let definition = ItemPropertyDefinition {
                name: name.into(),
                value_index: true,
                value_type: ItemSchemaValueType::Any,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            };
            create(
                name,
                PROPERTY_SCHEMA_TYPE,
                [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(definition).unwrap(),
                )]
                .into(),
                None,
            )
        });
        library
            .apply(Uuid::now_v7().to_string(), None, definitions.into())
            .await
            .unwrap();
        let state = library.state().await.unwrap();
        let version = ItemReadVersion::from(&state);
        let applied = canonical_applied_version_key(&state.applied_version);
        let (tx, _) = checked_reader(&read, &space, &version, &applied)
            .await
            .unwrap();
        let prefix = Arc::new(
            read_prefix(&tx, &space, &spec.query, &tz, 4, 1)
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!((prefix.rows.len(), prefix.total_rows), (5, 10));
        assert!(
            read_prefix(&tx, &space, &spec.query, &tz, 4, 5)
                .await
                .unwrap()
                .is_none()
        );
        tx.commit().await.unwrap();
        drop(read);

        let reference = Library::local(owner.clone(), "prefix");
        let full = reference.view_engine();
        let request = |cursor| ViewQueryRequest {
            limit: 1,
            cursor,
            ..Default::default()
        };
        let first = full.query_spec(&spec, request(None)).await.unwrap();
        let key = super::super::super::ViewIndexCacheKey {
            space,
            epoch: version.epoch,
            change_head: version.change_head,
            applied_version: applied,
            query_digest: first.query_digest.clone(),
            seed_digest: first.seed_digest.clone(),
        };
        let engine = library.view_engine();
        engine.cache.insert(key.clone(), prefix.clone());
        let mut cursor = None;
        for i in 0..10 {
            let req = request(cursor);
            let page = engine.query_spec(&spec, req.clone()).await.unwrap();
            assert_eq!(page, full.query_spec(&spec, req).await.unwrap());
            if i == 2 {
                assert_eq!(page.sections[0].total_items, 4);
                assert!(page.sections[0].continued_from_previous);
                let prev = request(page.prev_cursor.clone());
                assert_eq!(
                    engine.query_spec(&spec, prev.clone()).await.unwrap(),
                    full.query_spec(&spec, prev).await.unwrap()
                );
            }
            assert_eq!(
                engine.projections.0.lock().unwrap().recent.is_some(),
                i >= 4
            );
            assert_eq!(engine.cache.get(&key).unwrap().complete(), i >= 4);
            cursor = page.next_cursor;
        }
        assert!(cursor.is_none());
        engine.cache.insert(key.clone(), prefix.clone());
        assert!(engine.cache.get(&key).unwrap().complete());
        let anchored = Library::local(owner.clone(), "prefix");
        let other = anchored.view_engine();
        other.cache.insert(key.clone(), prefix);
        let req = ViewQueryRequest {
            anchor: Some(ViewAnchor {
                row_id: Uuid::nil().to_string(),
                last_known_keys: None,
            }),
            ..request(None)
        };
        assert_eq!(
            other.query_spec(&spec, req.clone()).await.unwrap(),
            full.query_spec(&spec, req).await.unwrap()
        );
        assert!(other.cache.get(&key).unwrap().complete());
        drop((library, reference, anchored));
        owner.close().await.unwrap();
    }

    #[test]
    fn recent_imports_ignores_out_of_range_civil_dates() {
        let tz = jiff::tz::TimeZone::get("Asia/Shanghai").unwrap();
        for day in [i64::MIN, i64::MAX] {
            let mut times = ImportTimes::default();
            times.include([None, Some(day), None, None]);
            times.include([Some(42), None, None, None]);
            assert_eq!(times.resolve_latest_import_ms(&tz), Some(42));
        }
    }

    #[test]
    fn recent_imports_rejects_late_and_duplicate_publications() {
        let cache = SharedViewProjectionCache::new();
        let snapshot = |epoch: &str, change_head| {
            Arc::new(RecentFacts {
                space: ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "recent".into(),
                },
                version: ItemReadVersion {
                    epoch: epoch.into(),
                    change_head,
                },
                applied: vec![],
                times: HashMap::new(),
            })
        };
        let base = snapshot("first", 1);
        publish(&cache, None, base.clone(), None);
        let latest = snapshot("first", 3);
        publish(&cache, Some(&base), latest.clone(), Some(2));
        publish(&cache, Some(&base), snapshot("first", 2), Some(1));
        publish(&cache, Some(&base), snapshot("first", 3), Some(2));
        assert!(Arc::ptr_eq(
            cache.0.lock().unwrap().recent.as_ref().unwrap(),
            &latest
        ));

        let reset = snapshot("next", 1);
        publish(&cache, Some(&latest), reset.clone(), None);
        publish(&cache, Some(&latest), snapshot("first", 4), Some(1));
        assert!(Arc::ptr_eq(
            cache.0.lock().unwrap().recent.as_ref().unwrap(),
            &reset
        ));
        let stats = cache.stats();
        assert_eq!(stats.incremental_updates, 1);
        assert_eq!(stats.incremental_entities_updated, 2);
        assert_eq!(stats.work_projections, 0);
    }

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
            read_imports(read, &space, &version, &[(1, 1)], None).await,
            Err(ItemError::StaleVersion)
        ));
        for (query, edge_lookup) in [
            (dated_parents(1, 1, 3), false),
            (live_works(1), false),
            (live_artifacts(1), true),
            (parents(1, ARTIFACT_FILE_RELATION, &[Uuid::nil()]), false),
        ] {
            let (sql, values) = ExplainStatement::new()
                .statement(query)
                .query_plan()
                .build(SqliteQueryBuilder);
            let date_scan = sql.contains("weft_item_eav_date");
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
            if date_scan {
                for name in ["weft_item_eav_date_order", "weft_item_parents"] {
                    assert!(
                        plan.iter()
                            .any(|step| step.contains(&format!("COVERING INDEX {name}"))),
                        "{plan:?}"
                    );
                }
                assert!(
                    !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                    "{plan:?}"
                );
            }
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
