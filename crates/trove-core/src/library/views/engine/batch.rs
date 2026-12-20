//! Bounded batch read helpers respecting Weft's 128-owner and 32-path limits,
//! using bounded concurrency and avoiding per-page `COUNT(*)` scans.

use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemProperties, ItemQuery, ItemQueryScope,
    ItemReadVersion, ItemRelationDirection, ItemSummary, Library,
};
use futures::{StreamExt, TryStreamExt, stream};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{
    ConnectError, ErrorCode,
    items::{
        DateRelationStep, FirstRelated, ItemAssertion, ItemAssertionOrder, ItemAssertionRequest,
        ItemAssertionSelection, ItemFirstRelatedRequest, ItemPropertyOwner,
        ItemPropertyReadRequest, ItemSelection, ItemSelectionScope, ReadItemProperties,
        SelectionAssertions,
    },
};

/// Maximum owners per `item_properties` / `item_first_related` batch (Weft storage hard limit).
pub const MAX_PROPERTY_BATCH_OWNERS: usize = 128;
/// Maximum property paths per `item_properties` batch (Weft storage hard limit).
pub const MAX_PROPERTY_BATCH_PATHS: usize = 32;
/// Maximum unit IDs per `item_selection_assertions` batch.
pub const MAX_ASSERTION_BATCH_UNITS: usize = 64;
/// Maximum rows fetched per `item_query` step.
pub const MAX_QUERY_PAGE_LIMIT: u32 = 128;
/// Maximum concurrent in-flight batched read RPCs / storage tasks.
pub const BATCH_READ_CONCURRENCY: usize = 8;

fn is_property_not_indexed_error(err: &ConnectError) -> bool {
    err.code == ErrorCode::FailedPrecondition
        && err
            .message
            .as_deref()
            .is_some_and(|m| m.contains("no enabled value index"))
}

/// Fetch all live visible Items matching `type_id` within `scope` at one pinned
/// `read_version`, hydrating up to 32 properties per batch without per-page `COUNT(*)`.
pub async fn fetch_items_of_type(
    library: &Library,
    scope: &ItemQueryScope,
    type_id: &str,
    extra_predicate: Option<ItemPredicate>,
    paths: &[&str],
    read_version: &ItemReadVersion,
) -> Result<Vec<(ItemSummary, ItemProperties)>, ConnectError> {
    if paths.len() > MAX_PROPERTY_BATCH_PATHS {
        return Err(ConnectError::invalid_argument(
            "property path batch exceeds 32-path limit",
        ));
    }
    let type_predicate: ItemPredicate = ItemFilter {
        types: vec![type_id.into()],
        properties: Vec::new(),
    }
    .into();
    let (predicate, used_extra) = match &extra_predicate {
        Some(extra) => {
            let combined = ItemPredicate::And {
                predicates: vec![type_predicate.clone(), extra.clone()],
            };
            // Defense-in-depth: never let an over-budget SQL pushdown predicate fail a valid
            // query with `InvalidArgument`; fall back cleanly to `type_predicate` + Rust eval.
            let budget_ok = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: combined.clone(),
                order: Vec::new(),
            }
            .normalized()
            .is_ok();
            if budget_ok {
                (combined, true)
            } else {
                (type_predicate.clone(), false)
            }
        }
        None => (type_predicate.clone(), false),
    };

    let summaries = match scan_item_summaries(library, scope, &predicate).await {
        Ok(rows) => rows,
        Err(err) if used_extra && is_property_not_indexed_error(&err) => {
            scan_item_summaries(library, scope, &type_predicate).await?
        }
        Err(err) => return Err(err),
    };

    let state_ver = ItemReadVersion::from(&library.state().await?);
    if state_ver != *read_version {
        return Err(ConnectError::aborted(
            "library version changed during view query",
        ));
    }
    if summaries.is_empty() {
        return Ok(Vec::new());
    }
    if paths.is_empty() {
        return Ok(summaries
            .into_iter()
            .map(|s| (s, ItemProperties::new()))
            .collect());
    }

    let ids: Vec<String> = summaries.iter().map(|s| s.id.clone()).collect();
    let mut props_map = fetch_item_properties_batched(library, &ids, paths, read_version).await?;
    Ok(summaries
        .into_iter()
        .map(|s| {
            let props = props_map.remove(&s.id).unwrap_or_default();
            (s, props)
        })
        .collect())
}

async fn scan_item_summaries(
    library: &Library,
    scope: &ItemQueryScope,
    predicate: &ItemPredicate,
) -> Result<Vec<ItemSummary>, ConnectError> {
    let mut seen = BTreeSet::new();
    let mut summaries = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: scope.clone(),
                    predicate: predicate.clone(),
                    order: Vec::new(),
                },
                after.clone(),
                MAX_QUERY_PAGE_LIMIT,
            )
            .await?;
        for entry in page.entries {
            if entry.item.alive && seen.insert(entry.item.id.clone()) {
                summaries.push(entry.item);
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(summaries)
}

/// Fetch specific live visible Items by ID within `scope` at one pinned `read_version`,
/// hydrating up to 32 properties per batch with bounded concurrency.
pub async fn fetch_items_by_ids(
    library: &Library,
    scope: &ItemQueryScope,
    ids: &[String],
    paths: &[&str],
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, (ItemSummary, ItemProperties)>, ConnectError> {
    if paths.len() > MAX_PROPERTY_BATCH_PATHS {
        return Err(ConnectError::invalid_argument(
            "property path batch exceeds 32-path limit",
        ));
    }
    let unique_ids: Vec<String> = ids
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if unique_ids.is_empty() {
        return Ok(BTreeMap::new());
    }

    let chunks: Vec<Vec<String>> = unique_ids
        .chunks(MAX_PROPERTY_BATCH_OWNERS)
        .map(|c| c.to_vec())
        .collect();

    let chunk_maps: Vec<BTreeMap<String, ItemSummary>> = stream::iter(chunks)
        .map(|chunk| async move {
            let mut local = BTreeMap::new();
            let mut after = String::new();
            loop {
                let page = library
                    .query(
                        ItemQuery {
                            scope: scope.clone(),
                            predicate: ItemPredicate::Ids { ids: chunk.clone() },
                            order: Vec::new(),
                        },
                        after.clone(),
                        MAX_QUERY_PAGE_LIMIT,
                    )
                    .await?;
                for entry in page.entries {
                    if entry.item.alive {
                        local.entry(entry.item.id.clone()).or_insert(entry.item);
                    }
                }
                if !page.has_more || page.through.is_empty() {
                    break;
                }
                after = page.through;
            }
            Ok::<_, ConnectError>(local)
        })
        .buffer_unordered(BATCH_READ_CONCURRENCY)
        .try_collect()
        .await?;

    let mut summaries = BTreeMap::new();
    for map in chunk_maps {
        summaries.extend(map);
    }

    let state_ver = ItemReadVersion::from(&library.state().await?);
    if state_ver != *read_version {
        return Err(ConnectError::aborted(
            "library version changed during page hydration",
        ));
    }
    if summaries.is_empty() {
        return Ok(BTreeMap::new());
    }
    if paths.is_empty() {
        return Ok(summaries
            .into_iter()
            .map(|(id, summary)| (id, (summary, ItemProperties::new())))
            .collect());
    }

    let found_ids: Vec<String> = summaries.keys().cloned().collect();
    let mut props_map =
        fetch_item_properties_batched(library, &found_ids, paths, read_version).await?;
    Ok(summaries
        .into_iter()
        .map(|(id, summary)| {
            let props = props_map.remove(&id).unwrap_or_default();
            (id, (summary, props))
        })
        .collect())
}

/// Filter `ids` down to those live and visible inside `scope` at pinned `read_version`.
/// Supports all `ItemQueryScope` variants (`All`, `Reachable`, `Children`, `Parents`, `Roots`).
pub async fn filter_ids_in_scope(
    library: &Library,
    scope: &ItemQueryScope,
    ids: &[String],
    read_version: &ItemReadVersion,
) -> Result<BTreeSet<String>, ConnectError> {
    let unique_ids: Vec<String> = ids
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if unique_ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let chunks: Vec<Vec<String>> = unique_ids
        .chunks(MAX_PROPERTY_BATCH_OWNERS)
        .map(|c| c.to_vec())
        .collect();

    let chunk_sets: Vec<BTreeSet<String>> = stream::iter(chunks)
        .map(|chunk| async move {
            let mut local = BTreeSet::new();
            let mut after = String::new();
            loop {
                let page = library
                    .query(
                        ItemQuery {
                            scope: scope.clone(),
                            predicate: ItemPredicate::Ids { ids: chunk.clone() },
                            order: Vec::new(),
                        },
                        after.clone(),
                        MAX_QUERY_PAGE_LIMIT,
                    )
                    .await?;
                for entry in page.entries {
                    if entry.item.alive {
                        local.insert(entry.item.id);
                    }
                }
                if !page.has_more || page.through.is_empty() {
                    break;
                }
                after = page.through;
            }
            Ok::<_, ConnectError>(local)
        })
        .buffer_unordered(BATCH_READ_CONCURRENCY)
        .try_collect()
        .await?;

    let mut allowed = BTreeSet::new();
    for set in chunk_sets {
        allowed.extend(set);
    }

    let state_ver = ItemReadVersion::from(&library.state().await?);
    if state_ver != *read_version {
        return Err(ConnectError::aborted(
            "library version changed during scope admission check",
        ));
    }
    Ok(allowed)
}

/// Filter target IDs that were already verified live by `fetch_assertions_batched`
/// down to those visible inside `scope`.
pub async fn filter_live_ids_in_scope(
    library: &Library,
    scope: &ItemQueryScope,
    ids: &[String],
    read_version: &ItemReadVersion,
) -> Result<BTreeSet<String>, ConnectError> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    if *scope == ItemQueryScope::All {
        return Ok(ids.iter().cloned().collect());
    }
    filter_ids_in_scope(library, scope, ids, read_version).await
}

/// Batch-fetch the first live visible related Item per unit along `(relation, direction)`
/// in chunks of `<= 128` units using bounded concurrency (`item_first_related`), avoiding
/// full assertion payload enumeration when only existence or a witness target is needed.
pub async fn fetch_first_related_batched(
    library: &Library,
    unit_ids: &[String],
    relation: &str,
    direction: ItemRelationDirection,
    target_type: Option<&str>,
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, Option<ItemSummary>>, ConnectError> {
    if unit_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let target_predicate = match target_type {
        Some(ty) => ItemFilter {
            types: vec![ty.into()],
            properties: Vec::new(),
        }
        .into(),
        None => ItemPredicate::default(),
    };
    let step = DateRelationStep {
        relation: relation.into(),
        direction,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate,
    };

    let chunks: Vec<Vec<String>> = unit_ids
        .chunks(MAX_PROPERTY_BATCH_OWNERS)
        .map(|c| c.to_vec())
        .collect();

    let results: Vec<Vec<(String, Option<ItemSummary>)>> = stream::iter(chunks)
        .map(|chunk| {
            let step = step.clone();
            let expected = read_version.clone();
            async move {
                let page = library
                    .client
                    .item_first_related(FirstRelated {
                        space: library.space(),
                        request: ItemFirstRelatedRequest {
                            unit_ids: chunk,
                            steps: vec![step],
                            expected: expected.clone(),
                        },
                    })
                    .await?;
                if page.version != expected {
                    return Err(ConnectError::aborted(
                        "library version changed during first_related lookup",
                    ));
                }
                Ok::<_, ConnectError>(
                    page.entries
                        .into_iter()
                        .map(|e| {
                            let target = e.target.filter(|t| t.alive);
                            (e.unit_id, target)
                        })
                        .collect(),
                )
            }
        })
        .buffer_unordered(BATCH_READ_CONCURRENCY)
        .try_collect()
        .await?;

    let mut out = BTreeMap::new();
    for batch in results {
        for (unit_id, target) in batch {
            out.insert(unit_id, target);
        }
    }
    Ok(out)
}

/// Batch-fetch live visible assertions along `(relation, direction)` from `unit_ids`
/// AND strictly filter all target Items through `filter_ids_in_scope()` when `scope`
/// is restricted so out-of-scope Files, Artifacts, Works, Authors, Tags, or Collections
/// are NEVER returned or hydrated.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_scoped_assertions_batched(
    library: &Library,
    scope: &ItemQueryScope,
    unit_ids: &[String],
    relation: &str,
    direction: ItemRelationDirection,
    target_type: Option<&str>,
    order: Vec<ItemAssertionOrder>,
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, Vec<ItemAssertion>>, ConnectError> {
    let mut rows_by_unit = fetch_assertions_batched(
        library,
        unit_ids,
        relation,
        direction,
        target_type,
        order,
        read_version,
    )
    .await?;
    if *scope == ItemQueryScope::All || rows_by_unit.is_empty() {
        return Ok(rows_by_unit);
    }

    let mut candidate_targets = BTreeSet::new();
    for rows in rows_by_unit.values() {
        for row in rows {
            candidate_targets.insert(row.item.id.clone());
        }
    }
    let candidate_list: Vec<String> = candidate_targets.into_iter().collect();
    let allowed = filter_ids_in_scope(library, scope, &candidate_list, read_version).await?;
    rows_by_unit.retain(|_, rows| {
        rows.retain(|row| allowed.contains(&row.item.id));
        !rows.is_empty()
    });
    Ok(rows_by_unit)
}

/// Batch-hydrate Item properties in bounded chunks of `<= 128` owners and `<= 32` paths
/// with bounded concurrency, strictly checked against `read_version`.
pub async fn fetch_item_properties_batched(
    library: &Library,
    item_ids: &[String],
    paths: &[&str],
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, ItemProperties>, ConnectError> {
    let mut out: BTreeMap<String, ItemProperties> = BTreeMap::new();
    if item_ids.is_empty() || paths.is_empty() {
        return Ok(out);
    }

    let mut tasks: Vec<(Vec<Vec<String>>, Vec<ItemPropertyOwner>)> = Vec::new();
    for path_chunk in paths.chunks(MAX_PROPERTY_BATCH_PATHS) {
        let path_vecs: Vec<Vec<String>> = path_chunk.iter().map(|p| vec![(*p).into()]).collect();
        for id_chunk in item_ids.chunks(MAX_PROPERTY_BATCH_OWNERS) {
            let owners: Vec<ItemPropertyOwner> = id_chunk
                .iter()
                .map(|id| ItemPropertyOwner::Item { id: id.clone() })
                .collect();
            tasks.push((path_vecs.clone(), owners));
        }
    }

    let pages = stream::iter(tasks)
        .map(|(path_vecs, owners)| {
            let expected = read_version.clone();
            async move {
                let page = library
                    .client
                    .item_properties(ReadItemProperties {
                        space: library.space(),
                        request: ItemPropertyReadRequest {
                            owners,
                            paths: path_vecs,
                            expected: expected.clone(),
                        },
                    })
                    .await?;
                if page.version != expected {
                    return Err(ConnectError::aborted(
                        "library version changed during batched property hydration",
                    ));
                }
                Ok::<_, ConnectError>(page.entries)
            }
        })
        .buffer_unordered(BATCH_READ_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;

    for entries in pages {
        for entry in entries {
            if let ItemPropertyOwner::Item { id } = entry.owner {
                let map = out.entry(id).or_default();
                for val in entry.values {
                    if let (Some(key), Some(v)) = (val.path.first(), val.value) {
                        map.insert(key.clone(), v);
                    }
                }
            }
        }
    }
    Ok(out)
}

/// Batch-fetch live visible assertions along `(relation, direction)` from `unit_ids`
/// in chunks of `<= 64` anchors with bounded concurrency, checked against `read_version`.
pub async fn fetch_assertions_batched(
    library: &Library,
    unit_ids: &[String],
    relation: &str,
    direction: ItemRelationDirection,
    target_type: Option<&str>,
    order: Vec<ItemAssertionOrder>,
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, Vec<ItemAssertion>>, ConnectError> {
    let mut out: BTreeMap<String, Vec<ItemAssertion>> = BTreeMap::new();
    if unit_ids.is_empty() {
        return Ok(out);
    }
    let target_predicate = match target_type {
        Some(ty) => ItemFilter {
            types: vec![ty.into()],
            properties: Vec::new(),
        }
        .into(),
        None => ItemPredicate::default(),
    };
    let step = DateRelationStep {
        relation: relation.into(),
        direction,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate,
    };
    let generation = serde_json::to_string(read_version)
        .map_err(|_| ConnectError::internal("read version encoding failed"))?;

    let chunks: Vec<Vec<String>> = unit_ids
        .chunks(MAX_ASSERTION_BATCH_UNITS)
        .map(|c| c.to_vec())
        .collect();

    let chunk_results: Vec<BTreeMap<String, Vec<ItemAssertion>>> = stream::iter(chunks)
        .map(|chunk| {
            let step = step.clone();
            let generation = generation.clone();
            let order = order.clone();
            let expected = read_version.clone();
            async move {
                let mut local: BTreeMap<String, Vec<ItemAssertion>> = BTreeMap::new();
                let mut after = String::new();
                loop {
                    let page = library
                        .client
                        .item_selection_assertions(SelectionAssertions {
                            space: library.space(),
                            request: ItemAssertionRequest {
                                selection: ItemAssertionSelection {
                                    scope: ItemSelectionScope {
                                        selection: ItemSelection::Query {
                                            query: ItemQuery {
                                                scope: ItemQueryScope::All,
                                                predicate: ItemPredicate::Ids {
                                                    ids: chunk.clone(),
                                                },
                                                order: Vec::new(),
                                            },
                                        },
                                        groups: Vec::new(),
                                        unit_predicate: ItemPredicate::default(),
                                        generation: generation.clone(),
                                    },
                                    steps: vec![step.clone()],
                                    groups: Vec::new(),
                                    dates: None,
                                    expected: expected.clone(),
                                },
                                order: order.clone(),
                                identity: None,
                                after: after.clone(),
                                limit: MAX_QUERY_PAGE_LIMIT,
                            },
                        })
                        .await?;
                    if page.version != expected {
                        return Err(ConnectError::aborted(
                            "library version changed during assertion hydration",
                        ));
                    }
                    for row in page.entries {
                        if !row.edge.alive || !row.edge.visible || !row.item.alive {
                            continue;
                        }
                        let expected_endpoints = match direction {
                            ItemRelationDirection::Outgoing => {
                                row.edge.parent == row.unit_id && row.edge.child == row.item.id
                            }
                            ItemRelationDirection::Incoming => {
                                row.edge.child == row.unit_id && row.edge.parent == row.item.id
                            }
                        };
                        if !expected_endpoints {
                            continue;
                        }
                        local.entry(row.unit_id.clone()).or_default().push(row);
                    }
                    if !page.has_more || page.through.is_empty() {
                        break;
                    }
                    after = page.through;
                }
                Ok::<_, ConnectError>(local)
            }
        })
        .buffer_unordered(BATCH_READ_CONCURRENCY)
        .try_collect()
        .await?;

    for map in chunk_results {
        for (unit_id, rows) in map {
            out.entry(unit_id).or_default().extend(rows);
        }
    }
    Ok(out)
}
