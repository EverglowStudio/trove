//! Bounded batch read helpers respecting Weft's 128-owner and 32-path limits.

use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemProperties, ItemQuery, ItemQueryPageRequest,
    ItemQueryScope, ItemReadVersion, ItemRelationDirection, ItemSummary, Library,
};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{
    ConnectError,
    items::{
        DateRelationStep, ItemAssertion, ItemAssertionOrder, ItemAssertionRequest,
        ItemAssertionSelection, ItemPropertyOwner, ItemPropertyReadRequest, ItemSelection,
        ItemSelectionScope, ReadItemProperties, SelectionAssertions,
    },
};

/// Maximum owners per `item_properties` batch (Weft storage hard limit).
pub const MAX_PROPERTY_BATCH_OWNERS: usize = 128;
/// Maximum property paths per `item_properties` batch (Weft storage hard limit).
pub const MAX_PROPERTY_BATCH_PATHS: usize = 32;
/// Maximum unit IDs per `item_selection_assertions` batch.
pub const MAX_ASSERTION_BATCH_UNITS: usize = 64;
/// Maximum rows fetched per `item_query_page` step.
pub const MAX_QUERY_PAGE_LIMIT: u32 = 128;

fn scope_supports_query_page(scope: &ItemQueryScope) -> bool {
    matches!(scope, ItemQueryScope::All | ItemQueryScope::Reachable { .. })
}

/// Fetch all live visible Items matching `type_id` within `scope` at one pinned
/// `read_version`, hydrating up to 32 properties per batch.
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
    let predicate = match extra_predicate {
        Some(extra) => ItemPredicate::And {
            predicates: vec![type_predicate, extra],
        },
        None => type_predicate,
    };

    if scope_supports_query_page(scope) {
        let path_vecs: Vec<Vec<String>> = paths.iter().map(|p| vec![(*p).into()]).collect();
        let mut out = Vec::new();
        let mut after = String::new();
        loop {
            let page = library
                .query_page(ItemQueryPageRequest {
                    query: ItemQuery {
                        scope: scope.clone(),
                        predicate: predicate.clone(),
                        order: Vec::new(),
                    },
                    paths: path_vecs.clone(),
                    after: after.clone(),
                    limit: MAX_QUERY_PAGE_LIMIT,
                })
                .await?;
            if page.version != *read_version {
                return Err(ConnectError::aborted(
                    "library version changed during view query",
                ));
            }
            for (entry, prop_entry) in page.page.entries.into_iter().zip(page.properties) {
                if !entry.item.alive {
                    continue;
                }
                let mut props = ItemProperties::new();
                for val in prop_entry.values {
                    if let (Some(key), Some(v)) = (val.path.first(), val.value) {
                        props.insert(key.clone(), v);
                    }
                }
                out.push((entry.item, props));
            }
            if !page.page.has_more || page.page.through.is_empty() {
                break;
            }
            after = page.page.through;
        }
        return Ok(out);
    }

    // Edge-traversal scopes (`Children` / `Parents`) are served by `library.query(...)`,
    // followed by bounded batch property hydration checked against `read_version`.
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
    let state_ver = ItemReadVersion::from(&library.state().await?);
    if state_ver != *read_version {
        return Err(ConnectError::aborted(
            "library version changed during view query",
        ));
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

/// Fetch specific live visible Items by ID within `scope` at one pinned `read_version`,
/// hydrating up to 32 properties per batch.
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

    if scope_supports_query_page(scope) {
        let path_vecs: Vec<Vec<String>> = paths.iter().map(|p| vec![(*p).into()]).collect();
        let mut out = BTreeMap::new();
        for chunk in unique_ids.chunks(MAX_PROPERTY_BATCH_OWNERS) {
            let mut after = String::new();
            loop {
                let page = library
                    .query_page(ItemQueryPageRequest {
                        query: ItemQuery {
                            scope: scope.clone(),
                            predicate: ItemPredicate::Ids {
                                ids: chunk.to_vec(),
                            },
                            order: Vec::new(),
                        },
                        paths: path_vecs.clone(),
                        after: after.clone(),
                        limit: MAX_QUERY_PAGE_LIMIT,
                    })
                    .await?;
                if page.version != *read_version {
                    return Err(ConnectError::aborted(
                        "library version changed during page hydration",
                    ));
                }
                for (entry, prop_entry) in page.page.entries.into_iter().zip(page.properties) {
                    if !entry.item.alive {
                        continue;
                    }
                    let mut props = ItemProperties::new();
                    for val in prop_entry.values {
                        if let (Some(key), Some(v)) = (val.path.first(), val.value) {
                            props.insert(key.clone(), v);
                        }
                    }
                    out.insert(entry.item.id.clone(), (entry.item, props));
                }
                if !page.page.has_more || page.page.through.is_empty() {
                    break;
                }
                after = page.page.through;
            }
        }
        return Ok(out);
    }

    let mut summaries = BTreeMap::new();
    for chunk in unique_ids.chunks(MAX_PROPERTY_BATCH_OWNERS) {
        let mut after = String::new();
        loop {
            let page = library
                .query(
                    ItemQuery {
                        scope: scope.clone(),
                        predicate: ItemPredicate::Ids {
                            ids: chunk.to_vec(),
                        },
                        order: Vec::new(),
                    },
                    after.clone(),
                    MAX_QUERY_PAGE_LIMIT,
                )
                .await?;
            for entry in page.entries {
                if entry.item.alive {
                    summaries.entry(entry.item.id.clone()).or_insert(entry.item);
                }
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }
    }
    let state_ver = ItemReadVersion::from(&library.state().await?);
    if state_ver != *read_version {
        return Err(ConnectError::aborted(
            "library version changed during page hydration",
        ));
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
    let mut allowed = BTreeSet::new();
    if scope_supports_query_page(scope) {
        for chunk in unique_ids.chunks(MAX_PROPERTY_BATCH_OWNERS) {
            let mut after = String::new();
            loop {
                let page = library
                    .query_page(ItemQueryPageRequest {
                        query: ItemQuery {
                            scope: scope.clone(),
                            predicate: ItemPredicate::Ids {
                                ids: chunk.to_vec(),
                            },
                            order: Vec::new(),
                        },
                        paths: Vec::new(),
                        after: after.clone(),
                        limit: MAX_QUERY_PAGE_LIMIT,
                    })
                    .await?;
                if page.version != *read_version {
                    return Err(ConnectError::aborted(
                        "library version changed during scope admission check",
                    ));
                }
                for entry in page.page.entries {
                    if entry.item.alive {
                        allowed.insert(entry.item.id);
                    }
                }
                if !page.page.has_more || page.page.through.is_empty() {
                    break;
                }
                after = page.page.through;
            }
        }
        return Ok(allowed);
    }

    for chunk in unique_ids.chunks(MAX_PROPERTY_BATCH_OWNERS) {
        let mut after = String::new();
        loop {
            let page = library
                .query(
                    ItemQuery {
                        scope: scope.clone(),
                        predicate: ItemPredicate::Ids {
                            ids: chunk.to_vec(),
                        },
                        order: Vec::new(),
                    },
                    after.clone(),
                    MAX_QUERY_PAGE_LIMIT,
                )
                .await?;
            for entry in page.entries {
                if entry.item.alive {
                    allowed.insert(entry.item.id);
                }
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }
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

/// Batch-hydrate Item properties in bounded chunks of `<= 128` owners and `<= 32` paths,
/// strictly checked against `read_version`.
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
    for path_chunk in paths.chunks(MAX_PROPERTY_BATCH_PATHS) {
        let path_vecs: Vec<Vec<String>> = path_chunk.iter().map(|p| vec![(*p).into()]).collect();
        for id_chunk in item_ids.chunks(MAX_PROPERTY_BATCH_OWNERS) {
            let owners: Vec<ItemPropertyOwner> = id_chunk
                .iter()
                .map(|id| ItemPropertyOwner::Item { id: id.clone() })
                .collect();
            let page = library
                .client
                .item_properties(ReadItemProperties {
                    space: library.space(),
                    request: ItemPropertyReadRequest {
                        owners,
                        paths: path_vecs.clone(),
                        expected: read_version.clone(),
                    },
                })
                .await?;
            if page.version != *read_version {
                return Err(ConnectError::aborted(
                    "library version changed during batched property hydration",
                ));
            }
            for entry in page.entries {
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
    }
    Ok(out)
}

/// Batch-fetch live visible assertions along `(relation, direction)` from `unit_ids`
/// in chunks of `<= 64` anchors, checked against `read_version`.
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

    for chunk in unit_ids.chunks(MAX_ASSERTION_BATCH_UNITS) {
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
                                            ids: chunk.to_vec(),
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
                            expected: read_version.clone(),
                        },
                        order: order.clone(),
                        identity: None,
                        after: after.clone(),
                        limit: MAX_QUERY_PAGE_LIMIT,
                    },
                })
                .await?;
            if page.version != *read_version {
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
                out.entry(row.unit_id.clone()).or_default().push(row);
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }
    }
    Ok(out)
}
