//! Recover affected date anchors when a binding is hidden or revealed.
use super::*;
use trove_core::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, CATALOG_TYPE, WORK_ARTIFACT_RELATION,
    WORK_TYPE,
};
use weft_storage::{
    items::publication::{publication_edges_from, publication_item},
    sea_orm::{AccessMode, DatabaseTransaction, DbBackend, IsolationLevel, TransactionTrait},
};

pub(super) struct MemberChanges {
    touched: BTreeSet<String>,
    endpoints: BTreeSet<String>,
    owners: BTreeSet<String>,
    existing_works: BTreeSet<String>,
}

pub(super) fn visibility_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<MemberChanges> {
    // The current projection preserves previous date facts only across
    // visibility changes. Owner links, property and content edits can move
    // previous entries or affect indirectly related owners.
    if !summary.existing_edges_changed
        || !summary.added_edges.is_empty()
        || !summary.properties.is_empty()
        || !summary.title_item_ids.is_subset(&summary.created_item_ids)
        || !summary
            .untyped_item_ids
            .is_subset(&summary.created_item_ids)
        || summary
            .touched_types
            .iter()
            .any(|kind| !matches!(kind.as_str(), ARTIFACT_TYPE | CATALOG_TYPE | WORK_TYPE))
        || summary.files_changed
        || !summary.relations.contains(ARTIFACT_FILE_RELATION)
        || summary
            .relations
            .intersection(&footprint.relations)
            .any(|relation| relation != ARTIFACT_FILE_RELATION)
    {
        return None;
    }
    let touched: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    Some(MemberChanges {
        owners: touched.clone(),
        touched,
        endpoints: summary.edge_endpoint_ids.clone(),
        existing_works: BTreeSet::new(),
    })
}

pub(super) fn publication_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<MemberChanges> {
    if summary.existing_edges_changed {
        return None;
    }
    let existing_works: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    if !existing_works.is_disjoint(&summary.membership_item_ids) {
        return None;
    }
    let mut owners = existing_works.clone();
    let mut endpoints = BTreeSet::new();
    for edge in &summary.added_edges {
        let artifact = match edge.relation.as_str() {
            WORK_ARTIFACT_RELATION => &edge.child,
            ARTIFACT_FILE_RELATION => &edge.parent,
            AUTHORED_RELATION => {
                owners.insert(edge.child.clone());
                continue;
            }
            relation if !footprint.relations.contains(relation) => continue,
            _ => return None,
        };
        if !summary.created_item_ids.contains(artifact) {
            return None;
        }
        endpoints.insert(artifact.clone());
    }
    if owners.is_empty() || endpoints.is_empty() {
        return None;
    }
    Some(MemberChanges {
        touched: BTreeSet::new(),
        endpoints,
        owners,
        existing_works,
    })
}

pub(super) async fn read(
    store: &Store,
    input: &DerivedInputVersion,
    changes: MemberChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    // Snapshot readers keep their only connection assigned to the pinned
    // transaction. Borrow the regular Owner's connection for one read
    // transaction and require the exact head used by the pinned compiler.
    let connection = store.connection();
    let postgres = connection.get_database_backend() == DbBackend::Postgres;
    let tx = connection
        .begin_with_config(
            postgres.then_some(IsolationLevel::RepeatableRead),
            postgres.then_some(AccessMode::ReadOnly),
        )
        .await?;
    let result = read_at(&tx, input, changes).await;
    tx.rollback().await?;
    result
}

async fn read_at(
    tx: &DatabaseTransaction,
    input: &DerivedInputVersion,
    changes: MemberChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let space = &input.space;
    let state = Store::item_state_in_transaction(tx, space).await?;
    let live = ItemReadVersion::from(&state);
    // A later strictly additive snapshot retains all earlier evidence. Its
    // extra candidates can only widen the partial plan of the pinned input.
    if live != input.version
        && !Store::item_can_publish_pinned(tx, space, &input.version, &live).await?
    {
        return Err(ItemError::StaleVersion);
    }
    for id in changes.existing_works {
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(None);
        };
        // Existing touched Artifacts could have moved since the previous
        // generation. Only an unchanged Work identity proves stable dates.
        if !item.summary.types.iter().any(|kind| kind == WORK_TYPE)
            || item
                .summary
                .types
                .iter()
                .any(|kind| !matches!(kind.as_str(), CATALOG_TYPE | WORK_TYPE))
        {
            return Ok(None);
        }
    }
    let mut ids = changes.endpoints;
    ids.extend(changes.touched.iter().cloned());
    if ids.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(None);
    }
    let mut edges_read = 0;
    for owner in changes.owners {
        // A Work hidden as its last binding is removed can disappear from all
        // ordinary graph queries. Retained edges prove every potentially
        // affected sibling at the version of the visibility change.
        let mut after = None;
        loop {
            let limit = MAX_ITEM_PAGE.min((MAX_CHANGE_SUMMARY_IDS + 1 - edges_read) as u32);
            let page = publication_edges_from(
                tx,
                space,
                &owner,
                WORK_ARTIFACT_RELATION,
                after.as_deref(),
                limit,
            )
            .await?;
            edges_read += page.len();
            if edges_read > MAX_CHANGE_SUMMARY_IDS {
                return Ok(None);
            }
            after = page.last().map(|edge| edge.id.clone());
            let more = page.len() == limit as usize;
            ids.extend(page.into_iter().map(|edge| edge.child));
            if ids.len() > MAX_CHANGE_SUMMARY_IDS {
                return Ok(None);
            }
            if !more {
                break;
            }
        }
    }
    let mut members = Vec::new();
    for id in ids {
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(None);
        };
        if changes.touched.contains(&id)
            || item.summary.types.iter().any(|kind| kind == ARTIFACT_TYPE)
        {
            members.push(item.properties);
        }
    }
    Ok(Some(members))
}
