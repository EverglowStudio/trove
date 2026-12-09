//! Recover affected partition anchors when a binding is hidden/revealed or a
//! retained Work is updated without moving between partitions.
use super::*;
use trove_core::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, CATALOG_TYPE, FILE_TYPE,
    IN_COLLECTION_RELATION, LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION,
    WORK_TYPE,
};
use weft_storage::{
    items::publication::{publication_edges_from, publication_edges_to, publication_item},
    sea_orm::DatabaseTransaction,
};

const MAX_AUTHOR_RETAINED_WORKS: usize = 8_192;
const MAX_AUTHOR_RETAINED_ARTIFACTS: usize = 16_384;

type BoxedItemFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = ItemResult<T>> + Send + 'a>>;

pub(super) struct MemberChanges {
    members: BTreeSet<String>,
    owners: BTreeSet<String>,
    existing_works: BTreeSet<String>,
    claimed_files: BTreeSet<String>,
    created_item_ids: BTreeSet<String>,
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
    let mut members = summary.edge_endpoint_ids.clone();
    members.extend(touched.iter().cloned());
    Some(MemberChanges {
        members,
        owners: touched,
        existing_works: BTreeSet::new(),
        claimed_files: BTreeSet::new(),
        created_item_ids: BTreeSet::new(),
    })
}

pub(super) fn publication_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<MemberChanges> {
    if summary.existing_edges_changed || summary.files_changed {
        return None;
    }
    let mut added_bound_files = BTreeSet::new();
    let mut owners = BTreeSet::new();
    let mut members = BTreeSet::new();
    for edge in &summary.added_edges {
        let artifact = match edge.relation.as_str() {
            WORK_ARTIFACT_RELATION => &edge.child,
            ARTIFACT_FILE_RELATION => {
                if summary.created_item_ids.contains(&edge.parent) {
                    added_bound_files.insert(edge.child.clone());
                }
                &edge.parent
            }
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
        members.insert(artifact.clone());
    }
    let existing: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    let claimed_files: BTreeSet<_> = existing.intersection(&added_bound_files).cloned().collect();
    let existing_works: BTreeSet<_> = existing.difference(&claimed_files).cloned().collect();
    if !existing_works.is_disjoint(&summary.membership_item_ids) {
        return None;
    }
    if !claimed_files.is_disjoint(&summary.title_item_ids) {
        return None;
    }
    owners.extend(existing_works.iter().cloned());
    if (owners.is_empty() && claimed_files.is_empty()) || members.is_empty() {
        return None;
    }
    Some(MemberChanges {
        members,
        owners,
        existing_works,
        claimed_files,
        created_item_ids: summary.created_item_ids.clone(),
    })
}

#[inline(never)]
pub(super) fn read<'a>(
    store: &'a Store,
    space: &'a ItemSpaceKey,
    version: &'a ItemReadVersion,
    changes: MemberChanges,
) -> BoxedItemFuture<'a, Option<Vec<ItemProperties>>> {
    Box::pin(async move {
        let tx = store.item_query_snapshot().await?;
        let result = read_at(&tx, space, version, changes).await;
        tx.rollback().await?;
        result
    })
}

async fn read_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: MemberChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    for id in &changes.existing_works {
        if !exclusive_work(tx, space, id).await? {
            return Ok(None);
        }
    }
    for id in &changes.claimed_files {
        if !exclusive_claimed_file(tx, space, id, &changes.created_item_ids).await? {
            return Ok(None);
        }
    }
    let mut ids = changes.members;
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
        if item.summary.types.iter().any(|kind| kind == ARTIFACT_TYPE) {
            members.push(item.properties);
        }
    }
    Ok(Some(members))
}

async fn exclusive_work(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    // A changed unit or File could have moved between old and new positions.
    // An edited Work may only contribute through its outgoing member edges.
    if item.summary.kind != ItemContentKind::Metadata
        || !item.summary.types.iter().any(|kind| kind == WORK_TYPE)
        || item
            .summary
            .types
            .iter()
            .any(|kind| !matches!(kind.as_str(), CATALOG_TYPE | WORK_TYPE))
    {
        return Ok(false);
    }
    for relation in [WORK_ARTIFACT_RELATION, ARTIFACT_FILE_RELATION] {
        if !publication_edges_to(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Prove that every pre-existing touched item in `summary` is a previously unbound
/// `File` claimed by newly created Artifacts in this exact commit, so zero existing
/// `Work`, `Artifact`, or `SourceLocation` items had their provider/path/date edited.
pub(super) async fn only_claimed_files(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    summary: &ItemChangeSummary,
) -> ItemResult<bool> {
    if summary.existing_edges_changed || summary.files_changed {
        return Ok(false);
    }
    let existing: Vec<String> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    if existing.is_empty() || existing.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(false);
    }
    if existing
        .iter()
        .any(|id| summary.title_item_ids.contains(id))
    {
        return Ok(false);
    }
    let tx = store.item_query_snapshot().await?;
    let result = async {
        let state = Store::item_state_in_transaction(&tx, space).await?;
        if ItemReadVersion::from(&state) != *version {
            return Err(ItemError::StaleVersion);
        }
        for id in &existing {
            if !exclusive_claimed_file(&tx, space, id, &summary.created_item_ids).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    .await;
    tx.rollback().await?;
    result
}

/// Prove that an existing `File` item modified during `project_metadata` (adding
/// `trove:catalog`/`trove:file` types and its claim key) was previously unbound
/// and is only referenced by Artifacts created in the very same commit.
async fn exclusive_claimed_file(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
    created_item_ids: &BTreeSet<String>,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    if item.summary.kind != ItemContentKind::File
        || item
            .summary
            .types
            .iter()
            .any(|kind| !matches!(kind.as_str(), CATALOG_TYPE | FILE_TYPE))
    {
        return Ok(false);
    }
    for relation in [
        WORK_ARTIFACT_RELATION,
        ARTIFACT_FILE_RELATION,
        LOCATED_AT_RELATION,
        AUTHORED_RELATION,
        IN_COLLECTION_RELATION,
    ] {
        if !publication_edges_from(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    for relation in [WORK_ARTIFACT_RELATION, LOCATED_AT_RELATION] {
        if !publication_edges_to(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    let mut after = None;
    let mut edges_read = 0usize;
    loop {
        let limit = MAX_ITEM_PAGE.min((MAX_CHANGE_SUMMARY_IDS + 1 - edges_read) as u32);
        let page = publication_edges_to(
            tx,
            space,
            id,
            ARTIFACT_FILE_RELATION,
            after.as_deref(),
            limit,
        )
        .await?;
        edges_read += page.len();
        if edges_read > MAX_CHANGE_SUMMARY_IDS {
            return Ok(false);
        }
        after = page.last().map(|edge| edge.id.clone());
        let more = page.len() == limit as usize;
        if page
            .iter()
            .any(|edge| !created_item_ids.contains(&edge.parent))
        {
            return Ok(false);
        }
        if !more {
            break;
        }
    }
    Ok(true)
}

/// Detect pure edits to existing `trove:author` items (for example, renaming a
/// creator or pre-v21 subscription bindings whose legacy change summary lacked
/// `lifecycle_membership: false`) without edge, file, or view-property edits.
pub(super) fn author_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<BTreeSet<String>> {
    if summary.existing_edges_changed
        || !summary.added_edges.is_empty()
        || !summary.relations.is_empty()
        || summary.files_changed
        || !summary.created_item_ids.is_empty()
        || !summary.untyped_item_ids.is_empty()
        || !summary.properties.is_disjoint(&footprint.properties)
        || summary.touched_item_ids.is_empty()
        || summary.touched_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
        || !summary
            .membership_item_ids
            .is_subset(&summary.touched_item_ids)
    {
        return None;
    }
    let touches_non_author_role = |types: &BTreeSet<String>| {
        types.iter().any(|kind| {
            matches!(
                kind.as_str(),
                WORK_TYPE | ARTIFACT_TYPE | FILE_TYPE | SOURCE_LOCATION_TYPE
            )
        })
    };
    if touches_non_author_role(&summary.touched_types)
        || touches_non_author_role(&summary.membership_types)
    {
        return None;
    }
    Some(summary.touched_item_ids.clone())
}

/// Resolve the exact `date-type` day/branch partitions affected by edits to
/// existing `trove:author` items. Returns `Ok(None)` (fail-closed to `Full`)
/// if any touched item is dead, lacks `trove:author`, carries another structural
/// role/edge, or exceeds bounded traversal caps.
#[inline(never)]
pub(super) fn read_author_partitions<'a>(
    store: &'a Store,
    space: &'a ItemSpaceKey,
    version: &'a ItemReadVersion,
    plan: &'a ViewPlan,
    authors: BTreeSet<String>,
) -> BoxedItemFuture<'a, Option<ImportDayPartitions>> {
    Box::pin(async move {
        let Some(base) = plan.retained_import_day_partitions(&[]) else {
            return Ok(None);
        };
        let tx = store.item_query_snapshot().await?;
        let result =
            read_author_partitions_at(&tx, space, version, plan, base.direction, authors).await;
        tx.rollback().await?;
        result
    })
}

async fn read_author_partitions_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    direction: ItemSortDirection,
    authors: BTreeSet<String>,
) -> ItemResult<Option<ImportDayPartitions>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    let mut works = BTreeSet::new();
    let mut authored_edges_read = 0usize;
    for author_id in &authors {
        let Some(item) = publication_item(tx, space, author_id).await? else {
            return Ok(None);
        };
        if !item.summary.alive
            || item.summary.kind != ItemContentKind::Metadata
            || !item.summary.types.iter().any(|kind| kind == AUTHOR_TYPE)
            || item.summary.types.iter().any(|kind| {
                matches!(
                    kind.as_str(),
                    WORK_TYPE | ARTIFACT_TYPE | FILE_TYPE | SOURCE_LOCATION_TYPE
                )
            })
        {
            return Ok(None);
        }
        for relation in [
            WORK_ARTIFACT_RELATION,
            ARTIFACT_FILE_RELATION,
            LOCATED_AT_RELATION,
        ] {
            if !publication_edges_from(tx, space, author_id, relation, None, 1)
                .await?
                .is_empty()
                || !publication_edges_to(tx, space, author_id, relation, None, 1)
                    .await?
                    .is_empty()
            {
                return Ok(None);
            }
        }
        if !publication_edges_to(tx, space, author_id, AUTHORED_RELATION, None, 1)
            .await?
            .is_empty()
        {
            return Ok(None);
        }
        let mut after = None;
        loop {
            let remaining = MAX_AUTHOR_RETAINED_WORKS + 1 - authored_edges_read;
            let limit = MAX_ITEM_PAGE.min(remaining as u32);
            let page = publication_edges_from(
                tx,
                space,
                author_id,
                AUTHORED_RELATION,
                after.as_deref(),
                limit,
            )
            .await?;
            authored_edges_read += page.len();
            if authored_edges_read > MAX_AUTHOR_RETAINED_WORKS {
                return Ok(None);
            }
            after = page.last().map(|edge| edge.id.clone());
            let more = page.len() == limit as usize;
            for edge in page {
                works.insert(edge.child);
            }
            if !more {
                break;
            }
        }
    }

    let mut artifacts = BTreeSet::new();
    let mut artifact_edges_read = 0usize;
    for work_id in &works {
        let mut after = None;
        loop {
            let remaining = MAX_AUTHOR_RETAINED_ARTIFACTS + 1 - artifact_edges_read;
            let limit = MAX_ITEM_PAGE.min(remaining as u32);
            let page = publication_edges_from(
                tx,
                space,
                work_id,
                WORK_ARTIFACT_RELATION,
                after.as_deref(),
                limit,
            )
            .await?;
            artifact_edges_read += page.len();
            if artifact_edges_read > MAX_AUTHOR_RETAINED_ARTIFACTS {
                return Ok(None);
            }
            after = page.last().map(|edge| edge.id.clone());
            let more = page.len() == limit as usize;
            for edge in page {
                artifacts.insert(edge.child);
            }
            if !more {
                break;
            }
        }
    }

    let mut days = BTreeMap::<String, ViewEntry>::new();
    let mut subtrees = BTreeMap::<Vec<u8>, DirectoryKey>::new();
    for artifact_id in artifacts {
        let Some(item) = publication_item(tx, space, &artifact_id).await? else {
            return Ok(None);
        };
        if !item.summary.alive {
            continue;
        }
        if !item.summary.types.iter().any(|kind| kind == ARTIFACT_TYPE) {
            return Ok(None);
        }
        let Some(part) =
            plan.retained_import_day_partitions(std::slice::from_ref(&item.properties))
        else {
            return Ok(None);
        };
        for day in part.days {
            days.entry(day.name.clone()).or_insert(day);
        }
        for subtree in part.subtrees {
            let Ok(encoded) = serde_json::to_vec(&subtree) else {
                return Ok(None);
            };
            subtrees.entry(encoded).or_insert(subtree);
        }
    }
    Ok(Some(ImportDayPartitions {
        direction,
        days: days.into_values().collect(),
        subtrees: subtrees.into_values().collect(),
    }))
}
