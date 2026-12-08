//! Recover affected partition anchors when a binding is hidden/revealed or a
//! retained Work is updated without moving between partitions.
use super::*;
use trove_core::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, CATALOG_TYPE, FILE_TYPE,
    IN_COLLECTION_RELATION, LOCATED_AT_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE,
    facts::SOURCE_PROVIDER,
};
use weft_storage::{
    items::publication::{publication_edges_from, publication_edges_to, publication_item},
    sea_orm::DatabaseTransaction,
};

pub(super) struct MemberChanges {
    members: BTreeSet<String>,
    owners: BTreeSet<String>,
    existing_works: BTreeSet<String>,
    claimed_files: BTreeSet<String>,
    created_item_ids: BTreeSet<String>,
}

pub(super) struct NativeAddedChanges {
    works: BTreeSet<String>,
    unresolved_artifacts: BTreeSet<String>,
    created_candidates: BTreeSet<String>,
}

pub(super) struct NativePublicationChanges {
    existing_works: BTreeSet<String>,
    claimed_files: BTreeSet<String>,
    created_item_ids: BTreeSet<String>,
    works: BTreeSet<String>,
    unresolved_artifacts: BTreeSet<String>,
    created_candidates: BTreeSet<String>,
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

pub(super) async fn read(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: MemberChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let tx = store.item_query_snapshot().await?;
    let result = read_at(&tx, space, version, changes).await;
    tx.rollback().await?;
    result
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

pub(super) fn native_added_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<NativeAddedChanges> {
    if summary.existing_edges_changed || summary.touched_item_ids != summary.created_item_ids {
        return None;
    }
    let mut works = BTreeSet::new();
    let mut unresolved_artifacts = BTreeSet::new();
    for edge in &summary.added_edges {
        match edge.relation.as_str() {
            WORK_ARTIFACT_RELATION => {
                works.insert(edge.parent.clone());
            }
            AUTHORED_RELATION | IN_COLLECTION_RELATION => {
                works.insert(edge.child.clone());
            }
            ARTIFACT_FILE_RELATION | LOCATED_AT_RELATION => {
                unresolved_artifacts.insert(edge.parent.clone());
            }
            relation if !footprint.relations.contains(relation) => continue,
            _ => return None,
        }
    }
    let created_candidates = if summary.touched_types.contains(WORK_TYPE) {
        summary
            .created_item_ids
            .iter()
            .filter(|id| !works.contains(*id))
            .cloned()
            .collect()
    } else {
        BTreeSet::new()
    };
    Some(NativeAddedChanges {
        works,
        unresolved_artifacts,
        created_candidates,
    })
}

pub(super) fn native_publication_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<NativePublicationChanges> {
    // Editing `trove:source_provider` on an existing Work can move it across
    // top-level provider partitions and requires full recompilation.
    if summary.existing_edges_changed
        || summary.properties.contains(SOURCE_PROVIDER)
        || (summary.files_changed
            && (summary.file_item_ids.is_empty()
                || !summary.file_item_ids.is_subset(&summary.created_item_ids)))
    {
        return None;
    }
    let mut added_bound_files = BTreeSet::new();
    let mut works = BTreeSet::new();
    let mut unresolved_artifacts = BTreeSet::new();
    for edge in &summary.added_edges {
        match edge.relation.as_str() {
            WORK_ARTIFACT_RELATION => {
                works.insert(edge.parent.clone());
            }
            AUTHORED_RELATION | IN_COLLECTION_RELATION => {
                works.insert(edge.child.clone());
            }
            ARTIFACT_FILE_RELATION => {
                if summary.created_item_ids.contains(&edge.parent) {
                    added_bound_files.insert(edge.child.clone());
                }
                unresolved_artifacts.insert(edge.parent.clone());
            }
            LOCATED_AT_RELATION => {
                unresolved_artifacts.insert(edge.parent.clone());
            }
            relation if !footprint.relations.contains(relation) => continue,
            _ => return None,
        }
    }
    let existing: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    let claimed_files: BTreeSet<_> = existing.intersection(&added_bound_files).cloned().collect();
    let existing_works: BTreeSet<_> = existing.difference(&claimed_files).cloned().collect();
    if (existing_works.is_empty() && claimed_files.is_empty())
        || !existing_works.is_disjoint(&summary.membership_item_ids)
    {
        return None;
    }
    if !claimed_files.is_disjoint(&summary.title_item_ids) {
        return None;
    }
    works.extend(existing_works.iter().cloned());
    let created_candidates = if summary.touched_types.contains(WORK_TYPE) {
        summary
            .created_item_ids
            .iter()
            .filter(|id| !works.contains(*id))
            .cloned()
            .collect()
    } else {
        BTreeSet::new()
    };
    Some(NativePublicationChanges {
        existing_works,
        claimed_files,
        created_item_ids: summary.created_item_ids.clone(),
        works,
        unresolved_artifacts,
        created_candidates,
    })
}

pub(super) async fn read_native_added_works(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: NativeAddedChanges,
) -> ItemResult<Option<Vec<String>>> {
    let tx = store.item_query_snapshot().await?;
    let result = read_native_added_works_at(&tx, space, version, changes).await;
    tx.rollback().await?;
    result
}

async fn read_native_added_works_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: NativeAddedChanges,
) -> ItemResult<Option<Vec<String>>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    resolve_native_work_ids(
        tx,
        space,
        changes.works,
        changes.unresolved_artifacts,
        changes.created_candidates,
    )
    .await
    .map(|resolved| resolved.map(|ids| ids.into_iter().collect()))
}

pub(super) async fn read_native_publication_works(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: NativePublicationChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let tx = store.item_query_snapshot().await?;
    let result = read_native_publication_works_at(&tx, space, version, changes).await;
    tx.rollback().await?;
    result
}

async fn read_native_publication_works_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: NativePublicationChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    for id in &changes.existing_works {
        if !exclusive_native_work(tx, space, id).await? {
            return Ok(None);
        }
    }
    for id in &changes.claimed_files {
        if !exclusive_claimed_file(tx, space, id, &changes.created_item_ids).await? {
            return Ok(None);
        }
    }
    let Some(works) = resolve_native_work_ids(
        tx,
        space,
        changes.works,
        changes.unresolved_artifacts,
        changes.created_candidates,
    )
    .await?
    else {
        return Ok(None);
    };
    read_work_properties(tx, space, works).await
}

pub(super) async fn read_native_visibility_works(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: MemberChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let tx = store.item_query_snapshot().await?;
    let result = read_native_visibility_works_at(&tx, space, version, changes).await;
    tx.rollback().await?;
    result
}

async fn read_native_visibility_works_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    changes: MemberChanges,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    if changes.owners.len() > MAX_CHANGE_SUMMARY_IDS
        || changes.members.len() > MAX_CHANGE_SUMMARY_IDS
    {
        return Ok(None);
    }
    let mut works = BTreeSet::new();
    for owner in &changes.owners {
        let Some(item) = publication_item(tx, space, owner).await? else {
            return Ok(None);
        };
        if item.summary.types.iter().any(|kind| kind == WORK_TYPE) {
            works.insert(owner.clone());
        }
    }
    let Some(works) =
        resolve_native_work_ids(tx, space, works, changes.members, BTreeSet::new()).await?
    else {
        return Ok(None);
    };
    read_work_properties(tx, space, works).await
}

async fn resolve_native_work_ids(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    mut works: BTreeSet<String>,
    unresolved_artifacts: BTreeSet<String>,
    created_candidates: BTreeSet<String>,
) -> ItemResult<Option<BTreeSet<String>>> {
    if works.len() > MAX_CHANGE_SUMMARY_IDS
        || unresolved_artifacts.len() > MAX_CHANGE_SUMMARY_IDS
        || created_candidates.len() > MAX_CHANGE_SUMMARY_IDS
    {
        return Ok(None);
    }
    let mut edges_read = 0usize;
    for artifact in unresolved_artifacts {
        let mut after = None;
        loop {
            let limit = MAX_ITEM_PAGE.min((MAX_CHANGE_SUMMARY_IDS + 1 - edges_read) as u32);
            let page = publication_edges_to(
                tx,
                space,
                &artifact,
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
            works.extend(page.into_iter().map(|edge| edge.parent));
            if works.len() > MAX_CHANGE_SUMMARY_IDS {
                return Ok(None);
            }
            if !more {
                break;
            }
        }
    }
    for id in created_candidates {
        if works.contains(&id) {
            continue;
        }
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(None);
        };
        if item.summary.types.iter().any(|kind| kind == WORK_TYPE) {
            works.insert(id);
            if works.len() > MAX_CHANGE_SUMMARY_IDS {
                return Ok(None);
            }
        }
    }
    Ok(Some(works))
}

async fn read_work_properties(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    works: BTreeSet<String>,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let mut properties = Vec::with_capacity(works.len());
    for id in works {
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(None);
        };
        properties.push(item.properties);
    }
    Ok(Some(properties))
}

async fn exclusive_native_work(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    if !exclusive_work(tx, space, id).await? {
        return Ok(false);
    }
    if !publication_edges_to(tx, space, id, LOCATED_AT_RELATION, None, 1)
        .await?
        .is_empty()
    {
        return Ok(false);
    }
    for relation in [AUTHORED_RELATION, IN_COLLECTION_RELATION] {
        if !publication_edges_from(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    Ok(true)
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
