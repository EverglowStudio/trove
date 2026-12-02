//! Classification of complete indexed sets on the caller's fenced transaction.
use super::{OBLIGATION_LIMIT, Refusal};
use crate::{Error, ManagementStore, Result, placement::*};
use sea_orm::DatabaseTransaction;
use weft_ingest::jobs::{
    JobFileObligations, JobRecord, JobState, JobStore, JobTargetFileObligation, JobTargetFileRole,
    PublicationObject,
};
use weft_storage::{
    Store,
    items::{Item, ItemContentKind, ItemFileObligations, LocalFileStatus},
};

pub(super) async fn check(
    store: &ManagementStore,
    tx: &DatabaseTransaction,
    placement: &PlacementSnapshot,
) -> Result<()> {
    let artifact = placement.artifact().ok_or(Error::Conflict)?;
    let file = &artifact.output;
    if placement
        .intent
        .save_node_ids
        .contains(&placement.intent.key.execution_node_id)
    {
        return Err(Refusal::LocalRetention.error());
    }
    // A distinct original remains an independent obligation even when its
    // bytes deduplicate with the output, or its Item has since disappeared.
    if artifact.original.file.hash == file.file.hash && artifact.original != *file {
        return Err(Refusal::SharedReference.error());
    }
    if weft_mount_catalog::CatalogStore::derived_file_in_use(tx, &file.file.hash).await?
        || store
            .capture_retains_file_in_transaction(tx, &file.file.hash)
            .await?
        || store
            .recently_deleted_retains_file_in_transaction(tx, &file.file.hash)
            .await?
    {
        return Err(Refusal::LocalRetention.error());
    }
    let items = Store::item_file_obligations_in_transaction(tx, &file.file.hash, OBLIGATION_LIMIT)
        .await
        .map_err(weft_ingest::jobs::JobError::from)?;
    check_items(file, &items).map_err(Refusal::error)?;
    let jobs =
        JobStore::file_obligations_in_transaction(tx, &file.file.hash, OBLIGATION_LIMIT).await?;
    check_jobs(file, &jobs).map_err(Refusal::error)?;
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        let values = store
            .placement_file_obligations_in_transaction(tx, &file.file.hash, role, OBLIGATION_LIMIT)
            .await?;
        check_bindings(placement, role, &values).map_err(Refusal::error)?;
    }
    if store
        .first_retention_in_transaction(tx, &file.file.hash)
        .await?
        .is_some()
    {
        return Err(Refusal::LocalRetention.error());
    }
    Ok(())
}

fn exact_item(item: &Item, file: &PublishedFile) -> bool {
    item.summary.id == file.item_id
        && item.summary.alive
        && item.summary.kind == ItemContentKind::File
        && item.summary.file.as_ref() == Some(&file.file)
}

pub(super) fn check_items(
    file: &PublishedFile,
    set: &ItemFileObligations,
) -> std::result::Result<(), Refusal> {
    if set.hash != file.file.hash {
        return Err(Refusal::Conflict);
    }
    if set.items.len() + set.local.len() > OBLIGATION_LIMIT as usize {
        return Err(Refusal::Capacity);
    }
    if set.local.iter().any(|row| row.local.selected) {
        return Err(Refusal::Selected);
    }
    if set.items.len() != 1 {
        return Err(Refusal::SharedReference);
    }
    let only = &set.items[0];
    if &only.space != file.space() || !exact_item(&only.item, file) {
        return Err(Refusal::SharedReference);
    }
    for row in &set.local {
        if &row.space != file.space()
            || row.local.item_id != file.item_id
            || row.local.hash != file.file.hash
            || row
                .current
                .as_ref()
                .is_none_or(|item| !exact_item(item, file))
        {
            return Err(Refusal::SharedReference);
        }
        if !matches!(
            row.local.status,
            LocalFileStatus::Ready | LocalFileStatus::Missing
        ) {
            return Err(Refusal::RecoveryObligation);
        }
    }
    Ok(())
}

fn exact_object(object: &PublicationObject, file: &PublishedFile) -> bool {
    object.reference.namespace == file.publication.key.namespace
        && object.reference.publication_scope == file.publication.publication_scope
        && object.reference.target_key == file.target_key
        && object.item_id == file.item_id
        && object.source_version == file.target.version
        && object.kind == ItemContentKind::File
        && object.file.as_ref() == Some(&file.file)
        && object.revision != 0
}

fn exact_target(row: &JobTargetFileObligation, file: &PublishedFile) -> bool {
    let JobRecord::Full(job) = &row.job else {
        return false;
    };
    let (Some(completed), Some(publication), Some(intent)) =
        (&row.completion, &row.target.publication, &row.target.intent)
    else {
        return false;
    };
    let Ok(digest) = file.publication.digest() else {
        return false;
    };
    row.role == JobTargetFileRole::CompletedSource
        && job.state == JobState::Completed
        && job.request == file.publication
        && job.request_digest == digest
        && job.targets == 1
        && job.published_files == 1
        && job.published_bytes == file.file.size
        && job.root_target.as_ref() == Some(&file.target_key)
        && row.publication_scope == file.publication.publication_scope
        && row.target_node == file.publication.target_node
        && row.plugin_id == file.publication.plugin_id
        && &row.space == file.space()
        && row.target.key == file.target_key
        && row.target.source == file.target
        && row.target.sealed
        && row.target.item_id.as_ref() == Some(&file.item_id)
        && intent.file.as_ref() == Some(&file.file)
        && exact_object(&publication.object, file)
        && completed.key == file.publication.key
        && completed.request_digest == digest
        && completed.root == publication.object.reference
        && completed.root_item_id == file.item_id
        && completed.root_object_revision == publication.object.revision
        && completed.targets == 1
        && completed.published_files == 1
        && completed.published_bytes == file.file.size
}

pub(super) fn check_jobs(
    file: &PublishedFile,
    set: &JobFileObligations,
) -> std::result::Result<(), Refusal> {
    if set.hash != file.file.hash {
        return Err(Refusal::Conflict);
    }
    if set.targets.len() + set.publications.len() + set.unresolved_jobs.len()
        > OBLIGATION_LIMIT as usize
    {
        return Err(Refusal::Capacity);
    }
    if !set.unresolved_jobs.is_empty()
        || set
            .targets
            .iter()
            .any(|r| r.role != JobTargetFileRole::CompletedSource)
    {
        return Err(Refusal::RecoveryObligation);
    }
    // Exactly the candidate's original target/publication lineage is exempt.
    // Another completed job with identical bytes is still another obligation.
    if set.targets.len() != 1 || !exact_target(&set.targets[0], file) {
        return Err(Refusal::SharedReference);
    }
    let object = &set.targets[0]
        .target
        .publication
        .as_ref()
        .ok_or(Refusal::Conflict)?
        .object;
    if set.publications.len() != 1 {
        return Err(Refusal::SharedReference);
    }
    let row = &set.publications[0];
    if row.object != *object
        || !exact_object(&row.object, file)
        || &row.space != file.space()
        || row.target_node != file.publication.target_node
        || row.plugin_id != file.publication.plugin_id
    {
        return Err(Refusal::SharedReference);
    }
    Ok(())
}

pub(super) fn check_bindings(
    placement: &PlacementSnapshot,
    role: PlacementFileRole,
    values: &[PlacementFileObligation],
) -> std::result::Result<(), Refusal> {
    if values.len() > OBLIGATION_LIMIT as usize {
        return Err(Refusal::Capacity);
    }
    let artifact = placement.artifact().ok_or(Refusal::Conflict)?;
    let expected = match role {
        PlacementFileRole::Original if artifact.original.file.hash != artifact.output.file.hash => {
            0
        }
        _ => 1,
    };
    if values.len() != expected {
        return Err(Refusal::SharedReference);
    }
    for value in values {
        if value.key != placement.intent.key
            || value.placement_digest != placement.placement_digest
            || value.role != role
            || value.file != artifact.output
            || (role == PlacementFileRole::Original && artifact.original != artifact.output)
        {
            return Err(Refusal::SharedReference);
        }
    }
    Ok(())
}
