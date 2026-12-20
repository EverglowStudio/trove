//! File roles projected on the original binding, never a second obligation log.
#[cfg(test)]
mod contracts;

use super::{
    Binding, CaptureWriteback, decode_binding, encode, encode_binding, entities::binding, job_key,
    uuid,
};
use crate::{
    Error, Result,
    api::Submit,
    placement::{
        PlacementFileRole, PlacementSnapshot, ProcessingState, PublishedFile, ReleaseState,
    },
};
use sea_orm::{ConnectionTrait, DatabaseTransaction, Set, sea_query::Index};

pub(crate) fn check_hash(hash: &str) -> Result<()> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::Invalid("invalid file obligation hash"));
    }
    Ok(())
}

pub(crate) fn file(
    placement: &PlacementSnapshot,
    role: PlacementFileRole,
) -> Option<&PublishedFile> {
    // Future release states require an explicit classification here.
    match &placement.release {
        ReleaseState::Pending | ReleaseState::Prepared(_) | ReleaseState::Released(_) => {}
    }
    match (&placement.processing, role) {
        (ProcessingState::Pending, _) => None,
        (ProcessingState::OriginalReady { original }, PlacementFileRole::Original) => {
            Some(original)
        }
        (ProcessingState::RemuxPrepared { prepared }, PlacementFileRole::Original) => {
            Some(&prepared.original)
        }
        (
            ProcessingState::OriginalReady { .. } | ProcessingState::RemuxPrepared { .. },
            PlacementFileRole::Output,
        ) => None,
        (ProcessingState::Fixed { artifact }, PlacementFileRole::Original) => {
            Some(&artifact.original)
        }
        (ProcessingState::Fixed { artifact }, PlacementFileRole::Output) => Some(&artifact.output),
    }
}

fn validate(value: &Binding) -> Result<()> {
    value.request.validate().map_err(|_| Error::Schema)?;
    uuid(&value.source_id).map_err(|_| Error::Schema)?;
    if (value.source_revision == 0) != value.request.incremental.is_some()
        || value.source_revision > i64::MAX as u64
        || value.request.key != job_key(&value.request.key.command_id).map_err(|_| Error::Schema)?
        || value.request.space.app_id != "trove"
        || value.capture_writeback.is_some()
            && (value.placement.is_some()
                || value.recovery_start.is_some()
                || value.request.incremental.is_some())
    {
        return Err(Error::Schema);
    }
    if let Some(CaptureWriteback::Published { receipt, .. }) = &value.capture_writeback {
        uuid(&receipt.operation_id).map_err(|_| Error::Schema)?;
        uuid(&receipt.canonical_item_id).map_err(|_| Error::Schema)?;
        weft_storage::items::publication::validate_publication_file(&receipt.file)
            .map_err(|_| Error::Schema)?;
        if receipt.catalog_revision == 0
            || receipt.catalog_revision > i64::MAX as u64
            || receipt.file.size > value.request.max_file_bytes
        {
            return Err(Error::Schema);
        }
    }
    if let Some(replay) = &value.capture_replay {
        if value.placement.is_some()
            || value.recovery_start.is_some()
            || value.request.incremental.is_some()
        {
            return Err(Error::Schema);
        }
        replay
            .validate_non_secret(&value.request.plugin_id, &value.request.source)
            .map_err(|_| Error::Schema)?;
    }
    if let Some(replaced_by) = &value.replaced_by_command_id {
        uuid(replaced_by).map_err(|_| Error::Schema)?;
        if replaced_by == &value.request.key.command_id
            || value.placement.is_some()
            || value.request.incremental.is_some()
        {
            return Err(Error::Schema);
        }
    }
    if let Some(replaces) = &value.replaces_command_id {
        uuid(replaces).map_err(|_| Error::Schema)?;
        if replaces == &value.request.key.command_id
            || value.placement.is_some()
            || value.request.incremental.is_some()
        {
            return Err(Error::Schema);
        }
    }
    match &value.placement {
        Some(placement) => placement.validate_binding(value).map_err(|_| Error::Schema),
        None if value.request.expected_root.is_none() => Ok(()),
        None => Err(Error::Schema),
    }
}

fn release_phase(value: &Binding) -> Option<&'static str> {
    value
        .capture_writeback
        .as_ref()
        .map(CaptureWriteback::phase)
        .or_else(|| crate::placement::release::phase(value.placement.as_ref()))
}

fn columns(value: &Binding, role: PlacementFileRole) -> Result<(Option<String>, Option<i64>)> {
    let candidate = match (&value.capture_writeback, role) {
        (
            Some(CaptureWriteback::Published {
                receipt,
                acknowledged: false,
            }),
            PlacementFileRole::Original,
        ) => Some(&receipt.file),
        _ => value
            .placement
            .as_ref()
            .and_then(|p| file(p, role))
            .map(|f| &f.file),
    };
    match candidate {
        Some(file) => Ok((
            Some(file.hash.clone()),
            Some(i64::try_from(file.size).map_err(|_| Error::Schema)?),
        )),
        None => Ok((None, None)),
    }
}

/// Every insert/update sets the payload and both role pairs together.
pub(crate) fn set(row: &mut binding::ActiveModel, value: &Binding) -> Result<()> {
    validate(value)?;
    let original = columns(value, PlacementFileRole::Original)?;
    let output = columns(value, PlacementFileRole::Output)?;
    row.payload = Set(encode_binding(value)?);
    row.original_hash = Set(original.0);
    row.original_size = Set(original.1);
    row.output_hash = Set(output.0);
    row.output_size = Set(output.1);
    row.release_phase = Set(release_phase(value).map(str::to_owned));
    Ok(())
}

/// A stored envelope must agree with its original identity and every projection.
pub(crate) fn decode(row: &binding::Model) -> Result<Binding> {
    let value = decode_binding(&row.payload)?;
    validate(&value)?;
    let original = columns(&value, PlacementFileRole::Original)?;
    let output = columns(&value, PlacementFileRole::Output)?;
    let digest = match &value.placement {
        Some(placement) => placement.placement_digest.clone(),
        None if value.request.incremental.is_some() => value.request.digest()?,
        None => {
            let submit = Submit {
                command_id: value.request.key.command_id.clone(),
                source_id: value.source_id.clone(),
                artifact: value.request.artifact.clone(),
                max_file_bytes: value.request.max_file_bytes,
                start: Some(value.start_on_submit),
                browser_capture: value.browser_capture,
                ..Default::default()
            };
            blake3::hash(&encode(&submit).map_err(|_| Error::Schema)?)
                .to_hex()
                .to_string()
        }
    };
    if value.request.key.command_id != row.command_id
        || value.source_id != row.source_id
        || row.digest != digest
        || row.original_hash != original.0
        || row.original_size != original.1
        || row.output_hash != output.0
        || row.output_size != output.1
        || row.release_phase.as_deref() != release_phase(&value)
    {
        return Err(Error::Schema);
    }
    Ok(value)
}

pub(crate) async fn create_indexes(tx: &DatabaseTransaction) -> Result<()> {
    for (name, column) in [
        ("trove_binding_original_hash", binding::Column::OriginalHash),
        ("trove_binding_output_hash", binding::Column::OutputHash),
        ("trove_binding_release_phase", binding::Column::ReleasePhase),
    ] {
        tx.execute(
            Index::create()
                .name(name)
                .table(binding::Entity)
                .col(column)
                .col(binding::Column::CommandId),
        )
        .await?;
    }
    Ok(())
}
