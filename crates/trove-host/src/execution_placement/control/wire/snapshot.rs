use super::*;
use trove_management::placement::{
    release::{Refusal, ReleaseRecord},
    retention::{RetentionFailure, RetentionRequest},
};

mod states;

impl TryFrom<pb::PreparedRemux> for PreparedRemux {
    type Error = ConnectError;
    fn try_from(v: pb::PreparedRemux) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            original: v.original.into_option().ok_or_else(missing)?.try_into()?,
            request: v.request.into_option().ok_or_else(missing)?.try_into()?,
            publication: shared::publication(v.publication.into_option().ok_or_else(missing)?)?,
            recipe_key: v.recipe_key,
        };
        value.original.validate().map_err(rejected)?;
        hash(&value.recipe_key)?;
        Ok(value)
    }
}
impl TryFrom<PreparedRemux> for pb::PreparedRemux {
    type Error = ConnectError;
    fn try_from(v: PreparedRemux) -> Result<Self, Self::Error> {
        v.original.validate().map_err(rejected)?;
        v.publication.validate().map_err(|_| missing())?;
        hash(&v.recipe_key)?;
        let value = Self {
            original: Some(v.original.try_into()?).into(),
            request: Some(v.request.try_into()?).into(),
            publication: Some(v.publication.into()).into(),
            recipe_key: v.recipe_key,
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::PlacementSnapshot> for PlacementSnapshot {
    type Error = ConnectError;
    fn try_from(v: pb::PlacementSnapshot) -> Result<Self, Self::Error> {
        checked(&v)?;
        if v.saves.len() > MAX_SAVE_NODES {
            return Err(missing());
        }
        let processing = match v.processing.ok_or_else(missing)? {
            pb::placement_snapshot::Processing::Pending(v) => {
                checked(v.as_ref())?;
                ProcessingState::Pending
            }
            pb::placement_snapshot::Processing::OriginalReady(v) => {
                ProcessingState::OriginalReady {
                    original: Box::new((*v).try_into()?),
                }
            }
            pb::placement_snapshot::Processing::RemuxPrepared(v) => {
                ProcessingState::RemuxPrepared {
                    prepared: Box::new((*v).try_into()?),
                }
            }
            pb::placement_snapshot::Processing::Fixed(v) => ProcessingState::Fixed {
                artifact: Box::new((*v).try_into()?),
            },
        };
        let value = Self {
            intent: v.intent.into_option().ok_or_else(missing)?.try_into()?,
            placement_digest: v.placement_digest,
            p12_digest: v.p12_digest,
            processing,
            saves: v
                .saves
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            release: v.release.into_option().ok_or_else(missing)?.try_into()?,
        };
        validate(&value)?;
        Ok(value)
    }
}
impl TryFrom<PlacementSnapshot> for pb::PlacementSnapshot {
    type Error = ConnectError;
    fn try_from(v: PlacementSnapshot) -> Result<Self, Self::Error> {
        validate(&v)?;
        let processing = match v.processing {
            ProcessingState::Pending => {
                pb::placement_snapshot::Processing::Pending(pb::Empty::default().into())
            }
            ProcessingState::OriginalReady { original } => {
                pb::placement_snapshot::Processing::OriginalReady(
                    retention::PublishedFile::try_from(*original)?.into(),
                )
            }
            ProcessingState::RemuxPrepared { prepared } => {
                pb::placement_snapshot::Processing::RemuxPrepared(
                    pb::PreparedRemux::try_from(*prepared)?.into(),
                )
            }
            ProcessingState::Fixed { artifact } => pb::placement_snapshot::Processing::Fixed(
                retention::FixedArtifact::try_from(*artifact)?.into(),
            ),
        };
        let value = Self {
            intent: Some(v.intent.try_into()?).into(),
            placement_digest: v.placement_digest,
            p12_digest: v.p12_digest,
            processing: Some(processing),
            saves: v
                .saves
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            release: Some(v.release.try_into()?).into(),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}

// Structural checks for output consumers. Durable truth still comes only from
// Management's full binding validator; a returned receipt is never a fresh ACK.
fn validate(v: &PlacementSnapshot) -> Result<(), ConnectError> {
    if v.intent.clone().canonical().map_err(rejected)? != v.intent
        || v.intent.digest().map_err(rejected)? != v.placement_digest
        || v.saves.iter().map(|s| &s.node_id).collect::<Vec<_>>()
            != v.intent.save_node_ids.iter().collect::<Vec<_>>()
    {
        return Err(ConnectError::data_loss("placement snapshot identity"));
    }
    hash(&v.p12_digest)?;
    let original = match &v.processing {
        ProcessingState::Pending => None,
        ProcessingState::OriginalReady { original } => Some(original.as_ref()),
        ProcessingState::RemuxPrepared { prepared } => {
            prepared.request.validate()?;
            prepared.publication.validate().map_err(|_| missing())?;
            hash(&prepared.recipe_key)?;
            let Processing::Mp4StreamCopy { streams } = &v.intent.processing else {
                return Err(missing());
            };
            if &prepared.request.streams != streams
                || prepared.request.source.source_item_id != prepared.original.item_id
                || prepared.request.source.expected != prepared.original.file
                || prepared.request.source.workspace_id != prepared.original.space().workspace_id
                || prepared.publication.space != *prepared.original.space()
                || prepared.publication.target_node != v.intent.key.execution_node_id
                || prepared.publication.plugin_id != "weft.media-derive"
                || prepared.publication.artifact != prepared.request.expected_producer.artifact
            {
                return Err(missing());
            }
            Some(&prepared.original)
        }
        ProcessingState::Fixed { artifact } => {
            artifact.validate().map_err(rejected)?;
            if artifact.key != v.intent.key {
                return Err(missing());
            }
            match (&v.intent.processing, &artifact.remux) {
                (Processing::Original, None) => {}
                (Processing::Mp4StreamCopy { streams }, Some(ready))
                    if *streams == ready.streams => {}
                _ => return Err(missing()),
            }
            Some(&artifact.original)
        }
    };
    if let Some(original) = original {
        original.validate().map_err(rejected)?;
        let target = &v.intent.expected_root;
        if original.publication.key != v.intent.key.job
            || original.publication.target_node != v.intent.key.execution_node_id
            || original.publication.digest().map_err(|_| missing())? != v.p12_digest
            || original.target.id != target.id
            || original.target.version != target.version
            || original.target.size != target.size
            || original.target.directory != target.directory
        {
            return Err(missing());
        }
    }
    for save in &v.saves {
        if save.state == SaveState::Pending {
            if save.request_digest.is_some() || save.receipt.is_some() || save.first_error.is_some()
            {
                return Err(missing());
            }
            continue;
        }
        let artifact = v.artifact().ok_or_else(missing)?;
        hash(save.request_digest.as_deref().ok_or_else(missing)?)?;
        if let Some(receipt) = &save.receipt {
            save.validate(&RetentionRequest {
                artifact: artifact.clone(),
                save_node_ids: v.intent.save_node_ids.clone(),
                target_node_id: save.node_id.clone(),
                space_epoch: receipt.space_epoch.clone(),
            })
            .map_err(rejected)?;
        } else if save.state == SaveState::Retained {
            return Err(missing());
        }
        if matches!(save.state, SaveState::Failed | SaveState::Cancelled)
            && save.first_error.is_none()
        {
            return Err(missing());
        }
    }
    match &v.release {
        ReleaseState::Pending => {}
        ReleaseState::Prepared(record) => record.validate(v).map_err(rejected)?,
        ReleaseState::Released(record) => {
            record.validate(v).map_err(rejected)?;
            if record.last_refusal.is_some() {
                return Err(missing());
            }
        }
    }
    Ok(())
}
