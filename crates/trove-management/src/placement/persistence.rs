use super::*;
use crate::{Error, Management, ManagementStore, Result, api::record, store};
use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait, IntoActiveModel};
use std::sync::Arc;
use weft_ingest::jobs::{JobRecord, JobState, JobStore};

impl Management {
    pub async fn set_placement_recovery(&self, processor: PlacementRecovery) -> Result<()> {
        let _work = if self.is_owner_active() {
            self.admit_work()?
        } else {
            self.continue_work()?
        };
        *self.placement_recovery.lock().expect("placement recovery") = Some(processor);
        if self.is_owner_active() {
            self.dispatch_recovery(None).await
        } else {
            Ok(())
        }
    }

    pub async fn cancel_placement(
        &self,
        key: &PlacementKey,
    ) -> std::result::Result<crate::api::Job, crate::Failure> {
        self.store
            .placement(key)
            .await
            .map_err(|error| crate::Failure::record(error, "cancel_placement"))?;
        self.cancel(&key.job.command_id).await
    }
    /// Freeze the binding, placement and idempotent ingest submission in one transaction.
    pub async fn submit_placement(&self, intent: PlacementIntent) -> Result<PlacementSnapshot> {
        let _work = self.admit_work()?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let intent = intent.canonical()?;
        let submit = intent.submit();
        let frozen_view = self.resolve_submit_frozen_view(&submit).await;
        let binding = self
            .store
            .bind_file_job_with_frozen_view(submit, Some(intent), frozen_view)
            .await?;
        binding.placement.ok_or(Error::Schema)
    }

    /// The original admission owns both download and the host's processing tail.
    pub async fn start_placement(
        &self,
        key: &PlacementKey,
        start: crate::api::Start,
        processor: (Arc<dyn PlacementProcessor>, weft_core::files::FileUse),
    ) -> Result<crate::Execution> {
        let _work = self.admit_work()?;
        let binding = self.store.placement_binding(key).await?;
        if binding.request.key.command_id != start.command_id {
            return Err(Error::Conflict);
        }
        self.start_file(start, Some(processor), Some(binding), None)
            .await
    }
}

impl ManagementStore {
    /// Fence a new processing attempt against the frozen Source revision.
    /// Recovery of an already published artifact does not call this entry.
    pub async fn require_placement_source(&self, key: &PlacementKey) -> Result<()> {
        let binding = self.placement_binding(key).await?;
        self.check_placement_source(&binding).await
    }

    pub async fn placement(&self, key: &PlacementKey) -> Result<PlacementSnapshot> {
        self.placement_binding(key)
            .await?
            .placement
            .ok_or(Error::Conflict)
    }

    async fn placement_binding(&self, key: &PlacementKey) -> Result<store::Binding> {
        key.validate()?;
        if key.execution_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        let binding = self.binding(&key.job.command_id).await?;
        let placement = binding.placement.as_ref().ok_or(Error::Conflict)?;
        placement.validate_binding(&binding)?;
        if &placement.intent.key != key {
            return Err(Error::Conflict);
        }
        Ok(binding)
    }

    /// Check immediately inside the original admitted future, before any new
    /// provider call. Published fixed artifacts do not require source credentials.
    pub(crate) async fn check_placement_source(&self, binding: &store::Binding) -> Result<()> {
        let Some(placement) = &binding.placement else {
            return Ok(());
        };
        placement.validate_binding(binding)?;
        let source = store::read(&self.connection, "source", &binding.source_id).await?;
        if source.revision != binding.source_revision {
            return Err(Error::Conflict);
        }
        let Some(record::Value::Source(source)) = source.value else {
            return Err(Error::Schema);
        };
        if source.execution_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        if !source.enabled {
            return Err(Error::Disabled);
        }
        Ok(())
    }

    /// Trusted same-host processor boundary. The metadata lock serializes the
    /// bounded state transition with the original binding; weft-ingest proof is reread
    /// on this transaction. No provider, CAS or network work runs under the lock.
    pub async fn record_processing(
        &self,
        key: &PlacementKey,
        expected: &ProcessingState,
        next: ProcessingState,
    ) -> Result<PlacementSnapshot> {
        key.validate()?;
        if key.execution_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = store::entities::binding::Entity::find_by_id(key.job.command_id.clone())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut binding = store::binding_projection::decode(&row)?;
            let old = binding.placement.as_ref().ok_or(Error::Conflict)?;
            old.validate_binding(&binding)?;
            if &old.intent.key != key {
                return Err(Error::Conflict);
            }
            if old.processing == next {
                return Ok(old.clone());
            }
            if &old.processing != expected || !transition(expected, &next) {
                return Err(Error::Conflict);
            }
            let mut updated = old.clone();
            updated.processing = next;
            updated.validate_binding(&binding)?;
            check_processing(&tx, &updated).await?;
            binding.placement = Some(updated.clone());
            let mut row = row.into_active_model();
            store::binding_projection::set(&mut row, &binding)?;
            row.update(&tx).await?;
            Ok(updated)
        }
        .await;
        store::finish(tx, result).await
    }
}

fn transition(old: &ProcessingState, next: &ProcessingState) -> bool {
    match (old, next) {
        (ProcessingState::Pending, ProcessingState::OriginalReady { .. }) => true,
        (
            ProcessingState::OriginalReady { original },
            ProcessingState::RemuxPrepared { prepared },
        ) => original.as_ref() == &prepared.original,
        (ProcessingState::OriginalReady { original }, ProcessingState::Fixed { artifact }) => {
            original.as_ref() == &artifact.original && artifact.remux.is_none()
        }
        (ProcessingState::RemuxPrepared { prepared }, ProcessingState::Fixed { artifact }) => {
            prepared.original == artifact.original
                && prepared.publication == artifact.output.publication
                && artifact.remux.as_ref().is_some_and(|ready| {
                    ready.producer == prepared.request.expected_producer
                        && ready.streams == prepared.request.streams
                        && ready.recipe_key == prepared.recipe_key
                })
        }
        _ => false,
    }
}

pub(crate) async fn check_processing(
    connection: &impl ConnectionTrait,
    placement: &PlacementSnapshot,
) -> Result<()> {
    // Original recovery consumes a real publication without changing its weft-ingest
    // cancellation. Remux still requires Completed at every publication boundary.
    let cancelled_original = placement.intent.processing == Processing::Original;
    match &placement.processing {
        ProcessingState::Pending => Ok(()),
        ProcessingState::OriginalReady { original } => {
            check_publication(connection, original, cancelled_original).await
        }
        ProcessingState::RemuxPrepared { prepared } => {
            check_publication(connection, &prepared.original, false).await
        }
        ProcessingState::Fixed { artifact } => {
            check_publication(connection, &artifact.original, cancelled_original).await?;
            check_publication(connection, &artifact.output, cancelled_original).await
        }
    }
}

async fn check_publication(
    connection: &impl ConnectionTrait,
    file: &PublishedFile,
    cancelled_original: bool,
) -> Result<()> {
    file.validate()?;
    let JobRecord::Full(job) =
        JobStore::query_connection(connection, &file.publication.key).await?
    else {
        return Err(Error::Evidence(
            "placement requires retained detailed ingest publication",
        ));
    };
    if job.request != file.publication
        || job.request_digest != file.publication.digest()?
        || !(job.state == JobState::Completed
            || cancelled_original && job.state == JobState::Cancelled)
        || job.targets != 1
        || job.published_files != 1
        || job.published_bytes != file.file.size
        || job.root_target.as_ref() != Some(&file.target_key)
    {
        return Err(Error::Evidence(
            "placement publication is not one terminal exact file",
        ));
    }
    let target =
        JobStore::target_connection(connection, &file.publication.key, &file.target_key).await?;
    let published = target
        .publication
        .as_ref()
        .ok_or(Error::Evidence("ingest publication receipt missing"))?;
    if target.source != file.target
        || target.item_id.as_ref() != Some(&file.item_id)
        || target
            .intent
            .as_ref()
            .and_then(|intent| intent.file.as_ref())
            != Some(&file.file)
        || !target.sealed
        || published.object.item_id != file.item_id
        || published.object.source_version != file.target.version
        || published.object.file.as_ref() != Some(&file.file)
    {
        return Err(Error::Evidence(
            "ingest publication receipt conflicts with artifact",
        ));
    }
    Ok(())
}
