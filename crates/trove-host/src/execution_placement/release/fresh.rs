use super::*;
use trove_management::placement::retention::{
    RetentionFailure, RetentionRequest, SaveState, covers,
};
use weft_core::{files::FileReader, items::GetItem};

pub(super) async fn prepare(
    owner: &Owner,
    files: &ManagedFiles,
    store: &ManagementStore,
    placement: &mut PlacementSnapshot,
    targets: &[Arc<dyn RetentionTarget>],
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
) -> Result<(ReleaseRecord, FileReader)> {
    let artifact = placement.artifact().cloned().ok_or(Error::Conflict)?;
    artifact.validate()?;
    if placement
        .intent
        .save_node_ids
        .contains(&placement.intent.key.execution_node_id)
    {
        return Err(Refusal::LocalRetention.error());
    }
    if artifact.original.file.hash == artifact.output.file.hash
        && artifact.original != artifact.output
    {
        return Err(Refusal::SharedReference.error());
    }
    let file = &artifact.output;
    let state = owner.item_state(file.space().clone()).await.map_err(rpc)?;
    if state.key != *file.space() || !covers(&state.applied_version, &file.required_applied) {
        return Err(Error::Conflict);
    }
    if let ReleaseState::Prepared(old) = &placement.release {
        old.validate(placement)?;
        if old.space_epoch != state.epoch {
            return Err(Error::Conflict);
        }
    }
    if owner
        .item_get_file_meta(GetItem {
            space: file.space().clone(),
            item_id: file.item_id.clone(),
        })
        .await
        .map_err(rpc)?
        != file.file
    {
        return Err(Error::Conflict);
    }
    let pin = files.open_reader(&file.file.hash).await.map_err(cas)?;
    if pin.manifest().hash != file.file.hash || pin.manifest().size != file.file.size {
        return Err(Refusal::Integrity.error());
    }
    files.ready_path(&file.file.hash).await.map_err(cas)?;
    let mut records = Vec::with_capacity(placement.intent.save_node_ids.len());
    for node in placement.intent.save_node_ids.clone() {
        stop(cancel, shutdown)?;
        let mut matching = targets.iter().filter(|target| target.node_id() == node);
        let target = matching.next();
        if matching.next().is_some() {
            return Err(Error::Conflict);
        }
        let request = RetentionRequest {
            artifact: artifact.clone(),
            save_node_ids: placement.intent.save_node_ids.clone(),
            target_node_id: node.clone(),
            space_epoch: state.epoch.clone(),
        };
        request.validate()?;
        let previous = placement
            .saves
            .iter()
            .find(|saved| saved.node_id == node)
            .cloned()
            .ok_or(Error::Schema)?;
        let mut running = previous;
        running.state = SaveState::Ensuring;
        running.request_digest = Some(request.digest()?);
        let expected = placement
            .saves
            .iter()
            .find(|saved| saved.node_id == node)
            .ok_or(Error::Schema)?;
        *placement = store
            .record_save(&request, expected, running.clone())
            .await?;
        // Always Ensure, including previously Retained/Prepared attempts. This
        // owned await is never selected away; the adapter cancels and joins its
        // original work before it returns. Get cannot satisfy this boundary.
        let result = match target {
            Some(target) => {
                target
                    .ensure(request.clone(), cancel.clone(), shutdown.clone())
                    .await
            }
            None => Err(Refusal::TargetsNotFresh.error()),
        }
        .and_then(|record| {
            if record.request != request || record.request_digest != request.digest()? {
                return Err(Error::Conflict);
            }
            record.current_receipt()?.validate(&request)?;
            Ok(record)
        });
        let mut next = running.clone();
        match result {
            Ok(record) => {
                next.state = SaveState::Retained;
                next.receipt = Some(record.current_receipt()?.clone());
                *placement = store.record_save(&request, &running, next).await?;
                records.push(record);
            }
            Err(primary) => {
                let reason = RetentionFailure::from_error(&primary);
                next.state = if reason == RetentionFailure::Cancelled {
                    SaveState::Cancelled
                } else {
                    SaveState::Failed
                };
                next.first_error.get_or_insert(reason);
                let checkpoint = store.record_save(&request, &running, next).await;
                return match checkpoint {
                    Ok(updated) => {
                        *placement = updated;
                        Err(primary)
                    }
                    Err(cleanup) => Err(Error::Cleanup {
                        cause: Arc::new(primary),
                        cleanup: Arc::new(cleanup),
                    }),
                };
            }
        }
    }
    stop(cancel, shutdown)?;
    let record = ReleaseRecord::from_ensures(placement, state.epoch, records)?;
    Ok((record, pin))
}
