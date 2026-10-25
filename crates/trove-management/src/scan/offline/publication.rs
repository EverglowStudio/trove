//! Cross-schema checks borrow the caller's connection or metadata transaction.
//! Only original weft-ingest command/target records are consulted, never latest objects.
use super::*;
use weft_storage::jobs::{JobError, JobRecord, JobState, JobStore, SubmitJob};

pub(super) async fn check(
    db: &impl ConnectionTrait,
    run: &run::Model,
    row: &record::Model,
    recovering: bool,
) -> Result<()> {
    let Some(bytes) = &row.job_request else {
        return Ok(());
    };
    let request: SubmitJob = decode(bytes)?;
    let command: PrepareScan = decode(&run.request)?;
    if request.key.namespace != "trove"
        || request.target_node != run.node_id
        || request.publication_scope != super::super::publication_scope(&command.execution)?
        || request.plugin_id != command.execution.binding.provider.provider_id
        || request.artifact != command.execution.binding.provider.artifact
        || request.space.app_id != "trove"
        || request.space.workspace_id != command.execution.binding.workspace_id
    {
        return Err(Error::Schema);
    }
    let outcome = outcome::Entity::find_by_id((run.command_id.clone(), row.ordinal))
        .one(db)
        .await?;
    let saved = target_proof::Entity::find()
        .filter(target_proof::Column::ScanId.eq(&run.command_id))
        .filter(target_proof::Column::Ordinal.eq(row.ordinal))
        .count(db)
        .await?;
    if !row.job_submitted && (saved > 0 || outcome.is_some()) {
        return Err(Error::Schema);
    }
    let job = match JobStore::query_connection(db, &request.key).await {
        Ok(job) => job,
        Err(JobError::NotFound) if !row.job_submitted && outcome.is_none() && saved == 0 => {
            return Ok(());
        }
        Err(JobError::NotFound) => return Err(Error::Schema),
        Err(error) => return Err(error.into()),
    };
    if job.key() != &request.key
        || job.request_digest() != request.digest()?
        || request.target_node != run.node_id
    {
        return Err(Error::Schema);
    }
    if !run.publication_started || !recovering && job.state() == JobState::Running {
        return Err(Error::Conflict);
    }
    match &job {
        JobRecord::Full(full) => {
            if full.request != request || saved > 0 && full.state != JobState::Completed {
                return Err(Error::Schema);
            }
        }
        JobRecord::Compacting(receipt) | JobRecord::Compacted(receipt) => {
            let result = outcome.as_ref().ok_or(Error::Schema)?;
            if result.kind != "published" {
                return Err(Error::Schema);
            }
            let proof: PublicationProof = decode(&result.proof)?;
            if &proof.terminal != receipt || saved != receipt.targets {
                return Err(Error::Schema);
            }
        }
    }
    let mut after = String::new();
    loop {
        let proofs = target_proof::Entity::find()
            .filter(target_proof::Column::ScanId.eq(&run.command_id))
            .filter(target_proof::Column::Ordinal.eq(row.ordinal))
            .filter(target_proof::Column::TargetKey.gt(&after))
            .order_by_asc(target_proof::Column::TargetKey)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if proofs.is_empty() {
            break;
        }
        for saved in proofs {
            let value: PublicationProof = decode(&saved.proof)?;
            match &job {
                JobRecord::Full(full) => {
                    let original =
                        JobStore::target_connection(db, &request.key, &saved.target_key).await?;
                    if original != value.target
                        || full.root_target.as_deref() != Some(&value.terminal.root.target_key)
                        || full.targets != value.terminal.targets
                        || full.placements != value.terminal.placements
                        || full.published_files != value.terminal.published_files
                        || full.published_bytes != value.terminal.published_bytes
                    {
                        return Err(Error::Schema);
                    }
                }
                JobRecord::Compacting(receipt) | JobRecord::Compacted(receipt) => {
                    if &value.terminal != receipt {
                        return Err(Error::Schema);
                    }
                    // Any retained target must still be the same original proof;
                    // NotFound is valid only because the terminal receipt and
                    // complete product proofs were retained before compaction.
                    match JobStore::target_connection(db, &request.key, &saved.target_key).await {
                        Ok(original) if original == value.target => {}
                        Err(JobError::NotFound) => {}
                        Ok(_) => return Err(Error::Schema),
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            after = saved.target_key;
        }
    }
    Ok(())
}
