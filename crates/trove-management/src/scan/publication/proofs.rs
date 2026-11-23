use super::*;
use weft_ingest::jobs::{PublicationEffect as IngestPublicationEffect, TargetSnapshot};
use weft_storage::items::ItemContentKind;

impl ManagementStore {
    pub(super) async fn save_scan_target_proof(
        &self,
        id: Uuid,
        owner: &str,
        record: &record::Model,
        request: &SubmitJob,
        terminal: &CompletedJobReceipt,
        target: &TargetSnapshot,
    ) -> Result<()> {
        let proof = proof(request, terminal, target)?;
        let bytes = encode(&proof)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let run = load_run(&tx, &id.to_string()).await?;
            check_owner(&run, owner)?;
            original_record(&tx, &run, record, request).await?;
            let key = (run.command_id.clone(), record.ordinal, target.key.clone());
            if let Some(old) = target_proof::Entity::find_by_id(key).one(&tx).await? {
                if old.proof != bytes {
                    return Err(Error::Conflict);
                }
                return Ok(());
            }
            target_proof::Entity::insert(target_proof::ActiveModel {
                scan_id: Set(run.command_id.clone()),
                ordinal: Set(record.ordinal),
                target_key: Set(target.key.clone()),
                job_command_id: Set(request.key.command_id.clone()),
                digest: Set(digest(&proof)?),
                proof: Set(bytes),
            })
            .exec_without_returning(&tx)
            .await?;
            let run_request: PrepareScan = decode(&run.request)?;
            save_object(&tx, &run_request.execution, &proof).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    pub(super) async fn save_scan_publication_outcome(
        &self,
        id: Uuid,
        owner: &str,
        record: &record::Model,
        request: &SubmitJob,
        terminal: &CompletedJobReceipt,
        root: &str,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut run = load_run(&tx, &id.to_string()).await?;
            check_owner(&run, owner)?;
            original_record(&tx, &run, record, request).await?;
            let count = target_proof::Entity::find()
                .filter(target_proof::Column::ScanId.eq(&run.command_id))
                .filter(target_proof::Column::Ordinal.eq(record.ordinal))
                .count(&tx)
                .await?;
            if count != terminal.targets || count == 0 {
                return Err(Error::Evidence("not all ingest targets have saved proofs"));
            }
            let saved = target_proof::Entity::find_by_id((
                run.command_id.clone(),
                record.ordinal,
                root.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Schema)?;
            let proof: PublicationProof = decode(&saved.proof)?;
            if proof.terminal != *terminal
                || proof.publication.object.reference != terminal.root
                || proof.publication.object.item_id != terminal.root_item_id
                || proof.publication.object.revision != terminal.root_object_revision
            {
                return Err(Error::Evidence("ingest root and terminal receipt differ"));
            }
            let expected = request.expected_root.as_ref().ok_or(Error::Schema)?;
            if !same_target(expected, &proof.source) {
                return Err(Error::Evidence(
                    "published root differs from frozen decision",
                ));
            }
            write_outcome(
                &tx,
                &mut run,
                record.ordinal,
                "published",
                Some(request),
                Some(root.to_owned()),
                saved.proof,
            )
            .await
        }
        .await;
        store::finish(tx, result).await
    }

    pub(in crate::scan) async fn save_scan_nonfile_outcome(
        &self,
        id: Uuid,
        owner: &str,
        record: &record::Model,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut run = load_run(&tx, &id.to_string()).await?;
            check_owner(&run, owner)?;
            let current = record::Entity::find_by_id((run.command_id.clone(), record.ordinal))
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            if current != *record {
                return Err(Error::Conflict);
            }
            let decision: Decision = decode(current.decision.as_deref().ok_or(Error::Schema)?)?;
            let (kind, outcome) = match decision.outcome {
                PreparedOutcome::Publish { .. } => return Err(Error::Schema),
                PreparedOutcome::MetadataOnly { evidence } => {
                    ("metadata_only", RecordedOutcome::MetadataOnly { evidence })
                }
                PreparedOutcome::ExcludedByPolicy { reason, evidence } => (
                    "excluded_by_policy",
                    RecordedOutcome::ExcludedByPolicy { reason, evidence },
                ),
                PreparedOutcome::VerifiedMissing { evidence } => (
                    "verified_missing",
                    RecordedOutcome::VerifiedMissing { evidence },
                ),
            };
            write_outcome(
                &tx,
                &mut run,
                record.ordinal,
                kind,
                None,
                None,
                encode(&outcome)?,
            )
            .await
        }
        .await;
        store::finish(tx, result).await
    }
}

async fn original_record(
    db: &impl ConnectionTrait,
    run: &run::Model,
    expected: &record::Model,
    request: &SubmitJob,
) -> Result<()> {
    let row = record::Entity::find_by_id((run.command_id.clone(), expected.ordinal))
        .one(db)
        .await?
        .ok_or(Error::Schema)?;
    if row != *expected
        || row.job_command_id.as_deref() != Some(&request.key.command_id)
        || row.job_request_digest.as_deref() != Some(&request.digest()?)
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

fn proof(
    request: &SubmitJob,
    terminal: &CompletedJobReceipt,
    target: &TargetSnapshot,
) -> Result<PublicationProof> {
    let publication = target
        .publication
        .clone()
        .ok_or(Error::Evidence("ingest target has no publication"))?;
    let intent = target
        .intent
        .clone()
        .ok_or(Error::Evidence("ingest target has no content intent"))?;
    // The original provider target determines directory semantics. A publication
    // receipt's content kind alone does not identify an arbitrary Item as a folder.
    let expected_content_kind = if target.source.directory {
        ItemContentKind::Metadata
    } else {
        ItemContentKind::File
    };
    if terminal.key != request.key
        || terminal.request_digest != request.digest()?
        || target.key != target.source.key()
        || publication.object.reference.namespace != request.key.namespace
        || publication.object.reference.publication_scope != request.publication_scope
        || publication.object.reference.target_key != target.key
        || target.item_id.as_deref() != Some(&publication.object.item_id)
        || publication.object.revision == 0
        || publication.object.source_version != target.source.version
        || publication.object.file != intent.file
        || publication.object.kind != expected_content_kind
        || target.source.directory && !target.enumerated
    {
        return Err(Error::Evidence("invalid original ingest target proof"));
    }
    if !target.source.directory {
        let file = intent
            .file
            .as_ref()
            .ok_or(Error::Evidence("published file lacks sealed bytes"))?;
        if !target.sealed
            || target.source.size != Some(file.size)
            || target.source.version.is_empty()
        {
            return Err(Error::Evidence(
                "published bytes differ from the source pin",
            ));
        }
    }
    if publication.effect == IngestPublicationEffect::Created && publication.item_receipt.is_none()
    {
        return Err(Error::Evidence("publication effect has no Item receipt"));
    }
    if let Some(receipt) = &publication.item_receipt
        && (!receipt.durable || !receipt.applied || receipt.sequence == 0)
    {
        return Err(Error::Evidence("Item receipt is not durable and applied"));
    }
    let projection = PublishedProof {
        version: VERSION,
        namespace: request.key.namespace.clone(),
        command_id: request.key.command_id.clone(),
        request_digest: unhex(&terminal.request_digest)?,
        target_key: target.key.clone(),
        publication_scope: request.publication_scope.clone(),
        canonical_id: target.source.id.clone(),
        object_revision: publication.object.revision,
        item_id: publication.object.item_id.clone(),
        source_version: target.source.version.clone(),
        intent_digest: unhex(&intent.digest)?,
        kind: if target.source.directory {
            PublishedKind::Folder
        } else {
            PublishedKind::File
        },
        file: publication.object.file.as_ref().map(|f| PublishedFile {
            hash: f.hash.clone(),
            size: f.size,
            media_type: f.media_type.clone(),
        }),
        effect: match publication.effect {
            IngestPublicationEffect::Created => protocol::PublicationEffect::Created,
            IngestPublicationEffect::Updated => protocol::PublicationEffect::Updated,
            IngestPublicationEffect::Unchanged => protocol::PublicationEffect::Unchanged,
        },
        item_receipt: publication.item_receipt.as_ref().map(|r| ItemReceiptProof {
            durable: r.durable,
            applied: r.applied,
            duplicate: r.duplicate,
            batch_id: r.batch_id.clone(),
            sequence: r.sequence,
        }),
    };
    Ok(PublicationProof {
        projection,
        target: target.clone(),
        terminal: terminal.clone(),
        source: target.source.clone(),
        intent,
        publication,
        edge_id: target.edge_id.clone(),
    })
}
fn same_target(a: &weft_ingest::jobs::SourceTarget, b: &weft_ingest::jobs::SourceTarget) -> bool {
    a.id == b.id && a.directory == b.directory && a.version == b.version && a.size == b.size
}

async fn save_object(
    tx: &DatabaseTransaction,
    execution: &protocol::Execution,
    proof: &PublicationProof,
) -> Result<()> {
    let publication = &proof.publication.object;
    let scope = publication_scope(execution)?;
    let key = proof.source.key();
    let old = object::Entity::find_by_id((scope.clone(), key.clone()))
        .one(tx)
        .await?;
    if let Some(old) = old {
        if old.canonical_id != proof.source.id
            || old.source_id != execution.binding.source.id.to_string()
            || old
                .item_id
                .as_ref()
                .is_some_and(|id| id != &publication.item_id)
        {
            return Err(Error::Conflict);
        }
        if old
            .object_revision
            .is_some_and(|revision| revision > publication.revision as i64)
        {
            return Ok(());
        }
        if old.object_revision == Some(number(publication.revision)?)
            && (old.source_version != proof.source.version
                || old.publication_ref.as_deref()
                    != Some(encode(&publication.reference)?.as_slice()))
        {
            return Err(Error::Conflict);
        }
        let mut active = old.into_active_model();
        active.item_id = Set(Some(publication.item_id.clone()));
        active.object_revision = Set(Some(number(publication.revision)?));
        active.source_version = Set(proof.source.version.clone());
        active.publication_ref = Set(Some(encode(&publication.reference)?));
        active.update(tx).await?;
    } else {
        object::Entity::insert(object::ActiveModel {
            publication_scope: Set(scope),
            key: Set(key),
            source_id: Set(execution.binding.source.id.to_string()),
            canonical_id: Set(proof.source.id.clone()),
            item_id: Set(Some(publication.item_id.clone())),
            object_revision: Set(Some(number(publication.revision)?)),
            source_version: Set(proof.source.version.clone()),
            publication_ref: Set(Some(encode(&publication.reference)?)),
        })
        .exec_without_returning(tx)
        .await?;
    }
    Ok(())
}

async fn write_outcome(
    tx: &DatabaseTransaction,
    run: &mut run::Model,
    ordinal: i64,
    kind: &str,
    job: Option<&SubmitJob>,
    target_key: Option<String>,
    proof: Vec<u8>,
) -> Result<()> {
    if let Some(old) = outcome::Entity::find_by_id((run.command_id.clone(), ordinal))
        .one(tx)
        .await?
    {
        if old.kind != kind || old.proof != proof {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    outcome::Entity::insert(outcome::ActiveModel {
        scan_id: Set(run.command_id.clone()),
        ordinal: Set(ordinal),
        kind: Set(kind.into()),
        job_command_id: Set(job.map(|j| j.key.command_id.clone())),
        request_digest: Set(job.map(SubmitJob::digest).transpose()?),
        target_key: Set(target_key),
        digest: Set(blake3::hash(&proof).to_hex().to_string()),
        proof: Set(proof),
    })
    .exec_without_returning(tx)
    .await?;
    run.outcomes = run.outcomes.checked_add(1).ok_or(Error::Capacity)?;
    run.revision = run.revision.checked_add(1).ok_or(Error::Capacity)?;
    run.clone()
        .into_active_model()
        .reset_all()
        .update(tx)
        .await?;
    Ok(())
}

pub(in crate::scan) async fn check_complete_outcomes(
    db: &impl ConnectionTrait,
    run: &run::Model,
) -> Result<()> {
    if run.outcomes != run.records {
        return Err(Error::Evidence("the window still has unresolved outcomes"));
    }
    let mut after = -1;
    let mut count = 0;
    loop {
        let rows = record::Entity::find()
            .filter(record::Column::ScanId.eq(&run.command_id))
            .filter(record::Column::Ordinal.gt(after))
            .order_by_asc(record::Column::Ordinal)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let outcome = outcome::Entity::find_by_id((run.command_id.clone(), row.ordinal))
                .one(db)
                .await?
                .ok_or(Error::Evidence("missing record outcome"))?;
            check_record_outcome(db, run, &row, &outcome).await?;
            if row.ordinal != count {
                return Err(Error::Schema);
            }
            count += 1;
            after = row.ordinal;
        }
    }
    if count != run.records {
        return Err(Error::Schema);
    }
    Ok(())
}

pub(in crate::scan) async fn check_record_outcome(
    db: &impl ConnectionTrait,
    run: &run::Model,
    row: &record::Model,
    outcome: &outcome::Model,
) -> Result<()> {
    if blake3::hash(&outcome.proof).to_hex().as_str() != outcome.digest {
        return Err(Error::Schema);
    }
    let decision: Decision = decode(row.decision.as_deref().ok_or(Error::Schema)?)?;
    if outcome.kind != "published"
        && (outcome.job_command_id.is_some()
            || outcome.request_digest.is_some()
            || outcome.target_key.is_some())
    {
        return Err(Error::Schema);
    }
    match decision.outcome {
        PreparedOutcome::Publish { target } => {
            if outcome.kind != "published" {
                return Err(Error::Schema);
            }
            let proof: PublicationProof = decode(&outcome.proof)?;
            let job: SubmitJob = decode(row.job_request.as_deref().ok_or(Error::Schema)?)?;
            check_saved(&job, &proof)?;
            let count = check_target_proofs(db, run, row).await?;
            let root = target_proof::Entity::find_by_id((
                run.command_id.clone(),
                row.ordinal,
                proof.source.key(),
            ))
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
            if count != proof.terminal.targets
                || root.proof != outcome.proof
                || outcome.job_command_id.as_deref() != Some(&job.key.command_id)
                || outcome.request_digest.as_deref() != Some(&job.digest()?)
                || outcome.target_key.as_deref() != Some(&proof.source.key())
            {
                return Err(Error::Schema);
            }
            if proof.terminal.key != job.key
                || proof.terminal.request_digest != job.digest()?
                || proof.source.id != target.id
                || proof.source.version != target.version
                || proof.source.directory != target.directory
                || proof.source.size != target.size
                || proof.terminal.root != proof.publication.object.reference
            {
                return Err(Error::Schema);
            }
        }
        PreparedOutcome::MetadataOnly { evidence } => {
            if outcome.kind != "metadata_only"
                || decode::<RecordedOutcome>(&outcome.proof)?
                    != (RecordedOutcome::MetadataOnly { evidence })
            {
                return Err(Error::Schema);
            }
        }
        PreparedOutcome::ExcludedByPolicy { reason, evidence } => {
            if outcome.kind != "excluded_by_policy"
                || decode::<RecordedOutcome>(&outcome.proof)?
                    != (RecordedOutcome::ExcludedByPolicy { reason, evidence })
            {
                return Err(Error::Schema);
            }
        }
        PreparedOutcome::VerifiedMissing { evidence } => {
            if outcome.kind != "verified_missing"
                || decode::<RecordedOutcome>(&outcome.proof)?
                    != (RecordedOutcome::VerifiedMissing { evidence })
            {
                return Err(Error::Schema);
            }
        }
    }
    Ok(())
}

fn check_saved(job: &SubmitJob, value: &PublicationProof) -> Result<()> {
    if value != &proof(job, &value.terminal, &value.target)? {
        return Err(Error::Schema);
    }
    Ok(())
}

pub(in crate::scan) async fn check_target_proofs(
    db: &impl ConnectionTrait,
    run: &run::Model,
    row: &record::Model,
) -> Result<u64> {
    let job: Option<SubmitJob> = row.job_request.as_deref().map(decode).transpose()?;
    let mut after = String::new();
    let mut count = 0;
    let mut terminal = None;
    loop {
        let rows = target_proof::Entity::find()
            .filter(target_proof::Column::ScanId.eq(&run.command_id))
            .filter(target_proof::Column::Ordinal.eq(row.ordinal))
            .filter(target_proof::Column::TargetKey.gt(&after))
            .order_by_asc(target_proof::Column::TargetKey)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for saved in rows {
            let job = job.as_ref().ok_or(Error::Schema)?;
            let value: PublicationProof = decode(&saved.proof)?;
            check_saved(job, &value)?;
            if saved.job_command_id != job.key.command_id
                || saved.target_key != value.source.key()
                || saved.digest != digest(&value)?
                || terminal
                    .as_ref()
                    .is_some_and(|previous| previous != &value.terminal)
            {
                return Err(Error::Schema);
            }
            if !run.publication_started {
                return Err(Error::Schema);
            }
            terminal = Some(value.terminal);
            count += 1;
            after = saved.target_key;
        }
    }
    if terminal
        .as_ref()
        .is_some_and(|receipt| count > receipt.targets)
    {
        return Err(Error::Schema);
    }
    Ok(count)
}

#[cfg(test)]
#[path = "../../../tests/scan_proofs/mod.rs"]
mod contracts;
