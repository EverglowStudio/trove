use super::*;
use weft_ingest::jobs::{JobKey, SubmitJob};
use weft_storage::items::ItemSpaceKey;

pub(super) async fn page_row(
    tx: &DatabaseTransaction,
    run: &mut run::Model,
    key: &PageKey,
) -> Result<page::Model> {
    store::text(&key.lane, MAX_KEY_BYTES)?;
    let hash = page_key(key)?;
    if let Some(row) = page::Entity::find_by_id((run.command_id.clone(), hash.clone()))
        .one(tx)
        .await?
    {
        if row.lane != key.lane || row.number != i64::from(key.number) {
            return Err(Error::Conflict);
        }
        return Ok(row);
    }
    if run.pages as u64 >= MAX_SCAN_PAGES {
        return Err(Error::Capacity);
    }
    // A new remote page cannot silently abandon the previous partial page.
    if page::Entity::find()
        .filter(page::Column::ScanId.eq(&run.command_id))
        .filter(page::Column::Sealed.eq(false))
        .one(tx)
        .await?
        .is_some()
    {
        return Err(Error::Evidence("previous page is not sealed"));
    }
    let row = page::ActiveModel {
        scan_id: Set(run.command_id.clone()),
        key: Set(hash),
        lane: Set(key.lane.clone()),
        number: Set(i64::from(key.number)),
        parts: Set(0),
        first_record: Set(run.records),
        records: Set(0),
        digest: Set(String::new()),
        sealed: Set(false),
        seal: Set(None),
        fold: Set(encode(&PageDigest::new(key.clone(), run.records as u64)?)?),
    }
    .insert(tx)
    .await?;
    run.pages += 1;
    Ok(row)
}

pub(super) async fn page_part(
    tx: &DatabaseTransaction,
    run: &mut run::Model,
    part: &PagePart,
) -> Result<()> {
    let row = page_row(tx, run, &part.page).await?;
    let payload = encode(part)?;
    if let Some(old) = page_part::Entity::find_by_id((
        run.command_id.clone(),
        row.key.clone(),
        i64::from(part.index),
    ))
    .one(tx)
    .await?
    {
        if old.payload != payload {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    if row.sealed || row.parts != i64::from(part.index) || run.page_parts as u64 >= MAX_SCAN_RECORDS
    {
        return Err(Error::Evidence("page part order or seal"));
    }
    let mut fold: PageDigest = decode(&row.fold)?;
    fold.push_part(part)?;
    page_part::Entity::insert(page_part::ActiveModel {
        scan_id: Set(run.command_id.clone()),
        page_key: Set(row.key.clone()),
        index: Set(i64::from(part.index)),
        format: Set(format_key(&part.value.format)?),
        length: Set(i64::from(part.value.length)),
        digest: Set(digest(part)?),
        payload: Set(payload),
    })
    .exec_without_returning(tx)
    .await?;
    let mut active = row.clone().into_active_model();
    active.parts = Set(row.parts + 1);
    active.fold = Set(encode(&fold)?);
    active.update(tx).await?;
    run.page_parts += 1;
    Ok(())
}

pub(super) async fn record(
    tx: &DatabaseTransaction,
    run: &mut run::Model,
    record: &RecordRow,
) -> Result<()> {
    let payload = encode(record)?;
    if let Some(old) = record::Entity::find_by_id((run.command_id.clone(), number(record.ordinal)?))
        .one(tx)
        .await?
    {
        if old.observation != payload {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    if record.ordinal != run.records as u64 || record.ordinal >= MAX_SCAN_RECORDS {
        return Err(Error::Evidence("record occurrence order or budget"));
    }
    let page = page_row(tx, run, &record.page).await?;
    if page.sealed {
        return Err(Error::Evidence("sealed page is immutable"));
    }
    let mut fold: PageDigest = decode(&page.fold)?;
    fold.push_record(record)?;
    record::Entity::insert(record::ActiveModel {
        scan_id: Set(run.command_id.clone()),
        ordinal: Set(number(record.ordinal)?),
        page_key: Set(page.key.clone()),
        position: Set(i64::from(record.position)),
        object_key: Set(blake3::hash(record.source_key.as_bytes())
            .to_hex()
            .to_string()),
        source_version: Set(record.source_version.clone()),
        format: Set(format_key(&record.metadata.format)?),
        length: Set(i64::from(record.metadata.length)),
        digest: Set(digest(record)?),
        observation: Set(payload),
        decision: Set(None),
        decision_digest: Set(None),
        decision_kind: Set(None),
        job_command_id: Set(None),
        job_request_digest: Set(None),
        job_request: Set(None),
        job_submitted: Set(false),
    })
    .exec_without_returning(tx)
    .await?;
    let mut active = page.clone().into_active_model();
    active.records = Set(page.records + 1);
    active.fold = Set(encode(&fold)?);
    active.update(tx).await?;
    run.records += 1;
    Ok(())
}

pub(super) async fn candidate_entry(
    tx: &DatabaseTransaction,
    run: &mut run::Model,
    entry: &StateEntry,
) -> Result<()> {
    let pin = run_head::Entity::find_by_id((run.command_id.clone(), i32::from(entry.head)))
        .one(tx)
        .await?
        .ok_or(Error::Evidence("unknown candidate head"))?;
    let set = state_set::Entity::find_by_id(&pin.candidate_set_id)
        .one(tx)
        .await?
        .ok_or(Error::Schema)?;
    let payload = encode(entry)?;
    if let Some(old) = state_entry::Entity::find_by_id((set.id.clone(), number(entry.ordinal)?))
        .one(tx)
        .await?
    {
        if old.payload != payload {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    if set.sealed
        || entry.ordinal != set.entries as u64
        || run.candidate_entries as u64 >= MAX_SCAN_RECORDS
    {
        return Err(Error::Evidence("candidate order or seal"));
    }
    if state_entry::Entity::find()
        .filter(state_entry::Column::SetId.eq(&set.id))
        .filter(state_entry::Column::SetDigest.eq(hex(&digest_bytes(entry.set.as_bytes()))))
        .filter(state_entry::Column::KeyDigest.eq(hex(&digest_bytes(entry.key.as_bytes()))))
        .one(tx)
        .await?
        .is_some()
    {
        return Err(Error::Conflict);
    }
    let mut fold: CandidateDigest = decode(&set.fold)?;
    fold.push(entry)?;
    state_entry::Entity::insert(state_entry::ActiveModel {
        set_id: Set(set.id.clone()),
        ordinal: Set(number(entry.ordinal)?),
        set: Set(entry.set.clone()),
        key: Set(entry.key.clone()),
        set_digest: Set(blake3::hash(entry.set.as_bytes()).to_hex().to_string()),
        key_digest: Set(blake3::hash(entry.key.as_bytes()).to_hex().to_string()),
        format: Set(format_key(&entry.value.format)?),
        length: Set(i64::from(entry.value.length)),
        digest: Set(digest(entry)?),
        payload: Set(payload),
    })
    .exec_without_returning(tx)
    .await?;
    let mut active = set.clone().into_active_model();
    active.entries = Set(set.entries + 1);
    active.fold = Set(encode(&fold)?);
    active.update(tx).await?;
    run.candidate_entries += 1;
    Ok(())
}

pub(super) async fn candidate_header(
    tx: &DatabaseTransaction,
    run: &run::Model,
    header: &CandidateHeader,
) -> Result<()> {
    let row = run_head::Entity::find_by_id((run.command_id.clone(), i32::from(header.head)))
        .one(tx)
        .await?
        .ok_or(Error::Evidence("unknown candidate header"))?;
    if row.prepared {
        return Err(Error::Conflict);
    }
    let mut active = row.into_active_model();
    active.candidate_header = Set(Some(encode(&header.value)?));
    active.update(tx).await?;
    Ok(())
}

pub(super) async fn decision(
    store: &ManagementStore,
    tx: &DatabaseTransaction,
    run: &run::Model,
    request: &PrepareScan,
    decision: &Decision,
) -> Result<()> {
    let row = record::Entity::find_by_id((run.command_id.clone(), number(decision.record)?))
        .one(tx)
        .await?
        .ok_or(Error::Evidence("decision has no observation"))?;
    let payload = encode(decision)?;
    if let Some(old) = &row.decision {
        if old != &payload {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    let page = page::Entity::find_by_id((run.command_id.clone(), row.page_key.clone()))
        .one(tx)
        .await?
        .ok_or(Error::Schema)?;
    if !page.sealed {
        return Err(Error::Evidence("decision precedes complete page"));
    }
    let observed: RecordRow = decode(&row.observation)?;
    let mut active = row.into_active_model();
    let kind = match &decision.outcome {
        PreparedOutcome::Publish { target } => {
            // A later detail decision may pin a different observed version;
            // canonical identity must still refer to this immutable occurrence.
            if target.id != observed.source_key {
                return Err(Error::Evidence("decision source identity differs"));
            }
            let (source, _) = guard_binding(store, tx, &request.execution).await?;
            let scope = publication_scope(&request.execution)?;
            let reference = weft_ingest::jobs::SourceTarget {
                public_metadata: target.public_metadata.clone(),
                id: target.id.clone(),
                name: target.display_name.clone(),
                version: target.version.clone(),
                size: target.size,
                directory: target.directory,
            };
            reference.validate()?;
            if !reference.directory && (reference.version.is_empty() || reference.size.is_none()) {
                return Err(Error::Evidence("publication target is not pinned"));
            }
            let key = reference.key();
            if let Some(old) = object::Entity::find_by_id((scope.clone(), key.clone()))
                .one(tx)
                .await?
            {
                if old.canonical_id != target.id || old.source_id != source.id {
                    return Err(Error::Conflict);
                }
            } else {
                // Stable source identity exists before the frozen weft-ingest intent.
                object::Entity::insert(object::ActiveModel {
                    publication_scope: Set(scope.clone()),
                    key: Set(key),
                    source_id: Set(source.id.clone()),
                    canonical_id: Set(target.id.clone()),
                    item_id: Set(None),
                    object_revision: Set(None),
                    source_version: Set(String::new()),
                    publication_ref: Set(None),
                })
                .exec_without_returning(tx)
                .await?;
            }
            let job = SubmitJob {
                incremental: None,
                key: JobKey {
                    namespace: "trove".into(),
                    command_id: Uuid::now_v7().to_string(),
                },
                publication_scope: scope,
                target_node: store.node_id.clone(),
                plugin_id: source.provider.clone(),
                artifact: request.execution.binding.provider.artifact.clone(),
                space: ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: source.workspace_id.clone(),
                },
                parent_item_id: source.parent_item_id.clone(),
                source: target.id.clone(),
                name: target.display_name.clone(),
                max_file_bytes: request.max_file_bytes,
                expected_root: Some(reference),
            };
            active.job_request_digest = Set(Some(job.digest()?));
            active.job_command_id = Set(Some(job.key.command_id.clone()));
            active.job_request = Set(Some(encode(&job)?));
            "publish"
        }
        PreparedOutcome::MetadataOnly { evidence } => {
            evidence_ref(tx, run, evidence).await?;
            "metadata_only"
        }
        PreparedOutcome::ExcludedByPolicy { reason, evidence } => {
            let pin = RunPin {
                run_id: request.command_id,
                binding_digest: binding_digest(&request.execution.binding)?,
                heads: request.heads.clone(),
            };
            reason.validate(run_scope(&pin)?)?;
            evidence_ref(tx, run, evidence).await?;
            "excluded_by_policy"
        }
        PreparedOutcome::VerifiedMissing { evidence } => {
            evidence_ref(tx, run, evidence).await?;
            "verified_missing"
        }
    };
    active.decision = Set(Some(payload));
    active.decision_digest = Set(Some(digest(decision)?));
    active.decision_kind = Set(Some(kind.into()));
    active.update(tx).await?;
    Ok(())
}

pub(super) async fn evidence_ref(
    db: &impl ConnectionTrait,
    run: &run::Model,
    reference: &EvidenceRef,
) -> Result<()> {
    let (actual, expected) = match reference {
        EvidenceRef::Page { page, part, digest } => {
            let row = page_part::Entity::find_by_id((
                run.command_id.clone(),
                page_key(page)?,
                i64::from(*part),
            ))
            .one(db)
            .await?
            .ok_or(Error::Evidence("missing page witness"))?;
            (row.digest, *digest)
        }
        EvidenceRef::Record { ordinal, digest } => {
            let row = record::Entity::find_by_id((run.command_id.clone(), number(*ordinal)?))
                .one(db)
                .await?
                .ok_or(Error::Evidence("missing record witness"))?;
            (row.digest, *digest)
        }
        EvidenceRef::Candidate {
            head,
            ordinal,
            digest,
        } => {
            let pin = run_head::Entity::find_by_id((run.command_id.clone(), i32::from(*head)))
                .one(db)
                .await?
                .ok_or(Error::Evidence("missing candidate head"))?;
            let row = state_entry::Entity::find_by_id((pin.candidate_set_id, number(*ordinal)?))
                .one(db)
                .await?
                .ok_or(Error::Evidence("missing candidate witness"))?;
            (row.digest, *digest)
        }
    };
    if actual != hex(&expected) {
        return Err(Error::Evidence("witness digest differs"));
    }
    Ok(())
}
