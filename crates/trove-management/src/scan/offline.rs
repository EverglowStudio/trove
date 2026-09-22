//! Borrowed, offline-only contracts. The caller owns the instance locks and
//! metadata transaction; these functions never open, commit, rollback or call a
//! provider, and never infer that an expired timeout proves a missing owner.
use super::{entities::*, *};
mod publication;

pub(crate) async fn check_offline(db: &impl ConnectionTrait) -> Result<()> {
    validate(db, None).await
}

pub(crate) async fn check_recoverable(db: &impl ConnectionTrait, node_id: &str) -> Result<()> {
    validate(db, Some(node_id)).await
}

pub(crate) async fn recover_in_transaction(tx: &DatabaseTransaction, node_id: &str) -> Result<u64> {
    validate(tx, Some(node_id)).await?;
    let mut after = String::new();
    let mut recovered = 0;
    loop {
        let rows = run::Entity::find()
            .filter(run::Column::CommandId.gt(&after))
            .filter(run::Column::State.is_in(["observing", "publishing"]))
            .order_by_asc(run::Column::CommandId)
            .limit(MAX_PAGE_ROWS as u64)
            .all(tx)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            if row.node_id != node_id {
                return Err(Error::Conflict);
            }
            after = row.command_id.clone();
            let mut active = row.clone().into_active_model();
            active.owner = Set(None);
            active.state = Set(if row.state == "observing" {
                "interrupted"
            } else {
                "prepared"
            }
            .into());
            active.revision = Set(row.revision.checked_add(1).ok_or(Error::Capacity)?);
            // Publishing -> Prepared retains original P12 command identities,
            // expected roots and already saved proofs for an explicit Commit.
            active.update(tx).await?;
            recovered += 1;
        }
    }
    Ok(recovered)
}

async fn validate(db: &impl ConnectionTrait, recovering_node: Option<&str>) -> Result<()> {
    schema::validate_layout(db).await?;
    if run::Entity::find()
        .filter(run::Column::Details.ne("archived"))
        .count(db)
        .await?
        > MAX_FULL_SCANS
    {
        return Err(Error::Schema);
    }
    let mut after = String::new();
    loop {
        let rows = run::Entity::find()
            .filter(run::Column::CommandId.gt(&after))
            .order_by_asc(run::Column::CommandId)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            check_run(db, &row, recovering_node).await?;
            after = row.command_id;
        }
    }
    check_scopes(db).await?;
    check_sets(db).await?;
    check_heads(db).await?;
    check_objects(db).await?;
    // Orphaned details cannot be hidden by walking only their parent runs.
    check_orphans(db).await
}

async fn check_run(
    db: &impl ConnectionTrait,
    row: &run::Model,
    recovering: Option<&str>,
) -> Result<()> {
    let value = snapshot(row)?;
    unhex(&row.request_digest)?;
    unhex(&row.previous_digest)?;
    if let Some(value) = &row.prepared_digest {
        unhex(value)?;
    }
    if row.records as u64 > MAX_SCAN_RECORDS
        || row.page_parts as u64 > MAX_SCAN_RECORDS
        || row.candidate_entries as u64 > MAX_SCAN_RECORDS
        || row.pages as u64 > MAX_SCAN_PAGES
        || row.outcomes > row.records
    {
        return Err(Error::Schema);
    }
    let live = matches!(value.state, ScanState::Observing | ScanState::Publishing);
    if live {
        if row.owner.is_none() || value.details != ScanDetails::Full {
            return Err(Error::Schema);
        }
        if recovering != Some(row.node_id.as_str()) {
            return Err(Error::Conflict);
        }
    } else if row.owner.is_some() {
        return Err(Error::Schema);
    }
    if let Some(owner) = &row.owner {
        store::uuid(owner)?;
    }
    if value.state == ScanState::Publishing && !row.publication_started {
        return Err(Error::Schema);
    }
    if value.state == ScanState::Committed && row.result.is_none() {
        return Err(Error::Schema);
    }
    if value.details == ScanDetails::Archived {
        if !matches!(
            value.state,
            ScanState::Committed | ScanState::Interrupted | ScanState::Cancelled
        ) || !row.request.is_empty()
            || !row.binding.is_empty()
            || !row.descriptor.is_empty()
            || row.continuation.is_some()
            || row.pending_read.is_some()
            || row.pending_read_digest.is_some()
            || row.prepared_seal.is_some()
        {
            return Err(Error::Schema);
        }
        return check_absent_details(db, &row.command_id).await;
    }
    let request: PrepareScan = decode(&row.request)?;
    if request.scope_id.to_string() != row.scope_id {
        return Err(Error::Schema);
    }
    let descriptor: Descriptor = decode(&row.descriptor)?;
    protocol::validate_execution(&request.execution, Capability::Scan, &descriptor)?;
    if digest(&request)? != row.request_digest
        || encode(&request.execution)? != row.binding
        || request.command_id.to_string() != row.command_id
        || request.execution.binding.node_id != row.node_id
        || number(request.execution.binding.source.revision)? != row.source_revision
        || number(request.execution.binding.account.revision)? != row.account_revision
        || number(request.execution.binding.credential_revision)? != row.credential_revision
    {
        return Err(Error::Schema);
    }
    // Current credentials/configuration may legitimately have changed. Offline
    // consistency checks their references, not whether an old run can commit.
    store::read(
        db,
        "source",
        &request.execution.binding.source.id.to_string(),
    )
    .await?;
    store::read(
        db,
        "account",
        &request.execution.binding.account.id.to_string(),
    )
    .await?;
    let run_pin = RunPin {
        run_id: request.command_id,
        binding_digest: binding_digest(&request.execution.binding)?,
        heads: request.heads.clone(),
    };
    if let Some(bytes) = &row.continuation {
        decode::<StatePart>(bytes)?.validate(run_scope(&run_pin)?)?;
    }
    if let Some(bytes) = &row.pending_read {
        let pending: EvidenceRequest = decode(bytes)?;
        if pending.run_id != request.command_id
            || pending.binding_digest != run_pin.binding_digest
            || pending.pending_step.checked_add(1) != Some(row.step as u64)
            || row.pending_read_digest.as_deref() != Some(&digest(&pending)?)
        {
            return Err(Error::Schema);
        }
    } else if row.pending_read_digest.is_some() {
        return Err(Error::Schema);
    }
    if value.details == ScanDetails::Archiving {
        if live || row.publication_started && value.state != ScanState::Committed {
            return Err(Error::Schema);
        }
        return Ok(()); // Deleted rows are intentionally incomplete until final compact.
    }
    let pins = run_heads(db, &row.command_id).await?;
    if pins.len() != request.heads.len() {
        return Err(Error::Schema);
    }
    let mut candidate_entries = 0i64;
    for pin in pins {
        let expected = request
            .heads
            .iter()
            .find(|h| i32::from(h.slot) == pin.slot)
            .ok_or(Error::Schema)?;
        if pin.scope_id != expected.scope_id.to_string()
            || pin.old_revision != number(expected.old_revision)?
        {
            return Err(Error::Schema);
        }
        let scope = scope::Entity::find_by_id(&pin.scope_id)
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
        if scope.binding != encode(&ScopeIdentity::from_execution(&request.execution))? {
            return Err(Error::Schema);
        }
        let set = state_set::Entity::find_by_id(&pin.candidate_set_id)
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
        if set.scope_id != pin.scope_id
            || set.scan_id != row.command_id
            || pin.prepared != set.sealed
        {
            return Err(Error::Schema);
        }
        if let Some(header) = pin.candidate_header {
            decode::<StatePart>(&header)?.validate(head_scope(expected)?)?;
        }
        check_entries(db, &set, expected).await?;
        candidate_entries = candidate_entries
            .checked_add(set.entries)
            .ok_or(Error::Schema)?;
    }
    if candidate_entries != row.candidate_entries
        || page_part::Entity::find()
            .filter(page_part::Column::ScanId.eq(&row.command_id))
            .count(db)
            .await?
            != row.page_parts as u64
    {
        return Err(Error::Schema);
    }
    check_steps(db, row).await?;
    check_pages(db, row, &run_pin).await?;
    check_records(db, row, &run_pin, recovering.is_some()).await?;
    check_prepared(db, row, &request).await?;
    if value.state == ScanState::Committed && row.outcomes != row.records {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn check_steps(db: &impl ConnectionTrait, run: &run::Model) -> Result<()> {
    let mut ordinal = 0;
    let mut previous = hex(&Digest::default());
    loop {
        let rows = step::Entity::find()
            .filter(step::Column::ScanId.eq(&run.command_id))
            .filter(step::Column::Number.gte(ordinal))
            .order_by_asc(step::Column::Number)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            if row.number != ordinal || row.previous_digest != previous {
                return Err(Error::Schema);
            }
            unhex(&row.request_digest)?;
            unhex(&row.response_digest)?;
            previous = row.response_digest;
            ordinal += 1;
        }
    }
    if ordinal != run.step || previous != run.previous_digest {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn check_pages(db: &impl ConnectionTrait, run: &run::Model, run_pin: &RunPin) -> Result<()> {
    let mut after = String::new();
    let mut count = 0;
    loop {
        let rows = page::Entity::find()
            .filter(page::Column::ScanId.eq(&run.command_id))
            .filter(page::Column::Key.gt(&after))
            .order_by_asc(page::Column::Key)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            if row.number < 0
                || row.number > u32::MAX as i64
                || row.first_record < 0
                || row.parts < 0
                || row.records < 0
            {
                return Err(Error::Schema);
            }
            let key = PageKey {
                lane: row.lane.clone(),
                number: row.number as u32,
            };
            if page_key(&key)? != row.key {
                return Err(Error::Schema);
            }
            let mut fold = PageDigest::new(key, row.first_record as u64)?;
            let mut part_after = -1;
            loop {
                let parts = page_part::Entity::find()
                    .filter(page_part::Column::ScanId.eq(&run.command_id))
                    .filter(page_part::Column::PageKey.eq(&row.key))
                    .filter(page_part::Column::Index.gt(part_after))
                    .order_by_asc(page_part::Column::Index)
                    .limit(MAX_PAGE_ROWS as u64)
                    .all(db)
                    .await?;
                if parts.is_empty() {
                    break;
                }
                for p in parts {
                    let value: PagePart = decode(&p.payload)?;
                    value.value.validate(run_scope(run_pin)?)?;
                    if p.index != i64::from(value.index)
                        || p.digest != digest(&value)?
                        || p.length != i64::from(value.value.length)
                        || p.format != format_key(&value.value.format)?
                    {
                        return Err(Error::Schema);
                    }
                    fold.push_part(&value)?;
                    part_after = p.index;
                }
            }
            let mut record_after = -1;
            loop {
                let records = record::Entity::find()
                    .filter(record::Column::ScanId.eq(&run.command_id))
                    .filter(record::Column::PageKey.eq(&row.key))
                    .filter(record::Column::Ordinal.gt(record_after))
                    .order_by_asc(record::Column::Ordinal)
                    .limit(MAX_PAGE_ROWS as u64)
                    .all(db)
                    .await?;
                if records.is_empty() {
                    break;
                }
                for r in records {
                    fold.push_record(&decode::<RecordRow>(&r.observation)?)?;
                    record_after = r.ordinal;
                }
            }
            let sealed = fold.seal()?;
            if encode(&fold)? != row.fold
                || sealed.part_count as i64 != row.parts
                || sealed.record_count as i64 != row.records
                || row.sealed != row.seal.is_some()
            {
                return Err(Error::Schema);
            }
            if let Some(bytes) = &row.seal
                && (decode::<PageSeal>(bytes)? != sealed || row.digest != hex(&sealed.digest))
            {
                return Err(Error::Schema);
            }
            if matches!(run.state.as_str(), "prepared" | "publishing" | "committed") && !row.sealed
            {
                return Err(Error::Schema);
            }
            after = row.key;
            count += 1;
        }
    }
    if count != run.pages {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn check_records(
    db: &impl ConnectionTrait,
    run: &run::Model,
    pin: &RunPin,
    recovering: bool,
) -> Result<()> {
    let mut after = -1;
    let mut count = 0;
    let mut outcomes = 0;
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
            let observed: RecordRow = decode(&row.observation)?;
            observed.metadata.validate(run_scope(pin)?)?;
            if row.ordinal != count
                || observed.ordinal != row.ordinal as u64
                || row.digest != digest(&observed)?
                || row.page_key != page_key(&observed.page)?
                || row.position != i64::from(observed.position)
                || row.object_key
                    != blake3::hash(observed.source_key.as_bytes())
                        .to_hex()
                        .to_string()
                || row.source_version != observed.source_version
                || row.format != format_key(&observed.metadata.format)?
                || row.length != i64::from(observed.metadata.length)
            {
                return Err(Error::Schema);
            }
            if let Some(bytes) = &row.decision {
                let decision: Decision = decode(bytes)?;
                if decision.record != observed.ordinal
                    || row.decision_digest.as_deref() != Some(&digest(&decision)?)
                {
                    return Err(Error::Schema);
                }
                if let PreparedOutcome::Publish { target } = &decision.outcome {
                    let job: weft_storage::jobs::SubmitJob =
                        decode(row.job_request.as_deref().ok_or(Error::Schema)?)?;
                    if target.id != observed.source_key
                        || row.decision_kind.as_deref() != Some("publish")
                        || row.job_request_digest.as_deref() != Some(&job.digest()?)
                        || row.job_command_id.as_deref() != Some(&job.key.command_id)
                        || job.expected_root.as_ref().is_none_or(|r| {
                            r.id != target.id
                                || r.directory != target.directory
                                || r.version != target.version
                                || r.size != target.size
                        })
                    {
                        return Err(Error::Schema);
                    }
                } else if row.job_request.is_some()
                    || row.job_command_id.is_some()
                    || row.job_request_digest.is_some()
                    || row.job_submitted
                {
                    return Err(Error::Schema);
                }
            } else if matches!(run.state.as_str(), "prepared" | "publishing" | "committed")
                || row.decision_digest.is_some()
                || row.decision_kind.is_some()
                || row.job_request.is_some()
                || row.job_command_id.is_some()
                || row.job_request_digest.is_some()
                || row.job_submitted
            {
                return Err(Error::Schema);
            }
            if !outcome::Entity::find_by_id((run.command_id.clone(), row.ordinal))
                .one(db)
                .await?
                .is_some()
            {
                super::publication::proofs::check_target_proofs(db, run, &row).await?;
            }
            publication::check(db, run, &row, recovering).await?;
            if let Some(outcome) =
                outcome::Entity::find_by_id((run.command_id.clone(), row.ordinal))
                    .one(db)
                    .await?
            {
                if blake3::hash(&outcome.proof).to_hex().to_string() != outcome.digest {
                    return Err(Error::Schema);
                }
                if outcome.kind == "published" {
                    decode::<PublicationProof>(&outcome.proof)?;
                } else {
                    decode::<RecordedOutcome>(&outcome.proof)?;
                }
                super::publication::proofs::check_record_outcome(db, run, &row, &outcome).await?;
                outcomes += 1;
            }
            after = row.ordinal;
            count += 1;
        }
    }
    if count != run.records || outcomes != run.outcomes {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn check_entries(
    db: &impl ConnectionTrait,
    set: &state_set::Model,
    pin: &HeadPin,
) -> Result<()> {
    let mut fold = CandidateDigest::new(pin.slot)?;
    let mut after = -1;
    loop {
        let entries = state_entry::Entity::find()
            .filter(state_entry::Column::SetId.eq(&set.id))
            .filter(state_entry::Column::Ordinal.gt(after))
            .order_by_asc(state_entry::Column::Ordinal)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if entries.is_empty() {
            break;
        }
        for row in entries {
            let entry: StateEntry = decode(&row.payload)?;
            entry.value.validate(head_scope(pin)?)?;
            if row.ordinal != number(entry.ordinal)?
                || row.set != entry.set
                || row.key != entry.key
                || row.set_digest != hex(&digest_bytes(entry.set.as_bytes()))
                || row.key_digest != hex(&digest_bytes(entry.key.as_bytes()))
                || row.digest != digest(&entry)?
                || row.format != format_key(&entry.value.format)?
                || row.length != i64::from(entry.value.length)
            {
                return Err(Error::Schema);
            }
            fold.push(&entry)?;
            after = row.ordinal;
        }
    }
    if set.entries != number(fold.count())?
        || encode(&fold)? != set.fold
        || set.entries as u64 > MAX_SCAN_RECORDS
        || set.sealed && set.digest != hex(&fold.finish()?)
    {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn check_heads(db: &impl ConnectionTrait) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = head::Entity::find()
            .filter(head::Column::ScopeId.gt(&after))
            .order_by_asc(head::Column::ScopeId)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for h in rows {
            scope::Entity::find_by_id(&h.scope_id)
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
            if h.revision < 0
                || (h.revision == 0) != h.state_set_id.is_none()
                || h.header.is_some() != h.state_set_id.is_some()
                || h.scan_id.is_some() != h.state_set_id.is_some()
            {
                return Err(Error::Schema);
            }
            if let Some(id) = &h.state_set_id {
                let set = state_set::Entity::find_by_id(id)
                    .one(db)
                    .await?
                    .ok_or(Error::Schema)?;
                if !set.sealed
                    || set.scope_id != h.scope_id
                    || h.scan_id.as_deref() != Some(&set.scan_id)
                {
                    return Err(Error::Schema);
                }
                let fold: CandidateDigest = decode(&set.fold)?;
                // Find the original slot from the retained entry or seal's
                // accumulator; original committed scopes never reinterpret it.
                let creator = load_run(db, &set.scan_id).await?;
                let results: Vec<CommittedHead> =
                    decode(creator.result.as_deref().ok_or(Error::Schema)?)?;
                let pin = results
                    .iter()
                    .find(|r| r.scope_id.to_string() == h.scope_id)
                    .ok_or(Error::Schema)?;
                if number(pin.revision)? != h.revision || creator.state != "committed" {
                    return Err(Error::Schema);
                }
                let head = HeadPin {
                    slot: pin.slot,
                    scope_id: pin.scope_id,
                    old_revision: pin.revision,
                };
                decode::<StatePart>(h.header.as_deref().ok_or(Error::Schema)?)?
                    .validate(head_scope(&head)?)?;
                if fold.count() != set.entries as u64 {
                    return Err(Error::Schema);
                }
                check_entries(db, &set, &head).await?;
            }
            after = h.scope_id;
        }
    }
    Ok(())
}

async fn check_objects(db: &impl ConnectionTrait) -> Result<()> {
    let mut after = (String::new(), String::new());
    loop {
        let rows = object::Entity::find()
            .filter(
                sea_orm::Condition::any()
                    .add(object::Column::PublicationScope.gt(&after.0))
                    .add(
                        sea_orm::Condition::all()
                            .add(object::Column::PublicationScope.eq(&after.0))
                            .add(object::Column::Key.gt(&after.1)),
                    ),
            )
            .order_by_asc(object::Column::PublicationScope)
            .order_by_asc(object::Column::Key)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            if row.key
                != blake3::hash(row.canonical_id.as_bytes())
                    .to_hex()
                    .to_string()
                || row.item_id.is_some() != row.object_revision.is_some()
                || row.item_id.is_some() != row.publication_ref.is_some()
                || row.object_revision.is_some_and(|r| r <= 0)
            {
                return Err(Error::Schema);
            }
            store::read(db, "source", &row.source_id).await?;
            if let Some(bytes) = row.publication_ref {
                let r: weft_storage::jobs::PublicationRef = decode(&bytes)?;
                r.validate()?;
                if r.namespace != "trove"
                    || r.publication_scope != row.publication_scope
                    || r.target_key != row.key
                {
                    return Err(Error::Schema);
                }
            }
            after = (row.publication_scope, row.key);
        }
    }
    Ok(())
}

async fn check_absent_details(db: &impl ConnectionTrait, id: &str) -> Result<()> {
    for present in [
        run_head::Entity::find()
            .filter(run_head::Column::ScanId.eq(id))
            .count(db)
            .await?,
        step::Entity::find()
            .filter(step::Column::ScanId.eq(id))
            .count(db)
            .await?,
        page::Entity::find()
            .filter(page::Column::ScanId.eq(id))
            .count(db)
            .await?,
        page_part::Entity::find()
            .filter(page_part::Column::ScanId.eq(id))
            .count(db)
            .await?,
        record::Entity::find()
            .filter(record::Column::ScanId.eq(id))
            .count(db)
            .await?,
        outcome::Entity::find()
            .filter(outcome::Column::ScanId.eq(id))
            .count(db)
            .await?,
        target_proof::Entity::find()
            .filter(target_proof::Column::ScanId.eq(id))
            .count(db)
            .await?,
    ] {
        if present != 0 {
            return Err(Error::Schema);
        }
    }
    Ok(())
}

async fn check_orphans(db: &impl ConnectionTrait) -> Result<()> {
    use sea_orm::sea_query::{Alias, Query};
    // Typed query construction retains both SQLite and PostgreSQL semantics.
    for table in [
        "trove_management_scan_run_head",
        "trove_management_scan_step",
        "trove_management_scan_page",
        "trove_management_scan_page_part",
        "trove_management_scan_record",
        "trove_management_scan_outcome",
        "trove_management_scan_target_proof",
    ] {
        let mut query = Query::select();
        query
            .expr(Expr::col((Alias::new(table), Alias::new("scan_id"))))
            .from(Alias::new(table))
            .left_join(
                run::Entity,
                Expr::col((Alias::new(table), Alias::new("scan_id")))
                    .equals((run::Entity, run::Column::CommandId)),
            )
            .and_where(Expr::col((run::Entity, run::Column::CommandId)).is_null())
            .limit(1);
        if !db.query_all(&query).await?.is_empty() {
            return Err(Error::Schema);
        }
    }
    for (child, parent, keys) in [
        (
            "trove_management_scan",
            "trove_management_scan_scope",
            vec![("scope_id", "id")],
        ),
        (
            "trove_management_scan_head",
            "trove_management_scan_scope",
            vec![("scope_id", "id")],
        ),
        (
            "trove_management_scan_state_set",
            "trove_management_scan_scope",
            vec![("scope_id", "id")],
        ),
        (
            "trove_management_scan_state_set",
            "trove_management_scan",
            vec![("scan_id", "command_id")],
        ),
        (
            "trove_management_scan_state_entry",
            "trove_management_scan_state_set",
            vec![("set_id", "id")],
        ),
        (
            "trove_management_scan_page_part",
            "trove_management_scan_page",
            vec![("scan_id", "scan_id"), ("page_key", "key")],
        ),
        (
            "trove_management_scan_record",
            "trove_management_scan_page",
            vec![("scan_id", "scan_id"), ("page_key", "key")],
        ),
        (
            "trove_management_scan_outcome",
            "trove_management_scan_record",
            vec![("scan_id", "scan_id"), ("ordinal", "ordinal")],
        ),
        (
            "trove_management_scan_target_proof",
            "trove_management_scan_record",
            vec![("scan_id", "scan_id"), ("ordinal", "ordinal")],
        ),
        (
            "trove_management_scan_run_head",
            "trove_management_scan_state_set",
            vec![("candidate_set_id", "id")],
        ),
        (
            "trove_management_scan_run_head",
            "trove_management_scan_state_set",
            vec![("old_state_set_id", "id")],
        ),
    ] {
        let mut condition = sea_orm::Condition::all();
        for (left, right) in &keys {
            condition = condition.add(
                Expr::col((Alias::new(child), Alias::new(*left)))
                    .equals((Alias::new(parent), Alias::new(*right))),
            );
        }
        let mut query = Query::select();
        query
            .expr(Expr::val(1))
            .from(Alias::new(child))
            .left_join(Alias::new(parent), condition)
            .and_where(Expr::col((Alias::new(child), Alias::new(keys[0].0))).is_not_null())
            .and_where(Expr::col((Alias::new(parent), Alias::new(keys[0].1))).is_null())
            .limit(1);
        if !db.query_all(&query).await?.is_empty() {
            return Err(Error::Schema);
        }
    }
    Ok(())
}

async fn check_scopes(db: &impl ConnectionTrait) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = scope::Entity::find()
            .filter(scope::Column::Id.gt(&after))
            .order_by_asc(scope::Column::Id)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            store::uuid(&row.id)?;
            let b: ScopeIdentity = decode(&row.binding)?;
            let publication = digest(&(
                "trove.source-object.v1",
                &b.workspace_id,
                &b.provider.provider_id,
                b.source_id,
                b.account_id,
                &b.identity_format,
            ))?;
            if row.workspace_id != b.workspace_id
                || row.provider != b.provider.provider_id
                || row.artifact != b.provider.artifact
                || row.source_id != b.source_id.to_string()
                || row.account_id != b.account_id.to_string()
                || row.association_id != b.association_id.map(|v| v.to_string())
                || row.identity_format != format_key(&b.identity_format)?
                || row.state_format != format_key(&b.state_format)?
                || row.selection_digest != hex(&b.selection_digest)
                || row.publication_scope != publication
            {
                return Err(Error::Schema);
            }
            store::read(db, "source", &row.source_id).await?;
            store::read(db, "account", &row.account_id).await?;
            if let Some(id) = &row.association_id {
                store::read(db, "association", id).await?;
            }
            if let Some(id) = b.subscription_id {
                store::read(db, "subscription", &id.to_string()).await?;
            }
            after = row.id;
        }
    }
    Ok(())
}

async fn check_sets(db: &impl ConnectionTrait) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = state_set::Entity::find()
            .filter(state_set::Column::Id.gt(&after))
            .order_by_asc(state_set::Column::Id)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for set in rows {
            store::uuid(&set.id)?;
            if set.entries < 0 || set.entries as u64 > MAX_SCAN_RECORDS {
                return Err(Error::Schema);
            }
            let creator = load_run(db, &set.scan_id).await?;
            let referenced = head::Entity::find()
                .filter(head::Column::StateSetId.eq(&set.id))
                .one(db)
                .await?
                .is_some()
                || run_head::Entity::find()
                    .filter(
                        sea_orm::Condition::any()
                            .add(run_head::Column::OldStateSetId.eq(&set.id))
                            .add(run_head::Column::CandidateSetId.eq(&set.id)),
                    )
                    .one(db)
                    .await?
                    .is_some();
            let pin = if creator.details == "full" {
                let request: PrepareScan = decode(&creator.request)?;
                Some(
                    request
                        .heads
                        .into_iter()
                        .find(|p| p.scope_id.to_string() == set.scope_id)
                        .ok_or(Error::Schema)?,
                )
            } else if referenced {
                let results: Vec<CommittedHead> =
                    decode(creator.result.as_deref().ok_or(Error::Schema)?)?;
                let value = results
                    .into_iter()
                    .find(|p| p.scope_id.to_string() == set.scope_id)
                    .ok_or(Error::Schema)?;
                Some(HeadPin {
                    slot: value.slot,
                    scope_id: value.scope_id,
                    old_revision: value.revision,
                })
            } else {
                // A bounded archive can stop between entry deletion pages. Its
                // unreachable set is retained only until that archive resumes.
                None
            };
            if let Some(pin) = pin {
                check_entries(db, &set, &pin).await?;
            }
            after = set.id;
        }
    }
    Ok(())
}

async fn check_prepared(
    db: &impl ConnectionTrait,
    row: &run::Model,
    request: &PrepareScan,
) -> Result<()> {
    let Some(bytes) = &row.prepared_seal else {
        if matches!(row.state.as_str(), "prepared" | "publishing" | "committed")
            || row.prepared_digest.is_some()
        {
            return Err(Error::Schema);
        }
        return Ok(());
    };
    let seal: PreparedSeal = decode(bytes)?;
    if row.prepared_digest.as_deref() != Some(&digest(&seal)?)
        || number(seal.record_count)? != row.records
        || i64::from(seal.page_count) != row.pages
        || row.continuation.is_some()
        || row.pending_read.is_some()
        || matches!(row.state.as_str(), "observing" | "interrupted")
    {
        return Err(Error::Schema);
    }
    let mut fold = PreparedDigest::new()?;
    let mut after = -1;
    loop {
        let rows = record::Entity::find()
            .filter(record::Column::ScanId.eq(&row.command_id))
            .filter(record::Column::Ordinal.gt(after))
            .order_by_asc(record::Column::Ordinal)
            .limit(MAX_PAGE_ROWS as u64)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for record in rows {
            fold.push(
                &decode::<RecordRow>(&record.observation)?,
                &decode::<Decision>(record.decision.as_deref().ok_or(Error::Schema)?)?,
            )?;
            after = record.ordinal;
        }
    }
    if fold.count() != seal.record_count || fold.finish()? != seal.records_and_decisions_digest {
        return Err(Error::Schema);
    }
    let pins = run_heads(db, &row.command_id).await?;
    let mut slots = std::collections::BTreeSet::new();
    for candidate in &seal.candidates {
        let pin = pins
            .iter()
            .find(|pin| pin.slot == i32::from(candidate.head))
            .ok_or(Error::Schema)?;
        let input = request
            .heads
            .iter()
            .find(|pin| pin.slot == candidate.head)
            .ok_or(Error::Schema)?;
        candidate.header.validate(head_scope(input)?)?;
        let set = state_set::Entity::find_by_id(&pin.candidate_set_id)
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
        if !slots.insert(candidate.head)
            || !pin.prepared
            || !set.sealed
            || pin.candidate_header.as_deref() != Some(encode(&candidate.header)?.as_slice())
            || set.entries != number(candidate.entry_count)?
            || set.digest != hex(&candidate.entries_digest)
        {
            return Err(Error::Schema);
        }
    }
    if pins
        .iter()
        .any(|pin| pin.prepared != slots.contains(&(pin.slot as u16)))
    {
        return Err(Error::Schema);
    }
    Ok(())
}
