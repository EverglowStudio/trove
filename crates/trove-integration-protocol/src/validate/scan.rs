use super::*;

fn page(value: &PageKey) -> Result<()> {
    text(&value.lane, MAX_KEY_BYTES, "page lane")
}
fn head(run: &RunPin, slot: u16) -> Result<&HeadPin> {
    run.heads
        .iter()
        .find(|h| h.slot == slot)
        .ok_or(Error::Mismatch("head slot"))
}
fn pin(run: &RunPin, value: &HeadPin) -> Result<()> {
    if head(run, value.slot)? != value {
        return Err(Error::Mismatch("old head revision/scope"));
    }
    Ok(())
}
fn state_read(value: &StateRead) -> Result<()> {
    match value {
        StateRead::Header => Ok(()),
        StateRead::Point { set, key } => {
            text(set, MAX_KEY_BYTES, "state set")?;
            text(key, MAX_KEY_BYTES, "state key")
        }
        StateRead::KeysetPage {
            set, limit: size, ..
        } => {
            text(set, MAX_KEY_BYTES, "state set")?;
            limit(*size)
        }
    }
}
fn query(value: &EvidenceRequest, run: &RunPin, pending_step: u64) -> Result<()> {
    if value.run_id != run.run_id
        || value.binding_digest != run.binding_digest
        || value.pending_step != pending_step
    {
        return Err(Error::Mismatch("evidence run/step"));
    }
    match &value.read {
        EvidenceRead::OldCheckpoint { head: h, read } => {
            pin(run, h)?;
            state_read(read)?;
        }
        EvidenceRead::RunPage { page: p, read } => {
            page(p)?;
            if let PageRead::KeysetPage { limit: size, .. } = read {
                limit(*size)?;
            }
        }
        EvidenceRead::RunRecord { read } => match read {
            RecordRead::Point { .. } => (),
            RecordRead::KeysetPage { limit: size, .. } => limit(*size)?,
            RecordRead::OnPage {
                page: p,
                limit: size,
                ..
            } => {
                page(p)?;
                limit(*size)?;
            }
            RecordRead::SourceKey {
                key, limit: size, ..
            } => {
                text(key, MAX_KEY_BYTES, "source key")?;
                limit(*size)?;
            }
            RecordRead::Candidate { head: slot, read } => {
                head(run, *slot)?;
                state_read(read)?;
            }
        },
    }
    Ok(())
}
fn entry(value: &StateEntry, run: &RunPin, spec: &CapabilitySpec) -> Result<()> {
    text(&value.set, MAX_KEY_BYTES, "state set")?;
    text(&value.key, MAX_KEY_BYTES, "state key")?;
    state(&value.value, head_scope(head(run, value.head)?)?, spec)
}
fn row(value: &RecordRow, run: &RunPin, spec: &CapabilitySpec) -> Result<()> {
    page(&value.page)?;
    text(&value.source_key, MAX_KEY_BYTES, "source key")?;
    if value.source_version.len() > MAX_KEY_BYTES {
        return Err(Error::Limit("source version"));
    }
    state(&value.metadata, run_scope(run)?, spec)
}
fn evidence_ref(value: &EvidenceRef, run: &RunPin) -> Result<()> {
    match value {
        EvidenceRef::Page { page: p, .. } => page(p)?,
        EvidenceRef::Record { .. } => (),
        EvidenceRef::Candidate { head: slot, .. } => {
            head(run, *slot)?;
        }
    }
    Ok(())
}
fn decision(value: &Decision, run: &RunPin, spec: &CapabilitySpec) -> Result<()> {
    match &value.outcome {
        PreparedOutcome::Publish { target: t } => target(t)?,
        PreparedOutcome::MetadataOnly { evidence }
        | PreparedOutcome::VerifiedMissing { evidence } => evidence_ref(evidence, run)?,
        PreparedOutcome::ExcludedByPolicy { reason, evidence } => {
            state(reason, run_scope(run)?, spec)?;
            evidence_ref(evidence, run)?;
        }
    }
    Ok(())
}
fn page_seal(value: &PageSeal) -> Result<()> {
    page(&value.page)?;
    value
        .first_record
        .checked_add(value.record_count)
        .ok_or(Error::Limit("page record range"))?;
    Ok(())
}
fn published(
    value: &PublishedProof,
    record: &RecordRow,
    target: &weft_plugin_sdk::Target,
) -> Result<()> {
    crate::codec::version(value.version)?;
    for s in [
        &value.namespace,
        &value.command_id,
        &value.publication_scope,
        &value.item_id,
    ] {
        text(s, 256, "publication identity")?;
    }
    text(&value.target_key, MAX_KEY_BYTES, "publication target")?;
    if value.object_revision == 0
        || value.canonical_id != record.source_key
        || value.canonical_id != target.id
        || value.source_version != target.version
        || (value.kind == PublishedKind::Folder) != target.directory
    {
        return Err(Error::Mismatch("historical publication source"));
    }
    match (value.kind, &value.file) {
        (PublishedKind::Folder, None) => (),
        (PublishedKind::File, Some(file)) => {
            text(&file.hash, 256, "file hash")?;
            text(&file.media_type, 256, "media type")?;
            if Some(file.size) != target.size {
                return Err(Error::Mismatch("publication target size"));
            }
        }
        _ => return Err(Error::Invalid("publication file/kind")),
    }
    if let Some(receipt) = &value.item_receipt {
        if !receipt.durable || !receipt.applied || receipt.sequence == 0 {
            return Err(Error::Invalid("incomplete Item receipt"));
        }
        text(&receipt.batch_id, 256, "Item batch")?;
    }
    Ok(())
}
fn recorded(
    value: &RecordedOutcome,
    record: &RecordRow,
    decision: Option<&Decision>,
    run: &RunPin,
    spec: &CapabilitySpec,
) -> Result<()> {
    let decision = decision.ok_or(Error::Mismatch("outcome requires persisted decision"))?;
    match (value, &decision.outcome) {
        (RecordedOutcome::Published { proof }, PreparedOutcome::Publish { target }) => {
            published(proof, record, target)?
        }
        (
            RecordedOutcome::MetadataOnly { evidence },
            PreparedOutcome::MetadataOnly { evidence: expected },
        )
        | (
            RecordedOutcome::VerifiedMissing { evidence },
            PreparedOutcome::VerifiedMissing { evidence: expected },
        ) if evidence == expected => evidence_ref(evidence, run)?,
        (
            RecordedOutcome::ExcludedByPolicy { reason, evidence },
            PreparedOutcome::ExcludedByPolicy {
                reason: expected_reason,
                evidence: expected_evidence,
            },
        ) if reason == expected_reason && evidence == expected_evidence => {
            state(reason, run_scope(run)?, spec)?;
            evidence_ref(evidence, run)?;
        }
        _ => return Err(Error::Mismatch("recorded outcome/decision")),
    }
    Ok(())
}
fn evidence_row(value: &EvidenceRow, run: &RunPin, spec: &CapabilitySpec) -> Result<()> {
    match value {
        EvidenceRow::HeadHeader { head: slot, value } => {
            state(value, head_scope(head(run, *slot)?)?, spec)?
        }
        EvidenceRow::StateEntry { entry: e } => entry(e, run, spec)?,
        EvidenceRow::PageHeader { page: p } => {
            page(&p.page)?;
            if let Some(seal) = &p.sealed {
                page_seal(seal)?;
                if seal.page != p.page
                    || seal.part_count != p.stored_parts
                    || seal.record_count != p.stored_records
                {
                    return Err(Error::Mismatch("page manifest seal"));
                }
            }
        }
        EvidenceRow::PagePart { part } => {
            page(&part.page)?;
            state(&part.value, run_scope(run)?, spec)?;
        }
        EvidenceRow::Record {
            row: r,
            decision: d,
            outcome,
        } => {
            row(r, run, spec)?;
            if let Some(d) = d {
                if d.record != r.ordinal {
                    return Err(Error::Mismatch("record decision"));
                }
                decision(d, run, spec)?;
            }
            if let Some(outcome) = outcome {
                recorded(outcome, r, d.as_ref(), run, spec)?;
            }
        }
    }
    Ok(())
}

fn state_match(slot: u16, read: &StateRead, row: &EvidenceRow) -> bool {
    match (read, row) {
        (StateRead::Header, EvidenceRow::HeadHeader { head, .. }) => slot == *head,
        (StateRead::Point { set, key }, EvidenceRow::StateEntry { entry }) => {
            entry.head == slot && &entry.set == set && &entry.key == key
        }
        (StateRead::KeysetPage { set, .. }, EvidenceRow::StateEntry { entry }) => {
            entry.head == slot && &entry.set == set
        }
        _ => false,
    }
}
fn matches_query(query: &EvidenceRead, row: &EvidenceRow) -> bool {
    match query {
        EvidenceRead::OldCheckpoint { head, read } => state_match(head.slot, read, row),
        EvidenceRead::RunPage { page, read } => match (read, row) {
            (PageRead::Header, EvidenceRow::PageHeader { page: p }) => &p.page == page,
            (PageRead::Point { index }, EvidenceRow::PagePart { part }) => {
                &part.page == page && part.index == *index
            }
            (PageRead::KeysetPage { .. }, EvidenceRow::PagePart { part }) => &part.page == page,
            _ => false,
        },
        EvidenceRead::RunRecord { read } => match (read, row) {
            (RecordRead::Candidate { head, read }, row) => state_match(*head, read, row),
            (RecordRead::Point { ordinal }, EvidenceRow::Record { row, .. }) => {
                row.ordinal == *ordinal
            }
            (RecordRead::KeysetPage { .. }, EvidenceRow::Record { .. }) => true,
            (RecordRead::OnPage { page, .. }, EvidenceRow::Record { row, .. }) => &row.page == page,
            (RecordRead::SourceKey { key, .. }, EvidenceRow::Record { row, .. }) => {
                &row.source_key == key
            }
            _ => false,
        },
    }
}
fn state_cursor(read: &StateRead) -> Option<(Option<u64>, u16)> {
    if let StateRead::KeysetPage { after, limit, .. } = read {
        Some((*after, *limit))
    } else {
        None
    }
}
fn cursor(query: &EvidenceRead) -> Option<(Option<u64>, u16)> {
    match query {
        EvidenceRead::OldCheckpoint { read, .. } => state_cursor(read),
        EvidenceRead::RunPage {
            read: PageRead::KeysetPage { after, limit },
            ..
        } => Some((after.map(u64::from), *limit)),
        EvidenceRead::RunPage { .. } => None,
        EvidenceRead::RunRecord { read } => match read {
            RecordRead::KeysetPage { after, limit }
            | RecordRead::OnPage { after, limit, .. }
            | RecordRead::SourceKey { after, limit, .. } => Some((*after, *limit)),
            RecordRead::Candidate { read, .. } => state_cursor(read),
            RecordRead::Point { .. } => None,
        },
    }
}
fn ordinal(row: &EvidenceRow) -> Option<u64> {
    match row {
        EvidenceRow::StateEntry { entry } => Some(entry.ordinal),
        EvidenceRow::PagePart { part } => Some(u64::from(part.index)),
        EvidenceRow::Record { row, .. } => Some(row.ordinal),
        _ => None,
    }
}
fn reply(value: &EvidenceReply, run: &RunPin, spec: &CapabilitySpec) -> Result<()> {
    let check = |row: &EvidenceRow| -> Result<()> {
        if !matches_query(&value.request.read, row) {
            return Err(Error::Mismatch("evidence row scope/key"));
        }
        evidence_row(row, run, spec)
    };
    match (cursor(&value.request.read), &value.result) {
        (None, EvidenceResult::Missing) => (),
        (None, EvidenceResult::Found { row }) => check(row)?,
        (Some((after, limit)), EvidenceResult::Page { rows, end }) => {
            if rows.len() > usize::from(limit) {
                return Err(Error::Limit("evidence requested rows"));
            }
            let mut previous = after;
            for row in rows {
                check(row)?;
                let n = ordinal(row).ok_or(Error::Mismatch("evidence cursor type"))?;
                if previous.is_some_and(|old| n <= old) {
                    return Err(Error::Mismatch("evidence keyset order"));
                }
                previous = Some(n);
            }
            if let PageEnd::More { after: next } = end
                && (rows.is_empty() || previous != Some(*next))
            {
                return Err(Error::Mismatch("evidence next cursor"));
            }
        }
        _ => return Err(Error::Mismatch("evidence point/page result")),
    }
    Ok(())
}

pub(super) fn request(value: &ScanStepRequest, descriptor: &Descriptor) -> Result<()> {
    let spec = validate_execution(&value.execution, Capability::Scan, descriptor)?;
    id(value.run.run_id)?;
    page_len(value.run.heads.len())?;
    if value.run.binding_digest != binding_digest(&value.execution.binding)? {
        return Err(Error::Mismatch("run binding"));
    }
    if matches!(
        spec,
        CapabilitySpec::Scan {
            mode: ScanMode::Incremental,
            ..
        }
    ) && value.run.heads.is_empty()
    {
        return Err(Error::Invalid("incremental head pins"));
    }
    if matches!(
        spec,
        CapabilitySpec::Scan {
            mode: ScanMode::BoundedRescan,
            ..
        }
    ) && !value.run.heads.is_empty()
    {
        return Err(Error::Invalid("bounded rescan cannot claim checkpoint"));
    }
    for (i, h) in value.run.heads.iter().enumerate() {
        id(h.scope_id)?;
        if value.run.heads[..i]
            .iter()
            .any(|old| old.slot == h.slot || old.scope_id == h.scope_id)
        {
            return Err(Error::Invalid("duplicate head pin"));
        }
    }
    if let Some(part) = &value.continuation {
        state(part, run_scope(&value.run)?, spec)?;
    }
    if let Some(part) = &value.run_input {
        state(part, run_scope(&value.run)?, spec)?;
    }
    if let Some(evidence) = &value.evidence {
        let pending = value
            .step
            .checked_sub(1)
            .ok_or(Error::Mismatch("step zero evidence"))?;
        query(&evidence.request, &value.run, pending)?;
        reply(evidence, &value.run, spec)?;
    }
    Ok(())
}

pub(super) fn response(
    request: &ScanStepRequest,
    value: &ScanStepResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    if value.run_id != request.run.run_id
        || value.binding_digest != request.run.binding_digest
        || value.step != request.step
        || value.previous_digest != request.previous_digest
    {
        return Err(Error::Mismatch("scan step reply"));
    }
    let run = &request.run;
    let spec = descriptor.capability(Capability::Scan)?;
    for len in [
        value.records.len(),
        value.decisions.len(),
        value.candidate_entries.len(),
        value.candidate_headers.len(),
    ] {
        page_len(len)?;
    }
    page_len(
        value.records.len()
            + value.decisions.len()
            + value.candidate_entries.len()
            + value.candidate_headers.len(),
    )?;
    for (i, r) in value.records.iter().enumerate() {
        row(r, run, spec)?;
        if i > 0 && value.records[i - 1].ordinal.checked_add(1) != Some(r.ordinal) {
            return Err(Error::Mismatch("record batch order"));
        }
    }
    for (i, d) in value.decisions.iter().enumerate() {
        if value.decisions[..i]
            .iter()
            .any(|old| old.record == d.record)
        {
            return Err(Error::Invalid("duplicate decision"));
        }
        decision(d, run, spec)?;
        if let PreparedOutcome::Publish { target } = &d.outcome
            && let Some(row) = value.records.iter().find(|row| row.ordinal == d.record)
            && row.source_key != target.id
        {
            return Err(Error::Mismatch("decision canonical target"));
        }
    }
    for (i, e) in value.candidate_entries.iter().enumerate() {
        entry(e, run, spec)?;
        if value.candidate_entries[..i].iter().any(|old| {
            old.head == e.head
                && (old.ordinal == e.ordinal || (old.set == e.set && old.key == e.key))
        }) {
            return Err(Error::Invalid("duplicate candidate entry"));
        }
    }
    for (i, h) in value.candidate_headers.iter().enumerate() {
        state(&h.value, head_scope(head(run, h.head)?)?, spec)?;
        if value.candidate_headers[..i]
            .iter()
            .any(|old| old.head == h.head)
        {
            return Err(Error::Invalid("duplicate candidate header"));
        }
    }
    if let Some(part) = &value.page_part {
        page(&part.page)?;
        state(&part.value, run_scope(run)?, spec)?;
    }
    if let Some(seal) = &value.seal_page {
        page_seal(seal)?;
        if value
            .page_part
            .as_ref()
            .is_some_and(|part| part.page != seal.page || part.index >= seal.part_count)
        {
            return Err(Error::Mismatch("page part/seal"));
        }
    }
    if let Some(part) = &value.continuation {
        state(part, run_scope(run)?, spec)?;
    }
    match &value.next {
        ScanNext::Continue => (),
        ScanNext::ReadEvidence { request: pending } => query(pending, run, request.step)?,
        ScanNext::Prepared { seal } => {
            if value.continuation.is_some() || seal.candidates.len() > run.heads.len() {
                return Err(Error::Mismatch("prepared candidate heads/continuation"));
            }
            for (i, c) in seal.candidates.iter().enumerate() {
                state(&c.header, head_scope(head(run, c.head)?)?, spec)?;
                if seal.candidates[..i].iter().any(|old| old.head == c.head) {
                    return Err(Error::Invalid("duplicate candidate seal"));
                }
            }
        }
    }
    // Persisted continuity, pending-query equality, sealed ranges/counts/digests,
    // immutable headers/rows, total provider budgets and complete decisions are
    // checked by the actor in the accepting transaction, not guessed here.
    Ok(())
}
