mod rows;
mod seals;
use super::{entities::*, *};
use uuid::Uuid;

impl ManagementStore {
    /// One accepted step is the atomic unit: immutable observations, decisions,
    /// candidate fragments, the single pending read, cursor and digest chain.
    pub(crate) async fn accept_scan_step(
        &self,
        owner: &str,
        input: &ScanStepRequest,
        output: &ScanStepResponse,
    ) -> Result<Scan> {
        let id = input.run.run_id.to_string();
        let input_digest = digest(input)?;
        let output_digest = digest(output)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut run = load_run(&tx, &id).await?;
            if let Some(step) = step::Entity::find_by_id((id.clone(), number(input.step)?))
                .one(&tx)
                .await?
            {
                if step.request_digest != input_digest || step.response_digest != output_digest {
                    return Err(Error::Conflict);
                }
                return snapshot(&run);
            }
            if run.details != "full"
                || run.state != "observing"
                || run.owner.as_deref() != Some(owner)
                || run.cancel_requested
                || run.step != number(input.step)?
                || run.previous_digest != hex(&input.previous_digest)
            {
                return Err(Error::Conflict);
            }
            let request: PrepareScan = decode(&run.request)?;
            let descriptor: Descriptor = decode(&run.descriptor)?;
            protocol::validate_response(
                &Request::ScanStep(input.clone()),
                &Response::ScanStep(output.clone()),
                &descriptor,
            )?;
            if input.execution != request.execution
                || input.run_input != request.run_input
                || input.run.heads != request.heads
                || input.run.binding_digest != binding_digest(&request.execution.binding)?
                || input.continuation != run.continuation.as_deref().map(decode).transpose()?
            {
                return Err(Error::Evidence(
                    "scan input does not match the frozen command",
                ));
            }
            guard_binding(self, &tx, &request.execution).await?;
            guard_heads(&tx, &id).await?;
            let pending: Option<EvidenceRequest> =
                run.pending_read.as_deref().map(decode).transpose()?;
            match (pending, &input.evidence) {
                (None, None) => {}
                (Some(pending), Some(reply))
                    if pending == reply.request
                        && pending.pending_step.checked_add(1) == Some(input.step) =>
                {
                    let expected =
                        evidence::read_evidence(&tx, &run, &request, &pending.read).await?;
                    if reply.result != expected {
                        return Err(Error::Evidence("evidence reply changed"));
                    }
                }
                _ => return Err(Error::Evidence("unsolicited or missing evidence reply")),
            }
            validate_output(input, output)?;
            if let Some(part) = &output.page_part {
                rows::page_part(&tx, &mut run, part).await?;
            }
            for record in &output.records {
                rows::record(&tx, &mut run, record).await?;
            }
            if let Some(seal) = &output.seal_page {
                seals::page(&tx, &mut run, seal).await?;
            }
            for entry in &output.candidate_entries {
                rows::candidate_entry(&tx, &mut run, entry).await?;
            }
            for header in &output.candidate_headers {
                rows::candidate_header(&tx, &run, header).await?;
            }
            for decision in &output.decisions {
                rows::decision(self, &tx, &run, &request, decision).await?;
            }
            let pending = match &output.next {
                ScanNext::Continue => None,
                ScanNext::ReadEvidence { request } => Some(request),
                ScanNext::Prepared { seal } => {
                    seals::prepared(&tx, &run, seal).await?;
                    run.prepared_seal = Some(encode(seal)?);
                    run.prepared_digest = Some(digest(seal)?);
                    run.state = "prepared".into();
                    run.owner = None;
                    None
                }
            };
            step::Entity::insert(step::ActiveModel {
                scan_id: Set(id.clone()),
                number: Set(number(input.step)?),
                request_digest: Set(input_digest),
                response_digest: Set(output_digest.clone()),
                previous_digest: Set(hex(&input.previous_digest)),
            })
            .exec_without_returning(&tx)
            .await?;
            run.step = run.step.checked_add(1).ok_or(Error::Capacity)?;
            run.previous_digest = output_digest;
            run.continuation = output.continuation.as_ref().map(encode).transpose()?;
            run.pending_read = pending.map(encode).transpose()?;
            run.pending_read_digest = pending.map(digest).transpose()?;
            run.revision = run.revision.checked_add(1).ok_or(Error::Capacity)?;
            let updated = run.into_active_model().reset_all().update(&tx).await?;
            snapshot(&updated)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn cancel_idle_scan(&self, id: Uuid) -> Result<Scan> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = load_run(&tx, &id.to_string()).await?;
            if row.state == "committed" || row.state == "cancelled" {
                return snapshot(&row);
            }
            if row.owner.is_some() {
                return Err(Error::Conflict);
            }
            // Pending weft-ingest work remains explicitly recoverable, never erased by
            // merely withdrawing a local observer.
            row.cancel_requested = true;
            row.state = "cancelled".into();
            row.revision = row.revision.checked_add(1).ok_or(Error::Capacity)?;
            snapshot(&row.into_active_model().reset_all().update(&tx).await?)
        }
        .await;
        store::finish(tx, result).await
    }
}

fn validate_output(input: &ScanStepRequest, out: &ScanStepResponse) -> Result<()> {
    if out.run_id != input.run.run_id
        || out.binding_digest != input.run.binding_digest
        || out.step != input.step
        || out.previous_digest != input.previous_digest
    {
        return Err(Error::Evidence("step correlation"));
    }
    let count = out.records.len()
        + out.decisions.len()
        + out.candidate_entries.len()
        + out.candidate_headers.len();
    if count > MAX_PAGE_ROWS {
        return Err(Error::Capacity);
    }
    let scope = run_scope(&input.run)?;
    if let Some(part) = &out.continuation {
        part.validate(scope)?;
    }
    if let Some(part) = &out.page_part {
        part.value.validate(scope)?;
    }
    for row in &out.records {
        row.metadata.validate(scope)?;
        store::text(&row.source_key, MAX_KEY_BYTES)?;
        if row.source_version.len() > MAX_KEY_BYTES {
            return Err(Error::Capacity);
        }
    }
    for entry in &out.candidate_entries {
        let pin = input
            .run
            .heads
            .iter()
            .find(|h| h.slot == entry.head)
            .ok_or(Error::Evidence("unknown candidate head"))?;
        entry.value.validate(head_scope(pin)?)?;
        store::text(&entry.set, MAX_KEY_BYTES)?;
        store::text(&entry.key, MAX_KEY_BYTES)?;
    }
    for header in &out.candidate_headers {
        let pin = input
            .run
            .heads
            .iter()
            .find(|h| h.slot == header.head)
            .ok_or(Error::Evidence("unknown candidate head"))?;
        header.value.validate(head_scope(pin)?)?;
    }
    if let ScanNext::ReadEvidence { request } = &out.next {
        if request.run_id != input.run.run_id
            || request.binding_digest != input.run.binding_digest
            || request.pending_step != input.step
        {
            return Err(Error::Evidence("pending read correlation"));
        }
        if let EvidenceRead::OldCheckpoint { head, .. } = &request.read
            && !input.run.heads.contains(head)
        {
            return Err(Error::Evidence("unknown old checkpoint"));
        }
    }
    if let ScanNext::Prepared { seal } = &out.next {
        if out.continuation.is_some() {
            return Err(Error::Evidence("prepared scan has continuation"));
        }
        let mut slots = std::collections::BTreeSet::new();
        for c in &seal.candidates {
            let pin = input
                .run
                .heads
                .iter()
                .find(|h| h.slot == c.head)
                .ok_or(Error::Evidence("unknown candidate head"))?;
            if !slots.insert(c.head) {
                return Err(Error::Evidence("duplicate candidate seal"));
            }
            c.header.validate(head_scope(pin)?)?;
        }
    }
    encode(out)?;
    Ok(())
}
