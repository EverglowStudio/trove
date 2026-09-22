use super::*;

fn operation(value: &OperationRef) -> Result<()> {
    id(value.id)?;
    reference(&value.key)
}
fn remote_ref(value: &TypedRef, spec: &CapabilitySpec) -> Result<()> {
    reference(value)?;
    if let CapabilitySpec::ExternalOperation {
        reference_formats, ..
    } = spec
        && reference_formats.contains(&value.format)
    {
        return Ok(());
    }
    Err(Error::Unsupported("external reference format"))
}
fn correlation(value: &DispatchCorrelation) -> Result<()> {
    operation(&value.operation)?;
    id(value.fence_id)?;
    id(value.quote_id)?;
    if value.expected_revision == 0
        || value.expected_revision.checked_add(1) != Some(value.fence_revision)
    {
        return Err(Error::Mismatch("fence revision"));
    }
    Ok(())
}
fn proposal(value: &QuoteProposal, spec: &CapabilitySpec) -> Result<()> {
    operation(&value.operation)?;
    id(value.quote_id)?;
    if value.operation_revision == 0 {
        return Err(Error::Invalid("quote revision"));
    }
    material(&value.request, value.binding_digest, spec)?;
    material(&value.confirmation, value.binding_digest, spec)?;
    if digest(&value.request)? != value.request_digest {
        return Err(Error::Mismatch("exact request digest"));
    }
    encode_bounded(value, MAX_MATERIAL_BYTES)?;
    Ok(())
}

pub(super) fn quote_request(value: &QuoteRequest, descriptor: &Descriptor) -> Result<()> {
    let spec = validate_execution(&value.execution, Capability::ExternalOperation, descriptor)?;
    operation(&value.operation)?;
    if value.operation_revision == 0 {
        return Err(Error::Invalid("quote revision"));
    }
    let selection = &value.selection;
    provider(&selection.origin.provider)?;
    record_ref(&selection.origin.source)?;
    record_ref(&selection.origin.account)?;
    id(selection.origin.selection_id)?;
    reference(&selection.selected)?;
    material(
        &selection.material,
        material_origin_scope(&selection.origin)?,
        spec,
    )?;
    encode_bounded(selection, MAX_MATERIAL_BYTES)?;
    if let Some(previous) = &value.previous_confirmation {
        correlation(&previous.dispatch)?;
        if previous.dispatch.operation != value.operation
            || previous.dispatch.binding_digest != binding_digest(&value.execution.binding)?
            || previous.dispatch.fence_revision >= value.operation_revision
        {
            return Err(Error::Mismatch("previous confirmation association"));
        }
        material(&previous.receipt, previous.dispatch.binding_digest, spec)?;
        encode_bounded(previous, MAX_MATERIAL_BYTES)?;
    }
    Ok(())
}
pub(super) fn quote_response(
    request: &QuoteRequest,
    value: &QuoteResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    let spec = descriptor.capability(Capability::ExternalOperation)?;
    let p = &value.proposal;
    proposal(p, spec)?;
    if p.operation != request.operation
        || p.operation_revision != request.operation_revision
        || p.binding_digest != binding_digest(&request.execution.binding)?
        || p.selection_digest != digest(&request.selection)?
        || p.previous_confirmation
            != request
                .previous_confirmation
                .as_ref()
                .map(digest)
                .transpose()?
    {
        return Err(Error::Mismatch("quote association"));
    }
    encode_bounded(value, MAX_MATERIAL_BYTES)?;
    Ok(())
}
pub(super) fn dispatch_request(value: &DispatchRequest, descriptor: &Descriptor) -> Result<()> {
    let spec = validate_execution(&value.execution, Capability::ExternalOperation, descriptor)?;
    proposal(&value.quote, spec)?;
    correlation(&value.dispatch)?;
    id(value.consent.confirmation_id)?;
    let q = &value.quote;
    let c = &value.consent;
    let d = &value.dispatch;
    if q.binding_digest != binding_digest(&value.execution.binding)?
        || d.binding_digest != q.binding_digest
        || d.operation != q.operation
        || c.operation_revision != q.operation_revision
        || c.operation_revision > d.expected_revision
        || c.quote_digest != digest(q)?
        || d.quote_digest != c.quote_digest
        || d.quote_id != q.quote_id
        || c.confirmation_digest != digest(&q.confirmation)?
        || c.request_digest != q.request_digest
        || d.request_digest != q.request_digest
        || d.consent_digest != digest(c)?
        || c.previous_confirmation != q.previous_confirmation
        || d.previous_confirmation != q.previous_confirmation
    {
        return Err(Error::Mismatch("dispatch quote/consent/fence association"));
    }
    Ok(())
}
pub(super) fn dispatch_response(
    request: &DispatchRequest,
    value: &DispatchResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    if value.dispatch != request.dispatch {
        return Err(Error::Mismatch("dispatch reply"));
    }
    let spec = descriptor.capability(Capability::ExternalOperation)?;
    let scope = value.dispatch.binding_digest;
    match &value.outcome {
        DispatchOutcome::Accepted { reference, receipt } => {
            remote_ref(reference, spec)?;
            material(receipt, scope, spec)?;
        }
        DispatchOutcome::NeedConfirm { receipt } | DispatchOutcome::Rejected { receipt } => {
            material(receipt, scope, spec)?
        }
        DispatchOutcome::NotSent {
            proof: NotSentProof::ExecuteNotStarted { evidence },
        } => material(evidence, scope, spec)?,
        DispatchOutcome::Unknown { evidence } => {
            if let Some(evidence) = evidence {
                material(evidence, scope, spec)?;
            }
        }
    }
    encode_bounded(value, MAX_MATERIAL_BYTES)?;
    Ok(())
}
pub(super) fn inspect_request(
    value: &InspectExternalRequest,
    descriptor: &Descriptor,
) -> Result<()> {
    let spec = validate_execution(&value.execution, Capability::ExternalOperation, descriptor)?;
    correlation(&value.accepted.dispatch)?;
    if value.accepted.dispatch.binding_digest != binding_digest(&value.execution.binding)? {
        return Err(Error::Mismatch("inspection binding"));
    }
    remote_ref(&value.accepted.reference, spec)
}
pub(super) fn inspect_response(
    request: &InspectExternalRequest,
    value: &InspectExternalResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    if value.accepted != request.accepted {
        return Err(Error::Mismatch("original accepted reference"));
    }
    let spec = descriptor.capability(Capability::ExternalOperation)?;
    let scope = request.accepted.dispatch.binding_digest;
    match &value.outcome {
        InspectExternalOutcome::Pending { observation }
        | InspectExternalOutcome::Rejected { observation } => material(observation, scope, spec)?,
        InspectExternalOutcome::Unknown { observation } => {
            if let Some(observation) = observation {
                material(observation, scope, spec)?;
            }
        }
        InspectExternalOutcome::Ready { version } => {
            if version.reference != request.accepted.reference || version.target.directory {
                return Err(Error::Mismatch("ready reference/file"));
            }
            target(&version.target)?;
            material(&version.observation, scope, spec)?;
        }
    }
    encode_bounded(value, MAX_MATERIAL_BYTES)?;
    Ok(())
}
