//! Typed projections into the existing Management service. Common conversions
//! are defined once in scan::wire::common; no JSON business DTO bridge.
mod publication;
use super::api::*;
use crate::{Error, Result, api as a, store};
use trove_integration_protocol as p;
use uuid::Uuid;

fn id(value: &str) -> Result<Uuid> {
    store::uuid(value)?;
    let id = Uuid::parse_str(value).map_err(|_| Error::Invalid("UUID"))?;
    if id.is_nil() {
        return Err(Error::Invalid("nil UUID"));
    }
    Ok(id)
}
macro_rules! required {
    ($value:expr) => {
        $value
            .into_option()
            .ok_or(Error::Invalid("required external field"))?
    };
}

impl TryFrom<a::ExternalOperationRef> for p::OperationRef {
    type Error = Error;
    fn try_from(v: a::ExternalOperationRef) -> Result<Self> {
        Ok(Self {
            id: id(&v.id)?,
            key: required!(v.key).try_into()?,
        })
    }
}
impl From<p::OperationRef> for a::ExternalOperationRef {
    fn from(v: p::OperationRef) -> Self {
        Self {
            id: v.id.to_string(),
            key: Some(v.key.into()).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalMaterialOrigin> for p::MaterialOrigin {
    type Error = Error;
    fn try_from(v: a::ExternalMaterialOrigin) -> Result<Self> {
        Ok(Self {
            provider: required!(v.provider).into(),
            source: required!(v.source).try_into()?,
            account: required!(v.account).try_into()?,
            selection_id: id(&v.selection_id)?,
        })
    }
}
impl From<p::MaterialOrigin> for a::ExternalMaterialOrigin {
    fn from(v: p::MaterialOrigin) -> Self {
        Self {
            provider: Some(v.provider.into()).into(),
            source: Some(v.source.into()).into(),
            account: Some(v.account.into()).into(),
            selection_id: v.selection_id.to_string(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalSelectedMaterial> for p::SelectedMaterial {
    type Error = Error;
    fn try_from(v: a::ExternalSelectedMaterial) -> Result<Self> {
        Ok(Self {
            origin: required!(v.origin).try_into()?,
            selected: required!(v.selected).try_into()?,
            material: required!(v.material).try_into()?,
        })
    }
}
impl From<p::SelectedMaterial> for a::ExternalSelectedMaterial {
    fn from(v: p::SelectedMaterial) -> Self {
        Self {
            origin: Some(v.origin.into()).into(),
            selected: Some(v.selected.into()).into(),
            material: Some(v.material.into()).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalQuoteProposal> for p::QuoteProposal {
    type Error = Error;
    fn try_from(v: a::ExternalQuoteProposal) -> Result<Self> {
        Ok(Self {
            binding_digest: required!(v.binding_digest).try_into()?,
            operation: required!(v.operation).try_into()?,
            operation_revision: v.operation_revision,
            quote_id: id(&v.quote_id)?,
            selection_digest: required!(v.selection_digest).try_into()?,
            request: required!(v.request).try_into()?,
            request_digest: required!(v.request_digest).try_into()?,
            confirmation: required!(v.confirmation).try_into()?,
            previous_confirmation: v
                .previous_confirmation
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
        })
    }
}
impl From<p::QuoteProposal> for a::ExternalQuoteProposal {
    fn from(v: p::QuoteProposal) -> Self {
        Self {
            binding_digest: Some(v.binding_digest.into()).into(),
            operation: Some(v.operation.into()).into(),
            operation_revision: v.operation_revision,
            quote_id: v.quote_id.to_string(),
            selection_digest: Some(v.selection_digest.into()).into(),
            request: Some(v.request.into()).into(),
            request_digest: Some(v.request_digest.into()).into(),
            confirmation: Some(v.confirmation.into()).into(),
            previous_confirmation: v.previous_confirmation.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalConsent> for p::Consent {
    type Error = Error;
    fn try_from(v: a::ExternalConsent) -> Result<Self> {
        Ok(Self {
            confirmation_id: id(&v.confirmation_id)?,
            operation_revision: v.operation_revision,
            quote_digest: required!(v.quote_digest).try_into()?,
            request_digest: required!(v.request_digest).try_into()?,
            confirmation_digest: required!(v.confirmation_digest).try_into()?,
            previous_confirmation: v
                .previous_confirmation
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
        })
    }
}
impl From<p::Consent> for a::ExternalConsent {
    fn from(v: p::Consent) -> Self {
        Self {
            confirmation_id: v.confirmation_id.to_string(),
            operation_revision: v.operation_revision,
            quote_digest: Some(v.quote_digest.into()).into(),
            request_digest: Some(v.request_digest.into()).into(),
            confirmation_digest: Some(v.confirmation_digest.into()).into(),
            previous_confirmation: v.previous_confirmation.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalDispatchCorrelation> for p::DispatchCorrelation {
    type Error = Error;
    fn try_from(v: a::ExternalDispatchCorrelation) -> Result<Self> {
        Ok(Self {
            binding_digest: required!(v.binding_digest).try_into()?,
            operation: required!(v.operation).try_into()?,
            expected_revision: v.expected_revision,
            fence_revision: v.fence_revision,
            fence_id: id(&v.fence_id)?,
            quote_id: id(&v.quote_id)?,
            quote_digest: required!(v.quote_digest).try_into()?,
            request_digest: required!(v.request_digest).try_into()?,
            consent_digest: required!(v.consent_digest).try_into()?,
            previous_confirmation: v
                .previous_confirmation
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
        })
    }
}
impl From<p::DispatchCorrelation> for a::ExternalDispatchCorrelation {
    fn from(v: p::DispatchCorrelation) -> Self {
        Self {
            binding_digest: Some(v.binding_digest.into()).into(),
            operation: Some(v.operation.into()).into(),
            expected_revision: v.expected_revision,
            fence_revision: v.fence_revision,
            fence_id: v.fence_id.to_string(),
            quote_id: v.quote_id.to_string(),
            quote_digest: Some(v.quote_digest.into()).into(),
            request_digest: Some(v.request_digest.into()).into(),
            consent_digest: Some(v.consent_digest.into()).into(),
            previous_confirmation: v.previous_confirmation.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalAcceptedReference> for p::AcceptedReference {
    type Error = Error;
    fn try_from(v: a::ExternalAcceptedReference) -> Result<Self> {
        Ok(Self {
            dispatch: required!(v.dispatch).try_into()?,
            reference: required!(v.reference).try_into()?,
            receipt_digest: required!(v.receipt_digest).try_into()?,
        })
    }
}
impl From<p::AcceptedReference> for a::ExternalAcceptedReference {
    fn from(v: p::AcceptedReference) -> Self {
        Self {
            dispatch: Some(v.dispatch.into()).into(),
            reference: Some(v.reference.into()).into(),
            receipt_digest: Some(v.receipt_digest.into()).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::ExternalReadyVersion> for p::ReadyVersion {
    type Error = Error;
    fn try_from(v: a::ExternalReadyVersion) -> Result<Self> {
        Ok(Self {
            reference: required!(v.reference).try_into()?,
            target: required!(v.target).into(),
            observation: required!(v.observation).try_into()?,
        })
    }
}
impl From<p::ReadyVersion> for a::ExternalReadyVersion {
    fn from(v: p::ReadyVersion) -> Self {
        Self {
            reference: Some(v.reference.into()).into(),
            target: Some(v.target.into()).into(),
            observation: Some(v.observation.into()).into(),
            ..Default::default()
        }
    }
}

impl From<p::InspectExternalResponse> for a::ExternalInspection {
    fn from(v: p::InspectExternalResponse) -> Self {
        use a::external_inspection::Outcome;
        let outcome = match v.outcome {
            p::InspectExternalOutcome::Pending { observation } => {
                Outcome::Pending(a::IntegrationMaterial::from(observation).into())
            }
            p::InspectExternalOutcome::Ready { version } => {
                Outcome::Ready(a::ExternalReadyVersion::from(version).into())
            }
            p::InspectExternalOutcome::Rejected { observation } => {
                Outcome::Rejected(a::IntegrationMaterial::from(observation).into())
            }
            p::InspectExternalOutcome::Unknown { observation } => Outcome::Unknown(
                a::ExternalUnknownObservation {
                    observation: observation.map(Into::into).into(),
                    ..Default::default()
                }
                .into(),
            ),
        };
        Self {
            accepted: Some(v.accepted.into()).into(),
            outcome: Some(outcome),
            ..Default::default()
        }
    }
}
fn external_state(state: p::ExternalState) -> i32 {
    match state {
        p::ExternalState::Selected => 1,
        p::ExternalState::Quoted => 2,
        p::ExternalState::DispatchFenced => 3,
        p::ExternalState::Accepted => 4,
        p::ExternalState::NeedConfirm => 5,
        p::ExternalState::Rejected => 6,
        p::ExternalState::NotSent => 7,
        p::ExternalState::Unknown => 8,
        p::ExternalState::Withdrawn => 9,
    }
}

impl From<DispatchDiagnostic> for a::ExternalDispatchDiagnostic {
    fn from(v: DispatchDiagnostic) -> Self {
        let reason = match v.reason {
            None => 0,
            Some(DispatchReason::Accepted) => 1,
            Some(DispatchReason::NeedConfirm) => 2,
            Some(DispatchReason::Rejected) => 3,
            Some(DispatchReason::Cancelled) => 4,
            Some(DispatchReason::TransportSetup) => 5,
            Some(DispatchReason::InvalidInput) => 6,
            Some(DispatchReason::InvalidContextBeforeExecute) => 7,
            Some(DispatchReason::Transport) => 8,
            Some(DispatchReason::Unreadable) => 9,
            Some(DispatchReason::CancelledAfterSend) => 10,
            Some(DispatchReason::AmbiguousResponse) => 11,
            Some(DispatchReason::LostCompletion) => 12,
            Some(DispatchReason::InvalidCompletion) => 13,
            Some(DispatchReason::RecoveredFence) => 14,
            Some(DispatchReason::InvalidJson) => 15,
            Some(DispatchReason::InvalidTaskShape) => 16,
            Some(DispatchReason::SourceMismatch) => 17,
        };
        Self {
            state: external_state(v.state).into(),
            reason: reason.into(),
            http_status: v.http_status.map(u32::from),
            ..Default::default()
        }
    }
}

impl From<OperationReceipt> for a::ExternalReceipt {
    fn from(v: OperationReceipt) -> Self {
        Self {
            command_id: v.command_id.to_string(),
            operation: Some(v.operation.into()).into(),
            binding: Some(v.binding.into()).into(),
            selection: Some(v.selection.into()).into(),
            revision: v.revision,
            state: external_state(v.state).into(),
            quote: v.quote.map(Into::into).into(),
            consent: v.consent.map(Into::into).into(),
            last_dispatch: v.last_dispatch.map(|v| v.to_string()),
            accepted: v.accepted.map(Into::into).into(),
            observation: v.observation.map(Into::into).into(),
            publication: v.publication.map(Into::into).into(),
            cancel_requested: v.cancel_requested,
            locally_drained: v.locally_drained,
            last_dispatch_diagnostic: v.last_dispatch_diagnostic.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<Operations> for a::ExternalOperations {
    fn from(v: Operations) -> Self {
        Self {
            operations: v.operations.into_iter().map(Into::into).collect(),
            next: v.next.map(|v| v.to_string()),
            ..Default::default()
        }
    }
}

fn call(v: a::ExternalCallOptions) -> Result<(a::RouteChoice, Vec<u8>)> {
    if !v.context.is_empty() {
        store::json_context(&v.context)?;
    }
    Ok((required!(v.route), v.context))
}
impl TryFrom<a::ExternalSelect> for SelectOperation {
    type Error = Error;
    fn try_from(v: a::ExternalSelect) -> Result<Self> {
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation: required!(v.operation).try_into()?,
            execution: required!(v.execution).try_into()?,
            selection: required!(v.selection).try_into()?,
        })
    }
}
impl TryFrom<a::ExternalConfirm> for ConfirmOperation {
    type Error = Error;
    fn try_from(v: a::ExternalConfirm) -> Result<Self> {
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation_id: id(&v.operation_id)?,
            expected_revision: v.expected_revision,
            accept_exact_request: v.accept_exact_request,
            consent: required!(v.consent).try_into()?,
        })
    }
}
impl TryFrom<a::ExternalCancel> for CancelOperation {
    type Error = Error;
    fn try_from(v: a::ExternalCancel) -> Result<Self> {
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation_id: id(&v.operation_id)?,
            expected_revision: v.expected_revision,
        })
    }
}
impl TryFrom<a::ExternalPage> for OperationPage {
    type Error = Error;
    fn try_from(v: a::ExternalPage) -> Result<Self> {
        Ok(Self {
            source_id: id(&v.source_id)?,
            after: v.after.as_deref().map(id).transpose()?,
            limit: v.limit,
        })
    }
}
pub(crate) fn operation_id(v: a::ExternalId) -> Result<Uuid> {
    id(&v.operation_id)
}
impl TryFrom<a::ExternalQuote> for QuoteOperation {
    type Error = Error;
    fn try_from(v: a::ExternalQuote) -> Result<Self> {
        let (route, context) = call(required!(v.call))?;
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation_id: id(&v.operation_id)?,
            expected_revision: v.expected_revision,
            route,
            context,
        })
    }
}
impl TryFrom<a::ExternalDispatch> for DispatchOperation {
    type Error = Error;
    fn try_from(v: a::ExternalDispatch) -> Result<Self> {
        let (route, context) = call(required!(v.call))?;
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation_id: id(&v.operation_id)?,
            expected_revision: v.expected_revision,
            confirmation_id: id(&v.confirmation_id)?,
            route,
            context,
        })
    }
}
impl TryFrom<a::ExternalInspect> for InspectOperation {
    type Error = Error;
    fn try_from(v: a::ExternalInspect) -> Result<Self> {
        let (route, context) = call(required!(v.call))?;
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation_id: id(&v.operation_id)?,
            expected_revision: v.expected_revision,
            route,
            context,
        })
    }
}
impl TryFrom<a::ExternalPublish> for PublishOperation {
    type Error = Error;
    fn try_from(v: a::ExternalPublish) -> Result<Self> {
        let (route, context) = call(required!(v.call))?;
        Ok(Self {
            command_id: id(&v.command_id)?,
            operation_id: id(&v.operation_id)?,
            expected_revision: v.expected_revision,
            ready_digest: required!(v.ready_digest).try_into()?,
            publication_scope: v.publication_scope,
            parent_item_id: v.parent_item_id,
            name: v.name,
            max_file_bytes: v.max_file_bytes,
            route,
            context,
        })
    }
}
