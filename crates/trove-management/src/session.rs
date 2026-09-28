//! Inspect an already configured account using its exact local credential generation.
pub(crate) mod wire;

use crate::{Error, Result, api::RouteChoice};
use trove_integration_protocol as p;
use uuid::Uuid;

/// Authentication bytes must be in the credential payload, never this context.
/// No Debug implementation: the supplied bytes are private even on rejection.
#[derive(Clone)]
pub struct InspectSession {
    pub command_id: Uuid,
    pub request: p::SessionRequest,
    pub route: RouteChoice,
    pub context: Vec<u8>,
}

/// Contains the account key; keep the receipt in the authorized management path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionReceipt {
    pub response: p::SessionResponse,
    pub remote_account: Option<p::RemoteAccount>,
}

impl SessionReceipt {
    /// Rescope the original source/selection for a new external operation.
    /// Select still checks current SQL facts and the provider descriptor. This
    /// receipt is not a durable or unforgeable authentication certificate.
    pub fn external_execution(&self, request: &p::SessionRequest) -> Result<p::Execution> {
        inspect_request(request)?;
        let p::SessionObservation::Authenticated {
            remote_account,
            facts,
            renewal: None,
        } = &self.response.observation
        else {
            return Err(Error::Conflict);
        };
        let account = self.remote_account.as_ref().ok_or(Error::Conflict)?;
        let inspected_scope = p::binding_digest(&request.execution.binding)?;
        request.execution.source.validate(inspected_scope)?;
        request.execution.selection.validate(inspected_scope)?;
        facts.validate(inspected_scope)?;
        if self.response.mode != p::SessionMode::Inspect
            || self.response.binding_digest != inspected_scope
            || request.execution.selection.digest != request.execution.binding.selection_digest
            || account.reference != *remote_account
            || account.revision == 0
            || account.revision != request.execution.binding.credential_revision
        {
            return Err(Error::Conflict);
        }
        let mut binding = request.execution.binding.clone();
        binding.capability = p::Capability::ExternalOperation;
        binding.remote_account = Some(account.clone());
        let scope = p::binding_digest(&binding)?;
        Ok(p::Execution {
            binding,
            source: p::StatePart::new(
                request.execution.source.format.clone(),
                scope,
                request.execution.source.bytes.clone(),
            )?,
            selection: p::StatePart::new(
                request.execution.selection.format.clone(),
                scope,
                request.execution.selection.bytes.clone(),
            )?,
        })
    }
}

pub(crate) fn inspect_request(request: &p::SessionRequest) -> Result<()> {
    let binding = &request.execution.binding;
    if request.mode != p::SessionMode::Inspect
        || binding.capability != p::Capability::Session
        || binding.remote_account.is_some()
        || binding.subscription.is_some()
        || binding.association.is_some()
    {
        return Err(Error::Invalid("configured Inspect session required"));
    }
    Ok(())
}

pub(crate) fn additional_context(bytes: &[u8]) -> Result<()> {
    if !bytes.is_empty() && !crate::store::json_context(bytes)?.is_empty() {
        return Err(Error::Invalid(
            "session authentication must use stored credentials",
        ));
    }
    Ok(())
}
