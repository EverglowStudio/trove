use super::{
    api::{DelegatedPublicationOwner, OperationReceipt},
    entities::operation,
    facts,
    phase::{Phase, PhaseExt},
};
use crate::{Error, Result, store};
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;
use trove_integration_protocol as wire;
use uuid::Uuid;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectionOwnerPayload {
    provider: String,
    #[serde(default)]
    source_key: Option<String>,
}

pub(crate) fn valid_delegated_provider_id(provider: &str) -> Result<()> {
    store::text(provider, 128)?;
    if matches!(provider, "local" | "other" | "weft.local-import")
        || provider.starts_with("trove:")
        || !provider
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-:".contains(&byte))
    {
        return Err(Error::Invalid("invalid delegated owner provider"));
    }
    Ok(())
}

/// Extract and strictly authorize an explicit delegated owner from a verified
/// selection payload. Any `owner` declaration must match `selection.origin.provider`
/// so arbitrary executing plugins cannot spoof unauthorized provider namespaces.
pub(crate) fn selection_delegated_owner(
    selection: &wire::SelectedMaterial,
    executor_provider: &str,
) -> Result<Option<DelegatedPublicationOwner>> {
    let Ok(serde_json::Value::Object(map)) =
        serde_json::from_slice::<serde_json::Value>(&selection.material.bytes)
    else {
        return Ok(None);
    };
    let Some(raw_owner) = map.get("owner") else {
        return Ok(None);
    };
    let parsed: SelectionOwnerPayload = serde_json::from_value(raw_owner.clone())
        .map_err(|_| Error::Invalid("invalid delegated selection owner"))?;
    valid_delegated_provider_id(&parsed.provider)?;
    if let Some(source_key) = &parsed.source_key {
        store::text(source_key, 1024)?;
    }
    if parsed.provider != selection.origin.provider.provider_id {
        return Err(Error::Conflict);
    }
    if parsed.provider == executor_provider && parsed.source_key.is_none() {
        return Ok(None);
    }
    let media_key = (!selection.selected.key.is_empty()).then(|| selection.selected.key.clone());
    Ok(Some(DelegatedPublicationOwner {
        provider: parsed.provider,
        source_key: parsed.source_key,
        media_key,
    }))
}

pub(crate) fn invalid(error: wire::Error) -> Error {
    Error::IntegrationProtocol(Arc::new(error))
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    wire::encode_bounded(value, wire::MAX_MATERIAL_BYTES).map_err(invalid)
}

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > wire::MAX_MATERIAL_BYTES {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

pub(crate) fn digest(value: &impl Serialize) -> Result<wire::Digest> {
    wire::digest(value).map_err(invalid)
}

pub(crate) fn hex(value: wire::Digest) -> String {
    value.to_hex()
}

pub(crate) fn operation_ref(row: &operation::Model) -> Result<wire::OperationRef> {
    Ok(wire::OperationRef {
        id: Uuid::parse_str(&row.id).map_err(|_| Error::Schema)?,
        key: wire::TypedRef {
            format: wire::Format {
                name: row.identity_format.clone(),
                version: u32::try_from(row.identity_version).map_err(|_| Error::Schema)?,
            },
            key: row.source_key.clone(),
        },
    })
}

pub(crate) fn validate_row(row: &operation::Model) -> Result<()> {
    let phase = facts::validate_structure(row)?;
    let execution: wire::Execution = decode(&row.execution)?;
    let selection: wire::SelectedMaterial = decode(&row.selection)?;
    wire::validate_request(
        &wire::Request::Quote(wire::QuoteRequest {
            execution: execution.clone(),
            operation: operation_ref(row)?,
            operation_revision: row.revision as u64,
            selection: selection.clone(),
            previous_confirmation: None,
        }),
        &decode(&row.descriptor)?,
    )
    .map_err(invalid)?;
    if operation_ref(row)?.key != selection.selected {
        return Err(Error::Schema);
    }
    selection_delegated_owner(&selection, &row.provider).map_err(|_| Error::Schema)?;
    let binding = &execution.binding;
    let descriptor: wire::Descriptor = decode(&row.descriptor)?;
    descriptor.validate().map_err(invalid)?;
    wire::validate_execution(&execution, wire::Capability::ExternalOperation, &descriptor)
        .map_err(invalid)?;
    let scope = wire::binding_digest(binding).map_err(invalid)?;
    execution.source.validate(scope).map_err(invalid)?;
    execution.selection.validate(scope).map_err(invalid)?;
    selection
        .material
        .validate(wire::material_origin_scope(&selection.origin).map_err(invalid)?)
        .map_err(invalid)?;
    if binding.node_id != row.node_id
        || binding.workspace_id != row.workspace_id
        || binding.source.id.to_string() != row.source_id
        || binding.source.revision != row.source_revision as u64
        || binding.account.id.to_string() != row.account_id
        || binding.account.revision != row.account_revision as u64
        || binding.credential_revision != row.credential_revision as u64
        || binding.provider.provider_id != row.provider
        || binding.provider.artifact != row.artifact
        || binding.identity_format != operation_ref(row)?.key.format
        || binding.capability != wire::Capability::ExternalOperation
        || binding.capability_version != wire::VERSION
        || row.capability != "external_operation"
        || binding
            .remote_account
            .as_ref()
            .map(|v| v.reference.key.as_str())
            != Some(row.remote_account_id.as_str())
        || binding.selection_digest != execution.selection.digest
        || row.selection_format != selection.material.format.name
        || row.selection_version != selection.material.format.version as i32
        || hex(digest(&selection)?) != row.selection_digest
    {
        return Err(Error::Schema);
    }
    if let Some(bytes) = &row.quote {
        let quote: wire::QuoteProposal = decode(bytes)?;
        quote.request.validate(scope).map_err(invalid)?;
        quote.confirmation.validate(scope).map_err(invalid)?;
        if quote.binding_digest != scope
            || quote.operation != operation_ref(row)?
            || quote.selection_digest != digest(&selection)?
            || Some(quote.operation_revision) != row.quote_revision.map(|v| v as u64)
            || Some(hex(digest(&quote)?)) != row.quote_digest
            || quote.request_digest != digest(&quote.request)?
            || Some(hex(quote.request_digest)) != row.request_digest
        {
            return Err(Error::Schema);
        }
        if let Some(bytes) = &row.consent {
            let consent: wire::Consent = decode(bytes)?;
            if Some(consent.confirmation_id.to_string()) != row.confirmation_id
                || consent.operation_revision != quote.operation_revision
                || consent.quote_digest != digest(&quote)?
                || consent.request_digest != quote.request_digest
                || consent.confirmation_digest != digest(&quote.confirmation)?
                || consent.previous_confirmation != quote.previous_confirmation
            {
                return Err(Error::Schema);
            }
        }
    }
    if let Some(bytes) = &row.reference {
        let accepted: wire::AcceptedReference = decode(bytes)?;
        if phase != Phase::Accepted
            || accepted.dispatch.operation != operation_ref(row)?
            || accepted.dispatch.binding_digest != scope
            || Some(accepted.dispatch.fence_id.to_string()) != row.last_dispatch
        {
            return Err(Error::Schema);
        }
        if let Some(bytes) = &row.observation {
            let observation: wire::InspectExternalResponse = decode(bytes)?;
            wire::validate_response(
                &wire::Request::InspectExternal(wire::InspectExternalRequest {
                    execution: execution.clone(),
                    accepted: accepted.clone(),
                }),
                &wire::Response::InspectExternal(observation.clone()),
                &descriptor,
            )
            .map_err(invalid)?;
            if observation.accepted != accepted {
                return Err(Error::Schema);
            }
            match observation.outcome {
                wire::InspectExternalOutcome::Ready { version } => {
                    if version.reference != accepted.reference
                        || version.target.id.is_empty()
                        || version.target.version.is_empty()
                        || version.target.directory
                        || version.target.size.is_none()
                    {
                        return Err(Error::Schema);
                    }
                    version.observation.validate(scope).map_err(invalid)?;
                }
                wire::InspectExternalOutcome::Pending { observation }
                | wire::InspectExternalOutcome::Rejected { observation } => {
                    observation.validate(scope).map_err(invalid)?;
                }
                wire::InspectExternalOutcome::Unknown { observation } => {
                    if let Some(value) = observation {
                        value.validate(scope).map_err(invalid)?;
                    }
                }
            }
        }
    }
    if let Some(bytes) = &row.publication {
        validate_publication(&decode(bytes)?, row)?;
    }
    Ok(())
}

pub(crate) fn validate_publication(
    plan: &super::api::OperationPublication,
    row: &operation::Model,
) -> Result<()> {
    plan.request.validate()?;
    let pin = plan.request.expected_root.as_ref().ok_or(Error::Schema)?;
    let accepted: wire::AcceptedReference = decode(row.reference.as_deref().ok_or(Error::Schema)?)?;
    let request = wire::InspectExternalRequest {
        execution: decode(&row.execution)?,
        accepted: accepted.clone(),
    };
    let response = wire::InspectExternalResponse {
        accepted,
        outcome: wire::InspectExternalOutcome::Ready {
            version: plan.ready.clone(),
        },
    };
    wire::validate_response(
        &wire::Request::InspectExternal(request),
        &wire::Response::InspectExternal(response),
        &decode(&row.descriptor)?,
    )
    .map_err(invalid)?;
    let selection: wire::SelectedMaterial = decode(&row.selection)?;
    let expected_owner =
        selection_delegated_owner(&selection, &row.provider).map_err(|_| Error::Schema)?;
    if plan.owner != expected_owner {
        return Err(Error::Schema);
    }
    if plan.request.key.namespace != "trove"
        || plan.request.target_node != row.node_id
        || plan.request.plugin_id != row.provider
        || plan.request.artifact != row.artifact
        || plan.request.space.app_id != "trove"
        || plan.request.space.workspace_id != row.workspace_id
        || plan.request.source != plan.ready.target.id
        || pin.id != plan.ready.target.id
        || pin.directory
        || pin.version != plan.ready.target.version
        || pin.size != plan.ready.target.size
    {
        return Err(Error::Schema);
    }
    if let Some(job) = &plan.job
        && (job.key() != &plan.request.key || job.request_digest() != plan.request.digest()?)
    {
        return Err(Error::Schema);
    }
    if let Some(proof) = &plan.proof {
        let publication = proof.publication.as_ref().ok_or(Error::Schema)?;
        let intent = proof.intent.as_ref().ok_or(Error::Schema)?;
        if proof.key != pin.key()
            || proof.source.id != pin.id
            || proof.source.directory != pin.directory
            || proof.source.version != pin.version
            || proof.source.size != pin.size
            || publication.object.reference.namespace != plan.request.key.namespace
            || publication.object.reference.publication_scope != plan.request.publication_scope
            || publication.object.reference.target_key != proof.key
            || publication.object.source_version != pin.version
            || Some(&publication.object.item_id) != proof.item_id.as_ref()
            || publication.object.file != intent.file
            || proof.parent_item_id != plan.request.parent_item_id
            || plan.request.parent_item_id.is_some() && proof.edge_id.is_none()
        {
            return Err(Error::Schema);
        }
    }
    if let Some(completed) = &plan.completed {
        let proof = plan.proof.as_ref().ok_or(Error::Schema)?;
        let publication = proof.publication.as_ref().ok_or(Error::Schema)?;
        if completed.key != plan.request.key
            || completed.request_digest != plan.request.digest()?
            || completed.root != publication.object.reference
            || completed.root_item_id != publication.object.item_id
            || completed.root_object_revision != publication.object.revision
            || completed.targets != 1
        {
            return Err(Error::Schema);
        }
    }
    Ok(())
}

pub(crate) fn receipt(row: &operation::Model, command_id: Uuid) -> Result<OperationReceipt> {
    validate_row(row)?;
    let execution: wire::Execution = decode(&row.execution)?;
    Ok(OperationReceipt {
        command_id,
        operation: operation_ref(row)?,
        binding: execution.binding,
        selection: decode(&row.selection)?,
        revision: row.revision as u64,
        state: Phase::parse(&row.phase)?,
        quote: row.quote.as_deref().map(decode).transpose()?,
        consent: row.consent.as_deref().map(decode).transpose()?,
        last_dispatch: row
            .last_dispatch
            .as_deref()
            .map(|v| Uuid::parse_str(v).map_err(|_| Error::Schema))
            .transpose()?,
        accepted: row.reference.as_deref().map(decode).transpose()?,
        observation: row.observation.as_deref().map(decode).transpose()?,
        publication: row.publication.as_deref().map(decode).transpose()?,
        cancel_requested: row.cancel_requested,
        locally_drained: row.locally_drained,
        last_dispatch_diagnostic: None,
    })
}
