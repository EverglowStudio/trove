use super::{
    entities::operation,
    phase::{Phase, PhaseExt},
};
use crate::{Error, Result, api::record, store};
use sea_orm::ConnectionTrait;

pub(crate) const MAX_MATERIAL_BYTES: usize = 32 * 1024;
pub(crate) const MAX_PAGE: u64 = 128;
pub(crate) const MAX_OPERATIONS: u64 = 4096;
pub(crate) const MAX_COMMANDS: u64 = 32_768;

pub(crate) fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// Length framing binds the full canonical identity; the digest is only an
/// index. Readers also compare the original identity columns on the guard.
pub(crate) fn guard_key(row: &operation::Model) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"trove.external.source-guard.v1\0");
    for part in [
        &row.node_id,
        &row.remote_account_id,
        &row.provider,
        &row.capability,
        &row.identity_format,
        &row.source_key,
    ] {
        hash.update(&(part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.update(&row.identity_version.to_be_bytes());
    hash.finalize().to_hex().to_string()
}

/// Validate queryable durable facts independently of the provider codec.
/// Callers additionally validate typed material and its versioned binding.
pub(crate) fn validate_structure(row: &operation::Model) -> Result<Phase> {
    for value in [&row.id, &row.source_id, &row.account_id] {
        store::uuid(value)?;
    }
    for value in [
        &row.workspace_id,
        &row.provider,
        &row.artifact,
        &row.capability,
        &row.identity_format,
        &row.selection_format,
    ] {
        store::text(value, 256)?;
    }
    node(&row.node_id)?;
    for value in [&row.source_key, &row.remote_account_id] {
        store::text(value, 4096)?;
    }
    if [
        row.revision,
        row.source_revision,
        row.account_revision,
        row.credential_revision,
    ]
    .iter()
    .any(|v| *v <= 0 || *v == i64::MAX)
        || row.identity_version <= 0
        || row.selection_version <= 0
        || row.descriptor.is_empty()
        || row.descriptor.len() > MAX_MATERIAL_BYTES
        || !valid_digest(&row.credential_digest)
        || !valid_digest(&row.selection_digest)
        || row.guard_key != guard_key(row)
        || row.selection.is_empty()
        || row.selection.len() > MAX_MATERIAL_BYTES
        || row.execution.is_empty()
        || row.execution.len() > MAX_MATERIAL_BYTES
    {
        return Err(Error::Schema);
    }
    let phase = Phase::parse(&row.phase)?;
    if row.locally_drained == (phase == Phase::DispatchFenced)
        || (phase == Phase::Accepted) != row.reference.is_some()
        || phase.has_dispatch() && row.last_dispatch.is_none()
        || phase == Phase::Withdrawn && !row.cancel_requested
        || phase == Phase::Selected && row.quote.is_some()
        || row.observation.is_some() && row.reference.is_none()
    {
        return Err(Error::Schema);
    }
    for bytes in [
        &row.quote,
        &row.consent,
        &row.reference,
        &row.observation,
        &row.publication,
    ]
    .into_iter()
    .flatten()
    {
        if bytes.is_empty() || bytes.len() > MAX_MATERIAL_BYTES {
            return Err(Error::Schema);
        }
    }
    let quoted = row.quote.is_some();
    if quoted != row.quote_revision.is_some()
        || quoted != row.quote_digest.is_some()
        || quoted != row.request_digest.is_some()
        || !quoted && row.parent_dispatch.is_some()
        || row.consent.is_some() != row.confirmation_id.is_some()
        || row.consent.is_some() != row.consent_source.is_some()
        || row.consent.is_some() != row.confirmed_at_ms.is_some()
        || row
            .consent_source
            .as_deref()
            .is_some_and(|s| s != "trusted_local_management_command")
        || row.confirmed_at_ms.is_some_and(|v| v < 0)
        || row.consent.is_some() && !quoted
        || matches!(
            phase,
            Phase::Quoted | Phase::NeedConfirm | Phase::DispatchFenced
        ) && !quoted
        || row
            .quote_revision
            .is_some_and(|v| v <= 0 || v > row.revision)
        || row
            .quote_digest
            .as_deref()
            .is_some_and(|v| !valid_digest(v))
        || row
            .request_digest
            .as_deref()
            .is_some_and(|v| !valid_digest(v))
    {
        return Err(Error::Schema);
    }
    for id in [
        &row.last_dispatch,
        &row.parent_dispatch,
        &row.confirmation_id,
    ]
    .into_iter()
    .flatten()
    {
        store::uuid(id)?;
    }
    Ok(phase)
}

/// Historical receipts remain checkable after a legitimate configuration edit.
/// Execution uses exact revisions and enabled records instead.
pub(crate) async fn validate_references(
    db: &impl ConnectionTrait,
    row: &operation::Model,
    executing: bool,
) -> Result<()> {
    let credential = weft_storage::account_private::private_read_in(
        db,
        &crate::account_private::key(&row.account_id),
    )
    .await?;
    if credential.revision < row.credential_revision as u64
        || credential.revision == row.credential_revision as u64
            && credential
                .ready_payload()
                .is_none_or(|bytes| blake3::hash(bytes).to_hex().as_str() != row.credential_digest)
    {
        return Err(Error::Schema);
    }
    if executing {
        crate::account_private::require_ready(credential.phase)?;
    }
    let source = store::read(db, "source", &row.source_id).await?;
    let account = store::read(db, "account", &row.account_id).await?;
    if source.revision < row.source_revision as u64
        || account.revision < row.account_revision as u64
        || executing
            && (source.revision != row.source_revision as u64
                || account.revision != row.account_revision as u64)
    {
        return Err(Error::Conflict);
    }
    let (Some(record::Value::Source(source)), Some(record::Value::Account(account))) =
        (source.value, account.value)
    else {
        return Err(Error::Schema);
    };
    let execution: trove_integration_protocol::Execution = super::codec::decode(&row.execution)?;
    if source.remote_id.as_bytes() != execution.source.bytes
        || source.workspace_id != row.workspace_id
        || source.provider != row.provider
        || source.execution_node_id != row.node_id
        || account.provider != row.provider
        || account.remote_id != row.remote_account_id
    {
        return Err(Error::Conflict);
    }
    if credential.state.binding != crate::account_private::identity(&account) {
        return Err(weft_storage::account_private::PrivateError::BindingMismatch.into());
    }
    if executing && (!source.enabled || !account.enabled) {
        return Err(Error::Disabled);
    }
    let binding = &execution.binding;
    if let Some(reference) = &binding.subscription {
        let record = store::read(db, "subscription", &reference.id.to_string()).await?;
        if record.revision < reference.revision
            || executing && record.revision != reference.revision
        {
            return Err(Error::Conflict);
        }
        let Some(record::Value::Subscription(value)) = record.value else {
            return Err(Error::Schema);
        };
        if value.workspace_id != row.workspace_id || executing && !value.enabled {
            return Err(Error::Conflict);
        }
    }
    if let Some(reference) = &binding.association {
        let subscription = binding.subscription.as_ref().ok_or(Error::Conflict)?;
        let record = store::read(db, "association", &reference.id.to_string()).await?;
        if record.revision < reference.revision
            || executing && record.revision != reference.revision
        {
            return Err(Error::Conflict);
        }
        let Some(record::Value::Association(value)) = record.value else {
            return Err(Error::Schema);
        };
        if value.source_id != row.source_id
            || value.subscription_id != subscription.id.to_string()
            || executing && !value.enabled
        {
            return Err(Error::Conflict);
        }
    }
    // Provenance stays checkable after the producing configuration advances;
    // it does not confer consent or require repeating the producing network call.
    let selection: trove_integration_protocol::SelectedMaterial =
        super::codec::decode(&row.selection)?;
    let source = store::read(db, "source", &selection.origin.source.id.to_string()).await?;
    let account = store::read(db, "account", &selection.origin.account.id.to_string()).await?;
    if source.revision < selection.origin.source.revision
        || account.revision < selection.origin.account.revision
    {
        return Err(Error::Conflict);
    }
    match (source.value, account.value) {
        (Some(record::Value::Source(source)), Some(record::Value::Account(account)))
            if source.provider == selection.origin.provider.provider_id
                && account.provider == selection.origin.provider.provider_id
                && source.workspace_id == row.workspace_id => {}
        _ => return Err(Error::Conflict),
    }
    Ok(())
}

pub(crate) fn now_ms() -> Result<i64> {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Error::Schema)?
        .as_millis();
    i64::try_from(millis).map_err(|_| Error::Capacity)
}

pub(crate) fn node(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    {
        return Err(Error::Schema);
    }
    Ok(())
}
