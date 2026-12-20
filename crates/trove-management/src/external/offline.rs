use super::{
    codec::*,
    entities::{account_gate, command, dispatch, operation, source_guard},
    facts::{MAX_MATERIAL_BYTES, MAX_PAGE, valid_digest, validate_references, validate_structure},
    persistence::{outcome_phase, withdrawn_after_need_confirm},
    phase::{Phase, PhaseExt},
    schema,
};
use crate::{Error, Result, api::record, store};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set,
};
use trove_integration_protocol as wire;

/// Read-only inspection. A durable unknown is not an active external request.
pub(crate) async fn check_offline(db: &impl ConnectionTrait) -> Result<()> {
    let node = weft_storage::Store::identity_in(db).await?;
    check(db, &node, false).await
}

/// Admission for an explicitly locked maintenance owner. This does not prove
/// process ownership or acquire locks, and never mutates the database.
pub(crate) async fn check_recoverable(db: &impl ConnectionTrait, node_id: &str) -> Result<()> {
    super::facts::node(node_id)?;
    if weft_storage::Store::identity_in(db).await? != node_id {
        return Err(Error::Conflict);
    }
    check(db, node_id, true).await
}

async fn check(db: &impl ConnectionTrait, node_id: &str, allow_fence: bool) -> Result<()> {
    schema::validate_layout(db).await?;
    if operation::Entity::find().count(db).await? > super::facts::MAX_OPERATIONS
        || command::Entity::find().count(db).await? > super::facts::MAX_COMMANDS
        || dispatch::Entity::find().count(db).await? > super::facts::MAX_COMMANDS
        || source_guard::Entity::find().count(db).await? > super::facts::MAX_OPERATIONS
        || account_gate::Entity::find().count(db).await? > super::facts::MAX_OPERATIONS
    {
        return Err(Error::Capacity);
    }
    let mut after = String::new();
    loop {
        let rows = operation::Entity::find()
            .filter(operation::Column::Id.gt(&after))
            .order_by_asc(operation::Column::Id)
            .limit(MAX_PAGE)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            validate_row(&row)?;
            let phase = validate_structure(&row)?;
            if node_id != row.node_id {
                return Err(Error::Conflict);
            }
            validate_references(db, &row, false).await?;
            if phase == Phase::DispatchFenced && (!allow_fence || node_id != row.node_id) {
                return Err(Error::Conflict);
            }
            if let Some(id) = &row.last_dispatch {
                let dispatched = dispatch::Entity::find_by_id(id.clone())
                    .one(db)
                    .await?
                    .ok_or(Error::Schema)?;
                if dispatched.operation_id != row.id
                    || dispatched.node_id != row.node_id
                    || phase.has_dispatch() && dispatched.phase != row.phase
                {
                    return Err(Error::Schema);
                }
            }
            if let Some(parent) = &row.parent_dispatch {
                let original = dispatch::Entity::find_by_id(parent.clone())
                    .one(db)
                    .await?
                    .ok_or(Error::Schema)?;
                if original.operation_id != row.id || original.phase != "need_confirm" {
                    return Err(Error::Schema);
                }
            }
            if let Some(bytes) = &row.quote {
                let previous = if let Some(parent) = &row.parent_dispatch {
                    let parent = dispatch::Entity::find_by_id(parent.clone())
                        .one(db)
                        .await?
                        .ok_or(Error::Schema)?;
                    let value: wire::DispatchResponse =
                        decode(parent.outcome.as_deref().ok_or(Error::Schema)?)?;
                    let wire::DispatchOutcome::NeedConfirm { receipt } = value.outcome else {
                        return Err(Error::Schema);
                    };
                    Some(wire::NeedConfirmReceipt {
                        dispatch: value.dispatch,
                        receipt,
                    })
                } else {
                    None
                };
                let quote: wire::QuoteProposal = decode(bytes)?;
                let request = wire::QuoteRequest {
                    execution: decode(&row.execution)?,
                    operation: operation_ref(&row)?,
                    operation_revision: quote.operation_revision,
                    selection: decode(&row.selection)?,
                    previous_confirmation: previous,
                };
                wire::validate_response(
                    &wire::Request::Quote(request),
                    &wire::Response::Quote(wire::QuoteResponse { proposal: quote }),
                    &decode(&row.descriptor)?,
                )
                .map_err(invalid)?;
            }
            if let Some(bytes) = &row.publication {
                check_publication(db, &decode(bytes)?, &row).await?;
            }
            after = row.id;
        }
    }
    let mut after = String::new();
    loop {
        let rows = dispatch::Entity::find()
            .filter(dispatch::Column::Id.gt(&after))
            .order_by_asc(dispatch::Column::Id)
            .limit(MAX_PAGE)
            .all(db)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            store::uuid(&row.id)?;
            let operation = operation::Entity::find_by_id(row.operation_id.clone())
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
            let phase = Phase::parse(&row.phase)?;
            if !phase.has_dispatch()
                || row.node_id != operation.node_id
                || row.operation_revision <= 0
                || row.operation_revision >= operation.revision
                || !valid_digest(&row.quote_digest)
                || !valid_digest(&row.request_digest)
                || row.quote.is_empty()
                || row.quote.len() > MAX_MATERIAL_BYTES
                || row.consent_source != "trusted_local_management_command"
                || row.confirmed_at_ms < 0
                || row
                    .outcome
                    .as_ref()
                    .is_some_and(|v| v.is_empty() || v.len() > MAX_MATERIAL_BYTES)
            {
                return Err(Error::Schema);
            }
            let pending = phase == Phase::DispatchFenced;
            if pending {
                if !allow_fence || node_id != row.node_id {
                    return Err(Error::Conflict);
                }
                if row.outcome.is_some() || row.uncertainty.is_some() {
                    return Err(Error::Schema);
                }
            } else if row.outcome.is_none()
                && !(phase == Phase::Unknown
                    && matches!(
                        row.uncertainty.as_deref(),
                        Some("recovered_fence" | "lost_completion" | "invalid_completion")
                    ))
            {
                return Err(Error::Schema);
            }
            if row.uncertainty.is_some() && (phase != Phase::Unknown || row.outcome.is_some()) {
                return Err(Error::Schema);
            }
            if operation.last_dispatch.as_deref() != Some(&row.id)
                && !phase.allows_successor_dispatch()
            {
                return Err(Error::Schema);
            }
            let claimed = command::Entity::find_by_id(row.id.clone())
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
            if claimed.operation_id != row.operation_id
                || claimed.node_id != row.node_id
                || claimed.kind != "dispatch"
            {
                return Err(Error::Schema);
            }
            if let Some(parent) = &row.parent_id {
                let previous = dispatch::Entity::find_by_id(parent.clone())
                    .one(db)
                    .await?
                    .ok_or(Error::Schema)?;
                if previous.operation_id != row.operation_id
                    || previous.node_id != row.node_id
                    || previous.phase != "need_confirm"
                    || previous.id == row.id
                    || previous.operation_revision >= row.operation_revision
                {
                    return Err(Error::Schema);
                }
            }
            validate_dispatch(db, &row, &operation).await?;
            check_dispatch_guard(db, &operation).await?;
            after = row.id;
        }
    }
    check_commands(db).await?;
    check_guards(db).await?;
    check_gates(db, node_id).await
}

async fn check_dispatch_guard(
    db: &impl ConnectionTrait,
    operation: &operation::Model,
) -> Result<()> {
    let retired = if operation.phase == Phase::Withdrawn.as_str() {
        let last =
            dispatch::Entity::find_by_id(operation.last_dispatch.clone().ok_or(Error::Schema)?)
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
        withdrawn_after_need_confirm(operation, &last)?
    } else {
        false
    };
    let guard = source_guard::Entity::find_by_id(operation.guard_key.clone())
        .one(db)
        .await?;
    let owns_guard = guard.is_some_and(|value| value.operation_id == operation.id);
    // Retired history remains fully validated above, but its source may now
    // have no guard or a guard owned by a separately confirmed new operation.
    // Every other historical dispatch still requires its original live guard.
    if retired == owns_guard {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn check_commands(db: &impl ConnectionTrait) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = command::Entity::find()
            .filter(command::Column::Id.gt(&after))
            .order_by_asc(command::Column::Id)
            .limit(MAX_PAGE)
            .all(db)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            store::uuid(&row.id)?;
            let operation = operation::Entity::find_by_id(row.operation_id.clone())
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
            if row.node_id != operation.node_id
                || !valid_digest(&row.digest)
                || !matches!(
                    row.kind.as_str(),
                    "select" | "quote" | "confirm" | "dispatch" | "inspect" | "cancel" | "publish"
                )
                || row
                    .result
                    .as_ref()
                    .is_some_and(|v| v.is_empty() || v.len() > 64 * 1024)
            {
                return Err(Error::Schema);
            }
            if let Some(bytes) = &row.result {
                let result: super::api::OperationReceipt =
                    serde_json::from_slice(bytes).map_err(|_| Error::Schema)?;
                if result.command_id.to_string() != row.id
                    || result.operation != operation_ref(&operation)?
                    || result.binding != decode::<wire::Execution>(&operation.execution)?.binding
                    || result.revision > operation.revision as u64
                    || result.revision == 0
                {
                    return Err(Error::Schema);
                }
            }
            if row.publication.is_some() && row.kind != "publish" {
                return Err(Error::Schema);
            }
            if let Some(bytes) = &row.publication {
                let plan: super::api::OperationPublication = decode(bytes)?;
                check_publication(db, &plan, &operation).await?;
                if plan.request.key.command_id != row.id {
                    return Err(Error::Schema);
                }
            }
            after = row.id;
        }
    }
}

async fn check_guards(db: &impl ConnectionTrait) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = source_guard::Entity::find()
            .filter(source_guard::Column::Key.gt(&after))
            .order_by_asc(source_guard::Column::Key)
            .limit(MAX_PAGE)
            .all(db)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            let operation = operation::Entity::find_by_id(row.operation_id.clone())
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
            if row.key != operation.guard_key
                || row.node_id != operation.node_id
                || row.workspace_id != operation.workspace_id
                || row.source_id != operation.source_id
                || row.account_id != operation.account_id
                || row.provider != operation.provider
                || row.capability != operation.capability
                || row.identity_format != operation.identity_format
                || row.identity_version != operation.identity_version
                || row.source_key != operation.source_key
                || operation.last_dispatch.is_none()
            {
                return Err(Error::Schema);
            }
            after = row.key;
        }
    }
}

async fn check_gates(db: &impl ConnectionTrait, node_id: &str) -> Result<()> {
    // The composite cursor is stable on both SQLite and PostgreSQL.
    let mut node = String::new();
    let mut account = String::new();
    loop {
        let rows = account_gate::Entity::find()
            .filter(
                sea_orm::Condition::any()
                    .add(account_gate::Column::NodeId.gt(&node))
                    .add(
                        sea_orm::Condition::all()
                            .add(account_gate::Column::NodeId.eq(&node))
                            .add(account_gate::Column::AccountId.gt(&account)),
                    ),
            )
            .order_by_asc(account_gate::Column::NodeId)
            .order_by_asc(account_gate::Column::AccountId)
            .limit(MAX_PAGE)
            .all(db)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            super::facts::node(&row.node_id)?;
            let record = store::read(db, "account", &row.account_id).await?;
            if row.node_id != node_id
                || !matches!(record.value, Some(record::Value::Account(_)))
                || row.next_request_ms < 0
                || row.retry_at_ms < 0
                || row.credential_revision <= 0
            {
                return Err(Error::Schema);
            }
            let credential = weft_account_private::private_metadata_in(
                db,
                &crate::account_private::key(&row.account_id),
            )
            .await?;
            if credential.revision < row.credential_revision as u64 {
                return Err(Error::Schema);
            }
            node = row.node_id;
            account = row.account_id;
        }
    }
}

/// The caller holds writer/source/host locks and the existing metadata lock.
/// This borrows its transaction: no connection creation, commit, or network.
pub(crate) async fn recover_in_transaction(tx: &DatabaseTransaction, node_id: &str) -> Result<u64> {
    check_recoverable(tx, node_id).await?;
    let mut count = 0_u64;
    loop {
        let rows = dispatch::Entity::find()
            .filter(dispatch::Column::NodeId.eq(node_id))
            .filter(dispatch::Column::Phase.eq("dispatch_fenced"))
            .order_by_asc(dispatch::Column::Id)
            .limit(MAX_PAGE)
            .all(tx)
            .await?;
        if rows.is_empty() {
            return Ok(count);
        }
        for row in rows {
            let operation = operation::Entity::find_by_id(row.operation_id.clone())
                .one(tx)
                .await?
                .ok_or(Error::Schema)?;
            if operation.node_id != node_id
                || operation.last_dispatch.as_deref() != Some(&row.id)
                || operation.phase != "dispatch_fenced"
                || operation.locally_drained
            {
                return Err(Error::Conflict);
            }
            let revision = operation.revision.checked_add(1).ok_or(Error::Capacity)?;
            if revision == i64::MAX {
                return Err(Error::Capacity);
            }
            let mut updated = operation.into_active_model();
            updated.phase = Set("unknown".into());
            updated.revision = Set(revision);
            updated.locally_drained = Set(true);
            operation::Entity::update(updated).exec(tx).await?;
            let mut updated = row.into_active_model();
            updated.phase = Set("unknown".into());
            updated.uncertainty = Set(Some("recovered_fence".into()));
            dispatch::Entity::update(updated).exec(tx).await?;
            // A pending command is a read of these facts, never replay authority.
            count = count.checked_add(1).ok_or(Error::Capacity)?;
        }
    }
}

async fn validate_dispatch(
    db: &impl ConnectionTrait,
    row: &dispatch::Model,
    operation: &operation::Model,
) -> Result<()> {
    let request: wire::DispatchRequest = decode(&row.request)?;
    let descriptor: wire::Descriptor = decode(&operation.descriptor)?;
    wire::validate_request(&wire::Request::Dispatch(request.clone()), &descriptor)
        .map_err(invalid)?;
    let d = &request.dispatch;
    if d.operation != operation_ref(operation)?
        || d.fence_id.to_string() != row.id
        || d.expected_revision != row.operation_revision as u64
        || request.execution != decode::<wire::Execution>(&operation.execution)?
        || request.quote != decode::<wire::QuoteProposal>(&row.quote)?
        || request.consent.confirmation_id.to_string() != row.confirmation_id
        || hex(d.quote_digest) != row.quote_digest
        || hex(d.request_digest) != row.request_digest
    {
        return Err(Error::Schema);
    }
    let confirmation = command::Entity::find_by_id(row.confirmation_id.clone())
        .one(db)
        .await?
        .ok_or(Error::Schema)?;
    let saved: super::api::OperationReceipt =
        serde_json::from_slice(confirmation.result.as_deref().ok_or(Error::Schema)?)
            .map_err(|_| Error::Schema)?;
    if confirmation.kind != "confirm"
        || confirmation.operation_id != row.operation_id
        || confirmation.node_id != row.node_id
        || saved.consent.as_ref() != Some(&request.consent)
        || saved.quote.as_ref() != Some(&request.quote)
        || saved.revision != d.expected_revision
    {
        return Err(Error::Schema);
    }
    if let Some(bytes) = &row.outcome {
        let response: wire::DispatchResponse = decode(bytes)?;
        wire::validate_response(
            &wire::Request::Dispatch(request),
            &wire::Response::Dispatch(response.clone()),
            &descriptor,
        )
        .map_err(invalid)?;
        if outcome_phase(&response.outcome).as_str() != row.phase {
            return Err(Error::Schema);
        }
        if let wire::DispatchOutcome::Accepted { reference, receipt } = &response.outcome {
            let accepted: wire::AcceptedReference =
                decode(operation.reference.as_deref().ok_or(Error::Schema)?)?;
            if accepted
                != (wire::AcceptedReference {
                    dispatch: response.dispatch,
                    reference: reference.clone(),
                    receipt_digest: digest(receipt)?,
                })
            {
                return Err(Error::Schema);
            }
        }
    }
    if let Some(parent) = &row.parent_id {
        let parent = dispatch::Entity::find_by_id(parent.clone())
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
        let value: wire::DispatchResponse =
            decode(parent.outcome.as_deref().ok_or(Error::Schema)?)?;
        let wire::DispatchOutcome::NeedConfirm { receipt } = value.outcome else {
            return Err(Error::Schema);
        };
        let previous = wire::NeedConfirmReceipt {
            dispatch: value.dispatch,
            receipt,
        };
        if Some(digest(&previous)?)
            != decode::<wire::DispatchRequest>(&row.request)?
                .quote
                .previous_confirmation
        {
            return Err(Error::Schema);
        }
    } else if decode::<wire::DispatchRequest>(&row.request)?
        .quote
        .previous_confirmation
        .is_some()
    {
        return Err(Error::Schema);
    }
    Ok(())
}

/// Read the original weft-ingest command through its public borrowed readers. A plan
/// may precede Submit; a saved job/proof may never outlive the referenced job.
async fn check_publication(
    db: &impl ConnectionTrait,
    plan: &super::api::OperationPublication,
    row: &operation::Model,
) -> Result<()> {
    use weft_ingest::jobs::{JobError, JobRecord, JobStore};
    validate_publication(plan, row)?;
    let record = match JobStore::query_connection(db, &plan.request.key).await {
        Ok(record) => record,
        Err(JobError::NotFound)
            if plan.job.is_none() && plan.proof.is_none() && plan.completed.is_none() =>
        {
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    if record.key() != &plan.request.key || record.request_digest() != plan.request.digest()? {
        return Err(Error::Schema);
    }
    match &record {
        JobRecord::Full(current) => {
            if current.request != plan.request || plan.completed.is_some() {
                return Err(Error::Schema);
            }
            if let Some(saved) = &plan.job {
                let JobRecord::Full(saved) = saved else {
                    return Err(Error::Schema);
                };
                if saved.revision > current.revision
                    || saved.state.is_terminal() && saved != current
                {
                    return Err(Error::Schema);
                }
            }
            if let Some(proof) = &plan.proof {
                let original =
                    JobStore::target_connection(db, &plan.request.key, &proof.key).await?;
                if original != *proof {
                    return Err(Error::Schema);
                }
            }
        }
        JobRecord::Compacting(completed) | JobRecord::Compacted(completed) => {
            // Target rows may have been legally compacted. The retained original
            // target receipt, never the latest publication object, proves them.
            if plan.proof.is_none() || plan.completed.as_ref().is_some_and(|v| v != completed) {
                return Err(Error::Schema);
            }
            if let Some(JobRecord::Compacting(saved) | JobRecord::Compacted(saved)) = &plan.job
                && saved != completed
            {
                return Err(Error::Schema);
            }
            let mut retained = plan.clone();
            retained.completed = Some(completed.clone());
            validate_publication(&retained, row)?;
        }
        JobRecord::CompactingUnsuccessful(settled) | JobRecord::CompactedUnsuccessful(settled) => {
            if plan.proof.is_some() || plan.completed.is_some() {
                return Err(Error::Schema);
            }
            if let Some(saved) = &plan.job {
                match saved {
                    JobRecord::Full(saved) => {
                        if saved.revision > settled.revision
                            || (saved.state.is_terminal() && saved.state != settled.state)
                        {
                            return Err(Error::Schema);
                        }
                    }
                    JobRecord::CompactingUnsuccessful(saved)
                    | JobRecord::CompactedUnsuccessful(saved) => {
                        if saved != settled {
                            return Err(Error::Schema);
                        }
                    }
                    JobRecord::Compacting(_) | JobRecord::Compacted(_) => {
                        return Err(Error::Schema);
                    }
                }
            }
        }
    }
    Ok(())
}
