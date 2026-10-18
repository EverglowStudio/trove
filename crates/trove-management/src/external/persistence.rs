pub(super) mod diagnostic;
mod dispatch;
mod publication;
mod quotation;
mod selection;
pub(crate) use dispatch::outcome_phase;

use super::{
    api::*,
    codec::*,
    entities::{self, command, operation, source_guard},
    facts,
    phase::{Phase, PhaseExt},
};
use crate::{Error, ManagementStore, Result, store};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Set,
};
use trove_integration_protocol as wire;
use uuid::Uuid;

pub(crate) async fn load(db: &impl ConnectionTrait, id: Uuid) -> Result<operation::Model> {
    let value = operation::Entity::find_by_id(id.to_string())
        .one(db)
        .await?
        .ok_or(Error::NotFound)?;
    validate_row(&value)?;
    Ok(value)
}

async fn own(
    store: &ManagementStore,
    db: &impl ConnectionTrait,
    id: Uuid,
) -> Result<operation::Model> {
    let row = load(db, id).await?;
    if row.node_id != store.node_id {
        return Err(Error::Conflict);
    }
    Ok(row)
}

pub(crate) async fn executing(
    store: &ManagementStore,
    tx: &DatabaseTransaction,
    row: &operation::Model,
) -> Result<()> {
    if row.node_id != store.node_id {
        return Err(Error::Conflict);
    }
    facts::validate_references(tx, row, true).await?;
    let credentials = store
        .credential_snapshot_in(tx, &row.account_id, &row.provider)
        .await?;
    if credentials.account_revision != row.account_revision as u64
        || credentials.credential_revision != row.credential_revision as u64
        || hex(wire::digest_bytes(&credentials.payload)) != row.credential_digest
    {
        return Err(Error::Conflict);
    }
    guard_owner(tx, row).await
}

pub(crate) async fn guard_owner(db: &impl ConnectionTrait, row: &operation::Model) -> Result<()> {
    if let Some(other) = source_guard::Entity::find_by_id(row.guard_key.clone())
        .one(db)
        .await?
        && other.operation_id != row.id
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

/// A withdrawn operation may retire its guard only while retaining the exact
/// last request whose durable outcome explicitly required more confirmation.
/// A later quote, an uncertain send, or an accepted reference is not this case.
pub(crate) fn withdrawn_after_need_confirm(
    row: &operation::Model,
    dispatched: &entities::dispatch::Model,
) -> Result<bool> {
    if row.phase != Phase::Withdrawn.as_str()
        || !row.cancel_requested
        || !row.locally_drained
        || row.reference.is_some()
        || row.last_dispatch.as_deref() != Some(dispatched.id.as_str())
        || dispatched.phase != Phase::NeedConfirm.as_str()
        || dispatched.operation_id != row.id
        || dispatched.node_id != row.node_id
        || dispatched.uncertainty.is_some()
        || row.quote.as_ref() != Some(&dispatched.quote)
        || row.confirmation_id.as_ref() != Some(&dispatched.confirmation_id)
    {
        return Ok(false);
    }
    let response: wire::DispatchResponse =
        decode(dispatched.outcome.as_deref().ok_or(Error::Schema)?)?;
    Ok(
        matches!(response.outcome, wire::DispatchOutcome::NeedConfirm { .. })
            && response.dispatch.fence_id.to_string() == dispatched.id
            && response.dispatch.operation == operation_ref(row)?,
    )
}

async fn claim(
    tx: &DatabaseTransaction,
    node: &str,
    id: Uuid,
    operation_id: Uuid,
    kind: &str,
    input_digest: wire::Digest,
) -> Result<bool> {
    if id.is_nil() || operation_id.is_nil() {
        return Err(Error::Invalid("external command identity"));
    }
    if let Some(row) = command::Entity::find_by_id(id.to_string()).one(tx).await? {
        if row.node_id != node
            || row.operation_id != operation_id.to_string()
            || row.kind != kind
            || row.digest != hex(input_digest)
        {
            return Err(Error::Conflict);
        }
        return Ok(false);
    }
    use sea_orm::PaginatorTrait;
    if command::Entity::find().count(tx).await? >= facts::MAX_COMMANDS {
        return Err(Error::Capacity);
    }
    command::Entity::insert(command::ActiveModel {
        id: Set(id.to_string()),
        node_id: Set(node.into()),
        operation_id: Set(operation_id.to_string()),
        kind: Set(kind.into()),
        digest: Set(hex(input_digest)),
        publication: Set(None),
        result: Set(None),
    })
    .exec_without_returning(tx)
    .await?;
    Ok(true)
}

pub(crate) async fn finish_command(
    tx: &DatabaseTransaction,
    id: Uuid,
    row: &operation::Model,
) -> Result<OperationReceipt> {
    let record = command::Entity::find_by_id(id.to_string())
        .one(tx)
        .await?
        .ok_or(Error::Schema)?;
    if record.node_id != row.node_id || record.operation_id != row.id {
        return Err(Error::Conflict);
    }
    if let Some(bytes) = &record.result {
        return receipt_decode(bytes);
    }
    let result = receipt(row, id)?;
    let bytes = wire::encode_bounded(&result, 64 * 1024).map_err(invalid)?;
    let mut model = record.into_active_model();
    model.result = Set(Some(bytes));
    command::Entity::update(model).exec(tx).await?;
    Ok(result)
}

fn receipt_decode(bytes: &[u8]) -> Result<OperationReceipt> {
    if bytes.len() > 64 * 1024 {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

fn bump(row: &mut operation::Model) -> Result<()> {
    row.revision = row.revision.checked_add(1).ok_or(Error::Capacity)?;
    if row.revision == i64::MAX {
        return Err(Error::Capacity);
    }
    Ok(())
}

async fn save(tx: &DatabaseTransaction, row: operation::Model) -> Result<operation::Model> {
    validate_row(&row)?;
    let mut updated = row.clone().into_active_model();
    updated.revision = Set(row.revision);
    updated.phase = Set(row.phase);
    updated.quote_revision = Set(row.quote_revision);
    updated.quote_digest = Set(row.quote_digest);
    updated.request_digest = Set(row.request_digest);
    updated.quote = Set(row.quote);
    updated.confirmation_id = Set(row.confirmation_id);
    updated.consent = Set(row.consent);
    updated.consent_source = Set(row.consent_source);
    updated.confirmed_at_ms = Set(row.confirmed_at_ms);
    updated.parent_dispatch = Set(row.parent_dispatch);
    updated.last_dispatch = Set(row.last_dispatch);
    updated.reference = Set(row.reference);
    updated.observation = Set(row.observation);
    updated.publication = Set(row.publication);
    updated.cancel_requested = Set(row.cancel_requested);
    updated.locally_drained = Set(row.locally_drained);
    Ok(operation::Entity::update(updated).exec(tx).await?)
}

impl ManagementStore {
    pub(crate) async fn external_credentials(&self, id: Uuid) -> Result<Vec<u8>> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = own(self, &tx, id).await?;
            executing(self, &tx, &row).await?;
            Ok(self
                .credential_snapshot_in(&tx, &row.account_id, &row.provider)
                .await?
                .payload)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_plan(&self, id: Uuid) -> Result<operation::Model> {
        own(self, &self.connection, id).await
    }

    pub async fn get_operation(&self, id: Uuid) -> Result<OperationReceipt> {
        let row = self.external_plan(id).await?;
        let mut result = receipt(&row, id)?;
        result.last_dispatch_diagnostic = diagnostic::load(&self.connection, &row).await?;
        Ok(result)
    }

    pub async fn list_operations(&self, page: OperationPage) -> Result<Operations> {
        if page.source_id.is_nil() || page.limit == 0 || page.limit > facts::MAX_PAGE as u32 {
            return Err(Error::Invalid("external operation page"));
        }
        let mut query = operation::Entity::find()
            .filter(operation::Column::NodeId.eq(&self.node_id))
            .filter(operation::Column::SourceId.eq(page.source_id.to_string()));
        if let Some(after) = page.after {
            query = query.filter(operation::Column::Id.gt(after.to_string()));
        }
        let rows = query
            .order_by_asc(operation::Column::Id)
            .limit(u64::from(page.limit))
            .all(&self.connection)
            .await?;
        let next = (rows.len() == page.limit as usize)
            .then(|| rows.last())
            .flatten()
            .map(|v| Uuid::parse_str(&v.id).map_err(|_| Error::Schema))
            .transpose()?;
        let operations = rows
            .into_iter()
            .map(|row| {
                let id = Uuid::parse_str(&row.id).map_err(|_| Error::Schema)?;
                receipt(&row, id)
            })
            .collect::<Result<Vec<_>>>()?;
        let result = Operations { operations, next };
        wire::encode_bounded(&result, wire::MAX_PAYLOAD_BYTES).map_err(invalid)?;
        Ok(result)
    }

    pub(crate) async fn external_claim(
        &self,
        id: Uuid,
        operation_id: Uuid,
        kind: &str,
        input_digest: wire::Digest,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            own(self, &tx, operation_id).await?;
            claim(&tx, &self.node_id, id, operation_id, kind, input_digest).await
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_command(&self, id: Uuid) -> Result<OperationReceipt> {
        let row = command::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        if row.node_id != self.node_id {
            return Err(Error::Conflict);
        }
        match row.result {
            Some(bytes) => receipt_decode(&bytes),
            None => {
                let operation_id = Uuid::parse_str(&row.operation_id).map_err(|_| Error::Schema)?;
                let operation = self.external_plan(operation_id).await?;
                receipt(&operation, id)
            }
        }
    }

    pub(crate) async fn external_complete(
        &self,
        id: Uuid,
        operation_id: Uuid,
    ) -> Result<OperationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = own(self, &tx, operation_id).await?;
            finish_command(&tx, id, &row).await
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_cancel(&self, input: &CancelOperation) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, input.operation_id).await?;
            if row.revision as u64 != input.expected_revision && !row.cancel_requested {
                return Err(Error::Conflict);
            }
            let phase = Phase::parse(&row.phase)?;
            row.cancel_requested = true;
            if phase == Phase::NeedConfirm && row.locally_drained && row.reference.is_none() {
                let dispatched = entities::dispatch::Entity::find_by_id(
                    row.last_dispatch.clone().ok_or(Error::Schema)?,
                )
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
                row.phase = Phase::Withdrawn.as_str().into();
                if !withdrawn_after_need_confirm(&row, &dispatched)? {
                    return Err(Error::Schema);
                }
                // Retire only this operation's guard, atomically with its
                // terminal state. Historical dispatch/command rows stay intact.
                let removed = source_guard::Entity::delete_many()
                    .filter(source_guard::Column::Key.eq(&row.guard_key))
                    .filter(source_guard::Column::OperationId.eq(&row.id))
                    .exec(&tx)
                    .await?;
                if removed.rows_affected != 1 {
                    return Err(Error::Schema);
                }
            } else if matches!(phase, Phase::Selected | Phase::Quoted) {
                row.phase = Phase::Withdrawn.as_str().into();
            }
            bump(&mut row)?;
            save(&tx, row).await?;
            // Completion is persisted by the owned actor after all peers drain.
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }
}
