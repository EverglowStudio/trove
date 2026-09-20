pub(crate) mod entities;
mod jobs;
mod schema;
mod validate;
pub(crate) use jobs::{Binding, CallBinding, job_key};

use crate::{Error, Result, api::*};
use entities::{credential, metadata, receipt, record as rows};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, ExprTrait, OnConflict},
};
pub(crate) use validate::{decode, encode, json_context, text, uuid};

pub const MAX_PAGE: u32 = 128;
pub const MAX_RECORD_BYTES: usize = 8 * 1024;
pub const MAX_CONTEXT_BYTES: usize = 64 * 1024;

/// Borrows the platform pool. It does not close the database or start workers.
#[derive(Clone)]
pub struct ManagementStore {
    pub(crate) connection: DatabaseConnection,
    pub(crate) node_id: String,
}
impl ManagementStore {
    pub async fn open(store: &weft_storage::Store) -> Result<Self> {
        let this = Self {
            connection: store.connection().clone(),
            node_id: store.identity().await?,
        };
        schema::open(&this).await?;
        Ok(this)
    }
    pub(crate) async fn begin(&self) -> Result<DatabaseTransaction> {
        Ok(self
            .connection
            .begin_with_options(sea_orm::TransactionOptions {
                isolation_level: (self.connection.get_database_backend() == DbBackend::Postgres)
                    .then_some(sea_orm::IsolationLevel::ReadCommitted),
                sqlite_transaction_mode: (self.connection.get_database_backend()
                    == DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?)
    }
    pub(crate) async fn lock(tx: &DatabaseTransaction) -> Result<metadata::Model> {
        let updated = metadata::Entity::update_many()
            .col_expr(
                metadata::Column::Sequence,
                Expr::col(metadata::Column::Sequence),
            )
            .filter(metadata::Column::Id.eq(1))
            .exec(tx)
            .await?;
        if updated.rows_affected != 1 {
            return Err(Error::Schema);
        }
        metadata::Entity::find_by_id(1)
            .one(tx)
            .await?
            .ok_or(Error::Schema)
    }
    /// Replaying a command returns its original receipt, even after later edits.
    pub async fn mutate(&self, mut command: Mutation) -> Result<Receipt> {
        uuid(&command.command_id)?;
        if command.expected_revision >= i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        let mut value = command
            .record
            .clone()
            .into_option()
            .ok_or(Error::Invalid("record required"))?;
        value.revision = 0;
        let mut identity = validate::record(&mut value)?;
        command.record = Some(value.clone()).into();
        let bytes = encode(&command)?;
        let digest = blake3::hash(&bytes).to_hex().to_string();
        let tx = self.begin().await?;
        let result = async {
            let state = Self::lock(&tx).await?;
            if let Some(old) = receipt::Entity::find_by_id(command.command_id.clone())
                .one(&tx)
                .await?
            {
                if old.digest != digest {
                    return Err(Error::Conflict);
                }
                let mut result: Receipt = decode(&old.result)?;
                result.duplicate = true;
                return Ok(result);
            }
            if let Some(record::Value::Association(association)) = &value.value {
                let subscription = read(&tx, "subscription", &association.subscription_id).await?;
                let source = read(&tx, "source", &association.source_id).await?;
                let (
                    Some(record::Value::Subscription(subscription)),
                    Some(record::Value::Source(source)),
                ) = (&subscription.value, &source.value)
                else {
                    return Err(Error::Schema);
                };
                if subscription.workspace_id != source.workspace_id {
                    return Err(Error::Conflict);
                }
                identity.workspace = source.workspace_id.clone();
            }
            let old = rows::Entity::find_by_id(identity.id.clone())
                .one(&tx)
                .await?;
            if old.as_ref().map_or(0, |r| r.revision as u64) != command.expected_revision {
                return Err(Error::Conflict);
            }
            if let Some(old) = &old
                && (old.kind != identity.kind
                    || old.workspace != identity.workspace
                    || old.provider != identity.provider
                    || old.remote_key != identity.remote_key
                    || old.subscription_id != identity.subscription_id
                    || old.source_id != identity.source_id)
            {
                return Err(Error::Conflict);
            }
            if let Some(remote) = &identity.remote_key {
                let other = rows::Entity::find()
                    .filter(rows::Column::Kind.eq(identity.kind))
                    .filter(rows::Column::Workspace.eq(&identity.workspace))
                    .filter(rows::Column::Provider.eq(&identity.provider))
                    .filter(rows::Column::RemoteKey.eq(remote))
                    .one(&tx)
                    .await?;
                if other.is_some_and(|r| r.id != identity.id) {
                    return Err(Error::Conflict);
                }
            }
            let sequence = state.sequence.checked_add(1).ok_or(Error::Capacity)?;
            value.revision = command.expected_revision + 1;
            let model = rows::ActiveModel {
                id: Set(identity.id),
                kind: Set(identity.kind.into()),
                workspace: Set(identity.workspace),
                provider: Set(identity.provider),
                remote_key: Set(identity.remote_key),
                subscription_id: Set(identity.subscription_id),
                source_id: Set(identity.source_id),
                revision: Set(value.revision as i64),
                payload: Set(encode(&value)?),
            };
            rows::Entity::insert(model)
                .on_conflict(
                    OnConflict::column(rows::Column::Id)
                        .update_columns([rows::Column::Revision, rows::Column::Payload])
                        .to_owned(),
                )
                .exec_without_returning(&tx)
                .await?;
            let result = Receipt {
                command_id: command.command_id.clone(),
                sequence: sequence as u64,
                record: Some(value).into(),
                ..Default::default()
            };
            receipt::Entity::insert(receipt::ActiveModel {
                command_id: Set(command.command_id),
                digest: Set(digest),
                sequence: Set(sequence),
                mutation: Set(bytes),
                result: Set(encode(&result)?),
            })
            .exec_without_returning(&tx)
            .await?;
            metadata::Entity::update_many()
                .col_expr(metadata::Column::Sequence, Expr::val(sequence))
                .filter(metadata::Column::Id.eq(1))
                .exec(&tx)
                .await?;
            Ok(result)
        }
        .await;
        finish(tx, result).await
    }
    pub async fn get(&self, key: Key) -> Result<Record> {
        validate::kind(&key.kind)?;
        uuid(&key.id)?;
        read(&self.connection, &key.kind, &key.id).await
    }
    pub async fn lookup_remote(&self, key: RemoteKey) -> Result<Record> {
        if !matches!(key.kind.as_str(), "account" | "source") {
            return Err(Error::Invalid("remote lookup requires account or source"));
        }
        text(&key.provider, 128)?;
        text(&key.remote_id, 4096)?;
        if key.kind == "account" && !key.workspace_id.is_empty() {
            return Err(Error::Invalid("accounts have no workspace scope"));
        }
        if key.kind == "source" {
            text(&key.workspace_id, 256)?;
        }
        let remote = blake3::hash(key.remote_id.as_bytes()).to_hex().to_string();
        let row = rows::Entity::find()
            .filter(rows::Column::Kind.eq(key.kind))
            .filter(rows::Column::Provider.eq(key.provider))
            .filter(rows::Column::Workspace.eq(key.workspace_id))
            .filter(rows::Column::RemoteKey.eq(remote))
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        from_row(row)
    }
    /// Live UUID keysets. Reuse the original filters for every continuation.
    pub async fn list(&self, page: Page) -> Result<Records> {
        validate::kind(&page.kind)?;
        validate::page(&page.after, page.limit)?;
        for value in [
            &page.workspace_id,
            &page.provider,
            &page.subscription_id,
            &page.source_id,
        ] {
            if !value.is_empty() {
                text(value, 256)?;
            }
        }
        let mut query = rows::Entity::find()
            .filter(rows::Column::Kind.eq(&page.kind))
            .filter(rows::Column::Id.gt(&page.after))
            .order_by_asc(rows::Column::Id)
            .limit(u64::from(page.limit));
        for (column, value) in [
            (rows::Column::Workspace, &page.workspace_id),
            (rows::Column::Provider, &page.provider),
            (rows::Column::SubscriptionId, &page.subscription_id),
            (rows::Column::SourceId, &page.source_id),
        ] {
            if !value.is_empty() {
                query = query.filter(column.eq(value));
            }
        }
        let rows = query.all(&self.connection).await?;
        let next = if rows.len() == page.limit as usize {
            rows.last().map(|r| r.id.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(Records {
            records: rows.into_iter().map(from_row).collect::<Result<_>>()?,
            next,
            ..Default::default()
        })
    }
    /// Business commands only; replay through `mutate`, advancing the consumer
    /// cursor only after its receipt. Concurrent revision conflicts stay visible.
    pub async fn changes(&self, page: ChangesRequest) -> Result<Changes> {
        validate::page("", page.limit)?;
        let after = i64::try_from(page.after).map_err(|_| Error::Invalid("change cursor"))?;
        let rows = receipt::Entity::find()
            .filter(receipt::Column::Sequence.gt(after))
            .order_by_asc(receipt::Column::Sequence)
            .limit(u64::from(page.limit))
            .all(&self.connection)
            .await?;
        let next = rows.last().map_or(page.after, |r| r.sequence as u64);
        let changes = rows
            .into_iter()
            .map(|row| {
                Ok(Change {
                    sequence: row.sequence as u64,
                    mutation: Some(decode::<Mutation>(&row.mutation)?).into(),
                    ..Default::default()
                })
            })
            .collect::<Result<_>>()?;
        Ok(Changes {
            changes,
            next,
            ..Default::default()
        })
    }
    pub async fn put_credential(&self, account_id: &str, bytes: Vec<u8>) -> Result<()> {
        uuid(account_id)?;
        json_context(&bytes)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            read(&tx, "account", account_id).await?;
            credential::Entity::insert(credential::ActiveModel {
                node_id: Set(self.node_id.clone()),
                account_id: Set(account_id.into()),
                payload: Set(bytes),
            })
            .on_conflict(
                OnConflict::columns([credential::Column::NodeId, credential::Column::AccountId])
                    .update_column(credential::Column::Payload)
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }
    pub async fn delete_credential(&self, account_id: &str) -> Result<()> {
        uuid(account_id)?;
        credential::Entity::delete_by_id((self.node_id.clone(), account_id.to_owned()))
            .exec(&self.connection)
            .await?;
        Ok(())
    }
    pub async fn has_credential(&self, account_id: &str) -> Result<bool> {
        uuid(account_id)?;
        // Select only the identity. Credential bytes are not loaded for status.
        Ok(
            credential::Entity::find_by_id((self.node_id.clone(), account_id.to_owned()))
                .select_only()
                .column(credential::Column::AccountId)
                .into_tuple::<String>()
                .one(&self.connection)
                .await?
                .is_some(),
        )
    }
    pub(crate) async fn credentials(&self, account_id: &str, provider: &str) -> Result<Vec<u8>> {
        uuid(account_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let account = read(&tx, "account", account_id).await?;
            let Some(record::Value::Account(account)) = account.value else {
                return Err(Error::Schema);
            };
            if account.provider != provider {
                return Err(Error::Conflict);
            }
            if !account.enabled {
                return Err(Error::Disabled);
            }
            Ok(
                credential::Entity::find_by_id((self.node_id.clone(), account_id.to_owned()))
                    .one(&tx)
                    .await?
                    .ok_or(Error::NotFound)?
                    .payload,
            )
        }
        .await;
        finish(tx, result).await
    }
}
pub(crate) async fn read(db: &impl ConnectionTrait, kind: &str, id: &str) -> Result<Record> {
    let row = rows::Entity::find_by_id(id.to_owned())
        .one(db)
        .await?
        .ok_or(Error::NotFound)?;
    if row.kind != kind {
        return Err(Error::NotFound);
    }
    from_row(row)
}
fn from_row(row: rows::Model) -> Result<Record> {
    let mut value: Record = decode(&row.payload)?;
    let identity = validate::record(&mut value)?;
    if row.revision <= 0
        || value.revision != row.revision as u64
        || identity.id != row.id
        || identity.kind != row.kind
    {
        return Err(Error::Schema);
    }
    Ok(value)
}
pub(crate) async fn finish<T>(tx: DatabaseTransaction, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => Error::combine(Err(error), tx.rollback().await.map_err(Error::from)),
    }
}
