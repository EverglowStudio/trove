//! Local recovery metadata only; all authoritative Items and edges use Library::apply.
use super::{Failure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use trove_core::library::{ItemMutation, ItemMutationResult, ItemRef, ItemSpaceKey, ItemVersion};
use weft_storage::{
    items::MAX_ITEM_MUTATIONS,
    sea_orm::{
        ConnectionTrait, DatabaseConnection, TransactionTrait,
        sea_query::{Alias, Asterisk, ColumnDef, Expr, ExprTrait, Index, Order, Query, Table},
    },
};

const TABLE: &str = "import_receipts";
const PENDING: &str = "import_pending";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Saved {
    pub id: String,
    pub fingerprint: String,
    pub batch_id: String,
    pub source: Option<String>,
    pub target: Option<String>,
    pub relation: Option<String>,
}

/// The exact apply input and its bounded result-to-source associations. Single-row
/// v2 commands and page batches use the same persisted representation and recovery.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub source_id: String,
    pub space: ItemSpaceKey,
    pub command_id: String,
    pub expected_version: Option<ItemVersion>,
    pub mutations: Vec<ItemMutation>,
    pub records: Vec<PendingRecord>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingRecord {
    pub phase: String,
    pub source_table: String,
    pub source_key: String,
    pub fingerprint: String,
    pub output: Output,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Output {
    Item {
        temp_id: String,
    },
    Edge {
        temp_id: String,
        source: ItemRef,
        target: ItemRef,
        relation: String,
    },
}

impl Pending {
    fn validate(&self) -> Result<()> {
        if self.mutations.is_empty()
            || self.mutations.len() > MAX_ITEM_MUTATIONS
            || self.records.is_empty()
            || self.records.len() != self.mutations.len()
        {
            return Err(Failure("journal_pending"));
        }
        let mut identities = BTreeSet::new();
        let mut temps = BTreeSet::new();
        for (record, mutation) in self.records.iter().zip(&self.mutations) {
            if !identities.insert((&record.phase, &record.source_table, &record.source_key)) {
                return Err(Failure("duplicate_source_phase"));
            }
            let temp = match (&record.output, mutation) {
                (
                    Output::Item { temp_id },
                    ItemMutation::Create {
                        temp_id: actual, ..
                    },
                ) if temp_id == actual => temp_id,
                (
                    Output::Edge {
                        temp_id,
                        source,
                        target,
                        relation,
                    },
                    ItemMutation::Link {
                        temp_id: actual,
                        parent,
                        child,
                        relation: actual_relation,
                        ..
                    },
                ) if temp_id == actual
                    && source == parent
                    && target == child
                    && relation == actual_relation =>
                {
                    temp_id
                }
                _ => return Err(Failure("journal_pending")),
            };
            if !temps.insert(temp) {
                return Err(Failure("journal_pending"));
            }
        }
        Ok(())
    }
}

impl PendingRecord {
    fn saved(&self, result: &ItemMutationResult) -> Result<Saved> {
        let item_id = |item: &ItemRef| match item {
            ItemRef::Id(id) => Ok(id.clone()),
            ItemRef::Temp(temp) => result
                .created_items
                .get(temp)
                .cloned()
                .ok_or(Failure("command_receipt")),
        };
        let (id, source, target, relation) = match &self.output {
            Output::Item { temp_id } => (result.created_items.get(temp_id), None, None, None),
            Output::Edge {
                temp_id,
                source,
                target,
                relation,
            } => (
                result.created_edges.get(temp_id),
                Some(item_id(source)?),
                Some(item_id(target)?),
                Some(relation.clone()),
            ),
        };
        Ok(Saved {
            id: id.cloned().ok_or(Failure("command_receipt"))?,
            fingerprint: self.fingerprint.clone(),
            batch_id: result.receipt.batch_id.clone(),
            source,
            target,
            relation,
        })
    }
}

pub struct Journal {
    pub connection: DatabaseConnection,
}

async fn read_saved(
    connection: &impl ConnectionTrait,
    phase: &str,
    table: &str,
    key: &str,
) -> Result<Option<Saved>> {
    let query = Query::select()
        .column(Alias::new("receipt"))
        .from(Alias::new(TABLE))
        .and_where(Expr::col(Alias::new("phase")).eq(phase))
        .and_where(Expr::col(Alias::new("source_table")).eq(table))
        .and_where(Expr::col(Alias::new("source_key")).eq(key))
        .to_owned();
    let row = connection
        .query_one(&query)
        .await
        .map_err(|_| Failure("journal_read"))?;
    row.map(|row| {
        let text: String = row
            .try_get("", "receipt")
            .map_err(|_| Failure("journal_read"))?;
        serde_json::from_str(&text).map_err(|_| Failure("journal_receipt"))
    })
    .transpose()
}

impl Journal {
    pub async fn initialize(&self) -> Result<()> {
        let receipts = Table::create()
            .table(Alias::new(TABLE))
            .if_not_exists()
            .col(ColumnDef::new(Alias::new("phase")).string().not_null())
            .col(
                ColumnDef::new(Alias::new("source_table"))
                    .string()
                    .not_null(),
            )
            .col(ColumnDef::new(Alias::new("source_key")).text().not_null())
            .col(ColumnDef::new(Alias::new("receipt")).text().not_null())
            .primary_key(
                Index::create()
                    .col(Alias::new("phase"))
                    .col(Alias::new("source_table"))
                    .col(Alias::new("source_key")),
            )
            .to_owned();
        let pending = Table::create()
            .table(Alias::new(PENDING))
            .if_not_exists()
            .col(
                ColumnDef::new(Alias::new("sequence"))
                    .integer()
                    .not_null()
                    .auto_increment()
                    .primary_key(),
            )
            .col(
                ColumnDef::new(Alias::new("command_id"))
                    .string()
                    .not_null()
                    .unique_key(),
            )
            .col(ColumnDef::new(Alias::new("payload")).text().not_null())
            .to_owned();
        for statement in [receipts, pending] {
            self.connection
                .execute(&statement)
                .await
                .map_err(|_| Failure("journal_schema"))?;
        }
        Ok(())
    }

    pub async fn get(&self, phase: &str, table: &str, key: &str) -> Result<Option<Saved>> {
        read_saved(&self.connection, phase, table, key).await
    }

    /// Commit on the FULL-synchronous journal connection before calling Library.
    /// An insert never replaces a previous command or its original payload.
    pub async fn prepare(&self, pending: &Pending) -> Result<()> {
        pending.validate()?;
        let mut statement = Query::insert();
        statement
            .into_table(Alias::new(PENDING))
            .columns([Alias::new("command_id"), Alias::new("payload")])
            .values([
                pending.command_id.clone().into(),
                serde_json::to_string(pending)
                    .map_err(|_| Failure("encoding"))?
                    .into(),
            ])
            .map_err(|_| Failure("journal_prepare"))?;
        let tx = self
            .connection
            .begin()
            .await
            .map_err(|_| Failure("journal_prepare"))?;
        tx.execute(&statement)
            .await
            .map_err(|_| Failure("journal_prepare"))?;
        tx.commit().await.map_err(|_| Failure("journal_prepare"))
    }

    /// Discovery is independent of source pages, their limit and even row existence.
    pub async fn next_pending(&self) -> Result<Option<Pending>> {
        let query = Query::select()
            .column(Alias::new("payload"))
            .from(Alias::new(PENDING))
            .order_by(Alias::new("sequence"), Order::Asc)
            .limit(1)
            .to_owned();
        let row = self
            .connection
            .query_one(&query)
            .await
            .map_err(|_| Failure("journal_read"))?;
        row.map(|row| {
            let text: String = row
                .try_get("", "payload")
                .map_err(|_| Failure("journal_read"))?;
            let pending: Pending =
                serde_json::from_str(&text).map_err(|_| Failure("journal_pending"))?;
            pending.validate()?;
            Ok(pending)
        })
        .transpose()
    }

    /// Save canonical mappings and retire the command atomically. On source change,
    /// retain the original command as a durable barrier, including on later limited
    /// runs. Replayed mappings must agree; they are never replaced by a new baseline.
    pub async fn finish(
        &self,
        pending: &Pending,
        result: &ItemMutationResult,
        retain_pending: bool,
    ) -> Result<Vec<Saved>> {
        pending.validate()?;
        if !result.receipt.durable || !result.receipt.applied || result.state.key != pending.space {
            return Err(Failure("command_receipt"));
        }
        let entities = pending
            .records
            .iter()
            .filter(|record| matches!(record.output, Output::Item { .. }))
            .count();
        if result.created_items.len() != entities
            || result.created_edges.len() != pending.records.len() - entities
        {
            return Err(Failure("command_receipt"));
        }
        let saved = pending
            .records
            .iter()
            .map(|record| record.saved(result))
            .collect::<Result<Vec<_>>>()?;
        let tx = self
            .connection
            .begin()
            .await
            .map_err(|_| Failure("journal_write"))?;
        for (record, saved) in pending.records.iter().zip(&saved) {
            if let Some(existing) =
                read_saved(&tx, &record.phase, &record.source_table, &record.source_key).await?
            {
                if existing != *saved {
                    return Err(Failure("journal_conflict"));
                }
                continue;
            }
            let mut statement = Query::insert();
            statement
                .into_table(Alias::new(TABLE))
                .columns([
                    Alias::new("phase"),
                    Alias::new("source_table"),
                    Alias::new("source_key"),
                    Alias::new("receipt"),
                ])
                .values([
                    record.phase.clone().into(),
                    record.source_table.clone().into(),
                    record.source_key.clone().into(),
                    serde_json::to_string(saved)
                        .map_err(|_| Failure("encoding"))?
                        .into(),
                ])
                .map_err(|_| Failure("journal_write"))?;
            tx.execute(&statement)
                .await
                .map_err(|_| Failure("journal_write"))?;
        }
        if !retain_pending {
            let statement = Query::delete()
                .from_table(Alias::new(PENDING))
                .and_where(Expr::col(Alias::new("command_id")).eq(pending.command_id.clone()))
                .to_owned();
            if tx
                .execute(&statement)
                .await
                .map_err(|_| Failure("journal_write"))?
                .rows_affected()
                != 1
            {
                return Err(Failure("journal_pending"));
            }
        }
        tx.commit().await.map_err(|_| Failure("journal_write"))?;
        Ok(saved)
    }

    pub async fn counts(&self) -> Result<(u64, u64)> {
        let mut values = Vec::new();
        for phase in ["entity", "link:%"] {
            let query = Query::select()
                .expr_as(Expr::col(Asterisk).count(), Alias::new("count"))
                .from(Alias::new(TABLE))
                .and_where(Expr::col(Alias::new("phase")).like(phase))
                .to_owned();
            let row = self
                .connection
                .query_one(&query)
                .await
                .map_err(|_| Failure("journal_read"))?
                .ok_or(Failure("journal_read"))?;
            let count = row
                .try_get::<i64>("", "count")
                .map_err(|_| Failure("journal_read"))?;
            values.push(u64::try_from(count).map_err(|_| Failure("journal_read"))?);
        }
        Ok((values[0], values[1]))
    }
}
