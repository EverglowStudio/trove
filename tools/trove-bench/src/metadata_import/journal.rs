//! Local recovery metadata only; all authoritative Items and edges use Library::apply.
use super::{
    Failure, Result,
    progress::{Progress, Scope},
    source::{TABLES, hex},
};
use serde::{Deserialize, Serialize};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
};
use trove_core::library::{ItemMutation, ItemMutationResult, ItemRef, ItemSpaceKey, ItemVersion};
use weft_storage::{
    items::MAX_ITEM_MUTATIONS,
    sea_orm::{
        ConnectionTrait, DatabaseConnection, TransactionTrait,
        sea_query::{
            Alias, Asterisk, ColumnDef, Condition, Expr, ExprTrait, Index, OnConflict, Order,
            Query, Table,
        },
    },
};

const TABLE: &str = "import_receipts";
const PENDING: &str = "import_pending";
const IDENTITY: &str = "import_identity";
const PROGRESS: &str = "import_progress";
// Four insert bindings per row, within SQLite's conservative 999 budget.
const SQL_ROWS: usize = 240;
const MAX_LOOKUP_KEYS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    pub phase: String,
    pub table: String,
    pub key: String,
}

impl Key {
    pub fn new(phase: &str, table: &str, key: &str) -> Self {
        Self {
            phase: phase.into(),
            table: table.into(),
            key: key.into(),
        }
    }
}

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

/// The exact apply input and its bounded result-to-source associations. Full rows
/// and compact source addresses stay in the original payload during recovery.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub source_id: String,
    pub scope: Scope,
    pub through: Option<Progress>,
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
    BoundItem {
        id: String,
    },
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
    pub(super) fn record_mutations(&self) -> Result<&[ItemMutation]> {
        match self.mutations.split_first() {
            Some((ItemMutation::InitialAtomicProperties { keys }, records)) if !keys.is_empty() => {
                Ok(records)
            }
            _ => Err(Failure("journal_pending")),
        }
    }

    fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        if self.scope.source_id != self.source_id || self.scope.space != self.space {
            return Err(Failure("journal_identity"));
        }
        if let Some(through) = &self.through {
            through.validate(&self.scope)?;
            if self.records.iter().any(|record| {
                record.source_table != through.table
                    || if through.links {
                        !record.phase.starts_with("link:")
                    } else {
                        record.phase != "entity"
                    }
            }) {
                return Err(Failure("journal_progress"));
            }
        }
        if let [
            PendingRecord {
                phase,
                output: Output::BoundItem { id },
                ..
            },
        ] = self.records.as_slice()
        {
            if phase != "entity"
                || self.expected_version.is_none()
                || self.mutations.is_empty()
                || !self.mutations.iter().all(|mutation| {
                    matches!(mutation,
                    ItemMutation::EditProperties { item: ItemRef::Id(target), .. }
                    | ItemMutation::AddType { item: ItemRef::Id(target), .. } if target == id)
                })
            {
                return Err(Failure("journal_pending"));
            }
            return Ok(());
        }
        let mutations = self.record_mutations()?;
        if self.records.is_empty()
            || self.records.len() > MAX_ITEM_MUTATIONS
            || self.records.len() != mutations.len()
        {
            return Err(Failure("journal_pending"));
        }
        let mut identities = BTreeSet::new();
        let mut temps = BTreeSet::new();
        for (record, mutation) in self.records.iter().zip(mutations) {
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
            Output::BoundItem { id } => (Some(id), None, None, None),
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
    // Canonical receipts are immutable. Only bounded entity keys are retained.
    entity_cache: RefCell<HashMap<CompactKey, CompactEntity>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum CompactKey {
    BracketedInt(u8, i64),
    Str(u8, Box<str>),
}

#[derive(Clone, Copy, Debug)]
struct CompactEntity {
    id: [u8; 16],
    fingerprint: [u8; 32],
    batch_id: [u8; 16],
}

fn table_slot(name: &str) -> Option<u8> {
    TABLES
        .iter()
        .position(|table| table.name == name)
        .and_then(|index| u8::try_from(index).ok())
}

fn compact_key(key: &Key) -> Option<CompactKey> {
    if key.phase != "entity" || key.key.len() > 128 {
        return None;
    }
    let slot = table_slot(&key.table)?;
    if let Some(inner) = key.key.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
        && let Ok(value) = inner.parse::<i64>()
        && !inner.starts_with('+')
        && (value == 0 && inner == "0"
            || value > 0 && !inner.starts_with('0')
            || value < 0 && !inner.starts_with("-0"))
    {
        return Some(CompactKey::BracketedInt(slot, value));
    }
    Some(CompactKey::Str(slot, key.key.as_str().into()))
}

fn decode_hex_32(text: &str) -> Option<[u8; 32]> {
    let bytes = text.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let nibble = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 32];
    for (index, slot) in out.iter_mut().enumerate() {
        let hi = nibble(bytes[index * 2])?;
        let lo = nibble(bytes[index * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Some(out)
}

fn compact_entity(value: &Saved) -> Option<CompactEntity> {
    if value.source.is_some() || value.target.is_some() || value.relation.is_some() {
        return None;
    }
    let id = uuid::Uuid::parse_str(&value.id).ok()?;
    let batch_id = uuid::Uuid::parse_str(&value.batch_id).ok()?;
    if id.to_string() != value.id || batch_id.to_string() != value.batch_id {
        return None;
    }
    let fingerprint = decode_hex_32(&value.fingerprint)?;
    Some(CompactEntity {
        id: *id.as_bytes(),
        fingerprint,
        batch_id: *batch_id.as_bytes(),
    })
}

impl CompactEntity {
    fn to_saved(self) -> Saved {
        Saved {
            id: uuid::Uuid::from_bytes(self.id).to_string(),
            fingerprint: hex(&self.fingerprint),
            batch_id: uuid::Uuid::from_bytes(self.batch_id).to_string(),
            source: None,
            target: None,
            relation: None,
        }
    }
}

async fn read_many(
    connection: &impl ConnectionTrait,
    keys: &[Key],
) -> Result<BTreeMap<Key, Saved>> {
    if keys.len() > MAX_LOOKUP_KEYS {
        return Err(Failure("journal_capacity"));
    }
    let mut groups = BTreeMap::<(&str, &str), BTreeSet<&str>>::new();
    for key in keys {
        groups
            .entry((&key.phase, &key.table))
            .or_default()
            .insert(&key.key);
    }
    let mut saved = BTreeMap::new();
    for ((phase, table), keys) in groups {
        let keys = keys.into_iter().collect::<Vec<_>>();
        for chunk in keys.chunks(SQL_ROWS) {
            let query = Query::select()
                .columns([Alias::new("source_key"), Alias::new("receipt")])
                .from(Alias::new(TABLE))
                .and_where(Expr::col(Alias::new("phase")).eq(phase))
                .and_where(Expr::col(Alias::new("source_table")).eq(table))
                .and_where(Expr::col(Alias::new("source_key")).is_in(chunk.iter().copied()))
                .to_owned();
            for row in connection
                .query_all(&query)
                .await
                .map_err(|_| Failure("journal_read"))?
            {
                let key = Key {
                    phase: phase.into(),
                    table: table.into(),
                    key: row
                        .try_get("", "source_key")
                        .map_err(|_| Failure("journal_read"))?,
                };
                let text: String = row
                    .try_get("", "receipt")
                    .map_err(|_| Failure("journal_read"))?;
                let value = serde_json::from_str(&text).map_err(|_| Failure("journal_receipt"))?;
                if saved.insert(key, value).is_some() {
                    return Err(Failure("journal_conflict"));
                }
            }
        }
    }
    Ok(saved)
}

async fn save_progress(
    connection: &impl ConnectionTrait,
    scope: &Scope,
    progress: &Progress,
) -> Result<()> {
    progress.validate(scope)?;
    let scope_id = scope.id()?;
    let condition = Condition::all()
        .add(Expr::col(Alias::new("scope_id")).eq(scope_id.clone()))
        .add(Expr::col(Alias::new("phase")).eq(i32::from(progress.links)))
        .add(Expr::col(Alias::new("source_table")).eq(progress.table.clone()));
    let query = Query::select()
        .column(Alias::new("payload"))
        .from(Alias::new(PROGRESS))
        .cond_where(condition.clone())
        .to_owned();
    let old = connection
        .query_one(&query)
        .await
        .map_err(|_| Failure("journal_read"))?;
    let payload = serde_json::to_string(progress).map_err(|_| Failure("encoding"))?;
    if let Some(row) = old {
        let text: String = row
            .try_get("", "payload")
            .map_err(|_| Failure("journal_read"))?;
        let old: Progress = serde_json::from_str(&text).map_err(|_| Failure("journal_progress"))?;
        if !progress.follows(&old) {
            return Err(Failure("journal_progress_conflict"));
        }
        let update = Query::update()
            .table(Alias::new(PROGRESS))
            .value(Alias::new("payload"), payload)
            .cond_where(condition)
            .to_owned();
        connection
            .execute(&update)
            .await
            .map_err(|_| Failure("journal_write"))?;
    } else {
        let insert = Query::insert()
            .into_table(Alias::new(PROGRESS))
            .columns([
                Alias::new("scope_id"),
                Alias::new("phase"),
                Alias::new("source_table"),
                Alias::new("payload"),
            ])
            .values([
                scope_id.into(),
                i32::from(progress.links).into(),
                progress.table.clone().into(),
                payload.into(),
            ])
            .map_err(|_| Failure("journal_write"))?
            .to_owned();
        connection
            .execute(&insert)
            .await
            .map_err(|_| Failure("journal_write"))?;
    }
    Ok(())
}

impl Journal {
    pub fn new(connection: DatabaseConnection) -> Self {
        Self {
            connection,
            entity_cache: RefCell::default(),
        }
    }

    fn cache_entity(&self, key: &Key, value: &Saved) {
        const MAX_ENTITIES: usize = 3_000_000;
        let (Some(compact_k), Some(compact_v)) = (compact_key(key), compact_entity(value)) else {
            return;
        };
        let mut cache = self.entity_cache.borrow_mut();
        if cache.len() >= MAX_ENTITIES && !cache.contains_key(&compact_k) {
            return;
        }
        cache.insert(compact_k, compact_v);
    }

    pub async fn has_receipts(&self) -> Result<bool> {
        let query = Query::select()
            .expr(Expr::val(1))
            .from(Alias::new(TABLE))
            .limit(1)
            .to_owned();
        Ok(self
            .connection
            .query_one(&query)
            .await
            .map_err(|_| Failure("journal_read"))?
            .is_some())
    }

    pub async fn link_receipts(&self, keys: &[Key]) -> Result<BTreeMap<Key, Saved>> {
        let mut saved = BTreeMap::new();
        let mut missing = Vec::new();
        {
            let cache = self.entity_cache.borrow();
            for key in keys {
                if let Some(compact_k) = compact_key(key)
                    && let Some(value) = cache.get(&compact_k)
                {
                    saved.insert(key.clone(), value.to_saved());
                } else {
                    missing.push(key.clone());
                }
            }
        }
        for (key, value) in read_many(&self.connection, &missing).await? {
            self.cache_entity(&key, &value);
            saved.insert(key, value);
        }
        Ok(saved)
    }

    pub async fn initialize(&self) -> Result<()> {
        // WAL keeps each FULL-synchronous prepare durable with a single log sync.
        // journal_mode is a SQLite pragma with no SeaQuery statement form.
        self.connection
            .execute_unprepared("PRAGMA journal_mode=WAL")
            .await
            .map_err(|_| Failure("journal_schema"))?;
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
        let identity = Table::create()
            .table(Alias::new(IDENTITY))
            .if_not_exists()
            .col(
                ColumnDef::new(Alias::new("singleton"))
                    .integer()
                    .not_null()
                    .primary_key(),
            )
            .col(ColumnDef::new(Alias::new("identity")).string().not_null())
            .to_owned();
        let progress = Table::create()
            .table(Alias::new(PROGRESS))
            .if_not_exists()
            .col(ColumnDef::new(Alias::new("scope_id")).string().not_null())
            .col(ColumnDef::new(Alias::new("phase")).integer().not_null())
            .col(
                ColumnDef::new(Alias::new("source_table"))
                    .string()
                    .not_null(),
            )
            .col(ColumnDef::new(Alias::new("payload")).text().not_null())
            .primary_key(
                Index::create()
                    .col(Alias::new("scope_id"))
                    .col(Alias::new("phase"))
                    .col(Alias::new("source_table")),
            )
            .to_owned();
        for statement in [receipts, pending, identity, progress] {
            self.connection
                .execute(&statement)
                .await
                .map_err(|_| Failure("journal_schema"))?;
        }
        Ok(())
    }

    #[allow(
        dead_code,
        reason = "Used by the view probes that include this module and by import tests."
    )]
    pub async fn get(&self, phase: &str, table: &str, key: &str) -> Result<Option<Saved>> {
        let key = Key::new(phase, table, key);
        Ok(self
            .get_many(std::slice::from_ref(&key))
            .await?
            .remove(&key))
    }

    pub async fn get_many(&self, keys: &[Key]) -> Result<BTreeMap<Key, Saved>> {
        read_many(&self.connection, keys).await
    }

    async fn identity(connection: &impl ConnectionTrait) -> Result<Option<String>> {
        let query = Query::select()
            .column(Alias::new("identity"))
            .from(Alias::new(IDENTITY))
            .and_where(Expr::col(Alias::new("singleton")).eq(1))
            .to_owned();
        connection
            .query_one(&query)
            .await
            .map_err(|_| Failure("journal_read"))?
            .map(|row| {
                row.try_get("", "identity")
                    .map_err(|_| Failure("journal_read"))
            })
            .transpose()
    }

    pub async fn require_identity(&self, scope: &Scope) -> Result<()> {
        if Self::identity(&self.connection).await? != Some(scope.identity()?) {
            return Err(Failure("journal_identity"));
        }
        Ok(())
    }

    /// Called only after replaying every original pending command.
    pub async fn scope_progress(
        &self,
        scope: &Scope,
        write: bool,
    ) -> Result<BTreeMap<(bool, String), Progress>> {
        scope.validate()?;
        let identity = scope.identity()?;
        let tx = self
            .connection
            .begin()
            .await
            .map_err(|_| Failure("journal_read"))?;
        if let Some(actual) = Self::identity(&tx).await? {
            if actual != identity {
                return Err(Failure("source_changed"));
            }
        } else if write {
            let insert = Query::insert()
                .into_table(Alias::new(IDENTITY))
                .columns([Alias::new("singleton"), Alias::new("identity")])
                .values([1.into(), identity.into()])
                .map_err(|_| Failure("journal_write"))?
                .to_owned();
            tx.execute(&insert)
                .await
                .map_err(|_| Failure("journal_write"))?;
        }
        let query = Query::select()
            .column(Alias::new("payload"))
            .from(Alias::new(PROGRESS))
            .and_where(Expr::col(Alias::new("scope_id")).eq(scope.id()?))
            .limit((super::source::TABLES.len() * 2 + 1) as u64)
            .to_owned();
        let mut out = BTreeMap::new();
        for row in tx
            .query_all(&query)
            .await
            .map_err(|_| Failure("journal_read"))?
        {
            let text: String = row
                .try_get("", "payload")
                .map_err(|_| Failure("journal_read"))?;
            let progress: Progress =
                serde_json::from_str(&text).map_err(|_| Failure("journal_progress"))?;
            progress.validate(scope)?;
            if out
                .insert((progress.links, progress.table.clone()), progress)
                .is_some()
            {
                return Err(Failure("journal_progress"));
            }
        }
        tx.commit().await.map_err(|_| Failure("journal_write"))?;
        Ok(out)
    }

    /// A zero-output or fully reused prefix still gets a durable row boundary.
    pub async fn advance(&self, scope: &Scope, progress: &Progress) -> Result<()> {
        let tx = self
            .connection
            .begin()
            .await
            .map_err(|_| Failure("journal_write"))?;
        save_progress(&tx, scope, progress).await?;
        tx.commit().await.map_err(|_| Failure("journal_write"))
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
        self.connection
            .execute(&statement)
            .await
            .map_err(|_| Failure("journal_prepare"))?;
        Ok(())
    }

    /// A native StaleVersion proves that this exact CAS command never committed.
    /// Keep receipts and watermarks at their previous boundary for a fresh plan.
    pub async fn discard_stale(&self, pending: &Pending) -> Result<()> {
        let statement = Query::delete()
            .from_table(Alias::new(PENDING))
            .and_where(Expr::col(Alias::new("command_id")).eq(&pending.command_id))
            .and_where(
                Expr::col(Alias::new("payload"))
                    .eq(serde_json::to_string(pending).map_err(|_| Failure("encoding"))?),
            )
            .to_owned();
        if self
            .connection
            .execute(&statement)
            .await
            .map_err(|_| Failure("journal_write"))?
            .rows_affected()
            != 1
        {
            return Err(Failure("journal_conflict"));
        }
        Ok(())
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
            || result.created_edges.len()
                != pending
                    .records
                    .iter()
                    .filter(|record| matches!(record.output, Output::Edge { .. }))
                    .count()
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
        let keys = pending
            .records
            .iter()
            .map(|record| Key::new(&record.phase, &record.source_table, &record.source_key))
            .collect::<Vec<_>>();
        for ((records, values), keys) in pending
            .records
            .chunks(SQL_ROWS)
            .zip(saved.chunks(SQL_ROWS))
            .zip(keys.chunks(SQL_ROWS))
        {
            let mut statement = Query::insert();
            statement.into_table(Alias::new(TABLE)).columns([
                Alias::new("phase"),
                Alias::new("source_table"),
                Alias::new("source_key"),
                Alias::new("receipt"),
            ]);
            for (record, value) in records.iter().zip(values) {
                statement
                    .values([
                        record.phase.clone().into(),
                        record.source_table.clone().into(),
                        record.source_key.clone().into(),
                        serde_json::to_string(value)
                            .map_err(|_| Failure("encoding"))?
                            .into(),
                    ])
                    .map_err(|_| Failure("journal_write"))?;
            }
            statement.on_conflict(
                OnConflict::columns([
                    Alias::new("phase"),
                    Alias::new("source_table"),
                    Alias::new("source_key"),
                ])
                .do_nothing()
                .to_owned(),
            );
            let inserted = tx
                .execute(&statement)
                .await
                .map_err(|_| Failure("journal_write"))?;
            if inserted.rows_affected() != keys.len() as u64 {
                let existing = read_many(&tx, keys).await?;
                if keys
                    .iter()
                    .zip(values)
                    .any(|(key, value)| existing.get(key) != Some(value))
                {
                    return Err(Failure("journal_conflict"));
                }
            }
        }
        if !retain_pending {
            if let Some(through) = &pending.through {
                save_progress(&tx, &pending.scope, through).await?;
            }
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
        for (key, value) in keys.iter().zip(&saved) {
            self.cache_entity(key, value);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_key_handles_bracketed_ints_strings_and_non_entities() {
        let make = |phase: &str, table: &str, key: &str| Key {
            phase: phase.into(),
            table: table.into(),
            key: key.into(),
        };
        assert!(matches!(
            compact_key(&make("entity", "resources", "[123]")),
            Some(CompactKey::BracketedInt(_, 123))
        ));
        assert!(matches!(
            compact_key(&make("entity", "resources", "[0]")),
            Some(CompactKey::BracketedInt(_, 0))
        ));
        assert!(matches!(
            compact_key(&make("entity", "resources", "[-1]")),
            Some(CompactKey::BracketedInt(_, -1))
        ));
        assert!(matches!(
            compact_key(&make("entity", "resources", "[01]")),
            Some(CompactKey::Str(_, ref value)) if value.as_ref() == "[01]"
        ));
        assert!(matches!(
            compact_key(&make("entity", "resources", "[1,2,\"a\"]")),
            Some(CompactKey::Str(_, ref value)) if value.as_ref() == "[1,2,\"a\"]"
        ));
        assert!(compact_key(&make("link:related", "resource_edges", "[1,2]")).is_none());
        assert!(compact_key(&make("entity", "unknown_table", "[1]")).is_none());
    }

    #[test]
    fn compact_entity_round_trips_and_rejects_non_canonical_entries() {
        let id = uuid::Uuid::now_v7().to_string();
        let batch_id = uuid::Uuid::now_v7().to_string();
        let saved = Saved {
            id: id.clone(),
            fingerprint: "0123456789abcdef".repeat(4),
            batch_id: batch_id.clone(),
            source: None,
            target: None,
            relation: None,
        };
        let compact = compact_entity(&saved).expect("canonical entity compacts");
        assert_eq!(compact.to_saved(), saved);

        let uppercase = Saved {
            id: id.to_ascii_uppercase(),
            ..saved.clone()
        };
        assert!(compact_entity(&uppercase).is_none());

        let non_uuid = Saved {
            id: "custom-id".into(),
            ..saved.clone()
        };
        assert!(compact_entity(&non_uuid).is_none());

        let edge = Saved {
            source: Some(id),
            target: Some(batch_id),
            relation: Some("related".into()),
            ..saved
        };
        assert!(compact_entity(&edge).is_none());
    }
}
