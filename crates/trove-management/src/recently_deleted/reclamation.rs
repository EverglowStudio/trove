//! Per-node settlement of the exact bytes of an expired Catalog member.
mod authority;
pub mod replica;
#[cfg(test)]
mod tests;
mod worker;

use super::*;
use sea_orm::sea_query::{ExprTrait, OnConflict, Query};
use serde::{Deserialize, Serialize};
use weft_core::files::{Manifest, RecoveryAllocation};

pub(crate) const TABLE: &str = "trove_management_recently_deleted_reclamation";
const BOUND: u32 = crate::placement::release::OBLIGATION_LIMIT;

/// Incoming `trove:similarity_member` edges are pure derived-index links rather
/// than content-retention obligations. Ignoring them regardless of `alive` or
/// `visible` state ensures both authority and replica reclamation succeed even
/// when similarity analysis leaves or adds cluster edges on a soft-deleted File.
pub(super) fn is_derived_index_edge(edge: &weft_storage::items::ItemEdge, file_id: &str) -> bool {
    edge.child == file_id
        && edge.relation == trove_core::library::catalog::SIMILARITY_MEMBER_RELATION
}

mod journal {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_recently_deleted_reclamation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub node_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub trash_id: String,
        pub settled: bool,
        pub run_id: Option<String>,
        pub receipt: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) fn register(
    schema: weft_storage::schema::ProductSchema,
) -> weft_storage::schema::ProductSchema {
    schema.table(journal::Entity).index(
        "trove_reclamation_settled",
        TABLE,
        &["node_id", "settled", "trash_id"],
        false,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReclamationState {
    Retained,
    Prepared,
    Released,
    AlreadyAbsent,
}

impl ReclamationState {
    fn settled(self) -> bool {
        matches!(self, Self::Released | Self::AlreadyAbsent)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetainedBecause {
    RecoverableMember,
    OtherReference,
    Selected,
    NodeRetention,
    UnfinishedWork,
    CoverageUnknown,
    Busy,
    IncompletePair,
    ObjectChanged,
    Storage,
}

impl RetainedBecause {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::RecoverableMember => "recoverable_member",
            Self::OtherReference => "other_reference",
            Self::Selected => "selected",
            Self::NodeRetention => "node_retention",
            Self::UnfinishedWork => "unfinished_work",
            Self::CoverageUnknown => "coverage_unknown",
            Self::Busy => "busy",
            Self::IncompletePair => "incomplete_pair",
            Self::ObjectChanged => "object_changed",
            Self::Storage => "storage",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InodeObservation {
    pub device: u64,
    pub inode: u64,
    pub links: u64,
    pub allocated_bytes: u64,
}

impl From<RecoveryAllocation> for InodeObservation {
    fn from(value: RecoveryAllocation) -> Self {
        Self {
            device: value.device,
            inode: value.inode,
            links: value.links,
            allocated_bytes: value.allocated_bytes,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReclamationReceipt {
    pub node_id: String,
    pub workspace_id: String,
    pub trash_id: String,
    pub deletion_revision: u64,
    pub expires_at_ms: i64,
    pub hash: String,
    pub size: u64,
    pub state: ReclamationState,
    pub reason: Option<RetainedBecause>,
    pub blob: Option<InodeObservation>,
    pub manifest: Option<InodeObservation>,
    pub credited_trash_id: String,
    pub run_id: Option<uuid::Uuid>,
    pub settled_at_ms: Option<i64>,
}

impl ReclamationReceipt {
    /// Counts the inode only on the receipt that actually settled removal.
    pub fn logical_bytes(&self) -> u64 {
        if self.state == ReclamationState::Released && self.trash_id == self.credited_trash_id {
            self.size
        } else {
            0
        }
    }

    pub fn allocated_bytes(&self, externally_linked: bool) -> u64 {
        if self.state != ReclamationState::Released || self.trash_id != self.credited_trash_id {
            return 0;
        }
        [self.blob, self.manifest]
            .into_iter()
            .flatten()
            .filter(|file| (file.links > 1) == externally_linked)
            .fold(0, |total, file| total.saturating_add(file.allocated_bytes))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    trash_id: String,
    space: ItemSpaceKey,
    deletion_revision: u64,
    expires_at_ms: i64,
    member: TrashMember,
    file: ItemFile,
    source_member_key: Option<String>,
    deleted_variant_key: Option<String>,
}

impl Candidate {
    fn from_row(row: &entry::Model) -> Result<Self> {
        if row.state != EXPIRED {
            return Err(Error::Conflict);
        }
        let entry = decode_entry(row)?;
        let member = entry.member.into_option().ok_or(Error::Schema)?;
        let scope = TrashScope::new(&row.workspace, &row.operator).map_err(|_| Error::Schema)?;
        Ok(Self {
            trash_id: row.trash_id.clone(),
            space: scope.space(),
            deletion_revision: u64::try_from(row.deletion_revision).map_err(|_| Error::Schema)?,
            expires_at_ms: row.expires_at_ms,
            file: file(&member).map_err(|_| Error::Schema)?,
            member,
            source_member_key: row.source_member_key.clone(),
            deleted_variant_key: row.deleted_variant_key.clone(),
        })
    }

    pub(crate) fn id(&self) -> &str {
        &self.trash_id
    }

    fn manifest(&self) -> Manifest {
        Manifest {
            hash: self.file.hash.clone(),
            size: self.file.size,
        }
    }

    fn receipt(&self, node_id: &str) -> ReclamationReceipt {
        ReclamationReceipt {
            node_id: node_id.into(),
            workspace_id: self.space.workspace_id.clone(),
            trash_id: self.trash_id.clone(),
            deletion_revision: self.deletion_revision,
            expires_at_ms: self.expires_at_ms,
            hash: self.file.hash.clone(),
            size: self.file.size,
            state: ReclamationState::Retained,
            reason: None,
            blob: None,
            manifest: None,
            credited_trash_id: self.trash_id.clone(),
            run_id: None,
            settled_at_ms: None,
        }
    }

    fn confirm(&self, receipt: &ReclamationReceipt, node_id: &str) -> Result<()> {
        let expected = self.receipt(node_id);
        if receipt.node_id != expected.node_id
            || receipt.workspace_id != expected.workspace_id
            || receipt.trash_id != expected.trash_id
            || receipt.deletion_revision != expected.deletion_revision
            || receipt.expires_at_ms != expected.expires_at_ms
            || receipt.hash != expected.hash
            || receipt.size != expected.size
        {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CanonicalizedPurgePreview {
    pub recoverable_count: u64,
    pub unsettled_count: u64,
    pub estimated_bytes: u64,
}

impl ManagementStore {
    pub(crate) async fn expire_reclamation_scope(&self, workspace: &str, now: i64) -> Result<()> {
        let tx = self.begin().await?;
        let result = expire(&tx, Some(workspace), now).await.map(|_| ());
        store::finish(tx, result).await
    }

    pub(crate) async fn preview_canonicalized_trash_purge(
        &self,
        workspace: &str,
        trash_ids: &[String],
    ) -> Result<CanonicalizedPurgePreview> {
        if trash_ids.is_empty() {
            return Ok(CanonicalizedPurgePreview::default());
        }
        let settled = Query::select()
            .column(journal::Column::TrashId)
            .from(journal::Entity)
            .and_where(Expr::col(journal::Column::NodeId).eq(&self.node_id))
            .and_where(Expr::col(journal::Column::Settled).eq(true))
            .to_owned();
        let mut recoverable_count = 0u64;
        let mut unsettled_count = 0u64;
        let mut unique_cas = std::collections::BTreeMap::<String, u64>::new();
        for chunk in trash_ids.chunks(128) {
            let rows = entry::Entity::find()
                .filter(entry::Column::Workspace.eq(workspace))
                .filter(entry::Column::TrashId.is_in(chunk.iter().cloned()))
                .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                .filter(Expr::col(entry::Column::TrashId).not_in_subquery(settled.clone()))
                .order_by_asc(entry::Column::TrashId)
                .all(&self.connection)
                .await?;
            for row in rows {
                let decoded = decode_entry(&row)?;
                let member = decoded.member.into_option().ok_or(Error::Schema)?;
                let item_file = file(&member).map_err(|_| Error::Schema)?;
                if row.state == RECOVERABLE {
                    recoverable_count = recoverable_count.saturating_add(1);
                }
                unsettled_count = unsettled_count.saturating_add(1);
                unique_cas.entry(item_file.hash).or_insert(item_file.size);
            }
        }
        let estimated_bytes = unique_cas
            .values()
            .copied()
            .fold(0u64, u64::saturating_add);
        Ok(CanonicalizedPurgePreview {
            recoverable_count,
            unsettled_count,
            estimated_bytes,
        })
    }

    pub(crate) async fn reclamation_candidates_for_trash_ids(
        &self,
        workspace: &str,
        trash_ids: &[String],
        cutoff: i64,
        run_id: uuid::Uuid,
    ) -> Result<Vec<Candidate>> {
        if trash_ids.is_empty() {
            return Ok(Vec::new());
        }
        let settled = Query::select()
            .column(journal::Column::TrashId)
            .from(journal::Entity)
            .and_where(Expr::col(journal::Column::NodeId).eq(&self.node_id))
            .and_where(Expr::col(journal::Column::Settled).eq(true))
            .and_where(Expr::col(journal::Column::RunId).ne(run_id.to_string()))
            .to_owned();
        let mut candidates = Vec::new();
        for chunk in trash_ids.chunks(128) {
            let rows = entry::Entity::find()
                .filter(entry::Column::Workspace.eq(workspace))
                .filter(entry::Column::TrashId.is_in(chunk.iter().cloned()))
                .filter(entry::Column::State.eq(EXPIRED))
                .filter(entry::Column::ExpiresAtMs.lte(cutoff))
                .filter(Expr::col(entry::Column::TrashId).not_in_subquery(settled.clone()))
                .order_by_asc(entry::Column::TrashId)
                .all(&self.connection)
                .await?;
            for row in &rows {
                candidates.push(Candidate::from_row(row)?);
            }
        }
        candidates.sort_by(|a, b| a.trash_id.cmp(&b.trash_id));
        Ok(candidates)
    }

    pub(crate) async fn next_reclamation(
        &self,
        workspace: &str,
        after: &str,
        cutoff: i64,
        run_id: uuid::Uuid,
    ) -> Result<Option<Candidate>> {
        validate_page(after, 1)?;
        let settled = Query::select()
            .column(journal::Column::TrashId)
            .from(journal::Entity)
            .and_where(Expr::col(journal::Column::NodeId).eq(&self.node_id))
            .and_where(Expr::col(journal::Column::Settled).eq(true))
            .and_where(Expr::col(journal::Column::RunId).ne(run_id.to_string()))
            .to_owned();
        entry::Entity::find()
            .filter(entry::Column::Workspace.eq(workspace))
            .filter(entry::Column::State.eq(EXPIRED))
            .filter(entry::Column::ExpiresAtMs.lte(cutoff))
            .filter(entry::Column::TrashId.gt(after))
            .filter(Expr::col(entry::Column::TrashId).not_in_subquery(settled))
            .order_by_asc(entry::Column::TrashId)
            .one(&self.connection)
            .await?
            .as_ref()
            .map(Candidate::from_row)
            .transpose()
    }

    pub async fn reclamation_receipt(&self, trash_id: &str) -> Result<ReclamationReceipt> {
        store::uuid(trash_id)?;
        let receipt = read_receipt(&self.connection, &self.node_id, trash_id)
            .await?
            .ok_or(Error::NotFound)?;
        let row = entry::Entity::find_by_id(trash_id)
            .one(&self.connection)
            .await?
            .ok_or(Error::Schema)?;
        Candidate::from_row(&row)?.confirm(&receipt, &self.node_id)?;
        Ok(receipt)
    }
}

async fn read_receipt(
    db: &impl ConnectionTrait,
    node_id: &str,
    trash_id: &str,
) -> Result<Option<ReclamationReceipt>> {
    journal::Entity::find_by_id((node_id.to_string(), trash_id.to_string()))
        .one(db)
        .await?
        .map(|row| {
            let receipt: ReclamationReceipt = decode(&row.receipt)?;
            if receipt.node_id != row.node_id
                || receipt.trash_id != row.trash_id
                || receipt.state.settled() != row.settled
                || row.settled != receipt.settled_at_ms.is_some()
                || receipt.run_id.as_ref().map(ToString::to_string) != row.run_id
                || (receipt.state != ReclamationState::Retained && receipt.run_id.is_none())
            {
                return Err(Error::Schema);
            }
            Ok(receipt)
        })
        .transpose()
}

async fn store_receipt(tx: &DatabaseTransaction, receipt: &ReclamationReceipt) -> Result<()> {
    journal::Entity::insert(journal::ActiveModel {
        node_id: Set(receipt.node_id.clone()),
        trash_id: Set(receipt.trash_id.clone()),
        settled: Set(receipt.state.settled()),
        run_id: Set(receipt.run_id.as_ref().map(ToString::to_string)),
        receipt: Set(encode(receipt)?),
    })
    .on_conflict(
        OnConflict::columns([journal::Column::NodeId, journal::Column::TrashId])
            .update_columns([
                journal::Column::Settled,
                journal::Column::RunId,
                journal::Column::Receipt,
            ])
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    Ok(())
}
