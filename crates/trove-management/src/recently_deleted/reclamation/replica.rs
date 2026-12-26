//! A paired node can collect only after an authenticated authority settles the expiry.
mod settlement;

use super::{authority::Proof, *};
use weft_storage::items::{
    ItemEdge, ItemVersion, MAX_ITEM_MUTATIONS, publication::publication_state,
};

pub(crate) const TABLE: &str = "trove_management_replica_reclamation";
const PAGE: u64 = 8;

mod journal {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_replica_reclamation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub authority: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub trash_id: String,
        pub receipt: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) fn register(
    schema: weft_storage::schema::ProductSchema,
) -> weft_storage::schema::ProductSchema {
    schema.table(journal::Entity)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorizedFile {
    pub id: String,
    pub file: ItemFile,
    pub edges: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub authority: String,
    pub workspace: String,
    pub trash_id: String,
    pub deletion_revision: u64,
    pub expires_at_ms: i64,
    pub file: ItemFile,
    pub required_version: ItemVersion,
    pub files: Vec<AuthorizedFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub grants: Vec<Grant>,
    pub next: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub authority: String,
    pub cas: ReclamationReceipt,
    pub removed_cache_blocks: u64,
    pub removed_cache_bytes: u64,
    /// Allocation observed on cache records with only the cache's own link.
    pub cache_allocated_bytes: u64,
    pub externally_linked_cache_blocks: u64,
    pub externally_linked_cache_bytes: u64,
}

pub(super) fn edge_digest(edge: ItemEdge) -> Result<String> {
    Ok(blake3::hash(&encode(&edge)?).to_hex().to_string())
}

#[test]
fn space_version_grant_requires_a_nonempty_organization_prefix() {
    use weft_storage::items::ItemPeerVersion;
    let file = ItemFile {
        hash: blake3::hash(b"x").to_hex().to_string(),
        size: 1,
        media_type: "application/octet-stream".into(),
    };
    let mut grant = Grant {
        authority: "authority".into(),
        workspace: "space".into(),
        trash_id: uuid::Uuid::now_v7().to_string(),
        deletion_revision: 1,
        expires_at_ms: 1,
        file: file.clone(),
        required_version: (1..=1024)
            .chain([1 << 63])
            .map(|peer_id| ItemPeerVersion {
                peer_id,
                counter: 1,
            })
            .collect(),
        files: vec![AuthorizedFile {
            id: uuid::Uuid::now_v7().to_string(),
            file,
            edges: vec![],
        }],
    };
    grant.validate("authority", "space").unwrap();
    grant.required_version.clear();
    assert!(grant.validate("authority", "space").is_err());
    grant.required_version.push(ItemPeerVersion {
        peer_id: 1 << 63,
        counter: 2,
    });
    assert!(grant.validate("authority", "space").is_err());
}

impl Grant {
    fn manifest(&self) -> Manifest {
        Manifest {
            hash: self.file.hash.clone(),
            size: self.file.size,
        }
    }

    fn validate(&self, authority: &str, workspace: &str) -> Result<()> {
        store::uuid(&self.trash_id)?;
        store::text(authority, 128)?;
        validate_publication_file(&self.file).map_err(item_error)?;
        if self.authority != authority
            || self.workspace != workspace
            || self.deletion_revision == 0
            || self.expires_at_ms <= 0
            || self.required_version.is_empty()
            || self.required_version.len() > weft_storage::items::MAX_SPACE_PEERS
            || self
                .required_version
                .iter()
                .any(|v| v.counter == 0 || v.counter > i32::MAX as u32)
            || self
                .required_version
                .windows(2)
                .any(|v| v[0].peer_id >= v[1].peer_id)
            || self.files.is_empty()
            || self.files.len() > BOUND as usize
            || self.files.iter().map(|f| f.edges.len()).sum::<usize>() > MAX_ITEM_MUTATIONS
        {
            return Err(Error::Schema);
        }
        let mut ids = std::collections::BTreeSet::new();
        for file in &self.files {
            store::uuid(&file.id)?;
            validate_publication_file(&file.file).map_err(item_error)?;
            if !ids.insert(&file.id)
                || file.file.hash != self.file.hash
                || file.file.size != self.file.size
                || file.edges.iter().any(|edge| {
                    edge.len() != 64
                        || !edge
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                })
            {
                return Err(Error::Schema);
            }
        }
        Ok(())
    }

    fn new_receipt(&self, node: &str) -> Receipt {
        Receipt {
            authority: self.authority.clone(),
            cas: ReclamationReceipt {
                node_id: node.into(),
                workspace_id: self.workspace.clone(),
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
            },
            removed_cache_blocks: 0,
            removed_cache_bytes: 0,
            cache_allocated_bytes: 0,
            externally_linked_cache_blocks: 0,
            externally_linked_cache_bytes: 0,
        }
    }

    fn confirm(&self, receipt: &Receipt, node: &str) -> Result<()> {
        let expected = self.new_receipt(node);
        if receipt.authority != expected.authority
            || receipt.cas.node_id != expected.cas.node_id
            || receipt.cas.workspace_id != expected.cas.workspace_id
            || receipt.cas.trash_id != expected.cas.trash_id
            || receipt.cas.deletion_revision != expected.cas.deletion_revision
            || receipt.cas.expires_at_ms != expected.cas.expires_at_ms
            || receipt.cas.hash != expected.cas.hash
            || receipt.cas.size != expected.cas.size
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

impl Management {
    pub async fn replica_reclamation_page(
        &self,
        scope: &TrashScope,
        workspace: &str,
        after: &str,
    ) -> Result<Page> {
        scope.require(workspace)?;
        validate_page(after, PAGE as u32)?;
        let tx = self.store.begin().await?;
        let result = async {
            let authoritative = Query::select()
                .column(super::journal::Column::TrashId)
                .from(super::journal::Entity)
                .and_where(Expr::col(super::journal::Column::NodeId).eq(&self.store.node_id))
                .and_where(Expr::col(super::journal::Column::Settled).eq(true))
                .to_owned();
            let mut rows = scope_entries(scope)
                .filter(entry::Column::State.eq(EXPIRED))
                .filter(entry::Column::TrashId.gt(after))
                .filter(Expr::col(entry::Column::TrashId).in_subquery(authoritative))
                .order_by_asc(entry::Column::TrashId)
                .limit(PAGE + 1)
                .all(&tx)
                .await?;
            let next = if rows.len() as u64 > PAGE {
                rows.pop();
                rows.last().ok_or(Error::Schema)?.trash_id.clone()
            } else {
                String::new()
            };
            let now = now_ms()?;
            let mut grants = Vec::new();
            for row in rows {
                let candidate = Candidate::from_row(&row)?;
                let Some(receipt) =
                    read_receipt(&tx, &self.store.node_id, &candidate.trash_id).await?
                else {
                    return Err(Error::Schema);
                };
                candidate.confirm(&receipt, &self.store.node_id)?;
                let Proof::Approve(approval) =
                    Box::pin(self.store.prove_reclamation(&tx, &candidate, now)).await?
                else {
                    continue;
                };
                let files: Vec<_> = approval
                    .files
                    .into_iter()
                    .filter_map(|(space, file)| (space == candidate.space).then_some(file))
                    .collect();
                if files.iter().map(|file| file.edges.len()).sum::<usize>() > MAX_ITEM_MUTATIONS {
                    continue;
                }
                let required_version = publication_state(&tx, &candidate.space)
                    .await
                    .map_err(item_error)?
                    .applied_version;
                let file = candidate.file.clone();
                let grant = Grant {
                    authority: self.store.node_id.clone(),
                    workspace: workspace.into(),
                    trash_id: candidate.trash_id,
                    deletion_revision: candidate.deletion_revision,
                    expires_at_ms: candidate.expires_at_ms,
                    file,
                    required_version,
                    files,
                };
                grant.validate(&self.store.node_id, workspace)?;
                grants.push(grant);
            }
            Ok(Page { grants, next })
        }
        .await;
        store::finish(tx, result).await
    }
}

impl ManagementStore {
    pub async fn replica_reclamation_receipt(
        &self,
        authority: &str,
        trash_id: &str,
    ) -> Result<Receipt> {
        store::text(authority, 128)?;
        store::uuid(trash_id)?;
        let receipt = read(&self.connection, authority, trash_id)
            .await?
            .ok_or(Error::NotFound)?;
        if receipt.cas.node_id != self.node_id {
            return Err(Error::Schema);
        }
        Ok(receipt)
    }
}

async fn read(
    db: &impl ConnectionTrait,
    authority: &str,
    trash_id: &str,
) -> Result<Option<Receipt>> {
    journal::Entity::find_by_id((authority.to_string(), trash_id.to_string()))
        .one(db)
        .await?
        .map(|row| {
            let receipt: Receipt = decode(&row.receipt)?;
            if receipt.authority != row.authority
                || receipt.cas.trash_id != row.trash_id
                || receipt.cas.state.settled() != receipt.cas.settled_at_ms.is_some()
            {
                return Err(Error::Schema);
            }
            Ok(receipt)
        })
        .transpose()
}

async fn record(tx: &DatabaseTransaction, receipt: &Receipt) -> Result<()> {
    journal::Entity::insert(journal::ActiveModel {
        authority: Set(receipt.authority.clone()),
        trash_id: Set(receipt.cas.trash_id.clone()),
        receipt: Set(encode(receipt)?),
    })
    .on_conflict(
        OnConflict::columns([journal::Column::Authority, journal::Column::TrashId])
            .update_column(journal::Column::Receipt)
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    Ok(())
}
