use super::*;
use crate::store::{CaptureWriteback, binding_projection, entities::binding};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect,
};
use weft_ingest::JobStore;
use weft_mount_catalog::FileReceipt;
use weft_storage::items::ItemSpaceKey;

/// Original one-file publication receipts, ordered by their local capture command UUID.
pub struct CaptureWritebackPage {
    pub entries: Vec<(String, FileReceipt)>,
    /// Last scanned binding when another page may follow, including empty result pages.
    pub next: Option<String>,
}

impl ManagementStore {
    pub(super) async fn enroll_capture_writeback(
        &self,
        original: &Binding,
        replay_retry: bool,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            let (row, mut value) = locked_binding(&tx, &original.request.key.command_id).await?;
            if value.request != original.request {
                return Err(Error::Conflict);
            }
            match value.capture_writeback {
                None => {}
                Some(CaptureWriteback::NoPublication) if replay_retry => {}
                Some(CaptureWriteback::AwaitingPublication) if replay_retry => return Ok(()),
                Some(CaptureWriteback::Published { .. }) if replay_retry => return Ok(()),
                _ => return Err(Error::Conflict),
            }
            JobStore::retain_details_in_transaction(&tx, &value.request.key).await?;
            value.capture_writeback = Some(CaptureWriteback::AwaitingPublication);
            save_binding(&tx, row, &value).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    pub(super) async fn freeze_capture_writeback(
        &self,
        command: &str,
    ) -> Result<Option<FileReceipt>> {
        let tx = self.begin().await?;
        let result = async {
            let (row, mut value) = locked_binding(&tx, command).await?;
            match value.capture_writeback {
                Some(CaptureWriteback::AwaitingPublication) => {}
                Some(CaptureWriteback::Published {
                    receipt,
                    acknowledged: false,
                }) => return Ok(Some(receipt)),
                _ => return Ok(None),
            }
            let record = JobStore::query_connection(&tx, &value.request.key).await?;
            let receipt = match record {
                JobRecord::Full(job) if job.request != value.request => {
                    return Err(Error::Conflict);
                }
                JobRecord::Full(job) if job.published_files > 0 => {
                    match publication(&tx, &job, value.capture_replay.is_some()).await? {
                        PublicationFreeze::StillRunning => return Ok(None),
                        PublicationFreeze::DirectorySettled => None,
                        PublicationFreeze::SingleFile(receipt) => Some(receipt),
                    }
                }
                JobRecord::Full(job)
                    if job.state.is_terminal() || job.state == JobState::Paused =>
                {
                    None
                }
                JobRecord::Full(_) => return Ok(None),
                JobRecord::Compacting(done) | JobRecord::Compacted(done)
                    if done.request_digest == value.request.digest()?
                        && done.published_files == 0 =>
                {
                    None
                }
                _ => return Err(Error::Conflict),
            };
            // A stopped first attempt cannot acquire fresh capture input. Keep its
            // ordinary Start guard without leaving an empty job in the pending index.
            value.capture_writeback = Some(match &receipt {
                Some(receipt) => CaptureWriteback::Published {
                    receipt: receipt.clone(),
                    acknowledged: false,
                },
                None => CaptureWriteback::NoPublication,
            });
            save_binding(&tx, row, &value).await?;
            JobStore::release_details_in_transaction(&tx, &value.request.key).await?;
            Ok(receipt)
        }
        .await;
        store::finish(tx, result).await
    }

    /// Borrow the release transaction's lifecycle fence. An unacknowledged capture
    /// pins its original hash even after ingest compaction or a later Item version.
    pub async fn capture_retains_file_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        hash: &str,
    ) -> Result<bool> {
        binding_projection::check_hash(hash)?;
        Ok(binding::Entity::find()
            .filter(binding::Column::OriginalHash.eq(hash))
            .filter(binding::Column::ReleasePhase.eq(CaptureWriteback::PENDING))
            .one(tx)
            .await?
            .is_some())
    }

    pub async fn pending_capture_writebacks(
        &self,
        space: &ItemSpaceKey,
        after: &str,
        limit: u32,
    ) -> Result<CaptureWritebackPage> {
        if !after.is_empty() {
            store::uuid(after)?;
        }
        if !(1..=store::MAX_PAGE).contains(&limit) {
            return Err(Error::Invalid("invalid page size"));
        }
        let rows = binding::Entity::find()
            .filter(binding::Column::ReleasePhase.eq(CaptureWriteback::PENDING))
            .filter(binding::Column::CommandId.gt(after))
            .order_by_asc(binding::Column::CommandId)
            .limit(u64::from(limit))
            .all(&self.connection)
            .await?;
        let next = (rows.len() == limit as usize)
            .then(|| rows.last().expect("nonempty full page").command_id.clone());
        let mut entries = Vec::new();
        for row in rows {
            let value = binding_projection::decode(&row)?;
            if value.request.target_node != self.node_id {
                return Err(Error::Conflict);
            }
            if &value.request.space != space {
                continue;
            }
            let receipt = match value.capture_writeback {
                Some(CaptureWriteback::Published {
                    receipt,
                    acknowledged: false,
                }) => Some(receipt),
                Some(CaptureWriteback::AwaitingPublication) => {
                    self.freeze_capture_writeback(&row.command_id).await?
                }
                _ => return Err(Error::Schema),
            };
            if let Some(receipt) = receipt {
                entries.push((row.command_id, receipt));
            }
        }
        Ok(CaptureWritebackPage { entries, next })
    }

    /// The caller verifies the authenticated peer's full Ready proof. Recheck the
    /// frozen local publication before acknowledging, including on duplicate ACK.
    pub async fn acknowledge_capture_writeback(
        &self,
        space: &ItemSpaceKey,
        command_id: &str,
        expected: &FileReceipt,
    ) -> Result<()> {
        store::uuid(command_id)?;
        let tx = self.begin().await?;
        let result = async {
            let (row, mut value) = locked_binding(&tx, command_id).await?;
            let Some(CaptureWriteback::Published {
                receipt,
                acknowledged,
            }) = &mut value.capture_writeback
            else {
                return Err(Error::Conflict);
            };
            if &value.request.space != space
                || value.request.target_node != self.node_id
                || receipt != expected
            {
                return Err(Error::Conflict);
            }
            if !*acknowledged {
                *acknowledged = true;
                save_binding(&tx, row, &value).await?;
            }
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }
}

async fn locked_binding(
    tx: &DatabaseTransaction,
    command: &str,
) -> Result<(binding::Model, Binding)> {
    ManagementStore::lock(tx).await?;
    let row = binding::Entity::find_by_id(command.to_owned())
        .one(tx)
        .await?
        .ok_or(Error::NotFound)?;
    let value = binding_projection::decode(&row)?;
    Ok((row, value))
}

async fn save_binding(
    tx: &DatabaseTransaction,
    row: binding::Model,
    value: &Binding,
) -> Result<()> {
    let mut update = row.into();
    binding_projection::set(&mut update, value)?;
    update.update(tx).await?;
    Ok(())
}

enum PublicationFreeze {
    StillRunning,
    DirectorySettled,
    SingleFile(FileReceipt),
}

async fn publication(
    db: &impl ConnectionTrait,
    job: &weft_ingest::JobSnapshot,
    allow_replay: bool,
) -> Result<PublicationFreeze> {
    let key = &job.request.key;
    if job.attempt == 0 || (!allow_replay && job.attempt != 1) {
        return Err(Error::Conflict);
    }
    let root = job.root_target.as_deref().ok_or(Error::Schema)?;
    let target = JobStore::target_connection(db, key, root).await?;
    if target.source.directory {
        // Work-level directory captures expand child files under a directory root.
        // Wait for settlement before releasing job details; single-file writeback
        // receipts apply only to single-file root publications.
        if !job.state.is_terminal() && job.state != JobState::Paused {
            return Ok(PublicationFreeze::StillRunning);
        }
        let published = target.publication.ok_or(Error::Schema)?;
        if published.object.reference.publication_scope != job.request.publication_scope
            || published.object.file.is_some()
        {
            return Err(Error::Schema);
        }
        return Ok(PublicationFreeze::DirectorySettled);
    }
    if job.targets != 1 || job.published_files != 1 {
        return Err(Error::Conflict);
    }
    let published = target.publication.ok_or(Error::Schema)?;
    let object = published.object;
    let file = object.file.ok_or(Error::Schema)?;
    if object.reference.publication_scope != job.request.publication_scope
        || file.size != job.published_bytes
    {
        return Err(Error::Schema);
    }
    Ok(PublicationFreeze::SingleFile(FileReceipt {
        // An unchanged publication can lack an Item mutation. Its Job still has
        // a distinct command and its target retains the original object version.
        operation_id: published
            .item_receipt
            .map(|r| r.batch_id)
            .unwrap_or_else(|| key.command_id.clone()),
        canonical_item_id: object.item_id,
        file,
        catalog_revision: object.revision,
    }))
}
