use super::{
    super::worker::{Held, clear_availability, file_refusal},
    *,
};
use crate::placement::retention::covers;
use std::sync::Arc;
use weft_core::{CancellationToken, files::FileStore};
use weft_file_cache::{CacheError, ExactEviction, FileCache};
use weft_ingest::jobs::{JobError, JobStore};
use weft_storage::{
    Store,
    items::{ItemContentKind, LocalFileStatus, publication::publication_edges_touching},
};

impl Management {
    /// The native peer consumer must validate a fresh response on its configured
    /// authenticated authority. This operation is never accepted by remote RPC.
    pub async fn apply_replica_reclamation(
        &self,
        authority: &str,
        workspace: &str,
        grant: Grant,
        cache: Arc<FileCache>,
        stop: CancellationToken,
    ) -> Result<Receipt> {
        grant.validate(authority, workspace)?;
        if authority == self.store.node_id {
            return Err(Error::Invalid(
                "replica reclamation requires a different authority",
            ));
        }
        let files = self
            .store
            .maintenance_owner()?
            .files()
            .map_err(|error| Error::Catalog(Arc::new(error)))?
            .store();
        Box::pin(
            self.store
                .reclaim_replica(&self.platform, files, grant, cache, stop),
        )
        .await
    }
}

impl ManagementStore {
    async fn reclaim_replica(
        &self,
        platform: &Store,
        files: FileStore,
        grant: Grant,
        cache: Arc<FileCache>,
        stop: CancellationToken,
    ) -> Result<Receipt> {
        let previous = self.current_replica(&self.connection, &grant).await?;
        let operation = self.eviction_id(&grant);
        let previous = if previous.cas.state == ReclamationState::Prepared && !stop.is_cancelled() {
            self.replay_replica_cache(&grant, cache.clone()).await?
        } else {
            previous
        };
        // A committed cache receipt can outlive its original process. Collect it
        // before acquiring CAS locks or evaluating permission to remove new data.
        acknowledge_eviction(cache.clone(), operation, previous.removed_cache_blocks).await;
        if previous.cas.state.settled() || stop.is_cancelled() {
            return Ok(previous);
        }
        let expected = grant.manifest();
        let token = stop.clone();
        let held =
            tokio::task::spawn_blocking(move || Held::open(&files, &expected, &token)).await?;
        let held = match held {
            Ok(held) => held,
            Err(_) if stop.is_cancelled() => return Ok(previous),
            Err(error) => return self.retain_replica(&grant, file_refusal(&error)).await,
        };
        let tx = self.begin().await?;
        let prepared = async {
            let mut receipt = self.current_replica(&tx, &grant).await?;
            if !receipt.cas.state.settled() {
                receipt.cas.reason = match held.valid_for(&receipt.cas) {
                    Ok(()) => Box::pin(self.replica_obligations(&tx, &grant)).await?.err(),
                    Err(reason) => Some(reason),
                };
                if receipt.cas.reason.is_none() {
                    receipt.cas.state = ReclamationState::Prepared;
                    receipt.cas.blob = held.blob.or(receipt.cas.blob);
                    receipt.cas.manifest = held.manifest.or(receipt.cas.manifest);
                }
                record(&tx, &receipt).await?;
            }
            Ok(receipt)
        }
        .await;
        let prepared = store::finish(tx, prepared).await?;
        if prepared.cas.state != ReclamationState::Prepared
            || prepared.cas.reason.is_some()
            || stop.is_cancelled()
        {
            return Ok(prepared);
        }
        let tx = self.begin().await?;
        let result =
            Box::pin(self.finish_replica(&tx, platform, &grant, &held, cache.clone(), stop)).await;
        let result = store::finish(tx, result).await;
        drop(held);
        let receipt = result?;
        if receipt.removed_cache_blocks > previous.removed_cache_blocks {
            #[cfg(test)]
            interrupt_at("after_commit");
            acknowledge_eviction(cache, operation, receipt.removed_cache_blocks).await;
        }
        if receipt.cas.state.settled() {
            self.notify_storage_changed().await?;
        }
        Ok(receipt)
    }

    async fn replay_replica_cache(&self, grant: &Grant, cache: Arc<FileCache>) -> Result<Receipt> {
        let tx = self.begin().await?;
        let result = async {
            let mut receipt = self.current_replica(&tx, grant).await?;
            if receipt.cas.state != ReclamationState::Prepared {
                return Ok(receipt);
            }
            let manifest = grant.manifest();
            let operation = self.eviction_id(grant);
            let committed_blocks = receipt.removed_cache_blocks;
            let retired = tokio::task::spawn_blocking(move || {
                cache.replay_exact(&manifest, operation, committed_blocks)
            })
            .await?
            .map_err(|error| match error {
                CacheError::Busy => Error::Capacity,
                CacheError::Closed => Error::Closed,
                CacheError::Io(source) => Error::Io(source),
                _ => Error::Evidence("cache eviction receipt could not be verified"),
            })?;
            if let Some(eviction) = retired {
                receipt.record_cache_eviction(eviction);
                record(&tx, &receipt).await?;
            }
            Ok(receipt)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn finish_replica(
        &self,
        tx: &DatabaseTransaction,
        platform: &Store,
        grant: &Grant,
        held: &Held,
        cache: Arc<FileCache>,
        stop: CancellationToken,
    ) -> Result<Receipt> {
        let mut receipt = self.current_replica(tx, grant).await?;
        if stop.is_cancelled() || receipt.cas.state.settled() {
            return Ok(receipt);
        }
        let local = match Box::pin(self.replica_obligations(tx, grant)).await? {
            Ok(local) => local,
            Err(reason) => {
                receipt.cas.reason = Some(reason);
                record(tx, &receipt).await?;
                return Ok(receipt);
            }
        };
        let expected = grant.manifest();
        if stop.is_cancelled() {
            return Ok(receipt);
        }
        receipt.cas.reason = None;
        let operation = self.eviction_id(grant);
        let committed_blocks = receipt.removed_cache_blocks;
        let evicted = tokio::task::spawn_blocking(move || {
            cache.evict_exact(&expected, operation, committed_blocks, 32)
        })
        .await?;
        match evicted {
            Ok(value) => {
                #[cfg(test)]
                if value.blocks != 0 {
                    interrupt_at("before_commit");
                }
                receipt.record_cache_eviction(value);
                if !value.more {
                    let (removed, missing) = held.finish(stop).await?;
                    if missing {
                        clear_availability(platform, tx, &local, &grant.manifest()).await?;
                    }
                    match removed {
                        Ok(_) => {
                            receipt.cas.state = if receipt.cas.blob.is_some() {
                                ReclamationState::Released
                            } else {
                                ReclamationState::AlreadyAbsent
                            };
                            receipt.cas.settled_at_ms = Some(now_ms()?);
                        }
                        Err(error) => receipt.cas.reason = Some(file_refusal(&error)),
                    }
                }
            }
            Err(CacheError::Busy) => receipt.cas.reason = Some(RetainedBecause::Busy),
            Err(_) => receipt.cas.reason = Some(RetainedBecause::Storage),
        }
        record(tx, &receipt).await?;
        Ok(receipt)
    }

    fn eviction_id(&self, grant: &Grant) -> [u8; 32] {
        let mut key = blake3::Hasher::new_derive_key("Trove replica cache eviction");
        for field in [&self.node_id, &grant.authority, &grant.trash_id] {
            key.update(&(field.len() as u64).to_le_bytes());
            key.update(field.as_bytes());
        }
        *key.finalize().as_bytes()
    }

    async fn current_replica(&self, db: &impl ConnectionTrait, grant: &Grant) -> Result<Receipt> {
        let receipt = read(db, &grant.authority, &grant.trash_id)
            .await?
            .unwrap_or_else(|| grant.new_receipt(&self.node_id));
        grant.confirm(&receipt, &self.node_id)?;
        Ok(receipt)
    }

    async fn retain_replica(&self, grant: &Grant, reason: RetainedBecause) -> Result<Receipt> {
        let tx = self.begin().await?;
        let result = async {
            let mut receipt = self.current_replica(&tx, grant).await?;
            if !receipt.cas.state.settled() {
                receipt.cas.reason = Some(reason);
                record(&tx, &receipt).await?;
            }
            Ok(receipt)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn replica_obligations(
        &self,
        tx: &DatabaseTransaction,
        grant: &Grant,
    ) -> Result<std::result::Result<Vec<(ItemSpaceKey, String)>, RetainedBecause>> {
        use RetainedBecause as Keep;
        let space = TrashScope::library_owner(&grant.workspace)?.space();
        let version = publication_state(tx, &space)
            .await
            .map_err(item_error)?
            .applied_version;
        if !covers(&version, &grant.required_version) {
            return Ok(Err(Keep::CoverageUnknown));
        }
        if let Some(reason) = self.node_retains(tx, &grant.manifest()).await? {
            return Ok(Err(reason));
        }
        let items =
            match Store::item_file_obligations_in_transaction(tx, &grant.file.hash, BOUND).await {
                Ok(items) => items,
                Err(ItemError::Capacity) => return Ok(Err(Keep::CoverageUnknown)),
                Err(error) => return Err(item_error(error)),
            };
        for reference in &items.items {
            let summary = &reference.item.summary;
            let proof = grant
                .files
                .iter()
                .find(|file| file.id == summary.id && summary.file.as_ref() == Some(&file.file));
            let Some(proof) = proof.filter(|_| {
                reference.space == space && summary.alive && summary.kind == ItemContentKind::File
            }) else {
                return Ok(Err(Keep::OtherReference));
            };
            let edges =
                match publication_edges_touching(tx, &space, &proof.id, MAX_ITEM_MUTATIONS as u32)
                    .await
                {
                    Ok(edges) => edges
                        .into_iter()
                        .filter(|edge| !is_derived_index_edge(edge, &proof.id))
                        .collect::<Vec<_>>(),
                    Err(ItemError::Capacity) => return Ok(Err(Keep::CoverageUnknown)),
                    Err(error) => return Err(item_error(error)),
                };
            if edges.len() != proof.edges.len() {
                return Ok(Err(Keep::OtherReference));
            }
            for edge in edges {
                if edge.visible || !proof.edges.contains(&edge_digest(edge)?) {
                    return Ok(Err(Keep::OtherReference));
                }
            }
        }
        let mut local = Vec::new();
        for reference in items.local {
            if reference.local.selected {
                return Ok(Err(Keep::Selected));
            }
            if matches!(
                reference.local.status,
                LocalFileStatus::Downloading | LocalFileStatus::Failed
            ) {
                return Ok(Err(Keep::UnfinishedWork));
            }
            if !items.items.iter().any(|item| {
                item.space == reference.space && item.item.summary.id == reference.local.item_id
            }) {
                return Ok(Err(Keep::OtherReference));
            }
            if reference.local.status != LocalFileStatus::Missing {
                local.push((reference.space, reference.local.item_id));
            }
        }
        match JobStore::file_obligations_in_transaction(tx, &grant.file.hash, BOUND).await {
            Ok(jobs)
                if jobs.unresolved_jobs.is_empty()
                    && jobs.targets.is_empty()
                    && jobs.publications.is_empty() =>
            {
                Ok(Ok(local))
            }
            Ok(_) => Ok(Err(Keep::UnfinishedWork)),
            Err(JobError::Capacity) => Ok(Err(Keep::CoverageUnknown)),
            Err(error) => Err(error.into()),
        }
    }
}

impl Receipt {
    fn record_cache_eviction(&mut self, value: ExactEviction) {
        self.removed_cache_blocks += u64::from(value.blocks);
        self.removed_cache_bytes += value.bytes;
        self.cache_allocated_bytes += value.allocated_bytes;
        self.externally_linked_cache_blocks += u64::from(value.externally_linked_blocks);
        self.externally_linked_cache_bytes += value.externally_linked_bytes;
    }
}

async fn acknowledge_eviction(cache: Arc<FileCache>, operation: [u8; 32], blocks: u64) {
    if blocks != 0 {
        let result =
            tokio::task::spawn_blocking(move || cache.acknowledge_exact(operation, blocks)).await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!(target: "trove::maintenance", "cache eviction receipt cleanup will retry");
        }
    }
}

#[cfg(test)]
fn interrupt_at(phase: &str) {
    use rustix::process::{Signal, getpid, kill_process};
    if std::env::var("TROVE_TEST_REPLICA_CACHE_INTERRUPT").as_deref() == Ok(phase) {
        kill_process(getpid(), Signal::KILL).unwrap();
        unreachable!("SIGKILL must terminate the isolated worker");
    }
}
