//! A frozen subscription binding authorizes work on its NAS job. Discovery,
//! placement, files and completion share the ordinary Weft job tables.
use super::*;
use serde::{Deserialize, Serialize};
use weft_ingest::jobs::{
    self, DiscoveryPage, FailureKind, FileDelivery, JobClaim, JobError, JobLeaseProof, JobStore,
    MAX_PAGE, PublicationReceipt, SourceTarget, SubmitJob,
};

pub const LEASE_MS: u32 = 30_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PullWork {
    Root,
    Directory {
        target: SourceTarget,
        cursor: Vec<u8>,
        root: bool,
    },
    File {
        target: SourceTarget,
        parent_item_id: Option<String>,
        name: String,
    },
    Complete,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PullUpdate {
    Root(SourceTarget),
    Page {
        directory: String,
        cursor: Vec<u8>,
        next_cursor: Vec<u8>,
        targets: Vec<SourceTarget>,
        candidate_checkpoint: Vec<u8>,
        confirmed_skips: u64,
    },
    Resolved(SourceTarget),
    Failed(FailureKind),
}

impl Management {
    pub async fn claim_subscription_pull(
        &self,
        node: &str,
        workspace: &str,
    ) -> Result<Option<(String, Start, JobClaim)>> {
        let mut after = String::new();
        loop {
            if self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let page = self
                .store
                .pull_subscription_assignments(node, &after, MAX_PAGE)
                .await?;
            let full_page = page.len() == MAX_PAGE as usize;
            for assignment in page {
                let request = &assignment.request;
                after.clone_from(&request.key.command_id);
                if request.space.workspace_id != workspace
                    || request.space.app_id != "trove"
                    || request.target_node != self.store.node_id
                {
                    continue;
                }
                let jobs = self.ingest.jobs();
                let (record, _, inspected) = jobs.query_for_claim(&request.key).await?;
                let JobRecord::Full(snapshot) = record else {
                    continue;
                };
                if snapshot.paused_by_user || snapshot.state.is_terminal() {
                    continue;
                }
                match jobs
                    .claim_inspected(inspected, &request.target_node, node, LEASE_MS)
                    .await
                {
                    Ok(claim) => {
                        return Ok(Some((assignment.subscription_id, assignment.start, claim)));
                    }
                    Err(JobError::LeaseLost) => continue,
                    Err(error) => return Err(error.into()),
                }
            }
            if !full_page {
                return Ok(None);
            }
        }
    }

    /// This lookup also authorizes ACK replay after job compaction. The
    /// execution node belongs to the original binding even after reassignment.
    pub async fn pull_request(
        &self,
        node: &str,
        workspace: &str,
        proof: &JobLeaseProof,
    ) -> Result<SubmitJob> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let bound = self
            .store
            .pull_subscription_assignment(node, &proof.key.command_id)
            .await?;
        let request = bound.request;
        if request.key != proof.key
            || request.space.app_id != "trove"
            || request.space.workspace_id != workspace
            || request.target_node != self.store.node_id
        {
            return Err(Error::Conflict);
        }
        Ok(request)
    }

    pub async fn heartbeat_subscription_pull(&self, proof: &JobLeaseProof) -> Result<()> {
        let jobs = self.ingest.jobs();
        let claim = jobs.bind_lease(proof).await?;
        jobs.heartbeat(&claim, LEASE_MS).await?;
        Ok(())
    }

    pub async fn next_subscription_pull_work(&self, proof: &JobLeaseProof) -> Result<PullWork> {
        let jobs = self.ingest.jobs();
        let claim = jobs.bind_lease(proof).await?;
        let Some(root) = claim.snapshot().root_target.as_ref() else {
            return Ok(PullWork::Root);
        };
        if let Some(file) = jobs.pending_files(&proof.key, "", 1).await?.pop() {
            return Ok(PullWork::File {
                target: file.source,
                parent_item_id: file.parent_item_id,
                name: file.name,
            });
        }
        if let Some(directory) = jobs.next_directory(&proof.key).await? {
            if directory.item_id.is_none() {
                jobs.pin_publication(&claim, &directory.key).await?;
                jobs.prepare(&claim, &directory.key, None).await?;
                jobs::publish_job_target(&self.platform, &claim, &directory.key).await?;
            }
            return Ok(PullWork::Directory {
                root: directory.key == *root,
                target: directory.source,
                cursor: directory.cursor,
            });
        }
        Ok(PullWork::Complete)
    }

    pub async fn record_subscription_pull(
        &self,
        proof: &JobLeaseProof,
        update: PullUpdate,
    ) -> Result<()> {
        let jobs: &JobStore = self.ingest.jobs();
        let claim = jobs.bind_lease(proof).await?;
        match update {
            PullUpdate::Root(source) => {
                jobs.record_root(&claim, source).await?;
            }
            PullUpdate::Page {
                directory,
                cursor,
                next_cursor,
                targets,
                candidate_checkpoint,
                confirmed_skips,
            } => {
                jobs.record_page(
                    &claim,
                    &directory,
                    &cursor,
                    DiscoveryPage {
                        targets: &targets,
                        next_cursor: &next_cursor,
                        candidate_checkpoint: &candidate_checkpoint,
                        confirmed_skips,
                    },
                )
                .await?;
            }
            PullUpdate::Resolved(source) => {
                jobs.resolved(&claim, &source.key(), source).await?;
            }
            PullUpdate::Failed(kind) => {
                jobs.fail(
                    &claim,
                    jobs::JobFailure {
                        kind,
                        operation: "subscription_pull".into(),
                        detail: String::new(),
                    },
                )
                .await?;
                self.wake_subscription_scheduler();
            }
        }
        Ok(())
    }

    /// Only a compacting or compacted job can use its immutable delivery receipt
    /// before cold I/O. These states cannot acquire another lease or publish a new file.
    pub async fn admit_pull_download(
        &self,
        proof: &JobLeaseProof,
        file: &FileDelivery,
        file_use: &weft_core::files::FileUse,
    ) -> Result<Option<PublicationReceipt>> {
        let jobs = self.ingest.jobs();
        let mut lease_lost = false;
        loop {
            let target = match jobs.target(&proof.key, &file.target_key).await {
                Ok(target) => target,
                Err(JobError::NotFound) => {
                    return match jobs.query(&proof.key).await? {
                        JobRecord::Full(_) => Err(Error::NotFound),
                        JobRecord::Compacting(_) | JobRecord::Compacted(_) => self
                            .publish_subscription_pull(proof, file, file_use)
                            .await
                            .map(Some),
                    };
                }
                Err(error) => return Err(error.into()),
            };
            if target.source.directory
                || target.source.version != file.source_version
                || target.parent_item_id != file.parent_item_id
                || target.name != file.name
                || target.source.size.is_some_and(|n| n != file.file.size)
            {
                return Err(Error::Conflict);
            }
            if let Some(receipt) = target.publication {
                if receipt.object.file.as_ref() != Some(&file.file) {
                    return Err(Error::Conflict);
                }
                return Ok(None);
            }
            if lease_lost {
                return Err(JobError::LeaseLost.into());
            }
            match jobs.bind_lease(proof).await {
                Ok(_) => return Ok(None),
                // Publication or compaction can race the lease check. Read its outcome once.
                Err(JobError::LeaseLost) => lease_lost = true,
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub async fn publish_subscription_pull(
        &self,
        proof: &JobLeaseProof,
        delivery: &FileDelivery,
        _use: &weft_core::files::FileUse,
    ) -> Result<PublicationReceipt> {
        Ok(jobs::publish_delivered_file(&self.platform, proof, delivery).await?)
    }

    pub async fn complete_subscription_pull(&self, proof: &JobLeaseProof) -> Result<()> {
        let jobs = self.ingest.jobs();
        let claim = jobs.bind_lease(proof).await?;
        while let Some(edge) = jobs.next_placement(&proof.key).await? {
            jobs::publish_job_placement(
                &self.platform,
                &claim,
                &edge.parent_item_id,
                &edge.target_key,
            )
            .await?;
        }
        jobs.complete(&claim).await?;
        self.wake_subscription_scheduler();
        Ok(())
    }
}

pub fn rpc_error(error: Error) -> connectrpc::ConnectError {
    connectrpc::ConnectError::new(error.code(), "subscription pull operation failed")
}
