use super::{ProjectionFailure, Result, storage, store};
use crate::{Error, JobProgressStream};
use std::{collections::BTreeMap, collections::BTreeSet, time::Duration};
use trove_core::library::{
    Library,
    catalog::projection::{PublicationMetadata, PublishedFile},
    views::ProviderViewSpec,
};
use weft_ingest::jobs::{JobRecord, JobSnapshot, JobState, JobStore, SubmitJob, TargetCheckpoint};

pub(in crate::runtime) struct Publications {
    management: crate::ManagementStore,
    platform: std::sync::Arc<weft_storage::Store>,
    view: Option<ProviderViewSpec>,
    local_collection: Option<String>,
    initialized: bool,
    // An immutable invalid envelope cannot prevent later, valid siblings being projected.
    invalid: BTreeMap<String, Error>,
}

impl Publications {
    pub(in crate::runtime) fn new(
        store: &crate::ManagementStore,
        platform: &std::sync::Arc<weft_storage::Store>,
        view: Option<ProviderViewSpec>,
    ) -> Self {
        Self {
            management: store.clone(),
            platform: platform.clone(),
            view,
            local_collection: None,
            initialized: false,
            invalid: BTreeMap::new(),
        }
    }

    pub(in crate::runtime) async fn observe<T>(
        &mut self,
        mut progress: JobProgressStream,
        complete: impl Future<Output = T>,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
    ) -> T {
        tokio::pin!(complete);
        let mut published = 0;
        let mut retry = false;
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! { biased;
                result = &mut complete => return result,
                _ = timer.tick(), if retry => {},
                value = progress.message() => {
                    let Some(value) = value else { return complete.await };
                    if value.targets_done == published { continue }
                    published = value.targets_done;
                }
            }
            // Drive `self.drain` concurrently with `complete` so `complete` is
            // never starved while holding a SQLite connection (max_connections = 1)
            // when `self.drain` waits on the same pool. Dropping an in-flight
            // `drain` when `complete` finishes is safe because callers always run
            // a final authoritative `drain` after `observe` returns, and catalog
            // projections + `mark_projected` are idempotent.
            tokio::select! { biased;
                result = &mut complete => return result,
                outcome = self.drain(library, jobs, request) => {
                    retry = matches!(outcome, Err(ProjectionFailure::Retry(_)));
                }
            }
            timer.reset();
        }
    }

    pub(in crate::runtime) async fn drain(
        &mut self,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
    ) -> std::result::Result<(), ProjectionFailure> {
        let key = &request.key;
        let catalog = library.catalog();
        let mut after = String::new();
        let mut retry = None;
        loop {
            let page = jobs
                .pending_projections(key, &after, store::MAX_PAGE)
                .await?;
            if !page.is_empty() && !self.initialized {
                if request.plugin_id == "weft.local-import" {
                    let JobRecord::Full(job) = jobs.query(key).await? else {
                        return Err(Error::Schema.into());
                    };
                    let root = jobs
                        .target(key, job.root_target.as_deref().ok_or(Error::Schema)?)
                        .await?;
                    self.local_collection = root.source.directory.then_some(root.source.name);
                }
                catalog
                    .initialize()
                    .await
                    .map_err(super::super::subscriptions::catalog_error)?;
                self.initialized = true;
            }
            let full = page.len() == store::MAX_PAGE as usize;
            for target in page {
                after = target.key;
                if self.invalid.contains_key(&after) {
                    continue;
                }
                tracing::trace!(target:"trove_management::runtime::scheduler",job_id=%key.command_id,target_key=%after,"checking pending publication");
                let receipt = target.publication.ok_or(Error::Schema)?;
                let file = receipt.object.file.as_ref().ok_or(Error::Schema)?;
                let public = match PublicationMetadata::from_target(
                    &request.plugin_id,
                    &target.source.id,
                    &target.source.name,
                    file,
                    self.local_collection.as_deref(),
                    &target.source.public_metadata,
                ) {
                    Ok(public) => public,
                    Err(error) => {
                        self.invalid.insert(
                            after.clone(),
                            super::super::subscriptions::catalog_error(error),
                        );
                        continue;
                    }
                };
                let published = PublishedFile {
                    item_id: &receipt.object.item_id,
                    file: Some(file),
                    first_published_at_ms: receipt.first_published_at_ms,
                    reimported_at_ms: if request.incremental.is_none() {
                        receipt.replaced_at_ms
                    } else {
                        None
                    },
                    view: self.view.as_ref(),
                };
                let result = if request.incremental.is_some() {
                    self.management
                        .project_subscribed_member(
                            &self.platform,
                            library,
                            &request.plugin_id,
                            published,
                            &public,
                        )
                        .await
                } else {
                    catalog
                        .project_metadata(&request.plugin_id, published, &public)
                        .await
                        .map_err(super::super::subscriptions::catalog_error)
                };
                if let Err(error) = result {
                    let superseded = error.code() == connectrpc::ErrorCode::Aborted
                        && jobs
                            .publication_object(&receipt.object.reference)
                            .await?
                            .is_some_and(|current| {
                                current.item_id == receipt.object.item_id
                                    && current.revision > receipt.object.revision
                            });
                    if !superseded {
                        retry.get_or_insert(error);
                        continue;
                    }
                }
                if let Err(error) = jobs.mark_projected(key, &after).await {
                    retry.get_or_insert_with(|| error.into());
                }
            }
            if !full {
                break;
            }
        }
        if let Some(error) = retry {
            return Err(ProjectionFailure::Retry(error));
        }
        if let Some(error) = self.invalid.values().next() {
            return Err(ProjectionFailure::InvalidEnvelope(error.clone()));
        }
        Ok(())
    }
}

pub(super) async fn settle(
    jobs: &JobStore,
    job: &JobSnapshot,
    retry: &BTreeSet<String>,
    ordinary: bool,
) -> Result<storage::FileSettlement> {
    let mut result = storage::FileSettlement::default();
    let completed = job.state == JobState::Completed;
    if completed {
        result.checkpoint = job.candidate_checkpoint.clone();
    }
    let key = &job.request.key;
    let pending_empty = completed && jobs.pending_projections(key, "", 1).await?.is_empty();
    let mut all_expected_published_and_projected = pending_empty;
    // A cursor only resumes discovery. Only the provider's root boundary can cover a hole.
    let root_file_parent = if !completed
        && ordinary
        && job.placements == 0
        && job
            .candidate_checkpoint
            .as_ref()
            .is_some_and(|v| !v.is_empty())
        && let Some(root) = &job.root_target
    {
        let root = jobs.target(key, root).await?;
        root.item_id
            .filter(|_| root.source.directory && root.enumerated)
    } else {
        None
    };
    let mut covered = root_file_parent.is_some();
    let mut earliest: Option<TargetCheckpoint> = None;
    let mut after = String::new();
    loop {
        let page = jobs.targets(key, &after, store::MAX_PAGE).await?;
        let full = page.len() == store::MAX_PAGE as usize;
        for target in page {
            after = target.key;
            if target.source.directory {
                covered &= Some(&after) == job.root_target.as_ref();
                continue;
            }
            covered &= target.parent_item_id == root_file_parent;
            if target.excluded || (target.projected && target.publication.is_some()) {
                if target.failure.is_some() {
                    all_expected_published_and_projected = false;
                }
                if retry.contains(&target.source.id) {
                    result.fulfilled.insert(target.source.id);
                }
                continue;
            }
            all_expected_published_and_projected = false;
            if target.failure.is_some() {
                result.failed.insert(target.source.id);
            }
            if covered {
                match target.checkpoint_before {
                    None => covered = false,
                    Some(boundary)
                        if earliest
                            .as_ref()
                            .is_none_or(|first| boundary.position < first.position) =>
                    {
                        earliest = Some(boundary);
                    }
                    Some(boundary)
                        if earliest.as_ref().is_some_and(|first| {
                            first.position == boundary.position
                                && first.checkpoint != boundary.checkpoint
                        }) =>
                    {
                        covered = false;
                    }
                    Some(_) => {}
                }
            }
        }
        if !full {
            break;
        }
    }
    result.all_expected_published_and_projected = all_expected_published_and_projected;
    if covered {
        result.checkpoint = earliest.map(|first| first.checkpoint);
    }
    Ok(result)
}
