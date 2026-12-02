use super::{Execution, Failure, ProjectionFailure, Result, storage, store};
use crate::{Error, api::Job};
use std::{collections::BTreeMap, collections::BTreeSet, time::Duration};
use trove_core::library::{
    Library,
    catalog::projection::{PublicationMetadata, PublishedFile},
};
use weft_ingest::jobs::{JobSnapshot, JobState, JobStore, TargetCheckpoint};

pub(super) struct Publications {
    view_source: Option<String>,
    // An immutable invalid envelope cannot prevent later, valid siblings being projected.
    invalid: BTreeMap<String, Error>,
}

impl Publications {
    pub(super) fn new(view_source: Option<String>) -> Self {
        Self {
            view_source,
            invalid: BTreeMap::new(),
        }
    }

    pub(super) async fn observe(
        &mut self,
        execution: &Execution,
        library: &Library,
        jobs: &JobStore,
        job: &JobSnapshot,
    ) -> std::result::Result<Job, Failure> {
        let mut progress = execution.progress();
        let mut published = 0;
        let mut retry = false;
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! { biased;
                result = execution.wait() => return result,
                _ = timer.tick(), if retry => {},
                value = progress.message() => {
                    let Some(value) = value else { return execution.wait().await };
                    if value.targets_done == published { continue }
                    published = value.targets_done;
                }
            }
            retry = matches!(
                self.drain(library, jobs, job).await,
                Err(ProjectionFailure::Retry(_))
            );
            timer.reset();
        }
    }

    pub(super) async fn drain(
        &mut self,
        library: &Library,
        jobs: &JobStore,
        job: &JobSnapshot,
    ) -> std::result::Result<(), ProjectionFailure> {
        let key = &job.request.key;
        let mut after = String::new();
        let mut retry = None;
        loop {
            let page = jobs
                .pending_projections(key, &after, store::MAX_PAGE)
                .await?;
            let full = page.len() == store::MAX_PAGE as usize;
            for target in page {
                after = target.key;
                if self.invalid.contains_key(&after) {
                    continue;
                }
                let receipt = target.publication.ok_or(Error::Schema)?;
                if !target.source.public_metadata.is_empty() {
                    tracing::trace!(target:"trove_management::runtime::scheduler",job_id=%key.command_id,target_key=%after,"checking pending publication");
                    let public = match PublicationMetadata::parse(&target.source.public_metadata) {
                        Ok(public) => public,
                        Err(error) => {
                            self.invalid.insert(
                                after.clone(),
                                super::super::subscriptions::catalog_error(error),
                            );
                            continue;
                        }
                    };
                    if let Err(error) = library
                        .catalog()
                        .project_metadata(
                            &job.request.plugin_id,
                            PublishedFile {
                                item_id: &receipt.object.item_id,
                                file: receipt.object.file.as_ref(),
                                first_published_at_ms: receipt.first_published_at_ms,
                                view_source: self.view_source.as_deref(),
                            },
                            &public,
                        )
                        .await
                    {
                        retry.get_or_insert_with(|| {
                            super::super::subscriptions::catalog_error(error)
                        });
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
        if retry.is_empty() {
            return Ok(result);
        }
    }
    let key = &job.request.key;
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
            if target.projected && target.publication.is_some() {
                if retry.contains(&target.source.id) {
                    result.fulfilled.insert(target.source.id);
                }
                continue;
            }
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
    if covered {
        result.checkpoint = earliest.map(|first| first.checkpoint);
    }
    Ok(result)
}
