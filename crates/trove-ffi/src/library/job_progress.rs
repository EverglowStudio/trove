//! Typed progress on the existing native Library and its workspace-scoped Management owner.
use super::{LibraryError, LibraryJobPhase, LibraryJobProgress, LibraryJobTotalKind, TroveLibrary};
use futures::{TryStreamExt, stream};
use trove_management::api::{JobProgress, TaskPhase, TaskTotalKind};
use uniffi::async_runtime::BoxStream;

impl From<JobProgress> for LibraryJobProgress {
    fn from(job: JobProgress) -> Self {
        use LibraryJobPhase as Phase;
        let phase = match job.phase.as_known() {
            Some(TaskPhase::Discover) => Phase::Discover,
            Some(TaskPhase::Resolve) => Phase::Resolve,
            Some(TaskPhase::Probe) => Phase::Probe,
            Some(TaskPhase::SourceDownload) => Phase::SourceDownload,
            Some(TaskPhase::Remux) => Phase::Remux,
            Some(TaskPhase::Transcode) => Phase::Transcode,
            Some(TaskPhase::Transfer) => Phase::Transfer,
            Some(TaskPhase::Verify) => Phase::Verify,
            Some(TaskPhase::Seal) => Phase::Seal,
            Some(TaskPhase::Publish) => Phase::Publish,
            Some(TaskPhase::Cleanup) => Phase::Cleanup,
            Some(TaskPhase::Done) => Phase::Done,
            Some(TaskPhase::Paused) => Phase::Paused,
            Some(TaskPhase::Cancelled) => Phase::Cancelled,
            Some(TaskPhase::Failed) => Phase::Failed,
            _ => Phase::Queued,
        };
        Self {
            command_id: job.command_id,
            sequence: job.sequence,
            bytes_done_total: job.bytes_done_total,
            bytes_retried: job.bytes_retried,
            bytes_total: job.bytes_total,
            total_kind: match job.total_kind.as_known() {
                Some(TaskTotalKind::Exact) => LibraryJobTotalKind::Exact,
                Some(TaskTotalKind::Estimated) => LibraryJobTotalKind::Estimated,
                _ => LibraryJobTotalKind::Unknown,
            },
            targets_done: job.targets_done,
            targets_known: job.targets_known,
            targets_final: job.targets_final,
            restored: job.restored,
            percent: job.percent.and_then(|p| u8::try_from(p).ok()),
            phase,
        }
    }
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveLibrary {
    /// Observe one job on this paired Library with explicit NAS Management authority.
    pub fn watch_paired_job_progress(
        &self,
        command_id: String,
        management_token: String,
    ) -> BoxStream<'static, Result<LibraryJobProgress, LibraryError>> {
        let connection = self.inner.paired_job_observer(&management_token);
        Box::pin(stream::once(async move {
            let (client, space, stop) = connection?;
            let request = trove_management::api::JobKey {
                command_id, workspace_id: Some(space.workspace_id), ..Default::default()
            };
            let stream = tokio::select! { biased;
                _ = stop.cancelled() => return Err(LibraryError::Closed),
                result = trove_host::browser_capture::PairedJobWatch::open(&client, request) => result.map_err(LibraryError::from)?,
            };
            Ok(stream::try_unfold((stream, stop), |(mut stream, stop)| async move {
                let message = tokio::select! { biased;
                    _ = stop.cancelled() => return Ok(None),
                    update = stream.message() => update.map_err(LibraryError::from)?,
                };
                let Some(message) = message else { return Ok(None) };
                Ok(Some((LibraryJobProgress::from(message), (stream, stop))))
            }))
        }).try_flatten())
    }

    /// Observe one job on this Library's local workspace. Closing the Library stops observation.
    pub fn watch_job_progress(
        &self,
        command_id: String,
    ) -> BoxStream<'static, Result<LibraryJobProgress, LibraryError>> {
        let connection = self.inner.local_job_observer();
        Box::pin(stream::once(async move {
            let (management, space, stop) = connection?;
            let stream = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(LibraryError::Closed),
                result = management.watch_workspace_progress(&command_id, &space) => result.map_err(|error| match error {
                    trove_management::Error::NotFound => LibraryError::NotFound,
                    trove_management::Error::Invalid(_) => LibraryError::InvalidInput,
                    trove_management::Error::Closed => LibraryError::Closed,
                    _ => LibraryError::Storage,
                })?,
            };
            Ok(stream::unfold((stream, stop), |(mut stream, stop)| async move {
                let job = tokio::select! {
                    biased;
                    _ = stop.cancelled() => return None,
                    value = stream.message() => value?,
                };
                Some((Ok(LibraryJobProgress::from(job)), (stream, stop)))
            }))
        }).try_flatten())
    }
}
