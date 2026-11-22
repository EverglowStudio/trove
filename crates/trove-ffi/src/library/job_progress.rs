//! Typed progress on the existing native Library and its workspace-scoped Management owner.
use super::{LibraryError, TroveLibrary};
use futures::{TryStreamExt, stream};
use trove_management::api::{DurableJobState, JobProgress, TaskPhase, TaskState};
use uniffi::async_runtime::BoxStream;
use weft_ingest::{ProgressSnapshot, ProgressTotalKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryJobTotalKind {
    Unknown,
    Estimated,
    Exact,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryJobPhase {
    Queued,
    Discover,
    Resolve,
    Probe,
    SourceDownload,
    Remux,
    Transcode,
    Transfer,
    Verify,
    Seal,
    Publish,
    Cleanup,
    Done,
    Paused,
    Cancelled,
    Failed,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryJobProgress {
    pub command_id: String,
    pub sequence: u64,
    pub bytes_done_total: u64,
    pub bytes_retried: u64,
    pub bytes_total: Option<u64>,
    pub total_kind: LibraryJobTotalKind,
    pub targets_done: u64,
    pub targets_known: u64,
    pub targets_final: bool,
    pub restored: bool,
    pub percent: Option<u8>,
    pub phase: LibraryJobPhase,
}

impl LibraryJobProgress {
    fn from_delivery(job: JobProgress, transfer: Option<ProgressSnapshot>) -> Self {
        use LibraryJobPhase as Phase;
        let phase = match (
            job.state.as_known(),
            job.durable_state.and_then(|s| s.as_known()),
        ) {
            (Some(TaskState::Failed), _) | (_, Some(DurableJobState::Failed)) => Phase::Failed,
            (Some(TaskState::Cancelled), _) | (_, Some(DurableJobState::Cancelled)) => {
                Phase::Cancelled
            }
            (Some(TaskState::Paused), _) | (_, Some(DurableJobState::Paused)) => Phase::Paused,
            (Some(TaskState::Succeeded), _)
            | (Some(TaskState::Unobserved), Some(DurableJobState::Completed)) => Phase::Done,
            _ => match job.stage.as_option().and_then(|s| s.phase.as_known()) {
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
                _ => Phase::Queued,
            },
        };
        let snapshot = transfer.as_ref();
        Self {
            command_id: job.command_id,
            sequence: job.sequence,
            bytes_done_total: snapshot.map_or(0, |s| s.bytes_done_total),
            bytes_retried: snapshot.map_or(0, |s| s.bytes_retried),
            bytes_total: snapshot.and_then(|s| s.bytes_total),
            total_kind: match snapshot.map(|s| s.total_kind) {
                Some(ProgressTotalKind::Exact) => LibraryJobTotalKind::Exact,
                Some(ProgressTotalKind::Estimated) => LibraryJobTotalKind::Estimated,
                _ => LibraryJobTotalKind::Unknown,
            },
            targets_done: snapshot.map_or(0, |s| s.targets_done),
            targets_known: snapshot.map_or(0, |s| s.targets_known),
            targets_final: snapshot.is_some_and(|s| s.targets_final),
            restored: snapshot.is_some_and(|s| s.restored),
            percent: if phase == Phase::Done {
                Some(100)
            } else {
                snapshot.and_then(|s| s.percent).map(|p| p.min(99))
            },
            phase,
        }
    }
}

#[uniffi::export]
impl TroveLibrary {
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
                let (job, transfer) = tokio::select! {
                    biased;
                    _ = stop.cancelled() => return None,
                    value = stream.message_with_transfer() => value?,
                };
                Some((Ok(LibraryJobProgress::from_delivery(job, transfer)), (stream, stop)))
            }))
        }).try_flatten())
    }
}
