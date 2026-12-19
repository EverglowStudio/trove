//! Typed progress on the existing native Library and its workspace-scoped Management owner.
use super::{LibraryError, LibraryJobPhase, LibraryJobProgress, LibraryJobTotalKind, TroveLibrary};
mod observation;
use super::metrics::Sink;
use futures::stream;
use observation::{Intent, Observation};
use rust_runtime::{
    BoxStream,
    actor::{self, Actor, ActorContext, ActorOwner, ActorRef, Handler, Message, TrySendError},
};
use rust_state::Store;
use std::{
    future::{Ready, ready},
    sync::Arc,
};
use tokio::sync::watch;
use trove_management::api::{JobProgress, TaskPhase, TaskTotalKind};
use weft_core::{CancellationToken, items::ItemSpaceKey, transport::Transport};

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

type Update = Result<LibraryJobProgress, LibraryError>;
type ProgressStream = BoxStream<'static, Update>;

pub(super) enum Access {
    Local(Arc<trove_management::Management>),
    Paired {
        client: Box<trove_management::api::ManagementServiceClient<Transport>>,
        backing: Arc<super::runtime::Backing>,
    },
}

enum Source {
    Local(trove_management::JobProgressStream),
    Paired {
        watch: Box<trove_host::browser_capture::PairedJobWatch>,
        backing: Arc<super::runtime::Backing>,
        space: ItemSpaceKey,
    },
}

impl Access {
    async fn open(self, command: &str, space: ItemSpaceKey) -> Result<Source, LibraryError> {
        match self {
            Self::Local(management) => management
                .watch_workspace_progress(command, &space)
                .await
                .map(Source::Local)
                .map_err(|error| match error {
                    trove_management::Error::NotFound => LibraryError::NotFound,
                    trove_management::Error::Invalid(_) => LibraryError::InvalidInput,
                    trove_management::Error::Closed => LibraryError::Closed,
                    _ => LibraryError::Storage,
                }),
            Self::Paired { client, backing } => {
                backing.verify_pairing_live(&space).await?;
                let request = trove_management::api::JobKey {
                    command_id: command.to_owned(),
                    workspace_id: Some(space.workspace_id.clone()),
                    ..Default::default()
                };
                trove_host::browser_capture::PairedJobWatch::open(&client, request)
                    .await
                    .map(|watch| Source::Paired {
                        watch: Box::new(watch),
                        backing,
                        space,
                    })
                    .map_err(Into::into)
            }
        }
    }
}

impl Source {
    async fn next(&mut self) -> Intent {
        let result = match self {
            Self::Local(source) => Ok(source.message().await),
            Self::Paired {
                watch,
                backing,
                space,
            } => {
                if let Err(err) = backing.verify_pairing_live(space).await {
                    Err(err)
                } else {
                    match watch.message().await.map_err(LibraryError::from) {
                        Ok(Some(job)) => match backing.verify_pairing_live(space).await {
                            Ok(()) => Ok(Some(job)),
                            Err(err) => Err(err),
                        },
                        other => other,
                    }
                }
            }
        };
        match result {
            Ok(Some(job)) => Intent::Progress(job.into()),
            Ok(None) => Intent::End,
            Err(error) => Intent::Failed(error),
        }
    }
}

struct Jobs {
    space: ItemSpaceKey,
    metrics: Sink,
}
impl Actor for Jobs {}

struct Subscribe {
    command: String,
    access: Access,
    updates: watch::Sender<Option<Update>>,
}
impl Message for Subscribe {
    type Reply = ();
}

impl Handler<Subscribe> for Jobs {
    type Future<'a> = Ready<()>;
    fn handle(&mut self, request: Subscribe, context: ActorContext) -> Self::Future<'_> {
        let space = self.space.clone();
        let metrics = self.metrics.clone();
        // Each task owns the entire subscription, including a pending open. It
        // never owns or cancels the underlying durable Management execution.
        let _ = context.spawn(move |owner| async move {
            let Subscribe {
                command,
                access,
                updates,
            } = request;
            let mut source = tokio::select! { biased;
                _ = owner.cancelled() => return Ok(()),
                _ = updates.closed() => return Ok(()),
                result = access.open(&command, space) => result,
            };
            let mut state = Store::new(Observation::new(command));
            while !state.state().ended {
                let intent = match &mut source {
                    Ok(source) => tokio::select! { biased;
                        _ = owner.cancelled() => Intent::Stop,
                        _ = updates.closed() => Intent::Stop,
                        message = source.next() => message,
                    },
                    Err(error) => Intent::Failed(*error),
                };
                let transition = state.send(intent);
                metrics.record_all(transition.metrics);
                if !transition.step.facts.is_empty() {
                    updates.send_replace(transition.view);
                }
            }
            Ok(())
        });
        ready(())
    }
}

pub(super) struct Observers {
    pub owner: ActorOwner,
    address: ActorRef<Jobs>,
}

impl Observers {
    pub fn new(space: ItemSpaceKey, metrics: Sink) -> Self {
        let (owner, address) =
            actor::start(Jobs { space, metrics }, super::LIBRARY_COMMAND_CAPACITY)
                .expect("the library command capacity is nonzero");
        Self { owner, address }
    }

    fn watch(
        &self,
        command: String,
        access: Result<Access, LibraryError>,
        stop: CancellationToken,
    ) -> ProgressStream {
        let (updates, receiver) = watch::channel(None);
        let accepted = access.and_then(|access| {
            self.address
                .try_send(Subscribe {
                    command,
                    access,
                    updates,
                })
                .map_err(|error| match error {
                    TrySendError::Full(_) => LibraryError::Busy,
                    TrySendError::Closed(_) => LibraryError::Closed,
                })
        });
        if let Err(error) = accepted {
            return Box::pin(stream::once(async move { Err(error) }));
        }
        Box::pin(stream::unfold(
            (receiver, stop),
            |(mut receiver, stop)| async move {
                tokio::select! { biased;
                    _ = stop.cancelled() => return None,
                    changed = receiver.changed() => changed.ok()?,
                }
                let value = receiver.borrow_and_update().clone()?;
                Some((value, (receiver, stop)))
            },
        ))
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
        self.inner.shared.jobs.watch(
            command_id,
            self.inner.job_access(Some(&management_token)),
            self.inner.shared.stop.clone(),
        )
    }

    /// Observe one job on this Library's local workspace. Closing the Library stops observation.
    pub fn watch_job_progress(
        &self,
        command_id: String,
    ) -> BoxStream<'static, Result<LibraryJobProgress, LibraryError>> {
        self.inner.shared.jobs.watch(
            command_id,
            self.inner.job_access(None),
            self.inner.shared.stop.clone(),
        )
    }
}
