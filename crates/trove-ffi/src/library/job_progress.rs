//! Typed progress on the existing native Library and its workspace-scoped Management owner.
use super::{LibraryError, LibraryJobPhase, LibraryJobProgress, LibraryJobTotalKind, TroveLibrary};
mod observation;
mod shared;
use super::metrics::Sink;
use futures::{StreamExt, stream};
use observation::{Fact, Frame, Intent, Observation};
use rust_runtime::{
    BoxStream,
    actor::{self, Actor, ActorContext, ActorOwner, ActorRef, Handler, Message, TrySendError},
};
use rust_state::{Hub, Input};
use shared::{Reader, Scope, Sources, Updates};
use std::{
    future::{Ready, ready},
    sync::Arc,
};
use trove_management::api::{JobProgress, TaskPhase, TaskTotalKind};
use weft_core::{items::ItemSpaceKey, transport::Transport};

impl From<JobProgress> for LibraryJobProgress {
    fn from(job: JobProgress) -> Self {
        Self::from(&job)
    }
}

impl From<&JobProgress> for LibraryJobProgress {
    fn from(job: &JobProgress) -> Self {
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
            command_id: job.command_id.clone(),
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
    async fn next(&mut self) -> Result<Option<JobProgress>, LibraryError> {
        match self {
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
    updates: Updates,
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
            let mut hub = Hub::new(Observation::default());
            let open =
                super::metrics::apply(&mut hub, Input::Send(Intent::Watch(command)), &metrics);
            let [Fact::Observe(subscription)] = open.step.facts.as_slice() else {
                return Ok(());
            };
            let mut source = tokio::select! { biased;
                _ = owner.cancelled() => return Ok(()),
                _ = updates.activity.closed() => return Ok(()),
                result = access.open(&subscription.key, space) => result,
            };
            while hub.state().watching(subscription) {
                let next = match &mut source {
                    Ok(source) => tokio::select! { biased;
                        _ = owner.cancelled() => None,
                        _ = updates.activity.closed() => None,
                        message = source.next() => Some(message),
                    },
                    Err(error) => Some(Err(*error)),
                };
                publish(&mut hub, subscription, next, &metrics, &updates);
            }
            Ok(())
        });
        ready(())
    }
}

fn publish(
    hub: &mut Hub<Observation>,
    subscription: &rust_state::Subscription<String>,
    next: Option<Result<Option<JobProgress>, LibraryError>>,
    metrics: &Sink,
    updates: &Updates,
) {
    let (frame, raw) = match next {
        Some(Ok(Some(job))) => (
            Frame::Progress((&job).into(), (&job).into()),
            Some(Arc::new(job)),
        ),
        Some(Ok(None)) => (Frame::End, None),
        Some(Err(error)) => (Frame::Failed(error), None),
        None => (Frame::Stop, None),
    };
    let transition = super::metrics::apply(
        hub,
        Input::Send(Intent::Receive(subscription.clone(), frame)),
        metrics,
    );
    for fact in transition.step.facts {
        match fact {
            Fact::Publish | Fact::RefreshLifecycle => {
                if let Some(job) = &raw {
                    updates.activity.send_replace(Some(Ok(job.clone())));
                }
                if fact == Fact::Publish {
                    updates.progress.send_replace(transition.view.clone());
                }
            }
            Fact::Failed => {
                if let Some(Err(error)) = transition.view.as_ref() {
                    updates.activity.send_replace(Some(Err(*error)));
                    updates.progress.send_replace(Some(Err(*error)));
                }
            }
            Fact::Observe(_) => unreachable!("a source message cannot open an observation"),
        }
    }
}

pub(super) struct Observers {
    pub owner: ActorOwner,
    address: ActorRef<Jobs>,
    sources: Sources,
}

impl Observers {
    pub fn new(space: ItemSpaceKey, metrics: Sink) -> Self {
        let (owner, address) =
            actor::start(Jobs { space, metrics }, super::LIBRARY_COMMAND_CAPACITY)
                .expect("the library command capacity is nonzero");
        Self {
            owner,
            address,
            sources: Sources::default(),
        }
    }

    fn watch(
        &self,
        scope: Scope,
        node: Option<String>,
        access: Access,
    ) -> Result<Reader, LibraryError> {
        let command = scope.command.clone();
        self.sources.join(scope, node, |updates| {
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
        })
    }
}

impl TroveLibrary {
    fn observe_job(&self, scope: Scope, node: Option<String>) -> Result<Reader, LibraryError> {
        let access = self.inner.job_access(scope.token.as_deref())?;
        self.inner.shared.jobs.watch(scope, node, access)
    }

    pub(crate) fn matches_management_socket(&self, socket: &str) -> bool {
        self.inner.matches_management_socket(socket)
    }

    pub(crate) fn activity_progress(
        &self,
        key: trove_ui::JobObservationKey,
        token: Option<Arc<str>>,
    ) -> Result<BoxStream<'static, Result<JobProgress, LibraryError>>, LibraryError> {
        if key.workspace_id != self.workspace_id() {
            return Err(LibraryError::PermissionDenied);
        }
        let scope = Scope {
            command: key.run_command_id,
            namespace: key.namespace,
            token,
        };
        let reader = self.observe_job(scope, Some(key.node_id))?;
        Ok(Box::pin(
            reader
                .activity(self.inner.shared.stop.clone())
                .map(|result| result.map(|job| (*job).clone())),
        ))
    }

    fn progress(&self, command: String, token: Option<Arc<str>>) -> ProgressStream {
        let paired = token.is_some();
        let scope = Scope {
            command,
            token,
            namespace: trove_ui::CANONICAL_OBSERVATION_NAMESPACE.into(),
        };
        let reader = match self.observe_job(scope, None) {
            Ok(reader) => reader,
            Err(error) => return Box::pin(stream::once(async move { Err(error) })),
        };
        let stop = self.inner.shared.stop.clone();
        let updates = reader.progress(stop.clone());
        if !paired {
            return updates;
        }
        // A late or slow consumer may have retained a snapshot across revocation.
        // Never extend the Library lifetime while waiting on its watch.
        let owner = Arc::downgrade(&self.inner);
        Box::pin(stream::unfold(Some(updates), move |state| {
            let owner = owner.clone();
            let stop = stop.clone();
            async move {
                let mut updates = state?;
                let value = updates.next().await?;
                if value.is_ok() {
                    let library = owner.upgrade()?;
                    let checked = tokio::select! { biased;
                        _ = stop.cancelled() => return None,
                        result = library.verify_pairing_live() => result,
                    };
                    if let Err(error) = checked {
                        return Some((Err(error), None));
                    }
                }
                Some((value, Some(updates)))
            }
        }))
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
        self.progress(command_id, Some(management_token.into()))
    }

    /// Observe one job on this Library's local workspace. Closing the Library stops observation.
    pub fn watch_job_progress(
        &self,
        command_id: String,
    ) -> BoxStream<'static, Result<LibraryJobProgress, LibraryError>> {
        self.progress(command_id, None)
    }
}

#[cfg(test)]
mod sharing_tests;
