//! Host-owned browser invalidations and fresh, revision-checked credential writes.
//! Local bindings survive restart; first enrollment reuses one selected profile.
//! No captured material is queued.

use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use connectrpc::ConnectError;
use futures::FutureExt;
use serde::Serialize;
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::{CredentialRefreshCode, CredentialRefreshReceipt};
use trove_browser_helper::native::{CredentialWatchBinding, Error as NativeError};
use weft_core::task::Owned;

use super::{dto, receipt_code};
use crate::{Management, api, browser_watch::BrowserWatchBindingRecord};

mod enrollment;
mod live_status;
mod profile;
mod status;

type Result<T> = std::result::Result<T, AutomaticError>;
type OwnerChanges = watch::Receiver<std::result::Result<(), ConnectError>>;

#[derive(Clone, Debug, thiserror::Error)]
pub enum AutomaticError {
    #[error("automatic browser management failed: {}", .0.primary_diagnostic())]
    Management(#[from] crate::Error),
    #[error("automatic browser handoff failed")]
    Native(#[from] NativeError),
    #[error("automatic browser owner failed")]
    Owner(Arc<ConnectError>),
    #[error("automatic browser worker failed")]
    Task(Arc<tokio::task::JoinError>),
    #[error("automatic browser worker completion lost")]
    TaskLost,
    #[error("automatic browser operation failed: {cause}, cleanup failed: {cleanup}")]
    Cleanup {
        #[source]
        cause: Arc<Self>,
        cleanup: Arc<Self>,
    },
}

impl AutomaticError {
    fn combine(result: Result<()>, cleanup: Result<()>) -> Result<()> {
        match (result, cleanup) {
            (Ok(()), result) | (result, Ok(())) => result,
            (Err(cause), Err(cleanup)) => Err(Self::Cleanup {
                cause: Arc::new(cause),
                cleanup: Arc::new(cleanup),
            }),
        }
    }

    fn public(&self) -> AutomaticFailure {
        match self {
            Self::Management(error) => AutomaticFailure::Management {
                code: receipt_code(error.code()),
            },
            Self::Native(code) => AutomaticFailure::Native { code: *code },
            Self::Owner(error) => AutomaticFailure::Owner {
                code: receipt_code(error.code),
            },
            Self::Task(_) | Self::TaskLost => AutomaticFailure::Task,
            Self::Cleanup { cause, .. } => cause.public(),
        }
    }
}

/// Closed categories only: no transport diagnostic, credential or page content.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum AutomaticFailure {
    Management { code: CredentialRefreshCode },
    Native { code: NativeError },
    Owner { code: CredentialRefreshCode },
    Task,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SiteAuthentication {
    Unverified,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AutomaticCollection {
    Disabled,
    Starting,
    Observing,
    Collecting,
    Writing,
    Saved,
    Conflict,
    Deleted,
    Bootstrapping,
    PermissionRequired,
    PageChanged,
    PageNotFound,
    Unavailable { code: CredentialRefreshCode },
    RetryWaiting { code: NativeError, delay_ms: u64 },
    Rejected { code: CredentialRefreshCode },
    Unconfirmed { code: CredentialRefreshCode },
    Closed,
}

#[derive(Clone, Debug, Serialize)]
pub struct AutomaticBindingStatus {
    pub binding: BrowserWatchBindingRecord,
    pub collection: AutomaticCollection,
    /// The durable local projection, including independent Pending/Synchronized.
    pub credential: Option<api::CredentialStatus>,
    /// A non-secret receipt. An unconfirmed write suspends further automatic writes
    /// until the user changes this binding; unrelated notifications cannot retry it.
    pub receipt: Option<CredentialRefreshReceipt>,
    pub site_authentication: SiteAuthentication,
    #[serde(skip)]
    pub(crate) observation: Option<WatchObservation>,
}

#[derive(Clone, Debug)]
pub(crate) struct WatchObservation {
    pub state: trove_browser_helper::native::CredentialWatchState,
    pub reason: trove_browser_helper::native::CredentialWatchReason,
    pub received_at: std::time::Instant,
}

/// Only the last selected attempt; never a per-account eligibility cache.
#[derive(Clone, Debug)]
pub(crate) struct EnrollmentObservation {
    pub account_id: String,
    pub provider: String,
    pub state: api::BrowserEnrollmentState,
    pub collection_error: Option<CredentialRefreshCode>,
    pub native_error: Option<NativeError>,
    pub matching_tab_count: Option<u32>,
    pub received_at: std::time::Instant,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct AutomaticSnapshot {
    pub closed: bool,
    pub bindings: Vec<AutomaticBindingStatus>,
    pub failure: Option<AutomaticFailure>,
    #[serde(skip)]
    pub(crate) last_enrollment: Option<EnrollmentObservation>,
    #[serde(skip)]
    pub(crate) initialized: bool,
}

/// One host-owned session. Close before Management and its existing UDS transport.
pub struct AutomaticSession {
    stop: CancellationToken,
    state: watch::Sender<AutomaticSnapshot>,
    done: Owned<Result<()>>,
}

impl AutomaticSession {
    pub fn start(
        management: Arc<Management>,
        changes: OwnerChanges,
        native_directory: PathBuf,
    ) -> Arc<Self> {
        let stop = management.stop.child_token();
        let (state, _) = watch::channel(AutomaticSnapshot::default());
        // Borrow the original session's public observation channel. RPC reads
        // cannot start/reconnect a browser, retain material or own this worker.
        *management
            .browser_credential_states
            .lock()
            .expect("browser credential observation") = Some(state.subscribe());
        let worker = Worker {
            management,
            changes,
            directory: native_directory,
            stop: stop.clone(),
            state: state.clone(),
            publications_changed: state.subscribe(),
            publications: BTreeMap::new(),
            profiles: BTreeMap::new(),
            enrollment_after: None,
            enrollment_due: None,
        };
        let task = tokio::spawn(worker.run());
        let done = Owned::observe(async move { joined(task.await) }, || {
            Err(AutomaticError::TaskLost)
        });
        Arc::new(Self { stop, state, done })
    }

    pub fn snapshot(&self) -> AutomaticSnapshot {
        self.state.borrow().clone()
    }

    pub fn states(&self) -> watch::Receiver<AutomaticSnapshot> {
        self.state.subscribe()
    }

    pub fn begin_close(&self) {
        self.stop.cancel();
    }

    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        self.done.wait().await
    }

    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.wait().await
    }
}

impl Drop for AutomaticSession {
    fn drop(&mut self) {
        self.begin_close();
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Prepared {
    record: BrowserWatchBindingRecord,
    watch: CredentialWatchBinding,
    account_revision: u64,
    node_id: String,
}

#[derive(Clone, PartialEq, Eq)]
struct ProfileSpec(Vec<Prepared>);

struct Running {
    spec: ProfileSpec,
    stop: CancellationToken,
    task: JoinHandle<Result<()>>,
}

struct Worker {
    management: Arc<Management>,
    changes: OwnerChanges,
    directory: PathBuf,
    stop: CancellationToken,
    state: watch::Sender<AutomaticSnapshot>,
    publications_changed: watch::Receiver<AutomaticSnapshot>,
    publications: BTreeMap<String, status::Publisher>,
    profiles: BTreeMap<String, Running>,
    enrollment_after: Option<String>,
    enrollment_due: Option<tokio::time::Instant>,
}

fn pool_timeout(error: &crate::Error) -> bool {
    matches!(error, crate::Error::Database(db) if db.category() == weft_storage::DatabaseCategory::PoolTimeout)
}

fn sqlite_busy(error: &crate::Error) -> bool {
    const SQLITE_BUSY: u32 = 5;
    matches!(error, crate::Error::Database(db) if db.code().is_some_and(|code| {
        code.backend() == weft_storage::DatabaseBackend::Sqlite
            && code.value().parse::<u32>().is_ok_and(|extended| extended & 0xff == SQLITE_BUSY)
    }))
}

// These snapshots read current state under the Management fence. A competing
// SQLite catalog transaction can temporarily exhaust either wait budget.
async fn read_when_available<T, F: Future<Output = crate::Result<T>>>(
    stop: &CancellationToken,
    read: impl Fn() -> F,
) -> crate::Result<Option<T>> {
    let mut result = read().await;
    while result
        .as_ref()
        .is_err_and(|error| pool_timeout(error) || sqlite_busy(error))
    {
        result = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(None),
            result = async {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                read().await
            } => result,
        };
    }
    result.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{ConnectionTrait, Database};
    use weft_storage::Store;

    #[tokio::test]
    async fn busy_sqlite_snapshot_recovers_after_the_writer_releases_its_lock() {
        let temp = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", temp.path().join("library.sqlite").display());
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let management = crate::ManagementStore::open(&platform).await.unwrap();
        platform
            .connection()
            .execute_unprepared("PRAGMA busy_timeout = 0")
            .await
            .unwrap();
        let writer = Database::connect(&url).await.unwrap();
        let lock = weft_storage::ledger::begin(&writer).await.unwrap();
        let (attempted, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let read = read_when_available(&stop, || async {
            management
                .browser_enrollment_snapshot()
                .await
                .inspect_err(|error| {
                    attempted.send(error.database_code()).unwrap();
                })
        });
        tokio::pin!(read);
        tokio::select! {
            code = attempts.recv() => assert_eq!(code.flatten().as_deref(), Some("5")),
            _ = &mut read => panic!("a busy read terminated the observer"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("the real lock did not block the snapshot"),
        }
        lock.rollback().await.unwrap();
        assert!(read.await.unwrap().is_some());
        writer.close().await.unwrap();
    }
}

impl Worker {
    async fn run(mut self) -> Result<()> {
        let mut result = self.observe().await;
        self.stop.cancel();
        // Signal all subscriptions first, then join every accepted capture/write.
        for (_, profile) in std::mem::take(&mut self.profiles) {
            result = AutomaticError::combine(result, joined(profile.task.await));
        }
        self.state.send_modify(|state| {
            state.closed = true;
            state.failure = result.as_ref().err().map(AutomaticError::public);
            for binding in &mut state.bindings {
                if !matches!(binding.collection, AutomaticCollection::Unconfirmed { .. }) {
                    binding.collection = AutomaticCollection::Closed;
                }
            }
        });
        // Keep display connections alive through the actual listener/write drain.
        // Only then clear the cards, flush the terminal frame and join every owner.
        let failure = result
            .as_ref()
            .err()
            .map(|error| status::failure(&error.public()));
        for publisher in self.publications.values() {
            publisher.close(failure);
        }
        for (_, publisher) in std::mem::take(&mut self.publications) {
            result = AutomaticError::combine(result, joined(publisher.task.await));
        }
        self.state
            .send_modify(|state| state.failure = result.as_ref().err().map(AutomaticError::public));
        result
    }

    async fn observe(&mut self) -> Result<()> {
        self.check_owner()?;
        self.reload().await?;
        self.publish().await?;
        loop {
            enum Event {
                Stop,
                Changed(std::result::Result<(), watch::error::RecvError>),
                Ended(String, Result<()>),
                DisplayChanged,
                DisplayEnded(String, Result<()>),
                Enrollment,
            }
            let active = !self.profiles.is_empty();
            let publishing = !self.publications.is_empty();
            let enrollment_due = self.enrollment_due;
            let event = tokio::select! {
                biased;
                _ = self.stop.cancelled() => Event::Stop,
                ended = ended(&mut self.profiles), if active => Event::Ended(ended.0, ended.1),
                changed = self.changes.changed() => Event::Changed(changed),
                ended = publication_ended(&mut self.publications), if publishing => Event::DisplayEnded(ended.0, ended.1),
                _ = self.publications_changed.changed() => Event::DisplayChanged,
                _ = async {
                    match enrollment_due {
                        Some(due) => tokio::time::sleep_until(due).await,
                        None => std::future::pending().await,
                    }
                } => Event::Enrollment,
            };
            match event {
                Event::Stop => return Ok(()),
                Event::Changed(result) => {
                    result.map_err(|_| {
                        AutomaticError::Owner(Arc::new(ConnectError::unavailable(
                            "owner changes closed",
                        )))
                    })?;
                    self.check_owner()?;
                }
                Event::Ended(id, result) => {
                    self.profiles.remove(&id);
                    result?;
                }
                Event::DisplayEnded(id, result) => {
                    self.publications.remove(&id);
                    result?;
                    // A display worker only completes after an owned close.
                    return Err(NativeError::Protocol.into());
                }
                Event::DisplayChanged => {
                    self.publish().await?;
                    continue;
                }
                Event::Enrollment => {}
            }
            self.reload().await?;
            self.publish().await?;
        }
    }

    fn check_owner(&mut self) -> Result<()> {
        self.changes
            .borrow_and_update()
            .clone()
            .map_err(|error| AutomaticError::Owner(Arc::new(error)))
    }

    async fn publish(&mut self) -> Result<()> {
        use trove_browser_helper::native::{CredentialHostState, CredentialStatusSnapshot};
        let snapshot = self.publications_changed.borrow_and_update().clone();
        // Reload can receive a lost-page event before publication consumes it.
        // Every consumed snapshot must schedule recovery, not only display wakes.
        self.schedule_rebinding();
        let mut latest = BTreeMap::<String, (String, CredentialStatusSnapshot)>::new();
        for binding in &snapshot.bindings {
            let config = &binding.binding.binding;
            let (_, projection) = latest.entry(config.browser_id.clone()).or_insert_with(|| {
                (
                    config.extension_origin.clone(),
                    CredentialStatusSnapshot::cleared(CredentialHostState::Live),
                )
            });
            let Some(status) =
                read_when_available(&self.stop, || status::binding(&self.management, binding))
                    .await?
            else {
                return Ok(());
            };
            projection.bindings.push(status);
        }
        let retired: Vec<_> = self
            .publications
            .iter()
            .filter_map(|(id, previous)| {
                (!latest
                    .get(id)
                    .is_some_and(|(origin, _)| origin == &previous.origin))
                .then_some(id.clone())
            })
            .collect();
        for id in &retired {
            self.publications[id].close(None);
        }
        let mut cleanup = Ok(());
        for id in retired {
            if let Some(publisher) = self.publications.remove(&id) {
                cleanup = AutomaticError::combine(cleanup, joined(publisher.task.await));
            }
        }
        cleanup?;
        if self.stop.is_cancelled() {
            return Ok(());
        }
        for (id, (origin, projection)) in latest {
            if let Some(publisher) = self.publications.get(&id) {
                publisher.replace(projection);
            } else {
                let publisher =
                    status::Publisher::start(&self.directory, id.clone(), origin, projection)?;
                self.publications.insert(id, publisher);
            }
        }
        Ok(())
    }

    async fn reload(&mut self) -> Result<()> {
        self.enroll().await?;
        if self.stop.is_cancelled() {
            return Ok(());
        }
        let Some(records) = read_when_available(&self.stop, || {
            self.management.store.list_browser_watch_bindings()
        })
        .await?
        else {
            return Ok(());
        };
        if records.len() > crate::browser_watch::MAX_BINDINGS {
            return Err(crate::Error::Capacity.into());
        }
        let mut plans = BTreeMap::<String, ProfileSpec>::new();
        let mut observed = Vec::with_capacity(records.len());
        for record in records {
            let Some((credential, (prepared, blocked))) =
                read_when_available(&self.stop, || async {
                    let credential = self
                        .management
                        .store
                        .credential_state(&record.binding.account_id)
                        .await?;
                    let plan = prepare(&self.management, &record, &credential).await?;
                    Ok((credential, plan))
                })
                .await?
            else {
                return Ok(());
            };
            if let Some(prepared) = prepared {
                plans
                    .entry(record.binding.browser_id.clone())
                    .or_insert_with(|| ProfileSpec(Vec::new()))
                    .0
                    .push(prepared);
            }
            observed.push((record, credential, blocked));
        }
        self.state.send_modify(|state| {
            state.bindings = observed
                .into_iter()
                .map(|(record, credential, blocked)| {
                    let previous = state.bindings.iter().find(|old| old.binding == record);
                    AutomaticBindingStatus {
                        binding: record,
                        collection: blocked.unwrap_or_else(|| {
                            previous
                                .map_or(AutomaticCollection::Starting, |old| old.collection.clone())
                        }),
                        credential: Some(credential),
                        receipt: previous.and_then(|old| old.receipt.clone()),
                        site_authentication: SiteAuthentication::Unverified,
                        observation: previous.and_then(|old| old.observation.clone()),
                    }
                })
                .collect();
            state.initialized = true;
        });
        let retired: Vec<_> = self
            .profiles
            .iter()
            .filter_map(|(id, old)| (plans.get(id) != Some(&old.spec)).then_some(id.clone()))
            .collect();
        for id in &retired {
            self.profiles[id].stop.cancel();
        }
        let mut cleanup = Ok(());
        for id in retired {
            if let Some(profile) = self.profiles.remove(&id) {
                cleanup = AutomaticError::combine(cleanup, joined(profile.task.await));
            }
        }
        cleanup?;
        if self.stop.is_cancelled() {
            return Ok(());
        }
        for (id, spec) in plans {
            if self.profiles.contains_key(&id) {
                continue;
            }
            let stop = self.stop.child_token();
            let worker = profile::Profile {
                management: self.management.clone(),
                directory: self.directory.clone(),
                spec: spec.clone(),
                stop: stop.clone(),
                state: self.state.clone(),
            };
            self.profiles.insert(
                id,
                Running {
                    spec,
                    stop,
                    task: tokio::spawn(worker.run()),
                },
            );
        }
        Ok(())
    }
}

async fn ended(profiles: &mut BTreeMap<String, Running>) -> (String, Result<()>) {
    let waiting = profiles.iter_mut().map(|(id, profile)| {
        async move { (id.clone(), joined((&mut profile.task).await)) }.boxed()
    });
    futures::future::select_all(waiting).await.0
}

async fn publication_ended(
    publications: &mut BTreeMap<String, status::Publisher>,
) -> (String, Result<()>) {
    let waiting = publications.iter_mut().map(|(id, publisher)| {
        async move { (id.clone(), joined((&mut publisher.task).await)) }.boxed()
    });
    futures::future::select_all(waiting).await.0
}

fn joined(result: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    result.map_err(|error| AutomaticError::Task(Arc::new(error)))?
}

fn blocked(credential: &api::CredentialStatus) -> Option<AutomaticCollection> {
    use api::CredentialPhase as Phase;
    if credential.phase == Phase::Missing || credential.phase == Phase::Ready {
        None
    } else if credential.phase == Phase::Conflict {
        Some(AutomaticCollection::Conflict)
    } else if credential.phase == Phase::Deleted {
        Some(AutomaticCollection::Deleted)
    } else if credential.phase == Phase::Bootstrapping {
        Some(AutomaticCollection::Bootstrapping)
    } else {
        Some(AutomaticCollection::Unavailable {
            code: CredentialRefreshCode::DataLoss,
        })
    }
}

async fn prepare(
    management: &Management,
    record: &BrowserWatchBindingRecord,
    credential: &api::CredentialStatus,
) -> crate::Result<(Option<Prepared>, Option<AutomaticCollection>)> {
    if !record.binding.enabled {
        return Ok((None, Some(AutomaticCollection::Disabled)));
    }
    if let Some(blocked) = blocked(credential) {
        return Ok((None, Some(blocked)));
    }
    let binding = match management
        .prepare_browser_credential(&record.binding.account_id)
        .await
    {
        Ok(binding) => binding,
        Err(
            error @ (crate::Error::NotFound
            | crate::Error::Disabled
            | crate::Error::Invalid(_)
            | crate::Error::CredentialUnavailable(_)),
        ) => {
            return Ok((
                None,
                Some(AutomaticCollection::Unavailable {
                    code: receipt_code(error.code()),
                }),
            ));
        }
        Err(error) => return Err(error),
    };
    let rule_ref = dto::rule_contract(binding.rule.into_option().ok_or(crate::Error::Schema)?);
    let collection =
        serde_json::from_slice(&binding.collection_json).map_err(|_| crate::Error::Schema)?;
    Ok((
        Some(Prepared {
            record: record.clone(),
            account_revision: binding.account_revision,
            node_id: binding.node_id,
            watch: CredentialWatchBinding {
                binding_id: record.binding.binding_id.clone(),
                account_id: record.binding.account_id.clone(),
                tab_id: record.binding.tab_id,
                page_url: record.binding.page_url.clone(),
                rule_ref,
                collection,
            },
        }),
        None,
    ))
}
