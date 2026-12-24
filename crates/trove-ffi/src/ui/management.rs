//! Unix-only live management session wiring `trove_ui::driver::ManagementOpsDriver`
//! directly to `trove-management` Connect RPC over UDS or paired HTTPS.

use super::{
    UiCloseReport, UiFactEvent, UiFfiError, UiRowFrame, UiSnapshotEnvelope,
    rows::{self, Frame, Layout},
};
use crate::library::{LibraryError, TroveLibrary};
use futures::{StreamExt, stream};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, TaskHandle};
use rust_state::{EventLog, Published};
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;
use trove_core::library::{Library, catalog::SubscriptionDraft};
use trove_management::api::{
    self, ApplyPaidSubscriptionSyncReceipt, ApplyPaidSubscriptionSyncRequest,
    EnsureSubscriptionRequest, Job, JobKey, JobPage, JobProgress, JobResults,
    ListJobTargetsRequest, ListSubscriptionProviderGroupsRequest, ListSubscriptionsRequest,
    ManagementServiceClient, MappingPage, Mutation, Page, PaidSubscriptionPreview,
    PaidSubscriptionPreviewRequest, Receipt, Record, Records, RemoteKey, RouteEnable, RouteImport,
    RouteList, RoutePool, RouteRefresh, RouteSubscribe, RunSubscriptionNowReceipt,
    RunSubscriptionNowRequest, SetSubscriptionEnabledRequest, StatusDigest, StatusDigestRequest,
    SubscriptionCapabilities, SubscriptionCapabilitiesRequest, SubscriptionEntry,
    SubscriptionHistoryRequest, UpdateSubscriptionRequest,
};
use trove_ui::{
    ActivityIntent, ActivitySnapshot, RouteOpsIntent, RouteOpsSnapshot, SubscriptionOpsIntent,
    SubscriptionOpsSnapshot,
    driver::{ManagementBackend, ManagementOpsDriver},
};
use weft_core::{ConnectError, client::Client, transport::Transport};

/// A standalone Unix attachment may point at a different daemon than the
/// Library. Only its exact configured management socket can share local reads.
pub(super) enum ProgressAuthority {
    Independent,
    Local(Arc<TroveLibrary>),
    Paired(Arc<TroveLibrary>, Arc<str>),
}

impl ProgressAuthority {
    fn paired_library(&self) -> Option<&Arc<TroveLibrary>> {
        match self {
            Self::Paired(library, _) => Some(library),
            _ => None,
        }
    }
}

fn progress_error(error: LibraryError) -> ConnectError {
    match error {
        LibraryError::PermissionDenied => ConnectError::permission_denied("job access denied"),
        LibraryError::Closed => ConnectError::failed_precondition("library session closed"),
        other => ConnectError::unavailable(other.to_string()),
    }
}

/// Wraps a Connect `ManagementServiceClient` with live local-daemon pairing verification so
/// revoking/disabling the local pairing fails closed before every management RPC and stream
/// frame even while the remote peer's bearer + management tokens remain valid.
pub(super) struct LivePairingManagementBackend {
    inner: Arc<ManagementServiceClient<Transport>>,
    authority: ProgressAuthority,
}

impl LivePairingManagementBackend {
    async fn ensure_pairing_active(&self) -> Result<(), ConnectError> {
        let Some(library) = self.authority.paired_library() else {
            return Ok(());
        };
        verify_pairing_connect_error(library).await
    }

    fn progress(
        &self,
        req: JobKey,
        activity: Option<trove_ui::JobObservationKey>,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            let inner_stream: BoxStream<'static, Result<JobProgress, ConnectError>> =
                match (&self.authority, activity) {
                    (ProgressAuthority::Independent, _) | (_, None) => {
                        ManagementBackend::watch_job_progress(self.inner.as_ref(), req).await?
                    }
                    (ProgressAuthority::Local(library), Some(key)) => Box::pin(
                        library
                            .activity_progress(key, None)
                            .map_err(progress_error)?
                            .map(|update| update.map_err(progress_error)),
                    ),
                    (ProgressAuthority::Paired(library, token), Some(key)) => Box::pin(
                        library
                            .activity_progress(key, Some(token.clone()))
                            .map_err(progress_error)?
                            .map(|update| update.map_err(progress_error)),
                    ),
                };
            let paired_library = self.authority.paired_library().cloned();
            let guarded: BoxStream<'static, Result<JobProgress, ConnectError>> =
                Box::pin(stream::unfold(
                    (inner_stream, paired_library, false),
                    |(mut s, paired_lib, done)| async move {
                        if done {
                            return None;
                        }
                        if let Some(lib) = paired_lib.as_ref()
                            && let Err(err) = verify_pairing_connect_error(lib).await
                        {
                            return Some((Err(err), (s, paired_lib, true)));
                        }
                        match s.next().await {
                            Some(Ok(msg)) => {
                                if let Some(lib) = paired_lib.as_ref()
                                    && let Err(err) = verify_pairing_connect_error(lib).await
                                {
                                    return Some((Err(err), (s, paired_lib, true)));
                                }
                                Some((Ok(msg), (s, paired_lib, false)))
                            }
                            Some(Err(err)) => Some((Err(err), (s, paired_lib, true))),
                            None => None,
                        }
                    },
                ));
            Ok(guarded)
        })
    }
}

async fn verify_pairing_connect_error(library: &TroveLibrary) -> Result<(), ConnectError> {
    library
        .verify_pairing_live()
        .await
        .map_err(|err| match err {
            LibraryError::PermissionDenied => {
                ConnectError::permission_denied("local daemon pairing disabled or revoked")
            }
            LibraryError::Closed => {
                ConnectError::failed_precondition("paired library session closed")
            }
            other => ConnectError::unavailable(other.to_string()),
        })
}

impl ManagementBackend for LivePairingManagementBackend {
    fn list_provider_groups(
        &self,
        req: ListSubscriptionProviderGroupsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_provider_groups(self.inner.as_ref(), req).await
        })
    }

    fn list_subscriptions(
        &self,
        req: ListSubscriptionsRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_subscriptions(self.inner.as_ref(), req).await
        })
    }

    fn ensure_subscription(
        &self,
        req: EnsureSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::ensure_subscription(self.inner.as_ref(), req).await
        })
    }

    fn update_subscription(
        &self,
        req: UpdateSubscriptionRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::update_subscription(self.inner.as_ref(), req).await
        })
    }

    fn set_subscription_enabled(
        &self,
        req: SetSubscriptionEnabledRequest,
    ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::set_subscription_enabled(self.inner.as_ref(), req).await
        })
    }

    fn run_subscription_now(
        &self,
        req: RunSubscriptionNowRequest,
    ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::run_subscription_now(self.inner.as_ref(), req).await
        })
    }

    fn preview_paid_subscriptions(
        &self,
        req: PaidSubscriptionPreviewRequest,
    ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::preview_paid_subscriptions(self.inner.as_ref(), req).await
        })
    }

    fn apply_paid_subscription_sync(
        &self,
        req: ApplyPaidSubscriptionSyncRequest,
    ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::apply_paid_subscription_sync(self.inner.as_ref(), req).await
        })
    }

    fn list_subscription_runs(
        &self,
        req: SubscriptionHistoryRequest,
    ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_subscription_runs(self.inner.as_ref(), req).await
        })
    }

    fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_routes(self.inner.as_ref()).await
        })
    }

    fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::enable_route(self.inner.as_ref(), req).await
        })
    }

    fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::put_route_pool(self.inner.as_ref(), req).await
        })
    }

    fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::import_routes(self.inner.as_ref(), req).await
        })
    }

    fn subscribe_routes(&self, req: RouteSubscribe) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::subscribe_routes(self.inner.as_ref(), req).await
        })
    }

    fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::refresh_routes(self.inner.as_ref(), req).await
        })
    }

    fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_jobs(self.inner.as_ref(), req).await
        })
    }

    fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::get_job(self.inner.as_ref(), req).await
        })
    }

    fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::pause_job(self.inner.as_ref(), req).await
        })
    }

    fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::resume_job(self.inner.as_ref(), req).await
        })
    }

    fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::cancel_job(self.inner.as_ref(), req).await
        })
    }

    fn list_job_targets(
        &self,
        req: ListJobTargetsRequest,
    ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_job_targets(self.inner.as_ref(), req).await
        })
    }

    fn list_job_results(
        &self,
        req: MappingPage,
    ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_job_results(self.inner.as_ref(), req).await
        })
    }

    fn watch_job_progress(
        &self,
        req: JobKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        self.progress(req, None)
    }

    fn watch_activity_progress(
        &self,
        key: trove_ui::JobObservationKey,
    ) -> BoxFuture<'_, Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>>
    {
        let req = JobKey {
            command_id: key.run_command_id.clone(),
            workspace_id: Some(key.workspace_id.clone()),
            ..Default::default()
        };
        self.progress(req, Some(key))
    }

    fn get_status_digest(
        &self,
        req: StatusDigestRequest,
    ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::get_status_digest(self.inner.as_ref(), req).await
        })
    }

    fn get_subscription_capabilities(
        &self,
        req: SubscriptionCapabilitiesRequest,
    ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::get_subscription_capabilities(self.inner.as_ref(), req).await
        })
    }

    fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::mutate(self.inner.as_ref(), req).await
        })
    }

    fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::lookup_remote(self.inner.as_ref(), req).await
        })
    }

    fn list_records(&self, req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
        Box::pin(async move {
            self.ensure_pairing_active().await?;
            ManagementBackend::list_records(self.inner.as_ref(), req).await
        })
    }
}

const MANAGEMENT_FACT_CAPACITY: usize = 256;

#[derive(Clone, Debug, Serialize)]
struct ManagementSnapshot {
    node_id: String,
    workspace_id: String,
    subscriptions: SubscriptionOpsSnapshot,
    routes: RouteOpsSnapshot,
    activity: ActivitySnapshot,
    closed: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(
    tag = "domain",
    content = "intent",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum ManagementIntent {
    Subscriptions(SubscriptionOpsIntent),
    Routes(RouteOpsIntent),
    Activity(ActivityIntent),
}

enum DomainUpdate {
    Subscriptions(Published<SubscriptionOpsSnapshot>),
    Routes(Published<RouteOpsSnapshot>),
    Activity(Published<ActivitySnapshot>),
}

/// Serialized publication state guaranteeing that management snapshots can NEVER
/// regress to an older per-domain source revision even when the background pump
/// and synchronous `publish_now` race.
struct PublishState {
    node_id: String,
    workspace_id: String,
    subs_rev: u64,
    routes_rev: u64,
    activity_rev: u64,
    last_subs: SubscriptionOpsSnapshot,
    last_routes: RouteOpsSnapshot,
    last_activity: ActivitySnapshot,
    published_rev: u64,
    latest_envelope: UiSnapshotEnvelope,
    closed: bool,
}

impl PublishState {
    fn new(
        node_id: String,
        workspace_id: String,
        subs: Published<SubscriptionOpsSnapshot>,
        routes: Published<RouteOpsSnapshot>,
        activity: Published<ActivitySnapshot>,
    ) -> Result<Self, UiFfiError> {
        let closed = subs.view.closed && routes.view.closed && activity.view.closed;
        let initial_snap = ManagementSnapshot {
            node_id: node_id.clone(),
            workspace_id: workspace_id.clone(),
            subscriptions: subs.view.clone(),
            routes: routes.view.clone(),
            activity: activity.view.clone(),
            closed,
        };
        let initial_envelope = UiSnapshotEnvelope {
            decision_json: None,
            sequence: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            revision: 0,
            generation: 0,
            json: serde_json::to_string(&initial_snap).map_err(UiFfiError::serialization)?,
        };
        Ok(Self {
            node_id,
            workspace_id,
            subs_rev: subs.revision,
            routes_rev: routes.revision,
            activity_rev: activity.revision,
            last_subs: subs.view,
            last_routes: routes.view,
            last_activity: activity.view,
            published_rev: 0,
            latest_envelope: initial_envelope,
            closed: false,
        })
    }

    fn apply_domain(
        &mut self,
        update: DomainUpdate,
    ) -> Result<Option<(UiSnapshotEnvelope, &'static str)>, UiFfiError> {
        if self.closed {
            return Ok(None);
        }
        let fact = match update {
            DomainUpdate::Subscriptions(published) => {
                if published.revision < self.subs_rev
                    || (published.revision == self.subs_rev && published.view == self.last_subs)
                {
                    return Ok(None);
                }
                if !published.view.node_id.trim().is_empty() {
                    self.node_id = published.view.node_id.clone();
                }
                self.subs_rev = published.revision;
                self.last_subs = published.view;
                "subscriptions_updated"
            }
            DomainUpdate::Routes(published) => {
                if published.revision < self.routes_rev
                    || (published.revision == self.routes_rev && published.view == self.last_routes)
                {
                    return Ok(None);
                }
                if !published.view.node_id.trim().is_empty() {
                    self.node_id = published.view.node_id.clone();
                }
                self.routes_rev = published.revision;
                self.last_routes = published.view;
                "routes_updated"
            }
            DomainUpdate::Activity(published) => {
                if published.revision < self.activity_rev
                    || (published.revision == self.activity_rev
                        && published.view == self.last_activity)
                {
                    return Ok(None);
                }
                if !published.view.node_id.trim().is_empty() {
                    self.node_id = published.view.node_id.clone();
                }
                self.activity_rev = published.revision;
                self.last_activity = published.view;
                "activity_updated"
            }
        };
        let envelope = self.build_and_advance()?;
        Ok(Some((envelope, fact)))
    }

    fn apply_combined(
        &mut self,
        subs: Published<SubscriptionOpsSnapshot>,
        routes: Published<RouteOpsSnapshot>,
        activity: Published<ActivitySnapshot>,
    ) -> Result<(UiSnapshotEnvelope, bool), UiFfiError> {
        if self.closed {
            return Err(UiFfiError::Closed);
        }
        let mut changed = false;
        if subs.revision > self.subs_rev
            || (subs.revision == self.subs_rev && subs.view != self.last_subs)
        {
            if !subs.view.node_id.trim().is_empty() {
                self.node_id = subs.view.node_id.clone();
            }
            self.subs_rev = subs.revision;
            self.last_subs = subs.view;
            changed = true;
        }
        if routes.revision > self.routes_rev
            || (routes.revision == self.routes_rev && routes.view != self.last_routes)
        {
            if !routes.view.node_id.trim().is_empty() {
                self.node_id = routes.view.node_id.clone();
            }
            self.routes_rev = routes.revision;
            self.last_routes = routes.view;
            changed = true;
        }
        if activity.revision > self.activity_rev
            || (activity.revision == self.activity_rev && activity.view != self.last_activity)
        {
            if !activity.view.node_id.trim().is_empty() {
                self.node_id = activity.view.node_id.clone();
            }
            self.activity_rev = activity.revision;
            self.last_activity = activity.view;
            changed = true;
        }
        if !changed {
            return Ok((self.latest_envelope.clone(), false));
        }
        let envelope = self.build_and_advance()?;
        Ok((envelope, true))
    }

    fn build_and_advance(&mut self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let combined = ManagementSnapshot {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            subscriptions: self.last_subs.clone(),
            routes: self.last_routes.clone(),
            activity: self.last_activity.clone(),
            closed: self.last_subs.closed && self.last_routes.closed && self.last_activity.closed,
        };
        let json = serde_json::to_string(&combined).map_err(UiFfiError::serialization)?;
        self.published_rev = self.published_rev.saturating_add(1);
        let envelope = UiSnapshotEnvelope {
            decision_json: None,
            sequence: self.published_rev,
            view_revision: self.published_rev,
            pending_revision: 0,
            event_cursor: self.latest_envelope.event_cursor,
            revision: self.published_rev,
            generation: 0,
            json,
        };
        self.latest_envelope = envelope.clone();
        Ok(envelope)
    }
}

pub(super) struct ManagementInner {
    driver: ManagementOpsDriver<LivePairingManagementBackend>,
    paired_library: Option<Arc<TroveLibrary>>,
    client_handle: Mutex<Option<Client>>,
    publish: Arc<Mutex<PublishState>>,
    session: Arc<str>,
    views_tx: rows::Sender,
    views_rx: rows::Views,
    facts_tx: EventLog<UiFactEvent>,
    closed_flag: AtomicBool,
    pump_cancel: CancellationToken,
    pump_task: Mutex<Option<TaskHandle<()>>>,
    close_state: std::sync::OnceLock<rust_runtime::SharedTask<UiCloseReport>>,
    on_close: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl ManagementInner {
    pub(super) fn set_metrics_enabled(&self, enabled: bool) {
        self.driver.set_metrics_enabled(enabled);
    }

    pub(super) fn drain_diagnostics(&self) -> super::UiDiagnostics {
        let mut snapshot = super::UiDiagnostics::default();
        snapshot.append(self.driver.drain_subscription_diagnostics());
        snapshot.append(self.driver.drain_route_diagnostics());
        snapshot.append(self.driver.drain_activity_diagnostics());
        snapshot
    }

    pub(super) fn start(
        node_id: String,
        workspace_id: String,
        backend: Arc<ManagementServiceClient<Transport>>,
        authority: ProgressAuthority,
        client_handle: Option<Client>,
        library: Option<Arc<Library>>,
        on_close: Option<Box<dyn FnOnce() + Send + Sync>>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let paired_library = authority.paired_library().cloned();
        let guarded_backend = Arc::new(LivePairingManagementBackend {
            inner: backend,
            authority,
        });
        let driver = ManagementOpsDriver::start(
            node_id.clone(),
            workspace_id.clone(),
            guarded_backend,
            library,
            Arc::new(trove_management::runtime_unix_ms),
        )?;

        let initial_sub = driver.subscription_snapshot().ok_or(UiFfiError::Closed)?;
        let initial_route = driver.route_snapshot().ok_or(UiFfiError::Closed)?;
        let initial_act = driver.activity_snapshot().ok_or(UiFfiError::Closed)?;

        let publish_state = PublishState::new(
            node_id,
            workspace_id,
            initial_sub,
            initial_route,
            initial_act,
        )?;
        let initial_envelope = publish_state.latest_envelope.clone();

        let session: Arc<str> = uuid::Uuid::now_v7().to_string().into();
        let initial = Frame::new(initial_envelope, Layout::Management, &session, None)?;
        let (views_tx, views_rx) = watch::channel(Some(initial));
        let pump_session = session.clone();
        let facts_tx =
            EventLog::new(std::num::NonZeroUsize::new(MANAGEMENT_FACT_CAPACITY).unwrap());
        let publish = Arc::new(Mutex::new(publish_state));
        let pump_cancel = CancellationToken::new();

        let mut sub_updates = driver.subscription_updates();
        let mut route_updates = driver.route_updates();
        let mut act_updates = driver.activity_updates();

        let pump_publish = publish.clone();
        let pump_views = views_tx.clone();
        let pump_facts = facts_tx.clone();
        let pump_stop = pump_cancel.clone();

        let pump_handle = rust_runtime::spawn(async move {
            let mut sub_open = true;
            let mut route_open = true;
            let mut act_open = true;

            while sub_open || route_open || act_open {
                let update = tokio::select! {
                    biased;
                    _ = pump_stop.cancelled() => break,
                    item = sub_updates.next(), if sub_open => match item {
                        Some(Ok(published)) => Some(DomainUpdate::Subscriptions(published)),
                        _ => {
                            sub_open = false;
                            None
                        }
                    },
                    item = route_updates.next(), if route_open => match item {
                        Some(Ok(published)) => Some(DomainUpdate::Routes(published)),
                        _ => {
                            route_open = false;
                            None
                        }
                    },
                    item = act_updates.next(), if act_open => match item {
                        Some(Ok(published)) => Some(DomainUpdate::Activity(published)),
                        _ => {
                            act_open = false;
                            None
                        }
                    },
                };

                if let Some(update) = update {
                    let mut guard = pump_publish.lock().unwrap_or_else(|err| err.into_inner());
                    let (mut envelope, fact) = match guard.apply_domain(update) {
                        Ok(Some(frame)) => frame,
                        Ok(None) => continue,
                        Err(_) => {
                            pump_views.send_replace(None);
                            break;
                        }
                    };
                    envelope.event_cursor = pump_facts
                        .push(UiFactEvent {
                            cursor: 0,
                            kind: fact.into(),
                            json: serde_json::json!({"kind":fact,"revision":envelope.revision})
                                .to_string(),
                        })
                        .unwrap_or_else(|| pump_facts.cursor());
                    guard.latest_envelope.event_cursor = envelope.event_cursor;
                    let frame = Frame::new(
                        envelope,
                        Layout::Management,
                        &pump_session,
                        pump_views.borrow().as_deref(),
                    );
                    match frame {
                        Ok(frame) => {
                            pump_views.send_replace(Some(frame));
                        }
                        Err(_) => {
                            pump_views.send_replace(None);
                            break;
                        }
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            driver,
            paired_library,
            client_handle: Mutex::new(client_handle),
            publish,
            session,
            views_tx,
            views_rx,
            facts_tx,
            closed_flag: AtomicBool::new(false),
            pump_cancel,
            pump_task: Mutex::new(Some(pump_handle)),
            close_state: std::sync::OnceLock::new(),
            on_close: Mutex::new(on_close),
        }))
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire)
    }

    async fn ensure_pairing_active(&self) -> Result<(), UiFfiError> {
        if let Some(library) = self.paired_library.as_ref() {
            library.verify_pairing_live().await?;
        }
        Ok(())
    }

    fn fire_on_close(&self) {
        self.closed_flag.store(true, Ordering::Release);
        let callback = self
            .on_close
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(callback) = callback {
            callback();
        }
    }

    pub(super) fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.views_rx
            .borrow()
            .as_ref()
            .map(|frame| frame.full.clone())
            .ok_or(UiFfiError::Closed)
    }

    pub(super) fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        let mut rx = self.views_rx.clone();
        rx.mark_changed();
        Box::pin(stream::unfold(Some(rx), |cursor| async move {
            let mut rx = cursor?;
            if rx.changed().await.is_ok() {
                let next = rx.borrow_and_update().clone();
                if let Some(value) = next {
                    return Some((Ok(value.full.clone()), Some(rx)));
                }
            }
            None
        }))
    }

    pub(super) fn row_updates(&self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        rows::updates(self.views_rx.clone(), self.session.clone())
    }
    pub(super) fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.facts_after(self.facts_tx.cursor())
    }
    pub(super) fn facts_after(
        &self,
        cursor: u64,
    ) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        super::session::event_stream(&self.facts_tx, cursor)
    }

    pub(super) async fn dispatch_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ManagementIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        match intent {
            ManagementIntent::Subscriptions(i) => self.dispatch_subscription(i).await,
            ManagementIntent::Routes(i) => self.dispatch_route(i).await,
            ManagementIntent::Activity(i) => self.dispatch_activity(i).await,
        }
    }

    pub(super) async fn dispatch_subscription_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: SubscriptionOpsIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.dispatch_subscription(intent).await
    }

    pub(super) async fn dispatch_route_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: RouteOpsIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.dispatch_route(intent).await
    }

    pub(super) async fn dispatch_activity_json(
        &self,
        intent_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let intent: ActivityIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        self.dispatch_activity(intent).await
    }

    pub(super) async fn pause_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        self.dispatch_activity(ActivityIntent::PauseJob { run_command_id })
            .await
    }

    pub(super) async fn resume_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        self.dispatch_activity(ActivityIntent::ResumeJob { run_command_id })
            .await
    }

    pub(super) async fn cancel_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        self.dispatch_activity(ActivityIntent::CancelJob { run_command_id })
            .await
    }

    pub(super) async fn set_management_capabilities(
        &self,
        can_control_jobs: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.dispatch_activity(ActivityIntent::SetManagementCapabilities { can_control_jobs })
            .await
    }

    pub(super) async fn run_subscription_now(
        &self,
        request_id: String,
        subscription_id: String,
        expected_revision: u64,
        enqueue_if_busy: bool,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if request_id.trim().is_empty() || subscription_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "request_id and subscription_id must be non-empty",
            ));
        }
        self.dispatch_subscription(SubscriptionOpsIntent::RunNow {
            request_id,
            subscription_id,
            expected_revision,
            defer: enqueue_if_busy,
        })
        .await
    }

    pub(super) async fn withdraw_pending_run_now(
        &self,
        subscription_id: String,
        request_id: String,
        expected_revision: u64,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if request_id.trim().is_empty() || subscription_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "request_id and subscription_id must be non-empty",
            ));
        }
        self.dispatch_subscription(SubscriptionOpsIntent::WithdrawPendingRunNow {
            subscription_id,
            request_id,
            expected_revision,
        })
        .await
    }

    pub(super) async fn edit_subscription_draft_json(
        &self,
        subscription_id: String,
        draft_json: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if subscription_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "subscription_id must be non-empty",
            ));
        }
        let draft: SubscriptionDraft =
            serde_json::from_str(&draft_json).map_err(UiFfiError::invalid_json)?;
        self.dispatch_subscription(SubscriptionOpsIntent::EditSubscriptionDraft {
            subscription_id,
            draft: Box::new(draft),
        })
        .await
    }

    pub(super) async fn discard_subscription_draft(
        &self,
        subscription_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if subscription_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "subscription_id must be non-empty",
            ));
        }
        self.dispatch_subscription(SubscriptionOpsIntent::DiscardSubscriptionDraft {
            subscription_id,
        })
        .await
    }

    pub(super) fn view_this_batch_context_json(&self) -> Result<Option<String>, UiFfiError> {
        let guard = self.publish.lock().unwrap_or_else(|err| err.into_inner());
        if guard.closed {
            return Err(UiFfiError::Closed);
        }
        match guard.last_activity.view_this_batch.as_ref() {
            Some(batch) => serde_json::to_string(&batch.open_context())
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    pub(super) async fn refresh_subscription_clock(
        &self,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let driver = &self.driver;
        let Some(preview) = driver
            .subscription_snapshot()
            .ok_or(UiFfiError::Closed)?
            .view
            .paid_sync_preview
        else {
            return self.publish_now(driver);
        };
        let decision = driver
            .dispatch_subscription(SubscriptionOpsIntent::PreviewClock {
                preview_id: preview.preview_id,
                expires_at_ms: preview.expires_at_ms,
                sampled_unix_ms: None, // sampled by the authorized Rust driver
            })
            .await?;
        let mut snapshot = self.publish_now(driver)?;
        snapshot.respond(&decision)?;
        Ok(snapshot)
    }

    async fn dispatch_subscription(
        &self,
        intent: SubscriptionOpsIntent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if matches!(intent, SubscriptionOpsIntent::PreviewClock { .. }) {
            return Err(UiFfiError::invalid_input(
                "preview clock is owned by the driver",
            ));
        }
        if !matches!(intent, SubscriptionOpsIntent::Close) {
            self.ensure_pairing_active().await?;
        }
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let driver = &self.driver;
        let decision = driver.dispatch_subscription(intent).await?;
        let mut response = self.publish_now(driver)?;
        response.respond(&decision)?;
        Ok(response)
    }

    async fn dispatch_route(
        &self,
        intent: RouteOpsIntent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if !matches!(intent, RouteOpsIntent::Close) {
            self.ensure_pairing_active().await?;
        }
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let driver = &self.driver;
        let decision = driver.dispatch_route(intent).await?;
        let mut response = self.publish_now(driver)?;
        response.respond(&decision)?;
        Ok(response)
    }

    async fn dispatch_activity(
        &self,
        intent: ActivityIntent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if !matches!(intent, ActivityIntent::Close) {
            self.ensure_pairing_active().await?;
        }
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let driver = &self.driver;
        let decision = driver.dispatch_activity(intent).await?;
        let mut response = self.publish_now(driver)?;
        response.respond(&decision)?;
        Ok(response)
    }

    fn publish_now(
        &self,
        driver: &ManagementOpsDriver<LivePairingManagementBackend>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let subs = driver.subscription_snapshot().ok_or(UiFfiError::Closed)?;
        let routes = driver.route_snapshot().ok_or(UiFfiError::Closed)?;
        let activity = driver.activity_snapshot().ok_or(UiFfiError::Closed)?;
        let mut guard = self.publish.lock().unwrap_or_else(|err| err.into_inner());
        let (envelope, changed) = guard.apply_combined(subs, routes, activity)?;
        if changed {
            let frame = Frame::new(
                envelope.clone(),
                Layout::Management,
                &self.session,
                self.views_tx.borrow().as_deref(),
            )?;
            self.views_tx.send_replace(Some(frame));
        }
        Ok(envelope)
    }

    pub(super) fn cancel(&self) {
        if self.close_state.get().is_some() {
            return;
        }
        self.facts_tx.close();
        self.pump_cancel.cancel();
        if let Some(task) = self
            .pump_task
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        {
            task.cancel();
        }
    }

    pub(super) async fn close(self: &Arc<Self>) -> UiCloseReport {
        let task = self.close_state.get_or_init(|| {
            self.closed_flag.store(true, Ordering::Release);
            let owner = self.clone();
            rust_runtime::spawn(async move { owner.finish_close().await }).shared()
        });
        let outcome = task.wait().await;
        let mut report = outcome.business.unwrap_or_else(|error| UiCloseReport {
            clean: false,
            errors: vec![error.to_string()],
        });
        if let Err(error) = outcome.cleanup {
            report.clean = false;
            report.errors.push(format!("management cleanup: {error:?}"));
        }
        report
    }

    async fn finish_close(&self) -> UiCloseReport {
        let mut errors = Vec::new();
        self.pump_cancel.cancel();
        let pump = self
            .pump_task
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(task) = pump {
            task.cancel();
            let _ = task.wait().await;
        }
        if let Err(err) = self.driver.close().await {
            errors.push(err.to_string());
        }
        let client = self
            .client_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(client) = client {
            client.close().await;
        }
        let _ = self.facts_tx.push(UiFactEvent {
            cursor: 0,
            kind: "management_closed".into(),
            json: serde_json::json!({ "kind": "management_closed" }).to_string(),
        });
        self.facts_tx.close();
        {
            let mut publish = self.publish.lock().unwrap_or_else(|err| err.into_inner());
            publish.closed = true;
            self.views_tx.send_replace(None);
        }
        self.fire_on_close();

        UiCloseReport {
            clean: errors.is_empty(),
            errors,
        }
    }
}

impl Drop for ManagementInner {
    fn drop(&mut self) {
        self.cancel();
        self.fire_on_close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::Feature;
    use trove_ui::{ActivitySession, RouteOps, SubscriptionOps};

    fn initial_views() -> (SubscriptionOpsSnapshot, RouteOpsSnapshot, ActivitySnapshot) {
        (
            SubscriptionOps::new("node-1", "ws-1").view(),
            RouteOps::new("node-1").view(),
            ActivitySession::new("node-1", "ws-1").view(),
        )
    }

    #[test]
    fn publish_state_rejects_stale_domain_revisions_and_never_regresses() {
        let (sub0, route0, act0) = initial_views();
        let mut state = PublishState::new(
            "node-1".into(),
            "ws-1".into(),
            Published {
                revision: 1,
                view: sub0.clone(),
            },
            Published {
                revision: 1,
                view: route0.clone(),
            },
            Published {
                revision: 1,
                view: act0.clone(),
            },
        )
        .expect("init publish state");

        let mut sub_v3 = sub0.clone();
        sub_v3.closed = true;
        let (env1, fact1) = state
            .apply_domain(DomainUpdate::Subscriptions(Published {
                revision: 3,
                view: sub_v3.clone(),
            }))
            .expect("apply sub v3")
            .expect("should publish v3");
        assert_eq!(env1.revision, 1);
        assert_eq!(fact1, "subscriptions_updated");

        // Stale pump delivery (revision 2 < 3) MUST be ignored and MUST NOT regress `subscriptions.closed`!
        let mut sub_v2 = sub0.clone();
        sub_v2.closed = false;
        let stale = state
            .apply_domain(DomainUpdate::Subscriptions(Published {
                revision: 2,
                view: sub_v2.clone(),
            }))
            .expect("apply stale sub v2");
        assert!(stale.is_none(), "stale revision 2 must be rejected");
        assert!(state.last_subs.closed, "subscriptions must not regress");
        assert_eq!(state.published_rev, 1);

        // Combined publish where subscriptions is stale (rev 2 < 3) while activity advances (rev 4 > 1)
        // MUST keep subscriptions rev 3 AND advance activity to rev 4!
        let mut act_v4 = act0;
        act_v4.closed = true;
        let (env2, changed) = state
            .apply_combined(
                Published {
                    revision: 2,
                    view: sub_v2,
                },
                Published {
                    revision: 1,
                    view: route0,
                },
                Published {
                    revision: 4,
                    view: act_v4,
                },
            )
            .expect("apply combined");
        assert!(changed);
        assert_eq!(env2.revision, 2);
        let parsed: serde_json::Value = serde_json::from_str(&env2.json).unwrap();
        assert_eq!(
            parsed["subscriptions"]["closed"],
            serde_json::Value::Bool(true),
            "newer subscriptions snapshot MUST be preserved during combined publish"
        );
        assert_eq!(
            parsed["activity"]["closed"],
            serde_json::Value::Bool(true),
            "newer activity snapshot MUST be adopted during combined publish"
        );
    }
}
