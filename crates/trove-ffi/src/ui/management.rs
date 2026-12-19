//! Unix-only live management session wiring `trove_ui::driver::ManagementOpsDriver`
//! directly to `trove-management` Connect RPC over UDS or paired HTTPS.

use super::{UiCloseReport, UiFactEvent, UiFfiError, UiSnapshotEnvelope};
use futures::{StreamExt, stream};
use rust_runtime::{BoxStream, CancellationToken, TaskHandle};
use rust_state::Published;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, watch};
use trove_core::library::{Library, catalog::SubscriptionDraft};
use trove_management::api::ManagementServiceClient;
use trove_ui::{
    ActivityIntent, ActivitySnapshot, RouteOpsIntent, RouteOpsSnapshot, SubscriptionOpsIntent,
    SubscriptionOpsSnapshot, driver::ManagementOpsDriver,
};
use weft_core::{client::Client, transport::Transport};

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
            revision: self.published_rev,
            generation: 0,
            json,
        };
        self.latest_envelope = envelope.clone();
        Ok(envelope)
    }
}

pub(super) struct ManagementInner {
    driver: tokio::sync::RwLock<Option<ManagementOpsDriver<ManagementServiceClient<Transport>>>>,
    client_handle: tokio::sync::Mutex<Option<Client>>,
    publish: Arc<Mutex<PublishState>>,
    views_tx: watch::Sender<Option<UiSnapshotEnvelope>>,
    views_rx: watch::Receiver<Option<UiSnapshotEnvelope>>,
    facts_tx: broadcast::Sender<UiFactEvent>,
    closed_notify: CancellationToken,
    pump_cancel: CancellationToken,
    pump_task: Mutex<Option<TaskHandle<()>>>,
    close_state: tokio::sync::Mutex<Option<UiCloseReport>>,
    on_close: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl ManagementInner {
    pub(super) fn start(
        node_id: String,
        workspace_id: String,
        backend: Arc<ManagementServiceClient<Transport>>,
        client_handle: Option<Client>,
        library: Option<Arc<Library>>,
        on_close: Option<Box<dyn FnOnce() + Send + Sync>>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let driver = ManagementOpsDriver::start(
            node_id.clone(),
            workspace_id.clone(),
            backend,
            library,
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

        let (views_tx, views_rx) = watch::channel(Some(initial_envelope));
        let (facts_tx, _) = broadcast::channel(MANAGEMENT_FACT_CAPACITY);
        let publish = Arc::new(Mutex::new(publish_state));
        let closed_notify = CancellationToken::new();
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
                    let published = {
                        let mut guard = pump_publish
                            .lock()
                            .unwrap_or_else(|err| err.into_inner());
                        match guard.apply_domain(update) {
                            Ok(Some((envelope, fact))) => {
                                // Send into the watch channel INSIDE the lock so published
                                // revisions are strictly monotonic and never regress!
                                pump_views.send_replace(Some(envelope.clone()));
                                Some((envelope.revision, fact))
                            }
                            Ok(None) | Err(_) => None,
                        }
                    };
                    if let Some((next_rev, domain_fact)) = published {
                        let _ = pump_facts.send(UiFactEvent {
                            kind: domain_fact.into(),
                            json: serde_json::json!({
                                "kind": domain_fact,
                                "revision": next_rev,
                            })
                            .to_string(),
                        });
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            driver: tokio::sync::RwLock::new(Some(driver)),
            client_handle: tokio::sync::Mutex::new(client_handle),
            publish,
            views_tx,
            views_rx,
            facts_tx,
            closed_notify,
            pump_cancel,
            pump_task: Mutex::new(Some(pump_handle)),
            close_state: tokio::sync::Mutex::new(None),
            on_close: Mutex::new(on_close),
        }))
    }

    pub(super) fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.views_rx.borrow().clone().ok_or(UiFfiError::Closed)
    }

    pub(super) fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        let mut rx = self.views_rx.clone();
        rx.mark_changed();
        Box::pin(stream::unfold(Some(rx), |cursor| async move {
            let mut rx = cursor?;
            if rx.changed().await.is_ok() {
                let next = rx.borrow_and_update().clone();
                if let Some(value) = next {
                    return Some((Ok(value), Some(rx)));
                }
            }
            None
        }))
    }

    pub(super) fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        let rx = self.facts_tx.subscribe();
        let closed = self.closed_notify.clone();
        Box::pin(stream::unfold(
            (rx, closed),
            |(mut rx, closed)| async move {
                loop {
                    match rx.try_recv() {
                        Ok(event) => return Some((Ok(event), (rx, closed))),
                        Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                        Err(broadcast::error::TryRecvError::Closed) => return None,
                        Err(broadcast::error::TryRecvError::Empty) => {
                            if closed.is_cancelled() {
                                return None;
                            }
                        }
                    }
                    tokio::select! {
                        biased;
                        res = rx.recv() => match res {
                            Ok(event) => return Some((Ok(event), (rx, closed))),
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => return None,
                        },
                        _ = closed.cancelled() => continue,
                    }
                }
            },
        ))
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
            return Err(UiFfiError::invalid_input("run_command_id must be non-empty"));
        }
        self.dispatch_activity(ActivityIntent::PauseJob { run_command_id })
            .await
    }

    pub(super) async fn resume_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("run_command_id must be non-empty"));
        }
        self.dispatch_activity(ActivityIntent::ResumeJob { run_command_id })
            .await
    }

    pub(super) async fn cancel_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("run_command_id must be non-empty"));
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

    async fn dispatch_subscription(
        &self,
        intent: SubscriptionOpsIntent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let guard = self.driver.read().await;
        let driver = guard.as_ref().ok_or(UiFfiError::Closed)?;
        driver.dispatch_subscription(intent).await?;
        self.publish_now(driver)
    }

    async fn dispatch_route(
        &self,
        intent: RouteOpsIntent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let guard = self.driver.read().await;
        let driver = guard.as_ref().ok_or(UiFfiError::Closed)?;
        driver.dispatch_route(intent).await?;
        self.publish_now(driver)
    }

    async fn dispatch_activity(
        &self,
        intent: ActivityIntent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let guard = self.driver.read().await;
        let driver = guard.as_ref().ok_or(UiFfiError::Closed)?;
        driver.dispatch_activity(intent).await?;
        self.publish_now(driver)
    }

    fn publish_now(
        &self,
        driver: &ManagementOpsDriver<ManagementServiceClient<Transport>>,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let subs = driver.subscription_snapshot().ok_or(UiFfiError::Closed)?;
        let routes = driver.route_snapshot().ok_or(UiFfiError::Closed)?;
        let activity = driver.activity_snapshot().ok_or(UiFfiError::Closed)?;
        let mut guard = self.publish.lock().unwrap_or_else(|err| err.into_inner());
        let (envelope, changed) = guard.apply_combined(subs, routes, activity)?;
        if changed {
            self.views_tx.send_replace(Some(envelope.clone()));
        }
        Ok(envelope)
    }

    pub(super) fn cancel(&self) {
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

    pub(super) async fn close(&self) -> UiCloseReport {
        let mut guard = self.close_state.lock().await;
        if let Some(report) = guard.as_ref() {
            return report.clone();
        }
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
        let driver = self.driver.write().await.take();
        if let Some(driver) = driver
            && let Err(err) = driver.close().await
        {
            errors.push(err.to_string());
        }
        if let Some(client) = self.client_handle.lock().await.take() {
            client.close().await;
        }
        let _ = self.facts_tx.send(UiFactEvent {
            kind: "management_closed".into(),
            json: serde_json::json!({ "kind": "management_closed" }).to_string(),
        });
        self.closed_notify.cancel();
        {
            let mut publish = self.publish.lock().unwrap_or_else(|err| err.into_inner());
            publish.closed = true;
            self.views_tx.send_replace(None);
        }
        if let Some(callback) = self
            .on_close
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        {
            callback();
        }

        let report = UiCloseReport {
            clean: errors.is_empty(),
            errors,
        };
        *guard = Some(report.clone());
        report
    }
}

impl Drop for ManagementInner {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::Feature;
    use trove_ui::{ActivitySession, RouteOps, SubscriptionOps};

    fn initial_views() -> (
        SubscriptionOpsSnapshot,
        RouteOpsSnapshot,
        ActivitySnapshot,
    ) {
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
