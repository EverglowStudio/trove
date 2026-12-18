//! Unix-only live management session wiring `trove_ui::driver::ManagementOpsDriver`
//! directly to `trove-management` Connect RPC over UDS or paired HTTPS.

use super::{UiCloseReport, UiFactEvent, UiFfiError, UiSnapshotEnvelope};
use futures::{StreamExt, stream};
use rust_runtime::{BoxStream, CancellationToken, TaskHandle};
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::{broadcast, watch};
use trove_core::library::Library;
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

pub(super) struct ManagementInner {
    node_id: String,
    workspace_id: String,
    driver: tokio::sync::RwLock<Option<ManagementOpsDriver<ManagementServiceClient<Transport>>>>,
    client_handle: tokio::sync::Mutex<Option<Client>>,
    revision: Arc<AtomicU64>,
    views_tx: watch::Sender<Option<UiSnapshotEnvelope>>,
    views_rx: watch::Receiver<Option<UiSnapshotEnvelope>>,
    facts_tx: broadcast::Sender<UiFactEvent>,
    closed_notify: CancellationToken,
    pump_cancel: CancellationToken,
    pump_task: Mutex<Option<TaskHandle<()>>>,
    close_state: tokio::sync::Mutex<Option<UiCloseReport>>,
}

impl ManagementInner {
    pub(super) fn start(
        node_id: String,
        workspace_id: String,
        backend: Arc<ManagementServiceClient<Transport>>,
        client_handle: Option<Client>,
        library: Option<Arc<Library>>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let driver = ManagementOpsDriver::start(
            node_id.clone(),
            workspace_id.clone(),
            backend,
            library,
        )?;

        let initial_sub = driver
            .subscription_snapshot()
            .map(|p| p.view)
            .ok_or(UiFfiError::Closed)?;
        let initial_route = driver
            .route_snapshot()
            .map(|p| p.view)
            .ok_or(UiFfiError::Closed)?;
        let initial_act = driver
            .activity_snapshot()
            .map(|p| p.view)
            .ok_or(UiFfiError::Closed)?;

        let initial_snap = ManagementSnapshot {
            node_id: node_id.clone(),
            workspace_id: workspace_id.clone(),
            subscriptions: initial_sub.clone(),
            routes: initial_route.clone(),
            activity: initial_act.clone(),
            closed: false,
        };
        let initial_envelope = UiSnapshotEnvelope {
            revision: 0,
            generation: 0,
            json: serde_json::to_string(&initial_snap).map_err(UiFfiError::serialization)?,
        };

        let (views_tx, views_rx) = watch::channel(Some(initial_envelope));
        let (facts_tx, _) = broadcast::channel(MANAGEMENT_FACT_CAPACITY);
        let revision = Arc::new(AtomicU64::new(0));
        let closed_notify = CancellationToken::new();
        let pump_cancel = CancellationToken::new();

        let mut sub_updates = driver.subscription_updates();
        let mut route_updates = driver.route_updates();
        let mut act_updates = driver.activity_updates();

        let pump_node = node_id.clone();
        let pump_ws = workspace_id.clone();
        let pump_rev = revision.clone();
        let pump_views = views_tx.clone();
        let pump_facts = facts_tx.clone();
        let pump_stop = pump_cancel.clone();

        let pump_handle = rust_runtime::spawn(async move {
            let mut cur_sub = initial_sub;
            let mut cur_route = initial_route;
            let mut cur_act = initial_act;
            let mut sub_open = true;
            let mut route_open = true;
            let mut act_open = true;

            while sub_open || route_open || act_open {
                let changed_domain = tokio::select! {
                    biased;
                    _ = pump_stop.cancelled() => break,
                    item = sub_updates.next(), if sub_open => match item {
                        Some(Ok(published)) => {
                            if cur_sub != published.view {
                                cur_sub = published.view;
                                Some("subscriptions_updated")
                            } else {
                                None
                            }
                        }
                        _ => {
                            sub_open = false;
                            None
                        }
                    },
                    item = route_updates.next(), if route_open => match item {
                        Some(Ok(published)) => {
                            if cur_route != published.view {
                                cur_route = published.view;
                                Some("routes_updated")
                            } else {
                                None
                            }
                        }
                        _ => {
                            route_open = false;
                            None
                        }
                    },
                    item = act_updates.next(), if act_open => match item {
                        Some(Ok(published)) => {
                            if cur_act != published.view {
                                cur_act = published.view;
                                Some("activity_updated")
                            } else {
                                None
                            }
                        }
                        _ => {
                            act_open = false;
                            None
                        }
                    },
                };

                if let Some(domain_fact) = changed_domain {
                    let combined = ManagementSnapshot {
                        node_id: pump_node.clone(),
                        workspace_id: pump_ws.clone(),
                        subscriptions: cur_sub.clone(),
                        routes: cur_route.clone(),
                        activity: cur_act.clone(),
                        closed: cur_sub.closed && cur_route.closed && cur_act.closed,
                    };
                    if let Ok(json) = serde_json::to_string(&combined) {
                        let next_rev = pump_rev.fetch_add(1, Ordering::AcqRel) + 1;
                        let envelope = UiSnapshotEnvelope {
                            revision: next_rev,
                            generation: 0,
                            json,
                        };
                        pump_views.send_replace(Some(envelope));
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
            node_id,
            workspace_id,
            driver: tokio::sync::RwLock::new(Some(driver)),
            client_handle: tokio::sync::Mutex::new(client_handle),
            revision,
            views_tx,
            views_rx,
            facts_tx,
            closed_notify,
            pump_cancel,
            pump_task: Mutex::new(Some(pump_handle)),
            close_state: tokio::sync::Mutex::new(None),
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
        let subscriptions = driver
            .subscription_snapshot()
            .map(|p| p.view)
            .ok_or(UiFfiError::Closed)?;
        let routes = driver
            .route_snapshot()
            .map(|p| p.view)
            .ok_or(UiFfiError::Closed)?;
        let activity = driver
            .activity_snapshot()
            .map(|p| p.view)
            .ok_or(UiFfiError::Closed)?;
        let closed = subscriptions.closed && routes.closed && activity.closed;
        let snapshot = ManagementSnapshot {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            subscriptions,
            routes,
            activity,
            closed,
        };
        let json = serde_json::to_string(&snapshot).map_err(UiFfiError::serialization)?;
        let next_rev = self.revision.fetch_add(1, Ordering::AcqRel) + 1;
        let envelope = UiSnapshotEnvelope {
            revision: next_rev,
            generation: 0,
            json,
        };
        self.views_tx.send_replace(Some(envelope.clone()));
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
        self.views_tx.send_replace(None);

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
