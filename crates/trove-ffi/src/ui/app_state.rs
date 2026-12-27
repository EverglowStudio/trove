//! Shared application state: `AppCoordinator`, `ChildRegistry`, live permissions,
//! library pairing verification, and target routing state.

use super::{
    ClosableSession, SaveAsLedgerStore, TroveUiActionCenter, TroveUiActivity, TroveUiConnection,
    TroveUiCoordinatorHandle, TroveUiPortableManagement, TroveUiRoutes, TroveUiSubscriptions,
    TroveUiView, TroveUiViewEditor, UiCloseReport, UiFfiError, registry,
};
use crate::library::TroveLibrary;
use rust_runtime::BoxFuture;
use serde::Serialize;
#[cfg(unix)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;
use trove_core::library::{ItemVersion, Library, views::ViewSpec};
use trove_ui::{
    BuiltinViewAlias, Capabilities, CommandReceipt, ConnectionIntent, EditorPermissions,
    SyncCommitRecord, SyncCommitState, UiError, ViewIntent,
    driver::{
        connection_intent_for_action_receipt, connection_intent_for_view_save,
        resolve_view_reference,
    },
    random_seed_fingerprint,
};
use weft_core::client::Client;

#[derive(Serialize)]
pub(super) struct TargetStatusWire {
    pub(super) library_node_id: String,
    pub(super) workspace_id: String,
    pub(super) library_is_remote: bool,
    pub(super) remote_sync_configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) remote_sync_node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) management_node_id: Option<String>,
    pub(super) capabilities: Capabilities,
    pub(super) read_only_ceiling: bool,
    pub(super) can_write_views: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ChildTag {
    View { session_id: String },
    MediaStage { pane_id: String },
    Workspace,
    Inspector,
    ActionCenter,
    ViewEditor,
    Thumbnails,
    Connection,
    Activity,
    Subscriptions,
    Routes,
    PortableManagement,
}

pub(super) struct ChildEntry {
    pub(super) tag: ChildTag,
    pub(super) session: Weak<dyn ClosableSession>,
}

pub(super) trait RetainedDrain: ClosableSession {
    fn is_terminal(&self) -> bool;
    fn acknowledge_cancelled_task(&self, domain: &str, task_id: u64) -> Result<bool, UiFfiError>;
    fn unsettled_claimed_summary(&self) -> Vec<(String, u64)>;
}

struct ClosingCoordinatorSession {
    coord: Arc<TroveUiCoordinatorHandle>,
    hook: registry::CoordinatorCloseHook<TroveUiCoordinatorHandle>,
}

impl ClosableSession for ClosingCoordinatorSession {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(async move {
            let _ = self.hook.register_closing();
            let report = self.coord.close().await;
            let _ = self.hook.mark_closed();
            report
        })
    }
}

#[derive(Default)]
pub(super) struct RegistryState {
    pub(super) closing: bool,
    pub(super) pending_factories: usize,
    pub(super) children: Vec<ChildEntry>,
    pub(super) closing_orphans: Vec<Arc<dyn ClosableSession>>,
    pub(super) retained_drains: Vec<Arc<dyn RetainedDrain>>,
    pub(super) action_center: Option<Weak<TroveUiActionCenter>>,
    pub(super) views: Vec<Weak<TroveUiView>>,
    pub(super) view_editors: Vec<Weak<TroveUiViewEditor>>,
    pub(super) connections: Vec<Weak<TroveUiConnection>>,
    pub(super) activities: Vec<Weak<TroveUiActivity>>,
    pub(super) subscriptions: Vec<Weak<TroveUiSubscriptions>>,
    pub(super) routes: Vec<Weak<TroveUiRoutes>>,
    pub(super) portable_managements: Vec<Weak<TroveUiPortableManagement>>,
}

pub(super) struct ChildRegistry {
    pub(super) state: Mutex<RegistryState>,
    coordinator_roots: Arc<registry::CoordinatorRootRegistry<TroveUiCoordinatorHandle>>,
    factories_drained: Notify,
}

pub(super) struct FactoryGuard {
    registry: Arc<ChildRegistry>,
}

impl Drop for FactoryGuard {
    fn drop(&mut self) {
        let mut state = self
            .registry
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.pending_factories = state.pending_factories.saturating_sub(1);
        if state.pending_factories == 0 {
            self.registry.factories_drained.notify_waiters();
        }
    }
}

impl ChildRegistry {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(RegistryState::default()),
            coordinator_roots: Arc::new(registry::CoordinatorRootRegistry::new()),
            factories_drained: Notify::new(),
        })
    }

    pub(super) fn enter_factory(
        self: &Arc<Self>,
        library: &TroveLibrary,
    ) -> Result<FactoryGuard, UiFfiError> {
        let guard = self.enter_app_operation()?;
        if library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        Ok(guard)
    }

    pub(super) fn enter_app_operation(self: &Arc<Self>) -> Result<FactoryGuard, UiFfiError> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            return Err(UiFfiError::Closed);
        }
        state.pending_factories = state.pending_factories.saturating_add(1);
        Ok(FactoryGuard {
            registry: self.clone(),
        })
    }

    pub(super) fn try_register_sync<T: ClosableSession + 'static>(
        &self,
        tag: ChildTag,
        child: &Arc<T>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = child.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.children.push(ChildEntry {
            tag,
            session: Arc::downgrade(&erased),
        });
        Ok(())
    }

    pub(super) fn mark_closing(&self) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.closing = true;
    }

    pub(super) async fn wait_factories_drained(&self) {
        loop {
            let notified = self.factories_drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
                if state.pending_factories == 0 {
                    return;
                }
            }
            notified.await;
        }
    }

    pub(super) fn take_all_for_close(&self) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let mut out = Vec::new();
        for entry in std::mem::take(&mut state.children) {
            if let Some(session) = entry.session.upgrade() {
                push_unique_session(&mut out, session);
            }
        }
        if let Some(ac) = state.action_center.take().and_then(|weak| weak.upgrade()) {
            let erased: Arc<dyn ClosableSession> = ac;
            push_unique_session(&mut out, erased);
        }
        for orphan in std::mem::take(&mut state.closing_orphans) {
            push_unique_session(&mut out, orphan);
        }
        // Retain non-terminal drains in ChildRegistry so unsettled claimed host tasks remain
        // acknowledgeable via `TroveUiApp::acknowledge_retained_management_cancellation` even
        // after an unclean close timeout (P0-1).
        state.retained_drains.retain(|d| !d.is_terminal());
        for drain in &state.retained_drains {
            let erased: Arc<dyn ClosableSession> = drain.clone();
            push_unique_session(&mut out, erased);
        }
        drop(state);
        for (hook, coord) in self
            .coordinator_roots
            .take_closing_or_active_hooks_for_shutdown()
        {
            let erased: Arc<dyn ClosableSession> =
                Arc::new(ClosingCoordinatorSession { coord, hook });
            push_unique_session(&mut out, erased);
        }
        out
    }

    pub(super) fn take_orphans(&self) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        std::mem::take(&mut state.closing_orphans)
    }

    pub(super) fn live_matching(
        &self,
        view_session_ids: &[String],
        media_pane_ids: &[String],
    ) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        let mut out = Vec::new();
        for entry in &state.children {
            let matches = match &entry.tag {
                ChildTag::View { session_id } => view_session_ids.iter().any(|id| id == session_id),
                ChildTag::MediaStage { pane_id } => media_pane_ids.iter().any(|id| id == pane_id),
                _ => false,
            };
            if matches && let Some(session) = entry.session.upgrade() {
                push_unique_session(&mut out, session);
            }
        }
        out
    }

    pub(super) fn live_non_workspace_sessions(&self) -> Vec<Arc<dyn ClosableSession>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        let mut out = Vec::new();
        for entry in &state.children {
            if matches!(entry.tag, ChildTag::Workspace) {
                continue;
            }
            if let Some(session) = entry.session.upgrade() {
                push_unique_session(&mut out, session);
            }
        }
        if let Some(ac) = state.action_center.as_ref().and_then(|weak| weak.upgrade()) {
            let erased: Arc<dyn ClosableSession> = ac;
            push_unique_session(&mut out, erased);
        }
        drop(state);
        for (hook, coord) in self.coordinator_roots.all_active_hooks() {
            let erased: Arc<dyn ClosableSession> =
                Arc::new(ClosingCoordinatorSession { coord, hook });
            push_unique_session(&mut out, erased);
        }
        out
    }

    pub(super) async fn register_view_async(
        &self,
        session_id: String,
        view: &Arc<TroveUiView>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = view.clone();
        let rejected = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            if state.closing {
                true
            } else {
                state
                    .children
                    .retain(|entry| entry.session.strong_count() > 0);
                state.views.retain(|w| w.strong_count() > 0);
                state.children.push(ChildEntry {
                    tag: ChildTag::View { session_id },
                    session: Arc::downgrade(&erased),
                });
                state.views.push(Arc::downgrade(view));
                false
            }
        };
        if rejected {
            let _ = erased.close_erased().await;
            return Err(UiFfiError::Closed);
        }
        Ok(())
    }

    pub(super) fn try_register_connection(
        &self,
        conn: &Arc<TroveUiConnection>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = conn.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.connections.retain(|w| w.strong_count() > 0);
        state.children.push(ChildEntry {
            tag: ChildTag::Connection,
            session: Arc::downgrade(&erased),
        });
        state.connections.push(Arc::downgrade(conn));
        Ok(())
    }

    pub(super) fn try_register_activity(
        &self,
        activity: &Arc<TroveUiActivity>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = activity.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.activities.retain(|w| w.strong_count() > 0);
        state.children.push(ChildEntry {
            tag: ChildTag::Activity,
            session: Arc::downgrade(&erased),
        });
        state.activities.push(Arc::downgrade(activity));
        Ok(())
    }

    pub(super) fn try_register_subscriptions(
        &self,
        subscriptions: &Arc<TroveUiSubscriptions>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = subscriptions.clone();
        let drain: Arc<dyn RetainedDrain> = subscriptions.drain.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.subscriptions.retain(|w| w.strong_count() > 0);
        state.retained_drains.retain(|d| !d.is_terminal());
        state.children.push(ChildEntry {
            tag: ChildTag::Subscriptions,
            session: Arc::downgrade(&erased),
        });
        state.subscriptions.push(Arc::downgrade(subscriptions));
        state.retained_drains.push(drain);
        Ok(())
    }

    pub(super) fn try_register_routes(&self, routes: &Arc<TroveUiRoutes>) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = routes.clone();
        let drain: Arc<dyn RetainedDrain> = routes.drain.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.routes.retain(|w| w.strong_count() > 0);
        state.retained_drains.retain(|d| !d.is_terminal());
        state.children.push(ChildEntry {
            tag: ChildTag::Routes,
            session: Arc::downgrade(&erased),
        });
        state.routes.push(Arc::downgrade(routes));
        state.retained_drains.push(drain);
        Ok(())
    }

    pub(super) fn try_register_portable_management(
        &self,
        mgmt: &Arc<TroveUiPortableManagement>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = mgmt.clone();
        let drain: Arc<dyn RetainedDrain> = mgmt.drain.clone();
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            state.closing_orphans.push(erased);
            return Err(UiFfiError::Closed);
        }
        state
            .children
            .retain(|entry| entry.session.strong_count() > 0);
        state.portable_managements.retain(|w| w.strong_count() > 0);
        state.retained_drains.retain(|d| !d.is_terminal());
        state.children.push(ChildEntry {
            tag: ChildTag::PortableManagement,
            session: Arc::downgrade(&erased),
        });
        state.portable_managements.push(Arc::downgrade(mgmt));
        state.retained_drains.push(drain);
        Ok(())
    }

    pub(super) fn begin_open_coordinator(
        &self,
        workspace_key: &str,
    ) -> Result<registry::CoordinatorOpenGuard<TroveUiCoordinatorHandle>, UiFfiError> {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            return Err(UiFfiError::Closed);
        }
        self.coordinator_roots.begin_open(workspace_key)
    }

    pub(super) fn activate_coordinator(
        &self,
        guard: registry::CoordinatorOpenGuard<TroveUiCoordinatorHandle>,
        coord: &Arc<TroveUiCoordinatorHandle>,
    ) -> Result<
        registry::CoordinatorCloseHook<TroveUiCoordinatorHandle>,
        (
            registry::CoordinatorOpenGuard<TroveUiCoordinatorHandle>,
            UiFfiError,
        ),
    > {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closing {
            return Err((guard, UiFfiError::Closed));
        }
        guard.activate(coord)
    }

    pub(super) fn live_coordinators(&self) -> Vec<Arc<TroveUiCoordinatorHandle>> {
        self.coordinator_roots
            .all_active_hooks()
            .into_iter()
            .map(|(_, coord)| coord)
            .collect()
    }

    pub(super) fn register_coordinator_closing(
        &self,
        workspace_key: &str,
        instance_id: &str,
    ) -> Result<(), UiFfiError> {
        self.coordinator_roots
            .register_closing(workspace_key, instance_id)
    }

    pub(super) fn mark_coordinator_closed(
        &self,
        workspace_key: &str,
        instance_id: &str,
    ) -> Result<(), UiFfiError> {
        self.coordinator_roots
            .mark_closed(workspace_key, instance_id)
    }

    pub(super) fn coordinator_root_phase(
        &self,
        workspace_key: &str,
    ) -> registry::CoordinatorRootPhase {
        self.coordinator_roots.phase(workspace_key)
    }

    pub(super) fn active_coordinator_hook(
        &self,
        workspace_key: &str,
    ) -> Option<(
        registry::CoordinatorCloseHook<TroveUiCoordinatorHandle>,
        Arc<TroveUiCoordinatorHandle>,
    )> {
        self.coordinator_roots.active_hook(workspace_key)
    }

    pub(super) fn unsettled_retained_tasks(&self) -> Vec<(String, u64)> {
        let drains: Vec<Arc<dyn RetainedDrain>> = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.retained_drains.retain(|d| !d.is_terminal());
            state.retained_drains.clone()
        };
        let mut out = Vec::new();
        for drain in drains {
            out.extend(drain.unsettled_claimed_summary());
        }
        out
    }

    pub(super) fn acknowledge_retained_task(
        &self,
        domain: &str,
        task_id: u64,
    ) -> Result<bool, UiFfiError> {
        let drains: Vec<Arc<dyn RetainedDrain>> = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.retained_drains.retain(|d| !d.is_terminal());
            state.retained_drains.clone()
        };
        for drain in drains {
            if drain.acknowledge_cancelled_task(domain, task_id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn register_view_editor_async(
        &self,
        editor: &Arc<TroveUiViewEditor>,
    ) -> Result<(), UiFfiError> {
        let erased: Arc<dyn ClosableSession> = editor.clone();
        let rejected = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            if state.closing {
                true
            } else {
                state
                    .children
                    .retain(|entry| entry.session.strong_count() > 0);
                state.view_editors.retain(|w| w.strong_count() > 0);
                state.children.push(ChildEntry {
                    tag: ChildTag::ViewEditor,
                    session: Arc::downgrade(&erased),
                });
                state.view_editors.push(Arc::downgrade(editor));
                false
            }
        };
        if rejected {
            let _ = erased.close_erased().await;
            return Err(UiFfiError::Closed);
        }
        Ok(())
    }

    pub(super) fn live_views(&self) -> Vec<Arc<TroveUiView>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.views.retain(|w| w.strong_count() > 0);
        state.views.iter().filter_map(Weak::upgrade).collect()
    }

    pub(super) fn live_view_editors(&self) -> Vec<Arc<TroveUiViewEditor>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.view_editors.retain(|w| w.strong_count() > 0);
        state
            .view_editors
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    pub(super) fn live_connections(&self) -> Vec<Arc<TroveUiConnection>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.connections.retain(|w| w.strong_count() > 0);
        state.connections.iter().filter_map(Weak::upgrade).collect()
    }

    pub(super) fn live_activities(&self) -> Vec<Arc<TroveUiActivity>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .activities
            .retain(|w| w.upgrade().is_some_and(|a| !a.is_closed()));
        state
            .activities
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|a| !a.is_closed())
            .collect()
    }

    pub(super) fn live_subscriptions(&self) -> Vec<Arc<TroveUiSubscriptions>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .subscriptions
            .retain(|w| w.upgrade().is_some_and(|s| !s.is_closed()));
        state
            .subscriptions
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|s| !s.is_closed())
            .collect()
    }

    pub(super) fn live_routes(&self) -> Vec<Arc<TroveUiRoutes>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .routes
            .retain(|w| w.upgrade().is_some_and(|r| !r.is_closed()));
        state
            .routes
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|r| !r.is_closed())
            .collect()
    }

    pub(super) fn live_portable_managements(&self) -> Vec<Arc<TroveUiPortableManagement>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state
            .portable_managements
            .retain(|w| w.upgrade().is_some_and(|m| !m.is_closed()));
        state
            .portable_managements
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|m| !m.is_closed())
            .collect()
    }

    pub(super) fn live_action_center(&self) -> Option<Arc<TroveUiActionCenter>> {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.action_center.as_ref().and_then(Weak::upgrade)
    }
}

#[cfg(unix)]
#[derive(Clone)]
pub(super) struct LiveManagementRecord {
    pub(super) is_remote: bool,
    pub(super) node_id: String,
    pub(super) handle: Weak<TroveUiPortableManagement>,
}

pub(super) struct RemoteSyncPeer {
    pub(super) node_id: String,
    pub(super) library: Arc<TroveLibrary>,
    pub(super) core_library: Arc<Library>,
    pub(super) client: Option<Client>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ManagementScope {
    Local,
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AuthorizedManagementTarget {
    pub(super) node_id: String,
    pub(super) scope: ManagementScope,
}

pub(super) struct AppTargetState {
    pub(super) library_has_local_mgmt_sock: bool,
    pub(super) explicit_local_mgmt: Option<bool>,
    pub(super) explicit_remote_mgmt: Option<bool>,
    pub(super) explicit_mgmt_node_id: Option<String>,
    pub(super) management_authority_epoch: u64,
    #[cfg(unix)]
    pub(super) live_managements: BTreeMap<u64, LiveManagementRecord>,
    #[cfg(unix)]
    pub(super) live_imports: Weak<crate::online::nas::NasImportSession>,
    pub(super) remote_sync: Option<RemoteSyncPeer>,
    pub(super) read_only_ceiling: bool,
    pub(super) can_write_views: bool,
}

impl AppTargetState {
    pub(super) fn bump_management_authority_epoch(&mut self) {
        self.management_authority_epoch = self.management_authority_epoch.saturating_add(1);
    }

    pub(super) fn configured_management_targets(
        &self,
        app_node_id: &str,
    ) -> Vec<AuthorizedManagementTarget> {
        let (local_mgmt, remote_mgmt, _) = self.effective_management(app_node_id);
        if !local_mgmt && !remote_mgmt {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut push_unique = |node_id: String, scope: ManagementScope| {
            if !node_id.trim().is_empty()
                && !out
                    .iter()
                    .any(|t: &AuthorizedManagementTarget| t.node_id == node_id && t.scope == scope)
            {
                out.push(AuthorizedManagementTarget { node_id, scope });
            }
        };

        if let Some(explicit) = self
            .explicit_mgmt_node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let scope = match (local_mgmt, remote_mgmt) {
                (true, false) => ManagementScope::Local,
                (false, true) => ManagementScope::Remote,
                (true, true) => {
                    if explicit == app_node_id {
                        ManagementScope::Local
                    } else {
                        ManagementScope::Remote
                    }
                }
                (false, false) => return Vec::new(),
            };
            push_unique(explicit.to_owned(), scope);
            return out;
        }

        if local_mgmt {
            push_unique(app_node_id.to_owned(), ManagementScope::Local);
            #[cfg(unix)]
            for record in self.live_managements.values().filter(|r| !r.is_remote) {
                push_unique(record.node_id.clone(), ManagementScope::Local);
            }
        }
        if remote_mgmt {
            #[cfg(unix)]
            for record in self.live_managements.values().filter(|r| r.is_remote) {
                push_unique(record.node_id.clone(), ManagementScope::Remote);
            }
        }
        out
    }

    pub(super) fn authorized_management_targets(
        &self,
        app_node_id: &str,
    ) -> Vec<AuthorizedManagementTarget> {
        if self.read_only_ceiling {
            return Vec::new();
        }
        self.configured_management_targets(app_node_id)
    }

    pub(super) fn authorize_target(
        &self,
        app_node_id: &str,
        target_node_id: &str,
    ) -> Option<(ManagementScope, u64)> {
        let trimmed = target_node_id.trim();
        if trimmed.is_empty() {
            return None;
        }
        let targets = self.authorized_management_targets(app_node_id);
        targets
            .into_iter()
            .find(|target| target.node_id == trimmed)
            .map(|target| (target.scope, self.management_authority_epoch))
    }

    pub(super) fn effective_management(&self, app_node_id: &str) -> (bool, bool, Option<String>) {
        #[cfg(unix)]
        let (has_live_local, has_live_remote, latest_live_node) = (
            self.live_managements.values().any(|r| !r.is_remote),
            self.live_managements.values().any(|r| r.is_remote),
            self.live_managements
                .iter()
                .next_back()
                .map(|(_, r)| r.node_id.clone()),
        );
        #[cfg(not(unix))]
        let (has_live_local, has_live_remote, latest_live_node): (
            bool,
            bool,
            Option<String>,
        ) = (false, false, None);

        let local_mgmt = match self.explicit_local_mgmt {
            Some(explicit) => explicit,
            None => has_live_local || self.library_has_local_mgmt_sock,
        };
        let remote_mgmt = match self.explicit_remote_mgmt {
            Some(explicit) => explicit,
            None => has_live_remote,
        };
        let mgmt_node_id = if !local_mgmt && !remote_mgmt {
            None
        } else {
            let live_node = latest_live_node
                .filter(|_| (has_live_remote && remote_mgmt) || (has_live_local && local_mgmt));
            live_node
                .or_else(|| self.explicit_mgmt_node_id.clone())
                .or_else(|| local_mgmt.then(|| app_node_id.to_owned()))
        };
        (local_mgmt, remote_mgmt, mgmt_node_id)
    }

    pub(super) fn capabilities(&self, app_node_id: &str, library_is_remote: bool) -> Capabilities {
        let (local_management, remote_management, _) = self.effective_management(app_node_id);
        Capabilities {
            local_library: true,
            local_management: local_management && !self.read_only_ceiling,
            remote_media: library_is_remote || self.remote_sync.is_some(),
            remote_management: remote_management && !self.read_only_ceiling,
            search_ready: false,
        }
    }

    pub(super) fn target_status_json(
        &self,
        app_node_id: &str,
        workspace_id: &str,
        library_is_remote: bool,
    ) -> Result<String, UiFfiError> {
        let (local_management, remote_management, management_node_id) =
            self.effective_management(app_node_id);
        let remote_sync_configured = self.remote_sync.is_some();
        let remote_sync_node_id = self.remote_sync.as_ref().map(|p| p.node_id.clone());
        let capabilities = Capabilities {
            local_library: true,
            local_management,
            remote_media: library_is_remote || remote_sync_configured,
            remote_management,
            search_ready: false,
        };
        let wire = TargetStatusWire {
            library_node_id: app_node_id.to_owned(),
            workspace_id: workspace_id.to_owned(),
            library_is_remote,
            remote_sync_configured,
            remote_sync_node_id,
            management_node_id,
            capabilities,
            read_only_ceiling: self.read_only_ceiling,
            can_write_views: self.can_write_views,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }
}

#[derive(Clone, Debug)]
pub(super) struct TrackedCommitEntry {
    pub(super) local_version: ItemVersion,
    pub(super) remote_sync_configured: bool,
    pub(super) confirmed_watermark: Option<String>,
}

fn push_len_prefixed(buf: &mut String, part: &str) {
    buf.push_str(&part.len().to_string());
    buf.push(':');
    buf.push_str(part);
    buf.push(';');
}

pub(super) fn compute_library_identity(
    identity: &crate::library::runtime::LibraryBackingIdentity,
) -> String {
    use crate::library::runtime::LibraryBackingIdentity;

    let mut canonical = String::new();
    match identity {
        #[cfg(unix)]
        LibraryBackingIdentity::NativeLocal {
            owner_identity,
            root,
            workspace,
        } => {
            push_len_prefixed(&mut canonical, "native-local");
            push_len_prefixed(&mut canonical, owner_identity);
            push_len_prefixed(&mut canonical, &root.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::NativePair {
            owner_identity,
            root,
            workspace,
            pairing_id,
            base_url,
        } => {
            push_len_prefixed(&mut canonical, "native-pair");
            push_len_prefixed(&mut canonical, owner_identity);
            push_len_prefixed(&mut canonical, &root.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
            push_len_prefixed(&mut canonical, pairing_id);
            push_len_prefixed(&mut canonical, base_url);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::DaemonLocal {
            platform_sock,
            workspace,
        } => {
            push_len_prefixed(&mut canonical, "daemon-local");
            push_len_prefixed(&mut canonical, &platform_sock.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::DaemonPair {
            management_sock,
            workspace,
            pairing_id,
            base_url,
        } => {
            push_len_prefixed(&mut canonical, "daemon-pair");
            push_len_prefixed(&mut canonical, &management_sock.to_string_lossy());
            push_len_prefixed(&mut canonical, workspace);
            push_len_prefixed(&mut canonical, pairing_id);
            push_len_prefixed(&mut canonical, base_url);
        }
        LibraryBackingIdentity::WebPeer { origin, workspace } => {
            push_len_prefixed(&mut canonical, "web-peer");
            push_len_prefixed(&mut canonical, origin);
            push_len_prefixed(&mut canonical, workspace);
        }
        #[cfg(target_arch = "wasm32")]
        LibraryBackingIdentity::WebOpfs {
            owner_identity,
            workspace,
        } => {
            push_len_prefixed(&mut canonical, "web-opfs");
            push_len_prefixed(&mut canonical, owner_identity);
            push_len_prefixed(&mut canonical, workspace);
        }
    }
    format!(
        "lib:v1:{}{}{}{}",
        random_seed_fingerprint(&format!("p0:{canonical}")),
        random_seed_fingerprint(&format!("p1:{canonical}")),
        random_seed_fingerprint(&format!("p2:{canonical}")),
        random_seed_fingerprint(&format!("p3:{canonical}")),
    )
}

/// Cross-session coordinator shared weakly/downward by `TroveUiApp` and session drivers
/// without forming `Arc` cycles back to `TroveUiApp`.
pub(crate) struct AppCoordinator {
    pub(super) node_id: String,
    pub(super) workspace_id: String,
    pub(super) library_identity: String,
    pub(super) library_is_remote: bool,
    pub(super) library: Arc<TroveLibrary>,
    pub(super) core_library: Arc<Library>,
    pub(super) registry: Arc<ChildRegistry>,
    pub(super) target_state: Mutex<AppTargetState>,
    pub(super) tracked_commits: Arc<Mutex<BTreeMap<String, TrackedCommitEntry>>>,
    /// Legacy Save-As ledger shim retained only for deprecated `export/restore_pending_save_as_ledger_json`
    /// until Barrier B2 deletion; production `TroveUiViewEditor` persists directly in `DualClassCommandJournal`.
    pub(super) save_as_ledger: SaveAsLedgerStore,
    #[cfg(unix)]
    pub(super) next_mgmt_handle_id: AtomicU64,
}

impl AppCoordinator {
    #[cfg(unix)]
    pub(crate) fn register_imports(
        &self,
        session: &Arc<crate::online::nas::NasImportSession>,
    ) -> Result<(), crate::library::LibraryError> {
        let mut state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.read_only_ceiling
            || !state.can_write_views
            || state.explicit_local_mgmt == Some(false)
            || state.explicit_remote_mgmt != Some(true)
        {
            return Err(crate::library::LibraryError::PermissionDenied);
        }
        if state.live_imports.upgrade().is_some_and(|s| !s.is_closed()) {
            return Err(crate::library::LibraryError::Busy);
        }
        state.live_imports = Arc::downgrade(session);
        Ok(())
    }

    // Resolving a built-in view can run predicate normalization and the
    // complete local SQL query on the caller's first poll.
    pub(super) async fn resolve_view_for_host(
        &self,
        view_id: &str,
    ) -> Result<trove_ui::driver::ResolvedViewReference, UiFfiError> {
        let library = self.core_library.clone();
        let view_id = view_id.to_owned();
        let guard = self.registry.enter_factory(&self.library)?;
        let task = rust_runtime::spawn(async move {
            let _guard = guard;
            Box::pin(resolve_view_reference(&library, &view_id)).await
        });
        let _cancel = task.cancellation_token().drop_guard();
        task.wait()
            .await
            .map_err(|_| UiFfiError::Internal {
                message: "view resolution task stopped".into(),
            })?
            .map_err(UiFfiError::from)
    }

    pub(super) async fn verify_library_pairing_ffi(&self) -> Result<(), UiFfiError> {
        self.library
            .verify_pairing_live()
            .await
            .map_err(UiFfiError::from)
    }

    pub(super) async fn verify_library_pairing_ui(&self) -> Result<(), UiError> {
        self.library.verify_pairing_live_ui().await
    }

    #[cfg(unix)]
    pub(super) fn next_management_handle_id(&self) -> u64 {
        self.next_mgmt_handle_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) fn capabilities(&self) -> Capabilities {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.capabilities(&self.node_id, self.library_is_remote)
    }

    pub(super) fn editor_permissions(&self, can_publish_mounts: bool) -> EditorPermissions {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let caps = state.capabilities(&self.node_id, self.library_is_remote);
        EditorPermissions::from_capabilities(
            caps,
            state.can_write_views && !state.read_only_ceiling,
            can_publish_mounts,
        )
    }

    pub(super) fn target_status_json(&self) -> Result<String, UiFfiError> {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.target_status_json(&self.node_id, &self.workspace_id, self.library_is_remote)
    }

    pub(super) fn is_remote_sync_configured(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remote_sync
            .is_some()
    }

    pub(super) fn read_only_ceiling(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .read_only_ceiling
    }

    pub(super) fn authorize_target(&self, target_node_id: &str) -> Option<(ManagementScope, u64)> {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.authorize_target(&self.node_id, target_node_id)
    }

    pub(super) fn target_retargeted_away_from(&self, bound_node_id: &str) -> bool {
        let state = self
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let targets = state.configured_management_targets(&self.node_id);
        !targets.is_empty() && !targets.iter().any(|t| t.node_id == bound_node_id)
    }

    pub(super) fn can_write_views(&self) -> bool {
        self.target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .can_write_views
    }

    pub(super) fn record_tracked_commit(
        &self,
        commit_id: String,
        local_version: ItemVersion,
        remote_sync_configured: bool,
    ) {
        let mut map = self
            .tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let preserved_wm = map
            .get(&commit_id)
            .filter(|existing| existing.local_version == local_version)
            .and_then(|existing| existing.confirmed_watermark.clone());
        map.insert(
            commit_id,
            TrackedCommitEntry {
                local_version,
                remote_sync_configured,
                confirmed_watermark: preserved_wm,
            },
        );
    }

    pub(super) async fn record_confirmed_commits(
        &self,
        source_conn_ptr: Option<usize>,
        commit_ids: &[String],
        watermark: &str,
    ) {
        if commit_ids.is_empty() || watermark.trim().is_empty() {
            return;
        }
        {
            let mut map = self
                .tracked_commits
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            for cid in commit_ids {
                if let Some(entry) = map.get_mut(cid) {
                    entry.confirmed_watermark = Some(watermark.to_owned());
                }
            }
        }
        let intent = ConnectionIntent::ConfirmRemoteWatermark {
            commit_ids: commit_ids.to_vec(),
            watermark: watermark.to_owned(),
        };
        for conn in self.registry.live_connections() {
            if source_conn_ptr == Some(Arc::as_ptr(&conn) as usize) {
                continue;
            }
            let _ = conn.session.dispatch(intent.clone()).await;
        }
    }

    pub(super) fn tracked_sync_records(&self) -> BTreeMap<String, SyncCommitRecord> {
        self.tracked_commits
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(cid, entry)| {
                let state = if let Some(ref wm) = entry.confirmed_watermark {
                    SyncCommitState::RemoteConfirmed {
                        local_version: entry.local_version.clone(),
                        confirmed_watermark: wm.clone(),
                    }
                } else if entry.remote_sync_configured {
                    SyncCommitState::PendingSync {
                        local_version: entry.local_version.clone(),
                    }
                } else {
                    SyncCommitState::LocalSaved {
                        local_version: entry.local_version.clone(),
                    }
                };
                (
                    cid.clone(),
                    SyncCommitRecord {
                        commit_id: cid.clone(),
                        state,
                        updated_at_ms: 0,
                    },
                )
            })
            .collect()
    }

    pub(super) async fn broadcast_connection_intent(&self, intent: ConnectionIntent) {
        let connections = self.registry.live_connections();
        for conn in connections {
            let _ = conn.session.dispatch(intent.clone()).await;
        }
    }

    pub(super) async fn broadcast_editor_permissions(&self) {
        for editor in self.registry.live_view_editors() {
            editor.sync_live_permissions().await;
        }
    }

    pub(super) async fn broadcast_capabilities(&self) {
        let capabilities = self.capabilities();
        self.broadcast_connection_intent(ConnectionIntent::UpdateCapabilities { capabilities })
            .await;
    }

    pub(super) async fn broadcast_management_ops_capabilities(&self) {
        for subscriptions in self.registry.live_subscriptions() {
            subscriptions.sync_live_capabilities().await;
        }
        for routes in self.registry.live_routes() {
            routes.sync_live_capabilities().await;
        }
        for mgmt in self.registry.live_portable_managements() {
            mgmt.sync_live_capabilities().await;
        }
    }

    pub(super) async fn broadcast_capabilities_and_editors(&self) {
        let capabilities = self.capabilities();
        self.broadcast_connection_intent(ConnectionIntent::UpdateCapabilities { capabilities })
            .await;
        for activity in self.registry.live_activities() {
            activity.sync_live_capabilities().await;
        }
        for coord in self.registry.live_coordinators() {
            coord.sync_live_permissions().await;
        }
        self.broadcast_management_ops_capabilities().await;
        self.broadcast_editor_permissions().await;
    }

    pub(super) async fn on_action_receipt(
        &self,
        receipt: &CommandReceipt,
        rating_work_id: Option<String>,
    ) {
        let remote_sync = self.is_remote_sync_configured();
        if let Some(intent) = connection_intent_for_action_receipt(receipt, remote_sync) {
            if let ConnectionIntent::RecordLocalWrite {
                ref commit_id,
                ref local_version,
                remote_sync_configured,
            } = intent
            {
                self.record_tracked_commit(
                    commit_id.clone(),
                    local_version.clone(),
                    remote_sync_configured,
                );
            }
            self.broadcast_connection_intent(intent).await;
        }
        // Authoritatively propagate Work rating & Undo changes together with confirmed `ItemVersion`
        // across all open TroveUiView instances so each view refilters/resorts according to its own
        // predicate & order and preserves authoritative `(current_rating100, work_version)` for OCC.
        if let Some(work_id) = rating_work_id
            && (receipt.new_rating100.is_some() || receipt.rating_cleared)
        {
            let views = self.registry.live_views();
            for view in views {
                let _ = view
                    .session
                    .dispatch(ViewIntent::TargetedWorkInvalidatedVersioned {
                        work_id: work_id.clone(),
                        new_rating100: receipt.new_rating100,
                        new_version: receipt.confirmed_version.clone(),
                        removed_from_filter: false,
                    })
                    .await;
            }
        }
    }

    pub(super) async fn on_view_save(&self, commit_id: String, new_version: ItemVersion) {
        let remote_sync = self.is_remote_sync_configured();
        self.record_tracked_commit(commit_id.clone(), new_version.clone(), remote_sync);
        let intent = connection_intent_for_view_save(commit_id, new_version, remote_sync);
        self.broadcast_connection_intent(intent).await;
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn on_view_rerandomized(
        &self,
        source_session_id: &str,
        original_view_id: &str,
        source_alias: Option<BuiltinViewAlias>,
        persisted_view_id: Option<&str>,
        updated_spec: &ViewSpec,
        rerandomized_scope: Vec<String>,
        command_id: String,
        new_version: ItemVersion,
    ) {
        self.on_view_save(command_id, new_version.clone()).await;
        let effective_view_id = persisted_view_id.unwrap_or(original_view_id);
        let views = self.registry.live_views();
        for view in views {
            let Ok(snap) = view.session.current_view() else {
                continue;
            };
            if snap.session_id == source_session_id {
                continue;
            }
            let same_view = snap.view_id == effective_view_id
                || snap.view_id == original_view_id
                || (source_alias.is_some() && view.canonical_alias() == source_alias);
            if same_view {
                view.record_effective_spec(updated_spec.clone());
                let _ = view
                    .session
                    .dispatch(ViewIntent::DefinitionVersionedRefreshed {
                        view_id: effective_view_id.to_owned(),
                        spec: Box::new(updated_spec.clone()),
                        rerandomized_scope: Some(rerandomized_scope.clone()),
                        definition_version: Some(new_version.clone()),
                    })
                    .await;
            }
        }
    }

    pub(super) async fn close_remote_sync(&self) {
        let client = {
            let mut state = self
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.remote_sync.take().and_then(|peer| peer.client)
        };
        if let Some(client) = client {
            client.close().await;
        }
    }
}

pub(super) fn push_unique_session(
    out: &mut Vec<Arc<dyn ClosableSession>>,
    candidate: Arc<dyn ClosableSession>,
) {
    let ptr = Arc::as_ptr(&candidate) as *const ();
    if !out
        .iter()
        .any(|existing| (Arc::as_ptr(existing) as *const ()) == ptr)
    {
        out.push(candidate);
    }
}
