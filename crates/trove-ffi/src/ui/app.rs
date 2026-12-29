//! Top-level `TroveUiApp` factory borrowing an existing `TroveLibrary` connection and
//! wiring SQLite / OPFS-SQLite journal & workspace persistence, single-root coordinator
//! ownership, and unified child session shutdown.

#[cfg(unix)]
use super::app_state::LiveManagementRecord;
use super::{
    TroveUiCommandJournal, TroveUiCoordinatorHandle, TroveUiPortableManagement, TroveUiViewEditor,
    UiCloseReport, UiFfiError, UiManagementTransportCallback, UiSnapshotEnvelope, UiStoragePort,
    UiTaskRef,
    app_state::{
        AppCoordinator, AppTargetState, ChildRegistry, ManagementScope, RemoteSyncPeer,
        compute_library_identity,
    },
    journal_store::AppJournalCommandStore,
    portable_management, registry,
    storage::{self, SqliteJournalStoragePort},
    workspace_store,
};
use crate::library::{LibraryError, LibraryMediaOpenTarget, TroveLibrary, TroveLibraryMedia};
use futures::future::join_all;
use serde::Serialize;
#[cfg(unix)]
use std::sync::{Weak, atomic::AtomicU64};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;
use trove_core::library::{
    ItemVersion, Library,
    views::{
        ViewRecord, ViewSpec,
        presets::{AppBuiltinMountRefs, AppBuiltinViewPreset, app_builtin_views_with_refs},
    },
};
use trove_ui::{
    ActivityIntent, BuiltinViewAlias, DualClassCommandJournal, MediaSequenceSource,
    MediaSequenceWindow, UiError, VIEW_PAGE_SIZE, WorkspaceSession, WorkspaceSnapshot,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, list_persisted_views, resolve_media_sequence_for_source,
        resolve_view_reference,
    },
};
use weft_core::{ErrorCode, client::Client};

#[derive(Serialize)]
struct ViewListEnvelope {
    builtin: Vec<AppBuiltinViewPreset>,
    persisted: Vec<ViewRecord>,
}

impl ViewListEnvelope {
    async fn load(library: &Library) -> Result<String, UiFfiError> {
        let persisted = match list_persisted_views(library).await {
            Ok(records) => records,
            Err(err)
                if matches!(
                    err.code,
                    ErrorCode::NotFound | ErrorCode::FailedPrecondition
                ) =>
            {
                Vec::new()
            }
            Err(err) => return Err(UiFfiError::from(err)),
        };
        let mut builtin = app_builtin_views_with_refs(
            &AppBuiltinMountRefs::default(),
            CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
        );
        for preset in &mut builtin {
            if let Some(alias) = BuiltinViewAlias::from_alias(&preset.id) {
                let resolved = resolve_view_reference(library, alias.canonical_id()).await?;
                preset.spec = resolved.spec;
            }
        }
        serde_json::to_string(&ViewListEnvelope { builtin, persisted })
            .map_err(UiFfiError::serialization)
    }
}

#[derive(Serialize)]
struct ResolvedViewReferenceWire {
    view_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    persisted_item_id: Option<String>,
    #[serde(
        default,
        with = "trove_ui::item_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    definition_version: Option<ItemVersion>,
    spec: ViewSpec,
}

#[derive(Serialize)]
struct ResolvedMediaSequenceWire {
    window: MediaSequenceWindow,
    group_index: usize,
    member_index: usize,
}

async fn load_workspace_or_new_async(
    workspace_id: &str,
    ws_store: &workspace_store::WorkspaceStore,
) -> Result<WorkspaceSession, UiFfiError> {
    if let Some(snap) = ws_store.load_snapshot().await? {
        return Ok(WorkspaceSession::from_persisted_snapshot(snap));
    }
    Ok(WorkspaceSession::new(workspace_id))
}

/// Top-level UI session coordinator borrowing an existing `TroveLibrary` connection.
#[derive(uniffi::Object)]
pub struct TroveUiApp {
    pub(super) library: Arc<TroveLibrary>,
    pub(super) core_library: Arc<Library>,
    ui_client: Arc<tokio::sync::Mutex<Option<Client>>>,
    pub(super) node_id: String,
    pub(super) command_store: Arc<AppJournalCommandStore>,
    journal: Arc<Mutex<DualClassCommandJournal>>,
    workspace_files: Arc<workspace_store::WorkspaceFiles>,
    has_durable_journal_path: bool,
    closed: AtomicBool,
    pub(super) registry: Arc<ChildRegistry>,
    pub(super) coordinator: Arc<AppCoordinator>,
    #[cfg(unix)]
    online_media: Arc<tokio::sync::Mutex<Option<Arc<crate::TroveMediaBrowser>>>>,
    close_report: Mutex<Option<watch::Receiver<Option<UiCloseReport>>>>,
}

#[cfg(unix)]
#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveUiApp {
    /// A local device may run its own approved media plugins without a daemon.
    /// Existing remote handles and explicit write restrictions do not grant that authority.
    pub async fn online_media(&self) -> Result<Option<Arc<crate::TroveMediaBrowser>>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let mut browser = self.online_media.lock().await;
        let state = self
            .coordinator
            .target_state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.read_only_ceiling
            || !state.can_write_views
            || state.explicit_local_mgmt == Some(false)
            || self.library.native_host().is_none()
            || self.library.is_remote_media()
        {
            return Ok(None);
        }
        Ok(Some(
            browser
                .get_or_insert_with(|| {
                    crate::TroveMediaBrowser::with_management(
                        self.library.clone(),
                        Arc::downgrade(&self.coordinator),
                    )
                })
                .clone(),
        ))
    }

    pub async fn revoke_online_media(&self) -> Result<(), UiFfiError> {
        let mut slot = self.online_media.lock().await;
        let clean = if let Some(browser) = slot.as_ref() {
            browser.drain().await
        } else {
            true
        };
        slot.take();
        if !clean {
            return Err(UiFfiError::Internal {
                message: "media cleanup failed".into(),
            });
        }
        Ok(())
    }
}

#[uniffi::export]
impl TroveUiApp {
    /// Construct a `TroveUiApp` reusing an already-opened `TroveLibrary` connection.
    /// Never opens a second `TroveHost`, library SQLite database, or transport pool.
    ///
    /// Uses `SqliteJournalStoragePort` by default (Native SQLite or Web OPFS SQLite for both
    /// local OPFS libraries and remote HTTPS libraries) and fails closed on corrupt or read-only
    /// paths rather than silently degrading to in-memory storage.
    #[uniffi::constructor]
    pub fn from_library(
        library: Arc<TroveLibrary>,
        node_id: String,
        command_store_path: Option<String>,
    ) -> Result<Arc<Self>, UiFfiError> {
        if library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        if node_id.contains('\0') {
            return Err(UiFfiError::invalid_input("node_id must not contain NUL"));
        }
        let normalized_node = if node_id.trim().is_empty() {
            "local".to_owned()
        } else {
            node_id
        };
        if let Some(path) = &command_store_path
            && (path.trim().is_empty() || path.contains('\0'))
        {
            return Err(UiFfiError::invalid_input(
                "command_store_path must be a non-empty valid path",
            ));
        }

        let (core_lib, independent_client) = library.core_library();
        let core_library = Arc::new(core_lib);
        let registry = ChildRegistry::new();
        let local_management_authorized = library.has_management_sock();
        let library_is_remote = library.is_remote_media();
        let workspace_id = library.workspace_id().to_owned();
        let backing_identity = library.backing_identity();
        let library_identity = compute_library_identity(&backing_identity);

        let (initial_journal, sqlite_port) = storage::make_sqlite_journal_for_app(
            &backing_identity,
            &library_identity,
            &normalized_node,
            &workspace_id,
            command_store_path.as_deref(),
        )?;
        let has_durable_journal_path = cfg!(target_arch = "wasm32") || command_store_path.is_some();

        let coordinator = Arc::new(AppCoordinator {
            node_id: normalized_node.clone(),
            workspace_id: workspace_id.clone(),
            library_identity,
            library_is_remote,
            library: library.clone(),
            core_library: core_library.clone(),
            registry: registry.clone(),
            target_state: Mutex::new(AppTargetState {
                library_has_local_mgmt_sock: local_management_authorized,
                explicit_local_mgmt: None,
                explicit_remote_mgmt: None,
                explicit_mgmt_node_id: None,
                management_authority_epoch: 1,
                #[cfg(unix)]
                live_managements: BTreeMap::new(),
                #[cfg(unix)]
                live_imports: Weak::new(),
                remote_sync: None,
                read_only_ceiling: false,
                can_write_views: true,
            }),
            tracked_commits: Arc::new(Mutex::new(BTreeMap::new())),
            #[cfg(unix)]
            next_mgmt_handle_id: AtomicU64::new(1),
        });

        let journal = Arc::new(Mutex::new(initial_journal));
        let command_store = Arc::new(AppJournalCommandStore::new(
            journal.clone(),
            Some(sqlite_port),
            workspace_id,
        ));

        Ok(Arc::new(Self {
            library,
            core_library,
            ui_client: Arc::new(tokio::sync::Mutex::new(independent_client)),
            node_id: normalized_node,
            command_store,
            journal,
            workspace_files: Arc::new(workspace_store::WorkspaceFiles::default()),
            has_durable_journal_path,
            closed: AtomicBool::new(false),
            registry,
            coordinator,
            #[cfg(unix)]
            online_media: Arc::default(),
            close_report: Mutex::new(None),
        }))
    }

    /// Open a live `ViewEditorSession` wired directly to `DualClassCommandJournal`
    /// (SQLite / OPFS-SQLite Save-As CAS checkpoints).
    pub async fn open_view_editor(
        &self,
        existing_view_id: Option<String>,
        can_publish_mounts: bool,
    ) -> Result<Arc<TroveUiViewEditor>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let handle = TroveUiViewEditor::open(
            &self.core_library,
            &self.coordinator,
            &self.command_store,
            existing_view_id,
            can_publish_mounts,
        )
        .await?;
        self.registry.register_view_editor_async(&handle).await?;
        Ok(handle)
    }

    /// Open a unified Rust `TroveUiCoordinatorHandle` enforcing strict single-root ownership
    /// per workspace instance (`Idle -> Opening -> Active -> Closing -> Closed`) and async
    /// SQLite / OPFS-SQLite workspace & command journal persistence.
    pub async fn open_coordinator(
        &self,
        persisted_workspace_json: Option<String>,
        workspace_store_path: Option<String>,
    ) -> Result<Arc<TroveUiCoordinatorHandle>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let workspace_key = self.coordinator_workspace_key();
        let open_guard = self.registry.begin_open_coordinator(&workspace_key)?;
        if let Some(path) = &workspace_store_path
            && (path.trim().is_empty() || path.contains('\0'))
        {
            return Err(UiFfiError::invalid_input(
                "workspace_store_path must be a non-empty valid path",
            ));
        }

        let expected_scope = self.canonical_client_state_scope();
        let expected_ws = self.library.workspace_id();
        let (ws_store, effective_store_path) = match workspace_store_path {
            Some(path) => (
                self.workspace_files
                    .open(Some(&path), &expected_scope, expected_ws),
                Some(path),
            ),
            None if self.has_durable_journal_path => (
                self.workspace_files.open_in_journal(
                    self.command_store.current_journal(),
                    &workspace_key,
                    &expected_scope,
                    expected_ws,
                ),
                Some(workspace_key),
            ),
            None => (
                self.workspace_files
                    .open(None, &expected_scope, expected_ws),
                None,
            ),
        };

        let initial_workspace = match persisted_workspace_json {
            Some(json) => {
                // Accept either a scope-enveloped workspace snapshot or a raw WorkspaceSnapshot,
                // rejecting mismatched scope_key or workspace_id before hydration!
                let snap = if let Ok(env) =
                    serde_json::from_str::<workspace_store::ScopedWorkspaceEnvelope>(&json)
                {
                    if env.scope_key != expected_scope
                        || env.workspace_id != expected_ws
                        || env.snapshot.workspace_id != expected_ws
                    {
                        return Err(UiFfiError::PermissionDenied {
                            message: "persisted workspace snapshot scope mismatch".into(),
                        });
                    }
                    env.snapshot
                } else {
                    let snap: WorkspaceSnapshot =
                        serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                    if snap.workspace_id != expected_ws {
                        return Err(UiFfiError::PermissionDenied {
                            message: format!(
                                "persisted workspace snapshot belongs to workspace '{}', expected '{}'",
                                snap.workspace_id, expected_ws
                            ),
                        });
                    }
                    snap
                };
                WorkspaceSession::from_persisted_snapshot(snap)
            }
            None => load_workspace_or_new_async(expected_ws, &ws_store).await?,
        };

        let handle = TroveUiCoordinatorHandle::start(
            self.node_id.clone(),
            self.library.workspace_id().to_owned(),
            self.library.clone(),
            self.core_library.clone(),
            self.coordinator.clone(),
            self.command_store.clone(),
            ws_store,
            effective_store_path,
            initial_workspace,
        )
        .await?;
        match self.registry.activate_coordinator(open_guard, &handle) {
            Ok(_close_hook) => Ok(handle),
            Err((open_guard, err)) => {
                let _ = handle.close().await;
                open_guard.rollback();
                Err(err)
            }
        }
    }

    /// Open a portable management business core in R3 Host-Claim mode (Native + WASM, Sink 10b).
    pub fn open_portable_management(
        &self,
        management_node_id: Option<String>,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node, initial_auth, caps) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let initial_auth = state.authorize_target(&self.node_id, &node);
            let mut caps = state.capabilities(&self.node_id, self.coordinator.library_is_remote);
            match initial_auth {
                None => {
                    caps.local_management = false;
                    caps.remote_management = false;
                }
                Some((ManagementScope::Local, _)) => {
                    caps.remote_management = false;
                }
                Some((ManagementScope::Remote, _)) => {
                    caps.local_management = false;
                }
            }
            (node, initial_auth, caps)
        };
        let core = trove_ui::PortableManagementCore::start_host_claim(
            bound_node.clone(),
            self.library.workspace_id().to_owned(),
            caps,
        )?;
        let handle = TroveUiPortableManagement::from_core(
            core,
            self.coordinator.clone(),
            bound_node,
            initial_auth,
        );
        self.registry.try_register_portable_management(&handle)?;
        Ok(handle)
    }

    /// Open a portable management business core driven by a platform transport executor callback.
    #[uniffi::method(callback(
        path = "argument[1]",
        retention = retained,
        threading = may_cross_thread,
        reentrancy = allowed
    ))]
    pub fn open_portable_management_with_transport(
        &self,
        management_node_id: Option<String>,
        transport: Arc<dyn UiManagementTransportCallback>,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if let Some(node) = &management_node_id
            && node.contains('\0')
        {
            return Err(UiFfiError::invalid_input(
                "management_node_id must not contain NUL",
            ));
        }
        let (bound_node, initial_auth, caps) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let (_, _, mgmt_node) = state.effective_management(&self.node_id);
            let node = management_node_id
                .and_then(|s| {
                    let trimmed = s.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_owned())
                })
                .unwrap_or_else(|| mgmt_node.unwrap_or_else(|| self.node_id.clone()));
            let initial_auth = state.authorize_target(&self.node_id, &node);
            let mut caps = state.capabilities(&self.node_id, self.coordinator.library_is_remote);
            match initial_auth {
                None => {
                    caps.local_management = false;
                    caps.remote_management = false;
                }
                Some((ManagementScope::Local, _)) => {
                    caps.remote_management = false;
                }
                Some((ManagementScope::Remote, _)) => {
                    caps.local_management = false;
                }
            }
            (node, initial_auth, caps)
        };
        let executor =
            Arc::new(portable_management::ForeignManagementTransportExecutor::new(transport));
        let core = trove_ui::PortableManagementCore::start_with_transport(
            bound_node.clone(),
            self.library.workspace_id().to_owned(),
            caps,
            executor,
        )?;
        let handle = TroveUiPortableManagement::from_core(
            core,
            self.coordinator.clone(),
            bound_node,
            initial_auth,
        );
        self.registry.try_register_portable_management(&handle)?;
        Ok(handle)
    }

    /// Open a standalone dual-class command journal handle backed by Native SQLite or Web OPFS
    /// SQLite (or reusing this app's active journal when `storage_dir` is `None`).
    pub fn open_command_journal(
        &self,
        storage_dir: Option<String>,
    ) -> Result<Arc<TroveUiCommandJournal>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let journal = match storage_dir {
            Some(dir) => storage::make_sqlite_or_memory_journal(
                Some(&dir),
                &self.canonical_client_state_scope(),
            )?,
            None => self
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        };
        Ok(TroveUiCommandJournal::from_journal(journal))
    }

    /// Open a dual-class command journal backed by a foreign [`UiStoragePort`] callback.
    #[uniffi::method(callback(
        path = "argument[0]",
        retention = retained,
        threading = may_cross_thread,
        reentrancy = allowed
    ))]
    pub fn open_command_journal_with_port(
        &self,
        port: Arc<dyn UiStoragePort>,
    ) -> Result<Arc<TroveUiCommandJournal>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let adapter = Arc::new(storage::ForeignStoragePortAdapter::new(port));
        Ok(TroveUiCommandJournal::from_journal(
            DualClassCommandJournal::new(adapter),
        ))
    }

    /// Attach a custom [`UiStoragePort`] to this `TroveUiApp` instance for column preference
    /// and dual-class journal persistence (Sink 9b + Sink 10a).
    #[uniffi::method(callback(
        path = "argument[0]",
        retention = retained,
        threading = may_cross_thread,
        reentrancy = allowed
    ))]
    pub fn attach_storage_port(&self, port: Arc<dyn UiStoragePort>) -> Result<(), UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let adapter = Arc::new(storage::ForeignStoragePortAdapter::new(port));
        self.command_store
            .replace_journal(DualClassCommandJournal::new(adapter), None);
        Ok(())
    }

    /// Load normalized `ListColumnPreferences` JSON via Rust's unified storage port (Sink 9b).
    pub async fn load_list_column_preferences_json(
        &self,
        view_key: String,
    ) -> Result<Option<String>, UiFfiError> {
        let journal = self
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        storage::load_column_preferences_from_journal(&journal, &view_key).await
    }

    /// Validate and save `ListColumnPreferences` JSON via Rust's unified storage port (Sink 9b).
    pub async fn save_list_column_preferences_json(
        &self,
        view_key: String,
        prefs_json: String,
    ) -> Result<(), UiFfiError> {
        let journal = self
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        storage::save_column_preferences_to_journal(&journal, &view_key, &prefs_json).await
    }

    /// Resolve any view reference (persisted UUID or canonical built-in sidebar alias).
    pub async fn resolve_view_reference_json(
        &self,
        view_ref: String,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let resolved = self.coordinator.resolve_view_for_host(&view_ref).await?;
        let wire = ResolvedViewReferenceWire {
            view_id: resolved.view_id,
            persisted_item_id: resolved.persisted_item_id,
            definition_version: resolved.definition_version,
            spec: resolved.spec,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Resolve a full Rust-backed `MediaSequenceWindow` + anchored `(group_index, member_index)`.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_media_sequence_json(
        &self,
        session_id: String,
        query_generation: u64,
        source_json: String,
        anchor_row_id: Option<String>,
        anchor_member_index: Option<u32>,
        anchor_file_id: Option<String>,
        page_limit: Option<u32>,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let source: MediaSequenceSource =
            serde_json::from_str(&source_json).map_err(UiFfiError::invalid_json)?;
        let limit = page_limit.unwrap_or(VIEW_PAGE_SIZE).clamp(1, 128);
        let resolved = resolve_media_sequence_for_source(
            &self.core_library,
            &session_id,
            query_generation,
            source,
            anchor_row_id.as_deref(),
            anchor_member_index.map(|i| i as usize),
            anchor_file_id.as_deref(),
            limit,
        )
        .await?;
        let wire = ResolvedMediaSequenceWire {
            window: resolved.window,
            group_index: resolved.group_index,
            member_index: resolved.member_index,
        };
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Return the live dual-target routing & authorization status JSON.
    pub fn target_status_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.target_status_json()
    }

    /// Attach a distinct paired remote sync `TroveLibrary` independently from this app's primary Library.
    pub async fn attach_remote_sync_library(
        &self,
        remote_node_id: String,
        remote_library: Arc<TroveLibrary>,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let remote_node = remote_node_id.trim();
        if remote_node.is_empty() || remote_node.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "remote_node_id must be non-empty and valid",
            ));
        }
        if remote_node == self.node_id.trim() || self.library.same_backing_target(&remote_library) {
            return Err(UiFfiError::FailedPrecondition {
                message: "remote sync peer must have a distinct node_id and backing library target"
                    .into(),
            });
        }
        if remote_library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        if remote_library.workspace_id() != self.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "remote sync workspace '{}' does not match local workspace '{}'",
                    remote_library.workspace_id(),
                    self.library.workspace_id()
                ),
            });
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        remote_library.verify_pairing_live().await?;
        let (remote_core, independent_client) = remote_library.core_library();
        let (previous_client, status_json) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let prev = state.remote_sync.replace(RemoteSyncPeer {
                node_id: remote_node.to_owned(),
                library: remote_library,
                core_library: Arc::new(remote_core),
                client: independent_client,
            });
            let status_json = state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?;
            (prev.and_then(|p| p.client), status_json)
        };
        if let Some(client) = previous_client {
            client.close().await;
        }
        self.coordinator.broadcast_capabilities().await;
        Ok(status_json)
    }

    /// Detach any configured remote sync peer without disturbing local library browsing or writes.
    pub async fn detach_remote_sync_library(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let (previous_client, status_json) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let prev = state.remote_sync.take();
            let status_json = state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?;
            (prev.and_then(|p| p.client), status_json)
        };
        if let Some(client) = previous_client {
            client.close().await;
        }
        self.coordinator.broadcast_capabilities().await;
        Ok(status_json)
    }

    /// Update explicit local/remote management authorization state and broadcast live updates.
    pub async fn set_management_authorization(
        &self,
        local_management: bool,
        remote_management: bool,
        management_node_id: Option<String>,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let normalized_mgmt_node = management_node_id.and_then(|s| {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        });
        #[cfg(unix)]
        let mut to_close: Vec<Arc<TroveUiPortableManagement>> = Vec::new();
        #[cfg(unix)]
        let mut imports_to_close = None;
        let status_json = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.explicit_local_mgmt = Some(local_management);
            state.explicit_remote_mgmt = Some(remote_management);
            #[cfg(unix)]
            {
                if (!local_management || !remote_management)
                    && let Some(session) = state.live_imports.upgrade()
                {
                    session.revoke();
                    imports_to_close = Some(session);
                }
                let disabled_ids: Vec<u64> = state
                    .live_managements
                    .iter()
                    .filter(|(_, r)| {
                        (!r.is_remote && !local_management) || (r.is_remote && !remote_management)
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in disabled_ids {
                    if let Some(record) = state.live_managements.remove(&id)
                        && let Some(handle) = record.handle.upgrade()
                    {
                        to_close.push(handle);
                    }
                }
            }
            state.explicit_mgmt_node_id = if local_management || remote_management {
                normalized_mgmt_node
                    .or_else(|| state.explicit_mgmt_node_id.clone())
                    .or_else(|| local_management.then(|| self.node_id.clone()))
            } else {
                None
            };
            state.bump_management_authority_epoch();
            state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?
        };
        #[cfg(unix)]
        if let Some(session) = imports_to_close {
            session.close().await;
        }
        #[cfg(unix)]
        let media_close = if !local_management {
            self.revoke_online_media().await
        } else {
            Ok(())
        };
        #[cfg(unix)]
        for handle in to_close {
            handle.revoke_authorization();
            let _ = handle.close().await;
        }
        self.coordinator.broadcast_capabilities_and_editors().await;
        #[cfg(unix)]
        media_close?;
        Ok(status_json)
    }

    /// Enforce or lift a read-only ceiling across this `TroveUiApp`.
    pub async fn set_read_only_ceiling(&self, read_only: bool) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let status_json = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.read_only_ceiling != read_only {
                state.read_only_ceiling = read_only;
                state.bump_management_authority_epoch();
            }
            state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?
        };
        #[cfg(unix)]
        let media_close = if read_only {
            self.revoke_online_media().await
        } else {
            Ok(())
        };
        self.coordinator.broadcast_capabilities_and_editors().await;
        #[cfg(unix)]
        media_close?;
        Ok(status_json)
    }

    /// Update whether this `TroveUiApp` holds view-definition write authorization.
    pub async fn set_write_authorization(
        &self,
        can_write_views: bool,
    ) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        let status_json = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            state.can_write_views = can_write_views;
            state.target_status_json(
                &self.coordinator.node_id,
                &self.coordinator.workspace_id,
                self.coordinator.library_is_remote,
            )?
        };
        #[cfg(unix)]
        let media_close = if !can_write_views {
            self.revoke_online_media().await
        } else {
            Ok(())
        };
        for coord in self.registry.live_coordinators() {
            coord.sync_live_permissions().await;
        }
        self.coordinator.broadcast_editor_permissions().await;
        #[cfg(unix)]
        media_close?;
        Ok(status_json)
    }

    /// Resume a paused management job by `run_command_id`.
    pub async fn resume_job(
        &self,
        run_command_id: String,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if run_command_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "run_command_id must be non-empty",
            ));
        }
        if let Some(mgmt) = self.registry.live_portable_managements().into_iter().last() {
            let intent_json = serde_json::to_string(&ActivityIntent::ResumeJob { run_command_id })
                .map_err(UiFfiError::serialization)?;
            let snapshot_json = mgmt.dispatch_activity_json(intent_json).await?;
            return Ok(UiSnapshotEnvelope {
                instance_id: mgmt.instance_id().to_owned(),
                decision_json: None,
                sequence: 0,
                view_revision: 0,
                pending_revision: 0,
                event_cursor: 0,
                revision: 0,
                generation: 0,
                json: snapshot_json,
            });
        }
        Err(UiFfiError::FailedPrecondition {
            message: "no active management session attached".into(),
        })
    }

    /// Return combined builtin + persisted `trove:view` specs JSON.
    pub async fn list_views_json(&self) -> Result<String, UiFfiError> {
        let guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let library = self.core_library.clone();
        let task = rust_runtime::spawn(async move {
            let _guard = guard;
            Box::pin(ViewListEnvelope::load(&library)).await
        });
        let _cancel = task.cancellation_token().drop_guard();
        task.wait().await.map_err(|_| UiFfiError::Internal {
            message: "view list task stopped".into(),
        })?
    }

    /// Query `CatalogSearch/Readiness` over the active library connection and return JSON.
    pub async fn search_readiness_json(&self) -> Result<String, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        self.coordinator.verify_library_pairing_ffi().await?;
        let readiness = self
            .core_library
            .catalog()
            .search_readiness()
            .await
            .map_err(UiFfiError::from)?;
        serde_json::to_string(&readiness).map_err(UiFfiError::serialization)
    }

    /// Stable, opaque partition for host persistence.
    pub fn save_as_library_identity(&self) -> String {
        self.coordinator.library_identity.clone()
    }

    /// Return the canonical opaque client-state scope binding this app's backing library
    /// identity (local owner/root OR remote pairing/origin) together with `workspace_id`.
    pub fn canonical_client_state_scope(&self) -> String {
        self.library.canonical_client_state_scope()
    }

    /// Derive the default isolated client-state SQLite DB path under `base_dir` (or OPFS URL
    /// on `wasm32`) from Rust's canonical `(backing_identity, workspace_id)` scope.
    pub fn default_client_state_db_path(&self, base_dir: String) -> Result<String, UiFfiError> {
        let scope = self.canonical_client_state_scope();
        storage::default_client_state_db_path_for_scope(&base_dir, &scope).map_err(UiFfiError::from)
    }

    /// Derive the default isolated workspace-snapshot SQLite DB path under `base_dir` (or OPFS
    /// URL on `wasm32`) from Rust's canonical `(backing_identity, workspace_id)` scope.
    pub fn default_workspace_db_path(&self, base_dir: String) -> Result<String, UiFfiError> {
        let scope = self.canonical_client_state_scope();
        storage::default_workspace_db_path_for_scope(&base_dir, &scope).map_err(UiFfiError::from)
    }

    /// Open any fixed-version file Item directly via the underlying `TroveLibrary::open_media_target`.
    pub async fn open_media_target(
        &self,
        target: LibraryMediaOpenTarget,
    ) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(LibraryError::Closed);
        }
        self.library.open_media_target(target).await
    }

    /// Return any unsettled claimed management tasks retained by `TroveUiApp` as full 4-tuple
    /// `UiTaskRef` JSON (`[{"instance_id", "session_id", "generation", "task_id"}]`).
    pub fn unsettled_management_tasks_json(&self) -> Result<String, UiFfiError> {
        let items: Vec<UiTaskRef> = self.registry.unsettled_retained_tasks();
        serde_json::to_string(&items).map_err(UiFfiError::serialization)
    }

    /// Acknowledge host-side cancellation of a claimed management task retained in `ChildRegistry`,
    /// strictly validating ALL 4 fields of `UiTaskRef` (`instance_id`, `session_id`, `generation`,
    /// `task_id`) against the exact retained session instance.
    pub fn acknowledge_retained_management_cancellation(
        &self,
        task: UiTaskRef,
    ) -> Result<bool, UiFfiError> {
        self.registry.acknowledge_retained_task(&task)
    }

    /// Gracefully and idempotently drain all active child UI sessions (including watch tasks,
    /// durable SQLite/OPFS journal flushes, and SQLite/OPFS handle shutdown).
    pub async fn close(&self) -> UiCloseReport {
        let mut rx = {
            let mut slot = self
                .close_report
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(existing) = slot.as_ref() {
                existing.clone()
            } else {
                self.closed.store(true, Ordering::Release);
                self.registry.mark_closing();
                let (tx, rx) = watch::channel(None);
                *slot = Some(rx.clone());
                let registry = self.registry.clone();
                let coordinator = self.coordinator.clone();
                let ui_client = self.ui_client.clone();
                let command_store = self.command_store.clone();
                let workspace_files = self.workspace_files.clone();
                #[cfg(unix)]
                let online_media = self.online_media.clone();
                let handle = rust_runtime::spawn(async move {
                    registry.wait_factories_drained().await;
                    let mut errors = Vec::new();
                    #[cfg(unix)]
                    if let Some(browser) = online_media.lock().await.take()
                        && !browser.drain().await
                    {
                        errors.push("media cleanup failed".into());
                    }
                    let live_children = registry.take_all_for_close();
                    let child_reports =
                        join_all(live_children.iter().map(|c| c.close_erased())).await;
                    for report in child_reports {
                        if !report.clean {
                            errors.extend(report.errors);
                        }
                    }
                    loop {
                        let orphans = registry.take_orphans();
                        if orphans.is_empty() {
                            break;
                        }
                        let orphan_reports =
                            join_all(orphans.iter().map(|c| c.close_erased())).await;
                        for report in orphan_reports {
                            if !report.clean {
                                errors.extend(report.errors);
                            }
                        }
                    }
                    for err in command_store.take_journal_errors() {
                        if !errors.contains(&err) {
                            errors.push(err);
                        }
                    }
                    for err in workspace_files.close_all().await {
                        if !errors.contains(&err) {
                            errors.push(err);
                        }
                    }
                    if let Err(err) = command_store.close().await {
                        errors.push(format!("command journal close failed: {err}"));
                    }
                    coordinator.close_remote_sync().await;
                    if let Some(client) = ui_client.lock().await.take() {
                        client.close().await;
                    }
                    let report = UiCloseReport {
                        clean: errors.is_empty(),
                        errors,
                    };
                    let _ = tx.send(Some(report));
                });
                drop(handle);
                rx
            }
        };

        loop {
            if let Some(report) = rx.borrow().clone() {
                return report;
            }
            if rx.changed().await.is_err() {
                return rx.borrow().clone().unwrap_or(UiCloseReport {
                    clean: false,
                    errors: vec!["application close task terminated unexpectedly".into()],
                });
            }
        }
    }
}

/// Pure-Rust single-root coordinator lifecycle hooks and storage inspection helpers (non-UniFFI).
impl TroveUiApp {
    /// Return the stable workspace-instance key governing this app's single coordinator root slot.
    pub fn coordinator_workspace_key(&self) -> String {
        format!(
            "{}:{}",
            self.coordinator.library_identity, self.coordinator.workspace_id
        )
    }

    /// Inspect the current factory root state machine phase for this app's workspace instance.
    pub fn coordinator_root_phase(&self) -> registry::CoordinatorRootPhase {
        self.registry
            .coordinator_root_phase(&self.coordinator_workspace_key())
    }

    /// Expose the root registry's `register_closing` hook for `TroveUiCoordinatorHandle::close()`.
    pub fn register_coordinator_closing(&self, instance_id: &str) -> Result<(), UiFfiError> {
        self.registry
            .register_coordinator_closing(&self.coordinator_workspace_key(), instance_id)
    }

    /// Expose the root registry's `mark_closed` hook for `TroveUiCoordinatorHandle::close()`.
    pub fn mark_coordinator_closed(&self, instance_id: &str) -> Result<(), UiFfiError> {
        self.registry
            .mark_coordinator_closed(&self.coordinator_workspace_key(), instance_id)
    }

    /// Drive the active coordinator root through `Active -> Closing -> CloseBarrier -> Closed`.
    pub async fn close_active_coordinator(&self) -> Option<UiCloseReport> {
        let workspace_key = self.coordinator_workspace_key();
        let (_hook, coord) = self.registry.active_coordinator_hook(&workspace_key)?;
        Some(coord.close().await)
    }

    /// Return the underlying SQLite / OPFS-SQLite storage port if active (non-UniFFI helper).
    pub fn sqlite_journal_storage_port(&self) -> Option<Arc<SqliteJournalStoragePort>> {
        self.command_store.sqlite_port()
    }

    /// Return the most recent journal persistence/settlement error recorded on this app.
    pub fn last_journal_error(&self) -> Option<UiError> {
        self.command_store.last_journal_error()
    }
}

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveUiApp {
    /// Open a unified `TroveUiPortableManagement` session backed directly by a local daemon
    /// `management.sock` Connect RPC transport (`ManagementTransportKind::UnixUds`).
    pub fn open_portable_management_unix(
        &self,
        management_sock: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if !crate::library::valid_scope_pub(&workspace_id) {
            return Err(UiFfiError::invalid_input("invalid workspace_id"));
        }
        if workspace_id != self.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.library.workspace_id()
                ),
            });
        }
        let (mut caps, read_only) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_local_mgmt == Some(false) {
                return Err(UiFfiError::PermissionDenied {
                    message: "local management authorization is explicitly disabled".into(),
                });
            }
            (
                state.capabilities(&self.node_id, self.coordinator.library_is_remote),
                state.read_only_ceiling,
            )
        };
        caps.local_management = !read_only;
        caps.remote_management = false;
        let (client_handle, backend) =
            crate::library::daemon::unix_management_client(&management_sock)?;
        let handle_id = self.coordinator.next_management_handle_id();
        let on_close_coord = self.coordinator.clone();
        let on_close: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            {
                let mut state = on_close_coord
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                state.live_managements.remove(&handle_id);
                state.bump_management_authority_epoch();
            }
            if tokio::runtime::Handle::try_current().is_ok() {
                let broadcast_coord = on_close_coord.clone();
                let _ = rust_runtime::spawn(async move {
                    broadcast_coord.broadcast_capabilities_and_editors().await;
                });
            }
        });
        let authority = if self.library.matches_management_socket(&management_sock) {
            portable_management::native_transport::ProgressAuthority::Local(self.library.clone())
        } else {
            portable_management::native_transport::ProgressAuthority::Independent
        };
        let guarded_backend = Arc::new(
            portable_management::native_transport::LivePairingManagementBackend {
                inner: Arc::new(backend),
                authority,
            },
        );
        let core = trove_ui::PortableManagementCore::start_with_backend(
            self.node_id.clone(),
            workspace_id,
            caps,
            trove_ui::ManagementTransportKind::UnixUds,
            guarded_backend,
            Some(self.core_library.clone()),
            Arc::new(trove_management::runtime_unix_ms),
        )?;
        let handle = TroveUiPortableManagement::from_core_unix(
            core,
            self.coordinator.clone(),
            self.node_id.clone(),
            None,
            None,
            Some(client_handle),
            Some(on_close),
        );
        self.registry.try_register_portable_management(&handle)?;
        let (denied_after_connect, live_auth) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_local_mgmt == Some(false) {
                (true, None)
            } else {
                state.live_managements.insert(
                    handle_id,
                    LiveManagementRecord {
                        is_remote: false,
                        node_id: self.node_id.clone(),
                        handle: Arc::downgrade(&handle),
                    },
                );
                state.bump_management_authority_epoch();
                let auth = state.authorize_target(&self.node_id, &self.node_id);
                (false, auth)
            }
        };
        if denied_after_connect {
            if tokio::runtime::Handle::try_current().is_ok() {
                let to_close = handle.clone();
                let _ = rust_runtime::spawn(async move {
                    let _ = to_close.close().await;
                });
            }
            return Err(UiFfiError::PermissionDenied {
                message: "local management authorization is explicitly disabled".into(),
            });
        }
        handle.refresh_bound_authority(live_auth);
        let _ = handle.sync_live_capabilities_sync();
        if tokio::runtime::Handle::try_current().is_ok() {
            let broadcast_coord = self.coordinator.clone();
            let _ = rust_runtime::spawn(async move {
                broadcast_coord.broadcast_capabilities_and_editors().await;
            });
        }
        Ok(handle)
    }

    /// Open a unified `TroveUiPortableManagement` session over an active direct paired HTTPS
    /// Library connection using an explicit separate NAS management authorization token.
    pub fn open_portable_management_paired(
        &self,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let handle = self.open_portable_management_paired_inner(
            self.node_id.clone(),
            self.library.clone(),
            management_token,
            workspace_id,
        )?;
        if tokio::runtime::Handle::try_current().is_ok() {
            let paired_lib = self.library.clone();
            let weak_handle = Arc::downgrade(&handle);
            let _ = rust_runtime::spawn(async move {
                if paired_lib.verify_pairing_live().await.is_err()
                    && let Some(h) = weak_handle.upgrade()
                {
                    h.revoke_authorization();
                    let _ = h.close().await;
                }
            });
        }
        Ok(handle)
    }

    /// Open a unified `TroveUiPortableManagement` session targeting a separate paired HTTPS
    /// `TroveLibrary` independently of this app's local Library.
    pub async fn open_portable_management_paired_library(
        &self,
        management_node_id: String,
        paired_library: Arc<TroveLibrary>,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if management_node_id.trim().is_empty() || management_node_id.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "management_node_id must be non-empty and valid",
            ));
        }
        if paired_library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        self.coordinator.verify_library_pairing_ffi().await?;
        paired_library.verify_pairing_live().await?;
        self.open_portable_management_paired_inner(
            management_node_id.trim().to_owned(),
            paired_library,
            management_token,
            workspace_id,
        )
    }
}

#[cfg(unix)]
impl TroveUiApp {
    fn open_portable_management_paired_inner(
        &self,
        management_node_id: String,
        paired_library: Arc<TroveLibrary>,
        management_token: String,
        workspace_id: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self.registry.enter_factory(&self.library)?;
        if !crate::library::valid_scope_pub(&workspace_id) || management_token.trim().is_empty() {
            return Err(UiFfiError::invalid_input(
                "invalid workspace_id or management_token",
            ));
        }
        let (mut caps, read_only) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                return Err(UiFfiError::PermissionDenied {
                    message: "remote management authorization is explicitly disabled".into(),
                });
            }
            (
                state.capabilities(&self.node_id, self.coordinator.library_is_remote),
                state.read_only_ceiling,
            )
        };
        caps.local_management = false;
        caps.remote_management = !read_only;
        if workspace_id != self.library.workspace_id()
            || workspace_id != paired_library.workspace_id()
        {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.library.workspace_id()
                ),
            });
        }
        let backend = trove_host::browser_capture::paired_management_client(
            paired_library.client(),
            &management_token,
        )
        .map_err(|_| {
            UiFfiError::invalid_input(
                "paired management requires a direct authenticated HTTPS connection and distinct management token",
            )
        })?;
        let handle_id = self.coordinator.next_management_handle_id();
        let on_close_coord = self.coordinator.clone();
        let on_close: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            {
                let mut state = on_close_coord
                    .target_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                state.live_managements.remove(&handle_id);
                state.bump_management_authority_epoch();
            }
            if tokio::runtime::Handle::try_current().is_ok() {
                let broadcast_coord = on_close_coord.clone();
                let _ = rust_runtime::spawn(async move {
                    broadcast_coord.broadcast_capabilities_and_editors().await;
                });
            }
        });
        let guarded_backend = Arc::new(
            portable_management::native_transport::LivePairingManagementBackend {
                inner: Arc::new(backend),
                authority: portable_management::native_transport::ProgressAuthority::Paired(
                    paired_library.clone(),
                    management_token.into(),
                ),
            },
        );
        let core = trove_ui::PortableManagementCore::start_with_backend(
            management_node_id.clone(),
            workspace_id,
            caps,
            trove_ui::ManagementTransportKind::HttpsConnect,
            guarded_backend,
            Some(self.core_library.clone()),
            Arc::new(trove_management::runtime_unix_ms),
        )?;
        let handle = TroveUiPortableManagement::from_core_unix(
            core,
            self.coordinator.clone(),
            management_node_id.clone(),
            None,
            Some(paired_library),
            None,
            Some(on_close),
        );
        self.registry.try_register_portable_management(&handle)?;
        let (denied_after_connect, live_auth) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                (true, None)
            } else {
                state.live_managements.insert(
                    handle_id,
                    LiveManagementRecord {
                        is_remote: true,
                        node_id: management_node_id.clone(),
                        handle: Arc::downgrade(&handle),
                    },
                );
                state.bump_management_authority_epoch();
                let auth = state.authorize_target(&self.node_id, &management_node_id);
                (false, auth)
            }
        };
        if denied_after_connect {
            if tokio::runtime::Handle::try_current().is_ok() {
                let to_close = handle.clone();
                let _ = rust_runtime::spawn(async move {
                    let _ = to_close.close().await;
                });
            }
            return Err(UiFfiError::PermissionDenied {
                message: "remote management authorization is explicitly disabled".into(),
            });
        }
        handle.refresh_bound_authority(live_auth);
        let _ = handle.sync_live_capabilities_sync();
        if tokio::runtime::Handle::try_current().is_ok() {
            let broadcast_coord = self.coordinator.clone();
            let _ = rust_runtime::spawn(async move {
                broadcast_coord.broadcast_capabilities_and_editors().await;
            });
        }
        Ok(handle)
    }
}

#[cfg(all(test, unix))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_editor_reopens_pending_save_as_on_swift_worker_stack() {
    use trove_core::library::views::{VIEW_SPEC_VERSION, ViewLayout, ViewPresentation, ViewSource};
    use trove_ui::{PendingSaveAsCommand, PendingSaveAsKey};

    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("library").display().to_string(),
        "ws-p101".into(),
    )
    .await
    .unwrap();
    let app = TroveUiApp::from_library(
        library.clone(),
        "node-p101".into(),
        Some(dir.path().join("journal.sqlite").display().to_string()),
    )
    .unwrap();
    let journal = app.open_command_journal(None).unwrap();
    let key = PendingSaveAsKey::new("ws-p101", Some("builtin:recent_imports".into()));
    let command = PendingSaveAsCommand {
        command_id: "cmd-p101-unapplied-001".into(),
        source_item_id: None,
        new_name: "P1-01 Unapplied Copy".into(),
        spec: ViewSpec {
            version: VIEW_SPEC_VERSION,
            name: "P1-01 Unapplied Copy".into(),
            source: ViewSource::Works,
            query: Default::default(),
            presentation: ViewPresentation {
                layout: ViewLayout::List,
                fields: Vec::new(),
                inspector: Vec::new(),
            },
            actions: Vec::new(),
            mount: None,
        },
        awaiting_reconcile: true,
        reason: Some("timeout_before_reopen".into()),
    };
    let ticket = journal
        .prepare_save_as_checkpoint_json(
            app.save_as_library_identity(),
            "tok-p101".into(),
            serde_json::to_string(&key).unwrap(),
            serde_json::to_string(&command).unwrap(),
        )
        .await
        .unwrap();
    journal
        .commit_save_as_checkpoint_json(ticket)
        .await
        .unwrap();

    // Poll the full factory on a foreign worker, including the initial published snapshot.
    let runtime = tokio::runtime::Handle::current();
    let worker_app = app.clone();
    let editor = std::thread::Builder::new()
        .stack_size(512 * 1024)
        .spawn(move || {
            runtime.block_on(worker_app.open_view_editor(Some("recent_imports".into()), false))
        })
        .unwrap()
        .join()
        .unwrap()
        .unwrap();
    let snapshot = editor.session.current_view().unwrap();
    assert_eq!(snapshot.pending_save_as, Some(command));
    assert!(editor.close().await.clean);
    assert!(app.close().await.clean);
    assert_eq!(library.close().await.first_error, None);
}
