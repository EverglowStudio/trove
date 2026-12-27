//! Async SQLite / OPFS-SQLite workspace snapshot persistence with monotonic revision
//! ordering so a slow commit can never overwrite a newer workspace layout or clear a
//! newer persistence error.

use super::{
    Arc, BTreeMap, Mutex, UiFfiError, Weak, WorkspaceSnapshot,
    storage::SqliteJournalStoragePort,
};
use trove_ui::{
    CommandJournalStoragePort, DualClassCommandJournal, UiError,
    command_journal::JOURNAL_NS_WORKSPACE,
};

const DEFAULT_WORKSPACE_SLOT_KEY: &str = "workspace";

#[derive(Default)]
pub(super) struct WorkspaceFiles(Mutex<BTreeMap<String, Weak<WorkspaceStore>>>);

impl WorkspaceFiles {
    /// Open or reuse a `WorkspaceStore` bound to an explicit native SQLite path.
    pub fn open(&self, path: Option<&str>) -> Arc<WorkspaceStore> {
        let Some(path) = path else {
            return Arc::new(WorkspaceStore::ephemeral());
        };
        let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
        slots.retain(|_, writer| writer.strong_count() != 0);
        if let Some(current) = slots.get(path).and_then(Weak::upgrade) {
            return current;
        }
        let owner = Arc::new(WorkspaceStore::for_explicit_path(path));
        slots.insert(path.to_string(), Arc::downgrade(&owner));
        owner
    }

    /// Open or reuse a `WorkspaceStore` backed by the app's unified SQLite / OPFS-SQLite
    /// `DualClassCommandJournal` under `(JOURNAL_NS_WORKSPACE, slot_key)`.
    pub fn open_in_journal(
        &self,
        journal: DualClassCommandJournal,
        slot_key: &str,
    ) -> Arc<WorkspaceStore> {
        let map_key = format!("journal:{slot_key}");
        let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
        slots.retain(|_, writer| writer.strong_count() != 0);
        if let Some(current) = slots.get(&map_key).and_then(Weak::upgrade) {
            return current;
        }
        let owner = Arc::new(WorkspaceStore::for_journal(journal, slot_key.to_owned()));
        slots.insert(map_key, Arc::downgrade(&owner));
        owner
    }

    /// Close all live dedicated SQLite handles tracked by this registry.
    pub async fn close_all(&self) -> Vec<String> {
        let stores: Vec<Arc<WorkspaceStore>> = {
            let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
            slots.retain(|_, writer| writer.strong_count() != 0);
            slots.values().filter_map(Weak::upgrade).collect()
        };
        let mut errors = Vec::new();
        for store in stores {
            if let Err(err) = store.close().await {
                errors.push(format!("workspace store close failed: {err}"));
            }
        }
        errors
    }
}

#[derive(Default)]
struct Head {
    issued: u64,
    error: Option<String>,
}

enum WorkspaceBackend {
    Ephemeral,
    SharedJournal {
        journal: DualClassCommandJournal,
        slot_key: String,
    },
    #[cfg(not(target_arch = "wasm32"))]
    ExplicitNativePath {
        db_path: std::path::PathBuf,
        port: tokio::sync::Mutex<Option<Arc<SqliteJournalStoragePort>>>,
    },
    #[cfg(target_arch = "wasm32")]
    ExplicitWasmScope {
        scope_key: String,
        port: tokio::sync::Mutex<Option<Arc<SqliteJournalStoragePort>>>,
    },
}

pub(super) struct WorkspaceStore {
    head: Mutex<Head>,
    write_lock: tokio::sync::Mutex<()>,
    backend: WorkspaceBackend,
}

impl Default for WorkspaceStore {
    fn default() -> Self {
        Self::ephemeral()
    }
}

impl WorkspaceStore {
    pub fn ephemeral() -> Self {
        Self {
            head: Mutex::new(Head::default()),
            write_lock: tokio::sync::Mutex::new(()),
            backend: WorkspaceBackend::Ephemeral,
        }
    }

    pub fn for_journal(journal: DualClassCommandJournal, slot_key: String) -> Self {
        Self {
            head: Mutex::new(Head::default()),
            write_lock: tokio::sync::Mutex::new(()),
            backend: WorkspaceBackend::SharedJournal { journal, slot_key },
        }
    }

    pub fn for_explicit_path(path: &str) -> Self {
        #[cfg(not(target_arch = "wasm32"))]
        let backend = WorkspaceBackend::ExplicitNativePath {
            db_path: std::path::PathBuf::from(path),
            port: tokio::sync::Mutex::new(None),
        };
        #[cfg(target_arch = "wasm32")]
        let backend = WorkspaceBackend::ExplicitWasmScope {
            scope_key: path.to_owned(),
            port: tokio::sync::Mutex::new(None),
        };
        Self {
            head: Mutex::new(Head::default()),
            write_lock: tokio::sync::Mutex::new(()),
            backend,
        }
    }

    pub fn issue(&self) -> u64 {
        let mut head = self.head.lock().unwrap_or_else(|e| e.into_inner());
        head.issued = head
            .issued
            .checked_add(1)
            .expect("workspace revision exhausted");
        head.issued
    }

    fn current_issued(&self) -> u64 {
        self.head.lock().unwrap_or_else(|e| e.into_inner()).issued
    }

    pub fn last_error(&self) -> Option<String> {
        self.head
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .error
            .clone()
    }

    fn finish(&self, revision: u64, result: Result<(), String>) -> Option<String> {
        let mut head = self.head.lock().unwrap_or_else(|e| e.into_inner());
        if head.issued != revision {
            return None;
        }
        head.error = result.err();
        head.error.clone()
    }

    async fn resolve_storage_and_key(
        &self,
        fallback_path: &str,
    ) -> Result<Option<(Arc<dyn CommandJournalStoragePort>, String)>, String> {
        match &self.backend {
            WorkspaceBackend::Ephemeral => Ok(None),
            WorkspaceBackend::SharedJournal { journal, slot_key } => {
                Ok(Some((journal.storage().clone(), slot_key.clone())))
            }
            #[cfg(not(target_arch = "wasm32"))]
            WorkspaceBackend::ExplicitNativePath { db_path, port } => {
                let target = if db_path.as_os_str().is_empty() {
                    std::path::PathBuf::from(fallback_path)
                } else {
                    db_path.clone()
                };
                if target.is_dir() {
                    return Err(format!(
                        "workspace write failed (SQLite path is a directory: {})",
                        target.display()
                    ));
                }
                let mut slot = port.lock().await;
                if slot.is_none() {
                    let opened = SqliteJournalStoragePort::open_native(&target)
                        .await
                        .map_err(|err| format!("workspace write failed ({err})"))?;
                    *slot = Some(Arc::new(opened));
                }
                let arc_port: Arc<dyn CommandJournalStoragePort> =
                    slot.as_ref().expect("sqlite port initialized").clone();
                Ok(Some((arc_port, DEFAULT_WORKSPACE_SLOT_KEY.to_owned())))
            }
            #[cfg(target_arch = "wasm32")]
            WorkspaceBackend::ExplicitWasmScope { scope_key, port } => {
                let effective = if scope_key.trim().is_empty() {
                    fallback_path.to_owned()
                } else {
                    scope_key.clone()
                };
                let mut slot = port.lock().await;
                if slot.is_none() {
                    let opened = SqliteJournalStoragePort::open_opfs(effective.clone())
                        .await
                        .map_err(|err| format!("workspace write failed ({err})"))?;
                    *slot = Some(Arc::new(opened));
                }
                let arc_port: Arc<dyn CommandJournalStoragePort> =
                    slot.as_ref().expect("opfs sqlite port initialized").clone();
                Ok(Some((arc_port, DEFAULT_WORKSPACE_SLOT_KEY.to_owned())))
            }
        }
    }

    /// Asynchronously load a previously persisted [`WorkspaceSnapshot`] from SQLite / OPFS-SQLite.
    ///
    /// Returns `Ok(None)` if the database file or workspace slot does not yet exist.
    /// Fails closed on corrupt SQLite databases, directories, or invalid snapshot JSON.
    pub async fn load_snapshot(&self) -> Result<Option<WorkspaceSnapshot>, UiFfiError> {
        let raw = match &self.backend {
            WorkspaceBackend::Ephemeral => None,
            WorkspaceBackend::SharedJournal { journal, slot_key } => journal
                .storage()
                .load(JOURNAL_NS_WORKSPACE, slot_key)
                .await
                .map_err(UiFfiError::from)?,
            #[cfg(not(target_arch = "wasm32"))]
            WorkspaceBackend::ExplicitNativePath { db_path, port } => {
                if db_path.is_dir() {
                    return Err(UiFfiError::invalid_input(format!(
                        "workspace store path is a directory: {}",
                        db_path.display()
                    )));
                }
                if !db_path.exists() {
                    return Ok(None);
                }
                let mut slot = port.lock().await;
                if slot.is_none() {
                    let opened = SqliteJournalStoragePort::open_native(db_path)
                        .await
                        .map_err(UiFfiError::from)?;
                    *slot = Some(Arc::new(opened));
                }
                let sqlite = slot.as_ref().expect("sqlite port initialized").clone();
                sqlite
                    .load(JOURNAL_NS_WORKSPACE, DEFAULT_WORKSPACE_SLOT_KEY)
                    .await
                    .map_err(UiFfiError::from)?
            }
            #[cfg(target_arch = "wasm32")]
            WorkspaceBackend::ExplicitWasmScope { scope_key, port } => {
                let mut slot = port.lock().await;
                if slot.is_none() {
                    let opened = SqliteJournalStoragePort::open_opfs(scope_key.clone())
                        .await
                        .map_err(UiFfiError::from)?;
                    *slot = Some(Arc::new(opened));
                }
                let sqlite = slot.as_ref().expect("opfs sqlite port initialized").clone();
                sqlite
                    .load(JOURNAL_NS_WORKSPACE, DEFAULT_WORKSPACE_SLOT_KEY)
                    .await
                    .map_err(UiFfiError::from)?
            }
        };

        match raw {
            Some(json) if !json.trim().is_empty() => {
                let snap: WorkspaceSnapshot =
                    serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                Ok(Some(snap))
            }
            _ => Ok(None),
        }
    }

    /// Synchronous helper strictly for the deprecated legacy `open_workspace_with_store` handle
    /// (scheduled for atomic deletion in Barrier B2). Runs on an isolated helper thread so it
    /// never panics when invoked inside a single-threaded Tokio runtime.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn load_snapshot_blocking_legacy(
        path: &str,
    ) -> Result<Option<WorkspaceSnapshot>, UiFfiError> {
        let db_path = std::path::PathBuf::from(path);
        if db_path.is_dir() {
            return Err(UiFfiError::invalid_input(format!(
                "workspace store path is a directory: {}",
                db_path.display()
            )));
        }
        if !db_path.exists() {
            return Ok(None);
        }
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| UiFfiError::Internal {
                    message: format!("failed to initialize workspace loader runtime: {err}"),
                })?;
            rt.block_on(async move {
                let port = SqliteJournalStoragePort::open_native(&db_path)
                    .await
                    .map_err(UiFfiError::from)?;
                let loaded = port
                    .load(JOURNAL_NS_WORKSPACE, DEFAULT_WORKSPACE_SLOT_KEY)
                    .await
                    .map_err(UiFfiError::from);
                let _ = port.close().await;
                match loaded? {
                    Some(json) if !json.trim().is_empty() => {
                        let snap: WorkspaceSnapshot =
                            serde_json::from_str(&json).map_err(UiFfiError::invalid_json)?;
                        Ok(Some(snap))
                    }
                    _ => Ok(None),
                }
            })
        })
        .join()
        .map_err(|_| UiFfiError::Internal {
            message: "workspace snapshot loader thread panicked".into(),
        })?
    }

    /// Persist `snapshot` for `revision` asynchronously into SQLite / OPFS-SQLite.
    ///
    /// Never holds a sync mutex across `.await`, skips superseded revisions so late writes
    /// cannot clobber newer snapshots, and surfaces every storage failure explicitly.
    pub async fn persist(
        self: &Arc<Self>,
        revision: u64,
        path: &str,
        snapshot: &WorkspaceSnapshot,
    ) -> Option<String> {
        let payload = match serde_json::to_string(snapshot) {
            Ok(json) => json,
            Err(err) => {
                return self.finish(
                    revision,
                    Err(format!("workspace write failed (invalid snapshot: {err})")),
                );
            }
        };

        let _write_guard = self.write_lock.lock().await;
        if self.current_issued() != revision {
            return None;
        }

        let result = match self.resolve_storage_and_key(path).await {
            Ok(Some((storage, slot_key))) => {
                if self.current_issued() != revision {
                    return None;
                }
                storage
                    .save(JOURNAL_NS_WORKSPACE, &slot_key, Some(&payload))
                    .await
                    .map_err(|err| format!("workspace write failed ({err})"))
            }
            Ok(None) => Ok(()),
            Err(err) => Err(err),
        };
        self.finish(revision, result)
    }

    pub async fn close(&self) -> Result<(), UiError> {
        match &self.backend {
            WorkspaceBackend::Ephemeral | WorkspaceBackend::SharedJournal { .. } => Ok(()),
            #[cfg(not(target_arch = "wasm32"))]
            WorkspaceBackend::ExplicitNativePath { port, .. } => {
                if let Some(sqlite) = port.lock().await.take() {
                    sqlite.close().await?;
                }
                Ok(())
            }
            #[cfg(target_arch = "wasm32")]
            WorkspaceBackend::ExplicitWasmScope { port, .. } => {
                if let Some(sqlite) = port.lock().await.take() {
                    sqlite.close().await?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use rust_state::Feature;
    use trove_ui::WorkspaceSession;

    #[tokio::test]
    async fn late_writer_neither_replaces_the_final_layout_nor_clears_a_newer_failure() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("workspace.sqlite");
        let files = WorkspaceFiles::default();
        let writer = files.open(path.to_str());
        let second = files.open(path.to_str());

        let stale = writer.issue();
        let final_revision = second.issue();

        let mut final_snap = WorkspaceSession::new("ws-final").view();
        final_snap.closed = true;
        let mut stale_snap = WorkspaceSession::new("ws-stale").view();
        stale_snap.closed = false;

        assert!(
            second
                .persist(final_revision, path.to_str().unwrap(), &final_snap)
                .await
                .is_none()
        );
        assert!(
            writer
                .persist(stale, path.to_str().unwrap(), &stale_snap)
                .await
                .is_none()
        );

        let reloaded = second
            .load_snapshot()
            .await
            .expect("reload snapshot")
            .expect("persisted snapshot");
        assert_eq!(reloaded.workspace_id, "ws-final");
        assert!(reloaded.closed);

        let failure = second.issue();
        assert_eq!(
            second.finish(failure, Err("disk full".into())).as_deref(),
            Some("disk full")
        );
        assert!(writer.finish(final_revision, Ok(())).is_none());
        assert_eq!(writer.last_error().as_deref(), Some("disk full"));
        assert!(files.close_all().await.is_empty());
    }

    #[tokio::test]
    async fn workspace_store_shares_client_state_sqlite_journal_and_reloads_cleanly() {
        let root = tempfile::tempdir().unwrap();
        let db_path = root.path().join("client-state.sqlite");
        let sqlite = Arc::new(SqliteJournalStoragePort::open_native(&db_path).await.unwrap());
        let journal = DualClassCommandJournal::new(sqlite.clone());

        let files = WorkspaceFiles::default();
        let ws_store = files.open_in_journal(journal.clone(), "lib-a:ws-1");
        let snap = WorkspaceSession::new("ws-1").view();
        let rev = ws_store.issue();
        assert!(
            ws_store
                .persist(rev, "lib-a:ws-1", &snap)
                .await
                .is_none()
        );
        sqlite.close().await.unwrap();

        let reopened_sqlite = Arc::new(SqliteJournalStoragePort::open_native(&db_path).await.unwrap());
        let reopened_journal = DualClassCommandJournal::new(reopened_sqlite.clone());
        let reopened_ws = WorkspaceFiles::default().open_in_journal(reopened_journal, "lib-a:ws-1");
        let loaded = reopened_ws
            .load_snapshot()
            .await
            .expect("load from reopened sqlite")
            .expect("workspace snapshot persisted");
        assert_eq!(loaded.workspace_id, "ws-1");
        reopened_sqlite.close().await.unwrap();
    }
}
