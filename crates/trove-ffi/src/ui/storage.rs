//! Client state scope selection and UI adapters for command journal storage.

use super::UiFfiError;
use crate::library::runtime::LibraryBackingIdentity;
use rust_runtime::{SendOutsideWasm, SyncOutsideWasm};
use std::sync::Arc;
use trove_core::command_journal::{JournalError, SqliteJournal};
use trove_ui::{
    CommandJournalStoragePort, DualClassCommandJournal, JOURNAL_NS_COLUMN_PREFS,
    ListColumnPreferences, UiError, UiErrorCode, random_seed_fingerprint,
};

pub use super::journal_store::TroveUiCommandJournal;

/// Foreign-implemented portable storage port for hosts requiring custom persistence.
/// Supports atomic `load`, `save`, and `compare_and_swap` (CAS).
#[uniffi::export(foreign)]
pub trait UiStoragePort: SendOutsideWasm + SyncOutsideWasm {
    fn load(&self, namespace: String, key: String) -> Result<Option<String>, UiFfiError>;
    fn save(
        &self,
        namespace: String,
        key: String,
        payload: Option<String>,
    ) -> Result<(), UiFfiError>;
    fn compare_and_swap(
        &self,
        namespace: String,
        key: String,
        expected: Option<String>,
        next: Option<String>,
    ) -> Result<bool, UiFfiError>;
}

fn ffi_error_to_ui_error(err: UiFfiError) -> UiError {
    let code = match &err {
        UiFfiError::InvalidInput { .. } | UiFfiError::Serialization { .. } => {
            UiErrorCode::InvalidArgument
        }
        UiFfiError::NotFound { .. } => UiErrorCode::NotFound,
        UiFfiError::PermissionDenied { .. } => UiErrorCode::PermissionDenied,
        UiFfiError::Unauthenticated { .. } => UiErrorCode::Unauthenticated,
        UiFfiError::Conflict { .. } => UiErrorCode::Conflict,
        UiFfiError::VersionChanged { .. } => UiErrorCode::VersionChanged,
        UiFfiError::FailedPrecondition { .. } => UiErrorCode::FailedPrecondition,
        UiFfiError::Unavailable { .. } => UiErrorCode::Unavailable,
        UiFfiError::Unsupported { .. } => UiErrorCode::Unsupported,
        UiFfiError::Closed => UiErrorCode::Closed,
        UiFfiError::Internal { .. } => UiErrorCode::Internal,
    };
    UiError::new(code, err.to_string())
}

pub(super) struct ForeignStoragePortAdapter {
    port: Arc<dyn UiStoragePort>,
}

impl ForeignStoragePortAdapter {
    pub(super) fn new(port: Arc<dyn UiStoragePort>) -> Self {
        Self { port }
    }
}

impl CommandJournalStoragePort for ForeignStoragePortAdapter {
    fn load<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
    ) -> rust_runtime::BoxFuture<'a, Result<Option<String>, UiError>> {
        Box::pin(async move {
            self.port
                .load(namespace.to_owned(), key.to_owned())
                .map_err(ffi_error_to_ui_error)
        })
    }

    fn save<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        payload: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        Box::pin(async move {
            self.port
                .save(
                    namespace.to_owned(),
                    key.to_owned(),
                    payload.map(str::to_owned),
                )
                .map_err(ffi_error_to_ui_error)
        })
    }

    fn compare_and_swap<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        expected: Option<&'a str>,
        next: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<bool, UiError>> {
        Box::pin(async move {
            self.port
                .compare_and_swap(
                    namespace.to_owned(),
                    key.to_owned(),
                    expected.map(str::to_owned),
                    next.map(str::to_owned),
                )
                .map_err(ffi_error_to_ui_error)
        })
    }
}

fn journal_error(err: JournalError) -> UiError {
    match err {
        JournalError::InvalidArgument(message) => UiError::invalid_argument(message),
        JournalError::PermissionDenied(message) => UiError::permission_denied(message),
        JournalError::FailedPrecondition(message) => UiError::failed_precondition(message),
        JournalError::Unavailable(message) => UiError::new(UiErrorCode::Unavailable, message),
    }
}

fn push_len_prefixed(buf: &mut String, part: &str) {
    buf.push_str(&part.len().to_string());
    buf.push(':');
    buf.push_str(part);
    buf.push(';');
}

/// Deterministic 32-hex-char fingerprint built from `trove_ui::random_seed_fingerprint`
/// (which uses `blake3` unconditionally across native and `wasm32`).
fn deterministic_scope_digest(canonical: &str) -> String {
    format!(
        "{}{}",
        random_seed_fingerprint(&format!("ui-state-p0:{canonical}")),
        random_seed_fingerprint(&format!("ui-state-p1:{canonical}")),
    )
}

/// Build an unambiguous, collision-free scope key isolating client UI state per
/// `(backing_kind, library_or_remote_node, workspace_id)`.
pub fn client_state_scope_key(
    backing_kind: &str,
    library_or_node: &str,
    workspace_id: &str,
) -> String {
    let mut out = String::new();
    push_len_prefixed(&mut out, backing_kind);
    push_len_prefixed(&mut out, library_or_node);
    push_len_prefixed(&mut out, workspace_id);
    out
}

/// Derive the canonical, collision-free, opaque client-state scope string for a live
/// `TroveLibrary` backing `(LibraryBackingIdentity, workspace_id)`.
///
/// - Local native/OPFS libraries scope by `(owner_identity, root, workspace)`.
/// - Paired native/daemon libraries scope by `(owner_identity/sock, pairing_id, base_url, workspace)`.
/// - Remote HTTPS peer libraries scope by `(origin, workspace)`.
///
/// Returns an opaque `"scope:v1:<32-hex>"` fingerprint so host persistence keys and SQLite
/// metadata never leak raw filesystem paths, sockets, or server URLs while remaining
/// collision-free across distinct libraries sharing the same `workspace_id`.
pub(crate) fn canonical_scope_key_for_backing(
    backing: &LibraryBackingIdentity,
    workspace_id: &str,
) -> String {
    let mut out = String::new();
    match backing {
        #[cfg(unix)]
        LibraryBackingIdentity::NativeLocal {
            owner_identity,
            root,
            workspace,
        } => {
            push_len_prefixed(&mut out, "native-local");
            push_len_prefixed(&mut out, owner_identity);
            push_len_prefixed(&mut out, &root.to_string_lossy());
            push_len_prefixed(&mut out, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::NativePair {
            owner_identity,
            root,
            workspace,
            pairing_id,
            base_url,
        } => {
            push_len_prefixed(&mut out, "native-pair");
            push_len_prefixed(&mut out, owner_identity);
            push_len_prefixed(&mut out, &root.to_string_lossy());
            push_len_prefixed(&mut out, pairing_id);
            push_len_prefixed(&mut out, base_url);
            push_len_prefixed(&mut out, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::DaemonLocal {
            platform_sock,
            workspace,
        } => {
            push_len_prefixed(&mut out, "daemon-local");
            push_len_prefixed(&mut out, &platform_sock.to_string_lossy());
            push_len_prefixed(&mut out, workspace);
        }
        #[cfg(unix)]
        LibraryBackingIdentity::DaemonPair {
            management_sock,
            workspace,
            pairing_id,
            base_url,
        } => {
            push_len_prefixed(&mut out, "daemon-pair");
            push_len_prefixed(&mut out, &management_sock.to_string_lossy());
            push_len_prefixed(&mut out, pairing_id);
            push_len_prefixed(&mut out, base_url);
            push_len_prefixed(&mut out, workspace);
        }
        LibraryBackingIdentity::WebPeer { origin, workspace } => {
            push_len_prefixed(&mut out, "web-peer");
            push_len_prefixed(&mut out, origin);
            push_len_prefixed(&mut out, workspace);
        }
        #[cfg(target_arch = "wasm32")]
        LibraryBackingIdentity::WebOpfs {
            owner_identity,
            workspace,
        } => {
            push_len_prefixed(&mut out, "web-opfs");
            push_len_prefixed(&mut out, owner_identity);
            push_len_prefixed(&mut out, workspace);
        }
    }
    push_len_prefixed(&mut out, workspace_id);
    format!("scope:v1:{}", deterministic_scope_digest(&out))
}

/// Derive the canonical client-state scope key for a live `TroveLibrary` backing.
/// Delegates to [`canonical_scope_key_for_backing`] so `TroveLibrary` and `TroveUiApp`
/// always produce identical scopes for the same backing library and workspace.
pub(crate) fn scope_key_for_library(
    backing: &LibraryBackingIdentity,
    _node_id: &str,
    workspace_id: &str,
) -> String {
    canonical_scope_key_for_backing(backing, workspace_id)
}

/// Derive the default isolated client-state SQLite DB path (or OPFS URL on `wasm32`)
/// from `base_dir` and a canonical `scope_key`.
pub(crate) fn default_client_state_db_path_for_scope(
    base_dir: &str,
    scope_key: &str,
) -> Result<String, UiError> {
    if base_dir.trim().is_empty() || base_dir.contains('\0') {
        return Err(UiError::invalid_argument(
            "base_dir must be a non-empty valid directory path",
        ));
    }
    if scope_key.trim().is_empty() || scope_key.contains('\0') {
        return Err(UiError::invalid_argument("scope_key must be non-empty"));
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let digest = deterministic_scope_digest(scope_key);
        let path = std::path::Path::new(base_dir).join(format!("ui-state-{digest}.sqlite"));
        Ok(path.to_string_lossy().into_owned())
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = base_dir;
        Ok(opfs_client_state_db_url(scope_key))
    }
}

/// Derive the default isolated workspace-snapshot SQLite DB path (or OPFS URL on `wasm32`)
/// from `base_dir` and a canonical `scope_key`.
pub(crate) fn default_workspace_db_path_for_scope(
    base_dir: &str,
    scope_key: &str,
) -> Result<String, UiError> {
    if base_dir.trim().is_empty() || base_dir.contains('\0') {
        return Err(UiError::invalid_argument(
            "base_dir must be a non-empty valid directory path",
        ));
    }
    if scope_key.trim().is_empty() || scope_key.contains('\0') {
        return Err(UiError::invalid_argument("scope_key must be non-empty"));
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let digest = deterministic_scope_digest(scope_key);
        let path = std::path::Path::new(base_dir).join(format!("ui-workspace-{digest}.sqlite"));
        Ok(path.to_string_lossy().into_owned())
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = base_dir;
        let digest = deterministic_scope_digest(scope_key);
        Ok(format!("sqlite:trove-ui-workspace-{digest}.db"))
    }
}

/// Derive the isolated OPFS SQLite URL (`sqlite:trove-ui-state-<hash>.db`) for `scope_key`.
/// Portable across native and `wasm32` so scope isolation tests can assert deterministic URLs.
pub fn opfs_client_state_db_url(scope_key: &str) -> String {
    let digest = deterministic_scope_digest(scope_key);
    format!("sqlite:trove-ui-state-{digest}.db")
}

/// Derive the isolated native SQLite file path `<state_dir>/ui-state-<hash>.sqlite`
/// for `(library_identity, workspace_id)`.
#[cfg(not(target_arch = "wasm32"))]
pub fn scoped_native_db_path(
    state_dir: impl AsRef<std::path::Path>,
    library_identity: &str,
    workspace_id: &str,
) -> std::path::PathBuf {
    let scope = client_state_scope_key("native-scoped", library_identity, workspace_id);
    let digest = deterministic_scope_digest(&scope);
    state_dir.as_ref().join(format!("ui-state-{digest}.sqlite"))
}

/// Scoped UI adapter for the SQLite command journal.
pub struct SqliteJournalStoragePort(SqliteJournal);

impl SqliteJournalStoragePort {
    /// Eagerly open and validate a native file-backed SQLite journal database.
    /// Fails closed immediately if the path is a directory, read-only, or corrupt.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_native(db_path: impl AsRef<std::path::Path>) -> Result<Self, UiError> {
        let port = Self::lazy_native(db_path.as_ref().to_path_buf(), None)?;
        port.verify_open().await?;
        Ok(port)
    }

    /// Eagerly open and validate a native file-backed SQLite journal database at an explicit
    /// path while strictly writing and verifying canonical `scope_key` metadata fail-closed.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_native_scoped_file(
        db_path: impl AsRef<std::path::Path>,
        scope_key: &str,
    ) -> Result<Self, UiError> {
        if scope_key.trim().is_empty() || scope_key.contains('\0') {
            return Err(UiError::invalid_argument(
                "SQLite journal scope_key must be non-empty",
            ));
        }
        let port = Self::lazy_native(db_path.as_ref().to_path_buf(), Some(scope_key.to_owned()))?;
        port.verify_open().await?;
        Ok(port)
    }

    /// Eagerly open an isolated native SQLite database at `<state_dir>/ui-state-<hash>.sqlite`
    /// scoped strictly to `(library_identity, workspace_id)`.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_scoped_native(
        state_dir: impl AsRef<std::path::Path>,
        library_identity: &str,
        workspace_id: &str,
    ) -> Result<Self, UiError> {
        let port = Self::lazy_scoped_native(state_dir, library_identity, workspace_id)?;
        port.verify_open().await?;
        Ok(port)
    }

    /// Eagerly open an isolated native SQLite client-state database for a remote library scope
    /// `(remote_node_id, workspace_id)` under `state_dir`.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_remote_scoped_native(
        state_dir: impl AsRef<std::path::Path>,
        remote_node_id: &str,
        workspace_id: &str,
    ) -> Result<Self, UiError> {
        if remote_node_id.trim().is_empty() || workspace_id.trim().is_empty() {
            return Err(UiError::invalid_argument(
                "remote_node_id and workspace_id must be non-empty",
            ));
        }
        let scope = client_state_scope_key("remote-peer", remote_node_id.trim(), workspace_id);
        let digest = deterministic_scope_digest(&scope);
        let db_path = state_dir
            .as_ref()
            .join(format!("ui-remote-state-{digest}.sqlite"));
        let port = Self::lazy_native(db_path, Some(scope))?;
        port.verify_open().await?;
        Ok(port)
    }

    /// Eagerly open an ephemeral in-memory SQLite journal database (exercising real SeaORM/SeaQuery).
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_in_memory() -> Result<Self, UiError> {
        let port = Self::lazy_in_memory();
        port.verify_open().await?;
        Ok(port)
    }

    /// Construct a lazy native file-backed SQLite port for synchronous constructors.
    /// Performs upfront path/directory validation and opens/validates SQLite on first async use
    /// (failing closed on read-only or corrupt files; never degrades to in-memory).
    #[cfg(not(target_arch = "wasm32"))]
    pub fn lazy_native(
        db_path: std::path::PathBuf,
        scope_key: Option<String>,
    ) -> Result<Self, UiError> {
        SqliteJournal::lazy_native(db_path, scope_key)
            .map(Self)
            .map_err(journal_error)
    }

    /// Construct a lazy scoped native SQLite port at `<state_dir>/ui-state-<hash>.sqlite`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn lazy_scoped_native(
        state_dir: impl AsRef<std::path::Path>,
        library_identity: &str,
        workspace_id: &str,
    ) -> Result<Self, UiError> {
        if library_identity.trim().is_empty() || workspace_id.trim().is_empty() {
            return Err(UiError::invalid_argument(
                "library_identity and workspace_id must be non-empty",
            ));
        }
        let scope = client_state_scope_key("native-scoped", library_identity, workspace_id);
        let db_path = scoped_native_db_path(state_dir, library_identity, workspace_id);
        Self::lazy_native(db_path, Some(scope))
    }

    /// Construct a lazy in-memory SQLite port (used only when no durable path was requested on native).
    #[cfg(not(target_arch = "wasm32"))]
    pub fn lazy_in_memory() -> Self {
        Self(SqliteJournal::lazy_in_memory())
    }

    /// Construct a lazy OPFS SQLite port on `wasm32` keyed by `scope_key`.
    #[cfg(target_arch = "wasm32")]
    pub fn lazy_opfs(scope_key: String) -> Result<Self, UiError> {
        if scope_key.trim().is_empty() || scope_key.contains('\0') {
            return Err(UiError::invalid_argument(
                "OPFS SQLite journal scope_key must be non-empty",
            ));
        }
        let database_url = opfs_client_state_db_url(&scope_key);
        Ok(Self(SqliteJournal::lazy_opfs(database_url, scope_key)))
    }

    /// Eagerly open and validate an OPFS SQLite journal database on `wasm32`.
    #[cfg(target_arch = "wasm32")]
    pub async fn open_opfs(scope_key: String) -> Result<Self, UiError> {
        let port = Self::lazy_opfs(scope_key)?;
        port.verify_open().await?;
        Ok(port)
    }

    /// Return the configured SQLite URL (diagnostic/testing helper).
    pub fn database_url(&self) -> &str {
        self.0.database_url()
    }

    /// Return the configured native file path, if file-backed.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn file_path(&self) -> Option<&std::path::Path> {
        self.0.file_path()
    }

    /// Ensure the SQLite / OPFS SQLite database is open and its schema is valid.
    pub async fn verify_open(&self) -> Result<(), UiError> {
        self.0.verify_open().await.map_err(journal_error)
    }

    /// Close the SQLite / OPFS SQLite connection cleanly (checkpointing WAL on native and
    /// releasing the OPFS SAHPool VFS lease on `wasm32`).
    pub async fn close(&self) -> Result<(), UiError> {
        self.0.close().await.map_err(journal_error)
    }
}

impl CommandJournalStoragePort for SqliteJournalStoragePort {
    fn load<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
    ) -> rust_runtime::BoxFuture<'a, Result<Option<String>, UiError>> {
        Box::pin(async move { self.0.load(namespace, key).await.map_err(journal_error) })
    }

    fn save<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        payload: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        Box::pin(async move {
            self.0
                .save(namespace, key, payload)
                .await
                .map_err(journal_error)
        })
    }

    fn compare_and_swap<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        expected: Option<&'a str>,
        next: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<bool, UiError>> {
        Box::pin(async move {
            self.0
                .compare_and_swap(namespace, key, expected, next)
                .await
                .map_err(journal_error)
        })
    }
}

/// Construct the default production SQLite / OPFS-SQLite journal for a `TroveUiApp`.
///
/// - On Native: uses an isolated SQLite DB when `command_store_path` is provided (explicit file
///   path or `<state_dir>/ui-state-<hash>.sqlite` when a directory is passed), ALWAYS writing and
///   verifying the canonical `(backing_identity, workspace_id)` scope metadata even for explicit
///   filenames! Uses an in-memory SQLite DB when `None` (no durable path requested).
/// - On `wasm32`: ALWAYS uses an OPFS SQLite DB keyed cleanly by canonical `(backing_identity, workspace_id)`
///   — never degrades to in-memory!
pub(super) fn make_sqlite_journal_for_app(
    backing: &LibraryBackingIdentity,
    library_identity: &str,
    node_id: &str,
    workspace_id: &str,
    command_store_path: Option<&str>,
) -> Result<(DualClassCommandJournal, Arc<SqliteJournalStoragePort>), UiFfiError> {
    if let Some(path) = command_store_path
        && (path.trim().is_empty() || path.contains('\0'))
    {
        return Err(UiFfiError::invalid_input(
            "command_store_path must be a non-empty valid path",
        ));
    }
    let canonical_scope = scope_key_for_library(backing, node_id, workspace_id);
    let _ = library_identity;

    #[cfg(not(target_arch = "wasm32"))]
    let port = match command_store_path {
        Some(raw_path) => {
            let path = std::path::PathBuf::from(raw_path);
            let is_dir_target =
                path.is_dir() || raw_path.ends_with('/') || raw_path.ends_with('\\');
            if is_dir_target {
                let digest = deterministic_scope_digest(&canonical_scope);
                let db_path = path.join(format!("ui-state-{digest}.sqlite"));
                SqliteJournalStoragePort::lazy_native(db_path, Some(canonical_scope))?
            } else {
                // NEVER disable scope metadata verification on explicit filenames!
                SqliteJournalStoragePort::lazy_native(path, Some(canonical_scope))?
            }
        }
        None => SqliteJournalStoragePort::lazy_in_memory(),
    };

    #[cfg(target_arch = "wasm32")]
    let port = {
        let mut scope = canonical_scope;
        if let Some(extra_key) = command_store_path {
            push_len_prefixed(&mut scope, extra_key);
        }
        SqliteJournalStoragePort::lazy_opfs(scope)?
    };

    let arc_port = Arc::new(port);
    let journal = DualClassCommandJournal::new(arc_port.clone());
    Ok((journal, arc_port))
}

/// Construct a standalone SQLite / OPFS-SQLite `DualClassCommandJournal` for
/// `TroveUiApp::open_command_journal(Some(storage_dir))`.
/// ALWAYS verifies canonical scope metadata even when an explicit DB filename is passed.
pub(super) fn make_sqlite_or_memory_journal(
    storage_dir: Option<&str>,
    canonical_scope: &str,
) -> Result<DualClassCommandJournal, UiFfiError> {
    let Some(dir) = storage_dir else {
        #[cfg(not(target_arch = "wasm32"))]
        {
            return Ok(DualClassCommandJournal::new(Arc::new(
                SqliteJournalStoragePort::lazy_in_memory(),
            )));
        }
        #[cfg(target_arch = "wasm32")]
        {
            return Ok(DualClassCommandJournal::new(Arc::new(
                SqliteJournalStoragePort::lazy_opfs(canonical_scope.to_owned())?,
            )));
        }
    };
    if dir.trim().is_empty() || dir.contains('\0') {
        return Err(UiFfiError::invalid_input(
            "storage_dir must be a non-empty valid path",
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let path = std::path::PathBuf::from(dir);
        let looks_like_db_file = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| matches!(ext, "sqlite" | "sqlite3" | "db"));
        let port = if looks_like_db_file && !path.is_dir() {
            SqliteJournalStoragePort::lazy_native(path, Some(canonical_scope.to_owned()))?
        } else {
            let digest = deterministic_scope_digest(canonical_scope);
            let db_path = path.join(format!("ui-state-{digest}.sqlite"));
            SqliteJournalStoragePort::lazy_native(db_path, Some(canonical_scope.to_owned()))?
        };
        Ok(DualClassCommandJournal::new(Arc::new(port)))
    }
    #[cfg(target_arch = "wasm32")]
    {
        let mut scope = canonical_scope.to_owned();
        push_len_prefixed(&mut scope, dir);
        let port = SqliteJournalStoragePort::lazy_opfs(scope)?;
        Ok(DualClassCommandJournal::new(Arc::new(port)))
    }
}

pub(super) async fn load_column_preferences_from_journal(
    journal: &DualClassCommandJournal,
    scope_key: &str,
) -> Result<Option<String>, UiFfiError> {
    if scope_key.trim().is_empty() || scope_key.contains('\0') {
        return Err(UiFfiError::invalid_input(
            "column preference scope_key must be non-empty",
        ));
    }
    let Some(raw) = journal
        .storage()
        .load(JOURNAL_NS_COLUMN_PREFS, scope_key)
        .await
        .map_err(UiFfiError::from)?
    else {
        return Ok(None);
    };
    let parsed: ListColumnPreferences =
        serde_json::from_str(&raw).map_err(UiFfiError::invalid_json)?;
    serde_json::to_string(&parsed)
        .map(Some)
        .map_err(UiFfiError::serialization)
}

pub(super) async fn save_column_preferences_to_journal(
    journal: &DualClassCommandJournal,
    scope_key: &str,
    prefs_json: &str,
) -> Result<(), UiFfiError> {
    if scope_key.trim().is_empty() || scope_key.contains('\0') {
        return Err(UiFfiError::invalid_input(
            "column preference scope_key must be non-empty",
        ));
    }
    let parsed: ListColumnPreferences =
        serde_json::from_str(prefs_json).map_err(UiFfiError::invalid_json)?;
    let normalized = serde_json::to_string(&parsed).map_err(UiFfiError::serialization)?;
    journal
        .storage()
        .save(JOURNAL_NS_COLUMN_PREFS, scope_key, Some(&normalized))
        .await
        .map_err(UiFfiError::from)
}
