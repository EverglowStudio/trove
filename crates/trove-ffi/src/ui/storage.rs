//! Unified async SQLite / OPFS-SQLite storage port powering list column preferences (Sink 9b),
//! dual-class command journal (Sink 10a / P1-06), and workspace snapshot persistence.
//!
//! All SQL statements are constructed strictly via SeaORM entities and SeaQuery builders
//! (zero raw SQL strings). Native targets persist to isolated SQLite database files using
//! `weft_storage::Store` (WAL + `BEGIN IMMEDIATE`), and `wasm32-unknown-unknown` targets
//! persist to OPFS SQLite via `weft_storage::Store` (`sqlite-wasm-vfs` SAHPool lease
//! refcounting) for both local OPFS libraries and remote HTTPS peer libraries.

use super::UiFfiError;
use crate::library::runtime::LibraryBackingIdentity;
use rust_runtime::{SendOutsideWasm, SyncOutsideWasm};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseConnection, DbBackend, DbErr, EntityTrait, Schema,
    Set, SqliteTransactionMode, TransactionOptions, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use std::sync::Arc;
use trove_ui::{
    CommandJournalStoragePort, DualClassCommandJournal, JOURNAL_NS_COLUMN_PREFS,
    ListColumnPreferences, UiError, UiErrorCode, random_seed_fingerprint,
};
use weft_storage::{Store, StoreError};

pub use super::journal_store::TroveUiCommandJournal;

const JOURNAL_SCHEMA_VERSION: i32 = 1;
const JOURNAL_META_ROW_ID: i32 = 1;

mod meta_entity {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_ui_client_meta")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub schema_version: i32,
        pub scope_key: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod kv_entity {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_ui_journal_kv")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub slot_key: String,
        pub payload: String,
        pub revision: i64,
        pub updated_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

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

fn map_db_err(context: &str, err: DbErr) -> UiError {
    UiError::new(UiErrorCode::Unavailable, format!("{context}: {err}"))
}

fn map_store_err(context: &str, err: StoreError) -> UiError {
    let code = match &err {
        StoreError::InvalidDatabase => UiErrorCode::InvalidArgument,
        StoreError::Schema | StoreError::Fenced => UiErrorCode::FailedPrecondition,
        StoreError::Database(_) | StoreError::BrowserStorage | StoreError::Cleanup { .. } => {
            UiErrorCode::Unavailable
        }
    };
    UiError::new(code, format!("{context}: {err}"))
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
        return Err(UiError::invalid_argument(
            "scope_key must be non-empty",
        ));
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
        return Err(UiError::invalid_argument(
            "scope_key must be non-empty",
        ));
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

#[cfg(not(target_arch = "wasm32"))]
fn sqlite_file_url(path: &std::path::Path) -> Result<String, UiError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|err| {
                UiError::new(
                    UiErrorCode::Unavailable,
                    format!("failed to resolve current directory for sqlite journal: {err}"),
                )
            })?
            .join(path)
    };
    let file_url = url::Url::from_file_path(&abs).map_err(|()| {
        UiError::invalid_argument(format!(
            "invalid SQLite journal file path: {}",
            abs.display()
        ))
    })?;
    Ok(format!("sqlite://{}?mode=rwc", file_url.path()))
}

async fn bootstrap_journal_schema(
    conn: &DatabaseConnection,
    expected_scope: Option<&str>,
) -> Result<(), UiError> {
    let tx = weft_storage::db!(conn.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
    .map_err(|err| map_db_err("failed to begin SQLite journal bootstrap transaction", err))?;

    let result = async {
        let tables_query = Query::select()
            .column(Alias::new("name"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("table"))
            .to_owned();
        let rows = weft_storage::db!(tx.query_all(&tables_query))
            .map_err(|err| map_db_err("failed to inspect SQLite journal schema", err))?;
        let mut has_meta = false;
        let mut has_kv = false;
        for row in rows {
            let name: String = row
                .try_get("", "name")
                .map_err(|err| map_db_err("failed to decode sqlite_schema table name", err))?;
            if name == "trove_ui_client_meta" {
                has_meta = true;
            } else if name == "trove_ui_journal_kv" {
                has_kv = true;
            }
        }

        if has_meta {
            if !has_kv {
                return Err(UiError::failed_precondition(
                    "SQLite UI journal schema is corrupt: missing trove_ui_journal_kv table",
                ));
            }
            let meta = weft_storage::db!(meta_entity::Entity::find_by_id(JOURNAL_META_ROW_ID).one(&tx))
                .map_err(|err| map_db_err("failed to read SQLite journal metadata", err))?
                .ok_or_else(|| {
                    UiError::failed_precondition(
                        "SQLite UI journal schema is corrupt: missing metadata row",
                    )
                })?;
            if meta.schema_version != JOURNAL_SCHEMA_VERSION {
                return Err(UiError::failed_precondition(format!(
                    "unsupported SQLite UI journal schema version {} (expected {})",
                    meta.schema_version, JOURNAL_SCHEMA_VERSION
                )));
            }
            if let Some(expected) = expected_scope {
                if expected.trim().is_empty() {
                    return Err(UiError::invalid_argument(
                        "SQLite UI journal expected scope_key must be non-empty",
                    ));
                }
                if meta.scope_key != expected {
                    return Err(UiError::permission_denied(
                        "SQLite UI journal scope mismatch: refusing cross-library/cross-workspace access",
                    ));
                }
            }
        } else if has_kv {
            return Err(UiError::failed_precondition(
                "SQLite UI journal schema is corrupt: orphan trove_ui_journal_kv table",
            ));
        } else {
            let schema = Schema::new(DbBackend::Sqlite);
            weft_storage::db!(tx.execute(&schema.create_table_from_entity(meta_entity::Entity)))
                .map_err(|err| map_db_err("failed to create trove_ui_client_meta table", err))?;
            weft_storage::db!(tx.execute(&schema.create_table_from_entity(kv_entity::Entity)))
                .map_err(|err| map_db_err("failed to create trove_ui_journal_kv table", err))?;
            let meta_row = meta_entity::ActiveModel {
                id: Set(JOURNAL_META_ROW_ID),
                schema_version: Set(JOURNAL_SCHEMA_VERSION),
                scope_key: Set(expected_scope.unwrap_or_default().to_owned()),
            };
            weft_storage::db!(
                meta_entity::Entity::insert(meta_row).exec_without_returning(&tx)
            )
            .map_err(|err| map_db_err("failed to seed SQLite journal metadata row", err))?;
        }
        Ok::<(), UiError>(())
    }
    .await;

    match result {
        Ok(()) => {
            weft_storage::db!(tx.commit())
                .map_err(|err| map_db_err("failed to commit SQLite journal bootstrap", err))?;
            Ok(())
        }
        Err(primary) => {
            let _ = weft_storage::db!(tx.rollback());
            Err(primary)
        }
    }
}

async fn db_load(
    conn: &DatabaseConnection,
    namespace: &str,
    key: &str,
) -> Result<Option<String>, UiError> {
    let row = weft_storage::db!(
        kv_entity::Entity::find_by_id((namespace.to_owned(), key.to_owned())).one(conn)
    )
    .map_err(|err| map_db_err("failed to load SQLite journal slot", err))?;
    Ok(row.and_then(|model| (!model.payload.is_empty()).then_some(model.payload)))
}

async fn db_save(
    conn: &DatabaseConnection,
    namespace: &str,
    key: &str,
    payload: Option<&str>,
) -> Result<(), UiError> {
    let tx = weft_storage::db!(conn.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
    .map_err(|err| map_db_err("failed to begin SQLite journal save transaction", err))?;

    let now_ms = super::portable_unix_ms().unwrap_or(0) as i64;
    let result = async {
        match payload.filter(|s| !s.is_empty()) {
            Some(text) => {
                let existing = weft_storage::db!(
                    kv_entity::Entity::find_by_id((namespace.to_owned(), key.to_owned())).one(&tx)
                )
                .map_err(|err| map_db_err("failed to read SQLite journal slot for save", err))?;
                if let Some(prev) = existing {
                    let mut active: kv_entity::ActiveModel = prev.into();
                    let next_rev = match active.revision {
                        sea_orm::ActiveValue::Unchanged(r) | sea_orm::ActiveValue::Set(r) => {
                            r.saturating_add(1)
                        }
                        sea_orm::ActiveValue::NotSet => 1,
                    };
                    active.payload = Set(text.to_owned());
                    active.revision = Set(next_rev);
                    active.updated_at_ms = Set(now_ms);
                    weft_storage::db!(active.update(&tx))
                        .map_err(|err| map_db_err("failed to update SQLite journal slot", err))?;
                } else {
                    let active = kv_entity::ActiveModel {
                        namespace: Set(namespace.to_owned()),
                        slot_key: Set(key.to_owned()),
                        payload: Set(text.to_owned()),
                        revision: Set(1),
                        updated_at_ms: Set(now_ms),
                    };
                    weft_storage::db!(
                        kv_entity::Entity::insert(active).exec_without_returning(&tx)
                    )
                    .map_err(|err| map_db_err("failed to insert SQLite journal slot", err))?;
                }
            }
            None => {
                weft_storage::db!(
                    kv_entity::Entity::delete_by_id((namespace.to_owned(), key.to_owned()))
                        .exec(&tx)
                )
                .map_err(|err| map_db_err("failed to delete SQLite journal slot", err))?;
            }
        }
        Ok::<(), UiError>(())
    }
    .await;

    match result {
        Ok(()) => {
            weft_storage::db!(tx.commit())
                .map_err(|err| map_db_err("failed to commit SQLite journal save", err))?;
            Ok(())
        }
        Err(primary) => {
            let _ = weft_storage::db!(tx.rollback());
            Err(primary)
        }
    }
}

async fn db_compare_and_swap(
    conn: &DatabaseConnection,
    namespace: &str,
    key: &str,
    expected: Option<&str>,
    next: Option<&str>,
) -> Result<bool, UiError> {
    let tx = weft_storage::db!(conn.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
    .map_err(|err| map_db_err("failed to begin SQLite journal CAS transaction", err))?;

    let now_ms = super::portable_unix_ms().unwrap_or(0) as i64;
    let result = async {
        let existing = weft_storage::db!(
            kv_entity::Entity::find_by_id((namespace.to_owned(), key.to_owned())).one(&tx)
        )
        .map_err(|err| map_db_err("failed to read SQLite journal slot for CAS", err))?;
        let current = existing
            .as_ref()
            .map(|m| m.payload.as_str())
            .filter(|s| !s.is_empty());
        let expected_norm = expected.filter(|s| !s.is_empty());
        if current != expected_norm {
            return Ok(false);
        }
        match next.filter(|s| !s.is_empty()) {
            Some(text) => {
                if let Some(prev) = existing {
                    let mut active: kv_entity::ActiveModel = prev.into();
                    let next_rev = match active.revision {
                        sea_orm::ActiveValue::Unchanged(r) | sea_orm::ActiveValue::Set(r) => {
                            r.saturating_add(1)
                        }
                        sea_orm::ActiveValue::NotSet => 1,
                    };
                    active.payload = Set(text.to_owned());
                    active.revision = Set(next_rev);
                    active.updated_at_ms = Set(now_ms);
                    weft_storage::db!(active.update(&tx))
                        .map_err(|err| map_db_err("failed to CAS-update SQLite journal slot", err))?;
                } else {
                    let active = kv_entity::ActiveModel {
                        namespace: Set(namespace.to_owned()),
                        slot_key: Set(key.to_owned()),
                        payload: Set(text.to_owned()),
                        revision: Set(1),
                        updated_at_ms: Set(now_ms),
                    };
                    weft_storage::db!(
                        kv_entity::Entity::insert(active).exec_without_returning(&tx)
                    )
                    .map_err(|err| map_db_err("failed to CAS-insert SQLite journal slot", err))?;
                }
            }
            None => {
                if existing.is_some() {
                    weft_storage::db!(
                        kv_entity::Entity::delete_by_id((namespace.to_owned(), key.to_owned()))
                            .exec(&tx)
                    )
                    .map_err(|err| map_db_err("failed to CAS-delete SQLite journal slot", err))?;
                }
            }
        }
        Ok::<bool, UiError>(true)
    }
    .await;

    match result {
        Ok(true) => {
            weft_storage::db!(tx.commit())
                .map_err(|err| map_db_err("failed to commit SQLite journal CAS", err))?;
            Ok(true)
        }
        Ok(false) => {
            let _ = weft_storage::db!(tx.rollback());
            Ok(false)
        }
        Err(primary) => {
            let _ = weft_storage::db!(tx.rollback());
            Err(primary)
        }
    }
}

/// Async SQLite / OPFS-SQLite implementation of [`CommandJournalStoragePort`] using SeaORM
/// and SeaQuery over `weft_storage::Store`.
///
/// Serializes handle-level access through an async `tokio::sync::Mutex` (never holding a
/// synchronous `std::sync::Mutex` across `.await`) and executes all mutations inside SQLite
/// `BEGIN IMMEDIATE` transactions for cross-handle atomic `compare_and_swap` (CAS).
pub struct SqliteJournalStoragePort {
    database_url: String,
    #[cfg(not(target_arch = "wasm32"))]
    file_path: Option<std::path::PathBuf>,
    scope_key: Option<String>,
    store: tokio::sync::Mutex<Option<Store>>,
}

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
        let port =
            Self::lazy_native(db_path.as_ref().to_path_buf(), Some(scope_key.to_owned()))?;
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
        let raw = db_path.to_string_lossy();
        if raw.trim().is_empty() || raw.contains('\0') {
            return Err(UiError::invalid_argument(
                "SQLite journal path must be non-empty and valid",
            ));
        }
        if db_path.is_dir() {
            return Err(UiError::invalid_argument(format!(
                "SQLite journal path is a directory: {}",
                db_path.display()
            )));
        }
        let database_url = sqlite_file_url(&db_path)?;
        Ok(Self {
            database_url,
            file_path: Some(db_path),
            scope_key,
            store: tokio::sync::Mutex::new(None),
        })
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
        Self {
            database_url: "sqlite::memory:".to_owned(),
            file_path: None,
            scope_key: None,
            store: tokio::sync::Mutex::new(None),
        }
    }

    /// Construct a lazy OPFS SQLite port on `wasm32` keyed by `scope_key`.
    /// Acquires `weft_storage::browser::Lease` via `Store::open` on first async operation
    /// and never falls back to in-memory storage.
    #[cfg(target_arch = "wasm32")]
    pub fn lazy_opfs(scope_key: String) -> Result<Self, UiError> {
        if scope_key.trim().is_empty() || scope_key.contains('\0') {
            return Err(UiError::invalid_argument(
                "OPFS SQLite journal scope_key must be non-empty",
            ));
        }
        let database_url = opfs_client_state_db_url(&scope_key);
        Ok(Self {
            database_url,
            scope_key: Some(scope_key),
            store: tokio::sync::Mutex::new(None),
        })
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
        &self.database_url
    }

    /// Return the configured native file path, if file-backed.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn file_path(&self) -> Option<&std::path::Path> {
        self.file_path.as_deref()
    }

    /// Ensure the SQLite / OPFS SQLite database is open and its schema is valid.
    pub async fn verify_open(&self) -> Result<(), UiError> {
        let mut guard = self.store.lock().await;
        self.ensure_open_locked(&mut guard).await?;
        Ok(())
    }

    /// Close the SQLite / OPFS SQLite connection cleanly (checkpointing WAL on native and
    /// releasing the OPFS SAHPool VFS lease on `wasm32`).
    pub async fn close(&self) -> Result<(), UiError> {
        let store = self.store.lock().await.take();
        if let Some(store) = store {
            store
                .close()
                .await
                .map_err(|err| map_store_err("failed to close SQLite journal store", err))?;
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn check_native_path_writable(&self) -> Result<(), UiError> {
        if let Some(path) = &self.file_path {
            if path.is_dir() {
                return Err(UiError::new(
                    UiErrorCode::Unavailable,
                    format!("SQLite journal path is a directory: {}", path.display()),
                ));
            }
            if let Ok(meta) = std::fs::metadata(path)
                && meta.permissions().readonly()
            {
                return Err(UiError::new(
                    UiErrorCode::PermissionDenied,
                    format!("SQLite journal file is read-only: {}", path.display()),
                ));
            }
        }
        Ok(())
    }

    async fn ensure_open_locked<'a>(
        &self,
        guard: &'a mut Option<Store>,
    ) -> Result<&'a Store, UiError> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_native_path_writable()?;

        if guard.is_none() {
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(path) = &self.file_path
                && let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|err| {
                    UiError::new(
                        UiErrorCode::Unavailable,
                        format!(
                            "failed to create SQLite journal directory '{}': {err}",
                            parent.display()
                        ),
                    )
                })?;
            }

            let store = Store::open(&self.database_url)
                .await
                .map_err(|err| map_store_err("failed to open SQLite UI journal", err))?;
            if let Err(err) =
                bootstrap_journal_schema(store.connection(), self.scope_key.as_deref()).await
            {
                let _ = store.close().await;
                return Err(err);
            }
            *guard = Some(store);
        }
        Ok(guard.as_ref().expect("store initialized"))
    }
}

impl CommandJournalStoragePort for SqliteJournalStoragePort {
    fn load<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
    ) -> rust_runtime::BoxFuture<'a, Result<Option<String>, UiError>> {
        Box::pin(async move {
            let mut guard = self.store.lock().await;
            let store = self.ensure_open_locked(&mut guard).await?;
            db_load(store.connection(), namespace, key).await
        })
    }

    fn save<'a>(
        &'a self,
        namespace: &'a str,
        key: &'a str,
        payload: Option<&'a str>,
    ) -> rust_runtime::BoxFuture<'a, Result<(), UiError>> {
        Box::pin(async move {
            let mut guard = self.store.lock().await;
            let store = self.ensure_open_locked(&mut guard).await?;
            db_save(store.connection(), namespace, key, payload).await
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
            let mut guard = self.store.lock().await;
            let store = self.ensure_open_locked(&mut guard).await?;
            db_compare_and_swap(store.connection(), namespace, key, expected, next).await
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
            let is_dir_target = path.is_dir() || raw_path.ends_with('/') || raw_path.ends_with('\\');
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
