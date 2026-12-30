//! SQLite command journal shared by native files and browser OPFS.

use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseConnection, DbBackend, DbErr, EntityTrait, Schema,
    Set, SqliteTransactionMode, TransactionOptions, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use weft_storage::{Store, StoreError, sea_orm};

const JOURNAL_SCHEMA_VERSION: i32 = 1;
const JOURNAL_META_ROW_ID: i32 = 1;

mod meta_entity {
    use weft_storage::sea_orm::{self, entity::prelude::*};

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
    use weft_storage::sea_orm::{self, entity::prelude::*};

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

#[derive(Debug)]
pub enum JournalError {
    InvalidArgument(String),
    PermissionDenied(String),
    FailedPrecondition(String),
    Unavailable(String),
}

fn map_db_err(context: &str, err: DbErr) -> JournalError {
    JournalError::Unavailable(format!("{context}: {err}"))
}

fn map_store_err(context: &str, err: StoreError) -> JournalError {
    let message = format!("{context}: {err}");
    match err {
        StoreError::InvalidDatabase => JournalError::InvalidArgument(message),
        StoreError::Schema | StoreError::Fenced => JournalError::FailedPrecondition(message),
        StoreError::Database(_) | StoreError::BrowserStorage | StoreError::Cleanup { .. } => {
            JournalError::Unavailable(message)
        }
    }
}

fn timestamp_ms() -> i64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0) as i64
}

#[cfg(not(target_arch = "wasm32"))]
fn sqlite_file_url(path: &std::path::Path) -> Result<String, JournalError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|err| {
                JournalError::Unavailable(format!(
                    "failed to resolve current directory for sqlite journal: {err}"
                ))
            })?
            .join(path)
    };
    let file_url = url::Url::from_file_path(&abs).map_err(|()| {
        JournalError::InvalidArgument(format!(
            "invalid SQLite journal file path: {}",
            abs.display()
        ))
    })?;
    Ok(format!("sqlite://{}?mode=rwc", file_url.path()))
}

async fn bootstrap_journal_schema(
    conn: &DatabaseConnection,
    expected_scope: Option<&str>,
) -> Result<(), JournalError> {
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
                return Err(JournalError::FailedPrecondition(
                    "SQLite UI journal schema is corrupt: missing trove_ui_journal_kv table".to_owned(),
                ));
            }
            let meta = weft_storage::db!(meta_entity::Entity::find_by_id(JOURNAL_META_ROW_ID).one(&tx))
                .map_err(|err| map_db_err("failed to read SQLite journal metadata", err))?
                .ok_or_else(|| {
                    JournalError::FailedPrecondition(
                        "SQLite UI journal schema is corrupt: missing metadata row".to_owned(),
                    )
                })?;
            if meta.schema_version != JOURNAL_SCHEMA_VERSION {
                return Err(JournalError::FailedPrecondition(format!(
                    "unsupported SQLite UI journal schema version {} (expected {})",
                    meta.schema_version, JOURNAL_SCHEMA_VERSION
                )));
            }
            if let Some(expected) = expected_scope {
                if expected.trim().is_empty() {
                    return Err(JournalError::InvalidArgument(
                        "SQLite UI journal expected scope_key must be non-empty".to_owned(),
                    ));
                }
                if meta.scope_key != expected {
                    return Err(JournalError::PermissionDenied(
                        "SQLite UI journal scope mismatch: refusing cross-library/cross-workspace access".to_owned(),
                    ));
                }
            }
        } else if has_kv {
            return Err(JournalError::FailedPrecondition(
                "SQLite UI journal schema is corrupt: orphan trove_ui_journal_kv table".to_owned(),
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
        Ok::<(), JournalError>(())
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
) -> Result<Option<String>, JournalError> {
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
) -> Result<(), JournalError> {
    let tx = weft_storage::db!(conn.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
    .map_err(|err| map_db_err("failed to begin SQLite journal save transaction", err))?;

    let now_ms = timestamp_ms();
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
        Ok::<(), JournalError>(())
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
) -> Result<bool, JournalError> {
    let tx = weft_storage::db!(conn.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
    .map_err(|err| map_db_err("failed to begin SQLite journal CAS transaction", err))?;

    let now_ms = timestamp_ms();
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
                    weft_storage::db!(active.update(&tx)).map_err(|err| {
                        map_db_err("failed to CAS-update SQLite journal slot", err)
                    })?;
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
        Ok::<bool, JournalError>(true)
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

/// SQLite journal with serialized access per handle and immediate transactions
/// for atomic compare-and-swap across handles.
pub struct SqliteJournal {
    database_url: String,
    #[cfg(not(target_arch = "wasm32"))]
    file_path: Option<std::path::PathBuf>,
    scope_key: Option<String>,
    store: tokio::sync::Mutex<Option<Store>>,
}

impl SqliteJournal {
    /// Construct a lazy native file-backed SQLite port for synchronous constructors.
    /// Performs upfront path/directory validation and opens/validates SQLite on first async use
    /// (failing closed on read-only or corrupt files; never degrades to in-memory).
    #[cfg(not(target_arch = "wasm32"))]
    pub fn lazy_native(
        db_path: std::path::PathBuf,
        scope_key: Option<String>,
    ) -> Result<Self, JournalError> {
        let raw = db_path.to_string_lossy();
        if raw.trim().is_empty() || raw.contains('\0') {
            return Err(JournalError::InvalidArgument(
                "SQLite journal path must be non-empty and valid".to_owned(),
            ));
        }
        if db_path.is_dir() {
            return Err(JournalError::InvalidArgument(format!(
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

    #[cfg(target_arch = "wasm32")]
    pub fn lazy_opfs(database_url: String, scope_key: String) -> Self {
        Self {
            database_url,
            scope_key: Some(scope_key),
            store: tokio::sync::Mutex::new(None),
        }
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
    pub async fn verify_open(&self) -> Result<(), JournalError> {
        let mut guard = self.store.lock().await;
        self.ensure_open_locked(&mut guard).await?;
        Ok(())
    }

    /// Close the SQLite / OPFS SQLite connection cleanly (checkpointing WAL on native and
    /// releasing the OPFS SAHPool VFS lease on `wasm32`).
    pub async fn close(&self) -> Result<(), JournalError> {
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
    fn check_native_path_writable(&self) -> Result<(), JournalError> {
        if let Some(path) = &self.file_path {
            if path.is_dir() {
                return Err(JournalError::Unavailable(format!(
                    "SQLite journal path is a directory: {}",
                    path.display()
                )));
            }
            if let Ok(meta) = std::fs::metadata(path)
                && meta.permissions().readonly()
            {
                return Err(JournalError::PermissionDenied(format!(
                    "SQLite journal file is read-only: {}",
                    path.display()
                )));
            }
        }
        Ok(())
    }

    async fn ensure_open_locked<'a>(
        &self,
        guard: &'a mut Option<Store>,
    ) -> Result<&'a Store, JournalError> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_native_path_writable()?;

        if guard.is_none() {
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(path) = &self.file_path
                && let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|err| {
                    JournalError::Unavailable(format!(
                        "failed to create SQLite journal directory '{}': {err}",
                        parent.display()
                    ))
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

    pub async fn load(&self, namespace: &str, key: &str) -> Result<Option<String>, JournalError> {
        let mut guard = self.store.lock().await;
        let store = self.ensure_open_locked(&mut guard).await?;
        db_load(store.connection(), namespace, key).await
    }

    pub async fn save(
        &self,
        namespace: &str,
        key: &str,
        payload: Option<&str>,
    ) -> Result<(), JournalError> {
        let mut guard = self.store.lock().await;
        let store = self.ensure_open_locked(&mut guard).await?;
        db_save(store.connection(), namespace, key, payload).await
    }

    pub async fn compare_and_swap(
        &self,
        namespace: &str,
        key: &str,
        expected: Option<&str>,
        next: Option<&str>,
    ) -> Result<bool, JournalError> {
        let mut guard = self.store.lock().await;
        let store = self.ensure_open_locked(&mut guard).await?;
        db_compare_and_swap(store.connection(), namespace, key, expected, next).await
    }
}
