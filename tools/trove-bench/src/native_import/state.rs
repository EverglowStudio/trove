//! Sidecar resumable state store mapping normalized bundle rows to canonical Trove Item/Edge UUIDs.
use super::bundle::BoxError;
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbBackend,
    SqliteTransactionMode, Statement, TransactionOptions, TransactionTrait,
    sea_query::{
        Alias, ColumnDef, Expr, ExprTrait, Index, OnConflict, Query, Table, TableCreateStatement,
    },
};
use serde::Serialize;
use std::{collections::BTreeMap, path::Path};

/// Monotonic transform contract version bound into the sidecar resume fingerprint.
pub const TRANSFORM_VERSION: &str = "native-import-v3";

const META_SPACE_ID: &str = "space_id";
const META_BUNDLE_SHA256: &str = "bundle_sha256";
const META_TRANSFORM_VERSION: &str = "transform_version";
const META_TARGET_EPOCH: &str = "target_epoch";
/// Persistent sidecar marker recorded as soon as all graph tables, views, and
/// search rebuild have durably committed to the target database.
pub const META_GRAPH_COMMITTED: &str = "graph_committed";
pub const META_GRAPH_COMMITTED_AT_MS: &str = "graph_committed_at_ms";
/// Persistent sidecar marker recorded once CAS adoption/verification completes
/// with zero missing blobs (`missing_source == 0`) and full content verification.
pub const META_CAS_BACKFILL_VERIFIED: &str = "cas_backfill_verified";
pub const META_CAS_BACKFILL_VERIFIED_AT_MS: &str = "cas_backfill_verified_at_ms";
pub const META_CAS_BACKFILL_TARGET_ROOT: &str = "cas_backfill_target_root";

/// Explicit two-phase persistent import state stored in `import_meta`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ImportPhaseState {
    pub graph_committed: bool,
    pub graph_committed_at_ms: Option<i64>,
    pub cas_backfill_verified: bool,
    pub cas_backfill_verified_at_ms: Option<i64>,
    pub cas_backfill_target_root: Option<String>,
}

/// Strict resume fingerprint isolating sidecar state to one exact
/// `(bundle_sha256, transform_version, target_epoch, space_id)` tuple.
///
/// Batch size and memory budgets are intentionally excluded so interrupted
/// imports can resume under any `--batch-size` and recover byte-identical
/// Item and Edge UUIDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResumeFingerprint {
    pub bundle_sha256: String,
    pub transform_version: String,
    pub target_epoch: String,
    pub space_id: String,
}

impl ResumeFingerprint {
    pub fn digest_hex(&self) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"trove:native-import:resume-fingerprint:v1\0");
        hasher.update(self.bundle_sha256.as_bytes());
        hasher.update(b"\0");
        hasher.update(self.transform_version.as_bytes());
        hasher.update(b"\0");
        hasher.update(self.target_epoch.as_bytes());
        hasher.update(b"\0");
        hasher.update(self.space_id.as_bytes());
        hasher.finalize().to_hex().to_string()
    }

    fn meta_pairs(&self) -> [(&'static str, &str); 4] {
        [
            (META_SPACE_ID, self.space_id.as_str()),
            (META_BUNDLE_SHA256, self.bundle_sha256.as_str()),
            (META_TRANSFORM_VERSION, self.transform_version.as_str()),
            (META_TARGET_EPOCH, self.target_epoch.as_str()),
        ]
    }
}

pub struct ImportState {
    db: DatabaseConnection,
    phase_state: ImportPhaseState,
    items: BTreeMap<(String, i64), String>,
    internal_edges: BTreeMap<(String, i64), String>,
    edges: BTreeMap<i64, String>,
    bodies_written: BTreeMap<i64, String>,
    views: BTreeMap<String, String>,
}

fn sqlite_rwc_url(path: &Path) -> Result<String, BoxError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    if let Some(parent) = abs.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let url = url::Url::from_file_path(&abs)
        .map_err(|()| format!("invalid state db path: {}", abs.display()))?;
    Ok(format!("sqlite://{}?mode=rwc", url.path()))
}

fn schema_tables() -> [TableCreateStatement; 6] {
    let import_meta = Table::create()
        .table(Alias::new("import_meta"))
        .if_not_exists()
        .col(
            ColumnDef::new(Alias::new("k"))
                .text()
                .not_null()
                .primary_key(),
        )
        .col(ColumnDef::new(Alias::new("v")).text().not_null())
        .to_owned();

    let item_map = Table::create()
        .table(Alias::new("item_map"))
        .if_not_exists()
        .col(ColumnDef::new(Alias::new("tbl")).text().not_null())
        .col(
            ColumnDef::new(Alias::new("row_id"))
                .big_integer()
                .not_null(),
        )
        .col(ColumnDef::new(Alias::new("item_id")).text().not_null())
        .primary_key(
            Index::create()
                .col(Alias::new("tbl"))
                .col(Alias::new("row_id")),
        )
        .to_owned();

    let internal_edge_map = Table::create()
        .table(Alias::new("internal_edge_map"))
        .if_not_exists()
        .col(ColumnDef::new(Alias::new("kind")).text().not_null())
        .col(
            ColumnDef::new(Alias::new("row_id"))
                .big_integer()
                .not_null(),
        )
        .col(ColumnDef::new(Alias::new("edge_id")).text().not_null())
        .primary_key(
            Index::create()
                .col(Alias::new("kind"))
                .col(Alias::new("row_id")),
        )
        .to_owned();

    let edge_map = Table::create()
        .table(Alias::new("edge_map"))
        .if_not_exists()
        .col(
            ColumnDef::new(Alias::new("edge_row_id"))
                .big_integer()
                .not_null()
                .primary_key(),
        )
        .col(ColumnDef::new(Alias::new("edge_id")).text().not_null())
        .to_owned();

    let body_map = Table::create()
        .table(Alias::new("body_map"))
        .if_not_exists()
        .col(
            ColumnDef::new(Alias::new("work_id"))
                .big_integer()
                .not_null()
                .primary_key(),
        )
        .col(ColumnDef::new(Alias::new("content_hash")).text().not_null())
        .to_owned();

    let view_map = Table::create()
        .table(Alias::new("view_map"))
        .if_not_exists()
        .col(
            ColumnDef::new(Alias::new("view_id"))
                .text()
                .not_null()
                .primary_key(),
        )
        .col(ColumnDef::new(Alias::new("item_id")).text().not_null())
        .to_owned();

    [
        import_meta,
        item_map,
        internal_edge_map,
        edge_map,
        body_map,
        view_map,
    ]
}

impl ImportState {
    pub async fn open(
        path: Option<&Path>,
        fingerprint: &ResumeFingerprint,
    ) -> Result<Self, BoxError> {
        let url = match path {
            Some(p) if p.to_str() == Some(":memory:") => "sqlite::memory:".to_owned(),
            Some(p) => sqlite_rwc_url(p)?,
            None => "sqlite::memory:".to_owned(),
        };
        let mut opts = ConnectOptions::new(url);
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts).await?;

        for pragma in ["PRAGMA journal_mode=WAL;", "PRAGMA synchronous=NORMAL;"] {
            db.execute_raw(Statement::from_string(DbBackend::Sqlite, pragma))
                .await?;
        }
        for ddl in schema_tables() {
            db.execute(&ddl).await?;
        }

        // Verify strict resume fingerprint binding so stale sidecars cannot mix
        // bundles, transform versions, target epochs, or workspaces.
        let meta_query = Query::select()
            .columns([Alias::new("k"), Alias::new("v")])
            .from(Alias::new("import_meta"))
            .to_owned();
        let meta_rows = db.query_all(&meta_query).await?;
        let mut phase_state = ImportPhaseState::default();
        if meta_rows.is_empty() {
            let tx = db
                .begin_with_options(TransactionOptions {
                    sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                    ..Default::default()
                })
                .await?;
            for (k, v) in fingerprint.meta_pairs() {
                let insert = Query::insert()
                    .into_table(Alias::new("import_meta"))
                    .columns([Alias::new("k"), Alias::new("v")])
                    .values_panic([k.into(), v.into()])
                    .to_owned();
                tx.execute(&insert).await?;
            }
            tx.commit().await?;
        } else {
            let mut stored: BTreeMap<String, String> = BTreeMap::new();
            for row in meta_rows {
                let k: String = row.try_get("", "k")?;
                let v: String = row.try_get("", "v")?;
                stored.insert(k, v);
            }
            let mut mismatches = Vec::new();
            for (k, expected) in fingerprint.meta_pairs() {
                match stored.get(k).map(String::as_str) {
                    Some(actual) if actual == expected => {}
                    Some(actual) => {
                        mismatches.push(format!("{k} (stored={actual}, expected={expected})"));
                    }
                    None => {
                        mismatches.push(format!("{k} (missing in state db, expected={expected})"));
                    }
                }
            }
            if !mismatches.is_empty() {
                let _ = db.close().await;
                return Err(format!(
                    "state db resume fingerprint mismatch: {}; refusing to resume with stale sidecar",
                    mismatches.join("; ")
                )
                .into());
            }
            phase_state.graph_committed =
                stored.get(META_GRAPH_COMMITTED).map(String::as_str) == Some("true");
            phase_state.graph_committed_at_ms = stored
                .get(META_GRAPH_COMMITTED_AT_MS)
                .and_then(|value| value.parse::<i64>().ok());
            let target_root = stored
                .get(META_CAS_BACKFILL_TARGET_ROOT)
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            let verified_flag =
                stored.get(META_CAS_BACKFILL_VERIFIED).map(String::as_str) == Some("true");
            if verified_flag && target_root.is_some() {
                phase_state.cas_backfill_verified = true;
                phase_state.cas_backfill_verified_at_ms = stored
                    .get(META_CAS_BACKFILL_VERIFIED_AT_MS)
                    .and_then(|value| value.parse::<i64>().ok());
                phase_state.cas_backfill_target_root = target_root;
            }
        }

        let mut items = BTreeMap::new();
        let items_query = Query::select()
            .columns([
                Alias::new("tbl"),
                Alias::new("row_id"),
                Alias::new("item_id"),
            ])
            .from(Alias::new("item_map"))
            .to_owned();
        for row in db.query_all(&items_query).await? {
            let tbl: String = row.try_get("", "tbl")?;
            let row_id: i64 = row.try_get("", "row_id")?;
            let item_id: String = row.try_get("", "item_id")?;
            items.insert((tbl, row_id), item_id);
        }

        let mut internal_edges = BTreeMap::new();
        let internal_edges_query = Query::select()
            .columns([
                Alias::new("kind"),
                Alias::new("row_id"),
                Alias::new("edge_id"),
            ])
            .from(Alias::new("internal_edge_map"))
            .to_owned();
        for row in db.query_all(&internal_edges_query).await? {
            let kind: String = row.try_get("", "kind")?;
            let row_id: i64 = row.try_get("", "row_id")?;
            let edge_id: String = row.try_get("", "edge_id")?;
            internal_edges.insert((kind, row_id), edge_id);
        }

        let mut edges = BTreeMap::new();
        let edges_query = Query::select()
            .columns([Alias::new("edge_row_id"), Alias::new("edge_id")])
            .from(Alias::new("edge_map"))
            .to_owned();
        for row in db.query_all(&edges_query).await? {
            let edge_row_id: i64 = row.try_get("", "edge_row_id")?;
            let edge_id: String = row.try_get("", "edge_id")?;
            edges.insert(edge_row_id, edge_id);
        }

        let mut bodies_written = BTreeMap::new();
        let bodies_query = Query::select()
            .columns([Alias::new("work_id"), Alias::new("content_hash")])
            .from(Alias::new("body_map"))
            .to_owned();
        for row in db.query_all(&bodies_query).await? {
            let work_id: i64 = row.try_get("", "work_id")?;
            let content_hash: String = row.try_get("", "content_hash")?;
            bodies_written.insert(work_id, content_hash);
        }

        let mut views = BTreeMap::new();
        let views_query = Query::select()
            .columns([Alias::new("view_id"), Alias::new("item_id")])
            .from(Alias::new("view_map"))
            .to_owned();
        for row in db.query_all(&views_query).await? {
            let view_id: String = row.try_get("", "view_id")?;
            let item_id: String = row.try_get("", "item_id")?;
            views.insert(view_id, item_id);
        }

        Ok(Self {
            db,
            phase_state,
            items,
            internal_edges,
            edges,
            bodies_written,
            views,
        })
    }

    pub fn phase_state(&self) -> &ImportPhaseState {
        &self.phase_state
    }

    pub fn is_graph_committed(&self) -> bool {
        self.phase_state.graph_committed
    }

    pub async fn mark_graph_committed(&mut self, committed_at_ms: i64) -> Result<(), BoxError> {
        let tx = self
            .db
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        let ts = committed_at_ms.to_string();
        for (key, value) in [
            (META_GRAPH_COMMITTED, "true"),
            (META_GRAPH_COMMITTED_AT_MS, ts.as_str()),
        ] {
            let upsert = Query::insert()
                .into_table(Alias::new("import_meta"))
                .columns([Alias::new("k"), Alias::new("v")])
                .values_panic([key.into(), value.into()])
                .on_conflict(
                    OnConflict::column(Alias::new("k"))
                        .update_column(Alias::new("v"))
                        .to_owned(),
                )
                .to_owned();
            tx.execute(&upsert).await?;
        }
        tx.commit().await?;
        self.phase_state.graph_committed = true;
        self.phase_state.graph_committed_at_ms = Some(committed_at_ms);
        Ok(())
    }

    pub async fn mark_cas_backfill_verified(
        &mut self,
        verified_at_ms: i64,
        target_root: &str,
    ) -> Result<(), BoxError> {
        let target_root = target_root.trim();
        if target_root.is_empty() {
            return Err("cas_backfill_target_root must be non-empty".into());
        }
        let tx = self
            .db
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        let ts = verified_at_ms.to_string();
        for (key, value) in [
            (META_CAS_BACKFILL_VERIFIED, "true"),
            (META_CAS_BACKFILL_VERIFIED_AT_MS, ts.as_str()),
            (META_CAS_BACKFILL_TARGET_ROOT, target_root),
        ] {
            let upsert = Query::insert()
                .into_table(Alias::new("import_meta"))
                .columns([Alias::new("k"), Alias::new("v")])
                .values_panic([key.into(), value.into()])
                .on_conflict(
                    OnConflict::column(Alias::new("k"))
                        .update_column(Alias::new("v"))
                        .to_owned(),
                )
                .to_owned();
            tx.execute(&upsert).await?;
        }
        tx.commit().await?;
        self.phase_state.cas_backfill_verified = true;
        self.phase_state.cas_backfill_verified_at_ms = Some(verified_at_ms);
        self.phase_state.cas_backfill_target_root = Some(target_root.to_owned());
        Ok(())
    }

    pub async fn clear_cas_backfill_verified(&mut self) -> Result<(), BoxError> {
        let tx = self
            .db
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        let upsert = Query::insert()
            .into_table(Alias::new("import_meta"))
            .columns([Alias::new("k"), Alias::new("v")])
            .values_panic([META_CAS_BACKFILL_VERIFIED.into(), "false".into()])
            .on_conflict(
                OnConflict::column(Alias::new("k"))
                    .update_column(Alias::new("v"))
                    .to_owned(),
            )
            .to_owned();
        tx.execute(&upsert).await?;
        for key in [
            META_CAS_BACKFILL_VERIFIED_AT_MS,
            META_CAS_BACKFILL_TARGET_ROOT,
        ] {
            let delete_row = Query::delete()
                .from_table(Alias::new("import_meta"))
                .and_where(Expr::col(Alias::new("k")).eq(key))
                .to_owned();
            tx.execute(&delete_row).await?;
        }
        tx.commit().await?;
        self.phase_state.cas_backfill_verified = false;
        self.phase_state.cas_backfill_verified_at_ms = None;
        self.phase_state.cas_backfill_target_root = None;
        Ok(())
    }

    pub fn get_item(&self, table: &str, row_id: i64) -> Option<&str> {
        self.items
            .get(&(table.to_owned(), row_id))
            .map(String::as_str)
    }

    pub fn get_internal_edge(&self, kind: &str, row_id: i64) -> Option<&str> {
        self.internal_edges
            .get(&(kind.to_owned(), row_id))
            .map(String::as_str)
    }

    pub fn get_edge(&self, edge_row_id: i64) -> Option<&str> {
        self.edges.get(&edge_row_id).map(String::as_str)
    }

    pub fn body_hash(&self, work_id: i64) -> Option<&str> {
        self.bodies_written.get(&work_id).map(String::as_str)
    }

    pub fn view_item_ids(&self) -> &BTreeMap<String, String> {
        &self.views
    }

    pub async fn record_view_item_ids(
        &mut self,
        entries: &BTreeMap<String, String>,
    ) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        let tx = self
            .db
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        for (view_id, item_id) in entries {
            let upsert = Query::insert()
                .into_table(Alias::new("view_map"))
                .columns([Alias::new("view_id"), Alias::new("item_id")])
                .values_panic([view_id.as_str().into(), item_id.as_str().into()])
                .on_conflict(
                    OnConflict::column(Alias::new("view_id"))
                        .update_column(Alias::new("item_id"))
                        .to_owned(),
                )
                .to_owned();
            tx.execute(&upsert).await?;
        }
        tx.commit().await?;
        for (view_id, item_id) in entries {
            self.views.insert(view_id.clone(), item_id.clone());
        }
        Ok(())
    }

    /// Read persisted importer-owned View Item IDs from an existing sidecar DB for
    /// `--views-only` updates, verifying strict `(space_id, target_epoch)` binding
    /// while permitting updated bundle provider specs.
    pub async fn load_view_item_ids_for_space(
        path: &Path,
        target_epoch: &str,
        space_id: &str,
    ) -> Result<BTreeMap<String, String>, BoxError> {
        let url = sqlite_rwc_url(path)?;
        let mut opts = ConnectOptions::new(url);
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts).await?;
        let result = async {
            for ddl in schema_tables() {
                db.execute(&ddl).await?;
            }
            let meta_query = Query::select()
                .columns([Alias::new("k"), Alias::new("v")])
                .from(Alias::new("import_meta"))
                .to_owned();
            let mut stored = BTreeMap::new();
            for row in db.query_all(&meta_query).await? {
                let k: String = row.try_get("", "k")?;
                let v: String = row.try_get("", "v")?;
                stored.insert(k, v);
            }
            if !stored.is_empty() {
                for (k, expected) in [(META_SPACE_ID, space_id), (META_TARGET_EPOCH, target_epoch)]
                {
                    match stored.get(k).map(String::as_str) {
                        Some(actual) if actual == expected => {}
                        Some(actual) => {
                            return Err(format!(
                                "state db space binding mismatch for --views-only: {k} (stored={actual}, expected={expected})"
                            )
                            .into());
                        }
                        None => {
                            return Err(format!(
                                "state db missing {k} binding for --views-only"
                            )
                            .into());
                        }
                    }
                }
            }
            let mut views = BTreeMap::new();
            let views_query = Query::select()
                .columns([Alias::new("view_id"), Alias::new("item_id")])
                .from(Alias::new("view_map"))
                .to_owned();
            for row in db.query_all(&views_query).await? {
                let view_id: String = row.try_get("", "view_id")?;
                let item_id: String = row.try_get("", "item_id")?;
                views.insert(view_id, item_id);
            }
            Ok::<_, BoxError>(views)
        }
        .await;
        let _ = db.close().await;
        result
    }

    /// Persist importer-owned View Item IDs back to an existing sidecar DB after
    /// `--views-only` commits.
    pub async fn save_view_item_ids_for_space(
        path: &Path,
        target_epoch: &str,
        space_id: &str,
        entries: &BTreeMap<String, String>,
    ) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        let url = sqlite_rwc_url(path)?;
        let mut opts = ConnectOptions::new(url);
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts).await?;
        let result = async {
            for ddl in schema_tables() {
                db.execute(&ddl).await?;
            }
            let meta_query = Query::select()
                .columns([Alias::new("k"), Alias::new("v")])
                .from(Alias::new("import_meta"))
                .to_owned();
            let mut stored = BTreeMap::new();
            for row in db.query_all(&meta_query).await? {
                let k: String = row.try_get("", "k")?;
                let v: String = row.try_get("", "v")?;
                stored.insert(k, v);
            }
            if !stored.is_empty() {
                for (k, expected) in [(META_SPACE_ID, space_id), (META_TARGET_EPOCH, target_epoch)]
                {
                    if stored.get(k).map(String::as_str) != Some(expected) {
                        return Err(format!(
                            "state db space binding mismatch while saving view_map: {k}"
                        )
                        .into());
                    }
                }
            }
            let tx = db
                .begin_with_options(TransactionOptions {
                    sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                    ..Default::default()
                })
                .await?;
            for (view_id, item_id) in entries {
                let upsert = Query::insert()
                    .into_table(Alias::new("view_map"))
                    .columns([Alias::new("view_id"), Alias::new("item_id")])
                    .values_panic([view_id.as_str().into(), item_id.as_str().into()])
                    .on_conflict(
                        OnConflict::column(Alias::new("view_id"))
                            .update_column(Alias::new("item_id"))
                            .to_owned(),
                    )
                    .to_owned();
                tx.execute(&upsert).await?;
            }
            tx.commit().await?;
            Ok::<_, BoxError>(())
        }
        .await;
        let _ = db.close().await;
        result
    }

    pub async fn record_items(
        &mut self,
        entries: &[(String, i64, String)],
    ) -> Result<(), BoxError> {
        self.record_items_and_internal_edges(entries, &[]).await
    }

    /// Persist claimed Item and internal-Edge UUIDs atomically ONLY AFTER the
    /// target transaction has durably committed or verified those entities.
    pub async fn record_items_and_internal_edges(
        &mut self,
        item_entries: &[(String, i64, String)],
        edge_entries: &[(String, i64, String)],
    ) -> Result<(), BoxError> {
        if item_entries.is_empty() && edge_entries.is_empty() {
            return Ok(());
        }
        let tx = self
            .db
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        for (table, row_id, item_id) in item_entries {
            let upsert = Query::insert()
                .into_table(Alias::new("item_map"))
                .columns([
                    Alias::new("tbl"),
                    Alias::new("row_id"),
                    Alias::new("item_id"),
                ])
                .values_panic([
                    table.as_str().into(),
                    (*row_id).into(),
                    item_id.as_str().into(),
                ])
                .on_conflict(
                    OnConflict::columns([Alias::new("tbl"), Alias::new("row_id")])
                        .update_column(Alias::new("item_id"))
                        .to_owned(),
                )
                .to_owned();
            tx.execute(&upsert).await?;
        }
        for (kind, row_id, edge_id) in edge_entries {
            let upsert = Query::insert()
                .into_table(Alias::new("internal_edge_map"))
                .columns([
                    Alias::new("kind"),
                    Alias::new("row_id"),
                    Alias::new("edge_id"),
                ])
                .values_panic([
                    kind.as_str().into(),
                    (*row_id).into(),
                    edge_id.as_str().into(),
                ])
                .on_conflict(
                    OnConflict::columns([Alias::new("kind"), Alias::new("row_id")])
                        .update_column(Alias::new("edge_id"))
                        .to_owned(),
                )
                .to_owned();
            tx.execute(&upsert).await?;
        }
        tx.commit().await?;
        for (table, row_id, item_id) in item_entries {
            self.items.insert((table.clone(), *row_id), item_id.clone());
        }
        for (kind, row_id, edge_id) in edge_entries {
            self.internal_edges
                .insert((kind.clone(), *row_id), edge_id.clone());
        }
        Ok(())
    }

    pub async fn record_edges(&mut self, entries: &[(i64, String)]) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        let tx = self
            .db
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        for (edge_row_id, edge_id) in entries {
            let upsert = Query::insert()
                .into_table(Alias::new("edge_map"))
                .columns([Alias::new("edge_row_id"), Alias::new("edge_id")])
                .values_panic([(*edge_row_id).into(), edge_id.as_str().into()])
                .on_conflict(
                    OnConflict::column(Alias::new("edge_row_id"))
                        .update_column(Alias::new("edge_id"))
                        .to_owned(),
                )
                .to_owned();
            tx.execute(&upsert).await?;
        }
        tx.commit().await?;
        for (edge_row_id, edge_id) in entries {
            self.edges.insert(*edge_row_id, edge_id.clone());
        }
        Ok(())
    }

    pub async fn record_body(&mut self, work_id: i64, content_hash: &str) -> Result<(), BoxError> {
        let upsert = Query::insert()
            .into_table(Alias::new("body_map"))
            .columns([Alias::new("work_id"), Alias::new("content_hash")])
            .values_panic([work_id.into(), content_hash.into()])
            .on_conflict(
                OnConflict::column(Alias::new("work_id"))
                    .update_column(Alias::new("content_hash"))
                    .to_owned(),
            )
            .to_owned();
        self.db.execute(&upsert).await?;
        self.bodies_written.insert(work_id, content_hash.to_owned());
        Ok(())
    }

    #[allow(dead_code)]
    pub async fn meta_value(&self, key: &str) -> Result<Option<String>, BoxError> {
        let query = Query::select()
            .column(Alias::new("v"))
            .from(Alias::new("import_meta"))
            .and_where(Expr::col(Alias::new("k")).eq(key))
            .to_owned();
        let row = self.db.query_one(&query).await?;
        match row {
            Some(row) => Ok(Some(row.try_get("", "v")?)),
            None => Ok(None),
        }
    }

    pub async fn close(self) -> Result<(), BoxError> {
        self.db.close().await?;
        Ok(())
    }
}
