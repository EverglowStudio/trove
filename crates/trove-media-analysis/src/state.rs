//! Isolated SQLite state database (`media_analysis.sqlite`, WAL + EXCLUSIVE lock)
//! tracking discovered files, per-CAS analysis results with retryable backoff,
//! reconciliation revisions, and stable monotonic similarity clusters.

mod schema;

use crate::{
    cluster::{ClusterInputItem, ComputedCluster, compute_cluster_signature},
    contract::{
        ANALYSIS_VERSION, EMPTY_BLAKE3_HASH, MediaKind, SimilarityTier, clarity_grade,
        format_cluster_key, is_empty_media_file, sort_ordinal,
    },
    extract::{AnalyzedMedia, decode_vpdq_blob},
    index::{IndexedMedia, PairMatch},
};
use rusqlite::{Connection, OptionalExtension, params};
use sea_query::{
    Asterisk, Expr, ExprTrait, Func, InsertStatement, OnConflict, Order, Query, SelectStatement,
    SqliteQueryBuilder as Sqlite,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use trove_core::library::catalog::facts::sim_ignore_signature;

/// Maximum transient extraction retries before transitioning to `permanent_error`.
pub const MAX_EXTRACTION_RETRIES: i64 = 5;
const BASE_RETRY_BACKOFF_MS: i64 = 60_000;
const MAX_RETRY_BACKOFF_MS: i64 = 3_600_000;

const META_DISCOVERY_WATERMARK: &str = "discovery_watermark_v1";
const META_SIMILARITY_SCHEMA_VERIFIED: &str = "similarity_schema_verified_v1";
const META_CLUSTERS_RECONCILE_PENDING: &str = "clusters_reconcile_pending";

/// Persisted incremental discovery watermark stored in `meta` (`discovery_watermark_v1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveryWatermark {
    pub workspace_id: String,
    pub epoch: String,
    pub change_head: u64,
    pub media_kind_filter: String,
}

/// Persisted similarity schema verification marker stored in `meta`
/// (`similarity_schema_verified_v1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaVerifiedMarker {
    pub workspace_id: String,
    pub epoch: String,
}

/// Outcome of incremental candidate reconciliation in SQLite.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReconcileDiscoveredOutcome {
    pub changed_files: usize,
    pub alive_in_scope: usize,
}

/// Full persisted snapshot of one `discovered_files` row (for diagnostics and equivalence tests).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredFileRow {
    pub file_item_id: String,
    pub cas_hash: String,
    pub file_size: u64,
    pub media_kind: MediaKind,
    pub title: String,
    pub synced_analysis_version: i64,
    pub synced_hash: Option<String>,
    pub synced_digest: Option<String>,
    pub sync_revision: i64,
    pub alive: bool,
}

#[derive(Debug, Error)]
pub enum StateError {
    #[error("state database is already exclusively locked by another process: {0}")]
    AlreadyLocked(PathBuf),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid stored state: {0}")]
    InvalidData(String),
}

/// Return current wall-clock Unix epoch timestamp in milliseconds.
pub fn current_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Compute exponential backoff delay in milliseconds for 1-based `retry_count`.
pub fn retry_backoff_ms(retry_count: i64) -> i64 {
    let exp = (retry_count.saturating_sub(1)).clamp(0, 6) as u32;
    std::cmp::min(
        BASE_RETRY_BACKOFF_MS.saturating_mul(1i64 << exp),
        MAX_RETRY_BACKOFF_MS,
    )
}

/// One discovered `trove:file` record synced from Weft `platform.sock`.
#[derive(Clone, Debug)]
pub struct DiscoveredFile {
    pub file_item_id: String,
    pub cas_hash: String,
    pub file_size: u64,
    pub media_kind: MediaKind,
    pub title: String,
    /// Existing CRDT analysis version already observed during discovery (0 if absent/stale).
    pub observed_synced_version: i64,
}

/// Unique CAS object pending analysis.
#[derive(Clone, Debug)]
pub struct PendingCas {
    pub cas_hash: String,
    pub media_kind: MediaKind,
}

/// Unsynced Lane 1 file + analysis metrics ready to push to CRDT.
#[derive(Clone, Debug)]
pub struct PendingLane1File {
    pub file_item_id: String,
    pub cas_hash: String,
    pub analysis_version: i64,
    pub sync_revision: i64,
    pub analysis_digest: String,
    pub fp_algo: String,
    pub fp_digest: String,
    pub pdq_hex: String,
    pub vpdq_summary_json: String,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub clarity_flags: i64,
    pub effective_resolution: i64,
    pub codec: String,
    pub bitrate_bps: i64,
    pub fps_milli: i64,
}

/// Stored member row for a similarity cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredClusterMember {
    pub file_item_id: String,
    pub rank: i64,
    pub sort_ordinal: i64,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub effective_resolution: i64,
    pub similarity_bps: i64,
    pub overlap_ms: Option<i64>,
    pub match_note: Option<String>,
}

/// Existing cluster hydrated from CRDT on startup (e.g. after recreating `media_analysis.sqlite`).
#[derive(Clone, Debug)]
pub struct HydratedCrdtCluster {
    pub cluster_num: i64,
    pub cluster_key: String,
    pub crdt_item_id: String,
    pub tier: SimilarityTier,
    pub media_kind: MediaKind,
    pub reclaimable_bytes: u64,
    pub savings_band: String,
    pub members: Vec<StoredClusterMember>,
}

/// Stored cluster row ready for Lane 2 CRDT synchronization.
#[derive(Clone, Debug)]
pub struct StoredCluster {
    pub cluster_num: i64,
    pub cluster_key: String,
    pub tier: SimilarityTier,
    pub media_kind: MediaKind,
    pub signature: String,
    pub reclaimable_bytes: u64,
    pub savings_band: String,
    pub desired_digest: String,
    pub sync_revision: i64,
    pub active: bool,
    pub dirty: bool,
    pub crdt_item_id: Option<String>,
    pub members: Vec<StoredClusterMember>,
}

/// Summary of a cluster reconciliation transaction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReconcileStats {
    pub exact_reused: usize,
    pub overlap_reused: usize,
    pub created: usize,
    pub dissolved: usize,
    pub marked_dirty: usize,
}

/// RAII guard for the exclusive OS lock file that explicitly calls `unlock()` on drop
/// after `Connection` closes, preventing transient `fork`/`exec` fd inheritance races.
struct ExclusiveLockFile(File);

impl Drop for ExclusiveLockFile {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Handle wrapping the isolated WAL-mode SQLite state store with an OS exclusive file lock.
pub struct StateDb {
    conn: Connection,
    /// Held open for the lifetime of `StateDb` so concurrent processes fail fast.
    _lock_file: Option<ExclusiveLockFile>,
}

impl Drop for StateDb {
    fn drop(&mut self) {
        if self._lock_file.is_some() {
            // Checkpoint and truncate WAL cleanly before closing the SQLite connection
            // and releasing the OS lock file so a restarted/upgraded analyzer sees
            // every committed row in the main database file.
            let _ = self
                .conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        }
    }
}

// The only custom expression is a positional parameter for rusqlite. Prepare
// once per batch and bind borrowed strings and fingerprints without copying.
fn param() -> Expr {
    Expr::cust("?")
}
fn col(name: &'static str) -> Expr {
    Expr::col(name)
}
fn file(name: &'static str) -> Expr {
    Expr::col(("discovered_files", name))
}
fn analysis(name: &'static str) -> Expr {
    Expr::col(("cas_analysis", name))
}

fn insert(table: &'static str, columns: &[&'static str]) -> InsertStatement {
    let mut statement = Query::insert();
    statement
        .into_table(table)
        .columns(columns.iter().copied())
        .values_panic(columns.iter().map(|_| param()));
    statement
}

fn live_files(media_kind: Option<MediaKind>) -> SelectStatement {
    let mut query = Query::select();
    query
        .from("discovered_files")
        .and_where(file("alive").eq(1))
        .and_where(file("file_size").gt(0))
        .and_where(Func::lower(file("cas_hash")).ne(EMPTY_BLAKE3_HASH));
    if let Some(kind) = media_kind {
        query.and_where(file("media_kind").eq(kind.as_str()));
    }
    query
}

fn live_files_in_kinds(scanned_kinds: &[MediaKind]) -> SelectStatement {
    let mut query = live_files(None);
    if !scanned_kinds.is_empty() {
        query.and_where(file("media_kind").is_in(scanned_kinds.iter().map(|k| k.as_str())));
    }
    query
}

fn discovered_file_upsert_sql() -> String {
    let same_hash = file("cas_hash").eq(Expr::col(("excluded", "cas_hash")));
    let observed = Expr::col(("excluded", "synced_analysis_version"));
    let version = Expr::case(
        same_hash.clone(),
        Func::cust("MAX")
            .arg(file("synced_analysis_version"))
            .arg(observed.clone()),
    )
    .finally(observed);
    let on_conflict = OnConflict::column("file_item_id")
        .update_columns(["cas_hash", "file_size", "media_kind", "title"])
        .value(
            "synced_hash",
            Expr::case(version.clone().gt(0), Expr::col(("excluded", "cas_hash")))
                .finally(Expr::null()),
        )
        .value("synced_analysis_version", version)
        .value(
            "synced_digest",
            Expr::case(same_hash.clone(), file("synced_digest")).finally(Expr::null()),
        )
        .value(
            "sync_revision",
            Expr::case(same_hash, file("sync_revision")).finally(file("sync_revision").add(1)),
        )
        .value("alive", 1)
        .to_owned();
    insert(
        "discovered_files",
        &[
            "file_item_id",
            "cas_hash",
            "file_size",
            "media_kind",
            "title",
            "synced_analysis_version",
            "synced_hash",
        ],
    )
    .on_conflict(on_conflict)
    .to_string(Sqlite)
}

fn pending_lane1_base(media_kind: Option<MediaKind>) -> SelectStatement {
    let mut query = live_files(media_kind);
    query
        .inner_join(
            "cas_analysis",
            analysis("cas_hash")
                .eq(file("cas_hash"))
                .and(analysis("status").eq("ok")),
        )
        .and_where(
            file("synced_analysis_version")
                .lt(analysis("analysis_version"))
                .or(file("synced_hash").is_null())
                .or(file("synced_hash").ne(file("cas_hash")))
                .or(file("synced_digest").ne(analysis("analysis_digest"))),
        );
    query
}

const MEMBER_COLUMNS: [&str; 10] = [
    "cluster_num",
    "file_item_id",
    "rank",
    "sort_ordinal",
    "clarity_score",
    "clarity_grade",
    "eff_res",
    "similarity_bps",
    "overlap_ms",
    "match_note",
];

impl StateDb {
    /// Open or create `media_analysis.sqlite` exclusively (`<path>.lock` +
    /// `PRAGMA locking_mode = EXCLUSIVE` + WAL mode) and apply DDL.
    pub fn open(path: &Path) -> Result<Self, StateError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let lock_path = lock_file_path(path);
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(StateError::AlreadyLocked(lock_path)),
            Err(TryLockError::Error(io)) => return Err(StateError::Io(io)),
        }

        let conn = Connection::open(path)?;
        conn.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
        Self::init_connection(conn, Some(ExclusiveLockFile(lock_file)))
    }

    /// Open an in-memory SQLite state store for tests.
    pub fn open_in_memory() -> Result<Self, StateError> {
        let conn = Connection::open_in_memory()?;
        Self::init_connection(conn, None)
    }

    fn init_connection(
        mut conn: Connection,
        lock_file: Option<ExclusiveLockFile>,
    ) -> Result<Self, StateError> {
        schema::initialize(&mut conn)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;

        Ok(Self {
            conn,
            _lock_file: lock_file,
        })
    }

    /// Return whether any cluster rows have ever been recorded in this state DB.
    pub fn has_any_clusters(&self) -> Result<bool, StateError> {
        let count: i64 = self.conn.query_row(
            &Query::select()
                .expr(Expr::col(Asterisk).count())
                .from("clusters")
                .to_string(Sqlite),
            [],
            |r| r.get(0),
        )?;
        Ok(count > 0)
    }

    /// Hydrate pre-existing CRDT clusters into a fresh/recovering SQLite state store
    /// and advance SQLite's `AUTOINCREMENT` sequence past `max(cluster_num)` so new
    /// clusters NEVER collide with existing `G00001..` CRDT keys.
    pub fn hydrate_crdt_clusters(
        &mut self,
        hydrated: &[HydratedCrdtCluster],
    ) -> Result<usize, StateError> {
        if hydrated.is_empty() {
            return Ok(0);
        }
        let tx = self.conn.transaction()?;
        let mut inserted = 0usize;
        let mut cluster = tx.prepare(
            &insert(
                "clusters",
                &[
                    "cluster_num",
                    "cluster_key",
                    "tier",
                    "media_kind",
                    "signature",
                    "reclaimable_bytes",
                    "savings_band",
                    "dirty",
                    "synced_digest",
                    "dirty_digest",
                    "crdt_item_id",
                ],
            )
            .on_conflict(OnConflict::column("cluster_num").do_nothing().to_owned())
            .to_string(Sqlite),
        )?;
        let mut ins = tx.prepare(&insert("cluster_members", &MEMBER_COLUMNS).to_string(Sqlite))?;
        for h in hydrated {
            let signature = compute_cluster_signature(
                h.tier,
                h.media_kind,
                h.members.iter().map(|m| m.file_item_id.as_str()),
            );
            let digest = compute_raw_cluster_digest(
                h.cluster_num,
                h.tier,
                h.media_kind,
                h.reclaimable_bytes,
                &h.savings_band,
                &h.members,
            );
            let changed = cluster.execute(params![
                h.cluster_num,
                h.cluster_key,
                h.tier.as_str(),
                h.media_kind.as_str(),
                signature,
                std::cmp::min(h.reclaimable_bytes, i64::MAX as u64) as i64,
                h.savings_band,
                0,
                digest,
                digest,
                h.crdt_item_id,
            ])?;
            if changed > 0 {
                inserted += 1;
                for m in &h.members {
                    ins.execute(params![
                        h.cluster_num,
                        m.file_item_id,
                        m.rank,
                        m.sort_ordinal,
                        m.clarity_score,
                        m.clarity_grade,
                        m.effective_resolution,
                        m.similarity_bps,
                        m.overlap_ms,
                        m.match_note,
                    ])?;
                }
            }
        }

        // SQLite advances AUTOINCREMENT for every explicitly inserted rowid.
        drop(ins);
        drop(cluster);
        tx.commit()?;
        Ok(inserted)
    }

    /// Replace the live set of discovered files for the specified media kinds
    /// (preserving `synced_analysis_version` & `sync_revision` when `cas_hash` is unchanged).
    pub fn upsert_discovered_files(
        &mut self,
        files: &[DiscoveredFile],
        scanned_kinds: &[MediaKind],
    ) -> Result<usize, StateError> {
        self.upsert_discovered_files_with_opts(files, scanned_kinds, true, false)
    }

    pub(crate) fn upsert_discovered_files_with_opts(
        &mut self,
        files: &[DiscoveredFile],
        scanned_kinds: &[MediaKind],
        mark_reconcile_pending: bool,
        invalidate_watermark: bool,
    ) -> Result<usize, StateError> {
        let tx = self.conn.transaction()?;
        for &kind in scanned_kinds {
            tx.execute(
                &Query::update()
                    .table("discovered_files")
                    .value("alive", 0)
                    .and_where(col("media_kind").eq(param()))
                    .to_string(Sqlite),
                params![kind.as_str()],
            )?;
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![format!("discovered_kind:{}", kind.as_str()), "1"],
            )?;
        }

        let mut stmt = tx.prepare(&discovered_file_upsert_sql())?;

        let mut upserted = 0usize;
        for f in files {
            if is_empty_media_file(f.file_size, &f.cas_hash) {
                continue;
            }
            stmt.execute(params![
                f.file_item_id,
                f.cas_hash,
                f.file_size as i64,
                f.media_kind.as_str(),
                f.title,
                f.observed_synced_version,
                (f.observed_synced_version > 0).then_some(&f.cas_hash),
            ])?;
            upserted += 1;
        }
        drop(stmt);
        if invalidate_watermark {
            tx.execute(
                &Query::delete()
                    .from_table("meta")
                    .and_where(col("key").eq(param()))
                    .to_string(Sqlite),
                params![META_DISCOVERY_WATERMARK],
            )?;
        }
        if mark_reconcile_pending {
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![META_CLUSTERS_RECONCILE_PENDING, "1"],
            )?;
        }
        tx.commit()?;
        Ok(upserted)
    }

    /// Incrementally reconcile a bounded set of candidate `file_item_id`s in one SQLite
    /// transaction: upsert all non-empty `matched` candidates with identical `ON CONFLICT`
    /// semantics to `upsert_discovered_files`, and mark any candidate in `candidates` not
    /// present in `matched` as `alive = 0` within `scanned_kinds`.
    pub fn reconcile_discovered_candidates(
        &mut self,
        candidates: &BTreeSet<String>,
        matched: &[DiscoveredFile],
        scanned_kinds: &[MediaKind],
    ) -> Result<ReconcileDiscoveredOutcome, StateError> {
        self.reconcile_discovered_candidates_with_opts(
            candidates,
            matched,
            scanned_kinds,
            true,
            false,
        )
    }

    pub(crate) fn reconcile_discovered_candidates_with_opts(
        &mut self,
        candidates: &BTreeSet<String>,
        matched: &[DiscoveredFile],
        scanned_kinds: &[MediaKind],
        mark_reconcile_pending: bool,
        invalidate_watermark: bool,
    ) -> Result<ReconcileDiscoveredOutcome, StateError> {
        let tx = self.conn.transaction()?;
        for &kind in scanned_kinds {
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![format!("discovered_kind:{}", kind.as_str()), "1"],
            )?;
        }

        let mut select_existing = tx.prepare(
            &Query::select()
                .columns(["cas_hash", "file_size", "media_kind", "title", "alive"])
                .from("discovered_files")
                .and_where(col("file_item_id").eq(param()))
                .to_string(Sqlite),
        )?;
        let mut upsert = tx.prepare(&discovered_file_upsert_sql())?;

        let mut matched_ids = HashSet::with_capacity(matched.len());
        let mut changed_files = 0usize;

        for f in matched {
            if is_empty_media_file(f.file_size, &f.cas_hash) {
                continue;
            }
            matched_ids.insert(f.file_item_id.as_str());
            let existing: Option<(String, i64, String, String, i64)> = select_existing
                .query_row(params![f.file_item_id], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })
                .optional()?;
            let row_changed = match existing {
                None => true,
                Some((old_hash, old_size, old_kind, old_title, old_alive)) => {
                    old_alive != 1
                        || old_hash != f.cas_hash
                        || old_size != f.file_size as i64
                        || old_kind != f.media_kind.as_str()
                        || old_title != f.title
                }
            };
            upsert.execute(params![
                f.file_item_id,
                f.cas_hash,
                f.file_size as i64,
                f.media_kind.as_str(),
                f.title,
                f.observed_synced_version,
                (f.observed_synced_version > 0).then_some(&f.cas_hash),
            ])?;
            if row_changed {
                changed_files += 1;
            }
        }
        drop(select_existing);
        drop(upsert);

        if !scanned_kinds.is_empty() {
            let mut mark_dead = tx.prepare(
                &Query::update()
                    .table("discovered_files")
                    .value("alive", 0)
                    .and_where(col("file_item_id").eq(param()))
                    .and_where(col("alive").eq(1))
                    .and_where(col("media_kind").is_in(scanned_kinds.iter().map(|k| k.as_str())))
                    .to_string(Sqlite),
            )?;
            for candidate_id in candidates {
                if matched_ids.contains(candidate_id.as_str()) {
                    continue;
                }
                if mark_dead.execute(params![candidate_id])? > 0 {
                    changed_files += 1;
                }
            }
        }

        if invalidate_watermark && changed_files > 0 {
            tx.execute(
                &Query::delete()
                    .from_table("meta")
                    .and_where(col("key").eq(param()))
                    .to_string(Sqlite),
                params![META_DISCOVERY_WATERMARK],
            )?;
        }

        if mark_reconcile_pending && changed_files > 0 {
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![META_CLUSTERS_RECONCILE_PENDING, "1"],
            )?;
        }

        let alive_in_scope: usize = tx.query_row(
            &live_files_in_kinds(scanned_kinds)
                .expr(Expr::col(Asterisk).count())
                .to_string(Sqlite),
            [],
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(ReconcileDiscoveredOutcome {
            changed_files,
            alive_in_scope,
        })
    }

    /// Count alive non-empty discovered files in scope.
    pub fn count_alive_discovered_files(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<usize, StateError> {
        Ok(self.conn.query_row(
            &live_files(media_kind)
                .expr(Expr::col(Asterisk).count())
                .to_string(Sqlite),
            [],
            |r| r.get(0),
        )?)
    }

    /// Return all persisted `discovered_files` rows ordered by `file_item_id`.
    pub fn list_discovered_files(&self) -> Result<Vec<DiscoveredFileRow>, StateError> {
        let mut stmt = self.conn.prepare(
            &Query::select()
                .columns([
                    "file_item_id",
                    "cas_hash",
                    "file_size",
                    "media_kind",
                    "title",
                    "synced_analysis_version",
                    "synced_hash",
                    "synced_digest",
                    "sync_revision",
                    "alive",
                ])
                .from("discovered_files")
                .order_by("file_item_id", Order::Asc)
                .to_string(Sqlite),
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, i64>(8)?,
                r.get::<_, i64>(9)? != 0,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (
                file_item_id,
                cas_hash,
                file_size,
                kind_s,
                title,
                synced_analysis_version,
                synced_hash,
                synced_digest,
                sync_revision,
                alive,
            ) = row?;
            let media_kind = MediaKind::parse(&kind_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown media_kind {kind_s}")))?;
            out.push(DiscoveredFileRow {
                file_item_id,
                cas_hash,
                file_size: std::cmp::max(file_size, 0) as u64,
                media_kind,
                title,
                synced_analysis_version,
                synced_hash,
                synced_digest,
                sync_revision,
                alive,
            });
        }
        Ok(out)
    }

    fn read_meta(&self, key: &str) -> Result<Option<String>, StateError> {
        Ok(self
            .conn
            .query_row(
                &Query::select()
                    .column("value")
                    .from("meta")
                    .and_where(col("key").eq(param()))
                    .to_string(Sqlite),
                params![key],
                |r| r.get(0),
            )
            .optional()?)
    }

    fn write_meta(&mut self, key: &str, value: &str) -> Result<(), StateError> {
        self.conn.execute(
            &insert("meta", &["key", "value"])
                .replace()
                .to_string(Sqlite),
            params![key, value],
        )?;
        Ok(())
    }

    /// Read persisted incremental discovery watermark from `meta` (failing closed to `None`
    /// on missing or unparseable JSON).
    pub fn discovery_watermark(&self) -> Result<Option<DiscoveryWatermark>, StateError> {
        Ok(self
            .read_meta(META_DISCOVERY_WATERMARK)?
            .and_then(|raw| serde_json::from_str::<DiscoveryWatermark>(&raw).ok()))
    }

    /// Persist incremental discovery watermark in `meta`.
    pub fn set_discovery_watermark(
        &mut self,
        watermark: &DiscoveryWatermark,
    ) -> Result<(), StateError> {
        let encoded = serde_json::to_string(watermark)
            .map_err(|e| StateError::InvalidData(format!("failed to encode watermark: {e}")))?;
        self.write_meta(META_DISCOVERY_WATERMARK, &encoded)
    }

    /// Read persisted similarity schema verification marker from `meta`.
    pub fn similarity_schema_verified(&self) -> Result<Option<SchemaVerifiedMarker>, StateError> {
        Ok(self
            .read_meta(META_SIMILARITY_SCHEMA_VERIFIED)?
            .and_then(|raw| serde_json::from_str::<SchemaVerifiedMarker>(&raw).ok()))
    }

    /// Persist similarity schema verification marker in `meta`.
    pub fn set_similarity_schema_verified(
        &mut self,
        marker: &SchemaVerifiedMarker,
    ) -> Result<(), StateError> {
        let encoded = serde_json::to_string(marker)
            .map_err(|e| StateError::InvalidData(format!("failed to encode schema marker: {e}")))?;
        self.write_meta(META_SIMILARITY_SCHEMA_VERIFIED, &encoded)
    }

    /// Return whether local `discovered_files` / `cas_analysis` changes have not yet
    /// completed a full cluster reconciliation pass.
    pub fn clusters_reconcile_pending(&self) -> Result<bool, StateError> {
        Ok(self.read_meta(META_CLUSTERS_RECONCILE_PENDING)?.as_deref() == Some("1"))
    }

    /// Update the local pending-cluster-reconciliation flag in `meta`.
    pub fn set_clusters_reconcile_pending(&mut self, pending: bool) -> Result<(), StateError> {
        self.write_meta(
            META_CLUSTERS_RECONCILE_PENDING,
            if pending { "1" } else { "0" },
        )
    }

    /// Atomically commit Phase 0 watermark progress, schema verification marker,
    /// and optionally clear the pending cluster reconciliation flag in one SQLite transaction.
    pub(crate) fn commit_phase0_progress(
        &mut self,
        watermark: Option<&DiscoveryWatermark>,
        schema_verified: Option<&SchemaVerifiedMarker>,
        clear_clusters_reconcile_pending: bool,
    ) -> Result<(), StateError> {
        if watermark.is_none() && schema_verified.is_none() && !clear_clusters_reconcile_pending {
            return Ok(());
        }
        let encoded_watermark = watermark
            .map(|w| {
                serde_json::to_string(w).map_err(|e| {
                    StateError::InvalidData(format!("failed to encode watermark: {e}"))
                })
            })
            .transpose()?;
        let encoded_schema = schema_verified
            .map(|m| {
                serde_json::to_string(m).map_err(|e| {
                    StateError::InvalidData(format!("failed to encode schema marker: {e}"))
                })
            })
            .transpose()?;
        let tx = self.conn.transaction()?;
        if let Some(encoded) = encoded_watermark {
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![META_DISCOVERY_WATERMARK, encoded],
            )?;
        }
        if let Some(encoded) = encoded_schema {
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![META_SIMILARITY_SCHEMA_VERIFIED, encoded],
            )?;
        }
        if clear_clusters_reconcile_pending {
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![META_CLUSTERS_RECONCILE_PENDING, "0"],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// List unique CAS hashes belonging to alive non-empty discovered files that have not yet
    /// been analyzed at `ANALYSIS_VERSION`, OR have a `retryable_error` due at `now_ms`.
    ///
    /// Prioritizes smaller files (`<= 200 MiB`) first and orders by normalized title so
    /// re-encodes, resolution variants, and clips surface quickly during Phase 1.
    pub fn list_pending_cas(
        &self,
        media_kind: Option<MediaKind>,
        now_ms: i64,
    ) -> Result<Vec<PendingCas>, StateError> {
        let mut out = Vec::new();
        let size = file("file_size").min();
        let query = live_files(media_kind)
            .columns([
                ("discovered_files", "cas_hash"),
                ("discovered_files", "media_kind"),
            ])
            .left_join("cas_analysis", analysis("cas_hash").eq(file("cas_hash")))
            .and_where(
                analysis("cas_hash")
                    .is_null()
                    .or(analysis("analysis_version").lt(ANALYSIS_VERSION))
                    .or(analysis("status")
                        .eq("retryable_error")
                        .and(analysis("next_retry_at_ms").lte(param()))),
            )
            .group_by_columns([
                ("discovered_files", "cas_hash"),
                ("discovered_files", "media_kind"),
            ])
            .order_by_expr(
                Expr::case(size.clone().lte(200 * 1024 * 1024), 0)
                    .finally(1)
                    .into(),
                Order::Asc,
            )
            .order_by_expr(
                Func::lower(Func::cust("TRIM").arg(file("title").min())).into(),
                Order::Asc,
            )
            .order_by_expr(size, Order::Asc)
            .order_by(("discovered_files", "cas_hash"), Order::Asc)
            .to_string(Sqlite);
        let mut stmt = self.conn.prepare(&query)?;
        let rows = stmt.query_map(params![now_ms], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (cas_hash, kind_s) = row?;
            let kind = MediaKind::parse(&kind_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown media_kind {kind_s}")))?;
            out.push(PendingCas {
                cas_hash,
                media_kind: kind,
            });
        }
        Ok(out)
    }

    /// Persist a successful CAS media analysis result and bump `sync_revision` on
    /// linked discovered files whenever the Lane 1 payload digest actually changed.
    pub fn record_cas_success(
        &mut self,
        cas_hash: &str,
        media: &AnalyzedMedia,
    ) -> Result<(), StateError> {
        let digest = compute_analysis_digest(cas_hash, media);
        let tx = self.conn.transaction()?;
        let prev_digest: Option<String> = tx
            .query_row(
                &Query::select()
                    .column("analysis_digest")
                    .from("cas_analysis")
                    .and_where(col("cas_hash").eq(param()))
                    .and_where(col("status").eq("ok"))
                    .to_string(Sqlite),
                params![cas_hash],
                |r| r.get(0),
            )
            .optional()?;

        let columns = [
            "cas_hash",
            "analysis_version",
            "media_kind",
            "status",
            "duration_ms",
            "width",
            "height",
            "eff_height",
            "codec",
            "bitrate_bps",
            "fps_milli",
            "clarity_score",
            "clarity_grade",
            "clarity_flags",
            "pdq_hex",
            "fp_digest",
            "vpdq_blob",
            "vpdq_summary_json",
            "analysis_digest",
        ];
        tx.execute(
            &insert("cas_analysis", &columns)
                .on_conflict(
                    OnConflict::column("cas_hash")
                        .update_columns(columns.into_iter().skip(1))
                        .value("retry_count", 0)
                        .value("next_retry_at_ms", 0)
                        .value("error", Expr::null())
                        .to_owned(),
                )
                .to_string(Sqlite),
            params![
                cas_hash,
                media.analysis_version,
                media.media_kind.as_str(),
                "ok",
                media.duration_ms as i64,
                i64::from(media.width),
                i64::from(media.height),
                media.effective_resolution,
                media.codec,
                media.bitrate_bps as i64,
                i64::from(media.fps_milli),
                media.clarity_score,
                media.clarity_grade,
                media.clarity_flags,
                media.pdq_hex,
                media.fp_digest,
                media.vpdq_blob,
                media.vpdq_summary_json,
                digest,
            ],
        )?;

        if prev_digest.as_deref() != Some(digest.as_str()) {
            tx.execute(
                &Query::update()
                    .table("discovered_files")
                    .value("sync_revision", col("sync_revision").add(1))
                    .and_where(col("cas_hash").eq(param()))
                    .and_where(
                        col("synced_digest")
                            .is_null()
                            .or(col("synced_digest").ne(param())),
                    )
                    .to_string(Sqlite),
                params![cas_hash, digest],
            )?;
            // Invalidate MIH cache entries for a newly analyzed or changed CAS.
            tx.execute(
                &Query::delete()
                    .from_table("pair_matches")
                    .and_where(col("cas_a").eq(param()).or(col("cas_b").eq(param())))
                    .to_string(Sqlite),
                params![cas_hash, cas_hash],
            )?;
            tx.execute(
                &Query::delete()
                    .from_table("pair_cache_cas")
                    .and_where(col("cas_hash").eq(param()))
                    .to_string(Sqlite),
                params![cas_hash],
            )?;
            tx.execute(
                &insert("meta", &["key", "value"])
                    .replace()
                    .to_string(Sqlite),
                params![META_CLUSTERS_RECONCILE_PENDING, "1"],
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Persist a CAS analysis failure, distinguishing transient `retryable_error`
    /// (with exponential backoff up to `MAX_EXTRACTION_RETRIES`) from `permanent_error`.
    pub fn record_cas_error(
        &mut self,
        cas_hash: &str,
        media_kind: MediaKind,
        error_msg: &str,
        retryable: bool,
        now_ms: i64,
    ) -> Result<&'static str, StateError> {
        let truncated: String = error_msg.chars().take(512).collect();
        let prev_retries: i64 = self
            .conn
            .query_row(
                &Query::select()
                    .column("retry_count")
                    .from("cas_analysis")
                    .and_where(col("cas_hash").eq(param()))
                    .to_string(Sqlite),
                params![cas_hash],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);

        let (status, retry_count, next_retry_at_ms) = if retryable {
            let next_count = prev_retries.saturating_add(1);
            if next_count < MAX_EXTRACTION_RETRIES {
                (
                    "retryable_error",
                    next_count,
                    now_ms.saturating_add(retry_backoff_ms(next_count)),
                )
            } else {
                ("permanent_error", next_count, 0)
            }
        } else {
            ("permanent_error", prev_retries.saturating_add(1), 0)
        };

        let columns = [
            "cas_hash",
            "analysis_version",
            "media_kind",
            "status",
            "retry_count",
            "next_retry_at_ms",
            "error",
        ];
        self.conn.execute(
            &insert("cas_analysis", &columns)
                .on_conflict(
                    OnConflict::column("cas_hash")
                        .update_columns(columns.into_iter().skip(1))
                        .to_owned(),
                )
                .to_string(Sqlite),
            params![
                cas_hash,
                ANALYSIS_VERSION,
                media_kind.as_str(),
                status,
                retry_count,
                next_retry_at_ms,
                truncated,
            ],
        )?;
        Ok(status)
    }

    /// Load all alive non-empty discovered files joined with any completed `cas_analysis`
    /// metrics for clustering (Phase 0 and Phase 1).
    pub fn load_cluster_inputs(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<Vec<ClusterInputItem>, StateError> {
        let query = live_files(media_kind)
            .exprs([
                file("file_item_id"),
                file("cas_hash"),
                file("media_kind"),
                file("file_size"),
                analysis("duration_ms").if_null(0),
                analysis("clarity_score").if_null(0),
                analysis("clarity_grade").if_null("D"),
                analysis("clarity_flags").if_null(0),
                analysis("eff_height").if_null(0),
                analysis("bitrate_bps").if_null(0),
            ])
            .left_join(
                "cas_analysis",
                analysis("cas_hash")
                    .eq(file("cas_hash"))
                    .and(analysis("status").eq("ok")),
            )
            .order_by(("discovered_files", "file_item_id"), Order::Asc)
            .to_string(Sqlite);
        let mut stmt = self.conn.prepare(&query)?;
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(ClusterInputItem, String)> {
            let clarity_score: i64 = r.get(5)?;
            let grade: String = r.get(6)?;
            let kind_s: String = r.get(2)?;
            Ok((
                ClusterInputItem {
                    file_item_id: r.get(0)?,
                    cas_hash: r.get(1)?,
                    media_kind: MediaKind::Video,
                    file_size: std::cmp::max(r.get::<_, i64>(3)?, 0) as u64,
                    duration_ms: std::cmp::max(r.get::<_, i64>(4)?, 0) as u64,
                    clarity_score,
                    clarity_grade: if grade.is_empty() {
                        clarity_grade(clarity_score).to_owned()
                    } else {
                        grade
                    },
                    clarity_flags: r.get(7)?,
                    effective_resolution: r.get(8)?,
                    bitrate_bps: std::cmp::max(r.get::<_, i64>(9)?, 0) as u64,
                },
                kind_s,
            ))
        };

        let mut out = Vec::new();
        let rows = stmt.query_map([], map_row)?;
        for row in rows {
            let (mut item, kind_s) = row?;
            item.media_kind = MediaKind::parse(&kind_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown media_kind {kind_s}")))?;
            out.push(item);
        }
        Ok(out)
    }

    /// Load all analyzed `vpdq_blob` tracks belonging to currently alive non-empty files for MIH matching.
    pub fn load_indexed_media(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<Vec<IndexedMedia>, StateError> {
        Ok(self
            .indexed_tracks(media_kind)?
            .into_iter()
            .map(|(track, _)| track)
            .collect())
    }

    /// Load fingerprints with the digests used for incremental matching.
    pub fn load_indexed_media_with_digests(
        &self,
        media_kind: MediaKind,
    ) -> Result<Vec<(IndexedMedia, String)>, StateError> {
        self.indexed_tracks(Some(media_kind))
    }

    fn indexed_tracks(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<Vec<(IndexedMedia, String)>, StateError> {
        let mut query = live_files(None);
        query
            .distinct()
            .exprs([
                analysis("cas_hash"),
                analysis("vpdq_blob"),
                analysis("analysis_digest"),
            ])
            .inner_join("cas_analysis", analysis("cas_hash").eq(file("cas_hash")))
            .and_where(analysis("status").eq("ok"))
            .and_where(analysis("vpdq_blob").is_not_null())
            .order_by(("cas_analysis", "cas_hash"), Order::Asc);
        if let Some(kind) = media_kind {
            query.and_where(analysis("media_kind").eq(kind.as_str()));
        }
        let mut stmt = self.conn.prepare(&query.to_string(Sqlite))?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (cas_hash, blob, digest) = row?;
            if let Ok(track) = decode_vpdq_blob(&blob) {
                out.push((
                    IndexedMedia {
                        id: cas_hash,
                        media_kind: track.media_kind,
                        duration_ms: track.duration_ms,
                        crop: track.crop,
                        frames: track.frames,
                    },
                    digest,
                ));
            }
        }
        Ok(out)
    }

    /// Read persisted incremental MIH cache metadata for `media_kind`:
    /// `(last_stop_video_limit, map of cached cas_hash -> analysis_digest)`.
    pub fn pair_cache_state(
        &self,
        media_kind: MediaKind,
    ) -> Result<(Option<usize>, HashMap<String, String>), StateError> {
        let stop_key = format!("pair_cache_stop_limit:{}", media_kind.as_str());
        let stop_limit: Option<usize> = self
            .conn
            .query_row(
                &Query::select()
                    .column("value")
                    .from("meta")
                    .and_where(col("key").eq(param()))
                    .to_string(Sqlite),
                params![stop_key],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .and_then(|s| s.parse::<usize>().ok());

        let mut cached = HashMap::new();
        let mut stmt = self.conn.prepare(
            &Query::select()
                .columns(["cas_hash", "analysis_digest"])
                .from("pair_cache_cas")
                .and_where(col("media_kind").eq(param()))
                .to_string(Sqlite),
        )?;
        let rows = stmt.query_map(params![media_kind.as_str()], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (cas, digest) = row?;
            cached.insert(cas, digest);
        }
        Ok((stop_limit, cached))
    }

    /// Clear persisted MIH `pair_matches` and `pair_cache_cas` for `media_kind`.
    pub fn clear_pair_cache(
        &mut self,
        media_kind: MediaKind,
        stop_video_limit: usize,
    ) -> Result<(), StateError> {
        self.replace_pair_matches(media_kind, stop_video_limit, &[], &[])
    }

    /// Replace all persisted MIH `pair_matches` and `pair_cache_cas` for `media_kind`
    /// after a full `MihIndex::find_all_matches` build.
    pub fn replace_pair_matches(
        &mut self,
        media_kind: MediaKind,
        stop_video_limit: usize,
        indexed_cas: &[(String, String)],
        matches: &[PairMatch],
    ) -> Result<(), StateError> {
        let tx = self.conn.transaction()?;
        for table in ["pair_matches", "pair_cache_cas"] {
            tx.execute(
                &Query::delete()
                    .from_table(table)
                    .and_where(col("media_kind").eq(param()))
                    .to_string(Sqlite),
                params![media_kind.as_str()],
            )?;
        }
        insert_pair_cache(&tx, media_kind, indexed_cas)?;
        insert_pair_matches_in_tx(&tx, media_kind, matches)?;
        tx.execute(
            &insert("meta", &["key", "value"])
                .replace()
                .to_string(Sqlite),
            params![
                format!("pair_cache_stop_limit:{}", media_kind.as_str()),
                stop_video_limit.to_string(),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Incrementally prune removed/re-analyzed CAS hashes and merge newly verified
    /// MIH `PairMatch` rows into `pair_matches` + `pair_cache_cas`.
    pub fn apply_incremental_pair_matches(
        &mut self,
        media_kind: MediaKind,
        removed_or_changed_cas: &[String],
        updated_cas: &[(String, String)],
        new_matches: &[PairMatch],
    ) -> Result<(), StateError> {
        let tx = self.conn.transaction()?;
        if !removed_or_changed_cas.is_empty() {
            let mut del_pair = tx.prepare(
                &Query::delete()
                    .from_table("pair_matches")
                    .and_where(col("media_kind").eq(param()))
                    .and_where(col("cas_a").eq(param()).or(col("cas_b").eq(param())))
                    .to_string(Sqlite),
            )?;
            let mut del_cas = tx.prepare(
                &Query::delete()
                    .from_table("pair_cache_cas")
                    .and_where(col("media_kind").eq(param()))
                    .and_where(col("cas_hash").eq(param()))
                    .to_string(Sqlite),
            )?;
            for cas in removed_or_changed_cas {
                del_pair.execute(params![media_kind.as_str(), cas, cas])?;
                del_cas.execute(params![media_kind.as_str(), cas])?;
            }
        }
        insert_pair_cache(&tx, media_kind, updated_cas)?;
        insert_pair_matches_in_tx(&tx, media_kind, new_matches)?;
        tx.commit()?;
        Ok(())
    }

    /// Load all persisted MIH `PairMatch` rows for `media_kind` in canonical `(cas_a, cas_b)` order.
    pub fn load_pair_matches(
        &self,
        media_kind: MediaKind,
        idx_by_cas: &HashMap<String, usize>,
    ) -> Result<Vec<PairMatch>, StateError> {
        let mut stmt = self.conn.prepare(
            &Query::select()
                .columns([
                    "cas_a",
                    "cas_b",
                    "tier",
                    "similarity_bps",
                    "overlap_ms",
                    "match_note",
                    "a_is_longer_hub",
                    "flipped",
                    "mean_hamming_x10",
                ])
                .from("pair_matches")
                .and_where(col("media_kind").eq(param()))
                .order_by("cas_a", Order::Asc)
                .order_by("cas_b", Order::Asc)
                .to_string(Sqlite),
        )?;
        let rows = stmt.query_map(params![media_kind.as_str()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, i64>(6)? != 0,
                r.get::<_, i64>(7)? != 0,
                r.get::<_, i64>(8)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (
                cas_a,
                cas_b,
                tier_s,
                similarity_bps,
                overlap_ms,
                match_note,
                a_is_longer_hub,
                flipped,
                mean_hamming_x10,
            ) = row?;
            let tier = SimilarityTier::parse(&tier_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown pair tier {tier_s}")))?;
            let idx_a = idx_by_cas.get(&cas_a).copied().unwrap_or(0);
            let idx_b = idx_by_cas.get(&cas_b).copied().unwrap_or(0);
            out.push(PairMatch {
                idx_a,
                idx_b,
                id_a: cas_a,
                id_b: cas_b,
                tier,
                media_kind,
                similarity_bps,
                overlap_ms,
                match_note,
                a_is_longer_hub,
                flipped,
                mean_hamming_x10: std::cmp::max(mean_hamming_x10, 0) as u32,
            });
        }
        Ok(out)
    }

    /// Reconcile newly computed clusters against SQLite `clusters` / `cluster_members`
    /// while guaranteeing existing monotonic `cluster_key`s (`G00001`, ...) are NEVER
    /// renumbered and `sync_revision` monotonically advances on every content transition.
    ///
    /// Pass `dissolve_unclaimed = false` during partial/Phase-0 passes so hydrated or
    /// previously computed perceptual clusters are never prematurely dissolved before
    /// all pending CAS items finish analysis.
    pub fn reconcile_clusters(
        &mut self,
        computed: &[ComputedCluster],
        scoped_kinds: &[MediaKind],
        dissolve_unclaimed: bool,
    ) -> Result<ReconcileStats, StateError> {
        self.reconcile_clusters_with_ignores(
            computed,
            scoped_kinds,
            dissolve_unclaimed,
            &HashSet::new(),
        )
    }

    /// Reconcile newly computed clusters against SQLite `clusters` / `cluster_members`
    /// while dissolving any unclaimed cluster whose distinct alive CAS set is `< 2`
    /// or matches an explicit CRDT `trove:similarity_ignore` signature even during
    /// partial passes (`dissolve_unclaimed = false`).
    pub fn reconcile_clusters_with_ignores(
        &mut self,
        computed: &[ComputedCluster],
        scoped_kinds: &[MediaKind],
        dissolve_unclaimed: bool,
        ignored_signatures: &HashSet<String>,
    ) -> Result<ReconcileStats, StateError> {
        let mut stats = ReconcileStats::default();
        let tx = self.conn.transaction()?;

        #[derive(Clone)]
        struct ExistingCluster {
            cluster_num: i64,
            tier: SimilarityTier,
            media_kind: MediaKind,
            signature: String,
            synced_digest: Option<String>,
            dirty_digest: Option<String>,
            member_ids: BTreeSet<String>,
        }

        let scope_set: HashSet<MediaKind> = scoped_kinds.iter().copied().collect();
        let mut existing: Vec<ExistingCluster> = Vec::new();
        {
            let mut stmt = tx.prepare(
                &Query::select()
                    .columns([
                        "cluster_num",
                        "tier",
                        "media_kind",
                        "signature",
                        "synced_digest",
                        "dirty_digest",
                    ])
                    .from("clusters")
                    .and_where(col("active").eq(1))
                    .order_by("cluster_num", Order::Asc)
                    .to_string(Sqlite),
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                ))
            })?;
            for row in rows {
                let (cluster_num, tier_s, kind_s, signature, synced_digest, dirty_digest) = row?;
                let Some(tier) = SimilarityTier::parse(&tier_s) else {
                    continue;
                };
                let Some(media_kind) = MediaKind::parse(&kind_s) else {
                    continue;
                };
                if !scope_set.is_empty() && !scope_set.contains(&media_kind) {
                    continue;
                }
                existing.push(ExistingCluster {
                    cluster_num,
                    tier,
                    media_kind,
                    signature,
                    synced_digest,
                    dirty_digest,
                    member_ids: BTreeSet::new(),
                });
            }
        }
        {
            let mut m_stmt = tx.prepare(
                &Query::select()
                    .column("file_item_id")
                    .from("cluster_members")
                    .and_where(col("cluster_num").eq(param()))
                    .to_string(Sqlite),
            )?;
            for ex in &mut existing {
                let rows = m_stmt.query_map(params![ex.cluster_num], |r| r.get::<_, String>(0))?;
                for r in rows {
                    ex.member_ids.insert(r?);
                }
            }
        }

        let mut exact_lookup: HashMap<(SimilarityTier, MediaKind, String), Vec<usize>> =
            HashMap::new();
        for (idx, ex) in existing.iter().enumerate() {
            exact_lookup
                .entry((ex.tier, ex.media_kind, ex.signature.clone()))
                .or_default()
                .push(idx);
        }

        let mut claimed_existing = vec![false; existing.len()];
        let mut assigned_existing: Vec<Option<usize>> = vec![None; computed.len()];

        // Pass A: exact signature reuse.
        for (c_idx, comp) in computed.iter().enumerate() {
            if let Some(candidates) =
                exact_lookup.get(&(comp.tier, comp.media_kind, comp.signature.clone()))
                && let Some(&ex_idx) = candidates.iter().find(|&&i| !claimed_existing[i])
            {
                claimed_existing[ex_idx] = true;
                assigned_existing[c_idx] = Some(ex_idx);
                stats.exact_reused += 1;
            }
        }

        // Pass B: overlap reuse within the same `(tier, media_kind)`.
        for (c_idx, comp) in computed.iter().enumerate() {
            if assigned_existing[c_idx].is_some() {
                continue;
            }
            let comp_ids: BTreeSet<&str> = comp
                .members
                .iter()
                .map(|m| m.file_item_id.as_str())
                .collect();
            let mut best: Option<(usize, usize, i64, usize)> = None;
            for (ex_idx, ex) in existing.iter().enumerate() {
                if claimed_existing[ex_idx]
                    || ex.tier != comp.tier
                    || ex.media_kind != comp.media_kind
                {
                    continue;
                }
                let overlap = ex
                    .member_ids
                    .iter()
                    .filter(|id| comp_ids.contains(id.as_str()))
                    .count();
                if overlap == 0 {
                    continue;
                }
                let min_needed = if ex.member_ids.len() >= 3 && comp_ids.len() >= 3 {
                    2
                } else {
                    1
                };
                if overlap < min_needed {
                    continue;
                }
                let union_len = ex.member_ids.len() + comp_ids.len() - overlap;
                let jaccard_bp = (overlap * 10_000) / std::cmp::max(union_len, 1);
                let cand = (overlap, jaccard_bp, -ex.cluster_num, ex_idx);
                if best.is_none_or(|cur| cand > cur) {
                    best = Some(cand);
                }
            }
            if let Some((_, _, _, ex_idx)) = best {
                claimed_existing[ex_idx] = true;
                assigned_existing[c_idx] = Some(ex_idx);
                stats.overlap_reused += 1;
            }
        }

        // Keep the hot reconciliation loop free of SQL construction and preparation.
        let mut create = tx.prepare(
            &insert(
                "clusters",
                &[
                    "cluster_key",
                    "tier",
                    "media_kind",
                    "signature",
                    "reclaimable_bytes",
                    "savings_band",
                ],
            )
            .to_string(Sqlite),
        )?;
        let mut set_key = tx.prepare(
            &Query::update()
                .table("clusters")
                .value("cluster_key", param())
                .and_where(col("cluster_num").eq(param()))
                .to_string(Sqlite),
        )?;
        let mut update = tx.prepare(
            &Query::update()
                .table("clusters")
                .value("tier", param())
                .value("media_kind", param())
                .value("signature", param())
                .value("reclaimable_bytes", param())
                .value("savings_band", param())
                .value("active", 1)
                .value("dirty", Expr::case(param().eq(1), 1).finally(col("dirty")))
                .value("dirty_digest", Func::if_null(param(), col("dirty_digest")))
                .value("sync_revision", col("sync_revision").add(param()))
                .and_where(col("cluster_num").eq(param()))
                .to_string(Sqlite),
        )?;
        let mut remove_members = tx.prepare(
            &Query::delete()
                .from_table("cluster_members")
                .and_where(col("cluster_num").eq(param()))
                .to_string(Sqlite),
        )?;
        let mut ins = tx.prepare(&insert("cluster_members", &MEMBER_COLUMNS).to_string(Sqlite))?;

        for (c_idx, comp) in computed.iter().enumerate() {
            let (cluster_num, prev_synced, prev_dirty, is_new) = match assigned_existing[c_idx] {
                Some(ex_idx) => (
                    existing[ex_idx].cluster_num,
                    existing[ex_idx].synced_digest.as_deref(),
                    existing[ex_idx].dirty_digest.as_deref(),
                    false,
                ),
                None => {
                    let placeholder = format!("__pending_{c_idx}");
                    create.execute(params![
                        placeholder,
                        comp.tier.as_str(),
                        comp.media_kind.as_str(),
                        comp.signature,
                        std::cmp::min(comp.reclaimable_bytes, i64::MAX as u64) as i64,
                        comp.savings_band,
                    ])?;
                    let num = tx.last_insert_rowid();
                    let key = format_cluster_key(num);
                    set_key.execute(params![key, num])?;
                    stats.created += 1;
                    (num, None, None, true)
                }
            };

            let desired_digest = compute_cluster_content_digest(cluster_num, comp);
            let is_dirty = prev_synced != Some(desired_digest.as_str());
            let content_transitioned =
                !is_new && is_dirty && prev_dirty != Some(desired_digest.as_str());
            if is_dirty {
                stats.marked_dirty += 1;
            }

            update.execute(params![
                comp.tier.as_str(),
                comp.media_kind.as_str(),
                comp.signature,
                std::cmp::min(comp.reclaimable_bytes, i64::MAX as u64) as i64,
                comp.savings_band,
                is_dirty,
                is_dirty.then_some(&desired_digest),
                content_transitioned,
                cluster_num,
            ])?;

            remove_members.execute(params![cluster_num])?;
            for m in &comp.members {
                ins.execute(params![
                    cluster_num,
                    m.file_item_id,
                    m.rank,
                    sort_ordinal(cluster_num, m.rank),
                    m.clarity_score,
                    m.clarity_grade,
                    m.effective_resolution,
                    m.similarity_bps,
                    m.overlap_ms,
                    m.match_note,
                ])?;
            }
        }

        // Pass D: mark unclaimed active clusters as dissolved (`active = 0, dirty = 1`)
        // and advance `sync_revision`.
        //
        // On complete passes (`dissolve_unclaimed = true`), every unclaimed active cluster
        // in scope dissolves. On partial/Phase-0 passes (`dissolve_unclaimed = false`),
        // still dissolve unclaimed clusters for any already-discovered media kind that no
        // longer have at least 2 live non-empty discovered members (checking across all
        // kinds so files deduplicated under another kind in `All` mode are never falsely
        // dissolved, while legacy 0-byte clusters dissolve immediately even if 0 non-empty
        // rows were inserted for that kind).
        let mut discovered_kinds: HashSet<MediaKind> = HashSet::new();
        let mut valid_alive_cas_by_file: HashMap<String, String> = HashMap::new();
        if !dissolve_unclaimed {
            {
                let mut m_stmt = tx.prepare(
                    &Query::select()
                        .column("key")
                        .from("meta")
                        .and_where(col("key").like("discovered_kind:%"))
                        .and_where(col("value").eq("1"))
                        .to_string(Sqlite),
                )?;
                let rows = m_stmt.query_map([], |r| r.get::<_, String>(0))?;
                for row in rows {
                    let key = row?;
                    if let Some(kind_s) = key.strip_prefix("discovered_kind:")
                        && let Some(kind) = MediaKind::parse(kind_s)
                    {
                        discovered_kinds.insert(kind);
                    }
                }
            }
            {
                let mut k_stmt = tx.prepare(
                    &Query::select()
                        .distinct()
                        .column("media_kind")
                        .from("discovered_files")
                        .to_string(Sqlite),
                )?;
                let rows = k_stmt.query_map([], |r| r.get::<_, String>(0))?;
                for row in rows {
                    if let Some(kind) = MediaKind::parse(&row?) {
                        discovered_kinds.insert(kind);
                    }
                }
            }
            if !discovered_kinds.is_empty() {
                let mut v_stmt = tx.prepare(
                    &live_files(None)
                        .columns(["file_item_id", "cas_hash"])
                        .to_string(Sqlite),
                )?;
                let rows = v_stmt
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
                for row in rows {
                    let (file_id, cas_hash) = row?;
                    valid_alive_cas_by_file.insert(file_id, cas_hash);
                }
            }
        }

        let mut dissolve = tx.prepare(
            &Query::update()
                .table("clusters")
                .value("active", 0)
                .value("dirty", 1)
                .value("dirty_digest", "__dissolved__")
                .value("sync_revision", col("sync_revision").add(1))
                .and_where(col("cluster_num").eq(param()))
                .to_string(Sqlite),
        )?;
        for (ex_idx, ex) in existing.iter().enumerate() {
            if claimed_existing[ex_idx] {
                continue;
            }
            let should_dissolve = if dissolve_unclaimed {
                true
            } else if discovered_kinds.contains(&ex.media_kind) {
                let distinct_cas: BTreeSet<&str> = ex
                    .member_ids
                    .iter()
                    .filter_map(|id| valid_alive_cas_by_file.get(id).map(String::as_str))
                    .collect();
                distinct_cas.len() < 2
                    || (!ignored_signatures.is_empty()
                        && ignored_signatures.contains(&sim_ignore_signature(
                            ex.tier.as_str(),
                            distinct_cas.iter().copied(),
                        )))
            } else {
                false
            };
            if !should_dissolve {
                continue;
            }
            dissolve.execute(params![ex.cluster_num])?;
            remove_members.execute(params![ex.cluster_num])?;
            stats.dissolved += 1;
            stats.marked_dirty += 1;
        }

        drop((create, set_key, update, remove_members, ins, dissolve));
        tx.commit()?;
        Ok(stats)
    }

    /// Return whether any live non-empty discovered files in scope have unsynced Lane 1 metrics.
    pub fn has_pending_lane1_files(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<bool, StateError> {
        let query = pending_lane1_base(media_kind)
            .expr(Expr::val(1))
            .limit(1)
            .to_string(Sqlite);
        Ok(self
            .conn
            .query_row(&query, [], |r| r.get::<_, i64>(0))
            .optional()?
            .is_some())
    }

    /// List live non-empty files with completed `cas_analysis` that have not yet been synced to CRDT (Lane 1).
    pub fn list_pending_lane1_files(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<Vec<PendingLane1File>, StateError> {
        let query = pending_lane1_base(media_kind)
            .exprs([
                file("file_item_id"),
                file("cas_hash"),
                analysis("analysis_version"),
                analysis("media_kind"),
                file("sync_revision"),
                analysis("analysis_digest"),
                analysis("fp_digest"),
                analysis("pdq_hex"),
                analysis("vpdq_summary_json"),
                analysis("clarity_score"),
                analysis("clarity_grade"),
                analysis("clarity_flags"),
                analysis("eff_height"),
                analysis("codec"),
                analysis("bitrate_bps"),
                analysis("fps_milli"),
            ])
            .order_by(("discovered_files", "file_item_id"), Order::Asc)
            .to_string(Sqlite);
        let mut stmt = self.conn.prepare(&query)?;
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(PendingLane1File, String)> {
            let kind_s: String = r.get(3)?;
            Ok((
                PendingLane1File {
                    file_item_id: r.get(0)?,
                    cas_hash: r.get(1)?,
                    analysis_version: r.get(2)?,
                    sync_revision: r.get(4)?,
                    analysis_digest: r.get(5)?,
                    fp_algo: String::new(),
                    fp_digest: r.get(6)?,
                    pdq_hex: r.get(7)?,
                    vpdq_summary_json: r.get(8)?,
                    clarity_score: r.get(9)?,
                    clarity_grade: r.get(10)?,
                    clarity_flags: r.get(11)?,
                    effective_resolution: r.get(12)?,
                    codec: r.get(13)?,
                    bitrate_bps: r.get(14)?,
                    fps_milli: r.get(15)?,
                },
                kind_s,
            ))
        };

        let mut out = Vec::new();
        let rows = stmt.query_map([], map_row)?;
        for row in rows {
            let (mut item, kind_s) = row?;
            let kind = MediaKind::parse(&kind_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown media_kind {kind_s}")))?;
            item.fp_algo = kind.fp_algo().to_owned();
            out.push(item);
        }
        Ok(out)
    }

    /// Mark a batch of Lane 1 file items as durably synced at `analysis_version` & `analysis_digest`.
    pub fn mark_lane1_synced(
        &mut self,
        synced: &[(String, String, i64, String)],
    ) -> Result<(), StateError> {
        let tx = self.conn.transaction()?;
        let mut stmt = tx.prepare(
            &Query::update()
                .table("discovered_files")
                .value("synced_analysis_version", param())
                .value("synced_hash", col("cas_hash"))
                .value("synced_digest", param())
                .and_where(col("file_item_id").eq(param()))
                .and_where(col("cas_hash").eq(param()))
                .to_string(Sqlite),
        )?;
        for (file_id, cas_hash, version, digest) in synced {
            stmt.execute(params![version, digest, file_id, cas_hash])?;
        }
        drop(stmt);
        tx.commit()?;
        Ok(())
    }

    /// Return whether any clusters are currently marked dirty (`dirty = 1`).
    pub fn has_dirty_clusters(&self) -> Result<bool, StateError> {
        let query = Query::select()
            .expr(Expr::val(1))
            .from("clusters")
            .and_where(col("dirty").eq(1))
            .limit(1)
            .to_string(Sqlite);
        Ok(self
            .conn
            .query_row(&query, [], |r| r.get::<_, i64>(0))
            .optional()?
            .is_some())
    }

    /// Load all dirty clusters (`dirty = 1`) along with their ranked members.
    pub fn list_dirty_clusters(&self) -> Result<Vec<StoredCluster>, StateError> {
        self.load_clusters_where(col("dirty").eq(1))
    }

    /// Load all currently active clusters (`active = 1`) along with their ranked members.
    pub fn list_active_clusters(&self) -> Result<Vec<StoredCluster>, StateError> {
        self.load_clusters_where(col("active").eq(1))
    }

    fn load_clusters_where(&self, condition: Expr) -> Result<Vec<StoredCluster>, StateError> {
        let mut stmt = self.conn.prepare(
            &Query::select()
                .columns([
                    "cluster_num",
                    "cluster_key",
                    "tier",
                    "media_kind",
                    "signature",
                    "reclaimable_bytes",
                    "savings_band",
                    "sync_revision",
                    "dirty",
                    "active",
                    "crdt_item_id",
                ])
                .from("clusters")
                .and_where(condition)
                .order_by("cluster_num", Order::Asc)
                .to_string(Sqlite),
        )?;
        let mut clusters = Vec::new();
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, i64>(8)? != 0,
                r.get::<_, i64>(9)? != 0,
                r.get::<_, Option<String>>(10)?,
            ))
        })?;
        for row in rows {
            let (
                cluster_num,
                cluster_key,
                tier_s,
                kind_s,
                signature,
                reclaimable_bytes,
                savings_band,
                sync_revision,
                dirty,
                active,
                crdt_item_id,
            ) = row?;
            let tier = SimilarityTier::parse(&tier_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown tier {tier_s}")))?;
            let media_kind = MediaKind::parse(&kind_s)
                .ok_or_else(|| StateError::InvalidData(format!("unknown media_kind {kind_s}")))?;
            clusters.push(StoredCluster {
                cluster_num,
                cluster_key,
                tier,
                media_kind,
                signature,
                reclaimable_bytes: std::cmp::max(reclaimable_bytes, 0) as u64,
                savings_band,
                desired_digest: String::new(),
                sync_revision,
                active,
                dirty,
                crdt_item_id,
                members: Vec::new(),
            });
        }

        let mut m_stmt = self.conn.prepare(
            &Query::select()
                .columns(MEMBER_COLUMNS.into_iter().skip(1))
                .from("cluster_members")
                .and_where(col("cluster_num").eq(param()))
                .order_by("rank", Order::Asc)
                .order_by("file_item_id", Order::Asc)
                .to_string(Sqlite),
        )?;
        for c in &mut clusters {
            let rows = m_stmt.query_map(params![c.cluster_num], |r| {
                Ok(StoredClusterMember {
                    file_item_id: r.get(0)?,
                    rank: r.get(1)?,
                    sort_ordinal: r.get(2)?,
                    clarity_score: r.get(3)?,
                    clarity_grade: r.get(4)?,
                    effective_resolution: r.get(5)?,
                    similarity_bps: r.get(6)?,
                    overlap_ms: r.get(7)?,
                    match_note: r.get(8)?,
                })
            })?;
            for m in rows {
                c.members.push(m?);
            }
            c.desired_digest = compute_stored_cluster_digest(c);
        }

        Ok(clusters)
    }

    /// Record the canonical CRDT `Item` UUID for a cluster immediately after creation/lookup.
    pub fn set_cluster_crdt_item_id(
        &mut self,
        cluster_num: i64,
        crdt_item_id: &str,
    ) -> Result<(), StateError> {
        self.conn.execute(
            &Query::update()
                .table("clusters")
                .value("crdt_item_id", param())
                .and_where(col("cluster_num").eq(param()))
                .to_string(Sqlite),
            params![crdt_item_id, cluster_num],
        )?;
        Ok(())
    }

    /// Mark active clean clusters dirty (`dirty = 1`) and advance `sync_revision`
    /// so Lane 2 restores and reconciles them with fresh reconciliation-scoped
    /// command IDs (e.g. after detecting external CRDT tombstoning or drift).
    pub fn mark_clusters_dirty(&mut self, cluster_nums: &[i64]) -> Result<usize, StateError> {
        if cluster_nums.is_empty() {
            return Ok(0);
        }
        let tx = self.conn.transaction()?;
        let mut updated = 0usize;
        {
            let mut stmt = tx.prepare(
                &Query::update()
                    .table("clusters")
                    .value("dirty", 1)
                    .value("sync_revision", col("sync_revision").add(1))
                    .and_where(col("cluster_num").eq(param()))
                    .and_where(col("active").eq(1))
                    .and_where(col("dirty").eq(0))
                    .to_string(Sqlite),
            )?;
            for &cluster_num in cluster_nums {
                updated += stmt.execute(params![cluster_num])?;
            }
        }
        tx.commit()?;
        Ok(updated)
    }

    /// Reactivate any inactive (`active = 0`) SQLite cluster rows in `media_kinds`
    /// whose persisted `crdt_item_id` is alive again in CRDT (for example, after a
    /// delayed `Undo` restored a previously dissolved CRDT cluster item).
    ///
    /// Runs before `reconcile_clusters_with_ignores` so matching clusters cleanly
    /// reuse their original `cluster_key` / `crdt_item_id` (zero orphaned duplicate
    /// clusters) while stale or ignored restored clusters are re-dissolved by Pass D.
    pub fn reactivate_externally_restored_clusters(
        &mut self,
        media_kinds: &[MediaKind],
        alive_crdt_ids: &HashSet<String>,
    ) -> Result<usize, StateError> {
        if media_kinds.is_empty() || alive_crdt_ids.is_empty() {
            return Ok(0);
        }
        let kind_set: HashSet<&str> = media_kinds.iter().map(|k| k.as_str()).collect();
        let tx = self.conn.transaction()?;
        let mut to_reactivate = Vec::new();
        {
            let mut stmt = tx.prepare(
                &Query::select()
                    .columns(["cluster_num", "media_kind", "crdt_item_id"])
                    .from("clusters")
                    .and_where(col("active").eq(0))
                    .and_where(col("crdt_item_id").is_not_null())
                    .to_string(Sqlite),
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let cluster_num: i64 = row.get(0)?;
                let kind_str: String = row.get(1)?;
                let crdt_id: String = row.get(2)?;
                if kind_set.contains(kind_str.as_str()) && alive_crdt_ids.contains(&crdt_id) {
                    to_reactivate.push(cluster_num);
                }
            }
        }
        let mut updated = 0usize;
        if !to_reactivate.is_empty() {
            let mut upd = tx.prepare(
                &Query::update()
                    .table("clusters")
                    .value("active", 1)
                    .value("dirty", 1)
                    .value("sync_revision", col("sync_revision").add(1))
                    .and_where(col("cluster_num").eq(param()))
                    .and_where(col("active").eq(0))
                    .to_string(Sqlite),
            )?;
            for cluster_num in to_reactivate {
                updated += upd.execute(params![cluster_num])?;
            }
        }
        tx.commit()?;
        Ok(updated)
    }

    /// Mark a cluster cleanly synced with its digest and optional CRDT item ID.
    pub fn mark_cluster_synced(
        &mut self,
        cluster_num: i64,
        crdt_item_id: Option<&str>,
        synced_digest: Option<&str>,
    ) -> Result<(), StateError> {
        self.conn.execute(
            &Query::update()
                .table("clusters")
                .value("dirty", 0)
                .value("crdt_item_id", Func::if_null(param(), col("crdt_item_id")))
                .value("synced_digest", param())
                .and_where(col("cluster_num").eq(param()))
                .to_string(Sqlite),
            params![crdt_item_id, synced_digest, cluster_num],
        )?;
        Ok(())
    }

    /// Return counts `(alive_files, cas_ok, cas_error, active_clusters)` for logging.
    pub fn summary_counts(&self) -> Result<(usize, usize, usize, usize), StateError> {
        let count = |table: &'static str, condition: Expr| {
            self.conn.query_row(
                &Query::select()
                    .expr(Expr::col(Asterisk).count())
                    .from(table)
                    .and_where(condition)
                    .to_string(Sqlite),
                [],
                |r| r.get::<_, usize>(0),
            )
        };
        Ok((
            count("discovered_files", col("alive").eq(1))?,
            count("cas_analysis", col("status").eq("ok"))?,
            count(
                "cas_analysis",
                col("status").is_in(["retryable_error", "permanent_error"]),
            )?,
            count("clusters", col("active").eq(1))?,
        ))
    }

    /// Look up one `cas_analysis` row's status (`"ok"` | `"retryable_error"` | `"permanent_error"`).
    pub fn cas_status(&self, cas_hash: &str) -> Result<Option<String>, StateError> {
        Ok(self.cas_retry_info(cas_hash)?.map(|(status, _, _)| status))
    }

    /// Look up `(status, retry_count, next_retry_at_ms)` for a CAS hash (diagnostics/tests).
    pub fn cas_retry_info(&self, cas_hash: &str) -> Result<Option<(String, i64, i64)>, StateError> {
        Ok(self
            .conn
            .query_row(
                &Query::select()
                    .columns(["status", "retry_count", "next_retry_at_ms"])
                    .from("cas_analysis")
                    .and_where(col("cas_hash").eq(param()))
                    .to_string(Sqlite),
                params![cas_hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?)
    }

    /// Return a map of `cluster_key -> (tier, member_ids)` for assertions and reporting.
    pub fn active_cluster_map(
        &self,
    ) -> Result<BTreeMap<String, (SimilarityTier, Vec<String>)>, StateError> {
        let mut map = BTreeMap::new();
        for c in self.list_active_clusters()? {
            let ids = c.members.into_iter().map(|m| m.file_item_id).collect();
            map.insert(c.cluster_key, (c.tier, ids));
        }
        Ok(map)
    }
}

fn lock_file_path(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

fn compute_analysis_digest(cas_hash: &str, media: &AnalyzedMedia) -> String {
    let mut h = blake3::Hasher::new();
    h.update(cas_hash.as_bytes());
    h.update(&media.analysis_version.to_le_bytes());
    h.update(media.fp_algo.as_bytes());
    h.update(media.fp_digest.as_bytes());
    h.update(media.pdq_hex.as_bytes());
    h.update(media.vpdq_summary_json.as_bytes());
    h.update(&media.clarity_score.to_le_bytes());
    h.update(media.clarity_grade.as_bytes());
    h.update(&media.clarity_flags.to_le_bytes());
    h.update(&media.effective_resolution.to_le_bytes());
    h.update(media.codec.as_bytes());
    h.update(&media.bitrate_bps.to_le_bytes());
    h.update(&media.fps_milli.to_le_bytes());
    h.finalize().to_hex().to_string()
}

fn insert_pair_cache(
    tx: &rusqlite::Transaction<'_>,
    kind: MediaKind,
    entries: &[(String, String)],
) -> Result<(), StateError> {
    if !entries.is_empty() {
        let mut stmt = tx.prepare(
            &insert(
                "pair_cache_cas",
                &["media_kind", "cas_hash", "analysis_digest"],
            )
            .replace()
            .to_string(Sqlite),
        )?;
        for (cas, digest) in entries {
            stmt.execute(params![kind.as_str(), cas, digest])?;
        }
    }
    Ok(())
}

fn insert_pair_matches_in_tx(
    tx: &rusqlite::Transaction<'_>,
    media_kind: MediaKind,
    matches: &[PairMatch],
) -> Result<(), StateError> {
    if matches.is_empty() {
        return Ok(());
    }
    let mut stmt = tx.prepare(
        &insert(
            "pair_matches",
            &[
                "media_kind",
                "cas_a",
                "cas_b",
                "tier",
                "similarity_bps",
                "overlap_ms",
                "match_note",
                "a_is_longer_hub",
                "flipped",
                "mean_hamming_x10",
            ],
        )
        .replace()
        .to_string(Sqlite),
    )?;
    for pm in matches {
        if pm.media_kind != media_kind || pm.id_a == pm.id_b {
            continue;
        }
        let (cas_a, cas_b, a_is_longer_hub) = if pm.id_a < pm.id_b {
            (pm.id_a.as_str(), pm.id_b.as_str(), pm.a_is_longer_hub)
        } else {
            (pm.id_b.as_str(), pm.id_a.as_str(), !pm.a_is_longer_hub)
        };
        stmt.execute(params![
            media_kind.as_str(),
            cas_a,
            cas_b,
            pm.tier.as_str(),
            pm.similarity_bps,
            pm.overlap_ms,
            pm.match_note,
            i64::from(a_is_longer_hub),
            i64::from(pm.flipped),
            i64::from(pm.mean_hamming_x10),
        ])?;
    }
    Ok(())
}

fn compute_cluster_content_digest(cluster_num: i64, comp: &ComputedCluster) -> String {
    let mut h = blake3::Hasher::new();
    h.update(comp.tier.as_str().as_bytes());
    h.update(b"\0");
    h.update(comp.media_kind.as_str().as_bytes());
    h.update(&cluster_num.to_le_bytes());
    h.update(&comp.reclaimable_bytes.to_le_bytes());
    h.update(b"\0");
    h.update(comp.savings_band.as_bytes());
    for m in &comp.members {
        h.update(b"\x1e");
        h.update(m.file_item_id.as_bytes());
        h.update(&m.rank.to_le_bytes());
        h.update(&sort_ordinal(cluster_num, m.rank).to_le_bytes());
        h.update(&m.clarity_score.to_le_bytes());
        h.update(m.clarity_grade.as_bytes());
        h.update(&m.effective_resolution.to_le_bytes());
        h.update(&m.similarity_bps.to_le_bytes());
        if let Some(ov) = m.overlap_ms {
            h.update(&[1]);
            h.update(&ov.to_le_bytes());
        } else {
            h.update(&[0]);
        }
        if let Some(note) = &m.match_note {
            h.update(&[1]);
            h.update(note.as_bytes());
        } else {
            h.update(&[0]);
        }
    }
    h.finalize().to_hex().to_string()
}

fn compute_stored_cluster_digest(cluster: &StoredCluster) -> String {
    compute_raw_cluster_digest(
        cluster.cluster_num,
        cluster.tier,
        cluster.media_kind,
        cluster.reclaimable_bytes,
        &cluster.savings_band,
        &cluster.members,
    )
}

fn compute_raw_cluster_digest(
    cluster_num: i64,
    tier: SimilarityTier,
    media_kind: MediaKind,
    reclaimable_bytes: u64,
    savings_band: &str,
    members: &[StoredClusterMember],
) -> String {
    let mut h = blake3::Hasher::new();
    h.update(tier.as_str().as_bytes());
    h.update(b"\0");
    h.update(media_kind.as_str().as_bytes());
    h.update(&cluster_num.to_le_bytes());
    h.update(&reclaimable_bytes.to_le_bytes());
    h.update(b"\0");
    h.update(savings_band.as_bytes());
    for m in members {
        h.update(b"\x1e");
        h.update(m.file_item_id.as_bytes());
        h.update(&m.rank.to_le_bytes());
        h.update(&m.sort_ordinal.to_le_bytes());
        h.update(&m.clarity_score.to_le_bytes());
        h.update(m.clarity_grade.as_bytes());
        h.update(&m.effective_resolution.to_le_bytes());
        h.update(&m.similarity_bps.to_le_bytes());
        if let Some(ov) = m.overlap_ms {
            h.update(&[1]);
            h.update(&ov.to_le_bytes());
        } else {
            h.update(&[0]);
        }
        if let Some(note) = &m.match_note {
            h.update(&[1]);
            h.update(note.as_bytes());
        } else {
            h.update(&[0]);
        }
    }
    h.finalize().to_hex().to_string()
}
