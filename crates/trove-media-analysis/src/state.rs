//! Isolated SQLite state database (`media_analysis.sqlite`, WAL + EXCLUSIVE lock)
//! tracking discovered files, per-CAS analysis results with retryable backoff,
//! reconciliation revisions, and stable monotonic similarity clusters.

use crate::{
    cluster::{ClusterInputItem, ComputedCluster, compute_cluster_signature},
    contract::{
        ANALYSIS_VERSION, EMPTY_BLAKE3_HASH, MediaKind, SimilarityTier, clarity_grade,
        format_cluster_key, is_empty_media_file, sim_ignore_signature, sort_ordinal,
    },
    extract::{AnalyzedMedia, decode_vpdq_blob},
    index::{IndexedMedia, PairMatch},
};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Maximum transient extraction retries before transitioning to `permanent_error`.
pub const MAX_EXTRACTION_RETRIES: i64 = 5;
const BASE_RETRY_BACKOFF_MS: i64 = 60_000;
const MAX_RETRY_BACKOFF_MS: i64 = 3_600_000;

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
    BASE_RETRY_BACKOFF_MS
        .saturating_mul(1i64 << exp)
        .min(MAX_RETRY_BACKOFF_MS)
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
        conn: Connection,
        lock_file: Option<ExclusiveLockFile>,
    ) -> Result<Self, StateError> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;

        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS discovered_files (
                file_item_id TEXT PRIMARY KEY,
                cas_hash TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                media_kind TEXT NOT NULL,
                title TEXT NOT NULL,
                synced_analysis_version INTEGER NOT NULL DEFAULT 0,
                synced_hash TEXT,
                synced_digest TEXT,
                sync_revision INTEGER NOT NULL DEFAULT 1,
                alive INTEGER NOT NULL DEFAULT 1
            );
            CREATE INDEX IF NOT EXISTS idx_discovered_cas
                ON discovered_files (cas_hash);
            CREATE INDEX IF NOT EXISTS idx_discovered_alive_kind
                ON discovered_files (alive, media_kind);

            CREATE TABLE IF NOT EXISTS cas_analysis (
                cas_hash TEXT PRIMARY KEY,
                analysis_version INTEGER NOT NULL,
                media_kind TEXT NOT NULL,
                status TEXT NOT NULL,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                width INTEGER NOT NULL DEFAULT 0,
                height INTEGER NOT NULL DEFAULT 0,
                eff_height INTEGER NOT NULL DEFAULT 0,
                codec TEXT NOT NULL DEFAULT 'unknown',
                bitrate_bps INTEGER NOT NULL DEFAULT 0,
                fps_milli INTEGER NOT NULL DEFAULT 0,
                clarity_score INTEGER NOT NULL DEFAULT 0,
                clarity_grade TEXT NOT NULL DEFAULT 'D',
                clarity_flags INTEGER NOT NULL DEFAULT 0,
                pdq_hex TEXT NOT NULL DEFAULT '',
                fp_digest TEXT NOT NULL DEFAULT '',
                vpdq_blob BLOB,
                vpdq_summary_json TEXT NOT NULL DEFAULT '{}',
                analysis_digest TEXT NOT NULL DEFAULT '',
                retry_count INTEGER NOT NULL DEFAULT 0,
                next_retry_at_ms INTEGER NOT NULL DEFAULT 0,
                error TEXT
            );

            CREATE TABLE IF NOT EXISTS clusters (
                cluster_num INTEGER PRIMARY KEY AUTOINCREMENT,
                cluster_key TEXT NOT NULL UNIQUE,
                tier TEXT NOT NULL,
                media_kind TEXT NOT NULL,
                signature TEXT NOT NULL,
                reclaimable_bytes INTEGER NOT NULL DEFAULT 0,
                savings_band TEXT NOT NULL DEFAULT '05-under-50MB',
                dirty INTEGER NOT NULL DEFAULT 1,
                synced_digest TEXT,
                dirty_digest TEXT,
                sync_revision INTEGER NOT NULL DEFAULT 1,
                active INTEGER NOT NULL DEFAULT 1,
                crdt_item_id TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_clusters_dirty
                ON clusters (dirty);
            CREATE INDEX IF NOT EXISTS idx_clusters_active
                ON clusters (active, tier, media_kind);

            CREATE TABLE IF NOT EXISTS cluster_members (
                cluster_num INTEGER NOT NULL,
                file_item_id TEXT NOT NULL,
                rank INTEGER NOT NULL,
                sort_ordinal INTEGER NOT NULL,
                clarity_score INTEGER NOT NULL,
                clarity_grade TEXT NOT NULL,
                eff_res INTEGER NOT NULL,
                similarity_bps INTEGER NOT NULL,
                overlap_ms INTEGER,
                match_note TEXT,
                PRIMARY KEY (cluster_num, file_item_id),
                FOREIGN KEY (cluster_num) REFERENCES clusters(cluster_num) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS idx_cluster_members_ordinal
                ON cluster_members (sort_ordinal);

            CREATE TABLE IF NOT EXISTS pair_matches (
                media_kind TEXT NOT NULL,
                cas_a TEXT NOT NULL,
                cas_b TEXT NOT NULL,
                tier TEXT NOT NULL,
                similarity_bps INTEGER NOT NULL,
                overlap_ms INTEGER,
                match_note TEXT,
                a_is_longer_hub INTEGER NOT NULL,
                flipped INTEGER NOT NULL,
                mean_hamming_x10 INTEGER NOT NULL,
                PRIMARY KEY (media_kind, cas_a, cas_b)
            );
            CREATE INDEX IF NOT EXISTS idx_pair_matches_cas_a
                ON pair_matches (media_kind, cas_a);
            CREATE INDEX IF NOT EXISTS idx_pair_matches_cas_b
                ON pair_matches (media_kind, cas_b);

            CREATE TABLE IF NOT EXISTS pair_cache_cas (
                media_kind TEXT NOT NULL,
                cas_hash TEXT NOT NULL,
                analysis_digest TEXT NOT NULL,
                PRIMARY KEY (media_kind, cas_hash)
            );
            "#,
        )?;

        // Additive migration for pre-v3 `media_analysis.sqlite` databases.
        let mut cluster_cols = HashSet::new();
        {
            let mut stmt = conn.prepare("PRAGMA table_info(clusters)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for col in rows {
                cluster_cols.insert(col?);
            }
        }
        if !cluster_cols.contains("reclaimable_bytes") {
            conn.execute(
                "ALTER TABLE clusters ADD COLUMN reclaimable_bytes INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !cluster_cols.contains("savings_band") {
            conn.execute(
                "ALTER TABLE clusters ADD COLUMN savings_band TEXT NOT NULL DEFAULT '05-under-50MB'",
                [],
            )?;
        }

        Ok(Self {
            conn,
            _lock_file: lock_file,
        })
    }

    /// Return whether any cluster rows have ever been recorded in this state DB.
    pub fn has_any_clusters(&self) -> Result<bool, StateError> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM clusters", [], |r| r.get(0))?;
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
        let mut max_num = 0i64;

        for h in hydrated {
            max_num = max_num.max(h.cluster_num);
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
            let changed = tx.execute(
                r#"
                INSERT OR IGNORE INTO clusters (
                    cluster_num, cluster_key, tier, media_kind, signature,
                    reclaimable_bytes, savings_band,
                    dirty, synced_digest, dirty_digest, sync_revision, active, crdt_item_id
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8, ?8, 1, 1, ?9)
                "#,
                params![
                    h.cluster_num,
                    h.cluster_key,
                    h.tier.as_str(),
                    h.media_kind.as_str(),
                    signature,
                    h.reclaimable_bytes.min(i64::MAX as u64) as i64,
                    h.savings_band,
                    digest,
                    h.crdt_item_id,
                ],
            )?;
            if changed > 0 {
                inserted += 1;
                let mut ins = tx.prepare(
                    r#"
                    INSERT OR REPLACE INTO cluster_members (
                        cluster_num, file_item_id, rank, sort_ordinal,
                        clarity_score, clarity_grade, eff_res,
                        similarity_bps, overlap_ms, match_note
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                    "#,
                )?;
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

        if max_num > 0 {
            let existing_seq: Option<i64> = tx
                .query_row(
                    "SELECT seq FROM sqlite_sequence WHERE name = 'clusters'",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            match existing_seq {
                Some(seq) if seq < max_num => {
                    tx.execute(
                        "UPDATE sqlite_sequence SET seq = ?1 WHERE name = 'clusters'",
                        params![max_num],
                    )?;
                }
                None => {
                    tx.execute(
                        "INSERT INTO sqlite_sequence (name, seq) VALUES ('clusters', ?1)",
                        params![max_num],
                    )?;
                }
                _ => {}
            }
        }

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
        let tx = self.conn.transaction()?;
        for &kind in scanned_kinds {
            tx.execute(
                "UPDATE discovered_files SET alive = 0 WHERE media_kind = ?1",
                params![kind.as_str()],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, '1')",
                params![format!("discovered_kind:{}", kind.as_str())],
            )?;
        }

        let mut stmt = tx.prepare(
            r#"
            INSERT INTO discovered_files (
                file_item_id, cas_hash, file_size, media_kind, title,
                synced_analysis_version, synced_hash, sync_revision, alive
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, CASE WHEN ?6 > 0 THEN ?2 ELSE NULL END, 1, 1)
            ON CONFLICT(file_item_id) DO UPDATE SET
                cas_hash = excluded.cas_hash,
                file_size = excluded.file_size,
                media_kind = excluded.media_kind,
                title = excluded.title,
                synced_analysis_version = CASE
                    WHEN discovered_files.cas_hash = excluded.cas_hash
                        THEN MAX(discovered_files.synced_analysis_version, excluded.synced_analysis_version)
                    ELSE excluded.synced_analysis_version
                END,
                synced_hash = CASE
                    WHEN discovered_files.cas_hash = excluded.cas_hash
                        AND MAX(discovered_files.synced_analysis_version, excluded.synced_analysis_version) > 0
                        THEN excluded.cas_hash
                    WHEN excluded.synced_analysis_version > 0 THEN excluded.cas_hash
                    ELSE NULL
                END,
                synced_digest = CASE
                    WHEN discovered_files.cas_hash = excluded.cas_hash THEN discovered_files.synced_digest
                    ELSE NULL
                END,
                sync_revision = CASE
                    WHEN discovered_files.cas_hash = excluded.cas_hash THEN discovered_files.sync_revision
                    ELSE discovered_files.sync_revision + 1
                END,
                alive = 1
            "#,
        )?;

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
            ])?;
            upserted += 1;
        }
        drop(stmt);
        tx.commit()?;
        Ok(upserted)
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
        let sql = match media_kind {
            Some(_) => {
                r#"
                SELECT d.cas_hash, d.media_kind
                FROM discovered_files d
                LEFT JOIN cas_analysis a ON a.cas_hash = d.cas_hash
                WHERE d.alive = 1
                  AND d.file_size > 0
                  AND LOWER(d.cas_hash) != ?1
                  AND d.media_kind = ?2
                  AND (
                      a.cas_hash IS NULL
                      OR a.analysis_version < ?3
                      OR (a.status = 'retryable_error' AND a.next_retry_at_ms <= ?4)
                  )
                GROUP BY d.cas_hash, d.media_kind
                ORDER BY
                  CASE WHEN MIN(d.file_size) <= 209715200 THEN 0 ELSE 1 END ASC,
                  LOWER(TRIM(MIN(d.title))) ASC,
                  MIN(d.file_size) ASC,
                  d.cas_hash ASC
                "#
            }
            None => {
                r#"
                SELECT d.cas_hash, d.media_kind
                FROM discovered_files d
                LEFT JOIN cas_analysis a ON a.cas_hash = d.cas_hash
                WHERE d.alive = 1
                  AND d.file_size > 0
                  AND LOWER(d.cas_hash) != ?1
                  AND (
                      a.cas_hash IS NULL
                      OR a.analysis_version < ?2
                      OR (a.status = 'retryable_error' AND a.next_retry_at_ms <= ?3)
                  )
                GROUP BY d.cas_hash, d.media_kind
                ORDER BY
                  CASE WHEN MIN(d.file_size) <= 209715200 THEN 0 ELSE 1 END ASC,
                  LOWER(TRIM(MIN(d.title))) ASC,
                  MIN(d.file_size) ASC,
                  d.cas_hash ASC
                "#
            }
        };
        let mut stmt = self.conn.prepare(sql)?;
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(String, String)> {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        };
        let rows = match media_kind {
            Some(kind) => stmt.query_map(
                params![EMPTY_BLAKE3_HASH, kind.as_str(), ANALYSIS_VERSION, now_ms],
                map_row,
            )?,
            None => stmt.query_map(
                params![EMPTY_BLAKE3_HASH, ANALYSIS_VERSION, now_ms],
                map_row,
            )?,
        };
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
                "SELECT analysis_digest FROM cas_analysis WHERE cas_hash = ?1 AND status = 'ok'",
                params![cas_hash],
                |r| r.get(0),
            )
            .optional()?;

        tx.execute(
            r#"
            INSERT INTO cas_analysis (
                cas_hash, analysis_version, media_kind, status,
                duration_ms, width, height, eff_height, codec,
                bitrate_bps, fps_milli, clarity_score, clarity_grade,
                clarity_flags, pdq_hex, fp_digest, vpdq_blob, vpdq_summary_json,
                analysis_digest, retry_count, next_retry_at_ms, error
            ) VALUES (?1, ?2, ?3, 'ok', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, 0, 0, NULL)
            ON CONFLICT(cas_hash) DO UPDATE SET
                analysis_version = excluded.analysis_version,
                media_kind = excluded.media_kind,
                status = 'ok',
                duration_ms = excluded.duration_ms,
                width = excluded.width,
                height = excluded.height,
                eff_height = excluded.eff_height,
                codec = excluded.codec,
                bitrate_bps = excluded.bitrate_bps,
                fps_milli = excluded.fps_milli,
                clarity_score = excluded.clarity_score,
                clarity_grade = excluded.clarity_grade,
                clarity_flags = excluded.clarity_flags,
                pdq_hex = excluded.pdq_hex,
                fp_digest = excluded.fp_digest,
                vpdq_blob = excluded.vpdq_blob,
                vpdq_summary_json = excluded.vpdq_summary_json,
                analysis_digest = excluded.analysis_digest,
                retry_count = 0,
                next_retry_at_ms = 0,
                error = NULL
            "#,
            params![
                cas_hash,
                media.analysis_version,
                media.media_kind.as_str(),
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
                r#"
                UPDATE discovered_files
                SET sync_revision = sync_revision + 1
                WHERE cas_hash = ?1
                  AND (synced_digest IS NULL OR synced_digest != ?2)
                "#,
                params![cas_hash, digest],
            )?;
            // Invalidate any cached MIH pair matches involving a newly analyzed or changed CAS.
            tx.execute(
                "DELETE FROM pair_matches WHERE cas_a = ?1 OR cas_b = ?1",
                params![cas_hash],
            )?;
            tx.execute(
                "DELETE FROM pair_cache_cas WHERE cas_hash = ?1",
                params![cas_hash],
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
                "SELECT retry_count FROM cas_analysis WHERE cas_hash = ?1",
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

        self.conn.execute(
            r#"
            INSERT INTO cas_analysis (
                cas_hash, analysis_version, media_kind, status,
                retry_count, next_retry_at_ms, error
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(cas_hash) DO UPDATE SET
                analysis_version = excluded.analysis_version,
                media_kind = excluded.media_kind,
                status = excluded.status,
                retry_count = excluded.retry_count,
                next_retry_at_ms = excluded.next_retry_at_ms,
                error = excluded.error
            "#,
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
        let sql = match media_kind {
            Some(_) => {
                r#"
                SELECT
                    d.file_item_id, d.cas_hash, d.media_kind, d.file_size,
                    COALESCE(a.duration_ms, 0),
                    COALESCE(a.clarity_score, 0),
                    COALESCE(a.clarity_grade, 'D'),
                    COALESCE(a.clarity_flags, 0),
                    COALESCE(a.eff_height, 0),
                    COALESCE(a.bitrate_bps, 0)
                FROM discovered_files d
                LEFT JOIN cas_analysis a
                    ON a.cas_hash = d.cas_hash AND a.status = 'ok'
                WHERE d.alive = 1
                  AND d.file_size > 0
                  AND LOWER(d.cas_hash) != ?1
                  AND d.media_kind = ?2
                ORDER BY d.file_item_id ASC
                "#
            }
            None => {
                r#"
                SELECT
                    d.file_item_id, d.cas_hash, d.media_kind, d.file_size,
                    COALESCE(a.duration_ms, 0),
                    COALESCE(a.clarity_score, 0),
                    COALESCE(a.clarity_grade, 'D'),
                    COALESCE(a.clarity_flags, 0),
                    COALESCE(a.eff_height, 0),
                    COALESCE(a.bitrate_bps, 0)
                FROM discovered_files d
                LEFT JOIN cas_analysis a
                    ON a.cas_hash = d.cas_hash AND a.status = 'ok'
                WHERE d.alive = 1
                  AND d.file_size > 0
                  AND LOWER(d.cas_hash) != ?1
                ORDER BY d.file_item_id ASC
                "#
            }
        };
        let mut stmt = self.conn.prepare(sql)?;
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(ClusterInputItem, String)> {
            let clarity_score: i64 = r.get(5)?;
            let grade: String = r.get(6)?;
            let kind_s: String = r.get(2)?;
            Ok((
                ClusterInputItem {
                    file_item_id: r.get(0)?,
                    cas_hash: r.get(1)?,
                    media_kind: MediaKind::Video,
                    file_size: r.get::<_, i64>(3)?.max(0) as u64,
                    duration_ms: r.get::<_, i64>(4)?.max(0) as u64,
                    clarity_score,
                    clarity_grade: if grade.is_empty() {
                        clarity_grade(clarity_score).to_owned()
                    } else {
                        grade
                    },
                    clarity_flags: r.get(7)?,
                    effective_resolution: r.get(8)?,
                    bitrate_bps: r.get::<_, i64>(9)?.max(0) as u64,
                },
                kind_s,
            ))
        };

        let mut out = Vec::new();
        let rows = match media_kind {
            Some(k) => stmt.query_map(params![EMPTY_BLAKE3_HASH, k.as_str()], map_row)?,
            None => stmt.query_map(params![EMPTY_BLAKE3_HASH], map_row)?,
        };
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
        let sql = match media_kind {
            Some(_) => {
                r#"
                SELECT DISTINCT a.cas_hash, a.vpdq_blob
                FROM cas_analysis a
                INNER JOIN discovered_files d
                    ON d.cas_hash = a.cas_hash
                   AND d.alive = 1
                   AND d.file_size > 0
                   AND LOWER(d.cas_hash) != ?1
                WHERE a.status = 'ok' AND a.vpdq_blob IS NOT NULL AND a.media_kind = ?2
                ORDER BY a.cas_hash ASC
                "#
            }
            None => {
                r#"
                SELECT DISTINCT a.cas_hash, a.vpdq_blob
                FROM cas_analysis a
                INNER JOIN discovered_files d
                    ON d.cas_hash = a.cas_hash
                   AND d.alive = 1
                   AND d.file_size > 0
                   AND LOWER(d.cas_hash) != ?1
                WHERE a.status = 'ok' AND a.vpdq_blob IS NOT NULL
                ORDER BY a.cas_hash ASC
                "#
            }
        };
        let mut stmt = self.conn.prepare(sql)?;
        let mut out = Vec::new();
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(String, Vec<u8>)> {
            Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
        };
        let rows = match media_kind {
            Some(k) => stmt.query_map(params![EMPTY_BLAKE3_HASH, k.as_str()], map_row)?,
            None => stmt.query_map(params![EMPTY_BLAKE3_HASH], map_row)?,
        };
        for row in rows {
            let (cas_hash, blob) = row?;
            if let Ok(track) = decode_vpdq_blob(&blob) {
                out.push(IndexedMedia {
                    id: cas_hash,
                    media_kind: track.media_kind,
                    duration_ms: track.duration_ms,
                    crop: track.crop,
                    frames: track.frames,
                });
            }
        }
        Ok(out)
    }

    /// Load all analyzed `vpdq_blob` tracks along with their `analysis_digest` for a single
    /// `MediaKind`, ordered deterministically by `cas_hash ASC`.
    pub fn load_indexed_media_with_digests(
        &self,
        media_kind: MediaKind,
    ) -> Result<Vec<(IndexedMedia, String)>, StateError> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT DISTINCT a.cas_hash, a.vpdq_blob, a.analysis_digest
            FROM cas_analysis a
            INNER JOIN discovered_files d
                ON d.cas_hash = a.cas_hash
               AND d.alive = 1
               AND d.file_size > 0
               AND LOWER(d.cas_hash) != ?1
            WHERE a.status = 'ok' AND a.vpdq_blob IS NOT NULL AND a.media_kind = ?2
            ORDER BY a.cas_hash ASC
            "#,
        )?;
        let rows = stmt.query_map(params![EMPTY_BLAKE3_HASH, media_kind.as_str()], |r| {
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
                "SELECT value FROM meta WHERE key = ?1",
                params![stop_key],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .and_then(|s| s.parse::<usize>().ok());

        let mut cached = HashMap::new();
        let mut stmt = self.conn.prepare(
            "SELECT cas_hash, analysis_digest FROM pair_cache_cas WHERE media_kind = ?1",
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
        let tx = self.conn.transaction()?;
        tx.execute(
            "DELETE FROM pair_matches WHERE media_kind = ?1",
            params![media_kind.as_str()],
        )?;
        tx.execute(
            "DELETE FROM pair_cache_cas WHERE media_kind = ?1",
            params![media_kind.as_str()],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
            params![
                format!("pair_cache_stop_limit:{}", media_kind.as_str()),
                stop_video_limit.to_string(),
            ],
        )?;
        tx.commit()?;
        Ok(())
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
        tx.execute(
            "DELETE FROM pair_matches WHERE media_kind = ?1",
            params![media_kind.as_str()],
        )?;
        tx.execute(
            "DELETE FROM pair_cache_cas WHERE media_kind = ?1",
            params![media_kind.as_str()],
        )?;
        {
            let mut cas_stmt = tx.prepare(
                "INSERT INTO pair_cache_cas (media_kind, cas_hash, analysis_digest) VALUES (?1, ?2, ?3)",
            )?;
            for (cas, digest) in indexed_cas {
                cas_stmt.execute(params![media_kind.as_str(), cas, digest])?;
            }
        }
        insert_pair_matches_in_tx(&tx, media_kind, matches)?;
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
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
                "DELETE FROM pair_matches WHERE media_kind = ?1 AND (cas_a = ?2 OR cas_b = ?2)",
            )?;
            let mut del_cas = tx.prepare(
                "DELETE FROM pair_cache_cas WHERE media_kind = ?1 AND cas_hash = ?2",
            )?;
            for cas in removed_or_changed_cas {
                del_pair.execute(params![media_kind.as_str(), cas])?;
                del_cas.execute(params![media_kind.as_str(), cas])?;
            }
        }
        if !updated_cas.is_empty() {
            let mut ins_cas = tx.prepare(
                "INSERT OR REPLACE INTO pair_cache_cas (media_kind, cas_hash, analysis_digest) VALUES (?1, ?2, ?3)",
            )?;
            for (cas, digest) in updated_cas {
                ins_cas.execute(params![media_kind.as_str(), cas, digest])?;
            }
        }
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
            r#"
            SELECT cas_a, cas_b, tier, similarity_bps, overlap_ms, match_note,
                   a_is_longer_hub, flipped, mean_hamming_x10
            FROM pair_matches
            WHERE media_kind = ?1
            ORDER BY cas_a ASC, cas_b ASC
            "#,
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
                mean_hamming_x10: mean_hamming_x10.max(0) as u32,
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
                r#"
                SELECT cluster_num, tier, media_kind, signature, synced_digest, dirty_digest
                FROM clusters
                WHERE active = 1
                ORDER BY cluster_num ASC
                "#,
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
            let mut m_stmt =
                tx.prepare("SELECT file_item_id FROM cluster_members WHERE cluster_num = ?1")?;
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
                let jaccard_bp = (overlap * 10_000) / union_len.max(1);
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

        // Persist updated & newly created clusters.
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
                    tx.execute(
                        r#"
                        INSERT INTO clusters (
                            cluster_key, tier, media_kind, signature,
                            reclaimable_bytes, savings_band,
                            dirty, sync_revision, active
                        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, 1, 1)
                        "#,
                        params![
                            placeholder,
                            comp.tier.as_str(),
                            comp.media_kind.as_str(),
                            comp.signature,
                            comp.reclaimable_bytes.min(i64::MAX as u64) as i64,
                            comp.savings_band,
                        ],
                    )?;
                    let num = tx.last_insert_rowid();
                    let key = format_cluster_key(num);
                    tx.execute(
                        "UPDATE clusters SET cluster_key = ?1 WHERE cluster_num = ?2",
                        params![key, num],
                    )?;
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

            tx.execute(
                r#"
                UPDATE clusters
                SET tier = ?1,
                    media_kind = ?2,
                    signature = ?3,
                    reclaimable_bytes = ?4,
                    savings_band = ?5,
                    active = 1,
                    dirty = CASE WHEN ?6 THEN 1 ELSE dirty END,
                    dirty_digest = CASE WHEN ?6 THEN ?7 ELSE dirty_digest END,
                    sync_revision = CASE WHEN ?8 THEN sync_revision + 1 ELSE sync_revision END
                WHERE cluster_num = ?9
                "#,
                params![
                    comp.tier.as_str(),
                    comp.media_kind.as_str(),
                    comp.signature,
                    comp.reclaimable_bytes.min(i64::MAX as u64) as i64,
                    comp.savings_band,
                    is_dirty,
                    desired_digest,
                    content_transitioned,
                    cluster_num,
                ],
            )?;

            tx.execute(
                "DELETE FROM cluster_members WHERE cluster_num = ?1",
                params![cluster_num],
            )?;
            let mut ins = tx.prepare(
                r#"
                INSERT INTO cluster_members (
                    cluster_num, file_item_id, rank, sort_ordinal,
                    clarity_score, clarity_grade, eff_res,
                    similarity_bps, overlap_ms, match_note
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                "#,
            )?;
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
                    "SELECT key FROM meta WHERE key LIKE 'discovered_kind:%' AND value = '1'",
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
                let mut k_stmt = tx.prepare("SELECT DISTINCT media_kind FROM discovered_files")?;
                let rows = k_stmt.query_map([], |r| r.get::<_, String>(0))?;
                for row in rows {
                    if let Some(kind) = MediaKind::parse(&row?) {
                        discovered_kinds.insert(kind);
                    }
                }
            }
            if !discovered_kinds.is_empty() {
                let mut v_stmt = tx.prepare(
                    r#"
                    SELECT file_item_id, cas_hash
                    FROM discovered_files
                    WHERE alive = 1
                      AND file_size > 0
                      AND LOWER(cas_hash) != ?1
                    "#,
                )?;
                let rows = v_stmt.query_map(params![EMPTY_BLAKE3_HASH], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (file_id, cas_hash) = row?;
                    valid_alive_cas_by_file.insert(file_id, cas_hash);
                }
            }
        }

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
            tx.execute(
                r#"
                UPDATE clusters
                SET active = 0,
                    dirty = 1,
                    dirty_digest = '__dissolved__',
                    sync_revision = sync_revision + 1
                WHERE cluster_num = ?1
                "#,
                params![ex.cluster_num],
            )?;
            tx.execute(
                "DELETE FROM cluster_members WHERE cluster_num = ?1",
                params![ex.cluster_num],
            )?;
            stats.dissolved += 1;
            stats.marked_dirty += 1;
        }

        tx.commit()?;
        Ok(stats)
    }

    /// List live non-empty files with completed `cas_analysis` that have not yet been synced to CRDT (Lane 1).
    pub fn list_pending_lane1_files(
        &self,
        media_kind: Option<MediaKind>,
    ) -> Result<Vec<PendingLane1File>, StateError> {
        let sql = match media_kind {
            Some(_) => {
                r#"
                SELECT
                    d.file_item_id, d.cas_hash, a.analysis_version, a.media_kind,
                    d.sync_revision, a.analysis_digest,
                    a.fp_digest, a.pdq_hex, a.vpdq_summary_json,
                    a.clarity_score, a.clarity_grade, a.clarity_flags,
                    a.eff_height, a.codec, a.bitrate_bps, a.fps_milli
                FROM discovered_files d
                INNER JOIN cas_analysis a ON a.cas_hash = d.cas_hash AND a.status = 'ok'
                WHERE d.alive = 1
                  AND d.file_size > 0
                  AND LOWER(d.cas_hash) != ?1
                  AND d.media_kind = ?2
                  AND (
                      d.synced_analysis_version < a.analysis_version
                      OR d.synced_hash IS NULL
                      OR d.synced_hash != d.cas_hash
                      OR (d.synced_digest IS NOT NULL AND d.synced_digest != a.analysis_digest)
                  )
                ORDER BY d.file_item_id ASC
                "#
            }
            None => {
                r#"
                SELECT
                    d.file_item_id, d.cas_hash, a.analysis_version, a.media_kind,
                    d.sync_revision, a.analysis_digest,
                    a.fp_digest, a.pdq_hex, a.vpdq_summary_json,
                    a.clarity_score, a.clarity_grade, a.clarity_flags,
                    a.eff_height, a.codec, a.bitrate_bps, a.fps_milli
                FROM discovered_files d
                INNER JOIN cas_analysis a ON a.cas_hash = d.cas_hash AND a.status = 'ok'
                WHERE d.alive = 1
                  AND d.file_size > 0
                  AND LOWER(d.cas_hash) != ?1
                  AND (
                      d.synced_analysis_version < a.analysis_version
                      OR d.synced_hash IS NULL
                      OR d.synced_hash != d.cas_hash
                      OR (d.synced_digest IS NOT NULL AND d.synced_digest != a.analysis_digest)
                  )
                ORDER BY d.file_item_id ASC
                "#
            }
        };
        let mut stmt = self.conn.prepare(sql)?;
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
        let rows = match media_kind {
            Some(k) => stmt.query_map(params![EMPTY_BLAKE3_HASH, k.as_str()], map_row)?,
            None => stmt.query_map(params![EMPTY_BLAKE3_HASH], map_row)?,
        };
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
            r#"
            UPDATE discovered_files
            SET synced_analysis_version = ?1,
                synced_hash = ?2,
                synced_digest = ?3
            WHERE file_item_id = ?4 AND cas_hash = ?2
            "#,
        )?;
        for (file_id, cas_hash, version, digest) in synced {
            stmt.execute(params![version, cas_hash, digest, file_id])?;
        }
        drop(stmt);
        tx.commit()?;
        Ok(())
    }

    /// Load all dirty clusters (`dirty = 1`) along with their ranked members.
    pub fn list_dirty_clusters(&self) -> Result<Vec<StoredCluster>, StateError> {
        self.load_clusters_where("WHERE dirty = 1")
    }

    /// Load all currently active clusters (`active = 1`) along with their ranked members.
    pub fn list_active_clusters(&self) -> Result<Vec<StoredCluster>, StateError> {
        self.load_clusters_where("WHERE active = 1")
    }

    fn load_clusters_where(&self, where_clause: &str) -> Result<Vec<StoredCluster>, StateError> {
        let query = format!(
            r#"
            SELECT cluster_num, cluster_key, tier, media_kind, signature,
                   reclaimable_bytes, savings_band,
                   sync_revision, dirty, active, crdt_item_id
            FROM clusters
            {where_clause}
            ORDER BY cluster_num ASC
            "#
        );
        let mut stmt = self.conn.prepare(&query)?;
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
                reclaimable_bytes: reclaimable_bytes.max(0) as u64,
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
            r#"
            SELECT file_item_id, rank, sort_ordinal, clarity_score, clarity_grade,
                   eff_res, similarity_bps, overlap_ms, match_note
            FROM cluster_members
            WHERE cluster_num = ?1
            ORDER BY rank ASC, file_item_id ASC
            "#,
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
            "UPDATE clusters SET crdt_item_id = ?1 WHERE cluster_num = ?2",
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
                r#"
                UPDATE clusters
                SET dirty = 1,
                    sync_revision = sync_revision + 1
                WHERE cluster_num = ?1 AND active = 1 AND dirty = 0
                "#,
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
                r#"
                SELECT cluster_num, media_kind, crdt_item_id
                FROM clusters
                WHERE active = 0 AND crdt_item_id IS NOT NULL
                "#,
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
                r#"
                UPDATE clusters
                SET active = 1,
                    dirty = 1,
                    sync_revision = sync_revision + 1
                WHERE cluster_num = ?1 AND active = 0
                "#,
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
            r#"
            UPDATE clusters
            SET dirty = 0,
                crdt_item_id = COALESCE(?1, crdt_item_id),
                synced_digest = ?2
            WHERE cluster_num = ?3
            "#,
            params![crdt_item_id, synced_digest, cluster_num],
        )?;
        Ok(())
    }

    /// Return counts `(alive_files, cas_ok, cas_error, active_clusters)` for logging.
    pub fn summary_counts(&self) -> Result<(usize, usize, usize, usize), StateError> {
        let alive: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM discovered_files WHERE alive = 1",
            [],
            |r| r.get(0),
        )?;
        let ok: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM cas_analysis WHERE status = 'ok'",
            [],
            |r| r.get(0),
        )?;
        let err: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM cas_analysis WHERE status IN ('retryable_error', 'permanent_error')",
            [],
            |r| r.get(0),
        )?;
        let clusters: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM clusters WHERE active = 1", [], |r| {
                    r.get(0)
                })?;
        Ok((alive as usize, ok as usize, err as usize, clusters as usize))
    }

    /// Look up one `cas_analysis` row's status (`"ok"` | `"retryable_error"` | `"permanent_error"`).
    pub fn cas_status(&self, cas_hash: &str) -> Result<Option<String>, StateError> {
        Ok(self
            .conn
            .query_row(
                "SELECT status FROM cas_analysis WHERE cas_hash = ?1",
                params![cas_hash],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Look up `(status, retry_count, next_retry_at_ms)` for a CAS hash (diagnostics/tests).
    pub fn cas_retry_info(&self, cas_hash: &str) -> Result<Option<(String, i64, i64)>, StateError> {
        Ok(self
            .conn
            .query_row(
                "SELECT status, retry_count, next_retry_at_ms FROM cas_analysis WHERE cas_hash = ?1",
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

fn insert_pair_matches_in_tx(
    tx: &rusqlite::Transaction<'_>,
    media_kind: MediaKind,
    matches: &[PairMatch],
) -> Result<(), StateError> {
    if matches.is_empty() {
        return Ok(());
    }
    let mut stmt = tx.prepare(
        r#"
        INSERT OR REPLACE INTO pair_matches (
            media_kind, cas_a, cas_b, tier, similarity_bps, overlap_ms,
            match_note, a_is_longer_hub, flipped, mean_hamming_x10
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
        "#,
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
