//! Independent local SQLite store (`<data_root>/enrichment.sqlite`) for the
//! 4-stage metadata enrichment pipeline.
//!
//! Strictly isolated from `ManagementStore` (schema v19) and `library.sqlite`:
//! never touches CRDT state, never competes for `library.sqlite` write locks,
//! and can be deleted or rebuilt independently at any time.

use super::{
    entities::{
        apply_intent, candidate, decision, fetch_cache, field_owner, rejected_digest, run, target,
    },
    schema::{self, ENRICHMENT_DB_FILENAME},
};
use crate::{Error, Result};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectOptions, Database, DatabaseConnection, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::OnConflict,
    sqlx::sqlite::{SqliteJournalMode, SqliteSynchronous},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::Duration,
};
use trove_integration_protocol::{MetadataCandidate, MetadataLookupStatus, MetadataSourceTier};

/// Wildcard sentinel stored in `covered_fields_json` when a fetch requested all fields.
pub const COVERED_FIELDS_ALL: &str = "*";

/// Account-isolation boundary for `trove_enrich_fetch_cache` (Codex P1-2).
///
/// Anonymous queries always use `"anon"`. Authenticated queries strictly bind
/// `"acct:<library_id>:<account_id>:<credential_revision>"` so private/paid
/// lookup responses can NEVER leak across libraries, accounts, or credential rotations.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthScopeKey {
    Anonymous,
    Account {
        library_id: String,
        account_id: String,
        credential_revision: u64,
    },
}

impl AuthScopeKey {
    pub fn canonical_string(&self) -> Result<String> {
        match self {
            Self::Anonymous => Ok("anon".to_owned()),
            Self::Account {
                library_id,
                account_id,
                credential_revision,
            } => {
                for seg in [library_id.as_str(), account_id.as_str()] {
                    if seg.is_empty()
                        || seg.len() > 256
                        || seg.contains([':', '\0', '|'])
                        || seg.chars().any(char::is_control)
                    {
                        return Err(Error::Invalid("invalid enrichment auth_scope segment"));
                    }
                }
                Ok(format!(
                    "acct:{library_id}:{account_id}:{credential_revision}"
                ))
            }
        }
    }
}

/// Deterministic SHA-256 fetch cache key over
/// `(provider_id, capability_version, rule_version, auth_scope, canonical_key)`.
pub fn compute_fetch_cache_key(
    provider_id: &str,
    capability_version: u32,
    rule_version: &str,
    auth_scope: &str,
    canonical_key: &str,
) -> Result<String> {
    let tuple = serde_json::to_vec(&(
        "trove:enrich:fetch-cache:v1",
        provider_id,
        capability_version,
        rule_version,
        auth_scope,
        canonical_key,
    ))
    .map_err(|_| Error::Schema)?;
    let digest = Sha256::digest(&tuple);
    Ok(format!("{digest:x}"))
}

/// Returns `true` ONLY when `covered_fields` is a strict superset of `requested_fields`.
///
/// - An empty `requested_fields` slice means "all fields" and is ONLY satisfied by `["*"]`.
/// - A non-empty `requested_fields` slice is satisfied by `["*"]` or when every requested
///   field is present in `covered_fields`.
pub fn covered_fields_satisfies(covered_fields: &[String], requested_fields: &[String]) -> bool {
    if covered_fields.iter().any(|f| f == COVERED_FIELDS_ALL) {
        return true;
    }
    if requested_fields.is_empty() {
        return false;
    }
    let covered: BTreeSet<&str> = covered_fields.iter().map(String::as_str).collect();
    requested_fields
        .iter()
        .all(|field| covered.contains(field.as_str()))
}

/// Normalize requested fields into the canonical `covered_fields` list stored on cache write.
pub fn normalize_covered_fields(requested_fields: &[String]) -> Vec<String> {
    if requested_fields.is_empty() {
        return vec![COVERED_FIELDS_ALL.to_owned()];
    }
    let mut set = BTreeSet::new();
    for field in requested_fields {
        let trimmed = field.trim();
        if !trimmed.is_empty() {
            set.insert(trimmed.to_owned());
        }
    }
    if set.is_empty() {
        vec![COVERED_FIELDS_ALL.to_owned()]
    } else {
        set.into_iter().collect()
    }
}

/// Decoded cache hit from `trove_enrich_fetch_cache`.
#[derive(Clone, Debug)]
pub struct FetchCacheHit {
    pub cache_key: String,
    pub status: MetadataLookupStatus,
    pub candidates: Vec<MetadataCandidate>,
    pub covered_fields: Vec<String>,
    pub lossy: bool,
    pub fetched_at_ms: i64,
    pub expires_at_ms: i64,
    pub retry_after_ms: Option<i64>,
    pub diagnostic: Option<String>,
}

/// Record inserted/upserted into `trove_enrich_fetch_cache`.
#[derive(Clone, Debug)]
pub struct FetchCacheWrite {
    pub provider_id: String,
    pub capability_version: u32,
    pub rule_version: String,
    pub auth_scope: String,
    pub canonical_key: String,
    pub covered_fields: Vec<String>,
    pub lossy: bool,
    pub status: MetadataLookupStatus,
    pub candidates: Vec<MetadataCandidate>,
    pub fetched_at_ms: i64,
    pub expires_at_ms: i64,
    pub retry_after_ms: Option<i64>,
    pub diagnostic: Option<String>,
}

/// Non-manual ownership entry written atomically inside `finalize_apply_intent_tx`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FieldOwnerWrite {
    pub field_path: String,
    pub owner: String,
    pub source_tier: MetadataSourceTier,
    pub confidence_bps: u16,
}

/// Stats increment delta applied atomically to `trove_enrich_run`.
#[derive(Clone, Debug, Default)]
pub struct RunStatsDelta {
    pub scanned_count: i64,
    pub fetched_count: i64,
    pub cache_hit_count: i64,
    pub cache_miss_count: i64,
    pub negative_cache_hit_count: i64,
    pub candidate_count: i64,
    pub applied_count: i64,
    pub skipped_locked_count: i64,
    pub conflict_count: i64,
}

fn system_clock() -> Arc<dyn Fn() -> i64 + Send + Sync> {
    Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64
    })
}

#[derive(Clone)]
struct EnrichmentFence {
    connection: DatabaseConnection,
    writer_fence: Arc<std::sync::RwLock<weft_storage::WriterFence>>,
    owner_gate: Option<crate::runtime::lifecycle::OwnerGenerationGate>,
}

/// Independent local SQLite persistence handle for `<data_root>/enrichment.sqlite`.
#[derive(Clone)]
pub struct EnrichmentStore {
    connection: DatabaseConnection,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    fence: Option<EnrichmentFence>,
    #[cfg(test)]
    write_hook:
        Option<Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>>,
}

impl EnrichmentStore {
    /// Open or initialize `<data_root>/enrichment.sqlite` with WAL mode and busy timeout.
    pub async fn open_in_data_root(data_root: impl AsRef<Path>) -> Result<Self> {
        let dir = data_root.as_ref();
        std::fs::create_dir_all(dir)?;
        Self::open_at(dir.join(ENRICHMENT_DB_FILENAME)).await
    }

    /// Open or initialize a file-backed `enrichment.sqlite` at an explicit path.
    pub async fn open_at(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let url = format!("sqlite:{}?mode=rwc", path.display());
        Self::open_url(&url, true).await
    }

    /// Open an isolated in-memory SQLite `EnrichmentStore` (for unit/contract tests).
    pub async fn open_in_memory() -> Result<Self> {
        Self::open_url("sqlite::memory:", false).await
    }

    async fn open_url(url: &str, file_backed: bool) -> Result<Self> {
        let mut options = ConnectOptions::new(url.to_owned());
        options
            .sqlx_logging(false)
            .max_connections(1)
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .acquire_timeout(Duration::from_secs(5));
        options.map_sqlx_sqlite_opts(move |opts| {
            let opts = opts.busy_timeout(Duration::from_secs(5)).foreign_keys(true);
            if file_backed {
                opts.create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
            } else {
                opts
            }
        });
        let connection = Database::connect(options).await?;
        let clock = system_clock();
        schema::open_and_validate(&connection, (clock)()).await?;
        Ok(Self {
            connection,
            clock,
            fence: None,
            #[cfg(test)]
            write_hook: None,
        })
    }

    /// Guard all local `enrichment.sqlite` writes with the management store's
    /// monotonic writer-epoch fence.
    pub fn with_management_fence(mut self, store: &crate::ManagementStore) -> Self {
        self.fence = Some(EnrichmentFence {
            connection: store.connection.clone(),
            writer_fence: store.writer_fence.clone(),
            owner_gate: None,
        });
        self
    }

    /// Guard all local `enrichment.sqlite` writes with BOTH the management
    /// store's monotonic writer-epoch fence AND `Management`'s per-epoch
    /// `OwnerGenerationGate` so every write transaction holds an
    /// `OwnerGenerationGuard` drained by `prepare_handoff()` / `demote_owner()`.
    pub(crate) fn with_management_owner(
        mut self,
        store: &crate::ManagementStore,
        owner_gate: crate::runtime::lifecycle::OwnerGenerationGate,
    ) -> Self {
        self.fence = Some(EnrichmentFence {
            connection: store.connection.clone(),
            writer_fence: store.writer_fence.clone(),
            owner_gate: Some(owner_gate),
        });
        self
    }

    #[cfg(test)]
    pub(crate) fn with_write_hook(
        mut self,
        hook: Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>,
    ) -> Self {
        self.write_hook = Some(hook);
        self
    }

    async fn acquire_write_guard(
        &self,
    ) -> Result<Option<crate::runtime::lifecycle::OwnerGenerationGuard>> {
        let Some(fence) = &self.fence else {
            return Ok(None);
        };
        if let Some(gate) = &fence.owner_gate {
            let guard = gate.acquire(&fence.writer_fence)?;
            crate::store::verify_sidecar_fence_on(&fence.connection, guard.acquired_fence())
                .await?;
            guard.verify_local_active(&fence.writer_fence)?;
            #[cfg(test)]
            if let Some(hook) = &self.write_hook {
                hook().await;
            }
            return Ok(Some(guard));
        }
        let current = fence
            .writer_fence
            .read()
            .expect("enrichment writer fence")
            .clone();
        crate::store::verify_sidecar_fence_on(&fence.connection, &current).await?;
        #[cfg(test)]
        if let Some(hook) = &self.write_hook {
            hook().await;
        }
        Ok(None)
    }

    /// Override the wall clock (for deterministic TTL/cooldown tests).
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    pub fn now_ms(&self) -> i64 {
        (self.clock)()
    }

    pub async fn close(self) -> Result<()> {
        self.connection.close().await?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // 1. trove_enrich_run
    // -------------------------------------------------------------------------

    pub async fn create_run(
        &self,
        library_id: &str,
        mode: &str,
        route_policy_json: &str,
        options_json: &str,
    ) -> Result<run::Model> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        let run_id = uuid::Uuid::now_v7().to_string();
        let active = run::ActiveModel {
            run_id: Set(run_id.clone()),
            library_id: Set(library_id.to_owned()),
            state: Set("scanning".to_owned()),
            mode: Set(mode.to_owned()),
            route_policy_json: Set(route_policy_json.to_owned()),
            options_json: Set(options_json.to_owned()),
            active_auth_scopes_json: Set("{}".to_owned()),
            preview_generation: Set(0),
            cursor_json: Set(None),
            scanned_count: Set(0),
            fetched_count: Set(0),
            cache_hit_count: Set(0),
            cache_miss_count: Set(0),
            negative_cache_hit_count: Set(0),
            candidate_count: Set(0),
            applied_count: Set(0),
            skipped_locked_count: Set(0),
            conflict_count: Set(0),
            last_error: Set(None),
            created_at_ms: Set(now),
            updated_at_ms: Set(now),
        };
        active.insert(&self.connection).await.map_err(Error::from)
    }

    pub async fn get_run(&self, run_id: &str) -> Result<Option<run::Model>> {
        run::Entity::find_by_id(run_id.to_owned())
            .one(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn require_run(&self, run_id: &str) -> Result<run::Model> {
        self.get_run(run_id).await?.ok_or(Error::NotFound)
    }

    pub async fn list_runs(&self, library_id: &str, limit: u64) -> Result<Vec<run::Model>> {
        run::Entity::find()
            .filter(run::Column::LibraryId.eq(library_id))
            .order_by_desc(run::Column::CreatedAtMs)
            .limit(limit.min(256))
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn update_run_state(
        &self,
        run_id: &str,
        state: &str,
        cursor_json: Option<Option<String>>,
        last_error: Option<Option<String>>,
        delta: &RunStatsDelta,
    ) -> Result<run::Model> {
        let _guard = self.acquire_write_guard().await?;
        let tx = self.connection.begin().await?;
        let current = run::Entity::find_by_id(run_id)
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
        let now = self.now_ms();
        let next_scanned = current.scanned_count + delta.scanned_count;
        let next_fetched = current.fetched_count + delta.fetched_count;
        let next_cache_hit = current.cache_hit_count + delta.cache_hit_count;
        let next_cache_miss = current.cache_miss_count + delta.cache_miss_count;
        let next_neg_hit = current.negative_cache_hit_count + delta.negative_cache_hit_count;
        let next_candidates = current.candidate_count + delta.candidate_count;
        let next_applied = current.applied_count + delta.applied_count;
        let next_skipped_locked = current.skipped_locked_count + delta.skipped_locked_count;
        let next_conflicts = current.conflict_count + delta.conflict_count;
        let mut active: run::ActiveModel = current.into();
        active.state = Set(state.to_owned());
        if let Some(cursor) = cursor_json {
            active.cursor_json = Set(cursor);
        }
        if let Some(err) = last_error {
            active.last_error = Set(err);
        }
        active.scanned_count = Set(next_scanned);
        active.fetched_count = Set(next_fetched);
        active.cache_hit_count = Set(next_cache_hit);
        active.cache_miss_count = Set(next_cache_miss);
        active.negative_cache_hit_count = Set(next_neg_hit);
        active.candidate_count = Set(next_candidates);
        active.applied_count = Set(next_applied);
        active.skipped_locked_count = Set(next_skipped_locked);
        active.conflict_count = Set(next_conflicts);
        active.updated_at_ms = Set(now);
        let updated = active.update(&tx).await.map_err(Error::from)?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Conditionally update run stats and state ONLY when the persisted row is
    /// not already `cancelled` (`WHERE run_id = ? AND state != 'cancelled'`).
    ///
    /// If a concurrent `EnrichCancel` already transitioned the row to `cancelled`,
    /// the terminal `cancelled` state is preserved and `(row, true)` is returned.
    pub async fn update_run_state_unless_cancelled(
        &self,
        run_id: &str,
        state: &str,
        cursor_json: Option<Option<String>>,
        last_error: Option<Option<String>>,
        delta: &RunStatsDelta,
    ) -> Result<(run::Model, bool)> {
        use sea_orm::sea_query::Expr;
        let _guard = self.acquire_write_guard().await?;
        let tx = self.connection.begin().await?;
        let current = run::Entity::find_by_id(run_id)
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
        let now = self.now_ms();
        let next_scanned = current.scanned_count + delta.scanned_count;
        let next_fetched = current.fetched_count + delta.fetched_count;
        let next_cache_hit = current.cache_hit_count + delta.cache_hit_count;
        let next_cache_miss = current.cache_miss_count + delta.cache_miss_count;
        let next_neg_hit = current.negative_cache_hit_count + delta.negative_cache_hit_count;
        let next_candidates = current.candidate_count + delta.candidate_count;
        let next_applied = current.applied_count + delta.applied_count;
        let next_skipped_locked = current.skipped_locked_count + delta.skipped_locked_count;
        let next_conflicts = current.conflict_count + delta.conflict_count;

        let mut query = run::Entity::update_many()
            .filter(run::Column::RunId.eq(run_id))
            .filter(run::Column::State.ne("cancelled"))
            .col_expr(run::Column::State, Expr::value(state.to_owned()))
            .col_expr(run::Column::ScannedCount, Expr::value(next_scanned))
            .col_expr(run::Column::FetchedCount, Expr::value(next_fetched))
            .col_expr(run::Column::CacheHitCount, Expr::value(next_cache_hit))
            .col_expr(run::Column::CacheMissCount, Expr::value(next_cache_miss))
            .col_expr(
                run::Column::NegativeCacheHitCount,
                Expr::value(next_neg_hit),
            )
            .col_expr(run::Column::CandidateCount, Expr::value(next_candidates))
            .col_expr(run::Column::AppliedCount, Expr::value(next_applied))
            .col_expr(
                run::Column::SkippedLockedCount,
                Expr::value(next_skipped_locked),
            )
            .col_expr(run::Column::ConflictCount, Expr::value(next_conflicts))
            .col_expr(run::Column::UpdatedAtMs, Expr::value(now));
        if let Some(cursor) = cursor_json {
            query = query.col_expr(run::Column::CursorJson, Expr::value(cursor));
        }
        if let Some(err) = last_error {
            query = query.col_expr(run::Column::LastError, Expr::value(err));
        }
        let res = query.exec(&tx).await.map_err(Error::from)?;
        let preserved_cancelled = res.rows_affected == 0;
        let latest = run::Entity::find_by_id(run_id)
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
        tx.commit().await?;
        Ok((latest, preserved_cancelled))
    }

    /// Atomically mark a non-terminal run as `cancelled` inside a transaction.
    pub async fn cancel_run_if_not_terminal(&self, run_id: &str) -> Result<run::Model> {
        use sea_orm::sea_query::Expr;
        let _guard = self.acquire_write_guard().await?;
        let tx = self.connection.begin().await?;
        let _ = run::Entity::find_by_id(run_id)
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
        let now = self.now_ms();
        run::Entity::update_many()
            .filter(run::Column::RunId.eq(run_id))
            .filter(run::Column::State.is_not_in(["completed", "failed", "cancelled"]))
            .col_expr(run::Column::State, Expr::value("cancelled"))
            .col_expr(run::Column::UpdatedAtMs, Expr::value(now))
            .exec(&tx)
            .await
            .map_err(Error::from)?;
        let latest = run::Entity::find_by_id(run_id)
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
        tx.commit().await?;
        Ok(latest)
    }

    pub async fn set_run_conflict_and_locked_counts(
        &self,
        run_id: &str,
        conflict_count: i64,
        skipped_locked_count: i64,
    ) -> Result<run::Model> {
        let _guard = self.acquire_write_guard().await?;
        let current = self.require_run(run_id).await?;
        let mut active: run::ActiveModel = current.into();
        active.conflict_count = Set(conflict_count);
        active.skipped_locked_count = Set(skipped_locked_count);
        active.updated_at_ms = Set(self.now_ms());
        active.update(&self.connection).await.map_err(Error::from)
    }

    pub async fn set_run_active_auth_scopes(
        &self,
        run_id: &str,
        active_scopes: &BTreeMap<String, String>,
    ) -> Result<run::Model> {
        let _guard = self.acquire_write_guard().await?;
        let current = self.require_run(run_id).await?;
        let json = serde_json::to_string(active_scopes).map_err(|_| Error::Schema)?;
        let mut active: run::ActiveModel = current.into();
        active.active_auth_scopes_json = Set(json);
        active.updated_at_ms = Set(self.now_ms());
        active.update(&self.connection).await.map_err(Error::from)
    }

    pub async fn set_run_preview_generation(
        &self,
        run_id: &str,
        preview_generation: i64,
    ) -> Result<run::Model> {
        let _guard = self.acquire_write_guard().await?;
        let current = self.require_run(run_id).await?;
        let mut active: run::ActiveModel = current.into();
        active.preview_generation = Set(preview_generation);
        active.updated_at_ms = Set(self.now_ms());
        active.update(&self.connection).await.map_err(Error::from)
    }

    // -------------------------------------------------------------------------
    // 2. trove_enrich_target
    // -------------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_target(
        &self,
        run_id: &str,
        work_item_id: &str,
        base_version_json: &str,
        base_body_clock_json: &str,
        target_fingerprint: &str,
        status: &str,
        derived_keys_json: &str,
    ) -> Result<target::Model> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        if let Some(existing) = target::Entity::find()
            .filter(target::Column::RunId.eq(run_id))
            .filter(target::Column::WorkItemId.eq(work_item_id))
            .one(&self.connection)
            .await?
        {
            let mut active: target::ActiveModel = existing.into();
            active.base_version_json = Set(base_version_json.to_owned());
            active.base_body_clock_json = Set(base_body_clock_json.to_owned());
            active.target_fingerprint = Set(target_fingerprint.to_owned());
            active.status = Set(status.to_owned());
            active.derived_keys_json = Set(derived_keys_json.to_owned());
            active.updated_at_ms = Set(now);
            return active.update(&self.connection).await.map_err(Error::from);
        }
        let active = target::ActiveModel {
            target_id: Set(uuid::Uuid::now_v7().to_string()),
            run_id: Set(run_id.to_owned()),
            work_item_id: Set(work_item_id.to_owned()),
            base_version_json: Set(base_version_json.to_owned()),
            base_body_clock_json: Set(base_body_clock_json.to_owned()),
            target_fingerprint: Set(target_fingerprint.to_owned()),
            status: Set(status.to_owned()),
            derived_keys_json: Set(derived_keys_json.to_owned()),
            updated_at_ms: Set(now),
        };
        active.insert(&self.connection).await.map_err(Error::from)
    }

    pub async fn list_targets(&self, run_id: &str) -> Result<Vec<target::Model>> {
        target::Entity::find()
            .filter(target::Column::RunId.eq(run_id))
            .order_by_asc(target::Column::WorkItemId)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn get_target(
        &self,
        run_id: &str,
        work_item_id: &str,
    ) -> Result<Option<target::Model>> {
        target::Entity::find()
            .filter(target::Column::RunId.eq(run_id))
            .filter(target::Column::WorkItemId.eq(work_item_id))
            .one(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn set_target_status(
        &self,
        run_id: &str,
        work_item_id: &str,
        status: &str,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        if let Some(existing) = self.get_target(run_id, work_item_id).await? {
            let mut active: target::ActiveModel = existing.into();
            active.status = Set(status.to_owned());
            active.updated_at_ms = Set(self.now_ms());
            active.update(&self.connection).await?;
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // 3. trove_enrich_fetch_cache
    // -------------------------------------------------------------------------

    /// Lookup a fetch cache entry enforcing BOTH exact `auth_scope` isolation AND
    /// `covered_fields` superset check AND expiry/cooldown validity.
    pub async fn lookup_fetch_cache(
        &self,
        provider_id: &str,
        capability_version: u32,
        rule_version: &str,
        auth_scope: &AuthScopeKey,
        canonical_key: &str,
        requested_fields: &[String],
    ) -> Result<Option<FetchCacheHit>> {
        let auth_scope_str = auth_scope.canonical_string()?;
        let cache_key = compute_fetch_cache_key(
            provider_id,
            capability_version,
            rule_version,
            &auth_scope_str,
            canonical_key,
        )?;
        let Some(row) = fetch_cache::Entity::find_by_id(cache_key.clone())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        // Defense in depth: verify stored scope/provider/rule match the query.
        if row.auth_scope != auth_scope_str
            || row.provider_id != provider_id
            || row.capability_version != capability_version as i32
            || row.rule_version != rule_version
            || row.canonical_key != canonical_key
        {
            return Ok(None);
        }
        let now = self.now_ms();
        let status = parse_lookup_status(&row.status)?;
        match status {
            MetadataLookupStatus::Retryable => {
                let until = row.retry_after_ms.unwrap_or(row.expires_at_ms);
                if now >= until {
                    return Ok(None);
                }
            }
            _ => {
                if now >= row.expires_at_ms {
                    return Ok(None);
                }
            }
        }
        let covered_fields: Vec<String> =
            serde_json::from_str(&row.covered_fields_json).map_err(|_| Error::Schema)?;
        if !covered_fields_satisfies(&covered_fields, requested_fields) {
            return Ok(None);
        }
        let candidates: Vec<MetadataCandidate> =
            serde_json::from_str(&row.payload_json).map_err(|_| Error::Schema)?;
        Ok(Some(FetchCacheHit {
            cache_key,
            status,
            candidates,
            covered_fields,
            lossy: row.lossy,
            fetched_at_ms: row.fetched_at_ms,
            expires_at_ms: row.expires_at_ms,
            retry_after_ms: row.retry_after_ms,
            diagnostic: row.diagnostic,
        }))
    }

    pub async fn put_fetch_cache(&self, write: FetchCacheWrite) -> Result<String> {
        let _guard = self.acquire_write_guard().await?;
        let cache_key = compute_fetch_cache_key(
            &write.provider_id,
            write.capability_version,
            &write.rule_version,
            &write.auth_scope,
            &write.canonical_key,
        )?;
        let covered_fields_json =
            serde_json::to_string(&write.covered_fields).map_err(|_| Error::Schema)?;
        let payload_json = serde_json::to_string(&write.candidates).map_err(|_| Error::Schema)?;
        let model = fetch_cache::ActiveModel {
            cache_key: Set(cache_key.clone()),
            provider_id: Set(write.provider_id),
            capability_version: Set(write.capability_version as i32),
            rule_version: Set(write.rule_version),
            auth_scope: Set(write.auth_scope),
            canonical_key: Set(write.canonical_key),
            covered_fields_json: Set(covered_fields_json),
            lossy: Set(write.lossy),
            status: Set(lookup_status_str(write.status).to_owned()),
            payload_json: Set(payload_json),
            fetched_at_ms: Set(write.fetched_at_ms),
            expires_at_ms: Set(write.expires_at_ms),
            retry_after_ms: Set(write.retry_after_ms),
            diagnostic: Set(write.diagnostic),
        };
        fetch_cache::Entity::insert(model)
            .on_conflict(
                OnConflict::column(fetch_cache::Column::CacheKey)
                    .update_columns([
                        fetch_cache::Column::CoveredFieldsJson,
                        fetch_cache::Column::Lossy,
                        fetch_cache::Column::Status,
                        fetch_cache::Column::PayloadJson,
                        fetch_cache::Column::FetchedAtMs,
                        fetch_cache::Column::ExpiresAtMs,
                        fetch_cache::Column::RetryAfterMs,
                        fetch_cache::Column::Diagnostic,
                    ])
                    .to_owned(),
            )
            .exec(&self.connection)
            .await?;
        Ok(cache_key)
    }

    // -------------------------------------------------------------------------
    // 4. trove_enrich_candidate
    // -------------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    pub async fn insert_candidate(
        &self,
        run_id: &str,
        target_id: &str,
        work_item_id: &str,
        source_kind: &str,
        source_id: &str,
        auth_scope: &str,
        source_tier: MetadataSourceTier,
        matched_key_kind: &str,
        canonical_external_id: Option<&str>,
        raw_confidence_bps: u16,
        distance_bps: u16,
        confidence_bps: u16,
        lossy: bool,
        recommendation: &str,
        penalty_breakdown_json: &str,
        patch_json: &str,
        candidate_digest: &str,
    ) -> Result<candidate::Model> {
        let _guard = self.acquire_write_guard().await?;
        // Deduplicate identical `(run_id, work_item_id, auth_scope, candidate_digest)` cleanly.
        if let Some(existing) = candidate::Entity::find()
            .filter(candidate::Column::RunId.eq(run_id))
            .filter(candidate::Column::WorkItemId.eq(work_item_id))
            .filter(candidate::Column::AuthScope.eq(auth_scope))
            .filter(candidate::Column::CandidateDigest.eq(candidate_digest))
            .one(&self.connection)
            .await?
        {
            return Ok(existing);
        }
        let active = candidate::ActiveModel {
            candidate_id: Set(uuid::Uuid::now_v7().to_string()),
            run_id: Set(run_id.to_owned()),
            target_id: Set(target_id.to_owned()),
            work_item_id: Set(work_item_id.to_owned()),
            source_kind: Set(source_kind.to_owned()),
            source_id: Set(source_id.to_owned()),
            auth_scope: Set(auth_scope.to_owned()),
            source_tier: Set(source_tier_str(source_tier).to_owned()),
            matched_key_kind: Set(matched_key_kind.to_owned()),
            canonical_external_id: Set(canonical_external_id.map(str::to_owned)),
            raw_confidence_bps: Set(i32::from(raw_confidence_bps)),
            distance_bps: Set(i32::from(distance_bps)),
            confidence_bps: Set(i32::from(confidence_bps)),
            lossy: Set(lossy),
            recommendation: Set(recommendation.to_owned()),
            penalty_breakdown_json: Set(penalty_breakdown_json.to_owned()),
            patch_json: Set(patch_json.to_owned()),
            candidate_digest: Set(candidate_digest.to_owned()),
            created_at_ms: Set(self.now_ms()),
        };
        active.insert(&self.connection).await.map_err(Error::from)
    }

    pub async fn update_candidate_score(
        &self,
        candidate_id: &str,
        distance_bps: u16,
        confidence_bps: u16,
        recommendation: &str,
        penalty_breakdown_json: &str,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        let Some(existing) = candidate::Entity::find_by_id(candidate_id.to_owned())
            .one(&self.connection)
            .await?
        else {
            return Err(Error::NotFound);
        };
        let mut active: candidate::ActiveModel = existing.into();
        active.distance_bps = Set(i32::from(distance_bps));
        active.confidence_bps = Set(i32::from(confidence_bps));
        active.recommendation = Set(recommendation.to_owned());
        active.penalty_breakdown_json = Set(penalty_breakdown_json.to_owned());
        active.update(&self.connection).await?;
        Ok(())
    }

    pub async fn list_candidates_for_run(&self, run_id: &str) -> Result<Vec<candidate::Model>> {
        candidate::Entity::find()
            .filter(candidate::Column::RunId.eq(run_id))
            .order_by_asc(candidate::Column::WorkItemId)
            .order_by_desc(candidate::Column::ConfidenceBps)
            .order_by_asc(candidate::Column::CandidateId)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn list_candidates_for_work(
        &self,
        run_id: &str,
        work_item_id: &str,
    ) -> Result<Vec<candidate::Model>> {
        candidate::Entity::find()
            .filter(candidate::Column::RunId.eq(run_id))
            .filter(candidate::Column::WorkItemId.eq(work_item_id))
            .order_by_desc(candidate::Column::ConfidenceBps)
            .order_by_asc(candidate::Column::CandidateId)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    /// Reverse-index lookup using the `(run_id, canonical_external_id)` index to find
    /// all works claiming a given canonical external ID within `run_id`.
    pub async fn find_candidates_by_canonical_id(
        &self,
        run_id: &str,
        canonical_external_id: &str,
    ) -> Result<Vec<candidate::Model>> {
        candidate::Entity::find()
            .filter(candidate::Column::RunId.eq(run_id))
            .filter(candidate::Column::CanonicalExternalId.eq(canonical_external_id))
            .order_by_asc(candidate::Column::WorkItemId)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    // -------------------------------------------------------------------------
    // 5. trove_enrich_decision
    // -------------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_decision(
        &self,
        run_id: &str,
        preview_generation: i64,
        work_item_id: &str,
        field_path: &str,
        auth_scope: &str,
        action: &str,
        chosen_candidate_id: Option<&str>,
        chosen_candidate_digest: Option<&str>,
        proposed_value_json: &str,
        base_value_json: &str,
        overruled_json: &str,
        decided_by: &str,
    ) -> Result<decision::Model> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        if let Some(existing) = decision::Entity::find()
            .filter(decision::Column::RunId.eq(run_id))
            .filter(decision::Column::WorkItemId.eq(work_item_id))
            .filter(decision::Column::FieldPath.eq(field_path))
            .one(&self.connection)
            .await?
        {
            let mut active: decision::ActiveModel = existing.into();
            active.preview_generation = Set(preview_generation);
            active.auth_scope = Set(auth_scope.to_owned());
            active.action = Set(action.to_owned());
            active.chosen_candidate_id = Set(chosen_candidate_id.map(str::to_owned));
            active.chosen_candidate_digest = Set(chosen_candidate_digest.map(str::to_owned));
            active.proposed_value_json = Set(proposed_value_json.to_owned());
            active.base_value_json = Set(base_value_json.to_owned());
            active.overruled_json = Set(overruled_json.to_owned());
            active.decided_by = Set(decided_by.to_owned());
            active.updated_at_ms = Set(now);
            return active.update(&self.connection).await.map_err(Error::from);
        }
        let active = decision::ActiveModel {
            decision_id: Set(uuid::Uuid::now_v7().to_string()),
            run_id: Set(run_id.to_owned()),
            preview_generation: Set(preview_generation),
            work_item_id: Set(work_item_id.to_owned()),
            field_path: Set(field_path.to_owned()),
            auth_scope: Set(auth_scope.to_owned()),
            action: Set(action.to_owned()),
            chosen_candidate_id: Set(chosen_candidate_id.map(str::to_owned)),
            chosen_candidate_digest: Set(chosen_candidate_digest.map(str::to_owned)),
            proposed_value_json: Set(proposed_value_json.to_owned()),
            base_value_json: Set(base_value_json.to_owned()),
            overruled_json: Set(overruled_json.to_owned()),
            decided_by: Set(decided_by.to_owned()),
            applied_run_id: Set(None),
            updated_at_ms: Set(now),
        };
        active.insert(&self.connection).await.map_err(Error::from)
    }

    /// Clear all unapplied active decisions for `(run_id, work_item_id)` belonging to
    /// older preview generations (manual reject history lives permanently in
    /// `trove_enrich_rejected_digest` and is never lost!).
    pub async fn clear_unapplied_decisions_for_work(
        &self,
        run_id: &str,
        work_item_id: &str,
        before_generation: i64,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        decision::Entity::delete_many()
            .filter(decision::Column::RunId.eq(run_id))
            .filter(decision::Column::WorkItemId.eq(work_item_id))
            .filter(decision::Column::AppliedRunId.is_null())
            .filter(decision::Column::PreviewGeneration.lt(before_generation))
            .exec(&self.connection)
            .await?;
        Ok(())
    }

    pub async fn list_decisions(&self, run_id: &str) -> Result<Vec<decision::Model>> {
        decision::Entity::find()
            .filter(decision::Column::RunId.eq(run_id))
            .order_by_asc(decision::Column::WorkItemId)
            .order_by_asc(decision::Column::FieldPath)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn list_decisions_for_generation(
        &self,
        run_id: &str,
        preview_generation: i64,
    ) -> Result<Vec<decision::Model>> {
        decision::Entity::find()
            .filter(decision::Column::RunId.eq(run_id))
            .filter(decision::Column::PreviewGeneration.eq(preview_generation))
            .order_by_asc(decision::Column::WorkItemId)
            .order_by_asc(decision::Column::FieldPath)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn get_decision(
        &self,
        run_id: &str,
        work_item_id: &str,
        field_path: &str,
    ) -> Result<Option<decision::Model>> {
        decision::Entity::find()
            .filter(decision::Column::RunId.eq(run_id))
            .filter(decision::Column::WorkItemId.eq(work_item_id))
            .filter(decision::Column::FieldPath.eq(field_path))
            .one(&self.connection)
            .await
            .map_err(Error::from)
    }

    /// Record a permanent manual rejection for `(work_item_id, field_path, candidate_digest)`
    /// in `trove_enrich_rejected_digest` so future previews/runs never re-prompt identical evidence.
    pub async fn record_rejected_digest(
        &self,
        run_id: &str,
        work_item_id: &str,
        field_path: &str,
        candidate_digest: &str,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        let model = rejected_digest::ActiveModel {
            work_item_id: Set(work_item_id.to_owned()),
            field_path: Set(field_path.to_owned()),
            candidate_digest: Set(candidate_digest.to_owned()),
            run_id: Set(run_id.to_owned()),
            rejected_at_ms: Set(self.now_ms()),
        };
        rejected_digest::Entity::insert(model)
            .on_conflict(
                OnConflict::columns([
                    rejected_digest::Column::WorkItemId,
                    rejected_digest::Column::FieldPath,
                    rejected_digest::Column::CandidateDigest,
                ])
                .update_columns([
                    rejected_digest::Column::RunId,
                    rejected_digest::Column::RejectedAtMs,
                ])
                .to_owned(),
            )
            .exec(&self.connection)
            .await?;
        Ok(())
    }

    pub async fn remove_rejected_digest(
        &self,
        work_item_id: &str,
        field_path: &str,
        candidate_digest: &str,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        rejected_digest::Entity::delete_by_id((
            work_item_id.to_owned(),
            field_path.to_owned(),
            candidate_digest.to_owned(),
        ))
        .exec(&self.connection)
        .await?;
        Ok(())
    }

    /// Returns `true` if the user previously manually rejected the exact
    /// `(work_item_id, field_path, candidate_digest)` in any run.
    pub async fn is_manually_rejected(
        &self,
        work_item_id: &str,
        field_path: &str,
        candidate_digest: &str,
    ) -> Result<bool> {
        let found = rejected_digest::Entity::find_by_id((
            work_item_id.to_owned(),
            field_path.to_owned(),
            candidate_digest.to_owned(),
        ))
        .one(&self.connection)
        .await?;
        Ok(found.is_some())
    }

    pub async fn mark_decisions_applied(
        &self,
        run_id: &str,
        work_item_id: &str,
        field_paths: &[String],
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        for path in field_paths {
            if let Some(row) = self.get_decision(run_id, work_item_id, path).await? {
                let mut active: decision::ActiveModel = row.into();
                active.applied_run_id = Set(Some(run_id.to_owned()));
                active.updated_at_ms = Set(now);
                active.update(&self.connection).await?;
            }
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // 6. trove_enrich_field_owner
    // -------------------------------------------------------------------------

    pub async fn get_field_owners_for_work(
        &self,
        work_item_id: &str,
    ) -> Result<BTreeMap<String, field_owner::Model>> {
        let rows = field_owner::Entity::find()
            .filter(field_owner::Column::WorkItemId.eq(work_item_id))
            .all(&self.connection)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.field_path.clone(), r))
            .collect())
    }

    pub async fn upsert_field_owner(
        &self,
        work_item_id: &str,
        field_path: &str,
        owner: &str,
        source_tier: MetadataSourceTier,
        confidence_bps: u16,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        let model = field_owner::ActiveModel {
            work_item_id: Set(work_item_id.to_owned()),
            field_path: Set(field_path.to_owned()),
            owner: Set(owner.to_owned()),
            source_tier: Set(source_tier_str(source_tier).to_owned()),
            confidence_bps: Set(i32::from(confidence_bps)),
            updated_at_ms: Set(now),
        };
        field_owner::Entity::insert(model)
            .on_conflict(
                OnConflict::columns([
                    field_owner::Column::WorkItemId,
                    field_owner::Column::FieldPath,
                ])
                .update_columns([
                    field_owner::Column::Owner,
                    field_owner::Column::SourceTier,
                    field_owner::Column::ConfidenceBps,
                    field_owner::Column::UpdatedAtMs,
                ])
                .to_owned(),
            )
            .exec(&self.connection)
            .await?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // 7. trove_enrich_apply_intent
    // -------------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    pub async fn create_apply_intent(
        &self,
        run_id: &str,
        work_item_id: &str,
        intent_kind: &str,
        command_id: &str,
        expected_graph_version_json: &str,
        expected_body_version_json: &str,
        decision_metas_json: &str,
        plan_json: Option<&str>,
        body_payload_blake3: Option<&str>,
        body_text: Option<&str>,
    ) -> Result<apply_intent::Model> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        let active = apply_intent::ActiveModel {
            intent_id: Set(uuid::Uuid::now_v7().to_string()),
            run_id: Set(run_id.to_owned()),
            work_item_id: Set(work_item_id.to_owned()),
            intent_kind: Set(intent_kind.to_owned()),
            command_id: Set(command_id.to_owned()),
            expected_graph_version_json: Set(expected_graph_version_json.to_owned()),
            expected_body_version_json: Set(expected_body_version_json.to_owned()),
            decision_metas_json: Set(decision_metas_json.to_owned()),
            plan_json: Set(plan_json.map(str::to_owned)),
            body_payload_blake3: Set(body_payload_blake3.map(str::to_owned)),
            body_text: Set(body_text.map(str::to_owned)),
            target_body_item_id: Set(None),
            phase: Set("pending".to_owned()),
            last_error: Set(None),
            created_at_ms: Set(now),
            updated_at_ms: Set(now),
        };
        active.insert(&self.connection).await.map_err(Error::from)
    }

    /// Atomically finalize an apply intent in ONE SQLite transaction:
    /// updates `apply_intent.phase` + `target_body_item_id`, marks the work's decision
    /// rows applied, upserts `trove_enrich_field_owner` ONLY for actually landed non-locked
    /// fields on `owner_work_id`, and updates `trove_enrich_target.status`.
    #[allow(clippy::too_many_arguments)]
    pub async fn finalize_apply_intent_tx(
        &self,
        intent_id: &str,
        phase: &str,
        target_body_item_id: Option<Option<String>>,
        run_id: &str,
        decision_work_id: &str,
        applied_decision_paths: &[String],
        owner_work_id: &str,
        owner_writes: &[FieldOwnerWrite],
        target_status: Option<&str>,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        let tx = self.connection.begin().await?;
        let res: Result<()> = async {
            let current = apply_intent::Entity::find_by_id(intent_id.to_owned())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut active: apply_intent::ActiveModel = current.into();
            active.phase = Set(phase.to_owned());
            if let Some(body_id) = target_body_item_id {
                active.target_body_item_id = Set(body_id);
            }
            active.last_error = Set(None);
            active.updated_at_ms = Set(now);
            active.update(&tx).await?;

            for path in applied_decision_paths {
                if let Some(row) = decision::Entity::find()
                    .filter(decision::Column::RunId.eq(run_id))
                    .filter(decision::Column::WorkItemId.eq(decision_work_id))
                    .filter(decision::Column::FieldPath.eq(path))
                    .one(&tx)
                    .await?
                {
                    let mut dec_active: decision::ActiveModel = row.into();
                    dec_active.applied_run_id = Set(Some(run_id.to_owned()));
                    dec_active.updated_at_ms = Set(now);
                    dec_active.update(&tx).await?;
                }
            }

            for write in owner_writes {
                let model = field_owner::ActiveModel {
                    work_item_id: Set(owner_work_id.to_owned()),
                    field_path: Set(write.field_path.clone()),
                    owner: Set(write.owner.clone()),
                    source_tier: Set(source_tier_str(write.source_tier).to_owned()),
                    confidence_bps: Set(i32::from(write.confidence_bps)),
                    updated_at_ms: Set(now),
                };
                field_owner::Entity::insert(model)
                    .on_conflict(
                        OnConflict::columns([
                            field_owner::Column::WorkItemId,
                            field_owner::Column::FieldPath,
                        ])
                        .update_columns([
                            field_owner::Column::Owner,
                            field_owner::Column::SourceTier,
                            field_owner::Column::ConfidenceBps,
                            field_owner::Column::UpdatedAtMs,
                        ])
                        .to_owned(),
                    )
                    .exec(&tx)
                    .await?;
            }

            if let Some(status) = target_status
                && let Some(target_row) = target::Entity::find()
                    .filter(target::Column::RunId.eq(run_id))
                    .filter(target::Column::WorkItemId.eq(decision_work_id))
                    .one(&tx)
                    .await?
            {
                let mut t_active: target::ActiveModel = target_row.into();
                t_active.status = Set(status.to_owned());
                t_active.updated_at_ms = Set(now);
                t_active.update(&tx).await?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    /// Atomically commit non-intent decision markers, landed ownership writes, and
    /// target status in ONE SQLite transaction (used by Lane B fields & promotions).
    pub async fn record_landed_decisions_tx(
        &self,
        run_id: &str,
        decision_work_id: &str,
        applied_decision_paths: &[String],
        owner_work_id: &str,
        owner_writes: &[FieldOwnerWrite],
        target_status: &str,
    ) -> Result<()> {
        let _guard = self.acquire_write_guard().await?;
        let now = self.now_ms();
        let tx = self.connection.begin().await?;
        let res: Result<()> = async {
            for path in applied_decision_paths {
                if let Some(row) = decision::Entity::find()
                    .filter(decision::Column::RunId.eq(run_id))
                    .filter(decision::Column::WorkItemId.eq(decision_work_id))
                    .filter(decision::Column::FieldPath.eq(path))
                    .one(&tx)
                    .await?
                {
                    let mut dec_active: decision::ActiveModel = row.into();
                    dec_active.applied_run_id = Set(Some(run_id.to_owned()));
                    dec_active.updated_at_ms = Set(now);
                    dec_active.update(&tx).await?;
                }
            }
            for write in owner_writes {
                let model = field_owner::ActiveModel {
                    work_item_id: Set(owner_work_id.to_owned()),
                    field_path: Set(write.field_path.clone()),
                    owner: Set(write.owner.clone()),
                    source_tier: Set(source_tier_str(write.source_tier).to_owned()),
                    confidence_bps: Set(i32::from(write.confidence_bps)),
                    updated_at_ms: Set(now),
                };
                field_owner::Entity::insert(model)
                    .on_conflict(
                        OnConflict::columns([
                            field_owner::Column::WorkItemId,
                            field_owner::Column::FieldPath,
                        ])
                        .update_columns([
                            field_owner::Column::Owner,
                            field_owner::Column::SourceTier,
                            field_owner::Column::ConfidenceBps,
                            field_owner::Column::UpdatedAtMs,
                        ])
                        .to_owned(),
                    )
                    .exec(&tx)
                    .await?;
            }
            if let Some(target_row) = target::Entity::find()
                .filter(target::Column::RunId.eq(run_id))
                .filter(target::Column::WorkItemId.eq(decision_work_id))
                .one(&tx)
                .await?
            {
                let mut t_active: target::ActiveModel = target_row.into();
                t_active.status = Set(target_status.to_owned());
                t_active.updated_at_ms = Set(now);
                t_active.update(&tx).await?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    pub async fn update_apply_intent_phase(
        &self,
        intent_id: &str,
        phase: &str,
        target_body_item_id: Option<Option<String>>,
        last_error: Option<Option<String>>,
    ) -> Result<apply_intent::Model> {
        let _guard = self.acquire_write_guard().await?;
        let current = apply_intent::Entity::find_by_id(intent_id.to_owned())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        let mut active: apply_intent::ActiveModel = current.into();
        active.phase = Set(phase.to_owned());
        if let Some(body_id) = target_body_item_id {
            active.target_body_item_id = Set(body_id);
        }
        if let Some(err) = last_error {
            active.last_error = Set(err);
        }
        active.updated_at_ms = Set(self.now_ms());
        active.update(&self.connection).await.map_err(Error::from)
    }

    pub async fn list_apply_intents_by_phase(
        &self,
        run_id: &str,
        phase: &str,
    ) -> Result<Vec<apply_intent::Model>> {
        apply_intent::Entity::find()
            .filter(apply_intent::Column::RunId.eq(run_id))
            .filter(apply_intent::Column::Phase.eq(phase))
            .order_by_asc(apply_intent::Column::CreatedAtMs)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }

    pub async fn list_apply_intents(&self, run_id: &str) -> Result<Vec<apply_intent::Model>> {
        apply_intent::Entity::find()
            .filter(apply_intent::Column::RunId.eq(run_id))
            .order_by_asc(apply_intent::Column::CreatedAtMs)
            .all(&self.connection)
            .await
            .map_err(Error::from)
    }
}

pub(crate) fn source_tier_str(tier: MetadataSourceTier) -> &'static str {
    match tier {
        MetadataSourceTier::Official => "official",
        MetadataSourceTier::PreferredIndex => "preferred_index",
        MetadataSourceTier::Community => "community",
        MetadataSourceTier::Fallback => "fallback",
    }
}

pub(crate) fn parse_source_tier(raw: &str) -> Result<MetadataSourceTier> {
    match raw {
        "official" => Ok(MetadataSourceTier::Official),
        "preferred_index" => Ok(MetadataSourceTier::PreferredIndex),
        "community" => Ok(MetadataSourceTier::Community),
        "fallback" => Ok(MetadataSourceTier::Fallback),
        _ => Err(Error::Schema),
    }
}

/// Higher integer = higher settlement authority (`Official > PreferredIndex > Community > Fallback`).
pub(crate) fn source_tier_rank(tier: MetadataSourceTier) -> u8 {
    match tier {
        MetadataSourceTier::Official => 4,
        MetadataSourceTier::PreferredIndex => 3,
        MetadataSourceTier::Community => 2,
        MetadataSourceTier::Fallback => 1,
    }
}

pub(crate) fn lookup_status_str(status: MetadataLookupStatus) -> &'static str {
    match status {
        MetadataLookupStatus::Verified => "verified",
        MetadataLookupStatus::Retryable => "retryable",
        MetadataLookupStatus::Unavailable => "unavailable",
        MetadataLookupStatus::Conflict => "conflict",
    }
}

pub(crate) fn parse_lookup_status(raw: &str) -> Result<MetadataLookupStatus> {
    match raw {
        "verified" => Ok(MetadataLookupStatus::Verified),
        "retryable" => Ok(MetadataLookupStatus::Retryable),
        "unavailable" => Ok(MetadataLookupStatus::Unavailable),
        "conflict" => Ok(MetadataLookupStatus::Conflict),
        _ => Err(Error::Schema),
    }
}
