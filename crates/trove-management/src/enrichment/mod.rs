//! 4-stage resumable metadata enrichment engine (`scan -> fetch -> preview -> apply`)
//! backed by an independent local SQLite database `<data_root>/enrichment.sqlite`.
//!
//! Strictly isolated from `ManagementStore` (schema v19) and `library.sqlite`,
//! zero site names/domains anywhere in `trove/`, and every CRDT write goes through
//! `facts::validate_public_*`, CRDT `trove:locked_fields`, positive `WorkBodyVersion` CAS,
//! `ChangeSummaryBudget` packing, and controlled `Management::promote_work`.

pub mod apply;
pub mod entities;
pub mod fetch;
pub mod fixture;
pub mod preview;
pub mod scan;
pub mod schema;
pub mod scoring;
pub mod store;

pub use fetch::{
    AuthenticatedLookupBinder, BoundAuthenticatedLookup, ManagementAccountLookupBinder,
    MetadataLookupBackend, MetadataLookupInvocation, MetadataLookupProviderInfo,
    MetadataLookupResult, PluginMetadataLookup,
};
pub use fixture::{
    FixtureLookupEntry, FixtureLookupKey, FixtureMetadataLookup, RecordedLookupCall,
    canonical_lookup_key_string,
};
pub use schema::{ENRICHMENT_DB_FILENAME, ENRICHMENT_SCHEMA_VERSION};
pub use scoring::{
    DistanceScore, LOW_CONFIDENCE_THRESHOLD_BPS, MEDIUM_CONFIDENCE_THRESHOLD_BPS, Recommendation,
    STRONG_CONFIDENCE_THRESHOLD_BPS, STRONG_GAP_THRESHOLD_BPS,
};
pub use store::{
    AuthScopeKey, COVERED_FIELDS_ALL, EnrichmentStore, FetchCacheHit, FetchCacheWrite,
    FieldOwnerWrite, RunStatsDelta, compute_fetch_cache_key, covered_fields_satisfies,
    normalize_covered_fields,
};

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    sync::Arc,
};
use tokio_util::sync::CancellationToken;
use trove_core::library::catalog::{
    ChangeSummaryBudgetLimits, projection::PromotionSourcePolicy,
};
use trove_integration_protocol::MetadataLookupKey;
use weft_core::files::FileStore;

/// Normalized author payload carried inside an [`EnrichmentCandidatePatch`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrichmentAuthor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    pub display_name: String,
    pub role: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
}

/// Normalized tag payload carried inside an [`EnrichmentCandidatePatch`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrichmentTag {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

/// Unified candidate metadata patch persisted in `trove_enrich_candidate.patch_json`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrichmentCandidatePatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_work_external_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_rating: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_ai_generated: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<EnrichmentAuthor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<EnrichmentTag>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub ext: Map<String, Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_confidence_bps: BTreeMap<String, u16>,
}

impl EnrichmentCandidatePatch {
    pub fn is_empty(&self) -> bool {
        self.title.is_none()
            && self.aliases.is_empty()
            && self.summary.is_none()
            && self.body_text.is_none()
            && self.body_format.is_none()
            && self.published_ms.is_none()
            && self.published_at.is_none()
            && self.source_url.is_none()
            && self.content_rating.is_none()
            && self.is_ai_generated.is_none()
            && self.authors.is_empty()
            && self.tags.is_empty()
            && self.ext.is_empty()
            && self.canonical_work_external_id.is_none()
    }
}

/// Deterministic BLAKE3 digest identifying a candidate's exact evidence payload.
pub fn compute_candidate_digest(
    source_kind: &str,
    source_id: &str,
    canonical_external_id: Option<&str>,
    patch: &EnrichmentCandidatePatch,
) -> Result<String> {
    let payload = serde_json::to_vec(&(
        "trove:enrich:candidate:v1",
        source_kind,
        source_id,
        canonical_external_id,
        patch,
    ))
    .map_err(|_| Error::Schema)?;
    Ok(blake3::hash(&payload).to_hex().to_string())
}

/// Lookup key derived during offline `scan` and persisted on `trove_enrich_target`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedLookupKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_provider: Option<String>,
    /// When set, this key belongs to an account-scoped canonical Work and MUST
    /// ONLY be queried under an authenticated `AuthScopeKey::Account` matching this
    /// exact `account_id` (never anonymously or under another account!).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_account_scope: Option<String>,
    pub origin: String,
    pub key: MetadataLookupKey,
}

/// Declarative provider ordering, field-level tie-breaking priorities, auth defaults,
/// and fetch-cache TTL policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldRoutingPolicy {
    /// Preferred provider query order (provider IDs or canonical slugs).
    #[serde(default)]
    pub provider_order: Vec<String>,
    /// Optional per-field source priority overrides (`field_path -> (source_id -> priority)`).
    #[serde(default)]
    pub field_priorities: BTreeMap<String, BTreeMap<String, u16>>,
    /// Whether anonymous providers may be queried when no account binding is provided.
    #[serde(default = "default_true")]
    pub allow_anonymous: bool,
    /// Default auth scope when a provider is not explicitly overridden in `FetchRequest`.
    #[serde(default = "default_auth_scope")]
    pub default_auth_scope: AuthScopeKey,
    /// Cache TTL for `Verified` / `Conflict` entries (default: 7 days).
    #[serde(default = "default_verified_ttl_ms")]
    pub verified_ttl_ms: i64,
    /// Negative-cache TTL for `Unavailable` entries (default: 24 hours).
    #[serde(default = "default_negative_ttl_ms")]
    pub negative_ttl_ms: i64,
    /// Fallback cooldown for `Retryable` entries without `retry_after_ms` (default: 5 min).
    #[serde(default = "default_retry_cooldown_ms")]
    pub retry_cooldown_ms: i64,
}

fn default_true() -> bool {
    true
}
fn default_auth_scope() -> AuthScopeKey {
    AuthScopeKey::Anonymous
}
fn default_verified_ttl_ms() -> i64 {
    7 * 24 * 60 * 60 * 1000
}
fn default_negative_ttl_ms() -> i64 {
    24 * 60 * 60 * 1000
}
fn default_retry_cooldown_ms() -> i64 {
    5 * 60 * 1000
}

impl Default for FieldRoutingPolicy {
    fn default() -> Self {
        Self {
            provider_order: Vec::new(),
            field_priorities: BTreeMap::new(),
            allow_anonymous: true,
            default_auth_scope: AuthScopeKey::Anonymous,
            verified_ttl_ms: default_verified_ttl_ms(),
            negative_ttl_ms: default_negative_ttl_ms(),
            retry_cooldown_ms: default_retry_cooldown_ms(),
        }
    }
}

impl FieldRoutingPolicy {
    pub fn field_priority(&self, field_path: &str, source_id: &str) -> u16 {
        self.field_priorities
            .get(field_path)
            .and_then(|map| map.get(source_id))
            .copied()
            .unwrap_or(100)
    }
}

/// Minimum candidate recommendation accepted automatically during `preview`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcceptThreshold {
    #[default]
    Strong,
    Medium,
}

/// Input for Stage 1 (`EnrichmentEngine::scan`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScanRequest {
    /// Optional explicit list of `trove:work` item IDs to scan (scans all works if empty).
    #[serde(default)]
    pub work_ids: Vec<String>,
    /// Optional filter restricting scanned works to specific `trove:source_provider` slugs.
    #[serde(default)]
    pub source_providers: Vec<String>,
    /// Optional maximum number of works to scan in this invocation.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Record run mode as `pure_meta_only`.
    #[serde(default)]
    pub pure_meta_only: bool,
    /// Optional existing `run_id` to resume scanning from its persisted cursor.
    #[serde(default)]
    pub resume_run_id: Option<String>,
    /// When `true`, skip reading attached companion sidecar files.
    #[serde(default)]
    pub skip_sidecars: bool,
    /// When `true`, skip inspecting embedded sidecars inside ZIP/CBZ archives.
    #[serde(default)]
    pub skip_archives: bool,
}

/// Structured output of Stage 1 (`scan`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanReport {
    pub run_id: String,
    pub scanned_works: usize,
    pub sidecar_candidates: usize,
    pub archive_sidecar_candidates: usize,
    pub derived_keys_total: usize,
    pub skipped_tampered_sidecars: usize,
    pub cancelled: bool,
}

/// Input for Stage 2 (`EnrichmentEngine::fetch`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FetchRequest {
    pub run_id: String,
    /// Optional subset of provider IDs/slugs to query (queries all eligible if empty).
    #[serde(default)]
    pub providers: Vec<String>,
    /// Optional explicit field list (`[]` = all fields / `"*"`).
    #[serde(default)]
    pub requested_fields: Vec<String>,
    /// Per-provider explicit `AuthScopeKey` overrides (e.g. account-scoped lookups).
    #[serde(default)]
    pub auth_scopes: BTreeMap<String, AuthScopeKey>,
    /// Maximum candidates requested per query (`1..=8`, default `4`).
    #[serde(default = "default_max_candidates")]
    pub max_candidates: u32,
    /// Optional per-call response byte cap (`16 KiB..=448 KiB`, default `384 KiB`).
    #[serde(default)]
    pub max_response_bytes: Option<u32>,
    /// Skip lower-tier lookups when an `Official` verified candidate already settles
    /// all requested scalar fields.
    #[serde(default = "default_true")]
    pub short_circuit_settled_scalars: bool,
    /// Resume from persisted `cursor_json` after cancellation.
    #[serde(default)]
    pub resume: bool,
    /// Optional cap on cache-miss backend queries dispatched in this invocation.
    #[serde(default)]
    pub max_queries: Option<usize>,
}

fn default_max_candidates() -> u32 {
    4
}

/// Structured output of Stage 2 (`fetch`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchReport {
    pub run_id: String,
    pub targets_processed: usize,
    pub cache_hits: usize,
    pub cache_misses: usize,
    pub negative_cache_hits: usize,
    pub short_circuited_targets: usize,
    pub backend_calls: usize,
    pub continuations: usize,
    pub verified_entries: usize,
    pub retryable_entries: usize,
    pub unavailable_entries: usize,
    pub conflict_entries: usize,
    pub candidates_stored: usize,
    pub cancelled: bool,
}

/// Input for Stage 3 (`EnrichmentEngine::preview`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PreviewRequest {
    pub run_id: String,
    #[serde(default)]
    pub accept_threshold: AcceptThreshold,
    #[serde(default)]
    pub pure_meta_only: bool,
    /// Optional explicit active `auth_scope` per provider; when omitted, `preview`
    /// uses the exact `active_auth_scopes_json` recorded by the run's latest `fetch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_auth_scopes: Option<BTreeMap<String, AuthScopeKey>>,
}

/// Planned promotion proposal persisted in `trove_enrich_decision.proposed_value_json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromotionProposal {
    pub provider_id: String,
    pub target_work_external_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_scope: Option<String>,
    pub confidence_bps: u16,
}

/// Pure-metadata Lane A work preview summary (`Scope::Unchanged`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviewLaneAItem {
    pub work_item_id: String,
    pub fields: Vec<String>,
}

/// View-visible Lane B work preview summary (`Scope::Partial`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviewLaneBItem {
    pub work_item_id: String,
    pub fields: Vec<String>,
}

/// Controlled promotion Lane B work preview summary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviewPromotionItem {
    pub work_item_id: String,
    pub target_provider: String,
    pub target_work_external_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_scope: Option<String>,
    pub confidence_bps: u16,
}

/// Conflict surfaced during `preview` requiring explicit resolution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PreviewConflict {
    ReverseIndexCollision {
        canonical_external_id: String,
        work_item_ids: Vec<String>,
    },
    UpstreamConflict {
        work_item_id: String,
        reason: String,
    },
}

/// Individual field decision in `PreviewReport`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviewDecisionItem {
    pub decision_id: String,
    pub work_item_id: String,
    pub field_path: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chosen_candidate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chosen_candidate_digest: Option<String>,
    pub proposed_value_json: String,
    pub base_value_json: String,
    pub decided_by: String,
}

/// Structured dry-run output of Stage 3 (`preview`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviewReport {
    pub run_id: String,
    pub lane_a_pure_meta: Vec<PreviewLaneAItem>,
    pub lane_b_view_fields: Vec<PreviewLaneBItem>,
    pub lane_b_promotions: Vec<PreviewPromotionItem>,
    pub locked_skipped_count: usize,
    pub owned_skipped_count: usize,
    pub manual_rejected_count: usize,
    pub conflicts: Vec<PreviewConflict>,
    pub cache_hits: usize,
    pub cache_misses: usize,
    pub negative_cache_hits: usize,
    pub decisions: Vec<PreviewDecisionItem>,
}

/// Manual decision resolution action (`apply | reject | skip`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManualResolution {
    Apply,
    Reject,
    Skip,
}

/// Explicit user override for one `(run_id, work_item_id, field_path)` decision.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolveDecisionRequest {
    pub run_id: String,
    pub work_item_id: String,
    pub field_path: String,
    pub resolution: ManualResolution,
    #[serde(default)]
    pub candidate_id: Option<String>,
}

/// Input for Stage 4 (`EnrichmentEngine::apply`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ApplyRequest {
    pub run_id: String,
    /// When `true`, commits ONLY Lane A pure metadata (`ext.*`, `summary`, `body`, `body_format`, `user_note`).
    #[serde(default)]
    pub pure_meta_only: bool,
    /// When `true`, recovers any `graph_committed` rows in `trove_enrich_apply_intent`
    /// and idempotently finishes pending `work_body` writes before proceeding.
    #[serde(default)]
    pub resume: bool,
    /// Optional explicit per-work `(source_artifact_id -> target_media_external_id)` maps
    /// required when promoting multi-artifact works.
    #[serde(default)]
    pub promotion_artifact_maps: BTreeMap<String, BTreeMap<String, String>>,
    /// Optional override for `ChangeSummaryBudgetLimits` (defaults to `180 IDs / 180 paths / 10 KiB`).
    #[serde(skip)]
    pub budget_limits: Option<ChangeSummaryBudgetLimits>,
    /// Deterministic test hook: stops immediately after recording `phase = "graph_committed"`
    /// in `trove_enrich_apply_intent` BEFORE writing `work_body` text, so `apply(resume=true)`
    /// crash recovery can be verified deterministically.
    #[serde(default)]
    pub simulate_crash_after_graph_commit: bool,
    /// Deterministic test hook: stops immediately AFTER `Library::apply` commits the
    /// graph batch while `trove_enrich_apply_intent` is still in `phase = "pending"`,
    /// exercising full `pending -> graph_committed -> body write -> completed` resume!
    #[serde(default)]
    pub simulate_crash_after_graph_apply_before_intent_update: bool,
}

/// Per-work outcome recorded during Stage 4 (`apply`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ApplyWorkOutcome {
    Applied {
        work_item_id: String,
        applied_fields: Vec<String>,
    },
    Promoted {
        source_work_id: String,
        canonical_work_id: String,
        metadata_applied_fields: Vec<String>,
    },
    SuppressedByDeletion {
        work_item_id: String,
    },
    Conflicted {
        work_item_id: String,
        reason: String,
    },
}

/// Structured output of Stage 4 (`apply`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyReport {
    pub run_id: String,
    pub lane_a_batches_committed: usize,
    pub lane_b_batches_committed: usize,
    pub applied_works: usize,
    pub promoted_works: usize,
    pub suppressed_promotions: usize,
    pub conflicted_works: usize,
    pub locked_fields_skipped: usize,
    pub resumed_intents_completed: usize,
    pub simulated_crash: bool,
    pub cancelled: bool,
    pub work_outcomes: Vec<ApplyWorkOutcome>,
}

/// Live run status snapshot for `EnrichStatus` RPC / CLI inspection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrichmentRunStatus {
    pub run_id: String,
    pub library_id: String,
    pub state: String,
    pub mode: String,
    pub scanned_count: i64,
    pub fetched_count: i64,
    pub cache_hit_count: i64,
    pub cache_miss_count: i64,
    pub negative_cache_hit_count: i64,
    pub candidate_count: i64,
    pub applied_count: i64,
    pub skipped_locked_count: i64,
    pub conflict_count: i64,
    pub pending_resume_intents: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Coordinator for the 4-stage resumable metadata enrichment workflow.
#[derive(Clone)]
pub struct EnrichmentEngine {
    pub store: EnrichmentStore,
    pub(crate) lookup_backend: Option<Arc<dyn MetadataLookupBackend>>,
    pub(crate) file_store: Option<FileStore>,
    pub(crate) routing_policy: FieldRoutingPolicy,
    pub(crate) promotion_policy: PromotionSourcePolicy,
    pub(crate) stop: CancellationToken,
}

impl EnrichmentEngine {
    pub fn new(store: EnrichmentStore) -> Self {
        Self {
            store,
            lookup_backend: None,
            file_store: None,
            routing_policy: FieldRoutingPolicy::default(),
            promotion_policy: PromotionSourcePolicy::standard(),
            stop: CancellationToken::new(),
        }
    }

    pub fn with_lookup_backend(mut self, backend: Arc<dyn MetadataLookupBackend>) -> Self {
        self.lookup_backend = Some(backend);
        self
    }

    pub fn with_file_store(mut self, file_store: FileStore) -> Self {
        self.file_store = Some(file_store);
        self
    }

    pub fn with_routing_policy(mut self, policy: FieldRoutingPolicy) -> Self {
        self.routing_policy = policy;
        self
    }

    pub fn with_promotion_policy(mut self, policy: PromotionSourcePolicy) -> Self {
        self.promotion_policy = policy;
        self
    }

    pub fn with_cancellation(mut self, stop: CancellationToken) -> Self {
        self.stop = stop;
        self
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Inspect current run progress and any `graph_committed` intents awaiting `--resume`.
    pub async fn status(&self, run_id: &str) -> Result<EnrichmentRunStatus> {
        let run = self.store.require_run(run_id).await?;
        let pending_resume = self
            .store
            .list_apply_intents_by_phase(run_id, "graph_committed")
            .await?
            .len();
        Ok(EnrichmentRunStatus {
            run_id: run.run_id,
            library_id: run.library_id,
            state: run.state,
            mode: run.mode,
            scanned_count: run.scanned_count,
            fetched_count: run.fetched_count,
            cache_hit_count: run.cache_hit_count,
            cache_miss_count: run.cache_miss_count,
            negative_cache_hit_count: run.negative_cache_hit_count,
            candidate_count: run.candidate_count,
            applied_count: run.applied_count,
            skipped_locked_count: run.skipped_locked_count,
            conflict_count: run.conflict_count,
            pending_resume_intents: pending_resume,
            last_error: run.last_error,
            created_at_ms: run.created_at_ms,
            updated_at_ms: run.updated_at_ms,
        })
    }

    /// Request cooperative cancellation and mark the run as `cancelled` if not already terminal.
    pub async fn cancel(&self, run_id: &str) -> Result<EnrichmentRunStatus> {
        self.stop.cancel();
        let current = self.store.require_run(run_id).await?;
        if !matches!(current.state.as_str(), "completed" | "failed" | "cancelled") {
            self.store
                .update_run_state(run_id, "cancelled", None, None, &RunStatsDelta::default())
                .await?;
        }
        self.status(run_id).await
    }
}
