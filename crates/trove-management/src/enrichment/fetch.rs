//! Stage 2 (`fetch`): Cache-first metadata lookup completely outside any CRDT
//! write lock, with `auth_scope` + `covered_fields` isolation, scalar short-circuit,
//! byte-bounded `truncated`/`next_query_index` continuation, and live `weft-route`
//! plugin dispatch.

use super::{
    DerivedLookupKey, EnrichmentAuthor, EnrichmentCandidatePatch, EnrichmentEngine, EnrichmentTag,
    FetchReport, FetchRequest, compute_candidate_digest,
    fixture::canonical_lookup_key_string,
    store::{
        AuthScopeKey, FetchCacheWrite, RunStatsDelta, normalize_covered_fields, parse_source_tier,
        source_tier_rank,
    },
};
use crate::{Error, Management, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use trove_core::library::catalog::{facts, identity};
use trove_integration_protocol::{
    AnonymousBinding, Capability, CapabilitySpec, DEFAULT_METADATA_RESPONSE_BYTES,
    ExecutionBinding, MAX_METADATA_BATCH_SIZE, MAX_METADATA_CANDIDATES,
    MAX_METADATA_RESPONSE_BYTES, MIN_METADATA_RESPONSE_BYTES, MetadataCandidate,
    MetadataLookupAuthMode, MetadataLookupKey, MetadataLookupKeyKind, MetadataLookupQuery,
    MetadataLookupRequest, MetadataLookupResponse, MetadataLookupStatus, MetadataSourceTier,
};
use trove_integration_sdk::Client;
use weft_plugin_host::Attempt;
use weft_route::{AcquireRoute, RouteSelection};

/// Metadata lookup capability descriptor exposed by a backend provider.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataLookupProviderInfo {
    pub provider_id: String,
    pub capability_version: u32,
    pub rule_version: String,
    pub auth_mode: MetadataLookupAuthMode,
    pub key_kinds: Vec<MetadataLookupKeyKind>,
    pub max_batch_size: u32,
    #[serde(default)]
    pub url_patterns: Vec<String>,
}

/// One batched lookup request dispatched to a [`MetadataLookupBackend`].
#[derive(Clone, Debug)]
pub struct MetadataLookupInvocation {
    pub workspace_id: String,
    pub provider_id: String,
    pub auth_scope: AuthScopeKey,
    pub queries: Vec<MetadataLookupQuery>,
    pub max_response_bytes: u32,
}

/// Object-safe lookup backend implemented by both [`PluginMetadataLookup`] (live
/// host plugins + `weft-route`) and [`super::FixtureMetadataLookup`] (offline CI/E2E).
pub trait MetadataLookupBackend: Send + Sync {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>>;

    fn lookup_metadata(
        &self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = Result<MetadataLookupResponse>> + Send + '_>>;
}

/// Live out-of-process plugin adapter executing `trove.integration.v1`
/// `LookupMetadata` calls over `weft-plugin-host` with a mandatory live
/// `weft_route::RoutePermit`.
pub struct PluginMetadataLookup {
    management: Arc<Management>,
    route_selection: RouteSelection,
    call_timeout: Duration,
}

impl PluginMetadataLookup {
    pub fn new(
        management: Arc<Management>,
        route_selection: RouteSelection,
        call_timeout: Duration,
    ) -> Self {
        Self {
            management,
            route_selection,
            call_timeout,
        }
    }

    async fn attach_client(&self, provider_id: &str) -> Result<Client> {
        let handle = self.management.healthy_plugin_handle(provider_id).await?;
        let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1)?;
        Client::attach(handle, &attempt, self.call_timeout)
            .await
            .map_err(Error::from)
    }
}

impl MetadataLookupBackend for PluginMetadataLookup {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>> {
        Box::pin(async move {
            let ids = self.management.registered_plugin_ids().await;
            let mut out = Vec::new();
            for plugin_id in ids {
                let Ok(client) = self.attach_client(&plugin_id).await else {
                    continue;
                };
                if let Ok(CapabilitySpec::MetadataLookup {
                    version,
                    key_kinds,
                    max_batch_size,
                    url_patterns,
                    auth_mode,
                    rule_version,
                    ..
                }) = client.descriptor().capability(Capability::MetadataLookup)
                {
                    out.push(MetadataLookupProviderInfo {
                        provider_id: plugin_id,
                        capability_version: *version,
                        rule_version: rule_version.clone(),
                        auth_mode: *auth_mode,
                        key_kinds: key_kinds.clone(),
                        max_batch_size: *max_batch_size,
                        url_patterns: url_patterns.clone(),
                    });
                }
            }
            Ok(out)
        })
    }

    fn lookup_metadata(
        &self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = Result<MetadataLookupResponse>> + Send + '_>> {
        Box::pin(async move {
            let routes = self
                .management
                .routes
                .as_ref()
                .ok_or(Error::Invalid("route runtime is not attached"))?;
            let client = self.attach_client(&invocation.provider_id).await?;
            let CapabilitySpec::MetadataLookup {
                version, auth_mode, ..
            } = client
                .descriptor()
                .capability(Capability::MetadataLookup)
                .map_err(Error::from)?
            else {
                return Err(Error::Invalid("provider lacks metadata_lookup capability"));
            };

            let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1)?;
            let route_stop = CancellationToken::new();
            let permit = routes
                .acquire(
                    AcquireRoute {
                        plugin_id: invocation.provider_id.clone(),
                        request_id: attempt.invocation().request_id,
                        attempt: attempt.invocation().attempt,
                        selection: self.route_selection.clone(),
                    },
                    route_stop,
                )
                .await?;

            let call_res = async {
                let (binding, context) = match &invocation.auth_scope {
                    AuthScopeKey::Anonymous => {
                        if *auth_mode == MetadataLookupAuthMode::RequiredAccount {
                            return Err(Error::Invalid(
                                "provider requires authenticated account binding",
                            ));
                        }
                        let (context, route_digest) =
                            trove_integration_sdk::encode_anonymous_route_context(permit.lease())
                                .map_err(Error::from)?;
                        (
                            ExecutionBinding::Anonymous(AnonymousBinding {
                                workspace_id: invocation.workspace_id.clone(),
                                route_digest,
                                capability_version: *version,
                            }),
                            context,
                        )
                    }
                    AuthScopeKey::Account { .. } => {
                        return Err(Error::Invalid(
                            "authenticated plugin metadata lookup requires frozen account execution binding",
                        ));
                    }
                };
                let request = MetadataLookupRequest {
                    binding,
                    queries: invocation.queries,
                    max_response_bytes: invocation
                        .max_response_bytes
                        .clamp(MIN_METADATA_RESPONSE_BYTES, MAX_METADATA_RESPONSE_BYTES),
                };
                client
                    .lookup_metadata(&attempt, &permit, request, context, self.call_timeout)
                    .await
                    .map_err(Error::from)
            }
            .await;

            let release = permit.release().await.map_err(Error::from);
            Error::combine(call_res, release)
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FetchCursor {
    after_work_id: String,
}

struct PendingBatchItem {
    target_id: String,
    work_item_id: String,
    query: MetadataLookupQuery,
    canonical_key: String,
    covered_fields: Vec<String>,
}

impl EnrichmentEngine {
    /// Stage 2: Cache-first metadata fetch (completely outside CRDT write lock).
    ///
    /// Checks `trove_enrich_fetch_cache` with strict `auth_scope` + `covered_fields`
    /// superset enforcement, short-circuits scalars already settled by higher-tier
    /// verified candidates, batches misses (`<= provider.max_batch_size`), loops
    /// automatically through `truncated` / `next_query_index` continuations, and
    /// writes 4-state cache records (`Verified | Retryable | Unavailable | Conflict`).
    pub async fn fetch(&self, request: FetchRequest) -> Result<FetchReport> {
        let run = self.store.require_run(&request.run_id).await?;
        let backend = self
            .lookup_backend
            .as_ref()
            .ok_or(Error::Invalid("no metadata lookup backend configured"))?;

        let all_providers = backend.list_providers().await?;
        let providers = filter_and_order_providers(
            all_providers,
            &request.providers,
            &self.routing_policy.provider_order,
        );

        let resume_after = if request.resume {
            run.cursor_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<FetchCursor>(raw).ok())
                .map(|c| c.after_work_id)
                .unwrap_or_default()
        } else {
            String::new()
        };

        let targets = self.store.list_targets(&request.run_id).await?;
        let requested_fields = request.requested_fields.clone();
        let covered_fields = normalize_covered_fields(&requested_fields);
        let max_candidates = request
            .max_candidates
            .clamp(1, MAX_METADATA_CANDIDATES);
        let max_response_bytes = request
            .max_response_bytes
            .unwrap_or(DEFAULT_METADATA_RESPONSE_BYTES)
            .clamp(MIN_METADATA_RESPONSE_BYTES, MAX_METADATA_RESPONSE_BYTES);

        let mut report = FetchReport {
            run_id: request.run_id.clone(),
            ..Default::default()
        };

        // Group cache misses by `(provider_id, auth_scope_str)` so each batch shares
        // a uniform provider capability and auth scope boundary.
        let mut pending_batches: BTreeMap<(String, String), (MetadataLookupProviderInfo, AuthScopeKey, Vec<PendingBatchItem>)> =
            BTreeMap::new();
        let mut touched_works = BTreeSet::new();

        for target in &targets {
            if !resume_after.is_empty() && target.work_item_id.as_str() <= resume_after.as_str() {
                continue;
            }
            if self.stop.is_cancelled() {
                report.cancelled = true;
                break;
            }

            let derived_keys: Vec<DerivedLookupKey> =
                serde_json::from_str(&target.derived_keys_json).map_err(|_| Error::Schema)?;
            if derived_keys.is_empty() {
                continue;
            }

            // Scalar short-circuit: if existing verified candidates for this work already
            // include an `Official` tier candidate settling all requested scalar fields,
            // skip redundant lower-tier lookups.
            if request.short_circuit_settled_scalars
                && self
                    .scalars_settled_by_official(&request.run_id, &target.work_item_id, &requested_fields)
                    .await?
            {
                report.short_circuited_targets += 1;
                continue;
            }

            let mut target_had_query = false;
            for provider in &providers {
                let Some(auth_scope) = resolve_provider_auth_scope(
                    provider,
                    &request.auth_scopes,
                    &self.routing_policy.default_auth_scope,
                    self.routing_policy.allow_anonymous,
                ) else {
                    continue;
                };
                let auth_scope_str = auth_scope.canonical_string()?;

                // Select the best matching derived key(s) supported by this provider.
                let matched_keys = select_keys_for_provider(&derived_keys, provider);
                for key in matched_keys {
                    target_had_query = true;
                    let canonical_key = canonical_lookup_key_string(&key)?;

                    if let Some(hit) = self
                        .store
                        .lookup_fetch_cache(
                            &provider.provider_id,
                            provider.capability_version,
                            &provider.rule_version,
                            &auth_scope,
                            &canonical_key,
                            &requested_fields,
                        )
                        .await?
                    {
                        match hit.status {
                            MetadataLookupStatus::Verified => {
                                report.cache_hits += 1;
                                let inserted = self
                                    .persist_lookup_candidates(
                                        &request.run_id,
                                        &target.target_id,
                                        &target.work_item_id,
                                        &provider.provider_id,
                                        &auth_scope,
                                        &hit.candidates,
                                    )
                                    .await?;
                                report.candidates_stored += inserted;
                                touched_works.insert(target.work_item_id.clone());
                            }
                            MetadataLookupStatus::Unavailable | MetadataLookupStatus::Retryable => {
                                report.negative_cache_hits += 1;
                            }
                            MetadataLookupStatus::Conflict => {
                                report.cache_hits += 1;
                                self.store
                                    .set_target_status(
                                        &request.run_id,
                                        &target.work_item_id,
                                        "conflict_pending",
                                    )
                                    .await?;
                            }
                        }
                        continue;
                    }

                    report.cache_misses += 1;
                    let batch_key = (provider.provider_id.clone(), auth_scope_str.clone());
                    let (_, _, items) = pending_batches.entry(batch_key).or_insert_with(|| {
                        (provider.clone(), auth_scope.clone(), Vec::new())
                    });
                    let query_id = format!("q-{}", items.len());
                    items.push(PendingBatchItem {
                        target_id: target.target_id.clone(),
                        work_item_id: target.work_item_id.clone(),
                        query: MetadataLookupQuery {
                            query_id,
                            key,
                            requested_fields: requested_fields.clone(),
                            max_candidates,
                        },
                        canonical_key,
                        covered_fields: covered_fields.clone(),
                    });
                }
            }
            if target_had_query {
                report.targets_processed += 1;
            }
        }

        // Dispatch batched cache misses to `MetadataLookupBackend` with automatic
        // `truncated` / `next_query_index` continuation!
        let mut last_completed_work: Option<String> = None;
        for ((_provider_id, auth_scope_str), (provider, auth_scope, all_items)) in pending_batches {
            let max_batch = (provider.max_batch_size as usize).clamp(1, MAX_METADATA_BATCH_SIZE as usize);
            for chunk in all_items.chunks(max_batch) {
                let mut offset = 0usize;
                while offset < chunk.len() {
                    if self.stop.is_cancelled() {
                        report.cancelled = true;
                        break;
                    }
                    let slice = &chunk[offset..];
                    let queries: Vec<MetadataLookupQuery> =
                        slice.iter().map(|item| item.query.clone()).collect();
                    let response = backend
                        .lookup_metadata(MetadataLookupInvocation {
                            workspace_id: run.library_id.clone(),
                            provider_id: provider.provider_id.clone(),
                            auth_scope: auth_scope.clone(),
                            queries,
                            max_response_bytes,
                        })
                        .await?;
                    report.backend_calls += 1;

                    let consumed = if response.truncated {
                        let next_idx = response
                            .next_query_index
                            .ok_or(Error::Evidence(
                                "truncated metadata response missing next_query_index",
                            ))? as usize;
                        if next_idx == 0
                            || next_idx != response.entries.len()
                            || next_idx >= slice.len()
                        {
                            return Err(Error::Evidence(
                                "invalid truncated metadata response boundary",
                            ));
                        }
                        report.continuations += 1;
                        next_idx
                    } else {
                        if response.entries.len() != slice.len() {
                            return Err(Error::Evidence(
                                "non-truncated metadata response entry count mismatch",
                            ));
                        }
                        slice.len()
                    };

                    let now = self.store.now_ms();
                    for (item, entry) in slice[..consumed].iter().zip(response.entries.iter()) {
                        if entry.query_id != item.query.query_id {
                            return Err(Error::Evidence("metadata response query_id mismatch"));
                        }
                        let (expires_at_ms, retry_after_abs) = match entry.status {
                            MetadataLookupStatus::Verified | MetadataLookupStatus::Conflict => {
                                (now.saturating_add(self.routing_policy.verified_ttl_ms), None)
                            }
                            MetadataLookupStatus::Unavailable => {
                                (now.saturating_add(self.routing_policy.negative_ttl_ms), None)
                            }
                            MetadataLookupStatus::Retryable => {
                                let delay = entry
                                    .retry_after_ms
                                    .map(|ms| i64::try_from(ms).unwrap_or(i64::MAX))
                                    .unwrap_or(self.routing_policy.retry_cooldown_ms);
                                let until = now.saturating_add(delay);
                                (until, Some(until))
                            }
                        };

                        self.store
                            .put_fetch_cache(FetchCacheWrite {
                                provider_id: provider.provider_id.clone(),
                                capability_version: provider.capability_version,
                                rule_version: provider.rule_version.clone(),
                                auth_scope: auth_scope_str.clone(),
                                canonical_key: item.canonical_key.clone(),
                                covered_fields: item.covered_fields.clone(),
                                status: entry.status,
                                candidates: entry.candidates.clone(),
                                fetched_at_ms: now,
                                expires_at_ms,
                                retry_after_ms: retry_after_abs,
                                diagnostic: entry.diagnostic.clone(),
                            })
                            .await?;

                        match entry.status {
                            MetadataLookupStatus::Verified => {
                                report.verified_entries += 1;
                                let inserted = self
                                    .persist_lookup_candidates(
                                        &request.run_id,
                                        &item.target_id,
                                        &item.work_item_id,
                                        &provider.provider_id,
                                        &auth_scope,
                                        &entry.candidates,
                                    )
                                    .await?;
                                report.candidates_stored += inserted;
                                touched_works.insert(item.work_item_id.clone());
                            }
                            MetadataLookupStatus::Retryable => {
                                report.retryable_entries += 1;
                            }
                            MetadataLookupStatus::Unavailable => {
                                report.unavailable_entries += 1;
                            }
                            MetadataLookupStatus::Conflict => {
                                report.conflict_entries += 1;
                                self.store
                                    .set_target_status(
                                        &request.run_id,
                                        &item.work_item_id,
                                        "conflict_pending",
                                    )
                                    .await?;
                            }
                        }
                        last_completed_work = Some(item.work_item_id.clone());
                    }

                    offset += consumed;
                }
                if report.cancelled {
                    break;
                }
            }
            if report.cancelled {
                break;
            }
        }

        for work_id in &touched_works {
            if let Some(target) = self.store.get_target(&request.run_id, work_id).await?
                && target.status == "scanned"
            {
                self.store
                    .set_target_status(&request.run_id, work_id, "fetched")
                    .await?;
            }
        }

        let next_state = if report.cancelled {
            "cancelled"
        } else {
            "fetched"
        };
        let next_cursor = if report.cancelled {
            last_completed_work.map(|id| {
                serde_json::to_string(&FetchCursor { after_work_id: id }).unwrap_or_default()
            })
        } else {
            None
        };
        self.store
            .update_run_state(
                &request.run_id,
                next_state,
                Some(next_cursor),
                None,
                &RunStatsDelta {
                    fetched_count: report.targets_processed as i64,
                    cache_hit_count: report.cache_hits as i64,
                    cache_miss_count: report.cache_misses as i64,
                    negative_cache_hit_count: report.negative_cache_hits as i64,
                    candidate_count: report.candidates_stored as i64,
                    ..Default::default()
                },
            )
            .await?;

        Ok(report)
    }

    async fn scalars_settled_by_official(
        &self,
        run_id: &str,
        work_item_id: &str,
        requested_fields: &[String],
    ) -> Result<bool> {
        let existing = self.store.list_candidates_for_work(run_id, work_item_id).await?;
        let mut official_fields = BTreeSet::new();
        for cand in existing {
            let tier = parse_source_tier(&cand.source_tier)?;
            if source_tier_rank(tier) < source_tier_rank(MetadataSourceTier::Official) {
                continue;
            }
            let Ok(patch) = serde_json::from_str::<EnrichmentCandidatePatch>(&cand.patch_json) else {
                continue;
            };
            if patch.title.is_some() {
                official_fields.insert("title");
            }
            if patch.summary.is_some() {
                official_fields.insert("summary");
            }
            if patch.body_text.is_some() {
                official_fields.insert("body");
                official_fields.insert("body_text");
            }
            if patch.published_ms.is_some() || patch.published_at.is_some() {
                official_fields.insert("published_at");
                official_fields.insert("published_ms");
            }
            if patch.source_url.is_some() {
                official_fields.insert("source_url");
            }
        }
        if official_fields.is_empty() {
            return Ok(false);
        }
        if requested_fields.is_empty() {
            return Ok(false);
        }
        // Only short-circuit when EVERY requested field is a scalar already settled by Official.
        const SCALAR_FIELDS: &[&str] = &[
            "title",
            "summary",
            "body",
            "body_text",
            "published_at",
            "published_ms",
            "source_url",
        ];
        Ok(requested_fields.iter().all(|f| {
            SCALAR_FIELDS.contains(&f.as_str()) && official_fields.contains(f.as_str())
        }))
    }

    async fn persist_lookup_candidates(
        &self,
        run_id: &str,
        target_id: &str,
        work_item_id: &str,
        provider_id: &str,
        auth_scope: &AuthScopeKey,
        candidates: &[MetadataCandidate],
    ) -> Result<usize> {
        let canonical_provider = identity::canonical_publication_provider(provider_id)
            .unwrap_or_else(|_| provider_id.to_owned());
        let account_scope = match auth_scope {
            AuthScopeKey::Anonymous => None,
            AuthScopeKey::Account { account_id, .. } => Some(account_id.clone()),
        };

        let mut inserted = 0usize;
        for cand in candidates {
            let patch = convert_and_validate_candidate(cand, &canonical_provider, account_scope.clone())?;
            let canonical_ext = format!("{}::{}", canonical_provider, cand.canonical_external_id);
            let source_id = format!("provider:{canonical_provider}");
            let matched_kind = matched_key_kind_str(cand.matched_key);
            let digest = compute_candidate_digest(
                "provider_lookup",
                &source_id,
                Some(&canonical_ext),
                &patch,
            )?;
            let patch_json = serde_json::to_string(&patch).map_err(|_| Error::Schema)?;
            let distance_bps = 10_000u16.saturating_sub(cand.confidence_bps.min(10_000));
            let rec = if cand.confidence_bps >= 8_500 {
                "strong"
            } else if cand.confidence_bps >= 6_500 {
                "medium"
            } else if cand.confidence_bps >= 4_000 {
                "low"
            } else {
                "none"
            };
            self.store
                .insert_candidate(
                    run_id,
                    target_id,
                    work_item_id,
                    "provider_lookup",
                    &source_id,
                    cand.source_tier,
                    matched_kind,
                    Some(&canonical_ext),
                    distance_bps,
                    cand.confidence_bps.min(10_000),
                    rec,
                    "{}",
                    &patch_json,
                    &digest,
                )
                .await?;
            inserted += 1;
        }
        Ok(inserted)
    }
}

fn convert_and_validate_candidate(
    cand: &MetadataCandidate,
    canonical_provider: &str,
    account_scope: Option<String>,
) -> Result<EnrichmentCandidatePatch> {
    let m = &cand.metadata;
    if let Some(title) = &m.title {
        facts::validate_public_text(title, "candidate title")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    for alias in &m.aliases {
        facts::validate_public_text(alias, "candidate alias")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(summary) = &m.summary {
        facts::validate_public_text(summary, "candidate summary")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(body) = &m.body_text {
        facts::validate_public_text(body, "candidate body_text")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(fmt) = &m.body_format {
        facts::validate_body_format(fmt).map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(url) = &m.source_url {
        facts::validate_public_url(url, "candidate source_url")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    let mut ext = serde_json::Map::new();
    if let Some(Value::Object(map)) = &m.ext {
        for (k, v) in map {
            ext.insert(k.clone(), v.clone());
        }
    }
    if let Some(rating) = &m.content_rating {
        facts::validate_public_text(rating, "candidate content_rating")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        ext.insert("content_rating".into(), Value::String(rating.clone()));
    }
    if let Some(is_ai) = m.is_ai_generated {
        ext.insert("is_ai_generated".into(), Value::Bool(is_ai));
    }
    if !ext.is_empty() {
        facts::validate_ext(&ext).map_err(|e| Error::Catalog(Arc::new(e)))?;
    }

    let mut authors = Vec::with_capacity(m.authors.len());
    for author in &m.authors {
        facts::validate_public_text(&author.display_name, "candidate author name")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        facts::validate_public_text(&author.role, "candidate author role")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        if let Some(url) = &author.source_url {
            facts::validate_public_url(url, "candidate author source_url")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        authors.push(EnrichmentAuthor {
            external_id: author.external_id.clone(),
            display_name: author.display_name.clone(),
            role: author.role.clone(),
            aliases: author.aliases.clone(),
            source_url: author.source_url.clone(),
        });
    }

    let mut tags = Vec::with_capacity(m.tags.len());
    for tag in &m.tags {
        facts::validate_public_text(&tag.key, "candidate tag key")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        if let Some(ns) = &tag.namespace {
            facts::validate_public_text(ns, "candidate tag namespace")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        let mut aliases = tag.aliases.clone();
        if let Some(tr) = &tag.translated_name
            && !aliases.contains(tr)
        {
            facts::validate_public_text(tr, "candidate tag translated_name")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
            aliases.push(tr.clone());
        }
        tags.push(EnrichmentTag {
            namespace: tag.namespace.clone(),
            key: tag.key.clone(),
            display_name: tag.display_name.clone(),
            aliases,
        });
    }

    Ok(EnrichmentCandidatePatch {
        provider_id: Some(canonical_provider.to_owned()),
        canonical_work_external_id: Some(cand.canonical_external_id.clone()),
        account_scope,
        title: m.title.clone(),
        aliases: m.aliases.clone(),
        summary: m.summary.clone(),
        body_text: m.body_text.clone(),
        body_format: m.body_format.clone(),
        published_ms: m.published_ms,
        published_at: m.published_day.clone(),
        source_url: m.source_url.clone(),
        content_rating: m.content_rating.clone(),
        is_ai_generated: m.is_ai_generated,
        authors,
        tags,
        ext,
        field_confidence_bps: cand.field_confidence_bps.clone(),
    })
}

fn filter_and_order_providers(
    providers: Vec<MetadataLookupProviderInfo>,
    requested: &[String],
    policy_order: &[String],
) -> Vec<MetadataLookupProviderInfo> {
    let filter: BTreeSet<&str> = requested.iter().map(String::as_str).collect();
    let mut filtered: Vec<MetadataLookupProviderInfo> = providers
        .into_iter()
        .filter(|p| {
            filter.is_empty()
                || filter.contains(p.provider_id.as_str())
                || identity::canonical_provider_slug(&p.provider_id)
                    .ok()
                    .is_some_and(|slug| filter.contains(slug.as_str()))
        })
        .collect();
    filtered.sort_by(|a, b| {
        let pos_a = policy_order
            .iter()
            .position(|id| identity::providers_equivalent(id, &a.provider_id))
            .unwrap_or(usize::MAX);
        let pos_b = policy_order
            .iter()
            .position(|id| identity::providers_equivalent(id, &b.provider_id))
            .unwrap_or(usize::MAX);
        pos_a
            .cmp(&pos_b)
            .then_with(|| a.provider_id.cmp(&b.provider_id))
    });
    filtered
}

fn resolve_provider_auth_scope(
    provider: &MetadataLookupProviderInfo,
    explicit: &BTreeMap<String, AuthScopeKey>,
    default_scope: &AuthScopeKey,
    allow_anonymous: bool,
) -> Option<AuthScopeKey> {
    let configured = explicit.get(&provider.provider_id).or_else(|| {
        identity::canonical_provider_slug(&provider.provider_id)
            .ok()
            .and_then(|slug| explicit.get(&slug))
    });
    match provider.auth_mode {
        MetadataLookupAuthMode::Anonymous => allow_anonymous.then_some(AuthScopeKey::Anonymous),
        MetadataLookupAuthMode::RequiredAccount => match configured.unwrap_or(default_scope) {
            scope @ AuthScopeKey::Account { .. } => Some(scope.clone()),
            AuthScopeKey::Anonymous => None,
        },
        MetadataLookupAuthMode::OptionalAccount => match configured.unwrap_or(default_scope) {
            scope @ AuthScopeKey::Account { .. } => Some(scope.clone()),
            AuthScopeKey::Anonymous => allow_anonymous.then_some(AuthScopeKey::Anonymous),
        },
    }
}

fn select_keys_for_provider(
    derived_keys: &[DerivedLookupKey],
    provider: &MetadataLookupProviderInfo,
) -> Vec<MetadataLookupKey> {
    let mut out = Vec::new();
    for dk in derived_keys {
        if !provider.key_kinds.contains(&dk.key.kind()) {
            continue;
        }
        if let Some(target_prov) = dk.target_provider.as_deref()
            && !identity::providers_equivalent(target_prov, &provider.provider_id)
        {
            continue;
        }
        if let MetadataLookupKey::CanonicalExternalId { provider: kp, .. } = &dk.key
            && !identity::providers_equivalent(kp, &provider.provider_id)
        {
            continue;
        }
        if let MetadataLookupKey::Url { url } = &dk.key
            && !provider.url_patterns.is_empty()
            && !url_matches_any_pattern(url, &provider.url_patterns)
        {
            continue;
        }
        out.push(dk.key.clone());
    }
    out
}

fn url_matches_any_pattern(url: &str, patterns: &[String]) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    let full_lower = url.to_ascii_lowercase();
    patterns.iter().any(|pat| {
        let p = pat.trim().to_ascii_lowercase();
        if p.is_empty() || p == "*" {
            return true;
        }
        if let Some(host_pat) = p.strip_prefix("host:") {
            host == host_pat || host.ends_with(&format!(".{host_pat}"))
        } else if let Some(prefix) = p.strip_suffix('*') {
            full_lower.starts_with(prefix) || host.starts_with(prefix)
        } else {
            host == p || host.ends_with(&format!(".{p}")) || full_lower.contains(&p)
        }
    })
}

fn matched_key_kind_str(kind: MetadataLookupKeyKind) -> &'static str {
    match kind {
        MetadataLookupKeyKind::CanonicalExternalId => "canonical_external_id",
        MetadataLookupKeyKind::Url => "url",
        MetadataLookupKeyKind::ContentHash => "content_hash",
        MetadataLookupKeyKind::ReleaseCode => "release_code",
        MetadataLookupKeyKind::TitleHints => "title_hints",
    }
}
