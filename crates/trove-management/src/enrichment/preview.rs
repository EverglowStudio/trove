//! Stage 3 (`preview`): Deterministic Beets-style scoring, $O(\log N)$
//! reverse-index collision detection, scalar vs collection settlement respecting
//! CRDT `trove:locked_fields` + `trove_enrich_field_owner` + manual rejection memory,
//! and structured dry-run reporting separating Lane A (pure meta) vs Lane B (view/promotion).

use super::{
    AcceptThreshold, EnrichmentAuthor, EnrichmentCandidatePatch, EnrichmentEngine, EnrichmentTag,
    ManualResolution, PreviewConflict, PreviewDecisionItem, PreviewLaneAItem, PreviewLaneBItem,
    PreviewPromotionItem, PreviewReport, PreviewRequest, PromotionProposal, ResolveDecisionRequest,
    entities::candidate,
    fetch::{
        candidate_matches_active_auth_scope, canonical_provider_scope_key,
        validate_auth_scope_for_library,
    },
    scan::year_from_epoch_ms,
    scoring::{
        CandidateScoringInput, DistanceScore, Recommendation, WorkScoringContext,
        apply_dual_threshold_gate, score_candidate,
    },
    store::{RunStatsDelta, parse_source_tier, source_tier_rank},
};
use crate::{Error, Result};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemFilter, ItemQuery, ItemQueryScope, Library,
    catalog::{
        ARTIFACT_TYPE, AUTHORED_RELATION, WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, facts,
        identity,
    },
};
use trove_integration_protocol::MetadataSourceTier;

fn catalog_err(err: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(err))
}

#[derive(Clone)]
struct DecodedCandidate {
    row: candidate::Model,
    tier: MetadataSourceTier,
    patch: EnrichmentCandidatePatch,
    score: DistanceScore,
}

impl EnrichmentEngine {
    /// Stage 3: Score candidates, run reverse-index collision detection, settle
    /// scalar & collection fields against CRDT `trove:locked_fields` and
    /// `trove_enrich_field_owner`, and return a structured dry-run [`PreviewReport`].
    pub async fn preview(
        &self,
        library: &Library,
        request: PreviewRequest,
    ) -> Result<PreviewReport> {
        self.preview_inner(library, request, true).await
    }

    /// Read-only preview evaluation (used by `EnrichApply --dry-run`): computes the
    /// exact same scoring, collision detection, and field settlement report without
    /// mutating `EnrichmentStore` rows or advancing `preview_generation`.
    pub async fn preview_dry_run(
        &self,
        library: &Library,
        request: PreviewRequest,
    ) -> Result<PreviewReport> {
        self.preview_inner(library, request, false).await
    }

    /// Build a strictly read-only [`PreviewReport`] directly from the run's already
    /// persisted `preview_generation` decisions without mutating `EnrichmentStore`.
    pub async fn preview_persisted_snapshot(
        &self,
        run_id: &str,
        pure_meta_only: bool,
    ) -> Result<PreviewReport> {
        let run = self.store.require_run(run_id).await?;
        let targets = self.store.list_targets(run_id).await?;
        let rows = self
            .store
            .list_decisions_for_generation(run_id, run.preview_generation)
            .await?;

        let mut decisions_by_work: BTreeMap<String, Vec<super::entities::decision::Model>> =
            BTreeMap::new();
        for row in rows {
            decisions_by_work
                .entry(row.work_item_id.clone())
                .or_default()
                .push(row);
        }

        let mut reverse_collisions: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut upstream_conflicts: Vec<PreviewConflict> = Vec::new();
        let mut lane_a_pure_meta = Vec::new();
        let mut lane_b_view_fields = Vec::new();
        let mut lane_b_promotions = Vec::new();
        let mut all_decisions = Vec::new();
        let mut locked_skipped_count = 0usize;
        let mut owned_skipped_count = 0usize;
        let mut manual_rejected_count = 0usize;

        for target in &targets {
            let work_id = &target.work_item_id;
            let work_rows = decisions_by_work.remove(work_id).unwrap_or_default();
            let mut has_reverse_collision = false;
            let mut work_lane_a_fields = Vec::new();
            let mut work_lane_b_fields = Vec::new();

            for row in work_rows {
                if row.field_path == "promote" && row.action == "conflict_pending" {
                    if let Ok(canon_ids) =
                        serde_json::from_str::<Vec<String>>(&row.proposed_value_json)
                    {
                        for canon_id in canon_ids {
                            reverse_collisions
                                .entry(canon_id)
                                .or_default()
                                .insert(work_id.clone());
                        }
                        has_reverse_collision = true;
                    }
                    all_decisions.push(decision_item_from_row(row));
                    continue;
                }

                let is_lane_a = is_lane_a_field(&row.field_path);
                if pure_meta_only && !is_lane_a {
                    continue;
                }

                match row.action.as_str() {
                    "auto_apply" | "manual_apply" => {
                        if row.field_path == "promote" {
                            if let Ok(proposal) =
                                serde_json::from_str::<PromotionProposal>(&row.proposed_value_json)
                            {
                                lane_b_promotions.push(PreviewPromotionItem {
                                    work_item_id: work_id.clone(),
                                    target_provider: proposal.provider_id,
                                    target_work_external_id: proposal.target_work_external_id,
                                    account_scope: proposal.account_scope,
                                    confidence_bps: proposal.confidence_bps,
                                });
                            }
                        } else if is_lane_a {
                            work_lane_a_fields.push(row.field_path.clone());
                        } else {
                            work_lane_b_fields.push(row.field_path.clone());
                        }
                    }
                    "skip_locked" => locked_skipped_count += 1,
                    "skip_owned" => owned_skipped_count += 1,
                    "manual_reject" => manual_rejected_count += 1,
                    _ => {}
                }
                all_decisions.push(decision_item_from_row(row));
            }

            if target.status == "conflict_pending" && !has_reverse_collision {
                upstream_conflicts.push(PreviewConflict::UpstreamConflict {
                    work_item_id: work_id.clone(),
                    reason: "upstream provider returned conflicting candidates".into(),
                });
            }
            if !work_lane_a_fields.is_empty() {
                lane_a_pure_meta.push(PreviewLaneAItem {
                    work_item_id: work_id.clone(),
                    fields: work_lane_a_fields,
                });
            }
            if !work_lane_b_fields.is_empty() {
                lane_b_view_fields.push(PreviewLaneBItem {
                    work_item_id: work_id.clone(),
                    fields: work_lane_b_fields,
                });
            }
        }

        let mut conflicts: Vec<PreviewConflict> = reverse_collisions
            .into_iter()
            .map(
                |(canonical_external_id, work_ids)| PreviewConflict::ReverseIndexCollision {
                    canonical_external_id,
                    work_item_ids: work_ids.into_iter().collect(),
                },
            )
            .collect();
        conflicts.extend(upstream_conflicts);

        Ok(PreviewReport {
            run_id: run_id.to_owned(),
            lane_a_pure_meta,
            lane_b_view_fields,
            lane_b_promotions,
            locked_skipped_count,
            owned_skipped_count,
            manual_rejected_count,
            conflicts,
            cache_hits: run.cache_hit_count as usize,
            cache_misses: run.cache_miss_count as usize,
            negative_cache_hits: run.negative_cache_hit_count as usize,
            decisions: all_decisions,
        })
    }

    async fn preview_inner(
        &self,
        library: &Library,
        request: PreviewRequest,
        persist: bool,
    ) -> Result<PreviewReport> {
        let run = self.store.require_run(&request.run_id).await?;
        let active_auth_scopes: BTreeMap<String, String> =
            if let Some(explicit) = &request.active_auth_scopes {
                let mut map = BTreeMap::new();
                for (provider, scope) in explicit {
                    validate_auth_scope_for_library(scope, &run.library_id)?;
                    map.insert(
                        canonical_provider_scope_key(provider),
                        scope.canonical_string()?,
                    );
                }
                if persist {
                    self.store
                        .set_run_active_auth_scopes(&request.run_id, &map)
                        .await?;
                }
                map
            } else {
                serde_json::from_str(&run.active_auth_scopes_json).unwrap_or_default()
            };
        let next_gen = if persist {
            run.preview_generation.saturating_add(1)
        } else {
            run.preview_generation
        };
        let catalog = library.catalog();
        let targets = self.store.list_targets(&request.run_id).await?;
        let min_rec = match request.accept_threshold {
            AcceptThreshold::Strong => Recommendation::Strong,
            AcceptThreshold::Medium => Recommendation::Medium,
        };

        // 1. Score all active-scope candidates per work from immutable `raw_confidence_bps`
        //    so repeated `preview` runs are 100% idempotent and never leak cross-account data!
        let mut decoded_by_work: BTreeMap<String, Vec<DecodedCandidate>> = BTreeMap::new();
        let mut live_works: BTreeMap<String, Item> = BTreeMap::new();
        let mut live_body_texts: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut distinct_canonical_ids = BTreeSet::new();

        for target in &targets {
            let Ok(work) = catalog.get(target.work_item_id.clone()).await else {
                if persist {
                    self.store
                        .clear_unapplied_decisions_for_work(
                            &request.run_id,
                            &target.work_item_id,
                            next_gen,
                        )
                        .await?;
                }
                continue;
            };
            if !work.summary.alive {
                if persist {
                    self.store
                        .clear_unapplied_decisions_for_work(
                            &request.run_id,
                            &target.work_item_id,
                            next_gen,
                        )
                        .await?;
                }
                continue;
            }
            let body_text = catalog
                .read_work_body_text(&target.work_item_id)
                .await
                .map_err(catalog_err)?;
            live_body_texts.insert(target.work_item_id.clone(), body_text);

            let work_authors = read_work_author_names(library, &target.work_item_id).await?;
            let ctx = WorkScoringContext {
                title: work.summary.title.clone(),
                authors: work_authors,
                published_year: work
                    .properties
                    .get(facts::TimeField::Published.property())
                    .and_then(Value::as_i64)
                    .and_then(year_from_epoch_ms),
                duration_ms: work
                    .properties
                    .get(facts::DURATION_MS)
                    .and_then(Value::as_u64),
                source_url: work
                    .properties
                    .get(facts::SOURCE_URL)
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            };
            live_works.insert(target.work_item_id.clone(), work);

            // P1-1: Filter candidates strictly to local observations + active `auth_scope`!
            let rows: Vec<candidate::Model> = self
                .store
                .list_candidates_for_work(&request.run_id, &target.work_item_id)
                .await?
                .into_iter()
                .filter(|r| {
                    candidate_matches_active_auth_scope(
                        &r.source_kind,
                        &r.source_id,
                        &r.auth_scope,
                        &active_auth_scopes,
                    )
                })
                .collect();
            let mut scored_pairs: Vec<(Option<String>, DistanceScore)> =
                Vec::with_capacity(rows.len());
            let mut patches = Vec::with_capacity(rows.len());
            for row in &rows {
                let patch: EnrichmentCandidatePatch =
                    serde_json::from_str(&row.patch_json).map_err(|_| Error::Schema)?;
                // P1-8: Always score from immutable `raw_confidence_bps` (never `confidence_bps`)!
                let score = score_candidate(
                    &ctx,
                    &CandidateScoringInput {
                        matched_key_kind: row.matched_key_kind.clone(),
                        reported_confidence_bps: row.raw_confidence_bps.clamp(0, 10_000) as u16,
                        candidate_title: patch.title.clone(),
                        candidate_authors: patch
                            .authors
                            .iter()
                            .map(|a| a.display_name.clone())
                            .collect(),
                        candidate_published_year: patch.published_ms.and_then(year_from_epoch_ms),
                        candidate_duration_ms: None,
                        candidate_source_url: patch.source_url.clone(),
                    },
                );
                scored_pairs.push((row.canonical_external_id.clone(), score));
                patches.push(patch);
            }
            apply_dual_threshold_gate(&mut scored_pairs);

            let mut decoded = Vec::with_capacity(rows.len());
            for ((mut row, patch), (_, score)) in rows.into_iter().zip(patches).zip(scored_pairs) {
                let penalty_json =
                    serde_json::to_string(&score.penalty_breakdown).map_err(|_| Error::Schema)?;
                if persist {
                    self.store
                        .update_candidate_score(
                            &row.candidate_id,
                            score.distance_bps,
                            score.confidence_bps,
                            score.recommendation.as_str(),
                            &penalty_json,
                        )
                        .await?;
                }
                row.distance_bps = i32::from(score.distance_bps);
                row.confidence_bps = i32::from(score.confidence_bps);
                row.recommendation = score.recommendation.as_str().to_owned();
                row.penalty_breakdown_json = penalty_json;

                if score.recommendation >= min_rec
                    && let Some(canon) = &row.canonical_external_id
                {
                    distinct_canonical_ids.insert(canon.clone());
                }
                let tier = parse_source_tier(&row.source_tier)?;
                decoded.push(DecodedCandidate {
                    row,
                    tier,
                    patch,
                    score,
                });
            }
            decoded_by_work.insert(target.work_item_id.clone(), decoded);
        }

        // 2. Reverse-index collision detection using `(run_id, canonical_external_id)` index
        //    restricted strictly to active `auth_scope` candidates!
        let mut colliding_works: BTreeMap<String, Vec<String>> = BTreeMap::new(); // work_id -> colliding canonical IDs
        let mut conflicts: Vec<PreviewConflict> = Vec::new();
        for canon_id in &distinct_canonical_ids {
            let claiming_works: BTreeSet<String> = if persist {
                let matches = self
                    .store
                    .find_candidates_by_canonical_id(&request.run_id, canon_id)
                    .await?;
                matches
                    .into_iter()
                    .filter(|c| {
                        Recommendation::parse(&c.recommendation) >= min_rec
                            && candidate_matches_active_auth_scope(
                                &c.source_kind,
                                &c.source_id,
                                &c.auth_scope,
                                &active_auth_scopes,
                            )
                    })
                    .map(|c| c.work_item_id)
                    .collect()
            } else {
                decoded_by_work
                    .iter()
                    .filter(|(_, cands)| {
                        cands.iter().any(|c| {
                            c.score.recommendation >= min_rec
                                && c.row.canonical_external_id.as_deref() == Some(canon_id.as_str())
                        })
                    })
                    .map(|(work_id, _)| work_id.clone())
                    .collect()
            };
            if claiming_works.len() >= 2 {
                let list: Vec<String> = claiming_works.into_iter().collect();
                for wid in &list {
                    colliding_works
                        .entry(wid.clone())
                        .or_default()
                        .push(canon_id.clone());
                }
                conflicts.push(PreviewConflict::ReverseIndexCollision {
                    canonical_external_id: canon_id.clone(),
                    work_item_ids: list,
                });
            }
        }

        // 3. Settle per-work scalar fields, collection fields, and promotions.
        let mut lane_a_pure_meta = Vec::new();
        let mut lane_b_view_fields = Vec::new();
        let mut lane_b_promotions = Vec::new();
        let mut all_decisions = Vec::new();
        let mut locked_skipped_count = 0usize;
        let mut owned_skipped_count = 0usize;
        let mut manual_rejected_count = 0usize;

        for target in &targets {
            let work_id = &target.work_item_id;
            let Some(work) = live_works.get(work_id) else {
                continue;
            };
            let candidates = decoded_by_work
                .get(work_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);

            // Check upstream conflict or reverse-index collision first.
            if target.status == "conflict_pending" && !colliding_works.contains_key(work_id) {
                conflicts.push(PreviewConflict::UpstreamConflict {
                    work_item_id: work_id.clone(),
                    reason: "upstream provider returned conflicting candidates".into(),
                });
            }
            if let Some(canon_ids) = colliding_works.get(work_id) {
                if persist {
                    self.store
                        .set_target_status(&request.run_id, work_id, "conflict_pending")
                        .await?;
                }
                let existing_manual = self
                    .store
                    .get_decision(&request.run_id, work_id, "promote")
                    .await?;
                if !existing_manual
                    .as_ref()
                    .is_some_and(|d| d.decided_by == "user")
                {
                    let proposed_json =
                        serde_json::to_string(canon_ids).unwrap_or_else(|_| "[]".into());
                    let item = if persist {
                        let row = self
                            .store
                            .upsert_decision(
                                &request.run_id,
                                next_gen,
                                work_id,
                                "promote",
                                "conflict",
                                "conflict_pending",
                                None,
                                None,
                                &proposed_json,
                                "null",
                                "[]",
                                "auto",
                            )
                            .await?;
                        // P1-8: Clear all stale scalar/collection decisions from older generations
                        // when a work enters reverse-index `conflict_pending`!
                        self.store
                            .clear_unapplied_decisions_for_work(&request.run_id, work_id, next_gen)
                            .await?;
                        decision_item_from_row(row)
                    } else {
                        PreviewDecisionItem {
                            decision_id: String::new(),
                            work_item_id: work_id.clone(),
                            field_path: "promote".to_owned(),
                            action: "conflict_pending".to_owned(),
                            chosen_candidate_id: None,
                            chosen_candidate_digest: None,
                            proposed_value_json: proposed_json,
                            base_value_json: "null".to_owned(),
                            decided_by: "auto".to_owned(),
                        }
                    };
                    all_decisions.push(item);
                    continue;
                }
            }

            let eligible: Vec<&DecodedCandidate> = candidates
                .iter()
                .filter(|c| c.score.recommendation >= min_rec)
                .collect();
            if eligible.is_empty() {
                // P1-8: Clear stale decisions from older generations when a work becomes ineligible.
                if persist {
                    self.store
                        .clear_unapplied_decisions_for_work(&request.run_id, work_id, next_gen)
                        .await?;
                }
                continue;
            }

            let locked = facts::read_locked_fields(work);
            let field_owners = self.store.get_field_owners_for_work(work_id).await?;
            let existing_body_text = live_body_texts.get(work_id).and_then(|opt| opt.as_deref());

            let mut work_lane_a_fields = Vec::new();
            let mut work_lane_b_fields = Vec::new();

            // --- Scalar settlement ---
            let scalar_specs: Vec<(&str, bool)> = vec![
                ("summary", true),
                ("body", true),
                ("body_format", true),
                ("title", false),
                ("published_at", false),
                ("source_url", false),
            ];

            for (field_path, is_lane_a) in scalar_specs {
                if request.pure_meta_only && !is_lane_a {
                    continue;
                }
                let mut field_cands: Vec<(&DecodedCandidate, Value)> = Vec::new();
                for cand in &eligible {
                    // P1-7: Never settle `body` automatically from a byte-trimmed/lossy candidate!
                    if field_path == "body" && cand.row.lossy {
                        continue;
                    }
                    if let Some(val) = extract_scalar_value(&cand.patch, field_path) {
                        field_cands.push((cand, val));
                    }
                }
                if field_cands.is_empty() {
                    continue;
                }
                let base_val = read_live_scalar_value(work, existing_body_text, field_path);
                let outcome = self
                    .settle_scalar_field(
                        &request.run_id,
                        next_gen,
                        work_id,
                        field_path,
                        &field_cands,
                        &base_val,
                        &locked,
                        &field_owners,
                        &active_auth_scopes,
                        persist,
                    )
                    .await?;
                if let Some(item) = outcome {
                    match item.action.as_str() {
                        "auto_apply" | "manual_apply" => {
                            if is_lane_a {
                                work_lane_a_fields.push(field_path.to_owned());
                            } else {
                                work_lane_b_fields.push(field_path.to_owned());
                            }
                        }
                        "skip_locked" => locked_skipped_count += 1,
                        "skip_owned" => owned_skipped_count += 1,
                        "manual_reject" => manual_rejected_count += 1,
                        _ => {}
                    }
                    all_decisions.push(item);
                }
            }

            // Provider references can create edges and must use the graph lane.
            let mut ext_keys = BTreeSet::new();
            for cand in &eligible {
                for key in cand.patch.ext.keys() {
                    ext_keys.insert(key.clone());
                }
            }
            for ext_key in ext_keys {
                let field_path = format!("ext.{ext_key}");
                let references = ext_key == "references";
                if references && request.pure_meta_only {
                    continue;
                }
                let mut field_cands: Vec<(&DecodedCandidate, Value)> = Vec::new();
                for cand in &eligible {
                    if references && !reference_matches(work, &cand.row, &cand.patch) {
                        continue;
                    }
                    if let Some(val) = cand.patch.ext.get(&ext_key) {
                        field_cands.push((cand, val.clone()));
                    }
                }
                if field_cands.is_empty() {
                    continue;
                }
                let base_val = read_live_scalar_value(work, existing_body_text, &field_path);
                let outcome = self
                    .settle_scalar_field(
                        &request.run_id,
                        next_gen,
                        work_id,
                        &field_path,
                        &field_cands,
                        &base_val,
                        &locked,
                        &field_owners,
                        &active_auth_scopes,
                        persist,
                    )
                    .await?;
                if let Some(item) = outcome {
                    match item.action.as_str() {
                        "auto_apply" | "manual_apply" if references => {
                            work_lane_b_fields.push(field_path)
                        }
                        "auto_apply" | "manual_apply" => work_lane_a_fields.push(field_path),
                        "skip_locked" => locked_skipped_count += 1,
                        "skip_owned" => owned_skipped_count += 1,
                        "manual_reject" => manual_rejected_count += 1,
                        _ => {}
                    }
                    all_decisions.push(item);
                }
            }

            // --- Collection settlement (Lane B: aliases, tags, authors) ---
            if !request.pure_meta_only {
                // Aliases
                let mut merged_aliases: BTreeSet<String> = work
                    .properties
                    .get(facts::ALIASES_PROPERTY)
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let before_aliases = merged_aliases.clone();
                let mut alias_cands = Vec::new();
                for cand in &eligible {
                    if !cand.patch.aliases.is_empty() {
                        alias_cands.push(*cand);
                        for alias in &cand.patch.aliases {
                            merged_aliases.insert(alias.clone());
                        }
                    }
                }
                if merged_aliases != before_aliases && !alias_cands.is_empty() {
                    let proposed_vec: Vec<String> = merged_aliases.into_iter().collect();
                    let base_vec: Vec<String> = before_aliases.into_iter().collect();
                    let item = self
                        .settle_collection_field(
                            &request.run_id,
                            next_gen,
                            work_id,
                            "aliases",
                            &alias_cands,
                            &serde_json::json!(proposed_vec),
                            &serde_json::json!(base_vec),
                            &locked,
                            persist,
                        )
                        .await?;
                    match item.action.as_str() {
                        "auto_apply" | "manual_apply" => work_lane_b_fields.push("aliases".into()),
                        "skip_locked" => locked_skipped_count += 1,
                        "manual_reject" => manual_rejected_count += 1,
                        _ => {}
                    }
                    all_decisions.push(item);
                }

                // Tags (idempotent union preserving existing tags)
                let existing_tags = read_work_tag_keys(library, work_id).await?;
                let mut new_tags: BTreeMap<(Option<String>, String), EnrichmentTag> =
                    BTreeMap::new();
                let mut tag_cands = Vec::new();
                for cand in &eligible {
                    if !cand.patch.tags.is_empty() {
                        tag_cands.push(*cand);
                        for tag in &cand.patch.tags {
                            let norm_key = tag.key.trim().to_ascii_lowercase();
                            if !existing_tags.contains(&norm_key) {
                                new_tags
                                    .entry((tag.namespace.clone(), tag.key.clone()))
                                    .or_insert_with(|| tag.clone());
                            }
                        }
                    }
                }
                if !new_tags.is_empty() {
                    let proposed_tags: Vec<EnrichmentTag> = new_tags.into_values().collect();
                    let item = self
                        .settle_collection_field(
                            &request.run_id,
                            next_gen,
                            work_id,
                            "tags",
                            &tag_cands,
                            &serde_json::to_value(&proposed_tags).map_err(|_| Error::Schema)?,
                            &serde_json::json!(existing_tags.into_iter().collect::<Vec<_>>()),
                            &locked,
                            persist,
                        )
                        .await?;
                    match item.action.as_str() {
                        "auto_apply" | "manual_apply" => work_lane_b_fields.push("tags".into()),
                        "skip_locked" => locked_skipped_count += 1,
                        "manual_reject" => manual_rejected_count += 1,
                        _ => {}
                    }
                    all_decisions.push(item);
                }

                // Authors (idempotent union preserving existing authors)
                let existing_authors: BTreeSet<String> = read_work_author_names(library, work_id)
                    .await?
                    .into_iter()
                    .map(|n| n.to_ascii_lowercase())
                    .collect();
                let mut new_authors: BTreeMap<(String, String), EnrichmentAuthor> = BTreeMap::new();
                let mut author_cands = Vec::new();
                for cand in &eligible {
                    if !cand.patch.authors.is_empty() {
                        author_cands.push(*cand);
                        for author in &cand.patch.authors {
                            let norm = author.display_name.trim().to_ascii_lowercase();
                            if !existing_authors.contains(&norm) {
                                new_authors
                                    .entry((author.display_name.clone(), author.role.clone()))
                                    .or_insert_with(|| author.clone());
                            }
                        }
                    }
                }
                if !new_authors.is_empty() {
                    let proposed_authors: Vec<EnrichmentAuthor> =
                        new_authors.into_values().collect();
                    let item = self
                        .settle_collection_field(
                            &request.run_id,
                            next_gen,
                            work_id,
                            "authors",
                            &author_cands,
                            &serde_json::to_value(&proposed_authors).map_err(|_| Error::Schema)?,
                            &serde_json::json!(existing_authors.into_iter().collect::<Vec<_>>()),
                            &locked,
                            persist,
                        )
                        .await?;
                    match item.action.as_str() {
                        "auto_apply" | "manual_apply" => work_lane_b_fields.push("authors".into()),
                        "skip_locked" => locked_skipped_count += 1,
                        "manual_reject" => manual_rejected_count += 1,
                        _ => {}
                    }
                    all_decisions.push(item);
                }

                // --- Controlled Promotion proposal (Lane B) ---
                if let Some(promo) = self
                    .evaluate_promotion_proposal(
                        library,
                        &request.run_id,
                        next_gen,
                        work_id,
                        work,
                        &eligible,
                        persist,
                    )
                    .await?
                {
                    let (proposal, decision_item) = promo;
                    match decision_item.action.as_str() {
                        "auto_apply" | "manual_apply" => {
                            lane_b_promotions.push(PreviewPromotionItem {
                                work_item_id: work_id.clone(),
                                target_provider: proposal.provider_id,
                                target_work_external_id: proposal.target_work_external_id,
                                account_scope: proposal.account_scope,
                                confidence_bps: proposal.confidence_bps,
                            });
                        }
                        "manual_reject" => manual_rejected_count += 1,
                        _ => {}
                    }
                    all_decisions.push(decision_item);
                }
            }

            // P1-8: Purge any stale unapplied decisions from prior preview generations
            // for this work (e.g. fields dropped when switching to `pure_meta_only`).
            if persist {
                self.store
                    .clear_unapplied_decisions_for_work(&request.run_id, work_id, next_gen)
                    .await?;
            }

            if !work_lane_a_fields.is_empty() {
                lane_a_pure_meta.push(PreviewLaneAItem {
                    work_item_id: work_id.clone(),
                    fields: work_lane_a_fields,
                });
            }
            if !work_lane_b_fields.is_empty() {
                lane_b_view_fields.push(PreviewLaneBItem {
                    work_item_id: work_id.clone(),
                    fields: work_lane_b_fields,
                });
            }

            if persist {
                self.store
                    .set_target_status(&request.run_id, work_id, "ready")
                    .await?;
            }
        }

        if persist {
            self.store
                .set_run_preview_generation(&request.run_id, next_gen)
                .await?;

            self.store
                .set_run_conflict_and_locked_counts(
                    &request.run_id,
                    conflicts.len() as i64,
                    locked_skipped_count as i64,
                )
                .await?;
            self.store
                .update_run_state_unless_cancelled(
                    &request.run_id,
                    "ready",
                    None,
                    None,
                    &RunStatsDelta::default(),
                )
                .await?;
        }

        Ok(PreviewReport {
            run_id: request.run_id,
            lane_a_pure_meta,
            lane_b_view_fields,
            lane_b_promotions,
            locked_skipped_count,
            owned_skipped_count,
            manual_rejected_count,
            conflicts,
            cache_hits: run.cache_hit_count as usize,
            cache_misses: run.cache_miss_count as usize,
            negative_cache_hits: run.negative_cache_hit_count as usize,
            decisions: all_decisions,
        })
    }

    /// Record an explicit manual user override (`apply | reject | skip`) for a
    /// decision in `run_id`.
    ///
    /// Manual `reject` remembers `(work_item_id, field_path, chosen_candidate_digest)`
    /// across future runs so identical evidence never re-prompts, while stronger new
    /// evidence (different `candidate_digest`) automatically reopens settlement.
    pub async fn resolve_decision(
        &self,
        request: ResolveDecisionRequest,
    ) -> Result<PreviewDecisionItem> {
        let run = self.store.require_run(&request.run_id).await?;
        let preview_gen = run.preview_generation.max(1);
        let existing = self
            .store
            .get_decision(&request.run_id, &request.work_item_id, &request.field_path)
            .await?;

        let (chosen_id, chosen_digest, auth_scope, proposed_json, base_json, overruled_json) =
            if let Some(cand_id) = request.candidate_id.as_deref() {
                let cands = self
                    .store
                    .list_candidates_for_work(&request.run_id, &request.work_item_id)
                    .await?;
                let found = cands
                    .into_iter()
                    .find(|c| c.candidate_id == cand_id)
                    .ok_or(Error::NotFound)?;
                let patch: EnrichmentCandidatePatch =
                    serde_json::from_str(&found.patch_json).map_err(|_| Error::Schema)?;
                let proposed = if request.field_path == "promote" {
                    let prov = patch
                        .provider_id
                        .clone()
                        .ok_or(Error::Invalid("candidate has no provider_id for promote"))?;
                    let ext = patch
                        .canonical_work_external_id
                        .clone()
                        .ok_or(Error::Invalid(
                            "candidate has no canonical_work_external_id for promote",
                        ))?;
                    serde_json::to_string(&PromotionProposal {
                        provider_id: prov,
                        target_work_external_id: ext,
                        account_scope: patch.account_scope.clone(),
                        confidence_bps: found.confidence_bps.clamp(0, 10_000) as u16,
                    })
                    .map_err(|_| Error::Schema)?
                } else if let Some(val) = extract_scalar_value(&patch, &request.field_path) {
                    serde_json::to_string(&val).map_err(|_| Error::Schema)?
                } else {
                    existing
                        .as_ref()
                        .map(|d| d.proposed_value_json.clone())
                        .unwrap_or_else(|| "null".into())
                };
                (
                    Some(found.candidate_id),
                    Some(found.candidate_digest),
                    found.auth_scope,
                    proposed,
                    existing
                        .as_ref()
                        .map(|d| d.base_value_json.clone())
                        .unwrap_or_else(|| "null".into()),
                    existing
                        .as_ref()
                        .map(|d| d.overruled_json.clone())
                        .unwrap_or_else(|| "[]".into()),
                )
            } else if let Some(prev) = existing {
                (
                    prev.chosen_candidate_id,
                    prev.chosen_candidate_digest,
                    prev.auth_scope,
                    prev.proposed_value_json,
                    prev.base_value_json,
                    prev.overruled_json,
                )
            } else {
                return Err(Error::NotFound);
            };

        let action = match request.resolution {
            ManualResolution::Apply => "manual_apply",
            ManualResolution::Reject => "manual_reject",
            ManualResolution::Skip => "manual_skip",
        };
        if let Some(digest) = chosen_digest.as_deref() {
            match request.resolution {
                ManualResolution::Reject => {
                    self.store
                        .record_rejected_digest(
                            &request.run_id,
                            &request.work_item_id,
                            &request.field_path,
                            digest,
                        )
                        .await?;
                }
                ManualResolution::Apply | ManualResolution::Skip => {
                    self.store
                        .remove_rejected_digest(&request.work_item_id, &request.field_path, digest)
                        .await?;
                }
            }
        }
        let row = self
            .store
            .upsert_decision(
                &request.run_id,
                preview_gen,
                &request.work_item_id,
                &request.field_path,
                &auth_scope,
                action,
                chosen_id.as_deref(),
                chosen_digest.as_deref(),
                &proposed_json,
                &base_json,
                &overruled_json,
                "user",
            )
            .await?;
        Ok(decision_item_from_row(row))
    }

    #[allow(clippy::too_many_arguments)]
    async fn settle_scalar_field(
        &self,
        run_id: &str,
        preview_generation: i64,
        work_id: &str,
        field_path: &str,
        candidates: &[(&DecodedCandidate, Value)],
        base_val: &Value,
        locked: &BTreeSet<String>,
        field_owners: &BTreeMap<String, super::entities::field_owner::Model>,
        active_auth_scopes: &BTreeMap<String, String>,
        persist: bool,
    ) -> Result<Option<PreviewDecisionItem>> {
        // Respect existing explicit manual decision in THIS run only if its auth_scope
        // is still active (preventing cross-account reuse!).
        if let Some(existing) = self.store.get_decision(run_id, work_id, field_path).await?
            && existing.decided_by == "user"
            && (existing.auth_scope == "local"
                || existing.auth_scope == "conflict"
                || active_auth_scopes
                    .values()
                    .any(|s| s == &existing.auth_scope))
        {
            if !persist {
                return Ok(Some(decision_item_from_row(existing)));
            }
            let refreshed = self
                .store
                .upsert_decision(
                    run_id,
                    preview_generation,
                    work_id,
                    field_path,
                    &existing.auth_scope,
                    &existing.action,
                    existing.chosen_candidate_id.as_deref(),
                    existing.chosen_candidate_digest.as_deref(),
                    &existing.proposed_value_json,
                    &existing.base_value_json,
                    &existing.overruled_json,
                    "user",
                )
                .await?;
            return Ok(Some(decision_item_from_row(refreshed)));
        }

        // Rank by (source_tier_rank DESC, field_priority DESC, field_confidence DESC,
        // overall confidence DESC, candidate_digest ASC).
        let mut ranked: Vec<(&DecodedCandidate, &Value, u16, u16)> = candidates
            .iter()
            .map(|(cand, val)| {
                let f_prio = self
                    .routing_policy
                    .field_priority(field_path, &cand.row.source_id);
                let f_conf = cand
                    .patch
                    .field_confidence_bps
                    .get(field_path)
                    .copied()
                    .unwrap_or(cand.score.confidence_bps);
                (*cand, val, f_prio, f_conf)
            })
            .collect();
        ranked.sort_by(|a, b| {
            source_tier_rank(b.0.tier)
                .cmp(&source_tier_rank(a.0.tier))
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| b.3.cmp(&a.3))
                .then_with(|| b.0.score.confidence_bps.cmp(&a.0.score.confidence_bps))
                .then_with(|| a.0.row.candidate_digest.cmp(&b.0.row.candidate_digest))
        });

        let (winner, winner_val, _, winner_field_conf) = ranked[0];
        // No-op if the live Work already holds the exact same value.
        if winner_val == base_val {
            return Ok(None);
        }

        let overruled: Vec<Value> = ranked[1..]
            .iter()
            .map(|(cand, val, _, conf)| {
                serde_json::json!({
                    "candidate_id": cand.row.candidate_id,
                    "source_id": cand.row.source_id,
                    "source_tier": cand.row.source_tier,
                    "confidence_bps": conf,
                    "value": val,
                })
            })
            .collect();
        let proposed_json = serde_json::to_string(winner_val).map_err(|_| Error::Schema)?;
        let base_json = serde_json::to_string(base_val).map_err(|_| Error::Schema)?;
        let overruled_json = serde_json::to_string(&overruled).map_err(|_| Error::Schema)?;
        let winner_scope = winner.row.auth_scope.as_str();

        // 1. CRDT `trove:locked_fields` hard guard (user lock wins unconditionally!).
        let (action, decided_by) = if facts::is_field_locked(locked, field_path) {
            ("skip_locked", "auto")
        // 2. Manual rejection memory across runs for exact `(work, field, candidate_digest)`.
        } else if self
            .store
            .is_manually_rejected(work_id, field_path, &winner.row.candidate_digest)
            .await?
        {
            ("manual_reject", "user")
        // 3. Automatic tier ownership ledger (`trove_enrich_field_owner`).
        } else if let Some(owner_row) = field_owners.get(field_path)
            && !base_val.is_null()
            && {
                let existing_tier = parse_source_tier(&owner_row.source_tier)?;
                let existing_rank = source_tier_rank(existing_tier);
                let winner_rank = source_tier_rank(winner.tier);
                let existing_conf = owner_row.confidence_bps.clamp(0, 10_000) as u16;
                existing_rank > winner_rank
                    || (existing_rank == winner_rank
                        && owner_row.owner != winner.row.source_id
                        && existing_conf >= winner_field_conf)
            }
        {
            ("skip_owned", "auto")
        } else {
            ("auto_apply", "auto")
        };

        if !persist {
            return Ok(Some(PreviewDecisionItem {
                decision_id: String::new(),
                work_item_id: work_id.to_owned(),
                field_path: field_path.to_owned(),
                action: action.to_owned(),
                chosen_candidate_id: Some(winner.row.candidate_id.clone()),
                chosen_candidate_digest: Some(winner.row.candidate_digest.clone()),
                proposed_value_json: proposed_json,
                base_value_json: base_json,
                decided_by: decided_by.to_owned(),
            }));
        }

        let row = self
            .store
            .upsert_decision(
                run_id,
                preview_generation,
                work_id,
                field_path,
                winner_scope,
                action,
                Some(&winner.row.candidate_id),
                Some(&winner.row.candidate_digest),
                &proposed_json,
                &base_json,
                &overruled_json,
                decided_by,
            )
            .await?;
        Ok(Some(decision_item_from_row(row)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn settle_collection_field(
        &self,
        run_id: &str,
        preview_generation: i64,
        work_id: &str,
        field_path: &str,
        candidates: &[&DecodedCandidate],
        proposed_val: &Value,
        base_val: &Value,
        locked: &BTreeSet<String>,
        persist: bool,
    ) -> Result<PreviewDecisionItem> {
        let primary = candidates
            .iter()
            .max_by(|a, b| {
                source_tier_rank(a.tier)
                    .cmp(&source_tier_rank(b.tier))
                    .then_with(|| a.score.confidence_bps.cmp(&b.score.confidence_bps))
            })
            .copied()
            .expect("non-empty candidates");
        if let Some(existing) = self.store.get_decision(run_id, work_id, field_path).await?
            && existing.decided_by == "user"
            && existing.auth_scope == primary.row.auth_scope
        {
            if !persist {
                return Ok(decision_item_from_row(existing));
            }
            let refreshed = self
                .store
                .upsert_decision(
                    run_id,
                    preview_generation,
                    work_id,
                    field_path,
                    &existing.auth_scope,
                    &existing.action,
                    existing.chosen_candidate_id.as_deref(),
                    existing.chosen_candidate_digest.as_deref(),
                    &existing.proposed_value_json,
                    &existing.base_value_json,
                    &existing.overruled_json,
                    "user",
                )
                .await?;
            return Ok(decision_item_from_row(refreshed));
        }

        let proposed_json = serde_json::to_string(proposed_val).map_err(|_| Error::Schema)?;
        let base_json = serde_json::to_string(base_val).map_err(|_| Error::Schema)?;
        let collection_digest =
            blake3::hash(format!("{work_id}:{field_path}:{proposed_json}").as_bytes())
                .to_hex()
                .to_string();

        let (action, decided_by) = if facts::is_field_locked(locked, field_path) {
            ("skip_locked", "auto")
        } else if self
            .store
            .is_manually_rejected(work_id, field_path, &collection_digest)
            .await?
        {
            ("manual_reject", "user")
        } else {
            ("auto_apply", "auto")
        };

        if !persist {
            return Ok(PreviewDecisionItem {
                decision_id: String::new(),
                work_item_id: work_id.to_owned(),
                field_path: field_path.to_owned(),
                action: action.to_owned(),
                chosen_candidate_id: Some(primary.row.candidate_id.clone()),
                chosen_candidate_digest: Some(collection_digest),
                proposed_value_json: proposed_json,
                base_value_json: base_json,
                decided_by: decided_by.to_owned(),
            });
        }

        let row = self
            .store
            .upsert_decision(
                run_id,
                preview_generation,
                work_id,
                field_path,
                &primary.row.auth_scope,
                action,
                Some(&primary.row.candidate_id),
                Some(&collection_digest),
                &proposed_json,
                &base_json,
                "[]",
                decided_by,
            )
            .await?;
        Ok(decision_item_from_row(row))
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_promotion_proposal(
        &self,
        library: &Library,
        run_id: &str,
        preview_generation: i64,
        work_id: &str,
        work: &Item,
        eligible: &[&DecodedCandidate],
        persist: bool,
    ) -> Result<Option<(PromotionProposal, PreviewDecisionItem)>> {
        if let Some(existing) = self.store.get_decision(run_id, work_id, "promote").await?
            && existing.decided_by == "user"
        {
            if let Ok(proposal) =
                serde_json::from_str::<PromotionProposal>(&existing.proposed_value_json)
            {
                if !persist {
                    return Ok(Some((proposal, decision_item_from_row(existing))));
                }
                let refreshed = self
                    .store
                    .upsert_decision(
                        run_id,
                        preview_generation,
                        work_id,
                        "promote",
                        &existing.auth_scope,
                        &existing.action,
                        existing.chosen_candidate_id.as_deref(),
                        existing.chosen_candidate_digest.as_deref(),
                        &existing.proposed_value_json,
                        &existing.base_value_json,
                        &existing.overruled_json,
                        "user",
                    )
                    .await?;
                return Ok(Some((proposal, decision_item_from_row(refreshed))));
            }
            return Ok(None);
        }

        // Verify at least one alive artifact exists and EVERY alive artifact is authorized
        // by the host's `PromotionSourcePolicy`.
        let catalog = library.catalog();
        let art_page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.to_owned(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                128,
            )
            .await
            .map_err(catalog_err)?;
        let alive_artifacts: Vec<String> = art_page
            .entries
            .into_iter()
            .filter(|e| e.item.alive)
            .map(|e| e.item.id)
            .collect();
        if alive_artifacts.is_empty() {
            return Ok(None);
        }
        let mut source_provider_slug: Option<String> = None;
        for art_id in &alive_artifacts {
            let Ok(class) = catalog
                .classify_promotion_source(art_id, &self.promotion_policy)
                .await
            else {
                // Canonical provider work not eligible for promotion — skip cleanly!
                return Ok(None);
            };
            source_provider_slug = Some(class.canonical_source_provider().to_owned());
        }
        let Some(src_slug) = source_provider_slug else {
            return Ok(None);
        };

        // Pick highest-ranking candidate carrying a distinct canonical `(provider_id, canonical_work_external_id)`.
        let mut promo_cands: Vec<&DecodedCandidate> = eligible
            .iter()
            .copied()
            .filter(|c| {
                c.patch.provider_id.as_deref().is_some_and(|p| {
                    !identity::providers_equivalent(p, &src_slug) && !identity::is_local_provider(p)
                }) && c.patch.canonical_work_external_id.is_some()
            })
            .collect();
        if promo_cands.is_empty() {
            return Ok(None);
        }
        promo_cands.sort_by(|a, b| {
            source_tier_rank(b.tier)
                .cmp(&source_tier_rank(a.tier))
                .then_with(|| b.score.confidence_bps.cmp(&a.score.confidence_bps))
                .then_with(|| a.row.candidate_digest.cmp(&b.row.candidate_digest))
        });

        let winner = promo_cands[0];
        let proposal = PromotionProposal {
            provider_id: winner.patch.provider_id.clone().expect("checked"),
            target_work_external_id: winner
                .patch
                .canonical_work_external_id
                .clone()
                .expect("checked"),
            account_scope: winner.patch.account_scope.clone(),
            confidence_bps: winner.score.confidence_bps,
        };
        let proposed_json = serde_json::to_string(&proposal).map_err(|_| Error::Schema)?;
        let base_json = serde_json::to_string(
            &work
                .properties
                .get(facts::SOURCE_PROVIDER)
                .cloned()
                .unwrap_or(Value::Null),
        )
        .map_err(|_| Error::Schema)?;

        let (action, decided_by) = if self
            .store
            .is_manually_rejected(work_id, "promote", &winner.row.candidate_digest)
            .await?
        {
            ("manual_reject", "user")
        } else {
            ("auto_apply", "auto")
        };

        if !persist {
            return Ok(Some((
                proposal,
                PreviewDecisionItem {
                    decision_id: String::new(),
                    work_item_id: work_id.to_owned(),
                    field_path: "promote".to_owned(),
                    action: action.to_owned(),
                    chosen_candidate_id: Some(winner.row.candidate_id.clone()),
                    chosen_candidate_digest: Some(winner.row.candidate_digest.clone()),
                    proposed_value_json: proposed_json,
                    base_value_json: base_json,
                    decided_by: decided_by.to_owned(),
                },
            )));
        }

        let row = self
            .store
            .upsert_decision(
                run_id,
                preview_generation,
                work_id,
                "promote",
                &winner.row.auth_scope,
                action,
                Some(&winner.row.candidate_id),
                Some(&winner.row.candidate_digest),
                &proposed_json,
                &base_json,
                "[]",
                decided_by,
            )
            .await?;
        Ok(Some((proposal, decision_item_from_row(row))))
    }
}

// Extension objects from sidecars and approximate matches are never evidence
// for graph edges. Check the live identity again on apply.
pub(super) fn reference_matches(
    work: &Item,
    row: &candidate::Model,
    patch: &EnrichmentCandidatePatch,
) -> bool {
    use trove_core::library::catalog::{EXTERNAL_ID_PROPERTY, ExternalId};
    if row.source_kind != "provider_lookup" || row.work_item_id != work.summary.id {
        return false;
    }
    let Some(external) = work
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
        .and_then(|raw| ExternalId::from_key(raw).ok())
    else {
        return false;
    };
    let Some(provider) = patch.provider_id.as_deref() else {
        return false;
    };
    let Ok(scope) = identity::AccountScope::from_optional(patch.account_scope.as_deref()) else {
        return false;
    };
    patch.canonical_work_external_id.as_deref() == Some(external.value.as_str())
        && [scope, identity::AccountScope::Shared].iter().any(|scope| {
            identity::canonical_entity_namespace(provider, scope)
                .is_ok_and(|id| id == external.namespace)
        })
}

fn is_lane_a_field(field_path: &str) -> bool {
    matches!(field_path, "summary" | "body" | "body_format")
        || (field_path.starts_with("ext.") && field_path != "ext.references")
}

fn extract_scalar_value(patch: &EnrichmentCandidatePatch, field_path: &str) -> Option<Value> {
    match field_path {
        "title" => patch.title.as_ref().map(|s| Value::String(s.clone())),
        "summary" => patch.summary.as_ref().map(|s| Value::String(s.clone())),
        "body" => patch.body_text.as_ref().map(|s| Value::String(s.clone())),
        "body_format" => patch.body_format.as_ref().map(|s| Value::String(s.clone())),
        "published_at" => {
            if let Some(ms) = patch.published_ms {
                Some(Value::Number(ms.into()))
            } else {
                patch
                    .published_at
                    .as_ref()
                    .map(|s| Value::String(s.clone()))
            }
        }
        "source_url" => patch.source_url.as_ref().map(|s| Value::String(s.clone())),
        _ => None,
    }
}

pub(crate) fn read_live_scalar_value(
    work: &Item,
    existing_body_text: Option<&str>,
    field_path: &str,
) -> Value {
    if let Some(ext_key) = field_path.strip_prefix("ext.") {
        let stored = work
            .properties
            .get(facts::EXT_PROPERTY)
            .and_then(Value::as_object)
            .and_then(|m| m.get(ext_key))
            .cloned()
            .unwrap_or(Value::Null);
        if ext_key == "references" {
            // Equal untrusted extension data cannot suppress graph promotion.
            // Compare both representations on apply to detect intervening edits.
            use trove_core::library::catalog::projection::WORK_REFERENCES_PROPERTY;
            let projected = work.properties.get(WORK_REFERENCES_PROPERTY);
            if !stored
                .as_object()
                .zip(projected.and_then(Value::as_object))
                .is_some_and(|(reported, actual)| {
                    reported
                        .iter()
                        .all(|(key, value)| actual.get(key) == Some(value))
                })
            {
                return serde_json::json!([stored, projected]);
            }
        }
        return stored;
    }
    match field_path {
        "title" => Value::String(work.summary.title.clone()),
        "summary" => work
            .properties
            .get(facts::SUMMARY_PROPERTY)
            .cloned()
            .unwrap_or(Value::Null),
        "body" => existing_body_text
            .map(|s| Value::String(s.to_owned()))
            .unwrap_or(Value::Null),
        "body_format" => work
            .properties
            .get(facts::BODY_FORMAT_PROPERTY)
            .cloned()
            .unwrap_or(Value::Null),
        "published_at" => work
            .properties
            .get(facts::TimeField::Published.property())
            .or_else(|| {
                work.properties
                    .get(facts::TimeField::Published.civil_property())
            })
            .cloned()
            .unwrap_or(Value::Null),
        "source_url" => work
            .properties
            .get(facts::SOURCE_URL)
            .cloned()
            .unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

async fn read_work_author_names(library: &Library, work_id: &str) -> Result<Vec<String>> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: work_id.to_owned(),
                    relation: AUTHORED_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            64,
        )
        .await
        .map_err(catalog_err)?;
    Ok(page
        .entries
        .into_iter()
        .filter(|e| e.item.alive)
        .map(|e| e.item.title)
        .collect())
}

async fn read_work_tag_keys(library: &Library, work_id: &str) -> Result<BTreeSet<String>> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.to_owned(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .map_err(catalog_err)?;
    Ok(page
        .entries
        .into_iter()
        .filter(|e| e.item.alive)
        .map(|e| e.item.title.trim().to_ascii_lowercase())
        .collect())
}

fn decision_item_from_row(row: super::entities::decision::Model) -> PreviewDecisionItem {
    PreviewDecisionItem {
        decision_id: row.decision_id,
        work_item_id: row.work_item_id,
        field_path: row.field_path,
        action: row.action,
        chosen_candidate_id: row.chosen_candidate_id,
        chosen_candidate_digest: row.chosen_candidate_digest,
        proposed_value_json: row.proposed_value_json,
        base_value_json: row.base_value_json,
        decided_by: row.decided_by,
    }
}
