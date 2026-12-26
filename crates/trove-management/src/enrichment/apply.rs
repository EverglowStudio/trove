//! Stage 4 (`apply`): Live re-read, pinned pre-plan graph CAS with per-work drift
//! isolation, `trove_enrich_apply_intent` crash-resumable ledger (recovering BOTH
//! `pending` and `graph_committed` intents), guarded `work_body` writes with
//! post-write lock/detachment rollback, `ChangeSummaryBudget` dual-lane batch
//! packing with single-work overflow splitting & isolation, and canonical-UUID
//! ownership ledger recording.

use super::{
    ApplyReport, ApplyRequest, ApplyWorkOutcome, EnrichmentAuthor, EnrichmentEngine, EnrichmentTag,
    PromotionProposal,
    entities::{candidate, decision},
    preview::read_live_scalar_value,
    store::{FieldOwnerWrite, RunStatsDelta, parse_source_tier},
};
use crate::{
    Error, Management, Result,
    recently_deleted::{WorkPromotionOutcome, WorkPromotionRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemMutation, ItemProperties, ItemRef, Library,
    catalog::{
        AUTHORED_RELATION, Assertion, ChangeSummaryBatchPacker, ChangeSummaryBudget,
        ChangeSummaryBudgetLimits, EXTERNAL_ID_PROPERTY, ExternalId, PUBLIC_IDENTITY_TYPE, Record,
        TAG_TYPE, WORK_TAG_RELATION, assertion_mutation, facts, identity,
        projection::{PlannedWorkMetadataPatch, WorkBodyPatch, WorkBodyVersion, WorkMetadataPatch},
        record_mutation,
    },
    media::{MetadataField, metadata::MetadataRevision},
};
use trove_integration_protocol::MetadataSourceTier;
use weft_core::items::ItemVersion;

const MAX_CAS_REPLAN_ATTEMPTS: usize = 3;

fn catalog_err(err: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(err))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LaneAPendingPlan {
    mutations: Vec<ItemMutation>,
    created_body_temp_id: Option<String>,
    existing_body_id: Option<String>,
    applied_fields: Vec<String>,
}

struct LaneAUnit {
    work_id: String,
    planned: PlannedWorkMetadataPatch,
    expected_body_version: WorkBodyVersion,
    all_decision_paths: Vec<String>,
    landed_owner_writes: Vec<FieldOwnerWrite>,
}

struct LaneBUnit {
    work_id: String,
    all_decision_paths: Vec<String>,
    landed_owner_writes: Vec<FieldOwnerWrite>,
}

impl EnrichmentEngine {
    /// Stage 4: Commit previewed enrichment decisions into the live `Catalog`
    /// through `ChangeSummaryBudget`-bounded Lane A (pure metadata, guaranteed
    /// `Scope::Unchanged`) and Lane B (view fields & controlled `Management::promote_work`),
    /// with crash-resumable `trove_enrich_apply_intent` tracking.
    pub async fn apply(
        &self,
        library: &Library,
        management: Option<&Management>,
        request: ApplyRequest,
    ) -> Result<ApplyReport> {
        Box::pin(self.apply_inner(library, management, request)).await
    }

    async fn apply_inner(
        &self,
        library: &Library,
        management: Option<&Management>,
        request: ApplyRequest,
    ) -> Result<ApplyReport> {
        let run = self.store.require_run(&request.run_id).await?;
        let limits = request.budget_limits.unwrap_or_default();
        limits.validate().map_err(catalog_err)?;

        let mut report = ApplyReport {
            run_id: request.run_id.clone(),
            ..Default::default()
        };

        // Step 0: Crash resume (`resume = true`) — recover BOTH `pending` and
        // `graph_committed` intents before planning any remaining unapplied works!
        if request.resume {
            Box::pin(self.apply_resume_pending_intents(library, &request, &mut report)).await?;
            if !report.cancelled {
                Box::pin(self.apply_resume_graph_committed(library, &request, &mut report)).await?;
            }
        }
        if report.cancelled || self.stop.is_cancelled() {
            report.cancelled = true;
            self.store
                .update_run_state(
                    &request.run_id,
                    "cancelled",
                    None,
                    None,
                    &RunStatsDelta {
                        applied_count: report.applied_works as i64,
                        skipped_locked_count: report.locked_fields_skipped as i64,
                        conflict_count: report.conflicted_works as i64,
                        ..Default::default()
                    },
                )
                .await?;
            return Ok(report);
        }

        // Step 1: Load ONLY unapplied actionable decisions belonging to the run's
        // current active `preview_generation` (P1-8) and skip works in `conflict_pending`.
        let all_decisions = self
            .store
            .list_decisions_for_generation(&request.run_id, run.preview_generation)
            .await?;
        let candidates_by_id: BTreeMap<String, candidate::Model> = self
            .store
            .list_candidates_for_run(&request.run_id)
            .await?
            .into_iter()
            .map(|c| (c.candidate_id.clone(), c))
            .collect();
        let targets_by_work: BTreeMap<String, super::entities::target::Model> = self
            .store
            .list_targets(&request.run_id)
            .await?
            .into_iter()
            .map(|t| (t.work_item_id.clone(), t))
            .collect();

        let mut decisions_by_work: BTreeMap<String, Vec<decision::Model>> = BTreeMap::new();
        // A skipped or already landed summary is still a decision. A body
        // write must not implicitly replace it, including on resume.
        let mut summary_decisions = BTreeSet::new();
        for dec in all_decisions {
            if dec.field_path == "summary" {
                summary_decisions.insert(dec.work_item_id.clone());
            }
            if dec.applied_run_id.is_some() {
                continue;
            }
            if !matches!(dec.action.as_str(), "auto_apply" | "manual_apply") {
                continue;
            }
            if targets_by_work
                .get(&dec.work_item_id)
                .is_some_and(|t| t.status == "conflict_pending")
            {
                continue;
            }
            decisions_by_work
                .entry(dec.work_item_id.clone())
                .or_default()
                .push(dec);
        }

        let mut lane_a_work_ids = Vec::new();
        let mut lane_b_work_ids = Vec::new();
        let mut promote_work_ids = Vec::new();

        for (work_id, decs) in &decisions_by_work {
            let has_promote =
                !request.pure_meta_only && decs.iter().any(|d| d.field_path == "promote");
            if has_promote {
                promote_work_ids.push(work_id.clone());
                continue;
            }
            let has_lane_a = decs.iter().any(|d| is_lane_a_field(&d.field_path));
            let has_lane_b = !request.pure_meta_only
                && decs
                    .iter()
                    .any(|d| !is_lane_a_field(&d.field_path) && d.field_path != "promote");
            if has_lane_a {
                lane_a_work_ids.push(work_id.clone());
            }
            if has_lane_b {
                lane_b_work_ids.push(work_id.clone());
            }
        }

        if decisions_by_work.values().flatten().any(|d| {
            d.field_path == "summary"
                || (!request.pure_meta_only && matches!(d.field_path.as_str(), "title" | "authors"))
        }) {
            library
                .media()
                .initialize_metadata()
                .await
                .map_err(catalog_err)?;
        }
        // Step 2: Lane A — Pure Metadata Slow Batch packed via ChangeSummaryBudget.
        if !lane_a_work_ids.is_empty() {
            let crashed = Box::pin(self.apply_lane_a_pure_meta(
                library,
                &request,
                limits,
                &lane_a_work_ids,
                &summary_decisions,
                &decisions_by_work,
                &candidates_by_id,
                &targets_by_work,
                &mut report,
            ))
            .await?;
            if crashed {
                return Ok(report);
            }
        }

        // Step 3: Lane B — View Fields packed via ChangeSummaryBudget.
        if !request.pure_meta_only && !lane_b_work_ids.is_empty() && !report.cancelled {
            Box::pin(self.apply_lane_b_view_fields(
                library,
                &request,
                limits,
                &lane_b_work_ids,
                &decisions_by_work,
                &candidates_by_id,
                &mut report,
            ))
            .await?;
        }

        // Step 4: Lane B — Controlled Multi-Source Promotions (`Management::promote_work`).
        if !request.pure_meta_only && !promote_work_ids.is_empty() && !report.cancelled {
            Box::pin(self.apply_lane_b_promotions(
                library,
                management,
                &request,
                &promote_work_ids,
                &summary_decisions,
                &decisions_by_work,
                &candidates_by_id,
                &mut report,
            ))
            .await?;
        }

        let stats_delta = RunStatsDelta {
            applied_count: report.applied_works as i64,
            skipped_locked_count: report.locked_fields_skipped as i64,
            conflict_count: report.conflicted_works as i64,
            ..Default::default()
        };
        if report.cancelled || self.stop.is_cancelled() {
            report.cancelled = true;
            self.store
                .update_run_state(&request.run_id, "cancelled", None, None, &stats_delta)
                .await?;
        } else {
            let (_, preserved_cancelled) = self
                .store
                .update_run_state_unless_cancelled(
                    &request.run_id,
                    "completed",
                    None,
                    None,
                    &stats_delta,
                )
                .await?;
            if preserved_cancelled {
                report.cancelled = true;
            }
        }

        Ok(report)
    }

    /// P1-12: Recover `phase = "pending"` Lane A intents by replaying their exact
    /// deterministic `command_id` + `expected_graph_version` + `mutations` through Weft's
    /// idempotent `Library::apply`. If the graph commit already landed before the crash,
    /// Weft returns the exact original `AppliedItems` (including `created_items`),
    /// advancing the intent cleanly to `graph_committed` (or `completed` if no body write).
    async fn apply_resume_pending_intents(
        &self,
        library: &Library,
        request: &ApplyRequest,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let pending = self
            .store
            .list_apply_intents_by_phase(&request.run_id, "pending")
            .await?;
        if pending.is_empty() {
            return Ok(());
        }

        // Preserve exact batch order grouped by `command_id`.
        let mut command_order: Vec<String> = Vec::new();
        let mut groups: BTreeMap<String, Vec<super::entities::apply_intent::Model>> =
            BTreeMap::new();
        for intent in pending {
            if intent.intent_kind != "lane_a" {
                continue;
            }
            if !groups.contains_key(&intent.command_id) {
                command_order.push(intent.command_id.clone());
            }
            groups
                .entry(intent.command_id.clone())
                .or_default()
                .push(intent);
        }

        for command_id in command_order {
            if self.stop.is_cancelled() {
                report.cancelled = true;
                return Ok(());
            }
            let Some(intents) = groups.remove(&command_id) else {
                continue;
            };
            let expected_ver: ItemVersion =
                serde_json::from_str(&intents[0].expected_graph_version_json)
                    .map_err(|_| Error::Schema)?;
            let mut batch_mutations = Vec::new();
            let mut decoded_plans = Vec::with_capacity(intents.len());
            let mut plan_valid = true;
            for intent in &intents {
                let Some(raw) = intent.plan_json.as_deref() else {
                    plan_valid = false;
                    break;
                };
                let plan: LaneAPendingPlan =
                    serde_json::from_str(raw).map_err(|_| Error::Schema)?;
                batch_mutations.extend(plan.mutations.iter().cloned());
                decoded_plans.push(plan);
            }
            if !plan_valid || batch_mutations.is_empty() {
                for intent in intents {
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "superseded",
                            None,
                            Some(Some("pending intent lacked replayable plan".into())),
                        )
                        .await?;
                }
                continue;
            }

            match library
                .apply(command_id.clone(), Some(expected_ver), batch_mutations)
                .await
            {
                Ok(applied) if applied.receipt.applied && applied.receipt.durable => {
                    for (intent, plan) in intents.into_iter().zip(decoded_plans) {
                        let resolved_body_id = plan
                            .created_body_temp_id
                            .as_deref()
                            .and_then(|tmp| applied.created_items.get(tmp).cloned())
                            .or(plan.existing_body_id);
                        let owner_writes: Vec<FieldOwnerWrite> =
                            serde_json::from_str(&intent.decision_metas_json).unwrap_or_default();
                        let non_body_writes: Vec<FieldOwnerWrite> = owner_writes
                            .iter()
                            .filter(|w| w.field_path != "body")
                            .cloned()
                            .collect();
                        let non_body_paths: Vec<String> = plan
                            .applied_fields
                            .iter()
                            .filter(|f| f.as_str() != "body")
                            .cloned()
                            .collect();
                        let has_pending_body = intent.body_text.is_some();
                        let next_phase = if has_pending_body {
                            "graph_committed"
                        } else {
                            "completed"
                        };
                        let target_status = (!has_pending_body).then_some("applied");
                        self.store
                            .finalize_apply_intent_tx(
                                &intent.intent_id,
                                next_phase,
                                Some(resolved_body_id),
                                &request.run_id,
                                &intent.work_item_id,
                                &non_body_paths,
                                &intent.work_item_id,
                                &non_body_writes,
                                target_status,
                            )
                            .await?;
                        if !has_pending_body {
                            report.resumed_intents_completed += 1;
                            report.applied_works += 1;
                            report.work_outcomes.push(ApplyWorkOutcome::Applied {
                                work_item_id: intent.work_item_id,
                                applied_fields: plan.applied_fields,
                            });
                        }
                    }
                }
                Ok(_) => {
                    for intent in intents {
                        self.store
                            .update_apply_intent_phase(
                                &intent.intent_id,
                                "superseded",
                                None,
                                Some(Some("pending graph command was not applied".into())),
                            )
                            .await?;
                    }
                }
                Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                    // The graph command never landed before the crash and the graph moved;
                    // supersede these pending intents so Step 2 replans against live state!
                    for intent in intents {
                        self.store
                            .update_apply_intent_phase(
                                &intent.intent_id,
                                "superseded",
                                None,
                                Some(Some(err.to_string())),
                            )
                            .await?;
                    }
                }
                Err(err) => return Err(catalog_err(err)),
            }
        }
        Ok(())
    }

    async fn apply_resume_graph_committed(
        &self,
        library: &Library,
        request: &ApplyRequest,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let catalog = library.catalog();
        let pending_resume = self
            .store
            .list_apply_intents_by_phase(&request.run_id, "graph_committed")
            .await?;
        for intent in pending_resume {
            if self.stop.is_cancelled() {
                report.cancelled = true;
                return Ok(());
            }
            let owner_writes: Vec<FieldOwnerWrite> =
                serde_json::from_str(&intent.decision_metas_json).unwrap_or_default();
            let all_lane_a_paths: Vec<String> = self
                .lane_a_unapplied_paths_for_work(&request.run_id, &intent.work_item_id)
                .await?;

            if let (Some(text), Some(expected_hash)) = (
                intent.body_text.as_deref(),
                intent.body_payload_blake3.as_deref(),
            ) {
                let actual_hash = blake3::hash(text.as_bytes()).to_hex().to_string();
                if actual_hash != expected_hash {
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "conflicted",
                            None,
                            Some(Some("body_payload_blake3 integrity check failed".into())),
                        )
                        .await?;
                    self.store
                        .set_target_status(
                            &request.run_id,
                            &intent.work_item_id,
                            "conflict_pending",
                        )
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: intent.work_item_id,
                        reason: "body_payload_blake3 integrity check failed".into(),
                    });
                    continue;
                }

                let expected_body: WorkBodyVersion =
                    serde_json::from_str(&intent.expected_body_version_json)
                        .map_err(|_| Error::Schema)?;
                let live_body = match catalog.work_body_version(&intent.work_item_id).await {
                    Ok(v) => v,
                    Err(err) => {
                        self.store
                            .update_apply_intent_phase(
                                &intent.intent_id,
                                "conflicted",
                                None,
                                Some(Some(err.to_string())),
                            )
                            .await?;
                        self.store
                            .set_target_status(
                                &request.run_id,
                                &intent.work_item_id,
                                "conflict_pending",
                            )
                            .await?;
                        report.conflicted_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                            work_item_id: intent.work_item_id,
                            reason: err.to_string(),
                        });
                        continue;
                    }
                };

                let Some(target_body_id) = intent
                    .target_body_item_id
                    .as_deref()
                    .or(live_body.body_item_id.as_deref())
                else {
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "conflicted",
                            None,
                            Some(Some("missing work_body item on resume".into())),
                        )
                        .await?;
                    self.store
                        .set_target_status(
                            &request.run_id,
                            &intent.work_item_id,
                            "conflict_pending",
                        )
                        .await?;
                    report.conflicted_works += 1;
                    continue;
                };

                // P1-11: Even if content already matches or is about to be written, verify
                // parent Work liveness, `trove:has_body` attachment, and `"body"` lock!
                if live_body.body_item_id.as_deref() != Some(target_body_id) {
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "conflicted",
                            None,
                            Some(Some(
                                "work_body detached from parent work before resume".into(),
                            )),
                        )
                        .await?;
                    self.store
                        .set_target_status(
                            &request.run_id,
                            &intent.work_item_id,
                            "conflict_pending",
                        )
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: intent.work_item_id,
                        reason: "work_body detached from parent work before resume".into(),
                    });
                    continue;
                }

                if live_body.content_blake3 == expected_hash {
                    // Already landed before crash — commit intent + decisions + owners atomically!
                    self.store
                        .finalize_apply_intent_tx(
                            &intent.intent_id,
                            "completed",
                            Some(Some(target_body_id.to_owned())),
                            &request.run_id,
                            &intent.work_item_id,
                            &all_lane_a_paths,
                            &intent.work_item_id,
                            &owner_writes,
                            Some("applied"),
                        )
                        .await?;
                    report.resumed_intents_completed += 1;
                    report.applied_works += 1;
                    continue;
                }

                // Positive CAS check on resume:
                let empty_hash = blake3::hash(b"").to_hex().to_string();
                let cas_ok = match expected_body.body_item_id.as_deref() {
                    None => {
                        live_body.body_item_id.as_deref() == Some(target_body_id)
                            && live_body.content_blake3 == empty_hash
                    }
                    Some(prior_id) => {
                        live_body.body_item_id.as_deref() == Some(prior_id)
                            && live_body.body_version == expected_body.body_version
                            && live_body.content_blake3 == expected_body.content_blake3
                    }
                };
                if !cas_ok {
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "conflicted",
                            None,
                            Some(Some(
                                "concurrent work_body edit detected during resume".into(),
                            )),
                        )
                        .await?;
                    self.store
                        .set_target_status(
                            &request.run_id,
                            &intent.work_item_id,
                            "conflict_pending",
                        )
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: intent.work_item_id,
                        reason: "concurrent work_body edit detected during resume".into(),
                    });
                    continue;
                }

                // P1-11: Guarded body write checking live `"body"` lock, `has_body` attachment,
                // positive CAS, AND post-write linearizable rollback-on-race!
                match catalog
                    .write_work_body_guarded(
                        &intent.work_item_id,
                        target_body_id,
                        text,
                        live_body.body_version.as_ref(),
                    )
                    .await
                {
                    Ok(_) => {
                        self.store
                            .finalize_apply_intent_tx(
                                &intent.intent_id,
                                "completed",
                                Some(Some(target_body_id.to_owned())),
                                &request.run_id,
                                &intent.work_item_id,
                                &all_lane_a_paths,
                                &intent.work_item_id,
                                &owner_writes,
                                Some("applied"),
                            )
                            .await?;
                        report.resumed_intents_completed += 1;
                        report.applied_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Applied {
                            work_item_id: intent.work_item_id,
                            applied_fields: vec!["body".to_owned()],
                        });
                    }
                    Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                        self.store
                            .update_apply_intent_phase(
                                &intent.intent_id,
                                "conflicted",
                                None,
                                Some(Some(err.to_string())),
                            )
                            .await?;
                        self.store
                            .set_target_status(
                                &request.run_id,
                                &intent.work_item_id,
                                "conflict_pending",
                            )
                            .await?;
                        report.conflicted_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                            work_item_id: intent.work_item_id,
                            reason: err.to_string(),
                        });
                    }
                    Err(err) => return Err(catalog_err(err)),
                }
            } else {
                self.store
                    .finalize_apply_intent_tx(
                        &intent.intent_id,
                        "completed",
                        None,
                        &request.run_id,
                        &intent.work_item_id,
                        &all_lane_a_paths,
                        &intent.work_item_id,
                        &owner_writes,
                        Some("applied"),
                    )
                    .await?;
                report.resumed_intents_completed += 1;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_lane_a_pure_meta(
        &self,
        library: &Library,
        request: &ApplyRequest,
        limits: ChangeSummaryBudgetLimits,
        lane_a_work_ids: &[String],
        summary_decisions: &BTreeSet<String>,
        decisions_by_work: &BTreeMap<String, Vec<decision::Model>>,
        candidates_by_id: &BTreeMap<String, candidate::Model>,
        targets_by_work: &BTreeMap<String, super::entities::target::Model>,
        report: &mut ApplyReport,
    ) -> Result<bool> {
        let catalog = library.catalog();
        let mut remaining_work_ids: Vec<String> = lane_a_work_ids.to_vec();
        let mut batch_seq = 0usize;

        for cas_attempt in 0..MAX_CAS_REPLAN_ATTEMPTS {
            if remaining_work_ids.is_empty() || report.cancelled {
                break;
            }
            // P1-10: Pin `expected_graph_version` BEFORE reading Work snapshots & planning!
            let mut pinned_graph_ver = library.state().await.map_err(catalog_err)?.applied_version;
            let mut snapshots_items: Vec<Item> = Vec::new();
            let mut prepared_units: Vec<(LaneAUnit, WorkMetadataPatch, Vec<FieldOwnerWrite>)> =
                Vec::new();
            let mut body_only_units: Vec<LaneAUnit> = Vec::new();

            for (idx, work_id) in remaining_work_ids.iter().enumerate() {
                let Some(decs) = decisions_by_work.get(work_id) else {
                    continue;
                };
                let lane_a_decs: Vec<&decision::Model> = decs
                    .iter()
                    .filter(|d| is_lane_a_field(&d.field_path))
                    .collect();
                if lane_a_decs.is_empty() {
                    continue;
                }
                let Ok(work) = catalog.get(work_id.clone()).await else {
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason: "target work no longer exists".into(),
                    });
                    continue;
                };
                if !work.summary.alive {
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason: "target work is no longer alive".into(),
                    });
                    continue;
                }

                // P1-9: Verify canonical Work identity matches candidate's scoped canonical ID!
                if let Some(mismatch) =
                    self.verify_canonical_work_identity_match(&work, &lane_a_decs, candidates_by_id)
                {
                    self.store
                        .set_target_status(&request.run_id, work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason: mismatch,
                    });
                    continue;
                }

                // Live re-read + per-work drift check against base_value_json & base_body_clock_json.
                let live_body_text = catalog
                    .read_work_body_text(work_id)
                    .await
                    .map_err(catalog_err)?;
                let target_row = targets_by_work.get(work_id);
                let expected_body_version = match target_row {
                    Some(t) => serde_json::from_str::<WorkBodyVersion>(&t.base_body_clock_json)
                        .map_err(|_| Error::Schema)?,
                    None => catalog
                        .work_body_version(work_id)
                        .await
                        .map_err(catalog_err)?,
                };
                if let Some(drift_reason) =
                    detect_scalar_drift(&work, live_body_text.as_deref(), &lane_a_decs)
                {
                    let intent = self
                        .store
                        .create_apply_intent(
                            &request.run_id,
                            work_id,
                            "lane_a",
                            &format!("trove:enrich:drift:{}:{work_id}", request.run_id),
                            &serde_json::to_string(&pinned_graph_ver).unwrap_or_default(),
                            &serde_json::to_string(&expected_body_version).unwrap_or_default(),
                            "[]",
                            None,
                            None,
                            None,
                        )
                        .await?;
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "conflicted",
                            None,
                            Some(Some(drift_reason.clone())),
                        )
                        .await?;
                    self.store
                        .set_target_status(&request.run_id, work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason: drift_reason,
                    });
                    continue;
                }

                let (mut patch, dec_writes) = build_lane_a_patch(&lane_a_decs, candidates_by_id)?;
                patch.suppress_body_summary = summary_decisions.contains(work_id);
                let temp_prefix = format!("ea-{cas_attempt}-{idx}");
                let mut planned = match catalog
                    .plan_work_metadata_patch(
                        work_id,
                        &patch,
                        Some(&expected_body_version),
                        Some(&temp_prefix),
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                        let intent = self
                            .store
                            .create_apply_intent(
                                &request.run_id,
                                work_id,
                                "lane_a",
                                &format!("trove:enrich:body-cas:{}:{work_id}", request.run_id),
                                &serde_json::to_string(&pinned_graph_ver).unwrap_or_default(),
                                &serde_json::to_string(&expected_body_version).unwrap_or_default(),
                                "[]",
                                None,
                                None,
                                None,
                            )
                            .await?;
                        self.store
                            .update_apply_intent_phase(
                                &intent.intent_id,
                                "conflicted",
                                None,
                                Some(Some(err.to_string())),
                            )
                            .await?;
                        self.store
                            .set_target_status(&request.run_id, work_id, "conflict_pending")
                            .await?;
                        report.conflicted_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                            work_item_id: work_id.clone(),
                            reason: err.to_string(),
                        });
                        continue;
                    }
                    Err(err) => return Err(catalog_err(err)),
                };

                plan_revision(
                    &work,
                    &patch,
                    &planned,
                    &decisions_by_work[work_id],
                    candidates_by_id,
                )?
                .append(&mut planned.mutations);
                report.locked_fields_skipped += planned.skipped_locked_fields.len();
                let all_decision_paths: Vec<String> =
                    dec_writes.iter().map(|w| w.field_path.clone()).collect();
                let landed_owner_writes = filter_landed_owner_writes(
                    &dec_writes,
                    &planned.applied_fields,
                    &planned.skipped_locked_fields,
                );
                let unit = LaneAUnit {
                    work_id: work_id.clone(),
                    planned,
                    expected_body_version,
                    all_decision_paths,
                    landed_owner_writes,
                };
                if unit.planned.mutations.is_empty() {
                    if unit.planned.pending_body_text.is_some() {
                        body_only_units.push(unit);
                    }
                } else {
                    snapshots_items.push(work);
                    prepared_units.push((unit, patch, dec_writes));
                }
            }

            // P1-13: Pack Lane A units through `ChangeSummaryBudget`, splitting oversized
            // single Works across independent field sub-patches and isolating indivisible
            // oversized Works as per-work `Conflicted` without aborting the batch!
            let snapshots = ChangeSummaryBudget::snapshots_from_items(snapshots_items.iter());
            let mut packer: ChangeSummaryBatchPacker<LaneAUnit> =
                ChangeSummaryBatchPacker::new(limits).map_err(catalog_err)?;
            for (unit_idx, (unit, patch, dec_writes)) in prepared_units.into_iter().enumerate() {
                let muts = unit.planned.mutations.clone();
                let work_id = unit.work_id.clone();
                let expected_body_ver = unit.expected_body_version.clone();
                if packer.push_with_snapshots(unit, muts, &snapshots).is_ok() {
                    continue;
                }
                // Try splitting this Work's independent field mutations across smaller sub-units.
                let sub_patches = split_lane_a_patch(&patch);
                let mut split_units = Vec::new();
                let mut all_sub_fit = sub_patches.len() > 1;
                if all_sub_fit {
                    for (sub_idx, (sub_fields, sub_patch)) in sub_patches.into_iter().enumerate() {
                        let sub_prefix = format!("ea-{cas_attempt}-{unit_idx}-s{sub_idx}");
                        let mut sub_planned = catalog
                            .plan_work_metadata_patch(
                                &work_id,
                                &sub_patch,
                                Some(&expected_body_ver),
                                Some(&sub_prefix),
                            )
                            .await
                            .map_err(catalog_err)?;
                        let work = snapshots_items
                            .iter()
                            .find(|item| item.summary.id == work_id)
                            .ok_or(Error::Schema)?;
                        plan_revision(
                            work,
                            &sub_patch,
                            &sub_planned,
                            &decisions_by_work[&work_id],
                            candidates_by_id,
                        )?
                        .append(&mut sub_planned.mutations);
                        if sub_planned.mutations.is_empty() {
                            continue;
                        }
                        let mut probe =
                            ChangeSummaryBatchPacker::new(limits).map_err(catalog_err)?;
                        if probe
                            .push_with_snapshots((), sub_planned.mutations.clone(), &snapshots)
                            .is_err()
                        {
                            all_sub_fit = false;
                            break;
                        }
                        let sub_writes: Vec<FieldOwnerWrite> = dec_writes
                            .iter()
                            .filter(|w| sub_fields.contains(&w.field_path))
                            .cloned()
                            .collect();
                        let sub_landed = filter_landed_owner_writes(
                            &sub_writes,
                            &sub_planned.applied_fields,
                            &sub_planned.skipped_locked_fields,
                        );
                        split_units.push(LaneAUnit {
                            work_id: work_id.clone(),
                            planned: sub_planned,
                            expected_body_version: expected_body_ver.clone(),
                            all_decision_paths: sub_fields,
                            landed_owner_writes: sub_landed,
                        });
                    }
                }
                if all_sub_fit && !split_units.is_empty() {
                    for sub_unit in split_units {
                        let sub_muts = sub_unit.planned.mutations.clone();
                        packer
                            .push_with_snapshots(sub_unit, sub_muts, &snapshots)
                            .map_err(catalog_err)?;
                    }
                } else {
                    // Indivisible single mutation exceeds ChangeSummaryBudget: isolate ONLY this Work!
                    self.store
                        .set_target_status(&request.run_id, &work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id,
                        reason: "single work mutation exceeds ChangeSummaryBudget limits".into(),
                    });
                }
            }
            let batches = packer.finish();

            let mut aborted_remaining: Vec<String> = Vec::new();
            let mut committed_works_this_round: BTreeSet<String> = BTreeSet::new();

            for (idx, batch) in batches.into_iter().enumerate() {
                if self.stop.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
                if !aborted_remaining.is_empty() {
                    for (unit, _) in batch.units {
                        aborted_remaining.push(unit.work_id);
                    }
                    continue;
                }
                let current_batch_seq = batch_seq;
                batch_seq += 1;
                let graph_ver_json =
                    serde_json::to_string(&pinned_graph_ver).map_err(|_| Error::Schema)?;
                let flattened = batch.flattened_mutations();
                let cmd_payload =
                    serde_json::to_vec(&(&request.run_id, current_batch_seq, &flattened))
                        .map_err(|_| Error::Schema)?;
                let command_id = format!(
                    "trove:enrich:lane-a:{}:{current_batch_seq}:{}",
                    request.run_id,
                    blake3::hash(&cmd_payload).to_hex()
                );

                // P1-12: Persist full replayable `LaneAPendingPlan` + `FieldOwnerWrite`s in
                // `trove_enrich_apply_intent` (`phase = "pending"`) BEFORE `Library::apply`!
                let mut intent_ids = Vec::with_capacity(batch.units.len());
                for (unit, unit_muts) in &batch.units {
                    let body_hash = unit
                        .planned
                        .pending_body_text
                        .as_deref()
                        .map(|t| blake3::hash(t.as_bytes()).to_hex().to_string());
                    let body_ver_json = serde_json::to_string(&unit.expected_body_version)
                        .map_err(|_| Error::Schema)?;
                    let metas_json = serde_json::to_string(&unit.landed_owner_writes)
                        .map_err(|_| Error::Schema)?;
                    let plan_json = serde_json::to_string(&LaneAPendingPlan {
                        mutations: unit_muts.clone(),
                        created_body_temp_id: unit.planned.created_body_temp_id.clone(),
                        existing_body_id: unit.planned.existing_body_id.clone(),
                        applied_fields: unit.planned.applied_fields.clone(),
                    })
                    .map_err(|_| Error::Schema)?;
                    let intent = self
                        .store
                        .create_apply_intent(
                            &request.run_id,
                            &unit.work_id,
                            "lane_a",
                            &command_id,
                            &graph_ver_json,
                            &body_ver_json,
                            &metas_json,
                            Some(&plan_json),
                            body_hash.as_deref(),
                            unit.planned.pending_body_text.as_deref(),
                        )
                        .await?;
                    intent_ids.push(intent.intent_id);
                }

                // P1-10: Commit graph mutations atomically against the PRE-PLAN pinned version!
                let applied = match library
                    .apply(command_id, Some(pinned_graph_ver.clone()), flattened)
                    .await
                {
                    Ok(a) => a,
                    Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                        for intent_id in &intent_ids {
                            self.store
                                .update_apply_intent_phase(
                                    intent_id,
                                    "superseded",
                                    None,
                                    Some(Some(err.to_string())),
                                )
                                .await?;
                        }
                        for (unit, _) in batch.units {
                            aborted_remaining.push(unit.work_id);
                        }
                        continue;
                    }
                    Err(err) => return Err(catalog_err(err)),
                };
                if !applied.receipt.applied || !applied.receipt.durable {
                    return Err(Error::Conflict);
                }
                pinned_graph_ver = applied.state.applied_version.clone();
                report.lane_a_batches_committed += 1;

                // P1-12 test hook: simulate crash AFTER `Library::apply` landed while
                // `trove_enrich_apply_intent` is STILL in `phase = "pending"`!
                if request.simulate_crash_after_graph_apply_before_intent_update && idx == 0 {
                    report.simulated_crash = true;
                    self.store
                        .update_run_state(
                            &request.run_id,
                            "applying",
                            None,
                            Some(Some(
                                "simulated crash after Library::apply while intent pending".into(),
                            )),
                            &RunStatsDelta::default(),
                        )
                        .await?;
                    return Ok(true);
                }

                // Transition all intents in this batch to `graph_committed` atomically
                // marking non-body decisions applied & recording non-body landed owners!
                let mut resolved_body_ids = Vec::with_capacity(batch.units.len());
                let mut batch_has_pending_body = false;
                for ((unit, _), intent_id) in batch.units.iter().zip(&intent_ids) {
                    let body_id = unit
                        .planned
                        .created_body_temp_id
                        .as_deref()
                        .and_then(|tmp| applied.created_items.get(tmp).cloned())
                        .or_else(|| unit.planned.existing_body_id.clone());
                    if unit.planned.pending_body_text.is_some() {
                        batch_has_pending_body = true;
                    }
                    let non_body_paths: Vec<String> = unit
                        .all_decision_paths
                        .iter()
                        .filter(|p| p.as_str() != "body")
                        .cloned()
                        .collect();
                    let non_body_writes: Vec<FieldOwnerWrite> = unit
                        .landed_owner_writes
                        .iter()
                        .filter(|w| w.field_path != "body")
                        .cloned()
                        .collect();
                    self.store
                        .finalize_apply_intent_tx(
                            intent_id,
                            "graph_committed",
                            Some(body_id.clone()),
                            &request.run_id,
                            &unit.work_id,
                            &non_body_paths,
                            &unit.work_id,
                            &non_body_writes,
                            None,
                        )
                        .await?;
                    resolved_body_ids.push(body_id);
                }

                if request.simulate_crash_after_graph_commit && batch_has_pending_body {
                    report.simulated_crash = true;
                    self.store
                        .update_run_state(
                            &request.run_id,
                            "applying",
                            None,
                            Some(Some("simulated crash after graph_committed".into())),
                            &RunStatsDelta::default(),
                        )
                        .await?;
                    return Ok(true);
                }

                // Finalize any pending `work_body` text writes with guarded lock/detach/CAS!
                for (((unit, _), intent_id), body_id_opt) in batch
                    .units
                    .into_iter()
                    .zip(intent_ids)
                    .zip(resolved_body_ids)
                {
                    let mut body_conflicted = false;
                    let mut conflict_reason = "work_body CAS conflict".to_owned();
                    if let Some(body_text) = unit.planned.pending_body_text.as_deref() {
                        let target_body_id = body_id_opt.as_deref().ok_or(Error::Schema)?;
                        let expected_ver = if unit.planned.created_body_temp_id.is_some() {
                            let live = catalog
                                .work_body_version(&unit.work_id)
                                .await
                                .map_err(catalog_err)?;
                            let empty_hash = blake3::hash(b"").to_hex().to_string();
                            if live.content_blake3 != empty_hash {
                                conflict_reason =
                                    "newly created work_body concurrently modified".into();
                                self.store
                                    .update_apply_intent_phase(
                                        &intent_id,
                                        "conflicted",
                                        None,
                                        Some(Some(conflict_reason.clone())),
                                    )
                                    .await?;
                                body_conflicted = true;
                                None
                            } else {
                                live.body_version
                            }
                        } else {
                            unit.planned.verified_body_version.clone()
                        };

                        if !body_conflicted {
                            match catalog
                                .write_work_body_guarded(
                                    &unit.work_id,
                                    target_body_id,
                                    body_text,
                                    expected_ver.as_ref(),
                                )
                                .await
                            {
                                Ok(_) => {}
                                Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                                    conflict_reason = err.to_string();
                                    self.store
                                        .update_apply_intent_phase(
                                            &intent_id,
                                            "conflicted",
                                            None,
                                            Some(Some(conflict_reason.clone())),
                                        )
                                        .await?;
                                    body_conflicted = true;
                                }
                                Err(err) => return Err(catalog_err(err)),
                            }
                        }
                    }

                    if body_conflicted {
                        self.store
                            .set_target_status(&request.run_id, &unit.work_id, "conflict_pending")
                            .await?;
                        report.conflicted_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                            work_item_id: unit.work_id,
                            reason: conflict_reason,
                        });
                    } else {
                        let body_only_writes: Vec<FieldOwnerWrite> = unit
                            .landed_owner_writes
                            .iter()
                            .filter(|w| w.field_path == "body")
                            .cloned()
                            .collect();
                        let body_only_paths: Vec<String> = unit
                            .all_decision_paths
                            .iter()
                            .filter(|p| p.as_str() == "body")
                            .cloned()
                            .collect();
                        self.store
                            .finalize_apply_intent_tx(
                                &intent_id,
                                "completed",
                                None,
                                &request.run_id,
                                &unit.work_id,
                                &body_only_paths,
                                &unit.work_id,
                                &body_only_writes,
                                Some("applied"),
                            )
                            .await?;
                        if committed_works_this_round.insert(unit.work_id.clone()) {
                            report.applied_works += 1;
                        }
                        report.work_outcomes.push(ApplyWorkOutcome::Applied {
                            work_item_id: unit.work_id,
                            applied_fields: unit.planned.applied_fields,
                        });
                    }
                }
            }

            // Handle body-only updates (pre-existing body item, no graph mutations needed).
            if aborted_remaining.is_empty() {
                for unit in body_only_units {
                    if self.stop.is_cancelled() {
                        report.cancelled = true;
                        break;
                    }
                    let Some(body_text) = unit.planned.pending_body_text.as_deref() else {
                        continue;
                    };
                    let Some(target_body_id) = unit.planned.existing_body_id.as_deref() else {
                        continue;
                    };
                    let body_hash = blake3::hash(body_text.as_bytes()).to_hex().to_string();
                    let graph_ver_json =
                        serde_json::to_string(&pinned_graph_ver).map_err(|_| Error::Schema)?;
                    let body_ver_json = serde_json::to_string(&unit.expected_body_version)
                        .map_err(|_| Error::Schema)?;
                    let metas_json = serde_json::to_string(&unit.landed_owner_writes)
                        .map_err(|_| Error::Schema)?;
                    let intent = self
                        .store
                        .create_apply_intent(
                            &request.run_id,
                            &unit.work_id,
                            "lane_a",
                            &format!("trove:enrich:body-only:{}:{}", request.run_id, unit.work_id),
                            &graph_ver_json,
                            &body_ver_json,
                            &metas_json,
                            None,
                            Some(&body_hash),
                            Some(body_text),
                        )
                        .await?;
                    self.store
                        .update_apply_intent_phase(
                            &intent.intent_id,
                            "graph_committed",
                            Some(Some(target_body_id.to_owned())),
                            None,
                        )
                        .await?;
                    if request.simulate_crash_after_graph_commit {
                        report.simulated_crash = true;
                        return Ok(true);
                    }
                    match catalog
                        .write_work_body_guarded(
                            &unit.work_id,
                            target_body_id,
                            body_text,
                            unit.planned.verified_body_version.as_ref(),
                        )
                        .await
                    {
                        Ok(_) => {
                            self.store
                                .finalize_apply_intent_tx(
                                    &intent.intent_id,
                                    "completed",
                                    None,
                                    &request.run_id,
                                    &unit.work_id,
                                    &unit.all_decision_paths,
                                    &unit.work_id,
                                    &unit.landed_owner_writes,
                                    Some("applied"),
                                )
                                .await?;
                            report.applied_works += 1;
                            report.work_outcomes.push(ApplyWorkOutcome::Applied {
                                work_item_id: unit.work_id,
                                applied_fields: unit.planned.applied_fields,
                            });
                        }
                        Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                            self.store
                                .update_apply_intent_phase(
                                    &intent.intent_id,
                                    "conflicted",
                                    None,
                                    Some(Some(err.to_string())),
                                )
                                .await?;
                            self.store
                                .set_target_status(
                                    &request.run_id,
                                    &unit.work_id,
                                    "conflict_pending",
                                )
                                .await?;
                            report.conflicted_works += 1;
                            report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                                work_item_id: unit.work_id,
                                reason: err.to_string(),
                            });
                        }
                        Err(err) => return Err(catalog_err(err)),
                    }
                }
            }

            if aborted_remaining.is_empty() {
                break;
            }
            aborted_remaining.sort();
            aborted_remaining.dedup();
            if cas_attempt + 1 == MAX_CAS_REPLAN_ATTEMPTS {
                for work_id in aborted_remaining {
                    self.store
                        .set_target_status(&request.run_id, &work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id,
                        reason: "concurrent graph CAS conflict exceeded retry limit".into(),
                    });
                }
                break;
            }
            remaining_work_ids = aborted_remaining;
        }
        Ok(false)
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_lane_b_view_fields(
        &self,
        library: &Library,
        request: &ApplyRequest,
        limits: ChangeSummaryBudgetLimits,
        lane_b_work_ids: &[String],
        decisions_by_work: &BTreeMap<String, Vec<decision::Model>>,
        candidates_by_id: &BTreeMap<String, candidate::Model>,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let catalog = library.catalog();
        let mut remaining_work_ids: Vec<String> = lane_b_work_ids.to_vec();
        let mut batch_seq = 0usize;

        for cas_attempt in 0..MAX_CAS_REPLAN_ATTEMPTS {
            if remaining_work_ids.is_empty() || report.cancelled {
                break;
            }
            // P1-10: Pin `expected_graph_version` BEFORE reading Work snapshots & planning!
            let mut pinned_graph_ver = library.state().await.map_err(catalog_err)?.applied_version;
            let mut snapshots_items: Vec<Item> = Vec::new();
            let mut packer: ChangeSummaryBatchPacker<LaneBUnit> =
                ChangeSummaryBatchPacker::new(limits).map_err(catalog_err)?;
            let mut prepared_units: Vec<(LaneBUnit, Vec<ItemMutation>)> = Vec::new();

            for (idx, work_id) in remaining_work_ids.iter().enumerate() {
                let Some(decs) = decisions_by_work.get(work_id) else {
                    continue;
                };
                let lane_b_decs: Vec<&decision::Model> = decs
                    .iter()
                    .filter(|d| !is_lane_a_field(&d.field_path) && d.field_path != "promote")
                    .collect();
                if lane_b_decs.is_empty() {
                    continue;
                }
                let Ok(work) = catalog.get(work_id.clone()).await else {
                    report.conflicted_works += 1;
                    continue;
                };
                if !work.summary.alive {
                    report.conflicted_works += 1;
                    continue;
                }
                // P1-9: Verify canonical Work identity matches candidate!
                if let Some(mismatch) =
                    self.verify_canonical_work_identity_match(&work, &lane_b_decs, candidates_by_id)
                {
                    self.store
                        .set_target_status(&request.run_id, work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason: mismatch,
                    });
                    continue;
                }
                if let Some(drift_reason) = detect_scalar_drift(&work, None, &lane_b_decs) {
                    self.store
                        .set_target_status(&request.run_id, work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason: drift_reason,
                    });
                    continue;
                }

                let locked = facts::read_locked_fields(&work);
                let (patch, dec_writes, tags, authors) =
                    build_lane_b_patch(&lane_b_decs, candidates_by_id)?;
                let temp_prefix = format!("eb-{cas_attempt}-{idx}");
                let planned = if let Some(refs) = patch.ext_set.get("references") {
                    let row = lane_b_decs
                        .iter()
                        .find(|d| d.field_path == "ext.references")
                        .and_then(|d| d.chosen_candidate_id.as_ref())
                        .and_then(|id| candidates_by_id.get(id))
                        .ok_or(Error::Schema)?;
                    let evidence: super::EnrichmentCandidatePatch =
                        serde_json::from_str(&row.patch_json).map_err(|_| Error::Schema)?;
                    if !super::preview::reference_matches(&work, row, &evidence)
                        || evidence.ext.get("references") != Some(refs)
                    {
                        return Err(Error::Schema);
                    }
                    catalog
                        .plan_provider_work_metadata_patch(
                            work_id,
                            &patch,
                            None,
                            Some(&temp_prefix),
                            evidence.provider_id.as_deref().ok_or(Error::Schema)?,
                        )
                        .await
                } else {
                    catalog
                        .plan_work_metadata_patch(work_id, &patch, None, Some(&temp_prefix))
                        .await
                }
                .map_err(catalog_err)?;
                let mut revision = plan_revision(
                    &work,
                    &patch,
                    &planned,
                    &decisions_by_work[work_id],
                    candidates_by_id,
                )?;
                report.locked_fields_skipped += planned.skipped_locked_fields.len();

                let mut muts = planned.mutations;
                let source_provider = work
                    .properties
                    .get(facts::SOURCE_PROVIDER)
                    .and_then(Value::as_str)
                    .unwrap_or("local");

                let mut applied_fields = planned.applied_fields;
                let mut skipped_fields = planned.skipped_locked_fields;

                if !tags.is_empty() {
                    if facts::is_field_locked(&locked, "tags") {
                        report.locked_fields_skipped += 1;
                        skipped_fields.push("tags".into());
                    } else {
                        append_tag_mutations(
                            library,
                            work_id,
                            source_provider,
                            &tags,
                            &temp_prefix,
                            &mut muts,
                        )
                        .await?;
                        applied_fields.push("tags".into());
                    }
                }
                if !authors.is_empty() {
                    if facts::is_field_locked(&locked, "authors") {
                        report.locked_fields_skipped += 1;
                        skipped_fields.push("authors".into());
                    } else if revision
                        .append_authors(library, source_provider, &authors, &temp_prefix, &mut muts)
                        .await
                        .map_err(catalog_err)?
                    {
                        applied_fields.push("authors".into());
                    }
                }
                revision.append(&mut muts);
                if !muts.is_empty() {
                    let all_decision_paths: Vec<String> =
                        dec_writes.iter().map(|w| w.field_path.clone()).collect();
                    let landed_owner_writes =
                        filter_landed_owner_writes(&dec_writes, &applied_fields, &skipped_fields);
                    snapshots_items.push(work);
                    prepared_units.push((
                        LaneBUnit {
                            work_id: work_id.clone(),
                            all_decision_paths,
                            landed_owner_writes,
                        },
                        muts,
                    ));
                }
            }

            let snapshots = ChangeSummaryBudget::snapshots_from_items(snapshots_items.iter());
            for (unit, muts) in prepared_units {
                let work_id = unit.work_id.clone();
                if packer.push_with_snapshots(unit, muts, &snapshots).is_err() {
                    self.store
                        .set_target_status(&request.run_id, &work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id,
                        reason: "single Lane B work mutation exceeds ChangeSummaryBudget limits"
                            .into(),
                    });
                }
            }
            let batches = packer.finish();
            let mut aborted_remaining: Vec<String> = Vec::new();

            let mut committed_authors = BTreeMap::new();
            for batch in batches {
                if self.stop.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
                if !aborted_remaining.is_empty() {
                    for (unit, _) in batch.units {
                        aborted_remaining.push(unit.work_id);
                    }
                    continue;
                }
                let current_seq = batch_seq;
                batch_seq += 1;
                let mut flattened = batch.flattened_mutations();
                let pending_authors = coalesce_author_creates(&mut flattened, &committed_authors);
                let payload =
                    serde_json::to_vec(&(&request.run_id, "lane-b", current_seq, &flattened))
                        .map_err(|_| Error::Schema)?;
                let command_id = format!(
                    "trove:enrich:lane-b:{}:{current_seq}:{}",
                    request.run_id,
                    blake3::hash(&payload).to_hex()
                );
                let applied = match library
                    .apply(command_id, Some(pinned_graph_ver.clone()), flattened)
                    .await
                {
                    Ok(a) => a,
                    Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                        for (unit, _) in batch.units {
                            aborted_remaining.push(unit.work_id);
                        }
                        continue;
                    }
                    Err(err) => return Err(catalog_err(err)),
                };
                if !applied.receipt.applied || !applied.receipt.durable {
                    return Err(Error::Conflict);
                }
                for (key, temp) in pending_authors {
                    let id = applied.created_items.get(&temp).ok_or(Error::Schema)?;
                    committed_authors.insert(key, id.clone());
                }
                pinned_graph_ver = applied.state.applied_version;
                report.lane_b_batches_committed += 1;
                for (unit, _) in batch.units {
                    let landed_fields: Vec<String> = unit
                        .landed_owner_writes
                        .iter()
                        .map(|w| w.field_path.clone())
                        .collect();
                    self.store
                        .record_landed_decisions_tx(
                            &request.run_id,
                            &unit.work_id,
                            &unit.all_decision_paths,
                            &unit.work_id,
                            &unit.landed_owner_writes,
                            "applied",
                        )
                        .await?;
                    report.applied_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Applied {
                        work_item_id: unit.work_id,
                        applied_fields: landed_fields,
                    });
                }
            }

            if aborted_remaining.is_empty() {
                break;
            }
            aborted_remaining.sort();
            aborted_remaining.dedup();
            if cas_attempt + 1 == MAX_CAS_REPLAN_ATTEMPTS {
                for work_id in aborted_remaining {
                    self.store
                        .set_target_status(&request.run_id, &work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id,
                        reason: "concurrent Lane B graph CAS conflict exceeded retry limit".into(),
                    });
                }
                break;
            }
            remaining_work_ids = aborted_remaining;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_lane_b_promotions(
        &self,
        library: &Library,
        management: Option<&Management>,
        request: &ApplyRequest,
        promote_work_ids: &[String],
        summary_decisions: &BTreeSet<String>,
        decisions_by_work: &BTreeMap<String, Vec<decision::Model>>,
        candidates_by_id: &BTreeMap<String, candidate::Model>,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let catalog = library.catalog();
        let empty_map = BTreeMap::new();
        for work_id in promote_work_ids {
            if self.stop.is_cancelled() {
                report.cancelled = true;
                break;
            }
            let Some(mgmt) = management else {
                report.conflicted_works += 1;
                report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                    work_item_id: work_id.clone(),
                    reason: "Management runtime required for work promotion".into(),
                });
                continue;
            };
            let Some(decs) = decisions_by_work.get(work_id) else {
                continue;
            };
            let Some(promo_dec) = decs.iter().find(|d| d.field_path == "promote") else {
                continue;
            };
            let proposal: PromotionProposal =
                serde_json::from_str(&promo_dec.proposed_value_json).map_err(|_| Error::Schema)?;

            // Combine ALL winning Lane A + Lane B scalar/ext/body/aliases decisions for
            // post-promotion metadata landing (covering BOTH Branch 2 & Branch 3!).
            let non_promo_decs: Vec<&decision::Model> =
                decs.iter().filter(|d| d.field_path != "promote").collect();
            let (mut post_patch, dec_writes, tags, authors) =
                build_combined_patch(&non_promo_decs, candidates_by_id)?;
            post_patch.suppress_body_summary = summary_decisions.contains(work_id);
            let artifact_map = request
                .promotion_artifact_maps
                .get(work_id)
                .unwrap_or(&empty_map);

            let promo_outcome = Box::pin(mgmt.promote_work(WorkPromotionRequest {
                workspace_id: &library.space().workspace_id,
                source_work_id: work_id,
                provider: &proposal.provider_id,
                target_work_external_id: &proposal.target_work_external_id,
                artifact_media_map: artifact_map,
                work_title: post_patch.title.as_deref(),
                artifact_metadata_json: None,
                post_promotion_patch: Some(&post_patch),
                view: None,
                account_scope: proposal.account_scope.as_deref(),
                policy: &self.promotion_policy,
                dry_run: false,
            }))
            .await?;

            match promo_outcome {
                WorkPromotionOutcome::Promoted {
                    canonical_work_id,
                    metadata_applied_fields,
                    metadata_skipped_locked_fields,
                    ..
                } => {
                    report.locked_fields_skipped += metadata_skipped_locked_fields.len();
                    let mut all_applied_fields = metadata_applied_fields.clone();
                    let mut all_skipped_fields = metadata_skipped_locked_fields;

                    // Also land winning tags & authors onto the surviving canonical Work UUID
                    // (respecting CRDT `trove:locked_fields`!).
                    if !tags.is_empty() || !authors.is_empty() {
                        let pinned_ver =
                            library.state().await.map_err(catalog_err)?.applied_version;
                        let canonical_work = catalog
                            .get(canonical_work_id.clone())
                            .await
                            .map_err(catalog_err)?;
                        let locked = facts::read_locked_fields(&canonical_work);
                        let mut rel_muts = Vec::new();
                        if !tags.is_empty() {
                            if facts::is_field_locked(&locked, "tags") {
                                report.locked_fields_skipped += 1;
                                all_skipped_fields.push("tags".into());
                            } else {
                                append_tag_mutations(
                                    library,
                                    &canonical_work_id,
                                    &proposal.provider_id,
                                    &tags,
                                    "promo",
                                    &mut rel_muts,
                                )
                                .await?;
                                all_applied_fields.push("tags".into());
                            }
                        }
                        if !authors.is_empty() {
                            if facts::is_field_locked(&locked, "authors") {
                                report.locked_fields_skipped += 1;
                                all_skipped_fields.push("authors".into());
                            } else {
                                let mut revision = MetadataRevision::new(&canonical_work);
                                if revision
                                    .append_authors(
                                        library,
                                        &proposal.provider_id,
                                        &authors,
                                        "promo",
                                        &mut rel_muts,
                                    )
                                    .await
                                    .map_err(catalog_err)?
                                {
                                    revision.append(&mut rel_muts);
                                    all_applied_fields.push("authors".into());
                                }
                            }
                        }
                        if !rel_muts.is_empty() {
                            let cmd = format!(
                                "trove:enrich:promo-rels:{}:{canonical_work_id}",
                                request.run_id
                            );
                            library
                                .apply(cmd, Some(pinned_ver), rel_muts)
                                .await
                                .map_err(catalog_err)?;
                        }
                    }

                    // P1-16: Record `trove_enrich_field_owner` strictly on the SURVIVING
                    // `canonical_work_id` UUID (NOT retired `work_id`) AND ONLY for fields
                    // that actually landed (excluding all locked/skipped fields), while
                    // marking all decision rows on `work_id` applied in ONE transaction!
                    let mut all_decision_paths: Vec<String> =
                        dec_writes.iter().map(|w| w.field_path.clone()).collect();
                    all_decision_paths.push("promote".into());

                    let mut landed_owner_writes = filter_landed_owner_writes(
                        &dec_writes,
                        &all_applied_fields,
                        &all_skipped_fields,
                    );
                    landed_owner_writes.push(FieldOwnerWrite {
                        field_path: "promote".into(),
                        owner: format!("provider:{}", proposal.provider_id),
                        source_tier: MetadataSourceTier::Official,
                        confidence_bps: proposal.confidence_bps,
                    });

                    self.store
                        .record_landed_decisions_tx(
                            &request.run_id,
                            work_id,
                            &all_decision_paths,
                            &canonical_work_id,
                            &landed_owner_writes,
                            "applied",
                        )
                        .await?;
                    report.promoted_works += 1;
                    report.applied_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Promoted {
                        source_work_id: work_id.clone(),
                        canonical_work_id,
                        metadata_applied_fields,
                    });
                }
                WorkPromotionOutcome::SuppressedByDeletion { .. } => {
                    self.store
                        .record_landed_decisions_tx(
                            &request.run_id,
                            work_id,
                            &["promote".to_owned()],
                            work_id,
                            &[],
                            "skipped",
                        )
                        .await?;
                    report.suppressed_promotions += 1;
                    report
                        .work_outcomes
                        .push(ApplyWorkOutcome::SuppressedByDeletion {
                            work_item_id: work_id.clone(),
                        });
                }
                WorkPromotionOutcome::Conflict { reason, .. } => {
                    self.store
                        .set_target_status(&request.run_id, work_id, "conflict_pending")
                        .await?;
                    report.conflicted_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                        work_item_id: work_id.clone(),
                        reason,
                    });
                }
                WorkPromotionOutcome::DryRun { .. } => {}
            }
        }
        Ok(())
    }

    /// P1-9: Before applying an in-place refresh onto an existing canonical Work, verify
    /// that every winning `provider_lookup` candidate's scoped canonical Work external ID
    /// matches the live Work's `trove:external_id`.
    fn verify_canonical_work_identity_match(
        &self,
        work: &Item,
        decisions: &[&decision::Model],
        candidates: &BTreeMap<String, candidate::Model>,
    ) -> Option<String> {
        let ext_raw = work
            .properties
            .get(EXTERNAL_ID_PROPERTY)
            .and_then(Value::as_str)?;
        let Ok((live_ns, live_val)) = serde_json::from_str::<(String, String)>(ext_raw) else {
            return None;
        };
        let base_provider = live_ns.split(':').next().unwrap_or(&live_ns);
        // Non-canonical local/browser/legacy-shell works can still receive in-place metadata
        // enrichment (e.g. `pure_meta_only = true`); only enforce canonical equality on
        // genuine canonical provider Works.
        if identity::is_local_provider(base_provider)
            || identity::is_browser_provider(base_provider)
            || identity::canonical_provider_slug(base_provider)
                .ok()
                .is_some_and(|slug| self.promotion_policy.legacy_import_shells().contains(&slug))
        {
            return None;
        }
        let Ok(live_key) = (ExternalId {
            namespace: live_ns,
            value: live_val,
        })
        .key() else {
            return None;
        };

        for dec in decisions {
            let Some(cand) = dec
                .chosen_candidate_id
                .as_deref()
                .and_then(|id| candidates.get(id))
            else {
                continue;
            };
            if cand.source_kind != "provider_lookup" {
                continue;
            }
            let Ok(patch) =
                serde_json::from_str::<super::EnrichmentCandidatePatch>(&cand.patch_json)
            else {
                return Some("invalid candidate patch on canonical work refresh".into());
            };
            let (Some(cand_prov), Some(cand_ext_val)) = (
                patch.provider_id.as_deref(),
                patch.canonical_work_external_id.as_deref(),
            ) else {
                continue;
            };
            let Ok(scope) = identity::AccountScope::from_optional(patch.account_scope.as_deref())
            else {
                return Some("invalid candidate account scope on canonical work refresh".into());
            };
            let Ok(cand_ns) = identity::canonical_publication_provider(cand_prov) else {
                return Some("invalid candidate provider on canonical work refresh".into());
            };
            let Ok(cand_key) = identity::scoped_work_external_id(
                cand_prov,
                &scope,
                &ExternalId {
                    namespace: cand_ns.clone(),
                    value: cand_ext_val.to_owned(),
                },
            )
            .and_then(|ext| ext.key()) else {
                return Some(
                    "invalid candidate canonical identity on canonical work refresh".into(),
                );
            };
            // Account-authenticated metadata lookups (`AccountScope::Account(_)`)
            // may refresh an existing shared/unscoped canonical Work of the exact
            // same provider and canonical `value` (e.g. subscription-published
            // works stored without an account suffix), while cross-account,
            // cross-provider, cross-work, and unauthenticated-over-scoped
            // mismatches remain strictly rejected.
            let shared_matches_live = matches!(scope, identity::AccountScope::Account(_))
                && identity::scoped_work_external_id(
                    cand_prov,
                    &identity::AccountScope::Shared,
                    &ExternalId {
                        namespace: cand_ns,
                        value: cand_ext_val.to_owned(),
                    },
                )
                .and_then(|ext| ext.key())
                .is_ok_and(|shared_key| shared_key == live_key);
            if cand_key != live_key && !shared_matches_live {
                return Some(format!(
                    "candidate canonical identity does not match live canonical work on field '{}'",
                    dec.field_path
                ));
            }
        }
        None
    }

    async fn lane_a_unapplied_paths_for_work(
        &self,
        run_id: &str,
        work_id: &str,
    ) -> Result<Vec<String>> {
        let decs = self.store.list_decisions(run_id).await?;
        Ok(decs
            .into_iter()
            .filter(|d| {
                d.work_item_id == work_id
                    && d.applied_run_id.is_none()
                    && is_lane_a_field(&d.field_path)
                    && matches!(d.action.as_str(), "auto_apply" | "manual_apply")
            })
            .map(|d| d.field_path)
            .collect())
    }
}

/// P1-16: Keep ONLY `FieldOwnerWrite` entries for fields that ACTUALLY landed in
/// the live catalog (strictly excluding every locked/skipped field!).
fn filter_landed_owner_writes(
    writes: &[FieldOwnerWrite],
    applied_fields: &[String],
    skipped_locked_fields: &[String],
) -> Vec<FieldOwnerWrite> {
    let applied: BTreeSet<&str> = applied_fields.iter().map(String::as_str).collect();
    let skipped: BTreeSet<&str> = skipped_locked_fields.iter().map(String::as_str).collect();
    writes
        .iter()
        .filter(|w| {
            let p = w.field_path.as_str();
            if skipped.contains(p) {
                return false;
            }
            if let Some(ext_key) = p.strip_prefix("ext.") {
                if skipped.contains("ext") || skipped.contains(p) {
                    return false;
                }
                return applied.contains(p) || applied.contains("ext") || applied.contains(ext_key);
            }
            applied.contains(p)
        })
        .cloned()
        .collect()
}

/// P1-13: Split a single Work's Lane A `WorkMetadataPatch` into independent
/// field sub-patches so an oversized Work can still pack cleanly across multiple
/// `ChangeSummaryBudget` batches whenever each individual field mutation fits.
fn split_lane_a_patch(patch: &WorkMetadataPatch) -> Vec<(Vec<String>, WorkMetadataPatch)> {
    let mut out = Vec::new();
    if let Some(summary) = &patch.summary {
        out.push((
            vec!["summary".into()],
            WorkMetadataPatch {
                summary: Some(summary.clone()),
                ..Default::default()
            },
        ));
    }
    if let Some(note) = &patch.user_note {
        out.push((
            vec!["user_note".into()],
            WorkMetadataPatch {
                user_note: Some(note.clone()),
                ..Default::default()
            },
        ));
    }
    for (k, v) in &patch.ext_set {
        let mut ext_set = serde_json::Map::new();
        ext_set.insert(k.clone(), v.clone());
        out.push((
            vec![format!("ext.{k}")],
            WorkMetadataPatch {
                ext_set,
                ..Default::default()
            },
        ));
    }
    let has_body = !matches!(patch.body, WorkBodyPatch::Unchanged);
    if has_body || patch.body_format.is_some() {
        let mut fields = Vec::new();
        if patch.body_format.is_some() {
            fields.push("body_format".into());
        }
        if has_body {
            fields.push("body".into());
        }
        out.push((
            fields,
            WorkMetadataPatch {
                body: patch.body.clone(),
                suppress_body_summary: patch.suppress_body_summary,
                body_format: patch.body_format.clone(),
                ..Default::default()
            },
        ));
    }
    out
}

pub(crate) fn is_lane_a_field(field_path: &str) -> bool {
    (field_path.starts_with("ext.") && field_path != "ext.references")
        || matches!(
            field_path,
            "summary" | "body" | "body_format" | "user_note" | "locked_fields"
        )
}

fn detect_scalar_drift(
    work: &Item,
    live_body_text: Option<&str>,
    decisions: &[&decision::Model],
) -> Option<String> {
    for dec in decisions {
        if matches!(
            dec.field_path.as_str(),
            "aliases" | "tags" | "authors" | "promote"
        ) {
            continue;
        }
        let Ok(expected_base) = serde_json::from_str::<Value>(&dec.base_value_json) else {
            continue;
        };
        let live_val = read_live_scalar_value(work, live_body_text, &dec.field_path);
        if live_val != expected_base {
            return Some(format!(
                "concurrent modification detected on field '{}' between preview and apply",
                dec.field_path
            ));
        }
    }
    None
}

fn decision_owner_write(
    dec: &decision::Model,
    candidates: &BTreeMap<String, candidate::Model>,
) -> Result<FieldOwnerWrite> {
    let (owner, tier, conf) = match dec
        .chosen_candidate_id
        .as_deref()
        .and_then(|id| candidates.get(id))
    {
        Some(cand) => (
            cand.source_id.clone(),
            parse_source_tier(&cand.source_tier)?,
            cand.confidence_bps.clamp(0, 10_000) as u16,
        ),
        None => ("enrichment".to_owned(), MetadataSourceTier::Fallback, 8_500),
    };
    Ok(FieldOwnerWrite {
        field_path: dec.field_path.clone(),
        owner,
        source_tier: tier,
        confidence_bps: conf,
    })
}

fn build_lane_a_patch(
    decisions: &[&decision::Model],
    candidates: &BTreeMap<String, candidate::Model>,
) -> Result<(WorkMetadataPatch, Vec<FieldOwnerWrite>)> {
    let mut patch = WorkMetadataPatch::default();
    let mut writes = Vec::new();
    for dec in decisions {
        let val: Value =
            serde_json::from_str(&dec.proposed_value_json).map_err(|_| Error::Schema)?;
        if let Some(ext_key) = dec.field_path.strip_prefix("ext.") {
            patch.ext_set.insert(ext_key.to_owned(), val);
        } else {
            match dec.field_path.as_str() {
                "summary" => {
                    if let Some(s) = val.as_str() {
                        patch.summary = Some(s.to_owned());
                    }
                }
                "body" => {
                    if let Some(s) = val.as_str() {
                        patch.body = WorkBodyPatch::Set { text: s.to_owned() };
                    }
                }
                "body_format" => {
                    if let Some(s) = val.as_str() {
                        patch.body_format = Some(s.to_owned());
                    }
                }
                "user_note" => {
                    if let Some(s) = val.as_str() {
                        patch.user_note = Some(s.to_owned());
                    }
                }
                _ => continue,
            }
        }
        writes.push(decision_owner_write(dec, candidates)?);
    }
    Ok((patch, writes))
}

type PatchBundle = (
    WorkMetadataPatch,
    Vec<FieldOwnerWrite>,
    Vec<EnrichmentTag>,
    Vec<EnrichmentAuthor>,
);

fn build_lane_b_patch(
    decisions: &[&decision::Model],
    candidates: &BTreeMap<String, candidate::Model>,
) -> Result<PatchBundle> {
    let mut patch = WorkMetadataPatch::default();
    let mut writes = Vec::new();
    let mut tags = Vec::new();
    let mut authors = Vec::new();
    for dec in decisions {
        let val: Value =
            serde_json::from_str(&dec.proposed_value_json).map_err(|_| Error::Schema)?;
        match dec.field_path.as_str() {
            "ext.references" => {
                patch.ext_set.insert("references".to_owned(), val);
            }
            "title" => {
                if let Some(s) = val.as_str() {
                    patch.title = Some(s.to_owned());
                }
            }
            "published_at" => {
                if let Some(ms) = val.as_i64() {
                    patch.published_at_ms = Some(ms);
                } else if let Some(s) = val.as_str() {
                    patch.published_at = Some(s.to_owned());
                }
            }
            "source_url" => {
                if let Some(s) = val.as_str() {
                    patch.source_url = Some(s.to_owned());
                }
            }
            "aliases" => {
                let list: Vec<String> = serde_json::from_value(val).map_err(|_| Error::Schema)?;
                patch.aliases = Some(list);
            }
            "tags" => {
                tags = serde_json::from_value(val).map_err(|_| Error::Schema)?;
            }
            "authors" => {
                authors = serde_json::from_value(val).map_err(|_| Error::Schema)?;
            }
            _ => continue,
        }
        writes.push(decision_owner_write(dec, candidates)?);
    }
    Ok((patch, writes, tags, authors))
}

fn build_combined_patch(
    decisions: &[&decision::Model],
    candidates: &BTreeMap<String, candidate::Model>,
) -> Result<PatchBundle> {
    let lane_a_decs: Vec<&decision::Model> = decisions
        .iter()
        .copied()
        .filter(|d| is_lane_a_field(&d.field_path))
        .collect();
    let lane_b_decs: Vec<&decision::Model> = decisions
        .iter()
        .copied()
        .filter(|d| !is_lane_a_field(&d.field_path) && d.field_path != "promote")
        .collect();
    let (mut combined, mut writes) = build_lane_a_patch(&lane_a_decs, candidates)?;
    let (b_patch, b_writes, tags, authors) = build_lane_b_patch(&lane_b_decs, candidates)?;
    combined.ext_set.extend(b_patch.ext_set);
    combined.title = b_patch.title;
    combined.published_at = b_patch.published_at;
    combined.published_at_ms = b_patch.published_at_ms;
    combined.source_url = b_patch.source_url;
    combined.aliases = b_patch.aliases;
    writes.extend(b_writes);
    Ok((combined, writes, tags, authors))
}

pub(crate) async fn append_tag_mutations(
    library: &Library,
    work_id: &str,
    provider: &str,
    tags: &[EnrichmentTag],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
) -> Result<()> {
    let catalog = library.catalog();
    let source_provider =
        identity::canonical_provider_slug(provider).unwrap_or_else(|_| provider.to_owned());
    let namespace =
        identity::canonical_publication_provider(provider).unwrap_or_else(|_| provider.to_owned());

    let existing_edges = library
        .query(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::Children {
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
    let existing_tag_ids: BTreeSet<String> = existing_edges
        .entries
        .into_iter()
        .filter(|e| e.item.alive)
        .map(|e| e.item.id)
        .collect();

    for (idx, tag) in tags.iter().enumerate() {
        facts::validate_public_text(&tag.key, "enrichment tag key").map_err(catalog_err)?;
        let value = match tag.namespace.as_deref() {
            Some(ns) if !ns.trim().is_empty() => format!("{}:{}", ns.trim(), tag.key.trim()),
            _ => tag.key.trim().to_owned(),
        };
        let ext_id = ExternalId {
            namespace: namespace.clone(),
            value,
        };
        let lookup = catalog
            .lookup(Some(TAG_TYPE.into()), ext_id.clone(), String::new(), 2)
            .await
            .map_err(catalog_err)?;
        let tag_ref = if let Some(found) = lookup.entries.first() {
            if existing_tag_ids.contains(&found.item.id) {
                continue;
            }
            ItemRef::Id(found.item.id.clone())
        } else {
            let temp_id = format!("{temp_prefix}-tag-{idx}");
            let mut props = ItemProperties::from([(
                facts::SOURCE_PROVIDER.into(),
                Value::String(source_provider.clone()),
            )]);
            if !tag.aliases.is_empty() {
                props.insert(
                    facts::ALIASES_PROPERTY.into(),
                    serde_json::json!(tag.aliases),
                );
            }
            let title = tag
                .display_name
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&tag.key)
                .to_owned();
            mutations.push(
                record_mutation(
                    temp_id.clone(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title,
                        external_id: Some(ext_id),
                        properties: props,
                    },
                )
                .map_err(catalog_err)?,
            );
            ItemRef::Temp(temp_id)
        };
        mutations.push(
            assertion_mutation(
                format!("{temp_prefix}-tag-edge-{idx}"),
                WORK_TAG_RELATION.into(),
                ItemRef::Id(work_id.to_owned()),
                tag_ref,
                Assertion {
                    source: format!("enrichment:{source_provider}"),
                    confirmed: true,
                    role: None,
                    properties: ItemProperties::new(),
                },
            )
            .map_err(catalog_err)?,
        );
    }
    Ok(())
}

// Pack self-contained units first so rejected works cannot supply a temp ID.
// Only coalesce new public identities by their full (namespace, value) key.
// Each authored edge keeps its work, role and source.
fn coalesce_author_creates(
    mutations: &mut Vec<ItemMutation>,
    committed: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut pending = BTreeMap::<String, String>::new();
    let mut redirects = BTreeMap::new();
    mutations.retain_mut(|mutation| {
        match mutation {
            ItemMutation::Create {
                temp_id,
                types,
                properties,
                ..
            } if types.iter().any(|ty| ty == PUBLIC_IDENTITY_TYPE) => {
                let Some(key) = properties.get(EXTERNAL_ID_PROPERTY).and_then(Value::as_str) else {
                    return true;
                };
                let target = if let Some(id) = committed.get(key) {
                    ItemRef::Id(id.clone())
                } else if let Some(temp) = pending.get(key) {
                    ItemRef::Temp(temp.clone())
                } else {
                    pending.insert(key.to_owned(), temp_id.clone());
                    return true;
                };
                redirects.insert(temp_id.clone(), target);
                return false;
            }
            ItemMutation::Link {
                relation, parent, ..
            } if relation == AUTHORED_RELATION => {
                if let ItemRef::Temp(temp) = parent
                    && let Some(target) = redirects.get(temp)
                {
                    *parent = target.clone();
                }
            }
            _ => {}
        }
        true
    });
    pending
}

pub(crate) async fn append_author_mutations(
    library: &Library,
    work_id: &str,
    provider: &str,
    authors: &[EnrichmentAuthor],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
) -> Result<()> {
    trove_core::library::media::metadata::append_author_mutations(
        library,
        work_id,
        provider,
        authors,
        temp_prefix,
        mutations,
    )
    .await
    .map_err(catalog_err)
}

// Use only the two explicitly proposed scalar values. A body write may also
// project a truncated summary, but undoing a scalar must never roll back a body.
fn plan_revision<'a>(
    work: &'a Item,
    patch: &WorkMetadataPatch,
    planned: &PlannedWorkMetadataPatch,
    decisions: &[decision::Model],
    candidates: &BTreeMap<String, candidate::Model>,
) -> Result<MetadataRevision<'a>> {
    let mut revision = MetadataRevision::new(work);
    for (path, field, text) in [
        ("title", MetadataField::Title, patch.title.as_deref()),
        (
            "summary",
            MetadataField::Summary,
            patch.summary.as_deref().map(facts::truncate_summary),
        ),
    ] {
        let Some(text) = text else {
            continue;
        };
        if !planned.applied_fields.iter().any(|name| name == path) {
            continue;
        }
        let Some(candidate) = decisions
            .iter()
            .find(|d| d.field_path == path)
            .and_then(|d| d.chosen_candidate_id.as_ref())
            .and_then(|id| candidates.get(id))
        else {
            continue;
        };
        revision
            .capture(
                field,
                text,
                &candidate.source_id,
                &candidate.candidate_digest,
            )
            .map_err(catalog_err)?;
    }
    Ok(revision)
}
