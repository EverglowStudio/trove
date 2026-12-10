//! Stage 4 (`apply`): Live re-read, per-work concurrent drift detection,
//! `trove_enrich_apply_intent` crash-resumable ledger, `ChangeSummaryBudget`
//! dual-lane batch packing (Lane A pure-meta `Scope::Unchanged` + Lane B view/promotion),
//! and idempotent `--resume` recovery.

use super::{
    ApplyReport, ApplyRequest, ApplyWorkOutcome, EnrichmentAuthor, EnrichmentEngine, EnrichmentTag,
    PromotionProposal,
    entities::decision,
    preview::read_live_scalar_value,
    store::{RunStatsDelta, parse_source_tier},
};
use crate::{
    Error, Management, Result,
    recently_deleted::{WorkPromotionOutcome, WorkPromotionRequest},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemMutation, ItemProperties, ItemRef, Library,
    catalog::{
        AUTHORED_RELATION, Assertion, ChangeSummaryBatchPacker, ChangeSummaryBudget, ExternalId,
        PUBLIC_IDENTITY_TYPE, Record, TAG_TYPE, WORK_TAG_RELATION, assertion_mutation, facts,
        identity,
        projection::{PlannedWorkMetadataPatch, WorkBodyPatch, WorkBodyVersion, WorkMetadataPatch},
        record_mutation,
    },
};
use trove_integration_protocol::MetadataSourceTier;

fn catalog_err(err: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(err))
}

#[derive(Clone)]
struct DecisionMeta {
    field_path: String,
    owner: String,
    tier: MetadataSourceTier,
    confidence_bps: u16,
}

struct LaneAUnit {
    work_id: String,
    planned: PlannedWorkMetadataPatch,
    expected_body_version: WorkBodyVersion,
    body_format: Option<String>,
    decisions: Vec<DecisionMeta>,
}

struct LaneBUnit {
    work_id: String,
    decisions: Vec<DecisionMeta>,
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
        let _run = self.store.require_run(&request.run_id).await?;
        let limits = request.budget_limits.unwrap_or_default();
        limits.validate().map_err(catalog_err)?;

        let mut report = ApplyReport {
            run_id: request.run_id.clone(),
            ..Default::default()
        };

        // Step 0: Crash resume (`resume = true`) — recover `graph_committed` intents!
        if request.resume {
            Box::pin(self.apply_resume_graph_committed(library, &request, &mut report)).await?;
        }

        // Step 1: Load unapplied actionable decisions and group by work_item_id.
        let all_decisions = self.store.list_decisions(&request.run_id).await?;
        let candidates_by_id: BTreeMap<String, super::entities::candidate::Model> = self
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
        for dec in all_decisions {
            if dec.applied_run_id.is_some() {
                continue;
            }
            if !matches!(dec.action.as_str(), "auto_apply" | "manual_apply") {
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
            let has_promote = !request.pure_meta_only
                && decs.iter().any(|d| d.field_path == "promote");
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

        // Step 2: Lane A — Pure Metadata Slow Batch packed via ChangeSummaryBudget.
        if !lane_a_work_ids.is_empty() {
            let crashed = Box::pin(self.apply_lane_a_pure_meta(
                library,
                &request,
                limits,
                &lane_a_work_ids,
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
                &decisions_by_work,
                &candidates_by_id,
                &mut report,
            ))
            .await?;
        }

        let next_state = if report.cancelled {
            "cancelled"
        } else {
            "completed"
        };
        self.store
            .update_run_state(
                &request.run_id,
                next_state,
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

        Ok(report)
    }

    async fn apply_resume_graph_committed(
        &self,
        library: &Library,
        request: &ApplyRequest,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let catalog = library.catalog();
        {
            let pending_resume = self
                .store
                .list_apply_intents_by_phase(&request.run_id, "graph_committed")
                .await?;
            for intent in pending_resume {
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
                    let live_body = catalog
                        .work_body_version(&intent.work_item_id)
                        .await
                        .map_err(catalog_err)?;

                    if live_body.content_blake3 == expected_hash {
                        // Already landed before crash — mark completed idempotently.
                        self.store
                            .update_apply_intent_phase(&intent.intent_id, "completed", None, Some(None))
                            .await?;
                        self.mark_all_lane_a_decisions_applied(&request.run_id, &intent.work_item_id)
                            .await?;
                        self.store
                            .set_target_status(&request.run_id, &intent.work_item_id, "applied")
                            .await?;
                        report.resumed_intents_completed += 1;
                        report.applied_works += 1;
                        continue;
                    }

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
                        report.conflicted_works += 1;
                        continue;
                    };

                    // Positive CAS check on resume:
                    // - If the body was newly created in the committed graph batch, it must still be empty.
                    // - If the body existed prior to this run, its frontier & digest must still match `expected_body`.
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
                        report.conflicted_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                            work_item_id: intent.work_item_id,
                            reason: "concurrent work_body edit detected during resume".into(),
                        });
                        continue;
                    }

                    match catalog
                        .write_work_body_text(target_body_id, text, live_body.body_version.as_ref())
                        .await
                    {
                        Ok(_) => {
                            self.store
                                .update_apply_intent_phase(
                                    &intent.intent_id,
                                    "completed",
                                    Some(Some(target_body_id.to_owned())),
                                    Some(None),
                                )
                                .await?;
                            self.mark_all_lane_a_decisions_applied(
                                &request.run_id,
                                &intent.work_item_id,
                            )
                            .await?;
                            self.store
                                .set_target_status(&request.run_id, &intent.work_item_id, "applied")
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
                        .update_apply_intent_phase(&intent.intent_id, "completed", None, Some(None))
                        .await?;
                    report.resumed_intents_completed += 1;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_lane_a_pure_meta(
        &self,
        library: &Library,
        request: &ApplyRequest,
        limits: trove_core::library::catalog::ChangeSummaryBudgetLimits,
        lane_a_work_ids: &[String],
        decisions_by_work: &BTreeMap<String, Vec<decision::Model>>,
        candidates_by_id: &BTreeMap<String, super::entities::candidate::Model>,
        targets_by_work: &BTreeMap<String, super::entities::target::Model>,
        report: &mut ApplyReport,
    ) -> Result<bool> {
        let catalog = library.catalog();
        {
            let mut snapshots_items: Vec<Item> = Vec::new();
            let mut lane_a_units: Vec<LaneAUnit> = Vec::new();
            let mut body_only_units: Vec<LaneAUnit> = Vec::new();

            for (idx, work_id) in lane_a_work_ids.iter().enumerate() {
                let Some(decs) = decisions_by_work.get(work_id) else {
                    continue;
                };
                let lane_a_decs: Vec<&decision::Model> = decs
                    .iter()
                    .filter(|d| is_lane_a_field(&d.field_path))
                    .collect();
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

                // Live re-read + per-work drift check against base_value_json and base_body_clock_json.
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
                    let live_graph_ver = library.state().await.map_err(catalog_err)?.applied_version;
                    let intent = self
                        .store
                        .create_apply_intent(
                            &request.run_id,
                            work_id,
                            &format!("trove:enrich:drift:{}:{work_id}", request.run_id),
                            &serde_json::to_string(&live_graph_ver).unwrap_or_default(),
                            &serde_json::to_string(&expected_body_version).unwrap_or_default(),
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

                let (patch, dec_metas) = build_lane_a_patch(&lane_a_decs, candidates_by_id)?;
                let temp_prefix = format!("ea-{idx}");
                let planned = match catalog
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
                        let live_graph_ver =
                            library.state().await.map_err(catalog_err)?.applied_version;
                        let intent = self
                            .store
                            .create_apply_intent(
                                &request.run_id,
                                work_id,
                                &format!("trove:enrich:body-cas:{}:{work_id}", request.run_id),
                                &serde_json::to_string(&live_graph_ver).unwrap_or_default(),
                                &serde_json::to_string(&expected_body_version).unwrap_or_default(),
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

                report.locked_fields_skipped += planned.skipped_locked_fields.len();
                let unit = LaneAUnit {
                    work_id: work_id.clone(),
                    planned,
                    expected_body_version,
                    body_format: patch.body_format.clone(),
                    decisions: dec_metas,
                };
                if unit.planned.mutations.is_empty() {
                    if unit.planned.pending_body_text.is_some() {
                        body_only_units.push(unit);
                    }
                } else {
                    snapshots_items.push(work);
                    lane_a_units.push(unit);
                }
            }

            // Pack all Lane A mutation units through `ChangeSummaryBudget`!
            let snapshots = ChangeSummaryBudget::snapshots_from_items(snapshots_items.iter());
            let mut packer = ChangeSummaryBatchPacker::new(limits).map_err(catalog_err)?;
            for unit in lane_a_units {
                let muts = unit.planned.mutations.clone();
                packer
                    .push_with_snapshots(unit, muts, &snapshots)
                    .map_err(catalog_err)?;
            }
            let batches = packer.finish();

            for (batch_idx, batch) in batches.into_iter().enumerate() {
                if self.stop.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
                let batch_observed_version =
                    library.state().await.map_err(catalog_err)?.applied_version;
                let graph_ver_json =
                    serde_json::to_string(&batch_observed_version).map_err(|_| Error::Schema)?;
                let flattened = batch.flattened_mutations();
                let cmd_payload =
                    serde_json::to_vec(&(&request.run_id, batch_idx, &flattened))
                        .map_err(|_| Error::Schema)?;
                let command_id = format!(
                    "trove:enrich:lane-a:{}:{batch_idx}:{}",
                    request.run_id,
                    blake3::hash(&cmd_payload).to_hex()
                );

                // Persist `trove_enrich_apply_intent` (`phase = "pending"`) BEFORE `Library::apply`.
                let mut intent_ids = Vec::with_capacity(batch.units.len());
                for (unit, _) in &batch.units {
                    let body_hash = unit
                        .planned
                        .pending_body_text
                        .as_deref()
                        .map(|t| blake3::hash(t.as_bytes()).to_hex().to_string());
                    let body_ver_json = serde_json::to_string(&unit.expected_body_version)
                        .map_err(|_| Error::Schema)?;
                    let intent = self
                        .store
                        .create_apply_intent(
                            &request.run_id,
                            &unit.work_id,
                            &command_id,
                            &graph_ver_json,
                            &body_ver_json,
                            body_hash.as_deref(),
                            unit.planned.pending_body_text.as_deref(),
                        )
                        .await?;
                    intent_ids.push(intent.intent_id);
                }

                // Commit graph mutations atomically via `Library::apply`.
                let applied = library
                    .apply(command_id, Some(batch_observed_version), flattened)
                    .await
                    .map_err(catalog_err)?;
                if !applied.receipt.applied || !applied.receipt.durable {
                    return Err(Error::Conflict);
                }
                report.lane_a_batches_committed += 1;

                // Transition all intents in this batch to `graph_committed`, and mark all
                // graph-only (non-body) Lane A decisions as applied immediately because their
                // graph mutations are already durable in the catalog!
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
                    self.store
                        .update_apply_intent_phase(
                            intent_id,
                            "graph_committed",
                            Some(body_id.clone()),
                            None,
                        )
                        .await?;
                    let non_body_metas: Vec<DecisionMeta> = unit
                        .decisions
                        .iter()
                        .filter(|m| m.field_path != "body")
                        .cloned()
                        .collect();
                    if !non_body_metas.is_empty() {
                        self.record_applied_ownership(
                            &request.run_id,
                            &unit.work_id,
                            &non_body_metas,
                        )
                        .await?;
                    }
                    resolved_body_ids.push(body_id);
                }

                // Deterministic crash-injection point for crash-resume contract tests:
                // stops AFTER `graph_committed` BEFORE writing `work_body` text!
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

                // Finalize any pending `work_body` text writes with positive CAS!
                for (((unit, _), intent_id), body_id_opt) in batch
                    .units
                    .into_iter()
                    .zip(intent_ids)
                    .zip(resolved_body_ids)
                {
                    let mut body_conflicted = false;
                    if let Some(body_text) = unit.planned.pending_body_text.as_deref() {
                        let target_body_id = body_id_opt
                            .as_deref()
                            .ok_or(Error::Schema)?;
                        let expected_ver = if unit.planned.created_body_temp_id.is_some() {
                            let live = catalog
                                .work_body_version(&unit.work_id)
                                .await
                                .map_err(catalog_err)?;
                            let empty_hash = blake3::hash(b"").to_hex().to_string();
                            if live.content_blake3 != empty_hash {
                                self.store
                                    .update_apply_intent_phase(
                                        &intent_id,
                                        "conflicted",
                                        None,
                                        Some(Some(
                                            "newly created work_body concurrently modified".into(),
                                        )),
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
                                .write_work_body_text(
                                    target_body_id,
                                    body_text,
                                    expected_ver.as_ref(),
                                )
                                .await
                            {
                                Ok(_) => {}
                                Err(err) if err.code == connectrpc::ErrorCode::Aborted => {
                                    self.store
                                        .update_apply_intent_phase(
                                            &intent_id,
                                            "conflicted",
                                            None,
                                            Some(Some(err.to_string())),
                                        )
                                        .await?;
                                    body_conflicted = true;
                                }
                                Err(err) => return Err(catalog_err(err)),
                            }
                        }
                    }

                    if body_conflicted {
                        report.conflicted_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Conflicted {
                            work_item_id: unit.work_id,
                            reason: "work_body CAS conflict".into(),
                        });
                    } else {
                        self.store
                            .update_apply_intent_phase(&intent_id, "completed", None, Some(None))
                            .await?;
                        self.record_applied_ownership(&request.run_id, &unit.work_id, &unit.decisions)
                            .await?;
                        self.store
                            .set_target_status(&request.run_id, &unit.work_id, "applied")
                            .await?;
                        report.applied_works += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::Applied {
                            work_item_id: unit.work_id,
                            applied_fields: unit.planned.applied_fields,
                        });
                    }
                }
            }

            // Handle body-only updates where no graph mutation was needed (pre-existing body item).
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
                let graph_ver_json = serde_json::to_string(
                    &library.state().await.map_err(catalog_err)?.applied_version,
                )
                .map_err(|_| Error::Schema)?;
                let body_ver_json =
                    serde_json::to_string(&unit.expected_body_version).map_err(|_| Error::Schema)?;
                let intent = self
                    .store
                    .create_apply_intent(
                        &request.run_id,
                        &unit.work_id,
                        &format!("trove:enrich:body-only:{}:{}", request.run_id, unit.work_id),
                        &graph_ver_json,
                        &body_ver_json,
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
                    .write_work_body_text(
                        target_body_id,
                        body_text,
                        unit.planned.verified_body_version.as_ref(),
                    )
                    .await
                {
                    Ok(_) => {
                        self.store
                            .update_apply_intent_phase(&intent.intent_id, "completed", None, Some(None))
                            .await?;
                        self.record_applied_ownership(&request.run_id, &unit.work_id, &unit.decisions)
                            .await?;
                        self.store
                            .set_target_status(&request.run_id, &unit.work_id, "applied")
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
                        report.conflicted_works += 1;
                    }
                    Err(err) => return Err(catalog_err(err)),
                }
                let _ = unit.body_format;
            }
        }
        Ok(false)
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_lane_b_view_fields(
        &self,
        library: &Library,
        request: &ApplyRequest,
        limits: trove_core::library::catalog::ChangeSummaryBudgetLimits,
        lane_b_work_ids: &[String],
        decisions_by_work: &BTreeMap<String, Vec<decision::Model>>,
        candidates_by_id: &BTreeMap<String, super::entities::candidate::Model>,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let catalog = library.catalog();
        {
            let mut snapshots_items: Vec<Item> = Vec::new();
            let mut packer: ChangeSummaryBatchPacker<LaneBUnit> =
                ChangeSummaryBatchPacker::new(limits).map_err(catalog_err)?;
            let mut prepared_units: Vec<(LaneBUnit, Vec<ItemMutation>)> = Vec::new();

            for (idx, work_id) in lane_b_work_ids.iter().enumerate() {
                let Some(decs) = decisions_by_work.get(work_id) else {
                    continue;
                };
                let lane_b_decs: Vec<&decision::Model> = decs
                    .iter()
                    .filter(|d| !is_lane_a_field(&d.field_path) && d.field_path != "promote")
                    .collect();
                let Ok(work) = catalog.get(work_id.clone()).await else {
                    report.conflicted_works += 1;
                    continue;
                };
                if !work.summary.alive {
                    report.conflicted_works += 1;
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
                let (patch, dec_metas, tags, authors) =
                    build_lane_b_patch(&lane_b_decs, candidates_by_id)?;
                let temp_prefix = format!("eb-{idx}");
                let planned = catalog
                    .plan_work_metadata_patch(work_id, &patch, None, Some(&temp_prefix))
                    .await
                    .map_err(catalog_err)?;
                report.locked_fields_skipped += planned.skipped_locked_fields.len();

                let mut muts = planned.mutations;
                let source_provider = work
                    .properties
                    .get(facts::SOURCE_PROVIDER)
                    .and_then(Value::as_str)
                    .unwrap_or("local");

                if !tags.is_empty() {
                    if facts::is_field_locked(&locked, "tags") {
                        report.locked_fields_skipped += 1;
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
                    }
                }
                if !authors.is_empty() {
                    if facts::is_field_locked(&locked, "authors") {
                        report.locked_fields_skipped += 1;
                    } else {
                        append_author_mutations(
                            library,
                            work_id,
                            source_provider,
                            &authors,
                            &temp_prefix,
                            &mut muts,
                        )
                        .await?;
                    }
                }
                if !muts.is_empty() {
                    snapshots_items.push(work);
                    prepared_units.push((
                        LaneBUnit {
                            work_id: work_id.clone(),
                            decisions: dec_metas,
                        },
                        muts,
                    ));
                }
            }

            let snapshots = ChangeSummaryBudget::snapshots_from_items(snapshots_items.iter());
            for (unit, muts) in prepared_units {
                packer
                    .push_with_snapshots(unit, muts, &snapshots)
                    .map_err(catalog_err)?;
            }
            let batches = packer.finish();

            for (batch_idx, batch) in batches.into_iter().enumerate() {
                if self.stop.is_cancelled() {
                    report.cancelled = true;
                    break;
                }
                let batch_ver = library.state().await.map_err(catalog_err)?.applied_version;
                let flattened = batch.flattened_mutations();
                let payload = serde_json::to_vec(&(&request.run_id, "lane-b", batch_idx, &flattened))
                    .map_err(|_| Error::Schema)?;
                let command_id = format!(
                    "trove:enrich:lane-b:{}:{batch_idx}:{}",
                    request.run_id,
                    blake3::hash(&payload).to_hex()
                );
                let applied = library
                    .apply(command_id, Some(batch_ver), flattened)
                    .await
                    .map_err(catalog_err)?;
                if !applied.receipt.applied || !applied.receipt.durable {
                    return Err(Error::Conflict);
                }
                report.lane_b_batches_committed += 1;
                for (unit, _) in batch.units {
                    let fields: Vec<String> =
                        unit.decisions.iter().map(|d| d.field_path.clone()).collect();
                    self.record_applied_ownership(&request.run_id, &unit.work_id, &unit.decisions)
                        .await?;
                    self.store
                        .set_target_status(&request.run_id, &unit.work_id, "applied")
                        .await?;
                    report.applied_works += 1;
                    report.work_outcomes.push(ApplyWorkOutcome::Applied {
                        work_item_id: unit.work_id,
                        applied_fields: fields,
                    });
                }
            }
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
        decisions_by_work: &BTreeMap<String, Vec<decision::Model>>,
        candidates_by_id: &BTreeMap<String, super::entities::candidate::Model>,
        report: &mut ApplyReport,
    ) -> Result<()> {
        let catalog = library.catalog();
        {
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
                    serde_json::from_str(&promo_dec.proposed_value_json)
                        .map_err(|_| Error::Schema)?;

                // Combine ALL winning Lane A + Lane B scalar/ext/body/aliases decisions for
                // post-promotion metadata landing (covering BOTH Branch 2 & Branch 3!).
                let non_promo_decs: Vec<&decision::Model> = decs
                    .iter()
                    .filter(|d| d.field_path != "promote")
                    .collect();
                let (post_patch, mut dec_metas, tags, authors) =
                    build_combined_patch(&non_promo_decs, candidates_by_id)?;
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

                        // Also land winning tags & authors onto the surviving canonical Work UUID
                        // (respecting CRDT `trove:locked_fields`).
                        if !tags.is_empty() || !authors.is_empty() {
                            let canonical_work =
                                catalog.get(canonical_work_id.clone()).await.map_err(catalog_err)?;
                            let locked = facts::read_locked_fields(&canonical_work);
                            let mut rel_muts = Vec::new();
                            if !tags.is_empty() && !facts::is_field_locked(&locked, "tags") {
                                append_tag_mutations(
                                    library,
                                    &canonical_work_id,
                                    &proposal.provider_id,
                                    &tags,
                                    "promo",
                                    &mut rel_muts,
                                )
                                .await?;
                            }
                            if !authors.is_empty() && !facts::is_field_locked(&locked, "authors") {
                                append_author_mutations(
                                    library,
                                    &canonical_work_id,
                                    &proposal.provider_id,
                                    &authors,
                                    "promo",
                                    &mut rel_muts,
                                )
                                .await?;
                            }
                            if !rel_muts.is_empty() {
                                let ver =
                                    library.state().await.map_err(catalog_err)?.applied_version;
                                let cmd = format!(
                                    "trove:enrich:promo-rels:{}:{canonical_work_id}",
                                    request.run_id
                                );
                                library
                                    .apply(cmd, Some(ver), rel_muts)
                                    .await
                                    .map_err(catalog_err)?;
                            }
                        }

                        dec_metas.push(DecisionMeta {
                            field_path: "promote".into(),
                            owner: format!("provider:{}", proposal.provider_id),
                            tier: MetadataSourceTier::Official,
                            confidence_bps: proposal.confidence_bps,
                        });
                        self.record_applied_ownership(&request.run_id, work_id, &dec_metas)
                            .await?;
                        self.store
                            .set_target_status(&request.run_id, work_id, "applied")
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
                            .mark_decisions_applied(
                                &request.run_id,
                                work_id,
                                &["promote".to_owned()],
                            )
                            .await?;
                        self.store
                            .set_target_status(&request.run_id, work_id, "skipped")
                            .await?;
                        report.suppressed_promotions += 1;
                        report.work_outcomes.push(ApplyWorkOutcome::SuppressedByDeletion {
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
        }
        Ok(())
    }

    async fn mark_all_lane_a_decisions_applied(
        &self,
        run_id: &str,
        work_id: &str,
    ) -> Result<()> {
        let decs = self.store.list_decisions(run_id).await?;
        let lane_a_paths: Vec<String> = decs
            .into_iter()
            .filter(|d| {
                d.work_item_id == work_id
                    && d.applied_run_id.is_none()
                    && is_lane_a_field(&d.field_path)
                    && matches!(d.action.as_str(), "auto_apply" | "manual_apply")
            })
            .map(|d| d.field_path)
            .collect();
        if !lane_a_paths.is_empty() {
            self.store
                .mark_decisions_applied(run_id, work_id, &lane_a_paths)
                .await?;
        }
        Ok(())
    }

    async fn record_applied_ownership(
        &self,
        run_id: &str,
        work_id: &str,
        metas: &[DecisionMeta],
    ) -> Result<()> {
        let mut paths = Vec::with_capacity(metas.len());
        for meta in metas {
            paths.push(meta.field_path.clone());
            self.store
                .upsert_field_owner(
                    work_id,
                    &meta.field_path,
                    &meta.owner,
                    meta.tier,
                    meta.confidence_bps,
                )
                .await?;
        }
        self.store
            .mark_decisions_applied(run_id, work_id, &paths)
            .await
    }
}

pub(crate) fn is_lane_a_field(field_path: &str) -> bool {
    field_path.starts_with("ext.")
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
        if matches!(dec.field_path.as_str(), "aliases" | "tags" | "authors" | "promote") {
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

fn decision_owner_meta(
    dec: &decision::Model,
    candidates: &BTreeMap<String, super::entities::candidate::Model>,
) -> Result<DecisionMeta> {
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
    Ok(DecisionMeta {
        field_path: dec.field_path.clone(),
        owner,
        tier,
        confidence_bps: conf,
    })
}

fn build_lane_a_patch(
    decisions: &[&decision::Model],
    candidates: &BTreeMap<String, super::entities::candidate::Model>,
) -> Result<(WorkMetadataPatch, Vec<DecisionMeta>)> {
    let mut patch = WorkMetadataPatch::default();
    let mut metas = Vec::new();
    for dec in decisions {
        let val: Value = serde_json::from_str(&dec.proposed_value_json).map_err(|_| Error::Schema)?;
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
        metas.push(decision_owner_meta(dec, candidates)?);
    }
    Ok((patch, metas))
}

type PatchBundle = (
    WorkMetadataPatch,
    Vec<DecisionMeta>,
    Vec<EnrichmentTag>,
    Vec<EnrichmentAuthor>,
);

fn build_lane_b_patch(
    decisions: &[&decision::Model],
    candidates: &BTreeMap<String, super::entities::candidate::Model>,
) -> Result<PatchBundle> {
    let mut patch = WorkMetadataPatch::default();
    let mut metas = Vec::new();
    let mut tags = Vec::new();
    let mut authors = Vec::new();
    for dec in decisions {
        let val: Value = serde_json::from_str(&dec.proposed_value_json).map_err(|_| Error::Schema)?;
        match dec.field_path.as_str() {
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
        metas.push(decision_owner_meta(dec, candidates)?);
    }
    Ok((patch, metas, tags, authors))
}

fn build_combined_patch(
    decisions: &[&decision::Model],
    candidates: &BTreeMap<String, super::entities::candidate::Model>,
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
    let (mut combined, mut metas) = build_lane_a_patch(&lane_a_decs, candidates)?;
    let (b_patch, b_metas, tags, authors) = build_lane_b_patch(&lane_b_decs, candidates)?;
    combined.title = b_patch.title;
    combined.published_at = b_patch.published_at;
    combined.published_at_ms = b_patch.published_at_ms;
    combined.source_url = b_patch.source_url;
    combined.aliases = b_patch.aliases;
    metas.extend(b_metas);
    Ok((combined, metas, tags, authors))
}

async fn append_tag_mutations(
    library: &Library,
    work_id: &str,
    provider: &str,
    tags: &[EnrichmentTag],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
) -> Result<()> {
    let catalog = library.catalog();
    let source_provider = identity::canonical_provider_slug(provider).unwrap_or_else(|_| provider.to_owned());
    let namespace = identity::canonical_publication_provider(provider).unwrap_or_else(|_| provider.to_owned());

    // Read existing tag targets on this work so we never emit duplicate edges.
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
                props.insert(facts::ALIASES_PROPERTY.into(), serde_json::json!(tag.aliases));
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

async fn append_author_mutations(
    library: &Library,
    work_id: &str,
    provider: &str,
    authors: &[EnrichmentAuthor],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
) -> Result<()> {
    let catalog = library.catalog();
    let source_provider = identity::canonical_provider_slug(provider).unwrap_or_else(|_| provider.to_owned());
    let namespace = identity::canonical_publication_provider(provider).unwrap_or_else(|_| provider.to_owned());

    let existing_edges = library
        .query(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::Parents {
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
    let existing_author_ids: BTreeSet<String> = existing_edges
        .entries
        .into_iter()
        .filter(|e| e.item.alive)
        .map(|e| e.item.id)
        .collect();

    for (idx, author) in authors.iter().enumerate() {
        facts::validate_public_text(&author.display_name, "enrichment author name")
            .map_err(catalog_err)?;
        let role = if author.role.trim().is_empty() {
            "author".to_owned()
        } else {
            author.role.trim().to_owned()
        };
        facts::validate_public_text(&role, "enrichment author role").map_err(catalog_err)?;
        let ext_val = author
            .external_id
            .clone()
            .unwrap_or_else(|| format!("name:{}", author.display_name.trim().to_ascii_lowercase()));
        let ext_id = ExternalId {
            namespace: namespace.clone(),
            value: ext_val,
        };
        let lookup = catalog
            .lookup(
                Some(PUBLIC_IDENTITY_TYPE.into()),
                ext_id.clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_err)?;
        let author_ref = if let Some(found) = lookup.entries.first() {
            if existing_author_ids.contains(&found.item.id) {
                continue;
            }
            ItemRef::Id(found.item.id.clone())
        } else {
            let temp_id = format!("{temp_prefix}-author-{idx}");
            let mut props = ItemProperties::from([(
                facts::SOURCE_PROVIDER.into(),
                Value::String(source_provider.clone()),
            )]);
            if !author.aliases.is_empty() {
                props.insert(
                    facts::ALIASES_PROPERTY.into(),
                    serde_json::json!(author.aliases),
                );
            }
            if let Some(url) = &author.source_url {
                facts::validate_public_url(url, "enrichment author url").map_err(catalog_err)?;
                props.insert(facts::SOURCE_URL.into(), Value::String(url.clone()));
            }
            mutations.push(
                record_mutation(
                    temp_id.clone(),
                    Record {
                        type_id: PUBLIC_IDENTITY_TYPE.into(),
                        title: author.display_name.clone(),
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
                format!("{temp_prefix}-author-edge-{idx}"),
                AUTHORED_RELATION.into(),
                author_ref,
                ItemRef::Id(work_id.to_owned()),
                Assertion {
                    source: format!("enrichment:{source_provider}"),
                    confirmed: true,
                    role: Some(role),
                    properties: ItemProperties::new(),
                },
            )
            .map_err(catalog_err)?,
        );
    }
    Ok(())
}
