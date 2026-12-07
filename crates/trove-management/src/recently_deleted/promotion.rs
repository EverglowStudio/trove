//! Atomic 3-branch `local -> provider` promotion guarded by the deletion-suppression fence,
//! two-phase frozen promotion intent admission, durable promotion receipts, and
//! retained-source safety checks.
use super::{
    ownership::{LogicalFileOwner, edge_variant_key},
    schema::{entry, promotion_receipt},
    *,
};
use sea_orm::{ActiveModelTrait, sea_query::OnConflict};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemFile, ItemMutation, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, LOCATED_AT_RELATION,
        WORK_ARTIFACT_RELATION, WORK_TYPE, identity,
        projection::{
            LocalPromotionSource, PromotionOutcome, PromotionRequest, PublicationMetadata,
        },
    },
    views::ProviderViewSpec,
};
use weft_storage::items::publication::{
    publication_edge, publication_edges_from, publication_edges_to, publication_item,
};

pub(crate) const STATUS_PREPARED: &str = "prepared";
pub(crate) const STATUS_GRAPH_COMMITTED: &str = "graph_committed";
pub(crate) const STATUS_COMPLETED: &str = "completed";

/// Input for promoting a local `trove:artifact` member into a canonical provider
/// identity through the 3-branch atomic protocol.
#[derive(Clone, Copy)]
pub struct LocalPromotion<'a> {
    pub workspace_id: &'a str,
    pub source_artifact_id: &'a str,
    pub provider: &'a str,
    pub metadata: &'a PublicationMetadata,
    pub view: Option<&'a ProviderViewSpec>,
}

/// Exact retired-source binding transferred to a canonical artifact during promotion.
/// Persisted on `trove_management_promotion_receipt` so reclamation can prove that
/// hidden/tombstoned retired local bindings on the promoted `trove:file` are authorized.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferredBinding {
    pub file_id: String,
    pub file_hash: String,
    pub file_size: u64,
    pub old_artifact_id: String,
    pub old_binding_id: String,
    pub old_work_id: Option<String>,
    pub old_source_member_key: Option<String>,
    pub variant_key: String,
    pub target_artifact_id: String,
    pub target_binding_id: Option<String>,
}

/// Frozen source representation binding captured before any graph mutation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenSourceBinding {
    old_binding_id: String,
    file_id: String,
    file_hash: String,
    file_size: u64,
    variant_key: String,
}

/// Frozen source location edge captured before any graph mutation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenSourceLocation {
    old_edge_id: String,
    location_id: String,
}

/// Durable Phase-1 promotion intent persisted under primary key `(workspace, source_artifact_id)`
/// BEFORE any graph mutation (unhide or `Catalog::promote_local_member`).
///
/// Freezes the target identity, prior source bindings/locations, and any pre-existing target
/// artifact snapshot so crash recovery can prove that *this* exact command retired the source
/// artifact rather than a concurrent user deletion or competing target promotion.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenPromotionIntent {
    provider: String,
    target_work_key: String,
    target_member_key: String,
    expected_version: weft_core::items::ItemVersion,
    old_work_id: Option<String>,
    old_source_member_key: Option<String>,
    prior_bindings: Vec<FrozenSourceBinding>,
    prior_locations: Vec<FrozenSourceLocation>,
    prior_target_artifact_id: Option<String>,
    prior_target_variants: BTreeMap<String, String>,
    retained_work_id: Option<String>,
    unhid_retained_work: bool,
    block_work_retirement: bool,
}

impl FrozenPromotionIntent {
    fn command_digest(&self, workspace: &str, source_artifact_id: &str) -> Result<String> {
        let canonical_provider =
            identity::canonical_publication_provider(&self.provider).map_err(catalog_error)?;
        let payload = serde_json::to_vec(&(
            "trove:promotion-intent:v1",
            workspace,
            source_artifact_id,
            canonical_provider,
            &self.target_work_key,
            &self.target_member_key,
            &self.old_work_id,
            &self.old_source_member_key,
            &self.prior_bindings,
            &self.prior_locations,
            &self.prior_target_artifact_id,
            &self.prior_target_variants,
            &self.retained_work_id,
            self.block_work_retirement,
        ))
        .map_err(|_| Error::Schema)?;
        Ok(blake3::hash(&payload).to_hex().to_string())
    }
}

enum AdmitIntent {
    Prepared(promotion_receipt::Model),
    AlreadyCommitted(promotion_receipt::Model),
    CompetingTarget,
}

enum SourceInspection {
    Ready {
        reps: Vec<FrozenSourceBinding>,
        locations: Vec<FrozenSourceLocation>,
        old_work_id: Option<String>,
        old_source_member_key: Option<String>,
        block_work_retirement: bool,
        retained_source_bindings: BTreeSet<String>,
    },
    SuppressedByDeletion,
    Conflict(String),
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PromotionCrashPoint {
    None,
    AfterPrepareIntent,
    AfterUnhideRetainedWork,
    AfterGraphCommit,
}

fn catalog_error(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

fn same_target(
    row: &promotion_receipt::Model,
    provider: &str,
    work_key: &str,
    member_key: &str,
) -> bool {
    identity::providers_equivalent(&row.provider, provider)
        && row.target_work_key == work_key
        && row.target_member_key == member_key
}

fn decode_frozen_intent(row: &promotion_receipt::Model) -> Result<FrozenPromotionIntent> {
    let intent: FrozenPromotionIntent =
        serde_json::from_str(&row.intent_json).map_err(|_| Error::Schema)?;
    let expected_digest = intent.command_digest(&row.workspace, &row.source_artifact_id)?;
    if row.command_digest != expected_digest {
        return Err(Error::Schema);
    }
    Ok(intent)
}

impl Management {
    /// Promote a local `trove:artifact` into a canonical provider entity:
    ///
    /// - Phase 1: enforces unique admission per `(workspace, source_artifact_id)` and
    ///   persists a frozen promotion intent (target, prior source bindings, command digest)
    ///   BEFORE any graph mutation.
    /// - Branch 1: consults `trove_management_recently_deleted` for the canonical
    ///   member identity (and variant-scoped deletions) and aborts without resurrecting
    ///   deleted canonical members.
    /// - Branch 2: atomically creates canonical Work/Artifact (reusing any retained
    ///   Work UUID from `recently_deleted`), relinks representations, `trove:located_at`,
    ///   and user curation, and retires the old local shell.
    /// - Branch 3: atomically merges into an existing canonical entity by
    ///   `variant_key` deduplication (aborting with `Conflict` on byte clash)
    ///   and retires the old local shell.
    ///
    /// Retrying after a crash (including after graph commit before receipt finalization)
    /// proves from the persisted intent + graph state that this exact command retired
    /// the source item, recovers target UUIDs/edges, and idempotently completes ownership
    /// transfer without ever conflating concurrent user deletion or competing promotions.
    pub async fn promote_local_member(
        &self,
        request: LocalPromotion<'_>,
    ) -> Result<PromotionOutcome> {
        let resolved_view = match request.view {
            Some(_) => None,
            None => self.provider_view(request.provider).await,
        };
        let effective = LocalPromotion {
            view: request.view.or(resolved_view.as_ref()),
            ..request
        };
        self.store
            .promote_local_member(&self.platform, effective)
            .await
    }
}

impl ManagementStore {
    /// Store-level entry point for the two-phase recoverable 3-branch atomic
    /// `local -> provider` promotion transaction.
    pub async fn promote_local_member(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
    ) -> Result<PromotionOutcome> {
        #[cfg(test)]
        {
            Box::pin(self.promote_local_member_inner(platform, request, PromotionCrashPoint::None))
                .await
        }
        #[cfg(not(test))]
        {
            Box::pin(self.promote_local_member_inner(platform, request)).await
        }
    }

    #[cfg(test)]
    pub(crate) async fn promote_local_member_with_crash_for_test(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
        crash: PromotionCrashPoint,
    ) -> Result<PromotionOutcome> {
        Box::pin(self.promote_local_member_inner(platform, request, crash)).await
    }

    async fn promote_local_member_inner(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
        #[cfg(test)] crash: PromotionCrashPoint,
    ) -> Result<PromotionOutcome> {
        store::text(request.workspace_id, 256)?;
        store::uuid(request.source_artifact_id)?;
        store::text(request.provider, 128)?;
        if let Some(view) = request.view {
            view.validate().map_err(catalog_error)?;
        }
        let work_key = request
            .metadata
            .work_external_id()
            .key()
            .map_err(catalog_error)?;
        let member_ext = request
            .metadata
            .member_external_id(request.provider)
            .map_err(catalog_error)?;
        let member_key = member_ext.key().map_err(catalog_error)?;
        let library = self.library(request.workspace_id)?;
        let catalog = library.catalog();

        for attempt in 0..2 {
            // Observe the catalog version BEFORE checking the deletion fence so any
            // concurrent `delete_member` invalidates `expected_version` and forces
            // a fresh fence check on retry (eliminating TOCTOU resurrection races).
            let mut expected_version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            let target_deleted =
                ManagementStore::recently_deleted_excludes_publication_in_transaction(
                    &self.connection,
                    request.workspace_id,
                    &member_key,
                )
                .await?;
            if target_deleted {
                if let Some(existing) = promotion_receipt::Entity::find_by_id((
                    request.workspace_id.to_owned(),
                    request.source_artifact_id.to_owned(),
                ))
                .one(&self.connection)
                .await?
                    && existing.status == STATUS_PREPARED
                    && same_target(&existing, request.provider, &work_key, &member_key)
                    && let Ok(intent) = decode_frozen_intent(&existing)
                {
                    let source_alive = library
                        .get(request.source_artifact_id.to_owned())
                        .await
                        .is_ok_and(|item| item.summary.alive);
                    if source_alive {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            &existing,
                            &intent,
                            &expected_version,
                        )
                        .await;
                    }
                }
                return catalog
                    .promote_local_member(PromotionRequest {
                        source_artifact_id: request.source_artifact_id,
                        provider: request.provider,
                        metadata: request.metadata,
                        view: request.view,
                        account_scope: None,
                        target_deleted: true,
                        expected_version,
                        retained_work_id: None,
                        block_work_retirement: false,
                        retained_source_bindings: BTreeSet::new(),
                    })
                    .await
                    .map_err(catalog_error);
            }

            // Inspect any pre-existing durable promotion receipt or Phase-1 prepared intent.
            let mut existing_prepared: Option<(promotion_receipt::Model, FrozenPromotionIntent)> =
                None;
            if let Some(receipt) = promotion_receipt::Entity::find_by_id((
                request.workspace_id.to_owned(),
                request.source_artifact_id.to_owned(),
            ))
            .one(&self.connection)
            .await?
            {
                if !same_target(&receipt, request.provider, &work_key, &member_key) {
                    let reason = if receipt.status == STATUS_PREPARED {
                        "source artifact already has a promotion intent for a different canonical identity"
                    } else {
                        "source artifact was already promoted to a different canonical identity"
                    };
                    return Ok(PromotionOutcome::Conflict {
                        reason: reason.into(),
                    });
                }
                match receipt.status.as_str() {
                    STATUS_COMPLETED => {
                        return self.replay_committed_receipt(&receipt).await;
                    }
                    STATUS_GRAPH_COMMITTED => {
                        self.finalize_promotion_receipt(&receipt).await?;
                        return self.replay_committed_receipt(&receipt).await;
                    }
                    STATUS_PREPARED => {
                        let intent = decode_frozen_intent(&receipt)?;
                        existing_prepared = Some((receipt, intent));
                    }
                    _ => return Err(Error::Schema),
                }
            }

            let source = library
                .get(request.source_artifact_id.to_owned())
                .await
                .map_err(catalog_error)?;
            if !source.summary.alive {
                // ONLY a persisted Phase-1 `STATUS_PREPARED` intent for this exact target
                // may attempt crash recovery on a non-live source. Without it, a trashed or
                // externally deleted source ALWAYS fails closed with `Error::Conflict`.
                let Some((prepared_row, intent)) = existing_prepared else {
                    return Err(Error::Conflict);
                };
                return self
                    .recover_prepared_promotion(
                        platform,
                        &library,
                        &request,
                        &member_ext,
                        &prepared_row,
                        &intent,
                    )
                    .await;
            }

            let inspected_source = catalog
                .inspect_local_promotion_source(request.source_artifact_id)
                .await
                .map_err(catalog_error)?;

            let (
                source_reps,
                source_locations,
                old_work_id,
                old_source_member_key,
                block_work_retirement,
                retained_source_bindings,
            ) = match self
                .inspect_source_for_promotion(
                    &library,
                    &source,
                    &inspected_source,
                    &request,
                    &member_key,
                )
                .await?
            {
                SourceInspection::Ready {
                    reps,
                    locations,
                    old_work_id,
                    old_source_member_key,
                    block_work_retirement,
                    retained_source_bindings,
                } => (
                    reps,
                    locations,
                    old_work_id,
                    old_source_member_key,
                    block_work_retirement,
                    retained_source_bindings,
                ),
                SourceInspection::SuppressedByDeletion => {
                    if let Some((prepared_row, intent)) = &existing_prepared {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            prepared_row,
                            intent,
                            &expected_version,
                        )
                        .await;
                    }
                    return Ok(PromotionOutcome::SuppressedByDeletion {
                        member_external_id: member_ext,
                    });
                }
                SourceInspection::Conflict(reason) => {
                    if let Some((prepared_row, intent)) = &existing_prepared {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            prepared_row,
                            intent,
                            &expected_version,
                        )
                        .await;
                    }
                    return Ok(PromotionOutcome::Conflict { reason });
                }
            };

            // If retained deleted bindings exist on the local source, delegate immediately
            // to `Catalog::promote_local_member` without admitting a promotion intent or
            // unhiding any retained work.
            if !retained_source_bindings.is_empty() {
                if let Some((prepared_row, intent)) = &existing_prepared {
                    self.abort_prepared_intent(
                        platform,
                        &library,
                        prepared_row,
                        intent,
                        &expected_version,
                    )
                    .await;
                }
                return catalog
                    .promote_local_member(PromotionRequest {
                        source_artifact_id: request.source_artifact_id,
                        provider: request.provider,
                        metadata: request.metadata,
                        view: request.view,
                        target_deleted: false,
                        expected_version,
                        retained_work_id: None,
                        block_work_retirement,
                        retained_source_bindings,
                    })
                    .await
                    .map_err(catalog_error);
            }

            // Reuse any retained canonical Work UUID from `recently_deleted` so a
            // Work whose previous sibling artifacts were deleted never splits into
            // a duplicate Work UUID.
            let retained_work = self
                .find_retained_canonical_work(&library, request.workspace_id, &work_key)
                .await?;
            let retained_work_id = retained_work.as_ref().map(|work| work.summary.id.clone());

            // Snapshot any pre-existing live canonical target artifact (Branch 3 baseline)
            // before admitting the frozen intent.
            let (prior_target_artifact_id, prior_target_variants) = self
                .snapshot_existing_target_artifact(&library, &member_ext)
                .await?;

            // Phase 1: Atomically admit or resume the frozen promotion intent under PK
            // `(workspace, source_artifact_id)` BEFORE any graph mutation.
            let (prepared_row, mut intent) = match existing_prepared {
                Some((row, mut intent)) => {
                    if intent.prior_bindings != source_reps
                        || intent.prior_locations != source_locations
                        || intent.old_work_id != old_work_id
                        || intent.block_work_retirement != block_work_retirement
                    {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            &row,
                            &intent,
                            &expected_version,
                        )
                        .await;
                        return Ok(PromotionOutcome::Conflict {
                            reason: "promotion source bindings changed after intent admission"
                                .into(),
                        });
                    }
                    intent.expected_version = expected_version.clone();
                    (row, intent)
                }
                None => {
                    let candidate_intent = FrozenPromotionIntent {
                        provider: request.provider.to_owned(),
                        target_work_key: work_key.clone(),
                        target_member_key: member_key.clone(),
                        expected_version: expected_version.clone(),
                        old_work_id: old_work_id.clone(),
                        old_source_member_key: old_source_member_key.clone(),
                        prior_bindings: source_reps.clone(),
                        prior_locations: source_locations.clone(),
                        prior_target_artifact_id,
                        prior_target_variants,
                        retained_work_id: retained_work_id.clone(),
                        unhid_retained_work: false,
                        block_work_retirement,
                    };
                    match self
                        .admit_promotion_intent(
                            request.workspace_id,
                            request.source_artifact_id,
                            &candidate_intent,
                        )
                        .await?
                    {
                        AdmitIntent::Prepared(row) => {
                            let intent = decode_frozen_intent(&row)?;
                            (row, intent)
                        }
                        AdmitIntent::AlreadyCommitted(receipt) => {
                            if receipt.status == STATUS_GRAPH_COMMITTED {
                                self.finalize_promotion_receipt(&receipt).await?;
                            }
                            return self.replay_committed_receipt(&receipt).await;
                        }
                        AdmitIntent::CompetingTarget => {
                            return Ok(PromotionOutcome::Conflict {
                                reason: "source artifact already has a promotion intent for a different canonical identity".into(),
                            });
                        }
                    }
                }
            };

            #[cfg(test)]
            if crash == PromotionCrashPoint::AfterPrepareIntent {
                return Err(Error::Invalid("injected crash after prepare intent"));
            }

            // Phase 1b: If the canonical Work is retained & hidden in `recently_deleted`,
            // unhide it atomically together with updating `intent.unhid_retained_work = true`
            // in the SAME SQL transaction so a crash after unhide never loses rollback state.
            if let Some(retained_work) = &retained_work
                && !retained_work.summary.alive
                && !intent.unhid_retained_work
            {
                let live_works = catalog
                    .lookup(
                        Some(WORK_TYPE.into()),
                        request.metadata.work_external_id().clone(),
                        String::new(),
                        2,
                    )
                    .await
                    .map_err(catalog_error)?;
                if !live_works.entries.is_empty() {
                    self.abort_prepared_intent(
                        platform,
                        &library,
                        &prepared_row,
                        &intent,
                        &expected_version,
                    )
                    .await;
                    return Ok(PromotionOutcome::Conflict {
                        reason: "ambiguous canonical target work identity".into(),
                    });
                }
                let unhide_cmd = format!(
                    "trove:catalog:promote-unhide-work:{}:{}:{}",
                    retained_work.summary.id,
                    request.source_artifact_id,
                    &prepared_row.command_digest[..16]
                );
                let space = library.space();
                let changes = vec![ItemMutation::SetManagedItemHidden {
                    item: ItemRef::Id(retained_work.summary.id.clone()),
                    tag: retained_work.summary.id.clone(),
                    hidden: false,
                }];
                let tx = self.begin().await?;
                let unhide_result = async {
                    let current_row = promotion_receipt::Entity::find_by_id((
                        request.workspace_id.to_owned(),
                        request.source_artifact_id.to_owned(),
                    ))
                    .one(&tx)
                    .await?
                    .ok_or(Error::Conflict)?;
                    if current_row.status != STATUS_PREPARED
                        || current_row.command_digest != prepared_row.command_digest
                    {
                        return Err(Error::Conflict);
                    }
                    let (applied, committed) = platform
                        .item_mutate_for_publish(
                            &tx,
                            &space,
                            &unhide_cmd,
                            &expected_version,
                            &changes,
                        )
                        .await
                        .map_err(|error| {
                            if matches!(error, ItemError::StaleVersion) {
                                Error::Conflict
                            } else {
                                item_error(error)
                            }
                        })?;
                    if !applied.receipt.applied || !applied.receipt.durable {
                        return Err(Error::Schema);
                    }
                    let mut updated_intent = intent.clone();
                    updated_intent.unhid_retained_work = true;
                    updated_intent.expected_version = applied.state.applied_version.clone();
                    let intent_json =
                        serde_json::to_string(&updated_intent).map_err(|_| Error::Schema)?;
                    let mut active: promotion_receipt::ActiveModel = current_row.into();
                    active.intent_json = Set(intent_json);
                    active.update(&tx).await?;
                    Ok((applied, committed, updated_intent))
                }
                .await;
                match store::finish(tx, unhide_result).await {
                    Ok((applied, committed, updated_intent)) => {
                        platform.publish_committed_items(&space, committed);
                        expected_version = applied.state.applied_version;
                        intent = updated_intent;
                    }
                    Err(Error::Conflict) if attempt == 0 => {
                        continue;
                    }
                    Err(error) => {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            &prepared_row,
                            &intent,
                            &expected_version,
                        )
                        .await;
                        return Err(error);
                    }
                }
            }

            #[cfg(test)]
            if crash == PromotionCrashPoint::AfterUnhideRetainedWork {
                return Err(Error::Invalid("injected crash after unhide retained work"));
            }

            // Phase 2: Commit the atomic graph promotion via `Catalog::promote_local_member`.
            let outcome = match catalog
                .promote_local_member(PromotionRequest {
                    source_artifact_id: request.source_artifact_id,
                    provider: request.provider,
                    metadata: request.metadata,
                    view: request.view,
                    account_scope: None,
                    target_deleted: false,
                    expected_version: expected_version.clone(),
                    retained_work_id: intent.retained_work_id.as_deref(),
                    block_work_retirement: intent.block_work_retirement,
                    retained_source_bindings: BTreeSet::new(),
                })
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    // Check whether the graph commit actually landed (e.g. body finalization
                    // aborted after graph commit) before deciding whether to retry or abort.
                    let source_still_alive = library
                        .get(request.source_artifact_id.to_owned())
                        .await
                        .is_ok_and(|item| item.summary.alive);
                    if !source_still_alive {
                        return self
                            .recover_prepared_promotion(
                                platform,
                                &library,
                                &request,
                                &member_ext,
                                &prepared_row,
                                &intent,
                            )
                            .await;
                    }
                    if error.code == weft_core::ErrorCode::Aborted && attempt == 0 {
                        continue;
                    }
                    self.abort_prepared_intent(
                        platform,
                        &library,
                        &prepared_row,
                        &intent,
                        &expected_version,
                    )
                    .await;
                    return Err(catalog_error(error));
                }
            };

            let (
                target_work_id,
                target_artifact_id,
                retired_work_id,
                retired_binding_edge_ids,
                created_binding_edge_ids,
            ) = match &outcome {
                PromotionOutcome::CreatedCanonical {
                    work_id,
                    artifact_id,
                    retired_work_id,
                    retired_binding_edge_ids,
                    created_binding_edge_ids,
                    ..
                }
                | PromotionOutcome::MergedIntoExisting {
                    work_id,
                    artifact_id,
                    retired_work_id,
                    retired_binding_edge_ids,
                    created_binding_edge_ids,
                    ..
                } => (
                    work_id.clone(),
                    artifact_id.clone(),
                    retired_work_id.clone(),
                    retired_binding_edge_ids.clone(),
                    created_binding_edge_ids.clone(),
                ),
                PromotionOutcome::SuppressedByDeletion { .. }
                | PromotionOutcome::Conflict { .. } => {
                    self.abort_prepared_intent(
                        platform,
                        &library,
                        &prepared_row,
                        &intent,
                        &expected_version,
                    )
                    .await;
                    return Ok(outcome);
                }
            };

            #[cfg(test)]
            if crash == PromotionCrashPoint::AfterGraphCommit {
                return Err(Error::Invalid("injected crash after graph commit"));
            }

            let transferred_bindings = self
                .collect_transferred_bindings(
                    &library,
                    request.source_artifact_id,
                    intent.old_work_id.as_deref(),
                    intent.old_source_member_key.as_deref(),
                    &intent.prior_bindings,
                    &target_artifact_id,
                    &retired_binding_edge_ids,
                    &created_binding_edge_ids,
                )
                .await?;
            let receipt = self
                .record_promotion_graph_committed(
                    &prepared_row,
                    &target_work_id,
                    &target_artifact_id,
                    retired_work_id.as_deref(),
                    &transferred_bindings,
                )
                .await?;
            self.finalize_promotion_receipt(&receipt).await?;
            return Ok(outcome);
        }
        Err(Error::Conflict)
    }

    async fn admit_promotion_intent(
        &self,
        workspace: &str,
        source_artifact_id: &str,
        intent: &FrozenPromotionIntent,
    ) -> Result<AdmitIntent> {
        let created_at_ms = now_ms()?;
        let intent_json = serde_json::to_string(intent).map_err(|_| Error::Schema)?;
        let command_digest = intent.command_digest(workspace, source_artifact_id)?;
        let tx = self.begin().await?;
        let result = async {
            let model = promotion_receipt::ActiveModel {
                workspace: Set(workspace.to_owned()),
                source_artifact_id: Set(source_artifact_id.to_owned()),
                provider: Set(intent.provider.clone()),
                target_work_key: Set(intent.target_work_key.clone()),
                target_member_key: Set(intent.target_member_key.clone()),
                target_work_id: Set(String::new()),
                target_artifact_id: Set(String::new()),
                retired_work_id: Set(None),
                transferred_bindings_json: Set("[]".to_owned()),
                intent_json: Set(intent_json),
                command_digest: Set(command_digest.clone()),
                status: Set(STATUS_PREPARED.to_owned()),
                created_at_ms: Set(created_at_ms),
            };
            promotion_receipt::Entity::insert(model)
                .on_conflict(
                    OnConflict::columns([
                        promotion_receipt::Column::Workspace,
                        promotion_receipt::Column::SourceArtifactId,
                    ])
                    .do_nothing()
                    .to_owned(),
                )
                .exec_without_returning(&tx)
                .await?;
            let row = promotion_receipt::Entity::find_by_id((
                workspace.to_owned(),
                source_artifact_id.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Schema)?;
            if !same_target(
                &row,
                &intent.provider,
                &intent.target_work_key,
                &intent.target_member_key,
            ) {
                return Ok(AdmitIntent::CompetingTarget);
            }
            match row.status.as_str() {
                STATUS_PREPARED => Ok(AdmitIntent::Prepared(row)),
                STATUS_GRAPH_COMMITTED | STATUS_COMPLETED => Ok(AdmitIntent::AlreadyCommitted(row)),
                _ => Err(Error::Schema),
            }
        }
        .await;
        store::finish(tx, result).await
    }

    async fn snapshot_existing_target_artifact(
        &self,
        library: &Library,
        member_ext: &trove_core::library::catalog::ExternalId,
    ) -> Result<(Option<String>, BTreeMap<String, String>)> {
        let catalog = library.catalog();
        let matches = catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                member_ext.clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        let [existing] = matches.entries.as_slice() else {
            return Ok((None, BTreeMap::new()));
        };
        let target_artifact_id = existing.item.id.clone();
        let space = library.space();
        let tx = self.begin().await?;
        let result = async {
            let edges =
                all_edges_from(&tx, &space, &target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut variants = BTreeMap::new();
            for edge in edges {
                if edge.visible {
                    variants.insert(edge_variant_key(&edge).to_owned(), edge.child);
                }
            }
            Ok((Some(target_artifact_id), variants))
        }
        .await;
        store::finish(tx, result).await
    }

    /// Fail-closed crash recovery when `status == STATUS_PREPARED` and `!source.summary.alive`.
    ///
    /// Proves from the frozen intent + durable graph/trash state that *this* exact promotion
    /// retired `source_artifact_id` (rejecting any concurrent user `delete_member`, raw
    /// `ItemMutation::Delete`, or competing target promotion), recovers the canonical
    /// target Work/Artifact UUIDs and transferred bindings, upgrades the receipt to
    /// `STATUS_GRAPH_COMMITTED`, and idempotently finalizes ownership transfer to
    /// `STATUS_COMPLETED`.
    async fn recover_prepared_promotion(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        request: &LocalPromotion<'_>,
        member_ext: &trove_core::library::catalog::ExternalId,
        prepared_row: &promotion_receipt::Model,
        intent: &FrozenPromotionIntent,
    ) -> Result<PromotionOutcome> {
        let catalog = library.catalog();
        let space = library.space();

        // 1. Fail closed if a concurrent user `delete_member` trashed this source artifact
        //    or any of its frozen prior binding edges.
        let prior_hashes: Vec<String> = intent
            .prior_bindings
            .iter()
            .map(|b| b.file_hash.clone())
            .collect();
        let prior_binding_ids: BTreeSet<&str> = intent
            .prior_bindings
            .iter()
            .map(|b| b.old_binding_id.as_str())
            .collect();
        let trashed_rows = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(request.workspace_id))
            .filter(entry::Column::FileHash.is_in(prior_hashes))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .all(&self.connection)
            .await?;
        for row in &trashed_rows {
            if let Ok(decoded) = decode_entry(row)
                && let Some(member) = decoded.member.as_option()
                && (member.artifact_id == request.source_artifact_id
                    || prior_binding_ids.contains(member.binding_id.as_str()))
            {
                let version = library
                    .state()
                    .await
                    .map_err(catalog_error)?
                    .applied_version;
                self.abort_prepared_intent(platform, library, prepared_row, intent, &version)
                    .await;
                return Err(Error::Conflict);
            }
        }

        // 2. Verify canonical target Work and Artifact exist, are live, unique, and linked.
        let target_works = catalog
            .lookup(
                Some(WORK_TYPE.into()),
                request.metadata.work_external_id().clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        let target_artifacts = catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                member_ext.clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        let ([target_work_entry], [target_artifact_entry]) = (
            target_works.entries.as_slice(),
            target_artifacts.entries.as_slice(),
        ) else {
            let version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            self.abort_prepared_intent(platform, library, prepared_row, intent, &version)
                .await;
            return Err(Error::Conflict);
        };
        let target_work_id = target_work_entry.item.id.clone();
        let target_artifact_id = target_artifact_entry.item.id.clone();
        if target_artifact_id == request.source_artifact_id
            || intent
                .retained_work_id
                .as_deref()
                .is_some_and(|rid| rid != target_work_id)
        {
            let version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            self.abort_prepared_intent(platform, library, prepared_row, intent, &version)
                .await;
            return Err(Error::Conflict);
        }

        // 3. Prove inside one consistent read transaction that:
        //    - Every prior source binding & location edge was explicitly UNLINKED (`!edge.alive`),
        //      ruling out raw `ItemMutation::Delete(source_artifact_id)`.
        //    - `target_work -> target_artifact` is live.
        //    - Every prior source binding was transferred to `target_artifact` (with canonical
        //      file claim key matching `member_ext + variant_key`) OR cleanly deduplicated against
        //      a pre-existing identical-byte variant captured in `intent.prior_target_variants`.
        //    - Every prior source location is now linked to `target_artifact`.
        let tx = self.begin().await?;
        let proof_result: Result<Option<(Option<String>, Vec<TransferredBinding>)>> = async {
            // Confirm `target_work -> target_artifact` live edge.
            let wa_edges =
                all_edges_from(&tx, &space, &target_work_id, WORK_ARTIFACT_RELATION).await?;
            if !wa_edges
                .iter()
                .any(|e| e.alive && e.visible && e.child == target_artifact_id)
            {
                return Ok(None);
            }

            // Confirm every prior binding edge on `source_artifact_id` was explicitly unlinked.
            for prior in &intent.prior_bindings {
                let old_edge = publication_edge(&tx, &space, &prior.old_binding_id)
                    .await
                    .map_err(item_error)?;
                if old_edge.is_some_and(|edge| edge.alive) {
                    return Ok(None);
                }
            }

            // Confirm every prior location edge on `source_artifact_id` was explicitly unlinked
            // and its location item is now linked to `target_artifact_id`.
            let target_loc_ids: BTreeSet<String> =
                all_edges_from(&tx, &space, &target_artifact_id, LOCATED_AT_RELATION)
                    .await?
                    .into_iter()
                    .filter(|edge| edge.visible)
                    .map(|edge| edge.child)
                    .collect();
            for prior_loc in &intent.prior_locations {
                let old_edge = publication_edge(&tx, &space, &prior_loc.old_edge_id)
                    .await
                    .map_err(item_error)?;
                if old_edge.is_some_and(|edge| edge.alive)
                    || !target_loc_ids.contains(&prior_loc.location_id)
                {
                    return Ok(None);
                }
            }

            // Inspect target artifact live representations.
            let target_rep_edges =
                all_edges_from(&tx, &space, &target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut target_by_variant: BTreeMap<String, ItemEdge> = BTreeMap::new();
            for edge in target_rep_edges {
                if edge.visible {
                    target_by_variant.insert(edge_variant_key(&edge).to_owned(), edge);
                }
            }

            let mut transferred = Vec::new();
            for prior in &intent.prior_bindings {
                let Some(target_edge) = target_by_variant.get(&prior.variant_key) else {
                    return Ok(None);
                };
                let Some(target_file) = publication_item(&tx, &space, &target_edge.child)
                    .await
                    .map_err(item_error)?
                else {
                    return Ok(None);
                };
                if !target_file.summary.alive
                    || target_file.summary.kind != ItemContentKind::File
                    || target_file
                        .summary
                        .file
                        .as_ref()
                        .is_none_or(|f| f.hash != prior.file_hash || f.size != prior.file_size)
                {
                    return Ok(None);
                }
                let expected_file_key = identity::file_external_id(member_ext, &prior.variant_key)
                    .and_then(|ext| ext.key())
                    .map_err(catalog_error)?;
                if target_edge.child == prior.file_id {
                    if target_file
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                        != Some(expected_file_key.as_str())
                    {
                        return Ok(None);
                    }
                    transferred.push(TransferredBinding {
                        file_id: prior.file_id.clone(),
                        file_hash: prior.file_hash.clone(),
                        file_size: prior.file_size,
                        old_artifact_id: request.source_artifact_id.to_owned(),
                        old_binding_id: prior.old_binding_id.clone(),
                        old_work_id: intent.old_work_id.clone(),
                        old_source_member_key: intent.old_source_member_key.clone(),
                        variant_key: prior.variant_key.clone(),
                        target_artifact_id: target_artifact_id.clone(),
                        target_binding_id: Some(target_edge.id.clone()),
                    });
                } else {
                    // Branch 3 exact-byte deduplication: valid ONLY when the target artifact
                    // already existed with this exact variant File before our promotion began,
                    // and our retired local File was not claimed by any other live artifact.
                    let matches_prior_target = intent.prior_target_artifact_id.as_deref()
                        == Some(target_artifact_id.as_str())
                        && intent
                            .prior_target_variants
                            .get(&prior.variant_key)
                            .map(String::as_str)
                            == Some(target_edge.child.as_str());
                    if !matches_prior_target {
                        return Ok(None);
                    }
                    let incoming =
                        all_edges_to(&tx, &space, &prior.file_id, ARTIFACT_FILE_RELATION).await?;
                    if incoming.iter().any(|edge| edge.visible) {
                        return Ok(None);
                    }
                }
            }

            let retired_work_id = if let Some(old_work_id) = intent.old_work_id.as_deref()
                && old_work_id != target_work_id
            {
                let old_work = publication_item(&tx, &space, old_work_id)
                    .await
                    .map_err(item_error)?;
                old_work
                    .is_some_and(|item| !item.summary.alive)
                    .then(|| old_work_id.to_owned())
            } else {
                None
            };

            Ok(Some((retired_work_id, transferred)))
        }
        .await;

        let Some((retired_work_id, transferred_bindings)) = store::finish(tx, proof_result).await?
        else {
            let version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            self.abort_prepared_intent(platform, library, prepared_row, intent, &version)
                .await;
            return Err(Error::Conflict);
        };

        // Ensure any work_body document is finalized idempotently after graph-commit recovery.
        let post_version = library
            .state()
            .await
            .map_err(catalog_error)?
            .applied_version;
        catalog
            .finalize_publication_body(request.metadata, Some(&target_work_id), None, &post_version)
            .await
            .map_err(catalog_error)?;

        let receipt = self
            .record_promotion_graph_committed(
                prepared_row,
                &target_work_id,
                &target_artifact_id,
                retired_work_id.as_deref(),
                &transferred_bindings,
            )
            .await?;
        self.finalize_promotion_receipt(&receipt).await?;
        self.replay_committed_receipt(&receipt).await
    }

    async fn replay_committed_receipt(
        &self,
        receipt: &promotion_receipt::Model,
    ) -> Result<PromotionOutcome> {
        let bindings: Vec<TransferredBinding> =
            serde_json::from_str(&receipt.transferred_bindings_json).map_err(|_| Error::Schema)?;
        let mut retired_binding_edge_ids: Vec<String> = bindings
            .into_iter()
            .map(|binding| binding.old_binding_id)
            .collect();
        retired_binding_edge_ids.sort();
        retired_binding_edge_ids.dedup();
        Ok(PromotionOutcome::MergedIntoExisting {
            work_id: receipt.target_work_id.clone(),
            artifact_id: receipt.target_artifact_id.clone(),
            retired_artifact_id: receipt.source_artifact_id.clone(),
            retired_work_id: receipt.retired_work_id.clone(),
            retired_binding_edge_ids,
            created_binding_edge_ids: Vec::new(),
            added_variants: Vec::new(),
            added_locations: 0,
        })
    }

    async fn abort_prepared_intent(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        prepared_row: &promotion_receipt::Model,
        intent: &FrozenPromotionIntent,
        expected_version: &weft_core::items::ItemVersion,
    ) {
        if intent.unhid_retained_work
            && let Some(work_id) = intent.retained_work_id.as_deref()
        {
            // Only re-hide the retained work if no live artifact became attached to it.
            let has_live_artifact = library
                .query(
                    trove_core::library::ItemQuery {
                        scope: trove_core::library::ItemQueryScope::Children {
                            parent: work_id.to_owned(),
                            relation: WORK_ARTIFACT_RELATION.into(),
                        },
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    String::new(),
                    1,
                )
                .await
                .map(|page| !page.entries.is_empty())
                .unwrap_or(true);
            if !has_live_artifact {
                self.rehide_retained_work_best_effort(
                    platform,
                    &library.space(),
                    work_id,
                    &prepared_row.source_artifact_id,
                    expected_version,
                )
                .await;
            }
        }
        let Ok(tx) = self.begin().await else {
            return;
        };
        let delete_res = promotion_receipt::Entity::delete_many()
            .filter(promotion_receipt::Column::Workspace.eq(&prepared_row.workspace))
            .filter(
                promotion_receipt::Column::SourceArtifactId.eq(&prepared_row.source_artifact_id),
            )
            .filter(promotion_receipt::Column::Status.eq(STATUS_PREPARED))
            .filter(promotion_receipt::Column::CommandDigest.eq(&prepared_row.command_digest))
            .exec(&tx)
            .await
            .map(|_| ())
            .map_err(Error::from);
        let _ = store::finish(tx, delete_res).await;
    }

    async fn inspect_source_for_promotion(
        &self,
        library: &Library,
        source: &Item,
        inspected: &LocalPromotionSource,
        request: &LocalPromotion<'_>,
        target_member_key: &str,
    ) -> Result<SourceInspection> {
        if source.summary.kind != ItemContentKind::Metadata
            || !source.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
        {
            return Ok(SourceInspection::Conflict(
                "promotion source must be a live trove:artifact".into(),
            ));
        }
        let space = library.space();
        let tx = self.begin().await?;
        let result = async {
            let rep_edges = all_edges_from(
                &tx,
                &space,
                request.source_artifact_id,
                ARTIFACT_FILE_RELATION,
            )
            .await?;
            let mut reps = Vec::new();
            let mut retained_source_bindings = BTreeSet::new();
            for edge in &rep_edges {
                if !edge.alive {
                    // Record every hidden/deleted binding edge on this local artifact so
                    // `Catalog::promote_local_member` blocks retiring the shell cleanly.
                    retained_source_bindings.insert(edge.id.clone());
                    continue;
                }
                if !edge.visible {
                    continue;
                }
                let variant_key = edge_variant_key(edge).to_owned();
                if ManagementStore::recently_deleted_excludes_variant_in_transaction(
                    &tx,
                    request.workspace_id,
                    target_member_key,
                    &variant_key,
                )
                .await?
                {
                    return Ok(SourceInspection::SuppressedByDeletion);
                }
                let Some(file_item) = publication_item(&tx, &space, &edge.child)
                    .await
                    .map_err(item_error)?
                else {
                    return Ok(SourceInspection::Conflict(
                        "source representation file is missing".into(),
                    ));
                };
                let Some(file) = file_item.summary.file else {
                    return Ok(SourceInspection::Conflict(
                        "source representation target is not a File item".into(),
                    ));
                };
                reps.push(FrozenSourceBinding {
                    old_binding_id: edge.id.clone(),
                    file_id: edge.child.clone(),
                    file_hash: file.hash,
                    file_size: file.size,
                    variant_key,
                });
            }
            if reps.is_empty() && retained_source_bindings.is_empty() {
                return Ok(SourceInspection::Conflict(
                    "promotion source artifact has no file representation".into(),
                ));
            }
            reps.sort_by(|a, b| a.old_binding_id.cmp(&b.old_binding_id));

            let mut locations: Vec<FrozenSourceLocation> =
                all_edges_from(&tx, &space, request.source_artifact_id, LOCATED_AT_RELATION)
                    .await?
                    .into_iter()
                    .filter(|edge| edge.alive && edge.visible)
                    .map(|edge| FrozenSourceLocation {
                        old_edge_id: edge.id,
                        location_id: edge.child,
                    })
                    .collect();
            locations.sort_by(|a, b| a.old_edge_id.cmp(&b.old_edge_id));

            let parent_edges = all_edges_to(
                &tx,
                &space,
                request.source_artifact_id,
                WORK_ARTIFACT_RELATION,
            )
            .await?;
            let mut old_work_id = inspected.work_id.clone();
            let mut block_work_retirement = false;
            for parent_edge in &parent_edges {
                if !parent_edge.alive {
                    continue;
                }
                if old_work_id.is_none() {
                    old_work_id = Some(parent_edge.parent.clone());
                }
                // If the local Work still owns any hidden/trashed sibling artifact or
                // retained recently-deleted entry, keep the local Work alive via
                // `PromotionRequest.block_work_retirement`.
                let siblings =
                    all_edges_from(&tx, &space, &parent_edge.parent, WORK_ARTIFACT_RELATION)
                        .await?;
                for sib in &siblings {
                    if sib.child == request.source_artifact_id {
                        continue;
                    }
                    if !sib.alive {
                        block_work_retirement = true;
                        break;
                    }
                    let sib_item = publication_item(&tx, &space, &sib.child)
                        .await
                        .map_err(item_error)?;
                    if !sib_item.is_some_and(|item| item.summary.alive) {
                        block_work_retirement = true;
                        break;
                    }
                }
                if !block_work_retirement
                    && let Some(work_item) = publication_item(&tx, &space, &parent_edge.parent)
                        .await
                        .map_err(item_error)?
                    && let Some(src_work_key) = work_item
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                {
                    let has_retained_entry = entry::Entity::find()
                        .select_only()
                        .column(entry::Column::TrashId)
                        .filter(entry::Column::Workspace.eq(request.workspace_id))
                        .filter(entry::Column::SourceWorkKey.eq(src_work_key))
                        .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                        .into_tuple::<String>()
                        .one(&tx)
                        .await?
                        .is_some();
                    if has_retained_entry {
                        block_work_retirement = true;
                    }
                }
            }

            let old_source_member_key = source
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);

            Ok(SourceInspection::Ready {
                reps,
                locations,
                old_work_id,
                old_source_member_key,
                block_work_retirement,
                retained_source_bindings,
            })
        }
        .await;
        store::finish(tx, result).await
    }

    async fn find_retained_canonical_work(
        &self,
        library: &Library,
        workspace_id: &str,
        target_work_key: &str,
    ) -> Result<Option<Item>> {
        let Some(row) = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(workspace_id))
            .filter(entry::Column::SourceWorkKey.eq(target_work_key))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let work_id = decode_entry(&row)?
            .member
            .into_option()
            .ok_or(Error::Schema)?
            .work_id;
        let work = library.get(work_id).await.map_err(catalog_error)?;
        Ok(Some(work))
    }

    async fn rehide_retained_work_best_effort(
        &self,
        platform: &weft_storage::Store,
        space: &ItemSpaceKey,
        work_id: &str,
        source_artifact_id: &str,
        expected_version: &weft_core::items::ItemVersion,
    ) {
        let Ok(tx) = self.begin().await else {
            return;
        };
        let rehide_cmd = format!(
            "trove:catalog:promote-rehide-work:{work_id}:{source_artifact_id}:{}",
            uuid::Uuid::now_v7()
        );
        let changes = vec![ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(work_id.to_owned()),
            tag: work_id.to_owned(),
            hidden: true,
        }];
        match platform
            .item_mutate_for_publish(&tx, space, &rehide_cmd, expected_version, &changes)
            .await
        {
            Ok((applied, committed)) if applied.receipt.applied && applied.receipt.durable => {
                if store::finish(tx, Ok(())).await.is_ok() {
                    platform.publish_committed_items(space, committed);
                }
            }
            _ => {
                let _ = store::finish::<()>(tx, Err(Error::Conflict)).await;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn collect_transferred_bindings(
        &self,
        library: &Library,
        source_artifact_id: &str,
        old_work_id: Option<&str>,
        old_source_member_key: Option<&str>,
        source_reps: &[FrozenSourceBinding],
        target_artifact_id: &str,
        retired_binding_edge_ids: &[String],
        created_binding_edge_ids: &[String],
    ) -> Result<Vec<TransferredBinding>> {
        let retired_set: BTreeSet<&str> = retired_binding_edge_ids
            .iter()
            .map(String::as_str)
            .collect();
        let created_set: BTreeSet<&str> = created_binding_edge_ids
            .iter()
            .map(String::as_str)
            .collect();
        let space = library.space();
        let tx = self.begin().await?;
        let result = async {
            let target_edges =
                all_edges_from(&tx, &space, target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut target_by_file: BTreeMap<String, String> = BTreeMap::new();
            for edge in target_edges {
                if edge.visible
                    && (created_set.is_empty() || created_set.contains(edge.id.as_str()))
                {
                    target_by_file.insert(edge.child, edge.id);
                }
            }
            let mut transferred = Vec::new();
            for rep in source_reps {
                if !retired_set.is_empty() && !retired_set.contains(rep.old_binding_id.as_str()) {
                    continue;
                }
                let Some(target_binding_id) = target_by_file.get(&rep.file_id) else {
                    // Branch 3 deduplication kept the target's existing File item instead of
                    // transferring this local File item.
                    continue;
                };
                transferred.push(TransferredBinding {
                    file_id: rep.file_id.clone(),
                    file_hash: rep.file_hash.clone(),
                    file_size: rep.file_size,
                    old_artifact_id: source_artifact_id.to_owned(),
                    old_binding_id: rep.old_binding_id.clone(),
                    old_work_id: old_work_id.map(str::to_owned),
                    old_source_member_key: old_source_member_key.map(str::to_owned),
                    variant_key: rep.variant_key.clone(),
                    target_artifact_id: target_artifact_id.to_owned(),
                    target_binding_id: Some(target_binding_id.clone()),
                });
            }
            Ok(transferred)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn record_promotion_graph_committed(
        &self,
        prepared_row: &promotion_receipt::Model,
        target_work_id: &str,
        target_artifact_id: &str,
        retired_work_id: Option<&str>,
        transferred_bindings: &[TransferredBinding],
    ) -> Result<promotion_receipt::Model> {
        let transferred_bindings_json =
            serde_json::to_string(transferred_bindings).map_err(|_| Error::Schema)?;
        let tx = self.begin().await?;
        let result = async {
            let current = promotion_receipt::Entity::find_by_id((
                prepared_row.workspace.clone(),
                prepared_row.source_artifact_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Schema)?;
            if current.command_digest != prepared_row.command_digest {
                return Err(Error::Conflict);
            }
            if matches!(
                current.status.as_str(),
                STATUS_GRAPH_COMMITTED | STATUS_COMPLETED
            ) {
                return Ok(current);
            }
            if current.status != STATUS_PREPARED {
                return Err(Error::Schema);
            }
            let mut active: promotion_receipt::ActiveModel = current.into();
            active.target_work_id = Set(target_work_id.to_owned());
            active.target_artifact_id = Set(target_artifact_id.to_owned());
            active.retired_work_id = Set(retired_work_id.map(str::to_owned));
            active.transferred_bindings_json = Set(transferred_bindings_json);
            active.status = Set(STATUS_GRAPH_COMMITTED.to_owned());
            active.update(&tx).await.map_err(Error::from)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn finalize_promotion_receipt(&self, receipt: &promotion_receipt::Model) -> Result<()> {
        let bindings: Vec<TransferredBinding> =
            serde_json::from_str(&receipt.transferred_bindings_json).map_err(|_| Error::Schema)?;
        let tx = self.begin().await?;
        let result = async {
            for binding in &bindings {
                let new_owner = LogicalFileOwner {
                    source_provider: receipt.provider.clone(),
                    work_key: receipt.target_work_key.clone(),
                    member_key: receipt.target_member_key.clone(),
                    variant_key: binding.variant_key.clone(),
                };
                ManagementStore::transfer_file_ownership_in_transaction(
                    &tx,
                    &receipt.workspace,
                    &binding.file_id,
                    &new_owner,
                )
                .await?;
            }
            if let Some(current) = promotion_receipt::Entity::find_by_id((
                receipt.workspace.clone(),
                receipt.source_artifact_id.clone(),
            ))
            .one(&tx)
            .await?
                && current.status == STATUS_GRAPH_COMMITTED
            {
                let mut active: promotion_receipt::ActiveModel = current.into();
                active.status = Set(STATUS_COMPLETED.to_owned());
                active.update(&tx).await?;
            }
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    /// Inspect a persisted promotion receipt (primarily for diagnostics and crash-recovery tests).
    #[cfg(test)]
    pub(crate) async fn promotion_receipt_status(
        &self,
        workspace: &str,
        source_artifact_id: &str,
    ) -> Result<Option<String>> {
        Ok(promotion_receipt::Entity::find_by_id((
            workspace.to_owned(),
            source_artifact_id.to_owned(),
        ))
        .one(&self.connection)
        .await?
        .map(|row| row.status))
    }

    #[cfg(test)]
    pub(crate) async fn set_promotion_receipt_status_for_test(
        &self,
        workspace: &str,
        source_artifact_id: &str,
        status: &str,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            let row = promotion_receipt::Entity::find_by_id((
                workspace.to_owned(),
                source_artifact_id.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
            let mut active: promotion_receipt::ActiveModel = row.into();
            active.status = Set(status.to_owned());
            active.update(&tx).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }
}

/// Load exact `TransferredBinding` records for `(workspace, target_artifact_id, file_id, file)`
/// so deletion and reclamation recognize retired local edges belonging to a promoted File.
/// Uncommitted `STATUS_PREPARED` intents are strictly excluded.
pub(super) async fn transferred_bindings_for_target_in_transaction(
    tx: &DatabaseTransaction,
    workspace: &str,
    target_artifact_id: &str,
    file_id: &str,
    file: &ItemFile,
) -> Result<Vec<TransferredBinding>> {
    let rows = promotion_receipt::Entity::find()
        .filter(promotion_receipt::Column::Workspace.eq(workspace))
        .filter(promotion_receipt::Column::TargetArtifactId.eq(target_artifact_id))
        .filter(promotion_receipt::Column::Status.is_in([STATUS_GRAPH_COMMITTED, STATUS_COMPLETED]))
        .all(tx)
        .await?;
    let mut matches = Vec::new();
    for row in rows {
        let bindings: Vec<TransferredBinding> =
            serde_json::from_str(&row.transferred_bindings_json).map_err(|_| Error::Schema)?;
        for binding in bindings {
            if binding.file_id == file_id
                && binding.file_hash == file.hash
                && binding.file_size == file.size
                && binding.target_artifact_id == target_artifact_id
            {
                matches.push(binding);
            }
        }
    }
    Ok(matches)
}

async fn all_edges_from(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    parent: &str,
    relation: &str,
) -> Result<Vec<ItemEdge>> {
    let mut edges: Vec<ItemEdge> = Vec::new();
    loop {
        let after = edges.last().map(|edge| edge.id.as_str());
        let mut page = publication_edges_from(tx, space, parent, relation, after, store::MAX_PAGE)
            .await
            .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        edges.append(&mut page);
        if !full {
            return Ok(edges);
        }
    }
}

async fn all_edges_to(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child: &str,
    relation: &str,
) -> Result<Vec<ItemEdge>> {
    let mut edges: Vec<ItemEdge> = Vec::new();
    loop {
        let after = edges.last().map(|edge| edge.id.as_str());
        let mut page = publication_edges_to(tx, space, child, relation, after, store::MAX_PAGE)
            .await
            .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        edges.append(&mut page);
        if !full {
            return Ok(edges);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recently_deleted::schema::file_owner;
    use std::sync::Arc;
    use trove_core::library::{
        ItemOrderTarget,
        catalog::{
            Record,
            facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, SOURCE_PROVIDER, VARIANT_KEY},
            identity::{LocalMemberIdentity, LocalPromotionEvidence},
            projection::PublishedFile,
            record_mutation,
        },
        views::presets::DATE_TYPE_VIEW,
    };
    use weft_core::{
        CancellationToken,
        files::FileStore,
        lan::{LanConfig, serve_lan_service},
        managed_files::ManagedFiles,
        peer::{PeerScope, PeerService, RouteConfig, RouteSession},
        rpc::{Handler, configured_service, router},
        service::Owner,
    };
    use weft_storage::pairings::{PairingRecord, PairingRoute};

    struct LocalShell {
        work_id: String,
        artifact_id: String,
        binding_id: String,
        file_id: String,
        file: ItemFile,
    }

    async fn create_local_shell(
        dir: &std::path::Path,
        files: &ManagedFiles,
        library: &Library,
        name: &str,
        bytes: &[u8],
    ) -> LocalShell {
        let path = dir.join(format!("{}-{name}", uuid::Uuid::now_v7()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = files.import_file(&path).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        };
        let local = LocalMemberIdentity::new_v7(LocalPromotionEvidence {
            original_name: Some(name.into()),
            ..Default::default()
        })
        .unwrap();
        let local_member_ext = local.external_id().unwrap();
        let local_work_ext = local.work_external_id().unwrap();
        let local_file_ext = identity::file_external_id(&local_member_ext, "original").unwrap();
        let created = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![
                    record_mutation(
                        "work".into(),
                        Record {
                            type_id: WORK_TYPE.into(),
                            title: format!("Local {name}"),
                            external_id: Some(local_work_ext),
                            properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                        },
                    )
                    .unwrap(),
                    record_mutation(
                        "artifact".into(),
                        Record {
                            type_id: ARTIFACT_TYPE.into(),
                            title: name.into(),
                            external_id: Some(local_member_ext),
                            properties: [
                                (SOURCE_PROVIDER.into(), "local".into()),
                                (MEDIA_KIND.into(), "video".into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                            ]
                            .into(),
                        },
                    )
                    .unwrap(),
                    ItemMutation::Create {
                        temp_id: "file".into(),
                        kind: ItemContentKind::File,
                        types: vec![
                            trove_core::library::catalog::CATALOG_TYPE.into(),
                            trove_core::library::catalog::FILE_TYPE.into(),
                        ],
                        title: name.into(),
                        properties: [(
                            EXTERNAL_ID_PROPERTY.into(),
                            local_file_ext.key().unwrap().into(),
                        )]
                        .into(),
                        file: Some(file.clone()),
                    },
                    ItemMutation::Link {
                        temp_id: "wa".into(),
                        parent: ItemRef::Temp("work".into()),
                        child: ItemRef::Temp("artifact".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "rep".into(),
                        parent: ItemRef::Temp("artifact".into()),
                        child: ItemRef::Temp("file".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: name.into(),
                        properties: [
                            (VARIANT_KEY.into(), "original".into()),
                            (IS_PREFERRED.into(), true.into()),
                            (MEDIA_KIND.into(), "video".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        LocalShell {
            work_id: created.created_items["work"].clone(),
            artifact_id: created.created_items["artifact"].clone(),
            binding_id: created.created_edges["rep"].clone(),
            file_id: created.created_items["file"].clone(),
            file,
        }
    }

    fn canonical_meta(
        work_val: &str,
        media_val: &str,
        title: &str,
        name: &str,
    ) -> PublicationMetadata {
        let bytes = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": work_val }, "title": title },
            "media": { "external_id": { "namespace": "trove.alpha", "value": media_val }, "name": name, "kind": "video", "mime": "video/mp4" }
        }))
        .unwrap();
        PublicationMetadata::parse(&bytes).unwrap()
    }

    #[tokio::test]
    async fn promotion_receipt_crash_recovery_from_graph_committed_finishes_to_completed() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("promo-crash.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-crash-ws";
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "clip.mp4",
            b"crash-recovery-bytes",
        )
        .await;
        let meta = canonical_meta("post:crash", "media:crash", "Canonical Clip", "clip.mp4");

        let outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id,
            artifact_id,
            retired_binding_edge_ids,
            ..
        } = outcome
        else {
            panic!("expected CreatedCanonical, got {outcome:?}");
        };
        assert_eq!(retired_binding_edge_ids.len(), 1);
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );

        // Simulate crash between graph commit and finalization by rolling receipt back to `graph_committed`.
        store
            .set_promotion_receipt_status_for_test(
                workspace,
                &shell.artifact_id,
                STATUS_GRAPH_COMMITTED,
            )
            .await
            .unwrap();
        let version_before = library.state().await.unwrap().applied_version;
        let recovered = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            recovered,
            PromotionOutcome::MergedIntoExisting {
                work_id,
                artifact_id,
                retired_artifact_id: shell.artifact_id.clone(),
                retired_work_id: Some(shell.work_id),
                retired_binding_edge_ids,
                created_binding_edge_ids: Vec::new(),
                added_variants: Vec::new(),
                added_locations: 0,
            }
        );
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        assert_eq!(
            library.state().await.unwrap().applied_version,
            version_before
        );

        // Retrying the same source artifact against a DIFFERENT canonical target conflicts cleanly.
        let other_meta = canonical_meta("post:other", "media:other", "Other", "other.mp4");
        let conflict = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &other_meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(conflict, PromotionOutcome::Conflict { .. }));

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn two_phase_post_graph_commit_crash_recovers_uuids_and_transfers_file_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-post-commit-crash.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-post-commit-ws";
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "post-commit.mp4",
            b"post-graph-commit-crash-bytes",
        )
        .await;
        let meta = canonical_meta(
            "post:post-commit",
            "media:post-commit",
            "Post Commit Work",
            "post-commit.mp4",
        );

        // Inject a crash IMMEDIATELY AFTER `Catalog::promote_local_member` commits to the graph,
        // leaving the receipt stuck at `STATUS_PREPARED` and `file_owner` untransferred.
        let crashed = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
                PromotionCrashPoint::AfterGraphCommit,
            )
            .await;
        assert!(crashed.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );
        assert!(
            !library
                .get(shell.artifact_id.clone())
                .await
                .unwrap()
                .summary
                .alive,
            "graph commit already retired local source artifact"
        );
        assert!(
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&store.connection)
                .await
                .unwrap()
                .is_none(),
            "ownership transfer had not yet finalized before the crash"
        );

        // Retrying against a DIFFERENT target while stuck at `STATUS_PREPARED` MUST reject.
        let competing = canonical_meta("post:competing", "media:competing", "Competing", "c.mp4");
        let rejected = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &competing,
                    view: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(rejected, PromotionOutcome::Conflict { .. }));

        // Retrying the exact original promotion proves retirement, recovers canonical UUIDs
        // without mutating the graph twice, and transfers `trove_management_file_owner`!
        let version_after_crash = library.state().await.unwrap().applied_version;
        let recovered = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::MergedIntoExisting {
            work_id,
            artifact_id,
            retired_artifact_id,
            retired_work_id,
            retired_binding_edge_ids,
            ..
        } = recovered
        else {
            panic!("expected recovered MergedIntoExisting, got {recovered:?}");
        };
        assert_eq!(retired_artifact_id, shell.artifact_id);
        assert_eq!(retired_work_id.as_deref(), Some(shell.work_id.as_str()));
        assert_eq!(retired_binding_edge_ids, vec![shell.binding_id.clone()]);
        assert_eq!(
            library.state().await.unwrap().applied_version,
            version_after_crash,
            "recovery must not emit duplicate graph mutations"
        );
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        let owner_row =
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&store.connection)
                .await
                .unwrap()
                .expect("file ownership transferred during recovery");
        assert_eq!(owner_row.source_provider, "trove.alpha");
        assert_eq!(
            owner_row.member_key,
            meta.member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap()
        );
        // Verify canonical graph points directly to the transferred File via Work->Artifact->File.
        let files_for_work = library.catalog().files_for_work(&work_id).await.unwrap();
        assert_eq!(files_for_work.len(), 1);
        assert_eq!(files_for_work[0].summary.id, shell.file_id);
        assert!(library.get(artifact_id).await.unwrap().summary.alive);

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn two_phase_unhide_crash_recovers_retained_canonical_work_and_competing_target_is_rejected()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("promo-unhide.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-unhide-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        // Seed canonical Work W with Page 1, then delete Page 1 into `recently_deleted`
        // so Work W is retained and hidden (`!alive`).
        let p1_path = dir.path().join("page1.mp4");
        std::fs::write(&p1_path, b"page-1-retained-work").unwrap();
        let p1_man = files.import_file(&p1_path).await.unwrap();
        let p1_file = ItemFile {
            hash: p1_man.hash.clone(),
            size: p1_man.size,
            media_type: "video/mp4".into(),
        };
        let p1_file_id = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "page1.mp4".into(),
                    properties: Default::default(),
                    file: Some(p1_file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["f"]
            .clone();
        let p1_meta = canonical_meta("post:retained", "media:p1", "Retained Work", "page1.mp4");
        library
            .catalog()
            .project_metadata(
                "trove.alpha",
                PublishedFile {
                    item_id: &p1_file_id,
                    file: Some(&p1_file),
                    ..Default::default()
                },
                &p1_meta,
            )
            .await
            .unwrap();
        let p1_work_id = library.catalog().works_for_file(&p1_file_id).await.unwrap()[0]
            .summary
            .id
            .clone();
        let p1_art_entry = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Parents {
                        child: p1_file_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let p1_art_id = p1_art_entry.item.id;
        let p1_binding_id = p1_art_entry.edge.unwrap().id;
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: p1_work_id.clone(),
                        artifact_id: p1_art_id.clone(),
                        binding_id: p1_binding_id,
                        file_id: p1_file_id,
                        file: Some(PublicationFile {
                            hash: p1_file.hash,
                            size: p1_file.size,
                            media_type: p1_file.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "page1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();
        assert!(!library.get(p1_work_id.clone()).await.unwrap().summary.alive);

        // Create a local shell for Page 2 and inject a crash right after unhiding Work W.
        let p2_shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "page2.mp4",
            b"page-2-promote-bytes",
        )
        .await;
        let p2_meta = canonical_meta("post:retained", "media:p2", "Retained Work", "page2.mp4");
        let crashed = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &p2_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &p2_meta,
                    view: None,
                },
                PromotionCrashPoint::AfterUnhideRetainedWork,
            )
            .await;
        assert!(crashed.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &p2_shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );
        assert!(library.get(p1_work_id.clone()).await.unwrap().summary.alive);

        // Competing target promotion against the admitted `STATUS_PREPARED` intent MUST be rejected.
        let competing_meta = canonical_meta("post:other", "media:other", "Other", "other.mp4");
        let competing = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &p2_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &competing_meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(competing, PromotionOutcome::Conflict { .. }));
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &p2_shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // Retrying the admitted promotion finishes cleanly, reusing the exact retained Work UUID
        // while keeping deleted Page 1 hidden!
        let finished = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &p2_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &p2_meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical { work_id, .. } = finished else {
            panic!("expected CreatedCanonical, got {finished:?}");
        };
        assert_eq!(work_id, p1_work_id);
        assert!(!library.get(p1_art_id).await.unwrap().summary.alive);
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &p2_shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn concurrent_user_deletion_rejects_stale_prepared_promotion_for_both_trash_and_raw_delete()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-concurrent-delete.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-delete-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        // Subcase 1: Concurrent `delete_member` (Trash) right after Phase 1 intent admission,
        // even when a canonical target with identical bytes ALREADY exists!
        let bytes = b"identical-bytes-concurrent-delete";
        let shell1 = create_local_shell(dir.path(), &files, &library, "del1.mp4", bytes).await;
        let meta1 = canonical_meta("post:del1", "media:del1", "Existing Canonical", "del1.mp4");
        let existing_file_id = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "ef".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "del1.mp4".into(),
                    properties: Default::default(),
                    file: Some(shell1.file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["ef"]
            .clone();
        library
            .catalog()
            .project_metadata(
                "trove.alpha",
                PublishedFile {
                    item_id: &existing_file_id,
                    file: Some(&shell1.file),
                    ..Default::default()
                },
                &meta1,
            )
            .await
            .unwrap();

        // Pause promotion right after Phase 1 (`STATUS_PREPARED`).
        let paused = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell1.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta1,
                    view: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(paused.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell1.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // User concurrently trashes the local source artifact via `delete_member`.
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: shell1.work_id.clone(),
                        artifact_id: shell1.artifact_id.clone(),
                        binding_id: shell1.binding_id.clone(),
                        file_id: shell1.file_id.clone(),
                        file: Some(PublicationFile {
                            hash: shell1.file.hash.clone(),
                            size: shell1.file.size,
                            media_type: shell1.file.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "del1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();

        // Retrying the stale promotion MUST reject with `Error::Conflict` and clean up
        // the aborted `STATUS_PREPARED` intent — never conflating Trash with promotion!
        let stale = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell1.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta1,
                    view: None,
                },
            )
            .await;
        assert!(matches!(stale, Err(Error::Conflict)));
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell1.artifact_id)
                .await
                .unwrap(),
            None
        );

        // Subcase 2: Concurrent raw `ItemMutation::Delete(source_artifact_id)` without unlinking
        // its representation edge — even when target already holds matching bytes — MUST also reject!
        let shell2 = create_local_shell(dir.path(), &files, &library, "del2.mp4", bytes).await;
        let paused2 = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell2.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta1,
                    view: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(paused2.is_err());
        library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(shell2.artifact_id.clone()),
                }],
            )
            .await
            .unwrap();
        let stale2 = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell2.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta1,
                    view: None,
                },
            )
            .await;
        assert!(matches!(stale2, Err(Error::Conflict)));
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell2.artifact_id)
                .await
                .unwrap(),
            None
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dual_replica_promotion_converges_and_replica_recovers_prepared_intent_after_sync() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let workspace = "promo-dual-replica-ws";
        let scope = PeerScope {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
        };

        // Open Authority (Replica 1) and Replica 2 with isolated SQLite + CAS roots.
        let r1_url = format!("sqlite:{}", dir.path().join("r1.db").display());
        let r2_url = format!("sqlite:{}", dir.path().join("r2.db").display());
        weft_storage::Store::migrate(&r1_url).await.unwrap();
        weft_storage::Store::migrate(&r2_url).await.unwrap();
        let r1_platform = Arc::new(weft_storage::Store::open_existing(&r1_url).await.unwrap());
        let r1_owner = Owner::open_existing_with_route(&r1_url, None)
            .await
            .unwrap();
        let r1_cas = FileStore::open(dir.path().join("r1-cas")).unwrap();
        r1_owner.attach_files(r1_cas.clone()).unwrap();
        let mut r1_store = ManagementStore::open(&r1_platform).await.unwrap();
        r1_store.attach_owner(&r1_owner);

        // Start LAN sync endpoint on Replica 1.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let key = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = key.cert.pem();
        let key_pem = key.signing_key.serialize_pem();
        let bearer = uuid::Uuid::now_v7().to_string().replace('-', "");
        let peer_service = PeerService::new(r1_owner.clone(), scope.clone()).unwrap();
        let app = configured_service(peer_service.register(router(Handler::Owner {
            owner: r1_owner.clone(),
            allow_proxy: false,
        })));
        let lan_stop = CancellationToken::new();
        let lan_cfg = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), &bearer)
            .unwrap()
            .with_files(r1_cas.clone());
        let server_task = tokio::spawn(serve_lan_service(listener, app, lan_stop.clone(), lan_cfg));

        let pairing = PairingRecord {
            id: "promo-r1".into(),
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
            base_url: format!("https://{addr}"),
            trusted_cert_pem: cert_pem,
            bearer_token: bearer,
            route: PairingRoute::Https,
            enabled: true,
        };
        let route = RouteConfig {
            scope: scope.clone(),
            target_node_id: r1_owner.identity().to_owned(),
            lan_pairing_id: pairing.id.clone(),
            cloud: None,
            cached_lan_origins: Vec::new(),
        };
        let r2_platform = Arc::new(weft_storage::Store::open_existing(&r2_url).await.unwrap());
        let r2_owner = Owner::open_existing_with_route(&r2_url, Some(&route))
            .await
            .unwrap();
        let r2_cas = FileStore::open(dir.path().join("r2-cas")).unwrap();
        r2_owner.attach_files(r2_cas.clone()).unwrap();
        let mut r2_store = ManagementStore::open(&r2_platform).await.unwrap();
        r2_store.attach_owner(&r2_owner);

        let route_session = RouteSession::open_fixed_with_item_sync(&r2_owner, route, pairing)
            .await
            .unwrap();
        async fn sync_until(target_ver: weft_core::items::ItemVersion, lib: &Library) {
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                let mut tick = tokio::time::interval(std::time::Duration::from_millis(25));
                loop {
                    tick.tick().await;
                    let state = lib.state().await.unwrap();
                    let covered = target_ver.iter().all(|need| {
                        state.applied_version.iter().any(|have| {
                            have.peer_id == need.peer_id && have.counter >= need.counter
                        })
                    });
                    if covered && state.pending == 0 {
                        return;
                    }
                }
            })
            .await
            .expect("replica sync timed out");
        }

        let r1_lib = Library::local(r1_owner.clone(), workspace);
        let r2_lib = Library::local(r2_owner.clone(), workspace);
        r1_lib.catalog().initialize().await.unwrap();

        // Seed a local member on Replica 1 and sync it to Replica 2.
        let r1_files = r1_owner.files().unwrap();
        let shell = create_local_shell(
            dir.path(),
            &r1_files,
            &r1_lib,
            "shared-local.mp4",
            b"dual-replica-promotion-bytes",
        )
        .await;
        let seeded_ver = r1_lib.state().await.unwrap().applied_version;
        sync_until(seeded_ver, &r2_lib).await;

        let meta = canonical_meta(
            "post:dual",
            "media:dual",
            "Dual Replica Work",
            "shared-local.mp4",
        );

        // Replica 2 admits a Phase-1 `STATUS_PREPARED` intent and crashes BEFORE graph commit.
        let r2_paused = r2_store
            .promote_local_member_with_crash_for_test(
                &r2_platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(r2_paused.is_err());
        assert_eq!(
            r2_store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // Meanwhile, Replica 1 commits the promotion to the canonical identity and syncs to Replica 2.
        let r1_outcome = r1_store
            .promote_local_member(
                &r1_platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id: r1_work_id,
            artifact_id: r1_art_id,
            ..
        } = r1_outcome
        else {
            panic!("expected CreatedCanonical on Replica 1, got {r1_outcome:?}");
        };
        let promoted_ver = r1_lib.state().await.unwrap().applied_version;
        sync_until(promoted_ver, &r2_lib).await;

        // Replica 2 retries its prepared promotion: MUST converge cleanly to Replica 1's EXACT
        // canonical Work/Artifact UUIDs with ZERO duplicate items and transfer local `file_owner`!
        let r2_ver_before = r2_lib.state().await.unwrap().applied_version;
        let r2_recovered = r2_store
            .promote_local_member(
                &r2_platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata: &meta,
                    view: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::MergedIntoExisting {
            work_id: r2_work_id,
            artifact_id: r2_art_id,
            ..
        } = r2_recovered
        else {
            panic!("expected converged MergedIntoExisting on Replica 2, got {r2_recovered:?}");
        };
        assert_eq!(r2_work_id, r1_work_id);
        assert_eq!(r2_art_id, r1_art_id);
        assert_eq!(
            r2_lib.state().await.unwrap().applied_version,
            r2_ver_before,
            "Replica 2 convergence must not mint duplicate canonical items"
        );
        assert_eq!(
            r2_store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        let r2_owner_row =
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&r2_store.connection)
                .await
                .unwrap()
                .expect("Replica 2 transferred file ownership");
        assert_eq!(
            r2_owner_row.member_key,
            meta.member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap()
        );
        let r2_works = r2_lib
            .catalog()
            .works_for_file(&shell.file_id)
            .await
            .unwrap();
        assert_eq!(r2_works.len(), 1);
        assert_eq!(r2_works[0].summary.id, r1_work_id);

        route_session.close().await.unwrap();
        lan_stop.cancel();
        let _ = server_task.await;
        drop((r1_lib, r2_lib, r1_store, r2_store, r1_files));
        r2_owner.close().await.unwrap();
        r1_owner.close().await.unwrap();
        Arc::try_unwrap(r2_platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        Arc::try_unwrap(r1_platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
