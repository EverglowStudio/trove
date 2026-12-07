//! Atomic 3-branch `local -> provider` promotion guarded by the deletion-suppression fence,
//! durable promotion receipts, and retained-source safety checks.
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
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, WORK_ARTIFACT_RELATION,
        WORK_TYPE,
        projection::{
            LocalPromotionSource, PromotionOutcome, PromotionRequest, PublicationMetadata,
        },
    },
    views::ProviderViewSpec,
};
use weft_storage::items::publication::{
    publication_edges_from, publication_edges_to, publication_item,
};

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

#[derive(Clone, Debug)]
struct SourceRepSnapshot {
    old_binding_id: String,
    file_id: String,
    file_hash: String,
    file_size: u64,
    variant_key: String,
}

enum SourceInspection {
    Ready {
        reps: Vec<SourceRepSnapshot>,
        old_work_id: Option<String>,
        old_source_member_key: Option<String>,
        block_work_retirement: bool,
        retained_source_bindings: BTreeSet<String>,
    },
    SuppressedByDeletion,
    Conflict(String),
}

fn catalog_error(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

impl Management {
    /// Promote a local `trove:artifact` into a canonical provider entity:
    ///
    /// - Branch 1: consults `trove_management_recently_deleted` for
    ///   `hash(provider, work_external_id, media_external_id)` (and variant-scoped
    ///   deletions) and aborts without resurrecting deleted canonical members.
    /// - Branch 2: atomically creates canonical Work/Artifact (reusing any retained
    ///   Work UUID from `recently_deleted`), relinks representations, `trove:located_at`,
    ///   and user curation, and retires the old local shell.
    /// - Branch 3: atomically merges into an existing canonical entity by
    ///   `variant_key` deduplication (aborting with `Conflict` on byte clash)
    ///   and retires the old local shell.
    ///
    /// Completion is tracked by a durable `trove_management_promotion_receipt` record.
    /// Retrying after a completed (or `graph_committed`) promotion is idempotent and
    /// finishes any pending post-commit finalization without mutating the graph twice.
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
    /// Store-level entry point for the 3-branch atomic `local -> provider`
    /// promotion transaction.
    pub async fn promote_local_member(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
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

            // Durable receipt check: ONLY an already-recorded promotion receipt counts as
            // idempotent completion. Never guess completion from byte signatures alone.
            if let Some(receipt) = promotion_receipt::Entity::find_by_id((
                request.workspace_id.to_owned(),
                request.source_artifact_id.to_owned(),
            ))
            .one(&self.connection)
            .await?
            {
                if receipt.provider != request.provider
                    || receipt.target_work_key != work_key
                    || receipt.target_member_key != member_key
                {
                    return Ok(PromotionOutcome::Conflict {
                        reason:
                            "source artifact was already promoted to a different canonical identity"
                                .into(),
                    });
                }
                if receipt.status == STATUS_GRAPH_COMMITTED {
                    self.finalize_promotion_receipt(&receipt).await?;
                } else if receipt.status != STATUS_COMPLETED {
                    return Err(Error::Schema);
                }
                let bindings: Vec<TransferredBinding> =
                    serde_json::from_str(&receipt.transferred_bindings_json)
                        .map_err(|_| Error::Schema)?;
                let mut retired_binding_edge_ids: Vec<String> = bindings
                    .into_iter()
                    .map(|binding| binding.old_binding_id)
                    .collect();
                retired_binding_edge_ids.sort();
                retired_binding_edge_ids.dedup();
                return Ok(PromotionOutcome::MergedIntoExisting {
                    work_id: receipt.target_work_id,
                    artifact_id: receipt.target_artifact_id,
                    retired_artifact_id: receipt.source_artifact_id,
                    retired_work_id: receipt.retired_work_id,
                    retired_binding_edge_ids,
                    created_binding_edge_ids: Vec::new(),
                    added_variants: Vec::new(),
                    added_locations: 0,
                });
            }

            let source = library
                .get(request.source_artifact_id.to_owned())
                .await
                .map_err(catalog_error)?;
            if !source.summary.alive {
                // Unrecorded non-live source (e.g. independently trashed): reject cleanly.
                return Err(Error::Conflict);
            }
            let inspected_source = catalog
                .inspect_local_promotion_source(request.source_artifact_id)
                .await
                .map_err(catalog_error)?;

            let (
                source_reps,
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
                    old_work_id,
                    old_source_member_key,
                    block_work_retirement,
                    retained_source_bindings,
                } => (
                    reps,
                    old_work_id,
                    old_source_member_key,
                    block_work_retirement,
                    retained_source_bindings,
                ),
                SourceInspection::SuppressedByDeletion => {
                    return Ok(PromotionOutcome::SuppressedByDeletion {
                        member_external_id: member_ext,
                    });
                }
                SourceInspection::Conflict(reason) => {
                    return Ok(PromotionOutcome::Conflict { reason });
                }
            };

            // Reuse any retained canonical Work UUID from `recently_deleted` so a
            // Work whose previous sibling artifacts were deleted never splits into
            // a duplicate Work UUID.
            let retained_work = self
                .find_retained_canonical_work(&library, request.workspace_id, &work_key)
                .await?;
            let retained_work_id = retained_work.as_ref().map(|work| work.summary.id.clone());
            let mut unhid_retained_work_id: Option<String> = None;
            if let Some(retained_work) = &retained_work
                && !retained_work.summary.alive
                && retained_source_bindings.is_empty()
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
                    return Ok(PromotionOutcome::Conflict {
                        reason: "ambiguous canonical target work identity".into(),
                    });
                }
                let unhide_cmd = format!(
                    "trove:catalog:promote-unhide-work:{}:{}",
                    retained_work.summary.id, request.source_artifact_id
                );
                let space = library.space();
                let changes = vec![ItemMutation::SetManagedItemHidden {
                    item: ItemRef::Id(retained_work.summary.id.clone()),
                    tag: retained_work.summary.id.clone(),
                    hidden: false,
                }];
                let tx = self.begin().await?;
                let unhide_result = platform
                    .item_mutate_for_publish(&tx, &space, &unhide_cmd, &expected_version, &changes)
                    .await;
                match unhide_result {
                    Ok((applied, committed)) => {
                        let applied = store::finish(tx, Ok(applied)).await?;
                        if !applied.receipt.applied || !applied.receipt.durable {
                            return Err(Error::Schema);
                        }
                        platform.publish_committed_items(&space, committed);
                        expected_version = applied.state.applied_version;
                        unhid_retained_work_id = Some(retained_work.summary.id.clone());
                    }
                    Err(ItemError::StaleVersion) if attempt == 0 => {
                        let _ = store::finish::<()>(tx, Err(Error::Conflict)).await;
                        continue;
                    }
                    Err(error) => {
                        return store::finish(tx, Err(item_error(error))).await;
                    }
                }
            }

            let outcome = match catalog
                .promote_local_member(PromotionRequest {
                    source_artifact_id: request.source_artifact_id,
                    provider: request.provider,
                    metadata: request.metadata,
                    view: request.view,
                    account_scope: None,
                    target_deleted: false,
                    expected_version: expected_version.clone(),
                    retained_work_id: retained_work_id.as_deref(),
                    block_work_retirement,
                    retained_source_bindings,
                })
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    if let Some(work_id) = unhid_retained_work_id.as_deref() {
                        self.rehide_retained_work_best_effort(
                            platform,
                            &library.space(),
                            work_id,
                            request.source_artifact_id,
                            &expected_version,
                        )
                        .await;
                    }
                    if error.code == weft_core::ErrorCode::Aborted && attempt == 0 {
                        continue;
                    }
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
                    if let Some(work_id) = unhid_retained_work_id.as_deref() {
                        self.rehide_retained_work_best_effort(
                            platform,
                            &library.space(),
                            work_id,
                            request.source_artifact_id,
                            &expected_version,
                        )
                        .await;
                    }
                    return Ok(outcome);
                }
            };

            let transferred_bindings = self
                .collect_transferred_bindings(
                    &library,
                    request.source_artifact_id,
                    old_work_id.as_deref(),
                    old_source_member_key.as_deref(),
                    &source_reps,
                    &target_artifact_id,
                    &retired_binding_edge_ids,
                    &created_binding_edge_ids,
                )
                .await?;
            let receipt = self
                .record_promotion_graph_committed(
                    &request,
                    &work_key,
                    &member_key,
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
                reps.push(SourceRepSnapshot {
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
        source_reps: &[SourceRepSnapshot],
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

    #[allow(clippy::too_many_arguments)]
    async fn record_promotion_graph_committed(
        &self,
        request: &LocalPromotion<'_>,
        work_key: &str,
        member_key: &str,
        target_work_id: &str,
        target_artifact_id: &str,
        retired_work_id: Option<&str>,
        transferred_bindings: &[TransferredBinding],
    ) -> Result<promotion_receipt::Model> {
        let created_at_ms = now_ms()?;
        let transferred_bindings_json =
            serde_json::to_string(transferred_bindings).map_err(|_| Error::Schema)?;
        let tx = self.begin().await?;
        let result = async {
            let model = promotion_receipt::ActiveModel {
                workspace: Set(request.workspace_id.to_owned()),
                source_artifact_id: Set(request.source_artifact_id.to_owned()),
                provider: Set(request.provider.to_owned()),
                target_work_key: Set(work_key.to_owned()),
                target_member_key: Set(member_key.to_owned()),
                target_work_id: Set(target_work_id.to_owned()),
                target_artifact_id: Set(target_artifact_id.to_owned()),
                retired_work_id: Set(retired_work_id.map(str::to_owned)),
                transferred_bindings_json: Set(transferred_bindings_json),
                status: Set(STATUS_GRAPH_COMMITTED.to_owned()),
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
            promotion_receipt::Entity::find_by_id((
                request.workspace_id.to_owned(),
                request.source_artifact_id.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Schema)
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
    use std::sync::Arc;
    use trove_core::library::{
        ItemOrderTarget,
        catalog::{
            ExternalId, Record,
            facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, SOURCE_PROVIDER, VARIANT_KEY},
            record_mutation,
        },
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};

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

        let path = dir.path().join("clip.mp4");
        std::fs::write(&path, b"crash-recovery-bytes").unwrap();
        let manifest = files.import_file(&path).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        };
        let created = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![
                    record_mutation(
                        "work".into(),
                        Record {
                            type_id: WORK_TYPE.into(),
                            title: "Local Clip".into(),
                            external_id: Some(ExternalId {
                                namespace: "local".into(),
                                value: "work:crash".into(),
                            }),
                            properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                        },
                    )
                    .unwrap(),
                    record_mutation(
                        "artifact".into(),
                        Record {
                            type_id: ARTIFACT_TYPE.into(),
                            title: "clip.mp4".into(),
                            external_id: Some(ExternalId {
                                namespace: "local".into(),
                                value: "art:crash".into(),
                            }),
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
                        types: Vec::new(),
                        title: "clip.mp4".into(),
                        properties: Default::default(),
                        file: Some(file),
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
                        name: "clip.mp4".into(),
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
        let source_art = created.created_items["artifact"].clone();
        let source_work = created.created_items["work"].clone();

        let meta_bytes = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:crash" }, "title": "Canonical Clip" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "media:crash" }, "name": "clip.mp4", "kind": "video" }
        }))
        .unwrap();
        let meta = PublicationMetadata::parse(&meta_bytes).unwrap();

        let outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &source_art,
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
                .promotion_receipt_status(workspace, &source_art)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );

        // Simulate crash between graph commit and finalization by rolling receipt back to `graph_committed`.
        store
            .set_promotion_receipt_status_for_test(workspace, &source_art, STATUS_GRAPH_COMMITTED)
            .await
            .unwrap();
        let version_before = library.state().await.unwrap().applied_version;
        let recovered = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &source_art,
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
                retired_artifact_id: source_art.clone(),
                retired_work_id: Some(source_work),
                retired_binding_edge_ids,
                created_binding_edge_ids: Vec::new(),
                added_variants: Vec::new(),
                added_locations: 0,
            }
        );
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &source_art)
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
        let other_bytes = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:other" }, "title": "Other" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "media:other" }, "name": "other.mp4", "kind": "video" }
        }))
        .unwrap();
        let other_meta = PublicationMetadata::parse(&other_bytes).unwrap();
        let conflict = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &source_art,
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
}
