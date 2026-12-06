//! Atomic 3-branch `local -> provider` promotion guarded by the deletion-suppression fence.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemQuery, ItemQueryScope, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, ExternalId, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{DEFAULT_VARIANT_KEY, VARIANT_KEY},
        projection::{PromotionOutcome, PromotionRequest, PublicationMetadata},
    },
    views::ProviderViewSpec,
};
use weft_storage::items::publication::{
    publication_edges_from, publication_edges_to, publication_item,
};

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

fn catalog_error(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

fn edge_variant_key(edge: &ItemEdge) -> &str {
    edge.properties
        .get(VARIANT_KEY)
        .and_then(serde_json::Value::as_str)
        .unwrap_or(DEFAULT_VARIANT_KEY)
}

impl Management {
    /// Promote a local `trove:artifact` into a canonical provider entity:
    ///
    /// - Branch 1: consults `trove_management_recently_deleted` for
    ///   `hash(provider, work_external_id, media_external_id)` and aborts without
    ///   resurrecting deleted canonical members.
    /// - Branch 2: atomically creates canonical Work/Artifact, relinks
    ///   representations, `trove:located_at`, and user curation, and retires the
    ///   old local shell.
    /// - Branch 3: atomically merges into an existing canonical entity by
    ///   `variant_key` deduplication (aborting with `Conflict` on byte clash)
    ///   and retires the old local shell.
    ///
    /// Retrying after a completed promotion is idempotent and applies zero
    /// additional mutations.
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
        self.store.promote_local_member(effective).await
    }
}

impl ManagementStore {
    /// Store-level entry point for the 3-branch atomic `local -> provider`
    /// promotion transaction.
    pub async fn promote_local_member(
        &self,
        request: LocalPromotion<'_>,
    ) -> Result<PromotionOutcome> {
        store::text(request.workspace_id, 256)?;
        store::uuid(request.source_artifact_id)?;
        store::text(request.provider, 128)?;
        if let Some(view) = request.view {
            view.validate().map_err(catalog_error)?;
        }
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
            let expected_version = library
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
                        target_deleted: true,
                        expected_version,
                    })
                    .await
                    .map_err(catalog_error);
            }

            let source = library
                .get(request.source_artifact_id.to_owned())
                .await
                .map_err(catalog_error)?;
            if !source.summary.alive
                && let Some(outcome) = self
                    .check_idempotent_promotion(&library, &source, &request, &member_ext)
                    .await?
            {
                let current_version = library
                    .state()
                    .await
                    .map_err(catalog_error)?
                    .applied_version;
                if current_version != expected_version && attempt == 0 {
                    continue;
                }
                return Ok(outcome);
            }

            match catalog
                .promote_local_member(PromotionRequest {
                    source_artifact_id: request.source_artifact_id,
                    provider: request.provider,
                    metadata: request.metadata,
                    view: request.view,
                    target_deleted: false,
                    expected_version,
                })
                .await
            {
                Ok(outcome) => return Ok(outcome),
                Err(error) if error.code == weft_core::ErrorCode::Aborted && attempt == 0 => {
                    continue;
                }
                Err(error) => return Err(catalog_error(error)),
            }
        }
        Err(Error::Conflict)
    }

    async fn check_idempotent_promotion(
        &self,
        library: &Library,
        source: &Item,
        request: &LocalPromotion<'_>,
        member_ext: &ExternalId,
    ) -> Result<Option<PromotionOutcome>> {
        if source.summary.kind != ItemContentKind::Metadata
            || !source.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
        {
            return Ok(None);
        }
        let catalog = library.catalog();
        let target_artifacts = catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                member_ext.clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        let target_artifact_id = match target_artifacts.entries.as_slice() {
            [] => return Ok(None),
            [entry] if entry.item.id != request.source_artifact_id => entry.item.id.clone(),
            [_] => {
                return Ok(Some(PromotionOutcome::Conflict {
                    reason: "source artifact already holds the target canonical identity".into(),
                }));
            }
            _ => {
                return Ok(Some(PromotionOutcome::Conflict {
                    reason: "ambiguous canonical target artifact identity".into(),
                }));
            }
        };

        let target_works = catalog
            .lookup(
                Some(WORK_TYPE.into()),
                request.metadata.work_external_id().clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        let target_work_id = match target_works.entries.as_slice() {
            [] => return Ok(None),
            [entry] => entry.item.id.clone(),
            _ => {
                return Ok(Some(PromotionOutcome::Conflict {
                    reason: "ambiguous canonical target work identity".into(),
                }));
            }
        };

        // Confirm `target_work_id` currently owns `target_artifact_id`.
        let parents = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: target_artifact_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .map_err(catalog_error)?;
        if !parents.entries.iter().any(|p| p.item.id == target_work_id) {
            return Ok(None);
        }

        let space = library.space();
        let tx = self.begin().await?;
        let outcome = async {
            let source_reps = all_edges_from(
                &tx,
                &space,
                request.source_artifact_id,
                ARTIFACT_FILE_RELATION,
            )
            .await?;
            if source_reps.is_empty() {
                return Ok(None);
            }
            let target_reps =
                all_edges_from(&tx, &space, &target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut target_file_ids = BTreeSet::new();
            let mut target_by_variant: BTreeMap<String, Option<(String, u64)>> = BTreeMap::new();
            for edge in &target_reps {
                if !edge.visible {
                    continue;
                }
                target_file_ids.insert(edge.child.clone());
                let file_sig = publication_item(&tx, &space, &edge.child)
                    .await
                    .map_err(item_error)?
                    .and_then(|item| item.summary.file)
                    .map(|f| (f.hash, f.size));
                target_by_variant.insert(edge_variant_key(edge).to_owned(), file_sig);
            }

            for edge in &source_reps {
                if target_file_ids.contains(&edge.child) {
                    continue;
                }
                let variant = edge_variant_key(edge);
                let src_sig = publication_item(&tx, &space, &edge.child)
                    .await
                    .map_err(item_error)?
                    .and_then(|item| item.summary.file)
                    .map(|f| (f.hash, f.size));
                match target_by_variant.get(variant) {
                    Some(existing_sig) if *existing_sig == src_sig => {}
                    Some(_) => {
                        return Ok(Some(PromotionOutcome::Conflict {
                            reason: format!(
                                "conflicting file bytes for variant '{variant}' during promotion"
                            ),
                        }));
                    }
                    None => return Ok(None),
                }
            }

            let source_parents = all_edges_to(
                &tx,
                &space,
                request.source_artifact_id,
                WORK_ARTIFACT_RELATION,
            )
            .await?;
            let mut retired_work_id = None;
            if let [parent_edge] = source_parents.as_slice()
                && parent_edge.parent != target_work_id
                && let Some(work) = publication_item(&tx, &space, &parent_edge.parent)
                    .await
                    .map_err(item_error)?
                && !work.summary.alive
            {
                retired_work_id = Some(work.summary.id);
            }

            Ok(Some(PromotionOutcome::MergedIntoExisting {
                work_id: target_work_id,
                artifact_id: target_artifact_id,
                retired_artifact_id: request.source_artifact_id.to_owned(),
                retired_work_id,
                added_variants: Vec::new(),
                added_locations: 0,
            }))
        }
        .await;
        store::finish(tx, outcome).await
    }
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
