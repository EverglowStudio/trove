//! Atomic 3-branch `local -> provider` promotion and canonical identity merge.
//!
//! Never mutates `trove:external_id` in place: Weft identifies graph nodes by
//! Item UUID, so in-place external-ID rewrites risk duplicate-UUID identity
//! conflicts or bypassing deletion suppression.
use super::{
    members::{edge_is_preferred, edge_variant_key},
    *,
};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

/// Single representation binding inspected on a local source artifact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPromotionRepresentation {
    pub binding_edge_id: String,
    pub file_id: String,
    pub variant_key: String,
    pub is_preferred: bool,
}

/// Deterministic mapping from a source representation on a local artifact to its
/// resulting target variant on the promoted canonical artifact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromotedVariantBinding {
    pub source_binding_edge_id: String,
    pub file_id: String,
    pub source_variant_key: String,
    pub target_variant_key: String,
    pub is_primary: bool,
}

/// Summary of a local source artifact's parent work and live representation
/// bindings so callers (such as deletion-fence authorities) can check retained
/// siblings, bindings, and resulting target variants before requesting retirement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPromotionSource {
    pub artifact_id: String,
    pub work_id: Option<String>,
    pub binding_edge_ids: Vec<String>,
    pub file_ids: Vec<String>,
    pub representations: Vec<LocalPromotionRepresentation>,
}

impl LocalPromotionSource {
    /// Deterministically resolve every resulting target `(file_id, target_variant_key)`
    /// binding before admission so callers can verify deletion suppression across
    /// all target variants.
    pub fn resolve_variants(
        &self,
        metadata: &PublicationMetadata,
    ) -> Result<Vec<PromotedVariantBinding>, ConnectError> {
        resolve_promotion_variants(&self.representations, metadata)
    }
}

/// Deterministically resolve source-to-target variant mappings for local promotion.
///
/// The single primary representation (preferred if present, otherwise lowest
/// `binding_edge_id`) maps to `metadata.variant_key()`. Every remaining source
/// representation keeps its own `variant_key`. Each physical `file_id` and each
/// `target_variant_key` may appear at most once; conflicts fail closed.
pub fn resolve_promotion_variants(
    source_reps: &[LocalPromotionRepresentation],
    metadata: &PublicationMetadata,
) -> Result<Vec<PromotedVariantBinding>, ConnectError> {
    if source_reps.is_empty() {
        return Err(ConnectError::failed_precondition(
            "promotion source artifact has no file representation",
        ));
    }
    let mut sorted: Vec<&LocalPromotionRepresentation> = source_reps.iter().collect();
    sorted.sort_by(|lhs, rhs| {
        lhs.binding_edge_id
            .cmp(&rhs.binding_edge_id)
            .then_with(|| lhs.file_id.cmp(&rhs.file_id))
            .then_with(|| lhs.variant_key.cmp(&rhs.variant_key))
    });
    let primary_pos = sorted.iter().position(|rep| rep.is_preferred).unwrap_or(0);
    let primary = sorted[primary_pos];
    let primary_target_variant = metadata
        .explicit_variant_key()
        .unwrap_or(primary.variant_key.as_str())
        .to_owned();

    let mut resolved = Vec::with_capacity(sorted.len());
    let mut file_to_variant: BTreeMap<&str, String> = BTreeMap::new();
    let mut variant_to_file: BTreeMap<String, &str> = BTreeMap::new();

    file_to_variant.insert(primary.file_id.as_str(), primary_target_variant.clone());
    variant_to_file.insert(primary_target_variant.clone(), primary.file_id.as_str());
    resolved.push(PromotedVariantBinding {
        source_binding_edge_id: primary.binding_edge_id.clone(),
        file_id: primary.file_id.clone(),
        source_variant_key: primary.variant_key.clone(),
        target_variant_key: primary_target_variant,
        is_primary: true,
    });

    for (idx, rep) in sorted.into_iter().enumerate() {
        if idx == primary_pos {
            continue;
        }
        let target_variant = rep.variant_key.clone();
        if let Some(existing_variant) = file_to_variant.get(rep.file_id.as_str()) {
            if *existing_variant == target_variant {
                continue;
            }
            return Err(ConnectError::failed_precondition(format!(
                "conflicting variant bindings ('{existing_variant}' and '{target_variant}') for file '{}' during promotion",
                rep.file_id
            )));
        }
        if let Some(existing_file) = variant_to_file.get(&target_variant) {
            if *existing_file == rep.file_id.as_str() {
                continue;
            }
            return Err(ConnectError::failed_precondition(format!(
                "conflicting file binding for variant '{target_variant}' during promotion"
            )));
        }
        file_to_variant.insert(rep.file_id.as_str(), target_variant.clone());
        variant_to_file.insert(target_variant.clone(), rep.file_id.as_str());
        resolved.push(PromotedVariantBinding {
            source_binding_edge_id: rep.binding_edge_id.clone(),
            file_id: rep.file_id.clone(),
            source_variant_key: rep.variant_key.clone(),
            target_variant_key: target_variant,
            is_primary: false,
        });
    }

    Ok(resolved)
}

/// Input for promoting a `local` logical member (`trove:artifact`) into a
/// canonical provider entity inside one optimistic-concurrency transaction.
pub struct PromotionRequest<'a> {
    pub source_artifact_id: &'a str,
    pub provider: &'a str,
    pub metadata: &'a PublicationMetadata,
    pub view: Option<&'a ProviderViewSpec>,
    /// Optional explicit account scope for account-scoped providers.
    pub account_scope: Option<&'a str>,
    /// Result of checking the host's deletion-suppression fence for
    /// `metadata.member_external_id_scoped(provider, effective_scope)` and every
    /// resolved target variant. When `true`, promotion aborts cleanly without
    /// reviving the deleted canonical member or variant.
    pub target_deleted: bool,
    pub expected_version: ItemVersion,
    /// Optional Work UUID retained by a prior member deletion for the same
    /// canonical `SourceWorkKey`, reused instead of minting a duplicate Work.
    pub retained_work_id: Option<&'a str>,
    /// When `true`, caller knows a sibling Artifact of the local source Work is
    /// still retained (e.g. in Recently Deleted), so the local Work must NOT be retired.
    pub block_work_retirement: bool,
    /// Binding edge IDs on the local source Artifact that are still retained in a
    /// deletion fence; when non-empty, retirement of the source Artifact is blocked.
    pub retained_source_bindings: BTreeSet<String>,
}

/// Deterministic outcome of `Catalog::promote_local_member`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromotionOutcome {
    /// Branch 1: target canonical identity is suppressed by a prior user deletion.
    SuppressedByDeletion { member_external_id: ExternalId },
    /// Branch 2: target canonical Work/Artifact created, edges/curation moved,
    /// and old local shell retired in one transaction.
    CreatedCanonical {
        work_id: String,
        artifact_id: String,
        retired_artifact_id: String,
        retired_work_id: Option<String>,
        retired_binding_edge_ids: Vec<String>,
        created_binding_edge_ids: Vec<String>,
    },
    /// Branch 3: target canonical Artifact already existed; unique variants,
    /// source locations, and user curation merged into it, and old local shell retired.
    MergedIntoExisting {
        work_id: String,
        artifact_id: String,
        retired_artifact_id: String,
        retired_work_id: Option<String>,
        retired_binding_edge_ids: Vec<String>,
        created_binding_edge_ids: Vec<String>,
        added_variants: Vec<String>,
        added_locations: usize,
    },
    /// Evidence conflict (e.g. ambiguous canonical target, mismatched bytes/files
    /// on the same `variant_key`, conflicting curation, or retained bindings);
    /// zero mutations applied.
    Conflict { reason: String },
}

impl Catalog<'_> {
    /// Inspect a live local `trove:artifact` prior to promotion so callers can
    /// verify deletion-fence preconditions for its parent Work and bindings.
    pub async fn inspect_local_promotion_source(
        &self,
        source_artifact_id: &str,
    ) -> Result<LocalPromotionSource, ConnectError> {
        let source_artifact = self.library.get(source_artifact_id.to_owned()).await?;
        validate_local_source_artifact(&source_artifact)?;
        let source_reps = self
            .children_all(source_artifact_id, ARTIFACT_FILE_RELATION)
            .await?;
        let source_parents = self
            .parents_all(source_artifact_id, WORK_ARTIFACT_RELATION)
            .await?;
        let work_id = match source_parents.as_slice() {
            [entry] => Some(entry.item.id.clone()),
            _ => None,
        };
        let mut binding_edge_ids: Vec<String> = source_reps
            .iter()
            .filter_map(|entry| entry.edge.as_ref().map(|edge| edge.id.clone()))
            .collect();
        binding_edge_ids.sort();
        let mut file_ids: Vec<String> = source_reps
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect();
        file_ids.sort();
        file_ids.dedup();
        let representations = representations_from_entries(&source_reps);
        Ok(LocalPromotionSource {
            artifact_id: source_artifact.summary.id,
            work_id,
            binding_edge_ids,
            file_ids,
            representations,
        })
    }

    /// Inspect a live local `trove:artifact` and deterministically resolve every
    /// resulting target variant binding prior to promotion admission.
    pub async fn resolve_local_promotion_variants(
        &self,
        source_artifact_id: &str,
        metadata: &PublicationMetadata,
    ) -> Result<Vec<PromotedVariantBinding>, ConnectError> {
        let source = self
            .inspect_local_promotion_source(source_artifact_id)
            .await?;
        source.resolve_variants(metadata)
    }

    /// Promote a local `trove:artifact` to a canonical provider identity using
    /// the 3-branch atomic protocol checked against `request.expected_version`.
    pub async fn promote_local_member(
        &self,
        request: PromotionRequest<'_>,
    ) -> Result<PromotionOutcome, ConnectError> {
        nonempty(request.provider, 1024, "promotion provider")?;
        let explicit_scope = AccountScope::from_optional(request.account_scope)?;
        let effective_scope = request
            .metadata
            .effective_account_scope(request.provider, &explicit_scope)?;
        request
            .metadata
            .validate_namespaces(request.provider, &effective_scope)?;
        let member_ext = request
            .metadata
            .member_external_id_scoped(request.provider, &effective_scope)?;
        let work_ext = request
            .metadata
            .work_external_id_scoped(request.provider, &effective_scope)?;

        // Branch 1: deletion suppression fence wins before any graph mutation.
        if request.target_deleted {
            return Ok(PromotionOutcome::SuppressedByDeletion {
                member_external_id: member_ext,
            });
        }

        let source_artifact = self
            .library
            .get(request.source_artifact_id.to_owned())
            .await?;
        validate_local_source_artifact(&source_artifact)?;

        if !request.retained_source_bindings.is_empty() {
            return Ok(PromotionOutcome::Conflict {
                reason: "source artifact has retained bindings blocking retirement".into(),
            });
        }

        // Load source artifact representations, source locations, tags, and parent work.
        let source_reps = self
            .children_all(request.source_artifact_id, ARTIFACT_FILE_RELATION)
            .await?;
        if source_reps.is_empty() {
            return Err(ConnectError::failed_precondition(
                "promotion source artifact has no file representation",
            ));
        }
        let source_locations = self
            .children_all(request.source_artifact_id, LOCATED_AT_RELATION)
            .await?;
        let source_artifact_tags = self
            .children_all(request.source_artifact_id, WORK_TAG_RELATION)
            .await?;
        let source_parents = self
            .parents_all(request.source_artifact_id, WORK_ARTIFACT_RELATION)
            .await?;
        let source_work = match source_parents.as_slice() {
            [entry] => Some(self.library.get(entry.item.id.clone()).await?),
            _ => None,
        };
        if let Some(work) = &source_work
            && !is_trusted_local_item(work)
        {
            return Err(ConnectError::failed_precondition(
                "promotion source work is not local",
            ));
        }
        let source_work_tags = if let Some(work) = &source_work {
            self.children_all(&work.summary.id, WORK_TAG_RELATION)
                .await?
        } else {
            Vec::new()
        };
        let retire_source_work = if request.block_work_retirement {
            false
        } else if let Some(work) = &source_work {
            let siblings = self
                .children_all(&work.summary.id, WORK_ARTIFACT_RELATION)
                .await?;
            siblings.len() == 1 && siblings[0].item.id == request.source_artifact_id
        } else {
            false
        };

        // Load optional caller-supplied retained Work for the target scoped SourceWorkKey.
        let retained_work = if let Some(retained_id) = request.retained_work_id {
            let item = self.library.get(retained_id.to_owned()).await?;
            let expected_key = work_ext.key()?;
            if !item.summary.types.iter().any(|ty| ty == WORK_TYPE)
                || item
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(Value::as_str)
                    != Some(expected_key.as_str())
            {
                return Err(ConnectError::failed_precondition(
                    "retained Work identity differs",
                ));
            }
            Some(item)
        } else {
            None
        };

        // Lookup canonical target Artifact and Work.
        let target_artifacts = self
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                member_ext.clone(),
                String::new(),
                2,
            )
            .await?;
        if target_artifacts.entries.len() > 1 {
            return Ok(PromotionOutcome::Conflict {
                reason: "ambiguous canonical target artifact identity".into(),
            });
        }
        let target_works = self
            .lookup(Some(WORK_TYPE.into()), work_ext.clone(), String::new(), 2)
            .await?;
        if target_works.entries.len() > 1 {
            return Ok(PromotionOutcome::Conflict {
                reason: "ambiguous canonical target work identity".into(),
            });
        }

        let source_rep_descriptors = representations_from_entries(&source_reps);
        let resolved_bindings =
            match resolve_promotion_variants(&source_rep_descriptors, request.metadata) {
                Ok(bindings) => bindings,
                Err(err) if err.code == ErrorCode::FailedPrecondition => {
                    return Ok(PromotionOutcome::Conflict {
                        reason: err.message.unwrap_or_else(|| {
                            "conflicting variant bindings during promotion".into()
                        }),
                    });
                }
                Err(err) => return Err(err),
            };
        let rep_by_edge_id: BTreeMap<&str, &crate::library::ItemEntry> = source_reps
            .iter()
            .filter_map(|entry| entry.edge.as_ref().map(|edge| (edge.id.as_str(), entry)))
            .collect();

        let mut retired_binding_edge_ids: Vec<String> = source_reps
            .iter()
            .filter_map(|entry| entry.edge.as_ref().map(|edge| edge.id.clone()))
            .collect();
        retired_binding_edge_ids.sort();
        let mut retired_location_edge_ids: Vec<String> = source_locations
            .iter()
            .filter_map(|entry| entry.edge.as_ref().map(|edge| edge.id.clone()))
            .collect();
        retired_location_edge_ids.sort();

        // File claim keys owned by the retiring local source artifact are eligible
        // for atomic transfer to the canonical target in this transaction.
        let mut allowed_transfer_file_keys = BTreeSet::new();
        if let Some(ext_key) = source_artifact
            .properties
            .get(EXTERNAL_ID_PROPERTY)
            .and_then(Value::as_str)
            && let Ok((namespace, value)) = serde_json::from_str::<(String, String)>(ext_key)
        {
            let source_member_ext = ExternalId { namespace, value };
            if identity::is_member_external_id(&source_member_ext) {
                for entry in &source_reps {
                    if let Some(edge) = &entry.edge
                        && let Ok(file_ext) =
                            identity::file_external_id(&source_member_ext, edge_variant_key(edge))
                        && let Ok(key) = file_ext.key()
                    {
                        allowed_transfer_file_keys.insert(key);
                    }
                }
            }
        }

        let primary_binding = &resolved_bindings[0];
        let primary_rep = rep_by_edge_id
            .get(primary_binding.source_binding_edge_id.as_str())
            .copied()
            .ok_or_else(|| ConnectError::internal("missing primary promotion representation"))?;
        let primary_file_id = primary_rep.item.id.clone();
        let primary_file = primary_rep.item.file.clone();
        let source_first_import = source_artifact
            .properties
            .get(TimeField::FirstImport.property())
            .and_then(Value::as_i64);

        if let Some(existing_target_entry) = target_artifacts.entries.first() {
            // Branch 3: canonical target Artifact already exists -> merge locations,
            // unique variants (by variant_key), and user curation, then retire old local shell.
            if existing_target_entry.item.id == request.source_artifact_id {
                return Ok(PromotionOutcome::Conflict {
                    reason: "source artifact already holds the target canonical identity".into(),
                });
            }
            let target_artifact = self
                .library
                .get(existing_target_entry.item.id.clone())
                .await?;
            let target_parents = self
                .parents_all(&target_artifact.summary.id, WORK_ARTIFACT_RELATION)
                .await?;
            let lookup_work_id = target_works
                .entries
                .first()
                .map(|entry| entry.item.id.clone());
            let parent_work_id = target_parents.first().map(|entry| entry.item.id.clone());
            if let (Some(lookup_id), Some(parent_id)) = (&lookup_work_id, &parent_work_id)
                && lookup_id != parent_id
            {
                return Ok(PromotionOutcome::Conflict {
                    reason: "existing canonical artifact parent work conflicts with target work"
                        .into(),
                });
            }
            let target_work_id = lookup_work_id
                .or(parent_work_id)
                .or_else(|| retained_work.as_ref().map(|item| item.summary.id.clone()))
                .ok_or_else(|| {
                    ConnectError::failed_precondition(
                        "existing canonical artifact has no parent work",
                    )
                })?;
            if let Some(retained) = &retained_work
                && retained.summary.id != target_work_id
            {
                return Ok(PromotionOutcome::Conflict {
                    reason: "retained work conflicts with existing canonical target work".into(),
                });
            }
            let target_work = self.library.get(target_work_id.clone()).await?;
            let target_reps = self
                .children_all(&target_artifact.summary.id, ARTIFACT_FILE_RELATION)
                .await?;
            let target_locations = self
                .children_all(&target_artifact.summary.id, LOCATED_AT_RELATION)
                .await?;
            let target_work_tags = self
                .children_all(&target_work_id, WORK_TAG_RELATION)
                .await?;
            let target_artifact_tags = self
                .children_all(&target_artifact.summary.id, WORK_TAG_RELATION)
                .await?;

            // Map existing target variants by variant_key for conflict check.
            let mut merged_variants: BTreeMap<String, (String, Option<(String, u64)>)> =
                BTreeMap::new();
            let mut target_has_preferred = false;
            for entry in &target_reps {
                let Some(edge) = &entry.edge else {
                    continue;
                };
                if edge_is_preferred(edge) {
                    target_has_preferred = true;
                }
                let file_sig = entry.item.file.as_ref().map(|f| (f.hash.clone(), f.size));
                merged_variants.insert(
                    edge_variant_key(edge).to_owned(),
                    (entry.item.id.clone(), file_sig),
                );
            }

            let mut mutations = Vec::new();
            let mut added_variants = Vec::new();
            let mut created_binding_temps = Vec::new();
            let mut transferred_file_ids = BTreeSet::new();
            for binding in &resolved_bindings {
                let entry = rep_by_edge_id
                    .get(binding.source_binding_edge_id.as_str())
                    .copied()
                    .ok_or_else(|| {
                        ConnectError::internal("missing resolved promotion representation")
                    })?;
                let Some(edge) = &entry.edge else {
                    continue;
                };
                let variant = binding.target_variant_key.as_str();
                let src_sig = entry.item.file.as_ref().map(|f| (f.hash.clone(), f.size));
                if let Some((existing_file_id, existing_sig)) = merged_variants.get(variant) {
                    if *existing_sig != src_sig {
                        return Ok(PromotionOutcome::Conflict {
                            reason: format!(
                                "conflicting file bytes for variant '{variant}' during promotion"
                            ),
                        });
                    }
                    // Duplicate variant pointing to identical bytes is deduplicated cleanly;
                    // if intra-source duplicate points to a distinct File with different bytes
                    // it was rejected above.
                    let _ = existing_file_id;
                    continue;
                }
                if !transferred_file_ids.insert(entry.item.id.clone()) {
                    return Ok(PromotionOutcome::Conflict {
                        reason: format!(
                            "file '{}' cannot be bound under multiple variants during promotion",
                            entry.item.id
                        ),
                    });
                }
                merged_variants.insert(variant.to_owned(), (entry.item.id.clone(), src_sig));
                let target_file = self.library.get(entry.item.id.clone()).await?;
                let target_file_ext = identity::file_external_id(&member_ext, variant)?;
                let target_file_key = target_file_ext.key()?;
                if let Err(err) = transfer_promoted_file_claim(
                    &target_file,
                    &target_file_key,
                    &allowed_transfer_file_keys,
                    &mut mutations,
                ) {
                    return Ok(PromotionOutcome::Conflict {
                        reason: err.to_string(),
                    });
                }
                let mut props = edge.properties.clone();
                props.insert(facts::VARIANT_KEY.into(), variant.into());
                let make_preferred = !target_has_preferred && edge_is_preferred(edge);
                if make_preferred {
                    target_has_preferred = true;
                }
                props.insert(facts::IS_PREFERRED.into(), make_preferred.into());
                let temp_id = format!("promote-rep-{}", mutations.len());
                created_binding_temps.push(temp_id.clone());
                mutations.push(ItemMutation::Link {
                    temp_id,
                    parent: ItemRef::Id(target_artifact.summary.id.clone()),
                    child: ItemRef::Id(entry.item.id.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: edge.name.clone(),
                    properties: props,
                    order: ItemOrderTarget::End,
                });
                added_variants.push(variant.to_owned());
            }

            let existing_loc_ids: BTreeSet<_> = target_locations
                .iter()
                .map(|entry| entry.item.id.as_str())
                .collect();
            let mut added_locations = 0;
            for loc in &source_locations {
                if existing_loc_ids.contains(loc.item.id.as_str()) {
                    continue;
                }
                let props = loc
                    .edge
                    .as_ref()
                    .map(|edge| edge.properties.clone())
                    .unwrap_or_default();
                mutations.push(ItemMutation::Link {
                    temp_id: format!("promote-loc-{}", mutations.len()),
                    parent: ItemRef::Id(target_artifact.summary.id.clone()),
                    child: ItemRef::Id(loc.item.id.clone()),
                    relation: LOCATED_AT_RELATION.into(),
                    types: Vec::new(),
                    name: loc
                        .edge
                        .as_ref()
                        .map(|edge| edge.name.clone())
                        .unwrap_or_default(),
                    properties: props,
                    order: ItemOrderTarget::End,
                });
                added_locations += 1;
            }

            // Merge user curation (rating100, user_note, tags), reporting non-empty conflicts.
            if let Err(reason) =
                carry_curation_properties(&source_artifact, &target_artifact, &mut mutations)
            {
                return Ok(PromotionOutcome::Conflict { reason });
            }
            if let Some(src_work) = &source_work
                && let Err(reason) =
                    carry_curation_properties(src_work, &target_work, &mut mutations)
            {
                return Ok(PromotionOutcome::Conflict { reason });
            }
            carry_tags(
                &source_artifact_tags,
                &target_artifact_tags,
                &ItemRef::Id(target_artifact.summary.id.clone()),
                &mut mutations,
            );
            carry_tags(
                &source_work_tags,
                &target_work_tags,
                &ItemRef::Id(target_work_id.clone()),
                &mut mutations,
            );

            // Unlink retired local binding and location edges explicitly before deleting
            // the local shell so retired bindings never pin File bytes or locations.
            for edge_id in &retired_binding_edge_ids {
                mutations.push(ItemMutation::Unlink {
                    edge_id: edge_id.clone(),
                });
            }
            for edge_id in &retired_location_edge_ids {
                mutations.push(ItemMutation::Unlink {
                    edge_id: edge_id.clone(),
                });
            }
            mutations.push(ItemMutation::Delete {
                item: ItemRef::Id(request.source_artifact_id.to_owned()),
            });
            let retired_work_id = if retire_source_work
                && source_work
                    .as_ref()
                    .is_some_and(|w| w.summary.id != target_work_id)
            {
                let id = source_work.as_ref().unwrap().summary.id.clone();
                mutations.push(ItemMutation::Delete {
                    item: ItemRef::Id(id.clone()),
                });
                Some(id)
            } else {
                None
            };

            let payload = serde_json::to_vec(&(&request.expected_version, &mutations))
                .map_err(|_| ConnectError::internal("invalid promotion merge command"))?;
            let command = format!("trove:catalog:promote:{}", blake3::hash(&payload));
            let result = self
                .library
                .apply(command, Some(request.expected_version), mutations)
                .await?;
            if !result.receipt.applied || !result.receipt.durable {
                return Err(ConnectError::failed_precondition(
                    "promotion merge was not applied",
                ));
            }
            let mut created_binding_edge_ids: Vec<String> = created_binding_temps
                .iter()
                .filter_map(|temp| result.created_edges.get(temp).cloned())
                .collect();
            created_binding_edge_ids.sort();
            return Ok(PromotionOutcome::MergedIntoExisting {
                work_id: target_work_id,
                artifact_id: target_artifact.summary.id,
                retired_artifact_id: request.source_artifact_id.to_owned(),
                retired_work_id,
                retired_binding_edge_ids,
                created_binding_edge_ids,
                added_variants,
                added_locations,
            });
        }

        // Branch 2: canonical target Artifact does not exist yet -> each resolved
        // binding maps a distinct physical File to a distinct target variant ONCE
        // (primary via `publication_mutations_with_file_transfers`, remaining
        // non-primary bindings transferred directly onto the new canonical Artifact).
        let existing_target_work = if let Some(retained) = &retained_work {
            if let Some(found) = target_works.entries.first()
                && found.item.id != retained.summary.id
            {
                return Ok(PromotionOutcome::Conflict {
                    reason: "retained work conflicts with live canonical work".into(),
                });
            }
            Some(retained.clone())
        } else if let Some(entry) = target_works.entries.first() {
            Some(self.library.get(entry.item.id.clone()).await?)
        } else {
            None
        };

        let mut mutations = self
            .publication_mutations_with_file_transfers(
                request.provider,
                PublishedFile {
                    item_id: &primary_file_id,
                    file: primary_file.as_ref(),
                    first_published_at_ms: source_first_import,
                    reimported_at_ms: None,
                    view: request.view,
                    account_scope: effective_scope.as_str(),
                },
                request.metadata,
                retained_work.as_ref(),
                &allowed_transfer_file_keys,
                Some(primary_binding.target_variant_key.as_str()),
            )
            .await?;

        let mut created_binding_temps: Vec<String> = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                ItemMutation::Link {
                    temp_id, relation, ..
                } if relation == ARTIFACT_FILE_RELATION => Some(temp_id.clone()),
                _ => None,
            })
            .collect();

        let canonical_work_ref = match &existing_target_work {
            Some(work) => ItemRef::Id(work.summary.id.clone()),
            None => ItemRef::Temp("work".into()),
        };
        let canonical_artifact_ref = ItemRef::Temp("artifact".into());

        // Carry validated non-primary representations onto the new canonical Artifact,
        // transferring each File claim ONCE under its resolved target variant.
        for binding in &resolved_bindings[1..] {
            let entry = rep_by_edge_id
                .get(binding.source_binding_edge_id.as_str())
                .copied()
                .ok_or_else(|| {
                    ConnectError::internal("missing secondary promotion representation")
                })?;
            let Some(edge) = &entry.edge else {
                continue;
            };
            let variant = binding.target_variant_key.as_str();
            let target_file = self.library.get(entry.item.id.clone()).await?;
            let target_file_ext = identity::file_external_id(&member_ext, variant)?;
            let target_file_key = target_file_ext.key()?;
            if let Err(err) = transfer_promoted_file_claim(
                &target_file,
                &target_file_key,
                &allowed_transfer_file_keys,
                &mut mutations,
            ) {
                return Ok(PromotionOutcome::Conflict {
                    reason: err.to_string(),
                });
            }
            let mut props = edge.properties.clone();
            props.insert(facts::VARIANT_KEY.into(), variant.into());
            props.insert(facts::IS_PREFERRED.into(), false.into());
            let temp_id = format!("promote-rep-{}", mutations.len());
            created_binding_temps.push(temp_id.clone());
            mutations.push(ItemMutation::Link {
                temp_id,
                parent: canonical_artifact_ref.clone(),
                child: ItemRef::Id(entry.item.id.clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: edge.name.clone(),
                properties: props,
                order: ItemOrderTarget::End,
            });
        }

        // Carry all source locations onto the new canonical Artifact.
        for loc in &source_locations {
            let props = loc
                .edge
                .as_ref()
                .map(|edge| edge.properties.clone())
                .unwrap_or_default();
            mutations.push(ItemMutation::Link {
                temp_id: format!("promote-loc-{}", mutations.len()),
                parent: canonical_artifact_ref.clone(),
                child: ItemRef::Id(loc.item.id.clone()),
                relation: LOCATED_AT_RELATION.into(),
                types: Vec::new(),
                name: loc
                    .edge
                    .as_ref()
                    .map(|edge| edge.name.clone())
                    .unwrap_or_default(),
                properties: props,
                order: ItemOrderTarget::End,
            });
        }

        // Carry user curation properties & tags from local artifact/work.
        carry_curation_to_ref(&source_artifact, &canonical_artifact_ref, &mut mutations);
        if let Some(src_work) = &source_work {
            if let Some(target_work) = &existing_target_work {
                if let Err(reason) =
                    carry_curation_properties(src_work, target_work, &mut mutations)
                {
                    return Ok(PromotionOutcome::Conflict { reason });
                }
                let target_tags = self
                    .children_all(&target_work.summary.id, WORK_TAG_RELATION)
                    .await?;
                carry_tags(
                    &source_work_tags,
                    &target_tags,
                    &canonical_work_ref,
                    &mut mutations,
                );
            } else {
                carry_curation_to_ref(src_work, &canonical_work_ref, &mut mutations);
                carry_tags(&source_work_tags, &[], &canonical_work_ref, &mut mutations);
            }
        }
        carry_tags(
            &source_artifact_tags,
            &[],
            &canonical_artifact_ref,
            &mut mutations,
        );

        // Explicitly unlink retired local bindings and locations before retiring the old local shell.
        for edge_id in &retired_binding_edge_ids {
            mutations.push(ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            });
        }
        for edge_id in &retired_location_edge_ids {
            mutations.push(ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            });
        }
        mutations.push(ItemMutation::Delete {
            item: ItemRef::Id(request.source_artifact_id.to_owned()),
        });
        let retired_work_id = if retire_source_work
            && source_work.as_ref().is_some_and(|w| {
                existing_target_work
                    .as_ref()
                    .is_none_or(|tw| tw.summary.id != w.summary.id)
            }) {
            let id = source_work.as_ref().unwrap().summary.id.clone();
            mutations.push(ItemMutation::Delete {
                item: ItemRef::Id(id.clone()),
            });
            Some(id)
        } else {
            None
        };

        let payload = serde_json::to_vec(&(&request.expected_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid promotion create command"))?;
        let command = format!("trove:catalog:promote:{}", blake3::hash(&payload));
        let result = self
            .library
            .apply(command, Some(request.expected_version), mutations)
            .await?;
        if !result.receipt.applied || !result.receipt.durable {
            return Err(ConnectError::failed_precondition(
                "promotion was not applied",
            ));
        }

        let work_id = match &existing_target_work {
            Some(work) => work.summary.id.clone(),
            None => result
                .created_items
                .get("work")
                .cloned()
                .ok_or_else(|| ConnectError::internal("missing promoted work id"))?,
        };
        let artifact_id = result
            .created_items
            .get("artifact")
            .cloned()
            .ok_or_else(|| ConnectError::internal("missing promoted artifact id"))?;

        let mut created_binding_edge_ids: Vec<String> = created_binding_temps
            .iter()
            .filter_map(|temp| result.created_edges.get(temp).cloned())
            .collect();
        created_binding_edge_ids.sort();

        self.finalize_publication_body(
            request.metadata,
            Some(&work_id),
            result
                .created_items
                .get(WORK_BODY_TEMP_ID)
                .map(String::as_str),
            &result.state.applied_version,
        )
        .await?;

        Ok(PromotionOutcome::CreatedCanonical {
            work_id,
            artifact_id,
            retired_artifact_id: request.source_artifact_id.to_owned(),
            retired_work_id,
            retired_binding_edge_ids,
            created_binding_edge_ids,
        })
    }

    pub(super) async fn children_all(
        &self,
        parent: &str,
        relation: &str,
    ) -> Result<Vec<crate::library::ItemEntry>, ConnectError> {
        let mut entries = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Children {
                            parent: parent.to_owned(),
                            relation: relation.to_owned(),
                        },
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await?;
            entries.extend(page.entries);
            if !page.has_more {
                return Ok(entries);
            }
            after = page.through;
        }
    }

    pub(super) async fn parents_all(
        &self,
        child: &str,
        relation: &str,
    ) -> Result<Vec<crate::library::ItemEntry>, ConnectError> {
        let mut entries = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Parents {
                            child: child.to_owned(),
                            relation: relation.to_owned(),
                        },
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await?;
            entries.extend(page.entries);
            if !page.has_more {
                return Ok(entries);
            }
            after = page.through;
        }
    }
}

fn representations_from_entries(
    entries: &[crate::library::ItemEntry],
) -> Vec<LocalPromotionRepresentation> {
    let mut reps: Vec<LocalPromotionRepresentation> = entries
        .iter()
        .filter_map(|entry| {
            let edge = entry.edge.as_ref()?;
            Some(LocalPromotionRepresentation {
                binding_edge_id: edge.id.clone(),
                file_id: entry.item.id.clone(),
                variant_key: edge_variant_key(edge).to_owned(),
                is_preferred: edge_is_preferred(edge),
            })
        })
        .collect();
    reps.sort_by(|lhs, rhs| {
        lhs.binding_edge_id
            .cmp(&rhs.binding_edge_id)
            .then_with(|| lhs.file_id.cmp(&rhs.file_id))
            .then_with(|| lhs.variant_key.cmp(&rhs.variant_key))
    });
    reps
}

fn transfer_promoted_file_claim(
    file: &Item,
    target_file_key: &str,
    allowed_transfer_file_keys: &BTreeSet<String>,
    mutations: &mut Vec<ItemMutation>,
) -> Result<(), ConnectError> {
    if let Some(stored) = file
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
        && stored != target_file_key
        && !allowed_transfer_file_keys.contains(stored)
    {
        return Err(ConnectError::failed_precondition(
            "promoted file item is already claimed by a different member or variant",
        ));
    }
    if !file.summary.types.iter().any(|ty| ty == CATALOG_TYPE) {
        mutations.push(ItemMutation::AddType {
            item: ItemRef::Id(file.summary.id.clone()),
            type_id: CATALOG_TYPE.into(),
        });
    }
    if !file.summary.types.iter().any(|ty| ty == FILE_TYPE) {
        mutations.push(ItemMutation::AddType {
            item: ItemRef::Id(file.summary.id.clone()),
            type_id: FILE_TYPE.into(),
        });
    }
    if file
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
        != Some(target_file_key)
    {
        mutations.push(ItemMutation::SetProperty {
            item: ItemRef::Id(file.summary.id.clone()),
            key: EXTERNAL_ID_PROPERTY.into(),
            value: Some(target_file_key.into()),
        });
    }
    Ok(())
}

fn is_trusted_local_provider(value: &str) -> bool {
    identity::is_local_provider(value)
}

fn is_trusted_local_item(item: &Item) -> bool {
    if let Some(provider) = item
        .properties
        .get(facts::SOURCE_PROVIDER)
        .and_then(Value::as_str)
        && !is_trusted_local_provider(provider)
    {
        return false;
    }
    if let Some(provider) = item
        .properties
        .get(PUBLICATION_PROVIDER)
        .and_then(Value::as_str)
        && !is_trusted_local_provider(provider)
    {
        return false;
    }
    if let Some(ext_key) = item
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
    {
        if let Some(class) = identity::parse_member_key_class(ext_key) {
            return matches!(
                class,
                identity::MemberIdentityClass::Local { .. }
                    | identity::MemberIdentityClass::SingleFileTarget
            );
        }
        if let Ok((namespace, _)) = serde_json::from_str::<(String, String)>(ext_key)
            && !is_trusted_local_provider(&namespace)
        {
            return false;
        }
    }
    true
}

fn validate_local_source_artifact(source_artifact: &Item) -> Result<(), ConnectError> {
    if !source_artifact.summary.alive
        || source_artifact.summary.kind != ItemContentKind::Metadata
        || !source_artifact
            .summary
            .types
            .iter()
            .any(|ty| ty == ARTIFACT_TYPE)
    {
        return Err(ConnectError::invalid_argument(
            "promotion source must be a live trove:artifact",
        ));
    }
    if !is_trusted_local_item(source_artifact) {
        return Err(ConnectError::failed_precondition(
            "promotion source artifact is not local",
        ));
    }
    Ok(())
}

fn non_empty_curation_value<'a>(item: &'a Item, key: &str) -> Option<&'a Value> {
    let value = item.properties.get(key)?;
    match value {
        Value::Null => None,
        Value::String(text) if text.trim().is_empty() => None,
        other => Some(other),
    }
}

fn carry_curation_properties(
    source: &Item,
    target: &Item,
    mutations: &mut Vec<ItemMutation>,
) -> Result<(), String> {
    let mut changes = Vec::new();
    for key in [facts::RATING100, facts::USER_NOTE_PROPERTY] {
        let Some(src_value) = non_empty_curation_value(source, key) else {
            continue;
        };
        if let Some(dst_value) = non_empty_curation_value(target, key) {
            if src_value != dst_value {
                return Err(format!(
                    "conflicting curation property '{key}' during promotion"
                ));
            }
            continue;
        }
        changes.push(ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: key.into(),
            value: ItemPropertyValue::Atomic(src_value.clone()),
        });
    }
    if !changes.is_empty() {
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Id(target.summary.id.clone()),
            mutations: changes,
        });
    }
    Ok(())
}

fn carry_curation_to_ref(source: &Item, target: &ItemRef, mutations: &mut Vec<ItemMutation>) {
    let mut changes = Vec::new();
    for key in [facts::RATING100, facts::USER_NOTE_PROPERTY] {
        if let Some(value) = non_empty_curation_value(source, key) {
            changes.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: key.into(),
                value: ItemPropertyValue::Atomic(value.clone()),
            });
        }
    }
    if !changes.is_empty() {
        mutations.push(ItemMutation::EditProperties {
            item: target.clone(),
            mutations: changes,
        });
    }
}

fn carry_tags(
    source_tags: &[crate::library::ItemEntry],
    existing_target_tags: &[crate::library::ItemEntry],
    target: &ItemRef,
    mutations: &mut Vec<ItemMutation>,
) {
    let existing: BTreeSet<_> = existing_target_tags
        .iter()
        .map(|entry| entry.item.id.as_str())
        .collect();
    for tag in source_tags {
        if existing.contains(tag.item.id.as_str()) {
            continue;
        }
        let props = tag
            .edge
            .as_ref()
            .map(|edge| edge.properties.clone())
            .unwrap_or_default();
        mutations.push(ItemMutation::Link {
            temp_id: format!("promote-tag-{}", mutations.len()),
            parent: target.clone(),
            child: ItemRef::Id(tag.item.id.clone()),
            relation: WORK_TAG_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: props,
            order: ItemOrderTarget::End,
        });
    }
}
