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

/// Input for promoting a `local` logical member (`trove:artifact`) into a
/// canonical provider entity inside one optimistic-concurrency transaction.
pub struct PromotionRequest<'a> {
    pub source_artifact_id: &'a str,
    pub provider: &'a str,
    pub metadata: &'a PublicationMetadata,
    pub view: Option<&'a ProviderViewSpec>,
    /// Result of checking the host's deletion-suppression fence for
    /// `metadata.member_external_id(provider)`. When `true`, promotion aborts
    /// cleanly without reviving the deleted canonical member.
    pub target_deleted: bool,
    pub expected_version: ItemVersion,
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
    },
    /// Branch 3: target canonical Artifact already existed; unique variants,
    /// source locations, and user curation merged into it, and old local shell retired.
    MergedIntoExisting {
        work_id: String,
        artifact_id: String,
        retired_artifact_id: String,
        retired_work_id: Option<String>,
        added_variants: Vec<String>,
        added_locations: usize,
    },
    /// Evidence conflict (e.g. ambiguous canonical target or mismatched bytes
    /// on the same `variant_key`); zero mutations applied.
    Conflict { reason: String },
}

impl Catalog<'_> {
    /// Promote a local `trove:artifact` to a canonical provider identity using
    /// the 3-branch atomic protocol checked against `request.expected_version`.
    pub async fn promote_local_member(
        &self,
        request: PromotionRequest<'_>,
    ) -> Result<PromotionOutcome, ConnectError> {
        nonempty(request.provider, 1024, "promotion provider")?;
        let member_ext = request.metadata.member_external_id(request.provider)?;

        // Branch 1: deletion suppression fence wins before any graph mutation.
        if request.target_deleted {
            return Ok(PromotionOutcome::SuppressedByDeletion {
                member_external_id: member_ext,
            });
        }

        let source_artifact = self.library.get(request.source_artifact_id.to_owned()).await?;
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
        let source_work_tags = if let Some(work) = &source_work {
            self.children_all(&work.summary.id, WORK_TAG_RELATION).await?
        } else {
            Vec::new()
        };
        let retire_source_work = if let Some(work) = &source_work {
            let siblings = self
                .children_all(&work.summary.id, WORK_ARTIFACT_RELATION)
                .await?;
            siblings.len() == 1 && siblings[0].item.id == request.source_artifact_id
        } else {
            false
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
            .lookup(
                Some(WORK_TYPE.into()),
                request.metadata.0.work.external_id.clone(),
                String::new(),
                2,
            )
            .await?;
        if target_works.entries.len() > 1 {
            return Ok(PromotionOutcome::Conflict {
                reason: "ambiguous canonical target work identity".into(),
            });
        }

        let primary_rep = source_reps
            .iter()
            .find(|entry| entry.edge.as_ref().is_some_and(edge_is_preferred))
            .unwrap_or(&source_reps[0]);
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
            let target_work_id = target_works
                .entries
                .first()
                .map(|entry| entry.item.id.clone())
                .or_else(|| target_parents.first().map(|entry| entry.item.id.clone()))
                .ok_or_else(|| {
                    ConnectError::failed_precondition(
                        "existing canonical artifact has no parent work",
                    )
                })?;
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
            let mut target_by_variant: BTreeMap<String, Option<(String, u64)>> = BTreeMap::new();
            let mut target_has_preferred = false;
            for entry in &target_reps {
                let Some(edge) = &entry.edge else {
                    continue;
                };
                if edge_is_preferred(edge) {
                    target_has_preferred = true;
                }
                let file_sig = entry
                    .item
                    .file
                    .as_ref()
                    .map(|f| (f.hash.clone(), f.size));
                target_by_variant.insert(edge_variant_key(edge).to_owned(), file_sig);
            }

            let mut mutations = Vec::new();
            let mut added_variants = Vec::new();
            for entry in &source_reps {
                let Some(edge) = &entry.edge else {
                    continue;
                };
                let variant = edge_variant_key(edge);
                let src_sig = entry
                    .item
                    .file
                    .as_ref()
                    .map(|f| (f.hash.clone(), f.size));
                if let Some(existing_sig) = target_by_variant.get(variant) {
                    if *existing_sig != src_sig {
                        return Ok(PromotionOutcome::Conflict {
                            reason: format!(
                                "conflicting file bytes for variant '{variant}' during promotion"
                            ),
                        });
                    }
                    continue;
                }
                let mut props = edge.properties.clone();
                props.insert(facts::VARIANT_KEY.into(), variant.into());
                let make_preferred = !target_has_preferred && edge_is_preferred(edge);
                if make_preferred {
                    target_has_preferred = true;
                }
                props.insert(facts::IS_PREFERRED.into(), make_preferred.into());
                mutations.push(ItemMutation::Link {
                    temp_id: format!("promote-rep-{}", mutations.len()),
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

            // Merge user curation (rating100, user_note, tags) without overwriting existing values.
            carry_curation_properties(
                &source_artifact,
                &target_artifact,
                &mut mutations,
            );
            if let Some(src_work) = &source_work {
                carry_curation_properties(src_work, &target_work, &mut mutations);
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

            // Retire old local artifact (and empty local work if sole member).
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
            return Ok(PromotionOutcome::MergedIntoExisting {
                work_id: target_work_id,
                artifact_id: target_artifact.summary.id,
                retired_artifact_id: request.source_artifact_id.to_owned(),
                retired_work_id,
                added_variants,
                added_locations,
            });
        }

        // Branch 2: canonical target Artifact does not exist yet -> create canonical
        // entities, carry representations/locations/curation, and retire old local shell.
        let mut mutations = self
            .publication_mutations(
                request.provider,
                PublishedFile {
                    item_id: &primary_file_id,
                    file: primary_file.as_ref(),
                    first_published_at_ms: source_first_import,
                    reimported_at_ms: None,
                    view: request.view,
                },
                request.metadata,
                None,
            )
            .await?;

        let canonical_work_ref = match target_works.entries.first() {
            Some(entry) => ItemRef::Id(entry.item.id.clone()),
            None => ItemRef::Temp("work".into()),
        };
        let canonical_artifact_ref = ItemRef::Temp("artifact".into());

        // Carry any additional representations (secondary variants) beyond the primary.
        let primary_variant = request
            .metadata
            .0
            .media
            .variant_key
            .as_deref()
            .unwrap_or(facts::DEFAULT_VARIANT_KEY);
        for entry in &source_reps {
            let Some(edge) = &entry.edge else {
                continue;
            };
            if entry.item.id == primary_file_id && edge_variant_key(edge) == primary_variant {
                continue;
            }
            let mut props = edge.properties.clone();
            props.insert(facts::VARIANT_KEY.into(), edge_variant_key(edge).into());
            props.insert(facts::IS_PREFERRED.into(), false.into());
            mutations.push(ItemMutation::Link {
                temp_id: format!("promote-rep-{}", mutations.len()),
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
            if let Some(target_work_entry) = target_works.entries.first() {
                let target_work = self.library.get(target_work_entry.item.id.clone()).await?;
                carry_curation_properties(src_work, &target_work, &mut mutations);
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

        // Retire old local shell.
        mutations.push(ItemMutation::Delete {
            item: ItemRef::Id(request.source_artifact_id.to_owned()),
        });
        let retired_work_id = if retire_source_work
            && source_work.as_ref().is_some_and(|w| {
                target_works
                    .entries
                    .first()
                    .is_none_or(|tw| tw.item.id != w.summary.id)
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

        let work_id = match target_works.entries.first() {
            Some(entry) => entry.item.id.clone(),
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

        if let Some(long_body) = request.metadata.0.work.long_body() {
            let body_id = if let Some(id) = result.created_items.get(WORK_BODY_TEMP_ID).cloned() {
                id
            } else {
                self.find_work_body(&work_id)
                    .await?
                    .map(|item| item.summary.id)
                    .ok_or_else(|| {
                        ConnectError::failed_precondition("work body missing after promotion")
                    })?
            };
            self.write_work_body_text(&body_id, long_body).await?;
        }

        Ok(PromotionOutcome::CreatedCanonical {
            work_id,
            artifact_id,
            retired_artifact_id: request.source_artifact_id.to_owned(),
            retired_work_id,
        })
    }

    async fn children_all(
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

    async fn parents_all(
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

fn carry_curation_properties(source: &Item, target: &Item, mutations: &mut Vec<ItemMutation>) {
    let mut changes = Vec::new();
    for key in [facts::RATING100, facts::USER_NOTE_PROPERTY] {
        if !target.properties.contains_key(key)
            && let Some(value) = source.properties.get(key)
        {
            changes.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: key.into(),
                value: ItemPropertyValue::Atomic(value.clone()),
            });
        }
    }
    if !changes.is_empty() {
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Id(target.summary.id.clone()),
            mutations: changes,
        });
    }
}

fn carry_curation_to_ref(source: &Item, target: &ItemRef, mutations: &mut Vec<ItemMutation>) {
    let mut changes = Vec::new();
    for key in [facts::RATING100, facts::USER_NOTE_PROPERTY] {
        if let Some(value) = source.properties.get(key) {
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
