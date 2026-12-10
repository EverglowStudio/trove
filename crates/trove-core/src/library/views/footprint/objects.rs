//! Target-File-level refresh localization for flat incoming-relation union File
//! views such as `_objects` (`Or([Filter(types=[trove:file]), Exists(Incoming,
//! trove:representation)])`). Keeps the union predicate intact so untyped online
//! `File` items stay visible while avoiding `Scope::Full` on regular publishes
//! and unlinks.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::items::{
    ItemChangeSummary, ItemEdgePredicate, ItemPredicate, ItemRelationDirection,
    MAX_CHANGE_SUMMARY_IDS,
};

#[cfg(not(target_arch = "wasm32"))]
use weft_core::items::{
    ItemContentKind, ItemError, ItemQuery, ItemQueryScope, ItemReadVersion, ItemResult,
    ItemSpaceKey, MAX_ITEM_PAGE,
};
#[cfg(not(target_arch = "wasm32"))]
use weft_storage::{
    Store,
    items::publication::{publication_edges_from, publication_edges_to, publication_item},
    sea_orm::DatabaseTransaction,
};

/// Upper bound on auxiliary item/endpoint tracking sets merged across a
/// multi-page `[from, target]` summary window before failing closed to `Full`.
pub const MAX_MERGED_OBJECTS_TRACKING_IDS: usize = 4096;

/// Structural shape of a flat incoming-relation union File view (e.g. `_objects`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectsViewSpec {
    /// Positive type tags that independently admit an alive `File` item (e.g. `trove:file`).
    pub type_tags: BTreeSet<String>,
    /// Incoming relation that independently admits an alive `File` item (e.g. `trove:representation`).
    pub incoming_relation: String,
    /// File-local name template used to render each visible entry.
    pub name: names::NameTemplate,
}

/// Bounded candidate sets extracted purely from an `ItemChangeSummary` for an
/// incoming-relation union File view.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectsChangeCandidates {
    pub direct_targets: BTreeSet<String>,
    pub membership_parents: BTreeSet<String>,
    pub added_in_edge_counts: BTreeMap<String, usize>,
    pub existing_edges_changed: bool,
    pub edge_endpoint_ids: BTreeSet<String>,
    pub file_changed_ids: BTreeSet<String>,
    pub membership_changed_ids: BTreeSet<String>,
    pub created_ids: BTreeSet<String>,
    pub property_changed_ids: BTreeSet<String>,
    /// Set to `true` if merging across pages exceeded safe cardinality bounds;
    /// forces `localize_objects_refresh_candidates` to fail closed to `Full`.
    pub overflowed: bool,
}

impl ObjectsChangeCandidates {
    /// Merge another summary page's candidates across the same `[from, target]`
    /// delta window, summing `added_in_edge_counts` and unioning all candidate
    /// and endpoint sets before visibility evaluation.
    ///
    /// Returns `false` (and sets `self.overflowed = true`) when merged
    /// cardinality exceeds safe bounds so callers fail closed to `Full`.
    pub fn merge(&mut self, other: Self) -> bool {
        if self.overflowed || other.overflowed {
            self.overflowed = true;
            return false;
        }
        self.direct_targets.extend(other.direct_targets);
        self.membership_parents.extend(other.membership_parents);
        for (id, count) in other.added_in_edge_counts {
            let slot = self.added_in_edge_counts.entry(id).or_default();
            *slot = slot.saturating_add(count);
        }
        self.existing_edges_changed |= other.existing_edges_changed;
        self.edge_endpoint_ids.extend(other.edge_endpoint_ids);
        self.file_changed_ids.extend(other.file_changed_ids);
        self.membership_changed_ids
            .extend(other.membership_changed_ids);
        self.created_ids.extend(other.created_ids);
        self.property_changed_ids.extend(other.property_changed_ids);

        if self.direct_targets.len() > MAX_CHANGE_SUMMARY_IDS
            || self.membership_parents.len() > MAX_CHANGE_SUMMARY_IDS
            || self.added_in_edge_counts.len() > MAX_CHANGE_SUMMARY_IDS
            || self.edge_endpoint_ids.len() > MAX_MERGED_OBJECTS_TRACKING_IDS
            || self.file_changed_ids.len() > MAX_MERGED_OBJECTS_TRACKING_IDS
            || self.membership_changed_ids.len() > MAX_MERGED_OBJECTS_TRACKING_IDS
            || self.created_ids.len() > MAX_MERGED_OBJECTS_TRACKING_IDS
            || self.property_changed_ids.len() > MAX_MERGED_OBJECTS_TRACKING_IDS
        {
            self.overflowed = true;
            return false;
        }
        true
    }
}

/// Result of target-File-level localization for an incoming-relation union File view.
#[derive(Clone, Debug, PartialEq)]
pub enum ObjectsRefreshPlan {
    /// No visible membership or rendered metadata changed; rebind generation directly.
    Unchanged {
        /// Exact number of target `File` items evaluated locally.
        recomputed_rows: usize,
    },
    /// Strictly bounded target `File` delta. Only the listed targets (and any
    /// colliding duplicate-hash siblings) need local upsert/removal.
    LocalTargets {
        /// Target `File` entries that currently match the union predicate and
        /// should be upserted into the view's visible entry set.
        present: Vec<ViewEntry>,
        /// Target `File` IDs that no longer match the union predicate and
        /// should be removed from the view's visible entry set.
        removed_item_ids: BTreeSet<String>,
        /// Exact number of target `File` items evaluated locally.
        recomputed_rows: usize,
    },
    /// Summary overflow, schema definition change, non-qualifying view, or
    /// invalid non-File target; caller must fall back to full recompilation.
    Full,
}

fn file_local_name_template(name: &names::NameTemplate) -> bool {
    name.tokens.iter().all(|token| {
        matches!(
            token,
            names::NameToken::FileHash
                | names::NameToken::OriginalName
                | names::NameToken::Title
                | names::NameToken::ProviderCode
                | names::NameToken::Publication
                | names::NameToken::WorkLeaf
                | names::NameToken::WorkFileLeaf
                | names::NameToken::Literal { .. }
        )
    })
}

fn template_reads_title(name: &names::NameTemplate) -> bool {
    name.tokens.iter().any(|token| {
        matches!(
            token,
            names::NameToken::Title | names::NameToken::WorkFileLeaf
        )
    })
}

fn decompose_objects_union(predicate: &ItemPredicate) -> Option<(BTreeSet<String>, String)> {
    let ItemPredicate::Or { predicates } = predicate else {
        return None;
    };
    let mut type_tags = BTreeSet::new();
    let mut incoming_relation: Option<String> = None;
    for arm in predicates {
        match arm {
            ItemPredicate::Filter { filter }
                if !filter.types.is_empty() && filter.properties.is_empty() =>
            {
                type_tags.extend(filter.types.iter().cloned());
            }
            ItemPredicate::Exists {
                relation,
                direction: ItemRelationDirection::Incoming,
                edge_predicate,
                target_predicate,
            } if *edge_predicate == ItemEdgePredicate::default()
                && **target_predicate == ItemPredicate::default() =>
            {
                if let Some(existing) = &incoming_relation {
                    if existing != relation {
                        return None;
                    }
                } else {
                    incoming_relation = Some(relation.clone());
                }
            }
            _ => return None,
        }
    }
    if type_tags.is_empty() {
        return None;
    }
    Some((type_tags, incoming_relation?))
}

impl ViewPlan {
    /// Detect a flat incoming-relation union `File` view such as `_objects`:
    /// `Or([Filter(types=[tag]), Exists(Incoming, relation)])` rendered through
    /// `Operation::Members { open: MemberOpen::File }`.
    pub fn objects_view_spec(&self, root: &DirectoryKey) -> Option<ObjectsViewSpec> {
        if *root != self.root
            || self.matching.query.scope != weft_core::items::ItemQueryScope::All
            || self.definition.unit != DateUnitSelector::Identity
            || self.matching.binding.is_some()
            || self.matching.occurrence.is_some()
        {
            return None;
        }
        let Operation::Members {
            name,
            open: MemberOpen::File,
        } = &self.definition.tree.operation
        else {
            return None;
        };
        if !file_local_name_template(name) {
            return None;
        }
        let (type_tags, incoming_relation) =
            decompose_objects_union(&self.matching.query.predicate)?;
        Some(ObjectsViewSpec {
            type_tags,
            incoming_relation,
            name: name.clone(),
        })
    }

    /// Extract the strictly bounded set of candidate target `File` IDs and
    /// visibility-changed parents from one `ItemChangeSummary`. Returns `None`
    /// when the view does not qualify or the summary overflowed.
    pub fn objects_change_candidates(
        &self,
        root: &DirectoryKey,
        summary: &ItemChangeSummary,
    ) -> Option<ObjectsChangeCandidates> {
        let spec = self.objects_view_spec(root)?;
        if summary.definitions_changed
            || summary.items_overflow
            || summary.edges_overflow
            || summary.sets_overflow
        {
            return None;
        }
        let mut out = ObjectsChangeCandidates {
            existing_edges_changed: summary.existing_edges_changed,
            edge_endpoint_ids: summary.edge_endpoint_ids.clone(),
            file_changed_ids: summary.file_item_ids.clone(),
            membership_changed_ids: summary.membership_item_ids.clone(),
            created_ids: summary.created_item_ids.clone(),
            ..Default::default()
        };

        for edge in &summary.added_edges {
            if edge.relation == spec.incoming_relation {
                *out.added_in_edge_counts
                    .entry(edge.child.clone())
                    .or_default() += 1;
                out.direct_targets.insert(edge.child.clone());
            }
        }
        if summary.existing_edges_changed && summary.relations.contains(&spec.incoming_relation) {
            out.direct_targets
                .extend(summary.edge_endpoint_ids.iter().cloned());
        }
        out.direct_targets
            .extend(summary.file_item_ids.iter().cloned());

        if !summary.membership_types.is_disjoint(&spec.type_tags) {
            out.direct_targets
                .extend(summary.membership_item_ids.iter().cloned());
        }
        let auxiliary_only_membership = !summary.untyped_membership
            && !summary.membership_types.is_empty()
            && summary.membership_types.is_disjoint(&spec.type_tags)
            && !spec
                .type_tags
                .contains(crate::library::catalog::CATALOG_TYPE)
            && summary
                .membership_types
                .iter()
                .any(|ty| ty != crate::library::catalog::CATALOG_TYPE)
            && summary.membership_types.iter().all(|ty| {
                ty == crate::library::catalog::CATALOG_TYPE
                    || ty == crate::library::catalog::WORK_BODY_TYPE
                    || ty == crate::library::catalog::SIMILARITY_CLUSTER_TYPE
            });
        if summary.lifecycle_membership && !auxiliary_only_membership {
            for id in &summary.membership_item_ids {
                if !summary.created_item_ids.contains(id) {
                    // Existing items whose alive/kind/typedness state changed may be a File
                    // losing/gaining `trove:file` OR a parent Artifact whose deletion
                    // hides an outgoing incoming-relation edge to a File.
                    out.direct_targets.insert(id.clone());
                    out.membership_parents.insert(id.clone());
                }
            }
        }

        let hydration_changed = read::HYDRATION_PATHS
            .iter()
            .any(|path| summary.properties.contains(*path));
        let title_changed = template_reads_title(&spec.name) && !summary.title_item_ids.is_empty();
        if hydration_changed || title_changed {
            let touches_type_tag = !summary.touched_types.is_disjoint(&spec.type_tags);
            for id in &summary.touched_item_ids {
                let maybe_file = summary.file_item_ids.contains(id)
                    || summary.untyped_item_ids.contains(id)
                    || (touches_type_tag && !summary.created_item_ids.contains(id));
                if maybe_file {
                    out.property_changed_ids.insert(id.clone());
                    out.direct_targets.insert(id.clone());
                }
            }
        }

        Some(out)
    }
}

/// Evaluate only the candidate target `File` rows affected by `summary` at the
/// exact pinned `version`, rechecking both positive type tags (`trove:file`) and
/// live incoming `representation` edges. Never falls back to `Scope::Full` for
/// regular publishes or unlinks.
#[cfg(not(target_arch = "wasm32"))]
pub async fn localize_objects_refresh(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    summary: &ItemChangeSummary,
) -> ItemResult<ObjectsRefreshPlan> {
    if plan.objects_view_spec(root).is_none() {
        return Ok(ObjectsRefreshPlan::Full);
    }
    let Some(candidates) = plan.objects_change_candidates(root, summary) else {
        return Ok(ObjectsRefreshPlan::Full);
    };
    localize_objects_refresh_candidates(store, space, version, plan, root, &candidates).await
}

/// Evaluate pre-accumulated (potentially multi-page merged) `ObjectsChangeCandidates`
/// across an entire `[from, target]` window at the exact pinned `version`.
/// Fails closed to `ObjectsRefreshPlan::Full` whenever `candidates.overflowed`
/// or any safety bound is exceeded.
#[cfg(not(target_arch = "wasm32"))]
pub async fn localize_objects_refresh_candidates(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    candidates: &ObjectsChangeCandidates,
) -> ItemResult<ObjectsRefreshPlan> {
    let Some(spec) = plan.objects_view_spec(root) else {
        return Ok(ObjectsRefreshPlan::Full);
    };
    if candidates.overflowed {
        return Ok(ObjectsRefreshPlan::Full);
    }
    if candidates.direct_targets.is_empty() && candidates.membership_parents.is_empty() {
        return Ok(ObjectsRefreshPlan::Unchanged { recomputed_rows: 0 });
    }

    let tx = store.item_query_snapshot().await?;
    let snapshot_result = evaluate_candidates_in_tx(&tx, space, version, &spec, candidates).await;
    tx.rollback().await?;
    let evaluation = match snapshot_result? {
        CandidateEvaluation::Full => return Ok(ObjectsRefreshPlan::Full),
        CandidateEvaluation::Resolved(eval) => eval,
    };

    if evaluation.present_items.is_empty() && evaluation.removed_items.is_empty() {
        return Ok(ObjectsRefreshPlan::Unchanged {
            recomputed_rows: evaluation.recomputed_rows,
        });
    }

    let is_pure_file_hash = spec.name.tokens.as_slice() == [names::NameToken::FileHash];
    if !is_pure_file_hash {
        // Non-FileHash templates can collide across arbitrary sibling names;
        // materialize each affected target directly only when FileHash-keyed.
        return Ok(ObjectsRefreshPlan::Full);
    }

    let mut affected_hashes = BTreeSet::new();
    for item in &evaluation.present_items {
        if let Some(file) = &item.summary.file {
            affected_hashes.insert(file.hash.clone());
        }
    }
    for (_, hash) in &evaluation.removed_items {
        if let Some(hash) = hash {
            affected_hashes.insert(hash.clone());
        }
    }

    let mut present_by_id = BTreeMap::<String, ViewEntry>::new();
    for hash in affected_hashes {
        let bucket_query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: plan::predicate_and(
                plan.matching.query.predicate.clone(),
                ItemPredicate::FileHash {
                    value: hash,
                    prefix: false,
                },
            ),
            order: Vec::new(),
        };
        let page = store
            .item_query_checked(
                space,
                version,
                &bucket_query,
                "",
                readable_names::BUCKET_LIMIT,
            )
            .await?;
        if page.has_more || page.entries.len() > readable_names::BUCKET_LIMIT as usize {
            return Ok(ObjectsRefreshPlan::Full);
        }
        if page.entries.is_empty() {
            continue;
        }
        let mut entries = Vec::with_capacity(page.entries.len());
        for row in page.entries {
            let Some(file) = &row.item.file else {
                return Ok(ObjectsRefreshPlan::Full);
            };
            let facts = names::NameFacts {
                title: row.item.title.clone(),
                file_hash: Some(file.hash.clone()),
                ..Default::default()
            };
            let Ok(rendered) =
                file_names::render_with(&spec.name, &facts, &plan.definition.providers)
            else {
                return Ok(ObjectsRefreshPlan::Full);
            };
            entries.push(ViewEntry {
                identity: EntryIdentity::Item {
                    unit: plan.matching.result_unit,
                    id: row.item.id.clone(),
                },
                target: ViewTarget::File { item: row.item },
                name: rendered,
                field_used: None,
                date_family: None,
                mtime_ns: None,
            });
        }
        if executor::assign_materialized_names_pub(&mut entries).is_err() {
            return Ok(ObjectsRefreshPlan::Full);
        }
        for entry in entries {
            if let EntryIdentity::Item { ref id, .. } = entry.identity {
                present_by_id.insert(id.clone(), entry);
            }
        }
    }

    let removed_item_ids: BTreeSet<String> = evaluation
        .removed_items
        .into_iter()
        .map(|(id, _)| id)
        .filter(|id| !present_by_id.contains_key(id))
        .collect();

    if present_by_id.is_empty() && removed_item_ids.is_empty() {
        return Ok(ObjectsRefreshPlan::Unchanged {
            recomputed_rows: evaluation.recomputed_rows,
        });
    }

    Ok(ObjectsRefreshPlan::LocalTargets {
        present: present_by_id.into_values().collect(),
        removed_item_ids,
        recomputed_rows: evaluation.recomputed_rows,
    })
}

#[cfg(not(target_arch = "wasm32"))]
struct ResolvedCandidates {
    recomputed_rows: usize,
    present_items: Vec<crate::library::Item>,
    removed_items: Vec<(String, Option<String>)>,
}

#[cfg(not(target_arch = "wasm32"))]
enum CandidateEvaluation {
    Full,
    Resolved(ResolvedCandidates),
}

#[cfg(not(target_arch = "wasm32"))]
struct LiveIncomingEdges {
    total_live: usize,
    untouched_live: usize,
}

#[cfg(not(target_arch = "wasm32"))]
async fn inspect_live_incoming_edges(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child_id: &str,
    relation: &str,
    stop_after_total: usize,
    candidates: &ObjectsChangeCandidates,
) -> ItemResult<LiveIncomingEdges> {
    let mut total_live = 0usize;
    let mut untouched_live = 0usize;
    let mut after: Option<String> = None;
    loop {
        let page = publication_edges_to(
            tx,
            space,
            child_id,
            relation,
            after.as_deref(),
            MAX_ITEM_PAGE,
        )
        .await?;
        let more = page.len() == MAX_ITEM_PAGE as usize;
        after = page.last().map(|edge| edge.id.clone());
        for edge in page {
            if !edge.alive || !edge.visible {
                continue;
            }
            let Some(parent) = publication_item(tx, space, &edge.parent).await? else {
                continue;
            };
            if !parent.summary.alive {
                continue;
            }
            total_live += 1;
            let parent_untouched = !candidates.edge_endpoint_ids.contains(&edge.parent)
                && !candidates.membership_changed_ids.contains(&edge.parent)
                && !candidates.created_ids.contains(&edge.parent);
            if parent_untouched {
                untouched_live += 1;
            }
            if total_live >= stop_after_total && untouched_live > 0 {
                return Ok(LiveIncomingEdges {
                    total_live,
                    untouched_live,
                });
            }
        }
        if !more {
            break;
        }
    }
    Ok(LiveIncomingEdges {
        total_live,
        untouched_live,
    })
}

#[cfg(not(target_arch = "wasm32"))]
async fn evaluate_candidates_in_tx(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    spec: &ObjectsViewSpec,
    candidates: &ObjectsChangeCandidates,
) -> ItemResult<CandidateEvaluation> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }

    let mut target_ids = candidates.direct_targets.clone();
    let mut parent_visibility_changed = BTreeSet::new();
    let mut edges_read = 0usize;
    for parent_id in &candidates.membership_parents {
        let mut after: Option<String> = None;
        loop {
            let remaining = (MAX_CHANGE_SUMMARY_IDS + 1).saturating_sub(edges_read);
            if remaining == 0 {
                return Ok(CandidateEvaluation::Full);
            }
            let limit = MAX_ITEM_PAGE.min(remaining as u32);
            let page = publication_edges_from(
                tx,
                space,
                parent_id,
                &spec.incoming_relation,
                after.as_deref(),
                limit,
            )
            .await?;
            edges_read += page.len();
            if edges_read > MAX_CHANGE_SUMMARY_IDS {
                return Ok(CandidateEvaluation::Full);
            }
            let more = page.len() == limit as usize;
            after = page.last().map(|edge| edge.id.clone());
            for edge in page {
                parent_visibility_changed.insert(edge.child.clone());
                target_ids.insert(edge.child);
                if target_ids.len() > MAX_CHANGE_SUMMARY_IDS {
                    return Ok(CandidateEvaluation::Full);
                }
            }
            if !more {
                break;
            }
        }
    }

    if target_ids.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(CandidateEvaluation::Full);
    }

    let mut recomputed_rows = 0usize;
    let mut present_items = Vec::new();
    let mut removed_items = Vec::new();

    for id in target_ids {
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(CandidateEvaluation::Full);
        };
        let has_type_tag = item
            .summary
            .types
            .iter()
            .any(|ty| spec.type_tags.contains(ty));
        let is_file = item.summary.kind == ItemContentKind::File && item.summary.file.is_some();

        if !is_file {
            // Preserve exact error semantics if a non-File item accidentally satisfies
            // the union predicate (either by tag or by incoming representation edge).
            if item.summary.alive {
                let incoming = if has_type_tag {
                    1
                } else {
                    inspect_live_incoming_edges(
                        tx,
                        space,
                        &id,
                        &spec.incoming_relation,
                        1,
                        candidates,
                    )
                    .await?
                    .total_live
                };
                if incoming > 0 {
                    return Ok(CandidateEvaluation::Full);
                }
            }
            continue;
        }

        recomputed_rows += 1;
        // An in-place `SetFile` on an existing File overwrites its prior hash, so
        // any duplicate-hash sibling under the old hash cannot be proven locally.
        if candidates.file_changed_ids.contains(&id) && !candidates.created_ids.contains(&id) {
            return Ok(CandidateEvaluation::Full);
        }
        // Validate hydrated property facts on touched File items to match full enumeration.
        if candidates.property_changed_ids.contains(&id)
            && executor::name_facts(&item.properties).is_err()
        {
            return Ok(CandidateEvaluation::Full);
        }

        let added_count = candidates
            .added_in_edge_counts
            .get(&id)
            .copied()
            .unwrap_or(0);
        let needed_live = added_count.saturating_add(1).max(2);
        let incoming = if item.summary.alive {
            inspect_live_incoming_edges(
                tx,
                space,
                &id,
                &spec.incoming_relation,
                needed_live,
                candidates,
            )
            .await?
        } else {
            LiveIncomingEdges {
                total_live: 0,
                untouched_live: 0,
            }
        };

        let now_visible = item.summary.alive && (has_type_tag || incoming.total_live > 0);
        let item_locally_unchanged = !candidates.created_ids.contains(&id)
            && !candidates.membership_changed_ids.contains(&id)
            && !candidates.file_changed_ids.contains(&id)
            && !candidates.property_changed_ids.contains(&id);

        if now_visible {
            let provably_visible_before = item_locally_unchanged
                && (has_type_tag
                    || (!candidates.existing_edges_changed
                        && !parent_visibility_changed.contains(&id)
                        && incoming.total_live > added_count)
                    || incoming.untouched_live > 0);
            if !provably_visible_before {
                present_items.push(item);
            }
        } else if !candidates.created_ids.contains(&id) {
            removed_items.push((id, item.summary.file.map(|f| f.hash)));
        }
    }

    Ok(CandidateEvaluation::Resolved(ResolvedCandidates {
        recomputed_rows,
        present_items,
        removed_items,
    }))
}
