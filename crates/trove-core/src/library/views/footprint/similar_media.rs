//! Savings-band-scoped incremental refresh localization for `trove:similar_media`.
//!
//! Because `trove:similar_media` has 4 fixed mutually-exclusive tier branches
//! (`01-exact`..`04-edit-match`), each subdivided into 5 fixed mutually-exclusive
//! reclaimable-savings band folders (`01-2GB+`..`05-under-50MB`, omitted when
//! empty), cluster writes, member-edge updates, and display-affecting edits to
//! member Works/Artifacts/Files re-list only the affected tier directory
//! (`dirty_directories`) and recompile only the affected `(tier, savings_band)`
//! subtree (`dirty_subtrees`) while CoW-sharing every untouched band and tier,
//! and leaving unrelated writes (`trove:media:*`, `trove:similarity_ignore`,
//! `trove:similarity_canonicalize_receipt`, non-clustered files, `trove:work_body`)
//! `Unchanged`.
use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE, SIMILARITY_CLUSTER_TYPE,
    SIMILARITY_MEMBER_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE,
    facts::{
        IS_PREFERRED, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS, SIM_SAVINGS_BAND,
        SIM_SAVINGS_BANDS, SIM_TIER,
    },
};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(not(target_arch = "wasm32"))]
use weft_core::items::{
    ItemChangeSummary, ItemContentKind, ItemError, ItemReadVersion, ItemResult, ItemSpaceKey,
    MAX_CHANGE_SUMMARY_IDS, MAX_ITEM_PAGE,
};
#[cfg(not(target_arch = "wasm32"))]
use weft_storage::{
    Store,
    items::publication::{publication_edges_from, publication_edges_to, publication_item},
    sea_orm::DatabaseTransaction,
};

#[cfg(not(target_arch = "wasm32"))]
const MAX_SIMILAR_MEDIA_EDGES: usize = 2048;

/// Savings-band- and tier-scoped incremental refresh targets for `trove:similar_media`.
#[derive(Clone, Debug, PartialEq)]
pub struct SimilarMediaPartitionedRefresh {
    /// Affected tier ancestor directory keys (`01-exact`..`04-edit-match`) to
    /// re-list without recompiling untouched sibling savings-band subtrees.
    pub dirty_directories: Vec<DirectoryKey>,
    /// Affected savings-band directory keys (`01-exact/01-2GB+`) — or full tier
    /// directory keys when a cluster's savings band could not be narrowed locally —
    /// to recompile recursively.
    pub dirty_subtrees: Vec<DirectoryKey>,
}

/// Result of `trove:similar_media` incremental refresh localization.
#[derive(Clone, Debug, PartialEq)]
pub enum SimilarMediaRefreshPlan {
    Unchanged,
    Partial(SimilarMediaPartitionedRefresh),
    /// Tier ownership could not be proven (or summary overflowed / definitions
    /// changed / existing cluster changed `trove:sim:tier`); caller must fall
    /// back to full recompilation.
    Full,
}

impl ViewPlan {
    /// Map affected `(tier, savings_band)` pairs and full-tier fallbacks to
    /// exact ancestor `dirty_directories` (affected tier folders) and
    /// `dirty_subtrees` (affected savings-band folders, or the whole tier folder
    /// when a cluster's savings band could not be proven unchanged/local).
    pub fn similar_media_partitions(
        &self,
        bands_by_tier: &BTreeMap<String, BTreeSet<String>>,
        full_tiers: &BTreeSet<String>,
    ) -> Option<SimilarMediaPartitionedRefresh> {
        if !self.has_partitioned_similar_media(&self.root) {
            return None;
        }
        let root_node = &self.definition.tree;
        let Operation::Branch {
            branches,
            directories: true,
        } = &root_node.operation
        else {
            return None;
        };
        let mut dirty_directories = BTreeMap::<String, DirectoryKey>::new();
        let mut dirty_subtrees = BTreeMap::<String, DirectoryKey>::new();
        let all_tiers: BTreeSet<&str> = full_tiers
            .iter()
            .map(String::as_str)
            .chain(bands_by_tier.keys().map(String::as_str))
            .collect();
        for tier in all_tiers {
            let Some(branch) = branches.iter().find(|branch| branch.id == tier) else {
                continue;
            };
            let Operation::Branch {
                branches: band_branches,
                directories: true,
            } = &branch.next.operation
            else {
                return None;
            };
            let tier_key = plan::child_key(
                &self.root,
                root_node,
                GroupValue::Branch {
                    id: branch.id.clone(),
                },
                &branch.next,
            );
            let encoded_tier = serde_json::to_string(&tier_key).ok()?;
            if full_tiers.contains(tier) {
                dirty_subtrees.entry(encoded_tier).or_insert(tier_key);
                continue;
            }
            let Some(bands) = bands_by_tier.get(tier) else {
                continue;
            };
            let mut added_band = false;
            let mut fallback_to_tier = false;
            for band in bands {
                let Some(band_branch) = band_branches.iter().find(|b| b.id == *band) else {
                    fallback_to_tier = true;
                    break;
                };
                let band_key = plan::child_key(
                    &tier_key,
                    &branch.next,
                    GroupValue::Branch {
                        id: band_branch.id.clone(),
                    },
                    &band_branch.next,
                );
                let encoded_band = serde_json::to_string(&band_key).ok()?;
                dirty_subtrees.entry(encoded_band).or_insert(band_key);
                added_band = true;
            }
            if fallback_to_tier {
                let tier_branch = GroupValue::Branch {
                    id: branch.id.clone(),
                };
                dirty_subtrees
                    .retain(|_, key| !(key.groups.len() > 1 && key.groups[0].value == tier_branch));
                dirty_directories.remove(&encoded_tier);
                dirty_subtrees.entry(encoded_tier).or_insert(tier_key);
            } else if added_band {
                dirty_directories.entry(encoded_tier).or_insert(tier_key);
            }
        }
        Some(SimilarMediaPartitionedRefresh {
            dirty_directories: dirty_directories.into_values().collect(),
            dirty_subtrees: dirty_subtrees.into_values().collect(),
        })
    }
}

/// Localize a `trove:similar_media` refresh from one `ItemChangeSummary` at the
/// exact pinned `version`.
///
/// - Zero-SQL `Unchanged` for unrelated writes (including per-file `trove:media:*`
///   fingerprints, `trove:similarity_ignore`, `trove:similarity_canonicalize_receipt`,
///   `trove:ext`, `trove:summary`, `trove:work_body`).
/// - Savings-band-scoped `Partial` re-listing ONLY affected tier ancestors
///   (`dirty_directories`) and recompiling ONLY touched `(tier, savings_band)` folders
///   (`dirty_subtrees`) while CoW-sharing every untouched band and tier.
/// - Safe tier-level `dirty_subtrees` fallback whenever an affected existing
///   cluster's `trove:sim:savings_band` is unavailable or may have changed
///   (even when member edges were edited in the same change summary), and `Full`
///   fallback on overflow, `definitions_changed`, reparented
///   `trove:similarity_member` edges, or `trove:sim:tier` edits on existing clusters.
#[cfg(not(target_arch = "wasm32"))]
pub async fn localize_similar_media_refresh(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    summary: &ItemChangeSummary,
) -> ItemResult<SimilarMediaRefreshPlan> {
    if !plan.has_partitioned_similar_media(root) {
        return Ok(SimilarMediaRefreshPlan::Full);
    }
    if summary.definitions_changed
        || summary.items_overflow
        || summary.edges_overflow
        || summary.sets_overflow
    {
        return Ok(SimilarMediaRefreshPlan::Full);
    }

    let Ok(footprint) = ViewFootprint::of(plan, root) else {
        return Ok(SimilarMediaRefreshPlan::Full);
    };
    if !footprint.matches_change_summary(summary) {
        return Ok(SimilarMediaRefreshPlan::Unchanged);
    }

    if summary.existing_edges_changed
        && summary.edge_reparented
        && summary.relations.contains(SIMILARITY_MEMBER_RELATION)
    {
        return Ok(SimilarMediaRefreshPlan::Full);
    }

    let tx = store.item_query_snapshot().await?;
    let result = localize_similar_media_in_tx(&tx, space, version, plan, summary).await;
    tx.rollback().await?;
    result
}

#[cfg(not(target_arch = "wasm32"))]
async fn localize_similar_media_in_tx(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    summary: &ItemChangeSummary,
) -> ItemResult<SimilarMediaRefreshPlan> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }

    let mut inspect_ids = summary.touched_item_ids.clone();
    inspect_ids.extend(summary.membership_item_ids.iter().cloned());
    inspect_ids.extend(summary.edge_endpoint_ids.iter().cloned());
    inspect_ids.extend(summary.file_item_ids.iter().cloned());
    inspect_ids.extend(summary.title_item_ids.iter().cloned());
    if inspect_ids.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(SimilarMediaRefreshPlan::Full);
    }

    let cluster_membership_changed = summary.membership_types.contains(SIMILARITY_CLUSTER_TYPE);
    let cluster_type_removed = if summary.removed_membership_types_unknown {
        cluster_membership_changed
    } else {
        summary
            .removed_membership_types
            .contains(SIMILARITY_CLUSTER_TYPE)
    };
    let sim_tier_changed = summary.properties.contains(SIM_TIER);
    let sim_savings_band_changed = summary.properties.contains(SIM_SAVINGS_BAND);
    let artifact_display_props_changed = [PRESENTATION_FACTS, MEDIA_MIME, MEDIA_ROLE, IS_PREFERRED]
        .iter()
        .any(|prop| summary.properties.contains(*prop));

    let mut cached_items = BTreeMap::<String, weft_core::items::Item>::new();
    let mut candidate_clusters = BTreeSet::<String>::new();
    let mut tier_fallback_clusters = BTreeSet::<String>::new();
    let mut candidate_files = BTreeSet::<String>::new();
    let mut candidate_artifacts = BTreeSet::<String>::new();
    let mut candidate_works = BTreeSet::<String>::new();

    for id in inspect_ids {
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(SimilarMediaRefreshPlan::Full);
        };
        let types = &item.summary.types;
        let existing_touched =
            summary.touched_item_ids.contains(&id) && !summary.created_item_ids.contains(&id);
        let existing_membership_changed =
            summary.membership_item_ids.contains(&id) && !summary.created_item_ids.contains(&id);

        if types.iter().any(|ty| ty == SIMILARITY_CLUSTER_TYPE) {
            if existing_touched && sim_tier_changed {
                return Ok(SimilarMediaRefreshPlan::Full);
            }
            // Whenever `trove:sim:savings_band` changed in this summary and an
            // existing cluster item was touched, its previous band is not
            // provably unchanged (even if member edges were also edited in the
            // same summary); recompile its whole tier so the source band
            // cannot retain stale CoW entries.
            if existing_touched && sim_savings_band_changed {
                tier_fallback_clusters.insert(id.clone());
            }
            candidate_clusters.insert(id.clone());
        } else if existing_membership_changed && cluster_type_removed {
            return Ok(SimilarMediaRefreshPlan::Full);
        }

        // Only traverse `File <- Cluster` when the File itself or its
        // `trove:representation` binding changed. Merely appearing as the child
        // endpoint of a `trove:similarity_member` edge already places that edge's
        // parent cluster in `candidate_clusters` and must not dirty unrelated
        // tiers that happen to contain the same File.
        let removed_type = |ty: &str| {
            existing_membership_changed
                && (summary.removed_membership_types_unknown
                    || summary.removed_membership_types.contains(ty))
        };
        let file_self_mutated = summary.file_item_ids.contains(&id)
            || summary.title_item_ids.contains(&id)
            || summary.membership_item_ids.contains(&id)
            || summary.touched_item_ids.contains(&id)
            || (summary.edge_endpoint_ids.contains(&id)
                && summary.relations.contains(ARTIFACT_FILE_RELATION));
        if file_self_mutated
            && (types.iter().any(|ty| ty == FILE_TYPE)
                || item.summary.kind == ItemContentKind::File
                || removed_type(FILE_TYPE))
        {
            candidate_files.insert(id.clone());
        }
        if types.iter().any(|ty| ty == ARTIFACT_TYPE) || removed_type(ARTIFACT_TYPE) {
            let artifact_relevant = summary.relations.contains(ARTIFACT_FILE_RELATION)
                || summary.relations.contains(WORK_ARTIFACT_RELATION)
                || summary.title_item_ids.contains(&id)
                || existing_membership_changed
                || artifact_display_props_changed;
            if artifact_relevant {
                candidate_artifacts.insert(id.clone());
            }
        }
        if types.iter().any(|ty| ty == WORK_TYPE) || removed_type(WORK_TYPE) {
            let work_relevant = summary.title_item_ids.contains(&id)
                || existing_membership_changed
                || summary.relations.contains(WORK_ARTIFACT_RELATION);
            if work_relevant {
                candidate_works.insert(id.clone());
            }
        }
        cached_items.insert(id, item);
    }

    let mut edges_read = 0usize;
    // Work -> Artifact (`trove:has_artifact`)
    for work_id in candidate_works {
        let Some(children) =
            collect_edge_children(tx, space, &work_id, WORK_ARTIFACT_RELATION, &mut edges_read)
                .await?
        else {
            return Ok(SimilarMediaRefreshPlan::Full);
        };
        candidate_artifacts.extend(children);
    }

    // Artifact -> File (`trove:representation`)
    for artifact_id in candidate_artifacts {
        let Some(children) = collect_edge_children(
            tx,
            space,
            &artifact_id,
            ARTIFACT_FILE_RELATION,
            &mut edges_read,
        )
        .await?
        else {
            return Ok(SimilarMediaRefreshPlan::Full);
        };
        candidate_files.extend(children);
    }

    // File <- Cluster (`trove:similarity_member`)
    for file_id in candidate_files {
        let Some(parents) = collect_edge_parents(
            tx,
            space,
            &file_id,
            SIMILARITY_MEMBER_RELATION,
            &mut edges_read,
        )
        .await?
        else {
            return Ok(SimilarMediaRefreshPlan::Full);
        };
        candidate_clusters.extend(parents);
    }

    if candidate_clusters.is_empty() {
        return Ok(SimilarMediaRefreshPlan::Unchanged);
    }

    let mut bands_by_tier = BTreeMap::<String, BTreeSet<String>>::new();
    let mut full_tiers = BTreeSet::<String>::new();
    for cluster_id in candidate_clusters {
        let item = match cached_items.get(&cluster_id) {
            Some(cached) => cached.clone(),
            None => match publication_item(tx, space, &cluster_id).await? {
                Some(fetched) => fetched,
                None => return Ok(SimilarMediaRefreshPlan::Full),
            },
        };
        let tier = match item.properties.get(SIM_TIER) {
            Some(serde_json::Value::String(tier)) => tier.clone(),
            None => continue,
            Some(_) => return Ok(SimilarMediaRefreshPlan::Full),
        };
        if tier_fallback_clusters.contains(&cluster_id) {
            full_tiers.insert(tier);
            continue;
        }
        match item
            .properties
            .get(SIM_SAVINGS_BAND)
            .and_then(serde_json::Value::as_str)
        {
            Some(band) if SIM_SAVINGS_BANDS.contains(&band) => {
                bands_by_tier
                    .entry(tier)
                    .or_default()
                    .insert(band.to_owned());
            }
            _ => {
                full_tiers.insert(tier);
            }
        }
    }

    if bands_by_tier.is_empty() && full_tiers.is_empty() {
        return Ok(SimilarMediaRefreshPlan::Unchanged);
    }

    let Some(partitions) = plan.similar_media_partitions(&bands_by_tier, &full_tiers) else {
        return Ok(SimilarMediaRefreshPlan::Full);
    };
    if partitions.dirty_directories.is_empty() && partitions.dirty_subtrees.is_empty() {
        return Ok(SimilarMediaRefreshPlan::Unchanged);
    }
    Ok(SimilarMediaRefreshPlan::Partial(partitions))
}

#[cfg(not(target_arch = "wasm32"))]
async fn collect_edge_children(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    edges_read: &mut usize,
) -> ItemResult<Option<BTreeSet<String>>> {
    let mut children = BTreeSet::new();
    let mut after = None;
    loop {
        let remaining = (MAX_SIMILAR_MEDIA_EDGES + 1).saturating_sub(*edges_read);
        if remaining == 0 {
            return Ok(None);
        }
        let limit = MAX_ITEM_PAGE.min(remaining as u32);
        let page =
            publication_edges_from(tx, space, parent, relation, after.as_deref(), limit).await?;
        *edges_read += page.len();
        if *edges_read > MAX_SIMILAR_MEDIA_EDGES {
            return Ok(None);
        }
        after = page.last().map(|edge| edge.id.clone());
        let more = page.len() == limit as usize;
        for edge in page {
            children.insert(edge.child);
        }
        if !more {
            break;
        }
    }
    Ok(Some(children))
}

#[cfg(not(target_arch = "wasm32"))]
async fn collect_edge_parents(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child: &str,
    relation: &str,
    edges_read: &mut usize,
) -> ItemResult<Option<BTreeSet<String>>> {
    let mut parents = BTreeSet::new();
    let mut after = None;
    loop {
        let remaining = (MAX_SIMILAR_MEDIA_EDGES + 1).saturating_sub(*edges_read);
        if remaining == 0 {
            return Ok(None);
        }
        let limit = MAX_ITEM_PAGE.min(remaining as u32);
        let page =
            publication_edges_to(tx, space, child, relation, after.as_deref(), limit).await?;
        *edges_read += page.len();
        if *edges_read > MAX_SIMILAR_MEDIA_EDGES {
            return Ok(None);
        }
        after = page.last().map(|edge| edge.id.clone());
        let more = page.len() == limit as usize;
        for edge in page {
            parents.insert(edge.parent);
        }
        if !more {
            break;
        }
    }
    Ok(Some(parents))
}
