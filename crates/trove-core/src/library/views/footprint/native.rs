//! Creator and top-group refresh partitioning for `native` views.
//!
//! Unions previous-generation ownership (caller-supplied or proven from
//! retained storage assertions) with the new snapshot so incremental updates
//! re-list affected `provider` ancestors (`dirty_directories`, refreshing
//! creator `mtime_ns`, same-name sibling disambiguation, and empty buckets)
//! while recompiling only affected `creator` / `top_group` subtrees
//! (`dirty_subtrees`). Safely falls back to `NativeRefreshPlan::Full` whenever
//! old ownership is unprovable.
use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, COLLECTION_TYPE,
    IN_COLLECTION_RELATION, LOCATED_AT_RELATION, ROLE_PROPERTY, SOURCE_LOCATION_TYPE,
    WORK_ARTIFACT_RELATION, WORK_TYPE,
    facts::{SOURCE_PROVIDER, SOURCE_REL_PATH, TimeField},
};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(not(target_arch = "wasm32"))]
use weft_core::items::{
    ItemChangeSummary, ItemError, ItemReadVersion, ItemResult, ItemSpaceKey,
    MAX_CHANGE_SUMMARY_IDS, MAX_ITEM_PAGE,
};
#[cfg(not(target_arch = "wasm32"))]
use weft_storage::{
    Store,
    items::publication::{publication_edges_from, publication_edges_to, publication_item},
    sea_orm::DatabaseTransaction,
};

/// Ownership coordinates of one `Work` inside a `native` view generation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NativeWorkOwnership {
    pub work_id: String,
    /// `trove:source_provider` scalar (`None` selects the `unknown` provider bucket).
    pub provider: Option<String>,
    /// Incoming `trove:authored` creator item IDs for the provider's effective creator role.
    pub creator_ids: BTreeSet<String>,
    /// Incoming `trove:in_collection` collection item IDs (used by `ChannelDateFlat`).
    pub collection_ids: BTreeSet<String>,
    /// Top-level directory names from `trove:source_location` (`trove:source_rel_path`)
    /// for `SourceTree` / `local` layouts. `None` marks a direct file under the provider root.
    pub location_top_dirs: BTreeSet<Option<String>>,
    /// True when the work has at least one unlocated artifact or zero artifacts
    /// (participating in the `SourceTree` `"works"` arm).
    pub has_unlocated_or_empty: bool,
    /// True when the work currently has (or previously had) zero creators for the
    /// provider's creator role, so it also participates in the `OptionalLevel`
    /// `GroupValue::Missing` direct-under-provider arm.
    pub include_unowned: bool,
    /// Effective calendar year group key for `YearFlat` layouts.
    pub year: Option<DateGroupKey>,
    /// When true, the top-group inside `provider` could not be narrowed locally
    /// while `provider` itself is proven, so the entire `provider` subtree is
    /// marked dirty without disturbing other providers.
    pub provider_subtree_fallback: bool,
}

/// Scoped incremental refresh targets for a `native` view.
#[derive(Clone, Debug, PartialEq)]
pub struct NativePartitionedRefresh {
    pub direction: crate::library::ItemSortDirection,
    /// Affected provider-level entries directly under the `native` boundary root.
    pub root_entries: Vec<ViewEntry>,
    /// Ancestor directories to re-list without recompiling untouched child
    /// subtrees (always includes the boundary root and each affected `provider_dir`).
    pub dirty_directories: Vec<DirectoryKey>,
    /// Affected creator, collection, channel day, year, location, or Work
    /// subtrees to recompile recursively.
    pub dirty_subtrees: Vec<DirectoryKey>,
}

/// Result of `native` incremental refresh localization.
#[derive(Clone, Debug, PartialEq)]
pub enum NativeRefreshPlan {
    Unchanged,
    Partial(NativePartitionedRefresh),
    /// Old ownership could not be proven (or summary overflowed / definitions
    /// changed); caller must fall back to full recompilation.
    Full,
}

impl ViewPlan {
    /// Recover the group of one installed native file from its parent key.
    /// The caller must supply every occurrence of the same representation.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn native_ownership_from_parent(
        &self,
        work_id: &str,
        parent: &DirectoryKey,
    ) -> Option<NativeWorkOwnership> {
        use presets::NativeViewLayout::{
            ChannelDateFlat, CreatorFlat, CreatorMediaHybrid, CreatorWorks, FlatWorks, SourceTree,
            YearFlat,
        };
        self.validate_descendant(&self.root, parent).ok()?;
        let mut groups = parent.groups.iter().map(|group| &group.value);
        let provider = match (groups.next()?, groups.next()?) {
            (GroupValue::Branch { id: arm }, GroupValue::Branch { id }) if arm == "registered" => {
                provider_layout(self, Some(id))?;
                Some(id.clone())
            }
            (
                GroupValue::Branch { id: arm },
                GroupValue::Scalar {
                    value: crate::library::ItemScalar::String(id),
                },
            ) if arm == "unregistered" && provider_layout(self, Some(id)).is_none() => {
                Some(id.clone())
            }
            (GroupValue::Branch { id: arm }, GroupValue::Missing) if arm == "unregistered" => None,
            _ => return None,
        };
        let mut owner = NativeWorkOwnership {
            work_id: work_id.into(),
            provider,
            ..Default::default()
        };
        match provider_layout(self, owner.provider.as_deref()) {
            Some(CreatorWorks | CreatorMediaHybrid | CreatorFlat) => match groups.next() {
                Some(GroupValue::Item { id }) => {
                    owner.creator_ids.insert(id.clone());
                }
                None | Some(GroupValue::Missing) => owner.include_unowned = true,
                _ => owner.provider_subtree_fallback = true,
            },
            Some(ChannelDateFlat) => match (groups.next(), groups.next()) {
                (Some(GroupValue::Branch { id: arm }), Some(GroupValue::Item { id }))
                    if arm == "collections" =>
                {
                    owner.collection_ids.insert(id.clone());
                }
                (Some(GroupValue::Branch { id: arm }), Some(GroupValue::Item { id }))
                    if arm == "creators" =>
                {
                    owner.creator_ids.insert(id.clone());
                }
                _ => owner.provider_subtree_fallback = true,
            },
            Some(YearFlat) => match groups.next() {
                Some(GroupValue::Date { key }) => owner.year = Some(*key),
                _ => owner.provider_subtree_fallback = true,
            },
            // Locations are per artifact, not per Work. One representation
            // cannot prove which other top directories the Work occupied.
            Some(SourceTree) => owner.provider_subtree_fallback = true,
            Some(FlatWorks) | None => {}
        }
        Some(owner)
    }

    /// Union previous-generation and new-snapshot `Work` ownership to produce
    /// exact ancestor `dirty_directories` (always covering `root` and every
    /// affected `provider_dir`) and scoped `dirty_subtrees` (`creator` /
    /// `top_group` / `work`).
    pub fn native_partitions_from_ownership(
        &self,
        old_ownership: &[NativeWorkOwnership],
        new_ownership: &[NativeWorkOwnership],
    ) -> Option<NativePartitionedRefresh> {
        self.native_partitions_with_days(old_ownership, new_ownership, &BTreeMap::new())
    }

    fn native_partitions_with_days(
        &self,
        old_ownership: &[NativeWorkOwnership],
        new_ownership: &[NativeWorkOwnership],
        channel_days_by_work: &BTreeMap<String, DateGroupKey>,
    ) -> Option<NativePartitionedRefresh> {
        if !self.has_partitioned_native(&self.root) {
            return None;
        }
        let root_node = &self.definition.tree;
        let Operation::Branch {
            branches: root_arms,
            directories: false,
        } = &root_node.operation
        else {
            return None;
        };
        let registered_arm = root_arms.iter().find(|b| b.id == "registered")?;
        let unregistered_arm = root_arms.iter().find(|b| b.id == "unregistered")?;
        let Operation::Branch {
            branches: provider_branches,
            directories: true,
        } = &registered_arm.next.operation
        else {
            return None;
        };
        let Operation::Group {
            direction,
            next: unknown_next,
            ..
        } = &unregistered_arm.next.operation
        else {
            return None;
        };

        let reg_parent = plan::child_key(
            &self.root,
            root_node,
            GroupValue::Branch {
                id: registered_arm.id.clone(),
            },
            &registered_arm.next,
        );
        let unreg_parent = plan::child_key(
            &self.root,
            root_node,
            GroupValue::Branch {
                id: unregistered_arm.id.clone(),
            },
            &unregistered_arm.next,
        );

        let mut root_entries = BTreeMap::<(String, String), ViewEntry>::new();
        let mut dirty_directories = BTreeMap::<String, DirectoryKey>::new();
        let mut dirty_subtrees = BTreeMap::<String, DirectoryKey>::new();
        let mut channel_days = Vec::new();

        let insert_dir =
            |map: &mut BTreeMap<String, DirectoryKey>, key: DirectoryKey| -> Option<()> {
                let encoded = serde_json::to_string(&key).ok()?;
                map.entry(encoded).or_insert(key);
                Some(())
            };

        insert_dir(&mut dirty_directories, self.root.clone())?;

        for owner in old_ownership.iter().chain(new_ownership.iter()) {
            if let Some(provider_id) = owner.provider.as_deref()
                && let Some(branch) = provider_branches.iter().find(|b| b.id == provider_id)
            {
                let label = date_layout::clean_directory_component(&branch.label).ok()?;
                let provider_dir = plan::child_key(
                    &reg_parent,
                    &registered_arm.next,
                    GroupValue::Branch {
                        id: branch.id.clone(),
                    },
                    &branch.next,
                );
                let dir_id = serde_json::to_string(&provider_dir).ok()?;
                root_entries
                    .entry((label.clone(), dir_id))
                    .or_insert_with(|| ViewEntry {
                        identity: EntryIdentity::Directory {
                            key: provider_dir.clone(),
                        },
                        target: ViewTarget::Directory {
                            key: provider_dir.clone(),
                        },
                        name: label,
                        field_used: None,
                        date_family: None,
                        mtime_ns: None,
                    });
                insert_dir(&mut dirty_directories, provider_dir.clone())?;

                if owner.provider_subtree_fallback {
                    insert_dir(&mut dirty_subtrees, provider_dir)?;
                    continue;
                }

                mark_registered_provider_subtrees(
                    &provider_dir,
                    &branch.next,
                    owner,
                    channel_days_by_work.get(&owner.work_id).copied(),
                    &mut channel_days,
                    &mut dirty_subtrees,
                )?;
            } else {
                let (value, label) = match owner.provider.as_deref() {
                    Some(id) => (
                        GroupValue::Scalar {
                            value: crate::library::ItemScalar::String(id.to_owned()),
                        },
                        date_layout::clean_directory_component(id).ok()?,
                    ),
                    None => (GroupValue::Missing, "unknown".to_owned()),
                };
                let provider_dir =
                    plan::child_key(&unreg_parent, &unregistered_arm.next, value, unknown_next);
                let dir_id = serde_json::to_string(&provider_dir).ok()?;
                root_entries
                    .entry((label.clone(), dir_id))
                    .or_insert_with(|| ViewEntry {
                        identity: EntryIdentity::Directory {
                            key: provider_dir.clone(),
                        },
                        target: ViewTarget::Directory {
                            key: provider_dir.clone(),
                        },
                        name: label,
                        field_used: None,
                        date_family: None,
                        mtime_ns: None,
                    });
                insert_dir(&mut dirty_directories, provider_dir.clone())?;

                if owner.provider_subtree_fallback || owner.work_id.is_empty() {
                    insert_dir(&mut dirty_subtrees, provider_dir)?;
                } else if let Operation::Members {
                    open: MemberOpen::Directory { next: files_node },
                    ..
                } = &unknown_next.operation
                {
                    let work_dir = plan::child_key(
                        &provider_dir,
                        unknown_next,
                        GroupValue::Item {
                            id: owner.work_id.clone(),
                        },
                        files_node,
                    );
                    insert_dir(&mut dirty_subtrees, work_dir)?;
                } else {
                    insert_dir(&mut dirty_subtrees, provider_dir)?;
                }
            }
        }

        // An existing Work or an unproven date can dirty the same channel
        // (or its entire provider). Apply those broader scopes first, regardless
        // of Work ID order.
        for pending in channel_days {
            let channel_key = serde_json::to_string(&pending.channel).ok()?;
            if !dirty_subtrees.contains_key(&pending.provider_key)
                && !dirty_subtrees.contains_key(&channel_key)
            {
                dirty_directories
                    .entry(channel_key)
                    .or_insert(pending.channel);
                insert_dir(&mut dirty_subtrees, pending.day)?;
            }
        }

        Some(NativePartitionedRefresh {
            direction: *direction,
            root_entries: root_entries.into_values().collect(),
            dirty_directories: dirty_directories.into_values().collect(),
            dirty_subtrees: dirty_subtrees.into_values().collect(),
        })
    }
}

struct ChannelDay {
    provider_key: String,
    channel: DirectoryKey,
    day: DirectoryKey,
}

fn mark_registered_provider_subtrees(
    provider_dir: &DirectoryKey,
    provider_node: &Node,
    owner: &NativeWorkOwnership,
    work_day: Option<DateGroupKey>,
    channel_days: &mut Vec<ChannelDay>,
    dirty_subtrees: &mut BTreeMap<String, DirectoryKey>,
) -> Option<()> {
    let mut push_subtree = |key: DirectoryKey| -> Option<()> {
        let encoded = serde_json::to_string(&key).ok()?;
        dirty_subtrees.entry(encoded).or_insert(key);
        Some(())
    };

    match &provider_node.operation {
        // CreatorWorks, CreatorMediaHybrid, CreatorFlat
        Operation::OptionalLevel { next: opt_next, .. } => {
            for creator_id in &owner.creator_ids {
                let creator_dir = plan::child_key(
                    provider_dir,
                    provider_node,
                    GroupValue::Item {
                        id: creator_id.clone(),
                    },
                    opt_next,
                );
                push_subtree(creator_dir)?;
            }
            if (owner.creator_ids.is_empty() || owner.include_unowned) && !owner.work_id.is_empty()
            {
                let missing_virtual =
                    plan::child_key(provider_dir, provider_node, GroupValue::Missing, opt_next);
                match &opt_next.operation {
                    Operation::Members {
                        open: MemberOpen::Directory { next: files_node },
                        ..
                    } => {
                        let work_dir = plan::child_key(
                            &missing_virtual,
                            opt_next,
                            GroupValue::Item {
                                id: owner.work_id.clone(),
                            },
                            files_node,
                        );
                        push_subtree(work_dir)?;
                    }
                    Operation::Branch {
                        branches: hybrid_arms,
                        directories: false,
                    } => {
                        for arm in hybrid_arms {
                            let arm_virtual = plan::child_key(
                                &missing_virtual,
                                opt_next,
                                GroupValue::Branch { id: arm.id.clone() },
                                &arm.next,
                            );
                            match &arm.next.operation {
                                Operation::Members {
                                    open: MemberOpen::Directory { next: files_node },
                                    ..
                                } => {
                                    let work_dir = plan::child_key(
                                        &arm_virtual,
                                        &arm.next,
                                        GroupValue::Item {
                                            id: owner.work_id.clone(),
                                        },
                                        files_node,
                                    );
                                    push_subtree(work_dir)?;
                                }
                                Operation::Branch {
                                    branches: dir_branches,
                                    directories: true,
                                } => {
                                    for dir_branch in dir_branches {
                                        let dir_key = plan::child_key(
                                            &arm_virtual,
                                            &arm.next,
                                            GroupValue::Branch {
                                                id: dir_branch.id.clone(),
                                            },
                                            &dir_branch.next,
                                        );
                                        push_subtree(dir_key)?;
                                    }
                                }
                                Operation::ExpandWork { .. } => {}
                                _ => push_subtree(provider_dir.clone())?,
                            }
                        }
                    }
                    // CreatorFlat renders unowned files directly under `provider_dir`
                    // (which is already marked in `dirty_directories`).
                    Operation::ExpandWork { .. } => {}
                    _ => push_subtree(provider_dir.clone())?,
                }
            }
        }
        // ChannelDateFlat or SourceTree
        Operation::Branch {
            branches,
            directories: false,
        } => {
            if let (Some(col_arm), Some(cr_arm)) = (
                branches.iter().find(|b| b.id == "collections"),
                branches.iter().find(|b| b.id == "creators"),
            ) {
                if owner.include_unowned
                    || (owner.collection_ids.is_empty() && owner.creator_ids.is_empty())
                {
                    // Unowned days live directly under the provider.
                    return push_subtree(provider_dir.clone());
                }
                for (arm, ids) in [
                    (col_arm, &owner.collection_ids),
                    (cr_arm, &owner.creator_ids),
                ] {
                    if ids.is_empty() {
                        continue;
                    }
                    let days = match &arm.next.operation {
                        Operation::Group { next, .. } | Operation::OptionalLevel { next, .. } => {
                            next
                        }
                        _ => return push_subtree(provider_dir.clone()),
                    };
                    let parent = plan::child_key(
                        provider_dir,
                        provider_node,
                        GroupValue::Branch { id: arm.id.clone() },
                        &arm.next,
                    );
                    for id in ids {
                        let channel = plan::child_key(
                            &parent,
                            &arm.next,
                            GroupValue::Item { id: id.clone() },
                            days,
                        );
                        if let Some(key) = work_day
                            && let Operation::Group {
                                key:
                                    Grouping::Calendar {
                                        granularity: DateGranularity::Day,
                                    },
                                direction: crate::library::ItemSortDirection::Desc,
                                next,
                            } = &days.operation
                        {
                            let day =
                                plan::child_key(&channel, days, GroupValue::Date { key }, next);
                            channel_days.push(ChannelDay {
                                provider_key: serde_json::to_string(provider_dir).ok()?,
                                channel,
                                day,
                            });
                        } else {
                            push_subtree(channel)?;
                        }
                    }
                }
            } else if let (Some(loc_arm), Some(works_arm)) = (
                branches.iter().find(|b| b.id == "locations"),
                branches.iter().find(|b| b.id == "works"),
            ) {
                if !owner.location_top_dirs.is_empty() {
                    let loc_parent = plan::child_key(
                        provider_dir,
                        provider_node,
                        GroupValue::Branch {
                            id: loc_arm.id.clone(),
                        },
                        &loc_arm.next,
                    );
                    for top_dir in owner.location_top_dirs.iter().flatten() {
                        let dir_key = plan::child_key(
                            &loc_parent,
                            &loc_arm.next,
                            GroupValue::LocationPath {
                                root_id: None,
                                components: vec![top_dir.clone()],
                            },
                            &loc_arm.next,
                        );
                        push_subtree(dir_key)?;
                    }
                }
                if owner.has_unlocated_or_empty && !owner.work_id.is_empty() {
                    if let Operation::Members {
                        open: MemberOpen::Directory { next: files_node },
                        ..
                    } = &works_arm.next.operation
                    {
                        let works_parent = plan::child_key(
                            provider_dir,
                            provider_node,
                            GroupValue::Branch {
                                id: works_arm.id.clone(),
                            },
                            &works_arm.next,
                        );
                        let work_dir = plan::child_key(
                            &works_parent,
                            &works_arm.next,
                            GroupValue::Item {
                                id: owner.work_id.clone(),
                            },
                            files_node,
                        );
                        push_subtree(work_dir)?;
                    } else {
                        push_subtree(provider_dir.clone())?;
                    }
                }
            } else {
                push_subtree(provider_dir.clone())?;
            }
        }
        // YearFlat
        Operation::Group {
            key:
                Grouping::Calendar {
                    granularity: DateGranularity::Year,
                },
            next: files_node,
            ..
        } => {
            if let Some(year_key) = owner.year {
                let year_dir = plan::child_key(
                    provider_dir,
                    provider_node,
                    GroupValue::Date { key: year_key },
                    files_node,
                );
                push_subtree(year_dir)?;
            } else {
                push_subtree(provider_dir.clone())?;
            }
        }
        // FlatWorks
        Operation::Members {
            open: MemberOpen::Directory { next: files_node },
            ..
        } => {
            if !owner.work_id.is_empty() {
                let work_dir = plan::child_key(
                    provider_dir,
                    provider_node,
                    GroupValue::Item {
                        id: owner.work_id.clone(),
                    },
                    files_node,
                );
                push_subtree(work_dir)?;
            } else {
                push_subtree(provider_dir.clone())?;
            }
        }
        _ => push_subtree(provider_dir.clone())?,
    }
    Some(())
}

/// Extract the top-level directory component from a normalized relative source path
/// (`None` when the file sits directly at the root with a single component).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn top_location_component(rel_path: &str) -> Option<String> {
    let trimmed = rel_path.trim().trim_start_matches('/');
    let (first, rest) = trimmed.split_once('/')?;
    if first.is_empty() || rest.is_empty() || matches!(first, "." | "..") {
        return None;
    }
    Some(first.to_owned())
}

#[cfg(not(target_arch = "wasm32"))]
fn provider_layout(plan: &ViewPlan, provider: Option<&str>) -> Option<presets::NativeViewLayout> {
    match provider {
        Some("local") => Some(presets::NativeViewLayout::SourceTree),
        Some(id) => plan
            .definition
            .providers
            .iter()
            .find(|spec| spec.id == id)
            .map(|spec| spec.layout),
        None => None,
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn date_property_changed(summary: &ItemChangeSummary) -> bool {
    [
        TimeField::Published,
        TimeField::ContentCreated,
        TimeField::FirstImport,
        TimeField::FilesystemBirth,
        TimeField::FilesystemMtime,
    ]
    .iter()
    .any(|field| {
        summary.properties.contains(field.property())
            || summary.properties.contains(field.civil_property())
    })
}

/// Read the current `NativeWorkOwnership` of a set of `Work` IDs at a pinned
/// snapshot version.
#[cfg(not(target_arch = "wasm32"))]
pub async fn read_native_work_ownership(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    work_ids: &[String],
) -> ItemResult<Option<Vec<NativeWorkOwnership>>> {
    let tx = store.item_query_snapshot().await?;
    let opts = OwnershipReadOptions::default();
    let result = read_works_ownership_in_tx(&tx, space, version, plan, work_ids, &opts).await;
    tx.rollback().await?;
    Ok(result?.map(|snapshot| snapshot.owners))
}

/// Localize a `native` view refresh from one `ItemChangeSummary` at the exact
/// pinned `version`, unioning optional caller-provided `old_ownership` with
/// retained and current ownership. Falls back to `NativeRefreshPlan::Full` ONLY
/// when old ownership cannot be proven or summary bounds overflow.
#[cfg(not(target_arch = "wasm32"))]
pub async fn localize_native_refresh(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    summary: &ItemChangeSummary,
    old_ownership: Option<&[NativeWorkOwnership]>,
) -> ItemResult<NativeRefreshPlan> {
    if !plan.has_partitioned_native(root) {
        return Ok(NativeRefreshPlan::Full);
    }
    if summary.definitions_changed
        || summary.items_overflow
        || summary.edges_overflow
        || summary.sets_overflow
    {
        return Ok(NativeRefreshPlan::Full);
    }

    // Fast path: pure metadata writes and `trove:work_body` lifecycle/edge changes
    // outside the view's footprint (e.g. `trove:ext`, `trove:summary`,
    // `trove:body_format`, `trove:user_note`, `trove:rating100`,
    // `trove:locked_fields`, `trove:has_body`) never affect `native`.
    let Ok(footprint) = ViewFootprint::of(plan, root) else {
        return Ok(NativeRefreshPlan::Full);
    };
    let mut relevant_types = footprint.types.clone();
    relevant_types.extend([
        WORK_TYPE.to_owned(),
        ARTIFACT_TYPE.to_owned(),
        AUTHOR_TYPE.to_owned(),
        COLLECTION_TYPE.to_owned(),
        SOURCE_LOCATION_TYPE.to_owned(),
        crate::library::catalog::FILE_TYPE.to_owned(),
    ]);
    let relevant_membership = !summary.membership_item_ids.is_empty()
        && (summary.untyped_membership
            || !summary.membership_types.is_disjoint(&relevant_types)
            || !summary.membership_item_ids.is_disjoint(&footprint.item_ids));
    let relevant_titles = !summary.title_item_ids.is_empty()
        && (summary.untyped_titles
            || !summary.title_types.is_disjoint(&relevant_types)
            || !summary.title_item_ids.is_disjoint(&footprint.item_ids));
    let touches_footprint = !summary.relations.is_disjoint(&footprint.relations)
        || relevant_membership
        || relevant_titles
        || (footprint.reads_files && summary.files_changed)
        || !summary.properties.is_disjoint(&footprint.properties);
    if !touches_footprint && old_ownership.is_none_or(|o| o.is_empty()) {
        return Ok(NativeRefreshPlan::Unchanged);
    }

    // Reparenting an existing `authored` or `in_collection` edge in place (for
    // example `MoveEdge` moving a Work from creator A to B) overwrites prior
    // ownership in place; without caller-supplied `old_ownership`, fail closed
    // to `Full` so the previous creator/collection subtree is never left stale.
    // Same-parent edits/unlinks retain the tombstone edge and stay partial.
    if summary.existing_edges_changed
        && summary.edge_reparented
        && (summary.relations.contains(AUTHORED_RELATION)
            || summary.relations.contains(IN_COLLECTION_RELATION))
        && old_ownership.is_none()
    {
        return Ok(NativeRefreshPlan::Full);
    }

    let tx = store.item_query_snapshot().await?;
    let result = localize_native_in_tx(&tx, space, version, plan, summary, old_ownership).await;
    tx.rollback().await?;
    result
}

#[cfg(not(target_arch = "wasm32"))]
async fn localize_native_in_tx(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    summary: &ItemChangeSummary,
    old_ownership: Option<&[NativeWorkOwnership]>,
) -> ItemResult<NativeRefreshPlan> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }

    let mut candidate_works = BTreeSet::<String>::new();
    let mut candidate_artifacts = BTreeSet::<String>::new();
    let mut candidate_authors = BTreeSet::<String>::new();
    let mut candidate_collections = BTreeSet::<String>::new();
    let mut candidate_locations = BTreeSet::<String>::new();
    let mut candidate_files = BTreeSet::<String>::new();

    let mut old_work_ids = BTreeSet::<String>::new();
    if let Some(old) = old_ownership {
        for item in old {
            if !item.work_id.is_empty() {
                candidate_works.insert(item.work_id.clone());
                old_work_ids.insert(item.work_id.clone());
            }
        }
    }

    // Inspect all touched items and edge endpoints to resolve every affected Work.
    let mut inspect_ids = summary.touched_item_ids.clone();
    inspect_ids.extend(summary.membership_item_ids.iter().cloned());
    inspect_ids.extend(summary.edge_endpoint_ids.iter().cloned());
    inspect_ids.extend(summary.file_item_ids.iter().cloned());
    if inspect_ids.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(NativeRefreshPlan::Full);
    }

    let work_membership_changed = summary.membership_types.contains(WORK_TYPE);
    let work_type_removed = if summary.removed_membership_types_unknown {
        work_membership_changed
    } else {
        summary.removed_membership_types.contains(WORK_TYPE)
    };
    let artifact_membership_changed = summary.membership_types.contains(ARTIFACT_TYPE);
    let author_membership_changed = summary.membership_types.contains(AUTHOR_TYPE);
    let collection_membership_changed = summary.membership_types.contains(COLLECTION_TYPE);
    let location_membership_changed = summary.membership_types.contains(SOURCE_LOCATION_TYPE);
    let source_changed = summary.properties.contains(SOURCE_PROVIDER);
    let owner_reparented = summary.existing_edges_changed
        && summary.edge_reparented
        && (summary.relations.contains(AUTHORED_RELATION)
            || summary.relations.contains(IN_COLLECTION_RELATION));

    for id in inspect_ids {
        let Some(item) = publication_item(tx, space, &id).await? else {
            return Ok(NativeRefreshPlan::Full);
        };
        let types = &item.summary.types;
        let existing_touched =
            summary.touched_item_ids.contains(&id) && !summary.created_item_ids.contains(&id);
        let existing_membership_changed =
            summary.membership_item_ids.contains(&id) && !summary.created_item_ids.contains(&id);

        if types.iter().any(|t| t == WORK_TYPE) {
            // Editing `trove:source_provider` on an existing `trove:work`
            // overwrites its prior provider bucket via LWW; without caller
            // `old_ownership`, fail closed to `Full`. Promoting an existing
            // non-work item (e.g. a staged raw file promoted to `trove:file`
            // during 2-phase subscription ingest) in the same commit as a
            // newly created `trove:work` stays partial.
            if ((existing_touched && source_changed)
                || (owner_reparented
                    && summary.edge_endpoint_ids.contains(&id)
                    && !summary.created_item_ids.contains(&id)))
                && !old_work_ids.contains(&id)
            {
                return Ok(NativeRefreshPlan::Full);
            }
            candidate_works.insert(id.clone());
        } else if existing_membership_changed && work_type_removed {
            // A pre-existing item may have dropped `trove:work`; if caller-supplied
            // prior ownership covers it, its old buckets will be invalidated below,
            // otherwise fail closed to Full so it is never left visible.
            if !old_work_ids.contains(&id) {
                return Ok(NativeRefreshPlan::Full);
            }
        }
        if types.iter().any(|t| t == ARTIFACT_TYPE)
            || (existing_membership_changed && artifact_membership_changed)
        {
            candidate_artifacts.insert(id.clone());
        }
        // Only expand an Author's or Collection's existing works when that
        // Author/Collection itself changed title or relevant membership/lifecycle.
        // Merely appearing as an edge endpoint (e.g. adding `author --authored-->
        // new_work` or `collection --in_collection--> new_work`) already places
        // the affected Work in `candidate_works` and must not traverse all other
        // works of that Author/Collection.
        let author_self_mutated = summary.title_item_ids.contains(&id)
            || (existing_membership_changed
                && (summary.lifecycle_membership || author_membership_changed));
        if author_self_mutated
            && (types.iter().any(|t| t == AUTHOR_TYPE)
                || (existing_membership_changed && author_membership_changed))
        {
            candidate_authors.insert(id.clone());
        }
        let collection_self_mutated = summary.title_item_ids.contains(&id)
            || (existing_membership_changed
                && (summary.lifecycle_membership || collection_membership_changed));
        if collection_self_mutated
            && (types.iter().any(|t| t == COLLECTION_TYPE)
                || (existing_membership_changed && collection_membership_changed))
        {
            candidate_collections.insert(id.clone());
        }
        if types.iter().any(|t| t == SOURCE_LOCATION_TYPE)
            || (existing_membership_changed && location_membership_changed)
        {
            candidate_locations.insert(id.clone());
        }
        if item.summary.kind == weft_core::items::ItemContentKind::File {
            candidate_files.insert(id);
        }
    }

    let mut edges_read = 0usize;
    // File -> Artifact (incoming representation)
    for file_id in candidate_files {
        let Some(parents) =
            collect_edge_parents(tx, space, &file_id, ARTIFACT_FILE_RELATION, &mut edges_read)
                .await?
        else {
            return Ok(NativeRefreshPlan::Full);
        };
        candidate_artifacts.extend(parents);
    }
    // SourceLocation -> Artifact (incoming located_at)
    for loc_id in candidate_locations {
        let Some(parents) =
            collect_edge_parents(tx, space, &loc_id, LOCATED_AT_RELATION, &mut edges_read).await?
        else {
            return Ok(NativeRefreshPlan::Full);
        };
        candidate_artifacts.extend(parents);
    }
    let year_edge_or_artifact_changed =
        summary.relations.contains(WORK_ARTIFACT_RELATION) || !candidate_artifacts.is_empty();
    // Artifact -> Work (incoming work_artifact)
    for art_id in candidate_artifacts {
        let Some(parents) =
            collect_edge_parents(tx, space, &art_id, WORK_ARTIFACT_RELATION, &mut edges_read)
                .await?
        else {
            return Ok(NativeRefreshPlan::Full);
        };
        candidate_works.extend(parents);
    }
    let has_candidate_authors = !candidate_authors.is_empty();
    // Author -> Work (outgoing authored; covers creator rename!)
    for author_id in candidate_authors {
        let Some(children) =
            collect_edge_children(tx, space, &author_id, AUTHORED_RELATION, &mut edges_read)
                .await?
        else {
            return Ok(NativeRefreshPlan::Full);
        };
        candidate_works.extend(children);
    }
    let has_candidate_collections = !candidate_collections.is_empty();
    // Collection -> Work (outgoing in_collection; covers collection rename!)
    for col_id in candidate_collections {
        let Some(children) =
            collect_edge_children(tx, space, &col_id, IN_COLLECTION_RELATION, &mut edges_read)
                .await?
        else {
            return Ok(NativeRefreshPlan::Full);
        };
        candidate_works.extend(children);
    }

    if candidate_works.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(NativeRefreshPlan::Full);
    }
    if candidate_works.is_empty() && old_ownership.is_none_or(|o| o.is_empty()) {
        return Ok(NativeRefreshPlan::Unchanged);
    }

    let existing_rel_path_edited = summary.properties.contains(SOURCE_REL_PATH)
        && !summary
            .touched_item_ids
            .is_subset(&summary.created_item_ids);
    let existing_date_edited = date_property_changed(summary)
        && !summary
            .touched_item_ids
            .is_subset(&summary.created_item_ids);
    let unit_date_edited = [TimeField::Published, TimeField::ContentCreated]
        .iter()
        .any(|field| {
            summary.properties.contains(field.property())
                || summary.properties.contains(field.civil_property())
        });
    let include_all_authored_roles = (summary.existing_edges_changed
        && summary.relations.contains(AUTHORED_RELATION))
        || summary.properties.contains(ROLE_PROPERTY);
    let authored_may_have_gained_owner = summary.relations.contains(AUTHORED_RELATION)
        || summary.properties.contains(ROLE_PROPERTY)
        || author_membership_changed
        || (summary.lifecycle_membership && has_candidate_authors);
    let collection_may_have_gained_owner = summary.relations.contains(IN_COLLECTION_RELATION)
        || collection_membership_changed
        || (summary.lifecycle_membership && has_candidate_collections);

    let opts = OwnershipReadOptions {
        include_retained_edges: true,
        include_all_authored_roles,
        authored_may_have_gained_owner,
        collection_may_have_gained_owner,
        fallback_source_tree_top_group: existing_rel_path_edited,
        existing_date_edited,
        unit_date_edited,
        year_edge_or_artifact_changed,
        created_work_ids: summary.created_item_ids.clone(),
        old_owned_works: old_work_ids,
    };

    let work_vec: Vec<String> = candidate_works.into_iter().collect();
    let Some(mut new_ownership) =
        read_works_ownership_in_tx(tx, space, version, plan, &work_vec, &opts).await?
    else {
        return Ok(NativeRefreshPlan::Full);
    };

    let old_slice = old_ownership.unwrap_or(&[]);
    if old_slice.is_empty()
        && let Some(days) = Box::pin(stable_channel_days(
            tx,
            space,
            plan,
            summary,
            &new_ownership.owners,
        ))
        .await?
    {
        // Commit only a complete proof. A stable collection excludes the
        // creator branch on both sides of the refresh.
        for owner in &mut new_ownership.owners {
            if !owner.collection_ids.is_empty() {
                owner.creator_ids.clear();
            }
        }
        new_ownership.channel_days_by_work.extend(days);
    }
    let Some(partitions) = plan.native_partitions_with_days(
        old_slice,
        &new_ownership.owners,
        &new_ownership.channel_days_by_work,
    ) else {
        return Ok(NativeRefreshPlan::Full);
    };
    if partitions.root_entries.is_empty() {
        return Ok(NativeRefreshPlan::Unchanged);
    }
    Ok(NativeRefreshPlan::Partial(partitions))
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
struct OwnershipReadOptions {
    include_retained_edges: bool,
    include_all_authored_roles: bool,
    authored_may_have_gained_owner: bool,
    collection_may_have_gained_owner: bool,
    fallback_source_tree_top_group: bool,
    existing_date_edited: bool,
    unit_date_edited: bool,
    year_edge_or_artifact_changed: bool,
    created_work_ids: BTreeSet<String>,
    old_owned_works: BTreeSet<String>,
}

// Keep the day proof local to this summary. A saved or caller-supplied
// ownership record can never authorize a day-only refresh.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
struct OwnershipSnapshot {
    owners: Vec<NativeWorkOwnership>,
    channel_days_by_work: BTreeMap<String, DateGroupKey>,
}

#[cfg(not(target_arch = "wasm32"))]
async fn read_works_ownership_in_tx(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    work_ids: &[String],
    opts: &OwnershipReadOptions,
) -> ItemResult<Option<OwnershipSnapshot>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    let mut out = OwnershipSnapshot {
        owners: Vec::with_capacity(work_ids.len()),
        ..Default::default()
    };
    let mut edges_read = 0usize;

    for work_id in work_ids {
        let Some(item) = publication_item(tx, space, work_id).await? else {
            return Ok(None);
        };
        if !item.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            continue;
        }
        let provider = match item.properties.get(SOURCE_PROVIDER) {
            Some(serde_json::Value::String(value)) => Some(value.clone()),
            Some(_) => return Ok(None),
            None => None,
        };
        let layout = provider_layout(plan, provider.as_deref());
        let role = presets::creator_role_for(provider.as_deref(), &plan.definition.providers);
        // Once the old groups are known, only live edges belong to the
        // destination. A tombstoned creator might also own unrelated Works
        // at the new provider.
        let retain = opts.include_retained_edges && !opts.old_owned_works.contains(work_id);
        let all_roles = retain && opts.include_all_authored_roles;

        let mut owner = NativeWorkOwnership {
            work_id: work_id.clone(),
            provider: provider.clone(),
            ..Default::default()
        };

        match layout {
            Some(
                presets::NativeViewLayout::CreatorWorks
                | presets::NativeViewLayout::CreatorMediaHybrid
                | presets::NativeViewLayout::CreatorFlat,
            ) => {
                let Some(edges) =
                    collect_incoming_edges(tx, space, work_id, AUTHORED_RELATION, &mut edges_read)
                        .await?
                else {
                    return Ok(None);
                };
                let mut has_live_creator = false;
                for edge in edges {
                    let edge_role = edge
                        .properties
                        .get(ROLE_PROPERTY)
                        .and_then(serde_json::Value::as_str);
                    let role_matches = edge_role == Some(role);
                    if !role_matches && !all_roles {
                        continue;
                    }
                    let live = edge.alive && edge.visible;
                    if live && role_matches {
                        has_live_creator = true;
                    }
                    if retain || live {
                        owner.creator_ids.insert(edge.parent);
                    }
                }
                let may_have_left_unowned = retain
                    && !opts.created_work_ids.contains(work_id)
                    && opts.authored_may_have_gained_owner;
                if (!has_live_creator && item.summary.alive) || may_have_left_unowned {
                    owner.include_unowned = true;
                }
            }
            Some(presets::NativeViewLayout::ChannelDateFlat) => {
                let Some(col_edges) = collect_incoming_edges(
                    tx,
                    space,
                    work_id,
                    IN_COLLECTION_RELATION,
                    &mut edges_read,
                )
                .await?
                else {
                    return Ok(None);
                };
                let mut has_live_collection = false;
                for edge in col_edges {
                    let live = edge.alive && edge.visible;
                    if live {
                        has_live_collection = true;
                    }
                    if !retain && !live {
                        continue;
                    }
                    owner.collection_ids.insert(edge.parent);
                }
                let Some(cr_edges) =
                    collect_incoming_edges(tx, space, work_id, AUTHORED_RELATION, &mut edges_read)
                        .await?
                else {
                    return Ok(None);
                };
                let mut has_live_creator = false;
                for edge in cr_edges {
                    let edge_role = edge
                        .properties
                        .get(ROLE_PROPERTY)
                        .and_then(serde_json::Value::as_str);
                    let role_matches = edge_role == Some(role);
                    if !role_matches && !all_roles {
                        continue;
                    }
                    let live = edge.alive && edge.visible;
                    if live && role_matches {
                        has_live_creator = true;
                    }
                    if retain || live {
                        owner.creator_ids.insert(edge.parent);
                    }
                }
                let may_have_left_unowned = retain
                    && !opts.created_work_ids.contains(work_id)
                    && (opts.authored_may_have_gained_owner
                        || opts.collection_may_have_gained_owner);
                if (!has_live_collection && !has_live_creator && item.summary.alive)
                    || may_have_left_unowned
                {
                    owner.include_unowned = true;
                } else if item.summary.alive
                    && opts.created_work_ids.contains(work_id)
                    && !opts.old_owned_works.contains(work_id)
                    && let Some(day) = unit_channel_day(&item.properties, &plan.definition.dates)
                {
                    // The creator arm excludes Works with a live collection.
                    // Only a new Work has no previous arm to invalidate.
                    if has_live_collection {
                        owner.creator_ids.clear();
                    }
                    out.channel_days_by_work.insert(work_id.clone(), day);
                }
            }
            Some(presets::NativeViewLayout::SourceTree) => {
                if retain
                    && opts.fallback_source_tree_top_group
                    && !opts.created_work_ids.contains(work_id)
                {
                    owner.provider_subtree_fallback = true;
                } else {
                    let Some(art_edges) = collect_outgoing_edges(
                        tx,
                        space,
                        work_id,
                        WORK_ARTIFACT_RELATION,
                        &mut edges_read,
                    )
                    .await?
                    else {
                        return Ok(None);
                    };
                    if art_edges.is_empty() {
                        owner.has_unlocated_or_empty = true;
                    }
                    for art_edge in art_edges {
                        if !retain && (!art_edge.alive || !art_edge.visible) {
                            continue;
                        }
                        let Some(loc_edges) = collect_outgoing_edges(
                            tx,
                            space,
                            &art_edge.child,
                            LOCATED_AT_RELATION,
                            &mut edges_read,
                        )
                        .await?
                        else {
                            return Ok(None);
                        };
                        let mut any_live_loc = false;
                        for loc_edge in loc_edges {
                            if !retain && (!loc_edge.alive || !loc_edge.visible) {
                                continue;
                            }
                            if loc_edge.alive && loc_edge.visible {
                                any_live_loc = true;
                            }
                            let Some(loc_item) =
                                publication_item(tx, space, &loc_edge.child).await?
                            else {
                                owner.provider_subtree_fallback = true;
                                break;
                            };
                            if let Some(rel_path) = loc_item
                                .properties
                                .get(SOURCE_REL_PATH)
                                .and_then(serde_json::Value::as_str)
                            {
                                owner
                                    .location_top_dirs
                                    .insert(top_location_component(rel_path));
                            } else {
                                owner.provider_subtree_fallback = true;
                            }
                        }
                        if !any_live_loc {
                            owner.has_unlocated_or_empty = true;
                        }
                    }
                }
            }
            Some(presets::NativeViewLayout::YearFlat) => {
                let Some(tz) = date_layout::resolve_group_tz(&plan.definition.dates.group_tz)
                else {
                    owner.provider_subtree_fallback = true;
                    out.owners.push(owner);
                    continue;
                };
                let unit_year = [TimeField::Published, TimeField::ContentCreated]
                    .into_iter()
                    .find_map(|field| {
                        date_layout::year_key_from_property(&item.properties, field, &tz)
                    });
                let old_year_unknown = retain && !opts.created_work_ids.contains(work_id);
                let year_may_have_shifted = old_year_unknown
                    && (opts.existing_date_edited
                        || (!item.summary.alive && unit_year.is_none())
                        || (opts.year_edge_or_artifact_changed
                            && (unit_year.is_none() || opts.unit_date_edited)));
                if year_may_have_shifted {
                    owner.provider_subtree_fallback = true;
                } else {
                    owner.year =
                        resolve_native_year_key(tx, space, &item, &tz, &mut edges_read).await?;
                    if owner.year.is_none() {
                        owner.provider_subtree_fallback = true;
                    }
                }
            }
            Some(presets::NativeViewLayout::FlatWorks) | None => {}
        }

        out.owners.push(owner);
    }

    Ok(Some(out))
}

/// Only existing bindings were edited in place. No owner, scalar calendar
/// field, membership or file bytes could have changed in this summary.
#[cfg(not(target_arch = "wasm32"))]
fn is_representation_edit(summary: &ItemChangeSummary, works: usize) -> bool {
    use crate::library::catalog::facts::{DATE_FACTS, PRESENTATION_FACTS, SOURCE_KEY};

    // Bound the extra probes per Work by the existing summary budget:
    // three metadata reads, five edge lookups and four title role checks.
    (1..=MAX_CHANGE_SUMMARY_IDS / 12).contains(&works)
        && summary.existing_edges_changed
        && !summary.edge_reparented
        && summary.added_edges.is_empty()
        && summary.relations.len() == 1
        && summary.relations.contains(ARTIFACT_FILE_RELATION)
        && summary.edge_endpoint_ids.len() == 2 * works
        && !summary.files_changed
        && !summary.lifecycle_membership
        && summary.membership_item_ids.is_empty()
        && summary.created_item_ids.is_empty()
        && summary.touched_item_ids.len() == 2 * works
        && summary.title_item_ids.is_subset(&summary.touched_item_ids)
        && !summary.untyped_titles
        && summary.properties.iter().all(|key| {
            matches!(key.as_str(), DATE_FACTS | PRESENTATION_FACTS | SOURCE_KEY)
                || key == TimeField::BindingImported.property()
        })
}

/// A coalesced summary has sets of IDs, not a pairing between them. Match
/// each touched Work and Artifact to exactly one retained Artifact/File pair.
/// An ambiguous or unrelated change keeps the original channel scope.
#[cfg(not(target_arch = "wasm32"))]
async fn stable_channel_days(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    plan: &ViewPlan,
    summary: &ItemChangeSummary,
    owners: &[NativeWorkOwnership],
) -> ItemResult<Option<BTreeMap<String, DateGroupKey>>> {
    if !is_representation_edit(summary, owners.len())
        || !matches!(&plan.matching.query.predicate, ItemPredicate::Filter { filter }
            if filter.types == [WORK_TYPE] && filter.properties.is_empty())
    {
        return Ok(None);
    }
    let mut touched = summary.touched_item_ids.clone();
    let mut endpoints = summary.edge_endpoint_ids.clone();
    let mut days = BTreeMap::new();
    for owner in owners {
        let Some((day, artifact, file)) = stable_channel_day(tx, space, plan, owner).await? else {
            return Ok(None);
        };
        if !touched.remove(&owner.work_id)
            || !touched.remove(&artifact)
            || !endpoints.remove(&artifact)
            || !endpoints.remove(&file)
            || summary.touched_item_ids.contains(&file)
        {
            return Ok(None);
        }
        days.insert(owner.work_id.clone(), day);
    }
    // The day is rebuilt with all of its siblings, so file-name collisions
    // are resolved again. A title naming another channel is not day-local.
    for item in &summary.title_item_ids {
        for relation in [AUTHORED_RELATION, IN_COLLECTION_RELATION] {
            if !publication_edges_from(tx, space, item, relation, None, 1)
                .await?
                .is_empty()
            {
                return Ok(None);
            }
        }
    }
    Ok(Some(days))
}

/// A same-parent edit to the sole representation can change a file name
/// or its ordering, but cannot vacate a calendar bucket selected by a Work
/// timestamp. Prove this from the entire summary and the retained graph.
/// In particular a filtered Work, a changed arm or an Artifact-derived day
/// must still rebuild the channel, including its old calendar.
#[cfg(not(target_arch = "wasm32"))]
async fn stable_channel_day(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    plan: &ViewPlan,
    owner: &NativeWorkOwnership,
) -> ItemResult<Option<(DateGroupKey, String, String)>> {
    use crate::library::catalog::{CATALOG_TYPE, facts::DISPLAY_UNIT_REF};
    use weft_core::items::{ItemContentKind, ItemSummary};

    let typed = |item: &ItemSummary, role: &str| {
        item.kind == ItemContentKind::Metadata
            && item.alive
            && item.types.iter().any(|ty| ty == role)
            && item.types.iter().all(|ty| ty == role || ty == CATALOG_TYPE)
    };
    if owner.include_unowned
        || (owner.collection_ids.is_empty() && owner.creator_ids.len() != 1)
        || !matches!(
            provider_layout(plan, owner.provider.as_deref()),
            Some(presets::NativeViewLayout::ChannelDateFlat)
        )
    {
        return Ok(None);
    }
    let work = &owner.work_id;
    if !owner.collection_ids.is_empty() {
        // Ownership retains hidden edges and coalesces repeated parents.
        // Require exactly one live assertion before pruning the creator arm.
        let edges = publication_edges_to(tx, space, work, IN_COLLECTION_RELATION, None, 2).await?;
        let [edge] = edges.as_slice() else {
            return Ok(None);
        };
        if !edge.alive
            || !edge.visible
            || owner.collection_ids.len() != 1
            || !owner.collection_ids.contains(&edge.parent)
        {
            return Ok(None);
        }
        let Some(collection) = publication_item(tx, space, &edge.parent).await? else {
            return Ok(None);
        };
        if !typed(&collection.summary, COLLECTION_TYPE) {
            return Ok(None);
        }
    }
    let Some(unit) = publication_item(tx, space, work).await? else {
        return Ok(None);
    };
    if !typed(&unit.summary, WORK_TYPE) {
        return Ok(None);
    }
    let Some(day) = unit_channel_day(&unit.properties, &plan.definition.dates) else {
        return Ok(None);
    };
    let links = publication_edges_from(tx, space, work, WORK_ARTIFACT_RELATION, None, 2).await?;
    let [link] = links.as_slice() else {
        return Ok(None);
    };
    let artifact = &link.child;
    if !link.visible || artifact == work {
        return Ok(None);
    }
    let Some(member) = publication_item(tx, space, artifact).await? else {
        return Ok(None);
    };
    if !typed(&member.summary, ARTIFACT_TYPE) {
        return Ok(None);
    }
    let bindings =
        publication_edges_from(tx, space, artifact, ARTIFACT_FILE_RELATION, None, 2).await?;
    let [binding] = bindings.as_slice() else {
        return Ok(None);
    };
    if !binding.visible
        || binding
            .properties
            .get(DISPLAY_UNIT_REF)
            .is_some_and(|v| v.as_str() != Some(work.as_str()))
    {
        return Ok(None);
    }
    // Refuse shared or ambiguous reverse paths, including retained tombstones.
    for (child, edge) in [(artifact, link), (&binding.child, binding)] {
        let parents = publication_edges_to(tx, space, child, &edge.relation, None, 2).await?;
        if !matches!(parents.as_slice(), [parent] if parent.id == edge.id) {
            return Ok(None);
        }
    }
    Ok(Some((day, artifact.clone(), binding.child.clone())))
}

/// Only the leading Work-owned fields of `native_dates` are independent of
/// branch witnesses. Within each field an instant outranks a civil day.
/// An invalid fact or a required Artifact reduction leaves the channel dirty.
#[cfg(not(target_arch = "wasm32"))]
fn unit_channel_day(
    properties: &crate::library::ItemProperties,
    dates: &DatePolicy,
) -> Option<DateGroupKey> {
    for field in &dates.fields {
        if field.source != DateSourceSelector::Unit {
            return None;
        }
        let [instant] = field.instant_path.as_deref()? else {
            return None;
        };
        let [civil] = field.civil_path.as_deref()? else {
            return None;
        };
        let date = if let Some(ms) = properties.get(instant) {
            jiff::Timestamp::from_millisecond(ms.as_i64()?)
                .ok()?
                .to_zoned(date_layout::resolve_group_tz(&dates.group_tz)?)
                .date()
        } else if let Some(day) = properties.get(civil) {
            jiff::civil::Date::constant(1970, 1, 1)
                .checked_add(jiff::Span::new().try_days(day.as_i64()?).ok()?)
                .ok()?
        } else {
            continue;
        };
        return Some(DateGroupKey::Day {
            year: date.year(),
            month: u8::try_from(date.month()).ok()?,
            day: u8::try_from(date.day()).ok()?,
        });
    }
    None
}

#[cfg(not(target_arch = "wasm32"))]
async fn resolve_native_year_key(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    work: &crate::library::Item,
    tz: &jiff::tz::TimeZone,
    edges_read: &mut usize,
) -> ItemResult<Option<DateGroupKey>> {
    // Follow `presets::native_dates()`: Published > ContentCreated (on Work),
    // then FirstImport > FilesystemBirth > FilesystemMtime (earliest across live Artifacts).
    for field in [TimeField::Published, TimeField::ContentCreated] {
        if let Some(year) = date_layout::year_key_from_property(&work.properties, field, tz) {
            return Ok(Some(year));
        }
    }
    let Some(art_edges) = collect_outgoing_edges(
        tx,
        space,
        &work.summary.id,
        WORK_ARTIFACT_RELATION,
        edges_read,
    )
    .await?
    else {
        return Ok(None);
    };
    let mut art_props = Vec::new();
    for edge in art_edges {
        if !edge.alive || !edge.visible {
            continue;
        }
        if let Some(art) = publication_item(tx, space, &edge.child).await?
            && art.summary.alive
        {
            art_props.push(art.properties);
        }
    }
    for field in [
        TimeField::FirstImport,
        TimeField::FilesystemBirth,
        TimeField::FilesystemMtime,
    ] {
        let mut earliest: Option<DateGroupKey> = None;
        for props in &art_props {
            if let Some(year) = date_layout::year_key_from_property(props, field, tz) {
                earliest = Some(match earliest {
                    None => year,
                    Some(prev) => min_year_key(prev, year),
                });
            }
        }
        if earliest.is_some() {
            return Ok(earliest);
        }
    }
    Ok(Some(DateGroupKey::Unknown))
}

#[cfg(not(target_arch = "wasm32"))]
fn min_year_key(a: DateGroupKey, b: DateGroupKey) -> DateGroupKey {
    match (a, b) {
        (DateGroupKey::Year { year: ya }, DateGroupKey::Year { year: yb }) => {
            DateGroupKey::Year { year: ya.min(yb) }
        }
        (y @ DateGroupKey::Year { .. }, DateGroupKey::Unknown)
        | (DateGroupKey::Unknown, y @ DateGroupKey::Year { .. }) => y,
        _ => a,
    }
}

#[cfg(not(target_arch = "wasm32"))]
async fn collect_incoming_edges(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child: &str,
    relation: &str,
    edges_read: &mut usize,
) -> ItemResult<Option<Vec<crate::library::ItemEdge>>> {
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let remaining = (MAX_CHANGE_SUMMARY_IDS + 1).saturating_sub(*edges_read);
        if remaining == 0 {
            return Ok(None);
        }
        let limit = MAX_ITEM_PAGE.min(remaining as u32);
        let page =
            publication_edges_to(tx, space, child, relation, after.as_deref(), limit).await?;
        *edges_read += page.len();
        if *edges_read > MAX_CHANGE_SUMMARY_IDS {
            return Ok(None);
        }
        let more = page.len() == limit as usize;
        after = page.last().map(|e| e.id.clone());
        out.extend(page);
        if !more {
            break;
        }
    }
    Ok(Some(out))
}

#[cfg(not(target_arch = "wasm32"))]
async fn collect_outgoing_edges(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    edges_read: &mut usize,
) -> ItemResult<Option<Vec<crate::library::ItemEdge>>> {
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let remaining = (MAX_CHANGE_SUMMARY_IDS + 1).saturating_sub(*edges_read);
        if remaining == 0 {
            return Ok(None);
        }
        let limit = MAX_ITEM_PAGE.min(remaining as u32);
        let page =
            publication_edges_from(tx, space, parent, relation, after.as_deref(), limit).await?;
        *edges_read += page.len();
        if *edges_read > MAX_CHANGE_SUMMARY_IDS {
            return Ok(None);
        }
        let more = page.len() == limit as usize;
        after = page.last().map(|e| e.id.clone());
        out.extend(page);
        if !more {
            break;
        }
    }
    Ok(Some(out))
}

#[cfg(not(target_arch = "wasm32"))]
async fn collect_edge_parents(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child: &str,
    relation: &str,
    edges_read: &mut usize,
) -> ItemResult<Option<Vec<String>>> {
    Ok(
        collect_incoming_edges(tx, space, child, relation, edges_read)
            .await?
            .map(|edges| edges.into_iter().map(|e| e.parent).collect()),
    )
}

#[cfg(not(target_arch = "wasm32"))]
async fn collect_edge_children(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    edges_read: &mut usize,
) -> ItemResult<Option<Vec<String>>> {
    Ok(
        collect_outgoing_edges(tx, space, parent, relation, edges_read)
            .await?
            .map(|edges| edges.into_iter().map(|e| e.child).collect()),
    )
}
