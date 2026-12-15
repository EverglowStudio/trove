//! Negative refresh decisions require a complete bounded delta at one exact
//! read version. A failure to prove a subtree stable recompiles it normally.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    catalog::{
        SOURCE_LOCATION_TYPE,
        facts::{SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH, SOURCE_ROOT_ID},
    },
    views::{
        DateGroupKey, GroupValue, ImportDayPartitions, LocationTreeSpec, NativePartitionedRefresh,
        NativeRefreshPlan, ObjectsChangeCandidates, ObjectsRefreshPlan, Operation,
        PartitionedViewRefresh, SimilarMediaPartitionedRefresh, SimilarMediaRefreshPlan,
        SourceTree, ViewFootprint, ViewLookupRequest, localize_native_refresh,
        localize_objects_refresh, localize_objects_refresh_candidates,
        localize_similar_media_refresh, read::HYDRATION_PATHS,
    },
};
use weft_core::service::StorageFuture;
use weft_mount_catalog::DerivedRootAppend;
use weft_storage::{
    Store,
    items::{
        PROPERTY_SCHEMA_TYPE, RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE,
        publication::{publication_edges_from, publication_edges_to, publication_item},
        *,
    },
};

pub(super) mod native;
mod retained;

const MAX_LOCATION_PROBES: usize = 2048;

enum Scope {
    Unchanged,
    Directories(Vec<DirectoryKey>),
    ImportDays(Vec<String>),
    RetainedImportDays(ImportDayPartitions),
    NativePartitioned(NativePartitionedRefresh),
    NativeFull(&'static str),
    SimilarMediaPartitioned(SimilarMediaPartitionedRefresh),
    Full,
}

impl Namespace {
    pub(super) async fn refresh_plan(
        &self,
        current: &DerivedBinding,
        target: &DerivedInputVersion,
        snapshot: Option<&PinnedViewReader<'_>>,
    ) -> CatalogResult<DerivedRefresh> {
        let _activity = self.begin_derived_activity();
        let _fg_guard = if snapshot.is_none()
            && view_refresh_priority(&current.plan) == pacing::ViewRefreshPriority::Foreground
        {
            self.pacer.as_ref().map(|pacer| pacer.enter_foreground())
        } else {
            None
        };
        let result = async {
            let refresh = Box::pin(self.refresh_plan_inner(
                current,
                target,
                snapshot.map(|pinned| pinned.reads.items()),
            ))
            .await?;
            if let Some(pinned) = snapshot {
                let ancestors =
                    Box::pin(native::ancestors(&pinned.reads, current, target, &refresh)).await?;
                *pinned.native.lock().map_err(|_| CatalogError::Conflict)? =
                    ancestors.map(Arc::new);
            }
            Ok(refresh)
        }
        .await;
        if let Err(error) = &result {
            self.record_failure(
                "plan_refresh",
                Some(current.generation_id.clone()),
                plan_view_id(&current.plan),
                Some(&current.plan),
                error,
            );
        }
        result
    }

    async fn refresh_plan_inner(
        &self,
        current: &DerivedBinding,
        target: &DerivedInputVersion,
        snapshot: Option<&ItemReadSnapshot>,
    ) -> CatalogResult<DerivedRefresh> {
        let plan = decode_plan(&current.plan)?;
        let root: DirectoryKey = decode(&current.plan.root.key, MAX_DERIVED_KEY_BYTES)?;
        let key = target.space.clone();
        let expected = target.version.clone();
        let from = current.input.version.clone();
        let footprint = Arc::new(ViewFootprint::of(&plan, &root).map_err(catalog_error)?);
        let paths = if from != expected && plan.is_partitioned(&root) {
            Box::pin(self.partitioned_changes(&plan, &root, footprint, target, snapshot, current))
                .await?
        } else if from != expected
            && let Some(tree) = location_tree_spec(&plan, &root, &footprint)
        {
            if Box::pin(self.location_tree_unchanged(
                tree,
                Arc::clone(&footprint),
                target,
                snapshot,
                from,
            ))
            .await?
            {
                Some((Vec::new(), Vec::new(), None))
            } else {
                None
            }
        } else if from != expected && plan.objects_view_spec(&root).is_some() {
            Box::pin(self.objects_changes(&plan, &root, target, snapshot, from)).await?
        } else if from != expected {
            Box::pin(self.non_partitioned_changes(&plan, &root, footprint, target, snapshot, from))
                .await?
        } else {
            let scope = self
                .read_refresh(snapshot, move |store| {
                    Box::pin(async move {
                        match store.item_change_summary(&key, &from, &expected).await? {
                            ItemChangeDelta::Unchanged => Ok(Scope::Unchanged),
                            _ => Ok(Scope::Full),
                        }
                    })
                })
                .await?;
            match scope {
                Scope::Unchanged => Some((Vec::new(), Vec::new(), None)),
                _ => None,
            }
        };
        let Some((keys, subtrees, root_append)) = paths else {
            let prepared = self.prepare_view(&current.plan, target, snapshot).await?;
            if let Some(pacer) = &self.pacer {
                pacer.record_refresh(&current.plan.digest, target.version.change_head);
            }
            return Ok(DerivedRefresh::Full(prepared));
        };
        if keys.is_empty() && subtrees.is_empty() {
            let rebound = plan
                .with_input_version(&target.space, &target.version)
                .map_err(catalog_error)?;
            return Ok(DerivedRefresh::Unchanged(saved_plan(&rebound, &root)?));
        }

        let mut keys = keys
            .into_iter()
            .map(|key| encode(&key, MAX_DERIVED_KEY_BYTES))
            .collect::<CatalogResult<BTreeSet<_>>>()?;
        let dirty_subtrees = subtrees
            .into_iter()
            .map(|key| encode(&key, MAX_DERIVED_KEY_BYTES))
            .collect::<CatalogResult<BTreeSet<_>>>()?;
        keys.extend(dirty_subtrees.iter().cloned());
        keys.insert(current.plan.root.key.clone());
        let prepared = self.prepare_view(&current.plan, target, snapshot).await?;
        if let Some(pacer) = &self.pacer {
            pacer.record_refresh(&current.plan.digest, target.version.change_head);
        }
        Ok(DerivedRefresh::Partial {
            plan: prepared,
            dirty_directories: keys,
            dirty_subtrees,
            root_append,
        })
    }

    pub(super) async fn native_data_dirty_sets(
        &self,
        new_plan: &ViewPlan,
        root: &DirectoryKey,
        target: &DerivedInputVersion,
        previous: &DerivedBinding,
    ) -> CatalogResult<Option<(BTreeSet<Vec<u8>>, BTreeSet<Vec<u8>>)>> {
        if !new_plan.has_partitioned_native(root) {
            return Ok(None);
        }
        let footprint = Arc::new(ViewFootprint::of(new_plan, root).map_err(catalog_error)?);
        let Some((dirs, subtrees, _)) =
            Box::pin(self.partitioned_changes(new_plan, root, footprint, target, None, previous))
                .await?
        else {
            return Ok(None);
        };
        let mut dirty_dirs = dirs
            .into_iter()
            .map(|key| encode(&key, MAX_DERIVED_KEY_BYTES))
            .collect::<CatalogResult<BTreeSet<_>>>()?;
        let dirty_subtrees = subtrees
            .into_iter()
            .map(|key| encode(&key, MAX_DERIVED_KEY_BYTES))
            .collect::<CatalogResult<BTreeSet<_>>>()?;
        dirty_dirs.extend(dirty_subtrees.iter().cloned());
        Ok(Some((dirty_dirs, dirty_subtrees)))
    }

    async fn read_refresh<T, F>(
        &self,
        snapshot: Option<&ItemReadSnapshot>,
        read: F,
    ) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, ItemResult<T>> + Send + 'static,
    {
        let result = if let Some(snapshot) = snapshot {
            snapshot.read(async move |store| read(store).await).await
        } else {
            self.owner
                .storage(move |store| Box::pin(async move { Ok(read(store).await) }))
                .await
                .map_err(catalog_error)?
        };
        result.map_err(|error| {
            if error == ItemError::StaleVersion {
                CatalogError::StaleDirectory
            } else {
                CatalogError::Item(error)
            }
        })
    }

    async fn partitioned_changes(
        &self,
        plan: &ViewPlan,
        root: &DirectoryKey,
        footprint: Arc<ViewFootprint>,
        target: &DerivedInputVersion,
        snapshot: Option<&ItemReadSnapshot>,
        previous: &DerivedBinding,
    ) -> CatalogResult<Option<PartitionedRefresh>> {
        let mut from = previous.input.version.clone();
        let native = plan.has_partitioned_native(root);
        let previous = native.then(|| Arc::new(previous.clone()));
        let is_import_days = plan.has_partitioned_import_days(root);
        let rebound = plan
            .with_input_version(&target.space, &target.version)
            .map_err(catalog_error)?;
        let compiler = self.compiler(target, snapshot);
        let views = compiler.views(&rebound).map_err(catalog_error)?;
        let identity = &rebound.definition.identity;
        let mut root_entries = BTreeMap::<Vec<u8>, ViewEntry>::new();
        let mut dirty_dirs = BTreeMap::<Vec<u8>, DirectoryKey>::new();
        let mut subtrees = BTreeMap::<Vec<u8>, DirectoryKey>::new();
        let mut direction = ItemSortDirection::Asc;
        let mut check_calendar = false;
        let mut pages = 0usize;

        while from != target.version {
            let candidate = plan.clone();
            let boundary = root.clone();
            let footprint = footprint.clone();
            let input = target.clone();
            let previous = previous.clone();
            let Some((through, scope)) = self
                .read_refresh(snapshot, move |store| {
                    Box::pin(async move {
                        partitioned_page(
                            store,
                            &input,
                            &from,
                            &candidate,
                            &boundary,
                            &footprint,
                            previous.as_deref(),
                        )
                        .await
                    })
                })
                .await?
            else {
                if native {
                    native::record_full("summary_unavailable", pages);
                }
                return Ok(None);
            };
            pages += 1;
            from = through;
            match scope {
                Scope::Unchanged => continue,
                Scope::NativePartitioned(partitions) => {
                    for root_entry in partitions.root_entries {
                        let ViewTarget::Directory { key } = &root_entry.target else {
                            return Err(CatalogError::Conflict);
                        };
                        let encoded = encode(key, MAX_DERIVED_KEY_BYTES)?;
                        dirty_dirs.insert(encoded.clone(), key.clone());
                        root_entries.insert(encoded, root_entry);
                    }
                    for dir in partitions.dirty_directories {
                        dirty_dirs.insert(encode(&dir, MAX_DERIVED_KEY_BYTES)?, dir);
                    }
                    for subtree in partitions.dirty_subtrees {
                        subtrees.insert(encode(&subtree, MAX_DERIVED_KEY_BYTES)?, subtree);
                    }
                    continue;
                }
                Scope::SimilarMediaPartitioned(partitions) => {
                    for dir in partitions.dirty_directories {
                        dirty_dirs.insert(encode(&dir, MAX_DERIVED_KEY_BYTES)?, dir);
                    }
                    for subtree in partitions.dirty_subtrees {
                        subtrees.insert(encode(&subtree, MAX_DERIVED_KEY_BYTES)?, subtree);
                    }
                    continue;
                }
                Scope::ImportDays(ids) => {
                    let date_limit = (MAX_ITEM_PAGE as usize)
                        .saturating_sub(predicate_targets(&plan.matching.query.predicate));
                    if date_limit == 0 {
                        return Ok(None);
                    }
                    for chunk in ids.chunks(date_limit) {
                        let partitions =
                            Box::pin(views.partitioned_refresh(identity, chunk.to_vec()))
                                .await
                                .map_err(catalog_error)?;
                        direction = partitions.direction;
                        for root_entry in partitions.root_entries {
                            let ViewTarget::Directory { key } = &root_entry.target else {
                                return Err(CatalogError::Conflict);
                            };
                            root_entries.insert(encode(key, MAX_DERIVED_KEY_BYTES)?, root_entry);
                        }
                        for subtree in partitions.subtrees {
                            subtrees.insert(encode(&subtree, MAX_DERIVED_KEY_BYTES)?, subtree);
                        }
                    }
                }
                Scope::RetainedImportDays(partitions) => {
                    check_calendar = true;
                    let partitions = PartitionedViewRefresh::from(partitions);
                    direction = partitions.direction;
                    for root_entry in partitions.root_entries {
                        let ViewTarget::Directory { key } = &root_entry.target else {
                            return Err(CatalogError::Conflict);
                        };
                        root_entries.insert(encode(key, MAX_DERIVED_KEY_BYTES)?, root_entry);
                    }
                    for subtree in partitions.subtrees {
                        subtrees.insert(encode(&subtree, MAX_DERIVED_KEY_BYTES)?, subtree);
                    }
                }
                Scope::NativeFull(reason) => {
                    native::record_full(reason, pages);
                    return Ok(None);
                }
                Scope::Directories(_) | Scope::Full => {
                    if native {
                        native::record_full("summary_not_localizable", pages);
                    }
                    return Ok(None);
                }
            }
        }

        if !is_import_days {
            if native && !dirty_dirs.is_empty() {
                tracing::info!(
                    target: "trove::views",
                    category = "native_refresh",
                    scope = "partial",
                    pages,
                    providers = root_entries.len(),
                    subtrees = subtrees.len(),
                    "native refresh planned"
                );
            }
            // `native` re-lists only the boundary root and affected `provider`
            // ancestors (`dirty_dirs`) while recompiling strictly the affected
            // `creator`/`top_group`/`work` subtrees (`subtrees`) and CoW-sharing
            // every untouched sibling creator and provider subtree.
            return Ok(Some((
                dirty_dirs.into_values().collect(),
                subtrees.into_values().collect(),
                None,
            )));
        }

        let mut days_remain = true;
        if check_calendar {
            for day in root_entries.values() {
                // An emptied day requires enumerating the calendar again.
                let current = views
                    .lookup(ViewLookupRequest {
                        view: identity.clone(),
                        directory: root.clone(),
                        generation: rebound.generation.clone(),
                        name: day.name.clone(),
                    })
                    .await
                    .map_err(catalog_error)?;
                if current.entry.as_ref() != Some(day) {
                    days_remain = false;
                    break;
                }
            }
        }
        // `merge_root` orders by ASCII name, whereas `unknown-date` always
        // sorts after all dated days. Fall back to root re-listing when
        // `unknown-date` is present in the calendar.
        if days_remain && !root_entries.is_empty() {
            let unknown = views
                .lookup(ViewLookupRequest {
                    view: identity.clone(),
                    directory: root.clone(),
                    generation: rebound.generation.clone(),
                    name: "unknown-date".into(),
                })
                .await
                .map_err(catalog_error)?;
            if unknown.entry.is_some() {
                days_remain = false;
            }
        }
        partitioned_refresh_result(
            root,
            PartitionedViewRefresh {
                direction,
                root_entries: root_entries.into_values().collect(),
                subtrees: subtrees.into_values().collect(),
            },
            days_remain,
        )
        .map(Some)
    }

    /// Page through `[from, target.version]` for an incoming-relation union
    /// File view (`_objects`), accumulating `ObjectsChangeCandidates` across
    /// every summary page in the window before running a single visibility
    /// proof (`localize_objects_refresh_candidates`) at `target.version`.
    ///
    /// Merging across all summary pages preserves exact window-wide
    /// `added_in_edge_counts`, so an untyped `File` that gains its first
    /// `representation` in page 1 and a second `representation` in page 2 is
    /// never misclassified as `Unchanged`.
    async fn objects_changes(
        &self,
        plan: &ViewPlan,
        root: &DirectoryKey,
        target: &DerivedInputVersion,
        snapshot: Option<&ItemReadSnapshot>,
        mut from: ItemReadVersion,
    ) -> CatalogResult<Option<PartitionedRefresh>> {
        let mut merged = ObjectsChangeCandidates::default();
        while from != target.version {
            let candidate = plan.clone();
            let boundary = root.clone();
            let input = target.clone();
            let Some((through, page_candidates)) = self
                .read_refresh(snapshot, move |store| {
                    Box::pin(async move {
                        objects_page_candidates(store, &input, &from, &candidate, &boundary).await
                    })
                })
                .await?
            else {
                return Ok(None);
            };
            if !merged.merge(page_candidates) || merged.overflowed {
                return Ok(None);
            }
            from = through;
        }
        let candidate = plan.clone();
        let boundary = root.clone();
        let input = target.clone();
        let refresh = self
            .read_refresh(snapshot, move |store| {
                Box::pin(async move {
                    localize_objects_refresh_candidates(
                        store,
                        &input.space,
                        &input.version,
                        &candidate,
                        &boundary,
                        &merged,
                    )
                    .await
                })
            })
            .await?;
        match refresh {
            ObjectsRefreshPlan::Unchanged { .. } => Ok(Some((Vec::new(), Vec::new(), None))),
            ObjectsRefreshPlan::LocalTargets { .. } => {
                Ok(Some((vec![root.clone()], Vec::new(), None)))
            }
            ObjectsRefreshPlan::Full => Ok(None),
        }
    }

    /// Prove that a change window `[from, target.version]` touches ZERO items,
    /// edges, or properties relevant to a `LocationTree` view (`imported-file`),
    /// paging through coalesced multi-commit bursts so non-local writes never
    /// force a `Scope::Full` rebuild or `gen_seq` churn.
    async fn location_tree_unchanged(
        &self,
        tree: &LocationTreeSpec,
        footprint: Arc<ViewFootprint>,
        target: &DerivedInputVersion,
        snapshot: Option<&ItemReadSnapshot>,
        mut from: ItemReadVersion,
    ) -> CatalogResult<bool> {
        while from != target.version {
            let tree_spec = tree.clone();
            let fp = Arc::clone(&footprint);
            let input = target.clone();
            let Some(through) = self
                .read_refresh(snapshot, move |store| {
                    Box::pin(async move {
                        location_tree_page_unchanged(store, &input, &from, &tree_spec, &fp).await
                    })
                })
                .await?
            else {
                return Ok(false);
            };
            from = through;
        }
        Ok(true)
    }

    /// Page through `[from, target.version]` for non-partitioned views (such as
    /// `rated` or source-tree views) so multiple sequential pure-metadata commits
    /// that coalesce beyond `MAX_CHANGE_SUMMARY_IDS` still certify `Unchanged`
    /// without forcing a `Scope::Full` rebuild.
    async fn non_partitioned_changes(
        &self,
        plan: &ViewPlan,
        root: &DirectoryKey,
        footprint: Arc<ViewFootprint>,
        target: &DerivedInputVersion,
        snapshot: Option<&ItemReadSnapshot>,
        mut from: ItemReadVersion,
    ) -> CatalogResult<Option<PartitionedRefresh>> {
        let mut dirty_dirs = BTreeMap::<Vec<u8>, DirectoryKey>::new();
        while from != target.version {
            let candidate = plan.clone();
            let boundary = root.clone();
            let fp = Arc::clone(&footprint);
            let input = target.clone();
            let Some((through, page_scope)) = self
                .read_refresh(snapshot, move |store| {
                    Box::pin(async move {
                        non_partitioned_page(store, &input, &from, &candidate, &boundary, &fp).await
                    })
                })
                .await?
            else {
                return Ok(None);
            };
            from = through;
            match page_scope {
                Scope::Unchanged => continue,
                Scope::Directories(keys) => {
                    for dir in keys {
                        dirty_dirs.insert(encode(&dir, MAX_DERIVED_KEY_BYTES)?, dir);
                        if dirty_dirs.len() > MAX_CHANGE_SUMMARY_IDS {
                            return Ok(None);
                        }
                    }
                }
                _ => return Ok(None),
            }
        }
        Ok(Some((dirty_dirs.into_values().collect(), Vec::new(), None)))
    }
}

// The selection budget counts raw ID occurrences in the saved predicate,
// including repetitions that ViewFootprint's set collapses.
fn predicate_targets(predicate: &ItemPredicate) -> usize {
    match predicate {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            predicates.iter().map(predicate_targets).sum()
        }
        ItemPredicate::Not { predicate } => predicate_targets(predicate),
        ItemPredicate::Exists {
            target_predicate, ..
        } => predicate_targets(target_predicate),
        ItemPredicate::Ids { ids } => ids.len(),
        ItemPredicate::Relation { filter } => filter.targets.len(),
        _ => 0,
    }
}

/// A multi-page operation is one proof boundary. In particular, neither
/// filtering nor an addition-only proof may use a subset of its witnesses.
async fn summary_window(
    store: &Store,
    target: &DerivedInputVersion,
    from: &ItemReadVersion,
    end: u64,
    filter: Option<&ViewFootprint>,
) -> ItemResult<Option<ItemChangeSummaryPage>> {
    let window = store
        .item_change_summary_window_through_filtered(
            &target.space,
            from,
            &target.version,
            end,
            |commit| filter.is_none_or(|footprint| footprint.matches_change_summary(commit)),
        )
        .await?;
    Ok(window.filter(|window| window.through != *from))
}

async fn non_partitioned_page(
    store: &Store,
    target: &DerivedInputVersion,
    from: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    footprint: &ViewFootprint,
) -> ItemResult<Option<(ItemReadVersion, Scope)>> {
    let Some(page) = summary_window(store, target, from, target.version.change_head, None).await?
    else {
        return Ok(None);
    };
    let page_scope = scope(store, target, None, plan, root, footprint, &page.summary).await?;
    Ok(Some((page.through, page_scope)))
}

async fn objects_page_candidates(
    store: &Store,
    target: &DerivedInputVersion,
    from: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
) -> ItemResult<Option<(ItemReadVersion, ObjectsChangeCandidates)>> {
    let Some(page) = summary_window(store, target, from, target.version.change_head, None).await?
    else {
        return Ok(None);
    };
    let Some(candidates) = plan.objects_change_candidates(root, &page.summary) else {
        return Ok(None);
    };
    Ok(Some((page.through, candidates)))
}

fn predicate_is_owner_local(predicate: &ItemPredicate) -> bool {
    match predicate {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            predicates.iter().all(predicate_is_owner_local)
        }
        ItemPredicate::Not { predicate } => predicate_is_owner_local(predicate),
        ItemPredicate::Filter { .. }
        | ItemPredicate::Ids { .. }
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. }
        | ItemPredicate::PathLeaf { .. }
        | ItemPredicate::PropertyState { .. } => true,
        ItemPredicate::Scope { .. }
        | ItemPredicate::ScopeEdge { .. }
        | ItemPredicate::Relation { .. }
        | ItemPredicate::Exists { .. } => false,
    }
}

fn location_tree_spec<'a>(
    plan: &'a ViewPlan,
    root: &DirectoryKey,
    footprint: &ViewFootprint,
) -> Option<&'a LocationTreeSpec> {
    if *root != plan.root
        || !plan.has_local_anchors()
        || footprint.reads_all_items
        || footprint.indirect_owners
        || footprint.related_titles
        || footprint.reads_namespace_titles
    {
        return None;
    }
    let Ok(node) = plan.node(root) else {
        return None;
    };
    let Operation::LocationTree { tree, .. } = &node.operation else {
        return None;
    };
    if tree.location.is_empty()
        || tree.location.len() > 2
        || !tree
            .location
            .iter()
            .all(|step| predicate_is_owner_local(&step.target_predicate))
    {
        return None;
    }
    Some(tree)
}

async fn location_tree_page_unchanged(
    store: &Store,
    target: &DerivedInputVersion,
    from: &ItemReadVersion,
    tree: &LocationTreeSpec,
    footprint: &ViewFootprint,
) -> ItemResult<Option<ItemReadVersion>> {
    let Some(page) = summary_window(
        store,
        target,
        from,
        target.version.change_head,
        Some(footprint),
    )
    .await?
    else {
        return Ok(None);
    };
    if location_tree_summary_affected(
        store,
        &target.space,
        &target.version,
        tree,
        footprint,
        &page.summary,
    )
    .await?
    {
        return Ok(None);
    }
    Ok(Some(page.through))
}

async fn location_tree_summary_affected(
    store: &Store,
    key: &ItemSpaceKey,
    version: &ItemReadVersion,
    tree: &LocationTreeSpec,
    footprint: &ViewFootprint,
    s: &ItemChangeSummary,
) -> ItemResult<bool> {
    if s.sets_overflow || s.items_overflow || s.edges_overflow {
        return Ok(true);
    }
    if s.definitions_changed {
        return Ok(!additive_unrelated_definitions_only(store, key, version, footprint, s).await?);
    }
    if !footprint.matches_change_summary(s) {
        return Ok(false);
    }
    let Some(terminal) = tree.location.last() else {
        return Ok(true);
    };
    // Direct location relation, location item type, or location path property changes
    // always require recompiling the LocationTree view.
    if s.relations.contains(&terminal.relation)
        || s.touched_types.contains(SOURCE_LOCATION_TYPE)
        || s.membership_types.contains(SOURCE_LOCATION_TYPE)
    {
        return Ok(true);
    }
    for path in [&tree.root_id_path, &tree.parent_dir_path, &tree.rel_path] {
        if let Some(prop) = path.first()
            && s.properties.contains(prop)
        {
            return Ok(true);
        }
    }
    for prop in [SOURCE_ROOT_ID, SOURCE_PARENT_DIR, SOURCE_REL_PATH] {
        if s.properties.contains(prop) {
            return Ok(true);
        }
    }

    // Collect only existing items whose observed change actually intersects this
    // LocationTree view's footprint (ignoring irrelevant property/relation edits
    // such as pure `trove:ext`, `trove:summary`, or `trove:work_body` enrichment).
    let mut existing_candidates = BTreeSet::new();
    let props_relevant = !s.properties.is_disjoint(&footprint.properties);
    let rels_relevant = !s.relations.is_disjoint(&footprint.relations);
    let titles_relevant = footprint.reads_work_titles || footprint.related_titles;
    let files_relevant = footprint.reads_files && s.files_changed;
    if s.lifecycle_membership
        || !s.membership_types.is_disjoint(&footprint.types)
        || !s.membership_item_ids.is_disjoint(&footprint.item_ids)
    {
        for id in s.membership_item_ids.iter() {
            if !s.created_item_ids.contains(id) {
                existing_candidates.insert(id.clone());
            }
        }
    }
    if props_relevant {
        for id in &s.touched_item_ids {
            if !s.created_item_ids.contains(id) {
                existing_candidates.insert(id.clone());
            }
        }
    }
    if rels_relevant {
        for id in &s.edge_endpoint_ids {
            if !s.created_item_ids.contains(id) {
                existing_candidates.insert(id.clone());
            }
        }
    }
    if files_relevant {
        for id in &s.file_item_ids {
            if !s.created_item_ids.contains(id) {
                existing_candidates.insert(id.clone());
            }
        }
    }
    if titles_relevant {
        for id in &s.title_item_ids {
            if !s.created_item_ids.contains(id) {
                existing_candidates.insert(id.clone());
            }
        }
    }
    if existing_candidates.is_empty() {
        return Ok(false);
    }

    let terminal_relations = BTreeSet::from([terminal.relation.clone()]);
    if related(
        store,
        key,
        version,
        &existing_candidates,
        &terminal_relations,
        None,
    )
    .await?
    {
        return Ok(true);
    }

    // Check 1-hop neighbors along the optional parent step (e.g. `Work --artifact--> Artifact`)
    // and incoming `file_relation` (`Artifact --representation--> File`) to catch edits or
    // deletions of a Work or File whose linked Artifact already holds a `located_at` edge.
    let tx = store.item_query_snapshot().await?;
    let neighbors = async {
        let state = Store::item_state_in_transaction(&tx, key).await?;
        if ItemReadVersion::from(&state) != *version {
            return Err(ItemError::StaleVersion);
        }
        let mut neighbors = BTreeSet::new();
        let mut edges_read = 0usize;
        let parent_step = (tree.location.len() == 2).then(|| &tree.location[0]);
        for id in &existing_candidates {
            if let Some(step0) = parent_step {
                let mut after = None;
                loop {
                    let remaining = MAX_LOCATION_PROBES + 1 - edges_read;
                    let limit = MAX_ITEM_PAGE.min(remaining as u32);
                    let page = match step0.direction {
                        ItemRelationDirection::Outgoing => {
                            publication_edges_from(
                                &tx,
                                key,
                                id,
                                &step0.relation,
                                after.as_deref(),
                                limit,
                            )
                            .await?
                        }
                        ItemRelationDirection::Incoming => {
                            publication_edges_to(
                                &tx,
                                key,
                                id,
                                &step0.relation,
                                after.as_deref(),
                                limit,
                            )
                            .await?
                        }
                    };
                    edges_read += page.len();
                    if edges_read > MAX_LOCATION_PROBES {
                        return Ok(None);
                    }
                    after = page.last().map(|edge| edge.id.clone());
                    let more = page.len() == limit as usize;
                    for edge in page {
                        let neighbor = match step0.direction {
                            ItemRelationDirection::Outgoing => edge.child,
                            ItemRelationDirection::Incoming => edge.parent,
                        };
                        if !existing_candidates.contains(&neighbor) {
                            neighbors.insert(neighbor);
                        }
                    }
                    if !more {
                        break;
                    }
                }
            }
            let mut after = None;
            loop {
                let remaining = MAX_LOCATION_PROBES + 1 - edges_read;
                let limit = MAX_ITEM_PAGE.min(remaining as u32);
                let page = publication_edges_to(
                    &tx,
                    key,
                    id,
                    &tree.file_relation,
                    after.as_deref(),
                    limit,
                )
                .await?;
                edges_read += page.len();
                if edges_read > MAX_LOCATION_PROBES {
                    return Ok(None);
                }
                after = page.last().map(|edge| edge.id.clone());
                let more = page.len() == limit as usize;
                for edge in page {
                    if !existing_candidates.contains(&edge.parent) {
                        neighbors.insert(edge.parent);
                    }
                }
                if !more {
                    break;
                }
            }
        }
        Ok(Some(neighbors))
    }
    .await;
    tx.rollback().await?;
    let Some(neighbors) = neighbors? else {
        return Ok(true);
    };
    if neighbors.is_empty() {
        return Ok(false);
    }
    related(store, key, version, &neighbors, &terminal_relations, None).await
}

async fn partitioned_page(
    store: &Store,
    target: &DerivedInputVersion,
    from: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    footprint: &ViewFootprint,
    previous_native: Option<&DerivedBinding>,
) -> ItemResult<Option<(ItemReadVersion, Scope)>> {
    let mut end = target.version.change_head;
    loop {
        // Only native receives a previous binding. Keep unrelated property
        // owners out of its ownership probes before coalescing the page.
        let Some(page) =
            summary_window(store, target, from, end, previous_native.map(|_| footprint)).await?
        else {
            return Ok(None);
        };
        let scope = scope(
            store,
            target,
            previous_native,
            plan,
            root,
            footprint,
            &page.summary,
        )
        .await?;
        let count = page.through.change_head - from.change_head;
        if !matches!(scope, Scope::Full | Scope::NativeFull(_)) || count <= 1 {
            return Ok(Some((page.through, scope)));
        }
        // Coalescing batches can hide the evidence needed to scope a page.
        // Retry a shorter prefix against the same snapshot.
        end = from.change_head + count / 2;
    }
}

type PartitionedRefresh = (
    Vec<DirectoryKey>,
    Vec<DirectoryKey>,
    Option<DerivedRootAppend>,
);

fn partitioned_refresh_result(
    root: &DirectoryKey,
    partitions: PartitionedViewRefresh,
    merge_calendar: bool,
) -> CatalogResult<PartitionedRefresh> {
    let keys = partitions
        .root_entries
        .iter()
        .map(|entry| match &entry.target {
            ViewTarget::Directory { key } => Ok(key.clone()),
            _ => Err(CatalogError::Conflict),
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    // Four-digit zero-padded ISO day names preserve chronological order under
    // ASCII merge when no `unknown-date` directory exists.
    let root_append = if merge_calendar
        && keys.iter().all(|key| {
            key.groups.last().is_some_and(|binding| {
                matches!(
                    &binding.value,
                    GroupValue::Date {
                        key: DateGroupKey::Day {
                            year: 1000..=9999,
                            ..
                        }
                    },
                )
            })
        }) {
        Some(DerivedRootAppend {
            entries: partitions
                .root_entries
                .into_iter()
                .map(|day| entry(day, root))
                .collect::<CatalogResult<_>>()?,
            direction: partitions.direction,
        })
    } else {
        None
    };
    Ok((keys, partitions.subtrees, root_append))
}

async fn incident(
    store: &Store,
    key: &ItemSpaceKey,
    version: &ItemReadVersion,
    ids: &BTreeSet<String>,
    relations: &BTreeSet<String>,
) -> ItemResult<bool> {
    related(store, key, version, ids, relations, None).await
}

async fn related(
    store: &Store,
    key: &ItemSpaceKey,
    version: &ItemReadVersion,
    ids: &BTreeSet<String>,
    relations: &BTreeSet<String>,
    direction: Option<ItemRelationDirection>,
) -> ItemResult<bool> {
    if ids.is_empty() || relations.is_empty() {
        return Ok(false);
    }
    if relations.len() > MAX_CHANGE_SUMMARY_NAMES {
        return Ok(true);
    }
    let all_ids: Vec<String> = ids.iter().cloned().collect();
    let rels: Vec<String> = relations.iter().cloned().collect();
    for chunk in all_ids.chunks(MAX_CHANGE_SUMMARY_IDS) {
        if store
            .item_relations_checked(key, version, chunk, &rels, direction)
            .await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn is_schema_item_type(kind: &str) -> bool {
    matches!(
        kind,
        TYPE_SCHEMA_TYPE | PROPERTY_SCHEMA_TYPE | RELATION_SCHEMA_TYPE
    )
}

/// Prove that a `definitions_changed` summary strictly creates brand-new
/// `weft:schema:*` definitions whose declared names are completely disjoint
/// from `footprint`, so adding unrelated schema definitions (for example a
/// new feature's property set) cannot change any entry in this view.
/// Fails closed (`Ok(false)`) on any edit to an existing item, mixed batch,
/// overflow, or name overlap with `footprint`.
async fn additive_unrelated_definitions_only(
    store: &Store,
    key: &ItemSpaceKey,
    version: &ItemReadVersion,
    footprint: &ViewFootprint,
    s: &ItemChangeSummary,
) -> ItemResult<bool> {
    if !s.definitions_changed
        || s.sets_overflow
        || s.items_overflow
        || s.edges_overflow
        || footprint.reads_all_items
        || footprint.indirect_owners
        || s.touched_item_ids.is_empty()
        || s.touched_item_ids != s.created_item_ids
        || s.files_changed
        || s.existing_edges_changed
        || !s.relations.is_empty()
        || !s.added_edges.is_empty()
        || !s.untyped_item_ids.is_empty()
        || s.touched_types.is_empty()
        || !s.touched_types.iter().all(|kind| is_schema_item_type(kind))
        || !s
            .membership_types
            .iter()
            .all(|kind| is_schema_item_type(kind))
        || !footprint.types.is_disjoint(&s.touched_types)
        || !footprint.item_ids.is_disjoint(&s.touched_item_ids)
        || !footprint.properties.is_disjoint(&s.properties)
    {
        return Ok(false);
    }
    let tx = store.item_query_snapshot().await?;
    let result = async {
        use weft_storage::sea_orm::{
            ConnectionTrait,
            sea_query::{Alias, Expr, ExprTrait, JoinType, Query},
        };
        let state = Store::item_state_in_transaction(&tx, key).await?;
        if ItemReadVersion::from(&state) != *version {
            return Err(ItemError::StaleVersion);
        }
        let space_query = Query::select()
            .column(Alias::new("space_id"))
            .from(Alias::new("weft_item_space_key"))
            .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
            .to_owned();
        let Some(space_row) = tx
            .query_one(&space_query)
            .await
            .map_err(|_| ItemError::Schema)?
        else {
            return Ok(false);
        };
        let space_id: i64 = space_row
            .try_get("", "space_id")
            .map_err(|_| ItemError::Schema)?;
        for id in &s.touched_item_ids {
            let Some(item) = publication_item(&tx, key, id).await? else {
                return Ok(false);
            };
            if !item.summary.alive
                || item.summary.kind != ItemContentKind::Metadata
                || item.summary.types.is_empty()
                || !item
                    .summary
                    .types
                    .iter()
                    .all(|kind| is_schema_item_type(kind))
            {
                return Ok(false);
            }
            let Some(def_name) = item
                .properties
                .get(SCHEMA_DEFINITION_PROPERTY)
                .and_then(|value| value.get("name"))
                .and_then(serde_json::Value::as_str)
            else {
                return Ok(false);
            };
            // Verify the authoritative immutable CRDT schema registration in
            // `weft_item_definition` (not only the mutable `definition`
            // property) so a created item registered under a footprint name
            // and overwritten with an unrelated decoy name still fails closed.
            let Ok(item_uuid) = uuid::Uuid::parse_str(id) else {
                return Ok(false);
            };
            let reg_query = Query::select()
                .expr_as(
                    Expr::col((Alias::new("n"), Alias::new("name"))),
                    Alias::new("name"),
                )
                .expr_as(
                    Expr::col((Alias::new("d"), Alias::new("active"))),
                    Alias::new("active"),
                )
                .from_as(Alias::new("weft_item_definition"), Alias::new("d"))
                .join_as(
                    JoinType::InnerJoin,
                    Alias::new("weft_item_name"),
                    Alias::new("n"),
                    Expr::col((Alias::new("n"), Alias::new("space_id")))
                        .eq(Expr::col((Alias::new("d"), Alias::new("space_id"))))
                        .and(
                            Expr::col((Alias::new("n"), Alias::new("name_id")))
                                .eq(Expr::col((Alias::new("d"), Alias::new("name_id")))),
                        ),
                )
                .and_where(Expr::col((Alias::new("d"), Alias::new("space_id"))).eq(space_id))
                .and_where(
                    Expr::col((Alias::new("d"), Alias::new("item_id")))
                        .eq(item_uuid.as_bytes().to_vec()),
                )
                .to_owned();
            let Some(reg_row) = tx
                .query_one(&reg_query)
                .await
                .map_err(|_| ItemError::Schema)?
            else {
                return Ok(false);
            };
            let registered_name: String =
                reg_row.try_get("", "name").map_err(|_| ItemError::Schema)?;
            let active: bool = reg_row
                .try_get("", "active")
                .map_err(|_| ItemError::Schema)?;
            if !active || registered_name != def_name {
                return Ok(false);
            }
            if footprint.types.contains(&registered_name)
                || footprint.properties.contains(&registered_name)
                || footprint.relations.contains(&registered_name)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
    .await;
    tx.rollback().await?;
    result
}

#[inline(never)]
fn scope<'a>(
    store: &'a Store,
    target: &'a DerivedInputVersion,
    previous: Option<&'a DerivedBinding>,
    plan: &'a ViewPlan,
    root: &'a DirectoryKey,
    f: &'a ViewFootprint,
    s: &'a ItemChangeSummary,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ItemResult<Scope>> + Send + 'a>> {
    Box::pin(async move {
        let key = &target.space;
        let version = &target.version;
        if s.sets_overflow
            || s.items_overflow
            || s.edges_overflow
            || f.reads_all_items
            || f.indirect_owners
        {
            return Ok(Scope::Full);
        }
        if s.definitions_changed {
            return if additive_unrelated_definitions_only(store, key, version, f, s).await? {
                Ok(Scope::Unchanged)
            } else {
                Ok(Scope::Full)
            };
        }
        if !f.matches_change_summary(s) {
            return Ok(Scope::Unchanged);
        }
        let owner_touched =
            !s.touched_types.is_disjoint(&f.types) || !s.touched_item_ids.is_disjoint(&f.item_ids);
        let edge_changed = !s.relations.is_disjoint(&f.relations);
        let membership = !s.membership_types.is_disjoint(&f.types)
            || !s.membership_item_ids.is_disjoint(&f.item_ids);
        let mut affected = edge_changed;
        if !affected && membership {
            // A source tree cannot contain any occurrence for an anchor without
            // an incident traversal. Edge removals are already covered above.
            affected = f.source_tree.is_none()
                || incident(store, key, version, &s.membership_item_ids, &f.relations).await?;
        }
        if !affected && !s.properties.is_disjoint(&f.properties) {
            affected = owner_touched
                || incident(store, key, version, &s.touched_item_ids, &f.relations).await?;
        }
        if !affected && s.lifecycle_membership && !s.membership_item_ids.is_empty() {
            affected = incident(store, key, version, &s.membership_item_ids, &f.relations).await?;
        }
        if !affected && !s.title_item_ids.is_empty() {
            affected = f.reads_work_titles
                && (!s.title_types.is_disjoint(&f.types)
                    || !s.title_item_ids.is_disjoint(&f.item_ids));
            if !affected && (f.related_titles || f.reads_work_titles) {
                affected = incident(store, key, version, &s.title_item_ids, &f.relations).await?;
            }
            if !affected && f.reads_namespace_titles {
                let names = f
                    .source_tree
                    .as_ref()
                    .map(|src| BTreeSet::from([src.namespace_relation.clone()]));
                affected = incident(
                    store,
                    key,
                    version,
                    &s.title_item_ids,
                    names.as_ref().unwrap_or(&f.relations),
                )
                .await?;
            }
        }
        if !affected && f.reads_files && s.files_changed {
            affected = owner_touched
                || incident(store, key, version, &s.file_item_ids, &f.relations).await?;
        }
        if !affected {
            return Ok(Scope::Unchanged);
        }
        if f.objects_view.is_some() {
            return match localize_objects_refresh(store, key, version, plan, root, s).await? {
                ObjectsRefreshPlan::Unchanged { .. } => Ok(Scope::Unchanged),
                ObjectsRefreshPlan::LocalTargets { .. } => {
                    Ok(Scope::Directories(vec![root.clone()]))
                }
                ObjectsRefreshPlan::Full => Ok(Scope::Full),
            };
        }
        if plan.has_partitioned_import_days(root) {
            if let Some(artifacts) = added_date_artifacts(f, s) {
                return Ok(if artifacts.is_empty() {
                    Scope::Unchanged
                } else {
                    Scope::ImportDays(artifacts)
                });
            }
            if let Some(changes) = retained::visibility_changes(f, s)
                .or_else(|| retained::representation_metadata_changes(f, s))
                .or_else(|| retained::publication_changes(f, s))
            {
                let allow_empty = changes.allow_empty_result();
                return Ok(match retained::read(store, key, version, changes).await? {
                    Some(members) if members.is_empty() && allow_empty => Scope::Unchanged,
                    Some(members) => plan
                        .retained_import_day_partitions(&members)
                        .filter(|partitions| !partitions.days.is_empty())
                        .map_or(Scope::Full, Scope::RetainedImportDays),
                    None => Scope::Full,
                });
            }
            if let Some(authors) = retained::author_changes(f, s) {
                return Ok(
                    match retained::read_author_partitions(store, key, version, plan, authors)
                        .await?
                    {
                        Some(partitions) if partitions.days.is_empty() => Scope::Unchanged,
                        Some(partitions) => Scope::RetainedImportDays(partitions),
                        None => Scope::Full,
                    },
                );
            }
        }
        if plan.has_partitioned_native(root) {
            let claimed_only = s.properties.contains(SOURCE_PROVIDER)
                && !s.touched_item_ids.is_subset(&s.created_item_ids)
                && retained::only_claimed_files(store, key, version, plan, s).await?;
            let old_ownership = if claimed_only {
                Some(Vec::new())
            } else if s.properties.contains(SOURCE_PROVIDER)
                && !s.touched_item_ids.is_subset(&s.created_item_ids)
                && let Some(previous) = previous
            {
                match Box::pin(native::previous_ownership(store, target, plan, previous, s)).await?
                {
                    Ok(owners) => (!owners.is_empty()).then_some(owners),
                    Err(reason) => return Ok(Scope::NativeFull(reason)),
                }
            } else {
                None
            };
            return match Box::pin(localize_native_refresh(
                store,
                key,
                version,
                plan,
                root,
                s,
                old_ownership.as_deref(),
            ))
            .await?
            {
                NativeRefreshPlan::Unchanged => Ok(Scope::Unchanged),
                NativeRefreshPlan::Partial(partitions) => Ok(Scope::NativePartitioned(partitions)),
                NativeRefreshPlan::Full => Ok(Scope::NativeFull(if s.edge_reparented {
                    "unproven_edge_move"
                } else {
                    "ownership_or_limit"
                })),
            };
        }
        if plan.has_partitioned_similar_media(root) {
            return match Box::pin(localize_similar_media_refresh(
                store, key, version, plan, root, s,
            ))
            .await?
            {
                SimilarMediaRefreshPlan::Unchanged => Ok(Scope::Unchanged),
                SimilarMediaRefreshPlan::Partial(partitions) => {
                    Ok(Scope::SimilarMediaPartitioned(partitions))
                }
                SimilarMediaRefreshPlan::Full => Ok(Scope::Full),
            };
        }
        if f.has_adaptive || !plan.has_local_anchors() {
            return Ok(Scope::Full);
        }

        // Representation leaves depend on their Work/binding path. With unchanged
        // edges, membership and file bytes, a root-only predicate/title edit can
        // only change the listed member directories and their parent name bucket.
        if s.relations.is_empty()
        && !s.files_changed
        && s.membership_item_ids.is_empty()
        && !f.related_titles
        && HYDRATION_PATHS.iter().all(|k| !s.properties.contains(*k))
        && let Some(keys) = plan.changed_member_directories(root, &s.touched_item_ids)
        // A changed Item can also be a file or artifact reached from another Work.
        // Its own directory key would miss that second owner's rendered children.
        && !related(
            store, key, version, &s.touched_item_ids, &f.relations,
            Some(ItemRelationDirection::Incoming),
        ).await?
        {
            return Ok(Scope::Directories(keys));
        }
        if let Some(source) = &f.source_tree
            && plan.has_local_source_tree()
            && s.membership_types.is_disjoint(&f.types)
            && s.membership_item_ids.is_disjoint(&f.item_ids)
            && !(f.related_titles
                && s.relations
                    .contains(trove_core::library::catalog::AUTHORED_RELATION))
            && let Some(owners) = inserted_paths(source, s)
        {
            let mut paths = Vec::new();
            let ids: Vec<_> = owners.keys().cloned().collect();
            for chunk in ids.chunks(MAX_ITEM_PROPERTY_OWNERS) {
                let response = store
                    .item_properties(
                        key,
                        &ItemPropertyReadRequest {
                            owners: chunk
                                .iter()
                                .map(|id| ItemPropertyOwner::Item { id: id.clone() })
                                .collect(),
                            paths: vec![source.path.clone(), source.component_path.clone()],
                            expected: version.clone(),
                        },
                    )
                    .await?;
                if response.version != *version {
                    return Err(ItemError::StaleVersion);
                }
                if response.entries.len() != chunk.len() {
                    return Ok(Scope::Full);
                }
                for entry in response.entries {
                    let ItemPropertyOwner::Item { id } = entry.owner else {
                        return Err(ItemError::Schema);
                    };
                    let Some(relative) = entry
                        .values
                        .iter()
                        .find(|v| v.path == source.path)
                        .and_then(|v| v.value.as_ref())
                        .and_then(|v| v.as_str())
                    else {
                        return Ok(Scope::Full);
                    };
                    let indexed = entry
                        .values
                        .iter()
                        .find(|v| v.path == source.component_path)
                        .and_then(|v| v.value.as_ref());
                    let components =
                        trove_core::library::catalog::normalize::source_directory_components(
                            relative,
                        );
                    if indexed != Some(&serde_json::json!(components)) {
                        return Ok(Scope::Full);
                    }
                    for namespace in owners.get(&id).ok_or(ItemError::Schema)? {
                        paths.push((namespace.clone(), relative.to_owned()));
                    }
                }
            }
            if let Some(keys) = plan.changed_source_directories(root, paths) {
                return Ok(Scope::Directories(keys));
            }
        }
        Ok(Scope::Full)
    })
}

/// New members can affect all names and adaptive layout within their day.
/// This path only needs anchors from the current view. Retained members are
/// considered separately because they can still affect their old positions.
fn added_date_artifacts(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<Vec<String>> {
    use trove_core::library::catalog::{
        ARTIFACT_FILE_RELATION, AUTHORED_RELATION, WORK_ARTIFACT_RELATION,
    };
    if summary.existing_edges_changed || summary.touched_item_ids != summary.created_item_ids {
        return None;
    }
    let mut artifacts = BTreeSet::new();
    for edge in &summary.added_edges {
        let artifact = match edge.relation.as_str() {
            WORK_ARTIFACT_RELATION => &edge.child,
            ARTIFACT_FILE_RELATION => &edge.parent,
            AUTHORED_RELATION if summary.created_item_ids.contains(&edge.child) => continue,
            relation if !footprint.relations.contains(relation) => continue,
            _ => return None,
        };
        // A publication may create the Artifact in a preceding page. An
        // added binding can change its names, but its day and category are
        // still read from the same Artifact at the pinned version.
        artifacts.insert(artifact.clone());
    }
    Some(artifacts.into_iter().collect())
}

/// Only wholly new Source and Path owners qualify. All their witnesses are
/// therefore in the delta. Relocations and deletions need the old path too.
fn inserted_paths(
    source: &SourceTree,
    s: &ItemChangeSummary,
) -> Option<BTreeMap<String, BTreeSet<String>>> {
    if s.existing_edges_changed
        || s.touched_item_ids != s.created_item_ids
        || s.created_item_ids.is_empty()
    {
        return None;
    }
    let terminal = source.source.last()?;
    let names: BTreeSet<_> = source
        .source
        .iter()
        .map(|s| &s.relation)
        .chain([
            &source.namespace_relation,
            &source.path_relation,
            &source.file_relation,
        ])
        .collect();
    if names.len() != source.source.len() + 3 {
        return None;
    }
    let mut owners: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut linked = BTreeSet::new();
    let mut paths = BTreeMap::<String, BTreeSet<String>>::new();
    let mut files = BTreeMap::<String, BTreeSet<String>>::new();
    for edge in &s.added_edges {
        if edge.relation == terminal.relation {
            let src = match terminal.direction {
                ItemRelationDirection::Incoming => &edge.parent,
                ItemRelationDirection::Outgoing => &edge.child,
            };
            linked.insert(src.clone());
        } else if edge.relation == source.namespace_relation {
            if s.created_item_ids.contains(&edge.child) {
                return None;
            }
            owners
                .entry(edge.parent.clone())
                .or_default()
                .insert(edge.child.clone());
        } else if edge.relation == source.path_relation {
            paths
                .entry(edge.parent.clone())
                .or_default()
                .insert(edge.child.clone());
        } else if edge.relation == source.file_relation {
            files
                .entry(edge.parent.clone())
                .or_default()
                .insert(edge.child.clone());
        } else {
            return None;
        }
    }
    let sources: BTreeSet<_> = owners.keys().cloned().collect();
    let path_ids: BTreeSet<_> = paths.values().flatten().cloned().collect();
    if sources.is_empty()
        || linked != sources
        || paths.keys().ne(sources.iter())
        || files.keys().ne(path_ids.iter())
        || !sources.is_subset(&s.created_item_ids)
        || !path_ids.is_subset(&s.created_item_ids)
        || !s.file_item_ids.is_subset(&s.created_item_ids)
    {
        return None;
    }
    let represented: BTreeSet<_> = sources
        .into_iter()
        .chain(path_ids)
        .chain(files.values().flatten().cloned())
        .collect();
    s.created_item_ids.is_subset(&represented).then_some(owners)
}

#[cfg(test)]
pub(super) async fn only_claimed_files_for_test(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    summary: &ItemChangeSummary,
) -> ItemResult<bool> {
    retained::only_claimed_files(store, space, version, plan, summary).await
}
