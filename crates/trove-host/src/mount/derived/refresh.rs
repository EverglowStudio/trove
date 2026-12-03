//! Negative refresh decisions require a complete bounded delta at one exact
//! read version. A failure to prove a subtree stable recompiles it normally.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::views::{
    DateGroupKey, GroupValue, ImportDayPartitions, SourceTree, ViewFootprint, ViewLookupRequest,
    read::HYDRATION_PATHS,
};
use weft_mount_catalog::DerivedRootAppend;
use weft_storage::{Store, items::*};

mod retained;

enum Scope {
    Unchanged,
    Directories(Vec<DirectoryKey>),
    ImportDays(Vec<String>),
    RetainedImportDays(retained::MemberChanges),
    Full,
}

impl Namespace {
    pub(super) async fn refresh_plan(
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
        let footprint = ViewFootprint::of(&plan, &root).map_err(catalog_error)?;
        let candidate = plan.clone();
        let boundary = root.clone();
        let read = async move |store: &Store| {
            let delta = store.item_change_summary(&key, &from, &expected).await?;
            match delta {
                ItemChangeDelta::Unchanged => Ok(Scope::Unchanged),
                ItemChangeDelta::EpochChanged | ItemChangeDelta::Overflow => Ok(Scope::Full),
                ItemChangeDelta::Summary(summary) => {
                    scope(
                        store, &key, &expected, &candidate, &boundary, &footprint, &summary,
                    )
                    .await
                }
            }
        };
        let result = if let Some(snapshot) = snapshot {
            snapshot.read(read).await
        } else {
            self.owner
                .storage(move |store| Box::pin(async move { Ok(read(store).await) }))
                .await
                .map_err(catalog_error)?
        };
        let scope = result.map_err(|e| {
            if e == ItemError::StaleVersion {
                CatalogError::StaleDirectory
            } else {
                CatalogError::Item(e)
            }
        })?;
        let (keys, subtrees, root_append) = match scope {
            Scope::Unchanged => (Vec::new(), Vec::new(), None),
            Scope::Directories(keys) => (keys, Vec::new(), None),
            Scope::ImportDays(artifacts) => {
                let rebound = plan
                    .with_input_version(&target.space, &target.version)
                    .map_err(catalog_error)?;
                let partitions = self
                    .compiler(target, snapshot)
                    .views(&rebound)
                    .map_err(catalog_error)?
                    .import_day_partitions(&rebound.definition.identity, artifacts)
                    .await
                    .map_err(catalog_error)?;
                import_day_refresh(&root, partitions, true)?
            }
            Scope::RetainedImportDays(changes) => {
                let retained = {
                    let target = target.clone();
                    self.owner
                        .storage(move |store| {
                            Box::pin(
                                async move { Ok(retained::read(store, &target, changes).await) },
                            )
                        })
                        .await
                        .map_err(catalog_error)?
                        .map_err(|error| match error {
                            ItemError::StaleVersion => CatalogError::StaleDirectory,
                            other => CatalogError::Item(other),
                        })?
                };
                let Some(partitions) = retained
                    .as_deref()
                    .and_then(|members| plan.retained_import_day_partitions(members))
                    .filter(|partitions| !partitions.days.is_empty())
                else {
                    return Ok(DerivedRefresh::Full(
                        self.prepare_view(&current.plan, target, snapshot).await?,
                    ));
                };
                let rebound = plan
                    .with_input_version(&target.space, &target.version)
                    .map_err(catalog_error)?;
                let compiler = self.compiler(target, snapshot);
                let views = compiler.views(&rebound).map_err(catalog_error)?;
                let mut days_remain = true;
                for day in &partitions.days {
                    // The regular calendar lookup only asks whether this day
                    // has a member. An empty day needs a fresh calendar listing.
                    let current = views
                        .lookup(ViewLookupRequest {
                            view: rebound.definition.identity.clone(),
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
                import_day_refresh(&root, partitions, days_remain)?
            }
            Scope::Full => {
                return Ok(DerivedRefresh::Full(
                    self.prepare_view(&current.plan, target, snapshot).await?,
                ));
            }
        };
        if keys.is_empty() {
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
        Ok(DerivedRefresh::Partial {
            plan: self.prepare_view(&current.plan, target, snapshot).await?,
            dirty_directories: keys,
            dirty_subtrees,
            root_append,
        })
    }
}

type ImportDayRefresh = (
    Vec<DirectoryKey>,
    Vec<DirectoryKey>,
    Option<DerivedRootAppend>,
);

fn import_day_refresh(
    root: &DirectoryKey,
    partitions: ImportDayPartitions,
    merge_calendar: bool,
) -> CatalogResult<ImportDayRefresh> {
    let keys = partitions
        .days
        .iter()
        .map(|day| match &day.target {
            ViewTarget::Directory { key } => Ok(key.clone()),
            _ => Err(CatalogError::Conflict),
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    // This saved calendar admits only days from June 2026 forward.
    // Their ISO names retain the same order as the calendar.
    let root_append = if merge_calendar
        && keys.iter().all(|key| {
            key.groups.last().is_some_and(|binding| {
                matches!(
                    &binding.value,
                    GroupValue::Date {
                        key: DateGroupKey::Day {
                            year: 2026..=9999,
                            ..
                        }
                    },
                )
            })
        }) {
        Some(DerivedRootAppend {
            entries: partitions
                .days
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
    store
        .item_relations_checked(
            key,
            version,
            &ids.iter().cloned().collect::<Vec<_>>(),
            &relations.iter().cloned().collect::<Vec<_>>(),
            direction,
        )
        .await
}

async fn scope(
    store: &Store,
    key: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    root: &DirectoryKey,
    f: &ViewFootprint,
    s: &ItemChangeSummary,
) -> ItemResult<Scope> {
    if s.definitions_changed
        || s.sets_overflow
        || s.items_overflow
        || s.edges_overflow
        || f.reads_all_items
        || f.indirect_owners
    {
        return Ok(Scope::Full);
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
    if !affected && !s.membership_item_ids.is_empty() {
        affected = incident(store, key, version, &s.membership_item_ids, &f.relations).await?;
    }
    if !affected && !s.title_item_ids.is_empty() {
        affected = f.reads_work_titles
            && (!s.title_types.is_disjoint(&f.types) || !s.title_item_ids.is_disjoint(&f.item_ids));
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
        affected =
            owner_touched || incident(store, key, version, &s.file_item_ids, &f.relations).await?;
    }
    if !affected {
        return Ok(Scope::Unchanged);
    }
    if plan.has_partitioned_import_days(root) {
        if let Some(artifacts) = added_date_artifacts(f, s) {
            return Ok(Scope::ImportDays(artifacts));
        }
        if let Some(changes) =
            retained::visibility_changes(f, s).or_else(|| retained::publication_changes(f, s))
        {
            return Ok(Scope::RetainedImportDays(changes));
        }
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
                    trove_core::library::catalog::normalize::source_directory_components(relative);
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
        if !summary.created_item_ids.contains(artifact) {
            return None;
        }
        artifacts.insert(artifact.clone());
    }
    (!artifacts.is_empty()).then(|| artifacts.into_iter().collect())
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
