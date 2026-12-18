//! Zero-CRDT-write runtime plugin manifest rule hot-switch for mounted derived views.
//!
//! Plugin manifests (`Management::provider_views`) live strictly in local runtime
//! state — never in CRDT items. When a plugin is registered, updated, or removed,
//! this module re-evaluates mounted view digests using `compute_derived_plan_digest`,
//! prepares replacement generations via `CatalogStore::complete_derived_rule_switch`
//! (with CoW subtree reuse for untouched `native` provider branches), and installs
//! them through `MountHost` while preserving open file handles on retiring generations.

use super::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemScalar,
    views::{
        GroupBinding, GroupValue, MountPresetKind, Operation, ProviderViewSpec, ViewMountSpec,
        ViewRecord,
        presets::{self, NATIVE_VIEW},
        read::ViewReadState,
    },
};
use weft_file_host::{
    FileHost,
    mount::{DerivedRuleSwitchReuse, MountHost},
};
use weft_mount_catalog::{
    CatalogError, CatalogResult, CatalogStore, DerivedGeneration, DerivedMount, DerivedPhase,
    OccurrenceId,
};
#[cfg(test)]
use weft_mount_catalog::{DerivedReuse, GenerationRootRef};
use weft_storage::items::ItemReadVersion;

const MAX_RULE_SWITCH_RETRIES: usize = 3;
const MAX_PROMOTE_STEPS: usize = 64;
const MAX_PRUNE_BATCHES: usize = 64;

/// Only enabled `trove:view` records declaring `mount.publish == true` are
/// publishable as Finder / FSKit mount trees (§05).
pub fn is_publishable_mount(record: &ViewRecord) -> bool {
    record.enabled && record.spec.mount.as_ref().is_some_and(|m| m.publish)
}

/// Borrow the publishable `ViewMountSpec` of `record`, or fail closed when the
/// view is disabled, has no mount configuration, or has `publish == false`.
pub fn publishable_mount(record: &ViewRecord) -> crate::Result<&ViewMountSpec> {
    if !record.enabled {
        return Err(crate::Error::Invalid(
            "trove:view must be enabled to publish as a mount",
        ));
    }
    record
        .spec
        .mount
        .as_ref()
        .filter(|mount| mount.publish)
        .ok_or(crate::Error::Invalid(
            "trove:view must declare a publishable mount specification",
        ))
}

/// Overlay live runtime plugin `ProviderViewSpec`s onto an authoritative base
/// provider list (from the CRDT `trove:view` mount definition) in canonical `id` order.
///
/// Because this function is completely stateless (never reading stale runtime
/// providers persisted inside a mounted `ViewPlan` or in-memory process history),
/// a restarted host and a live peer always compile byte-identical plans and
/// digests from the same current plugin manifests.
pub fn overlay_runtime_providers(
    base: &[ProviderViewSpec],
    runtime: &[ProviderViewSpec],
) -> Vec<ProviderViewSpec> {
    let mut merged: BTreeMap<String, ProviderViewSpec> = BTreeMap::new();
    for spec in base {
        merged.insert(spec.id.clone(), spec.clone());
    }
    for spec in runtime {
        merged.insert(spec.id.clone(), spec.clone());
    }
    merged.into_values().collect()
}

/// Compose a `trove:view`'s `mount.subroot` with an optional CLI `--view ID/PATH=NAME`
/// path suffix without duplicating a matching prefix.
pub fn compose_effective_path(subroot: &[String], selection_path: &[String]) -> Vec<String> {
    let mut effective = subroot.to_vec();
    if selection_path.is_empty() || selection_path == effective.as_slice() {
        return effective;
    }
    if !effective.is_empty() && selection_path.starts_with(&effective) {
        return selection_path.to_vec();
    }
    effective.extend(selection_path.iter().cloned());
    effective
}

/// Decide whether a startup `BoundaryAction::HotSwap` on a preset mount view
/// can be safely deferred to background `rule_switch::maintain` (which keeps
/// the live `Current` generation readable and uses CoW reuse).
///
/// Only returns `true` when the active `Current` generation passes strict
/// current-format `decode_stored_plan` as a preset whose user overrides
/// (`identity`, `query`, `unit`, `dates`, `minimum_date`, `order`) and
/// compiled `matching` query are identical to the newly opened `plan`.
/// Incompatible plans and CRDT user-override or matching edits stay on the
/// synchronous hot-swap path so edits are never stranded.
pub fn can_defer_startup_rule_switch(
    current_encoded: &DerivedPlan,
    opened_plan: &ViewPlan,
) -> bool {
    let opened_mount = ViewMountSpec {
        definition: opened_plan.definition.clone(),
        matching: opened_plan.matching.clone(),
        subroot: Vec::new(),
        publish: true,
    };
    let Some(opened_kind) = opened_mount.preset_kind() else {
        return false;
    };
    let Ok(stored) = decode_stored_plan(current_encoded) else {
        return false;
    };
    let old_plan = stored.plan;
    let old_mount = ViewMountSpec {
        definition: old_plan.definition.clone(),
        matching: old_plan.matching.clone(),
        subroot: stored.subroot,
        publish: true,
    };
    let Some(old_kind) = old_mount.preset_kind() else {
        return false;
    };
    old_kind == opened_kind
        && old_plan.definition.identity == opened_plan.definition.identity
        && old_plan.definition.query == opened_plan.definition.query
        && old_plan.definition.unit == opened_plan.definition.unit
        && old_plan.definition.dates == opened_plan.definition.dates
        && old_plan.definition.minimum_date == opened_plan.definition.minimum_date
        && old_plan.definition.order == opened_plan.definition.order
        && old_plan.matching == opened_plan.matching
}

enum ResolvedViewRecord {
    Publishable(Box<ViewRecord>),
    Withdraw(&'static str),
}

/// Resolve a retained boundary to its authoritative `trove:view` record.
///
/// When a persisted `view_item_id` is present on the boundary's `StoredMountPlan`,
/// resolution looks up that exact Item UUID directly. When disabled (`enabled == false`),
/// unpublished (`mount.publish == false`), stripped of `mount`, or deleted (`NotFound`),
/// returns `Withdraw` so the retained mount boundary is explicitly removed.
async fn resolve_view_record_for_boundary(
    files: &FileHost,
    stored: &StoredMountPlan,
    kind: Option<MountPresetKind>,
) -> crate::Result<ResolvedViewRecord> {
    let library =
        trove_core::library::Library::local(files.owner(), &stored.plan.root.library.workspace_id);
    let views = library.view_store();
    if let Some(view_item_id) = stored.view_item_id.as_deref() {
        for attempt in 0..3usize {
            match views.get(view_item_id.to_owned()).await {
                Ok(record) => {
                    if !record.enabled {
                        return Ok(ResolvedViewRecord::Withdraw("view_disabled"));
                    }
                    let Some(mount) = record.spec.mount.as_ref() else {
                        return Ok(ResolvedViewRecord::Withdraw("view_mount_removed"));
                    };
                    if !mount.publish {
                        return Ok(ResolvedViewRecord::Withdraw("view_unpublished"));
                    }
                    return Ok(ResolvedViewRecord::Publishable(Box::new(record)));
                }
                Err(error) if error.code == ErrorCode::NotFound => {
                    return Ok(ResolvedViewRecord::Withdraw("view_deleted"));
                }
                Err(error) if error.code == ErrorCode::Aborted && attempt + 1 < 3 => {
                    tokio::task::yield_now().await;
                }
                Err(error) => return Err(error.into()),
            }
        }
        return Err(ConnectError::aborted(
            "trove:view lookup contended during rule reconciliation",
        )
        .into());
    }

    for attempt in 0..3usize {
        let mut after = String::new();
        let mut matched: Vec<ViewRecord> = Vec::new();
        let mut retry = false;
        loop {
            match views.list(after, 128).await {
                Ok(page) => {
                    for record in page.entries {
                        let Some(mount) = record.spec.mount.as_ref() else {
                            continue;
                        };
                        if mount.preset_kind() == kind
                            && (kind.is_some() || mount.definition == stored.plan.definition)
                            && mount.definition.identity == stored.plan.definition.identity
                            && mount.definition.query == stored.plan.definition.query
                            && mount.definition.unit == stored.plan.definition.unit
                            && mount.definition.dates == stored.plan.definition.dates
                            && mount.definition.minimum_date == stored.plan.definition.minimum_date
                            && mount.definition.order == stored.plan.definition.order
                            && mount.matching == stored.plan.matching
                        {
                            matched.push(record);
                        }
                    }
                    if !page.has_more || page.through.is_empty() {
                        break;
                    }
                    after = page.through;
                }
                Err(error) if error.code == ErrorCode::Aborted && attempt + 1 < 3 => {
                    retry = true;
                    break;
                }
                Err(error) if error.code == ErrorCode::NotFound => {
                    return Ok(ResolvedViewRecord::Withdraw("view_missing"));
                }
                Err(error) => return Err(error.into()),
            }
        }
        if retry {
            tokio::task::yield_now().await;
            continue;
        }
        if matched.is_empty() {
            return Ok(ResolvedViewRecord::Withdraw("view_missing"));
        }
        let publishable: Vec<ViewRecord> = matched
            .into_iter()
            .filter(is_publishable_mount)
            .collect();
        return match publishable.len() {
            0 => Ok(ResolvedViewRecord::Withdraw("view_unpublished")),
            1 => Ok(ResolvedViewRecord::Publishable(Box::new(
                publishable.into_iter().next().expect("single match"),
            ))),
            _ => Err(crate::Error::Invalid(
                "ambiguous mounted view record without persisted view item id",
            )),
        };
    }
    Err(ConnectError::aborted(
        "trove:view listing contended during rule reconciliation",
    )
    .into())
}

/// Rebuild a `ViewPlan` against runtime plugin manifest specs via
/// `ViewMountSpec::compile_with_runtime_providers` with zero CRDT writes.
/// Preset views re-expand in canonical provider-id order while preserving user
/// overrides; inline views remain untouched.
pub fn with_runtime_providers(
    plan: &ViewPlan,
    providers: &[ProviderViewSpec],
) -> CatalogResult<ViewPlan> {
    let mount = ViewMountSpec {
        definition: plan.definition.clone(),
        matching: plan.matching.clone(),
        subroot: Vec::new(),
        publish: true,
    };
    let state = ViewReadState {
        space: plan.root.library.clone(),
        version: ItemReadVersion {
            epoch: plan.generation.epoch.clone(),
            change_head: plan.generation.change_head,
        },
    };
    mount
        .compile_with_runtime_providers(providers, &state)
        .map_err(catalog_error)
}

pub(crate) struct RuleSwitchReuse {
    pub(crate) dirty_directories: BTreeSet<Vec<u8>>,
    pub(crate) dirty_subtrees: BTreeSet<Vec<u8>>,
}

/// Compute CoW dirty directory / dirty subtree sets when switching `native`
/// provider rules so untouched provider subtrees (including `local`) are shared
/// in O(1) across the digest change instead of being rematerialized.
pub(crate) fn native_rule_switch_reuse(
    old_plan: &ViewPlan,
    new_plan: &ViewPlan,
    root: &DirectoryKey,
    encoded_root_key: &[u8],
) -> CatalogResult<Option<RuleSwitchReuse>> {
    if !new_plan.has_partitioned_native(root)
        || *root != old_plan.root
        || *root != new_plan.root
        || old_plan.definition.identity != new_plan.definition.identity
        || old_plan.definition.query != new_plan.definition.query
        || old_plan.definition.unit != new_plan.definition.unit
        || old_plan.definition.dates != new_plan.definition.dates
        || old_plan.definition.minimum_date != new_plan.definition.minimum_date
        || old_plan.definition.order != new_plan.definition.order
        || old_plan.matching != new_plan.matching
    {
        return Ok(None);
    }

    let Some(old_layout) = native_branch_layout(old_plan) else {
        return Ok(None);
    };
    let Some(new_layout) = native_branch_layout(new_plan) else {
        return Ok(None);
    };
    let expected_old_def = presets::native_with_providers(&old_plan.definition.providers);
    let Some(expected_old_layout) = native_branch_layout_from_tree(&expected_old_def.tree) else {
        return Ok(None);
    };
    if old_plan.definition.tree.id != new_plan.definition.tree.id
        || old_layout.reg_node_id != new_layout.reg_node_id
        || !branch_headers_equal(old_layout.reg_arm, new_layout.reg_arm)
        || !branch_non_predicate_headers_equal(old_layout.unreg_arm, new_layout.unreg_arm)
        || old_layout.unreg_arm.predicate != expected_old_layout.unreg_arm.predicate
        || old_layout.unreg_arm.next != new_layout.unreg_arm.next
        || old_layout.unreg_next_id != new_layout.unreg_next_id
    {
        return Ok(None);
    }

    let old_specs: BTreeMap<&str, &ProviderViewSpec> = old_plan
        .definition
        .providers
        .iter()
        .map(|spec| (spec.id.as_str(), spec))
        .collect();
    let new_specs: BTreeMap<&str, &ProviderViewSpec> = new_plan
        .definition
        .providers
        .iter()
        .map(|spec| (spec.id.as_str(), spec))
        .collect();
    let old_branches: BTreeMap<&str, &trove_core::library::views::Branch> = old_layout
        .reg_branches
        .iter()
        .map(|branch| (branch.id.as_str(), branch))
        .collect();
    let new_branches: BTreeMap<&str, &trove_core::library::views::Branch> = new_layout
        .reg_branches
        .iter()
        .map(|branch| (branch.id.as_str(), branch))
        .collect();

    let mut changed_providers = BTreeSet::new();
    for (&id, &spec) in &old_specs {
        if new_specs.get(id) != Some(&spec) {
            changed_providers.insert(id.to_owned());
        }
    }
    for (&id, &spec) in &new_specs {
        if old_specs.get(id) != Some(&spec) {
            changed_providers.insert(id.to_owned());
        }
    }
    // Also detect preset tree upgrades (e.g., CreatorMediaHybrid layout refinements)
    // where a provider's compiled Branch changed even if its ProviderViewSpec did not.
    for (&id, &branch) in &old_branches {
        if new_branches.get(id) != Some(&branch) {
            changed_providers.insert(id.to_owned());
        }
    }
    for (&id, &branch) in &new_branches {
        if old_branches.get(id) != Some(&branch) {
            changed_providers.insert(id.to_owned());
        }
    }
    if changed_providers.is_empty() {
        return Ok(None);
    }

    let mut dirty_directories = BTreeSet::new();
    let mut dirty_subtrees = BTreeSet::new();
    dirty_directories.insert(encoded_root_key.to_vec());

    for (plan, layout) in [(old_plan, old_layout), (new_plan, new_layout)] {
        let reg_node_id = layout.reg_node_id;
        let reg_branches = layout.reg_branches;
        let unreg_node_id = layout.unreg_arm.next.id.as_str();
        let unreg_next_id = layout.unreg_next_id;
        let root_node_id = &plan.definition.tree.id;
        for provider in &changed_providers {
            if let Some(branch) = reg_branches.iter().find(|b| b.id == *provider) {
                let key = DirectoryKey {
                    library: root.library.clone(),
                    view: root.view.clone(),
                    node: branch.next.id.clone(),
                    groups: vec![
                        GroupBinding {
                            node: root_node_id.clone(),
                            value: GroupValue::Branch {
                                id: "registered".into(),
                            },
                        },
                        GroupBinding {
                            node: reg_node_id.to_owned(),
                            value: GroupValue::Branch {
                                id: branch.id.clone(),
                            },
                        },
                    ],
                };
                let encoded = encode(&key, MAX_DERIVED_KEY_BYTES)?;
                dirty_directories.insert(encoded.clone());
                dirty_subtrees.insert(encoded);
            }
            let unreg_key = DirectoryKey {
                library: root.library.clone(),
                view: root.view.clone(),
                node: unreg_next_id.to_owned(),
                groups: vec![
                    GroupBinding {
                        node: root_node_id.clone(),
                        value: GroupValue::Branch {
                            id: "unregistered".into(),
                        },
                    },
                    GroupBinding {
                        node: unreg_node_id.to_owned(),
                        value: GroupValue::Scalar {
                            value: ItemScalar::String(provider.clone()),
                        },
                    },
                ],
            };
            let encoded = encode(&unreg_key, MAX_DERIVED_KEY_BYTES)?;
            dirty_directories.insert(encoded.clone());
            dirty_subtrees.insert(encoded);
        }
    }

    Ok(Some(RuleSwitchReuse {
        dirty_directories,
        dirty_subtrees,
    }))
}

struct NativeBranchLayout<'a> {
    reg_arm: &'a trove_core::library::views::Branch,
    reg_node_id: &'a str,
    reg_branches: &'a [trove_core::library::views::Branch],
    unreg_arm: &'a trove_core::library::views::Branch,
    unreg_next_id: &'a str,
}

fn branch_headers_equal(
    a: &trove_core::library::views::Branch,
    b: &trove_core::library::views::Branch,
) -> bool {
    a.id == b.id
        && a.label == b.label
        && a.predicate == b.predicate
        && a.date_sources == b.date_sources
        && a.independent == b.independent
        && a.omit_if_empty == b.omit_if_empty
}

fn branch_non_predicate_headers_equal(
    a: &trove_core::library::views::Branch,
    b: &trove_core::library::views::Branch,
) -> bool {
    a.id == b.id
        && a.label == b.label
        && a.date_sources == b.date_sources
        && a.independent == b.independent
        && a.omit_if_empty == b.omit_if_empty
}

fn native_branch_layout(plan: &ViewPlan) -> Option<NativeBranchLayout<'_>> {
    native_branch_layout_from_tree(&plan.definition.tree)
}

fn native_branch_layout_from_tree(
    tree: &trove_core::library::views::Node,
) -> Option<NativeBranchLayout<'_>> {
    let Operation::Branch {
        branches: root_arms,
        directories: false,
    } = &tree.operation
    else {
        return None;
    };
    if root_arms.len() != 2 {
        return None;
    }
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
        next: unknown_next, ..
    } = &unregistered_arm.next.operation
    else {
        return None;
    };
    Some(NativeBranchLayout {
        reg_arm: registered_arm,
        reg_node_id: registered_arm.next.id.as_str(),
        reg_branches: provider_branches.as_slice(),
        unreg_arm: unregistered_arm,
        unreg_next_id: unknown_next.id.as_str(),
    })
}

/// Clean up orphaned `phase='preparing'` derived generations strictly scoped to
/// one `boundary_id` (and optionally one exact `expected_generation_id`).
///
/// Acquires the per-boundary lock non-blockingly (`try_lock_owned`) and re-reads
/// `derived_generations` under that lock so an active preparation on this or any
/// other boundary can never be released out from under its compiler.
pub(crate) async fn cleanup_orphan_preparing_for_boundary(
    files: &FileHost,
    mount_id: &str,
    boundary_id: &str,
    expected_generation_id: Option<&str>,
    namespace: Option<&Namespace>,
) -> crate::Result<usize> {
    let _boundary_guard = if let Some(ns) = namespace {
        let lock = ns.boundary_lock(boundary_id);
        let Ok(guard) = lock.try_lock_owned() else {
            return Ok(0);
        };
        Some(guard)
    } else {
        None
    };

    let catalog = CatalogStore::open(&files.platform())
        .await
        .map_err(weft_file_host::Error::from)?;
    let generations = catalog
        .derived_generations(mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let mut cleaned = 0usize;
    for row in generations.into_iter().filter(|row| {
        row.phase == DerivedPhase::Preparing
            && row.boundary_id == boundary_id
            && expected_generation_id.is_none_or(|expected| row.binding.generation_id == expected)
    }) {
        if namespace.is_some_and(|ns| ns.is_generation_active(&row.binding.generation_id)) {
            continue;
        }
        let _use = files
            .files()
            .acquire_use()
            .await
            .map_err(weft_file_host::Error::from)?;
        match catalog.release_unowned_preparation(mount_id, &row).await {
            Ok(true) => {
                cleaned += 1;
                tracing::info!(
                    target: "trove::views",
                    mount_id = %mount_id,
                    boundary_id = %row.boundary_id,
                    generation = %row.binding.generation_id,
                    view_key = observation_key(&row.boundary_id),
                    "released orphaned preparing derived generation"
                );
            }
            Ok(false) | Err(CatalogError::StaleDirectory) => {}
            Err(error) => return Err(weft_file_host::Error::from(error).into()),
        }
    }
    if cleaned > 0 {
        let _use = files
            .files()
            .acquire_use()
            .await
            .map_err(weft_file_host::Error::from)?;
        for _ in 0..MAX_PRUNE_BATCHES {
            if !catalog
                .prune_derived(mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
            {
                break;
            }
        }
    }
    Ok(cleaned)
}

#[cfg(test)]
async fn release_and_prune_preparation(
    files: &FileHost,
    catalog: &CatalogStore,
    mount_id: &str,
    generation_id: &str,
) {
    let Ok(_use) = files.files().acquire_use().await else {
        return;
    };
    let _ = catalog.release_derived(mount_id, generation_id).await;
    for _ in 0..MAX_PRUNE_BATCHES {
        match catalog.prune_derived(mount_id).await {
            Ok(true) => {}
            Ok(false) | Err(_) => break,
        }
    }
}

/// Compile one zero-CRDT-write rule-switch candidate generation via
/// `CatalogStore::derived_rule_switch_needed` + `complete_derived_rule_switch`.
///
/// Any compilation failure or cancellation immediately releases and prunes the
/// `phase='preparing'` generation so orphaned preparations never accumulate and
/// the existing `Current` generation stays untouched.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_rule_switch_candidate(
    catalog: &CatalogStore,
    files: &FileHost,
    namespace: &Namespace,
    mount_id: &str,
    current: &DerivedGeneration,
    desired: &DerivedMount,
    new_plan: &ViewPlan,
    stop: &CancellationToken,
) -> CatalogResult<Option<GenerationRootRef>> {
    let _boundary_guard = namespace
        .boundary_lock(&current.boundary_id)
        .lock_owned()
        .await;
    if !catalog
        .derived_rule_switch_needed(mount_id, desired)
        .await?
    {
        return Ok(None);
    }

    let stored = decode_stored_plan(&current.binding.plan)?;
    let old_plan = stored.plan;
    let root = decode::<DirectoryKey>(&current.binding.plan.root.key, MAX_DERIVED_KEY_BYTES)?;
    let reuse_sets = native_rule_switch_reuse(&old_plan, new_plan, &root, &desired.plan.root.key)?;

    let _use = files
        .files()
        .acquire_use()
        .await
        .map_err(|_| CatalogError::Closed)?;
    let snapshot = if reuse_sets.is_some() {
        namespace
            .pin(&desired.plan, &current.binding.input.space)
            .await?
    } else {
        None
    };
    let preparing = catalog
        .begin_derived_using(mount_id, desired, snapshot.as_ref())
        .await?;
    let gen_id = preparing.binding.generation_id.clone();
    let active_guard = namespace.track_active_generation(gen_id.clone());

    let completion = async {
        let desired_stored = decode_stored_plan(&desired.plan)?;
        let rebound = new_plan
            .with_input_version(
                &preparing.binding.input.space,
                &preparing.binding.input.version,
            )
            .map_err(catalog_error)?;
        let prepared_plan = encode_stored_plan(
            &rebound,
            &root,
            desired_stored.view_item_id.as_deref(),
            &desired_stored.subroot,
            &desired_stored.selection_path,
        )?;
        if prepared_plan.digest != desired.plan.digest || prepared_plan.root != desired.plan.root {
            return Err(CatalogError::Conflict);
        }
        let reuse = reuse_sets.as_ref().map(|sets| DerivedReuse {
            previous: &current.binding,
            dirty_directories: &sets.dirty_directories,
            dirty_subtrees: &sets.dirty_subtrees,
            root_append: None,
        });
        let check = || {
            if stop.is_cancelled() {
                Err(CatalogError::Closed)
            } else {
                Ok(())
            }
        };
        catalog
            .complete_derived_rule_switch(
                mount_id,
                &preparing.binding,
                &prepared_plan,
                reuse,
                snapshot.as_ref(),
                &check,
            )
            .await
    }
    .await;

    drop(active_guard);
    match completion {
        Ok(root_ref) => Ok(Some(root_ref)),
        Err(error) => {
            namespace.record_failure(
                "rule_switch",
                Some(gen_id.clone()),
                Some(current.name.clone()),
                Some(&desired.plan),
                &error,
            );
            release_and_prune_preparation(files, catalog, mount_id, &gen_id).await;
            Err(error)
        }
    }
}

async fn promote_ready_boundary(
    mounted: &MountHost,
    catalog: &CatalogStore,
    mount_id: &str,
    boundary_id: &str,
    target_digest: &str,
) -> crate::Result<bool> {
    for _ in 0..MAX_PROMOTE_STEPS {
        if let Some(current) = catalog
            .current_derived_generation(mount_id, boundary_id)
            .await
            .map_err(weft_file_host::Error::from)?
            && current.binding.plan.digest == target_digest
        {
            return Ok(true);
        }
        if !mounted.refresh_derived().await? {
            break;
        }
    }
    Ok(catalog
        .current_derived_generation(mount_id, boundary_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .is_some_and(|current| current.binding.plan.digest == target_digest))
}

fn rule_switch_operation_id(
    mount_id: &str,
    parent: OccurrenceId,
    boundary_id: &str,
    previous_generation_id: &str,
    target_digest: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"trove-host:rule-switch:v1\0");
    for part in [
        mount_id.as_bytes(),
        boundary_id.as_bytes(),
        previous_generation_id.as_bytes(),
        target_digest.as_bytes(),
    ] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.update(parent.0.to_be_bytes());
    let digest = hasher.finalize();
    uuid::Builder::from_custom_bytes(digest[..16].try_into().expect("16 bytes"))
        .into_uuid()
        .to_string()
}

pub(super) struct RuleSwitchPlan {
    pub(super) desired: DerivedMount,
    new_plan: ViewPlan,
    root: DirectoryKey,
    reuse_sets: Option<RuleSwitchReuse>,
}

pub(super) enum RuleSwitchDecision {
    /// Active generation matches the authoritative publishable `trove:view` and runtime providers.
    Keep,
    /// The authoritative `trove:view` became disabled, unpublished, mount-stripped, deleted,
    /// or its configured subroot no longer exists; explicitly withdraw the retained mount boundary.
    Withdraw { reason: &'static str },
    /// Same effective root (`plan.root`), changed compiled `plan.digest`.
    Replace(RuleSwitchPlan),
    /// Effective root changed (e.g. `mount.subroot` edited); withdraw old root and republish new root.
    RebindRoot(RuleSwitchPlan),
}

async fn resolve_target_plan_and_root(
    files: &FileHost,
    workspace_id: &str,
    view_item_id: &str,
    effective_providers: &[ProviderViewSpec],
    target_subroot: &[String],
    selection_path: &[String],
) -> std::result::Result<Option<(ViewPlan, DirectoryKey)>, ConnectError> {
    let library = trove_core::library::Library::local(files.owner(), workspace_id);
    let views = library.view_store();
    let effective_path = compose_effective_path(target_subroot, selection_path);
    for attempt in 0..3usize {
        match views
            .open_mount_effective_root(view_item_id.to_owned(), Some(effective_providers))
            .await
        {
            Ok((plan, mut target_root)) => {
                if effective_path != target_subroot {
                    match views.resolve_subroot(&plan, &effective_path).await {
                        Ok(resolved) => target_root = resolved,
                        Err(error) if error.code == ErrorCode::NotFound => return Ok(None),
                        Err(error) if error.code == ErrorCode::Aborted && attempt + 1 < 3 => {
                            tokio::task::yield_now().await;
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                return Ok(Some((plan, target_root)));
            }
            Err(error) if error.code == ErrorCode::NotFound => return Ok(None),
            Err(error) if error.code == ErrorCode::Aborted && attempt + 1 < 3 => {
                tokio::task::yield_now().await;
            }
            Err(error) => return Err(error),
        }
    }
    Err(ConnectError::aborted(
        "trove:view effective root resolution contended during rule reconciliation",
    ))
}

/// Recheck the authoritative `trove:view` record, subroot boundary, and current
/// runtime plugin rules for a retained mount boundary — even when startup supplies
/// no `--view` selections.
///
/// Incompatible legacy plans are strictly rejected; disabled, unpublished,
/// mount-stripped, or deleted views explicitly withdraw the retained boundary.
pub(super) async fn plan_rule_switch(
    files: &FileHost,
    current: &DerivedGeneration,
    runtime_providers: &[ProviderViewSpec],
) -> crate::Result<RuleSwitchDecision> {
    let encoded = &current.binding.plan;
    if encoded.format != FORMAT {
        return Ok(RuleSwitchDecision::Keep);
    }
    encoded.validate().map_err(weft_file_host::Error::from)?;
    let current_root = decode::<DirectoryKey>(&encoded.root.key, MAX_DERIVED_KEY_BYTES)
        .map_err(weft_file_host::Error::from)?;
    let (stored, verified) = match decode_stored_plan(encoded) {
        Ok(stored) => (stored, true),
        Err(_) => {
            // Only current-format `StoredMountPlan` payloads carrying a persisted
            // `view_item_id` may rebuild from the current `trove:view` record (for
            // example after a renderer version digest bump). Legacy/unrecognized
            // formats are rejected with zero fallback recovery.
            let stored: StoredMountPlan = decode(&encoded.bytes, MAX_DERIVED_PLAN_BYTES)
                .map_err(|_| crate::Error::Invalid("incompatible retained view plan"))?;
            let Some(item_id) = stored.view_item_id.as_deref() else {
                return Err(crate::Error::Invalid(
                    "incompatible retained view plan without view item id",
                ));
            };
            canonical_uuid(item_id)
                .map_err(|_| crate::Error::Invalid("invalid retained view item id"))?;
            (stored, false)
        }
    };
    let old_plan = &stored.plan;
    let input = &current.binding.input;
    if old_plan.root.library != input.space || old_plan.node(&current_root).is_err() {
        return Err(crate::Error::Invalid("invalid retained view root"));
    }
    let current_mount = ViewMountSpec {
        definition: old_plan.definition.clone(),
        matching: old_plan.matching.clone(),
        subroot: stored.subroot.clone(),
        publish: true,
    };
    let kind = current_mount.preset_kind();
    let record = match resolve_view_record_for_boundary(files, &stored, kind).await? {
        ResolvedViewRecord::Withdraw(reason) => {
            return Ok(RuleSwitchDecision::Withdraw { reason });
        }
        ResolvedViewRecord::Publishable(record) => record,
    };
    let base_mount = record
        .spec
        .mount
        .as_ref()
        .ok_or(crate::Error::Invalid("resolved view missing mount spec"))?;
    let effective = overlay_runtime_providers(&base_mount.definition.providers, runtime_providers);
    let target_mount = base_mount.with_runtime_providers(&effective)?;

    let Some((new_plan, target_root)) = resolve_target_plan_and_root(
        files,
        &input.space.workspace_id,
        &record.item_id,
        &effective,
        &target_mount.subroot,
        &stored.selection_path,
    )
    .await?
    else {
        return Ok(RuleSwitchDecision::Withdraw {
            reason: "subroot_not_found",
        });
    };

    let plan = encode_stored_plan(
        &new_plan,
        &target_root,
        Some(&record.item_id),
        &target_mount.subroot,
        &stored.selection_path,
    )
    .map_err(weft_file_host::Error::from)?;

    let root_changed = plan.root != encoded.root;
    let subroot_changed = stored.subroot != target_mount.subroot;
    let mount_digest_changed =
        current_mount.mount_plan_digest()? != target_mount.mount_plan_digest()?;
    let plan_digest_changed = plan.digest != encoded.digest;

    // App-level edits to `name`, `presentation`, `actions`, or app `query`/random
    // seeds leave `mount_plan_digest`, `root`, and `plan.digest` identical and
    // NEVER trigger a mount rebuild.
    if verified && !root_changed && !subroot_changed && !mount_digest_changed && !plan_digest_changed
    {
        return Ok(RuleSwitchDecision::Keep);
    }

    let desired = DerivedMount {
        boundary_id: current.boundary_id.clone(),
        parent: current.parent,
        name: current.name.clone(),
        plan,
    };
    if root_changed {
        return Ok(RuleSwitchDecision::RebindRoot(RuleSwitchPlan {
            desired,
            new_plan,
            root: target_root,
            reuse_sets: None,
        }));
    }
    if !plan_digest_changed && verified {
        return Ok(RuleSwitchDecision::Keep);
    }
    let reuse_sets = if verified {
        native_rule_switch_reuse(old_plan, &new_plan, &target_root, &desired.plan.root.key)
            .ok()
            .flatten()
    } else {
        None
    };
    Ok(RuleSwitchDecision::Replace(RuleSwitchPlan {
        desired,
        new_plan,
        root: target_root,
        reuse_sets,
    }))
}

/// Reconcile every mounted derived boundary against the current runtime plugin
/// `ProviderViewSpec` list with ZERO CRDT writes.
pub(crate) async fn reconcile_mounted_rules(
    files: &FileHost,
    management: &trove_management::Management,
    mounted: &MountHost,
    namespace: &Arc<Namespace>,
    mount_id: &str,
    stop: &CancellationToken,
) -> crate::Result<usize> {
    let runtime_providers = management.provider_views().await;
    reconcile_mounted_rules_with_providers(
        files,
        mounted,
        namespace,
        mount_id,
        &runtime_providers,
        stop,
    )
    .await
}

/// Reconcile every mounted derived boundary against an explicit runtime provider
/// spec slice (used by both live plugin reconciliation and deterministic tests).
pub(crate) async fn reconcile_mounted_rules_with_providers(
    files: &FileHost,
    mounted: &MountHost,
    namespace: &Arc<Namespace>,
    mount_id: &str,
    runtime_providers: &[ProviderViewSpec],
    stop: &CancellationToken,
) -> crate::Result<usize> {
    let catalog = CatalogStore::open(&files.platform())
        .await
        .map_err(weft_file_host::Error::from)?
        .with_derived_namespace(Some(namespace.clone()));
    let generations = catalog
        .derived_generations(mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;

    let mut current_boundaries: Vec<DerivedGeneration> = generations
        .into_iter()
        .filter(|row| row.phase == DerivedPhase::Current && row.binding.plan.format == FORMAT)
        .collect();
    // Switch CoW-reusable `native` first, then other Foreground views (`date-type`,
    // `rated`, `similar-media`), then Background views.
    let rule_switch_priority = |plan: &DerivedPlan| -> u8 {
        if plan_view_id(plan).as_deref() == Some(NATIVE_VIEW) {
            0
        } else if view_refresh_priority(plan) == pacing::ViewRefreshPriority::Foreground {
            1
        } else {
            2
        }
    };
    current_boundaries.sort_by_key(|row| {
        (
            rule_switch_priority(&row.binding.plan),
            row.name.clone(),
            row.boundary_id.clone(),
        )
    });

    let mut switched = 0usize;
    for initial in current_boundaries {
        if stop.is_cancelled() {
            break;
        }
        let mut switched_this = false;
        let mut contended = false;
        let mut last_desired: Option<(DerivedGeneration, DerivedMount)> = None;

        for attempt in 0..MAX_RULE_SWITCH_RETRIES {
            let Some(current) = catalog
                .current_derived_generation(mount_id, &initial.boundary_id)
                .await
                .map_err(weft_file_host::Error::from)?
            else {
                break;
            };
            let switch = match plan_rule_switch(files, &current, runtime_providers).await {
                Ok(RuleSwitchDecision::Keep) => break,
                Ok(RuleSwitchDecision::Withdraw { reason }) => {
                    match mounted.unpublish_derived(current.boundary_id.clone()).await {
                        Ok(true) => {
                            tracing::info!(
                                target: "trove::views",
                                operation = "derived_unpublish",
                                reason,
                                view_key = observation_key(&current.boundary_id),
                                boundary_id = %current.boundary_id,
                                generation_key = observation_key(&current.binding.generation_id),
                                "withdrew retained mount boundary for disabled, unpublished, or removed view"
                            );
                            switched_this = true;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(
                                target: "trove::views",
                                category = "derived_candidate_failed",
                                view_key = observation_key(&current.boundary_id),
                                boundary_id = %current.boundary_id,
                                generation = %current.binding.generation_id,
                                stage = "rule_switch_withdraw",
                                error = crate::mount::file_error_kind(&error),
                                "failed to withdraw unpublishable mount boundary"
                            );
                        }
                    }
                    break;
                }
                Ok(RuleSwitchDecision::RebindRoot(switch)) => {
                    // `weft_mount_catalog` requires `plan.root` to remain immutable while a
                    // `Current` generation exists. Withdraw the stale root first (fail closed
                    // so out-of-subroot items are never exposed) before publishing the new root.
                    let withdrew = match mounted
                        .unpublish_derived(current.boundary_id.clone())
                        .await
                    {
                        Ok(removed) => removed,
                        Err(error) => {
                            tracing::warn!(
                                target: "trove::views",
                                category = "derived_candidate_failed",
                                view_key = observation_key(&current.boundary_id),
                                boundary_id = %current.boundary_id,
                                generation = %current.binding.generation_id,
                                stage = "rule_switch_rebind_withdraw",
                                error = crate::mount::file_error_kind(&error),
                                "failed to withdraw old root before subroot rebind"
                            );
                            break;
                        }
                    };
                    let op_id = rule_switch_operation_id(
                        mount_id,
                        current.parent,
                        &current.boundary_id,
                        &current.binding.generation_id,
                        &switch.desired.plan.digest,
                    );
                    match observation::publish(mounted, op_id, switch.desired.clone(), None).await {
                        Ok(_) => {
                            switched_this = true;
                            tracing::info!(
                                target: "trove::views",
                                view_key = observation_key(&current.boundary_id),
                                boundary_id = %current.boundary_id,
                                operation = "derived_rule_switch",
                                stage = "rebind_root",
                                plan_key = observation_key(&switch.desired.plan.digest),
                                "rebound derived view boundary to updated subroot"
                            );
                        }
                        Err(error) => {
                            tracing::warn!(
                                target: "trove::views",
                                category = "derived_candidate_failed",
                                view_key = observation_key(&current.boundary_id),
                                boundary_id = %current.boundary_id,
                                generation = %current.binding.generation_id,
                                stage = "rule_switch_rebind_publish",
                                withdrew,
                                error = crate::mount::file_error_kind(&error),
                                "failed to republish boundary after subroot change; stale root remains withdrawn"
                            );
                            if withdrew {
                                switched_this = true;
                            }
                        }
                    }
                    break;
                }
                Ok(RuleSwitchDecision::Replace(switch)) => switch,
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_key = observation_key(&current.boundary_id),
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_plan",
                        error = crate::mount::observation::error_kind(&error),
                        "failed to resolve mounted view rules; keeping active generation"
                    );
                    break;
                }
            };
            let RuleSwitchPlan {
                desired,
                new_plan,
                root,
                reuse_sets,
            } = switch;
            match catalog.derived_rule_switch_needed(mount_id, &desired).await {
                Ok(false) => break,
                Ok(true) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_key = observation_key(&current.boundary_id),
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_check",
                        error = crate::mount::observation::catalog_error_kind(&error),
                        "derived_rule_switch_needed failed; keeping active generation"
                    );
                    break;
                }
            }

            let reuse = match reuse_sets {
                Some(mut sets) => {
                    let target = catalog
                        .derived_input(&current.binding.input.space)
                        .await
                        .map_err(weft_file_host::Error::from)?;
                    let mut sound = true;
                    if target.version != current.binding.input.version {
                        match namespace
                            .native_data_dirty_sets(&new_plan, &root, &target, &current.binding)
                            .await
                        {
                            Ok(Some((data_dirs, data_subtrees))) => {
                                sets.dirty_directories.extend(data_dirs);
                                sets.dirty_subtrees.extend(data_subtrees);
                            }
                            Ok(None) | Err(_) => sound = false,
                        }
                    }
                    sound.then_some(DerivedRuleSwitchReuse {
                        expected_previous: current.binding.clone(),
                        expected_input: target,
                        dirty_directories: sets.dirty_directories,
                        dirty_subtrees: sets.dirty_subtrees,
                    })
                }
                None => None,
            };

            last_desired = Some((current.clone(), desired.clone()));
            let started = std::time::Instant::now();
            tracing::info!(target: "trove::views", operation = "derived_rule_switch", stage = "prepare",
                view_key = observation_key(&current.boundary_id),
                generation_key = observation_key(&current.binding.generation_id),
                plan_key = observation_key(&desired.plan.digest), attempt = attempt + 1,
                change_head = current.binding.input.version.change_head, reuse = reuse.is_some());
            match mounted
                .prepare_derived_rule_switch(desired.clone(), reuse, stop.clone())
                .await
            {
                Ok(None) => break,
                Ok(Some(candidate)) => {
                    if promote_ready_boundary(
                        mounted,
                        &catalog,
                        mount_id,
                        &current.boundary_id,
                        &desired.plan.digest,
                    )
                    .await?
                    {
                        switched_this = true;
                        tracing::info!(
                            target: "trove::views",
                            view_key = observation_key(&current.boundary_id),
                            boundary_id = %current.boundary_id,
                            operation = "derived_rule_switch", stage = "current_plan",
                            candidate_key = observation_key(&candidate.generation_id),
                            plan_key = observation_key(&desired.plan.digest),
                            elapsed_ms = started.elapsed().as_millis(),
                            "hot-switched derived view rules with zero CRDT writes"
                        );
                    }
                    break;
                }
                Err(weft_file_host::Error::Catalog(
                    CatalogError::Conflict | CatalogError::StaleDirectory,
                )) => {
                    contended = true;
                    tokio::task::yield_now().await;
                }
                Err(weft_file_host::Error::Closed)
                | Err(weft_file_host::Error::Catalog(CatalogError::Closed))
                    if stop.is_cancelled() =>
                {
                    break;
                }
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_key = observation_key(&current.boundary_id),
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_compile",
                        error = crate::mount::file_error_kind(&error),
                        "derived rule switch candidate failed; cleaned up preparing generation and kept active generation"
                    );
                    contended = false;
                    break;
                }
            }
        }

        // If `MountHost`'s background refresh loop raced our `preparing` row on every
        // direct CoW attempt, serialize through `MountHost::publish_derived` (which holds
        // the boundary mutex and still performs zero CRDT writes).
        if !switched_this
            && contended
            && !stop.is_cancelled()
            && let Some((current, desired)) = last_desired
            && let Ok(Some(applied)) = catalog
                .applied_lookup(mount_id, current.parent, &current.name)
                .await
            && applied.canonical_item_id == current.binding.generation_id
        {
            let op_id = rule_switch_operation_id(
                mount_id,
                current.parent,
                &current.boundary_id,
                &current.binding.generation_id,
                &desired.plan.digest,
            );
            match observation::publish(mounted, op_id, desired.clone(), Some(applied.stamp())).await
            {
                Ok(_) => {
                    switched_this = true;
                    tracing::info!(
                        target: "trove::views",
                        view_key = observation_key(&current.boundary_id),
                        boundary_id = %current.boundary_id,
                        plan_key = observation_key(&desired.plan.digest),
                        "hot-switched derived view rules via serialized publish_derived with zero CRDT writes"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_key = observation_key(&current.boundary_id),
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_fallback_publish",
                        error = crate::mount::file_error_kind(&error),
                        "serialized derived rule switch failed; keeping active generation"
                    );
                }
            }
        }

        if switched_this {
            switched += 1;
        }
    }

    Ok(switched)
}

fn canonical_provider_specs(mut specs: Vec<ProviderViewSpec>) -> Vec<ProviderViewSpec> {
    specs.sort_by(|a, b| a.id.cmp(&b.id));
    specs
}

/// Lightweight fingerprint of all mounted boundaries' authoritative `trove:view`
/// mount state (`enabled`, `mount_plan_digest`) so live disabling, unpublishing,
/// deletion, or subroot changes wake rule reconciliation without thrashing on
/// unrelated media item writes.
async fn mounted_views_fingerprint(
    files: &FileHost,
    mount_id: &str,
) -> Option<Vec<(String, Option<(bool, Option<String>)>)>> {
    let catalog = CatalogStore::open(&files.platform()).await.ok()?;
    let generations = catalog.derived_generations(mount_id).await.ok()?;
    let mut rows: Vec<(String, String, Option<String>)> = generations
        .into_iter()
        .filter(|row| row.phase == DerivedPhase::Current && row.binding.plan.format == FORMAT)
        .map(|row| {
            let item_id = stored_view_item_id(&row.binding.plan);
            (
                row.boundary_id,
                row.binding.input.space.workspace_id,
                item_id,
            )
        })
        .collect();
    rows.sort();
    let mut out = Vec::with_capacity(rows.len());
    for (boundary_id, workspace_id, item_id) in rows {
        let library = trove_core::library::Library::local(files.owner(), &workspace_id);
        let views = library.view_store();
        let state = match item_id {
            Some(id) => match views.get(id).await {
                Ok(record) => Some((
                    record.enabled,
                    record.mount_plan_digest().ok().flatten(),
                )),
                Err(error) if error.code == ErrorCode::NotFound => None,
                Err(_) => return None,
            },
            None => {
                // Unbound boundary: hash all views in the workspace so any change wakes reconcile.
                let page = views.list(String::new(), 128).await.ok()?;
                let mut hasher = blake3::Hasher::new();
                for record in page.entries {
                    hasher.update(record.item_id.as_bytes());
                    hasher.update(&[u8::from(record.enabled)]);
                    if let Ok(Some(digest)) = record.mount_plan_digest() {
                        hasher.update(digest.as_bytes());
                    }
                }
                Some((true, Some(hasher.finalize().to_hex().to_string())))
            }
        };
        out.push((boundary_id, state));
    }
    Some(out)
}

/// Long-running mount maintenance loop watching runtime plugin manifest updates
/// and mounted `trove:view` state changes (`owner.changes()` + `namespace.rule_changes`)
/// to hot-switch, rebind, or withdraw mounted derived views.
pub(crate) async fn maintain(
    files: &FileHost,
    management: &trove_management::Management,
    mounted: &MountHost,
    namespace: &Arc<Namespace>,
    mount_id: &str,
    mut startup_views: tokio::sync::watch::Receiver<bool>,
    stop: CancellationToken,
) -> crate::Result<()> {
    while *startup_views.borrow_and_update() {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            changed = startup_views.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
    }
    let mut changes = files.owner().changes();
    let mut last_providers = canonical_provider_specs(management.provider_views().await);
    let _ = reconcile_mounted_rules_with_providers(
        files,
        mounted,
        namespace,
        mount_id,
        &last_providers,
        &stop,
    )
    .await;
    let mut last_views = mounted_views_fingerprint(files, mount_id).await;

    loop {
        let forced = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            _ = namespace.rule_changes.notified() => true,
            changed = changes.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                if let Err(error) = changes.borrow_and_update().clone() {
                    return Err(error.into());
                }
                false
            }
        };
        let current_providers = canonical_provider_specs(management.provider_views().await);
        let current_views = mounted_views_fingerprint(files, mount_id).await;
        if !forced
            && current_providers == last_providers
            && current_views.is_some()
            && current_views == last_views
        {
            continue;
        }
        last_providers = current_providers;
        if let Err(error) = reconcile_mounted_rules_with_providers(
            files,
            mounted,
            namespace,
            mount_id,
            &last_providers,
            &stop,
        )
        .await
        {
            tracing::warn!(
                target: "trove::views",
                category = "derived_candidate_failed",
                mount_id = %mount_id,
                stage = "rule_switch_maintain",
                error = crate::mount::observation::error_kind(&error),
                "runtime rule hot-switch reconciliation failed; active generations preserved"
            );
        }
        last_views = mounted_views_fingerprint(files, mount_id).await;
    }
}
