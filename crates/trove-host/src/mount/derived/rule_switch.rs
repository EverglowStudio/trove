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
        GroupBinding, GroupValue, Operation, ProviderViewSpec, SavedView, read::ViewReadState,
    },
};
use weft_file_host::{FileHost, mount::MountHost};
use weft_mount_catalog::{
    CatalogError, CatalogResult, CatalogStore, DerivedGeneration, DerivedMount, DerivedPhase,
    DerivedReuse, GenerationRootRef, OccurrenceId,
};
use weft_storage::items::ItemReadVersion;

const MAX_RULE_SWITCH_RETRIES: usize = 3;
const MAX_PROMOTE_STEPS: usize = 64;
const MAX_PRUNE_BATCHES: usize = 64;

/// Overlay live runtime plugin `ProviderViewSpec`s onto an authoritative base
/// provider list (from the CRDT `SavedView` definition) in canonical `id` order.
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

/// Resolve the authoritative CRDT base `ProviderViewSpec` list for a mounted
/// preset view by reading its matching `SavedView` from CRDT storage.
///
/// Returns `Ok(None)` for inline (non-preset) views so runtime plugin updates
/// never disturb inline views.
async fn resolve_preset_base_providers(
    files: &FileHost,
    old_plan: &ViewPlan,
) -> std::result::Result<Option<Vec<ProviderViewSpec>>, ConnectError> {
    let as_saved = SavedView {
        item_id: String::new(),
        definition: old_plan.definition.clone(),
        matching: old_plan.matching.clone(),
        enabled: true,
    };
    let Some(kind) = as_saved.preset_kind() else {
        return Ok(None);
    };

    let library =
        trove_core::library::Library::local(files.owner(), &old_plan.root.library.workspace_id);
    let saved_views = library.saved_views();
    for attempt in 0..3usize {
        let mut after = String::new();
        let mut matches: Vec<Vec<ProviderViewSpec>> = Vec::new();
        let mut retry = false;
        loop {
            match saved_views.list(after, 128).await {
                Ok(page) => {
                    for saved in page.entries {
                        if saved.preset_kind() == Some(kind)
                            && saved.definition.identity == old_plan.definition.identity
                            && saved.definition.query == old_plan.definition.query
                            && saved.definition.unit == old_plan.definition.unit
                            && saved.definition.dates == old_plan.definition.dates
                            && saved.definition.minimum_date == old_plan.definition.minimum_date
                            && saved.definition.order == old_plan.definition.order
                            && saved.matching == old_plan.matching
                        {
                            matches.push(saved.definition.providers);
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
                    return Ok(Some(Vec::new()));
                }
                Err(error) => return Err(error),
            }
        }
        if retry {
            tokio::task::yield_now().await;
            continue;
        }
        if matches.len() == 1
            || (matches.len() > 1 && matches.windows(2).all(|pair| pair[0] == pair[1]))
        {
            return Ok(Some(matches.remove(0)));
        }
        return Ok(Some(Vec::new()));
    }
    Err(ConnectError::aborted(
        "saved view listing contended during rule reconciliation",
    ))
}

/// Rebuild a `ViewPlan` against runtime plugin manifest specs via
/// `SavedView::compile_with_runtime_providers` with zero CRDT writes.
/// Preset views re-expand in canonical provider-id order while preserving user
/// overrides; inline views remain untouched.
pub fn with_runtime_providers(
    plan: &ViewPlan,
    providers: &[ProviderViewSpec],
) -> CatalogResult<ViewPlan> {
    let saved = SavedView {
        item_id: String::new(),
        definition: plan.definition.clone(),
        matching: plan.matching.clone(),
        enabled: true,
    };
    let state = ViewReadState {
        space: plan.root.library.clone(),
        version: ItemReadVersion {
            epoch: plan.generation.epoch.clone(),
            change_head: plan.generation.change_head,
        },
    };
    saved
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
    if !old_plan.has_partitioned_native(root)
        || !new_plan.has_partitioned_native(root)
        || *root != old_plan.root
        || *root != new_plan.root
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
    if changed_providers.is_empty() {
        return Ok(None);
    }

    let mut dirty_directories = BTreeSet::new();
    let mut dirty_subtrees = BTreeSet::new();
    dirty_directories.insert(encoded_root_key.to_vec());

    for plan in [old_plan, new_plan] {
        let Some((reg_node_id, reg_branches, unreg_node_id, unreg_next_id)) =
            native_branch_layout(plan)
        else {
            return Ok(None);
        };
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

fn native_branch_layout(
    plan: &ViewPlan,
) -> Option<(&str, &[trove_core::library::views::Branch], &str, &str)> {
    let Operation::Branch {
        branches: root_arms,
        directories: false,
    } = &plan.definition.tree.operation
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
        next: unknown_next, ..
    } = &unregistered_arm.next.operation
    else {
        return None;
    };
    Some((
        registered_arm.next.id.as_str(),
        provider_branches.as_slice(),
        unregistered_arm.next.id.as_str(),
        unknown_next.id.as_str(),
    ))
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
                    view_name = %row.name,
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

    let old_plan = decode_plan(&current.binding.plan)?;
    let root: DirectoryKey = decode(&current.binding.plan.root.key, MAX_DERIVED_KEY_BYTES)?;
    let reuse_sets = native_rule_switch_reuse(&old_plan, new_plan, &root, &desired.plan.root.key)?;

    let _use = files
        .files()
        .acquire_use()
        .await
        .map_err(|_| CatalogError::Closed)?;
    let snapshot = namespace
        .pin(&desired.plan, &current.binding.input.space)
        .await?;
    let preparing = catalog
        .begin_derived_using(mount_id, desired, snapshot.as_ref())
        .await?;
    let gen_id = preparing.binding.generation_id.clone();
    let active_guard = namespace.track_active_generation(gen_id.clone());

    let completion = async {
        let rebound = new_plan
            .with_input_version(
                &preparing.binding.input.space,
                &preparing.binding.input.version,
            )
            .map_err(catalog_error)?;
        let prepared_plan = saved_plan(&rebound, &root)?;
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
    // Foreground views (`rated`, `date-type`, `native`) hot-switch before heavy background views.
    current_boundaries.sort_by_key(|row| {
        (
            view_refresh_priority(&row.binding.plan),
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

        for _attempt in 0..MAX_RULE_SWITCH_RETRIES {
            let Some(current) = catalog
                .current_derived_generation(mount_id, &initial.boundary_id)
                .await
                .map_err(weft_file_host::Error::from)?
            else {
                break;
            };
            let Ok(old_plan) = decode_plan(&current.binding.plan) else {
                break;
            };
            let Ok(root) =
                decode::<DirectoryKey>(&current.binding.plan.root.key, MAX_DERIVED_KEY_BYTES)
            else {
                break;
            };
            let base_providers = match resolve_preset_base_providers(files, &old_plan).await {
                Ok(Some(base)) => base,
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_resolve_saved_view",
                        error = %error,
                        "failed to resolve saved preset view for rule switch; keeping active generation"
                    );
                    break;
                }
            };
            let effective = overlay_runtime_providers(&base_providers, runtime_providers);
            let new_plan = match with_runtime_providers(&old_plan, &effective) {
                Ok(plan) => plan,
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_plan",
                        error = %error,
                        "runtime provider view plan compilation failed; keeping active generation"
                    );
                    break;
                }
            };
            if new_plan.node(&root).is_err() {
                tracing::warn!(
                    target: "trove::views",
                    category = "derived_candidate_failed",
                    view_name = %current.name,
                    boundary_id = %current.boundary_id,
                    generation = %current.binding.generation_id,
                    stage = "rule_switch_root",
                    error = "mounted boundary root no longer exists in updated runtime provider rules",
                    "runtime provider update removed mounted subdirectory root; keeping active generation"
                );
                break;
            }
            let encoded = match saved_plan(&new_plan, &root) {
                Ok(encoded) => encoded,
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_encode",
                        error = %error,
                        "runtime provider view plan encoding failed; keeping active generation"
                    );
                    break;
                }
            };
            let desired = DerivedMount {
                boundary_id: current.boundary_id.clone(),
                parent: current.parent,
                name: current.name.clone(),
                plan: encoded,
            };
            match catalog.derived_rule_switch_needed(mount_id, &desired).await {
                Ok(false) => break,
                Ok(true) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_check",
                        error = %error,
                        "derived_rule_switch_needed failed; keeping active generation"
                    );
                    break;
                }
            }

            last_desired = Some((current.clone(), desired.clone()));
            match prepare_rule_switch_candidate(
                &catalog, files, namespace, mount_id, &current, &desired, &new_plan, stop,
            )
            .await
            {
                Ok(None) => break,
                Ok(Some(_root_ref)) => {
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
                            view_name = %current.name,
                            boundary_id = %current.boundary_id,
                            digest = %desired.plan.digest,
                            "hot-switched derived view rules with zero CRDT writes"
                        );
                    }
                    break;
                }
                Err(CatalogError::Conflict | CatalogError::StaleDirectory) => {
                    contended = true;
                    tokio::task::yield_now().await;
                }
                Err(CatalogError::Closed) if stop.is_cancelled() => break,
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_compile",
                        error = %error,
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
            match mounted
                .publish_derived(op_id, desired.clone(), Some(applied.stamp()))
                .await
            {
                Ok(_) => {
                    switched_this = true;
                    tracing::info!(
                        target: "trove::views",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        digest = %desired.plan.digest,
                        "hot-switched derived view rules via serialized publish_derived with zero CRDT writes"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        target: "trove::views",
                        category = "derived_candidate_failed",
                        view_name = %current.name,
                        boundary_id = %current.boundary_id,
                        generation = %current.binding.generation_id,
                        stage = "rule_switch_fallback_publish",
                        error = %error,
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

/// Long-running mount maintenance loop watching runtime plugin manifest updates
/// (`owner.changes()` + `namespace.rule_changes`) and hot-switching mounted
/// derived views with ZERO CRDT writes.
pub(crate) async fn maintain(
    files: &FileHost,
    management: &trove_management::Management,
    mounted: &MountHost,
    namespace: &Arc<Namespace>,
    mount_id: &str,
    stop: CancellationToken,
) -> crate::Result<()> {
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
        if !forced && current_providers == last_providers {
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
                error = %error,
                "runtime rule hot-switch reconciliation failed; active generations preserved"
            );
        }
    }
}
