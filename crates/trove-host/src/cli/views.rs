//! Startup selection and publication of current `trove:view` mounts.
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    future::Future,
    time::{Duration, Instant},
};
use trove_core::library::Library;
use trove_host::{
    Error, Result, TroveHost,
    mount::{Mounted, derived},
    progress::{ProgressCursor, ProgressEmitter, ProgressUpdate},
};
use weft_core::{ConnectError, ErrorCode};
use weft_mount_catalog::{
    CatalogStore, DerivedGeneration, DerivedPhase, DerivedPlan, OccurrenceId, normalize_name,
};

const STALE_VIEW_OPEN_MAX_ATTEMPTS: usize = 8;

async fn retry_stale_view<T, F, Fut>(
    max_attempts: usize,
    base_delay: Duration,
    mut op: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, StaleViewError>>,
{
    let attempts = max_attempts.max(1);
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match op().await {
            Ok(value) => return Ok(value),
            Err(StaleViewError::Connect(err))
                if err.code == ErrorCode::Aborted && attempt < attempts =>
            {
                tokio::time::sleep(base_delay.saturating_mul(attempt as u32)).await;
            }
            Err(StaleViewError::Connect(err)) => return Err(Error::from(err)),
            Err(StaleViewError::Invalid(msg)) => return Err(Error::Invalid(msg)),
        }
    }
}

enum StaleViewError {
    Connect(ConnectError),
    Invalid(&'static str),
}

impl From<ConnectError> for StaleViewError {
    fn from(error: ConnectError) -> Self {
        Self::Connect(error)
    }
}

const RATED_VIEW_ID: &str = "trove:rated";
const DATE_TYPE_VIEW_ID: &str = "trove:date_type";
const NATIVE_VIEW_ID: &str = "trove:native";
const SIMILAR_MEDIA_VIEW_ID: &str = "trove:similar_media";
const OBJECTS_VIEW_ID: &str = "trove:objects";

fn is_rated_view(name: &str, view_id: Option<&str>) -> bool {
    name.eq_ignore_ascii_case("rated")
        || view_id.is_some_and(|id| {
            id == RATED_VIEW_ID || id.ends_with(":rated") || id.contains(":rated:")
        })
}

fn is_foreground_partitioned_view(name: &str, view_id: Option<&str>) -> bool {
    name.eq_ignore_ascii_case("date-type")
        || name.eq_ignore_ascii_case("native")
        || name.eq_ignore_ascii_case("similar-media")
        || matches!(
            view_id,
            Some(DATE_TYPE_VIEW_ID | NATIVE_VIEW_ID | SIMILAR_MEDIA_VIEW_ID)
        )
}

fn is_objects_view(name: &str, view_id: Option<&str>) -> bool {
    name == "_objects" || view_id == Some(OBJECTS_VIEW_ID)
}

/// Rank views for initial publication and mount startup:
/// 0: lightweight `rated` views publish first,
/// 1: high-frequency partitioned views (`date-type`, `native`) publish ahead of heavy views,
/// 2: `imported-file` and custom background views,
/// 3: heaviest `_objects` view publishes last.
fn publication_priority(name: &str, view_id: Option<&str>) -> u8 {
    if is_rated_view(name, view_id) {
        0
    } else if is_foreground_partitioned_view(name, view_id) {
        1
    } else if is_objects_view(name, view_id) {
        3
    } else {
        2
    }
}

fn order_for_publication<'a>(
    selections: &'a [Selection],
    view_ids: &[Option<String>],
) -> Vec<&'a Selection> {
    let mut indexed: Vec<(usize, &'a Selection, Option<&str>)> = selections
        .iter()
        .enumerate()
        .map(|(idx, selection)| {
            let view_id = view_ids.get(idx).and_then(|id| id.as_deref());
            (idx, selection, view_id)
        })
        .collect();
    indexed.sort_by_key(|(idx, selection, view_id)| {
        (publication_priority(&selection.name, *view_id), *idx)
    });
    indexed
        .into_iter()
        .map(|(_, selection, _)| selection)
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
enum BoundaryAction {
    KeepCurrent,
    HotSwap { current_generation_id: String },
    InitialPublish,
}

fn classify_boundary(
    generations: &[DerivedGeneration],
    boundary_id: &str,
    parent: OccurrenceId,
    name: &str,
    encoded: &DerivedPlan,
) -> Result<BoundaryAction> {
    if let Some(current) = generations.iter().find(|generation| {
        generation.boundary_id == boundary_id && generation.phase == DerivedPhase::Current
    }) {
        // Parent, directory name, format, and directory root stay pinned to the
        // existing mount boundary. A changed compiled plan digest hot-swaps the
        // boundary atomically to a new generation without mutating media items.
        if current.parent != parent
            || current.name != name
            || current.binding.plan.format != encoded.format
            || current.binding.plan.root != encoded.root
        {
            return Err(Error::Invalid(
                "--view differs from its existing mount boundary",
            ));
        }
        if current.binding.plan.digest == encoded.digest {
            return Ok(BoundaryAction::KeepCurrent);
        }
        return Ok(BoundaryAction::HotSwap {
            current_generation_id: current.binding.generation_id.clone(),
        });
    }
    if generations
        .iter()
        .any(|generation| generation.boundary_id == boundary_id)
    {
        return Err(Error::Invalid("view publication is not settled"));
    }
    Ok(BoundaryAction::InitialPublish)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Selection {
    pub(super) item_id: String,
    name: String,
    path: Vec<String>,
}

pub(super) fn parse(values: &[String], manages_files: bool) -> Result<Vec<Selection>> {
    let available = weft_mount_catalog::MAX_DERIVED_BOUNDARIES - usize::from(manages_files);
    if values.len() > available {
        return Err(Error::Invalid(
            "selected views exceed the mount's directory limit",
        ));
    }
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    values
        .iter()
        .map(|value| {
            let (id, name) = value
                .split_once('=')
                .ok_or(Error::Invalid("--view requires ID=NAME"))?;
            let mut components = id.split('/');
            let item_id = uuid::Uuid::parse_str(components.next().unwrap_or_default())
                .map_err(|_| Error::Invalid("--view requires a view Item UUID"))?
                .to_string();
            let path = components
                .map(|component| {
                    if component.is_empty()
                        || component.contains('\\')
                        || component.chars().any(char::is_control)
                    {
                        return Err(Error::Invalid("--view path requires directory components"));
                    }
                    normalize_name(component)
                        .map_err(|_| Error::Invalid("--view path requires directory components"))
                })
                .collect::<Result<Vec<_>>>()?;
            if path.len() > 256 {
                return Err(Error::Invalid("--view path exceeds directory depth"));
            }
            if name.trim().is_empty() || name.contains('\\') || name.chars().any(char::is_control) {
                return Err(Error::Invalid("--view requires a directory component"));
            }
            let name = normalize_name(name)
                .map_err(|_| Error::Invalid("--view requires a directory component"))?;
            if manages_files && name == trove_host::mount::RECENTLY_DELETED_NAME {
                return Err(Error::Invalid(
                    "--view name is reserved for recently deleted files",
                ));
            }
            if !ids.insert(item_id.clone()) {
                return Err(Error::Invalid("duplicate --view Item UUID"));
            }
            if !names.insert(name.clone()) {
                return Err(Error::Invalid("duplicate --view directory name"));
            }
            Ok(Selection {
                item_id,
                name,
                path,
            })
        })
        .collect()
}

pub(super) async fn publish(
    host: &TroveHost,
    mounted: &Mounted,
    workspace_id: &str,
    selections: &[Selection],
    progress: Option<&ProgressEmitter>,
) -> Result<()> {
    if selections.is_empty() {
        // Preserve existing boundaries, but check their renderer digests
        // before handing them back to the incremental refresh worker.
        host.reconcile_view_rules().await?;
        return Ok(());
    }
    let files = host.files();
    let library = Library::local(files.owner(), workspace_id);
    let runtime_providers = host.management().provider_views().await;
    let catalog = CatalogStore::open(&files.platform())
        .await
        .map_err(weft_file_host::Error::from)?;
    let mount_id = &mounted.info.session.mount_id;
    let parent = OccurrenceId(mounted.info.root.entry.occurrence_id);
    let mut generations = catalog
        .derived_generations(mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;

    // Resolve `trove:view` identities and enforce §05 publishability up front so we can
    // unpublish removed views (e.g. `_objects` omitted from `--view`) before
    // publishing foreground views (`rated`, `date-type`, `native`) ahead of
    // heavy views (`imported-file`).
    let mut view_ids = Vec::with_capacity(selections.len());
    let mut selected_boundaries = BTreeSet::new();
    for selection in selections {
        let record = library.view_store().get(selection.item_id.clone()).await?;
        let mount = derived::publishable_mount(&record)?;
        view_ids.push(Some(mount.definition.identity.id.clone()));
        let boundary_id = host
            .management()
            .store
            .reserve_named_uuid(identity_key(
                b"boundary",
                mount_id,
                parent,
                &selection.item_id,
            ))
            .await?;
        selected_boundaries.insert(boundary_id);
    }
    let mut unpublished_any = false;
    for generation in &generations {
        if generation.phase == DerivedPhase::Current
            && generation.parent == parent
            && generation.binding.plan.format == derived::FORMAT
            && !selected_boundaries.contains(&generation.boundary_id)
            && host.unpublish_view(generation.boundary_id.clone()).await?
        {
            tracing::info!(
                target: "trove::views",
                operation = "derived_unpublish",
                view_key = derived::observation_key(&generation.boundary_id),
                generation_key = derived::observation_key(&generation.binding.generation_id),
                "unpublished unselected view boundary"
            );
            unpublished_any = true;
        }
    }
    if unpublished_any {
        generations = catalog
            .derived_generations(mount_id)
            .await
            .map_err(weft_file_host::Error::from)?;
    }
    let ordered = order_for_publication(selections, &view_ids);
    let total = ordered.len();
    let queued = Instant::now();

    for (index, selection) in ordered.into_iter().enumerate() {
        let started = Instant::now();
        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "publishing_views",
                view: Some(&selection.name),
                items_done: index as u64,
                pages_done: total as u64,
                pending: u32::try_from(total - index).unwrap_or(u32::MAX),
                cursor: ProgressCursor::PublishingView {
                    index: index + 1,
                    total,
                    done: false,
                },
            })?;
        }
        let record = library.view_store().get(selection.item_id.clone()).await?;
        let mount = derived::publishable_mount(&record)?;
        let mount_digest = mount.mount_plan_digest()?;
        let merged_providers =
            derived::overlay_runtime_providers(&mount.definition.providers, &runtime_providers);
        let effective_path = derived::compose_effective_path(&mount.subroot, &selection.path);
        let (plan, directory) = retry_stale_view(
            STALE_VIEW_OPEN_MAX_ATTEMPTS,
            Duration::from_millis(50),
            || {
                let library = &library;
                let effective_path = &effective_path;
                let mount_subroot = &mount.subroot;
                let merged_providers = &merged_providers;
                async move {
                    let views = library.view_store();
                    let map_subroot_err = |err: ConnectError| {
                        if err.code == ErrorCode::NotFound {
                            StaleViewError::Invalid("--view path does not exist")
                        } else if err.code == ErrorCode::FailedPrecondition {
                            StaleViewError::Invalid("--view path is not a directory")
                        } else {
                            StaleViewError::Connect(err)
                        }
                    };
                    let (plan, mut directory) = views
                        .open_mount_effective_root(
                            selection.item_id.clone(),
                            Some(merged_providers.as_slice()),
                        )
                        .await
                        .map_err(map_subroot_err)?;
                    if effective_path != mount_subroot {
                        directory = views
                            .resolve_subroot(&plan, effective_path)
                            .await
                            .map_err(map_subroot_err)?;
                    }
                    Ok((plan, directory))
                }
            },
        )
        .await?;
        let encoded = derived::mount_plan_for_view(
            &plan,
            &directory,
            &selection.item_id,
            &mount.subroot,
            &selection.path,
        )
        .map_err(weft_file_host::Error::from)?;
        let boundary_id = host
            .management()
            .store
            .reserve_named_uuid(identity_key(
                b"boundary",
                mount_id,
                parent,
                &selection.item_id,
            ))
            .await?;
        // Clean up any orphaned `phase='preparing'` rows strictly scoped to this
        // boundary (safe even when `Current` exists because `MountHost` holds the
        // per-boundary lock non-blockingly and skips active compilations).
        let has_preparing = generations
            .iter()
            .any(|row| row.boundary_id == boundary_id && row.phase == DerivedPhase::Preparing);
        if has_preparing && host.cleanup_orphan_view_preparations(&boundary_id).await? > 0 {
            generations = catalog
                .derived_generations(mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
        }
        // If this exact persisted `trove:view` boundary changed its effective subroot,
        // withdraw the old root first so a fresh generation with the new root can publish.
        let mut rebind_previous_gen = None;
        if let Some(previous_root_row) = generations.iter().find(|row| {
            row.boundary_id == boundary_id
                && row.phase == DerivedPhase::Current
                && row.parent == parent
                && row.name == selection.name
                && row.binding.plan.format == derived::FORMAT
                && row.binding.plan.root != encoded.root
                && derived::stored_view_item_id(&row.binding.plan).as_deref()
                    == Some(selection.item_id.as_str())
        }) {
            let prev_gen_id = previous_root_row.binding.generation_id.clone();
            if host.unpublish_view(boundary_id.clone()).await? {
                rebind_previous_gen = Some(prev_gen_id);
                generations = catalog
                    .derived_generations(mount_id)
                    .await
                    .map_err(weft_file_host::Error::from)?;
            }
        }
        let desired_mount = weft_mount_catalog::DerivedMount {
            boundary_id: boundary_id.clone(),
            parent,
            name: selection.name.clone(),
            plan: encoded.clone(),
        };
        let view_key = derived::observation_key(&boundary_id);
        let current = generations
            .iter()
            .find(|row| row.boundary_id == boundary_id && row.phase == DerivedPhase::Current);
        let can_defer = current
            .is_some_and(|row| derived::can_defer_startup_rule_switch(&row.binding.plan, &plan));
        let generation_key =
            current.map(|row| derived::observation_key(&row.binding.generation_id));
        let change_head = current.map(|row| row.binding.input.version.change_head);
        let action_label = match classify_boundary(
            &generations,
            &boundary_id,
            parent,
            &selection.name,
            &encoded,
        )? {
            BoundaryAction::KeepCurrent => "keep_current",
            BoundaryAction::HotSwap {
                current_generation_id,
            } => {
                let previous = current.ok_or(Error::Invalid("view has no current generation"))?;
                match host.resume_startup_view(previous, &desired_mount).await? {
                    None => "keep_current",
                    Some(_) if can_defer => {
                        host.notify_view_rule_change();
                        "defer_rule_switch"
                    }
                    Some(stamp) => {
                        let operation_id = host
                            .management()
                            .store
                            .reserve_named_uuid(swap_operation_key(
                                mount_id,
                                parent,
                                &boundary_id,
                                &current_generation_id,
                                &encoded.digest,
                            ))
                            .await?;
                        host.publish_view(derived::Publication {
                            operation_id,
                            boundary_id,
                            parent,
                            name: selection.name.clone(),
                            plan,
                            directory,
                            expected: Some(stamp),
                            view_item_id: Some(selection.item_id.clone()),
                            subroot: mount.subroot.clone(),
                            selection_path: selection.path.clone(),
                        })
                        .await?;
                        "hot_swap"
                    }
                }
            }
            BoundaryAction::InitialPublish => {
                let operation_key = match &rebind_previous_gen {
                    Some(prev_gen_id) => swap_operation_key(
                        mount_id,
                        parent,
                        &boundary_id,
                        prev_gen_id,
                        &encoded.digest,
                    ),
                    None => identity_key(b"publication", mount_id, parent, &selection.item_id),
                };
                host.publish_view(derived::Publication {
                    operation_id: host
                        .management()
                        .store
                        .reserve_named_uuid(operation_key)
                        .await?,
                    boundary_id,
                    parent,
                    name: selection.name.clone(),
                    plan,
                    directory,
                    expected: None,
                    view_item_id: Some(selection.item_id.clone()),
                    subroot: mount.subroot.clone(),
                    selection_path: selection.path.clone(),
                })
                .await?;
                if rebind_previous_gen.is_some() {
                    "rebind_subroot"
                } else {
                    "initial_publish"
                }
            }
        };
        tracing::info!(
            target: "trove::views",
            operation = "derived_startup",
            view = derived::view_category(&mount.definition.identity.id),
            view_key, previous_generation_key = generation_key, previous_change_head = change_head,
            plan_key = derived::observation_key(&encoded.digest),
            mount_plan_key = derived::observation_key(&mount_digest),
            queue_ms = started.duration_since(queued).as_millis(),
            action = action_label,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            order_index = index + 1,
            total_views = total,
            "resolved startup view boundary"
        );
        if let Some(emitter) = progress {
            emitter.emit(ProgressUpdate {
                phase: "publishing_views",
                view: Some(&selection.name),
                items_done: (index + 1) as u64,
                pages_done: total as u64,
                pending: u32::try_from(total - index - 1).unwrap_or(u32::MAX),
                cursor: ProgressCursor::PublishingView {
                    index: index + 1,
                    total,
                    done: true,
                },
            })?;
        }
    }
    Ok(())
}

fn identity_key(domain: &[u8], mount_id: &str, parent: OccurrenceId, item_id: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"trove-daemon:view:v1\0");
    for part in [domain, mount_id.as_bytes(), item_id.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(parent.0.to_be_bytes());
    digest.finalize().into()
}

fn swap_operation_key(
    mount_id: &str,
    parent: OccurrenceId,
    boundary_id: &str,
    current_generation_id: &str,
    target_digest: &str,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"trove-daemon:view:swap:v1\0");
    for part in [
        mount_id.as_bytes(),
        boundary_id.as_bytes(),
        current_generation_id.as_bytes(),
        target_digest.as_bytes(),
    ] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(parent.0.to_be_bytes());
    digest.finalize().into()
}

#[cfg(test)]
#[path = "views/tests.rs"]
mod tests;
