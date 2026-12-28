//! CRUD, reference validation, mount compilation, diff preview, and Save-As over `trove:view` Items.

use super::{
    CREATED_VIEW, DirectoryKey, ProviderViewSpec, VIEW_DEFINITION_PROPERTY, VIEW_ENABLED_PROPERTY,
    VIEW_TYPE, ViewLookup, ViewLookupRequest, ViewMountSpec, ViewPage, ViewPageRequest, ViewPlan,
    ViewRecord, ViewRecordList, ViewSource, ViewSpec, ViewTarget, Views, codec,
    executor::PageNames, plan, read::ViewReadState, schema::view_schema,
};
use crate::library::{
    Item, ItemContentKind, ItemFilter, ItemMutation, ItemMutationResult, ItemQuery, ItemQueryScope,
    ItemRef, ItemVersion, Library,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{
    ConnectError,
    items::{ItemCommandIntent, ItemPropertyMutation, ItemPropertyValue},
};

const MAX_REFERENCE_CHAIN_DEPTH: usize = 8;
const MAX_DIFF_PREVIEW_ENTRIES: usize = 256;
const VIEW_CREATE_INTENT_OP: &str = "trove:view:create";

fn view_create_intent(spec: &ViewSpec, enabled: bool) -> Result<ItemCommandIntent, ConnectError> {
    let encoded = codec::encode(spec)?;
    let mut hasher = blake3::Hasher::new();
    serde_json::to_writer(&mut hasher, &(&encoded.title, &encoded.value, enabled))
        .map_err(|_| ConnectError::invalid_argument("invalid view create intent"))?;
    Ok(ItemCommandIntent {
        operation: VIEW_CREATE_INTENT_OP.into(),
        content_digest: *hasher.finalize().as_bytes(),
    })
}

/// Result of `ViewStore::save_as`, containing the newly created Item ID, decoded
/// record (with `mount` stripped), and durable mutation receipt.
#[derive(Clone, Debug, PartialEq)]
pub struct SaveAsResult {
    pub item_id: String,
    pub record: ViewRecord,
    pub receipt: ItemMutationResult,
}

/// Bounded preview of directory-mount impact before committing an edit to a `trove:view`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MountDiffPreview {
    pub current_digest: Option<String>,
    pub proposed_digest: Option<String>,
    pub mount_changed: bool,
    pub publish_changed: bool,
    pub added_paths: Vec<String>,
    pub removed_paths: Vec<String>,
    pub renamed_paths: Vec<(String, String)>,
    pub conflicts: Vec<String>,
    pub truncated: bool,
    pub requires_confirmation: bool,
}

/// Borrows the `Library`; owns no database pool, background task, or local projection table.
pub struct ViewStore<'a> {
    library: &'a Library,
}

impl<'a> ViewStore<'a> {
    pub(crate) fn new(library: &'a Library) -> Self {
        Self { library }
    }

    /// Install the `trove:view:schema:v1` declarations idempotently.
    pub async fn initialize(&self) -> Result<ItemMutationResult, ConnectError> {
        self.library
            .client
            .item_apply(view_schema().command(self.library.space())?)
            .await
    }

    /// Validate and persist a new `trove:view` Metadata Item.
    /// Retrying the same `command_id`, `expected_version`, and payload returns the original UUID
    /// and records an intent-bound durable receipt queryable via [`Self::create_receipt`].
    pub async fn create(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        spec: ViewSpec,
        enabled: bool,
    ) -> Result<ItemMutationResult, ConnectError> {
        Box::pin(async move {
            spec.validate()?;
            Box::pin(self.validate_references(&spec, None)).await?;
            let intent = view_create_intent(&spec, enabled)?;
            let encoded = codec::encode(&spec)?;
            let properties = codec::properties(&encoded, enabled);
            codec::check_properties_size(&properties)?;
            let applied = self
                .library
                .apply_intent(
                    command_id,
                    expected_version,
                    vec![
                        ItemMutation::Create {
                            temp_id: CREATED_VIEW.into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![VIEW_TYPE.into()],
                            title: encoded.title,
                            properties: [(VIEW_ENABLED_PROPERTY.into(), enabled.into())].into(),
                            file: None,
                        },
                        definition_mutation(ItemRef::Temp(CREATED_VIEW.into()), encoded.value),
                    ],
                    intent,
                    Vec::new(),
                )
                .await?;
            Ok(applied.mutation)
        })
        .await
    }

    /// Read-only durable receipt lookup for a previously submitted [`Self::create`] command.
    ///
    /// NEVER mutates the library or creates a new view:
    /// - Returns `Ok(Some(receipt))` if `command_id` was durably applied for `(spec, enabled)`.
    /// - Returns `Ok(None)` if `command_id` has not been applied on the store.
    /// - Returns `Err(ErrorCode::Aborted)` if `command_id` is bound to a conflicting intent.
    pub async fn create_receipt(
        &self,
        command_id: &str,
        spec: &ViewSpec,
        enabled: bool,
    ) -> Result<Option<ItemMutationResult>, ConnectError> {
        if command_id.trim().is_empty() {
            return Err(ConnectError::invalid_argument(
                "view create receipt requires non-empty command_id",
            ));
        }
        spec.validate()?;
        let intent = view_create_intent(spec, enabled)?;
        let Some(replayed) = self
            .library
            .command_intent_receipt(command_id.to_owned(), intent)
            .await?
        else {
            return Ok(None);
        };
        if replayed.mutation.receipt.applied && replayed.mutation.receipt.durable {
            Ok(Some(replayed.mutation))
        } else {
            Ok(None)
        }
    }

    /// Replace the exact `ViewSpec` and `enabled` flag on an existing `trove:view` Item,
    /// enforcing optimistic concurrency via `expected_version` while preserving the Item UUID,
    /// catalog title, other types, and unrelated properties. Can repair a malformed payload.
    pub async fn replace(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        record: ViewRecord,
    ) -> Result<ItemMutationResult, ConnectError> {
        Box::pin(async move {
            let ViewRecord {
                item_id,
                spec,
                enabled,
            } = record;
            spec.validate()?;
            Box::pin(self.validate_references(&spec, Some(&item_id))).await?;
            let encoded = codec::encode(&spec)?;
            let mut item = self.item(item_id.clone()).await?;
            item.properties.extend(codec::properties(&encoded, enabled));
            codec::check_properties_size(&item.properties)?;
            self.library
                .apply(
                    command_id,
                    expected_version,
                    vec![
                        definition_mutation(ItemRef::Id(item_id.clone()), encoded.value),
                        enabled_mutation(item_id, enabled),
                    ],
                )
                .await
        })
        .await
    }

    /// Decode one live `trove:view` record strictly without legacy fallback.
    pub async fn get(&self, item_id: String) -> Result<ViewRecord, ConnectError> {
        let item = self.item(item_id).await?;
        if !item.summary.alive {
            return Err(ConnectError::not_found("view was removed"));
        }
        codec::decode(item)
    }

    /// Decode one live `trove:view` record using live runtime plugin manifests for preset
    /// mounts while leaving inline mounts untouched and performing zero CRDT writes.
    pub async fn get_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<ViewRecord, ConnectError> {
        let item = self.item(item_id).await?;
        if !item.summary.alive {
            return Err(ConnectError::not_found("view was removed"));
        }
        codec::decode_with_runtime_providers(item, Some(runtime_providers))
    }

    /// List up to 128 validated `trove:view` records at a consistent snapshot.
    /// Any library mutation during hydration aborts the page cleanly.
    pub async fn list(&self, after: String, limit: u32) -> Result<ViewRecordList, ConnectError> {
        plan::page_limit(&after, limit)?;
        let before = self.library.state().await?;
        let page = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![VIEW_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                limit,
            )
            .await?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            entries.push(self.get(entry.item.id).await?);
        }
        let after_state = self.library.state().await?;
        if before.key != after_state.key
            || before.epoch != after_state.epoch
            || before.change_head != after_state.change_head
        {
            return Err(plan::stale());
        }
        Ok(ViewRecordList {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    /// Toggle `trove:view:enabled` without rewriting `trove:view:definition` or unrelated
    /// properties. Validates the existing definition and the exact 16 KiB property budget.
    pub async fn set_enabled(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        item_id: String,
        enabled: bool,
    ) -> Result<ItemMutationResult, ConnectError> {
        let mut item = self.item(item_id.clone()).await?;
        codec::decode(item.clone())?;
        item.properties
            .insert(VIEW_ENABLED_PROPERTY.into(), enabled.into());
        codec::check_properties_size(&item.properties)?;
        self.library
            .apply(
                command_id,
                expected_version,
                vec![enabled_mutation(item_id, enabled)],
            )
            .await
    }

    /// Delete a `trove:view` Item using normal Item tombstone semantics.
    /// Malformed view payloads can still be removed without decoding them.
    pub async fn remove(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        item_id: String,
    ) -> Result<ItemMutationResult, ConnectError> {
        self.item(item_id.clone()).await?;
        self.library
            .apply(
                command_id,
                expected_version,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(item_id),
                }],
            )
            .await
    }

    /// Validate that any `ViewSource::Directory { view_id: Some(ref_id), .. }` reference
    /// resolves to an accessible, alive `trove:view` exposing a mount without cycles.
    pub async fn validate_references(
        &self,
        spec: &ViewSpec,
        self_item_id: Option<&str>,
    ) -> Result<(), ConnectError> {
        let ViewSource::Directory {
            view_id: Some(target_id),
            ..
        } = &spec.source
        else {
            return Ok(());
        };
        let mut visited = BTreeSet::new();
        if let Some(self_id) = self_item_id {
            visited.insert(self_id.to_owned());
        }
        let mut current_id = target_id.clone();
        for _ in 0..MAX_REFERENCE_CHAIN_DEPTH {
            if !visited.insert(current_id.clone()) {
                return Err(ConnectError::invalid_argument(
                    "source.view_id: cyclic directory view reference detected",
                ));
            }
            let target = self.get(current_id.clone()).await.map_err(|err| {
                if err.code == weft_core::ErrorCode::NotFound {
                    ConnectError::not_found(format!(
                        "source.view_id: referenced directory view `{current_id}` not found"
                    ))
                } else {
                    err
                }
            })?;
            if target.spec.mount.is_some() {
                return Ok(());
            }
            if let ViewSource::Directory {
                view_id: Some(next_id),
                ..
            } = target.spec.source
            {
                current_id = next_id;
                continue;
            }
            return Err(ConnectError::invalid_argument(format!(
                "source.view_id: referenced view `{current_id}` does not expose a directory mount"
            )));
        }
        Err(ConnectError::invalid_argument(
            "source.view_id: directory view reference chain exceeds maximum depth",
        ))
    }

    /// Resolve a `trove:view` (direct mount or `Directory { view_id: Some(..) }` reference)
    /// into its underlying `ViewMountSpec` and composed subroot components.
    pub async fn resolve_mount_spec(
        &self,
        item_id: String,
        runtime_providers: Option<&[ProviderViewSpec]>,
    ) -> Result<(ViewMountSpec, Vec<String>), ConnectError> {
        let mut visited = BTreeSet::new();
        let mut current_id = item_id;
        let mut subroot_suffixes: Vec<Vec<String>> = Vec::new();
        for _ in 0..=MAX_REFERENCE_CHAIN_DEPTH {
            if !visited.insert(current_id.clone()) {
                return Err(ConnectError::invalid_argument(
                    "cyclic directory view reference detected",
                ));
            }
            let record = match runtime_providers {
                Some(providers) => {
                    self.get_with_runtime_providers(current_id.clone(), providers)
                        .await?
                }
                None => self.get(current_id.clone()).await?,
            };
            if let Some(mount) = record.spec.mount {
                let mut full_subroot = mount.subroot.clone();
                for suffix in subroot_suffixes.into_iter().rev() {
                    if suffix == full_subroot {
                        continue;
                    }
                    if !full_subroot.is_empty() && suffix.starts_with(&full_subroot) {
                        full_subroot = suffix;
                    } else {
                        full_subroot.extend(suffix);
                    }
                }
                return Ok((mount, full_subroot));
            }
            if let ViewSource::Directory {
                view_id: Some(next_id),
                subroot,
            } = record.spec.source
            {
                if !subroot.is_empty() {
                    subroot_suffixes.push(subroot);
                }
                current_id = next_id;
                continue;
            }
            return Err(ConnectError::failed_precondition(
                "view does not have a directory mount specification",
            ));
        }
        Err(ConnectError::invalid_argument(
            "directory view reference chain exceeds maximum depth",
        ))
    }

    /// Open a view's directory mount plan bound to the current local read version.
    pub async fn open_mount(&self, item_id: String) -> Result<ViewPlan, ConnectError> {
        self.open_mount_plan(item_id, None)
            .await
            .map(|(plan, _)| plan)
    }

    /// Open a view's directory mount plan, hot-switching preset provider rules to
    /// `runtime_providers` in canonical provider-id order with zero CRDT writes.
    pub async fn open_mount_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<ViewPlan, ConnectError> {
        self.open_mount_plan(item_id, Some(runtime_providers))
            .await
            .map(|(plan, _)| plan)
    }

    /// Open a view's directory mount plan and resolve its effective subroot boundary.
    pub async fn open_mount_effective_root(
        &self,
        item_id: String,
        runtime_providers: Option<&[ProviderViewSpec]>,
    ) -> Result<(ViewPlan, DirectoryKey), ConnectError> {
        self.open_mount_inner(item_id, runtime_providers).await
    }

    /// Compile an unpersisted `ViewMountSpec` against the current library read state and
    /// verify that `subroot` resolves to an existing directory (failing closed with
    /// `NotFound` or `FailedPrecondition` when missing or pointing to a file).
    /// Performs zero writes.
    pub async fn validate_mount_subroot(
        &self,
        mount: &ViewMountSpec,
        subroot: &[String],
    ) -> Result<(ViewPlan, DirectoryKey), ConnectError> {
        Box::pin(async move {
            let state = self.library.state().await?;
            let plan = ViewPlan::from_compiled(
                mount.definition.clone(),
                mount.matching.clone(),
                &ViewReadState {
                    space: state.key.clone(),
                    version: (&state).into(),
                },
            )?;
            let effective_root = Box::pin(self.resolve_subroot(&plan, subroot)).await?;
            plan.check_generation(&self.library.state().await?)?;
            Ok((plan, effective_root))
        })
        .await
    }

    async fn open_mount_plan(
        &self,
        item_id: String,
        runtime_providers: Option<&[ProviderViewSpec]>,
    ) -> Result<(ViewPlan, Vec<String>), ConnectError> {
        Box::pin(async move {
            let state = self.library.state().await?;
            let (mount, subroot) =
                Box::pin(self.resolve_mount_spec(item_id, runtime_providers)).await?;
            let plan = ViewPlan::from_compiled(
                mount.definition,
                mount.matching,
                &ViewReadState {
                    space: state.key.clone(),
                    version: (&state).into(),
                },
            )?;
            plan.check_generation(&self.library.state().await?)?;
            Ok((plan, subroot))
        })
        .await
    }

    async fn open_mount_inner(
        &self,
        item_id: String,
        runtime_providers: Option<&[ProviderViewSpec]>,
    ) -> Result<(ViewPlan, DirectoryKey), ConnectError> {
        Box::pin(async move {
            let (plan, subroot) =
                Box::pin(self.open_mount_plan(item_id, runtime_providers)).await?;
            let effective_root = Box::pin(self.resolve_subroot(&plan, &subroot)).await?;
            plan.check_generation(&self.library.state().await?)?;
            Ok((plan, effective_root))
        })
        .await
    }

    /// Walk `subroot` components from `plan.root` using exact directory lookups.
    /// Fails closed with `NotFound` when any component is missing — never falls back to root.
    pub async fn resolve_subroot(
        &self,
        plan: &ViewPlan,
        subroot: &[String],
    ) -> Result<DirectoryKey, ConnectError> {
        let mut dir = plan.root.clone();
        if subroot.is_empty() {
            return Ok(dir);
        }
        let views = Views::from_saved(self.library, plan.clone())?;
        for component in subroot {
            let lookup = Box::pin(views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: dir.clone(),
                generation: plan.generation.clone(),
                name: component.clone(),
            }))
            .await?;
            match lookup.entry.map(|entry| entry.target) {
                Some(ViewTarget::Directory { key }) => {
                    dir = key;
                }
                Some(ViewTarget::File { .. }) => {
                    return Err(ConnectError::failed_precondition(format!(
                        "subroot component `{component}` resolved to a file, not a directory"
                    )));
                }
                None => {
                    return Err(ConnectError::not_found(format!(
                        "subroot directory `{component}` not found"
                    )));
                }
            }
        }
        Ok(dir)
    }

    /// Page one directory inside a view's mount plan, strictly enforcing its effective subroot boundary.
    pub async fn page_mount(
        &self,
        item_id: String,
        request: ViewPageRequest,
    ) -> Result<ViewPage, ConnectError> {
        self.page_mount_inner(item_id, request, PageNames::Mount)
            .await
    }

    /// Browse by entry identity and directory key. Display titles may repeat
    /// and must never be used as lookup components.
    pub async fn page_directory_for_display(
        &self,
        item_id: String,
        request: ViewPageRequest,
    ) -> Result<ViewPage, ConnectError> {
        self.page_mount_inner(item_id, request, PageNames::Display)
            .await
    }

    async fn page_mount_inner(
        &self,
        item_id: String,
        request: ViewPageRequest,
        names: PageNames,
    ) -> Result<ViewPage, ConnectError> {
        plan::page_limit(&request.after, request.limit)?;
        let (plan, effective_root) = Box::pin(self.open_mount_inner(item_id, None)).await?;
        plan.validate_descendant(&effective_root, &request.directory)?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.page_inner(request, names)).await
    }

    /// Page one directory inside a view's mount plan using runtime provider manifests,
    /// strictly enforcing its effective subroot boundary.
    pub async fn page_mount_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
        request: ViewPageRequest,
    ) -> Result<ViewPage, ConnectError> {
        plan::page_limit(&request.after, request.limit)?;
        let (plan, effective_root) =
            Box::pin(self.open_mount_inner(item_id, Some(runtime_providers))).await?;
        plan.validate_descendant(&effective_root, &request.directory)?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.page(request)).await
    }

    /// Lookup one entry by exact name inside a view's mount plan, strictly enforcing its effective subroot boundary.
    pub async fn lookup_mount(
        &self,
        item_id: String,
        request: ViewLookupRequest,
    ) -> Result<ViewLookup, ConnectError> {
        let (plan, effective_root) = Box::pin(self.open_mount_inner(item_id, None)).await?;
        plan.validate_descendant(&effective_root, &request.directory)?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.lookup(request)).await
    }

    /// Lookup one entry by exact name inside a view's mount plan using runtime provider manifests,
    /// strictly enforcing its effective subroot boundary.
    pub async fn lookup_mount_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
        request: ViewLookupRequest,
    ) -> Result<ViewLookup, ConnectError> {
        let (plan, effective_root) =
            Box::pin(self.open_mount_inner(item_id, Some(runtime_providers))).await?;
        plan.validate_descendant(&effective_root, &request.directory)?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.lookup(request)).await
    }

    /// Preview the mount-level impact of replacing `item_id` with `proposed`.
    /// Performs zero CRDT writes and guarantees presentation-only edits report
    /// `mount_changed: false` and `requires_confirmation: false`.
    pub async fn preview_mount_diff(
        &self,
        item_id: String,
        proposed: &ViewSpec,
        runtime_providers: Option<&[ProviderViewSpec]>,
    ) -> Result<MountDiffPreview, ConnectError> {
        proposed.validate()?;
        self.validate_references(proposed, Some(&item_id)).await?;

        let current = match runtime_providers {
            Some(providers) => self.get_with_runtime_providers(item_id, providers).await?,
            None => self.get(item_id).await?,
        };
        let effective_proposed = match runtime_providers {
            Some(providers) => proposed.with_runtime_providers(providers)?,
            None => proposed.clone(),
        };

        let current_digest = current.spec.mount_plan_digest()?;
        let proposed_digest = effective_proposed.mount_plan_digest()?;
        let current_publish = current.spec.mount.as_ref().is_some_and(|m| m.publish);
        let proposed_publish = effective_proposed.mount.as_ref().is_some_and(|m| m.publish);
        let publish_changed = current_publish != proposed_publish;
        let mount_changed = current_digest != proposed_digest;

        if !mount_changed {
            return Ok(MountDiffPreview {
                current_digest,
                proposed_digest,
                mount_changed: false,
                publish_changed: false,
                added_paths: Vec::new(),
                removed_paths: Vec::new(),
                renamed_paths: Vec::new(),
                conflicts: Vec::new(),
                truncated: false,
                requires_confirmation: false,
            });
        }

        let state = self.library.state().await?;
        let read_state = ViewReadState {
            space: state.key.clone(),
            version: (&state).into(),
        };

        let (current_entries, current_trunc) = match &current.spec.mount {
            Some(mount) => self.collect_mount_diff_entries(mount, &read_state).await?,
            None => (BTreeMap::new(), false),
        };
        let (proposed_entries, proposed_trunc) = match &effective_proposed.mount {
            Some(mount) => self.collect_mount_diff_entries(mount, &read_state).await?,
            None => (BTreeMap::new(), false),
        };

        let mut added_paths = Vec::new();
        let mut removed_paths = Vec::new();
        let mut renamed_paths = Vec::new();
        let mut conflicts = Vec::new();

        // Group by stable identity token to distinguish renames from add/remove.
        let mut cur_by_identity: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (path, id) in &current_entries {
            cur_by_identity
                .entry(id.clone())
                .or_default()
                .push(path.clone());
        }
        let mut prop_by_identity: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (path, id) in &proposed_entries {
            prop_by_identity
                .entry(id.clone())
                .or_default()
                .push(path.clone());
        }

        let mut matched_old = BTreeSet::new();
        let mut matched_new = BTreeSet::new();
        for (path, cur_id) in &current_entries {
            if let Some(prop_id) = proposed_entries.get(path) {
                if cur_id != prop_id {
                    conflicts.push(path.clone());
                }
                matched_old.insert(path.clone());
                matched_new.insert(path.clone());
            }
        }
        for (id, old_paths) in &cur_by_identity {
            if let Some(new_paths) = prop_by_identity.get(id) {
                let remaining_old: Vec<_> = old_paths
                    .iter()
                    .filter(|p| !matched_old.contains(*p))
                    .collect();
                let remaining_new: Vec<_> = new_paths
                    .iter()
                    .filter(|p| !matched_new.contains(*p))
                    .collect();
                for (old_p, new_p) in remaining_old.into_iter().zip(remaining_new) {
                    renamed_paths.push((old_p.clone(), new_p.clone()));
                    matched_old.insert(old_p.clone());
                    matched_new.insert(new_p.clone());
                }
            }
        }
        for path in current_entries.keys() {
            if !matched_old.contains(path) {
                removed_paths.push(path.clone());
            }
        }
        for path in proposed_entries.keys() {
            if !matched_new.contains(path) {
                added_paths.push(path.clone());
            }
        }

        let requires_confirmation = publish_changed
            || !added_paths.is_empty()
            || !removed_paths.is_empty()
            || !renamed_paths.is_empty()
            || !conflicts.is_empty()
            || current_publish
            || proposed_publish;

        Ok(MountDiffPreview {
            current_digest,
            proposed_digest,
            mount_changed: true,
            publish_changed,
            added_paths,
            removed_paths,
            renamed_paths,
            conflicts,
            truncated: current_trunc || proposed_trunc,
            requires_confirmation,
        })
    }

    /// Save an independent copy of an existing `trove:view` under a brand-new UUIDv7 Item ID.
    ///
    /// Always strips `mount` and publish configuration so Save-As never duplicates a mount
    /// or escalates publication authority. If the source view was a self-mounted directory
    /// (`Directory { view_id: None, .. }`), the new copy automatically references the original
    /// view via `Directory { view_id: Some(source_item_id), subroot }`.
    pub async fn save_as(
        &self,
        source_item_id: String,
        new_name: String,
        override_spec: Option<ViewSpec>,
        enabled: bool,
    ) -> Result<SaveAsResult, ConnectError> {
        let original = self.get(source_item_id.clone()).await?;
        let mut new_spec = override_spec.unwrap_or_else(|| original.spec.clone());
        new_spec.name = new_name;

        // Preserve read-only reference to an originally self-mounted directory view when stripping mount.
        if let ViewSource::Directory { view_id, subroot } = &mut new_spec.source
            && view_id.is_none()
            && original.spec.mount.is_some()
        {
            *view_id = Some(source_item_id);
            if subroot.is_empty()
                && let Some(mount) = &original.spec.mount
                && !mount.subroot.is_empty()
            {
                *subroot = mount.subroot.clone();
            }
        }

        // Always strip mount / publish rules from Save-As copies.
        new_spec.mount = None;
        new_spec.validate()?;

        let command_id = format!("trove:view:save-as:{}", uuid::Uuid::now_v7());
        let receipt = self
            .create(command_id, None, new_spec.clone(), enabled)
            .await?;
        let item_id = receipt
            .created_items
            .get(CREATED_VIEW)
            .cloned()
            .ok_or_else(|| {
                ConnectError::internal("view save_as receipt missing created item id")
            })?;
        let record = ViewRecord {
            item_id: item_id.clone(),
            spec: new_spec,
            enabled,
        };
        Ok(SaveAsResult {
            item_id,
            record,
            receipt,
        })
    }

    async fn collect_mount_diff_entries(
        &self,
        mount: &ViewMountSpec,
        read_state: &ViewReadState,
    ) -> Result<(BTreeMap<String, String>, bool), ConnectError> {
        let plan =
            ViewPlan::from_compiled(mount.definition.clone(), mount.matching.clone(), read_state)?;
        let effective_root = match Box::pin(self.resolve_subroot(&plan, &mount.subroot)).await {
            Ok(root) => root,
            Err(err) if err.code == weft_core::ErrorCode::NotFound => {
                return Ok((BTreeMap::new(), false));
            }
            Err(err) => return Err(err),
        };
        collect_bounded_entries(
            self.library,
            &plan,
            &effective_root,
            MAX_DIFF_PREVIEW_ENTRIES,
        )
        .await
    }

    async fn item(&self, item_id: String) -> Result<Item, ConnectError> {
        let item = self.library.get(item_id).await?;
        if !item.summary.types.iter().any(|ty| ty == VIEW_TYPE) {
            return Err(ConnectError::not_found("item is not a trove:view"));
        }
        if item.summary.kind != ItemContentKind::Metadata {
            return Err(ConnectError::invalid_argument(
                "trove:view requires Metadata content",
            ));
        }
        Ok(item)
    }
}

async fn collect_bounded_entries(
    library: &Library,
    plan: &ViewPlan,
    effective_root: &DirectoryKey,
    max_entries: usize,
) -> Result<(BTreeMap<String, String>, bool), ConnectError> {
    let views = Views::from_saved(library, plan.clone())?;
    let mut out = BTreeMap::new();
    let mut queue = std::collections::VecDeque::from([(String::new(), effective_root.clone())]);
    let mut truncated = false;

    while let Some((prefix, dir)) = queue.pop_front() {
        let mut after = String::new();
        loop {
            let page = Box::pin(views.page(ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: dir.clone(),
                generation: Some(plan.generation.clone()),
                after: after.clone(),
                limit: 128,
            }))
            .await?;
            for entry in page.entries {
                if out.len() >= max_entries {
                    truncated = true;
                    return Ok((out, truncated));
                }
                let path = if prefix.is_empty() {
                    entry.name.clone()
                } else {
                    format!("{prefix}/{}", entry.name)
                };
                let identity_token =
                    serde_json::to_string(&entry.identity).unwrap_or_else(|_| path.clone());
                out.insert(path.clone(), identity_token);
                if let ViewTarget::Directory { key } = entry.target {
                    queue.push_back((path, key));
                }
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }
    }
    Ok((out, truncated))
}

fn definition_mutation(item: ItemRef, value: serde_json::Value) -> ItemMutation {
    ItemMutation::EditProperties {
        item,
        mutations: vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: VIEW_DEFINITION_PROPERTY.into(),
            // One atomic register keeps the full view specification consistent across peers.
            value: ItemPropertyValue::Atomic(value),
        }],
    }
}

fn enabled_mutation(item_id: String, enabled: bool) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(item_id),
        key: VIEW_ENABLED_PROPERTY.into(),
        value: Some(enabled.into()),
    }
}
