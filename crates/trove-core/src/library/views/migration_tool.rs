//! Isolated one-shot converter from exported legacy view snapshots into unified `trove:view` Items.
//!
//! This module is intentionally decoupled from runtime `ViewStore` decoding: runtime code
//! NEVER reads legacy formats or falls back to this converter.

use super::{
    CompiledQuery, MountPresetKind, ProviderViewSpec, VIEW_DEFINITION_PROPERTY,
    VIEW_ENABLED_PROPERTY, VIEW_TYPE, ViewDefinition, ViewLookupRequest, ViewPageRequest, ViewPlan,
    ViewRecord, ViewSource, ViewSpec, ViewTarget, Views, codec, presets,
};
use crate::library::{ItemContentKind, ItemMutation, ItemProperties, ItemRef, Library};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use weft_core::{
    ConnectError,
    items::{ItemPropertyMutation, ItemPropertyValue, MAX_ITEM_PROPERTIES_BYTES},
};

const MAX_MIGRATION_RECOVERY_ATTEMPTS: u32 = 32;

/// One exported legacy view entry captured from a pre-migration snapshot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyViewEntry {
    /// Original legacy Item UUID.
    pub item_id: String,
    /// Original Item title / display name.
    pub title: String,
    /// Raw legacy program JSON payload (preset or inline `{ definition, matching }`).
    pub program: Value,
    /// Original enabled flag.
    pub enabled: bool,
    /// Any unrelated properties on the legacy Item that must be preserved under the 16 KiB cap.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra_properties: ItemProperties,
    /// Optional legacy mount subroot components (e.g. `["imported-files"]` or `["Stash %2F", "data"]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subroot: Vec<String>,
    /// Whether this legacy view was published as a mounted directory.
    #[serde(default)]
    pub publish: bool,
    /// Optional reference to another legacy view ID (checked for dangling refs and cycles).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references_view_id: Option<String>,
    /// True when the legacy source entry came from a read-only scope (blocks publish escalation).
    #[serde(default)]
    pub read_only_scope: bool,
}

/// Optional mount/reference/scope attributes extracted alongside raw legacy properties.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LegacyEntryOptions {
    pub subroot: Vec<String>,
    pub publish: bool,
    pub references_view_id: Option<String>,
    pub read_only_scope: bool,
}

impl LegacyViewEntry {
    /// Extract a `LegacyViewEntry` from an archived raw property map by explicit key names.
    pub fn from_raw_properties(
        item_id: impl Into<String>,
        title: impl Into<String>,
        program_key: &str,
        enabled_key: &str,
        mut properties: ItemProperties,
        options: LegacyEntryOptions,
    ) -> Result<Self, ConnectError> {
        let program = properties
            .remove(program_key)
            .ok_or_else(|| ConnectError::invalid_argument("missing legacy program property"))?;
        let enabled = properties
            .remove(enabled_key)
            .and_then(|v| v.as_bool())
            .ok_or_else(|| {
                ConnectError::invalid_argument("missing or invalid legacy enabled flag")
            })?;
        Ok(Self {
            item_id: item_id.into(),
            title: title.into(),
            program,
            enabled,
            extra_properties: properties,
            subroot: options.subroot,
            publish: options.publish,
            references_view_id: options.references_view_id,
            read_only_scope: options.read_only_scope,
        })
    }
}

/// Complete exported snapshot of legacy view definitions to convert atomically.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyViewSnapshot {
    pub entries: Vec<LegacyViewEntry>,
}

/// Workspace / pinned-entry references to rewrite through the 1:1 migration ID map.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceRecoveryRecord {
    #[serde(default)]
    pub pinned_view_ids: Vec<String>,
    #[serde(default)]
    pub active_view_id: Option<String>,
    #[serde(default)]
    pub tab_view_ids: Vec<String>,
}

/// Classification of one legacy program discovered during inventory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LegacyProgramKind {
    PresetNative { version: u32, provider_count: usize },
    PresetDateType { version: u32, provider_count: usize },
    Inline { view_id: String, version: u32 },
    Unsupported { reason: String },
}

/// One redacted row in a `MigrationInventory`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryEntry {
    pub redacted_id: String,
    pub original_id: String,
    pub program_kind: LegacyProgramKind,
    pub enabled: bool,
    pub publish: bool,
    pub has_subroot: bool,
    pub has_reference: bool,
}

/// Inventory report listing every supported and unsupported legacy entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationInventory {
    pub total_entries: usize,
    pub supported_entries: Vec<InventoryEntry>,
    pub unsupported_entries: Vec<InventoryEntry>,
    pub duplicate_ids: Vec<String>,
}

impl MigrationInventory {
    pub fn is_blocking(&self) -> bool {
        !self.unsupported_entries.is_empty() || !self.duplicate_ids.is_empty()
    }
}

/// Validated, pre-flighted entry ready to materialize in a target `Library`.
#[derive(Clone, Debug, PartialEq)]
pub struct PlannedMigrationEntry {
    pub legacy_id: String,
    pub redacted_id: String,
    pub spec: ViewSpec,
    pub enabled: bool,
    pub extra_properties: ItemProperties,
    pub references_legacy_id: Option<String>,
    pub estimated_property_bytes: usize,
}

/// Validated conversion plan built entirely before issuing any write.
#[derive(Clone, Debug, PartialEq)]
pub struct MigrationPlan {
    pub snapshot_digest: String,
    pub inventory: MigrationInventory,
    pub entries: Vec<PlannedMigrationEntry>,
}

/// One validated subroot check recorded during migration dry-run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubrootDryRunEntry {
    pub redacted_id: String,
    pub subroot_depth: usize,
    pub publish: bool,
    pub resolved: bool,
}

/// Complete read-only dry-run report proving plan validity, recovery reference integrity,
/// and live subroot existence against the target library before any write or publish.
#[derive(Clone, Debug, PartialEq)]
pub struct MigrationDryRunReport {
    pub plan: MigrationPlan,
    pub checked_mounts: Vec<SubrootDryRunEntry>,
}

/// Deterministic fault injection hooks for verifying M03 rollback and zero partial publication.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MigrationFaultInjection {
    #[default]
    None,
    /// Abort before committing any Item to the target library.
    AbortBeforeCommit,
    /// Abort mid-way between Stage 1 (unpublished staging) and Stage 2 (reference rewrite & publish),
    /// verifying compensating cleanup leaves zero partial or published items.
    AbortMidStaging,
}

/// Receipt returned after executing a migration against an isolated target `Library`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationReceipt {
    pub snapshot_digest: String,
    /// Deterministic bijective 1:1 map from legacy Item ID -> new `trove:view` Item UUID.
    pub id_map: BTreeMap<String, String>,
    /// True when re-running the same snapshot replayed idempotently with zero duplicate items.
    pub idempotent_replay: bool,
    /// Workspace recovery record rewritten through `id_map`, if provided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewritten_recovery: Option<WorkspaceRecoveryRecord>,
}

/// Per-entry redacted reconciliation summary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciledViewEntry {
    pub redacted_legacy_id: String,
    pub redacted_target_id: String,
    pub enabled: bool,
    pub publish: bool,
    pub subroot_depth: usize,
    pub property_bytes: usize,
    pub mount_plan_digest: Option<String>,
    pub mount_open_ok: bool,
}

/// Reconciliation report comparing source legacy snapshot vs target `trove:view` items.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationReconciliationReport {
    pub source_count: usize,
    pub migrated_count: usize,
    pub app_presets_added_count: usize,
    pub entries: Vec<ReconciledViewEntry>,
    pub mismatches: Vec<String>,
}

impl MigrationReconciliationReport {
    pub fn is_clean(&self) -> bool {
        self.source_count == self.migrated_count && self.mismatches.is_empty()
    }
}

/// Report verifying directory tree equivalence between a reference `ViewPlan` and a migrated `trove:view`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountEquivalenceReport {
    pub entry_count: usize,
    pub lookup_checks: usize,
    pub mismatches: Vec<String>,
}

impl MountEquivalenceReport {
    pub fn is_equivalent(&self) -> bool {
        self.mismatches.is_empty()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyInlineProgram {
    definition: ViewDefinition,
    matching: CompiledQuery,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyPresetProgram {
    preset: MountPresetKind,
    version: u32,
    providers: Vec<ProviderViewSpec>,
    matching: CompiledQuery,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum LegacyProgram {
    Inline(Box<LegacyInlineProgram>),
    Preset(Box<LegacyPresetProgram>),
}

fn redact_id(id: &str) -> String {
    let digest = blake3::hash(id.as_bytes()).to_hex();
    format!("id:{}", &digest[..12])
}

/// Step 1: Inventory every legacy entry and explicitly surface unsupported or duplicate entries.
pub fn inventory_legacy_snapshot(snapshot: &LegacyViewSnapshot) -> MigrationInventory {
    let mut supported = Vec::new();
    let mut unsupported = Vec::new();
    let mut seen_ids = BTreeSet::new();
    let mut duplicate_ids = Vec::new();

    for entry in &snapshot.entries {
        let redacted = redact_id(&entry.item_id);
        if !seen_ids.insert(entry.item_id.clone()) {
            duplicate_ids.push(redacted.clone());
        }
        let kind = match decode_legacy_program(&entry.program) {
            Ok((kind, _, _)) => kind,
            Err(err) => LegacyProgramKind::Unsupported {
                reason: err
                    .message
                    .unwrap_or_else(|| "unsupported legacy program".into()),
            },
        };
        let row = InventoryEntry {
            redacted_id: redacted,
            original_id: entry.item_id.clone(),
            program_kind: kind.clone(),
            enabled: entry.enabled,
            publish: entry.publish,
            has_subroot: !entry.subroot.is_empty(),
            has_reference: entry.references_view_id.is_some(),
        };
        if matches!(kind, LegacyProgramKind::Unsupported { .. }) {
            unsupported.push(row);
        } else {
            supported.push(row);
        }
    }

    MigrationInventory {
        total_entries: snapshot.entries.len(),
        supported_entries: supported,
        unsupported_entries: unsupported,
        duplicate_ids,
    }
}

/// Step 2: Validate every entry, check references/cycles/privileges and the exact 16 KiB
/// property cap before issuing any write.
pub fn plan_migration(snapshot: &LegacyViewSnapshot) -> Result<MigrationPlan, ConnectError> {
    let inventory = inventory_legacy_snapshot(snapshot);
    if !inventory.duplicate_ids.is_empty() {
        return Err(ConnectError::invalid_argument(format!(
            "migration blocked: duplicate legacy view IDs: {:?}",
            inventory.duplicate_ids
        )));
    }
    if !inventory.unsupported_entries.is_empty() {
        let summary: Vec<String> = inventory
            .unsupported_entries
            .iter()
            .map(|e| match &e.program_kind {
                LegacyProgramKind::Unsupported { reason } => {
                    format!("{} ({reason})", e.redacted_id)
                }
                _ => e.redacted_id.clone(),
            })
            .collect();
        return Err(ConnectError::invalid_argument(format!(
            "migration blocked: {} unsupported legacy view program(s): {}",
            summary.len(),
            summary.join(", ")
        )));
    }

    let id_set: BTreeSet<&str> = snapshot
        .entries
        .iter()
        .map(|e| e.item_id.as_str())
        .collect();
    let ref_map: BTreeMap<&str, &str> = snapshot
        .entries
        .iter()
        .filter_map(|e| {
            e.references_view_id
                .as_deref()
                .map(|target| (e.item_id.as_str(), target))
        })
        .collect();

    // Check dangling references and reference cycles before converting.
    for (src, target) in &ref_map {
        if !id_set.contains(target) {
            return Err(ConnectError::invalid_argument(format!(
                "migration blocked: dangling reference from {} to missing target {}",
                redact_id(src),
                redact_id(target)
            )));
        }
        let mut visited = BTreeSet::from([*src]);
        let mut cursor = *target;
        loop {
            if !visited.insert(cursor) {
                return Err(ConnectError::invalid_argument(format!(
                    "migration blocked: cyclic view reference involving {}",
                    redact_id(src)
                )));
            }
            match ref_map.get(cursor) {
                Some(next) => cursor = *next,
                None => break,
            }
        }
    }

    let mut planned = Vec::with_capacity(snapshot.entries.len());
    for entry in &snapshot.entries {
        let redacted = redact_id(&entry.item_id);
        if entry.read_only_scope && entry.publish {
            return Err(ConnectError::permission_denied(format!(
                "migration blocked: privilege escalation on read-only view {redacted}"
            )));
        }
        if entry
            .extra_properties
            .contains_key(VIEW_DEFINITION_PROPERTY)
            || entry.extra_properties.contains_key(VIEW_ENABLED_PROPERTY)
        {
            return Err(ConnectError::invalid_argument(format!(
                "migration blocked: reserved trove:view property collision on {redacted}"
            )));
        }

        let (_, definition, matching) = decode_legacy_program(&entry.program)?;
        let name = if entry.title.trim().is_empty() {
            definition.identity.id.clone()
        } else {
            entry.title.clone()
        };
        let spec = ViewSpec::for_mount(
            name,
            definition,
            matching,
            entry.subroot.clone(),
            entry.publish,
        );
        spec.validate().map_err(|err| {
            ConnectError::invalid_argument(format!(
                "migration blocked: converted view {redacted} failed validation: {}",
                err.message.as_deref().unwrap_or("invalid view")
            ))
        })?;

        // Check full 16 KiB property budget including extra properties, keys, escaping,
        // enabled flag, and room for a canonical UUID if references_view_id is rewritten!
        let mut test_spec = spec.clone();
        if entry.references_view_id.is_some()
            && let ViewSource::Directory { view_id, .. } = &mut test_spec.source
        {
            *view_id = Some("00000000-0000-7000-8000-000000000000".into());
        }
        let encoded = codec::encode(&test_spec)?;
        let mut full_props = entry.extra_properties.clone();
        full_props.extend(codec::properties(&encoded, entry.enabled));
        let measured_bytes = codec::check_properties_size(&full_props).map_err(|_| {
            let actual = serde_json::to_vec(&full_props).map_or(usize::MAX, |v| v.len());
            ConnectError::resource_exhausted(format!(
                "migration blocked: view {redacted} properties measure {actual} bytes (limit {MAX_ITEM_PROPERTIES_BYTES} bytes)"
            ))
        })?;

        planned.push(PlannedMigrationEntry {
            legacy_id: entry.item_id.clone(),
            redacted_id: redacted,
            spec,
            enabled: entry.enabled,
            extra_properties: entry.extra_properties.clone(),
            references_legacy_id: entry.references_view_id.clone(),
            estimated_property_bytes: measured_bytes,
        });
    }

    let snapshot_bytes = serde_json::to_vec(snapshot)
        .map_err(|_| ConnectError::invalid_argument("legacy snapshot encoding failed"))?;
    let snapshot_digest = blake3::hash(&snapshot_bytes).to_hex().to_string();

    Ok(MigrationPlan {
        snapshot_digest,
        inventory,
        entries: planned,
    })
}

fn validate_recovery_references(
    plan: &MigrationPlan,
    recovery: Option<&WorkspaceRecoveryRecord>,
) -> Result<(), ConnectError> {
    if let Some(rec) = recovery {
        let known: BTreeSet<&str> = plan.entries.iter().map(|e| e.legacy_id.as_str()).collect();
        for id in rec
            .pinned_view_ids
            .iter()
            .chain(rec.tab_view_ids.iter())
            .chain(rec.active_view_id.iter())
        {
            if !known.contains(id.as_str()) {
                return Err(ConnectError::invalid_argument(format!(
                    "migration blocked: workspace recovery references unknown legacy view {}",
                    redact_id(id)
                )));
            }
        }
    }
    Ok(())
}

/// Verify that every planned mount entry's configured `subroot` actually resolves to an
/// existing directory in `target` using the same `ViewStore::resolve_subroot` contract
/// enforced at publish/mount open time. Performs zero writes.
pub async fn validate_migration_subroots(
    target: &Library,
    plan: &MigrationPlan,
) -> Result<Vec<SubrootDryRunEntry>, ConnectError> {
    let store = target.view_store();
    let mut checked = Vec::with_capacity(plan.entries.len());
    for entry in &plan.entries {
        let Some(mount) = &entry.spec.mount else {
            continue;
        };
        store
            .validate_mount_subroot(mount, &mount.subroot)
            .await
            .map_err(|err| {
                let detail = err
                    .message
                    .unwrap_or_else(|| "subroot resolution failed".into());
                ConnectError::new(
                    err.code,
                    format!(
                        "migration dry-run blocked: view {} subroot {:?} failed resolution: {detail}",
                        entry.redacted_id, mount.subroot
                    ),
                )
            })?;
        checked.push(SubrootDryRunEntry {
            redacted_id: entry.redacted_id.clone(),
            subroot_depth: mount.subroot.len(),
            publish: mount.publish,
            resolved: true,
        });
    }
    Ok(checked)
}

/// Step 2b (Dry-Run): Validate the full migration plan, workspace recovery references,
/// and live target subroot resolution against `target` with ZERO writes or publication.
/// Syntactically valid but nonexistent subroots are rejected cleanly before any publish.
pub async fn dry_run_migration(
    target: &Library,
    snapshot: &LegacyViewSnapshot,
    recovery: Option<&WorkspaceRecoveryRecord>,
) -> Result<MigrationDryRunReport, ConnectError> {
    let plan = plan_migration(snapshot)?;
    validate_recovery_references(&plan, recovery)?;
    let checked_mounts = validate_migration_subroots(target, &plan).await?;
    Ok(MigrationDryRunReport {
        plan,
        checked_mounts,
    })
}

/// Step 3: Execute the migration idempotently against an isolated target `Library`.
pub async fn execute_migration(
    target: &Library,
    snapshot: &LegacyViewSnapshot,
    recovery: Option<&WorkspaceRecoveryRecord>,
) -> Result<MigrationReceipt, ConnectError> {
    execute_migration_with_fault(target, snapshot, recovery, MigrationFaultInjection::None).await
}

/// Execute migration with optional deterministic fault injection for M03 testing.
pub async fn execute_migration_with_fault(
    target: &Library,
    snapshot: &LegacyViewSnapshot,
    recovery: Option<&WorkspaceRecoveryRecord>,
    fault: MigrationFaultInjection,
) -> Result<MigrationReceipt, ConnectError> {
    let plan = plan_migration(snapshot)?;

    // Validate workspace recovery references and live target subroots BEFORE writing anything.
    validate_recovery_references(&plan, recovery)?;
    validate_migration_subroots(target, &plan).await?;

    if fault == MigrationFaultInjection::AbortBeforeCommit {
        return Err(ConnectError::unavailable(
            "injected fault: migration aborted before commit",
        ));
    }

    target.view_store().initialize().await?;

    if plan.entries.is_empty() {
        return Ok(MigrationReceipt {
            snapshot_digest: plan.snapshot_digest,
            id_map: BTreeMap::new(),
            idempotent_replay: false,
            rewritten_recovery: recovery.cloned(),
        });
    }

    let has_references = plan
        .entries
        .iter()
        .any(|e| e.references_legacy_id.is_some());

    // Stage 1: Single atomic `library.apply` batch creating all `trove:view` Items.
    // When internal references exist, Stage 1 creates items unpublished (`enabled = false`,
    // `publish = false`) and Stage 2 atomically rewrites `view_id`s and activates them.
    let mut stage1_mutations = Vec::with_capacity(plan.entries.len() * 2);
    for (idx, entry) in plan.entries.iter().enumerate() {
        let temp_id = format!("migrated-{idx}");
        let mut stage1_spec = entry.spec.clone();
        let stage1_enabled = if has_references { false } else { entry.enabled };
        if has_references && let Some(mount) = &mut stage1_spec.mount {
            mount.publish = false;
        }
        let encoded = codec::encode(&stage1_spec)?;
        let mut initial_props = entry.extra_properties.clone();
        initial_props.insert(VIEW_ENABLED_PROPERTY.into(), stage1_enabled.into());
        stage1_mutations.push(ItemMutation::Create {
            temp_id: temp_id.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![VIEW_TYPE.into()],
            title: encoded.title,
            properties: initial_props,
            file: None,
        });
        stage1_mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(temp_id),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: VIEW_DEFINITION_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(encoded.value),
            }],
        });
    }

    let mut stage1_attempt: Option<(
        u32,
        crate::library::ItemMutationResult,
        BTreeMap<String, String>,
    )> = None;
    for attempt in 0..MAX_MIGRATION_RECOVERY_ATTEMPTS {
        let stage1_cmd = stage_command_id("s1", &plan.snapshot_digest, attempt);
        let stage1_result = target
            .apply(stage1_cmd, None, stage1_mutations.clone())
            .await?;

        let mut id_map = BTreeMap::new();
        for (idx, entry) in plan.entries.iter().enumerate() {
            let temp_id = format!("migrated-{idx}");
            let new_id = stage1_result
                .created_items
                .get(&temp_id)
                .cloned()
                .ok_or_else(|| {
                    ConnectError::internal("migration stage 1 receipt missing item id")
                })?;
            id_map.insert(entry.legacy_id.clone(), new_id);
        }

        if stage1_result.receipt.duplicate {
            let alive_count = count_live_items(target, &id_map).await?;
            if alive_count == 0 {
                // Previous attempt was cleanly rolled back; advance to next recovery attempt
                // so replay recreates live Items instead of returning deleted Item IDs.
                continue;
            }
            if alive_count < id_map.len() {
                return Err(ConnectError::failed_precondition(format!(
                    "migration stage 1 replay found partially deleted items ({alive_count}/{} alive)",
                    id_map.len()
                )));
            }
        }

        stage1_attempt = Some((attempt, stage1_result, id_map));
        break;
    }

    let (attempt, stage1_result, id_map) = stage1_attempt.ok_or_else(|| {
        ConnectError::resource_exhausted(
            "migration exceeded maximum recovery attempts after rollback",
        )
    })?;

    if fault == MigrationFaultInjection::AbortMidStaging {
        // Roll back staged unpublished items cleanly so target observes ZERO partial publication!
        if !stage1_result.receipt.duplicate {
            rollback_staged_items(target, &id_map).await?;
        }
        return Err(ConnectError::unavailable(
            "injected fault: migration aborted mid-staging and rolled back",
        ));
    }

    let mut idempotent_replay = stage1_result.receipt.duplicate;

    if has_references {
        let mut stage2_mutations = Vec::with_capacity(plan.entries.len() * 2);
        for entry in &plan.entries {
            let new_id = id_map
                .get(&entry.legacy_id)
                .ok_or_else(|| ConnectError::internal("missing mapped view id"))?;
            let mut final_spec = entry.spec.clone();
            if let Some(legacy_ref) = &entry.references_legacy_id {
                let mapped_target = id_map
                    .get(legacy_ref)
                    .ok_or_else(|| ConnectError::internal("missing mapped target view id"))?;
                if let ViewSource::Directory { view_id, .. } = &mut final_spec.source {
                    *view_id = Some(mapped_target.clone());
                }
            }
            let encoded = codec::encode(&final_spec)?;
            let mut check_props = entry.extra_properties.clone();
            check_props.extend(codec::properties(&encoded, entry.enabled));
            codec::check_properties_size(&check_props)?;

            stage2_mutations.push(ItemMutation::EditProperties {
                item: ItemRef::Id(new_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: VIEW_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(encoded.value),
                }],
            });
            stage2_mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(new_id.clone()),
                key: VIEW_ENABLED_PROPERTY.into(),
                value: Some(entry.enabled.into()),
            });
        }
        let stage2_cmd = stage_command_id("s2", &plan.snapshot_digest, attempt);
        let stage2_result = match target.apply(stage2_cmd, None, stage2_mutations).await {
            Ok(result) => result,
            Err(stage2_err) => {
                if !stage1_result.receipt.duplicate
                    && let Err(rollback_err) = rollback_staged_items(target, &id_map).await
                {
                    return Err(ConnectError::internal(format!(
                        "migration stage 2 failed ({}) and rollback also failed ({})",
                        stage2_err.message.as_deref().unwrap_or("stage 2 error"),
                        rollback_err.message.as_deref().unwrap_or("rollback error"),
                    )));
                }
                return Err(stage2_err);
            }
        };
        idempotent_replay = idempotent_replay && stage2_result.receipt.duplicate;
    }

    let final_alive = count_live_items(target, &id_map).await?;
    if final_alive != id_map.len() {
        return Err(ConnectError::failed_precondition(format!(
            "migrated view items are not all alive after commit ({final_alive}/{})",
            id_map.len()
        )));
    }

    let rewritten_recovery = recovery.map(|rec| WorkspaceRecoveryRecord {
        pinned_view_ids: rec
            .pinned_view_ids
            .iter()
            .map(|id| id_map[id].clone())
            .collect(),
        active_view_id: rec.active_view_id.as_ref().map(|id| id_map[id].clone()),
        tab_view_ids: rec
            .tab_view_ids
            .iter()
            .map(|id| id_map[id].clone())
            .collect(),
    });

    Ok(MigrationReceipt {
        snapshot_digest: plan.snapshot_digest,
        id_map,
        idempotent_replay,
        rewritten_recovery,
    })
}

/// Step 4: Reconcile source snapshot against the migrated target `Library`, verifying
/// counts, bijective ID mapping, enabled/publish/subroot flags, 16 KiB budget, and mount open.
pub async fn reconcile_migration(
    target: &Library,
    snapshot: &LegacyViewSnapshot,
    receipt: &MigrationReceipt,
    app_presets_added: &[String],
) -> Result<MigrationReconciliationReport, ConnectError> {
    let plan = plan_migration(snapshot)?;
    let store = target.view_store();
    let mut mismatches = Vec::new();
    let mut entries = Vec::with_capacity(plan.entries.len());

    // Check total persisted `trove:view` count in target (excluding separately accounted app presets).
    let mut all_target_ids = BTreeSet::new();
    let mut after = String::new();
    loop {
        let page = store.list(after.clone(), 128).await?;
        for rec in page.entries {
            all_target_ids.insert(rec.item_id);
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    let preset_set: BTreeSet<&str> = app_presets_added.iter().map(String::as_str).collect();
    let migrated_ids: BTreeSet<&str> = all_target_ids
        .iter()
        .map(String::as_str)
        .filter(|id| !preset_set.contains(id))
        .collect();

    if migrated_ids.len() != plan.entries.len() {
        mismatches.push(format!(
            "count mismatch: source={} migrated={}",
            plan.entries.len(),
            migrated_ids.len()
        ));
    }
    let distinct_mapped: BTreeSet<&str> = receipt.id_map.values().map(String::as_str).collect();
    if distinct_mapped.len() != receipt.id_map.len() {
        mismatches.push("id_map is not 1:1 bijective".into());
    }

    for planned in &plan.entries {
        let Some(target_id) = receipt.id_map.get(&planned.legacy_id) else {
            mismatches.push(format!(
                "missing target mapping for {}",
                planned.redacted_id
            ));
            continue;
        };
        let raw_item = match target.get(target_id.clone()).await {
            Ok(item) => item,
            Err(_) => {
                mismatches.push(format!(
                    "missing target item {} for {}",
                    redact_id(target_id),
                    planned.redacted_id
                ));
                continue;
            }
        };
        let prop_bytes = match codec::check_properties_size(&raw_item.properties) {
            Ok(bytes) => bytes,
            Err(_) => {
                mismatches.push(format!(
                    "target item {} exceeds 16 KiB budget",
                    redact_id(target_id)
                ));
                0
            }
        };
        let decoded: ViewRecord = match store.get(target_id.clone()).await {
            Ok(rec) => rec,
            Err(_) => {
                mismatches.push(format!(
                    "target item {} failed strict trove:view decode",
                    redact_id(target_id)
                ));
                continue;
            }
        };
        if decoded.enabled != planned.enabled {
            mismatches.push(format!("enabled flag mismatch for {}", planned.redacted_id));
        }
        let expected_digest = planned.spec.mount_plan_digest()?;
        let actual_digest = decoded.spec.mount_plan_digest()?;
        if actual_digest != expected_digest {
            mismatches.push(format!(
                "mount_plan_digest mismatch for {}",
                planned.redacted_id
            ));
        }
        if let Some(legacy_ref) = &planned.references_legacy_id {
            let expected_target_ref = receipt.id_map.get(legacy_ref);
            let actual_ref = match &decoded.spec.source {
                ViewSource::Directory { view_id, .. } => view_id.as_ref(),
                _ => None,
            };
            if actual_ref != expected_target_ref {
                mismatches.push(format!(
                    "rewritten reference mismatch for {}",
                    planned.redacted_id
                ));
            }
        }
        let mount_open_ok = match store
            .open_mount_effective_root(target_id.clone(), None)
            .await
        {
            Ok(_) => true,
            Err(err) => {
                let detail = err
                    .message
                    .as_deref()
                    .unwrap_or("mount or subroot resolution failed");
                mismatches.push(format!(
                    "failed to open mount/subroot for {} ({:?}): {detail}",
                    planned.redacted_id, err.code
                ));
                false
            }
        };
        let (publish, subroot_depth) = decoded
            .spec
            .mount
            .as_ref()
            .map_or((false, 0), |m| (m.publish, m.subroot.len()));
        entries.push(ReconciledViewEntry {
            redacted_legacy_id: planned.redacted_id.clone(),
            redacted_target_id: redact_id(target_id),
            enabled: decoded.enabled,
            publish,
            subroot_depth,
            property_bytes: prop_bytes,
            mount_plan_digest: actual_digest,
            mount_open_ok,
        });
    }

    Ok(MigrationReconciliationReport {
        source_count: plan.entries.len(),
        migrated_count: migrated_ids.len(),
        app_presets_added_count: app_presets_added.len(),
        entries,
        mismatches,
    })
}

/// Verify full directory-tree equivalence (members, aliases, escaped paths, subroot bounds,
/// and fixed-version exact lookups) between a reference `ViewPlan` and a migrated `trove:view`.
///
/// Traverses every directory page completely without silent truncation.
pub async fn verify_mount_equivalence(
    reference_lib: &Library,
    reference_plan: &ViewPlan,
    target_lib: &Library,
    migrated_view_id: &str,
    subroot: &[String],
) -> Result<MountEquivalenceReport, ConnectError> {
    verify_mount_equivalence_with_limit(
        reference_lib,
        reference_plan,
        target_lib,
        migrated_view_id,
        subroot,
        None,
    )
    .await
}

/// Verify directory-tree equivalence with an optional explicit safety cap (`max_entries`).
///
/// When `max_entries` is `Some(limit)` and either tree exceeds `limit` entries, this returns
/// `Err(ErrorCode::ResourceExhausted)` instead of silently truncating.
pub async fn verify_mount_equivalence_with_limit(
    reference_lib: &Library,
    reference_plan: &ViewPlan,
    target_lib: &Library,
    migrated_view_id: &str,
    subroot: &[String],
    max_entries: Option<usize>,
) -> Result<MountEquivalenceReport, ConnectError> {
    let target_store = target_lib.view_store();
    let target_plan = target_store.open_mount(migrated_view_id.to_owned()).await?;

    let ref_root = resolve_subroot_for_plan(reference_lib, reference_plan, subroot).await?;
    let target_root = target_store.resolve_subroot(&target_plan, subroot).await?;

    let ref_entries = walk_tree(reference_lib, reference_plan, &ref_root, max_entries).await?;
    let target_entries = walk_tree(target_lib, &target_plan, &target_root, max_entries).await?;

    let mut mismatches = Vec::new();
    let mut lookup_checks = 0usize;

    if ref_entries.len() != target_entries.len() {
        mismatches.push(format!(
            "entry count mismatch: ref={} target={}",
            ref_entries.len(),
            target_entries.len()
        ));
    }

    for (path, ref_sig) in &ref_entries {
        match target_entries.get(path) {
            None => mismatches.push(format!("missing path in target: {}", redact_id(path))),
            Some(target_sig) if target_sig != ref_sig => {
                mismatches.push(format!("entry signature mismatch at {}", redact_id(path)));
            }
            Some(_) => {}
        }
    }
    for path in target_entries.keys() {
        if !ref_entries.contains_key(path) {
            mismatches.push(format!(
                "unexpected extra path in target: {}",
                redact_id(path)
            ));
        }
    }

    // Verify exact name lookup parity across ALL paginated pages of the resolved root directory
    // under fixed generation (including directories with > 128 root entries).
    let target_views = Views::from_saved(target_lib, target_plan.clone())?;
    let mut after = String::new();
    loop {
        let root_page = Box::pin(target_views.page(ViewPageRequest {
            view: target_plan.definition.identity.clone(),
            directory: target_root.clone(),
            generation: Some(target_plan.generation.clone()),
            after: after.clone(),
            limit: 128,
        }))
        .await?;
        for entry in &root_page.entries {
            let hit = Box::pin(target_views.lookup(ViewLookupRequest {
                view: target_plan.definition.identity.clone(),
                directory: target_root.clone(),
                generation: target_plan.generation.clone(),
                name: entry.name.clone(),
            }))
            .await?;
            lookup_checks += 1;
            if hit.entry.as_ref() != Some(entry) {
                mismatches.push(format!(
                    "lookup mismatch at root entry {}",
                    redact_id(&entry.name)
                ));
            }
        }
        if !root_page.has_more || root_page.through.is_empty() {
            break;
        }
        after = root_page.through;
    }

    Ok(MountEquivalenceReport {
        entry_count: target_entries.len(),
        lookup_checks,
        mismatches,
    })
}

fn stage_command_id(stage: &str, snapshot_digest: &str, attempt: u32) -> String {
    if attempt == 0 {
        format!("trove:view:migrate:v1:{stage}:{snapshot_digest}")
    } else {
        format!("trove:view:migrate:v1:{stage}:{snapshot_digest}:r{attempt}")
    }
}

async fn rollback_staged_items(
    target: &Library,
    id_map: &BTreeMap<String, String>,
) -> Result<(), ConnectError> {
    if id_map.is_empty() {
        return Ok(());
    }
    let rollback: Vec<ItemMutation> = id_map
        .values()
        .map(|id| ItemMutation::Delete {
            item: ItemRef::Id(id.clone()),
        })
        .collect();
    let rollback_cmd = format!("trove:view:migrate:v1:rollback:{}", uuid::Uuid::now_v7());
    target
        .apply(rollback_cmd, None, rollback)
        .await
        .map_err(|err| {
            ConnectError::internal(format!(
                "migration staging rollback failed: {}",
                err.message.unwrap_or_else(|| format!("{:?}", err.code))
            ))
        })?;
    Ok(())
}

async fn count_live_items(
    target: &Library,
    id_map: &BTreeMap<String, String>,
) -> Result<usize, ConnectError> {
    let mut alive = 0usize;
    for id in id_map.values() {
        match target.get(id.clone()).await {
            Ok(item) if item.summary.alive => alive += 1,
            Ok(_) => {}
            Err(err) if err.code == weft_core::ErrorCode::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Ok(alive)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum EntrySignature {
    Directory,
    File {
        identity: String,
        item_id: String,
        file_hash: Option<String>,
        file_size: Option<u64>,
        media_type: Option<String>,
    },
}

async fn resolve_subroot_for_plan(
    library: &Library,
    plan: &ViewPlan,
    subroot: &[String],
) -> Result<super::DirectoryKey, ConnectError> {
    let mut dir = plan.root.clone();
    if subroot.is_empty() {
        return Ok(dir);
    }
    let views = Views::from_saved(library, plan.clone())?;
    for component in subroot {
        let hit = Box::pin(views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: dir.clone(),
            generation: plan.generation.clone(),
            name: component.clone(),
        }))
        .await?;
        match hit.entry.map(|e| e.target) {
            Some(ViewTarget::Directory { key }) => dir = key,
            _ => {
                return Err(ConnectError::not_found(format!(
                    "reference subroot `{component}` not found"
                )));
            }
        }
    }
    Ok(dir)
}

async fn walk_tree(
    library: &Library,
    plan: &ViewPlan,
    root: &super::DirectoryKey,
    max_entries: Option<usize>,
) -> Result<BTreeMap<String, EntrySignature>, ConnectError> {
    let views = Views::from_saved(library, plan.clone())?;
    let mut out = BTreeMap::new();
    let mut queue = VecDeque::from([(String::new(), root.clone())]);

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
                if let Some(limit) = max_entries
                    && out.len() >= limit
                {
                    return Err(ConnectError::resource_exhausted(format!(
                        "mount equivalence traversal exceeded safety limit of {limit} entries"
                    )));
                }
                let path = if prefix.is_empty() {
                    entry.name.clone()
                } else {
                    format!("{prefix}/{}", entry.name)
                };
                match entry.target {
                    ViewTarget::Directory { key } => {
                        out.insert(path.clone(), EntrySignature::Directory);
                        queue.push_back((path, key));
                    }
                    ViewTarget::File { item } => {
                        let identity = serde_json::to_string(&entry.identity).map_err(|_| {
                            ConnectError::internal("entry identity encoding failed")
                        })?;
                        let (file_hash, file_size, media_type) = match item.file {
                            Some(f) => (Some(f.hash), Some(f.size), Some(f.media_type)),
                            None => (None, None, None),
                        };
                        out.insert(
                            path,
                            EntrySignature::File {
                                identity,
                                item_id: item.id,
                                file_hash,
                                file_size,
                                media_type,
                            },
                        );
                    }
                }
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }
    }
    Ok(out)
}

fn decode_legacy_program(
    value: &Value,
) -> Result<(LegacyProgramKind, ViewDefinition, CompiledQuery), ConnectError> {
    let parsed: LegacyProgram = serde_json::from_value(value.clone())
        .map_err(|_| ConnectError::invalid_argument("unrecognized legacy view program shape"))?;
    match parsed {
        LegacyProgram::Inline(inline) => {
            let canonical = serde_json::json!({
                "definition": &inline.definition,
                "matching": &inline.matching,
            });
            if canonical != *value {
                return Err(ConnectError::invalid_argument(
                    "legacy inline program contains unknown or non-canonical fields",
                ));
            }
            ViewPlan::compiled_hash(&inline.definition, &inline.matching)?;
            let kind = LegacyProgramKind::Inline {
                view_id: inline.definition.identity.id.clone(),
                version: inline.definition.identity.version,
            };
            Ok((kind, inline.definition, inline.matching))
        }
        LegacyProgram::Preset(preset) => {
            let canonical = serde_json::json!({
                "preset": preset.preset,
                "version": preset.version,
                "providers": &preset.providers,
                "matching": &preset.matching,
            });
            if canonical != *value {
                return Err(ConnectError::invalid_argument(
                    "legacy preset program contains unknown or non-canonical fields",
                ));
            }
            presets::validate_provider_specs(&preset.providers)?;
            let expected_version = match preset.preset {
                MountPresetKind::Native => presets::VIEW_VERSION,
                MountPresetKind::DateType => presets::DATE_TYPE_VIEW_VERSION,
            };
            if preset.version != expected_version {
                return Err(ConnectError::invalid_argument(format!(
                    "unsupported legacy preset version {} (expected {expected_version})",
                    preset.version
                )));
            }
            let definition = match preset.preset {
                MountPresetKind::Native => presets::native_with_providers(&preset.providers),
                MountPresetKind::DateType => presets::date_type_with_providers(&preset.providers),
            };
            ViewPlan::compiled_hash(&definition, &preset.matching)?;
            let kind = match preset.preset {
                MountPresetKind::Native => LegacyProgramKind::PresetNative {
                    version: preset.version,
                    provider_count: preset.providers.len(),
                },
                MountPresetKind::DateType => LegacyProgramKind::PresetDateType {
                    version: preset.version,
                    provider_count: preset.providers.len(),
                },
            };
            Ok((kind, definition, preset.matching))
        }
    }
}
