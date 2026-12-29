//! `ViewEditorSession` state machine: isolated draft editing of `trove:view`,
//! source-change invalidation reporting, multi-level grouping & scoped ordering with
//! persistent random seeds + `ReRandomize`, strict registry & permission validation,
//! isolated preview queries, `mount_plan_digest` publish confirmation, OCC conflict
//! resolution (Compare / Rebase-Retry / Save-As), and mount-stripped `SaveAs`.

use crate::error::{UiError, UiErrorCode};
use crate::view_session::{SectionSnapshot, ViewRow};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use trove_core::library::{
    ItemVersion,
    views::{
        ActionCategory as RegistryActionCategory, ActionRegistry, AppPredicate, FieldOp,
        FieldRegistry, MountDiffPreview, OrderDirection, OrderKind, ScopedOrder,
        TimeRangePredicate, ViewActionSpec, ViewFieldDisplay, ViewLayout, ViewMountSpec,
        ViewPresentation, ViewRecord, ViewSource, ViewSourceKind, ViewSpec, validate_view_spec,
    },
};

/// Editor authorization flags used to reject unauthorized fields/actions before save (A05, F03).
///
/// Defaults to least-privilege library-only permissions (`can_publish_mounts: false`,
/// `allow_management_actions: false`, no `management.*` grants) so callers without explicit
/// management authorization can never bind management actions or publish mounts by default.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditorPermissions {
    pub can_write_views: bool,
    pub can_publish_mounts: bool,
    #[serde(default)]
    pub allow_management_actions: bool,
    pub granted_action_permissions: BTreeSet<String>,
    pub denied_field_keys: BTreeSet<String>,
}

/// Alias exposing editor permissions under capability terminology for FFI/host callers.
pub type EditorCapabilities = EditorPermissions;

impl Default for EditorPermissions {
    fn default() -> Self {
        Self::library_only()
    }
}

impl EditorPermissions {
    /// Least-privilege default for a library-authorized session without management authorization.
    pub fn library_only() -> Self {
        Self {
            can_write_views: true,
            can_publish_mounts: false,
            allow_management_actions: false,
            granted_action_permissions: ["library.read", "library.write", "view.write"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            denied_field_keys: BTreeSet::new(),
        }
    }

    /// Full local permissions including mount publication and management actions.
    /// Construct only when explicit management authorization is present.
    pub fn full_local() -> Self {
        Self {
            can_write_views: true,
            can_publish_mounts: true,
            allow_management_actions: true,
            granted_action_permissions: [
                "library.read",
                "library.write",
                "view.write",
                "management.read",
                "management.write",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            denied_field_keys: BTreeSet::new(),
        }
    }

    /// Derive least-privilege editor permissions directly from live connection capabilities.
    pub fn from_capabilities(
        caps: crate::connection::Capabilities,
        can_write_views: bool,
        can_publish_mounts: bool,
    ) -> Self {
        let has_management = caps.local_management || caps.remote_management;
        let mut granted: BTreeSet<String> =
            ["library.read"].into_iter().map(str::to_owned).collect();
        if can_write_views {
            granted.insert("library.write".into());
            granted.insert("view.write".into());
        }
        if has_management {
            granted.insert("management.read".into());
            granted.insert("management.write".into());
        }
        Self {
            can_write_views,
            can_publish_mounts: can_publish_mounts && can_write_views && has_management,
            allow_management_actions: has_management,
            granted_action_permissions: granted,
            denied_field_keys: BTreeSet::new(),
        }
    }

    pub fn read_only() -> Self {
        Self {
            can_write_views: false,
            can_publish_mounts: false,
            allow_management_actions: false,
            granted_action_permissions: ["library.read"].into_iter().map(str::to_owned).collect(),
            denied_field_keys: BTreeSet::new(),
        }
    }

    /// Re-verify whether persisting `spec` is authorized under these live permissions.
    ///
    /// Used by FFI/execution drivers right before calling `ViewStore::create` or
    /// `ViewStore::update` so revoking write, management, or mount-publish authorization
    /// always fails closed even for already-open editors or in-flight save work.
    pub fn check_save_allowed(
        &self,
        spec: &ViewSpec,
        original_published_mount: bool,
    ) -> Result<(), UiError> {
        if !self.can_write_views {
            return Err(UiError::permission_denied(
                "read-only editor cannot persist view changes",
            ));
        }
        validate_view_spec(spec).map_err(UiError::from)?;
        for f in &spec.presentation.fields {
            if self.denied_field_keys.contains(&f.key) {
                return Err(UiError::permission_denied(format!(
                    "permission denied for presentation field `{}`",
                    f.key
                )));
            }
        }
        for key in &spec.presentation.inspector {
            if self.denied_field_keys.contains(key) {
                return Err(UiError::permission_denied(format!(
                    "permission denied for inspector field `{key}`"
                )));
            }
        }
        if let Some(pred) = &spec.query.predicate {
            let mut pred_fields = Vec::new();
            collect_all_predicate_fields(pred, &mut pred_fields);
            for key in pred_fields {
                if self.denied_field_keys.contains(&key) {
                    return Err(UiError::permission_denied(format!(
                        "permission denied for filter field `{key}`"
                    )));
                }
            }
        }
        let actions_reg = ActionRegistry;
        for act in &spec.actions {
            let Some(desc) = actions_reg.get(&act.key) else {
                return Err(UiError::invalid_argument(format!(
                    "unregistered action `{}`",
                    act.key
                )));
            };
            let is_management_action = matches!(
                desc.category,
                RegistryActionCategory::ManagementConfig | RegistryActionCategory::JobControl
            ) || desc.required_permission.starts_with("management.");
            if is_management_action && !self.allow_management_actions {
                return Err(UiError::permission_denied(format!(
                    "permission denied for management action `{}` (management authorization required)",
                    act.key
                )));
            }
            if !self
                .granted_action_permissions
                .contains(desc.required_permission)
            {
                return Err(UiError::permission_denied(format!(
                    "permission denied for action `{}` (requires `{}`)",
                    act.key, desc.required_permission
                )));
            }
        }
        let draft_published = spec.mount.as_ref().is_some_and(|m| m.publish);
        if (draft_published || original_published_mount) && !self.can_publish_mounts {
            return Err(UiError::permission_denied(
                "cannot publish or modify published directory mounts",
            ));
        }
        Ok(())
    }
}

/// Lists all parts of the draft invalidated by changing `ViewSource` (§03).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceChangeImpact {
    pub invalid_predicate_fields: Vec<String>,
    pub invalid_groups: Vec<String>,
    pub invalid_order_indices: Vec<usize>,
    pub invalid_presentation_fields: Vec<String>,
    pub invalid_inspector_fields: Vec<String>,
    pub invalid_actions: Vec<String>,
}

impl SourceChangeImpact {
    pub fn is_empty(&self) -> bool {
        self.invalid_predicate_fields.is_empty()
            && self.invalid_groups.is_empty()
            && self.invalid_order_indices.is_empty()
            && self.invalid_presentation_fields.is_empty()
            && self.invalid_inspector_fields.is_empty()
            && self.invalid_actions.is_empty()
    }
}

/// Human-readable description of what exact object a `ScopedOrder` sorts (§04).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderTargetDescription {
    pub order_index: usize,
    pub scope: Vec<String>,
    /// `Some(group_field)` when sorting direct child groups; `None` when sorting leaf rows.
    pub sorts_group_field: Option<String>,
    pub scope_valid: bool,
}

/// Describe what object each `ScopedOrder` in `groups` sorts (used by Editor UI & validation).
pub fn describe_order_targets(
    groups: &[String],
    orders: &[ScopedOrder],
) -> Vec<OrderTargetDescription> {
    orders
        .iter()
        .enumerate()
        .map(|(idx, order)| {
            let scope_valid = groups.starts_with(&order.scope);
            let sorts_group_field = if scope_valid {
                groups.get(order.scope.len()).cloned()
            } else {
                None
            };
            OrderTargetDescription {
                order_index: idx,
                scope: order.scope.clone(),
                sorts_group_field,
                scope_valid,
            }
        })
        .collect()
}

/// Isolated preview result (zero writes or mount publication).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewPreviewResult {
    pub sections: Vec<SectionSnapshot>,
    pub rows: Vec<ViewRow>,
    pub total_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_diff: Option<MountDiffPreview>,
}

/// Optimistic concurrency conflict surfaced on `Save` (never blind overwrite!).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConflictResolution {
    pub current_remote: Box<ViewRecord>,
    #[serde(with = "crate::item_version_serde")]
    pub remote_version: ItemVersion,
    pub local_draft: Box<ViewSpec>,
}

/// Lifecycle phase of `ViewEditorSession`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewEditorPhase {
    #[default]
    Editing,
    Previewing,
    Saving,
    Conflict {
        resolution: Box<ConflictResolution>,
    },
    Saved,
    Cancelled,
    Error {
        error: UiError,
    },
}

/// Deterministic canonical digest string for an optional `ItemVersion` used to bind
/// `ConfirmMountChanges` strictly to the reviewed base version (Wave 3B P0 #3).
pub fn canonical_item_version_digest(version: Option<&ItemVersion>) -> Option<String> {
    let ver = version?;
    let mut pairs: Vec<(u64, u32)> = ver.iter().map(|p| (p.peer_id, p.counter)).collect();
    pairs.sort_unstable();
    Some(
        pairs
            .into_iter()
            .map(|(peer_id, counter)| format!("{peer_id}:{counter}"))
            .collect::<Vec<_>>()
            .join(","),
    )
}

/// Stable lookup key scoping retained Save-As commands across full editor teardown/recreation (F03).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingSaveAsKey {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_item_id: Option<String>,
}

impl PendingSaveAsKey {
    pub fn new(workspace_id: impl Into<String>, source_item_id: Option<String>) -> Self {
        Self {
            workspace_id: workspace_id.into(),
            source_item_id,
        }
    }
}

/// Returns true when a Save-As failure has an uncertain/indeterminate server commit outcome
/// (timeout, transport drop, cancellation) requiring preservation of the original `command_id` (F03).
pub fn is_uncertain_save_as_error(error: &UiError) -> bool {
    matches!(
        error.code,
        UiErrorCode::OutcomeUnknown
            | UiErrorCode::DeadlineExceeded
            | UiErrorCode::Unavailable
            | UiErrorCode::Cancelled
    )
}

/// Thread-safe, serializable ledger retaining unresolved/uncertain Save-As `command_id`s across
/// full `LiveViewEditorSession` teardown, drop, and fresh recreation (F03).
///
/// Hosts (FFI / Catalyst / Web) hold one `PendingSaveAsLedger` per workspace or app runtime
/// (optionally persisted via `to_json()` / `from_json()`) and pass a clone into every newly
/// opened editor session so closing an editor after a Save-As timeout and reopening a brand-new
/// session always reconciles the exact original `command_id` and creates strictly ONE view.
#[derive(Clone, Debug, Default)]
pub struct PendingSaveAsLedger {
    inner: Arc<Mutex<BTreeMap<PendingSaveAsKey, PendingSaveAsCommand>>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingSaveAsLedgerEntry {
    key: PendingSaveAsKey,
    command: PendingSaveAsCommand,
}

impl PendingSaveAsLedger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &PendingSaveAsKey) -> Option<PendingSaveAsCommand> {
        self.inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .get(key)
            .cloned()
    }

    pub fn record(&self, key: PendingSaveAsKey, command: PendingSaveAsCommand) {
        self.inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(key, command);
    }

    pub fn clear(&self, key: &PendingSaveAsKey) -> Option<PendingSaveAsCommand> {
        self.inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(key)
    }

    pub fn clear_command_id(&self, command_id: &str) {
        self.inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .retain(|_, cmd| cmd.command_id != command_id);
    }

    pub fn all_pending(&self) -> Vec<(PendingSaveAsKey, PendingSaveAsCommand)> {
        self.inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn to_json(&self) -> Result<String, UiError> {
        let entries: Vec<PendingSaveAsLedgerEntry> = self
            .all_pending()
            .into_iter()
            .map(|(key, command)| PendingSaveAsLedgerEntry { key, command })
            .collect();
        serde_json::to_string(&entries)
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))
    }

    pub fn from_json(json: &str) -> Result<Self, UiError> {
        let entries: Vec<PendingSaveAsLedgerEntry> =
            serde_json::from_str(json).map_err(|err| UiError::invalid_argument(err.to_string()))?;
        let mut map = BTreeMap::new();
        for entry in entries {
            map.insert(entry.key, entry.command);
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(map)),
        })
    }
}

/// Pending/uncertain Save-As command preserved across timeouts, cancel/close, and editor
/// reopen so reconnect reconciliation reuses the exact original `command_id` and never
/// creates duplicate saved views (F03).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingSaveAsCommand {
    pub command_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_item_id: Option<String>,
    pub new_name: String,
    pub spec: ViewSpec,
    #[serde(default)]
    pub awaiting_reconcile: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The last completed copy belongs to this command, never to a title match.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveAsReceipt {
    pub command_id: String,
    pub record: Box<ViewRecord>,
}

/// Snapshot emitted by ViewEditorSession.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewEditorSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_item_id: Option<String>,
    pub phase: ViewEditorPhase,
    pub draft: ViewSpec,
    pub dirty: bool,
    pub permissions: EditorPermissions,
    pub validation_errors: Vec<String>,
    pub source_change_impact: SourceChangeImpact,
    pub invalidated_order_indices: Vec<usize>,
    pub order_targets: Vec<OrderTargetDescription>,
    pub mount_plan_changed: bool,
    pub mount_confirmation_required: bool,
    pub mount_changes_confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_version_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_proposed_mount_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<ViewPreviewResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_rerandomized_scope: Option<Vec<String>>,
    /// Retained uncertain Save-As command awaiting confirmation or deterministic rejection (F03).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_save_as: Option<PendingSaveAsCommand>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub saved_as_receipt: Option<SaveAsReceipt>,
}

/// Intents driving `ViewEditorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewEditorIntent {
    SetName {
        name: String,
    },
    ChangeSource {
        source: ViewSource,
    },
    /// Explicitly strip all predicates, groups, orders, fields, and actions invalidated by source change.
    StripInvalidForSource,
    SetPredicate {
        predicate: Option<AppPredicate>,
    },
    /// Convenience typed predicate: append `work.rating100 >= 20 * min_stars` (A05).
    AddMinStarsFilter {
        min_stars: u8,
    },
    /// Convenience typed predicate: append `work.rating100 Missing` (Unrated, A05).
    AddUnratedFilter,
    /// Convenience typed predicate: append `work.hasVideo == value` or `work.hasImage == value`.
    AddMediaPresenceFilter {
        field: String,
        required: bool,
    },
    /// Convenience typed predicate: append explicit timezone-aware half-open `[start, end)`.
    AddTimeRangeFilter {
        range: TimeRangePredicate,
    },
    SetGroups {
        groups: Vec<String>,
    },
    ReorderGroup {
        from_index: usize,
        to_index: usize,
    },
    AddOrder {
        order: ScopedOrder,
    },
    /// Add a persistent random order rule at `scope` (generates seed if `seed == None`).
    AddRandomOrder {
        scope: Vec<String>,
        seed: Option<String>,
    },
    RemoveOrder {
        index: usize,
    },
    ReorderOrder {
        from_index: usize,
        to_index: usize,
    },
    SetOrderDirection {
        index: usize,
        direction: OrderDirection,
    },
    SetOrderScope {
        index: usize,
        scope: Vec<String>,
    },
    /// Explicit "Re-Randomize" generating a fresh persistent seed ONLY for `order_index`
    /// and launching an isolated preview (G02).
    ReRandomize {
        order_index: usize,
        new_seed: Option<String>,
    },
    SetLayout {
        layout: ViewLayout,
    },
    SetPresentation {
        presentation: ViewPresentation,
    },
    ReorderPresentationField {
        from_index: usize,
        to_index: usize,
    },
    SetActions {
        actions: Vec<ViewActionSpec>,
    },
    AddAction {
        action: ViewActionSpec,
    },
    SetMount {
        mount: Option<Box<ViewMountSpec>>,
    },
    /// Run isolated preview query + mount diff check (zero writes or mount publish).
    RequestPreview,
    /// Explicitly confirm mount publication changes after inspecting `MountDiffPreview`.
    /// When `proposed_digest` or `base_version_digest` is supplied, strictly verifies it matches
    /// the reviewed preview proof and current draft/base version (Wave 3B P0 #3).
    ConfirmMountChanges {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        proposed_digest: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_version_digest: Option<String>,
    },
    /// Save in place using OCC `expected_version`.
    Save {
        command_id: String,
    },
    /// After OCC conflict: rebase onto `remote_version` with `resolved_spec` and retry Save.
    ResolveConflictRebaseRetry {
        command_id: String,
        resolved_spec: Box<ViewSpec>,
    },
    /// Save an independent copy under a new ID, stripping `mount`/publish and opening an Unpinned tab.
    ///
    /// When `command_id` is omitted, the SDK assigns one idempotent command ID and
    /// reuses it across retries of the same Save-As draft so disconnect-after-commit never creates
    /// duplicate saved views (F03).
    SaveAs {
        new_name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
    },
    /// Dynamically update effective editor capabilities/permissions for an already-open session
    /// (e.g. when write/management authorization changes or is revoked live).
    SetPermissions {
        permissions: EditorPermissions,
    },
    /// Dynamically enforce or lift a read-only ceiling on an already-open editor session.
    SetReadOnlyCeiling {
        read_only: bool,
    },
    /// Reopen a cancelled editor session while preserving any pending/uncertain Save-As
    /// `command_id` awaiting reconciliation (F03).
    Reopen,
    /// Read-only receipt reconciliation for an uncertain pending Save-As command using its exact
    /// preserved `command_id`. NEVER auto-creates a view; if not applied or uncertain, retains the
    /// unresolved entry until an explicit user-triggered [`Self::RetryPendingSaveAs`].
    ReconcilePendingSaveAs,
    /// Explicit user-triggered, Rust-authorized retry of an unresolved pending Save-As command
    /// using its preserved `command_id` (issues `ViewEditorWork::SaveAsView`).
    RetryPendingSaveAs,
    /// Discard isolated draft and cancel any in-flight preview cleanly.
    /// Any in-flight or uncertain Save-As `command_id` is preserved for reconciliation (F03).
    Cancel,
}

impl ViewEditorIntent {
    /// Keep generated seeds in the input so replay never reads system entropy.
    pub fn prepare_random_seed(mut self, allocate: impl FnOnce() -> String) -> Self {
        match &mut self {
            Self::AddRandomOrder { seed, .. } | Self::ReRandomize { new_seed: seed, .. }
                if seed.is_none() =>
            {
                *seed = Some(allocate())
            }
            _ => {}
        }
        self
    }

    /// Prepare the recorded command at the SDK boundary, before the reducer runs.
    /// A pending operation is authoritative, including across a lost acknowledgement.
    pub fn prepare_save_as(
        mut self,
        pending: Option<&PendingSaveAsCommand>,
        allocate: impl FnOnce() -> String,
    ) -> Self {
        if let Self::SaveAs {
            new_name,
            command_id,
        } = &mut self
        {
            if let Some(existing) = pending.filter(|p| p.new_name == *new_name) {
                *command_id = Some(existing.command_id.clone());
            } else if command_id.is_none() {
                *command_id = Some(allocate());
            }
        }
        self
    }
}

/// Asynchronous work emitted by `ViewEditorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewEditorWork {
    RunIsolatedPreview {
        original_item_id: Option<String>,
        draft: Box<ViewSpec>,
    },
    SaveView {
        command_id: String,
        item_id: Option<String>,
        #[serde(default, with = "crate::item_version_serde::option")]
        expected_version: Option<ItemVersion>,
        spec: Box<ViewSpec>,
        enabled: bool,
    },
    SaveAsView {
        command_id: String,
        source_item_id: Option<String>,
        new_name: String,
        spec: Box<ViewSpec>,
    },
    /// Read-only receipt check for a pending Save-As command; NEVER calls `ViewStore::create`.
    ReconcileSaveAsReceipt {
        command_id: String,
        source_item_id: Option<String>,
        new_name: String,
        spec: Box<ViewSpec>,
    },
}

/// Authoritative result of a read-only Save-As receipt check (`ViewEditorWork::ReconcileSaveAsReceipt`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum SaveAsReconcileOutcome {
    ConfirmedApplied {
        record: Box<ViewRecord>,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
    },
    ConfirmedNotApplied,
    Unknown {
        reason: String,
    },
    Conflict {
        error: UiError,
    },
}

/// Asynchronous replies returned to `ViewEditorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewEditorReply {
    PreviewReady {
        preview: Box<ViewPreviewResult>,
    },
    PreviewFailed {
        error: UiError,
    },
    Saved {
        record: Box<ViewRecord>,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
    },
    SaveConflict {
        current_remote: Box<ViewRecord>,
        #[serde(with = "crate::item_version_serde")]
        remote_version: ItemVersion,
    },
    SaveFailed {
        error: UiError,
    },
    SavedAs {
        record: Box<ViewRecord>,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
    },
    SaveAsReceiptReconciled {
        command_id: String,
        outcome: SaveAsReconcileOutcome,
    },
}

/// Business facts emitted by `ViewEditorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewEditorFact {
    ReRandomized,
    SavedInPlace {
        item_id: String,
        spec: Box<ViewSpec>,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
    },
    SavedAsNewView {
        command_id: String,
        item_id: String,
        record: Box<ViewRecord>,
        open_unpinned_tab: bool,
    },
    MountConfirmationRequired {
        current_digest: Option<String>,
        proposed_digest: Option<String>,
    },
    ValidationBlocked {
        errors: Vec<String>,
    },
    Cancelled,
}

/// Allowlisted metric categories for `ViewEditorSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewEditorMetric {
    Previewed,
    Saved,
    SavedAs,
    ConflictEncountered,
    ReRandomized,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct InFlightPreview {
    task_id: TaskId,
    proposed_mount_digest: Option<String>,
    base_version: Option<ItemVersion>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MountPreviewProof {
    proposed_digest: Option<String>,
    base_version: Option<ItemVersion>,
    requires_confirmation: bool,
}

/// Portable `rust-state` feature owning isolated view draft editing and save lifecycle.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewEditorSession {
    is_new: bool,
    original_item_id: Option<String>,
    // The engine builder moves the whole session by value on the Swift polling stack.
    original_spec: Box<ViewSpec>,
    original_enabled: bool,
    expected_version: Option<ItemVersion>,
    draft: Box<ViewSpec>,
    permissions: EditorPermissions,
    read_only_ceiling: bool,
    phase: ViewEditorPhase,
    validation_errors: Vec<String>,
    source_change_impact: SourceChangeImpact,
    invalidated_order_indices: Vec<usize>,
    mount_plan_changed: bool,
    preview: Option<ViewPreviewResult>,
    in_flight_preview: Option<InFlightPreview>,
    last_successful_preview: Option<MountPreviewProof>,
    confirmed_mount: Option<(Option<String>, Option<ItemVersion>)>,
    last_rerandomized_scope: Option<Vec<String>>,
    /// Retained pending/uncertain Save-As command preserved across timeouts, cancel/close,
    /// and editor reopen until explicitly confirmed or deterministically rejected (F03).
    pending_save_as_command: Option<PendingSaveAsCommand>,
    saved_as_receipt: Option<SaveAsReceipt>,
    preview_slot: Option<TaskId>,
    save_slot: Option<TaskId>,
}

impl ViewEditorSession {
    /// Open an isolated editor draft cloned from an existing persisted `ViewRecord`.
    pub fn from_record(
        record: &ViewRecord,
        expected_version: Option<ItemVersion>,
        permissions: EditorPermissions,
    ) -> Self {
        let mut session = Self {
            is_new: false,
            original_item_id: Some(record.item_id.clone()),
            original_spec: Box::new(record.spec.clone()),
            original_enabled: record.enabled,
            expected_version,
            draft: Box::new(record.spec.clone()),
            permissions,
            read_only_ceiling: false,
            phase: ViewEditorPhase::Editing,
            validation_errors: Vec::new(),
            source_change_impact: SourceChangeImpact::default(),
            invalidated_order_indices: Vec::new(),
            mount_plan_changed: false,
            preview: None,
            in_flight_preview: None,
            last_successful_preview: None,
            confirmed_mount: None,
            last_rerandomized_scope: None,
            pending_save_as_command: None,
            saved_as_receipt: None,
            preview_slot: None,
            save_slot: None,
        };
        session.recompute_validation();
        session
    }

    /// Open an isolated editor draft for a brand-new `ViewSpec`.
    ///
    /// Brand-new definitions have NO persisted baseline mount so any draft declaring
    /// a mount (and especially `mount.publish = true`) always triggers mount-change
    /// detection, preview confirmation, and `can_publish_mounts` enforcement.
    pub fn for_new_spec(spec: ViewSpec, permissions: EditorPermissions) -> Self {
        let mut session = Self {
            is_new: true,
            original_item_id: None,
            original_spec: Box::new(spec.clone()),
            original_enabled: true,
            expected_version: None,
            draft: Box::new(spec),
            permissions,
            read_only_ceiling: false,
            phase: ViewEditorPhase::Editing,
            validation_errors: Vec::new(),
            source_change_impact: SourceChangeImpact::default(),
            invalidated_order_indices: Vec::new(),
            mount_plan_changed: false,
            preview: None,
            in_flight_preview: None,
            last_successful_preview: None,
            confirmed_mount: None,
            last_rerandomized_scope: None,
            pending_save_as_command: None,
            saved_as_receipt: None,
            preview_slot: None,
            save_slot: None,
        };
        session.recompute_validation();
        session
    }

    pub fn draft(&self) -> &ViewSpec {
        &self.draft
    }

    pub fn validation_errors(&self) -> &[String] {
        &self.validation_errors
    }

    /// Return any pending/uncertain Save-As command retained for reconnect/reopen reconciliation (F03).
    pub fn pending_save_as(&self) -> Option<&PendingSaveAsCommand> {
        self.pending_save_as_command.as_ref()
    }

    /// Seed a freshly reopened `ViewEditorSession` with a pending/uncertain Save-As command
    /// preserved before a prior editor close/cancel (F03).
    pub fn with_pending_save_as(mut self, pending: Option<PendingSaveAsCommand>) -> Self {
        self.pending_save_as_command = pending;
        self
    }

    fn append_predicate(&mut self, next: AppPredicate) {
        self.draft.query.predicate = match self.draft.query.predicate.take() {
            None => Some(next),
            Some(AppPredicate::All(mut all)) => {
                all.all.push(next);
                Some(AppPredicate::All(all))
            }
            Some(existing) => Some(AppPredicate::all(vec![existing, next])),
        };
    }

    fn compute_source_impact(&self) -> SourceChangeImpact {
        let source = self.draft.source.kind();
        let fields = FieldRegistry::builtin();
        let actions = ActionRegistry::builtin();
        let mut impact = SourceChangeImpact::default();

        if let Some(pred) = &self.draft.query.predicate {
            collect_invalid_predicate_fields(
                source,
                pred,
                &fields,
                &mut impact.invalid_predicate_fields,
            );
        }
        for group in &self.draft.query.groups {
            if !fields
                .get(source, group)
                .is_some_and(|d| d.capabilities.group)
            {
                impact.invalid_groups.push(group.clone());
            }
        }
        for (idx, order) in self.draft.query.orders.iter().enumerate() {
            let valid_scope = self.draft.query.groups.starts_with(&order.scope);
            let valid_field = match &order.kind {
                OrderKind::Field { field, .. } => fields
                    .get(source, field)
                    .is_some_and(|d| d.capabilities.sort),
                OrderKind::Random { .. } => true,
            };
            if !valid_scope || !valid_field {
                impact.invalid_order_indices.push(idx);
            }
        }
        for f in &self.draft.presentation.fields {
            if fields.get(source, &f.key).is_none() {
                impact.invalid_presentation_fields.push(f.key.clone());
            }
        }
        for key in &self.draft.presentation.inspector {
            if fields.get(source, key).is_none() {
                impact.invalid_inspector_fields.push(key.clone());
            }
        }
        for act in &self.draft.actions {
            if !actions
                .get(&act.key)
                .is_some_and(|d| d.allowed_sources.contains(&source))
            {
                impact.invalid_actions.push(act.key.clone());
            }
        }
        impact
    }

    fn validate_fields_and_actions(&self, spec: &ViewSpec, errors: &mut Vec<String>) {
        // Enforce permission checks on denied fields and bound actions (A05, F03).
        let actions_reg = ActionRegistry::builtin();
        for f in &spec.presentation.fields {
            if self.permissions.denied_field_keys.contains(&f.key) {
                errors.push(format!(
                    "permission denied for presentation field `{}`",
                    f.key
                ));
            }
        }
        for key in &spec.presentation.inspector {
            if self.permissions.denied_field_keys.contains(key) {
                errors.push(format!("permission denied for inspector field `{key}`"));
            }
        }
        if let Some(pred) = &spec.query.predicate {
            let mut pred_fields = Vec::new();
            collect_all_predicate_fields(pred, &mut pred_fields);
            for key in pred_fields {
                if self.permissions.denied_field_keys.contains(&key) {
                    errors.push(format!("permission denied for filter field `{key}`"));
                }
            }
        }
        for act in &spec.actions {
            if let Some(desc) = actions_reg.get(&act.key) {
                let is_management_action = matches!(
                    desc.category,
                    RegistryActionCategory::ManagementConfig | RegistryActionCategory::JobControl
                ) || desc.required_permission.starts_with("management.");
                if is_management_action && !self.permissions.allow_management_actions {
                    errors.push(format!(
                        "permission denied for management action `{}` (management authorization required)",
                        act.key
                    ));
                } else if !self
                    .permissions
                    .granted_action_permissions
                    .contains(desc.required_permission)
                {
                    errors.push(format!(
                        "permission denied for action `{}` (requires `{}`)",
                        act.key, desc.required_permission
                    ));
                }
            } else {
                errors.push(format!("unregistered action `{}`", act.key));
            }
        }
    }

    fn recompute_validation(&mut self) {
        self.validation_errors.clear();
        self.invalidated_order_indices = self
            .draft
            .query
            .orders
            .iter()
            .enumerate()
            .filter_map(|(idx, order)| {
                (!self.draft.query.groups.starts_with(&order.scope)).then_some(idx)
            })
            .collect();

        if let Err(err) = validate_view_spec(&self.draft) {
            self.validation_errors.push(err.to_string());
        }

        let mut perm_errors = Vec::new();
        self.validate_fields_and_actions(&self.draft, &mut perm_errors);
        self.validation_errors.extend(perm_errors);

        let orig_digest = self.baseline_mount_digest();
        let draft_digest = self.draft.mount_plan_digest();
        self.mount_plan_changed = match (orig_digest, draft_digest) {
            (Ok(a), Ok(b)) => a != b,
            _ => true,
        };

        if !self.has_valid_mount_confirmation() {
            self.confirmed_mount = None;
        }

        // Enforce `can_publish_mounts` whenever publishing or modifying a published mount,
        // independently of digest equality (covers brand-new published specs, unpublishing,
        // and conflict-rebase retries).
        let orig_published = self.baseline_mount().is_some_and(|m| m.publish);
        let draft_published = self.draft.mount.as_ref().is_some_and(|m| m.publish);
        if (draft_published || orig_published)
            && (!self.permissions.can_publish_mounts || self.read_only_ceiling)
        {
            self.validation_errors.push(
                "permission denied: cannot publish or modify published directory mounts".into(),
            );
        }
    }

    fn effective_permissions(&self) -> EditorPermissions {
        let mut perms = self.permissions.clone();
        if self.read_only_ceiling {
            perms.can_write_views = false;
            perms.can_publish_mounts = false;
        }
        perms
    }

    fn writes_allowed(&self) -> bool {
        self.permissions.can_write_views && !self.read_only_ceiling
    }

    fn baseline_mount(&self) -> Option<&ViewMountSpec> {
        if self.is_new {
            None
        } else {
            self.original_spec.mount.as_ref()
        }
    }

    fn baseline_mount_digest(&self) -> Result<Option<String>, weft_core::ConnectError> {
        if self.is_new {
            Ok(None)
        } else {
            self.original_spec.mount_plan_digest()
        }
    }

    fn has_matching_successful_preview(&self) -> bool {
        let Ok(draft_digest) = self.draft.mount_plan_digest() else {
            return false;
        };
        self.preview
            .as_ref()
            .is_some_and(|p| p.mount_diff.is_some())
            && self.last_successful_preview.as_ref().is_some_and(|proof| {
                proof.proposed_digest == draft_digest && proof.base_version == self.expected_version
            })
    }

    fn has_valid_mount_confirmation(&self) -> bool {
        let Ok(draft_digest) = self.draft.mount_plan_digest() else {
            return false;
        };
        self.has_matching_successful_preview()
            && self
                .confirmed_mount
                .as_ref()
                .is_some_and(|(confirmed_digest, confirmed_base)| {
                    *confirmed_digest == draft_digest && *confirmed_base == self.expected_version
                })
    }

    fn mount_confirmation_required(&self) -> bool {
        let preview_requires = self.last_successful_preview.as_ref().is_some_and(|proof| {
            proof.requires_confirmation
                && proof.base_version == self.expected_version
                && self.draft.mount_plan_digest().ok() == Some(proof.proposed_digest.clone())
        });
        let orig_published = self.baseline_mount().is_some_and(|m| m.publish);
        let draft_published = self.draft.mount.as_ref().is_some_and(|m| m.publish);
        let needs_confirmation =
            self.mount_plan_changed || preview_requires || (orig_published != draft_published);
        needs_confirmation && !self.has_valid_mount_confirmation()
    }

    fn dispatch_isolated_preview(&mut self, cx: &mut Context<ViewEditorWork, ViewEditorFact>) {
        let proposed_mount_digest = self.draft.mount_plan_digest().ok().flatten();
        let base_version = self.expected_version.clone();
        self.phase = ViewEditorPhase::Previewing;
        let task_id = cx.run_latest(
            &mut self.preview_slot,
            ViewEditorWork::RunIsolatedPreview {
                original_item_id: self.original_item_id.clone(),
                draft: self.draft.clone(),
            },
        );
        self.in_flight_preview = Some(InFlightPreview {
            task_id,
            proposed_mount_digest,
            base_version,
        });
    }

    fn validate_and_dispatch_save(
        &mut self,
        command_id: String,
        cx: &mut Context<ViewEditorWork, ViewEditorFact>,
    ) -> bool {
        self.recompute_validation();
        if !self.writes_allowed() {
            cx.fact(ViewEditorFact::ValidationBlocked {
                errors: vec![
                    "permission denied: read-only editor cannot persist view changes".into(),
                ],
            });
            return false;
        }
        if self.original_item_id.is_some() && self.expected_version.is_none() {
            cx.fact(ViewEditorFact::ValidationBlocked {
                errors: vec![
                    "existing view save requires expected_version for optimistic concurrency"
                        .into(),
                ],
            });
            return false;
        }
        if !self.validation_errors.is_empty() {
            cx.fact(ViewEditorFact::ValidationBlocked {
                errors: self.validation_errors.clone(),
            });
            return false;
        }
        if self.mount_confirmation_required() {
            cx.fact(ViewEditorFact::MountConfirmationRequired {
                current_digest: self.baseline_mount_digest().ok().flatten(),
                proposed_digest: self.draft.mount_plan_digest().ok().flatten(),
            });
            return false;
        }
        self.saved_as_receipt = None;
        self.phase = ViewEditorPhase::Saving;
        cx.run_latest(
            &mut self.save_slot,
            ViewEditorWork::SaveView {
                command_id,
                item_id: self.original_item_id.clone(),
                expected_version: self.expected_version.clone(),
                spec: self.draft.clone(),
                enabled: self.original_enabled,
            },
        );
        true
    }

    fn build_save_as_spec(&self, new_name: String) -> ViewSpec {
        let mut copy = (*self.draft).clone();
        copy.name = new_name;
        // Preserve read-only directory reference when stripping self-mount (matching `ViewStore::save_as`).
        if let ViewSource::Directory { view_id, subroot } = &mut copy.source
            && view_id.is_none()
            && self.original_spec.mount.is_some()
            && let Some(orig_id) = &self.original_item_id
        {
            *view_id = Some(orig_id.clone());
            if subroot.is_empty()
                && let Some(mount) = &self.original_spec.mount
                && !mount.subroot.is_empty()
            {
                *subroot = mount.subroot.clone();
            }
        }
        // Always strip mount & publish authority on Save-As!
        copy.mount = None;
        copy
    }

    fn reconcile_pending_save_as(&mut self, cx: &mut Context<ViewEditorWork, ViewEditorFact>) {
        let Some(pending) = self.pending_save_as_command.clone() else {
            return;
        };
        let mut errors = Vec::new();
        if let Err(err) = validate_view_spec(&pending.spec) {
            errors.push(err.to_string());
        }
        if !errors.is_empty() {
            cx.fact(ViewEditorFact::ValidationBlocked { errors });
            return;
        }
        self.saved_as_receipt = None;
        cx.run_latest(
            &mut self.save_slot,
            ViewEditorWork::ReconcileSaveAsReceipt {
                command_id: pending.command_id,
                source_item_id: pending.source_item_id,
                new_name: pending.new_name,
                spec: Box::new(pending.spec),
            },
        );
    }

    fn retry_pending_save_as(&mut self, cx: &mut Context<ViewEditorWork, ViewEditorFact>) {
        if !self.writes_allowed() {
            cx.fact(ViewEditorFact::ValidationBlocked {
                errors: vec!["permission denied: read-only editor cannot retry SaveAs view".into()],
            });
            return;
        }
        let Some(pending) = self.pending_save_as_command.clone() else {
            return;
        };
        let mut errors = Vec::new();
        if let Err(err) = validate_view_spec(&pending.spec) {
            errors.push(err.to_string());
        }
        self.validate_fields_and_actions(&pending.spec, &mut errors);
        if !errors.is_empty() {
            cx.fact(ViewEditorFact::ValidationBlocked { errors });
            return;
        }
        self.saved_as_receipt = None;
        self.phase = ViewEditorPhase::Saving;
        cx.run_latest(
            &mut self.save_slot,
            ViewEditorWork::SaveAsView {
                command_id: pending.command_id,
                source_item_id: pending.source_item_id,
                new_name: pending.new_name,
                spec: Box::new(pending.spec),
            },
        );
    }
}

fn collect_invalid_predicate_fields(
    source: ViewSourceKind,
    pred: &AppPredicate,
    fields: &FieldRegistry,
    out: &mut Vec<String>,
) {
    match pred {
        AppPredicate::All(a) => {
            for child in &a.all {
                collect_invalid_predicate_fields(source, child, fields, out);
            }
        }
        AppPredicate::Any(a) => {
            for child in &a.any {
                collect_invalid_predicate_fields(source, child, fields, out);
            }
        }
        AppPredicate::Not(n) => collect_invalid_predicate_fields(source, &n.not, fields, out),
        AppPredicate::TimeRange(r) => {
            if !fields
                .get(source, &r.time_range.field)
                .is_some_and(|d| d.capabilities.filter)
            {
                out.push(r.time_range.field.clone());
            }
        }
        AppPredicate::Field(fp) => {
            if !fields
                .get(source, &fp.field)
                .is_some_and(|d| d.capabilities.filter)
            {
                out.push(fp.field.clone());
            }
        }
    }
}

fn collect_all_predicate_fields(pred: &AppPredicate, out: &mut Vec<String>) {
    match pred {
        AppPredicate::All(a) => {
            for child in &a.all {
                collect_all_predicate_fields(child, out);
            }
        }
        AppPredicate::Any(a) => {
            for child in &a.any {
                collect_all_predicate_fields(child, out);
            }
        }
        AppPredicate::Not(n) => collect_all_predicate_fields(&n.not, out),
        AppPredicate::TimeRange(r) => out.push(r.time_range.field.clone()),
        AppPredicate::Field(fp) => out.push(fp.field.clone()),
    }
}

fn strip_invalid_predicates(
    source: ViewSourceKind,
    pred: AppPredicate,
    fields: &FieldRegistry,
) -> Option<AppPredicate> {
    match pred {
        AppPredicate::All(a) => {
            let kept: Vec<_> = a
                .all
                .into_iter()
                .filter_map(|c| strip_invalid_predicates(source, c, fields))
                .collect();
            (!kept.is_empty()).then(|| AppPredicate::all(kept))
        }
        AppPredicate::Any(a) => {
            let kept: Vec<_> = a
                .any
                .into_iter()
                .filter_map(|c| strip_invalid_predicates(source, c, fields))
                .collect();
            (!kept.is_empty()).then(|| AppPredicate::any(kept))
        }
        AppPredicate::Not(n) => {
            strip_invalid_predicates(source, *n.not, fields).map(AppPredicate::negate)
        }
        AppPredicate::TimeRange(r) => fields
            .get(source, &r.time_range.field)
            .is_some_and(|d| d.capabilities.filter)
            .then_some(AppPredicate::TimeRange(r)),
        AppPredicate::Field(fp) => fields
            .get(source, &fp.field)
            .is_some_and(|d| d.capabilities.filter)
            .then_some(AppPredicate::Field(fp)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViewEditorExpected {
    Preview,
    Save(Option<String>),
    SaveAs(String),
    ReconcileSaveAs(String),
}
impl Feature for ViewEditorSession {
    type ExpectedReply = ViewEditorExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use ViewEditorExpected as E;
        use ViewEditorWork as W;
        match work {
            W::RunIsolatedPreview { .. } => E::Preview,
            W::SaveView { item_id, .. } => E::Save(item_id.clone()),
            W::SaveAsView { command_id, .. } => E::SaveAs(command_id.clone()),
            W::ReconcileSaveAsReceipt { command_id, .. } => E::ReconcileSaveAs(command_id.clone()),
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use ViewEditorExpected as E;
        use ViewEditorReply as R;
        match (expected, reply) {
            (E::Preview, R::PreviewReady { .. } | R::PreviewFailed { .. }) => {
                self.preview_slot == Some(id)
            }
            (E::Save(item), R::Saved { record, .. }) => {
                self.save_slot == Some(id)
                    && item
                        .as_ref()
                        .is_none_or(|item_id| item_id == &record.item_id)
            }
            (E::Save(Some(item)), R::SaveConflict { current_remote, .. }) => {
                self.save_slot == Some(id) && item == &current_remote.item_id
            }
            (E::Save(_), R::SaveFailed { .. }) => self.save_slot == Some(id),
            (E::SaveAs(command), R::SavedAs { .. } | R::SaveFailed { .. }) => {
                self.save_slot == Some(id)
                    && self
                        .pending_save_as_command
                        .as_ref()
                        .is_some_and(|pending| pending.command_id == *command)
            }
            (E::ReconcileSaveAs(command), R::SaveAsReceiptReconciled { command_id, .. }) => {
                self.save_slot == Some(id)
                    && command_id == command
                    && self
                        .pending_save_as_command
                        .as_ref()
                        .is_some_and(|pending| pending.command_id == *command)
            }
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.view_editor/v4";

    type Intent = ViewEditorIntent;
    type Reply = ViewEditorReply;
    type Work = ViewEditorWork;
    type Fact = ViewEditorFact;
    type View = ViewEditorSnapshot;
    type Metric = ViewEditorMetric;

    fn view(&self) -> Self::View {
        ViewEditorSnapshot {
            original_item_id: self.original_item_id.clone(),
            phase: self.phase.clone(),
            draft: (*self.draft).clone(),
            dirty: self.is_new || self.draft != self.original_spec,
            permissions: self.effective_permissions(),
            validation_errors: self.validation_errors.clone(),
            source_change_impact: self.source_change_impact.clone(),
            invalidated_order_indices: self.invalidated_order_indices.clone(),
            order_targets: describe_order_targets(
                &self.draft.query.groups,
                &self.draft.query.orders,
            ),
            mount_plan_changed: self.mount_plan_changed,
            mount_confirmation_required: self.mount_confirmation_required(),
            mount_changes_confirmed: self.has_valid_mount_confirmation(),
            base_version_digest: canonical_item_version_digest(self.expected_version.as_ref()),
            preview_proposed_mount_digest: self
                .last_successful_preview
                .as_ref()
                .and_then(|proof| proof.proposed_digest.clone()),
            preview: self.preview.clone(),
            last_rerandomized_scope: self.last_rerandomized_scope.clone(),
            pending_save_as: self.pending_save_as_command.clone(),
            saved_as_receipt: self.saved_as_receipt.clone(),
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Receive {
                reply: ViewEditorReply::PreviewReady { .. },
                ..
            } => vec![ViewEditorMetric::Previewed],
            Input::Receive {
                reply: ViewEditorReply::Saved { .. },
                ..
            } => vec![ViewEditorMetric::Saved],
            Input::Receive {
                reply:
                    ViewEditorReply::SavedAs { .. }
                    | ViewEditorReply::SaveAsReceiptReconciled {
                        outcome: SaveAsReconcileOutcome::ConfirmedApplied { .. },
                        ..
                    },
                ..
            } => vec![ViewEditorMetric::SavedAs],
            Input::Receive {
                reply: ViewEditorReply::SaveConflict { .. },
                ..
            } => vec![ViewEditorMetric::ConflictEncountered],
            Input::Send(ViewEditorIntent::ReRandomize { .. })
                if step.facts.contains(&ViewEditorFact::ReRandomized) =>
            {
                vec![ViewEditorMetric::ReRandomized]
            }
            Input::Send(ViewEditorIntent::Cancel)
                if step.facts.contains(&ViewEditorFact::Cancelled) =>
            {
                vec![ViewEditorMetric::Cancelled]
            }
            _ => Vec::new(),
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if matches!(self.phase, ViewEditorPhase::Cancelled) {
            match input {
                Input::Send(ViewEditorIntent::Reopen) => {
                    self.phase = ViewEditorPhase::Editing;
                    self.recompute_validation();
                }
                Input::Send(ViewEditorIntent::ReconcilePendingSaveAs) => {
                    self.reconcile_pending_save_as(cx);
                }
                Input::Send(ViewEditorIntent::RetryPendingSaveAs) => {
                    self.retry_pending_save_as(cx);
                }
                _ => {}
            }
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                ViewEditorIntent::SetName { name } => {
                    self.draft.name = name.clone();
                    self.recompute_validation();
                }
                ViewEditorIntent::ChangeSource { source } => {
                    self.draft.source = source.clone();
                    self.source_change_impact = self.compute_source_impact();
                    self.recompute_validation();
                }
                ViewEditorIntent::StripInvalidForSource => {
                    let source = self.draft.source.kind();
                    let fields = FieldRegistry::builtin();
                    let actions = ActionRegistry::builtin();
                    if let Some(pred) = self.draft.query.predicate.take() {
                        self.draft.query.predicate =
                            strip_invalid_predicates(source, pred, &fields);
                    }
                    self.draft
                        .query
                        .groups
                        .retain(|g| fields.get(source, g).is_some_and(|d| d.capabilities.group));
                    let groups_snapshot = self.draft.query.groups.clone();
                    self.draft.query.orders.retain(|order| {
                        groups_snapshot.starts_with(&order.scope)
                            && match &order.kind {
                                OrderKind::Field { field, .. } => fields
                                    .get(source, field)
                                    .is_some_and(|d| d.capabilities.sort),
                                OrderKind::Random { .. } => true,
                            }
                    });
                    self.draft
                        .presentation
                        .fields
                        .retain(|f| fields.get(source, &f.key).is_some());
                    self.draft
                        .presentation
                        .inspector
                        .retain(|k| fields.get(source, k).is_some());
                    self.draft.actions.retain(|a| {
                        actions
                            .get(&a.key)
                            .is_some_and(|d| d.allowed_sources.contains(&source))
                    });
                    self.source_change_impact = self.compute_source_impact();
                    self.recompute_validation();
                }
                ViewEditorIntent::SetPredicate { predicate } => {
                    self.draft.query.predicate = predicate.clone();
                    self.recompute_validation();
                }
                ViewEditorIntent::AddMinStarsFilter { min_stars } => {
                    let threshold = i64::from(*min_stars) * 20;
                    self.append_predicate(AppPredicate::field(
                        "work.rating100",
                        FieldOp::Gte,
                        serde_json::json!(threshold),
                    ));
                    self.recompute_validation();
                }
                ViewEditorIntent::AddUnratedFilter => {
                    self.append_predicate(AppPredicate::missing("work.rating100"));
                    self.recompute_validation();
                }
                ViewEditorIntent::AddMediaPresenceFilter { field, required } => {
                    self.append_predicate(AppPredicate::field(
                        field.clone(),
                        FieldOp::Eq,
                        serde_json::json!(*required),
                    ));
                    self.recompute_validation();
                }
                ViewEditorIntent::AddTimeRangeFilter { range } => {
                    self.append_predicate(AppPredicate::time_range(range.clone()));
                    self.recompute_validation();
                }
                ViewEditorIntent::SetGroups { groups } => {
                    self.draft.query.groups = groups.clone();
                    self.recompute_validation();
                }
                ViewEditorIntent::ReorderGroup {
                    from_index,
                    to_index,
                } => {
                    let len = self.draft.query.groups.len();
                    if *from_index < len && *to_index < len && from_index != to_index {
                        let g = self.draft.query.groups.remove(*from_index);
                        self.draft.query.groups.insert(*to_index, g);
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::AddOrder { order } => {
                    self.draft.query.orders.push(order.clone());
                    self.recompute_validation();
                }
                ViewEditorIntent::AddRandomOrder { scope, seed } => {
                    let Some(chosen_seed) = seed.clone().filter(|s| !s.trim().is_empty()) else {
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec!["random order requires a seed".into()],
                        });
                        return;
                    };
                    self.draft
                        .query
                        .orders
                        .push(ScopedOrder::random(scope.clone(), chosen_seed));
                    self.recompute_validation();
                }
                ViewEditorIntent::RemoveOrder { index } => {
                    if *index < self.draft.query.orders.len() {
                        self.draft.query.orders.remove(*index);
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::ReorderOrder {
                    from_index,
                    to_index,
                } => {
                    let len = self.draft.query.orders.len();
                    if *from_index < len && *to_index < len && from_index != to_index {
                        let o = self.draft.query.orders.remove(*from_index);
                        self.draft.query.orders.insert(*to_index, o);
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::SetOrderDirection { index, direction } => {
                    if let Some(order) = self.draft.query.orders.get_mut(*index)
                        && let OrderKind::Field { direction: dir, .. } = &mut order.kind
                    {
                        *dir = *direction;
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::SetOrderScope { index, scope } => {
                    if let Some(order) = self.draft.query.orders.get_mut(*index) {
                        order.scope = scope.clone();
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::ReRandomize {
                    order_index,
                    new_seed,
                } => {
                    let Some(order) = self.draft.query.orders.get_mut(*order_index) else {
                        return;
                    };
                    let scope = order.scope.clone();
                    if let OrderKind::Random { seed } = &mut order.kind {
                        let Some(replacement) = new_seed
                            .as_ref()
                            .filter(|s| !s.trim().is_empty() && *s != seed)
                        else {
                            cx.fact(ViewEditorFact::ValidationBlocked {
                                errors: vec!["re-randomization requires a new seed".into()],
                            });
                            return;
                        };
                        seed.clone_from(replacement);
                        cx.fact(ViewEditorFact::ReRandomized);
                        self.last_rerandomized_scope = Some(scope);
                        self.recompute_validation();
                        if self.validation_errors.is_empty() {
                            self.dispatch_isolated_preview(cx);
                        }
                    }
                }
                ViewEditorIntent::SetLayout { layout } => {
                    self.draft.presentation.layout = *layout;
                    self.recompute_validation();
                }
                ViewEditorIntent::SetPresentation { presentation } => {
                    self.draft.presentation = presentation.clone();
                    self.recompute_validation();
                }
                ViewEditorIntent::ReorderPresentationField {
                    from_index,
                    to_index,
                } => {
                    let len = self.draft.presentation.fields.len();
                    if *from_index < len && *to_index < len && from_index != to_index {
                        let f: ViewFieldDisplay =
                            self.draft.presentation.fields.remove(*from_index);
                        self.draft.presentation.fields.insert(*to_index, f);
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::SetActions { actions } => {
                    self.draft.actions = actions.clone();
                    self.recompute_validation();
                }
                ViewEditorIntent::AddAction { action } => {
                    self.draft.actions.push(action.clone());
                    self.recompute_validation();
                }
                ViewEditorIntent::SetMount { mount } => {
                    self.draft.mount = mount.as_deref().cloned();
                    self.confirmed_mount = None;
                    self.last_successful_preview = None;
                    cx.cancel_slot(&mut self.preview_slot);
                    self.in_flight_preview = None;
                    if let Some(preview) = &mut self.preview {
                        preview.mount_diff = None;
                    }
                    if matches!(self.phase, ViewEditorPhase::Previewing) {
                        self.phase = ViewEditorPhase::Editing;
                    }
                    self.recompute_validation();
                }
                ViewEditorIntent::RequestPreview => {
                    self.recompute_validation();
                    if !self.validation_errors.is_empty() {
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: self.validation_errors.clone(),
                        });
                        return;
                    }
                    self.dispatch_isolated_preview(cx);
                }
                ViewEditorIntent::ConfirmMountChanges {
                    proposed_digest,
                    base_version_digest,
                } => {
                    self.recompute_validation();
                    if !self.has_matching_successful_preview() {
                        self.confirmed_mount = None;
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec![
                                "mount confirmation requires a matching successful preview for the current draft and base version"
                                    .into(),
                            ],
                        });
                        return;
                    }
                    let Some(proof) = self.last_successful_preview.as_ref() else {
                        self.confirmed_mount = None;
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec!["missing reviewed mount preview proof".into()],
                        });
                        return;
                    };
                    if let Some(supplied_proposed) = proposed_digest
                        && proof.proposed_digest.as_deref() != Some(supplied_proposed.as_str())
                    {
                        self.confirmed_mount = None;
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec![
                                "mount confirmation proposed_digest does not match reviewed preview"
                                    .into(),
                            ],
                        });
                        return;
                    }
                    let current_base_digest =
                        canonical_item_version_digest(proof.base_version.as_ref());
                    if let Some(supplied_base) = base_version_digest
                        && current_base_digest.as_deref() != Some(supplied_base.as_str())
                    {
                        self.confirmed_mount = None;
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec![
                                "mount confirmation base_version_digest does not match reviewed base version"
                                    .into(),
                            ],
                        });
                        return;
                    }
                    if let Ok(draft_digest) = self.draft.mount_plan_digest() {
                        self.confirmed_mount = Some((draft_digest, self.expected_version.clone()));
                    } else {
                        self.confirmed_mount = None;
                    }
                }
                ViewEditorIntent::Save { command_id } => {
                    let _ = self.validate_and_dispatch_save(command_id.clone(), cx);
                }
                ViewEditorIntent::ResolveConflictRebaseRetry {
                    command_id,
                    resolved_spec,
                } => {
                    let ViewEditorPhase::Conflict { resolution } = &self.phase else {
                        return;
                    };
                    let remote_record = (*resolution.current_remote).clone();
                    let next_expected = resolution.remote_version.clone();
                    self.is_new = false;
                    *self.original_spec = remote_record.spec;
                    self.original_enabled = remote_record.enabled;
                    self.draft.clone_from(resolved_spec);
                    self.expected_version = Some(next_expected);
                    cx.cancel_slot(&mut self.preview_slot);
                    self.in_flight_preview = None;
                    self.preview = None;
                    self.last_successful_preview = None;
                    self.confirmed_mount = None;
                    self.phase = ViewEditorPhase::Editing;
                    let _ = self.validate_and_dispatch_save(command_id.clone(), cx);
                }
                ViewEditorIntent::SaveAs {
                    new_name,
                    command_id,
                } => {
                    self.recompute_validation();
                    if !self.writes_allowed() {
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec![
                                "permission denied: read-only editor cannot persist SaveAs view"
                                    .into(),
                            ],
                        });
                        return;
                    }
                    let copy_spec = self.build_save_as_spec(new_name.clone());
                    let mut errors = Vec::new();
                    if let Err(err) = validate_view_spec(&copy_spec) {
                        errors.push(err.to_string());
                    }
                    self.validate_fields_and_actions(&copy_spec, &mut errors);
                    if !errors.is_empty() {
                        cx.fact(ViewEditorFact::ValidationBlocked { errors });
                        return;
                    }
                    let explicit_cmd = command_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    let chosen_command_id = if let Some(existing) =
                        &mut self.pending_save_as_command
                        && existing.new_name == *new_name
                        && existing.spec == copy_spec
                    {
                        existing.awaiting_reconcile = false;
                        existing.reason = None;
                        existing.command_id.clone()
                    } else if self.pending_save_as_command.is_some() {
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec![
                                "reconcile the pending SaveAs before changing the draft".into(),
                            ],
                        });
                        return;
                    } else if let Some(cmd) = explicit_cmd {
                        self.pending_save_as_command = Some(PendingSaveAsCommand {
                            command_id: cmd.clone(),
                            source_item_id: self.original_item_id.clone(),
                            new_name: new_name.clone(),
                            spec: copy_spec.clone(),
                            awaiting_reconcile: false,
                            reason: None,
                        });
                        cmd
                    } else {
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec!["missing SaveAs command identity".into()],
                        });
                        return;
                    };
                    self.saved_as_receipt = None;
                    self.phase = ViewEditorPhase::Saving;
                    cx.run_latest(
                        &mut self.save_slot,
                        ViewEditorWork::SaveAsView {
                            command_id: chosen_command_id,
                            source_item_id: self.original_item_id.clone(),
                            new_name: new_name.clone(),
                            spec: Box::new(copy_spec),
                        },
                    );
                }
                ViewEditorIntent::Reopen => {
                    if matches!(self.phase, ViewEditorPhase::Error { .. }) {
                        self.phase = ViewEditorPhase::Editing;
                        self.recompute_validation();
                    }
                }
                ViewEditorIntent::ReconcilePendingSaveAs => {
                    self.reconcile_pending_save_as(cx);
                }
                ViewEditorIntent::RetryPendingSaveAs => {
                    self.retry_pending_save_as(cx);
                }
                ViewEditorIntent::SetPermissions { permissions } => {
                    self.permissions = permissions.clone();
                    self.recompute_validation();
                    if (!self.writes_allowed() || !self.validation_errors.is_empty())
                        && self.save_slot.is_some()
                    {
                        cx.cancel_slot(&mut self.save_slot);
                        if let Some(pending) = &mut self.pending_save_as_command {
                            pending.awaiting_reconcile = true;
                            pending.reason = Some("revoked_while_save_as_pending".into());
                        }
                        if matches!(self.phase, ViewEditorPhase::Saving) {
                            self.phase = ViewEditorPhase::Editing;
                        }
                        let mut errors = self.validation_errors.clone();
                        if !self.writes_allowed() {
                            errors.push(
                                "permission denied: view write authorization was revoked".into(),
                            );
                        }
                        cx.fact(ViewEditorFact::ValidationBlocked { errors });
                    }
                }
                ViewEditorIntent::SetReadOnlyCeiling { read_only } => {
                    self.read_only_ceiling = *read_only;
                    self.recompute_validation();
                    if !self.writes_allowed() && self.save_slot.is_some() {
                        cx.cancel_slot(&mut self.save_slot);
                        if let Some(pending) = &mut self.pending_save_as_command {
                            pending.awaiting_reconcile = true;
                            pending.reason = Some("read_only_while_save_as_pending".into());
                        }
                        if matches!(self.phase, ViewEditorPhase::Saving) {
                            self.phase = ViewEditorPhase::Editing;
                        }
                        cx.fact(ViewEditorFact::ValidationBlocked {
                            errors: vec![
                                "permission denied: read-only ceiling activated during save".into(),
                            ],
                        });
                    }
                }
                ViewEditorIntent::Cancel => {
                    let save_as_in_flight =
                        self.save_slot.is_some() && self.pending_save_as_command.is_some();
                    cx.cancel_slot(&mut self.preview_slot);
                    cx.cancel_slot(&mut self.save_slot);
                    self.draft.clone_from(&self.original_spec);
                    self.preview = None;
                    self.in_flight_preview = None;
                    self.last_successful_preview = None;
                    self.confirmed_mount = None;
                    // Preserve uncertain/in-flight Save-As command identity across editor
                    // close/cancel so reconnect/reopen reconciles the exact original `command_id` (F03)!
                    if let Some(pending) = &mut self.pending_save_as_command {
                        if save_as_in_flight || pending.awaiting_reconcile {
                            pending.awaiting_reconcile = true;
                            if pending.reason.is_none() {
                                pending.reason = Some("cancelled_while_save_as_pending".into());
                            }
                        } else {
                            self.pending_save_as_command = None;
                        }
                    }
                    self.phase = ViewEditorPhase::Cancelled;
                    cx.fact(ViewEditorFact::Cancelled);
                }
            },
            Input::Receive { id, reply } => match reply {
                ViewEditorReply::PreviewReady { preview } => {
                    if self.preview_slot != Some(*id) {
                        return;
                    }
                    self.preview_slot = None;
                    let in_flight = self.in_flight_preview.take().filter(|p| p.task_id == *id);
                    let (fallback_digest, base_version) = match in_flight {
                        Some(p) => (p.proposed_mount_digest, p.base_version),
                        None => (
                            self.draft.mount_plan_digest().ok().flatten(),
                            self.expected_version.clone(),
                        ),
                    };
                    let proposed_digest = preview
                        .mount_diff
                        .as_ref()
                        .map(|d| d.proposed_digest.clone())
                        .unwrap_or(fallback_digest);
                    let requires_confirm = preview
                        .mount_diff
                        .as_ref()
                        .is_some_and(|d| d.requires_confirmation);
                    if requires_confirm {
                        self.confirmed_mount = None;
                    }
                    self.last_successful_preview = Some(MountPreviewProof {
                        proposed_digest,
                        base_version,
                        requires_confirmation: requires_confirm,
                    });
                    self.preview = Some((**preview).clone());
                    self.recompute_validation();
                    if matches!(self.phase, ViewEditorPhase::Previewing) {
                        self.phase = ViewEditorPhase::Editing;
                    }
                }
                ViewEditorReply::PreviewFailed { error } => {
                    if self.preview_slot != Some(*id) {
                        return;
                    }
                    self.preview_slot = None;
                    self.in_flight_preview = None;
                    self.preview = None;
                    self.last_successful_preview = None;
                    self.confirmed_mount = None;
                    self.phase = ViewEditorPhase::Error {
                        error: error.clone(),
                    };
                }
                ViewEditorReply::Saved {
                    record,
                    new_version,
                } => {
                    if self.save_slot != Some(*id) {
                        return;
                    }
                    self.save_slot = None;
                    self.is_new = false;
                    self.original_item_id = Some(record.item_id.clone());
                    *self.original_spec = record.spec.clone();
                    *self.draft = record.spec.clone();
                    self.expected_version = Some(new_version.clone());
                    self.mount_plan_changed = false;
                    self.confirmed_mount = None;
                    self.last_successful_preview = None;
                    self.phase = ViewEditorPhase::Saved;
                    cx.fact(ViewEditorFact::SavedInPlace {
                        item_id: record.item_id.clone(),
                        spec: Box::new(record.spec.clone()),
                        new_version: new_version.clone(),
                    });
                }
                ViewEditorReply::SaveConflict {
                    current_remote,
                    remote_version,
                } => {
                    if self.save_slot != Some(*id) {
                        return;
                    }
                    self.save_slot = None;
                    self.confirmed_mount = None;
                    self.last_successful_preview = None;
                    self.phase = ViewEditorPhase::Conflict {
                        resolution: Box::new(ConflictResolution {
                            current_remote: current_remote.clone(),
                            remote_version: remote_version.clone(),
                            local_draft: self.draft.clone(),
                        }),
                    };
                }
                ViewEditorReply::SaveFailed { error } => {
                    if self.save_slot != Some(*id) {
                        return;
                    }
                    self.save_slot = None;
                    if let Some(pending) = &mut self.pending_save_as_command {
                        let outcome_uncertain = matches!(
                            error.code,
                            UiErrorCode::OutcomeUnknown
                                | UiErrorCode::DeadlineExceeded
                                | UiErrorCode::Unavailable
                                | UiErrorCode::Cancelled
                        );
                        if outcome_uncertain {
                            pending.awaiting_reconcile = true;
                            pending.reason = Some(error.message.clone());
                        } else {
                            // Deterministic server rejection: safe to release pending command ID.
                            self.pending_save_as_command = None;
                        }
                    }
                    self.phase = ViewEditorPhase::Error {
                        error: error.clone(),
                    };
                }
                ViewEditorReply::SavedAs {
                    record,
                    new_version: _,
                } => {
                    if self.save_slot != Some(*id) {
                        return;
                    }
                    let Some(command) = self.pending_save_as_command.take() else {
                        return;
                    };
                    self.save_slot = None;
                    self.phase = ViewEditorPhase::Saved;
                    self.saved_as_receipt = Some(SaveAsReceipt {
                        command_id: command.command_id.clone(),
                        record: record.clone(),
                    });
                    cx.fact(ViewEditorFact::SavedAsNewView {
                        command_id: command.command_id,
                        item_id: record.item_id.clone(),
                        record: record.clone(),
                        open_unpinned_tab: true,
                    });
                }
                ViewEditorReply::SaveAsReceiptReconciled {
                    command_id,
                    outcome,
                } => {
                    if self.save_slot != Some(*id) {
                        return;
                    }
                    self.save_slot = None;
                    if !self
                        .pending_save_as_command
                        .as_ref()
                        .is_some_and(|p| p.command_id == *command_id)
                    {
                        return;
                    }
                    match outcome {
                        SaveAsReconcileOutcome::ConfirmedApplied { record, .. } => {
                            let Some(command) = self.pending_save_as_command.take() else {
                                return;
                            };
                            self.phase = ViewEditorPhase::Saved;
                            self.saved_as_receipt = Some(SaveAsReceipt {
                                command_id: command.command_id.clone(),
                                record: record.clone(),
                            });
                            cx.fact(ViewEditorFact::SavedAsNewView {
                                command_id: command.command_id,
                                item_id: record.item_id.clone(),
                                record: record.clone(),
                                open_unpinned_tab: true,
                            });
                        }
                        SaveAsReconcileOutcome::ConfirmedNotApplied => {
                            if let Some(pending) = &mut self.pending_save_as_command {
                                pending.awaiting_reconcile = true;
                                pending.reason =
                                    Some("confirmed_not_applied_awaiting_retry".into());
                            }
                            if matches!(self.phase, ViewEditorPhase::Saving) {
                                self.phase = ViewEditorPhase::Editing;
                            }
                        }
                        SaveAsReconcileOutcome::Unknown { reason } => {
                            if let Some(pending) = &mut self.pending_save_as_command {
                                pending.awaiting_reconcile = true;
                                pending.reason = Some(reason.clone());
                            }
                            if matches!(self.phase, ViewEditorPhase::Saving) {
                                self.phase = ViewEditorPhase::Editing;
                            }
                        }
                        SaveAsReconcileOutcome::Conflict { error } => {
                            self.pending_save_as_command = None;
                            self.phase = ViewEditorPhase::Error {
                                error: error.clone(),
                            };
                        }
                    }
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::{Effect, Store};
    use trove_core::library::views::{ActionScope, AppViewQuery, ViewActionSpec};

    fn sample_subscriptions_spec() -> ViewSpec {
        ViewSpec {
            version: 1,
            name: "Editable Subscriptions".into(),
            source: ViewSource::Subscriptions,
            query: AppViewQuery::default(),
            presentation: ViewPresentation {
                layout: ViewLayout::List,
                fields: Vec::new(),
                inspector: Vec::new(),
            },
            actions: Vec::new(),
            mount: None,
        }
    }

    #[test]
    fn read_only_editor_blocks_save_and_save_as() {
        let mut store = Store::new(ViewEditorSession::for_new_spec(
            sample_subscriptions_spec(),
            EditorPermissions::read_only(),
        ));

        let save_tx = store.send(ViewEditorIntent::Save {
            command_id: "cmd-ro-save".into(),
        });
        assert!(
            !save_tx
                .step
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Run { .. })),
            "read-only Save must not emit SaveView work"
        );
        assert!(
            save_tx
                .step
                .facts
                .iter()
                .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. })),
            "read-only Save must emit ValidationBlocked"
        );

        let save_as_tx = store.send(ViewEditorIntent::SaveAs {
            new_name: "Escaped Copy".into(),
            command_id: Some("cmd-ro-save-as".into()),
        });
        assert!(
            !save_as_tx
                .step
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Run { .. })),
            "read-only SaveAs must not emit SaveAsView work"
        );
        assert!(
            save_as_tx
                .step
                .facts
                .iter()
                .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. })),
            "read-only SaveAs must emit ValidationBlocked"
        );
    }

    #[test]
    fn live_permission_and_read_only_revocation_cancels_inflight_save_and_blocks_writes() {
        let mut store = Store::new(ViewEditorSession::for_new_spec(
            sample_subscriptions_spec(),
            EditorPermissions::full_local(),
        ));

        // 1. Start a save while writable, then enforce read-only ceiling -> cancels in-flight save!
        let save_tx = store.send(ViewEditorIntent::Save {
            command_id: "cmd-inflight-save".into(),
        });
        let save_task_id = save_tx
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work: ViewEditorWork::SaveView { .. },
                } => Some(*id),
                _ => None,
            })
            .expect("expected in-flight SaveView work");
        assert_eq!(save_tx.view.phase, ViewEditorPhase::Saving);

        let ro_tx = store.send(ViewEditorIntent::SetReadOnlyCeiling { read_only: true });
        assert!(
            ro_tx
                .step
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Cancel { id } if *id == save_task_id)),
            "SetReadOnlyCeiling(true) must cancel in-flight save"
        );
        assert_eq!(ro_tx.view.phase, ViewEditorPhase::Editing);
        assert!(!ro_tx.view.permissions.can_write_views);
        assert!(!ro_tx.view.permissions.can_publish_mounts);

        let save_as_blocked = store.send(ViewEditorIntent::SaveAs {
            new_name: "Blocked While ReadOnly".into(),
            command_id: Some("cmd-ro-ceiling-save-as".into()),
        });
        assert!(
            !save_as_blocked
                .step
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Run { .. }))
        );
        assert!(
            save_as_blocked
                .step
                .facts
                .iter()
                .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
        );

        // 2. Lift read-only, bind a management action, then revoke management permissions live!
        let _ = store.send(ViewEditorIntent::SetReadOnlyCeiling { read_only: false });
        let mgmt_action = ViewActionSpec::new("subscription.runNow", ActionScope::Row);
        let _ = store.send(ViewEditorIntent::AddAction {
            action: mgmt_action.clone(),
        });
        let revoke_mgmt_tx = store.send(ViewEditorIntent::SetPermissions {
            permissions: EditorPermissions::library_only(),
        });
        assert!(!revoke_mgmt_tx.view.permissions.allow_management_actions);
        assert!(
            !revoke_mgmt_tx.view.validation_errors.is_empty(),
            "revoking management permissions must invalidate bound management actions"
        );

        let save_mgmt_blocked = store.send(ViewEditorIntent::Save {
            command_id: "cmd-mgmt-revoked-save".into(),
        });
        assert!(
            !save_mgmt_blocked
                .step
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Run { .. }))
        );
        let save_as_mgmt_blocked = store.send(ViewEditorIntent::SaveAs {
            new_name: "Mgmt Action Copy".into(),
            command_id: Some("cmd-mgmt-revoked-save-as".into()),
        });
        assert!(
            !save_as_mgmt_blocked
                .step
                .effects
                .iter()
                .any(|e| matches!(e, Effect::Run { .. }))
        );

        // 3. Direct check_save_allowed rejects both read-only and revoked management actions.
        let mut spec_with_mgmt = sample_subscriptions_spec();
        spec_with_mgmt.actions.push(mgmt_action);
        assert!(
            EditorPermissions::read_only()
                .check_save_allowed(&sample_subscriptions_spec(), false)
                .is_err()
        );
        assert!(
            EditorPermissions::library_only()
                .check_save_allowed(&spec_with_mgmt, false)
                .is_err()
        );
        assert!(
            EditorPermissions::full_local()
                .check_save_allowed(&spec_with_mgmt, false)
                .is_ok()
        );
    }
}
