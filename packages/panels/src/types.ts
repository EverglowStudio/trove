/**
 * TypeScript mirrors of Rust `trove-ui` JSON snapshots and intents.
 *
 * All field names and discriminated union tags match the exact serde serialization
 * defined in `crates/trove-ui` and `crates/trove-core::library::views`.
 */

// ---------------------------------------------------------------------------
// Core / Error / Version primitives
// ---------------------------------------------------------------------------

export type MediaItemKind = "image" | "video" | "audio" | "comic" | "other";

export type UiErrorCode =
  | "invalid_argument"
  | "not_found"
  | "conflict"
  | "permission_denied"
  | "unauthenticated"
  | "failed_precondition"
  | "resource_exhausted"
  | "unavailable"
  | "deadline_exceeded"
  | "cancelled"
  | "outcome_unknown"
  | "version_changed"
  | "unsupported"
  | "closed"
  | "internal";

export interface UiError {
  readonly code: UiErrorCode;
  readonly message: string;
  readonly error_id?: string | null;
  readonly retryable?: boolean;
}

/**
 * Lossless decimal string encoding of a Rust `u64` peer ID.
 * Peer IDs can exceed `Number.MAX_SAFE_INTEGER` (up to `u64::MAX = "18446744073709551615"`),
 * so JSON snapshots and intents serialize them as decimal strings.
 */
export type PeerIdString = string;

export type PeerIdInput = string | bigint | number;

export interface ItemPeerVersion {
  readonly peer_id: PeerIdString;
  readonly counter: number;
}

export interface ItemPeerVersionInput {
  readonly peer_id: PeerIdInput;
  readonly counter: number;
}

export type ItemVersion = readonly ItemPeerVersion[];
export type ItemVersionInput = readonly ItemPeerVersionInput[];

const MAX_U64 = 18446744073709551615n;

/**
 * Convert a peer ID (`string | bigint | number`) into a lossless decimal string
 * matching `trove-ui`'s `u64` wire representation.
 */
export function normalizePeerId(peerId: PeerIdInput): PeerIdString {
  if (typeof peerId === "string") {
    return peerId;
  }
  if (typeof peerId === "bigint") {
    if (peerId < 0n || peerId > MAX_U64) {
      throw new RangeError(`peer_id out of u64 range: ${peerId.toString()}`);
    }
    return peerId.toString(10);
  }
  if (!Number.isSafeInteger(peerId) || peerId < 0) {
    throw new RangeError(
      `Numeric peer_id (${peerId}) is not a non-negative safe integer; pass a decimal string or bigint`,
    );
  }
  return String(peerId);
}

export function normalizeItemPeerVersion(entry: ItemPeerVersionInput): ItemPeerVersion {
  return {
    peer_id: normalizePeerId(entry.peer_id),
    counter: entry.counter,
  };
}

/**
 * Normalize an `ItemVersion` frontier so every `peer_id` is a lossless decimal string.
 */
export function normalizeItemVersion(
  version: ItemVersionInput | null | undefined,
): ItemVersion {
  if (!version || version.length === 0) {
    return [];
  }
  return version.map(normalizeItemPeerVersion);
}

export interface ItemReadVersion {
  readonly epoch: string;
  readonly change_head: number;
}

// ---------------------------------------------------------------------------
// Connection & Capabilities (`trove-ui::connection`)
// ---------------------------------------------------------------------------

export type ConnectionPhase =
  | "connecting"
  | "connected"
  | "reconnecting"
  | "offline"
  | "daemon_unavailable"
  | "unauthorized";

export interface Capabilities {
  readonly local_library: boolean;
  readonly local_management: boolean;
  readonly remote_media: boolean;
  readonly remote_management: boolean;
  readonly search_ready: boolean;
}

export type SyncCommitState =
  | { readonly state: "local_saved"; readonly local_version: ItemVersion }
  | { readonly state: "pending_sync"; readonly local_version: ItemVersion }
  | {
      readonly state: "remote_confirmed";
      readonly local_version: ItemVersion;
      readonly confirmed_watermark: string;
    }
  | {
      readonly state: "conflict";
      readonly local_version: ItemVersion;
      readonly remote_version?: ItemVersion | null;
      readonly reason: string;
    };

export interface SyncCommitRecord {
  readonly commit_id: string;
  readonly state: SyncCommitState;
  readonly updated_at_ms: number;
}

export interface ConnectionSnapshot {
  readonly node_id: string;
  readonly workspace_id: string;
  readonly route_generation: number;
  readonly phase: ConnectionPhase;
  readonly capabilities: Capabilities;
  readonly remote_confirmed_watermark?: string | null;
  readonly sync_commits: Readonly<Record<string, SyncCommitRecord>>;
  readonly reconciling_commands: readonly string[];
  readonly last_error?: UiError | null;
  readonly closed: boolean;
}

export type ConnectionIntent =
  | { readonly kind: "connect" }
  | { readonly kind: "switch_workspace"; readonly node_id: string; readonly workspace_id: string }
  | { readonly kind: "begin_reconnect" }
  | { readonly kind: "disconnect"; readonly reason: string }
  | { readonly kind: "close" };

// ---------------------------------------------------------------------------
// Unified View Model (`trove-core::library::views::model`)
// ---------------------------------------------------------------------------

export type ViewSourceKind =
  | "items"
  | "works"
  | "directory"
  | "search"
  | "similar"
  | "subscriptions"
  | "jobs"
  | "job_targets";

export type ViewSource =
  | { readonly kind: "Items"; readonly types?: readonly string[] }
  | { readonly kind: "Works" }
  | {
      readonly kind: "Directory";
      readonly view_id?: string | null;
      readonly subroot?: readonly string[];
    }
  | { readonly kind: "Search" }
  | { readonly kind: "Similar" }
  | { readonly kind: "Subscriptions" }
  | { readonly kind: "Jobs" }
  | { readonly kind: "JobTargets" };

export type FieldOp =
  | "eq"
  | "ne"
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "in"
  | "contains"
  | "missing"
  | "present";

export interface FieldPredicate {
  readonly field: string;
  readonly op: FieldOp;
  readonly value?: unknown;
}

export type TimeBound =
  | { readonly kind: "instant_ms"; readonly value: number }
  | { readonly kind: "civil_day"; readonly year: number; readonly month: number; readonly day: number };

export interface TimeRangePredicate {
  readonly field: string;
  readonly timezone: string;
  readonly start?: TimeBound | null;
  readonly end?: TimeBound | null;
}

export type AppPredicate =
  | { readonly all: readonly AppPredicate[] }
  | { readonly any: readonly AppPredicate[] }
  | { readonly not: AppPredicate }
  | { readonly time_range: TimeRangePredicate }
  | FieldPredicate;

export type OrderDirection = "asc" | "desc";

export type OrderKind =
  | { readonly kind: "field"; readonly field: string; readonly direction: OrderDirection }
  | { readonly kind: "random"; readonly seed: string };

export interface ScopedOrder {
  readonly scope?: readonly string[];
  readonly kind: OrderKind;
}

export interface NormalizedScopedOrder {
  readonly scope: readonly string[];
  readonly kind: OrderKind;
}

export interface AppViewQuery {
  readonly where?: AppPredicate | null;
  readonly groups?: readonly string[];
  readonly orders?: readonly ScopedOrder[];
  readonly group_tz?: string | null;
}

export interface NormalizedAppViewQuery {
  readonly where?: AppPredicate | null;
  readonly groups: readonly string[];
  readonly orders: readonly NormalizedScopedOrder[];
  readonly group_tz?: string | null;
}

export type ViewLayout = "list" | "gallery" | "column";

export type FieldFormat =
  | "text"
  | "number"
  | "rating"
  | "date"
  | "duration"
  | "toggle"
  | "progress"
  | "badge";

export interface ViewFieldDisplay {
  readonly key: string;
  readonly format: FieldFormat;
}

export interface ViewPresentation {
  readonly layout: ViewLayout;
  readonly fields?: readonly ViewFieldDisplay[];
  readonly inspector?: readonly string[];
}

export interface NormalizedViewPresentation {
  readonly layout: ViewLayout;
  readonly fields: readonly ViewFieldDisplay[];
  readonly inspector: readonly string[];
}

export type ActionScope = "row" | "group" | "view";

export interface ViewActionSpec {
  readonly key: string;
  readonly scope: ActionScope;
  readonly input?: string | null;
  readonly params?: Readonly<Record<string, unknown>>;
}

export interface ViewMountSpec {
  readonly definition: unknown;
  readonly matching: unknown;
  readonly subroot?: readonly string[];
  readonly publish?: boolean;
}

export interface NormalizedViewMountSpec extends ViewMountSpec {
  readonly subroot: readonly string[];
  readonly publish: boolean;
}

export interface ViewSpec {
  readonly version: number;
  readonly name: string;
  readonly source: ViewSource;
  readonly query?: AppViewQuery;
  readonly presentation: ViewPresentation;
  readonly actions?: readonly ViewActionSpec[];
  readonly mount?: ViewMountSpec | null;
}

export interface NormalizedViewSpec extends ViewSpec {
  readonly query: NormalizedAppViewQuery;
  readonly presentation: NormalizedViewPresentation;
  readonly actions: readonly ViewActionSpec[];
  readonly mount: NormalizedViewMountSpec | null;
}

export function normalizeScopedOrder(order: ScopedOrder): NormalizedScopedOrder {
  return {
    scope: order.scope ?? [],
    kind: order.kind,
  };
}

export function normalizeAppViewQuery(query?: AppViewQuery | null): NormalizedAppViewQuery {
  return {
    ...(query?.where !== undefined ? { where: query.where } : {}),
    groups: query?.groups ?? [],
    orders: (query?.orders ?? []).map(normalizeScopedOrder),
    ...(query?.group_tz !== undefined ? { group_tz: query.group_tz } : {}),
  };
}

export function normalizeViewPresentation(
  presentation: ViewPresentation,
): NormalizedViewPresentation {
  return {
    layout: presentation.layout,
    fields: presentation.fields ?? [],
    inspector: presentation.inspector ?? [],
  };
}

export function normalizeViewMountSpec(mount: ViewMountSpec): NormalizedViewMountSpec {
  return {
    ...mount,
    subroot: mount.subroot ?? [],
    publish: mount.publish ?? false,
  };
}

/**
 * Normalize a Rust-serialized `ViewSpec`, filling in empty arrays omitted by
 * `#[serde(default, skip_serializing_if = "Vec::is_empty")]` (such as root
 * `ScopedOrder.scope`, `ViewPresentation.fields`, `ViewPresentation.inspector`,
 * `AppViewQuery.groups`, `AppViewQuery.orders`, `ViewSpec.actions`, and `ViewMountSpec.subroot`).
 */
export function normalizeViewSpec(spec: ViewSpec): NormalizedViewSpec {
  return {
    ...spec,
    query: normalizeAppViewQuery(spec.query),
    presentation: normalizeViewPresentation(spec.presentation),
    actions: spec.actions ?? [],
    mount: spec.mount ? normalizeViewMountSpec(spec.mount) : null,
  };
}

export interface ViewRecord {
  readonly item_id: string;
  readonly spec: ViewSpec;
  readonly enabled: boolean;
}

export interface MountDiffPreview {
  readonly current_digest: string | null;
  readonly proposed_digest: string | null;
  readonly mount_changed: boolean;
  readonly publish_changed: boolean;
  readonly added_paths: readonly string[];
  readonly removed_paths: readonly string[];
  readonly renamed_paths: readonly (readonly [string, string])[];
  readonly conflicts: readonly string[];
  readonly truncated: boolean;
  readonly requires_confirmation: boolean;
}

// ---------------------------------------------------------------------------
// ViewSession (`trove-ui::view_session`)
// ---------------------------------------------------------------------------

export type ViewPhase =
  | { readonly phase: "idle" }
  | { readonly phase: "loading" }
  | { readonly phase: "ready" }
  | { readonly phase: "empty" }
  | { readonly phase: "index_preparing" }
  | { readonly phase: "index_catching_up" }
  | { readonly phase: "disconnected" }
  | { readonly phase: "stale" }
  | { readonly phase: "permission_denied" }
  | { readonly phase: "error"; readonly error: UiError }
  | { readonly phase: "closed" };

export type RefreshNotice =
  | { readonly notice: "new_items_available"; readonly version: ItemReadVersion }
  | { readonly notice: "definition_updated"; readonly view_id: string }
  | { readonly notice: "seed_updated"; readonly scope?: readonly string[] }
  | { readonly notice: "cursor_invalidated" };

export interface ViewCapabilities {
  readonly can_search: boolean;
  readonly can_rate: boolean;
  readonly can_edit_view: boolean;
  readonly can_rerandomize: boolean;
  readonly supported_layouts: readonly ViewLayout[];
}

export type FieldDisplayValue =
  | { readonly kind: "text"; readonly value: string }
  | { readonly kind: "integer"; readonly value: number }
  | { readonly kind: "boolean"; readonly value: boolean }
  | { readonly kind: "timestamp_ms"; readonly value: number }
  | { readonly kind: "duration_ms"; readonly value: number }
  | { readonly kind: "string_list"; readonly values: readonly string[] }
  | { readonly kind: "rating100"; readonly value: number }
  | { readonly kind: "progress"; readonly percent: number | null; readonly label: string; readonly stale: boolean }
  | { readonly kind: "empty" }
  | { readonly kind: "unauthorized" }
  | { readonly kind: "loading" }
  | { readonly kind: "stale" }
  | { readonly kind: "failed"; readonly message: string };

export interface RowFieldValue {
  readonly key: string;
  readonly format: FieldFormat;
  readonly value: FieldDisplayValue;
}

export type BadgeTone = "neutral" | "accent" | "success" | "warning" | "error";

export interface Badge {
  readonly key: string;
  readonly label: string;
  readonly tone: BadgeTone;
}

export interface MediaRef {
  readonly file_id: string;
  readonly expected_hash: string;
  readonly expected_size: number;
  readonly media_type: string;
  readonly media_kind: MediaItemKind;
  readonly width?: number | null;
  readonly height?: number | null;
  readonly duration_ms?: number | null;
}

export interface RowBinding {
  readonly artifact_id?: string | null;
  readonly binding_id?: string | null;
  readonly file_id?: string | null;
  readonly expected_hash?: string | null;
  readonly expected_size?: number | null;
  readonly entry_identity?: unknown;
  readonly directory_key?: unknown;
  readonly alias_occurrence?: string | null;
  readonly is_directory?: boolean;
}

export interface AvailableAction {
  readonly key: string;
  readonly scope: ActionScope;
  readonly enabled: boolean;
  readonly disabled_reason?: string | null;
  readonly input?: string | null;
}

export interface SectionSnapshot {
  readonly section_id: string;
  readonly level: number;
  readonly group_field: string;
  readonly group_key: string;
  readonly label: string;
  readonly path: readonly string[];
  readonly continued_from_previous: boolean;
  readonly total_items: number;
}

export interface ViewRow {
  readonly row_id: string;
  readonly item_id?: string | null;
  readonly work_id?: string | null;
  readonly binding?: RowBinding | null;
  readonly group_path?: readonly string[];
  readonly sort_keys?: readonly unknown[];
  readonly title: string;
  readonly subtitle?: string | null;
  readonly fields?: readonly RowFieldValue[];
  readonly badges?: readonly Badge[];
  readonly media_ref?: MediaRef | null;
  readonly available_actions?: readonly AvailableAction[];
}

export type SearchReadinessPhase = "ready" | "preparing" | "catching_up";

export interface ViewAnchor {
  readonly row_id: string;
  readonly last_known_keys?: readonly unknown[] | null;
}

export interface SearchRestoreContext {
  readonly path: readonly string[];
  readonly query_override: AppViewQuery | null;
  readonly selection: string | null;
  readonly anchor: ViewAnchor | null;
  readonly layout: ViewLayout;
}

export interface SearchUiState {
  readonly is_active: boolean;
  readonly input_expanded: boolean;
  readonly query_text: string;
  readonly readiness: SearchReadinessPhase;
  readonly restore_context?: SearchRestoreContext | null;
}

export interface ListColumnSpec {
  readonly field_key: string;
  readonly label: string;
  readonly width: number;
  readonly min_width: number;
  readonly sortable: boolean;
  readonly compact_priority: number;
}

export interface ListColumnsLayoutSnapshot {
  readonly is_compact: boolean;
  readonly show_sticky_header: boolean;
  readonly available_width: number;
  readonly min_wide_width: number;
  readonly visible_columns: readonly ListColumnSpec[];
  readonly overflow_to_inspector: readonly string[];
}

export interface ColumnState {
  readonly column_index: number;
  readonly title: string;
  readonly path: readonly string[];
  readonly directory_key?: unknown;
  readonly generation: number;
  readonly rows: readonly ViewRow[];
  readonly selection?: string | null;
  readonly cursor?: string | null;
  readonly has_more: boolean;
  readonly anchor?: ViewAnchor | null;
  readonly loading: boolean;
}

export interface ColumnNavigatorSnapshot {
  readonly breadcrumb_collapsed_ancestors: readonly string[];
  readonly visible_column_indices: readonly number[];
  readonly columns: readonly ColumnState[];
  readonly inspector_file?: ViewRow | null;
}

export interface ViewSessionSnapshot {
  readonly session_id: string;
  readonly view_id: string;
  readonly title: string;
  readonly source_kind: ViewSourceKind;
  readonly generation: number;
  readonly revision: number;
  readonly read_version?: ItemReadVersion | null;
  readonly phase: ViewPhase;
  readonly capabilities: ViewCapabilities;
  readonly layout: ViewLayout;
  readonly sections: readonly SectionSnapshot[];
  readonly rows: readonly ViewRow[];
  readonly selection?: string | null;
  readonly anchor?: ViewAnchor | null;
  readonly has_previous: boolean;
  readonly has_next: boolean;
  readonly resident_page_count: number;
  readonly total_rows: number;
  readonly pending_actions: readonly string[];
  readonly refresh_notice?: RefreshNotice | null;
  readonly search: SearchUiState;
  readonly column_navigator?: ColumnNavigatorSnapshot | null;
  readonly list_columns: ListColumnsLayoutSnapshot;
  readonly resolved_media?: unknown;
  readonly media_error?: UiError | null;
}

export type ViewSnapshot = ViewSessionSnapshot;

export type PageRequestDirection =
  | { readonly direction: "initial" }
  | { readonly direction: "next" }
  | { readonly direction: "prev" }
  | { readonly direction: "relocate"; readonly anchor: ViewAnchor };

export type ViewIntent =
  | { readonly kind: "change_query"; readonly spec: ViewSpec; readonly query_override: AppViewQuery | null }
  | { readonly kind: "request_page"; readonly direction: PageRequestDirection }
  | { readonly kind: "select"; readonly row_id: string | null }
  | { readonly kind: "set_visible"; readonly first_visible_row_id: string | null; readonly visible_row_ids: readonly string[] }
  | { readonly kind: "open_media"; readonly row_id: string; readonly member_index: number | null }
  | { readonly kind: "set_layout"; readonly layout: ViewLayout }
  | { readonly kind: "enter_search" }
  | { readonly kind: "update_search_text"; readonly text: string }
  | { readonly kind: "submit_search" }
  | { readonly kind: "collapse_search_input" }
  | { readonly kind: "exit_search" }
  | { readonly kind: "column_select_entry"; readonly column_index: number; readonly row_id: string }
  | { readonly kind: "column_back" }
  | { readonly kind: "column_request_page"; readonly column_index: number }
  | { readonly kind: "set_available_width"; readonly width: number }
  | { readonly kind: "reorder_list_column"; readonly from_index: number; readonly to_index: number }
  | { readonly kind: "resize_list_column"; readonly field_key: string; readonly width: number }
  | { readonly kind: "refresh" }
  | { readonly kind: "close" };

// ---------------------------------------------------------------------------
// InspectorSession (`trove-ui::inspector`)
// ---------------------------------------------------------------------------

export interface WorkBindingCandidate {
  readonly work_id: string;
  readonly work_title: string;
  readonly artifact_id: string;
  readonly binding_id: string;
  readonly rating100?: number | null;
}

export type DisambiguationState =
  | { readonly kind: "none" }
  | {
      readonly kind: "single_work";
      readonly work_id: string;
      readonly work_title: string;
      readonly rating100?: number | null;
    }
  | {
      readonly kind: "ambiguous_multi_work";
      readonly file_id: string;
      readonly candidates: readonly WorkBindingCandidate[];
      readonly chosen_work_id?: string | null;
    }
  | { readonly kind: "orphan_file"; readonly file_id: string }
  | { readonly kind: "non_media_entity"; readonly item_id: string };

export interface InspectorMemberSummary {
  readonly artifact_id: string;
  readonly binding_id: string;
  readonly file_id: string;
  readonly title: string;
  readonly media_kind: MediaItemKind;
  readonly expected_hash: string;
  readonly expected_size: number;
}

export interface InspectorRelation {
  readonly relation: string;
  readonly target_id: string;
  readonly label: string;
}

export interface InspectorTarget {
  readonly row_id: string;
  readonly item_id?: string | null;
  readonly work_id?: string | null;
  readonly artifact_id?: string | null;
  readonly binding_id?: string | null;
  readonly file_id?: string | null;
  readonly expected_hash?: string | null;
  readonly expected_size?: number | null;
}

export interface InspectorDetail {
  readonly title: string;
  readonly source_provider?: string | null;
  readonly media_count: number;
  readonly rating100?: number | null;
  readonly locked_fields?: readonly string[];
  readonly fields?: readonly RowFieldValue[];
  readonly relations?: readonly InspectorRelation[];
  readonly members?: readonly InspectorMemberSummary[];
  readonly disambiguation: DisambiguationState;
  readonly expected_version?: ItemVersion | null;
}

export type InspectorPhase =
  | { readonly phase: "empty" }
  | { readonly phase: "loading" }
  | { readonly phase: "ready" }
  | { readonly phase: "permission_denied" }
  | { readonly phase: "error"; readonly error: UiError }
  | { readonly phase: "closed" };

export interface InspectorSnapshot {
  readonly generation: number;
  readonly phase: InspectorPhase;
  readonly target?: InspectorTarget | null;
  readonly detail?: InspectorDetail | null;
  readonly can_preview: boolean;
  readonly can_rate: boolean;
  readonly rating_disabled_reason?: string | null;
}

export type InspectorIntent =
  | { readonly kind: "select"; readonly target: InspectorTarget }
  | { readonly kind: "clear" }
  | { readonly kind: "select_disambiguated_work"; readonly work_id: string }
  | { readonly kind: "prepare_write_action"; readonly action_key: string; readonly params: unknown }
  | {
      readonly kind: "work_rating_updated";
      readonly work_id: string;
      readonly new_rating100: number | null;
      readonly new_version: ItemVersion | null;
    }
  | { readonly kind: "close" };

// ---------------------------------------------------------------------------
// ActionCenter (`trove-ui::action_center`)
// ---------------------------------------------------------------------------

export type ActionCategory = "read_nav" | "work_write" | "config_manage" | "task_control";

export type WorkRatingInput =
  | { readonly kind: "stars"; readonly stars: number }
  | { readonly kind: "clear" }
  | { readonly kind: "exact"; readonly rating100: number };

export interface FrozenActionTarget {
  readonly target_entity_id: string;
  readonly binding_id?: string | null;
  readonly expected_version?: ItemVersion | null;
  readonly params: unknown;
  readonly previous_rating100?: number | null;
  readonly active_filter_may_exclude?: boolean;
}

export interface UndoToken {
  readonly work_id: string;
  readonly restore_rating100?: number | null;
  readonly confirmed_version: ItemVersion;
  readonly original_command_id: string;
  readonly retain_playback: boolean;
}

export function normalizeUndoToken(token: UndoToken): UndoToken {
  return {
    ...token,
    confirmed_version: normalizeItemVersion(token.confirmed_version),
  };
}

export interface CommandReceipt {
  readonly command_id: string;
  readonly confirmed_version?: ItemVersion | null;
  readonly new_rating100?: number | null;
  readonly rating_cleared?: boolean;
  readonly skipped_locked_fields?: readonly string[];
  readonly undo_token?: UndoToken | null;
  readonly detail?: unknown;
}

export type CommandStatus =
  | { readonly status: "queued" }
  | { readonly status: "pending" }
  | { readonly status: "succeeded"; readonly receipt: CommandReceipt }
  | { readonly status: "failed"; readonly error: UiError }
  | { readonly status: "unknown_awaiting_reconcile"; readonly reason: string };

export interface ActionRecord {
  readonly command_id: string;
  readonly category: ActionCategory;
  readonly action_key: string;
  readonly target_entity_id: string;
  readonly frozen: FrozenActionTarget;
  readonly idempotent_reconcilable: boolean;
  readonly status: CommandStatus;
  readonly created_at_ms: number;
  readonly updated_at_ms: number;
}

export interface ActionCenterSnapshot {
  readonly commands: Readonly<Record<string, ActionRecord>>;
  readonly active_by_entity: Readonly<Record<string, string>>;
  readonly unresolved_count: number;
  readonly latest_undo?: UndoToken | null;
  readonly closed: boolean;
}

export type ActionIntent =
  | {
      readonly kind: "dispatch";
      readonly command_id: string;
      readonly category: ActionCategory;
      readonly action_key: string;
      readonly frozen: FrozenActionTarget;
      readonly idempotent_reconcilable: boolean;
    }
  | {
      readonly kind: "rate_work";
      readonly command_id: string;
      readonly work_id: string;
      readonly binding_id: string | null;
      readonly expected_version: ItemVersion | null;
      readonly previous_rating100: number | null;
      readonly input: WorkRatingInput;
      readonly active_filter_may_exclude: boolean;
    }
  | {
      readonly kind: "dispatch_undo";
      readonly new_command_id: string;
      readonly undo_token: UndoToken;
    }
  | { readonly kind: "reconcile_pending" }
  | { readonly kind: "dismiss_settled"; readonly command_id: string }
  | { readonly kind: "close" };

// ---------------------------------------------------------------------------
// ViewEditorSession (`trove-ui::view_editor`)
// ---------------------------------------------------------------------------

export interface EditorPermissions {
  readonly can_write_views: boolean;
  readonly can_publish_mounts: boolean;
  readonly granted_action_permissions: readonly string[];
  readonly denied_field_keys: readonly string[];
}

export interface SourceChangeImpact {
  readonly invalid_predicate_fields: readonly string[];
  readonly invalid_groups: readonly string[];
  readonly invalid_order_indices: readonly number[];
  readonly invalid_presentation_fields: readonly string[];
  readonly invalid_inspector_fields: readonly string[];
  readonly invalid_actions: readonly string[];
}

export interface OrderTargetDescription {
  readonly order_index: number;
  readonly scope?: readonly string[];
  readonly sorts_group_field: string | null;
  readonly scope_valid: boolean;
}

export interface ViewPreviewResult {
  readonly sections: readonly SectionSnapshot[];
  readonly rows: readonly ViewRow[];
  readonly total_rows: number;
  readonly mount_diff?: MountDiffPreview | null;
}

export interface ConflictResolution {
  readonly current_remote: ViewRecord;
  readonly remote_version: ItemVersion;
  readonly local_draft: ViewSpec;
}

export type ViewEditorPhase =
  | { readonly phase: "editing" }
  | { readonly phase: "previewing" }
  | { readonly phase: "saving" }
  | { readonly phase: "conflict"; readonly resolution: ConflictResolution }
  | { readonly phase: "saved" }
  | { readonly phase: "cancelled" }
  | { readonly phase: "error"; readonly error: UiError };

export interface ViewEditorSnapshot {
  readonly original_item_id?: string | null;
  readonly phase: ViewEditorPhase;
  readonly draft: ViewSpec;
  readonly dirty: boolean;
  readonly permissions: EditorPermissions;
  readonly validation_errors: readonly string[];
  readonly source_change_impact: SourceChangeImpact;
  readonly invalidated_order_indices: readonly number[];
  readonly order_targets: readonly OrderTargetDescription[];
  readonly mount_plan_changed: boolean;
  readonly mount_confirmation_required: boolean;
  readonly mount_changes_confirmed: boolean;
  readonly preview?: ViewPreviewResult | null;
  readonly last_rerandomized_scope?: readonly string[] | null;
}

export type ViewEditorIntent =
  | { readonly kind: "set_name"; readonly name: string }
  | { readonly kind: "change_source"; readonly source: ViewSource }
  | { readonly kind: "strip_invalid_for_source" }
  | { readonly kind: "set_predicate"; readonly predicate: AppPredicate | null }
  | { readonly kind: "add_min_stars_filter"; readonly min_stars: number }
  | { readonly kind: "add_unrated_filter" }
  | { readonly kind: "add_media_presence_filter"; readonly field: string; readonly required: boolean }
  | { readonly kind: "add_time_range_filter"; readonly range: TimeRangePredicate }
  | { readonly kind: "set_groups"; readonly groups: readonly string[] }
  | { readonly kind: "reorder_group"; readonly from_index: number; readonly to_index: number }
  | { readonly kind: "add_order"; readonly order: ScopedOrder }
  | { readonly kind: "add_random_order"; readonly scope: readonly string[]; readonly seed: string | null }
  | { readonly kind: "remove_order"; readonly index: number }
  | { readonly kind: "reorder_order"; readonly from_index: number; readonly to_index: number }
  | { readonly kind: "set_order_direction"; readonly index: number; readonly direction: OrderDirection }
  | { readonly kind: "set_order_scope"; readonly index: number; readonly scope: readonly string[] }
  | { readonly kind: "re_randomize"; readonly order_index: number; readonly new_seed: string | null }
  | { readonly kind: "set_layout"; readonly layout: ViewLayout }
  | { readonly kind: "set_presentation"; readonly presentation: ViewPresentation }
  | { readonly kind: "reorder_presentation_field"; readonly from_index: number; readonly to_index: number }
  | { readonly kind: "set_actions"; readonly actions: readonly ViewActionSpec[] }
  | { readonly kind: "add_action"; readonly action: ViewActionSpec }
  | { readonly kind: "set_mount"; readonly mount: ViewMountSpec | null }
  | { readonly kind: "request_preview" }
  | { readonly kind: "confirm_mount_changes" }
  | { readonly kind: "save"; readonly command_id: string }
  | { readonly kind: "resolve_conflict_rebase_retry"; readonly command_id: string; readonly resolved_spec: ViewSpec }
  | { readonly kind: "save_as"; readonly new_name: string }
  | { readonly kind: "cancel" };

// ---------------------------------------------------------------------------
// Management Operations (`SubscriptionOps`, `RouteOps`, `ActivitySession`)
// ---------------------------------------------------------------------------

export type RouteChoiceValue =
  | { readonly kind: "inherit" }
  | { readonly kind: "local" }
  | { readonly kind: "direct" }
  | { readonly kind: "node"; readonly node_id: string }
  | { readonly kind: "pool"; readonly pool_id: string };

export type EffectiveRouteSource = "provider_override" | "subscription_config" | "unconfigured";

export interface EffectiveRouteDisplay {
  readonly source: EffectiveRouteSource;
  readonly choice?: RouteChoiceValue | null;
  readonly ready: boolean;
  readonly unavailable_reason?: string | null;
}

export interface RouteSubscriptionDisplay {
  readonly subscription_id: string;
  readonly masked_label: string;
  readonly node_count: number;
  readonly refresh_pending: boolean;
  readonly last_refreshed_at_ms?: number | null;
  readonly last_error?: string | null;
}

export interface RouteNodeDisplay {
  readonly id: string;
  readonly name: string;
  readonly enabled: boolean;
  readonly subscription_id: string;
}

export interface RoutePoolDisplay {
  readonly id: string;
  readonly node_ids: readonly string[];
  readonly selected_node: string;
}

export interface RouteCatalogSnapshot {
  readonly generation: number;
  readonly direct_enabled: boolean;
  readonly active_leases: number;
  readonly queued_leases: number;
  readonly closed: boolean;
  readonly candidate_pending: boolean;
  readonly failure?: string | null;
  readonly subscriptions: readonly RouteSubscriptionDisplay[];
  readonly nodes: readonly RouteNodeDisplay[];
  readonly pools: readonly RoutePoolDisplay[];
}

export interface RouteOpsSnapshot {
  readonly node_id: string;
  readonly catalog: RouteCatalogSnapshot;
  readonly provider_overrides: Readonly<Record<string, RouteChoiceValue>>;
  readonly frozen_run_routes: Readonly<Record<string, RouteChoiceValue>>;
  readonly refreshing_subscriptions: readonly string[];
  readonly loading: boolean;
  readonly last_error?: UiError | null;
  readonly closed: boolean;
}

export type RouteOpsIntent =
  | { readonly kind: "load_routes" }
  | { readonly kind: "refresh_route_feed"; readonly subscription_id: string; readonly fetch_route: RouteChoiceValue }
  | { readonly kind: "enable_route_node"; readonly node_id: string; readonly enabled: boolean }
  | { readonly kind: "put_route_pool"; readonly pool: RoutePoolDisplay }
  | { readonly kind: "set_provider_override"; readonly provider_id: string; readonly route: RouteChoiceValue }
  | { readonly kind: "close" };

export interface ProviderAccountOption {
  readonly account_id: string;
  readonly provider: string;
  readonly label: string;
  readonly enabled: boolean;
  readonly credential_ready: boolean;
}

export interface SettledRunSummary {
  readonly command_id: string;
  readonly started_at_ms: number;
  readonly finished_at_ms?: number | null;
  readonly state: string;
  readonly published: number;
  readonly failed: number;
  readonly skipped: number;
  readonly projection_quarantined: number;
  readonly diagnostic_label?: string | null;
}

export interface SubscriptionLiveProgress {
  readonly run_command_id: string;
  readonly phase: string;
  readonly percent?: number | null;
  readonly rate_per_sec?: number | null;
  readonly eta_seconds?: number | null;
  readonly stale: boolean;
}

export type RunNowState =
  | { readonly status: "pending"; readonly request_id: string }
  | { readonly status: "accepted"; readonly request_id: string; readonly run_command_id: string }
  | { readonly status: "reused"; readonly request_id: string; readonly run_command_id: string }
  | {
      readonly status: "deferred";
      readonly request_id: string;
      readonly reason: string;
      readonly blocking_run_id?: string | null;
      readonly earliest_at_ms?: number | null;
      readonly pending_wakeup: boolean;
    }
  | { readonly status: "rejected"; readonly request_id: string; readonly reason: string }
  | { readonly status: "cancelled"; readonly request_id: string }
  | { readonly status: "unknown_awaiting_reconcile"; readonly request_id: string };

export interface SubscriptionDraft {
  readonly kind: "public_identity" | "collection";
  readonly title: string;
  readonly external_id: { readonly namespace: string; readonly value: string };
  readonly source_provider: string;
  readonly config: Readonly<Record<string, unknown>>;
}

export interface SubscriptionRowState {
  readonly subscription_id: string;
  readonly revision: number;
  readonly draft: SubscriptionDraft;
  readonly next_check_at_ms?: number | null;
  readonly blocked_reason?: string | null;
  readonly effective_route: EffectiveRouteDisplay;
  readonly active_run_command_id?: string | null;
  readonly active_route_choice?: RouteChoiceValue | null;
  readonly live_progress?: SubscriptionLiveProgress | null;
  readonly run_now?: RunNowState | null;
  readonly last_settled_run?: SettledRunSummary | null;
  readonly settled_quarantine_count: number;
  readonly run_history?: readonly SettledRunSummary[];
}

export interface ProviderGroupState {
  readonly provider_id: string;
  readonly label: string;
  readonly plugin_available: boolean;
  readonly authorized: boolean;
  readonly unavailable_reason?: string | null;
  readonly total_subscription_count: number;
  readonly supports_paid_sync: boolean;
  readonly provider_route_override?: RouteChoiceValue | null;
  readonly route_ready: boolean;
  readonly route_unavailable_reason?: string | null;
  readonly accounts: readonly ProviderAccountOption[];
  readonly manifest_metadata?: unknown;
  readonly entries: readonly SubscriptionRowState[];
  readonly next_cursor?: string | null;
  readonly has_more: boolean;
  readonly loading_page: boolean;
}

export type PaidSyncItemStatus = "added" | "existing" | "conflict" | "may_pause";

export interface PaidSyncPreviewItemState {
  readonly target_key: string;
  readonly display_name: string;
  readonly status: PaidSyncItemStatus;
  readonly existing_subscription_id?: string | null;
  readonly conflict_reason?: string | null;
  readonly expires_at_ms?: number | null;
  readonly paid: boolean;
  readonly plan_label?: string | null;
}

export type PaidSyncReconcileOutcome =
  | "created"
  | "reused"
  | "paused"
  | "conflict"
  | "skipped_incomplete"
  | "skipped_policy";

export interface PaidSyncReconcileItemState {
  readonly target_key: string;
  readonly outcome: PaidSyncReconcileOutcome;
  readonly subscription_id?: string | null;
  readonly reason?: string | null;
}

export interface PaidSyncApplyReceiptState {
  readonly command_id: string;
  readonly preview_id: string;
  readonly complete: boolean;
  readonly pause_missing: boolean;
  readonly duplicate: boolean;
  readonly created_count: number;
  readonly reused_count: number;
  readonly paused_count: number;
  readonly conflict_count: number;
  readonly items: readonly PaidSyncReconcileItemState[];
}

export interface PaidSyncPreviewState {
  readonly preview_id: string;
  readonly node_id: string;
  readonly workspace_id: string;
  readonly provider: string;
  readonly account_id: string;
  readonly batch_id: string;
  readonly rule_version: number;
  readonly created_at_ms: number;
  readonly expires_at_ms: number;
  readonly complete: boolean;
  readonly incomplete_reason?: string | null;
  readonly items: readonly PaidSyncPreviewItemState[];
  readonly added_count: number;
  readonly existing_count: number;
  readonly conflict_count: number;
  readonly may_pause_count: number;
  readonly last_receipt?: PaidSyncApplyReceiptState | null;
}

export interface SubscriptionOpsSnapshot {
  readonly node_id: string;
  readonly workspace_id: string;
  readonly groups: readonly ProviderGroupState[];
  readonly paid_sync_preview?: PaidSyncPreviewState | null;
  readonly last_paid_sync_receipt?: PaidSyncApplyReceiptState | null;
  readonly in_flight_paid_sync_applies?: readonly string[];
  readonly loading_groups: boolean;
  readonly last_error?: UiError | null;
  readonly closed: boolean;
}

export type SubscriptionOpsIntent =
  | { readonly kind: "load_provider_groups" }
  | { readonly kind: "load_group_page"; readonly provider_id: string; readonly reset: boolean }
  | {
      readonly kind: "toggle_enabled";
      readonly command_id: string;
      readonly subscription_id: string;
      readonly enabled: boolean;
      readonly clear_credential_pause: boolean;
    }
  | {
      readonly kind: "run_now";
      readonly request_id: string;
      readonly subscription_id: string;
      readonly expected_revision: number;
      readonly defer: boolean;
    }
  | {
      readonly kind: "withdraw_pending_run_now";
      readonly subscription_id: string;
      readonly request_id: string;
      readonly expected_revision: number;
    }
  | { readonly kind: "reconcile_run_now" }
  | {
      readonly kind: "request_paid_sync_preview";
      readonly provider_id: string;
      readonly account_id: string;
      readonly route: RouteChoiceValue;
    }
  | {
      readonly kind: "confirm_apply_paid_sync";
      readonly command_id: string;
      readonly preview_id: string;
      readonly account_id: string;
      readonly pause_missing: boolean;
    }
  | { readonly kind: "cancel_paid_sync_preview" }
  | { readonly kind: "load_subscription_runs"; readonly subscription_id: string }
  | { readonly kind: "close" };

// ---------------------------------------------------------------------------
// ActivitySession (`trove-ui::management_ops::activity`)
// ---------------------------------------------------------------------------

export type ObservationLifecycleStatus = "live" | "completed" | "inactive_unobserved";

export interface JobObservationKey {
  readonly node_id: string;
  readonly workspace_id: string;
  readonly namespace: string;
  readonly run_command_id: string;
}

export type WaitingReason =
  | "none"
  | "queued"
  | "paused"
  | "backoff"
  | "stalled"
  | "reused"
  | "disconnected"
  | "estimating";

export type TotalKind = "unknown" | "exact" | "estimated";

export type EtaKind =
  | "exact"
  | "estimated"
  | "unknown"
  | "estimating"
  | "stalled"
  | "paused"
  | "queued"
  | "backoff"
  | "disconnected"
  | "reused"
  | "done";

export type ObservedJobState =
  | "unobserved"
  | "pending"
  | "running"
  | "draining"
  | "paused"
  | "succeeded"
  | "cancelled"
  | "failed";

export interface StageMeterView {
  readonly phase: string;
  readonly unit: string;
  readonly stage_instance: number;
  readonly completed: number;
  readonly total?: number | null;
  readonly total_kind: TotalKind;
  readonly percent?: number | null;
  readonly rate_per_sec?: number | null;
  readonly eta_seconds?: number | null;
  readonly eta_kind?: EtaKind;
  readonly eta_basis: string;
  readonly waiting_reason: WaitingReason;
  readonly bytes_retried: number;
}

export interface ObservationWatermark {
  readonly attempt: number;
  readonly generation: number;
  readonly sequence: number;
  readonly stage_instance: number;
  readonly observation_id: string;
}

export interface JobTargetRowState {
  readonly target_key: string;
  readonly name: string;
  readonly media_kind: string;
  readonly directory: boolean;
  readonly status?: ObservedJobState;
  readonly watermark: ObservationWatermark;
  readonly phase: string;
  readonly unit: string;
  readonly completed: number;
  readonly total?: number | null;
  readonly total_kind: TotalKind;
  readonly percent?: number | null;
  readonly rate_per_sec?: number | null;
  readonly eta_seconds?: number | null;
  readonly eta_kind?: EtaKind;
  readonly eta_basis: string;
  readonly waiting_reason: WaitingReason;
  readonly bytes_retried: number;
  readonly sealed: boolean;
  readonly projected: boolean;
  readonly excluded: boolean;
  readonly observation_stale: boolean;
  readonly awaiting_durable_reconcile?: boolean;
  readonly failure_label?: string | null;
  readonly stage_meters: readonly StageMeterView[];
}

export interface JobProgressView {
  readonly watermark: ObservationWatermark;
  readonly observation_status?: ObservationLifecycleStatus;
  readonly state: ObservedJobState;
  readonly phase: string;
  readonly completed: number;
  readonly total?: number | null;
  readonly total_kind: TotalKind;
  readonly exact_percent?: number | null;
  readonly display_percent?: number | null;
  readonly bytes_retried: number;
  readonly rate_per_sec?: number | null;
  readonly eta_seconds?: number | null;
  readonly eta_kind?: EtaKind;
  readonly eta_basis: string;
  readonly waiting_reason: WaitingReason;
  readonly observation_stale: boolean;
  readonly targets_known: number;
  readonly targets_done: number;
  readonly targets_final: boolean;
  readonly last_sample_at_ms: number;
  readonly stage_meters: readonly StageMeterView[];
}

export interface JobRowState {
  readonly run_command_id: string;
  readonly namespace: string;
  readonly workspace_id: string;
  readonly node_id: string;
  readonly name: string;
  readonly provider_id: string;
  readonly origin?: string | null;
  readonly durable_revision?: number | null;
  readonly progress: JobProgressView;
  readonly expanded: boolean;
  readonly targets: Readonly<Record<string, JobTargetRowState>>;
  readonly next_target_cursor?: string | null;
  readonly has_more_targets: boolean;
  readonly supports_pause: boolean;
  readonly supports_resume: boolean;
  readonly supports_cancel: boolean;
  readonly supports_retry: boolean;
  readonly can_pause?: boolean;
  readonly can_resume?: boolean;
  readonly can_cancel?: boolean;
  readonly can_retry?: boolean;
  readonly error_id?: string | null;
}

export type ResultsCoverage =
  | "live"
  | "complete"
  | "partial"
  | "expired"
  | "evicted"
  | "unavailable";

export type BatchViewStatus =
  | "loading"
  | "ready"
  | "empty"
  | "results_expired"
  | "missing_mapping"
  | "unowned"
  | "sync_lag";

export interface ViewThisBatchState {
  readonly run_command_id: string;
  readonly coverage: ResultsCoverage;
  readonly status: BatchViewStatus;
  readonly processed_count: number;
  readonly added_projected_files: number;
  readonly updated_projected_files: number;
  readonly unchanged_count: number;
  readonly confirmed_skip_count: number;
  readonly skipped_count: number;
  readonly failed_count: number;
  readonly quarantined_count: number;
  readonly directory_count: number;
  readonly total_targets: number;
  readonly imported_file_total: number;
  readonly imported_work_total: number;
  readonly has_authoritative_summary: boolean;
  readonly imported_file_ids: readonly string[];
  readonly imported_work_ids: readonly string[];
  readonly missing_mapping_targets: readonly string[];
  readonly unowned_file_ids: readonly string[];
  readonly sync_lag_file_ids: readonly string[];
  readonly next_cursor?: string | null;
  readonly has_more: boolean;
}

export interface JobsBadge {
  readonly active_count: number;
  readonly has_error: boolean;
}

export type ActivityUnavailableReasonCode =
  | "opfs_local_only"
  | "read_only_no_management"
  | "management_unauthorized"
  | "disconnected"
  | "unauthorized"
  | "backend_unavailable";

export interface ActivityAvailability {
  readonly available: boolean;
  readonly reason_code?: ActivityUnavailableReasonCode | null;
  readonly message?: string | null;
}

export interface ActivitySnapshot {
  readonly node_id: string;
  readonly workspace_id: string;
  readonly jobs: readonly JobRowState[];
  readonly next_cursor?: string | null;
  readonly has_more: boolean;
  readonly status_filter?: string | null;
  readonly provider_filter?: string | null;
  readonly origin_filter?: string | null;
  readonly badge: JobsBadge;
  readonly active_observation_counts: Readonly<Record<string, number>>;
  readonly focused_run_command_id?: string | null;
  readonly view_this_batch?: ViewThisBatchState | null;
  readonly loading: boolean;
  readonly last_error?: UiError | null;
  readonly availability?: ActivityAvailability | null;
  readonly closed: boolean;
}

export type ActivityIntent =
  | {
      readonly kind: "load_jobs";
      readonly status_filter: string | null;
      readonly provider_filter: string | null;
      readonly origin_filter?: string | null;
      readonly reset: boolean;
    }
  | { readonly kind: "acquire_observation"; readonly key: JobObservationKey; readonly observer_id: string }
  | { readonly kind: "release_observation"; readonly key: JobObservationKey; readonly observer_id: string }
  | { readonly kind: "set_job_expanded"; readonly run_command_id: string; readonly expanded: boolean }
  | { readonly kind: "load_more_targets"; readonly run_command_id: string }
  | { readonly kind: "pause_job"; readonly run_command_id: string }
  | { readonly kind: "resume_job"; readonly run_command_id: string }
  | { readonly kind: "cancel_job"; readonly run_command_id: string }
  | { readonly kind: "retry_job"; readonly run_command_id: string }
  | { readonly kind: "open_view_this_batch"; readonly run_command_id: string }
  | { readonly kind: "load_next_batch_results_page" }
  | { readonly kind: "recheck_batch_local_visibility" }
  | { readonly kind: "close_view_this_batch" }
  | { readonly kind: "close" };
