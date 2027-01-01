/// <reference types="vite/client" />
/**
 * Typed RPC & snapshot streaming protocol between the Web main thread and
 * the Dedicated Web Worker hosting WASM + `trove-ui` sessions.
 */

import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  BatchViewOpenContext,
  ComputedLayout,
  ConnectionIntent,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageIntent,
  MediaStageSnapshot,
  OrdinaryJournalEntry,
  RouteOpsIntent,
  RouteOpsSnapshot,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  ThumbnailDerivationKind,
  ThumbnailKey,
  ThumbnailPixelTier,
  ThumbnailRequest,
  U64String,
  UiError,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewOpenContext,
  ViewRecord,
  ViewSessionSnapshot,
  ViewSpec,
  ViewportAnchorState,
  WorkRatingContext,
  WorkspaceIntent,
  WorkspaceSnapshot,
} from "@trove/panels";
import { formatU64String, parseU64String } from "@trove/panels";
import type { WebRuntimeMode } from "../capabilities.ts";

/**
 * Full 4-tuple host task identity (`(instance_id, session_id, generation, task_id)`)
 * carried losslessly across Worker <-> Main thread and back to Rust `UiTaskRef`.
 */
export interface HostTaskRef {
  readonly instanceId: string;
  readonly sessionId: string;
  readonly generation: U64String;
  readonly taskId: U64String;
}

export type SnapshotDomain =
  | "connection"
  | "workspace"
  | "view"
  | "mediaStage"
  | "inspector"
  | "actions"
  | "editor"
  | "activity"
  | "subscriptions"
  | "routes"
  | "thumbnails";

export type ThumbnailKeyLike = ThumbnailKey;
export type ThumbnailRequestLike = ThumbnailRequest;

export interface ThumbnailWindowSnapshotLike {
  readonly viewport_id: string;
  readonly generation: U64String;
  readonly ready_leases?: ReadonlyArray<{
    readonly lease_id: string;
    readonly key: ThumbnailKeyLike;
    readonly decoded_bytes: number;
    readonly generation: U64String;
  }>;
  readonly closed?: boolean;
  readonly [key: string]: unknown;
}

export interface MediaStageChunkResult {
  readonly bytes: Uint8Array;
  readonly offset: number;
  readonly totalBytes: number;
  readonly eof: boolean;
  readonly mimeType: string;
  readonly mediaGeneration: U64String;
}

export interface MediaStageAssetResult {
  readonly bytes: Uint8Array;
  readonly totalBytes: number;
  readonly mimeType: string;
  readonly fileId: string;
  readonly mediaGeneration: U64String;
}

export interface WorkerSnapshotMap {
  readonly connection: ConnectionSnapshot;
  readonly workspace: WorkspaceSnapshot;
  readonly view: ViewSessionSnapshot;
  readonly mediaStage: MediaStageSnapshot;
  readonly inspector: InspectorSnapshot;
  readonly actions: ActionCenterSnapshot;
  readonly editor: ViewEditorSnapshot | null;
  readonly activity: ActivitySnapshot;
  readonly subscriptions: SubscriptionOpsSnapshot;
  readonly routes: RouteOpsSnapshot;
  readonly thumbnails: ThumbnailWindowSnapshotLike | null;
}

export interface OpfsLocalConnectConfig {
  readonly mode: "opfs_local";
  readonly workspaceId: string;
  readonly storageKey: string;
  readonly create?: boolean;
  readonly nodeId?: string;
  readonly hasPairedRemote?: boolean;
  readonly initialViewId?: string;
}

export interface HttpsRemoteConnectConfig {
  readonly mode: "https_remote";
  readonly workspaceId: string;
  readonly url: string;
  readonly token: string;
  /** Optional dedicated remote management endpoint (must be HTTPS or loopback HTTP). */
  readonly remoteManagementEndpoint?: string;
  /** Separate management token sent via `x-trove-management` (required for Subscriptions/Routes mutations). */
  readonly managementToken?: string;
  /** Optional separate management bearer token sent via `Authorization: Bearer` to management endpoint. */
  readonly managementBearerToken?: string;
  /** Optional explicit remote management node ID (auto-probed from server if omitted). */
  readonly managementNodeId?: string;
  readonly nodeId?: string;
  readonly writable?: boolean;
  readonly managementAuthorized?: boolean;
  readonly initialViewId?: string;
}

export type WorkerConnectConfig = OpfsLocalConnectConfig | HttpsRemoteConnectConfig;

/** Strict Rust `ViewIntent` union (no legacy `"refresh"` shim; use `"apply_refresh"`). */
export type WebViewIntent = ViewIntent;

export type LosslessU64String = U64String;
export type LosslessU64Input = string | bigint | number;

/**
 * Normalize a non-negative `u64` value (`string | bigint | safe integer`) into
 * a canonical lossless decimal string (`U64String`) so values above
 * `Number.MAX_SAFE_INTEGER` never lose precision across the Worker RPC boundary.
 */
export function normalizeLosslessU64(
  value: LosslessU64Input,
  fieldName = "expectedSize",
): LosslessU64String {
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!/^\d+$/.test(trimmed)) {
      throw new RangeError(`${fieldName} must be an unsigned decimal integer string`);
    }
    return formatU64String(BigInt(trimmed));
  }
  return formatU64String(value);
}

/**
 * Parse a lossless canonical decimal `u64` string into a JS `bigint` for UniFFI `u64` calls.
 */
export function parseLosslessU64ToBigInt(
  value: LosslessU64String,
  fieldName = "expectedSize",
): bigint {
  return parseU64String(normalizeLosslessU64(value, fieldName));
}

export interface WebRuntimeSessionMeta {
  readonly mode: WebRuntimeMode;
  readonly hasPairedRemote: boolean;
  readonly remoteWritable: boolean;
  readonly remoteManagementAuthorized: boolean;
  readonly opfsSupported: boolean;
  readonly opfsUnavailableReason: string | null;
  readonly activityBackendAvailable: boolean;
  readonly hasPlaybackBridge: boolean;
}

export interface BuiltinViewPresetSummary {
  readonly id: string;
  readonly pin_state?: string;
  readonly spec: ViewSpec;
}

export interface ListedViewsResult {
  readonly builtin: readonly BuiltinViewPresetSummary[];
  readonly persisted: readonly ViewRecord[];
}

export interface MediaOpenTargetRequest {
  readonly itemId: string;
  readonly entryId: string;
  readonly displayName: string;
  readonly expectedHash: string;
  readonly expectedSize: LosslessU64String;
  readonly mediaType: string;
}

export interface MediaOpenTargetInput {
  readonly itemId: string;
  readonly entryId: string;
  readonly displayName: string;
  readonly expectedHash: string;
  readonly expectedSize: LosslessU64Input;
  readonly mediaType: string;
}

export interface MediaOpenTargetResult {
  readonly itemId: string;
  readonly entryId: string;
  readonly displayName: string;
  readonly expectedHash: string;
  readonly expectedSize: LosslessU64String;
  readonly mediaType: string;
  readonly mode: WebRuntimeMode;
  readonly mediaHandleId?: number;
}

export interface WorkerCloseReport {
  readonly smoke?: { ui_clean: boolean; library_clean: boolean; ack: boolean; bundle: number[]; recording_error?: string };
  readonly clean: boolean;
  readonly errors: readonly string[];
  readonly drainedSessions: readonly string[];
  readonly wasmClosed: boolean;
}

export type WorkerRequest =
  | { readonly type: "request"; readonly id: number; readonly method: "ui_smoke_seed" | "ui_smoke_facts"; readonly workspaceId: string }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "reset_rows";
      readonly domain: "view" | "activity";
      readonly handleId: number;
      readonly sessionKey?: string;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "connect"; readonly config: WorkerConnectConfig }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "disconnect";
      readonly reason: "offline" | "unauthorized";
      readonly message?: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_workspace";
      readonly intent: WorkspaceIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "compute_workspace_layout";
      readonly bounds: LayoutRect;
      readonly chrome?: Partial<LayoutChrome> | null;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_view";
      readonly sessionId?: string;
      readonly viewId: string;
      readonly spec?: ViewSpec | null;
      readonly context?: ViewOpenContext | null;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_batch_view";
      readonly sessionId: string;
      readonly batchContext: BatchViewOpenContext;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "close_view";
      readonly sessionId: string;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "list_views" }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_view_editor";
      readonly existingViewId: string | null;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "reconcile_pending_save_as" }
  | { readonly type: "request"; readonly id: number; readonly method: "close_view_editor" }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_view";
      readonly sessionId?: string;
      readonly intent: WebViewIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "set_viewport_anchor";
      readonly sessionId?: string;
      readonly anchor: ViewportAnchorState;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "reload_view_definition";
      readonly sessionId?: string;
      readonly viewId: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_view_row_action";
      readonly sessionId: string;
      readonly rowId: string;
      readonly actionKey: string;
      readonly commandId?: string;
      readonly payloadJson?: string | null;
      readonly target?: {
        readonly rowId: string;
        readonly itemId?: string | null;
        readonly workId?: string | null;
        readonly bindingJson?: string | null;
      };
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_media_stage";
      readonly paneId: string;
      readonly tabId?: string | null;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_media_stage";
      readonly paneId: string;
      readonly intent: MediaStageIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_media_sequence_from_view";
      readonly paneId: string;
      readonly sessionId: string;
      readonly rowId: string;
      readonly memberIndex?: number | null;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "close_media_stage";
      readonly paneId: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "settle_media_stage_work";
      readonly paneId: string;
      readonly task: HostTaskRef;
      readonly reply: Readonly<Record<string, unknown>>;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "settle_workspace_work";
      readonly task: HostTaskRef;
      readonly reply: Readonly<Record<string, unknown>>;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "ack_thumbnail_asset";
      readonly task: HostTaskRef;
      readonly action: "release" | "evict";
      readonly leaseId?: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "read_media_stage_chunk";
      readonly paneId: string;
      readonly mediaGeneration: U64String;
      readonly offset: number;
      readonly length: number;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "load_media_stage_asset";
      readonly paneId: string;
      readonly mediaGeneration: U64String;
      readonly maxBytes?: number;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_inspector";
      readonly paneId?: string;
      readonly intent: InspectorIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "close_inspector";
      readonly paneId: string;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "dispatch_action"; readonly intent: ActionIntent }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "lookup_work_rating_context";
      readonly workId: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_media_from_view";
      readonly tabId: string;
      readonly viewPaneId: string;
      readonly target: MediaOpenTarget;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "reconcile_panes" }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "report_pane_thumbnail_range";
      readonly paneId: string;
      readonly visibleStart: number;
      readonly visibleEnd: number;
      readonly prefetchPad?: number;
      readonly derivationKind?: ThumbnailDerivationKind;
      readonly pixelTier?: ThumbnailPixelTier;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "load_list_column_preferences";
      readonly viewKey: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "save_list_column_preferences";
      readonly viewKey: string;
      readonly prefs: ListColumnPreferences;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "list_pending_ordinary_commands" }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "find_pending_save_as_by_command_id";
      readonly commandId: string;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_editor";
      readonly intent: ViewEditorIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_activity";
      readonly intent: ActivityIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_subscriptions";
      readonly intent: SubscriptionOpsIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_routes";
      readonly intent: RouteOpsIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_thumbnails";
      readonly intent: Readonly<Record<string, unknown>>;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_connection";
      readonly intent: ConnectionIntent;
    }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_media_target";
      readonly target: MediaOpenTargetRequest;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "close_media_target" }
  | { readonly type: "request"; readonly id: number; readonly method: "close" };

export interface WorkerSuccessResponse {
  readonly type: "response";
  readonly id: number;
  readonly ok: true;
  readonly result: unknown;
  readonly decisionJson?: string | null;
}

export interface WorkerErrorResponse {
  readonly type: "response";
  readonly id: number;
  readonly ok: false;
  readonly error: UiError;
}

export type WorkerResponse = WorkerSuccessResponse | WorkerErrorResponse;

export interface SnapshotPushMessage<K extends SnapshotDomain = SnapshotDomain> {
  readonly type: "snapshot";
  readonly domain: K;
  /** Optional multi-pane session/pane key (`sessionId` for `view`, `paneId` for `mediaStage`/`inspector`). */
  readonly sessionKey?: string;
  /** True when this keyed view/inspector snapshot also mirrors the primary default store. */
  readonly isPrimary?: boolean;
  /** Monotonic Worker-owned handle identifier distinguishing active session handles across resets/switches. */
  readonly handleId?: number;
  /** Explicit monotonic session instance ID matching `handleId`. */
  readonly sessionInstanceId?: number;
  /** Authoritative Rust UUIDv7 `instance_id` from `UiSnapshotEnvelope`. */
  readonly rustInstanceId?: string;
  /** Lossless decimal encoding of Rust `u64` ordering counters (`U64String`). */
  readonly rustSequence?: U64String;
  readonly rustGeneration: U64String;
  readonly rustRevision: U64String;
  readonly rustViewRevision?: U64String;
  readonly rustPendingRevision?: U64String;
  readonly rustEventCursor?: U64String;
  /** Monotonic local projection overlay sequence for the same `(handleId, rustInstanceId, rustGeneration, rustRevision)`. */
  readonly overlaySeq?: number;
  readonly snapshot: WorkerSnapshotMap[K];
  readonly edits?: import("./row-frames.ts").DisplayPatch;
}

/** 16ms coalesced outbound snapshot batch from Dedicated Web Worker -> main thread. */
export interface SnapshotBatchPushMessage {
  readonly type: "snapshot_batch";
  readonly snapshots: readonly SnapshotPushMessage[];
}

export interface RuntimeMetaPushMessage {
  readonly type: "meta";
  readonly meta: WebRuntimeSessionMeta;
}

export interface WorkerFactPushMessage {
  readonly type: "fact";
  readonly domain: SnapshotDomain;
  readonly sessionKey?: string;
  readonly kind: string;
  readonly payload: unknown;
}

export interface ThumbnailAssetPushMessage {
  readonly type: "thumbnail_asset";
  readonly action: "ready" | "release" | "evict";
  readonly key: ThumbnailKeyLike;
  /** Full 4-tuple Rust task identity required for two-phase release/evict confirmation. */
  readonly task?: HostTaskRef;
  readonly leaseId?: string;
  readonly mimeType?: string;
  readonly bytes?: Uint8Array;
}

export type WorkerOutboundMessage =
  | WorkerResponse
  | SnapshotPushMessage
  | SnapshotBatchPushMessage
  | RuntimeMetaPushMessage
  | WorkerFactPushMessage
  | ThumbnailAssetPushMessage;

/**
 * Transport abstraction between the main thread `TroveUiWorkerClient` and the
 * Dedicated Web Worker (or deterministic in-memory worker harness in Bun tests).
 */
export interface UiWorkerTransport {
  readonly postMessage: (message: WorkerRequest) => void;
  readonly onMessage: (listener: (message: WorkerOutboundMessage) => void) => () => void;
  readonly onError?: (listener: (error: Error) => void) => () => void;
  readonly terminate: () => void;
}

// Re-export key response types for callers
export type { ComputedLayout, OrdinaryJournalEntry, WorkRatingContext };

// ---------------------------------------------------------------------------
// Initial idle snapshots (immutable, matching `trove-ui` schemas)
// ---------------------------------------------------------------------------

export function createInitialConnectionSnapshot(
  nodeId = "web-worker",
  workspaceId = "default",
): ConnectionSnapshot {
  return {
    node_id: nodeId,
    workspace_id: workspaceId,
    route_generation: "0",
    phase: "offline",
    capabilities: {
      local_library: false,
      local_management: false,
      remote_media: false,
      remote_management: false,
      search_ready: false,
    },
    capability_ceiling: {
      local_library: false,
      local_management: false,
      remote_media: false,
      remote_management: false,
      search_ready: false,
    },
    remote_confirmed_watermark: null,
    sync_commits: {},
    reconciling_commands: [],
    last_error: null,
    closed: false,
  };
}

export function createInitialWorkspaceSnapshot(
  workspaceId = "default",
  defaultSessionId = "vs-1",
  defaultViewId = "recent_imports",
): WorkspaceSnapshot {
  const defaultTabId = "tab-recent";
  const subscriptionsTabId = "tab-subscriptions";
  const defaultPaneId = "pane-1";
  return {
    workspace_id: workspaceId,
    active_tab_id: defaultTabId,
    active_fixed_entry: null,
    focused_pane_id: defaultPaneId,
    active_audio_pane_id: null,
    icon_only_tabs: [],
    normal_tabs: [defaultTabId, subscriptionsTabId],
    unpinned_tabs: [],
    fixed_bottom: [
      { kind: "routes", title: "Routes" },
      { kind: "jobs", title: "Activity", jobs_badge: { active_count: 0, has_error: false } },
    ],
    tabs: {
      [defaultTabId]: {
        tab_id: defaultTabId,
        title: "Recent Imports",
        pin_state: "normal",
        kind: { kind: "independent", view_id: defaultViewId },
        root: {
          node: "leaf",
          pane_id: defaultPaneId,
          kind: {
            kind: "view",
            session_id: defaultSessionId,
            context: { view_id: defaultViewId, layout: "list" },
          },
        },
      },
      [subscriptionsTabId]: {
        tab_id: subscriptionsTabId,
        title: "Subscriptions",
        pin_state: "normal",
        kind: { kind: "independent", view_id: "subscriptions" },
        root: {
          node: "leaf",
          pane_id: "pane-subscriptions",
          kind: {
            kind: "view",
            session_id: "vs-subscriptions",
            context: { view_id: "subscriptions", layout: "list" },
          },
        },
      },
    },
    closed: false,
  };
}

export function createInitialViewSnapshot(
  sessionId = "vs-1",
  viewId = "recent_imports",
  title = "Recent Imports",
): ViewSessionSnapshot {
  return {
    session_id: sessionId,
    view_id: viewId,
    title,
    source_kind: "works",
    generation: "0",
    revision: "0",
    read_version: null,
    phase: { phase: "disconnected" },
    capabilities: {
      can_search: false,
      can_rate: false,
      can_edit_view: false,
      can_rerandomize: false,
      supported_layouts: ["list", "gallery", "column"],
    },
    layout: "list",
    sections: [],
    rows: [],
    selection: null,
    anchor: null,
    has_previous: false,
    has_next: false,
    resident_page_count: 0,
    total_rows: 0,
    pending_actions: [],
    refresh_notice: null,
    search: {
      is_active: false,
      input_expanded: false,
      query_text: "",
      readiness: "ready",
      restore_context: null,
    },
    column_navigator: null,
    list_columns: {
      is_compact: false,
      show_sticky_header: true,
      available_width: 960,
      min_wide_width: 640,
      visible_columns: [
        { field_key: "work.title", label: "Title", width: 280, min_width: 140, sortable: true, compact_priority: 1 },
        { field_key: "work.rating100", label: "Rating", width: 120, min_width: 90, sortable: true, compact_priority: 2 },
        { field_key: "work.mediaCount", label: "Media", width: 88, min_width: 72, sortable: true, compact_priority: 3 },
        { field_key: "work.latestImport", label: "Imported", width: 132, min_width: 96, sortable: true, compact_priority: 4 },
      ],
      overflow_to_inspector: [],
    },
    resolved_media: null,
    media_error: null,
  };
}

export function createInitialMediaStageSnapshot(paneId = "media-pane-1"): MediaStageSnapshot {
  return {
    pane_id: paneId,
    open_id: "",
    media_generation: "0",
    active_media_generation: null,
    current_target: null,
    group_index: null,
    member_index: null,
    playback_state: { state: "paused" },
    playback_intent: "paused",
    position_ms: 0,
    restore_pending_position_ms: null,
    position_is_explicit: false,
    duration_ms: null,
    volume: 1,
    user_muted: false,
    last_rendered_frame_generation: null,
    boundary_notice: null,
    has_prev_page: false,
    has_next_page: false,
    loading_boundary: false,
    close_phase: { phase: "idle" },
  };
}

export function createInitialInspectorSnapshot(): InspectorSnapshot {
  return {
    generation: "0",
    phase: { phase: "empty" },
    target: null,
    detail: null,
    can_preview: false,
    can_rate: false,
    rating_disabled_reason: "no_selection",
  };
}

export function createInitialActionCenterSnapshot(): ActionCenterSnapshot {
  return {
    commands: {},
    active_by_entity: {},
    unresolved_count: 0,
    latest_undo: null,
    closed: false,
  };
}

export function createInitialActivitySnapshot(
  nodeId = "web-worker",
  workspaceId = "default",
): ActivitySnapshot {
  return {
    node_id: nodeId,
    workspace_id: workspaceId,
    jobs: [],
    next_cursor: null,
    has_more: false,
    badge: { active_count: 0, has_error: false },
    active_observation_counts: {},
    view_this_batch: null,
    loading: false,
    last_error: null,
    availability: {
      available: false,
      reason_code: "disconnected",
      message: "Job controls are unavailable while offline",
    },
    closed: false,
  };
}

export function createInitialSubscriptionsSnapshot(
  nodeId = "web-worker",
  workspaceId = "default",
): SubscriptionOpsSnapshot {
  return {
    node_id: nodeId,
    workspace_id: workspaceId,
    groups: [],
    paid_sync_preview: null,
    last_paid_sync_receipt: null,
    in_flight_paid_sync_applies: [],
    loading_groups: false,
    last_error: null,
    closed: false,
  };
}

export function createInitialRoutesSnapshot(nodeId = "web-worker"): RouteOpsSnapshot {
  return {
    node_id: nodeId,
    catalog: {
      generation: "0",
      direct_enabled: false,
      active_leases: 0,
      queued_leases: 0,
      closed: true,
      candidate_pending: false,
      failure: null,
      subscriptions: [],
      nodes: [],
      pools: [],
    },
    provider_overrides: {},
    frozen_active_routes: {},
    refreshing_subscriptions: [],
    loading: false,
    last_error: null,
    closed: false,
  };
}

export function createInitialRuntimeMeta(): WebRuntimeSessionMeta {
  return {
    mode: "disconnected",
    hasPairedRemote: false,
    remoteWritable: false,
    remoteManagementAuthorized: false,
    opfsSupported: true,
    opfsUnavailableReason: null,
    activityBackendAvailable: false,
    hasPlaybackBridge: true,
  };
}
