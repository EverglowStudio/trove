/**
 * Typed RPC & snapshot streaming protocol between the Web main thread and
 * the Dedicated Web Worker hosting WASM + `trove-ui` sessions.
 */

import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  ConnectionIntent,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  UiError,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewRecord,
  ViewSessionSnapshot,
  ViewSpec,
} from "@trove/panels";
import type { WebRuntimeMode } from "../capabilities.ts";

export type SnapshotDomain =
  | "connection"
  | "view"
  | "inspector"
  | "actions"
  | "editor"
  | "activity";

export interface WorkerSnapshotMap {
  readonly connection: ConnectionSnapshot;
  readonly view: ViewSessionSnapshot;
  readonly inspector: InspectorSnapshot;
  readonly actions: ActionCenterSnapshot;
  readonly editor: ViewEditorSnapshot | null;
  readonly activity: ActivitySnapshot;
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
  readonly managementToken?: string;
  readonly nodeId?: string;
  readonly writable?: boolean;
  readonly managementAuthorized?: boolean;
  readonly initialViewId?: string;
}

export type WorkerConnectConfig = OpfsLocalConnectConfig | HttpsRemoteConnectConfig;

export type WebViewIntent = ViewIntent | { readonly kind: "apply_refresh" };

export type LosslessU64String = string;
export type LosslessU64Input = string | bigint | number;

const MAX_U64_BIGINT = 18446744073709551615n;

/**
 * Normalize a non-negative `u64` value (`string | bigint | safe integer`) into
 * a lossless decimal string so values above `Number.MAX_SAFE_INTEGER` never
 * lose precision across the Worker RPC boundary.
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
    const parsed = BigInt(trimmed);
    if (parsed < 0n || parsed > MAX_U64_BIGINT) {
      throw new RangeError(`${fieldName} out of u64 range: ${trimmed}`);
    }
    return parsed.toString(10);
  }
  if (typeof value === "bigint") {
    if (value < 0n || value > MAX_U64_BIGINT) {
      throw new RangeError(`${fieldName} out of u64 range: ${value.toString()}`);
    }
    return value.toString(10);
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(
      `${fieldName} (${value}) is not a non-negative safe integer; pass a decimal string or bigint`,
    );
  }
  return String(value);
}

/**
 * Parse a lossless decimal `u64` string into a JS `bigint` for UniFFI `u64` calls.
 */
export function parseLosslessU64ToBigInt(
  value: LosslessU64String,
  fieldName = "expectedSize",
): bigint {
  return BigInt(normalizeLosslessU64(value, fieldName));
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
  readonly clean: boolean;
  readonly errors: readonly string[];
  readonly drainedSessions: readonly string[];
  readonly wasmClosed: boolean;
}

export type WorkerRequest =
  | { readonly type: "request"; readonly id: number; readonly method: "reset_rows"; readonly domain: "view" | "activity"; readonly handleId: number }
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
      readonly method: "open_view";
      readonly viewId: string;
      readonly spec?: ViewSpec | null;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "list_views" }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "open_view_editor";
      readonly existingViewId: string | null;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "close_view_editor" }
  | { readonly type: "request"; readonly id: number; readonly method: "dispatch_view"; readonly intent: WebViewIntent }
  | {
      readonly type: "request";
      readonly id: number;
      readonly method: "dispatch_inspector";
      readonly intent: InspectorIntent;
    }
  | { readonly type: "request"; readonly id: number; readonly method: "dispatch_action"; readonly intent: ActionIntent }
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
  /** Monotonic Worker-owned handle identifier distinguishing active session handles across resets/switches. */
  readonly handleId?: number;
  readonly revision: number;
  readonly generation: number;
  /** Lossless decimal encoding of Rust `u64` generation & revision. */
  readonly rustGeneration?: string;
  readonly rustRevision?: string;
  /** Monotonic local projection overlay sequence for the same `(handleId, rustGeneration, rustRevision)`. */
  readonly overlaySeq?: number;
  readonly snapshot: WorkerSnapshotMap[K];
  readonly edits?: import("./row-frames.ts").DisplayPatch;
}

export interface RuntimeMetaPushMessage {
  readonly type: "meta";
  readonly meta: WebRuntimeSessionMeta;
}

export interface WorkerFactPushMessage {
  readonly type: "fact";
  readonly domain: SnapshotDomain;
  readonly kind: string;
  readonly payload: unknown;
}

export type WorkerOutboundMessage =
  | WorkerResponse
  | SnapshotPushMessage
  | RuntimeMetaPushMessage
  | WorkerFactPushMessage;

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
    route_generation: 0,
    phase: "offline",
    capabilities: {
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

export function createInitialViewSnapshot(
  sessionId = "web-view-idle",
  viewId = "recent_imports",
  title = "Recent Imports",
): ViewSessionSnapshot {
  return {
    session_id: sessionId,
    view_id: viewId,
    title,
    source_kind: "works",
    generation: 0,
    revision: 0,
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

export function createInitialInspectorSnapshot(): InspectorSnapshot {
  return {
    generation: 0,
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
