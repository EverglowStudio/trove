/**
 * Typed Electron preload bridge contract (`window.troveDesktop`) matching
 * `apps/electron/electron/preload.cjs` and `apps/electron/electron/ipc-contract.mjs` 1:1.
 *
 * Security & correctness invariants:
 * - Zero Node, filesystem, process, or raw `ipcRenderer` APIs.
 * - Zero permission-ceiling or host-persistence-path fields on connect requests.
 * - Zero raw media bytes, JS file ledgers, standalone pane handles, or write-only
 *   management host-claim APIs.
 * - Lossless canonical `U64String` for every wire `u64` counter (`> 2^53` safe).
 * - Pure `DesktopDispatchDecision` returns from all `dispatch_*` calls; snapshots
 *   stream exclusively through ordered `onSnapshotBatch` envelopes.
 */

import type {
  BatchViewOpenContext,
  ComputedLayout,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  PaneReconcileSummary,
  ThumbnailDerivationKind,
  ThumbnailKey,
  ThumbnailPixelTier,
  ThumbnailRequest,
  U64String,
  WorkRatingContext,
} from "@trove/panels";

export type DesktopUiDomain =
  | "app"
  | "workspace"
  | "view"
  | "mediaStage"
  | "inspector"
  | "actionCenter"
  | "viewEditor"
  | "connection"
  | "thumbnails"
  | "activity"
  | "subscriptions"
  | "routes";

export type DesktopConnectMode = "daemon" | "openExisting" | "initializeLocal";

export type DesktopLibraryLocation =
  | { readonly tag: "Local" }
  | { readonly tag: "Pair"; readonly pairingId: string };

/**
 * Renderer-safe library selection config. Permission ceilings and persistence
 * file paths are owned strictly by the trusted Main Process and rejected by IPC
 * if supplied here.
 */
export type DesktopConnectConfig =
  | {
      readonly mode: "daemon";
      readonly workspaceId: string;
      readonly nodeId?: string;
      readonly platformSock: string;
      readonly managementSock?: string | null;
      readonly fileGrantToken?: string | null;
      readonly location?: DesktopLibraryLocation;
      readonly openViewEditorOnConnect?: boolean;
      readonly existingViewId?: string | null;
    }
  | {
      readonly mode: "openExisting" | "initializeLocal";
      readonly workspaceId: string;
      readonly nodeId?: string;
      readonly root: string;
      readonly location?: DesktopLibraryLocation;
      readonly openViewEditorOnConnect?: boolean;
      readonly existingViewId?: string | null;
    };

export interface DesktopMediaStreamDescriptor {
  readonly url: string;
  readonly handleId: string;
  readonly contentType: string;
  readonly sizeBytes?: number;
  readonly etag?: string;
  readonly mediaGeneration?: U64String;
}

export interface DesktopRowPatchRun {
  readonly start: number | null;
  readonly count: number;
  readonly values: readonly unknown[] | null;
}

export interface DesktopRowPatchList {
  readonly column: number | null;
  readonly beforeCount: number;
  readonly afterCount: number;
  readonly runs: readonly DesktopRowPatchRun[];
}

export interface DesktopRowPatch {
  readonly baseRevision: U64String;
  readonly lists: readonly DesktopRowPatchList[];
}

/**
 * Authoritative ordered `UiSnapshotEnvelope` cursor delivered exclusively over
 * `onSnapshotBatch` (or explicit `getSnapshot` hydrate/gap-recovery) with lossless
 * `U64String` counters.
 */
export interface DesktopSnapshotCursor {
  readonly domain: DesktopUiDomain;
  readonly handleId: string;
  readonly instanceId: string;
  readonly sessionInstanceId?: number;
  readonly sequence: U64String;
  readonly generation: U64String;
  readonly revision: U64String;
  readonly viewRevision: U64String;
  readonly pendingRevision: U64String;
  readonly eventCursor: U64String;
  readonly payloadJson: string;
  readonly emittedAtMs: number;
  readonly mediaStream?: DesktopMediaStreamDescriptor | null;
  readonly thumbnailUrls?: Readonly<Record<string, string>>;
  readonly rowPatch?: DesktopRowPatch | null;
}

/**
 * Pure admission + cursor decision returned by `dispatch*` calls (NEVER embeds
 * a renderable snapshot payload).
 */
export interface DesktopDispatchDecision {
  readonly admission: string;
  readonly instanceId: string;
  readonly sequence: U64String;
  readonly revision: U64String;
  readonly viewRevision: U64String;
  readonly pendingRevision: U64String;
  readonly eventCursor: U64String;
  readonly factsJson: readonly string[];
}

export interface DesktopSnapshotBatch {
  readonly seq: number;
  readonly updates: readonly DesktopSnapshotCursor[];
}

export interface DesktopHostError {
  readonly code: string;
  readonly message: string;
  readonly domain?: string;
  readonly phase?: string;
}

export interface DesktopTargetStatusWire {
  readonly library_node_id?: string;
  readonly workspace_id?: string;
  readonly library_is_remote?: boolean;
  readonly remote_sync_configured?: boolean;
  readonly remote_sync_node_id?: string | null;
  readonly management_node_id?: string | null;
  readonly capabilities?: {
    readonly local_library?: boolean;
    readonly local_management?: boolean;
    readonly remote_media?: boolean;
    readonly remote_management?: boolean;
    readonly search_ready?: boolean;
  };
  readonly read_only_ceiling?: boolean;
  readonly can_write_views?: boolean;
}

export interface DesktopHostPolicySummary {
  readonly readOnlyCeiling: boolean;
  readonly canWriteViews: boolean | null;
  readonly localManagement: boolean | null;
  readonly remoteManagement: boolean | null;
  readonly managementNodeId: string | null;
  readonly canControlJobs: boolean | null;
  readonly canManageSubscriptions: boolean | null;
  readonly canManageRoutes: boolean | null;
  readonly canPublishMounts: boolean;
}

export interface DesktopCapabilitiesResponse {
  readonly connected: boolean;
  readonly lifecycleState: "idle" | "connecting" | "open" | "closing" | "closed";
  readonly connectionInstanceId?: number;
  readonly hostPolicy: DesktopHostPolicySummary;
  readonly portableManagementAttached: boolean;
  readonly coordinatorAttached: boolean;
  readonly portableManagementUnbacked?: boolean;
  readonly connection: {
    readonly mode: DesktopConnectMode;
    readonly workspaceId: string;
    readonly nodeId: string;
    readonly readOnlyCeiling: boolean;
    readonly portableManagementAttached: boolean;
  } | null;
  readonly capabilities: DesktopTargetStatusWire | null;
  readonly openPanes: {
    readonly views: readonly string[];
    readonly mediaStages: readonly string[];
    readonly inspectors?: readonly string[];
  };
}

export interface DesktopConnectResult {
  readonly connected: boolean;
  readonly mode: DesktopConnectMode;
  readonly workspaceId: string;
  readonly nodeId: string;
  readonly primaryCacheDir: string;
  readonly canonicalScope?: string;
  readonly clientStateDbPath?: string;
  readonly readOnlyCeiling: boolean;
  readonly portableManagementAttached: boolean;
  readonly coordinatorAttached: boolean;
  readonly capabilities: DesktopTargetStatusWire | null;
  readonly domains: readonly string[];
}

export interface DesktopDisconnectReport {
  readonly clean: boolean;
  readonly unsettledTasks: number;
  readonly releasedHandles: number;
  readonly leakedHandles: number;
  readonly errors: readonly string[];
}

export interface DesktopDispatchRequest {
  readonly domain: DesktopUiDomain;
  readonly handleId?: string;
  readonly intentJson?: string;
  readonly intent?: unknown;
  readonly flushImmediately?: boolean;
}

export interface DesktopComputeWorkspaceLayoutRequest {
  readonly bounds: LayoutRect;
  readonly chrome?: Partial<LayoutChrome> | null;
}

export interface DesktopOpenBatchViewRequest {
  readonly paneId: string;
  readonly batchContext?: BatchViewOpenContext;
  readonly batchContextJson?: string;
}

export interface DesktopSetViewportAnchorRequest {
  readonly paneId: string;
  readonly firstVisibleRowId: string | null;
  readonly visibleRowIds: readonly string[];
  readonly pixelOffset?: number | null;
}

export interface DesktopReloadViewDefinitionRequest {
  readonly paneId: string;
  readonly viewId: string;
}

export interface DesktopUiRowActionTarget {
  readonly rowId: string;
  readonly itemId?: string | null;
  readonly workId?: string | null;
  readonly bindingJson?: string | null;
}

export interface DesktopDispatchViewRowActionRequest {
  readonly paneId: string;
  readonly rowId: string;
  readonly actionKey: string;
  readonly commandId: string;
  readonly payloadJson?: string | null;
  readonly target?: DesktopUiRowActionTarget;
}

export interface DesktopOpenMediaSequenceFromViewRequest {
  readonly paneId: string;
  readonly viewPaneId: string;
  readonly anchorRowId?: string | null;
  readonly anchorMemberIndex?: number | null;
  readonly anchorFileId?: string | null;
  readonly pageLimit?: number | null;
  readonly tabId?: string | null;
}

export interface DesktopOpenViewEditorRequest {
  readonly existingViewId?: string | null;
}

export interface DesktopOpenMediaFromViewRequest {
  readonly tabId: string;
  readonly viewPaneId: string;
  readonly target?: MediaOpenTarget;
  readonly targetJson?: string;
}

export interface DesktopLookupWorkRatingContextRequest {
  readonly workId: string;
}

export interface DesktopReportPaneThumbnailRangeRequest {
  readonly paneId: string;
  readonly visibleStart: number;
  readonly visibleEnd: number;
  readonly prefetchPad?: number;
  readonly derivationKind?: ThumbnailDerivationKind;
  readonly pixelTier?: ThumbnailPixelTier;
}

export interface DesktopLoadListColumnPreferencesRequest {
  readonly viewKey: string;
}

export interface DesktopSaveListColumnPreferencesRequest {
  readonly viewKey: string;
  readonly prefs?: ListColumnPreferences;
  readonly prefsJson?: string;
}

export type DesktopThumbnailDerivationKind = ThumbnailDerivationKind;
export type DesktopThumbnailPixelTier = ThumbnailPixelTier;
export type DesktopThumbnailKey = ThumbnailKey;
export type DesktopThumbnailRequestItem = ThumbnailRequest;

export interface DesktopRequestThumbnailRequest {
  readonly viewportId: string;
  readonly generation: U64String;
  readonly visible: readonly DesktopThumbnailRequestItem[];
  readonly prefetch?: readonly DesktopThumbnailRequestItem[];
}

export interface TroveDesktopBridge {
  connect(config: DesktopConnectConfig): Promise<DesktopConnectResult>;
  disconnect(): Promise<DesktopDisconnectReport>;
  getCapabilities(): Promise<DesktopCapabilitiesResponse>;
  getSnapshot(domain: DesktopUiDomain, handleId?: string): Promise<DesktopSnapshotCursor | null>;
  dispatch(request: DesktopDispatchRequest): Promise<DesktopDispatchDecision>;
  computeWorkspaceLayout(request: DesktopComputeWorkspaceLayoutRequest): Promise<ComputedLayout>;
  openBatchView(request: DesktopOpenBatchViewRequest): Promise<DesktopDispatchDecision>;
  setViewportAnchor(request: DesktopSetViewportAnchorRequest): Promise<DesktopDispatchDecision>;
  reloadViewDefinition(request: DesktopReloadViewDefinitionRequest): Promise<DesktopDispatchDecision>;
  dispatchViewRowAction(
    request: DesktopDispatchViewRowActionRequest,
  ): Promise<DesktopDispatchDecision>;
  openMediaFromView(request: DesktopOpenMediaFromViewRequest): Promise<string | null>;
  openMediaSequenceFromView(
    request: DesktopOpenMediaSequenceFromViewRequest,
  ): Promise<DesktopDispatchDecision>;
  openViewEditor(request?: DesktopOpenViewEditorRequest): Promise<DesktopSnapshotCursor | null>;
  closeViewEditor(): Promise<{ readonly closed: boolean }>;
  reconcilePendingSaveAs(): Promise<DesktopDispatchDecision>;
  lookupWorkRatingContext(
    request: DesktopLookupWorkRatingContextRequest,
  ): Promise<WorkRatingContext | null>;
  reconcilePanes(): Promise<PaneReconcileSummary | null>;
  reportPaneThumbnailRange(request: DesktopReportPaneThumbnailRangeRequest): Promise<void>;
  loadListColumnPreferences(
    request: DesktopLoadListColumnPreferencesRequest,
  ): Promise<ListColumnPreferences | null>;
  saveListColumnPreferences(request: DesktopSaveListColumnPreferencesRequest): Promise<void>;
  requestThumbnail(request: DesktopRequestThumbnailRequest): Promise<DesktopDispatchDecision>;
  onSnapshotBatch(listener: (batch: DesktopSnapshotBatch) => void): () => void;
  onHostError(listener: (error: DesktopHostError) => void): () => void;
  onPrepareClose(listener: () => void): () => void;
  acknowledgeClose(error?: string | null): void;
}

declare global {
  interface Window {
    readonly troveDesktop?: TroveDesktopBridge;
  }
}

const REQUIRED_BRIDGE_METHODS: readonly (keyof TroveDesktopBridge)[] = [
  "connect",
  "disconnect",
  "getCapabilities",
  "getSnapshot",
  "dispatch",
  "computeWorkspaceLayout",
  "openBatchView",
  "setViewportAnchor",
  "reloadViewDefinition",
  "dispatchViewRowAction",
  "openMediaFromView",
  "openMediaSequenceFromView",
  "openViewEditor",
  "closeViewEditor",
  "reconcilePendingSaveAs",
  "lookupWorkRatingContext",
  "reconcilePanes",
  "reportPaneThumbnailRange",
  "loadListColumnPreferences",
  "saveListColumnPreferences",
  "requestThumbnail",
  "onSnapshotBatch",
  "onHostError",
  "onPrepareClose",
  "acknowledgeClose",
];

export function hasTroveDesktopBridge(win?: Window): boolean {
  const target = win ?? (typeof window !== "undefined" ? window : undefined);
  const candidate = target?.troveDesktop;
  if (!candidate || typeof candidate !== "object") {
    return false;
  }
  return REQUIRED_BRIDGE_METHODS.every((method) => typeof candidate[method] === "function");
}

export function getTroveDesktopBridge(win?: Window): TroveDesktopBridge {
  const target = win ?? (typeof window !== "undefined" ? window : undefined);
  const candidate = target?.troveDesktop;
  if (!candidate || typeof candidate !== "object") {
    throw new Error(
      "window.troveDesktop bridge is not available. Ensure the renderer runs inside the sandboxed Trove Electron BrowserWindow.",
    );
  }
  const missing = REQUIRED_BRIDGE_METHODS.filter(
    (method) => typeof candidate[method] !== "function",
  );
  if (missing.length > 0) {
    throw new Error(`window.troveDesktop bridge is missing required methods: ${missing.join(", ")}`);
  }
  return candidate;
}
