/**
 * Electron Renderer `TroveHostClient` driving `@trove/panels`'s shared
 * `<WorkspaceShell />` exclusively over the sandboxed `window.troveDesktop` IPC bridge.
 *
 * Invariants:
 * - Zero Redux/Zustand/React Query — strictly `StoreAdapter<T>` for `useSyncExternalStore`.
 * - Strict monotonic `(sessionInstanceId, revision)` cursor filtering per `(domain, handleId)`
 *   with strict referential stability (unchanged payloads NEVER reallocate or notify React).
 * - Out-of-order `computeWorkspaceLayout` race cancellation via monotonic sequence numbers.
 * - Zero media bytes ever cross IPC: exposes lightweight `trove-media://media/<token>/<handleId>`
 *   and `trove-media://thumb/<token>/<key>` descriptors delivered in host snapshots.
 * - Never fabricates blind OCC `expected_version: null` for Work rating writes.
 */

import { createMemoryStoreAdapter } from "@trove/components";
import type { StoreAdapter, WritableStoreAdapter } from "@trove/components";
import { DEFAULT_LAYOUT_CHROME, generateUuidV7, normalizeItemVersion } from "@trove/panels";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  BatchViewOpenContext,
  ComputedLayout,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersion,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageIntent,
  MediaStageSnapshot,
  Pane,
  RouteOpsIntent,
  RouteOpsSnapshot,
  RowActionTarget,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  ThumbnailDerivationKind,
  ThumbnailPixelTier,
  TroveHostCapabilities,
  TroveHostCapabilityReasons,
  TroveHostClient,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewOpenContext,
  ViewRow,
  ViewSessionSnapshot,
  ViewportAnchorState,
  WorkRatingContext,
  WorkspaceIntent,
  WorkspacePaneNode,
  WorkspaceSnapshot,
  WorkspaceTab,
} from "@trove/panels";
import type {
  DesktopCapabilitiesResponse,
  DesktopConnectConfig,
  DesktopConnectMode,
  DesktopHostError,
  DesktopHostPolicySummary,
  DesktopMediaStreamDescriptor,
  DesktopUiRowActionTarget,
  DesktopSnapshotBatch,
  DesktopSnapshotCursor,
  DesktopTargetStatusWire,
  DesktopThumbnailDerivationKind,
  DesktopThumbnailPixelTier,
  DesktopThumbnailRequestItem,
  DesktopUiDomain,
  TroveDesktopBridge,
} from "./desktop-bridge.ts";
import { applyDesktopRowPatch } from "./row-frames.ts";

const DEFAULT_HANDLE_ID = "default";

export interface ElectronHostStatus {
  readonly connected: boolean;
  readonly busy: boolean;
  readonly disposed: boolean;
  readonly mode: DesktopConnectMode | null;
  readonly workspaceId: string | null;
  readonly nodeId: string | null;
  readonly readOnlyCeiling: boolean;
  readonly portableManagementAttached: boolean;
  readonly saveAsLedgerRestoreFailed: boolean;
  readonly lastError: DesktopHostError | null;
}

export interface ElectronTroveHostClient extends TroveHostClient {
  readonly hostKind: "electron";
  readonly capabilitiesStore: StoreAdapter<TroveHostCapabilities>;
  readonly hostStatusStore: StoreAdapter<ElectronHostStatus>;
  readonly mediaStreamUrlsStore: StoreAdapter<Readonly<Record<string, DesktopMediaStreamDescriptor>>>;
  readonly thumbnailUrlsStore: StoreAdapter<Readonly<Record<string, string>>>;
  getMediaStreamDescriptor(paneId: string): DesktopMediaStreamDescriptor | null;
  getThumbnailUrl(
    fileHash: string,
    derivationKind?: DesktopThumbnailDerivationKind,
    pixelTier?: DesktopThumbnailPixelTier,
  ): string | null;
  requestThumbnail(
    viewportId: string,
    visible: readonly DesktopThumbnailRequestItem[],
    prefetch?: readonly DesktopThumbnailRequestItem[],
  ): Promise<void>;
  registerVisibleThumbnail(item: DesktopThumbnailRequestItem): () => void;
  connect(config: DesktopConnectConfig): Promise<void>;
  disconnect(): Promise<void>;
  hydrate(): Promise<void>;
  clearError(): void;
  dispose(): void;
}

export interface CreateElectronTroveHostClientOptions {
  /**
   * Automatically hydrate capabilities and open snapshots from the Main Process
   * when created. Defaults to `false` so callers/tests control connection timing.
   */
  readonly autoHydrate?: boolean;
}

interface CursorState {
  sessionInstanceId: number;
  revision: number;
  payloadJson: string;
  mediaSig: string;
  thumbSig: string;
}

function createInitialWorkspaceSnapshot(): WorkspaceSnapshot {
  return {
    workspace_id: "", active_tab_id: "", active_fixed_entry: null, focused_pane_id: null,
    active_audio_pane_id: null, icon_only_tabs: [], normal_tabs: [], unpinned_tabs: [],
    fixed_bottom: [], tabs: {}, closed: false,
  };
}

const EMPTY_CAPABILITIES = {
  local_library: false, local_management: false, remote_media: false, remote_management: false, search_ready: false,
} as const;

function createInitialConnectionSnapshot(): ConnectionSnapshot {
  return {
    node_id: "", workspace_id: "", route_generation: "0", phase: "offline",
    capabilities: { ...EMPTY_CAPABILITIES }, capability_ceiling: { ...EMPTY_CAPABILITIES },
    remote_confirmed_watermark: null, sync_commits: {}, reconciling_commands: [], last_error: null, closed: false,
  };
}

function createInitialActionCenterSnapshot(): ActionCenterSnapshot {
  return {
    commands: {}, active_by_entity: {}, unresolved_count: 0, latest_undo: null,
    last_persist_error: null, read_only_ceiling: false, closed: false,
  };
}

function createInitialActivitySnapshot(): ActivitySnapshot {
  return {
    node_id: "", workspace_id: "", jobs: [], next_cursor: null, has_more: false,
    badge: { active_count: 0, has_error: false }, active_observation_counts: {},
    focused_run_command_id: null, view_this_batch: null, loading: false, last_error: null,
    availability: { available: false, reason_code: "disconnected", message: "Connect to a Trove library to view job activity." },
    closed: false,
  };
}

function createInitialSubscriptionsSnapshot(): SubscriptionOpsSnapshot {
  return {
    node_id: "", workspace_id: "", groups: [], paid_sync_preview: null,
    last_paid_sync_receipt: null, in_flight_paid_sync_applies: [], loading_groups: false, last_error: null, closed: false,
  };
}

function createInitialRoutesSnapshot(): RouteOpsSnapshot {
  return {
    node_id: "",
    catalog: { generation: "0", direct_enabled: true, active_leases: 0, queued_leases: 0, closed: false, candidate_pending: false, failure: null, subscriptions: [], nodes: [], pools: [] },
    provider_overrides: {}, frozen_active_routes: {}, refreshing_subscriptions: [], loading: false, last_error: null, closed: false,
  };
}

function createInitialViewSnapshot(sessionId: string): ViewSessionSnapshot {
  return {
    session_id: sessionId, view_id: "", title: "Loading…", source_kind: "works",
    generation: "0", revision: "0", phase: { phase: "idle" },
    capabilities: { can_search: false, can_rate: false, can_edit_view: false, can_rerandomize: false, supported_layouts: ["list", "gallery", "column"] },
    layout: "list", sections: [], rows: [], selection: null, anchor: null, viewport_anchor: null,
    has_previous: false, has_next: false, resident_page_count: 0, total_rows: 0, pending_actions: [], refresh_notice: null,
    search: { is_active: false, input_expanded: false, query_text: "", readiness: "ready" },
    column_navigator: null,
    list_columns: { is_compact: false, show_sticky_header: true, available_width: 800, min_wide_width: 520, visible_columns: [], overflow_to_inspector: [] },
  };
}

function createInitialMediaStageSnapshot(paneId: string): MediaStageSnapshot {
  return {
    pane_id: paneId, media_generation: "0", current_target: null, group_index: null, member_index: null,
    playback_state: { state: "paused" }, playback_intent: "paused", position_ms: 0, restore_pending_position_ms: null,
    position_is_explicit: false, duration_ms: null, volume: 1, user_muted: false,
    last_rendered_frame_generation: null, boundary_notice: null, has_prev_page: false, has_next_page: false,
    loading_boundary: false, close_phase: { phase: "idle" },
  };
}

function createInitialInspectorSnapshot(): InspectorSnapshot {
  return {
    generation: "0", phase: { phase: "empty" }, target: null, detail: null, can_preview: false, can_rate: false,
    rating_disabled_reason: null, resolved_work_id: null, resolved_artifact_id: null, resolved_binding_id: null, highlighted_member_ids: [],
  };
}

function createDisconnectedCapabilities(): TroveHostCapabilities {
  const r = "Connect to a Trove library first.";
  return {
    canReadLibrary: false, canWriteLibrary: false, canWriteViews: false, canPublishMounts: false,
    canLocalManagement: false, canRemoteManagement: false, canManageSubscriptions: false,
    canManageRoutes: false, canControlJobs: false, canViewActivity: false, canPlayMedia: false, readOnlyCeiling: false,
    disabledReasons: { libraryWrite: r, viewWrite: r, mountPublish: r, management: r, subscriptions: r, routes: r, activity: r, jobControl: r, playback: r },
  };
}

function deriveCapabilities(params: {
  readonly connected: boolean;
  readonly hostPolicy: DesktopHostPolicySummary | null;
  readonly targetStatus: DesktopTargetStatusWire | null;
  readonly connection: ConnectionSnapshot;
  readonly portableManagementAttached: boolean;
  readonly portableManagementUnbacked: boolean;
}): TroveHostCapabilities {
  if (!params.connected) {
    return createDisconnectedCapabilities();
  }

  const readOnlyCeiling = Boolean(
    params.hostPolicy?.readOnlyCeiling || params.targetStatus?.read_only_ceiling,
  );
  const canLocalManagement = Boolean(
    params.targetStatus?.capabilities?.local_management ??
      params.connection.capabilities.local_management ??
      params.portableManagementAttached,
  );
  const canRemoteManagement = Boolean(
    params.targetStatus?.capabilities?.remote_management ??
      params.connection.capabilities.remote_management,
  );
  const managementBacked =
    params.portableManagementAttached ||
    canLocalManagement ||
    canRemoteManagement ||
    !params.portableManagementUnbacked;

  const canWriteLibrary = !readOnlyCeiling;
  const canWriteViews =
    !readOnlyCeiling &&
    (params.targetStatus?.can_write_views ?? params.hostPolicy?.canWriteViews !== false);
  const canPublishMounts =
    !readOnlyCeiling &&
    Boolean(params.hostPolicy?.canPublishMounts) &&
    (canLocalManagement || canRemoteManagement);

  const canManageSubscriptions =
    !readOnlyCeiling &&
    managementBacked &&
    (params.portableManagementAttached
      ? true
      : params.hostPolicy?.canManageSubscriptions !== false &&
        (canLocalManagement || canRemoteManagement));
  const canManageRoutes =
    !readOnlyCeiling &&
    managementBacked &&
    (params.portableManagementAttached
      ? true
      : params.hostPolicy?.canManageRoutes !== false &&
        (canLocalManagement || canRemoteManagement));
  const canControlJobs =
    !readOnlyCeiling &&
    managementBacked &&
    (params.portableManagementAttached
      ? true
      : params.hostPolicy?.canControlJobs !== false &&
        (canLocalManagement || canRemoteManagement));
  const canViewActivity = managementBacked && (canLocalManagement || canRemoteManagement);

  const roReason = "Read-only ceiling is enforced by desktop host policy.";
  const mgmtReason = params.portableManagementUnbacked
    ? "Connect to a Trove daemon or paired management node to manage jobs, routes, and subscriptions."
    : "Management authorization is not enabled for this connection.";

  const disabledReasons: TroveHostCapabilityReasons = {
    libraryWrite: canWriteLibrary ? null : roReason,
    viewWrite: canWriteViews
      ? null
      : readOnlyCeiling
        ? roReason
        : "View definition writes are disabled by host policy.",
    mountPublish: canPublishMounts
      ? null
      : readOnlyCeiling
        ? roReason
        : "Mount publication requires management authorization and host publish capability.",
    management: canLocalManagement || canRemoteManagement ? null : mgmtReason,
    subscriptions: canManageSubscriptions ? null : readOnlyCeiling ? roReason : mgmtReason,
    routes: canManageRoutes ? null : readOnlyCeiling ? roReason : mgmtReason,
    activity: canViewActivity ? null : mgmtReason,
    jobControl: canControlJobs ? null : readOnlyCeiling ? roReason : mgmtReason,
    playback: null,
  };

  return {
    canReadLibrary: true,
    canWriteLibrary,
    canWriteViews,
    canPublishMounts,
    canLocalManagement,
    canRemoteManagement,
    canManageSubscriptions,
    canManageRoutes,
    canControlJobs,
    canViewActivity,
    canPlayMedia: true,
    readOnlyCeiling,
    disabledReasons,
  };
}

function capabilitiesEqual(a: TroveHostCapabilities, b: TroveHostCapabilities): boolean {
  if (
    a.canReadLibrary !== b.canReadLibrary ||
    a.canWriteLibrary !== b.canWriteLibrary ||
    a.canWriteViews !== b.canWriteViews ||
    a.canPublishMounts !== b.canPublishMounts ||
    a.canLocalManagement !== b.canLocalManagement ||
    a.canRemoteManagement !== b.canRemoteManagement ||
    a.canManageSubscriptions !== b.canManageSubscriptions ||
    a.canManageRoutes !== b.canManageRoutes ||
    a.canControlJobs !== b.canControlJobs ||
    a.canViewActivity !== b.canViewActivity ||
    a.canPlayMedia !== b.canPlayMedia ||
    a.readOnlyCeiling !== b.readOnlyCeiling
  ) {
    return false;
  }
  const ar = a.disabledReasons;
  const br = b.disabledReasons;
  return (
    ar?.libraryWrite === br?.libraryWrite &&
    ar?.viewWrite === br?.viewWrite &&
    ar?.mountPublish === br?.mountPublish &&
    ar?.management === br?.management &&
    ar?.subscriptions === br?.subscriptions &&
    ar?.routes === br?.routes &&
    ar?.activity === br?.activity &&
    ar?.jobControl === br?.jobControl &&
    ar?.playback === br?.playback
  );
}

function hostStatusEqual(a: ElectronHostStatus, b: ElectronHostStatus): boolean {
  return (
    a.connected === b.connected &&
    a.busy === b.busy &&
    a.disposed === b.disposed &&
    a.mode === b.mode &&
    a.workspaceId === b.workspaceId &&
    a.nodeId === b.nodeId &&
    a.readOnlyCeiling === b.readOnlyCeiling &&
    a.portableManagementAttached === b.portableManagementAttached &&
    a.saveAsLedgerRestoreFailed === b.saveAsLedgerRestoreFailed &&
    a.lastError?.code === b.lastError?.code &&
    a.lastError?.message === b.lastError?.message &&
    a.lastError?.domain === b.lastError?.domain &&
    a.lastError?.phase === b.lastError?.phase
  );
}

function mediaStreamDescriptorEqual(
  a: DesktopMediaStreamDescriptor | undefined,
  b: DesktopMediaStreamDescriptor | undefined,
): boolean {
  if (a === b) return true;
  if (!a || !b) return false;
  return (
    a.url === b.url &&
    a.handleId === b.handleId &&
    a.contentType === b.contentType &&
    a.sizeBytes === b.sizeBytes &&
    a.etag === b.etag
  );
}

function stringMapEqual(
  a: Readonly<Record<string, string>>,
  b: Readonly<Record<string, string>>,
): boolean {
  const aKeys = Object.keys(a);
  const bKeys = Object.keys(b);
  if (aKeys.length !== bKeys.length) return false;
  for (const key of aKeys) {
    if (a[key] !== b[key]) return false;
  }
  return true;
}

function collectPanesFromTree(node: WorkspacePaneNode, out: Pane[] = []): Pane[] {
  if (node.node === "leaf") {
    out.push({ pane_id: node.pane_id, kind: node.kind });
    return out;
  }
  collectPanesFromTree(node.first, out);
  collectPanesFromTree(node.second, out);
  return out;
}

function hasNonEmptyVersion(version: ItemVersion | null | undefined): version is ItemVersion {
  return Array.isArray(version) && version.length > 0;
}

function findRowInViewSnapshot(
  snapshot: ViewSessionSnapshot,
  predicate: (row: ViewRow) => boolean,
): ViewRow | null {
  for (const row of snapshot.rows ?? []) {
    if (predicate(row)) return row;
  }
  const nav = snapshot.column_navigator;
  if (nav) {
    if (nav.inspector_file && predicate(nav.inspector_file)) {
      return nav.inspector_file;
    }
    for (const col of nav.columns ?? []) {
      for (const row of col.rows ?? []) {
        if (predicate(row)) return row;
      }
    }
  }
  return null;
}

function buildFallbackComputedLayout(
  workspace: WorkspaceSnapshot,
  bounds: LayoutRect,
  chrome?: Partial<LayoutChrome>,
): ComputedLayout {
  const merged = { ...DEFAULT_LAYOUT_CHROME, ...chrome };
  const activeTab: WorkspaceTab | undefined =
    workspace.tabs[workspace.active_tab_id] ?? Object.values(workspace.tabs)[0];
  const panes = activeTab ? collectPanesFromTree(activeTab.root) : [];
  const paneMap: Record<string, ComputedLayout["panes"][string]> = {};
  const widthEach = Math.max(1, bounds.width / Math.max(1, panes.length));
  panes.forEach((pane, idx) => {
    const isMax = Boolean(activeTab?.maximized_pane_id);
    const frame: LayoutRect = isMax
      ? { ...bounds }
      : { x: bounds.x + idx * widthEach, y: bounds.y, width: widthEach, height: bounds.height };
    const contentFrame: LayoutRect =
      pane.kind.kind === "view"
        ? { x: frame.x, y: frame.y + merged.toolbar_height, width: frame.width, height: Math.max(0, frame.height - merged.toolbar_height) }
        : frame;
    paneMap[pane.pane_id] = {
      pane_id: pane.pane_id,
      frame,
      content_frame: contentFrame,
      degradation: {
        collapsed_search_and_secondary_tools: frame.width < merged.search_collapse_width,
        collapsed_secondary_list_columns: frame.width < 520,
        collapsed_distant_ancestor_columns: frame.width < merged.column_ancestor_collapse_width,
        stacked_hidden: isMax && activeTab?.maximized_pane_id !== pane.pane_id,
      },
    };
  });
  return {
    content_bounds: bounds,
    panes: paneMap,
    dividers: [],
    degradation: {
      any_search_collapsed: false,
      any_list_columns_collapsed: false,
      any_ancestor_columns_collapsed: false,
      stacked_subtrees: [],
    },
  };
}

function makeCursorKey(domain: DesktopUiDomain, handleId: string): string {
  return `${domain}:${handleId}`;
}

function serializeMediaSig(mediaStream: DesktopMediaStreamDescriptor | null | undefined): string {
  if (!mediaStream) return "";
  return `${mediaStream.handleId}|${mediaStream.url}|${mediaStream.contentType}|${String(mediaStream.sizeBytes ?? "")}|${mediaStream.etag ?? ""}`;
}

function serializeThumbSig(thumbs: Readonly<Record<string, string>> | undefined): string {
  if (!thumbs) return "";
  const keys = Object.keys(thumbs).sort();
  return keys.map((k) => `${k}=${thumbs[k] ?? ""}`).join("\0");
}

function parseJsonSafe<T>(raw: string): { readonly ok: true; readonly value: T } | { readonly ok: false } {
  try {
    return { ok: true, value: JSON.parse(raw) as T };
  } catch {
    return { ok: false };
  }
}

function toHostError(error: unknown, fallbackCode = "IPC_ERROR"): DesktopHostError {
  if (error && typeof error === "object") {
    const candidate = error as { code?: unknown; message?: unknown; domain?: unknown; phase?: unknown };
    return {
      code: typeof candidate.code === "string" && candidate.code.length > 0 ? candidate.code : fallbackCode,
      message:
        typeof candidate.message === "string" && candidate.message.length > 0
          ? candidate.message
          : String(error),
      ...(typeof candidate.domain === "string" ? { domain: candidate.domain } : {}),
      ...(typeof candidate.phase === "string" ? { phase: candidate.phase } : {}),
    };
  }
  return { code: fallbackCode, message: String(error ?? "Unknown IPC error") };
}

export function createElectronTroveHostClient(
  bridge: TroveDesktopBridge,
  options: CreateElectronTroveHostClientOptions = {},
): ElectronTroveHostClient {
  let disposed = false;
  let connected = false;
  let connectionEpoch = 0;
  let lastKnownConnectionInstanceId: number | null = null;
  let workspaceHydrated = false;
  let hostPolicy: DesktopHostPolicySummary | null = null;
  let targetStatus: DesktopTargetStatusWire | null = null;
  let portableManagementAttached = false;
  let coordinatorAttached = false;
  let portableManagementUnbacked = false;
  let thumbnailViewportGen = 0;

  // Monotonic layout request guard so slow older ResizeObserver calls never overwrite newer ones.
  let layoutRequestSeq = 0;
  let lastAppliedLayoutSeq = 0;
  let lastResolvedLayout: ComputedLayout | null = null;

  // Monotonic `(sessionInstanceId, revision)` tracking per `(domain, handleId)`.
  const cursors = new Map<string, CursorState>();
  const recoveringRowKeys = new Set<string>();

  // Full-viewport ref-counted thumbnail registry (P1-7: coalesced SetViewport + eviction recovery).
  const visibleThumbnailRegistry = new Map<
    string,
    { item: DesktopThumbnailRequestItem; refCount: number }
  >();
  let thumbFlushScheduled = false;
  let lastSubmittedThumbSig = "";
  let previousLoadedThumbKeys = new Set<string>();
  const thumbEvictionRetries = new Map<string, number>();

  // Singleton StoreAdapters
  const workspaceAdapter = createMemoryStoreAdapter<WorkspaceSnapshot>(
    createInitialWorkspaceSnapshot(),
  );
  const connectionAdapter = createMemoryStoreAdapter<ConnectionSnapshot>(
    createInitialConnectionSnapshot(),
  );
  const actionCenterAdapter = createMemoryStoreAdapter<ActionCenterSnapshot>(
    createInitialActionCenterSnapshot(),
  );
  const activityAdapter = createMemoryStoreAdapter<ActivitySnapshot>(
    createInitialActivitySnapshot(),
  );
  const subscriptionsAdapter = createMemoryStoreAdapter<SubscriptionOpsSnapshot>(
    createInitialSubscriptionsSnapshot(),
  );
  const routesAdapter = createMemoryStoreAdapter<RouteOpsSnapshot>(createInitialRoutesSnapshot());
  const viewEditorAdapter = createMemoryStoreAdapter<ViewEditorSnapshot | null>(null);
  const capabilitiesAdapter = createMemoryStoreAdapter<TroveHostCapabilities>(
    createDisconnectedCapabilities(),
  );
  const hostStatusAdapter = createMemoryStoreAdapter<ElectronHostStatus>({
    connected: false,
    busy: false,
    disposed: false,
    mode: null,
    workspaceId: null,
    nodeId: null,
    readOnlyCeiling: false,
    portableManagementAttached: false,
    saveAsLedgerRestoreFailed: false,
    lastError: null,
  });
  const mediaStreamUrlsAdapter = createMemoryStoreAdapter<
    Readonly<Record<string, DesktopMediaStreamDescriptor>>
  >({});
  const thumbnailUrlsAdapter = createMemoryStoreAdapter<Readonly<Record<string, string>>>({});

  // Dynamic per-pane StoreAdapters
  const viewAdapters = new Map<string, WritableStoreAdapter<ViewSessionSnapshot>>();
  const mediaStageAdapters = new Map<string, WritableStoreAdapter<MediaStageSnapshot>>();
  const inspectorAdapters = new Map<string, WritableStoreAdapter<InspectorSnapshot>>();

  // Active pane session lifecycle coordination (prevents open/dispatch races, library-switch
  // leaks, second-window close interruptions, and remove-during-open leaks: P1-1, P1-2, P1-3).
  const openedViewSessions = new Set<string>();
  const openedMediaStages = new Set<string>();
  const openedInspectors = new Set<string>();
  const desiredViews = new Set<string>();
  const desiredMediaStages = new Set<string>();
  const desiredInspectors = new Set<string>();
  const previouslyObservedWorkspaceViews = new Set<string>();
  const previouslyObservedWorkspaceMediaStages = new Set<string>();
  const previouslyObservedWorkspaceInspectors = new Set<string>();
  const pendingViewOpens = new Map<string, Promise<void>>();
  const pendingMediaStageOpens = new Map<string, Promise<void>>();
  const pendingInspectorOpens = new Map<string, Promise<void>>();
  let pendingCoordinatorReconcile: Promise<void> | null = null;

  function getOrCreateViewAdapter(sessionId: string): WritableStoreAdapter<ViewSessionSnapshot> {
    let adapter = viewAdapters.get(sessionId);
    if (!adapter) {
      adapter = createMemoryStoreAdapter<ViewSessionSnapshot>(
        createInitialViewSnapshot(sessionId),
      );
      viewAdapters.set(sessionId, adapter);
    }
    return adapter;
  }

  function getOrCreateMediaStageAdapter(
    paneId: string,
  ): WritableStoreAdapter<MediaStageSnapshot> {
    let adapter = mediaStageAdapters.get(paneId);
    if (!adapter) {
      adapter = createMemoryStoreAdapter<MediaStageSnapshot>(
        createInitialMediaStageSnapshot(paneId),
      );
      mediaStageAdapters.set(paneId, adapter);
    }
    return adapter;
  }

  function getOrCreateInspectorAdapter(paneId: string): WritableStoreAdapter<InspectorSnapshot> {
    let adapter = inspectorAdapters.get(paneId);
    if (!adapter) {
      adapter = createMemoryStoreAdapter<InspectorSnapshot>(createInitialInspectorSnapshot());
      inspectorAdapters.set(paneId, adapter);
    }
    return adapter;
  }

  function setHostStatusPatch(patch: Partial<ElectronHostStatus>): void {
    hostStatusAdapter.updateSnapshot((current) => {
      const next: ElectronHostStatus = { ...current, ...patch };
      return hostStatusEqual(current, next) ? current : next;
    });
  }

  function recomputeCapabilities(): void {
    const next = deriveCapabilities({
      connected,
      hostPolicy,
      targetStatus,
      connection: connectionAdapter.getSnapshot(),
      portableManagementAttached,
      portableManagementUnbacked,
    });
    const current = capabilitiesAdapter.getSnapshot();
    if (!capabilitiesEqual(current, next)) {
      capabilitiesAdapter.setSnapshot(next);
    }
  }

  function updateMediaStreamUrl(
    paneId: string,
    descriptor: DesktopMediaStreamDescriptor | null | undefined,
  ): void {
    mediaStreamUrlsAdapter.updateSnapshot((current) => {
      const prev = current[paneId];
      if (!descriptor) {
        if (prev === undefined) return current;
        const next: Record<string, DesktopMediaStreamDescriptor> = { ...current };
        delete next[paneId];
        return next;
      }
      if (mediaStreamDescriptorEqual(prev, descriptor)) {
        return current;
      }
      return {
        ...current,
        [paneId]: descriptor,
      };
    });
  }

  function canonicalThumbKey(item: DesktopThumbnailRequestItem): string {
    return `${item.key.file_hash}:${item.key.derivation_kind}:${item.key.pixel_tier}`;
  }

  function scheduleThumbnailViewportFlush(force = false): void {
    if (force) {
      lastSubmittedThumbSig = "";
    }
    if (thumbFlushScheduled || disposed) return;
    thumbFlushScheduled = true;
    queueMicrotask(() => {
      thumbFlushScheduled = false;
      if (disposed || !connected) return;
      const items = Array.from(visibleThumbnailRegistry.values()).map((entry) => entry.item);
      const sig = items.map(canonicalThumbKey).sort().join("|");
      if (sig === lastSubmittedThumbSig) return;
      lastSubmittedThumbSig = sig;
      void requestThumbnail("electron-viewport", items, []).catch(() => {
        if (lastSubmittedThumbSig === sig) {
          lastSubmittedThumbSig = "";
        }
      });
    });
  }

  function registerVisibleThumbnail(item: DesktopThumbnailRequestItem): () => void {
    const key = canonicalThumbKey(item);
    const existing = visibleThumbnailRegistry.get(key);
    if (existing) {
      existing.refCount += 1;
      existing.item = item;
    } else {
      visibleThumbnailRegistry.set(key, { item, refCount: 1 });
      scheduleThumbnailViewportFlush();
    }
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      const current = visibleThumbnailRegistry.get(key);
      if (!current) return;
      current.refCount -= 1;
      if (current.refCount <= 0) {
        visibleThumbnailRegistry.delete(key);
        thumbEvictionRetries.delete(key);
        scheduleThumbnailViewportFlush();
      }
    };
  }

  function updateThumbnailUrls(nextMap: Readonly<Record<string, string>> | undefined): void {
    if (!nextMap) return;
    const nextKeys = new Set(Object.keys(nextMap));
    let needsEvictionReflush = false;

    for (const loadedKey of nextKeys) {
      thumbEvictionRetries.delete(loadedKey);
    }
    for (const prevKey of previousLoadedThumbKeys) {
      if (!nextKeys.has(prevKey) && visibleThumbnailRegistry.has(prevKey)) {
        const retries = thumbEvictionRetries.get(prevKey) ?? 0;
        if (retries < 2) {
          thumbEvictionRetries.set(prevKey, retries + 1);
          needsEvictionReflush = true;
        }
      }
    }
    previousLoadedThumbKeys = nextKeys;

    thumbnailUrlsAdapter.updateSnapshot((current) =>
      stringMapEqual(current, nextMap) ? current : { ...nextMap },
    );

    if (needsEvictionReflush) {
      scheduleThumbnailViewportFlush(true);
    }
  }

  function findTabIdForPane(paneId: string): string | null {
    const ws = workspaceAdapter.getSnapshot();
    for (const tab of Object.values(ws.tabs)) {
      const panes = collectPanesFromTree(tab.root);
      if (panes.some((p) => p.pane_id === paneId)) {
        return tab.tab_id;
      }
    }
    return ws.active_tab_id || null;
  }

  function findViewPaneSpecInWorkspace(
    sessionId: string,
  ): { readonly viewId: string; readonly contextJson: string | null } | null {
    const ws = workspaceAdapter.getSnapshot();
    for (const tab of Object.values(ws.tabs)) {
      const panes = collectPanesFromTree(tab.root);
      for (const pane of panes) {
        if (pane.kind.kind === "view" && pane.kind.session_id === sessionId) {
          const ctx = pane.kind.context;
          const hasRestoreFields =
            ctx.layout != null ||
            (ctx.column_path && ctx.column_path.length > 0) ||
            ctx.query_override_json != null ||
            ctx.selection != null ||
            ctx.anchor != null;
          return {
            viewId: ctx.view_id,
            contextJson: hasRestoreFields ? JSON.stringify(ctx) : null,
          };
        }
      }
    }
    return null;
  }

  function runTrackedViewOpen(
    sessionId: string,
    opener: () => Promise<DesktopSnapshotCursor | null>,
    rethrow = false,
  ): Promise<void> {
    desiredViews.add(sessionId);
    const openEpoch = connectionEpoch;
    const op = opener()
      .then((cursor) => {
        // P1-3: Close orphaned session immediately if pane was removed, library switched, or disposed!
        const stillWanted = !disposed && openEpoch === connectionEpoch && desiredViews.has(sessionId);
        if (!stillWanted) {
          openedViewSessions.delete(sessionId);
          cursors.delete(makeCursorKey("view", sessionId));
          if (!coordinatorAttached) {
            void bridge.closePaneSession({ domain: "view", paneId: sessionId }).catch(() => {});
          }
          return;
        }
        openedViewSessions.add(sessionId);
        if (cursor) applySnapshotCursor(cursor);
      })
      .catch((error: unknown) => {
        if (!disposed && openEpoch === connectionEpoch) {
          setHostStatusPatch({ lastError: toHostError(error, "OPEN_VIEW_ERROR") });
        }
        if (rethrow) throw error;
      })
      .finally(() => {
        if (pendingViewOpens.get(sessionId) === op) pendingViewOpens.delete(sessionId);
      });
    pendingViewOpens.set(sessionId, op);
    return op;
  }

  function ensureViewSessionOpen(
    sessionId: string,
    viewId: string,
    contextJson: string | null,
  ): Promise<void> {
    desiredViews.add(sessionId);
    if (openedViewSessions.has(sessionId)) return Promise.resolve();
    const existing = pendingViewOpens.get(sessionId);
    if (existing) return existing;
    return runTrackedViewOpen(sessionId, () =>
      bridge.openPaneSession({ domain: "view", paneId: sessionId, viewId, contextJson }),
    );
  }

  function ensureMediaStageSessionOpen(
    paneId: string,
    tabId: string | null,
    activateAudioOnTransition: boolean,
  ): Promise<void> {
    desiredMediaStages.add(paneId);
    if (openedMediaStages.has(paneId)) {
      return Promise.resolve();
    }
    const existing = pendingMediaStageOpens.get(paneId);
    if (existing) {
      return existing;
    }
    const openEpoch = connectionEpoch;
    const op = bridge
      .openPaneSession({
        domain: "mediaStage",
        paneId,
        tabId,
        activateAudioOnTransition,
      })
      .then((cursor) => {
        // P1-3: Close orphaned session immediately if pane was removed, library switched, or disposed!
        const stillWanted =
          !disposed && openEpoch === connectionEpoch && desiredMediaStages.has(paneId);
        if (!stillWanted) {
          openedMediaStages.delete(paneId);
          cursors.delete(makeCursorKey("mediaStage", paneId));
          updateMediaStreamUrl(paneId, null);
          void bridge.closePaneSession({ domain: "mediaStage", paneId }).catch(() => {});
          return;
        }
        openedMediaStages.add(paneId);
        if (cursor) applySnapshotCursor(cursor);
      })
      .catch((error: unknown) => {
        if (!disposed && openEpoch === connectionEpoch) {
          setHostStatusPatch({ lastError: toHostError(error, "OPEN_MEDIA_STAGE_ERROR") });
        }
      })
      .finally(() => {
        if (pendingMediaStageOpens.get(paneId) === op) {
          pendingMediaStageOpens.delete(paneId);
        }
      });
    pendingMediaStageOpens.set(paneId, op);
    return op;
  }

  function triggerCoordinatorReconcile(): Promise<void> {
    if (!coordinatorAttached || !connected || disposed || typeof bridge.reconcilePanes !== "function") {
      return Promise.resolve();
    }
    const prev = pendingCoordinatorReconcile ?? Promise.resolve();
    const reconcileEpoch = connectionEpoch;
    const next = prev
      .catch(() => {})
      .then(async () => {
        if (disposed || !connected || reconcileEpoch !== connectionEpoch) return;
        await bridge.reconcilePanes!();
      })
      .catch(() => {})
      .finally(() => {
        if (pendingCoordinatorReconcile === next) {
          pendingCoordinatorReconcile = null;
        }
      });
    pendingCoordinatorReconcile = next;
    return next;
  }

  function reconcileWorkspacePaneSessions(ws: WorkspaceSnapshot): void {
    // P1-2: NEVER reconcile against an unloaded/initial workspace before real workspace hydrates!
    if (!connected || disposed || ws.closed || !workspaceHydrated) return;

    const nextDesiredViews = new Map<
      string,
      { readonly viewId: string; readonly contextJson: string | null }
    >();
    const nextDesiredMediaStages = new Map<string, { readonly tabId: string }>();
    const nextDesiredViewPaneIds = new Set<string>();

    for (const tab of Object.values(ws.tabs)) {
      const panes = collectPanesFromTree(tab.root);
      for (const pane of panes) {
        if (pane.kind.kind === "view") {
          nextDesiredViewPaneIds.add(pane.pane_id);
          const sessionId = pane.kind.session_id;
          const viewId = pane.kind.context.view_id;
          if (sessionId && viewId && !nextDesiredViews.has(sessionId)) {
            const ctx = pane.kind.context;
            const hasRestoreFields =
              ctx.layout != null ||
              (ctx.column_path && ctx.column_path.length > 0) ||
              ctx.query_override_json != null ||
              ctx.selection != null ||
              ctx.anchor != null;
            nextDesiredViews.set(sessionId, {
              viewId,
              contextJson: hasRestoreFields ? JSON.stringify(ctx) : null,
            });
          }
        } else {
          nextDesiredMediaStages.set(pane.pane_id, { tabId: tab.tab_id });
        }
      }
    }

    // Update authoritative desired sets FIRST so any in-flight openPaneSession sees removals (P1-3)!
    desiredViews.clear();
    for (const sid of nextDesiredViews.keys()) desiredViews.add(sid);
    desiredMediaStages.clear();
    for (const pid of nextDesiredMediaStages.keys()) desiredMediaStages.add(pid);
    desiredInspectors.clear();
    for (const pid of nextDesiredViewPaneIds) desiredInspectors.add(pid);

    // P0-1: When Rust TroveUiCoordinatorHandle owns pane reconciliation, mark present panes
    // ready, prune removed pane cursors locally, and delegate spawn/retire solely to
    // `bridge.reconcilePanes()` — NEVER calling standalone `openPaneSession` / `closePaneSession`!
    if (coordinatorAttached && typeof bridge.reconcilePanes === "function") {
      for (const sid of nextDesiredViews.keys()) openedViewSessions.add(sid);
      for (const pid of nextDesiredMediaStages.keys()) openedMediaStages.add(pid);
      for (const pid of nextDesiredViewPaneIds) openedInspectors.add(pid);

      for (const sessionId of Array.from(previouslyObservedWorkspaceViews)) {
        if (!nextDesiredViews.has(sessionId)) {
          openedViewSessions.delete(sessionId);
          cursors.delete(makeCursorKey("view", sessionId));
        }
      }
      for (const paneId of Array.from(previouslyObservedWorkspaceMediaStages)) {
        if (!nextDesiredMediaStages.has(paneId)) {
          openedMediaStages.delete(paneId);
          cursors.delete(makeCursorKey("mediaStage", paneId));
          updateMediaStreamUrl(paneId, null);
        }
      }
      for (const paneId of Array.from(previouslyObservedWorkspaceInspectors)) {
        if (!nextDesiredViewPaneIds.has(paneId)) {
          openedInspectors.delete(paneId);
          cursors.delete(makeCursorKey("inspector", paneId));
        }
      }

      previouslyObservedWorkspaceViews.clear();
      for (const sid of nextDesiredViews.keys()) previouslyObservedWorkspaceViews.add(sid);
      previouslyObservedWorkspaceMediaStages.clear();
      for (const pid of nextDesiredMediaStages.keys()) previouslyObservedWorkspaceMediaStages.add(pid);
      previouslyObservedWorkspaceInspectors.clear();
      for (const pid of nextDesiredViewPaneIds) previouslyObservedWorkspaceInspectors.add(pid);

      void triggerCoordinatorReconcile();
      return;
    }

    // Open newly-present view panes idempotently.
    for (const [sessionId, info] of nextDesiredViews.entries()) {
      if (!openedViewSessions.has(sessionId) && !pendingViewOpens.has(sessionId)) {
        void ensureViewSessionOpen(sessionId, info.viewId, info.contextJson);
      }
    }

    // Open newly-present media stage panes idempotently.
    for (const [paneId, info] of nextDesiredMediaStages.entries()) {
      if (!openedMediaStages.has(paneId) && !pendingMediaStageOpens.has(paneId)) {
        void ensureMediaStageSessionOpen(paneId, info.tabId, ws.active_audio_pane_id === paneId);
      }
    }

    // P1-2: ONLY close panes that genuinely existed in a previously observed live workspace
    // snapshot of THIS connection and were removed in this newer snapshot (never close another
    // window's active sessions during initial hydrate!).
    for (const sessionId of Array.from(previouslyObservedWorkspaceViews)) {
      if (!nextDesiredViews.has(sessionId) && !pendingViewOpens.has(sessionId)) {
        openedViewSessions.delete(sessionId);
        cursors.delete(makeCursorKey("view", sessionId));
        void bridge.closePaneSession({ domain: "view", paneId: sessionId }).catch(() => {});
      }
    }
    for (const paneId of Array.from(previouslyObservedWorkspaceMediaStages)) {
      if (!nextDesiredMediaStages.has(paneId) && !pendingMediaStageOpens.has(paneId)) {
        openedMediaStages.delete(paneId);
        cursors.delete(makeCursorKey("mediaStage", paneId));
        updateMediaStreamUrl(paneId, null);
        void bridge.closePaneSession({ domain: "mediaStage", paneId }).catch(() => {});
      }
    }
    for (const paneId of Array.from(previouslyObservedWorkspaceInspectors)) {
      if (
        !nextDesiredViewPaneIds.has(paneId) &&
        openedInspectors.has(paneId) &&
        !pendingInspectorOpens.has(paneId)
      ) {
        openedInspectors.delete(paneId);
        cursors.delete(makeCursorKey("inspector", paneId));
        void bridge.closePaneSession({ domain: "inspector", paneId }).catch(() => {});
      }
    }

    previouslyObservedWorkspaceViews.clear();
    for (const sid of nextDesiredViews.keys()) previouslyObservedWorkspaceViews.add(sid);
    previouslyObservedWorkspaceMediaStages.clear();
    for (const pid of nextDesiredMediaStages.keys()) previouslyObservedWorkspaceMediaStages.add(pid);
    previouslyObservedWorkspaceInspectors.clear();
    for (const pid of nextDesiredViewPaneIds) previouslyObservedWorkspaceInspectors.add(pid);
  }

  /**
   * Apply a single snapshot cursor with strict monotonic `(sessionInstanceId, revision)`
   * ordering and zero reallocation when payload + auxiliary descriptors are unchanged.
   */
  function applySnapshotCursor(cursor: DesktopSnapshotCursor): void {
    if (disposed) return;

    const handleId = cursor.handleId || DEFAULT_HANDLE_ID;
    const key = makeCursorKey(cursor.domain, handleId);
    const nextInst = cursor.sessionInstanceId ?? 0;
    const nextRev = cursor.revision ?? 0;
    const mediaSig = serializeMediaSig(cursor.mediaStream);
    const thumbSig = serializeThumbSig(cursor.thumbnailUrls);

    const prev = cursors.get(key);
    if (prev) {
      if (nextInst < prev.sessionInstanceId) {
        return;
      }
      if (nextInst === prev.sessionInstanceId && nextRev < prev.revision) {
        return;
      }
      if (
        nextInst === prev.sessionInstanceId &&
        nextRev === prev.revision &&
        cursor.payloadJson === prev.payloadJson &&
        mediaSig === prev.mediaSig &&
        thumbSig === prev.thumbSig
      ) {
        return;
      }
    }

    const payloadChanged = !prev || cursor.payloadJson !== prev.payloadJson || Boolean(cursor.rowPatch);

    let patchedValue: ViewSessionSnapshot | ActivitySnapshot | null = null;
    if (cursor.rowPatch) {
      if (cursor.domain !== "view" && cursor.domain !== "activity") {
        return;
      }
      const headerDecoded = parseJsonSafe<ViewSessionSnapshot | ActivitySnapshot>(cursor.payloadJson);
      const currentSnap =
        cursor.domain === "view"
          ? getOrCreateViewAdapter(handleId).getSnapshot()
          : activityAdapter.getSnapshot();
      const contiguous =
        Boolean(prev) &&
        headerDecoded.ok &&
        nextInst === prev!.sessionInstanceId &&
        cursor.rowPatch.baseRevision === prev!.revision &&
        nextRev === prev!.revision + 1;
      const applied =
        contiguous && headerDecoded.ok
          ? applyDesktopRowPatch(cursor.domain, currentSnap, headerDecoded.value, cursor.rowPatch)
          : null;
      if (!applied) {
        // Gap or mismatch on a delta patch: do NOT advance cursor; pull authoritative full snapshot!
        if (!recoveringRowKeys.has(key)) {
          recoveringRowKeys.add(key);
          const recoverEpoch = connectionEpoch;
          void bridge
            .getSnapshot(cursor.domain, handleId)
            .then((fullCursor) => {
              if (!disposed && recoverEpoch === connectionEpoch && fullCursor) {
                applySnapshotCursor(fullCursor);
              }
            })
            .catch(() => {})
            .finally(() => {
              recoveringRowKeys.delete(key);
            });
        }
        return;
      }
      patchedValue = applied;
    }

    cursors.set(key, {
      sessionInstanceId: nextInst,
      revision: nextRev,
      payloadJson: patchedValue ? JSON.stringify(patchedValue) : cursor.payloadJson,
      mediaSig,
      thumbSig,
    });

    if (cursor.domain === "mediaStage" && cursor.mediaStream !== undefined) {
      updateMediaStreamUrl(handleId, cursor.mediaStream);
    }
    if (cursor.domain === "thumbnails" && cursor.thumbnailUrls !== undefined) {
      updateThumbnailUrls(cursor.thumbnailUrls);
    }

    if (!payloadChanged) {
      return;
    }

    const decoded: { readonly ok: true; readonly value: unknown } | { readonly ok: false } =
      patchedValue !== null
        ? { ok: true, value: patchedValue }
        : parseJsonSafe<unknown>(cursor.payloadJson);
    if (!decoded.ok) {
      return;
    }

    switch (cursor.domain) {
      case "app": {
        if (decoded.value && typeof decoded.value === "object") {
          const nextInst = cursor.sessionInstanceId ?? 0;
          if (
            nextInst > 0 &&
            lastKnownConnectionInstanceId !== null &&
            nextInst > lastKnownConnectionInstanceId
          ) {
            // P1-1: Another window or reconnect switched libraries on the Main Process host!
            resetConnectionState({ keepConnected: true, preserveAppCursorKey: key });
          }
          if (nextInst > 0) {
            lastKnownConnectionInstanceId = nextInst;
          }
          targetStatus = decoded.value as DesktopTargetStatusWire;
          if (!connected && targetStatus.workspace_id) {
            connected = true;
            setHostStatusPatch({
              connected: true,
              workspaceId: targetStatus.workspace_id,
              nodeId: targetStatus.library_node_id ?? null,
            });
            if (visibleThumbnailRegistry.size > 0) {
              scheduleThumbnailViewportFlush(true);
            }
          }
          recomputeCapabilities();
          setHostStatusPatch({
            readOnlyCeiling: Boolean(hostPolicy?.readOnlyCeiling || targetStatus.read_only_ceiling),
          });
        }
        break;
      }
      case "workspace": {
        const nextWs = decoded.value as WorkspaceSnapshot;
        if (!connected && !nextWs.closed && nextWs.workspace_id.length > 0) {
          connected = true;
          setHostStatusPatch({ connected: true, workspaceId: nextWs.workspace_id });
          recomputeCapabilities();
          if (visibleThumbnailRegistry.size > 0) {
            scheduleThumbnailViewportFlush(true);
          }
        }
        workspaceHydrated = true;
        workspaceAdapter.setSnapshot(nextWs);
        reconcileWorkspacePaneSessions(nextWs);
        break;
      }
      case "connection": {
        connectionAdapter.setSnapshot(decoded.value as ConnectionSnapshot);
        recomputeCapabilities();
        break;
      }
      case "actionCenter": {
        actionCenterAdapter.setSnapshot(decoded.value as ActionCenterSnapshot);
        break;
      }
      case "activity": {
        activityAdapter.setSnapshot(decoded.value as ActivitySnapshot);
        break;
      }
      case "subscriptions": {
        subscriptionsAdapter.setSnapshot(decoded.value as SubscriptionOpsSnapshot);
        break;
      }
      case "routes": {
        routesAdapter.setSnapshot(decoded.value as RouteOpsSnapshot);
        break;
      }
      case "viewEditor": {
        viewEditorAdapter.setSnapshot((decoded.value as ViewEditorSnapshot | null) ?? null);
        break;
      }
      case "view": {
        openedViewSessions.add(handleId);
        getOrCreateViewAdapter(handleId).setSnapshot(decoded.value as ViewSessionSnapshot);
        break;
      }
      case "mediaStage": {
        openedMediaStages.add(handleId);
        getOrCreateMediaStageAdapter(handleId).setSnapshot(decoded.value as MediaStageSnapshot);
        break;
      }
      case "inspector": {
        if (handleId !== DEFAULT_HANDLE_ID) {
          openedInspectors.add(handleId);
        }
        getOrCreateInspectorAdapter(handleId).setSnapshot(decoded.value as InspectorSnapshot);
        break;
      }
      case "thumbnails": {
        break;
      }
    }
  }

  function clearPaneTrackingSets(): void {
    openedViewSessions.clear();
    openedMediaStages.clear();
    openedInspectors.clear();
    desiredViews.clear();
    desiredMediaStages.clear();
    desiredInspectors.clear();
    previouslyObservedWorkspaceViews.clear();
    previouslyObservedWorkspaceMediaStages.clear();
    previouslyObservedWorkspaceInspectors.clear();
    pendingViewOpens.clear();
    pendingMediaStageOpens.clear();
    pendingInspectorOpens.clear();
    pendingCoordinatorReconcile = null;
  }

  function resetConnectionState(
    opts: { readonly keepConnected?: boolean; readonly preserveAppCursorKey?: string } = {},
  ): void {
    connectionEpoch += 1;
    layoutRequestSeq += 1;
    lastAppliedLayoutSeq = 0;
    lastResolvedLayout = null;
    workspaceHydrated = false;
    lastSubmittedThumbSig = "";
    thumbEvictionRetries.clear();
    previousLoadedThumbKeys.clear();

    const preservedAppCursor = opts.preserveAppCursorKey ? cursors.get(opts.preserveAppCursorKey) : undefined;
    cursors.clear();
    recoveringRowKeys.clear();
    if (opts.preserveAppCursorKey && preservedAppCursor) cursors.set(opts.preserveAppCursorKey, preservedAppCursor);
    clearPaneTrackingSets();

    if (!opts.keepConnected) {
      connected = false;
      targetStatus = null;
      portableManagementAttached = false;
      coordinatorAttached = false;
      portableManagementUnbacked = false;
    }

    workspaceAdapter.setSnapshot(createInitialWorkspaceSnapshot());
    connectionAdapter.setSnapshot(createInitialConnectionSnapshot());
    actionCenterAdapter.setSnapshot(createInitialActionCenterSnapshot());
    activityAdapter.setSnapshot(createInitialActivitySnapshot());
    subscriptionsAdapter.setSnapshot(createInitialSubscriptionsSnapshot());
    routesAdapter.setSnapshot(createInitialRoutesSnapshot());
    viewEditorAdapter.setSnapshot(null);
    mediaStreamUrlsAdapter.setSnapshot({});
    thumbnailUrlsAdapter.setSnapshot({});
    for (const [sid, adapter] of viewAdapters.entries()) {
      adapter.setSnapshot(createInitialViewSnapshot(sid));
    }
    for (const [pid, adapter] of mediaStageAdapters.entries()) {
      adapter.setSnapshot(createInitialMediaStageSnapshot(pid));
    }
    for (const adapter of inspectorAdapters.values()) {
      adapter.setSnapshot(createInitialInspectorSnapshot());
    }

    if (!opts.keepConnected) {
      setHostStatusPatch({
        connected: false,
        mode: null,
        workspaceId: null,
        nodeId: null,
        portableManagementAttached: false,
        saveAsLedgerRestoreFailed: false,
      });
      recomputeCapabilities();
    }
  }

  function applyCapabilitiesResponse(caps: DesktopCapabilitiesResponse): void {
    const capsConnInst = caps.connectionInstanceId ?? null;
    if (
      capsConnInst !== null &&
      capsConnInst > 0 &&
      lastKnownConnectionInstanceId !== null &&
      capsConnInst > lastKnownConnectionInstanceId
    ) {
      resetConnectionState({ keepConnected: Boolean(caps.connected) });
    }
    if (capsConnInst !== null && capsConnInst > 0) {
      lastKnownConnectionInstanceId = capsConnInst;
    }

    const wasConnected = connected;
    connected = Boolean(caps.connected);
    hostPolicy = caps.hostPolicy;
    targetStatus = caps.capabilities;
    portableManagementAttached = Boolean(caps.portableManagementAttached);
    coordinatorAttached = Boolean(caps.coordinatorAttached);
    portableManagementUnbacked = Boolean(caps.portableManagementUnbacked);

    for (const sid of caps.openPanes?.views ?? []) {
      openedViewSessions.add(sid);
    }
    for (const pid of caps.openPanes?.mediaStages ?? []) {
      openedMediaStages.add(pid);
    }
    for (const pid of caps.openPanes?.inspectors ?? []) {
      openedInspectors.add(pid);
    }

    setHostStatusPatch({
      connected,
      mode: caps.connection?.mode ?? null,
      workspaceId: caps.connection?.workspaceId ?? null,
      nodeId: caps.connection?.nodeId ?? null,
      readOnlyCeiling: Boolean(caps.hostPolicy?.readOnlyCeiling || caps.connection?.readOnlyCeiling),
      portableManagementAttached,
      saveAsLedgerRestoreFailed: Boolean(caps.saveAsLedgerRestoreFailed),
    });
    recomputeCapabilities();
    // P1-2: ONLY reconcile if a live workspace snapshot has ALREADY hydrated!
    if (connected && workspaceHydrated) {
      reconcileWorkspacePaneSessions(workspaceAdapter.getSnapshot());
    }
    if (!wasConnected && connected && visibleThumbnailRegistry.size > 0) {
      scheduleThumbnailViewportFlush(true);
    }
  }

  function resetAllStoresToDisconnected(): void {
    lastKnownConnectionInstanceId = null;
    resetConnectionState({ keepConnected: false });
  }

  async function pullAllOpenSnapshots(caps: DesktopCapabilitiesResponse): Promise<void> {
    const singletonDomains: readonly DesktopUiDomain[] = [
      "app",
      "workspace",
      "connection",
      "actionCenter",
      "activity",
      "subscriptions",
      "routes",
      "viewEditor",
      "thumbnails",
      "inspector",
    ];
    const requests: Array<Promise<DesktopSnapshotCursor | null>> = singletonDomains.map((domain) =>
      bridge.getSnapshot(domain, DEFAULT_HANDLE_ID).catch(() => null),
    );
    for (const sid of caps.openPanes?.views ?? []) {
      requests.push(bridge.getSnapshot("view", sid).catch(() => null));
    }
    for (const pid of caps.openPanes?.mediaStages ?? []) {
      requests.push(bridge.getSnapshot("mediaStage", pid).catch(() => null));
    }
    for (const pid of caps.openPanes?.inspectors ?? []) {
      requests.push(bridge.getSnapshot("inspector", pid).catch(() => null));
    }

    const results = await Promise.all(requests);
    if (disposed) return;
    for (const cursor of results) {
      if (cursor) {
        applySnapshotCursor(cursor);
      }
    }
  }

  const unsubscribeBatch = bridge.onSnapshotBatch((batch: DesktopSnapshotBatch) => {
    if (disposed || !batch || !Array.isArray(batch.updates)) return;
    for (const cursor of batch.updates) {
      applySnapshotCursor(cursor);
    }
  });

  const unsubscribeHostError = bridge.onHostError((error: DesktopHostError) => {
    if (disposed) return;
    setHostStatusPatch({ lastError: error });
  });

  async function hydrate(): Promise<void> {
    if (disposed) return;
    try {
      const caps = await bridge.getCapabilities();
      if (disposed) return;
      applyCapabilitiesResponse(caps);
      if (caps.connected) {
        await pullAllOpenSnapshots(caps);
      }
    } catch (error: unknown) {
      if (!disposed) {
        setHostStatusPatch({ lastError: toHostError(error, "HYDRATE_ERROR") });
      }
    }
  }

  async function connect(config: DesktopConnectConfig): Promise<void> {
    if (disposed) {
      throw new Error("ElectronTroveHostClient has been disposed");
    }
    // P1-1: Completely reset previous library's sessions, cursors, and dynamic pane stores
    // BEFORE connecting so a new library reusing `vs-N` IDs opens fresh and never shows stale data!
    resetConnectionState({ keepConnected: false });
    setHostStatusPatch({ busy: true, lastError: null });
    try {
      await bridge.connect(config);
      if (disposed) return;
      const caps = await bridge.getCapabilities();
      if (disposed) return;
      applyCapabilitiesResponse(caps);
      await pullAllOpenSnapshots(caps);
      if (!disposed && visibleThumbnailRegistry.size > 0) {
        scheduleThumbnailViewportFlush(true);
      }
    } catch (error: unknown) {
      if (!disposed) {
        setHostStatusPatch({ lastError: toHostError(error, "CONNECT_ERROR") });
      }
      throw error;
    } finally {
      if (!disposed) {
        setHostStatusPatch({ busy: false });
      }
    }
  }

  async function disconnect(): Promise<void> {
    if (disposed) return;
    setHostStatusPatch({ busy: true });
    try {
      await bridge.disconnect();
      if (!disposed) {
        resetAllStoresToDisconnected();
      }
    } catch (error: unknown) {
      if (!disposed) {
        setHostStatusPatch({ lastError: toHostError(error, "DISCONNECT_ERROR") });
      }
      throw error;
    } finally {
      if (!disposed) {
        setHostStatusPatch({ busy: false });
      }
    }
  }

  async function dispatchDomain(
    domain: DesktopUiDomain,
    intent: unknown,
    handleId?: string,
  ): Promise<void> {
    if (disposed) return;
    const cursor = await bridge.dispatch({
      domain,
      ...(handleId !== undefined ? { handleId } : {}),
      intent,
    });
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  async function computeWorkspaceLayout(
    bounds: LayoutRect,
    chrome?: Partial<LayoutChrome>,
  ): Promise<ComputedLayout> {
    const seq = ++layoutRequestSeq;
    if (disposed) {
      return (
        lastResolvedLayout ??
        buildFallbackComputedLayout(workspaceAdapter.getSnapshot(), bounds, chrome)
      );
    }
    if (!connected) {
      const fallback = buildFallbackComputedLayout(workspaceAdapter.getSnapshot(), bounds, chrome);
      if (seq >= lastAppliedLayoutSeq) {
        lastAppliedLayoutSeq = seq;
        lastResolvedLayout = fallback;
      }
      return fallback;
    }

    const resolved = await bridge.computeWorkspaceLayout({
      bounds,
      ...(chrome !== undefined ? { chrome } : {}),
    });
    // Race cancellation: ignore stale older layout resolutions if a newer request already settled!
    if (disposed || seq < lastAppliedLayoutSeq || seq < layoutRequestSeq) {
      return lastResolvedLayout ?? resolved;
    }
    lastAppliedLayoutSeq = seq;
    lastResolvedLayout = resolved;
    return resolved;
  }

  async function openView(
    sessionId: string,
    viewId: string,
    context?: ViewOpenContext,
  ): Promise<void> {
    if (disposed) return;
    if (coordinatorAttached) {
      desiredViews.add(sessionId);
      openedViewSessions.add(sessionId);
      await triggerCoordinatorReconcile();
      if (disposed) return;
      const cursor = await bridge.getSnapshot("view", sessionId).catch(() => null);
      if (cursor && !disposed) {
        applySnapshotCursor(cursor);
      }
      return;
    }
    await runTrackedViewOpen(
      sessionId,
      () =>
        bridge.openPaneSession({
          domain: "view",
          paneId: sessionId,
          viewId,
          contextJson: context !== undefined ? JSON.stringify(context) : null,
        }),
      true,
    );
  }

  async function openBatchView(
    sessionId: string,
    batchContext: BatchViewOpenContext,
  ): Promise<void> {
    if (disposed) return;
    await runTrackedViewOpen(
      sessionId,
      () => bridge.openBatchView({ paneId: sessionId, batchContext }),
      true,
    );
  }

  async function dispatchView(sessionId: string, intent: ViewIntent): Promise<void> {
    if (disposed) return;
    if (coordinatorAttached) {
      if (pendingCoordinatorReconcile) {
        await pendingCoordinatorReconcile;
      }
      if (disposed || !connected) return;
      openedViewSessions.add(sessionId);
      await dispatchDomain("view", intent, sessionId);
      return;
    }
    let inflight = pendingViewOpens.get(sessionId);
    if (!inflight && !openedViewSessions.has(sessionId) && connected) {
      const wsPane = findViewPaneSpecInWorkspace(sessionId);
      if (wsPane) {
        inflight = ensureViewSessionOpen(sessionId, wsPane.viewId, wsPane.contextJson);
      }
    }
    if (inflight) {
      await inflight;
    }
    if (disposed || !openedViewSessions.has(sessionId)) return;
    await dispatchDomain("view", intent, sessionId);
  }

  async function setViewportAnchor(sessionId: string, anchor: ViewportAnchorState): Promise<void> {
    if (disposed) return;
    if (coordinatorAttached) {
      if (pendingCoordinatorReconcile) {
        await pendingCoordinatorReconcile;
      }
      if (disposed || !connected) return;
      openedViewSessions.add(sessionId);
    } else {
      const inflight = pendingViewOpens.get(sessionId);
      if (inflight) {
        await inflight;
      }
      if (disposed || !openedViewSessions.has(sessionId)) return;
    }
    const cursor = await bridge.setViewportAnchor({
      paneId: sessionId,
      firstVisibleRowId: anchor.first_visible_row_id,
      visibleRowIds: anchor.visible_row_ids ?? [anchor.first_visible_row_id],
      pixelOffset: anchor.pixel_offset,
    });
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  async function reloadViewDefinition(sessionId: string, viewId: string): Promise<void> {
    if (disposed) return;
    const inflight = pendingViewOpens.get(sessionId);
    if (inflight) {
      await inflight;
    }
    const cursor = await bridge.reloadViewDefinition({ paneId: sessionId, viewId });
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  async function dispatchViewRowAction(
    sessionId: string,
    rowId: string,
    actionKey: string,
    payloadJson?: string,
    target?: RowActionTarget,
  ): Promise<void> {
    if (disposed) return;
    const inflight = pendingViewOpens.get(sessionId);
    if (inflight) {
      await inflight;
    }
    const presentedTarget: DesktopUiRowActionTarget | undefined = (() => {
      if (target) {
        return {
          rowId: target.row_id,
          itemId: target.item_id ?? null,
          workId: target.work_id ?? null,
          bindingJson: target.binding_json ?? null,
        };
      }
      const adapter = viewAdapters.get(sessionId);
      const row = adapter
        ? findRowInViewSnapshot(adapter.getSnapshot(), (r) => r.row_id === rowId)
        : null;
      if (!row) return undefined;
      return {
        rowId: row.row_id,
        itemId: row.item_id ?? null,
        workId: row.work_id ?? null,
        bindingJson: row.binding ? JSON.stringify(row.binding) : null,
      };
    })();
    const cursor = await bridge.dispatchViewRowAction({
      paneId: sessionId,
      rowId,
      actionKey,
      commandId: generateUuidV7(),
      ...(payloadJson !== undefined ? { payloadJson } : {}),
      ...(presentedTarget !== undefined ? { target: presentedTarget } : {}),
    });
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  async function dispatchInspector(paneId: string, intent: InspectorIntent): Promise<void> {
    if (disposed) return;
    if (coordinatorAttached && pendingCoordinatorReconcile) {
      await pendingCoordinatorReconcile;
    }
    const inflight = pendingInspectorOpens.get(paneId);
    if (inflight) {
      await inflight;
    }
    if (disposed) return;
    openedInspectors.add(paneId);
    await dispatchDomain("inspector", intent, paneId);
  }

  async function dispatchActionCenter(intent: ActionIntent): Promise<void> {
    await dispatchDomain("actionCenter", intent);
  }

  /**
   * Sink 3: Delegate authoritative Work rating OCC lookup directly to Rust
   * `TroveUiCoordinatorHandle.resolve_work_rating_context_json` via Main Process IPC.
   */
  async function lookupWorkRatingContext(workId: string): Promise<WorkRatingContext | null> {
    if (!connected || disposed) return null;
    const remote = await bridge.lookupWorkRatingContext({ workId });
    if (remote && hasNonEmptyVersion(remote.expected_version)) {
      return {
        ...remote,
        work_id: workId,
        expected_version: normalizeItemVersion(remote.expected_version),
      };
    }
    return null;
  }

  async function openMediaFromView(
    tabId: string,
    viewPaneId: string,
    target: MediaOpenTarget,
  ): Promise<string | null> {
    if (!connected || disposed || typeof bridge.openMediaFromView !== "function") return null;
    const mediaPaneId = await bridge.openMediaFromView({ tabId, viewPaneId, target });
    if (mediaPaneId && !disposed) {
      openedMediaStages.add(mediaPaneId);
    }
    return mediaPaneId;
  }

  async function reportPaneThumbnailRange(
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad = 8,
    derivationKind: ThumbnailDerivationKind = "image_preview",
    pixelTier: ThumbnailPixelTier = "small",
  ): Promise<void> {
    if (
      !coordinatorAttached ||
      !connected ||
      disposed ||
      typeof bridge.reportPaneThumbnailRange !== "function"
    ) {
      return;
    }
    await bridge.reportPaneThumbnailRange({
      paneId,
      visibleStart,
      visibleEnd,
      prefetchPad,
      derivationKind,
      pixelTier,
    });
  }

  async function loadListColumnPreferences(
    viewKey: string,
  ): Promise<ListColumnPreferences | null> {
    if (!connected || disposed || typeof bridge.loadListColumnPreferences !== "function") {
      return null;
    }
    return bridge.loadListColumnPreferences({ viewKey });
  }

  async function saveListColumnPreferences(
    viewKey: string,
    prefs: ListColumnPreferences,
  ): Promise<void> {
    if (!connected || disposed || typeof bridge.saveListColumnPreferences !== "function") return;
    await bridge.saveListColumnPreferences({ viewKey, prefs });
  }

  async function dispatchMediaStage(paneId: string, intent: MediaStageIntent): Promise<void> {
    if (disposed) return;
    if (coordinatorAttached) {
      if (pendingCoordinatorReconcile) {
        await pendingCoordinatorReconcile;
      }
      if (disposed || !connected) return;
      openedMediaStages.add(paneId);
      await dispatchDomain("mediaStage", intent, paneId);
      return;
    }
    let inflight = pendingMediaStageOpens.get(paneId);
    if (!inflight && !openedMediaStages.has(paneId) && connected) {
      const tabId = findTabIdForPane(paneId);
      if (tabId) {
        const ws = workspaceAdapter.getSnapshot();
        inflight = ensureMediaStageSessionOpen(
          paneId,
          tabId,
          ws.active_audio_pane_id === paneId,
        );
      }
    }
    if (inflight) {
      await inflight;
    }
    if (disposed) return;
    await dispatchDomain("mediaStage", intent, paneId);
  }

  async function openMediaSequenceFromView(
    paneId: string,
    sessionId: string,
    rowId: string,
    memberIndex?: number | null,
  ): Promise<void> {
    if (disposed) return;
    const inflightView = pendingViewOpens.get(sessionId);
    if (inflightView) {
      await inflightView;
    }
    const inflightStage = pendingMediaStageOpens.get(paneId);
    if (inflightStage) {
      await inflightStage;
    }
    const cursor = await bridge.openMediaSequenceFromView({
      paneId,
      viewPaneId: sessionId,
      anchorRowId: rowId,
      anchorMemberIndex: memberIndex ?? null,
      tabId: findTabIdForPane(paneId),
    });
    if (cursor && !disposed) {
      openedMediaStages.add(paneId);
      applySnapshotCursor(cursor);
    }
  }

  async function openViewEditor(existingViewId?: string | null): Promise<void> {
    if (disposed) return;
    const cursor = await bridge.openViewEditor({
      existingViewId: existingViewId ?? null,
    });
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  async function dispatchViewEditor(intent: ViewEditorIntent): Promise<void> {
    await dispatchDomain("viewEditor", intent);
  }

  async function reconcilePendingSaveAs(): Promise<void> {
    if (disposed) return;
    const cursor = await bridge.reconcilePendingSaveAs();
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  async function closeViewEditor(): Promise<void> {
    if (disposed) return;
    await bridge.closeViewEditor();
    if (!disposed) {
      cursors.delete(makeCursorKey("viewEditor", DEFAULT_HANDLE_ID));
      viewEditorAdapter.setSnapshot(null);
    }
  }

  async function dispatchActivity(intent: ActivityIntent): Promise<void> {
    await dispatchDomain("activity", intent);
  }

  async function dispatchSubscriptions(intent: SubscriptionOpsIntent): Promise<void> {
    await dispatchDomain("subscriptions", intent);
  }

  async function dispatchRoutes(intent: RouteOpsIntent): Promise<void> {
    await dispatchDomain("routes", intent);
  }

  async function requestThumbnail(
    viewportId: string,
    visible: readonly DesktopThumbnailRequestItem[],
    prefetch: readonly DesktopThumbnailRequestItem[] = [],
  ): Promise<void> {
    if (disposed || !connected) return;
    thumbnailViewportGen += 1;
    const cursor = await bridge.requestThumbnail({
      viewportId,
      generation: thumbnailViewportGen,
      visible,
      prefetch,
    });
    if (cursor && !disposed) {
      applySnapshotCursor(cursor);
    }
  }

  function getMediaStreamDescriptor(paneId: string): DesktopMediaStreamDescriptor | null {
    return mediaStreamUrlsAdapter.getSnapshot()[paneId] ?? null;
  }

  function getThumbnailUrl(
    fileHash: string,
    derivationKind: DesktopThumbnailDerivationKind = "image_preview",
    pixelTier: DesktopThumbnailPixelTier = "small",
  ): string | null {
    const key = `${fileHash}:${derivationKind}:${pixelTier}`;
    return thumbnailUrlsAdapter.getSnapshot()[key] ?? null;
  }

  function clearError(): void {
    setHostStatusPatch({ lastError: null });
  }

  function dispose(): void {
    if (disposed) return;
    disposed = true;
    connectionEpoch += 1;
    layoutRequestSeq += 1;
    unsubscribeBatch();
    unsubscribeHostError();
    cursors.clear();
    clearPaneTrackingSets();
    visibleThumbnailRegistry.clear();
    thumbEvictionRetries.clear();
    previousLoadedThumbKeys.clear();
    setHostStatusPatch({ disposed: true, busy: false });
  }

  if (options.autoHydrate) {
    void hydrate();
  }

  return {
    hostKind: "electron",
    get capabilities() {
      return capabilitiesAdapter.getSnapshot();
    },
    capabilitiesStore: capabilitiesAdapter,
    hostStatusStore: hostStatusAdapter,
    mediaStreamUrlsStore: mediaStreamUrlsAdapter,
    thumbnailUrlsStore: thumbnailUrlsAdapter,
    workspaceStore: workspaceAdapter,
    connectionStore: connectionAdapter,
    actionCenterStore: actionCenterAdapter,
    activityStore: activityAdapter,
    subscriptionsStore: subscriptionsAdapter,
    routesStore: routesAdapter,
    viewEditorStore: viewEditorAdapter,
    getViewStore: (sessionId) => getOrCreateViewAdapter(sessionId),
    getMediaStageStore: (paneId) => getOrCreateMediaStageAdapter(paneId),
    getInspectorStore: (paneId) => getOrCreateInspectorAdapter(paneId),
    getMediaStreamDescriptor,
    getThumbnailUrl,
    requestThumbnail,
    registerVisibleThumbnail,
    connect,
    disconnect,
    hydrate,
    clearError,
    dispose,
    dispatchWorkspace: (intent: WorkspaceIntent) => dispatchDomain("workspace", intent),
    computeWorkspaceLayout,
    openView,
    openBatchView,
    dispatchView,
    setViewportAnchor,
    reloadViewDefinition,
    dispatchViewRowAction,
    dispatchInspector,
    dispatchActionCenter,
    lookupWorkRatingContext,
    dispatchMediaStage,
    openMediaFromView,
    openMediaSequenceFromView,
    reportPaneThumbnailRange,
    loadListColumnPreferences,
    saveListColumnPreferences,
    openViewEditor,
    dispatchViewEditor,
    reconcilePendingSaveAs,
    closeViewEditor,
    dispatchActivity,
    dispatchSubscriptions,
    dispatchRoutes,
  };
}
