/**
 * Explicit Web runtime capability gating matrix distinguishing:
 *   1. OPFS Local Mode (Dedicated Web Worker with OPFS SQLite),
 *   2. HTTPS Remote Paired Mode (`open_peer` / `open_loopback`), and
 *   3. Disconnected / Unauthorized states (immediately disabling writes, playback,
 *      and search while clearing revoked snapshots).
 */

import { connectionPhaseToStatus, syncCommitStateToStatus } from "@trove/components";
import type { ConnectionSyncStatus } from "@trove/components";
import { addU64String } from "@trove/panels";
import type {
  ActivitySnapshot,
  ActivityUnavailableReasonCode,
  AvailableAction,
  Capabilities,
  ConnectionPhase,
  ConnectionSnapshot,
  InspectorSnapshot,
  MediaStageSnapshot,
  RouteOpsSnapshot,
  SubscriptionOpsSnapshot,
  TroveHostCapabilities,
  UiError,
  ViewEditorSnapshot,
  ViewSessionSnapshot,
  WorkspaceSnapshot,
} from "@trove/panels";

export type WebRuntimeMode = "opfs_local" | "https_remote" | "disconnected";

export const WEB_CAPABILITY_REASONS = {
  OPFS_MOUNT_PUBLISH: "Finder/FSKit mounts require the local desktop daemon",
  OPFS_LOCAL_MANAGEMENT: "Local daemon management is unavailable in Web OPFS mode",
  OPFS_REMOTE_MANAGEMENT: "Remote management requires an authenticated HTTPS peer connection",
  OPFS_ACTIVITY_UNAVAILABLE:
    "Live job activity is unavailable in OPFS Local mode — connect to a management-authorized HTTPS peer",
  OPFS_SEARCH_PREPARING: "OPFS search index is still preparing",
  OPFS_UNAVAILABLE: "Origin Private File System (OPFS) is unavailable in this browser context",
  OPFS_BINDING_UNAVAILABLE: "OPFS local library requires the production WASM OPFS binding",

  REMOTE_MOUNT_PUBLISH: "Mount publication requires local daemon authority",
  REMOTE_LOCAL_MANAGEMENT: "Local daemon management is unavailable in HTTPS remote mode",
  REMOTE_READONLY_WRITE: "Offline local-only write disabled on read-only remote connection",
  REMOTE_READONLY_ACTIVITY:
    "Read-only HTTPS remote without management authorization — live job activity and controls are disabled",
  REMOTE_OFFLINE_LOCAL_WRITE: "Offline local-only OPFS writes require Web OPFS Local mode",
  REMOTE_MANAGEMENT_UNAUTHORIZED:
    "Remote management requires explicit authenticated management capability",
  REMOTE_MANAGEMENT_TOKEN_REQUIRED:
    "Remote management mutations require an explicit separate management token over HTTPS or loopback",
  REMOTE_MANAGEMENT_INSECURE_ENDPOINT:
    "Remote management endpoint must use HTTPS or loopback HTTP without embedded credentials",
  REMOTE_MEDIA_UNAVAILABLE: "Remote media channel is unavailable on this HTTPS connection",
  REMOTE_SEARCH_NOT_READY: "Remote search index is not ready yet",

  PLAYBACK_BRIDGE_UNAVAILABLE:
    "Direct workspace playback bridge is unavailable in this mode; open in Media Stage",
  ACTIVITY_UNAVAILABLE:
    "Management activity requires a paired or local management connection",

  OFFLINE_WRITE: "Offline: connect to a library before rating or editing",
  OFFLINE_SEARCH: "Offline: search requires an active library connection",
  OFFLINE_PLAYBACK: "Offline: media playback requires an active library connection",
  OFFLINE_JOBS: "Job controls are unavailable while offline",

  UNAUTHORIZED_WRITE: "Unauthorized: credentials revoked — rating and view edits disabled",
  UNAUTHORIZED_SEARCH: "Unauthorized: credentials revoked — search disabled",
  UNAUTHORIZED_PLAYBACK: "Unauthorized: credentials revoked — media playback disabled",
  UNAUTHORIZED_JOBS: "Unauthorized: job controls disabled after credential revocation",
} as const;

export interface CapabilityDecision {
  readonly allowed: boolean;
  readonly reason: string | null;
}

export interface WebCapabilityContext {
  readonly mode: WebRuntimeMode;
  readonly connection: ConnectionSnapshot;
  /** True when OPFS local mode has a paired remote peer (local writes surface as PendingSync). */
  readonly hasPairedRemote?: boolean;
  /** True when an HTTPS remote connection permits writes (false => read-only remote). */
  readonly remoteWritable?: boolean;
  /** True when an HTTPS remote connection explicitly carries authenticated management capability. */
  readonly remoteManagementAuthorized?: boolean;
  /** True when browser OPFS storage and production WASM OPFS binding are available (defaults to true). */
  readonly opfsSupported?: boolean;
  /** Explicit capability reason when OPFS local mode is unavailable. */
  readonly opfsUnavailableReason?: string | null;
  /** Whether a live management activity backend is attached in the current runtime session. */
  readonly activityBackendAvailable?: boolean;
  /** Whether a live worker-to-main-thread playback bridge is available in the current runtime mode. */
  readonly hasPlaybackBridge?: boolean;
}

export interface WebCapabilityMatrix {
  readonly mode: WebRuntimeMode;
  readonly modeLabel: string;
  readonly statusBadge: ConnectionSyncStatus;
  readonly syncWriteStatus: ConnectionSyncStatus | null;
  readonly capabilities: Capabilities;
  readonly canWrite: boolean;
  readonly activityAvailable: boolean;

  readonly opfsOpen: CapabilityDecision;
  readonly localLibrary: CapabilityDecision;
  readonly remoteMedia: CapabilityDecision;
  readonly search: CapabilityDecision;
  readonly playback: CapabilityDecision;
  readonly rateWork: CapabilityDecision;
  readonly editView: CapabilityDecision;
  readonly publishMounts: CapabilityDecision;
  readonly localManagement: CapabilityDecision;
  readonly remoteManagement: CapabilityDecision;
  readonly activity: CapabilityDecision;
  readonly jobControls: CapabilityDecision;
  readonly offlineLocalWrite: CapabilityDecision;
}

function allow(): CapabilityDecision {
  return { allowed: true, reason: null };
}

function deny(reason: string): CapabilityDecision {
  return { allowed: false, reason };
}

function isAuthoritativeCommitRecord(
  commit: ConnectionSnapshot["sync_commits"][string],
): boolean {
  if (commit.state.state === "remote_confirmed") {
    return (
      typeof commit.state.confirmed_watermark === "string" &&
      commit.state.confirmed_watermark.trim().length > 0
    );
  }
  return true;
}

/**
 * Strip any non-authoritative `remote_confirmed` commit records that lack a
 * non-empty remote confirmation watermark so UI badges never fabricate
 * `RemoteConfirmed`.
 */
export function sanitizeConnectionSyncCommits(
  connection: ConnectionSnapshot,
): ConnectionSnapshot {
  const entries = Object.entries(connection.sync_commits);
  if (entries.length === 0) return connection;

  let changed = false;
  const filtered: Record<string, ConnectionSnapshot["sync_commits"][string]> = {};
  for (const [id, commit] of entries) {
    if (isAuthoritativeCommitRecord(commit)) {
      filtered[id] = commit;
    } else {
      changed = true;
    }
  }
  if (!changed) return connection;
  return {
    ...connection,
    sync_commits: filtered,
  };
}

function resolveLatestCommitStatus(connection: ConnectionSnapshot): ConnectionSyncStatus | null {
  const commits = Object.values(connection.sync_commits).filter(isAuthoritativeCommitRecord);
  if (commits.length === 0) return null;
  commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
  const newest = commits[0];
  return newest ? syncCommitStateToStatus(newest.state.state) : null;
}

/**
 * Resolve the exact Web host capability matrix from the current runtime mode
 * and Rust `ConnectionSnapshot`.
 */
export function resolveWebCapabilities(ctx: WebCapabilityContext): WebCapabilityMatrix {
  const { connection, mode } = ctx;
  const isUnauthorized = connection.phase === "unauthorized";
  const isConnected = !connection.closed && connection.phase === "connected" && mode !== "disconnected";
  const opfsSupported = ctx.opfsSupported ?? true;
  const opfsReason = ctx.opfsUnavailableReason ?? WEB_CAPABILITY_REASONS.OPFS_UNAVAILABLE;
  const opfsOpen = opfsSupported ? allow() : deny(opfsReason);

  if (!isConnected) {
    const statusBadge: ConnectionSyncStatus = isUnauthorized
      ? "Unauthorized"
      : connection.closed || mode === "disconnected" || connection.phase === "offline"
        ? "Offline"
        : connectionPhaseToStatus(connection.phase);

    const writeReason = isUnauthorized
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE
      : WEB_CAPABILITY_REASONS.OFFLINE_WRITE;
    const searchReason = isUnauthorized
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_SEARCH
      : WEB_CAPABILITY_REASONS.OFFLINE_SEARCH;
    const playbackReason = isUnauthorized
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_PLAYBACK
      : WEB_CAPABILITY_REASONS.OFFLINE_PLAYBACK;
    const jobReason = isUnauthorized
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_JOBS
      : WEB_CAPABILITY_REASONS.OFFLINE_JOBS;
    const activityReason = isUnauthorized
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_JOBS
      : WEB_CAPABILITY_REASONS.OFFLINE_JOBS;

    return {
      mode: "disconnected",
      modeLabel: isUnauthorized ? "Unauthorized" : "Disconnected",
      statusBadge,
      syncWriteStatus: null,
      capabilities: {
        local_library: false,
        local_management: false,
        remote_media: false,
        remote_management: false,
        search_ready: false,
      },
      canWrite: false,
      activityAvailable: false,
      opfsOpen,
      localLibrary: deny(searchReason),
      remoteMedia: deny(playbackReason),
      search: deny(searchReason),
      playback: deny(playbackReason),
      rateWork: deny(writeReason),
      editView: deny(writeReason),
      publishMounts: deny(WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH),
      localManagement: deny(WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT),
      remoteManagement: deny(
        isUnauthorized
          ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_JOBS
          : WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT,
      ),
      activity: deny(activityReason),
      jobControls: deny(jobReason),
      offlineLocalWrite: deny(writeReason),
    };
  }

  if (mode === "opfs_local") {
    const localReady = opfsSupported && connection.capabilities.local_library;
    const searchReady = localReady && connection.capabilities.search_ready;
    const pairedRemote = Boolean(ctx.hasPairedRemote);
    const remoteMediaAllowed = pairedRemote && connection.capabilities.remote_media;
    // Never fabricate LocalSaved or PendingSync without an authoritative sync_commits entry.
    const latestCommit = resolveLatestCommitStatus(connection);
    const hasPlaybackBridge = ctx.hasPlaybackBridge ?? true;
    const activityAvailable = Boolean(ctx.activityBackendAvailable);

    return {
      mode: "opfs_local",
      modeLabel: pairedRemote ? "OPFS Local (Worker · Paired)" : "OPFS Local (Worker)",
      statusBadge: "Connected",
      syncWriteStatus: latestCommit,
      capabilities: {
        local_library: localReady,
        local_management: false,
        remote_media: remoteMediaAllowed,
        remote_management: false,
        search_ready: searchReady,
      },
      canWrite: localReady,
      activityAvailable,
      opfsOpen,
      localLibrary: localReady ? allow() : deny(opfsReason),
      remoteMedia: remoteMediaAllowed
        ? allow()
        : deny("Remote media streaming requires a paired HTTPS remote peer"),
      search: searchReady
        ? allow()
        : deny(localReady ? WEB_CAPABILITY_REASONS.OPFS_SEARCH_PREPARING : opfsReason),
      playback: !localReady
        ? deny(opfsReason)
        : hasPlaybackBridge
          ? allow()
          : deny(WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE),
      rateWork: localReady ? allow() : deny(opfsReason),
      editView: localReady ? allow() : deny(opfsReason),
      publishMounts: deny(WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH),
      localManagement: deny(WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT),
      remoteManagement: deny(WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT),
      activity: activityAvailable
        ? allow()
        : deny(WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE),
      jobControls: deny(WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT),
      offlineLocalWrite: localReady ? allow() : deny(opfsReason),
    };
  }

  // HTTPS Remote Paired Mode (`open_peer` / `open_loopback`)
  const remoteWritable = ctx.remoteWritable ?? true;
  const remoteMediaReady = connection.capabilities.remote_media;
  const remoteManagementReady = Boolean(
    (ctx.remoteManagementAuthorized ?? false) && connection.capabilities.remote_management,
  );
  const searchReady = connection.capabilities.search_ready;
  // Never fabricate RemoteConfirmed from connection mode without an authoritative commit record.
  const latestCommit = resolveLatestCommitStatus(connection);
  const hasPlaybackBridge = ctx.hasPlaybackBridge ?? true;
  const activityAvailable =
    ctx.activityBackendAvailable !== undefined
      ? Boolean(ctx.activityBackendAvailable)
      : remoteManagementReady;

  const unavailableActivityReason =
    !remoteWritable && !remoteManagementReady
      ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_ACTIVITY
      : WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;

  return {
    mode: "https_remote",
    modeLabel: remoteWritable ? "HTTPS Remote" : "HTTPS Remote (Read-Only)",
    statusBadge: "Connected",
    syncWriteStatus: latestCommit,
    capabilities: {
      local_library: false,
      local_management: false,
      remote_media: remoteMediaReady,
      remote_management: remoteManagementReady,
      search_ready: searchReady,
    },
    canWrite: remoteWritable,
    activityAvailable,
    opfsOpen,
    localLibrary: deny("OPFS local SQLite library is inactive in HTTPS remote mode"),
    remoteMedia: remoteMediaReady
      ? allow()
      : deny(WEB_CAPABILITY_REASONS.REMOTE_MEDIA_UNAVAILABLE),
    search: searchReady ? allow() : deny(WEB_CAPABILITY_REASONS.REMOTE_SEARCH_NOT_READY),
    playback: !remoteMediaReady
      ? deny(WEB_CAPABILITY_REASONS.REMOTE_MEDIA_UNAVAILABLE)
      : hasPlaybackBridge
        ? allow()
        : deny(WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE),
    rateWork: remoteWritable
      ? allow()
      : deny(WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE),
    editView: remoteWritable
      ? allow()
      : deny(WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE),
    publishMounts: deny(WEB_CAPABILITY_REASONS.REMOTE_MOUNT_PUBLISH),
    localManagement: deny(WEB_CAPABILITY_REASONS.REMOTE_LOCAL_MANAGEMENT),
    remoteManagement: remoteManagementReady
      ? allow()
      : deny(WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED),
    activity: activityAvailable ? allow() : deny(unavailableActivityReason),
    jobControls:
      activityAvailable && remoteManagementReady && remoteWritable
        ? allow()
        : deny(
            !remoteWritable
              ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE
              : remoteManagementReady
                ? WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE
                : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
          ),
    offlineLocalWrite: deny(
      remoteWritable
        ? WEB_CAPABILITY_REASONS.REMOTE_OFFLINE_LOCAL_WRITE
        : WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE,
    ),
  };
}

/**
 * Build explicit Web capability toolbar actions surfaced in `ActionBarPanel`
 * so disabled host-only features display exact human-readable reasons.
 */
export function buildWebToolbarActions(matrix: WebCapabilityMatrix): readonly AvailableAction[] {
  return [
    {
      key: "mount.publish",
      scope: "view",
      enabled: matrix.publishMounts.allowed,
      disabled_reason: matrix.publishMounts.reason,
    },
    {
      key: "daemon.manage",
      scope: "view",
      enabled: matrix.localManagement.allowed,
      disabled_reason: matrix.localManagement.reason,
    },
    {
      key: "remote.manage",
      scope: "view",
      enabled: matrix.remoteManagement.allowed,
      disabled_reason: matrix.remoteManagement.reason,
    },
  ];
}

/**
 * Enforce Web host capability ceilings on a `ViewEditorSnapshot` before
 * rendering in `ViewEditorPanel` (mount publication is never permitted in Web).
 */
export function applyWebEditorCapabilityGating(
  snapshot: ViewEditorSnapshot,
  matrix: WebCapabilityMatrix,
): ViewEditorSnapshot {
  return {
    ...snapshot,
    permissions: {
      ...snapshot.permissions,
      can_write_views: snapshot.permissions.can_write_views && matrix.editView.allowed,
      can_publish_mounts: snapshot.permissions.can_publish_mounts && matrix.publishMounts.allowed,
    },
  };
}

/**
 * Enforce Web host capability ceilings on a `ViewSessionSnapshot` so search,
 * rating, and view-edit controls reflect disconnection, revocation, or read-only mode.
 */
export function applyWebViewCapabilityGating(
  snapshot: ViewSessionSnapshot,
  matrix: WebCapabilityMatrix,
): ViewSessionSnapshot {
  const canSearch = snapshot.capabilities.can_search && matrix.search.allowed;
  const canRate = snapshot.capabilities.can_rate && matrix.rateWork.allowed;
  const canEditView = snapshot.capabilities.can_edit_view && matrix.editView.allowed;
  const canRerandomize = snapshot.capabilities.can_rerandomize && matrix.editView.allowed;

  if (
    canSearch === snapshot.capabilities.can_search &&
    canRate === snapshot.capabilities.can_rate &&
    canEditView === snapshot.capabilities.can_edit_view &&
    canRerandomize === snapshot.capabilities.can_rerandomize
  ) {
    return snapshot;
  }

  return {
    ...snapshot,
    capabilities: {
      ...snapshot.capabilities,
      can_search: canSearch,
      can_rate: canRate,
      can_edit_view: canEditView,
      can_rerandomize: canRerandomize,
    },
  };
}

/**
 * Create a clean disconnected or unauthorized `ConnectionSnapshot`.
 */
export function createRevokedConnectionSnapshot(
  prev: ConnectionSnapshot,
  phase: Extract<ConnectionPhase, "offline" | "unauthorized">,
  error?: UiError | null,
  target?: { readonly nodeId?: string; readonly workspaceId?: string },
): ConnectionSnapshot {
  return {
    node_id: target?.nodeId ?? prev.node_id,
    workspace_id: target?.workspaceId ?? prev.workspace_id,
    route_generation: addU64String(prev.route_generation, 1),
    phase,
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
    last_error: error ?? null,
    closed: false,
  };
}

/**
 * Clear all sensitive rows, titles, sections, selection, and column caches when
 * a session disconnects, switches workspaces, or credentials are revoked.
 */
export function createRevokedViewSnapshot(
  prev: ViewSessionSnapshot,
  reason: "offline" | "unauthorized",
): ViewSessionSnapshot {
  return {
    ...prev,
    view_id: "",
    title: "",
    generation: prev.generation + 1,
    revision: prev.revision + 1,
    read_version: null,
    phase: reason === "unauthorized" ? { phase: "permission_denied" } : { phase: "disconnected" },
    capabilities: {
      ...prev.capabilities,
      can_search: false,
      can_rate: false,
      can_edit_view: false,
      can_rerandomize: false,
    },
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
    resolved_media: null,
    media_error: null,
  };
}

/**
 * Clear selected entity detail and disable writes when revoked/disconnected.
 */
export function createRevokedInspectorSnapshot(
  prev: InspectorSnapshot,
  reason: "offline" | "unauthorized",
): InspectorSnapshot {
  return {
    generation: prev.generation + 1,
    phase: reason === "unauthorized" ? { phase: "permission_denied" } : { phase: "empty" },
    target: null,
    detail: null,
    can_preview: false,
    can_rate: false,
    rating_disabled_reason:
      reason === "unauthorized"
        ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE
        : WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
  };
}

/**
 * Clear revoked jobs and batch details when disconnected or unauthorized.
 */
export function createRevokedActivitySnapshot(
  prev: ActivitySnapshot,
  reason: "offline" | "unauthorized",
): ActivitySnapshot {
  const message =
    reason === "unauthorized"
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_JOBS
      : WEB_CAPABILITY_REASONS.OFFLINE_JOBS;
  return {
    node_id: prev.node_id,
    workspace_id: prev.workspace_id,
    jobs: [],
    next_cursor: null,
    has_more: false,
    badge: { active_count: 0, has_error: reason === "unauthorized" },
    active_observation_counts: {},
    view_this_batch: null,
    loading: false,
    last_error:
      reason === "unauthorized"
        ? {
            code: "unauthenticated",
            message,
          }
        : null,
    availability: {
      available: false,
      reason_code: reason === "unauthorized" ? "unauthorized" : "disconnected",
      message,
    },
    closed: false,
  };
}

/**
 * Create an explicit unavailable `ActivitySnapshot` when no management activity
 * backend is present so Web never presents a misleading empty ready job list.
 */
export function createUnavailableActivitySnapshot(
  nodeId: string,
  workspaceId: string,
  reason: string = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
  reasonCode: ActivityUnavailableReasonCode = "backend_unavailable",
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
    last_error: {
      code: "unsupported",
      message: reason,
    },
    availability: {
      available: false,
      reason_code: reasonCode,
      message: reason,
    },
    closed: true,
  };
}

/**
 * Project the Web capability matrix into `@trove/panels`'s host-agnostic
 * `TroveHostCapabilities` contract consumed by `<WorkspaceShell />`.
 */
export function toTroveHostCapabilities(matrix: WebCapabilityMatrix): TroveHostCapabilities {
  const isConnected = matrix.mode !== "disconnected";
  const readOnlyCeiling = !isConnected || !matrix.canWrite;
  const canManageOps = matrix.remoteManagement.allowed && !readOnlyCeiling;

  const managementReason = !matrix.remoteManagement.allowed
    ? matrix.remoteManagement.reason
    : readOnlyCeiling
      ? (matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE)
      : null;

  return {
    canReadLibrary: isConnected && (matrix.localLibrary.allowed || matrix.mode === "https_remote"),
    canWriteLibrary: matrix.rateWork.allowed,
    canWriteViews: matrix.editView.allowed,
    canPublishMounts: matrix.publishMounts.allowed,
    canLocalManagement: matrix.localManagement.allowed,
    canRemoteManagement: matrix.remoteManagement.allowed,
    canManageSubscriptions: canManageOps,
    canManageRoutes: canManageOps,
    canControlJobs: matrix.jobControls.allowed && !readOnlyCeiling,
    canViewActivity: matrix.activityAvailable,
    canPlayMedia: matrix.playback.allowed,
    readOnlyCeiling,
    disabledReasons: {
      libraryWrite: matrix.rateWork.reason,
      viewWrite: matrix.editView.reason,
      mountPublish: matrix.publishMounts.reason,
      management: managementReason,
      subscriptions: managementReason,
      routes: managementReason,
      activity: matrix.activity.reason,
      jobControl:
        matrix.jobControls.allowed && readOnlyCeiling
          ? (matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE)
          : matrix.jobControls.reason,
      playback: matrix.playback.reason,
    },
  };
}

/**
 * Clear sensitive tabs/panes from a `WorkspaceSnapshot` on disconnect or revocation
 * while keeping a clean default shell structure.
 */
export function createRevokedWorkspaceSnapshot(
  prev: WorkspaceSnapshot,
  closed = false,
): WorkspaceSnapshot {
  const defaultTabId = "tab-recent";
  const defaultPaneId = "pane-1";
  const defaultSessionId = "vs-1";
  return {
    workspace_id: prev.workspace_id,
    active_tab_id: defaultTabId,
    active_fixed_entry: null,
    focused_pane_id: defaultPaneId,
    active_audio_pane_id: null,
    icon_only_tabs: [],
    normal_tabs: [defaultTabId],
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
        kind: { kind: "independent", view_id: "recent_imports" },
        root: {
          node: "leaf",
          pane_id: defaultPaneId,
          kind: {
            kind: "view",
            session_id: defaultSessionId,
            context: { view_id: "recent_imports", layout: "list" },
          },
        },
      },
    },
    closed,
  };
}

/**
 * Clear all sensitive subscription groups/previews when disconnected, unauthorized, or closed.
 */
export function createRevokedSubscriptionsSnapshot(
  prev: SubscriptionOpsSnapshot,
  reason: "offline" | "unauthorized",
  closed = false,
): SubscriptionOpsSnapshot {
  const message =
    reason === "unauthorized"
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_JOBS
      : WEB_CAPABILITY_REASONS.OFFLINE_JOBS;
  return {
    node_id: prev.node_id,
    workspace_id: prev.workspace_id,
    groups: [],
    paid_sync_preview: null,
    last_paid_sync_receipt: null,
    in_flight_paid_sync_applies: [],
    loading_groups: false,
    last_error:
      reason === "unauthorized"
        ? { code: "unauthenticated", message }
        : null,
    closed,
  };
}

/**
 * Create an explicit unavailable `SubscriptionOpsSnapshot` for fail-closed modes
 * (OPFS-local, read-only, or unauthorized management).
 */
export function createUnavailableSubscriptionsSnapshot(
  nodeId: string,
  workspaceId: string,
  reason: string = WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT,
): SubscriptionOpsSnapshot {
  return {
    node_id: nodeId,
    workspace_id: workspaceId,
    groups: [],
    paid_sync_preview: null,
    last_paid_sync_receipt: null,
    in_flight_paid_sync_applies: [],
    loading_groups: false,
    last_error: {
      code: "permission_denied",
      message: reason,
    },
    closed: false,
  };
}

/**
 * Clear all sensitive route catalog entries & overrides when disconnected, unauthorized, or closed.
 */
export function createRevokedRoutesSnapshot(
  prev: RouteOpsSnapshot,
  reason: "offline" | "unauthorized",
  closed = false,
): RouteOpsSnapshot {
  const message =
    reason === "unauthorized"
      ? WEB_CAPABILITY_REASONS.UNAUTHORIZED_JOBS
      : WEB_CAPABILITY_REASONS.OFFLINE_JOBS;
  return {
    node_id: prev.node_id,
    catalog: {
      generation: prev.catalog.generation,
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
    last_error:
      reason === "unauthorized"
        ? { code: "unauthenticated", message }
        : null,
    closed,
  };
}

/**
 * Create an explicit unavailable `RouteOpsSnapshot` for fail-closed modes.
 */
export function createUnavailableRoutesSnapshot(
  nodeId: string,
  reason: string = WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT,
): RouteOpsSnapshot {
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
    last_error: {
      code: "permission_denied",
      message: reason,
    },
    closed: false,
  };
}

/**
 * Clear a pane's `MediaStageSnapshot` target & playback state on disconnect/revocation/close.
 */
export function createRevokedMediaStageSnapshot(
  paneId: string,
  prev?: MediaStageSnapshot | null,
  closed = false,
): MediaStageSnapshot {
  return {
    pane_id: paneId,
    open_id: "",
    media_generation: addU64String(prev?.media_generation ?? "0", 1),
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
    volume: prev?.volume ?? 1,
    user_muted: prev?.user_muted ?? false,
    last_rendered_frame_generation: null,
    boundary_notice: null,
    has_prev_page: false,
    has_next_page: false,
    loading_boundary: false,
    close_phase: closed
      ? {
          phase: "closed",
          report: {
            pane_id: paneId,
            read_errors: [],
            backend_errors: [],
            cleanup_errors: [],
            coalesced_close_requests: 0,
          },
        }
      : { phase: "idle" },
  };
}
