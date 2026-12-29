/**
 * Single-root Dedicated Web Worker runtime hosting Rust `TroveUiCoordinatorHandle`,
 * `TroveUiPortableManagement` (browser fetch), `TroveUiViewEditor`, and OPFS SQLite
 * command/preference persistence off the browser main UI thread.
 */

import {
  DEFAULT_LAYOUT_CHROME,
  generateUuidV7,
  normalizeItemVersion,
  normalizeViewSpec,
} from "@trove/panels";
import type {
  ActionCenterSnapshot,
  ActionIntent,
  ActivityIntent,
  ActivitySnapshot,
  BatchViewOpenContext,
  ComputedLayout,
  ConnectionIntent,
  ConnectionSnapshot,
  CoordinatorSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageIntent,
  MediaStageSnapshot,
  OrdinaryJournalEntry,
  PaneReconcileSummary,
  RouteOpsIntent,
  RouteOpsSnapshot,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  ThumbnailDerivationKind,
  ThumbnailPixelTier,
  UiError,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewOpenContext,
  ViewSessionSnapshot,
  ViewSpec,
  ViewportAnchorState,
  WorkRatingContext,
  WorkspaceIntent,
  WorkspaceSnapshot,
} from "@trove/panels";
import {
  applyWebEditorCapabilityGating,
  applyWebViewCapabilityGating,
  createRevokedActivitySnapshot,
  createRevokedConnectionSnapshot,
  createRevokedInspectorSnapshot,
  createRevokedMediaStageSnapshot,
  createRevokedRoutesSnapshot,
  createRevokedSubscriptionsSnapshot,
  createRevokedViewSnapshot,
  createRevokedWorkspaceSnapshot,
  resolveWebCapabilities,
  sanitizeConnectionSyncCommits,
  WEB_CAPABILITY_REASONS,
} from "../capabilities.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialMediaStageSnapshot,
  createInitialRoutesSnapshot,
  createInitialRuntimeMeta,
  createInitialSubscriptionsSnapshot,
  createInitialViewSnapshot,
  createInitialWorkspaceSnapshot,
  type HostTaskRef,
  type ListedViewsResult,
  type MediaOpenTargetRequest,
  type MediaOpenTargetResult,
  type MediaStageAssetResult,
  type MediaStageChunkResult,
  type SnapshotDomain,
  type SnapshotPushMessage,
  type ThumbnailWindowSnapshotLike,
  type WebRuntimeSessionMeta,
  type WebViewIntent,
  type WorkerCloseReport,
  type WorkerConnectConfig,
  type WorkerOutboundMessage,
  type WorkerRequest,
  type WorkerSnapshotMap,
} from "./protocol.ts";
import { RowReader, displayFrame, type DisplayPatch, type RowFrame } from "./row-frames.ts";
import {
  HostCapabilityError,
  classifyError,
  collectWorkspacePanes,
  computeFallbackLayout,
  cursorKey,
  extractRevocationErrorFromSnapshot,
  findFirstViewPaneInWorkspace,
  findRowInView,
  hasNonEmptyVersion,
  hostTaskRefToWorkerTaskRef,
  isAuthRevocationError,
  isEnvelopeFresh,
  isMutatingRouteIntent,
  isMutatingSubscriptionIntent,
  isWriteEditorIntent,
  normalizeActionIntentForWire,
  normalizeEditorIntentForWire,
  normalizeEnvelope,
  normalizeInspectorIntentForWire,
  normalizeSubscriptionIntentForWire,
  normalizeViewIntentForWire,
  parsePendingDirectives,
  parseUiDispatchDecisionJson,
  parseUiSnapshotEnvelopeJson,
  sanitizeManagementUiError,
  toU64String,
  type DomainCursor,
} from "./runtime-envelope.ts";
import {
  CoordinatorHostWorkManager,
  drainCoordinatorDuringClose,
  type MediaHostWorkPayload,
  type ThumbnailHostWorkPayload,
  type WorkspaceHostWorkPayload,
} from "./runtime-host-work.ts";
import {
  closeActivePortableManagement,
  openBrowserFetchManagement,
  waitForManagementRevision,
  type ActivePortableManagement,
  type PortableManagementPublication,
} from "./runtime-management.ts";
import {
  buildUniFfiMediaOpenTarget,
  closeRetainedMediaHandle,
  loadMediaStageAssetFromCoordinator,
  readMediaStageChunkFromCoordinator,
  type RetainedMediaHandle,
} from "./runtime-media.ts";
import {
  AUTHORITATIVE_ACTION_CATEGORIES,
  type TroveWorkerRuntimeOptions,
  type WorkerAsyncStream,
  type WorkerCommandJournalHandle,
  type WorkerCoordinatorHandle,
  type WorkerLibraryHandle,
  type WorkerOpenedBundle,
  type WorkerPortableManagementHandle,
  type WorkerSessionCloseReport,
  type WorkerSessionHandle,
  type WorkerSnapshotEnvelope,
  type WorkerTaskRef,
  type WorkerUiAppHandle,
  type WorkerViewEditorSessionHandle,
  type WorkerWasmBackend,
} from "./runtime-types.ts";

export * from "./runtime-types.ts";

interface DispatchReceipt {
  decisionJson: string | null;
}

interface ActivePump {
  readonly domain: SnapshotDomain;
  readonly sessionKey?: string;
  readonly name: string;
  readonly handleId: number;
  readonly expectedInstanceId: string | null;
  readonly usesRowStream: boolean;
  readonly stream: WorkerAsyncStream<unknown>;
  readonly closeHandle?: () => Promise<WorkerSessionCloseReport>;
  readonly releaseTarget?: unknown;
  readonly waiters: Set<() => void>;
  ended: boolean;
  cancelling: boolean;
  pump: Promise<void>;
}

interface PendingWatcher {
  readonly stream: WorkerAsyncStream<string>;
  pump: Promise<void>;
  cancelling: boolean;
}

interface DetachedResources {
  readonly pumps: readonly ActivePump[];
  readonly watchers: readonly PendingWatcher[];
  readonly coordinator: WorkerCoordinatorHandle | null;
  readonly editorPump: ActivePump | null;
  readonly commandJournal: WorkerCommandJournalHandle | null;
  readonly management: ActivePortableManagement | null;
  readonly media: RetainedMediaHandle | null;
  readonly app: WorkerUiAppHandle | null;
  readonly library: WorkerLibraryHandle | null;
  readonly mountedMediaPaneIds: readonly string[];
  readonly detachedInstanceIds: readonly string[];
  readonly prevWorkspaceId: string | null;
}

export class TroveWorkerRuntime {
  private readonly backend: WorkerWasmBackend;
  private readonly emit: (message: WorkerOutboundMessage) => void;
  private readonly snapshotCoalesceMs: number;
  private readonly hostWork: CoordinatorHostWorkManager;

  private closed = false;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private wasmInitialized = false;
  private connectEpoch = 0;
  private inFlightOpenLibrary: Promise<void> | null = null;
  private readonly activeTeardowns = new Set<Promise<void>>();

  private library: WorkerLibraryHandle | null = null;
  private app: WorkerUiAppHandle | null = null;
  private coordinator: WorkerCoordinatorHandle | null = null;
  private commandJournal: WorkerCommandJournalHandle | null = null;
  private management: ActivePortableManagement | null = null;
  private activeWorkspaceId: string | null = null;
  private currentReadOnlyCeiling = false;

  private connectionPump: ActivePump | null = null;
  private workspacePump: ActivePump | null = null;
  private actionCenterPump: ActivePump | null = null;
  private thumbnailsPump: ActivePump | null = null;
  private viewEditorPump: ActivePump | null = null;
  private viewEditorHandle: WorkerViewEditorSessionHandle | null = null;
  private readonly viewPumps = new Map<string, ActivePump>();
  private readonly mediaStagePumps = new Map<string, ActivePump>();
  private readonly inspectorPumps = new Map<string, ActivePump>();
  private readonly coordViewPaneBySessionId = new Map<string, string>();
  private readonly coordViewSessionByPaneId = new Map<string, string>();
  private readonly pendingWatchers = new Set<PendingWatcher>();
  private readonly mediaWatchers = new Map<string, PendingWatcher>();

  private coordReconcileQueue: Promise<void> = Promise.resolve();
  private initialPaneSync: Promise<void> | null = null;
  private resolveInitialPaneSync: ((queue: Promise<void> | null) => void) | null = null;
  private cancelCoordinatorPageWait: (() => void) | null = null;
  private readonly pendingViewLayouts = new Map<string, Promise<void>>();
  private primaryViewSessionId: string | null = null;
  private primaryInspectorPaneId = "pane-1";
  private nextSlotToken = 1;
  private editorSlotToken = 0;
  private readonly viewSlotTokens = new Map<string, number>();
  private readonly mediaStageSlotTokens = new Map<string, number>();

  private activeMediaHandle: RetainedMediaHandle | null = null;
  private mediaHandleCounter = 0;
  private opfsSupported = true;
  private opfsUnavailableReason: string | null = null;
  private nextHandleId = 1;
  private readonly cursors = new Map<string, DomainCursor>();
  private readonly pendingSnapshotBatch = new Map<string, SnapshotPushMessage>();
  private pendingBatchTimer: ReturnType<typeof setTimeout> | null = null;
  private meta: WebRuntimeSessionMeta = createInitialRuntimeMeta();

  private snapshots: WorkerSnapshotMap = {
    connection: createInitialConnectionSnapshot(),
    workspace: createInitialWorkspaceSnapshot(),
    view: createInitialViewSnapshot(),
    mediaStage: createInitialMediaStageSnapshot(),
    inspector: createInitialInspectorSnapshot(),
    actions: createInitialActionCenterSnapshot(),
    editor: null,
    activity: createInitialActivitySnapshot(),
    subscriptions: createInitialSubscriptionsSnapshot(),
    routes: createInitialRoutesSnapshot(),
    thumbnails: null,
  };
  private readonly viewSnapshots = new Map<string, ViewSessionSnapshot>();
  private readonly mediaStageSnapshots = new Map<string, MediaStageSnapshot>();
  private readonly inspectorSnapshots = new Map<string, InspectorSnapshot>();

  constructor(
    backend: WorkerWasmBackend,
    emit: (message: WorkerOutboundMessage) => void,
    options: TroveWorkerRuntimeOptions = {},
  ) {
    this.backend = backend;
    this.emit = emit;
    this.snapshotCoalesceMs = options.snapshotCoalesceMs ?? 0;
    this.hostWork = new CoordinatorHostWorkManager({
      emit: (msg) => this.emit(msg),
      trackTeardown: (op) => this.trackTeardown(op),
      syncCoordinatorPanes: () => this.syncCoordinatorPanes(),
      isClosed: () => this.closed,
      ackTimeoutMs: options.mediaHostAckTimeoutMs ?? 1500,
      ...(backend.releaseReference ? { releaseReference: backend.releaseReference } : {}),
    });
  }

  private trackTeardown(work: Promise<void>): void {
    const tracked = work.catch(() => {}).finally(() => {
      this.activeTeardowns.delete(tracked);
    });
    this.activeTeardowns.add(tracked);
  }

  private enqueueSnapshotEmit(message: SnapshotPushMessage): void {
    if (this.snapshotCoalesceMs <= 0 || message.edits) {
      this.flushPendingSnapshots();
      this.emit(message);
      return;
    }
    const key = cursorKey(message.domain, message.sessionKey);
    this.pendingSnapshotBatch.set(key, message);
    if (this.pendingBatchTimer === null) {
      this.pendingBatchTimer = setTimeout(() => {
        this.flushPendingSnapshots();
      }, this.snapshotCoalesceMs);
    }
  }

  flushPendingSnapshots(): void {
    if (this.pendingBatchTimer !== null) {
      clearTimeout(this.pendingBatchTimer);
      this.pendingBatchTimer = null;
    }
    if (this.pendingSnapshotBatch.size === 0) return;
    const snapshots = Array.from(this.pendingSnapshotBatch.values());
    this.pendingSnapshotBatch.clear();
    this.emit({ type: "snapshot_batch", snapshots });
  }

  private getOrCreateCursor(domain: SnapshotDomain, sessionKey?: string): DomainCursor {
    const key = cursorKey(domain, sessionKey);
    let cursor = this.cursors.get(key);
    if (!cursor) {
      cursor = {
        handleId: 0,
        rustInstanceId: null,
        hasPublishedRustEnvelope: false,
        rustSequence: 0n,
        rustGeneration: 0n,
        rustRevision: 0n,
        rustViewRevision: 0n,
        rustPendingRevision: 0n,
        rustEventCursor: 0n,
        overlaySeq: 0,
      };
      this.cursors.set(key, cursor);
    }
    return cursor;
  }

  private allocateHandleId(domain: SnapshotDomain, sessionKey?: string): number {
    const handleId = this.nextHandleId++;
    this.cursors.set(cursorKey(domain, sessionKey), {
      handleId,
      rustInstanceId: null,
      hasPublishedRustEnvelope: false,
      rustSequence: 0n,
      rustGeneration: 0n,
      rustRevision: 0n,
      rustViewRevision: 0n,
      rustPendingRevision: 0n,
      rustEventCursor: 0n,
      overlaySeq: 0,
    });
    return handleId;
  }

  private isActivePump(entry: ActivePump): boolean {
    switch (entry.domain) {
      case "connection":
        return this.connectionPump === entry;
      case "workspace":
        return this.workspacePump === entry;
      case "actions":
        return this.actionCenterPump === entry;
      case "thumbnails":
        return this.thumbnailsPump === entry;
      case "editor":
        return this.viewEditorPump === entry;
      case "view":
        return entry.sessionKey !== undefined && this.viewPumps.get(entry.sessionKey) === entry;
      case "mediaStage":
        return entry.sessionKey !== undefined && this.mediaStagePumps.get(entry.sessionKey) === entry;
      case "inspector":
        return entry.sessionKey !== undefined && this.inspectorPumps.get(entry.sessionKey) === entry;
      default:
        return false;
    }
  }

  async handleRequest(request: WorkerRequest): Promise<void> {
    if (request.method === "close") {
      try {
        const report = await this.close();
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: true, result: report });
      } catch (error) {
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (
      request.method === "settle_media_stage_work" &&
      this.hostWork.hasPendingMediaAck(request.task)
    ) {
      try {
        const result = await this.settleMediaStageWork(request.paneId, request.task, request.reply);
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: true, result });
      } catch (error) {
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (
      request.method === "settle_workspace_work" &&
      this.hostWork.hasPendingWorkspaceAck(request.task)
    ) {
      try {
        const result = await this.settleWorkspaceWork(request.task, request.reply);
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: true, result });
      } catch (error) {
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (
      request.method === "ack_thumbnail_asset" &&
      this.hostWork.hasPendingThumbnailAck(request.task)
    ) {
      try {
        const result = this.hostWork.resolveThumbnailAck(request.task);
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: true, result });
      } catch (error) {
        this.flushPendingSnapshots();
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (this.closed) {
      this.emit({
        type: "response",
        id: request.id,
        ok: false,
        error: { code: "closed", message: "Web Worker runtime is closed and cannot be resurrected" },
      });
      return;
    }

    const receipt: DispatchReceipt = { decisionJson: null };
    const operation = this.dispatchRequest(request, receipt);
    const requestEpoch = this.connectEpoch;
    try {
      const value = await operation;
      if (
        "intent" in request &&
        request.method !== "dispatch_connection" &&
        requestEpoch !== this.connectEpoch
      ) {
        throw { code: "cancelled", message: "Dispatch owner changed" } satisfies UiError;
      }
      const result =
        request.method === "dispatch_view" ||
        request.method === "dispatch_activity" ||
        request.method === "open_view" ||
        request.method === "open_batch_view" ||
        request.method === "set_viewport_anchor" ||
        request.method === "reload_view_definition"
          ? null
          : value;
      this.flushPendingSnapshots();
      this.emit({ type: "response", id: request.id, ok: true, result, ...receipt });
    } catch (error) {
      const uiError = classifyError(error);
      if (isAuthRevocationError(error, uiError) && requestEpoch === this.connectEpoch) {
        await this.applyRevocation("unauthorized", uiError);
      }
      this.flushPendingSnapshots();
      this.emit({ type: "response", id: request.id, ok: false, error: uiError });
    }
  }

  private async dispatchRequest(
    request: Exclude<WorkerRequest, { method: "close" }>,
    receipt: DispatchReceipt,
  ): Promise<unknown> {
    if (import.meta.env.MODE === "ui-smoke") {
      if (request.method === "ui_smoke_seed") {
        if (this.library || !this.backend.seedSmoke || !/^ui-smoke-[a-zA-Z0-9_-]+$/.test(request.workspaceId)) {
          throw new Error("Expected an isolated preparation Worker");
        }
        return JSON.parse(await this.backend.seedSmoke(request.workspaceId));
      }
      if (request.method === "ui_smoke_facts") {
        const coord = this.coordinator;
        if (request.workspaceId !== this.activeWorkspaceId || !this.library?.uiSmokeObserveJson || !coord) {
          throw new Error("No active smoke coordinator for this workspace");
        }
        const ws = JSON.parse(coord.workspaceSnapshotJson()) as WorkspaceSnapshot;
        const tab = ws.tabs[ws.active_tab_id];
        const pane = tab && collectWorkspacePanes(tab.root).find((p) => p.pane_id === ws.focused_pane_id);
        if (ws.workspace_id !== request.workspaceId || ws.active_fixed_entry || pane?.kind.kind !== "view") {
          throw new Error("No focused view in the requested workspace");
        }
        const id = pane.pane_id;
        return JSON.parse(
          this.library.uiSmokeObserveJson(
            coord.viewSnapshotJson(id),
            this.inspectorPumps.has(id) ? coord.inspectorSnapshotJson(id) : "null",
            coord.actionCenterSnapshotJson(),
          ),
        );
      }
      if (request.method === "connect") {
        const config = request.config;
        if (
          config.mode !== "opfs_local" ||
          config.create !== false ||
          config.storageKey !== config.workspaceId ||
          !/^ui-smoke-[a-zA-Z0-9_-]+$/.test(config.workspaceId)
        ) {
          throw new Error("Smoke runs may only open an existing isolated OPFS library");
        }
      }
    }

    switch (request.method) {
      case "connect":
        return this.connect(request.config);
      case "disconnect":
        return this.disconnect(request.reason, request.message);
      case "reset_rows":
        return this.handleResetRows(request.domain, request.handleId, request.sessionKey);
      case "dispatch_workspace":
        return this.dispatchWorkspace(request.intent, receipt);
      case "compute_workspace_layout":
        return this.computeWorkspaceLayout(request.bounds, request.chrome ?? undefined);
      case "open_view":
        return this.activateCoordinatorView(request.sessionId, request.viewId, request.spec ?? null, request.context ?? null);
      case "open_batch_view":
        return this.activateBatchView(request.sessionId, request.batchContext);
      case "close_view":
        return this.closeViewSession(request.sessionId);
      case "list_views":
        return this.listViews();
      case "open_view_editor":
        return this.openViewEditor(request.existingViewId);
      case "reconcile_pending_save_as":
        return this.reconcilePendingSaveAs();
      case "close_view_editor":
        return this.closeViewEditor();
      case "dispatch_view":
        return this.dispatchView(request.sessionId, request.intent, receipt);
      case "set_viewport_anchor":
        return this.setViewportAnchor(request.sessionId, request.anchor);
      case "reload_view_definition":
        return this.reloadViewDefinition(request.sessionId, request.viewId);
      case "dispatch_view_row_action":
        return this.dispatchViewRowAction(
          request.sessionId,
          request.rowId,
          request.actionKey,
          request.commandId,
          request.payloadJson ?? null,
          request.target,
          receipt,
        );
      case "open_media_stage":
        return this.attachCoordinatorMediaStage(request.paneId);
      case "dispatch_media_stage":
        return this.dispatchMediaStage(request.paneId, request.intent, receipt);
      case "open_media_sequence_from_view":
        return this.openMediaSequenceFromView(request.paneId, request.sessionId, request.rowId, request.memberIndex ?? null);
      case "close_media_stage":
        return this.closeMediaStage(request.paneId);
      case "settle_media_stage_work":
        return this.settleMediaStageWork(request.paneId, request.task, request.reply);
      case "settle_workspace_work":
        return this.settleWorkspaceWork(request.task, request.reply);
      case "ack_thumbnail_asset":
        return this.hostWork.resolveThumbnailAck(request.task);
      case "read_media_stage_chunk":
        return this.readMediaStageChunk(request.paneId, request.mediaGeneration, request.offset, request.length);
      case "load_media_stage_asset":
        return this.loadMediaStageAsset(request.paneId, request.mediaGeneration, request.maxBytes);
      case "dispatch_inspector":
        return this.dispatchInspector(request.paneId, request.intent, receipt);
      case "close_inspector":
        return this.closeInspectorPane(request.paneId);
      case "dispatch_action":
        return this.dispatchAction(request.intent, receipt);
      case "lookup_work_rating_context":
        return this.lookupWorkRatingContext(request.workId);
      case "open_media_from_view":
        return this.openMediaFromView(request.tabId, request.viewPaneId, request.target);
      case "reconcile_panes":
        return this.syncCoordinatorPanes();
      case "report_pane_thumbnail_range":
        return this.reportPaneThumbnailRange(
          request.paneId,
          request.visibleStart,
          request.visibleEnd,
          request.prefetchPad ?? 8,
          request.derivationKind ?? "image_preview",
          request.pixelTier ?? "small",
        );
      case "load_list_column_preferences":
        return this.loadListColumnPreferences(request.viewKey);
      case "save_list_column_preferences":
        return this.saveListColumnPreferences(request.viewKey, request.prefs);
      case "list_pending_ordinary_commands":
        return this.listPendingOrdinaryCommands();
      case "find_pending_save_as_by_command_id":
        return this.findPendingSaveAsByCommandId(request.commandId);
      case "dispatch_editor":
        return this.dispatchEditor(request.intent, receipt);
      case "dispatch_activity":
        return this.dispatchActivity(request.intent);
      case "dispatch_subscriptions":
        return this.dispatchSubscriptions(request.intent);
      case "dispatch_routes":
        return this.dispatchRoutes(request.intent);
      case "dispatch_thumbnails":
        return this.dispatchThumbnails(request.intent, receipt);
      case "dispatch_connection":
        return this.dispatchConnection(request.intent, receipt);
      case "open_media_target":
        return this.openMediaTarget(request.target);
      case "close_media_target":
        return this.closeMediaTarget();
    }
  }

  private currentCapabilities() {
    return resolveWebCapabilities({
      mode: this.meta.mode,
      connection: this.snapshots.connection,
      hasPairedRemote: this.meta.hasPairedRemote,
      remoteWritable: this.meta.remoteWritable,
      remoteManagementAuthorized: this.meta.remoteManagementAuthorized,
      opfsSupported: this.meta.opfsSupported,
      opfsUnavailableReason: this.meta.opfsUnavailableReason,
      activityBackendAvailable: this.meta.activityBackendAvailable,
      hasPlaybackBridge: this.meta.hasPlaybackBridge,
    });
  }

  private publishMeta(next: WebRuntimeSessionMeta): void {
    this.meta = next;
    this.emit({ type: "meta", meta: next });
  }

  private handleResetRows(domain: "view" | "activity", handleId: number, sessionKey?: string): null {
    const key = domain === "view" ? (sessionKey ?? this.primaryViewSessionId ?? undefined) : undefined;
    const cursor = this.getOrCreateCursor(domain, key);
    if (cursor.handleId === handleId) {
      const snapshot =
        domain === "view" && key ? (this.viewSnapshots.get(key) ?? this.snapshots.view) : this.snapshots[domain];
      const isPrimary = domain === "view" && key === this.primaryViewSessionId;
      this.flushPendingSnapshots();
      this.emit({
        type: "snapshot",
        domain,
        ...(key !== undefined ? { sessionKey: key } : {}),
        ...(isPrimary ? { isPrimary: true } : {}),
        handleId: cursor.handleId,
        sessionInstanceId: cursor.handleId,
        ...(cursor.rustInstanceId ? { rustInstanceId: cursor.rustInstanceId } : {}),
        rustSequence: toU64String(cursor.rustSequence),
        rustGeneration: toU64String(cursor.rustGeneration),
        rustRevision: toU64String(cursor.rustRevision),
        rustViewRevision: toU64String(cursor.rustViewRevision),
        rustPendingRevision: toU64String(cursor.rustPendingRevision),
        rustEventCursor: toU64String(cursor.rustEventCursor),
        overlaySeq: cursor.overlaySeq,
        snapshot,
      });
    }
    return null;
  }

  private storeSnapshot<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
    sessionKey?: string,
    isPrimary?: boolean,
  ): void {
    if (domain === "view" && sessionKey) {
      this.viewSnapshots.set(sessionKey, snapshot as ViewSessionSnapshot);
      if (isPrimary) this.snapshots = { ...this.snapshots, view: snapshot as ViewSessionSnapshot };
    } else if (domain === "mediaStage" && sessionKey) {
      this.mediaStageSnapshots.set(sessionKey, snapshot as MediaStageSnapshot);
    } else if (domain === "inspector" && sessionKey) {
      this.inspectorSnapshots.set(sessionKey, snapshot as InspectorSnapshot);
      if (isPrimary) this.snapshots = { ...this.snapshots, inspector: snapshot as InspectorSnapshot };
    } else {
      this.snapshots = { ...this.snapshots, [domain]: snapshot };
    }
  }

  private publishSyntheticReset<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
    sessionKey?: string,
    isPrimary?: boolean,
  ): void {
    const handleId = this.allocateHandleId(domain, sessionKey);
    this.storeSnapshot(domain, snapshot, sessionKey, isPrimary);
    this.flushPendingSnapshots();
    this.emit({
      type: "snapshot",
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      ...(isPrimary !== undefined ? { isPrimary } : {}),
      handleId,
      sessionInstanceId: handleId,
      rustSequence: "0",
      rustGeneration: "0",
      rustRevision: "0",
      rustViewRevision: "0",
      rustPendingRevision: "0",
      rustEventCursor: "0",
      overlaySeq: 0,
      snapshot,
    });
  }

  private publishLocalOverlay<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
    sessionKey?: string,
    isPrimary?: boolean,
  ): void {
    const cursor = this.getOrCreateCursor(domain, sessionKey);
    cursor.overlaySeq += 1;
    this.storeSnapshot(domain, snapshot, sessionKey, isPrimary);
    this.enqueueSnapshotEmit({
      type: "snapshot",
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      ...(isPrimary !== undefined ? { isPrimary } : {}),
      handleId: cursor.handleId,
      sessionInstanceId: cursor.handleId,
      ...(cursor.rustInstanceId ? { rustInstanceId: cursor.rustInstanceId } : {}),
      rustSequence: toU64String(cursor.rustSequence),
      rustGeneration: toU64String(cursor.rustGeneration),
      rustRevision: toU64String(cursor.rustRevision),
      rustViewRevision: toU64String(cursor.rustViewRevision),
      rustPendingRevision: toU64String(cursor.rustPendingRevision),
      rustEventCursor: toU64String(cursor.rustEventCursor),
      overlaySeq: cursor.overlaySeq,
      snapshot,
    });
  }

  private projectDomainSnapshot<K extends SnapshotDomain>(
    domain: K,
    raw: WorkerSnapshotMap[K],
  ): WorkerSnapshotMap[K] {
    if (domain === "connection") {
      const conn = sanitizeConnectionSyncCommits(raw as ConnectionSnapshot);
      if (conn.phase === "connected" && !conn.closed) {
        if (this.meta.mode === "opfs_local") {
          return {
            ...conn,
            capabilities: {
              ...conn.capabilities,
              local_library: this.meta.opfsSupported && conn.capabilities.local_library,
              local_management: false,
              remote_management: false,
              remote_media: this.meta.hasPairedRemote && conn.capabilities.remote_media,
            },
          } as WorkerSnapshotMap[K];
        }
        if (this.meta.mode === "https_remote") {
          return {
            ...conn,
            capabilities: {
              ...conn.capabilities,
              local_library: false,
              local_management: false,
              remote_media: conn.capabilities.remote_media,
              remote_management:
                this.meta.remoteManagementAuthorized && conn.capabilities.remote_management,
            },
          } as WorkerSnapshotMap[K];
        }
      }
      return conn as WorkerSnapshotMap[K];
    }

    const matrix = this.currentCapabilities();
    if (domain === "view") {
      return applyWebViewCapabilityGating(raw as ViewSessionSnapshot, matrix) as WorkerSnapshotMap[K];
    }
    if (domain === "editor" && raw !== null) {
      const editor = raw as ViewEditorSnapshot;
      return applyWebEditorCapabilityGating(
        { ...editor, draft: normalizeViewSpec(editor.draft) },
        matrix,
      ) as WorkerSnapshotMap[K];
    }
    return raw;
  }

  private tryPublishRustEnvelope<K extends SnapshotDomain>(
    domain: K,
    envelope: WorkerSnapshotEnvelope,
    pump: ActivePump,
    decoded?: WorkerSnapshotMap["view"],
    edits?: DisplayPatch | null,
  ): boolean {
    if (this.closed || pump.cancelling || !this.isActivePump(pump)) return false;
    const sessionKey = pump.sessionKey;
    const cursor = this.getOrCreateCursor(domain, sessionKey);
    if (cursor.handleId !== pump.handleId) return false;
    if (!isEnvelopeFresh(cursor, envelope, pump.expectedInstanceId)) return false;

    let parsed: WorkerSnapshotMap[K];
    let embeddedPending: unknown = null;
    if (domain === "workspace" || domain === "mediaStage" || domain === "thumbnails") {
      const rawObj = JSON.parse(envelope.json) as Record<string, unknown>;
      embeddedPending = rawObj.pending_work ?? null;
      const { pending_work: _pw, ...clean } = rawObj;
      parsed = clean as unknown as WorkerSnapshotMap[K];
    } else {
      parsed = ((decoded as WorkerSnapshotMap[K] | undefined) ?? JSON.parse(envelope.json)) as WorkerSnapshotMap[K];
    }

    const revocationError = extractRevocationErrorFromSnapshot(domain, parsed);
    if (revocationError !== null) {
      this.scheduleRevocation("unauthorized", revocationError);
      return false;
    }

    const projected = this.projectDomainSnapshot(domain, parsed);
    if (
      domain === "connection" &&
      this.management &&
      this.snapshots.connection.capabilities.remote_management &&
      (projected as ConnectionSnapshot).phase === "connected" &&
      !(projected as ConnectionSnapshot).capabilities.remote_management
    ) {
      this.scheduleRevocation("unauthorized", {
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      });
      return false;
    }

    const prevRowSnapshot =
      domain === "view" && sessionKey
        ? (this.viewSnapshots.get(sessionKey) ?? this.snapshots.view)
        : domain === "view"
          ? this.snapshots.view
          : null;
    const display =
      edits &&
      prevRowSnapshot !== null &&
      domain === "view" &&
      cursor.hasPublishedRustEnvelope &&
      cursor.rustInstanceId === envelope.instanceId &&
      cursor.rustGeneration === envelope.generation &&
      cursor.rustRevision === edits.base
        ? displayFrame(prevRowSnapshot, projected as ViewSessionSnapshot, edits)
        : null;

    cursor.rustInstanceId = envelope.instanceId;
    cursor.hasPublishedRustEnvelope = true;
    cursor.rustSequence = envelope.sequence;
    cursor.rustGeneration = envelope.generation;
    cursor.rustRevision = envelope.revision;
    cursor.rustViewRevision = envelope.viewRevision;
    cursor.rustPendingRevision = envelope.pendingRevision;
    cursor.rustEventCursor = envelope.eventCursor;
    cursor.overlaySeq = 0;

    const isPrimary =
      (domain === "view" && sessionKey === this.primaryViewSessionId) ||
      (domain === "inspector" && sessionKey === this.primaryInspectorPaneId);
    this.storeSnapshot(domain, projected, sessionKey, isPrimary);

    this.enqueueSnapshotEmit({
      type: "snapshot",
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      ...(isPrimary ? { isPrimary: true } : {}),
      handleId: pump.handleId,
      sessionInstanceId: pump.handleId,
      rustInstanceId: envelope.instanceId,
      rustSequence: toU64String(envelope.sequence),
      rustGeneration: toU64String(envelope.generation),
      rustRevision: toU64String(envelope.revision),
      rustViewRevision: toU64String(envelope.viewRevision),
      rustPendingRevision: toU64String(envelope.pendingRevision),
      rustEventCursor: toU64String(envelope.eventCursor),
      overlaySeq: 0,
      ...(display ?? { snapshot: projected }),
    });

    const coord = this.coordinator;
    if (coord && !this.closed) {
      if (domain === "workspace") {
        this.drainWorkspaceHostWork(coord, embeddedPending, envelope.instanceId);
      } else if (domain === "mediaStage" && sessionKey) {
        this.drainMediaStageHostWork(coord, sessionKey, embeddedPending, envelope.instanceId);
      } else if (domain === "thumbnails") {
        this.drainThumbnailHostWork(coord, embeddedPending, envelope.instanceId);
      }
    }
    return true;
  }

  private publishManagementDomain<K extends "activity" | "subscriptions" | "routes">(
    domain: K,
    envelope: WorkerSnapshotEnvelope,
    snapshot: WorkerSnapshotMap[K],
  ): void {
    const cursor = this.getOrCreateCursor(domain);
    if (cursor.rustInstanceId !== envelope.instanceId) {
      cursor.handleId = this.nextHandleId++;
      cursor.rustInstanceId = envelope.instanceId;
      cursor.hasPublishedRustEnvelope = false;
      cursor.rustSequence = 0n;
      cursor.rustGeneration = 0n;
      cursor.rustRevision = 0n;
    }
    if (!isEnvelopeFresh(cursor, envelope, envelope.instanceId)) return;
    cursor.hasPublishedRustEnvelope = true;
    cursor.rustSequence = envelope.sequence;
    cursor.rustGeneration = envelope.generation;
    cursor.rustRevision = envelope.revision;
    cursor.rustViewRevision = envelope.viewRevision;
    cursor.rustPendingRevision = envelope.pendingRevision;
    cursor.rustEventCursor = envelope.eventCursor;
    cursor.overlaySeq = 0;
    this.storeSnapshot(domain, snapshot);
    this.enqueueSnapshotEmit({
      type: "snapshot",
      domain,
      handleId: cursor.handleId,
      sessionInstanceId: cursor.handleId,
      rustInstanceId: envelope.instanceId,
      rustSequence: toU64String(envelope.sequence),
      rustGeneration: toU64String(envelope.generation),
      rustRevision: toU64String(envelope.revision),
      rustViewRevision: toU64String(envelope.viewRevision),
      rustPendingRevision: toU64String(envelope.pendingRevision),
      rustEventCursor: toU64String(envelope.eventCursor),
      overlaySeq: 0,
      snapshot,
    });
  }

  private handleManagementPublication(pub: PortableManagementPublication): void {
    if (this.closed) return;
    if (pub.subscriptions !== undefined) {
      this.publishManagementDomain("subscriptions", pub.envelope, pub.subscriptions);
    }
    if (pub.routes !== undefined) {
      this.publishManagementDomain("routes", pub.envelope, pub.routes);
    }
    if (pub.activity !== undefined) {
      this.publishManagementDomain("activity", pub.envelope, pub.activity);
      const coord = this.coordinator;
      if (coord && this.workspacePump && !this.workspacePump.cancelling) {
        const prevBadge = this.snapshots.workspace.fixed_bottom.find((e) => e.kind === "jobs")?.jobs_badge;
        if (
          !prevBadge ||
          prevBadge.active_count !== pub.activity.badge.active_count ||
          prevBadge.has_error !== pub.activity.badge.has_error
        ) {
          void coord
            .dispatchWorkspaceJson(JSON.stringify({ kind: "update_jobs_badge", badge: pub.activity.badge }))
            .catch(() => {});
        }
      }
    }
  }

  private drainWorkspaceHostWork(
    coord: WorkerCoordinatorHandle,
    embeddedPending: unknown,
    fallbackInstanceId?: string,
  ): void {
    let rawPending = embeddedPending;
    if (!Array.isArray(rawPending) || rawPending.length === 0) {
      try {
        const fromMethod = coord.workspacePendingWorkJson?.();
        if (typeof fromMethod === "string") rawPending = JSON.parse(fromMethod);
      } catch {
        rawPending = null;
      }
    }
    const directives = parsePendingDirectives<WorkspaceHostWorkPayload>(rawPending, fallbackInstanceId);
    if (directives.length > 0) {
      this.hostWork.settleWorkspaceDirectives(
        coord,
        directives,
        () => !this.closed && this.coordinator === coord,
      );
    }
  }

  private drainMediaStageHostWork(
    coord: WorkerCoordinatorHandle,
    paneId: string,
    embeddedPending: unknown,
    fallbackInstanceId?: string,
  ): void {
    let rawPending = embeddedPending;
    if (!Array.isArray(rawPending) || rawPending.length === 0) {
      try {
        const fromMethod = coord.mediaStagePendingWorkJson(paneId);
        if (typeof fromMethod === "string") rawPending = JSON.parse(fromMethod);
      } catch {
        rawPending = null;
      }
    }
    const directives = parsePendingDirectives<MediaHostWorkPayload>(rawPending, fallbackInstanceId);
    if (directives.length > 0) {
      this.hostWork.settleMediaStageDirectives(coord, paneId, directives);
    }
  }

  private drainThumbnailHostWork(
    coord: WorkerCoordinatorHandle,
    embeddedPending: unknown,
    fallbackInstanceId?: string,
  ): void {
    let rawPending = embeddedPending;
    if (!Array.isArray(rawPending) || rawPending.length === 0) {
      try {
        const fromMethod = coord.thumbnailsPendingWorkJson();
        if (typeof fromMethod === "string") rawPending = JSON.parse(fromMethod);
      } catch {
        rawPending = null;
      }
    }
    const directives = parsePendingDirectives<ThumbnailHostWorkPayload>(rawPending, fallbackInstanceId);
    if (directives.length > 0) {
      this.hostWork.settleThumbnailDirectives(
        coord,
        this.app,
        directives,
        () => !this.closed && this.coordinator === coord,
      );
    }
  }

  private startPendingWatcher(
    stream: WorkerAsyncStream<string> | undefined,
    onEvent: () => void,
    mediaPaneId?: string,
  ): void {
    if (!stream || typeof stream[Symbol.asyncIterator] !== "function") return;
    const watcher: PendingWatcher = { stream, pump: Promise.resolve(), cancelling: false };
    this.pendingWatchers.add(watcher);
    if (mediaPaneId) this.mediaWatchers.set(mediaPaneId, watcher);
    watcher.pump = (async () => {
      try {
        for await (const _ev of stream) {
          if (watcher.cancelling || this.closed) break;
          onEvent();
        }
      } catch {
        // Stream cancelled or closed
      } finally {
        this.pendingWatchers.delete(watcher);
        if (mediaPaneId && this.mediaWatchers.get(mediaPaneId) === watcher) {
          this.mediaWatchers.delete(mediaPaneId);
        }
      }
    })();
    onEvent();
  }

  private startCoordinatorEnvelopePump(
    domain: Exclude<SnapshotDomain, "view" | "editor" | "activity" | "subscriptions" | "routes">,
    name: string,
    rawStream: WorkerAsyncStream<string>,
    expectedInstanceId: string | null,
    sessionKey?: string,
  ): ActivePump {
    const handleId = this.allocateHandleId(domain, sessionKey);
    const entry: ActivePump = {
      domain,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
      name,
      handleId,
      expectedInstanceId,
      usesRowStream: false,
      stream: rawStream,
      waiters: new Set(),
      ended: false,
      cancelling: false,
      pump: Promise.resolve(),
    };
    const wakeAll = () => {
      for (const wake of entry.waiters) wake();
      entry.waiters.clear();
    };
    entry.pump = (async () => {
      try {
        for await (const rawFrame of rawStream) {
          if (entry.cancelling || this.closed || !this.isActivePump(entry)) break;
          let envelope: WorkerSnapshotEnvelope;
          try {
            envelope = parseUiSnapshotEnvelopeJson(rawFrame);
          } catch {
            continue;
          }
          const published = this.tryPublishRustEnvelope(domain, envelope, entry);
          if (published && domain === "workspace") {
            const ws = this.snapshots.workspace;
            const needsStage = Object.values(ws.tabs).some((tab) =>
              collectWorkspacePanes(tab.root).some(
                (pane) => pane.kind.kind === "media" && !this.mediaStagePumps.has(pane.pane_id),
              ),
            );
            if (!ws.closed && needsStage) {
              try {
                await this.syncCoordinatorPanes();
              } catch (error) {
                if (isAuthRevocationError(error, classifyError(error))) throw error;
              }
            }
          }
          wakeAll();
        }
      } catch (error) {
        if (entry.cancelling || this.closed || !this.isActivePump(entry)) return;
        if (this.backend.isCancelledError?.(error)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) {
          await this.applyRevocation("unauthorized", uiError);
        }
      } finally {
        entry.ended = true;
        wakeAll();
      }
    })();
    return entry;
  }

  private resolveViewSnapshotEnvelope(coord: WorkerCoordinatorHandle, paneId: string): WorkerSnapshotEnvelope {
    if (typeof coord.viewSnapshotEnvelope === "function") {
      return normalizeEnvelope(coord.viewSnapshotEnvelope(paneId));
    }
    const raw = coord.viewSnapshotJson(paneId);
    const parsed = JSON.parse(raw) as ViewSessionSnapshot;
    const instanceId = coord.viewPaneInstanceId?.(paneId) ?? paneId;
    return {
      instanceId,
      decisionJson: null,
      sequence: BigInt(parsed.revision),
      revision: BigInt(parsed.revision),
      viewRevision: BigInt(parsed.revision),
      pendingRevision: 0n,
      eventCursor: 0n,
      generation: BigInt(parsed.generation),
      json: raw,
    };
  }

  private startCoordinatorRowPump(
    coord: WorkerCoordinatorHandle,
    paneId: string,
    sessionId: string,
  ): ActivePump {
    const handleId = this.allocateHandleId("view", sessionId);
    const expectedInstanceId = coord.viewPaneInstanceId?.(paneId) ?? null;
    const reader = new RowReader(
      "view",
      () => this.resolveViewSnapshotEnvelope(coord, paneId),
      expectedInstanceId,
    );
    const stream = coord.viewRowUpdates(paneId);
    const entry: ActivePump = {
      domain: "view",
      sessionKey: sessionId,
      name: `coord:view:${paneId}`,
      handleId,
      expectedInstanceId,
      usesRowStream: true,
      stream,
      waiters: new Set(),
      ended: false,
      cancelling: false,
      pump: Promise.resolve(),
    };
    const wakeAll = () => {
      for (const wake of entry.waiters) wake();
      entry.waiters.clear();
    };
    entry.pump = (async () => {
      try {
        for await (const frame of stream) {
          if (entry.cancelling || this.closed || !this.isActivePump(entry)) break;
          const update = reader.read(frame);
          if (update) {
            this.tryPublishRustEnvelope(
              "view",
              update.envelope,
              entry,
              update.value as ViewSessionSnapshot,
              update.patch,
            );
          }
          wakeAll();
        }
      } catch (error) {
        if (entry.cancelling || this.closed || !this.isActivePump(entry)) return;
        if (this.backend.isCancelledError?.(error)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) {
          await this.applyRevocation("unauthorized", uiError);
        }
      } finally {
        entry.ended = true;
        wakeAll();
      }
    })();
    return entry;
  }

  private async waitForInitialPublish(pump: ActivePump): Promise<void> {
    while (!this.closed && !pump.cancelling && this.isActivePump(pump)) {
      const cursor = this.getOrCreateCursor(pump.domain, pump.sessionKey);
      if (cursor.handleId !== pump.handleId) return;
      if (cursor.hasPublishedRustEnvelope) return;
      if (pump.ended) return;
      await new Promise<void>((resolve) => pump.waiters.add(resolve));
    }
  }

  private async waitForDecision(
    pump: ActivePump,
    decisionRaw: string,
    receipt?: DispatchReceipt,
  ): Promise<void> {
    if (receipt) receipt.decisionJson = decisionRaw;
    const decision = parseUiDispatchDecisionJson(decisionRaw);
    if (decision.admission !== "applied") return;
    if (pump.expectedInstanceId && decision.instanceId !== pump.expectedInstanceId) {
      throw { code: "cancelled", message: "Session instance rotated during dispatch" } satisfies UiError;
    }
    while (!this.closed && !pump.cancelling && this.isActivePump(pump)) {
      const cursor = this.getOrCreateCursor(pump.domain, pump.sessionKey);
      if (cursor.handleId !== pump.handleId) break;
      if (
        cursor.hasPublishedRustEnvelope &&
        cursor.rustInstanceId === decision.instanceId &&
        cursor.rustRevision >= decision.revision
      ) {
        return;
      }
      if (pump.ended) break;
      await new Promise<void>((resolve) => pump.waiters.add(resolve));
    }
    throw { code: "cancelled", message: "Session stream replaced or ended before decision published" } satisfies UiError;
  }

  private async waitForEnvelopeRevision(
    pump: ActivePump,
    envelope: WorkerSnapshotEnvelope,
  ): Promise<void> {
    while (!this.closed && !pump.cancelling && this.isActivePump(pump)) {
      const cursor = this.getOrCreateCursor(pump.domain, pump.sessionKey);
      if (cursor.handleId !== pump.handleId) break;
      if (
        cursor.hasPublishedRustEnvelope &&
        cursor.rustInstanceId === envelope.instanceId &&
        cursor.rustRevision >= envelope.revision
      ) {
        return;
      }
      if (pump.ended) break;
      await new Promise<void>((resolve) => pump.waiters.add(resolve));
    }
    throw { code: "cancelled", message: "ViewEditor stream replaced or ended during dispatch" } satisfies UiError;
  }

  private async finalizeStoppedPump(pump: ActivePump, errors: string[]): Promise<void> {
    pump.cancelling = true;
    for (const wake of pump.waiters) wake();
    pump.waiters.clear();
    try {
      await pump.stream.cancel?.();
    } catch (error) {
      if (!this.backend.isCancelledError?.(error)) errors.push(`${pump.name} stream cancel failed: ${String(error)}`);
    }
    try {
      await pump.pump;
    } catch (error) {
      if (!this.backend.isCancelledError?.(error)) errors.push(`${pump.name} pump drain failed: ${String(error)}`);
    }
    if (pump.releaseTarget !== undefined) {
      try {
        this.backend.releaseReference?.(pump.releaseTarget);
      } catch (error) {
        errors.push(`${pump.name} release failed: ${String(error)}`);
      }
    }
  }

  private async stopOwnedPump(
    pump: ActivePump | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!pump) return;
    pump.cancelling = true;
    for (const wake of pump.waiters) wake();
    pump.waiters.clear();
    if (pump.closeHandle) {
      try {
        const rep = await pump.closeHandle();
        drainedSessions.push(pump.name);
        if (!rep.clean) errors.push(...rep.errors);
      } catch (error) {
        errors.push(`${pump.name} close failed: ${String(error)}`);
      }
    }
    await this.finalizeStoppedPump(pump, errors);
  }

  private detachActiveResources(): DetachedResources {
    this.cancelCoordinatorPageWait?.();
    const pumps: ActivePump[] = [];
    if (this.workspacePump) pumps.push(this.workspacePump);
    if (this.actionCenterPump) pumps.push(this.actionCenterPump);
    if (this.connectionPump) pumps.push(this.connectionPump);
    if (this.thumbnailsPump) pumps.push(this.thumbnailsPump);
    for (const p of this.viewPumps.values()) pumps.push(p);
    for (const p of this.mediaStagePumps.values()) pumps.push(p);
    for (const p of this.inspectorPumps.values()) pumps.push(p);
    for (const p of pumps) p.cancelling = true;

    const watchers = Array.from(this.pendingWatchers);
    for (const w of watchers) w.cancelling = true;
    this.pendingWatchers.clear();
    this.mediaWatchers.clear();

    const editorPump = this.viewEditorPump;
    if (editorPump) editorPump.cancelling = true;

    const detachedInstanceIds: string[] = [];
    for (const p of pumps) {
      if (p.expectedInstanceId) detachedInstanceIds.push(p.expectedInstanceId);
      const c = this.cursors.get(cursorKey(p.domain, p.sessionKey));
      if (c?.rustInstanceId) detachedInstanceIds.push(c.rustInstanceId);
    }

    const detached: DetachedResources = {
      pumps,
      watchers,
      coordinator: this.coordinator,
      editorPump,
      commandJournal: this.commandJournal,
      management: this.management,
      media: this.activeMediaHandle,
      app: this.app,
      library: this.library,
      mountedMediaPaneIds: Array.from(this.mediaStagePumps.keys()),
      detachedInstanceIds,
      prevWorkspaceId: this.activeWorkspaceId,
    };

    this.workspacePump = null;
    this.actionCenterPump = null;
    this.connectionPump = null;
    this.thumbnailsPump = null;
    this.viewEditorPump = null;
    this.viewEditorHandle = null;
    this.viewPumps.clear();
    this.mediaStagePumps.clear();
    this.inspectorPumps.clear();
    this.coordViewPaneBySessionId.clear();
    this.coordViewSessionByPaneId.clear();
    this.resolveInitialPaneSync?.(null);
    this.pendingViewLayouts.clear();
    this.viewSnapshots.clear();
    this.mediaStageSnapshots.clear();
    this.inspectorSnapshots.clear();
    this.primaryViewSessionId = null;
    this.coordinator = null;
    this.commandJournal = null;
    this.management = null;
    this.activeMediaHandle = null;
    this.app = null;
    this.library = null;
    this.activeWorkspaceId = null;
    return detached;
  }

  private async teardownDetachedResources(
    detached: DetachedResources,
    errors: string[],
    drainedSessions: string[],
    smoke?: WorkerCloseReport["smoke"],
  ): Promise<void> {
    if (detached.commandJournal && detached.prevWorkspaceId) {
      try {
        await detached.commandJournal.markAllOrdinaryUnknownJson?.(detached.prevWorkspaceId);
      } catch (error) {
        errors.push(`command_journal mark_unknown failed: ${String(error)}`);
      }
    }

    await closeActivePortableManagement(
      detached.management,
      errors,
      drainedSessions,
      this.backend.releaseReference,
      this.backend.isCancelledError,
    );
    await this.stopOwnedPump(detached.editorPump, errors, drainedSessions);

    for (const w of detached.watchers) {
      try { await w.stream.cancel?.(); } catch {}
    }
    await Promise.allSettled(detached.watchers.map((w) => w.pump));

    if (detached.coordinator) {
      await drainCoordinatorDuringClose({
        coord: detached.coordinator,
        hostWork: this.hostWork,
        mountedMediaPaneIds: detached.mountedMediaPaneIds,
        errors,
        drainedSessions,
      });
      this.hostWork.clearInstanceTracking(detached.detachedInstanceIds);
      await Promise.all(detached.pumps.map((p) => this.finalizeStoppedPump(p, errors)));
      try {
        this.backend.releaseReference?.(detached.coordinator);
      } catch (error) {
        errors.push(`coordinator release failed: ${String(error)}`);
      }
    } else {
      await Promise.all(detached.pumps.map((p) => this.finalizeStoppedPump(p, errors)));
    }

    if (detached.commandJournal) {
      try {
        this.backend.releaseReference?.(detached.commandJournal);
      } catch (error) {
        errors.push(`command_journal release failed: ${String(error)}`);
      }
    }

    await closeRetainedMediaHandle(detached.media, errors, drainedSessions, this.backend.releaseReference);

    if (detached.app) {
      try {
        const rep = await detached.app.close();
        drainedSessions.push("app");
        if (!rep.clean) errors.push(...rep.errors);
      } catch (error) {
        errors.push(`app close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(detached.app);
      } catch (error) {
        errors.push(`app release failed: ${String(error)}`);
      }
    }

    if (smoke) {
      smoke.ui_clean =
        errors.length === 0 && drainedSessions.includes("coordinator") && drainedSessions.includes("app");
    }

    if (detached.library) {
      try {
        detached.library.beginClose();
      } catch (error) {
        errors.push(`library beginClose failed: ${String(error)}`);
      }
      try {
        const libReport = await detached.library.close();
        drainedSessions.push("library");
        if (libReport) {
          if (smoke) {
            // Web owns neither a native cache nor a Host. Match the Rust OPFS close contract.
            smoke.library_clean =
              libReport.firstError === null &&
              libReport.cleanupErrors?.length === 0 &&
              libReport.mediaDrained === true &&
              libReport.clientLocalDrained === true &&
              libReport.cacheClosed === false &&
              libReport.hostClosed === null &&
              libReport.clientCleanupAcknowledged === true;
            smoke.ack = libReport.clientCleanupAcknowledged === true;
          }
          if (libReport.clean === false) {
            errors.push(...(libReport.errors ?? ["TroveLibrary close reported unclean state"]));
          }
          if (libReport.firstError != null) errors.push(`library firstError: ${String(libReport.firstError)}`);
          if (libReport.cleanupErrors && libReport.cleanupErrors.length > 0) {
            errors.push(`library cleanupErrors: ${libReport.cleanupErrors.map(String).join("; ")}`);
          }
        }
      } catch (error) {
        errors.push(`library close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(detached.library);
      } catch (error) {
        errors.push(`library release failed: ${String(error)}`);
      }
    }
  }

  private publishClearedSnapshots(
    reason: "offline" | "unauthorized",
    error: UiError | null,
    terminalClosed: boolean,
    prevViewIds: readonly string[],
    prevMediaPaneIds: readonly string[],
    prevInspectorPaneIds: readonly string[],
    target?: { readonly nodeId?: string; readonly workspaceId?: string },
  ): void {
    const connReset: ConnectionSnapshot = {
      ...createRevokedConnectionSnapshot(this.snapshots.connection, reason, error, target),
      closed: terminalClosed,
    };
    const wsReset = createRevokedWorkspaceSnapshot(this.snapshots.workspace, terminalClosed);
    const viewReset: ViewSessionSnapshot = {
      ...createRevokedViewSnapshot(this.snapshots.view, reason),
      ...(terminalClosed ? { phase: { phase: "closed" as const } } : {}),
    };
    const inspReset: InspectorSnapshot = {
      ...createRevokedInspectorSnapshot(this.snapshots.inspector, reason),
      ...(terminalClosed ? { phase: { phase: "closed" as const } } : {}),
    };
    const actReset: ActionCenterSnapshot = { ...createInitialActionCenterSnapshot(), closed: terminalClosed };
    const activityReset: ActivitySnapshot = {
      ...createRevokedActivitySnapshot(this.snapshots.activity, reason),
      ...(error ? { last_error: error } : {}),
      closed: terminalClosed,
    };
    const subsReset = createRevokedSubscriptionsSnapshot(this.snapshots.subscriptions, reason, terminalClosed);
    const routesReset = createRevokedRoutesSnapshot(this.snapshots.routes, reason, terminalClosed);

    this.publishMeta({
      mode: "disconnected",
      hasPairedRemote: false,
      remoteWritable: false,
      remoteManagementAuthorized: false,
      opfsSupported: this.opfsSupported,
      opfsUnavailableReason: this.opfsUnavailableReason,
      activityBackendAvailable: false,
      hasPlaybackBridge: !terminalClosed,
    });
    this.publishSyntheticReset("connection", connReset);
    this.publishSyntheticReset("workspace", wsReset);
    this.publishSyntheticReset("view", viewReset);
    for (const sid of prevViewIds) {
      this.publishSyntheticReset("view", { ...viewReset, session_id: sid }, sid, false);
    }
    for (const paneId of prevMediaPaneIds) {
      this.publishSyntheticReset("mediaStage", createRevokedMediaStageSnapshot(paneId, null, terminalClosed), paneId);
    }
    this.publishSyntheticReset("inspector", inspReset);
    for (const paneId of prevInspectorPaneIds) {
      this.publishSyntheticReset("inspector", inspReset, paneId, false);
    }
    this.publishSyntheticReset("actions", actReset);
    this.publishSyntheticReset("editor", null);
    this.publishSyntheticReset("activity", activityReset);
    this.publishSyntheticReset("subscriptions", subsReset);
    this.publishSyntheticReset("routes", routesReset);
    this.publishSyntheticReset("thumbnails", null);
  }

  private invalidateAndClearAllDomains(
    reason: "offline" | "unauthorized",
    error: UiError | null,
    target?: { readonly nodeId?: string; readonly workspaceId?: string },
  ): DetachedResources {
    this.connectEpoch += 1;
    const prevViewIds = Array.from(this.viewSnapshots.keys());
    const prevMediaPaneIds = Array.from(this.mediaStageSnapshots.keys());
    const prevInspectorPaneIds = Array.from(this.inspectorSnapshots.keys());
    const detached = this.detachActiveResources();
    this.publishClearedSnapshots(reason, error, false, prevViewIds, prevMediaPaneIds, prevInspectorPaneIds, target);
    return detached;
  }

  private scheduleRevocation(reason: "offline" | "unauthorized", error?: UiError | null): void {
    if (this.closed) return;
    const detached = this.invalidateAndClearAllDomains(reason, error ?? null);
    this.trackTeardown(this.teardownDetachedResources(detached, [], []));
  }

  private async applyRevocation(
    reason: "offline" | "unauthorized",
    error?: UiError | null,
  ): Promise<ConnectionSnapshot> {
    const detached = this.invalidateAndClearAllDomains(reason, error ?? null);
    await this.teardownDetachedResources(detached, [], []);
    return this.snapshots.connection;
  }

  private async connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    const prev = this.invalidateAndClearAllDomains("offline", null, {
      nodeId: config.nodeId ?? "web-worker",
      workspaceId: config.workspaceId,
    });
    const myEpoch = this.connectEpoch;
    await this.teardownDetachedResources(prev, [], []);
    if (this.inFlightOpenLibrary) await this.inFlightOpenLibrary.catch(() => {});
    if (this.closed || this.connectEpoch !== myEpoch) {
      throw { code: "closed", message: "Web Worker runtime was closed or superseded during connect" } satisfies UiError;
    }

    let bundle!: WorkerOpenedBundle;
    let openError: unknown = null;
    const openOp = (async () => {
      try {
        bundle = await this.backend.openLibrary(config);
      } catch (error) {
        openError = error;
      }
    })();
    this.inFlightOpenLibrary = openOp;
    try {
      await openOp;
    } finally {
      if (this.inFlightOpenLibrary === openOp) this.inFlightOpenLibrary = null;
    }

    if (openError !== null) {
      const uiError = classifyError(openError);
      if (this.connectEpoch === myEpoch && !this.closed) {
        if (config.mode === "opfs_local" && uiError.code === "unsupported") {
          this.opfsSupported = false;
          this.opfsUnavailableReason = uiError.message;
          this.publishMeta({ ...this.meta, opfsSupported: false, opfsUnavailableReason: uiError.message });
        }
        if (!isAuthRevocationError(openError, uiError)) {
          this.publishSyntheticReset(
            "connection",
            createRevokedConnectionSnapshot(this.snapshots.connection, "offline", uiError, {
              nodeId: config.nodeId ?? "web-worker",
              workspaceId: config.workspaceId,
            }),
          );
        }
      }
      throw openError;
    }

    this.wasmInitialized = true;
    if (this.closed || this.connectEpoch !== myEpoch) {
      await this.teardownDetachedResources(
        {
          pumps: [],
          watchers: [],
          coordinator: null,
          editorPump: null,
          commandJournal: null,
          management: null,
          media: null,
          app: bundle.app,
          library: bundle.library,
          mountedMediaPaneIds: [],
          detachedInstanceIds: [],
          prevWorkspaceId: null,
        },
        [],
        [],
      );
      throw { code: "closed", message: "Web Worker runtime was closed or superseded during connect" } satisfies UiError;
    }

    this.library = bundle.library;
    this.app = bundle.app;
    this.activeWorkspaceId = config.workspaceId;
    this.opfsSupported = bundle.opfsSupported ?? true;
    this.opfsUnavailableReason = bundle.opfsUnavailableReason ?? null;

    try {
      const readOnlyCeiling = config.mode === "https_remote" && !(config.writable ?? true);
      this.currentReadOnlyCeiling = readOnlyCeiling;
      if (typeof bundle.app.setReadOnlyCeiling === "function") {
        await bundle.app.setReadOnlyCeiling(readOnlyCeiling);
      }
      if (typeof bundle.app.setWriteAuthorization === "function") {
        await bundle.app.setWriteAuthorization(!readOnlyCeiling);
      }
      if (this.closed || this.connectEpoch !== myEpoch) {
        throw { code: "closed", message: "Web Worker runtime was closed or superseded during connect" } satisfies UiError;
      }

      if (typeof bundle.app.openCoordinator !== "function") {
        throw new HostCapabilityError(
          "unsupported",
          "Generated WASM bindings do not export TroveUiApp.openCoordinator",
        );
      }

      if (typeof bundle.app.openCommandJournal === "function") {
        this.commandJournal = bundle.app.openCommandJournal(null);
      }

      this.publishMeta({
        mode: config.mode,
        hasPairedRemote: config.mode === "opfs_local" ? Boolean(config.hasPairedRemote) : false,
        remoteWritable: config.mode === "https_remote" ? (config.writable ?? true) : true,
        remoteManagementAuthorized: config.mode === "https_remote" ? Boolean(config.managementAuthorized) : false,
        opfsSupported: this.opfsSupported,
        opfsUnavailableReason: this.opfsUnavailableReason,
        activityBackendAvailable: false,
        hasPlaybackBridge: bundle.playbackBridgeAvailable ?? true,
      });

      const coord = await bundle.app.openCoordinator(null, null);
      this.coordinator = coord;
      if (this.closed || this.connectEpoch !== myEpoch) return this.snapshots.connection;

      if (import.meta.env.MODE === "ui-smoke") {
        if (!coord.startUiSmokeRecording || !coord.finishUiSmokeRecording) {
          throw new Error("Missing coordinator recording bindings");
        }
        await coord.startUiSmokeRecording();
        if (this.closed || this.connectEpoch !== myEpoch) return this.snapshots.connection;
      }

      const connId = coord.connectionInstanceId?.() ?? coord.connectionSnapshotEnvelope?.().instanceId ?? null;
      const connPump = this.startCoordinatorEnvelopePump("connection", "connection", coord.connectionStatesJson(), connId);
      this.connectionPump = connPump;
      if (typeof coord.connectionSnapshotEnvelope === "function") {
        this.tryPublishRustEnvelope("connection", normalizeEnvelope(coord.connectionSnapshotEnvelope()), connPump);
      }
      const connDecision = await coord.dispatchConnectionJson(JSON.stringify({ kind: "connect" }));
      if (this.closed || this.connectEpoch !== myEpoch || !this.isActivePump(connPump)) {
        return this.snapshots.connection;
      }
      await this.waitForDecision(connPump, connDecision);
      if (this.connectEpoch !== myEpoch || this.snapshots.connection.phase === "unauthorized") {
        return this.snapshots.connection;
      }

      const wsId = coord.workspaceInstanceId?.() ?? coord.workspaceSnapshotEnvelope?.().instanceId ?? null;
      const wsPump = this.startCoordinatorEnvelopePump("workspace", "workspace", coord.workspaceStatesJson(), wsId);
      this.workspacePump = wsPump;
      this.initialPaneSync = new Promise<void>((resolve) => {
        this.resolveInitialPaneSync = (queue) => {
          this.initialPaneSync = null;
          this.resolveInitialPaneSync = null;
          resolve(queue ?? undefined);
        };
      });
      if (typeof coord.workspaceSnapshotEnvelope === "function") {
        this.tryPublishRustEnvelope("workspace", normalizeEnvelope(coord.workspaceSnapshotEnvelope()), wsPump);
      } else {
        await this.waitForInitialPublish(wsPump);
      }
      if (this.connectEpoch !== myEpoch) return this.snapshots.connection;

      this.startPendingWatcher(coord.workspacePendingUpdatesJson?.(), () => {
        if (this.coordinator === coord && !this.closed) {
          this.drainWorkspaceHostWork(coord, null, coord.workspaceInstanceId?.());
        }
      });

      if (config.initialViewId) {
        await this.selectCoordinatorView(config.initialViewId);
        if (!this.isActivePump(wsPump)) return this.snapshots.connection;
      }
      const firstPane = findFirstViewPaneInWorkspace(this.snapshots.workspace);
      if (firstPane) {
        this.primaryViewSessionId = firstPane.sessionId;
        this.primaryInspectorPaneId = firstPane.paneId;
      }

      const actId = coord.actionCenterInstanceId?.() ?? coord.actionCenterSnapshotEnvelope?.().instanceId ?? null;
      const actPump = this.startCoordinatorEnvelopePump("actions", "action_center", coord.actionCenterStatesJson(), actId);
      this.actionCenterPump = actPump;
      if (typeof coord.actionCenterSnapshotEnvelope === "function") {
        this.tryPublishRustEnvelope("actions", normalizeEnvelope(coord.actionCenterSnapshotEnvelope()), actPump);
      } else {
        await this.waitForInitialPublish(actPump);
      }
      if (this.closed || this.connectEpoch !== myEpoch) return this.snapshots.connection;

      const thumbId = coord.thumbnailsInstanceId?.() ?? coord.thumbnailsSnapshotEnvelope?.().instanceId ?? null;
      const thumbPump = this.startCoordinatorEnvelopePump("thumbnails", "thumbnails", coord.thumbnailsStatesJson(), thumbId);
      this.thumbnailsPump = thumbPump;
      if (typeof coord.thumbnailsSnapshotEnvelope === "function") {
        this.tryPublishRustEnvelope("thumbnails", normalizeEnvelope(coord.thumbnailsSnapshotEnvelope()), thumbPump);
      } else {
        await this.waitForInitialPublish(thumbPump);
      }
      this.startPendingWatcher(coord.thumbnailsPendingUpdatesJson(), () => {
        if (this.coordinator === coord && !this.closed) {
          this.drainThumbnailHostWork(coord, null, coord.thumbnailsInstanceId?.());
        }
      });

      const initialSync = this.syncCoordinatorPanes();
      this.resolveInitialPaneSync?.(this.coordReconcileQueue);
      await initialSync;
      if (this.closed || this.connectEpoch !== myEpoch) return this.snapshots.connection;

      const nodeId = config.nodeId ?? "web-worker";
      const mgmtResult = await openBrowserFetchManagement({
        config,
        app: bundle.app,
        nodeId,
        readOnlyCeiling,
        isCurrent: () => !this.closed && this.connectEpoch === myEpoch && this.app === bundle.app,
        canControlJobs: () => this.currentCapabilities().jobControls.allowed,
        ...(this.backend.isCancelledError ? { isCancelledError: this.backend.isCancelledError } : {}),
        onOpened: () => {
          this.publishMeta({ ...this.meta, activityBackendAvailable: true });
          if (typeof coord.connectionSnapshotEnvelope === "function" && this.isActivePump(connPump)) {
            this.tryPublishRustEnvelope("connection", normalizeEnvelope(coord.connectionSnapshotEnvelope()), connPump);
          }
        },
        onPublish: (pub) => this.handleManagementPublication(pub),
        onAuthRevoked: (err) => this.scheduleRevocation("unauthorized", err),
      });
      if (this.closed || this.connectEpoch !== myEpoch) {
        if (mgmtResult.ok) {
          await closeActivePortableManagement(
            mgmtResult.active,
            [],
            [],
            this.backend.releaseReference,
            this.backend.isCancelledError,
          );
        }
        return this.snapshots.connection;
      }

      if (mgmtResult.ok) {
        this.management = mgmtResult.active;
        this.publishMeta({ ...this.meta, activityBackendAvailable: true });
        if (typeof coord.connectionSnapshotEnvelope === "function" && this.isActivePump(connPump)) {
          this.tryPublishRustEnvelope("connection", normalizeEnvelope(coord.connectionSnapshotEnvelope()), connPump);
        }
      } else {
        this.publishMeta({ ...this.meta, activityBackendAvailable: false });
        this.publishSyntheticReset("activity", mgmtResult.unavailable.activity);
        this.publishSyntheticReset("subscriptions", mgmtResult.unavailable.subscriptions);
        this.publishSyntheticReset("routes", mgmtResult.unavailable.routes);
      }
      return this.snapshots.connection;
    } catch (initError) {
      if (!this.closed && this.connectEpoch === myEpoch) {
        const rolledBack = this.detachActiveResources();
        await this.teardownDetachedResources(rolledBack, [], []);
      }
      throw initError;
    }
  }

  private async disconnect(reason: "offline" | "unauthorized", message?: string): Promise<ConnectionSnapshot> {
    const err: UiError | null = message
      ? { code: reason === "unauthorized" ? "unauthenticated" : "unavailable", message }
      : null;
    return this.applyRevocation(reason, err);
  }

  private requireApp(): WorkerUiAppHandle {
    if (!this.app) {
      throw { code: "failed_precondition", message: "No active library connection in Web Worker" } satisfies UiError;
    }
    return this.app;
  }

  private requireCoordinator(): WorkerCoordinatorHandle {
    if (!this.coordinator) {
      throw new HostCapabilityError("failed_precondition", "No active coordinator in Web Worker");
    }
    return this.coordinator;
  }

  private refreshCoordinatorPaneMappings(ws: WorkspaceSnapshot): void {
    this.coordViewPaneBySessionId.clear();
    this.coordViewSessionByPaneId.clear();
    for (const tab of Object.values(ws.tabs ?? {})) {
      for (const pane of collectWorkspacePanes(tab.root)) {
        if (pane.kind.kind === "view") {
          const sid = pane.kind.session_id || pane.pane_id;
          this.coordViewPaneBySessionId.set(sid, pane.pane_id);
          this.coordViewSessionByPaneId.set(pane.pane_id, sid);
        }
      }
    }
  }

  private syncCoordinatorPanes(): Promise<PaneReconcileSummary | null> {
    const run = this.coordReconcileQueue.then(async () => {
      const coord = this.coordinator;
      if (this.closed || !coord) return null;
      const myEpoch = this.connectEpoch;
      const summary = JSON.parse(await coord.reconcilePanesJson()) as PaneReconcileSummary;
      if (this.closed || this.connectEpoch !== myEpoch || this.coordinator !== coord) return null;

      const stopRetired: Promise<void>[] = [];
      for (const paneId of summary.retired_view_panes ?? []) {
        const sid = this.coordViewSessionByPaneId.get(paneId) ?? paneId;
        const pump = this.viewPumps.get(sid) ?? this.viewPumps.get(paneId);
        if (pump) {
          if (this.primaryViewSessionId === pump.sessionKey) this.primaryViewSessionId = null;
          this.viewPumps.delete(pump.sessionKey ?? sid);
          this.viewSnapshots.delete(pump.sessionKey ?? sid);
          stopRetired.push(this.finalizeStoppedPump(pump, []));
        }
      }
      for (const paneId of summary.retired_media_panes ?? []) {
        const watcher = this.mediaWatchers.get(paneId);
        if (watcher) {
          watcher.cancelling = true;
          this.mediaWatchers.delete(paneId);
          this.pendingWatchers.delete(watcher);
          stopRetired.push(Promise.resolve(watcher.stream.cancel?.()).then(() => watcher.pump).catch(() => {}));
        }
        const pump = this.mediaStagePumps.get(paneId);
        if (pump) {
          this.mediaStagePumps.delete(paneId);
          this.mediaStageSnapshots.delete(paneId);
          this.hostWork.clearMediaPaneTracking(paneId);
          stopRetired.push(this.finalizeStoppedPump(pump, []));
        }
      }
      for (const paneId of summary.retired_inspector_panes ?? []) {
        const pump = this.inspectorPumps.get(paneId);
        if (pump) {
          this.inspectorPumps.delete(paneId);
          this.inspectorSnapshots.delete(paneId);
          stopRetired.push(this.finalizeStoppedPump(pump, []));
        }
      }
      if (stopRetired.length > 0) await Promise.allSettled(stopRetired);
      if (this.closed || this.connectEpoch !== myEpoch || this.coordinator !== coord) return summary;

      this.refreshCoordinatorPaneMappings(JSON.parse(coord.workspaceSnapshotJson()) as WorkspaceSnapshot);

      const activeViews = new Set<string>(summary.spawned_view_panes ?? []);
      const activeMedia = new Set<string>(summary.spawned_media_panes ?? []);
      const activeInspectors = new Set<string>(summary.spawned_inspector_panes ?? []);
      const topo = JSON.parse(coord.snapshotJson()) as CoordinatorSnapshot;
      for (const pid of topo.active_view_pane_ids ?? []) activeViews.add(pid);
      for (const pid of topo.active_media_pane_ids ?? []) activeMedia.add(pid);
      for (const pid of topo.active_inspector_pane_ids ?? []) activeInspectors.add(pid);

      for (const paneId of activeViews) {
        const snap = JSON.parse(coord.viewSnapshotJson(paneId)) as ViewSessionSnapshot;
        const sid = snap.session_id;
        this.coordViewSessionByPaneId.set(paneId, sid);
        this.coordViewPaneBySessionId.set(sid, paneId);
        if (!this.primaryViewSessionId) this.primaryViewSessionId = sid;

        const existingPump = this.viewPumps.get(sid);
        const currentInstanceId = coord.viewPaneInstanceId?.(paneId) ?? null;
        if (existingPump && currentInstanceId && existingPump.expectedInstanceId !== currentInstanceId) {
          this.viewPumps.delete(sid);
          await this.finalizeStoppedPump(existingPump, []);
        }
        if (!this.viewPumps.has(sid)) {
          const pump = this.startCoordinatorRowPump(coord, paneId, sid);
          this.viewSlotTokens.set(sid, ++this.nextSlotToken);
          this.viewPumps.set(sid, pump);
          await this.waitForInitialPublish(pump);
          const viewSnap = this.viewSnapshots.get(sid);
          if (viewSnap?.phase?.phase === "idle" && viewSnap.source_kind !== "subscriptions") {
            try {
              const detached = new Promise<void>((resolve) => {
                this.cancelCoordinatorPageWait = resolve;
              });
              const page = coord
                .dispatchViewJson(paneId, JSON.stringify({ kind: "request_page", direction: { direction: "initial" } }))
                .then((dec) => {
                  if (!this.closed && this.connectEpoch === myEpoch && this.isActivePump(pump)) {
                    return this.waitForDecision(pump, dec);
                  }
                });
              await Promise.race([page, detached]);
            } catch {
              // View stream may still publish after a failed initial request
            } finally {
              this.cancelCoordinatorPageWait = null;
            }
            if (this.closed || this.connectEpoch !== myEpoch || this.coordinator !== coord) return summary;
          }
        }
      }

      for (const paneId of activeMedia) await this.ensureMediaStagePump(paneId);
      for (const paneId of activeInspectors) await this.ensureInspectorPump(paneId);
      return summary;
    });
    this.coordReconcileQueue = run.then(() => undefined, () => undefined);
    return run;
  }

  private computeWorkspaceLayout(bounds: LayoutRect, chrome?: Partial<LayoutChrome>): ComputedLayout {
    const mergedChrome: LayoutChrome = { ...DEFAULT_LAYOUT_CHROME, ...chrome };
    if (this.coordinator && typeof this.coordinator.computeLayoutJson === "function") {
      try {
        return JSON.parse(
          this.coordinator.computeLayoutJson(bounds.width, bounds.height, JSON.stringify(mergedChrome)),
        ) as ComputedLayout;
      } catch {
        // Fall through when no active tab is present
      }
    }
    const ws = this.snapshots.workspace;
    const activeTab = ws.tabs[ws.active_tab_id] ?? Object.values(ws.tabs)[0];
    return computeFallbackLayout(activeTab, bounds, mergedChrome);
  }

  private async dispatchWorkspace(intent: WorkspaceIntent, receipt: DispatchReceipt): Promise<WorkspaceSnapshot> {
    const coord = this.requireCoordinator();
    const pump = this.workspacePump;
    if (!pump) throw new HostCapabilityError("failed_precondition", "Workspace is not connected");
    const decisionRaw = await coord.dispatchWorkspaceJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "WorkspaceSession was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, decisionRaw, receipt);
    await this.syncCoordinatorPanes();
    return this.snapshots.workspace;
  }

  private async settleWorkspaceWork(
    task: HostTaskRef,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<WorkspaceSnapshot | null> {
    const replyKind = typeof reply.kind === "string" ? reply.kind : "";
    if (replyKind === "tab_drained" || replyKind === "all_sessions_drained") {
      throw new HostCapabilityError(
        "permission_denied",
        `Coordinator-owned drain reply "${replyKind}" cannot be settled by host`,
      );
    }
    if (this.hostWork.resolveWorkspaceAck(task, reply)) {
      return this.snapshots.workspace;
    }
    const coord = this.coordinator;
    if (!coord || typeof coord.completeWorkspaceWorkJson !== "function") return null;
    await coord.completeWorkspaceWorkJson(hostTaskRefToWorkerTaskRef(task), JSON.stringify(reply));
    return this.snapshots.workspace;
  }

  private async selectCoordinatorView(viewId: string): Promise<void> {
    const coord = this.requireCoordinator();
    const pump = this.workspacePump;
    if (!pump) throw new HostCapabilityError("failed_precondition", "Workspace is not connected");
    const ws = this.snapshots.workspace;
    const tab = Object.values(ws.tabs).find((t) => t.kind.kind === "independent" && t.kind.view_id === viewId);
    if (tab && tab.tab_id === ws.active_tab_id && !ws.active_fixed_entry) return;
    const intent: WorkspaceIntent = tab
      ? { kind: "select_tab", tab_id: tab.tab_id }
      : { kind: "add_view_tab", tab_id: viewId, view_id: viewId, title: viewId, layout: null, select: true };
    const decisionRaw = await coord.dispatchWorkspaceJson(JSON.stringify(intent));
    if (!this.isActivePump(pump)) throw new HostCapabilityError("cancelled", "Workspace replaced");
    await this.waitForDecision(pump, decisionRaw);
  }

  private async activateCoordinatorView(
    requestedSessionId: string | undefined,
    viewId: string,
    spec: ViewSpec | null,
    context: ViewOpenContext | null,
  ): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    if (!requestedSessionId) await this.selectCoordinatorView(viewId);
    await this.syncCoordinatorPanes();
    if (app !== this.app) throw new HostCapabilityError("cancelled", "View owner changed");
    const active = findFirstViewPaneInWorkspace(this.snapshots.workspace);
    const { pump, paneId } = this.resolveViewPump(requestedSessionId ?? active?.paneId);
    const sid = pump.sessionKey!;
    const current = this.viewSnapshots.get(sid);
    if (!current || current.view_id !== viewId) {
      throw new HostCapabilityError("not_found", "Requested view is not open in the pane");
    }
    if (!requestedSessionId && this.primaryViewSessionId !== sid) {
      this.primaryViewSessionId = sid;
      this.publishLocalOverlay("view", current, sid, true);
    }
    if (spec) {
      const dec = await this.requireCoordinator().dispatchViewJson(
        paneId,
        JSON.stringify({
          kind: "change_query",
          spec: normalizeViewSpec(spec),
          query_override: context?.query_override ?? null,
        }),
      );
      await this.waitForDecision(pump, dec);
    }
    if (!this.isActivePump(pump)) throw new HostCapabilityError("cancelled", "View was closed");
    return this.viewSnapshots.get(sid)!;
  }

  private async activateBatchView(
    sessionId: string,
    batchContext: BatchViewOpenContext,
  ): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    await this.syncCoordinatorPanes();
    if (app !== this.app) throw new HostCapabilityError("cancelled", "View owner changed");
    const { pump, paneId } = this.resolveViewPump(sessionId);
    const coord = this.requireCoordinator();
    const dec =
      typeof coord.openBatchViewJsonInPane === "function"
        ? await coord.openBatchViewJsonInPane(paneId, JSON.stringify(batchContext))
        : await coord.dispatchViewJson(paneId, JSON.stringify({ kind: "set_batch_context", context: batchContext }));
    await this.waitForDecision(pump, dec);
    if (!this.isActivePump(pump)) throw new HostCapabilityError("cancelled", "View was closed");
    return this.viewSnapshots.get(pump.sessionKey!)!;
  }

  private async closeViewSession(sessionId: string): Promise<null> {
    const myCloseToken = ++this.nextSlotToken;
    this.viewSlotTokens.set(sessionId, myCloseToken);
    const existing = this.viewPumps.get(sessionId) ?? null;
    this.viewPumps.delete(sessionId);
    this.viewSnapshots.delete(sessionId);
    if (existing) await this.finalizeStoppedPump(existing, []);
    if (this.viewSlotTokens.get(sessionId) === myCloseToken) {
      if (this.primaryViewSessionId === sessionId) {
        this.primaryViewSessionId = this.viewPumps.keys().next().value ?? null;
      }
      if (existing) {
        this.publishSyntheticReset(
          "view",
          { ...createInitialViewSnapshot(sessionId), phase: { phase: "closed" } },
          sessionId,
          false,
        );
      }
    }
    return null;
  }

  private resolveViewPump(sessionId?: string): { readonly pump: ActivePump; readonly paneId: string } {
    if (sessionId !== undefined) {
      const exact = this.viewPumps.get(sessionId);
      if (exact) {
        return { pump: exact, paneId: this.coordViewPaneBySessionId.get(sessionId) ?? sessionId };
      }
      const mappedSid = this.coordViewSessionByPaneId.get(sessionId);
      if (mappedSid) {
        const byPane = this.viewPumps.get(mappedSid);
        if (byPane) return { pump: byPane, paneId: sessionId };
      }
      throw new HostCapabilityError("not_found", `ViewSession "${sessionId}" is not open`);
    }
    if (this.primaryViewSessionId) {
      const primary = this.viewPumps.get(this.primaryViewSessionId);
      if (primary) {
        const paneId = this.coordViewPaneBySessionId.get(this.primaryViewSessionId) ?? this.primaryViewSessionId;
        return { pump: primary, paneId };
      }
    }
    throw { code: "failed_precondition", message: "No active ViewSession in Web Worker" } satisfies UiError;
  }

  private async dispatchView(
    sessionId: string | undefined,
    intent: WebViewIntent,
    receipt?: DispatchReceipt,
  ): Promise<ViewSessionSnapshot> {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (rawKind === "set_read_only_ceiling" || rawKind === "set_write_authorization") {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only permission intent "${rawKind}" cannot be dispatched from UI thread`,
      );
    }

    const matrix = this.currentCapabilities();
    if (
      (intent.kind === "enter_search" ||
        intent.kind === "submit_search" ||
        intent.kind === "update_search_text") &&
      !matrix.search.allowed
    ) {
      throw {
        code: "failed_precondition",
        message: matrix.search.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_SEARCH,
      } satisfies UiError;
    }
    if (intent.kind === "re_randomize_rule" && !matrix.editView.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }

    if (intent.kind === "set_available_width" && sessionId !== undefined && this.coordinator) {
      let pending = this.pendingViewLayouts.get(sessionId);
      if (
        !pending &&
        !this.viewPumps.has(sessionId) &&
        Object.values(this.snapshots.workspace.tabs).some((tab) =>
          collectWorkspacePanes(tab.root).some(
            (pane) => pane.kind.kind === "view" && pane.kind.session_id === sessionId,
          ),
        )
      ) {
        pending = this.initialPaneSync ?? this.coordReconcileQueue;
        this.pendingViewLayouts.set(sessionId, pending);
      }
      if (pending) {
        const coord = this.coordinator;
        await pending;
        if (this.closed || this.coordinator !== coord) {
          throw new HostCapabilityError("cancelled", "Workspace replaced during view layout");
        }
        this.pendingViewLayouts.delete(sessionId);
      }
    } else if (intent.kind === "set_available_width" && this.viewPumps.size === 0) {
      return (sessionId ? this.viewSnapshots.get(sessionId) : undefined) ?? this.snapshots.view;
    }

    const coord = this.requireCoordinator();
    const { pump, paneId } = this.resolveViewPump(sessionId);
    const dec = await coord.dispatchViewJson(paneId, JSON.stringify(normalizeViewIntentForWire(intent)));
    if (
      this.closed ||
      !this.isActivePump(pump) ||
      (sessionId === undefined && pump.sessionKey !== this.primaryViewSessionId)
    ) {
      throw { code: "cancelled", message: "ViewSession was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec, receipt);
    return (pump.sessionKey ? this.viewSnapshots.get(pump.sessionKey) : undefined) ?? this.snapshots.view;
  }

  private async setViewportAnchor(
    sessionId: string | undefined,
    anchor: ViewportAnchorState,
  ): Promise<ViewSessionSnapshot> {
    if (!sessionId && this.viewPumps.size === 0) return this.snapshots.view;
    const coord = this.requireCoordinator();
    const { pump, paneId } = this.resolveViewPump(sessionId);
    const visibleRowIds =
      anchor.visible_row_ids && anchor.visible_row_ids.length > 0
        ? [...anchor.visible_row_ids]
        : [anchor.first_visible_row_id];
    const dec =
      typeof coord.viewSetViewportAnchor === "function"
        ? await coord.viewSetViewportAnchor(
            paneId,
            anchor.first_visible_row_id ?? null,
            visibleRowIds,
            anchor.pixel_offset ?? null,
          )
        : await coord.dispatchViewJson(
            paneId,
            JSON.stringify({
              kind: "set_visible",
              first_visible_row_id: anchor.first_visible_row_id,
              visible_row_ids: visibleRowIds,
            }),
          );
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ViewSession was replaced or closed during set_viewport_anchor" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec);
    return (pump.sessionKey ? this.viewSnapshots.get(pump.sessionKey) : undefined) ?? this.snapshots.view;
  }

  private async reloadViewDefinition(
    sessionId: string | undefined,
    viewId: string,
  ): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    const coord = this.requireCoordinator();
    const { pump, paneId } = this.resolveViewPump(sessionId);
    if (typeof app.resolveViewReferenceJson === "function") {
      try {
        const resolved = JSON.parse(await app.resolveViewReferenceJson(viewId)) as { readonly spec?: ViewSpec };
        if (resolved.spec) {
          const dec = await coord.dispatchViewJson(
            paneId,
            JSON.stringify({ kind: "change_query", spec: normalizeViewSpec(resolved.spec), query_override: null }),
          );
          if (!this.closed && this.isActivePump(pump)) await this.waitForDecision(pump, dec);
          return (pump.sessionKey ? this.viewSnapshots.get(pump.sessionKey) : undefined) ?? this.snapshots.view;
        }
      } catch {
        // Fall through to apply_refresh
      }
    }
    return this.dispatchView(sessionId, { kind: "apply_refresh" });
  }

  private async dispatchViewRowAction(
    sessionId: string,
    rowId: string,
    actionKey: string,
    commandId?: string,
    payloadJson?: string | null,
    presentedTarget?: {
      readonly rowId: string;
      readonly itemId?: string | null;
      readonly workId?: string | null;
      readonly bindingJson?: string | null;
    },
    receipt?: DispatchReceipt,
  ): Promise<ActionCenterSnapshot> {
    const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[actionKey];
    if (!authoritativeCategory) {
      throw new HostCapabilityError(
        "permission_denied",
        `Row action "${actionKey}" is not allowed by the Web host action allowlist`,
      );
    }
    const matrix = this.currentCapabilities();
    if (authoritativeCategory === "work_write" && !matrix.canWrite) {
      throw new HostCapabilityError("permission_denied", matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
    }
    if (authoritativeCategory === "config_manage" && !matrix.remoteManagement.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      );
    }
    if (authoritativeCategory === "task_control" && !matrix.jobControls.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
      );
    }

    const coord = this.requireCoordinator();
    const { pump: viewPump, paneId } = this.resolveViewPump(sessionId);
    const acPump = this.actionCenterPump;
    if (!acPump) {
      throw { code: "failed_precondition", message: "No active ActionCenter in Web Worker" } satisfies UiError;
    }

    if (presentedTarget) {
      const snapshot = this.viewSnapshots.get(viewPump.sessionKey!);
      const row = snapshot && findRowInView(snapshot, (r) => r.row_id === rowId);
      if (
        !row ||
        presentedTarget.rowId !== rowId ||
        (presentedTarget.itemId != null && presentedTarget.itemId !== row.item_id) ||
        (presentedTarget.workId != null && presentedTarget.workId !== row.work_id) ||
        (presentedTarget.bindingJson != null && presentedTarget.bindingJson !== JSON.stringify(row.binding))
      ) {
        throw new HostCapabilityError("version_changed", "Presented row changed");
      }
    }
    const cmdId = commandId && commandId.trim().length > 0 ? commandId : generateUuidV7();
    if (typeof coord.dispatchViewRowActionInPane === "function") {
      const dec = await coord.dispatchViewRowActionInPane(
        paneId,
        {
          rowId,
          itemId: presentedTarget?.itemId ?? null,
          workId: presentedTarget?.workId ?? null,
          bindingJson: presentedTarget?.bindingJson ?? null,
        },
        actionKey,
        cmdId,
        payloadJson ?? null,
      );
      if (!this.closed && this.isActivePump(acPump)) await this.waitForDecision(acPump, dec, receipt);
    } else {
      const dec = await coord.dispatchViewJson(
        paneId,
        JSON.stringify({
          kind: "run_action",
          action_key: actionKey,
          row_id: rowId,
          command_id: cmdId,
          payload: payloadJson ? JSON.parse(payloadJson) : null,
        }),
      );
      if (!this.closed && this.isActivePump(viewPump)) await this.waitForDecision(viewPump, dec, receipt);
    }
    return this.snapshots.actions;
  }

  private async listViews(): Promise<ListedViewsResult> {
    const app = this.requireApp();
    const parsed = JSON.parse(await app.listViewsJson()) as ListedViewsResult;
    return {
      builtin: (parsed.builtin ?? []).map((item) => ({ ...item, spec: normalizeViewSpec(item.spec) })),
      persisted: (parsed.persisted ?? []).map((rec) => ({ ...rec, spec: normalizeViewSpec(rec.spec) })),
    };
  }

  private async ensureMediaStagePump(paneId: string): Promise<ActivePump> {
    const coord = this.requireCoordinator();
    const currentInstanceId = coord.mediaStageInstanceId?.(paneId) ?? coord.mediaStageSnapshotEnvelope?.(paneId).instanceId ?? null;
    const existing = this.mediaStagePumps.get(paneId);
    if (existing) {
      if (!currentInstanceId || existing.expectedInstanceId === currentInstanceId) return existing;
      this.mediaStagePumps.delete(paneId);
      const oldWatcher = this.mediaWatchers.get(paneId);
      if (oldWatcher) {
        oldWatcher.cancelling = true;
        this.mediaWatchers.delete(paneId);
        this.pendingWatchers.delete(oldWatcher);
        await Promise.resolve(oldWatcher.stream.cancel?.()).then(() => oldWatcher.pump).catch(() => {});
      }
      await this.finalizeStoppedPump(existing, []);
    }

    const pump = this.startCoordinatorEnvelopePump(
      "mediaStage",
      `coord:media_stage:${paneId}`,
      coord.mediaStageStatesJson(paneId),
      currentInstanceId,
      paneId,
    );
    this.mediaStageSlotTokens.set(paneId, ++this.nextSlotToken);
    this.mediaStagePumps.set(paneId, pump);
    if (typeof coord.mediaStageSnapshotEnvelope === "function") {
      this.tryPublishRustEnvelope("mediaStage", normalizeEnvelope(coord.mediaStageSnapshotEnvelope(paneId)), pump);
    } else {
      await this.waitForInitialPublish(pump);
    }
    this.startPendingWatcher(
      coord.mediaStagePendingUpdatesJson?.(paneId),
      () => {
        if (this.coordinator === coord && !this.closed && this.mediaStagePumps.get(paneId) === pump) {
          this.drainMediaStageHostWork(coord, paneId, null, coord.mediaStageInstanceId?.(paneId));
        }
      },
      paneId,
    );
    return pump;
  }

  private async attachCoordinatorMediaStage(paneId: string): Promise<MediaStageSnapshot> {
    const pump = await this.ensureMediaStagePump(paneId);
    return this.mediaStageSnapshots.get(paneId) ?? createInitialMediaStageSnapshot(pump.sessionKey ?? paneId);
  }

  private async dispatchMediaStage(
    paneId: string,
    intent: MediaStageIntent,
    receipt?: DispatchReceipt,
  ): Promise<MediaStageSnapshot> {
    if (intent.kind === "close") {
      await this.closeMediaStage(paneId);
      return createRevokedMediaStageSnapshot(paneId, null, true);
    }
    const coord = this.requireCoordinator();
    const pump = await this.ensureMediaStagePump(paneId);
    const dec = await coord.dispatchMediaStageJson(paneId, JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "MediaStageSession was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec, receipt);
    return this.mediaStageSnapshots.get(paneId) ?? createInitialMediaStageSnapshot(paneId);
  }

  private async openMediaSequenceFromView(
    paneId: string,
    sessionId: string,
    rowId: string,
    memberIndex: number | null,
  ): Promise<MediaStageSnapshot> {
    const { pump: view } = this.resolveViewPump(sessionId);
    await this.syncCoordinatorPanes();
    if (!this.isActivePump(view)) throw new HostCapabilityError("cancelled", "View was replaced");
    const stage = this.mediaStagePumps.get(paneId);
    if (!stage) throw new HostCapabilityError("not_found", "Media pane is not active");
    const snapshot = this.mediaStageSnapshots.get(paneId);
    const target = snapshot?.current_target;
    if (
      !snapshot ||
      !target ||
      target.row_id !== rowId ||
      target.session_id !== view.sessionKey ||
      (memberIndex != null && memberIndex !== snapshot.member_index)
    ) {
      throw new HostCapabilityError("failed_precondition", "Media sequence was not opened by the coordinator");
    }
    return snapshot;
  }

  private async closeMediaStage(paneId: string): Promise<null> {
    const myCloseToken = ++this.nextSlotToken;
    this.mediaStageSlotTokens.set(paneId, myCloseToken);
    const watcher = this.mediaWatchers.get(paneId);
    if (watcher) {
      watcher.cancelling = true;
      this.mediaWatchers.delete(paneId);
      this.pendingWatchers.delete(watcher);
      await Promise.resolve(watcher.stream.cancel?.()).then(() => watcher.pump).catch(() => {});
    }
    const existing = this.mediaStagePumps.get(paneId) ?? null;
    this.mediaStagePumps.delete(paneId);
    this.mediaStageSnapshots.delete(paneId);
    this.hostWork.clearMediaPaneTracking(paneId);
    if (existing) await this.finalizeStoppedPump(existing, []);
    if (this.mediaStageSlotTokens.get(paneId) === myCloseToken) {
      this.publishSyntheticReset("mediaStage", createRevokedMediaStageSnapshot(paneId, null, true), paneId);
    }
    return null;
  }

  private async settleMediaStageWork(
    paneId: string,
    task: HostTaskRef,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<MediaStageSnapshot | null> {
    if (this.hostWork.resolveMediaAck(task, reply)) {
      return this.mediaStageSnapshots.get(paneId) ?? null;
    }
    const coord = this.coordinator;
    if (!coord) return null;
    await coord.completeMediaStageWorkJson(paneId, hostTaskRefToWorkerTaskRef(task), JSON.stringify(reply));
    return this.mediaStageSnapshots.get(paneId) ?? null;
  }

  private readMediaStageChunk(
    paneId: string,
    mediaGeneration: MediaStageSnapshot["media_generation"],
    offset: number,
    length: number,
  ): Promise<MediaStageChunkResult> {
    const coord = this.requireCoordinator();
    const pump = this.mediaStagePumps.get(paneId);
    const snapshot = this.mediaStageSnapshots.get(paneId);
    if (!pump || !snapshot) {
      throw new HostCapabilityError("not_found", `MediaStage "${paneId}" has no active media`);
    }
    return readMediaStageChunkFromCoordinator({
      coord,
      paneId,
      expectedInstanceId: this.getOrCreateCursor("mediaStage", paneId).rustInstanceId,
      snapshot,
      mediaGeneration,
      offset,
      length,
      ...(this.backend.releaseReference ? { releaseReference: this.backend.releaseReference } : {}),
    });
  }

  private loadMediaStageAsset(
    paneId: string,
    mediaGeneration: MediaStageSnapshot["media_generation"],
    maxBytes = 64 * 1024 * 1024,
  ): Promise<MediaStageAssetResult> {
    const coord = this.requireCoordinator();
    const pump = this.mediaStagePumps.get(paneId);
    const snapshot = this.mediaStageSnapshots.get(paneId);
    if (!pump || !snapshot) {
      throw new HostCapabilityError("not_found", `MediaStage "${paneId}" has no active media`);
    }
    return loadMediaStageAssetFromCoordinator({
      coord,
      paneId,
      expectedInstanceId: this.getOrCreateCursor("mediaStage", paneId).rustInstanceId,
      snapshot,
      mediaGeneration,
      maxBytes,
      isStillCurrent: () => {
        const cur = this.mediaStageSnapshots.get(paneId);
        return (
          !this.closed &&
          this.isActivePump(pump) &&
          cur != null &&
          String(cur.media_generation) === String(mediaGeneration) &&
          cur.active_media_generation != null &&
          String(cur.active_media_generation) === String(mediaGeneration)
        );
      },
      isClosed: () => this.closed,
      ...(this.backend.releaseReference ? { releaseReference: this.backend.releaseReference } : {}),
    });
  }

  private async ensureInspectorPump(paneId?: string): Promise<ActivePump> {
    const targetPaneId = paneId ?? this.primaryInspectorPaneId;
    const coord = this.requireCoordinator();
    const currentInstanceId =
      coord.inspectorPaneInstanceId?.(targetPaneId) ??
      coord.inspectorSnapshotEnvelope?.(targetPaneId).instanceId ??
      null;
    const existing = this.inspectorPumps.get(targetPaneId);
    if (existing) {
      if (!currentInstanceId || existing.expectedInstanceId === currentInstanceId) return existing;
      this.inspectorPumps.delete(targetPaneId);
      await this.finalizeStoppedPump(existing, []);
    }
    const pump = this.startCoordinatorEnvelopePump(
      "inspector",
      `coord:inspector:${targetPaneId}`,
      coord.inspectorStatesJson(targetPaneId),
      currentInstanceId,
      targetPaneId,
    );
    this.inspectorPumps.set(targetPaneId, pump);
    if (typeof coord.inspectorSnapshotEnvelope === "function") {
      this.tryPublishRustEnvelope("inspector", normalizeEnvelope(coord.inspectorSnapshotEnvelope(targetPaneId)), pump);
    } else {
      await this.waitForInitialPublish(pump);
    }
    return pump;
  }

  private async dispatchInspector(
    paneId: string | undefined,
    intent: InspectorIntent,
    receipt: DispatchReceipt,
  ): Promise<InspectorSnapshot> {
    const coord = this.requireCoordinator();
    const pump = await this.ensureInspectorPump(paneId);
    const targetPaneId = pump.sessionKey ?? this.primaryInspectorPaneId;
    const dec = await coord.dispatchInspectorJson(targetPaneId, JSON.stringify(normalizeInspectorIntentForWire(intent)));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "InspectorSession was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec, receipt);
    return this.inspectorSnapshots.get(targetPaneId) ?? this.snapshots.inspector;
  }

  private async closeInspectorPane(paneId: string): Promise<null> {
    const existing = this.inspectorPumps.get(paneId) ?? null;
    this.inspectorPumps.delete(paneId);
    this.inspectorSnapshots.delete(paneId);
    if (existing) await this.finalizeStoppedPump(existing, []);
    return null;
  }

  private lookupWorkRatingContext(workId: string): WorkRatingContext | null {
    const raw = this.coordinator?.resolveWorkRatingContextJson(workId);
    if (typeof raw !== "string" || raw.length === 0) return null;
    const parsed = JSON.parse(raw) as WorkRatingContext;
    return hasNonEmptyVersion(parsed.expected_version)
      ? { ...parsed, work_id: workId, expected_version: normalizeItemVersion(parsed.expected_version) }
      : null;
  }

  private async openMediaFromView(
    tabId: string,
    viewPaneId: string,
    target: MediaOpenTarget,
  ): Promise<string | null> {
    const coord = this.requireCoordinator();
    const mediaPaneId = await coord.openMediaFromViewJson(tabId, viewPaneId, JSON.stringify(target));
    if (coord !== this.coordinator) throw new HostCapabilityError("cancelled", "Coordinator replaced");
    await this.syncCoordinatorPanes();
    if (coord !== this.coordinator) throw new HostCapabilityError("cancelled", "Coordinator replaced");
    return mediaPaneId ?? null;
  }

  private async reportPaneThumbnailRange(
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad: number,
    derivationKind: ThumbnailDerivationKind,
    pixelTier: ThumbnailPixelTier,
  ): Promise<null> {
    const coord = this.requireCoordinator();
    await coord.reportPaneThumbnailRange(
      paneId,
      visibleStart,
      visibleEnd,
      prefetchPad,
      JSON.stringify(derivationKind),
      JSON.stringify(pixelTier),
    );
    return null;
  }

  private async loadListColumnPreferences(viewKey: string): Promise<ListColumnPreferences | null> {
    const app = this.app;
    if (app && typeof app.loadListColumnPreferencesJson === "function") {
      const raw = await app.loadListColumnPreferencesJson(viewKey);
      return raw ? (JSON.parse(raw) as ListColumnPreferences) : null;
    }
    if (this.commandJournal && typeof this.commandJournal.loadColumnPreferencesJson === "function") {
      const raw = await this.commandJournal.loadColumnPreferencesJson(viewKey);
      return raw ? (JSON.parse(raw) as ListColumnPreferences) : null;
    }
    return null;
  }

  private async saveListColumnPreferences(viewKey: string, prefs: ListColumnPreferences): Promise<null> {
    const app = this.app;
    if (app && typeof app.saveListColumnPreferencesJson === "function") {
      await app.saveListColumnPreferencesJson(viewKey, JSON.stringify(prefs));
      return null;
    }
    if (this.commandJournal && typeof this.commandJournal.saveColumnPreferencesJson === "function") {
      await this.commandJournal.saveColumnPreferencesJson(viewKey, JSON.stringify(prefs));
      return null;
    }
    throw new HostCapabilityError("unsupported", "Rust OPFS SQLite column preferences binding unavailable");
  }

  private async listPendingOrdinaryCommands(): Promise<readonly OrdinaryJournalEntry[]> {
    if (!this.activeWorkspaceId || !this.commandJournal) return [];
    const raw = await this.commandJournal.loadOrdinaryJson(this.activeWorkspaceId);
    return raw ? (JSON.parse(raw) as OrdinaryJournalEntry[]) : [];
  }

  private async findPendingSaveAsByCommandId(commandId: string): Promise<unknown | null> {
    const identity = this.app?.saveAsLibraryIdentity?.();
    if (!identity || !this.commandJournal?.findSaveAsByCommandIdJson) return null;
    const raw = await this.commandJournal.findSaveAsByCommandIdJson(identity, commandId);
    return raw ? (JSON.parse(raw) as unknown) : null;
  }

  private validateActionIntentGate(intent: ActionIntent): void {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (rawKind === "set_read_only_ceiling") {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only permission intent "${rawKind}" cannot be dispatched from UI thread`,
      );
    }
    const matrix = this.currentCapabilities();
    if (intent.kind === "rate_work" || intent.kind === "dispatch_undo") {
      if (!matrix.rateWork.allowed) {
        throw new HostCapabilityError("permission_denied", matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
      }
      return;
    }
    if (intent.kind === "dispatch") {
      const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
      if (!authoritativeCategory) {
        throw new HostCapabilityError(
          "permission_denied",
          `Action "${intent.action_key}" is not allowed by the Web host action allowlist`,
        );
      }
      if (authoritativeCategory === "work_write" && !matrix.canWrite) {
        throw new HostCapabilityError("permission_denied", matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
      }
      if (authoritativeCategory === "config_manage" && !matrix.remoteManagement.allowed) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
        );
      }
      if (authoritativeCategory === "task_control" && !matrix.jobControls.allowed) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
        );
      }
      if (intent.category !== authoritativeCategory) {
        throw new HostCapabilityError(
          "invalid_argument",
          `Action "${intent.action_key}" requires category "${authoritativeCategory}", got "${intent.category}"`,
        );
      }
    }
  }

  private async dispatchAction(
    intent: ActionIntent,
    receipt: DispatchReceipt,
  ): Promise<ActionCenterSnapshot> {
    this.validateActionIntentGate(intent);
    const coord = this.requireCoordinator();
    const pump = this.actionCenterPump;
    if (!pump) throw { code: "failed_precondition", message: "No active ActionCenter in Web Worker" } satisfies UiError;
    const dec = await coord.dispatchActionJson(JSON.stringify(normalizeActionIntentForWire(intent)));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ActionCenter was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec, receipt);
    return this.snapshots.actions;
  }

  private startViewEditorPump(handle: WorkerViewEditorSessionHandle): ActivePump {
    const initial = normalizeEnvelope(handle.snapshot());
    const handleId = this.allocateHandleId("editor");
    const stream = handle.states();
    const entry: ActivePump = {
      domain: "editor",
      name: "view_editor",
      handleId,
      expectedInstanceId: initial.instanceId,
      usesRowStream: false,
      stream,
      closeHandle: () => handle.close(),
      releaseTarget: handle,
      waiters: new Set(),
      ended: false,
      cancelling: false,
      pump: Promise.resolve(),
    };
    const wakeAll = () => {
      for (const wake of entry.waiters) wake();
      entry.waiters.clear();
    };
    entry.pump = (async () => {
      try {
        for await (const frame of stream) {
          if (entry.cancelling || this.closed || !this.isActivePump(entry)) break;
          this.tryPublishRustEnvelope("editor", normalizeEnvelope(frame), entry);
          wakeAll();
        }
      } catch (error) {
        if (entry.cancelling || this.closed || !this.isActivePump(entry)) return;
        if (this.backend.isCancelledError?.(error)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) await this.applyRevocation("unauthorized", uiError);
      } finally {
        entry.ended = true;
        wakeAll();
      }
    })();
    return entry;
  }

  private async openViewEditor(existingViewId: string | null): Promise<ViewEditorSnapshot> {
    const app = this.requireApp();
    const matrix = this.currentCapabilities();
    if (!matrix.editView.allowed) {
      throw new HostCapabilityError("permission_denied", matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
    }
    const myEpoch = this.connectEpoch;
    const mySlotToken = ++this.nextSlotToken;
    this.editorSlotToken = mySlotToken;
    if (this.viewEditorPump) {
      const old = this.viewEditorPump;
      this.viewEditorPump = null;
      this.viewEditorHandle = null;
      await this.stopOwnedPump(old, [], []);
    }
    if (this.closed || this.connectEpoch !== myEpoch || this.app !== app || this.editorSlotToken !== mySlotToken) {
      throw { code: "cancelled", message: "ViewEditor open was superseded or closed" } satisfies UiError;
    }
    const handle = await app.openViewEditor(existingViewId, matrix.publishMounts.allowed);
    if (this.closed || this.connectEpoch !== myEpoch || this.app !== app || this.editorSlotToken !== mySlotToken) {
      await handle.close().catch(() => {});
      this.backend.releaseReference?.(handle);
      throw { code: "cancelled", message: "ViewEditor open was superseded or closed" } satisfies UiError;
    }
    const pump = this.startViewEditorPump(handle);
    this.viewEditorPump = pump;
    this.viewEditorHandle = handle;
    this.tryPublishRustEnvelope("editor", normalizeEnvelope(handle.snapshot()), pump);
    if (!this.snapshots.editor) {
      throw { code: "internal", message: "ViewEditor returned null snapshot" } satisfies UiError;
    }
    return this.snapshots.editor;
  }

  private async reconcilePendingSaveAs(): Promise<ViewEditorSnapshot | null> {
    const matrix = this.currentCapabilities();
    if (!matrix.editView.allowed) {
      throw new HostCapabilityError("permission_denied", matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
    }
    if (!this.viewEditorPump || !this.viewEditorHandle) {
      await this.openViewEditor(null);
    }
    const pump = this.viewEditorPump;
    const handle = this.viewEditorHandle;
    if (!pump || !handle) return null;
    const env = normalizeEnvelope(
      typeof handle.reconcilePendingSaveAs === "function"
        ? await handle.reconcilePendingSaveAs()
        : await handle.dispatchJson(JSON.stringify({ kind: "reconcile_pending_save_as" })),
    );
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ViewEditor was replaced or closed during reconcile" } satisfies UiError;
    }
    await this.waitForEnvelopeRevision(pump, env);
    return this.snapshots.editor;
  }

  private async retryPendingSaveAs(): Promise<ViewEditorSnapshot | null> {
    const matrix = this.currentCapabilities();
    if (!matrix.editView.allowed) {
      throw new HostCapabilityError("permission_denied", matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
    }
    const pump = this.viewEditorPump;
    const handle = this.viewEditorHandle;
    if (!pump || !handle) {
      throw { code: "failed_precondition", message: "No active ViewEditorSession in Web Worker" } satisfies UiError;
    }
    const env = normalizeEnvelope(
      typeof handle.retryPendingSaveAs === "function"
        ? await handle.retryPendingSaveAs()
        : await handle.dispatchJson(JSON.stringify({ kind: "retry_pending_save_as" })),
    );
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ViewEditor was replaced or closed during retry" } satisfies UiError;
    }
    await this.waitForEnvelopeRevision(pump, env);
    return this.snapshots.editor;
  }

  private async closeViewEditor(): Promise<null> {
    const myCloseToken = ++this.nextSlotToken;
    this.editorSlotToken = myCloseToken;
    const old = this.viewEditorPump;
    this.viewEditorPump = null;
    this.viewEditorHandle = null;
    if (old) await this.stopOwnedPump(old, [], []);
    if (this.editorSlotToken === myCloseToken) {
      this.publishSyntheticReset("editor", null);
    }
    return null;
  }

  private async dispatchEditor(
    intent: ViewEditorIntent,
    receipt: DispatchReceipt,
  ): Promise<ViewEditorSnapshot | null> {
    if (intent.kind === "set_permissions" || intent.kind === "set_read_only_ceiling") {
      throw new HostCapabilityError(
        "permission_denied",
        `Host-only permission intent "${intent.kind}" cannot be dispatched from UI thread`,
      );
    }
    const matrix = this.currentCapabilities();
    if (intent.kind === "set_mount" && intent.mount?.publish && !matrix.publishMounts.allowed) {
      throw new HostCapabilityError("permission_denied", matrix.publishMounts.reason ?? WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH);
    }
    if (isWriteEditorIntent(intent) && !matrix.editView.allowed) {
      throw new HostCapabilityError("permission_denied", matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE);
    }
    if (intent.kind === "cancel") return this.closeViewEditor();
    if (intent.kind === "reconcile_pending_save_as") return this.reconcilePendingSaveAs();
    if (intent.kind === "retry_pending_save_as") return this.retryPendingSaveAs();
    const pump = this.viewEditorPump;
    const handle = this.viewEditorHandle;
    if (!pump || !handle) {
      throw { code: "failed_precondition", message: "No active ViewEditorSession in Web Worker" } satisfies UiError;
    }
    const env = normalizeEnvelope(await handle.dispatchJson(JSON.stringify(normalizeEditorIntentForWire(intent))));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ViewEditorSession was replaced or closed during dispatch" } satisfies UiError;
    }
    receipt.decisionJson = env.decisionJson ?? null;
    await this.waitForEnvelopeRevision(pump, env);
    return this.snapshots.editor;
  }

  private async dispatchActivity(intent: ActivityIntent): Promise<ActivitySnapshot> {
    if (intent.kind === "set_management_capabilities" || intent.kind === "set_node_id") {
      throw new HostCapabilityError("permission_denied", `Host-only intent "${intent.kind}" cannot be dispatched from UI thread`);
    }
    const matrix = this.currentCapabilities();
    const mgmt = this.management;
    if (!mgmt || !matrix.activityAvailable) {
      throw new HostCapabilityError("unsupported", matrix.activity.reason ?? WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE);
    }
    const isControl = intent.kind === "pause_job" || intent.kind === "resume_job" || intent.kind === "cancel_job";
    if (isControl && (this.currentReadOnlyCeiling || !matrix.jobControls.allowed)) {
      throw new HostCapabilityError(
        "permission_denied",
        this.currentReadOnlyCeiling
          ? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE
          : (matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT),
      );
    }
    try {
      await mgmt.handle.dispatchActivityJson(JSON.stringify(intent));
    } catch (error) {
      const classified = classifyError(error);
      throw new HostCapabilityError(classified.code, sanitizeManagementUiError(classified.code).message);
    }
    if (this.closed || this.management !== mgmt) {
      throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
    }
    const targetRev = mgmt.handle.snapshotEnvelope?.().revision;
    if (targetRev !== undefined) {
      await waitForManagementRevision(mgmt, targetRev, () => !this.closed && this.management === mgmt);
      if (this.closed || this.management !== mgmt) {
        throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
      }
    }
    return this.snapshots.activity;
  }

  private async dispatchSubscriptions(intent: SubscriptionOpsIntent): Promise<SubscriptionOpsSnapshot> {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (
      rawKind === "set_node_id" ||
      rawKind === "set_management_capabilities" ||
      rawKind === "set_read_only_ceiling" ||
      rawKind === "set_permissions" ||
      rawKind === "set_write_authorization"
    ) {
      throw new HostCapabilityError("permission_denied", `Host-only intent "${rawKind}" cannot be dispatched from UI thread`);
    }
    const matrix = this.currentCapabilities();
    const mgmt = this.management;
    if (isMutatingSubscriptionIntent(intent) && (!matrix.remoteManagement.allowed || !matrix.canWrite || this.currentReadOnlyCeiling || !mgmt)) {
      throw new HostCapabilityError(
        "permission_denied",
        !matrix.remoteManagement.allowed
          ? (matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT)
          : !matrix.canWrite || this.currentReadOnlyCeiling
            ? (matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE)
            : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
      );
    }
    if (!mgmt) {
      throw new HostCapabilityError("unavailable", matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT);
    }
    try {
      await mgmt.handle.dispatchSubscriptionsJson(
        JSON.stringify(normalizeSubscriptionIntentForWire(intent)),
      );
    } catch (error) {
      const classified = classifyError(error);
      throw new HostCapabilityError(classified.code, sanitizeManagementUiError(classified.code).message);
    }
    if (this.closed || this.management !== mgmt) {
      throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
    }
    const targetRev = mgmt.handle.snapshotEnvelope?.().revision;
    if (targetRev !== undefined) {
      await waitForManagementRevision(mgmt, targetRev, () => !this.closed && this.management === mgmt);
      if (this.closed || this.management !== mgmt) {
        throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
      }
    }
    return this.snapshots.subscriptions;
  }

  private async dispatchRoutes(intent: RouteOpsIntent): Promise<RouteOpsSnapshot> {
    const rawKind = (intent as { readonly kind?: string }).kind;
    if (
      rawKind === "set_node_id" ||
      rawKind === "set_management_capabilities" ||
      rawKind === "set_read_only_ceiling" ||
      rawKind === "set_permissions" ||
      rawKind === "set_write_authorization"
    ) {
      throw new HostCapabilityError("permission_denied", `Host-only intent "${rawKind}" cannot be dispatched from UI thread`);
    }
    const matrix = this.currentCapabilities();
    const mgmt = this.management;
    if (isMutatingRouteIntent(intent) && (!matrix.remoteManagement.allowed || !matrix.canWrite || this.currentReadOnlyCeiling || !mgmt)) {
      throw new HostCapabilityError(
        "permission_denied",
        !matrix.remoteManagement.allowed
          ? (matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT)
          : !matrix.canWrite || this.currentReadOnlyCeiling
            ? (matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.REMOTE_READONLY_WRITE)
            : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_TOKEN_REQUIRED,
      );
    }
    if (!mgmt) {
      throw new HostCapabilityError("unavailable", matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_REMOTE_MANAGEMENT);
    }
    try {
      await mgmt.handle.dispatchRoutesJson(JSON.stringify(intent));
    } catch (error) {
      const classified = classifyError(error);
      throw new HostCapabilityError(classified.code, sanitizeManagementUiError(classified.code).message);
    }
    if (this.closed || this.management !== mgmt) {
      throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
    }
    const targetRev = mgmt.handle.snapshotEnvelope?.().revision;
    if (targetRev !== undefined) {
      await waitForManagementRevision(mgmt, targetRev, () => !this.closed && this.management === mgmt);
      if (this.closed || this.management !== mgmt) {
        throw { code: "cancelled", message: "PortableManagement was replaced or closed" } satisfies UiError;
      }
    }
    return this.snapshots.routes;
  }

  private async dispatchThumbnails(
    intent: Readonly<Record<string, unknown>>,
    receipt: DispatchReceipt,
  ): Promise<ThumbnailWindowSnapshotLike | null> {
    const coord = this.requireCoordinator();
    const pump = this.thumbnailsPump;
    if (!pump) throw { code: "failed_precondition", message: "No active Thumbnails session in Web Worker" } satisfies UiError;
    const dec = await coord.dispatchThumbnailsJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "Thumbnails session was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec, receipt);
    return this.snapshots.thumbnails;
  }

  private async dispatchConnection(
    intent: ConnectionIntent,
    receipt: DispatchReceipt,
  ): Promise<ConnectionSnapshot> {
    if (intent.kind === "disconnect") return this.disconnect("offline", intent.reason);
    const coord = this.requireCoordinator();
    const pump = this.connectionPump;
    if (!pump) throw { code: "failed_precondition", message: "No active ConnectionSession in Web Worker" } satisfies UiError;
    const dec = await coord.dispatchConnectionJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ConnectionSession was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForDecision(pump, dec, receipt);
    return this.snapshots.connection;
  }

  private async openMediaTarget(target: MediaOpenTargetRequest): Promise<MediaOpenTargetResult> {
    const matrix = this.currentCapabilities();
    if (!matrix.playback.allowed) {
      throw new HostCapabilityError("permission_denied", matrix.playback.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_PLAYBACK);
    }
    const app = this.requireApp();
    if (typeof app.openMediaTarget !== "function") {
      throw new HostCapabilityError("unsupported", WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE);
    }
    const { normalizedSize, uniffiTarget } = buildUniFfiMediaOpenTarget(target);
    const myEpoch = this.connectEpoch;
    const handle = await app.openMediaTarget(uniffiTarget);
    if (this.closed || this.connectEpoch !== myEpoch || this.app !== app) {
      await closeRetainedMediaHandle({ id: -1, handle }, [], [], this.backend.releaseReference);
      throw { code: "cancelled", message: "Connection changed or closed while opening media target" } satisfies UiError;
    }
    const previous = this.activeMediaHandle;
    const mediaHandleId = ++this.mediaHandleCounter;
    this.activeMediaHandle = { id: mediaHandleId, handle };
    if (previous) {
      const cleanupErrors: string[] = [];
      await closeRetainedMediaHandle(previous, cleanupErrors, [], this.backend.releaseReference);
      if (cleanupErrors.length > 0) throw { code: "internal", message: cleanupErrors.join("; ") } satisfies UiError;
    }
    return { ...target, expectedSize: normalizedSize, mode: this.meta.mode, mediaHandleId };
  }

  private async closeMediaTarget(): Promise<null> {
    const current = this.activeMediaHandle;
    this.activeMediaHandle = null;
    if (!current) return null;
    const errors: string[] = [];
    await closeRetainedMediaHandle(current, errors, [], this.backend.releaseReference);
    if (errors.length > 0) throw { code: "internal", message: errors.join("; ") } satisfies UiError;
    return null;
  }

  close(): Promise<WorkerCloseReport> {
    if (this.closingPromise) return this.closingPromise;
    this.closed = true;

    this.closingPromise = (async () => {
      const errors: string[] = [];
      const drainedSessions: string[] = [];
      const prevViewIds = Array.from(this.viewSnapshots.keys());
      const prevMediaPaneIds = Array.from(this.mediaStageSnapshots.keys());
      const prevInspectorPaneIds = Array.from(this.inspectorSnapshots.keys());

      let smoke: WorkerCloseReport["smoke"];
      if (import.meta.env.MODE === "ui-smoke") {
        smoke = { ui_clean: false, library_clean: false, ack: false, bundle: [] };
        if (this.coordinator?.finishUiSmokeRecording) {
          try {
            smoke.bundle = Array.from(await this.coordinator.finishUiSmokeRecording());
          } catch (error) {
            smoke.recording_error = String(error);
          }
        }
      }

      this.connectEpoch += 1;
      const detached = this.detachActiveResources();
      this.flushPendingSnapshots();
      if (this.inFlightOpenLibrary) await this.inFlightOpenLibrary.catch(() => {});
      await this.teardownDetachedResources(detached, errors, drainedSessions, smoke);
      while (this.activeTeardowns.size > 0) {
        this.hostWork.cancelAllPendingAcks();
        await Promise.allSettled(Array.from(this.activeTeardowns));
      }
      this.hostWork.cancelAllPendingAcks();
      this.hostWork.resetForNewConnection();

      let wasmClosed = false;
      try {
        await this.backend.closeWasmRuntime();
        wasmClosed = true;
      } catch (error) {
        errors.push(`wasm runtime close failed: ${String(error)}`);
      }

      this.publishClearedSnapshots("offline", null, true, prevViewIds, prevMediaPaneIds, prevInspectorPaneIds);
      const clean = errors.length === 0 && (wasmClosed || !this.wasmInitialized);
      if (smoke) smoke.ack &&= clean && wasmClosed;
      return { clean, errors, drainedSessions, wasmClosed, ...(smoke ? { smoke } : {}) };
    })();

    return this.closingPromise;
  }
}
