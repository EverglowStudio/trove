/**
 * Main-thread typed RPC client, immutable `StoreAdapter<T>` bridge, and
 * host-agnostic `TroveHostClient` factory over the Dedicated Web Worker
 * (`trove.worker.ts`).
 *
 * Strictly zero WASM, SQLite, or business state machines on the main thread:
 * all snapshots come from Rust `trove-ui` sessions hosted inside the Dedicated
 * Web Worker and are consumed via `useSyncExternalStore` (`StoreAdapter<T>`).
 */

import { applyDisplayPatch } from "./row-frames.ts";
import { createMemoryStoreAdapter } from "@trove/components";
import type { StarRating, StoreAdapter, WritableStoreAdapter } from "@trove/components";
import { normalizeItemVersion, normalizeUndoToken } from "@trove/panels";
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
  ItemVersion,
  LayoutChrome,
  LayoutRect,
  ListColumnPreferences,
  MediaOpenTarget,
  MediaStageIntent,
  MediaStageSnapshot,
  RouteOpsIntent,
  RouteOpsSnapshot,
  RowActionTarget,
  U64String,
  SubscriptionOpsIntent,
  SubscriptionOpsSnapshot,
  ThumbnailDerivationKind,
  ThumbnailPixelTier,
  TroveHostCapabilities,
  TroveHostClient,
  UiError,
  UndoToken,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewOpenContext,
  ViewRow,
  ViewSessionSnapshot,
  ViewSpec,
  ViewportAnchorState,
  WorkRatingContext,
  WorkspaceIntent,
  WorkspaceSnapshot,
} from "@trove/panels";
import {
  createRevokedActivitySnapshot,
  createRevokedConnectionSnapshot,
  createRevokedInspectorSnapshot,
  createRevokedMediaStageSnapshot,
  createRevokedRoutesSnapshot,
  createRevokedSubscriptionsSnapshot,
  createRevokedViewSnapshot,
  createRevokedWorkspaceSnapshot,
  resolveWebCapabilities,
  toTroveHostCapabilities,
} from "../capabilities.ts";
import type { WebCapabilityMatrix } from "../capabilities.ts";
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
  normalizeLosslessU64,
} from "./protocol.ts";
import type {
  HostTaskRef,
  HttpsRemoteConnectConfig,
  ListedViewsResult,
  MediaOpenTargetInput,
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  MediaStageAssetResult,
  MediaStageChunkResult,
  OpfsLocalConnectConfig,
  OrdinaryJournalEntry,
  SnapshotDomain,
  SnapshotPushMessage,
  ThumbnailAssetPushMessage,
  ThumbnailKeyLike,
  ThumbnailRequestLike,
  ThumbnailWindowSnapshotLike,
  UiWorkerTransport,
  WebRuntimeSessionMeta,
  WebViewIntent,
  WorkerCloseReport,
  WorkerConnectConfig,
  WorkerFactPushMessage,
  WorkerOutboundMessage,
  WorkerRequest,
  WorkerSnapshotMap,
} from "./protocol.ts";
import { TroveWorkerRuntime } from "./runtime.ts";
import type { TroveWorkerRuntimeOptions, WorkerWasmBackend } from "./runtime.ts";

export interface WebWorkerClientStatus {
  readonly closed: boolean;
  readonly failed: boolean;
  readonly busy: boolean;
  readonly meta: WebRuntimeSessionMeta;
  readonly capabilities: WebCapabilityMatrix;
  readonly lastError: UiError | null;
  readonly lastCloseReport: WorkerCloseReport | null;
}

export class WorkerRpcError extends Error {
  readonly code: UiError["code"];
  readonly retryable: boolean;

  constructor(error: UiError) {
    super(error.message);
    this.name = "WorkerRpcError";
    this.code = error.code;
    this.retryable = Boolean(error.retryable);
  }
}

/** The exact Rust decision JSON belongs only to its initiating RPC.
 * Keep u64 revisions lossless and leave domain-specific facts to the caller. */
export type DecisionReceiver = (decisionJson: string | null) => void;

interface PendingRpc {
  readonly resolve: (value: unknown, decisionJson: string | null) => void;
  readonly reject: (error: unknown) => void;
}

interface ClientDomainCursor {
  handleId: number;
  rustInstanceId: string | null;
  rustSequence: bigint;
  generation: bigint;
  revision: bigint;
  overlaySeq: number;
}

let commandCounter = 0;
function nextCommandId(prefix: string): string {
  commandCounter += 1;
  return `${prefix}-${Date.now()}-${commandCounter}`;
}

export function formatThumbnailKey(key: ThumbnailKeyLike): string {
  return `${key.file_hash}:${key.derivation_kind}:${key.pixel_tier}`;
}

function makeCursorKey(domain: SnapshotDomain, sessionKey?: string): string {
  return sessionKey ? `${domain}:${sessionKey}` : domain;
}

function createEmptyCursor(): ClientDomainCursor {
  return { handleId: 0, rustInstanceId: null, rustSequence: -1n, generation: -1n, revision: -1n, overlaySeq: -1 };
}

function createEmptyComputedLayout(bounds: LayoutRect): ComputedLayout {
  return {
    content_bounds: bounds,
    panes: {},
    dividers: [],
    degradation: {
      any_search_collapsed: false,
      any_list_columns_collapsed: false,
      any_ancestor_columns_collapsed: false,
      stacked_subtrees: [],
    },
  };
}

/**
 * Create a browser `UiWorkerTransport` backed by a real Dedicated Web Worker
 * (`new Worker(new URL("./trove.worker.ts", import.meta.url), { type: "module" })`).
 */
export function createDedicatedWorkerTransport(
  workerFactory?: () => Worker,
): UiWorkerTransport {
  const worker = workerFactory
    ? workerFactory()
    : new Worker(new URL("./trove.worker.ts", import.meta.url), { type: "module" });

  return {
    postMessage: (message) => worker.postMessage(message),
    onMessage: (listener) => {
      const handler = (event: MessageEvent<WorkerOutboundMessage>) => {
        listener(event.data);
      };
      worker.addEventListener("message", handler);
      return () => worker.removeEventListener("message", handler);
    },
    onError: (listener) => {
      const onErr = (event: ErrorEvent) => {
        listener(
          event.error instanceof Error
            ? event.error
            : new Error(event.message || "Fatal Web Worker error"),
        );
      };
      const onMsgErr = () => {
        listener(new Error("Web Worker message serialization/deserialization failed (messageerror)"));
      };
      worker.addEventListener("error", onErr);
      worker.addEventListener("messageerror", onMsgErr);
      return () => {
        worker.removeEventListener("error", onErr);
        worker.removeEventListener("messageerror", onMsgErr);
      };
    },
    terminate: () => worker.terminate(),
  };
}

/**
 * Create a deterministic in-memory `UiWorkerTransport` running `TroveWorkerRuntime`
 * asynchronously over microtasks — enables full end-to-end Worker RPC, snapshot,
 * host-work settlement, and fatal-worker-error tests in Bun.
 */
export function createInMemoryWorkerTransport(
  backend: WorkerWasmBackend,
  options: TroveWorkerRuntimeOptions = {},
): {
  readonly transport: UiWorkerTransport;
  readonly runtime: TroveWorkerRuntime;
  readonly failWorker: (error: Error) => void;
} {
  const listeners = new Set<(message: WorkerOutboundMessage) => void>();
  const errorListeners = new Set<(error: Error) => void>();
  let terminated = false;

  const runtime = new TroveWorkerRuntime(
    backend,
    (outbound) => {
      if (terminated) return;
      queueMicrotask(() => {
        if (terminated) return;
        for (const listener of Array.from(listeners)) {
          listener(outbound);
        }
      });
    },
    options,
  );

  const failWorker = (error: Error) => {
    if (terminated) return;
    terminated = true;
    const targets = Array.from(errorListeners);
    listeners.clear();
    errorListeners.clear();
    for (const listener of targets) {
      listener(error);
    }
  };

  const transport: UiWorkerTransport = {
    postMessage: (message) => {
      if (terminated) return;
      queueMicrotask(() => {
        if (terminated) return;
        void runtime.handleRequest(message);
      });
    },
    onMessage: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    onError: (listener) => {
      errorListeners.add(listener);
      return () => {
        errorListeners.delete(listener);
      };
    },
    terminate: () => {
      terminated = true;
      listeners.clear();
      errorListeners.clear();
    },
  };

  return { transport, runtime, failWorker };
}

/**
 * Main-thread client communicating with the Dedicated Web Worker and publishing
 * immutable `StoreAdapter<T>` snapshots to `@trove/components` & `@trove/panels`.
 */
export class TroveUiWorkerClient {
  private readonly transport: UiWorkerTransport;
  private readonly unsubscribeMessage: () => void;
  private readonly unsubscribeError: (() => void) | null;
  private readonly pending = new Map<number, PendingRpc>();
  private readonly recoveringRows = new Map<
    string,
    {
      handleId: number;
      ready: Promise<void>;
    }
  >();
  private primaryViewSessionKey: string | undefined = undefined;
  private readonly factListeners = new Set<(fact: WorkerFactPushMessage) => void>();
  private nextRequestId = 1;
  private closed = false;
  private terminated = false;
  private fatalError: UiError | null = null;
  private fatalCloseReport: WorkerCloseReport | null = null;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private inFlightRequests = 0;

  private readonly cursors = new Map<string, ClientDomainCursor>();

  // P1-9: Decoded thumbnail object URLs bound to their active `leaseId` +
  // ref-counted full-viewport `SetViewport` coalescer
  private readonly thumbnailObjectUrls = new Map<
    string,
    { readonly url: string; readonly leaseId: string | null }
  >();
  private readonly visibleThumbnails = new Map<
    string,
    { count: number; request: ThumbnailRequestLike }
  >();
  private thumbnailViewportGeneration = 0;
  private thumbnailViewportFlushScheduled = false;
  private readonly thumbnailUrlsAdapter: WritableStoreAdapter<Readonly<Record<string, string>>>;

  private readonly connectionAdapter: WritableStoreAdapter<ConnectionSnapshot>;
  private readonly workspaceAdapter: WritableStoreAdapter<WorkspaceSnapshot>;
  private readonly viewAdapter: WritableStoreAdapter<ViewSessionSnapshot>;
  private readonly inspectorAdapter: WritableStoreAdapter<InspectorSnapshot>;
  private readonly actionCenterAdapter: WritableStoreAdapter<ActionCenterSnapshot>;
  private readonly viewEditorAdapter: WritableStoreAdapter<ViewEditorSnapshot | null>;
  private readonly activityAdapter: WritableStoreAdapter<ActivitySnapshot>;
  private readonly subscriptionsAdapter: WritableStoreAdapter<SubscriptionOpsSnapshot>;
  private readonly routesAdapter: WritableStoreAdapter<RouteOpsSnapshot>;
  private readonly thumbnailsAdapter: WritableStoreAdapter<ThumbnailWindowSnapshotLike | null>;
  private readonly capabilitiesAdapter: WritableStoreAdapter<TroveHostCapabilities>;
  private readonly statusAdapter: WritableStoreAdapter<WebWorkerClientStatus>;

  private readonly viewAdapters = new Map<string, WritableStoreAdapter<ViewSessionSnapshot>>();
  private readonly mediaStageAdapters = new Map<string, WritableStoreAdapter<MediaStageSnapshot>>();
  private readonly inspectorAdapters = new Map<string, WritableStoreAdapter<InspectorSnapshot>>();

  readonly connectionStore: StoreAdapter<ConnectionSnapshot>;
  readonly workspaceStore: StoreAdapter<WorkspaceSnapshot>;
  readonly viewStore: StoreAdapter<ViewSessionSnapshot>;
  readonly inspectorStore: StoreAdapter<InspectorSnapshot>;
  readonly actionCenterStore: StoreAdapter<ActionCenterSnapshot>;
  readonly viewEditorStore: StoreAdapter<ViewEditorSnapshot | null>;
  readonly activityStore: StoreAdapter<ActivitySnapshot>;
  readonly subscriptionsStore: StoreAdapter<SubscriptionOpsSnapshot>;
  readonly routesStore: StoreAdapter<RouteOpsSnapshot>;
  readonly thumbnailsStore: StoreAdapter<ThumbnailWindowSnapshotLike | null>;
  readonly thumbnailUrlsStore: StoreAdapter<Readonly<Record<string, string>>>;
  readonly capabilitiesStore: StoreAdapter<TroveHostCapabilities>;
  readonly statusStore: StoreAdapter<WebWorkerClientStatus>;

  constructor(transport?: UiWorkerTransport) {
    this.transport = transport ?? createDedicatedWorkerTransport();

    const initialConnection = createInitialConnectionSnapshot();
    const initialWorkspace = createInitialWorkspaceSnapshot();
    const initialMeta = createInitialRuntimeMeta();
    const initialMatrix = this.recomputeCapabilities(initialMeta, initialConnection);

    this.connectionAdapter = createMemoryStoreAdapter(initialConnection);
    this.workspaceAdapter = createMemoryStoreAdapter(initialWorkspace);
    this.viewAdapter = createMemoryStoreAdapter(createInitialViewSnapshot());
    this.inspectorAdapter = createMemoryStoreAdapter(createInitialInspectorSnapshot());
    this.actionCenterAdapter = createMemoryStoreAdapter(createInitialActionCenterSnapshot());
    this.viewEditorAdapter = createMemoryStoreAdapter<ViewEditorSnapshot | null>(null);
    this.activityAdapter = createMemoryStoreAdapter(createInitialActivitySnapshot());
    this.subscriptionsAdapter = createMemoryStoreAdapter(createInitialSubscriptionsSnapshot());
    this.routesAdapter = createMemoryStoreAdapter(createInitialRoutesSnapshot());
    this.thumbnailsAdapter = createMemoryStoreAdapter<ThumbnailWindowSnapshotLike | null>(null);
    this.thumbnailUrlsAdapter = createMemoryStoreAdapter<Readonly<Record<string, string>>>({});
    this.capabilitiesAdapter = createMemoryStoreAdapter(toTroveHostCapabilities(initialMatrix));
    this.statusAdapter = createMemoryStoreAdapter<WebWorkerClientStatus>({
      closed: false,
      failed: false,
      busy: false,
      meta: initialMeta,
      capabilities: initialMatrix,
      lastError: null,
      lastCloseReport: null,
    });

    this.connectionStore = this.connectionAdapter;
    this.workspaceStore = this.workspaceAdapter;
    this.viewStore = this.viewAdapter;
    this.inspectorStore = this.inspectorAdapter;
    this.actionCenterStore = this.actionCenterAdapter;
    this.viewEditorStore = this.viewEditorAdapter;
    this.activityStore = this.activityAdapter;
    this.subscriptionsStore = this.subscriptionsAdapter;
    this.routesStore = this.routesAdapter;
    this.thumbnailsStore = this.thumbnailsAdapter;
    this.thumbnailUrlsStore = this.thumbnailUrlsAdapter;
    this.capabilitiesStore = this.capabilitiesAdapter;
    this.statusStore = this.statusAdapter;

    this.unsubscribeMessage = this.transport.onMessage((message) => {
      this.handleOutbound(message);
    });
    this.unsubscribeError = this.transport.onError
      ? this.transport.onError((error) => {
          this.handleFatalWorkerFailure(error);
        })
      : null;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  get isFailed(): boolean {
    return this.fatalError !== null;
  }

  private getOrCreateCursor(domain: SnapshotDomain, sessionKey?: string): ClientDomainCursor {
    const key = makeCursorKey(domain, sessionKey);
    let cursor = this.cursors.get(key);
    if (!cursor) {
      cursor = createEmptyCursor();
      this.cursors.set(key, cursor);
    }
    return cursor;
  }

  private getOrCreateViewAdapter(sessionId: string): WritableStoreAdapter<ViewSessionSnapshot> {
    let adapter = this.viewAdapters.get(sessionId);
    if (!adapter) {
      adapter = createMemoryStoreAdapter(createInitialViewSnapshot(sessionId));
      this.viewAdapters.set(sessionId, adapter);
    }
    return adapter;
  }

  private getOrCreateMediaStageAdapter(paneId: string): WritableStoreAdapter<MediaStageSnapshot> {
    let adapter = this.mediaStageAdapters.get(paneId);
    if (!adapter) {
      adapter = createMemoryStoreAdapter(createInitialMediaStageSnapshot(paneId));
      this.mediaStageAdapters.set(paneId, adapter);
    }
    return adapter;
  }

  private getOrCreateInspectorAdapter(paneId: string): WritableStoreAdapter<InspectorSnapshot> {
    let adapter = this.inspectorAdapters.get(paneId);
    if (!adapter) {
      adapter = createMemoryStoreAdapter(createInitialInspectorSnapshot());
      this.inspectorAdapters.set(paneId, adapter);
    }
    return adapter;
  }

  /**
   * Return a referentially stable `StoreAdapter<ViewSessionSnapshot>` for a
   * specific multi-pane Rust `TroveUiView` session (`vs-N`).
   */
  getViewStore(sessionId: string): StoreAdapter<ViewSessionSnapshot> {
    return this.getOrCreateViewAdapter(sessionId);
  }

  /**
   * Return a referentially stable `StoreAdapter<MediaStageSnapshot>` for a
   * specific media pane (`paneId`).
   */
  getMediaStageStore(paneId: string): StoreAdapter<MediaStageSnapshot> {
    return this.getOrCreateMediaStageAdapter(paneId);
  }

  /**
   * Return a referentially stable `StoreAdapter<InspectorSnapshot>` for a
   * specific pane-local inspector (`paneId`).
   */
  getInspectorStore(paneId: string): StoreAdapter<InspectorSnapshot> {
    return this.getOrCreateInspectorAdapter(paneId);
  }

  /**
   * Subscribe to out-of-band Rust/Worker fact pushes (e.g. MediaStage surface
   * retirement, audio stop, or navigation facts).
   */
  onFact(listener: (fact: WorkerFactPushMessage) => void): () => void {
    this.factListeners.add(listener);
    return () => {
      this.factListeners.delete(listener);
    };
  }

  /**
   * P1-9: Register a visible thumbnail request in the full-viewport ref-counted
   * tracker. Multiple simultaneous mounts/unmounts coalesce into a single
   * `ThumbnailIntent::SetViewport` dispatch containing ALL currently visible keys.
   */
  registerVisibleThumbnail(request: ThumbnailRequestLike): () => void {
    const k = formatThumbnailKey(request.key);
    const existing = this.visibleThumbnails.get(k);
    if (existing) {
      existing.count += 1;
      existing.request = request;
    } else {
      this.visibleThumbnails.set(k, { count: 1, request });
      this.scheduleThumbnailViewportFlush();
    }

    let released = false;
    return () => {
      if (released) return;
      released = true;
      const cur = this.visibleThumbnails.get(k);
      if (!cur) return;
      cur.count -= 1;
      if (cur.count <= 0) {
        this.visibleThumbnails.delete(k);
        this.scheduleThumbnailViewportFlush();
      }
    };
  }

  private scheduleThumbnailViewportFlush(): void {
    if (this.thumbnailViewportFlushScheduled || this.closed || this.fatalError !== null) return;
    this.thumbnailViewportFlushScheduled = true;
    queueMicrotask(() => {
      this.thumbnailViewportFlushScheduled = false;
      if (this.closed || this.fatalError !== null) return;
      if (this.thumbnailsAdapter.getSnapshot() === null) return;
      const visible = Array.from(this.visibleThumbnails.values()).map((entry) => entry.request);
      this.thumbnailViewportGeneration += 1;
      void this.dispatchThumbnails({
        kind: "set_viewport",
        viewport_id: "web-main",
        generation: String(this.thumbnailViewportGeneration),
        visible,
        prefetch: [],
      }).catch(() => {});
    });
  }

  private handleThumbnailAssetPush(message: ThumbnailAssetPushMessage): void {
    const k = formatThumbnailKey(message.key);
    if (message.action === "ready") {
      const prev = this.thumbnailObjectUrls.get(k);
      if (prev && typeof URL !== "undefined" && typeof URL.revokeObjectURL === "function") {
        try {
          URL.revokeObjectURL(prev.url);
        } catch {
          // Ignore revoke error
        }
      }
      if (
        message.bytes &&
        typeof URL !== "undefined" &&
        typeof URL.createObjectURL === "function"
      ) {
        const copy = new Uint8Array(message.bytes.byteLength);
        copy.set(message.bytes);
        const url = URL.createObjectURL(
          new Blob([copy], { type: message.mimeType ?? "image/png" }),
        );
        this.thumbnailObjectUrls.set(k, { url, leaseId: message.leaseId ?? null });
        this.thumbnailUrlsAdapter.setSnapshot({
          ...this.thumbnailUrlsAdapter.getSnapshot(),
          [k]: url,
        });
      }
      return;
    }

    const existing = this.thumbnailObjectUrls.get(k);
    const replacedByNewerLease =
      existing !== undefined &&
      message.leaseId !== undefined &&
      existing.leaseId !== message.leaseId;
    const shouldRevoke =
      existing !== undefined &&
      (message.action === "release"
        ? message.leaseId !== undefined && existing.leaseId === message.leaseId
        : !replacedByNewerLease);

    if (shouldRevoke) {
      this.thumbnailObjectUrls.delete(k);
      if (typeof URL !== "undefined" && typeof URL.revokeObjectURL === "function") {
        try {
          URL.revokeObjectURL(existing.url);
        } catch {
          // Ignore revoke error
        }
      }
      const next = { ...this.thumbnailUrlsAdapter.getSnapshot() };
      delete next[k];
      this.thumbnailUrlsAdapter.setSnapshot(next);
    }

    // P1-09: Send confirmed ack with full 4-tuple task identity so the Worker
    // completes and batch-acknowledges Rust ONLY after main-thread validation/revoke.
    if (message.task && !this.terminated && this.fatalError === null) {
      void this.ackThumbnailAsset(message.task, message.action, message.leaseId).catch(() => {});
    }

    // If Rust evicted a cache entry that is STILL visible in the viewport (and not
    // already superseded by a newer lease), coalesce a fresh full-viewport `SetViewport`.
    if (message.action === "evict" && !replacedByNewerLease && this.visibleThumbnails.has(k)) {
      this.scheduleThumbnailViewportFlush();
    }
  }

  private revokeAllThumbnailUrls(): void {
    if (this.thumbnailObjectUrls.size === 0) return;
    if (typeof URL !== "undefined" && typeof URL.revokeObjectURL === "function") {
      for (const entry of this.thumbnailObjectUrls.values()) {
        try {
          URL.revokeObjectURL(entry.url);
        } catch {
          // Ignore revoke error
        }
      }
    }
    this.thumbnailObjectUrls.clear();
    this.thumbnailUrlsAdapter.setSnapshot({});
  }

  private recomputeCapabilities(
    meta: WebRuntimeSessionMeta,
    connection: ConnectionSnapshot,
  ): WebCapabilityMatrix {
    return resolveWebCapabilities({
      mode: meta.mode,
      connection,
      hasPairedRemote: meta.hasPairedRemote,
      remoteWritable: meta.remoteWritable,
      remoteManagementAuthorized: meta.remoteManagementAuthorized,
      opfsSupported: meta.opfsSupported,
      opfsUnavailableReason: meta.opfsUnavailableReason,
      activityBackendAvailable: meta.activityBackendAvailable,
      hasPlaybackBridge: meta.hasPlaybackBridge,
    });
  }

  private updateStatus(
    patch: Partial<Omit<WebWorkerClientStatus, "capabilities">>,
  ): void {
    let nextMatrix: WebCapabilityMatrix | null = null;
    this.statusAdapter.updateSnapshot((current) => {
      const nextMeta = patch.meta ?? current.meta;
      const nextConnection = this.connectionAdapter.getSnapshot();
      nextMatrix = this.recomputeCapabilities(nextMeta, nextConnection);
      return {
        ...current,
        ...patch,
        meta: nextMeta,
        capabilities: nextMatrix,
      };
    });
    if (nextMatrix) {
      this.capabilitiesAdapter.setSnapshot(toTroveHostCapabilities(nextMatrix));
    }
  }

  /**
   * Immediately transition into a terminal failed state when the Worker emits a
   * fatal `error` / `messageerror` or dies unexpectedly:
   * - Reject ALL in-flight RPCs with a typed transport error,
   * - Clear `busy`,
   * - Invalidate capabilities & wipe ALL sensitive singleton and keyed snapshots,
   * - Ensure `close()` resolves immediately with an explicit failed report.
   */
  private handleFatalWorkerFailure(error: unknown): void {
    if (this.fatalError !== null) return;

    const rawMessage = error instanceof Error ? error.message : String(error);
    const transportError: UiError = {
      code: "unavailable",
      message: `Worker transport failed: ${rawMessage}`,
      retryable: false,
    };

    this.fatalError = transportError;
    this.closed = true;
    this.terminated = true;
    this.inFlightRequests = 0;

    this.revokeAllThumbnailUrls();
    this.unsubscribeMessage();
    this.unsubscribeError?.();
    this.factListeners.clear();
    try {
      this.transport.terminate();
    } catch {
      // Worker may already be dead; proceed with terminal cleanup.
    }

    const failedReport: WorkerCloseReport = {
      clean: false,
      errors: [transportError.message],
      drainedSessions: [],
      wasmClosed: false,
    };
    this.fatalCloseReport = failedReport;

    const revokedConnection: ConnectionSnapshot = {
      ...createRevokedConnectionSnapshot(
        this.connectionAdapter.getSnapshot(),
        "offline",
        transportError,
      ),
      closed: true,
    };
    const revokedWorkspace = createRevokedWorkspaceSnapshot(
      this.workspaceAdapter.getSnapshot(),
      true,
    );
    const revokedView: ViewSessionSnapshot = {
      ...createRevokedViewSnapshot(this.viewAdapter.getSnapshot(), "offline"),
      phase: { phase: "closed" },
    };
    const revokedInspector: InspectorSnapshot = {
      ...createRevokedInspectorSnapshot(this.inspectorAdapter.getSnapshot(), "offline"),
      phase: { phase: "closed" },
    };
    const revokedActions: ActionCenterSnapshot = {
      ...createInitialActionCenterSnapshot(),
      closed: true,
    };
    const revokedActivity: ActivitySnapshot = {
      ...createRevokedActivitySnapshot(this.activityAdapter.getSnapshot(), "offline"),
      last_error: transportError,
      closed: true,
    };
    const revokedSubscriptions = createRevokedSubscriptionsSnapshot(
      this.subscriptionsAdapter.getSnapshot(),
      "offline",
      true,
    );
    const revokedRoutes = createRevokedRoutesSnapshot(
      this.routesAdapter.getSnapshot(),
      "offline",
      true,
    );

    this.connectionAdapter.setSnapshot(revokedConnection);
    this.workspaceAdapter.setSnapshot(revokedWorkspace);
    this.viewAdapter.setSnapshot(revokedView);
    this.inspectorAdapter.setSnapshot(revokedInspector);
    this.actionCenterAdapter.setSnapshot(revokedActions);
    this.viewEditorAdapter.setSnapshot(null);
    this.activityAdapter.setSnapshot(revokedActivity);
    this.subscriptionsAdapter.setSnapshot(revokedSubscriptions);
    this.routesAdapter.setSnapshot(revokedRoutes);
    this.thumbnailsAdapter.setSnapshot(null);

    for (const [sid, adapter] of this.viewAdapters.entries()) {
      adapter.setSnapshot({
        ...createRevokedViewSnapshot(adapter.getSnapshot(), "offline"),
        session_id: sid,
        phase: { phase: "closed" },
      });
    }
    for (const [paneId, adapter] of this.mediaStageAdapters.entries()) {
      adapter.setSnapshot(createRevokedMediaStageSnapshot(paneId, adapter.getSnapshot(), true));
    }
    for (const adapter of this.inspectorAdapters.values()) {
      adapter.setSnapshot({
        ...createRevokedInspectorSnapshot(adapter.getSnapshot(), "offline"),
        phase: { phase: "closed" },
      });
    }

    const prevMeta = this.statusAdapter.getSnapshot().meta;
    const failedMeta: WebRuntimeSessionMeta = {
      mode: "disconnected",
      hasPairedRemote: false,
      remoteWritable: false,
      remoteManagementAuthorized: false,
      opfsSupported: prevMeta.opfsSupported,
      opfsUnavailableReason: prevMeta.opfsUnavailableReason,
      activityBackendAvailable: false,
      hasPlaybackBridge: false,
    };

    this.updateStatus({
      closed: true,
      failed: true,
      busy: false,
      meta: failedMeta,
      lastError: transportError,
      lastCloseReport: failedReport,
    });

    const rpcError = new WorkerRpcError(transportError);
    for (const [id, entry] of Array.from(this.pending.entries())) {
      this.pending.delete(id);
      entry.reject(rpcError);
    }
  }

  private handleOutbound(message: WorkerOutboundMessage): void {
    if (this.fatalError !== null) return;

    if (message.type === "response") {
      const entry = this.pending.get(message.id);
      if (!entry) return;
      this.pending.delete(message.id);
      if (message.ok) {
        entry.resolve(message.result, message.decisionJson ?? null);
      } else {
        this.updateStatus({ lastError: message.error });
        entry.reject(new WorkerRpcError(message.error));
      }
      return;
    }

    if (message.type === "meta") {
      if (message.meta.mode === "disconnected") {
        this.revokeAllThumbnailUrls();
      }
      this.updateStatus({ meta: message.meta });
      return;
    }

    if (message.type === "thumbnail_asset") {
      this.handleThumbnailAssetPush(message);
      return;
    }

    if (message.type === "snapshot") {
      this.applySnapshotPush(message);
      return;
    }

    if (message.type === "snapshot_batch") {
      for (const item of message.snapshots) {
        if (this.fatalError !== null) return;
        this.applySnapshotPush(item);
      }
      return;
    }

    if (message.type === "fact") {
      if (message.kind === "ledger_unavailable") {
        this.updateStatus({ lastError: message.payload as UiError });
      }
      for (const listener of Array.from(this.factListeners)) {
        try {
          listener(message);
        } catch {
          // Isolate listener errors
        }
      }
    }
  }

  /**
   * Advance all keyed cursors for a multi-pane domain when an unkeyed synthetic
   * reset (disconnect/revocation) supersedes all older handles.
   */
  private advanceKeyedCursorsOnDomainReset(
    domain: "view" | "mediaStage" | "inspector",
    resetHandleId: number | undefined,
  ): void {
    if (resetHandleId === undefined) return;
    const prefix = `${domain}:`;
    for (const [key, cursor] of this.cursors.entries()) {
      if (key.startsWith(prefix) && resetHandleId > cursor.handleId) {
        cursor.handleId = resetHandleId;
        cursor.rustInstanceId = null;
        cursor.rustSequence = -1n;
        cursor.generation = -1n;
        cursor.revision = -1n;
        cursor.overlaySeq = -1;
      }
    }
  }

  private applySnapshotPush(message: SnapshotPushMessage): void {
    if (this.fatalError !== null) return;

    const prev = this.getOrCreateCursor(message.domain, message.sessionKey);
    const effectiveHandleId = message.sessionInstanceId ?? message.handleId;
    const msgGen = BigInt(message.rustGeneration);
    const msgRev = BigInt(message.rustRevision);
    const msgSeq = message.rustSequence !== undefined ? BigInt(message.rustSequence) : 0n;
    const msgInstanceId = message.rustInstanceId ?? null;
    const msgOverlay = message.overlaySeq ?? 0;

    // Strictly enforce monotonic `(sessionInstanceId/handleId, rustInstanceId, rustGeneration, rustSequence, rustRevision, overlaySeq)`.
    if (effectiveHandleId !== undefined) {
      if (effectiveHandleId < prev.handleId) return;
      if (effectiveHandleId === prev.handleId) {
        if (prev.rustInstanceId !== null && msgInstanceId !== null && msgInstanceId !== prev.rustInstanceId) {
          return;
        }
        if (msgGen < prev.generation) return;
        if (msgSeq < prev.rustSequence) return;
        if (msgGen === prev.generation && msgRev < prev.revision) return;
        if (msgGen === prev.generation && msgRev === prev.revision && msgOverlay <= prev.overlaySeq) {
          return;
        }
      }
    } else {
      if (prev.rustInstanceId !== null && msgInstanceId !== null && msgInstanceId !== prev.rustInstanceId) {
        return;
      }
      if (msgGen < prev.generation) return;
      if (msgSeq < prev.rustSequence) return;
      if (msgGen === prev.generation && msgRev < prev.revision) return;
      if (msgGen === prev.generation && msgRev === prev.revision && msgOverlay <= prev.overlaySeq) {
        return;
      }
    }

    let snapshot = message.snapshot;
    if (message.edits) {
      const { domain, edits } = message;
      if ((domain !== "view" && domain !== "activity") || effectiveHandleId === undefined) return;
      const current =
        domain === "view"
          ? message.sessionKey
            ? this.getOrCreateViewAdapter(message.sessionKey).getSnapshot()
            : this.viewAdapter.getSnapshot()
          : this.activityAdapter.getSnapshot();
      const next =
        effectiveHandleId === prev.handleId &&
        (prev.rustInstanceId === null || msgInstanceId === null || msgInstanceId === prev.rustInstanceId) &&
        msgGen === prev.generation &&
        edits.base === prev.revision &&
        msgRev === edits.base + 1n
          ? applyDisplayPatch(current, snapshot as WorkerSnapshotMap["view" | "activity"], edits)
          : null;
      if (!next) {
        this.recoverRows(domain, effectiveHandleId, message.sessionKey);
        return;
      }
      snapshot = next;
    }

    if (effectiveHandleId !== undefined) {
      if (effectiveHandleId > prev.handleId) {
        prev.rustInstanceId = msgInstanceId;
      }
      prev.handleId = effectiveHandleId;
    }
    if (prev.rustInstanceId === null && msgInstanceId !== null) {
      prev.rustInstanceId = msgInstanceId;
    }
    prev.rustSequence = msgSeq;
    prev.generation = msgGen;
    prev.revision = msgRev;
    prev.overlaySeq = msgOverlay;

    // Keep the unkeyed primary cursor synchronized with `isPrimary` keyed updates so
    // stale unkeyed snapshots arriving later with lower `(generation, revision)` are rejected.
    if (
      message.sessionKey !== undefined &&
      message.isPrimary &&
      (message.domain === "view" || message.domain === "inspector")
    ) {
      if (message.domain === "view") {
        this.primaryViewSessionKey = message.sessionKey;
      }
      const primaryCursor = this.getOrCreateCursor(message.domain);
      if (effectiveHandleId !== undefined && effectiveHandleId >= primaryCursor.handleId) {
        if (effectiveHandleId > primaryCursor.handleId) {
          primaryCursor.rustInstanceId = msgInstanceId;
        }
        primaryCursor.handleId = effectiveHandleId;
      }
      if (
        msgGen > primaryCursor.generation ||
        (msgGen === primaryCursor.generation && msgRev > primaryCursor.revision) ||
        (msgGen === primaryCursor.generation &&
          msgRev === primaryCursor.revision &&
          msgOverlay > primaryCursor.overlaySeq)
      ) {
        primaryCursor.rustInstanceId = msgInstanceId ?? primaryCursor.rustInstanceId;
        primaryCursor.rustSequence = msgSeq;
        primaryCursor.generation = msgGen;
        primaryCursor.revision = msgRev;
        primaryCursor.overlaySeq = msgOverlay;
      }
    }

    switch (message.domain) {
      case "connection":
        this.connectionAdapter.setSnapshot(snapshot as WorkerSnapshotMap["connection"]);
        this.updateStatus({});
        break;
      case "workspace":
        this.workspaceAdapter.setSnapshot(snapshot as WorkerSnapshotMap["workspace"]);
        break;
      case "view": {
        const snap = snapshot as WorkerSnapshotMap["view"];
        if (message.sessionKey) {
          this.getOrCreateViewAdapter(message.sessionKey).setSnapshot(snap);
          if (message.isPrimary) {
            this.viewAdapter.setSnapshot(snap);
          }
        } else {
          this.primaryViewSessionKey = undefined;
          this.advanceKeyedCursorsOnDomainReset("view", effectiveHandleId);
          this.viewAdapter.setSnapshot(snap);
          for (const [sid, adapter] of this.viewAdapters.entries()) {
            adapter.setSnapshot({ ...snap, session_id: sid });
          }
        }
        break;
      }
      case "mediaStage": {
        const snap = snapshot as WorkerSnapshotMap["mediaStage"];
        if (message.sessionKey) {
          this.getOrCreateMediaStageAdapter(message.sessionKey).setSnapshot(snap);
        } else {
          this.advanceKeyedCursorsOnDomainReset("mediaStage", effectiveHandleId);
          for (const [paneId, adapter] of this.mediaStageAdapters.entries()) {
            adapter.setSnapshot({ ...snap, pane_id: paneId });
          }
        }
        break;
      }
      case "inspector": {
        const snap = snapshot as WorkerSnapshotMap["inspector"];
        if (message.sessionKey) {
          this.getOrCreateInspectorAdapter(message.sessionKey).setSnapshot(snap);
          if (message.isPrimary) {
            this.inspectorAdapter.setSnapshot(snap);
          }
        } else {
          this.advanceKeyedCursorsOnDomainReset("inspector", effectiveHandleId);
          this.inspectorAdapter.setSnapshot(snap);
          for (const adapter of this.inspectorAdapters.values()) {
            adapter.setSnapshot(snap);
          }
        }
        break;
      }
      case "actions":
        this.actionCenterAdapter.setSnapshot(snapshot as WorkerSnapshotMap["actions"]);
        break;
      case "editor":
        this.viewEditorAdapter.setSnapshot(snapshot as WorkerSnapshotMap["editor"]);
        break;
      case "activity":
        this.activityAdapter.setSnapshot(snapshot as WorkerSnapshotMap["activity"]);
        break;
      case "subscriptions":
        this.subscriptionsAdapter.setSnapshot(
          snapshot as WorkerSnapshotMap["subscriptions"],
        );
        break;
      case "routes":
        this.routesAdapter.setSnapshot(snapshot as WorkerSnapshotMap["routes"]);
        break;
      case "thumbnails": {
        const prevThumb = this.thumbnailsAdapter.getSnapshot();
        const next = snapshot as WorkerSnapshotMap["thumbnails"];
        this.thumbnailsAdapter.setSnapshot(next);
        if (next === null) {
          this.revokeAllThumbnailUrls();
        } else if (prevThumb === null && this.visibleThumbnails.size > 0) {
          this.scheduleThumbnailViewportFlush();
        }
        break;
      }
    }
  }

  private recoverRows(domain: "view" | "activity", handleId: number, sessionKey?: string): void {
    const key = makeCursorKey(domain, sessionKey);
    if (this.recoveringRows.get(key)?.handleId === handleId) return;
    const ready = this.sendRequest<void>((id) => ({
      type: "request",
      id,
      method: "reset_rows",
      domain,
      handleId,
      ...(sessionKey !== undefined ? { sessionKey } : {}),
    })).finally(() => {
      if (this.recoveringRows.get(key)?.ready === ready) this.recoveringRows.delete(key);
    });
    this.recoveringRows.set(key, { handleId, ready });
    void ready.catch(() => {});
  }

  private async readRows<K extends "view" | "activity">(
    domain: K,
    sessionKey?: string,
  ): Promise<WorkerSnapshotMap[K]> {
    const effectiveKey =
      domain === "view" && sessionKey === undefined ? this.primaryViewSessionKey : sessionKey;
    const cursorKey = makeCursorKey(domain, effectiveKey);
    const recovery = this.recoveringRows.get(cursorKey);
    const cursor = this.getOrCreateCursor(domain, effectiveKey);
    if (recovery && recovery.handleId >= cursor.handleId) {
      await recovery.ready;
      if (this.getOrCreateCursor(domain, effectiveKey).handleId !== recovery.handleId) {
        throw new WorkerRpcError({ code: "cancelled", message: "Row owner changed during recovery" });
      }
    }
    if (domain === "activity") {
      return this.activityAdapter.getSnapshot() as WorkerSnapshotMap[K];
    }
    return (
      sessionKey !== undefined
        ? this.getOrCreateViewAdapter(sessionKey).getSnapshot()
        : this.viewAdapter.getSnapshot()
    ) as WorkerSnapshotMap[K];
  }

  private sendRequest<T>(
    build: (id: number) => WorkerRequest,
    allowWhenClosing = false,
    onDecision?: DecisionReceiver,
  ): Promise<T> {
    if (this.fatalError !== null) {
      return Promise.reject(new WorkerRpcError(this.fatalError));
    }
    if (this.closed && !allowWhenClosing) {
      return Promise.reject(
        new WorkerRpcError({
          code: "closed",
          message: "TroveUiWorkerClient is closed and cannot be resurrected",
        }),
      );
    }
    const id = this.nextRequestId++;
    this.inFlightRequests += 1;
    this.updateStatus({ busy: true });

    return new Promise<T>((resolve, reject) => {
      this.pending.set(id, {
        resolve: (value, decisionJson) => {
          try {
            onDecision?.(decisionJson);
            resolve(value as T);
          } catch (error) {
            reject(error);
          }
        },
        reject,
      });
      try {
        this.transport.postMessage(build(id));
      } catch (error) {
        this.pending.delete(id);
        reject(error);
      }
    }).finally(() => {
      if (this.fatalError !== null) return;
      this.inFlightRequests = Math.max(0, this.inFlightRequests - 1);
      this.updateStatus({ busy: this.inFlightRequests > 0 });
    });
  }

  readonly smokeRequest = import.meta.env.MODE === "ui-smoke"
    ? (method: "ui_smoke_seed" | "ui_smoke_facts", workspaceId: string) =>
        this.sendRequest((id) => ({ type: "request", id, method, workspaceId }))
    : undefined;

  connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    if (this.fatalError === null) this.updateStatus({ lastError: null });
    return this.sendRequest<ConnectionSnapshot>((id) => ({ type: "request", id, method: "connect", config }));
  }

  connectOpfsLocal(config: Omit<OpfsLocalConnectConfig, "mode">): Promise<ConnectionSnapshot> {
    return this.connect({ mode: "opfs_local", ...config });
  }

  connectHttpsRemote(config: Omit<HttpsRemoteConnectConfig, "mode">): Promise<ConnectionSnapshot> {
    return this.connect({ mode: "https_remote", ...config });
  }

  disconnect(reason: "offline" | "unauthorized" = "offline", message?: string): Promise<ConnectionSnapshot> {
    return this.sendRequest<ConnectionSnapshot>((id) => ({
      type: "request", id, method: "disconnect", reason, ...(message !== undefined ? { message } : {}),
    }));
  }

  dispatchWorkspace(intent: WorkspaceIntent, onDecision?: DecisionReceiver): Promise<WorkspaceSnapshot> {
    return this.sendRequest<WorkspaceSnapshot>(
      (id) => ({ type: "request", id, method: "dispatch_workspace", intent }),
      false,
      onDecision,
    );
  }

  computeWorkspaceLayout(bounds: LayoutRect, chrome?: Partial<LayoutChrome> | null): Promise<ComputedLayout> {
    return this.sendRequest<ComputedLayout>((id) => ({
      type: "request", id, method: "compute_workspace_layout", bounds, ...(chrome !== undefined ? { chrome } : {}),
    }));
  }

  openView(viewId: string, spec?: ViewSpec | null): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request", id, method: "open_view", viewId, ...(spec !== undefined ? { spec } : {}),
    })).then(() => this.readRows("view"));
  }

  openViewSession(
    sessionId: string,
    viewId: string,
    context?: ViewOpenContext | null,
    spec?: ViewSpec | null,
  ): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request", id, method: "open_view", sessionId, viewId,
      ...(context !== undefined ? { context } : {}),
      ...(spec !== undefined ? { spec } : {}),
    })).then(() => this.readRows("view", sessionId));
  }

  openBatchView(sessionId: string, batchContext: BatchViewOpenContext): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request", id, method: "open_batch_view", sessionId, batchContext,
    })).then(() => this.readRows("view", sessionId));
  }

  closeViewSession(sessionId: string): Promise<null> {
    return this.sendRequest<null>((id) => ({ type: "request", id, method: "close_view", sessionId }));
  }

  listViews(): Promise<ListedViewsResult> {
    return this.sendRequest<ListedViewsResult>((id) => ({ type: "request", id, method: "list_views" }));
  }

  openViewEditor(existingViewId: string | null = null): Promise<ViewEditorSnapshot> {
    return this.sendRequest<ViewEditorSnapshot>((id) => ({ type: "request", id, method: "open_view_editor", existingViewId }));
  }

  reconcilePendingSaveAs(): Promise<ViewEditorSnapshot | null> {
    return this.sendRequest<ViewEditorSnapshot | null>((id) => ({ type: "request", id, method: "reconcile_pending_save_as" }));
  }

  closeViewEditor(): Promise<null> {
    return this.sendRequest<null>((id) => ({ type: "request", id, method: "close_view_editor" }));
  }

  dispatchView(
    intent: WebViewIntent,
    sessionIdOrDecision?: string | DecisionReceiver,
    onDecision?: DecisionReceiver,
  ): Promise<ViewSessionSnapshot> {
    const sessionId = typeof sessionIdOrDecision === "string" ? sessionIdOrDecision : undefined;
    const decision = typeof sessionIdOrDecision === "function" ? sessionIdOrDecision : onDecision;
    return this.sendRequest<null>(
      (id) => ({ type: "request", id, method: "dispatch_view", ...(sessionId !== undefined ? { sessionId } : {}), intent }),
      false,
      decision,
    ).then(() => this.readRows("view", sessionId));
  }

  setViewportAnchor(anchor: ViewportAnchorState, sessionId?: string): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request", id, method: "set_viewport_anchor", ...(sessionId !== undefined ? { sessionId } : {}), anchor,
    })).then(() => this.readRows("view", sessionId));
  }

  reloadViewDefinition(viewId: string, sessionId?: string): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request", id, method: "reload_view_definition", ...(sessionId !== undefined ? { sessionId } : {}), viewId,
    })).then(() => this.readRows("view", sessionId));
  }

  private findPresentedRow(sessionId: string, rowId: string): ViewRow | null {
    const snap = this.getViewStore(sessionId).getSnapshot();
    for (const row of snap.rows ?? []) {
      if (row.row_id === rowId) return row;
    }
    const nav = snap.column_navigator;
    if (nav) {
      if (nav.inspector_file && nav.inspector_file.row_id === rowId) {
        return nav.inspector_file;
      }
      for (const col of nav.columns ?? []) {
        for (const row of col.rows ?? []) {
          if (row.row_id === rowId) return row;
        }
      }
    }
    return null;
  }

  dispatchViewRowAction(
    sessionId: string,
    rowId: string,
    actionKey: string,
    payloadJson?: string | null,
    commandId?: string,
    target?: RowActionTarget,
  ): Promise<ActionCenterSnapshot> {
    const presented = target
      ? {
          rowId: target.row_id,
          itemId: target.item_id ?? null,
          workId: target.work_id ?? null,
          bindingJson: target.binding_json ?? null,
        }
      : (() => {
          const row = this.findPresentedRow(sessionId, rowId);
          return {
            rowId,
            itemId: row?.item_id ?? null,
            workId: row?.work_id ?? null,
            bindingJson: row?.binding ? JSON.stringify(row.binding) : null,
          };
        })();
    return this.sendRequest<ActionCenterSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_view_row_action",
      sessionId,
      rowId: presented.rowId,
      actionKey,
      target: presented,
      ...(commandId !== undefined ? { commandId } : {}),
      ...(payloadJson !== undefined ? { payloadJson } : {}),
    }));
  }

  openMediaStage(paneId: string, tabId?: string | null): Promise<MediaStageSnapshot> {
    return this.sendRequest<MediaStageSnapshot>((id) => ({
      type: "request", id, method: "open_media_stage", paneId, ...(tabId !== undefined ? { tabId } : {}),
    }));
  }

  dispatchMediaStage(paneId: string, intent: MediaStageIntent): Promise<MediaStageSnapshot> {
    return this.sendRequest<MediaStageSnapshot>((id) => ({ type: "request", id, method: "dispatch_media_stage", paneId, intent }));
  }

  openMediaSequenceFromView(
    paneId: string,
    sessionId: string,
    rowId: string,
    memberIndex?: number | null,
  ): Promise<MediaStageSnapshot> {
    return this.sendRequest<MediaStageSnapshot>((id) => ({
      type: "request", id, method: "open_media_sequence_from_view", paneId, sessionId, rowId,
      ...(memberIndex !== undefined ? { memberIndex } : {}),
    }));
  }

  closeMediaStage(paneId: string): Promise<null> {
    return this.sendRequest<null>((id) => ({ type: "request", id, method: "close_media_stage", paneId }));
  }

  settleMediaStageWork(
    paneId: string,
    task: HostTaskRef,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<MediaStageSnapshot | null> {
    return this.sendRequest<MediaStageSnapshot | null>(
      (id) => ({ type: "request", id, method: "settle_media_stage_work", paneId, task, reply }),
      !this.terminated,
    );
  }

  settleWorkspaceWork(
    task: HostTaskRef,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<WorkspaceSnapshot | null> {
    return this.sendRequest<WorkspaceSnapshot | null>(
      (id) => ({ type: "request", id, method: "settle_workspace_work", task, reply }),
      !this.terminated,
    );
  }

  ackThumbnailAsset(
    task: HostTaskRef,
    action: "release" | "evict",
    leaseId?: string,
  ): Promise<boolean> {
    return this.sendRequest<boolean>(
      (id) => ({
        type: "request",
        id,
        method: "ack_thumbnail_asset",
        task,
        action,
        ...(leaseId !== undefined ? { leaseId } : {}),
      }),
      !this.terminated,
    );
  }

  readMediaStageChunk(paneId: string, mediaGeneration: U64String, offset: number, length: number): Promise<MediaStageChunkResult> {
    return this.sendRequest<MediaStageChunkResult>((id) => ({
      type: "request", id, method: "read_media_stage_chunk", paneId, mediaGeneration, offset, length,
    }));
  }

  loadMediaStageAsset(paneId: string, mediaGeneration: U64String, maxBytes?: number): Promise<MediaStageAssetResult> {
    return this.sendRequest<MediaStageAssetResult>((id) => ({
      type: "request", id, method: "load_media_stage_asset", paneId, mediaGeneration, ...(maxBytes !== undefined ? { maxBytes } : {}),
    }));
  }

  dispatchInspector(
    intent: InspectorIntent,
    paneIdOrDecision?: string | DecisionReceiver,
    onDecision?: DecisionReceiver,
  ): Promise<InspectorSnapshot> {
    const paneId = typeof paneIdOrDecision === "string" ? paneIdOrDecision : undefined;
    const decision = typeof paneIdOrDecision === "function" ? paneIdOrDecision : onDecision;
    return this.sendRequest<InspectorSnapshot>(
      (id) => ({ type: "request", id, method: "dispatch_inspector", ...(paneId !== undefined ? { paneId } : {}), intent }),
      false,
      decision,
    );
  }

  closeInspectorPane(paneId: string): Promise<null> {
    return this.sendRequest<null>((id) => ({ type: "request", id, method: "close_inspector", paneId }));
  }

  dispatchAction(intent: ActionIntent, onDecision?: DecisionReceiver): Promise<ActionCenterSnapshot> {
    return this.sendRequest<ActionCenterSnapshot>((id) => ({ type: "request", id, method: "dispatch_action", intent }), false, onDecision);
  }

  lookupWorkRatingContext(workId: string): Promise<WorkRatingContext | null> {
    return this.sendRequest<WorkRatingContext | null>((id) => ({ type: "request", id, method: "lookup_work_rating_context", workId }));
  }

  openMediaFromView(tabId: string, viewPaneId: string, target: MediaOpenTarget): Promise<string | null> {
    return this.sendRequest<string | null>((id) => ({ type: "request", id, method: "open_media_from_view", tabId, viewPaneId, target }));
  }

  reconcilePanes(): Promise<unknown | null> {
    return this.sendRequest<unknown | null>((id) => ({ type: "request", id, method: "reconcile_panes" }));
  }

  reportPaneThumbnailRange(
    paneId: string,
    visibleStart: number,
    visibleEnd: number,
    prefetchPad = 8,
    derivationKind: ThumbnailDerivationKind = "image_preview",
    pixelTier: ThumbnailPixelTier = "small",
  ): Promise<null> {
    return this.sendRequest<null>((id) => ({
      type: "request", id, method: "report_pane_thumbnail_range", paneId, visibleStart, visibleEnd, prefetchPad, derivationKind, pixelTier,
    }));
  }

  loadListColumnPreferences(viewKey: string): Promise<ListColumnPreferences | null> {
    return this.sendRequest<ListColumnPreferences | null>((id) => ({ type: "request", id, method: "load_list_column_preferences", viewKey }));
  }

  saveListColumnPreferences(viewKey: string, prefs: ListColumnPreferences): Promise<null> {
    return this.sendRequest<null>((id) => ({ type: "request", id, method: "save_list_column_preferences", viewKey, prefs }));
  }

  listPendingOrdinaryCommands(): Promise<readonly OrdinaryJournalEntry[]> {
    return this.sendRequest((id) => ({ type: "request", id, method: "list_pending_ordinary_commands" }));
  }

  findPendingSaveAsByCommandId(commandId: string): Promise<unknown | null> {
    return this.sendRequest((id) => ({ type: "request", id, method: "find_pending_save_as_by_command_id", commandId }));
  }

  reconcilePending(): Promise<ActionCenterSnapshot> {
    return this.dispatchAction({ kind: "reconcile_pending" });
  }

  dispatchEditor(intent: ViewEditorIntent, onDecision?: DecisionReceiver): Promise<ViewEditorSnapshot | null> {
    return this.sendRequest<ViewEditorSnapshot | null>((id) => ({ type: "request", id, method: "dispatch_editor", intent }), false, onDecision);
  }

  dispatchActivity(intent: ActivityIntent, onDecision?: DecisionReceiver): Promise<ActivitySnapshot> {
    return this.sendRequest<null>((id) => ({ type: "request", id, method: "dispatch_activity", intent }), false, onDecision).then(() =>
      this.readRows("activity"),
    );
  }

  dispatchSubscriptions(intent: SubscriptionOpsIntent, onDecision?: DecisionReceiver): Promise<SubscriptionOpsSnapshot> {
    return this.sendRequest<SubscriptionOpsSnapshot>((id) => ({ type: "request", id, method: "dispatch_subscriptions", intent }), false, onDecision);
  }

  dispatchRoutes(intent: RouteOpsIntent, onDecision?: DecisionReceiver): Promise<RouteOpsSnapshot> {
    return this.sendRequest<RouteOpsSnapshot>((id) => ({ type: "request", id, method: "dispatch_routes", intent }), false, onDecision);
  }

  dispatchThumbnails(intent: Readonly<Record<string, unknown>>): Promise<ThumbnailWindowSnapshotLike | null> {
    return this.sendRequest<ThumbnailWindowSnapshotLike | null>((id) => ({ type: "request", id, method: "dispatch_thumbnails", intent }));
  }

  dispatchConnection(intent: ConnectionIntent, onDecision?: DecisionReceiver): Promise<ConnectionSnapshot> {
    return this.sendRequest<ConnectionSnapshot>((id) => ({ type: "request", id, method: "dispatch_connection", intent }), false, onDecision);
  }

  openMediaTarget(target: MediaOpenTargetInput): Promise<MediaOpenTargetResult> {
    let normalizedSize: string;
    try {
      normalizedSize = normalizeLosslessU64(target.expectedSize, "expectedSize");
    } catch (error) {
      return Promise.reject(
        new WorkerRpcError({
          code: "invalid_argument",
          message: error instanceof Error ? error.message : String(error),
        }),
      );
    }
    const wireTarget: MediaOpenTargetRequest = {
      itemId: target.itemId,
      entryId: target.entryId,
      displayName: target.displayName,
      expectedHash: target.expectedHash,
      expectedSize: normalizedSize,
      mediaType: target.mediaType,
    };
    return this.sendRequest<MediaOpenTargetResult>((id) => ({
      type: "request",
      id,
      method: "open_media_target",
      target: wireTarget,
    }));
  }

  closeMediaTarget(): Promise<null> {
    return this.sendRequest<null>((id) => ({
      type: "request",
      id,
      method: "close_media_target",
    }));
  }

  /**
   * Dispatch a Work rating (1..=5) preserving lossless `u64` `peer_id` decimal strings.
   */
  rateWork(
    workId: string,
    stars: StarRating,
    expectedVersion?: ItemVersion | null,
    options: {
      readonly commandId?: string;
      readonly bindingId?: string | null;
      readonly previousRating100?: number | null;
      readonly activeFilterMayExclude?: boolean;
    } = {},
  ): Promise<ActionCenterSnapshot> {
    return this.dispatchAction({
      kind: "rate_work",
      command_id: options.commandId ?? nextCommandId("rate"),
      work_id: workId,
      binding_id: options.bindingId ?? null,
      expected_version: expectedVersion != null ? normalizeItemVersion(expectedVersion) : null,
      previous_rating100: options.previousRating100 ?? null,
      input: { kind: "stars", stars },
      active_filter_may_exclude: Boolean(options.activeFilterMayExclude),
    });
  }

  /**
   * Dispatch a Work rating Clear (0 -> delete property) preserving lossless `u64` `peer_id`.
   */
  clearWorkRating(
    workId: string,
    expectedVersion?: ItemVersion | null,
    options: {
      readonly commandId?: string;
      readonly bindingId?: string | null;
      readonly previousRating100?: number | null;
      readonly activeFilterMayExclude?: boolean;
    } = {},
  ): Promise<ActionCenterSnapshot> {
    return this.dispatchAction({
      kind: "rate_work",
      command_id: options.commandId ?? nextCommandId("clear-rate"),
      work_id: workId,
      binding_id: options.bindingId ?? null,
      expected_version: expectedVersion != null ? normalizeItemVersion(expectedVersion) : null,
      previous_rating100: options.previousRating100 ?? null,
      input: { kind: "clear" },
      active_filter_may_exclude: Boolean(options.activeFilterMayExclude),
    });
  }

  /**
   * Dispatch Undo for the latest rating action preserving lossless `u64` `peer_id` strings.
   */
  undoRating(
    undoToken: UndoToken,
    newCommandId?: string,
  ): Promise<ActionCenterSnapshot> {
    return this.dispatchAction({
      kind: "dispatch_undo",
      new_command_id: newCommandId ?? nextCommandId("undo"),
      undo_token: normalizeUndoToken(undoToken),
    });
  }

  /**
   * Deterministically drain all child sessions in the Dedicated Web Worker,
   * close its WASM runtime, terminate the worker, and prevent resurrection.
   *
   * If the Worker already died with a fatal transport error, resolves
   * immediately with an explicit failed `WorkerCloseReport`.
   */
  close(): Promise<WorkerCloseReport> {
    if (this.closingPromise) return this.closingPromise;
    if (this.fatalCloseReport !== null) {
      this.closed = true;
      this.closingPromise = Promise.resolve(this.fatalCloseReport);
      return this.closingPromise;
    }

    this.closed = true;

    this.closingPromise = (async () => {
      let report: WorkerCloseReport;
      try {
        report = await this.sendRequest<WorkerCloseReport>(
          (id) => ({ type: "request", id, method: "close" }),
          true,
        );
      } catch (error) {
        if (this.fatalCloseReport !== null) {
          return this.fatalCloseReport;
        }
        report = {
          clean: false,
          errors: [error instanceof Error ? error.message : String(error)],
          drainedSessions: [],
          wasmClosed: false,
        };
      }

      if (this.fatalCloseReport !== null) {
        return this.fatalCloseReport;
      }

      for (const [id, entry] of Array.from(this.pending.entries())) {
        this.pending.delete(id);
        entry.reject(
          new WorkerRpcError({
            code: "closed",
            message: "Worker closed before pending RPC completed",
          }),
        );
      }

      this.terminated = true;
      this.revokeAllThumbnailUrls();
      this.unsubscribeMessage();
      this.unsubscribeError?.();
      this.factListeners.clear();
      this.transport.terminate();

      this.updateStatus({
        closed: true,
        busy: false,
        lastCloseReport: report,
      });

      return report;
    })();

    return this.closingPromise;
  }
}

// ---------------------------------------------------------------------------
// Host-Agnostic `TroveHostClient` Factory for `<WorkspaceShell />`
// ---------------------------------------------------------------------------

export interface CreateWebTroveHostClientOptions {
  /** Existing `TroveUiWorkerClient` to adapt (if omitted, a new Dedicated Worker client is created). */
  readonly client?: TroveUiWorkerClient;
  /** Optional `UiWorkerTransport` used when `client` is omitted. */
  readonly transport?: UiWorkerTransport;
  /** Optional external link opener (defaults to `window.open(..., "_blank", "noopener,noreferrer")`). */
  readonly openExternal?: (url: string) => Promise<void>;
  /** Optional callback invoked on worker RPC rejection (still propagates errors to awaiters). */
  readonly onError?: (error: unknown) => void;
}

export interface WebTroveHostClient extends TroveHostClient {
  readonly hostKind: "web";
  readonly capabilitiesStore: StoreAdapter<TroveHostCapabilities>;
  readonly workerClient: TroveUiWorkerClient;
  readonly statusStore: StoreAdapter<WebWorkerClientStatus>;
  readonly thumbnailsStore: StoreAdapter<ThumbnailWindowSnapshotLike | null>;
  readonly thumbnailUrlsStore: StoreAdapter<Readonly<Record<string, string>>>;
  registerVisibleThumbnail(request: ThumbnailRequestLike): () => void;
  settleMediaStageWork(
    paneId: string,
    task: HostTaskRef,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<MediaStageSnapshot | null>;
  settleWorkspaceWork(
    task: HostTaskRef,
    reply: Readonly<Record<string, unknown>>,
  ): Promise<WorkspaceSnapshot | null>;
  readMediaStageChunk(
    paneId: string,
    mediaGeneration: U64String,
    offset: number,
    length: number,
  ): Promise<MediaStageChunkResult>;
  loadMediaStageAsset(
    paneId: string,
    mediaGeneration: U64String,
    maxBytes?: number,
  ): Promise<MediaStageAssetResult>;
  connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot>;
  connectOpfsLocal(config: Omit<OpfsLocalConnectConfig, "mode">): Promise<ConnectionSnapshot>;
  connectHttpsRemote(config: Omit<HttpsRemoteConnectConfig, "mode">): Promise<ConnectionSnapshot>;
  disconnect(
    reason?: "offline" | "unauthorized",
    message?: string,
  ): Promise<ConnectionSnapshot>;
  onFact(listener: (fact: WorkerFactPushMessage) => void): () => void;
  dispose(): Promise<WorkerCloseReport>;
  close(): Promise<WorkerCloseReport>;
}

/**
 * Create a full Apple-parity `@trove/panels` `TroveHostClient` backed strictly
 * by `StoreAdapter<T>` snapshots streamed from the Dedicated Web Worker.
 */
export function createWebTroveHostClient(
  options: CreateWebTroveHostClientOptions = {},
): WebTroveHostClient {
  const workerClient = options.client ?? new TroveUiWorkerClient(options.transport);
  const ownsClient = options.client === undefined;
  const onError = options.onError;

  const track = async <T>(promise: Promise<T>): Promise<T> => {
    try {
      return await promise;
    } catch (error) {
      onError?.(error);
      throw error;
    }
  };

  const defaultOpenExternal = async (url: string): Promise<void> => {
    const trimmed = url.trim();
    if (!/^https?:\/\//i.test(trimmed)) {
      throw new Error("Only http:// and https:// external URLs may be opened from Web");
    }
    if (typeof window !== "undefined" && typeof window.open === "function") {
      window.open(trimmed, "_blank", "noopener,noreferrer");
    }
  };

  const hostClient: WebTroveHostClient = {
    hostKind: "web",
    get capabilities(): TroveHostCapabilities {
      return workerClient.capabilitiesStore.getSnapshot();
    },
    capabilitiesStore: workerClient.capabilitiesStore,
    workspaceStore: workerClient.workspaceStore,
    connectionStore: workerClient.connectionStore,
    actionCenterStore: workerClient.actionCenterStore,
    activityStore: workerClient.activityStore,
    subscriptionsStore: workerClient.subscriptionsStore,
    routesStore: workerClient.routesStore,
    viewEditorStore: workerClient.viewEditorStore,
    workerClient,
    statusStore: workerClient.statusStore,
    thumbnailsStore: workerClient.thumbnailsStore,
    thumbnailUrlsStore: workerClient.thumbnailUrlsStore,
    registerVisibleThumbnail: (req) => workerClient.registerVisibleThumbnail(req),
    settleMediaStageWork: (paneId, task, reply) =>
      workerClient.settleMediaStageWork(paneId, task, reply),
    settleWorkspaceWork: (task, reply) =>
      workerClient.settleWorkspaceWork(task, reply),
    readMediaStageChunk: (paneId, mediaGeneration, offset, length) =>
      workerClient.readMediaStageChunk(paneId, mediaGeneration, offset, length),
    loadMediaStageAsset: (paneId, mediaGeneration, maxBytes) =>
      workerClient.loadMediaStageAsset(paneId, mediaGeneration, maxBytes),

    getViewStore: (sessionId) => workerClient.getViewStore(sessionId),
    getMediaStageStore: (paneId) => workerClient.getMediaStageStore(paneId),
    getInspectorStore: (paneId) => workerClient.getInspectorStore(paneId),

    dispatchWorkspace: async (intent) => {
      await track(workerClient.dispatchWorkspace(intent));
    },

    computeWorkspaceLayout: async (bounds, chrome) => {
      if (workerClient.isClosed || workerClient.isFailed) {
        return createEmptyComputedLayout(bounds);
      }
      try {
        return await workerClient.computeWorkspaceLayout(bounds, chrome);
      } catch {
        return createEmptyComputedLayout(bounds);
      }
    },

    openView: async (sessionId, viewId, context) => {
      await track(workerClient.openViewSession(sessionId, viewId, context ?? null));
    },

    openBatchView: async (sessionId, batchContext) => {
      await track(workerClient.openBatchView(sessionId, batchContext));
    },

    dispatchView: async (sessionId, intent) => {
      if (intent.kind === "set_available_width" && (workerClient.isClosed || workerClient.isFailed)) {
        return;
      }
      await track(workerClient.dispatchView(intent, sessionId));
    },

    setViewportAnchor: async (sessionId, anchor) => {
      if (workerClient.isClosed || workerClient.isFailed) {
        return;
      }
      await track(workerClient.setViewportAnchor(anchor, sessionId));
    },

    reloadViewDefinition: async (sessionId, viewId) => {
      await track(workerClient.reloadViewDefinition(viewId, sessionId));
    },

    dispatchViewRowAction: async (sessionId, rowId, actionKey, payloadJson, target) => {
      await track(
        workerClient.dispatchViewRowAction(
          sessionId,
          rowId,
          actionKey,
          payloadJson ?? null,
          undefined,
          target,
        ),
      );
    },

    dispatchInspector: async (paneId, intent) => {
      await track(workerClient.dispatchInspector(intent, paneId));
    },

    dispatchActionCenter: async (intent) => {
      await track(workerClient.dispatchAction(intent));
    },

    lookupWorkRatingContext: async (workId) => {
      if (workerClient.isClosed || workerClient.isFailed) return null;
      try {
        return await workerClient.lookupWorkRatingContext(workId);
      } catch {
        return null;
      }
    },

    openMediaFromView: async (tabId, viewPaneId, target) => {
      if (workerClient.isClosed || workerClient.isFailed) return null;
      return track(workerClient.openMediaFromView(tabId, viewPaneId, target));
    },

    reportPaneThumbnailRange: async (paneId, visibleStart, visibleEnd, prefetchPad, derivationKind, pixelTier) => {
      if (workerClient.isClosed || workerClient.isFailed) return;
      await track(workerClient.reportPaneThumbnailRange(paneId, visibleStart, visibleEnd, prefetchPad, derivationKind, pixelTier));
    },

    loadListColumnPreferences: async (viewKey) => {
      if (workerClient.isClosed || workerClient.isFailed) return null;
      return workerClient.loadListColumnPreferences(viewKey);
    },

    saveListColumnPreferences: async (viewKey, prefs) => {
      if (workerClient.isClosed || workerClient.isFailed) return;
      await track(workerClient.saveListColumnPreferences(viewKey, prefs));
    },

    dispatchMediaStage: async (paneId, intent) => {
      await track(workerClient.dispatchMediaStage(paneId, intent));
    },

    openMediaSequenceFromView: async (paneId, sessionId, rowId, memberIndex) => {
      await track(
        workerClient.openMediaSequenceFromView(paneId, sessionId, rowId, memberIndex ?? null),
      );
    },

    openViewEditor: async (existingViewId) => {
      await track(workerClient.openViewEditor(existingViewId ?? null));
    },

    dispatchViewEditor: async (intent) => {
      await track(workerClient.dispatchEditor(intent));
    },

    reconcilePendingSaveAs: async () => {
      await track(workerClient.reconcilePendingSaveAs());
    },

    closeViewEditor: async () => {
      await track(workerClient.closeViewEditor());
    },

    dispatchActivity: async (intent) => {
      await track(workerClient.dispatchActivity(intent));
    },

    dispatchSubscriptions: async (intent) => {
      await track(workerClient.dispatchSubscriptions(intent));
    },

    dispatchRoutes: async (intent) => {
      await track(workerClient.dispatchRoutes(intent));
    },

    openExternal: options.openExternal ?? defaultOpenExternal,

    connect: (config) => track(workerClient.connect(config)),
    connectOpfsLocal: (config) => track(workerClient.connectOpfsLocal(config)),
    connectHttpsRemote: (config) => track(workerClient.connectHttpsRemote(config)),
    disconnect: (reason, message) => track(workerClient.disconnect(reason, message)),
    onFact: (listener) => workerClient.onFact(listener),

    dispose: () => {
      if (!ownsClient) {
        return Promise.resolve({
          clean: true,
          errors: [],
          drainedSessions: [],
          wasmClosed: false,
        });
      }
      return workerClient.close();
    },

    close: () => workerClient.close(),
  };

  return hostClient;
}
