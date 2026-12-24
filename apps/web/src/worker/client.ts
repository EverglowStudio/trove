/**
 * Main-thread typed RPC client & immutable `StoreAdapter<T>` bridge over the
 * Dedicated Web Worker (`trove.worker.ts`).
 *
 * Exposes `StoreAdapter<T>` instances directly compatible with
 * `@trove/components`'s `useSnapshotStore` and `@trove/panels`.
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
  ConnectionIntent,
  ConnectionSnapshot,
  InspectorIntent,
  InspectorSnapshot,
  ItemVersionInput,
  UiError,
  UndoToken,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewSessionSnapshot,
  ViewSpec,
} from "@trove/panels";
import {
  createRevokedActivitySnapshot,
  createRevokedConnectionSnapshot,
  createRevokedInspectorSnapshot,
  createRevokedViewSnapshot,
  resolveWebCapabilities,
} from "../capabilities.ts";
import type { WebCapabilityMatrix } from "../capabilities.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialRuntimeMeta,
  createInitialViewSnapshot,
  normalizeLosslessU64,
} from "./protocol.ts";
import type {
  HttpsRemoteConnectConfig,
  ListedViewsResult,
  MediaOpenTargetInput,
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  OpfsLocalConnectConfig,
  SnapshotDomain,
  SnapshotPushMessage,
  UiWorkerTransport,
  WebRuntimeSessionMeta,
  WebViewIntent,
  WorkerCloseReport,
  WorkerConnectConfig,
  WorkerOutboundMessage,
  WorkerRequest,
  WorkerSnapshotMap,
} from "./protocol.ts";
import { TroveWorkerRuntime } from "./runtime.ts";
import type { TroveWorkerRuntimeOptions, WorkerWasmBackend } from "./runtime.ts";

export {
  createBrowserCommandJournalStorage,
  createMemoryCommandJournalStorage,
  WebCommandJournal,
} from "./command-journal.ts";
export type { PersistedCommandEntry, WebCommandJournalStorage } from "./command-journal.ts";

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
  generation: bigint;
  revision: bigint;
  overlaySeq: number;
}

let commandCounter = 0;
function nextCommandId(prefix: string): string {
  commandCounter += 1;
  return `${prefix}-${Date.now()}-${commandCounter}`;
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
 * command-journal restart, and fatal-worker-error tests in Bun.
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
    {
      ledgerStorage: { load: async () => null, commit: async () => { throw new Error("No test ledger configured"); } },
      ...options,
    },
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
  private readonly recoveringRows = new Map<"view" | "activity", {
    handleId: number;
    ready: Promise<void>;
  }>();
  private nextRequestId = 1;
  private closed = false;
  private fatalError: UiError | null = null;
  private fatalCloseReport: WorkerCloseReport | null = null;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private inFlightRequests = 0;

  private readonly cursors: Record<SnapshotDomain, ClientDomainCursor> = {
    connection: { handleId: 0, generation: -1n, revision: -1n, overlaySeq: -1 },
    view: { handleId: 0, generation: -1n, revision: -1n, overlaySeq: -1 },
    inspector: { handleId: 0, generation: -1n, revision: -1n, overlaySeq: -1 },
    actions: { handleId: 0, generation: -1n, revision: -1n, overlaySeq: -1 },
    editor: { handleId: 0, generation: -1n, revision: -1n, overlaySeq: -1 },
    activity: { handleId: 0, generation: -1n, revision: -1n, overlaySeq: -1 },
  };

  private readonly connectionAdapter: WritableStoreAdapter<ConnectionSnapshot>;
  private readonly viewAdapter: WritableStoreAdapter<ViewSessionSnapshot>;
  private readonly inspectorAdapter: WritableStoreAdapter<InspectorSnapshot>;
  private readonly actionCenterAdapter: WritableStoreAdapter<ActionCenterSnapshot>;
  private readonly viewEditorAdapter: WritableStoreAdapter<ViewEditorSnapshot | null>;
  private readonly activityAdapter: WritableStoreAdapter<ActivitySnapshot>;
  private readonly statusAdapter: WritableStoreAdapter<WebWorkerClientStatus>;

  readonly connectionStore: StoreAdapter<ConnectionSnapshot>;
  readonly viewStore: StoreAdapter<ViewSessionSnapshot>;
  readonly inspectorStore: StoreAdapter<InspectorSnapshot>;
  readonly actionCenterStore: StoreAdapter<ActionCenterSnapshot>;
  readonly viewEditorStore: StoreAdapter<ViewEditorSnapshot | null>;
  readonly activityStore: StoreAdapter<ActivitySnapshot>;
  readonly statusStore: StoreAdapter<WebWorkerClientStatus>;

  constructor(transport?: UiWorkerTransport) {
    this.transport = transport ?? createDedicatedWorkerTransport();

    const initialConnection = createInitialConnectionSnapshot();
    const initialMeta = createInitialRuntimeMeta();

    this.connectionAdapter = createMemoryStoreAdapter(initialConnection);
    this.viewAdapter = createMemoryStoreAdapter(createInitialViewSnapshot());
    this.inspectorAdapter = createMemoryStoreAdapter(createInitialInspectorSnapshot());
    this.actionCenterAdapter = createMemoryStoreAdapter(createInitialActionCenterSnapshot());
    this.viewEditorAdapter = createMemoryStoreAdapter<ViewEditorSnapshot | null>(null);
    this.activityAdapter = createMemoryStoreAdapter(createInitialActivitySnapshot());
    this.statusAdapter = createMemoryStoreAdapter<WebWorkerClientStatus>({
      closed: false,
      failed: false,
      busy: false,
      meta: initialMeta,
      capabilities: this.recomputeCapabilities(initialMeta, initialConnection),
      lastError: null,
      lastCloseReport: null,
    });

    this.connectionStore = this.connectionAdapter;
    this.viewStore = this.viewAdapter;
    this.inspectorStore = this.inspectorAdapter;
    this.actionCenterStore = this.actionCenterAdapter;
    this.viewEditorStore = this.viewEditorAdapter;
    this.activityStore = this.activityAdapter;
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
    this.statusAdapter.updateSnapshot((current) => {
      const nextMeta = patch.meta ?? current.meta;
      const nextConnection = this.connectionAdapter.getSnapshot();
      return {
        ...current,
        ...patch,
        meta: nextMeta,
        capabilities: this.recomputeCapabilities(nextMeta, nextConnection),
      };
    });
  }

  /**
   * P1 #20: Immediately transition into a terminal failed state when the Worker
   * emits a fatal `error` / `messageerror` or dies unexpectedly:
   * - Reject ALL in-flight RPCs with a typed transport error,
   * - Clear `busy`,
   * - Invalidate capabilities & wipe ALL sensitive snapshots,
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
    this.inFlightRequests = 0;

    this.unsubscribeMessage();
    this.unsubscribeError?.();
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

    // Immediately wipe all sensitive domain snapshots & invalidate capabilities.
    const revokedConnection: ConnectionSnapshot = {
      ...createRevokedConnectionSnapshot(
        this.connectionAdapter.getSnapshot(),
        "offline",
        transportError,
      ),
      closed: true,
    };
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

    this.connectionAdapter.setSnapshot(revokedConnection);
    this.viewAdapter.setSnapshot(revokedView);
    this.inspectorAdapter.setSnapshot(revokedInspector);
    this.actionCenterAdapter.setSnapshot(revokedActions);
    this.viewEditorAdapter.setSnapshot(null);
    this.activityAdapter.setSnapshot(revokedActivity);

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

    // Reject EVERY outstanding RPC immediately with typed WorkerRpcError.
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

    if (message.type === "fact" && message.kind === "ledger_unavailable") {
      this.updateStatus({ lastError: message.payload as UiError });
      return;
    }
    if (message.type === "meta") {
      this.updateStatus({ meta: message.meta });
      return;
    }

    if (message.type === "snapshot") {
      this.applySnapshotPush(message);
    }
  }

  private applySnapshotPush(message: SnapshotPushMessage): void {
    if (this.fatalError !== null) return;

    const prev = this.cursors[message.domain];
    const msgGen =
      message.rustGeneration !== undefined
        ? BigInt(message.rustGeneration)
        : BigInt(message.generation);
    const msgRev =
      message.rustRevision !== undefined
        ? BigInt(message.rustRevision)
        : BigInt(message.revision);
    const msgOverlay = message.overlaySeq ?? 0;

    // P1 #13: Strictly enforce monotonic `(handleId, rustGeneration, rustRevision, overlaySeq)`.
    // Drop any message from a superseded handle or with older/duplicate `(generation, revision)`.
    if (message.handleId !== undefined) {
      if (message.handleId < prev.handleId) return;
      if (message.handleId === prev.handleId) {
        if (msgGen < prev.generation) return;
        if (msgGen === prev.generation && msgRev < prev.revision) return;
        if (msgGen === prev.generation && msgRev === prev.revision && msgOverlay <= prev.overlaySeq) {
          return;
        }
      }
    } else {
      if (msgGen < prev.generation) return;
      if (msgGen === prev.generation && msgRev < prev.revision) return;
      if (msgGen === prev.generation && msgRev === prev.revision && msgOverlay <= prev.overlaySeq) {
        return;
      }
    }

    let snapshot = message.snapshot;
    if (message.edits) {
      const { domain, handleId, edits } = message;
      if ((domain !== "view" && domain !== "activity") || handleId === undefined) return;
      const current = domain === "view" ? this.viewAdapter.getSnapshot() : this.activityAdapter.getSnapshot();
      const next = handleId === prev.handleId && msgGen === prev.generation &&
          edits.base === prev.revision && msgRev === edits.base + 1n
        ? applyDisplayPatch(current, snapshot as WorkerSnapshotMap["view" | "activity"], edits)
        : null;
      if (!next) {
        this.recoverRows(domain, handleId);
        return;
      }
      snapshot = next;
    }

    if (message.handleId !== undefined) prev.handleId = message.handleId;
    prev.generation = msgGen;
    prev.revision = msgRev;
    prev.overlaySeq = msgOverlay;

    switch (message.domain) {
      case "connection":
        this.connectionAdapter.setSnapshot(snapshot as WorkerSnapshotMap["connection"]);
        this.updateStatus({});
        break;
      case "view":
        this.viewAdapter.setSnapshot(snapshot as WorkerSnapshotMap["view"]);
        break;
      case "inspector":
        this.inspectorAdapter.setSnapshot(snapshot as WorkerSnapshotMap["inspector"]);
        break;
      case "actions":
        this.actionCenterAdapter.setSnapshot(snapshot as WorkerSnapshotMap["actions"]);
        break;
      case "editor":
        this.viewEditorAdapter.setSnapshot(snapshot as WorkerSnapshotMap["editor"]);
        break;
      case "activity":
        this.activityAdapter.setSnapshot(snapshot as WorkerSnapshotMap["activity"]);
        break;
    }
  }

  private recoverRows(domain: "view" | "activity", handleId: number): void {
    if (this.recoveringRows.get(domain)?.handleId === handleId) return;
    const ready = this.sendRequest<void>((id) => ({
      type: "request", id, method: "reset_rows", domain, handleId,
    })).finally(() => {
      if (this.recoveringRows.get(domain)?.ready === ready) this.recoveringRows.delete(domain);
    });
    this.recoveringRows.set(domain, { handleId, ready });
    void ready.catch(() => {});
  }

  private async readRows<K extends "view" | "activity">(domain: K): Promise<WorkerSnapshotMap[K]> {
    const recovery = this.recoveringRows.get(domain);
    if (recovery && recovery.handleId >= this.cursors[domain].handleId) {
      await recovery.ready;
      if (this.cursors[domain].handleId !== recovery.handleId) {
        throw new WorkerRpcError({ code: "cancelled", message: "Row owner changed during recovery" });
      }
    }
    return (domain === "view" ? this.viewAdapter.getSnapshot() : this.activityAdapter.getSnapshot()) as WorkerSnapshotMap[K];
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

  connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    if (this.fatalError === null) {
      this.updateStatus({ lastError: null });
    }
    return this.sendRequest<ConnectionSnapshot>((id) => ({
      type: "request",
      id,
      method: "connect",
      config,
    }));
  }

  connectOpfsLocal(
    config: Omit<OpfsLocalConnectConfig, "mode">,
  ): Promise<ConnectionSnapshot> {
    return this.connect({ mode: "opfs_local", ...config });
  }

  connectHttpsRemote(
    config: Omit<HttpsRemoteConnectConfig, "mode">,
  ): Promise<ConnectionSnapshot> {
    return this.connect({ mode: "https_remote", ...config });
  }

  disconnect(
    reason: "offline" | "unauthorized" = "offline",
    message?: string,
  ): Promise<ConnectionSnapshot> {
    return this.sendRequest<ConnectionSnapshot>((id) => ({
      type: "request",
      id,
      method: "disconnect",
      reason,
      ...(message !== undefined ? { message } : {}),
    }));
  }

  openView(viewId: string, spec?: ViewSpec | null): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request",
      id,
      method: "open_view",
      viewId,
      ...(spec !== undefined ? { spec } : {}),
    })).then(() => this.readRows("view"));
  }

  listViews(): Promise<ListedViewsResult> {
    return this.sendRequest<ListedViewsResult>((id) => ({
      type: "request",
      id,
      method: "list_views",
    }));
  }

  openViewEditor(existingViewId: string | null = null): Promise<ViewEditorSnapshot> {
    return this.sendRequest<ViewEditorSnapshot>((id) => ({
      type: "request",
      id,
      method: "open_view_editor",
      existingViewId,
    }));
  }

  closeViewEditor(): Promise<null> {
    return this.sendRequest<null>((id) => ({
      type: "request",
      id,
      method: "close_view_editor",
    }));
  }

  dispatchView(intent: WebViewIntent, onDecision?: DecisionReceiver): Promise<ViewSessionSnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request",
      id,
      method: "dispatch_view",
      intent,
    }), false, onDecision).then(() => this.readRows("view"));
  }

  dispatchInspector(intent: InspectorIntent, onDecision?: DecisionReceiver): Promise<InspectorSnapshot> {
    return this.sendRequest<InspectorSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_inspector",
      intent,
    }), false, onDecision);
  }

  dispatchAction(intent: ActionIntent, onDecision?: DecisionReceiver): Promise<ActionCenterSnapshot> {
    return this.sendRequest<ActionCenterSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_action",
      intent,
    }), false, onDecision);
  }

  reconcilePending(): Promise<ActionCenterSnapshot> {
    return this.dispatchAction({ kind: "reconcile_pending" });
  }

  dispatchEditor(intent: ViewEditorIntent, onDecision?: DecisionReceiver): Promise<ViewEditorSnapshot | null> {
    return this.sendRequest<ViewEditorSnapshot | null>((id) => ({
      type: "request",
      id,
      method: "dispatch_editor",
      intent,
    }), false, onDecision);
  }

  dispatchActivity(intent: ActivityIntent, onDecision?: DecisionReceiver): Promise<ActivitySnapshot> {
    return this.sendRequest<null>((id) => ({
      type: "request",
      id,
      method: "dispatch_activity",
      intent,
    }), false, onDecision).then(() => this.readRows("activity"));
  }

  dispatchConnection(intent: ConnectionIntent, onDecision?: DecisionReceiver): Promise<ConnectionSnapshot> {
    return this.sendRequest<ConnectionSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_connection",
      intent,
    }), false, onDecision);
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
    expectedVersion?: ItemVersionInput | null,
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
    expectedVersion?: ItemVersionInput | null,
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

      // Reject any straggler requests that did not settle before worker teardown.
      for (const [id, entry] of Array.from(this.pending.entries())) {
        this.pending.delete(id);
        entry.reject(
          new WorkerRpcError({
            code: "closed",
            message: "Worker closed before pending RPC completed",
          }),
        );
      }

      this.unsubscribeMessage();
      this.unsubscribeError?.();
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
