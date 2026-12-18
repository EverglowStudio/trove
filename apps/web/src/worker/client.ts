/**
 * Main-thread typed RPC client & immutable `StoreAdapter<T>` bridge over the
 * Dedicated Web Worker (`trove.worker.ts`).
 *
 * Exposes `StoreAdapter<T>` instances directly compatible with
 * `@trove/components`'s `useSnapshotStore` and `@trove/panels`.
 */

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
  ViewIntent,
  ViewSessionSnapshot,
  ViewSpec,
} from "@trove/panels";
import { resolveWebCapabilities } from "../capabilities.ts";
import type { WebCapabilityMatrix } from "../capabilities.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialRuntimeMeta,
  createInitialViewSnapshot,
} from "./protocol.ts";
import type {
  HttpsRemoteConnectConfig,
  ListedViewsResult,
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  OpfsLocalConnectConfig,
  SnapshotDomain,
  SnapshotPushMessage,
  UiWorkerTransport,
  WebRuntimeSessionMeta,
  WorkerCloseReport,
  WorkerConnectConfig,
  WorkerOutboundMessage,
  WorkerRequest,
  WorkerSnapshotMap,
} from "./protocol.ts";
import { TroveWorkerRuntime } from "./runtime.ts";
import type { WorkerWasmBackend } from "./runtime.ts";

export interface WebWorkerClientStatus {
  readonly closed: boolean;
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

interface PendingRpc {
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: unknown) => void;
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
      const handler = (event: ErrorEvent) => {
        listener(event.error instanceof Error ? event.error : new Error(event.message || "Web Worker error"));
      };
      worker.addEventListener("error", handler);
      return () => worker.removeEventListener("error", handler);
    },
    terminate: () => worker.terminate(),
  };
}

/**
 * Create a deterministic in-memory `UiWorkerTransport` running `TroveWorkerRuntime`
 * asynchronously over microtasks — enables full end-to-end Worker RPC & snapshot
 * tests in Bun without requiring browser OPFS.
 */
export function createInMemoryWorkerTransport(
  backend: WorkerWasmBackend,
): { readonly transport: UiWorkerTransport; readonly runtime: TroveWorkerRuntime } {
  const listeners = new Set<(message: WorkerOutboundMessage) => void>();
  let terminated = false;

  const runtime = new TroveWorkerRuntime(backend, (outbound) => {
    if (terminated) return;
    queueMicrotask(() => {
      if (terminated) return;
      for (const listener of Array.from(listeners)) {
        listener(outbound);
      }
    });
  });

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
    terminate: () => {
      terminated = true;
      listeners.clear();
    },
  };

  return { transport, runtime };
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
  private nextRequestId = 1;
  private closed = false;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private inFlightRequests = 0;

  private readonly lastRevision: Record<SnapshotDomain, number> = {
    connection: -1,
    view: -1,
    inspector: -1,
    actions: -1,
    editor: -1,
    activity: -1,
  };

  private readonly lastGeneration: Record<SnapshotDomain, number> = {
    connection: -1,
    view: -1,
    inspector: -1,
    actions: -1,
    editor: -1,
    activity: -1,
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
      busy: false,
      meta: initialMeta,
      capabilities: resolveWebCapabilities({
        mode: initialMeta.mode,
        connection: initialConnection,
        hasPairedRemote: initialMeta.hasPairedRemote,
        remoteWritable: initialMeta.remoteWritable,
        remoteManagementAuthorized: initialMeta.remoteManagementAuthorized,
        opfsSupported: initialMeta.opfsSupported,
      }),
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
          this.updateStatus({
            lastError: { code: "internal", message: error.message },
          });
        })
      : null;
  }

  get isClosed(): boolean {
    return this.closed;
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

  private handleOutbound(message: WorkerOutboundMessage): void {
    if (message.type === "response") {
      const entry = this.pending.get(message.id);
      if (!entry) return;
      this.pending.delete(message.id);
      if (message.ok) {
        entry.resolve(message.result);
      } else {
        this.updateStatus({ lastError: message.error });
        entry.reject(new WorkerRpcError(message.error));
      }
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
    const prevRev = this.lastRevision[message.domain];
    const prevGen = this.lastGeneration[message.domain];

    // Enforce monotonic per-domain revision ordering so stale/duplicate frames
    // never overwrite newer state or trigger needless React re-renders.
    if (message.generation < prevGen) return;
    if (message.generation === prevGen && message.revision <= prevRev) return;

    this.lastRevision[message.domain] = message.revision;
    this.lastGeneration[message.domain] = message.generation;

    switch (message.domain) {
      case "connection":
        this.connectionAdapter.setSnapshot(message.snapshot as WorkerSnapshotMap["connection"]);
        this.updateStatus({});
        break;
      case "view":
        this.viewAdapter.setSnapshot(message.snapshot as WorkerSnapshotMap["view"]);
        break;
      case "inspector":
        this.inspectorAdapter.setSnapshot(message.snapshot as WorkerSnapshotMap["inspector"]);
        break;
      case "actions":
        this.actionCenterAdapter.setSnapshot(message.snapshot as WorkerSnapshotMap["actions"]);
        break;
      case "editor":
        this.viewEditorAdapter.setSnapshot(message.snapshot as WorkerSnapshotMap["editor"]);
        break;
      case "activity":
        this.activityAdapter.setSnapshot(message.snapshot as WorkerSnapshotMap["activity"]);
        break;
    }
  }

  private sendRequest<T>(
    build: (id: number) => WorkerRequest,
    allowWhenClosing = false,
  ): Promise<T> {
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
        resolve: (value) => resolve(value as T),
        reject,
      });
      try {
        this.transport.postMessage(build(id));
      } catch (error) {
        this.pending.delete(id);
        reject(error);
      }
    }).finally(() => {
      this.inFlightRequests = Math.max(0, this.inFlightRequests - 1);
      this.updateStatus({ busy: this.inFlightRequests > 0 });
    });
  }

  connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    this.updateStatus({ lastError: null });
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
    return this.sendRequest<ViewSessionSnapshot>((id) => ({
      type: "request",
      id,
      method: "open_view",
      viewId,
      ...(spec !== undefined ? { spec } : {}),
    }));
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

  dispatchView(intent: ViewIntent): Promise<ViewSessionSnapshot> {
    return this.sendRequest<ViewSessionSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_view",
      intent,
    }));
  }

  dispatchInspector(intent: InspectorIntent): Promise<InspectorSnapshot> {
    return this.sendRequest<InspectorSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_inspector",
      intent,
    }));
  }

  dispatchAction(intent: ActionIntent): Promise<ActionCenterSnapshot> {
    return this.sendRequest<ActionCenterSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_action",
      intent,
    }));
  }

  dispatchEditor(intent: ViewEditorIntent): Promise<ViewEditorSnapshot | null> {
    return this.sendRequest<ViewEditorSnapshot | null>((id) => ({
      type: "request",
      id,
      method: "dispatch_editor",
      intent,
    }));
  }

  dispatchActivity(intent: ActivityIntent): Promise<ActivitySnapshot> {
    return this.sendRequest<ActivitySnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_activity",
      intent,
    }));
  }

  dispatchConnection(intent: ConnectionIntent): Promise<ConnectionSnapshot> {
    return this.sendRequest<ConnectionSnapshot>((id) => ({
      type: "request",
      id,
      method: "dispatch_connection",
      intent,
    }));
  }

  openMediaTarget(target: MediaOpenTargetRequest): Promise<MediaOpenTargetResult> {
    return this.sendRequest<MediaOpenTargetResult>((id) => ({
      type: "request",
      id,
      method: "open_media_target",
      target,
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
   */
  close(): Promise<WorkerCloseReport> {
    if (this.closingPromise) return this.closingPromise;
    this.closed = true;

    this.closingPromise = (async () => {
      let report: WorkerCloseReport;
      try {
        report = await this.sendRequest<WorkerCloseReport>(
          (id) => ({ type: "request", id, method: "close" }),
          true,
        );
      } catch (error) {
        report = {
          clean: false,
          errors: [error instanceof Error ? error.message : String(error)],
          drainedSessions: [],
          wasmClosed: false,
        };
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
