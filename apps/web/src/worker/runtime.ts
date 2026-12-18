/**
 * Worker-side `trove-ui` & WASM session runtime.
 *
 * Designed to execute inside a Dedicated Web Worker (`trove.worker.ts`) so
 * OPFS SQLite access, WASM execution, and HTTPS peer queries never block the
 * browser's main UI thread. Also accepts an injectable `WorkerWasmBackend`
 * for deterministic offline Bun tests without real browser OPFS.
 */

import {
  normalizeItemVersion,
  normalizeUndoToken,
  normalizeViewSpec,
} from "@trove/panels";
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
  UiErrorCode,
  ViewEditorIntent,
  ViewEditorSnapshot,
  ViewIntent,
  ViewSessionSnapshot,
  ViewSpec,
} from "@trove/panels";
import {
  applyWebEditorCapabilityGating,
  applyWebViewCapabilityGating,
  createRevokedActivitySnapshot,
  createRevokedConnectionSnapshot,
  createRevokedInspectorSnapshot,
  createRevokedViewSnapshot,
  resolveWebCapabilities,
  WEB_CAPABILITY_REASONS,
} from "../capabilities.ts";
import type {
  ListedViewsResult,
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  SnapshotDomain,
  WebRuntimeSessionMeta,
  WorkerCloseReport,
  WorkerConnectConfig,
  WorkerOutboundMessage,
  WorkerRequest,
  WorkerSnapshotMap,
} from "./protocol.ts";
import {
  createInitialActionCenterSnapshot,
  createInitialActivitySnapshot,
  createInitialConnectionSnapshot,
  createInitialInspectorSnapshot,
  createInitialRuntimeMeta,
  createInitialViewSnapshot,
} from "./protocol.ts";

// ---------------------------------------------------------------------------
// Structural contracts mirroring UniFFI-generated `trove-ffi` UI handles
// ---------------------------------------------------------------------------

export interface WorkerSnapshotEnvelope {
  readonly revision: bigint | number;
  readonly generation: bigint | number;
  readonly json: string;
}

export interface WorkerAsyncStream<T> extends AsyncIterable<T> {
  readonly cancel?: () => Promise<void> | void;
}

export interface WorkerSessionCloseReport {
  readonly clean: boolean;
  readonly errors: readonly string[];
}

export interface WorkerSessionHandle {
  readonly snapshot: () => WorkerSnapshotEnvelope;
  readonly states: () => WorkerAsyncStream<WorkerSnapshotEnvelope>;
  readonly dispatchJson: (intentJson: string) => Promise<WorkerSnapshotEnvelope>;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

export interface WorkerUiAppHandle {
  readonly openConnection: () => WorkerSessionHandle;
  readonly openView: (
    sessionId: string,
    viewId: string,
    specJson: string | null,
  ) => Promise<WorkerSessionHandle>;
  readonly openInspector: () => WorkerSessionHandle;
  readonly openActionCenter: () => WorkerSessionHandle;
  readonly openViewEditor: (
    existingViewId: string | null,
    canPublishMounts: boolean,
  ) => Promise<WorkerSessionHandle>;
  readonly listViewsJson: () => Promise<string>;
  readonly openMediaTarget?: (target: MediaOpenTargetRequest) => Promise<unknown>;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

export interface WorkerLibraryHandle {
  readonly beginClose: () => void;
  readonly close: () => Promise<{ readonly firstError?: unknown } | void>;
}

export interface WorkerActivityBridge {
  readonly snapshot: () => ActivitySnapshot;
  readonly dispatch: (intent: ActivityIntent) => Promise<ActivitySnapshot>;
  readonly close?: () => Promise<void>;
}

export interface WorkerOpenedBundle {
  readonly library: WorkerLibraryHandle;
  readonly app: WorkerUiAppHandle;
  readonly activity?: WorkerActivityBridge | null;
  readonly opfsSupported?: boolean;
}

export interface WorkerWasmBackend {
  readonly openLibrary: (config: WorkerConnectConfig) => Promise<WorkerOpenedBundle>;
  readonly releaseReference?: (handle: unknown) => void;
  readonly isCancelledError?: (error: unknown) => boolean;
  readonly closeWasmRuntime: () => Promise<void> | void;
}

// ---------------------------------------------------------------------------
// Internal stream pump bookkeeping
// ---------------------------------------------------------------------------

interface ActiveSessionPump {
  readonly domain: SnapshotDomain;
  readonly name: string;
  readonly handle: WorkerSessionHandle;
  readonly stream: WorkerAsyncStream<WorkerSnapshotEnvelope>;
  cancelling: boolean;
  pump: Promise<void>;
}

function toNumberRevision(value: bigint | number): number {
  return typeof value === "bigint" ? Number(value) : value;
}

class HostCapabilityError extends Error {
  readonly uiError: UiError;

  constructor(code: UiErrorCode, message: string) {
    super(message);
    this.name = "HostCapabilityError";
    this.uiError = { code, message };
  }
}

function classifyError(error: unknown): UiError {
  if (error instanceof HostCapabilityError) {
    return error.uiError;
  }
  if (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    "message" in error &&
    typeof (error as { code: unknown }).code === "string" &&
    typeof (error as { message: unknown }).message === "string"
  ) {
    return error as UiError;
  }

  const rawMessage = error instanceof Error ? error.message : String(error);
  const variant =
    typeof error === "object" && error !== null && "variant" in error
      ? String((error as { variant: unknown }).variant)
      : "";

  let code: UiErrorCode = "internal";
  if (variant === "PermissionDenied" || /permission denied/i.test(rawMessage)) {
    code = "permission_denied";
  } else if (variant === "Unauthenticated" || /unauthenticated|unauthorized|401|revoked/i.test(rawMessage)) {
    code = "unauthenticated";
  } else if (variant === "NotFound") {
    code = "not_found";
  } else if (variant === "Conflict") {
    code = "conflict";
  } else if (variant === "VersionChanged") {
    code = "version_changed";
  } else if (variant === "Unsupported") {
    code = "unsupported";
  } else if (variant === "Closed") {
    code = "closed";
  } else if (variant === "InvalidInput") {
    code = "invalid_argument";
  } else if (variant === "Unavailable") {
    code = "unavailable";
  }
  return { code, message: rawMessage };
}

function normalizeActionIntentForWire(intent: ActionIntent): ActionIntent {
  if (intent.kind === "rate_work") {
    return {
      ...intent,
      expected_version:
        intent.expected_version != null
          ? normalizeItemVersion(intent.expected_version)
          : null,
    };
  }
  if (intent.kind === "dispatch_undo") {
    return {
      ...intent,
      undo_token: normalizeUndoToken(intent.undo_token),
    };
  }
  if (intent.kind === "dispatch" && intent.frozen.expected_version != null) {
    return {
      ...intent,
      frozen: {
        ...intent.frozen,
        expected_version: normalizeItemVersion(intent.frozen.expected_version),
      },
    };
  }
  return intent;
}

function normalizeInspectorIntentForWire(intent: InspectorIntent): InspectorIntent {
  if (intent.kind === "work_rating_updated") {
    return {
      ...intent,
      new_version: intent.new_version != null ? normalizeItemVersion(intent.new_version) : null,
    };
  }
  return intent;
}

function normalizeEditorIntentForWire(intent: ViewEditorIntent): ViewEditorIntent {
  if (intent.kind === "resolve_conflict_rebase_retry") {
    return {
      ...intent,
      resolved_spec: normalizeViewSpec(intent.resolved_spec),
    };
  }
  return intent;
}

function isWriteActionIntent(intent: ActionIntent): boolean {
  return (
    intent.kind === "rate_work" ||
    intent.kind === "dispatch_undo" ||
    (intent.kind === "dispatch" && intent.category !== "read_nav")
  );
}

function isWriteEditorIntent(intent: ViewEditorIntent): boolean {
  return (
    intent.kind === "save" ||
    intent.kind === "save_as" ||
    intent.kind === "resolve_conflict_rebase_retry" ||
    intent.kind === "re_randomize"
  );
}

/**
 * Worker-side coordinator owning the WASM runtime, `TroveLibrary`, `TroveUiApp`,
 * and all child `trove-ui` sessions.
 */
export class TroveWorkerRuntime {
  private closed = false;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private wasmInitialized = false;

  private library: WorkerLibraryHandle | null = null;
  private app: WorkerUiAppHandle | null = null;
  private activityBridge: WorkerActivityBridge | null = null;

  private connectionPump: ActiveSessionPump | null = null;
  private viewPump: ActiveSessionPump | null = null;
  private inspectorPump: ActiveSessionPump | null = null;
  private actionCenterPump: ActiveSessionPump | null = null;
  private viewEditorPump: ActiveSessionPump | null = null;

  private viewCounter = 0;
  private meta: WebRuntimeSessionMeta = createInitialRuntimeMeta();

  private snapshots: WorkerSnapshotMap = {
    connection: createInitialConnectionSnapshot(),
    view: createInitialViewSnapshot(),
    inspector: createInitialInspectorSnapshot(),
    actions: createInitialActionCenterSnapshot(),
    editor: null,
    activity: createInitialActivitySnapshot(),
  };

  private readonly revisions: Record<SnapshotDomain, number> = {
    connection: 0,
    view: 0,
    inspector: 0,
    actions: 0,
    editor: 0,
    activity: 0,
  };

  private readonly sessionEpochs: Record<SnapshotDomain, number> = {
    connection: 0,
    view: 0,
    inspector: 0,
    actions: 0,
    editor: 0,
    activity: 0,
  };

  constructor(
    private readonly backend: WorkerWasmBackend,
    private readonly emit: (message: WorkerOutboundMessage) => void,
  ) {}

  get isClosed(): boolean {
    return this.closed;
  }

  /**
   * Handle a single RPC request from the main thread and post a typed response.
   */
  async handleRequest(request: WorkerRequest): Promise<void> {
    if (request.method === "close") {
      try {
        const report = await this.close();
        this.emit({ type: "response", id: request.id, ok: true, result: report });
      } catch (error) {
        this.emit({ type: "response", id: request.id, ok: false, error: classifyError(error) });
      }
      return;
    }

    if (this.closed) {
      this.emit({
        type: "response",
        id: request.id,
        ok: false,
        error: {
          code: "closed",
          message: "Web Worker runtime is closed and cannot be resurrected",
        },
      });
      return;
    }

    try {
      const result = await this.dispatchRequest(request);
      this.emit({ type: "response", id: request.id, ok: true, result });
    } catch (error) {
      const uiError = classifyError(error);
      // Only genuine authentication revocation tears down the active session;
      // local host capability denials (e.g. read-only remote write) keep the
      // session connected and browsable.
      if (!(error instanceof HostCapabilityError) && uiError.code === "unauthenticated") {
        await this.applyRevocation("unauthorized", uiError);
      }
      this.emit({ type: "response", id: request.id, ok: false, error: uiError });
    }
  }

  private async dispatchRequest(request: Exclude<WorkerRequest, { method: "close" }>): Promise<unknown> {
    switch (request.method) {
      case "connect":
        return this.connect(request.config);
      case "disconnect":
        return this.disconnect(request.reason, request.message);
      case "open_view":
        return this.openView(request.viewId, request.spec ?? null);
      case "list_views":
        return this.listViews();
      case "open_view_editor":
        return this.openViewEditor(request.existingViewId);
      case "close_view_editor":
        return this.closeViewEditor();
      case "dispatch_view":
        return this.dispatchView(request.intent);
      case "dispatch_inspector":
        return this.dispatchInspector(request.intent);
      case "dispatch_action":
        return this.dispatchAction(request.intent);
      case "dispatch_editor":
        return this.dispatchEditor(request.intent);
      case "dispatch_activity":
        return this.dispatchActivity(request.intent);
      case "dispatch_connection":
        return this.dispatchConnection(request.intent);
      case "open_media_target":
        return this.openMediaTarget(request.target);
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
    });
  }

  private publishMeta(next: WebRuntimeSessionMeta): void {
    this.meta = next;
    this.emit({ type: "meta", meta: next });
  }

  private bumpSessionEpoch(domain: SnapshotDomain): number {
    this.sessionEpochs[domain] += 1;
    return this.sessionEpochs[domain];
  }

  private isActivePump(entry: ActiveSessionPump): boolean {
    switch (entry.domain) {
      case "connection":
        return this.connectionPump === entry;
      case "view":
        return this.viewPump === entry;
      case "inspector":
        return this.inspectorPump === entry;
      case "actions":
        return this.actionCenterPump === entry;
      case "editor":
        return this.viewEditorPump === entry;
      case "activity":
        return false;
    }
  }

  private publishSnapshot<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
    revisionHint?: number,
    generationHint?: number,
  ): void {
    const nextGen = Math.max(this.sessionEpochs[domain], generationHint ?? this.sessionEpochs[domain]);
    const nextRev =
      revisionHint !== undefined && revisionHint > this.revisions[domain]
        ? revisionHint
        : this.revisions[domain] + 1;

    this.revisions[domain] = nextRev;
    this.sessionEpochs[domain] = nextGen;
    this.snapshots = { ...this.snapshots, [domain]: snapshot };

    this.emit({
      type: "snapshot",
      domain,
      revision: nextRev,
      generation: nextGen,
      snapshot,
    });
  }

  private projectDomainSnapshot<K extends SnapshotDomain>(
    domain: K,
    raw: WorkerSnapshotMap[K],
  ): WorkerSnapshotMap[K] {
    const matrix = this.currentCapabilities();
    if (domain === "connection") {
      const conn = raw as ConnectionSnapshot;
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

    if (domain === "view") {
      return applyWebViewCapabilityGating(
        raw as ViewSessionSnapshot,
        matrix,
      ) as WorkerSnapshotMap[K];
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

  private parseAndPublishEnvelope<K extends SnapshotDomain>(
    domain: K,
    envelope: WorkerSnapshotEnvelope,
  ): WorkerSnapshotMap[K] {
    const parsed = JSON.parse(envelope.json) as WorkerSnapshotMap[K];
    const projected = this.projectDomainSnapshot(domain, parsed);
    const rev = toNumberRevision(envelope.revision);
    this.publishSnapshot(
      domain,
      projected,
      Math.max(rev, this.revisions[domain] + 1),
      this.sessionEpochs[domain],
    );
    return projected;
  }

  private startSessionPump(
    domain: SnapshotDomain,
    name: string,
    handle: WorkerSessionHandle,
  ): ActiveSessionPump {
    this.bumpSessionEpoch(domain);
    const stream = handle.states();
    const entry: ActiveSessionPump = {
      domain,
      name,
      handle,
      stream,
      cancelling: false,
      pump: Promise.resolve(),
    };

    entry.pump = (async () => {
      try {
        for await (const envelope of stream) {
          if (entry.cancelling || this.closed || !this.isActivePump(entry)) break;
          this.parseAndPublishEnvelope(domain, envelope);
        }
      } catch (error) {
        if (entry.cancelling || this.closed || !this.isActivePump(entry)) return;
        if (this.backend.isCancelledError?.(error)) return;
        const uiError = classifyError(error);
        if (uiError.code === "unauthenticated") {
          await this.applyRevocation("unauthorized", uiError);
        }
      }
    })();

    return entry;
  }

  private async stopSessionPump(
    pump: ActiveSessionPump | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!pump) return;
    pump.cancelling = true;
    try {
      const report = await pump.handle.close();
      drainedSessions.push(pump.name);
      if (!report.clean) {
        errors.push(...report.errors);
      }
    } catch (error) {
      errors.push(`${pump.name} close failed: ${String(error)}`);
    }
    try {
      await pump.stream.cancel?.();
    } catch (error) {
      if (!this.backend.isCancelledError?.(error)) {
        errors.push(`${pump.name} stream cancel failed: ${String(error)}`);
      }
    }
    try {
      await pump.pump;
    } catch (error) {
      if (!this.backend.isCancelledError?.(error)) {
        errors.push(`${pump.name} pump drain failed: ${String(error)}`);
      }
    }
    try {
      this.backend.releaseReference?.(pump.handle);
    } catch (error) {
      errors.push(`${pump.name} release failed: ${String(error)}`);
    }
  }

  private async teardownActiveSessions(
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    const editor = this.viewEditorPump;
    const view = this.viewPump;
    const inspector = this.inspectorPump;
    const actions = this.actionCenterPump;
    const connection = this.connectionPump;
    const activity = this.activityBridge;
    const app = this.app;
    const library = this.library;

    this.viewEditorPump = null;
    this.viewPump = null;
    this.inspectorPump = null;
    this.actionCenterPump = null;
    this.connectionPump = null;
    this.activityBridge = null;
    this.app = null;
    this.library = null;

    await Promise.all([
      this.stopSessionPump(editor, errors, drainedSessions),
      this.stopSessionPump(view, errors, drainedSessions),
      this.stopSessionPump(inspector, errors, drainedSessions),
      this.stopSessionPump(actions, errors, drainedSessions),
      this.stopSessionPump(connection, errors, drainedSessions),
    ]);

    if (activity?.close) {
      try {
        await activity.close();
        drainedSessions.push("activity");
      } catch (error) {
        errors.push(`activity close failed: ${String(error)}`);
      }
    }

    if (app) {
      try {
        const appReport = await app.close();
        drainedSessions.push("app");
        if (!appReport.clean) {
          errors.push(...appReport.errors);
        }
      } catch (error) {
        errors.push(`app close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(app);
      } catch (error) {
        errors.push(`app release failed: ${String(error)}`);
      }
    }

    if (library) {
      try {
        library.beginClose();
      } catch (error) {
        errors.push(`library beginClose failed: ${String(error)}`);
      }
      try {
        const libReport = await library.close();
        drainedSessions.push("library");
        if (libReport && libReport.firstError != null) {
          errors.push(`library close error: ${String(libReport.firstError)}`);
        }
      } catch (error) {
        errors.push(`library close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(library);
      } catch (error) {
        errors.push(`library release failed: ${String(error)}`);
      }
    }
  }

  private async connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    const errors: string[] = [];
    const drained: string[] = [];
    await this.teardownActiveSessions(errors, drained);
    if (this.closed) {
      throw { code: "closed", message: "Web Worker runtime was closed during connect" } satisfies UiError;
    }

    const bundle = await this.backend.openLibrary(config);
    this.wasmInitialized = true;

    if (this.closed) {
      // Closed while openLibrary was awaiting — drain immediately without resurrecting.
      try {
        await bundle.app.close();
      } catch {
        // Ignore teardown race; close() owns final report.
      }
      try {
        bundle.library.beginClose();
        await bundle.library.close();
      } catch {
        // Ignore teardown race.
      }
      throw { code: "closed", message: "Web Worker runtime was closed during connect" } satisfies UiError;
    }

    this.library = bundle.library;
    this.app = bundle.app;
    this.activityBridge = bundle.activity ?? null;

    this.publishMeta({
      mode: config.mode,
      hasPairedRemote: config.mode === "opfs_local" ? Boolean(config.hasPairedRemote) : false,
      remoteWritable: config.mode === "https_remote" ? (config.writable ?? true) : true,
      remoteManagementAuthorized:
        config.mode === "https_remote" ? Boolean(config.managementAuthorized) : false,
      opfsSupported: bundle.opfsSupported ?? true,
    });

    // Open and pump core UI sessions inside the worker.
    const connectionHandle = bundle.app.openConnection();
    this.connectionPump = this.startSessionPump("connection", "connection", connectionHandle);
    const connEnvelope = await connectionHandle.dispatchJson(JSON.stringify({ kind: "connect" }));
    const connSnapshot = this.parseAndPublishEnvelope("connection", connEnvelope);

    if (connSnapshot.phase === "unauthorized") {
      await this.applyRevocation("unauthorized", connSnapshot.last_error ?? null);
      return this.snapshots.connection;
    }

    const inspectorHandle = bundle.app.openInspector();
    this.inspectorPump = this.startSessionPump("inspector", "inspector", inspectorHandle);
    this.parseAndPublishEnvelope("inspector", inspectorHandle.snapshot());

    const actionHandle = bundle.app.openActionCenter();
    this.actionCenterPump = this.startSessionPump("actions", "action_center", actionHandle);
    this.parseAndPublishEnvelope("actions", actionHandle.snapshot());

    const initialViewId = config.initialViewId ?? "recent_imports";
    await this.openView(initialViewId, null);

    if (this.activityBridge) {
      this.publishSnapshot("activity", this.activityBridge.snapshot());
    } else {
      this.publishSnapshot(
        "activity",
        createInitialActivitySnapshot(
          config.nodeId ?? "web-worker",
          config.workspaceId,
        ),
      );
    }

    return this.snapshots.connection;
  }

  private async applyRevocation(
    reason: "offline" | "unauthorized",
    error?: UiError | null,
  ): Promise<ConnectionSnapshot> {
    const errors: string[] = [];
    const drained: string[] = [];
    await this.teardownActiveSessions(errors, drained);

    this.publishMeta({
      mode: "disconnected",
      hasPairedRemote: false,
      remoteWritable: false,
      remoteManagementAuthorized: false,
      opfsSupported: this.meta.opfsSupported,
    });

    const nextConn = createRevokedConnectionSnapshot(this.snapshots.connection, reason, error);
    this.publishSnapshot("connection", nextConn, undefined, this.bumpSessionEpoch("connection"));
    this.publishSnapshot(
      "view",
      createRevokedViewSnapshot(this.snapshots.view, reason),
      undefined,
      this.bumpSessionEpoch("view"),
    );
    this.publishSnapshot(
      "inspector",
      createRevokedInspectorSnapshot(this.snapshots.inspector, reason),
      undefined,
      this.bumpSessionEpoch("inspector"),
    );
    this.publishSnapshot("editor", null, undefined, this.bumpSessionEpoch("editor"));
    this.publishSnapshot(
      "activity",
      createRevokedActivitySnapshot(this.snapshots.activity, reason),
      undefined,
      this.bumpSessionEpoch("activity"),
    );
    return nextConn;
  }

  private async disconnect(
    reason: "offline" | "unauthorized",
    message?: string,
  ): Promise<ConnectionSnapshot> {
    const err: UiError | null = message
      ? { code: reason === "unauthorized" ? "unauthenticated" : "unavailable", message }
      : null;
    return this.applyRevocation(reason, err);
  }

  private requireApp(): WorkerUiAppHandle {
    if (!this.app) {
      throw {
        code: "failed_precondition",
        message: "No active library connection in Web Worker",
      } satisfies UiError;
    }
    return this.app;
  }

  private async openView(viewId: string, spec: ViewSpec | null): Promise<ViewSessionSnapshot> {
    const app = this.requireApp();
    const errors: string[] = [];
    const drained: string[] = [];
    if (this.viewPump) {
      const old = this.viewPump;
      this.viewPump = null;
      await this.stopSessionPump(old, errors, drained);
    }
    this.viewCounter += 1;
    const sessionId = `web-view-${this.viewCounter}`;
    const specJson = spec ? JSON.stringify(normalizeViewSpec(spec)) : null;
    const handle = await app.openView(sessionId, viewId, specJson);
    if (this.closed) {
      await handle.close();
      this.backend.releaseReference?.(handle);
      throw { code: "closed", message: "Web Worker runtime closed during open_view" } satisfies UiError;
    }
    this.viewPump = this.startSessionPump("view", sessionId, handle);
    return this.parseAndPublishEnvelope("view", handle.snapshot());
  }

  private async listViews(): Promise<ListedViewsResult> {
    const app = this.requireApp();
    const raw = await app.listViewsJson();
    const parsed = JSON.parse(raw) as ListedViewsResult;
    return {
      builtin: (parsed.builtin ?? []).map((item) => ({
        ...item,
        spec: normalizeViewSpec(item.spec),
      })),
      persisted: (parsed.persisted ?? []).map((rec) => ({
        ...rec,
        spec: normalizeViewSpec(rec.spec),
      })),
    };
  }

  private async openViewEditor(existingViewId: string | null): Promise<ViewEditorSnapshot> {
    const app = this.requireApp();
    const matrix = this.currentCapabilities();
    if (!matrix.editView.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }
    const errors: string[] = [];
    const drained: string[] = [];
    if (this.viewEditorPump) {
      const old = this.viewEditorPump;
      this.viewEditorPump = null;
      await this.stopSessionPump(old, errors, drained);
    }
    // Web hosts NEVER hold local desktop daemon mount-publish authority.
    const handle = await app.openViewEditor(existingViewId, matrix.publishMounts.allowed);
    if (this.closed) {
      await handle.close();
      this.backend.releaseReference?.(handle);
      throw { code: "closed", message: "Web Worker runtime closed during open_view_editor" } satisfies UiError;
    }
    this.viewEditorPump = this.startSessionPump("editor", "view_editor", handle);
    const snapshot = this.parseAndPublishEnvelope("editor", handle.snapshot());
    if (!snapshot) {
      throw { code: "internal", message: "ViewEditor returned null snapshot" } satisfies UiError;
    }
    return snapshot;
  }

  private async closeViewEditor(): Promise<null> {
    const errors: string[] = [];
    const drained: string[] = [];
    if (this.viewEditorPump) {
      const old = this.viewEditorPump;
      this.viewEditorPump = null;
      await this.stopSessionPump(old, errors, drained);
    }
    this.publishSnapshot("editor", null, undefined, this.bumpSessionEpoch("editor"));
    return null;
  }

  private async dispatchView(intent: ViewIntent): Promise<ViewSessionSnapshot> {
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
    if (!this.viewPump) {
      throw { code: "failed_precondition", message: "No active ViewSession in Web Worker" } satisfies UiError;
    }
    const wireIntent: ViewIntent =
      intent.kind === "change_query"
        ? { ...intent, spec: normalizeViewSpec(intent.spec) }
        : intent;
    const envelope = await this.viewPump.handle.dispatchJson(JSON.stringify(wireIntent));
    return this.parseAndPublishEnvelope("view", envelope);
  }

  private async dispatchInspector(intent: InspectorIntent): Promise<InspectorSnapshot> {
    if (!this.inspectorPump) {
      throw {
        code: "failed_precondition",
        message: "No active InspectorSession in Web Worker",
      } satisfies UiError;
    }
    const envelope = await this.inspectorPump.handle.dispatchJson(
      JSON.stringify(normalizeInspectorIntentForWire(intent)),
    );
    return this.parseAndPublishEnvelope("inspector", envelope);
  }

  private async dispatchAction(intent: ActionIntent): Promise<ActionCenterSnapshot> {
    const matrix = this.currentCapabilities();
    if (isWriteActionIntent(intent) && !matrix.rateWork.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }
    if (!this.actionCenterPump) {
      throw {
        code: "failed_precondition",
        message: "No active ActionCenter in Web Worker",
      } satisfies UiError;
    }
    const normalized = normalizeActionIntentForWire(intent);
    const envelope = await this.actionCenterPump.handle.dispatchJson(JSON.stringify(normalized));
    return this.parseAndPublishEnvelope("actions", envelope);
  }

  private async dispatchEditor(intent: ViewEditorIntent): Promise<ViewEditorSnapshot | null> {
    const matrix = this.currentCapabilities();
    if (intent.kind === "set_mount" && intent.mount?.publish && !matrix.publishMounts.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.publishMounts.reason ?? WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH,
      );
    }
    if (isWriteEditorIntent(intent) && !matrix.editView.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.editView.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
      );
    }
    if (intent.kind === "cancel") {
      return this.closeViewEditor();
    }
    if (!this.viewEditorPump) {
      throw {
        code: "failed_precondition",
        message: "No active ViewEditorSession in Web Worker",
      } satisfies UiError;
    }
    const envelope = await this.viewEditorPump.handle.dispatchJson(
      JSON.stringify(normalizeEditorIntentForWire(intent)),
    );
    return this.parseAndPublishEnvelope("editor", envelope);
  }

  private async dispatchActivity(intent: ActivityIntent): Promise<ActivitySnapshot> {
    const matrix = this.currentCapabilities();
    const isControlIntent =
      intent.kind === "pause_job" ||
      intent.kind === "resume_job" ||
      intent.kind === "cancel_job";
    if (isControlIntent && !matrix.jobControls.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
      );
    }
    if (!this.activityBridge) {
      throw {
        code: "unsupported",
        message:
          this.meta.mode === "opfs_local"
            ? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT
            : WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      } satisfies UiError;
    }
    const next = await this.activityBridge.dispatch(intent);
    this.publishSnapshot("activity", next);
    return next;
  }

  private async dispatchConnection(intent: ConnectionIntent): Promise<ConnectionSnapshot> {
    if (intent.kind === "disconnect") {
      return this.disconnect("offline", intent.reason);
    }
    if (!this.connectionPump) {
      throw {
        code: "failed_precondition",
        message: "No active ConnectionSession in Web Worker",
      } satisfies UiError;
    }
    const envelope = await this.connectionPump.handle.dispatchJson(JSON.stringify(intent));
    const snapshot = this.parseAndPublishEnvelope("connection", envelope);
    if (snapshot.phase === "unauthorized") {
      await this.applyRevocation("unauthorized", snapshot.last_error ?? null);
    }
    return this.snapshots.connection;
  }

  private async openMediaTarget(target: MediaOpenTargetRequest): Promise<MediaOpenTargetResult> {
    const matrix = this.currentCapabilities();
    if (!matrix.playback.allowed) {
      throw new HostCapabilityError(
        "permission_denied",
        matrix.playback.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_PLAYBACK,
      );
    }
    const app = this.requireApp();
    if (app.openMediaTarget) {
      const handle = await app.openMediaTarget(target);
      if (handle && typeof handle === "object") {
        if ("close" in handle && typeof (handle as { close: () => Promise<void> }).close === "function") {
          await (handle as { close: () => Promise<void> }).close();
        }
        this.backend.releaseReference?.(handle);
      }
    }
    return {
      ...target,
      mode: this.meta.mode,
    };
  }

  /**
   * Idempotently drain every active child session, close `TroveUiApp` &
   * `TroveLibrary`, and close the WASM runtime without resurrection.
   */
  close(): Promise<WorkerCloseReport> {
    if (this.closingPromise) return this.closingPromise;
    this.closed = true;

    this.closingPromise = (async () => {
      const errors: string[] = [];
      const drainedSessions: string[] = [];

      await this.teardownActiveSessions(errors, drainedSessions);

      let wasmClosed = false;
      try {
        await this.backend.closeWasmRuntime();
        wasmClosed = true;
      } catch (error) {
        errors.push(`wasm runtime close failed: ${String(error)}`);
      }

      this.publishMeta({
        mode: "disconnected",
        hasPairedRemote: false,
        remoteWritable: false,
        remoteManagementAuthorized: false,
        opfsSupported: this.meta.opfsSupported,
      });

      this.publishSnapshot("connection", {
        ...createRevokedConnectionSnapshot(this.snapshots.connection, "offline"),
        closed: true,
      });
      this.publishSnapshot("view", {
        ...createRevokedViewSnapshot(this.snapshots.view, "offline"),
        phase: { phase: "closed" },
      });
      this.publishSnapshot("inspector", {
        ...createRevokedInspectorSnapshot(this.snapshots.inspector, "offline"),
        phase: { phase: "closed" },
      });
      this.publishSnapshot("actions", {
        ...this.snapshots.actions,
        closed: true,
      });
      this.publishSnapshot("editor", null);
      this.publishSnapshot("activity", {
        ...createRevokedActivitySnapshot(this.snapshots.activity, "offline"),
        closed: true,
      });

      return {
        clean: errors.length === 0 && (wasmClosed || !this.wasmInitialized),
        errors,
        drainedSessions,
        wasmClosed,
      };
    })();

    return this.closingPromise;
  }
}
