import { SaveAsJournal, browserLedgerStorage, type EditorHandle, type LedgerStorage } from "./save-as.ts";
/**
 * Worker-side `trove-ui` & WASM session runtime.
 *
 * Designed to execute inside a Dedicated Web Worker (`trove.worker.ts`) so
 * OPFS SQLite access, WASM execution, and HTTPS peer queries never block the
 * browser's main UI thread. Also accepts an injectable `WorkerWasmBackend`
 * and `WebCommandJournal` for deterministic offline Bun tests.
 */

import { RowReader, displayFrame, type DisplayPatch, type RowFrame, type RowSessionHandle } from "./row-frames.ts";
import {
  normalizeItemVersion,
  normalizeUndoToken,
  normalizeViewSpec,
} from "@trove/panels";
import type {
  ActionCategory,
  ActionCenterSnapshot,
  ActionIntent,
  ActionRecord,
  ActivityIntent,
  ActivitySnapshot,
  ActivityUnavailableReasonCode,
  ConnectionIntent,
  ConnectionSnapshot,
  FrozenActionTarget,
  InspectorIntent,
  InspectorSnapshot,
  UiError,
  UiErrorCode,
  ViewEditorIntent,
  ViewEditorSnapshot,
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
  createUnavailableActivitySnapshot,
  resolveWebCapabilities,
  sanitizeConnectionSyncCommits,
  WEB_CAPABILITY_REASONS,
} from "../capabilities.ts";
import {
  parseAndProjectRustActivitySnapshot,
  type PendingActivityWorkDirective,
  type WebManagementActivityExecutor,
  type WorkerActivitySessionHandle,
} from "./activity-bridge.ts";
import {
  createMemoryCommandJournalStorage,
  matchesCommand,
  persistedEntryToActionRecord,
  WebCommandJournal,
} from "./command-journal.ts";
import type { PersistedCommandEntry } from "./command-journal.ts";
import type {
  ListedViewsResult,
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  SnapshotDomain,
  WebRuntimeSessionMeta,
  WebViewIntent,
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
  normalizeLosslessU64,
  parseLosslessU64ToBigInt,
} from "./protocol.ts";

// ---------------------------------------------------------------------------
// Structural contracts mirroring UniFFI-generated `trove-ffi` UI handles
// ---------------------------------------------------------------------------

export interface WorkerSnapshotEnvelope {
  readonly decisionJson?: string | null;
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

/**
 * UniFFI `LibraryMediaOpenTarget` shape where `expectedSize` is a lossless
 * `bigint` (`u64`), never a JS floating-point `number`.
 */
export interface WorkerUniFfiMediaOpenTarget {
  readonly itemId: string;
  readonly entryId: string;
  readonly displayName: string;
  readonly expectedHash: string;
  readonly expectedSize: bigint;
  readonly mediaType: string;
}

export interface WorkerUiAppHandle {
  saveAsLibraryIdentity(): string;
  exportPendingSaveAsLedgerJson(): string;
  restorePendingSaveAsLedgerJson(json: string): void;
  readonly openConnection: () => WorkerSessionHandle;
  readonly openView: (
    sessionId: string,
    viewId: string,
    specJson: string | null,
  ) => Promise<RowSessionHandle>;
  readonly openInspector: () => WorkerSessionHandle;
  readonly openActionCenter: () => WorkerSessionHandle;
  readonly openViewEditor: (
    existingViewId: string | null,
    canPublishMounts: boolean,
  ) => Promise<EditorHandle>;
  readonly openActivity?: (
    managementNodeId: string | null,
    canControlJobs: boolean | null,
  ) => WorkerActivitySessionHandle;
  readonly setManagementAuthorization?: (
    localManagement: boolean,
    remoteManagement: boolean,
    managementNodeId: string | null,
  ) => Promise<string>;
  readonly listViewsJson: () => Promise<string>;
  readonly openMediaTarget?: (target: WorkerUniFfiMediaOpenTarget) => Promise<unknown>;
  readonly close: () => Promise<WorkerSessionCloseReport>;
}

export interface WorkerLibraryHandle {
  readonly beginClose: () => void;
  readonly close: () => Promise<{ readonly firstError?: unknown } | void>;
}

export interface WorkerOpenedBundle {
  readonly library: WorkerLibraryHandle;
  readonly app: WorkerUiAppHandle;
  /** Thin stateless ConnectRPC HTTPS work executor paired with Rust `TroveUiActivity`. */
  readonly activityExecutor?: WebManagementActivityExecutor | null;
  readonly opfsSupported?: boolean;
  readonly opfsUnavailableReason?: string | null;
  readonly playbackBridgeAvailable?: boolean;
}

export interface WorkerWasmBackend {
  readonly openLibrary: (config: WorkerConnectConfig) => Promise<WorkerOpenedBundle>;
  readonly releaseReference?: (handle: unknown) => void;
  readonly isCancelledError?: (error: unknown) => boolean;
  readonly closeWasmRuntime: () => Promise<void> | void;
}

export interface TroveWorkerRuntimeOptions {
  readonly ledgerStorage?: LedgerStorage;
  readonly commandJournal?: WebCommandJournal;
}

// ---------------------------------------------------------------------------
// Authoritative Action Allowlist (P1 #14 — never trust caller category!)
// ---------------------------------------------------------------------------

export const AUTHORITATIVE_ACTION_CATEGORIES: Readonly<Record<string, ActionCategory>> = {
  // Read & navigation actions (never mutate library or management state)
  "work.open": "read_nav",
  "work.preview": "read_nav",
  "work.inspect": "read_nav",
  "media.open": "read_nav",
  "media.preview": "read_nav",
  "view.open": "read_nav",
  "view.refresh": "read_nav",

  // Library write actions (require write capability)
  "work.rate": "work_write",
  "work.clearRating": "work_write",
  "work.clear_rating": "work_write",
  "work.undoRating": "work_write",
  "work.undo_rating": "work_write",
  "view.save": "work_write",
  "view.write": "work_write",
  "view.delete": "work_write",

  // Management configuration actions
  "mount.publish": "config_manage",
  "daemon.manage": "config_manage",
  "remote.manage": "config_manage",

  // Task / job control actions
  "job.pause": "task_control",
  "job.resume": "task_control",
  "job.cancel": "task_control",
  "job.retry": "task_control",
};

// ---------------------------------------------------------------------------
// Internal stream pump, handle cursor, and resource tracking
// ---------------------------------------------------------------------------

interface DispatchReceipt {
  decisionJson: string | null;
}

interface ActiveSessionPump {
  readonly ledger: SaveAsJournal | null;
  readonly waiting: Set<() => void>;
  ended: boolean;
  readonly domain: SnapshotDomain;
  readonly name: string;
  readonly handleId: number;
  readonly handle: WorkerSessionHandle;
  readonly stream: WorkerAsyncStream<WorkerSnapshotEnvelope | RowFrame>;
  cancelling: boolean;
  pump: Promise<void>;
}

interface RetainedMediaHandle {
  readonly id: number;
  readonly handle: unknown;
}

interface DomainCursor {
  handleId: number;
  hasPublishedRustEnvelope: boolean;
  rustGeneration: bigint;
  rustRevision: bigint;
  overlaySeq: number;
}

interface DetachedResources {
  readonly editor: ActiveSessionPump | null;
  readonly view: ActiveSessionPump | null;
  readonly inspector: ActiveSessionPump | null;
  readonly actions: ActiveSessionPump | null;
  readonly connection: ActiveSessionPump | null;
  readonly activityPump: ActiveSessionPump | null;
  readonly activityExecutor: WebManagementActivityExecutor | null;
  readonly media: RetainedMediaHandle | null;
  readonly app: WorkerUiAppHandle | null;
  readonly library: WorkerLibraryHandle | null;
}

function toBigIntVersion(value: bigint | number): bigint {
  if (typeof value === "bigint") return value;
  if (!Number.isFinite(value) || value < 0) return 0n;
  return BigInt(Math.trunc(value));
}

function toSafeWireNumber(value: bigint): number {
  const maxSafe = BigInt(Number.MAX_SAFE_INTEGER);
  return value > maxSafe ? Number.MAX_SAFE_INTEGER : Number(value);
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
  const errorName =
    typeof error === "object" && error !== null && "errorName" in error
      ? String((error as { errorName: unknown }).errorName)
      : "";
  const tag = variant || errorName;

  let code: UiErrorCode = "internal";
  if (tag === "PermissionDenied" || /permission denied|forbidden|403/i.test(rawMessage)) {
    code = "permission_denied";
  } else if (tag === "Unauthenticated" || /unauthenticated|unauthorized|401|revoked/i.test(rawMessage)) {
    code = "unauthenticated";
  } else if (tag === "NotFound") {
    code = "not_found";
  } else if (tag === "Conflict") {
    code = "conflict";
  } else if (tag === "VersionChanged") {
    code = "version_changed";
  } else if (tag === "Unsupported") {
    code = "unsupported";
  } else if (tag === "Closed") {
    code = "closed";
  } else if (tag === "InvalidInput" || error instanceof RangeError) {
    code = "invalid_argument";
  } else if (tag === "Unavailable") {
    code = "unavailable";
  }
  return { code, message: rawMessage };
}

function isAuthRevocationError(error: unknown, uiError: UiError): boolean {
  if (error instanceof HostCapabilityError) return false;
  return uiError.code === "unauthenticated" || uiError.code === "permission_denied";
}

function extractRevocationErrorFromSnapshot<K extends SnapshotDomain>(
  domain: K,
  snapshot: WorkerSnapshotMap[K],
): UiError | null {
  if (domain === "connection") {
    const conn = snapshot as ConnectionSnapshot;
    if (conn.phase === "unauthorized") {
      return (
        conn.last_error ?? {
          code: "unauthenticated",
          message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE,
        }
      );
    }
    if (
      conn.last_error?.code === "unauthenticated" ||
      conn.last_error?.code === "permission_denied"
    ) {
      return conn.last_error;
    }
    return null;
  }

  if (domain === "view") {
    const view = snapshot as ViewSessionSnapshot;
    if (view.phase.phase === "permission_denied") {
      return {
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE,
      };
    }
    if (
      view.phase.phase === "error" &&
      (view.phase.error.code === "permission_denied" ||
        view.phase.error.code === "unauthenticated")
    ) {
      return view.phase.error;
    }
    return null;
  }

  if (domain === "inspector") {
    const insp = snapshot as InspectorSnapshot;
    if (insp.phase.phase === "permission_denied") {
      return {
        code: "permission_denied",
        message: WEB_CAPABILITY_REASONS.UNAUTHORIZED_WRITE,
      };
    }
    if (
      insp.phase.phase === "error" &&
      (insp.phase.error.code === "permission_denied" ||
        insp.phase.error.code === "unauthenticated")
    ) {
      return insp.phase.error;
    }
    return null;
  }

  if (domain === "editor" && snapshot !== null) {
    const ed = snapshot as ViewEditorSnapshot;
    if (
      ed.phase.phase === "error" &&
      (ed.phase.error.code === "permission_denied" || ed.phase.error.code === "unauthenticated")
    ) {
      return ed.phase.error;
    }
    return null;
  }

  if (domain === "activity") {
    const act = snapshot as ActivitySnapshot;
    if (
      act.last_error?.code === "permission_denied" ||
      act.last_error?.code === "unauthenticated"
    ) {
      return act.last_error;
    }
    return null;
  }

  return null;
}

function normalizeViewIntentForWire(intent: WebViewIntent): Record<string, unknown> {
  if (intent.kind === "refresh" || intent.kind === "apply_refresh") {
    // Rust `ViewIntent::ApplyRefresh` serializes as `{ "kind": "apply_refresh" }`.
    return { kind: "apply_refresh" };
  }
  if (intent.kind === "change_query") {
    return { ...intent, spec: normalizeViewSpec(intent.spec) };
  }
  return intent as unknown as Record<string, unknown>;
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
  if (intent.kind === "dispatch") {
    const authoritative = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
    return {
      ...intent,
      category: authoritative ?? intent.category,
      frozen:
        intent.frozen.expected_version != null
          ? {
              ...intent.frozen,
              expected_version: normalizeItemVersion(intent.frozen.expected_version),
            }
          : intent.frozen,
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

function isWriteEditorIntent(intent: ViewEditorIntent): boolean {
  return (
    intent.kind === "save" ||
    intent.kind === "save_as" ||
    intent.kind === "resolve_conflict_rebase_retry" ||
    intent.kind === "re_randomize"
  );
}

function buildJournalEntryForAction(
  workspaceId: string,
  intent: ActionIntent,
  nowMs: number,
): PersistedCommandEntry | null {
  if (intent.kind === "rate_work") {
    const actionKey = intent.input.kind === "clear" ? "work.clearRating" : "work.rate";
    const frozen: FrozenActionTarget = {
      target_entity_id: intent.work_id,
      binding_id: intent.binding_id,
      expected_version:
        intent.expected_version != null ? normalizeItemVersion(intent.expected_version) : null,
      params: intent.input,
      previous_rating100: intent.previous_rating100,
      active_filter_may_exclude: intent.active_filter_may_exclude,
    };
    return {
      command_id: intent.command_id,
      workspace_id: workspaceId,
      category: "work_write",
      action_key: actionKey,
      target_entity_id: intent.work_id,
      frozen,
      idempotent_reconcilable: true,
      created_at_ms: nowMs,
      status: "pending",
      replay_intent: intent,
    };
  }
  if (intent.kind === "dispatch_undo") {
    const token = normalizeUndoToken(intent.undo_token);
    const actionKey = "work.undo_rating";
    const frozen: FrozenActionTarget = {
      target_entity_id: token.work_id,
      binding_id: null,
      expected_version: token.confirmed_version,
      params: {
        patch: token.restore_rating100 == null
          ? { kind: "clear" }
          : { kind: "exact", rating100: token.restore_rating100 },
        undo_of_command_id: token.original_command_id,
      },
      previous_rating100: null,
      active_filter_may_exclude: token.retain_playback,
    };
    return {
      command_id: intent.new_command_id,
      workspace_id: workspaceId,
      category: "work_write",
      action_key: actionKey,
      target_entity_id: token.work_id,
      frozen,
      idempotent_reconcilable: true,
      created_at_ms: nowMs,
      status: "pending",
      replay_intent: { ...intent, undo_token: token },
    };
  }
  if (intent.kind === "dispatch") {
    const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
    if (!authoritativeCategory || authoritativeCategory === "read_nav") {
      return null;
    }
    return {
      command_id: intent.command_id,
      workspace_id: workspaceId,
      category: authoritativeCategory,
      action_key: intent.action_key,
      target_entity_id: intent.frozen.target_entity_id,
      frozen:
        intent.frozen.expected_version != null
          ? {
              ...intent.frozen,
              expected_version: normalizeItemVersion(intent.frozen.expected_version),
            }
          : intent.frozen,
      idempotent_reconcilable: intent.idempotent_reconcilable,
      created_at_ms: nowMs,
      status: "pending",
      replay_intent: { ...intent, category: authoritativeCategory },
    };
  }
  return null;
}

function isDefinitiveNonTransportError(code: UiErrorCode): boolean {
  return (
    code === "invalid_argument" ||
    code === "permission_denied" ||
    code === "unauthenticated" ||
    code === "version_changed" ||
    code === "conflict" ||
    code === "not_found" ||
    code === "unsupported"
  );
}

/**
 * Worker-side coordinator owning the WASM runtime, `TroveLibrary`, `TroveUiApp`,
 * durable `WebCommandJournal`, and all child `trove-ui` sessions.
 */
export class TroveWorkerRuntime {
  private closed = false;
  private closingPromise: Promise<WorkerCloseReport> | null = null;
  private wasmInitialized = false;

  private library: WorkerLibraryHandle | null = null;
  private app: WorkerUiAppHandle | null = null;
  private activityExecutor: WebManagementActivityExecutor | null = null;
  private activeMediaHandle: RetainedMediaHandle | null = null;
  private activeWorkspaceId: string | null = null;

  private connectionPump: ActiveSessionPump | null = null;
  private viewPump: ActiveSessionPump | null = null;
  private inspectorPump: ActiveSessionPump | null = null;
  private actionCenterPump: ActiveSessionPump | null = null;
  private viewEditorPump: ActiveSessionPump | null = null;
  private activityPump: ActiveSessionPump | null = null;

  private viewCounter = 0;
  private mediaHandleCounter = 0;
  private connectEpoch = 0;
  private nextHandleId = 0;
  private opfsSupported = true;
  private opfsUnavailableReason: string | null = null;
  private meta: WebRuntimeSessionMeta = createInitialRuntimeMeta();

  private readonly ledgerStorage: LedgerStorage;
  private ledger: SaveAsJournal | null = null;
  private readonly commandJournal: WebCommandJournal;
  private readonly restoredUnresolved = new Map<string, PersistedCommandEntry>();
  private readonly reconcilingEntities = new Set<string>();

  private snapshots: WorkerSnapshotMap = {
    connection: createInitialConnectionSnapshot(),
    view: createInitialViewSnapshot(),
    inspector: createInitialInspectorSnapshot(),
    actions: createInitialActionCenterSnapshot(),
    editor: null,
    activity: createInitialActivitySnapshot(),
  };

  private readonly cursors: Record<SnapshotDomain, DomainCursor> = {
    connection: { handleId: 0, hasPublishedRustEnvelope: false, rustGeneration: 0n, rustRevision: 0n, overlaySeq: 0 },
    view: { handleId: 0, hasPublishedRustEnvelope: false, rustGeneration: 0n, rustRevision: 0n, overlaySeq: 0 },
    inspector: { handleId: 0, hasPublishedRustEnvelope: false, rustGeneration: 0n, rustRevision: 0n, overlaySeq: 0 },
    actions: { handleId: 0, hasPublishedRustEnvelope: false, rustGeneration: 0n, rustRevision: 0n, overlaySeq: 0 },
    editor: { handleId: 0, hasPublishedRustEnvelope: false, rustGeneration: 0n, rustRevision: 0n, overlaySeq: 0 },
    activity: { handleId: 0, hasPublishedRustEnvelope: false, rustGeneration: 0n, rustRevision: 0n, overlaySeq: 0 },
  };

  constructor(
    private readonly backend: WorkerWasmBackend,
    private readonly emit: (message: WorkerOutboundMessage) => void,
    options: TroveWorkerRuntimeOptions = {},
  ) {
    this.ledgerStorage = options.ledgerStorage ?? browserLedgerStorage;
    this.commandJournal =
      options.commandJournal ?? new WebCommandJournal(createMemoryCommandJournalStorage());
  }

  get isClosed(): boolean {
    return this.closed;
  }

  /**
   * Manually drive one staleness tick into Rust `TroveUiActivity`
   * for deterministic clock-driven tests.
   */
  async tickActivityStaleness(): Promise<void> {
    if (this.closed) return;
    await this.activityExecutor?.tickStaleness();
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

    const receipt: DispatchReceipt = { decisionJson: null };
    const operation = this.dispatchRequest(request, receipt);
    // Connect and disconnect invalidate their previous route synchronously.
    const requestEpoch = this.connectEpoch;
    try {
      const value = await operation;
      if ("intent" in request && request.method !== "dispatch_connection" &&
          requestEpoch !== this.connectEpoch) {
        throw { code: "cancelled", message: "Dispatch owner changed" } satisfies UiError;
      }
      // Snapshot pushes are ordered before acknowledgements on this port.
      // Acknowledge list dispatches without sending the same rows twice.
      const result = request.method === "dispatch_view" || request.method === "dispatch_activity"
        || request.method === "open_view" ? null : value;
      this.emit({ type: "response", id: request.id, ok: true, result, ...receipt });
    } catch (error) {
      const uiError = classifyError(error);
      // Authoritative backend PermissionDenied OR Unauthenticated immediately
      // revokes the active session and clears all sensitive domain snapshots.
      // Local HostCapabilityError denials keep read-only sessions connected.
      if (isAuthRevocationError(error, uiError) && requestEpoch === this.connectEpoch) {
        await this.applyRevocation("unauthorized", uiError);
      }
      this.emit({ type: "response", id: request.id, ok: false, error: uiError });
    }
  }

  private async dispatchRequest(
    request: Exclude<WorkerRequest, { method: "close" }>,
    receipt: DispatchReceipt,
  ): Promise<unknown> {
    switch (request.method) {
      case "connect":
        return this.connect(request.config);
      case "disconnect":
        return this.disconnect(request.reason, request.message);
      case "open_view":
        return this.openView(request.viewId, request.spec ?? null);
      case "reset_rows": {
        const domain = request.domain;
        const cursor = this.cursors[domain];
        if (cursor.handleId === request.handleId) {
          this.emit({
            type: "snapshot", domain, handleId: cursor.handleId,
            generation: toSafeWireNumber(cursor.rustGeneration),
            revision: toSafeWireNumber(cursor.rustRevision),
            rustGeneration: String(cursor.rustGeneration), rustRevision: String(cursor.rustRevision),
            overlaySeq: cursor.overlaySeq, snapshot: this.snapshots[domain],
          });
        }
        return null;
      }
      case "list_views":
        return this.listViews();
      case "open_view_editor":
        return this.openViewEditor(request.existingViewId);
      case "close_view_editor":
        return this.closeViewEditor();
      case "dispatch_view":
        return this.dispatchView(request.intent, receipt);
      case "dispatch_inspector":
        return this.dispatchInspector(request.intent, receipt);
      case "dispatch_action":
        return this.dispatchAction(request.intent, receipt);
      case "dispatch_editor":
        return this.dispatchEditor(request.intent, receipt);
      case "dispatch_activity":
        return this.dispatchActivity(request.intent, receipt);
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

  private allocateHandleId(domain: SnapshotDomain): number {
    this.nextHandleId += 1;
    const handleId = this.nextHandleId;
    this.cursors[domain] = {
      handleId,
      hasPublishedRustEnvelope: false,
      rustGeneration: 0n,
      rustRevision: 0n,
      overlaySeq: 0,
    };
    return handleId;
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
        return this.activityPump === entry;
    }
  }

  /**
   * Publish a worker-synthesized domain reset (switch, disconnect, revocation,
   * close, or unavailable state) under a brand-new monotonic `handleId`.
   */
  private publishSyntheticReset<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
  ): void {
    const handleId = this.allocateHandleId(domain);
    this.snapshots = { ...this.snapshots, [domain]: snapshot };
    this.emit({
      type: "snapshot",
      domain,
      handleId,
      generation: 0,
      revision: 0,
      rustGeneration: "0",
      rustRevision: "0",
      overlaySeq: 0,
      snapshot,
    });
  }

  /**
   * Publish an updated projection overlay for the CURRENT `(handleId, rustGen, rustRev)`
   * without ever fabricating or advancing Rust's revision counter.
   */
  private publishLocalOverlay<K extends SnapshotDomain>(
    domain: K,
    snapshot: WorkerSnapshotMap[K],
  ): void {
    const cursor = this.cursors[domain];
    cursor.overlaySeq += 1;
    this.snapshots = { ...this.snapshots, [domain]: snapshot };
    this.emit({
      type: "snapshot",
      domain,
      handleId: cursor.handleId,
      generation: toSafeWireNumber(cursor.rustGeneration),
      revision: toSafeWireNumber(cursor.rustRevision),
      rustGeneration: cursor.rustGeneration.toString(10),
      rustRevision: cursor.rustRevision.toString(10),
      overlaySeq: cursor.overlaySeq,
      snapshot,
    });
  }

  private projectDomainSnapshot<K extends SnapshotDomain>(
    domain: K,
    raw: WorkerSnapshotMap[K],
  ): WorkerSnapshotMap[K] {
    if (domain === "connection") {
      let conn = sanitizeConnectionSyncCommits(raw as ConnectionSnapshot);
      const pendingIds = Array.from(this.restoredUnresolved.keys());
      if (pendingIds.length > 0) {
        const mergedIds = Array.from(new Set([...conn.reconciling_commands, ...pendingIds]));
        conn = { ...conn, reconciling_commands: mergedIds };
      }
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

    if (domain === "actions") {
      const snap = raw as ActionCenterSnapshot;
      if (this.restoredUnresolved.size === 0) return snap as WorkerSnapshotMap[K];
      const commands: Record<string, ActionRecord> = { ...snap.commands };
      const activeByEntity: Record<string, string> = { ...snap.active_by_entity };
      let addedUnresolved = 0;

      for (const [cmdId, entry] of this.restoredUnresolved.entries()) {
        const existing = commands[cmdId];
        if (existing && matchesCommand(entry, existing)) continue;
        commands[cmdId] = persistedEntryToActionRecord(entry);
        if (!activeByEntity[entry.target_entity_id]) {
          activeByEntity[entry.target_entity_id] = cmdId;
        }
        addedUnresolved += 1;
      }

      if (addedUnresolved === 0) return snap as WorkerSnapshotMap[K];
      return {
        ...snap,
        commands,
        active_by_entity: activeByEntity,
        unresolved_count: Math.max(snap.unresolved_count, snap.unresolved_count + addedUnresolved),
      } as WorkerSnapshotMap[K];
    }

    const matrix = this.currentCapabilities();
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

  /**
   * Parse and publish a Rust `WorkerSnapshotEnvelope` strictly enforcing
   * `(handleId, rustGeneration, rustRevision)` monotonicity.
   *
   * NEVER invents or promotes stale revisions (`Math.max(rev, current + 1)`).
   * Returns `true` if published, `false` if dropped (stale, superseded, or revoked).
   */
  private tryPublishRustEnvelope<K extends SnapshotDomain>(
    domain: K,
    envelope: WorkerSnapshotEnvelope,
    pump: ActiveSessionPump,
    decoded?: WorkerSnapshotMap["view" | "activity"],
    edits?: DisplayPatch | null,
  ): boolean {
    if (this.closed || pump.cancelling || !this.isActivePump(pump)) {
      return false;
    }
    const cursor = this.cursors[domain];
    if (cursor.handleId !== pump.handleId) {
      return false;
    }

    const rustGen = toBigIntVersion(envelope.generation);
    const rustRev = toBigIntVersion(envelope.revision);

    if (cursor.hasPublishedRustEnvelope) {
      if (rustGen < cursor.rustGeneration) {
        return false;
      }
      if (rustGen === cursor.rustGeneration && rustRev <= cursor.rustRevision) {
        return false;
      }
    }

    let parsed: WorkerSnapshotMap[K];
    let activityPendingWork: readonly PendingActivityWorkDirective[] | null = null;
    if (domain === "activity") {
      const matrix = this.currentCapabilities();
      const projectedActivity = parseAndProjectRustActivitySnapshot((decoded as ActivitySnapshot | undefined) ?? envelope.json, {
        canControlJobs: matrix.jobControls.allowed,
        ...(this.activityExecutor
          ? {
              getAuthoritativeJobCapabilities: (runCommandId) =>
                this.activityExecutor?.getAuthoritativeJobCapabilities(runCommandId) ?? null,
            }
          : {}),
      });
      parsed = projectedActivity.snapshot as WorkerSnapshotMap[K];
      activityPendingWork = projectedActivity.pendingWork;
    } else {
      parsed = (decoded ?? JSON.parse(envelope.json)) as WorkerSnapshotMap[K];
    }

    // Any streamed or returned authorization revocation immediately wipes ALL
    // sibling domains and tears down the active session!
    const revocationError = extractRevocationErrorFromSnapshot(domain, parsed);
    if (revocationError !== null) {
      this.scheduleRevocation("unauthorized", revocationError);
      return false;
    }

    // Reconcile restored unresolved command map BEFORE projecting so settled
    // commands disappear immediately from the overlay and durable journal.
    let settledRestoredAny = false;
    if (domain === "actions" && this.activeWorkspaceId) {
      const actionSnap = parsed as ActionCenterSnapshot;
      for (const rec of Object.values(actionSnap.commands)) {
        if (rec.status.status === "succeeded" || rec.status.status === "failed") {
          const entry = this.restoredUnresolved.get(rec.command_id);
          if (entry && matchesCommand(entry, rec)) {
            this.restoredUnresolved.delete(rec.command_id);
            settledRestoredAny = true;
          }
        }
      }
      void this.commandJournal.syncFromActionSnapshot(this.activeWorkspaceId, actionSnap);
    }

    const projected = domain === "activity" ? parsed : this.projectDomainSnapshot(domain, parsed);

    if (domain === "connection" && this.activityPump &&
        this.snapshots.connection.capabilities.remote_management &&
        (projected as ConnectionSnapshot).phase === "connected" &&
        !(projected as ConnectionSnapshot).capabilities.remote_management) {
      this.scheduleRevocation("unauthorized", {
        code: "permission_denied", message: WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
      });
      return false;
    }

    const display = edits && (domain === "view" || domain === "activity")
      && cursor.hasPublishedRustEnvelope && cursor.rustGeneration === rustGen
      && cursor.rustRevision === edits.base
      ? displayFrame(this.snapshots[domain] as WorkerSnapshotMap["view" | "activity"], projected as WorkerSnapshotMap["view" | "activity"], edits)
      : null;
    cursor.hasPublishedRustEnvelope = true;
    cursor.rustGeneration = rustGen;
    cursor.rustRevision = rustRev;
    cursor.overlaySeq = 0;

    this.snapshots = { ...this.snapshots, [domain]: projected };
    this.emit({
      type: "snapshot",
      domain,
      handleId: pump.handleId,
      generation: toSafeWireNumber(rustGen),
      revision: toSafeWireNumber(rustRev),
      rustGeneration: rustGen.toString(10),
      rustRevision: rustRev.toString(10),
      overlaySeq: 0,
      ...(display ?? { snapshot: projected }),
    });

    if (pump.ledger) {
      void pump.ledger.flush().catch(() => {
        if (this.isActivePump(pump)) this.reportLedgerFailure();
      });
    }
    if (domain === "activity" && activityPendingWork !== null) {
      this.activityExecutor?.syncFromRustSnapshot(
        projected as ActivitySnapshot,
        activityPendingWork,
      );
    }

    if (settledRestoredAny && this.connectionPump && this.snapshots.connection.phase === "connected") {
      const remaining = Array.from(this.restoredUnresolved.keys());
      this.publishLocalOverlay("connection", {
        ...this.snapshots.connection,
        reconciling_commands: remaining,
      });
    }

    return true;
  }

  // A dispatch response is an acknowledgement, never a second row producer.
  // A slow reader may jump past the acknowledged revision via a full reset.
  private async waitForRows(pump: ActiveSessionPump, envelope: WorkerSnapshotEnvelope): Promise<void> {
    const generation = toBigIntVersion(envelope.generation);
    const revision = toBigIntVersion(envelope.revision);
    while (!this.closed && !pump.cancelling && this.isActivePump(pump)) {
      const cursor = this.cursors[pump.domain];
      if (cursor.handleId !== pump.handleId) break;
      if (cursor.hasPublishedRustEnvelope && (cursor.rustGeneration > generation ||
          (cursor.rustGeneration === generation && cursor.rustRevision >= revision))) return;
      if (pump.ended) break;
      await new Promise<void>((resolve) => pump.waiting.add(resolve));
    }
    throw { code: "cancelled", message: "Row subscription was replaced or closed" } satisfies UiError;
  }

  private startSessionPump(
    domain: SnapshotDomain,
    name: string,
    handle: WorkerSessionHandle,
  ): ActiveSessionPump {
    const handleId = this.allocateHandleId(domain);
    const reader = domain === "view" || domain === "activity"
      ? new RowReader(domain, () => handle.snapshot()) : null;
    const stream = reader ? (handle as RowSessionHandle).rowUpdates() : handle.states();
    const entry: ActiveSessionPump = {
      domain,
      name,
      handleId,
      handle,
      stream,
      cancelling: false,
      ended: false,
      waiting: new Set(),
      ledger: domain === "editor" ? this.ledger : null,
      pump: Promise.resolve(),
    };

    entry.pump = (async () => {
      try {
        for await (const frame of stream) {
          if (entry.cancelling || this.closed || !this.isActivePump(entry)) break;
          if ("lists" in frame) {
            const update = reader!.read(frame);
            if (update) this.tryPublishRustEnvelope(domain, update.envelope, entry, update.value, update.patch);
            for (const wake of entry.waiting) wake();
            entry.waiting.clear();
          } else {
            this.tryPublishRustEnvelope(domain, frame, entry);
          }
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
        for (const wake of entry.waiting) wake();
        entry.waiting.clear();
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
    for (const wake of pump.waiting) wake();
    pump.waiting.clear();
    if (pump.ledger) await pump.ledger.flush().catch(() => errors.push("Save-As checkpoint drain failed"));
    try {
      const report = await pump.handle.close();
      if (pump.ledger) await pump.ledger.flush().catch(() => errors.push("Save-As ledger flush failed"));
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

  private async closeRetainedMediaHandle(
    retained: RetainedMediaHandle | null,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    if (!retained) return;
    const { handle } = retained;
    if (handle && typeof handle === "object") {
      if ("close" in handle && typeof (handle as { close: () => Promise<unknown> }).close === "function") {
        try {
          await (handle as { close: () => Promise<unknown> }).close();
          drainedSessions.push(`media:${retained.id}`);
        } catch (error) {
          errors.push(`media:${retained.id} close failed: ${String(error)}`);
        }
      }
      try {
        this.backend.releaseReference?.(handle);
      } catch (error) {
        errors.push(`media:${retained.id} release failed: ${String(error)}`);
      }
    }
  }

  /**
   * Synchronously detach all active session pumps, handles, and workspace-scoped
   * in-memory state so NO in-flight frame or dispatch reply from the previous
   * route can ever publish after this call.
   */
  private detachActiveResources(): DetachedResources {
    const detached: DetachedResources = {
      editor: this.viewEditorPump,
      view: this.viewPump,
      inspector: this.inspectorPump,
      actions: this.actionCenterPump,
      connection: this.connectionPump,
      activityPump: this.activityPump,
      activityExecutor: this.activityExecutor,
      media: this.activeMediaHandle,
      app: this.app,
      library: this.library,
    };

    if (detached.editor) detached.editor.cancelling = true;
    if (detached.view) detached.view.cancelling = true;
    if (detached.inspector) detached.inspector.cancelling = true;
    if (detached.actions) detached.actions.cancelling = true;
    if (detached.connection) detached.connection.cancelling = true;
    if (detached.activityPump) detached.activityPump.cancelling = true;

    this.viewEditorPump = null;
    this.viewPump = null;
    this.inspectorPump = null;
    this.actionCenterPump = null;
    this.connectionPump = null;
    this.activityPump = null;
    this.activityExecutor = null;
    this.activeMediaHandle = null;
    this.app = null;
    this.ledger = null;
    this.library = null;
    this.activeWorkspaceId = null;
    this.restoredUnresolved.clear();
    this.reconcilingEntities.clear();

    return detached;
  }

  private async teardownDetachedResources(
    detached: DetachedResources,
    errors: string[],
    drainedSessions: string[],
  ): Promise<void> {
    // Fix #8: Drain the activity transport executor (abort controllers, cancel
    // readers, AND await EVERY in-flight fetch/stream promise to settle) BEFORE
    // reporting `"activity"` drained or closing Rust `app`/`library`!
    if (detached.activityExecutor) {
      try {
        await detached.activityExecutor.close();
        drainedSessions.push("activity_executor");
      } catch (error) {
        errors.push(`activity executor close failed: ${String(error)}`);
      }
    }

    await Promise.all([
      this.stopSessionPump(detached.editor, errors, drainedSessions),
      this.stopSessionPump(detached.view, errors, drainedSessions),
      this.stopSessionPump(detached.inspector, errors, drainedSessions),
      this.stopSessionPump(detached.actions, errors, drainedSessions),
      this.stopSessionPump(detached.connection, errors, drainedSessions),
      this.stopSessionPump(detached.activityPump, errors, drainedSessions),
      this.closeRetainedMediaHandle(detached.media, errors, drainedSessions),
    ]);

    if (detached.app) {
      try {
        const appReport = await detached.app.close();
        drainedSessions.push("app");
        if (!appReport.clean) {
          errors.push(...appReport.errors);
        }
      } catch (error) {
        errors.push(`app close failed: ${String(error)}`);
      }
      try {
        this.backend.releaseReference?.(detached.app);
      } catch (error) {
        errors.push(`app release failed: ${String(error)}`);
      }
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
        if (libReport && libReport.firstError != null) {
          errors.push(`library close error: ${String(libReport.firstError)}`);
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

  /**
   * Synchronously bump the session epoch, invalidate all prior route handles,
   * set capabilities to none, and wipe ALL sensitive domain snapshots BEFORE
   * any asynchronous teardown or replacement setup runs (P0 #9).
   */
  private invalidateAndClearAllDomains(
    reason: "offline" | "unauthorized",
    error?: UiError | null,
    target?: { readonly nodeId?: string; readonly workspaceId?: string },
  ): { readonly detached: DetachedResources; readonly prevWorkspaceId: string | null } {
    this.connectEpoch += 1;
    const prevWorkspaceId = this.activeWorkspaceId;
    const detached = this.detachActiveResources();

    this.publishMeta({
      mode: "disconnected",
      hasPairedRemote: false,
      remoteWritable: false,
      remoteManagementAuthorized: false,
      opfsSupported: this.opfsSupported,
      opfsUnavailableReason: this.opfsUnavailableReason,
      activityBackendAvailable: false,
      hasPlaybackBridge: false,
    });

    const nextConn = createRevokedConnectionSnapshot(
      this.snapshots.connection,
      reason,
      error,
      target,
    );
    this.publishSyntheticReset("connection", nextConn);
    this.publishSyntheticReset("view", createRevokedViewSnapshot(this.snapshots.view, reason));
    this.publishSyntheticReset(
      "inspector",
      createRevokedInspectorSnapshot(this.snapshots.inspector, reason),
    );
    this.publishSyntheticReset("actions", createInitialActionCenterSnapshot());
    this.publishSyntheticReset("editor", null);
    this.publishSyntheticReset(
      "activity",
      createRevokedActivitySnapshot(this.snapshots.activity, reason),
    );

    return { detached, prevWorkspaceId };
  }

  private scheduleRevocation(reason: "offline" | "unauthorized", error?: UiError | null): void {
    const { detached, prevWorkspaceId } = this.invalidateAndClearAllDomains(reason, error);
    if (prevWorkspaceId) {
      void this.commandJournal.markAllUnknown(prevWorkspaceId).catch(() => {});
    }
    void this.teardownDetachedResources(detached, [], []);
  }

  private async applyRevocation(
    reason: "offline" | "unauthorized",
    error?: UiError | null,
  ): Promise<ConnectionSnapshot> {
    const { detached, prevWorkspaceId } = this.invalidateAndClearAllDomains(reason, error);
    if (prevWorkspaceId) {
      await this.commandJournal.markAllUnknown(prevWorkspaceId).catch(() => {});
    }
    const errors: string[] = [];
    const drained: string[] = [];
    await this.teardownDetachedResources(detached, errors, drained);
    return this.snapshots.connection;
  }

  private async reconcileRestoredCommands(
    workspaceId: string,
    actionPump: ActiveSessionPump,
    myConnectEpoch: number,
  ): Promise<void> {
    if (this.restoredUnresolved.size === 0) return;

    const matrix = this.currentCapabilities();
    if (!matrix.canWrite) {
      // Keep restored entries visible in unknown_awaiting_reconcile; never discard them.
      return;
    }

    const entries = Array.from(this.restoredUnresolved.values());
    for (const entry of entries) {
      if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(actionPump)) {
        return;
      }
      // A frozen display record is not an executable command. Missing intent
      // evidence, changed permissions and mismatched identities stay unresolved.
      const replayIntent = entry.replay_intent;
      if (!entry.idempotent_reconcilable || !replayIntent || entry.workspace_id !== workspaceId ||
          this.reconcilingEntities.has(entry.target_entity_id)) continue;
      const command = buildJournalEntryForAction(workspaceId, replayIntent, entry.created_at_ms);
      if (!command?.idempotent_reconcilable || command.command_id !== entry.command_id ||
          command.target_entity_id !== entry.target_entity_id || command.action_key !== entry.action_key ||
          command.category !== entry.category) continue;
      try {
        this.validateActionIntentGate(replayIntent);
      } catch (error) {
        if (error instanceof HostCapabilityError) continue;
        throw error;
      }

      this.reconcilingEntities.add(entry.target_entity_id);
      try {
        const envelope = await actionPump.handle.dispatchJson(JSON.stringify(replayIntent));
        if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(actionPump)) {
          return;
        }
        await this.settleAdmission(entry, envelope, true);
        if (!this.isActivePump(actionPump)) return;
        this.tryPublishRustEnvelope("actions", envelope, actionPump);

        // If backend put the replayed command in `unknown_awaiting_reconcile`, trigger reconcile_pending.
        const currentRec = this.snapshots.actions.commands[entry.command_id];
        if (currentRec && currentRec.status.status === "unknown_awaiting_reconcile") {
          const recEnv = await actionPump.handle.dispatchJson(
            JSON.stringify({ kind: "reconcile_pending" }),
          );
          if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(actionPump)) {
            return;
          }
          this.tryPublishRustEnvelope("actions", recEnv, actionPump);
        }
      } catch (error) {
        if (!this.isActivePump(actionPump)) return;
        const uiError = classifyError(error);
        if (isAuthRevocationError(error, uiError)) {
          await this.applyRevocation("unauthorized", uiError);
          return;
        }
        if (isDefinitiveNonTransportError(uiError.code)) {
          this.restoredUnresolved.delete(entry.command_id);
          await this.commandJournal.removeCommands(workspaceId, [entry.command_id]);
        }
      } finally {
        if (this.isActivePump(actionPump)) this.reconcilingEntities.delete(entry.target_entity_id);
      }
    }
  }

  private async connect(config: WorkerConnectConfig): Promise<ConnectionSnapshot> {
    // P0 #9: Synchronously invalidate prior route and wipe ALL sensitive domains
    // BEFORE awaiting teardown or opening the replacement workspace!
    const { detached, prevWorkspaceId } = this.invalidateAndClearAllDomains("offline", null, {
      nodeId: config.nodeId ?? "web-worker",
      workspaceId: config.workspaceId,
    });
    const myConnectEpoch = this.connectEpoch;

    if (prevWorkspaceId) {
      await this.commandJournal.markAllUnknown(prevWorkspaceId).catch(() => {});
    }

    const errors: string[] = [];
    const drained: string[] = [];
    await this.teardownDetachedResources(detached, errors, drained);

    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      throw { code: "closed", message: "Web Worker runtime was closed or superseded during connect" } satisfies UiError;
    }

    let bundle: WorkerOpenedBundle;
    try {
      bundle = await this.backend.openLibrary(config);
    } catch (error) {
      const uiError = classifyError(error);
      if (this.connectEpoch === myConnectEpoch && !this.closed) {
        if (config.mode === "opfs_local" && uiError.code === "unsupported") {
          this.opfsSupported = false;
          this.opfsUnavailableReason = uiError.message;
          this.publishMeta({
            ...this.meta,
            opfsSupported: false,
            opfsUnavailableReason: uiError.message,
          });
        }
        if (!isAuthRevocationError(error, uiError)) {
          this.publishSyntheticReset(
            "connection",
            createRevokedConnectionSnapshot(this.snapshots.connection, "offline", uiError, {
              nodeId: config.nodeId ?? "web-worker",
              workspaceId: config.workspaceId,
            }),
          );
        }
      }
      throw error;
    }

    this.wasmInitialized = true;

    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      // Closed or superseded while openLibrary was awaiting — drain immediately without resurrecting.
      await this.teardownDetachedResources(
        {
          editor: null,
          view: null,
          inspector: null,
          actions: null,
          connection: null,
          activityPump: null,
          activityExecutor: bundle.activityExecutor ?? null,
          media: null,
          app: bundle.app,
          library: bundle.library,
        },
        [],
        [],
      );
      throw { code: "closed", message: "Web Worker runtime was closed or superseded during connect" } satisfies UiError;
    }

    this.library = bundle.library;
    this.app = bundle.app;
    this.activityExecutor = bundle.activityExecutor ?? null;
    this.activeWorkspaceId = config.workspaceId;
    this.opfsSupported = bundle.opfsSupported ?? true;
    this.opfsUnavailableReason = bundle.opfsUnavailableReason ?? null;

    // P1 #15: Load persisted unresolved commands for this workspace before opening sessions
    // so they are restored immediately on reconnect and block subsequent same-entity writes!
    this.ledger = new SaveAsJournal(bundle.app, this.ledgerStorage);
    try {
      await this.ledger.restore(() => this.app === bundle.app && !this.closed);
    } catch {
      if (this.app === bundle.app) this.reportLedgerFailure();
    }
    const persistedEntries = await this.commandJournal.loadWorkspace(config.workspaceId);
    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      throw { code: "closed", message: "Web Worker runtime was closed or superseded during connect" } satisfies UiError;
    }
    this.restoredUnresolved.clear();
    for (const entry of persistedEntries) {
      this.restoredUnresolved.set(entry.command_id, entry);
    }

    const hasPlaybackBridge =
      bundle.playbackBridgeAvailable !== undefined
        ? bundle.playbackBridgeAvailable
        : true;

    this.publishMeta({
      mode: config.mode,
      hasPairedRemote: config.mode === "opfs_local" ? Boolean(config.hasPairedRemote) : false,
      remoteWritable: config.mode === "https_remote" ? (config.writable ?? true) : true,
      remoteManagementAuthorized:
        config.mode === "https_remote" ? Boolean(config.managementAuthorized) : false,
      opfsSupported: this.opfsSupported,
      opfsUnavailableReason: this.opfsUnavailableReason,
      // Fail-closed until real management auth is verified and Rust `TroveUiActivity` opens
      activityBackendAvailable: false,
      hasPlaybackBridge,
    });

    // Open and pump core UI sessions inside the worker.
    const connectionHandle = bundle.app.openConnection();
    const connPump = this.startSessionPump("connection", "connection", connectionHandle);
    this.connectionPump = connPump;
    const connEnvelope = await connectionHandle.dispatchJson(JSON.stringify({ kind: "connect" }));
    if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(connPump)) {
      return this.snapshots.connection;
    }
    this.tryPublishRustEnvelope("connection", connEnvelope, connPump);
    if (this.connectEpoch !== myConnectEpoch || this.snapshots.connection.phase === "unauthorized") {
      return this.snapshots.connection;
    }

    const inspectorHandle = bundle.app.openInspector();
    const inspPump = this.startSessionPump("inspector", "inspector", inspectorHandle);
    this.inspectorPump = inspPump;
    this.tryPublishRustEnvelope("inspector", inspectorHandle.snapshot(), inspPump);
    if (this.connectEpoch !== myConnectEpoch) {
      return this.snapshots.connection;
    }

    const actionHandle = bundle.app.openActionCenter();
    const actPump = this.startSessionPump("actions", "action_center", actionHandle);
    this.actionCenterPump = actPump;
    this.tryPublishRustEnvelope("actions", actionHandle.snapshot(), actPump);
    if (this.connectEpoch !== myConnectEpoch) {
      return this.snapshots.connection;
    }

    // Reconcile restored unresolved commands by original `command_id` BEFORE opening
    // writes to the same entities.
    await this.reconcileRestoredCommands(config.workspaceId, actPump, myConnectEpoch);
    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      return this.snapshots.connection;
    }

    const initialViewId = config.initialViewId ?? "recent_imports";
    await this.openView(initialViewId, null);
    if (this.closed || this.connectEpoch !== myConnectEpoch) {
      return this.snapshots.connection;
    }

    const nodeId = config.nodeId ?? "web-worker";

    if (this.activityExecutor) {
      const executor = this.activityExecutor;
      // Fix #2: Verify management authorization against the remote HTTPS ManagementService
      // fail-closed BEFORE calling `app.setManagementAuthorization(false, true, nodeId)` and
      // opening Rust `TroveUiActivity`!
      const authProbe = await executor.verifyAuthorization();
      if (this.closed || this.connectEpoch !== myConnectEpoch || this.activityExecutor !== executor) {
        await executor.close().catch(() => {});
        return this.snapshots.connection;
      }

      if (!authProbe.ok) {
        this.activityExecutor = null;
        await bundle.app.setManagementAuthorization?.(false, false, null).catch(() => {});
        await executor.close().catch(() => {});
        if (this.closed || this.connectEpoch !== myConnectEpoch) {
          return this.snapshots.connection;
        }
        this.publishMeta({
          ...this.meta,
          activityBackendAvailable: false,
        });
        const isAuthFailure =
          authProbe.error.code === "unauthenticated" ||
          authProbe.error.code === "permission_denied";
        this.publishSyntheticReset(
          "activity",
          createUnavailableActivitySnapshot(
            nodeId,
            config.workspaceId,
            authProbe.error.message ||
              (isAuthFailure
                ? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED
                : WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE),
            isAuthFailure ? "unauthorized" : "backend_unavailable",
          ),
        );
      } else {
        if (typeof bundle.app.setManagementAuthorization === "function") {
          await bundle.app.setManagementAuthorization(false, true, nodeId);
          if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(connPump)) {
            await executor.close().catch(() => {});
            return this.snapshots.connection;
          }
          // Synchronously publish the updated ConnectionSnapshot so `remote_management` is
          // guaranteed `true` before opening Rust `TroveUiActivity`.
          this.tryPublishRustEnvelope("connection", connectionHandle.snapshot(), connPump);
        }

        const remoteMgmtAuthorizedByRust =
          this.snapshots.connection.capabilities.remote_management;
        const canOpenRustActivity = typeof bundle.app.openActivity === "function";

        if (!remoteMgmtAuthorizedByRust || !canOpenRustActivity) {
          this.activityExecutor = null;
          await executor.close().catch(() => {});
          if (this.closed || this.connectEpoch !== myConnectEpoch) {
            return this.snapshots.connection;
          }
          this.publishMeta({
            ...this.meta,
            activityBackendAvailable: false,
          });
          this.publishSyntheticReset(
            "activity",
            createUnavailableActivitySnapshot(
              nodeId,
              config.workspaceId,
              !remoteMgmtAuthorizedByRust
                ? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED
                : "Generated WASM bindings do not yet export TroveUiApp.openActivity; regenerate target/bindings/wasm.",
              !remoteMgmtAuthorizedByRust ? "management_unauthorized" : "backend_unavailable",
            ),
          );
        } else {
          // Open Rust `TroveUiActivity` as the SINGLE authoritative state machine!
          const activityHandle = bundle.app.openActivity!(nodeId, true);
          this.publishMeta({
            ...this.meta,
            activityBackendAvailable: true,
          });
          const actSessionPump = this.startSessionPump("activity", "activity", activityHandle);
          this.activityPump = actSessionPump;

          executor.attach(activityHandle, {
            onDeliveryError: (error) => {
              if (!this.isActivePump(actSessionPump)) return;
              this.publishLocalOverlay("activity", { ...this.snapshots.activity, last_error: error });
            },
            onAuthRevoked: (err) => {
              if (!this.isActivePump(actSessionPump)) return;
              void bundle.app.setManagementAuthorization?.(false, false, null).catch(() => {});
              this.scheduleRevocation("unauthorized", err);
            },
          });

          this.tryPublishRustEnvelope("activity", activityHandle.snapshot(), actSessionPump);
          if (
            !this.closed &&
            this.connectEpoch === myConnectEpoch &&
            this.isActivePump(actSessionPump)
          ) {
            const loadEnv = await activityHandle.dispatchJson(
              JSON.stringify({
                kind: "load_jobs",
                status_filter: null,
                provider_filter: null,
                reset: true,
              }),
            );
            if (
              !this.closed &&
              this.connectEpoch === myConnectEpoch &&
              this.isActivePump(actSessionPump)
            ) {
              await this.waitForRows(actSessionPump, loadEnv);
            }
          }
        }
      }
    } else {
      // Never publish a misleading empty ready ActivitySnapshot when no activity
      // backend is present — explicitly publish structured unavailability!
      let unavailableReason: string = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;
      let reasonCode: ActivityUnavailableReasonCode = "backend_unavailable";
      if (config.mode === "opfs_local") {
        unavailableReason = WEB_CAPABILITY_REASONS.OPFS_ACTIVITY_UNAVAILABLE;
        reasonCode = "opfs_local_only";
      } else if (config.mode === "https_remote") {
        if (!(config.writable ?? true) && !config.managementAuthorized) {
          unavailableReason = WEB_CAPABILITY_REASONS.REMOTE_READONLY_ACTIVITY;
          reasonCode = "read_only_no_management";
        } else if (!config.managementAuthorized) {
          unavailableReason = WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE;
          reasonCode = "management_unauthorized";
        }
      }
      this.publishSyntheticReset(
        "activity",
        createUnavailableActivitySnapshot(
          nodeId,
          config.workspaceId,
          unavailableReason,
          reasonCode,
        ),
      );
    }

    return this.snapshots.connection;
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
    const myConnectEpoch = this.connectEpoch;
    const errors: string[] = [];
    const drained: string[] = [];

    if (this.viewPump) {
      const old = this.viewPump;
      this.viewPump = null;
      old.cancelling = true;
      await this.stopSessionPump(old, errors, drained);
    }
    if (this.closed || this.connectEpoch !== myConnectEpoch || this.app !== app) {
      throw { code: "cancelled", message: "Connection changed while opening view" } satisfies UiError;
    }

    this.viewCounter += 1;
    const sessionId = `web-view-${this.viewCounter}`;
    const specJson = spec ? JSON.stringify(normalizeViewSpec(spec)) : null;
    const handle = await app.openView(sessionId, viewId, specJson);

    if (this.closed || this.connectEpoch !== myConnectEpoch || this.app !== app) {
      await handle.close().catch(() => {});
      this.backend.releaseReference?.(handle);
      throw { code: "closed", message: "Web Worker runtime closed or switched during open_view" } satisfies UiError;
    }

    const pump = this.startSessionPump("view", sessionId, handle);
    this.viewPump = pump;
    this.tryPublishRustEnvelope("view", handle.snapshot(), pump);
    if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(pump)) {
      return this.snapshots.view;
    }

    // P1 #12: Immediately request the initial page on the newly subscribed ViewSession!
    // Matches Rust `ViewIntent::RequestPage { direction: PageRequestDirection::Initial }`
    // where `PageRequestDirection` uses `#[serde(tag = "direction", rename_all = "snake_case")]`.
    const firstPageEnvelope = await handle.dispatchJson(
      JSON.stringify({ kind: "request_page", direction: { direction: "initial" } }),
    );
    if (this.closed || this.connectEpoch !== myConnectEpoch || !this.isActivePump(pump)) {
      return this.snapshots.view;
    }
    await this.waitForRows(pump, firstPageEnvelope);
    return this.snapshots.view;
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

  private reportLedgerFailure(): void {
    this.emit({ type: "fact", domain: "editor", kind: "ledger_unavailable",
      payload: { code: "unavailable", message: "Save-As ledger unavailable or invalid" } });
  }

  private dispatchEditorWrite(pump: ActiveSessionPump, json: string, expectedCommand?: string) {
    return pump.ledger!.dispatch(pump.handle as EditorHandle, json, () =>
      !this.closed && this.isActivePump(pump) && this.currentCapabilities().editView.allowed &&
        this.snapshots.editor?.permissions.can_write_views === true, expectedCommand);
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
    const myConnectEpoch = this.connectEpoch;
    const errors: string[] = [];
    const drained: string[] = [];
    if (this.viewEditorPump) {
      const old = this.viewEditorPump;
      this.viewEditorPump = null;
      old.cancelling = true;
      await this.stopSessionPump(old, errors, drained);
    }
    if (this.closed || this.connectEpoch !== myConnectEpoch || this.app !== app) {
      throw { code: "cancelled", message: "Connection changed while opening view editor" } satisfies UiError;
    }
    // Web hosts NEVER hold local desktop daemon mount-publish authority.
    const handle = await app.openViewEditor(existingViewId, matrix.publishMounts.allowed);
    if (this.closed || this.connectEpoch !== myConnectEpoch || this.app !== app) {
      await handle.close().catch(() => {});
      this.backend.releaseReference?.(handle);
      throw { code: "closed", message: "Web Worker runtime closed during open_view_editor" } satisfies UiError;
    }
    const pump = this.startSessionPump("editor", "view_editor", handle);
    this.viewEditorPump = pump;
    this.tryPublishRustEnvelope("editor", handle.snapshot(), pump);
    const opened = this.snapshots.editor as (ViewEditorSnapshot & {
      pending_save_as?: { command_id: string; awaiting_reconcile: boolean };
    }) | null;
    const pending = opened?.pending_save_as;
    if (pending?.awaiting_reconcile && pending.command_id && opened?.permissions.can_write_views) {
      const result = await this.dispatchEditorWrite(
        pump, JSON.stringify({ kind: "reconcile_pending_save_as" }), pending.command_id,
      );
      if (!this.isActivePump(pump)) throw { code: "cancelled", message: "Editor replaced" };
      this.tryPublishRustEnvelope("editor", result, pump);
    }
    const snapshot = this.snapshots.editor;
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
      old.cancelling = true;
      await this.stopSessionPump(old, errors, drained);
    }
    this.publishSyntheticReset("editor", null);
    return null;
  }

  private async dispatchView(intent: WebViewIntent, receipt: DispatchReceipt): Promise<ViewSessionSnapshot> {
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
    const pump = this.viewPump;
    if (!pump) {
      throw { code: "failed_precondition", message: "No active ViewSession in Web Worker" } satisfies UiError;
    }
    const wireIntent = normalizeViewIntentForWire(intent);
    const envelope = await pump.handle.dispatchJson(JSON.stringify(wireIntent));
    if (this.closed || !this.isActivePump(pump)) {
      throw { code: "cancelled", message: "ViewSession was replaced or closed during dispatch" } satisfies UiError;
    }
    await this.waitForRows(pump, envelope);
    receipt.decisionJson = envelope.decisionJson ?? null;
    return this.snapshots.view;
  }

  private async dispatchInspector(intent: InspectorIntent, receipt: DispatchReceipt): Promise<InspectorSnapshot> {
    const pump = this.inspectorPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active InspectorSession in Web Worker",
      } satisfies UiError;
    }
    const envelope = await pump.handle.dispatchJson(
      JSON.stringify(normalizeInspectorIntentForWire(intent)),
    );
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "InspectorSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("inspector", envelope, pump);
    return this.snapshots.inspector;
  }

  private validateActionIntentGate(intent: ActionIntent): void {
    const matrix = this.currentCapabilities();

    if (intent.kind === "rate_work" || intent.kind === "dispatch_undo") {
      if (!matrix.canWrite) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
        );
      }
      return;
    }

    if (intent.kind === "dispatch") {
      // P1 #14: Derive category EXCLUSIVELY from authoritative allowlist by action_key!
      const authoritativeCategory = AUTHORITATIVE_ACTION_CATEGORIES[intent.action_key];
      if (!authoritativeCategory) {
        throw new HostCapabilityError(
          "permission_denied",
          `Action "${intent.action_key}" is not allowed by the Web host action allowlist`,
        );
      }

      // Check capability gate using the AUTHORITATIVE category FIRST so write
      // actions disguised as read_nav on read-only connections are rejected
      // with the exact read-only write denial!
      if (authoritativeCategory === "work_write" && !matrix.canWrite) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.rateWork.reason ?? WEB_CAPABILITY_REASONS.OFFLINE_WRITE,
        );
      }
      if (authoritativeCategory === "config_manage") {
        if (intent.action_key === "mount.publish" && !matrix.publishMounts.allowed) {
          throw new HostCapabilityError(
            "permission_denied",
            matrix.publishMounts.reason ?? WEB_CAPABILITY_REASONS.OPFS_MOUNT_PUBLISH,
          );
        }
        if (intent.action_key === "daemon.manage" && !matrix.localManagement.allowed) {
          throw new HostCapabilityError(
            "permission_denied",
            matrix.localManagement.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
          );
        }
        if (intent.action_key === "remote.manage" && !matrix.remoteManagement.allowed) {
          throw new HostCapabilityError(
            "permission_denied",
            matrix.remoteManagement.reason ?? WEB_CAPABILITY_REASONS.REMOTE_MANAGEMENT_UNAUTHORIZED,
          );
        }
      }
      if (authoritativeCategory === "task_control" && !matrix.jobControls.allowed) {
        throw new HostCapabilityError(
          "permission_denied",
          matrix.jobControls.reason ?? WEB_CAPABILITY_REASONS.OPFS_LOCAL_MANAGEMENT,
        );
      }

      // Reject ANY caller-supplied category mismatch even on writable connections!
      if (intent.category !== authoritativeCategory) {
        throw new HostCapabilityError(
          "invalid_argument",
          `Action category mismatch for "${intent.action_key}": expected "${authoritativeCategory}", got "${intent.category}"`,
        );
      }
    }
  }

  private assertEntityReconcileBarrier(entityId: string, incomingCommandId: string): void {
    if (this.reconcilingEntities.has(entityId)) {
      throw new HostCapabilityError(
        "conflict",
        `Entity "${entityId}" is reconciling an earlier unresolved command; retry after reconciliation completes`,
      );
    }
    for (const entry of this.restoredUnresolved.values()) {
      if (entry.target_entity_id === entityId && entry.command_id !== incomingCommandId) {
        throw new HostCapabilityError(
          "conflict",
          `Entity "${entityId}" has unresolved command "${entry.command_id}" awaiting reconciliation before new writes`,
        );
      }
    }
  }

  private async settleAdmission(entry: PersistedCommandEntry, envelope: WorkerSnapshotEnvelope, replay = false): Promise<void> {
    if (!envelope.decisionJson) return;
    const decision = JSON.parse(envelope.decisionJson) as {
      admission: string;
      facts: { kind: string; existing_command_id?: string; command_id?: string;
        target_entity_id?: string; action_key?: string }[];
    };
    // A replay refused by the engine says nothing about the original attempt.
    const rejected = (!replay && ["busy", "stale", "invalid_reply", "time_went_back", "unknown_task"].includes(decision.admission))
      || decision.facts.some(fact =>
        (fact.kind === "command_rejected" && fact.command_id === entry.command_id) ||
        (fact.kind === "duplicate_deduplicated" && fact.existing_command_id &&
          fact.existing_command_id !== entry.command_id && fact.target_entity_id === entry.target_entity_id &&
          fact.action_key === entry.action_key));
    if (!rejected) return;
    this.restoredUnresolved.delete(entry.command_id);
    await this.commandJournal.removeCommands(entry.workspace_id, [entry.command_id]);
  }

  private async dispatchAction(intent: ActionIntent, receipt: DispatchReceipt): Promise<ActionCenterSnapshot> {
    this.validateActionIntentGate(intent);

    const pump = this.actionCenterPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active ActionCenter in Web Worker",
      } satisfies UiError;
    }

    const workspaceId = this.activeWorkspaceId;

    if (intent.kind === "reconcile_pending" && workspaceId && this.restoredUnresolved.size > 0) {
      await this.reconcileRestoredCommands(workspaceId, pump, this.connectEpoch);
      if (this.closed || !this.isActivePump(pump)) {
        throw {
          code: "cancelled",
          message: "ActionCenter was replaced or closed during reconciliation",
        } satisfies UiError;
      }
      return this.snapshots.actions;
    }

    const normalized = normalizeActionIntentForWire(intent);
    const journalEntry =
      workspaceId !== null
        ? buildJournalEntryForAction(workspaceId, normalized, Date.now())
        : null;

    if (journalEntry) {
      // P1 #15: Enforce entity reconciliation barrier BEFORE allowing subsequent writes!
      this.assertEntityReconcileBarrier(journalEntry.target_entity_id, journalEntry.command_id);
      // Persist BEFORE calling backend so crash/disconnect preserves original command_id.
      await this.commandJournal.recordPending(journalEntry);
      if (this.closed || !this.isActivePump(pump)) {
        throw {
          code: "cancelled",
          message: "ActionCenter was replaced or closed before command dispatch",
        } satisfies UiError;
      }
    }

    let envelope: WorkerSnapshotEnvelope;
    try {
      envelope = await pump.handle.dispatchJson(JSON.stringify(normalized));
    } catch (error) {
      if (journalEntry && workspaceId !== null && this.isActivePump(pump)) {
        const uiError = classifyError(error);
        if (isDefinitiveNonTransportError(uiError.code)) {
          await this.commandJournal.removeCommands(workspaceId, [journalEntry.command_id]);
        } else {
          await this.commandJournal.markAllUnknown(workspaceId);
        }
      }
      throw error;
    }

    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ActionCenter was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    if (journalEntry) await this.settleAdmission(journalEntry, envelope);
    if (!this.isActivePump(pump)) throw { code: "cancelled", message: "Action owner changed" };
    this.tryPublishRustEnvelope("actions", envelope, pump);
    return this.snapshots.actions;
  }

  private async dispatchEditor(intent: ViewEditorIntent, receipt: DispatchReceipt): Promise<ViewEditorSnapshot | null> {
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
    const pump = this.viewEditorPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active ViewEditorSession in Web Worker",
      } satisfies UiError;
    }
    const json = JSON.stringify(normalizeEditorIntentForWire(intent));
    const envelope = isWriteEditorIntent(intent)
      ? await this.dispatchEditorWrite(pump, json)
      : await pump.handle.dispatchJson(json);
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ViewEditorSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("editor", envelope, pump);
    return this.snapshots.editor;
  }

  private async dispatchActivity(intent: ActivityIntent, receipt: DispatchReceipt): Promise<ActivitySnapshot> {
    const matrix = this.currentCapabilities();
    if (!matrix.activityAvailable || !this.activityPump) {
      throw new HostCapabilityError(
        "unsupported",
        matrix.activity.reason ?? WEB_CAPABILITY_REASONS.ACTIVITY_UNAVAILABLE,
      );
    }

    // Fix #3: Real `Job` proto carries no replay descriptor for `StartJob` — NEVER fire bare retry!
    if (intent.kind === "retry_job") {
      throw new HostCapabilityError(
        "unsupported",
        "Job retry requires an explicit replay descriptor and is not supported via bare StartJob",
      );
    }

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

    // Fix #4: Fail-closed job control validation BEFORE dispatching to Rust or hitting network.
    if (isControlIntent) {
      const targetJob = this.snapshots.activity.jobs.find(
        (job) => job.run_command_id === intent.run_command_id,
      );
      if (!targetJob) {
        throw new HostCapabilityError(
          "not_found",
          `Job "${intent.run_command_id}" was not found`,
        );
      }
      if (intent.kind === "pause_job") {
        if (!targetJob.supports_pause || targetJob.can_pause === false) {
          throw new HostCapabilityError(
            "failed_precondition",
            "Pause is not supported for this job",
          );
        }
      } else if (intent.kind === "resume_job") {
        if (
          !targetJob.supports_resume ||
          targetJob.can_resume === false ||
          targetJob.progress.state !== "paused"
        ) {
          throw new HostCapabilityError(
            "failed_precondition",
            "Resume is not supported for this job",
          );
        }
      } else if (intent.kind === "cancel_job") {
        if (!targetJob.supports_cancel || targetJob.can_cancel === false) {
          throw new HostCapabilityError(
            "failed_precondition",
            "Cancel is not supported for this job",
          );
        }
      }
    }

    const pump = this.activityPump;
    const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "Activity session was replaced or closed during dispatch",
      } satisfies UiError;
    }
    await this.waitForRows(pump, envelope);
    receipt.decisionJson = envelope.decisionJson ?? null;
    return this.snapshots.activity;
  }

  private async dispatchConnection(intent: ConnectionIntent, receipt: DispatchReceipt): Promise<ConnectionSnapshot> {
    if (intent.kind === "disconnect") {
      return this.disconnect("offline", intent.reason);
    }
    const pump = this.connectionPump;
    if (!pump) {
      throw {
        code: "failed_precondition",
        message: "No active ConnectionSession in Web Worker",
      } satisfies UiError;
    }
    const envelope = await pump.handle.dispatchJson(JSON.stringify(intent));
    if (this.closed || !this.isActivePump(pump)) {
      throw {
        code: "cancelled",
        message: "ConnectionSession was replaced or closed during dispatch",
      } satisfies UiError;
    }
    receipt.decisionJson = envelope.decisionJson ?? null;
    this.tryPublishRustEnvelope("connection", envelope, pump);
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
    if (typeof app.openMediaTarget !== "function") {
      throw new HostCapabilityError(
        "unsupported",
        WEB_CAPABILITY_REASONS.PLAYBACK_BRIDGE_UNAVAILABLE,
      );
    }

    // P1 #17: Encode expectedSize losslessly as decimal string -> BigInt (u64).
    const normalizedSize = normalizeLosslessU64(target.expectedSize, "expectedSize");
    const expectedSizeBigInt = parseLosslessU64ToBigInt(normalizedSize, "expectedSize");

    const myConnectEpoch = this.connectEpoch;
    const uniffiTarget: WorkerUniFfiMediaOpenTarget = {
      itemId: target.itemId,
      entryId: target.entryId,
      displayName: target.displayName,
      expectedHash: target.expectedHash,
      expectedSize: expectedSizeBigInt,
      mediaType: target.mediaType,
    };

    // Never suppress errors from openMediaTarget; retain the opened media handle
    // cleanly instead of opening and immediately closing it!
    const handle = await app.openMediaTarget(uniffiTarget);

    if (this.closed || this.connectEpoch !== myConnectEpoch || this.app !== app) {
      await this.closeRetainedMediaHandle({ id: -1, handle }, [], []);
      throw {
        code: "cancelled",
        message: "Connection changed or closed while opening media target",
      } satisfies UiError;
    }

    const previous = this.activeMediaHandle;
    this.mediaHandleCounter += 1;
    const mediaHandleId = this.mediaHandleCounter;
    this.activeMediaHandle = { id: mediaHandleId, handle };

    if (previous) {
      const cleanupErrors: string[] = [];
      await this.closeRetainedMediaHandle(previous, cleanupErrors, []);
      if (cleanupErrors.length > 0) {
        throw {
          code: "internal",
          message: cleanupErrors.join("; "),
        } satisfies UiError;
      }
    }

    return {
      ...target,
      expectedSize: normalizedSize,
      mode: this.meta.mode,
      mediaHandleId,
    };
  }

  private async closeMediaTarget(): Promise<null> {
    const current = this.activeMediaHandle;
    this.activeMediaHandle = null;
    if (!current) return null;
    const errors: string[] = [];
    await this.closeRetainedMediaHandle(current, errors, []);
    if (errors.length > 0) {
      throw { code: "internal", message: errors.join("; ") } satisfies UiError;
    }
    return null;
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
      const prevWorkspaceId = this.activeWorkspaceId;
      const detached = this.detachActiveResources();

      if (prevWorkspaceId) {
        await this.commandJournal.markAllUnknown(prevWorkspaceId).catch(() => {});
      }

      await this.teardownDetachedResources(detached, errors, drainedSessions);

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
        opfsSupported: this.opfsSupported,
        opfsUnavailableReason: this.opfsUnavailableReason,
        activityBackendAvailable: false,
        hasPlaybackBridge: false,
      });

      this.publishSyntheticReset("connection", {
        ...createRevokedConnectionSnapshot(this.snapshots.connection, "offline"),
        closed: true,
      });
      this.publishSyntheticReset("view", {
        ...createRevokedViewSnapshot(this.snapshots.view, "offline"),
        phase: { phase: "closed" },
      });
      this.publishSyntheticReset("inspector", {
        ...createRevokedInspectorSnapshot(this.snapshots.inspector, "offline"),
        phase: { phase: "closed" },
      });
      this.publishSyntheticReset("actions", {
        ...createInitialActionCenterSnapshot(),
        closed: true,
      });
      this.publishSyntheticReset("editor", null);
      this.publishSyntheticReset("activity", {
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
