/**
 * Electron main-process thin Rust FFI host driver.
 *
 * Rust (`trove-ffi` via Node N-API) exclusively owns business state, sync,
 * multi-pane coordination (`TroveUiCoordinatorHandle`), dual-class command
 * journal + column preferences (`TroveUiCommandJournal` over atomic `UiStoragePort`),
 * portable management (`TroveUiPortableManagement` over `UiManagementTransportCallback`
 * or R3 host-claim mode), cancellation, and media byte reads.
 *
 * This host stays a strictly sandboxed thin driver that:
 * - derives all per-role `weft-file-cache` and persistence file paths strictly
 *   in the trusted Main Process (never from renderer IPC),
 * - enforces Main-Process-owned `hostPolicy` (`readOnlyCeiling`, write &
 *   management ceilings) BEFORE restoring journal/ledger state or opening sessions,
 * - connects `TroveUiCoordinatorHandle` for pane reconciliation, `View -> Workspace -> MediaStage`
 *   opening, Work rating OCC context lookup, multi-pane thumbnail aggregation + R3 batch ack,
 *   and single-barrier R2 `close()`,
 * - wires `TroveUiPortableManagement` with thin UDS/HTTPS `UiManagementTransportCallback`
 *   (or R3 `pending_updates_json` / `claim_ready_json` / `acknowledge_cancelled_batch` /
 *   `acknowledge_activity_batch`) — zero legacy Unix dual-track,
 * - wires atomic file-backed `UiStoragePort` into `TroveUiCommandJournal` for both
 *   Save-As CAS checkpoints and ordinary commands (rating/undo/frozen targets) + column prefs,
 * - binds `TroveUiMediaStage.activeMedia()` to zero-copy `trove-media://media/...`,
 * - sanitizes all sensitive/management errors before emitting `HOST_ERROR`,
 * - validates every `TroveLibrary.close()` `LibraryCloseReport` and releases all UniFFI handles.
 */

import fs from "node:fs/promises";
import path from "node:path";

import {
  CACHE_ROLES,
  createAtomicFileUiStoragePort,
  createPendingSaveAsLedger,
  ensureIsolatedCacheDir,
  resolveLibraryPersistencePaths,
} from "./cache-paths.mjs";
import {
  DEFAULT_SINGLETON_HANDLE_ID,
  assertUiDomain,
  createSnapshotBatch,
  createSnapshotCursor,
  normalizeHandleId,
  normalizeIntentTag,
  serializeHostError,
  snapshotKey,
  toSafeUint,
  validateClosePaneSessionRequest,
  validateComputeWorkspaceLayoutRequest,
  validateConnectRequest,
  validateDispatchRequest,
  validateDispatchViewRowActionRequest,
  validateHostPolicy,
  validateLoadListColumnPreferencesRequest,
  validateLocation,
  validateLookupWorkRatingContextRequest,
  validateOpenBatchViewRequest,
  validateOpenMediaFromViewRequest,
  validateOpenMediaSequenceFromViewRequest,
  validateOpenPaneSessionRequest,
  validateOpenViewEditorRequest,
  validatePendingSaveAsEntry,
  validateReloadViewDefinitionRequest,
  validateReportPaneThumbnailRangeRequest,
  validateRequestThumbnailRequest,
  validateSaveListColumnPreferencesRequest,
  validateSetViewportAnchorRequest,
} from "./ipc-contract.mjs";
import { DEFAULT_THUMB_MAX_ENTRY_BYTES } from "./media-protocol.mjs";
import { RowFrameReader } from "./row-frames.mjs";

const DEFAULT_COALESCE_MS = 16;
const MANAGEMENT_DRAIN_TIMEOUT_MS = 2_000;
const MANAGEMENT_SUB_DOMAINS = Object.freeze(["subscriptions", "routes", "activity"]);

function snakeToCamel(snakeName) {
  return snakeName.replace(/_([a-z0-9])/g, (_, ch) => ch.toUpperCase());
}

function getRustFfiMethod(handle, snakeName) {
  if (!handle || typeof handle !== "object") return null;
  const camelName = snakeToCamel(snakeName);
  if (typeof handle[camelName] === "function") return handle[camelName].bind(handle);
  if (typeof handle[snakeName] === "function") return handle[snakeName].bind(handle);
  return null;
}

function buildOrdinaryJournalEntryFromIntent(workspaceId, intent, nowMs) {
  if (!intent || typeof intent !== "object") return null;
  if (intent.kind === "rate_work" && typeof intent.command_id === "string" && typeof intent.work_id === "string") {
    return {
      command_id: intent.command_id, workspace_id: workspaceId, category: "work_write", action_key: "work.rate",
      target_entity_id: intent.work_id, idempotent_reconcilable: true, created_at_ms: nowMs, status: "pending", replay_intent: intent,
      frozen: {
        target_entity_id: intent.work_id, binding_id: intent.binding_id ?? null, expected_version: intent.expected_version ?? null,
        params: intent.input ?? {}, previous_rating100: intent.previous_rating100 ?? null,
        active_filter_may_exclude: Boolean(intent.active_filter_may_exclude),
      },
    };
  }
  if (intent.kind === "dispatch_undo" && typeof intent.new_command_id === "string" && intent.undo_token) {
    const t = intent.undo_token;
    return {
      command_id: intent.new_command_id, workspace_id: workspaceId, category: "work_write", action_key: "work.rate.undo",
      target_entity_id: t.work_id, idempotent_reconcilable: true, created_at_ms: nowMs, status: "pending", replay_intent: intent,
      frozen: {
        target_entity_id: t.work_id, binding_id: null, expected_version: t.confirmed_version ?? null,
        params: { undo_of_command_id: t.original_command_id, restore_rating100: t.restore_rating100 ?? null },
        previous_rating100: t.restore_rating100 ?? null, active_filter_may_exclude: false,
      },
    };
  }
  if (intent.kind === "dispatch" && typeof intent.command_id === "string" && intent.frozen) {
    return {
      command_id: intent.command_id, workspace_id: workspaceId, category: intent.category ?? "work_write",
      action_key: intent.action_key ?? "work.write", target_entity_id: intent.frozen.target_entity_id,
      frozen: intent.frozen, idempotent_reconcilable: Boolean(intent.idempotent_reconcilable),
      created_at_ms: nowMs, status: "pending", replay_intent: intent,
    };
  }
  return null;
}

function isUniffiCancelledError(error, UniffiErrorCtor) {
  if (!error || typeof error !== "object") return false;
  return (
    (Boolean(UniffiErrorCtor) && error instanceof UniffiErrorCtor && error.errorName === "UniffiCancelled") ||
    error.errorName === "UniffiCancelled" || error.name === "AbortError" ||
    error.variant === "Closed" || error.variant === "Cancelled"
  );
}

function makeHostError(code, message) {
  const error = new Error(message);
  error.code = code;
  return error;
}

function safeJsonParse(raw) {
  if (typeof raw !== "string" || raw.length === 0) return null;
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

const DEFINITIVE_NON_TRANSPORT_ERROR_CODES = new Set([
  "permission_denied",
  "invalid_argument",
  "invalid_input",
  "conflict",
  "version_changed",
  "not_found",
  "failed_precondition",
  "unsupported",
]);

function isDefinitiveNonTransportError(error) {
  if (!error || typeof error !== "object") return false;
  const raw =
    (typeof error.code === "string" && error.code) ||
    (typeof error.variant === "string" && error.variant) ||
    (typeof error.errorName === "string" && error.errorName) ||
    "";
  const normalized = normalizeIntentTag(raw);
  return DEFINITIVE_NON_TRANSPORT_ERROR_CODES.has(normalized);
}

function parseSaveAsLedgerEntries(rawJson) {
  const parsed = safeJsonParse(rawJson);
  if (!parsed || !Array.isArray(parsed.entries)) return [];
  const out = [];
  for (const item of parsed.entries) {
    let rawKey = null;
    let rawCmd = null;
    if (Array.isArray(item) && item.length === 2) {
      rawKey = item[0];
      rawCmd = item[1];
    } else if (item && typeof item === "object") {
      if (item.key && item.command) {
        rawKey = item.key;
        rawCmd = item.command;
      } else if (typeof item.command_id === "string") {
        rawKey = {
          workspace_id:
            typeof item.workspace_id === "string"
              ? item.workspace_id
              : typeof parsed.workspace_id === "string"
                ? parsed.workspace_id
                : "",
          source_item_id: typeof item.source_item_id === "string" ? item.source_item_id : null,
        };
        rawCmd = item;
      }
    }
    if (
      rawKey &&
      typeof rawKey.workspace_id === "string" &&
      rawCmd &&
      typeof rawCmd.command_id === "string" &&
      rawCmd.command_id.length > 0
    ) {
      out.push({
        key: {
          workspace_id: rawKey.workspace_id,
          source_item_id: typeof rawKey.source_item_id === "string" ? rawKey.source_item_id : null,
        },
        command: rawCmd,
      });
    }
  }
  return out;
}

function createEmptyAsyncStream() {
  return {
    cancel() {},
    [Symbol.asyncIterator]() {
      return {
        next: () => Promise.resolve({ value: undefined, done: true }),
      };
    },
  };
}

function extractJsonGeneration(rawJson) {
  const parsed = safeJsonParse(rawJson);
  if (!parsed || typeof parsed !== "object") return 0n;
  const raw = parsed.generation ?? parsed.route_generation ?? parsed.media_generation ?? 0;
  try {
    return typeof raw === "bigint" ? raw : BigInt(Number(raw) || 0);
  } catch {
    return 0n;
  }
}

function wrapCoordinatorJsonStream(rawStream, nextRev) {
  if (!rawStream || typeof rawStream[Symbol.asyncIterator] !== "function") {
    return createEmptyAsyncStream();
  }
  return {
    cancel: () => rawStream.cancel?.(),
    [Symbol.asyncIterator]() {
      const inner = rawStream[Symbol.asyncIterator]();
      return {
        async next() {
          const item = await inner.next();
          if (item.done) return { value: undefined, done: true };
          const json = typeof item.value === "string" ? item.value : JSON.stringify(item.value);
          return {
            value: {
              revision: nextRev(),
              generation: extractJsonGeneration(json),
              json,
            },
            done: false,
          };
        },
        return: () =>
          inner.return
            ? inner.return().then(() => ({ value: undefined, done: true }))
            : Promise.resolve({ value: undefined, done: true }),
      };
    },
  };
}

function collectWorkspacePanes(node, out = []) {
  if (!node || typeof node !== "object") return out;
  if (node.node === "leaf") {
    out.push({ pane_id: node.pane_id, kind: node.kind });
    return out;
  }
  collectWorkspacePanes(node.first, out);
  collectWorkspacePanes(node.second, out);
  return out;
}

function computeFallbackWorkspaceLayout(ws, bounds, chromeJson) {
  const chrome = safeJsonParse(chromeJson) ?? {
    toolbar_height: 36,
    search_collapse_width: 460,
    column_ancestor_collapse_width: 560,
  };
  const activeTab = ws?.tabs?.[ws.active_tab_id] ?? Object.values(ws?.tabs ?? {})[0];
  if (!activeTab) {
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
  const panes = collectWorkspacePanes(activeTab.root);
  const paneMap = {};
  const count = Math.max(1, panes.length);
  const widthEach = Math.max(1, bounds.width / count);
  const toolbarHeight = Number(chrome.toolbar_height ?? 36);
  const searchCollapse = Number(chrome.search_collapse_width ?? 460);
  const colCollapse = Number(chrome.column_ancestor_collapse_width ?? 560);
  panes.forEach((pane, idx) => {
    const isMax = Boolean(activeTab.maximized_pane_id);
    const hidden = isMax && activeTab.maximized_pane_id !== pane.pane_id;
    const frame = isMax
      ? { x: bounds.x, y: bounds.y, width: bounds.width, height: bounds.height }
      : { x: bounds.x + idx * widthEach, y: bounds.y, width: widthEach, height: bounds.height };
    const contentFrame =
      pane.kind?.kind === "view"
        ? { x: frame.x, y: frame.y + toolbarHeight, width: frame.width, height: Math.max(0, frame.height - toolbarHeight) }
        : frame;
    paneMap[pane.pane_id] = {
      pane_id: pane.pane_id,
      frame,
      content_frame: contentFrame,
      degradation: {
        collapsed_search_and_secondary_tools: frame.width < searchCollapse,
        collapsed_secondary_list_columns: frame.width < 520,
        collapsed_distant_ancestor_columns: frame.width < colCollapse,
        stacked_hidden: hidden,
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

/**
 * Settle one host work directive on a Stage 2 `UiTaskRef` + `acknowledgeWork`
 * handle (`TroveUiMediaStage`, `TroveUiThumbnails`, `TroveUiActivity`, `TroveUiWorkspace`)
 * or on a legacy/private-claim `(taskId: u64, replyJson)` handle (`TroveUiSubscriptions`,
 * `TroveUiRoutes`).
 *
 * Handles Stage 2 `"Busy"` and lost-receipt completion errors via `reconcileWork()` +
 * `workDisposition()` + bounded retry/acknowledgement (pruning `"Retired"` receipts).
 */
async function completeHostWork(session, item, replyJson, { closing = false } = {}) {
  if (!session || typeof session.completeWorkJson !== "function") return null;
  const taskId = item?.task_id ?? item?.taskId;
  if (typeof session.acknowledgeWork === "function") {
    const taskRef = {
      sessionId: String(item?.session_id ?? item?.sessionId ?? ""),
      generation: BigInt(item?.generation ?? 0),
      taskId: BigInt(taskId),
    };
    const ackedKeys = new Set();
    const refKey = (ref) => `${String(ref?.sessionId ?? "")}:${String(ref?.generation ?? 0)}:${String(ref?.taskId ?? 0)}`;
    const ackOne = (ref) => {
      const key = refKey(ref);
      if (ackedKeys.has(key)) return;
      ackedKeys.add(key);
      try {
        session.acknowledgeWork(ref);
      } catch {
        // Ignore acknowledge errors during teardown
      }
    };
    const ackAll = (unack) => {
      if (!Array.isArray(unack)) return;
      for (const pending of unack) {
        ackOne(pending);
      }
    };
    const reconcileAndPrune = async () => {
      let state = null;
      if (typeof session.reconcileWork === "function") {
        try {
          state = await session.reconcileWork();
          if (state?.unacknowledged) {
            if (closing && typeof session.workDisposition === "function") {
              for (const pending of state.unacknowledged) {
                try {
                  const d = session.workDisposition(pending);
                  if (d === "Retired" || d === "Accepted" || d === "Duplicate") {
                    ackOne(pending);
                  }
                } catch {
                  ackOne(pending);
                }
              }
            } else {
              ackAll(state.unacknowledged);
            }
          }
        } catch {
          // Ignore reconcile errors on already closed sessions
        }
      }
      let disp = null;
      if (typeof session.workDisposition === "function") {
        try {
          disp = session.workDisposition(taskRef);
        } catch {
          disp = null;
        }
      }
      return { state, disp };
    };

    const MAX_ATTEMPTS = 4;
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt += 1) {
      let result;
      try {
        result = await session.completeWorkJson(taskRef, replyJson);
      } catch (err) {
        // Lost-receipt recovery: reconcile & inspect authoritative disposition before retrying!
        const { state, disp } = await reconcileAndPrune();
        if (disp === "Accepted" || disp === "Duplicate" || disp === "Retired") {
          ackOne(taskRef);
          return state?.snapshot ?? null;
        }
        if (disp === "Pending" && attempt + 1 < MAX_ATTEMPTS) {
          continue;
        }
        throw err;
      }

      const disposition = result?.disposition;
      ackAll(result?.state?.unacknowledged);

      if (
        disposition === "Accepted" ||
        disposition === "Duplicate" ||
        disposition === "Retired"
      ) {
        ackOne(taskRef);
        return result?.state?.snapshot ?? null;
      }
      if (disposition === "Busy") {
        const { state, disp } = await reconcileAndPrune();
        if (disp === "Accepted" || disp === "Duplicate" || disp === "Retired") {
          ackOne(taskRef);
          return state?.snapshot ?? null;
        }
        if (attempt + 1 < MAX_ATTEMPTS) {
          await Promise.resolve();
          continue;
        }
        return state?.snapshot ?? result?.state?.snapshot ?? null;
      }
      return result?.state?.snapshot ?? null;
    }
    return null;
  }
  return await session.completeWorkJson(BigInt(taskId), replyJson);
}

function workspaceDirectiveReplyJson(work) {
  if (!work || typeof work !== "object") return null;
  const kind = typeof work.kind === "string" ? work.kind : "";
  let target = null;
  if (kind === "clone_view_session") {
    target = typeof work.to_session_id === "string" ? work.to_session_id : null;
  } else if (
    kind === "open_media_in_pane" ||
    kind === "pause_media_pane" ||
    kind === "resume_media_pane" ||
    kind === "mute_audio_pane" ||
    kind === "apply_audio_state" ||
    kind === "stop_audio_track"
  ) {
    target = typeof work.pane_id === "string" ? work.pane_id : null;
  }
  if (!target) return null;
  return JSON.stringify({
    kind: "directive_completed",
    directive_kind: kind,
    target,
    error: null,
  });
}

function formatLocationForFfi(api, location) {
  const normalized = validateLocation(location);
  if (normalized.tag === "Local") {
    return { tag: "Local" };
  }
  if (typeof api?.LibraryLocation?.Pair === "function") {
    return api.LibraryLocation.Pair({ pairingId: normalized.pairingId });
  }
  return { tag: "Pair", pairingId: normalized.pairingId };
}

function formatRustErrorValue(err) {
  if (err == null) return "none";
  if (typeof err === "string") return err;
  if (typeof err === "object") {
    if (typeof err.variant === "string") return err.variant;
    if (typeof err.message === "string") return err.message;
    try {
      return JSON.stringify(err);
    } catch {
      return String(err);
    }
  }
  return String(err);
}

/**
 * Inspect and aggregate every field of `LibraryCloseReport` (camelCase or snake_case).
 */
export function validateLibraryCloseReport(label, report, errors) {
  if (!report || typeof report !== "object") return { ok: true, report: null };
  const before = errors.length;
  const checkErrs = (prefix, obj) => {
    const first = obj.firstError ?? obj.first_error ?? null;
    if (first != null) errors.push(`${prefix}: firstError=${formatRustErrorValue(first)}`);
    const list = obj.cleanupErrors ?? obj.cleanup_errors ?? [];
    if (Array.isArray(list)) {
      for (const e of list) errors.push(`${prefix}: cleanupError=${formatRustErrorValue(e)}`);
    }
  };
  checkErrs(label, report);
  for (const [camel, snake] of [
    ["mediaDrained", "media_drained"],
    ["cacheClosed", "cache_closed"],
    ["clientLocalDrained", "client_local_drained"],
    ["clientCleanupAcknowledged", "client_cleanup_acknowledged"],
    ["hostClosed", "host_closed"],
  ]) {
    if ((report[camel] ?? report[snake]) === false) errors.push(`${label}: ${camel} is false`);
  }
  if (report.capture && typeof report.capture === "object") checkErrs(`${label}.capture`, report.capture);
  return { ok: errors.length === before, report };
}

function canonicalThumbnailCacheKey(key) {
  if (!key || typeof key !== "object") return null;
  const fileHash = key.file_hash ?? key.fileHash;
  const kind = key.derivation_kind ?? key.derivationKind;
  const tier = key.pixel_tier ?? key.pixelTier;
  if (!fileHash || !kind || !tier) return null;
  return `${String(fileHash)}:${String(kind)}:${String(tier)}`;
}

async function readTrustedWorkspaceJson(filePath) {
  try {
    return await fs.readFile(filePath, "utf8");
  } catch (error) {
    if (error && error.code === "ENOENT") return null;
    throw error;
  }
}

/**
 * Create the Electron main-process Rust host controller.
 */
export function createElectronRustHost({
  bindings,
  mediaProtocol,
  cacheRoot,
  hostPolicy: rawHostPolicy = {},
  observer = null,
  onSnapshotBatch = null,
  onHostError = null,
  coalesceMs = DEFAULT_COALESCE_MS,
  managementWorkExecutor = null,
  managementTransport = null,
  thumbnailDecoder = null,
  onMediaStageHostWork = null,
  managementDrainTimeoutMs = MANAGEMENT_DRAIN_TIMEOUT_MS,
  clock = () => Date.now(),
} = {}) {
  if (!bindings || typeof bindings !== "object" || !bindings.trove_ffi) {
    throw new TypeError("createElectronRustHost requires validated bindings with trove_ffi");
  }
  if (typeof bindings.releaseReference !== "function") {
    throw new TypeError("createElectronRustHost requires bindings.releaseReference");
  }
  if (!mediaProtocol || typeof mediaProtocol.registerMedia !== "function") {
    throw new TypeError("createElectronRustHost requires a mediaProtocol controller");
  }
  if (typeof cacheRoot !== "string" || cacheRoot.trim().length === 0) {
    throw new TypeError("createElectronRustHost requires a non-empty cacheRoot path");
  }

  const hostPolicy = validateHostPolicy(rawHostPolicy);
  const api = bindings.trove_ffi;
  const releaseReference = bindings.releaseReference;
  const UniffiErrorCtor = bindings.UniffiError ?? api.UniffiError ?? null;

  let lifecycleQueue = Promise.resolve();
  /** @type {"idle" | "connecting" | "open" | "closing" | "closed"} */
  let lifecycleState = "idle";
  let closePromise = null;

  // Rust handle ownership accounting (guaranteeing every acquired handle is released once).
  const trackedHandles = new Set();
  let releasedHandlesCount = 0;
  let nextSessionInstanceId = 1;
  let connectionInstanceId = 0;
  let appStatusRevision = 0;

  let primaryLibrary = null;
  let remoteSyncLibrary = null;
  let pairedManagementLibrary = null;
  let uiApp = null;
  let coordinatorHandle = null;
  let coordThumbPendingStream = null;
  let coordThumbPendingPump = Promise.resolve();
  let coordReconcileQueue = Promise.resolve();
  const coordViewPaneBySessionId = new Map();
  const coordViewSessionByPaneId = new Map();
  let commandJournalHandle = null;
  let storagePort = null;
  let pendingSaveAsLedger = null;
  let saveAsLedgerRestoreFailed = false;
  let currentConnectionMeta = null;
  let currentCapabilities = null;

  // Unified Rust TroveUiPortableManagement handle (UDS / HTTPS / R3 Host-Claim — zero Unix dual-track).
  let portableManagementSlot = null;
  let portableManagementRevision = 0;
  let portableManagementUnbacked = false;
  const portableUpdateStreams = new Map();
  const portableUpdatePumps = [];

  /** @type {Map<string, any>} */
  const singletons = new Map();
  /** @type {Map<string, any>} */
  const views = new Map();
  /** @type {Map<string, any>} */
  const mediaStages = new Map();
  /** @type {Map<string, any>} */
  const inspectors = new Map();

  // Snapshot coalescing & revision tracking (authoritative Rust revision per active instance).
  const lastSignatureByKey = new Map();
  const latestSnapshots = new Map();
  const pendingUpdates = new Map();
  let batchSeq = 0;
  let flushTimer = null;

  // Host-only management task execution & in-flight claim tracking (P1-8).
  /** @type {Set<Promise<any>>} */
  const inFlightClaims = new Set();
  /** @type {Map<string, any>} */
  const inFlightManagementTasks = new Map();
  const managementDrainState = new Map();

  // Thumbnail host work execution & lightweight URL registry (P1-11).
  /** @type {Map<string, any>} */
  const inFlightThumbnailTasks = new Map();
  const handledThumbnailTaskIds = new Set();
  const thumbnailUrlsByKey = new Map();
  let thumbnailDrainRunning = false;
  let thumbnailDrainQueued = false;
  let nextThumbLeaseSeq = 1;

  function isHostOpen() {
    return lifecycleState === "open";
  }

  function trackHandle(handle) {
    if (handle != null) {
      trackedHandles.add(handle);
    }
    return handle;
  }

  function releaseTrackedHandle(handle) {
    if (handle == null) return;
    if (!trackedHandles.delete(handle)) return;
    releasedHandlesCount += 1;
    try {
      releaseReference(handle);
    } catch {
      // Never mask primary drain errors during handle release.
    }
  }

  function safeReleaseUntracked(handle) {
    if (handle == null) return;
    if (trackedHandles.has(handle)) {
      releaseTrackedHandle(handle);
      return;
    }
    releasedHandlesCount += 1;
    try {
      releaseReference(handle);
    } catch {
      // Ignore cleanup failure.
    }
  }

  function emitHostError(error, context = {}) {
    const serialized = serializeHostError(error, context);
    if (typeof onHostError === "function") {
      try {
        onHostError({
          ...serialized,
          ...(context.domain ? { domain: context.domain } : {}),
          ...(context.phase ? { phase: context.phase } : {}),
        });
      } catch {
        // Listener failures must never destabilize host teardown.
      }
    }
  }

  function serializeLifecycle(operation) {
    const next = lifecycleQueue.then(operation, operation);
    lifecycleQueue = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }

  function clearFlushTimer() {
    if (flushTimer !== null) {
      clearTimeout(flushTimer);
      flushTimer = null;
    }
  }

  function flushSnapshots() {
    clearFlushTimer();
    if (pendingUpdates.size === 0) return null;
    const updates = Array.from(pendingUpdates.values());
    pendingUpdates.clear();
    batchSeq += 1;
    const batch = createSnapshotBatch(batchSeq, updates);
    if (typeof onSnapshotBatch === "function") {
      try {
        onSnapshotBatch(batch);
      } catch (error) {
        emitHostError(error, { phase: "onSnapshotBatch" });
      }
    }
    return batch;
  }

  function scheduleFlush() {
    if (flushTimer !== null) return;
    if (coalesceMs <= 0) {
      flushSnapshots();
      return;
    }
    flushTimer = setTimeout(() => {
      flushTimer = null;
      flushSnapshots();
    }, coalesceMs);
  }

  function getActiveSlot(domain, handleId) {
    if (domain === "view") return views.get(handleId) ?? null;
    if (domain === "mediaStage") return mediaStages.get(handleId) ?? null;
    if (domain === "inspector") {
      return handleId && handleId !== DEFAULT_SINGLETON_HANDLE_ID
        ? (inspectors.get(handleId) ?? null)
        : (singletons.get("inspector") ?? null);
    }
    if (portableManagementSlot && MANAGEMENT_SUB_DOMAINS.includes(domain)) {
      return portableManagementSlot;
    }
    return singletons.get(domain) ?? null;
  }

  /**
   * Guard against stale session instances and out-of-order older Rust revisions (P1-7).
   */
  function isSlotEnvelopeCurrent(slot, domain, handleId, envelope) {
    if (!slot || slot.closed || !envelope || typeof envelope.json !== "string") {
      return false;
    }
    const active = getActiveSlot(domain, handleId);
    if (active && active.sessionInstanceId !== slot.sessionInstanceId) {
      return false;
    }
    const rev = toSafeUint(envelope.revision, 0);
    if (rev < slot.lastAcceptedRevision) {
      return false;
    }
    if (slot.isCoordinatorFacade && domain === "mediaStage") {
      // The coordinator assigns JS revisions in arrival order. A delayed open
      // or dispatch reply must not replace a newer generation or its ready URL.
      const previous = latestSnapshots.get(snapshotKey(domain, handleId));
      if (previous?.sessionInstanceId === slot.sessionInstanceId) {
        const generation = toSafeUint(envelope.generation, 0);
        if (generation < previous.generation) return false;
        if (generation === previous.generation && previous.mediaStream) {
          const state = safeJsonParse(envelope.json);
          // Rust retries advance the generation. Within it an opening snapshot
          // precedes readiness. Errors and teardown still need to reach the host.
          if (
            state?.active_media_generation == null &&
            state?.current_target &&
            state.close_phase?.phase === "idle" &&
            state.playback_state?.state !== "error"
          ) return false;
        }
      }
    }
    return true;
  }

  function enqueueSnapshot(
    domain,
    handleId,
    envelope,
    {
      slot = null,
      explicitSessionInstanceId = null,
      mediaStream,
      thumbnailUrls,
      headerJson = null,
      rowPatch = null,
      flushImmediately = false,
    } = {},
  ) {
    if (!envelope || typeof envelope.json !== "string") return null;

    if (slot) {
      if (!isSlotEnvelopeCurrent(slot, domain, handleId, envelope)) {
        return null;
      }
    }

    const authoritativeRev = toSafeUint(envelope.revision, 0);
    if (slot && authoritativeRev > slot.lastAcceptedRevision) {
      slot.lastAcceptedRevision = authoritativeRev;
    }

    const key = snapshotKey(domain, handleId);
    const sessionInstanceId =
      explicitSessionInstanceId !== null
        ? toSafeUint(explicitSessionInstanceId, 0)
        : slot
          ? slot.sessionInstanceId
          : connectionInstanceId;
    const mediaSig = mediaStream ? `${mediaStream.handleId}:${mediaStream.url}` : "";
    const thumbSig = thumbnailUrls ? JSON.stringify(thumbnailUrls) : "";
    const sig = `${sessionInstanceId}\0${authoritativeRev}\0${envelope.json}\0${mediaSig}\0${thumbSig}`;

    if (lastSignatureByKey.get(key) === sig) {
      const existing = latestSnapshots.get(key) ?? null;
      if (flushImmediately) flushSnapshots();
      return existing;
    }

    lastSignatureByKey.set(key, sig);

    const emittedAtMs = clock();
    const fullCursor = createSnapshotCursor({
      domain,
      handleId,
      sessionInstanceId,
      generation: envelope.generation ?? 0,
      revision: authoritativeRev,
      payloadJson: envelope.json,
      emittedAtMs,
      mediaStream,
      thumbnailUrls,
    });
    latestSnapshots.set(key, fullCursor);

    // Preserve 16 ms coalescing without dropping an intermediate delta's base revision:
    // send compact `rowPatch` over IPC only when no older un-flushed update for the same
    // key is queued; otherwise coalesce to the full materialized snapshot.
    const outboundCursor =
      rowPatch && headerJson && !pendingUpdates.has(key)
        ? createSnapshotCursor({
            domain,
            handleId,
            sessionInstanceId,
            generation: envelope.generation ?? 0,
            revision: authoritativeRev,
            payloadJson: headerJson,
            emittedAtMs,
            mediaStream,
            thumbnailUrls,
            rowPatch,
          })
        : fullCursor;
    pendingUpdates.set(key, outboundCursor);

    if (flushImmediately) {
      flushSnapshots();
    } else {
      scheduleFlush();
    }
    if (domain === "actionCenter" && !coordinatorHandle) {
      syncActionSnapshotToCommandJournal(envelope.json);
    }
    return fullCursor;
  }

  /**
   * Standalone sessions mirror accepted snapshots into the journal. The unified
   * coordinator owns its checkpoints and settlement in Rust. Mirroring a pending
   * snapshot here can race the pre-write checkpoint and claim its ID twice.
   */
  function syncActionSnapshotToCommandJournal(snapshotJson) {
    if (!commandJournalHandle || !currentConnectionMeta?.workspaceId || typeof snapshotJson !== "string") {
      return;
    }
    const syncFn = getRustFfiMethod(commandJournalHandle, "sync_from_action_snapshot_json");
    if (!syncFn) return;
    try {
      syncFn(currentConnectionMeta.workspaceId, snapshotJson);
    } catch {
      // Best-effort snapshot sync
    }
  }

  function publishAppSnapshot(targetStatusJson, { flushImmediately = false } = {}) {
    const parsed = safeJsonParse(targetStatusJson);
    if (parsed) {
      currentCapabilities = parsed;
    }
    appStatusRevision += 1;
    return enqueueSnapshot(
      "app",
      DEFAULT_SINGLETON_HANDLE_ID,
      { revision: appStatusRevision, generation: 0, json: targetStatusJson },
      { flushImmediately },
    );
  }

  /**
   * Bind `TroveUiMediaStage.activeMedia()` to `trove-media://media/...` without
   * conflating UI `active_media_generation` with `TroveMediaSession` read generation (P1-3).
   */
  function syncMediaStageProtocolBinding(slot, envelope) {
    if (!slot || slot.closed || slot.stopping || slot.closing) {
      return null;
    }
    const stage = slot.handle;
    const parsed = safeJsonParse(envelope?.json);
    const activeUiGen = parsed?.active_media_generation ?? null;
    const currentTarget = parsed?.current_target ?? null;

    if (activeUiGen === null && currentTarget === null) {
      if (slot.boundMedia) {
        slot.boundMedia = null;
        void mediaProtocol.unregisterPane(slot.handleId);
      }
      return null;
    }

    // During retirement activeMedia() can still return the previous reader. Only
    // Rust's open receipt makes a stream attachable to the selected generation.
    // Leave the outgoing stream to the normal retire/close drain.
    if (activeUiGen === null || activeUiGen !== parsed.media_generation) {
      return null;
    }

    if (slot.boundMedia?.activeMediaGeneration === activeUiGen) {
      return slot.boundMedia.descriptor;
    }

    if (typeof stage.activeMedia !== "function") {
      return null;
    }

    const mediaHandle = stage.activeMedia();
    if (!mediaHandle) {
      if (slot.boundMedia) {
        slot.boundMedia = null;
        void mediaProtocol.unregisterPane(slot.handleId);
      }
      return null;
    }

    let info = null;
    try {
      info = typeof mediaHandle.info === "function" ? mediaHandle.info() : null;
    } catch {
      info = null;
    }

    const fileHash = info?.file?.hash ?? "";
    const fileSize = info?.file?.size !== undefined ? Number(info.file.size) : undefined;
    const mediaType =
      info?.file?.mediaType ?? info?.file?.media_type ?? "application/octet-stream";

    // Do NOT pass activeUiGen as TroveMediaSession read generation; mediaProtocol
    // queries `mediaSession.snapshot().generation` directly (P1-3).
    const registered = mediaProtocol.registerMedia({
      paneId: slot.handleId,
      mediaHandle,
      contentType: mediaType,
      sizeBytes: fileSize,
      etag: fileHash ? `"${fileHash}"` : undefined,
    });

    const descriptor = {
      url: registered.url,
      handleId: registered.handleId,
      contentType: registered.contentType,
      sizeBytes: registered.sizeBytes,
      etag: registered.etag,
    };

    slot.boundMedia = {
      activeMediaGeneration: activeUiGen,
      descriptor,
    };
    return descriptor;
  }

  /**
   * Consume real Rust `TroveUiMediaStage` host-owned work directives:
   * `retire_native_media`, `stop_audio`, `release_surfaces`, `await_backend_close` (P1-2).
   * Runs BOTH during media switches AND while `stage.close()` is draining!
   */
  function triggerMediaStageWorkDrain(slot) {
    if (!slot || slot.domain !== "mediaStage" || slot.workConsumerStopped) return;
    const stage = slot.handle;
    if (
      typeof stage.pendingWorkJson !== "function" ||
      typeof stage.completeWorkJson !== "function"
    ) {
      return;
    }

    if (slot.mediaWorkDraining) {
      slot.mediaWorkQueued = true;
      return;
    }

    slot.mediaWorkDraining = true;
    const drainPromise = (async () => {
      try {
        do {
          slot.mediaWorkQueued = false;
          if (slot.workConsumerStopped) break;

          let raw;
          try {
            raw = stage.pendingWorkJson();
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items) || items.length === 0) continue;

          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            const work = item?.work;
            if (taskId === undefined || taskId === null || !work || typeof work !== "object") {
              continue;
            }
            const taskKey = String(taskId);
            if (slot.handledWorkTaskIds.has(taskKey)) continue;
            slot.handledWorkTaskIds.add(taskKey);

            const kind = work.kind;
            let reply = null;
            const runHook = async (unregister) => {
              if (unregister) {
                slot.boundMedia = null;
                await mediaProtocol.unregisterPane(slot.handleId);
              }
              if (typeof onMediaStageHostWork === "function") {
                await onMediaStageHostWork({ paneId: slot.handleId, taskId, work });
              }
            };
            if (kind === "retire_native_media") {
              let retireErr = null;
              try { await runHook(true); } catch (err) { retireErr = err?.message ?? String(err); }
              reply = { kind: "native_media_retired", generation: toSafeUint(work.generation, 0), ...(retireErr ? { error: retireErr } : {}) };
            } else if (kind === "stop_audio" || kind === "release_surfaces" || kind === "await_backend_close") {
              let workErr = null;
              try { await runHook(kind !== "stop_audio"); } catch (err) { workErr = { code: "internal", message: err?.message ?? String(err) }; }
              reply =
                kind === "stop_audio" ? { kind: "audio_stopped", error: workErr }
                : kind === "release_surfaces" ? { kind: "surfaces_released", error: workErr }
                : { kind: "backend_closed", acknowledged: workErr === null, error: workErr };
            }

            if (reply) {
              try {
                const env = await completeHostWork(stage, item, JSON.stringify(reply));
                if (env && !slot.closed && isSlotEnvelopeCurrent(slot, "mediaStage", slot.handleId, env)) {
                  const mediaStream = syncMediaStageProtocolBinding(slot, env);
                  enqueueSnapshot("mediaStage", slot.handleId, env, { slot, mediaStream });
                }
              } catch (err) {
                if (!slot.closed && !isUniffiCancelledError(err, UniffiErrorCtor)) {
                  emitHostError(err, { domain: "mediaStage", phase: "completeMediaStageWork" });
                }
              }
            }
          }
        } while (slot.mediaWorkQueued && !slot.workConsumerStopped);
      } finally {
        slot.mediaWorkDraining = false;
      }
    })();

    slot.mediaWorkDrainPromise = drainPromise;
  }

  /**
   * Default bounded thumbnail byte reader using Rust `openMediaTarget` + `readAt`.
   */
  async function defaultDecodeThumbnail({ request, signal }) {
    const opener =
      typeof uiApp?.openMediaTarget === "function"
        ? uiApp.openMediaTarget.bind(uiApp)
        : typeof primaryLibrary?.openMediaTarget === "function"
          ? primaryLibrary.openMediaTarget.bind(primaryLibrary)
          : null;
    if (!opener) {
      throw makeHostError("UNSUPPORTED", "No thumbnail decoder or openMediaTarget is configured");
    }

    const expectedSize = toSafeUint(request?.expected_size ?? request?.expectedSize, 0);
    if (expectedSize <= 0 || expectedSize > DEFAULT_THUMB_MAX_ENTRY_BYTES) {
      throw makeHostError(
        "INVALID_INPUT",
        `Thumbnail source size (${expectedSize}) exceeds bounded thumbnail cap`,
      );
    }

    const mediaHandle = await opener({
      itemId: request.file_id,
      entryId: request.file_id,
      displayName: request.file_id,
      expectedHash: request.key.file_hash,
      expectedSize: BigInt(expectedSize),
      mediaType: "image/webp",
    });

    let mediaSession = null;
    let task = null;
    let buffer = null;
    try {
      mediaSession = mediaHandle.media();
      const gen = mediaSession.snapshot?.()?.generation ?? 1n;
      task = mediaSession.readAt(BigInt(gen), 0n, expectedSize, "AdjacentPrefetch");
      if (signal?.aborted) {
        task.cancel();
        throw makeHostError("CANCELLED", "Thumbnail decode aborted");
      }
      const onAbort = () => task?.cancel();
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
        buffer = await task.wait();
      } finally {
        signal?.removeEventListener("abort", onAbort);
      }
      const bytes = buffer.copyBytes();
      return {
        bytes: bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
        contentType: mediaHandle.info?.()?.file?.mediaType || "image/webp",
      };
    } finally {
      if (buffer) safeReleaseUntracked(buffer);
      if (task) safeReleaseUntracked(task);
      if (mediaSession) safeReleaseUntracked(mediaSession);
      if (mediaHandle) {
        await mediaHandle.close?.().catch(() => {});
        safeReleaseUntracked(mediaHandle);
      }
    }
  }

  function currentThumbnailUrlsSnapshot() {
    return Object.fromEntries(thumbnailUrlsByKey.entries());
  }

  function enqueueThumbnailReply(slot, env, closing) {
    if (
      env && !closing && !slot.closing && !slot.closed && isHostOpen() &&
      isSlotEnvelopeCurrent(slot, "thumbnails", slot.handleId, env)
    ) {
      enqueueSnapshot("thumbnails", slot.handleId, env, {
        slot,
        thumbnailUrls: currentThumbnailUrlsSnapshot(),
      });
    }
  }

  /**
   * Consume real Rust `TroveUiThumbnails` host work directives:
   * `decode_thumbnail`, `release_lease`, `evict_cache_entry` (P1-11).
   */
  function triggerThumbnailWorkDrain(slot, { closing = false } = {}) {
    if (!slot || slot.domain !== "thumbnails" || slot.closed || slot.workConsumerStopped) return;
    if (!closing && (!isHostOpen() || slot.stopping)) return;
    const thumbs = slot.handle;
    if (typeof thumbs.pendingWorkJson !== "function" || typeof thumbs.completeWorkJson !== "function") return;
    if (thumbnailDrainRunning) { thumbnailDrainQueued = true; return; }

    thumbnailDrainRunning = true;
    const drainPromise = (async () => {
      try {
        do {
          thumbnailDrainQueued = false;
          if (slot.closed || slot.workConsumerStopped) break;
          if (!closing && (!isHostOpen() || slot.stopping)) break;
          let raw;
          try { raw = thumbs.pendingWorkJson(); } catch { break; }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items)) continue;
          const batchAckTasks = [];

          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            const work = item?.work;
            if (taskId == null || !work || typeof work !== "object") continue;
            const taskKey = String(taskId);
            if (handledThumbnailTaskIds.has(taskKey)) continue;
            handledThumbnailTaskIds.add(taskKey);

            if (work.kind === "release_lease" || work.kind === "evict_cache_entry") {
              const cacheKey = canonicalThumbnailCacheKey(work.key);
              if (cacheKey) {
                mediaProtocol.evictThumbnail(cacheKey);
                thumbnailUrlsByKey.delete(cacheKey);
              }
              const replyJson =
                work.kind === "release_lease"
                  ? JSON.stringify({ kind: "lease_released", lease_id: work.lease_id })
                  : JSON.stringify({ kind: "cache_evicted", key: work.key });
              try {
                const env = await completeHostWork(thumbs, item, replyJson, { closing: closing || slot.closing });
                if (item?.session_id !== undefined || item?.sessionId !== undefined) {
                  batchAckTasks.push({
                    sessionId: String(item.session_id ?? item.sessionId ?? ""),
                    generation: BigInt(item.generation ?? 0),
                    taskId: BigInt(taskId),
                  });
                }
                enqueueThumbnailReply(slot, env, closing);
              } catch {}
            } else if (work.kind === "decode_thumbnail") {
              if (closing || slot.closing) {
                try {
                  await completeHostWork(
                    thumbs,
                    item,
                    JSON.stringify({ kind: "decode_failed", key: work.request?.key, generation: work.generation, error: { code: "cancelled", message: "thumbnail session closing" } }),
                    { closing: true },
                  );
                } catch {}
                continue;
              }
              const abortController = new AbortController();
              const promise = (async () => {
                try {
                  const decoded = await (thumbnailDecoder || defaultDecodeThumbnail)({
                    viewportId: work.viewport_id, generation: work.generation, priority: work.priority,
                    request: work.request, key: work.request?.key, signal: abortController.signal,
                  });
                  if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) return;
                  const bytes = decoded?.bytes instanceof Uint8Array ? decoded.bytes : new Uint8Array(decoded?.bytes ?? []);
                  const cacheKey = canonicalThumbnailCacheKey(work.request?.key);
                  if (!cacheKey) throw new Error("Thumbnail work is missing valid key");
                  const registered = mediaProtocol.registerThumbnail({
                    key: cacheKey, bytes, contentType: decoded?.contentType || "image/webp", etag: work.request?.key?.file_hash,
                  });
                  thumbnailUrlsByKey.set(cacheKey, registered.url);
                  const env = await completeHostWork(
                    thumbs,
                    item,
                    JSON.stringify({
                      kind: "decoded", key: work.request.key, generation: work.generation,
                      lease_id: `thumb-lease-${nextThumbLeaseSeq++}`,
                      decoded_bytes: toSafeUint(decoded?.decodedBytes ?? bytes.byteLength, bytes.byteLength),
                      cache_bytes: bytes.byteLength,
                    }),
                  );
                  enqueueThumbnailReply(slot, env, false);
                } catch (err) {
                  if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) return;
                  try {
                    const env = await completeHostWork(
                      thumbs,
                      item,
                      JSON.stringify({
                        kind: "decode_failed", key: work.request?.key, generation: work.generation,
                        error: { code: "internal", message: serializeHostError(err, { domain: "thumbnails" }).message },
                      }),
                    );
                    enqueueThumbnailReply(slot, env, false);
                  } catch {}
                } finally {
                  inFlightThumbnailTasks.delete(taskKey);
                }
              })();
              inFlightThumbnailTasks.set(taskKey, { abortController, promise });
            }
          }
          if (batchAckTasks.length > 0) {
            // P0-1: NEVER cross-acknowledge a standalone thumbnails handle's UiTaskRef on coordinatorHandle!
            const batchAck = slot.isCoordinatorFacade
              ? getRustFfiMethod(coordinatorHandle, "acknowledge_thumbnail_batch")
              : getRustFfiMethod(thumbs, "acknowledge_work_batch");
            try { batchAck?.(batchAckTasks); } catch {}
          }
        } while (
          thumbnailDrainQueued && !slot.closed && !slot.workConsumerStopped &&
          (closing || slot.closing || (isHostOpen() && !slot.stopping))
        );
      } finally {
        thumbnailDrainRunning = false;
      }
    })();
    slot.thumbWorkDrainPromise = drainPromise;
  }

  /**
   * Consume Rust `TroveUiWorkspace` host work directives (`WorkspaceWork` ->
   * `WorkspaceReply::DirectiveCompleted`) both during live execution and during close drain.
   */
  function triggerWorkspaceWorkDrain(slot, { closing = false } = {}) {
    if (!slot || slot.domain !== "workspace" || slot.closed || slot.workConsumerStopped) {
      return;
    }
    if (!closing && (!isHostOpen() || slot.stopping)) {
      return;
    }
    const ws = slot.handle;
    if (typeof ws.pendingWorkJson !== "function" || typeof ws.completeWorkJson !== "function") {
      return;
    }
    if (slot.workspaceWorkDraining) {
      slot.workspaceWorkQueued = true;
      return;
    }
    slot.workspaceWorkDraining = true;
    const drainPromise = (async () => {
      try {
        do {
          slot.workspaceWorkQueued = false;
          if (slot.closed || slot.workConsumerStopped) break;
          if (!closing && (!isHostOpen() || slot.stopping)) break;
          let raw;
          try {
            raw = ws.pendingWorkJson();
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items)) continue;
          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            if (taskId === undefined || taskId === null) continue;
            const taskKey = String(taskId);
            if (slot.handledWorkTaskIds.has(taskKey)) continue;
            const replyJson = workspaceDirectiveReplyJson(item?.work);
            if (!replyJson) continue;
            slot.handledWorkTaskIds.add(taskKey);
            try {
              const env = await completeHostWork(ws, item, replyJson, {
                closing: closing || slot.closing,
              });
              if (
                env &&
                !closing &&
                !slot.closing &&
                !slot.closed &&
                isHostOpen() &&
                isSlotEnvelopeCurrent(slot, "workspace", slot.handleId, env)
              ) {
                enqueueSnapshot("workspace", slot.handleId, env, { slot });
              }
            } catch {
              // Ignore if closed.
            }
          }
        } while (
          slot.workspaceWorkQueued &&
          !slot.closed &&
          !slot.workConsumerStopped &&
          (closing || slot.closing || (isHostOpen() && !slot.stopping))
        );
      } finally {
        slot.workspaceWorkDraining = false;
      }
    })();
    slot.workspaceWorkDrainPromise = drainPromise;
  }

  function handleThumbnailCancelFact(factEvent) {
    if (!factEvent || typeof factEvent.kind !== "string") return;
    if (factEvent.kind !== "work.cancel" && factEvent.kind !== "work.cancel_task") return;
    const payload = safeJsonParse(factEvent.json);
    const taskId = payload?.task_id ?? payload?.taskId;
    if (taskId === undefined || taskId === null) return;
    const task = inFlightThumbnailTasks.get(String(taskId));
    if (task && !task.abortController.signal.aborted) {
      task.abortController.abort("thumbnail_cancelled");
    }
  }

  /**
   * P0-3: Settle any Save-As commands in Rust `TroveUiCommandJournal` that are no longer
   * present in `uiApp.exportPendingSaveAsLedgerJson()` (settled or definitively rejected).
   */
  function settleCommandJournalSaveAsFromExported(exportedJson) {
    if (!commandJournalHandle || !uiApp || typeof exportedJson !== "string") return;
    const idFn = getRustFfiMethod(uiApp, "save_as_library_identity");
    const loadFn = getRustFfiMethod(commandJournalHandle, "load_save_as_ledger_json");
    const settleFn = getRustFfiMethod(commandJournalHandle, "settle_save_as_command");
    if (!idFn || !loadFn || !settleFn) return;
    const identity = idFn();
    if (!identity) return;
    try {
      const liveIds = new Set(parseSaveAsLedgerEntries(exportedJson).map((e) => e.command.command_id));
      const persisted = parseSaveAsLedgerEntries(loadFn(identity));
      for (const entry of persisted) {
        if (!liveIds.has(entry.command.command_id)) {
          settleFn(
            identity,
            entry.key.workspace_id,
            entry.key.source_item_id,
            entry.command.command_id,
          );
        }
      }
    } catch {
      // Best-effort settlement mirror
    }
  }

  /**
   * Persist Rust's canonical verbatim `exportPendingSaveAsLedgerJson()` wire JSON (P1-5)
   * and settle completed/rejected Save-As entries in `TroveUiCommandJournal` (P0-3).
   * Never overwrites a quarantined/mismatched file if initial restore failed closed.
   */
  async function syncViewEditorSaveAsLedger() {
    if (!pendingSaveAsLedger || saveAsLedgerRestoreFailed || !uiApp) {
      return;
    }
    if (typeof uiApp.exportPendingSaveAsLedgerJson !== "function") {
      return;
    }
    try {
      const exported = uiApp.exportPendingSaveAsLedgerJson();
      await pendingSaveAsLedger.writeCanonical(exported);
      settleCommandJournalSaveAsFromExported(exported);
    } catch (error) {
      emitHostError(error, { phase: "syncPendingSaveAsLedger" });
    }
  }

  /**
   * Serialize ALL `viewEditor` mutations, Save-As reconciliations, and ledger flushes
   * through a per-editor promise queue so concurrent operations cannot interleave checkpoints.
   */
  function serializeViewEditorOp(slot, op) {
    if (!slot) return op();
    const prev = slot.editorQueue ?? Promise.resolve();
    const run = prev.then(op, op);
    slot.editorQueue = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  /**
   * Stage 2 Save-As durable checkpoint confirmation gate (`saveAsCheckpoint` ->
   * atomic `writeCanonical` -> `confirmSaveAsCheckpoint`). Persists the canonical
   * Rust ledger durably BEFORE confirming, verifies `checkpoint.commandId` and
   * `libraryIdentity`, and rejects with `null` on any failure.
   */
  async function settleViewEditorSaveAsCheckpoint(slot, expectedCommandId = null) {
    if (!slot || typeof slot.handle?.saveAsCheckpoint !== "function") {
      await syncViewEditorSaveAsLedger();
      return;
    }
    const checkpoint = slot.handle.saveAsCheckpoint();
    if (!checkpoint) {
      await syncViewEditorSaveAsLedger();
      return;
    }
    const rejectCheckpoint = () => {
      try {
        slot.handle.confirmSaveAsCheckpoint?.(checkpoint.token, null);
      } catch {
        // Ignore confirmation cleanup errors on closed editor.
      }
    };
    try {
      if (
        saveAsLedgerRestoreFailed ||
        !isHostOpen() ||
        slot.closed ||
        !pendingSaveAsLedger ||
        !uiApp ||
        typeof uiApp.exportPendingSaveAsLedgerJson !== "function"
      ) {
        throw makeHostError(
          "LEDGER_COMMIT_FAILED",
          "Save-As ledger unavailable; checkpoint rejected fail-closed",
        );
      }
      if (typeof checkpoint.commandId !== "string" || checkpoint.commandId.trim().length === 0) {
        throw makeHostError(
          "LEDGER_COMMIT_FAILED",
          "Save-As checkpoint is missing commandId",
        );
      }
      if (expectedCommandId && checkpoint.commandId !== expectedCommandId) {
        throw makeHostError(
          "LEDGER_COMMIT_FAILED",
          `Save-As checkpoint commandId (${checkpoint.commandId}) does not match expected (${expectedCommandId})`,
        );
      }
      if (typeof uiApp.saveAsLibraryIdentity === "function") {
        const expectedIdentity = uiApp.saveAsLibraryIdentity();
        if (!expectedIdentity || checkpoint.libraryIdentity !== expectedIdentity) {
          throw makeHostError(
            "LEDGER_COMMIT_FAILED",
            "Save-As checkpoint library identity mismatch",
          );
        }
      }
      const exported = uiApp.exportPendingSaveAsLedgerJson();
      const parsedEntries = parseSaveAsLedgerEntries(exported);
      const parsedLedger = safeJsonParse(exported);
      const hasEntriesArray = Array.isArray(parsedLedger?.entries);
      const matchedEntry = parsedEntries.find(
        (entry) => entry.command.command_id === checkpoint.commandId,
      );
      if (hasEntriesArray && !matchedEntry) {
        throw makeHostError(
          "LEDGER_COMMIT_FAILED",
          `Exported Save-As ledger is missing checkpoint commandId (${checkpoint.commandId})`,
        );
      }
      await pendingSaveAsLedger.writeCanonical(exported);
      // Mirror Save-As checkpoint atomically into Rust `TroveUiCommandJournal` when attached (Sink 10a + P0-3).
      if (commandJournalHandle && currentConnectionMeta?.workspaceId) {
        const findFn = getRustFfiMethod(commandJournalHandle, "find_save_as_by_command_id_json");
        const prepareFn = getRustFfiMethod(commandJournalHandle, "prepare_save_as_checkpoint_json");
        const commitTokenFn = getRustFfiMethod(commandJournalHandle, "commit_save_as_checkpoint_token");
        const commitFn = getRustFfiMethod(commandJournalHandle, "commit_save_as_checkpoint_json");
        if (prepareFn && (commitTokenFn || commitFn) && matchedEntry) {
          const key = {
            workspace_id: matchedEntry.key.workspace_id || currentConnectionMeta.workspaceId,
            source_item_id: matchedEntry.key.source_item_id ?? null,
          };
          const command = matchedEntry.command;

          // P0-3: On reconciliation, check `find_save_as_by_command_id_json` first; reuse an exact
          // already-durable `(key, commandId)` record instead of re-preparing and hitting `Conflict`!
          let alreadyRecorded = false;
          if (findFn) {
            const existingRaw = findFn(checkpoint.libraryIdentity, checkpoint.commandId);
            const existing = safeJsonParse(existingRaw);
            if (
              existing?.command?.command_id === checkpoint.commandId &&
              existing?.key?.workspace_id === key.workspace_id &&
              (existing?.key?.source_item_id ?? null) === key.source_item_id
            ) {
              alreadyRecorded = true;
            }
          }
          if (!alreadyRecorded) {
            const ticketJson = prepareFn(
              checkpoint.libraryIdentity,
              checkpoint.token,
              JSON.stringify(key),
              JSON.stringify(command),
            );
            if (commitTokenFn) {
              commitTokenFn(checkpoint.token);
            } else {
              commitFn(ticketJson);
            }
          }
        }
      }
      if (slot.closed || !isHostOpen()) {
        throw makeHostError("LEDGER_COMMIT_FAILED", "Editor closed during Save-As commit");
      }
      const confirmed = slot.handle.confirmSaveAsCheckpoint(checkpoint.token, exported);
      if (!confirmed) {
        throw makeHostError("LEDGER_COMMIT_FAILED", "Save-As checkpoint confirmation rejected");
      }
      // P0-3: Re-read exported ledger post-confirmation so any immediately settled/rejected
      // Save-As command is removed from `TroveUiCommandJournal` via `settle_save_as_command`!
      const postConfirmExported = uiApp.exportPendingSaveAsLedgerJson();
      if (postConfirmExported !== exported) {
        await pendingSaveAsLedger.writeCanonical(postConfirmExported);
      }
      settleCommandJournalSaveAsFromExported(postConfirmExported);
    } catch (error) {
      rejectCheckpoint();
      throw error;
    }
  }

  /**
   * Project a combined `PortableManagementSnapshot` JSON (`{ subscriptions, routes, activity, ... }`)
   * onto the three management UI domains with monotonic revisions (Sink 10b).
   */
  function publishPortableManagementSnapshotJson(
    slot,
    snapshotJson,
    { flushImmediately = false } = {},
  ) {
    if (!slot || slot.closed || typeof snapshotJson !== "string") return null;
    if (portableManagementSlot?.sessionInstanceId !== slot.sessionInstanceId) return null;
    const parsed = safeJsonParse(snapshotJson);
    if (!parsed || typeof parsed !== "object") return null;
    portableManagementRevision += 1;
    const rev = portableManagementRevision;
    slot.lastAcceptedRevision = rev;
    const gen = toSafeUint(parsed.route_generation, 0);

    const cursors = {};
    for (const domain of MANAGEMENT_SUB_DOMAINS) {
      const subPayload = parsed[domain];
      if (subPayload === undefined) continue;
      const subEnvelope = {
        revision: rev,
        generation: gen,
        json: JSON.stringify(subPayload),
      };
      cursors[domain] = enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, subEnvelope, {
        slot,
        flushImmediately,
      });
    }
    return cursors;
  }

  /**
   * Build a thin platform `UiManagementTransportCallback` bridging Rust
   * `TroveUiPortableManagement` to Electron's UDS / HTTPS / host transport executor.
   */
  function buildElectronManagementTransportCallback(transportKind, transportMeta = {}) {
    if (
      managementTransport &&
      typeof managementTransport.transportKind === "function" &&
      typeof managementTransport.executeJson === "function"
    ) {
      return managementTransport;
    }
    const execFn =
      typeof managementTransport === "function"
        ? managementTransport
        : typeof managementWorkExecutor === "function"
          ? async (request, signal) => {
              const domain =
                request.domain === "subscription"
                  ? "subscriptions"
                  : request.domain === "route"
                    ? "routes"
                    : "activity";
              const reply = await managementWorkExecutor({
                domain,
                taskId: 0,
                work: request.work,
                signal,
                transportKind,
                ...transportMeta,
              });
              return { domain: request.domain, reply };
            }
          : null;

    if (!execFn) return null;

    return {
      transportKind: () => transportKind,
      async executeJson(requestJson, cancellation) {
        const controller = new AbortController();
        const stopObserver = new AbortController();
        const cancelTask =
          cancellation && typeof cancellation.cancelled === "function"
            ? cancellation
                .cancelled({ signal: stopObserver.signal })
                .then(
                  () => controller.abort("rust_cancelled"),
                  () => {},
                )
            : Promise.resolve();
        try {
          if (cancellation?.isCancelled?.()) {
            controller.abort("rust_cancelled");
            throw makeHostError("CANCELLED", "Management transport request cancelled");
          }
          const req = JSON.parse(requestJson);
          const resp = await execFn(req, controller.signal);
          return typeof resp === "string" ? resp : JSON.stringify(resp);
        } catch (error) {
          if (!controller.signal.aborted) {
            emitHostError(error, { domain: "management", phase: "managementWork", sensitive: true });
          }
          throw error;
        } finally {
          stopObserver.abort();
          await cancelTask;
          if (cancellation) {
            try {
              releaseReference(cancellation);
            } catch {
              // Ignore release error on cancellation token
            }
          }
        }
      },
    };
  }

  /**
   * R3 Host-Claim pump for `TroveUiPortableManagement` when opened without a push transport:
   * subscribes to redacted `pending_updates_json(domain)`, claims work one-shot via
   * `claim_ready_json(domain)`, completes via `complete_work_json`, and confirms
   * cancellations / two-phase activity receipts in batch via `acknowledge_cancelled_batch`
   * and `acknowledge_activity_batch`.
   */
  function triggerPortableManagementClaimDrain(slot, domain) {
    if (
      !isHostOpen() ||
      !slot ||
      slot.closed ||
      slot.stopping ||
      typeof managementWorkExecutor !== "function"
    ) {
      return;
    }
    const mgmt = slot.handle;
    const claimReady = getRustFfiMethod(mgmt, "claim_ready_json");
    const completeWork = getRustFfiMethod(mgmt, "complete_work_json");
    const ackCancelBatch = getRustFfiMethod(mgmt, "acknowledge_cancelled_batch");
    const ackActivityBatch = getRustFfiMethod(mgmt, "acknowledge_activity_batch");
    if (!claimReady || !completeWork) return;

    let state = managementDrainState.get(domain);
    if (!state) {
      state = { running: false, queued: false };
      managementDrainState.set(domain, state);
    }
    if (state.running) {
      state.queued = true;
      return;
    }
    state.running = true;

    void (async () => {
      try {
        do {
          state.queued = false;
          if (!isHostOpen() || slot.closed || slot.stopping) break;
          let items = [];
          const claimOp = (async () => {
            const raw = await claimReady(domain);
            const parsed = safeJsonParse(raw);
            items = Array.isArray(parsed) ? parsed : [];
            if (items.length === 0) return;
            if (!isHostOpen() || slot.closed || slot.stopping || slot.closing) {
              const ids = items
                .map((it) => it?.task_id ?? it?.taskId)
                .filter((id) => id !== undefined && id !== null)
                .map((id) => BigInt(id));
              if (ids.length > 0 && ackCancelBatch) {
                try {
                  await ackCancelBatch(domain, ids);
                } catch {
                  // Ignore ack error during teardown
                }
              }
              items = [];
            }
          })();
          inFlightClaims.add(claimOp);
          try {
            await claimOp;
          } finally {
            inFlightClaims.delete(claimOp);
          }
          if (!isHostOpen() || slot.closed || slot.stopping || slot.closing) break;
          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            if (taskId === undefined || taskId === null) continue;
            const taskKey = `portable:${domain}:${String(taskId)}`;
            if (inFlightManagementTasks.has(taskKey)) continue;
            const abortController = new AbortController();
            const acknowledgeCancelledOnce = async () => {
              if (!ackCancelBatch) return;
              try {
                await ackCancelBatch(domain, [BigInt(taskId)]);
              } catch {
                // Ignore if already closed
              }
            };
            const donePromise = (async () => {
              try {
                const result = await managementWorkExecutor({
                  domain,
                  taskId: toSafeUint(taskId),
                  work: item.work,
                  signal: abortController.signal,
                });
                if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) {
                  await acknowledgeCancelledOnce();
                  return;
                }
                const replyJson = typeof result === "string" ? result : JSON.stringify(result);
                const snapJson = await completeWork(domain, BigInt(taskId), replyJson);
                if (typeof snapJson === "string" && isHostOpen() && !slot.closed) {
                  publishPortableManagementSnapshotJson(slot, snapJson);
                }
                if (domain === "activity" && item.work?.kind === "start_watch_job_progress" && ackActivityBatch) {
                  try {
                    await ackActivityBatch([BigInt(taskId)]);
                  } catch {
                    // Ignore batch ack error on teardown
                  }
                }
              } catch (error) {
                if (!abortController.signal.aborted && error?.name !== "AbortError") {
                  emitHostError(error, { domain, phase: "managementWork", sensitive: true });
                }
                await acknowledgeCancelledOnce();
              } finally {
                inFlightManagementTasks.delete(taskKey);
              }
            })();
            inFlightManagementTasks.set(taskKey, {
              domain, taskId, session: mgmt, abortController, acknowledgeCancelledOnce, donePromise,
            });
          }
        } while (state.queued && isHostOpen() && !slot.closed && !slot.stopping);
      } finally {
        state.running = false;
      }
    })();
  }

  async function attachPortableManagementHandle(handle, label, errors = []) {
    if (portableManagementSlot) {
      const prev = portableManagementSlot;
      portableManagementSlot = null;
      await closePortableManagementSlot(prev, errors);
    }
    for (const domain of MANAGEMENT_SUB_DOMAINS) {
      const prevLegacy = singletons.get(domain);
      if (prevLegacy) {
        singletons.delete(domain);
        await closeSessionSlot(prevLegacy, errors);
      }
    }

    portableManagementUnbacked = false;
    const slot = createSessionSlot("management", label, handle);
    portableManagementSlot = slot;

    const snapFn = getRustFfiMethod(handle, "snapshot_json");
    if (snapFn) {
      publishPortableManagementSnapshotJson(slot, snapFn());
    }

    // P0-2: Subscribe to `handle.states_json()` across ALL transport kinds (`unix_uds`,
    // `https_connect`, `host_claim`) so async transport completions & progress updates stream
    // continuously into `subscriptions`, `routes`, and `activity` UI domains, and cancel +
    // await this pump during `closePortableManagementSlot` BEFORE `handle.close()`.
    const statesFn = getRustFfiMethod(handle, "states_json");
    if (statesFn) {
      try {
        const statesStream = statesFn();
        if (statesStream && typeof statesStream[Symbol.asyncIterator] === "function") {
          portableUpdateStreams.set("__states__", statesStream);
          const statesPump = (async () => {
            try {
              for await (const rawSnap of statesStream) {
                if (slot.stopping || slot.closed) break;
                if (typeof rawSnap === "string") {
                  publishPortableManagementSnapshotJson(slot, rawSnap);
                }
              }
            } catch (error) {
              if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
                emitHostError(error, { domain: "management", phase: "managementStream", sensitive: true });
              }
            }
          })();
          portableUpdatePumps.push(statesPump);
        }
      } catch {
        // Ignore if mock does not implement statesJson
      }
    }

    // Subscribe to decoupled R3 redacted `pending_updates_json(domain)` streams when in host-claim mode.
    const updatesFn = getRustFfiMethod(handle, "pending_updates_json");
    const transportKindFn = getRustFfiMethod(handle, "transport_kind");
    const isHostClaim = !transportKindFn || transportKindFn() === "host_claim";
    if (isHostClaim && updatesFn && typeof managementWorkExecutor === "function") {
      for (const domain of MANAGEMENT_SUB_DOMAINS) {
        try {
          const stream = updatesFn(domain);
          if (!stream || typeof stream[Symbol.asyncIterator] !== "function") continue;
          portableUpdateStreams.set(domain, stream);
          const pump = (async () => {
            try {
              for await (const rawUpdate of stream) {
                if (slot.stopping || slot.closed) break;
                const update = safeJsonParse(rawUpdate);
                if (!update) continue;
                if (update.kind === "update" && Array.isArray(update.events)) {
                  const cancelledIds = [];
                  let hasQueued = false;
                  for (const ev of update.events) {
                    if (ev.event === "added" || ev.event === "updated") {
                      if (ev.meta?.status === "queued") hasQueued = true;
                      if (ev.meta?.status === "cancel_requested") {
                        const tid = ev.meta.task?.task_id;
                        if (tid !== undefined && tid !== null) {
                          const running = inFlightManagementTasks.get(`portable:${domain}:${String(tid)}`);
                          if (running && !running.abortController.signal.aborted) {
                            running.abortController.abort("cancel_requested");
                          }
                          cancelledIds.push(BigInt(tid));
                        }
                      }
                    }
                  }
                  if (cancelledIds.length > 0) {
                    const ackCancel = getRustFfiMethod(handle, "acknowledge_cancelled_batch");
                    try {
                      ackCancel?.(domain, cancelledIds);
                    } catch {
                      // Ignore during teardown
                    }
                  }
                  if (hasQueued) {
                    triggerPortableManagementClaimDrain(slot, domain);
                  }
                } else if (update.kind === "delivery_gap") {
                  triggerPortableManagementClaimDrain(slot, domain);
                }
              }
            } catch (error) {
              if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
                emitHostError(error, { domain, phase: "managementStream", sensitive: true });
              }
            }
          })();
          portableUpdatePumps.push(pump);
        } catch {
          // Ignore stream setup error if domain updates unsupported
        }
      }
      for (const domain of MANAGEMENT_SUB_DOMAINS) {
        triggerPortableManagementClaimDrain(slot, domain);
      }
    }
    return slot;
  }

  async function closePortableManagementSlot(slot, errors) {
    if (!slot || slot.closed) return;
    slot.closing = true;
    slot.stopping = true;
    const revokeFn = getRustFfiMethod(slot.handle, "revoke_authorization");
    try {
      revokeFn?.();
    } catch {
      // Ignore revoke errors during teardown
    }
    for (const [, stream] of Array.from(portableUpdateStreams.entries())) {
      try {
        await stream?.cancel?.();
      } catch {
        // Ignore stream cancel error
      }
    }
    portableUpdateStreams.clear();
    if (portableUpdatePumps.length > 0) {
      const pumps = portableUpdatePumps.splice(0, portableUpdatePumps.length);
      await Promise.allSettled(pumps);
    }
    await drainInFlightManagementTasks(errors);
    slot.closed = true;
    try {
      if (typeof slot.handle.close === "function") {
        const report = await slot.handle.close();
        if (report && report.clean === false && Array.isArray(report.errors)) {
          for (const msg of report.errors) {
            errors.push(`portableManagement(${slot.handleId}): ${msg}`);
          }
        }
      }
    } catch (error) {
      errors.push(`portableManagement(${slot.handleId}).close(): ${error?.message ?? String(error)}`);
    } finally {
      releaseTrackedHandle(slot.handle);
    }
  }

  function startSessionPumps(slot) {
    const { domain, handleId, handle } = slot;

    if (domain === "view" && typeof handle.rowUpdates === "function") {
      slot.usesRowStream = true;
      const reader = slot.rowReader ?? new RowFrameReader(domain, () => handle.snapshot());
      slot.rowReader = reader;
      const rowStream = handle.rowUpdates();
      slot.statesStream = rowStream;
      slot.statesPump = (async () => {
        try {
          for await (const frame of rowStream) {
            if (slot.stopping || slot.closing) break;
            const update = reader.read(frame);
            if (!update || !isSlotEnvelopeCurrent(slot, domain, handleId, update.envelope)) continue;
            enqueueSnapshot(domain, handleId, update.envelope, {
              slot,
              headerJson: update.headerJson,
              rowPatch: update.patch,
            });
          }
        } catch (error) {
          if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
            emitHostError(error, { domain, handleId, phase: "rowUpdatesStream" });
          }
        }
      })();
    } else if (typeof handle.states === "function") {
      const statesStream = handle.states();
      slot.statesStream = statesStream;
      slot.statesPump = (async () => {
        try {
          for await (const envelope of statesStream) {
            if (slot.stopping) break;
            if (slot.closing) {
              if (domain === "mediaStage") triggerMediaStageWorkDrain(slot);
              else if (domain === "thumbnails") triggerThumbnailWorkDrain(slot, { closing: true });
              else if (domain === "workspace") triggerWorkspaceWorkDrain(slot, { closing: true });
              continue;
            }
            if (!isSlotEnvelopeCurrent(slot, domain, handleId, envelope)) continue;
            const mediaStream =
              domain === "mediaStage" ? syncMediaStageProtocolBinding(slot, envelope) : undefined;
            const thumbnailUrls =
              domain === "thumbnails" ? currentThumbnailUrlsSnapshot() : undefined;
            enqueueSnapshot(domain, handleId, envelope, { slot, mediaStream, thumbnailUrls });
            if (domain === "mediaStage") triggerMediaStageWorkDrain(slot);
            else if (domain === "thumbnails") triggerThumbnailWorkDrain(slot);
            else if (domain === "workspace") triggerWorkspaceWorkDrain(slot);
          }
        } catch (error) {
          if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
            emitHostError(error, { domain, handleId, phase: "statesStream" });
          }
        }
      })();
    }

    if (typeof handle.facts === "function") {
      const factsStream = handle.facts();
      slot.factsStream = factsStream;
      slot.factsPump = (async () => {
        try {
          for await (const fact of factsStream) {
            if (slot.stopping) break;
            if (domain === "mediaStage") {
              triggerMediaStageWorkDrain(slot);
            } else if (domain === "thumbnails") {
              handleThumbnailCancelFact(fact);
              triggerThumbnailWorkDrain(slot, { closing: Boolean(slot.closing) });
            } else if (domain === "workspace") {
              triggerWorkspaceWorkDrain(slot, { closing: Boolean(slot.closing) });
            }
          }
        } catch (error) {
          if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
            emitHostError(error, { domain, handleId, phase: "factsStream" });
          }
        }
      })();
    }
  }

  function createSessionSlot(domain, handleId, handle, { isCoordinatorFacade = false } = {}) {
    if (!isCoordinatorFacade) {
      trackHandle(handle);
    }
    return {
      sessionInstanceId: nextSessionInstanceId++,
      domain,
      handleId,
      handle,
      isCoordinatorFacade,
      usesRowStream: false,
      rowReader: null,
      lastAcceptedRevision: -1,
      stopping: false,
      closing: false,
      closed: false,
      boundMedia: null,
      handledWorkTaskIds: new Set(),
      workConsumerStopped: false,
      mediaWorkDraining: false,
      mediaWorkQueued: false,
      mediaWorkDrainPromise: Promise.resolve(),
      thumbWorkDrainPromise: Promise.resolve(),
      workspaceWorkDraining: false,
      workspaceWorkQueued: false,
      workspaceWorkDrainPromise: Promise.resolve(),
      editorQueue: Promise.resolve(),
      statesStream: null,
      factsStream: null,
      statesPump: Promise.resolve(),
      factsPump: Promise.resolve(),
    };
  }

  function activateSessionSlot(slot) {
    const { domain, handleId, handle } = slot;
    if (typeof handle.snapshot === "function") {
      const initial = handle.snapshot();
      if (domain === "view" && typeof handle.rowUpdates === "function") {
        const reader = new RowFrameReader(domain, () => handle.snapshot());
        try {
          reader.seed(initial);
        } catch {
          // Allow first stream reset to establish base cleanly.
        }
        slot.rowReader = reader;
      }
      const mediaStream =
        domain === "mediaStage" ? syncMediaStageProtocolBinding(slot, initial) : undefined;
      const thumbnailUrls =
        domain === "thumbnails" ? currentThumbnailUrlsSnapshot() : undefined;
      enqueueSnapshot(domain, handleId, initial, { slot, mediaStream, thumbnailUrls });
    }

    startSessionPumps(slot);

    if (domain === "mediaStage") triggerMediaStageWorkDrain(slot);
    else if (domain === "thumbnails") triggerThumbnailWorkDrain(slot);
    else if (domain === "workspace") triggerWorkspaceWorkDrain(slot);
    return slot;
  }

  async function closeSessionSlot(slot, errors) {
    if (!slot || slot.closed) return;

    if (slot.isCoordinatorFacade) {
      slot.closed = true;
      slot.stopping = true;
      slot.workConsumerStopped = true;
      if (slot.domain === "mediaStage") {
        slot.boundMedia = null;
        await mediaProtocol.unregisterPane(slot.handleId).catch(() => {});
      }
      await Promise.allSettled([
        slot.mediaWorkDrainPromise,
        slot.thumbWorkDrainPromise,
        slot.workspaceWorkDrainPromise,
      ]);
      await Promise.allSettled([
        Promise.resolve().then(() => slot.statesStream?.cancel?.()),
        Promise.resolve().then(() => slot.factsStream?.cancel?.()),
      ]);
      await Promise.allSettled([slot.statesPump, slot.factsPump]);
      return;
    }

    if (
      slot.domain === "mediaStage" ||
      slot.domain === "thumbnails" ||
      slot.domain === "workspace"
    ) {
      slot.closing = true;
      if (slot.domain === "mediaStage") {
        slot.boundMedia = null;
        await mediaProtocol.unregisterPane(slot.handleId).catch((err) => {
          errors.push(
            `mediaProtocol.unregisterPane(${slot.handleId}): ${err?.message ?? String(err)}`,
          );
        });
      }

      const kickCloseDrain = () => {
        if (slot.domain === "mediaStage") triggerMediaStageWorkDrain(slot);
        else if (slot.domain === "thumbnails") triggerThumbnailWorkDrain(slot, { closing: true });
        else if (slot.domain === "workspace") triggerWorkspaceWorkDrain(slot, { closing: true });
      };

      try {
        if (typeof slot.handle.close === "function") {
          const closeOp = slot.handle.close();
          kickCloseDrain();
          const report = await closeOp;
          if (report && report.clean === false && Array.isArray(report.errors)) {
            for (const msg of report.errors) {
              errors.push(`${slot.domain}(${slot.handleId}): ${msg}`);
            }
          }
        }
      } catch (error) {
        errors.push(`${slot.domain}(${slot.handleId}).close(): ${error?.message ?? String(error)}`);
      } finally {
        slot.closed = true;
        slot.stopping = true;
        slot.workConsumerStopped = true;
        await Promise.allSettled([
          slot.mediaWorkDrainPromise,
          slot.thumbWorkDrainPromise,
          slot.workspaceWorkDrainPromise,
        ]);
        await Promise.allSettled([
          Promise.resolve().then(() => slot.statesStream?.cancel?.()),
          Promise.resolve().then(() => slot.factsStream?.cancel?.()),
        ]);
        await Promise.allSettled([slot.statesPump, slot.factsPump]);
        releaseTrackedHandle(slot.handle);
      }
      return;
    }

    if (slot.domain === "viewEditor") {
      await serializeViewEditorOp(slot, async () => {
        await syncViewEditorSaveAsLedger();
      });
    }

    slot.closed = true;
    slot.stopping = true;

    const cancelOps = [];
    if (slot.statesStream && typeof slot.statesStream.cancel === "function") {
      cancelOps.push(Promise.resolve().then(() => slot.statesStream.cancel()));
    }
    if (slot.factsStream && typeof slot.factsStream.cancel === "function") {
      cancelOps.push(Promise.resolve().then(() => slot.factsStream.cancel()));
    }
    await Promise.allSettled(cancelOps);
    await Promise.allSettled([slot.statesPump, slot.factsPump]);

    try {
      if (typeof slot.handle.close === "function") {
        const report = await slot.handle.close();
        if (report && report.clean === false && Array.isArray(report.errors)) {
          for (const msg of report.errors) {
            errors.push(`${slot.domain}(${slot.handleId}): ${msg}`);
          }
        }
      }
    } catch (error) {
      errors.push(`${slot.domain}(${slot.handleId}).close(): ${error?.message ?? String(error)}`);
    } finally {
      releaseTrackedHandle(slot.handle);
    }
  }

  async function drainInFlightThumbnailTasks() {
    const running = Array.from(inFlightThumbnailTasks.values());
    if (running.length === 0) return;
    for (const task of running) {
      if (!task.abortController.signal.aborted) {
        task.abortController.abort("host_closing");
      }
    }
    await Promise.allSettled(running.map((t) => t.promise));
  }

  async function drainInFlightManagementTasks(errors) {
    // P1-8: Await ALL in-flight takePendingWorkJson() claims FIRST so nothing can spawn after!
    if (inFlightClaims.size > 0) {
      await Promise.allSettled(Array.from(inFlightClaims));
    }

    const running = Array.from(inFlightManagementTasks.values());
    if (running.length === 0) return 0;

    for (const task of running) {
      if (!task.abortController.signal.aborted) {
        task.abortController.abort("host_closing");
      }
    }

    let timeoutHandle = null;
    const timeoutPromise = new Promise((resolve) => {
      timeoutHandle = setTimeout(() => resolve("timeout"), managementDrainTimeoutMs);
    });
    const allDone = Promise.allSettled(running.map((task) => task.donePromise)).then(
      () => "settled",
    );
    const outcome = await Promise.race([allDone, timeoutPromise]);
    if (timeoutHandle !== null) clearTimeout(timeoutHandle);

    if (outcome === "timeout" && inFlightManagementTasks.size > 0) {
      const remaining = inFlightManagementTasks.size;
      errors.push(`${remaining} management task(s) did not settle before shutdown timeout`);
      return remaining;
    }
    return inFlightManagementTasks.size;
  }

  async function closeTrackedLibrary(label, lib, errors, libraryReports = null) {
    if (!lib) return;
    try {
      if (typeof lib.close === "function") {
        const checked = validateLibraryCloseReport(label, await lib.close(), errors);
        if (libraryReports) libraryReports[label] = checked.report;
      }
    } catch (error) {
      errors.push(`${label}.close(): ${error?.message ?? String(error)}`);
    } finally {
      releaseTrackedHandle(lib);
    }
  }

  async function rollbackOpenHandle(map, key, slot, handle) {
    if (slot) {
      map.delete(key);
      await closeSessionSlot(slot, []);
      return;
    }
    try {
      await handle?.close?.();
    } catch {
      // Preserve original open error.
    } finally {
      safeReleaseUntracked(handle);
    }
  }

  // ---------------------------------------------------------------------------
  // Single-Owner `TroveUiCoordinatorHandle` Facades & Pane Stream Sync (P0-1)
  // ---------------------------------------------------------------------------

  function createCoordinatorSingletonFacade(coord, domain) {
    let rev = 1n;
    const nextRev = () => ++rev;
    if (domain === "workspace") {
      const snapFn = getRustFfiMethod(coord, "workspace_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "workspace_states_json");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_workspace_json");
      const computeFn = getRustFfiMethod(coord, "compute_layout_json");
      const readJson = () => snapFn?.() ?? "{}";
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        states: () => wrapCoordinatorJsonStream(statesFn?.(), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
        ...(computeFn ? { computeLayoutJson: (...args) => computeFn(...args) } : {}),
      };
    }
    if (domain === "connection") {
      const snapFn = getRustFfiMethod(coord, "connection_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "connection_states_json");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_connection_json");
      const readJson = () => snapFn?.() ?? "{}";
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        states: () => wrapCoordinatorJsonStream(statesFn?.(), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
      };
    }
    if (domain === "actionCenter") {
      const snapFn = getRustFfiMethod(coord, "action_center_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "action_center_states_json");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_action_json");
      const readJson = () => snapFn?.() ?? '{"commands":{},"active_by_entity":{},"unresolved_count":0,"closed":false}';
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        states: () => wrapCoordinatorJsonStream(statesFn?.(), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
      };
    }
    if (domain === "thumbnails") {
      const snapFn = getRustFfiMethod(coord, "thumbnails_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "thumbnails_states_json");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_thumbnails_json");
      const pendingFn = getRustFfiMethod(coord, "thumbnails_pending_work_json");
      const completeFn = getRustFfiMethod(coord, "complete_thumbnail_work_json");
      const ackBatchFn = getRustFfiMethod(coord, "acknowledge_thumbnail_batch");
      if (!snapFn && !pendingFn && !completeFn) return null;
      const readJson = () => snapFn?.() ?? '{"ready_leases":[],"pending_work":[]}';
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        states: () => wrapCoordinatorJsonStream(statesFn?.(), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
        pendingWorkJson: () => pendingFn?.() ?? "[]",
        async completeWorkJson(taskRef, replyJson) {
          const ref =
            typeof taskRef === "bigint"
              ? { sessionId: "", generation: 0n, taskId: taskRef }
              : taskRef;
          const json = completeFn ? await completeFn(ref, replyJson) : readJson();
          const env = { revision: nextRev(), generation: extractJsonGeneration(json), json };
          return { disposition: "Accepted", state: { snapshot: env, unacknowledged: [] } };
        },
        acknowledgeWork(taskRef) {
          if (!ackBatchFn) return true;
          return Number(ackBatchFn([taskRef]) ?? 0) > 0;
        },
        acknowledgeWorkBatch(tasks) {
          return ackBatchFn ? Number(ackBatchFn(tasks) ?? 0) : 0;
        },
      };
    }
    return null;
  }

  function createCoordinatorPaneFacade(coord, domain, paneId) {
    let rev = 1n;
    const nextRev = () => ++rev;
    if (domain === "view") {
      const snapFn = getRustFfiMethod(coord, "view_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "view_states_json");
      const rowUpdatesFn = getRustFfiMethod(coord, "view_row_updates");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_view_json");
      const readJson = () => snapFn?.(paneId) ?? "{}";
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        ...(rowUpdatesFn ? { rowUpdates: () => rowUpdatesFn(paneId) } : {}),
        states: () => wrapCoordinatorJsonStream(statesFn?.(paneId), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(paneId, intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
      };
    }
    if (domain === "mediaStage") {
      const snapFn = getRustFfiMethod(coord, "media_stage_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "media_stage_states_json");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_media_stage_json");
      const activeMediaFn = getRustFfiMethod(coord, "active_media_for_pane");
      const pendingFn = getRustFfiMethod(coord, "media_stage_pending_work_json");
      const completeFn = getRustFfiMethod(coord, "complete_media_stage_work_json");
      const ackFn = getRustFfiMethod(coord, "acknowledge_media_stage_work");
      const readJson = () => snapFn?.(paneId) ?? "{}";
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        states: () => wrapCoordinatorJsonStream(statesFn?.(paneId), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(paneId, intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
        activeMedia: () => activeMediaFn?.(paneId) ?? null,
        pendingWorkJson: () => pendingFn?.(paneId) ?? "[]",
        async completeWorkJson(taskRef, replyJson) {
          const ref =
            typeof taskRef === "bigint"
              ? { sessionId: "", generation: 0n, taskId: taskRef }
              : taskRef;
          const json = completeFn ? await completeFn(paneId, ref, replyJson) : readJson();
          const env = { revision: nextRev(), generation: extractJsonGeneration(json), json };
          return { disposition: "Accepted", state: { snapshot: env, unacknowledged: [] } };
        },
        acknowledgeWork(taskRef) {
          return ackFn ? Boolean(ackFn(paneId, taskRef)) : true;
        },
      };
    }
    if (domain === "inspector") {
      const snapFn = getRustFfiMethod(coord, "inspector_snapshot_json");
      const statesFn = getRustFfiMethod(coord, "inspector_states_json");
      const dispatchFn = getRustFfiMethod(coord, "dispatch_inspector_json");
      const readJson = () => snapFn?.(paneId) ?? "{}";
      return {
        snapshot: () => {
          const json = readJson();
          return { revision: rev, generation: extractJsonGeneration(json), json };
        },
        states: () => wrapCoordinatorJsonStream(statesFn?.(paneId), nextRev),
        async dispatchJson(intentJson) {
          const json = dispatchFn ? await dispatchFn(paneId, intentJson) : readJson();
          return { revision: nextRev(), generation: extractJsonGeneration(json), json };
        },
      };
    }
    return null;
  }

  function refreshCoordinatorPaneMappings(ws) {
    coordViewPaneBySessionId.clear();
    coordViewSessionByPaneId.clear();
    if (!ws || typeof ws !== "object" || !ws.tabs || typeof ws.tabs !== "object") return;
    for (const tab of Object.values(ws.tabs)) {
      for (const pane of collectWorkspacePanes(tab?.root)) {
        if (pane.kind?.kind === "view") {
          const sid = pane.kind.session_id || pane.pane_id;
          coordViewPaneBySessionId.set(sid, pane.pane_id);
          coordViewSessionByPaneId.set(pane.pane_id, sid);
        }
      }
    }
  }

  function resolveCoordinatorViewSlot(handleId) {
    const direct = views.get(handleId);
    if (direct) return direct;
    const mappedSid = coordViewSessionByPaneId.get(handleId);
    if (mappedSid && views.has(mappedSid)) return views.get(mappedSid);
    return null;
  }

  function syncCoordinatorPanes() {
    const run = coordReconcileQueue.then(async () => {
      const coord = coordinatorHandle;
      if (!isHostOpen() || !coord) return null;
      const reconcileFn = getRustFfiMethod(coord, "reconcile_panes_json");
      if (!reconcileFn) return null;
      const summary = safeJsonParse(await reconcileFn());
      if (!isHostOpen() || coordinatorHandle !== coord || !summary) return summary;

      if (Array.isArray(summary.retirement_errors) && summary.retirement_errors.length > 0) {
        emitHostError(
          makeHostError("PANE_RETIREMENT_ERROR", summary.retirement_errors.join("; ")),
          { phase: "reconcilePanes" },
        );
      }

      // Retire closed coordinator panes cleanly BEFORE refreshing mappings (ws snapshot
      // already removed retired panes, so old `coordViewSessionByPaneId` is needed here!).
      for (const paneId of summary.retired_view_panes ?? []) {
        const sid = coordViewSessionByPaneId.get(paneId) ?? paneId;
        const slot = views.get(sid) ?? views.get(paneId);
        if (slot) {
          views.delete(slot.handleId);
          await closeSessionSlot(slot, []);
          const key = snapshotKey("view", slot.handleId);
          latestSnapshots.delete(key);
          lastSignatureByKey.delete(key);
          pendingUpdates.delete(key);
        }
      }
      for (const paneId of summary.retired_media_panes ?? []) {
        const slot = mediaStages.get(paneId);
        if (slot) {
          mediaStages.delete(paneId);
          await closeSessionSlot(slot, []);
          const key = snapshotKey("mediaStage", paneId);
          latestSnapshots.delete(key);
          lastSignatureByKey.delete(key);
          pendingUpdates.delete(key);
        }
      }
      for (const paneId of summary.retired_inspector_panes ?? []) {
        const slot = inspectors.get(paneId);
        if (slot) {
          inspectors.delete(paneId);
          await closeSessionSlot(slot, []);
          const key = snapshotKey("inspector", paneId);
          latestSnapshots.delete(key);
          lastSignatureByKey.delete(key);
          pendingUpdates.delete(key);
        }
      }

      const wsSnapFn = getRustFfiMethod(coord, "workspace_snapshot_json");
      const wsJson = wsSnapFn?.() ?? latestSnapshots.get(snapshotKey("workspace", DEFAULT_SINGLETON_HANDLE_ID))?.payloadJson;
      const wsParsed = safeJsonParse(wsJson);
      if (wsParsed) refreshCoordinatorPaneMappings(wsParsed);

      const activeViewPanes = new Set(summary.spawned_view_panes ?? []);
      const activeMediaPanes = new Set(summary.spawned_media_panes ?? []);
      const activeInspectorPanes = new Set(summary.spawned_inspector_panes ?? []);
      const coordSnapFn = getRustFfiMethod(coord, "snapshot_json");
      if (coordSnapFn) {
        const topo = safeJsonParse(coordSnapFn());
        for (const pid of topo?.active_view_pane_ids ?? []) activeViewPanes.add(pid);
        for (const pid of topo?.active_media_pane_ids ?? []) activeMediaPanes.add(pid);
        for (const pid of topo?.active_inspector_pane_ids ?? []) activeInspectorPanes.add(pid);
      }

      const hasViewSnap = Boolean(getRustFfiMethod(coord, "view_snapshot_json"));
      if (hasViewSnap) {
        for (const paneId of activeViewPanes) {
          let sid = coordViewSessionByPaneId.get(paneId) ?? paneId;
          const rawSnap = getRustFfiMethod(coord, "view_snapshot_json")(paneId);
          const parsedView = safeJsonParse(rawSnap);
          if (typeof parsedView?.session_id === "string" && parsedView.session_id.length > 0) {
            sid = parsedView.session_id;
            coordViewSessionByPaneId.set(paneId, sid);
            coordViewPaneBySessionId.set(sid, paneId);
          }
          if (!views.has(sid)) {
            const facade = createCoordinatorPaneFacade(coord, "view", paneId);
            const slot = createSessionSlot("view", sid, facade, { isCoordinatorFacade: true });
            views.set(sid, slot);
            activateSessionSlot(slot);
            if (parsedView?.phase?.phase === "idle") {
              try {
                const env = await facade.dispatchJson(
                  JSON.stringify({ kind: "request_page", direction: { direction: "initial" } }),
                );
                if (isHostOpen() && !slot.closed && isSlotEnvelopeCurrent(slot, "view", sid, env)) {
                  enqueueSnapshot("view", sid, env, { slot });
                }
              } catch {}
            }
          }
        }
      }

      const hasMediaSnap = Boolean(getRustFfiMethod(coord, "media_stage_snapshot_json"));
      if (hasMediaSnap) {
        for (const paneId of activeMediaPanes) {
          if (!mediaStages.has(paneId)) {
            const facade = createCoordinatorPaneFacade(coord, "mediaStage", paneId);
            const slot = createSessionSlot("mediaStage", paneId, facade, { isCoordinatorFacade: true });
            mediaStages.set(paneId, slot);
            activateSessionSlot(slot);
          }
        }
      }

      const hasInspSnap = Boolean(getRustFfiMethod(coord, "inspector_snapshot_json"));
      if (hasInspSnap) {
        for (const paneId of activeInspectorPanes) {
          if (!inspectors.has(paneId)) {
            const facade = createCoordinatorPaneFacade(coord, "inspector", paneId);
            const slot = createSessionSlot("inspector", paneId, facade, { isCoordinatorFacade: true });
            inspectors.set(paneId, slot);
            activateSessionSlot(slot);
          }
        }
      }

      return summary;
    });
    coordReconcileQueue = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  async function teardownConnection({ flushBeforeTeardown = true, finalClose = false } = {}) {
    lifecycleState = "closing";
    const errors = [];
    const libraryReports = {};

    if (flushBeforeTeardown) {
      flushSnapshots();
    }
    clearFlushTimer();

    // 1. Revoke media protocol FIRST to unblock in-flight Rust readAt() tasks (MediaStage DrainingReads).
    try {
      await mediaProtocol.revokeAll();
    } catch (error) {
      errors.push(`mediaProtocol.revokeAll(): ${error?.message ?? String(error)}`);
    }

    // 1b. Mark unresolved ordinary commands unknown in Rust TroveUiCommandJournal before teardown.
    if (commandJournalHandle && currentConnectionMeta?.workspaceId) {
      const markUnknown = getRustFfiMethod(commandJournalHandle, "mark_all_ordinary_unknown_json");
      try {
        markUnknown?.(currentConnectionMeta.workspaceId);
      } catch {
        // Best-effort unknown marking during shutdown
      }
    }

    // 1c. Seal unified portable management BEFORE awaiting in-flight claims (P1-8 & Review #13).
    if (portableManagementSlot && !portableManagementSlot.closed) {
      portableManagementSlot.closing = true;
      portableManagementSlot.stopping = true;
      try {
        getRustFfiMethod(portableManagementSlot.handle, "revoke_authorization")?.();
      } catch {
        // Ignore revoke error during teardown
      }
    }

    // 2. Abort & drain thumbnail decodes, in-flight portable management claims (P0 #13, P1-8), and tasks.
    await drainInFlightThumbnailTasks();
    const unsettledTasks = await drainInFlightManagementTasks(errors);

    // 3. Close standalone multi-pane child sessions first (MediaStage keeps work consumer alive during close!).
    if (!coordinatorHandle) {
      for (const [paneId, slot] of Array.from(views.entries())) {
        views.delete(paneId);
        await closeSessionSlot(slot, errors);
      }
      for (const [paneId, slot] of Array.from(mediaStages.entries())) {
        mediaStages.delete(paneId);
        await closeSessionSlot(slot, errors);
      }
      for (const [paneId, slot] of Array.from(inspectors.entries())) {
        inspectors.delete(paneId);
        await closeSessionSlot(slot, errors);
      }
    }

    // 4. Close unified Rust TroveUiPortableManagement via R2 CloseBarrier.
    if (portableManagementSlot) {
      const mgmt = portableManagementSlot;
      portableManagementSlot = null;
      await closePortableManagementSlot(mgmt, errors);
    }

    // 4b. Close unified Rust TroveUiCoordinatorHandle via R2 CloseBarrier while keeping
    //     coordinator media-stage & thumbnail close-drain consumers alive!
    if (coordinatorHandle) {
      const coord = coordinatorHandle;
      if (observer) {
        try {
          await observer.beforeCoordinatorClose();
        } catch (error) {
          errors.push(`Coordinator export: ${error?.message ?? String(error)}`);
        }
      }
      coordinatorHandle = null;
      for (const slot of mediaStages.values()) slot.closing = true;
      const thumbSlot = singletons.get("thumbnails");
      if (thumbSlot?.isCoordinatorFacade) thumbSlot.closing = true;

      try {
        if (typeof coord.close === "function") {
          const closeOp = coord.close();
          for (const slot of mediaStages.values()) triggerMediaStageWorkDrain(slot);
          if (thumbSlot?.isCoordinatorFacade) triggerThumbnailWorkDrain(thumbSlot, { closing: true });
          const report = await closeOp;
          observer?.onUiClose("coordinator", report);
          if (report && report.clean === false && Array.isArray(report.errors)) {
            for (const msg of report.errors) {
              errors.push(`coordinator: ${msg}`);
            }
          }
        }
      } catch (error) {
        errors.push(`coordinator.close(): ${error?.message ?? String(error)}`);
      } finally {
        if (coordThumbPendingStream) {
          try {
            await coordThumbPendingStream.cancel?.();
          } catch {}
          coordThumbPendingStream = null;
        }
        await coordThumbPendingPump.catch(() => {});
        coordThumbPendingPump = Promise.resolve();
        for (const [paneId, slot] of Array.from(views.entries())) {
          views.delete(paneId);
          await closeSessionSlot(slot, errors);
        }
        for (const [paneId, slot] of Array.from(mediaStages.entries())) {
          mediaStages.delete(paneId);
          await closeSessionSlot(slot, errors);
        }
        for (const [paneId, slot] of Array.from(inspectors.entries())) {
          inspectors.delete(paneId);
          await closeSessionSlot(slot, errors);
        }
        for (const [domain, slot] of Array.from(singletons.entries())) {
          if (slot.isCoordinatorFacade) {
            singletons.delete(domain);
            await closeSessionSlot(slot, errors);
          }
        }
        coordViewPaneBySessionId.clear();
        coordViewSessionByPaneId.clear();
        releaseTrackedHandle(coord);
      }
    }

    if (commandJournalHandle) {
      const journal = commandJournalHandle;
      commandJournalHandle = null;
      releaseTrackedHandle(journal);
    }
    storagePort = null;

    // 5. Close singleton sessions in deterministic order.
    const singletonCloseOrder = [
      "subscriptions",
      "routes",
      "activity",
      "thumbnails",
      "connection",
      "viewEditor",
      "actionCenter",
      "inspector",
      "workspace",
    ];
    for (const domain of singletonCloseOrder) {
      const slot = singletons.get(domain);
      if (!slot) continue;
      singletons.delete(domain);
      await closeSessionSlot(slot, errors);
    }
    for (const [domain, slot] of Array.from(singletons.entries())) {
      singletons.delete(domain);
      await closeSessionSlot(slot, errors);
    }

    // 6. Close TroveUiApp and release reference.
    if (uiApp) {
      const appToClose = uiApp;
      uiApp = null;
      try {
        if (typeof appToClose.close === "function") {
          const report = await appToClose.close();
          observer?.onUiClose("app", report);
          if (report && report.clean === false && Array.isArray(report.errors)) {
            for (const msg of report.errors) {
              errors.push(`TroveUiApp: ${msg}`);
            }
          }
        }
      } catch (error) {
        errors.push(`TroveUiApp.close(): ${error?.message ?? String(error)}`);
      } finally {
        releaseTrackedHandle(appToClose);
      }
    }

    // 7. Close auxiliary & primary TroveLibrary instances and validate EVERY LibraryCloseReport (P1-9).
    const libsToClose = [
      ["remoteSyncLibrary", remoteSyncLibrary],
      ["pairedManagementLibrary", pairedManagementLibrary],
      ["primaryLibrary", primaryLibrary],
    ];
    remoteSyncLibrary = null;
    pairedManagementLibrary = null;
    primaryLibrary = null;
    for (const [label, lib] of libsToClose) {
      await closeTrackedLibrary(label, lib, errors, libraryReports);
    }

    pendingSaveAsLedger = null;
    saveAsLedgerRestoreFailed = false;
    portableManagementUnbacked = false;
    currentConnectionMeta = null;
    currentCapabilities = null;
    managementDrainState.clear();
    handledThumbnailTaskIds.clear();
    thumbnailUrlsByKey.clear();
    latestSnapshots.clear();
    lastSignatureByKey.clear();
    pendingUpdates.clear();

    lifecycleState = finalClose ? "closed" : "idle";

    return {
      clean: errors.length === 0 && unsettledTasks === 0 && trackedHandles.size === 0,
      unsettledTasks,
      releasedHandles: releasedHandlesCount,
      leakedHandles: trackedHandles.size,
      libraryReports,
      errors,
    };
  }

  function assertOpenAndConnected() {
    if (lifecycleState === "closing" || lifecycleState === "closed") {
      throw makeHostError("HOST_CLOSED", "Electron Rust host is closing or closed");
    }
    if (lifecycleState !== "open" || !uiApp) {
      throw makeHostError("NOT_CONNECTED", "No Trove library is currently connected");
    }
  }

  async function openLibraryForConfig(config) {
    const primaryCacheDir = await ensureIsolatedCacheDir({
      rootDir: cacheRoot,
      role: CACHE_ROLES.PRIMARY,
    });
    const ffiLocation = formatLocationForFfi(api, config.location);

    let library;
    if (config.mode === "daemon") {
      library = await api.TroveLibrary.connectDaemon(
        config.platformSock,
        config.managementSock,
        config.workspaceId,
        config.fileGrantToken,
        primaryCacheDir,
        ffiLocation,
      );
    } else if (config.mode === "openExisting") {
      library = await api.TroveLibrary.openExisting(config.root, config.workspaceId, ffiLocation);
    } else {
      library = await api.TroveLibrary.initializeLocal(config.root, config.workspaceId);
    }
    trackHandle(library);
    return { library, primaryCacheDir };
  }

  function connect(rawConfig) {
    return serializeLifecycle(async () => {
      if (lifecycleState === "closing" || lifecycleState === "closed") {
        throw makeHostError("HOST_CLOSED", "Cannot connect after host close");
      }
      // P0-1 & P0-2: validateConnectRequest strictly rejects renderer permission overrides & host file paths.
      const config = validateConnectRequest(rawConfig);
      observer?.beforeConnect(config);
      if (lifecycleState === "open") {
        await teardownConnection({ flushBeforeTeardown: false, finalClose: false });
      }
      lifecycleState = "connecting";
      connectionInstanceId += 1;

      try {
        const { library, primaryCacheDir } = await openLibraryForConfig(config);
        primaryLibrary = library;

        const libraryKey = `${config.mode}:${config.workspaceId}:${config.nodeId}:${
          config.mode === "daemon" ? config.platformSock : config.root
        }`;
        // P0-2: Derive ALL persistence paths strictly in trusted Main Process under cacheRoot!
        const persistencePaths = resolveLibraryPersistencePaths({
          rootDir: cacheRoot,
          libraryKey,
        });
        await fs.mkdir(persistencePaths.stateDir, { recursive: true, mode: 0o700 });

        uiApp = trackHandle(
          api.TroveUiApp.fromLibrary(library, config.nodeId, persistencePaths.commandStorePath),
        );

        // P0-1 STRICT ORDERING: enforce Main-Process hostPolicy ceilings on Rust
        // BEFORE restoring PendingSaveAsLedger or opening ANY session!
        if (hostPolicy.readOnlyCeiling && typeof uiApp.setReadOnlyCeiling === "function") {
          await uiApp.setReadOnlyCeiling(true);
        }
        if (
          hostPolicy.canWriteViews !== null &&
          typeof uiApp.setWriteAuthorization === "function"
        ) {
          await uiApp.setWriteAuthorization(
            hostPolicy.readOnlyCeiling ? false : hostPolicy.canWriteViews,
          );
        }
        if (
          (hostPolicy.localManagement !== null || hostPolicy.remoteManagement !== null) &&
          typeof uiApp.setManagementAuthorization === "function"
        ) {
          await uiApp.setManagementAuthorization(
            Boolean(hostPolicy.localManagement),
            Boolean(hostPolicy.remoteManagement),
            hostPolicy.managementNodeId,
          );
        }

        let targetStatusJson = "{}";
        if (typeof uiApp.targetStatusJson === "function") {
          targetStatusJson = uiApp.targetStatusJson();
        }
        publishAppSnapshot(targetStatusJson);

        // P1-5: Restore canonical verbatim Rust PendingSaveAsLedger; fail closed on mismatch/corruption!
        pendingSaveAsLedger = createPendingSaveAsLedger({
          rootDir: cacheRoot,
          libraryKey,
          clock,
        });
        saveAsLedgerRestoreFailed = false;
        const ledgerState = await pendingSaveAsLedger.readCanonical({ quarantineOnCorrupt: true });
        if (!ledgerState.ok) {
          saveAsLedgerRestoreFailed = true;
          emitHostError(
            makeHostError(
              "LEDGER_RESTORE_FAILED",
              "Corrupt pending Save-As ledger was quarantined; reconciliation blocked until cleared.",
            ),
            { phase: "restorePendingSaveAsLedger" },
          );
        } else if (
          ledgerState.exists &&
          ledgerState.rawJson &&
          typeof uiApp.restorePendingSaveAsLedgerJson === "function"
        ) {
          try {
            uiApp.restorePendingSaveAsLedgerJson(ledgerState.rawJson);
          } catch (restoreError) {
            // Fail closed: preserve foreign/corrupt ledger file untouched and refuse to overwrite!
            saveAsLedgerRestoreFailed = true;
            emitHostError(
              makeHostError(
                "LEDGER_RESTORE_FAILED",
                "Pending Save-As ledger identity or schema rejected by Rust; file preserved without overwrite.",
              ),
              { phase: "restorePendingSaveAsLedger" },
            );
            void restoreError;
          }
        }

        // P0-5: Wire ONE authoritative atomic file-backed `UiStoragePort` into `TroveUiApp`
        // BEFORE opening `TroveUiCommandJournal`, `Coordinator`, or `ActionCenter` so all
        // three share the exact same persisted store across restarts!
        storagePort = createAtomicFileUiStoragePort({ rootDir: cacheRoot, libraryKey });
        const attachPortFn = getRustFfiMethod(uiApp, "attach_storage_port");
        if (attachPortFn) {
          attachPortFn(storagePort);
        }
        const openJournalNative = getRustFfiMethod(uiApp, "open_command_journal");
        const openJournalWithPort = getRustFfiMethod(uiApp, "open_command_journal_with_port");
        // The Rust writer can hold its journal lock while waiting for a JS storage
        // callback. A synchronous JS snapshot must use a separate handle over the
        // same CAS port, so it cannot block the callback on the main thread.
        if (openJournalWithPort) {
          commandJournalHandle = trackHandle(openJournalWithPort(storagePort));
        } else if (openJournalNative) {
          commandJournalHandle = trackHandle(openJournalNative(persistencePaths.journalDir));
        }

        // P0-3: When legacy canonical ledger file is absent, restore pending Save-As entries
        // from Rust `TroveUiCommandJournal.load_save_as_ledger_json`!
        if (
          !saveAsLedgerRestoreFailed &&
          !ledgerState.exists &&
          commandJournalHandle &&
          typeof uiApp.saveAsLibraryIdentity === "function" &&
          typeof uiApp.restorePendingSaveAsLedgerJson === "function"
        ) {
          const loadSaveAsFn = getRustFfiMethod(commandJournalHandle, "load_save_as_ledger_json");
          const identity = uiApp.saveAsLibraryIdentity();
          if (loadSaveAsFn && identity) {
            try {
              const journalEntries = parseSaveAsLedgerEntries(loadSaveAsFn(identity)).filter(
                (e) => e.key.workspace_id === config.workspaceId,
              );
              if (journalEntries.length > 0) {
                uiApp.restorePendingSaveAsLedgerJson(
                  JSON.stringify({
                    version: 1,
                    revision: 0,
                    library_identity: identity,
                    workspace_id: config.workspaceId,
                    entries: journalEntries.map((e) => ({ key: e.key, command: e.command, seq: 0 })),
                  }),
                );
              }
            } catch {
              saveAsLedgerRestoreFailed = true;
              emitHostError(
                makeHostError(
                  "LEDGER_RESTORE_FAILED",
                  "Failed restoring Save-As ledger from command journal.",
                ),
                { phase: "restorePendingSaveAsLedger" },
              );
            }
          }
        }

        // Mark any previously persisted unresolved ordinary commands unknown on host restart so
        // reconciliation by original `command_id` runs before new writes!
        if (commandJournalHandle) {
          const markUnknown = getRustFfiMethod(commandJournalHandle, "mark_all_ordinary_unknown_json");
          try {
            markUnknown?.(config.workspaceId);
          } catch {
            // Best-effort restart marking
          }
        }

        // Load persisted workspace snapshot ONLY from trusted main-process file path (P0-2).
        const persistedWorkspaceJson = await readTrustedWorkspaceJson(
          persistencePaths.workspaceStorePath,
        );

        // Transition to open right before activating streams & consumers so initial work drains cleanly.
        lifecycleState = "open";

        // P0-1: Single-owner `TroveUiCoordinatorHandle` when exported by bindings!
        // NEVER open duplicate standalone workspace/connection/actionCenter/thumbnails/inspector sessions.
        const openCoordFn = getRustFfiMethod(uiApp, "open_coordinator");
        if (openCoordFn) {
          coordinatorHandle = trackHandle(
            openCoordFn(persistedWorkspaceJson, persistencePaths.workspaceStorePath),
          );
          if (observer) await observer.onCoordinatorOpen(library, coordinatorHandle, currentCapabilities);
          for (const domain of ["workspace", "connection", "actionCenter", "thumbnails"]) {
            const facade = createCoordinatorSingletonFacade(coordinatorHandle, domain);
            if (facade) {
              const slot = createSessionSlot(domain, DEFAULT_SINGLETON_HANDLE_ID, facade, {
                isCoordinatorFacade: true,
              });
              singletons.set(domain, slot);
              activateSessionSlot(slot);
            }
          }
          const thumbUpdatesFn = getRustFfiMethod(coordinatorHandle, "thumbnails_pending_updates_json");
          const thumbSlot = singletons.get("thumbnails");
          if (thumbUpdatesFn && thumbSlot) {
            try {
              const stream = thumbUpdatesFn();
              if (stream && typeof stream[Symbol.asyncIterator] === "function") {
                coordThumbPendingStream = stream;
                coordThumbPendingPump = (async () => {
                  try {
                    for await (const _ev of stream) {
                      if (!isHostOpen() || thumbSlot.closed || thumbSlot.stopping) break;
                      triggerThumbnailWorkDrain(thumbSlot);
                    }
                  } catch {
                    // Ignore cancellation on teardown
                  }
                })();
              }
            } catch {}
          }
          await syncCoordinatorPanes();
        } else {
          // Legacy standalone fallback ONLY when `openCoordinator` is absent (never mixed!).
          const workspaceHandle =
            typeof uiApp.openWorkspaceWithStore === "function"
              ? uiApp.openWorkspaceWithStore(
                  persistedWorkspaceJson,
                  persistencePaths.workspaceStorePath,
                )
              : typeof uiApp.openWorkspace === "function"
                ? uiApp.openWorkspace(persistedWorkspaceJson)
                : null;
          if (workspaceHandle) {
            const slot = createSessionSlot("workspace", DEFAULT_SINGLETON_HANDLE_ID, workspaceHandle);
            singletons.set("workspace", slot);
            activateSessionSlot(slot);
          }

          for (const [domain, method] of [
            ["inspector", "openInspector"],
            ["actionCenter", "openActionCenter"],
            ["connection", "openConnection"],
            ["thumbnails", "openThumbnails"],
          ]) {
            if (typeof uiApp[method] === "function") {
              const slot = createSessionSlot(domain, DEFAULT_SINGLETON_HANDLE_ID, uiApp[method]());
              singletons.set(domain, slot);
              activateSessionSlot(slot);
            }
          }
        }

        // Sink 10b + P0-2: Wire unified Rust `TroveUiPortableManagement` via native Rust UDS
        // (`open_portable_management_unix`) in production daemon mode when no custom transport/executor
        // override is provided, or via `open_portable_management_with_transport` / R3 host-claim mode.
        const openPortableUnix = getRustFfiMethod(uiApp, "open_portable_management_unix");
        const openPortableWithTransport = getRustFfiMethod(
          uiApp,
          "open_portable_management_with_transport",
        );
        const openPortableHostClaim = getRustFfiMethod(uiApp, "open_portable_management");
        const hasUnixSock =
          config.mode === "daemon" &&
          typeof config.managementSock === "string" &&
          config.managementSock.length > 0 &&
          hostPolicy.localManagement !== false;
        const hasCustomOverride =
          typeof managementWorkExecutor === "function" || managementTransport !== null;

        if (hasUnixSock && !hasCustomOverride && openPortableUnix) {
          const mgmtHandle = openPortableUnix(config.managementSock, config.workspaceId);
          await attachPortableManagementHandle(mgmtHandle, `unix_uds:${config.workspaceId}`);
        } else if ((hasUnixSock || hasCustomOverride) && (openPortableWithTransport || openPortableHostClaim)) {
          const transportKind = hasUnixSock ? "unix_uds" : "host_claim";
          const callback =
            transportKind === "unix_uds" || managementTransport !== null
              ? buildElectronManagementTransportCallback(transportKind, {
                  managementSock: hasUnixSock ? config.managementSock : null,
                  workspaceId: config.workspaceId,
                })
              : null;
          const mgmtNode = hostPolicy.managementNodeId ?? config.nodeId ?? null;
          const mgmtHandle =
            callback && openPortableWithTransport
              ? openPortableWithTransport(mgmtNode, callback)
              : openPortableHostClaim
                ? openPortableHostClaim(mgmtNode)
                : openPortableWithTransport(mgmtNode, {
                    transportKind: () => transportKind,
                    executeJson: async () => {
                      throw makeHostError("UNAVAILABLE", "Management transport executor not configured");
                    },
                  });
          await attachPortableManagementHandle(mgmtHandle, `${transportKind}:${config.workspaceId}`);
        } else {
          // Standalone local mode without management transport/executor fails closed.
          portableManagementUnbacked = true;
        }

        if (config.openViewEditorOnConnect && typeof uiApp.openViewEditor === "function") {
          if (saveAsLedgerRestoreFailed) {
            throw makeHostError(
              "LEDGER_RESTORE_FAILED",
              "Refusing to open view editor while pending Save-As ledger restore failed",
            );
          }
          const editorHandle = await uiApp.openViewEditor(
            config.existingViewId,
            hostPolicy.readOnlyCeiling ? false : hostPolicy.canPublishMounts,
          );
          const slot = createSessionSlot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, editorHandle);
          singletons.set("viewEditor", slot);
          activateSessionSlot(slot);
        }

        currentConnectionMeta = {
          mode: config.mode,
          workspaceId: config.workspaceId,
          nodeId: config.nodeId,
          primaryCacheDir,
          workspaceStorePath: persistencePaths.workspaceStorePath,
          commandStorePath: persistencePaths.commandStorePath,
          journalDir: persistencePaths.journalDir,
          readOnlyCeiling: hostPolicy.readOnlyCeiling,
          portableManagementAttached: Boolean(portableManagementSlot),
          coordinatorAttached: Boolean(coordinatorHandle),
          saveAsLedgerRestoreFailed,
        };

        flushSnapshots();

        return {
          connected: true,
          mode: config.mode,
          workspaceId: config.workspaceId,
          nodeId: config.nodeId,
          primaryCacheDir,
          readOnlyCeiling: hostPolicy.readOnlyCeiling,
          portableManagementAttached: Boolean(portableManagementSlot),
          coordinatorAttached: Boolean(coordinatorHandle),
          saveAsLedgerRestoreFailed,
          capabilities: currentCapabilities,
          domains: [
            ...Array.from(singletons.keys()),
            ...(portableManagementSlot ? MANAGEMENT_SUB_DOMAINS : []),
          ],
        };
      } catch (error) {
        await teardownConnection({ flushBeforeTeardown: false, finalClose: false });
        throw error;
      }
    });
  }

  function attachRemoteSync({
    peerId,
    remoteNodeId,
    platformSock,
    managementSock = null,
    workspaceId,
    fileGrantToken = null,
    pairingId,
  }) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const cacheDir = await ensureIsolatedCacheDir({
        rootDir: cacheRoot,
        role: CACHE_ROLES.REMOTE_SYNC,
        peerId,
      });
      if (remoteSyncLibrary) {
        const prev = remoteSyncLibrary;
        remoteSyncLibrary = null;
        const closeErrors = [];
        try {
          await uiApp.detachRemoteSyncLibrary?.();
        } finally {
          await closeTrackedLibrary("remoteSyncLibrary", prev, closeErrors);
        }
        if (closeErrors.length > 0) {
          emitHostError(makeHostError("CLOSE_DIRTY", closeErrors.join("; ")), {
            phase: "detachRemoteSync",
          });
        }
      }

      const location = formatLocationForFfi(
        api,
        pairingId ? { tag: "Pair", pairingId } : { tag: "Local" },
      );
      const lib = trackHandle(
        await api.TroveLibrary.connectDaemon(
          platformSock,
          managementSock,
          workspaceId,
          fileGrantToken,
          cacheDir,
          location,
        ),
      );
      try {
        const statusJson = await uiApp.attachRemoteSyncLibrary(remoteNodeId, lib);
        remoteSyncLibrary = lib;
        publishAppSnapshot(statusJson, { flushImmediately: true });
        return { cacheDir, statusJson };
      } catch (error) {
        try {
          if (typeof lib.close === "function") await lib.close();
        } finally {
          releaseTrackedHandle(lib);
        }
        throw error;
      }
    });
  }

  function attachPairedManagement({
    nodeId,
    platformSock,
    managementSock = null,
    workspaceId,
    fileGrantToken = null,
    pairingId,
    managementToken,
  }) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      if (hostPolicy.remoteManagement === false) {
        throw makeHostError("PermissionDenied", "Remote management is disabled by host policy");
      }
      const cacheDir = await ensureIsolatedCacheDir({
        rootDir: cacheRoot,
        role: CACHE_ROLES.PAIRED_MANAGEMENT,
        nodeId,
      });
      if (pairedManagementLibrary) {
        const prev = pairedManagementLibrary;
        pairedManagementLibrary = null;
        const closeErrors = [];
        await closeTrackedLibrary("pairedManagementLibrary", prev, closeErrors);
        if (closeErrors.length > 0) {
          emitHostError(makeHostError("CLOSE_DIRTY", closeErrors.join("; ")), {
            phase: "attachPairedManagement",
            sensitive: true,
          });
        }
      }

      const location = formatLocationForFfi(
        api,
        pairingId ? { tag: "Pair", pairingId } : { tag: "Local" },
      );
      const lib = trackHandle(
        await api.TroveLibrary.connectDaemon(
          platformSock,
          managementSock,
          workspaceId,
          fileGrantToken,
          cacheDir,
          location,
        ),
      );

      let mgmtHandle = null;
      try {
        const hasCustomOverride =
          typeof managementWorkExecutor === "function" || managementTransport !== null;
        const openPortablePairedLibrary = getRustFfiMethod(
          uiApp,
          "open_portable_management_paired_library",
        );
        const openPortableWithTransport = getRustFfiMethod(
          uiApp,
          "open_portable_management_with_transport",
        );
        const openPortableHostClaim = getRustFfiMethod(uiApp, "open_portable_management");

        // P0-2: In production Electron (no custom test override), wire paired management
        // directly to Rust's native `open_portable_management_paired_library`!
        if (!hasCustomOverride && openPortablePairedLibrary) {
          mgmtHandle = await openPortablePairedLibrary(nodeId, lib, managementToken, workspaceId);
          await attachPortableManagementHandle(mgmtHandle, `https_connect:${nodeId}`);
        } else {
          const transportCallback = buildElectronManagementTransportCallback("https_connect", {
            nodeId,
            workspaceId,
            managementToken,
            pairedLibrary: lib,
          });
          if (transportCallback && openPortableWithTransport) {
            mgmtHandle = openPortableWithTransport(nodeId, transportCallback);
            await attachPortableManagementHandle(mgmtHandle, `https_connect:${nodeId}`);
          } else if (openPortableHostClaim) {
            mgmtHandle = openPortableHostClaim(nodeId);
            await attachPortableManagementHandle(mgmtHandle, `paired:${nodeId}`);
          } else if (openPortableWithTransport) {
            mgmtHandle = openPortableWithTransport(nodeId, {
              transportKind: () => "https_connect",
              executeJson: async () => {
                throw makeHostError("UNAVAILABLE", "Paired management transport executor not configured");
              },
            });
            await attachPortableManagementHandle(mgmtHandle, `https_connect:${nodeId}`);
          }
        }
        pairedManagementLibrary = lib;
      } catch (error) {
        if (mgmtHandle && !trackedHandles.has(mgmtHandle)) {
          try {
            await mgmtHandle.close?.();
          } finally {
            safeReleaseUntracked(mgmtHandle);
          }
        }
        try {
          if (typeof lib.close === "function") await lib.close();
        } finally {
          releaseTrackedHandle(lib);
        }
        throw error;
      }

      if (typeof uiApp.targetStatusJson === "function") {
        publishAppSnapshot(uiApp.targetStatusJson(), { flushImmediately: true });
      }
      if (currentConnectionMeta) {
        currentConnectionMeta.portableManagementAttached = Boolean(portableManagementSlot);
      }
      return { cacheDir, nodeId, portableManagementAttached: Boolean(portableManagementSlot) };
    });
  }

  function openViewEditor(rawRequest = {}) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const { existingViewId } = validateOpenViewEditorRequest(rawRequest);
      if (saveAsLedgerRestoreFailed) {
        throw makeHostError(
          "LEDGER_RESTORE_FAILED",
          "Cannot open view editor while pending Save-As ledger restore failed",
        );
      }
      if (singletons.has("viewEditor")) {
        const prev = singletons.get("viewEditor");
        singletons.delete("viewEditor");
        await closeSessionSlot(prev, []);
      }
      const canPublishMounts = hostPolicy.readOnlyCeiling ? false : hostPolicy.canPublishMounts;
      const editorHandle = await uiApp.openViewEditor(existingViewId, canPublishMounts);
      let slot = null;
      try {
        slot = createSessionSlot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, editorHandle);
        singletons.set("viewEditor", slot);
        activateSessionSlot(slot);
        const openedCursor = latestSnapshots.get(
          snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID),
        );
        const openedSnap = safeJsonParse(openedCursor?.payloadJson);
        if (
          typeof editorHandle.saveAsCheckpoint === "function" &&
          openedSnap?.pending_save_as?.awaiting_reconcile &&
          openedSnap.pending_save_as.command_id &&
          openedSnap?.permissions?.can_write_views === true &&
          !hostPolicy.readOnlyCeiling &&
          hostPolicy.canWriteViews !== false
        ) {
          await reconcilePendingSaveAs();
        }
        flushSnapshots();
        return latestSnapshots.get(snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID)) ?? null;
      } catch (error) {
        await rollbackOpenHandle(singletons, "viewEditor", slot, editorHandle);
        throw error;
      }
    });
  }

  function closeViewEditor() {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const slot = singletons.get("viewEditor");
      if (!slot) {
        return { closed: false };
      }
      singletons.delete("viewEditor");
      const errors = [];
      await closeSessionSlot(slot, errors);
      const key = snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID);
      latestSnapshots.delete(key);
      lastSignatureByKey.delete(key);
      pendingUpdates.delete(key);
      // P1-8: Emit explicit null snapshot with sessionInstanceId >= closing slot so ALL
      // windows accept it monotonically and clear viewEditorStore cleanly!
      const clearRev = Math.max(0, slot.lastAcceptedRevision) + 1;
      enqueueSnapshot(
        "viewEditor",
        DEFAULT_SINGLETON_HANDLE_ID,
        { revision: clearRev, generation: 0, json: "null" },
        { explicitSessionInstanceId: slot.sessionInstanceId, flushImmediately: true },
      );
      return { closed: true, clean: errors.length === 0, errors };
    });
  }

  async function reconcilePendingSaveAs() {
    assertOpenAndConnected();
    if (hostPolicy.readOnlyCeiling || hostPolicy.canWriteViews === false) {
      throw makeHostError(
        "PERMISSION_DENIED",
        "Cannot reconcile pending Save-As while view writes are disabled",
      );
    }
    if (saveAsLedgerRestoreFailed) {
      throw makeHostError(
        "LEDGER_RESTORE_FAILED",
        "Cannot reconcile pending Save-As while ledger restore failed",
      );
    }
    const slot = singletons.get("viewEditor");
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", "View editor session is not open");
    }
    const instanceId = slot.sessionInstanceId;
    const envelope = await serializeViewEditorOp(slot, async () => {
      if (slot.closed || !isHostOpen()) {
        throw makeHostError("SESSION_NOT_OPEN", "View editor session closed during reconcile");
      }
      const curSnap = safeJsonParse(
        latestSnapshots.get(snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID))?.payloadJson,
      );
      const expectedCommandId = curSnap?.pending_save_as?.command_id ?? null;
      let env;
      try {
        env =
          typeof slot.handle.reconcilePendingSaveAs === "function"
            ? await slot.handle.reconcilePendingSaveAs()
            : await slot.handle.dispatchJson(JSON.stringify({ kind: "reconcile_pending_save_as" }));
      } finally {
        await settleViewEditorSaveAsCheckpoint(slot, expectedCommandId);
      }
      return env;
    });
    if (
      !isHostOpen() ||
      slot.closed ||
      singletons.get("viewEditor")?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, "viewEditor", DEFAULT_SINGLETON_HANDLE_ID, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID)) ?? null;
    }
    return enqueueSnapshot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, envelope, {
      slot,
      flushImmediately: true,
    });
  }

  function computeWorkspaceLayout(rawRequest) {
    assertOpenAndConnected();
    const { bounds, chromeJson } = validateComputeWorkspaceLayoutRequest(rawRequest);
    const wsSlot = singletons.get("workspace");
    if (!wsSlot || wsSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", "Workspace session is not open");
    }
    if (typeof wsSlot.handle.computeLayoutJson === "function") {
      const rawLayout = wsSlot.handle.computeLayoutJson(bounds.width, bounds.height, chromeJson);
      const parsed = safeJsonParse(rawLayout);
      if (!parsed || typeof parsed !== "object") {
        throw makeHostError("INTERNAL", "Workspace computeLayoutJson returned invalid JSON");
      }
      return parsed;
    }
    if (coordinatorHandle) {
      const wsCursor = latestSnapshots.get(snapshotKey("workspace", DEFAULT_SINGLETON_HANDLE_ID));
      const wsSnap = safeJsonParse(wsCursor?.payloadJson) ?? safeJsonParse(wsSlot.handle.snapshot?.()?.json);
      return computeFallbackWorkspaceLayout(wsSnap, bounds, chromeJson);
    }
    throw makeHostError("UNSUPPORTED", "Workspace handle does not support computeLayoutJson");
  }

  function openBatchView(rawRequest) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const request = validateOpenBatchViewRequest(rawRequest);
      if (coordinatorHandle) {
        await syncCoordinatorPanes();
        const slot = resolveCoordinatorViewSlot(request.paneId);
        if (slot && !slot.closed) {
          const env = await slot.handle.dispatchJson(
            JSON.stringify({ kind: "set_batch_context", context: safeJsonParse(request.batchContextJson) }),
          );
          if (isHostOpen() && !slot.closed && isSlotEnvelopeCurrent(slot, "view", slot.handleId, env)) {
            enqueueSnapshot("view", slot.handleId, env, { slot, flushImmediately: true });
          }
          return latestSnapshots.get(snapshotKey("view", slot.handleId)) ?? null;
        }
        flushSnapshots();
        return latestSnapshots.get(snapshotKey("view", request.paneId)) ?? null;
      }
      if (views.has(request.paneId)) {
        const prev = views.get(request.paneId);
        views.delete(request.paneId);
        await closeSessionSlot(prev, []);
      }

      let handle;
      if (typeof uiApp.openBatchViewJson === "function") {
        handle = await uiApp.openBatchViewJson(request.paneId, request.batchContextJson);
      } else if (typeof uiApp.openBatchViewWithContext === "function") {
        handle = await uiApp.openBatchViewWithContext(
          request.paneId,
          request.runCommandId,
          request.workIds,
          request.batchMemberIds,
          request.pendingSyncFileIds,
        );
      } else if (typeof uiApp.openBatchView === "function") {
        handle = await uiApp.openBatchView(request.paneId, request.runCommandId, request.workIds);
      } else {
        throw makeHostError("UNSUPPORTED", "TroveUiApp does not expose openBatchView");
      }

      let slot = null;
      try {
        slot = createSessionSlot("view", request.paneId, handle);
        views.set(request.paneId, slot);
        activateSessionSlot(slot);
        flushSnapshots();
        return latestSnapshots.get(snapshotKey("view", request.paneId)) ?? null;
      } catch (error) {
        await rollbackOpenHandle(views, request.paneId, slot, handle);
        throw error;
      }
    });
  }

  async function setViewportAnchor(rawRequest) {
    assertOpenAndConnected();
    const request = validateSetViewportAnchorRequest(rawRequest);
    const slot = coordinatorHandle ? resolveCoordinatorViewSlot(request.paneId) : views.get(request.paneId);
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const instanceId = slot.sessionInstanceId;
    const envelope =
      typeof slot.handle.setViewportAnchor === "function"
        ? await slot.handle.setViewportAnchor(
            request.firstVisibleRowId,
            request.visibleRowIds,
            request.pixelOffset,
          )
        : await slot.handle.dispatchJson(
            JSON.stringify({
              kind: "set_visible",
              first_visible_row_id: request.firstVisibleRowId,
              visible_row_ids: request.visibleRowIds,
            }),
          );
    if (
      !isHostOpen() ||
      slot.closed ||
      views.get(slot.handleId)?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, "view", slot.handleId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("view", slot.handleId)) ?? null;
    }
    return enqueueSnapshot("view", slot.handleId, envelope, {
      slot,
      flushImmediately: false,
    });
  }

  async function reloadViewDefinition(rawRequest) {
    assertOpenAndConnected();
    const request = validateReloadViewDefinitionRequest(rawRequest);
    const slot = coordinatorHandle ? resolveCoordinatorViewSlot(request.paneId) : views.get(request.paneId);
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const instanceId = slot.sessionInstanceId;
    let envelope;
    if (typeof uiApp.resolveViewReferenceJson === "function") {
      const resolvedRaw = await uiApp.resolveViewReferenceJson(request.viewId);
      const resolved = safeJsonParse(resolvedRaw);
      if (!resolved || typeof resolved !== "object" || !resolved.spec) {
        throw makeHostError("INTERNAL", "resolveViewReferenceJson returned invalid payload");
      }
      envelope = await slot.handle.dispatchJson(
        JSON.stringify({
          kind: "definition_versioned_refreshed",
          view_id: resolved.view_id ?? request.viewId,
          spec: resolved.spec,
          ...(resolved.definition_version != null
            ? { definition_version: resolved.definition_version }
            : {}),
        }),
      );
    } else {
      envelope = await slot.handle.dispatchJson(JSON.stringify({ kind: "apply_refresh" }));
    }
    if (
      !isHostOpen() ||
      slot.closed ||
      views.get(slot.handleId)?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, "view", slot.handleId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("view", slot.handleId)) ?? null;
    }
    return enqueueSnapshot("view", slot.handleId, envelope, {
      slot,
      flushImmediately: true,
    });
  }

  async function dispatchViewRowAction(rawRequest) {
    assertOpenAndConnected();
    const request = validateDispatchViewRowActionRequest(rawRequest);
    const viewSlot = coordinatorHandle ? resolveCoordinatorViewSlot(request.paneId) : views.get(request.paneId);
    if (!viewSlot || viewSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const actionSlot = singletons.get("actionCenter");
    if (!actionSlot || actionSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", "ActionCenter session is not open");
    }
    if (coordinatorHandle) {
      const viewEnv = await viewSlot.handle.dispatchJson(
        JSON.stringify({
          kind: "run_action",
          action_key: request.actionKey,
          row_id: request.rowId,
          command_id: request.commandId,
          ...(request.payloadJson ? { payload: safeJsonParse(request.payloadJson) } : {}),
        }),
      );
      if (isHostOpen() && !viewSlot.closed && isSlotEnvelopeCurrent(viewSlot, "view", viewSlot.handleId, viewEnv)) {
        enqueueSnapshot("view", viewSlot.handleId, viewEnv, { slot: viewSlot, flushImmediately: true });
      }
      return latestSnapshots.get(snapshotKey("actionCenter", DEFAULT_SINGLETON_HANDLE_ID)) ?? null;
    }
    const actionInstanceId = actionSlot.sessionInstanceId;
    // Use the UI-presented `UiRowActionTarget` verbatim (NEVER fabricate from
    // Main Process `latestSnapshots`, so Rust stale-target `VersionChanged` checks work!).
    const target = {
      rowId: request.target?.rowId ?? request.rowId,
      itemId: request.target?.itemId ?? null,
      workId: request.target?.workId ?? null,
      bindingJson: request.target?.bindingJson ?? null,
    };
    let envelope;
    if (typeof actionSlot.handle.dispatchViewRowAction === "function") {
      envelope = await actionSlot.handle.dispatchViewRowAction(
        viewSlot.handle,
        target,
        request.actionKey,
        request.commandId,
        request.payloadJson,
      );
    } else if (typeof uiApp.dispatchViewRowAction === "function") {
      envelope = await uiApp.dispatchViewRowAction(
        viewSlot.handle,
        target,
        request.actionKey,
        request.commandId,
        request.payloadJson,
      );
    } else {
      throw makeHostError("UNSUPPORTED", "ActionCenter does not expose dispatchViewRowAction");
    }
    if (
      !isHostOpen() ||
      actionSlot.closed ||
      singletons.get("actionCenter")?.sessionInstanceId !== actionInstanceId ||
      !isSlotEnvelopeCurrent(actionSlot, "actionCenter", DEFAULT_SINGLETON_HANDLE_ID, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("actionCenter", DEFAULT_SINGLETON_HANDLE_ID)) ?? null;
    }
    return enqueueSnapshot("actionCenter", DEFAULT_SINGLETON_HANDLE_ID, envelope, {
      slot: actionSlot,
      flushImmediately: true,
    });
  }

  async function openMediaSequenceFromView(rawRequest) {
    assertOpenAndConnected();
    const request = validateOpenMediaSequenceFromViewRequest(rawRequest);
    if (coordinatorHandle) {
      await syncCoordinatorPanes();
      const stageSlot = mediaStages.get(request.paneId);
      if (stageSlot && !stageSlot.closed) {
        const snap = stageSlot.handle.snapshot();
        const parsedStage = safeJsonParse(snap?.json);
        if (parsedStage?.current_target) {
          const mediaStream = syncMediaStageProtocolBinding(stageSlot, snap);
          const cursor = enqueueSnapshot("mediaStage", request.paneId, snap, {
            slot: stageSlot,
            mediaStream,
            flushImmediately: true,
          });
          triggerMediaStageWorkDrain(stageSlot);
          return cursor;
        }
        const viewSlot = resolveCoordinatorViewSlot(request.viewPaneId);
        const viewSnap = safeJsonParse(
          latestSnapshots.get(snapshotKey("view", viewSlot?.handleId ?? request.viewPaneId))?.payloadJson ??
            viewSlot?.handle.snapshot?.()?.json,
        );
        if (viewSnap?.resolved_media && typeof viewSnap.resolved_media === "object") {
          const env = await stageSlot.handle.dispatchJson(
            JSON.stringify({ kind: "open_target", target: viewSnap.resolved_media }),
          );
          if (isHostOpen() && !stageSlot.closed && isSlotEnvelopeCurrent(stageSlot, "mediaStage", request.paneId, env)) {
            const mediaStream = syncMediaStageProtocolBinding(stageSlot, env);
            const cursor = enqueueSnapshot("mediaStage", request.paneId, env, {
              slot: stageSlot,
              mediaStream,
              flushImmediately: true,
            });
            triggerMediaStageWorkDrain(stageSlot);
            return cursor;
          }
        }
      }
      return latestSnapshots.get(snapshotKey("mediaStage", request.paneId)) ?? null;
    }
    const viewSlot = views.get(request.viewPaneId);
    if (!viewSlot || viewSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.viewPaneId}" is not open`);
    }
    if (!mediaStages.has(request.paneId)) {
      await openPaneSession({
        domain: "mediaStage",
        paneId: request.paneId,
        tabId: request.tabId,
        activateAudioOnTransition: false,
      });
    }
    const stageSlot = mediaStages.get(request.paneId);
    if (!stageSlot || stageSlot.closed) {
      throw makeHostError(
        "SESSION_NOT_OPEN",
        `MediaStage session "${request.paneId}" is not open`,
      );
    }
    if (typeof uiApp.openMediaSequenceFromView !== "function") {
      throw makeHostError("UNSUPPORTED", "TroveUiApp does not expose openMediaSequenceFromView");
    }
    const stageInstanceId = stageSlot.sessionInstanceId;
    const envelope = await uiApp.openMediaSequenceFromView(
      stageSlot.handle,
      viewSlot.handle,
      request.anchorRowId,
      request.anchorMemberIndex,
      request.anchorFileId,
      request.pageLimit,
    );
    if (
      !isHostOpen() ||
      stageSlot.closed ||
      mediaStages.get(request.paneId)?.sessionInstanceId !== stageInstanceId ||
      !isSlotEnvelopeCurrent(stageSlot, "mediaStage", request.paneId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("mediaStage", request.paneId)) ?? null;
    }
    const mediaStream = syncMediaStageProtocolBinding(stageSlot, envelope);
    const cursor = enqueueSnapshot("mediaStage", request.paneId, envelope, {
      slot: stageSlot,
      mediaStream,
      flushImmediately: true,
    });
    triggerMediaStageWorkDrain(stageSlot);
    return cursor;
  }

  /**
   * Sink 2: Route `View -> Workspace -> MediaStage` opening atomically through Rust
   * `TroveUiCoordinatorHandle.open_media_from_view_json`.
   */
  async function openMediaFromView(rawRequest) {
    assertOpenAndConnected();
    const request = validateOpenMediaFromViewRequest(rawRequest);
    const openFn = getRustFfiMethod(coordinatorHandle, "open_media_from_view_json");
    if (!openFn) {
      return null;
    }
    const mediaPaneId = await openFn(request.tabId, request.viewPaneId, request.targetJson);
    await syncCoordinatorPanes();
    const wsSlot = singletons.get("workspace");
    if (wsSlot && !wsSlot.closed && isHostOpen()) {
      const wsSnap = wsSlot.handle.snapshot();
      if (wsSnap && isSlotEnvelopeCurrent(wsSlot, "workspace", DEFAULT_SINGLETON_HANDLE_ID, wsSnap)) {
        enqueueSnapshot("workspace", DEFAULT_SINGLETON_HANDLE_ID, wsSnap, { slot: wsSlot });
      }
    }
    if (mediaPaneId && isHostOpen()) {
      const stageSlot = mediaStages.get(mediaPaneId);
      if (stageSlot && !stageSlot.closed) {
        const stageSnap = stageSlot.handle.snapshot();
        if (stageSnap && isSlotEnvelopeCurrent(stageSlot, "mediaStage", mediaPaneId, stageSnap)) {
          const mediaStream = syncMediaStageProtocolBinding(stageSlot, stageSnap);
          enqueueSnapshot("mediaStage", mediaPaneId, stageSnap, {
            slot: stageSlot,
            mediaStream,
          });
          triggerMediaStageWorkDrain(stageSlot);
        }
      }
    }
    flushSnapshots();
    return mediaPaneId ?? null;
  }

  /**
   * Sink 3: Delegate authoritative Work rating OCC context lookup directly to Rust
   * `TroveUiCoordinatorHandle.resolve_work_rating_context_json` (zero JS pane scanning).
   */
  function lookupWorkRatingContext(rawRequest) {
    assertOpenAndConnected();
    const { workId } = validateLookupWorkRatingContextRequest(rawRequest);
    const fn =
      getRustFfiMethod(coordinatorHandle, "resolve_work_rating_context_json") ??
      getRustFfiMethod(uiApp, "resolve_work_rating_context_json");
    if (!fn) return null;
    const raw = fn(workId);
    return typeof raw === "string" && raw.length > 0 ? safeJsonParse(raw) : null;
  }

  /**
   * Sink 1: Reconcile child pane `SessionGroup`s directly via Rust
   * `TroveUiCoordinatorHandle.reconcile_panes_json` and attach/detach live streams.
   */
  async function reconcilePanes() {
    assertOpenAndConnected();
    if (!coordinatorHandle) return null;
    const summary = await syncCoordinatorPanes();
    flushSnapshots();
    return summary;
  }

  /**
   * Sink 5: Report only one pane's visible index range to Rust
   * `TroveUiCoordinatorHandle.report_pane_thumbnail_range`.
   */
  async function reportPaneThumbnailRange(rawRequest) {
    assertOpenAndConnected();
    const request = validateReportPaneThumbnailRangeRequest(rawRequest);
    const reportFn = getRustFfiMethod(coordinatorHandle, "report_pane_thumbnail_range");
    if (!reportFn) {
      throw makeHostError(
        "UNSUPPORTED",
        "TroveUiCoordinatorHandle does not expose report_pane_thumbnail_range",
      );
    }
    await reportFn(
      request.paneId,
      request.visibleStart,
      request.visibleEnd,
      request.prefetchPad,
      JSON.stringify(request.derivationKind),
      JSON.stringify(request.pixelTier),
    );
  }

  /** Sink 9b: Load list column preferences via Rust `UiStoragePort`. */
  function loadListColumnPreferences(rawRequest) {
    assertOpenAndConnected();
    const { viewKey } = validateLoadListColumnPreferencesRequest(rawRequest);
    const fn =
      getRustFfiMethod(uiApp, "load_list_column_preferences_json") ??
      getRustFfiMethod(commandJournalHandle, "load_column_preferences_json");
    if (!fn) return null;
    const raw = fn(viewKey);
    return typeof raw === "string" && raw.length > 0 ? safeJsonParse(raw) : null;
  }

  /** Sink 9b: Persist list column preferences via Rust `UiStoragePort`. */
  function saveListColumnPreferences(rawRequest) {
    assertOpenAndConnected();
    const { viewKey, prefsJson } = validateSaveListColumnPreferencesRequest(rawRequest);
    const fn =
      getRustFfiMethod(uiApp, "save_list_column_preferences_json") ??
      getRustFfiMethod(commandJournalHandle, "save_column_preferences_json");
    if (!fn) {
      throw makeHostError("UNSUPPORTED", "TroveUiApp does not expose save_list_column_preferences_json");
    }
    fn(viewKey, prefsJson);
  }

  /** Sink 10a: Load persisted ordinary command journal entries for active workspace from Rust. */
  function listPendingOrdinaryCommands() {
    assertOpenAndConnected();
    if (!commandJournalHandle || !currentConnectionMeta?.workspaceId) return [];
    const fn = getRustFfiMethod(commandJournalHandle, "load_ordinary_json");
    if (!fn) return [];
    const parsed = safeJsonParse(fn(currentConnectionMeta.workspaceId));
    return Array.isArray(parsed) ? parsed : [];
  }

  /** Sink 10a: Recover a persisted Save-As entry strictly by original `command_id` via Rust. */
  function findPendingSaveAsByCommandId(commandId) {
    assertOpenAndConnected();
    if (!commandJournalHandle || typeof commandId !== "string" || !commandId.trim()) return null;
    const idFn = getRustFfiMethod(uiApp, "save_as_library_identity");
    const findFn = getRustFfiMethod(commandJournalHandle, "find_save_as_by_command_id_json");
    if (!idFn || !findFn) return null;
    const identity = idFn();
    if (!identity) return null;
    const raw = findFn(identity, commandId);
    return typeof raw === "string" && raw.length > 0 ? safeJsonParse(raw) : null;
  }

  async function requestThumbnail(rawRequest) {
    assertOpenAndConnected();
    const intent = validateRequestThumbnailRequest(rawRequest);
    return dispatch({
      domain: "thumbnails",
      handleId: DEFAULT_SINGLETON_HANDLE_ID,
      intent: {
        kind: "set_viewport",
        ...intent,
      },
      flushImmediately: false,
    });
  }

  function findPersistedMediaPaneInWorkspace(paneId, preferredTabId = null) {
    const wsCursor = latestSnapshots.get(snapshotKey("workspace", DEFAULT_SINGLETON_HANDLE_ID));
    let ws = safeJsonParse(wsCursor?.payloadJson);
    if (!ws && singletons.has("workspace")) {
      try {
        const env = singletons.get("workspace").handle.snapshot?.();
        ws = safeJsonParse(env?.json);
      } catch {
        ws = null;
      }
    }
    if (!ws || typeof ws !== "object" || !ws.tabs || typeof ws.tabs !== "object") {
      return null;
    }

    const searchNode = (node) => {
      if (!node || typeof node !== "object") return null;
      if (node.node === "leaf") {
        if (node.pane_id === paneId && node.kind?.kind === "media") {
          return node.kind;
        }
        return null;
      }
      return searchNode(node.first) || searchNode(node.second);
    };

    const tabEntries = Object.values(ws.tabs);
    if (preferredTabId && ws.tabs[preferredTabId]) {
      const found = searchNode(ws.tabs[preferredTabId].root);
      if (found) return { tabId: preferredTabId, mediaState: found };
    }
    for (const tab of tabEntries) {
      const found = searchNode(tab?.root);
      if (found) return { tabId: tab.tab_id ?? preferredTabId ?? "default", mediaState: found };
    }
    return null;
  }

  function buildRestoreTargetFromBinding(binding, tabId) {
    if (
      !binding || typeof binding !== "object" ||
      typeof binding.file_id !== "string" || !binding.file_id ||
      typeof binding.expected_hash !== "string" || !binding.expected_hash ||
      typeof binding.row_id !== "string" || !binding.row_id ||
      typeof binding.title !== "string" || typeof binding.expected_size !== "number" ||
      typeof binding.media_kind !== "string"
    ) return null;
    return {
      session_id: `workspace-restore:${tabId || "default"}`, query_generation: 0,
      row_id: binding.row_id, title: binding.title, file_id: binding.file_id,
      expected_hash: binding.expected_hash, expected_size: binding.expected_size, media_kind: binding.media_kind,
      ...(binding.work_id != null ? { work_id: binding.work_id } : {}),
      ...(binding.artifact_id != null ? { artifact_id: binding.artifact_id } : {}),
      ...(binding.binding_id != null ? { binding_id: binding.binding_id } : {}),
      ...(binding.alias_occurrence != null ? { alias_occurrence: binding.alias_occurrence } : {}),
    };
  }

  /**
   * Open a multi-pane `TroveUiView`, `TroveUiMediaStage`, or `TroveUiInspector` with strict
   * pre-FFI validation, rollback handle cleanup on any `bindWorkspace` / registration failure
   * (P1-12), and automatic `RestoreTarget` rehydration for persisted workspace media panes (P1-5).
   */
  function openPaneSession(rawRequest) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      // Validate paneId (<= 256 chars, non-empty, no control chars) BEFORE calling Rust FFI!
      const request = validateOpenPaneSessionRequest(rawRequest);
      // P0-1: When coordinator owns pane lifecycle, NEVER open duplicate standalone sessions!
      if (coordinatorHandle) {
        await syncCoordinatorPanes();
        flushSnapshots();
        const targetId =
          request.domain === "view"
            ? (resolveCoordinatorViewSlot(request.paneId)?.handleId ?? request.paneId)
            : request.paneId;
        return latestSnapshots.get(snapshotKey(request.domain, targetId)) ?? null;
      }
      const map =
        request.domain === "view"
          ? views
          : request.domain === "mediaStage"
            ? mediaStages
            : inspectors;
      if (map.has(request.paneId)) {
        const prev = map.get(request.paneId);
        map.delete(request.paneId);
        await closeSessionSlot(prev, []);
      }

      let handle;
      if (request.domain === "view") {
        if (request.contextJson !== null && typeof uiApp.openViewWithContext === "function") {
          handle = await uiApp.openViewWithContext(
            request.paneId,
            request.viewId,
            request.specJson,
            request.contextJson,
          );
        } else {
          handle = await uiApp.openView(request.paneId, request.viewId, request.specJson);
        }
      } else if (request.domain === "inspector") {
        if (typeof uiApp.openInspector !== "function") {
          throw makeHostError("UNSUPPORTED", "TroveUiApp does not expose openInspector");
        }
        handle = uiApp.openInspector();
      } else {
        handle = uiApp.openMediaStage(request.paneId);
      }

      // P1-12: Roll back and release `handle` deterministically if bindWorkspace or slot init throws!
      let slot = null;
      try {
        if (
          request.domain === "mediaStage" &&
          request.tabId &&
          singletons.has("workspace") &&
          typeof handle.bindWorkspace === "function"
        ) {
          handle.bindWorkspace(
            singletons.get("workspace").handle,
            request.tabId,
            request.activateAudioOnTransition,
          );
        }
        slot = createSessionSlot(request.domain, request.paneId, handle);
        map.set(request.paneId, slot);
        activateSessionSlot(slot);

        // P1-5: Automatically rehydrate persisted workspace media binding & pause position via
        // Rust `MediaStageIntent::RestoreTarget` when opening an empty MediaStage!
        if (request.domain === "mediaStage" && typeof handle.dispatchJson === "function") {
          const initialCursor = latestSnapshots.get(snapshotKey("mediaStage", request.paneId));
          const initialSnap = safeJsonParse(initialCursor?.payloadJson);
          if (!initialSnap?.current_target) {
            const persisted = findPersistedMediaPaneInWorkspace(request.paneId, request.tabId);
            const restoreTarget = buildRestoreTargetFromBinding(
              persisted?.mediaState?.binding,
              persisted?.tabId,
            );
            if (restoreTarget && !slot.closed) {
              const restorePosMs = toSafeUint(persisted.mediaState.position_ms, 0);
              const env = await handle.dispatchJson(
                JSON.stringify({
                  kind: "restore_target",
                  target: restoreTarget,
                  position_ms: restorePosMs,
                }),
              );
              if (
                env &&
                !slot.closed &&
                isSlotEnvelopeCurrent(slot, "mediaStage", request.paneId, env)
              ) {
                const mediaStream = syncMediaStageProtocolBinding(slot, env);
                enqueueSnapshot("mediaStage", request.paneId, env, {
                  slot,
                  mediaStream,
                  flushImmediately: false,
                });
                triggerMediaStageWorkDrain(slot);
              }
            }
          }
        }

        flushSnapshots();
        return latestSnapshots.get(snapshotKey(request.domain, request.paneId)) ?? null;
      } catch (error) {
        await rollbackOpenHandle(map, request.paneId, slot, handle);
        throw error;
      }
    });
  }

  function closePaneSession(rawRequest) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const request = validateClosePaneSessionRequest(rawRequest);
      if (coordinatorHandle) {
        await syncCoordinatorPanes();
        flushSnapshots();
        return {
          closed: true,
          paneId: request.paneId,
          domain: request.domain,
          clean: true,
          errors: [],
        };
      }
      const map =
        request.domain === "view"
          ? views
          : request.domain === "mediaStage"
            ? mediaStages
            : inspectors;
      const slot = map.get(request.paneId);
      if (!slot) {
        return { closed: false, paneId: request.paneId, domain: request.domain };
      }
      map.delete(request.paneId);
      const errors = [];
      await closeSessionSlot(slot, errors);
      const key = snapshotKey(request.domain, request.paneId);
      latestSnapshots.delete(key);
      lastSignatureByKey.delete(key);
      pendingUpdates.delete(key);
      return {
        closed: true,
        paneId: request.paneId,
        domain: request.domain,
        clean: errors.length === 0,
        errors,
      };
    });
  }

  async function dispatch(rawRequest) {
    assertOpenAndConnected();
    // P0-1: validateDispatchRequest strictly rejects host-only capability-mutating intents!
    const request = validateDispatchRequest(rawRequest);

    // Sink 10b: Route subscriptions / routes / activity strictly through unified Rust
    // `TroveUiPortableManagement` (ZERO Unix dual-track!).
    if (
      portableManagementSlot &&
      (request.domain === "subscriptions" ||
        request.domain === "routes" ||
        request.domain === "activity")
    ) {
      const mgmtSlot = portableManagementSlot;
      const instanceId = mgmtSlot.sessionInstanceId;
      const methodName =
        request.domain === "subscriptions"
          ? "dispatch_subscriptions_json"
          : request.domain === "routes"
            ? "dispatch_routes_json"
            : "dispatch_activity_json";
      const dispatchFn = getRustFfiMethod(mgmtSlot.handle, methodName);
      if (!dispatchFn) {
        throw makeHostError("UNSUPPORTED", `PortableManagement missing ${methodName}`);
      }
      const snapshotJson = await dispatchFn(request.intentJson);
      if (
        !isHostOpen() ||
        mgmtSlot.closed ||
        portableManagementSlot?.sessionInstanceId !== instanceId
      ) {
        return null;
      }
      const cursors = publishPortableManagementSnapshotJson(mgmtSlot, snapshotJson, {
        flushImmediately: request.flushImmediately,
      });
      triggerPortableManagementClaimDrain(mgmtSlot, request.domain);
      return (
        cursors?.[request.domain] ??
        latestSnapshots.get(snapshotKey(request.domain, DEFAULT_SINGLETON_HANDLE_ID)) ??
        null
      );
    }

    // P1-6: Fail closed instead of queueing permanently stuck tasks when standalone local mode has no management backend.
    if (
      portableManagementUnbacked &&
      (request.domain === "subscriptions" ||
        request.domain === "routes" ||
        request.domain === "activity")
    ) {
      throw makeHostError(
        "UNAVAILABLE",
        "Management service is not attached in standalone local mode",
      );
    }

    if (
      !coordinatorHandle &&
      request.domain === "inspector" &&
      request.handleId !== DEFAULT_SINGLETON_HANDLE_ID &&
      !inspectors.has(request.handleId)
    ) {
      await openPaneSession({ domain: "inspector", paneId: request.handleId });
    }

    const slot =
      coordinatorHandle && request.domain === "view"
        ? resolveCoordinatorViewSlot(request.handleId)
        : getActiveSlot(request.domain, request.handleId);
    if (!slot || slot.closed) {
      throw makeHostError(
        "SESSION_NOT_OPEN",
        `Session "${request.domain}" (${request.handleId}) is not open`,
      );
    }
    const effectiveHandleId = slot.handleId;
    const instanceId = slot.sessionInstanceId;
    let envelope;
    if (!coordinatorHandle && request.domain === "actionCenter" && commandJournalHandle && currentConnectionMeta?.workspaceId) {
      const wsId = currentConnectionMeta.workspaceId;
      const parsedIntent = safeJsonParse(request.intentJson);
      const ordinaryEntry = buildOrdinaryJournalEntryFromIntent(wsId, parsedIntent, clock());
      const recordFn = getRustFfiMethod(commandJournalHandle, "record_ordinary_pending_json");
      const removeFn = getRustFfiMethod(commandJournalHandle, "remove_ordinary_commands");
      const markUnknownFn = getRustFfiMethod(commandJournalHandle, "mark_all_ordinary_unknown_json");
      if (ordinaryEntry && recordFn) {
        recordFn(JSON.stringify(ordinaryEntry));
      }
      try {
        envelope = await slot.handle.dispatchJson(request.intentJson);
      } catch (error) {
        // P0-5: Remove definitive non-transport rejections (`permission_denied`,
        // `invalid_argument`, `conflict`, etc.); mark unknown ONLY on uncertain/transport failures!
        if (ordinaryEntry) {
          if (isDefinitiveNonTransportError(error) && removeFn) {
            try {
              removeFn(wsId, [ordinaryEntry.command_id]);
            } catch {
              // Preserve primary dispatch error
            }
          } else if (markUnknownFn) {
            try {
              markUnknownFn(wsId);
            } catch {
              // Preserve primary dispatch error
            }
          }
        }
        throw error;
      }
      if (envelope?.json) {
        syncActionSnapshotToCommandJournal(envelope.json);
      }
    } else if (request.domain === "viewEditor") {
      const parsedIntent = safeJsonParse(request.intentJson);
      const expectedCommandId =
        parsedIntent?.kind === "save_as" && typeof parsedIntent.command_id === "string"
          ? parsedIntent.command_id
          : null;
      envelope = await serializeViewEditorOp(slot, async () => {
        if (slot.closed || !isHostOpen()) {
          throw makeHostError("SESSION_NOT_OPEN", "View editor session closed during dispatch");
        }
        let env;
        try {
          env = await slot.handle.dispatchJson(request.intentJson);
        } finally {
          await settleViewEditorSaveAsCheckpoint(slot, expectedCommandId);
        }
        return env;
      });
    } else {
      envelope = await slot.handle.dispatchJson(request.intentJson);
    }

    // P1-7: Drop stale session instance or out-of-order older revision BEFORE any side effects!
    if (
      !isHostOpen() ||
      slot.closed ||
      (coordinatorHandle && request.domain === "view"
        ? resolveCoordinatorViewSlot(request.handleId)
        : getActiveSlot(request.domain, request.handleId))?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, request.domain, effectiveHandleId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey(request.domain, effectiveHandleId)) ?? null;
    }

    let mediaStream;
    let thumbnailUrls;
    if (request.domain === "mediaStage") {
      mediaStream = syncMediaStageProtocolBinding(slot, envelope);
    } else if (request.domain === "thumbnails") {
      thumbnailUrls = currentThumbnailUrlsSnapshot();
    }

    const cursor = enqueueSnapshot(request.domain, effectiveHandleId, envelope, {
      slot,
      mediaStream,
      thumbnailUrls,
      flushImmediately: request.flushImmediately,
    });

    if (request.domain === "mediaStage") triggerMediaStageWorkDrain(slot);
    else if (request.domain === "thumbnails") triggerThumbnailWorkDrain(slot);
    else if (request.domain === "workspace") {
      if (coordinatorHandle) {
        await syncCoordinatorPanes();
        if (request.flushImmediately) flushSnapshots();
      } else {
        triggerWorkspaceWorkDrain(slot);
      }
    }

    return cursor;
  }

  function getSnapshot(domain, handleId) {
    assertUiDomain(domain);
    const key = snapshotKey(domain, handleId);
    const direct = latestSnapshots.get(key);
    if (direct) return direct;
    if (coordinatorHandle && domain === "view" && typeof handleId === "string") {
      const resolved = resolveCoordinatorViewSlot(handleId);
      if (resolved) {
        return latestSnapshots.get(snapshotKey("view", resolved.handleId)) ?? null;
      }
    }
    return null;
  }

  function getCapabilities() {
    return {
      connected: isHostOpen(),
      lifecycleState,
      connectionInstanceId,
      hostPolicy,
      saveAsLedgerRestoreFailed,
      portableManagementAttached: Boolean(portableManagementSlot),
      coordinatorAttached: Boolean(coordinatorHandle),
      portableManagementUnbacked,
      connection: currentConnectionMeta
        ? {
            mode: currentConnectionMeta.mode,
            workspaceId: currentConnectionMeta.workspaceId,
            nodeId: currentConnectionMeta.nodeId,
            readOnlyCeiling: currentConnectionMeta.readOnlyCeiling,
            portableManagementAttached: currentConnectionMeta.portableManagementAttached,
          }
        : null,
      capabilities: currentCapabilities,
      openPanes: {
        views: Array.from(views.keys()),
        mediaStages: Array.from(mediaStages.keys()),
        inspectors: Array.from(inspectors.keys()),
      },
    };
  }

  async function listPendingSaveAs() {
    assertOpenAndConnected();
    if (uiApp && typeof uiApp.exportPendingSaveAsLedgerJson === "function") {
      const parsed = safeJsonParse(uiApp.exportPendingSaveAsLedgerJson());
      if (parsed && Array.isArray(parsed.entries)) {
        return parsed.entries;
      }
    }
    if (!pendingSaveAsLedger) return [];
    const canonical = await pendingSaveAsLedger.readCanonical({ quarantineOnCorrupt: false });
    if (canonical.ok && canonical.parsed) {
      return canonical.parsed.entries;
    }
    const state = await pendingSaveAsLedger.read();
    return state.entries;
  }

  async function recordPendingSaveAs(rawEntry) {
    assertOpenAndConnected();
    if (saveAsLedgerRestoreFailed) {
      throw makeHostError(
        "LEDGER_RESTORE_FAILED",
        "Refusing to modify pending Save-As ledger after restore failure",
      );
    }
    if (uiApp && typeof uiApp.exportPendingSaveAsLedgerJson === "function") {
      await syncViewEditorSaveAsLedger();
      return listPendingSaveAs();
    }
    const entry = validatePendingSaveAsEntry(rawEntry);
    const result = await pendingSaveAsLedger.recordPending(entry);
    return result.entries;
  }

  async function clearPendingSaveAs(token = null) {
    assertOpenAndConnected();
    if (!pendingSaveAsLedger) return [];
    if (token == null) {
      await pendingSaveAsLedger.removeCanonical();
      saveAsLedgerRestoreFailed = false;
      return [];
    }
    const result = await pendingSaveAsLedger.markCompleted(String(token));
    return result.entries;
  }

  function disconnect() {
    return serializeLifecycle(async () => {
      if (lifecycleState !== "open") {
        return {
          clean: true,
          unsettledTasks: 0,
          releasedHandles: releasedHandlesCount,
          leakedHandles: trackedHandles.size,
          libraryReports: {},
          errors: [],
        };
      }
      return teardownConnection({ flushBeforeTeardown: true, finalClose: false });
    });
  }

  function close() {
    if (closePromise) return closePromise;
    // Immediately seal claim/dispatch gates synchronously before waiting on lifecycleQueue!
    lifecycleState = "closing";
    closePromise = serializeLifecycle(async () => {
      return teardownConnection({ flushBeforeTeardown: true, finalClose: true });
    });
    return closePromise;
  }

  return {
    connect,
    disconnect,
    close,
    attachRemoteSync,
    attachPairedManagement,
    openViewEditor,
    closeViewEditor,
    reconcilePendingSaveAs,
    computeWorkspaceLayout,
    openBatchView,
    setViewportAnchor,
    reloadViewDefinition,
    dispatchViewRowAction,
    openMediaFromView,
    openMediaSequenceFromView,
    lookupWorkRatingContext,
    reconcilePanes,
    reportPaneThumbnailRange,
    loadListColumnPreferences,
    saveListColumnPreferences,
    listPendingOrdinaryCommands,
    findPendingSaveAsByCommandId,
    requestThumbnail,
    openPaneSession,
    closePaneSession,
    dispatch,
    getSnapshot,
    getCapabilities,
    listPendingSaveAs,
    recordPendingSaveAs,
    clearPendingSaveAs,
    flushSnapshots,
    getStats: () => ({
      connected: isHostOpen(),
      lifecycleState,
      closing: lifecycleState === "closing",
      closed: lifecycleState === "closed",
      trackedHandles: trackedHandles.size,
      releasedHandles: releasedHandlesCount,
      inFlightClaims: inFlightClaims.size,
      inFlightManagementTasks: inFlightManagementTasks.size,
      inFlightThumbnailTasks: inFlightThumbnailTasks.size,
      portableManagementAttached: Boolean(portableManagementSlot),
      coordinatorAttached: Boolean(coordinatorHandle),
      commandJournalAttached: Boolean(commandJournalHandle),
      saveAsLedgerRestoreFailed,
      batchSeq,
    }),
  };
}
