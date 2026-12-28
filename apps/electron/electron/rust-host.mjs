/**
 * Electron main-process thin Rust FFI host driver.
 *
 * Architecture invariants:
 * - Single-root `TroveUiCoordinatorHandle` per open workspace instance via
 *   unconditional `uiApp.openCoordinator(null, null)` (zero standalone fallback
 *   handles, direct typed UniFFI N-API calls, Rust-only layout computation).
 * - Ordered `UiSnapshotEnvelope` frames (`instanceId`, `sequence`, `revision`,
 *   `viewRevision`, `pendingRevision`, `eventCursor`, `generation`, `json`) are
 *   consumed exclusively from Rust subscription streams (`observe*`,
 *   `observeViewRows`, `portableManagement.statesJson()`, `viewEditor.states()`),
 *   while all `dispatch_*` calls return pure `UiDispatchDecision` ONLY.
 * - Lossless `BigInt` / canonical `U64String` (`0..=u64::MAX`) end-to-end without
 *   53-bit `Number(...)` clamping.
 * - Real host-work directive execution (`WorkspaceWork`, `MediaStageWork`,
 *   `ThumbnailWork`) with full 4-tuple `(instance_id, session_id, generation, task_id)`
 *   validation and two-phase settlement (`acknowledgeWorkspaceWork`,
 *   `acknowledgeMediaStageWork`, `acknowledgeThumbnailBatch`).
 * - Single isolated SQLite client-state DB derived under `<root>/library-state/`
 *   from Rust's canonical `(backing_identity, workspace_id)` scope and owned
 *   exclusively by Rust `TroveUiApp` / `TroveUiCoordinatorHandle` (zero JS
 *   JSON file ledgers or atomic-file storage ports).
 * - Management wired strictly to Rust Connect (`openPortableManagementUnix`,
 *   `openPortableManagementPaired`, `openPortableManagementPairedLibrary`),
 *   unwrapping `UiSnapshotEnvelope` from `statesJson()` (zero host-claim or
 *   external callback fallbacks).
 */

import fs from "node:fs/promises";

import {
  CACHE_ROLES,
  ensureIsolatedCacheDir,
  resolveLibraryPersistencePaths,
} from "./cache-paths.mjs";
import {
  DEFAULT_SINGLETON_HANDLE_ID,
  assertUiDomain,
  createDispatchDecision,
  createSnapshotBatch,
  createSnapshotCursor,
  formatU64String,
  serializeHostError,
  snapshotKey,
  toU64BigInt,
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
  validateOpenViewEditorRequest,
  validateReloadViewDefinitionRequest,
  validateReportPaneThumbnailRangeRequest,
  validateRequestThumbnailRequest,
  validateSaveListColumnPreferencesRequest,
  validateSetViewportAnchorRequest,
} from "./ipc-contract.mjs";
import { DEFAULT_THUMB_MAX_ENTRY_BYTES } from "./media-protocol.mjs";
import { RowFrameReader } from "./row-frames.mjs";

const DEFAULT_COALESCE_MS = 16;
const MANAGEMENT_SUB_DOMAINS = Object.freeze(["subscriptions", "routes", "activity"]);
const MAX_WORK_COMPLETE_ATTEMPTS = 4;

function isUniffiCancelledError(error, UniffiErrorCtor) {
  if (!error || typeof error !== "object") return false;
  return (
    (Boolean(UniffiErrorCtor) && error instanceof UniffiErrorCtor && error.errorName === "UniffiCancelled") ||
    error.errorName === "UniffiCancelled" ||
    error.name === "AbortError" ||
    error.variant === "Closed" ||
    error.variant === "Cancelled"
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

/**
 * Normalize either a native UniFFI `UiSnapshotEnvelope` record (camelCase, `BigInt`)
 * or a serialized JSON `UiSnapshotEnvelope` string/object (snake_case, `U64String`)
 * with strict lossless `BigInt` counters.
 */
function normalizeSnapshotEnvelope(raw) {
  const obj = typeof raw === "string" ? JSON.parse(raw) : raw;
  if (!obj || typeof obj !== "object" || typeof obj.json !== "string") {
    throw new TypeError("Invalid UiSnapshotEnvelope: missing json payload");
  }
  const instanceId = obj.instanceId ?? obj.instance_id;
  if (typeof instanceId !== "string" || instanceId.length === 0) {
    throw new TypeError("Invalid UiSnapshotEnvelope: missing non-empty instance_id");
  }
  return {
    instanceId,
    sequence: toU64BigInt(obj.sequence ?? 0n),
    revision: toU64BigInt(obj.revision ?? 0n),
    viewRevision: toU64BigInt(obj.viewRevision ?? obj.view_revision ?? 0n),
    pendingRevision: toU64BigInt(obj.pendingRevision ?? obj.pending_revision ?? 0n),
    eventCursor: toU64BigInt(obj.eventCursor ?? obj.event_cursor ?? 0n),
    generation: toU64BigInt(obj.generation ?? 0n),
    json: obj.json,
  };
}

/**
 * Parse a pure Rust `UiDispatchDecision` JSON string or record into canonical IPC shape
 * with lossless `U64String` counters.
 */
function parseDispatchDecision(raw, fallbackInstanceId = "") {
  const obj = typeof raw === "string" ? JSON.parse(raw) : raw;
  if (!obj || typeof obj !== "object") {
    throw new TypeError("Invalid UiDispatchDecision payload");
  }
  const instanceId = obj.instanceId ?? obj.instance_id ?? fallbackInstanceId;
  return createDispatchDecision({
    admission: obj.admission ?? "applied",
    instanceId: typeof instanceId === "string" ? instanceId : fallbackInstanceId,
    sequence: obj.sequence ?? 0n,
    revision: obj.revision ?? 0n,
    viewRevision: obj.viewRevision ?? obj.view_revision ?? 0n,
    pendingRevision: obj.pendingRevision ?? obj.pending_revision ?? 0n,
    eventCursor: obj.eventCursor ?? obj.event_cursor ?? 0n,
    factsJson: Array.isArray(obj.factsJson)
      ? obj.factsJson
      : Array.isArray(obj.facts_json)
        ? obj.facts_json
        : [],
  });
}

/**
 * Extract pure `UiDispatchDecision` metadata from a `TroveUiViewEditor` envelope return
 * without ever feeding the envelope's `json` payload into UI state (streams own rendering).
 */
function decisionFromEditorEnvelope(rawEnvelope, fallbackInstanceId = "") {
  const env = normalizeSnapshotEnvelope(rawEnvelope);
  const ack = safeJsonParse(rawEnvelope?.decisionJson ?? rawEnvelope?.decision_json);
  const factsJson = Array.isArray(ack?.facts)
    ? ack.facts.map((f) => (typeof f === "string" ? f : JSON.stringify(f)))
    : [];
  return createDispatchDecision({
    admission: typeof ack?.admission === "string" ? ack.admission : "applied",
    instanceId: env.instanceId || fallbackInstanceId,
    sequence: env.sequence,
    revision: env.revision,
    viewRevision: ack?.view_revision ?? env.viewRevision,
    pendingRevision: ack?.pending_revision ?? env.pendingRevision,
    eventCursor: env.eventCursor,
    factsJson,
  });
}

/**
 * Parse a full 4-tuple host work identity `(instanceId, sessionId, generation: BigInt, taskId: BigInt)`.
 */
function parseHostTaskRef(item) {
  if (!item || typeof item !== "object") {
    throw new TypeError("Host work directive item must be an object");
  }
  const instanceId = item.instance_id ?? item.instanceId;
  const sessionId = item.session_id ?? item.sessionId;
  const rawGeneration = item.generation;
  const rawTaskId = item.task_id ?? item.taskId;
  if (typeof instanceId !== "string" || instanceId.length === 0) {
    throw new TypeError("Host work directive missing non-empty 4-tuple instance_id");
  }
  if (typeof sessionId !== "string" || sessionId.length === 0) {
    throw new TypeError("Host work directive missing non-empty 4-tuple session_id");
  }
  return {
    instanceId,
    sessionId,
    generation: toU64BigInt(rawGeneration),
    taskId: toU64BigInt(rawTaskId),
  };
}

function taskRefKey(ref) {
  return `${ref.instanceId}\0${ref.sessionId}\0${ref.generation.toString(10)}\0${ref.taskId.toString(10)}`;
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
  if (report.capture && typeof report.capture === "object") {
    checkErrs(`${label}.capture`, report.capture);
  }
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

/**
 * Two-phase 4-tuple host-work completion & reconciliation helper shared across
 * Workspace, MediaStage, and Thumbnail host directives.
 *
 * Handles `"busy"` and lost-receipt errors via `reconcile()` + `disposition()` +
 * explicit 4-tuple `acknowledge()`.
 */
async function settleFourTupleHostWork({
  taskRef,
  replyJson,
  completeTwoPhase,
  acknowledge,
  disposition,
  reconcile,
  closing = false,
  deferAck = false,
}) {
  const ackedKeys = new Set();
  const ackOne = (ref) => {
    if (!ref || ref.instanceId !== taskRef.instanceId) return;
    const key = taskRefKey(ref);
    if (ackedKeys.has(key)) return;
    ackedKeys.add(key);
    try {
      acknowledge(ref);
    } catch {
      // Ignore acknowledge failure if session closed concurrently.
    }
  };

  const selfKey = taskRefKey(taskRef);

  const reconcileAndAck = async () => {
    let state = null;
    let disp = null;
    let ackedSelf = false;
    if (typeof reconcile === "function") {
      try {
        state = await reconcile();
      } catch {
        // Ignore reconcile error if already closed.
      }
    }
    if (typeof disposition === "function") {
      try {
        disp = disposition(taskRef);
      } catch {
        disp = null;
      }
    }
    if (Array.isArray(state?.unacknowledged)) {
      for (const pending of state.unacknowledged) {
        if (pending?.instanceId !== taskRef.instanceId) continue;
        const isSelf = taskRefKey(pending) === selfKey;
        if (closing && typeof disposition === "function") {
          try {
            const d = isSelf ? disp : disposition(pending);
            if (d === "Retired" || d === "Accepted" || d === "Duplicate") {
              ackOne(pending);
              if (isSelf) ackedSelf = true;
            }
          } catch {
            ackOne(pending);
            if (isSelf) ackedSelf = true;
          }
        } else {
          ackOne(pending);
          if (isSelf) ackedSelf = true;
        }
      }
    }
    return { state, disp, ackedSelf };
  };

  for (let attempt = 0; attempt < MAX_WORK_COMPLETE_ATTEMPTS; attempt += 1) {
    let rawDecision;
    try {
      rawDecision = await completeTwoPhase(taskRef, replyJson);
    } catch (err) {
      const { disp, ackedSelf } = await reconcileAndAck();
      if (ackedSelf || disp === "Accepted" || disp === "Duplicate" || disp === "Retired") {
        if (!deferAck) ackOne(taskRef);
        return { settled: true, disposition: disp, needsAck: deferAck && !ackedSelf };
      }
      if (disp === "Outstanding" && attempt + 1 < MAX_WORK_COMPLETE_ATTEMPTS) {
        continue;
      }
      throw err;
    }

    const decision = parseDispatchDecision(rawDecision, taskRef.instanceId);
    if (decision.admission === "applied") {
      if (!deferAck) ackOne(taskRef);
      return { settled: true, decision, needsAck: deferAck };
    }
    if (decision.admission === "busy") {
      const { disp, ackedSelf } = await reconcileAndAck();
      if (ackedSelf || disp === "Accepted" || disp === "Duplicate" || disp === "Retired") {
        if (!deferAck) ackOne(taskRef);
        return { settled: true, decision, disposition: disp, needsAck: deferAck && !ackedSelf };
      }
      if (attempt + 1 < MAX_WORK_COMPLETE_ATTEMPTS) {
        await Promise.resolve();
        continue;
      }
      return { settled: false, decision, disposition: disp, needsAck: false };
    }
    if (decision.admission === "stale" || decision.admission === "unknown_task") {
      return { settled: false, decision, needsAck: false };
    }
    return { settled: false, decision, needsAck: false };
  }
  return { settled: false, needsAck: false };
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
  thumbnailDecoder = null,
  onWorkspaceHostWork = null,
  onMediaStageHostWork = null,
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
  let appStatusRevision = 0n;

  let primaryLibrary = null;
  let remoteSyncLibrary = null;
  let pairedManagementLibrary = null;
  let uiApp = null;
  let coordinatorHandle = null;
  let coordReconcileQueue = Promise.resolve();
  const coordViewPaneBySessionId = new Map();
  const coordViewSessionByPaneId = new Map();
  let currentConnectionMeta = null;
  let currentCapabilities = null;

  // Unified Rust Connect TroveUiPortableManagement handle (UDS / paired HTTPS only).
  let portableManagementSlot = null;
  let portableManagementUnbacked = false;
  const closedPortableManagementInstanceIds = new Set();

  /** @type {Map<string, any>} */
  const singletons = new Map();
  /** @type {Map<string, any>} */
  const views = new Map();
  /** @type {Map<string, any>} */
  const mediaStages = new Map();
  /** @type {Map<string, any>} */
  const inspectors = new Map();

  // Real Main-Process pane audio state updated by WorkspaceWork / MediaStageWork directives.
  const paneAudioStates = new Map();

  // Snapshot coalescing & lossless revision tracking.
  const lastSignatureByKey = new Map();
  const latestSnapshots = new Map();
  const pendingUpdates = new Map();
  let batchSeq = 0;
  let flushTimer = null;

  // Thumbnail host work execution & lightweight URL registry.
  /** @type {Map<string, any>} */
  const inFlightThumbnailTasks = new Map();
  const handledThumbnailTaskKeys = new Set();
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
    if (domain === "view") return resolveCoordinatorViewSlot(handleId);
    if (domain === "mediaStage") return mediaStages.get(handleId) ?? null;
    if (domain === "inspector") {
      return handleId && handleId !== DEFAULT_SINGLETON_HANDLE_ID
        ? (inspectors.get(handleId) ?? null)
        : (inspectors.values().next().value ?? null);
    }
    if (portableManagementSlot && MANAGEMENT_SUB_DOMAINS.includes(domain)) {
      return portableManagementSlot;
    }
    return singletons.get(domain) ?? null;
  }

  /**
   * Strict ordered envelope filter: verifies active slot, exact Rust `instanceId`,
   * and lossless monotonic `BigInt` revision (ZERO arrival-order or media-specific hacks).
   */
  function isSlotEnvelopeCurrent(slot, domain, handleId, envelope) {
    if (!slot || slot.closed || !envelope || typeof envelope.json !== "string") {
      return false;
    }
    const active = getActiveSlot(domain, handleId);
    if (active && active.sessionInstanceId !== slot.sessionInstanceId) {
      return false;
    }
    if (slot.instanceId && envelope.instanceId !== slot.instanceId) {
      return false;
    }
    if (slot.lastAcceptedRevision !== null && envelope.revision < slot.lastAcceptedRevision) {
      return false;
    }
    return true;
  }

  function enqueueSnapshot(
    domain,
    handleId,
    rawEnvelope,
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
    if (!rawEnvelope || typeof rawEnvelope.json !== "string") return null;
    const envelope = normalizeSnapshotEnvelope(rawEnvelope);

    if (slot) {
      if (!isSlotEnvelopeCurrent(slot, domain, handleId, envelope)) {
        return null;
      }
      if (!slot.instanceId) {
        slot.instanceId = envelope.instanceId;
      }
      if (slot.lastAcceptedRevision === null || envelope.revision > slot.lastAcceptedRevision) {
        slot.lastAcceptedRevision = envelope.revision;
      }
      slot.lastEnvelopeMeta = {
        instanceId: envelope.instanceId,
        sequence: envelope.sequence,
        revision: envelope.revision,
        viewRevision: envelope.viewRevision,
        pendingRevision: envelope.pendingRevision,
        eventCursor: envelope.eventCursor,
        generation: envelope.generation,
      };
    }

    const key = snapshotKey(domain, handleId);
    const sessionInstanceId =
      explicitSessionInstanceId !== null
        ? explicitSessionInstanceId
        : slot
          ? slot.sessionInstanceId
          : connectionInstanceId;
    const mediaSig = mediaStream
      ? `${mediaStream.handleId}:${mediaStream.url}:${mediaStream.mediaGeneration ?? ""}`
      : "";
    const thumbSig = thumbnailUrls ? JSON.stringify(thumbnailUrls) : "";
    const sig = [
      sessionInstanceId,
      envelope.instanceId,
      envelope.sequence.toString(10),
      envelope.revision.toString(10),
      envelope.viewRevision.toString(10),
      envelope.pendingRevision.toString(10),
      envelope.eventCursor.toString(10),
      envelope.generation.toString(10),
      envelope.json,
      mediaSig,
      thumbSig,
    ].join("\0");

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
      instanceId: envelope.instanceId,
      sessionInstanceId,
      sequence: envelope.sequence,
      generation: envelope.generation,
      revision: envelope.revision,
      viewRevision: envelope.viewRevision,
      pendingRevision: envelope.pendingRevision,
      eventCursor: envelope.eventCursor,
      payloadJson: envelope.json,
      emittedAtMs,
      mediaStream,
      thumbnailUrls,
    });
    latestSnapshots.set(key, fullCursor);

    // Send compact `rowPatch` over IPC only when no older un-flushed update for the same
    // key is queued; otherwise coalesce to the full materialized snapshot.
    const outboundCursor =
      rowPatch && headerJson && !pendingUpdates.has(key)
        ? createSnapshotCursor({
            domain,
            handleId,
            instanceId: envelope.instanceId,
            sessionInstanceId,
            sequence: envelope.sequence,
            generation: envelope.generation,
            revision: envelope.revision,
            viewRevision: envelope.viewRevision,
            pendingRevision: envelope.pendingRevision,
            eventCursor: envelope.eventCursor,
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
    return fullCursor;
  }

  function publishAppSnapshot(targetStatusJson, { flushImmediately = false } = {}) {
    const parsed = safeJsonParse(targetStatusJson);
    if (parsed) {
      currentCapabilities = parsed;
    }
    appStatusRevision += 1n;
    return enqueueSnapshot(
      "app",
      DEFAULT_SINGLETON_HANDLE_ID,
      {
        instanceId: `app-${connectionInstanceId}`,
        sequence: appStatusRevision,
        revision: appStatusRevision,
        viewRevision: appStatusRevision,
        pendingRevision: 0n,
        eventCursor: 0n,
        generation: 0n,
        json: targetStatusJson,
      },
      { flushImmediately },
    );
  }

  /**
   * Bind `coordinatorHandle.activeMediaForInstance(paneId, instanceId, mediaGeneration)` to
   * `trove-media://media/...` using lossless `BigInt` generation comparison.
   */
  function syncMediaStageProtocolBinding(slot, envelope) {
    if (!slot || slot.closed || slot.stopping || slot.closing || !coordinatorHandle) {
      return null;
    }
    const parsed = safeJsonParse(envelope?.json);
    const rawActiveGen = parsed?.active_media_generation ?? null;
    const rawMediaGen = parsed?.media_generation ?? null;
    const currentTarget = parsed?.current_target ?? null;

    const clearStaleBinding = () => {
      if (slot.boundMedia) {
        slot.boundMedia = null;
        void mediaProtocol.unregisterPane(slot.handleId);
      }
    };

    if (rawActiveGen === null && currentTarget === null) {
      clearStaleBinding();
      return null;
    }

    if (rawActiveGen === null || rawMediaGen === null) {
      clearStaleBinding();
      return null;
    }

    let activeUiGen;
    let mediaGen;
    try {
      activeUiGen = toU64BigInt(rawActiveGen);
      mediaGen = toU64BigInt(rawMediaGen);
    } catch {
      clearStaleBinding();
      return null;
    }
    if (activeUiGen !== mediaGen) {
      clearStaleBinding();
      return null;
    }

    if (slot.boundMedia?.activeMediaGeneration === activeUiGen) {
      return slot.boundMedia.descriptor;
    }

    let mediaHandle = null;
    try {
      mediaHandle = coordinatorHandle.activeMediaForInstance(
        slot.paneId,
        slot.instanceId,
        activeUiGen,
      );
    } catch {
      clearStaleBinding();
      return null;
    }
    if (!mediaHandle) {
      clearStaleBinding();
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

    // Media protocol queries `mediaSession.snapshot().generation` directly (never conflated with UI generation).
    const registered = mediaProtocol.registerMedia({
      paneId: slot.handleId,
      mediaHandle,
      contentType: mediaType,
      sizeBytes: fileSize,
      etag: fileHash ? `"${fileHash}"` : undefined,
      mediaGeneration: formatU64String(activeUiGen),
    });

    const descriptor = {
      url: registered.url,
      handleId: registered.handleId,
      contentType: registered.contentType,
      sizeBytes: registered.sizeBytes,
      etag: registered.etag,
      ...(registered.mediaGeneration !== undefined
        ? { mediaGeneration: registered.mediaGeneration }
        : {}),
    };

    slot.boundMedia = {
      activeMediaGeneration: activeUiGen,
      descriptor,
    };
    return descriptor;
  }

  /**
   * Consume real Rust coordinator `MediaStageWork` directives (`retire_native_media`,
   * `stop_audio`, `release_surfaces`, `await_backend_close`) with full 4-tuple
   * `(instance_id, session_id, generation, task_id)` two-phase settlement.
   * Remains active during `coordinatorHandle.close()` until the barrier finishes!
   */
  function triggerMediaStageWorkDrain(slot, { closing = false } = {}) {
    const coord = slot?.coordinator ?? coordinatorHandle;
    if (!slot || slot.domain !== "mediaStage" || slot.workConsumerStopped || !coord) return;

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
            raw = coord.mediaStagePendingWorkJson(slot.paneId);
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items) || items.length === 0) continue;

          for (const item of items) {
            const work = item?.work;
            if (!work || typeof work !== "object") continue;

            let taskRef;
            try {
              taskRef = parseHostTaskRef(item);
            } catch {
              continue;
            }
            if (slot.instanceId && taskRef.instanceId !== slot.instanceId) {
              continue;
            }
            const taskKey = taskRefKey(taskRef);
            if (slot.handledWorkTaskKeys.has(taskKey)) continue;
            slot.handledWorkTaskKeys.add(taskKey);

            const kind = work.kind;
            let reply = null;

            const runHook = async (unregister) => {
              if (unregister) {
                slot.boundMedia = null;
                await mediaProtocol.unregisterPane(slot.handleId);
              }
              if (typeof onMediaStageHostWork === "function") {
                await onMediaStageHostWork({
                  paneId: slot.paneId,
                  taskRef,
                  taskId: taskRef.taskId,
                  work,
                });
              }
            };

            if (kind === "retire_native_media") {
              let retireErr = null;
              try {
                await runHook(true);
              } catch (err) {
                retireErr = err?.message ?? String(err);
              }
              reply = {
                kind: "native_media_retired",
                generation: formatU64String(toU64BigInt(work.generation)),
                ...(retireErr ? { error: retireErr } : {}),
              };
            } else if (kind === "stop_audio") {
              let workErr = null;
              try {
                const prevAudio = paneAudioStates.get(slot.paneId) ?? { volume: 1 };
                paneAudioStates.set(slot.paneId, { ...prevAudio, effectiveMuted: true });
                await runHook(false);
              } catch (err) {
                workErr = { code: "internal", message: err?.message ?? String(err) };
              }
              reply = { kind: "audio_stopped", error: workErr };
            } else if (kind === "release_surfaces") {
              let workErr = null;
              try {
                await runHook(true);
              } catch (err) {
                workErr = { code: "internal", message: err?.message ?? String(err) };
              }
              reply = { kind: "surfaces_released", error: workErr };
            } else if (kind === "await_backend_close") {
              let workErr = null;
              try {
                await runHook(true);
              } catch (err) {
                workErr = { code: "internal", message: err?.message ?? String(err) };
              }
              reply = {
                kind: "backend_closed",
                acknowledged: workErr === null,
                error: workErr,
              };
            }

            if (reply) {
              try {
                await settleFourTupleHostWork({
                  taskRef,
                  replyJson: JSON.stringify(reply),
                  completeTwoPhase: (ref, json) =>
                    coord.completeMediaStageWorkTwoPhaseJson(slot.paneId, ref, json),
                  acknowledge: (ref) => coord.acknowledgeMediaStageWork(slot.paneId, ref),
                  disposition: (ref) => coord.mediaStageWorkDisposition(slot.paneId, ref),
                  reconcile: () => coord.reconcileMediaStageWork(slot.paneId),
                  closing: closing || slot.closing,
                });
              } catch (err) {
                if (!slot.closed && !isUniffiCancelledError(err, UniffiErrorCtor)) {
                  slot.workErrors.push(
                    `mediaStage(${slot.paneId}).completeWork: ${err?.message ?? String(err)}`,
                  );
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

    const expectedSizeBig = toU64BigInt(request?.expected_size ?? request?.expectedSize ?? 0);
    if (expectedSizeBig <= 0n || expectedSizeBig > BigInt(DEFAULT_THUMB_MAX_ENTRY_BYTES)) {
      throw makeHostError(
        "INVALID_INPUT",
        `Thumbnail source size (${expectedSizeBig.toString(10)}) exceeds bounded thumbnail cap`,
      );
    }
    const expectedSize = Number(expectedSizeBig);

    const mediaHandle = await opener({
      itemId: request.file_id,
      entryId: request.file_id,
      displayName: request.file_id,
      expectedHash: request.key.file_hash,
      expectedSize: expectedSizeBig,
      mediaType: "image/webp",
    });

    let mediaSession = null;
    let task = null;
    let buffer = null;
    try {
      mediaSession = mediaHandle.media();
      const gen = toU64BigInt(mediaSession.snapshot?.()?.generation ?? 1n);
      task = mediaSession.readAt(gen, 0n, expectedSize, "AdjacentPrefetch");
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

  /**
   * Consume real Rust coordinator `ThumbnailWork` directives (`decode_thumbnail`,
   * `release_lease`, `evict_cache_entry`) with full 4-tuple validation and two-phase
   * `acknowledgeThumbnailBatch` settlement.
   */
  function triggerThumbnailWorkDrain(slot, { closing = false } = {}) {
    const coord = slot?.coordinator ?? coordinatorHandle;
    if (!slot || slot.domain !== "thumbnails" || slot.closed || slot.workConsumerStopped || !coord) {
      return;
    }
    if (!closing && (!isHostOpen() || slot.stopping)) return;
    if (thumbnailDrainRunning) {
      thumbnailDrainQueued = true;
      return;
    }

    thumbnailDrainRunning = true;
    const drainPromise = (async () => {
      try {
        do {
          thumbnailDrainQueued = false;
          if (slot.closed || slot.workConsumerStopped) break;
          if (!closing && (!isHostOpen() || slot.stopping)) break;

          let raw;
          try {
            raw = coord.thumbnailsPendingWorkJson();
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items)) continue;
          const batchAckTasks = [];

          for (const item of items) {
            const work = item?.work;
            if (!work || typeof work !== "object") continue;

            let taskRef;
            try {
              taskRef = parseHostTaskRef(item);
            } catch {
              continue;
            }
            if (slot.instanceId && taskRef.instanceId !== slot.instanceId) {
              continue;
            }
            const taskKey = taskRefKey(taskRef);
            if (handledThumbnailTaskKeys.has(taskKey)) continue;
            handledThumbnailTaskKeys.add(taskKey);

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
                const outcome = await settleFourTupleHostWork({
                  taskRef,
                  replyJson,
                  completeTwoPhase: (ref, json) => coord.completeThumbnailWorkJson(ref, json),
                  acknowledge: (ref) => coord.acknowledgeThumbnailBatch([ref]),
                  disposition: (ref) => coord.thumbnailsWorkDisposition(ref),
                  reconcile: () => coord.reconcileThumbnailsWork(),
                  closing: closing || slot.closing,
                  deferAck: true,
                });
                if (outcome.needsAck) {
                  batchAckTasks.push(taskRef);
                }
              } catch (err) {
                if (!slot.closed && !isUniffiCancelledError(err, UniffiErrorCtor)) {
                  slot.workErrors.push(
                    `thumbnails.completeWork(${work.kind}): ${err?.message ?? String(err)}`,
                  );
                  emitHostError(err, { domain: "thumbnails", phase: "completeThumbnailWork" });
                }
              }
            } else if (work.kind === "decode_thumbnail") {
              const workGenStr = formatU64String(toU64BigInt(work.generation));
              if (closing || slot.closing) {
                try {
                  await coord.completeThumbnailWorkJson(
                    taskRef,
                    JSON.stringify({
                      kind: "decode_failed",
                      key: work.request?.key,
                      generation: workGenStr,
                      error: { code: "cancelled", message: "thumbnail session closing" },
                    }),
                  );
                } catch {}
                continue;
              }
              const abortController = new AbortController();
              const promise = (async () => {
                try {
                  const decoded = await (thumbnailDecoder || defaultDecodeThumbnail)({
                    viewportId: work.viewport_id,
                    generation: toU64BigInt(work.generation),
                    priority: work.priority,
                    request: work.request,
                    key: work.request?.key,
                    signal: abortController.signal,
                  });
                  if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) {
                    return;
                  }
                  const bytes =
                    decoded?.bytes instanceof Uint8Array
                      ? decoded.bytes
                      : new Uint8Array(decoded?.bytes ?? []);
                  const cacheKey = canonicalThumbnailCacheKey(work.request?.key);
                  if (!cacheKey) throw new Error("Thumbnail work is missing valid key");
                  const registered = mediaProtocol.registerThumbnail({
                    key: cacheKey,
                    bytes,
                    contentType: decoded?.contentType || "image/webp",
                    etag: work.request?.key?.file_hash,
                  });
                  thumbnailUrlsByKey.set(cacheKey, registered.url);
                  const decodedBytes =
                    typeof decoded?.decodedBytes === "number" && Number.isSafeInteger(decoded.decodedBytes)
                      ? decoded.decodedBytes
                      : bytes.byteLength;
                  await coord.completeThumbnailWorkJson(
                    taskRef,
                    JSON.stringify({
                      kind: "decoded",
                      key: work.request.key,
                      generation: workGenStr,
                      lease_id: `thumb-lease-${nextThumbLeaseSeq++}`,
                      decoded_bytes: decodedBytes,
                      cache_bytes: bytes.byteLength,
                    }),
                  );
                } catch (err) {
                  if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) {
                    return;
                  }
                  try {
                    await coord.completeThumbnailWorkJson(
                      taskRef,
                      JSON.stringify({
                        kind: "decode_failed",
                        key: work.request?.key,
                        generation: workGenStr,
                        error: {
                          code: "internal",
                          message: serializeHostError(err, { domain: "thumbnails" }).message,
                        },
                      }),
                    );
                  } catch {}
                } finally {
                  inFlightThumbnailTasks.delete(taskRef.taskId.toString(10));
                }
              })();
              inFlightThumbnailTasks.set(taskRef.taskId.toString(10), {
                taskRef,
                abortController,
                promise,
              });
            }
          }

          if (batchAckTasks.length > 0) {
            try {
              coord.acknowledgeThumbnailBatch(batchAckTasks);
            } catch (err) {
              if (!slot.closed && !isUniffiCancelledError(err, UniffiErrorCtor)) {
                slot.workErrors.push(
                  `thumbnails.acknowledgeBatch: ${err?.message ?? String(err)}`,
                );
                emitHostError(err, { domain: "thumbnails", phase: "acknowledgeThumbnailBatch" });
              }
            }
          }
        } while (
          thumbnailDrainQueued &&
          !slot.closed &&
          !slot.workConsumerStopped &&
          (closing || slot.closing || (isHostOpen() && !slot.stopping))
        );
      } finally {
        thumbnailDrainRunning = false;
      }
    })();
    slot.thumbWorkDrainPromise = drainPromise;
  }

  /**
   * Execute a single real `WorkspaceWork` directive (ZERO fabricated auto-reply shortcut!)
   * and return its serialized `WorkspaceReply` JSON.
   */
  async function executeWorkspaceDirective(coord, taskRef, work, { closing = false } = {}) {
    const kind = typeof work?.kind === "string" ? work.kind : "";
    const toUiErr = (err) => ({
      code: "internal",
      message: serializeHostError(err, { domain: "workspace" }).message,
    });

    if (kind === "apply_audio_state") {
      let errObj = null;
      try {
        paneAudioStates.set(work.pane_id, {
          volume: typeof work.volume === "number" ? work.volume : 1,
          effectiveMuted: Boolean(work.effective_muted),
        });
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "apply_audio_state",
        target: work.pane_id,
        error: errObj,
      });
    }

    if (kind === "mute_audio_pane") {
      let errObj = null;
      try {
        const prev = paneAudioStates.get(work.pane_id) ?? { volume: 1 };
        paneAudioStates.set(work.pane_id, { ...prev, effectiveMuted: true });
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "mute_audio_pane",
        target: work.pane_id,
        error: errObj,
      });
    }

    if (kind === "pause_media_pane") {
      let errObj = null;
      try {
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
        const stageSlot = mediaStages.get(work.pane_id);
        if (!closing && stageSlot && !stageSlot.closed && !stageSlot.closing && isHostOpen()) {
          const cur = safeJsonParse(latestSnapshots.get(snapshotKey("mediaStage", work.pane_id))?.payloadJson);
          if (cur?.playback_intent !== "paused") {
            await coord.dispatchMediaStageJson(work.pane_id, JSON.stringify({ kind: "pause" }));
          }
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "pause_media_pane",
        target: work.pane_id,
        error: errObj,
      });
    }

    if (kind === "resume_media_pane") {
      let errObj = null;
      try {
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
        const stageSlot = mediaStages.get(work.pane_id);
        if (!closing && stageSlot && !stageSlot.closed && !stageSlot.closing && isHostOpen()) {
          const cur = safeJsonParse(latestSnapshots.get(snapshotKey("mediaStage", work.pane_id))?.payloadJson);
          if (cur?.playback_intent !== "playing") {
            await coord.dispatchMediaStageJson(work.pane_id, JSON.stringify({ kind: "play" }));
          }
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "resume_media_pane",
        target: work.pane_id,
        error: errObj,
      });
    }

    if (kind === "stop_audio_track") {
      let errObj = null;
      try {
        paneAudioStates.delete(work.pane_id);
        const stageSlot = mediaStages.get(work.pane_id);
        if (stageSlot) {
          stageSlot.boundMedia = null;
        }
        await mediaProtocol.unregisterPane(work.pane_id);
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "stop_audio_track",
        target: work.pane_id,
        error: errObj,
      });
    }

    if (kind === "clone_view_session") {
      let errObj = null;
      try {
        if (!closing && isHostOpen()) {
          await syncCoordinatorPanes();
        }
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "clone_view_session",
        target: work.to_session_id,
        error: errObj,
      });
    }

    if (kind === "open_media_in_pane") {
      let errObj = null;
      try {
        if (!closing && isHostOpen()) {
          await syncCoordinatorPanes();
        }
        if (typeof onWorkspaceHostWork === "function") {
          await onWorkspaceHostWork({ taskRef, work });
        }
      } catch (err) {
        errObj = toUiErr(err);
      }
      return JSON.stringify({
        kind: "directive_completed",
        directive_kind: "open_media_in_pane",
        target: work.pane_id,
        error: errObj,
      });
    }

    if (kind === "drain_tab_resources") {
      // Coordinator owns `TabDrained` settlement exclusively inside Rust `reconcile_panes`.
      // Execute concrete host resource cleanup & pane reconciliation WITHOUT swallowing errors
      // and NEVER fabricate a `tab_drained` completion back to Rust!
      const cleanupErrors = [];
      for (const paneId of work.media_pane_ids ?? []) {
        paneAudioStates.delete(paneId);
        const stageSlot = mediaStages.get(paneId);
        if (stageSlot) {
          stageSlot.boundMedia = null;
        }
        try {
          await mediaProtocol.unregisterPane(paneId);
        } catch (err) {
          cleanupErrors.push(`unregisterPane(${paneId}): ${err?.message ?? String(err)}`);
        }
        if (stageSlot) {
          triggerMediaStageWorkDrain(stageSlot, { closing: true });
          try {
            await stageSlot.mediaWorkDrainPromise;
          } catch (err) {
            cleanupErrors.push(`mediaStageWorkDrain(${paneId}): ${err?.message ?? String(err)}`);
          }
        }
      }
      if (!closing && isHostOpen()) {
        try {
          await syncCoordinatorPanes();
        } catch (err) {
          cleanupErrors.push(`syncCoordinatorPanes: ${err?.message ?? String(err)}`);
        }
      }
      if (typeof onWorkspaceHostWork === "function") {
        try {
          await onWorkspaceHostWork({ taskRef, work });
        } catch (err) {
          cleanupErrors.push(`onWorkspaceHostWork(drain_tab_resources): ${err?.message ?? String(err)}`);
        }
      }
      if (cleanupErrors.length > 0) {
        throw makeHostError("WORKSPACE_DRAIN_FAILED", cleanupErrors.join("; "));
      }
      return null;
    }

    if (kind === "drain_all_sessions") {
      // Coordinator owns `AllSessionsDrained` settlement exclusively inside Rust `close()`.
      // Execute concrete host resource cleanup WITHOUT swallowing errors and NEVER fabricate
      // an `all_sessions_drained` completion back to Rust!
      const cleanupErrors = [];
      paneAudioStates.clear();
      try {
        await mediaProtocol.revokeAll();
      } catch (err) {
        cleanupErrors.push(`mediaProtocol.revokeAll: ${err?.message ?? String(err)}`);
      }
      try {
        await drainInFlightThumbnailTasks();
      } catch (err) {
        cleanupErrors.push(`drainInFlightThumbnailTasks: ${err?.message ?? String(err)}`);
      }
      for (const stageSlot of mediaStages.values()) {
        triggerMediaStageWorkDrain(stageSlot, { closing: true });
        try {
          await stageSlot.mediaWorkDrainPromise;
        } catch (err) {
          cleanupErrors.push(
            `mediaStageWorkDrain(${stageSlot.paneId}): ${err?.message ?? String(err)}`,
          );
        }
      }
      const thumbSlot = singletons.get("thumbnails");
      if (thumbSlot) {
        triggerThumbnailWorkDrain(thumbSlot, { closing: true });
        try {
          await thumbSlot.thumbWorkDrainPromise;
        } catch (err) {
          cleanupErrors.push(`thumbnailWorkDrain: ${err?.message ?? String(err)}`);
        }
      }
      if (typeof onWorkspaceHostWork === "function") {
        try {
          await onWorkspaceHostWork({ taskRef, work });
        } catch (err) {
          cleanupErrors.push(`onWorkspaceHostWork(drain_all_sessions): ${err?.message ?? String(err)}`);
        }
      }
      if (cleanupErrors.length > 0) {
        throw makeHostError("WORKSPACE_DRAIN_FAILED", cleanupErrors.join("; "));
      }
      return null;
    }

    return null;
  }

  /**
   * Consume real Rust coordinator `WorkspaceWork` directives with full 4-tuple
   * validation and two-phase `completeWorkspaceWorkTwoPhaseJson` -> `acknowledgeWorkspaceWork`.
   */
  function triggerWorkspaceWorkDrain(slot, { closing = false } = {}) {
    const coord = slot?.coordinator ?? coordinatorHandle;
    if (!slot || slot.domain !== "workspace" || slot.closed || slot.workConsumerStopped || !coord) {
      return;
    }
    if (!closing && (!isHostOpen() || slot.stopping)) {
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
            raw = coord.workspacePendingWorkJson();
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items)) continue;

          for (const item of items) {
            const work = item?.work;
            if (!work || typeof work !== "object") continue;

            let taskRef;
            try {
              taskRef = parseHostTaskRef(item);
            } catch {
              continue;
            }
            if (slot.instanceId && taskRef.instanceId !== slot.instanceId) {
              continue;
            }
            const taskKey = taskRefKey(taskRef);
            if (slot.handledWorkTaskKeys.has(taskKey)) continue;
            slot.handledWorkTaskKeys.add(taskKey);

            let replyJson;
            try {
              replyJson = await executeWorkspaceDirective(coord, taskRef, work, {
                closing: closing || slot.closing,
              });
            } catch (err) {
              slot.workErrors.push(
                `workspace.executeDirective(${work.kind ?? "unknown"}): ${err?.message ?? String(err)}`,
              );
              if (!slot.closed) {
                emitHostError(err, { domain: "workspace", phase: "executeWorkspaceDirective" });
              }
              continue;
            }
            if (!replyJson || work.kind === "drain_tab_resources" || work.kind === "drain_all_sessions") {
              continue;
            }

            try {
              await settleFourTupleHostWork({
                taskRef,
                replyJson,
                completeTwoPhase: (ref, json) => coord.completeWorkspaceWorkTwoPhaseJson(ref, json),
                acknowledge: (ref) => coord.acknowledgeWorkspaceWork(ref),
                disposition: (ref) => coord.workspaceWorkDisposition(ref),
                reconcile: () => coord.reconcileWorkspaceWork(),
                closing: closing || slot.closing,
              });
            } catch (err) {
              if (!slot.closed && !isUniffiCancelledError(err, UniffiErrorCtor)) {
                slot.workErrors.push(
                  `workspace.completeWork(${work.kind ?? "unknown"}): ${err?.message ?? String(err)}`,
                );
                emitHostError(err, { domain: "workspace", phase: "completeWorkspaceWork" });
              }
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
    const rawTaskId = payload?.task_id ?? payload?.taskId;
    if (rawTaskId === undefined || rawTaskId === null) return;
    let key;
    try {
      key = toU64BigInt(rawTaskId).toString(10);
    } catch {
      return;
    }
    const task = inFlightThumbnailTasks.get(key);
    if (task && !task.abortController.signal.aborted) {
      task.abortController.abort("thumbnail_cancelled");
    }
  }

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
   * Unwrap an ordered `UiSnapshotEnvelope` from `TroveUiPortableManagement`
   * (`snapshotEnvelope()` or `statesJson()` stream) and project `subscriptions`,
   * `routes`, and `activity` preserving the exact Rust `instanceId` and lossless
   * `BigInt` ordering counters.
   */
  function publishPortableManagementEnvelope(slot, rawEnvelope, { flushImmediately = false } = {}) {
    if (!slot || slot.closed) return null;
    if (portableManagementSlot?.sessionInstanceId !== slot.sessionInstanceId) return null;
    const envelope = normalizeSnapshotEnvelope(rawEnvelope);
    if (slot.instanceId && envelope.instanceId !== slot.instanceId) {
      return null;
    }
    if (!slot.instanceId) {
      slot.instanceId = envelope.instanceId;
    }
    if (slot.lastAcceptedRevision !== null && envelope.revision < slot.lastAcceptedRevision) {
      return null;
    }
    const parsed = safeJsonParse(envelope.json);
    if (!parsed || typeof parsed !== "object") return null;

    slot.lastAcceptedRevision = envelope.revision;
    slot.lastEnvelopeMeta = {
      instanceId: envelope.instanceId,
      sequence: envelope.sequence,
      revision: envelope.revision,
      viewRevision: envelope.viewRevision,
      pendingRevision: envelope.pendingRevision,
      eventCursor: envelope.eventCursor,
      generation: envelope.generation,
    };

    const cursors = {};
    for (const domain of MANAGEMENT_SUB_DOMAINS) {
      const subPayload = parsed[domain];
      if (subPayload === undefined) continue;
      const subEnvelope = {
        ...envelope,
        json: JSON.stringify(subPayload),
      };
      cursors[domain] = enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, subEnvelope, {
        slot,
        flushImmediately,
      });
    }
    return cursors;
  }

  async function attachPortableManagementHandle(handle, label, errors = []) {
    if (portableManagementSlot) {
      const prev = portableManagementSlot;
      portableManagementSlot = null;
      await closePortableManagementSlot(prev, errors);
    }

    portableManagementUnbacked = false;
    const slot = createSessionSlot("management", label, { handle });
    slot.instanceId = handle.managementInstanceId();
    portableManagementSlot = slot;

    // Seed initial snapshot atomically from Rust's ordered UiSnapshotEnvelope.
    const initialEnvelope = handle.snapshotEnvelope();
    publishPortableManagementEnvelope(slot, initialEnvelope);

    // Subscribe strictly to `handle.statesJson()`, unwrapping each ordered `UiSnapshotEnvelope`.
    const statesStream = handle.statesJson();
    slot.statesStream = statesStream;
    slot.statesPump = (async () => {
      try {
        for await (const rawFrame of statesStream) {
          if (slot.stopping || slot.closed) break;
          if (typeof rawFrame === "string") {
            publishPortableManagementEnvelope(slot, rawFrame);
          }
        }
      } catch (error) {
        if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
          emitHostError(error, {
            domain: "management",
            phase: "managementStream",
            sensitive: true,
          });
        }
      }
    })();

    return slot;
  }

  async function closePortableManagementSlot(slot, errors) {
    if (!slot || slot.closed) return;
    slot.closing = true;
    slot.stopping = true;
    if (slot.instanceId) {
      closedPortableManagementInstanceIds.add(slot.instanceId);
    }
    try {
      slot.handle.revokeAuthorization();
    } catch {
      // Ignore revoke errors during teardown.
    }
    try {
      await slot.statesStream?.cancel?.();
    } catch {
      // Ignore cancel errors during teardown.
    }
    await Promise.allSettled([slot.statesPump]);
    slot.closed = true;
    try {
      const report = await slot.handle.close();
      if (report && report.clean === false && Array.isArray(report.errors)) {
        for (const msg of report.errors) {
          errors.push(`portableManagement(${slot.handleId}): ${msg}`);
        }
      }
    } catch (error) {
      errors.push(`portableManagement(${slot.handleId}).close(): ${error?.message ?? String(error)}`);
    } finally {
      releaseTrackedHandle(slot.handle);
    }
  }

  function createSessionSlot(
    domain,
    handleId,
    { handle = null, coordinator = null, paneId = null } = {},
  ) {
    if (handle != null) {
      trackHandle(handle);
    }
    return {
      sessionInstanceId: nextSessionInstanceId++,
      domain,
      handleId,
      paneId: paneId ?? handleId,
      handle,
      coordinator,
      instanceId: null,
      lastAcceptedRevision: null,
      lastEnvelopeMeta: null,
      usesRowStream: false,
      rowReader: null,
      stopping: false,
      closing: false,
      closed: false,
      boundMedia: null,
      handledWorkTaskKeys: new Set(),
      workErrors: [],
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
      pendingUpdatesStream: null,
      statesPump: Promise.resolve(),
      factsPump: Promise.resolve(),
      pendingUpdatesPump: Promise.resolve(),
    };
  }

  /**
   * Attach an atomic Rust `TroveUiObservedStream` (`observeWorkspace`, `observeConnection`,
   * `observeActionCenter`, `observeThumbnails`, `observeMediaStage`, `observeInspector`).
   */
  function attachObservedCoordinatorSlot(slot, observedStream, pendingUpdatesStream = null) {
    const { domain, handleId } = slot;
    let initialEnvelope;
    let updatesStream;
    let factsStream;
    try {
      initialEnvelope = normalizeSnapshotEnvelope(observedStream.initialEnvelope());
      updatesStream = observedStream.updates();
      factsStream = observedStream.facts();
    } finally {
      safeReleaseUntracked(observedStream);
    }

    slot.instanceId = initialEnvelope.instanceId;
    const initialMediaStream =
      domain === "mediaStage" ? syncMediaStageProtocolBinding(slot, initialEnvelope) : undefined;
    const initialThumbUrls =
      domain === "thumbnails" ? currentThumbnailUrlsSnapshot() : undefined;
    enqueueSnapshot(domain, handleId, initialEnvelope, {
      slot,
      mediaStream: initialMediaStream,
      thumbnailUrls: initialThumbUrls,
    });

    slot.statesStream = updatesStream;
    slot.statesPump = (async () => {
      try {
        for await (const rawEnv of updatesStream) {
          if (slot.stopping) break;
          if (slot.closing) {
            if (domain === "mediaStage") triggerMediaStageWorkDrain(slot, { closing: true });
            else if (domain === "thumbnails") triggerThumbnailWorkDrain(slot, { closing: true });
            else if (domain === "workspace") triggerWorkspaceWorkDrain(slot, { closing: true });
            continue;
          }
          const envelope = normalizeSnapshotEnvelope(rawEnv);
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
          emitHostError(error, { domain, handleId, phase: "observedStream" });
        }
      }
    })();

    slot.factsStream = factsStream;
    slot.factsPump = (async () => {
      try {
        for await (const fact of factsStream) {
          if (slot.stopping) break;
          if (domain === "mediaStage") {
            triggerMediaStageWorkDrain(slot, { closing: Boolean(slot.closing) });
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

    if (pendingUpdatesStream && typeof pendingUpdatesStream[Symbol.asyncIterator] === "function") {
      slot.pendingUpdatesStream = pendingUpdatesStream;
      slot.pendingUpdatesPump = (async () => {
        try {
          for await (const _ev of pendingUpdatesStream) {
            if (slot.stopping || slot.workConsumerStopped) break;
            if (domain === "mediaStage") {
              triggerMediaStageWorkDrain(slot, { closing: Boolean(slot.closing) });
            } else if (domain === "thumbnails") {
              triggerThumbnailWorkDrain(slot, { closing: Boolean(slot.closing) });
            } else if (domain === "workspace") {
              triggerWorkspaceWorkDrain(slot, { closing: Boolean(slot.closing) });
            }
          }
        } catch (error) {
          if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
            emitHostError(error, { domain, handleId, phase: "pendingUpdatesStream" });
          }
        }
      })();
    }

    if (domain === "mediaStage") triggerMediaStageWorkDrain(slot);
    else if (domain === "thumbnails") triggerThumbnailWorkDrain(slot);
    else if (domain === "workspace") triggerWorkspaceWorkDrain(slot);
    return slot;
  }

  /**
   * Attach an atomic Rust `TroveUiObservedRowStream` (`coordinator.observeViewRows(paneId)`).
   */
  function attachObservedViewRowSlot(slot, coord) {
    const { handleId, paneId } = slot;
    const observedRows = coord.observeViewRows(paneId);
    let initialFrame;
    let updatesStream;
    try {
      initialFrame = observedRows.initialFrame();
      updatesStream = observedRows.updates();
    } finally {
      safeReleaseUntracked(observedRows);
    }

    const initialEnvelope = normalizeSnapshotEnvelope(initialFrame.snapshot);
    slot.instanceId = initialEnvelope.instanceId;
    slot.usesRowStream = true;
    const reader = new RowFrameReader(
      "view",
      () => coord.viewSnapshotEnvelope(paneId),
      slot.instanceId,
    );
    reader.seed(initialEnvelope, initialFrame.sessionId ?? initialFrame.session_id ?? handleId);
    slot.rowReader = reader;

    enqueueSnapshot("view", handleId, initialEnvelope, { slot });

    slot.statesStream = updatesStream;
    slot.statesPump = (async () => {
      try {
        for await (const frame of updatesStream) {
          if (slot.stopping || slot.closing) break;
          const update = reader.read(frame);
          if (!update || !isSlotEnvelopeCurrent(slot, "view", handleId, update.envelope)) continue;
          enqueueSnapshot("view", handleId, update.envelope, {
            slot,
            headerJson: update.headerJson,
            rowPatch: update.patch,
          });
        }
      } catch (error) {
        if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
          emitHostError(error, { domain: "view", handleId, phase: "rowUpdatesStream" });
        }
      }
    })();

    return slot;
  }

  /**
   * Attach a `TroveUiViewEditor` session consuming snapshots exclusively from
   * `editor.snapshot()` + `editor.states()` (never from `dispatchJson` writeback).
   */
  function attachViewEditorSlot(slot) {
    const editor = slot.handle;
    const initial = normalizeSnapshotEnvelope(editor.snapshot());
    slot.instanceId = initial.instanceId;
    enqueueSnapshot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, initial, { slot });

    const statesStream = editor.states();
    slot.statesStream = statesStream;
    slot.statesPump = (async () => {
      try {
        for await (const rawEnv of statesStream) {
          if (slot.stopping || slot.closing) break;
          const env = normalizeSnapshotEnvelope(rawEnv);
          if (!isSlotEnvelopeCurrent(slot, "viewEditor", DEFAULT_SINGLETON_HANDLE_ID, env)) continue;
          enqueueSnapshot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, env, { slot });
        }
      } catch (error) {
        if (!slot.stopping && isHostOpen() && !isUniffiCancelledError(error, UniffiErrorCtor)) {
          emitHostError(error, { domain: "viewEditor", phase: "statesStream" });
        }
      }
    })();

    return slot;
  }

  async function closeCoordinatorSlot(slot, errors = null) {
    if (!slot || slot.closed) return;
    slot.closed = true;
    slot.stopping = true;
    slot.workConsumerStopped = true;
    if (slot.domain === "mediaStage") {
      slot.boundMedia = null;
      paneAudioStates.delete(slot.paneId);
      try {
        await mediaProtocol.unregisterPane(slot.handleId);
      } catch (err) {
        if (Array.isArray(errors)) {
          errors.push(`mediaProtocol.unregisterPane(${slot.handleId}): ${err?.message ?? String(err)}`);
        } else {
          emitHostError(err, { domain: "mediaStage", phase: "closeCoordinatorSlot" });
        }
      }
    }
    await Promise.allSettled([
      slot.mediaWorkDrainPromise,
      slot.thumbWorkDrainPromise,
      slot.workspaceWorkDrainPromise,
    ]);
    if (Array.isArray(errors) && Array.isArray(slot.workErrors) && slot.workErrors.length > 0) {
      errors.push(...slot.workErrors);
    }
    await Promise.allSettled([
      Promise.resolve().then(() => slot.statesStream?.cancel?.()),
      Promise.resolve().then(() => slot.factsStream?.cancel?.()),
      Promise.resolve().then(() => slot.pendingUpdatesStream?.cancel?.()),
    ]);
    await Promise.allSettled([slot.statesPump, slot.factsPump, slot.pendingUpdatesPump]);
  }

  async function closeViewEditorSlot(slot, errors) {
    if (!slot || slot.closed) return;
    slot.closed = true;
    slot.stopping = true;
    await Promise.allSettled([
      Promise.resolve().then(() => slot.statesStream?.cancel?.()),
      Promise.resolve().then(() => slot.factsStream?.cancel?.()),
    ]);
    await Promise.allSettled([slot.statesPump, slot.factsPump]);
    try {
      const report = await slot.handle.close();
      if (report && report.clean === false && Array.isArray(report.errors)) {
        for (const msg of report.errors) {
          errors.push(`viewEditor: ${msg}`);
        }
      }
    } catch (error) {
      errors.push(`viewEditor.close(): ${error?.message ?? String(error)}`);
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

  function findPersistedMediaPaneInWorkspace(paneId) {
    const wsJson =
      latestSnapshots.get(snapshotKey("workspace", DEFAULT_SINGLETON_HANDLE_ID))?.payloadJson ??
      coordinatorHandle?.workspaceSnapshotJson?.();
    const ws = safeJsonParse(wsJson);
    if (!ws || typeof ws !== "object" || !ws.tabs || typeof ws.tabs !== "object") {
      return null;
    }
    const searchNode = (node) => {
      if (!node || typeof node !== "object") return null;
      if (node.node === "leaf") {
        return node.pane_id === paneId && node.kind?.kind === "media" ? node.kind : null;
      }
      return searchNode(node.first) || searchNode(node.second);
    };
    for (const tab of Object.values(ws.tabs)) {
      const found = searchNode(tab?.root);
      if (found) return { tabId: tab.tab_id ?? "default", mediaState: found };
    }
    return null;
  }

  function buildRestoreTargetFromBinding(binding, tabId) {
    if (
      !binding ||
      typeof binding !== "object" ||
      typeof binding.file_id !== "string" ||
      !binding.file_id ||
      typeof binding.expected_hash !== "string" ||
      !binding.expected_hash ||
      typeof binding.row_id !== "string" ||
      !binding.row_id ||
      typeof binding.title !== "string" ||
      typeof binding.expected_size !== "number" ||
      typeof binding.media_kind !== "string"
    ) {
      return null;
    }
    return {
      session_id: `workspace-restore:${tabId || "default"}`,
      query_generation: "0",
      row_id: binding.row_id,
      title: binding.title,
      file_id: binding.file_id,
      expected_hash: binding.expected_hash,
      expected_size: binding.expected_size,
      media_kind: binding.media_kind,
      ...(binding.work_id != null ? { work_id: binding.work_id } : {}),
      ...(binding.artifact_id != null ? { artifact_id: binding.artifact_id } : {}),
      ...(binding.binding_id != null ? { binding_id: binding.binding_id } : {}),
      ...(binding.alias_occurrence != null ? { alias_occurrence: binding.alias_occurrence } : {}),
    };
  }

  function syncCoordinatorPanes() {
    const run = coordReconcileQueue.then(async () => {
      const coord = coordinatorHandle;
      if (!isHostOpen() || !coord) return null;
      const summary = safeJsonParse(await coord.reconcilePanesJson());
      if (!isHostOpen() || coordinatorHandle !== coord || !summary) return summary;

      if (Array.isArray(summary.retirement_errors) && summary.retirement_errors.length > 0) {
        emitHostError(
          makeHostError("PANE_RETIREMENT_ERROR", summary.retirement_errors.join("; ")),
          { phase: "reconcilePanes" },
        );
      }

      // Retire closed coordinator panes cleanly BEFORE refreshing mappings.
      for (const paneId of summary.retired_view_panes ?? []) {
        const sid = coordViewSessionByPaneId.get(paneId) ?? paneId;
        const slot = views.get(sid) ?? views.get(paneId);
        if (slot) {
          views.delete(slot.handleId);
          await closeCoordinatorSlot(slot);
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
          await closeCoordinatorSlot(slot);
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
          await closeCoordinatorSlot(slot);
          const key = snapshotKey("inspector", paneId);
          latestSnapshots.delete(key);
          lastSignatureByKey.delete(key);
          pendingUpdates.delete(key);
        }
      }

      const wsJson = coord.workspaceSnapshotJson();
      const wsParsed = safeJsonParse(wsJson);
      if (wsParsed) refreshCoordinatorPaneMappings(wsParsed);

      const activeViewPanes = new Set(summary.spawned_view_panes ?? []);
      const activeMediaPanes = new Set(summary.spawned_media_panes ?? []);
      const activeInspectorPanes = new Set(summary.spawned_inspector_panes ?? []);
      const topo = safeJsonParse(coord.snapshotJson());
      for (const pid of topo?.active_view_pane_ids ?? []) activeViewPanes.add(pid);
      for (const pid of topo?.active_media_pane_ids ?? []) activeMediaPanes.add(pid);
      for (const pid of topo?.active_inspector_pane_ids ?? []) activeInspectorPanes.add(pid);

      for (const paneId of activeViewPanes) {
        let sid = coordViewSessionByPaneId.get(paneId) ?? paneId;
        const parsedView = safeJsonParse(coord.viewSnapshotJson(paneId));
        if (typeof parsedView?.session_id === "string" && parsedView.session_id.length > 0) {
          sid = parsedView.session_id;
          coordViewSessionByPaneId.set(paneId, sid);
          coordViewPaneBySessionId.set(sid, paneId);
        }
        const liveInstanceId = coord.viewPaneInstanceId(paneId);
        const existing = views.get(sid);
        if (existing && existing.instanceId && existing.instanceId !== liveInstanceId) {
          views.delete(sid);
          await closeCoordinatorSlot(existing);
        }
        if (!views.has(sid)) {
          const slot = createSessionSlot("view", sid, { coordinator: coord, paneId });
          views.set(sid, slot);
          attachObservedViewRowSlot(slot, coord);
          if (parsedView?.phase?.phase === "idle") {
            try {
              await coord.dispatchViewJson(
                paneId,
                JSON.stringify({ kind: "request_page", direction: { direction: "initial" } }),
              );
            } catch {
              // Ignore if pane closed concurrently.
            }
          }
        }
      }

      for (const paneId of activeMediaPanes) {
        const liveInstanceId = coord.mediaStageInstanceId(paneId);
        const existing = mediaStages.get(paneId);
        if (existing && existing.instanceId && existing.instanceId !== liveInstanceId) {
          mediaStages.delete(paneId);
          await closeCoordinatorSlot(existing);
        }
        if (!mediaStages.has(paneId)) {
          const slot = createSessionSlot("mediaStage", paneId, { coordinator: coord, paneId });
          mediaStages.set(paneId, slot);
          attachObservedCoordinatorSlot(
            slot,
            coord.observeMediaStage(paneId),
            coord.mediaStagePendingUpdatesJson(paneId),
          );
          // Rehydrate persisted workspace media binding & paused position via RestoreTarget.
          const initialSnap = safeJsonParse(
            latestSnapshots.get(snapshotKey("mediaStage", paneId))?.payloadJson,
          );
          if (!initialSnap?.current_target) {
            const persisted = findPersistedMediaPaneInWorkspace(paneId);
            const restoreTarget = buildRestoreTargetFromBinding(
              persisted?.mediaState?.binding,
              persisted?.tabId,
            );
            if (restoreTarget && !slot.closed && isHostOpen()) {
              const rawPos = persisted.mediaState.position_ms ?? 0;
              const restorePosMs =
                typeof rawPos === "number" && Number.isSafeInteger(rawPos) && rawPos >= 0
                  ? rawPos
                  : 0;
              try {
                await coord.dispatchMediaStageJson(
                  paneId,
                  JSON.stringify({
                    kind: "restore_target",
                    target: restoreTarget,
                    position_ms: restorePosMs,
                  }),
                );
              } catch {
                // Ignore if closed concurrently.
              }
            }
          }
        }
      }

      for (const paneId of activeInspectorPanes) {
        const liveInstanceId = coord.inspectorPaneInstanceId(paneId);
        const existing = inspectors.get(paneId);
        if (existing && existing.instanceId && existing.instanceId !== liveInstanceId) {
          inspectors.delete(paneId);
          await closeCoordinatorSlot(existing);
        }
        if (!inspectors.has(paneId)) {
          const slot = createSessionSlot("inspector", paneId, { coordinator: coord, paneId });
          inspectors.set(paneId, slot);
          attachObservedCoordinatorSlot(slot, coord.observeInspector(paneId));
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

    // 1. Revoke media protocol FIRST to unblock in-flight Rust readAt() tasks.
    try {
      await mediaProtocol.revokeAll();
    } catch (error) {
      errors.push(`mediaProtocol.revokeAll(): ${error?.message ?? String(error)}`);
    }

    // 2. Abort in-flight thumbnail decodes.
    await drainInFlightThumbnailTasks();

    // 3. Close unified Rust Connect TroveUiPortableManagement via R2 CloseBarrier.
    if (portableManagementSlot) {
      const mgmt = portableManagementSlot;
      portableManagementSlot = null;
      await closePortableManagementSlot(mgmt, errors);
    }

    // 4. Close ViewEditor if open.
    const editorSlot = singletons.get("viewEditor");
    if (editorSlot) {
      singletons.delete("viewEditor");
      await closeViewEditorSlot(editorSlot, errors);
    }

    // 5. Close single-root TroveUiCoordinatorHandle via unidirectional R2 CloseBarrier while
    //    keeping media-stage, thumbnail, and workspace host-work settlement channels open!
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
      if (thumbSlot) thumbSlot.closing = true;
      const wsSlot = singletons.get("workspace");
      if (wsSlot) wsSlot.closing = true;

      try {
        const closeOp = coord.close();
        for (const slot of mediaStages.values()) {
          triggerMediaStageWorkDrain(slot, { closing: true });
        }
        if (thumbSlot) triggerThumbnailWorkDrain(thumbSlot, { closing: true });
        if (wsSlot) triggerWorkspaceWorkDrain(wsSlot, { closing: true });
        const report = await closeOp;
        observer?.onUiClose("coordinator", report);
        if (report && report.clean === false && Array.isArray(report.errors)) {
          for (const msg of report.errors) {
            errors.push(`coordinator: ${msg}`);
          }
        }
      } catch (error) {
        errors.push(`coordinator.close(): ${error?.message ?? String(error)}`);
      } finally {
        for (const [sid, slot] of Array.from(views.entries())) {
          views.delete(sid);
          await closeCoordinatorSlot(slot, errors);
        }
        for (const [paneId, slot] of Array.from(mediaStages.entries())) {
          mediaStages.delete(paneId);
          await closeCoordinatorSlot(slot, errors);
        }
        for (const [paneId, slot] of Array.from(inspectors.entries())) {
          inspectors.delete(paneId);
          await closeCoordinatorSlot(slot, errors);
        }
        for (const [domain, slot] of Array.from(singletons.entries())) {
          singletons.delete(domain);
          await closeCoordinatorSlot(slot, errors);
        }
        coordViewPaneBySessionId.clear();
        coordViewSessionByPaneId.clear();
        releaseTrackedHandle(coord);
      }
    }

    // 6. Settle any retained management cancellations for sessions this host closed using
    //    full 4-tuple `UiTaskRef` (`instanceId`, `sessionId`, `generation`, `taskId`),
    //    then close TroveUiApp and release reference.
    let remainingUnsettledTasks = 0;
    if (uiApp) {
      const appToClose = uiApp;
      uiApp = null;
      if (typeof appToClose.unsettledManagementTasksJson === "function") {
        try {
          const retainedTasks = parseUnsettledManagementTasks(appToClose);
          for (const taskRef of retainedTasks) {
            if (
              closedPortableManagementInstanceIds.has(taskRef.instanceId) &&
              typeof appToClose.acknowledgeRetainedManagementCancellation === "function"
            ) {
              try {
                appToClose.acknowledgeRetainedManagementCancellation(taskRef);
              } catch (err) {
                errors.push(
                  `TroveUiApp.acknowledgeRetainedManagementCancellation(${taskRef.instanceId}:${taskRef.taskId.toString(10)}): ${err?.message ?? String(err)}`,
                );
              }
            }
          }
          const remaining = parseUnsettledManagementTasks(appToClose);
          remainingUnsettledTasks = remaining.length;
          if (remainingUnsettledTasks > 0) {
            errors.push(
              `TroveUiApp has ${remainingUnsettledTasks} unsettled retained management task(s)`,
            );
          }
        } catch (error) {
          errors.push(
            `TroveUiApp.unsettledManagementTasksJson(): ${error?.message ?? String(error)}`,
          );
        }
      }
      try {
        const report = await appToClose.close();
        observer?.onUiClose("app", report);
        if (report && report.clean === false && Array.isArray(report.errors)) {
          for (const msg of report.errors) {
            errors.push(`TroveUiApp: ${msg}`);
          }
        }
      } catch (error) {
        errors.push(`TroveUiApp.close(): ${error?.message ?? String(error)}`);
      } finally {
        releaseTrackedHandle(appToClose);
      }
    }

    // 7. Close auxiliary & primary TroveLibrary instances and validate EVERY LibraryCloseReport.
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

    portableManagementUnbacked = false;
    closedPortableManagementInstanceIds.clear();
    currentConnectionMeta = null;
    currentCapabilities = null;
    paneAudioStates.clear();
    handledThumbnailTaskKeys.clear();
    thumbnailUrlsByKey.clear();
    latestSnapshots.clear();
    lastSignatureByKey.clear();
    pendingUpdates.clear();

    lifecycleState = finalClose ? "closed" : "idle";

    return {
      clean: errors.length === 0 && trackedHandles.size === 0 && remainingUnsettledTasks === 0,
      unsettledTasks: remainingUnsettledTasks,
      releasedHandles: releasedHandlesCount,
      leakedHandles: trackedHandles.size,
      libraryReports,
      errors,
    };
  }

  function parseUnsettledManagementTasks(appHandle) {
    if (!appHandle || typeof appHandle.unsettledManagementTasksJson !== "function") {
      return [];
    }
    const raw = appHandle.unsettledManagementTasksJson();
    const parsed = safeJsonParse(raw);
    if (!Array.isArray(parsed)) {
      throw makeHostError("INTERNAL", "unsettledManagementTasksJson returned invalid JSON array");
    }
    return parsed.map((item) => parseHostTaskRef(item));
  }

  function getUnsettledManagementTasks() {
    assertOpenAndConnected();
    return parseUnsettledManagementTasks(uiApp);
  }

  function acknowledgeRetainedManagementCancellation(rawTaskRef) {
    assertOpenAndConnected();
    const taskRef = parseHostTaskRef(rawTaskRef);
    return uiApp.acknowledgeRetainedManagementCancellation(taskRef);
  }

  function assertOpenAndConnected() {
    if (lifecycleState === "closing" || lifecycleState === "closed") {
      throw makeHostError("HOST_CLOSED", "Electron Rust host is closing or closed");
    }
    if (lifecycleState !== "open" || !uiApp || !coordinatorHandle) {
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

        // Derive the single SQLite client-state DB path strictly from Rust's canonical
        // `(backing_identity, workspace_id)` scope (NEVER omitting pairing identity!).
        const persistencePaths = resolveLibraryPersistencePaths({
          rootDir: cacheRoot,
          library,
        });
        await fs.mkdir(persistencePaths.stateDir, { recursive: true, mode: 0o700 });

        // Single SQLite client-state DB passed directly to Rust TroveUiApp.
        uiApp = trackHandle(
          api.TroveUiApp.fromLibrary(library, config.nodeId, persistencePaths.clientStateDbPath),
        );

        // Enforce Main-Process hostPolicy ceilings on Rust BEFORE opening coordinator or management.
        if (hostPolicy.readOnlyCeiling) {
          await uiApp.setReadOnlyCeiling(true);
        }
        if (hostPolicy.canWriteViews !== null) {
          await uiApp.setWriteAuthorization(
            hostPolicy.readOnlyCeiling ? false : hostPolicy.canWriteViews,
          );
        }
        if (hostPolicy.localManagement !== null || hostPolicy.remoteManagement !== null) {
          await uiApp.setManagementAuthorization(
            Boolean(hostPolicy.localManagement),
            Boolean(hostPolicy.remoteManagement),
            hostPolicy.managementNodeId,
          );
        }

        const targetStatusJson = uiApp.targetStatusJson();
        publishAppSnapshot(targetStatusJson);

        // Unconditional single-root TroveUiCoordinatorHandle sharing Rust's SQLite client-state DB.
        coordinatorHandle = trackHandle(await uiApp.openCoordinator(null, null));
        if (observer) {
          await observer.onCoordinatorOpen(library, coordinatorHandle, currentCapabilities);
        }

        lifecycleState = "open";

        const wsSlot = createSessionSlot("workspace", DEFAULT_SINGLETON_HANDLE_ID, {
          coordinator: coordinatorHandle,
        });
        singletons.set("workspace", wsSlot);
        attachObservedCoordinatorSlot(
          wsSlot,
          coordinatorHandle.observeWorkspace(),
          coordinatorHandle.workspacePendingUpdatesJson(),
        );

        const connSlot = createSessionSlot("connection", DEFAULT_SINGLETON_HANDLE_ID, {
          coordinator: coordinatorHandle,
        });
        singletons.set("connection", connSlot);
        attachObservedCoordinatorSlot(connSlot, coordinatorHandle.observeConnection());

        const acSlot = createSessionSlot("actionCenter", DEFAULT_SINGLETON_HANDLE_ID, {
          coordinator: coordinatorHandle,
        });
        singletons.set("actionCenter", acSlot);
        attachObservedCoordinatorSlot(acSlot, coordinatorHandle.observeActionCenter());

        const thumbSlot = createSessionSlot("thumbnails", DEFAULT_SINGLETON_HANDLE_ID, {
          coordinator: coordinatorHandle,
        });
        singletons.set("thumbnails", thumbSlot);
        attachObservedCoordinatorSlot(
          thumbSlot,
          coordinatorHandle.observeThumbnails(),
          coordinatorHandle.thumbnailsPendingUpdatesJson(),
        );

        await syncCoordinatorPanes();

        // Management strictly via Rust Connect (Unix UDS for daemon mode; paired HTTPS via attachPaired*).
        const hasUnixSock =
          config.mode === "daemon" &&
          typeof config.managementSock === "string" &&
          config.managementSock.length > 0 &&
          hostPolicy.localManagement !== false;
        if (hasUnixSock) {
          const mgmtHandle = uiApp.openPortableManagementUnix(
            config.managementSock,
            config.workspaceId,
          );
          await attachPortableManagementHandle(mgmtHandle, `unix_uds:${config.workspaceId}`);
        } else {
          portableManagementUnbacked = true;
        }

        if (config.openViewEditorOnConnect) {
          const editorHandle = await uiApp.openViewEditor(
            config.existingViewId,
            hostPolicy.readOnlyCeiling ? false : hostPolicy.canPublishMounts,
          );
          const slot = createSessionSlot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, {
            handle: editorHandle,
          });
          singletons.set("viewEditor", slot);
          attachViewEditorSlot(slot);
          await reconcilePendingSaveAsOnOpen();
        }

        currentConnectionMeta = {
          mode: config.mode,
          workspaceId: config.workspaceId,
          nodeId: config.nodeId,
          primaryCacheDir,
          canonicalScope: persistencePaths.canonicalScope,
          clientStateDbPath: persistencePaths.clientStateDbPath,
          readOnlyCeiling: hostPolicy.readOnlyCeiling,
          portableManagementAttached: Boolean(portableManagementSlot),
          coordinatorAttached: true,
        };

        flushSnapshots();

        return {
          connected: true,
          mode: config.mode,
          workspaceId: config.workspaceId,
          nodeId: config.nodeId,
          primaryCacheDir,
          canonicalScope: persistencePaths.canonicalScope,
          clientStateDbPath: persistencePaths.clientStateDbPath,
          readOnlyCeiling: hostPolicy.readOnlyCeiling,
          portableManagementAttached: Boolean(portableManagementSlot),
          coordinatorAttached: true,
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
          await uiApp.detachRemoteSyncLibrary();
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
          await lib.close();
        } finally {
          releaseTrackedHandle(lib);
        }
        throw error;
      }
    });
  }

  /**
   * Attach Rust Connect management targeting a separate paired HTTPS library via
   * `uiApp.openPortableManagementPairedLibrary(...)`.
   */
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
        mgmtHandle = await uiApp.openPortableManagementPairedLibrary(
          nodeId,
          lib,
          managementToken,
          workspaceId,
        );
        await attachPortableManagementHandle(mgmtHandle, `https_connect:${nodeId}`);
        pairedManagementLibrary = lib;
      } catch (error) {
        if (mgmtHandle && !trackedHandles.has(mgmtHandle)) {
          try {
            await mgmtHandle.close();
          } finally {
            safeReleaseUntracked(mgmtHandle);
          }
        }
        try {
          await lib.close();
        } finally {
          releaseTrackedHandle(lib);
        }
        throw error;
      }

      publishAppSnapshot(uiApp.targetStatusJson(), { flushImmediately: true });
      if (currentConnectionMeta) {
        currentConnectionMeta.portableManagementAttached = Boolean(portableManagementSlot);
      }
      return { cacheDir, nodeId, portableManagementAttached: Boolean(portableManagementSlot) };
    });
  }

  /**
   * Attach Rust Connect management over an already-connected paired remote primary
   * library via `uiApp.openPortableManagementPaired(...)`.
   */
  function attachPrimaryPairedManagement({ managementToken, workspaceId = null }) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      if (hostPolicy.remoteManagement === false) {
        throw makeHostError("PermissionDenied", "Remote management is disabled by host policy");
      }
      const targetWorkspaceId = workspaceId ?? currentConnectionMeta.workspaceId;
      const mgmtHandle = uiApp.openPortableManagementPaired(managementToken, targetWorkspaceId);
      await attachPortableManagementHandle(mgmtHandle, `paired:${targetWorkspaceId}`);
      publishAppSnapshot(uiApp.targetStatusJson(), { flushImmediately: true });
      if (currentConnectionMeta) {
        currentConnectionMeta.portableManagementAttached = Boolean(portableManagementSlot);
      }
      return { portableManagementAttached: Boolean(portableManagementSlot) };
    });
  }

  async function reconcilePendingSaveAsOnOpen() {
    const openedCursor = latestSnapshots.get(
      snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID),
    );
    const openedSnap = safeJsonParse(openedCursor?.payloadJson);
    if (openedSnap?.pending_save_as?.awaiting_reconcile && openedSnap.pending_save_as.command_id) {
      // Strictly receipt-only reconciliation (`ViewStore::create_receipt`) on reopen:
      // NEVER auto-executes a create/retry mutation without explicit user retry!
      await reconcilePendingSaveAs();
    }
  }

  function openViewEditor(rawRequest = {}) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const { existingViewId } = validateOpenViewEditorRequest(rawRequest);
      if (singletons.has("viewEditor")) {
        const prev = singletons.get("viewEditor");
        singletons.delete("viewEditor");
        await closeViewEditorSlot(prev, []);
      }
      const canPublishMounts = hostPolicy.readOnlyCeiling ? false : hostPolicy.canPublishMounts;
      const editorHandle = await uiApp.openViewEditor(existingViewId, canPublishMounts);
      let slot = null;
      try {
        slot = createSessionSlot("viewEditor", DEFAULT_SINGLETON_HANDLE_ID, {
          handle: editorHandle,
        });
        singletons.set("viewEditor", slot);
        attachViewEditorSlot(slot);

        await reconcilePendingSaveAsOnOpen();
        flushSnapshots();
        return latestSnapshots.get(snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID)) ?? null;
      } catch (error) {
        if (slot) {
          singletons.delete("viewEditor");
          await closeViewEditorSlot(slot, []);
        } else {
          try {
            await editorHandle.close();
          } catch {}
          safeReleaseUntracked(editorHandle);
        }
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
      await closeViewEditorSlot(slot, errors);
      const key = snapshotKey("viewEditor", DEFAULT_SINGLETON_HANDLE_ID);
      latestSnapshots.delete(key);
      lastSignatureByKey.delete(key);
      pendingUpdates.delete(key);

      const clearRev = (slot.lastAcceptedRevision ?? 0n) + 1n;
      enqueueSnapshot(
        "viewEditor",
        DEFAULT_SINGLETON_HANDLE_ID,
        {
          instanceId: slot.instanceId || `viewEditor-${slot.sessionInstanceId}`,
          sequence: clearRev,
          revision: clearRev,
          viewRevision: clearRev,
          pendingRevision: 0n,
          eventCursor: 0n,
          generation: 0n,
          json: "null",
        },
        { explicitSessionInstanceId: slot.sessionInstanceId, flushImmediately: true },
      );
      return { closed: true, clean: errors.length === 0, errors };
    });
  }

  /**
   * Perform a strictly read-only receipt check for any pending Save-As command
   * via Rust `TroveUiViewEditor.reconcilePendingSaveAs()`. NEVER creates a view
   * and is safe even under read-only ceilings.
   */
  async function reconcilePendingSaveAs() {
    assertOpenAndConnected();
    const slot = singletons.get("viewEditor");
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", "View editor session is not open");
    }
    const rawEnvelope = await serializeViewEditorOp(slot, async () => {
      if (slot.closed || !isHostOpen()) {
        throw makeHostError("SESSION_NOT_OPEN", "View editor session closed during reconcile");
      }
      return slot.handle.reconcilePendingSaveAs();
    });
    return decisionFromEditorEnvelope(rawEnvelope, slot.instanceId ?? "");
  }

  /**
   * Explicit user-triggered retry of an unresolved pending Save-As command via
   * Rust `TroveUiViewEditor.retryPendingSaveAs()`, strictly gated by write policy.
   */
  async function retryPendingSaveAs() {
    assertOpenAndConnected();
    if (hostPolicy.readOnlyCeiling || hostPolicy.canWriteViews === false) {
      throw makeHostError(
        "PERMISSION_DENIED",
        "Cannot retry pending Save-As while view writes are disabled",
      );
    }
    const slot = singletons.get("viewEditor");
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", "View editor session is not open");
    }
    const rawEnvelope = await serializeViewEditorOp(slot, async () => {
      if (slot.closed || !isHostOpen()) {
        throw makeHostError("SESSION_NOT_OPEN", "View editor session closed during retry");
      }
      return slot.handle.retryPendingSaveAs();
    });
    return decisionFromEditorEnvelope(rawEnvelope, slot.instanceId ?? "");
  }

  function computeWorkspaceLayout(rawRequest) {
    assertOpenAndConnected();
    const { bounds, chromeJson } = validateComputeWorkspaceLayoutRequest(rawRequest);
    const rawLayout = coordinatorHandle.computeLayoutJson(bounds.width, bounds.height, chromeJson);
    const parsed = safeJsonParse(rawLayout);
    if (!parsed || typeof parsed !== "object") {
      throw makeHostError("INTERNAL", "Coordinator computeLayoutJson returned invalid JSON");
    }
    return parsed;
  }

  async function openBatchView(rawRequest) {
    assertOpenAndConnected();
    const request = validateOpenBatchViewRequest(rawRequest);
    await syncCoordinatorPanes();
    const slot = resolveCoordinatorViewSlot(request.paneId);
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const decisionJson = await coordinatorHandle.openBatchViewJsonInPane(
      slot.paneId,
      request.batchContextJson,
    );
    return parseDispatchDecision(decisionJson, slot.instanceId ?? "");
  }

  async function setViewportAnchor(rawRequest) {
    assertOpenAndConnected();
    const request = validateSetViewportAnchorRequest(rawRequest);
    const slot = resolveCoordinatorViewSlot(request.paneId);
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const decisionJson = await coordinatorHandle.viewSetViewportAnchor(
      slot.paneId,
      request.firstVisibleRowId,
      request.visibleRowIds,
      request.pixelOffset,
    );
    return parseDispatchDecision(decisionJson, slot.instanceId ?? "");
  }

  async function reloadViewDefinition(rawRequest) {
    assertOpenAndConnected();
    const request = validateReloadViewDefinitionRequest(rawRequest);
    const slot = resolveCoordinatorViewSlot(request.paneId);
    if (!slot || slot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const resolvedRaw = await uiApp.resolveViewReferenceJson(request.viewId);
    const resolved = safeJsonParse(resolvedRaw);
    if (!resolved || typeof resolved !== "object" || !resolved.spec) {
      throw makeHostError("INTERNAL", "resolveViewReferenceJson returned invalid payload");
    }
    const decisionJson = await coordinatorHandle.dispatchViewJson(
      slot.paneId,
      JSON.stringify({
        kind: "definition_versioned_refreshed",
        view_id: resolved.view_id ?? request.viewId,
        spec: resolved.spec,
        ...(resolved.definition_version != null
          ? { definition_version: resolved.definition_version }
          : {}),
      }),
    );
    return parseDispatchDecision(decisionJson, slot.instanceId ?? "");
  }

  async function dispatchViewRowAction(rawRequest) {
    assertOpenAndConnected();
    const request = validateDispatchViewRowActionRequest(rawRequest);
    const viewSlot = resolveCoordinatorViewSlot(request.paneId);
    if (!viewSlot || viewSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    // Forward UI-presented UiRowActionTarget verbatim so Rust OCC stale-target checks run accurately.
    const target = {
      rowId: request.target?.rowId ?? request.rowId,
      itemId: request.target?.itemId ?? null,
      workId: request.target?.workId ?? null,
      bindingJson: request.target?.bindingJson ?? null,
    };
    const decisionJson = await coordinatorHandle.dispatchViewRowActionInPane(
      viewSlot.paneId,
      target,
      request.actionKey,
      request.commandId,
      request.payloadJson,
    );
    const acSlot = singletons.get("actionCenter");
    return parseDispatchDecision(decisionJson, acSlot?.instanceId ?? "");
  }

  async function openMediaSequenceFromView(rawRequest) {
    assertOpenAndConnected();
    const request = validateOpenMediaSequenceFromViewRequest(rawRequest);
    await syncCoordinatorPanes();
    const stageSlot = mediaStages.get(request.paneId);
    if (!stageSlot || stageSlot.closed) {
      throw makeHostError(
        "SESSION_NOT_OPEN",
        `MediaStage session "${request.paneId}" is not open`,
      );
    }
    const viewSlot = resolveCoordinatorViewSlot(request.viewPaneId);
    if (!viewSlot || viewSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.viewPaneId}" is not open`);
    }
    const viewSnap = safeJsonParse(coordinatorHandle.viewSnapshotJson(viewSlot.paneId));
    if (!viewSnap) {
      throw makeHostError("INTERNAL", `View session "${request.viewPaneId}" has invalid snapshot`);
    }

    let source;
    if (viewSnap.search?.is_active) {
      source = {
        kind: "search",
        query_text: viewSnap.search.query_text ?? "",
        scope: viewSnap.search.scope ?? null,
      };
    } else if (viewSnap.batch_context) {
      source = {
        kind: "batch",
        context: viewSnap.batch_context,
      };
    } else {
      const resolvedRaw = await uiApp.resolveViewReferenceJson(viewSnap.view_id);
      const resolved = safeJsonParse(resolvedRaw);
      if (!resolved?.spec) {
        throw makeHostError("INTERNAL", `Unable to resolve view spec for "${viewSnap.view_id}"`);
      }
      source = {
        kind: "view",
        spec: resolved.spec,
      };
    }

    const queryGeneration = toU64BigInt(viewSnap.generation ?? "0");
    const decisionJson = await coordinatorHandle.mediaStageOpenSequenceJson(
      stageSlot.paneId,
      viewSnap.session_id || viewSlot.handleId,
      queryGeneration,
      JSON.stringify(source),
      request.anchorRowId,
      request.anchorMemberIndex,
      request.anchorFileId,
      request.pageLimit,
    );
    return parseDispatchDecision(decisionJson, stageSlot.instanceId ?? "");
  }

  async function openMediaFromView(rawRequest) {
    assertOpenAndConnected();
    const request = validateOpenMediaFromViewRequest(rawRequest);
    const mediaPaneId = await coordinatorHandle.openMediaFromViewJson(
      request.tabId,
      request.viewPaneId,
      request.targetJson,
    );
    await syncCoordinatorPanes();
    flushSnapshots();
    return mediaPaneId ?? null;
  }

  function lookupWorkRatingContext(rawRequest) {
    assertOpenAndConnected();
    const { workId } = validateLookupWorkRatingContextRequest(rawRequest);
    const raw = coordinatorHandle.resolveWorkRatingContextJson(workId);
    return typeof raw === "string" && raw.length > 0 ? safeJsonParse(raw) : null;
  }

  async function reconcilePanes() {
    assertOpenAndConnected();
    const summary = await syncCoordinatorPanes();
    flushSnapshots();
    return summary;
  }

  async function reportPaneThumbnailRange(rawRequest) {
    assertOpenAndConnected();
    const request = validateReportPaneThumbnailRangeRequest(rawRequest);
    const viewSlot = resolveCoordinatorViewSlot(request.paneId);
    const targetPaneId = viewSlot ? viewSlot.paneId : request.paneId;
    await coordinatorHandle.reportPaneThumbnailRange(
      targetPaneId,
      request.visibleStart,
      request.visibleEnd,
      request.prefetchPad,
      JSON.stringify(request.derivationKind),
      JSON.stringify(request.pixelTier),
    );
  }

  async function loadListColumnPreferences(rawRequest) {
    assertOpenAndConnected();
    const { viewKey } = validateLoadListColumnPreferencesRequest(rawRequest);
    const raw = await uiApp.loadListColumnPreferencesJson(viewKey);
    return typeof raw === "string" && raw.length > 0 ? safeJsonParse(raw) : null;
  }

  async function saveListColumnPreferences(rawRequest) {
    assertOpenAndConnected();
    const { viewKey, prefsJson } = validateSaveListColumnPreferencesRequest(rawRequest);
    await uiApp.saveListColumnPreferencesJson(viewKey, prefsJson);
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

  async function dispatch(rawRequest) {
    assertOpenAndConnected();
    const request = validateDispatchRequest(rawRequest);

    if (
      request.domain === "subscriptions" ||
      request.domain === "routes" ||
      request.domain === "activity"
    ) {
      if (!portableManagementSlot || portableManagementSlot.closed || portableManagementUnbacked) {
        throw makeHostError(
          "UNAVAILABLE",
          "Management service is not attached in standalone local mode",
        );
      }
      const mgmtSlot = portableManagementSlot;
      if (request.domain === "subscriptions") {
        await mgmtSlot.handle.dispatchSubscriptionsJson(request.intentJson);
      } else if (request.domain === "routes") {
        await mgmtSlot.handle.dispatchRoutesJson(request.intentJson);
      } else {
        await mgmtSlot.handle.dispatchActivityJson(request.intentJson);
      }
      const meta = mgmtSlot.lastEnvelopeMeta;
      return createDispatchDecision({
        admission: "applied",
        instanceId: mgmtSlot.instanceId ?? meta?.instanceId ?? "",
        sequence: meta?.sequence ?? 0n,
        revision: meta?.revision ?? 0n,
        viewRevision: meta?.viewRevision ?? 0n,
        pendingRevision: meta?.pendingRevision ?? 0n,
        eventCursor: meta?.eventCursor ?? 0n,
        factsJson: [],
      });
    }

    if (request.domain === "viewEditor") {
      const parsedIntent = safeJsonParse(request.intentJson);
      if (parsedIntent?.kind === "reconcile_pending_save_as") {
        return reconcilePendingSaveAs();
      }
      if (parsedIntent?.kind === "retry_pending_save_as") {
        return retryPendingSaveAs();
      }
      const slot = singletons.get("viewEditor");
      if (!slot || slot.closed) {
        throw makeHostError("SESSION_NOT_OPEN", 'Session "viewEditor" (default) is not open');
      }
      const rawEnvelope = await serializeViewEditorOp(slot, async () => {
        if (slot.closed || !isHostOpen()) {
          throw makeHostError("SESSION_NOT_OPEN", "View editor session closed during dispatch");
        }
        return slot.handle.dispatchJson(request.intentJson);
      });
      return decisionFromEditorEnvelope(rawEnvelope, slot.instanceId ?? "");
    }

    let decisionJson;
    let fallbackInstanceId = "";

    if (request.domain === "workspace") {
      const slot = singletons.get("workspace");
      if (!slot || slot.closed) {
        throw makeHostError("SESSION_NOT_OPEN", 'Session "workspace" (default) is not open');
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchWorkspaceJson(request.intentJson);
      const decision = parseDispatchDecision(decisionJson, fallbackInstanceId);
      if (decision.admission === "applied") {
        await syncCoordinatorPanes();
        triggerWorkspaceWorkDrain(slot);
        if (request.flushImmediately) flushSnapshots();
      }
      return decision;
    } else if (request.domain === "connection") {
      const slot = singletons.get("connection");
      if (!slot || slot.closed) {
        throw makeHostError("SESSION_NOT_OPEN", 'Session "connection" (default) is not open');
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchConnectionJson(request.intentJson);
    } else if (request.domain === "actionCenter") {
      const slot = singletons.get("actionCenter");
      if (!slot || slot.closed) {
        throw makeHostError("SESSION_NOT_OPEN", 'Session "actionCenter" (default) is not open');
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchActionJson(request.intentJson);
    } else if (request.domain === "thumbnails") {
      const slot = singletons.get("thumbnails");
      if (!slot || slot.closed) {
        throw makeHostError("SESSION_NOT_OPEN", 'Session "thumbnails" (default) is not open');
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchThumbnailsJson(request.intentJson);
      triggerThumbnailWorkDrain(slot);
    } else if (request.domain === "view") {
      const slot = resolveCoordinatorViewSlot(request.handleId);
      if (!slot || slot.closed) {
        throw makeHostError("SESSION_NOT_OPEN", `Session "view" (${request.handleId}) is not open`);
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchViewJson(slot.paneId, request.intentJson);
    } else if (request.domain === "mediaStage") {
      const slot = mediaStages.get(request.handleId);
      if (!slot || slot.closed) {
        throw makeHostError(
          "SESSION_NOT_OPEN",
          `Session "mediaStage" (${request.handleId}) is not open`,
        );
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchMediaStageJson(slot.paneId, request.intentJson);
      triggerMediaStageWorkDrain(slot);
    } else if (request.domain === "inspector") {
      const slot = getActiveSlot("inspector", request.handleId);
      if (!slot || slot.closed) {
        throw makeHostError(
          "SESSION_NOT_OPEN",
          `Session "inspector" (${request.handleId}) is not open`,
        );
      }
      fallbackInstanceId = slot.instanceId ?? "";
      decisionJson = await coordinatorHandle.dispatchInspectorJson(slot.paneId, request.intentJson);
    } else {
      throw makeHostError("UNSUPPORTED", `Dispatch not supported for domain "${request.domain}"`);
    }

    return parseDispatchDecision(decisionJson, fallbackInstanceId);
  }

  function getSnapshot(domain, handleId) {
    assertUiDomain(domain);
    const key = snapshotKey(domain, handleId);
    const direct = latestSnapshots.get(key);
    if (direct) return direct;
    if (domain === "view" && typeof handleId === "string") {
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
    attachPrimaryPairedManagement,
    openViewEditor,
    closeViewEditor,
    reconcilePendingSaveAs,
    retryPendingSaveAs,
    getUnsettledManagementTasks,
    acknowledgeRetainedManagementCancellation,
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
    requestThumbnail,
    dispatch,
    getSnapshot,
    getCapabilities,
    flushSnapshots,
    getPaneAudioState: (paneId) => paneAudioStates.get(paneId) ?? null,
    getStats: () => ({
      connected: isHostOpen(),
      lifecycleState,
      closing: lifecycleState === "closing",
      closed: lifecycleState === "closed",
      trackedHandles: trackedHandles.size,
      releasedHandles: releasedHandlesCount,
      inFlightThumbnailTasks: inFlightThumbnailTasks.size,
      portableManagementAttached: Boolean(portableManagementSlot),
      coordinatorAttached: Boolean(coordinatorHandle),
      batchSeq,
    }),
  };
}
