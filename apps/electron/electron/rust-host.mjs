/**
 * Electron main-process Rust FFI host driver.
 *
 * Rust (`trove-ffi` via Node N-API) exclusively owns business state, sync,
 * persistence, cancellation, and media byte reads. This host is a thin,
 * strictly sandboxed session manager and snapshot coalescer that:
 * - derives all per-role `weft-file-cache` and persistence file paths strictly
 *   in the trusted Main Process (never from renderer IPC),
 * - enforces Main-Process-owned `hostPolicy` (`readOnlyCeiling`, write &
 *   management ceilings) BEFORE restoring PendingSaveAs state or opening
 *   sessions, and rejects host-only permission-mutating intents from renderer,
 * - wires native Rust `TroveUiManagement` (`attachManagementUnix` /
 *   `attachManagementPairedLibrary`) for Subscriptions, Routes, and Activity,
 * - consumes `TroveUiMediaStage` host work (`RetireNativeMedia`, `StopAudio`,
 *   `ReleaseSurfaces`, `AwaitBackendClose`) across media switches and `close()`,
 * - consumes `TroveUiThumbnails` host work (`DecodeThumbnail`, `ReleaseLease`,
 *   `EvictCacheEntry`) serving bounded thumbnails over `trove-media://thumb/...`,
 * - binds `TroveUiMediaStage.activeMedia()` to zero-copy `trove-media://media/...`
 *   without conflating UI generation with `TroveMediaSession` read generation,
 * - coalesces snapshots over a 16 ms window using Rust's authoritative
 *   `UiSnapshotEnvelope.revision` and monotonic `sessionInstanceId` isolation,
 * - persists Rust's canonical verbatim `PendingSaveAsLedger` wire JSON and
 *   fails closed on restore corruption or library identity mismatch,
 * - sanitizes all sensitive/management errors before emitting `HOST_ERROR`,
 * - guards `takePendingWorkJson()` claims against `close()`/`disconnect()` races,
 * - validates and aggregates every `TroveLibrary.close()` `LibraryCloseReport`,
 * - rolls back and releases UniFFI handles on any mid-init or pane-open failure.
 */

import fs from "node:fs/promises";
import path from "node:path";

import {
  CACHE_ROLES,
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
  serializeHostError,
  snapshotKey,
  toSafeUint,
  validateClosePaneSessionRequest,
  validateComputeWorkspaceLayoutRequest,
  validateConnectRequest,
  validateDispatchRequest,
  validateDispatchViewRowActionRequest,
  validateHostPolicy,
  validateLocation,
  validateOpenBatchViewRequest,
  validateOpenMediaSequenceFromViewRequest,
  validateOpenPaneSessionRequest,
  validateOpenViewEditorRequest,
  validatePendingSaveAsEntry,
  validateReloadViewDefinitionRequest,
  validateRequestThumbnailRequest,
  validateResolveWorkRatingContextRequest,
  validateSetViewportAnchorRequest,
} from "./ipc-contract.mjs";
import { DEFAULT_THUMB_MAX_ENTRY_BYTES } from "./media-protocol.mjs";
import { RowFrameReader, stripRowLists } from "./row-frames.mjs";

const DEFAULT_COALESCE_MS = 16;
const MANAGEMENT_DRAIN_TIMEOUT_MS = 2_000;
const MANAGEMENT_SUB_DOMAINS = Object.freeze(["subscriptions", "routes", "activity"]);

function isUniffiCancelledError(error, UniffiErrorCtor) {
  if (!error || typeof error !== "object") return false;
  if (UniffiErrorCtor && error instanceof UniffiErrorCtor && error.errorName === "UniffiCancelled") {
    return true;
  }
  if (error.errorName === "UniffiCancelled" || error.name === "AbortError") {
    return true;
  }
  if (error.variant === "Closed" || error.variant === "Cancelled") {
    return true;
  }
  return false;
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
  if (!report || typeof report !== "object") {
    return { ok: true, report: null };
  }
  const before = errors.length;
  const firstError = report.firstError ?? report.first_error ?? null;
  const cleanupErrors = report.cleanupErrors ?? report.cleanup_errors ?? [];
  const mediaDrained = report.mediaDrained ?? report.media_drained;
  const cacheClosed = report.cacheClosed ?? report.cache_closed;
  const clientLocalDrained = report.clientLocalDrained ?? report.client_local_drained;
  const clientCleanupAcknowledged =
    report.clientCleanupAcknowledged ?? report.client_cleanup_acknowledged;
  const hostClosed = report.hostClosed ?? report.host_closed;
  const capture = report.capture ?? null;

  if (firstError !== null && firstError !== undefined) {
    errors.push(`${label}: firstError=${formatRustErrorValue(firstError)}`);
  }
  if (Array.isArray(cleanupErrors)) {
    for (const err of cleanupErrors) {
      errors.push(`${label}: cleanupError=${formatRustErrorValue(err)}`);
    }
  }
  if (mediaDrained === false) {
    errors.push(`${label}: mediaDrained is false`);
  }
  if (cacheClosed === false) {
    errors.push(`${label}: cacheClosed is false`);
  }
  if (clientLocalDrained === false) {
    errors.push(`${label}: clientLocalDrained is false`);
  }
  if (clientCleanupAcknowledged === false) {
    errors.push(`${label}: clientCleanupAcknowledged is false`);
  }
  if (hostClosed === false) {
    errors.push(`${label}: hostClosed is false`);
  }
  if (capture && typeof capture === "object") {
    const capFirst = capture.firstError ?? capture.first_error ?? null;
    const capCleanup = capture.cleanupErrors ?? capture.cleanup_errors ?? [];
    if (capFirst !== null && capFirst !== undefined) {
      errors.push(`${label}.capture: firstError=${formatRustErrorValue(capFirst)}`);
    }
    if (Array.isArray(capCleanup)) {
      for (const err of capCleanup) {
        errors.push(`${label}.capture: cleanupError=${formatRustErrorValue(err)}`);
      }
    }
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
  onSnapshotBatch = null,
  onHostError = null,
  coalesceMs = DEFAULT_COALESCE_MS,
  managementWorkExecutor = null,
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
  let pendingSaveAsLedger = null;
  let saveAsLedgerRestoreFailed = false;
  let currentConnectionMeta = null;
  let currentCapabilities = null;

  // Native Rust TroveUiManagement session (owns subscriptions, routes, activity on Unix/Electron).
  let nativeManagementSlot = null;
  let portableManagementUnbacked = false;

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
  const claimedActivityTaskIds = new Set();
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
      if (handleId && handleId !== DEFAULT_SINGLETON_HANDLE_ID) {
        return inspectors.get(handleId) ?? null;
      }
      return singletons.get("inspector") ?? null;
    }
    if (
      nativeManagementSlot &&
      (domain === "subscriptions" || domain === "routes" || domain === "activity")
    ) {
      return nativeManagementSlot;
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
    return fullCursor;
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

    if (
      activeUiGen !== null &&
      slot.boundMedia &&
      slot.boundMedia.activeMediaGeneration === activeUiGen
    ) {
      return slot.boundMedia.descriptor;
    }

    if (typeof stage.activeMedia !== "function") {
      return slot.boundMedia?.descriptor ?? null;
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

    const itemId = info?.itemId ?? info?.item_id ?? "";
    const fileHash = info?.file?.hash ?? "";
    const fileSize = info?.file?.size !== undefined ? Number(info.file.size) : undefined;
    const mediaType =
      info?.file?.mediaType ?? info?.file?.media_type ?? "application/octet-stream";
    const mediaKey = `${String(activeUiGen ?? "")}:${itemId}:${fileHash}:${String(fileSize ?? "")}`;

    if (slot.boundMedia && slot.boundMedia.mediaKey === mediaKey) {
      try {
        releaseReference(mediaHandle);
      } catch {
        // Ignore cleanup failure.
      }
      slot.boundMedia.activeMediaGeneration = activeUiGen;
      return slot.boundMedia.descriptor;
    }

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
      mediaKey,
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

            if (kind === "retire_native_media") {
              slot.boundMedia = null;
              let retireErr = null;
              try {
                await mediaProtocol.unregisterPane(slot.handleId);
                if (typeof onMediaStageHostWork === "function") {
                  await onMediaStageHostWork({ paneId: slot.handleId, taskId, work });
                }
              } catch (err) {
                retireErr = err?.message ?? String(err);
              }
              reply = {
                kind: "native_media_retired",
                generation: toSafeUint(work.generation, 0),
                ...(retireErr ? { error: retireErr } : {}),
              };
            } else if (kind === "stop_audio") {
              let stopErr = null;
              try {
                if (typeof onMediaStageHostWork === "function") {
                  await onMediaStageHostWork({ paneId: slot.handleId, taskId, work });
                }
              } catch (err) {
                stopErr = { code: "internal", message: err?.message ?? String(err) };
              }
              reply = { kind: "audio_stopped", error: stopErr };
            } else if (kind === "release_surfaces") {
              slot.boundMedia = null;
              let relErr = null;
              try {
                await mediaProtocol.unregisterPane(slot.handleId);
                if (typeof onMediaStageHostWork === "function") {
                  await onMediaStageHostWork({ paneId: slot.handleId, taskId, work });
                }
              } catch (err) {
                relErr = { code: "internal", message: err?.message ?? String(err) };
              }
              reply = { kind: "surfaces_released", error: relErr };
            } else if (kind === "await_backend_close") {
              slot.boundMedia = null;
              let closeErr = null;
              try {
                await mediaProtocol.unregisterPane(slot.handleId);
                if (typeof onMediaStageHostWork === "function") {
                  await onMediaStageHostWork({ paneId: slot.handleId, taskId, work });
                }
              } catch (err) {
                closeErr = { code: "internal", message: err?.message ?? String(err) };
              }
              reply = {
                kind: "backend_closed",
                acknowledged: closeErr === null,
                error: closeErr,
              };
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

  /**
   * Consume real Rust `TroveUiThumbnails` host work directives:
   * `decode_thumbnail`, `release_lease`, `evict_cache_entry` (P1-11).
   * In close mode (`closing: true`), settles `release_lease`, `evict_cache_entry`,
   * and any remaining `decode_thumbnail` (as cancelled) WITHOUT republishing UI snapshots.
   */
  function triggerThumbnailWorkDrain(slot, { closing = false } = {}) {
    if (!slot || slot.domain !== "thumbnails" || slot.closed || slot.workConsumerStopped) {
      return;
    }
    if (!closing && (!isHostOpen() || slot.stopping)) {
      return;
    }
    const thumbs = slot.handle;
    if (
      typeof thumbs.pendingWorkJson !== "function" ||
      typeof thumbs.completeWorkJson !== "function"
    ) {
      return;
    }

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
            raw = thumbs.pendingWorkJson();
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items)) continue;

          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            const work = item?.work;
            if (taskId === undefined || taskId === null || !work || typeof work !== "object") {
              continue;
            }
            const taskKey = String(taskId);
            if (handledThumbnailTaskIds.has(taskKey)) continue;
            handledThumbnailTaskIds.add(taskKey);

            if (work.kind === "release_lease") {
              const cacheKey = canonicalThumbnailCacheKey(work.key);
              if (cacheKey) {
                mediaProtocol.evictThumbnail(cacheKey);
                thumbnailUrlsByKey.delete(cacheKey);
              }
              try {
                const env = await completeHostWork(
                  thumbs,
                  item,
                  JSON.stringify({ kind: "lease_released", lease_id: work.lease_id }),
                  { closing: closing || slot.closing },
                );
                if (
                  env &&
                  !closing &&
                  !slot.closing &&
                  !slot.closed &&
                  isHostOpen() &&
                  isSlotEnvelopeCurrent(slot, "thumbnails", slot.handleId, env)
                ) {
                  enqueueSnapshot("thumbnails", slot.handleId, env, {
                    slot,
                    thumbnailUrls: currentThumbnailUrlsSnapshot(),
                  });
                }
              } catch {
                // Ignore if closed.
              }
            } else if (work.kind === "evict_cache_entry") {
              const cacheKey = canonicalThumbnailCacheKey(work.key);
              if (cacheKey) {
                mediaProtocol.evictThumbnail(cacheKey);
                thumbnailUrlsByKey.delete(cacheKey);
              }
              try {
                const env = await completeHostWork(
                  thumbs,
                  item,
                  JSON.stringify({ kind: "cache_evicted", key: work.key }),
                  { closing: closing || slot.closing },
                );
                if (
                  env &&
                  !closing &&
                  !slot.closing &&
                  !slot.closed &&
                  isHostOpen() &&
                  isSlotEnvelopeCurrent(slot, "thumbnails", slot.handleId, env)
                ) {
                  enqueueSnapshot("thumbnails", slot.handleId, env, {
                    slot,
                    thumbnailUrls: currentThumbnailUrlsSnapshot(),
                  });
                }
              } catch {
                // Ignore if closed.
              }
            } else if (work.kind === "decode_thumbnail") {
              if (closing || slot.closing) {
                try {
                  await completeHostWork(
                    thumbs,
                    item,
                    JSON.stringify({
                      kind: "decode_failed",
                      key: work.request?.key,
                      generation: work.generation,
                      error: { code: "cancelled", message: "thumbnail session closing" },
                    }),
                    { closing: true },
                  );
                } catch {
                  // Ignore if closed.
                }
                continue;
              }
              const abortController = new AbortController();
              const promise = (async () => {
                try {
                  const decoder = thumbnailDecoder || defaultDecodeThumbnail;
                  const decoded = await decoder({
                    viewportId: work.viewport_id,
                    generation: work.generation,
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
                  const contentType = decoded?.contentType || "image/webp";
                  const cacheKey = canonicalThumbnailCacheKey(work.request?.key);
                  if (!cacheKey) {
                    throw new Error("Thumbnail work is missing valid key");
                  }

                  const registered = mediaProtocol.registerThumbnail({
                    key: cacheKey,
                    bytes,
                    contentType,
                    etag: work.request?.key?.file_hash,
                  });
                  thumbnailUrlsByKey.set(cacheKey, registered.url);

                  const leaseId = `thumb-lease-${nextThumbLeaseSeq++}`;
                  const decodedBytes = toSafeUint(decoded?.decodedBytes ?? bytes.byteLength, bytes.byteLength);
                  const env = await completeHostWork(
                    thumbs,
                    item,
                    JSON.stringify({
                      kind: "decoded",
                      key: work.request.key,
                      generation: work.generation,
                      lease_id: leaseId,
                      decoded_bytes: decodedBytes,
                      cache_bytes: bytes.byteLength,
                    }),
                  );
                  if (
                    env &&
                    !slot.closing &&
                    !slot.closed &&
                    isHostOpen() &&
                    isSlotEnvelopeCurrent(slot, "thumbnails", slot.handleId, env)
                  ) {
                    enqueueSnapshot("thumbnails", slot.handleId, env, {
                      slot,
                      thumbnailUrls: currentThumbnailUrlsSnapshot(),
                    });
                  }
                } catch (err) {
                  if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) {
                    return;
                  }
                  try {
                    const env = await completeHostWork(
                      thumbs,
                      item,
                      JSON.stringify({
                        kind: "decode_failed",
                        key: work.request?.key,
                        generation: work.generation,
                        error: {
                          code: "internal",
                          message: serializeHostError(err, { domain: "thumbnails" }).message,
                        },
                      }),
                    );
                    if (
                      env &&
                      !slot.closing &&
                      !slot.closed &&
                      isHostOpen() &&
                      isSlotEnvelopeCurrent(slot, "thumbnails", slot.handleId, env)
                    ) {
                      enqueueSnapshot("thumbnails", slot.handleId, env, {
                        slot,
                        thumbnailUrls: currentThumbnailUrlsSnapshot(),
                      });
                    }
                  } catch {
                    // Ignore if closed.
                  }
                } finally {
                  inFlightThumbnailTasks.delete(taskKey);
                }
              })();

              inFlightThumbnailTasks.set(taskKey, { abortController, promise });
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

  /**
   * Drain portable `TroveUiActivity` `stop_watch_job_progress` directives via Stage 2
   * `UiTaskRef` (`completeHostWork` + `acknowledgeWork`) during close without republishing.
   */
  function triggerActivityCloseWorkDrain(slot) {
    if (!slot || slot.domain !== "activity" || slot.closed || slot.workConsumerStopped) {
      return;
    }
    const act = slot.handle;
    if (typeof act.pendingWorkJson !== "function" || typeof act.completeWorkJson !== "function") {
      return;
    }
    if (slot.activityCloseWorkDraining) {
      slot.activityCloseWorkQueued = true;
      return;
    }
    slot.activityCloseWorkDraining = true;
    const drainPromise = (async () => {
      try {
        do {
          slot.activityCloseWorkQueued = false;
          if (slot.closed || slot.workConsumerStopped) break;
          let raw;
          try {
            raw = act.pendingWorkJson();
          } catch {
            break;
          }
          const items = safeJsonParse(raw);
          if (!Array.isArray(items)) continue;
          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            const work = item?.work;
            if (taskId === undefined || taskId === null || !work || typeof work !== "object") {
              continue;
            }
            if (work.kind !== "stop_watch_job_progress") continue;
            const taskKey = String(taskId);
            if (slot.handledWorkTaskIds.has(taskKey)) continue;
            slot.handledWorkTaskIds.add(taskKey);
            try {
              await completeHostWork(
                act,
                item,
                JSON.stringify({ kind: "watch_acknowledged", key: work.key }),
                { closing: true },
              );
            } catch {
              // Ignore if closed.
            }
          }
        } while (slot.activityCloseWorkQueued && !slot.closed && !slot.workConsumerStopped);
      } finally {
        slot.activityCloseWorkDraining = false;
      }
    })();
    slot.activityCloseWorkDrainPromise = drainPromise;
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
   * Persist Rust's canonical verbatim `exportPendingSaveAsLedgerJson()` wire JSON (P1-5).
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
      const parsedLedger = safeJsonParse(exported);
      const ledgerEntries = Array.isArray(parsedLedger?.entries) ? parsedLedger.entries : null;
      if (
        ledgerEntries !== null &&
        !ledgerEntries.some(
          (entry) =>
            entry?.command?.command_id === checkpoint.commandId ||
            entry?.command_id === checkpoint.commandId,
        )
      ) {
        throw makeHostError(
          "LEDGER_COMMIT_FAILED",
          `Exported Save-As ledger is missing checkpoint commandId (${checkpoint.commandId})`,
        );
      }
      await pendingSaveAsLedger.writeCanonical(exported);
      if (slot.closed || !isHostOpen()) {
        throw makeHostError("LEDGER_COMMIT_FAILED", "Editor closed during Save-As commit");
      }
      const confirmed = slot.handle.confirmSaveAsCheckpoint(checkpoint.token, exported);
      if (!confirmed) {
        throw makeHostError("LEDGER_COMMIT_FAILED", "Save-As checkpoint confirmation rejected");
      }
    } catch (error) {
      rejectCheckpoint();
      throw error;
    }
  }

  function handleManagementCancelFact(domain, factEvent) {
    if (factEvent?.kind !== "work.cancel_task") return;
    const payload = safeJsonParse(factEvent.json);
    const taskId = payload?.task_id ?? payload?.taskId;
    if (taskId === undefined || taskId === null) return;
    const key = `${domain}:${String(taskId)}`;
    const running = inFlightManagementTasks.get(key);
    if (running && !running.abortController.signal.aborted) {
      running.abortController.abort(payload?.reason ?? "work.cancel_task");
    }
  }

  function spawnManagementTask(domain, slot, taskId, work, rawItem = null) {
    const session = slot.handle;
    const taskKey = `${domain}:${String(taskId)}`;
    if (inFlightManagementTasks.has(taskKey)) return;

    const abortController = new AbortController();
    let acknowledged = false;

    const acknowledgeCancelledOnce = async () => {
      if (acknowledged) return;
      acknowledged = true;
      if (domain === "activity") {
        // Portable TroveUiActivity uses Stage 2 UiTaskRef completion + acknowledgeWork
        // (never acknowledgeTaskCancelled!).
        const replyJson =
          work?.kind === "stop_watch_job_progress"
            ? JSON.stringify({ kind: "watch_acknowledged", key: work.key })
            : JSON.stringify({
                kind: "failed",
                error: { code: "cancelled", message: "activity host work cancelled" },
              });
        try {
          const env = await completeHostWork(session, rawItem ?? { task_id: taskId }, replyJson, {
            closing: slot.closing || !isHostOpen(),
          });
          if (env && isHostOpen() && !slot.closed && !slot.closing && !slot.usesRowStream) {
            enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, env, { slot });
          }
        } catch {
          // Session may already be closed or task already settled.
        }
        return;
      }
      if (typeof session.acknowledgeTaskCancelled === "function") {
        try {
          const env = await session.acknowledgeTaskCancelled(BigInt(taskId));
          if (env && isHostOpen() && !slot.closed && !slot.closing) {
            enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, env, { slot });
          }
        } catch {
          // Session may already be closed or task already settled.
        }
      }
    };

    const donePromise = (async () => {
      try {
        if (domain === "activity" && work?.kind === "stop_watch_job_progress") {
          const env = await completeHostWork(
            session,
            rawItem ?? { task_id: taskId },
            JSON.stringify({ kind: "watch_acknowledged", key: work.key }),
            { closing: slot.closing || !isHostOpen() },
          );
          if (env && isHostOpen() && !slot.closed && !slot.closing && !slot.usesRowStream) {
            enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, env, { slot });
          }
          return;
        }

        const result = await managementWorkExecutor({
          domain,
          taskId: toSafeUint(taskId),
          work,
          signal: abortController.signal,
        });

        if (abortController.signal.aborted || !isHostOpen() || slot.closed || slot.closing) {
          await acknowledgeCancelledOnce();
          return;
        }

        if (result !== undefined && typeof session.completeWorkJson === "function") {
          const replyJson = typeof result === "string" ? result : JSON.stringify(result);
          const env =
            domain === "activity"
              ? await completeHostWork(session, rawItem ?? { task_id: taskId }, replyJson)
              : await session.completeWorkJson(BigInt(taskId), replyJson);
          if (env && isHostOpen() && !slot.closed && !slot.closing && !slot.usesRowStream) {
            enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, env, { slot });
          }
        }
      } catch (error) {
        if (abortController.signal.aborted || error?.name === "AbortError") {
          await acknowledgeCancelledOnce();
        } else {
          // P0-3: sensitive management errors are strictly mapped to allowlisted static messages!
          emitHostError(error, {
            domain,
            phase: "managementWork",
            sensitive: true,
          });
          await acknowledgeCancelledOnce();
        }
      } finally {
        inFlightManagementTasks.delete(taskKey);
        if (domain === "activity") {
          claimedActivityTaskIds.delete(String(taskId));
        }
      }
    })();

    inFlightManagementTasks.set(taskKey, {
      domain,
      taskId,
      session,
      abortController,
      acknowledgeCancelledOnce,
      donePromise,
    });
  }

  /**
   * Race-safe `takePendingWorkJson()` claim loop (P1-8):
   * tracks every in-flight claim promise in `inFlightClaims` and re-checks
   * `lifecycleState === "open"` AFTER `await` so closing/disconnect/reconnect
   * NEVER spawns new tasks after teardown begins.
   */
  function triggerManagementWorkDrain(domain, slot) {
    if (!isHostOpen() || !managementWorkExecutor || !slot || slot.closed || slot.stopping) return;
    if (nativeManagementSlot) return; // Native Rust TroveUiManagement executes work internally.
    if (domain !== "subscriptions" && domain !== "routes" && domain !== "activity") return;

    const session = slot.handle;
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
    const drainCycle = (async () => {
      try {
        do {
          state.queued = false;
          if (!isHostOpen() || slot.closed || slot.stopping) break;

          let rawJson = "[]";
          if (
            (domain === "subscriptions" || domain === "routes") &&
            typeof session.takePendingWorkJson === "function"
          ) {
            // Host-only one-shot claim AND post-claim cancel acknowledgement tracked
            // atomically in `inFlightClaims` across close/disconnect boundaries (P0 #13, P1-8).
            let items = [];
            const claimAndSettlePromise = (async () => {
              const raw = await session.takePendingWorkJson();
              const parsed = safeJsonParse(raw);
              items = Array.isArray(parsed) ? parsed : [];
              if (items.length === 0) return;

              // RE-CHECK closing state AFTER async claim completes (P1-8)!
              // Keep `inFlightClaims` holding this promise until ALL post-claim
              // `acknowledgeTaskCancelled` calls have finished!
              if (!isHostOpen() || slot.closed || slot.stopping || slot.closing) {
                for (const item of items) {
                  const taskId = item?.task_id ?? item?.taskId;
                  if (
                    taskId !== undefined &&
                    taskId !== null &&
                    typeof session.acknowledgeTaskCancelled === "function"
                  ) {
                    try {
                      await session.acknowledgeTaskCancelled(BigInt(taskId));
                    } catch {
                      // Ignore if session already closed.
                    }
                  }
                }
                items = [];
              }
            })();
            inFlightClaims.add(claimAndSettlePromise);
            try {
              await claimAndSettlePromise;
            } finally {
              inFlightClaims.delete(claimAndSettlePromise);
            }
            if (!isHostOpen() || slot.closed || slot.stopping || slot.closing) break;
            if (items.length === 0) continue;
            for (const item of items) {
              const taskId = item?.task_id ?? item?.taskId;
              if (taskId === undefined || taskId === null) continue;
              spawnManagementTask(domain, slot, taskId, item.work, item);
            }
            continue;
          } else if (
            domain === "activity" &&
            typeof session.pendingWorkJson === "function"
          ) {
            rawJson = session.pendingWorkJson();
          }

          const items = safeJsonParse(rawJson);
          if (!Array.isArray(items) || items.length === 0) continue;

          if (!isHostOpen() || slot.closed || slot.stopping || slot.closing) {
            break;
          }

          for (const item of items) {
            const taskId = item?.task_id ?? item?.taskId;
            if (taskId === undefined || taskId === null) continue;
            if (domain === "activity") {
              const idKey = String(taskId);
              if (claimedActivityTaskIds.has(idKey)) continue;
              claimedActivityTaskIds.add(idKey);
            }
            spawnManagementTask(domain, slot, taskId, item.work, item);
          }
        } while (state.queued && isHostOpen() && !slot.closed && !slot.stopping);
      } catch (error) {
        if (isHostOpen() && !slot.closed && !isUniffiCancelledError(error, UniffiErrorCtor)) {
          emitHostError(error, {
            domain,
            phase: "drainPendingManagementWork",
            sensitive: true,
          });
        }
      } finally {
        state.running = false;
      }
    })();
    void drainCycle;
  }

  /**
   * Project a combined `TroveUiManagement` envelope (`{ subscriptions, routes, activity, ... }`)
   * onto the three management UI domains using the authoritative Rust revision (P1-6 + P1-7).
   */
  function publishNativeManagementEnvelope(
    slot,
    envelope,
    { flushImmediately = false, activityRowPatch = null, parsedOverride = null } = {},
  ) {
    if (!slot || slot.closed || !envelope || typeof envelope.json !== "string") {
      return null;
    }
    const rev = toSafeUint(envelope.revision, 0);
    if (nativeManagementSlot?.sessionInstanceId !== slot.sessionInstanceId) {
      return null;
    }
    if (rev < slot.lastAcceptedRevision) {
      return null;
    }
    slot.lastAcceptedRevision = rev;

    const parsed = parsedOverride ?? safeJsonParse(envelope.json);
    if (!parsed || typeof parsed !== "object") return null;

    const cursors = {};
    for (const domain of MANAGEMENT_SUB_DOMAINS) {
      const subPayload = parsed[domain];
      if (subPayload === undefined) continue;
      const subEnvelope = {
        revision: rev,
        generation: envelope.generation ?? 0,
        json: JSON.stringify(subPayload),
      };
      const strippedActivityHeader =
        domain === "activity" && activityRowPatch
          ? stripRowLists("activity", subPayload)
          : null;
      cursors[domain] = enqueueSnapshot(domain, DEFAULT_SINGLETON_HANDLE_ID, subEnvelope, {
        slot,
        ...(strippedActivityHeader
          ? {
              headerJson: JSON.stringify(strippedActivityHeader),
              rowPatch: activityRowPatch,
            }
          : {}),
        flushImmediately,
      });
    }
    return cursors;
  }

  function startSessionPumps(slot) {
    const { domain, handleId, handle } = slot;

    if (
      (domain === "view" || domain === "activity" || domain === "management") &&
      typeof handle.rowUpdates === "function"
    ) {
      slot.usesRowStream = true;
      const reader = slot.rowReader ?? new RowFrameReader(domain, () => handle.snapshot());
      slot.rowReader = reader;
      const rowStream = handle.rowUpdates();
      slot.statesStream = rowStream;
      slot.statesPump = (async () => {
        try {
          for await (const frame of rowStream) {
            if (slot.stopping) break;
            if (slot.closing) {
              if (domain === "activity") {
                triggerActivityCloseWorkDrain(slot);
              }
              continue;
            }
            const update = reader.read(frame);
            if (!update) continue;
            if (domain === "management") {
              publishNativeManagementEnvelope(slot, update.envelope, {
                activityRowPatch: update.patch,
                parsedOverride: update.value,
              });
              continue;
            }
            if (!isSlotEnvelopeCurrent(slot, domain, handleId, update.envelope)) {
              continue;
            }
            enqueueSnapshot(domain, handleId, update.envelope, {
              slot,
              headerJson: update.headerJson,
              rowPatch: update.patch,
            });
            if (domain === "activity") {
              triggerManagementWorkDrain(domain, slot);
            }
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
              // Under close drain, NEVER republish UI snapshots; only wake close-drain work consumers!
              if (domain === "mediaStage") {
                triggerMediaStageWorkDrain(slot);
              } else if (domain === "thumbnails") {
                triggerThumbnailWorkDrain(slot, { closing: true });
              } else if (domain === "workspace") {
                triggerWorkspaceWorkDrain(slot, { closing: true });
              } else if (domain === "activity") {
                triggerActivityCloseWorkDrain(slot);
              }
              continue;
            }
            if (domain === "management") {
              publishNativeManagementEnvelope(slot, envelope);
              continue;
            }
            if (!isSlotEnvelopeCurrent(slot, domain, handleId, envelope)) {
              continue;
            }
            let mediaStream;
            let thumbnailUrls;
            if (domain === "mediaStage") {
              mediaStream = syncMediaStageProtocolBinding(slot, envelope);
            } else if (domain === "thumbnails") {
              thumbnailUrls = currentThumbnailUrlsSnapshot();
            }
            enqueueSnapshot(domain, handleId, envelope, {
              slot,
              mediaStream,
              thumbnailUrls,
            });
            if (domain === "mediaStage") {
              triggerMediaStageWorkDrain(slot);
            } else if (domain === "thumbnails") {
              triggerThumbnailWorkDrain(slot);
            } else if (domain === "workspace") {
              triggerWorkspaceWorkDrain(slot);
            } else if (domain === "subscriptions" || domain === "routes" || domain === "activity") {
              triggerManagementWorkDrain(domain, slot);
            }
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
            } else if (domain === "subscriptions" || domain === "routes" || domain === "activity") {
              handleManagementCancelFact(domain, fact);
              if (domain === "activity" && slot.closing) {
                triggerActivityCloseWorkDrain(slot);
              } else {
                triggerManagementWorkDrain(domain, slot);
              }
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

  function createSessionSlot(domain, handleId, handle) {
    trackHandle(handle);
    return {
      sessionInstanceId: nextSessionInstanceId++,
      domain,
      handleId,
      handle,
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
      activityCloseWorkDraining: false,
      activityCloseWorkQueued: false,
      activityCloseWorkDrainPromise: Promise.resolve(),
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
      if (
        (domain === "view" || domain === "activity" || domain === "management") &&
        typeof handle.rowUpdates === "function"
      ) {
        const reader = new RowFrameReader(domain, () => handle.snapshot());
        try {
          reader.seed(initial);
        } catch {
          // Allow first stream reset to establish base cleanly.
        }
        slot.rowReader = reader;
      }
      if (domain === "management") {
        publishNativeManagementEnvelope(slot, initial);
      } else {
        let mediaStream;
        let thumbnailUrls;
        if (domain === "mediaStage") {
          mediaStream = syncMediaStageProtocolBinding(slot, initial);
        } else if (domain === "thumbnails") {
          thumbnailUrls = currentThumbnailUrlsSnapshot();
        }
        enqueueSnapshot(domain, handleId, initial, {
          slot,
          mediaStream,
          thumbnailUrls,
        });
      }
    }

    startSessionPumps(slot);

    if (domain === "mediaStage") {
      triggerMediaStageWorkDrain(slot);
    } else if (domain === "thumbnails") {
      triggerThumbnailWorkDrain(slot);
    } else if (domain === "workspace") {
      triggerWorkspaceWorkDrain(slot);
    } else if (domain === "subscriptions" || domain === "routes" || domain === "activity") {
      triggerManagementWorkDrain(domain, slot);
    }
    return slot;
  }

  async function closeSessionSlot(slot, errors) {
    if (!slot || slot.closed) return;

    // Keep facts()/states() close-drain consumers ALIVE during `close()` for
    // `mediaStage`, `thumbnails`, `workspace`, and portable `activity` (without
    // republishing UI snapshots under `slot.closing = true`), settling every
    // close-phase host directive via `UiTaskRef` `completeWorkJson` + `acknowledgeWork`!
    if (
      slot.domain === "mediaStage" ||
      slot.domain === "thumbnails" ||
      slot.domain === "workspace" ||
      slot.domain === "activity"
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
        if (slot.domain === "mediaStage") {
          triggerMediaStageWorkDrain(slot);
        } else if (slot.domain === "thumbnails") {
          triggerThumbnailWorkDrain(slot, { closing: true });
        } else if (slot.domain === "workspace") {
          triggerWorkspaceWorkDrain(slot, { closing: true });
        } else if (slot.domain === "activity") {
          triggerActivityCloseWorkDrain(slot);
        }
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
        errors.push(
          `${slot.domain}(${slot.handleId}).close(): ${error?.message ?? String(error)}`,
        );
      } finally {
        slot.closed = true;
        slot.stopping = true;
        slot.workConsumerStopped = true;
        await Promise.allSettled([
          slot.mediaWorkDrainPromise,
          slot.thumbWorkDrainPromise,
          slot.workspaceWorkDrainPromise,
          slot.activityCloseWorkDrainPromise,
        ]);
        const cancelOps = [];
        if (slot.statesStream && typeof slot.statesStream.cancel === "function") {
          cancelOps.push(Promise.resolve().then(() => slot.statesStream.cancel()));
        }
        if (slot.factsStream && typeof slot.factsStream.cancel === "function") {
          cancelOps.push(Promise.resolve().then(() => slot.factsStream.cancel()));
        }
        await Promise.allSettled(cancelOps);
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

  async function attachNativeManagementHandle(handle, label, errors = []) {
    // Tear down any previous management / portable management sessions first.
    if (nativeManagementSlot) {
      const prev = nativeManagementSlot;
      nativeManagementSlot = null;
      await closeSessionSlot(prev, errors);
    }
    for (const domain of MANAGEMENT_SUB_DOMAINS) {
      const prevPortable = singletons.get(domain);
      if (prevPortable) {
        singletons.delete(domain);
        await closeSessionSlot(prevPortable, errors);
      }
    }

    portableManagementUnbacked = false;
    const slot = createSessionSlot("management", label, handle);
    nativeManagementSlot = slot;
    activateSessionSlot(slot);
    return slot;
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

    // 2. Call beginClose() on portable management/activity sessions so Rust emits
    //    `work.cancel_task` / `StopWatchJobProgress` BEFORE draining tasks & claims!
    for (const domain of ["subscriptions", "routes", "activity"]) {
      const slot = singletons.get(domain);
      if (slot && !slot.closed && typeof slot.handle?.beginClose === "function") {
        slot.closing = true;
        try {
          await slot.handle.beginClose();
        } catch {
          // Ignore beginClose errors if session already closed.
        }
      }
    }

    // 2b. Abort & drain thumbnail decodes, in-flight claims (P0 #13, P1-8), and host-only management tasks.
    await drainInFlightThumbnailTasks();
    const unsettledTasks = await drainInFlightManagementTasks(errors);

    // 3. Close multi-pane child sessions first (MediaStage keeps work consumer alive during close!).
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

    // 4. Close native management session if attached.
    if (nativeManagementSlot) {
      const mgmt = nativeManagementSlot;
      nativeManagementSlot = null;
      await closeSessionSlot(mgmt, errors);
    }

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
    for (const [label, lib] of [
      ["remoteSyncLibrary", remoteSyncLibrary],
      ["pairedManagementLibrary", pairedManagementLibrary],
      ["primaryLibrary", primaryLibrary],
    ]) {
      if (!lib) continue;
      if (label === "remoteSyncLibrary") remoteSyncLibrary = null;
      if (label === "pairedManagementLibrary") pairedManagementLibrary = null;
      if (label === "primaryLibrary") primaryLibrary = null;
      try {
        if (typeof lib.close === "function") {
          const libReport = await lib.close();
          const checked = validateLibraryCloseReport(label, libReport, errors);
          libraryReports[label] = checked.report;
        }
      } catch (error) {
        errors.push(`${label}.close(): ${error?.message ?? String(error)}`);
      } finally {
        releaseTrackedHandle(lib);
      }
    }

    pendingSaveAsLedger = null;
    saveAsLedgerRestoreFailed = false;
    portableManagementUnbacked = false;
    currentConnectionMeta = null;
    currentCapabilities = null;
    claimedActivityTaskIds.clear();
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

        // Load persisted workspace snapshot ONLY from trusted main-process file path (P0-2).
        const persistedWorkspaceJson = await readTrustedWorkspaceJson(
          persistencePaths.workspaceStorePath,
        );

        // Transition to open right before activating streams & consumers so initial work drains cleanly.
        lifecycleState = "open";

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

        if (typeof uiApp.openInspector === "function") {
          const slot = createSessionSlot("inspector", DEFAULT_SINGLETON_HANDLE_ID, uiApp.openInspector());
          singletons.set("inspector", slot);
          activateSessionSlot(slot);
        }
        if (typeof uiApp.openActionCenter === "function") {
          const slot = createSessionSlot(
            "actionCenter",
            DEFAULT_SINGLETON_HANDLE_ID,
            uiApp.openActionCenter(),
          );
          singletons.set("actionCenter", slot);
          activateSessionSlot(slot);
        }
        if (typeof uiApp.openConnection === "function") {
          const slot = createSessionSlot(
            "connection",
            DEFAULT_SINGLETON_HANDLE_ID,
            uiApp.openConnection(),
          );
          singletons.set("connection", slot);
          activateSessionSlot(slot);
        }
        if (typeof uiApp.openThumbnails === "function") {
          const slot = createSessionSlot(
            "thumbnails",
            DEFAULT_SINGLETON_HANDLE_ID,
            uiApp.openThumbnails(),
          );
          singletons.set("thumbnails", slot);
          activateSessionSlot(slot);
        }

        // P1-6: Wire real native Rust TroveUiManagement when daemon management.sock is configured;
        // otherwise use explicit managementWorkExecutor if provided, or fail-closed read-only sessions.
        const canAttachUnixMgmt =
          config.mode === "daemon" &&
          typeof config.managementSock === "string" &&
          config.managementSock.length > 0 &&
          hostPolicy.localManagement !== false &&
          typeof uiApp.attachManagementUnix === "function";

        if (canAttachUnixMgmt) {
          const mgmtHandle = uiApp.attachManagementUnix(config.managementSock, config.workspaceId);
          await attachNativeManagementHandle(mgmtHandle, `unix:${config.workspaceId}`);
        } else {
          const hasExecutor = typeof managementWorkExecutor === "function";
          portableManagementUnbacked = !hasExecutor;
          const allowControl = hasExecutor && !hostPolicy.readOnlyCeiling ? hostPolicy.canControlJobs : false;
          const allowSubs = hasExecutor && !hostPolicy.readOnlyCeiling ? hostPolicy.canManageSubscriptions : false;
          const allowRoutes = hasExecutor && !hostPolicy.readOnlyCeiling ? hostPolicy.canManageRoutes : false;

          if (typeof uiApp.openActivity === "function") {
            const slot = createSessionSlot(
              "activity",
              DEFAULT_SINGLETON_HANDLE_ID,
              uiApp.openActivity(hostPolicy.managementNodeId, allowControl),
            );
            singletons.set("activity", slot);
            activateSessionSlot(slot);
          }
          if (typeof uiApp.openSubscriptions === "function") {
            const slot = createSessionSlot(
              "subscriptions",
              DEFAULT_SINGLETON_HANDLE_ID,
              uiApp.openSubscriptions(hostPolicy.managementNodeId, allowSubs),
            );
            singletons.set("subscriptions", slot);
            activateSessionSlot(slot);
          }
          if (typeof uiApp.openRoutes === "function") {
            const slot = createSessionSlot(
              "routes",
              DEFAULT_SINGLETON_HANDLE_ID,
              uiApp.openRoutes(hostPolicy.managementNodeId, allowRoutes),
            );
            singletons.set("routes", slot);
            activateSessionSlot(slot);
          }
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
          readOnlyCeiling: hostPolicy.readOnlyCeiling,
          nativeManagementAttached: Boolean(nativeManagementSlot),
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
          nativeManagementAttached: Boolean(nativeManagementSlot),
          saveAsLedgerRestoreFailed,
          capabilities: currentCapabilities,
          domains: [
            ...Array.from(singletons.keys()),
            ...(nativeManagementSlot ? MANAGEMENT_SUB_DOMAINS : []),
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
          if (typeof uiApp.detachRemoteSyncLibrary === "function") {
            await uiApp.detachRemoteSyncLibrary();
          }
          if (typeof prev.close === "function") {
            const report = await prev.close();
            validateLibraryCloseReport("remoteSyncLibrary", report, closeErrors);
          }
        } finally {
          releaseTrackedHandle(prev);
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
        try {
          if (typeof prev.close === "function") {
            const report = await prev.close();
            validateLibraryCloseReport("pairedManagementLibrary", report, closeErrors);
          }
        } finally {
          releaseTrackedHandle(prev);
        }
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
        if (typeof uiApp.attachManagementPairedLibrary === "function") {
          mgmtHandle = await uiApp.attachManagementPairedLibrary(
            nodeId,
            lib,
            managementToken,
            workspaceId,
          );
          await attachNativeManagementHandle(mgmtHandle, `paired:${nodeId}`);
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
        currentConnectionMeta.nativeManagementAttached = Boolean(nativeManagementSlot);
      }
      return { cacheDir, nodeId, nativeManagementAttached: Boolean(nativeManagementSlot) };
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
        if (slot) {
          singletons.delete("viewEditor");
          await closeSessionSlot(slot, []);
        } else {
          try {
            await editorHandle?.close?.();
          } finally {
            safeReleaseUntracked(editorHandle);
          }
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
    if (typeof wsSlot.handle.computeLayoutJson !== "function") {
      throw makeHostError("UNSUPPORTED", "Workspace handle does not support computeLayoutJson");
    }
    const rawLayout = wsSlot.handle.computeLayoutJson(bounds.width, bounds.height, chromeJson);
    const parsed = safeJsonParse(rawLayout);
    if (!parsed || typeof parsed !== "object") {
      throw makeHostError("INTERNAL", "Workspace computeLayoutJson returned invalid JSON");
    }
    return parsed;
  }

  function openBatchView(rawRequest) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const request = validateOpenBatchViewRequest(rawRequest);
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
        if (slot) {
          views.delete(request.paneId);
          await closeSessionSlot(slot, []);
        } else {
          try {
            await handle?.close?.();
          } catch {
            // Preserve original error.
          } finally {
            safeReleaseUntracked(handle);
          }
        }
        throw error;
      }
    });
  }

  async function setViewportAnchor(rawRequest) {
    assertOpenAndConnected();
    const request = validateSetViewportAnchorRequest(rawRequest);
    const slot = views.get(request.paneId);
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
      views.get(request.paneId)?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, "view", request.paneId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("view", request.paneId)) ?? null;
    }
    return enqueueSnapshot("view", request.paneId, envelope, {
      slot,
      flushImmediately: false,
    });
  }

  async function reloadViewDefinition(rawRequest) {
    assertOpenAndConnected();
    const request = validateReloadViewDefinitionRequest(rawRequest);
    const slot = views.get(request.paneId);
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
      views.get(request.paneId)?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, "view", request.paneId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey("view", request.paneId)) ?? null;
    }
    return enqueueSnapshot("view", request.paneId, envelope, {
      slot,
      flushImmediately: true,
    });
  }

  async function dispatchViewRowAction(rawRequest) {
    assertOpenAndConnected();
    const request = validateDispatchViewRowActionRequest(rawRequest);
    const viewSlot = views.get(request.paneId);
    if (!viewSlot || viewSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", `View session "${request.paneId}" is not open`);
    }
    const actionSlot = singletons.get("actionCenter");
    if (!actionSlot || actionSlot.closed) {
      throw makeHostError("SESSION_NOT_OPEN", "ActionCenter session is not open");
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

  function extractInspectorWorkRatingContext(snap, workId) {
    if (!snap || typeof snap !== "object") return null;
    if (snap.phase?.phase !== "ready" || !snap.detail) return null;
    const disambig = snap.detail.disambiguation;
    let resolvedWorkId = snap.resolved_work_id ?? null;
    if (!resolvedWorkId && disambig) {
      if (disambig.kind === "single_work") resolvedWorkId = disambig.work_id;
      else if (disambig.kind === "ambiguous_multi_work") {
        resolvedWorkId = disambig.chosen_work_id ?? null;
      }
    }
    if (resolvedWorkId !== workId) return null;
    const version = snap.detail.expected_version;
    if (!Array.isArray(version) || version.length === 0) return null;
    return {
      work_id: workId,
      expected_version: version,
      previous_rating100: snap.detail.rating100 ?? null,
      binding_id: snap.resolved_binding_id ?? snap.target?.binding_id ?? null,
    };
  }

  function extractViewRowWorkRatingContext(snap, workId) {
    if (!snap || typeof snap !== "object") return null;
    const checkRow = (row) => {
      if (!row || row.work_id !== workId) return null;
      if (!Array.isArray(row.work_version) || row.work_version.length === 0) return null;
      return {
        work_id: workId,
        expected_version: row.work_version,
        previous_rating100: row.current_rating100 ?? null,
        binding_id: row.binding?.binding_id ?? null,
      };
    };
    for (const row of snap.rows ?? []) {
      const match = checkRow(row);
      if (match) return match;
    }
    const nav = snap.column_navigator;
    if (nav) {
      const fromInspectorFile = checkRow(nav.inspector_file);
      if (fromInspectorFile) return fromInspectorFile;
      for (const col of nav.columns ?? []) {
        for (const row of col.rows ?? []) {
          const match = checkRow(row);
          if (match) return match;
        }
      }
    }
    return null;
  }

  function resolveWorkRatingContext(rawRequest) {
    assertOpenAndConnected();
    const { workId } = validateResolveWorkRatingContextRequest(rawRequest);

    // 1. Authoritative hydrated pane-local & default Inspector snapshots
    for (const [paneId] of inspectors.entries()) {
      const cursor = latestSnapshots.get(snapshotKey("inspector", paneId));
      const parsed = safeJsonParse(cursor?.payloadJson);
      const found = extractInspectorWorkRatingContext(parsed, workId);
      if (found) return found;
    }
    const defaultInspectorCursor = latestSnapshots.get(
      snapshotKey("inspector", DEFAULT_SINGLETON_HANDLE_ID),
    );
    const defaultInspectorMatch = extractInspectorWorkRatingContext(
      safeJsonParse(defaultInspectorCursor?.payloadJson),
      workId,
    );
    if (defaultInspectorMatch) return defaultInspectorMatch;

    // 2. Authoritative open View snapshots
    for (const [paneId] of views.entries()) {
      const cursor = latestSnapshots.get(snapshotKey("view", paneId));
      const parsed = safeJsonParse(cursor?.payloadJson);
      const found = extractViewRowWorkRatingContext(parsed, workId);
      if (found) return found;
    }

    return null;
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
    if (!binding || typeof binding !== "object") return null;
    if (
      typeof binding.file_id !== "string" ||
      binding.file_id.length === 0 ||
      typeof binding.expected_hash !== "string" ||
      binding.expected_hash.length === 0 ||
      typeof binding.row_id !== "string" ||
      binding.row_id.length === 0 ||
      typeof binding.title !== "string" ||
      typeof binding.expected_size !== "number" ||
      typeof binding.media_kind !== "string"
    ) {
      return null;
    }
    return {
      session_id: `workspace-restore:${tabId || "default"}`,
      query_generation: 0,
      row_id: binding.row_id,
      title: binding.title,
      ...(binding.work_id != null ? { work_id: binding.work_id } : {}),
      ...(binding.artifact_id != null ? { artifact_id: binding.artifact_id } : {}),
      ...(binding.binding_id != null ? { binding_id: binding.binding_id } : {}),
      file_id: binding.file_id,
      expected_hash: binding.expected_hash,
      expected_size: binding.expected_size,
      ...(binding.alias_occurrence != null ? { alias_occurrence: binding.alias_occurrence } : {}),
      media_kind: binding.media_kind,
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
        if (slot) {
          map.delete(request.paneId);
          await closeSessionSlot(slot, []);
        } else {
          try {
            await handle?.close?.();
          } catch {
            // Preserve original registration error.
          } finally {
            safeReleaseUntracked(handle);
          }
        }
        throw error;
      }
    });
  }

  function closePaneSession(rawRequest) {
    return serializeLifecycle(async () => {
      assertOpenAndConnected();
      const request = validateClosePaneSessionRequest(rawRequest);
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

    // P1-6: Route subscriptions / routes / activity to native Rust TroveUiManagement when attached.
    if (
      nativeManagementSlot &&
      (request.domain === "subscriptions" ||
        request.domain === "routes" ||
        request.domain === "activity")
    ) {
      const mgmtSlot = nativeManagementSlot;
      const instanceId = mgmtSlot.sessionInstanceId;
      let envelope;
      if (request.domain === "subscriptions") {
        envelope = await mgmtSlot.handle.dispatchSubscriptionJson(request.intentJson);
      } else if (request.domain === "routes") {
        envelope = await mgmtSlot.handle.dispatchRouteJson(request.intentJson);
      } else {
        envelope = await mgmtSlot.handle.dispatchActivityJson(request.intentJson);
      }
      if (
        !isHostOpen() ||
        mgmtSlot.closed ||
        nativeManagementSlot?.sessionInstanceId !== instanceId
      ) {
        return null;
      }
      const cursors = publishNativeManagementEnvelope(mgmtSlot, envelope, {
        flushImmediately: request.flushImmediately,
      });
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
      request.domain === "inspector" &&
      request.handleId !== DEFAULT_SINGLETON_HANDLE_ID &&
      !inspectors.has(request.handleId)
    ) {
      await openPaneSession({ domain: "inspector", paneId: request.handleId });
    }

    const slot = getActiveSlot(request.domain, request.handleId);
    if (!slot || slot.closed) {
      throw makeHostError(
        "SESSION_NOT_OPEN",
        `Session "${request.domain}" (${request.handleId}) is not open`,
      );
    }
    const instanceId = slot.sessionInstanceId;
    let envelope;
    if (request.domain === "viewEditor") {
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
      getActiveSlot(request.domain, request.handleId)?.sessionInstanceId !== instanceId ||
      !isSlotEnvelopeCurrent(slot, request.domain, request.handleId, envelope)
    ) {
      return latestSnapshots.get(snapshotKey(request.domain, request.handleId)) ?? null;
    }

    let mediaStream;
    let thumbnailUrls;
    if (request.domain === "mediaStage") {
      mediaStream = syncMediaStageProtocolBinding(slot, envelope);
    } else if (request.domain === "thumbnails") {
      thumbnailUrls = currentThumbnailUrlsSnapshot();
    }

    const cursor = enqueueSnapshot(request.domain, request.handleId, envelope, {
      slot,
      mediaStream,
      thumbnailUrls,
      flushImmediately: request.flushImmediately,
    });

    if (request.domain === "mediaStage") {
      triggerMediaStageWorkDrain(slot);
    } else if (request.domain === "thumbnails") {
      triggerThumbnailWorkDrain(slot);
    } else if (request.domain === "workspace") {
      triggerWorkspaceWorkDrain(slot);
    } else if (
      request.domain === "subscriptions" ||
      request.domain === "routes" ||
      request.domain === "activity"
    ) {
      triggerManagementWorkDrain(request.domain, slot);
    }

    return cursor;
  }

  function getSnapshot(domain, handleId) {
    assertUiDomain(domain);
    const key = snapshotKey(domain, handleId);
    return latestSnapshots.get(key) ?? null;
  }

  function getCapabilities() {
    return {
      connected: isHostOpen(),
      lifecycleState,
      connectionInstanceId,
      hostPolicy,
      saveAsLedgerRestoreFailed,
      nativeManagementAttached: Boolean(nativeManagementSlot),
      portableManagementUnbacked,
      connection: currentConnectionMeta
        ? {
            mode: currentConnectionMeta.mode,
            workspaceId: currentConnectionMeta.workspaceId,
            nodeId: currentConnectionMeta.nodeId,
            readOnlyCeiling: currentConnectionMeta.readOnlyCeiling,
            nativeManagementAttached: currentConnectionMeta.nativeManagementAttached,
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
    openMediaSequenceFromView,
    resolveWorkRatingContext,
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
      nativeManagementAttached: Boolean(nativeManagementSlot),
      saveAsLedgerRestoreFailed,
      batchSeq,
    }),
  };
}
