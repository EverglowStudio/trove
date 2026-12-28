/**
 * Zero-copy `trove-media://` custom protocol handler for Trove Electron main process.
 *
 * Streams media bytes directly from Rust `TroveMediaSession.readAt()` into a
 * bounded Fetch `ReadableStream` (<= 256 KiB per pull) with:
 * - RFC 9110 Range, ETag / If-None-Match / If-Range validation,
 * - constant-time 256-bit per-session capability token authentication,
 * - live `TroveMediaSession.snapshot().generation` read tracking (never conflated
 *   with UI `active_media_generation`, with bounded retry on `Stale` and explicit
 *   stream error instead of silent truncated EOF),
 * - Rust `reserveResource("Compressed")` lease accounting + global in-flight
 *   host-copy byte budget semaphore across all concurrent streams,
 * - single idempotent `finalizeStream()` covering normal EOF, sync `readAt()`
 *   throws, async read rejections, `AbortSignal`, reader cancel, and revocation,
 * - immediate Rust `TroveMediaReadTask.cancel()` propagation on abort/seek/revoke,
 * - bounded LRU thumbnail serving + eviction (`trove-media://thumb/<token>/<key>`).
 *
 * Media bytes NEVER traverse Electron IPC and are NEVER buffered whole in JS heap.
 */

import crypto from "node:crypto";

export const TROVE_MEDIA_SCHEME = "trove-media";

export const TROVE_MEDIA_SCHEME_PRIVILEGES = Object.freeze({
  standard: true,
  secure: true,
  supportFetchAPI: true,
  stream: true,
  corsEnabled: true,
});

export const DEFAULT_MAX_CHUNK_BYTES = 256 * 1024;
export const DEFAULT_GLOBAL_COPY_BUDGET_BYTES = 16 * 1024 * 1024;
export const DEFAULT_THUMB_MAX_TOTAL_BYTES = 32 * 1024 * 1024;
export const DEFAULT_THUMB_MAX_ENTRY_BYTES = 2 * 1024 * 1024;
const MAX_LATENCY_SAMPLES = 1024;
const MAX_STALE_RETRIES_PER_PULL = 1;

function generateSessionToken() {
  return crypto.randomBytes(32).toString("base64url");
}

function normalizeEtag(rawEtag, fallbackSeed) {
  if (typeof rawEtag === "string" && rawEtag.trim().length > 0) {
    const trimmed = rawEtag.trim();
    if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
      return trimmed;
    }
    if (trimmed.startsWith('W/"') && trimmed.endsWith('"') && trimmed.length >= 4) {
      return trimmed.slice(2);
    }
    return `"${trimmed.replace(/"/g, "")}"`;
  }
  const digest = crypto.createHash("sha256").update(String(fallbackSeed)).digest("hex").slice(0, 24);
  return `"${digest}"`;
}

function stripWeakPrefix(tag) {
  const trimmed = tag.trim();
  if (trimmed.startsWith("W/") || trimmed.startsWith("w/")) {
    return trimmed.slice(2).trim();
  }
  return trimmed;
}

/**
 * RFC 9110 §13.1.2 weak comparison for `If-None-Match`.
 */
export function matchesIfNoneMatch(headerValue, etag) {
  if (typeof headerValue !== "string" || headerValue.trim().length === 0) {
    return false;
  }
  const trimmed = headerValue.trim();
  if (trimmed === "*") {
    return true;
  }
  const target = stripWeakPrefix(etag);
  const tags = trimmed.match(/(?:W\/)?"(?:\\.|[^"\\])*"/g);
  if (!tags) return false;
  return tags.some((candidate) => stripWeakPrefix(candidate) === target);
}

/**
 * RFC 9110 §13.1.5 strong ETag comparison for `If-Range`.
 */
export function matchesIfRange(headerValue, etag) {
  if (typeof headerValue !== "string" || headerValue.trim().length === 0) {
    return true;
  }
  const trimmed = headerValue.trim();
  if (trimmed.startsWith("W/") || trimmed.startsWith("w/")) {
    return false;
  }
  if (!trimmed.startsWith('"') || !trimmed.endsWith('"')) {
    return false;
  }
  return trimmed === etag;
}

/**
 * RFC 9110 §14.1.2 single byte-range parser.
 * Supports `bytes=start-end`, `bytes=start-`, and `bytes=-suffix`.
 * Rejects invalid syntax, multi-range requests, inverted ranges, and out-of-bounds starts.
 */
export function parseByteRange(rangeHeader, sizeBytes) {
  if (typeof rangeHeader !== "string") {
    return { ok: false, status: 416 };
  }
  if (!Number.isSafeInteger(sizeBytes) || sizeBytes <= 0) {
    return { ok: false, status: 416 };
  }
  const trimmed = rangeHeader.trim();
  const match = /^bytes=([0-9]*)-([0-9]*)$/i.exec(trimmed);
  if (!match) {
    return { ok: false, status: 416 };
  }
  const [, startStr, endStr] = match;
  if (startStr === "" && endStr === "") {
    return { ok: false, status: 416 };
  }

  let start;
  let end;
  if (startStr === "") {
    const suffix = Number(endStr);
    if (!Number.isSafeInteger(suffix) || suffix <= 0) {
      return { ok: false, status: 416 };
    }
    start = Math.max(0, sizeBytes - suffix);
    end = sizeBytes - 1;
  } else if (endStr === "") {
    start = Number(startStr);
    if (!Number.isSafeInteger(start) || start < 0 || start >= sizeBytes) {
      return { ok: false, status: 416 };
    }
    end = sizeBytes - 1;
  } else {
    start = Number(startStr);
    end = Number(endStr);
    if (
      !Number.isSafeInteger(start) ||
      !Number.isSafeInteger(end) ||
      start < 0 ||
      start > end ||
      start >= sizeBytes
    ) {
      return { ok: false, status: 416 };
    }
    if (end >= sizeBytes) {
      end = sizeBytes - 1;
    }
  }

  return {
    ok: true,
    start,
    end,
    length: end - start + 1,
  };
}

function isStaleReadError(error) {
  if (!error || typeof error !== "object") return false;
  if (error.variant === "Stale") return true;
  const msg = typeof error.message === "string" ? error.message.toLowerCase() : "";
  return msg.includes("generation") && msg.includes("stale");
}

function isCancelledReadError(error) {
  if (!error || typeof error !== "object") return false;
  if (isStaleReadError(error)) return false;
  if (error.name === "AbortError") return true;
  if (error.errorName === "UniffiCancelled") return true;
  if (error.variant === "Cancelled" || error.variant === "Closed") {
    return true;
  }
  const msg = typeof error.message === "string" ? error.message.toLowerCase() : "";
  return msg.includes("cancelled") || msg.includes("canceled");
}

function safeRelease(releaseReference, handle) {
  if (handle == null || typeof releaseReference !== "function") return;
  try {
    releaseReference(handle);
  } catch {
    // Release errors must never mask stream cancellation or leak sibling handles.
  }
}

function securityHeaders(extra = {}) {
  return {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    ...extra,
  };
}

const MAX_U64_BIGINT = 18446744073709551615n;
const CANONICAL_U64_RE = /^(0|[1-9][0-9]{0,19})$/;

function normalizeOptionalUiGeneration(value) {
  if (value === undefined || value === null) return null;
  if (typeof value === "bigint") {
    if (value < 0n || value > MAX_U64_BIGINT) {
      throw new RangeError(`mediaGeneration out of u64 range: ${value.toString()}`);
    }
    return value.toString(10);
  }
  if (typeof value === "string") {
    if (!CANONICAL_U64_RE.test(value) || BigInt(value) > MAX_U64_BIGINT) {
      throw new RangeError(`Expected canonical decimal u64 mediaGeneration, got ${JSON.stringify(value)}`);
    }
    return value;
  }
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) {
    return String(value);
  }
  throw new RangeError(`Expected lossless u64 mediaGeneration, got ${String(value)}`);
}

function toBigIntUint(value, fallback = 1n) {
  if (typeof value === "bigint") return value >= 0n ? value : fallback;
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  return fallback;
}

/**
 * Global byte-budget semaphore enforcing a strict memory ceiling across all
 * concurrent host-copy buffers in `trove-media://` streams with AbortSignal support.
 */
function createByteBudgetSemaphore(maxBytes) {
  let usedBytes = 0;
  let peakBytes = 0;
  /** @type {Array<{ bytes: number, resolve: Function, reject: Function, cleanup: Function }>} */
  const waiters = [];

  function grantWaiters() {
    while (waiters.length > 0) {
      const next = waiters[0];
      if (usedBytes + next.bytes <= maxBytes) {
        waiters.shift();
        next.cleanup();
        usedBytes += next.bytes;
        if (usedBytes > peakBytes) peakBytes = usedBytes;
        next.resolve(makePermit(next.bytes));
      } else {
        break;
      }
    }
  }

  function makePermit(bytes) {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      usedBytes = Math.max(0, usedBytes - bytes);
      grantWaiters();
    };
  }

  function acquire(rawBytes, signal) {
    const bytes = Math.max(0, Math.min(rawBytes, maxBytes));
    if (bytes === 0) {
      return Promise.resolve(() => {});
    }
    if (signal?.aborted) {
      const err = new Error("Host copy budget acquisition aborted");
      err.name = "AbortError";
      return Promise.reject(err);
    }
    if (waiters.length === 0 && usedBytes + bytes <= maxBytes) {
      usedBytes += bytes;
      if (usedBytes > peakBytes) peakBytes = usedBytes;
      return Promise.resolve(makePermit(bytes));
    }

    return new Promise((resolve, reject) => {
      const onAbort = () => {
        const idx = waiters.indexOf(entry);
        if (idx !== -1) waiters.splice(idx, 1);
        const err = new Error("Host copy budget acquisition aborted");
        err.name = "AbortError";
        reject(err);
      };
      const cleanup = () => {
        if (signal) signal.removeEventListener("abort", onAbort);
      };
      const entry = { bytes, resolve, reject, cleanup };
      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      waiters.push(entry);
    });
  }

  return {
    acquire,
    getUsedBytes: () => usedBytes,
    getPeakBytes: () => peakBytes,
    getWaiterCount: () => waiters.length,
    getMaxBytes: () => maxBytes,
  };
}

/**
 * Create the zero-copy `trove-media://` protocol controller.
 */
export function createMediaProtocolController({
  releaseReference,
  maxChunkBytes = DEFAULT_MAX_CHUNK_BYTES,
  globalCopyBudgetBytes = DEFAULT_GLOBAL_COPY_BUDGET_BYTES,
  priority = "Visible",
  thumbMaxTotalBytes = DEFAULT_THUMB_MAX_TOTAL_BYTES,
  thumbMaxEntryBytes = DEFAULT_THUMB_MAX_ENTRY_BYTES,
  isTrustedOrigin = null,
  clock = () => performance.now(),
} = {}) {
  if (
    !Number.isSafeInteger(maxChunkBytes) ||
    maxChunkBytes <= 0 ||
    maxChunkBytes > DEFAULT_MAX_CHUNK_BYTES
  ) {
    throw new RangeError(
      `maxChunkBytes must be a positive integer <= ${DEFAULT_MAX_CHUNK_BYTES} bytes (256 KiB)`,
    );
  }
  if (!Number.isSafeInteger(globalCopyBudgetBytes) || globalCopyBudgetBytes < maxChunkBytes) {
    throw new RangeError(
      `globalCopyBudgetBytes must be an integer >= maxChunkBytes (${maxChunkBytes})`,
    );
  }
  if (!Number.isSafeInteger(thumbMaxTotalBytes) || thumbMaxTotalBytes <= 0) {
    throw new RangeError("thumbMaxTotalBytes must be a positive integer");
  }
  if (!Number.isSafeInteger(thumbMaxEntryBytes) || thumbMaxEntryBytes <= 0) {
    throw new RangeError("thumbMaxEntryBytes must be a positive integer");
  }

  let sessionToken = generateSessionToken();
  let sessionTokenBuf = Buffer.from(sessionToken, "utf8");
  let closed = false;
  let nextHandleSeq = 1;

  const globalCopyBudget = createByteBudgetSemaphore(globalCopyBudgetBytes);

  /** @type {Map<string, any>} */
  const mediaByHandleId = new Map();
  /** @type {Map<string, string>} */
  const handleIdByPaneId = new Map();
  /** @type {Set<any>} */
  const allActiveStreams = new Set();

  // Bounded LRU thumbnail store (Map insertion order = LRU -> MRU).
  /** @type {Map<string, { key: string, bytes: Uint8Array, contentType: string, etag: string }>} */
  const thumbCache = new Map();
  let thumbTotalBytes = 0;

  const telemetry = {
    activeStreams: 0,
    completedStreams: 0,
    abortedStreams: 0,
    erroredStreams: 0,
    bytesStreamed: 0,
    maxChunkBytesObserved: 0,
    staleRetries: 0,
    firstByteLatenciesMs: [],
  };

  function recordFirstByteLatency(ms) {
    if (telemetry.firstByteLatenciesMs.length >= MAX_LATENCY_SAMPLES) {
      telemetry.firstByteLatenciesMs.shift();
    }
    telemetry.firstByteLatenciesMs.push(ms);
  }

  function verifyToken(candidate) {
    if (closed || typeof candidate !== "string" || candidate.length === 0) {
      return false;
    }
    const candidateBuf = Buffer.from(candidate, "utf8");
    if (candidateBuf.length !== sessionTokenBuf.length) {
      return false;
    }
    return crypto.timingSafeEqual(candidateBuf, sessionTokenBuf);
  }

  function readSessionGeneration(mediaSession, fallback = 1n) {
    if (typeof mediaSession?.snapshot === "function") {
      try {
        const snap = mediaSession.snapshot();
        if (snap && snap.generation !== undefined && snap.generation !== null) {
          return toBigIntUint(snap.generation, fallback);
        }
      } catch {
        // Fall back to last known session generation.
      }
    }
    return fallback;
  }

  function releaseEntryHandles(entry) {
    if (entry.handlesReleased) return;
    entry.handlesReleased = true;
    if (entry.ownsMediaSession && entry.mediaSession) {
      safeRelease(releaseReference, entry.mediaSession);
    }
    if (entry.mediaHandle) {
      safeRelease(releaseReference, entry.mediaHandle);
    }
  }

  function revokeMediaEntry(entry, reason = "revoked") {
    if (!entry || entry.revoked) return [];
    entry.revoked = true;
    mediaByHandleId.delete(entry.handleId);
    if (entry.paneId && handleIdByPaneId.get(entry.paneId) === entry.handleId) {
      handleIdByPaneId.delete(entry.paneId);
    }

    const settlePromises = [];
    for (const stream of Array.from(entry.activeStreams)) {
      stream.abort(reason);
      settlePromises.push(stream.settled);
    }
    if (entry.activeStreams.size === 0) {
      releaseEntryHandles(entry);
    }
    return settlePromises;
  }

  function parseRequestUrl(rawUrl) {
    let parsed;
    try {
      parsed = new URL(rawUrl);
    } catch {
      return null;
    }
    if (parsed.protocol !== `${TROVE_MEDIA_SCHEME}:`) {
      return null;
    }
    const kind = parsed.hostname;
    if (kind !== "media" && kind !== "thumb") {
      return null;
    }
    if (parsed.search.length > 0 || parsed.hash.length > 0) {
      return null;
    }
    const segments = parsed.pathname.split("/").filter((part) => part.length > 0);
    if (segments.length !== 2) {
      return null;
    }
    const [token, rawId] = segments;
    let id;
    try {
      id = decodeURIComponent(rawId);
    } catch {
      return null;
    }
    if (!token || !id || id.includes("/") || id.includes("\\")) {
      return null;
    }
    return { kind, token, id };
  }

  /**
   * Register a Rust media handle for zero-copy streaming.
   * Always derives the read generation from `mediaSession.snapshot().generation`
   * (never from UI `active_media_generation`!).
   */
  function registerMedia({
    paneId = null,
    mediaHandle,
    mediaSession = null,
    contentType,
    sizeBytes,
    etag,
    mediaGeneration = null,
  }) {
    if (closed) {
      safeRelease(releaseReference, mediaSession);
      safeRelease(releaseReference, mediaHandle);
      throw new Error("Media protocol controller is closed");
    }
    if (!mediaHandle && !mediaSession) {
      throw new TypeError("registerMedia requires mediaHandle or mediaSession");
    }
    const uiMediaGeneration = normalizeOptionalUiGeneration(mediaGeneration);

    let info = null;
    if (mediaHandle && typeof mediaHandle.info === "function") {
      try {
        info = mediaHandle.info();
      } catch {
        info = null;
      }
    }

    let resolvedSession = mediaSession;
    let ownsMediaSession = false;
    if (!resolvedSession) {
      if (typeof mediaHandle.media === "function") {
        resolvedSession = mediaHandle.media();
        ownsMediaSession = true;
      } else if (typeof mediaHandle.readAt === "function") {
        resolvedSession = mediaHandle;
        ownsMediaSession = false;
      }
    }
    if (!resolvedSession || typeof resolvedSession.readAt !== "function") {
      if (ownsMediaSession) safeRelease(releaseReference, resolvedSession);
      safeRelease(releaseReference, mediaHandle);
      throw new TypeError("Media handle does not expose a readable TroveMediaSession.readAt()");
    }

    const rawSize =
      sizeBytes !== undefined
        ? Number(sizeBytes)
        : info?.file?.size !== undefined
          ? Number(info.file.size)
          : resolvedSession.snapshot?.()?.source?.size !== undefined
            ? Number(resolvedSession.snapshot().source.size)
            : NaN;
    if (!Number.isSafeInteger(rawSize) || rawSize < 0) {
      if (ownsMediaSession) safeRelease(releaseReference, resolvedSession);
      safeRelease(releaseReference, mediaHandle);
      throw new RangeError(`Invalid media sizeBytes: ${String(rawSize)}`);
    }

    const resolvedContentType =
      typeof contentType === "string" && contentType.trim().length > 0
        ? contentType.trim()
        : info?.file?.mediaType || info?.file?.media_type || "application/octet-stream";

    // Always anchor to the real TroveMediaSession generation (starts at 1 in weft-media).
    const initialSessionGeneration = readSessionGeneration(resolvedSession, 1n);

    const handleId = `m${nextHandleSeq++}-${crypto.randomBytes(8).toString("hex")}`;
    const resolvedEtag = normalizeEtag(
      etag ?? info?.file?.hash,
      `${handleId}:${rawSize}:${initialSessionGeneration.toString()}`,
    );

    if (typeof paneId === "string" && paneId.length > 0) {
      const existingHandleId = handleIdByPaneId.get(paneId);
      if (existingHandleId) {
        const prevEntry = mediaByHandleId.get(existingHandleId);
        if (prevEntry) {
          revokeMediaEntry(prevEntry, "pane_media_replaced");
        }
      }
      handleIdByPaneId.set(paneId, handleId);
    }

    const entry = {
      handleId,
      paneId: typeof paneId === "string" && paneId.length > 0 ? paneId : null,
      mediaHandle: mediaHandle ?? null,
      mediaSession: resolvedSession,
      ownsMediaSession,
      contentType: resolvedContentType,
      sizeBytes: rawSize,
      etag: resolvedEtag,
      sessionGeneration: initialSessionGeneration,
      uiMediaGeneration,
      activeStreams: new Set(),
      revoked: false,
      handlesReleased: false,
    };
    mediaByHandleId.set(handleId, entry);

    return {
      handleId,
      url: `${TROVE_MEDIA_SCHEME}://media/${sessionToken}/${handleId}`,
      contentType: entry.contentType,
      sizeBytes: entry.sizeBytes,
      etag: entry.etag,
      sessionGeneration: entry.sessionGeneration.toString(10),
      ...(uiMediaGeneration !== null ? { mediaGeneration: uiMediaGeneration } : {}),
    };
  }

  function unregisterMedia(handleId) {
    const entry = mediaByHandleId.get(handleId);
    if (!entry) return Promise.resolve();
    const pending = revokeMediaEntry(entry, "unregistered");
    return Promise.all(pending).then(() => undefined);
  }

  function unregisterPane(paneId) {
    const handleId = handleIdByPaneId.get(paneId);
    if (!handleId) return Promise.resolve();
    return unregisterMedia(handleId);
  }

  function registerThumbnail({ key, bytes, contentType = "image/webp", etag }) {
    if (closed) {
      throw new Error("Media protocol controller is closed");
    }
    if (typeof key !== "string" || key.trim().length === 0 || key.length > 256) {
      throw new TypeError("Thumbnail key must be a non-empty string up to 256 characters");
    }
    if (key.includes("/") || key.includes("\\")) {
      throw new RangeError("Thumbnail key must not contain path separators");
    }
    const view =
      bytes instanceof Uint8Array
        ? bytes
        : bytes instanceof ArrayBuffer
          ? new Uint8Array(bytes)
          : ArrayBuffer.isView(bytes)
            ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
            : null;
    if (!view) {
      throw new TypeError("Thumbnail bytes must be a Uint8Array or ArrayBuffer");
    }
    if (view.byteLength > thumbMaxEntryBytes) {
      throw new RangeError(
        `Thumbnail "${key}" (${view.byteLength} bytes) exceeds maximum entry size (${thumbMaxEntryBytes} bytes)`,
      );
    }

    const existing = thumbCache.get(key);
    if (existing) {
      thumbTotalBytes -= existing.bytes.byteLength;
      thumbCache.delete(key);
    }

    while (thumbTotalBytes + view.byteLength > thumbMaxTotalBytes && thumbCache.size > 0) {
      const oldestKey = thumbCache.keys().next().value;
      const oldest = thumbCache.get(oldestKey);
      thumbCache.delete(oldestKey);
      if (oldest) {
        thumbTotalBytes -= oldest.bytes.byteLength;
      }
    }

    const resolvedEtag = normalizeEtag(
      etag,
      crypto.createHash("sha256").update(view).digest("hex").slice(0, 24),
    );
    const entry = {
      key,
      bytes: view,
      contentType:
        typeof contentType === "string" && contentType.trim().length > 0
          ? contentType.trim()
          : "image/webp",
      etag: resolvedEtag,
    };
    thumbCache.set(key, entry);
    thumbTotalBytes += view.byteLength;

    return {
      key,
      url: `${TROVE_MEDIA_SCHEME}://thumb/${sessionToken}/${encodeURIComponent(key)}`,
      contentType: entry.contentType,
      sizeBytes: view.byteLength,
      etag: entry.etag,
    };
  }

  function evictThumbnail(key) {
    const existing = thumbCache.get(key);
    if (!existing) return false;
    thumbCache.delete(key);
    thumbTotalBytes = Math.max(0, thumbTotalBytes - existing.bytes.byteLength);
    return true;
  }

  function getThumbnailUrl(key) {
    if (!thumbCache.has(key) || closed) return null;
    return `${TROVE_MEDIA_SCHEME}://thumb/${sessionToken}/${encodeURIComponent(key)}`;
  }

  function rotateSessionToken() {
    sessionToken = generateSessionToken();
    sessionTokenBuf = Buffer.from(sessionToken, "utf8");
    const pending = [];
    for (const stream of Array.from(allActiveStreams)) {
      stream.abort("token_rotated");
      pending.push(stream.settled);
    }
    return {
      token: sessionToken,
      drain: () => Promise.all(pending).then(() => undefined),
    };
  }

  async function revokeAll() {
    sessionToken = generateSessionToken();
    sessionTokenBuf = Buffer.from(sessionToken, "utf8");
    const pending = [];
    for (const entry of Array.from(mediaByHandleId.values())) {
      pending.push(...revokeMediaEntry(entry, "revoked_all"));
    }
    for (const stream of Array.from(allActiveStreams)) {
      stream.abort("revoked_all");
      pending.push(stream.settled);
    }
    handleIdByPaneId.clear();
    thumbCache.clear();
    thumbTotalBytes = 0;
    await Promise.all(pending);
  }

  async function close() {
    closed = true;
    await revokeAll();
  }

  function createMediaStream(entry, start, end, signal) {
    const requestStartMs = clock();
    const endExclusive = end + 1;
    let cursor = start;
    let activeTask = null;
    let inFlightPull = null;
    let pullActive = false;
    let streamController = null;
    let aborted = false;
    let completed = false;
    let errored = false;
    let finalized = false;
    let firstByteRecorded = false;

    // Lease + global byte budget held for the currently queued chunk in ReadableStream.
    /** @type {{ budgetRelease: Function | null, rustLease: any | null } | null} */
    let heldChunkLease = null;

    const streamAbortController = new AbortController();

    let resolveSettled;
    const settled = new Promise((resolve) => {
      resolveSettled = resolve;
    });

    const releaseHeldChunkLease = () => {
      const current = heldChunkLease;
      if (!current) return;
      heldChunkLease = null;
      if (current.rustLease) {
        safeRelease(releaseReference, current.rustLease);
      }
      if (typeof current.budgetRelease === "function") {
        current.budgetRelease();
      }
    };

    const finalizeStream = () => {
      if (finalized) return;
      finalized = true;
      releaseHeldChunkLease();
      if (signal) {
        signal.removeEventListener("abort", onSignalAbort);
      }
      if (entry.activeStreams.delete(streamControl)) {
        telemetry.activeStreams = Math.max(0, telemetry.activeStreams - 1);
      }
      allActiveStreams.delete(streamControl);
      if (entry.revoked && entry.activeStreams.size === 0) {
        releaseEntryHandles(entry);
      }
      resolveSettled();
    };

    const abortStream = (reason = "aborted") => {
      if (aborted || completed || errored) return;
      aborted = true;
      telemetry.abortedStreams += 1;
      if (!streamAbortController.signal.aborted) {
        streamAbortController.abort(reason);
      }
      if (activeTask) {
        try {
          activeTask.cancel();
        } catch {
          // Ignore cancellation race if task already finished.
        }
      }
      if (streamController) {
        try {
          const err = new Error(`Media stream aborted: ${reason}`);
          err.name = "AbortError";
          streamController.error(err);
        } catch {
          // Controller may already be closed or errored.
        }
      }
      if (!pullActive) {
        finalizeStream();
      }
    };

    const onSignalAbort = () => abortStream("signal_aborted");

    const streamControl = {
      abort: abortStream,
      settled,
    };

    entry.activeStreams.add(streamControl);
    allActiveStreams.add(streamControl);
    telemetry.activeStreams += 1;

    if (signal) {
      if (signal.aborted) {
        abortStream("signal_pre_aborted");
      } else {
        signal.addEventListener("abort", onSignalAbort, { once: true });
      }
    }

    async function readChunkWithGenerationRetry(offset, chunkLen) {
      let attempts = 0;
      while (true) {
        const liveGen = readSessionGeneration(entry.mediaSession, entry.sessionGeneration);
        entry.sessionGeneration = liveGen;

        let task = null;
        let buffer = null;
        let budgetRelease = null;
        let rustLease = null;
        let transferredLeaseToStream = false;

        try {
          task = entry.mediaSession.readAt(liveGen, BigInt(offset), chunkLen, priority);
          activeTask = task;

          if (aborted || entry.revoked) {
            task.cancel();
            return null;
          }

          buffer = await task.wait();

          if (aborted || entry.revoked) {
            return null;
          }

          const rawLen =
            typeof buffer.length === "function" ? Number(buffer.length()) : chunkLen;
          const leaseBytes = Math.max(0, Math.min(rawLen, chunkLen));

          // Acquire BOTH global host-copy byte budget AND Rust compressed lease BEFORE copyBytes().
          budgetRelease = await globalCopyBudget.acquire(
            leaseBytes,
            streamAbortController.signal,
          );

          if (aborted || entry.revoked) {
            return null;
          }

          if (leaseBytes > 0 && typeof entry.mediaSession.reserveResource === "function") {
            rustLease = entry.mediaSession.reserveResource(
              liveGen,
              "Compressed",
              BigInt(leaseBytes),
              priority,
            );
          }

          const raw = buffer.copyBytes();
          const bytes = raw instanceof Uint8Array ? raw : new Uint8Array(raw);

          // Acknowledge compressed work completion while keeping resident bytes charged until consumed.
          if (rustLease && typeof rustLease.finish === "function") {
            try {
              rustLease.finish();
            } catch {
              // Lease remains charged until releaseReference runs.
            }
          }

          heldChunkLease = { budgetRelease, rustLease };
          transferredLeaseToStream = true;
          return bytes;
        } catch (error) {
          if (
            !aborted &&
            !entry.revoked &&
            isStaleReadError(error) &&
            attempts < MAX_STALE_RETRIES_PER_PULL
          ) {
            const refreshedGen = readSessionGeneration(entry.mediaSession, liveGen);
            if (refreshedGen !== liveGen) {
              attempts += 1;
              telemetry.staleRetries += 1;
              entry.sessionGeneration = refreshedGen;
              continue;
            }
          }
          throw error;
        } finally {
          activeTask = null;
          if (!transferredLeaseToStream) {
            if (rustLease) {
              if (typeof rustLease.finish === "function") {
                try {
                  rustLease.finish();
                } catch {
                  // Ignore finish failure during cleanup.
                }
              }
              safeRelease(releaseReference, rustLease);
            }
            if (typeof budgetRelease === "function") {
              budgetRelease();
            }
          }
          if (buffer !== null) {
            safeRelease(releaseReference, buffer);
          }
          if (task !== null) {
            safeRelease(releaseReference, task);
          }
        }
      }
    }

    return new ReadableStream(
      {
        start(controller) {
          streamController = controller;
          if (aborted || entry.revoked) {
            try {
              const err = new Error("Media stream aborted before start");
              err.name = "AbortError";
              controller.error(err);
            } catch {
              // Ignore if already closed/errored.
            }
            finalizeStream();
          }
        },
        pull(controller) {
          streamController = controller;
          // Previous queued chunk has now been consumed by downstream reader -> release its lease & budget!
          releaseHeldChunkLease();

          if (aborted || entry.revoked || errored) {
            finalizeStream();
            return;
          }
          const remaining = endExclusive - cursor;
          if (remaining <= 0) {
            completed = true;
            telemetry.completedStreams += 1;
            try {
              controller.close();
            } catch {
              // Ignore if already closed.
            }
            finalizeStream();
            return;
          }

          const chunkLen = Math.min(remaining, maxChunkBytes);

          // Bind inFlightPull BEFORE starting the async body so sync throws can never race!
          let resolvePullDone;
          const pullDone = new Promise((resolve) => {
            resolvePullDone = resolve;
          });
          inFlightPull = pullDone;
          pullActive = true;

          void (async () => {
            try {
              const bytes = await readChunkWithGenerationRetry(cursor, chunkLen);
              if (bytes === null || aborted || entry.revoked) {
                return;
              }
              if (bytes.byteLength === 0) {
                completed = true;
                telemetry.completedStreams += 1;
                try {
                  controller.close();
                } catch {
                  // Ignore if already closed.
                }
                return;
              }

              const slice =
                bytes.byteLength > remaining ? bytes.subarray(0, remaining) : bytes;

              if (!firstByteRecorded) {
                firstByteRecorded = true;
                recordFirstByteLatency(Math.max(0, clock() - requestStartMs));
              }
              telemetry.bytesStreamed += slice.byteLength;
              if (slice.byteLength > telemetry.maxChunkBytesObserved) {
                telemetry.maxChunkBytesObserved = slice.byteLength;
              }

              cursor += slice.byteLength;
              controller.enqueue(slice);

              if (cursor >= endExclusive) {
                completed = true;
                telemetry.completedStreams += 1;
                controller.close();
              }
            } catch (error) {
              if (aborted || entry.revoked || isCancelledReadError(error)) {
                if (!aborted && !completed && !errored) {
                  aborted = true;
                  telemetry.abortedStreams += 1;
                }
                try {
                  const err = new Error("Media stream cancelled");
                  err.name = "AbortError";
                  controller.error(err);
                } catch {
                  // Ignore if already errored/closed.
                }
              } else {
                // Non-cancel errors (including unresolved Stale, Busy, Io) MUST error stream
                // cleanly and finalize immediately (NEVER silent EOF or stuck activeStream!).
                errored = true;
                telemetry.erroredStreams += 1;
                try {
                  controller.error(error);
                } catch {
                  // Ignore if already errored/closed.
                }
              }
            } finally {
              pullActive = false;
              inFlightPull = null;
              if (aborted || entry.revoked || completed || errored) {
                finalizeStream();
              }
              resolvePullDone();
            }
          })();

          return pullDone;
        },
        async cancel() {
          abortStream("reader_cancelled");
          if (inFlightPull) {
            await inFlightPull.catch(() => {});
          }
          finalizeStream();
        },
      },
      new CountQueuingStrategy({ highWaterMark: 1 }),
    );
  }

  function handleThumbRequest(request, key, method) {
    const entry = thumbCache.get(key);
    if (!entry) {
      return new Response("Thumbnail not found", {
        status: 404,
        headers: securityHeaders({ "Content-Type": "text/plain; charset=utf-8" }),
      });
    }
    // Touch LRU order.
    thumbCache.delete(key);
    thumbCache.set(key, entry);

    const ifNoneMatch = request.headers?.get("if-none-match");
    if (ifNoneMatch && matchesIfNoneMatch(ifNoneMatch, entry.etag)) {
      return new Response(null, {
        status: 304,
        headers: securityHeaders({ ETag: entry.etag }),
      });
    }

    const sizeBytes = entry.bytes.byteLength;
    const rangeHeader = request.headers?.get("range");
    const ifRangeHeader = request.headers?.get("if-range");
    const applyRange = Boolean(rangeHeader) && matchesIfRange(ifRangeHeader, entry.etag);

    if (applyRange) {
      const parsedRange = parseByteRange(rangeHeader, sizeBytes);
      if (!parsedRange.ok) {
        return new Response(null, {
          status: 416,
          headers: securityHeaders({ "Content-Range": `bytes */${sizeBytes}` }),
        });
      }
      const slice = entry.bytes.subarray(parsedRange.start, parsedRange.end + 1);
      return new Response(method === "HEAD" ? null : slice, {
        status: 206,
        headers: securityHeaders({
          "Content-Type": entry.contentType,
          "Content-Length": String(parsedRange.length),
          "Content-Range": `bytes ${parsedRange.start}-${parsedRange.end}/${sizeBytes}`,
          "Accept-Ranges": "bytes",
          ETag: entry.etag,
        }),
      });
    }

    return new Response(method === "HEAD" ? null : entry.bytes, {
      status: 200,
      headers: securityHeaders({
        "Content-Type": entry.contentType,
        "Content-Length": String(sizeBytes),
        "Accept-Ranges": "bytes",
        ETag: entry.etag,
      }),
    });
  }

  function handleMediaRequest(request, handleId, method) {
    const entry = mediaByHandleId.get(handleId);
    if (!entry || entry.revoked) {
      return new Response("Media handle not found", {
        status: 404,
        headers: securityHeaders({ "Content-Type": "text/plain; charset=utf-8" }),
      });
    }

    const ifNoneMatch = request.headers?.get("if-none-match");
    if (ifNoneMatch && matchesIfNoneMatch(ifNoneMatch, entry.etag)) {
      return new Response(null, {
        status: 304,
        headers: securityHeaders({ ETag: entry.etag }),
      });
    }

    const sizeBytes = entry.sizeBytes;
    const rangeHeader = request.headers?.get("range");
    const ifRangeHeader = request.headers?.get("if-range");
    const applyRange = Boolean(rangeHeader) && matchesIfRange(ifRangeHeader, entry.etag);

    if (applyRange) {
      const parsedRange = parseByteRange(rangeHeader, sizeBytes);
      if (!parsedRange.ok) {
        return new Response(null, {
          status: 416,
          headers: securityHeaders({ "Content-Range": `bytes */${sizeBytes}` }),
        });
      }
      const headers = securityHeaders({
        "Content-Type": entry.contentType,
        "Content-Length": String(parsedRange.length),
        "Content-Range": `bytes ${parsedRange.start}-${parsedRange.end}/${sizeBytes}`,
        "Accept-Ranges": "bytes",
        ETag: entry.etag,
      });
      if (method === "HEAD") {
        return new Response(null, { status: 206, headers });
      }
      const body = createMediaStream(entry, parsedRange.start, parsedRange.end, request.signal);
      return new Response(body, { status: 206, headers });
    }

    const headers = securityHeaders({
      "Content-Type": entry.contentType,
      "Content-Length": String(sizeBytes),
      "Accept-Ranges": "bytes",
      ETag: entry.etag,
    });
    if (method === "HEAD" || sizeBytes === 0) {
      return new Response(null, { status: 200, headers });
    }
    const body = createMediaStream(entry, 0, sizeBytes - 1, request.signal);
    return new Response(body, { status: 200, headers });
  }

  function attachTrustedCors(response, trustedOrigin) {
    if (!trustedOrigin) return response;
    response.headers.set("Access-Control-Allow-Origin", trustedOrigin);
    response.headers.set(
      "Access-Control-Expose-Headers",
      "Content-Range, Content-Length, Accept-Ranges, ETag, Cache-Control, X-Content-Type-Options",
    );
    response.headers.set("Vary", "Origin");
    return response;
  }

  function handleRequest(request) {
    const method = (request?.method || "GET").toUpperCase();
    const rawOrigin = request?.headers?.get("origin");
    let trustedOrigin = null;

    if (typeof rawOrigin === "string" && rawOrigin.length > 0 && typeof isTrustedOrigin === "function") {
      if (!isTrustedOrigin(rawOrigin)) {
        return new Response("Forbidden", {
          status: 403,
          headers: securityHeaders({
            "Content-Type": "text/plain; charset=utf-8",
            Vary: "Origin",
          }),
        });
      }
      trustedOrigin = rawOrigin;
    }

    if (method === "OPTIONS") {
      if (!trustedOrigin) {
        return new Response("Method Not Allowed", {
          status: 405,
          headers: securityHeaders({
            Allow: "GET, HEAD",
            "Content-Type": "text/plain; charset=utf-8",
          }),
        });
      }
      const reqMethod = (
        request.headers?.get("access-control-request-method") || "GET"
      ).toUpperCase();
      if (reqMethod !== "GET" && reqMethod !== "HEAD") {
        return new Response("Method Not Allowed", {
          status: 405,
          headers: securityHeaders({
            Allow: "GET, HEAD",
            "Content-Type": "text/plain; charset=utf-8",
            Vary: "Origin",
          }),
        });
      }
      return new Response(null, {
        status: 204,
        headers: securityHeaders({
          "Access-Control-Allow-Origin": trustedOrigin,
          "Access-Control-Allow-Methods": "GET, HEAD",
          "Access-Control-Allow-Headers": "Range, If-None-Match, If-Range",
          "Access-Control-Max-Age": "600",
          Vary: "Origin",
        }),
      });
    }

    if (method !== "GET" && method !== "HEAD") {
      return attachTrustedCors(
        new Response("Method Not Allowed", {
          status: 405,
          headers: securityHeaders({
            Allow: "GET, HEAD",
            "Content-Type": "text/plain; charset=utf-8",
          }),
        }),
        trustedOrigin,
      );
    }

    const parsed = parseRequestUrl(request?.url);
    if (!parsed) {
      return attachTrustedCors(
        new Response("Malformed trove-media URL", {
          status: 400,
          headers: securityHeaders({ "Content-Type": "text/plain; charset=utf-8" }),
        }),
        trustedOrigin,
      );
    }

    if (!verifyToken(parsed.token)) {
      return attachTrustedCors(
        new Response("Forbidden", {
          status: 403,
          headers: securityHeaders({ "Content-Type": "text/plain; charset=utf-8" }),
        }),
        trustedOrigin,
      );
    }

    const response =
      parsed.kind === "thumb"
        ? handleThumbRequest(request, parsed.id, method)
        : handleMediaRequest(request, parsed.id, method);
    return attachTrustedCors(response, trustedOrigin);
  }

  function getMetrics() {
    return {
      activeStreams: telemetry.activeStreams,
      completedStreams: telemetry.completedStreams,
      abortedStreams: telemetry.abortedStreams,
      erroredStreams: telemetry.erroredStreams,
      bytesStreamed: telemetry.bytesStreamed,
      maxChunkBytesObserved: telemetry.maxChunkBytesObserved,
      staleRetries: telemetry.staleRetries,
      inFlightHostCopyBytes: globalCopyBudget.getUsedBytes(),
      peakHostCopyBytes: globalCopyBudget.getPeakBytes(),
      copyBudgetMaxBytes: globalCopyBudget.getMaxBytes(),
      copyBudgetWaiters: globalCopyBudget.getWaiterCount(),
      firstByteLatenciesMs: [...telemetry.firstByteLatenciesMs],
      registeredMediaCount: mediaByHandleId.size,
      thumbnailCount: thumbCache.size,
      thumbnailBytes: thumbTotalBytes,
    };
  }

  return {
    scheme: TROVE_MEDIA_SCHEME,
    privileges: TROVE_MEDIA_SCHEME_PRIVILEGES,
    getSessionToken: () => sessionToken,
    registerMedia,
    unregisterMedia,
    unregisterPane,
    registerThumbnail,
    evictThumbnail,
    getThumbnailUrl,
    rotateSessionToken,
    revokeAll,
    close,
    handleRequest,
    getMetrics,
  };
}
