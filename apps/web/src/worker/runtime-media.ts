/**
 * Bounded Rust media byte-reading and standalone `openMediaTarget` helpers
 * executed strictly inside the Dedicated Web Worker.
 */

import type { MediaStageSnapshot, U64String } from "@trove/panels";
import type { WorkPriority } from "../bindings.ts";
import type {
  MediaOpenTargetRequest,
  MediaOpenTargetResult,
  MediaStageAssetResult,
  MediaStageChunkResult,
} from "./protocol.ts";
import { normalizeLosslessU64, parseLosslessU64ToBigInt } from "./protocol.ts";
import { HostCapabilityError, parseLosslessBigInt } from "./runtime-envelope.ts";
import type {
  WorkerCoordinatorHandle,
  WorkerLibraryMediaHandle,
  WorkerMediaBufferHandle,
  WorkerMediaLeaseHandle,
  WorkerMediaReadTaskHandle,
  WorkerMediaSessionHandle,
  WorkerUniFfiMediaOpenTarget,
} from "./runtime-types.ts";

export interface RetainedMediaHandle {
  readonly id: number;
  readonly handle: unknown;
}

export async function readBoundedMediaSessionBytes(
  session: WorkerMediaSessionHandle,
  maxBytes: number,
  priority: WorkPriority,
  isClosed: () => boolean,
  releaseReference?: (handle: unknown) => void,
): Promise<Uint8Array> {
  if (maxBytes <= 0) return new Uint8Array(0);
  const snap = session.snapshot();
  const generation = parseLosslessBigInt(snap.generation, "mediaSession.generation");
  const chunkLimit = 256 * 1024;
  const chunks: Uint8Array[] = [];
  let total = 0;

  while (total < maxBytes) {
    if (isClosed()) {
      throw new HostCapabilityError("cancelled", "Worker closed during media byte read");
    }
    const reqLen = Math.min(chunkLimit, maxBytes - total);
    let lease: WorkerMediaLeaseHandle | null = null;
    let task: WorkerMediaReadTaskHandle | null = null;
    let buffer: WorkerMediaBufferHandle | null = null;
    try {
      if (typeof session.reserveResource === "function") {
        lease = session.reserveResource(generation, "Compressed", BigInt(reqLen), priority);
      }
      task = session.readAt(generation, BigInt(total), reqLen, priority);
      buffer = await task.wait();
      const actualLen = buffer.length();
      if (actualLen <= 0) break;
      const copy = new Uint8Array(actualLen);
      buffer.copyInto(copy);
      chunks.push(copy);
      total += actualLen;
      if (actualLen < reqLen) break;
    } finally {
      if (buffer) releaseReference?.(buffer);
      if (task) releaseReference?.(task);
      if (lease) {
        try {
          lease.finish();
        } catch {
          // Ignore lease finish failure
        }
        releaseReference?.(lease);
      }
    }
  }

  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

function defaultMimeTypeForKind(kind: string): string {
  if (kind === "video") return "video/mp4";
  if (kind === "audio") return "audio/mpeg";
  return "image/png";
}

function isActiveMediaGenerationReady(
  snapshot: MediaStageSnapshot,
  mediaGeneration: U64String,
): boolean {
  return (
    snapshot.active_media_generation != null &&
    String(snapshot.active_media_generation) === String(mediaGeneration) &&
    String(snapshot.media_generation) === String(mediaGeneration)
  );
}

function resolveCoordinatorMediaHandle(
  coord: WorkerCoordinatorHandle,
  paneId: string,
  expectedInstanceId: string | null | undefined,
  expectedMediaGeneration: bigint,
): WorkerLibraryMediaHandle | null {
  if (expectedInstanceId && typeof coord.activeMediaForInstance === "function") {
    return coord.activeMediaForInstance(paneId, expectedInstanceId, expectedMediaGeneration);
  }
  return coord.activeMediaForPane(paneId);
}

export async function readMediaStageChunkFromCoordinator(opts: {
  readonly coord: WorkerCoordinatorHandle;
  readonly paneId: string;
  readonly expectedInstanceId?: string | null;
  readonly snapshot: MediaStageSnapshot;
  readonly mediaGeneration: U64String;
  readonly offset: number;
  readonly length: number;
  readonly releaseReference?: (handle: unknown) => void;
}): Promise<MediaStageChunkResult> {
  const { coord, paneId, expectedInstanceId, snapshot, mediaGeneration, offset, length, releaseReference } = opts;
  if (!snapshot.current_target) {
    throw new HostCapabilityError("not_found", `MediaStage "${paneId}" has no active media`);
  }
  if (String(snapshot.media_generation) !== String(mediaGeneration)) {
    throw new HostCapabilityError("cancelled", "MediaStage target generation changed");
  }
  if (!isActiveMediaGenerationReady(snapshot, mediaGeneration)) {
    throw new HostCapabilityError(
      "unavailable",
      `Active Rust media session for generation ${mediaGeneration} is not ready yet`,
    );
  }
  const expectedMediaGeneration = parseLosslessU64ToBigInt(mediaGeneration, "mediaGeneration");
  const activeMedia = resolveCoordinatorMediaHandle(
    coord,
    paneId,
    expectedInstanceId,
    expectedMediaGeneration,
  );
  if (!activeMedia || typeof activeMedia.media !== "function") {
    throw new HostCapabilityError("unavailable", "Active Rust media session is not ready for byte reads");
  }
  const info = activeMedia.info?.();
  const mimeType = info?.mediaType ?? defaultMimeTypeForKind(snapshot.current_target.media_kind);
  const totalBytes = Number(info?.size ?? snapshot.current_target.expected_size ?? 0);
  const clampedLen = Math.max(0, Math.min(256 * 1024, Math.min(length, totalBytes - offset)));
  if (clampedLen <= 0) {
    return {
      bytes: new Uint8Array(0),
      offset,
      totalBytes,
      eof: true,
      mimeType,
      mediaGeneration,
    };
  }

  const session = activeMedia.media();
  const liveGen = parseLosslessBigInt(session.snapshot().generation, "mediaSession.generation");
  let lease: WorkerMediaLeaseHandle | null = null;
  let task: WorkerMediaReadTaskHandle | null = null;
  let buffer: WorkerMediaBufferHandle | null = null;
  try {
    if (typeof session.reserveResource === "function") {
      lease = session.reserveResource(liveGen, "Compressed", BigInt(clampedLen), "Visible");
    }
    task = session.readAt(liveGen, BigInt(offset), clampedLen, "Visible");
    buffer = await task.wait();
    const actualLen = buffer.length();
    const bytes = new Uint8Array(actualLen);
    if (actualLen > 0) buffer.copyInto(bytes);
    return {
      bytes,
      offset,
      totalBytes,
      eof: offset + actualLen >= totalBytes || actualLen < clampedLen,
      mimeType,
      mediaGeneration,
    };
  } finally {
    if (buffer) releaseReference?.(buffer);
    if (task) releaseReference?.(task);
    if (lease) {
      try {
        lease.finish();
      } catch {
        // Ignore finish failure
      }
      releaseReference?.(lease);
    }
  }
}

export async function loadMediaStageAssetFromCoordinator(opts: {
  readonly coord: WorkerCoordinatorHandle;
  readonly paneId: string;
  readonly expectedInstanceId?: string | null;
  readonly snapshot: MediaStageSnapshot;
  readonly mediaGeneration: U64String;
  readonly maxBytes: number;
  readonly isStillCurrent: () => boolean;
  readonly isClosed: () => boolean;
  readonly releaseReference?: (handle: unknown) => void;
}): Promise<MediaStageAssetResult> {
  const {
    coord,
    paneId,
    expectedInstanceId,
    snapshot,
    mediaGeneration,
    maxBytes,
    isStillCurrent,
    isClosed,
    releaseReference,
  } = opts;
  if (!snapshot.current_target) {
    throw new HostCapabilityError("not_found", `MediaStage "${paneId}" has no active media`);
  }
  if (String(snapshot.media_generation) !== String(mediaGeneration)) {
    throw new HostCapabilityError("cancelled", "MediaStage target generation changed");
  }
  if (!isActiveMediaGenerationReady(snapshot, mediaGeneration)) {
    throw new HostCapabilityError(
      "unavailable",
      `Active Rust media session for generation ${mediaGeneration} is not ready yet`,
    );
  }

  const expectedMediaGeneration = parseLosslessU64ToBigInt(mediaGeneration, "mediaGeneration");
  const activeMedia = resolveCoordinatorMediaHandle(
    coord,
    paneId,
    expectedInstanceId,
    expectedMediaGeneration,
  );
  if (!activeMedia || typeof activeMedia.media !== "function") {
    throw new HostCapabilityError("unavailable", "Active Rust media session is unavailable for playback");
  }

  const info = activeMedia.info?.();
  const mimeType = info?.mediaType ?? defaultMimeTypeForKind(snapshot.current_target.media_kind);
  const targetSize = Number(info?.size ?? snapshot.current_target.expected_size ?? 0);
  if (targetSize > maxBytes) {
    throw new HostCapabilityError(
      "invalid_argument",
      `Media size (${targetSize} bytes) exceeds bounded Worker asset load ceiling (${maxBytes} bytes)`,
    );
  }

  const bytes = await readBoundedMediaSessionBytes(
    activeMedia.media(),
    targetSize,
    "Visible",
    isClosed,
    releaseReference,
  );
  if (!isStillCurrent()) {
    throw new HostCapabilityError("cancelled", "MediaStage target changed during asset read");
  }
  return {
    bytes,
    totalBytes: bytes.byteLength,
    mimeType,
    fileId: snapshot.current_target.file_id,
    mediaGeneration,
  };
}

export async function closeRetainedMediaHandle(
  retained: RetainedMediaHandle | null,
  errors: string[],
  drainedSessions: string[],
  releaseReference?: (handle: unknown) => void,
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
      releaseReference?.(handle);
    } catch (error) {
      errors.push(`media:${retained.id} release failed: ${String(error)}`);
    }
  }
}

export function buildUniFfiMediaOpenTarget(target: MediaOpenTargetRequest): {
  readonly normalizedSize: U64String;
  readonly uniffiTarget: WorkerUniFfiMediaOpenTarget;
} {
  const normalizedSize = normalizeLosslessU64(target.expectedSize, "expectedSize");
  const expectedSize = parseLosslessU64ToBigInt(normalizedSize, "expectedSize");
  return {
    normalizedSize,
    uniffiTarget: {
      itemId: target.itemId,
      entryId: target.entryId,
      displayName: target.displayName,
      expectedHash: target.expectedHash,
      expectedSize,
      mediaType: target.mediaType,
    },
  };
}

export type { MediaOpenTargetResult };
