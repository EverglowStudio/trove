import { releaseReference } from "@trove/media-ui/bindings";
import { mediaError } from "./errors.ts";
import { uuidv7 } from "./uuidv7";
import type { Api, MediaByteSource, MediaError, MediaReadCancellation, SourceDescriptor, SourceRead, TroveMediaSession } from "@trove/media-ui/bindings";
import type { RemoteDraft } from "@trove/media-ui";
import { createVideoChannel } from "./video/channel.ts";
import type { VideoChannelInput } from "./video/channel.ts";
import type { VideoSubtitleInput } from "./video/surface.ts";

export { createVideoChannel } from "./video/channel.ts";
export type { VideoChannelInput } from "./video/channel.ts";

export const MAX_CALLBACK_BYTES = 256 * 1024;
export const MAX_REMOTE_BYTES = 8 * 1024 * 1024;
export interface SourceCounters { reads: number; maxRead: number; activeReads: number; closed: boolean }
export interface SourcePresentation {
  file: File | null;
  name: string;
  size: number;
  mediaType?: string;
  counters?: SourceCounters;
  videoSubtitles?: readonly VideoSubtitleInput[];
}
export interface PlatformSource extends SourcePresentation {
  callback: MediaByteSource;
  counters: SourceCounters;
  bindSession?: (session: TroveMediaSession) => void;
}
export type SourceInput = { file: File; videoSubtitles?: readonly VideoSubtitleInput[] }
  | { remote: RemoteDraft } | { videoChannel: VideoChannelInput; videoSubtitles?: readonly VideoSubtitleInput[] };

function fail(variant: MediaError["variant"]): never { throw mediaError("Media source could not complete the request", variant); }

export function createSource(api: Api, input: SourceInput): PlatformSource {
  if ("videoChannel" in input) {
    const source = createVideoChannel(api, input.videoChannel);
    if (input.videoSubtitles) source.videoSubtitles = input.videoSubtitles.map(value => ({ ...value }));
    return source;
  }
  let file = "file" in input ? input.file : null;
  let remote: { url: URL; version: string } | null = null;
  const name = "file" in input ? input.file.name : input.remote.name.trim();
  const size = "file" in input ? input.file.size : Number(input.remote.size);
  if (!Number.isSafeInteger(size) || size <= 0 || !name) fail("InvalidInput");
  if ("remote" in input) {
    const url = new URL(input.remote.path, location.origin);
    if (!input.remote.path.startsWith("/") || url.origin !== location.origin || url.username || url.password
      || url.hash || url.search || !/^"[\x21\x23-\x7e]+"$/.test(input.remote.version) || size > MAX_REMOTE_BYTES) fail("InvalidInput");
    remote = { url, version: input.remote.version };
  }
  // The identity is bound to this retained immutable File snapshot, never its filename/mtime.
  const snapshot = uuidv7();
  const descriptor: SourceDescriptor = {
    identity: { tag: "Versioned", sourceId: remote ? `channel:${remote.url.origin}${remote.url.pathname}` : `browser-file:${snapshot}`,
      version: remote?.version ?? snapshot },
    size: BigInt(size), representation: { tag: "Original" }, channel: { tag: "Pinned" },
  };
  const counters: SourceCounters = { reads: 0, maxRead: 0, activeReads: 0, closed: false };
  const pending = new Set<Promise<SourceRead>>();

  const read = async (offset: bigint, length: number, cancellation: MediaReadCancellation): Promise<SourceRead> => {
    const stopObserver = new AbortController();
    const network = new AbortController();
    let abortableRead = false;
    const observer = cancellation.cancelled({ signal: stopObserver.signal }).then(() => network.abort(), () => {});
    counters.activeReads++;
    try {
      if (counters.closed || cancellation.isCancelled()) fail("Cancelled");
      if (length < 0 || length > MAX_CALLBACK_BYTES || !Number.isInteger(length) || offset < 0n
        || offset + BigInt(length) > descriptor.size) fail("InvalidInput");
      counters.reads++;
      counters.maxRead = Math.max(counters.maxRead, length);
      let bytes: Uint8Array;
      if (file) {
        // Blob reads cannot be aborted: await the real read before resolving cancellation.
        bytes = new Uint8Array(await file.slice(Number(offset), Number(offset) + length).arrayBuffer());
      } else if (remote) {
        abortableRead = true;
        bytes = await readRange(remote.url, remote.version, size, offset, length, network.signal);
      } else {
        return fail("Closed");
      }
      if (bytes.byteLength !== length) fail("Integrity");
      if (cancellation.isCancelled()) fail("Cancelled");
      return { source: descriptor, bytes };
    } catch (error) {
      // A cancelled token cannot erase a real failure from an unabortable File
      // read, or a typed integrity/version failure discovered during drain.
      if (error instanceof api.MediaError) throw error;
      // Only this adapter's actual fetch abort is cancellation evidence. File
      // reads have no abort operation; their rejected promises remain I/O errors.
      if (abortableRead && network.signal.aborted && error === network.signal.reason) fail("Cancelled");
      return fail("Io");
    } finally {
      stopObserver.abort();
      await observer;
      releaseReference(cancellation);
      counters.activeReads--;
    }
  };

  const callback: MediaByteSource = {
    descriptor: () => descriptor,
    readAt(offset, length, cancellation) {
      const operation = read(offset, length, cancellation);
      pending.add(operation);
      void operation.finally(() => pending.delete(operation)).catch(() => {});
      return operation;
    },
    async renew(cancellation) {
      try { return fail(cancellation.isCancelled() ? "Cancelled" : "Unsupported"); }
      finally { releaseReference(cancellation); }
    },
    async close() {
      counters.closed = true;
      await Promise.allSettled([...pending]);
      file = null;
      remote = null;
    },
  };
  const source: PlatformSource = { callback, file, name, size, counters };
  if ("file" in input && input.videoSubtitles) source.videoSubtitles = input.videoSubtitles.map(value => ({ ...value }));
  return source;
}

async function readRange(url: URL, version: string, size: number, offset: bigint, length: number, signal: AbortSignal): Promise<Uint8Array> {
  const end = offset + BigInt(length) - 1n;
  const response = await fetch(url, {
    method: "GET", mode: "same-origin", credentials: "same-origin", redirect: "error", cache: "no-store", signal,
    headers: { Range: `bytes=${offset}-${end}`, "If-Match": version },
  });
  if (response.status === 412) { await response.body?.cancel(); return fail("SourceChanged"); }
  if (response.status !== 206 || response.headers.get("ETag") !== version
    || response.headers.get("Content-Range") !== `bytes ${offset}-${end}/${size}`
    || response.headers.get("Content-Length") !== String(length)
    || ![null, "identity"].includes(response.headers.get("Content-Encoding")) || !response.body) {
    await response.body?.cancel();
    return fail("Integrity");
  }
  const reader = response.body.getReader();
  const bytes = new Uint8Array(length);
  let received = 0;
  let failure: { error: unknown } | undefined;
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
      if (next.value.byteLength > length - received) fail("Integrity");
      bytes.set(next.value, received);
      received += next.value.byteLength;
    }
    if (received !== length) fail("Integrity");
  } catch (error) { failure = { error }; }
  // Drain the actual reader without replacing the first read/content failure
  // with a second rejection from cancelling an already errored body.
  try { await reader.cancel(); }
  catch (error) { failure ??= { error }; }
  finally { reader.releaseLock(); }
  if (failure) {
    const { error } = failure;
    // Native fetch bodies may use an AbortError distinct from signal.reason.
    // Normalize only this body's actual abort; other I/O and typed errors survive.
    if (signal.aborted && error instanceof DOMException && error.name === "AbortError") throw signal.reason;
    throw error;
  }
  return bytes;
}
