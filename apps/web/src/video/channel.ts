import { releaseReference } from "@trove/media-ui/bindings";
import { mediaError } from "../errors.ts";
import type { Api, MediaError, MediaReadCancellation, SourceDescriptor, SourceRead, TroveMediaSession } from "@trove/media-ui/bindings";
import type { PlatformSource } from "../source.ts";

export interface VideoChannelInput {
  name: string;
  size: number;
  sourceId: string;
  channelId: string;
  version: string;
  path: string;
  renewPath: string;
}

/** A same-origin server session; cookies and authorization remain in that server. */
export function createVideoChannel(api: Api, input: VideoChannelInput): PlatformSource {
  input = { ...input };
  function fail(variant: MediaError["variant"]): never { throw mediaError("Video channel could not complete the request", variant); }
  const path = (value: string): URL => {
    const url = new URL(value, location.origin);
    if (!value.startsWith("/") || url.origin !== location.origin || url.username || url.password
      || url.search || url.hash) fail("InvalidInput");
    return url;
  };
  const readUrl = path(input.path);
  const renewUrl = path(input.renewPath);
  for (const value of [input.name, input.sourceId, input.channelId]) {
    if (!value || new TextEncoder().encode(value).length > 512 || /[\u0000-\u001f\u007f]/.test(value)) fail("InvalidInput");
  }
  if (!Number.isSafeInteger(input.size) || input.size <= 0 || !/^"[\x21\x23-\x7e]+"$/.test(input.version)
    || input.version.length > 512) fail("InvalidInput");
  const descriptor: SourceDescriptor = {
    identity: { tag: "Versioned", sourceId: input.sourceId, version: input.version },
    size: BigInt(input.size), representation: { tag: "Original" },
    channel: { tag: "Renewable", channelId: input.channelId },
  };
  const counters = { reads: 0, maxRead: 0, activeReads: 0, closed: false };
  const pending = new Set<Promise<unknown>>();
  const networks = new Set<AbortController>();
  let session: TroveMediaSession | null = null;
  let renewing: Promise<void> | null = null;
  const track = <T>(operation: Promise<T>): Promise<T> => {
    pending.add(operation);
    void operation.finally(() => pending.delete(operation)).catch(() => {});
    return operation;
  };
  const withCancellation = async <T>(cancellation: MediaReadCancellation,
    operation: (signal: AbortSignal) => Promise<T>): Promise<T> => {
    const observerStop = new AbortController();
    const network = new AbortController();
    networks.add(network);
    const observer = cancellation.cancelled({ signal: observerStop.signal }).then(() => network.abort(), () => {});
    try {
      if (counters.closed || cancellation.isCancelled()) fail("Cancelled");
      const value = await operation(network.signal);
      if (cancellation.isCancelled()) fail("Cancelled");
      return value;
    } catch (error) {
      if (error instanceof api.MediaError) throw error;
      if (network.signal.aborted && error === network.signal.reason) fail("Cancelled");
      return fail("Io");
    } finally {
      observerStop.abort();
      await observer;
      releaseReference(cancellation);
      networks.delete(network);
    }
  };
  const body = async (response: Response, length: number, signal: AbortSignal): Promise<Uint8Array<ArrayBuffer>> => {
    if (!response.body) fail("Integrity");
    const reader = response.body!.getReader();
    const bytes = new Uint8Array(length);
    let used = 0;
    let failure: { error: unknown } | undefined;
    try {
      while (true) {
        const part = await reader.read();
        if (part.done) break;
        if (part.value.byteLength > length - used) fail("Integrity");
        bytes.set(part.value, used);
        used += part.value.byteLength;
      }
      if (used !== length) fail("Integrity");
    } catch (error) { failure = { error }; }
    // An errored reader's cancel() can reject again. Drain and unlock it without
    // replacing the first read/content failure with a later cleanup failure.
    try { await reader.cancel(); }
    catch (error) { failure ??= { error }; }
    finally { reader.releaseLock(); }
    if (failure) {
      const { error } = failure;
      // Native fetch bodies may create their own AbortError, distinct from the
      // signal's reason. Normalize only this body abort after actual drain;
      // a cancelled token alone must not erase an I/O or typed content error.
      if (signal.aborted && error instanceof DOMException && error.name === "AbortError") throw signal.reason;
      throw error;
    }
    return bytes;
  };
  const callback = {
    descriptor: () => descriptor,
    readAt(offset: bigint, length: number, cancellation: MediaReadCancellation): Promise<SourceRead> {
      counters.activeReads++;
      return track(withCancellation(cancellation, async signal => {
        if (!Number.isInteger(length) || length < 0 || length > 262_144 || offset < 0n
          || offset + BigInt(length) > descriptor.size) fail("InvalidInput");
        counters.reads++;
        counters.maxRead = Math.max(counters.maxRead, length);
        if (!length) return { source: descriptor, bytes: new Uint8Array() };
        const end = offset + BigInt(length) - 1n;
        for (let attempt = 0; attempt < 2; attempt++) {
          const response = await fetch(readUrl, { method: "GET", mode: "same-origin", credentials: "same-origin",
            redirect: "error", cache: "no-store", signal,
            headers: { Range: `bytes=${offset}-${end}`, "If-Match": input.version } });
          if (response.status === 401) {
            await response.body?.cancel();
            if (attempt || !session) fail("Io");
            // Expiry is recoverable only through the owning Rust session. A 412
            // or changed renewal descriptor never enters this path.
            renewing ??= session!.renewSource().finally(() => { renewing = null; });
            await renewing;
            if (signal.aborted) throw signal.reason;
            continue;
          }
          if (response.status === 412) { await response.body?.cancel(); fail("SourceChanged"); }
          if (response.status !== 206 || response.headers.get("ETag") !== input.version
            || response.headers.get("Content-Range") !== `bytes ${offset}-${end}/${input.size}`
            || response.headers.get("Content-Length") !== String(length)
            || ![null, "identity"].includes(response.headers.get("Content-Encoding"))) {
            await response.body?.cancel();
            fail("Integrity");
          }
          return { source: descriptor, bytes: await body(response, length, signal) };
        }
        return fail("Io");
      }).finally(() => { counters.activeReads--; }));
    },
    renew(cancellation: MediaReadCancellation): Promise<SourceDescriptor> {
      return track(withCancellation(cancellation, async signal => {
        const response = await fetch(renewUrl, { method: "POST", mode: "same-origin", credentials: "same-origin",
          redirect: "error", cache: "no-store", signal, headers: { "If-Match": input.version } });
        if (response.status === 412) { await response.body?.cancel(); fail("SourceChanged"); }
        const length = Number(response.headers.get("Content-Length"));
        if (response.status !== 200 || !Number.isInteger(length) || length < 2 || length > 4096
          || response.headers.get("Content-Type")?.split(";")[0] !== "application/json"
          || ![null, "identity"].includes(response.headers.get("Content-Encoding"))) {
          await response.body?.cancel();
          fail("Integrity");
        }
        // Fetch/body failures retain their I/O or actual abort identity. Only
        // bytes that were read successfully can fail UTF-8/JSON validation.
        const bytes = await body(response, length, signal);
        let value: unknown;
        try { value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); }
        catch { return fail("Integrity"); }
        if (!value || typeof value !== "object" || !("sourceId" in value) || !("channelId" in value)
          || !("version" in value) || !("size" in value)) fail("Integrity");
        if (value.sourceId !== input.sourceId || value.channelId !== input.channelId
          || value.version !== input.version || value.size !== input.size) fail("SourceChanged");
        return descriptor;
      }));
    },
    async close() {
      counters.closed = true;
      for (const network of networks) network.abort();
      await Promise.allSettled([...pending]);
      session = null;
    },
  };
  return { callback, file: null, name: input.name, size: input.size, counters,
    bindSession(value) { if (session) fail("Busy"); session = value; } };
}
