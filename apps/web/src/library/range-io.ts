import { releaseReference } from "@trove/media-ui/bindings";
import type {
  Api, LibraryRangeIo, LibraryRangeIoError, LibraryRangeRequest, LibraryRangeResponse, MediaReadCancellation,
} from "@trove/media-ui/bindings";
import { MAX_CALLBACK_BYTES } from "../source.ts";
import type { SourceCounters } from "../source.ts";

/** Platform resource counts only; tickets and source identity belong to Rust. */
export interface LibraryRangeCounters extends SourceCounters {
  activeBodies: number;
  cancellationObservers: number;
  pendingCancels: number;
}

export function createLibraryRangeIo(api: Api): { io: LibraryRangeIo; counters: LibraryRangeCounters } {
  const counters: LibraryRangeCounters = {
    reads: 0, maxRead: 0, activeReads: 0, closed: false,
    activeBodies: 0, cancellationObservers: 0, pendingCancels: 0,
  };
  const controllers = new Set<AbortController>();
  const pending = new Set<Promise<LibraryRangeResponse>>();
  let closing: Promise<void> | null = null;
  let firstCleanup: LibraryRangeIoError | null = null;
  function failure(variant: LibraryRangeIoError["variant"]): LibraryRangeIoError {
    switch (variant) {
      case "Aborted": return new api.LibraryRangeIoError("library byte request aborted", variant, variant);
      case "Io": return new api.LibraryRangeIoError("library byte I/O failed", variant, variant);
      case "ByteLimit": return new api.LibraryRangeIoError("library byte limit exceeded", variant, variant);
    }
  }
  const wasAborted = (error: unknown, signal: AbortSignal): boolean => signal.aborted
    && (error === signal.reason || (error instanceof DOMException && error.name === "AbortError"));
  const classify = (error: unknown, signal: AbortSignal): LibraryRangeIoError =>
    error instanceof api.LibraryRangeIoError ? error : failure(wasAborted(error, signal) ? "Aborted" : "Io");

  async function read(request: LibraryRangeRequest, cancellation: MediaReadCancellation): Promise<LibraryRangeResponse> {
    const network = new AbortController();
    const stopObserver = new AbortController();
    controllers.add(network);
    counters.activeReads++;
    counters.cancellationObservers++;
    const observer = cancellation.cancelled({ signal: stopObserver.signal }).then(() => network.abort(), () => {});
    let response: Response | null = null;
    let reader: ReadableStreamDefaultReader<Uint8Array> | null = null;
    let result: LibraryRangeResponse | null = null;
    let readFailure: unknown;
    let rejected: LibraryRangeIoError | null = null;
    const recordCleanup = () => {
      const cleanup = failure("Io");
      firstCleanup ??= cleanup;
      if (result) result.cleanupError ??= cleanup;
    };
    const cancelFailed = (error: unknown) => {
      // Errored streams reject cancel() with the same read error. A native
      // aborted body may also use a separate AbortError from signal.reason.
      if (readFailure !== undefined && error === readFailure) return;
      if (wasAborted(error, network.signal)) {
        if (result) result.bodyError ??= failure("Aborted");
        return;
      }
      recordCleanup();
    };
    try {
      if (!Number.isInteger(request.maxBytes) || request.maxBytes < 1 || request.maxBytes > MAX_CALLBACK_BYTES) throw failure("ByteLimit");
      if (cancellation.isCancelled()) network.abort();
      if (network.signal.aborted) throw failure("Aborted");
      counters.reads++;
      counters.maxRead = Math.max(counters.maxRead, request.maxBytes);
      response = await fetch(request.url, {
        method: "GET", mode: "cors", credentials: "omit", redirect: "error", cache: "no-store",
        referrerPolicy: "no-referrer", signal: network.signal,
        headers: { Range: request.range, "If-Match": request.ifMatch },
      });
      result = {
        status: response.status, etag: response.headers.get("ETag"), contentRange: response.headers.get("Content-Range"),
        contentLength: response.headers.get("Content-Length"), contentEncoding: response.headers.get("Content-Encoding"),
        bytes: new Uint8Array(0), bodyError: null, cleanupError: null,
      };
      if (response.body) counters.activeBodies++;
      if (response.status === 206 && response.body) {
        const bytes = new Uint8Array(request.maxBytes);
        let received = 0;
        try {
          reader = response.body.getReader();
          while (true) {
            const next = await reader.read();
            if (next.done) break;
            if (next.value.byteLength > request.maxBytes - received) throw failure("ByteLimit");
            bytes.set(next.value, received);
            received += next.value.byteLength;
          }
        } catch (error) {
          readFailure = error;
          result.bodyError = classify(error, network.signal);
        }
        // A view avoids a second allocation; short reads stay visible to Rust.
        result.bytes = bytes.subarray(0, received);
      }
    } catch (error) {
      readFailure = error;
      if (result) result.bodyError ??= classify(error, network.signal);
      else rejected = classify(error, network.signal);
    } finally {
      // No Promise.race: even after abort, actual body cancellation must settle.
      if (response?.body) {
        counters.pendingCancels++;
        try { if (reader) await reader.cancel(); else await response.body.cancel(); }
        catch (error) { cancelFailed(error); }
        finally {
          counters.pendingCancels--;
          try { reader?.releaseLock(); } catch { recordCleanup(); }
          counters.activeBodies--;
        }
      }
      stopObserver.abort();
      await observer;
      counters.cancellationObservers--;
      try { releaseReference(cancellation); } catch { recordCleanup(); }
      controllers.delete(network);
      counters.activeReads--;
    }
    if (rejected) throw rejected;
    return result!;
  }

  const io: LibraryRangeIo = {
    readRange(request, cancellation) {
      if (counters.closed) {
        try { releaseReference(cancellation); } catch { firstCleanup ??= failure("Io"); }
        return Promise.reject(failure("Aborted"));
      }
      const operation = read(request, cancellation);
      pending.add(operation);
      void operation.finally(() => pending.delete(operation)).catch(() => {});
      return operation;
    },
    close() {
      if (!closing) {
        counters.closed = true;
        for (const controller of controllers) controller.abort();
        closing = Promise.allSettled([...pending]).then(() => { if (firstCleanup) throw firstCleanup; });
      }
      return closing;
    },
  };
  return { io, counters };
}
