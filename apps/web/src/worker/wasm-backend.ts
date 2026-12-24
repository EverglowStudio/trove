/**
 * Real WASM backend adapter executed inside the Dedicated Web Worker.
 *
 * Keeps all WASM initialization, OPFS SQLite access, HTTPS peer Range I/O,
 * and `TroveUiApp` session creation off the browser main UI thread.
 */

import type { UiError } from "@trove/panels";
import { WEB_CAPABILITY_REASONS } from "../capabilities.ts";
import {
  createWebManagementActivityExecutor,
  type WebManagementActivityExecutor,
} from "./activity-bridge.ts";
import {
  createWebManagementOpsExecutor,
  validateRemoteManagementEndpoint,
  type WebManagementOpsExecutor,
} from "./management-bridge.ts";
import type { WorkerConnectConfig } from "./protocol.ts";
import type {
  WorkerLibraryHandle,
  WorkerOpenedBundle,
  WorkerSessionHandle,
  WorkerUiAppHandle,
  WorkerWasmBackend,
} from "./runtime.ts";

const MAX_WORKER_RANGE_BYTES = 256 * 1024;

interface WorkerRangeRequest {
  readonly url: string;
  readonly range: string;
  readonly ifMatch: string;
  readonly maxBytes: number;
}

interface WorkerRangeCancellation {
  readonly isCancelled: () => boolean;
  readonly cancelled: (opts?: { signal?: AbortSignal }) => Promise<void>;
}

interface WorkerRangeResponse {
  status: number;
  etag: string | null;
  contentRange: string | null;
  contentLength: string | null;
  contentEncoding: string | null;
  bytes: Uint8Array;
  bodyError: unknown;
  cleanupError: unknown;
}

interface WorkerRangeIoCallback {
  readonly readRange: (
    request: WorkerRangeRequest,
    cancellation: WorkerRangeCancellation,
  ) => Promise<WorkerRangeResponse>;
  readonly close: () => Promise<void>;
}

export interface GeneratedWasmApiLike {
  readonly LibraryRangeIoError: new (message: string, variant: string, tag: string) => Error;
  readonly TroveLibrary: {
    /** Production OPFS SQLite local library constructor (never `openExample`). */
    readonly openOpfs?: (
      storageKey: string,
      workspaceId: string,
      create: boolean,
    ) => Promise<WorkerLibraryHandle>;
    readonly openPeer: (
      workspaceId: string,
      url: string,
      token: string,
      rangeIo: WorkerRangeIoCallback,
    ) => Promise<WorkerLibraryHandle>;
    readonly openLoopback: (
      workspaceId: string,
      url: string,
      token: string,
      rangeIo: WorkerRangeIoCallback,
    ) => Promise<WorkerLibraryHandle>;
  };
  readonly TroveUiApp?: {
    readonly fromLibrary: (
      library: WorkerLibraryHandle,
      nodeId: string,
      commandStorePath: string | null,
    ) => WorkerUiAppHandle;
  };
}

export interface WasmWorkerBackendOptions {
  readonly detectOpfs?: () => Promise<boolean>;
  readonly playbackBridgeAvailable?: boolean;
  readonly fetchImpl?: typeof fetch;
  readonly activityStalenessCheckIntervalMs?: number;
}

export interface WorkerBindingsBridge {
  readonly init: () => Promise<{ readonly api: GeneratedWasmApiLike }>;
  readonly close: () => Promise<void>;
  readonly releaseReference: (handle: unknown) => void;
  readonly isCancelledError: (error: unknown) => boolean;
}

function createWorkerRangeIo(
  api: GeneratedWasmApiLike,
  releaseReference: (handle: unknown) => void,
): WorkerRangeIoCallback {
  const controllers = new Set<AbortController>();
  const pending = new Set<Promise<WorkerRangeResponse>>();
  let closed = false;
  let closing: Promise<void> | null = null;
  let firstCleanup: Error | null = null;

  const makeFailure = (variant: "Aborted" | "Io" | "ByteLimit"): Error => {
    const messages = {
      Aborted: "worker library byte request aborted",
      Io: "worker library byte I/O failed",
      ByteLimit: "worker library byte limit exceeded",
    } as const;
    return new api.LibraryRangeIoError(messages[variant], variant, variant);
  };

  const wasAborted = (error: unknown, signal: AbortSignal): boolean =>
    signal.aborted &&
    (error === signal.reason || (error instanceof DOMException && error.name === "AbortError"));

  const classify = (error: unknown, signal: AbortSignal): Error =>
    error instanceof api.LibraryRangeIoError
      ? error
      : makeFailure(wasAborted(error, signal) ? "Aborted" : "Io");

  async function read(
    request: WorkerRangeRequest,
    cancellation: WorkerRangeCancellation,
  ): Promise<WorkerRangeResponse> {
    const network = new AbortController();
    const stopObserver = new AbortController();
    controllers.add(network);
    const observer = cancellation
      .cancelled({ signal: stopObserver.signal })
      .then(
        () => network.abort(),
        () => {},
      );

    let response: Response | null = null;
    let reader: ReadableStreamDefaultReader<Uint8Array> | null = null;
    let result: WorkerRangeResponse | null = null;
    let readFailure: unknown;
    let rejected: Error | null = null;

    const recordCleanup = () => {
      const cleanup = makeFailure("Io");
      firstCleanup ??= cleanup;
      if (result) result.cleanupError ??= cleanup;
    };

    try {
      if (
        !Number.isInteger(request.maxBytes) ||
        request.maxBytes < 1 ||
        request.maxBytes > MAX_WORKER_RANGE_BYTES
      ) {
        throw makeFailure("ByteLimit");
      }
      if (cancellation.isCancelled()) network.abort();
      if (network.signal.aborted) throw makeFailure("Aborted");

      response = await fetch(request.url, {
        method: "GET",
        mode: "cors",
        credentials: "omit",
        redirect: "error",
        cache: "no-store",
        referrerPolicy: "no-referrer",
        signal: network.signal,
        headers: { Range: request.range, "If-Match": request.ifMatch },
      });

      result = {
        status: response.status,
        etag: response.headers.get("ETag"),
        contentRange: response.headers.get("Content-Range"),
        contentLength: response.headers.get("Content-Length"),
        contentEncoding: response.headers.get("Content-Encoding"),
        bytes: new Uint8Array(0),
        bodyError: null,
        cleanupError: null,
      };

      if (response.status === 206 && response.body) {
        const bytes = new Uint8Array(request.maxBytes);
        let received = 0;
        try {
          reader = response.body.getReader();
          while (true) {
            const next = await reader.read();
            if (next.done) break;
            if (next.value.byteLength > request.maxBytes - received) {
              throw makeFailure("ByteLimit");
            }
            bytes.set(next.value, received);
            received += next.value.byteLength;
          }
        } catch (error) {
          readFailure = error;
          result.bodyError = classify(error, network.signal);
        }
        result.bytes = bytes.subarray(0, received);
      }
    } catch (error) {
      readFailure = error;
      if (result) result.bodyError ??= classify(error, network.signal);
      else rejected = classify(error, network.signal);
    } finally {
      if (response?.body) {
        try {
          if (reader) await reader.cancel();
          else await response.body.cancel();
        } catch (error) {
          if (readFailure !== undefined && error === readFailure) {
            // Keep original read failure without double-counting cleanup.
          } else if (wasAborted(error, network.signal)) {
            if (result) result.bodyError ??= makeFailure("Aborted");
          } else {
            recordCleanup();
          }
        } finally {
          try {
            reader?.releaseLock();
          } catch {
            recordCleanup();
          }
        }
      }
      stopObserver.abort();
      await observer;
      try {
        releaseReference(cancellation);
      } catch {
        recordCleanup();
      }
      controllers.delete(network);
    }

    if (rejected) throw rejected;
    return result!;
  }

  return {
    readRange(request, cancellation) {
      if (closed) {
        try {
          releaseReference(cancellation);
        } catch {
          firstCleanup ??= makeFailure("Io");
        }
        return Promise.reject(makeFailure("Aborted"));
      }
      const op = read(request, cancellation);
      pending.add(op);
      void op.finally(() => pending.delete(op)).catch(() => {});
      return op;
    },
    close() {
      if (!closing) {
        closed = true;
        for (const controller of controllers) controller.abort();
        closing = Promise.allSettled([...pending]).then(() => {
          if (firstCleanup) throw firstCleanup;
        });
      }
      return closing;
    },
  };
}

async function detectOpfsAvailability(): Promise<boolean> {
  try {
    const storage = (globalThis as { navigator?: { storage?: { getDirectory?: () => Promise<unknown> } } })
      .navigator?.storage;
    if (!storage || typeof storage.getDirectory !== "function") {
      return false;
    }
    await storage.getDirectory();
    return true;
  } catch {
    return false;
  }
}

/**
 * Create a `WorkerWasmBackend` wired to the generated browser WASM runtime.
 */
export function createWasmWorkerBackend(
  bridge: WorkerBindingsBridge,
  options: WasmWorkerBackendOptions = {},
): WorkerWasmBackend {
  const checkOpfs = options.detectOpfs ?? detectOpfsAvailability;

  return {
    async openLibrary(config: WorkerConnectConfig): Promise<WorkerOpenedBundle> {
      const runtime = await bridge.init();
      const api = runtime.api;
      const browserOpfsSupported = await checkOpfs();
      const hasProductionOpfs = typeof api.TroveLibrary.openOpfs === "function";
      const opfsSupported = browserOpfsSupported && hasProductionOpfs;
      const opfsUnavailableReason = !browserOpfsSupported
        ? WEB_CAPABILITY_REASONS.OPFS_UNAVAILABLE
        : !hasProductionOpfs
          ? WEB_CAPABILITY_REASONS.OPFS_BINDING_UNAVAILABLE
          : null;

      let library: WorkerLibraryHandle;
      let rangeIo: WorkerRangeIoCallback | null = null;
      if (config.mode === "opfs_local") {
        if (!browserOpfsSupported) {
          throw {
            code: "unsupported",
            message: WEB_CAPABILITY_REASONS.OPFS_UNAVAILABLE,
          } satisfies UiError;
        }
        if (!hasProductionOpfs || !api.TroveLibrary.openOpfs) {
          // NEVER fall back to `TroveLibrary.openExample` as a production OPFS backend.
          throw {
            code: "unsupported",
            message: WEB_CAPABILITY_REASONS.OPFS_BINDING_UNAVAILABLE,
          } satisfies UiError;
        }
        library = await api.TroveLibrary.openOpfs(
          config.storageKey,
          config.workspaceId,
          config.create ?? false,
        );
      } else {
        rangeIo = createWorkerRangeIo(api, bridge.releaseReference);
        try {
          const parsedUrl = new URL(config.url);
          library =
            parsedUrl.protocol === "http:"
              ? await api.TroveLibrary.openLoopback(
                  config.workspaceId,
                  config.url,
                  config.token,
                  rangeIo,
                )
              : await api.TroveLibrary.openPeer(
                  config.workspaceId,
                  config.url,
                  config.token,
                  rangeIo,
                );
        } catch (error) {
          await rangeIo.close().catch(() => {});
          throw error;
        }
      }

      const rollbackLibrary = async (appToRollback?: WorkerUiAppHandle | null): Promise<void> => {
        if (appToRollback) {
          await appToRollback.close().catch(() => {});
          try {
            bridge.releaseReference(appToRollback);
          } catch {
            // Best-effort release on rollback
          }
        }
        try {
          library.beginClose();
        } catch {
          // Best-effort close on rollback
        }
        await library.close().catch(() => {});
        try {
          bridge.releaseReference(library);
        } catch {
          // Best-effort release on rollback
        }
        await rangeIo?.close().catch(() => {});
      };

      if (!api.TroveUiApp || typeof api.TroveUiApp.fromLibrary !== "function") {
        await rollbackLibrary(null);
        throw {
          code: "unsupported",
          message:
            "Generated WASM bindings do not yet include TroveUiApp; regenerate target/bindings/wasm with tools/web-bindings.py build.",
        } satisfies UiError;
      }

      const nodeId =
        (config.mode === "https_remote" ? config.managementNodeId : undefined) ??
        config.nodeId ??
        "web-worker";
      let app: WorkerUiAppHandle;
      try {
        app = api.TroveUiApp.fromLibrary(library, nodeId, null);
      } catch (error) {
        await rollbackLibrary(null);
        throw error;
      }

      // Supply ONLY thin stateless ConnectRPC HTTPS transport executors inside the
      // Worker when connecting to a management-authorized remote endpoint that passes
      // strict HTTPS/loopback validation. OPFS-only / read-only / unauthenticated modes
      // receive ZERO management executors and perform ZERO network calls!
      let activityExecutor: WebManagementActivityExecutor | null = null;
      let managementOpsExecutor: WebManagementOpsExecutor | null = null;
      try {
        if (config.mode === "https_remote" && Boolean(config.managementAuthorized)) {
          const rawEndpoint = config.remoteManagementEndpoint ?? config.url;
          const validated = validateRemoteManagementEndpoint(rawEndpoint);
          if (validated.ok) {
            activityExecutor = createWebManagementActivityExecutor({
              baseUrl: validated.baseUrl,
              workspaceId: config.workspaceId,
              nodeId,
              token: config.managementBearerToken ?? config.token,
              ...(config.managementToken !== undefined
                ? { managementToken: config.managementToken }
                : {}),
              ...(options.fetchImpl !== undefined ? { fetchImpl: options.fetchImpl } : {}),
              ...(options.activityStalenessCheckIntervalMs !== undefined
                ? { stalenessCheckIntervalMs: options.activityStalenessCheckIntervalMs }
                : {}),
            });

            // Subscriptions & Routes ConnectRPC transport strictly requires a separate
            // non-empty management token in addition to the validated HTTPS/loopback endpoint.
            const trimmedMgmtToken = (config.managementToken ?? "").trim();
            if (trimmedMgmtToken.length > 0) {
              managementOpsExecutor = createWebManagementOpsExecutor({
                endpoint: validated.baseUrl,
                workspaceId: config.workspaceId,
                nodeId,
                managementToken: trimmedMgmtToken,
                bearerToken: (config.managementBearerToken ?? config.token).trim(),
                ...(options.fetchImpl !== undefined ? { fetchImpl: options.fetchImpl } : {}),
              });
            }
          }
        }
      } catch (error) {
        await activityExecutor?.close().catch(() => {});
        await managementOpsExecutor?.close().catch(() => {});
        await rollbackLibrary(app);
        throw error;
      }

      return {
        library,
        app,
        activityExecutor,
        managementOpsExecutor,
        opfsSupported,
        opfsUnavailableReason,
        playbackBridgeAvailable: options.playbackBridgeAvailable ?? true,
      };
    },
    releaseReference: (handle) => bridge.releaseReference(handle),
    isCancelledError: (error) => bridge.isCancelledError(error),
    closeWasmRuntime: () => bridge.close(),
  };
}

export type { WorkerSessionHandle };
