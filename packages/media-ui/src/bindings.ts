/**
 * Host-invoked, lazy-memoized media bindings registry.
 *
 * Importing this module NEVER loads or instantiates WASM automatically.
 * Browser/Web hosts either:
 *   1. Inject a custom runtime or worker proxy via `setMediaBindings(...)`, or
 *   2. Explicitly call `await initMediaBindings()` during host startup.
 *
 * Extension MV3 Popups and SidePanels that consume `@trove/components` or
 * `@trove/panels` never need to import or initialize WASM bindings at all.
 */

import type {
  Api,
  MediaBindingsApi,
  MediaBindingsLoader,
  MediaBindingsRuntime,
  MediaErrorConstructor,
} from "./types.ts";

export type * from "./types.ts";

interface BrowserWasmIndexModule {
  readonly trove_ffi: MediaBindingsApi;
  readonly UniffiError: MediaErrorConstructor;
}

interface BrowserWasmPlatformModule {
  readonly initialize: () => Promise<void>;
  readonly close: () => Promise<void> | void;
  readonly releaseReference: (handle: unknown) => void;
}

// Keep specifiers out of static top-level imports so module evaluation has zero WASM side effects.
const DEFAULT_WASM_INDEX_SPECIFIER = "../../../target/bindings/wasm/src/ffi/browser/index.js";
const DEFAULT_WASM_PLATFORM_SPECIFIER = "../../../target/bindings/wasm/src/ffi/browser/platform.js";

let currentRuntime: MediaBindingsRuntime | null = null;
let customLoader: MediaBindingsLoader | null = null;
let pendingInit: Promise<MediaBindingsRuntime> | null = null;
let runtimeGeneration = 0;

async function closeRuntimeSafely(runtime: MediaBindingsRuntime): Promise<void> {
  try {
    await runtime.closeRuntime();
  } catch {
    // Ignore teardown failures on stale runtimes so active or closed host state stays intact.
  }
}

async function dynamicImportModule<T>(specifier: string): Promise<T> {
  return (await import(/* @vite-ignore */ specifier)) as T;
}

async function loadDefaultBrowserWasmBindings(): Promise<MediaBindingsRuntime> {
  const [indexMod, platformMod] = await Promise.all([
    dynamicImportModule<BrowserWasmIndexModule>(DEFAULT_WASM_INDEX_SPECIFIER),
    dynamicImportModule<BrowserWasmPlatformModule>(DEFAULT_WASM_PLATFORM_SPECIFIER),
  ]);
  await platformMod.initialize();
  return {
    api: indexMod.trove_ffi,
    trove_ffi: indexMod.trove_ffi,
    UniffiError: indexMod.UniffiError,
    closeRuntime: platformMod.close,
    releaseReference: platformMod.releaseReference,
  };
}

/**
 * Inject an already-initialized runtime or a lazy loader controlled by the host
 * (for example a dedicated Web Worker bridge or test double).
 * Passing `null` clears the injected provider and resets initialization state.
 */
export function setMediaBindings<TApi extends MediaBindingsApi = Api>(
  runtimeOrLoader: MediaBindingsRuntime<TApi> | MediaBindingsLoader<TApi> | null,
): void {
  runtimeGeneration += 1;
  pendingInit = null;
  if (runtimeOrLoader === null) {
    currentRuntime = null;
    customLoader = null;
    return;
  }
  if (typeof runtimeOrLoader === "function") {
    currentRuntime = null;
    customLoader = runtimeOrLoader as MediaBindingsLoader;
    return;
  }
  currentRuntime = runtimeOrLoader;
  customLoader = null;
}

/**
 * Synchronously return the currently initialized or injected media bindings,
 * or `null` if the host has not initialized bindings yet. Never triggers WASM.
 */
export function getMediaBindings<
  TApi extends MediaBindingsApi = Api,
>(): MediaBindingsRuntime<TApi> | null {
  return currentRuntime as MediaBindingsRuntime<TApi> | null;
}

/**
 * Explicitly initialize media bindings on host request.
 * Memoized across concurrent and subsequent callers; clears cached failure on rejection
 * so hosts may retry cleanly after transient errors.
 */
export function initMediaBindings<TApi extends MediaBindingsApi = Api>(
  loader?: MediaBindingsLoader<TApi>,
): Promise<MediaBindingsRuntime<TApi>> {
  if (currentRuntime !== null && !loader) {
    return Promise.resolve(currentRuntime as MediaBindingsRuntime<TApi>);
  }
  if (loader) {
    setMediaBindings(loader);
  }
  if (pendingInit !== null) {
    return pendingInit as Promise<MediaBindingsRuntime<TApi>>;
  }
  const effectiveLoader = customLoader ?? loadDefaultBrowserWasmBindings;
  const capturedGeneration = runtimeGeneration;
  let inFlight!: Promise<MediaBindingsRuntime>;
  inFlight = Promise.resolve()
    .then(() => effectiveLoader())
    .then(
      async (resolved) => {
        if (capturedGeneration !== runtimeGeneration || pendingInit !== inFlight) {
          if (pendingInit === inFlight) {
            pendingInit = null;
          }
          await closeRuntimeSafely(resolved);
          throw new Error("Media bindings initialization was closed or superseded");
        }
        currentRuntime = resolved;
        pendingInit = null;
        return resolved;
      },
      (error: unknown) => {
        if (pendingInit === inFlight) {
          pendingInit = null;
        }
        throw error;
      },
    );
  pendingInit = inFlight;
  return inFlight as Promise<MediaBindingsRuntime<TApi>>;
}

/**
 * Close the active runtime if initialized and reset cached state.
 */
export async function closeMediaBindings(): Promise<void> {
  runtimeGeneration += 1;
  const runtime = currentRuntime;
  currentRuntime = null;
  pendingInit = null;
  if (runtime) {
    await runtime.closeRuntime();
  }
}

/**
 * Reset all injected loaders and cached runtime references (intended for shutdown/tests).
 */
export function resetMediaBindings(): void {
  runtimeGeneration += 1;
  currentRuntime = null;
  customLoader = null;
  pendingInit = null;
}
