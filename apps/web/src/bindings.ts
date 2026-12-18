/**
 * Web-owned WASM bindings adapter for `apps/web`.
 *
 * Owns the static Vite-discoverable imports to the generated `trove-ffi` browser
 * WASM bundle (`target/bindings/wasm/src/ffi/browser/{index,platform}.js`) so
 * Vite bundles them natively, and registers a lazy, host-controlled loader into
 * `@trove/media-ui/bindings`.
 *
 * Importing this module NEVER executes WASM initialization; the host (main page
 * media stage or Dedicated Web Worker) must explicitly call `initWebBindings()`.
 */

import {
  closeMediaBindings,
  getMediaBindings,
  initMediaBindings,
  resetMediaBindings,
  setMediaBindings,
} from "@trove/media-ui/bindings";
import type {
  FileThumbnailPage,
  MediaBindingsApi,
  MediaBindingsLoader,
  MediaBindingsRuntime,
  MediaErrorConstructor,
} from "@trove/media-ui/bindings";
import type {
  trove_ffi as GeneratedTroveFfi,
  UniffiError as GeneratedUniffiError,
} from "../../../target/bindings/wasm/src/ffi/browser/index.js";

export type * from "../../../target/bindings/wasm/src/ffi/browser/index.js";

export type Api = typeof GeneratedTroveFfi;
export type UniffiErrorClass = typeof GeneratedUniffiError;

export interface WebBindingsRuntime {
  readonly api: Api;
  readonly trove_ffi: Api;
  readonly UniffiError: UniffiErrorClass;
  readonly closeRuntime: () => Promise<void> | void;
  readonly releaseReference: (handle: unknown) => void;
}

export type WebBindingsLoader = () => Promise<WebBindingsRuntime>;

interface GeneratedBrowserIndexModule {
  readonly trove_ffi: Api;
  readonly UniffiError: UniffiErrorClass;
}

interface GeneratedBrowserPlatformModule {
  readonly initialize: () => Promise<void>;
  readonly close: () => Promise<void> | void;
  readonly releaseReference: (handle: unknown) => void;
}

/**
 * Static string-literal dynamic imports so Vite statically discovers, chunks,
 * and bundles the generated WASM bindings and `.wasm` asset cleanly while
 * keeping module evaluation side-effect free until `initWebBindings()`.
 */
async function loadGeneratedBrowserWasmBindings(): Promise<WebBindingsRuntime> {
  const [indexMod, platformMod] = await Promise.all([
    import("../../../target/bindings/wasm/src/ffi/browser/index.js") as Promise<GeneratedBrowserIndexModule>,
    import("../../../target/bindings/wasm/src/ffi/browser/platform.js") as Promise<GeneratedBrowserPlatformModule>,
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

function toMediaLoader(loader: WebBindingsLoader): MediaBindingsLoader<MediaBindingsApi> {
  return async () =>
    (await loader()) as unknown as MediaBindingsRuntime<MediaBindingsApi>;
}

function toMediaRuntime(runtime: WebBindingsRuntime): MediaBindingsRuntime<MediaBindingsApi> {
  return runtime as unknown as MediaBindingsRuntime<MediaBindingsApi>;
}

let customProviderInstalled = false;
let defaultLoaderRegistered = true;

// Register the lazy Web WASM loader with `@trove/media-ui/bindings` without executing it.
setMediaBindings(toMediaLoader(loadGeneratedBrowserWasmBindings));

/**
 * Inject a custom runtime or lazy loader (used by tests or custom host adapters).
 * Passing `null` clears any injected provider and resets initialization state.
 */
export function setWebBindings(
  runtimeOrLoader: WebBindingsRuntime | WebBindingsLoader | null,
): void {
  if (runtimeOrLoader === null) {
    customProviderInstalled = false;
    defaultLoaderRegistered = false;
    setMediaBindings(null);
    return;
  }
  customProviderInstalled = true;
  defaultLoaderRegistered = false;
  if (typeof runtimeOrLoader === "function") {
    setMediaBindings(toMediaLoader(runtimeOrLoader));
    return;
  }
  setMediaBindings(toMediaRuntime(runtimeOrLoader));
}

/**
 * Explicitly initialize the Web WASM runtime on host request.
 * Memoized across concurrent callers and guarded against stale close/supersede races.
 */
export function initWebBindings(loader?: WebBindingsLoader): Promise<WebBindingsRuntime> {
  if (loader) {
    customProviderInstalled = true;
    defaultLoaderRegistered = false;
    return initMediaBindings(
      toMediaLoader(loader),
    ) as unknown as Promise<WebBindingsRuntime>;
  }
  if (!customProviderInstalled && !defaultLoaderRegistered) {
    defaultLoaderRegistered = true;
    setMediaBindings(toMediaLoader(loadGeneratedBrowserWasmBindings));
  }
  return initMediaBindings() as unknown as Promise<WebBindingsRuntime>;
}

/**
 * Synchronously return the active Web bindings runtime, or `null` before initialization.
 * Never triggers WASM loading.
 */
export function getWebBindings(): WebBindingsRuntime | null {
  return getMediaBindings() as unknown as WebBindingsRuntime | null;
}

/**
 * Return the active Web bindings runtime or throw if called before `initWebBindings()`.
 */
export function requireWebBindings(): WebBindingsRuntime {
  const runtime = getWebBindings();
  if (!runtime) {
    throw new Error(
      "Web WASM bindings are not initialized; call await initWebBindings() first.",
    );
  }
  return runtime;
}

/**
 * Return the initialized `trove_ffi` namespace or throw before `initWebBindings()`.
 */
export function getTroveFfi(): Api {
  return requireWebBindings().trove_ffi;
}

/**
 * Close the active Web WASM runtime cleanly and clear cached state.
 */
export async function closeWebBindings(): Promise<void> {
  await closeMediaBindings();
}

/**
 * Reset all cached runtimes and injected loaders (intended for tests and teardown).
 */
export function resetWebBindings(): void {
  customProviderInstalled = false;
  defaultLoaderRegistered = false;
  resetMediaBindings();
}

/**
 * Release an owned UniFFI reference through the initialized Web runtime.
 */
export function releaseReference(handle: unknown): void {
  getWebBindings()?.releaseReference(handle);
}

/**
 * Type guard checking whether an error is a generated `UniffiError` from the active runtime.
 */
export function isUniffiError(
  error: unknown,
): error is Error & { readonly errorName?: string } {
  const Ctor = getWebBindings()?.UniffiError as MediaErrorConstructor | undefined;
  return Boolean(Ctor && error instanceof Ctor);
}

/**
 * Check whether an error is a typed `UniffiCancelled` signal from the active runtime.
 */
export function isUniffiCancelled(error: unknown): boolean {
  return isUniffiError(error) && error.errorName === "UniffiCancelled";
}

/**
 * Delegate `fileThumbnailPage` to the initialized WASM bindings API.
 */
export function fileThumbnailPage(total: number, page: number): FileThumbnailPage {
  return requireWebBindings().api.fileThumbnailPage(total, page);
}
