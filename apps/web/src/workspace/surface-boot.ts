/**
 * Surface routing and lazy main-thread media host initialization helpers.
 *
 * Strictly ensures entering `#/workspace` (or `?surface=workspace`) NEVER
 * initializes WASM on the browser main thread: main-thread standalone media
 * WASM (`host.start()`) starts lazily ONLY when the user enters `#/media`.
 */

import type { WebAppSurface } from "./WebSurfaceShell.tsx";

export function resolveInitialWebSurface(
  hash: string,
  search: string,
  mode = "production",
): WebAppSurface {
  const normalizedHash = hash.toLowerCase();
  const params = new URLSearchParams(search);
  if (normalizedHash.startsWith("#/media") || params.get("surface") === "media") {
    return "media";
  }
  if (normalizedHash.startsWith("#/workspace") || params.get("surface") === "workspace") {
    return "workspace";
  }
  return mode === "contract" ? "media" : "workspace";
}

export interface LazyMediaHostStarter {
  readonly startForSurface: (surface: WebAppSurface) => boolean;
  readonly isStarted: () => boolean;
}

/**
 * Gate standalone `#/media` main-thread WASM startup so `#/workspace` executes
 * zero main-thread WASM while `#/media` initializes once on first visit.
 */
export function createLazyMediaHostStarter(
  startMediaHost: () => void | Promise<void>,
): LazyMediaHostStarter {
  let started = false;
  return {
    startForSurface(surface: WebAppSurface): boolean {
      if (surface !== "media" || started) {
        return false;
      }
      started = true;
      void startMediaHost();
      return true;
    },
    isStarted(): boolean {
      return started;
    },
  };
}
