/**
 * Electron Renderer entrypoint mounting React 18 `<App />` over `window.troveDesktop`
 * and coordinating deterministic close drain (`prepare-close` -> detach media streams ->
 * dispose client -> unmount React root -> `acknowledgeClose()`).
 */

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import type { Root } from "react-dom/client";
import { App } from "./App.tsx";
import { detachAllActiveMediaElements } from "./ElectronMediaSurface.tsx";
import { getTroveDesktopBridge } from "./desktop-bridge.ts";
import type { TroveDesktopBridge } from "./desktop-bridge.ts";
import { createElectronTroveHostClient } from "./host-client.ts";
import type { ElectronTroveHostClient } from "./host-client.ts";
import "./styles.css";

export interface MountedElectronApp {
  readonly root: Root;
  readonly client: ElectronTroveHostClient;
  readonly teardown: () => void;
}

export function mountElectronApp(
  container: Element,
  bridge: TroveDesktopBridge,
  options: { readonly autoHydrate?: boolean } = {},
): MountedElectronApp {
  const client = createElectronTroveHostClient(bridge, {
    autoHydrate: options.autoHydrate ?? true,
  });
  const root = createRoot(container);
  let tornDown = false;

  const performTeardown = (): string | null => {
    if (tornDown) return null;
    tornDown = true;
    let teardownError: string | null = null;
    try {
      detachAllActiveMediaElements();
    } catch (error: unknown) {
      teardownError = error instanceof Error ? error.message : String(error);
    }
    try {
      client.dispose();
    } catch (error: unknown) {
      teardownError = teardownError ?? (error instanceof Error ? error.message : String(error));
    }
    try {
      root.unmount();
    } catch (error: unknown) {
      teardownError = teardownError ?? (error instanceof Error ? error.message : String(error));
    }
    return teardownError;
  };

  const unsubscribePrepareClose = bridge.onPrepareClose(() => {
    unsubscribePrepareClose();
    const error = performTeardown();
    bridge.acknowledgeClose(error);
  });

  root.render(
    <StrictMode>
      <App client={client} />
    </StrictMode>,
  );

  return {
    root,
    client,
    teardown: () => {
      unsubscribePrepareClose();
      performTeardown();
    },
  };
}

if (
  typeof document !== "undefined" &&
  typeof document.getElementById === "function" &&
  typeof window !== "undefined"
) {
  const rootEl = document.getElementById("root");
  if (rootEl && window.troveDesktop) {
    mountElectronApp(rootEl, getTroveDesktopBridge(window), { autoHydrate: true });
  }
}
