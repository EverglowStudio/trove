import type { WebMediaHost } from "./host.ts";
import { getWebBindings, initWebBindings, releaseReference } from "./bindings.ts";
import { mediaError } from "./errors.ts";
import { VideoAllocation } from "./video/io.ts";
import { LibrarySelections } from "./library/selection.ts";
import { createSource } from "./source.ts";

declare global { interface Window { __troveMedia: ReturnType<typeof installContracts> } }

export function installContracts(host: WebMediaHost) {
  // No replacement backend: Chrome contracts call the actual generated Rust object.
  const ready = initWebBindings().then((runtime) => runtime.api);
  const probe = {
    session: () => host.contractSession(),
    inspect: () => host.inspect(),
    ready,
    createSource,
    releaseReference,
    get UniffiError() {
      const runtime = getWebBindings();
      if (!runtime) {
        throw new Error("Web WASM bindings are not initialized; await window.__troveMedia.ready first.");
      }
      return runtime.UniffiError;
    },
    mediaError,
    VideoAllocation,
    LibrarySelections,
    open: host.open.bind(host),
    close: host.close.bind(host),
  };
  window.__troveMedia = probe;
  return probe;
}
