import type { WebLibraryHost } from "./host.ts";

/** Observes the real Library. It cannot supply entries, descriptors, or Ready. */
export function installLibraryEvidence(host: WebLibraryHost) {
  window.__troveLibrary = { library: () => host.contractLibrary(), image: () => host.contractImage(), inspect: () => host.inspect(), close: () => host.close() };
}
declare global {
  interface Window {
    __troveLibrary: { library: WebLibraryHost["contractLibrary"]; image: WebLibraryHost["contractImage"]; inspect: WebLibraryHost["inspect"]; close: WebLibraryHost["close"] };
  }
}
