import type { WebMediaHost } from "../host.ts";
import type { BrowserThumbnails } from "./thumbnails.ts";

/** Contract-only observers of the product owners; never a replacement renderer. */
export function installUiEvidence(host: WebMediaHost, thumbnails: BrowserThumbnails) {
  window.__troveUi = { view: () => host.getSnapshot(), thumbnails: () => thumbnails.inspect() };
}
declare global {
  interface Window { __troveUi: { view: WebMediaHost["getSnapshot"]; thumbnails: BrowserThumbnails["inspect"] } }
}
