import type { WebMediaHost } from "./host.ts";
import { ready, releaseReference, UniffiError } from "@trove/media-ui/bindings";
import { mediaError } from "./errors.ts";
import { VideoAllocation } from "./video/io.ts";
import { LibrarySelections } from "./library/selection.ts";
import { createSource } from "./source.ts";

declare global { interface Window { __troveMedia: ReturnType<typeof installContracts> } }

export function installContracts(host: WebMediaHost) {
  // No replacement backend: Chrome contracts call the actual generated Rust object.
  const probe = { session: () => host.contractSession(), inspect: () => host.inspect(),
    ready, createSource, releaseReference, UniffiError, mediaError, VideoAllocation, LibrarySelections,
    open: host.open.bind(host), close: host.close.bind(host) };
  window.__troveMedia = probe;
  return probe;
}
