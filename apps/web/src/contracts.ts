import type { WebMediaHost } from "./host.ts";
import { ready } from "@trove/media-ui/bindings";
import { createSource } from "./source.ts";

declare global { interface Window { __troveMedia: ReturnType<typeof installContracts> } }

export function installContracts(host: WebMediaHost) {
  // No replacement backend: Chrome contracts call the actual generated Rust object.
  const probe = { session: () => host.contractSession(), inspect: () => host.inspect(), ready, createSource,
    open: host.open.bind(host), close: host.close.bind(host) };
  window.__troveMedia = probe;
  return probe;
}
