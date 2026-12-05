import { networkUrl } from "../protocol.js";
import { registerPageAdapter, resetPageAdapters } from "../page-capture.js";

const ADAPTER_ID = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const PROVIDER_ID = /^[A-Za-z0-9._-]{1,64}$/;
const TAG_MODES = new Set(["all", "any"]);

const siteAdapters = new Map();

function cleanTagList(tags) {
  if (!Array.isArray(tags)) return [];
  const seen = new Set();
  const out = [];
  for (const raw of tags) {
    if (typeof raw !== "string") continue;
    const trimmed = raw.replace(/[\u0000-\u001f\u007f-\u009f]/g, " ").trim();
    if (!trimmed || trimmed.length > 128 || seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push(trimmed);
    if (out.length >= 64) break;
  }
  return out;
}

/**
 * Register a declarative site adapter into the public extension core.
 * Private site bundles call this from `adapters/installed.js` without introducing
 * any site-specific names or logic into the public repository.
 *
 * Adapter shape:
 * - `id`: unique lowercase identifier (`^[a-z0-9][a-z0-9._-]{0,63}$`)
 * - `provider`: Trove plugin provider ID (e.g. `"trove.site-a"`)
 * - `captureProvider?`: Capture envelope provider name (defaults to `provider` without `"trove."`)
 * - `matchesUrl(url: URL): boolean`
 * - `resolveAuthor?(url: URL, context?: { observedAuthor?: object }): AuthorDescriptor | null`
 * - `extractCapture?(context: { tabId, url, domSnapshot, observedSnapshots, sniffedMedia }): Promise<CaptureDescriptor | null> | CaptureDescriptor | null`
 * - `passiveObserver?`: `{ id, matches: string[], mainWorldScript?, isolatedBridgeScript?, messageType, normalizeObservation?(payload, tabUrl) }`
 * - `pageAdapter?`: `{ provider, matchesHost, capture, prepare }` (bridged to `page-capture.js`)
 */
export function registerSiteAdapter(adapter) {
  if (!adapter || typeof adapter !== "object"
      || typeof adapter.id !== "string" || !ADAPTER_ID.test(adapter.id)
      || typeof adapter.provider !== "string" || !PROVIDER_ID.test(adapter.provider)
      || typeof adapter.matchesUrl !== "function") {
    throw new Error("Invalid site adapter registration.");
  }
  if (adapter.resolveAuthor !== undefined && typeof adapter.resolveAuthor !== "function") {
    throw new Error("Site adapter resolveAuthor must be a function.");
  }
  if (adapter.extractCapture !== undefined && typeof adapter.extractCapture !== "function") {
    throw new Error("Site adapter extractCapture must be a function.");
  }
  if (adapter.passiveObserver !== undefined) {
    const obs = adapter.passiveObserver;
    if (!obs || typeof obs !== "object" || typeof obs.id !== "string" || !ADAPTER_ID.test(obs.id)
        || !Array.isArray(obs.matches) || !obs.matches.length
        || !obs.matches.every((pattern) => typeof pattern === "string" && pattern.startsWith("https://"))
        || typeof obs.messageType !== "string" || !obs.messageType.length) {
      throw new Error("Invalid passiveObserver configuration.");
    }
  }
  const captureProvider = typeof adapter.captureProvider === "string" && PROVIDER_ID.test(adapter.captureProvider)
    ? adapter.captureProvider
    : adapter.provider.replace(/^trove\./, "");
  const normalized = Object.freeze({
    id: adapter.id,
    provider: adapter.provider,
    captureProvider,
    matchesUrl: adapter.matchesUrl,
    resolveAuthor: adapter.resolveAuthor ?? null,
    extractCapture: adapter.extractCapture ?? null,
    passiveObserver: adapter.passiveObserver ? Object.freeze({ ...adapter.passiveObserver }) : null,
    pageAdapter: adapter.pageAdapter ?? null
  });
  siteAdapters.set(normalized.id, normalized);
  if (normalized.pageAdapter) {
    registerPageAdapter(normalized.pageAdapter);
  }
  return normalized;
}

export function unregisterSiteAdapter(id) {
  return siteAdapters.delete(id);
}

export function resetSiteAdapters() {
  siteAdapters.clear();
  resetPageAdapters();
}

export function listSiteAdapters() {
  return [...siteAdapters.values()];
}

export function matchSiteAdapter(rawUrl) {
  let url;
  try { url = networkUrl(rawUrl); } catch { return null; }
  for (const adapter of siteAdapters.values()) {
    try {
      if (adapter.matchesUrl(url)) return adapter;
    } catch { /* Isolate failing matcher from generic fallback. */ }
  }
  return null;
}

/**
 * Resolve structured author subscription metadata for the current tab URL
 * through the matching declarative site adapter.
 */
export function resolveAuthorForUrl(rawUrl, context = {}) {
  const adapter = matchSiteAdapter(rawUrl);
  if (!adapter?.resolveAuthor) return null;
  let url;
  try { url = networkUrl(rawUrl); } catch { return null; }
  let raw;
  try { raw = adapter.resolveAuthor(url, context); } catch { return null; }
  if (!raw || typeof raw !== "object") return null;
  const provider = typeof raw.provider === "string" && PROVIDER_ID.test(raw.provider)
    ? raw.provider : adapter.provider;
  const canonicalId = typeof raw.canonical_creator_id === "string" && raw.canonical_creator_id.trim().length > 0
    ? raw.canonical_creator_id.trim() : null;
  const displayName = typeof raw.display_name === "string" && raw.display_name.trim().length > 0
    ? raw.display_name.replace(/[\u0000-\u001f\u007f-\u009f]/g, " ").trim().slice(0, 256)
    : (typeof raw.handle === "string" && raw.handle.trim() ? raw.handle.trim() : canonicalId ?? provider);
  const handle = typeof raw.handle === "string" && raw.handle.trim().length > 0
    ? raw.handle.trim().slice(0, 128) : null;
  const prefillTags = cleanTagList(raw.prefill_tags);
  const supportsTags = Boolean(raw.supports_tags);
  const defaultTagMode = TAG_MODES.has(raw.default_tag_mode) ? raw.default_tag_mode : "all";
  return Object.freeze({
    adapter_id: adapter.id,
    provider,
    canonical_creator_id: canonicalId,
    handle,
    display_name: displayName,
    prefill_tags: prefillTags,
    supports_tags: supportsTags,
    default_tag_mode: defaultTagMode,
    needs_refresh_for_id: Boolean(raw.needs_refresh_for_id)
  });
}

export function collectPassiveObserverConfigs() {
  const configs = [];
  for (const adapter of siteAdapters.values()) {
    if (adapter.passiveObserver) {
      configs.push({
        adapterId: adapter.id,
        provider: adapter.provider,
        ...adapter.passiveObserver
      });
    }
  }
  return configs;
}
