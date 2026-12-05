import { networkUrl } from "./protocol.js";

export const DEFAULT_MIN_IMAGE_DIMENSION = 200;
const MAX_TAB_ITEMS = 128;
const MAX_TAB_OBSERVATIONS = 32;

const SENSITIVE_QUERY_KEYS = new Set([
  "token", "access_token", "auth", "auth_token", "sig", "signature", "key",
  "api_key", "secret", "expires", "exp", "policy", "cookie", "hash", "hdnts",
  "session", "session_id", "x-amz-signature", "x-amz-credential", "x-amz-security-token",
  "x-goog-signature", "x-goog-credential", "hmac", "nonce", "pass"
]);

/**
 * Desensitize a URL for safe UI display and clipboard copy by redacting
 * query parameters that commonly carry expiring signatures or session tokens.
 */
export function desensitizeUrl(rawUrl) {
  try {
    const url = new URL(rawUrl);
    url.username = "";
    url.password = "";
    const params = new URLSearchParams(url.search);
    let redacted = false;
    for (const [key] of [...params.entries()]) {
      const lower = key.toLowerCase();
      if (SENSITIVE_QUERY_KEYS.has(lower)
          || lower.includes("token") || lower.includes("sig") || lower.includes("secret")
          || lower.includes("auth") || lower.includes("key") || lower.includes("cookie")) {
        params.set(key, "***");
        redacted = true;
      }
    }
    if (redacted) {
      url.search = params.toString();
    }
    return url.href;
  } catch {
    return "";
  }
}

export function classifyMediaFromHeaders(urlString, headers = [], resourceType = "") {
  let url;
  try { url = networkUrl(urlString); } catch { return null; }
  const map = new Map();
  for (const header of headers) {
    if (typeof header?.name === "string" && typeof header?.value === "string") {
      map.set(header.name.toLowerCase(), header.value.trim());
    }
  }
  const rawType = (map.get("content-type") ?? "").split(";")[0].trim().toLowerCase();
  const lengthRaw = Number(map.get("content-length"));
  const sizeBytes = Number.isSafeInteger(lengthRaw) && lengthRaw > 0 ? lengthRaw : undefined;
  const pathname = url.pathname.toLowerCase();

  let kind = null;
  let sourceKind = "direct_file";
  let mimeType = rawType || undefined;

  if (rawType === "application/vnd.apple.mpegurl" || rawType === "application/x-mpegurl"
      || pathname.endsWith(".m3u8")) {
    kind = "video";
    sourceKind = "hls_manifest";
    mimeType = rawType || "application/vnd.apple.mpegurl";
  } else if (rawType.startsWith("video/") || /\.(mp4|m4v|webm|mov|mkv)$/.test(pathname)) {
    kind = "video";
    mimeType = rawType || "video/mp4";
  } else if (rawType.startsWith("audio/") || /\.(mp3|m4a|flac|ogg|opus|wav)$/.test(pathname)) {
    kind = "audio";
    mimeType = rawType || "audio/mpeg";
  } else if (rawType.startsWith("image/") && rawType !== "image/svg+xml" && rawType !== "image/x-icon") {
    if (sizeBytes !== undefined && sizeBytes < 8 * 1024) return null;
    kind = "image";
  } else if (resourceType === "media" && !pathname.endsWith(".mpd")) {
    kind = "video";
  } else {
    return null;
  }

  const seg = url.pathname.split("/").filter(Boolean).pop();
  let displayName = `${kind}-file`;
  if (seg) {
    try { displayName = decodeURIComponent(seg).slice(0, 120); } catch { displayName = seg.slice(0, 120); }
  }
  return {
    id: `net-${url.href}`,
    url: url.href,
    previewUrl: sourceKind === "hls_manifest" ? undefined : url.href,
    displayName,
    kind,
    mimeType,
    sizeBytes,
    sourceKind,
    sourceKey: null
  };
}

/**
 * Deduplicate media items by canonical URL, merging richer DOM/network/adapter fields
 * and applying optional minimum-image-dimension filtering.
 */
export function deduplicateMediaItems(items, { minImageDimension = DEFAULT_MIN_IMAGE_DIMENSION } = {}) {
  const byUrl = new Map();
  const order = [];
  for (const item of items) {
    if (!item || typeof item.url !== "string") continue;
    let href;
    try { href = networkUrl(item.url).href; } catch { continue; }
    const existing = byUrl.get(href);
    if (!existing) {
      const copy = { ...item, url: href };
      byUrl.set(href, copy);
      order.push(copy);
    } else {
      // Merge richer metadata without losing adapter IDs or higher-priority source kinds.
      if (!existing.width && item.width) existing.width = item.width;
      if (!existing.height && item.height) existing.height = item.height;
      if (!existing.durationMs && item.durationMs) existing.durationMs = item.durationMs;
      if (!existing.bitrateBps && item.bitrateBps) existing.bitrateBps = item.bitrateBps;
      if (!existing.sizeBytes && item.sizeBytes) existing.sizeBytes = item.sizeBytes;
      if (!existing.mimeType && item.mimeType) existing.mimeType = item.mimeType;
      if (!existing.previewUrl && item.previewUrl) existing.previewUrl = item.previewUrl;
      if (!existing.sourceKey && item.sourceKey) existing.sourceKey = item.sourceKey;
      if (!existing.mediaExternalId && item.mediaExternalId) existing.mediaExternalId = item.mediaExternalId;
      if (existing.sourceKind === "dom" && item.sourceKind && item.sourceKind !== "dom") {
        existing.sourceKind = item.sourceKind;
      }
      if ((!existing.displayName || /^(img|image|video|audio)-\d+$/.test(existing.displayName)) && item.displayName) {
        existing.displayName = item.displayName;
      }
    }
  }
  const threshold = Number.isFinite(minImageDimension) && minImageDimension >= 0 ? minImageDimension : DEFAULT_MIN_IMAGE_DIMENSION;
  return order.filter((item) => {
    if (item.kind !== "image" || threshold === 0) return true;
    // Keep images whose dimensions are unknown (e.g. network-sniffed) or meet threshold.
    if (!item.width && !item.height) return true;
    return Math.max(item.width ?? 0, item.height ?? 0) >= threshold;
  }).slice(0, MAX_TAB_ITEMS);
}

const BADGE_COLORS = Object.freeze({
  neutral: "#4b5563",
  media: "#2563eb",
  site: "#15803d",
  attention: "#dc2626"
});

export function updateTabBadge(api, tabId, count, tone = "media") {
  if (!Number.isSafeInteger(tabId) || tabId < 0
      || typeof api?.action?.setBadgeText !== "function") {
    return;
  }
  const text = count > 99 ? "99+" : count > 0 ? String(count) : "";
  try {
    void Promise.resolve(api.action.setBadgeText({ tabId, text })).catch(() => {});
    if (text && typeof api.action.setBadgeBackgroundColor === "function") {
      const color = BADGE_COLORS[tone] ?? BADGE_COLORS.media;
      void Promise.resolve(api.action.setBadgeBackgroundColor({ tabId, color })).catch(() => {});
    }
  } catch { /* Ignore closed tab badge races. */ }
}

/**
 * Per-tab generic media sniffer + bounded site-adapter passive observation buffer.
 */
export class MediaSniffer {
  #tabs = new Map();
  #observations = new Map();
  #minImageDimension = DEFAULT_MIN_IMAGE_DIMENSION;
  #api;

  constructor(api) {
    this.#api = api;
  }

  setMinImageDimension(value) {
    if (Number.isSafeInteger(value) && value >= 0 && value <= 4096) {
      this.#minImageDimension = value;
    }
  }

  get minImageDimension() {
    return this.#minImageDimension;
  }

  install() {
    if (this.#api?.webRequest?.onHeadersReceived?.addListener) {
      this.#api.webRequest.onHeadersReceived.addListener(
        (details) => { this.onHeadersReceived(details); },
        { urls: ["http://*/*", "https://*/*"] },
        ["responseHeaders"]
      );
    }
    if (this.#api?.tabs?.onRemoved?.addListener) {
      this.#api.tabs.onRemoved.addListener((tabId) => { this.clearTab(tabId); });
    }
    if (this.#api?.tabs?.onUpdated?.addListener) {
      this.#api.tabs.onUpdated.addListener((tabId, changeInfo) => {
        if (changeInfo?.status === "loading" && changeInfo?.url) {
          this.clearTab(tabId);
        }
      });
    }
  }

  onHeadersReceived(details) {
    if (!details || !Number.isSafeInteger(details.tabId) || details.tabId < 0) return;
    if (details.statusCode && (details.statusCode < 200 || details.statusCode >= 300)) return;
    const item = classifyMediaFromHeaders(details.url, details.responseHeaders, details.type);
    if (!item) return;
    let list = this.#tabs.get(details.tabId);
    if (!list) {
      list = [];
      this.#tabs.set(details.tabId, list);
    }
    if (list.length >= MAX_TAB_ITEMS && !list.some((existing) => existing.url === item.url)) return;
    const merged = deduplicateMediaItems([...list, item], { minImageDimension: this.#minImageDimension });
    this.#tabs.set(details.tabId, merged);
    this.syncBadge(details.tabId);
  }

  recordObservation(tabId, adapterId, snapshot) {
    if (!Number.isSafeInteger(tabId) || tabId < 0 || typeof adapterId !== "string" || !snapshot) return;
    let ring = this.#observations.get(tabId);
    if (!ring) {
      ring = [];
      this.#observations.set(tabId, ring);
    }
    ring.push({ adapterId, snapshot, observedAtMs: Date.now() });
    if (ring.length > MAX_TAB_OBSERVATIONS) ring.shift();
    this.syncBadge(tabId, "site");
  }

  getObservations(tabId) {
    return [...(this.#observations.get(tabId) ?? [])];
  }

  getMedia(tabId, minImageDimension = this.#minImageDimension) {
    return deduplicateMediaItems(this.#tabs.get(tabId) ?? [], { minImageDimension });
  }

  syncBadge(tabId, toneOverride) {
    const mediaCount = this.getMedia(tabId).length;
    const obs = this.#observations.get(tabId) ?? [];
    const obsAssetCount = obs.reduce((acc, entry) => acc + (entry.snapshot?.assets?.length ?? 0), 0);
    const total = Math.max(mediaCount, obsAssetCount);
    const tone = toneOverride ?? (obs.length > 0 ? "site" : "media");
    updateTabBadge(this.#api, tabId, total, tone);
  }

  clearTab(tabId) {
    this.#tabs.delete(tabId);
    this.#observations.delete(tabId);
    updateTabBadge(this.#api, tabId, 0, "neutral");
  }
}
