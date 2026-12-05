import { networkUrl } from "./protocol.js";

export const DEFAULT_MIN_IMAGE_DIMENSION = 200;
export const MAX_OBSERVATION_ITEM_BYTES = 64 * 1024;
export const MAX_TAB_OBSERVATION_BYTES = 512 * 1024;
const MAX_TAB_ITEMS = 128;
const MAX_TAB_OBSERVATIONS = 32;
const ALLOWED_ASSET_KINDS = new Set(["image", "video", "audio", "file"]);

/**
 * Desensitize a URL for safe UI display and clipboard copy by stripping userinfo,
 * fragments, and redacting EVERY query parameter value so arbitrary signed params
 * (e.g. `ticket=...`, `sig=...`, `token=...`) are never copied verbatim.
 */
export function desensitizeUrl(rawUrl) {
  try {
    const url = new URL(rawUrl);
    url.username = "";
    url.password = "";
    url.hash = "";
    if (url.search) {
      const keys = [...new Set([...url.searchParams.keys()])];
      if (keys.length) {
        url.search = `?${keys.map((key) => `${encodeURIComponent(key)}=***`).join("&")}`;
      } else {
        url.search = "";
      }
    }
    return url.href;
  } catch {
    return "";
  }
}

function cleanBoundedText(value, maxChars) {
  if (typeof value !== "string") return null;
  const cleaned = value.replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g, "").trim();
  if (!cleaned) return null;
  return Array.from(cleaned).slice(0, maxChars).join("");
}

function cleanSingleLine(value, maxChars) {
  if (typeof value !== "string") return null;
  const cleaned = value.replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ").replace(/\s+/g, " ").trim();
  if (!cleaned) return null;
  return Array.from(cleaned).slice(0, maxChars).join("");
}

function safeHttpUrl(raw) {
  if (typeof raw !== "string") return null;
  try {
    return networkUrl(raw).href;
  } catch {
    return null;
  }
}

/**
 * Strictly validate, allowlist, and size-bound a passive site observation payload
 * before retaining it in memory. Strips cookies, headers, tokens, and arbitrary
 * unallowlisted keys even when a site adapter omits `normalizeObservation`.
 */
export function sanitizePassiveObservation(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const out = {};
  if (Number.isSafeInteger(raw.schema_version) && raw.schema_version >= 1 && raw.schema_version <= 10) {
    out.schema_version = raw.schema_version;
  }
  const workId = cleanSingleLine(raw.work_id, 256);
  if (workId) out.work_id = workId;
  const title = cleanSingleLine(raw.title, 1024);
  if (title) out.title = title;
  const summary = cleanBoundedText(raw.summary, 8192);
  if (summary) out.summary = summary;
  const publishedAt = cleanSingleLine(raw.published_at, 64);
  if (publishedAt && /^[\x21-\x7e]{4,64}$/.test(publishedAt)) out.published_at = publishedAt;
  const canonicalUrl = safeHttpUrl(raw.canonical_url);
  if (canonicalUrl) out.canonical_url = canonicalUrl;

  if (Array.isArray(raw.tags)) {
    const seen = new Set();
    const tags = [];
    for (const entry of raw.tags) {
      const t = cleanSingleLine(entry, 128);
      if (t && !seen.has(t)) {
        seen.add(t);
        tags.push(t);
        if (tags.length >= 64) break;
      }
    }
    if (tags.length) out.tags = tags;
  }

  if (raw.author && typeof raw.author === "object" && !Array.isArray(raw.author)) {
    const author = {};
    const canonicalId = cleanSingleLine(raw.author.canonical_id, 256);
    const displayName = cleanSingleLine(raw.author.display_name, 256);
    const handle = cleanSingleLine(raw.author.handle, 128);
    if (canonicalId) author.canonical_id = canonicalId;
    if (displayName) author.display_name = displayName;
    if (handle) author.handle = handle;
    if (Object.keys(author).length) out.author = author;
  }

  if (Array.isArray(raw.assets)) {
    const assets = [];
    const seenAssetIds = new Set();
    for (const entry of raw.assets) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const assetId = cleanSingleLine(entry.asset_id, 256);
      const url = safeHttpUrl(entry.url);
      if (!assetId || !url || seenAssetIds.has(assetId)) continue;
      seenAssetIds.add(assetId);
      const asset = {
        asset_id: assetId,
        url,
        kind: ALLOWED_ASSET_KINDS.has(entry.kind) ? entry.kind : "file"
      };
      const displayName = cleanSingleLine(entry.display_name, 256);
      if (displayName) asset.display_name = displayName;
      const mimeType = cleanSingleLine(entry.mime_type, 128);
      if (mimeType) asset.mime_type = mimeType;
      if (Number.isSafeInteger(entry.width) && entry.width > 0) asset.width = entry.width;
      if (Number.isSafeInteger(entry.height) && entry.height > 0) asset.height = entry.height;
      if (Number.isSafeInteger(entry.duration_ms) && entry.duration_ms > 0) asset.duration_ms = entry.duration_ms;
      if (Number.isSafeInteger(entry.bitrate_bps) && entry.bitrate_bps > 0) asset.bitrate_bps = entry.bitrate_bps;
      if (Number.isSafeInteger(entry.size_bytes) && entry.size_bytes > 0) asset.size_bytes = entry.size_bytes;
      if (Number.isSafeInteger(entry.order_index) && entry.order_index >= 0) asset.order_index = entry.order_index;
      assets.push(asset);
      if (assets.length >= 128) break;
    }
    if (assets.length) out.assets = assets;
  }

  if (Object.keys(out).length === 0) return null;
  const serializedBytes = new TextEncoder().encode(JSON.stringify(out)).length;
  if (serializedBytes > MAX_OBSERVATION_ITEM_BYTES) return null;
  return { snapshot: out, byteSize: serializedBytes };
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

function normalizeDocUrl(rawUrl) {
  if (typeof rawUrl !== "string") return null;
  try {
    return networkUrl(rawUrl).href;
  } catch {
    return null;
  }
}

/**
 * Per-tab generic media sniffer + bounded site-adapter passive observation buffer,
 * strictly scoped to `(tabId, url/documentId)` and invalidated on ANY reload or navigation.
 */
export class MediaSniffer {
  #tabs = new Map();
  #observations = new Map();
  #tabDocs = new Map();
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
      this.#api.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
        const nextUrl = normalizeDocUrl(changeInfo?.url ?? tab?.url);
        const current = this.#tabDocs.get(tabId);
        // Clear on ANY reload (`status === "loading"` even for same URL) OR any URL/SPA change.
        if (changeInfo?.status === "loading"
            || (typeof changeInfo?.url === "string" && nextUrl !== current?.url)) {
          this.clearTab(tabId);
          this.#tabDocs.set(tabId, { url: nextUrl, documentId: null });
        }
      });
    }
    if (this.#api?.webNavigation?.onCommitted?.addListener) {
      this.#api.webNavigation.onCommitted.addListener((details) => {
        if (details && Number.isSafeInteger(details.tabId) && details.frameId === 0) {
          this.clearTab(details.tabId);
          this.#tabDocs.set(details.tabId, {
            url: normalizeDocUrl(details.url),
            documentId: typeof details.documentId === "string" ? details.documentId : null
          });
        }
      });
    }
  }

  onHeadersReceived(details) {
    if (!details || !Number.isSafeInteger(details.tabId) || details.tabId < 0) return;
    if (details.statusCode && (details.statusCode < 200 || details.statusCode >= 300)) return;
    const docState = this.#tabDocs.get(details.tabId);
    const reqDocId = typeof details.documentId === "string" ? details.documentId : null;
    if (details.type === "main_frame") {
      this.clearTab(details.tabId);
      this.#tabDocs.set(details.tabId, {
        url: normalizeDocUrl(details.url),
        documentId: reqDocId
      });
      return;
    }
    // Drop late responses belonging to a superseded document on this tab.
    if (docState?.documentId && reqDocId && docState.documentId !== reqDocId) {
      return;
    }
    if (!docState && reqDocId) {
      this.#tabDocs.set(details.tabId, { url: null, documentId: reqDocId });
    } else if (docState && !docState.documentId && reqDocId) {
      docState.documentId = reqDocId;
    }
    const item = classifyMediaFromHeaders(details.url, details.responseHeaders, details.type);
    if (!item) return;
    item.documentId = reqDocId ?? docState?.documentId ?? null;
    item.pageUrl = docState?.url ?? null;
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

  recordObservation(tabId, adapterId, rawSnapshot, context = {}) {
    if (!Number.isSafeInteger(tabId) || tabId < 0 || typeof adapterId !== "string") return false;
    const sanitized = sanitizePassiveObservation(rawSnapshot);
    if (!sanitized) return false;
    const obsUrl = normalizeDocUrl(context.url);
    const obsDocId = typeof context.documentId === "string" ? context.documentId : null;
    const docState = this.#tabDocs.get(tabId);
    if (docState) {
      if ((obsDocId && docState.documentId && obsDocId !== docState.documentId)
          || (obsUrl && docState.url && obsUrl !== docState.url)) {
        this.clearTab(tabId);
        this.#tabDocs.set(tabId, { url: obsUrl, documentId: obsDocId });
      } else {
        if (!docState.url && obsUrl) docState.url = obsUrl;
        if (!docState.documentId && obsDocId) docState.documentId = obsDocId;
      }
    } else if (obsUrl || obsDocId) {
      this.#tabDocs.set(tabId, { url: obsUrl, documentId: obsDocId });
    }

    let ring = this.#observations.get(tabId);
    if (!ring) {
      ring = [];
      this.#observations.set(tabId, ring);
    }
    ring.push({
      adapterId,
      snapshot: sanitized.snapshot,
      byteSize: sanitized.byteSize,
      documentId: obsDocId ?? this.#tabDocs.get(tabId)?.documentId ?? null,
      pageUrl: obsUrl ?? this.#tabDocs.get(tabId)?.url ?? null,
      observedAtMs: Date.now()
    });
    // Enforce both per-tab count cap and strict per-tab 512 KiB byte cap.
    let totalBytes = ring.reduce((sum, entry) => sum + entry.byteSize, 0);
    while (ring.length > MAX_TAB_OBSERVATIONS || (ring.length > 1 && totalBytes > MAX_TAB_OBSERVATION_BYTES)) {
      const removed = ring.shift();
      totalBytes -= removed?.byteSize ?? 0;
    }
    this.syncBadge(tabId, "site");
    return true;
  }

  getObservations(tabId, expectedDoc = null) {
    const list = this.#observations.get(tabId) ?? [];
    if (!expectedDoc) return [...list];
    const expUrl = normalizeDocUrl(expectedDoc.url);
    const expDocId = typeof expectedDoc.documentId === "string" ? expectedDoc.documentId : null;
    return list.filter((entry) => {
      if (expDocId && entry.documentId && entry.documentId !== expDocId) return false;
      if (expUrl && entry.pageUrl && entry.pageUrl !== expUrl) return false;
      return true;
    });
  }

  getMedia(tabId, minImageDimension = this.#minImageDimension, expectedDoc = null) {
    let items = this.#tabs.get(tabId) ?? [];
    if (expectedDoc) {
      const expUrl = normalizeDocUrl(expectedDoc.url);
      const expDocId = typeof expectedDoc.documentId === "string" ? expectedDoc.documentId : null;
      items = items.filter((item) => {
        if (expDocId && item.documentId && item.documentId !== expDocId) return false;
        if (expUrl && item.pageUrl && item.pageUrl !== expUrl) return false;
        return true;
      });
    }
    return deduplicateMediaItems(items, { minImageDimension });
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
    this.#tabDocs.delete(tabId);
    updateTabBadge(this.#api, tabId, 0, "neutral");
  }
}
