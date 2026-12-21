import { observedReferences, networkUrl } from "./protocol.js";

export const DEFAULT_MIN_IMAGE_DIMENSION = 200;
export const MAX_OBSERVATION_ITEM_BYTES = 64 * 1024;
export const MAX_TAB_OBSERVATION_BYTES = 512 * 1024;
export const MAX_HLS_PLAYLIST_BYTES = 512 * 1024;
export const MAX_DEEP_SEARCH_INPUT_BYTES = 2 * 1024 * 1024;
export const MAX_DEEP_SEARCH_CANDIDATES = 128;
const MAX_TAB_ITEMS = 128;
const MAX_TAB_OBSERVATIONS = 32;
const MAX_OBSERVED_ASSET_VARIANTS = 16;
const MAX_HLS_VARIANTS = 64;
const MAX_PERSISTED_TABS = 24;
const MAX_PERSISTED_BYTES = 1024 * 1024;
export const SNIFFER_SESSION_KEY = "troveSnifferStateV1";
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
  const references = observedReferences(raw.references);
  if (references && workId) out.references = references;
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
    const profileUrl = safeHttpUrl(raw.author.profile_url);
    if (canonicalId) author.canonical_id = canonicalId;
    if (displayName) author.display_name = displayName;
    if (handle) author.handle = handle;
    if (profileUrl) author.profile_url = profileUrl;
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
      const posterUrl = safeHttpUrl(entry.poster_url);
      if (posterUrl) asset.poster_url = posterUrl;
      const thumbnailUrl = safeHttpUrl(entry.thumbnail_url);
      if (thumbnailUrl) asset.thumbnail_url = thumbnailUrl;
      if (Number.isSafeInteger(entry.width) && entry.width > 0) asset.width = entry.width;
      if (Number.isSafeInteger(entry.height) && entry.height > 0) asset.height = entry.height;
      if (Number.isSafeInteger(entry.duration_ms) && entry.duration_ms > 0) asset.duration_ms = entry.duration_ms;
      if (Number.isSafeInteger(entry.bitrate_bps) && entry.bitrate_bps > 0) asset.bitrate_bps = entry.bitrate_bps;
      if (Number.isSafeInteger(entry.size_bytes) && entry.size_bytes > 0) asset.size_bytes = entry.size_bytes;
      if (Number.isSafeInteger(entry.order_index) && entry.order_index >= 0) asset.order_index = entry.order_index;
      if (Array.isArray(entry.variants) && entry.variants.length) {
        const variants = [];
        const seenVariantIds = new Set();
        for (const rawVariant of entry.variants) {
          if (!rawVariant || typeof rawVariant !== "object" || Array.isArray(rawVariant)) continue;
          const vId = cleanSingleLine(rawVariant.id, 128);
          const vUrl = safeHttpUrl(rawVariant.url);
          const vLabel = rawVariant.label === undefined
            ? vId
            : cleanSingleLine(rawVariant.label, 64);
          if (!vId || !vLabel || !vUrl || seenVariantIds.has(vId)) continue;
          seenVariantIds.add(vId);
          const variant = { id: vId, label: vLabel, url: vUrl };
          if (Number.isSafeInteger(rawVariant.width) && rawVariant.width > 0) variant.width = rawVariant.width;
          if (Number.isSafeInteger(rawVariant.height) && rawVariant.height > 0) variant.height = rawVariant.height;
          if (Number.isSafeInteger(rawVariant.bitrate_bps) && rawVariant.bitrate_bps > 0) {
            variant.bitrate_bps = rawVariant.bitrate_bps;
          }
          if (Number.isSafeInteger(rawVariant.size_bytes) && rawVariant.size_bytes > 0) {
            variant.size_bytes = rawVariant.size_bytes;
          }
          const vMime = cleanSingleLine(rawVariant.mime_type, 128);
          if (vMime) variant.mime_type = vMime;
          variants.push(variant);
          if (variants.length >= MAX_OBSERVED_ASSET_VARIANTS) break;
        }
        if (variants.length) asset.variants = variants;
      }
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
      if (!existing.estimatedSizeBytes && item.estimatedSizeBytes) existing.estimatedSizeBytes = item.estimatedSizeBytes;
      if (!existing.segmentCount && item.segmentCount) existing.segmentCount = item.segmentCount;
      if (!existing.mimeType && item.mimeType) existing.mimeType = item.mimeType;
      if (!existing.previewUrl && item.previewUrl) existing.previewUrl = item.previewUrl;
      if (!existing.posterUrl && item.posterUrl) existing.posterUrl = item.posterUrl;
      if (!existing.thumbnailUrl && item.thumbnailUrl) existing.thumbnailUrl = item.thumbnailUrl;
      if (!existing.thumbnailSprite && item.thumbnailSprite) existing.thumbnailSprite = item.thumbnailSprite;
      if (!existing.sourceKey && item.sourceKey) existing.sourceKey = item.sourceKey;
      if (!existing.mediaExternalId && item.mediaExternalId) existing.mediaExternalId = item.mediaExternalId;
      if (!existing.media_external_id && item.media_external_id) existing.media_external_id = item.media_external_id;
      if (!existing.qualities?.length && item.qualities?.length) {
        existing.qualities = item.qualities;
        if (item.selected_quality_id) existing.selected_quality_id = item.selected_quality_id;
        if (item.selectedQualityId) existing.selectedQualityId = item.selectedQualityId;
      }
      if (!existing.displayUrl && item.displayUrl) existing.displayUrl = item.displayUrl;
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
  imported: "#078154",
  attention: "#dc2626"
});

export function updateTabBadge(api, tabId, count, tone = "media") {
  if (!Number.isSafeInteger(tabId) || tabId < 0
      || typeof api?.action?.setBadgeText !== "function") {
    return;
  }
  const text = tone === "imported" ? "✓" : count > 99 ? "99+" : count > 0 ? String(count) : "";
  try {
    void Promise.resolve(api.action.setBadgeText({ tabId, text })).catch(() => {});
    if (text && typeof api.action.setBadgeBackgroundColor === "function") {
      const color = BADGE_COLORS[tone] ?? BADGE_COLORS.media;
      void Promise.resolve(api.action.setBadgeBackgroundColor({ tabId, color })).catch(() => {});
    }
  } catch { /* Ignore closed tab badge races. */ }
}

/**
 * Normalize a page/document URL for tab and SPA route identity while preserving
 * `#fragment` (e.g. `#/work/A` vs `#/work/B`). Network media/resource URLs keep
 * using fragment-free `networkUrl()`.
 */
export function normalizePageUrl(rawUrl) {
  if (typeof rawUrl !== "string" || !rawUrl.trim()) return null;
  try {
    const parsed = new URL(rawUrl.trim());
    if (!["http:", "https:"].includes(parsed.protocol) || parsed.username || parsed.password) {
      return null;
    }
    return parsed.href;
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
  #imported = new Set();
  #observations = new Map();
  #tabDocs = new Map();
  #tabTouchedAt = new Map();
  #tabRouteGen = new Map();
  #tabObsRev = new Map();
  #removedBeforeHydration = new Set();
  #navigatedBeforeHydration = new Set();
  #minImageDimension = DEFAULT_MIN_IMAGE_DIMENSION;
  #api;
  #onSpaUrlChange;
  #onTabComplete;
  #persistDebounceMs;
  #persistTimer = null;
  #persistPendingAfterHydrate = false;
  #hydrationPromise = null;
  #hydrated = false;
  #webRequestInstalled = false;
  #tabRemovedInstalled = false;
  #tabUpdatedInstalled = false;
  #webNavInstalled = false;

  constructor(api, { onSpaUrlChange = null, onTabComplete = null, persistDebounceMs = 150 } = {}) {
    this.#api = api;
    this.#onSpaUrlChange = typeof onSpaUrlChange === "function" ? onSpaUrlChange : null;
    this.#onTabComplete = typeof onTabComplete === "function" ? onTabComplete : null;
    this.#persistDebounceMs = Number.isFinite(persistDebounceMs) && persistDebounceMs >= 0 ? persistDebounceMs : 150;
  }

  setMinImageDimension(value) {
    if (Number.isSafeInteger(value) && value >= 0 && value <= 4096) {
      this.#minImageDimension = value;
    }
  }

  get minImageDimension() {
    return this.#minImageDimension;
  }

  get isHydrated() {
    return this.#hydrated;
  }

  getTabRouteState(tabId) {
    const doc = this.#tabDocs.get(tabId) ?? null;
    return {
      generation: this.#tabRouteGen.get(tabId) ?? 0,
      url: doc?.url ?? null,
      documentId: doc?.documentId ?? null
    };
  }

  getObservationRevision(tabId) {
    return this.#tabObsRev.get(tabId) ?? 0;
  }

  #bumpTabObsRev(tabId) {
    const next = (this.#tabObsRev.get(tabId) ?? 0) + 1;
    this.#tabObsRev.set(tabId, next);
    return next;
  }

  #bumpTabRouteGen(tabId) {
    const next = (this.#tabRouteGen.get(tabId) ?? 0) + 1;
    this.#tabRouteGen.set(tabId, next);
    return next;
  }

  #markNavigated(tabId) {
    this.#bumpTabRouteGen(tabId);
    if (!this.#hydrated) {
      this.#removedBeforeHydration.delete(tabId);
      this.#navigatedBeforeHydration.add(tabId);
    }
  }

  #markRemoved(tabId) {
    this.#bumpTabRouteGen(tabId);
    if (!this.#hydrated) {
      this.#removedBeforeHydration.add(tabId);
      this.#navigatedBeforeHydration.delete(tabId);
    }
  }

  install() {
    if (!this.#webRequestInstalled && this.#api?.webRequest?.onHeadersReceived?.addListener) {
      this.#webRequestInstalled = true;
      this.#api.webRequest.onHeadersReceived.addListener(
        (details) => { this.onHeadersReceived(details); },
        { urls: ["http://*/*", "https://*/*"] },
        ["responseHeaders"]
      );
    }
    if (!this.#tabRemovedInstalled && this.#api?.tabs?.onRemoved?.addListener) {
      this.#tabRemovedInstalled = true;
      this.#api.tabs.onRemoved.addListener((tabId) => {
        this.#markRemoved(tabId);
        this.clearTab(tabId);
      });
    }
    if (!this.#tabUpdatedInstalled && this.#api?.tabs?.onUpdated?.addListener) {
      this.#tabUpdatedInstalled = true;
      this.#api.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
        const nextUrl = normalizePageUrl(changeInfo?.url ?? tab?.url);
        const current = this.#tabDocs.get(tabId);
        // Full document load or reload (`status === "loading"`) always resets tab state.
        if (changeInfo?.status === "loading") {
          this.#markNavigated(tabId);
          this.clearTab(tabId);
          this.#tabDocs.set(tabId, { url: nextUrl, documentId: null });
          return;
        }
        // SPA URL change (including `#fragment` hash routes) while document stays alive:
        // prune entries from prior routes, keep `documentId`, and notify callback.
        if (typeof changeInfo?.url === "string" && nextUrl !== current?.url) {
          this.#markNavigated(tabId);
          this.#pruneTabForSpaUrl(tabId, nextUrl, current?.documentId ?? null);
          if (this.#onSpaUrlChange && nextUrl) {
            try { this.#onSpaUrlChange(tabId, nextUrl, tab); } catch { /* Isolate callback errors. */ }
          }
          return;
        }
        if (changeInfo?.status === "complete" && nextUrl) {
          if (!current) {
            this.#tabDocs.set(tabId, { url: nextUrl, documentId: null });
          } else if (!current.url) {
            current.url = nextUrl;
          }
          if (this.#onTabComplete) {
            try { this.#onTabComplete(tabId, nextUrl, tab); } catch { /* Isolate callback errors. */ }
          }
        }
      });
    }
    if (!this.#webNavInstalled && this.#api?.webNavigation?.onCommitted?.addListener) {
      this.#webNavInstalled = true;
      this.#api.webNavigation.onCommitted.addListener((details) => {
        if (details && Number.isSafeInteger(details.tabId) && details.frameId === 0) {
          this.#markNavigated(details.tabId);
          this.clearTab(details.tabId);
          this.#tabDocs.set(details.tabId, {
            url: normalizePageUrl(details.url),
            documentId: typeof details.documentId === "string" ? details.documentId : null
          });
        }
      });
    }
  }

  #pruneTabForSpaUrl(tabId, nextUrl, documentId) {
    this.#imported.delete(tabId);
    const existingMedia = this.#tabs.get(tabId);
    if (existingMedia) {
      const keptMedia = nextUrl ? existingMedia.filter((item) => item.pageUrl === nextUrl) : [];
      if (keptMedia.length) this.#tabs.set(tabId, keptMedia);
      else this.#tabs.delete(tabId);
    }
    const existingObs = this.#observations.get(tabId);
    if (existingObs) {
      const keptObs = nextUrl ? existingObs.filter((entry) => entry.pageUrl === nextUrl) : [];
      if (keptObs.length !== existingObs.length) this.#bumpTabObsRev(tabId);
      if (keptObs.length) this.#observations.set(tabId, keptObs);
      else this.#observations.delete(tabId);
    }
    this.#tabDocs.set(tabId, { url: nextUrl, documentId });
    this.#tabTouchedAt.set(tabId, Date.now());
    this.syncBadge(tabId);
    this.#schedulePersist();
  }

  #schedulePersist() {
    if (typeof this.#api?.storage?.session?.set !== "function") return;
    if (this.#hydrationPromise !== null && !this.#hydrated) {
      this.#persistPendingAfterHydrate = true;
      return;
    }
    if (this.#persistTimer !== null) return;
    if (this.#persistDebounceMs === 0) {
      void this.flushPersistence();
      return;
    }
    this.#persistTimer = setTimeout(() => {
      this.#persistTimer = null;
      void this.flushPersistence();
    }, this.#persistDebounceMs);
  }

  async flushPersistence() {
    if (this.#persistTimer !== null) {
      clearTimeout(this.#persistTimer);
      this.#persistTimer = null;
    }
    if (typeof this.#api?.storage?.session?.set !== "function") return;
    const allTabIds = new Set([
      ...this.#tabs.keys(),
      ...this.#observations.keys()
    ]);
    const sortedTabIds = [...allTabIds]
      .sort((a, b) => (this.#tabTouchedAt.get(b) ?? 0) - (this.#tabTouchedAt.get(a) ?? 0))
      .slice(0, MAX_PERSISTED_TABS);

    const entries = [];
    for (const tabId of sortedTabIds) {
      const media = (this.#tabs.get(tabId) ?? []).slice(0, MAX_TAB_ITEMS);
      const observations = (this.#observations.get(tabId) ?? []).slice(-MAX_TAB_OBSERVATIONS);
      if (!media.length && !observations.length) continue;
      entries.push({
        tabId,
        doc: this.#tabDocs.get(tabId) ?? null,
        touchedAt: this.#tabTouchedAt.get(tabId) ?? Date.now(),
        media,
        observations
      });
    }

    const encoder = new TextEncoder();
    while (entries.length > 0) {
      const payload = { version: 1, tabs: entries };
      if (encoder.encode(JSON.stringify(payload)).byteLength <= MAX_PERSISTED_BYTES) {
        try {
          await this.#api.storage.session.set({ [SNIFFER_SESSION_KEY]: payload });
        } catch { /* Best-effort MV3 session persistence. */ }
        return;
      }
      entries.pop();
    }
    try {
      await this.#api.storage.session.set({ [SNIFFER_SESSION_KEY]: { version: 1, tabs: [] } });
    } catch { /* Best-effort MV3 session persistence. */ }
  }

  hydrate() {
    if (this.#hydrationPromise) return this.#hydrationPromise;
    this.#hydrationPromise = (async () => {
      if (typeof this.#api?.storage?.session?.get !== "function") {
        this.#hydrated = true;
        return;
      }
      try {
        const stored = await this.#api.storage.session.get(SNIFFER_SESSION_KEY);
        const payload = stored?.[SNIFFER_SESSION_KEY];
        if (!payload || payload.version !== 1 || !Array.isArray(payload.tabs)) return;
        for (const entry of payload.tabs.slice(0, MAX_PERSISTED_TABS)) {
          if (!entry || !Number.isSafeInteger(entry.tabId) || entry.tabId < 0) continue;
          const tabId = entry.tabId;
          // Never resurrect tabs closed or navigated/reloaded before hydration finished.
          if (this.#removedBeforeHydration.has(tabId) || this.#navigatedBeforeHydration.has(tabId)) {
            continue;
          }

          const persistedDoc = entry.doc && typeof entry.doc === "object"
            ? {
              url: normalizePageUrl(entry.doc.url),
              documentId: typeof entry.doc.documentId === "string" ? entry.doc.documentId : null
            }
            : null;
          const liveDoc = this.#tabDocs.get(tabId) ?? null;
          const hasLive = this.#tabs.has(tabId) || this.#observations.has(tabId) || this.#tabDocs.has(tabId);

          if (hasLive) {
            // Skip persisted state if live events belong to a different document or route.
            if (liveDoc?.documentId && persistedDoc?.documentId && liveDoc.documentId !== persistedDoc.documentId) {
              continue;
            }
            if (liveDoc?.url && persistedDoc?.url && liveDoc.url !== persistedDoc.url) {
              continue;
            }
          }

          const mergedDoc = (liveDoc || persistedDoc)
            ? {
              url: liveDoc?.url ?? persistedDoc?.url ?? null,
              documentId: liveDoc?.documentId ?? persistedDoc?.documentId ?? null
            }
            : null;
          if (mergedDoc && (mergedDoc.url || mergedDoc.documentId)) {
            this.#tabDocs.set(tabId, mergedDoc);
          }

          const matchesMergedDoc = (recDocId, recPageUrl) => {
            if (mergedDoc?.documentId && recDocId && recDocId !== mergedDoc.documentId) return false;
            if (mergedDoc?.url && recPageUrl && recPageUrl !== mergedDoc.url) return false;
            return true;
          };

          const restoredMedia = Array.isArray(entry.media) && entry.media.length
            ? entry.media.slice(0, MAX_TAB_ITEMS).map((item) => {
              if (!item || typeof item !== "object") return null;
              const pageUrl = normalizePageUrl(item.pageUrl) ?? mergedDoc?.url ?? null;
              const docId = typeof item.documentId === "string" ? item.documentId : (mergedDoc?.documentId ?? null);
              if (!matchesMergedDoc(docId, pageUrl)) return null;
              return { ...item, pageUrl, documentId: docId };
            }).filter(Boolean)
            : [];
          const liveMedia = (this.#tabs.get(tabId) ?? []).map((item) => ({
            ...item,
            pageUrl: item.pageUrl ?? mergedDoc?.url ?? null,
            documentId: item.documentId ?? mergedDoc?.documentId ?? null
          }));
          if (restoredMedia.length || liveMedia.length) {
            const combinedMedia = deduplicateMediaItems(
              [...restoredMedia, ...liveMedia],
              { minImageDimension: 0 }
            );
            if (combinedMedia.length) this.#tabs.set(tabId, combinedMedia);
          }

          const restoredObs = [];
          if (Array.isArray(entry.observations) && entry.observations.length) {
            for (const rawObs of entry.observations.slice(-MAX_TAB_OBSERVATIONS)) {
              if (!rawObs || typeof rawObs.adapterId !== "string") continue;
              const sanitized = sanitizePassiveObservation(rawObs.snapshot);
              if (!sanitized) continue;
              const obsDocId = typeof rawObs.documentId === "string" ? rawObs.documentId : (mergedDoc?.documentId ?? null);
              const obsPageUrl = normalizePageUrl(rawObs.pageUrl) ?? mergedDoc?.url ?? null;
              if (!matchesMergedDoc(obsDocId, obsPageUrl)) continue;
              restoredObs.push({
                adapterId: rawObs.adapterId,
                snapshot: sanitized.snapshot,
                byteSize: sanitized.byteSize,
                documentId: obsDocId,
                pageUrl: obsPageUrl,
                observedAtMs: Number.isFinite(rawObs.observedAtMs) ? rawObs.observedAtMs : Date.now()
              });
            }
          }
          const liveObs = (this.#observations.get(tabId) ?? []).map((obs) => ({
            ...obs,
            pageUrl: obs.pageUrl ?? mergedDoc?.url ?? null,
            documentId: obs.documentId ?? mergedDoc?.documentId ?? null
          }));
          if (restoredObs.length || liveObs.length) {
            const mergedObs = [];
            const seenKeys = new Set();
            for (const obs of [...restoredObs, ...liveObs]) {
              const key = `${obs.adapterId}|${obs.pageUrl ?? ""}|${obs.documentId ?? ""}|${JSON.stringify(obs.snapshot)}`;
              if (seenKeys.has(key)) continue;
              seenKeys.add(key);
              mergedObs.push(obs);
            }
            let totalBytes = mergedObs.reduce((sum, item) => sum + item.byteSize, 0);
            while (mergedObs.length > MAX_TAB_OBSERVATIONS
                || (mergedObs.length > 1 && totalBytes > MAX_TAB_OBSERVATION_BYTES)) {
              const removed = mergedObs.shift();
              totalBytes -= removed?.byteSize ?? 0;
            }
            if (mergedObs.length) this.#observations.set(tabId, mergedObs);
          }

          const liveTouched = this.#tabTouchedAt.get(tabId) ?? 0;
          const persistedTouched = Number.isFinite(entry.touchedAt) ? entry.touchedAt : Date.now();
          this.#tabTouchedAt.set(tabId, Math.max(liveTouched, persistedTouched));
          this.syncBadge(tabId);
          if (hasLive) this.#persistPendingAfterHydrate = true;
        }
      } catch { /* Ignore unavailable session storage. */ }
      finally {
        this.#hydrated = true;
        this.#removedBeforeHydration.clear();
        this.#navigatedBeforeHydration.clear();
        if (this.#persistPendingAfterHydrate) {
          this.#persistPendingAfterHydrate = false;
          this.#schedulePersist();
        }
      }
    })();
    return this.#hydrationPromise;
  }

  onHeadersReceived(details) {
    if (!details || !Number.isSafeInteger(details.tabId) || details.tabId < 0) return;
    if (typeof details.documentLifecycle === "string" && details.documentLifecycle !== "active") return;
    if (details.statusCode && (details.statusCode < 200 || details.statusCode >= 300)) return;
    const docState = this.#tabDocs.get(details.tabId);
    const reqDocId = typeof details.documentId === "string" ? details.documentId : null;
    const isTopFrame = details.frameId === undefined || details.frameId === 0;
    const topDocId = isTopFrame
      ? reqDocId
      : (details.parentFrameId === 0 && typeof details.parentDocumentId === "string"
        ? details.parentDocumentId : null);
    if (details.type === "main_frame") {
      this.#markNavigated(details.tabId);
      this.clearTab(details.tabId);
      this.#tabDocs.set(details.tabId, {
        url: normalizePageUrl(details.url),
        documentId: reqDocId
      });
      return;
    }
    // Drop late responses belonging to a superseded top-level document on this tab.
    // Sub-frames carry their own documentId; correlate via top-level parentDocumentId
    // when available and never overwrite docState.documentId with a sub-frame documentId.
    if (docState?.documentId && topDocId && docState.documentId !== topDocId) {
      return;
    }
    if (topDocId) {
      if (!docState) {
        this.#tabDocs.set(details.tabId, { url: null, documentId: topDocId });
      } else if (!docState.documentId) {
        docState.documentId = topDocId;
      }
    }
    const item = classifyMediaFromHeaders(details.url, details.responseHeaders, details.type);
    if (!item) return;
    item.documentId = topDocId ?? docState?.documentId ?? null;
    item.pageUrl = docState?.url ?? null;
    let list = this.#tabs.get(details.tabId);
    if (!list) {
      list = [];
      this.#tabs.set(details.tabId, list);
    }
    if (list.length >= MAX_TAB_ITEMS && !list.some((existing) => existing.url === item.url)) return;
    const merged = deduplicateMediaItems([...list, item], { minImageDimension: this.#minImageDimension });
    this.#tabs.set(details.tabId, merged);
    this.#tabTouchedAt.set(details.tabId, Date.now());
    this.syncBadge(details.tabId);
    this.#schedulePersist();
  }

  recordObservation(tabId, adapterId, rawSnapshot, context = {}) {
    if (!Number.isSafeInteger(tabId) || tabId < 0 || typeof adapterId !== "string") return false;
    const sanitized = sanitizePassiveObservation(rawSnapshot);
    if (!sanitized) return false;
    const obsUrl = normalizePageUrl(context.url);
    const obsDocId = typeof context.documentId === "string" ? context.documentId : null;
    const docState = this.#tabDocs.get(tabId);
    if (docState) {
      if ((obsDocId && docState.documentId && obsDocId !== docState.documentId)
          || (obsUrl && docState.url && obsUrl !== docState.url)) {
        this.#markNavigated(tabId);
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
    const effectiveDocId = obsDocId ?? this.#tabDocs.get(tabId)?.documentId ?? null;
    const effectivePageUrl = obsUrl ?? this.#tabDocs.get(tabId)?.url ?? null;
    const serializedKey = JSON.stringify(sanitized.snapshot);
    const existingDup = ring.find((entry) => (
      entry.adapterId === adapterId
      && entry.pageUrl === effectivePageUrl
      && entry.documentId === effectiveDocId
      && JSON.stringify(entry.snapshot) === serializedKey
    ));
    if (existingDup) {
      existingDup.observedAtMs = Date.now();
    } else {
      ring.push({
        adapterId,
        snapshot: sanitized.snapshot,
        byteSize: sanitized.byteSize,
        documentId: effectiveDocId,
        pageUrl: effectivePageUrl,
        observedAtMs: Date.now()
      });
      this.#bumpTabObsRev(tabId);
    }
    // Enforce both per-tab count cap and strict per-tab 512 KiB byte cap.
    let totalBytes = ring.reduce((sum, entry) => sum + entry.byteSize, 0);
    while (ring.length > MAX_TAB_OBSERVATIONS || (ring.length > 1 && totalBytes > MAX_TAB_OBSERVATION_BYTES)) {
      const removed = ring.shift();
      totalBytes -= removed?.byteSize ?? 0;
    }
    this.#tabTouchedAt.set(tabId, Date.now());
    this.syncBadge(tabId, "site");
    this.#schedulePersist();
    return true;
  }

  getObservations(tabId, expectedDoc = null) {
    const list = this.#observations.get(tabId) ?? [];
    if (!expectedDoc) return [...list];
    const expUrl = normalizePageUrl(expectedDoc.url);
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
      const expUrl = normalizePageUrl(expectedDoc.url);
      const expDocId = typeof expectedDoc.documentId === "string" ? expectedDoc.documentId : null;
      items = items.filter((item) => {
        if (expDocId && item.documentId && item.documentId !== expDocId) return false;
        if (expUrl && item.pageUrl && item.pageUrl !== expUrl) return false;
        return true;
      });
    }
    return deduplicateMediaItems(items, { minImageDimension });
  }

  markImported(tabId, value) {
    if (value) this.#imported.add(tabId);
    else if (!this.#imported.delete(tabId)) return;
    this.syncBadge(tabId);
  }

  badge(tabId, count, tone) {
    updateTabBadge(this.#api, tabId, count, this.#imported.has(tabId) ? "imported" : tone);
  }

  syncBadge(tabId, toneOverride) {
    const mediaCount = this.getMedia(tabId).length;
    const obs = this.#observations.get(tabId) ?? [];
    const obsAssetCount = obs.reduce((acc, entry) => acc + (entry.snapshot?.assets?.length ?? 0), 0);
    const total = Math.max(mediaCount, obsAssetCount);
    const tone = toneOverride ?? (obs.length > 0 ? "site" : "media");
    this.badge(tabId, total, tone);
  }

  clearTab(tabId) {
    this.#imported.delete(tabId);
    const hadObs = this.#observations.has(tabId);
    const hadData = this.#tabs.has(tabId) || hadObs;
    this.#tabs.delete(tabId);
    this.#observations.delete(tabId);
    this.#tabDocs.delete(tabId);
    this.#tabTouchedAt.delete(tabId);
    if (hadObs) this.#bumpTabObsRev(tabId);
    updateTabBadge(this.#api, tabId, 0, "neutral");
    if (hadData) this.#schedulePersist();
  }
}

function parseHlsAttributes(raw) {
  const attrs = {};
  let i = 0;
  const len = raw.length;
  while (i < len) {
    while (i < len && (raw[i] === "," || raw[i] === " " || raw[i] === "\t")) i += 1;
    const eq = raw.indexOf("=", i);
    if (eq < 0) break;
    const key = raw.slice(i, eq).trim().toUpperCase();
    i = eq + 1;
    let value = "";
    if (raw[i] === "\"") {
      i += 1;
      const start = i;
      while (i < len && raw[i] !== "\"") i += 1;
      value = raw.slice(start, i);
      if (raw[i] === "\"") i += 1;
      while (i < len && raw[i] !== ",") i += 1;
    } else {
      const comma = raw.indexOf(",", i);
      if (comma < 0) {
        value = raw.slice(i).trim();
        i = len;
      } else {
        value = raw.slice(i, comma).trim();
        i = comma + 1;
      }
    }
    if (key) attrs[key] = value;
  }
  return attrs;
}

function formatHlsVariantLabel(width, height, bandwidthBps, videoRange, index) {
  const parts = [];
  if (height) parts.push(`${height}p`);
  else if (width) parts.push(`${width}w`);
  if (videoRange && videoRange.toUpperCase() !== "SDR") {
    parts.push(videoRange.toUpperCase() === "PQ" || videoRange.toUpperCase() === "HLG" ? `HDR(${videoRange.toUpperCase()})` : videoRange.toUpperCase());
  }
  if (bandwidthBps > 0) {
    parts.push(bandwidthBps >= 1_000_000
      ? `${(bandwidthBps / 1_000_000).toFixed(1)}Mbps`
      : `${Math.round(bandwidthBps / 1000)}kbps`);
  }
  return parts.length ? parts.join(" · ") : `Variant ${index + 1}`;
}

function resolvePlaylistUrl(rawUri, baseUrl) {
  if (typeof rawUri !== "string" || !rawUri.trim()) return null;
  try {
    const resolved = baseUrl ? new URL(rawUri.trim(), baseUrl).href : rawUri.trim();
    return networkUrl(resolved).href;
  } catch {
    return null;
  }
}

/**
 * Pure, deterministic HLS (.m3u8) playlist parser strictly bounded to <= 512 KiB.
 * Supports Master playlists (`#EXT-X-STREAM-INF` with BANDWIDTH/RESOLUTION/CODECS/VIDEO-RANGE)
 * and Media playlists (`#EXTINF` duration, segment count, and estimated byte size
 * `Math.round(totalDurationSec * bandwidth / 8)`).
 */
export function parseHlsPlaylist(text, baseUrl, options = {}) {
  if (typeof text !== "string" || !text.trim()) return null;
  const byteLength = new TextEncoder().encode(text).length;
  if (byteLength > MAX_HLS_PLAYLIST_BYTES) return null;

  const cleaned = text.replace(/^\uFEFF/, "");
  const lines = cleaned.split(/\r?\n/).map((line) => line.trim()).filter((line) => line.length > 0);
  if (!lines.length || lines[0] !== "#EXTM3U") return null;

  const explicitBandwidth = typeof options === "number"
    ? options
    : (Number.isFinite(options?.bandwidthBps) ? options.bandwidthBps : null);

  const variants = [];
  let pendingStreamInf = null;
  let totalDurationSec = 0;
  let segmentCount = 0;
  let targetDurationSec = null;
  let playlistBitrateBps = null;
  let totalByteRangeBytes = 0;
  let hasEndList = false;

  for (const line of lines) {
    if (line.startsWith("#EXT-X-STREAM-INF:")) {
      pendingStreamInf = parseHlsAttributes(line.slice("#EXT-X-STREAM-INF:".length));
      continue;
    }
    if (pendingStreamInf && !line.startsWith("#")) {
      if (variants.length < MAX_HLS_VARIANTS) {
        const href = resolvePlaylistUrl(line, baseUrl);
        if (href) {
          const bandwidth = Number.parseInt(pendingStreamInf.BANDWIDTH ?? "", 10);
          const avgBandwidth = Number.parseInt(pendingStreamInf["AVERAGE-BANDWIDTH"] ?? "", 10);
          const bitrateBps = Number.isSafeInteger(bandwidth) && bandwidth > 0
            ? bandwidth
            : (Number.isSafeInteger(avgBandwidth) && avgBandwidth > 0 ? avgBandwidth : undefined);
          let width;
          let height;
          if (typeof pendingStreamInf.RESOLUTION === "string") {
            const match = pendingStreamInf.RESOLUTION.match(/^(\d+)x(\d+)$/i);
            if (match) {
              const w = Number.parseInt(match[1], 10);
              const h = Number.parseInt(match[2], 10);
              if (Number.isSafeInteger(w) && w > 0 && Number.isSafeInteger(h) && h > 0) {
                width = w;
                height = h;
              }
            }
          }
          const codecs = cleanSingleLine(pendingStreamInf.CODECS, 128) ?? undefined;
          const videoRange = cleanSingleLine(pendingStreamInf["VIDEO-RANGE"], 32) ?? undefined;
          const frameRateRaw = Number.parseFloat(pendingStreamInf["FRAME-RATE"] ?? "");
          const frameRate = Number.isFinite(frameRateRaw) && frameRateRaw > 0 ? frameRateRaw : undefined;
          const idx = variants.length;
          const variant = {
            id: `hls-v${idx + 1}`,
            label: formatHlsVariantLabel(width, height, bitrateBps ?? 0, videoRange, idx),
            url: href,
            kind: "video",
            format: "application/vnd.apple.mpegurl"
          };
          if (bitrateBps !== undefined) variant.bitrate_bps = bitrateBps;
          if (Number.isSafeInteger(avgBandwidth) && avgBandwidth > 0) variant.average_bitrate_bps = avgBandwidth;
          if (width !== undefined) variant.width = width;
          if (height !== undefined) variant.height = height;
          if (codecs !== undefined) variant.codecs = codecs;
          if (videoRange !== undefined) variant.video_range = videoRange;
          if (frameRate !== undefined) variant.frame_rate = frameRate;
          variants.push(variant);
        }
      }
      pendingStreamInf = null;
      continue;
    }
    if (line.startsWith("#EXTINF:")) {
      const durStr = line.slice("#EXTINF:".length).split(",")[0].trim();
      const dur = Number.parseFloat(durStr);
      if (Number.isFinite(dur) && dur > 0) {
        totalDurationSec += dur;
        segmentCount += 1;
      }
      continue;
    }
    if (line.startsWith("#EXT-X-TARGETDURATION:")) {
      const target = Number.parseFloat(line.slice("#EXT-X-TARGETDURATION:".length).trim());
      if (Number.isFinite(target) && target > 0) targetDurationSec = target;
      continue;
    }
    if (line.startsWith("#EXT-X-BITRATE:")) {
      const kbps = Number.parseFloat(line.slice("#EXT-X-BITRATE:".length).trim());
      if (Number.isFinite(kbps) && kbps > 0) playlistBitrateBps = Math.round(kbps * 1000);
      continue;
    }
    if (line.startsWith("#EXT-X-BYTERANGE:")) {
      const bytes = Number.parseInt(line.slice("#EXT-X-BYTERANGE:".length).split("@")[0].trim(), 10);
      if (Number.isSafeInteger(bytes) && bytes > 0) totalByteRangeBytes += bytes;
      continue;
    }
    if (line === "#EXT-X-ENDLIST") {
      hasEndList = true;
    }
  }

  if (variants.length > 0) {
    return {
      type: "master",
      variants,
      totalDurationSec: null,
      durationMs: null,
      segmentCount: 0,
      bandwidthBps: null,
      estimatedSizeBytes: null,
      targetDurationSec,
      isLive: false
    };
  }

  if (segmentCount > 0) {
    const roundedDuration = Math.round(totalDurationSec * 1000) / 1000;
    const effectiveBandwidth = (Number.isFinite(explicitBandwidth) && explicitBandwidth > 0)
      ? explicitBandwidth
      : playlistBitrateBps;
    const estimatedSizeBytes = (effectiveBandwidth && effectiveBandwidth > 0 && roundedDuration > 0)
      ? Math.round((roundedDuration * effectiveBandwidth) / 8)
      : (totalByteRangeBytes > 0 ? totalByteRangeBytes : null);
    return {
      type: "media",
      variants: [],
      totalDurationSec: roundedDuration,
      durationMs: Math.round(roundedDuration * 1000),
      segmentCount,
      bandwidthBps: effectiveBandwidth ?? null,
      estimatedSizeBytes,
      targetDurationSec,
      isLive: !hasEndList
    };
  }

  return null;
}

const MAX_DEEP_SEARCH_TOKEN_CHARS = 4096;

function parseIpv4Octets(hostname) {
  const parts = hostname.split(".");
  if (parts.length !== 4) return null;
  const out = [];
  for (const part of parts) {
    if (!/^\d{1,3}$/.test(part)) return null;
    const n = Number(part);
    if (!Number.isInteger(n) || n < 0 || n > 255) return null;
    out.push(n);
  }
  return out;
}

function isPrivateOrReservedIpv4(octets) {
  const [a, b, c] = octets;
  if (a === 0 || a === 10 || a === 127 || a >= 224) return true;
  if (a === 100 && b >= 64 && b <= 127) return true; // CGNAT 100.64.0.0/10
  if (a === 169 && b === 254) return true; // Link-local & cloud metadata 169.254.0.0/16
  if (a === 172 && b >= 16 && b <= 31) return true; // RFC1918 172.16.0.0/12
  if (a === 192 && b === 168) return true; // RFC1918 192.168.0.0/16
  if (a === 192 && b === 0 && (c === 0 || c === 2)) return true; // IETF / TEST-NET-1
  if (a === 198 && (b === 18 || b === 19)) return true; // Benchmark 198.18.0.0/15
  if (a === 198 && b === 51 && c === 100) return true; // TEST-NET-2
  if (a === 203 && b === 0 && c === 113) return true; // TEST-NET-3
  return false;
}

function parseIpv6Hextets(rawHost) {
  const host = rawHost.startsWith("[") && rawHost.endsWith("]") ? rawHost.slice(1, -1) : rawHost;
  if (!host.includes(":")) return null;
  const zoneIdx = host.indexOf("%");
  const clean = zoneIdx >= 0 ? host.slice(0, zoneIdx) : host;
  const halves = clean.split("::");
  if (halves.length > 2) return null;

  const parseSide = (side) => {
    if (!side) return [];
    const parts = side.split(":");
    const out = [];
    for (let i = 0; i < parts.length; i++) {
      const part = parts[i];
      if (part.includes(".")) {
        if (i !== parts.length - 1) return null;
        const ipv4 = parseIpv4Octets(part);
        if (!ipv4) return null;
        out.push((ipv4[0] << 8) | ipv4[1], (ipv4[2] << 8) | ipv4[3]);
      } else {
        if (!/^[0-9a-f]{1,4}$/i.test(part)) return null;
        out.push(Number.parseInt(part, 16));
      }
    }
    return out;
  };

  const left = parseSide(halves[0]);
  if (!left) return null;
  if (halves.length === 1) {
    return left.length === 8 ? left : null;
  }
  const right = parseSide(halves[1]);
  if (!right) return null;
  const missing = 8 - (left.length + right.length);
  if (missing < 1) return null;
  return [...left, ...new Array(missing).fill(0), ...right];
}

function isLoopbackHostname(rawHostname) {
  const host = rawHostname.toLowerCase().replace(/^\[|\]$/g, "").replace(/\.+$/, "");
  if (!host) return false;
  if (host === "localhost" || host.endsWith(".localhost") || host === "ip6-localhost" || host === "ip6-loopback") {
    return true;
  }
  const v4 = parseIpv4Octets(host);
  if (v4) return v4[0] === 127;
  const v6 = parseIpv6Hextets(host);
  if (v6) {
    if (v6.slice(0, 7).every((x) => x === 0) && v6[7] === 1) return true;
    // IPv4-mapped ::ffff:127.0.0.0/104
    if (v6.slice(0, 5).every((x) => x === 0) && v6[5] === 0xffff) {
      return ((v6[6] >> 8) & 0xff) === 127;
    }
  }
  return false;
}

function isPrivateOrReservedHostname(rawHostname) {
  const host = rawHostname.toLowerCase().replace(/^\[|\]$/g, "").replace(/\.+$/, "");
  if (!host) return true;
  if (isLoopbackHostname(host)) return true;
  if (
    host === "metadata"
    || host === "instance-data"
    || host === "metadata.google.internal"
    || host.endsWith(".local")
    || host.endsWith(".internal")
    || host.endsWith(".home.arpa")
    || host.endsWith(".localdomain")
  ) {
    return true;
  }
  if (host.includes(":")) {
    const v6 = parseIpv6Hextets(host);
    if (!v6) return true;
    // Unspecified ::
    if (v6.every((x) => x === 0)) return true;
    // IPv4-mapped ::ffff:0:0/96, IPv4-compatible ::/96, or NAT64 64:ff9b::/96
    const isMapped = v6.slice(0, 5).every((x) => x === 0) && (v6[5] === 0xffff || v6[5] === 0);
    const isNat64 = v6[0] === 0x0064 && v6[1] === 0xff9b && v6.slice(2, 6).every((x) => x === 0);
    if (isMapped || isNat64) {
      const embeddedV4 = [(v6[6] >> 8) & 0xff, v6[6] & 0xff, (v6[7] >> 8) & 0xff, v6[7] & 0xff];
      return isPrivateOrReservedIpv4(embeddedV4);
    }
    if ((v6[0] & 0xfe00) === 0xfc00) return true; // fc00::/7 ULA
    if ((v6[0] & 0xffc0) === 0xfe80) return true; // fe80::/10 link-local
    if ((v6[0] & 0xffc0) === 0xfec0) return true; // fec0::/10 site-local
    if ((v6[0] & 0xff00) === 0xff00) return true; // ff00::/8 multicast
    if (v6[0] === 0x2001 && v6[1] === 0x0db8) return true; // 2001:db8::/32 doc
    return false;
  }
  const v4 = parseIpv4Octets(host);
  if (v4) return isPrivateOrReservedIpv4(v4);
  // Single-label bare hostnames (no dot) target local/intranet DNS and must be rejected.
  if (!host.includes(".")) return true;
  return false;
}

/**
 * Validates whether an HLS playlist/variant/redirect destination URL is allowed
 * for background probing. Rejects non-HTTPS, credentials-in-URL, loopback,
 * RFC1918 private networks, link-local/metadata IPs, ULA IPv6, and internal
 * hostnames unless `allowLoopback: true` is explicitly opted in for loopback test fixtures.
 */
export function isAllowedHlsProbeUrl(rawUrl, { allowLoopback = false } = {}) {
  if (typeof rawUrl !== "string" || !rawUrl.trim()) return false;
  let url;
  try {
    url = networkUrl(rawUrl);
  } catch {
    return false;
  }
  if (url.username || url.password) return false;
  const host = url.hostname;
  if (!host) return false;
  if (allowLoopback && isLoopbackHostname(host)) {
    return url.protocol === "http:" || url.protocol === "https:";
  }
  if (url.protocol !== "https:") return false;
  return !isPrivateOrReservedHostname(host);
}

const DEEP_SEARCH_MEDIA_EXTS = Object.freeze({
  ".mp4": { kind: "video", mimeType: "video/mp4", sourceKind: "direct_file" },
  ".webm": { kind: "video", mimeType: "video/webm", sourceKind: "direct_file" },
  ".mkv": { kind: "video", mimeType: "video/x-matroska", sourceKind: "direct_file" },
  ".mov": { kind: "video", mimeType: "video/quicktime", sourceKind: "direct_file" },
  ".m3u8": { kind: "video", mimeType: "application/vnd.apple.mpegurl", sourceKind: "hls_manifest" },
  ".m4a": { kind: "audio", mimeType: "audio/mp4", sourceKind: "direct_file" },
  ".mp3": { kind: "audio", mimeType: "audio/mpeg", sourceKind: "direct_file" },
  ".flac": { kind: "audio", mimeType: "audio/flac", sourceKind: "direct_file" },
  ".jpg": { kind: "image", mimeType: "image/jpeg", sourceKind: "direct_file" },
  ".jpeg": { kind: "image", mimeType: "image/jpeg", sourceKind: "direct_file" },
  ".png": { kind: "image", mimeType: "image/png", sourceKind: "direct_file" },
  ".webp": { kind: "image", mimeType: "image/webp", sourceKind: "direct_file" },
  ".avif": { kind: "image", mimeType: "image/avif", sourceKind: "direct_file" }
});

const DEEP_SEARCH_EXT_NEEDLES = Object.freeze(Object.keys(DEEP_SEARCH_MEDIA_EXTS));

function tokenMayHaveMediaExt(token) {
  const lower = token.toLowerCase();
  for (const ext of DEEP_SEARCH_EXT_NEEDLES) {
    if (lower.includes(ext)) return true;
  }
  return false;
}

function classifyDeepSearchUrl(rawCandidate, pageUrl) {
  if (typeof rawCandidate !== "string" || rawCandidate.length > MAX_DEEP_SEARCH_TOKEN_CHARS) return null;
  if (!tokenMayHaveMediaExt(rawCandidate)) return null;
  let cleaned = rawCandidate
    .replace(/\\u002[fF]/g, "/")
    .replace(/\\u0026/g, "&")
    .replace(/\\u003[dD]/g, "=")
    .replace(/\\\//g, "/")
    .replace(/&amp;/g, "&")
    .trim();
  // Trim trailing punctuation/quotes accidentally matched in scripts.
  cleaned = cleaned.replace(/['"`),;>\]}]+$/, "");
  if (!cleaned || cleaned.length > MAX_DEEP_SEARCH_TOKEN_CHARS) return null;
  let url;
  try {
    const resolved = pageUrl ? new URL(cleaned, pageUrl).href : cleaned;
    url = networkUrl(resolved);
  } catch {
    return null;
  }
  const lowerPath = url.pathname.toLowerCase();
  const dotIdx = lowerPath.lastIndexOf(".");
  if (dotIdx < 0) return null;
  const ext = lowerPath.slice(dotIdx);
  const spec = DEEP_SEARCH_MEDIA_EXTS[ext];
  if (!spec) return null;
  const seg = url.pathname.split("/").filter(Boolean).pop();
  let displayName = `${spec.kind}-file`;
  if (seg) {
    try { displayName = decodeURIComponent(seg).slice(0, 120); } catch { displayName = seg.slice(0, 120); }
  }
  return {
    href: url.href,
    displayUrl: desensitizeUrl(url.href),
    previewUrl: spec.sourceKind === "hls_manifest" ? undefined : url.href,
    displayName,
    kind: spec.kind,
    mimeType: spec.mimeType,
    sourceKind: spec.sourceKind
  };
}

function normalizeDeepSearchSources(sources) {
  if (!sources) return [];
  if (typeof sources === "string") return [sources];
  if (Array.isArray(sources)) {
    return sources
      .map((entry) => (typeof entry === "string" ? entry : (typeof entry?.text === "string" ? entry.text : "")))
      .filter(Boolean);
  }
  if (typeof sources === "object") {
    const out = [];
    for (const key of ["scripts", "jsonBlocks", "dataAttributes", "inlineTexts"]) {
      if (Array.isArray(sources[key])) {
        for (const item of sources[key]) {
          if (typeof item === "string" && item) out.push(item);
        }
      }
    }
    return out;
  }
  return [];
}

function isUrlTokenDelimiter(ch) {
  return (
    ch === " " || ch === "\t" || ch === "\n" || ch === "\r" || ch === "\f"
    || ch === "\"" || ch === "'" || ch === "`" || ch === "<" || ch === ">"
    || ch === "{" || ch === "}" || ch === "(" || ch === ")" || ch === "[" || ch === "]"
    || ch === "," || ch === ";"
  );
}

function matchHttpSchemePrefix(text, index) {
  const c0 = text.charCodeAt(index);
  if (c0 !== 104 && c0 !== 72) return null; // 'h' | 'H'
  const head = text.slice(index, index + 22).toLowerCase();
  if (head.startsWith("https://") || head.startsWith("http://")) return { escaped: false };
  if (head.startsWith("https:\\/\\/") || head.startsWith("http:\\/\\/")) return { escaped: true };
  if (head.startsWith("https:\\u002f\\u002f") || head.startsWith("http:\\u002f\\u002f")) return { escaped: true };
  return null;
}

function scanTokenEnd(text, start, allowBackslash) {
  const limit = Math.min(text.length, start + MAX_DEEP_SEARCH_TOKEN_CHARS);
  let i = start;
  while (i < limit) {
    const ch = text[i];
    if (isUrlTokenDelimiter(ch)) break;
    if (ch === "\\") {
      if (!allowBackslash) break;
      const next = text[i + 1];
      // Stop on escaped quotes or newlines inside JSON/JS strings.
      if (next === "\"" || next === "'" || next === "n" || next === "r" || next === "t") break;
    }
    i += 1;
  }
  return i;
}

/**
 * Pure, strictly bounded, linear-time O(N) on-demand deep-search scanner (`<= 2 MiB` input,
 * `<= 128` new candidates, `<= 4096` chars per token). Enforces byte budget BEFORE allocating
 * UTF-8 buffers and uses a delimiter-bounded single-pass scanner with zero backtracking regexes.
 */
export function extractDeepSearchCandidates(sources, pageUrl, existingUrls = []) {
  const seen = new Set();
  for (const raw of existingUrls ?? []) {
    if (typeof raw !== "string") continue;
    try {
      const normalized = pageUrl ? networkUrl(new URL(raw, pageUrl).href).href : networkUrl(raw).href;
      seen.add(normalized);
    } catch { /* ignore invalid existing URL */ }
  }

  const encoder = new TextEncoder();
  const chunks = normalizeDeepSearchSources(sources);
  let remainingBytes = MAX_DEEP_SEARCH_INPUT_BYTES;
  const candidates = [];

  const tryAdd = (raw) => {
    if (candidates.length >= MAX_DEEP_SEARCH_CANDIDATES) return;
    const item = classifyDeepSearchUrl(raw, pageUrl);
    if (!item || seen.has(item.href)) return;
    seen.add(item.href);
    candidates.push({
      id: `deep-${candidates.length + 1}-${item.href}`,
      url: item.href,
      displayUrl: item.displayUrl,
      previewUrl: item.previewUrl,
      displayName: item.displayName,
      kind: item.kind,
      mimeType: item.mimeType,
      sourceKind: item.sourceKind,
      sourceKey: null,
      deepSearch: true
    });
  };

  for (const chunk of chunks) {
    if (remainingBytes <= 0 || candidates.length >= MAX_DEEP_SEARCH_CANDIDATES) break;
    // Slice raw string BEFORE UTF-8 encoding so huge inline scripts never allocate multi-MiB buffers.
    const prefix = chunk.length > remainingBytes ? chunk.slice(0, remainingBytes) : chunk;
    const buf = new Uint8Array(Math.min(remainingBytes, Math.max(1, prefix.length * 3)));
    const { read, written } = encoder.encodeInto(prefix, buf);
    const text = read < prefix.length ? prefix.slice(0, read) : prefix;
    remainingBytes = (read < prefix.length || chunk.length > remainingBytes)
      ? 0
      : Math.max(0, remainingBytes - written);

    // Fast path: bare URL string (e.g. from a data-* attribute), never raw JSON/HTML blobs.
    if (text.length <= MAX_DEEP_SEARCH_TOKEN_CHARS
        && !/[\s"'{}<>]/.test(text)
        && /^(?:https?:\/\/|\/\/|\/|\.\.?\/)/i.test(text)) {
      tryAdd(text);
    }

    const len = text.length;
    let i = 0;
    while (i < len && candidates.length < MAX_DEEP_SEARCH_CANDIDATES) {
      const ch = text[i];

      // 1) Absolute http(s) URL (plain or JSON-escaped).
      if (ch === "h" || ch === "H") {
        const scheme = matchHttpSchemePrefix(text, i);
        if (scheme) {
          const end = scanTokenEnd(text, i, scheme.escaped);
          if (end > i + 8) {
            tryAdd(text.slice(i, end));
          }
          i = Math.max(i + 1, end);
          continue;
        }
      }

      // 2) Protocol-relative URL (`//cdn.example/video.mp4`), never preceded by scheme `:` or `\`.
      if (ch === "/" && i + 1 < len && text[i + 1] === "/") {
        const prev = i > 0 ? text[i - 1] : "";
        if (prev !== ":" && prev !== "\\" && prev !== "/") {
          const end = scanTokenEnd(text, i, false);
          if (end > i + 4) {
            tryAdd(text.slice(i, end));
          }
          i = Math.max(i + 2, end);
          continue;
        }
      }

      // 3) Quoted relative path (`"/media/clip.mp4"`, `"./a.m3u8"`, `"../b.webp"`) when `pageUrl` is set.
      if (pageUrl && (ch === "\"" || ch === "'")) {
        const next = text[i + 1];
        const isRelStart = next === "/"
          || (next === "." && (text[i + 2] === "/" || (text[i + 2] === "." && text[i + 3] === "/")));
        if (isRelStart) {
          const closeLimit = Math.min(len, i + 1 + MAX_DEEP_SEARCH_TOKEN_CHARS);
          let j = i + 1;
          let valid = true;
          while (j < closeLimit && text[j] !== ch) {
            const c = text[j];
            if (c === " " || c === "\t" || c === "\n" || c === "\r" || c === "<" || c === ">" || c === "\\") {
              valid = false;
              break;
            }
            j += 1;
          }
          if (valid && j < closeLimit && text[j] === ch && j > i + 2) {
            tryAdd(text.slice(i + 1, j));
            i = j + 1;
            continue;
          }
          // Skip past checked segment so repeated quoted prefixes cannot degrade runtime.
          i = Math.max(i + 1, j);
          continue;
        }
      }

      i += 1;
    }
  }

  return candidates;
}
