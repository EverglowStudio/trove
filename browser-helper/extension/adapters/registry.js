import { observedReferences, networkUrl, pageUrl } from "../protocol.js";
import { registerPageAdapter, resetPageAdapters } from "../page-capture.js";

const ADAPTER_ID = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const PROVIDER_ID = /^[A-Za-z0-9._-]{1,64}$/;
const SAFE_ID = /^[A-Za-z0-9._:-]{1,128}$/;
const SNAPSHOT_SCHEMA_ID = /^[a-z][a-z0-9_.-]{0,63}$/;
const TAG_MODES = new Set(["all", "any"]);
const ALLOWED_VIEW_MODES = new Set(["grid", "list"]);
const ALLOWED_PREVIEW_RESOURCE_TYPES = new Set(["image", "media", "xmlhttprequest"]);
const ALLOWED_MEDIA_KINDS = new Set(["image", "video", "audio", "file"]);
const ALLOWED_OBSERVED_ASSET_KINDS = new Set(["image", "video", "audio", "animation", "document", "other", "file"]);
const ALLOWED_SOURCE_KINDS = new Set(["api_spec", "direct_file", "hls_manifest", "active_playback", "dom"]);
const MAX_CAPTURE_ITEMS = 128;
const MAX_ITEM_QUALITIES = 32;
const MAX_RELAY_LINKS = 32;
const MAX_RELAY_REQUESTS = 32;
const MAX_RELAY_INPUT_JSON_BYTES = 16 * 1024;
const MAX_OBSERVED_SNAPSHOT_BYTES = 128 * 1024;
export const MAX_PREVIEW_HEADER_RULES = 32;
const MAX_PREVIEW_URL_FILTER_CHARS = 256;

const siteAdapters = new Map();

function cleanSingleLine(value, maxChars) {
  if (typeof value !== "string") return null;
  const cleaned = value.replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ").replace(/\s+/g, " ").trim();
  if (!cleaned) return null;
  return Array.from(cleaned).slice(0, maxChars).join("");
}

function cleanMultiline(value, maxChars) {
  if (typeof value !== "string") return null;
  const cleaned = value.replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g, "").trim();
  if (!cleaned) return null;
  return Array.from(cleaned).slice(0, maxChars).join("");
}

function safeHttpUrl(raw) {
  if (typeof raw !== "string" || !raw.trim()) return null;
  try {
    return networkUrl(raw.trim()).href;
  } catch {
    return null;
  }
}

function positiveInt(value) {
  return Number.isSafeInteger(value) && value > 0 ? value : undefined;
}

export function sanitizeThumbnailSprite(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const url = safeHttpUrl(raw.url);
  if (!url) return undefined;
  const { x, y, width, height } = raw;
  if (!Number.isFinite(x) || x < 0 || x > 1_000_000) return undefined;
  if (!Number.isFinite(y) || y < 0 || y > 1_000_000) return undefined;
  if (!Number.isFinite(width) || width <= 0 || width > 16_384) return undefined;
  if (!Number.isFinite(height) || height <= 0 || height > 16_384) return undefined;
  return { url, x, y, width, height };
}

function sanitizePreviewReferer(raw) {
  if (typeof raw !== "string" || !raw || /[\u0000-\u0020\u007f-\u009f]/.test(raw)) return null;
  let url;
  try {
    url = new URL(raw);
  } catch {
    return null;
  }
  if (url.protocol !== "https:") return null;
  if (url.username || url.password || url.search || url.hash) return null;
  if (url.pathname !== "/") return null;
  const canonical = `${url.origin}/`;
  if (raw !== canonical) return null;
  return canonical;
}

const ASCII_PRINTABLE_NO_WS = /^[\x21-\x7e]+$/;
const VALID_PREVIEW_HOST_RE = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})$/i;

/**
 * Strictly validate a declarativeNetRequest `urlFilter` for extension-only
 * preview Referer rules:
 * - Strictly ASCII printable (`[\x21-\x7e]+`, <= 256 chars, no spaces/controls/non-ASCII)
 * - Strictly anchored to an explicit non-wildcard FQDN host via either:
 *   `||<host>/...`, `||<host>^...`, `||<host>:<port>/...`, or `https://<host>(:<port>)?/...`
 *   (never unanchored, path-only, plaintext `http://`, IP literal, or `*` host).
 */
export function sanitizePreviewUrlFilter(raw) {
  if (typeof raw !== "string" || raw.length === 0 || raw.length > MAX_PREVIEW_URL_FILTER_CHARS) {
    return null;
  }
  if (!ASCII_PRINTABLE_NO_WS.test(raw)) return null;

  let match = null;
  if (raw.startsWith("||")) {
    match = raw.match(/^\|\|([^/:^?*@#]+)(?::(\d{1,5}))?([/^].*)$/);
  } else if (raw.startsWith("https://")) {
    match = raw.match(/^https:\/\/([^/:^?*@#]+)(?::(\d{1,5}))?(\/.*)$/);
  } else {
    return null;
  }
  if (!match) return null;
  const [, host, portStr] = match;
  if (!host || host.length > 253 || !VALID_PREVIEW_HOST_RE.test(host)) return null;
  if (portStr !== undefined) {
    const port = Number(portStr);
    if (!Number.isSafeInteger(port) || port < 1 || port > 65535) return null;
  }
  return raw;
}

function sanitizePreviewHeaderRule(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  if (typeof raw.id !== "string" || !ADAPTER_ID.test(raw.id)) return null;
  const urlFilter = sanitizePreviewUrlFilter(raw.urlFilter);
  if (!urlFilter) return null;
  if (!Array.isArray(raw.resourceTypes) || raw.resourceTypes.length === 0) return null;
  const resourceTypes = [];
  const seenTypes = new Set();
  for (const rt of raw.resourceTypes) {
    if (typeof rt !== "string" || !ALLOWED_PREVIEW_RESOURCE_TYPES.has(rt)) return null;
    if (!seenTypes.has(rt)) {
      seenTypes.add(rt);
      resourceTypes.push(rt);
    }
  }
  const referer = sanitizePreviewReferer(raw.referer);
  if (!referer) return null;
  return Object.freeze({
    id: raw.id,
    urlFilter,
    resourceTypes: Object.freeze(resourceTypes),
    referer
  });
}

export function isSubscribableAuthor(author) {
  if (!author || typeof author !== "object" || Array.isArray(author)) return false;
  if (typeof author.provider !== "string" || !PROVIDER_ID.test(author.provider) || author.provider === "browser") {
    return false;
  }
  const hasCanonicalId = typeof author.canonical_creator_id === "string"
    && author.canonical_creator_id.trim().length > 0;
  const hasHandle = typeof author.handle === "string"
    && author.handle.trim().length > 0;
  return hasCanonicalId || hasHandle;
}

function sanitizeAuthorDescriptor(raw, adapter) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const fallbackProvider = adapter?.provider ?? "browser";
  const provider = typeof raw.provider === "string" && PROVIDER_ID.test(raw.provider)
    ? raw.provider : fallbackProvider;
  const canonicalId = typeof raw.canonical_creator_id === "string" && raw.canonical_creator_id.trim().length > 0
    ? raw.canonical_creator_id.trim() : null;
  const handle = typeof raw.handle === "string" && raw.handle.trim().length > 0
    ? raw.handle.trim().slice(0, 128) : null;
  const displayName = typeof raw.display_name === "string" && raw.display_name.trim().length > 0
    ? raw.display_name.replace(/[\u0000-\u001f\u007f-\u009f]/g, " ").trim().slice(0, 256)
    : (handle ?? canonicalId ?? provider);
  const prefillTags = cleanTagList(raw.prefill_tags);
  const candidateTags = cleanTagList(raw.candidate_tags ?? raw.candidateTags);
  const supportsTags = Boolean(raw.supports_tags);
  const defaultTagMode = TAG_MODES.has(raw.default_tag_mode) ? raw.default_tag_mode : "all";
  const out = {
    adapter_id: adapter?.id ?? provider,
    provider,
    canonical_creator_id: canonicalId,
    handle,
    display_name: displayName,
    prefill_tags: prefillTags,
    supports_tags: supportsTags,
    default_tag_mode: defaultTagMode,
    needs_refresh_for_id: Boolean(raw.needs_refresh_for_id)
  };
  const compactFlag = raw.compactByDefault ?? raw.compact_by_default;
  if (typeof compactFlag === "boolean") {
    out.compactByDefault = compactFlag;
  }
  if (candidateTags.length > 0) {
    out.candidate_tags = candidateTags;
  }
  return Object.freeze(out);
}

function cleanTagList(tags) {
  if (!Array.isArray(tags)) return [];
  const seen = new Set();
  const out = [];
  for (const raw of tags) {
    const trimmed = cleanSingleLine(raw, 128);
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push(trimmed);
    if (out.length >= 64) break;
  }
  return out;
}

/**
 * Select the default quality variant for a media item using the fixed priority:
 * 1) explicit `selectedQualityId`
 * 2) entry with `is_original: true` (highest height/bitrate if multiple)
 * 3) highest `height`, tie-broken by highest `bitrate_bps`
 * 4) first entry
 */
export function selectDefaultQuality(qualities, selectedQualityId = null) {
  if (!Array.isArray(qualities) || !qualities.length) return null;
  if (typeof selectedQualityId === "string" && selectedQualityId) {
    const exact = qualities.find((q) => q && q.id === selectedQualityId);
    if (exact) return exact;
  }
  const rank = (a, b) => {
    const ha = Number.isFinite(a?.height) && a.height > 0 ? a.height : 0;
    const hb = Number.isFinite(b?.height) && b.height > 0 ? b.height : 0;
    if (hb !== ha) return hb - ha;
    const ba = Number.isFinite(a?.bitrate_bps) && a.bitrate_bps > 0 ? a.bitrate_bps : 0;
    const bb = Number.isFinite(b?.bitrate_bps) && b.bitrate_bps > 0 ? b.bitrate_bps : 0;
    return bb - ba;
  };
  const originals = qualities.filter((q) => q?.is_original === true);
  if (originals.length) {
    return [...originals].sort(rank)[0];
  }
  const hasResolutionOrBitrate = qualities.some(
    (q) => (Number.isFinite(q?.height) && q.height > 0) || (Number.isFinite(q?.bitrate_bps) && q.bitrate_bps > 0)
  );
  if (hasResolutionOrBitrate) {
    return [...qualities].sort(rank)[0];
  }
  return qualities[0];
}

function sanitizePageMetadata(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
  const out = {};
  const title = cleanSingleLine(raw.title, 1024);
  if (title) out.title = title;
  const author = cleanSingleLine(raw.author, 512);
  if (author) out.author = author;
  const summary = cleanMultiline(raw.summary, 4096);
  if (summary) out.summary = summary;
  const publishedAt = cleanSingleLine(raw.published_at, 64);
  if (publishedAt && /^[\x21-\x7e]{4,64}$/.test(publishedAt)) out.published_at = publishedAt;
  const tags = cleanTagList(raw.tags);
  if (tags.length) out.tags = tags;
  const canonicalUrl = safeHttpUrl(raw.canonical_url);
  if (canonicalUrl) out.canonical_url = canonicalUrl;
  return out;
}

function sanitizeQualities(rawQualities) {
  if (!Array.isArray(rawQualities) || !rawQualities.length) return [];
  const seen = new Set();
  const out = [];
  for (const raw of rawQualities) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) continue;
    const id = cleanSingleLine(raw.id, 128);
    const label = cleanSingleLine(raw.label, 64);
    const url = safeHttpUrl(raw.url);
    if (!id || !label || !url || seen.has(id)) continue;
    seen.add(id);
    const entry = { id, label, url };
    const bitrate = positiveInt(raw.bitrate_bps);
    if (bitrate !== undefined) entry.bitrate_bps = bitrate;
    const width = positiveInt(raw.width);
    if (width !== undefined) entry.width = width;
    const height = positiveInt(raw.height);
    if (height !== undefined) entry.height = height;
    const sizeBytes = positiveInt(raw.size_bytes);
    if (sizeBytes !== undefined) entry.size_bytes = sizeBytes;
    if (raw.is_original === true) entry.is_original = true;
    if (ALLOWED_MEDIA_KINDS.has(raw.kind)) entry.kind = raw.kind;
    const format = cleanSingleLine(raw.format, 128);
    if (format) entry.format = format;
    const sourceKey = cleanSingleLine(raw.source_key ?? raw.sourceKey, 512);
    if (sourceKey) entry.source_key = sourceKey;
    const mediaId = cleanSingleLine(raw.media_external_id ?? raw.mediaExternalId, 512);
    if (mediaId) entry.media_external_id = mediaId;
    out.push(entry);
    if (out.length >= MAX_ITEM_QUALITIES) break;
  }
  return out;
}

function sanitizeHeaderList(headers) {
  if (headers === undefined || headers === null) return { ok: true, headers: [] };
  if (!Array.isArray(headers) || headers.length > 32) return { ok: false };
  const out = [];
  for (const h of headers) {
    if (!h || typeof h !== "object" || Array.isArray(h)) return { ok: false };
    if (typeof h.name !== "string" || typeof h.value !== "string") return { ok: false };
    const name = h.name.trim().toLowerCase();
    if (!name || name.length > 128 || !/^[a-z0-9-]+$/.test(name)) return { ok: false };
    if (/[\r\n\0]/.test(h.value) || h.value.length > 8192) return { ok: false };
    out.push({ name, value: h.value });
  }
  return { ok: true, headers: out };
}

/**
 * Strictly verify that a reusable link's prebuilt `capture` envelope is bound
 * ONLY to the exact single `approvedUrl` the user approved, is non-expired,
 * carries clean headers, and matches the relay/browser provider contract.
 */
export function validateReusableLinkCapture(capture, approvedUrl, { expectedProvider = null, now = Date.now(), checkExpiry = true } = {}) {
  if (!capture || typeof capture !== "object" || Array.isArray(capture)) {
    return { ok: false, reason: "invalid_capture" };
  }
  const canonicalLinkUrl = safeHttpUrl(approvedUrl);
  if (!canonicalLinkUrl) return { ok: false, reason: "invalid_link_url" };
  if (capture.version !== 1) return { ok: false, reason: "invalid_capture_version" };
  if (typeof capture.provider !== "string" || !PROVIDER_ID.test(capture.provider)) {
    return { ok: false, reason: "invalid_capture_provider" };
  }
  if (expectedProvider) {
    const bareExpected = expectedProvider.replace(/^trove\./, "");
    const allowedProviders = new Set([expectedProvider, bareExpected, "browser"]);
    if (!allowedProviders.has(capture.provider)) {
      return { ok: false, reason: "provider_mismatch" };
    }
  }
  if (checkExpiry) {
    if (!Number.isSafeInteger(capture.expires_at_ms) || capture.expires_at_ms <= now) {
      return { ok: false, reason: "capture_expired" };
    }
  } else if (capture.expires_at_ms !== undefined && !Number.isSafeInteger(capture.expires_at_ms)) {
    return { ok: false, reason: "invalid_expiry" };
  }
  if (!capture.page || typeof capture.page !== "object" || Array.isArray(capture.page)) {
    return { ok: false, reason: "invalid_page" };
  }
  const canonicalPageUrl = safeHttpUrl(capture.page.url);
  if (!canonicalPageUrl) return { ok: false, reason: "invalid_page_url" };
  const pageHeaders = sanitizeHeaderList(capture.page.headers);
  if (!pageHeaders.ok) return { ok: false, reason: "invalid_page_headers" };

  if (!Array.isArray(capture.media) || capture.media.length !== 1) {
    return { ok: false, reason: "media_count_mismatch" };
  }
  const single = capture.media[0];
  if (!single || typeof single !== "object" || Array.isArray(single)) {
    return { ok: false, reason: "invalid_media" };
  }
  const canonicalMediaUrl = safeHttpUrl(single.url);
  if (!canonicalMediaUrl || canonicalMediaUrl !== canonicalLinkUrl) {
    return { ok: false, reason: "media_url_mismatch" };
  }
  const mediaHeaders = sanitizeHeaderList(single.headers);
  if (!mediaHeaders.ok) return { ok: false, reason: "invalid_media_headers" };
  const mediaOrigin = new URL(canonicalMediaUrl).origin;
  const pageOrigin = new URL(canonicalPageUrl).origin;
  const hasAuthHeader = mediaHeaders.headers.some((h) => h.name === "cookie" || h.name === "authorization");
  if (hasAuthHeader && mediaOrigin !== pageOrigin) {
    return { ok: false, reason: "cross_origin_auth_header" };
  }
  return { ok: true, capture };
}

function sanitizeRelayConfig(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  if (typeof raw.provider !== "string" || !PROVIDER_ID.test(raw.provider)) return null;
  const label = cleanSingleLine(raw.label, 128) ?? raw.provider;

  const reusableLinks = [];
  if (Array.isArray(raw.reusable_links)) {
    const seen = new Set();
    for (const entry of raw.reusable_links) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const id = cleanSingleLine(entry.id, 128);
      const linkLabel = cleanSingleLine(entry.label, 256);
      const url = safeHttpUrl(entry.url);
      if (!id || !linkLabel || !url || seen.has(id)) continue;
      let validatedCapture;
      if (entry.capture !== undefined && entry.capture !== null) {
        const checked = validateReusableLinkCapture(entry.capture, url, {
          expectedProvider: raw.provider,
          checkExpiry: false
        });
        if (!checked.ok) continue;
        validatedCapture = checked.capture;
      }
      seen.add(id);
      const item = { id, label: linkLabel, url };
      if (entry.route_mode === "direct") item.route_mode = "direct";
      const expiresAtMs = positiveInt(entry.expires_at_ms);
      if (expiresAtMs !== undefined) item.expires_at_ms = expiresAtMs;
      const sizeBytes = positiveInt(entry.size_bytes);
      if (sizeBytes !== undefined) item.size_bytes = sizeBytes;
      const workExtId = cleanSingleLine(entry.work_external_id, 512);
      if (workExtId) item.work_external_id = workExtId;
      const mediaExtId = cleanSingleLine(entry.media_external_id, 512);
      if (mediaExtId) item.media_external_id = mediaExtId;
      if (validatedCapture) item.capture = validatedCapture;
      reusableLinks.push(item);
      if (reusableLinks.length >= MAX_RELAY_LINKS) break;
    }
  }

  const requests = [];
  if (Array.isArray(raw.requests)) {
    const seen = new Set();
    const encoder = new TextEncoder();
    for (const entry of raw.requests) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const id = cleanSingleLine(entry.id, 128);
      const reqLabel = cleanSingleLine(entry.label, 256);
      const target = cleanSingleLine(entry.target, 4096);
      const actionKind = typeof entry.action_kind === "string" && SAFE_ID.test(entry.action_kind)
        ? entry.action_kind : null;
      if (!id || !reqLabel || !target || !actionKind || seen.has(id)) continue;
      const readJsonField = (val) => {
        if (val === undefined || val === null) return { ok: true, value: undefined };
        if (typeof val !== "string") return { ok: false };
        if (encoder.encode(val).byteLength > MAX_RELAY_INPUT_JSON_BYTES) return { ok: false };
        try { JSON.parse(val); } catch { return { ok: false }; }
        return { ok: true, value: val };
      };
      const inputJson = readJsonField(entry.input_json);
      const selectionJson = readJsonField(entry.selection_json);
      if (!inputJson.ok || !selectionJson.ok) continue;
      seen.add(id);
      const req = { id, label: reqLabel, target, action_kind: actionKind };
      if (selectionJson.value !== undefined) req.selection_json = selectionJson.value;
      if (inputJson.value !== undefined) req.input_json = inputJson.value;
      const sourceLabel = cleanSingleLine(entry.source_label, 256);
      if (sourceLabel) req.source_label = sourceLabel;
      const workExtId = cleanSingleLine(entry.work_external_id, 512);
      if (workExtId) req.work_external_id = workExtId;
      if (typeof entry.account_id === "string" && SAFE_ID.test(entry.account_id)) {
        req.account_id = entry.account_id;
      }
      if (typeof entry.origin_provider === "string" && PROVIDER_ID.test(entry.origin_provider)) {
        req.origin_provider = entry.origin_provider;
      }
      if (typeof entry.origin_account_id === "string" && SAFE_ID.test(entry.origin_account_id)) {
        req.origin_account_id = entry.origin_account_id;
      }
      const originSourceTarget = cleanSingleLine(entry.origin_source_target, 4096);
      if (originSourceTarget) req.origin_source_target = originSourceTarget;
      const selectedKey = cleanSingleLine(entry.selected_key, 4096);
      if (selectedKey) req.selected_key = selectedKey;
      const routeMode = cleanSingleLine(entry.route_mode, 128);
      if (routeMode) req.route_mode = routeMode;
      for (const [nameKey, verKey] of [
        ["source_format_name", "source_format_version"],
        ["selection_format_name", "selection_format_version"],
        ["selected_ref_format_name", "selected_ref_format_version"],
        ["format_name", "format_version"]
      ]) {
        const fn = cleanSingleLine(entry[nameKey], 128);
        if (fn) {
          req[nameKey] = fn;
          const fv = positiveInt(entry[verKey]);
          if (fv !== undefined) req[verKey] = fv;
        }
      }
      requests.push(req);
      if (requests.length >= MAX_RELAY_REQUESTS) break;
    }
  }

  if (!reusableLinks.length && !requests.length) return null;
  const out = { provider: raw.provider, label };
  if (reusableLinks.length) out.reusable_links = reusableLinks;
  if (requests.length) out.requests = requests;
  if (raw.import_on_click === true && requests.length && requests.every((req) =>
    req.origin_provider && req.origin_source_target && req.origin_source_target === req.work_external_id
    && req.selected_key === req.target && req.selection_json
  )) out.import_on_click = true;
  return out;
}

function sanitizeCaptureItem(raw, index) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const qualities = sanitizeQualities(raw.qualities);
  const defaultVariant = selectDefaultQuality(qualities, raw.selected_quality_id ?? raw.selectedQualityId ?? null);
  const url = safeHttpUrl(defaultVariant?.url ?? raw.url);
  if (!url) return null;
  const id = cleanSingleLine(raw.id, 256) ?? `item-${index + 1}`;
  const kind = ALLOWED_MEDIA_KINDS.has(defaultVariant?.kind ?? raw.kind)
    ? (defaultVariant?.kind ?? raw.kind)
    : "file";
  const sourceKind = ALLOWED_SOURCE_KINDS.has(raw.sourceKind ?? raw.source_kind)
    ? (raw.sourceKind ?? raw.source_kind)
    : (new URL(url).pathname.toLowerCase().endsWith(".m3u8") ? "hls_manifest" : "direct_file");
  const displayName = cleanSingleLine(raw.displayName ?? raw.display_name, 256) ?? id;
  // An API image can identify a page or collection, with a separate thumbnail.
  const canPreviewSource = sourceKind !== "hls_manifest" && !(sourceKind === "api_spec" && kind === "image");
  const previewUrl = safeHttpUrl(raw.previewUrl ?? raw.preview_url)
    ?? (canPreviewSource ? url : undefined);
  // Preserve item's own base source key independently of the default quality variant's source_key.
  const baseSourceKey = cleanSingleLine(raw.base_source_key ?? raw.baseSourceKey ?? raw.sourceKey ?? raw.source_key, 512) ?? null;
  const sourceKey = cleanSingleLine(defaultVariant?.source_key, 512) ?? baseSourceKey;
  const mediaExternalId = cleanSingleLine(raw.media_external_id ?? raw.mediaExternalId, 512) ?? null;
  const mimeType = cleanSingleLine(defaultVariant?.format ?? raw.mimeType ?? raw.mime_type, 128) ?? undefined;
  const width = defaultVariant?.width ?? positiveInt(raw.width);
  const height = defaultVariant?.height ?? positiveInt(raw.height);
  const durationMs = positiveInt(raw.durationMs ?? raw.duration_ms);
  const bitrateBps = defaultVariant?.bitrate_bps ?? positiveInt(raw.bitrateBps ?? raw.bitrate_bps);
  const sizeBytes = defaultVariant?.size_bytes ?? positiveInt(raw.sizeBytes ?? raw.size_bytes);
  const estimatedSizeBytes = positiveInt(raw.estimatedSizeBytes ?? raw.estimated_size_bytes);
  const posterUrl = safeHttpUrl(raw.posterUrl ?? raw.poster_url) ?? undefined;
  const thumbnailUrl = safeHttpUrl(raw.thumbnailUrl ?? raw.thumbnail_url) ?? undefined;
  const thumbnailSprite = sanitizeThumbnailSprite(raw.thumbnailSprite ?? raw.thumbnail_sprite);

  const item = {
    id,
    url,
    previewUrl,
    displayName,
    kind,
    mimeType,
    width,
    height,
    durationMs,
    bitrateBps,
    sizeBytes,
    sourceKind,
    sourceKey,
    baseSourceKey,
    base_source_key: baseSourceKey,
    mediaExternalId,
    media_external_id: mediaExternalId
  };
  const workId = cleanSingleLine(raw.workExternalId ?? raw.work_external_id, 512);
  if (workId) item.workExternalId = workId;
  if (estimatedSizeBytes !== undefined) item.estimatedSizeBytes = estimatedSizeBytes;
  if (posterUrl !== undefined) item.posterUrl = posterUrl;
  if (thumbnailUrl !== undefined) item.thumbnailUrl = thumbnailUrl;
  if (thumbnailSprite !== undefined) item.thumbnailSprite = thumbnailSprite;
  if (qualities.length) {
    item.qualities = qualities;
    item.selected_quality_id = defaultVariant.id;
    item.selectedQualityId = defaultVariant.id;
  }
  return item;
}

function sanitizeObservedAssetList(rawList, hasRustSchema) {
  if (!Array.isArray(rawList) || !rawList.length) return [];
  const assets = [];
  const seenIds = new Set();
  for (const entry of rawList) {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
    const assetId = cleanSingleLine(entry.asset_id, 256);
    const url = safeHttpUrl(entry.url);
    if (!assetId || !url || seenIds.has(assetId)) continue;
    seenIds.add(assetId);
    let kind = ALLOWED_OBSERVED_ASSET_KINDS.has(entry.kind) ? entry.kind : (hasRustSchema ? "other" : "file");
    if (hasRustSchema && kind === "file") kind = "other";
    const asset = { asset_id: assetId, kind, url };
    const displayName = cleanSingleLine(entry.display_name, 512);
    if (displayName) asset.display_name = displayName;
    const mimeType = cleanSingleLine(entry.mime_type, 128);
    if (mimeType) asset.mime_type = mimeType;
    const width = positiveInt(entry.width);
    if (width !== undefined) asset.width = width;
    const height = positiveInt(entry.height);
    if (height !== undefined) asset.height = height;
    const durationMs = positiveInt(entry.duration_ms);
    if (durationMs !== undefined) asset.duration_ms = durationMs;
    const bitrateBps = positiveInt(entry.bitrate_bps);
    if (bitrateBps !== undefined) asset.bitrate_bps = bitrateBps;
    const sizeBytes = positiveInt(entry.size_bytes);
    if (sizeBytes !== undefined) asset.size_bytes = sizeBytes;
    if (Number.isSafeInteger(entry.index) && entry.index >= 0) asset.index = entry.index;
    if (Number.isSafeInteger(entry.order_index) && entry.order_index >= 0) asset.order_index = entry.order_index;
    assets.push(asset);
    if (assets.length >= MAX_CAPTURE_ITEMS) break;
  }
  return assets;
}

/**
 * Sanitize and size-bound `observedSnapshot` while preserving Rust
 * `trove-browser-contract::ObservedSnapshot` (`work_snapshot_v1`) fields intact
 * (`schema`, `work_id`, `canonical_url`, `author: { id, display_name, handle, profile_url }`,
 * `title`, `body`, `published_at`, `tags`, `assets`), and stripping unallowlisted/secret keys.
 */
function sanitizeObservedSnapshot(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const out = {};
  const hasRustSchema = typeof raw.schema === "string" && SNAPSHOT_SCHEMA_ID.test(raw.schema);
  if (hasRustSchema) {
    out.schema = raw.schema;
  }
  if (Number.isSafeInteger(raw.schema_version) && raw.schema_version >= 1 && raw.schema_version <= 10) {
    out.schema_version = raw.schema_version;
  }
  const workId = cleanSingleLine(raw.work_id, 256);
  if (workId) out.work_id = workId;
  const references = observedReferences(raw.references);
  if (references && workId) out.references = references;
  const canonicalUrl = safeHttpUrl(raw.canonical_url);
  if (canonicalUrl) out.canonical_url = canonicalUrl;
  if (raw.author && typeof raw.author === "object" && !Array.isArray(raw.author)) {
    const author = {};
    const id = cleanSingleLine(raw.author.id, 256);
    if (id) author.id = id;
    const canonicalId = cleanSingleLine(raw.author.canonical_id, 256);
    if (canonicalId) author.canonical_id = canonicalId;
    const displayName = cleanSingleLine(raw.author.display_name, 256);
    if (displayName) author.display_name = displayName;
    const handle = cleanSingleLine(raw.author.handle, 128);
    if (handle) author.handle = handle;
    const profileUrl = safeHttpUrl(raw.author.profile_url);
    if (profileUrl) author.profile_url = profileUrl;
    if (Object.keys(author).length) out.author = author;
  }
  const title = cleanSingleLine(raw.title, 1024);
  if (title) out.title = title;
  const body = cleanMultiline(raw.body, 16 * 1024);
  if (body) out.body = body;
  const summary = cleanMultiline(raw.summary, 16 * 1024);
  if (summary) out.summary = summary;
  const publishedAt = cleanSingleLine(raw.published_at, 64);
  if (publishedAt && /^[\x21-\x7e]{4,64}$/.test(publishedAt)) out.published_at = publishedAt;
  const tags = cleanTagList(raw.tags);
  if (tags.length) out.tags = tags;
  const assets = sanitizeObservedAssetList(raw.assets, hasRustSchema);
  if (assets.length) out.assets = assets;
  if (Array.isArray(raw.media)) {
    const media = sanitizeObservedAssetList(raw.media, hasRustSchema);
    if (media.length) out.media = media;
  }
  if (!Object.keys(out).length) return null;
  if (new TextEncoder().encode(JSON.stringify(out)).byteLength > MAX_OBSERVED_SNAPSHOT_BYTES) {
    return null;
  }
  return out;
}

/**
 * Sanitize and validate a site adapter's `extractCapture` descriptor, allowing
 * `qualities`, `selected_quality_id`, `relay`, `work_external_id`, `media_external_id`,
 * and `page_metadata` through safely while stripping unallowlisted fields & invalid URLs.
 */
export function sanitizeCaptureDescriptor(raw, defaults = {}) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const provider = typeof raw.provider === "string" && PROVIDER_ID.test(raw.provider)
    ? raw.provider
    : (typeof defaults.captureProvider === "string" && PROVIDER_ID.test(defaults.captureProvider)
      ? defaults.captureProvider : "browser");
  const viewKind = cleanSingleLine(raw.viewKind ?? raw.view_kind, 64) ?? "work_detail";
  const routeModeLabel = cleanSingleLine(raw.routeModeLabel ?? raw.route_mode_label, 64) ?? "站点观测";
  const refreshHint = cleanSingleLine(raw.refreshHint ?? raw.refresh_hint, 256) ?? null;
  const workExternalId = cleanSingleLine(raw.work_external_id ?? raw.workExternalId, 512) ?? null;
  const pageMetadata = sanitizePageMetadata(raw.page_metadata ?? raw.pageMetadata);
  const rawObserved = raw.observedSnapshot ?? raw.observed_snapshot;
  const observedSnapshot = rawObserved ? sanitizeObservedSnapshot(rawObserved) : null;
  const items = [];
  if (Array.isArray(raw.items)) {
    for (let i = 0; i < raw.items.length && items.length < MAX_CAPTURE_ITEMS; i++) {
      const sanitized = sanitizeCaptureItem(raw.items[i], i);
      if (sanitized) items.push(sanitized);
    }
  }
  const relay = sanitizeRelayConfig(raw.relay);
  const rawViewMode = raw.preferredViewMode ?? raw.preferred_view_mode ?? defaults.preferredViewMode ?? null;
  const preferredViewMode = ALLOWED_VIEW_MODES.has(rawViewMode) ? rawViewMode : undefined;
  const rawAuthor = raw.author
    ? sanitizeAuthorDescriptor(raw.author, {
      id: defaults.adapterId ?? provider,
      provider: defaults.provider ?? provider
    })
    : null;
  const author = isSubscribableAuthor(rawAuthor) ? rawAuthor : null;

  const descriptor = {
    provider,
    viewKind,
    routeModeLabel,
    refreshHint,
    workExternalId,
    work_external_id: workExternalId,
    pageMetadata,
    page_metadata: pageMetadata,
    observedSnapshot,
    items
  };
  if (preferredViewMode) descriptor.preferredViewMode = preferredViewMode;
  // One gallery option can represent more pages than fit in the picker.
  // Preserve its display scope only when the option survived sanitization.
  if (viewKind === "gallery" && workExternalId && raw.fullGalleryItemId === workExternalId
      && !observedSnapshot && typeof raw.buildCapture === "function"
      && items.filter((item) => item.id === workExternalId).length === 1) {
    descriptor.fullGalleryItemId = workExternalId;
    const total = positiveInt(raw.totalPageCount);
    if (total && total >= items.length - 1) descriptor.totalPageCount = total;
  }
  if (raw.route_mode === "direct") descriptor.route_mode = "direct";
  if (author) descriptor.author = author;
  if (relay) descriptor.relay = relay;
  if (typeof raw.buildCapture === "function") descriptor.buildCapture = raw.buildCapture;
  return descriptor;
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
 * - `preferredViewMode?`: `"grid" | "list"`
 * - `previewHeaderRules?`: Array of `{ id, urlFilter, resourceTypes, referer }` (extension-only preview Referer rules)
 * - `matchesUrl(url: URL): boolean`
 * - `resolveAuthor?(url: URL, context?: { observedAuthor?: object, domSnapshot?: object, descriptor?: object }): AuthorDescriptor | null`
 * - `extractCapture?(context: { tabId, url, domSnapshot, observedSnapshots, sniffedMedia }): Promise<CaptureDescriptor | null> | CaptureDescriptor | null`
 * - `importStatus?`: authorized HTTPS patterns, isolated scanner and work identity parser.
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
  if (adapter.preferredViewMode !== undefined && adapter.preferredViewMode !== null
      && !ALLOWED_VIEW_MODES.has(adapter.preferredViewMode)) {
    throw new Error("Site adapter preferredViewMode must be \"grid\" or \"list\".");
  }
  if (adapter.previewHeaderRules !== undefined && !Array.isArray(adapter.previewHeaderRules)) {
    throw new Error("Site adapter previewHeaderRules must be an array.");
  }
  const status = adapter.importStatus;
  if (status !== undefined && (!status || !Array.isArray(status.matches) || !status.matches.length
      || !status.matches.every((pattern) => /^https:\/\/(?:\*\.)?(?:[a-z0-9-]+\.)+[a-z]{2,}\/\*$/.test(pattern))
      || !/^observers\/[a-z0-9-]+\.js$/.test(status.script) || typeof status.identify !== "function")) {
    throw new Error("Invalid import status configuration.");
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
  const preferredViewMode = ALLOWED_VIEW_MODES.has(adapter.preferredViewMode)
    ? adapter.preferredViewMode : null;
  const previewHeaderRules = Array.isArray(adapter.previewHeaderRules)
    ? Object.freeze(adapter.previewHeaderRules.map(sanitizePreviewHeaderRule).filter(Boolean))
    : Object.freeze([]);
  const rawExtract = adapter.extractCapture ?? null;
  const wrappedExtract = rawExtract
    ? async (context) => {
      const raw = await rawExtract(context);
      return sanitizeCaptureDescriptor(raw, {
        adapterId: adapter.id,
        provider: adapter.provider,
        captureProvider,
        preferredViewMode
      });
    }
    : null;
  const normalized = Object.freeze({
    id: adapter.id,
    provider: adapter.provider,
    captureProvider,
    preferredViewMode,
    previewHeaderRules,
    matchesUrl: adapter.matchesUrl,
    resolveAuthor: adapter.resolveAuthor ?? null,
    extractCapture: wrappedExtract,
    refreshWorkOnSubmit: adapter.refreshWorkOnSubmit === true,
    importStatus: status ? Object.freeze({ ...status, matches: Object.freeze([...status.matches]) }) : null,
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
  try { url = pageUrl(rawUrl); } catch { return null; }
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
  try { url = pageUrl(rawUrl); } catch { return null; }
  let raw;
  try { raw = adapter.resolveAuthor(url, context); } catch { return null; }
  const normalized = sanitizeAuthorDescriptor(raw, adapter);
  return isSubscribableAuthor(normalized) ? normalized : null;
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

/**
 * Collect strictly validated declarative preview `Referer` rules across all
 * registered site adapters, deduplicated by rule `id` and capped at 32 rules.
 */
export function collectPreviewHeaderRules() {
  const rules = [];
  const seenIds = new Set();
  for (const adapter of siteAdapters.values()) {
    const rawRules = adapter.previewHeaderRules;
    if (!Array.isArray(rawRules) || !rawRules.length) continue;
    for (const rawRule of rawRules) {
      if (rules.length >= MAX_PREVIEW_HEADER_RULES) return rules;
      const sanitized = sanitizePreviewHeaderRule(rawRule);
      if (!sanitized || seenIds.has(sanitized.id)) continue;
      seenIds.add(sanitized.id);
      rules.push(Object.freeze({
        adapterId: adapter.id,
        provider: adapter.provider,
        ...sanitized
      }));
    }
  }
  return rules;
}
