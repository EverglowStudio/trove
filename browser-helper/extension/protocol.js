import { uuidv7 } from "./uuidv7.js";
export const ENDPOINT = "http://127.0.0.1:19281/v1/browser/captures";
export const MAX_MEDIA = 128;
export const MAX_CAPTURE_BYTES = 512 * 1024;
export const MAX_WATCH_BINDINGS = 16;

// Page identity retains the full browser URL. Network locators omit fragments.
export function pageUrl(value) {
  if (typeof value !== "string" || new TextEncoder().encode(value).length > 16 * 1024
      || /[\u0000-\u001f\u007f-\u009f]/.test(value)) throw new Error("Invalid page URL.");
  const url = new URL(value);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) {
    throw new Error("Choose a complete HTTP media file.");
  }
  return url;
}

export function networkUrl(value) {
  const url = pageUrl(value);
  url.hash = "";
  return url;
}

// This is only the wire envelope. Rust owns stable IDs, validation and task policy.
export function prepareCapture(snapshot, media, headers, id = uuidv7(), now = Date.now(), pageHeaders = [], options = {}) {
  const provider = typeof options?.provider === "string" && options.provider ? options.provider : "browser";
  const hasObserved = Boolean(options?.observed_snapshot);
  if ((!hasObserved && media.length === 0) || media.length > MAX_MEDIA) throw new Error("Choose 1–128 files.");
  const capture = {
    version: 1, capture_id: id, provider, captured_at_ms: now, expires_at_ms: now + 300_000,
    page: { url: pageUrl(snapshot.url).href, title: snapshot.title,
      source_key: provider === "browser" ? null : (snapshot.source_key ?? null),
      headers: { origin: networkUrl(snapshot.url).origin, values: pageHeaders } },
    media: media.map((item, index) => ({
      url: networkUrl(item.url).href, display_name: item.display_name,
      source_key: provider === "browser" ? null : (item.source_key ?? null),
      headers: { origin: networkUrl(item.url).origin, values: headers[index] ?? [] }
    }))
  };
  const pageMetadata = options?.page_metadata ?? snapshot.page_metadata;
  if (pageMetadata && typeof pageMetadata === "object" && Object.keys(pageMetadata).length > 0) {
    capture.page_metadata = pageMetadata;
  }
  const selectedAssetIds = options?.selected_asset_ids;
  if (Array.isArray(selectedAssetIds) && selectedAssetIds.length > 0) {
    capture.selected_asset_ids = [...new Set(selectedAssetIds)];
  }
  if (hasObserved && provider !== "browser") {
    capture.observed_snapshot = options.observed_snapshot;
  }
  if (new TextEncoder().encode(JSON.stringify(capture)).length > MAX_CAPTURE_BYTES) {
    throw new Error("The selection is too large. Select fewer files.");
  }
  return capture;
}

export async function boundedJson(response) {
  if (!response.body) throw new Error("No helper response.");
  const reader = response.body.getReader();
  let size = 0;
  const chunks = [];
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > 32 * 1024) throw new Error("Helper response exceeds its budget.");
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.length; }
  return JSON.parse(new TextDecoder().decode(bytes));
}

export async function submitCapture(capture, token, signal, endpoint = ENDPOINT) {
  const response = await fetch(endpoint, {
    method: "POST", redirect: "error", credentials: "omit", cache: "no-store", signal,
    headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
    body: JSON.stringify(capture)
  });
  if (!response.ok) {
    await response.body?.cancel();
    const descriptions = {
      400: "The capture format is not supported.", 401: "Authorization or capture expired. Reconnect and capture again.",
      403: "The helper rejected this extension or credential origin.",
      409: "This capture was already used. Check the existing handoff.",
      413: "The selection exceeds the capture budget.", 429: "The helper inbox is full. Try after earlier captures expire."
    };
    throw Object.assign(new Error(descriptions[response.status] ?? "The helper could not receive this capture."),
      { status: response.status });
  }
  const receipt = await boundedJson(response);
  return validateCaptureReceipt(receipt, capture.capture_id, capture.expires_at_ms, capture.media.length);
}

export function validateCaptureReceipt(value, id, expiresAt, count) {
  const fields = ["version", "capture_id", "page_id", "media_ids", "expires_at_ms", "state"];
  if (!value || typeof value !== "object" || Array.isArray(value)
      || Object.keys(value).length !== fields.length || !fields.every((field) => Object.hasOwn(value, field))
      || value.version !== 1 || value.capture_id !== id
      || typeof value.page_id !== "string" || !/^page:[0-9a-f]{64}$/.test(value.page_id)
      || !Array.isArray(value.media_ids) || value.media_ids.length !== count
      || !value.media_ids.every((id) => typeof id === "string" && /^media:[0-9a-f]{64}$/.test(id))
      || value.expires_at_ms !== expiresAt
      || !["accepted", "claimed", "revoked"].includes(value.state)) {
    throw new Error("Invalid helper receipt. The handoff result is unconfirmed.");
  }
  return value;
}

// Keep the same allowlist on both sides of the per-tab observation buffer.
// A shortened identifier could refer to another work, so never truncate it.
export function observedReferences(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const refs = {};
  for (const key of ["conversation_id", "reply_to", "reply_author", "quotes", "quote_author", "author_id"]) {
    if (typeof raw[key] === "string" && /^[a-zA-Z0-9_.:-]{1,256}$/.test(raw[key])) refs[key] = raw[key];
  }
  for (const key of ["is_reply", "is_quote"]) {
    if (typeof raw[key] === "boolean") refs[key] = raw[key];
  }
  return Object.keys(refs).length ? refs : null;
}
