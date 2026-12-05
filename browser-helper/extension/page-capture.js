import { capturePage } from "./capture.js";
import { networkUrl, prepareCapture } from "./protocol.js";
import { credentialStore } from "./credential-cookies.js";

const adapters = [];

export function registerPageAdapter(adapter) {
  if (!adapter || typeof adapter.provider !== "string" || typeof adapter.matchesHost !== "function"
      || typeof adapter.capture !== "function" || typeof adapter.prepare !== "function") {
    throw new Error("Invalid page adapter.");
  }
  adapters.push(adapter);
}

export function resetPageAdapters() {
  adapters.length = 0;
}

export function hasPageAdapter(provider) {
  return adapters.some((adapter) => adapter.provider === provider);
}

// Both explicit popup selection and host-initiated capture use these adapters.
export function scannerFor(url) {
  const host = networkUrl(url).hostname;
  const matched = adapters.find((adapter) => adapter.matchesHost(host));
  return matched ? matched.capture : capturePage;
}

export function preparePageCapture(snapshot, selected, headers, id, now) {
  const matched = adapters.find((adapter) => adapter.provider === snapshot.provider);
  const prepare = matched ? matched.prepare : prepareCapture;
  return prepare(snapshot, selected, headers.media, id, now, headers.page);
}

export async function captureHeaders(api, snapshot, media, tabId, includeSession,
  checked = (operation) => operation(), checkScope = async () => {}) {
  const origin = networkUrl(snapshot.url).origin;
  let storeId;
  if (includeSession) {
    const permitted = await checked(() => api.permissions.contains({ permissions: ["cookies"], origins: [`${origin}/*`] }));
    if (!permitted) throw new Error("Enable the sign-in option again to grant this site's permission.");
    const stores = await checked(() => api.cookies.getAllCookieStores());
    storeId = credentialStore(stores, tabId);
  }
  const headers = [];
  for (const item of [{ url: snapshot.url }, ...media]) {
    // The native caller binds its scanned document and original store before
    // each item, including session-free and cross-origin User-Agent headers.
    await checkScope(storeId);
    const values = [{ name: "user-agent", value: snapshot.user_agent }];
    if (includeSession && networkUrl(item.url).origin === origin) {
      const cookies = await checked(() => api.cookies.getAll({ url: networkUrl(item.url).href, storeId }));
      await checkScope(storeId);
      if (cookies.some((cookie) => cookie.partitionKey)) throw new Error("Partitioned sign-in cookies require a site provider.");
      const value = cookies.sort((a, b) => b.path.length - a.path.length).map((cookie) => `${cookie.name}=${cookie.value}`).join("; ");
      if (new TextEncoder().encode(value).length > 28 * 1024) throw new Error("The site's cookies exceed the handoff budget.");
      if (value) values.push({ name: "cookie", value });
    }
    headers.push(values);
  }
  return { page: headers[0], media: headers.slice(1), storeId };
}

/**
 * Zero-closure on-demand DOM collector safe for `chrome.scripting.executeScript({ func })`.
 * Strictly bounded to <= 2 MiB total UTF-8 across inline `<script>`, JSON blocks,
 * `data-*` attributes, and media links. Never auto-runs; invoked only on explicit Deep Search click.
 */
export function collectDeepSearchSources() {
  const MAX_BYTES = 2 * 1024 * 1024;
  const encoder = new TextEncoder();
  const sources = [];
  let usedBytes = 0;

  const pushText = (raw) => {
    if (typeof raw !== "string" || usedBytes >= MAX_BYTES) return;
    const remaining = MAX_BYTES - usedBytes;
    if (remaining <= 0) return;
    // Slice raw string BEFORE trim()/UTF-8 encoding so huge inline scripts never allocate multi-MiB buffers.
    const prefix = raw.length > remaining ? raw.slice(0, remaining) : raw;
    const trimmed = prefix.trim();
    if (!trimmed) return;
    const out = new Uint8Array(Math.min(remaining, trimmed.length * 3));
    const { read, written } = encoder.encodeInto(trimmed, out);
    if (written <= 0 || read <= 0) {
      usedBytes = MAX_BYTES;
      return;
    }
    const bounded = read < trimmed.length ? trimmed.slice(0, read) : trimmed;
    sources.push(bounded);
    usedBytes += written;
    if (read < trimmed.length || raw.length > remaining) {
      usedBytes = MAX_BYTES;
    }
  };

  for (const script of document.querySelectorAll("script")) {
    if (usedBytes >= MAX_BYTES) break;
    if (script.textContent) pushText(script.textContent);
  }

  const walker = document.createTreeWalker(document.documentElement, NodeFilter.SHOW_ELEMENT);
  for (let count = 0; count < 4096 && usedBytes < MAX_BYTES; count++) {
    const node = walker.nextNode();
    if (!node) break;
    const attrs = node.attributes;
    if (!attrs) continue;
    for (let i = 0; i < attrs.length && usedBytes < MAX_BYTES; i++) {
      const attr = attrs[i];
      if (!attr || !attr.value) continue;
      const name = attr.name.toLowerCase();
      if (name.startsWith("data-") || name === "src" || name === "href" || name === "poster" || name === "srcset") {
        pushText(attr.value);
      }
    }
  }

  return { pageUrl: location.href, sources };
}
