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
