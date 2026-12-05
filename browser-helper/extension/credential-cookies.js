import { bytes, fail } from "./credential-values.js";

const token = (value) => value.length >= 1 && value.length <= 1024 && !/[^A-Za-z0-9_-]/.test(value);

export function credentialStore(stores, tabId) {
  const matching = Array.isArray(stores) ? stores.filter((store) => Array.isArray(store?.tabIds) && store.tabIds.includes(tabId)) : [];
  if (matching.length !== 1 || typeof matching[0].id !== "string" || !matching[0].id) {
    fail("The current tab's exact cookie store is unavailable or ambiguous.", "cookie_store");
  }
  return matching[0].id;
}

// `names` selects a finite cookie projection. An empty list keeps auxiliary
// cookies, including duplicate names at different scopes, in Chrome's order.
export function validateCookieHeader(value, { required, names, tokenValues, forbiddenValues = [] }) {
  if (typeof value !== "string" || !value.length || bytes(value) > 16384) {
    fail("Sign-in cookies exceed the update budget.", typeof value !== "string" ? "cookie_shape"
      : !value.length ? "cookie_required_missing" : "cookie_budget");
  }
  const forbiddenByName = new Map(forbiddenValues.map((rule) => [rule.name, rule.values]));
  const seen = new Set();
  const headerMessage = "Unsupported, duplicate or malformed sign-in cookies. No update was sent.";
  let count = 0;
  for (const part of value.split(";")) {
    const pair = part.replace(/^ +| +$/g, "");
    const index = pair.indexOf("=");
    const name = pair.slice(0, index), cookie = pair.slice(index + 1);
    const duplicate = seen.has(name) && (required.includes(name) || forbiddenByName.has(name) || names.length > 0);
    if (index < 1 || /[^A-Za-z0-9_-]/.test(name) || (names.length && !names.includes(name))) {
      fail(headerMessage, "cookie_name");
    }
    if (++count > 128) fail(headerMessage, "cookie_budget");
    if (duplicate) fail(headerMessage, "cookie_duplicate");
    if (/[^\x21-\x7e]|\\/.test(cookie) || (required.includes(name) && (!cookie.length || /[",]/.test(cookie)))
        || (tokenValues && !token(cookie))
        || forbiddenByName.get(name)?.includes(cookie)) {
      fail(headerMessage, tokenValues && cookie.length > 1024 ? "cookie_budget" : "cookie_value");
    }
    seen.add(name);
  }
  if (required.some((name) => !seen.has(name))) {
    fail("The site's required session cookie is missing. Complete sign-in in the browser first.", "cookie_required_missing");
  }
  return value;
}

export function siteCredentialCookies(cookies, tab, storeId, root, policy) {
  const url = new URL(tab.url), host = url.hostname, path = url.pathname;
  if (!Array.isArray(cookies) || !cookies.length || cookies.length > 128) {
    fail("No supported session is available in the authorized tab.", !Array.isArray(cookies) ? "cookie_shape"
      : !cookies.length ? "cookie_required_missing" : "cookie_budget");
  }
  for (const cookie of cookies) {
    const domain = typeof cookie?.domain === "string" ? cookie.domain.replace(/^\./, "") : "";
    if (!cookie || typeof cookie.name !== "string" || typeof cookie.value !== "string"
        || cookie.storeId !== storeId || !(domain === root || domain.endsWith(`.${root}`))
        || !(host === domain || (!cookie.hostOnly && host.endsWith(`.${domain}`)))
        || Object.hasOwn(cookie, "partitionKey") || cookie.partitioned === true
        || typeof cookie.path !== "string" || !cookie.path.startsWith("/")
        || !(path === cookie.path || (path.startsWith(cookie.path) && (cookie.path.endsWith("/") || path[cookie.path.length] === "/")))) {
      const code = !cookie ? "cookie_shape" : typeof cookie.name !== "string" ? "cookie_name"
        : typeof cookie.value !== "string" ? "cookie_value" : cookie.storeId !== storeId ? "cookie_store"
        : Object.hasOwn(cookie, "partitionKey") || cookie.partitioned === true ? "cookie_partition" : "cookie_scope";
      fail("Unsupported, partitioned or out-of-scope sign-in cookies. No update was sent.", code);
    }
    if (/[^\x21-\x7e]|[;\\]/.test(cookie.value)) fail("Malformed sign-in cookie. No update was sent.", "cookie_value");
  }
  return validateCookieHeader(cookies.map((cookie) => `${cookie.name}=${cookie.value}`).join("; "), policy);
}

export async function collectCookieScope(api, tab, storeId, root, policy, checked) {
  let cookies;
  if (policy.names.length) {
    cookies = [];
    for (const name of policy.names) {
      const selected = await checked(() => api.cookies.getAll({ url: tab.url, name, storeId }), "cookie_read_api");
      if (!Array.isArray(selected)) fail("Unsupported cookie result.", "cookie_shape");
      if (selected.length > 1) fail("A sign-in cookie that must be unique was duplicated.", "cookie_duplicate");
      if (selected.some((cookie) => cookie?.name !== name)) fail("Unexpected sign-in cookie name.", "cookie_name");
      cookies.push(...selected);
    }
  } else {
    cookies = await checked(() => api.cookies.getAll({ url: tab.url, storeId }), "cookie_read_api");
  }
  return siteCredentialCookies(cookies, tab, storeId, root, policy);
}
