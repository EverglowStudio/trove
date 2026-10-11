import { bytes } from "./credential-values.js";

const failure = () => new Error("The authorized site session is unavailable. Complete sign-in on the website.");

export const usesRequestWatch = (capability) => ["request_headers_v1", "session_capture_v1", "token_identity_v1"].includes(capability);

// Chrome serializes a document's UnguessableToken as 32 uppercase hexadecimal digits,
// not as the UUID used for Trove account and binding identities.
export const validChromeDocumentId = (value) => typeof value === "string" && value.length === 32
  && /^[0-9A-F]{32}$/.test(value) && !/^0{32}$/.test(value);

export function requestScope(collection) {
  const { capability, parameters: { scope } } = collection.collector;
  const queryNames = [...new Set(collection.fields.filter((field) => field.source.kind === "query").map((field) => field.source.name))];
  if (capability === "session_capture_v1" && !queryNames.includes("secret")) queryNames.push("secret");
  return { origin: scope.origin, path: scope.path, exactPath: scope.path_match === "exact",
    required: scope.required_headers, optional: scope.optional_headers, queryNames, captureSecret: capability === "session_capture_v1" };
}

export function scopedSessionRequest(details, tab, scope, checks) {
  if (checks) Object.assign(checks, {
    tab: details.tabId === tab.id, frame: details.frameId === 0,
    method: details.method === "GET", type: details.type === "xmlhttprequest", normal: details.incognito !== true,
    initiator: details.initiator === undefined ? "missing" : details.initiator === tab.origin ? "match" : "mismatch",
    initiator_allowed: details.initiator === tab.origin
  });
  if (details.tabId !== tab.id || details.frameId !== 0 || details.initiator !== tab.origin
      || details.method !== "GET" || details.type !== "xmlhttprequest" || details.incognito === true) return false;
  if (checks) checks.url_valid = false;
  const url = new URL(details.url);
  if (checks) Object.assign(checks, { url_valid: true, origin: url.origin === scope.origin,
    no_url_credentials: !url.username && !url.password, no_url_fragment: !url.hash,
    path: scope.exactPath ? url.pathname === scope.path : url.pathname.startsWith(scope.path) });
  return url.origin === scope.origin && !url.username && !url.password && !url.hash
    && (scope.exactPath ? url.pathname === scope.path : url.pathname.startsWith(scope.path));
}

// Call only after finding the admitted request's pending entry by requestId.
// Response events may omit initiator; they never supply request headers.
export function scopedSessionResponse(details, tab, requestUrl, checks) {
  if (checks) Object.assign(checks, {
    url_match: details.url === requestUrl, tab: details.tabId === tab.id, frame: details.frameId === 0,
    method: details.method === "GET", type: details.type === "xmlhttprequest", normal: details.incognito !== true,
    initiator: details.initiator === undefined ? "missing" : details.initiator === tab.origin ? "match" : "mismatch",
    initiator_allowed: details.initiator === undefined || details.initiator === tab.origin
  });
  return details.url === requestUrl && details.tabId === tab.id && details.frameId === 0
    && details.method === "GET" && details.type === "xmlhttprequest" && details.incognito !== true
    && (details.initiator === undefined || details.initiator === tab.origin);
}

export function sessionRequestValues(details, scope) {
  const headers = Object.create(null);
  for (const header of details.requestHeaders ?? []) {
    const name = header.name.toLowerCase();
    if (![...scope.required, ...scope.optional].includes(name)) continue;
    if (Object.hasOwn(headers, name) || typeof header.value !== "string" || !header.value.length
        || bytes(header.value) > 16384 || /[\u0000-\u001f\u007f-\u009f]/.test(header.value)) throw failure();
    headers[name] = header.value;
  }
  if (scope.required.some((name) => !headers[name])) return undefined;
  const query = new Map(), url = new URL(details.url);
  for (const name of scope.queryNames ?? []) {
    const params = url.searchParams.getAll(name);
    if (params.length > 1) throw failure();
    if (params.length) {
      if (!params[0].length || bytes(params[0]) > 16384 || /[\u0000-\u001f\u007f-\u009f]/.test(params[0])) throw failure();
      query.set(name, params[0]);
    }
  }
  if (scope.captureSecret && !/^[a-f0-9]{16}$/.test(query.get("secret") ?? "")) return undefined;
  if (bytes(JSON.stringify([headers, [...query]])) > 32 * 1024) throw failure();
  return { headers, query };
}

export function successfulSessionResponse(details, scope) {
  return Number.isInteger(details.statusCode) && details.statusCode >= 200 && details.statusCode < 300
    && (!scope?.captureSecret || details.statusCode === 200)
    && !details.responseHeaders?.some((h) => h.name.toLowerCase() === "cf-mitigated" && h.value === "challenge");
}

// Observe only a normal top-frame GET in this one authorized tab. Request
// headers stay in this operation's memory and are released on every exit.
export function observeSessionRequest(api, tab, scope, { signal, expiresAt, now = Date.now }) {
  if (!scope || !api.webRequest || signal?.aborted) return Promise.reject(failure());
  return new Promise((resolve, reject) => {
    const pending = new Map();
    let timer, settled = false;
    const filter = { urls: [`${scope.origin}${scope.path}*`], types: ["xmlhttprequest"], tabId: tab.id };
    const abort = () => finish(undefined);
    function finish(value) {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      api.webRequest.onBeforeSendHeaders.removeListener(sent);
      api.webRequest.onHeadersReceived.removeListener(received);
      api.webRequest.onErrorOccurred.removeListener(failed);
      signal?.removeEventListener("abort", abort);
      pending.clear();
      if (value) resolve(value); else reject(failure());
    }
    const scoped = (details) => scopedSessionRequest(details, tab, scope);
    function sent(details) {
      try {
        if (settled || now() >= expiresAt || signal?.aborted) { finish(undefined); return; }
        if (!scoped(details)) return;
        const values = sessionRequestValues(details, scope);
        if (!values) return;
        if (scope.captureSecret) {
          values.observed_at_ms = now();
          values.expires_at_ms = Math.min(values.observed_at_ms + 300000, expiresAt);
        }
        if (pending.size >= 32) throw failure();
        if (pending.has(details.requestId)) throw failure();
        pending.set(details.requestId, { values, url: details.url });
      } catch { finish(undefined); }
    }
    function received(details) {
      try {
        const observation = pending.get(details.requestId);
        if (!observation) return;
        pending.delete(details.requestId);
        if (!scopedSessionResponse(details, tab, observation.url) || now() >= expiresAt || signal?.aborted) { finish(undefined); return; }
        if (!successfulSessionResponse(details, scope)
            || scope.captureSecret && (now() < observation.values.observed_at_ms || now() >= observation.values.expires_at_ms)) { finish(undefined); return; }
        finish(observation.values);
      } catch { finish(undefined); }
    }
    function failed(details) { if (pending.has(details.requestId)) finish(undefined); }
    try {
      api.webRequest.onBeforeSendHeaders.addListener(sent, filter, ["requestHeaders", "extraHeaders"]);
      api.webRequest.onHeadersReceived.addListener(received, filter, ["responseHeaders", "extraHeaders"]);
      api.webRequest.onErrorOccurred.addListener(failed, filter);
      signal?.addEventListener("abort", abort, { once: true });
      timer = setTimeout(abort, Math.max(0, Math.min(expiresAt - now(), 300_000)));
      if (signal?.aborted) abort();
    } catch { finish(undefined); }
  });
}
