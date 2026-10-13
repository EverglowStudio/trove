import { bytes } from "./credential-values.js";

const failure = () => new Error("The authorized site session is unavailable. Complete sign-in on the website.");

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
    function scoped(details) {
      if (details.tabId !== tab.id || details.frameId !== 0 || details.initiator !== tab.origin
          || details.method !== "GET" || details.type !== "xmlhttprequest") return false;
      const url = new URL(details.url);
      return url.origin === scope.origin && !url.username && !url.password && !url.hash
        && (scope.exactPath ? url.pathname === scope.path : url.pathname.startsWith(scope.path));
    }
    function sent(details) {
      try {
        if (settled || now() >= expiresAt || signal?.aborted) { finish(undefined); return; }
        if (!scoped(details)) return;
        const values = Object.create(null);
        for (const header of details.requestHeaders ?? []) {
          const name = header.name.toLowerCase();
          if (![...scope.required, ...scope.optional].includes(name)) continue;
          if (Object.hasOwn(values, name) || typeof header.value !== "string" || !header.value.length
              || bytes(header.value) > 16384 || /[\u0000-\u001f\u007f-\u009f]/.test(header.value)) throw failure();
          values[name] = header.value;
        }
        if (scope.required.some((name) => !values[name])) return;
        const query = new Map();
        for (const name of scope.queryNames ?? []) {
          const params = new URL(details.url).searchParams.getAll(name);
          if (params.length > 1) throw failure();
          if (params.length) {
            if (!params[0].length || bytes(params[0]) > 16384 || /[\u0000-\u001f\u007f-\u009f]/.test(params[0])) throw failure();
            query.set(name, params[0]);
          }
        }
        if (scope.captureSecret && !/^[a-f0-9]{16}$/.test(query.get("secret") ?? "")) return;
        if (new TextEncoder().encode(JSON.stringify([values, [...query]])).length > 32 * 1024 || pending.size >= 32) throw failure();
        if (pending.has(details.requestId)) throw failure();
        pending.set(details.requestId, { values: { headers: values, query }, url: details.url });
      } catch { finish(undefined); }
    }
    function received(details) {
      try {
        const observation = pending.get(details.requestId);
        if (!observation) return;
        pending.delete(details.requestId);
        if (details.url !== observation.url || !scoped(details) || now() >= expiresAt || signal?.aborted) { finish(undefined); return; }
        if (details.statusCode === 401 || details.statusCode === 403 || details.statusCode === 429
            || details.responseHeaders?.some((h) => h.name.toLowerCase() === "cf-mitigated" && h.value === "challenge")) {
          finish(undefined); return;
        }
        if (details.statusCode < 200 || details.statusCode >= 300) { finish(undefined); return; }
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
