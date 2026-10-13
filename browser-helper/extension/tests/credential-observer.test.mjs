import assert from "node:assert/strict";
import test from "node:test";
import { observeSessionRequest } from "../credential-requests.js";

function fixture() {
  const event = () => { const listeners = new Set(); return { listeners,
    addListener(fn) { listeners.add(fn); }, removeListener(fn) { listeners.delete(fn); },
    emit(details) { for (const fn of [...listeners]) fn(details); } }; };
  const api = { webRequest: { onBeforeSendHeaders: event(), onHeadersReceived: event(), onErrorOccurred: event() } };
  const tab = { id: 7, origin: "https://synthetic.invalid" };
  const scope = { origin: "https://api.synthetic.invalid", path: "/v1/", exactPath: false, required: ["authorization"], optional: [] };
  const details = { tabId: 7, frameId: 0, initiator: tab.origin, method: "GET", type: "xmlhttprequest", requestId: "synthetic",
    url: `${scope.origin}/v1/me`, requestHeaders: [{ name: "authorization", value: "synthetic-token" }] };
  return { api, tab, scope, details };
}
const clean = (api) => { for (const event of Object.values(api.webRequest)) assert.equal(event.listeners.size, 0); };

test("a provider-independent observer joins only the exact successful request and releases all listeners", async () => {
  const { api, tab, scope, details } = fixture();
  const done = observeSessionRequest(api, tab, scope, { expiresAt: Date.now() + 1000 });
  api.webRequest.onBeforeSendHeaders.emit({ ...details, method: "POST" });
  api.webRequest.onHeadersReceived.emit({ ...details, statusCode: 200 });
  api.webRequest.onBeforeSendHeaders.emit(details);
  api.webRequest.onHeadersReceived.emit({ ...details, statusCode: 200 });
  assert.deepEqual({ ...(await done).headers }, { authorization: "synthetic-token" });
  clean(api);
});

test("duplicate observations, redirected responses and header byte overflow fail without returning values", async () => {
  for (const variant of ["duplicate", "redirect", "overflow"]) {
    const { api, tab, scope, details } = fixture();
    const done = observeSessionRequest(api, tab, scope, { expiresAt: Date.now() + 1000 });
    if (variant === "overflow") details.requestHeaders[0].value = "é".repeat(8193);
    api.webRequest.onBeforeSendHeaders.emit(details);
    if (variant === "duplicate") api.webRequest.onBeforeSendHeaders.emit(details);
    if (variant === "redirect") api.webRequest.onHeadersReceived.emit({ ...details, url: `${scope.origin}/v1/other`, statusCode: 200 });
    await assert.rejects(done);
    clean(api);
  }
});
