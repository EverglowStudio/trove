import assert from "node:assert/strict";
import test from "node:test";
import { runInNewContext } from "node:vm";
import { observeSessionRequest } from "../credential-requests.js";
import { NativeSession } from "../native-session.js";
import { collectCredentialMaterials, prepareSessionRefresh } from "../credentials.js";
import { binding, rule, materialObject, credentialPermissions } from "./credential-fixtures.mjs";

const now = 1800000000000, id = "11111111-1111-4111-8111-111111111111";
const watchId = "22222222-2222-4222-8222-222222222222", bindingId = "33333333-3333-4333-8333-333333333333";
const emptyReadId = "44444444-4444-4444-8444-444444444444";
const documentId = "ABCDEF0123456789ABCDEF0123456789";
const deferred = () => { let resolve; const promise = new Promise((yes) => { resolve = yes; }); return { promise, resolve }; };
function event() {
  const callbacks = new Set(), filters = [];
  return { callbacks, filters, addListener(callback, ...filter) { callbacks.add(callback); filters.push(filter); },
    removeListener(callback) { callbacks.delete(callback); }, emit(value) { for (const callback of [...callbacks]) callback(value); } };
}
function fixture(provider, origin, headers) {
  const tab = { id: 7, url: `${origin}/home`, origin, windowId: 1 }, frames = [], permissions = [], timers = new Map();
  const target = { version: 1, session_id: id, provider, ...binding(provider), account_id: id, account_label: "Fixture", remote_id: "selected-not-authenticated",
    node_id: "fixture", account_revision: "1", credential_revision: "2", expires_at_ms: now + 60000 };
  const api = { tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(), async get() { return { ...tab }; } },
    permissions: { onAdded: event(), onRemoved: event(), async contains(value) { permissions.push(value); return true; } },
    cookies: { onChanged: event(), async getAllCookieStores() { return [{ id: "selected", tabIds: [7] }]; }, getAll() { assert.fail("Dynamic fields come from the authorized API request"); } },
    storage: { session: { set() { assert.fail("Do not persist dynamic material"); } } },
    scripting: { async executeScript(request) {
      assert.equal(session.active?.command.type, "credentials", "Only an owned credentials command may probe the document");
      assert.deepEqual(request.target, { tabId: tab.id, frameIds: [0] });
      assert.equal(request.injectImmediately, true);
      const result = runInNewContext(`(${request.func.toString()})()`, { location: Object.freeze({ href: tab.url }) });
      assert.deepEqual(Object.keys(result), ["href"]);
      assert.equal(result.href, tab.url);
      return [{ frameId: 0, documentId, result }];
    } },
    webRequest: { onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() }
  };
  const scope = rule(provider).collector.parameters.scope;
  const details = { tabId: 7, frameId: 0, type: "xmlhttprequest", method: "GET", initiator: origin, requestId: "request-fixture",
    documentId, documentLifecycle: "active",
    url: `${scope.origin}${scope.path}${provider === "trove.session" ? "?secret=0123456789abcdef" : "fixture"}`,
    requestHeaders: Object.entries(headers).map(([name, value]) => ({ name, value })) };
  const session = new NativeSession(api, (value) => frames.push(value), { now: () => now, userAgent: () => "Synthetic UA" });
  session.watch.schedule = (fn, delay) => { timers.set(fn, delay); return fn; };
  session.watch.unschedule = (fn) => timers.delete(fn);
  const flush = () => { for (const [fn, delay] of [...timers]) if (delay === 100) { timers.delete(fn); fn(); } };
  const command = { version: 1, type: "credentials", request_id: id, page_url: tab.url, tab_id: tab.id, target, expires_at_ms: now + 30000 };
  return { api, tab, details, session, command, frames, permissions, timers, flush };
}
function watchCommand(s) {
  const { target, tab_id, page_url, expires_at_ms } = s.command;
  return { version: 1, type: "watch_credentials", request_id: watchId, expires_at_ms,
    bindings: [{ binding_id: bindingId, account_id: target.account_id, tab_id, page_url,
      rule_ref: target.rule_ref, collection: target.collection }] };
}
function result(s, requestId = id) {
  const frames = s.frames.filter((frame) => frame.type === "result" && frame.request_id === requestId);
  assert.equal(frames.length, 1);
  return frames[0].result;
}
const snapshot = (s) => s.frames.filter((frame) => frame.type === "credential_watch").at(-1)?.snapshot;
async function watching(s) {
  await s.session.receive(watchCommand(s));
  assert.deepEqual(result(s, watchId), { type: "watching" });
  assert.deepEqual(snapshot(s), { request_id: watchId, sequence: 1,
    bindings: [{ binding_id: bindingId, generation: 1, state: "dirty", reason: "subscribed" }] });
  assert.equal(s.session.active, undefined);
  for (const observer of Object.values(s.api.webRequest)) assert.equal(observer.callbacks.size, 1);
}
async function observing(s) {
  for (let i = 0; i < 20; i++) { if (s.api.webRequest.onBeforeSendHeaders.callbacks.size) return; await new Promise(setImmediate); }
  assert.fail("native command did not register its scoped observer");
}
function success(s, detail = s.details, status = 200) {
  s.api.webRequest.onBeforeSendHeaders.emit(detail);
  s.api.webRequest.onHeadersReceived.emit({ ...detail, statusCode: status, responseHeaders: [] });
  s.api.webRequest.onCompleted.emit({ ...detail, statusCode: status });
  s.flush();
}
function cleaned(s) {
  for (const e of [...Object.values(s.api.webRequest), s.api.cookies.onChanged, s.api.permissions.onAdded,
    s.api.permissions.onRemoved, s.api.tabs.onUpdated, s.api.tabs.onRemoved, s.api.tabs.onReplaced]) assert.equal(e.callbacks.size, 0);
  assert.equal(s.timers.size, 0);
}
const cases = [
  ["trove.headers", "https://headers.example", { authorization: "Token token=synthetic", cookie: "api_session=synthetic", "x-client-data": "synthetic-ga" },
    { authorization: "Token token=synthetic", cookie: "api_session=synthetic", client_data: "synthetic-ga", user_agent: "Synthetic UA" }],
  ["trove.cookie-bound", "https://bound.example", { cookie: "auth_id=123; other=synthetic", "x-bc": "synthetic-bc", "app-token": "synthetic-app", "x-rev": "synthetic-rev" },
    { cookie: "auth_id=123; other=synthetic", auth_id: "123", x_bc: "synthetic-bc", app_token: "synthetic-app", x_rev: "synthetic-rev", user_agent: "Synthetic UA" }],
  ["trove.bearer", "https://bearer.example", { authorization: "Bearer synthetic-access", "x-device-id": "synthetic-device", "x-captcha-token": "synthetic-captcha" },
    { device_id: "synthetic-device", access_token: "synthetic-access", captcha_token: "synthetic-captcha", user_agent: "Synthetic UA" }]
];
for (const [provider, origin, headers, expected] of cases) test(`${provider} native command reads complete material already observed by its exact watch`, async () => {
  const s = fixture(provider, origin, headers);
  try {
    await watching(s); success(s);
    assert.equal(snapshot(s).bindings[0].reason, "request_observed");
    await s.session.receive(s.command);
    assert.equal(s.frames.length, 4);
    assert.equal(result(s).type, "credentials");
    assert.deepEqual(materialObject(result(s).refresh.materials), expected);
    assert.equal(result(s).refresh.expires_at_ms, s.command.expires_at_ms);
    assert.ok(s.permissions.every((value) => JSON.stringify(value) === JSON.stringify(credentialPermissions(provider, origin))));
    assert.equal(s.session.active, undefined);
    assert.equal(s.session.watch.requestId, watchId);
    for (const observer of Object.values(s.api.webRequest)) assert.equal(observer.callbacks.size, 1);
  } finally { await s.session.close(); cleaned(s); }
});

test("native request headers fail without an admitted watch or a completed observation instead of waiting", async () => {
  for (const subscribe of [false, true]) {
    const s = fixture(...cases[0]);
    try {
      if (subscribe) await watching(s);
      const done = s.session.receive(s.command);
      await new Promise(setImmediate);
      assert.equal(s.session.active, undefined, "No pending request may wait for a future site request");
      await done;
      assert.deepEqual(result(s), { type: "error", code: "capture_failed" });
      assert.equal(s.session.lastFailure, "credential_observation_unavailable");
      for (const observer of Object.values(s.api.webRequest)) assert.equal(observer.callbacks.size, subscribe ? 1 : 0);
    } finally { await s.session.close(); cleaned(s); }
  }
});

test("session-capture one-operation collection keeps request time, empty media and the authorization expiry", async () => {
  const s = fixture("trove.session", "https://www.session.example", { authorization: "Bearer synthetic-token" });
  let clock = now;
  const done = collectCredentialMaterials(s.api, s.tab, s.command.target.collection, "Synthetic UA",
    { requestId: id, expiresAt: s.command.expires_at_ms, now: () => clock });
  try {
    await observing(s);
    s.api.webRequest.onBeforeSendHeaders.emit(s.details);
    clock += 1000;
    s.api.webRequest.onHeadersReceived.emit({ ...s.details, statusCode: 200 });
    const collected = await done;
    const { materials, captured_at_ms, expires_at_ms } = prepareSessionRefresh(s.command.target, s.tab.origin,
      collected.materials, id, clock, collected.observationTime);
    assert.deepEqual([captured_at_ms, expires_at_ms], [now, s.command.expires_at_ms]);
    const session = materialObject(materials);
    assert.equal(session.secret, "0123456789abcdef");
    assert.deepEqual(session.capture.media, []);
    assert.equal(session.capture.provider, "session");
    assert.equal(session.capture.capture_id, id);
    assert.equal(session.capture.page.url, s.tab.url);
    assert.equal(session.capture.page.source_key, null);
    assert.deepEqual([session.capture.captured_at_ms, session.capture.expires_at_ms], [captured_at_ms, expires_at_ms]);
    assert.deepEqual(session.capture.page.headers.values, [{ name: "authorization", value: "Bearer synthetic-token" }, { name: "user-agent", value: "Synthetic UA" }]);
    cleaned(s);
  } finally { await s.session.close(); cleaned(s); }
});

test("other tabs, frames, initiators, API domains, paths and non-GET requests never supply material", async () => {
  const s = fixture(...cases[0]);
  try {
    await watching(s);
    for (const change of [{ tabId: 8 }, { frameId: 1 }, { initiator: "https://evil.invalid" },
      { method: "POST" }, { type: "image" }, { url: "https://api.headers.example.evil.invalid/api/v2/me" },
      { url: "https://api.headers.example/media/file" }]) success(s, { ...s.details, ...change });
    assert.equal(s.frames.length, 2);
    assert.equal(snapshot(s).sequence, 1);
    await s.session.receive({ ...s.command, request_id: emptyReadId });
    assert.deepEqual(result(s, emptyReadId), { type: "error", code: "capture_failed" });
    assert.equal(s.session.lastFailure, "credential_observation_unavailable");
    success(s); await s.session.receive(s.command);
    assert.equal(result(s).type, "credentials");
    assert.equal(snapshot(s).bindings[0].reason, "request_observed");
  } finally { await s.session.close(); cleaned(s); }
});

test("401/403/429, challenge, duplicate or malformed fields stop without any credential result", async () => {
  for (const variant of [401, 403, 429, "challenge", "duplicate", "control"]) {
    const s = fixture(...cases[0]);
    try {
      await watching(s);
      const detail = structuredClone(s.details);
      if (variant === "duplicate") detail.requestHeaders.push(detail.requestHeaders[0]);
      if (variant === "control") detail.requestHeaders[0].value += "\r\nInjected: bad";
      s.api.webRequest.onBeforeSendHeaders.emit(detail);
      s.api.webRequest.onHeadersReceived.emit({ ...detail, statusCode: typeof variant === "number" ? variant : 200,
        responseHeaders: variant === "challenge" ? [{ name: "cf-mitigated", value: "challenge" }] : [] });
      s.api.webRequest.onCompleted.emit({ ...detail, statusCode: typeof variant === "number" ? variant : 200 });
      s.flush();
      assert.equal(snapshot(s).sequence, 1);
      await s.session.receive(s.command);
      assert.deepEqual(result(s), { type: "error", code: "capture_failed" });
      assert.equal(s.session.lastFailure, "credential_observation_unavailable");
      for (const secret of Object.values(cases[0][2])) assert.ok(!JSON.stringify(s.frames).includes(secret));
    } finally { await s.session.close(); cleaned(s); }
  }
});

test("single-operation session-capture abort and observer timeout remove all listeners", async () => {
  for (const sent of [false, true]) {
    const s = fixture("trove.session", "https://www.session.example", { authorization: "Bearer synthetic-token" });
    const controller = new AbortController();
    const done = collectCredentialMaterials(s.api, s.tab, s.command.target.collection, "Synthetic UA",
      { requestId: id, expiresAt: s.command.expires_at_ms, now: () => now, signal: controller.signal });
    try {
      await observing(s);
      if (sent) s.api.webRequest.onBeforeSendHeaders.emit(s.details);
      controller.abort();
      await assert.rejects(done); cleaned(s);
      assert.deepEqual(s.frames, []);
    } finally { controller.abort(); await s.session.close(); cleaned(s); }
  }
  const s = fixture(...cases[0]);
  await assert.rejects(observeSessionRequest(s.api, s.tab, { origin: "https://api.headers.example", path: "/api/", required: ["authorization"], optional: [] }, { expiresAt: Date.now() + 5 }));
  cleaned(s);
});

test("permission denial cannot register a listener; tab/store/permission changes cannot save captured headers", async () => {
  const denied = fixture(...cases[0]); denied.api.permissions.contains = async () => false;
  try {
    await denied.session.receive(watchCommand(denied)); cleaned(denied);
    assert.deepEqual(result(denied, watchId), { type: "error", code: "permission_required" });
    await denied.session.receive(denied.command); cleaned(denied);
    assert.deepEqual(result(denied), { type: "error", code: "permission_required" });
  } finally { await denied.session.close(); cleaned(denied); }
  for (const changed of ["tab", "store", "permission"]) {
    const s = fixture(...cases[0]), read = deferred(), started = deferred();
    try {
      await watching(s); success(s);
      const original = s.api.cookies.getAllCookieStores;
      s.api.cookies.getAllCookieStores = () => {
        s.api.cookies.getAllCookieStores = original;
        started.resolve(); return read.promise;
      };
      const done = s.session.receive(s.command);
      await started.promise;
      assert.ok(s.session.active);
      if (changed === "tab") s.tab.url += "?other=1";
      if (changed === "store") s.api.cookies.getAllCookieStores = async () => [{ id: "other", tabIds: [7] }];
      if (changed === "permission") s.api.permissions.contains = async () => false;
      read.resolve([{ id: "selected", tabIds: [7] }]);
      await done;
      assert.deepEqual(result(s), { type: "error", code: changed === "tab" ? "page_changed"
        : changed === "permission" ? "permission_required" : "capture_failed" });
      assert.equal(s.session.active, undefined);
      for (const secret of Object.values(cases[0][2])) assert.ok(!JSON.stringify(s.frames).includes(secret));
    } finally { read.resolve([]); await s.session.close(); cleaned(s); }
  }
});

test("permission loss during watch admission drains the Chrome check and erases every listener and observation", async () => {
  for (const revoke of [false, true]) {
    const s = fixture("trove.session", "https://www.session.example", { authorization: "Bearer synthetic-token" });
    const started = deferred(), pending = deferred();
    const original = s.api.permissions.contains;
    s.api.permissions.contains = async (request) => {
      if (!s.api.webRequest.onBeforeSendHeaders.callbacks.size) return original(request);
      started.resolve();
      return pending.promise;
    };
    const setup = s.session.receive(watchCommand(s));
    try {
      await started.promise;
      success(s);
      const pool = s.session.watch.current.requests;
      assert.ok(pool.usage.totalBytes > 0);
      if (revoke) {
        s.api.permissions.onRemoved.emit({ permissions: ["webRequest"] });
        assert.deepEqual(pool.usage, { pending: 0, totalBytes: 0 });
      }
      assert.ok(s.session.active);
      assert.deepEqual(s.frames, [], "Admission cannot invent a terminal while Chrome is still pending");
      // A stale successful API reply cannot undo an intervening revocation.
      pending.resolve(revoke);
      await setup;
      cleaned(s);
      assert.deepEqual(pool.usage, { pending: 0, totalBytes: 0 });
      assert.equal(s.session.active, undefined);
      assert.equal(s.session.watch.requestId, undefined);
      assert.deepEqual(result(s, watchId), { type: "error", code: "permission_required" });
      assert.equal(snapshot(s), undefined);
      assert.doesNotMatch(JSON.stringify(s.frames), /synthetic-token|0123456789abcdef/);
    } finally { pending.resolve(false); await setup; await s.session.close(); cleaned(s); }
  }
});
