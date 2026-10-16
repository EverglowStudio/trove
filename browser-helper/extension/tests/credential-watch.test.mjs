import assert from "node:assert/strict";
import test from "node:test";
import { NativeSession, validateNativeCommand } from "../native-session.js";

const id = (n) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const now = 1_800_000_000_000;
const page = "https://login.synthetic.test/session";
function event() {
  const listeners = new Set(), filters = [];
  return { listeners, filters, addListener(fn, ...filter) { listeners.add(fn); filters.push(filter); }, removeListener(fn) { listeners.delete(fn); },
    emit(...args) { for (const fn of [...listeners]) fn(...args); } };
}
function binding() {
  return { binding_id: id(2), account_id: id(3), page_url: page, tab_id: 7,
    rule_ref: { provider: "synthetic", artifact: "synthetic-artifact", declaration_digest: "a".repeat(64) },
    collection: { page_scopes: [{ origin: "https://login.synthetic.test", include_subdomains: false }],
      collector: { capability: "cookies_v1", parameters: { root: "synthetic.test", names: ["sid"] } },
      fields: [{ id: "cookie", source: { kind: "cookie_header" }, required: true,
        validation: { kind: "cookie", required: ["sid"], allowed: ["sid"], token_values: false } }] } };
}
const command = (bindings = [binding()]) => ({ version: 1, type: "watch_credentials", request_id: id(1), bindings, expires_at_ms: now + 60000 });
const cancel = (requestId = id(1)) => ({ version: 1, type: "cancel", request_id: requestId });
const probe = (requestId = id(9)) => ({ version: 1, type: "probe", request_id: requestId, page_url: page, expires_at_ms: now + 60000 });
function credentials() {
  const target = { version: 1, session_id: id(11), provider: "synthetic", account_id: id(3), account_label: "Synthetic account",
    remote_id: "synthetic", node_id: "synthetic-node", account_revision: "1", credential_revision: "0", expires_at_ms: now + 60000,
    rule_ref: binding().rule_ref, collection: binding().collection };
  return { version: 1, type: "credentials", request_id: id(12), page_url: page, tab_id: 7, target, expires_at_ms: now + 60000 };
}
function fixture({ defaultTimers = false } = {}) {
  const frames = [], calls = [], timers = new Map();
  const api = {
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(), async get() { calls.push("tab"); return { id: 7, url: page }; },
      async query() { return [{ id: 7, windowId: 1, url: page }]; } },
    cookies: { onChanged: event(), async getAllCookieStores() { calls.push("store"); return [{ id: "store-1", tabIds: [7] }]; },
      async getAll() { calls.push("materials"); return [{ name: "sid", value: "synthetic-secret", domain: ".synthetic.test", path: "/", storeId: "store-1" }]; } },
    permissions: { onAdded: event(), onRemoved: event(), async contains() { calls.push("permission"); return true; },
      request() { assert.fail("Native watch must never request permission"); } },
    webRequest: { onBeforeRequest: event(), onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() },
    storage: { local: { set() { assert.fail("Watch must not persist anything in Chrome"); } } },
    scripting: { executeScript() { assert.fail("Watch must not inject a script"); } }
  };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => now, userAgent: () => "Synthetic" });
  if (!defaultTimers) {
    session.watch.schedule = (fn, delay) => { timers.set(fn, delay); return fn; };
    session.watch.unschedule = (fn) => timers.delete(fn);
  }
  const flush = () => { for (const [fn, delay] of [...timers]) if (delay === 100) { timers.delete(fn); fn(); } };
  return { api, session, frames, calls, flush, timers };
}
const snapshot = (f) => f.frames.filter((frame) => frame.type === "credential_watch").at(-1)?.snapshot;
function cookie(overrides = {}) {
  return { cookie: { name: "sid", domain: ".synthetic.test", path: "/", hostOnly: false, storeId: "store-1",
    get value() { assert.fail("Watch must not read a cookie value"); }, ...overrides } };
}

test("unknown declarative site subscribes only after permission/store binding and frees the original operation slot", async () => {
  const f = fixture();
  await f.session.receive(command());
  assert.deepEqual(f.frames[0], { version: 1, type: "result", request_id: id(1), result: { type: "watching" } });
  assert.deepEqual(snapshot(f), { request_id: id(1), sequence: 1, bindings: [{ binding_id: id(2), generation: 1, state: "dirty", reason: "subscribed" }] });
  assert.equal(f.session.active, undefined);
  assert.ok(f.calls.includes("store"));
  assert.ok(!f.calls.includes("materials"));
  await f.session.receive(credentials());
  const result = f.frames.at(-1).result;
  assert.equal(result.type, "credentials");
  assert.equal(result.refresh.materials[0].value.value, "sid=synthetic-secret");
  assert.equal(f.session.watch.requestId, id(1));
  assert.equal(JSON.stringify(snapshot(f)).includes("secret"), false);
  await f.session.close();
});

test("overwrite remove/add coalesces to one dirty generation and never deletes an account", async () => {
  const f = fixture();
  await f.session.receive(command());
  f.api.cookies.onChanged.emit({ ...cookie(), removed: true, cause: "overwrite" });
  f.api.cookies.onChanged.emit({ ...cookie(), removed: false, cause: "explicit" });
  assert.equal(f.timers.size, 1);
  f.flush();
  assert.equal(snapshot(f).sequence, 2);
  assert.deepEqual(snapshot(f).bindings[0], { binding_id: id(2), generation: 2, state: "dirty", reason: "cookie_changed" });
  for (const change of [cookie({ storeId: "other" }), cookie({ name: "other" }), cookie({ domain: ".elsewhere.test" }),
    cookie({ path: "/other" }), cookie({ partitionKey: {} })]) f.api.cookies.onChanged.emit(change);
  f.flush();
  assert.equal(snapshot(f).sequence, 2);
  await f.session.close();
});

test("an admitted request-header watch reads bounded declared headers early and publishes only after complete 2xx", async () => {
  const f = fixture(), b = binding();
  b.collection.collector = { capability: "request_headers_v1", parameters: { cookie_root: "synthetic.test", scope: {
    origin: "https://api.synthetic.test", path: "/session", path_match: "exact", required_headers: ["authorization"], optional_headers: [] } } };
  b.collection.fields = [{ id: "authorization", source: { kind: "header", name: "authorization", transform: "none" },
    required: true, validation: { kind: "header", max_bytes: 1024 } }];
  try {
    await f.session.receive(command([b]));
    assert.deepEqual(f.frames[0].result, { type: "watching" });
    assert.equal(f.session.active, undefined);
    assert.equal(f.api.webRequest.onBeforeRequest.listeners.size, 0);
    const filter = { urls: ["https://api.synthetic.test/session*"], types: ["xmlhttprequest"], tabId: 7 };
    assert.deepEqual(f.api.webRequest.onBeforeSendHeaders.filters, [[filter, ["requestHeaders", "extraHeaders"]]]);
    assert.deepEqual(f.api.webRequest.onHeadersReceived.filters, [[filter, ["responseHeaders", "extraHeaders"]]]);
    assert.deepEqual(f.api.webRequest.onCompleted.filters, [[filter]]);
    let headerReads = 0, undeclaredReads = 0, unscopedReads = 0;
    const request = { requestId: "synthetic-get", tabId: 7, frameId: 0, method: "GET", type: "xmlhttprequest", initiator: new URL(page).origin,
      url: "https://api.synthetic.test/session?secret=synthetic-private-query",
      requestHeaders: [
        { name: "authorization", get value() { headerReads++; return "synthetic-private-header"; } },
        { name: "x-undeclared", get value() { undeclaredReads++; return "synthetic-undeclared-header"; } }
      ] };
    for (const change of [{ tabId: 8 }, { frameId: 1 }, { method: "POST" }, { initiator: "https://other.test" },
      { url: "https://api.synthetic.test/session/other" }]) {
      f.api.webRequest.onBeforeSendHeaders.emit({ ...request, ...change,
        get requestHeaders() { unscopedReads++; return request.requestHeaders; } });
    }
    assert.equal(unscopedReads, 0, "Watch must not read headers outside the admitted scope");
    assert.equal(headerReads, 0);
    const oversized = { ...request, requestId: "oversized", requestHeaders: [{ name: "authorization", value: "x".repeat(1025) }] };
    f.api.webRequest.onBeforeSendHeaders.emit(oversized);
    f.api.webRequest.onHeadersReceived.emit({ ...oversized, statusCode: 200, responseHeaders: [] });
    f.api.webRequest.onCompleted.emit({ ...oversized, statusCode: 200 });
    f.flush();
    assert.equal(snapshot(f).sequence, 1, "A complete response cannot authorize fields above the declaration's byte limit");

    f.api.webRequest.onBeforeSendHeaders.emit(request);
    assert.ok(headerReads > 0, "The admitted watch captures headers before a credentials command exists");
    assert.equal(undeclaredReads, 0, "Watch must not read undeclared header values");
    f.flush();
    assert.equal(snapshot(f).sequence, 1);
    f.api.webRequest.onHeadersReceived.emit({ ...request, statusCode: 200, responseHeaders: [] });
    f.flush();
    assert.equal(snapshot(f).sequence, 1, "Response headers alone cannot dirty the binding");
    f.api.webRequest.onCompleted.emit({ ...request, statusCode: 200 });
    f.flush();
    assert.deepEqual(snapshot(f), { request_id: id(1), sequence: 2,
      bindings: [{ binding_id: id(2), generation: 2, state: "dirty", reason: "request_observed" }] });
    assert.equal(JSON.stringify(f.frames).includes("synthetic-private"), false);
    assert.ok(!f.calls.includes("materials"));

    const read = credentials(), observedReads = headerReads;
    read.target.rule_ref = b.rule_ref;
    read.target.collection = b.collection;
    await f.session.receive(read);
    assert.equal(f.frames.at(-1).result.type, "credentials");
    assert.deepEqual(f.frames.at(-1).result.refresh.materials,
      [{ id: "authorization", value: { kind: "text", value: "synthetic-private-header" } }]);
    assert.equal(headerReads, observedReads, "Native credentials use the completed cache without observing another request");
    assert.equal(f.session.watch.requestId, id(1));
  } finally {
    await f.session.close();
    for (const observer of Object.values(f.api.webRequest)) assert.equal(observer.listeners.size, 0);
    assert.equal(f.timers.size, 0);
  }
});

test("missing permission terminates admission and leaves only the existing gesture plan", async () => {
  const f = fixture();
  f.api.permissions.contains = async () => false;
  await f.session.receive(command());
  assert.equal(f.frames.at(-1).result.code, "permission_required");
  assert.deepEqual(f.session.permissionPlan.rule_ref, binding().rule_ref);
  assert.deepEqual(f.session.permissionPlan.permissions.origins, ["https://login.synthetic.test/*", "http://login.synthetic.test/*", "https://synthetic.test/*", "http://synthetic.test/*"]);
  assert.equal(f.session.watch.requestId, undefined);
  assert.equal(f.api.cookies.onChanged.listeners.size, 0);
  assert.ok(!f.calls.includes("store"));
  await f.session.close();
});

test("permission revocation suspends observation, grants do not resume it, and navigation is explicit", async () => {
  const f = fixture();
  await f.session.receive(command());
  f.api.tabs.onUpdated.emit(7, { status: "loading" }, { id: 7, url: page }); f.flush();
  assert.equal(snapshot(f).bindings[0].state, "page_changed");
  f.api.tabs.onUpdated.emit(7, { status: "complete" }, { id: 7, url: page }); f.flush();
  assert.equal(snapshot(f).bindings[0].reason, "page_ready");
  f.api.permissions.onRemoved.emit({ permissions: ["cookies"] }); f.flush();
  const generation = snapshot(f).bindings[0].generation;
  assert.equal(snapshot(f).bindings[0].state, "permission_required");
  f.api.cookies.onChanged.emit(cookie()); f.flush();
  assert.equal(snapshot(f).bindings[0].generation, generation);
  f.api.permissions.onAdded.emit({ permissions: ["cookies"] }); f.flush();
  assert.equal(snapshot(f).bindings[0].state, "permission_required");
  assert.equal(f.calls.filter((call) => call === "materials").length, 0);
  f.api.tabs.onRemoved.emit(7); f.flush();
  assert.equal(snapshot(f).bindings[0].state, "page_not_found");
  await f.session.close();
});

test("cancel/close removes every listener and timer; a fresh native session starts dirty without replay", async () => {
  const f = fixture();
  await f.session.receive(command());
  f.api.cookies.onChanged.emit(cookie());
  await f.session.receive(cancel());
  assert.equal(f.frames.at(-1).result.code, "cancelled");
  assert.equal(f.timers.size, 0);
  for (const event of [f.api.cookies.onChanged, f.api.permissions.onAdded, f.api.permissions.onRemoved, f.api.tabs.onRemoved, f.api.tabs.onUpdated, f.api.tabs.onReplaced]) {
    assert.equal(event.listeners.size, 0);
  }
  await f.session.receive(probe());
  assert.equal(f.frames.at(-1).result.type, "tabs");
  await f.session.close();
  const restarted = fixture();
  assert.equal(restarted.frames.length, 0);
  assert.equal(restarted.api.cookies.onChanged.listeners.size, 0);
  await restarted.session.receive(command());
  assert.equal(snapshot(restarted).bindings[0].reason, "subscribed");
  await restarted.session.close();
});

test("cancel during subscription setup retains the original slot until the Chrome API drains", async () => {
  const f = fixture();
  let release, started;
  const ready = new Promise((resolve) => { started = resolve; });
  f.api.cookies.getAllCookieStores = () => { started(); return new Promise((resolve) => { release = resolve; }); };
  const setup = f.session.receive(command());
  await ready;
  const cancelled = f.session.receive(cancel());
  await f.session.receive(probe());
  assert.equal(f.frames.at(-1).result.code, "busy");
  assert.ok(f.session.active);
  release([{ id: "store-1", tabIds: [7] }]);
  await Promise.all([setup, cancelled]);
  assert.equal(f.frames.at(-1).result.code, "cancelled");
  assert.equal(f.api.cookies.onChanged.listeners.size, 0);
  assert.equal(f.session.active, undefined);
  await f.session.close();
});

test("watch admission rejects unknown keys, duplicate account/binding, scripts and budgets before any Chrome API", async () => {
  const invalid = [];
  for (const mutate of [
    (c) => { c.bindings[0].cookie_store = "rule-chosen"; },
    (c) => { c.bindings[0].collection.script = "fetch('secret')"; },
    (c) => { c.bindings[0].collection.collector.capability = "download_script"; },
    (c) => { c.bindings.push(structuredClone(c.bindings[0])); },
    (c) => { c.bindings = Array.from({ length: 17 }, (_, i) => ({ ...binding(), binding_id: id(20 + i), account_id: id(30 + i) })); },
    (c) => { c.bindings[0].rule_ref.declaration_digest = "A".repeat(64); },
    (c) => { c.bindings[0].page_url = "https://other.test/"; },
    (c) => { c.bindings[0].collection.fields[0].id = "__proto__"; }
  ]) { const c = command(); mutate(c); invalid.push(c); }
  for (const c of invalid) {
    const f = fixture(); await f.session.receive(c);
    assert.equal(f.frames.at(-1).result.code, "invalid_request");
    assert.deepEqual(f.calls, []);
    await f.session.close();
  }
  const oversized = command(); oversized.bindings[0].rule_ref.artifact = "x".repeat(32768);
  assert.throws(() => validateNativeCommand(oversized, now), (error) => error.code === "resource_exhausted");
});

test("port close removes watchers immediately but joins an admitted material read before reconnect is possible", async () => {
  const f = fixture();
  await f.session.receive(command());
  let release, started;
  const ready = new Promise((resolve) => { started = resolve; });
  f.api.cookies.getAll = () => { started(); return new Promise((resolve) => { release = resolve; }); };
  const collection = f.session.receive(credentials());
  await ready;
  let joined = false;
  const close = f.session.close().then(() => { joined = true; });
  await Promise.resolve();
  assert.equal(joined, false);
  assert.equal(f.api.cookies.onChanged.listeners.size, 0);
  assert.equal(f.timers.size, 0);
  const before = f.frames.length;
  release([]);
  await Promise.all([collection, close]);
  assert.equal(joined, true);
  assert.equal(f.frames.length, before);
  assert.equal(f.session.active, undefined);
});

test("invalid or duplicate subscription identities cannot masquerade as a terminal while listeners remain", async () => {
  for (const value of [{ ...command(), extra: true }, command()]) {
    const f = fixture();
    await f.session.receive(command());
    const before = f.frames.length;
    await f.session.receive(value);
    assert.equal(f.session.closed, true);
    assert.equal(f.frames.length, before);
    assert.equal(f.api.cookies.onChanged.listeners.size, 0);
    await f.session.close();
  }
});

test("a replaced tab is reported as unavailable and is never followed to the replacement tab", async () => {
  const f = fixture();
  await f.session.receive(command());
  f.api.tabs.onReplaced.emit(8, 7); f.flush();
  assert.equal(snapshot(f).bindings[0].state, "page_not_found");
  f.api.tabs.onUpdated.emit(8, { status: "complete" }, { id: 8, url: page }); f.flush();
  assert.equal(snapshot(f).bindings[0].state, "page_not_found");
  await f.session.close();
});

test("default timers preserve the browser receiver through initial dirty, debounce and cancel", async () => {
  const originalSetTimeout = globalThis.setTimeout, originalClearTimeout = globalThis.clearTimeout;
  const pending = new Map(), delays = [], cleared = [];
  let nextTimer = 0;
  // Web IDL defaults a null/undefined receiver to the global, but rejects an
  // unrelated object. Node's timer functions and arrow mocks do not check this.
  globalThis.setTimeout = function (callback, delay, ...args) {
    if (this !== undefined && this !== null && this !== globalThis) throw new TypeError("Illegal invocation");
    const handle = ++nextTimer;
    delays.push(delay);
    pending.set(handle, () => callback(...args));
    return handle;
  };
  globalThis.clearTimeout = function (handle) {
    if (this !== undefined && this !== null && this !== globalThis) throw new TypeError("Illegal invocation");
    cleared.push(handle);
    pending.delete(handle);
  };
  try {
    const f = fixture({ defaultTimers: true });
    for (const receiver of [undefined, null, globalThis]) {
      const handle = Reflect.apply(globalThis.setTimeout, receiver, [() => {}, 100]);
      Reflect.apply(globalThis.clearTimeout, receiver, [handle]);
    }
    assert.throws(() => Reflect.apply(globalThis.setTimeout, f.session.watch, [() => {}, 100]), TypeError);
    assert.throws(() => Reflect.apply(globalThis.clearTimeout, f.session.watch, [undefined]), TypeError);
    assert.equal(pending.size, 0);
    delays.length = 0;
    cleared.length = 0;

    await f.session.receive(command());
    assert.deepEqual(f.frames[0], { version: 1, type: "result", request_id: id(1), result: { type: "watching" } });
    assert.deepEqual(snapshot(f), { request_id: id(1), sequence: 1, bindings: [{ binding_id: id(2), generation: 1, state: "dirty", reason: "subscribed" }] });
    assert.equal(f.session.active, undefined);
    assert.deepEqual(cleared, [undefined]);

    f.api.cookies.onChanged.emit({ ...cookie(), removed: true, cause: "overwrite" });
    f.api.cookies.onChanged.emit({ ...cookie(), removed: false, cause: "explicit" });
    assert.deepEqual(delays, [100]);
    assert.equal(pending.size, 1);
    const [handle, callback] = pending.entries().next().value;
    pending.delete(handle);
    callback();
    assert.equal(cleared.at(-1), handle);
    assert.equal(snapshot(f).sequence, 2);
    assert.deepEqual(snapshot(f).bindings[0], { binding_id: id(2), generation: 2, state: "dirty", reason: "cookie_changed" });

    f.api.cookies.onChanged.emit(cookie());
    assert.deepEqual(delays, [100, 100]);
    assert.equal(pending.size, 1);
    await f.session.receive(cancel());
    assert.equal(pending.size, 0);
    assert.deepEqual(f.frames.at(-1), { version: 1, type: "result", request_id: id(1), result: { type: "error", code: "cancelled" } });
    for (const event of [f.api.cookies.onChanged, f.api.permissions.onAdded, f.api.permissions.onRemoved, f.api.tabs.onRemoved, f.api.tabs.onUpdated, f.api.tabs.onReplaced]) {
      assert.equal(event.listeners.size, 0);
    }
    await f.session.close();
  } finally {
    globalThis.setTimeout = originalSetTimeout;
    globalThis.clearTimeout = originalClearTimeout;
  }
});
