import assert from "node:assert/strict";
import test from "node:test";
import { NativeSession } from "../native-session.js";
import { MAX_OBSERVATION_BYTES, MAX_PENDING_OBSERVATIONS, OBSERVATION_TTL_MS } from "../credential-request-watch.js";

const start = 1_800_000_000_000;
const id = (n) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const deferred = () => { let resolve; const promise = new Promise((yes) => { resolve = yes; }); return { promise, resolve }; };
function event() {
  const listeners = new Set(), filters = [];
  return { listeners, filters, addListener(fn, ...args) { listeners.add(fn); filters.push(args); }, removeListener(fn) { listeners.delete(fn); },
    emit(...args) { for (const fn of [...listeners]) fn(...args); } };
}
function binding(index = 0) {
  return { binding_id: id(10 + index), account_id: id(20 + index), tab_id: 7 + index,
    page_url: "https://login.synthetic.test/session",
    rule_ref: { provider: "synthetic", artifact: "synthetic-artifact", declaration_digest: "a".repeat(64) },
    collection: { page_scopes: [{ origin: "https://login.synthetic.test", include_subdomains: false }],
      collector: { capability: "request_headers_v1", parameters: { cookie_root: "synthetic.test", scope: {
        origin: "https://api.synthetic.test", path: `/session/${index}`, path_match: "exact",
        required_headers: ["authorization"], optional_headers: ["x-extra"] } } },
      fields: [
        { id: "token", source: { kind: "header", name: "authorization", transform: "strip_bearer" }, required: true,
          validation: { kind: "header", max_bytes: 16384 } },
        { id: "nonce", source: { kind: "query", name: "nonce" }, required: true, validation: { kind: "hex", length: 16 } },
        { id: "extra", source: { kind: "header", name: "x-extra", transform: "none" }, required: false,
          validation: { kind: "header", max_bytes: 16384 } },
        { id: "user_agent", source: { kind: "user_agent" }, required: true, validation: { kind: "header", max_bytes: 1024 } }
      ] } };
}
function fixture(bindings = [binding()]) {
  const clock = { now: start }, frames = [], timers = new Map(), calls = [], stores = new Map(), tabs = new Map();
  for (const b of bindings) { stores.set(b.tab_id, "selected"); tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url }); }
  const api = {
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(), async get(tabId) { calls.push("tab"); return { ...tabs.get(tabId) }; } },
    permissions: { onAdded: event(), onRemoved: event(), async contains() { calls.push("permission"); return true; } },
    cookies: { onChanged: event(), async getAllCookieStores() {
      calls.push("store");
      return [...new Set(stores.values())].map((store) => ({ id: store, tabIds: [...stores].filter(([, value]) => value === store).map(([tab]) => tab) }));
    }, getAll() { assert.fail("Header watch must not read cookies"); } },
    webRequest: { onBeforeRequest: event(), onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() },
    storage: { local: { set() { assert.fail("No material persistence"); } }, session: { set() { assert.fail("No material persistence"); } } },
    scripting: { executeScript() { assert.fail("No script injection"); } }
  };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => clock.now, userAgent: () => "Synthetic UA" });
  session.watch.schedule = (callback, delay) => { const key = {}; timers.set(key, { callback, at: clock.now + delay }); return key; };
  session.watch.unschedule = (key) => timers.delete(key);
  const advance = (ms) => {
    clock.now += ms;
    for (;;) {
      const due = [...timers].find(([, value]) => value.at <= clock.now);
      if (!due) break;
      timers.delete(due[0]); due[1].callback();
    }
  };
  const watch = async (requestId = id(1)) => {
    await session.receive({ version: 1, type: "watch_credentials", request_id: requestId, bindings, expires_at_ms: clock.now + 60000 });
    assert.equal(frames.find((frame) => frame.request_id === requestId)?.result.type, "watching");
  };
  const command = (b = bindings[0], request = 100) => ({ version: 1, type: "credentials", request_id: id(request), page_url: b.page_url, tab_id: b.tab_id,
    target: { version: 1, session_id: id(2), provider: b.rule_ref.provider, account_id: b.account_id, account_label: "Synthetic account",
      remote_id: "synthetic", node_id: "synthetic", account_revision: "1", credential_revision: "0",
      expires_at_ms: clock.now + OBSERVATION_TTL_MS, rule_ref: structuredClone(b.rule_ref), collection: structuredClone(b.collection) },
    expires_at_ms: clock.now + OBSERVATION_TTL_MS });
  const request = (b = bindings[0], name = "synthetic-request", token = "synthetic-secret") => ({ requestId: name,
    tabId: b.tab_id, frameId: 0, type: "xmlhttprequest", method: "GET", initiator: new URL(b.page_url).origin,
    url: `${b.collection.collector.parameters.scope.origin}${b.collection.collector.parameters.scope.path}?nonce=0123456789abcdef`,
    requestHeaders: [{ name: "authorization", value: `Bearer ${token}` }] });
  const headers = (details, overrides = {}) => api.webRequest.onHeadersReceived.emit({ ...details, statusCode: 200, responseHeaders: [], ...overrides });
  const complete = (details, overrides = {}) => api.webRequest.onCompleted.emit({ ...details, statusCode: 200, ...overrides });
  const observe = (details = request()) => { api.webRequest.onBeforeSendHeaders.emit(details); headers(details); complete(details); };
  return { api, session, clock, frames, calls, timers, tabs, stores, bindings, watch, advance, command, request, headers, complete, observe,
    snapshot: () => frames.filter((frame) => frame.type === "credential_watch").at(-1).snapshot,
    result: (request = 100) => frames.find((frame) => frame.request_id === id(request))?.result,
    pool: () => session.watch.current.requests };
}
const unavailable = (operation) => assert.throws(operation, (error) => error.code === "credential_observation_unavailable");

function assertGenerationSnapshots(f) {
  // The existing receiver's CredentialWatchSnapshot::validate contract.
  let previous;
  for (const { snapshot } of f.frames.filter((frame) => frame.type === "credential_watch")) {
    assert.equal(snapshot.request_id, id(1));
    assert.ok(Number.isSafeInteger(snapshot.sequence) && snapshot.sequence > (previous?.sequence ?? 0));
    assert.ok(new TextEncoder().encode(JSON.stringify(snapshot)).length <= 32768);
    assert.equal(snapshot.bindings.length, f.bindings.length);
    snapshot.bindings.forEach((change, index) => {
      assert.equal(change.binding_id, f.bindings[index].binding_id);
      assert.ok(Number.isSafeInteger(change.generation) && change.generation > 0 && change.generation <= snapshot.sequence);
      assert.ok(({ dirty: ["subscribed", "cookie_changed", "request_observed", "page_ready"],
        permission_required: ["permission_changed"], page_changed: ["page_changed"], page_not_found: ["page_closed"] })[change.state]?.includes(change.reason));
      if (previous) {
        const before = previous.bindings[index];
        assert.ok(change.generation >= before.generation);
        if (change.generation === before.generation) assert.deepEqual(change, before, "An unchanged generation must retain identical snapshot contents");
      }
    });
    previous = snapshot;
  }
  assert.ok(previous, "The initial snapshot must be emitted");
}

for (const beforeActivate of [false, true]) test(`retracting an invalidated observation ${beforeActivate ? "before activation" : "before debounce"} preserves both bindings' generation contract`, async () => {
  const header = binding(), cookie = binding(1);
  cookie.collection.collector = { capability: "cookies_v1", parameters: { root: "synthetic.test", names: ["sid"] } };
  cookie.collection.fields = [{ id: "cookie", source: { kind: "cookie_header" }, required: true,
    validation: { kind: "cookie", required: ["sid"], allowed: ["sid"], token_values: false } }];
  const f = fixture([header, cookie]), installed = deferred(), release = deferred();
  const dirtyCookie = () => f.api.cookies.onChanged.emit({ cookie: { name: "sid", storeId: "selected", domain: ".synthetic.test", path: "/" } });
  f.api.cookies.getAll = async (query) => {
    assert.equal(query.url, cookie.page_url);
    assert.equal(query.storeId, "selected");
    return [{ name: "sid", value: "synthetic-cookie", storeId: "selected", domain: ".synthetic.test", path: "/" }];
  };
  if (beforeActivate) {
    const get = f.api.tabs.get;
    f.api.tabs.get = async (tabId) => {
      if (f.session.watch.current && !f.session.watch.current.active) { installed.resolve(); await release.promise; }
      return get(tabId);
    };
  }
  const starting = f.watch();
  try {
    if (beforeActivate) { await installed.promise; assert.equal(f.frames.length, 0); }
    else await starting;
    f.observe(f.request(header, "complete-before-flush"));
    const failed = f.request(header, "failed-before-flush");
    f.api.webRequest.onBeforeSendHeaders.emit(failed);
    f.headers(failed, { statusCode: 401 });
    dirtyCookie();
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    if (beforeActivate) { release.resolve(); await starting; }
    else f.advance(100);
    assert.deepEqual(f.snapshot().bindings, [
      { binding_id: header.binding_id, generation: 1, state: "dirty", reason: "subscribed" },
      { binding_id: cookie.binding_id, generation: beforeActivate ? 1 : 2, state: "dirty", reason: "cookie_changed" }
    ]);
    unavailable(() => f.session.watch.read(f.command(header), "selected"));
    dirtyCookie(); f.advance(100);
    assert.equal(f.snapshot().bindings[1].generation, beforeActivate ? 2 : 3);
    await f.session.receive(f.command(header));
    assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
    await f.session.receive(f.command(cookie, 101));
    assert.equal(f.result(101).type, "credentials");
    assert.equal(f.result(101).refresh.materials[0].value.value, "sid=synthetic-cookie");
    assert.equal(f.session.closed, false);
    assert.equal(f.session.watch.requestId, id(1));
    assertGenerationSnapshots(f);
  } finally { release.resolve(); await starting; await f.session.close(); }
});

test("one completed GET before credentials dispatch is sufficient, with no second request or self-trigger", async () => {
  const f = fixture();
  await f.watch();
  const request = f.request();
  assert.equal(f.api.webRequest.onBeforeRequest.listeners.size, 0);
  f.api.webRequest.onBeforeSendHeaders.emit(request);
  f.advance(100);
  assert.equal(f.snapshot().sequence, 1);
  f.headers(request); f.advance(100);
  assert.equal(f.snapshot().sequence, 1, "Headers alone are not request completion");
  f.complete(request); f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "request_observed");
  assert.equal(f.snapshot().sequence, 2);
  assert.doesNotMatch(JSON.stringify(f.snapshot()), /synthetic-secret|0123456789abcdef/);
  const before = f.snapshot();
  await f.session.receive(f.command());
  assert.equal(f.result().type, "credentials");
  assert.equal(f.result().refresh.materials[0].value.value, "synthetic-secret");
  assert.equal(f.result().refresh.captured_at_ms, start);
  assert.equal(f.result().refresh.expires_at_ms, start + OBSERVATION_TTL_MS);
  f.api.cookies.onChanged.emit({ cookie: { name: "sid", storeId: "selected", domain: ".synthetic.test", path: "/" } });
  f.api.tabs.onUpdated.emit(7, { status: "complete" }, f.tabs.get(7));
  f.advance(100);
  assert.deepEqual(f.snapshot(), before, "Reading or unrelated cookie changes must not replace request_observed");
  await f.session.close();
  assert.equal(f.timers.size, 0);
});

test("an exact-page reload retains its early successful GET until page completion without a second request", async () => {
  const f = fixture(), b = f.bindings[0];
  await f.watch();
  f.observe(f.request(undefined, "previous-document"));
  const old = f.request(undefined, "old-pending");
  f.api.webRequest.onBeforeSendHeaders.emit(old); f.headers(old);
  f.tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url, pendingUrl: b.page_url, status: "loading" });
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, f.tabs.get(b.tab_id));
  f.complete(old);
  assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
  const current = f.request(undefined, "current-document", "current-secret");
  f.observe(current); f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "page_changed");
  unavailable(() => f.session.watch.read(f.command(), "selected"));
  f.tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url, status: "complete" });
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id));
  f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "request_observed");
  await f.session.receive(f.command());
  assert.equal(f.result().refresh.materials[0].value.value, "current-secret");
  assert.equal(f.result().refresh.captured_at_ms, start);
  const snapshot = structuredClone(f.snapshot());
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id)); f.advance(100);
  assert.deepEqual(f.snapshot(), snapshot, "Repeated completion must not create another collection");
  assertGenerationSnapshots(f);
  await f.session.close();
});

test("reload capture rejects a different pending page and clears early material on subsequent navigation", async () => {
  for (const change of [
    { pendingUrl: "https://login.synthetic.test/other" },
    { url: "https://login.synthetic.test/other" }, { incognito: true }
  ]) {
    const f = fixture(), b = f.bindings[0]; await f.watch();
    const loading = { id: b.tab_id, url: b.page_url, status: "loading" };
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, loading);
    f.observe(f.request(undefined, "before-navigation"));
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, { ...loading, ...change });
    f.observe(f.request(undefined, "wrong-page")); f.advance(100);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id)); f.advance(100);
    assert.equal(f.snapshot().bindings[0].reason, "page_ready");
    unavailable(() => f.session.watch.read(f.command(), "selected"));
    assertGenerationSnapshots(f);
    await f.session.close();
  }
});

test("page completion cannot extend the TTL of an early reload observation", async () => {
  const f = fixture(), b = f.bindings[0]; await f.watch();
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, f.tabs.get(b.tab_id));
  f.observe(); f.advance(OBSERVATION_TTL_MS);
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id)); f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "page_ready");
  assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
  unavailable(() => f.session.watch.read(f.command(), "selected"));
  assertGenerationSnapshots(f);
  await f.session.close();
});

test("an empty binding releases the operation immediately and cannot block another binding's ready material", async () => {
  const f = fixture([binding(), binding(1)]);
  await f.watch();
  f.observe(f.request(f.bindings[1], "second", "second-secret"));
  await f.session.receive(f.command());
  assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
  assert.equal(f.session.lastFailure, "credential_observation_unavailable");
  assert.equal(f.session.active, undefined);
  await f.session.receive(f.command(f.bindings[1], 101));
  assert.equal(f.result(101).refresh.materials[0].value.value, "second-secret");
  assert.equal(f.api.webRequest.onBeforeSendHeaders.listeners.size, 2, "No operation-specific waiting observer is installed");
  await f.session.close();
});

test("repeated reads preserve original observation time and TTL under new target/command deadlines", async () => {
  const f = fixture();
  await f.watch(); f.observe();
  f.advance(1000);
  await f.session.receive(f.command());
  f.advance(1000);
  await f.session.receive(f.command(f.bindings[0], 101));
  for (const result of [f.result(), f.result(101)]) assert.deepEqual(
    [result.refresh.captured_at_ms, result.refresh.expires_at_ms], [start, start + OBSERVATION_TTL_MS]);
  const shorter = f.command(f.bindings[0], 102);
  shorter.target.expires_at_ms = start + 10000;
  shorter.expires_at_ms = start + 5000;
  await f.session.receive(shorter);
  assert.deepEqual([f.result(102).refresh.captured_at_ms, f.result(102).refresh.expires_at_ms], [start, start + 5000]);
  f.advance(OBSERVATION_TTL_MS - 2000);
  assert.equal(f.pool().usage.totalBytes, 0, "Expiry releases memory without a read");
  await f.session.receive(f.command(f.bindings[0], 103));
  assert.deepEqual(f.result(103), { type: "error", code: "capture_failed" });
  assert.equal(f.session.lastFailure, "credential_observation_unavailable");
  await f.session.close();
});

test("native request headers have no no-watch fallback", async () => {
  const f = fixture();
  await f.session.receive(f.command());
  assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
  assert.equal(f.session.lastFailure, "credential_observation_unavailable");
  assert.equal(f.api.webRequest.onBeforeSendHeaders.listeners.size, 0);
  await f.session.close();
});

test("watch matching isolates account, rule, collection, exact page, tab and actual cookie store", async () => {
  const f = fixture();
  await f.watch(); f.observe();
  for (const change of [
    (c) => { c.target.account_id = id(99); }, (c) => { c.target.rule_ref.artifact += "-other"; },
    (c) => { c.target.rule_ref.declaration_digest = "b".repeat(64); },
    (c) => { c.target.collection.collector.parameters.scope.path += "/other"; },
    (c) => { c.target.collection.fields[0].validation.max_bytes = 100; },
    (c) => { c.page_url += "?other"; }, (c) => { c.tab_id++; }
  ]) {
    const command = f.command(); change(command);
    unavailable(() => f.session.watch.read(command, "selected"));
  }
  const reordered = f.command();
  reordered.target.rule_ref = Object.fromEntries(Object.entries(reordered.target.rule_ref).reverse());
  assert.equal(f.session.watch.read(reordered, "selected").headers.authorization, "Bearer synthetic-secret");
  f.stores.set(7, "other");
  await f.session.receive(f.command());
  assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
  assert.equal(f.pool().usage.totalBytes, 0);
  f.stores.set(7, "selected");
  unavailable(() => f.session.watch.read(f.command(), "selected"));
  await f.session.close();
});

test("only the exact normal GET, page initiator and store can contribute a request observation", async () => {
  const f = fixture();
  await f.watch();
  for (const change of [{ tabId: 8 }, { frameId: 1 }, { method: "POST" }, { type: "image" },
    { initiator: "https://other.synthetic.test" }, { cookieStoreId: "other" }, { incognito: true },
    { url: "https://api.synthetic.test/session/0/extra?nonce=0123456789abcdef" },
    { url: "https://api.synthetic.test.evil.invalid/session/0?nonce=0123456789abcdef" },
    { url: "https://user@api.synthetic.test/session/0?nonce=0123456789abcdef" },
    { url: "https://api.synthetic.test/session/0?nonce=0123456789abcdef#fragment" }]) f.observe({ ...f.request(), ...change });
  f.advance(100);
  assert.equal(f.snapshot().sequence, 1);
  unavailable(() => f.session.watch.read(f.command(), "selected"));
  assert.equal(f.pool().usage.totalBytes, 0);
  f.observe();
  assert.ok(f.session.watch.read(f.command(), "selected"));
  await f.session.close();
});

test("all required field, duplicate, query/header and URL budgets apply before any ready notification", async () => {
  const changes = [
    (r) => { r.requestHeaders = []; },
    (r) => { r.requestHeaders.push(r.requestHeaders[0]); },
    (r) => { r.requestHeaders[0].value = "Bearer invalid\r\nheader"; },
    (r) => { r.requestHeaders[0].value = "Bearer " + "é".repeat(8193); },
    (r) => { r.requestHeaders[0].value = "not-bearer"; },
    (r) => { r.url = r.url.split("?")[0]; },
    (r) => { r.url += "&nonce=0123456789abcdef"; },
    (r) => { r.url = r.url.replace("0123456789abcdef", "not-hex"); },
    (r) => { r.url = r.url.replace("0123456789abcdef", "%0A"); },
    (r) => { r.url += "&ignored=" + "x".repeat(16384); },
    (r) => { r.requestId = "x".repeat(257); },
    (r) => { r.requestHeaders[0].value = "Bearer " + "x".repeat(16377); r.requestHeaders.push({ name: "x-extra", value: "y".repeat(16384) }); }
  ];
  for (const change of changes) {
    const f = fixture();
    await f.watch(); const request = f.request(); change(request); f.observe(request); f.advance(100);
    assert.equal(f.snapshot().sequence, 1);
    assert.equal(f.pool().usage.totalBytes, 0);
    unavailable(() => f.session.watch.read(f.command(), "selected"));
    await f.session.close();
  }
});

test("failed, redirected, challenged, incomplete and late responses clear the binding without backfill", async () => {
  for (const change of [401, 403, 429, 302, 500, "challenge", "url", "frame", "missing-status", "error", "incomplete", "completed-error"]) {
    const f = fixture(); await f.watch(); f.observe(f.request(undefined, "old-ready"));
    const request = f.request(undefined, "invalid"), late = f.request(undefined, "late");
    f.api.webRequest.onBeforeSendHeaders.emit(request);
    f.api.webRequest.onBeforeSendHeaders.emit(late); f.headers(late);
    const overrides = typeof change === "number" ? { statusCode: change }
      : change === "challenge" ? { responseHeaders: [{ name: "cf-mitigated", value: "challenge" }] }
      : change === "url" ? { url: request.url + "&changed=1" }
      : change === "frame" ? { frameId: 1 } : change === "missing-status" ? { statusCode: undefined } : {};
    if (change === "error") f.api.webRequest.onErrorOccurred.emit(request);
    else if (change === "incomplete") f.complete(request);
    else { f.headers(request, overrides); if (change === "completed-error") f.complete(request, { statusCode: 500 }); }
    f.complete(late);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    unavailable(() => f.session.watch.read(f.command(), "selected"));
    await f.session.close();
  }
});

test("pending count and retained bytes share one budget across sixteen bindings", async () => {
  const f = fixture(Array.from({ length: 16 }, (_, index) => binding(index)));
  await f.watch();
  for (const [index, b] of f.bindings.entries()) for (let n = 0; n < 2; n++) {
    f.api.webRequest.onBeforeSendHeaders.emit(f.request(b, `pending-${index}-${n}`));
  }
  assert.equal(f.pool().usage.pending, MAX_PENDING_OBSERVATIONS);
  f.api.webRequest.onBeforeSendHeaders.emit(f.request(f.bindings[0], "overflow"));
  assert.equal(f.pool().usage.pending, 30, "Overflow only discards the contributing binding");
  const other = f.request(f.bindings[1], "pending-1-0");
  f.headers(other); f.complete(other);
  assert.ok(f.session.watch.read(f.command(f.bindings[1]), "selected"));
  await f.session.close();

  const g = fixture(Array.from({ length: 16 }, (_, index) => binding(index)));
  await g.watch();
  let highWater = 0, overflowed = false;
  for (let round = 0; round < 4; round++) for (const [index, b] of g.bindings.entries()) {
    const before = g.pool().usage.totalBytes;
    g.api.webRequest.onBeforeSendHeaders.emit(g.request(b, `large-${round}-${index}`, "x".repeat(12000)));
    const usage = g.pool().usage;
    highWater = Math.max(highWater, usage.totalBytes);
    overflowed ||= usage.totalBytes < before;
    assert.ok(usage.totalBytes <= MAX_OBSERVATION_BYTES);
    assert.ok(usage.pending <= MAX_PENDING_OBSERVATIONS);
  }
  assert.ok(overflowed);
  assert.ok(highWater > MAX_OBSERVATION_BYTES - 16384);
  g.advance(OBSERVATION_TTL_MS);
  assert.deepEqual(g.pool().usage, { pending: 0, totalBytes: 0 });
  await g.session.close();
});

test("navigation, tab replacement, revocation, cancellation and EOF erase ready/pending observations and reject late callbacks", async () => {
  for (const action of ["loading", "page", "removed", "replaced", "permission", "cancel", "close"]) {
    const f = fixture(); await f.watch(); f.observe(f.request(undefined, "ready"));
    const pending = f.request(undefined, "pending");
    f.api.webRequest.onBeforeSendHeaders.emit(pending); f.headers(pending);
    const pool = f.pool(), late = [...f.api.webRequest.onCompleted.listeners];
    if (action === "loading") f.api.tabs.onUpdated.emit(7, { status: "loading" }, f.tabs.get(7));
    if (action === "page") f.api.tabs.onUpdated.emit(7, { url: "https://login.synthetic.test/elsewhere" }, { id: 7, url: "https://login.synthetic.test/elsewhere" });
    if (action === "removed") f.api.tabs.onRemoved.emit(7);
    if (action === "replaced") f.api.tabs.onReplaced.emit(9, 7);
    if (action === "permission") f.api.permissions.onRemoved.emit({ permissions: ["webRequest"] });
    if (action === "cancel") await f.session.receive({ version: 1, type: "cancel", request_id: id(1) });
    if (action === "close") await f.session.close();
    if (["loading", "page"].includes(action)) f.api.tabs.onUpdated.emit(7, { status: "complete" }, f.tabs.get(7));
    if (action === "permission") f.api.permissions.onAdded.emit({ permissions: ["webRequest"] });
    for (const callback of late) callback({ ...pending, statusCode: 200 });
    assert.deepEqual(pool.usage, { pending: 0, totalBytes: 0 });
    unavailable(() => f.session.watch.read(f.command(), "selected"));
    if (action === "cancel") {
      await f.watch(id(3));
      for (const callback of late) callback({ ...pending, statusCode: 200 });
      unavailable(() => f.session.watch.read(f.command(), "selected"));
      f.observe(f.request(undefined, "new-subscription"));
      assert.ok(f.session.watch.read(f.command(), "selected"));
    }
    await f.session.close();
    assert.equal(f.timers.size, 0);
    for (const group of [f.api.webRequest, f.api.tabs, f.api.permissions, f.api.cookies]) {
      for (const value of Object.values(group)) if (value.listeners) assert.equal(value.listeners.size, 0);
    }
  }
});

test("cancellation or invalidation after a cached read retains the owner until its real Chrome call drains", async () => {
  for (const action of ["cancel", "close", "permission", "watch-cancel", "expired-observation"]) {
    const f = fixture(); await f.watch(); f.observe();
    // Start close to observation expiry so the independent command stays valid.
    if (action === "expired-observation") f.advance(OBSERVATION_TTL_MS - 10);
    const started = deferred(), read = deferred(), original = f.api.cookies.getAllCookieStores;
    let reads = 0;
    f.api.cookies.getAllCookieStores = () => ++reads === 2 ? (started.resolve(), read.promise) : original();
    const running = f.session.receive(f.command());
    await started.promise;
    let stop;
    if (action === "cancel") stop = f.session.receive({ version: 1, type: "cancel", request_id: id(100) });
    if (action === "close") stop = f.session.close();
    if (action === "permission") f.api.permissions.onRemoved.emit({ permissions: ["webRequest"] });
    if (action === "watch-cancel") stop = f.session.receive({ version: 1, type: "cancel", request_id: id(1) });
    if (action === "expired-observation") f.advance(10);
    assert.ok(f.session.active);
    assert.equal(f.result(), undefined, "An in-flight API call has no invented terminal");
    if (action !== "close") {
      await f.session.receive(f.command(f.bindings[0], 101));
      assert.deepEqual(f.result(101), { type: "error", code: "busy" });
    }
    read.resolve([{ id: "selected", tabIds: [7] }]);
    await Promise.all([running, stop]);
    assert.equal(f.session.active, undefined);
    assert.deepEqual(f.result(), action === "close" ? undefined : { type: "error", code: action === "cancel" ? "cancelled" : "capture_failed" });
    assert.equal(f.frames.filter((frame) => frame.request_id === id(100)).length, action === "close" ? 0 : 1);
    await f.session.close();
  }
});
