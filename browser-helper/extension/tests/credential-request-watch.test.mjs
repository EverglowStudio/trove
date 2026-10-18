import assert from "node:assert/strict";
import test from "node:test";
import { runInNewContext } from "node:vm";
import { NativeSession } from "../native-session.js";
import { MAX_OBSERVATION_BYTES, MAX_PENDING_OBSERVATIONS, OBSERVATION_TTL_MS } from "../credential-request-watch.js";
import { observeSessionRequest, requestScope } from "../credential-requests.js";
import { binding as providerBinding, materialObject } from "./credential-fixtures.mjs";

const start = 1_800_000_000_000;
const id = (n) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const docId = (n) => `ABCDEF0123456789${n.toString(16).toUpperCase().padStart(16, "0")}`;
const deferred = () => { let resolve; const promise = new Promise((yes) => { resolve = yes; }); return { promise, resolve }; };
function event() {
  const listeners = new Set(), filters = [];
  return { listeners, filters, addListener(fn, ...args) { listeners.add(fn); filters.push(args); }, removeListener(fn) { listeners.delete(fn); },
    emit(...args) { for (const fn of [...listeners]) fn(...args); } };
}
function responseDetails({ requestId, tabId, frameId, parentFrameId, documentId, documentLifecycle, type, method, initiator, url, timeStamp }) {
  return { requestId, tabId, frameId, parentFrameId, documentId, documentLifecycle, type, method, url, timeStamp,
    ...(initiator === undefined ? {} : { initiator }) };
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
const sessionBinding = () => ({ ...binding(), ...providerBinding("trove.session"), page_url: "https://www.session.example/home" });
const identityBinding = () => ({ ...binding(), ...providerBinding("trove.identity"), page_url: "https://identity.example/home" });
const watchBindings = [["generic", binding], ["session-capture", sessionBinding]];
function fixture(bindings = [binding()]) {
  const clock = { now: start }, frames = [], timers = new Map(), calls = [], stores = new Map(), tabs = new Map(), documents = new Map();
  for (const b of bindings) {
    stores.set(b.tab_id, "selected"); tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url }); documents.set(b.tab_id, docId(1000 + b.tab_id));
  }
  const document = (tabId = bindings[0].tab_id) => ({ frameId: 0, documentId: documents.get(tabId), result: { href: tabs.get(tabId)?.url } });
  const api = {
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(), async get(tabId) { calls.push("tab"); return { ...tabs.get(tabId) }; } },
    permissions: { onAdded: event(), onRemoved: event(), async contains() { calls.push("permission"); return true; } },
    cookies: { onChanged: event(), async getAllCookieStores() {
      calls.push("store");
      return [...new Set(stores.values())].map((store) => ({ id: store, tabIds: [...stores].filter(([, value]) => value === store).map(([tab]) => tab) }));
    }, getAll() { assert.fail("Header watch must not read cookies"); } },
    webRequest: { onBeforeRequest: event(), onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() },
    storage: { local: { set() { assert.fail("No material persistence"); } }, session: { set() { assert.fail("No material persistence"); } } },
    scripting: { async executeScript(injection) {
      calls.push("document");
      assert.deepEqual(injection.target, { tabId: injection.target.tabId, frameIds: [0] });
      const current = document(injection.target.tabId);
      const result = runInNewContext(`(${injection.func.toString()})()`, { location: Object.freeze({ href: current.result.href }) });
      assert.deepEqual(Object.keys(result), ["href"], "The document probe reads only href, with no page material or network access");
      assert.equal(result.href, current.result.href);
      return [current];
    } }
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
    tabId: b.tab_id, frameId: 0, parentFrameId: -1, type: "xmlhttprequest", method: "GET", initiator: new URL(b.page_url).origin, timeStamp: clock.now,
    documentId: documents.get(b.tab_id), documentLifecycle: "active",
    url: `${b.collection.collector.parameters.scope.origin}${b.collection.collector.parameters.scope.path}?${b.collection.collector.capability === "session_capture_v1" ? "secret" : "nonce"}=0123456789abcdef`,
    requestHeaders: [{ name: "authorization", value: `Bearer ${token}` }] });
  const headers = (details, overrides = {}) => api.webRequest.onHeadersReceived.emit({ ...responseDetails(details), statusCode: 200, statusLine: "HTTP/2 200", responseHeaders: [], ...overrides });
  const complete = (details, overrides = {}) => api.webRequest.onCompleted.emit({ ...responseDetails(details), statusCode: 200, statusLine: "HTTP/2 200", fromCache: false, ...overrides });
  const observe = (details = request()) => { api.webRequest.onBeforeSendHeaders.emit(details); headers(details); complete(details); };
  const read = (value = command(), storeId = "selected", current = document(value.tab_id)) => session.watch.read(value, storeId, current);
  return { api, session, clock, frames, calls, timers, tabs, stores, documents, document, bindings, watch, advance, command, request, headers, complete, observe, read,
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
    unavailable(() => f.read(f.command(header), "selected"));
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
  assert.equal(f.calls.filter((name) => name === "document").length, 2, "The owned operation probes before reading and immediately before returning");
  assert.equal(f.calls.at(-1), "document", "The final document check follows finalStore, with no later Chrome await");
  f.api.cookies.onChanged.emit({ cookie: { name: "sid", storeId: "selected", domain: ".synthetic.test", path: "/" } });
  f.api.tabs.onUpdated.emit(7, { status: "complete" }, f.tabs.get(7));
  f.advance(100);
  assert.deepEqual(f.snapshot(), before, "Reading or unrelated cookie changes must not replace request_observed");
  await f.session.close();
  assert.equal(f.timers.size, 0);
});

for (const [name, makeBinding] of watchBindings) test(`${name}: response events may omit initiator only after the sent request passes the full scope`, async () => {
  for (const [omitHeaders, omitCompleted] of [[true, false], [false, true], [true, true]]) {
    const f = fixture([makeBinding()]);
    try {
      await f.watch();
      const request = f.request();
      f.observe({ ...request, initiator: undefined });
      assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 }, "Sent still requires the exact initiator");
      f.api.webRequest.onBeforeSendHeaders.emit(request);
      f.headers(omitHeaders ? { ...request, initiator: undefined } : request);
      f.advance(100);
      assert.equal(f.snapshot().sequence, 1, "Headers alone never publish an observation");
      f.complete(omitCompleted ? { ...request, initiator: undefined } : request);
      f.advance(100);
      assert.equal(f.snapshot().bindings[0].reason, "request_observed");
      assert.equal(f.session.watch.lastFailure, null);
      await f.session.receive(f.command());
      assert.equal(f.result().type, "credentials");
      assert.deepEqual([f.result().refresh.captured_at_ms, f.result().refresh.expires_at_ms], [start, start + OBSERVATION_TTL_MS]);
      const values = materialObject(f.result().refresh.materials);
      assert.equal(values.capture?.page.headers.values[0].value ?? `Bearer ${values.token}`, "Bearer synthetic-secret");
      assertGenerationSnapshots(f);
    } finally { await f.session.close(); }
  }
});

test("response correlation rejects changed request identity or a present nonmatching initiator at either phase", async () => {
  for (const phase of ["headers", "complete"]) for (const change of [
    { requestId: "unobserved" }, { url: "https://www.session.example/api/user/info?secret=fedcba9876543210" },
    { tabId: 8 }, { frameId: 1 }, { method: "POST" }, { type: "image" },
    { documentId: undefined }, { documentId: docId(9000) }, { documentId: docId(1007).toLowerCase() },
    { initiator: "https://other.invalid" }, { initiator: null }, { cookieStoreId: "other" }, { incognito: true }
  ]) {
    const f = fixture([sessionBinding()]);
    try {
      await f.watch();
      const request = f.request(), response = { ...request, initiator: undefined };
      f.api.webRequest.onBeforeSendHeaders.emit(request);
      if (phase === "complete") f.headers(response);
      f[phase](response, change);
      if (phase === "headers") f.complete(response);
      f.advance(100);
      assert.equal(f.snapshot().sequence, 1);
      unavailable(() => f.read(f.command(), "selected"));
    } finally { await f.session.close(); }
  }
});

test("one-operation observer shares response correlation without weakening sent initiator validation", async () => {
  for (const initiator of [undefined, "https://www.session.example", "https://other.invalid", null]) {
    const f = fixture([sessionBinding()]), b = f.bindings[0], controller = new AbortController();
    const done = observeSessionRequest(f.api, { id: b.tab_id, url: b.page_url, origin: new URL(b.page_url).origin },
      requestScope(b.collection), { signal: controller.signal, expiresAt: start + OBSERVATION_TTL_MS, now: () => f.clock.now });
    try {
      const request = f.request();
      f.api.webRequest.onBeforeSendHeaders.emit({ ...request, initiator: undefined });
      f.headers({ ...request, initiator: undefined });
      assert.equal(f.api.webRequest.onBeforeSendHeaders.listeners.size, 1, "Unadmitted responses cannot settle the operation");
      f.api.webRequest.onBeforeSendHeaders.emit(request);
      f.headers({ ...request, initiator });
      if (initiator === undefined || initiator === new URL(b.page_url).origin) {
        const observation = await done;
        assert.equal(observation.headers.authorization, "Bearer synthetic-secret");
        assert.equal(observation.query.get("secret"), "0123456789abcdef");
        assert.deepEqual([observation.observed_at_ms, observation.expires_at_ms], [start, start + OBSERVATION_TTL_MS]);
      } else await assert.rejects(done);
      for (const event of Object.values(f.api.webRequest)) assert.equal(event.listeners.size, 0);
    } finally { controller.abort(); await f.session.close(); }
  }
});

test("watch failures expose only fixed local categories and a valid observation clears only the watch diagnostic", async () => {
  const cases = [
    ["scope", (f, request) => f.api.webRequest.onBeforeSendHeaders.emit({ ...request, initiator: "https://other.invalid" })],
    ["headers", (f, request) => f.api.webRequest.onBeforeSendHeaders.emit({ ...request, requestHeaders: [] })],
    ["material", (f, request) => f.api.webRequest.onBeforeSendHeaders.emit({ ...request, requestHeaders: [{ name: "authorization", value: "not-bearer" }] })],
    ["budget", (f) => { for (let n = 0; n <= MAX_PENDING_OBSERVATIONS; n++) f.api.webRequest.onBeforeSendHeaders.emit(f.request(undefined, `pending-${n}`)); }],
    ["response_scope", (f, request) => { f.api.webRequest.onBeforeSendHeaders.emit(request); f.headers(request, { initiator: "https://other.invalid" }); }],
    ["response_status", (f, request) => { f.api.webRequest.onBeforeSendHeaders.emit(request); f.headers(request, { statusCode: 401 }); }],
    ["response_order", (f, request) => { f.api.webRequest.onBeforeSendHeaders.emit(request); f.complete(request); }],
    ["network", (f, request) => { f.api.webRequest.onBeforeSendHeaders.emit(request);
      f.api.webRequest.onErrorOccurred.emit({ ...responseDetails(request), error: "net::ERR_PRIVATE_SYNTHETIC_CONTEXT" }); }]
  ];
  for (const [category, trigger] of cases) {
    const f = fixture();
    try {
      assert.equal(f.session.lastFailure, null);
      await f.watch();
      trigger(f, f.request());
      const code = `credential_observation_${category}`;
      assert.equal(f.session.watch.lastFailure, code);
      assert.equal(f.session.lastFailure, code);
      const diagnostic = f.session.watch.observationDiagnostics[0];
      assert.equal(diagnostic.code, code);
      assert.equal(diagnostic.phase, ({ scope: "sent", headers: "sent", material: "sent", budget: "sent",
        response_scope: "headers_received", response_status: "headers_received", response_order: "completed", network: "failed" })[category]);
      if (category === "response_scope") assert.equal(diagnostic.checks.initiator_allowed, false);
      if (category === "response_status") assert.equal(diagnostic.checks.response_status, false);
      if (category === "response_order") assert.equal(diagnostic.checks.response_order, false);
      f.session.watch.recordFailure("https://private.invalid/?secret=do-not-retain");
      assert.equal(f.session.lastFailure, code, "Unknown values cannot enter the diagnostic channel");
      f.advance(100);
      assert.doesNotMatch(JSON.stringify({ lastFailure: f.session.lastFailure, frames: f.frames, diagnostics: f.session.watch.observationDiagnostics }),
        /synthetic-secret|0123456789abcdef|ABCDEF0123456789|PRIVATE_SYNTHETIC_CONTEXT|other.invalid|do-not-retain|pending-/);
      f.observe(f.request(undefined, "valid-after-failure"));
      assert.equal(f.session.watch.lastFailure, null);
      assert.equal(f.session.lastFailure, null);
      assert.equal(f.session.watch.observationDiagnostics[0].code, "completed");
      assert.ok(f.read(f.command(), "selected"));
      assert.equal(f.frames.some((frame) => frame.result?.type === "credentials"), false, "Observation does not claim credential persistence");
      trigger(f, f.request());
      assert.equal(f.session.watch.lastFailure, code);
      f.session.watch.clear();
      assert.equal(f.session.watch.lastFailure, null);
      assert.equal(f.session.lastFailure, null);
      assert.deepEqual(f.session.watch.observationDiagnostics, []);
    } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
  }
});

test("unmatched requests cannot report watch failures or replace the original command failure", async () => {
  const f = fixture();
  try {
    await f.watch();
    const diagnostics = f.session.watch.observationDiagnostics;
    for (const change of [{ tabId: 8 }, { type: "image" }, { url: "https://other.invalid/api" },
      { url: "https://api.synthetic.test/unrelated" }]) {
      f.observe({ ...f.request(), ...change, requestHeaders: [] });
      f.api.webRequest.onErrorOccurred.emit({ ...responseDetails(f.request()), ...change, error: "private-context" });
      assert.equal(f.session.lastFailure, null);
      assert.deepEqual(f.session.watch.observationDiagnostics, diagnostics, "Events outside the registered filter do not produce diagnostics");
    }
    await f.session.receive(f.command());
    assert.equal(f.session.lastFailure, "credential_observation_unavailable");
    f.api.webRequest.onBeforeSendHeaders.emit({ ...f.request(), requestHeaders: [] });
    assert.equal(f.session.watch.lastFailure, "credential_observation_headers");
    assert.equal(f.session.lastFailure, "credential_observation_unavailable", "The command failure retains priority");
    f.observe();
    assert.equal(f.session.watch.lastFailure, null);
    assert.equal(f.session.lastFailure, "credential_observation_unavailable", "An observation cannot erase a command failure");
    await f.session.receive(f.command(undefined, 101));
    assert.equal(f.result(101).type, "credentials");
    assert.equal(f.session.lastFailure, null);
  } finally { await f.session.close(); }
});

test("each binding retains one public observation diagnostic independently through request, response and reader phases", async () => {
  const f = fixture([sessionBinding(), binding(1)]), [first, second] = f.bindings;
  try {
    await f.watch();
    assert.deepEqual(f.session.watch.observationDiagnostics, f.bindings.map((b) => ({
      binding_id: b.binding_id, provider: b.rule_ref.provider, tab_id: b.tab_id, time_ms: start,
      phase: "watch", code: "observing", checks: {}
    })));
    const other = f.request(second);
    f.api.webRequest.onBeforeSendHeaders.emit(other); f.headers(other, { statusCode: 401 });
    const otherDiagnostic = f.session.watch.observationDiagnostics[1];
    const request = f.request(first), diagnostic = () => f.session.watch.observationDiagnostics[0];
    f.advance(1);
    f.api.webRequest.onBeforeSendHeaders.emit(request);
    assert.deepEqual(diagnostic(), { binding_id: first.binding_id, provider: "trove.session", tab_id: 7, time_ms: start + 1,
      phase: "sent", code: "admitted", checks: {
        store: "omitted", store_allowed: true, document_id: "valid", request_id: "valid", request_unique: true, url_budget: true,
        tab: true, frame: true, method: true, type: true, normal: true, initiator: "match", initiator_allowed: true,
        url_valid: true, origin: true, no_url_credentials: true, no_url_fragment: true, path: true
      } });
    f.headers({ ...request, initiator: undefined });
    assert.equal(diagnostic().phase, "headers_received");
    assert.equal(diagnostic().code, "admitted");
    assert.deepEqual(diagnostic().checks, { store: "omitted", store_allowed: true, document_id: "valid", document_match: "match",
      url_match: true, tab: true, frame: true, method: true, type: true, normal: true, initiator: "missing", initiator_allowed: true,
      response_status: true, response_order: true });
    f.complete({ ...request, initiator: undefined });
    assert.equal(diagnostic().phase, "completed");
    assert.equal(diagnostic().code, "completed");
    const reader = f.session.watch.credentialReader(f.command());
    assert.equal(reader.read("selected", f.document()).headers.authorization, "Bearer synthetic-secret");
    assert.equal(diagnostic().code, "read");
    assert.deepEqual(diagnostic().checks, { live: true, ready: true, epoch: true, store: "match", store_allowed: true,
      expiry: "unread", frame: true, document_id: "valid", page: true, document_match: "unselected", completed: true });
    reader.check("selected", f.document());
    assert.equal(diagnostic().code, "checked");
    assert.equal(diagnostic().checks.document_match, "match");
    assert.equal(diagnostic().checks.expiry, "valid");
    assert.deepEqual(f.session.watch.observationDiagnostics[1], otherDiagnostic, "Success elsewhere cannot replace another binding's failure");
    const before = diagnostic(), installed = f.session.watch.current.bindings[0];
    for (const [phase, code, checks] of [["reader", "private-error", {}], ["private-phase", "checked", {}],
      ["reader", "checked", { url: "https://private.invalid/?secret=private-value" }],
      ["reader", "checked", { document_id: docId(1007) }], ["reader", "checked", { page: "private-value" }]]) {
      f.session.watch.recordObservation(installed, phase, code, checks);
      assert.deepEqual(diagnostic(), before, "Arbitrary strings and extra fields cannot enter the public DTO");
    }
    const copy = diagnostic(); copy.code = "private-value"; copy.checks.document_id = docId(1007);
    assert.deepEqual(diagnostic(), before, "The getter cannot expose mutable retained state");
    assert.doesNotMatch(JSON.stringify(f.session.watch.observationDiagnostics), /synthetic-secret|0123456789abcdef|ABCDEF0123456789|synthetic-request|private-value|https:\/\/|authorization/);
    assert.equal(f.frames.some((frame) => frame.result?.type === "credentials"), false);
    assert.equal(f.calls.includes("document"), false, "Synchronous diagnostics start no Chrome operations");
    f.api.permissions.onRemoved.emit({ origins: ["https://*/*"] });
    assert.deepEqual(f.session.watch.observationDiagnostics, [], "Revoked bindings no longer publish diagnostics");
  } finally { await f.session.close(); assert.deepEqual(f.session.watch.observationDiagnostics, []); }
});

test("scope diagnostics project the actual rejected fields, including Chrome token identity, without retaining their values", async () => {
  const cases = [
    [{ frameId: 1 }, { frame: false }], [{ method: "POST" }, { method: false }], [{ incognito: true }, { normal: false }],
    [{ initiator: undefined }, { initiator: "missing", initiator_allowed: false }],
    [{ initiator: "https://private.invalid" }, { initiator: "mismatch", initiator_allowed: false }],
    [{ cookieStoreId: "private-store" }, { store: "mismatch", store_allowed: false }],
    [{ documentId: undefined }, { document_id: "missing" }], [{ documentId: null }, { document_id: "missing" }],
    ...[id(1007), "0".repeat(32), docId(1007).toLowerCase(), docId(1007).slice(1), docId(1007) + "\n", "G".repeat(32)]
      .map((documentId) => [{ documentId }, { document_id: "invalid" }]),
    [{ url: "https://api.synthetic.test/session/0/other?nonce=0123456789abcdef" }, { path: false }],
    [{ url: "https://api.synthetic.test/session/0?nonce=0123456789abcdef#private-fragment" }, { no_url_fragment: false }]
  ];
  const f = fixture();
  try {
    await f.watch();
    for (const [change, checks] of cases) {
      f.api.webRequest.onBeforeSendHeaders.emit({ ...f.request(), ...change });
      const diagnostic = f.session.watch.observationDiagnostics[0];
      assert.equal(diagnostic.phase, "sent");
      assert.equal(diagnostic.code, "credential_observation_scope");
      for (const [key, value] of Object.entries(checks)) assert.equal(diagnostic.checks[key], value);
      assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
      assert.doesNotMatch(JSON.stringify(diagnostic), /synthetic-secret|0123456789abcdef|ABCDEF0123456789|https:\/\/|private-/);
    }
    f.observe();
    assert.equal(f.read().headers.authorization, "Bearer synthetic-secret", "A real-shaped Chrome document token is accepted");
    assert.equal(f.session.watch.observationDiagnostics[0].checks.document_id, "valid");
  } finally { await f.session.close(); }
});

test("TokenIdentity validates request fields before identity collection and an idle binding releases the native slot", async () => {
  const b = identityBinding();
  b.collection.fields.find((field) => field.id === "client_id").validation.max_bytes = 16;
  const f = fixture([b, binding(1)]);
  try {
    await f.watch();
    await f.session.receive(f.command());
    assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
    assert.equal(f.session.lastFailure, "credential_observation_unavailable");
    assert.equal(f.session.active, undefined);
    f.observe(f.request(f.bindings[1], "other-binding"));
    await f.session.receive(f.command(f.bindings[1], 101));
    assert.equal(f.result(101).type, "credentials");

    const request = { ...f.request(), requestHeaders: [
      { name: "authorization", value: "synthetic-token" },
      { name: "x-client-id", value: "synthetic-client" },
      { name: "x-session-id", value: "synthetic-session" }
    ] };
    for (const requestHeaders of [request.requestHeaders.slice(1), [...request.requestHeaders, request.requestHeaders[0]],
      request.requestHeaders.map((header) => header.name === "x-client-id" ? { ...header, value: "x".repeat(17) } : header)]) {
      f.observe({ ...request, requestHeaders });
      unavailable(() => f.read(f.command(), "selected"));
    }
    f.advance(100);
    const before = structuredClone(f.snapshot());
    f.api.webRequest.onBeforeSendHeaders.emit(request); f.headers(request); f.advance(100);
    assert.deepEqual(f.snapshot(), before, "Headers alone cannot authorize collection");
    unavailable(() => f.read(f.command(), "selected"));
    f.complete(request); f.advance(100);
    assert.equal(f.snapshot().bindings[0].reason, "request_observed");
    assert.equal(f.read(f.command(), "selected").headers.authorization, "synthetic-token");
    assert.equal(f.api.webRequest.onBeforeRequest.listeners.size, 0);
    assertGenerationSnapshots(f);
  } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
});

test("TokenIdentity equal validated requests do not dirty again, changed fields do, and old readers retain their expiry", async () => {
  const f = fixture([identityBinding()]);
  try {
    await f.watch();
    const request = { ...f.request(), requestHeaders: [
      { name: "authorization", value: "synthetic-token" },
      { name: "x-client-id", value: "synthetic-client" },
      { name: "x-session-id", value: "synthetic-session" }
    ] };
    f.observe(request); f.advance(100);
    const reader = f.session.watch.credentialReader(f.command());
    const original = reader.read("selected", f.document()), before = structuredClone(f.snapshot());
    f.advance(1000);
    const duplicate = { ...request, requestId: "identity-me", url: "https://api.identity.example/api/v1/account/me?ngsw-bypass=true",
      requestHeaders: [...request.requestHeaders].reverse() };
    const observedAt = f.clock.now;
    f.api.webRequest.onBeforeSendHeaders.emit(duplicate); f.advance(1000);
    f.headers(duplicate); f.complete(duplicate); f.advance(100);
    assert.deepEqual(f.snapshot(), before, "The current-account GET must not schedule another capture");
    const latest = f.read(f.command(), "selected");
    assert.deepEqual([latest.observed_at_ms, latest.expires_at_ms], [observedAt, observedAt + OBSERVATION_TTL_MS]);
    assert.deepEqual([original.observed_at_ms, original.expires_at_ms], [start, start + OBSERVATION_TTL_MS]);
    f.advance(original.expires_at_ms - f.clock.now);
    unavailable(() => reader.check("selected", f.document()));
    assert.deepEqual(f.read(f.command(), "selected"), latest, "Reads cannot renew retained material");
    f.advance(latest.expires_at_ms - f.clock.now);
    unavailable(() => f.read(f.command(), "selected"));
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });

    f.observe({ ...request, requestId: "fresh-after-expiry" }); f.advance(100);
    for (const field of ["authorization", "x-client-id", "x-session-id"]) {
      const generation = f.snapshot().bindings[0].generation;
      request.requestHeaders.find((header) => header.name === field).value += "-changed";
      f.observe({ ...request, requestId: field }); f.advance(100);
      assert.equal(f.snapshot().bindings[0].generation, generation + 1, `${field} changes must dirty`);
      f.observe({ ...request, requestId: `${field}-same` }); f.advance(100);
      assert.equal(f.snapshot().bindings[0].generation, generation + 1);
    }
    assertGenerationSnapshots(f);
  } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
});

test("session-capture consumes the same completed user-info request and never renews its capture lifetime on read", async () => {
  const f = fixture([sessionBinding()]);
  try {
    await f.watch();
    const request = f.request();
    assert.equal(f.api.webRequest.onBeforeRequest.listeners.size, 0);
    f.api.webRequest.onBeforeSendHeaders.emit(request);
    f.advance(1000); f.headers(request); f.advance(1000);
    assert.equal(f.snapshot().sequence, 1, "Response headers alone cannot make the observation ready");
    f.complete(request); f.advance(100);
    assert.equal(f.snapshot().bindings[0].reason, "request_observed");
    assert.doesNotMatch(JSON.stringify(f.frames), /synthetic-secret|0123456789abcdef|Bearer|authorization/);
    const before = structuredClone(f.snapshot());
    for (const requestId of [100, 101, 102]) {
      f.advance(1000);
      const command = f.command(undefined, requestId);
      if (requestId === 102) command.expires_at_ms = start + 10000;
      await f.session.receive(command);
      const result = f.result(requestId);
      assert.equal(result.type, "credentials");
      const { capture, secret } = materialObject(result.refresh.materials);
      const expiresAt = requestId === 102 ? start + 10000 : start + OBSERVATION_TTL_MS;
      assert.equal(secret, "0123456789abcdef");
      assert.deepEqual(capture, { version: 1, capture_id: id(requestId), provider: "session",
        captured_at_ms: start, expires_at_ms: expiresAt,
        page: { url: f.bindings[0].page_url, title: "provider session", source_key: null,
          headers: { origin: "https://www.session.example", values: [
            { name: "authorization", value: "Bearer synthetic-secret" }, { name: "user-agent", value: "Synthetic UA" }
          ] } }, media: [] });
      assert.deepEqual([result.refresh.captured_at_ms, result.refresh.expires_at_ms], [start, expiresAt]);
    }
    f.api.cookies.onChanged.emit({ cookie: { name: "sid", storeId: "selected", domain: ".www.session.example", path: "/" } });
    f.api.tabs.onUpdated.emit(7, { status: "complete" }, f.tabs.get(7)); f.advance(100);
    assert.deepEqual(f.snapshot(), before, "Collection, cookies and repeated completion cannot self-trigger another read");
    assert.doesNotMatch(JSON.stringify(f.frames.filter((frame) => frame.type === "credential_watch")), /synthetic-secret|0123456789abcdef|Bearer|authorization/);
    for (const name of ["onBeforeSendHeaders", "onHeadersReceived", "onCompleted", "onErrorOccurred"]) {
      assert.equal(f.api.webRequest[name].filters.length, 1, "Collection never installs a second observer");
    }
    f.advance(start + OBSERVATION_TTL_MS - f.clock.now);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    await f.session.receive(f.command(undefined, 103));
    assert.deepEqual(f.result(103), { type: "error", code: "capture_failed" });
    assert.equal(f.session.lastFailure, "credential_observation_unavailable");
    assertGenerationSnapshots(f);
  } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
});

test("session-capture admits only exact scoped requests with one valid secret, Bearer authorization and complete 200 responses", async () => {
  const f = fixture([sessionBinding()]);
  try {
    await f.watch();
    const original = f.request(), baseUrl = original.url.split("?")[0];
    for (const change of [
      { tabId: 8 }, { frameId: 1 }, { initiator: "https://other.invalid" }, { cookieStoreId: "other" }, { incognito: true },
      { method: "POST" }, { type: "image" }, { url: `${baseUrl}/extra?secret=0123456789abcdef` },
      { url: original.url.replace("www.session.example", "www.session.example.evil.invalid") },
      { url: original.url.replace("https://", "https://user@") }, { url: `${original.url}#fragment` }
    ]) f.observe({ ...original, ...change });
    const invalidRequests = [
      { url: baseUrl }, { url: `${original.url}&secret=0123456789abcdef` },
      { url: `${baseUrl}?secret=not-hex` }, { url: `${baseUrl}?secret=%0A` },
      { requestHeaders: [] }, { requestHeaders: [...original.requestHeaders, ...original.requestHeaders] },
      { requestHeaders: [{ name: "authorization", value: "not-bearer" }] },
      { requestHeaders: [{ name: "authorization", value: "Bearer invalid\r\nheader" }] }
    ];
    for (const change of invalidRequests) f.observe({ ...original, ...change });
    for (const statusCode of [201, 204, 302, 401, 403, 429, 500]) {
      f.api.webRequest.onBeforeSendHeaders.emit(original);
      f.headers(original, { statusCode }); f.complete(original, { statusCode });
    }
    for (const overrides of [
      { responseHeaders: [{ name: "cf-mitigated", value: "challenge" }] }, { url: `${original.url}&changed=1` }
    ]) {
      f.api.webRequest.onBeforeSendHeaders.emit(original); f.headers(original, overrides); f.complete(original);
    }
    f.api.webRequest.onBeforeSendHeaders.emit(original); f.headers(original); f.complete(original, { statusCode: 204 });
    f.advance(100);
    assert.equal(f.snapshot().sequence, 1);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    await f.session.receive(f.command());
    assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
    assert.doesNotMatch(JSON.stringify(f.frames), /synthetic-secret|0123456789abcdef/);
    f.observe();
    await f.session.receive(f.command(undefined, 101));
    assert.equal(f.result(101).type, "credentials");
  } finally { await f.session.close(); }
});

for (const [name, makeBinding] of watchBindings) test(`${name}: an exact-page reload retains its early successful GET until page completion without a second request`, async () => {
  const f = fixture([makeBinding()]), b = f.bindings[0];
  await f.watch();
  f.observe(f.request(undefined, "previous-document"));
  const old = f.request(undefined, "old-pending");
  f.api.webRequest.onBeforeSendHeaders.emit(old); f.headers(old);
  const previousReader = f.session.watch.credentialReader(f.command());
  previousReader.read("selected", f.document());
  f.tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url, pendingUrl: b.page_url, status: "loading" });
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, f.tabs.get(b.tab_id));
  f.complete(old);
  assert.ok(f.pool().usage.totalBytes > 0, "A tab status cannot identify the document of retained material");
  f.documents.set(b.tab_id, docId(9000));
  const current = f.request(undefined, "current-document", "current-secret");
  f.api.webRequest.onBeforeSendHeaders.emit(current);
  for (const change of [{ title: "Updated title" }, { favIconUrl: "https://synthetic.test/favicon.ico" }, { audible: true }]) {
    f.api.tabs.onUpdated.emit(b.tab_id, change, f.tabs.get(b.tab_id));
    assert.equal(f.pool().usage.pending, 1, "Same-page loading metadata must retain the current pending request");
  }
  f.headers({ ...current, initiator: undefined });
  f.api.tabs.onUpdated.emit(b.tab_id, { title: "Another title" }, f.tabs.get(b.tab_id));
  f.complete({ ...current, initiator: undefined });
  f.api.tabs.onUpdated.emit(b.tab_id, { audible: false }, f.tabs.get(b.tab_id));
  f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "subscribed", "Loading retracts the unsent observation without inventing a page change");
  unavailable(() => f.read(f.command(), "selected"));
  f.tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url, status: "complete" });
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id));
  f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "request_observed");
  unavailable(() => previousReader.check("selected", f.document()));
  await f.session.receive(f.command());
  const values = materialObject(f.result().refresh.materials);
  assert.equal(values.capture?.page.headers.values[0].value ?? `Bearer ${values.token}`, "Bearer current-secret");
  assert.equal(f.result().refresh.captured_at_ms, start);
  const snapshot = structuredClone(f.snapshot());
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id)); f.advance(100);
  assert.deepEqual(f.snapshot(), snapshot, "Repeated completion must not create another collection");
  assertGenerationSnapshots(f);
  await f.session.close();
});

test("navigation diagnostics require an existing observation and clear on recovery or subscription teardown", async () => {
  for (const phase of ["pending", "latest"]) {
    const f = fixture([sessionBinding()]), b = f.bindings[0];
    try {
      await f.watch();
      const loading = { id: b.tab_id, url: b.page_url, pendingUrl: b.page_url, status: "loading" };
      f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, loading);
      assert.equal(f.session.lastFailure, null, "Starting a load with an empty pool is not a failure");
      const request = f.request();
      f.api.webRequest.onBeforeSendHeaders.emit(request);
      if (phase === "latest") { f.headers(request); f.complete(request); }
      const retained = f.pool().usage;
      assert.ok(retained.totalBytes > 0);
      f.api.tabs.onUpdated.emit(b.tab_id, { title: "Same reload title" }, loading);
      assert.deepEqual(f.pool().usage, retained);
      assert.equal(f.session.lastFailure, null, "Unrelated metadata neither clears nor diagnoses observations");
      f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, loading);
      assert.deepEqual(f.pool().usage, retained, "Repeated same-page loading does not identify a different document");
      assert.equal(f.session.lastFailure, null);
      const elsewhere = { ...loading, pendingUrl: "https://other.invalid/" };
      f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, elsewhere);
      assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
      assert.equal(f.session.lastFailure, "credential_observation_navigation");
      f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id));
      f.observe();
      assert.equal(f.session.lastFailure, null, "A complete valid observation clears the diagnostic");
      f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, elsewhere);
      assert.equal(f.session.lastFailure, "credential_observation_navigation");
      f.advance(100);
      assert.doesNotMatch(JSON.stringify({ lastFailure: f.session.lastFailure, frames: f.frames }), /synthetic-secret|0123456789abcdef|Same reload title/);
      f.session.watch.clear();
      assert.equal(f.session.lastFailure, null);
      assert.equal(f.session.watch.lastFailure, null);
    } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
  }
});

for (const [name, makeBinding] of watchBindings) test(`${name}: a current-document probe discards the previous reload's ready and pending requests at the same URL`, async () => {
  const f = fixture([makeBinding()]), b = f.bindings[0];
  try {
    await f.watch();
    const loading = { id: b.tab_id, url: b.page_url, pendingUrl: b.page_url, status: "loading" };
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, loading);
    f.observe(f.request(undefined, "previous-reload-ready"));
    const pending = f.request(undefined, "previous-reload-pending");
    f.api.webRequest.onBeforeSendHeaders.emit(pending); f.headers(pending);
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, loading);
    f.api.tabs.onUpdated.emit(b.tab_id, { title: "New reload title" }, loading);
    f.complete({ ...pending, initiator: undefined });
    f.documents.set(b.tab_id, docId(9000));
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id));
    f.advance(100);
    assert.ok(f.pool().usage.totalBytes > 0);
    assert.equal(f.snapshot().bindings[0].reason, "request_observed", "Ready only announces a candidate; it cannot authorize returning material");
    unavailable(() => f.read(f.command(), "selected"));
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    assert.equal(f.session.lastFailure, "credential_observation_navigation");
    f.complete(pending);
    unavailable(() => f.read(f.command(), "selected"));
    assertGenerationSnapshots(f);
  } finally { await f.session.close(); }
});

for (const [name, makeBinding] of watchBindings) test(`${name}: late or repeated same-page loading retains the current document regardless of request event order`, async () => {
  for (const phase of ["before-sent", "after-sent", "after-headers", "after-completed"]) {
    const f = fixture([makeBinding()]), b = f.bindings[0];
    try {
      await f.watch();
      const old = f.request(undefined, "late-old-document", "old-secret");
      const reader = f.session.watch.credentialReader(f.command());
      f.documents.set(b.tab_id, docId(9000));
      const current = f.request(undefined, "current-document", "current-secret");
      const loading = () => {
        f.tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url, pendingUrl: b.page_url, status: "loading" });
        f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, f.tabs.get(b.tab_id));
      };
      if (phase === "before-sent") loading();
      f.api.webRequest.onBeforeSendHeaders.emit(current);
      if (phase === "after-sent") loading();
      f.headers(current);
      if (phase === "after-headers") loading();
      f.complete(current);
      if (phase === "after-completed") loading();
      f.advance(1);
      f.api.webRequest.onBeforeSendHeaders.emit(old);
      f.headers({ ...old, documentLifecycle: "cached" });
      f.complete({ ...old, documentLifecycle: "pending_deletion" });
      loading();
      f.api.tabs.onUpdated.emit(b.tab_id, { title: "Same page" }, f.tabs.get(b.tab_id));
      f.advance(100);
      assert.equal(f.snapshot().sequence, 1, "Loading withdraws an unsent dirty and does not publish retained candidates");
      assert.equal(f.session.lastFailure, null, "Suspending does not diagnose a material clear");
      assert.equal(f.calls.includes("document"), false, "Watch callbacks never start a scripting operation");
      assert.ok(f.pool().usage.totalBytes > 0);
      unavailable(() => f.read());
      f.tabs.set(b.tab_id, { id: b.tab_id, url: b.page_url, status: "complete" });
      f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id));
      f.advance(100);
      assert.equal(f.snapshot().bindings[0].reason, "request_observed");
      unavailable(() => reader.check("selected", f.document()));
      const retained = f.pool().usage;
      reader.clear();
      assert.deepEqual(f.pool().usage, retained, "An obsolete reader's failure cleanup cannot erase the next epoch's observations");
      const observation = f.read();
      assert.equal(observation.headers.authorization, "Bearer current-secret", "A later old-document request cannot replace the current document's material");
      assert.deepEqual([observation.observed_at_ms, observation.expires_at_ms], [start, start + OBSERVATION_TTL_MS]);
      assert.equal(f.pool().usage.pending, 0, "Reading the verified document removes other documents");
      assert.equal(f.session.lastFailure, "credential_observation_navigation", "Only the actual discard is diagnosed");
      assert.doesNotMatch(JSON.stringify(f.frames), /current-secret|old-secret|0123456789abcdef|ABCDEF0123456789/);
      assertGenerationSnapshots(f);
    } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
  }
});

test("current-document checks reject absent identity, wrong frame and href without an old-material fallback", async () => {
  for (const invalid of [undefined, null, {}, { frameId: 0, result: { href: binding().page_url } },
    { frameId: 0, documentId: "invalid", result: { href: binding().page_url } },
    ...[id(1007), "0".repeat(32), docId(1007).toLowerCase(), docId(1007).slice(1)].map((documentId) =>
      ({ frameId: 0, documentId, result: { href: binding().page_url } })),
    { frameId: 1, documentId: docId(1007), result: { href: binding().page_url } },
    { frameId: 0, documentId: docId(1007), result: {} },
    { frameId: 0, documentId: docId(1007), result: { href: binding().page_url + "?other" } }]) {
    const f = fixture();
    try {
      await f.watch(); f.observe();
      unavailable(() => f.session.watch.read(f.command(), "selected", invalid));
      const diagnostic = f.session.watch.observationDiagnostics[0];
      assert.equal(diagnostic.phase, "reader");
      assert.equal(diagnostic.code, "credential_observation_unavailable");
      assert.equal(diagnostic.checks.document_id, invalid?.documentId === undefined ? "missing" : invalid.documentId === docId(1007) ? "valid" : "invalid");
      assert.equal(diagnostic.checks.frame, invalid?.frameId === 0);
      assert.equal(diagnostic.checks.page, invalid?.result?.href === binding().page_url);
      assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
      assert.equal(f.session.lastFailure, "credential_observation_navigation");
      unavailable(() => f.read());
      f.advance(100);
      assert.equal(f.snapshot().sequence, 1, "The invalid document result retracts the unsent candidate");
    } finally { await f.session.close(); }
  }
});

test("reader final checks reject a document switch without a tab event and retain only the newly verified document", async () => {
  const f = fixture();
  try {
    await f.watch(); f.observe();
    const reader = f.session.watch.credentialReader(f.command());
    reader.read("selected", f.document());
    const oldPending = f.request(undefined, "old-pending");
    f.api.webRequest.onBeforeSendHeaders.emit(oldPending); f.headers(oldPending);
    f.documents.set(7, docId(9000));
    f.observe(f.request(undefined, "new-document", "new-secret"));
    unavailable(() => reader.check("selected", f.document()));
    assert.equal(f.session.watch.observationDiagnostics[0].checks.document_match, "mismatch");
    assert.equal(f.session.watch.observationDiagnostics[0].checks.document_id, "valid");
    assert.equal(f.read().headers.authorization, "Bearer new-secret");
    const retained = f.pool().usage;
    f.complete(oldPending);
    assert.deepEqual(f.pool().usage, retained, "A removed document's response cannot backfill material");
    assert.equal(f.read().headers.authorization, "Bearer new-secret");
  } finally { await f.session.close(); }
});

test("completed document candidates share the existing pending and byte budgets and retain their original expiry", async () => {
  const f = fixture();
  try {
    await f.watch();
    f.api.tabs.onUpdated.emit(7, { status: "loading" }, f.tabs.get(7));
    for (let n = 0; n <= MAX_PENDING_OBSERVATIONS; n++) {
      f.documents.set(7, docId(2000 + n));
      f.observe(f.request(undefined, `document-${n}`));
      assert.equal(f.pool().usage.pending, n);
      assert.ok(f.pool().usage.totalBytes <= MAX_OBSERVATION_BYTES);
    }
    f.documents.set(7, docId(9000));
    f.observe(f.request(undefined, "overflow-document"));
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    assert.equal(f.session.lastFailure, "credential_observation_budget");
    f.observe(f.request(undefined, "after-overflow"));
    const observedAt = f.clock.now;
    f.advance(OBSERVATION_TTL_MS - 1);
    f.api.tabs.onUpdated.emit(7, { status: "complete" }, f.tabs.get(7));
    const observation = f.read();
    assert.deepEqual([observation.observed_at_ms, observation.expires_at_ms], [observedAt, observedAt + OBSERVATION_TTL_MS]);
    f.advance(1);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    unavailable(() => f.read());
  } finally { await f.session.close(); assert.equal(f.timers.size, 0); }
});

test("native collection fails closed on unverifiable document results before or after reading", async () => {
  for (const phase of [1, 2]) for (const failure of ["missing", "frame", "href", "multiple", "api"]) {
    const f = fixture();
    try {
      await f.watch(); f.observe();
      const execute = f.api.scripting.executeScript;
      let probes = 0;
      f.api.scripting.executeScript = async (injection) => {
        if (++probes !== phase) return execute(injection);
        if (failure === "api") throw new Error("private-document-api-context");
        if (failure === "multiple") return [f.document(), f.document()];
        const result = f.document();
        if (failure === "missing") delete result.documentId;
        if (failure === "frame") result.frameId = 1;
        if (failure === "href") result.result.href += "?private-query";
        return [result];
      };
      await f.session.receive(f.command());
      assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
      assert.equal(f.session.lastFailure, failure === "api" ? "page_script_api" : "credential_observation_unavailable");
      assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
      assert.doesNotMatch(JSON.stringify({ frames: f.frames, lastFailure: f.session.lastFailure }), /synthetic-secret|private-document-api-context|private-query/);
    } finally { await f.session.close(); }
  }
});

test("the final owned probe rejects a document switch after finalStore and old-command cleanup preserves the new candidate", async () => {
  const f = fixture();
  try {
    await f.watch(); f.observe();
    const execute = f.api.scripting.executeScript;
    let probes = 0;
    f.api.scripting.executeScript = async (injection) => {
      if (++probes === 2) {
        assert.equal(f.calls.at(-1), "store");
        f.documents.set(7, docId(9000));
        f.observe(f.request(undefined, "new-document", "new-secret"));
      }
      return execute(injection);
    };
    await f.session.receive(f.command());
    assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
    assert.equal(f.session.lastFailure, "credential_observation_unavailable");
    assert.equal(f.read().headers.authorization, "Bearer new-secret");
    assert.equal(f.session.active, undefined);
    await f.session.receive(f.command(undefined, 101));
    assert.equal(f.result(101).refresh.materials[0].value.value, "new-secret");
  } finally { await f.session.close(); }
});

test("an old-document notification cannot erase the current document's still-pending request when its read finds no completed material", async () => {
  const f = fixture();
  try {
    await f.watch(); f.observe();
    f.documents.set(7, docId(9000));
    const current = f.request(undefined, "new-document", "new-secret");
    f.api.webRequest.onBeforeSendHeaders.emit(current); f.headers(current);
    await f.session.receive(f.command());
    assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
    assert.equal(f.session.lastFailure, "credential_observation_unavailable");
    assert.equal(f.pool().usage.pending, 1);
    assert.equal(f.session.active, undefined);
    f.complete(current); f.advance(100);
    assert.equal(f.snapshot().bindings[0].reason, "request_observed");
    await f.session.receive(f.command(undefined, 101));
    assert.equal(f.result(101).refresh.materials[0].value.value, "new-secret");
    assertGenerationSnapshots(f);
  } finally { await f.session.close(); }
});

test("both document probes remain owned through cancellation, invalidation and expiry until the real Chrome call drains", async () => {
  for (const phase of [1, 2]) for (const action of ["cancel", "cancel-after-loading", "close", "watch-cancel", "loading", "permission", "expired"]) {
    const f = fixture(), started = deferred(), release = deferred();
    let running, stop;
    try {
      await f.watch(); f.observe();
      const execute = f.api.scripting.executeScript;
      let probes = 0;
      f.api.scripting.executeScript = async (injection) => {
        if (++probes === phase) { started.resolve(); await release.promise; }
        return execute(injection);
      };
      running = f.session.receive(f.command());
      await started.promise;
      if (action === "cancel") stop = f.session.receive({ version: 1, type: "cancel", request_id: id(100) });
      if (action === "close") stop = f.session.close();
      if (action === "watch-cancel") stop = f.session.receive({ version: 1, type: "cancel", request_id: id(1) });
      if (action === "permission") f.api.permissions.onRemoved.emit({ permissions: ["webRequest"] });
      if (action === "loading" || action === "cancel-after-loading") {
        f.api.tabs.onUpdated.emit(7, { status: "loading" }, f.tabs.get(7));
        f.documents.set(7, docId(9000));
        f.observe(f.request(undefined, "new-document", "new-secret"));
        f.api.tabs.onUpdated.emit(7, { status: "complete" }, f.tabs.get(7));
        if (action === "cancel-after-loading") stop = f.session.receive({ version: 1, type: "cancel", request_id: id(100) });
      }
      if (action === "expired") f.advance(OBSERVATION_TTL_MS);
      assert.ok(f.session.active);
      assert.equal(f.result(), undefined, "A pending probe cannot have an invented terminal result");
      if (action !== "close") {
        await f.session.receive(f.command(undefined, 101));
        assert.deepEqual(f.result(101), { type: "error", code: "busy" });
      }
      release.resolve();
      await Promise.all([running, stop]);
      assert.equal(f.session.active, undefined);
      assert.deepEqual(f.result(), action === "close" ? undefined : { type: "error",
        code: action.startsWith("cancel") ? "cancelled" : action === "expired" ? "expired" : "capture_failed" });
      assert.equal(f.frames.filter((frame) => frame.request_id === id(100)).length, action === "close" ? 0 : 1);
      if (action === "loading") assert.equal(f.read().headers.authorization, "Bearer new-secret");
      else assert.deepEqual(f.session.watch.current?.requests.usage ?? { pending: 0, totalBytes: 0 }, { pending: 0, totalBytes: 0 });
    } finally { release.resolve(); await Promise.all([running, stop]); await f.session.close(); }
  }
});

for (const [name, makeBinding] of watchBindings) test(`${name}: reload capture rejects a different pending page and clears early material on subsequent navigation`, async () => {
  for (const change of [
    { pendingUrl: "https://login.synthetic.test/other" },
    { url: "https://login.synthetic.test/other" }, { incognito: true }
  ]) {
    const f = fixture([makeBinding()]), b = f.bindings[0]; await f.watch();
    const loading = { id: b.tab_id, url: b.page_url, status: "loading" };
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, loading);
    f.observe(f.request(undefined, "before-navigation"));
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, { ...loading, ...change });
    f.observe(f.request(undefined, "wrong-page")); f.advance(100);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id)); f.advance(100);
    assert.equal(f.snapshot().bindings[0].reason, "page_ready");
    unavailable(() => f.read(f.command(), "selected"));
    assertGenerationSnapshots(f);
    await f.session.close();
  }
});

for (const [name, makeBinding] of watchBindings) test(`${name}: page completion cannot extend the TTL of an early reload observation`, async () => {
  const f = fixture([makeBinding()]), b = f.bindings[0]; await f.watch();
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "loading" }, f.tabs.get(b.tab_id));
  f.observe(); f.advance(OBSERVATION_TTL_MS);
  f.api.tabs.onUpdated.emit(b.tab_id, { status: "complete" }, f.tabs.get(b.tab_id)); f.advance(100);
  assert.equal(f.snapshot().bindings[0].reason, "page_ready");
  assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
  unavailable(() => f.read(f.command(), "selected"));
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

for (const [name, makeBinding] of watchBindings) test(`${name}: native observation reads require an admitted watch`, async () => {
  const f = fixture([makeBinding()]);
  await f.session.receive(f.command());
  assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
  assert.equal(f.session.lastFailure, "credential_observation_unavailable");
  assert.equal(f.api.webRequest.onBeforeSendHeaders.listeners.size, 0);
  await f.session.close();
});

for (const [name, makeBinding] of watchBindings) test(`${name}: watch matching isolates account, rule, collection, exact page, tab and actual cookie store`, async () => {
  const f = fixture([makeBinding()]);
  await f.watch(); f.observe();
  for (const change of [
    (c) => { c.target.account_id = id(99); }, (c) => { c.target.rule_ref.artifact += "-other"; },
    (c) => { c.target.rule_ref.declaration_digest = "b".repeat(64); },
    (c) => { c.target.collection.collector.parameters.scope.path += "/other"; },
    (c) => { c.target.collection.fields[0].validation.max_bytes = 100; },
    (c) => { c.page_url += "?other"; }, (c) => { c.tab_id++; }
  ]) {
    const command = f.command(); change(command);
    unavailable(() => f.read(command, "selected"));
  }
  const reordered = f.command();
  reordered.target.rule_ref = Object.fromEntries(Object.entries(reordered.target.rule_ref).reverse());
  assert.equal(f.read(reordered, "selected").headers.authorization, "Bearer synthetic-secret");
  f.stores.set(7, "other");
  await f.session.receive(f.command());
  assert.deepEqual(f.result(), { type: "error", code: "capture_failed" });
  assert.equal(f.pool().usage.totalBytes, 0);
  f.stores.set(7, "selected");
  unavailable(() => f.read(f.command(), "selected"));
  await f.session.close();
});

test("only the exact normal GET, page initiator and store can contribute a request observation", async () => {
  const f = fixture();
  await f.watch();
  for (const change of [{ tabId: 8 }, { frameId: 1 }, { method: "POST" }, { type: "image" },
    { documentId: undefined }, { documentId: "not-a-document" }, { documentId: id(1007) },
    { documentId: "0".repeat(32) }, { documentId: docId(1007).toLowerCase() }, { documentId: docId(1007).slice(1) },
    { initiator: "https://other.synthetic.test" }, { cookieStoreId: "other" }, { incognito: true },
    { url: "https://api.synthetic.test/session/0/extra?nonce=0123456789abcdef" },
    { url: "https://api.synthetic.test.evil.invalid/session/0?nonce=0123456789abcdef" },
    { url: "https://user@api.synthetic.test/session/0?nonce=0123456789abcdef" },
    { url: "https://api.synthetic.test/session/0?nonce=0123456789abcdef#fragment" }]) f.observe({ ...f.request(), ...change });
  f.advance(100);
  assert.equal(f.snapshot().sequence, 1);
  unavailable(() => f.read(f.command(), "selected"));
  assert.equal(f.pool().usage.totalBytes, 0);
  f.observe();
  assert.ok(f.read(f.command(), "selected"));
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
    unavailable(() => f.read(f.command(), "selected"));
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
    if (change === "error") f.api.webRequest.onErrorOccurred.emit({ ...responseDetails(request), error: "net::ERR_FAILED" });
    else if (change === "incomplete") f.complete(request);
    else { f.headers(request, overrides); if (change === "completed-error") f.complete(request, { statusCode: 500 }); }
    f.complete(late);
    assert.deepEqual(f.pool().usage, { pending: 0, totalBytes: 0 });
    unavailable(() => f.read(f.command(), "selected"));
    await f.session.close();
  }
});

test("pending count and retained bytes share one budget across sixteen bindings", async () => {
  const f = fixture(Array.from({ length: 16 }, (_, index) => binding(index)));
  await f.watch();
  assert.equal(f.session.watch.observationDiagnostics.length, 16);
  for (const [index, b] of f.bindings.entries()) for (let n = 0; n < 2; n++) {
    f.api.webRequest.onBeforeSendHeaders.emit(f.request(b, `pending-${index}-${n}`));
  }
  assert.equal(f.pool().usage.pending, MAX_PENDING_OBSERVATIONS);
  f.api.webRequest.onBeforeSendHeaders.emit(f.request(f.bindings[0], "overflow"));
  assert.equal(f.pool().usage.pending, 30, "Overflow only discards the contributing binding");
  const other = f.request(f.bindings[1], "pending-1-0");
  f.headers(other); f.complete(other);
  assert.ok(f.read(f.command(f.bindings[1]), "selected"));
  assert.equal(f.session.watch.observationDiagnostics.length, 16, "Only one public diagnostic is retained per admitted binding");
  await f.session.close();
  assert.deepEqual(f.session.watch.observationDiagnostics, []);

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

for (const [name, makeBinding] of watchBindings) test(`${name}: navigation, tab replacement, revocation, cancellation and EOF erase ready/pending observations and reject late callbacks`, async () => {
  for (const action of ["loading", "page", "removed", "replaced", "permission", "cancel", "close"]) {
    const f = fixture([makeBinding()]); await f.watch(); f.observe(f.request(undefined, "ready"));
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
    if (action === "loading") {
      f.documents.set(7, docId(9000));
      unavailable(() => f.read(f.command(), "selected"));
    }
    if (action === "permission") f.api.permissions.onAdded.emit({ permissions: ["webRequest"] });
    for (const callback of late) callback({ ...responseDetails(pending), statusCode: 200, fromCache: false });
    assert.deepEqual(pool.usage, { pending: 0, totalBytes: 0 });
    unavailable(() => f.read(f.command(), "selected"));
    if (action === "cancel") {
      await f.watch(id(3));
      for (const callback of late) callback({ ...responseDetails(pending), statusCode: 200, fromCache: false });
      unavailable(() => f.read(f.command(), "selected"));
      f.observe(f.request(undefined, "new-subscription"));
      assert.ok(f.read(f.command(), "selected"));
    }
    await f.session.close();
    assert.equal(f.timers.size, 0);
    for (const group of [f.api.webRequest, f.api.tabs, f.api.permissions, f.api.cookies]) {
      for (const value of Object.values(group)) if (value.listeners) assert.equal(value.listeners.size, 0);
    }
  }
});

for (const [name, makeBinding] of watchBindings) test(`${name}: cancellation or invalidation after a cached read retains the owner until its real Chrome call drains`, async () => {
  for (const action of ["cancel", "close", "permission", "navigation", "watch-cancel", "expired-observation"]) {
    const f = fixture([makeBinding()]); await f.watch(); f.observe();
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
    if (action === "navigation") f.api.tabs.onUpdated.emit(7, { status: "loading" }, f.tabs.get(7));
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
