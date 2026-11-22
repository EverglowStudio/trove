import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";
import { NativeSession, validateNativeCommand } from "../native-session.js";
import { prepareSessionRefresh, validateCredentialTarget } from "../credentials.js";
import { validateCollectedMaterials } from "../credential-collection.js";
import { credentialPermissions, validateCollection } from "../credential-rules.js";
import { validatePermissionPlan } from "../credential-permissions.js";

const now = 1800000000000;
const id = (n = 1) => `00000000-0000-7000-8000-${String(n).padStart(12, "0")}`;
export const synthetic = () => ({
  page_scopes: [{ origin: "https://account.synthetic.invalid", include_subdomains: false }],
  collector: { capability: "cookies_v1", parameters: { root: "synthetic.invalid", names: ["session", "csrf"] } },
  fields: [
    { id: "cookie", source: { kind: "cookie_header" }, required: true,
      validation: { kind: "cookie", required: ["session"], allowed: ["session", "csrf"], token_values: true } },
    { id: "user_agent", source: { kind: "user_agent" }, required: true, validation: { kind: "header", max_bytes: 1024 } }
  ]
});
const target = () => ({ version: 1, session_id: id(2), provider: "unknown.synthetic", account_id: id(3), account_label: "Unverified synthetic account",
  remote_id: "unverified", node_id: "synthetic-node", account_revision: "1", credential_revision: "0", expires_at_ms: now + 60000,
  rule_ref: { provider: "unknown.synthetic", artifact: "synthetic-artifact", declaration_digest: "b".repeat(64) }, collection: synthetic() });
const command = () => ({ version: 1, type: "credentials", request_id: id(), target: target(), page_url: "https://account.synthetic.invalid/home",
  tab_id: 7, expires_at_ms: now + 30000 });
const material = (name, value) => ({ id: name, value: { kind: "text", value } });

function fixture() {
  const cmd = command(), frames = [], calls = [], clock = { now }, state = { granted: true };
  const api = {
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(),
      async get(tabId) { calls.push("tab"); assert.equal(tabId, 7); return { id: 7, url: cmd.page_url }; } },
    permissions: { onAdded: event(), onRemoved: event(),
      async contains(request) { calls.push("permission"); assert.deepEqual(request, credentialPermissions(cmd.target.collection, new URL(cmd.page_url).origin)); return state.granted; },
      request() { assert.fail("Native collection must never request permission"); } },
    cookies: { onChanged: event(), async getAllCookieStores() { calls.push("store"); return [{ id: "selected", tabIds: [7] }]; },
      async getAll(query) { calls.push(query.name); assert.equal(query.storeId, "selected"); return query.name === "csrf" ? []
        : [{ name: "session", value: "synthetic-secret", domain: ".synthetic.invalid", storeId: "selected", path: "/" }]; } },
    scripting: { executeScript() { assert.fail("Ordinary rules must not inject scripts"); } },
    storage: { local: { set() { assert.fail("Materials must not be saved"); } }, session: { set() { assert.fail("Materials must not be saved"); } } }
  };
  return { cmd, api, frames, calls, clock, state, session: new NativeSession(api, (frame) => frames.push(frame), { now: () => clock.now, userAgent: () => "Synthetic UA" }) };
}

test("an unknown synthetic site collects and binds typed material using declaration data alone", async () => {
  const s = fixture();
  await s.session.receive(s.cmd);
  assert.equal(s.frames[0].result.type, "credentials");
  const refresh = s.frames[0].result.refresh;
  assert.equal(refresh.provider, "unknown.synthetic");
  assert.deepEqual(refresh.rule_ref, s.cmd.target.rule_ref);
  assert.deepEqual(refresh.materials, [material("cookie", "session=synthetic-secret"), material("user_agent", "Synthetic UA")]);
  assert.ok(!Object.hasOwn(refresh, "session"));
  assert.equal(s.session.permissionPlan, null);
  assert.deepEqual(s.calls.filter((name) => ["session", "csrf"].includes(name)), ["session", "csrf"]);
});

test("missing permission terminates the request and retains only a validated bounded non-secret plan", async () => {
  const s = fixture(); s.state.granted = false;
  await s.session.receive(s.cmd);
  assert.deepEqual(s.frames[0].result, { type: "error", code: "permission_required" });
  assert.equal(s.session.active, undefined);
  assert.deepEqual(s.calls, ["permission"]);
  const plan = validatePermissionPlan(s.session.permissionPlan, now);
  assert.deepEqual(plan.collection, s.cmd.target.collection);
  assert.deepEqual(plan.rule_ref, s.cmd.target.rule_ref);
  assert.deepEqual(plan.permissions.origins, ["https://account.synthetic.invalid/*", "http://account.synthetic.invalid/*", "https://synthetic.invalid/*", "http://synthetic.invalid/*"]);
  for (const secret of ["synthetic-secret", "Unverified synthetic account", "/home", "synthetic-node"]) assert.ok(!JSON.stringify(plan).includes(secret));
  s.state.granted = true;
  assert.equal(s.frames.length, 1, "grant state alone never retries collection");
  s.session.permissionPlan.collection.fields.pop();
  assert.deepEqual(s.session.permissionPlan.collection, s.cmd.target.collection, "popup cannot mutate retained plan");
  s.clock.now = s.cmd.expires_at_ms;
  assert.equal(s.session.permissionPlan, null);
});

test("cancel, a new probe, and disconnect discard permission plans without replay", async () => {
  for (const action of ["cancel", "probe", "close"]) {
    const s = fixture(); s.state.granted = false;
    await s.session.receive(s.cmd);
    if (action === "cancel") await s.session.receive({ version: 1, type: "cancel", request_id: id() });
    if (action === "probe") await s.session.receive({ version: 1, type: "probe", request_id: id(4), page_url: "https://other.synthetic.invalid/page", expires_at_ms: now + 10000 });
    if (action === "close") await s.session.close();
    assert.equal(s.session.permissionPlan, null);
    assert.ok(!s.calls.includes("session"));
  }
});

test("page listing uses ordinary page access without a credential declaration", async () => {
  const frames = [], api = { permissions: { async contains(value) { assert.deepEqual(value, { origins: ["https://list.synthetic.invalid/*"] }); return true; } },
    tabs: { async query() { return [{ id: 9, windowId: 1, url: "https://list.synthetic.invalid/page" }]; } } };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => now });
  await session.receive({ version: 1, type: "probe", request_id: id(), page_url: "https://list.synthetic.invalid/page", expires_at_ms: now + 10000 });
  assert.deepEqual(frames[0].result, { type: "tabs", tabs: [{ id: 9, window_id: 1 }] });
});

test("unknown capabilities, executable fields, unsafe scopes and duplicate identities fail before Chrome APIs", async () => {
  const changes = [
    (c) => { c.collector.capability = "remote_script_v1"; },
    (c) => { c.script = "evil()"; }, (c) => { c.collector.parameters.script = "evil()"; },
    (c) => { c.fields[0].source.script = "evil()"; },
    (c) => { c.fields[0].source = { kind: "script", value: "evil()" }; },
    (c) => { c.collector.parameters.store_id = "other-profile"; },
    (c) => { c.page_scopes[0].origin = "https://*/*"; }, (c) => { c.page_scopes[0].origin = "<all_urls>"; },
    (c) => { c.page_scopes[0].origin = "http://account.synthetic.invalid"; },
    (c) => { c.page_scopes[0].origin += ":8443"; }, (c) => { c.collector.parameters.root = "invalid"; },
    (c) => { c.collector.parameters.names.push("session"); }, (c) => { c.page_scopes.push(c.page_scopes[0]); },
    (c) => { c.fields.push(c.fields[0]); }, (c) => { c.fields[0].id = "__proto__"; },
    (c) => { c.fields[0].id = "constructor"; },
    (c) => { c.fields = Array.from({ length: 17 }, (_, n) => ({ ...c.fields[1], id: `field_${n}` })); },
    (c) => { c.page_scopes = Array.from({ length: 9 }, (_, n) => ({ origin: `https://s${n}.synthetic.invalid`, include_subdomains: false })); }
  ];
  for (const change of changes) {
    const s = fixture(); change(s.cmd.target.collection);
    await s.session.receive(s.cmd);
    assert.deepEqual(s.frames[0].result, { type: "error", code: "invalid_request" });
    assert.deepEqual(s.calls, []);
  }
});

test("rule refs require provider agreement and lowercase digest; no ref grants permission", () => {
  for (const change of [{ declaration_digest: "B".repeat(64) }, { declaration_digest: "b".repeat(63) }, { provider: "other" }, { script: "evil" }]) {
    const value = target(); Object.assign(value.rule_ref, change);
    assert.throws(() => validateCredentialTarget(value, now));
  }
});

test("whole native target plus rule is bounded, without truncation or a browser call", async () => {
  const s = fixture();
  s.cmd.target.account_label = "label".repeat(7000);
  assert.throws(() => validateNativeCommand(s.cmd, now), { code: "resource_exhausted" });
  await s.session.receive(s.cmd);
  assert.deepEqual(s.frames[0].result, { type: "error", code: "resource_exhausted" });
  assert.deepEqual(s.calls, []);
});

test("materials are finite typed, unique, scoped and cannot gain script or context fields", () => {
  const good = [material("cookie", "session=synthetic-secret"), material("user_agent", "Synthetic UA")];
  const value = target(), origin = "https://account.synthetic.invalid";
  assert.deepEqual(prepareSessionRefresh(value, origin, good, id(), now).materials, good);
  for (const items of [[...good, good[0]], [...good, material("unknown", "value")], [...good, material("__proto__", "value")],
    [good[0]], [material("cookie", "session=one; session=two"), good[1]],
    [{ ...good[0], script: "evil()" }, good[1]], [{ id: "cookie", value: { kind: "json", value: {} } }, good[1]],
    [good[0], material("user_agent", "x".repeat(1025))]]) {
    assert.throws(() => validateCollectedMaterials(value.collection, origin, items));
  }
  assert.throws(() => prepareSessionRefresh(value, "https://evil.invalid", good, id(), now));
});

test("permission plan cannot add wildcard grants, unknown fields or an expired deadline", () => {
  const s = command(), origin = new URL(s.page_url).origin;
  const plan = { rule_ref: s.target.rule_ref, collection: s.target.collection, origin, tab_id: 7,
    expires_at_ms: s.expires_at_ms, permissions: credentialPermissions(s.target.collection, origin) };
  assert.doesNotThrow(() => validatePermissionPlan(plan, now));
  for (const change of [{ permissions: { ...plan.permissions, origins: ["<all_urls>"] } }, { materials: [] },
    { expires_at_ms: now }, { expires_at_ms: now + 300001 }, { tab_id: "7" }]) {
    assert.throws(() => validatePermissionPlan({ ...plan, ...change }, now));
  }
});

test("production collector has no provider registry or remote executable path", () => {
  for (const name of ["credential-rules.js", "credential-collection.js", "credentials.js", "credential-requests.js"]) {
    const code = readFileSync(new URL(`../${name}`, import.meta.url), "utf8");
    assert.doesNotMatch(code, /eval\s*\(|new\s+Function|import\s*\(\s*["']https?:/);
  }
});

function event() {
  const listeners = new Set();
  return { listeners, addListener(fn) { listeners.add(fn); }, removeListener(fn) { listeners.delete(fn); },
    emit(value) { for (const fn of [...listeners]) fn(value); } };
}
const deferred = () => { let resolve; const promise = new Promise((yes) => { resolve = yes; }); return { promise, resolve }; };

test("a synthetic request watch caches finite headers and query text for native Bearer/optional material collection", async () => {
  const s = fixture();
  s.cmd.target.collection.collector = { capability: "request_headers_v1", parameters: { cookie_root: "synthetic.invalid",
    scope: { origin: "https://api.synthetic.invalid", path: "/v1/", path_match: "prefix", required_headers: ["authorization"], optional_headers: ["x-session-extra"] } } };
  s.cmd.target.collection.fields = [
    { id: "access_token", source: { kind: "header", name: "authorization", transform: "strip_bearer" }, required: true, validation: { kind: "header", max_bytes: 1024 } },
    { id: "nonce", source: { kind: "query", name: "nonce" }, required: true, validation: { kind: "hex", length: 16 } },
    { id: "extra", source: { kind: "header", name: "x-session-extra", transform: "none" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
  ];
  s.api.webRequest = { onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() };
  const documentId = "ABCDEF0123456789ABCDEF0123456789";
  s.api.scripting.executeScript = async ({ target, func }) => {
    assert.deepEqual(target, { tabId: 7, frameIds: [0] });
    const result = runInNewContext(`(${func.toString()})()`, { location: { href: s.cmd.page_url } });
    assert.deepEqual(Object.keys(result), ["href"]);
    assert.equal(result.href, s.cmd.page_url);
    return [{ frameId: 0, documentId, result }];
  };
  s.api.cookies.getAll = () => assert.fail("Header collection does not read cookie values");
  const timers = new Map();
  s.session.watch.schedule = (fn, delay) => { timers.set(fn, delay); return fn; };
  s.session.watch.unschedule = (fn) => timers.delete(fn);
  try {
    await s.session.receive({ version: 1, type: "watch_credentials", request_id: id(4), expires_at_ms: s.cmd.expires_at_ms,
      bindings: [{ binding_id: id(5), account_id: s.cmd.target.account_id, tab_id: s.cmd.tab_id, page_url: s.cmd.page_url,
        rule_ref: s.cmd.target.rule_ref, collection: s.cmd.target.collection }] });
    assert.deepEqual(s.frames[0].result, { type: "watching" });
    assert.equal(s.session.active, undefined);
    for (const observer of Object.values(s.api.webRequest)) assert.equal(observer.listeners.size, 1);
    const details = { requestId: "synthetic-get", tabId: 7, frameId: 0, initiator: "https://account.synthetic.invalid", method: "GET",
      documentId, type: "xmlhttprequest", url: "https://api.synthetic.invalid/v1/me?nonce=0123456789abcdef", requestHeaders: [{ name: "authorization", value: "bEaReR synthetic-token" }] };
    s.api.webRequest.onBeforeSendHeaders.emit(details);
    s.api.webRequest.onHeadersReceived.emit({ ...details, statusCode: 200, responseHeaders: [] });
    assert.equal(s.frames.length, 2, "Headers alone must not publish an observation");
    s.api.webRequest.onCompleted.emit({ ...details, statusCode: 200 });
    for (const [fn, delay] of [...timers]) if (delay === 100) { timers.delete(fn); fn(); }
    assert.equal(s.frames.at(-1).snapshot.bindings[0].reason, "request_observed");
    assert.ok(!JSON.stringify(s.frames).includes("synthetic-token"));
    assert.ok(!JSON.stringify(s.frames).includes("0123456789abcdef"));
    await s.session.receive(s.cmd);
    const replies = s.frames.filter((frame) => frame.type === "result" && frame.request_id === s.cmd.request_id);
    assert.equal(replies.length, 1);
    assert.equal(replies[0].result.type, "credentials");
    assert.deepEqual(replies[0].result.refresh.materials, [material("access_token", "synthetic-token"), material("nonce", "0123456789abcdef")]);
    assert.equal(s.session.watch.requestId, id(4));
    for (const observer of Object.values(s.api.webRequest)) assert.equal(observer.listeners.size, 1);
  } finally {
    await s.session.close();
    for (const observer of [...Object.values(s.api.webRequest), s.api.cookies.onChanged, s.api.permissions.onAdded,
      s.api.permissions.onRemoved, s.api.tabs.onUpdated, s.api.tabs.onRemoved, s.api.tabs.onReplaced]) assert.equal(observer.listeners.size, 0);
    assert.equal(timers.size, 0);
  }
});

test("cancellation keeps the owner until Chrome drains and never advances the remaining cookie sequence", async () => {
  const s = fixture(), read = deferred(), started = deferred();
  const original = s.api.cookies.getAll;
  s.api.cookies.getAll = (query) => { s.calls.push(query.name); started.resolve(); return read.promise; };
  const running = s.session.receive(s.cmd);
  await started.promise;
  const cancel = s.session.receive({ version: 1, type: "cancel", request_id: id() });
  await s.session.receive({ ...s.cmd, request_id: id(4) });
  assert.equal(s.frames[0].result.code, "busy");
  assert.ok(s.session.active);
  assert.ok(!s.calls.includes("csrf"));
  read.resolve([{ name: "session", value: "late-secret", domain: ".synthetic.invalid", storeId: "selected", path: "/" }]);
  await Promise.all([running, cancel]);
  assert.equal(s.frames[1].result.code, "cancelled");
  assert.ok(!JSON.stringify(s.frames).includes("late-secret"));
  assert.ok(!s.calls.includes("csrf"));
  s.api.cookies.getAll = original;
  await s.session.receive({ ...s.cmd, request_id: id(4) });
  assert.equal(s.frames[2].result.type, "credentials");
});
