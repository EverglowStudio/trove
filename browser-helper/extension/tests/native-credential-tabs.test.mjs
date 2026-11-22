import assert from "node:assert/strict";
import test from "node:test";
import { NativeSession, validateNativeCommand, MAX_CONTROL_BYTES, MAX_TABS } from "../native-session.js";
import { credentialPermissions } from "../credential-rules.js";

const now = 1_800_000_000_000;
const id = (n = 1) => `00000000-0000-7000-8000-${String(n).padStart(12, "0")}`;
const page = "https://login.synthetic.test/session";
const pagePermissions = { origins: ["https://*.synthetic.test/*", "https://login.synthetic.test/*", "https://second.test/*"] };
const deferred = () => { let resolve; const promise = new Promise((yes) => { resolve = yes; }); return { promise, resolve }; };
const forbidden = () => assert.fail("Tab inventory must only read tab metadata and existing permissions");
const byteLength = (value) => new TextEncoder().encode(JSON.stringify(value)).length;
function event() {
  const listeners = new Set();
  return { listeners, addListener(fn) { listeners.add(fn); }, removeListener(fn) { listeners.delete(fn); } };
}
function command(requestId = id()) {
  return { version: 1, type: "credential_tabs", request_id: requestId, expires_at_ms: now + 60000,
    rule_ref: { provider: "unlisted.synthetic", artifact: "synthetic-artifact", declaration_digest: "a".repeat(64) },
    collection: { page_scopes: [{ origin: "https://synthetic.test", include_subdomains: true },
      { origin: "https://login.synthetic.test", include_subdomains: false },
      { origin: "https://second.test", include_subdomains: false }],
      collector: { capability: "cookies_v1", parameters: { root: "synthetic.test", names: ["sid"] } },
      fields: [{ id: "cookie", source: { kind: "cookie_header" }, required: true,
        validation: { kind: "cookie", required: ["sid"], allowed: ["sid"], token_values: false } }] } };
}
function setup(tabs = [{ id: 7, url: page }]) {
  const frames = [], calls = [];
  const inventory = { tabs };
  let time = now;
  const current = new Map(tabs.filter((tab) => tab?.id !== undefined).map((tab) => [tab.id, tab]));
  const api = {
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(),
      async query(query) {
        calls.push(["query", query]);
        assert.deepEqual(query, {});
        return structuredClone(inventory.tabs);
      },
      async get(tabId) { calls.push(["get", tabId]); if (!current.has(tabId)) throw new Error("private tab error"); return structuredClone(current.get(tabId)); } },
    permissions: { onAdded: event(), onRemoved: event(),
      async contains(request) { calls.push(["permission", request]); return true; }, request: forbidden },
    cookies: { onChanged: event(), getAll: forbidden, get: forbidden, getAllCookieStores: forbidden },
    scripting: { executeScript: forbidden }, storage: { local: { get: forbidden, set: forbidden } }
  };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => time, userAgent: forbidden });
  return { frames, calls, current, inventory, api, session, advance: () => { time = now + 60000; } };
}
const result = (s) => s.frames.at(-1)?.result;

test("credential-tabs request validates the exact declaration, deadline and 32 KiB budget before browser access", async () => {
  const good = command();
  const accepted = validateNativeCommand(good, now);
  assert.deepEqual(accepted, good);
  assert.ok(Object.isFrozen(accepted.collection.page_scopes));
  good.collection.page_scopes[0].origin = "https://changed.test";
  assert.equal(accepted.collection.page_scopes[0].origin, "https://synthetic.test");
  const mutations = [
    (c) => { c.version = 2; }, (c) => { c.request_id = "invalid"; }, (c) => { c.page_url = page; },
    (c) => { delete c.rule_ref; }, (c) => { c.rule_ref.secret = "not allowed"; },
    (c) => { c.rule_ref.declaration_digest = "A".repeat(64); },
    (c) => { c.collection.collector.capability = "arbitrary_script"; },
    (c) => { c.collection.page_scopes[0].origin = "http://synthetic.test"; },
    (c) => { c.collection.page_scopes = []; }, (c) => { c.expires_at_ms = now + 300001; },
    (c) => { c.expires_at_ms = Number.MAX_SAFE_INTEGER + 1; }
  ];
  for (const mutate of mutations) {
    const c = command(); mutate(c);
    const s = setup(); await s.session.receive(c);
    if (c.request_id === "invalid") assert.equal(s.session.closed, true);
    else assert.deepEqual(result(s), { type: "error", code: "invalid_request" });
    assert.deepEqual(s.calls, []);
  }
  for (const expires_at_ms of [now, now - 1]) assert.throws(() => validateNativeCommand({ ...command(), expires_at_ms }, now), { code: "expired" });
  const oversized = command(); oversized.rule_ref.artifact = "a".repeat(MAX_CONTROL_BYTES);
  assert.throws(() => validateNativeCommand(oversized, now), { code: "resource_exhausted" });
});

test("credential-tabs returns every canonical matching tab once across overlapping and distinct scopes without reading material", async () => {
  const tabs = [{ id: 7, url: page }, { id: 8, url: "https://synthetic.test/" },
    { id: 9, url: "https://second.test/path?view=1" }, { id: 7, url: page }];
  const s = setup(tabs), c = command();
  await s.session.receive(c);
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: tabs.slice(0, 3).map((tab) => ({ tab_id: tab.id, page_url: tab.url, selected: false })) });
  assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
  assert.deepEqual(s.calls.filter(([kind]) => kind === "get"), [["get", 7], ["get", 8], ["get", 9]]);
  const permissions = tabs.slice(0, 3).map((tab) => ["permission", credentialPermissions(c.collection, new URL(tab.url).origin)]);
  assert.deepEqual(s.calls.filter(([kind]) => kind === "permission"), [["permission", pagePermissions], ...permissions, ...permissions,
    ["permission", pagePermissions]]);
  assert.deepEqual(s.calls.slice(0, 2), [["permission", pagePermissions], ["query", {}]]);
  assert.deepEqual(s.calls.slice(-2), [["permission", pagePermissions], ["query", {}]]);
  for (const namespace of [s.api.tabs, s.api.permissions, s.api.cookies]) {
    for (const value of Object.values(namespace)) if (value.listeners) assert.equal(value.listeners.size, 0);
  }
  assert.equal(s.session.active, undefined);
  await s.session.close();
});

test("credential-tabs retains 60 candidates and selects the uniquely most recent matching page without foreground focus", async () => {
  const tabs = Array.from({ length: 60 }, (_, index) => ({ id: index + 1, windowId: index % 3,
    active: index >= 57, url: `${page}?tab=${index}`, lastAccessed: now - 100 + index }));
  const selected = tabs[23]; selected.lastAccessed = now;
  const s = setup([...tabs, { id: 1000, windowId: 3, active: true, url: "https://other.test/", lastAccessed: now + 10 }]);
  await s.session.receive(command());
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: tabs.map((tab) => ({ tab_id: tab.id,
    page_url: tab.url, selected: tab.id === selected.id })) });
  assert.equal(selected.active, false);
  assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
  assert.deepEqual(s.calls.filter(([kind]) => kind === "get"), tabs.map((tab) => ["get", tab.id]));
  assert.equal(s.calls.filter(([kind]) => kind === "permission").length, 2 * tabs.length + 2);
  assert.deepEqual(s.calls.slice(-2), [["permission", pagePermissions], ["query", {}]]);
  assert.equal(s.session.watch.current, null);
});

test("credential-tabs selects across multiple windows while their active pages are on other sites", async () => {
  const tabs = [{ id: 7, windowId: 1, active: false, url: page, lastAccessed: now - 1 },
    { id: 8, windowId: 2, active: false, url: "https://second.test/", lastAccessed: now - 2 }];
  const active = [1, 2].map((windowId) => ({ id: windowId + 10, windowId, active: true,
    url: "https://other.test/", lastAccessed: now + windowId }));
  const s = setup([...active, ...tabs]);
  await s.session.receive(command());
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: tabs.map((tab) => ({ tab_id: tab.id,
    page_url: tab.url, selected: tab.id === 7 })) });
  assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
  assert.deepEqual(s.calls.filter(([kind]) => kind === "get"), [["get", 7], ["get", 8]]);
});

test("credential-tabs requires valid times for every candidate and a unique maximum without guessing from IDs or active flags", async () => {
  const tabs = [{ id: 99, windowId: 1, active: true, url: page, lastAccessed: now },
    { id: 7, windowId: 2, active: true, url: "https://second.test/", lastAccessed: now }];
  for (const lastAccessed of [now, undefined, null, -1, NaN, Infinity, -Infinity, "1", true, {}]) {
    const s = setup([tabs[0], { ...tabs[1], lastAccessed }]);
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "credential_tabs", tabs: tabs.map((tab) => ({ tab_id: tab.id,
      page_url: tab.url, selected: false })) });
    assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
  }
});

test("credential-tabs accepts finite nonnegative times and ignores inventory ordering and ties below the maximum", async () => {
  const tabs = [{ id: 99, url: page, lastAccessed: 0 }, { id: 7, url: "https://second.test/", lastAccessed: 0.5 },
    { id: 2, url: `${page}?older`, lastAccessed: 0 }];
  for (const order of [tabs, [...tabs].reverse(), [tabs[1], tabs[0], tabs[2]]]) {
    const s = setup(order);
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "credential_tabs", tabs: order.map((tab) => ({ tab_id: tab.id,
      page_url: tab.url, selected: tab.id === 7 })) });
  }
});

test("credential-tabs leaves a sole matching page eligible without requiring recent-access metadata", async () => {
  for (const lastAccessed of [undefined, null, -1, NaN, Infinity, -Infinity, "1", 0, now]) {
    const s = setup([{ id: 7, url: page, lastAccessed }]);
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "credential_tabs", tabs: [{ tab_id: 7, page_url: page, selected: false }] });
    assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
    assert.deepEqual(s.calls.filter(([kind]) => kind === "get"), [["get", 7]]);
  }
});

test("credential-tabs rejects access changes, new matches and navigation found after the final page and permission checks", async () => {
  const first = { id: 7, url: page, lastAccessed: now }, second = { id: 8, url: "https://second.test/", lastAccessed: now - 1 };
  const original = [first, second];
  const transitions = [
    [original, [{ ...first, lastAccessed: now + 1 }, second]],
    [original, [first, { ...second, lastAccessed: now + 1 }]],
    [original, [first, { ...second, lastAccessed: now }]],
    [original, [first, { ...second, lastAccessed: undefined }]],
    [[first, { ...second, lastAccessed: now }], original],
    [[first, { ...second, lastAccessed: undefined }], original],
    [original, [...original, { id: 9, url: `${page}?new`, lastAccessed: 0 }]],
    [[...original, { id: 9, url: "https://other.test/" }], [...original, { id: 9, url: page, lastAccessed: 0 }]],
    [original, [{ ...first, url: `${page}?next` }, second]],
    [original, [first, { ...second, url: `${second.url}next` }]],
    [original, [first, { ...second, url: "https://other.test/" }]],
    [original, [first, { ...second, pendingUrl: `${second.url}next` }]],
    [original, [first, { ...second, incognito: true }]],
    [original, [first]], [original, [first, { ...second, id: 9 }]],
    [[first], [first, second]], [[], [first]]
  ];
  for (const [before, after] of transitions) {
    const s = setup(before), contains = s.api.permissions.contains;
    let scopeChecks = 0;
    s.api.permissions.contains = async (request) => {
      const granted = await contains(request);
      if (!request.permissions && ++scopeChecks === 2) {
        assert.deepEqual(s.calls.filter(([kind]) => kind === "get"), before.filter((tab) => tab.url !== "https://other.test/")
          .map((tab) => ["get", tab.id]));
        s.inventory.tabs = after;
      }
      return granted;
    };
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "error", code: "page_changed" });
    assert.equal(s.frames.length, 1);
    assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
    assert.deepEqual(s.calls.slice(-2), [["permission", pagePermissions], ["query", {}]]);
  }
});

test("credential-tabs ignores noncandidate activity and inventory order while rechecking the complete candidate set", async () => {
  const tabs = [{ id: 7, url: page, lastAccessed: now }, { id: 8, url: "https://second.test/", lastAccessed: now - 1 }];
  const s = setup([...tabs, { id: 9, url: "https://other.test/", active: true, lastAccessed: now + 1 }]);
  const query = s.api.tabs.query;
  let queries = 0;
  s.api.tabs.query = async (request) => {
    if (++queries === 2) s.inventory.tabs = [{ id: 9, url: "https://other.test/next", active: false, lastAccessed: now + 10 },
      { id: 10, url: "https://unrelated.test/", active: true }, ...[...tabs].reverse()];
    return query(request);
  };
  await s.session.receive(command());
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: tabs.map((tab) => ({ tab_id: tab.id,
    page_url: tab.url, selected: tab.id === 7 })) });
  assert.deepEqual(s.calls.filter(([kind]) => kind === "query"), [["query", {}], ["query", {}]]);
});

test("credential-tabs preserves either full-query error and rejects a malformed complete inventory", async () => {
  for (const checkpoint of [1, 2]) {
    const s = setup(), query = s.api.tabs.query;
    let queries = 0;
    s.api.tabs.query = async (request) => {
      const tabs = await query(request);
      if (++queries === checkpoint) throw new Error("private query payload");
      return tabs;
    };
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "error", code: "capture_failed" });
    assert.equal(s.session.lastFailure, "tab_query_api");
    assert.equal(s.calls.filter(([kind]) => kind === "query").length, checkpoint);
    assert.doesNotMatch(JSON.stringify(s.frames), /private query/);
  }
  for (const checkpoint of [1, 2]) {
    for (const malformed of [null, {}]) {
      const s = setup(), query = s.api.tabs.query;
      let queries = 0;
      s.api.tabs.query = async (request) => {
        const tabs = await query(request);
        return ++queries === checkpoint ? malformed : tabs;
      };
      await s.session.receive(command());
      assert.deepEqual(result(s), { type: "error", code: "capture_failed" });
      assert.equal(s.session.lastFailure, "tab_inventory");
    }
  }
});

test("credential-tabs skips incognito, pending, non-HTTPS, malformed, noncanonical and undeclared metadata", async () => {
  const urls = ["http://login.synthetic.test/", "chrome://extensions/", "not a URL", "https://other.test/",
    "https://synthetic.test.evil.test/", "https://second.test.evil.test/", "https://sub.second.test/",
    "https://login.synthetic.test:8443/", "https://login.synthetic.test:443/", `${page}#fragment`, `${page}#`,
    "https://LOGIN.synthetic.test/", "https://login.synthetic.test", "https://user@login.synthetic.test/",
    "https://login.synthetic.test/a/../session", `https://login.synthetic.test/${"x".repeat(16384)}`,
    "https://login.synthetic.test./", "https://127.0.0.1/", "https://bad_host.synthetic.test/"];
  const tabs = [null, {}, { id: -1, url: page }, { id: Number.MAX_SAFE_INTEGER + 1, url: page },
    { id: 1, url: page, incognito: true }, { id: 2, url: page, pendingUrl: page },
    ...urls.map((url, index) => ({ id: index + 10, url }))];
  const s = setup(tabs);
  await s.session.receive(command());
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: [] });
  assert.deepEqual(s.calls, [["permission", pagePermissions], ["query", {}],
    ["permission", pagePermissions], ["query", {}]]);
});

test("credential-tabs rejects a missing second scope before a hidden-URL tab can appear as a unique match", async () => {
  const c = command(), s = setup([{ id: 7, url: page }, { id: 8 }]);
  const visiblePermissions = credentialPermissions(c.collection, new URL(page).origin);
  const grants = new Set([...visiblePermissions.origins, "https://*.synthetic.test/*"]);
  s.api.permissions.contains = async (request) => {
    s.calls.push(["permission", request]);
    return request.origins.every((origin) => grants.has(origin));
  };
  await s.session.receive(c);
  assert.deepEqual(result(s), { type: "error", code: "permission_required" });
  assert.equal(s.session.lastFailure, "permission_required");
  assert.deepEqual(s.calls, [["permission", pagePermissions]]);
  assert.equal(s.frames.some((frame) => frame.result?.tabs), false);
});

test("credential-tabs requires the HTTPS wildcard for subdomains and accepts all matching tabs once it is granted", async () => {
  const tabs = [{ id: 7, url: page }, { id: 8, url: "https://sibling.synthetic.test/" }];
  const s = setup(tabs), c = command();
  c.collection.page_scopes = [{ origin: "https://synthetic.test", include_subdomains: true }];
  const exactGrants = new Set(tabs.flatMap((tab) => credentialPermissions(c.collection, new URL(tab.url).origin).origins));
  s.api.permissions.contains = async (request) => {
    s.calls.push(["permission", request]);
    return request.origins.every((origin) => exactGrants.has(origin));
  };
  await s.session.receive(c);
  assert.deepEqual(result(s), { type: "error", code: "permission_required" });
  assert.deepEqual(s.calls, [["permission", { origins: ["https://*.synthetic.test/*"] }]]);
  exactGrants.add("https://*.synthetic.test/*");
  s.calls.length = 0;
  await s.session.receive({ ...c, request_id: id(2) });
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: tabs.map((tab) => ({ tab_id: tab.id, page_url: tab.url, selected: false })) });
  assert.deepEqual(s.calls[0], ["permission", { origins: ["https://*.synthetic.test/*"] }]);
  assert.deepEqual(s.calls.slice(-2), [s.calls[0], ["query", {}]]);
});

test("credential-tabs rechecks every scope after query-time revocation even when no visible candidate needs it", async () => {
  for (const tabs of [[{ id: 7, url: page }, { id: 8 }], [{ id: 8 }], []]) {
    const s = setup(tabs);
    let granted = true;
    const query = s.api.tabs.query;
    s.api.tabs.query = async (request) => {
      const visible = await query(request);
      granted = false;
      return visible;
    };
    s.api.permissions.contains = async (request) => {
      s.calls.push(["permission", request]);
      return !request.origins.includes("https://second.test/*") || granted;
    };
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "error", code: "permission_required" });
    assert.deepEqual(s.calls[0], ["permission", pagePermissions]);
    assert.deepEqual(s.calls.at(-1), ["permission", pagePermissions]);
    assert.equal(s.calls.filter(([kind, request]) => kind === "permission" && !request.permissions).length, 2);
    assert.equal(s.frames.length, 1);
  }
});

test("credential-tabs fails the complete inventory when any scoped candidate lacks existing permission", async () => {
  for (const denied of ["https://second.test/*", "http://synthetic.test/*"]) {
    const s = setup([{ id: 7, url: page }, { id: 8, url: "https://second.test/" }]);
    s.api.permissions.contains = async (request) => !request.origins.includes(denied);
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "error", code: "permission_required" });
    assert.equal(s.session.lastFailure, "permission_required");
    assert.equal(s.calls.some(([kind]) => kind === "get"), false);
    assert.equal(s.frames.some((frame) => frame.result?.tabs), false);
    await s.session.close();
  }
});

test("credential-tabs uses declared header permissions without starting an observer or a credential read", async () => {
  const s = setup(), c = command();
  c.collection.collector = { capability: "request_headers_v1", parameters: { cookie_root: "synthetic.test",
    scope: { origin: "https://api.synthetic.test", path: "/session", path_match: "exact", required_headers: ["authorization"], optional_headers: [] } } };
  c.collection.fields = [{ id: "authorization", source: { kind: "header", name: "authorization", transform: "none" },
    required: true, validation: { kind: "header", max_bytes: 1024 } }];
  await s.session.receive(c);
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: [{ tab_id: 7, page_url: page, selected: false }] });
  const required = { origins: ["https://login.synthetic.test/*", "https://api.synthetic.test/*"], permissions: ["cookies", "webRequest"] };
  assert.deepEqual(s.calls.filter(([kind]) => kind === "permission"), [["permission", pagePermissions],
    ["permission", required], ["permission", required], ["permission", pagePermissions]]);
  assert.equal(s.session.watch.current, null);
});

test("credential-tabs rejects an entire changed, closed or permission-revoked inventory on its final checks", async () => {
  for (const [mutation, code] of [["navigation", "page_changed"], ["pending", "page_changed"],
    ["closed", "page_not_found"], ["incognito", "page_not_found"], ["identity", "page_not_found"], ["permission", "permission_required"]]) {
    const s = setup([{ id: 7, url: page }, { id: 8, url: "https://second.test/" }]);
    const query = s.api.tabs.query;
    s.api.tabs.query = async (request) => {
      const tabs = await query(request);
      if (Object.keys(request).length === 0) {
        if (mutation === "navigation") s.current.get(8).url += "changed";
        if (mutation === "pending") s.current.get(8).pendingUrl = "https://second.test/next";
        if (mutation === "closed") s.current.delete(8);
        if (mutation === "incognito") s.current.get(8).incognito = true;
        if (mutation === "identity") s.current.get(8).id = 99;
      }
      return tabs;
    };
    if (mutation === "permission") {
      let checks = 0; s.api.permissions.contains = async (request) => !request.permissions || ++checks < 4;
    }
    await s.session.receive(command());
    assert.deepEqual(result(s), { type: "error", code }, mutation);
    assert.equal(s.frames.length, 1);
  }
});

test("credential-tabs enforces 128 distinct candidates across all scopes without truncation", async () => {
  const tabs = Array.from({ length: MAX_TABS }, (_, index) => ({ id: index, url: index % 2 ? page : "https://second.test/" }));
  const good = setup([...tabs, ...tabs]);
  await good.session.receive(command());
  assert.equal(result(good).tabs.length, MAX_TABS);
  assert.deepEqual(result(good).tabs, tabs.map((tab) => ({ tab_id: tab.id, page_url: tab.url, selected: false })));
  const overflow = setup([...tabs, { id: MAX_TABS, url: page }]);
  await overflow.session.receive(command());
  assert.deepEqual(result(overflow), { type: "error", code: "resource_exhausted" });
  assert.deepEqual(overflow.calls, [["permission", pagePermissions], ["query", {}]]);
  const inconsistent = setup([{ id: 7, url: page }, { id: 7, url: "https://second.test/" }]);
  await inconsistent.session.receive(command());
  assert.deepEqual(result(inconsistent), { type: "error", code: "capture_failed" });
});

test("credential-tabs applies the 32 KiB bound to the full response envelope", async () => {
  const prefix = "https://synthetic.test/";
  const tabs = [1, 2, 3].map((tabId) => ({ id: tabId, url: prefix + "x".repeat(10000) }));
  const envelope = { version: 1, type: "result", request_id: id(), result: { type: "credential_tabs",
    tabs: tabs.map((tab) => ({ tab_id: tab.id, page_url: tab.url, selected: false })) } };
  tabs[2].url += "x".repeat(MAX_CONTROL_BYTES - byteLength(envelope));
  const exact = setup(tabs); await exact.session.receive(command());
  assert.equal(result(exact).type, "credential_tabs");
  assert.equal(byteLength(exact.frames[0]), MAX_CONTROL_BYTES);
  const oversized = setup(tabs.map((tab) => ({ ...tab, url: `${tab.url}x` })));
  await oversized.session.receive(command());
  assert.deepEqual(result(oversized), { type: "error", code: "resource_exhausted" });
  assert.equal(oversized.session.closed, false);
});

test("credential-tabs cancellation, expiry and disconnect drain either full query and retain busy", async () => {
  for (const [checkpoint, action] of [1, 2].flatMap((checkpoint) => ["cancel", "expire", "close"].map((action) => [checkpoint, action]))) {
    const s = setup(), started = deferred(), pending = deferred(), query = s.api.tabs.query;
    let queries = 0;
    s.api.tabs.query = async (request) => {
      const tabs = await query(request);
      if (++queries === checkpoint) { started.resolve(); await pending.promise; }
      return tabs;
    };
    let settled = false;
    const running = s.session.receive(command()).then(() => { settled = true; });
    await started.promise;
    await s.session.receive(command(id(2)));
    assert.deepEqual(result(s), { type: "error", code: "busy" });
    s.frames.length = 0;
    const ending = action === "close" ? s.session.close() : action === "cancel"
      ? s.session.receive({ version: 1, type: "cancel", request_id: id() }) : (s.advance(), Promise.resolve());
    await Promise.resolve();
    assert.equal(settled, false);
    assert.ok(s.session.active);
    assert.deepEqual(s.frames, []);
    const before = structuredClone(s.calls);
    pending.resolve();
    await Promise.all([running, ending]);
    assert.equal(s.session.active, undefined);
    assert.deepEqual(s.calls, before);
    assert.equal(s.calls.filter(([kind]) => kind === "query").length, checkpoint);
    if (action === "close") assert.deepEqual(s.frames, []);
    else assert.deepEqual(result(s), { type: "error", code: action === "expire" ? "expired" : "cancelled" });
  }
});

test("credential-tabs cancellation awaits either scope permission check without releasing busy or calling more APIs", async () => {
  for (const checkpoint of [1, 2]) {
    const s = setup(), started = deferred(), pending = deferred();
    let scopeChecks = 0;
    s.api.permissions.contains = async (request) => {
      s.calls.push(["permission", request]);
      if (!request.permissions && ++scopeChecks === checkpoint) {
        started.resolve();
        return pending.promise;
      }
      return true;
    };
    let settled = false;
    const running = s.session.receive(command()).then(() => { settled = true; });
    await started.promise;
    const cancelling = s.session.receive({ version: 1, type: "cancel", request_id: id() });
    await s.session.receive(command(id(2)));
    assert.deepEqual(result(s), { type: "error", code: "busy" });
    assert.equal(settled, false);
    assert.ok(s.session.active);
    const before = structuredClone(s.calls);
    pending.resolve(true);
    await Promise.all([running, cancelling]);
    assert.deepEqual(result(s), { type: "error", code: "cancelled" });
    assert.equal(s.session.active, undefined);
    assert.deepEqual(s.calls, before);
    assert.equal(s.calls.filter(([kind]) => kind === "query").length, checkpoint === 1 ? 0 : 1);
  }
});

test("credential-tabs preserves duplicate protection and redacts Chrome failures", async () => {
  const s = setup();
  await s.session.receive(command());
  const count = s.calls.length;
  await s.session.receive(command());
  assert.equal(s.session.closed, true);
  assert.equal(s.calls.length, count);
  for (const source of ["query", "permission"]) {
    const broken = setup();
    const fail = async () => { throw new Error("private Chrome payload"); };
    if (source === "query") broken.api.tabs.query = fail; else broken.api.permissions.contains = fail;
    await broken.session.receive(command());
    assert.deepEqual(result(broken), { type: "error", code: "capture_failed" });
    assert.equal(broken.session.lastFailure, source === "query" ? "tab_query_api" : "permission_api");
    assert.doesNotMatch(JSON.stringify(broken.frames), /private Chrome/);
  }
});

test("credential-tabs shares the original slot while an existing watch continues", async () => {
  const s = setup(), declaration = command();
  s.session.watch.schedule = () => 1;
  s.session.watch.unschedule = () => {};
  s.api.cookies.getAllCookieStores = async () => [{ id: "current", tabIds: [7] }];
  const watch = { version: 1, type: "watch_credentials", request_id: id(10), expires_at_ms: now + 60000,
    bindings: [{ binding_id: id(11), account_id: id(12), tab_id: 7, page_url: page,
      rule_ref: declaration.rule_ref, collection: declaration.collection }] };
  await s.session.receive(watch);
  assert.ok(s.frames.some((frame) => frame.result?.type === "watching"));
  assert.equal(s.session.watch.requestId, watch.request_id);
  const listeners = s.api.cookies.onChanged.listeners.size;
  assert.ok(listeners > 0);
  s.api.cookies.getAllCookieStores = forbidden;
  await s.session.receive(command());
  assert.deepEqual(result(s), { type: "credential_tabs", tabs: [{ tab_id: 7, page_url: page, selected: false }] });
  assert.equal(s.session.watch.requestId, watch.request_id);
  assert.equal(s.api.cookies.onChanged.listeners.size, listeners);
  // Probe retains its original exact-URL query and tab/window result shape.
  s.api.tabs.query = async (query) => { assert.deepEqual(query, { url: "https://login.synthetic.test/*" }); return [{ id: 7, windowId: 3, url: page }]; };
  await s.session.receive({ version: 1, type: "probe", request_id: id(20), page_url: page, expires_at_ms: now + 60000 });
  assert.deepEqual(result(s), { type: "tabs", tabs: [{ id: 7, window_id: 3 }] });
  await s.session.close();
  assert.equal(s.api.cookies.onChanged.listeners.size, 0);
});
