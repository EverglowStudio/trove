import assert from "node:assert/strict";
import test from "node:test";
import { NativeSession, validateNativeCommand } from "../native-session.js";
import { binding, materialObject, credentialTab, siteCredentialCookies, prepareCredentialRefresh, credentialPermissions } from "./credential-fixtures.mjs";

const now = 1_800_000_000_000;
const id = (n = 1) => `00000000-0000-7000-8000-${String(n).padStart(12, "0")}`;
const providers = [
  ["trove.alpha", "https://alpha.example/home", "auth_token"],
  ["trove.beta", "https://creator.beta.example/posts/123", "BETA_SESS"],
  ["trove.gamma", "https://www.gamma.example/home", "session_id"]
];
const target = (provider) => ({ version: 1, session_id: id(2), provider, ...binding(provider), account_id: id(3),
  account_label: "Authorized fixture", remote_id: "selected-id-is-not-authenticated", node_id: "fixture-owner",
  account_revision: "9007199254740993", credential_revision: "18446744073709551614", expires_at_ms: now + 60_000 });
const command = ([provider, page]) => ({ version: 1, type: "credentials", request_id: id(),
  page_url: page, tab_id: 7, target: target(provider), expires_at_ms: now + 30_000 });
const deferred = () => { let resolve, reject; const promise = new Promise((yes, no) => { resolve = yes; reject = no; }); return { promise, resolve, reject }; };
function setup(spec = providers[2]) {
  const [provider, page, name] = spec;
  const frames = [], calls = [];
  const tab = { id: 7, windowId: 2, url: page, incognito: false };
  const domain = provider === "trove.beta" ? ".beta.example" : provider === "trove.gamma" ? ".gamma.example" : ".alpha.example";
  const cookies = [{ name, value: "synthetic_session", domain, path: "/", storeId: "current", httpOnly: true }];
  if (provider !== "trove.alpha") cookies.push({ ...cookies[0], name: "browser_flags", value: '{"enabled":true,"group":"fixture"}' });
  const api = {
    tabs: { async get(value) { calls.push(["tab", value]); return { ...tab }; } },
    permissions: { async contains(value) { calls.push(["permission", value]); return true; } },
    cookies: {
      async getAllCookieStores() { calls.push(["stores"]); return [{ id: "other", tabIds: [8] }, { id: "current", tabIds: [7] }]; },
      async getAll(value) { calls.push(["cookies", value]); return structuredClone(cookies.filter((cookie) => !value.name || value.name === cookie.name)); }
    },
    scripting: { executeScript() { assert.fail("Credentials must not inspect page content"); } },
    storage: { local: { set() { assert.fail("Credentials must not persist material"); } } }
  };
  const session = new NativeSession(api, (frame) => frames.push(frame), { now: () => now, userAgent: () => "Synthetic native UA" });
  return { spec, frames, calls, tab, api, session, cookies };
}

// Keep expiry assertions separate from the helper's default five-minute capture window.
for (const spec of providers) test(`${spec[0]} native refresh keeps current origin/store and exact authorization`, async () => {
  const s = setup(spec);
  await s.session.receive(command(spec));
  const expected = prepareCredentialRefresh(target(spec[0]), new URL(spec[1]).origin,
    s.cookies.map(({ name, value }) => `${name}=${value}`).join("; "), "Synthetic native UA", id(), now);
  expected.expires_at_ms = now + 30_000;
  assert.deepEqual(s.frames, [{ version: 1, type: "result", request_id: id(), result: { type: "credentials", refresh: expected } }]);
  assert.equal(s.session.lastFailure, null);
  assert.ok(s.calls.filter(([name]) => name === "permission").every(([, query]) =>
    JSON.stringify(query) === JSON.stringify(credentialPermissions(spec[0], expected.origin))));
  const queries = s.calls.filter(([name]) => name === "cookies").map(([, query]) => query);
  assert.deepEqual(queries, spec[0] === "trove.alpha" ? [
    { url: spec[1], name: "auth_token", storeId: "current" }, { url: spec[1], name: "ct0", storeId: "current" }
  ] : [{ url: spec[1], storeId: "current" }]);
  await s.session.close();
});

test("Beta parent-domain and non-Secure cookies survive Chrome's per-cookie permission filter", async () => {
  const spec = ["trove.beta", "https://www.beta.example/posts/123", "BETA_SESS"];
  const s = setup(spec);
  s.cookies[0].secure = true;
  s.cookies[1].secure = false;
  s.cookies.push({ ...s.cookies[1], name: "host_flags", domain: ".www.beta.example", value: "synthetic" });
  const grants = new Set(["https://www.beta.example/*"]);
  const queries = [];
  s.api.permissions.contains = async ({ origins, permissions }) => {
    assert.deepEqual(permissions, ["cookies"]);
    return origins.every((origin) => grants.has(origin));
  };
  s.api.cookies.getAll = async (query) => {
    queries.push(query);
    return structuredClone(s.cookies.filter((cookie) => grants.has(
      `${cookie.secure ? "https" : "http"}://${cookie.domain.replace(/^\./, "")}/*`)));
  };
  await s.session.receive(command(spec));
  assert.deepEqual(s.frames, [{ version: 1, type: "result", request_id: id(), result: { type: "error", code: "permission_required" } }]);
  assert.deepEqual(queries, [], "A partial site grant must fail before reading cookies");
  for (const origin of ["http://www.beta.example/*", "https://beta.example/*", "http://beta.example/*"]) grants.add(origin);
  await s.session.receive({ ...command(spec), request_id: id(4) });
  assert.equal(s.frames[1].type, "result");
  assert.equal(materialObject(s.frames[1].result.refresh.materials).cookie, s.cookies.map((c) => `${c.name}=${c.value}`).join("; "));
  assert.deepEqual(queries, [{ url: spec[1], storeId: "current" }]);
  assert.equal(s.session.lastFailure, null);
  await s.session.close();
});

test("native credentials require a fixed valid target and matching HTTPS provider before any browser API", () => {
  const good = command(providers[2]);
  for (const change of [{ target: { ...good.target, provider: "trove.other" } },
    { target: { ...good.target, account_revision: 1 } }, { target: { ...good.target, credentials: {} } },
    { page_url: "https://alpha.example/home" }, { page_url: "https://www.gamma.example.evil.invalid/home" },
    { page_url: "https://www.gamma.example:8443/home" }, { tab_id: -1 }, { target: { ...good.target, expires_at_ms: now + 1 } }]) {
    assert.throws(() => validateNativeCommand({ ...good, ...change }, now), { message: "invalid_request" });
  }
  assert.deepEqual(validateNativeCommand(good, now), good);
});

test("missing cookies/site permission cannot collect anything or request new permission automatically", async () => {
  const s = setup();
  s.api.permissions.contains = async () => false;
  await s.session.receive(command(s.spec));
  assert.deepEqual(s.frames[0].result, { type: "error", code: "permission_required" });
  assert.deepEqual(s.calls, []);
});

test("Beta/Gamma full same-origin Cookie keeps auxiliary JSON but rejects missing, duplicate and unsafe state", () => {
  for (const spec of providers.slice(1)) {
    const s = setup(spec);
    const tab = credentialTab(s.tab, spec[0]);
    const cookies = s.cookies;
    assert.match(siteCredentialCookies(cookies, tab, "current", spec[0]), /browser_flags=\{"enabled":true,"group":"fixture"\}/);
    for (const bad of [cookies.slice(1), [...cookies, cookies[0]],
      [{ ...cookies[0], value: "" }], [{ ...cookies[0], value: "has space" }],
      [{ ...cookies[0], value: "quoted,session" }], [{ ...cookies[0], value: "trailing " }],
      [{ ...cookies[0], value: "bad; other=x" }], [{ ...cookies[0], value: "bad\r\nvalue" }],
      [{ ...cookies[0], partitionKey: {} }], [{ ...cookies[0], partitioned: true }],
      [{ ...cookies[0], domain: ".com" }], [{ ...cookies[0], domain: ".evil.invalid" }],
      [{ ...cookies[0], storeId: "other" }], [{ ...cookies[0], path: "/elsewhere" }],
      [{ ...cookies[0], hostOnly: true }], [{ ...cookies[0], value: "s".repeat(16384) }]]) {
      assert.throws(() => siteCredentialCookies(bad, tab, "current", spec[0]));
    }
  }
});

test("navigation, cookie store changes and revoked permissions after collection never return material", async () => {
  for (const mutation of ["navigation", "store", "permission"]) {
    const s = setup();
    const getAll = s.api.cookies.getAll;
    s.api.cookies.getAll = async (query) => {
      const values = await getAll(query);
      if (mutation === "navigation") s.tab.url += "?changed=1";
      if (mutation === "store") s.api.cookies.getAllCookieStores = async () => [{ id: "other", tabIds: [7] }];
      if (mutation === "permission") s.api.permissions.contains = async () => false;
      return values;
    };
    await s.session.receive(command(s.spec));
    assert.equal(s.frames[0].result.type, "error");
    assert.ok(!JSON.stringify(s.frames).includes("synthetic_session"));
  }
});

test("native Beta preserves scoped auxiliary duplicates in Chrome order", async () => {
  const s = setup(providers[1]);
  s.cookies.push({ ...s.cookies[1], name: "analytics", domain: new URL(s.tab.url).hostname, hostOnly: true, value: "specific" },
    { ...s.cookies[1], name: "analytics", value: "root" });
  const before = structuredClone(s.cookies);
  await s.session.receive(command(s.spec));
  assert.equal(s.frames.length, 1);
  assert.equal(s.frames[0].result.type, "credentials");
  assert.equal(materialObject(s.frames[0].result.refresh.materials).cookie,
    s.cookies.map(({ name, value }) => `${name}=${value}`).join("; "));
  assert.deepEqual(s.cookies, before);
  await s.session.close();
});

test("auxiliary duplicate pairs count toward the original 128-cookie limit", () => {
  for (const spec of providers.slice(1)) {
    const s = setup(spec), tab = credentialTab(s.tab, spec[0]);
    const cookies = [s.cookies[0], ...Array.from({ length: 127 }, (_, index) =>
      ({ ...s.cookies[1], name: "auxiliary", value: String(index) }))];
    const expected = cookies.map(({ name, value }) => `${name}=${value}`).join("; ");
    assert.equal(siteCredentialCookies(cookies, tab, "current", spec[0]), expected);
    assert.equal(prepareCredentialRefresh(target(spec[0]), tab.origin, expected,
      "Synthetic native UA", id(), now).materials[0].value.value, expected);
    const overflow = `${expected}; auxiliary=overflow`;
    assert.throws(() => prepareCredentialRefresh(target(spec[0]), tab.origin, overflow,
      "Synthetic native UA", id(), now));
    assert.throws(() => siteCredentialCookies([...cookies, cookies[1]], tab, "current", spec[0]));
  }
});

test("cancelling credentials drains the actual cookie call; disconnect and duplicates cannot replay material", async () => {
  for (const disconnect of [false, true]) {
    const s = setup();
    const started = deferred(), pending = deferred();
    s.api.cookies.getAll = async () => { started.resolve(); return pending.promise; };
    const run = s.session.receive(command(s.spec));
    await started.promise;
    const closing = disconnect ? s.session.close() : s.session.receive({ version: 1, type: "cancel", request_id: id() });
    assert.ok(s.session.active);
    assert.deepEqual(s.frames, []);
    pending.resolve(s.cookies);
    await Promise.all([run, closing]);
    assert.equal(s.session.active, undefined);
    assert.deepEqual(s.frames, disconnect ? [] : [{ version: 1, type: "result", request_id: id(), result: { type: "error", code: "cancelled" } }]);
    const count = s.calls.length;
    await s.session.receive(command(s.spec));
    assert.equal(s.calls.length, count);
  }
});

test("arbitrary Chrome errors remain redacted for credential collection", async () => {
  const s = setup();
  s.api.cookies.getAll = async () => { throw new Error("synthetic-private-session=must-not-escape"); };
  await s.session.receive(command(s.spec));
  assert.deepEqual(s.frames[0].result, { type: "error", code: "capture_failed" });
  assert.equal(s.session.lastFailure, "cookie_read_api");
  assert.ok(!JSON.stringify(s.frames).includes("must-not-escape"));
});

test("native credential failures distinguish validation categories and keep the original error wire", async () => {
  for (const [kind, code] of [["missing", "cookie_required_missing"], ["duplicate", "cookie_duplicate"],
    ["name", "cookie_name"], ["value", "cookie_value"], ["budget", "cookie_budget"],
    ["store", "cookie_store"], ["scope", "cookie_scope"], ["partition", "cookie_partition"],
    ["shape", "cookie_shape"], ["store-api", "cookie_store_api"], ["read-api", "cookie_read_api"]]) {
    const s = setup();
    if (kind === "missing") s.cookies.shift();
    if (kind === "duplicate") s.cookies.push({ ...s.cookies[0] });
    if (kind === "name") s.cookies[0].name = "invalid name";
    if (kind === "value") s.cookies[0].value = "invalid value";
    if (kind === "budget") s.cookies[0].value = "a".repeat(16384);
    if (kind === "store") s.cookies[0].storeId = "another";
    if (kind === "scope") s.cookies[0].path = "/unselected";
    if (kind === "partition") s.cookies[0].partitionKey = undefined;
    if (kind === "shape") s.api.cookies.getAll = async () => null;
    const fail = async () => { throw { code: "cookie_value", message: "synthetic-private-message", stack: "synthetic-private-stack" }; };
    if (kind === "store-api") s.api.cookies.getAllCookieStores = fail;
    if (kind === "read-api") s.api.cookies.getAll = fail;
    await s.session.receive(command(s.spec));
    assert.deepEqual(s.frames, [{ version: 1, type: "result", request_id: id(), result: { type: "error", code: "capture_failed" } }]);
    assert.equal(s.session.active, undefined);
    assert.equal(s.session.lastFailure, code);
    const status = JSON.stringify({ last_failure: s.session.lastFailure });
    for (const privateValue of [id(), s.tab.url, "synthetic_session", "synthetic-private"]) assert.ok(!status.includes(privateValue));
    await s.session.close();
    assert.equal(s.session.lastFailure, null);
  }
});

test("both cookie-store rechecks preserve their existing native terminal code", async () => {
  for (const changedAt of [2, 3]) {
    const s = setup();
    let reads = 0;
    s.api.cookies.getAllCookieStores = async () => [{ id: ++reads >= changedAt ? "replacement" : "current", tabIds: [7] }];
    await s.session.receive(command(s.spec));
    assert.deepEqual(s.frames, [{ version: 1, type: "result", request_id: id(),
      result: { type: "error", code: changedAt === 2 ? "capture_failed" : "page_changed" } }]);
    assert.equal(s.session.lastFailure, "cookie_store");
  }
});

test("cancel and close suppress late credential errors until the actual cookie call drains", async () => {
  for (const close of [false, true]) for (const rejects of [false, true]) {
    const s = setup(), started = deferred(), cookies = deferred();
    s.api.cookies.getAll = () => { started.resolve(); return cookies.promise; };
    const run = s.session.receive(command(s.spec));
    await started.promise;
    let drained = false;
    const stopping = (close ? s.session.close() : s.session.receive({ version: 1, type: "cancel", request_id: id() }))
      .then(() => { drained = true; });
    await Promise.resolve();
    assert.equal(drained, false);
    assert.ok(s.session.active);
    assert.equal(s.session.lastFailure, null);
    assert.deepEqual(s.frames, []);
    if (rejects) cookies.reject(new Error("synthetic-private-cookie-failure"));
    else cookies.resolve([{ ...s.cookies[0], partitionKey: {} }]);
    await Promise.all([run, stopping]);
    assert.equal(drained, true);
    assert.equal(s.session.active, undefined);
    assert.equal(s.session.lastFailure, close ? null : "cancelled");
    assert.deepEqual(s.frames, close ? [] : [{ version: 1, type: "result", request_id: id(), result: { type: "error", code: "cancelled" } }]);
    await s.session.close();
    assert.equal(s.session.lastFailure, null);
  }
});
