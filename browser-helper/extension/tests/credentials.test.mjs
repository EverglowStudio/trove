import assert from "node:assert/strict";
import test from "node:test";
import { CredentialFlow, CREDENTIAL_PENDING_KEY, validateCredentialPending, validateCredentialReceipt } from "../credential-flow.js";
import { credentialStore, credentialErrorCode, validateCredentialTarget } from "../credentials.js";
import { binding, materialObject, materials, credentialTab, credentialCookies, siteCredentialCookies, validateCookieHeader, prepareCredentialRefresh } from "./credential-fixtures.mjs";

const ENDPOINT = "http://127.0.0.1:19281/v1/browser";
const SESSION = "10000000-0000-4000-8000-000000000001";
const REQUEST = "20000000-0000-4000-8000-000000000001";
const TOKEN = "synthetic-connection-token-with-no-private-data";
const target = () => ({ version: 1, session_id: SESSION, provider: "trove.alpha", ...binding(),
  account_id: "30000000-0000-4000-8000-000000000001", account_label: "Fixture account", remote_id: "fixture-remote",
  node_id: "credential-owner-node", account_revision: "18446744073709551615", credential_revision: "9007199254740993",
  expires_at_ms: Date.now() + 600_000 });
const tab = () => ({ id: 7, url: "https://alpha.example/home" });
const cookie = (name, extras = {}) => ({ name, value: "synthetic_only", domain: ".alpha.example", path: "/", storeId: "current", httpOnly: true, ...extras });
const reference = () => ({ request_id: REQUEST, session_id: SESSION, expires_at_ms: Date.now() + 600_000, token: TOKEN });
const receipt = (pending, outcome = { state: "accepted" }, expires = pending.expires_at_ms) => ({
  version: 1, request_id: pending.request_id, session_id: pending.session_id, expires_at_ms: expires, outcome });
const json = (value, status = 200) => new Response(JSON.stringify(value), { status, headers: { "content-type": "application/json" } });

function platform(t, storage = {}) {
  const env = { storage, target: target(), tab: tab(), stores: [{ id: "other", tabIds: [8] }, { id: "current", tabIds: [7] }],
    reads: [], requests: [], permissions: [], permissionChecks: [], writes: [], granted: true, authorized: false, scriptReads: 0,
    cookies: { auth_token: [cookie("auth_token")], ct0: [cookie("ct0")] } };
  const globals = {
    navigator: { userAgent: "Synthetic real navigator User-Agent" },
    chrome: {
      storage: { session: {
        async get(key) { return { [key]: structuredClone(storage[key]) }; },
        async set(value) { env.writes.push(structuredClone(value)); Object.assign(storage, structuredClone(value)); }
      } },
      tabs: { async query(query) { assert.deepEqual(query, { active: true, currentWindow: true }); return [structuredClone(env.tab)]; } },
      permissions: { async request(request) {
        env.permissions.push(request); await env.onPermission?.(); env.authorized = env.granted; return env.granted;
      }, async contains(value) { env.permissionChecks.push(value); return env.authorized && env.granted; } },
      cookies: {
        async getAllCookieStores() { return structuredClone(env.stores); },
        async getAll(details) { env.reads.push(details); await env.onCookie?.(details); return structuredClone(env.cookies[details.name]); }
      },
      scripting: { async executeScript() { env.scriptReads++; throw new Error("Credential refresh must not scan or scrape a page"); } }
    },
    fetch: async (url, options) => {
      env.requests.push({ url, ...options });
      assert.equal(options.redirect, "error");
      assert.equal(options.credentials, "omit");
      assert.equal(options.cache, "no-store");
      assert.ok(options.signal instanceof AbortSignal);
      if (env.respond) return env.respond(url, options);
      if (url === `${ENDPOINT}/credential-target`) return json(env.target);
      if (url === `${ENDPOINT}/credentials` && options.method === "POST") {
        const body = JSON.parse(options.body);
        return json(receipt(body, { state: "accepted" }), 202);
      }
      const pending = storage[CREDENTIAL_PENDING_KEY];
      assert.equal(url, `${ENDPOINT}/credentials/${pending.request_id}`);
      assert.equal(options.method, "GET");
      assert.equal(options.headers.authorization, `Bearer ${pending.token}`);
      return json(receipt(pending, { state: "updated", credential_revision: "18446744073709551615" }));
    }
  };
  for (const [key, value] of Object.entries(globals)) {
    const old = Object.getOwnPropertyDescriptor(globalThis, key);
    Object.defineProperty(globalThis, key, { configurable: true, writable: true, value });
    t.after(() => old ? Object.defineProperty(globalThis, key, old) : delete globalThis[key]);
  }
  return env;
}

test("target shape and full u64 revisions stay typed decimal strings", () => {
  const good = target();
  assert.deepEqual(validateCredentialTarget(good), good);
  assert.equal(validateCredentialTarget(good).account_revision, "18446744073709551615");
  for (const bad of [0, 1, "01", "-1", "+1", "1.0", "1e3", "1\n", "1\r", "1\u2028", "1\u2029", "18446744073709551616"]) {
    assert.throws(() => validateCredentialTarget({ ...good, credential_revision: bad }));
  }
  for (const change of [{ account_revision: "0" }, { session_id: "not-a-uuid" }, { session_id: SESSION + "\n" }, { account_id: 1 },
    { provider: "trove.other" }, { expires_at_ms: Date.now() }, { expires_at_ms: Number.MAX_SAFE_INTEGER + 1 },
    { remote_id: null }, { node_id: {} }, { route_node: "must-not-be-a-target" }, { cookie: "must-not-be-accepted" }]) {
    assert.throws(() => validateCredentialTarget({ ...good, ...change }));
  }
  const missing = { ...good }; delete missing.account_label;
  assert.throws(() => validateCredentialTarget(missing));
  assert.equal(validateCredentialTarget({ ...good, credential_revision: "0" }).credential_revision, "0");
});

test("only exact Alpha HTTPS origins and the tabIds-matched cookie store are accepted", () => {
  assert.equal(credentialTab(tab()).origin, "https://alpha.example");
  assert.equal(credentialTab({ id: 8, url: "https://alt-alpha.example/home" }).origin, "https://alt-alpha.example");
  for (const url of ["http://alpha.example/home", "https://www.alpha.example", "https://api.alpha.example", "https://alpha.example:8443",
    "https://alpha.example.evil.invalid", "https://u:p@alpha.example", "https://alpha.example@evil.invalid", "file:///alpha.example", "blob:https://alpha.example/a"]) {
    assert.throws(() => credentialTab({ id: 7, url }));
  }
  assert.equal(credentialStore([{ id: "other", tabIds: [9] }, { id: "current", tabIds: [7] }], 7), "current");
  assert.throws(() => credentialStore([{ id: "default", tabIds: [9] }], 7));
  assert.throws(() => credentialStore([{ id: "a", tabIds: [7] }, { id: "b", tabIds: [7] }], 7));
});

test("minimal cookie projection rejects duplicates, partitioning, cross-origin/store/path and limits", () => {
  const auth = cookie("auth_token");
  const csrf = cookie("ct0");
  assert.equal(credentialCookies([auth], [], tab(), "current"), "auth_token=synthetic_only");
  assert.equal(credentialCookies([auth], [csrf], tab(), "current"), "auth_token=synthetic_only; ct0=synthetic_only");
  assert.equal(credentialCookies([cookie("auth_token", { domain: "alpha.example" })], [], tab(), "current"), "auth_token=synthetic_only");
  for (const extras of [{ partitionKey: { topLevelSite: "https://alpha.example" } }, { partitionKey: undefined }, { partitioned: true },
    { domain: ".alt-alpha.example" }, { domain: ".com" }, { domain: "api.alpha.example" }, { storeId: "other" }, { path: "/private" },
    { name: "unrelated" }, { value: "" }, { value: "x".repeat(1025) }, { value: "a;b" }, { value: "a\nb" },
    { value: "a\n" }, { value: "a\r" }, { value: "a\u2028" }, { value: "a\u2029" }, { value: "non/ascii" }]) {
    assert.throws(() => credentialCookies([cookie("auth_token", extras)], [], tab(), "current"));
  }
  for (const [a, c] of [[[], []], [[auth, auth], []], [[auth], [csrf, csrf]], [[auth], [auth]]]) {
    assert.throws(() => credentialCookies(a, c, tab(), "current"));
  }
  const altTab = { id: 7, url: "https://alt-alpha.example/home" };
  assert.throws(() => credentialCookies([auth], [], altTab, "current"));
  assert.equal(credentialCookies([cookie("auth_token", { domain: ".alt-alpha.example" })], [], altTab, "current"), "auth_token=synthetic_only");
});

test("refresh contains only the fixed wire fields, real UA, and a bounded fresh window", () => {
  const now = Date.now();
  const bound = { ...target(), expires_at_ms: now + 150_000 };
  const payload = prepareCredentialRefresh(bound, "https://alpha.example", "auth_token=fixture; ct0=csrf", "Fixture UA", REQUEST, now);
  assert.deepEqual(payload, { version: 1, request_id: REQUEST, session_id: SESSION, provider: "trove.alpha", origin: "https://alpha.example",
    captured_at_ms: now, expires_at_ms: bound.expires_at_ms, rule_ref: bound.rule_ref, materials: materials({ cookie: "auth_token=fixture; ct0=csrf", user_agent: "Fixture UA" }) });
  assert.equal(prepareCredentialRefresh(target(), "https://alpha.example", "auth_token=fixture", "Fixture UA", REQUEST, now).expires_at_ms, now + 300_000);
  for (const value of ["", "ua\r\ninjected", "ua\u0000", "ua\u007f", "ua\u0085", "x".repeat(1025), "é".repeat(513)]) {
    assert.throws(() => prepareCredentialRefresh(bound, "https://alpha.example", "auth_token=fixture", value, REQUEST, now));
  }
  for (const value of ["ct0=csrf", "auth_token=one; auth_token=two", "auth_token=one; other=two", "auth_token=one\n",
    "auth_token=one; ct0=csrf\r", "auth_token=" + "a".repeat(16385)]) {
    assert.throws(() => prepareCredentialRefresh(bound, "https://alpha.example", value, "Fixture UA", REQUEST, now));
  }
  assert.throws(() => prepareCredentialRefresh(bound, "https://www.alpha.example", "auth_token=fixture", "Fixture UA", REQUEST, now));
  assert.ok(new TextEncoder().encode(JSON.stringify(prepareCredentialRefresh(bound, "https://alpha.example",
    `auth_token=${"a".repeat(1024)}; ct0=${"b".repeat(1024)}`, "x".repeat(1024), REQUEST, now))).length <= 32768);
});

test("receipt validation binds request/session, closed outcome shapes and string revisions", () => {
  const pending = reference();
  for (const outcome of [{ state: "accepted" }, { state: "writing" }, { state: "cancelled" },
    { state: "updated", credential_revision: "18446744073709551615" }, { state: "rejected", code: "conflict" },
    { state: "unconfirmed", code: "unavailable" }]) {
    assert.deepEqual(validateCredentialReceipt(receipt(pending, outcome), pending).outcome, outcome);
  }
  // The capture window can expire while the same receipt remains queryable.
  assert.equal(validateCredentialReceipt(receipt(pending, { state: "writing" }, Date.now() - 1), pending).outcome.state, "writing");
  for (const outcome of [{ state: "updated", credential_revision: 9007199254740992 }, { state: "updated", credential_revision: "01" },
    { state: "accepted", code: "unknown" }, { state: "unknown" }, { state: "unconfirmed", code: "private-response" },
    { state: "rejected", code: "conflict", secret: "never-show-this" }]) {
    assert.throws(() => validateCredentialReceipt(receipt(pending, outcome), pending));
  }
  for (const change of [{ request_id: SESSION }, { session_id: REQUEST }, { expires_at_ms: pending.expires_at_ms + 1 },
    { expires_at_ms: 0 }, { version: 2 }, { secret: "never-show-this" }]) {
    assert.throws(() => validateCredentialReceipt({ ...receipt(pending), ...change }, pending));
  }
  assert.throws(() => validateCredentialPending({ ...pending, payload: {} }));
});

test("inspection is read-only; explicit update reads only two names from the current store", async (t) => {
  const pairing = { token: TOKEN, expires_at_ms: Date.now() + 3_600_000 };
  const env = platform(t, { pairing });
  const flow = new CredentialFlow();
  await flow.restore();
  assert.equal(env.requests.length, 0);
  await flow.inspect(TOKEN);
  assert.equal(flow.canUpdate, true);
  assert.equal(env.reads.length, 0);
  assert.equal(env.permissions.length, 0);
  const updating = flow.update();
  assert.deepEqual(env.permissions, [{ permissions: ["cookies", "webRequest"], origins: ["http://*/*", "https://*/*"] }],
    "request runs synchronously in the update click, before any await");
  await updating;
  assert.ok(env.permissionChecks.every((value) => JSON.stringify(value)
    === JSON.stringify({ origins: ["https://alpha.example/*", "http://alpha.example/*"], permissions: ["cookies"] })),
    "the broader grant must not broaden the exact collection checks");
  assert.deepEqual(env.reads, [
    { url: "https://alpha.example/home", name: "auth_token", storeId: "current" },
    { url: "https://alpha.example/home", name: "ct0", storeId: "current" }
  ]);
  assert.equal(env.scriptReads, 0);
  assert.deepEqual(env.storage.pairing, pairing);
  const saved = env.storage[CREDENTIAL_PENDING_KEY];
  assert.deepEqual(Object.keys(saved).sort(), ["expires_at_ms", "request_id", "session_id", "token"]);
  assert.equal(saved.expires_at_ms, env.target.expires_at_ms);
  assert.equal(JSON.stringify(env.writes).includes("synthetic_only"), false);
  const post = env.requests.find((request) => request.method === "POST");
  assert.equal(post.url, `${ENDPOINT}/credentials`);
  assert.equal(materialObject(JSON.parse(post.body).materials).user_agent, navigator.userAgent);
  assert.equal(flow.receipt.outcome.state, "accepted");
  assert.match(flow.message, /saving has not finished/);
  assert.equal(flow.locked, true);
  await flow.update();
  await flow.check();
  assert.equal(flow.locked, false);
  assert.match(flow.message, /does not verify a valid site login/);
  env.target.credential_revision = "18446744073709551615";
  await flow.inspect(TOKEN);
  assert.equal(flow.canUpdate, false, "a revision change cannot authorize another request in this session");
  await flow.update();
  assert.equal(env.requests.filter((request) => request.method === "POST").length, 1);
  assert.equal(env.reads.length, 2);
});

test("already authorized manual updates skip approval; revocation still prevents collection", async (t) => {
  const env = platform(t);
  env.authorized = true;
  const flow = new CredentialFlow();
  await flow.restore();
  await flow.inspect(TOKEN);
  assert.equal(flow.permissionGranted, true);
  env.authorized = false;
  await flow.update();
  assert.deepEqual(env.permissions, [], "a cached grant does not trigger a second prompt");
  assert.deepEqual(env.reads, [], "the collection checks actual permissions before reading");
  assert.equal(env.requests.some((request) => request.method === "POST"), false);
  env.authorized = true;
  await flow.refreshPermission();
  await flow.update();
  assert.deepEqual(env.permissions, []);
  assert.equal(env.reads.length, 2);
  assert.equal(env.requests.filter((request) => request.method === "POST").length, 1);
});

test("lost POST reply and popup reopen query the original ID/token without any secret persistence or replay", async (t) => {
  const env = platform(t);
  const flow = new CredentialFlow();
  await flow.restore();
  await flow.inspect(TOKEN);
  env.respond = async (_url, options) => { assert.equal(options.method, "POST"); throw new TypeError("synthetic lost reply"); };
  await flow.update();
  assert.equal(flow.locked, true);
  const original = structuredClone(env.storage[CREDENTIAL_PENDING_KEY]);
  assert.ok(original.request_id);
  env.respond = undefined;
  env.storage.pairing = { token: "different-synthetic-connection-token", expires_at_ms: env.target.expires_at_ms };
  const reopened = new CredentialFlow();
  await reopened.restore();
  assert.deepEqual(reopened.pending, original);
  const now = Date.now();
  t.mock.method(Date, "now", () => now + 310_000);
  await reopened.check();
  assert.equal(reopened.receipt.outcome.state, "updated");
  assert.equal(env.requests.at(-1).url, `${ENDPOINT}/credentials/${original.request_id}`);
  assert.equal(env.requests.at(-1).headers.authorization, `Bearer ${original.token}`);
  assert.equal(env.requests.filter((request) => request.method === "POST").length, 1);
  assert.equal(env.reads.length, 2);
  assert.deepEqual(env.storage[CREDENTIAL_PENDING_KEY], original);
});

test("unknown receipt and unconfirmed write never resend or infer success from a new credential revision", async (t) => {
  const env = platform(t, { [CREDENTIAL_PENDING_KEY]: reference() });
  const flow = new CredentialFlow();
  await flow.restore();
  env.respond = async () => json(receipt(flow.pending, { state: "unconfirmed", code: "unavailable" }), 202);
  await flow.check();
  assert.equal(flow.locked, true);
  assert.match(flow.message, /Only check this original result/);
  await flow.update();
  env.respond = async () => new Response(null, { status: 404 });
  await flow.check();
  assert.equal(flow.unknown, true);
  assert.match(flow.message, /result is unknown/);
  env.respond = undefined;
  env.target.credential_revision = "18446744073709551615";
  await flow.inspect(TOKEN);
  await flow.update();
  assert.equal(flow.canUpdate, false);
  assert.equal(env.requests.every((request) => request.method === "GET"), true);
  assert.equal(env.reads.length, 0);
  // Only an explicit inspection of a genuinely new authorization enables a new update.
  env.target.session_id = "10000000-0000-4000-8000-000000000002";
  await flow.inspect(TOKEN);
  assert.equal(flow.canUpdate, true);
  assert.equal(env.requests.every((request) => request.method === "GET"), true);
  const queries = env.requests.length;
  await flow.check();
  assert.equal(env.requests.length, queries, "an old receipt cannot be presented under a new target");
  assert.match(flow.message, /earlier authorization/);
});

for (const change of ["tab", "origin", "store", "duplicate-store", "permission", "partition"]) {
  test(`selection/store isolation rejects ${change} changes before submission`, async (t) => {
    const env = platform(t);
    const flow = new CredentialFlow();
    await flow.restore();
    await flow.inspect(TOKEN);
    if (change === "tab") env.onPermission = () => { env.tab.id = 8; };
    if (change === "origin") env.onPermission = () => { env.tab.url = "https://alt-alpha.example/home"; };
    if (change === "store") env.onCookie = (details) => { if (details.name === "ct0") env.stores = [{ id: "changed", tabIds: [7] }]; };
    if (change === "duplicate-store") env.stores.push({ id: "ambiguous", tabIds: [7] });
    if (change === "permission") env.granted = false;
    if (change === "partition") env.cookies.auth_token[0].partitionKey = { topLevelSite: "https://alpha.example" };
    await flow.update();
    assert.equal(env.requests.some((request) => request.method === "POST"), false);
    assert.equal(env.writes.length, 0);
    assert.equal(flow.pending, undefined);
    if (["tab", "origin", "duplicate-store", "permission"].includes(change)) assert.equal(env.reads.length, 0);
  });
}

test("unsupported target and expired authorization never read cookies or send updates", async (t) => {
  const env = platform(t);
  const flow = new CredentialFlow();
  await flow.restore();
  env.respond = async () => new Response(null, { status: 404 });
  await flow.inspect(TOKEN);
  assert.equal(flow.canUpdate, false);
  assert.match(flow.message, /Media capture remains available/);
  env.respond = undefined;
  await flow.inspect(TOKEN);
  const now = Date.now();
  t.mock.method(Date, "now", () => now + 700_000);
  await flow.update();
  assert.equal(env.permissions.length, 0);
  assert.equal(env.reads.length, 0);
  assert.equal(env.requests.some((request) => request.method === "POST"), false);
});

test("failed reference persistence never dispatches the secret payload", async (t) => {
  const env = platform(t);
  chrome.storage.session.set = async () => { throw new Error("synthetic storage failure"); };
  const flow = new CredentialFlow();
  await flow.restore();
  await flow.inspect(TOKEN);
  await flow.update();
  assert.equal(env.requests.some((request) => request.method === "POST"), false);
  assert.equal(flow.canUpdate, false);
});

test("failed or malformed reference recovery cannot create a replacement request", async (t) => {
  const env = platform(t, { [CREDENTIAL_PENDING_KEY]: { ...reference(), payload: "must-not-be-persisted" } });
  const flow = new CredentialFlow();
  await flow.restore();
  await flow.inspect(TOKEN);
  await flow.update();
  assert.equal(flow.canUpdate, false);
  assert.equal(env.requests.length, 0);
  assert.equal(env.reads.length, 0);
  chrome.storage.session.get = async () => { throw new Error("synthetic storage read failure"); };
  const reopened = new CredentialFlow();
  await reopened.restore();
  assert.match(reopened.message, /Could not restore the original update reference/);
  await reopened.inspect(TOKEN);
  await reopened.update();
  assert.equal(env.requests.length, 0);
  assert.equal(env.reads.length, 0);
});

test("tab/store changes during reference persistence are caught before the POST", async (t) => {
  const env = platform(t);
  const save = chrome.storage.session.set;
  chrome.storage.session.set = async (value) => {
    await save(value);
    env.stores = [{ id: "replacement", tabIds: [7] }];
  };
  const flow = new CredentialFlow();
  await flow.restore();
  await flow.inspect(TOKEN);
  await flow.update();
  assert.ok(env.storage[CREDENTIAL_PENDING_KEY]);
  assert.equal(env.requests.some((request) => request.method === "POST"), false);
  assert.match(flow.message, /cookie store changed/);
  assert.equal(flow.canUpdate, false);
});

test("a malformed response never exposes helper text or releases the original request for replay", async (t) => {
  const env = platform(t, { [CREDENTIAL_PENDING_KEY]: reference() });
  const flow = new CredentialFlow();
  await flow.restore();
  env.respond = async () => json(receipt(flow.pending, { state: "rejected", code: "PRIVATE_HELPER_TEXT" }));
  await flow.check();
  assert.equal(flow.message.includes("PRIVATE_HELPER_TEXT"), false);
  assert.equal(flow.receipt, undefined);
  assert.equal(flow.locked, true);
  await flow.update();
  assert.equal(env.requests.every((request) => request.method === "GET"), true);
  assert.equal(env.reads.length, 0);
});

test("cookie rejection categories keep the original messages and accept only local CredentialErrors", () => {
  const provider = "trove.gamma", page = { id: 7, url: "https://www.gamma.example/home" };
  const good = { name: "session_id", value: "synthetic", domain: ".gamma.example", path: "/", storeId: "current" };
  const scopeMessage = "Unsupported, partitioned or out-of-scope sign-in cookies. No update was sent.";
  const headerMessage = "Unsupported, duplicate or malformed sign-in cookies. No update was sent.";
  const missingMessage = "The site's required session cookie is missing. Complete sign-in in the browser first.";

  const check = (operation, code, message) => assert.throws(operation, (error) => {
    assert.equal(credentialErrorCode(error), code);
    assert.equal(error.code, code);
    assert.equal(error.message, message);
    assert.throws(() => { error.code = "synthetic-private-must-not-escape"; }, TypeError);
    return true;
  });
  for (const [values, code, message] of [
    [[], "cookie_required_missing", "No supported session is available in the authorized tab."],
    [null, "cookie_shape", "No supported session is available in the authorized tab."],
    [[null], "cookie_shape", scopeMessage],
    [[{ ...good, name: "aux" }], "cookie_required_missing", missingMessage],
    [[good, good], "cookie_duplicate", headerMessage],
    [[{ ...good, name: "invalid name" }], "cookie_name", headerMessage],
    [[{ ...good, name: 7 }], "cookie_name", scopeMessage],
    [[{ ...good, value: null }], "cookie_value", scopeMessage],
    [[{ ...good, value: "" }], "cookie_value", headerMessage],
    [[{ ...good, value: "quoted,session" }], "cookie_value", headerMessage],
    [[{ ...good, value: "contains space" }], "cookie_value", "Malformed sign-in cookie. No update was sent."],
    [[{ ...good, value: "bad;value" }], "cookie_value", "Malformed sign-in cookie. No update was sent."],
    [[{ ...good, value: "s".repeat(16384) }], "cookie_budget", "Sign-in cookies exceed the update budget."],
    [Array.from({ length: 129 }, () => good), "cookie_budget", "No supported session is available in the authorized tab."],
    [[{ ...good, storeId: "different" }], "cookie_store", scopeMessage],
    [[{ ...good, domain: ".com" }], "cookie_scope", scopeMessage],
    [[{ ...good, domain: ".evil.invalid" }], "cookie_scope", scopeMessage],
    [[{ ...good, path: "/elsewhere" }], "cookie_scope", scopeMessage],
    [[{ ...good, path: "/hom" }], "cookie_scope", scopeMessage],
    [[{ ...good, hostOnly: true }], "cookie_scope", scopeMessage],
    [[{ ...good, partitionKey: undefined }], "cookie_partition", scopeMessage],
    [[{ ...good, partitionKey: {} }], "cookie_partition", scopeMessage],
    [[{ ...good, partitioned: true }], "cookie_partition", scopeMessage]
  ]) check(() => siteCredentialCookies(values, page, "current", provider), code, message);
  for (const stores of [[], null, [{ id: "current", tabIds: [8] }],
    [{ id: "a", tabIds: [7] }, { id: "b", tabIds: [7] }], [{ id: "", tabIds: [7] }]]) {
    check(() => credentialStore(stores, 7), "cookie_store", "The current tab's exact cookie store is unavailable or ambiguous.");
  }
  for (const [value, code] of [["auth_token=x; other=y", "cookie_name"], ["auth_token=x; ct0=first; ct0=second", "cookie_duplicate"],
    ["auth_token=non/ascii", "cookie_value"], [`auth_token=${"a".repeat(1025)}`, "cookie_budget"]]) {
    check(() => validateCookieHeader("trove.alpha", value), code, headerMessage);
  }
  for (const error of [new Error("synthetic-private-message"), "synthetic-private-string", null,
    { code: "cookie_value", message: "synthetic-private-message" },
    { get code() { assert.fail("Unknown error fields must not be read"); },
      get message() { assert.fail("Unknown error text must not be read"); } }]) {
    assert.equal(credentialErrorCode(error), undefined);
  }
});

test("diagnostic classification preserves cookie ordering, byte limits and required versus auxiliary values", () => {
  const provider = "trove.gamma", prefix = "session_id=synthetic; aux=";
  const atLimit = prefix + "a".repeat(16384 - prefix.length);
  assert.equal(validateCookieHeader(provider, atLimit), atLimit);
  assert.throws(() => validateCookieHeader(provider, atLimit + "a"), { code: "cookie_budget" });
  const atCount = ["session_id=synthetic", ...Array.from({ length: 127 }, (_, i) => `aux=${i}`)].join("; ");
  assert.equal(validateCookieHeader(provider, atCount), atCount);
  assert.throws(() => validateCookieHeader(provider, atCount + "; aux=overflow"), { code: "cookie_budget" });
  const auxiliary = 'session_id=synthetic; flags={"enabled":true,"group":"fixture"}; empty=; flags=specific';
  assert.equal(validateCookieHeader(provider, auxiliary), auxiliary);
  assert.throws(() => validateCookieHeader(provider, 'session_id="synthetic"'), { code: "cookie_value" });
  for (const value of ["s\r", "s\n", "s\\", "s\u007f", "s\u0085", "s\u2028"]) {
    assert.throws(() => validateCookieHeader(provider, `session_id=${value}`), { code: "cookie_value" });
  }
  for (const path of ["/", "/home", "/home/"]) {
    const cookies = [{ name: "session_id", value: "synthetic", domain: "www.gamma.example", hostOnly: true, path, storeId: "current" }];
    assert.equal(siteCredentialCookies(cookies, { id: 7, url: "https://www.gamma.example/home/child" }, "current", provider), "session_id=synthetic");
  }
});
