import assert from "node:assert/strict";
import test from "node:test";
import { validateCredentialTarget } from "../credentials.js";
import { binding, rule, materialObject, credentialOrigin, credentialTab, collectCredentialSession, prepareSessionRefresh, validateCredentialSession, credentialPermissions } from "./credential-fixtures.mjs";

const now = 1800000000000;
const id = "11111111-1111-4111-8111-111111111111";
const target = (provider) => ({ version: 1, session_id: id, provider, ...binding(provider), account_id: id, account_label: "Fixture",
  remote_id: "unverified-selected-account", node_id: "fixture-node", account_revision: "1", credential_revision: "0", expires_at_ms: now + 60000 });

for (const [provider, origin, domain, names] of [
  ["trove.flat-api", "https://flat.example", ".flat.example", ["uid", "uid_sig"]],
  ["trove.flat-session", "https://www.flat-session.example", ".flat-session.example", ["SESS_TOKEN"]],
  ["trove.multi-origin", "https://primary.example", ".primary.example", ["member_id", "pass_hash"]],
  ["trove.multi-origin", "https://mirror.example", ".mirror.example", ["member_id", "pass_hash", "aux_token"]]
]) test(`${provider} ${origin} collects only its selected store and preserves auxiliary cookies`, async () => {
  const calls = [], tab = credentialTab({ id: 7, url: `${origin}/home` }, provider);
  const cookies = [...names, "aux"].map((name) => ({ name, value: "synthetic", domain, path: "/", storeId: "selected" }));
  const api = { cookies: {
    async getAllCookieStores() { return [{ id: "other", tabIds: [8] }, { id: "selected", tabIds: [7] }]; },
    async getAll(query) { calls.push(query); return cookies; }
  }, scripting: { executeScript() { assert.fail("Cookie-only sites must not inspect a page"); } } };
  const { session, storeId } = await collectCredentialSession(api, tab, provider, "Synthetic UA");
  assert.equal(storeId, "selected");
  assert.deepEqual(calls, [{ url: tab.url, storeId: "selected" }]);
  assert.deepEqual(session, { cookie: cookies.map((c) => `${c.name}=${c.value}`).join("; "), user_agent: "Synthetic UA" });
  assert.equal(prepareSessionRefresh(target(provider), origin, session, id, now).provider, provider);
  for (const missing of names.slice(0, provider === "trove.multi-origin" ? 2 : names.length)) {
    assert.throws(() => validateCredentialSession(provider, origin,
      { ...session, cookie: cookies.filter((c) => c.name !== missing).map((c) => `${c.name}=${c.value}`).join("; ") }));
  }
});

test("dynamic permission sets contain only the current page and its one necessary API origin", () => {
  for (const [provider, page, api] of [
    ["trove.headers", "https://headers.example", "https://api.headers.example"],
    ["trove.identity", "https://identity.example", "https://api.identity.example"],
    ["trove.cookie-bound", "https://bound.example", "https://bound.example"],
    ["trove.bearer", "https://bearer.example", "https://api.bearer.example"],
    ["trove.session", "https://www.session.example", "https://www.session.example"]
  ]) {
    assert.equal(credentialOrigin(provider, page), page);
    assert.deepEqual(credentialPermissions(provider, page), { origins: [...new Set([page, api])].map((o) => `${o}/*`), permissions: ["cookies", "webRequest"] });
    for (const bad of [`${page}.evil.invalid`, page.replace("https:", "http:"), `${page}:8443`, `${page}/path`]) {
      assert.throws(() => credentialOrigin(provider, bad));
    }
  }
  assert.deepEqual(credentialPermissions("trove.multi-origin", "https://mirror.example"),
    { origins: ["https://mirror.example/*", "http://mirror.example/*"], permissions: ["cookies"] });
});

test("cookie permissions cover only the selected host and its supported parent domains", () => {
  for (const [provider, origin, hosts] of [
    ["trove.beta", "https://www.beta.example", ["www.beta.example", "beta.example"]],
    ["trove.beta", "https://creator.beta.example", ["creator.beta.example", "beta.example"]],
    ["trove.beta", "https://posts.creator.beta.example", ["posts.creator.beta.example", "creator.beta.example", "beta.example"]],
    ["trove.beta", "https://beta.example", ["beta.example"]],
    ["trove.gamma", "https://www.gamma.example", ["www.gamma.example", "gamma.example"]],
    ["trove.gamma", "https://gamma.example", ["gamma.example"]],
    ["trove.flat-session", "https://www.flat-session.example", ["www.flat-session.example", "flat-session.example"]],
    ["trove.alpha", "https://alt-alpha.example", ["alt-alpha.example"]],
    ["trove.flat-api", "https://flat.example", ["flat.example"]],
    ["trove.multi-origin", "https://primary.example", ["primary.example"]]
  ]) {
    assert.deepEqual(credentialPermissions(provider, origin), {
      origins: hosts.flatMap((host) => [`https://${host}/*`, `http://${host}/*`]), permissions: ["cookies"]
    });
  }
  for (const origin of ["https://beta.example.evil.invalid", "http://www.beta.example", "https://www.beta.example:8443", "https://cc"]) {
    assert.throws(() => credentialPermissions("trove.beta", origin));
  }
});

const sessions = [
  ["trove.headers", "https://headers.example", { authorization: "Token token=synthetic", cookie: null, client_data: null, user_agent: "Fixture UA" }],
  ["trove.identity", "https://identity.example", { account_id: "9007199254740993", auth_token: "synthetic", client_id: "fixture-client", session_id: "fixture-session", check_key: "fixture-check", user_agent: "Fixture UA" }],
  ["trove.cookie-bound", "https://bound.example", { cookie: "auth_id=123; other=synthetic", auth_id: "123", x_bc: "fixture-bc", app_token: "fixture-app", x_rev: "fixture-rev", user_agent: "Fixture UA" }],
  ["trove.bearer", "https://bearer.example", { device_id: "fixture-device", access_token: "fixture-token", captcha_token: "fixture-captcha", user_agent: "Fixture UA" }]
];
for (const [provider, origin, session] of sessions) test(`${provider} requires its complete fixed fields and cannot accept another provider's shape`, () => {
  assert.deepEqual(materialObject(prepareSessionRefresh(target(provider), origin, session, id, now).materials), Object.fromEntries(Object.entries(session).filter(([, value]) => value !== null)));
  assert.throws(() => validateCredentialSession(provider, origin, { ...session, arbitrary: "bag" }));
  for (const field of Object.keys(session)) {
    const missing = { ...session }; delete missing[field];
    if (rule(provider).fields.find((f) => f.id === field).required) assert.throws(() => validateCredentialSession(provider, origin, missing));
    else assert.doesNotThrow(() => validateCredentialSession(provider, origin, missing));
    if (session[field] !== null) assert.throws(() => validateCredentialSession(provider, origin, { ...session, [field]: "bad\r\nheader" }));
  }
  for (const [other, , material] of sessions) if (other !== provider) assert.throws(() => validateCredentialSession(provider, origin, material));
});

test("CookieBound cookie identity and TokenIdentity current-user ID are not coerced or guessed", () => {
  const bound = sessions[2], identity = sessions[1];
  assert.throws(() => validateCredentialSession(bound[0], bound[1], { ...bound[2], auth_id: "124" }));
  assert.throws(() => validateCredentialSession(bound[0], bound[1], { ...bound[2], cookie: "auth_id=123; auth_id=123" }));
  for (const value of [9007199254740993, "01", "0", "18446744073709551616", "user-name"]) {
    assert.throws(() => validateCredentialSession(identity[0], identity[1], { ...identity[2], account_id: value }));
  }
});

test("non-browser-credential and capture-only providers are not relabeled as cookie accounts", () => {
  for (const provider of ["trove.non-cookie", "trove.browser", "trove.capture-only-a", "trove.capture-only-b", "trove.external-example"]) {
    const withoutRule = { ...target("trove.alpha"), provider };
    delete withoutRule.collection; delete withoutRule.rule_ref;
    assert.throws(() => validateCredentialTarget(withoutRule, now));
  }
});
