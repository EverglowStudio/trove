import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { binding, credentialPermissions } from "./credential-fixtures.mjs";
let instance = 0;

const ALL = { origins: ["http://*/*", "https://*/*"], permissions: ["cookies", "webRequest"] };
async function popup(origin, { state = { connected: true, busy: false, last_failure: null }, click = true,
  granted = { origins: [], permissions: [] }, approve = true, exercise, queryError = false } = {}) {
  const elements = new Map(["native-status", "native-permission", "native-site", "native-collection", "native-access"].map((name) => [name, {
    disabled: true, textContent: "", listeners: new Map(), addEventListener(event, callback) { this.listeners.set(event, callback); }
  }]));
  const requests = [], originals = new Map(), events = new Map();
  let gesture = false;
  const env = { granted, queryError, requests, onContains: undefined,
    async emit(event) { await events.get(event)(); },
    async click() {
      gesture = true;
      const operation = elements.get("native-permission").listeners.get("click")();
      gesture = false;
      await operation;
    },
    view() { return { disabled: elements.get("native-permission").disabled,
      button: elements.get("native-permission").textContent, access: elements.get("native-access").textContent,
      plan: elements.get("native-collection").textContent, displayed: elements.get("native-site").textContent,
      message: elements.get("native-status").textContent }; }
  };
  const values = { document: { getElementById: (name) => elements.get(name) }, chrome: {
    runtime: { async sendMessage(value) { assert.deepEqual(value, { type: "native_status" }); return state; } },
    tabs: { async query() { return [{ id: 7, url: `${origin}/home` }]; } },
    permissions: {
      onAdded: { addListener(handler) { events.set("added", handler); } },
      onRemoved: { addListener(handler) { events.set("removed", handler); } },
      async contains(value) {
        if (env.queryError) throw new Error("synthetic-private-query-error");
        const result = value.origins.every((origin) => env.granted.origins.some((allowed) => allowed === origin
          || allowed === `${origin.split(":")[0]}://*/*`))
          && (value.permissions ?? []).every((name) => env.granted.permissions.includes(name));
        await env.onContains?.(value);
        return result;
      },
      request(value) {
        assert.equal(gesture, true, "request must run in the click stack, before any await");
        requests.push(value);
        if (approve) env.granted = structuredClone(value);
        return Promise.resolve(approve);
      }
    }
  } };
  for (const [key, value] of Object.entries(values)) { originals.set(key, Object.getOwnPropertyDescriptor(globalThis, key));
    Object.defineProperty(globalThis, key, { value, configurable: true }); }
  try {
    await import(`../native-status.js?contract=${instance++}`);
    assert.equal(requests.length, 0, "Opening/reloading must never request permissions or collect sessions");
    if (exercise) await exercise(env);
    if (click) await env.click();
    return { requests, ...env.view() };
  } finally {
    for (const [key, value] of originals) { if (value) Object.defineProperty(globalThis, key, value); else delete globalThis[key]; }
  }
}
const pendingPlan = (provider, origin) => ({ connected: true, busy: false, last_failure: "permission_required",
  permission_plan: { ...binding(provider), origin, tab_id: 7, expires_at_ms: Date.now() + 30000, permissions: credentialPermissions(provider, origin) } });
for (const [provider, origin] of [["trove.headers", "https://headers.example"], ["trove.cookie-bound", "https://bound.example"],
  ["trove.identity", "https://identity.example"], ["trove.bearer", "https://bearer.example"], ["trove.session", "https://www.session.example"]]) {
  test(`${provider} unified gesture grants HTTP/HTTPS and both existing collection APIs`, async () => {
    const result = await popup(origin, { state: pendingPlan(provider, origin) }), expected = credentialPermissions(provider, origin);
    assert.deepEqual(result.requests, [ALL]); assert.ok(result.displayed.endsWith(expected.origins.join(", ")));
    assert.match(result.message, /does not verify authentication/);
    assert.equal(result.disabled, true);
  });
}
test("the first cookie-only or generic grant includes future declared header collection without unrelated APIs", async () => {
  assert.deepEqual((await popup("https://alpha.example", { state: pendingPlan("trove.alpha", "https://alpha.example") })).requests, [ALL]);
  assert.deepEqual((await popup("https://example.invalid")).requests, [ALL]);
  const manifest = JSON.parse(await readFile(new URL("../manifest.json", import.meta.url)));
  assert.equal(manifest.version, "0.6.21");
  assert.deepEqual(manifest.optional_permissions, ALL.permissions);
  assert.deepEqual(manifest.optional_host_permissions, ALL.origins);
});
test("Beta still displays its exact collection scopes independently of the broader Chrome grant", async () => {
  const origins = ["https://www.beta.example/*", "http://www.beta.example/*", "https://beta.example/*", "http://beta.example/*"];
  const result = await popup("https://www.beta.example", { state: pendingPlan("trove.beta", "https://www.beta.example") });
  assert.deepEqual(result.requests, [ALL]);
  assert.ok(result.displayed.endsWith(origins.join(", ")));
});
test("an existing all-website grant disables repeat approval for cookie and header sites", async () => {
  for (const [provider, origin] of [["trove.alpha", "https://alpha.example"], ["trove.headers", "https://headers.example"]]) {
    const result = await popup(origin, { state: pendingPlan(provider, origin), granted: ALL });
    assert.deepEqual(result.requests, []);
    assert.equal(result.disabled, true);
    assert.equal(result.button, "Already authorized");
    assert.match(result.access, /already authorized/);
  }
});

test("request observation diagnostics use fixed text without changing permissions or account success", async () => {
  const codes = ["scope", "headers", "material", "budget", "response_scope", "response_status", "response_order", "network", "navigation", "unavailable"];
  for (const code of codes) {
    const result = await popup("https://www.session.example", { click: false, granted: ALL,
      state: { connected: true, busy: false, last_failure: `credential_observation_${code}` } });
    assert.match(result.message, /Collection diagnostic:/);
    assert.doesNotMatch(result.message, /credential_observation_|Saved|Synchronized|Authenticated/);
    assert.equal(result.button, "Already authorized");
    assert.equal(result.disabled, true);
    assert.deepEqual(result.requests, []);
  }
  const result = await popup("https://www.session.example", { click: false, granted: ALL,
    state: { connected: true, busy: false, last_failure: "synthetic-private-session-value" } });
  assert.doesNotMatch(result.message, /synthetic-private|Collection diagnostic/);
  assert.deepEqual(result.requests, []);
});

test("the popup displays bounded per-binding observation checks independently of the global failure and active tab", async () => {
  const values = [{ binding_id: "00000000-0000-7000-8000-000000000010", provider: "trove.session", tab_id: 7,
    time_ms: 1_800_000_000_000, phase: "sent", code: "credential_observation_scope",
    checks: { tab: true, frame: true, method: true, type: true, initiator: "match", store: "omitted", document_id: "invalid" } },
  { binding_id: "00000000-0000-7000-8000-000000000011", provider: "trove.identity", tab_id: 8,
    time_ms: 1_800_000_000_001, phase: "completed", code: "completed",
    checks: { document_id: "valid", document_match: "match", response_status: true, response_order: true } }];
  for (const origin of ["https://www.session.example", "chrome://extensions"]) {
    const result = await popup(origin, { click: false, granted: ALL, state: { connected: true, busy: false,
      last_failure: "cookie_required_missing", observation_diagnostics: values } });
    assert.match(result.plan, /Local observation diagnostics \(not a save result\)/);
    for (const value of values) {
      assert.ok(result.plan.includes(`${value.provider} · tab ${value.tab_id} · binding ${value.binding_id}`));
      assert.ok(result.plan.includes(`${new Date(value.time_ms).toISOString()} · ${value.phase} · ${value.code}`));
    }
    assert.match(result.plan, /document_id=invalid/);
    assert.match(result.plan, /document_id=valid/);
    assert.doesNotMatch(result.plan, /Saved|Synchronized|Authenticated/);
    assert.match(result.message, /A required session cookie was missing/);
    assert.deepEqual(result.requests, []);
    if (origin.startsWith("https:")) assert.equal(result.button, "Already authorized");
  }
});

test("the popup rejects unknown or private diagnostic fields and over-capacity projections without displaying them", async () => {
  const valid = { binding_id: "00000000-0000-7000-8000-000000000010", provider: "trove.session", tab_id: 7,
    time_ms: 1_800_000_000_000, phase: "sent", code: "credential_observation_scope", checks: { document_id: "missing" } };
  for (const values of [
    [{ ...valid, code: "private-value" }], [{ ...valid, phase: "private-value" }],
    [{ ...valid, checks: { document_id: "ABCDEF0123456789ABCDEF0123456789" } }],
    [{ ...valid, checks: { initiator: "https://private.invalid" } }], [{ ...valid, checks: { tab: "private-value" } }],
    [{ ...valid, checks: { url: "https://private.invalid/?secret=private-value" } }],
    [{ ...valid, headers: { authorization: "Bearer private-value" } }], [valid, valid],
    Array.from({ length: 17 }, (_, index) => ({ ...valid, binding_id: `00000000-0000-7000-8000-${String(index + 1).padStart(12, "0")}` }))
  ]) {
    const result = await popup("https://www.session.example", { click: false, granted: ALL,
      state: { connected: true, busy: false, last_failure: null, observation_diagnostics: values } });
    assert.equal(result.plan, "Observation diagnostics unavailable.");
    assert.doesNotMatch(JSON.stringify(result), /private-|ABCDEF0123456789/);
    assert.equal(result.button, "Already authorized");
    assert.deepEqual(result.requests, []);
  }
  const cleared = await popup("https://www.session.example", { click: false, granted: ALL,
    state: { connected: true, busy: false, last_failure: null, observation_diagnostics: [] } });
  assert.equal(cleared.plan, "");
  assert.deepEqual(cleared.requests, []);
});

test("an existing site grant is clearly authorized; only an explicit broader grant asks again", async () => {
  const state = pendingPlan("trove.alpha", "https://alpha.example"), granted = credentialPermissions("trove.alpha", "https://alpha.example");
  const result = await popup("https://alpha.example", { state, granted, click: false });
  assert.deepEqual(result.requests, []);
  assert.match(result.access, /This site's required access is already authorized/);
  assert.match(result.access, /optional all-website and sign-in grant is not complete/);
  assert.equal(result.button, "Allow all HTTP/HTTPS sites");
  assert.deepEqual((await popup("https://alpha.example", { state, granted })).requests, [ALL]);
});
test("partial grants and denial never display a completed all-website grant", async () => {
  for (const granted of [{ origins: ["https://*/*"], permissions: ALL.permissions },
    { origins: ALL.origins, permissions: ["cookies"] }]) {
    const result = await popup("https://alpha.example", { granted, approve: false });
    assert.deepEqual(result.requests, [ALL]);
    assert.equal(result.disabled, false);
    assert.match(result.message, /not allowed/);
  }
  const failed = await popup("https://alpha.example", { queryError: true });
  assert.equal(failed.disabled, true);
  assert.deepEqual(failed.requests, []);
  assert.equal(failed.access.includes("synthetic-private"), false);
});
test("permission events refresh the real popup without granting or collecting, ignoring stale lookups", async () => {
  await popup("https://alpha.example", { click: false, exercise: async (env) => {
    env.granted = ALL;
    await env.emit("added");
    assert.equal(env.view().disabled, true);
    await env.click();
    assert.deepEqual(env.requests, []);
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    env.onContains = () => gate;
    const oldLookup = env.emit("added");
    env.onContains = undefined;
    env.granted = { origins: [], permissions: [] };
    await env.emit("removed");
    assert.equal(env.view().disabled, false);
    release(); await oldLookup;
    assert.equal(env.view().disabled, false, "old granted results cannot overwrite revocation");
    assert.deepEqual(env.requests, []);
  } });
});

test("the existing popup status displays fixed failure explanations without a new collection or grant", async () => {
  for (const [code, explanation] of [
    ["cookie_required_missing", "A required session cookie was missing."],
    ["cookie_duplicate", "A session cookie that must be unique was duplicated."],
    ["cookie_name", "A sign-in cookie name was unsupported or malformed."],
    ["cookie_value", "A sign-in cookie value was unsupported or malformed."],
    ["cookie_budget", "The sign-in cookies exceeded their count or size budget."],
    ["cookie_store", "The authorized tab's cookie store was unavailable, ambiguous or changed."],
    ["cookie_scope", "A sign-in cookie was outside the authorized domain or path."],
    ["cookie_partition", "Partitioned sign-in cookies are unsupported."],
    ["cookie_read_api", "Chrome could not read the authorized tab's cookies."],
    ["cookie_store_api", "Chrome could not read the authorized tab's cookie stores."],
    ["credential_collection", "The authorized site session could not be collected."],
    ["page_script_api", "Chrome could not finish reading the authorized page."],
    ["cancelled", "The authorized request was cancelled."],
    ["expired", "The authorization expired before collection finished."]
  ]) {
    const result = await popup("https://www.gamma.example", { state: { connected: true, busy: false, last_failure: code }, click: false });
    assert.ok(result.message.endsWith(` Collection diagnostic: ${explanation}`));
    assert.deepEqual(result.requests, []);
  }
});

test("popup ignores arbitrary status strings, objects and prototype keys instead of displaying them", async () => {
  const base = await popup("https://www.gamma.example", { click: false });
  for (const last_failure of ["synthetic-private-cookie=must-not-escape", "<img src=x onerror=private>", "constructor", "__proto__", "toString",
    new Error("synthetic-private-error"), { code: "cookie_value", message: "synthetic-private-message" },
    { toString() { assert.fail("Status objects must not be stringified"); } }]) {
    const result = await popup("https://www.gamma.example", { state: { connected: true, busy: false, last_failure }, click: false });
    assert.equal(result.message, base.message);
    assert.deepEqual(result.requests, []);
  }
  for (const state of [{ connected: true, busy: true }, { connected: false, busy: false }]) {
    const original = await popup("https://www.gamma.example", { state, click: false });
    const stale = await popup("https://www.gamma.example", { state: { ...state, last_failure: "cookie_value" }, click: false });
    assert.equal(stale.message, original.message);
    assert.deepEqual(stale.requests, []);
  }
});

test("an unlisted synthetic rule uses its displayed plan in the actual popup gesture and performs no collection", async () => {
  const source = binding("trove.alpha");
  source.rule_ref.provider = "unknown.synthetic";
  source.collection.page_scopes = [{ origin: "https://login.synthetic.invalid", include_subdomains: false }];
  source.collection.collector.parameters.root = "synthetic.invalid";
  const permissions = { origins: ["https://login.synthetic.invalid/*", "http://login.synthetic.invalid/*", "https://synthetic.invalid/*", "http://synthetic.invalid/*"], permissions: ["cookies"] };
  const state = { connected: true, busy: false, last_failure: "permission_required", permission_plan: { ...source,
    origin: "https://login.synthetic.invalid", tab_id: 7, expires_at_ms: Date.now() + 30000, permissions } };
  const shown = await popup("https://login.synthetic.invalid", { state, click: false });
  assert.deepEqual(shown.requests, []);
  assert.match(shown.plan, /unknown.synthetic/);
  assert.match(shown.plan, /auth_token, ct0/);
  const granted = await popup("https://login.synthetic.invalid", { state });
  assert.deepEqual(granted.requests, [ALL]);
  assert.match(granted.message, /No collection was started or retried/);
  for (const change of [{ expires_at_ms: Date.now() - 1 }, { tab_id: 8 },
    { permissions: { ...permissions, origins: ["<all_urls>"] } }]) {
    const result = await popup("https://login.synthetic.invalid", { state: { ...state, permission_plan: { ...state.permission_plan, ...change } } });
    assert.deepEqual(result.requests, []);
    assert.equal(result.disabled, true);
  }
});
