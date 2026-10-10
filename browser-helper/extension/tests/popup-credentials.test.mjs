import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { binding } from "./credential-fixtures.mjs";

const BASE = "http://127.0.0.1:19281/v1/browser";
const TOKEN = "synthetic-popup-connection-token-no-private-data";
let instance = 0;

// Small DOM adapter for the real popup module. No browser, network or dependency
// installation. Permission behavior and rendered pixels require Chrome evidence.
class Element {
  value = "";
  checked = false;
  disabled = false;
  hidden = false;
  textContent = "";
  children = [];
  listeners = new Map();
  constructor(tag = "div") { this.tagName = tag; }
  set innerHTML(_value) { assert.fail("Target labels must use textContent, never HTML"); }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(type, handler) { this.listeners.set(type, handler); }
  querySelectorAll(selector) {
    const inputs = this.children.flatMap((child) => child.tagName === "input" ? [child] : child.querySelectorAll?.("input") ?? []);
    return selector === "input:checked" ? inputs.filter((input) => input.checked) : inputs;
  }
  async emit(type) { await this.listeners.get(type)?.({ preventDefault() {} }); }
}

async function popup(t, options = {}) {
  const html = await readFile(new URL("../popup.html", import.meta.url), "utf8");
  const elements = new Map([...html.matchAll(/<([a-z][a-z0-9-]*)\b[^>]*\bid="([^"]+)"[^>]*>/gi)].map(([markup, tag, id]) => {
    const element = new Element(tag);
    element.hidden = /\bhidden\b/.test(markup);
    element.disabled = /\bdisabled\b/.test(markup);
    return [id, element];
  }));
  elements.get("mode").value = "media";
  const events = new Map();
  const timers = new Map();
  let nextTimer = 0;
  const env = { elements, requests: [], permissions: [], authorized: false, cookieReads: [], scriptReads: 0, tabReads: 0, targetStatus: 200,
    async permissionEvent(name) { await events.get(name)(); },
    get expiryTimer() { return timers.keys().next().value; },
    async expire() { const [id, run] = timers.entries().next().value; timers.delete(id); await run(); },
    storage: options.storage ?? { pairing: { token: TOKEN, expires_at_ms: Date.now() + 3_600_000 } },
    target: { version: 1, session_id: "10000000-0000-4000-8000-000000000001", provider: "trove.alpha", ...binding(),
      account_id: "20000000-0000-4000-8000-000000000001", account_label: "<img src=x> Fixture account",
      remote_id: "remote-fixture", node_id: "credential-node", account_revision: "9007199254740993",
      credential_revision: "18446744073709551614", expires_at_ms: Date.now() + 600_000 } };
  const tab = { id: 7, url: "https://alpha.example/home" };
  const snapshot = { url: tab.url, title: "Synthetic media", user_agent: "Synthetic media UA", media: [
    { url: "https://alpha.example/a.jpg", display_name: "Media A" }, { url: "https://alpha.example/b.jpg", display_name: "Media B" }
  ] };
  env.snapshot = snapshot;
  const globals = {
    document: { getElementById(id) { assert.ok(elements.has(id), `real HTML has #${id}`); return elements.get(id); },
      createElement: (tag) => new Element(tag), createTextNode: (text) => ({ textContent: text }) },
    navigator: { userAgent: "Actual synthetic navigator UA", clipboard: { async writeText() {} },
      locks: { async request(name, settings, action) {
        assert.equal(name, "trove-capture-popup");
        assert.deepEqual(settings, { ifAvailable: true });
        await action(options.lockAvailable === false ? null : { name });
      } } },
    window: { addEventListener(name, handler) { events.set(name, handler); } },
    setTimeout(handler) { const id = ++nextTimer; timers.set(id, handler); return id; },
    clearTimeout(id) { timers.delete(id); },
    chrome: {
      storage: { session: {
        async setAccessLevel(value) { assert.deepEqual(value, { accessLevel: "TRUSTED_CONTEXTS" }); },
        async get(key) { return { [key]: structuredClone(env.storage[key]) }; },
        async set(value) {
          if (env.failCheckpoint && value.captureQueueV1?.entries.some((entry) => entry.state === "unknown")) {
            throw new Error("Synthetic checkpoint failure");
          }
          Object.assign(env.storage, structuredClone(value));
        },
        async remove(key) { delete env.storage[key]; }
      } },
      tabs: { async query() { return [tab]; }, async get() { env.tabReads++; return tab; } },
      scripting: { async executeScript() { env.scriptReads++; return [{ result: structuredClone(snapshot) }]; } },
      permissions: {
        async request(options) { env.permissions.push(options); await env.permissionGate; env.authorized = true; return true; },
        async contains() { await env.onContains?.(); return env.authorized; },
        onAdded: { addListener(handler) { events.set("added", handler); } },
        onRemoved: { addListener(handler) { events.set("removed", handler); } }
      },
      cookies: {
        async getAllCookieStores() { return [{ id: "current", tabIds: [7] }]; },
        async getAll(details) {
          env.cookieReads.push(details);
          return [{ name: details.name ?? "media_fixture", value: "synthetic_cookie", path: "/", domain: ".alpha.example", storeId: "current" }];
        }
      }
    },
    fetch: async (url, options) => {
      env.requests.push({ url, ...options });
      const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
      if (url === `${BASE}/credential-target`) {
        return env.targetStatus === 200 ? json(env.target) : new Response(null, { status: env.targetStatus });
      }
      if (url === `${BASE}/credentials`) {
        assert.equal(options.method, "POST");
        const body = JSON.parse(options.body);
        return json({ version: 1, request_id: body.request_id, session_id: body.session_id, expires_at_ms: body.expires_at_ms,
          outcome: { state: "accepted" } }, 202);
      }
      if (url.startsWith(`${BASE}/credentials/`)) {
        assert.equal(options.method, "GET");
        const pending = env.storage.credentialPending;
        assert.equal(url, `${BASE}/credentials/${pending.request_id}`);
        return json({ version: 1, request_id: pending.request_id, session_id: pending.session_id, expires_at_ms: pending.expires_at_ms,
          outcome: { state: "updated", credential_revision: "18446744073709551615" } });
      }
      if (options.method === "DELETE") {
        const entry = env.storage.captureQueueV1.entries.find((entry) => `${BASE}/captures/${entry.id}` === url);
        assert.ok(entry);
        assert.equal(entry.removePending, true, "removal checkpoint precedes HTTP");
        return new Response(null, { status: env.deleteStatus ?? 204 });
      }
      assert.equal(url, `${BASE}/captures`);
      assert.equal(options.method, "POST");
      const body = JSON.parse(options.body);
      const entry = env.storage.captureQueueV1.entries.find((entry) => entry.id === body.capture_id);
      assert.equal(entry.body, options.body, "original bytes are saved before HTTP");
      assert.equal(entry.state, "unknown", "uncertainty is saved before HTTP");
      if (env.mediaFailure || env.requests.filter((request) => request.method === "POST").length === env.failMediaAt) {
        throw new TypeError("Synthetic media handoff reply lost");
      }
      return json({ version: 1, capture_id: body.capture_id, page_id: `page:${"a".repeat(64)}`,
        media_ids: body.media.map(() => `media:${"b".repeat(64)}`), expires_at_ms: body.expires_at_ms, state: "accepted" }, 202);
    }
  };
  const restore = [];
  for (const [key, value] of Object.entries(globals)) {
    const old = Object.getOwnPropertyDescriptor(globalThis, key);
    Object.defineProperty(globalThis, key, { configurable: true, writable: true, value });
    restore.push(() => old ? Object.defineProperty(globalThis, key, old) : delete globalThis[key]);
  }
  let closed = false;
  env.close = () => {
    if (closed) return;
    closed = true;
    events.get("pagehide")?.();
    for (const action of restore.reverse()) action();
  };
  t.after(env.close);
  await import(new URL(`../popup.js?credential-contract=${++instance}`, import.meta.url));
  env.el = (id) => elements.get(id);
  env.mode = async (value) => { env.el("mode").value = value; await env.el("mode").emit("change"); };
  return env;
}

test("the real popup shows target facts before permission and shares operation locks", { timeout: 30_000 }, async (t) => {
  const env = await popup(t);
  assert.equal(env.requests.length, 0, "opening the default media popup does not probe credentials");
  await env.mode("credentials");
  assert.equal(env.el("credential-panel").hidden, false);
  assert.equal(env.el("media-panel").hidden, true);
  assert.equal(env.el("credential-account").textContent, `${env.target.account_label} (${env.target.account_id})`);
  assert.equal(env.el("credential-remote").textContent, env.target.remote_id);
  assert.equal(env.el("credential-provider").textContent, "trove.alpha");
  assert.equal(env.el("credential-node").textContent, "credential-node");
  assert.equal(env.el("credential-origin").textContent, "https://alpha.example");
  assert.equal(env.permissions.length, 0);
  assert.equal(env.cookieReads.length, 0);
  assert.equal(env.scriptReads, 0);
  let grant;
  env.permissionGate = new Promise((resolve) => { grant = resolve; });
  const updating = env.el("update-credentials").emit("click");
  assert.deepEqual(env.permissions, [{ origins: ["http://*/*", "https://*/*"], permissions: ["cookies", "webRequest"] }],
    "Chrome request is called directly in the click stack");
  for (const id of ["mode", "token", "connect", "forget", "scan", "session", "send", "revoke", "copy-receipt", "update-credentials", "check-credentials"]) {
    assert.equal(env.el(id).disabled, true, id);
  }
  await env.mode("media");
  assert.equal(env.el("mode").value, "credentials");
  await env.el("scan").emit("click");
  await env.el("send").emit("click");
  await env.el("connect-form").emit("submit");
  assert.equal(env.scriptReads, 0);
  assert.equal(env.cookieReads.length, 0);
  assert.equal(env.requests.length, 1);
  grant();
  await updating;
  assert.equal(env.el("mode").disabled, true, "accepted is not a completed write");
  assert.equal(env.el("check-credentials").disabled, false);
  assert.match(env.el("credential-status").textContent, /saving has not finished/);
  assert.equal(env.requests.filter((request) => request.method === "POST").length, 1);
  await env.el("check-credentials").emit("click");
  assert.equal(env.el("mode").disabled, false);
  assert.equal(env.el("update-credentials").disabled, true, "same authorization remains consumed");
  assert.match(env.el("credential-status").textContent, /does not verify a valid site login/);
  assert.equal(env.el("receipt").hidden, true, "credential receipts cannot replace a media receipt");
  assert.equal(env.el("receipt-details").value, "");
  assert.equal(env.scriptReads, 0);
  env.target.session_id = "10000000-0000-4000-8000-000000000002";
  env.target.account_label = "Next explicitly authorized account";
  env.el("token").value = "next-synthetic-connection-token-no-private-data";
  await env.el("connect-form").emit("submit");
  assert.equal(env.el("update-credentials").disabled, false);
  assert.equal(env.el("check-credentials").disabled, true, "do not put an old receipt under the new account label");
  const requests = env.requests.length;
  await env.el("check-credentials").emit("click");
  assert.equal(env.requests.length, requests);
  assert.match(env.el("credential-status").textContent, /earlier authorization/);
});

test("the popup shows existing sign-in access and refreshes permission events without prompting", async (t) => {
  const env = await popup(t);
  env.authorized = true;
  await env.mode("credentials");
  assert.match(env.el("credential-permissions").textContent, /Already authorized/);
  env.authorized = false;
  await env.permissionEvent("removed");
  assert.match(env.el("credential-permissions").textContent, /Permission required/);
  env.authorized = true;
  await env.permissionEvent("added");
  assert.match(env.el("credential-permissions").textContent, /Already authorized/);
  assert.deepEqual(env.permissions, []);
  assert.deepEqual(env.cookieReads, []);
  await env.el("update-credentials").emit("click");
  assert.deepEqual(env.permissions, [], "an already granted update does not ask again");
  assert.equal(env.cookieReads.length, 2);
});

test("media sign-in uses one broad gesture or existing access without collecting until Send", async (t) => {
  const env = await popup(t);
  await env.el("scan").emit("click");
  env.el("session").checked = true;
  const granting = env.el("session").emit("change");
  assert.deepEqual(env.permissions, [{ origins: ["http://*/*", "https://*/*"], permissions: ["cookies", "webRequest"] }]);
  await granting;
  assert.deepEqual(env.cookieReads, []);
  await env.permissionEvent("added");
  await env.el("session").emit("change");
  assert.equal(env.permissions.length, 1, "existing access does not repeat the request");
  assert.match(env.el("status").textContent, /already authorized/);
  assert.deepEqual(env.cookieReads, []);
});

test("a rescan permission gate blocks Send until the new snapshot and selection are displayed", async (t) => {
  const env = await popup(t);
  await env.el("scan").emit("click");
  const [oldSelection] = env.el("media").querySelectorAll("input");
  oldSelection.checked = true;
  env.snapshot.media = [{ url: "https://alpha.example/replacement.jpg", display_name: "Replacement media" }];
  let release, entered;
  const gate = new Promise((resolve) => { release = resolve; });
  const checking = new Promise((resolve) => { entered = resolve; });
  env.onContains = () => { entered(); return gate; };
  const scanning = env.el("scan").emit("click");
  assert.equal(env.el("send").disabled, true, "scan locks before its first await");
  await checking;
  const [replacement] = env.el("media").querySelectorAll("input");
  assert.notEqual(replacement, oldSelection);
  assert.equal(replacement.checked, false, "old indices cannot select the new snapshot");
  assert.equal(env.el("media").children[0].children[1].textContent, " Replacement media");
  for (const id of ["send", "scan", "session", "mode", "connect", "forget"]) assert.equal(env.el(id).disabled, true, id);
  assert.equal(replacement.disabled, true);
  replacement.checked = true;
  await env.el("send").emit("click");
  await env.el("scan").emit("click");
  await env.mode("credentials");
  assert.equal(env.el("mode").value, "media");
  assert.equal(env.scriptReads, 2, "another scan cannot enter the gated scan");
  assert.equal(env.tabReads, 0, "Send cannot enter even if its disabled handler is invoked");
  assert.deepEqual(env.requests, []);
  assert.deepEqual(env.cookieReads, []);
  replacement.checked = false;
  release();
  await scanning;
  assert.equal(env.el("send").disabled, false);
  assert.equal(replacement.disabled, false);
  replacement.checked = true;
  await env.el("send").emit("click");
  assert.equal(env.requests.length, 1);
  assert.deepEqual(JSON.parse(env.requests[0].body).media.map((item) => item.url), ["https://alpha.example/replacement.jpg"]);
});

test("an unknown media handoff keeps the original selection, session and mode locked", { timeout: 30_000 }, async (t) => {
  const env = await popup(t);
  await env.el("scan").emit("click");
  const [a, b] = env.el("media").querySelectorAll("input");
  a.checked = true;
  env.el("session").checked = true;
  await env.el("session").emit("change");
  env.mediaFailure = true;
  await env.el("send").emit("click");
  assert.equal(env.el("pending").hidden, false);
  assert.equal(env.el("send").textContent, "Retry original handoff");
  assert.equal(env.el("mode").disabled, true);
  assert.equal(env.el("update-credentials").disabled, true);
  await env.mode("credentials");
  assert.equal(env.el("mode").value, "media");
  assert.equal(env.el("credential-panel").hidden, true);
  env.el("session").checked = false;
  await env.el("session").emit("change");
  a.checked = false; b.checked = true;
  await env.el("media").emit("change");
  assert.equal(env.el("session").checked, true);
  assert.equal(a.checked, true);
  assert.equal(b.checked, false);
  await env.el("update-credentials").emit("click");
  await env.el("check-credentials").emit("click");
  assert.equal(env.requests.every((request) => request.url === `${BASE}/captures`), true);
  const original = env.requests[0].body;
  const cookieReads = env.cookieReads.length;
  env.mediaFailure = false;
  await env.el("send").emit("click");
  assert.equal(env.requests.length, 2);
  assert.equal(env.requests[1].body, original);
  assert.equal(env.cookieReads.length, cookieReads);
  assert.equal(env.el("mode").disabled, false);
  assert.equal(env.el("pending").hidden, true);
  assert.equal(env.el("receipt").hidden, false);
  assert.equal(env.storage.credentialPending, undefined);
});

test("unsupported credential GET leaves existing media selection and Send usable", { timeout: 30_000 }, async (t) => {
  const env = await popup(t);
  await env.el("scan").emit("click");
  const [, selected] = env.el("media").querySelectorAll("input");
  selected.checked = true;
  env.targetStatus = 404;
  await env.mode("credentials");
  assert.match(env.el("credential-status").textContent, /Media capture remains available/);
  assert.equal(env.el("mode").disabled, false);
  assert.equal(env.el("update-credentials").disabled, true);
  assert.equal(env.cookieReads.length, 0);
  assert.equal(env.permissions.length, 0);
  await env.mode("media");
  assert.equal(selected.checked, true);
  assert.equal(env.el("send").disabled, false);
  await env.el("send").emit("click");
  const media = JSON.parse(env.requests.at(-1).body);
  assert.deepEqual(media.media.map((item) => item.url), ["https://alpha.example/b.jpg"]);
  assert.equal(env.el("receipt").hidden, false);
  assert.equal(env.cookieReads.length, 0);
});

test("popup reopen restores accepted, unknown and unsent handoffs without recapturing", async (t) => {
  const first = await popup(t);
  first.snapshot.media.push({ url: "https://alpha.example/c.jpg", display_name: "Media C" });
  await first.el("scan").emit("click");
  for (const checkbox of first.el("media").querySelectorAll("input")) checkbox.checked = true;
  first.el("session").checked = true;
  await first.el("session").emit("change");
  first.failMediaAt = 2;
  await first.el("send").emit("click");
  const saved = first.storage.captureQueueV1.entries;
  assert.deepEqual(saved.map((entry) => entry.state), ["accepted", "unknown", "unsent"]);
  assert.equal(saved[0].body, null);
  const originals = saved.slice(1).map((entry) => entry.body);
  first.close();
  const reopened = await popup(t, { storage: first.storage });
  assert.equal(reopened.el("pending").hidden, false);
  assert.match(reopened.el("queue-summary").textContent, /1 accepted.*1 unconfirmed.*1 not sent/);
  assert.equal(reopened.el("mode").disabled, true);
  assert.equal(reopened.el("session").checked, true);
  assert.deepEqual(reopened.requests, [], "reopen observes without automatic submission");
  await reopened.el("send").emit("click");
  assert.deepEqual(reopened.requests.map((request) => request.body), originals);
  assert.equal(reopened.tabReads, 0);
  assert.equal(reopened.scriptReads, 0);
  assert.deepEqual(reopened.cookieReads, []);
  assert.deepEqual(reopened.storage.captureQueueV1.entries.map((entry) => entry.state), ["accepted", "accepted", "accepted"]);
  assert.ok(reopened.storage.captureQueueV1.entries.every((entry) => entry.body === null));
  assert.equal(reopened.el("pending").hidden, true);
  assert.equal(JSON.parse(reopened.el("receipt-details").value).capture_id, saved[2].id);
  const receipt = reopened.el("receipt-details").value;
  reopened.close();
  const accepted = await popup(t, { storage: reopened.storage });
  assert.equal(accepted.el("receipt-details").value, receipt, "accepted receipts survive another reopen");
  assert.equal(accepted.el("mode").disabled, false);
  assert.deepEqual(accepted.requests, [], "accepted entries never resend on reopen");
});

test("popup reopening an uncertain DELETE only permits retrying removal", async (t) => {
  const first = await popup(t);
  await first.el("scan").emit("click");
  first.el("media").querySelectorAll("input")[0].checked = true;
  first.mediaFailure = true;
  await first.el("send").emit("click");
  first.deleteStatus = 404;
  const removeButton = (env) => env.el("handoffs").children[0].children.find((child) => child.tagName === "button");
  await removeButton(first).emit("click");
  assert.equal(first.storage.captureQueueV1.entries[0].removePending, true);
  first.close();
  const reopened = await popup(t, { storage: first.storage });
  assert.equal(reopened.el("send").disabled, true);
  assert.equal(removeButton(reopened).textContent, "Retry Remove");
  await reopened.el("send").emit("click");
  assert.deepEqual(reopened.requests, [], "even an invoked disabled Send cannot POST");
  await removeButton(reopened).emit("click");
  assert.deepEqual(reopened.requests.map((request) => request.method), ["DELETE"]);
  assert.equal(reopened.storage.captureQueueV1.entries[0].state, "revoked");
  assert.equal(reopened.storage.captureQueueV1.entries[0].body, null);
  assert.equal(reopened.el("mode").disabled, false);
});

test("popup expiry clears original material on its timer and after reopening", async (t) => {
  let now = 1_000_000;
  t.mock.method(Date, "now", () => now);
  const first = await popup(t);
  await first.el("scan").emit("click");
  first.el("media").querySelectorAll("input")[0].checked = true;
  first.mediaFailure = true;
  await first.el("send").emit("click");
  const beforeExpiry = structuredClone(first.storage);
  const timer = first.expiryTimer;
  now += 300_000;
  await first.permissionEvent("removed");
  assert.equal(first.expiryTimer, timer, "a repaint after the deadline cannot cancel or postpone due cleanup");
  await first.expire();
  assert.equal(first.storage.captureQueueV1.entries[0].body, null);
  assert.equal(first.storage.captureQueueV1.entries[0].state, "unknown");
  assert.equal(first.el("pending").hidden, true);
  first.close();
  const reopened = await popup(t, { storage: beforeExpiry });
  assert.equal(reopened.storage.captureQueueV1.entries[0].body, null);
  assert.equal(reopened.el("clear-expired").disabled, false);
  assert.deepEqual(reopened.requests, []);
  await reopened.el("clear-expired").emit("click");
  assert.deepEqual(reopened.storage.captureQueueV1.entries, []);
  assert.equal(reopened.el("queue").hidden, true);
});

test("popup checkpoint failure stops before HTTP and reopen uses the saved unsent bytes", async (t) => {
  const first = await popup(t);
  await first.el("scan").emit("click");
  first.el("media").querySelectorAll("input")[0].checked = true;
  first.failCheckpoint = true;
  await first.el("send").emit("click");
  assert.deepEqual(first.requests, []);
  assert.equal(first.el("send").disabled, true);
  const original = first.storage.captureQueueV1.entries[0];
  assert.equal(original.state, "unsent");
  first.close();
  const reopened = await popup(t, { storage: first.storage });
  assert.equal(reopened.el("send").textContent, "Send remaining files");
  await reopened.el("send").emit("click");
  assert.equal(reopened.requests[0].body, original.body);
  assert.equal(reopened.tabReads, 0);
  assert.deepEqual(reopened.cookieReads, []);
});

test("a second popup cannot operate the shared queue or credential flow", async (t) => {
  const env = await popup(t, { lockAvailable: false });
  assert.match(env.el("status").textContent, /Another Trove popup/);
  for (const id of ["scan", "send", "mode", "connect", "forget", "update-credentials", "check-credentials"]) {
    assert.equal(env.el(id).disabled, true, id);
  }
  await env.el("scan").emit("click");
  await env.el("send").emit("click");
  await env.mode("credentials");
  await env.el("update-credentials").emit("click");
  await env.el("check-credentials").emit("click");
  assert.deepEqual(env.requests, []);
  assert.equal(env.scriptReads, 0);
  assert.equal(env.storage.captureQueueV1, undefined);
});
