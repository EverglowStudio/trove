import { uuidv7 } from "../uuidv7.js";
import assert from "node:assert/strict";
import test from "node:test";
import { sessionArea } from "./background-fixture.mjs";
import { binding } from "./credential-fixtures.mjs";
import { statusFrame, statusId } from "./account-status-fixtures.mjs";

function event() {
  const listeners = [];
  return { addListener(value) { listeners.push(value); }, removeListener(value) { const index = listeners.indexOf(value); if (index >= 0) listeners.splice(index, 1); },
    emit(...args) { for (const listener of [...listeners]) listener(...args); } };
}
function deferred() { let resolve; const promise = new Promise((yes) => { resolve = yes; }); return { promise, resolve }; }

test("the actual worker automatically connects, owns disconnect drain, and reconnects without replay", { timeout: 5_000 }, async () => {
  const old = globalThis.chrome;
  const stored = {};
  const ports = [];
  const hello = deferred();
  const permission = deferred();
  const permissionStarted = deferred();
  const reconnect = deferred();
  const reconnectHello = deferred();
  const localTeardown = deferred();
  const localReconnectHello = deferred();
  let reconnects = 0;
  let storageTrusted = false;
  let scans = 0;
  const api = {
    storage: { session: sessionArea(), local: {
      async setAccessLevel(value) { assert.equal(value.accessLevel, "TRUSTED_CONTEXTS"); storageTrusted = true; },
      async get(key) { assert.equal(key, "nativeBrowserId"); return { ...stored }; },
      async set(value) { assert.deepEqual(Object.keys(value), ["nativeBrowserId"]); Object.assign(stored, value); }
    } },
    runtime: { id: "a".repeat(32), onInstalled: event(), onStartup: event(), onMessage: event(),
      connectNative(name) {
        assert.equal(name, "com.everglow.trove.browser");
        const port = { onMessage: event(), onDisconnect: event(), frames: [], disconnects: 0,
          postMessage(frame) {
            this.frames.push(frame);
            if (frame.type === "hello") (ports.length === 1 ? hello : ports.length === 2 ? reconnectHello : localReconnectHello).resolve();
          }, disconnect() { this.disconnects++; }
        };
        ports.push(port);
        return port;
      }
    },
    alarms: { onAlarm: event(), async clear() {}, async create(name, value) {
      assert.equal(name, "trove-native-reconnect");
      assert.deepEqual(value, { delayInMinutes: 0.5 });
      (++reconnects === 1 ? reconnect : localTeardown).resolve();
    } },
    permissions: { contains() { permissionStarted.resolve(); return permission.promise; } },
    scripting: { async executeScript() { scans++; return []; } }
  };
  globalThis.chrome = api;
  try {
    await import(`../background.js?fixture=${uuidv7()}`);
    await hello.promise;
    assert.equal(storageTrusted, true);
    assert.equal(ports.length, 1);
    const first = ports[0];
    assert.deepEqual(first.frames, [{ version: 1, type: "hello", browser_id: stored.nativeBrowserId }]);
    api.runtime.onInstalled.emit();
    api.runtime.onStartup.emit();
    assert.equal(ports.length, 1);
    first.onMessage.emit({ version: 1, type: "capture", request_id: "00000000-0000-4000-8000-000000000001",
      page_url: "http://127.0.0.1:19282/page", expires_at_ms: Date.now() + 10_000, tab_id: 7, include_session: false });
    await permissionStarted.promise;
    let state;
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { state = value; });
    assert.deepEqual(state, { connected: true, busy: true, last_failure: null, permission_plan: null, observation_diagnostics: [],
      credential_status: { availability: "unavailable", frame: null } });
    const status = { ...statusFrame(), browser_id: stored.nativeBrowserId };
    first.onMessage.emit(status);
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { state = value; });
    assert.equal(state.busy, true, "status delivery does not release or occupy the operation slot");
    assert.deepEqual(state.credential_status, { availability: "live", frame: status });
    assert.deepEqual(first.frames, [{ version: 1, type: "hello", browser_id: stored.nativeBrowserId }], "status frames have no reply");
    first.onDisconnect.emit();
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { state = value; });
    assert.equal(state.connected, false);
    assert.deepEqual(state.credential_status, { availability: "disconnected", frame: null }, "clear status before Chrome API drain");
    api.alarms.onAlarm.emit({ name: "trove-native-reconnect" });
    await Promise.resolve();
    assert.equal(ports.length, 1);
    assert.equal(scans, 0);
    permission.resolve(true);
    await reconnect.promise;
    assert.deepEqual(first.frames, [{ version: 1, type: "hello", browser_id: stored.nativeBrowserId }]);
    assert.equal(scans, 0);
    api.alarms.onAlarm.emit({ name: "trove-native-reconnect" });
    await reconnectHello.promise;
    assert.equal(ports.length, 2);
    assert.deepEqual(ports[1].frames, first.frames);
    assert.deepEqual(Object.keys(stored), ["nativeBrowserId"]);
    let externalAnswered = false;
    api.runtime.onMessage.emit({ type: "native_status" }, { id: "different-extension" }, () => { externalAnswered = true; });
    assert.equal(externalAnswered, false);
    // Local Port.disconnect() has no local onDisconnect event. Protocol failure
    // must run teardown itself, then a new connection still sends only hello.
    ports[1].onMessage.emit({ type: "invalid-frame" });
    await localTeardown.promise;
    assert.equal(ports[1].disconnects, 1);
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { state = value; });
    assert.deepEqual(state, { connected: false, busy: false, last_failure: null, permission_plan: null, observation_diagnostics: [],
      credential_status: { availability: "disconnected", frame: null } });
    api.alarms.onAlarm.emit({ name: "trove-native-reconnect" });
    await localReconnectHello.promise;
    assert.equal(ports.length, 3);
    assert.deepEqual(ports[2].frames, first.frames);
    assert.deepEqual(await api.storage.session.get(), {});
  } finally { globalThis.chrome = old; }
});

test("actual worker exposes only current valid Rust status and clears closed, expired or foreign-profile projections", async () => {
  const old = globalThis.chrome, hello = deferred(), ended = deferred();
  const frames = [], writes = [];
  const port = { onMessage: event(), onDisconnect: event(), postMessage(frame) { frames.push(frame); hello.resolve(); },
    disconnect() { assert.fail("Display validation must not terminate a collection port"); } };
  const api = { runtime: { id: "a".repeat(32), onInstalled: event(), onStartup: event(), onMessage: event(), connectNative() { return port; } },
    storage: { session: sessionArea(), local: { async setAccessLevel() {}, async get() { return { nativeBrowserId: statusId(1) }; }, async set(value) { writes.push(value); } } },
    alarms: { onAlarm: event(), async create() { ended.resolve(); } } };
  const view = () => {
    let result;
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { result = value; });
    return result;
  };
  globalThis.chrome = api;
  try {
    await import(`../background.js?status-fixture=${uuidv7()}`);
    await hello.promise;
    const frame = statusFrame();
    port.onMessage.emit(frame);
    assert.deepEqual(view().credential_status, { availability: "live", frame });
    port.onMessage.emit({ ...frame, sequence: 2, materials: "synthetic-secret-must-not-display" });
    assert.deepEqual(view().credential_status, { availability: "invalid", frame: null });
    assert.equal(JSON.stringify(view()).includes("synthetic-secret"), false);
    port.onMessage.emit({ ...frame, sequence: 2 });
    port.onMessage.emit({ ...frame, sequence: 3, host_state: "closed", bindings: [] });
    assert.deepEqual(view().credential_status.frame.bindings, []);
    assert.equal(view().credential_status.availability, "closed");
    assert.equal(view().connected, true, "native connectivity cannot imply host availability");
    port.onMessage.emit({ ...frame, host_instance_id: statusId(8) });
    assert.equal(view().credential_status.availability, "live");
    port.onMessage.emit({ ...statusFrame(Date.now() - 31_000), host_instance_id: statusId(8), sequence: 2 });
    assert.deepEqual(view().credential_status, { availability: "stale", frame: null });
    port.onMessage.emit({ ...statusFrame(), browser_id: statusId(9) });
    assert.deepEqual(view().credential_status, { availability: "invalid", frame: null });
    assert.deepEqual(frames, [{ version: 1, type: "hello", browser_id: statusId(1) }]);
    assert.deepEqual(writes, []);
    port.onDisconnect.emit(); await ended.promise;
    assert.deepEqual(view().credential_status, { availability: "disconnected", frame: null });
    assert.deepEqual(await api.storage.session.get(), {});
  } finally { globalThis.chrome = old; }
});

test("the existing native_status reads a completed category without collecting or retaining any material", { timeout: 5_000 }, async () => {
  const old = globalThis.chrome;
  const oldNavigator = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  const hello = deferred(), result = deferred(), disconnected = deferred();
  const frames = [], writes = [], calls = [];
  const tab = { id: 7, url: "https://www.gamma.example/home" };
  const id = "00000000-0000-4000-8000-000000000001";
  const port = { onMessage: event(), onDisconnect: event(),
    postMessage(frame) { frames.push(frame); (frame.type === "hello" ? hello : result).resolve(); },
    disconnect() { assert.fail("Status must not disconnect the port"); } };
  const api = {
    storage: { session: sessionArea(), local: { async setAccessLevel() {}, async get() { return { nativeBrowserId: id }; },
      async set(value) { writes.push(value); } } },
    runtime: { id: "a".repeat(32), onInstalled: event(), onStartup: event(), onMessage: event(),
      connectNative() { return port; } },
    alarms: { onAlarm: event(), async create() { disconnected.resolve(); } },
    tabs: { async get() { calls.push("tab"); return { ...tab }; } },
    permissions: { async contains() { calls.push("permission"); return true; } },
    cookies: {
      async getAllCookieStores() { calls.push("stores"); return [{ id: "synthetic-store", tabIds: [7] }]; },
      async getAll() { calls.push("cookies"); return [{ name: "aux", value: "synthetic-private-cookie",
        domain: ".gamma.example", path: "/", storeId: "synthetic-store" }]; }
    },
    scripting: { executeScript() { assert.fail("Status must not inspect a page"); } }
  };
  const status = () => {
    let state;
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { state = value; });
    return state;
  };
  globalThis.chrome = api;
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: { userAgent: "Synthetic status contract" } });
  try {
    await import(`../background.js?fixture=${uuidv7()}`);
    await hello.promise;
    assert.deepEqual(status(), { connected: true, busy: false, last_failure: null, permission_plan: null, observation_diagnostics: [],
      credential_status: { availability: "unavailable", frame: null } });
    assert.deepEqual(calls, []);
    const expires = Date.now() + 60_000;
    port.onMessage.emit({ version: 1, type: "credentials", request_id: id, page_url: tab.url, tab_id: tab.id,
      expires_at_ms: expires, target: { version: 1, session_id: id, provider: "trove.gamma", ...binding("trove.gamma"), account_id: id,
        account_label: "Synthetic private label", remote_id: "synthetic-private-remote", node_id: "synthetic-private-node",
        account_revision: "1", credential_revision: "0", expires_at_ms: expires } });
    await result.promise;
    assert.deepEqual(frames, [{ version: 1, type: "hello", browser_id: id },
      { version: 1, type: "result", request_id: id, result: { type: "error", code: "capture_failed" } }]);
    const completedCalls = [...calls];
    assert.deepEqual(status(), { connected: true, busy: false, last_failure: "cookie_required_missing", permission_plan: null, observation_diagnostics: [],
      credential_status: { availability: "unavailable", frame: null } });
    assert.deepEqual(status(), { connected: true, busy: false, last_failure: "cookie_required_missing", permission_plan: null, observation_diagnostics: [],
      credential_status: { availability: "unavailable", frame: null } });
    assert.deepEqual(calls, completedCalls);
    assert.deepEqual(writes, []);
    for (const [message, sender] of [[{ type: "native_status" }, { id: "other-extension" }],
      [{ type: "native_status", extra: true }, { id: api.runtime.id }],
      [{ type: "native_diagnostic" }, { id: api.runtime.id }]]) {
      let answered = false;
      api.runtime.onMessage.emit(message, sender, () => { answered = true; });
      assert.equal(answered, false);
    }
    port.onDisconnect.emit();
    await disconnected.promise;
    assert.deepEqual(status(), { connected: false, busy: false, last_failure: null, permission_plan: null, observation_diagnostics: [],
      credential_status: { availability: "disconnected", frame: null } });
    assert.deepEqual(calls, completedCalls);
    assert.deepEqual(await api.storage.session.get(), {});
  } finally {
    globalThis.chrome = old;
    if (oldNavigator) Object.defineProperty(globalThis, "navigator", oldNavigator);
    else delete globalThis.navigator;
  }
});

test("native_status exposes each admitted binding's public checks without new Chrome operations, native frames or persistence", { timeout: 5_000 }, async () => {
  const old = globalThis.chrome, oldNavigator = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  const hello = deferred(), watching = deferred(), ended = deferred(), calls = [], frames = [], writes = [];
  const bindings = [0, 1].map((index) => ({ ...binding("trove.session"), binding_id: statusId(10 + index),
    account_id: statusId(20 + index), tab_id: 7 + index, page_url: "https://www.session.example/home" }));
  const port = { onMessage: event(), onDisconnect: event(), postMessage(frame) {
    frames.push(frame); if (frame.type === "hello") hello.resolve(); if (frame.result?.type === "watching") watching.resolve();
  }, disconnect() { assert.fail("A diagnostic cannot disconnect the native port"); } };
  const api = {
    storage: { session: sessionArea(), local: { async setAccessLevel() {}, async get() { return { nativeBrowserId: statusId(1) }; }, async set(value) { writes.push(value); } } },
    runtime: { id: "a".repeat(32), onInstalled: event(), onStartup: event(), onMessage: event(), connectNative() { return port; } },
    alarms: { onAlarm: event(), async create() { ended.resolve(); } },
    tabs: { onUpdated: event(), onRemoved: event(), onReplaced: event(), async get(id) {
      calls.push("tab"); return { id, url: bindings.find((b) => b.tab_id === id).page_url };
    } },
    permissions: { onAdded: event(), onRemoved: event(), async contains() { calls.push("permission"); return true; } },
    cookies: { onChanged: event(), async getAllCookieStores() { calls.push("store"); return [{ id: "private-store", tabIds: [7, 8] }]; },
      getAll() { assert.fail("The retained header watch does not read cookies"); } },
    webRequest: { onBeforeSendHeaders: event(), onHeadersReceived: event(), onCompleted: event(), onErrorOccurred: event() },
    scripting: { executeScript() { assert.fail("Status cannot probe the current document"); } }
  };
  const status = () => { let result;
    api.runtime.onMessage.emit({ type: "native_status" }, { id: api.runtime.id }, (value) => { result = value; }); return result;
  };
  globalThis.chrome = api;
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: { userAgent: "Synthetic status contract" } });
  try {
    await import(`../background.js?diagnostic-fixture=${uuidv7()}`);
    await hello.promise;
    assert.deepEqual(status().observation_diagnostics, []);
    port.onMessage.emit({ version: 1, type: "watch_credentials", request_id: statusId(2), bindings, expires_at_ms: Date.now() + 60000 });
    await watching.promise;
    assert.deepEqual(status().observation_diagnostics.map((value) => [value.binding_id, value.provider, value.tab_id, value.code]),
      bindings.map((b) => [b.binding_id, b.rule_ref.provider, b.tab_id, "observing"]));
    const request = { tabId: 7, frameId: 0, type: "xmlhttprequest", method: "GET", requestId: "private-request",
      initiator: "https://www.session.example", documentId: "ABCDEF0123456789ABCDEF0123456789", documentLifecycle: "active",
      url: "https://www.session.example/api/user/info?secret=0123456789abcdef",
      requestHeaders: [{ name: "authorization", value: "Bearer private-session" }] };
    api.webRequest.onBeforeSendHeaders.emit({ ...request, tabId: 8, documentId: undefined });
    const second = status().observation_diagnostics[1];
    assert.equal(second.code, "credential_observation_scope");
    assert.equal(second.checks.document_id, "missing");
    api.webRequest.onBeforeSendHeaders.emit(request);
    const { requestHeaders: _headers, initiator: _initiator, ...response } = request;
    api.webRequest.onHeadersReceived.emit({ ...response, statusCode: 200, responseHeaders: [] });
    api.webRequest.onCompleted.emit({ ...response, statusCode: 200 });
    const state = status();
    assert.equal(state.observation_diagnostics[0].code, "completed");
    assert.equal(state.observation_diagnostics[0].checks.document_id, "valid");
    assert.equal(state.observation_diagnostics[0].checks.initiator, "missing");
    assert.deepEqual(state.observation_diagnostics[1], second);
    assert.equal(state.last_failure, null, "The global category can clear while another binding's record remains");
    assert.deepEqual(state.credential_status, { availability: "unavailable", frame: null }, "Observation cannot claim a Rust save result");
    assert.doesNotMatch(JSON.stringify(state), /private-|0123456789abcdef|ABCDEF0123456789|https:\/\//);
    const before = { calls: [...calls], frames: structuredClone(frames) };
    assert.deepEqual(status(), state);
    assert.deepEqual(calls, before.calls);
    assert.deepEqual(frames, before.frames);
    assert.deepEqual(writes, []);
    assert.equal(frames.some((frame) => Object.hasOwn(frame, "observation_diagnostics")), false, "Native wire shape is unchanged");
    port.onDisconnect.emit(); await ended.promise;
    assert.deepEqual(status().observation_diagnostics, []);
    assert.deepEqual(await api.storage.session.get(), {});
  } finally {
    port.onDisconnect.emit(); await ended.promise;
    globalThis.chrome = old;
    if (oldNavigator) Object.defineProperty(globalThis, "navigator", oldNavigator); else delete globalThis.navigator;
  }
});
