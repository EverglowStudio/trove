import assert from "node:assert/strict";
import test from "node:test";

function event() {
  const listeners = [];
  return { addListener(value) { listeners.push(value); }, emit(...args) { for (const listener of listeners) listener(...args); } };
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
    storage: { local: {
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
    await import(`../background.js?fixture=${crypto.randomUUID()}`);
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
    assert.deepEqual(state, { connected: true, busy: true });
    first.onDisconnect.emit();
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
    assert.deepEqual(state, { connected: false, busy: false });
    api.alarms.onAlarm.emit({ name: "trove-native-reconnect" });
    await localReconnectHello.promise;
    assert.equal(ports.length, 3);
    assert.deepEqual(ports[2].frames, first.frames);
  } finally { globalThis.chrome = old; }
});
