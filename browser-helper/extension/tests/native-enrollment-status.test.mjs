import assert from "node:assert/strict";
import test from "node:test";

test("permission success waits for automatic Trove binding without introducing a manual collection action", async () => {
  const elements = new Map(["native-status", "native-permission", "native-site", "native-collection", "native-access"].map((name) => [name, {
    disabled: true, textContent: "", listeners: new Map(), addEventListener(event, fn) { this.listeners.set(event, fn); }
  }]));
  let granted = false, gesture = false;
  const calls = [];
  const originals = new Map();
  const values = {
    document: { getElementById(name) { return elements.get(name); } },
    chrome: {
      runtime: { async sendMessage(message) {
        assert.deepEqual(message, { type: "native_status" });
        calls.push("status");
        return { connected: true, busy: false, last_failure: null };
      } },
      tabs: { async query(query) {
        assert.deepEqual(query, { active: true, currentWindow: true });
        return [{ id: 7, url: "https://synthetic.test/" }];
      } },
      permissions: {
        onAdded: { addListener() {} }, onRemoved: { addListener() {} },
        async contains() { return granted; },
        request(request) {
          assert.equal(gesture, true);
          assert.deepEqual(request, { origins: ["http://*/*", "https://*/*"], permissions: ["cookies", "webRequest"] });
          calls.push("permission"); granted = true;
          return Promise.resolve(true);
        }
      }
    }
  };
  for (const [key, value] of Object.entries(values)) {
    originals.set(key, Object.getOwnPropertyDescriptor(globalThis, key));
    Object.defineProperty(globalThis, key, { value, configurable: true });
  }
  try {
    await import("../native-status.js?automatic-enrollment-contract");
    assert.deepEqual(calls, ["status"]);
    assert.equal(elements.get("native-permission").disabled, false);
    gesture = true;
    const operation = elements.get("native-permission").listeners.get("click")();
    gesture = false;
    await operation;
    const message = elements.get("native-status").textContent;
    assert.match(message, /Wait for Trove to bind and save automatically/);
    assert.doesNotMatch(message, /Start a new request/);
    assert.match(message, /No collection was started or retried/);
    assert.match(message, /does not verify authentication/);
    assert.deepEqual(calls, ["status", "permission"]);
    assert.equal(elements.get("native-permission").disabled, true);
  } finally {
    for (const [key, descriptor] of originals) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor); else delete globalThis[key];
    }
  }
});
