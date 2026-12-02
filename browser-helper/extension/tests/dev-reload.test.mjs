import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { DEV_RELOADER_EXTENSION_ID, registerDevReload } from "../dev-reload.js";

function createEvent() {
  const listeners = [];
  return {
    addListener(fn) { listeners.push(fn); },
    get count() { return listeners.length; },
    dispatch(message, sender, respond) {
      let asyncFlag = false;
      for (const fn of listeners) {
        if (fn(message, sender, respond) === true) asyncFlag = true;
      }
      return asyncFlag;
    },
  };
}

function makeApi({ manifest, reloadCalls = [], id = "b".repeat(32) } = {}) {
  const onMessageExternal = createEvent();
  return {
    onMessageExternal,
    runtime: {
      id,
      onMessageExternal,
      getManifest: () => manifest,
      getURL: (path) => `chrome-extension://${id}/${path}`,
      reload: () => { reloadCalls.push(Date.now()); },
    },
  };
}

test("registerDevReload stays inactive for packaged extensions with update_url", () => {
  const api = makeApi({
    manifest: {
      manifest_version: 3,
      name: "Trove Browser Helper",
      version: "0.6.19",
      update_url: "https://clients2.google.com/service/update2/crx",
      background: { service_worker: "background.js" },
    },
  });
  assert.equal(registerDevReload(api), false);
  assert.equal(api.onMessageExternal.count, 0);
});

test("registerDevReload rejects foreign senders, unknown fields, and path traversal", () => {
  const reloadCalls = [];
  const api = makeApi({
    manifest: {
      manifest_version: 3,
      name: "Trove Browser Helper",
      version: "0.6.19",
      background: { service_worker: "background.js" },
    },
    reloadCalls,
  });
  assert.equal(registerDevReload(api, { bootId: "boot-1", scheduleReload: (fn) => fn() }), true);

  let called = false;
  api.onMessageExternal.dispatch(
    { version: 1, type: "dev_reload" },
    { id: "c".repeat(32) },
    () => { called = true; },
  );
  assert.equal(called, false);
  assert.equal(reloadCalls.length, 0);

  api.onMessageExternal.dispatch(
    { version: 1, type: "dev_reload", extra: true },
    { id: DEV_RELOADER_EXTENSION_ID },
    () => { called = true; },
  );
  assert.equal(called, false);
  assert.equal(reloadCalls.length, 0);

  let traversalReply;
  const asyncFlag = api.onMessageExternal.dispatch(
    { version: 1, type: "dev_probe", files: ["../secret.txt"] },
    { id: DEV_RELOADER_EXTENSION_ID },
    (reply) => { traversalReply = reply; },
  );
  assert.equal(asyncFlag, false);
  assert.deepEqual(traversalReply, { ok: false, error: "invalid_files" });
});

test("dev_probe hashes requested extension files and dev_reload schedules chrome.runtime.reload", async () => {
  const reloadCalls = [];
  const scheduled = [];
  const manifest = {
    manifest_version: 3,
    name: "Trove Browser Helper",
    version: "0.6.19",
    background: { service_worker: "background.js" },
  };
  const files = new Map([
    ["manifest.json", Buffer.from(JSON.stringify(manifest))],
    ["background.js", Buffer.from("console.log('trove');\n")],
  ]);
  const api = makeApi({ manifest, reloadCalls });
  assert.equal(registerDevReload(api, {
    bootId: "boot-fixed",
    scheduleReload: (fn) => scheduled.push(fn),
    fetchImpl: async (url) => {
      const name = url.split("/").slice(3).join("/");
      const data = files.get(name);
      if (!data) return { ok: false };
      return {
        ok: true,
        arrayBuffer: async () => data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength),
      };
    },
  }), true);

  const probeReply = await new Promise((resolve) => {
    const isAsync = api.onMessageExternal.dispatch(
      { version: 1, type: "dev_probe", files: ["manifest.json", "background.js"] },
      { id: DEV_RELOADER_EXTENSION_ID },
      resolve,
    );
    assert.equal(isAsync, true);
  });

  assert.equal(probeReply.ok, true);
  assert.equal(probeReply.id, api.runtime.id);
  assert.equal(probeReply.boot_id, "boot-fixed");
  assert.deepEqual(probeReply.manifest, {
    name: "Trove Browser Helper",
    version: "0.6.19",
    manifest_version: 3,
    service_worker: "background.js",
  });
  assert.equal(probeReply.files["manifest.json"], createHash("sha256").update(files.get("manifest.json")).digest("hex"));
  assert.equal(probeReply.files["background.js"], createHash("sha256").update(files.get("background.js")).digest("hex"));

  let reloadReply;
  api.onMessageExternal.dispatch(
    { version: 1, type: "dev_reload" },
    { id: DEV_RELOADER_EXTENSION_ID },
    (reply) => { reloadReply = reply; },
  );
  assert.deepEqual(reloadReply, { ok: true, id: api.runtime.id, boot_id: "boot-fixed", version: "0.6.19" });
  assert.equal(reloadCalls.length, 0);
  assert.equal(scheduled.length, 1);
  scheduled[0]();
  assert.equal(reloadCalls.length, 1);
});
