import assert from "node:assert/strict";
import test from "node:test";
import { registerSiteAdapter, resetSiteAdapters } from "../adapters/registry.js";

let seq = 0;

async function bootBackground(t) {
  const prevChrome = globalThis.chrome;
  const listeners = {
    onInstalled: [],
    onStartup: [],
    onAlarm: [],
    onMessage: [],
    onMessageExternal: [],
    portMessage: [],
    portDisconnect: []
  };
  const postedToNative = [];
  const pushedToUi = [];
  const storage = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789ab" };
  const extId = "a".repeat(32);

  const port = {
    onMessage: { addListener: (fn) => listeners.portMessage.push(fn) },
    onDisconnect: { addListener: (fn) => listeners.portDisconnect.push(fn) },
    postMessage: (msg) => postedToNative.push(msg),
    disconnect: () => {}
  };

  globalThis.chrome = {
    runtime: {
      id: extId,
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.19" }),
      getURL: (p) => `chrome-extension://${extId}/${p}`,
      reload: () => {},
      connectNative: () => port,
      onInstalled: { addListener: (fn) => listeners.onInstalled.push(fn) },
      onStartup: { addListener: (fn) => listeners.onStartup.push(fn) },
      onMessage: { addListener: (fn) => listeners.onMessage.push(fn) },
      onMessageExternal: { addListener: (fn) => listeners.onMessageExternal.push(fn) },
      sendMessage: (msg) => { pushedToUi.push(msg); return Promise.resolve(); }
    },
    management: {
      getSelf: async () => ({ id: extId, installType: "development" })
    },
    storage: {
      local: {
        setAccessLevel: async () => {},
        get: async (k) => ({ [k]: storage[k] }),
        set: async (obj) => { Object.assign(storage, obj); }
      }
    },
    alarms: {
      create: async () => {},
      onAlarm: { addListener: (fn) => listeners.onAlarm.push(fn) }
    },
    action: {
      setBadgeText: async () => {},
      setBadgeBackgroundColor: async () => {}
    }
  };
  t.after(() => {
    globalThis.chrome = prevChrome;
    resetSiteAdapters();
  });

  const mod = await import(`../background.js?sec=${++seq}`);
  // Let open() complete asynchronously.
  await new Promise((r) => setTimeout(r, 15));
  return { mod, listeners, postedToNative, pushedToUi, extId };
}

test("background rejects content scripts on privileged bridge/sniff messages while accepting sanitized main-frame passive_observation", async (t) => {
  const { listeners, pushedToUi, extId } = await bootBackground(t);
  registerSiteAdapter({
    id: "sec-alpha",
    provider: "trove.sec-alpha",
    matchesUrl: (u) => u.hostname === "sec-alpha.example",
    passiveObserver: {
      id: "sec-obs",
      matches: ["https://sec-alpha.example/*"],
      messageType: "sec_obs_v1"
    }
  });

  const dispatchMessage = (msg, sender) => new Promise((resolve) => {
    let responded = false;
    const isAsync = listeners.onMessage[0](msg, sender, (reply) => {
      responded = true;
      resolve({ handled: true, reply });
    });
    if (!isAsync && !responded) resolve({ handled: false, reply: undefined });
  });

  // 1) Content script sender (with sender.tab) CANNOT call bridge_rpc, bridge_snapshot, or tab_sniff_state!
  const contentSender = { id: extId, tab: { id: 9, url: "https://sec-alpha.example/w/1" }, frameId: 0 };
  for (const privileged of [
    { type: "bridge_rpc", action: { kind: "get_bridge_state" } },
    { type: "bridge_snapshot" },
    { type: "tab_sniff_state", tabId: 9 },
    { type: "ui_prefs_set", prefs: { minImageDimension: 0 } }
  ]) {
    const res = await dispatchMessage(privileged, contentSender);
    assert.equal(res.handled, false, `content script must be blocked from ${privileged.type}`);
  }

  // 2) Foreign sender.url (not our extension origin) is also blocked.
  const foreignUrlSender = { id: extId, url: "https://evil.example/popup.html" };
  const blockedForeign = await dispatchMessage({ type: "bridge_snapshot" }, foreignUrlSender);
  assert.equal(blockedForeign.handled, false);

  // 3) Content script CAN deliver main-frame passive_observation, and secrets are stripped before retention.
  const obsRes = await dispatchMessage({
    type: "passive_observation",
    messageType: "sec_obs_v1",
    payload: {
      work_id: "w-99",
      cookies: "secret=1",
      authorization: "Bearer raw",
      assets: [{ asset_id: "a1", url: "https://cdn.sec-alpha.example/1.jpg", kind: "image" }]
    }
  }, contentSender);
  assert.equal(obsRes.handled, true);

  // 4) Trusted extension page CAN read tab_sniff_state and sees ONLY sanitized fields.
  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const sniff = await dispatchMessage({ type: "tab_sniff_state", tabId: 9, url: "https://sec-alpha.example/w/1" }, popupSender);
  assert.equal(sniff.handled, true);
  assert.equal(sniff.reply.observations.length, 1);
  assert.equal(sniff.reply.observations[0].snapshot.work_id, "w-99");
  assert.equal(sniff.reply.observations[0].snapshot.cookies, undefined);
  assert.equal(sniff.reply.observations[0].snapshot.authorization, undefined);

  // 5) Incoming native bridge_state frame broadcasts live `bridge_state_push` to open UI pages.
  listeners.portMessage[0]({
    version: 1,
    type: "bridge_state",
    state: { host_connected: true, nodes: [{ node_id: "n1", label: "Local", kind: "local", online: true }], preferences: {}, jobs: [] }
  });
  assert.ok(pushedToUi.some((m) => m.type === "bridge_state_push" && m.state.nodes.length === 1));
});

test("background marks disconnected in-flight mutating bridge write as unconfirmed retaining original capture_id", async (t) => {
  const { listeners, postedToNative, pushedToUi, extId } = await bootBackground(t);
  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };

  const captureId = "01941234-5678-7abc-8def-111111111111";
  const pendingReply = new Promise((resolve) => {
    const isAsync = listeners.onMessage[0]({
      type: "bridge_rpc",
      action: {
        kind: "submit_capture",
        target_node_id: "mac-local",
        capture: { capture_id: captureId }
      }
    }, popupSender, resolve);
    assert.equal(isAsync, true);
  });

  const sentFrame = postedToNative.find((m) => m.type === "bridge_request");
  assert.ok(sentFrame);

  // Native port disconnects mid-write -> MUST resolve as `unconfirmed` retaining exact capture_id & request_id!
  listeners.portDisconnect[0]();
  const reply = await pendingReply;
  assert.equal(reply.result.type, "unconfirmed");
  assert.equal(reply.result.capture_id, captureId);
  assert.equal(reply.result.request_id, sentFrame.request_id);
  assert.ok(pushedToUi.some((m) => m.type === "bridge_state_push" && m.unconfirmed.some((u) => u.capture_id === captureId)));
});
