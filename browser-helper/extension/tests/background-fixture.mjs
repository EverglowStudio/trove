import { resetSiteAdapters } from "../adapters/registry.js";

let seq = 0;

export function sessionArea(storage = {}) {
  return {
    async get(key) {
      if (key == null) return structuredClone(storage);
      return Object.hasOwn(storage, key) ? { [key]: structuredClone(storage[key]) } : {};
    },
    async set(values) { Object.assign(storage, structuredClone(values)); }
  };
}

export async function bootBackground(t, { sessionStorage = {}, permittedOrigins = null, onBridgeRequest, receiptStep } = {}) {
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
  const hello = Promise.withResolvers();
  const bridgeRequest = Promise.withResolvers();
  const pushedToUi = [];
  const storage = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789ab" };
  const extId = "a".repeat(32);

  const port = {
    onMessage: { addListener: (fn) => listeners.portMessage.push(fn) },
    onDisconnect: { addListener: (fn) => listeners.portDisconnect.push(fn) },
    postMessage: (msg) => {
      postedToNative.push(msg);
      if (msg.type === "hello") hello.resolve();
      if (msg.type === "bridge_request") {
        if (["capture_step", "compare_receipts"].includes(msg.action.kind) && receiptStep) {
          void receiptStep(msg.action, msg.request_id).then((frame) => listeners.portMessage[0](frame));
          return;
        }
        bridgeRequest.resolve(msg);
        if (onBridgeRequest) void Promise.resolve(onBridgeRequest(msg.action)).then((result) => {
          listeners.portMessage[0]({ type: "bridge_response", version: 1, request_id: msg.request_id, result });
        });
      }
    },
    disconnect: () => {}
  };

  globalThis.chrome = {
    runtime: {
      id: extId,
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.20" }),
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
    permissions: permittedOrigins ? {
      contains: async ({ origins }) => origins.every((o) => permittedOrigins.has(o))
    } : undefined,
    storage: {
      local: {
        setAccessLevel: async () => {},
        get: async (k) => ({ [k]: storage[k] }),
        set: async (obj) => { Object.assign(storage, obj); }
      },
      session: sessionArea(sessionStorage)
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

  const mod = await import(`../background.js?fixture=${++seq}`);
  await hello.promise;
  return { mod, listeners, postedToNative, pushedToUi, extId, sessionStorage, bridgeRequest: bridgeRequest.promise };
}
