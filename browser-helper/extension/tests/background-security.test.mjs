import assert from "node:assert/strict";
import test from "node:test";
import { bootBackground } from "./background-fixture.mjs";
import { registerSiteAdapter, resetSiteAdapters } from "../adapters/registry.js";

let seq = 0;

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
  assert.equal(
    pushedToUi.filter((m) => m.type === "tab_observations_updated" && m.tabId === 9).length,
    1,
    "new passive_observation notifies open UI pages once for live upgrade"
  );
  // Exact duplicate passive_observation MUST NOT re-broadcast tab_observations_updated (avoids rescan loop).
  await dispatchMessage({
    type: "passive_observation",
    messageType: "sec_obs_v1",
    payload: {
      work_id: "w-99",
      assets: [{ asset_id: "a1", url: "https://cdn.sec-alpha.example/1.jpg", kind: "image" }]
    }
  }, contentSender);
  assert.equal(
    pushedToUi.filter((m) => m.type === "tab_observations_updated" && m.tabId === 9).length,
    1,
    "duplicate passive_observation must not re-fire tab_observations_updated"
  );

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

test("background records unconfirmed ops for mutating external_operation steps (confirm/dispatch/publish) and gates probe_hls_playlist", async (t) => {
  const { listeners, postedToNative, pushedToUi, extId } = await bootBackground(t);
  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const contentSender = { id: extId, tab: { id: 4, url: "https://video-site.example/v/1" }, frameId: 0 };

  const dispatchMessage = (msg, sender) => new Promise((resolve) => {
    let responded = false;
    const isAsync = listeners.onMessage[0](msg, sender, (reply) => {
      responded = true;
      resolve({ handled: true, reply });
    });
    if (!isAsync && !responded) resolve({ handled: false, reply: undefined });
  });

  // 1) Content script cannot call probe_hls_playlist.
  const blockedProbe = await dispatchMessage({
    type: "probe_hls_playlist",
    url: "https://cdn.video-site.example/master.m3u8"
  }, contentSender);
  assert.equal(blockedProbe.handled, false);

  // 2) Trusted extension page can probe HLS playlist (bounded & parsed).
  const prevFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = prevFetch; });
  globalThis.fetch = async (url) => {
    const body = url.endsWith("master.m3u8")
      ? "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=4000000,RESOLUTION=1920x1080\n1080p.m3u8\n"
      : "#EXTM3U\n#EXTINF:10.0,\nseg0.ts\n#EXTINF:10.0,\nseg1.ts\n#EXT-X-ENDLIST\n";
    return { ok: true, status: 200, async text() { return body; } };
  };
  const probeRes = await dispatchMessage({
    type: "probe_hls_playlist",
    url: "https://cdn.video-site.example/master.m3u8"
  }, popupSender);
  assert.equal(probeRes.handled, true);
  assert.equal(probeRes.reply.ok, true);
  assert.equal(probeRes.reply.playlist.type, "master");
  assert.equal(probeRes.reply.playlist.variants.length, 1);
  assert.equal(probeRes.reply.playlist.segmentCount, 2);
  assert.equal(probeRes.reply.playlist.estimatedSizeBytes, Math.round((20 * 4_000_000) / 8));

  // 3) In-flight mutating external_operation (`dispatch`) resolves as `unconfirmed` retaining operation_id & command_id,
  //    while non-mutating `quote` resolves cleanly as `error: host_unavailable` without polluting unconfirmedOps.
  const opId = "01941234-5678-7abc-8def-222222222222";
  const cmdId = "01941234-5678-7abc-8def-333333333333";
  const pendingQuote = new Promise((resolve) => {
    listeners.onMessage[0]({
      type: "bridge_rpc",
      action: {
        kind: "external_operation",
        target_node_id: "nas-remote-1",
        provider: "trove.relay-provider",
        operation: { op: "quote", operation_id: opId, expected_revision: 1 }
      }
    }, popupSender, resolve);
  });
  const pendingDispatch = new Promise((resolve) => {
    listeners.onMessage[0]({
      type: "bridge_rpc",
      action: {
        kind: "external_operation",
        target_node_id: "nas-remote-1",
        provider: "trove.relay-provider",
        operation: {
          op: "dispatch",
          command_id: cmdId,
          operation_id: opId,
          expected_revision: 3,
          confirmation_id: "01941234-5678-7abc-8def-444444444444"
        }
      }
    }, popupSender, resolve);
  });
  assert.ok(postedToNative.some((m) => m.action?.kind === "external_operation" && m.action.operation?.op === "dispatch"));
  listeners.portDisconnect[0]();
  const [quoteReply, dispatchReply] = await Promise.all([pendingQuote, pendingDispatch]);
  assert.equal(quoteReply.result.type, "error");
  assert.equal(dispatchReply.result.type, "unconfirmed");
  assert.equal(dispatchReply.result.operation_id, opId);
  assert.equal(dispatchReply.result.command_id, cmdId);
  assert.equal(dispatchReply.result.external_op, "dispatch");
  assert.ok(pushedToUi.some((m) => m.type === "bridge_state_push" && m.unconfirmed.some((u) => u.operation_id === opId && u.external_op === "dispatch")));
});

test("background HLS probe enforces SSRF destination policy, manual redirect hop-by-hop origin checks, and variant destination policy (#1)", async (t) => {
  const permittedOrigins = new Set([
    "https://cdn.video-site.example/*",
    "https://edge.video-site.example/*"
  ]);
  const { listeners, extId } = await bootBackground(t, { permittedOrigins });
  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const dispatchMessage = (msg) => new Promise((resolve) => {
    listeners.onMessage[0](msg, popupSender, resolve);
  });

  const fetchedUrls = [];
  const fetchOptions = [];
  const prevFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = prevFetch; });
  globalThis.fetch = async (url, opts) => {
    fetchedUrls.push(url);
    fetchOptions.push(opts);
    if (url === "https://cdn.video-site.example/redirect-to-metadata.m3u8") {
      return {
        ok: false,
        status: 302,
        headers: new Headers({ location: "http://169.254.169.254/latest/meta-data/" })
      };
    }
    if (url === "https://cdn.video-site.example/redirect-to-unpermitted.m3u8") {
      return {
        ok: false,
        status: 302,
        headers: new Headers({ location: "https://other-ungranted.example/stream.m3u8" })
      };
    }
    if (url.startsWith("https://cdn.video-site.example/loop-")) {
      const n = Number(url.match(/loop-(\d+)/)[1]);
      return {
        ok: false,
        status: 302,
        headers: new Headers({ location: `https://cdn.video-site.example/loop-${n + 1}.m3u8` })
      };
    }
    if (url === "https://cdn.video-site.example/redirect-ok.m3u8") {
      return {
        ok: false,
        status: 302,
        headers: new Headers({ location: "https://edge.video-site.example/master.m3u8" })
      };
    }
    if (url === "https://edge.video-site.example/master.m3u8") {
      return {
        ok: true,
        status: 200,
        async text() {
          // Variant points at private 127.0.0.1 — MUST NOT be fetched!
          return "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1280x720\nhttp://127.0.0.1:8080/internal.m3u8\n";
        }
      };
    }
    throw new Error(`unexpected fetch to ${url}`);
  };

  // 1) Initial loopback / private / metadata / HTTP URLs blocked BEFORE fetch().
  for (const badUrl of [
    "http://127.0.0.1:8080/master.m3u8",
    "https://10.0.0.1/master.m3u8",
    "https://169.254.169.254/latest/meta-data/master.m3u8",
    "https://[::1]/master.m3u8",
    "https://[fc00::1]/master.m3u8",
    "http://cdn.video-site.example/master.m3u8"
  ]) {
    const res = await dispatchMessage({ type: "probe_hls_playlist", url: badUrl });
    assert.equal(res.ok, false);
    assert.equal(res.error, "disallowed_destination");
  }
  assert.equal(fetchedUrls.length, 0);

  // 2) Redirect to metadata IP blocked at hop 2 before fetching 169.254.169.254.
  const redirMeta = await dispatchMessage({
    type: "probe_hls_playlist",
    url: "https://cdn.video-site.example/redirect-to-metadata.m3u8"
  });
  assert.equal(redirMeta.ok, false);
  assert.equal(redirMeta.error, "disallowed_destination");
  assert.equal(fetchOptions[0].redirect, "manual");
  assert.ok(!fetchedUrls.some((u) => u.includes("169.254.169.254")));

  // 3) Redirect to ungranted public origin blocked by origin permission check at hop 2.
  const redirUnperm = await dispatchMessage({
    type: "probe_hls_playlist",
    url: "https://cdn.video-site.example/redirect-to-unpermitted.m3u8"
  });
  assert.equal(redirUnperm.ok, false);
  assert.equal(redirUnperm.error, "permission_required");
  assert.ok(!fetchedUrls.some((u) => u.includes("other-ungranted.example")));

  // 4) Redirect chains > 5 hops blocked cleanly.
  const redirLoop = await dispatchMessage({
    type: "probe_hls_playlist",
    url: "https://cdn.video-site.example/loop-0.m3u8"
  });
  assert.equal(redirLoop.ok, false);
  assert.equal(redirLoop.error, "too_many_redirects");

  // 5) Allowed redirect succeeds, but child variant pointing at 127.0.0.1 is NOT fetched!
  const okMaster = await dispatchMessage({
    type: "probe_hls_playlist",
    url: "https://cdn.video-site.example/redirect-ok.m3u8"
  });
  assert.equal(okMaster.ok, true);
  assert.equal(okMaster.playlist.type, "master");
  assert.equal(okMaster.playlist.segmentCount, 0);
  assert.ok(!fetchedUrls.some((u) => u.includes("127.0.0.1")));
});

test("background records external_operation_uncertain in unconfirmedOps, persists across session restart, and reconciles only on Get (#8, #11)", async (t) => {
  const sharedSessionStorage = {};
  const { listeners, postedToNative, pushedToUi, extId } = await bootBackground(t, {
    sessionStorage: sharedSessionStorage
  });
  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const dispatchMessage = (msg) => new Promise((resolve) => {
    listeners.onMessage[0](msg, popupSender, resolve);
  });

  const opId = "01941234-5678-7abc-8def-777777777777";
  const cmdId = "01941234-5678-7abc-8def-888888888888";

  // Send Dispatch; native host replies with `external_operation_uncertain`!
  const dispatchPending = dispatchMessage({
    type: "bridge_rpc",
    action: {
      kind: "external_operation",
      target_node_id: "nas-remote-1",
      provider: "trove.relay-provider",
      operation: {
        op: "dispatch",
        command_id: cmdId,
        operation_id: opId,
        expected_revision: 3,
        confirmation_id: "01941234-5678-7abc-8def-999999999999"
      }
    }
  });
  const sentDispatch = postedToNative.find((m) => m.action?.operation?.op === "dispatch");
  assert.ok(sentDispatch);

  listeners.portMessage[0]({
    version: 1,
    type: "bridge_response",
    request_id: sentDispatch.request_id,
    result: {
      type: "external_operation_uncertain",
      target_node_id: "nas-remote-1",
      provider: "trove.relay-provider",
      operation_id: opId,
      command_id: cmdId,
      external_op: "dispatch",
      code: "unconfirmed"
    }
  });
  const uncertainReply = await dispatchPending;
  assert.equal(uncertainReply.result.type, "external_operation_uncertain");
  assert.ok(pushedToUi.some((m) => m.type === "bridge_state_push" && m.unconfirmed.some((u) => u.operation_id === opId && u.command_id === cmdId)));

  // Verify persistence in chrome.storage.session survived into a freshly booted background SW (#11)!
  const rebooted = await bootBackground(t, { sessionStorage: sharedSessionStorage });
  const snap = await new Promise((resolve) => {
    rebooted.listeners.onMessage[0]({ type: "bridge_snapshot" }, popupSender, resolve);
  });
  assert.equal(snap.unconfirmed.length, 1);
  assert.equal(snap.unconfirmed[0].operation_id, opId);
  assert.equal(snap.unconfirmed[0].command_id, cmdId);

  // Generic get_bridge_state reconcile does NOT wipe unreconciled external_operation entries!
  const genericRecPending = new Promise((resolve) => {
    rebooted.listeners.onMessage[0]({ type: "bridge_reconcile_unconfirmed" }, popupSender, resolve);
  });
  const stateReq = await rebooted.bridgeRequest;
  assert.equal(stateReq.action.kind, "get_bridge_state");
  rebooted.listeners.portMessage[0]({
    version: 1,
    type: "bridge_response",
    request_id: stateReq.request_id,
    result: { type: "bridge_state", state: { host_connected: true, nodes: [], preferences: {}, jobs: [] } }
  });
  const genericRec = await genericRecPending;
  assert.equal(genericRec.ok, true);
  assert.equal(genericRec.unconfirmed.length, 1);

  // Passive reads for the task list must not acknowledge an uncertain write.
  for (const task_read of [true, false]) {
    const getPending = new Promise((resolve) => {
      rebooted.listeners.onMessage[0]({
        type: "bridge_rpc", task_read, action: {
          kind: "external_operation", target_node_id: "nas-remote-1", provider: "trove.relay-provider",
          operation: { op: "get", operation_id: opId }
        }
      }, popupSender, resolve);
    });
    const getReq = rebooted.postedToNative.at(-1);
    assert.equal(getReq.action.operation.op, "get");
    rebooted.listeners.portMessage[0]({
      version: 1, type: "bridge_response", request_id: getReq.request_id,
      result: { type: "external_operation", result: {
        target_node_id: "nas-remote-1", provider: "trove.relay-provider",
        operation_id: opId, command_id: cmdId, revision: 4, state: "accepted"
      } }
    });
    assert.equal((await getPending).result.result.operation_id, opId);
    const snapAfterGet = await new Promise((resolve) => {
      rebooted.listeners.onMessage[0]({ type: "bridge_snapshot" }, popupSender, resolve);
    });
    assert.equal(snapAfterGet.unconfirmed.length, task_read ? 1 : 0);
  }
});

test("background installs extension-only declarative Referer preview rules, gates bridge connection confirmation & reconnect, runs SPA observation queries, and bounds viewModeBySite", async (t) => {
  const prevChrome = globalThis.chrome;
  const listeners = {
    onInstalled: [],
    onStartup: [],
    onAlarm: [],
    onMessage: [],
    onMessageExternal: [],
    permissionsAdded: [],
    tabsUpdated: [],
    webRequestHeaders: [],
    portMessage: [],
    portDisconnect: []
  };
  let connectCount = 0;
  let activeSessionRules = [];
  const dnrCalls = [];
  const badgeUpdates = [];
  const tabMessages = [];
  const storage = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789ab" };
  const sessionStorage = {};
  const extId = "b".repeat(32);

  registerSiteAdapter({
    id: "gallery-spa",
    provider: "trove.gallery-spa",
    matchesUrl: (u) => u.hostname === "gallery.example",
    previewHeaderRules: [
      {
        id: "gallery-cdn-ref",
        urlFilter: "||cdn.gallery.example/",
        resourceTypes: ["image", "media"],
        referer: "https://gallery.example/"
      }
    ],
    passiveObserver: {
      id: "gallery-spa-obs",
      matches: ["https://gallery.example/*"],
      messageType: "gallery_obs_v1"
    }
  });

  globalThis.chrome = {
    runtime: {
      id: extId,
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.20" }),
      getURL: (p) => `chrome-extension://${extId}/${p}`,
      reload: () => {},
      connectNative: () => {
        connectCount += 1;
        return {
          onMessage: { addListener: (fn) => listeners.portMessage.push(fn) },
          onDisconnect: { addListener: (fn) => listeners.portDisconnect.push(fn) },
          postMessage: () => {},
          disconnect: () => {}
        };
      },
      onInstalled: { addListener: (fn) => listeners.onInstalled.push(fn) },
      onStartup: { addListener: (fn) => listeners.onStartup.push(fn) },
      onMessage: { addListener: (fn) => listeners.onMessage.push(fn) },
      onMessageExternal: { addListener: (fn) => listeners.onMessageExternal.push(fn) },
      sendMessage: () => Promise.resolve()
    },
    management: {
      getSelf: async () => ({ id: extId, installType: "development" })
    },
    permissions: {
      contains: async () => true,
      onAdded: { addListener: (fn) => listeners.permissionsAdded.push(fn) }
    },
    declarativeNetRequest: {
      getSessionRules: async () => activeSessionRules,
      updateSessionRules: async (update) => {
        dnrCalls.push(update);
        const removeSet = new Set(update.removeRuleIds ?? []);
        activeSessionRules = [
          ...activeSessionRules.filter((r) => !removeSet.has(r.id)),
          ...(update.addRules ?? [])
        ];
      }
    },
    tabs: {
      onUpdated: { addListener: (fn) => listeners.tabsUpdated.push(fn) },
      onRemoved: { addListener: () => {} },
      sendMessage: async (tabId, msg, opts) => {
        tabMessages.push({ tabId, msg, opts });
        if (msg?.type === "query_passive_observation") {
          return {
            ok: true,
            messageType: "gallery_obs_v1",
            observations: [
              {
                work_id: "gallery:work:77",
                assets: [
                  { asset_id: "p0", url: "https://cdn.gallery.example/p0.jpg", kind: "image" },
                  { asset_id: "p1", url: "https://cdn.gallery.example/p1.jpg", kind: "image" }
                ]
              }
            ]
          };
        }
        return null;
      }
    },
    storage: {
      local: {
        setAccessLevel: async () => {},
        get: async (k) => ({ [k]: storage[k] }),
        set: async (obj) => { Object.assign(storage, obj); }
      },
      session: {
        get: async (k) => ({ [k]: sessionStorage[k] }),
        set: async (obj) => { Object.assign(sessionStorage, obj); }
      }
    },
    alarms: {
      create: async () => {},
      onAlarm: { addListener: (fn) => listeners.onAlarm.push(fn) }
    },
    action: {
      setBadgeText: async (args) => { badgeUpdates.push(args); },
      setBadgeBackgroundColor: async () => {}
    }
  };
  t.after(() => {
    globalThis.chrome = prevChrome;
    resetSiteAdapters();
  });

  await import(`../background.js?sec=${++seq}`);
  await new Promise((r) => setTimeout(r, 20));

  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const contentSender = { id: extId, tab: { id: 15, url: "https://gallery.example/work/77" }, frameId: 0 };
  const dispatchMessage = (msg, sender = popupSender) => new Promise((resolve) => {
    let responded = false;
    const isAsync = listeners.onMessage[0](msg, sender, (reply) => {
      responded = true;
      resolve({ handled: true, reply });
    });
    if (!isAsync && !responded) resolve({ handled: false, reply: undefined });
  });

  // 1) Declarative preview Referer rule installed strictly scoped to extension initiatorDomains & Referer only!
  assert.equal(activeSessionRules.length, 1);
  assert.equal(activeSessionRules[0].id, 10001);
  assert.deepEqual(activeSessionRules[0].condition.initiatorDomains, [extId]);
  assert.deepEqual(activeSessionRules[0].condition.resourceTypes, ["image", "media"]);
  assert.equal(activeSessionRules[0].condition.urlFilter, "||cdn.gallery.example/");
  assert.deepEqual(activeSessionRules[0].action, {
    type: "modifyHeaders",
    requestHeaders: [{ header: "Referer", operation: "set", value: "https://gallery.example/" }]
  });

  // 2) Before first native frame, bridge_snapshot MUST report connected: false, connecting: true!
  const beforeConfirm = await dispatchMessage({ type: "bridge_snapshot" });
  assert.equal(beforeConfirm.reply.connected, false);
  assert.equal(beforeConfirm.reply.connecting, true);

  // First valid native bridge_state flips connected: true, connecting: false!
  listeners.portMessage[0]({
    version: 1,
    type: "bridge_state",
    state: { host_connected: true, nodes: [], preferences: {}, jobs: [] }
  });
  const afterConfirm = await dispatchMessage({ type: "bridge_snapshot" });
  assert.equal(afterConfirm.reply.connected, true);
  assert.equal(afterConfirm.reply.connecting, false);

  // Disconnect -> connected: false, connecting: false; content script blocked from bridge_reconnect & query_tab_observations!
  listeners.portDisconnect[0]();
  await new Promise((r) => setTimeout(r, 10));
  const afterDisconnect = await dispatchMessage({ type: "bridge_snapshot" });
  assert.equal(afterDisconnect.reply.connected, false);
  assert.equal(afterDisconnect.reply.connecting, false);
  assert.equal((await dispatchMessage({ type: "bridge_reconnect" }, contentSender)).handled, false);
  assert.equal((await dispatchMessage({ type: "query_tab_observations", tabId: 15, url: "https://gallery.example/work/77" }, contentSender)).handled, false);

  // Trusted popup calling bridge_reconnect immediately triggers connectNative without waiting 30s!
  const countBeforeReconnect = connectCount;
  const recRes = await dispatchMessage({ type: "bridge_reconnect" });
  assert.equal(recRes.reply.ok, true);
  assert.equal(connectCount, countBeforeReconnect + 1);
  assert.equal(recRes.reply.connected, false);
  assert.equal(recRes.reply.connecting, true);

  // 3) permissions.onAdded attaches webRequest lazily and re-syncs preview DNR rules!
  globalThis.chrome.webRequest = {
    onHeadersReceived: { addListener: (fn) => listeners.webRequestHeaders.push(fn) }
  };
  const dnrCountBefore = dnrCalls.length;
  listeners.permissionsAdded[0]();
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(listeners.webRequestHeaders.length, 1);
  assert.ok(dnrCalls.length > dnrCountBefore);

  // 4) SPA URL change triggers tabs.sendMessage(query_passive_observation, { frameId: 0 }) and updates badge live!
  listeners.tabsUpdated[0](15, { url: "https://gallery.example/work/77" }, { url: "https://gallery.example/work/77" });
  await new Promise((r) => setTimeout(r, 15));
  assert.ok(tabMessages.some((m) => m.tabId === 15 && m.msg.type === "query_passive_observation" && m.opts?.frameId === 0));
  assert.ok(badgeUpdates.some((b) => b.tabId === 15 && b.text === "2"));
  const sniffAfterSpa = await dispatchMessage({ type: "tab_sniff_state", tabId: 15, url: "https://gallery.example/work/77" });
  assert.equal(sniffAfterSpa.reply.observations.length, 1);
  assert.equal(sniffAfterSpa.reply.observations[0].snapshot.work_id, "gallery:work:77");

  // 5) ui_prefs_set persists bounded viewModeBySite <= 128 entries and rejects invalid values!
  const bulkModes = Object.fromEntries(
    Array.from({ length: 140 }, (_, i) => [`site-${i}.example`, i % 2 === 0 ? "grid" : "list"])
  );
  bulkModes["invalid mode"] = "grid";
  bulkModes["bad.example"] = "carousel";
  const prefsRes = await dispatchMessage({ type: "ui_prefs_set", prefs: { viewModeBySite: bulkModes } });
  const savedKeys = Object.keys(prefsRes.reply.viewModeBySite);
  assert.equal(savedKeys.length, 128);
  assert.equal(prefsRes.reply.viewModeBySite["invalid mode"], undefined);
  assert.equal(prefsRes.reply.viewModeBySite["bad.example"], undefined);
  assert.equal(prefsRes.reply.viewModeBySite["site-139.example"], "list");
  assert.equal(prefsRes.reply.viewModeBySite["site-0.example"], undefined);
});

test("background discards stale query_passive_observation replies after navigation and awaits connection.closing before bridge_reconnect", async (t) => {
  const prevChrome = globalThis.chrome;
  const listeners = {
    onInstalled: [],
    onStartup: [],
    onAlarm: [],
    onMessage: [],
    onMessageExternal: [],
    tabsUpdated: [],
    portMessage: [],
    portDisconnect: []
  };
  let connectCount = 0;
  let resolveSlowTabReply = null;
  let resolveSlowPermission = null;
  let permissionStarted = null;
  const permissionPromise = new Promise((r) => { permissionStarted = r; });
  let liveTabUrl = "https://gallery.example/#/work/A";
  const storage = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789ab" };
  const extId = "c".repeat(32);

  registerSiteAdapter({
    id: "gallery-stale-spa",
    provider: "trove.gallery-stale-spa",
    matchesUrl: (u) => u.hostname === "gallery.example",
    passiveObserver: {
      id: "gallery-stale-obs",
      matches: ["https://gallery.example/*"],
      messageType: "gallery_stale_v1"
    }
  });

  globalThis.chrome = {
    runtime: {
      id: extId,
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.20" }),
      getURL: (p) => `chrome-extension://${extId}/${p}`,
      reload: () => {},
      connectNative: () => {
        connectCount += 1;
        return {
          onMessage: { addListener: (fn) => listeners.portMessage.push(fn) },
          onDisconnect: { addListener: (fn) => listeners.portDisconnect.push(fn) },
          postMessage: () => {},
          disconnect: () => {}
        };
      },
      onInstalled: { addListener: (fn) => listeners.onInstalled.push(fn) },
      onStartup: { addListener: (fn) => listeners.onStartup.push(fn) },
      onMessage: { addListener: (fn) => listeners.onMessage.push(fn) },
      onMessageExternal: { addListener: (fn) => listeners.onMessageExternal.push(fn) },
      sendMessage: () => Promise.resolve()
    },
    management: { getSelf: async () => ({ id: extId, installType: "development" }) },
    permissions: {
      contains: () => {
        permissionStarted?.();
        return new Promise((resolve) => { resolveSlowPermission = resolve; });
      }
    },
    scripting: { async executeScript() { return []; } },
    tabs: {
      onUpdated: { addListener: (fn) => listeners.tabsUpdated.push(fn) },
      onRemoved: { addListener: () => {} },
      get: async (id) => ({ id, url: liveTabUrl }),
      sendMessage: async (_tabId, msg) => {
        if (msg?.type === "query_passive_observation" && msg.url.endsWith("#/work/A")) {
          return await new Promise((resolve) => { resolveSlowTabReply = resolve; });
        }
        return { ok: true, messageType: "gallery_stale_v1", observations: [] };
      }
    },
    storage: {
      local: {
        setAccessLevel: async () => {},
        get: async (k) => ({ [k]: storage[k] }),
        set: async (obj) => { Object.assign(storage, obj); }
      },
      session: {
        get: async () => ({}),
        set: async () => {}
      }
    },
    alarms: {
      create: async () => {},
      onAlarm: { addListener: (fn) => listeners.onAlarm.push(fn) }
    },
    action: { setBadgeText: async () => {}, setBadgeBackgroundColor: async () => {} }
  };
  t.after(() => {
    globalThis.chrome = prevChrome;
    resetSiteAdapters();
  });

  await import(`../background.js?sec=${++seq}`);
  await new Promise((r) => setTimeout(r, 15));

  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const dispatchMessage = (msg) => new Promise((resolve) => {
    listeners.onMessage[0](msg, popupSender, resolve);
  });

  // 1) Stale query_passive_observation reply for #/work/A MUST be discarded after navigating to #/work/B!
  const slowQueryPromise = dispatchMessage({
    type: "query_tab_observations",
    tabId: 33,
    url: "https://gallery.example/#/work/A"
  });
  await new Promise((r) => setTimeout(r, 10));
  assert.ok(resolveSlowTabReply);

  // User navigates to #/work/B while query for #/work/A is still in flight!
  liveTabUrl = "https://gallery.example/#/work/B";
  listeners.tabsUpdated[0](33, { url: liveTabUrl }, { url: liveTabUrl });

  // Now the superseded reply for #/work/A arrives!
  resolveSlowTabReply({
    ok: true,
    messageType: "gallery_stale_v1",
    observations: [{
      work_id: "stale-work-A",
      assets: [{ asset_id: "a1", url: "https://cdn.gallery.example/stale-a.jpg", kind: "image" }]
    }]
  });
  const queryReply = await slowQueryPromise;
  assert.equal(queryReply.recorded, 0);
  const sniffState = await dispatchMessage({ type: "tab_sniff_state", tabId: 33 });
  assert.equal(sniffState.observations.length, 0);

  // 2) bridge_reconnect awaits in-flight connection.closing drain and immediately opens a fresh native port!
  assert.equal(connectCount, 1);
  // Start an in-flight native operation so teardown(current) stays in `current.closing` until permission resolves.
  listeners.portMessage[0]({
    version: 1,
    type: "capture",
    request_id: "00000000-0000-4000-8000-000000000099",
    page_url: "https://gallery.example/#/work/B",
    expires_at_ms: Date.now() + 30_000,
    tab_id: 33,
    include_session: false
  });
  await permissionPromise;
  // Trigger port disconnect while session is draining -> `connection.closing` is now pending!
  listeners.portDisconnect[0]();

  // Issue bridge_reconnect while closing is still in flight -> must await drain and immediately open port #2!
  const reconnectPromise = dispatchMessage({ type: "bridge_reconnect" });
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(connectCount, 1, "must wait for closing drain before opening replacement port");
  resolveSlowPermission(false);
  const reconnectReply = await reconnectPromise;
  assert.equal(reconnectReply.ok, true);
  assert.equal(connectCount, 2, "must immediately open a fresh native port after closing finishes");
  assert.equal(reconnectReply.connecting, true);
});

test("background routes load_job_targets with strict action/response validation without breaking the native port", async (t) => {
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
  const postedFrames = [];
  let disconnects = 0;
  let nextNativeResponder = null;
  const storage = { nativeBrowserId: "01941234-5678-7abc-8def-0123456789cd" };
  const extId = "d".repeat(32);

  globalThis.chrome = {
    runtime: {
      id: extId,
      getManifest: () => ({ manifest_version: 3, name: "Trove", version: "0.6.20" }),
      getURL: (p) => `chrome-extension://${extId}/${p}`,
      reload: () => {},
      connectNative: () => ({
        onMessage: { addListener: (fn) => listeners.portMessage.push(fn) },
        onDisconnect: { addListener: (fn) => listeners.portDisconnect.push(fn) },
        postMessage: (frame) => {
          postedFrames.push(frame);
          if (frame.type === "bridge_request" && typeof nextNativeResponder === "function") {
            const respondFn = nextNativeResponder;
            nextNativeResponder = null;
            queueMicrotask(() => {
              const reply = respondFn(frame);
              for (const fn of listeners.portMessage) fn(reply);
            });
          }
        },
        disconnect: () => { disconnects += 1; }
      }),
      onInstalled: { addListener: (fn) => listeners.onInstalled.push(fn) },
      onStartup: { addListener: (fn) => listeners.onStartup.push(fn) },
      onMessage: { addListener: (fn) => listeners.onMessage.push(fn) },
      onMessageExternal: { addListener: (fn) => listeners.onMessageExternal.push(fn) },
      sendMessage: () => Promise.resolve()
    },
    management: { getSelf: async () => ({ id: extId, installType: "development" }) },
    permissions: { contains: async () => true },
    scripting: { async executeScript() { return []; } },
    tabs: {
      onUpdated: { addListener: () => {} },
      onRemoved: { addListener: () => {} },
      get: async (id) => ({ id, url: "https://gallery.example/page" })
    },
    storage: {
      local: {
        setAccessLevel: async () => {},
        get: async (k) => ({ [k]: storage[k] }),
        set: async (obj) => { Object.assign(storage, obj); }
      },
      session: {
        get: async () => ({}),
        set: async () => {}
      }
    },
    alarms: {
      create: async () => {},
      onAlarm: { addListener: (fn) => listeners.onAlarm.push(fn) }
    },
    action: { setBadgeText: async () => {}, setBadgeBackgroundColor: async () => {} }
  };
  t.after(() => {
    globalThis.chrome = prevChrome;
  });

  await import(`../background.js?sec=${++seq}`);
  await new Promise((r) => setTimeout(r, 15));

  const popupSender = { id: extId, url: `chrome-extension://${extId}/popup.html` };
  const dispatchMessage = (msg) => new Promise((resolve) => {
    listeners.onMessage[0](msg, popupSender, resolve);
  });

  const cursor0 = "0".repeat(63) + "1";
  const key2 = "0".repeat(63) + "2";
  const key3 = "0".repeat(63) + "3";

  // 1) Invalid action shapes fail closed BEFORE sending anything to the native port!
  const beforeInvalidCount = postedFrames.length;
  for (const badAction of [
    { kind: "load_job_targets", node_id: "node-1", command_id: "cmd-1", cursor: "not-64-hex" },
    { kind: "load_job_targets", node_id: "node-1", command_id: "cmd-1", limit: 0 },
    { kind: "load_job_targets", node_id: "node-1", command_id: "cmd-1", limit: 65 },
    { kind: "load_job_targets", node_id: "bad id with spaces", command_id: "cmd-1" }
  ]) {
    const res = await dispatchMessage({ type: "bridge_rpc", action: badAction });
    assert.equal(res.result.type, "error");
    assert.equal(res.result.code, "invalid_request");
  }
  assert.equal(postedFrames.length, beforeInvalidCount, "invalid actions must never hit the native port");
  assert.equal(disconnects, 0);

  // 2) Valid action strips unknown fields (deny_unknown_fields safe) and validates JobTargetsPage!
  nextNativeResponder = (req) => ({
    version: 1,
    type: "bridge_response",
    request_id: req.request_id,
    result: {
      type: "job_targets_page",
      node_id: "node-1",
      command_id: "cmd-1",
      targets: [
        { target_key: key2, name: "item-2.jpg", media_kind: "image", phase: "queued", unit: "bytes", completed: 0, status: "queued" },
        { target_key: key3, name: "item-3.jpg", media_kind: "image", phase: "queued", unit: "bytes", completed: 0, status: "queued" }
      ],
      has_more_targets: true,
      next_target_cursor: key3
    }
  });
  const okRes = await dispatchMessage({
    type: "bridge_rpc",
    action: {
      kind: "load_job_targets",
      node_id: "node-1",
      command_id: "cmd-1",
      cursor: cursor0,
      limit: 64,
      unknown_extra_field: "must-be-stripped"
    }
  });
  assert.equal(okRes.result.type, "job_targets_page");
  assert.equal(okRes.result.targets.length, 2);
  assert.equal(okRes.result.next_target_cursor, key3);
  const sentBridgeReq = postedFrames[postedFrames.length - 1];
  assert.deepEqual(sentBridgeReq.action, {
    kind: "load_job_targets",
    node_id: "node-1",
    command_id: "cmd-1",
    cursor: cursor0,
    limit: 64
  });

  // 3) Malformed native response (e.g. non-monotonic target_key or mismatched cursor) returns invalid_response WITHOUT disconnecting port!
  nextNativeResponder = (req) => ({
    version: 1,
    type: "bridge_response",
    request_id: req.request_id,
    result: {
      type: "job_targets_page",
      node_id: "node-1",
      command_id: "cmd-1",
      targets: [
        { target_key: cursor0, name: "dup-cursor.jpg", media_kind: "image", phase: "queued", unit: "bytes", completed: 0, status: "queued" }
      ],
      has_more_targets: false
    }
  });
  const badPageRes = await dispatchMessage({
    type: "bridge_rpc",
    action: { kind: "load_job_targets", node_id: "node-1", command_id: "cmd-1", cursor: cursor0, limit: 64 }
  });
  assert.equal(badPageRes.result.type, "error");
  assert.equal(badPageRes.result.code, "invalid_response");
  assert.equal(disconnects, 0, "invalid JobTargetsPage must not break the native port");

  // 4) Native error frame propagates cleanly and subsequent valid page fetch on the SAME port succeeds!
  nextNativeResponder = (req) => ({
    version: 1,
    type: "bridge_response",
    request_id: req.request_id,
    result: { type: "error", code: "node_offline" }
  });
  const offlineRes = await dispatchMessage({
    type: "bridge_rpc",
    action: { kind: "load_job_targets", node_id: "node-1", command_id: "cmd-1", cursor: key3, limit: 64 }
  });
  assert.equal(offlineRes.result.type, "error");
  assert.equal(offlineRes.result.code, "node_offline");
  assert.equal(disconnects, 0);

  nextNativeResponder = (req) => ({
    version: 1,
    type: "bridge_response",
    request_id: req.request_id,
    result: {
      type: "job_targets_page",
      node_id: "node-1",
      command_id: "cmd-1",
      targets: [],
      has_more_targets: false
    }
  });
  const finalRes = await dispatchMessage({
    type: "bridge_rpc",
    action: { kind: "load_job_targets", node_id: "node-1", command_id: "cmd-1", cursor: key3, limit: 64 }
  });
  assert.equal(finalRes.result.type, "job_targets_page");
  assert.equal(finalRes.result.has_more_targets, false);
  assert.equal(disconnects, 0);
});
