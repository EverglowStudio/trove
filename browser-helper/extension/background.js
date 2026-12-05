import { uuidv7 } from "./uuidv7.js";
import { NATIVE_HOST, NativeSession, validBrowserId } from "./native-session.js";
import { CredentialStatusView } from "./account-status.js";
import { registerDevReload } from "./dev-reload.js";
import { DEFAULT_MIN_IMAGE_DIMENSION, MediaSniffer, updateTabBadge } from "./sniffer.js";
import { collectPassiveObserverConfigs, matchSiteAdapter } from "./adapters/registry.js";
import { registerInstalledAdapters } from "./adapters/installed.js";

const RECONNECT = "trove-native-reconnect";
const UI_PREFS_KEY = "troveUiPrefsV1";
const BRIDGE_RPC_TIMEOUT_MS = 30_000;
const MAX_UNCONFIRMED_OPS = 64;
const MUTATING_BRIDGE_ACTIONS = new Set([
  "submit_capture",
  "create_subscription",
  "update_subscription",
  "job_action"
]);

let opening;
let connection;
let bridgeState = { host_connected: false, nodes: [], preferences: {}, jobs: [] };
const pendingBridgeRpcs = new Map();
const unconfirmedOps = new Map();

registerInstalledAdapters();
const sniffer = new MediaSniffer(chrome);
sniffer.install();

/**
 * Only trusted extension UI pages (popup, SidePanel, extension views — never content
 * scripts with `sender.tab` or non-extension URLs) may invoke privileged bridge or
 * sniffer inspection messages.
 */
export function isTrustedExtensionPageSender(sender, runtime = chrome.runtime) {
  if (!sender || !runtime || sender.id !== runtime.id) return false;
  if (sender.tab !== undefined) return false;
  if (typeof sender.url === "string") {
    const prefix = typeof runtime.getURL === "function"
      ? runtime.getURL("")
      : `chrome-extension://${runtime.id}/`;
    if (!sender.url.startsWith(prefix)) return false;
  }
  return true;
}

function broadcastBridgeState() {
  if (typeof chrome?.runtime?.sendMessage !== "function") return;
  try {
    void Promise.resolve(chrome.runtime.sendMessage({
      type: "bridge_state_push",
      connected: Boolean(connection && !connection.closing && !connection.session.closed),
      state: bridgeState,
      unconfirmed: [...unconfirmedOps.values()]
    })).catch(() => {});
  } catch { /* No popup or SidePanel currently listening. */ }
}

function recordUnconfirmedOp(requestId, action) {
  const entry = {
    request_id: requestId,
    action_kind: action.kind,
    target_node_id: action.target_node_id ?? action.node_id ?? null,
    capture_id: action.capture?.capture_id ?? null,
    subscription_id: action.subscription_id ?? null,
    timed_out_at_ms: Date.now()
  };
  unconfirmedOps.set(requestId, entry);
  while (unconfirmedOps.size > MAX_UNCONFIRMED_OPS) {
    const oldest = unconfirmedOps.keys().next().value;
    unconfirmedOps.delete(oldest);
  }
  broadcastBridgeState();
  return entry;
}

async function syncPassiveObservers() {
  if (typeof chrome?.scripting?.registerContentScripts !== "function"
      || typeof chrome?.permissions?.contains !== "function") {
    return;
  }
  const configs = collectPassiveObserverConfigs();
  if (!configs.length) return;
  for (const cfg of configs) {
    try {
      const granted = await chrome.permissions.contains({ origins: cfg.matches });
      if (!granted) continue;
      const scripts = [];
      if (cfg.mainWorldScript) {
        scripts.push({
          id: `trove-obs-main-${cfg.id}`,
          matches: cfg.matches,
          js: [cfg.mainWorldScript],
          runAt: "document_start",
          world: "MAIN"
        });
      }
      if (cfg.isolatedBridgeScript) {
        scripts.push({
          id: `trove-obs-bridge-${cfg.id}`,
          matches: cfg.matches,
          js: [cfg.isolatedBridgeScript],
          runAt: "document_start",
          world: "ISOLATED"
        });
      }
      if (!scripts.length) continue;
      const existing = typeof chrome.scripting.getRegisteredContentScripts === "function"
        ? await chrome.scripting.getRegisteredContentScripts({ ids: scripts.map((s) => s.id) })
        : [];
      const existingIds = new Set(existing.map((entry) => entry.id));
      const toRegister = scripts.filter((entry) => !existingIds.has(entry.id));
      if (toRegister.length) {
        await chrome.scripting.registerContentScripts(toRegister);
      }
    } catch { /* Ignore ungranted/unavailable scripting registration. */ }
  }
}

function rejectPendingBridgeRpcs(code = "host_unavailable") {
  for (const [id, pending] of [...pendingBridgeRpcs.entries()]) {
    pendingBridgeRpcs.delete(id);
    clearTimeout(pending.timer);
    if (MUTATING_BRIDGE_ACTIONS.has(pending.action.kind)) {
      const op = recordUnconfirmedOp(id, pending.action);
      pending.resolve({
        version: 1,
        type: "bridge_response",
        request_id: id,
        result: {
          type: "unconfirmed",
          code: "unconfirmed",
          request_id: op.request_id,
          capture_id: op.capture_id,
          action_kind: op.action_kind
        }
      });
    } else {
      pending.resolve({ version: 1, type: "bridge_response", request_id: id, result: { type: "error", code } });
    }
  }
}

function sendBridgeRpc(action, timeoutMs = BRIDGE_RPC_TIMEOUT_MS) {
  if (!connection || connection.closing || connection.session.closed) {
    return Promise.resolve({
      version: 1,
      type: "bridge_response",
      request_id: uuidv7(),
      result: { type: "error", code: "host_unavailable" }
    });
  }
  const requestId = uuidv7();
  const isMutation = MUTATING_BRIDGE_ACTIONS.has(action?.kind);
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      pendingBridgeRpcs.delete(requestId);
      if (isMutation) {
        const op = recordUnconfirmedOp(requestId, action);
        resolve({
          version: 1,
          type: "bridge_response",
          request_id: requestId,
          result: {
            type: "unconfirmed",
            code: "unconfirmed",
            request_id: op.request_id,
            capture_id: op.capture_id,
            action_kind: op.action_kind
          }
        });
      } else {
        resolve({
          version: 1,
          type: "bridge_response",
          request_id: requestId,
          result: { type: "error", code: "host_unavailable" }
        });
      }
    }, timeoutMs);
    pendingBridgeRpcs.set(requestId, { resolve, timer, action });
    try {
      connection.port.postMessage({
        version: 1,
        type: "bridge_request",
        request_id: requestId,
        action
      });
    } catch {
      clearTimeout(timer);
      pendingBridgeRpcs.delete(requestId);
      resolve({
        version: 1,
        type: "bridge_response",
        request_id: requestId,
        result: { type: "error", code: "host_unavailable" }
      });
    }
  });
}

async function readUiPrefs() {
  try {
    const stored = await chrome.storage.local.get(UI_PREFS_KEY);
    const prefs = stored?.[UI_PREFS_KEY];
    const minImageDimension = Number.isSafeInteger(prefs?.minImageDimension) && prefs.minImageDimension >= 0 && prefs.minImageDimension <= 4096
      ? prefs.minImageDimension : DEFAULT_MIN_IMAGE_DIMENSION;
    const autoCollapseOnSubmit = Boolean(prefs?.autoCollapseOnSubmit);
    sniffer.setMinImageDimension(minImageDimension);
    return { minImageDimension, autoCollapseOnSubmit };
  } catch {
    return { minImageDimension: DEFAULT_MIN_IMAGE_DIMENSION, autoCollapseOnSubmit: false };
  }
}

async function writeUiPrefs(next) {
  const current = await readUiPrefs();
  const merged = {
    minImageDimension: Number.isSafeInteger(next?.minImageDimension) && next.minImageDimension >= 0 && next.minImageDimension <= 4096
      ? next.minImageDimension : current.minImageDimension,
    autoCollapseOnSubmit: typeof next?.autoCollapseOnSubmit === "boolean"
      ? next.autoCollapseOnSubmit : current.autoCollapseOnSubmit
  };
  sniffer.setMinImageDimension(merged.minImageDimension);
  try {
    await chrome.storage.local.set({ [UI_PREFS_KEY]: merged });
  } catch { /* Best-effort UI preference persistence. */ }
  return merged;
}

async function reconnectLater() {
  await chrome.alarms.create(RECONNECT, { delayInMinutes: 0.5 });
}

function teardown(current, disconnect) {
  if (current.closing) return current.closing;
  current.status.clear();
  bridgeState = { ...bridgeState, host_connected: false };
  rejectPendingBridgeRpcs("host_unavailable");
  broadcastBridgeState();
  current.closing = (async () => {
    await current.session.close();
    if (connection === current) connection = undefined;
    await reconnectLater();
  })();
  // Calling disconnect does not fire onDisconnect at this end of a Chrome Port.
  if (disconnect) {
    try { current.port.disconnect(); } catch { /* The peer may already be gone. */ }
  }
  return current.closing;
}

async function open() {
  if (opening) return opening;
  if (connection) return;
  opening = (async () => {
    await chrome.storage.local.setAccessLevel({ accessLevel: "TRUSTED_CONTEXTS" });
    const stored = await chrome.storage.local.get("nativeBrowserId");
    let browserId = stored.nativeBrowserId;
    if (browserId === undefined) {
      browserId = uuidv7();
      await chrome.storage.local.set({ nativeBrowserId: browserId });
    }
    if (!validBrowserId(browserId)) throw new Error("Invalid browser identity");
    const port = chrome.runtime.connectNative(NATIVE_HOST);
    const current = { port, session: undefined, closing: undefined, status: new CredentialStatusView(browserId) };
    current.session = new NativeSession(chrome, (frame) => port.postMessage(frame), {
      protocolFailure: () => { void teardown(current, true); }
    });
    connection = current;
    port.onMessage.addListener((frame) => {
      if (current.closing || current.session.closed || connection !== current) return;
      if (frame?.type === "credential_status") { current.status.accept(frame); return; }
      if (frame?.type === "bridge_state" && frame.state && typeof frame.state === "object") {
        bridgeState = frame.state;
        broadcastBridgeState();
        return;
      }
      if (frame?.type === "bridge_response" && typeof frame.request_id === "string") {
        const wasUnconfirmed = unconfirmedOps.delete(frame.request_id);
        const pending = pendingBridgeRpcs.get(frame.request_id);
        let stateChanged = wasUnconfirmed;
        if (frame.result?.type === "bridge_state" && frame.result.state) {
          bridgeState = frame.result.state;
          stateChanged = true;
        } else if (frame.result?.type === "preferences" && frame.result.preferences) {
          bridgeState = { ...bridgeState, preferences: frame.result.preferences };
          stateChanged = true;
        } else if (frame.result?.type === "job_updated" && frame.result.job) {
          const updated = frame.result.job;
          const jobs = (bridgeState.jobs ?? []).filter((j) => j.command_id !== updated.command_id);
          bridgeState = { ...bridgeState, jobs: [updated, ...jobs] };
          stateChanged = true;
        }
        if (pending) {
          pendingBridgeRpcs.delete(frame.request_id);
          clearTimeout(pending.timer);
          pending.resolve(frame);
        }
        if (stateChanged) broadcastBridgeState();
        return;
      }
      void current.session.receive(frame);
    });
    port.onDisconnect.addListener(() => {
      // Consume Chrome's diagnostic without forwarding arbitrary native error text.
      void chrome.runtime.lastError;
      void teardown(current, false);
    });
    port.postMessage({ version: 1, type: "hello", browser_id: browserId });
  })().catch(async () => {
    if (connection) {
      await teardown(connection, true);
    } else await reconnectLater();
  }).finally(() => { opening = undefined; });
  return opening;
}

chrome.runtime.onInstalled.addListener(() => { void open(); void syncPassiveObservers(); });
chrome.runtime.onStartup.addListener(() => { void open(); void syncPassiveObservers(); });
chrome.alarms.onAlarm.addListener((alarm) => { if (alarm.name === RECONNECT) void open(); });
if (chrome.permissions?.onAdded?.addListener) {
  chrome.permissions.onAdded.addListener(() => { void syncPassiveObservers(); });
}

chrome.runtime.onMessage.addListener((message, sender, respond) => {
  if (sender?.id !== chrome.runtime.id) return false;

  // Content scripts may ONLY deliver tab-bound passive observations, never invoke bridge RPCs
  // or inspect sniffed media across tabs.
  if (message?.type === "passive_observation") {
    if (!Number.isSafeInteger(sender.tab?.id)
        || (sender.frameId !== undefined && sender.frameId !== 0)) {
      return false;
    }
    const adapter = matchSiteAdapter(sender.tab.url);
    if (adapter?.passiveObserver && message.messageType === adapter.passiveObserver.messageType) {
      const normalized = typeof adapter.passiveObserver.normalizeObservation === "function"
        ? adapter.passiveObserver.normalizeObservation(message.payload, sender.tab.url)
        : message.payload;
      if (normalized) {
        sniffer.recordObservation(sender.tab.id, adapter.id, normalized, {
          documentId: sender.documentId,
          url: sender.tab.url
        });
      }
    }
    respond({ ok: true });
    return false;
  }

  // All remaining messages are privileged and restricted strictly to trusted extension UI pages.
  if (!isTrustedExtensionPageSender(sender, chrome.runtime)) return false;

  if (message?.type === "native_status" && Object.keys(message).length === 1) {
    respond({ connected: Boolean(connection && !connection.session.closed), busy: Boolean(connection?.session.active),
      last_failure: connection?.session.lastFailure ?? null, permission_plan: connection?.session.permissionPlan ?? null,
      observation_diagnostics: connection?.session.watch.observationDiagnostics ?? [],
      credential_status: connection?.status.read() ?? { availability: "disconnected", frame: null } });
    return false;
  }
  if (message?.type === "bridge_snapshot" && Object.keys(message).length === 1) {
    void readUiPrefs().then((prefs) => {
      respond({
        connected: Boolean(connection && !connection.session.closed),
        state: bridgeState,
        prefs,
        unconfirmed: [...unconfirmedOps.values()]
      });
    });
    return true;
  }
  if (message?.type === "bridge_rpc" && message.action && typeof message.action === "object") {
    void sendBridgeRpc(message.action).then(respond);
    return true;
  }
  if (message?.type === "bridge_reconcile_unconfirmed") {
    void sendBridgeRpc({ kind: "get_bridge_state" }).then((resp) => {
      if (resp?.result?.type === "bridge_state") {
        if (typeof message.requestId === "string") {
          unconfirmedOps.delete(message.requestId);
        } else {
          unconfirmedOps.clear();
        }
        broadcastBridgeState();
        respond({ ok: true, state: bridgeState, unconfirmed: [...unconfirmedOps.values()] });
      } else {
        respond({ ok: false, state: bridgeState, unconfirmed: [...unconfirmedOps.values()] });
      }
    });
    return true;
  }
  if (message?.type === "tab_sniff_state" && Number.isSafeInteger(message.tabId)) {
    const expectedDoc = (message.url || message.documentId)
      ? { url: message.url ?? null, documentId: message.documentId ?? null }
      : null;
    const media = sniffer.getMedia(message.tabId, message.minImageDimension, expectedDoc);
    const observations = sniffer.getObservations(message.tabId, expectedDoc);
    respond({ media, observations });
    return false;
  }
  if (message?.type === "tab_badge_update" && Number.isSafeInteger(message.tabId)) {
    updateTabBadge(chrome, message.tabId, Number(message.count) || 0, message.tone);
    respond({ ok: true });
    return false;
  }
  if (message?.type === "ui_prefs_get" && Object.keys(message).length === 1) {
    void readUiPrefs().then(respond);
    return true;
  }
  if (message?.type === "ui_prefs_set" && message.prefs && typeof message.prefs === "object") {
    void writeUiPrefs(message.prefs).then(respond);
    return true;
  }
  return false;
});

registerDevReload(chrome);
void open();
void syncPassiveObservers();
