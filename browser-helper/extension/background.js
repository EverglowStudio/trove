import { uuidv7 } from "./uuidv7.js";
import { NATIVE_HOST, NativeSession, validBrowserId } from "./native-session.js";
import { CredentialStatusView } from "./account-status.js";
import { registerDevReload } from "./dev-reload.js";

const RECONNECT = "trove-native-reconnect";
let opening;
let connection;

async function reconnectLater() {
  await chrome.alarms.create(RECONNECT, { delayInMinutes: 0.5 });
}

function teardown(current, disconnect) {
  if (current.closing) return current.closing;
  current.status.clear();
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

chrome.runtime.onInstalled.addListener(() => { void open(); });
chrome.runtime.onStartup.addListener(() => { void open(); });
chrome.alarms.onAlarm.addListener((alarm) => { if (alarm.name === RECONNECT) void open(); });
chrome.runtime.onMessage.addListener((message, sender, respond) => {
  if (sender.id !== chrome.runtime.id || message?.type !== "native_status"
      || Object.keys(message).length !== 1) return false;
  respond({ connected: Boolean(connection && !connection.session.closed), busy: Boolean(connection?.session.active),
    last_failure: connection?.session.lastFailure ?? null, permission_plan: connection?.session.permissionPlan ?? null,
    observation_diagnostics: connection?.session.watch.observationDiagnostics ?? [],
    credential_status: connection?.status.read() ?? { availability: "disconnected", frame: null } });
  return false;
});
registerDevReload(chrome);
void open();
