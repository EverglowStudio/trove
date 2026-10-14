import { ENDPOINT, networkUrl, submitCapture } from "./protocol.js";
import { CredentialFlow } from "./credential-flow.js";
import { credentialPermissions } from "./credential-rules.js";
import { sitePermissionRequest } from "./site-permissions.js";
import { captureHeaders, preparePageCapture, scannerFor } from "./page-capture.js";

const element = (id) => document.getElementById(id);
const status = (message) => { element("status").textContent = message; };
let snapshot;
let tabId;
let pending;
let receipt;
let controller;
let pairing;
let mode = "media";
let scanning = false;
let mediaPermission = null, permissionRevision = 0;
const credentials = new CredentialFlow();

async function refreshMediaPermission() {
  const revision = ++permissionRevision, selected = snapshot;
  mediaPermission = null;
  if (!selected) return;
  const granted = await chrome.permissions.contains({ permissions: ["cookies"], origins: [`${networkUrl(selected.url).origin}/*`] });
  if (revision === permissionRevision && selected === snapshot) mediaPermission = granted;
}

async function refreshPermissions() {
  const operation = Promise.allSettled([refreshMediaPermission(), credentials.refreshPermission()]);
  renderControls();
  await operation;
  renderControls();
}

function validatedReceipt(value) {
  const fields = ["version", "capture_id", "page_id", "media_ids", "expires_at_ms", "state"];
  if (!value || typeof value !== "object" || Array.isArray(value)
      || Object.keys(value).length !== fields.length || !fields.every((field) => Object.hasOwn(value, field))
      || value.version !== 1 || typeof value.capture_id !== "string" || !value.capture_id
      || typeof value.page_id !== "string" || !/^page:[0-9a-f]{64}$/.test(value.page_id)
      || !Array.isArray(value.media_ids) || !value.media_ids.length
      || !value.media_ids.every((id) => typeof id === "string" && /^media:[0-9a-f]{64}$/.test(id))
      || !Number.isSafeInteger(value.expires_at_ms) || value.expires_at_ms <= 0
      || !["accepted", "claimed", "revoked"].includes(value.state)) {
    throw new Error("Invalid helper receipt. The handoff result is unconfirmed.");
  }
  return value;
}

function renderControls() {
  const busy = scanning || Boolean(controller) || credentials.busy;
  const locked = busy || Boolean(pending) || credentials.locked;
  for (const id of ["forget", "token", "connect", "mode"]) element(id).disabled = locked;
  for (const id of ["scan", "session"]) element(id).disabled = locked || mode !== "media";
  if (snapshot && mediaPermission === null) element("session").disabled = true;
  for (const checkbox of element("media").querySelectorAll("input")) {
    checkbox.disabled = locked || mode !== "media";
    if (pending) checkbox.checked = pending.selection.includes(Number(checkbox.value));
  }
  element("send").disabled = busy || credentials.locked || mode !== "media" || (!pending && !snapshot?.media.length);
  element("send").textContent = pending ? "Retry original handoff" : "Send selected files";
  element("cancel").disabled = !controller;
  element("revoke").disabled = locked || mode !== "media" || receipt?.state !== "accepted";
  element("receipt").hidden = !receipt;
  element("receipt-details").value = receipt ? JSON.stringify(receipt, null, 2) : "";
  element("copy-receipt").disabled = locked || mode !== "media" || !receipt;
  element("mode").value = mode;
  element("media-panel").hidden = mode !== "media";
  element("credential-panel").hidden = mode !== "credentials";
  element("credential-target").hidden = !credentials.target;
  const target = credentials.target;
  for (const [id, value] of Object.entries({
    "credential-account": target ? `${target.account_label} (${target.account_id})` : "",
    "credential-remote": target?.remote_id, "credential-provider": target?.provider,
    "credential-node": target?.node_id, "credential-origin": credentials.tab?.origin
      ?? (credentials.pending?.session_id === target?.session_id ? "No new capture; query the original request." : "Open the authorized provider's HTTPS page."),
    "credential-permissions": target && credentials.tab
      ? `${credentialPermissions(target.collection, credentials.tab.origin).origins.join(", ")} · ${credentials.permissionGranted === null ? "Checking permissions" : credentials.permissionGranted ? "Already authorized" : "Permission required; approval covers all HTTP/HTTPS sites"}` : "",
    "credential-expiry": target ? new Date(target.expires_at_ms).toLocaleString() : ""
  })) element(id).textContent = value ?? "";
  element("update-credentials").disabled = busy || Boolean(pending) || mode !== "credentials" || !credentials.canUpdate;
  element("check-credentials").disabled = busy || Boolean(pending) || mode !== "credentials" || !credentials.pending
    || Boolean(target && target.session_id !== credentials.pending?.session_id);
  element("credential-status").textContent = credentials.message;
  element("pending").hidden = !pending;
  if (pending) {
    element("session").checked = pending.includeSession;
    element("pending-summary").textContent = busy ? "Sending this original handoff."
      : "The previous result is unconfirmed. Retry resends this original handoff.";
    element("pending-auth").textContent = `Original sign-in authorization: ${pending.includeSession ? "included" : "not included"}.`;
    element("pending-media").replaceChildren(...pending.capture.media.map((media) => {
      const item = document.createElement("li");
      item.textContent = media.display_name;
      return item;
    }));
  }
}

function blockPendingEdit() {
  if (scanning) {
    renderControls();
    status("Wait for the page scan to finish.");
    return true;
  }
  if (!pending && !controller && !credentials.locked) return false;
  renderControls();
  status(pending || controller ? "Confirm the original handoff's result before changing its selection, sign-in authorization or connection."
    : "Check the original sign-in update result before changing the mode or connection.");
  return true;
}

async function credentialAction(action) {
  if (scanning || pending || controller || credentials.busy) return;
  const operation = action();
  renderControls();
  await operation;
  renderControls();
}

await chrome.storage.session.setAccessLevel({ accessLevel: "TRUSTED_CONTEXTS" });
pairing = (await chrome.storage.session.get("pairing")).pairing;
if (pairing?.expires_at_ms <= Date.now()) {
  await chrome.storage.session.remove("pairing");
  pairing = undefined;
}
if (pairing) status("Connected for this browser session. Scan the current page.");
await credentials.restore();
if (credentials.pending) {
  mode = "credentials";
  await credentials.inspect(credentials.pending.token);
  status("Check the original sign-in update result. Reopening does not submit another update.");
}
renderControls();
chrome.permissions.onAdded.addListener(refreshPermissions);
chrome.permissions.onRemoved.addListener(refreshPermissions);

element("mode").addEventListener("change", async () => {
  if (blockPendingEdit()) return;
  mode = element("mode").value === "credentials" ? "credentials" : "media";
  renderControls();
  status(mode === "credentials" ? "Site sign-in mode. Review the displayed Trove target before updating."
    : "Media capture mode. Scan or continue your file selection.");
  if (mode === "credentials") await credentialAction(() => credentials.inspect(pairing?.token));
});

element("update-credentials").addEventListener("click", async () => {
  if (mode !== "credentials") return;
  await credentialAction(() => credentials.update());
});
element("check-credentials").addEventListener("click", async () => {
  if (mode !== "credentials") return;
  await credentialAction(() => credentials.check());
});

element("connect-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (blockPendingEdit()) return;
  const token = element("token").value.trim();
  if (token.length < 32 || token.length > 256 || /\s/.test(token)) { status("Enter a valid connection code."); return; }
  pairing = { token, expires_at_ms: Date.now() + 3_600_000 };
  credentials.disconnect();
  renderControls();
  await chrome.storage.session.set({ pairing });
  element("token").value = "";
  status("Connection code saved in memory for one hour or until this browser closes.");
  if (mode === "credentials") await credentialAction(() => credentials.inspect(token));
});

element("forget").addEventListener("click", async () => {
  if (blockPendingEdit()) return;
  pairing = undefined;
  pending = undefined;
  receipt = undefined;
  credentials.disconnect();
  element("revoke").disabled = true;
  renderControls();
  await chrome.storage.session.remove("pairing");
  renderControls();
  status("Disconnected. Existing host tasks must be checked in Trove.");
});

element("copy-receipt").addEventListener("click", async () => {
  if (scanning || controller || pending || credentials.locked || mode !== "media" || !receipt) return;
  const current = receipt;
  const text = element("receipt-details").value;
  if (text !== JSON.stringify(current, null, 2)) return;
  try {
    await navigator.clipboard.writeText(text);
    if (receipt === current) status("Receipt copied.");
  } catch {
    if (receipt === current) status("Could not copy. Select the receipt text and copy it.");
  }
});

element("scan").addEventListener("click", async () => {
  if (blockPendingEdit() || mode !== "media") return;
  scanning = true;
  renderControls();
  try {
    const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
    if (!tab?.id || !tab.url) throw new Error("Open a regular web page first.");
    const scanner = scannerFor(tab.url);
    const [result] = await chrome.scripting.executeScript({ target: { tabId: tab.id }, func: scanner });
    // Replace the snapshot and its selection together before any further await.
    snapshot = result.result;
    tabId = tab.id;
    pending = undefined;
    element("media").replaceChildren();
    for (const [index, media] of snapshot.media.entries()) {
      const label = document.createElement("label");
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.value = String(index);
      label.append(checkbox, document.createTextNode(` ${media.display_name}`));
      element("media").append(label);
    }
    renderControls();
    await refreshMediaPermission();
    status(snapshot.media.length ? "Choose files to send." : "No complete media URLs found. Streaming playlists and blob media need a site provider.");
  } catch { status("Could not scan this page. Open a regular web page and try again."); }
  finally { scanning = false; renderControls(); }
});

element("session").addEventListener("change", async () => {
  if (blockPendingEdit() || mode !== "media") return;
  if (!element("session").checked) return;
  if (!snapshot) { element("session").checked = false; status("Scan the page first."); return; }
  try {
    if (mediaPermission === null) throw new Error();
    const granted = mediaPermission || await chrome.permissions.request(sitePermissionRequest());
    if (blockPendingEdit() || mode !== "media") return;
    if (!granted) { element("session").checked = false; status("Cookie permission was not granted."); }
    else { mediaPermission = true; status("Sign-in access is already authorized. Cookies are read only when you Send."); }
  } catch {
    if (blockPendingEdit() || mode !== "media") return;
    element("session").checked = false;
    status("Cookie permission is unavailable for this page.");
  }
});

element("media").addEventListener("change", () => { blockPendingEdit(); });


element("send").addEventListener("click", async () => {
  if (scanning || controller || credentials.locked || mode !== "media") return;
  controller = new AbortController();
  receipt = undefined;
  renderControls();
  try {
    if (!pairing || pairing.expires_at_ms <= Date.now()) throw new Error("Reconnect to the helper first.");
    if (!pending) {
      const tab = await chrome.tabs.get(tabId);
      if (snapshot.provider ? tab.url !== snapshot.url : networkUrl(tab.url).href !== networkUrl(snapshot.url).href) throw new Error("The page changed. Scan it again.");
      const selection = [...element("media").querySelectorAll("input:checked")].map((input) => Number(input.value));
      const chosen = selection.map((index) => snapshot.media[index]);
      const includeSession = element("session").checked;
      if (!chosen.length) throw new Error("Choose at least one file.");
      const headers = await captureHeaders(chrome, snapshot, chosen, tabId, includeSession);
      pending = { capture: preparePageCapture(snapshot, chosen, headers, crypto.randomUUID(), Date.now()),
        selection, includeSession };
      renderControls();
    }
    controller.signal.throwIfAborted();
    status("Sending the displayed original selection and sign-in authorization…");
    receipt = validatedReceipt(await submitCapture(pending.capture, pairing.token, AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)])));
    status(receipt.state === "accepted" ? "Handoff received. It expires in five minutes; this does not mean a download is complete."
      : receipt.state === "claimed" ? "The host already claimed this handoff. Check its task status in Trove."
      : "This handoff was removed.");
    pending = undefined;
  } catch (error) {
    status(error.name === "AbortError" || error.name === "TimeoutError"
      ? "Sending stopped; acceptance may be unknown. Retry the same handoff or check Trove."
      : error instanceof TypeError ? "Could not reach the helper. Retrying sends the same handoff ID." : error.message);
  } finally {
    controller = undefined;
    renderControls();
  }
});

element("cancel").addEventListener("click", () => controller?.abort());
element("revoke").addEventListener("click", async () => {
  if (blockPendingEdit() || mode !== "media") return;
  if (!receipt || !pairing) return;
  const current = receipt;
  try {
    const response = await fetch(`${ENDPOINT}/${current.capture_id}`, {
      method: "DELETE", redirect: "error", credentials: "omit", cache: "no-store", signal: AbortSignal.timeout(15_000),
      headers: { authorization: `Bearer ${pairing.token}` }
    });
    await response.body?.cancel();
    if (response.status !== 204) throw new Error();
    if (receipt !== current) return;
    receipt = { ...current, state: "revoked" };
    renderControls();
    status("Pending handoff removed. This does not cancel an already claimed host task.");
  } catch {
    if (receipt === current) status("The handoff may already be claimed or expired. Check Trove before retrying.");
  }
});
