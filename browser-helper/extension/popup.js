import { networkUrl } from "./protocol.js";
import { CredentialFlow } from "./credential-flow.js";
import { credentialPermissions } from "./credential-rules.js";
import { sitePermissionRequest } from "./site-permissions.js";
import { captureHeaders, scannerFor } from "./page-capture.js";
import { CaptureQueue, ISSUES, MAX_HANDOFFS, prepareHandoffs } from "./capture-queue.js";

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
let queue, ready = false, expiryTimer, expiryAt;
let mediaPermission = null, permissionRevision = 0;
const credentials = new CredentialFlow();
const labelFor = (entry) => entry.provider === "browser" ? `File ${entry.selection[0] + 1}`
  : `${entry.provider} selection (${entry.selection.length} choices)`;

function armExpiry() {
  const next = ready && !queue.storageFailed ? queue.nextExpiry : Infinity;
  if (expiryTimer !== undefined && next === expiryAt) return;
  clearTimeout(expiryTimer);
  expiryTimer = undefined;
  expiryAt = next;
  if (!Number.isFinite(next)) return;
  const expire = async () => {
    if (controller || queue.busy) { expiryTimer = setTimeout(expire, 200); return; }
    expiryTimer = undefined;
    try { await queue.expire(); }
    catch { status("Could not clear expired handoff material. Reopen the popup before continuing."); }
  };
  expiryTimer = setTimeout(expire, Math.max(50, next - Date.now()));
}

function renderQueue(entries, busy) {
  element("queue").hidden = !entries.length;
  element("clear-expired").disabled = busy || credentials.locked || mode !== "media" || !entries.some((entry) => entry.expired);
  const count = (state) => entries.filter((entry) => entry.state === state).length;
  element("queue-summary").textContent = `${count("accepted")} accepted · ${count("claimed")} claimed · ${count("unknown")} unconfirmed · ${count("unsent")} not sent · ${count("removed") + count("revoked")} removed`;
  element("handoffs").replaceChildren(...entries.map((entry) => {
    const row = document.createElement("li");
    const title = document.createElement("p");
    title.textContent = `${labelFor(entry)} · ${entry.state}${entry.expired ? " · expired" : ""}`;
    const reference = document.createElement("p");
    reference.className = "detail";
    reference.textContent = `${entry.id} · Original sign-in authorization: ${entry.includeSession ? "included" : "not included"}.`;
    row.append(title, reference);
    if (entry.issue) {
      const issue = document.createElement("p");
      issue.className = "detail";
      issue.textContent = ISSUES[entry.issue];
      row.append(issue);
    }
    if (!entry.expired && ["unsent", "unknown", "accepted"].includes(entry.state)) {
      const remove = document.createElement("button");
      remove.type = "button";
      remove.textContent = entry.removePending ? "Retry Remove" : entry.state === "unsent" ? "Remove unsent file" : "Remove pending handoff";
      remove.disabled = busy || credentials.locked || mode !== "media";
      remove.addEventListener("click", () => removeHandoff(entry.id));
      row.append(remove);
    }
    return row;
  }));
}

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

function renderControls() {
  const entries = queue?.entries ?? [];
  const unresolved = entries.filter((entry) => !entry.expired && (["unsent", "unknown"].includes(entry.state) || entry.removePending));
  pending = unresolved.length ? { selection: unresolved.flatMap((entry) => entry.selection),
    includeSession: unresolved[0].includeSession, names: unresolved.flatMap((entry) => entry.names.length ? entry.names : [labelFor(entry)]) } : undefined;
  const busy = !ready || scanning || Boolean(controller) || credentials.busy || queue?.busy || queue?.storageFailed;
  const locked = busy || Boolean(pending) || credentials.locked;
  for (const id of ["forget", "token", "connect"]) element(id).disabled = locked || entries.some((entry) => !entry.expired);
  element("mode").disabled = locked;
  for (const id of ["scan", "session"]) element(id).disabled = locked || mode !== "media";
  if (snapshot && mediaPermission === null) element("session").disabled = true;
  for (const checkbox of element("media").querySelectorAll("input")) {
    checkbox.disabled = locked || mode !== "media";
    if (pending) checkbox.checked = pending.selection.includes(Number(checkbox.value));
  }
  element("send").disabled = busy || credentials.locked || mode !== "media" || (!pending && !snapshot?.media.length)
    || unresolved.some((entry) => entry.removePending);
  element("send").textContent = unresolved.some((entry) => entry.state === "unknown") ? "Retry original handoff"
    : pending ? "Send remaining files" : "Send selected files";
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
    element("pending-media").replaceChildren(...pending.names.map((name) => {
      const item = document.createElement("li");
      item.textContent = name;
      return item;
    }));
  }
  renderQueue(entries, busy);
  armExpiry();
}

function blockPendingEdit(connection = false) {
  if (!ready || queue.storageFailed || queue.busy) {
    renderControls();
    status("Reopen the popup to restore its saved handoffs before continuing.");
    return true;
  }
  if (scanning) {
    renderControls();
    status("Wait for the page scan to finish.");
    return true;
  }
  if (connection && queue.entries.some((entry) => !entry.expired)) {
    renderControls();
    status("Keep the original connection until the five-minute handoff window expires. Check tasks in Trove.");
    return true;
  }
  if (!pending && !controller && !credentials.locked) return false;
  renderControls();
  status(pending || controller ? "Confirm the original handoff's result before changing its selection, sign-in authorization or connection."
    : "Check the original sign-in update result before changing the mode or connection.");
  return true;
}

async function credentialAction(action) {
  if (!ready || queue.storageFailed || queue.busy || scanning || queue.pending || controller || credentials.busy) return;
  const operation = action();
  renderControls();
  await operation;
  renderControls();
}

renderControls();
// One popup owns the browser-session journal until its document is destroyed.
// In-flight storage checkpoints must not race a second window's restored queue.
await new Promise((initialized) => {
  void navigator.locks.request("trove-capture-popup", { ifAvailable: true }, async (lock) => {
    if (!lock) {
      status("Another Trove popup is open. Use it or close it, then reopen this popup.");
      initialized();
      return;
    }
    await chrome.storage.session.setAccessLevel({ accessLevel: "TRUSTED_CONTEXTS" });
    pairing = (await chrome.storage.session.get("pairing")).pairing;
    if (pairing?.expires_at_ms <= Date.now()) {
      await chrome.storage.session.remove("pairing");
      pairing = undefined;
    }
    queue = new CaptureQueue({ journal: (await chrome.storage.session.get("captureQueueV1")).captureQueueV1,
      persist: (journal) => chrome.storage.session.set({ captureQueueV1: journal }), changed: renderControls });
    await queue.expire();
    receipt = queue.entries.at(-1)?.receipt;
    if (pairing) status("Connected for this browser session. Scan the current page.");
    await credentials.restore();
    if (credentials.pending && !queue.pending) {
      mode = "credentials";
      await credentials.inspect(credentials.pending.token);
      status("Check the original sign-in update result. Reopening does not submit another update.");
    } else if (queue.pending) {
      status("Original handoffs restored. Continue with the original bytes and deadline, or retry removal; acceptance is not a completed download.");
    }
    ready = true;
    renderControls();
    initialized();
    // pagehide stops local work; only document destruction releases this lock.
    await new Promise(() => window.addEventListener("pagehide", () => {
      ready = false;
      clearTimeout(expiryTimer);
      controller?.abort();
    }, { once: true }));
  }).catch(() => {
    ready = false;
    renderControls();
    status("Could not restore the protected browser-memory handoffs. Check Trove and reopen this popup; no new files were sent.");
    initialized();
  });
});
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
  if (blockPendingEdit(true)) return;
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
  if (blockPendingEdit(true)) return;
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
  if (!ready || queue.storageFailed || queue.busy || scanning || controller || pending || credentials.locked || mode !== "media" || !receipt) return;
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
  if (!ready || queue.storageFailed || queue.busy || scanning || controller || credentials.locked || mode !== "media"
      || queue.entries.some((entry) => !entry.expired && entry.removePending)) return;
  controller = new AbortController();
  receipt = undefined;
  renderControls();
  try {
    if (!pairing || pairing.expires_at_ms <= Date.now()) throw new Error("Reconnect to the helper first.");
    if (!queue.pending) {
      if (!snapshot) throw new Error("Scan the current page first.");
      const tab = await chrome.tabs.get(tabId);
      if (snapshot.provider ? tab.url !== snapshot.url : networkUrl(tab.url).href !== networkUrl(snapshot.url).href) throw new Error("The page changed. Scan it again.");
      const selection = [...element("media").querySelectorAll("input:checked")].map((input) => Number(input.value));
      const chosen = selection.map((index) => snapshot.media[index]);
      const includeSession = element("session").checked;
      if (!chosen.length) throw new Error("Choose at least one file.");
      if (queue.entries.length + (snapshot.provider ? 1 : chosen.length) > MAX_HANDOFFS) {
        throw new Error("The queue holds at most 32 entries. Clear expired records or select fewer files.");
      }
      const headers = await captureHeaders(chrome, snapshot, chosen, tabId, includeSession);
      controller.signal.throwIfAborted();
      await queue.enqueue(prepareHandoffs(snapshot, selection, headers, includeSession));
    }
    controller.signal.throwIfAborted();
    status("Sending the displayed original selection and sign-in authorization…");
    await queue.send(pairing, controller.signal);
    receipt = queue.entries.at(-1)?.receipt;
    const failed = queue.entries.find((entry) => !entry.expired && entry.issue);
    status(failed ? `${labelFor(failed)}: ${ISSUES[failed.issue]} Earlier results and unsent files remain listed.`
      : "Handoff results are listed below. Acceptance does not mean a download is complete; check task progress in Trove.");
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
async function removeHandoff(id) {
  if (!ready || queue.storageFailed || queue.busy || scanning || controller || credentials.locked || mode !== "media") return;
  controller = new AbortController();
  renderControls();
  try {
    await queue.remove(id, pairing, controller.signal);
    if (receipt?.capture_id === id) receipt = queue.entries.find((entry) => entry.id === id)?.receipt;
    const entry = queue.entries.find((entry) => entry.id === id);
    status(entry?.issue ? ISSUES[entry.issue] : "Removal results are listed per handoff. Cancel already claimed tasks in Trove.");
  } catch (error) { status(error.message); }
  finally {
    controller = undefined;
    renderControls();
  }
}
element("revoke").addEventListener("click", async () => {
  if (receipt?.state === "accepted") await removeHandoff(receipt.capture_id);
});
element("clear-expired").addEventListener("click", async () => {
  if (!ready || queue.storageFailed || queue.busy || scanning || controller || credentials.locked || mode !== "media") return;
  try {
    await queue.clearExpired();
    if (receipt && !queue.entries.some((entry) => entry.id === receipt.capture_id)) receipt = undefined;
    status("Expired local records cleared. This does not cancel tasks or confirm unknown results; check Trove.");
  } catch (error) { status(error.message); }
  renderControls();
});
