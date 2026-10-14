import { ExpiredCredentialStatus, validateCredentialStatus } from "./account-status.js";

const unavailableMessages = new Map([
  ["unavailable", "Account status is unavailable. Open Trove on this computer."],
  ["disconnected", "Trove is disconnected. Current account status is unavailable."],
  ["stale", "Account status expired. Waiting for a fresh update from Trove."],
  ["closed", "Trove stopped reporting account status."],
  ["invalid", "Trove sent an unsupported account status. Current status is unavailable."]
]);

export function renderAccountStatusUnavailable(document, reason = "unavailable") {
  const availability = document.getElementById("account-status-availability");
  availability.textContent = "Unavailable";
  availability.dataset.tone = "neutral";
  document.getElementById("account-status-message").textContent = unavailableMessages.get(reason) ?? unavailableMessages.get("unavailable");
  document.getElementById("account-status-list").replaceChildren();
}

const collectionLabels = new Map([
  ["disabled", ["Off", "neutral"]], ["starting", ["Starting", "pending"]], ["observing", ["Watching for changes", "neutral"]],
  ["collecting", ["Collecting", "pending"]], ["writing", ["Saving locally", "pending"]], ["saved", ["Saved", "positive"]],
  ["conflict", ["Conflict", "attention"]], ["deleted", ["Deleted", "attention"]], ["bootstrapping", ["Loading", "pending"]],
  ["permission_required", ["Site permission required", "attention"]], ["page_changed", ["Bound page changed", "attention"]],
  ["page_not_found", ["Bound tab unavailable", "attention"]], ["unavailable", ["Unavailable", "attention"]],
  ["retry_waiting", ["Waiting to reconnect", "pending"]], ["rejected", ["Rejected", "attention"]],
  ["unconfirmed", ["Save result unknown", "attention"]], ["closed", ["Stopped", "neutral"]]
]);
const phaseLabels = new Map([["missing", "Not saved"], ["ready", "Saved"], ["conflict", "Conflict"], ["deleted", "Deleted"], ["bootstrapping", "Loading"]]);
const syncLabels = new Map([["local_only", "Local only"], ["pending", "Pending"], ["synchronized", "Synchronized"], ["bootstrapping", "Loading"], ["permission_denied", "Permission denied"]]);
const deliveryLabels = new Map([["pending", ["Pending", "pending"]], ["confirmed", ["Confirmed", "positive"]],
  ["denied", ["Denied", "attention"]], ["bootstrapping", ["Loading", "pending"]]]);
const errorLabels = new Map([["invalid_argument", "Invalid request"], ["not_found", "Not found"], ["permission_denied", "Permission denied"],
  ["resource_exhausted", "Capacity exceeded"], ["failed_precondition", "Action required"], ["conflict", "Conflict"], ["canceled", "Cancelled"],
  ["deadline_exceeded", "Deadline exceeded"], ["unavailable", "Unavailable"], ["unauthenticated", "Authorization required"],
  ["data_loss", "Data error"], ["internal", "Internal error"], ["unknown", "Unknown result"]]);

function element(document, tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function badge(document, [label, tone]) {
  const node = element(document, "span", label, "status-badge");
  node.dataset.tone = tone;
  return node;
}

function fact(document, label, value) {
  const row = element(document, "div", undefined, "account-fact");
  const detail = element(document, "dd");
  detail.append(typeof value === "string" ? element(document, "span", value) : value);
  row.append(element(document, "dt", label), detail);
  return row;
}

function card(document, binding) {
  const article = element(document, "article", undefined, "account-card");
  article.append(element(document, "h3", binding.label || binding.account_id),
    element(document, "p", `${binding.provider} · ${binding.account_id}`, "account-identity"));
  const facts = element(document, "dl", undefined, "account-facts");
  const local = binding.saved ? `Saved · revision ${binding.credential_revision}`
    : `${phaseLabels.get(binding.phase)}${binding.phase === "missing" ? "" : ` · revision ${binding.credential_revision}`}`;
  facts.append(fact(document, "Collection", badge(document, collectionLabels.get(binding.collection))),
    fact(document, "On this device", local), fact(document, "Device sync", syncLabels.get(binding.sync)),
    fact(document, "Website sign-in", badge(document, ["Unverified", "neutral"])));
  article.append(facts);
  if (binding.collection_error) article.append(element(document, "p", errorLabels.get(binding.collection_error), "detail"));
  if (!binding.enabled) article.append(element(document, "p", "Automatic collection is off for this account.", "detail"));
  article.append(element(document, "h4", "Sync by device", "account-sync-title"));
  if (!binding.members.length) article.append(element(document, "p", "No device delivery status is available.", "detail"));
  else {
    const list = element(document, "ul", undefined, "account-sync-list");
    for (const member of binding.members) {
      const row = element(document, "li", undefined, "account-sync-target");
      row.append(element(document, "span", member.peer_id), badge(document, deliveryLabels.get(member.delivery)));
      const detail = member.delivery === "confirmed" ? `Confirmed current revision ${member.confirmed_revision}`
        : `Current local revision ${binding.credential_revision} · ${member.delivery === "denied" ? "delivery denied"
          : member.delivery === "bootstrapping" ? "loading delivery state" : "awaiting confirmation"}`;
      const phase = member.current_phase === "conflict" ? " · Conflict version"
        : member.current_phase === "deleted" ? " · Deletion" : "";
      row.append(element(document, "span", `${detail}${phase}`, "account-sync-detail"));
      list.append(row);
    }
    article.append(list);
  }
  return article;
}

// Only the complete validated Rust projection can create account cards. Invalid,
// disconnected and expired views always replace (rather than retain) old cards.
export function renderAccountStatus(document, view, now = Date.now()) {
  try {
    if (!view || typeof view !== "object" || Array.isArray(view) || Object.keys(view).length !== 2
        || !Object.hasOwn(view, "availability") || !Object.hasOwn(view, "frame")) throw new Error();
    if (view.frame === null) {
      if (!unavailableMessages.has(view.availability)) throw new Error();
      renderAccountStatusUnavailable(document, view.availability);
      return null;
    }
    const frame = validateCredentialStatus(view.frame, view.frame?.browser_id, now);
    if (frame.host_state !== view.availability) throw new Error();
    if (frame.host_state !== "live") {
      renderAccountStatusUnavailable(document, frame.host_state);
      if (frame.failure) document.getElementById("account-status-message").textContent += ` ${errorLabels.get(frame.failure)}.`;
      return null;
    }
    const availability = document.getElementById("account-status-availability");
    availability.textContent = "Live";
    availability.dataset.tone = "neutral";
    document.getElementById("account-status-message").textContent = frame.bindings.length
      ? `Trove reports ${frame.bindings.length} account${frame.bindings.length === 1 ? "" : "s"} for this browser.`
      : "No accounts are bound to this browser. Choose an account and page in Trove.";
    document.getElementById("account-status-list").replaceChildren(...frame.bindings.map((binding) => card(document, binding)));
    return frame.expires_at_ms;
  } catch (error) {
    renderAccountStatusUnavailable(document, error instanceof ExpiredCredentialStatus ? "stale" : "invalid");
    return null;
  }
}

export function observeAccountStatus(document, runtime, {
  now = Date.now, schedule = (...args) => globalThis.setTimeout(...args), unschedule = (...args) => globalThis.clearTimeout(...args)
} = {}) {
  let stopped = false, poll, expiry, pending;
  function unavailable(reason) {
    unschedule(expiry);
    expiry = undefined;
    renderAccountStatusUnavailable(document, reason);
  }
  async function refresh() {
    if (stopped) return;
    pending = schedule(() => { if (!stopped) unavailable("disconnected"); }, 2000);
    try {
      const result = await runtime.sendMessage({ type: "native_status" });
      if (stopped) return;
      unschedule(expiry);
      expiry = undefined;
      const expires = result?.connected === true ? renderAccountStatus(document, result.credential_status, now()) : (unavailable("disconnected"), null);
      if (expires !== null) expiry = schedule(() => { if (!stopped) unavailable("stale"); }, Math.max(0, expires - now()));
    } catch { if (!stopped) unavailable("disconnected"); }
    finally {
      unschedule(pending);
      pending = undefined;
      if (!stopped) poll = schedule(() => { void refresh(); }, 1000);
    }
  }
  renderAccountStatusUnavailable(document);
  void refresh();
  return () => {
    stopped = true;
    for (const timer of [poll, expiry, pending]) unschedule(timer);
  };
}
