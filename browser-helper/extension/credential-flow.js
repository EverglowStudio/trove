import { uuidv7 } from "./uuidv7.js";
import { boundedJson } from "./protocol.js";
import { CredentialError, exact, fail, time, uuid } from "./credential-values.js";
import { credentialStore } from "./credential-cookies.js";
import { credentialPermissions } from "./credential-rules.js";
import { sitePermissionRequest } from "./site-permissions.js";
import { collectCredentialMaterials, credentialTab, prepareSessionRefresh, validateCredentialTarget } from "./credentials.js";

const ENDPOINT = "http://127.0.0.1:19281/v1/browser";
export const CREDENTIAL_PENDING_KEY = "credentialPending";
const CODES = new Set(["invalid_argument", "not_found", "permission_denied", "resource_exhausted",
  "failed_precondition", "conflict", "canceled", "deadline_exceeded", "unavailable",
  "unauthenticated", "data_loss", "internal", "unknown"]);
const terminal = (receipt) => ["updated", "rejected", "cancelled"].includes(receipt?.outcome.state);
const validToken = (token) => typeof token === "string" && token.length >= 32 && token.length <= 256 && !/\s/.test(token);
const revision = (value, minimum = 0n) => typeof value === "string" && value.length >= 1 && value.length <= 20
  && !/[^0-9]/.test(value) && (value === "0" || value[0] !== "0")
  && BigInt(value) >= minimum && BigInt(value) <= 18446744073709551615n;

export function validateCredentialPending(value) {
  if (!exact(value, ["request_id", "session_id", "expires_at_ms", "token"])
      || !uuid(value.request_id) || !uuid(value.session_id) || !time(value.expires_at_ms) || !validToken(value.token)) {
    fail("The saved update reference is invalid. Request a new authorization in Trove.");
  }
  return Object.freeze({ ...value });
}

export function validateCredentialReceipt(value, pending) {
  validateCredentialPending(pending);
  if (!exact(value, ["version", "request_id", "session_id", "expires_at_ms", "outcome"])
      || value.version !== 1 || value.request_id !== pending.request_id || value.session_id !== pending.session_id
      || !time(value.expires_at_ms) || value.expires_at_ms > pending.expires_at_ms) {
    fail("Invalid update receipt. Check the original result; do not send another update.");
  }
  const outcome = value.outcome;
  const state = outcome?.state;
  const valid = ["accepted", "writing", "cancelled"].includes(state) ? exact(outcome, ["state"])
    : state === "updated" ? exact(outcome, ["state", "credential_revision"]) && revision(outcome.credential_revision)
    : ["rejected", "unconfirmed"].includes(state) ? exact(outcome, ["state", "code"]) && CODES.has(outcome.code) : false;
  if (!valid) fail("Invalid update outcome. Check the original result; do not send another update.");
  return Object.freeze({ ...value, outcome: Object.freeze({ ...outcome }) });
}

function receiptMessage(receipt) {
  const outcome = receipt.outcome;
  switch (outcome.state) {
    case "accepted": return "Update accepted; saving has not finished. Check update result.";
    case "writing": return "Trove is saving this update. Check update result.";
    case "updated": return `Sign-in saved (credential revision ${outcome.credential_revision}). This does not verify a valid site login. Authorize again in Trove for another update.`;
    case "rejected": return `Update rejected (${outcome.code}). Request a new authorization in Trove.`;
    case "unconfirmed": return `Saving is unconfirmed (${outcome.code}). Only check this original result; do not submit again.`;
    case "cancelled": return "Update cancelled before writing. Request a new authorization in Trove.";
  }
}

async function activeTab(collection) {
  const tabs = await chrome.tabs.query({ active: true, currentWindow: true });
  if (!Array.isArray(tabs) || tabs.length !== 1) fail("The current tab is unavailable or ambiguous.");
  return credentialTab(tabs[0], collection);
}

async function sameTab(expected, collection) {
  const current = await activeTab(collection);
  if (current.id !== expected.id || current.url !== expected.url) {
    fail("The current tab changed. Select Update site sign-in again before updating.");
  }
}

function requestOptions(token, method) {
  if (!validToken(token)) fail("Connect to the local helper first.");
  return { method, redirect: "error", credentials: "omit", cache: "no-store", signal: AbortSignal.timeout(15_000),
    headers: { authorization: `Bearer ${token}` } };
}

// This observer retains no cookie/payload. A persisted reference also prevents a
// popup reopen from creating another request in the same authorization session.
export class CredentialFlow {
  target;
  tab;
  pending;
  receipt;
  busy = false;
  permissionGranted = null;
  unknown = false;
  message = "Select Update site sign-in to see the exact Trove target before granting site access.";
  #token;
  #restored = false;
  #permissionRevision = 0;

  get locked() {
    return this.busy || this.#lockedPending();
  }

  get canUpdate() {
    return Boolean(this.#restored && !this.locked && this.permissionGranted !== null
      && this.target?.expires_at_ms > Date.now() && this.tab
      && this.pending?.session_id !== this.target.session_id);
  }

  async refreshPermission() {
    const revision = ++this.#permissionRevision;
    const target = this.target, tab = this.tab;
    this.permissionGranted = null;
    if (!target || !tab) return;
    const granted = await chrome.permissions.contains(credentialPermissions(target.collection, tab.origin));
    if (revision === this.#permissionRevision && target === this.target && tab === this.tab) {
      this.permissionGranted = granted;
    }
  }

  async #run(operation) {
    if (this.busy) fail("Wait for the current sign-in operation.");
    this.busy = true;
    try { return await operation(); }
    catch (error) {
      this.message = error instanceof CredentialError ? error.message
        : this.pending ? "The result is unconfirmed. Check the original update result; do not send again."
        : "Could not read the local helper or current tab. Reopen sign-in mode to try again.";
    } finally { this.busy = false; }
  }

  async restore() {
    return this.#run(async () => {
      this.#restored = false;
      try {
        const value = (await chrome.storage.session.get(CREDENTIAL_PENDING_KEY))[CREDENTIAL_PENDING_KEY];
        this.pending = value === undefined ? undefined : validateCredentialPending(value);
        this.#restored = true;
      } catch {
        fail("Could not restore the original update reference. Reopen this popup before updating.");
      }
      if (this.pending) this.message = "An earlier update has a saved request reference. Check its original result; no cookies will be read or resent.";
    });
  }

  async inspect(token) {
    return this.#run(async () => {
      this.target = undefined;
      this.tab = undefined;
      this.#token = undefined;
      if (!this.#restored) fail("Reopen this popup to restore its original update reference before connecting a sign-in target.");
      const response = await fetch(`${ENDPOINT}/credential-target`, requestOptions(token, "GET"));
      if (response.status !== 200) {
        await response.body?.cancel();
        fail([404, 405].includes(response.status) ? "This helper has no sign-in target. Media capture remains available in Media capture mode."
          : "The helper could not authorize a sign-in target. Request a new authorization in Trove.");
      }
      const target = validateCredentialTarget(await boundedJson(response));
      if (this.pending && this.pending.session_id !== target.session_id && this.#lockedPending()) {
        fail("Check the earlier update result before connecting to another sign-in target.");
      }
      this.target = target;
      this.#token = token;
      if (this.pending?.session_id === target.session_id) {
        this.message = this.receipt ? receiptMessage(this.receipt) : "This authorization already has a request. Check its original result.";
        return;
      }
      this.tab = await activeTab(target.collection);
      await this.refreshPermission();
      this.message = "Review the account, provider, node and current site. Update reads this tab’s site session after cookie permission.";
    });
  }

  #lockedPending() {
    return Boolean(this.pending && !terminal(this.receipt) && !this.unknown && this.pending.expires_at_ms > Date.now());
  }

  async update() {
    if (!this.canUpdate) {
      this.message = "Inspect a new Trove authorization before updating. An existing request can only be queried.";
      return;
    }
    const target = this.target;
    const tab = this.tab;
    const token = this.#token;
    return this.#run(async () => {
      validateCredentialTarget(target);
      // Inspect/permission events check contains before enabling the click. If a
      // grant is needed, keep request as the first async API in that gesture.
      const permission = credentialPermissions(target.collection, tab.origin);
      const granted = this.permissionGranted || await chrome.permissions.request(sitePermissionRequest());
      if (!granted) fail("Site cookie permission was not granted. No update was sent.");
      await sameTab(tab, target.collection);
      const requestId = uuidv7();
      const expiresAt = Math.min(Date.now() + 300000, target.expires_at_ms);
      const checked = async (operation) => {
        if (Date.now() >= expiresAt) fail("The sign-in authorization expired.", "credential_target");
        await sameTab(tab, target.collection);
        if (!await chrome.permissions.contains(permission)) fail("Site permission was removed. No update was sent.");
        const value = await operation();
        if (Date.now() >= expiresAt) fail("The sign-in authorization expired.", "credential_target");
        await sameTab(tab, target.collection);
        if (!await chrome.permissions.contains(permission)) fail("Site permission was removed. No update was sent.");
        return value;
      };
      const { materials, storeId } = await collectCredentialMaterials(chrome, tab, target.collection, navigator.userAgent,
        { checked, requestId, expiresAt, provider: target.provider });
      await sameTab(tab, target.collection);
      const payload = prepareSessionRefresh(target, tab.origin, materials, requestId);
      // Use the authorization deadline for queries, not the shorter capture window.
      const reference = validateCredentialPending({ request_id: payload.request_id, session_id: target.session_id,
        expires_at_ms: target.expires_at_ms, token });
      this.pending = reference;
      this.receipt = undefined;
      this.unknown = false;
      await chrome.storage.session.set({ [CREDENTIAL_PENDING_KEY]: reference });
      await sameTab(tab, target.collection);
      if (credentialStore(await chrome.cookies.getAllCookieStores(), tab.id) !== storeId) fail("The tab's cookie store changed. No update was sent; check the original reference before authorizing again.");
      if (payload.expires_at_ms <= Date.now()) fail("The captured sign-in expired before sending. Request a new authorization in Trove.");
      const options = requestOptions(token, "POST");
      const response = await fetch(`${ENDPOINT}/credentials`, { ...options,
        headers: { ...options.headers, "content-type": "application/json" }, body: JSON.stringify(payload) });
      if (response.status !== 202) {
        await response.body?.cancel();
        fail("The update result is unconfirmed. Check this original request; do not submit again.");
      }
      this.receipt = validateCredentialReceipt(await boundedJson(response), reference);
      this.message = receiptMessage(this.receipt);
    });
  }

  async check() {
    if (!this.pending) return;
    if (this.target && this.target.session_id !== this.pending.session_id) {
      this.message = "The saved receipt belongs to an earlier authorization. Reopen the popup to check that original request.";
      return;
    }
    return this.#run(async () => {
      const reference = this.pending;
      if (reference.expires_at_ms <= Date.now()) {
        this.unknown = true;
        fail("The original authorization expired. Check Trove and request a new authorization; this update will not be resent.");
      }
      const response = await fetch(`${ENDPOINT}/credentials/${reference.request_id}`, requestOptions(reference.token, "GET"));
      if (![200, 202].includes(response.status)) {
        await response.body?.cancel();
        if ([401, 403, 404, 410].includes(response.status)) this.unknown = true;
        fail("The original receipt is unavailable; the update result is unknown. Check Trove and explicitly authorize again. No update was resent.");
      }
      this.receipt = validateCredentialReceipt(await boundedJson(response), reference);
      this.unknown = false;
      this.message = receiptMessage(this.receipt);
    });
  }

  disconnect() {
    if (this.locked) return;
    this.target = undefined;
    this.tab = undefined;
    this.#token = undefined;
    // Keep the reference until another session is explicitly updated. Disconnect
    // must not turn an old authorization into permission to send a second request.
    this.message = "Connect with a new authorization from Trove to update site sign-in.";
  }
}
