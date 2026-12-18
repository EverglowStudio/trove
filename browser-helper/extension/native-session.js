import { MAX_CAPTURE_BYTES, networkUrl, pageUrl } from "./protocol.js";
import { captureHeaders, preparePageCapture, scannerFor } from "./page-capture.js";
import { MAX_SELECTED_CAPTURE_BYTES, selectNativeMedia, validateMediaSelection } from "./native-selection.js";
import { collectCredentialMaterials, credentialErrorCode, credentialStore, credentialTab, prepareSessionRefresh,
  validateCredentialTarget } from "./credentials.js";
import { credentialPermissions, validateCollection, validateRuleRef } from "./credential-rules.js";
import { immutable } from "./credential-values.js";
import { usesRequestWatch, validChromeDocumentId } from "./credential-requests.js";
import { CredentialWatch, validateWatchBindings } from "./credential-watch.js";

export const NATIVE_HOST = "com.everglow.trove.browser";
export const MAX_CONTROL_BYTES = 32 * 1024;
export const MAX_NATIVE_BYTES = 557_056;
export const MAX_REQUESTS = 128;
export const MAX_TABS = 128;
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const bytes = (value) => new TextEncoder().encode(JSON.stringify(value)).length;
const exact = (value, fields) => value !== null && typeof value === "object" && !Array.isArray(value)
  && Object.keys(value).length === fields.length && fields.every((field) => Object.hasOwn(value, field));

export function validBrowserId(value) { return typeof value === "string" && uuid.test(value); }

class CaptureError extends Error {
  constructor(code, diagnostic = code) { super(code); this.code = code; this.diagnostic = diagnostic; }
}

export function validateNativeCommand(value, now) {
  if (bytes(value) > MAX_CONTROL_BYTES) throw new CaptureError("resource_exhausted");
  const common = ["version", "type", "request_id"];
  const fields = value?.type === "cancel" ? common
    : value?.type === "probe" ? [...common, "page_url", "expires_at_ms"]
    : value?.type === "capture" ? [...common, "page_url", "tab_id", "include_session", "expires_at_ms",
      ...(Object.hasOwn(value, "media_selection") ? ["media_selection"] : [])]
    : value?.type === "credentials" ? [...common, "page_url", "tab_id", "target", "expires_at_ms"]
    : value?.type === "credential_tabs" ? [...common, "rule_ref", "collection", "expires_at_ms"]
    : value?.type === "watch_credentials" ? [...common, "bindings", "expires_at_ms"] : [];
  if (!fields.length || !exact(value, fields)
      || value.version !== 1 || !validBrowserId(value.request_id)) throw new CaptureError("invalid_request");
  if (value.type === "cancel") return value;
  if (!Number.isSafeInteger(value.expires_at_ms) || value.expires_at_ms > now + 300_000) throw new CaptureError("invalid_request");
  if (value.expires_at_ms <= now) throw new CaptureError("expired");
  if (value.type === "credential_tabs") {
    try {
      validateRuleRef(value.rule_ref);
      validateCollection(value.collection);
      return immutable(structuredClone(value));
    } catch { throw new CaptureError("invalid_request"); }
  }
  if (value.type === "watch_credentials") {
    try { return Object.freeze({ ...value, bindings: validateWatchBindings(value.bindings) }); }
    catch { throw new CaptureError("invalid_request"); }
  }
  try {
    const parsePage = value.type === "probe" || value.type === "capture" ? pageUrl : networkUrl;
    if (typeof value.page_url !== "string" || new TextEncoder().encode(value.page_url).length > 16 * 1024
        || parsePage(value.page_url).href !== value.page_url) throw new Error();
  } catch { throw new CaptureError("invalid_request"); }
  if (value.type === "capture" && (!Number.isSafeInteger(value.tab_id) || value.tab_id < 0
      || typeof value.include_session !== "boolean")) throw new CaptureError("invalid_request");
  if (value.type === "capture") {
    try {
      return Object.freeze({ ...value, ...(value.media_selection == null ? {}
        : { media_selection: validateMediaSelection(value.media_selection) }) });
    } catch { throw new CaptureError("invalid_request"); }
  }
  if (value.type === "credentials") {
    try {
      const target = validateCredentialTarget(value.target, now);
      credentialTab({ id: value.tab_id, url: value.page_url }, value.target.collection);
      if (value.expires_at_ms > target.expires_at_ms) throw new Error();
      return Object.freeze({ ...value, target });
    } catch { throw new CaptureError("invalid_request"); }
  }
  return value;
}

// A connected native port owns at most one Chrome API chain. Closing or cancelling
// never races a promise: its actual completion releases the slot.
export class NativeSession {
  #lastFailure = null;
  #permissionPlan = null;
  #closeNotified = false;

  constructor(api, send, { now = Date.now, protocolFailure = () => {}, onClose = null, userAgent = () => navigator.userAgent } = {}) {
    this.api = api;
    this.send = send;
    this.now = now;
    this.protocolFailure = protocolFailure;
    this.onClose = typeof onClose === "function" ? onClose : null;
    this.userAgent = userAgent;
    this.active = undefined;
    this.closed = false;
    this.closedAtMs = null;
    this.seen = new Map();
    this.watch = new CredentialWatch(api, (frame) => {
      try {
        if (this.closed) return;
        if (!frame || bytes(frame) > MAX_CONTROL_BYTES) throw new Error();
        this.send(frame);
      } catch { this.failProtocol(); }
    }, { now, userAgent });
  }

  // One local category, never an error object, request identity, URL or session value.
  get lastFailure() { return this.#lastFailure ?? this.watch.lastFailure; }

  #notifyClosed(reason) {
    if (this.closedAtMs === null) this.closedAtMs = this.now();
    if (this.#closeNotified || !this.onClose) return;
    this.#closeNotified = true;
    try {
      this.onClose({ reason, at_ms: this.closedAtMs });
    } catch { /* Never let observer errors break teardown. */ }
  }

  failProtocol() {
    this.closed = true;
    this.#lastFailure = null;
    this.#permissionPlan = null;
    this.watch.clear();
    this.cancelActive();
    this.#notifyClosed("protocol_failure");
    this.protocolFailure();
  }

  get permissionPlan() {
    if (this.closed || this.#permissionPlan?.expires_at_ms <= this.now()) this.#permissionPlan = null;
    return this.#permissionPlan ? structuredClone(this.#permissionPlan) : null;
  }

  reply(requestId, result) {
    if (this.closed) return;
    const frame = { version: 1, type: "result", request_id: requestId, result };
    try {
      if (bytes(frame) > (result.type === "credential_tabs" ? MAX_CONTROL_BYTES : MAX_NATIVE_BYTES)) throw new Error();
      this.send(frame);
    } catch {
      this.failProtocol();
    }
  }

  receive(value) {
    if (this.closed) return Promise.resolve();
    if (!this.active) this.#permissionPlan = null;
    let command;
    try { command = validateNativeCommand(value, this.now()); }
    catch (error) {
      if (validBrowserId(value?.request_id) && value.request_id !== this.active?.command.request_id
          && value.request_id !== this.watch.requestId) {
        this.reply(value.request_id, { type: "error", code: error.code ?? "invalid_request" });
      }
      else {
        this.failProtocol();
      }
      return this.closed ? this.active?.done ?? Promise.resolve() : Promise.resolve();
    }
    if (command.type === "cancel") {
      this.#permissionPlan = null;
      if (this.watch.requestId === command.request_id && this.active?.command.request_id !== command.request_id) {
        this.watch.clear();
        this.reply(command.request_id, { type: "error", code: "cancelled" });
        return Promise.resolve();
      }
      if (this.active?.command.request_id === command.request_id) this.cancelActive();
      return this.active?.command.request_id === command.request_id ? this.active.done : Promise.resolve();
    }
    for (const [id, expiry] of this.seen) if (expiry <= this.now()) this.seen.delete(id);
    if (this.seen.has(command.request_id) || this.watch.requestId === command.request_id
        || this.active?.command.request_id === command.request_id) {
      // A duplicate active ID must not masquerade as its terminal result.
      this.failProtocol();
      return this.active?.done ?? Promise.resolve();
    }
    if (this.active || this.seen.size >= MAX_REQUESTS || command.type === "watch_credentials" && this.watch.requestId) {
      this.reply(command.request_id, { type: "error", code: "busy" });
      return Promise.resolve();
    }
    this.#lastFailure = null;
    this.#permissionPlan = null;
    this.seen.set(command.request_id, command.expires_at_ms);
    const task = { command, cancelled: false, done: undefined, controller: new AbortController() };
    this.active = task;
    task.done = this.run(task).then(
      (result) => this.finish(task, result),
      (error) => this.finish(task, { type: "error", code: this.terminalCode(task, error) }, error)
    );
    return task.done;
  }

  terminalCode(task, error) {
    if (task.cancelled || this.closed) return "cancelled";
    if (this.now() >= task.command.expires_at_ms) return "expired";
    return error instanceof CaptureError ? error.code : "capture_failed";
  }

  finish(task, result, error) {
    if (task.cancelled || this.closed || this.now() >= task.command.expires_at_ms) {
      result = { type: "error", code: this.terminalCode(task) };
      error = undefined;
    }
    this.#lastFailure = this.closed || result.type !== "error" ? null
      : error instanceof CaptureError ? error.diagnostic
      : credentialErrorCode(error) ?? (result.code === "capture_failed" && task.command.type === "credentials"
        ? "credential_collection" : result.code);
    if (this.closed || result.type !== "error" || result.code !== "permission_required") this.#permissionPlan = null;
    if (task.command.type === "watch_credentials" && result.type !== "watching"
        && this.watch.requestId === task.command.request_id) this.watch.clear();
    if (result.type === "error") task.observationReader?.clear();
    if (this.active === task) this.active = undefined;
    this.reply(task.command.request_id, result);
    if (result.type === "watching" && !this.closed) this.watch.activate(task.command.request_id);
  }

  guard(task) {
    if (task.cancelled || this.closed) throw new CaptureError("cancelled");
    if (this.now() >= task.command.expires_at_ms) throw new CaptureError("expired");
  }

  async checked(task, operation, diagnostic) {
    this.guard(task);
    let value;
    try { value = await operation(); }
    catch (error) {
      if (!diagnostic || error instanceof CaptureError || credentialErrorCode(error)) throw error;
      throw new CaptureError("capture_failed", diagnostic);
    }
    this.guard(task);
    return value;
  }

  async permission(task, command = task.command) {
    const origin = new URL(command.page_url).origin;
    const request = command.type === "credentials" ? credentialPermissions(command.target.collection, origin)
      : { origins: [`${origin}/*`], ...(command.include_session ? { permissions: ["cookies"] } : {}) };
    const plan = command.type === "credentials" ? { rule_ref: command.target.rule_ref, collection: command.target.collection,
      origin, tab_id: command.tab_id, expires_at_ms: command.expires_at_ms, permissions: request } : null;
    if (plan && bytes(plan) > MAX_CONTROL_BYTES) throw new CaptureError("resource_exhausted");
    if (!await this.checked(task, () => this.api.permissions.contains(request), "permission_api")) {
      this.#permissionPlan = plan;
      throw new CaptureError("permission_required");
    }
  }

  async tab(task, command = task.command) {
    let tab;
    try { tab = await this.checked(task, () => this.api.tabs.get(command.tab_id)); }
    catch (error) {
      if (error instanceof CaptureError) throw error;
      throw new CaptureError("page_not_found", "tab_lookup_api");
    }
    if (!tab || tab.incognito || tab.id !== command.tab_id) throw new CaptureError("page_not_found");
    if (tab.url !== command.page_url || tab.pendingUrl) throw new CaptureError("page_changed");
    return tab;
  }

  async captureScope(task, documentId, storeId) {
    await this.tab(task);
    await this.permission(task);
    if (storeId !== undefined && credentialStore(
      await this.checked(task, () => this.api.cookies.getAllCookieStores(), "cookie_store_api"), task.command.tab_id
    ) !== storeId) throw new CaptureError("page_changed", "cookie_store");
    // Observe the current top frame, rather than targeting an old document that
    // might no longer be active. This is a href-only check, never a second scan.
    const results = await this.checked(task, () => this.api.scripting.executeScript({
      target: { tabId: task.command.tab_id, frameIds: [0] }, injectImmediately: true,
      func: () => ({ href: location.href })
    }), "page_script_api");
    if (!Array.isArray(results) || results.length !== 1 || results[0].frameId !== 0
        || !validChromeDocumentId(results[0].documentId)) throw new CaptureError("capture_failed", "capture_result");
    if (results[0].documentId !== documentId || results[0].result?.href !== task.command.page_url) {
      throw new CaptureError("page_changed");
    }
    await this.tab(task);
    await this.permission(task);
  }

  async run(task) {
    if (task.command.type === "watch_credentials") return this.watchCredentials(task);
    if (task.command.type === "credential_tabs") return this.credentialTabs(task);
    const observationWatch = this.watch.current;
    const requestObservation = task.command.type === "credentials" && usesRequestWatch(task.command.target.collection.collector.capability);
    if (requestObservation && observationWatch?.active) task.observationReader = this.watch.credentialReader(task.command, observationWatch);
    await this.permission(task);
    if (requestObservation && !task.observationReader) {
      task.observationReader = this.watch.credentialReader(task.command, observationWatch);
    }
    const command = task.command;
    if (command.type === "probe") {
      const tabs = await this.checked(task, () => this.api.tabs.query({ url: `${new URL(command.page_url).origin}/*` }), "tab_query_api");
      const matches = tabs.filter((tab) => tab.url === command.page_url && !tab.incognito && !tab.pendingUrl);
      if (matches.length > MAX_TABS || matches.some((tab) => !Number.isSafeInteger(tab.id) || tab.id < 0
          || !Number.isSafeInteger(tab.windowId) || tab.windowId < 0)) throw new CaptureError("capture_failed", "tab_inventory");
      await this.permission(task);
      return { type: "tabs", tabs: matches.map((tab) => ({ id: tab.id, window_id: tab.windowId })) };
    }
    await this.tab(task);
    if (command.type === "credentials") return this.credentials(task);
    const results = await this.checked(task, () => this.api.scripting.executeScript({
      target: { tabId: command.tab_id, frameIds: [0] }, func: scannerFor(command.page_url)
    }), "page_script_api");
    if (!Array.isArray(results) || results.length !== 1 || results[0].frameId !== 0 || !results[0].result
        || !validChromeDocumentId(results[0].documentId)) throw new CaptureError("capture_failed", "capture_result");
    const documentId = results[0].documentId;
    const snapshot = results[0].result;
    if (snapshot.url !== command.page_url) throw new CaptureError("page_changed");
    await this.tab(task);
    await this.permission(task);
    if (!Array.isArray(snapshot.media) || snapshot.media.length > 128) throw new CaptureError("capture_failed", "capture_result");
    if (!snapshot.media.length) throw new CaptureError("no_media");
    let selected;
    try { selected = selectNativeMedia(snapshot, command.media_selection); }
    catch { throw new CaptureError("capture_failed", "capture_result"); }
    const checkScope = (storeId) => this.captureScope(task, documentId, storeId);
    await checkScope();
    const headers = await captureHeaders(this.api, snapshot, selected, command.tab_id, command.include_session,
      async (operation) => {
        const value = await this.checked(task, operation, "capture_headers");
        await this.tab(task);
        await this.permission(task);
        return value;
      }, checkScope);
    await checkScope(headers.storeId);
    const capture = preparePageCapture(snapshot, selected, headers, command.request_id, this.now());
    capture.expires_at_ms = Math.min(capture.expires_at_ms, command.expires_at_ms);
    if (capture.page.url !== command.page_url || bytes(capture) > MAX_CAPTURE_BYTES) throw new CaptureError("capture_failed", "capture_result");
    if (command.media_selection) {
      if (capture.provider !== command.media_selection.provider || capture.media.length !== 1
          || capture.media[0].url !== command.media_selection.url) throw new CaptureError("capture_failed", "capture_result");
      if (bytes(capture) > MAX_SELECTED_CAPTURE_BYTES) throw new CaptureError("resource_exhausted");
    }
    this.guard(task);
    return { type: "capture", capture };
  }

  async credentialTabs(task) {
    const { rule_ref, collection, expires_at_ms, request_id } = task.command;
    // Without the tabs permission, Chrome may omit URLs outside granted hosts.
    // Require every declared scope before treating visible tabs as an inventory.
    const pagePermissions = { origins: collection.page_scopes.map((scope) => scope.include_subdomains
      ? `https://*.${new URL(scope.origin).hostname}/*` : `${scope.origin}/*`) };
    const checkScopes = async () => {
      if (!await this.checked(task, () => this.api.permissions.contains(pagePermissions), "permission_api")) {
        throw new CaptureError("permission_required");
      }
    };
    const inventory = async () => {
      const tabs = await this.checked(task, () => this.api.tabs.query({}), "tab_query_api");
      if (!Array.isArray(tabs)) throw new CaptureError("capture_failed", "tab_inventory");
      const candidates = new Map();
      for (const tab of tabs) {
        let candidate;
        try {
          candidate = credentialTab(tab, collection);
          // Keep the original canonical page required by the Rust binding. Do
          // not silently remove a fragment, a default port or a normalization.
          if (candidate.url !== tab.url || networkUrl(tab.url).href !== tab.url) continue;
        } catch { continue; }
        const lastAccessed = Number.isFinite(tab.lastAccessed) && tab.lastAccessed >= 0 ? tab.lastAccessed : null;
        const previous = candidates.get(candidate.id);
        if (previous && (previous.page_url !== candidate.url || previous.lastAccessed !== lastAccessed)) {
          throw new CaptureError("capture_failed", "tab_inventory");
        }
        candidates.set(candidate.id, { tab_id: candidate.id, page_url: candidate.url, lastAccessed });
        if (candidates.size > MAX_TABS) throw new CaptureError("resource_exhausted", "tab_inventory");
      }
      return candidates;
    };
    const recentTab = (candidates) => {
      const tabs = [...candidates.values()];
      // A sole candidate remains eligible through Management's unique-tab path.
      // Chrome Tab.lastAccessed is epoch milliseconds, independent of window focus.
      if (tabs.length < 2 || tabs.some((tab) => tab.lastAccessed === null)) return null;
      tabs.sort((left, right) => right.lastAccessed - left.lastAccessed);
      return tabs[0].lastAccessed > tabs[1].lastAccessed ? tabs[0] : null;
    };
    await checkScopes();
    const candidates = await inventory();
    const initialRecent = recentTab(candidates);
    // Missing permission for any matching tab fails the whole inventory. A
    // partial grant must never turn an ambiguous account into a unique match.
    for (const candidate of candidates.values()) {
      await this.permission(task, { ...candidate, type: "credentials", target: { rule_ref, collection }, expires_at_ms });
    }
    for (const candidate of candidates.values()) {
      const command = { ...candidate, type: "credentials", target: { rule_ref, collection }, expires_at_ms };
      credentialTab(await this.tab(task, command), collection);
      await this.permission(task, command);
    }
    await checkScopes();
    // A full final inventory catches newly matching tabs as well as navigation.
    // Activity outside the declaration does not affect the candidate or winner checks.
    const finalCandidates = await inventory();
    const finalRecent = recentTab(finalCandidates);
    if (candidates.size !== finalCandidates.size
        || [...candidates.values()].some((candidate) => finalCandidates.get(candidate.tab_id)?.page_url !== candidate.page_url)
        || initialRecent?.tab_id !== finalRecent?.tab_id || initialRecent?.page_url !== finalRecent?.page_url
        || initialRecent?.lastAccessed !== finalRecent?.lastAccessed) {
      throw new CaptureError("page_changed");
    }
    const result = { type: "credential_tabs", tabs: [...candidates.values()].map((candidate) => ({
      tab_id: candidate.tab_id, page_url: candidate.page_url, selected: finalRecent?.tab_id === candidate.tab_id })) };
    if (bytes({ version: 1, type: "result", request_id, result }) > MAX_CONTROL_BYTES) throw new CaptureError("resource_exhausted");
    this.guard(task);
    return result;
  }

  async credentials(task) {
    const command = task.command;
    const tab = credentialTab(await this.tab(task), command.target.collection);
    const checked = async (operation, diagnostic = "credential_collection") => {
      const value = await this.checked(task, operation, diagnostic);
      await this.tab(task);
      await this.permission(task);
      return value;
    };
    const currentDocument = async () => {
      const results = await this.checked(task, () => this.api.scripting.executeScript({
        target: { tabId: tab.id, frameIds: [0] }, injectImmediately: true,
        func: () => ({ href: location.href })
      }), "page_script_api");
      if (!Array.isArray(results) || results.length !== 1) throw new CaptureError("capture_failed", "credential_observation_unavailable");
      return results[0];
    };
    const { materials, storeId, observationTime } = await collectCredentialMaterials(this.api, tab, command.target.collection, this.userAgent(),
      { checked, signal: task.controller.signal, readObservation: task.observationReader
          ? async (store) => task.observationReader.read(store, await currentDocument()) : undefined,
        requestId: command.request_id, expiresAt: command.expires_at_ms, now: this.now, provider: command.target.provider });
    await this.tab(task);
    await this.permission(task);
    const finalStore = credentialStore(await this.checked(task, () => this.api.cookies.getAllCookieStores(), "cookie_store_api"), tab.id);
    if (task.observationReader) task.observationReader.check(finalStore, await currentDocument());
    if (finalStore !== storeId) {
      throw new CaptureError("page_changed", "cookie_store");
    }
    const refresh = prepareSessionRefresh(command.target, tab.origin, materials, command.request_id, this.now(), observationTime);
    refresh.expires_at_ms = Math.min(refresh.expires_at_ms, command.expires_at_ms);
    this.guard(task);
    return { type: "credentials", refresh };
  }

  async watchCredentials(task) {
    const bindings = [];
    for (const binding of task.command.bindings) {
      const command = { ...binding, type: "credentials", target: binding, expires_at_ms: task.command.expires_at_ms };
      const admitted = { ...binding, permissions: credentialPermissions(binding.collection, new URL(binding.page_url).origin) };
      try {
        await this.permission(task, command);
        const tab = credentialTab(await this.tab(task, command), binding.collection);
        admitted.storeId = credentialStore(await this.checked(task, () => this.api.cookies.getAllCookieStores(), "cookie_store_api"), tab.id);
        await this.tab(task, command);
        await this.permission(task, command);
      } catch (error) {
        admitted.admissionState = this.watchBindingState(task, error);
      }
      bindings.push(admitted);
    }
    this.guard(task);
    // Mixed subscriptions retain per-binding states, but a wholly unauthorized
    // subscription must not install listeners or report that it is watching.
    if (bindings.every((binding) => binding.admissionState === "permission_required")) throw new CaptureError("permission_required");
    this.watch.install(task.command.request_id, bindings);
    // Listeners are installed before the final check. Revocation/navigation in
    // that window suspends only that binding in the initial snapshot.
    for (const binding of bindings) {
      if (binding.admissionState) continue;
      const command = { ...binding, type: "credentials", target: binding, expires_at_ms: task.command.expires_at_ms };
      try {
        await this.tab(task, command);
        await this.permission(task, command);
        if (credentialStore(await this.checked(task, () => this.api.cookies.getAllCookieStores(), "cookie_store_api"), binding.tab_id) !== binding.storeId) {
          throw new CaptureError("page_changed", "cookie_store");
        }
      } catch (error) {
        this.watch.rejectAdmission(binding.binding_id, this.watchBindingState(task, error));
      }
    }
    if (this.watch.current.bindings.every((binding) => !binding.authorized)) throw new CaptureError("permission_required");
    return { type: "watching" };
  }

  watchBindingState(task, error) {
    this.guard(task);
    if (!(error instanceof CaptureError) || !["page_not_found", "page_changed", "permission_required"].includes(error.code)) throw error;
    return error.code;
  }

  cancelActive() {
    if (this.active) {
      this.active.cancelled = true;
      this.active.observationReader?.clear(true);
      this.active.controller.abort();
    }
  }

  async close() {
    this.closed = true;
    this.#lastFailure = null;
    this.#permissionPlan = null;
    this.watch.clear();
    this.#notifyClosed("port_closed");
    if (this.active) {
      this.cancelActive();
      await this.active.done;
    }
  }
}
