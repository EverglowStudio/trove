import { credentialOrigin, cookieRoot, validateCollection, validateRuleRef } from "./credential-rules.js";
import { exact, immutable, uuid } from "./credential-values.js";
import { MAX_WATCH_BINDINGS, networkUrl } from "./protocol.js";
import { CredentialRequestWatch, observationUnavailable } from "./credential-request-watch.js";
import { usesRequestWatch } from "./credential-requests.js";
import { observationDiagnostic } from "./credential-observation-diagnostics.js";

const within = (host, root) => host === root || host.endsWith(`.${root}`);
const admissionReasons = { dirty: "subscribed", page_not_found: "page_closed", page_changed: "page_changed", permission_required: "permission_changed" };
const observationFailures = new Set([
  "credential_observation_scope", "credential_observation_headers", "credential_observation_material", "credential_observation_budget",
  "credential_observation_response_scope", "credential_observation_response_status", "credential_observation_response_order", "credential_observation_network",
  "credential_observation_navigation"
]);

export function validateWatchBindings(bindings) {
  if (!Array.isArray(bindings) || !bindings.length || bindings.length > MAX_WATCH_BINDINGS) throw new Error();
  const ids = new Set(), accounts = new Set();
  for (const binding of bindings) {
    if (!exact(binding, ["binding_id", "account_id", "tab_id", "page_url", "rule_ref", "collection"])
        || !uuid(binding.binding_id) || !uuid(binding.account_id)
        || ids.has(binding.binding_id) || accounts.has(binding.account_id)
        || !Number.isSafeInteger(binding.tab_id) || binding.tab_id < 0
        || typeof binding.page_url !== "string" || new TextEncoder().encode(binding.page_url).length > 16384
        || networkUrl(binding.page_url).href !== binding.page_url) throw new Error();
    validateRuleRef(binding.rule_ref);
    validateCollection(binding.collection);
    credentialOrigin(binding.collection, new URL(binding.page_url).origin);
    ids.add(binding.binding_id);
    accounts.add(binding.account_id);
  }
  return immutable(structuredClone(bindings));
}

// Admitted request-header and session-capture bindings share a bounded, expiring
// in-memory observation pool. Other collectors retain metadata only.
export class CredentialWatch {
  constructor(api, emit, {
    schedule = (...args) => globalThis.setTimeout(...args),
    unschedule = (...args) => globalThis.clearTimeout(...args),
    now = Date.now, userAgent = () => navigator.userAgent
  } = {}) {
    this.api = api;
    this.emit = emit;
    this.schedule = schedule;
    this.unschedule = unschedule;
    this.now = now;
    this.userAgent = userAgent;
    this.listeners = [];
    this.current = null;
    this.timer = undefined;
    this.lastFailure = null;
  }

  get requestId() { return this.current?.request_id; }

  get observationDiagnostics() {
    return (this.current?.bindings ?? []).filter((binding) => binding.admitted && binding.authorized && binding.observationDiagnostic)
      .map((binding) => structuredClone(binding.observationDiagnostic));
  }

  recordObservation(binding, phase, code, checks = {}) {
    if (!this.current?.bindings.includes(binding) || !binding.admitted || !binding.authorized) return;
    const value = observationDiagnostic(binding, this.now(), phase, code, checks);
    if (value) binding.observationDiagnostic = value;
  }

  recordFailure(code) {
    if (code === null || observationFailures.has(code)) this.lastFailure = code;
  }

  listen(event, callback, ...args) {
    if (!event?.addListener || !event.removeListener) throw new Error("Watch event unavailable");
    event.addListener(callback, ...args);
    this.listeners.push(() => event.removeListener(callback));
  }

  install(requestId, bindings) {
    if (this.current) throw new Error("Watch already active");
    const current = { request_id: requestId, sequence: 0, active: false, bindings: bindings.map(({ admissionState = "dirty", ...binding }) => ({
      ...binding, admitted: admissionState === "dirty", available: admissionState === "dirty",
      authorized: admissionState !== "permission_required", pending: true, loading: false,
      change: { binding_id: binding.binding_id, generation: 0, state: admissionState, reason: admissionReasons[admissionState] }
    })) };
    this.current = current;
    current.requests = new CredentialRequestWatch(this, current);
    for (const binding of current.bindings) this.recordObservation(binding, "watch", "observing");
    try {
      this.listen(this.api.cookies.onChanged, ({ cookie }) => {
        // Both overwrite removal and addition mean dirty. There is no Delete.
        for (const binding of current.bindings) {
          if (!binding.authorized || !binding.available || !cookie || cookie.storeId !== binding.storeId
              || Object.hasOwn(cookie, "partitionKey") || cookie.partitioned === true) continue;
          const { capability, parameters } = binding.collection.collector;
          if (usesRequestWatch(capability)) continue;
          if (capability === "cookies_v1" && parameters.names !== null && !parameters.names.includes(cookie.name)) continue;
          const domain = typeof cookie.domain === "string" ? cookie.domain.replace(/^\./, "") : "";
          const page = new URL(binding.page_url), root = cookieRoot(binding.collection, page.origin);
          if (!within(domain, root) || !(page.hostname === domain || !cookie.hostOnly && within(page.hostname, domain))
              || typeof cookie.path !== "string" || !cookie.path.startsWith("/")
              || !(page.pathname === cookie.path || page.pathname.startsWith(cookie.path)
                && (cookie.path.endsWith("/") || page.pathname[cookie.path.length] === "/"))) continue;
          this.mark(binding, "dirty", "cookie_changed");
        }
      });
      for (const binding of current.bindings) {
        if (!binding.admitted || binding.collection.collector.capability === "cookies_v1") continue;
        if (usesRequestWatch(binding.collection.collector.capability)) {
          current.requests.install(binding);
          continue;
        }
        const scope = binding.collection.collector.parameters.scope;
        this.listen(this.api.webRequest?.onBeforeRequest, (details) => {
          if (!binding.authorized || !binding.available || details.tabId !== binding.tab_id || details.frameId !== 0
              || details.initiator !== new URL(binding.page_url).origin || details.method !== "GET"
              || details.type !== "xmlhttprequest") return;
          try {
            const url = new URL(details.url);
            if (url.origin !== scope.origin || url.username || url.password || url.hash
                || !(scope.path_match === "exact" ? url.pathname === scope.path : url.pathname.startsWith(scope.path))) return;
            this.mark(binding, "dirty", "request_observed");
          } catch { /* Malformed routing metadata cannot expand a scope. */ }
        }, { urls: [`${scope.origin}${scope.path}*`], types: ["xmlhttprequest"], tabId: binding.tab_id });
      }
      const removed = (tabId) => {
        for (const binding of current.bindings) if (binding.tab_id === tabId) {
          binding.available = false;
          current.requests.invalidate(binding);
          this.mark(binding, "page_not_found", "page_closed");
        }
      };
      this.listen(this.api.tabs.onRemoved, removed);
      this.listen(this.api.tabs.onReplaced, (_addedTabId, removedTabId) => removed(removedTabId));
      this.listen(this.api.tabs.onUpdated, (tabId, change, tab) => {
        for (const binding of current.bindings) if (binding.tab_id === tabId) {
          // An initially rejected binding has no admitted store/listeners.
          // Rust must rebind it through the full permission/tab/store checks.
          if (!binding.admitted || !binding.authorized) continue;
          // Tab and webRequest events have no defined relative order. Pause
          // same-page loads without guessing which document a request belongs
          // to; the owned credential read verifies the current top document.
          if (usesRequestWatch(binding.collection.collector.capability)
              && !tab?.incognito && tab?.url === binding.page_url
              && (change.url === undefined || change.url === binding.page_url)
              && (!tab.pendingUrl || tab.pendingUrl === binding.page_url)
              && (change.status === "loading" || tab.status === "loading" || tab.pendingUrl)) {
            if (change.status === "loading" || !binding.loading) current.requests.suspend(binding);
            binding.loading = true;
            binding.available = true;
            continue;
          }
          if (change.status === "loading" || tab?.pendingUrl || tab?.incognito || tab?.url !== binding.page_url
              || change.url !== undefined && change.url !== binding.page_url) {
            binding.available = false;
            current.requests.invalidate(binding, "credential_observation_navigation");
            this.mark(binding, "page_changed", "page_changed");
            binding.loading = change.status === "loading" || tab?.status === "loading";
          } else if (change.status === "complete") {
            const becameAvailable = !binding.available || binding.loading;
            binding.loading = false;
            binding.available = true;
            if (!(becameAvailable && current.requests.pageReady(binding))
                && (becameAvailable || !usesRequestWatch(binding.collection.collector.capability))) this.mark(binding, "dirty", "page_ready");
          }
        }
      });
      this.listen(this.api.permissions.onRemoved, (removed) => {
        for (const binding of current.bindings) {
          const affected = removed.permissions?.some((name) => binding.permissions.permissions.includes(name))
            || removed.origins?.some((pattern) => binding.permissions.origins.some((origin) => permissionCovers(pattern, origin)));
          if (!affected) continue;
          binding.authorized = false;
          current.requests.invalidate(binding);
          this.mark(binding, "permission_required", "permission_changed");
        }
      });
      this.listen(this.api.permissions.onAdded, () => {
        for (const binding of current.bindings) if (!binding.authorized) {
          // A grant does not silently resume a watcher. Rust must rebind and
          // the same admission chain checks permission/store/tab again.
          this.mark(binding, "permission_required", "permission_changed");
        }
      });
    } catch (error) { this.clear(); throw error; }
  }

  rejectAdmission(bindingId, state) {
    const binding = this.current?.bindings.find((binding) => binding.binding_id === bindingId);
    if (!binding) return;
    binding.admitted = false;
    binding.available = false;
    binding.loading = false;
    if (state === "permission_required") binding.authorized = false;
    this.current.requests.invalidate(binding);
    this.mark(binding, state, admissionReasons[state]);
  }

  activate(requestId) {
    if (this.current?.request_id !== requestId) return;
    this.current.active = true;
    this.flush();
  }

  credentialReader(command, expected = this.current) {
    if (!expected?.active || this.current !== expected) observationUnavailable();
    const binding = this.current?.bindings.find((binding) => binding.account_id === command.target.account_id
      && binding.tab_id === command.tab_id && binding.page_url === command.page_url
      && sameDeclaration(binding.rule_ref, command.target.rule_ref) && sameDeclaration(binding.collection, command.target.collection));
    if (!binding || !usesRequestWatch(binding.collection.collector.capability)) observationUnavailable();
    return this.current.requests.reader(binding);
  }

  read(command, storeId, document) { return this.credentialReader(command).read(storeId, document); }

  mark(binding, state, reason) {
    if (!this.current) return;
    if (reason === "request_observed") {
      binding.beforeObservation ??= { pending: binding.pending, change: { ...binding.change } };
    } else binding.beforeObservation = undefined;
    binding.pending = true;
    binding.change.state = state;
    binding.change.reason = reason;
    if (this.current.active && this.timer === undefined) this.timer = this.schedule(() => this.flush(), 100);
  }

  retractObservation(binding) {
    if (!binding.beforeObservation) return;
    // Restore the whole unsent change, including the initial pending snapshot.
    // A generation already sent must never acquire different state/reason data.
    binding.change = binding.beforeObservation.change;
    binding.pending = binding.beforeObservation.pending;
    binding.beforeObservation = undefined;
  }

  flush() {
    this.unschedule(this.timer);
    this.timer = undefined;
    const current = this.current;
    if (!current?.active || !current.bindings.some((binding) => binding.pending)) return;
    if (current.sequence >= Number.MAX_SAFE_INTEGER) { this.clear(); this.emit(null); return; }
    current.sequence++;
    for (const binding of current.bindings) if (binding.pending) {
      binding.change.generation++;
      binding.pending = false;
      binding.beforeObservation = undefined;
    }
    this.emit({ version: 1, type: "credential_watch", snapshot: {
      request_id: current.request_id, sequence: current.sequence,
      bindings: current.bindings.map((binding) => ({ ...binding.change }))
    } });
  }

  clear() {
    this.lastFailure = null;
    this.unschedule(this.timer);
    this.timer = undefined;
    this.current?.requests.clear();
    this.current = null;
    for (const remove of this.listeners.splice(0)) remove();
  }
}

function sameDeclaration(left, right) {
  if (left === right) return true;
  if (!left || !right || typeof left !== "object" || typeof right !== "object" || Array.isArray(left) !== Array.isArray(right)) return false;
  const keys = Object.keys(left);
  return keys.length === Object.keys(right).length && keys.every((key) => Object.hasOwn(right, key) && sameDeclaration(left[key], right[key]));
}

function permissionCovers(pattern, origin) {
  if (pattern === "<all_urls>" || pattern === "*://*/*") return true;
  if (typeof pattern !== "string") return false;
  const match = /^(https?|\*):\/\/([^/]+)\/\*$/.exec(pattern);
  if (!match) return false;
  const url = new URL(origin);
  return (match[1] === "*" || `${match[1]}:` === url.protocol)
    && (match[2] === "*" || match[2] === url.hostname || match[2].startsWith("*.") && within(url.hostname, match[2].slice(2)));
}
