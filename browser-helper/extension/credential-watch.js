import { credentialOrigin, cookieRoot, validateCollection, validateRuleRef } from "./credential-rules.js";
import { exact, immutable, uuid } from "./credential-values.js";
import { networkUrl } from "./protocol.js";

export const MAX_WATCH_BINDINGS = 8;
const within = (host, root) => host === root || host.endsWith(`.${root}`);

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

// These listeners only inspect routing metadata. They never retain cookie
// values, request headers, query values or material, and never run Chrome reads.
// The native owner's existing credentials operation performs every reread.
export class CredentialWatch {
  constructor(api, emit, {
    schedule = (...args) => globalThis.setTimeout(...args),
    unschedule = (...args) => globalThis.clearTimeout(...args)
  } = {}) {
    this.api = api;
    this.emit = emit;
    this.schedule = schedule;
    this.unschedule = unschedule;
    this.listeners = [];
    this.current = null;
    this.timer = undefined;
  }

  get requestId() { return this.current?.request_id; }

  listen(event, callback, ...args) {
    if (!event?.addListener || !event.removeListener) throw new Error("Watch event unavailable");
    event.addListener(callback, ...args);
    this.listeners.push(() => event.removeListener(callback));
  }

  install(requestId, bindings) {
    if (this.current) throw new Error("Watch already active");
    const current = { request_id: requestId, sequence: 0, active: false, bindings: bindings.map((binding) => ({
      ...binding, available: true, authorized: true, pending: true,
      change: { binding_id: binding.binding_id, generation: 0, state: "dirty", reason: "subscribed" }
    })) };
    this.current = current;
    try {
      this.listen(this.api.cookies.onChanged, ({ cookie }) => {
        // Both overwrite removal and addition mean dirty. There is no Delete.
        for (const binding of current.bindings) {
          if (!binding.authorized || !binding.available || !cookie || cookie.storeId !== binding.storeId
              || Object.hasOwn(cookie, "partitionKey") || cookie.partitioned === true) continue;
          const { capability, parameters } = binding.collection.collector;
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
        if (binding.collection.collector.capability === "cookies_v1") continue;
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
          this.mark(binding, "page_not_found", "page_closed");
        }
      };
      this.listen(this.api.tabs.onRemoved, removed);
      this.listen(this.api.tabs.onReplaced, (_addedTabId, removedTabId) => removed(removedTabId));
      this.listen(this.api.tabs.onUpdated, (tabId, change, tab) => {
        for (const binding of current.bindings) if (binding.tab_id === tabId) {
          if (!binding.authorized) continue;
          if (change.status === "loading" || tab?.pendingUrl || tab?.incognito || tab?.url !== binding.page_url) {
            binding.available = false;
            this.mark(binding, "page_changed", "page_changed");
          } else if (change.status === "complete") {
            binding.available = true;
            this.mark(binding, "dirty", "page_ready");
          }
        }
      });
      this.listen(this.api.permissions.onRemoved, (removed) => {
        for (const binding of current.bindings) {
          const affected = removed.permissions?.some((name) => binding.permissions.permissions.includes(name))
            || removed.origins?.some((pattern) => binding.permissions.origins.some((origin) => permissionCovers(pattern, origin)));
          if (!affected) continue;
          binding.authorized = false;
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

  activate(requestId) {
    if (this.current?.request_id !== requestId) return;
    this.current.active = true;
    this.flush();
  }

  mark(binding, state, reason) {
    if (!this.current) return;
    binding.pending = true;
    binding.change.state = state;
    binding.change.reason = reason;
    if (this.current.active && this.timer === undefined) this.timer = this.schedule(() => this.flush(), 100);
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
    }
    this.emit({ version: 1, type: "credential_watch", snapshot: {
      request_id: current.request_id, sequence: current.sequence,
      bindings: current.bindings.map((binding) => ({ ...binding.change }))
    } });
  }

  clear() {
    this.unschedule(this.timer);
    this.timer = undefined;
    this.current = null;
    for (const remove of this.listeners.splice(0)) remove();
  }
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
