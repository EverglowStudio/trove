import { bytes, fail } from "./credential-values.js";
import { credentialRequestMaterials, sessionCapture } from "./credential-collection.js";
import { requestScope, scopedSessionRequest, scopedSessionResponse, sessionRequestValues, successfulSessionResponse, validChromeDocumentId } from "./credential-requests.js";
import { documentIdDiagnostic } from "./credential-observation-diagnostics.js";

export const OBSERVATION_TTL_MS = 300000;
export const MAX_PENDING_OBSERVATIONS = 32;
export const MAX_OBSERVATION_BYTES = 256 * 1024;
export const observationUnavailable = () => fail("No current authorized request observation is available.", "credential_observation_unavailable");

// One pool belongs to one native subscription. All bindings share these budgets.
// No asynchronous Chrome call, storage write, logging or network request runs here.
export class CredentialRequestWatch {
  constructor(owner, current) {
    this.owner = owner;
    this.current = current;
    this.states = new Map();
    this.timer = undefined;
    this.closed = false;
  }

  get usage() {
    let pending = 0, totalBytes = 0;
    for (const state of this.states.values()) {
      // Each binding already had one retained observation slot. Additional
      // documents share the existing pending budget, not a new cache budget.
      pending += state.pending.size + Math.max(0, state.completed.size - 1);
      for (const item of state.pending.values()) totalBytes += item.size;
      for (const item of state.completed.values()) totalBytes += item.size;
    }
    return { pending, totalBytes };
  }

  live(binding) {
    return !this.closed && this.owner.current === this.current && binding.available && binding.authorized;
  }

  install(binding) {
    const state = { pending: new Map(), completed: new Map(), epoch: 0 };
    this.states.set(binding, state);
    const scope = requestScope(binding.collection), tab = { id: binding.tab_id, url: binding.page_url, origin: new URL(binding.page_url).origin };
    const tokenIdentity = binding.collection.collector.capability === "token_identity_v1";
    const filter = { urls: [`${scope.origin}${scope.path}*`], types: ["xmlhttprequest"], tabId: tab.id };
    const matchesFilter = (details) => details.tabId === tab.id && details.type === "xmlhttprequest"
      && typeof details.url === "string" && details.url.startsWith(`${scope.origin}${scope.path}`);
    const sameStore = (details) => details.cookieStoreId === undefined || details.cookieStoreId === binding.storeId;
    const scoped = (details, checks) => scopedSessionRequest(details, tab, scope, checks) && sameStore(details) && validChromeDocumentId(details.documentId);
    const recordFailure = (code, details, phase, checks) => {
      if (matchesFilter(details)) {
        this.owner.recordFailure(code);
        this.owner.recordObservation(binding, phase, code, checks);
      }
    };
    const reject = (code, details, phase, checks) => { recordFailure(code, details, phase, checks); this.invalidate(binding); };
    const identityChecks = (details) => ({
      store: details.cookieStoreId === undefined ? "omitted" : details.cookieStoreId === binding.storeId ? "match" : "mismatch",
      store_allowed: sameStore(details), document_id: documentIdDiagnostic(details.documentId)
    });
    const validate = (observation) => {
      const userAgent = this.owner.userAgent();
      return credentialRequestMaterials(binding.collection, tab.origin, userAgent, { observation,
        capture: scope.captureSecret ? sessionCapture(tab, observation, userAgent, binding.binding_id, observation.expires_at_ms, binding.provider) : undefined });
    };
    const sent = (details) => {
      if (!this.live(binding)) return;
      this.prune();
      let failure = "credential_observation_scope";
      const checks = identityChecks(details);
      try {
        checks.request_id = details.requestId === undefined || details.requestId === null ? "missing"
          : typeof details.requestId === "string" && details.requestId.length > 0 && bytes(details.requestId) <= 256 ? "valid" : "invalid";
        checks.request_unique = !state.pending.has(details.requestId);
        checks.url_budget = typeof details.url === "string" && bytes(details.url) <= 16384;
        if (!scoped(details, checks)) { recordFailure(failure, details, "sent", checks); return; }
        if (typeof details.requestId !== "string" || !details.requestId.length || bytes(details.requestId) > 256
            || typeof details.url !== "string" || bytes(details.url) > 16384 || state.pending.has(details.requestId)) {
          reject(failure, details, "sent", checks); return;
        }
        failure = "credential_observation_headers";
        const values = sessionRequestValues(details, scope);
        if (!values) { reject(failure, details, "sent", checks); return; }
        const observedAt = this.owner.now(), expiresAt = observedAt + OBSERVATION_TTL_MS;
        values.observed_at_ms = observedAt;
        values.expires_at_ms = expiresAt;
        failure = "credential_observation_material";
        validate(values);
        failure = "credential_observation_budget";
        const size = bytes(JSON.stringify([details.requestId, details.documentId, details.url, values.headers, [...values.query], observedAt, expiresAt]));
        const usage = this.usage;
        if (usage.pending >= MAX_PENDING_OBSERVATIONS || usage.totalBytes + size > MAX_OBSERVATION_BYTES) {
          reject(failure, details, "sent", checks); return;
        }
        state.pending.set(details.requestId, { values, documentId: details.documentId, url: details.url, observedAt, expiresAt, size, received: false });
        this.armExpiry();
        this.owner.recordObservation(binding, "sent", "admitted", checks);
      } catch { reject(failure, details, "sent", checks); }
    };
    const response = (details, completed) => {
      if (!this.live(binding)) return;
      this.prune();
      const item = state.pending.get(details.requestId);
      if (!item) return;
      let failure = "credential_observation_response_scope";
      const phase = completed ? "completed" : "headers_received", checks = identityChecks(details);
      checks.document_match = details.documentId === item.documentId ? "match" : "mismatch";
      try {
        if (!scopedSessionResponse(details, tab, item.url, checks) || !sameStore(details)
            || details.documentId !== item.documentId) { reject(failure, details, phase, checks); return; }
        failure = "credential_observation_response_status";
        const successful = successfulSessionResponse(details, scope);
        checks.response_status = successful;
        if (!successful) { reject(failure, details, phase, checks); return; }
        failure = "credential_observation_response_order";
        checks.response_order = !completed || item.received;
        if (completed && !item.received) { reject(failure, details, phase, checks); return; }
        if (!completed) { item.received = true; this.owner.recordObservation(binding, phase, "admitted", checks); return; }
        failure = "credential_observation_material";
        const materials = validate(item.values);
        state.pending.delete(details.requestId);
        // Neither tab updates nor requests from different documents have a
        // useful arrival order. Compare observation times only within a document.
        const latest = state.completed.get(item.documentId);
        if (!latest || latest.observed_at_ms <= item.observedAt) {
          // Token-identity reads issue another scoped GET. Equal validated
          // material must not schedule another identity read. A newer request
          // still retains its own timestamps; existing readers keep their expiry.
          const unchanged = tokenIdentity && latest
            && JSON.stringify(materials) === JSON.stringify(validate(latest));
          state.completed.set(item.documentId, { ...item.values, observed_at_ms: item.observedAt, expires_at_ms: item.expiresAt, size: item.size });
          if (!binding.loading && !unchanged) this.owner.mark(binding, "dirty", "request_observed");
        }
        this.armExpiry();
        this.owner.recordFailure(null);
        this.owner.recordObservation(binding, phase, "completed", checks);
      } catch { reject(failure, details, phase, checks); }
    };
    const failed = (details) => {
      if (this.live(binding) && state.pending.has(details.requestId)) {
        const item = state.pending.get(details.requestId), checks = identityChecks(details);
        scopedSessionResponse(details, tab, item.url, checks);
        checks.document_match = details.documentId === item.documentId ? "match" : "mismatch";
        reject("credential_observation_network", details, "failed", checks);
      }
    };
    this.owner.listen(this.owner.api.webRequest?.onBeforeSendHeaders, sent, filter, ["requestHeaders", "extraHeaders"]);
    this.owner.listen(this.owner.api.webRequest?.onHeadersReceived, (details) => response(details, false), filter, ["responseHeaders", "extraHeaders"]);
    this.owner.listen(this.owner.api.webRequest?.onCompleted, (details) => response(details, true), filter);
    this.owner.listen(this.owner.api.webRequest?.onErrorOccurred, failed, filter);
  }

  invalidate(binding, diagnostic = null) {
    const state = this.states.get(binding);
    if (!state) return;
    if (diagnostic !== null && (state.pending.size || state.completed.size)) {
      this.owner.recordFailure(diagnostic);
      this.owner.recordObservation(binding, "navigation", diagnostic);
    }
    state.epoch++;
    state.pending.clear();
    state.completed.clear();
    this.owner.retractObservation(binding);
    this.armExpiry();
  }

  suspend(binding) {
    const state = this.states.get(binding);
    if (!state) return;
    state.epoch++;
    this.owner.retractObservation(binding);
  }

  pageReady(binding) {
    this.prune();
    const state = this.states.get(binding);
    if (!this.live(binding) || binding.loading || !state?.completed.size) return false;
    this.owner.mark(binding, "dirty", "request_observed");
    return true;
  }

  prune() {
    const now = this.owner.now();
    for (const state of this.states.values()) {
      for (const [id, item] of state.pending) if (item.expiresAt <= now || item.observedAt > now) state.pending.delete(id);
      for (const [documentId, item] of state.completed) {
        if (item.expires_at_ms <= now || item.observed_at_ms > now) state.completed.delete(documentId);
      }
    }
  }

  armExpiry() {
    if (this.timer !== undefined) this.owner.unschedule(this.timer);
    this.timer = undefined;
    if (this.closed) return;
    let deadline = Infinity;
    for (const state of this.states.values()) {
      for (const item of state.pending.values()) deadline = Math.min(deadline, item.expiresAt);
      for (const item of state.completed.values()) deadline = Math.min(deadline, item.expires_at_ms);
    }
    if (deadline !== Infinity) this.timer = this.owner.schedule(() => {
      this.timer = undefined;
      this.prune();
      this.armExpiry();
    }, Math.max(0, deadline - this.owner.now()));
  }

  reader(binding) {
    const state = this.states.get(binding), epoch = state?.epoch;
    const unavailable = (checks) => {
      this.owner.recordObservation(binding, "reader", "credential_observation_unavailable", checks);
      observationUnavailable();
    };
    if (!this.live(binding) || binding.loading || !state) unavailable({ live: this.live(binding), ready: !binding.loading, epoch: !!state });
    let observedAt, expiresAt, documentId;
    let checks;
    const check = (storeId, document) => {
      if (storeId !== binding.storeId) this.invalidate(binding);
      checks = { live: this.live(binding), ready: !binding.loading, epoch: state?.epoch === epoch,
        store: storeId === binding.storeId ? "match" : "mismatch", store_allowed: storeId === binding.storeId };
      if (!this.live(binding) || binding.loading || !state || state.epoch !== epoch || storeId !== binding.storeId) unavailable(checks);
      const expired = expiresAt !== undefined && (this.owner.now() >= expiresAt || this.owner.now() < observedAt);
      checks.expiry = expiresAt === undefined ? "unread" : expired ? "expired" : "valid";
      if (expired) unavailable(checks);
      // The caller obtains this InjectionResult in its owned, checked Chrome
      // operation. No document identity is inferred from a URL or tab event.
      Object.assign(checks, { frame: document?.frameId === 0, document_id: documentIdDiagnostic(document?.documentId),
        page: document?.result?.href === binding.page_url,
        document_match: documentId === undefined ? "unselected" : documentId === document?.documentId ? "match" : "mismatch" });
      if (document?.frameId !== 0 || !validChromeDocumentId(document.documentId) || document.result?.href !== binding.page_url) {
        this.invalidate(binding, "credential_observation_navigation");
        unavailable(checks);
      }
      let discarded = false;
      for (const [id, item] of state.pending) if (item.documentId !== document.documentId) {
        state.pending.delete(id); discarded = true;
      }
      for (const id of state.completed.keys()) if (id !== document.documentId) {
        state.completed.delete(id); discarded = true;
      }
      if (discarded) {
        this.owner.recordFailure("credential_observation_navigation");
        if (!state.completed.size) this.owner.retractObservation(binding);
      }
      this.armExpiry();
      if (documentId !== undefined && documentId !== document.documentId) {
        state.epoch++;
        unavailable(checks);
      }
      this.owner.recordObservation(binding, "reader", "checked", checks);
    };
    return {
      check,
      // A command invalidated by loading must not erase observations retained
      // for the next read when its already-owned Chrome operation finishes.
      clear: (cancelled = false) => { if (cancelled || state?.epoch === epoch) this.invalidate(binding); },
      read: (storeId, document) => {
        check(storeId, document);
        this.prune();
        this.armExpiry();
        const latest = state.completed.get(document.documentId);
        if (!latest) {
          // An old document's notification may start this read before the
          // current document's request completes. Its failure owns no material.
          state.epoch++;
          unavailable({ ...checks, completed: false });
        }
        const { size: _size, ...observation } = latest;
        documentId = document.documentId;
        observedAt = observation.observed_at_ms;
        expiresAt = observation.expires_at_ms;
        this.owner.recordObservation(binding, "reader", "read", { ...checks, completed: true });
        return structuredClone(observation);
      }
    };
  }

  clear() {
    this.closed = true;
    if (this.timer !== undefined) this.owner.unschedule(this.timer);
    this.timer = undefined;
    for (const state of this.states.values()) {
      state.epoch++;
      state.pending.clear();
      state.completed.clear();
    }
    this.states.clear();
  }
}
