import { bytes, fail } from "./credential-values.js";
import { credentialMaterials } from "./credential-collection.js";
import { requestScope, scopedSessionRequest, sessionRequestValues, successfulSessionResponse } from "./credential-requests.js";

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
      pending += state.pending.size;
      for (const item of state.pending.values()) totalBytes += item.size;
      totalBytes += state.latest?.size ?? 0;
    }
    return { pending, totalBytes };
  }

  live(binding) {
    return !this.closed && this.owner.current === this.current && binding.available && binding.authorized;
  }

  install(binding) {
    const state = { pending: new Map(), latest: undefined, epoch: 0 };
    this.states.set(binding, state);
    const scope = requestScope(binding.collection), tab = { id: binding.tab_id, origin: new URL(binding.page_url).origin };
    const filter = { urls: [`${scope.origin}${scope.path}*`], types: ["xmlhttprequest"], tabId: tab.id };
    const scoped = (details) => scopedSessionRequest(details, tab, scope)
      && (details.cookieStoreId === undefined || details.cookieStoreId === binding.storeId);
    const reject = () => this.invalidate(binding);
    const sent = (details) => {
      if (!this.live(binding)) return;
      this.prune();
      try {
        if (!scoped(details)) return;
        if (typeof details.requestId !== "string" || !details.requestId.length || bytes(details.requestId) > 256
            || typeof details.url !== "string" || bytes(details.url) > 16384 || state.pending.has(details.requestId)) {
          reject(); return;
        }
        const values = sessionRequestValues(details, scope);
        if (!values) { reject(); return; }
        credentialMaterials(binding.collection, tab.origin, this.owner.userAgent(), { observation: values });
        const observedAt = this.owner.now(), expiresAt = observedAt + OBSERVATION_TTL_MS;
        const size = bytes(JSON.stringify([details.requestId, details.url, values.headers, [...values.query], observedAt, expiresAt]));
        const usage = this.usage;
        if (usage.pending >= MAX_PENDING_OBSERVATIONS || usage.totalBytes + size > MAX_OBSERVATION_BYTES) {
          reject(); return;
        }
        state.pending.set(details.requestId, { values, url: details.url, observedAt, expiresAt, size, received: false });
        this.armExpiry();
      } catch { reject(); }
    };
    const response = (details, completed) => {
      if (!this.live(binding)) return;
      this.prune();
      const item = state.pending.get(details.requestId);
      if (!item) return;
      try {
        if (details.url !== item.url || !scoped(details) || !successfulSessionResponse(details)
            || completed && !item.received) { reject(); return; }
        if (!completed) { item.received = true; return; }
        credentialMaterials(binding.collection, tab.origin, this.owner.userAgent(), { observation: item.values });
        state.pending.delete(details.requestId);
        // Completion order need not equal request order. Keep the newest header
        // observation, and never extend its lifetime to response/read time.
        if (!state.latest || state.latest.observed_at_ms <= item.observedAt) {
          state.latest = { ...item.values, observed_at_ms: item.observedAt, expires_at_ms: item.expiresAt, size: item.size };
          if (!binding.loading) this.owner.mark(binding, "dirty", "request_observed");
        }
        this.armExpiry();
      } catch { reject(); }
    };
    const failed = (details) => {
      if (this.live(binding) && state.pending.has(details.requestId)) reject();
    };
    this.owner.listen(this.owner.api.webRequest?.onBeforeSendHeaders, sent, filter, ["requestHeaders", "extraHeaders"]);
    this.owner.listen(this.owner.api.webRequest?.onHeadersReceived, (details) => response(details, false), filter, ["responseHeaders", "extraHeaders"]);
    this.owner.listen(this.owner.api.webRequest?.onCompleted, (details) => response(details, true), filter);
    this.owner.listen(this.owner.api.webRequest?.onErrorOccurred, failed, filter);
  }

  invalidate(binding) {
    const state = this.states.get(binding);
    if (!state) return;
    state.epoch++;
    state.pending.clear();
    state.latest = undefined;
    this.owner.retractObservation(binding);
    this.armExpiry();
  }

  pageReady(binding) {
    this.prune();
    const state = this.states.get(binding);
    if (!this.live(binding) || binding.loading || !state?.latest) return false;
    this.owner.mark(binding, "dirty", "request_observed");
    return true;
  }

  prune() {
    const now = this.owner.now();
    for (const state of this.states.values()) {
      for (const [id, item] of state.pending) if (item.expiresAt <= now || item.observedAt > now) state.pending.delete(id);
      if (state.latest && (state.latest.expires_at_ms <= now || state.latest.observed_at_ms > now)) state.latest = undefined;
    }
  }

  armExpiry() {
    if (this.timer !== undefined) this.owner.unschedule(this.timer);
    this.timer = undefined;
    if (this.closed) return;
    let deadline = Infinity;
    for (const state of this.states.values()) {
      for (const item of state.pending.values()) deadline = Math.min(deadline, item.expiresAt);
      if (state.latest) deadline = Math.min(deadline, state.latest.expires_at_ms);
    }
    if (deadline !== Infinity) this.timer = this.owner.schedule(() => {
      this.timer = undefined;
      this.prune();
      this.armExpiry();
    }, Math.max(0, deadline - this.owner.now()));
  }

  reader(binding) {
    const state = this.states.get(binding), epoch = state?.epoch;
    let observedAt, expiresAt;
    const check = (storeId) => {
      if (storeId !== binding.storeId) this.invalidate(binding);
      if (!this.live(binding) || binding.loading || !state || state.epoch !== epoch || storeId !== binding.storeId) observationUnavailable();
      if (expiresAt !== undefined && (this.owner.now() >= expiresAt || this.owner.now() < observedAt)) observationUnavailable();
    };
    return {
      check,
      clear: () => this.invalidate(binding),
      read: (storeId) => {
        check(storeId);
        this.prune();
        this.armExpiry();
        if (!state.latest) observationUnavailable();
        const { size: _size, ...observation } = state.latest;
        observedAt = observation.observed_at_ms;
        expiresAt = observation.expires_at_ms;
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
      state.latest = undefined;
    }
    this.states.clear();
  }
}
