import { bytes, immutable, uuid } from "./credential-values.js";
import { MAX_WATCH_BINDINGS } from "./protocol.js";

export const STATUS_FRESHNESS_MS = 30_000;
const codes = new Set(["invalid_argument", "not_found", "permission_denied", "resource_exhausted", "failed_precondition", "conflict",
  "canceled", "deadline_exceeded", "unavailable", "unauthenticated", "data_loss", "internal", "unknown"]);
const collections = new Set(["disabled", "starting", "observing", "collecting", "writing", "saved", "conflict", "deleted", "bootstrapping",
  "permission_required", "page_changed", "page_not_found", "unavailable", "retry_waiting", "rejected", "unconfirmed", "closed"]);
const phases = new Set(["missing", "ready", "conflict", "deleted", "bootstrapping"]);
const syncStates = new Set(["local_only", "pending", "synchronized", "bootstrapping", "permission_denied"]);
const deliveries = new Set(["pending", "confirmed", "denied", "bootstrapping"]);
const hosts = new Set(["live", "closed", "unavailable"]);
const integer = (value) => Number.isSafeInteger(value) && value >= 0;
const code = (value) => value === null || codes.has(value);
const revision = (value, positive = false) => typeof value === "string" && /^(0|[1-9][0-9]{0,18})$/.test(value)
  && BigInt(value) <= 9223372036854775807n && (!positive || value !== "0");
const text = (value, limit) => typeof value === "string" && bytes(value) <= limit;
const peer = (value) => typeof value === "string" && /^[A-Za-z0-9_.-]{1,128}$/.test(value);
const exact = (value, fields) => value !== null && typeof value === "object" && !Array.isArray(value)
  && [Object.prototype, null].includes(Object.getPrototypeOf(value))
  && Object.keys(value).length === fields.length && fields.every((field) => Object.hasOwn(value, field));
const invalid = () => { throw new Error("Unsupported account status"); };
export class ExpiredCredentialStatus extends Error {}

// Mirrors receiver/native/credential_status.rs. These facts only drive display;
// no browser permission, credential write or remote ACK is inferred here.
export function validateCredentialStatus(value, browserId, now = Date.now()) {
  if (!exact(value, ["version", "type", "browser_id", "host_instance_id", "sequence", "issued_at_ms", "expires_at_ms", "host_state", "failure", "bindings"])
      || value.version !== 1 || value.type !== "credential_status" || !uuid(value.browser_id) || value.browser_id !== browserId
      || !uuid(value.host_instance_id) || !integer(value.sequence) || value.sequence === 0
      || !integer(value.issued_at_ms) || !integer(value.expires_at_ms) || value.issued_at_ms > now
      || value.expires_at_ms - value.issued_at_ms !== STATUS_FRESHNESS_MS || !hosts.has(value.host_state) || !code(value.failure)
      || !Array.isArray(value.bindings) || value.bindings.length > MAX_WATCH_BINDINGS
      || value.host_state !== "live" && value.bindings.length !== 0 || value.host_state === "live" && value.failure !== null) invalid();
  const bindingIds = new Set(), accountIds = new Set();
  for (const binding of value.bindings) {
    if (!exact(binding, ["binding_id", "binding_revision", "account_id", "account_revision", "provider", "label", "enabled", "tab_id",
      "collection", "collection_error", "saved", "credential_revision", "phase", "sync", "members", "site_authentication"])
        || !uuid(binding.binding_id) || bindingIds.has(binding.binding_id) || !uuid(binding.account_id) || accountIds.has(binding.account_id)
        || !revision(binding.binding_revision, true) || !revision(binding.account_revision, true) || !revision(binding.credential_revision)
        || !text(binding.provider, 128) || !binding.provider.length || !text(binding.label, 1024)
        || typeof binding.enabled !== "boolean" || !integer(binding.tab_id) || !collections.has(binding.collection) || !code(binding.collection_error)
        || typeof binding.saved !== "boolean" || !phases.has(binding.phase) || binding.saved !== (binding.phase === "ready")
        || !syncStates.has(binding.sync) || !Array.isArray(binding.members) || binding.members.length > 64
        || binding.site_authentication !== "unverified") invalid();
    bindingIds.add(binding.binding_id);
    accountIds.add(binding.account_id);
    const peers = new Set();
    for (const member of binding.members) {
      if (!exact(member, ["peer_id", "delivery", "current_phase", "confirmed_revision"])
          || !peer(member.peer_id) || peers.has(member.peer_id) || !deliveries.has(member.delivery) || member.current_phase !== binding.phase
          || (member.delivery === "confirmed" ? member.confirmed_revision !== binding.credential_revision : member.confirmed_revision !== null)) invalid();
      peers.add(member.peer_id);
    }
  }
  if (bytes(JSON.stringify(value)) > 32768) invalid();
  if (value.expires_at_ms <= now) throw new ExpiredCredentialStatus();
  return immutable(structuredClone(value));
}

// One native connection's bounded, non-secret display cache. Sequence metadata
// survives an invalid/expired view so a repeated frame cannot revive old cards.
export class CredentialStatusView {
  #frame = null;
  #availability = "unavailable";
  #instance;
  #sequence = 0;

  constructor(browserId) { this.browserId = browserId; }

  accept(value, now = Date.now()) {
    try {
      const frame = validateCredentialStatus(value, this.browserId, now);
      if (frame.host_instance_id === this.#instance && frame.sequence <= this.#sequence) invalid();
      this.#instance = frame.host_instance_id;
      this.#sequence = frame.sequence;
      this.#frame = frame;
      this.#availability = frame.host_state;
      return true;
    } catch (error) {
      this.clear(error instanceof ExpiredCredentialStatus ? "stale" : "invalid");
      return false;
    }
  }

  clear(availability = "disconnected") {
    this.#frame = null;
    this.#availability = availability;
  }

  read(now = Date.now()) {
    if (this.#frame && this.#frame.expires_at_ms <= now) this.clear("stale");
    return { availability: this.#availability, frame: this.#frame ? structuredClone(this.#frame) : null };
  }
}
