import { exact, uuid } from "./credential-values.js";
import { MAX_WATCH_BINDINGS } from "./protocol.js";
import { validChromeDocumentId } from "./credential-requests.js";

const phases = new Set(["watch", "sent", "headers_received", "completed", "failed", "reader", "navigation"]);
const codes = new Set(["observing", "admitted", "completed", "read", "checked",
  "credential_observation_scope", "credential_observation_headers", "credential_observation_material", "credential_observation_budget",
  "credential_observation_response_scope", "credential_observation_response_status", "credential_observation_response_order",
  "credential_observation_network", "credential_observation_navigation", "credential_observation_unavailable"]);
const booleans = new Set(["tab", "frame", "method", "type", "normal", "initiator_allowed", "store_allowed",
  "url_valid", "origin", "path", "no_url_credentials", "no_url_fragment", "url_match", "request_unique", "url_budget",
  "response_status", "response_order", "live", "ready", "epoch", "page", "completed"]);
const enums = Object.freeze({ initiator: ["missing", "match", "mismatch"], store: ["omitted", "match", "mismatch"],
  document_id: ["missing", "invalid", "valid"], document_match: ["unselected", "match", "mismatch"],
  request_id: ["missing", "invalid", "valid"], expiry: ["unread", "valid", "expired"] });

export const documentIdDiagnostic = (value) => value === undefined || value === null ? "missing" : validChromeDocumentId(value) ? "valid" : "invalid";

function validDiagnostic(value) {
  return exact(value, ["binding_id", "provider", "tab_id", "time_ms", "phase", "code", "checks"])
    && uuid(value.binding_id) && typeof value.provider === "string" && /^[A-Za-z0-9._-]{1,64}$/.test(value.provider)
    && Number.isSafeInteger(value.tab_id) && value.tab_id >= 0
    && Number.isSafeInteger(value.time_ms) && value.time_ms > 0 && value.time_ms <= 8_640_000_000_000_000
    && phases.has(value.phase) && codes.has(value.code)
    && value.checks !== null && typeof value.checks === "object" && !Array.isArray(value.checks)
    && Object.entries(value.checks).every(([key, item]) => booleans.has(key) ? typeof item === "boolean"
      : Object.hasOwn(enums, key) && enums[key].includes(item));
}

// Only this finite, public projection is retained. It cannot carry event objects,
// URLs, material, document IDs, request IDs or arbitrary error strings.
export function observationDiagnostic(binding, time, phase, code, checks = {}) {
  const value = { binding_id: binding.binding_id, provider: binding.rule_ref.provider, tab_id: binding.tab_id,
    time_ms: time, phase, code, checks };
  return validDiagnostic(value) ? structuredClone(value) : undefined;
}

export function describeObservationDiagnostics(values) {
  if (!Array.isArray(values) || !values.length) return "";
  if (values.length > MAX_WATCH_BINDINGS || !values.every(validDiagnostic)
      || new Set(values.map((value) => value.binding_id)).size !== values.length) return "Observation diagnostics unavailable.";
  return "Local observation diagnostics (not a save result):\n" + values.map((value) =>
    `${value.provider} · tab ${value.tab_id} · binding ${value.binding_id}\n`
    + `${new Date(value.time_ms).toISOString()} · ${value.phase} · ${value.code}\n`
    + Object.entries(value.checks).map(([key, item]) => `${key}=${item}`).join(" · ")).join("\n\n");
}
