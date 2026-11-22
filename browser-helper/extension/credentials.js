import { uuidv7 } from "./uuidv7.js";
import { bytes, exact, fail, headerText, immutable, time, uuid } from "./credential-values.js";
import { credentialOrigin, validateCollection, validateRuleRef } from "./credential-rules.js";
import { validateCollectedMaterials } from "./credential-collection.js";
import { usesRequestWatch } from "./credential-requests.js";

export { collectCredentialMaterials } from "./credential-collection.js";
export { credentialErrorCode } from "./credential-values.js";
export { credentialStore } from "./credential-cookies.js";
export { credentialOrigin } from "./credential-rules.js";

const revision = (value, minimum = 0n) => typeof value === "string" && value.length >= 1 && value.length <= 20
  && !/[^0-9]/.test(value) && (value === "0" || value[0] !== "0")
  && BigInt(value) >= minimum && BigInt(value) <= 18446744073709551615n;

export function validateCredentialTarget(value, now = Date.now()) {
  if (!exact(value, ["version", "session_id", "provider", "account_id", "account_label", "remote_id",
    "node_id", "account_revision", "credential_revision", "expires_at_ms", "rule_ref", "collection"])
      || value.version !== 1 || !uuid(value.session_id) || !uuid(value.account_id)
      || ![value.account_label, value.remote_id, value.node_id].every((field) => headerText(field, 32768))
      || !revision(value.account_revision, 1n) || !revision(value.credential_revision)
      || !time(value.expires_at_ms) || value.expires_at_ms <= now) {
    fail("Invalid or expired sign-in target. Request a new authorization in Trove.", "credential_target");
  }
  if (bytes(JSON.stringify(value)) > 32768) fail("The sign-in authorization exceeds its budget.", "credential_budget");
  validateRuleRef(value.rule_ref);
  if (value.provider !== value.rule_ref.provider) fail("The sign-in rule does not match its provider.", "credential_target");
  validateCollection(value.collection);
  return immutable(structuredClone(value));
}

export function credentialTab(tab, collection) {
  if (!Number.isSafeInteger(tab?.id) || tab.id < 0 || typeof tab.url !== "string" || bytes(tab.url) > 16 * 1024
      || tab.incognito || tab.pendingUrl) fail("Open the authorized site's current tab first.", "credential_tab");
  let url;
  try { url = new URL(tab.url); } catch { fail("Open the authorized HTTPS site first.", "credential_tab"); }
  credentialOrigin(collection, url.origin);
  if (url.protocol !== "https:" || url.username || url.password) fail("Unsupported sign-in page.", "credential_tab");
  return Object.freeze({ id: tab.id, url: url.href, origin: url.origin });
}

export function prepareSessionRefresh(target, origin, materials, requestId = uuidv7(), now = Date.now(), observationTime) {
  validateCredentialTarget(target, now);
  credentialOrigin(target.collection, origin);
  validateCollectedMaterials(target.collection, origin, materials);
  if (!uuid(requestId) || !time(now)) fail("Invalid sign-in identity or timestamp.", "credential_session");
  const payload = { version: 1, request_id: requestId, session_id: target.session_id, provider: target.provider, origin,
    captured_at_ms: now, expires_at_ms: Math.min(now + 300_000, target.expires_at_ms), rule_ref: structuredClone(target.rule_ref), materials };
  if (observationTime !== undefined) {
    const { observed_at_ms, expires_at_ms } = observationTime;
    if (!usesRequestWatch(target.collection.collector.capability)
        || !exact(observationTime, ["observed_at_ms", "expires_at_ms"])
        || !time(observed_at_ms) || !time(expires_at_ms) || observed_at_ms > now || expires_at_ms <= now
        || expires_at_ms <= observed_at_ms || expires_at_ms - observed_at_ms > 300000) {
      fail("The observed site session expired or differs from this authorization.", "credential_session");
    }
    payload.captured_at_ms = observed_at_ms;
    payload.expires_at_ms = Math.min(expires_at_ms, target.expires_at_ms);
  }
  const captures = materials.filter((material) => material.value.kind === "capture_v1");
  if (captures.length > 1) fail("The sign-in update has ambiguous captures.", "credential_session");
  if (captures.length) {
    const capture = captures[0].value.value;
    if (capture.capture_id !== requestId || capture.captured_at_ms > now + 30000
        || capture.expires_at_ms <= now || capture.expires_at_ms > target.expires_at_ms) {
      fail("The captured page session expired or differs from this authorization.", "credential_target");
    }
    payload.captured_at_ms = capture.captured_at_ms;
    payload.expires_at_ms = capture.expires_at_ms;
  }
  if (!time(payload.expires_at_ms) || bytes(JSON.stringify(payload)) > 32768) fail("The sign-in update exceeds its budget.", "credential_budget");
  return payload;
}
