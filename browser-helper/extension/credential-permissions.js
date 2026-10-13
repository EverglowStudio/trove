import { bytes, exact, fail, immutable, time } from "./credential-values.js";
import { credentialPermissions, validateCollection, validateRuleRef } from "./credential-rules.js";

// Popup-only projection of a validated native request. It contains no account
// labels, page paths, context mapping or captured values and is never persisted.
export function validatePermissionPlan(value, now = Date.now()) {
  if (!exact(value, ["rule_ref", "collection", "origin", "tab_id", "expires_at_ms", "permissions"])
      || bytes(JSON.stringify(value)) > 32768 || !time(value.expires_at_ms)
      || value.expires_at_ms <= now || value.expires_at_ms > now + 300_000
      || !Number.isSafeInteger(value.tab_id) || value.tab_id < 0) {
    fail("The sign-in permission plan is unavailable or expired.", "credential_target");
  }
  validateRuleRef(value.rule_ref);
  validateCollection(value.collection);
  const expected = credentialPermissions(value.collection, value.origin);
  if (!exact(value.permissions, ["origins", "permissions"])
      || JSON.stringify(value.permissions.origins) !== JSON.stringify(expected.origins)
      || JSON.stringify(value.permissions.permissions) !== JSON.stringify(expected.permissions)) {
    fail("The sign-in permission plan does not match its collection scope.", "credential_target");
  }
  return immutable(structuredClone(value));
}
