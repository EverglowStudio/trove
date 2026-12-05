import { uuidv7 } from "./uuidv7.js";
import { bytes, exact, fail, headerText, numericId, time, uuid } from "./credential-values.js";
import { collectCookieScope, credentialStore, validateCookieHeader } from "./credential-cookies.js";
import { cookieRoot, credentialOrigin, fieldId, pageScopeForOrigin, validateCollection } from "./credential-rules.js";
import { observeSessionRequest, requestScope, usesRequestWatch } from "./credential-requests.js";

const invalid = () => fail("Invalid or incomplete site session fields. No update was sent.", "credential_session");
const text = (value) => ({ kind: "text", value });
export const cookiePolicy = (constraint, scope) => ({
  required: [...new Set([...constraint.required, ...(scope?.required_cookies ?? [])])],
  names: constraint.allowed ?? [],
  tokenValues: constraint.token_values,
  forbiddenValues: scope?.forbidden_cookie_values ?? []
});
const providerPattern = /^[A-Za-z0-9._-]{1,64}$/;
let tokenIdentityCollector = null;

export function registerTokenIdentityCollector(collector) {
  tokenIdentityCollector = typeof collector === "function" ? collector : null;
}

function cookieValue(header, name) {
  if (header === undefined) return undefined;
  const values = header.split(";").map((part) => part.trim()).filter((part) => part.slice(0, part.indexOf("=")) === name);
  if (values.length > 1) fail("A sign-in cookie that must be unique was duplicated.", "cookie_duplicate");
  return values.length ? values[0].slice(values[0].indexOf("=") + 1) : undefined;
}

function validateCapture(value, origin) {
  const page = value?.page, headers = page?.headers;
  let url;
  try { url = new URL(page?.url); } catch { invalid(); }
  if (!exact(value, ["version", "capture_id", "provider", "captured_at_ms", "expires_at_ms", "page", "media"])
      || value.version !== 1 || typeof value.provider !== "string" || !providerPattern.test(value.provider) || !uuid(value.capture_id)
      || !time(value.captured_at_ms) || !time(value.expires_at_ms) || value.expires_at_ms <= value.captured_at_ms
      || value.expires_at_ms - value.captured_at_ms > 300000 || !Array.isArray(value.media) || value.media.length
      || !exact(page, ["url", "title", "source_key", "headers"]) || page.source_key !== null || !headerText(page.title, 1024)
      || url.origin !== origin || url.username || url.password || bytes(page.url) > 16384
      || !exact(headers, ["origin", "values"]) || headers.origin !== origin || !Array.isArray(headers.values) || headers.values.length !== 2) invalid();
  const fields = new Map();
  for (const item of headers.values) {
    if (!exact(item, ["name", "value"]) || fields.has(item.name)) invalid();
    fields.set(item.name, item.value);
  }
  if (!/^Bearer [^\s]+$/.test(fields.get("authorization") ?? "") || !headerText(fields.get("authorization"))
      || !headerText(fields.get("user-agent"), 1024)) invalid();
}

function validateValue(constraint, material, origin, scope) {
  if (!exact(material, ["kind", "value"])) invalid();
  if (constraint.kind === "capture_v1") {
    if (material.kind !== "capture_v1") invalid();
    validateCapture(material.value, origin);
    return;
  }
  if (material.kind !== "text" || !headerText(material.value)) invalid();
  const value = material.value;
  switch (constraint.kind) {
    case "header": if (!headerText(value, constraint.max_bytes)) invalid(); break;
    case "positive_u64": if (!numericId(value)) invalid(); break;
    case "hex": if (value.length !== constraint.length || /[^0-9a-f]/.test(value)) invalid(); break;
    case "cookie": validateCookieHeader(value, cookiePolicy(constraint, scope)); break;
    default: invalid();
  }
}

export function validateCollectedMaterials(collection, origin, materials) {
  const scope = pageScopeForOrigin(collection, origin);
  return validateMaterialFields(collection.fields, origin, materials, scope);
}

function validateMaterialFields(fields, origin, materials, scope) {
  if (!Array.isArray(materials) || materials.length > 16 || bytes(JSON.stringify(materials)) > 32768) invalid();
  const rules = new Map(fields.map((field) => [field.id, field]));
  const values = new Map();
  for (const material of materials) {
    if (!exact(material, ["id", "value"]) || !fieldId(material.id) || values.has(material.id) || !rules.has(material.id)) invalid();
    validateValue(rules.get(material.id).validation, material.value, origin, scope);
    values.set(material.id, material.value);
  }
  const scopeRequiresCookie = (scope?.required_cookies?.length ?? 0) > 0;
  for (const field of fields) {
    const material = values.get(field.id);
    if ((field.required || (scopeRequiresCookie && field.validation.kind === "cookie")) && !material) invalid();
    if (material && field.source.kind === "cookie_value"
        && material.value !== cookieValue(values.get(field.source.field)?.value, field.source.name)) invalid();
    if (material && field.source.kind === "header" && field.source.transform === "strip_bearer"
        && /\s/.test(material.value)) invalid();
  }
  return materials;
}

export function sessionCapture(tab, observation, userAgent, requestId, expiresAt = observation.expires_at_ms, provider = "session") {
  if (!/^Bearer [^\s]+$/.test(observation.headers.authorization ?? "")) invalid();
  const captured = observation.observed_at_ms;
  const captureProvider = typeof provider === "string" && provider.startsWith("trove.") ? provider.slice(6) : provider;
  return { version: 1, capture_id: requestId, provider: captureProvider, captured_at_ms: captured,
    expires_at_ms: Math.min(observation.expires_at_ms, captured + 300000, expiresAt),
    page: { url: tab.url, title: "provider session", source_key: null,
      headers: { origin: tab.origin, values: [{ name: "authorization", value: observation.headers.authorization }, { name: "user-agent", value: userAgent }] } }, media: [] };
}

// Shared by the one-operation collector and admitted request watches.
// This is a pure validation/translation step; it performs no Chrome reads.
export function credentialMaterials(collection, origin, userAgent, values = {}) {
  const scope = pageScopeForOrigin(collection, origin);
  return validateCollectedMaterials(collection, origin, materialFields(collection.fields, origin, userAgent, values, scope));
}

export function credentialRequestMaterials(collection, origin, userAgent, values) {
  // Keep the full declaration/origin checks. Identity is validated only after
  // the token-identity collector obtains it; no placeholder enters an observation.
  const scope = pageScopeForOrigin(collection, origin);
  const fields = collection.fields.filter((field) => !["account_identity", "session_check_key"].includes(field.source.kind));
  return validateMaterialFields(fields, origin, materialFields(fields, origin, userAgent, values, scope), scope);
}

function materialFields(fields, origin, userAgent, { cookie, observation, identity, capture }, scope) {
  if (!headerText(userAgent, 1024)) invalid();
  const collected = new Map();
  for (const field of fields) {
    let value;
    const source = field.source;
    switch (source.kind) {
      case "cookie_header": value = cookie; break;
      case "user_agent": value = userAgent; break;
      case "header":
        value = observation.headers[source.name];
        if (value !== undefined && source.transform === "strip_bearer") {
          if (!/^Bearer [^\s]+$/i.test(value)) invalid();
          value = value.slice(7);
        }
        break;
      case "query": value = observation.query.get(source.name); break;
      case "cookie_value": value = cookieValue(collected.get(source.field)?.value, source.name); break;
      case "account_identity": value = identity.account_id; break;
      case "session_check_key": value = identity.check_key; break;
      case "session_capture": value = capture; break;
      default: invalid();
    }
    if (value === undefined) {
      if (field.required || ((scope?.required_cookies?.length ?? 0) > 0 && field.validation.kind === "cookie")) invalid();
      continue;
    }
    const material = source.kind === "session_capture" ? { kind: "capture_v1", value } : text(value);
    validateValue(field.validation, material, origin, scope);
    collected.set(field.id, material);
  }
  return [...collected].map(([id, value]) => ({ id, value }));
}

export async function collectCredentialMaterials(api, tab, collection, userAgent, options = {}) {
  validateCollection(collection);
  const scope = pageScopeForOrigin(collection, tab.origin);
  const now = options.now ?? Date.now;
  const expiresAt = options.expiresAt ?? now() + 300000;
  const requestId = options.requestId ?? uuidv7();
  const externalChecked = options.checked ?? ((operation) => operation());
  const checked = async (operation, diagnostic) => {
    if (options.signal?.aborted || now() >= expiresAt) invalid();
    const value = await externalChecked(operation, diagnostic);
    if (options.signal?.aborted || now() >= expiresAt) invalid();
    return value;
  };
  if (!headerText(userAgent, 1024)) invalid();
  const storeId = credentialStore(await checked(() => api.cookies.getAllCookieStores(), "cookie_store_api"), tab.id);
  const { capability } = collection.collector;
  let cookie, observation, identity, capture;
  if (capability === "cookies_v1") {
    const constraint = collection.fields.find((field) => field.source.kind === "cookie_header")?.validation;
    if (constraint) cookie = await collectCookieScope(api, tab, storeId, cookieRoot(collection, tab.origin), cookiePolicy(constraint, scope), checked);
  } else {
    observation = await checked(() => usesRequestWatch(capability) && options.readObservation
      ? options.readObservation(storeId)
      : observeSessionRequest(api, tab, requestScope(collection), { signal: options.signal, expiresAt, now }));
    cookie = observation.headers.cookie;
    if (capability === "token_identity_v1") {
      const collector = options.collectTokenIdentity ?? tokenIdentityCollector;
      if (!collector) fail("No token identity collector is registered for this provider.", "credential_rule");
      identity = await collector(api, tab, { headers: observation.headers, user_agent: userAgent },
        { ...options, checked, expiresAt, now });
    }
    if (capability === "session_capture_v1") {
      if (observation.observed_at_ms > now() || observation.expires_at_ms <= now()) invalid();
      capture = sessionCapture(tab, observation, userAgent, requestId, expiresAt, options.provider);
    }
  }
  const materials = credentialMaterials(collection, tab.origin, userAgent, { cookie, observation, identity, capture });
  if (credentialStore(await checked(() => api.cookies.getAllCookieStores(), "cookie_store_api"), tab.id) !== storeId) {
    fail("The tab's cookie store changed. No update was sent.", "cookie_store");
  }
  return { materials, storeId, observationTime: observation?.observed_at_ms === undefined ? undefined
    : { observed_at_ms: observation.observed_at_ms, expires_at_ms: observation.expires_at_ms } };
}
