import { bytes, exact, fail } from "./credential-values.js";

const invalid = () => fail("Invalid or unsupported credential collection rule.", "credential_rule");
const boundedText = (value, max) => typeof value === "string" && value.length > 0 && bytes(value) <= max
  && !/[\u0000-\u001f\u007f-\u009f]/.test(value);

export function validateRuleRef(value) {
  if (!exact(value, ["provider", "artifact", "declaration_digest"])
      || !boundedText(value.provider, 64) || /[^A-Za-z0-9._-]/.test(value.provider) || !boundedText(value.artifact, 1024)
      || typeof value.declaration_digest !== "string" || value.declaration_digest.length !== 64
      || /[^a-f0-9]/.test(value.declaration_digest)) invalid();
  return value;
}

const forbidden = new Set(["__proto__", "prototype", "constructor"]);
export const fieldId = (value) => typeof value === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(value) && !forbidden.has(value);
const cookieName = (value) => boundedText(value, 128) && !/[^A-Za-z0-9_-]/.test(value) && !forbidden.has(value);
const headerName = (value) => boundedText(value, 128) && /^[!#$%&'*+.^_`|~0-9a-z-]+$/.test(value)
  && !forbidden.has(value) && !/^(?:sec-|proxy-|x-forwarded-)/.test(value)
  && !["host", "connection", "content-length", "transfer-encoding", "set-cookie"].includes(value);
const list = (values, check, max = 16, minimum = 0) => Array.isArray(values) && values.length >= minimum && values.length <= max
  && values.every(check) && new Set(values).size === values.length;
const hostname = (value) => typeof value === "string" && value.length <= 253 && value.includes(".")
  && value.split(".").every((part) => part.length <= 63 && /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/.test(part))
  && !/^\d+(?:\.\d+){3}$/.test(value);
const within = (host, root) => host === root || host.endsWith(`.${root}`);

function originUrl(value) {
  let url;
  try { url = new URL(value); } catch { invalid(); }
  if (typeof value !== "string" || url.origin !== value || url.protocol !== "https:" || url.port
      || !hostname(url.hostname)) invalid();
  return url;
}

function validateConstraint(value) {
  switch (value?.kind) {
    case "header":
      if (!exact(value, ["kind", "max_bytes"]) || !Number.isSafeInteger(value.max_bytes) || value.max_bytes < 1 || value.max_bytes > 16384) invalid();
      break;
    case "positive_u64": case "capture_v1":
      if (!exact(value, ["kind"])) invalid();
      break;
    case "hex":
      if (!exact(value, ["kind", "length"]) || !Number.isSafeInteger(value.length) || value.length < 1 || value.length > 1024) invalid();
      break;
    case "cookie":
      if (!exact(value, ["kind", "required", "allowed", "token_values"]) || !list(value.required, cookieName, 16)
          || !(value.allowed === null || list(value.allowed, cookieName, 16, 1)) || typeof value.token_values !== "boolean"
          || (value.token_values && value.allowed === null) || (value.allowed && value.required.some((name) => !value.allowed.includes(name)))) invalid();
      break;
    default: invalid();
  }
}

const cookieValuePattern = /^[\x21-\x7e]{1,1024}$/;
const validCookieForbiddenValue = (value) => typeof value === "string" && cookieValuePattern.test(value)
  && !value.includes("\\") && !value.includes(";");
const validForbiddenCookieRules = (rules) => {
  if (!Array.isArray(rules) || rules.length > 16) return false;
  const seenNames = new Set();
  for (const rule of rules) {
    if (!exact(rule, ["name", "values"]) || !cookieName(rule.name) || seenNames.has(rule.name)) return false;
    seenNames.add(rule.name);
    if (!Array.isArray(rule.values) || rule.values.length < 1 || rule.values.length > 16) return false;
    const seenValues = new Set();
    for (const val of rule.values) {
      if (!validCookieForbiddenValue(val) || seenValues.has(val)) return false;
      seenValues.add(val);
    }
  }
  return true;
};

export function validateCollection(value) {
  if (!exact(value, ["page_scopes", "collector", "fields"]) || bytes(JSON.stringify(value)) > 32768
      || !Array.isArray(value.page_scopes) || value.page_scopes.length < 1 || value.page_scopes.length > 8
      || !Array.isArray(value.fields) || value.fields.length < 1 || value.fields.length > 16
      || !exact(value.collector, ["capability", "parameters"])) invalid();
  const origins = new Set();
  let hasScopeCookieRules = false;
  for (const page of value.page_scopes) {
    const scopeKeys = ["origin", "include_subdomains",
      ...(Object.hasOwn(page ?? {}, "required_cookies") ? ["required_cookies"] : []),
      ...(Object.hasOwn(page ?? {}, "forbidden_cookie_values") ? ["forbidden_cookie_values"] : [])];
    if (!exact(page, scopeKeys) || typeof page.include_subdomains !== "boolean" || origins.has(page.origin)) invalid();
    if (Object.hasOwn(page, "required_cookies") && !list(page.required_cookies, cookieName, 16)) invalid();
    if (Object.hasOwn(page, "forbidden_cookie_values") && !validForbiddenCookieRules(page.forbidden_cookie_values)) invalid();
    if ((page.required_cookies?.length ?? 0) > 0 || (page.forbidden_cookie_values?.length ?? 0) > 0) {
      hasScopeCookieRules = true;
    }
    originUrl(page.origin);
    origins.add(page.origin);
  }
  const { capability, parameters } = value.collector;
  const cookies = capability === "cookies_v1";
  if (!["cookies_v1", "request_headers_v1", "token_identity_v1", "session_capture_v1"].includes(capability)) invalid();
  let root, scope;
  if (cookies) {
    if (!exact(parameters, ["root", "names"]) || !(parameters.names === null || list(parameters.names, cookieName, 16, 1))) invalid();
    root = parameters.root;
  } else {
    if (!exact(parameters, ["scope", "cookie_root"])) invalid();
    root = parameters.cookie_root;
    scope = parameters.scope;
    if (!exact(scope, ["origin", "path", "path_match", "required_headers", "optional_headers"]) || !boundedText(scope.path, 1024)
        || scope.path.length < 2 || !scope.path.startsWith("/") || /[?#*\\\s]/.test(scope.path)
        || !["exact", "prefix"].includes(scope.path_match) || !list(scope.required_headers, headerName, 16, 1)
        || !list(scope.optional_headers, headerName) || scope.required_headers.length + scope.optional_headers.length > 16
        || scope.optional_headers.some((name) => scope.required_headers.includes(name))) invalid();
    originUrl(scope.origin);
    if (new URL(`${scope.origin}${scope.path}`).pathname !== scope.path) invalid();
    if (capability === "token_identity_v1" || capability === "session_capture_v1") {
      if (value.page_scopes.some((page) => page.include_subdomains) || scope.optional_headers.length) invalid();
    }
  }
  if (!hostname(root) || !value.page_scopes.some((page) => within(new URL(page.origin).hostname, root))) invalid();
  const fields = new Map();
  for (const field of value.fields) {
    if (!exact(field, ["id", "source", "required", "validation"]) || !fieldId(field.id)
        || fields.has(field.id) || typeof field.required !== "boolean") invalid();
    validateConstraint(field.validation);
    const source = field.source, constraint = field.validation;
    switch (source?.kind) {
      case "user_agent":
        if (!exact(source, ["kind"]) || constraint.kind !== "header" || constraint.max_bytes > 1024) invalid();
        break;
      case "cookie_header":
        if (!exact(source, ["kind"]) || !cookies || constraint.kind !== "cookie"
            || JSON.stringify(constraint.allowed) !== JSON.stringify(parameters.names)) invalid();
        break;
      case "header":
        if (!exact(source, ["kind", "name", "transform"]) || cookies || !headerName(source.name)
            || ![...scope.required_headers, ...scope.optional_headers].includes(source.name)
            || !["none", "strip_bearer"].includes(source.transform) || (source.name !== "cookie" && constraint.kind !== "header")
            || (source.name === "cookie" && (source.transform !== "none" || constraint.kind !== "cookie"))) invalid();
        break;
      case "query":
        if (!exact(source, ["kind", "name"]) || cookies || !fieldId(source.name) || ["cookie", "capture_v1"].includes(constraint.kind)) invalid();
        break;
      case "cookie_value":
        if (!exact(source, ["kind", "field", "name"]) || !fieldId(source.field) || !cookieName(source.name)
            || fields.get(source.field)?.validation.kind !== "cookie" || ["cookie", "capture_v1"].includes(constraint.kind)) invalid();
        break;
      case "account_identity": case "session_check_key":
        if (!exact(source, ["kind"]) || capability !== "token_identity_v1" || !field.required
            || constraint.kind !== (source.kind === "account_identity" ? "positive_u64" : "header")) invalid();
        break;
      case "session_capture":
        if (!exact(source, ["kind"]) || capability !== "session_capture_v1" || !field.required || constraint.kind !== "capture_v1") invalid();
        break;
      default: invalid();
    }
    fields.set(field.id, field);
  }
  if (capability === "token_identity_v1" && ["account_identity", "session_check_key"].some((kind) => !value.fields.some((field) => field.source.kind === kind))) invalid();
  if (capability === "session_capture_v1" && (!value.fields.some((field) => field.source.kind === "session_capture")
      || !value.fields.some((field) => field.source.kind === "query" && field.source.name === "secret" && field.required
        && field.validation.kind === "hex" && field.validation.length === 16))) invalid();
  if (hasScopeCookieRules) {
    const cookieFields = value.fields.filter((field) => field.validation.kind === "cookie");
    if (!cookieFields.length) invalid();
    for (const page of value.page_scopes) {
      const names = [
        ...(page.required_cookies ?? []),
        ...(page.forbidden_cookie_values ?? []).map((rule) => rule.name)
      ];
      for (const name of names) {
        if (cookieFields.some((field) => field.validation.allowed !== null && !field.validation.allowed.includes(name))) {
          invalid();
        }
      }
    }
  }
  return value;
}

export function pageScopeForOrigin(collection, origin) {
  validateCollection(collection);
  const url = originUrl(origin);
  const exactMatch = collection.page_scopes.find((scope) => scope.origin === origin);
  if (exactMatch) return exactMatch;
  const subMatch = collection.page_scopes.find((scope) => scope.include_subdomains && within(url.hostname, new URL(scope.origin).hostname));
  if (!subMatch) fail("The current site does not match the authorized collection rule.", "credential_origin");
  return subMatch;
}

export function credentialOrigin(collection, origin) {
  pageScopeForOrigin(collection, origin);
  return origin;
}

export function cookieRoot(collection, origin) {
  credentialOrigin(collection, origin);
  const host = new URL(origin).hostname;
  const root = collection.collector.capability === "cookies_v1" ? collection.collector.parameters.root : collection.collector.parameters.cookie_root;
  return within(host, root) ? root : new URL(collection.page_scopes.find((scope) => scope.origin === origin
    || scope.include_subdomains && within(host, new URL(scope.origin).hostname)).origin).hostname;
}

export function credentialPermissions(collection, origin) {
  credentialOrigin(collection, origin);
  const origins = [`${origin}/*`], permissions = ["cookies"];
  if (collection.collector.capability === "cookies_v1") {
    const root = cookieRoot(collection, origin);
    let host = new URL(origin).hostname;
    for (;;) {
      for (const scheme of ["https", "http"]) if (!origins.includes(`${scheme}://${host}/*`)) origins.push(`${scheme}://${host}/*`);
      if (host === root) break;
      host = host.slice(host.indexOf(".") + 1);
    }
  } else {
    const api = `${collection.collector.parameters.scope.origin}/*`;
    if (!origins.includes(api)) origins.push(api);
    permissions.push("webRequest");
  }
  return { origins, permissions };
}
