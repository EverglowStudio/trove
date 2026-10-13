import { credentialTab as selectTab, prepareSessionRefresh as refresh, collectCredentialMaterials } from "../credentials.js";
import { cookiePolicy, validateCollectedMaterials } from "../credential-collection.js";
import { cookieRoot, credentialPermissions as permissions, credentialOrigin as origin } from "../credential-rules.js";
import { siteCredentialCookies as cookies, validateCookieHeader as header } from "../credential-cookies.js";

const SYNTHETIC_DECLARATIONS = {
  "trove.alpha": {
    version: 1,
    provider: "trove.alpha",
    collection: {
      page_scopes: [
        { origin: "https://alpha.example", include_subdomains: false },
        { origin: "https://alt-alpha.example", include_subdomains: false }
      ],
      collector: { capability: "cookies_v1", parameters: { root: "alpha.example", names: ["auth_token", "ct0"] } },
      fields: [
        { id: "cookie", source: { kind: "cookie_header" }, required: true, validation: { kind: "cookie", required: ["auth_token"], allowed: ["auth_token", "ct0"], token_values: true } },
        { id: "user_agent", source: { kind: "user_agent" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.beta": {
    version: 1,
    provider: "trove.beta",
    collection: {
      page_scopes: [{ origin: "https://beta.example", include_subdomains: true }],
      collector: { capability: "cookies_v1", parameters: { root: "beta.example", names: null } },
      fields: [
        { id: "cookie", source: { kind: "cookie_header" }, required: true, validation: { kind: "cookie", required: ["BETA_SESS"], allowed: null, token_values: false } },
        { id: "user_agent", source: { kind: "user_agent" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.gamma": {
    version: 1,
    provider: "trove.gamma",
    collection: {
      page_scopes: [
        { origin: "https://www.gamma.example", include_subdomains: false },
        { origin: "https://gamma.example", include_subdomains: false }
      ],
      collector: { capability: "cookies_v1", parameters: { root: "gamma.example", names: null } },
      fields: [
        { id: "cookie", source: { kind: "cookie_header" }, required: true, validation: { kind: "cookie", required: ["session_id"], allowed: null, token_values: false } },
        { id: "user_agent", source: { kind: "user_agent" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.flat-api": {
    version: 1,
    provider: "trove.flat-api",
    collection: {
      page_scopes: [{ origin: "https://flat.example", include_subdomains: false }],
      collector: { capability: "cookies_v1", parameters: { root: "flat.example", names: null } },
      fields: [
        { id: "cookie", source: { kind: "cookie_header" }, required: true, validation: { kind: "cookie", required: ["uid", "uid_sig"], allowed: null, token_values: false } },
        { id: "user_agent", source: { kind: "user_agent" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.flat-session": {
    version: 1,
    provider: "trove.flat-session",
    collection: {
      page_scopes: [{ origin: "https://www.flat-session.example", include_subdomains: false }],
      collector: { capability: "cookies_v1", parameters: { root: "flat-session.example", names: null } },
      fields: [
        { id: "cookie", source: { kind: "cookie_header" }, required: true, validation: { kind: "cookie", required: ["SESS_TOKEN"], allowed: null, token_values: false } },
        { id: "user_agent", source: { kind: "user_agent" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.multi-origin": {
    version: 1,
    provider: "trove.multi-origin",
    collection: {
      page_scopes: [
        { origin: "https://primary.example", include_subdomains: false },
        { origin: "https://mirror.example", include_subdomains: false }
      ],
      collector: { capability: "cookies_v1", parameters: { root: "primary.example", names: null } },
      fields: [
        { id: "cookie", source: { kind: "cookie_header" }, required: true, validation: { kind: "cookie", required: ["member_id", "pass_hash"], allowed: null, token_values: false } },
        { id: "user_agent", source: { kind: "user_agent" }, required: false, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.headers": {
    version: 1,
    provider: "trove.headers",
    collection: {
      page_scopes: [{ origin: "https://headers.example", include_subdomains: false }],
      collector: {
        capability: "request_headers_v1",
        parameters: {
          scope: { origin: "https://api.headers.example", path: "/api/", path_match: "prefix", required_headers: ["authorization"], optional_headers: ["cookie", "x-client-data"] },
          cookie_root: "headers.example"
        }
      },
      fields: [
        { id: "authorization", source: { kind: "header", name: "authorization", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "cookie", source: { kind: "header", name: "cookie", transform: "none" }, required: false, validation: { kind: "cookie", required: [], allowed: null, token_values: false } },
        { id: "client_data", source: { kind: "header", name: "x-client-data", transform: "none" }, required: false, validation: { kind: "header", max_bytes: 16384 } },
        { id: "user_agent", source: { kind: "user_agent" }, required: true, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.cookie-bound": {
    version: 1,
    provider: "trove.cookie-bound",
    collection: {
      page_scopes: [{ origin: "https://bound.example", include_subdomains: false }],
      collector: {
        capability: "request_headers_v1",
        parameters: {
          scope: { origin: "https://bound.example", path: "/api2/v2/", path_match: "prefix", required_headers: ["cookie", "x-bc", "app-token", "x-rev"], optional_headers: [] },
          cookie_root: "bound.example"
        }
      },
      fields: [
        { id: "cookie", source: { kind: "header", name: "cookie", transform: "none" }, required: true, validation: { kind: "cookie", required: ["auth_id"], allowed: null, token_values: false } },
        { id: "user_agent", source: { kind: "user_agent" }, required: true, validation: { kind: "header", max_bytes: 1024 } },
        { id: "auth_id", source: { kind: "cookie_value", field: "cookie", name: "auth_id" }, required: true, validation: { kind: "positive_u64" } },
        { id: "x_bc", source: { kind: "header", name: "x-bc", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "app_token", source: { kind: "header", name: "app-token", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "x_rev", source: { kind: "header", name: "x-rev", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } }
      ]
    }
  },
  "trove.bearer": {
    version: 1,
    provider: "trove.bearer",
    collection: {
      page_scopes: [{ origin: "https://bearer.example", include_subdomains: false }],
      collector: {
        capability: "request_headers_v1",
        parameters: {
          scope: { origin: "https://api.bearer.example", path: "/drive/v1/", path_match: "prefix", required_headers: ["authorization", "x-device-id"], optional_headers: ["x-captcha-token"] },
          cookie_root: "bearer.example"
        }
      },
      fields: [
        { id: "device_id", source: { kind: "header", name: "x-device-id", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 256 } },
        { id: "access_token", source: { kind: "header", name: "authorization", transform: "strip_bearer" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "captcha_token", source: { kind: "header", name: "x-captcha-token", transform: "none" }, required: false, validation: { kind: "header", max_bytes: 16384 } },
        { id: "user_agent", source: { kind: "user_agent" }, required: true, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.identity": {
    version: 1,
    provider: "trove.identity",
    collection: {
      page_scopes: [
        { origin: "https://identity.example", include_subdomains: false },
        { origin: "https://www.identity.example", include_subdomains: false }
      ],
      collector: {
        capability: "token_identity_v1",
        parameters: {
          scope: { origin: "https://api.identity.example", path: "/api/v1/", path_match: "prefix", required_headers: ["authorization", "x-client-id", "x-session-id"], optional_headers: [] },
          cookie_root: "identity.example"
        }
      },
      fields: [
        { id: "account_id", source: { kind: "account_identity" }, required: true, validation: { kind: "positive_u64" } },
        { id: "auth_token", source: { kind: "header", name: "authorization", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "client_id", source: { kind: "header", name: "x-client-id", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "session_id", source: { kind: "header", name: "x-session-id", transform: "none" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "check_key", source: { kind: "session_check_key" }, required: true, validation: { kind: "header", max_bytes: 16384 } },
        { id: "user_agent", source: { kind: "user_agent" }, required: true, validation: { kind: "header", max_bytes: 1024 } }
      ]
    }
  },
  "trove.session": {
    version: 1,
    provider: "trove.session",
    collection: {
      page_scopes: [{ origin: "https://www.session.example", include_subdomains: false }],
      collector: {
        capability: "session_capture_v1",
        parameters: {
          scope: { origin: "https://www.session.example", path: "/api/user/info", path_match: "exact", required_headers: ["authorization"], optional_headers: [] },
          cookie_root: "session.example"
        }
      },
      fields: [
        { id: "secret", source: { kind: "query", name: "secret" }, required: true, validation: { kind: "hex", length: 16 } },
        { id: "capture", source: { kind: "session_capture" }, required: true, validation: { kind: "capture_v1" } }
      ]
    }
  }
};

export const SYNTHETIC_PROVIDERS = Object.keys(SYNTHETIC_DECLARATIONS).sort();
export const declaration = (provider) => {
  const entry = SYNTHETIC_DECLARATIONS[provider];
  if (!entry) throw new Error(`Unknown synthetic fixture provider: ${provider}`);
  return structuredClone(entry);
};
export const rule = (provider = "trove.alpha") => declaration(provider).collection;
export const binding = (provider = "trove.alpha") => ({ collection: rule(provider), rule_ref: { provider, artifact: "synthetic-artifact", declaration_digest: "a".repeat(64) } });
export const materials = (values) => Object.entries(values).filter(([, value]) => value !== null && value !== undefined)
  .map(([id, value]) => ({ id, value: { kind: typeof value === "string" ? "text" : "capture_v1", value } }));
export const materialObject = (values) => Object.fromEntries(values.map(({ id, value }) => [id, value.value]));
export const credentialTab = (tab, provider = "trove.alpha") => selectTab(tab, rule(provider));
export const credentialOrigin = (provider, value) => origin(rule(provider), value);
export const credentialPermissions = (provider, value) => permissions(rule(provider), value);
export const siteCredentialCookies = (values, tab, store, provider) => cookies(values, tab, store,
  cookieRoot(rule(provider), new URL(tab.url).origin), cookiePolicy(rule(provider).fields.find((field) => field.validation.kind === "cookie").validation));
export const validateCookieHeader = (provider, value) => header(value, cookiePolicy(rule(provider).fields.find((field) => field.validation.kind === "cookie").validation));
export const credentialCookies = (auth, csrf, tab, store) => siteCredentialCookies([...auth, ...csrf], tab, store, "trove.alpha");
export const prepareCredentialRefresh = (target, origin, cookie, user_agent, requestId, now) => refresh(target, origin, materials({ cookie, user_agent }), requestId, now);
export const prepareSessionRefresh = (target, origin, values, requestId, now) => refresh(target, origin, materials(values), requestId, now);
export const validateCredentialSession = (provider, origin, values) => validateCollectedMaterials(rule(provider), origin, materials(values));
export const collectCredentialSession = async (api, tab, provider, userAgent, options) => {
  const result = await collectCredentialMaterials(api, tab, rule(provider), userAgent, { provider, ...options });
  return { session: materialObject(result.materials), storeId: result.storeId };
};
