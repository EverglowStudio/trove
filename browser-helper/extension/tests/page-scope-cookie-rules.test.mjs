import assert from "node:assert/strict";
import test from "node:test";
import { validateCollection, pageScopeForOrigin } from "../credential-rules.js";
import { collectCredentialMaterials } from "../credential-collection.js";

function multiOriginCollection() {
  return {
    page_scopes: [
      {
        origin: "https://primary.example",
        include_subdomains: false,
        required_cookies: ["member_pass"],
        forbidden_cookie_values: [{ name: "member_pass", values: ["guest", "anonymous"] }]
      },
      {
        origin: "https://sibling.example",
        include_subdomains: false
      }
    ],
    collector: {
      capability: "cookies_v1",
      parameters: {
        root: "primary.example",
        names: null
      }
    },
    fields: [
      {
        id: "cookie",
        required: true,
        source: { kind: "cookie_header" },
        validation: {
          kind: "cookie",
          required: ["session_id"],
          allowed: null,
          token_values: false
        }
      }
    ]
  };
}

function fakeApiForCookies(cookies) {
  return {
    cookies: {
      async getAllCookieStores() { return [{ id: "store-1", tabIds: [1] }]; },
      async getAll({ storeId }) {
        assert.equal(storeId, "store-1");
        return cookies;
      }
    }
  };
}

test("per-page_scope required_cookies and forbidden_cookie_values validate cleanly", () => {
  const collection = multiOriginCollection();
  validateCollection(collection);
  const primary = pageScopeForOrigin(collection, "https://primary.example");
  assert.deepEqual(primary.required_cookies, ["member_pass"]);
  assert.deepEqual(primary.forbidden_cookie_values, [{ name: "member_pass", values: ["guest", "anonymous"] }]);
  const sibling = pageScopeForOrigin(collection, "https://sibling.example");
  assert.equal(sibling.required_cookies, undefined);
  assert.equal(sibling.forbidden_cookie_values, undefined);

  // Reject forbidden rule without values or duplicate cookie names.
  const bad = multiOriginCollection();
  bad.page_scopes[0].forbidden_cookie_values = [{ name: "member_pass", values: [] }];
  assert.throws(() => validateCollection(bad));

  const badDup = multiOriginCollection();
  badDup.page_scopes[0].required_cookies = ["member_pass", "member_pass"];
  assert.throws(() => validateCollection(badDup));
});

test("origin-scoped cookie rules enforce required & forbidden values only on the matching origin", async () => {
  const collection = multiOriginCollection();
  const ua = "TroveTestUA/1.0";

  // 1) Primary origin missing scope-required `member_pass` -> rejected!
  await assert.rejects(
    () => collectCredentialMaterials(
      fakeApiForCookies([
        { name: "session_id", value: "s1", domain: ".primary.example", hostOnly: false, path: "/", storeId: "store-1" }
      ]),
      { id: 1, url: "https://primary.example/feed", origin: "https://primary.example" },
      collection,
      ua
    ),
    (err) => err?.code === "cookie_required_missing"
  );

  // 2) Primary origin carrying forbidden placeholder value `guest` -> rejected!
  await assert.rejects(
    () => collectCredentialMaterials(
      fakeApiForCookies([
        { name: "session_id", value: "s1", domain: ".primary.example", hostOnly: false, path: "/", storeId: "store-1" },
        { name: "member_pass", value: "guest", domain: ".primary.example", hostOnly: false, path: "/", storeId: "store-1" }
      ]),
      { id: 1, url: "https://primary.example/feed", origin: "https://primary.example" },
      collection,
      ua
    ),
    (err) => err?.code === "cookie_value"
  );

  // 3) Primary origin carrying real non-forbidden `member_pass` -> accepted!
  const okPrimary = await collectCredentialMaterials(
    fakeApiForCookies([
      { name: "session_id", value: "s1", domain: ".primary.example", hostOnly: false, path: "/", storeId: "store-1" },
      { name: "member_pass", value: "real-hash-99", domain: ".primary.example", hostOnly: false, path: "/", storeId: "store-1" }
    ]),
    { id: 1, url: "https://primary.example/feed", origin: "https://primary.example" },
    collection,
    ua
  );
  assert.equal(okPrimary.materials.length, 1);
  assert.match(okPrimary.materials[0].value.value, /member_pass=real-hash-99/);

  // 4) Sibling origin without `member_pass` is unaffected by primary's scope rules -> accepted!
  const okSibling = await collectCredentialMaterials(
    fakeApiForCookies([
      { name: "session_id", value: "s2", domain: ".sibling.example", hostOnly: false, path: "/", storeId: "store-1" }
    ]),
    { id: 1, url: "https://sibling.example/feed", origin: "https://sibling.example" },
    collection,
    ua
  );
  assert.equal(okSibling.materials.length, 1);
  assert.equal(okSibling.materials[0].value.value, "session_id=s2");
});

test("overlapping include_subdomains resolves to most specific suffix and optional cookie field cannot be skipped when scope requires cookies", async () => {
  const { credentialMaterials } = await import("../credential-collection.js");
  const requestCollection = {
    page_scopes: [
      { origin: "https://site.example", include_subdomains: true },
      {
        origin: "https://vip.site.example",
        include_subdomains: true,
        required_cookies: ["vip_pass"]
      }
    ],
    collector: {
      capability: "request_headers_v1",
      parameters: {
        cookie_root: "site.example",
        scope: {
          origin: "https://api.site.example",
          path: "/v1/me",
          path_match: "exact",
          required_headers: ["authorization"],
          optional_headers: ["cookie"]
        }
      }
    },
    fields: [
      {
        id: "authorization",
        required: true,
        source: { kind: "header", name: "authorization", transform: "none" },
        validation: { kind: "header", max_bytes: 512 }
      },
      {
        id: "cookie",
        required: false,
        source: { kind: "header", name: "cookie", transform: "none" },
        validation: { kind: "cookie", required: [], allowed: null, token_values: false }
      },
      {
        id: "user_agent",
        required: true,
        source: { kind: "user_agent" },
        validation: { kind: "header", max_bytes: 512 }
      }
    ]
  };
  validateCollection(requestCollection);
  // Most specific subdomain scope wins regardless of array order.
  assert.equal(
    pageScopeForOrigin(requestCollection, "https://edge.vip.site.example").origin,
    "https://vip.site.example"
  );
  // Sibling origin may omit optional cookie.
  const okRoot = credentialMaterials(requestCollection, "https://www.site.example", "TroveUA/1", {
    observation: { headers: { authorization: "Token ok" }, query: new URLSearchParams() }
  });
  assert.equal(okRoot.some((m) => m.id === "cookie"), false);
  // Specific subdomain scope with required_cookies rejects omitted cookie material.
  assert.throws(() => credentialMaterials(requestCollection, "https://edge.vip.site.example", "TroveUA/1", {
    observation: { headers: { authorization: "Token ok" }, query: new URLSearchParams() }
  }));
  // Present required cookie passes.
  const okVip = credentialMaterials(requestCollection, "https://edge.vip.site.example", "TroveUA/1", {
    observation: { headers: { authorization: "Token ok", cookie: "vip_pass=valid" }, query: new URLSearchParams() }
  });
  assert.equal(okVip.some((m) => m.id === "cookie"), true);
});
