import assert from "node:assert/strict";
import test from "node:test";
import { collectCookieScope, siteCredentialCookies } from "../credential-cookies.js";

const tab = { id: 7, url: "https://account.synthetic.invalid/home" };
const policy = { required: ["session"], names: ["session", "csrf"], tokenValues: true };
const cookie = (name, extras = {}) => ({ name, value: "synthetic-value", storeId: "selected", domain: ".synthetic.invalid", path: "/", ...extras });

test("a finite cookie projection reads only named values in the selected store without knowing a provider", async () => {
  const calls = [], api = { cookies: { async getAll(query) { calls.push(query); return query.name === "csrf" ? [] : [cookie(query.name)]; } } };
  assert.equal(await collectCookieScope(api, tab, "selected", "synthetic.invalid", policy, (op) => op()), "session=synthetic-value");
  assert.deepEqual(calls, policy.names.map((name) => ({ url: tab.url, name, storeId: "selected" })));
  for (const values of [null, [cookie("session"), cookie("session")], [cookie("unrequested")]]) {
    api.cookies.getAll = async () => values;
    await assert.rejects(collectCookieScope(api, tab, "selected", "synthetic.invalid", policy, (op) => op()));
  }
});

test("full Cookie projection preserves auxiliary scope order while retaining the required-name and 128-pair contracts", () => {
  const full = { required: ["session"], names: [], tokenValues: false };
  const values = [cookie("session"), cookie("aux", { value: '{"a":true,"b":1}' }), cookie("aux", { value: "host", domain: "account.synthetic.invalid" })];
  assert.equal(siteCredentialCookies(values, tab, "selected", "synthetic.invalid", full),
    'session=synthetic-value; aux={"a":true,"b":1}; aux=host');
  for (const invalid of [values.slice(1), [...values, values[0]], [cookie("session", { value: "" })],
    [cookie("session", { value: "bad,token" })], [cookie("session", { partitionKey: undefined })],
    [cookie("session", { storeId: "other" })], [cookie("session", { path: "/different" })],
    [cookie("session", { domain: ".invalid" })], [cookie("session", { domain: ".evil.invalid" })]]) {
    assert.throws(() => siteCredentialCookies(invalid, tab, "selected", "synthetic.invalid", full));
  }
  const limit = [cookie("session"), ...Array.from({ length: 127 }, () => cookie("aux"))];
  assert.ok(siteCredentialCookies(limit, tab, "selected", "synthetic.invalid", full));
  assert.throws(() => siteCredentialCookies([...limit, cookie("aux")], tab, "selected", "synthetic.invalid", full));
});
