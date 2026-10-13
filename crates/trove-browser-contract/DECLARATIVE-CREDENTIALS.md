# Declarative browser credential contract

The concrete serde types are in `src/rules.rs`, exported as
`trove_browser_contract::rules`. All structured objects deny unknown fields.
`Material` and `MaterialValue` contain secrets and deliberately omit `Debug`.

## Shared envelope and host API

`CredentialTarget` retains its original ten fields and adds `rule_ref: RuleRef`
and `collection: CollectionRule`. `CredentialRefresh` retains version,
request_id, session_id, provider, origin, captured_at_ms and expires_at_ms;
`session` is removed and replaced by `rule_ref` and `materials: Vec<Material>`.

```rust
Declaration::parse(bytes: &[u8]) -> Result<Declaration, Error>
Declaration::validate(&self) -> Result<ValidatedDeclaration, Error>
Declaration::rule_ref(&self, artifact: &str) -> Result<RuleRef, Error>
Declaration::apply_context(&self, previous: Option<&[u8]>,
    refresh: &CredentialRefresh, now_ms: u64) -> Result<Vec<u8>, Error>
ValidatedDeclaration::provider(&self) -> &str
ValidatedDeclaration::collection(&self) -> &CollectionRule
ValidatedDeclaration::rule_ref(&self, artifact: &str) -> Result<RuleRef, Error>
ValidatedDeclaration::apply_context(&self, previous: Option<&[u8]>,
    refresh: &CredentialRefresh, now_ms: u64) -> Result<Vec<u8>, Error>
CollectionRule::validate(&self) -> Result<(), Error>
CollectionRule::validate_origin(&self, origin: &str) -> Result<(), Error>
CredentialRefresh::validate_for(&self, target: &CredentialTarget,
    now_ms: u64) -> Result<(), Error>
```

The declaration digest is lowercase BLAKE3 of deterministic serde serialization
of the validated complete declaration, converted to a JSON value with every
object recursively sorted by key; array order is preserved. `RuleRef` is exactly
`{provider, artifact, declaration_digest}`. The host compares the entire ref and
keeps the registered declaration bound to the artifact through the existing CAS.

## Collection wire grammar

```json
{
  "collector": {"capability":"cookies_v1","parameters":{
  "fields": [
    {"id":"cookie","source":{"kind":"cookie_header"},"required":true,
     "validation":{"kind":"cookie","required":["auth_token"],
    {"id":"user_agent","source":{"kind":"user_agent"},"required":true,
     "validation":{"kind":"header","max_bytes":1024}}
  ]
}
```

```json
{"scope":{"origin":"https://api.example.com","path":"/api/",
          "path_match":"prefix","required_headers":["authorization"],
          "optional_headers":["cookie"]},"cookie_root":"example.com"}
```

`path_match` is `exact` or `prefix`; a root-only path, wildcards, queries,
fragments, userinfo and noncanonical/non-HTTPS origins are rejected. Collection
observes the existing same-tab, top-frame GET XHR/2xx contract. Request headers
are finite lowercase names. Query sources require exactly one named parameter.

Field source variants are exactly:

```json
[{"kind":"cookie_header"}, {"kind":"user_agent"},
 {"kind":"header","name":"authorization","transform":"strip_bearer"},
 {"kind":"query","name":"secret"},
 {"kind":"cookie_value","field":"cookie","name":"auth_id"},
```

Validation variants are `header` with max_bytes (1..16384), `positive_u64`,
`hex` with length (lowercase hex), `cookie` as above, or `capture_v1`.
Material serde uses `{ "id":"field", "value":{"kind":"text","value":"..."}}`
or kind `capture_v1` with a Capture object as value. Missing optional sources
produce no material; duplicate/unknown IDs are rejected. CookieValue must equal
the uniquely named cookie in its referenced material, checked again by Rust.

## Host-only context grammar

## Limits

Rules, collection plans, complete refresh messages and complete native control
frames each have a 32 KiB ceiling. Stored input/output context has a 64 KiB
ceiling; overflow is `Error::Capacity`. At most 16 fields/materials, 8 page scopes,
32 context guards/replacements, four path/object levels, and a 300,000 ms
refresh/Capture lifetime. Target authorization may last longer, as before;
refresh expiry cannot exceed that target's deadline.
Permission acquisition remains a distinct user gesture; validated plans confer
no cookie permission or upstream authentication proof.
