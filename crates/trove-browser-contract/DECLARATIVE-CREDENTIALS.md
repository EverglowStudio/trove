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
CollectionRule::matching_scope(&self, origin: &str) -> Result<&PageScope, Error>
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
  "page_scopes": [
    {"origin":"https://alpha.example","include_subdomains":false},
    {"origin":"https://alt-alpha.example","include_subdomains":false,
     "required_cookies":["gate_token"],
     "forbidden_cookie_values":[{"name":"gate_token","values":["placeholder"]}]}
  ],
  "collector": {"capability":"cookies_v1","parameters":{
    "root":"alpha.example","names":["auth_token","ct0","gate_token"]}},
  "fields": [
    {"id":"cookie","source":{"kind":"cookie_header"},"required":true,
     "validation":{"kind":"cookie","required":["auth_token"],
                   "allowed":["auth_token","ct0","gate_token"],"token_values":true}},
    {"id":"user_agent","source":{"kind":"user_agent"},"required":true,
     "validation":{"kind":"header","max_bytes":1024}}
  ]
}
```

Each entry in `page_scopes` may optionally declare `required_cookies` (additional
cookie names required only when collecting on that matched origin scope) and
`forbidden_cookie_values` (`[{ "name": "<cookie>", "values": ["<exact-value>"] }]`,
exact forbidden placeholder/sentinel values rejected only on that matched origin
scope). Omitted or empty lists serialize identically to previous declarations.
Origin-scoped cookie rules require at least one `cookie` validation field in
`fields`, must stay within any declared `allowed` cookie allowlist, and reject
duplicate cookies for every required or forbidden-value-checked cookie name.

Cookie `root` is a bounded DNS ancestor. For a scope outside that root (such as
an alias origin), the scope's own hostname is the root. Starting at the actual
selected hostname, permissions cover exact HTTP and HTTPS ancestors down to the
effective root; no global wildcard. `names:null` keeps all scoped cookies in
browser order; a names array selects only those names. Required names and finite
allowlisted names reject duplicates; other repeated auxiliary names are retained.
Cookie material is limited to 16 KiB and 128 pairs. `token_values:true` restricts
every value to nonempty ASCII `[A-Za-z0-9_-]`, at most 1024 bytes.

The other capabilities are `request_headers_v1`, `token_identity_v1`, and
`session_capture_v1`. All use these exact parameters:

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
 {"kind":"account_identity"}, {"kind":"session_check_key"},
 {"kind":"session_capture"}]
```

Header transform is `none` or `strip_bearer`; the latter accepts case-insensitive
`Bearer ` followed by one non-whitespace token. `token_identity_v1` consumes
authorization/client/session headers and the current UA, then supplies its
account identity and session check key outputs. `session_capture_v1` supplies a
CaptureV1 payload with fixed authorization/UA headers, no media or source key,
and matching refresh request ID/origin/timestamps alongside declared query
fields. Only their matching capabilities permit these special sources.

Validation variants are `header` with max_bytes (1..16384), `positive_u64`,
`hex` with length (lowercase hex), `cookie` as above, or `capture_v1`.
Material serde uses `{ "id":"field", "value":{"kind":"text","value":"..."}}`
or kind `capture_v1` with a Capture object as value. Missing optional sources
produce no material; duplicate/unknown IDs are rejected. CookieValue must equal
the uniquely named cookie in its referenced material, checked again by Rust.

## Host-only context grammar

`context` contains `initial` (constant object), `guards` and `replace`.
Each replacement is `{path:["credentials"],value:...,if_absent:false}`.
Value variants: `{kind:"field",id:"cookie"}`, `{kind:"origin"}`,
`{kind:"constant",value:...}`, or `{kind:"object",fields:{...value nodes...}}`.
Missing optional fields map to null. Paths are nonempty arrays of at most four
literal keys; no route component, prototype key, wildcard or expression.
Guards are the fixed variants in `rules.rs`; origin guards preserve stored text,
including trailing slashes. CookieSession applies to existing contexts only.
OnlyKeys may use an empty path to inspect the context root. All other stored keys
are preserved. No browser-supplied context map or executable expression exists.

## Limits

Rules, collection plans, complete refresh messages and complete native control
frames each have a 32 KiB ceiling. Stored input/output context has a 64 KiB
ceiling; overflow is `Error::Capacity`. At most 16 fields/materials, 8 page scopes,
32 context guards/replacements, four path/object levels, and a 300,000 ms
refresh/Capture lifetime. Target authorization may last longer, as before;
refresh expiry cannot exceed that target's deadline.
Permission acquisition remains a distinct user gesture; validated plans confer
no cookie permission or upstream authentication proof.
