//! Bounded data declarations shared by the host and browser collector.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Capture;

mod context;
mod materials;
mod validation;
pub(crate) use validation::{identifier as validate_field_id, origin as checked_origin};

pub const MAX_RULE_BYTES: usize = 32 * 1024;
pub const MAX_COLLECTION_BYTES: usize = 32 * 1024;
pub const MAX_MATERIAL_BYTES: usize = 32 * 1024;
pub const MAX_NATIVE_CONTROL_BYTES: usize = 32 * 1024;
pub const MAX_CONTEXT_BYTES: usize = 64 * 1024;
pub const MAX_FIELDS: usize = 16;
pub const MAX_SCOPES: usize = 8;
pub const MAX_CONTEXT_OPERATIONS: usize = 32;
pub const MAX_PATH_DEPTH: usize = 4;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Declaration {
    pub version: u32,
    pub provider: String,
    pub collection: CollectionRule,
    pub context: ContextRule,
}

/// Constructed only by successful validation of the complete declaration.
#[derive(Clone)]
pub struct ValidatedDeclaration(Declaration);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleRef {
    pub provider: String,
    pub artifact: String,
    pub declaration_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionRule {
    pub page_scopes: Vec<PageScope>,
    pub collector: Collector,
    pub fields: Vec<FieldRule>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CookieForbiddenValue {
    pub name: String,
    pub values: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageScope {
    pub origin: String,
    pub include_subdomains: bool,
    /// Additional cookie names required specifically when collecting on this origin scope.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_cookies: Vec<String>,
    /// Cookie values forbidden (e.g. sentinel/placeholder values) on this origin scope.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forbidden_cookie_values: Vec<CookieForbiddenValue>,
}

/// These are built-in algorithms, never downloaded executable code.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "capability",
    content = "parameters",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Collector {
    CookiesV1(CookieParameters),
    RequestHeadersV1(RequestParameters),
    TokenIdentityV1(RequestParameters),
    SessionCaptureV1(RequestParameters),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CookieParameters {
    /// The selected page host and each ancestor through this root require
    /// explicit HTTP and HTTPS permissions, requested by a user gesture.
    pub root: String,
    /// None preserves the complete scoped Cookie header and browser order.
    pub names: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestParameters {
    pub scope: RequestScope,
    /// Cookie-store selection is still anchored to the authorized browser tab.
    pub cookie_root: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestScope {
    pub origin: String,
    pub path: String,
    pub path_match: PathMatch,
    pub required_headers: Vec<String>,
    pub optional_headers: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathMatch {
    Exact,
    Prefix,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldRule {
    pub id: String,
    pub source: FieldSource,
    pub required: bool,
    pub validation: MaterialConstraint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FieldSource {
    CookieHeader,
    UserAgent,
    Header {
        name: String,
        transform: HeaderTransform,
    },
    Query {
        name: String,
    },
    CookieValue {
        field: String,
        name: String,
    },
    AccountIdentity,
    SessionCheckKey,
    SessionCapture,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HeaderTransform {
    None,
    StripBearer,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MaterialConstraint {
    Header {
        max_bytes: usize,
    },
    PositiveU64,
    Hex {
        length: usize,
    },
    Cookie {
        required: Vec<String>,
        allowed: Option<Vec<String>>,
        /// Restricted ASCII tokens, individually at most 1024 bytes.
        token_values: bool,
    },
    CaptureV1,
}

// Secret-bearing material deliberately has no Debug implementation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Material {
    pub id: String,
    pub value: MaterialValue,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum MaterialValue {
    Text(String),
    CaptureV1(Capture),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextRule {
    pub initial: BTreeMap<String, Value>,
    pub guards: Vec<ContextGuard>,
    pub replace: Vec<ContextReplacement>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContextGuard {
    Equals {
        path: Vec<String>,
        value: Value,
    },
    Absent {
        path: Vec<String>,
    },
    AllowedOrigin {
        path: Vec<String>,
        origins: Vec<String>,
    },
    OriginMatches {
        path: Vec<String>,
    },
    OneOfPresent {
        paths: Vec<Vec<String>>,
    },
    CookieSession {
        path: Vec<String>,
        allow_anonymous: bool,
    },
    KindIfPresent {
        path: Vec<String>,
        expected: String,
    },
    OnlyKeys {
        path: Vec<String>,
        keys: Vec<String>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextReplacement {
    pub path: Vec<String>,
    pub value: ContextValue,
    pub if_absent: bool,
}

/// A bounded object constructor. No expressions, interpolation or JSONPath.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContextValue {
    Field {
        id: String,
    },
    Origin,
    Constant {
        value: Value,
    },
    Object {
        fields: BTreeMap<String, ContextValue>,
    },
}
