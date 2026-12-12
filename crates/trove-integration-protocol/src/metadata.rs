//! Bounded metadata lookup DTOs and validation over `trove.integration.v1`.
use crate::{validate, *};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_METADATA_BATCH_SIZE: u32 = 200;
pub const MAX_METADATA_CANDIDATES: u32 = 8;
pub const MAX_METADATA_URL_PATTERNS: usize = 64;
pub const DEFAULT_METADATA_RESPONSE_BYTES: u32 = 384 * 1024;
pub const MIN_METADATA_RESPONSE_BYTES: u32 = 16 * 1024;
pub const MAX_METADATA_RESPONSE_BYTES: u32 = 448 * 1024;
pub const MAX_METADATA_SUMMARY_BYTES: usize = 2 * 1024;
pub const MAX_METADATA_BODY_BYTES: usize = 256 * 1024;
pub const MAX_METADATA_EXT_BYTES: usize = 4 * 1024;
pub const MAX_METADATA_EXT_DEPTH: usize = 16;
pub const MAX_METADATA_CONFIDENCE_BPS: u16 = 10_000;
pub const MAX_METADATA_REQUESTED_FIELDS: usize = 64;
pub const MAX_METADATA_ALIASES: usize = 64;
pub const MAX_METADATA_AUTHORS: usize = 128;
pub const MAX_METADATA_TAGS: usize = 512;
pub const MAX_METADATA_COLLECTIONS: usize = 32;
pub const ALLOWED_METADATA_BODY_FORMATS: &[&str] =
    &["plain", "markdown", "html", "bbcode", "richtext", "json"];

const MIN_PUBLISHED_MS: i64 = -62_135_596_800_000; // 0001-01-01T00:00:00Z
const MAX_PUBLISHED_MS: i64 = 253_402_300_799_999; // 9999-12-31T23:59:59.999Z

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataLookupAuthMode {
    Anonymous,
    OptionalAccount,
    RequiredAccount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataLookupKeyKind {
    CanonicalExternalId,
    Url,
    ContentHash,
    ReleaseCode,
    TitleHints,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LookupHints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_year: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_terms: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TitleHints {
    pub title: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_year: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_day: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetadataLookupKey {
    CanonicalExternalId {
        provider: String,
        key: String,
    },
    Url {
        url: String,
    },
    ContentHash {
        algorithm: String,
        digest: String,
    },
    ReleaseCode {
        code: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hints: Option<LookupHints>,
    },
    TitleHints {
        hints: TitleHints,
    },
}

impl MetadataLookupKey {
    pub fn kind(&self) -> MetadataLookupKeyKind {
        match self {
            Self::CanonicalExternalId { .. } => MetadataLookupKeyKind::CanonicalExternalId,
            Self::Url { .. } => MetadataLookupKeyKind::Url,
            Self::ContentHash { .. } => MetadataLookupKeyKind::ContentHash,
            Self::ReleaseCode { .. } => MetadataLookupKeyKind::ReleaseCode,
            Self::TitleHints { .. } => MetadataLookupKeyKind::TitleHints,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataEntityKind {
    Work,
    Author,
    Collection,
    Tag,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataSourceTier {
    Official,
    PreferredIndex,
    Community,
    Fallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataLookupStatus {
    Verified,
    Retryable,
    Unavailable,
    Conflict,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataLookupQuery {
    pub query_id: String,
    pub key: MetadataLookupKey,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requested_fields: Vec<String>,
    pub max_candidates: u32,
}

fn default_max_response_bytes() -> u32 {
    DEFAULT_METADATA_RESPONSE_BYTES
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataLookupRequest {
    pub binding: ExecutionBinding,
    pub queries: Vec<MetadataLookupQuery>,
    #[serde(default = "default_max_response_bytes")]
    pub max_response_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataProvenance {
    pub provider_id: String,
    pub endpoint_kind: String,
    pub fetched_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedMetadataAuthor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    pub role: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedMetadataTag {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub translated_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedMetadataCollection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedMetadataPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_day: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_rating: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_ai_generated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<NormalizedMetadataAuthor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<NormalizedMetadataTag>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collections: Vec<NormalizedMetadataCollection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataCandidate {
    pub canonical_external_id: String,
    pub entity_kind: MetadataEntityKind,
    pub confidence_bps: u16,
    pub matched_key: MetadataLookupKeyKind,
    pub source_tier: MetadataSourceTier,
    pub provenance: MetadataProvenance,
    pub metadata: NormalizedMetadataPatch,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_confidence_bps: BTreeMap<String, u16>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataLookupEntry {
    pub query_id: String,
    pub status: MetadataLookupStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidates: Vec<MetadataCandidate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auth_required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic: Option<String>,
    pub rule_version: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataLookupResponse {
    pub entries: Vec<MetadataLookupEntry>,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_query_index: Option<u32>,
}

fn multiline_text(value: &str, max: usize, field: &'static str) -> Result<()> {
    if value.is_empty()
        || value.len() > max
        || value
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        Err(Error::Invalid(field))
    } else {
        Ok(())
    }
}

fn token(value: &str, max: usize, field: &'static str) -> Result<()> {
    validate::text(value, max, field)?;
    if value.chars().any(char::is_whitespace) {
        return Err(Error::Invalid(field));
    }
    Ok(())
}

fn public_http_url(value: &str, field: &'static str) -> Result<()> {
    validate::text(value, 4096, field)?;
    if value.chars().any(char::is_whitespace) || value.contains('\\') {
        return Err(Error::Invalid(field));
    }
    let rest = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
        .ok_or(Error::Invalid(field))?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(Error::Invalid(field));
    }
    let parsed = url::Url::parse(value).map_err(|_| Error::Invalid(field))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err(Error::Invalid(field));
    }
    Ok(())
}

fn published_day(value: &str) -> Result<()> {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(Error::Invalid("metadata published_day"));
    }
    let parse = |slice: &[u8]| -> Result<u32> {
        if !slice.iter().all(u8::is_ascii_digit) {
            return Err(Error::Invalid("metadata published_day"));
        }
        std::str::from_utf8(slice)
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .ok_or(Error::Invalid("metadata published_day"))
    };
    let year = parse(&bytes[0..4])?;
    let month = parse(&bytes[5..7])?;
    let day = parse(&bytes[8..10])?;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return Err(Error::Invalid("metadata published_day"));
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => unreachable!("month range checked above"),
    };
    if !(1..=max_day).contains(&day) {
        return Err(Error::Invalid("metadata published_day"));
    }
    Ok(())
}

fn validate_ext_depth(value: &serde_json::Value, depth: usize) -> Result<()> {
    if depth > MAX_METADATA_EXT_DEPTH {
        return Err(Error::Limit("metadata ext depth"));
    }
    match value {
        serde_json::Value::Object(map) => {
            for (key, entry) in map {
                validate::text(key, 256, "metadata ext key")?;
                validate_ext_depth(entry, depth + 1)?;
            }
        }
        serde_json::Value::Array(items) => {
            for entry in items {
                validate_ext_depth(entry, depth + 1)?;
            }
        }
        serde_json::Value::String(s) if s.contains('\0') => {
            return Err(Error::Invalid("metadata ext string"));
        }
        _ => {}
    }
    Ok(())
}

fn validate_ext(value: &serde_json::Value) -> Result<()> {
    if !value.is_object() {
        return Err(Error::Invalid("metadata ext"));
    }
    validate_ext_depth(value, 0)?;
    encode_bounded(value, MAX_METADATA_EXT_BYTES)?;
    Ok(())
}

fn validate_year(year: u16) -> Result<()> {
    if !(1..=9999).contains(&year) {
        return Err(Error::Invalid("metadata published_year"));
    }
    Ok(())
}

fn validate_lookup_hints(hints: &LookupHints) -> Result<()> {
    if let Some(creator) = &hints.creator_name {
        validate::text(creator, 256, "metadata hint creator_name")?;
    }
    if let Some(year) = hints.published_year {
        validate_year(year)?;
    }
    if let Some(filename) = &hints.filename {
        validate::text(filename, 512, "metadata hint filename")?;
    }
    if hints.extra_terms.len() > 16 {
        return Err(Error::Limit("metadata hint extra_terms"));
    }
    for term in &hints.extra_terms {
        validate::text(term, 256, "metadata hint extra_term")?;
    }
    Ok(())
}

fn validate_title_hints(hints: &TitleHints) -> Result<()> {
    validate::text(&hints.title, 1024, "metadata title hint")?;
    if hints.aliases.len() > 16 {
        return Err(Error::Limit("metadata title hint aliases"));
    }
    for alias in &hints.aliases {
        validate::text(alias, 512, "metadata title hint alias")?;
    }
    if hints.authors.len() > 16 {
        return Err(Error::Limit("metadata title hint authors"));
    }
    for author in &hints.authors {
        validate::text(author, 256, "metadata title hint author")?;
    }
    if let Some(year) = hints.published_year {
        validate_year(year)?;
    }
    if let Some(day) = &hints.published_day {
        published_day(day)?;
    }
    if let Some(filename) = &hints.filename {
        validate::text(filename, 512, "metadata title hint filename")?;
    }
    if let Some(language) = &hints.language {
        token(language, 32, "metadata title hint language")?;
    }
    Ok(())
}

fn validate_lookup_key(key: &MetadataLookupKey) -> Result<()> {
    match key {
        MetadataLookupKey::CanonicalExternalId { provider, key } => {
            token(provider, 128, "metadata key provider")?;
            validate::text(key, MAX_KEY_BYTES, "metadata key external_id")?;
        }
        MetadataLookupKey::Url { url } => {
            public_http_url(url, "metadata key url")?;
        }
        MetadataLookupKey::ContentHash { algorithm, digest } => {
            if algorithm.is_empty()
                || algorithm.len() > 32
                || !algorithm
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(Error::Invalid("metadata key hash algorithm"));
            }
            token(digest, 256, "metadata key hash digest")?;
        }
        MetadataLookupKey::ReleaseCode { code, hints } => {
            validate::text(code, 256, "metadata key release_code")?;
            if let Some(hints) = hints {
                validate_lookup_hints(hints)?;
            }
        }
        MetadataLookupKey::TitleHints { hints } => {
            validate_title_hints(hints)?;
        }
    }
    Ok(())
}

pub fn validate_metadata_patch(patch: &NormalizedMetadataPatch) -> Result<()> {
    if let Some(title) = &patch.title {
        validate::text(title, 1024, "metadata title")?;
    }
    if patch.aliases.len() > MAX_METADATA_ALIASES {
        return Err(Error::Limit("metadata aliases"));
    }
    for alias in &patch.aliases {
        validate::text(alias, 1024, "metadata alias")?;
    }
    if let Some(summary) = &patch.summary {
        multiline_text(summary, MAX_METADATA_SUMMARY_BYTES, "metadata summary")?;
    }
    if let Some(body_text) = &patch.body_text {
        multiline_text(body_text, MAX_METADATA_BODY_BYTES, "metadata body_text")?;
    }
    if let Some(body_format) = &patch.body_format
        && !ALLOWED_METADATA_BODY_FORMATS.contains(&body_format.as_str())
    {
        return Err(Error::Invalid("metadata body_format"));
    }
    if let Some(published_ms) = patch.published_ms
        && !(MIN_PUBLISHED_MS..=MAX_PUBLISHED_MS).contains(&published_ms)
    {
        return Err(Error::Invalid("metadata published_ms"));
    }
    if let Some(day) = &patch.published_day {
        published_day(day)?;
    }
    if let Some(url) = &patch.source_url {
        public_http_url(url, "metadata source_url")?;
    }
    if let Some(rating) = &patch.content_rating {
        validate::text(rating, 64, "metadata content_rating")?;
    }
    if patch.authors.len() > MAX_METADATA_AUTHORS {
        return Err(Error::Limit("metadata authors"));
    }
    for author in &patch.authors {
        if let Some(ext_id) = &author.external_id {
            validate::text(ext_id, MAX_KEY_BYTES, "metadata author external_id")?;
        }
        validate::text(&author.display_name, 1024, "metadata author display_name")?;
        if let Some(username) = &author.username {
            validate::text(username, 256, "metadata author username")?;
        }
        validate::text(&author.role, 64, "metadata author role")?;
        if author.aliases.len() > MAX_METADATA_ALIASES {
            return Err(Error::Limit("metadata author aliases"));
        }
        for alias in &author.aliases {
            validate::text(alias, 1024, "metadata author alias")?;
        }
        if let Some(url) = &author.source_url {
            public_http_url(url, "metadata author source_url")?;
        }
        if let Some(ext) = &author.ext {
            validate_ext(ext)?;
        }
    }
    if patch.tags.len() > MAX_METADATA_TAGS {
        return Err(Error::Limit("metadata tags"));
    }
    for tag in &patch.tags {
        if let Some(ns) = &tag.namespace {
            validate::text(ns, 256, "metadata tag namespace")?;
        }
        validate::text(&tag.key, 1024, "metadata tag key")?;
        if let Some(display_name) = &tag.display_name {
            validate::text(display_name, 1024, "metadata tag display_name")?;
        }
        if let Some(translated_name) = &tag.translated_name {
            validate::text(translated_name, 1024, "metadata tag translated_name")?;
        }
        if tag.aliases.len() > MAX_METADATA_ALIASES {
            return Err(Error::Limit("metadata tag aliases"));
        }
        for alias in &tag.aliases {
            validate::text(alias, 1024, "metadata tag alias")?;
        }
    }
    if patch.collections.len() > MAX_METADATA_COLLECTIONS {
        return Err(Error::Limit("metadata collections"));
    }
    for collection in &patch.collections {
        if let Some(ext_id) = &collection.external_id {
            validate::text(ext_id, MAX_KEY_BYTES, "metadata collection external_id")?;
        }
        validate::text(&collection.title, 1024, "metadata collection title")?;
        if let Some(position) = &collection.position {
            validate::text(position, 128, "metadata collection position")?;
        }
    }
    if let Some(ext) = &patch.ext {
        validate_ext(ext)?;
    }
    Ok(())
}

pub fn validate_metadata_candidate(candidate: &MetadataCandidate) -> Result<()> {
    validate::text(
        &candidate.canonical_external_id,
        MAX_KEY_BYTES,
        "metadata canonical_external_id",
    )?;
    if candidate.confidence_bps > MAX_METADATA_CONFIDENCE_BPS {
        return Err(Error::Invalid("metadata confidence_bps"));
    }
    validate::text(
        &candidate.provenance.provider_id,
        256,
        "metadata provenance provider_id",
    )?;
    validate::text(
        &candidate.provenance.endpoint_kind,
        128,
        "metadata provenance endpoint_kind",
    )?;
    if candidate.provenance.fetched_at_ms <= 0 {
        return Err(Error::Invalid("metadata provenance fetched_at_ms"));
    }
    if let Some(url) = &candidate.provenance.canonical_url {
        public_http_url(url, "metadata provenance canonical_url")?;
    }
    if let Some(raw_ref) = &candidate.provenance.raw_ref {
        validate::text(raw_ref, 1024, "metadata provenance raw_ref")?;
    }
    validate_metadata_patch(&candidate.metadata)?;
    if candidate.field_confidence_bps.len() > MAX_METADATA_REQUESTED_FIELDS {
        return Err(Error::Limit("metadata field_confidence_bps"));
    }
    for (field, &bps) in &candidate.field_confidence_bps {
        token(field, 128, "metadata field_confidence_bps key")?;
        if bps > MAX_METADATA_CONFIDENCE_BPS {
            return Err(Error::Invalid("metadata field_confidence_bps value"));
        }
    }
    Ok(())
}

pub(crate) fn validate_lookup_spec(spec: &CapabilitySpec) -> Result<()> {
    let CapabilitySpec::MetadataLookup {
        key_kinds,
        max_batch_size,
        url_patterns,
        rule_version,
        ..
    } = spec
    else {
        return Ok(());
    };
    if key_kinds.is_empty() {
        return Err(Error::Invalid("metadata lookup key_kinds"));
    }
    for (index, kind) in key_kinds.iter().enumerate() {
        if key_kinds[..index].contains(kind) {
            return Err(Error::Invalid("duplicate metadata lookup key_kind"));
        }
    }
    if !(1..=MAX_METADATA_BATCH_SIZE).contains(max_batch_size) {
        return Err(Error::Invalid("metadata lookup max_batch_size"));
    }
    if url_patterns.len() > MAX_METADATA_URL_PATTERNS {
        return Err(Error::Limit("metadata lookup url_patterns"));
    }
    for (index, pattern) in url_patterns.iter().enumerate() {
        validate::text(pattern, 256, "metadata lookup url_pattern")?;
        if url_patterns[..index].iter().any(|prev| prev == pattern) {
            return Err(Error::Invalid("duplicate metadata lookup url_pattern"));
        }
    }
    token(rule_version, 64, "metadata lookup rule_version")?;
    Ok(())
}

pub(crate) fn validate_lookup_request(
    value: &MetadataLookupRequest,
    descriptor: &Descriptor,
) -> Result<()> {
    let spec = descriptor.capability(Capability::MetadataLookup)?;
    let CapabilitySpec::MetadataLookup {
        version,
        key_kinds,
        max_batch_size,
        auth_mode,
        ..
    } = spec
    else {
        return Err(Error::Unsupported("metadata lookup capability"));
    };
    match &value.binding {
        ExecutionBinding::Anonymous(binding) => {
            if *auth_mode == MetadataLookupAuthMode::RequiredAccount {
                return Err(Error::Unsupported(
                    "metadata lookup requires account binding",
                ));
            }
            validate::text(&binding.workspace_id, 256, "workspace")?;
            if binding.route_digest == Digest::default() {
                return Err(Error::Invalid("anonymous route digest"));
            }
            if binding.capability_version != *version {
                return Err(Error::Mismatch("metadata lookup capability version"));
            }
        }
        ExecutionBinding::Account(binding) => {
            if *auth_mode == MetadataLookupAuthMode::Anonymous {
                return Err(Error::Unsupported(
                    "metadata lookup does not accept account binding",
                ));
            }
            validate::validate_frozen_binding(binding, Capability::MetadataLookup, descriptor)?;
        }
    }
    if !(MIN_METADATA_RESPONSE_BYTES..=MAX_METADATA_RESPONSE_BYTES)
        .contains(&value.max_response_bytes)
    {
        return Err(Error::Invalid("metadata max_response_bytes"));
    }
    if value.queries.is_empty() {
        return Err(Error::Invalid("empty metadata queries"));
    }
    if value.queries.len() > *max_batch_size as usize {
        return Err(Error::Limit("metadata batch size"));
    }
    let mut seen_ids = BTreeSet::new();
    for query in &value.queries {
        validate::text(&query.query_id, 128, "metadata query_id")?;
        if !seen_ids.insert(query.query_id.as_str()) {
            return Err(Error::Invalid("duplicate metadata query_id"));
        }
        validate_lookup_key(&query.key)?;
        if !key_kinds.contains(&query.key.kind()) {
            return Err(Error::Unsupported("metadata lookup key kind"));
        }
        if query.requested_fields.len() > MAX_METADATA_REQUESTED_FIELDS {
            return Err(Error::Limit("metadata requested_fields"));
        }
        let mut seen_fields = BTreeSet::new();
        for field in &query.requested_fields {
            token(field, 128, "metadata requested_field")?;
            if !seen_fields.insert(field.as_str()) {
                return Err(Error::Invalid("duplicate metadata requested_field"));
            }
        }
        if !(1..=MAX_METADATA_CANDIDATES).contains(&query.max_candidates) {
            return Err(Error::Invalid("metadata max_candidates"));
        }
    }
    Ok(())
}

pub(crate) fn validate_lookup_response(
    input: &MetadataLookupRequest,
    value: &MetadataLookupResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    let spec = descriptor.capability(Capability::MetadataLookup)?;
    let CapabilitySpec::MetadataLookup { rule_version, .. } = spec else {
        return Err(Error::Unsupported("metadata lookup capability"));
    };
    encode_bounded(value, input.max_response_bytes as usize)?;
    if value.truncated {
        let Some(next_index) = value.next_query_index else {
            return Err(Error::Invalid(
                "truncated metadata reply missing next_query_index",
            ));
        };
        if value.entries.is_empty()
            || next_index as usize != value.entries.len()
            || next_index as usize >= input.queries.len()
        {
            return Err(Error::Invalid("truncated metadata reply boundary"));
        }
    } else {
        if value.next_query_index.is_some() {
            return Err(Error::Invalid(
                "non-truncated metadata reply must omit next_query_index",
            ));
        }
        if value.entries.len() != input.queries.len() {
            return Err(Error::Mismatch("metadata reply entry count"));
        }
    }
    for (query, entry) in input.queries.iter().zip(&value.entries) {
        if entry.query_id != query.query_id {
            return Err(Error::Mismatch("metadata reply query_id"));
        }
        if entry.rule_version != *rule_version {
            return Err(Error::Mismatch("metadata reply rule_version"));
        }
        if let Some(diagnostic) = &entry.diagnostic {
            validate::text(diagnostic, 1024, "metadata diagnostic")?;
        }
        match entry.status {
            MetadataLookupStatus::Verified => {
                if entry.candidates.is_empty()
                    || entry.candidates.len() > query.max_candidates as usize
                    || entry.retry_after_ms.is_some()
                    || entry.auth_required
                {
                    return Err(Error::Invalid("verified metadata entry"));
                }
            }
            MetadataLookupStatus::Conflict => {
                if entry.candidates.len() > query.max_candidates as usize
                    || entry.retry_after_ms.is_some()
                    || entry.auth_required
                {
                    return Err(Error::Invalid("conflict metadata entry"));
                }
            }
            MetadataLookupStatus::Retryable => {
                if !entry.candidates.is_empty() {
                    return Err(Error::Invalid("retryable metadata entry candidates"));
                }
            }
            MetadataLookupStatus::Unavailable => {
                if !entry.candidates.is_empty()
                    || entry.retry_after_ms.is_some()
                    || entry.auth_required
                {
                    return Err(Error::Invalid("unavailable metadata entry"));
                }
            }
        }
        for candidate in &entry.candidates {
            validate_metadata_candidate(candidate)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn fmt(name: &str) -> Format {
        Format {
            name: name.into(),
            version: 1,
        }
    }

    fn metadata_descriptor(auth_mode: MetadataLookupAuthMode) -> Descriptor {
        Descriptor {
            version: VERSION,
            provider: ProviderIdentity {
                provider_id: "fixture.meta".into(),
                artifact: "fixture:v1".into(),
            },
            identity_format: fmt("fixture.work"),
            account_format: fmt("fixture.account"),
            capabilities: vec![CapabilitySpec::MetadataLookup {
                version: VERSION,
                formats: vec![fmt("fixture.ext")],
                key_kinds: vec![
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataLookupKeyKind::Url,
                    MetadataLookupKeyKind::ContentHash,
                    MetadataLookupKeyKind::ReleaseCode,
                    MetadataLookupKeyKind::TitleHints,
                ],
                max_batch_size: 10,
                url_patterns: vec!["https://catalog.example.test/works/*".into()],
                auth_mode,
                rule_version: "v1.0".into(),
            }],
        }
    }

    fn anonymous_binding() -> ExecutionBinding {
        ExecutionBinding::Anonymous(AnonymousBinding {
            workspace_id: "ws-main".into(),
            route_digest: digest_bytes(b"route-lease-1"),
            capability_version: VERSION,
        })
    }

    fn account_binding(descriptor: &Descriptor) -> ExecutionBinding {
        ExecutionBinding::Account(FrozenBinding {
            workspace_id: "ws-main".into(),
            node_id: "node-1".into(),
            provider: descriptor.provider.clone(),
            source: RecordRef {
                id: Uuid::from_u128(10),
                revision: 1,
            },
            account: RecordRef {
                id: Uuid::from_u128(20),
                revision: 2,
            },
            remote_account: Some(RemoteAccount {
                reference: TypedRef {
                    format: fmt("fixture.account"),
                    key: "acct-42".into(),
                },
                revision: 1,
            }),
            credential_revision: 3,
            subscription: None,
            association: None,
            selection_digest: digest_bytes(b"metadata-batch"),
            identity_format: descriptor.identity_format.clone(),
            capability: Capability::MetadataLookup,
            capability_version: VERSION,
            state_format: fmt("fixture.ext"),
        })
    }

    fn sample_candidate() -> MetadataCandidate {
        MetadataCandidate {
            canonical_external_id: "work:12345".into(),
            entity_kind: MetadataEntityKind::Work,
            confidence_bps: 9500,
            matched_key: MetadataLookupKeyKind::CanonicalExternalId,
            source_tier: MetadataSourceTier::Official,
            provenance: MetadataProvenance {
                provider_id: "fixture.meta".into(),
                endpoint_kind: "api".into(),
                fetched_at_ms: 1_765_000_000_000,
                canonical_url: Some("https://catalog.example.test/works/12345".into()),
                raw_ref: Some("item/12345".into()),
            },
            metadata: NormalizedMetadataPatch {
                title: Some("Sample Work".into()),
                aliases: vec!["Alt Title".into()],
                summary: Some("Line 1\nLine 2\tTabbed".into()),
                body_text: Some("Full body\nParagraph 2".into()),
                body_format: Some("markdown".into()),
                published_ms: Some(1_760_000_000_000),
                published_day: Some("2025-10-15".into()),
                source_url: Some("https://catalog.example.test/works/12345".into()),
                content_rating: Some("general".into()),
                is_ai_generated: Some(false),
                width: Some(1920),
                height: Some(1080),
                duration_ms: Some(60_000),
                authors: vec![NormalizedMetadataAuthor {
                    external_id: Some("creator:7".into()),
                    display_name: "Author Seven".into(),
                    username: Some("author7".into()),
                    role: "creator".into(),
                    aliases: vec!["Seven".into()],
                    source_url: Some("https://catalog.example.test/creators/7".into()),
                    ext: Some(serde_json::json!({"verified": true})),
                }],
                tags: vec![NormalizedMetadataTag {
                    namespace: Some("genre".into()),
                    key: "landscape".into(),
                    display_name: Some("Landscape".into()),
                    translated_name: Some("Scenery".into()),
                    aliases: vec!["vista".into()],
                }],
                collections: vec![NormalizedMetadataCollection {
                    external_id: Some("series:3".into()),
                    title: "Volume Set".into(),
                    position: Some("3".into()),
                }],
                ext: Some(serde_json::json!({"edition": "first", "flags": ["hd"]})),
            },
            field_confidence_bps: BTreeMap::from([("title".into(), 10_000)]),
        }
    }

    #[test]
    fn descriptor_accepts_four_capabilities_and_validates_metadata_spec() {
        let mut d = metadata_descriptor(MetadataLookupAuthMode::OptionalAccount);
        d.capabilities.push(CapabilitySpec::Session {
            version: VERSION,
            refresh: false,
            formats: vec![fmt("fixture.state")],
        });
        d.capabilities.push(CapabilitySpec::ExternalOperation {
            version: VERSION,
            formats: vec![fmt("fixture.state")],
            reference_formats: vec![fmt("fixture.ref")],
        });
        d.capabilities.push(CapabilitySpec::AccountInventory {
            version: VERSION,
            formats: vec![fmt("fixture.work")],
            collections: vec![InventoryCollection {
                id: "follows".into(),
                mode: InventoryMode::Remote,
            }],
            cancellation: false,
            whoami: false,
        });
        assert_eq!(d.capabilities.len(), 4);
        d.validate().unwrap();

        // Duplicate key kind fails.
        let mut bad = metadata_descriptor(MetadataLookupAuthMode::Anonymous);
        if let CapabilitySpec::MetadataLookup { key_kinds, .. } = &mut bad.capabilities[0] {
            key_kinds.push(MetadataLookupKeyKind::Url);
        }
        assert!(bad.validate().is_err());

        // Batch size out of 1..=200 fails.
        for bad_batch in [0, 201] {
            let mut bad = metadata_descriptor(MetadataLookupAuthMode::Anonymous);
            if let CapabilitySpec::MetadataLookup { max_batch_size, .. } = &mut bad.capabilities[0]
            {
                *max_batch_size = bad_batch;
            }
            assert!(bad.validate().is_err());
        }

        // Empty or whitespace rule_version fails.
        for bad_ver in ["", "v1 0"] {
            let mut bad = metadata_descriptor(MetadataLookupAuthMode::Anonymous);
            if let CapabilitySpec::MetadataLookup { rule_version, .. } = &mut bad.capabilities[0] {
                *rule_version = bad_ver.into();
            }
            assert!(bad.validate().is_err());
        }
    }

    #[test]
    fn auth_mode_enforces_anonymous_and_account_bindings() {
        let anon_desc = metadata_descriptor(MetadataLookupAuthMode::Anonymous);
        let opt_desc = metadata_descriptor(MetadataLookupAuthMode::OptionalAccount);
        let req_desc = metadata_descriptor(MetadataLookupAuthMode::RequiredAccount);

        let make_req = |binding| {
            Request::LookupMetadata(MetadataLookupRequest {
                binding,
                queries: vec![MetadataLookupQuery {
                    query_id: "q1".into(),
                    key: MetadataLookupKey::CanonicalExternalId {
                        provider: "fixture.meta".into(),
                        key: "work:12345".into(),
                    },
                    requested_fields: vec!["title".into(), "tags".into()],
                    max_candidates: 4,
                }],
                max_response_bytes: DEFAULT_METADATA_RESPONSE_BYTES,
            })
        };

        validate_request(&make_req(anonymous_binding()), &anon_desc).unwrap();
        assert!(matches!(
            validate_request(&make_req(account_binding(&anon_desc)), &anon_desc),
            Err(Error::Unsupported(_))
        ));

        validate_request(&make_req(anonymous_binding()), &opt_desc).unwrap();
        validate_request(&make_req(account_binding(&opt_desc)), &opt_desc).unwrap();

        assert!(matches!(
            validate_request(&make_req(anonymous_binding()), &req_desc),
            Err(Error::Unsupported(_))
        ));
        validate_request(&make_req(account_binding(&req_desc)), &req_desc).unwrap();
    }

    #[test]
    fn lookup_response_validates_truncation_confidence_ext_and_statuses() {
        let desc = metadata_descriptor(MetadataLookupAuthMode::Anonymous);
        let req = Request::LookupMetadata(MetadataLookupRequest {
            binding: anonymous_binding(),
            queries: vec![
                MetadataLookupQuery {
                    query_id: "q1".into(),
                    key: MetadataLookupKey::ReleaseCode {
                        code: "CATALOG-001".into(),
                        hints: Some(LookupHints {
                            creator_name: Some("Studio One".into()),
                            published_year: Some(2025),
                            duration_ms: Some(120_000),
                            filename: Some("CATALOG-001.mp4".into()),
                            extra_terms: vec!["director cut".into()],
                        }),
                    },
                    requested_fields: vec!["title".into()],
                    max_candidates: 2,
                },
                MetadataLookupQuery {
                    query_id: "q2".into(),
                    key: MetadataLookupKey::TitleHints {
                        hints: TitleHints {
                            title: "Second Work".into(),
                            aliases: vec![],
                            authors: vec!["Author Seven".into()],
                            published_year: Some(2024),
                            published_day: Some("2024-02-29".into()),
                            duration_ms: None,
                            filename: None,
                            language: Some("en".into()),
                        },
                    },
                    requested_fields: vec![],
                    max_candidates: 1,
                },
            ],
            max_response_bytes: DEFAULT_METADATA_RESPONSE_BYTES,
        });

        let full_resp = Response::LookupMetadata(MetadataLookupResponse {
            entries: vec![
                MetadataLookupEntry {
                    query_id: "q1".into(),
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate()],
                    retry_after_ms: None,
                    auth_required: false,
                    diagnostic: None,
                    rule_version: "v1.0".into(),
                },
                MetadataLookupEntry {
                    query_id: "q2".into(),
                    status: MetadataLookupStatus::Retryable,
                    candidates: vec![],
                    retry_after_ms: Some(5_000),
                    auth_required: true,
                    diagnostic: Some("upstream rate limit".into()),
                    rule_version: "v1.0".into(),
                },
            ],
            truncated: false,
            next_query_index: None,
        });
        validate_response(&req, &full_resp, &desc).unwrap();

        // Valid truncated reply returning index 0 only.
        let truncated_resp = Response::LookupMetadata(MetadataLookupResponse {
            entries: vec![MetadataLookupEntry {
                query_id: "q1".into(),
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate()],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
                rule_version: "v1.0".into(),
            }],
            truncated: true,
            next_query_index: Some(1),
        });
        validate_response(&req, &truncated_resp, &desc).unwrap();

        // Inconsistent truncation fails.
        let bad_truncated = Response::LookupMetadata(MetadataLookupResponse {
            entries: vec![MetadataLookupEntry {
                query_id: "q1".into(),
                status: MetadataLookupStatus::Unavailable,
                candidates: vec![],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
                rule_version: "v1.0".into(),
            }],
            truncated: true,
            next_query_index: None,
        });
        assert!(validate_response(&req, &bad_truncated, &desc).is_err());

        // Confidence > 10000 fails.
        let mut bad_conf = sample_candidate();
        bad_conf.confidence_bps = 10_001;
        assert!(validate_metadata_candidate(&bad_conf).is_err());

        // Oversized ext (> 4096 bytes) fails.
        let mut bad_ext = sample_candidate();
        bad_ext.metadata.ext = Some(serde_json::json!({"blob": "x".repeat(4100)}));
        assert!(validate_metadata_candidate(&bad_ext).is_err());

        // Invalid leap date fails.
        let mut bad_day = sample_candidate();
        bad_day.metadata.published_day = Some("2025-02-29".into());
        assert!(validate_metadata_candidate(&bad_day).is_err());

        // URL with embedded or backslash-obfuscated credentials fails.
        for rejected_url in [
            "https://user:pass@catalog.example.test/w/1",
            "https://user@catalog.example.test/w/1",
            r"https://user:pass\@catalog.example.test/w/1",
            r"https://user\@catalog.example.test/w/1",
            r"https://catalog.example.test\w/1",
            "ftp://catalog.example.test/w/1",
            "https:///missing-host",
        ] {
            let mut bad_url = sample_candidate();
            bad_url.metadata.source_url = Some(rejected_url.into());
            assert!(
                validate_metadata_candidate(&bad_url).is_err(),
                "expected URL to be rejected: {rejected_url}"
            );
            let mut bad_key_req = req.clone();
            if let Request::LookupMetadata(ref mut lookup) = bad_key_req {
                lookup.queries[0].key = MetadataLookupKey::Url {
                    url: rejected_url.into(),
                };
            }
            assert!(
                validate_request(&bad_key_req, &desc).is_err(),
                "expected query URL to be rejected: {rejected_url}"
            );
        }
    }
}
