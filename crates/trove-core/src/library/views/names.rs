//! Finite presentation tokens. Names do not identify queries or directories.
use crate::library::catalog::facts::{
    MediaRole, PresentationFacts, TimeFact, TimePrecision, TimeValue, ZoneOrigin,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;
use weft_core::ConnectError;

const MAX_NAME_BYTES: usize = 255;
const RESERVED: &str = ".weft-publish-";
const ESCAPED_RESERVED: &str = ".weft-publish~-";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NameTemplate {
    pub tokens: Vec<NameToken>,
    pub separator: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NameToken {
    Literal {
        value: String,
    },
    Title,
    Creator,
    ProviderCode,
    /// Optional explicitly selected namespace label; absent without that proof.
    SourceLabel,
    Publication,
    OriginalName,
    WorkLeaf,
}

/// Values are selected on one proven owner/source path by the executor. Empty
/// creator/source names are omitted, never filled from a different assertion.
#[derive(Clone, Debug, Default)]
pub struct NameFacts {
    pub title: String,
    pub creator: Option<String>,
    pub source_label: Option<String>,
    pub provider: Option<String>,
    pub publication: Option<TimeFact>,
    pub presentation: PresentationFacts,
    pub role: Option<MediaRole>,
    /// A proven positive display ordinal, not an untyped source index.
    pub page_ordinal: Option<i64>,
    pub mime: Option<String>,
}

impl NameTemplate {
    pub fn render(&self, facts: &NameFacts) -> Result<String, ConnectError> {
        if self.tokens.is_empty()
            || self.tokens.len() > 16
            || self.separator.len() > 16
            || self.separator.contains(['/', '\0'])
        {
            return Err(invalid("invalid bounded name template"));
        }
        let mut parts = Vec::new();
        for token in &self.tokens {
            let value = match token {
                NameToken::Literal { value } => {
                    if value.len() > 1024 {
                        return Err(invalid("name literal exceeds budget"));
                    }
                    value.clone()
                }
                NameToken::Title => {
                    if facts.title.is_empty() {
                        "untitled".into()
                    } else {
                        facts.title.clone()
                    }
                }
                NameToken::Creator => facts.creator.clone().unwrap_or_default(),
                NameToken::ProviderCode => provider_code(facts.provider.as_deref()).to_owned(),
                NameToken::SourceLabel => facts.source_label.clone().unwrap_or_default(),
                NameToken::Publication => publication_name(facts.publication.as_ref()),
                NameToken::OriginalName => original_name(facts),
                NameToken::WorkLeaf => work_leaf(facts),
            };
            if !value.is_empty() {
                parts.push(value);
            }
        }
        Ok(parts.join(&self.separator))
    }
}

pub fn provider_code(provider: Option<&str>) -> &str {
    match provider {
        Some("local") => "lc",
        Some(other) => other,
        None => "unknown-source",
    }
}

pub fn publication_name(fact: Option<&TimeFact>) -> String {
    let Some(fact) = fact else {
        return "unknown-date".into();
    };
    match &fact.value {
        TimeValue::CivilDate { year, month, day } => NaiveDate::from_ymd_opt(*year, *month, *day)
            .map(|date| date.format("%y-%m-%d").to_string())
            .unwrap_or_else(|| "unknown-date".into()),
        TimeValue::Instant { utc_ms } => {
            let offset = match fact.zone_origin {
                ZoneOrigin::ExplicitOffset { seconds }
                | ZoneOrigin::SourceOffset { seconds, .. } => seconds,
                ZoneOrigin::Epoch => 0,
                ZoneOrigin::Unknown => return "unknown-date".into(),
            };
            let Some((time, offset)) =
                DateTime::<Utc>::from_timestamp_millis(*utc_ms).zip(FixedOffset::east_opt(offset))
            else {
                return "unknown-date".into();
            };
            // checked_add avoids chrono's local date overflow at its range edge.
            let Some(local) = time
                .naive_utc()
                .checked_add_signed(chrono::Duration::seconds(i64::from(
                    offset.local_minus_utc(),
                )))
            else {
                return "unknown-date".into();
            };
            match fact.precision {
                TimePrecision::Day => local.format("%y-%m-%d").to_string(),
                TimePrecision::Unknown => "unknown-date".into(),
                _ => local.format("%y-%m-%d %H:%M").to_string(),
            }
        }
        TimeValue::LocalDateTime { .. } | TimeValue::Unknown { .. } => "unknown-date".into(),
    }
}

fn original_name(facts: &NameFacts) -> String {
    facts
        .presentation
        .original_name
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown-file")
        .to_owned()
}

pub fn work_leaf(facts: &NameFacts) -> String {
    if facts.role == Some(MediaRole::Ugoira) {
        return "ugoira.zip".into();
    }
    if facts.role != Some(MediaRole::Attachment)
        && let Some(ordinal) = facts.page_ordinal.filter(|n| *n > 0)
        && let Some(extension) = extension(facts)
    {
        return format!("{ordinal:04}.{extension}");
    }
    original_name(facts)
}

fn extension(facts: &NameFacts) -> Option<String> {
    if let Some(name) = &facts.presentation.original_name
        && let Some((_, ext)) = name.rsplit_once('.')
        && !ext.is_empty()
        && ext.len() <= 16
        && ext.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Some(ext.to_ascii_lowercase());
    }
    match facts.mime.as_deref() {
        Some("image/jpeg") => Some("jpg".into()),
        Some("image/png") => Some("png".into()),
        Some("image/gif") => Some("gif".into()),
        Some("image/webp") => Some("webp".into()),
        Some("image/avif") => Some("avif".into()),
        Some("application/zip") => Some("zip".into()),
        _ => None,
    }
}

/// Mirrors the mount presentation namespace's NFC, escaped '~', reserved
/// publication marker and UTF-8 component budget. Always uses the *complete*
/// UUID, so sibling discovery/order can never rename a previously returned row.
pub fn stable_name(value: &str, id: &str) -> Result<String, ConnectError> {
    stable_suffix_name(value, &canonical_uuid(id)?.simple().to_string())
}

/// Assertion lookup needs both the selected anchor and the terminal Edge.
pub fn stable_pair_name(value: &str, unit: &str, edge: &str) -> Result<String, ConnectError> {
    stable_suffix_name(
        value,
        &format!(
            "{}-{}",
            canonical_uuid(unit)?.simple(),
            canonical_uuid(edge)?.simple()
        ),
    )
}

pub fn name_pair_identity(name: &str) -> Result<(String, String), ConnectError> {
    let suffix = name_suffix(name)?;
    let (unit, edge) = suffix
        .split_once('-')
        .ok_or_else(|| invalid("invalid assertion identity"))?;
    Ok((uuid_suffix(unit)?, uuid_suffix(edge)?))
}

/// A source occurrence keeps its complete Source, Path and terminal Edge UUIDs.
/// Pack all 48 bytes into one canonical, unpadded URL-safe Base64 suffix.
pub fn stable_occurrence_name(
    value: &str,
    source: &str,
    path: &str,
    edge: &str,
) -> Result<String, ConnectError> {
    let mut bytes = [0_u8; 48];
    for (chunk, id) in bytes.chunks_exact_mut(16).zip([source, path, edge]) {
        chunk.copy_from_slice(canonical_uuid(id)?.as_bytes());
    }
    stable_suffix_name(value, &URL_SAFE_NO_PAD.encode(bytes))
}

pub fn name_occurrence_identity(name: &str) -> Result<(String, String, String), ConnectError> {
    let suffix = name_suffix(name)?;
    if suffix.len() != 64 {
        return Err(invalid("invalid source occurrence identity"));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(suffix)
        .map_err(|_| invalid("invalid source occurrence identity"))?;
    if bytes.len() != 48 {
        return Err(invalid("invalid source occurrence identity"));
    }
    let id = |range: std::ops::Range<usize>| {
        uuid::Uuid::from_slice(&bytes[range])
            .map(|id| id.to_string())
            .map_err(|_| invalid("invalid source occurrence identity"))
    };
    Ok((id(0..16)?, id(16..32)?, id(32..48)?))
}

/// Uses the shared EAV scalar encoding, including its signed/unsigned integer
/// domain and canonical float zero. The hash covers value_data, not JSON.
pub fn scalar_identity(
    value: &crate::library::ItemScalar,
) -> Result<(String, String), ConnectError> {
    use crate::library::ItemScalar;
    let (kind, data) = match value {
        ItemScalar::Null => ("null", String::new()),
        ItemScalar::Bool(value) => ("bool", if *value { "1" } else { "0" }.into()),
        ItemScalar::Integer(value) => (
            "integer",
            format!("{:017x}", i128::from(*value) + (1_i128 << 63)),
        ),
        ItemScalar::Unsigned(value) => (
            "integer",
            format!("{:017x}", i128::from(*value) + (1_i128 << 63)),
        ),
        ItemScalar::Float(value) => {
            if !value.is_finite() {
                return Err(invalid("nonfinite scalar key"));
            }
            let bits = if *value == 0.0 {
                0.0_f64.to_bits()
            } else {
                value.to_bits()
            };
            let ordered = if bits >> 63 == 0 {
                bits ^ (1_u64 << 63)
            } else {
                !bits
            };
            ("float", format!("{ordered:016x}"))
        }
        ItemScalar::String(value) => ("string", value.clone()),
    };
    Ok((
        kind.into(),
        blake3::hash(data.as_bytes()).to_hex().to_string(),
    ))
}

/// Keep the full 256-bit identity with canonical, unpadded URL-safe Base64.
/// Compact directory suffixes leave room for deeply nested source paths.
pub fn stable_scalar_name(
    value: &str,
    key: &crate::library::ItemScalar,
) -> Result<String, ConnectError> {
    let (kind, hash) = scalar_identity(key)?;
    let hash = blake3::Hash::from_hex(hash).map_err(|_| invalid("invalid scalar identity"))?;
    let encoded = URL_SAFE_NO_PAD.encode(hash.as_bytes());
    stable_suffix_name(value, &format!("{kind}-{encoded}"))
}

pub fn scalar_name_identity(name: &str) -> Result<(String, String), ConnectError> {
    let suffix = name_suffix(name)?;
    let (kind, hash) = suffix
        .split_once('-')
        .ok_or_else(|| invalid("invalid scalar identity"))?;
    if !matches!(kind, "null" | "bool" | "integer" | "float" | "string") || hash.len() != 43 {
        return Err(invalid("invalid scalar identity"));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(hash)
        .map_err(|_| invalid("invalid scalar identity"))?;
    let bytes: [u8; 32] = decoded
        .try_into()
        .map_err(|_| invalid("invalid scalar identity"))?;
    Ok((kind.into(), blake3::Hash::from(bytes).to_hex().to_string()))
}

fn stable_suffix_name(value: &str, suffix: &str) -> Result<String, ConnectError> {
    let normalized: String = value
        .nfc()
        .map(|ch| if ch == '/' || ch == '\0' { '_' } else { ch })
        .collect();
    let normalized = if normalized.is_empty() || normalized == "." || normalized == ".." {
        "unknown"
    } else {
        &normalized
    };
    let max = MAX_NAME_BYTES - 1 - suffix.len();
    let (mut base, rest) = match normalized.strip_prefix(RESERVED) {
        Some(rest) => (ESCAPED_RESERVED.to_owned(), rest),
        None => (String::new(), normalized),
    };
    for ch in rest.chars() {
        let size = if ch == '~' { 2 } else { ch.len_utf8() };
        if base.len() + size > max {
            break;
        }
        base.push(ch);
        if ch == '~' {
            base.push('~');
        }
    }
    Ok(format!("{base}~{suffix}"))
}

/// Lookup resolves the identity suffix, then recomputes and compares the whole
/// name in the same generation. A guessed suffix cannot bypass the view query.
pub fn name_identity(name: &str) -> Result<String, ConnectError> {
    uuid_suffix(name_suffix(name)?)
}

fn name_suffix(name: &str) -> Result<&str, ConnectError> {
    if name.len() > MAX_NAME_BYTES
        || name.contains(['/', '\0'])
        || name.nfc().collect::<String>() != name
    {
        return Err(invalid("invalid view component"));
    }
    let (base, suffix) = name
        .rsplit_once('~')
        .ok_or_else(|| invalid("view name has no identity"))?;
    if base.chars().rev().take_while(|c| *c == '~').count() % 2 != 0 {
        return Err(invalid("invalid view identity suffix"));
    }
    Ok(suffix)
}

fn hex_lower(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn uuid_suffix(suffix: &str) -> Result<String, ConnectError> {
    if suffix.len() != 32 || !hex_lower(suffix) {
        return Err(invalid("invalid view identity suffix"));
    }
    uuid::Uuid::parse_str(suffix)
        .map(|id| id.to_string())
        .map_err(|_| invalid("invalid view identity suffix"))
}

pub(crate) fn canonical_uuid(id: &str) -> Result<uuid::Uuid, ConnectError> {
    let value = uuid::Uuid::parse_str(id).map_err(|_| invalid("expected canonical UUID"))?;
    if value.to_string() != id {
        return Err(invalid("expected canonical UUID"));
    }
    Ok(value)
}

fn invalid(message: &'static str) -> ConnectError {
    ConnectError::invalid_argument(message)
}
