//! Finite presentation tokens. Names do not identify queries or directories.
use super::{
    date_layout::DateLeaf,
    presets::{DateSourceLabel, ProviderViewSpec},
};
use crate::library::catalog::facts::{
    MediaRole, PresentationFacts, TimeFact, TimePrecision, TimeValue, ZoneOrigin,
};
use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use weft_core::ConnectError;

/// Render a reversible directory component. Duplicate allocation belongs to
/// the view executor, which checks a complete bounded sibling name bucket.
pub fn directory_component(value: &str) -> Result<String, ConnectError> {
    super::readable_names::component(value)
}

/// Escape one file label reversibly, retaining its extension when shortened.
/// Sibling ordinals are assigned by the executor, never by this pure helper.
pub fn file_component(value: &str) -> Result<String, ConnectError> {
    super::file_names::component(value)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NameTemplate {
    pub tokens: Vec<NameToken>,
    #[serde(
        default = "space_separator",
        skip_serializing_if = "is_space_separator"
    )]
    pub separator: String,
}

fn space_separator() -> String {
    " ".into()
}

fn is_space_separator(value: &str) -> bool {
    value == " "
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NameToken {
    Literal {
        value: String,
    },
    Title,
    Creator,
    DateCreator,
    ProviderCode,
    /// Optional explicitly selected namespace label; absent without that proof.
    SourceLabel,
    /// A short code and a source name drawn from this media's own facts.
    DateSourceLabel,
    Publication,
    DatePublication,
    OriginalName,
    DateLeaf {
        layout: DateLeaf,
    },
    /// The selected canonical File's content hash.
    FileHash,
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
    pub date_leaf_names: BTreeMap<DateLeaf, String>,
    pub role: Option<MediaRole>,
    /// A proven positive display ordinal, not an untyped source index.
    pub page_ordinal: Option<i64>,
    pub mime: Option<String>,
    pub file_hash: Option<String>,
}

impl NameTemplate {
    pub fn render(&self, facts: &NameFacts) -> Result<String, ConnectError> {
        self.render_with(facts, &[])
    }

    pub fn render_with(
        &self,
        facts: &NameFacts,
        providers: &[ProviderViewSpec],
    ) -> Result<String, ConnectError> {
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
                NameToken::DateCreator => facts
                    .creator
                    .clone()
                    .unwrap_or_else(|| "unknown_creator".into()),
                NameToken::ProviderCode => {
                    provider_code_with(facts.provider.as_deref(), providers).to_owned()
                }
                NameToken::SourceLabel => facts.source_label.clone().unwrap_or_default(),
                NameToken::DateSourceLabel => date_source_label(facts, providers),
                NameToken::Publication => publication_name(facts.publication.as_ref()),
                NameToken::DatePublication => date_publication_name(facts.publication.as_ref()),
                NameToken::OriginalName => original_name(facts),
                NameToken::DateLeaf { layout } => facts
                    .date_leaf_names
                    .get(layout)
                    .cloned()
                    .unwrap_or_default(),
                NameToken::FileHash => facts.file_hash.clone().unwrap_or_default(),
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
    provider_code_with(provider, &[])
}

pub fn provider_code_with<'a>(
    provider: Option<&'a str>,
    providers: &'a [ProviderViewSpec],
) -> &'a str {
    if let Some(id) = provider
        && let Some(code) = providers
            .iter()
            .find(|spec| spec.id == id)
            .and_then(|spec| spec.short_code.as_deref())
    {
        return code;
    }
    match provider {
        Some("local") => "lc",
        Some(other) => other,
        None => "unknown-source",
    }
}

fn date_source_label(facts: &NameFacts, providers: &[ProviderViewSpec]) -> String {
    let provider = facts.provider.as_deref();
    let local = DateSourceLabel {
        code: None,
        separator: Some(".".into()),
        max_chars: 18,
    };
    let default = DateSourceLabel {
        code: None,
        separator: Some(" ".into()),
        max_chars: 24,
    };
    let rule = providers
        .iter()
        .find(|spec| Some(spec.id.as_str()) == provider)
        .and_then(|spec| spec.date_source_label.as_ref())
        .unwrap_or(if provider == Some("local") {
            &local
        } else {
            &default
        });
    let max = usize::from(rule.max_chars);
    let code = rule
        .code
        .as_deref()
        .unwrap_or_else(|| provider_code_with(provider, providers));
    let Some(separator) = rule.separator.as_deref() else {
        return shorten_source(code, max);
    };
    let source = facts.presentation.collection.as_deref().or_else(|| {
        (provider == Some("local"))
            .then_some(facts.presentation.source_relative_path.as_deref())
            .flatten()
            .and_then(|path| path.split('/').next())
    });
    let Some(source) = source.filter(|value| !value.trim().is_empty()) else {
        return shorten_source(code, max);
    };
    let source = shorten_source(source, max);
    shorten_source(&format!("{code}{separator}{source}"), max)
}

fn shorten_source(value: &str, max_chars: usize) -> String {
    let trimmed = value.trim();
    let mut cleaned = trimmed.replace(|ch: char| ch == '/' || ch == '\\' || ch.is_control(), "_");
    if matches!(cleaned.as_str(), "" | "." | "..") {
        cleaned = "_".into();
    }
    if cleaned == trimmed && cleaned.chars().count() <= max_chars {
        return cleaned;
    }
    let hash = blake3::hash(value.as_bytes()).to_hex();
    if max_chars <= 9 {
        return hash[..max_chars].into();
    }
    let prefix: String = cleaned.chars().take(max_chars - 9).collect();
    format!("{prefix}~{}", &hash[..8])
}

fn date_publication_name(fact: Option<&TimeFact>) -> String {
    if let Some(fact) = fact
        && let TimeValue::LocalDateTime { components } = &fact.value
        && let Some(date) =
            NaiveDate::from_ymd_opt(components.year, components.month, components.day)
        && let Some(time) = date.and_hms_opt(components.hour, components.minute, components.second)
    {
        return time.format("%y-%m-%d %H:%M").to_string();
    }
    let name = publication_name(fact);
    if name == "unknown-date" {
        "unknown_datetime".into()
    } else {
        name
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
