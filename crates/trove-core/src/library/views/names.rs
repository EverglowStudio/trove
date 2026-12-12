//! Finite presentation tokens. Names do not identify queries or directories.
use super::{
    date_layout,
    presets::{NativeViewLayout, ProviderViewSpec},
};
use crate::library::catalog::facts::{
    MediaRole, PresentationFacts, TimeFact, TimePrecision, TimeValue, ZoneOrigin,
};
use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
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
    /// A short code and scope drawn dynamically from this media's facts (`{code}.{scope}`).
    DateSourceLabel,
    Publication,
    /// Fixed UTC+8 bracketed publication timestamp (`[yy-mm-dd HH.MM]` / `[yy-mm-dd]` / omitted).
    DatePublication,
    /// Dynamic flat `date-type` leaf body (`{title_or_original}.{ext}`).
    DateBody,
    /// Dynamic `date-type` work folder title segment.
    DateTitle,
    OriginalName,
    /// The selected canonical File's content hash.
    FileHash,
    WorkLeaf,
    /// Flat work file leaf for native views (`{title_or_original}.{ext}`).
    WorkFileLeaf,
}

/// Values are selected on one proven owner/source path by the executor. Empty
/// creator/source names are omitted, never filled from a different assertion.
#[derive(Clone, Debug, Default)]
pub struct NameFacts {
    pub title: String,
    pub creator: Option<String>,
    pub source_label: Option<String>,
    pub provider: Option<String>,
    pub source_host: Option<String>,
    pub source_rel_path: Option<String>,
    pub publication: Option<TimeFact>,
    pub presentation: PresentationFacts,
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
                NameToken::Title | NameToken::DateTitle => {
                    if facts.title.is_empty() {
                        "untitled".into()
                    } else {
                        facts.title.clone()
                    }
                }
                NameToken::Creator => facts.creator.clone().unwrap_or_default(),
                NameToken::DateCreator => facts.creator.clone().unwrap_or_default(),
                NameToken::ProviderCode => {
                    provider_code_with(facts.provider.as_deref(), providers).to_owned()
                }
                NameToken::SourceLabel => facts.source_label.clone().unwrap_or_default(),
                NameToken::DateSourceLabel => date_source_label(facts, providers),
                NameToken::Publication => publication_name(facts.publication.as_ref()),
                NameToken::DatePublication => date_publication_name(facts.publication.as_ref()),
                NameToken::DateBody => work_file_leaf(facts),
                NameToken::OriginalName => original_name(facts),
                NameToken::FileHash => facts.file_hash.clone().unwrap_or_default(),
                NameToken::WorkLeaf => work_leaf(facts),
                NameToken::WorkFileLeaf => work_file_leaf(facts),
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

pub(crate) fn date_code_for_provider<'a>(
    provider: Option<&'a str>,
    providers: &'a [ProviderViewSpec],
) -> &'a str {
    if let Some(id) = provider
        && let Some(code) = providers
            .iter()
            .find(|spec| spec.id == id)
            .and_then(|spec| {
                spec.date_source_label
                    .as_ref()
                    .and_then(|label| label.code.as_deref())
            })
    {
        return code;
    }
    provider_code_with(provider, providers)
}

/// Format `{code}.{scope}` for unified dynamic `date-type` names.
/// Always includes `.`; soft-truncates `{scope}` to <= 48 UTF-8 bytes NFC with
/// `…` (never `~8hex`); degrades to `{code}.` when no scope fact is available.
pub fn date_source_label(facts: &NameFacts, providers: &[ProviderViewSpec]) -> String {
    let provider = facts.provider.as_deref();
    let spec = provider.and_then(|id| providers.iter().find(|spec| spec.id == id));
    let code = date_code_for_provider(provider, providers);

    let collection = facts
        .presentation
        .collection
        .as_deref()
        .map(date_layout::sanitize_segment)
        .filter(|value| !value.is_empty());
    let creator = facts
        .creator
        .as_deref()
        .map(date_layout::sanitize_segment)
        .filter(|value| !value.is_empty());
    let top_dir = top_directory(
        facts
            .source_rel_path
            .as_deref()
            .or(facts.presentation.source_relative_path.as_deref()),
    )
    .map(|dir| date_layout::sanitize_segment(&dir))
    .filter(|value| !value.is_empty());
    let host = facts
        .source_host
        .as_deref()
        .and_then(clean_host)
        .map(|h| date_layout::sanitize_segment(&h))
        .filter(|value| !value.is_empty());

    let raw_scope = match spec.map(|s| s.layout) {
        Some(NativeViewLayout::ChannelDateFlat) => collection.or(creator).or(top_dir).or(host),
        Some(NativeViewLayout::SourceTree) => top_dir.or(collection).or(creator).or(host),
        None if provider == Some("local") => top_dir.or(collection).or(creator).or(host),
        _ => creator.or(collection).or(host).or(top_dir),
    };

    let Some(scope) = raw_scope else {
        return format!("{code}.");
    };
    let truncated = date_layout::soft_truncate_utf8(&scope, date_layout::DATE_SCOPE_MAX_BYTES);
    if truncated.is_empty() {
        format!("{code}.")
    } else {
        format!("{code}.{truncated}")
    }
}

fn top_directory(path: Option<&str>) -> Option<String> {
    let path = path?.trim().trim_start_matches('/');
    let (first, rest) = path.split_once('/')?;
    if first.is_empty() || rest.is_empty() || matches!(first, "." | "..") {
        return None;
    }
    Some(first.to_owned())
}

fn clean_host(host: &str) -> Option<String> {
    let lowered = host.trim().to_ascii_lowercase();
    let stripped = lowered.strip_prefix("www.").unwrap_or(&lowered);
    (!stripped.is_empty()).then(|| stripped.to_owned())
}

/// Format a publication timestamp for `date-type` in fixed UTC+8 (`+08:00`):
/// `[yy-mm-dd HH.MM]` for minute+ precision, `[yy-mm-dd]` for day-only precision,
/// or empty string (omitted) when missing/unknown.
pub fn date_publication_name(fact: Option<&TimeFact>) -> String {
    let Some(fact) = fact else {
        return String::new();
    };
    match &fact.value {
        TimeValue::CivilDate { year, month, day } => NaiveDate::from_ymd_opt(*year, *month, *day)
            .map(|date| format!("[{}]", date.format("%y-%m-%d")))
            .unwrap_or_default(),
        TimeValue::LocalDateTime { components } => {
            if fact.precision == TimePrecision::Unknown {
                return String::new();
            }
            let Some(date) =
                NaiveDate::from_ymd_opt(components.year, components.month, components.day)
            else {
                return String::new();
            };
            let Some(time) =
                date.and_hms_opt(components.hour, components.minute, components.second)
            else {
                return String::new();
            };
            match fact.precision {
                TimePrecision::Day => format!("[{}]", time.format("%y-%m-%d")),
                _ => format!("[{}]", time.format("%y-%m-%d %H.%M")),
            }
        }
        TimeValue::Instant { utc_ms } => {
            if fact.precision == TimePrecision::Unknown {
                return String::new();
            }
            let Some(local) = date_layout::utc_plus_8_datetime_from_ms(*utc_ms) else {
                return String::new();
            };
            match fact.precision {
                TimePrecision::Day => format!("[{}]", local.format("%y-%m-%d")),
                _ => format!("[{}]", local.format("%y-%m-%d %H.%M")),
            }
        }
        TimeValue::Unknown { .. } => String::new(),
    }
}

pub fn publication_name(fact: Option<&TimeFact>) -> String {
    let Some(fact) = fact else {
        return String::new();
    };
    match &fact.value {
        TimeValue::CivilDate { year, month, day } => NaiveDate::from_ymd_opt(*year, *month, *day)
            .map(|date| date.format("%y-%m-%d").to_string())
            .unwrap_or_default(),
        TimeValue::LocalDateTime { components } => {
            if fact.precision == TimePrecision::Unknown {
                return String::new();
            }
            let Some(date) =
                NaiveDate::from_ymd_opt(components.year, components.month, components.day)
            else {
                return String::new();
            };
            let Some(time) =
                date.and_hms_opt(components.hour, components.minute, components.second)
            else {
                return String::new();
            };
            match fact.precision {
                TimePrecision::Day => time.format("%y-%m-%d").to_string(),
                _ => time.format("%y-%m-%d %H:%M").to_string(),
            }
        }
        TimeValue::Instant { utc_ms } => {
            let offset = match fact.zone_origin {
                ZoneOrigin::ExplicitOffset { seconds }
                | ZoneOrigin::SourceOffset { seconds, .. } => seconds,
                ZoneOrigin::Epoch => 0,
                ZoneOrigin::Unknown => return String::new(),
            };
            let Some((time, offset)) =
                DateTime::<Utc>::from_timestamp_millis(*utc_ms).zip(FixedOffset::east_opt(offset))
            else {
                return String::new();
            };
            // checked_add avoids chrono's local date overflow at its range edge.
            let Some(local) = time
                .naive_utc()
                .checked_add_signed(chrono::Duration::seconds(i64::from(
                    offset.local_minus_utc(),
                )))
            else {
                return String::new();
            };
            match fact.precision {
                TimePrecision::Day => local.format("%y-%m-%d").to_string(),
                TimePrecision::Unknown => String::new(),
                _ => local.format("%y-%m-%d %H:%M").to_string(),
            }
        }
        TimeValue::Unknown { .. } => String::new(),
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

fn original_name_with_extension(facts: &NameFacts) -> String {
    let raw = original_name(facts);
    let Some(resolved) = resolved_extension(facts) else {
        return raw;
    };
    if let Some((stem, existing)) = date_layout::split_ascii_extension(&raw) {
        if existing.eq_ignore_ascii_case(&resolved) {
            raw
        } else {
            format!("{stem}.{resolved}")
        }
    } else if raw == "unknown-file" && facts.presentation.original_name.is_none() {
        raw
    } else {
        format!("{raw}.{resolved}")
    }
}

pub fn work_leaf(facts: &NameFacts) -> String {
    if facts.role == Some(MediaRole::Ugoira) {
        return "ugoira.zip".into();
    }
    if facts.role == Some(MediaRole::Cover) {
        return match resolved_extension(facts) {
            Some(ext) => format!("cover.{ext}"),
            None => "cover".into(),
        };
    }
    if facts.role != Some(MediaRole::Attachment)
        && let Some(ordinal) = facts.page_ordinal.filter(|n| *n > 0)
        && let Some(extension) = resolved_extension(facts)
    {
        return format!("{ordinal:04}.{extension}");
    }
    original_name_with_extension(facts)
}

/// Strip a redundant trailing extension from a title stem when it is a generic
/// placeholder (`.bin`) or matches `resolved_ext` case-insensitively.
pub(crate) fn strip_redundant_title_extension<'a>(title: &'a str, resolved_ext: &str) -> &'a str {
    let mut current = title;
    if let Some((stem, existing)) = date_layout::split_ascii_extension(current)
        && is_placeholder_extension(existing)
        && !stem.trim().is_empty()
    {
        current = stem.trim();
    }
    if let Some((stem, existing)) = date_layout::split_ascii_extension(current)
        && existing.eq_ignore_ascii_case(resolved_ext)
        && !stem.trim().is_empty()
    {
        current = stem.trim();
    }
    current
}

/// Render a flat file leaf for native layouts (`CreatorFlat`, `CreatorMediaHybrid`
/// single videos, `ChannelDateFlat`, `YearFlat`), preferring `work.title` over
/// `original_name` and ensuring an accurate MIME-checked extension.
pub fn work_file_leaf(facts: &NameFacts) -> String {
    let resolved_ext = resolved_extension(facts);
    let title = facts.title.trim();
    if !title.is_empty() {
        return match resolved_ext {
            Some(ext) => {
                let stem = strip_redundant_title_extension(title, &ext);
                format!("{stem}.{ext}")
            }
            None => title.to_owned(),
        };
    }
    original_name_with_extension(facts)
}

/// Generic binary placeholder extension that yields to a concrete MIME extension
/// in rendered views while real binary payloads remain `.bin`.
pub(crate) fn is_placeholder_extension(ext: &str) -> bool {
    ext.eq_ignore_ascii_case("bin")
}

/// Resolve the canonical lowercase extension from `original_name` and `mime`.
/// Generic placeholder extensions (`.bin`) yield to any concrete MIME extension
/// while real binary files (`application/octet-stream` or absent MIME) remain
/// `.bin`. Non-placeholder attachment extensions are preserved as-is; for
/// primary/cover media, a specific media MIME (`image/*`, `video/*`, `audio/*`)
/// overrides a mismatched extension within the same media family (e.g. a WebP
/// payload misnamed `.jpg` or `.png`).
pub fn resolved_extension(facts: &NameFacts) -> Option<String> {
    let original_ext = facts
        .presentation
        .original_name
        .as_deref()
        .and_then(date_layout::split_ascii_extension)
        .map(|(_, ext)| ext.to_ascii_lowercase());
    let mime_raw = facts.mime.as_deref().map(|raw| {
        raw.split(';')
            .next()
            .unwrap_or(raw)
            .trim()
            .to_ascii_lowercase()
    });
    let mime_ext = mime_raw.as_deref().and_then(mime_to_extension);

    match (original_ext, mime_raw.as_deref(), mime_ext) {
        (Some(orig), Some(mime), Some(expected)) => {
            if is_placeholder_extension(&orig) {
                Some(expected.to_owned())
            } else if facts.role == Some(MediaRole::Attachment)
                || extension_matches_mime(&orig, mime)
                || !same_media_family(&orig, mime)
            {
                Some(orig)
            } else {
                Some(expected.to_owned())
            }
        }
        (Some(orig), _, _) => Some(orig),
        (None, _, Some(expected)) => Some(expected.to_owned()),
        (None, _, None) => None,
    }
}

pub(crate) fn mime_to_extension(mime: &str) -> Option<&'static str> {
    match mime {
        "image/jpeg" | "image/jpg" => Some("jpg"),
        "image/png" => Some("png"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        "image/avif" => Some("avif"),
        "image/bmp" => Some("bmp"),
        "image/tiff" => Some("tif"),
        "image/heic" => Some("heic"),
        "image/heif" => Some("heif"),
        "image/svg+xml" => Some("svg"),
        "image/vnd.adobe.photoshop" | "application/x-photoshop" => Some("psd"),
        "video/mp4" => Some("mp4"),
        "video/webm" => Some("webm"),
        "video/quicktime" => Some("mov"),
        "video/x-matroska" => Some("mkv"),
        "video/x-msvideo" => Some("avi"),
        "video/x-m4v" => Some("m4v"),
        "video/mpeg" => Some("mpg"),
        "video/mp2t" => Some("ts"),
        "video/3gpp" => Some("3gp"),
        "video/x-flv" => Some("flv"),
        "video/x-ms-wmv" => Some("wmv"),
        "audio/mpeg" | "audio/mp3" => Some("mp3"),
        "audio/mp4" | "audio/x-m4a" => Some("m4a"),
        "audio/flac" | "audio/x-flac" => Some("flac"),
        "audio/wav" | "audio/x-wav" => Some("wav"),
        "audio/ogg" => Some("ogg"),
        "audio/aac" => Some("aac"),
        "audio/opus" => Some("opus"),
        "application/zip" => Some("zip"),
        "application/pdf" => Some("pdf"),
        "application/x-7z-compressed" => Some("7z"),
        "application/vnd.rar" | "application/x-rar-compressed" => Some("rar"),
        _ => None,
    }
}

fn same_media_family(ext: &str, mime: &str) -> bool {
    if mime.starts_with("image/") {
        matches!(
            ext,
            "jpg"
                | "jpeg"
                | "jpe"
                | "png"
                | "gif"
                | "webp"
                | "avif"
                | "bmp"
                | "tif"
                | "tiff"
                | "heic"
                | "heif"
        )
    } else if mime.starts_with("video/") {
        matches!(
            ext,
            "mp4"
                | "m4v"
                | "mkv"
                | "webm"
                | "mov"
                | "avi"
                | "mpeg"
                | "mpg"
                | "ts"
                | "wmv"
                | "flv"
                | "3gp"
        )
    } else if mime.starts_with("audio/") {
        matches!(ext, "mp3" | "m4a" | "wav" | "flac" | "ogg" | "opus" | "aac")
    } else {
        false
    }
}

fn extension_matches_mime(ext: &str, mime: &str) -> bool {
    match mime {
        "image/jpeg" | "image/jpg" => matches!(ext, "jpg" | "jpeg" | "jpe"),
        "image/tiff" => matches!(ext, "tif" | "tiff"),
        "video/mp4" => matches!(ext, "mp4" | "m4v"),
        "video/mpeg" => matches!(ext, "mpg" | "mpeg"),
        "audio/mp4" | "audio/x-m4a" => matches!(ext, "m4a" | "mp4"),
        other => mime_to_extension(other) == Some(ext),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::catalog::facts::{FactOrigin, LocalComponents, TimeField};

    #[test]
    fn publication_name_formats_local_datetime() {
        let minute = TimeFact {
            field: TimeField::Published,
            raw: None,
            source_record: FactOrigin {
                source_key: "test".into(),
                field: "published".into(),
            },
            import_event_id: None,
            value: TimeValue::LocalDateTime {
                components: LocalComponents {
                    year: 2026,
                    month: 3,
                    day: 14,
                    hour: 9,
                    minute: 5,
                    second: 42,
                    nanosecond: 0,
                },
            },
            precision: TimePrecision::Minute,
            zone_origin: ZoneOrigin::Unknown,
        };
        assert_eq!(publication_name(Some(&minute)), "26-03-14 09:05");
        let day = TimeFact {
            precision: TimePrecision::Day,
            ..minute
        };
        assert_eq!(publication_name(Some(&day)), "26-03-14");
        assert_eq!(publication_name(None), "");
        let unknown = TimeFact {
            precision: TimePrecision::Unknown,
            ..day
        };
        assert_eq!(publication_name(Some(&unknown)), "");
        let tpl = NameTemplate {
            tokens: vec![NameToken::Publication, NameToken::Title],
            separator: " ".into(),
        };
        let facts = NameFacts {
            title: "Undated Work".into(),
            ..Default::default()
        };
        assert_eq!(tpl.render(&facts).unwrap(), "Undated Work");
    }

    #[test]
    fn work_leaf_handles_cover_and_mime_extension_override() {
        let cover = NameFacts {
            role: Some(MediaRole::Cover),
            presentation: PresentationFacts {
                original_name: Some("0.jpeg".into()),
                ..Default::default()
            },
            mime: Some("image/webp".into()),
            ..Default::default()
        };
        assert_eq!(work_leaf(&cover), "cover.webp");

        let page_webp = NameFacts {
            role: Some(MediaRole::Primary),
            page_ordinal: Some(3),
            presentation: PresentationFacts {
                original_name: Some("p3.jpg".into()),
                ..Default::default()
            },
            mime: Some("image/webp".into()),
            ..Default::default()
        };
        assert_eq!(work_leaf(&page_webp), "0003.webp");

        let missing_ext = NameFacts {
            role: Some(MediaRole::Primary),
            presentation: PresentationFacts {
                original_name: Some("clip_01".into()),
                ..Default::default()
            },
            mime: Some("video/mp4".into()),
            ..Default::default()
        };
        assert_eq!(work_leaf(&missing_ext), "clip_01.mp4");

        let archive_cbz = NameFacts {
            role: Some(MediaRole::Attachment),
            presentation: PresentationFacts {
                original_name: Some("book.cbz".into()),
                ..Default::default()
            },
            mime: Some("application/zip".into()),
            ..Default::default()
        };
        assert_eq!(work_leaf(&archive_cbz), "book.cbz");
    }

    #[test]
    fn placeholder_bin_extension_resolves_from_concrete_mime_and_preserves_binary_files() {
        for (mime, expected_ext) in [
            ("video/mp4", "mp4"),
            ("VIDEO/MP4; codecs=avc1", "mp4"),
            ("video/quicktime", "mov"),
            ("video/webm", "webm"),
            ("video/x-matroska", "mkv"),
            ("video/3gpp", "3gp"),
            ("video/x-flv", "flv"),
            ("video/x-ms-wmv", "wmv"),
            ("image/jpeg", "jpg"),
            ("image/png", "png"),
            ("image/webp", "webp"),
            ("audio/ogg", "ogg"),
            ("audio/mpeg", "mp3"),
            ("audio/mp3", "mp3"),
            ("audio/x-flac", "flac"),
            ("application/pdf", "pdf"),
            ("application/zip", "zip"),
        ] {
            let facts = NameFacts {
                title: "3761.bin".into(),
                role: Some(MediaRole::Primary),
                presentation: PresentationFacts {
                    original_name: Some("3761.bin".into()),
                    ..Default::default()
                },
                mime: Some(mime.into()),
                ..Default::default()
            };
            assert_eq!(
                resolved_extension(&facts).as_deref(),
                Some(expected_ext),
                "mime={mime}"
            );
            assert_eq!(
                work_leaf(&facts),
                format!("3761.{expected_ext}"),
                "work_leaf mime={mime}"
            );
            assert_eq!(
                work_file_leaf(&facts),
                format!("3761.{expected_ext}"),
                "work_file_leaf mime={mime}"
            );
            assert_eq!(
                facts.presentation.original_name.as_deref(),
                Some("3761.bin")
            );
        }

        // Uppercase `.BIN` and double `.mp4.bin` titles never produce `.bin.mp4` or `.mp4.mp4`.
        for title in ["3761.BIN", "3761.mp4.bin", " 3761.bin "] {
            let facts = NameFacts {
                title: title.into(),
                role: Some(MediaRole::Primary),
                presentation: PresentationFacts {
                    original_name: Some("3761.BIN".into()),
                    ..Default::default()
                },
                mime: Some("video/mp4".into()),
                ..Default::default()
            };
            assert_eq!(work_file_leaf(&facts), "3761.mp4", "title={title:?}");
        }

        // Attachment `.bin` with concrete MIME resolves cleanly; real binary MIME stays `.bin`.
        let attachment_video = NameFacts {
            role: Some(MediaRole::Attachment),
            presentation: PresentationFacts {
                original_name: Some("3761.bin".into()),
                ..Default::default()
            },
            mime: Some("video/mp4".into()),
            ..Default::default()
        };
        assert_eq!(work_leaf(&attachment_video), "3761.mp4");

        for binary_mime in [Some("application/octet-stream"), None] {
            let binary = NameFacts {
                title: "3761.bin".into(),
                role: Some(MediaRole::Primary),
                presentation: PresentationFacts {
                    original_name: Some("3761.bin".into()),
                    ..Default::default()
                },
                mime: binary_mime.map(str::to_owned),
                ..Default::default()
            };
            assert_eq!(resolved_extension(&binary).as_deref(), Some("bin"));
            assert_eq!(work_leaf(&binary), "3761.bin");
            assert_eq!(work_file_leaf(&binary), "3761.bin");
        }
    }
}
