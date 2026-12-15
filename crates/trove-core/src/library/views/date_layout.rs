//! Pure dynamic naming, calendar bucketing, and semantic directory timestamps
//! for dated media views. No rendered filename is persisted in the CRDT graph.
use super::{
    names::{self, NameFacts, NameTemplate, NameToken},
    presets::ProviderViewSpec,
    readable_names,
};
use crate::library::{
    ItemProperties,
    catalog::facts::{TimeFact, TimeField, TimePrecision, TimeValue},
};
use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc};
use unicode_normalization::{UnicodeNormalization, char::decompose_canonical, is_nfc};
use weft_core::ConnectError;

pub const GROUP_TZ: &str = "Asia/Shanghai";
pub(crate) const UTC_PLUS_8_SECS: i64 = 8 * 3600;
/// UTF-8 budget in both NFC and NFD for a clean base name before numbering.
pub const DATE_LEAF_BUDGET_BYTES: usize = readable_names::BASE_BYTES;
/// UTF-8 budget in both NFC and NFD after appending a collision suffix.
pub const DATE_FINAL_NAME_BUDGET_BYTES: usize = 255;
/// Reserved UTF-8 byte headroom for disambiguation suffixes (`255 - 245 = 10` bytes,
/// fitting ` (2)` at 249B through ` (9999999)` at 255B without truncating a 245B base).
pub const DATE_DISAMBIGUATION_RESERVE_BYTES: usize =
    DATE_FINAL_NAME_BUDGET_BYTES - DATE_LEAF_BUDGET_BYTES;
/// Soft UTF-8 byte budget for `{scope}` inside `{code}.{scope}`.
pub const DATE_SCOPE_MAX_BYTES: usize = 48;

const RESERVED_PREFIX: &str = ".weft-publish-";
const CLEAN_METADATA_MAX_BYTES: usize = 96;

/// Identify the import day partition of an Artifact from its retained properties.
/// Prefers `LatestImport` (instant then civil day), falling back to `FirstImport`,
/// and returns `DateGroupKey::Unknown` for undated Artifacts so their `unknown-date`
/// subtree is invalidated when deleted/hidden.
/// Returns `None` if an existing scalar has an invalid type or range.
pub(super) fn retained_import_day(
    properties: &ItemProperties,
    tz: &jiff::tz::TimeZone,
) -> Option<super::DateGroupKey> {
    for field in [TimeField::LatestImport, TimeField::FirstImport] {
        if let Some(value) = properties.get(field.property()) {
            let ms = value.as_i64()?;
            let date = date_from_ms_in_tz(ms, tz)?;
            return Some(super::DateGroupKey::Day {
                year: i16::try_from(date.year()).ok()?,
                month: u8::try_from(date.month()).ok()?,
                day: u8::try_from(date.day()).ok()?,
            });
        }
        if let Some(value) = properties.get(field.civil_property()) {
            let days = value.as_i64()?;
            let date = civil_date(days)?;
            return Some(super::DateGroupKey::Day {
                year: i16::try_from(date.year()).ok()?,
                month: u8::try_from(date.month()).ok()?,
                day: u8::try_from(date.day()).ok()?,
            });
        }
    }
    Some(super::DateGroupKey::Unknown)
}

/// Resolve a `DateTimeZone` using the bundled IANA database (exact historical
/// DST transitions for named zones, matching Weft's calendar grouping) and
/// reserving fixed-offset arithmetic strictly for explicit `DateTimeZone::Fixed`.
pub(super) fn resolve_group_tz(zone: &super::DateTimeZone) -> Option<jiff::tz::TimeZone> {
    match zone {
        super::DateTimeZone::Named { name } => {
            if name.is_empty() || name.len() > 128 {
                return None;
            }
            jiff::tz::TimeZoneDatabase::bundled().get(name).ok()
        }
        super::DateTimeZone::Fixed { seconds } => {
            let offset = jiff::tz::Offset::from_seconds(*seconds).ok()?;
            Some(jiff::tz::TimeZone::fixed(offset))
        }
    }
}

fn date_from_ms_in_tz(utc_ms: i64, tz: &jiff::tz::TimeZone) -> Option<NaiveDate> {
    let ts = jiff::Timestamp::from_millisecond(utc_ms).ok()?;
    let d = ts.to_zoned(tz.clone()).date();
    NaiveDate::from_ymd_opt(
        i32::from(d.year()),
        u32::try_from(d.month()).ok()?,
        u32::try_from(d.day()).ok()?,
    )
}

/// Extract the calendar year group key for a single `TimeField` from hydrated
/// properties under `tz`, returning `None` when the field is absent or invalid.
#[cfg(not(target_arch = "wasm32"))]
pub(super) fn year_key_from_property(
    properties: &ItemProperties,
    field: TimeField,
    tz: &jiff::tz::TimeZone,
) -> Option<super::DateGroupKey> {
    if let Some(value) = properties.get(field.property()) {
        let ms = value.as_i64()?;
        let date = date_from_ms_in_tz(ms, tz)?;
        return Some(super::DateGroupKey::Year {
            year: i16::try_from(date.year()).ok()?,
        });
    }
    if let Some(value) = properties.get(field.civil_property()) {
        let days = value.as_i64()?;
        let date = civil_date(days)?;
        return Some(super::DateGroupKey::Year {
            year: i16::try_from(date.year()).ok()?,
        });
    }
    None
}

/// Resolve the calendar day mtime (nanoseconds since Unix epoch) of one unit
/// directly from its hydrated properties using `fields` priority order and the
/// exact `group_tz` conversion matching Weft's SQL calendar grouping.
pub(super) fn properties_calendar_mtime_ns(
    properties: &ItemProperties,
    fields: &[super::DateField],
    tz: &jiff::tz::TimeZone,
) -> Option<i64> {
    for field in fields {
        if field.source != super::DateSourceSelector::Unit {
            continue;
        }
        if let Some([instant_key]) = field.instant_path.as_deref()
            && let Some(ms) = properties
                .get(instant_key.as_str())
                .and_then(|v| v.as_i64())
            && let Some(date) = date_from_ms_in_tz(ms, tz)
        {
            return end_of_day_utc_plus_8_ns(date);
        }
        if let Some([civil_key]) = field.civil_path.as_deref()
            && let Some(days) = properties.get(civil_key.as_str()).and_then(|v| v.as_i64())
            && let Some(date) = civil_date(days)
        {
            return end_of_day_utc_plus_8_ns(date);
        }
    }
    None
}

/// Deterministic semantic mtime (nanoseconds since Unix epoch) for calendar
/// buckets in fixed UTC+8 (`+08:00`, `Asia/Shanghai`). End-of-day (`23:59:59+08:00`)
/// guarantees monotonic ordering under Finder Date Modified descending.
pub fn calendar_mtime_ns(key: super::DateGroupKey) -> Option<i64> {
    let date = match key {
        super::DateGroupKey::Day { year, month, day } => {
            NaiveDate::from_ymd_opt(i32::from(year), u32::from(month), u32::from(day))?
        }
        super::DateGroupKey::Month { year, month } => last_day_of_month(i32::from(year), month)?,
        super::DateGroupKey::Year { year } => NaiveDate::from_ymd_opt(i32::from(year), 12, 31)?,
        super::DateGroupKey::Unknown => return None,
    };
    end_of_day_utc_plus_8_ns(date)
}

/// Deterministic semantic mtime (nanoseconds since Unix epoch) for a Work or
/// Artifact from its hydrated time properties (`Published` > `ContentCreated` >
/// `LatestImport` > `FirstImport`).
pub fn work_mtime_ns(properties: &ItemProperties) -> Option<i64> {
    for field in [
        TimeField::Published,
        TimeField::ContentCreated,
        TimeField::LatestImport,
        TimeField::FirstImport,
    ] {
        if let Some(ms) = properties.get(field.property()).and_then(|v| v.as_i64()) {
            return ms.checked_mul(1_000_000);
        }
        if let Some(days) = properties
            .get(field.civil_property())
            .and_then(|v| v.as_i64())
            && let Some(date) = civil_date(days)
        {
            return end_of_day_utc_plus_8_ns(date);
        }
    }
    None
}

fn last_day_of_month(year: i32, month: u8) -> Option<NaiveDate> {
    let (next_year, next_month) = if month == 12 {
        (year.checked_add(1)?, 1)
    } else {
        (year, u32::from(month) + 1)
    };
    NaiveDate::from_ymd_opt(next_year, next_month, 1)?.pred_opt()
}

fn end_of_day_utc_plus_8_ns(date: NaiveDate) -> Option<i64> {
    let local = date.and_hms_opt(23, 59, 59)?;
    let utc_secs = local.and_utc().timestamp().checked_sub(UTC_PLUS_8_SECS)?;
    utc_secs.checked_mul(1_000_000_000)
}

fn civil_date(days: i64) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt(1970, 1, 1)?.checked_add_signed(chrono::Duration::days(days))
}

pub(crate) fn utc_plus_8_datetime_from_ms(utc_ms: i64) -> Option<chrono::NaiveDateTime> {
    let utc = DateTime::<Utc>::from_timestamp_millis(utc_ms)?;
    utc.naive_utc()
        .checked_add_signed(chrono::Duration::seconds(UTC_PLUS_8_SECS))
}

pub(crate) fn work_template() -> NameTemplate {
    NameTemplate {
        tokens: vec![
            NameToken::DateSourceLabel,
            NameToken::DatePublication,
            NameToken::DateTitle,
        ],
        separator: " ".into(),
    }
}

pub(crate) fn flat_template() -> NameTemplate {
    NameTemplate {
        tokens: vec![
            NameToken::DateSourceLabel,
            NameToken::DatePublication,
            NameToken::DateBody,
        ],
        separator: " ".into(),
    }
}

pub(crate) fn is_date_work_template(template: &NameTemplate) -> bool {
    matches!(template.tokens.last(), Some(NameToken::DateTitle))
}

pub(crate) fn is_date_flat_template(template: &NameTemplate) -> bool {
    template.tokens.contains(&NameToken::DateBody)
}

/// Render a flat `date-type` leaf name:
/// `{code}.{scope} [yy-mm-dd HH.MM] {body}.{ext}`
/// strictly within `DATE_LEAF_BUDGET_BYTES` (245) UTF-8 bytes in NFC and NFD, reserving
/// the file extension FIRST so collision suffixes (` (999)`) never exceed 255B.
pub fn render_date_flat(
    facts: &NameFacts,
    providers: &[ProviderViewSpec],
) -> Result<String, ConnectError> {
    let prefix = date_prefix(facts, providers);
    let resolved_ext = names::resolved_extension(facts);
    let ext_suffix = resolved_ext
        .as_deref()
        .map(|ext| format!(".{ext}"))
        .unwrap_or_default();

    let raw_stem = flat_body_stem(facts, resolved_ext.as_deref());
    let cleaned = sanitize_segment(&raw_stem);
    let deduped = strip_leading_date(&cleaned, facts.publication.as_ref());
    let stem = if deduped.is_empty() {
        "untitled"
    } else {
        deduped
    };

    finalize_date_component(prefixed_name(&prefix, stem, &ext_suffix))
}

/// Render a `date-type` work folder name:
/// `{code}.{scope} [yy-mm-dd HH.MM] {title}`
/// strictly within `DATE_LEAF_BUDGET_BYTES` (245) UTF-8 bytes in NFC and NFD.
pub fn render_date_work_folder(
    facts: &NameFacts,
    providers: &[ProviderViewSpec],
) -> Result<String, ConnectError> {
    let prefix = date_prefix(facts, providers);
    let cleaned = sanitize_segment(&facts.title);
    let deduped = strip_leading_date(&cleaned, facts.publication.as_ref());
    let title = if deduped.is_empty() {
        "untitled"
    } else {
        deduped
    };

    finalize_date_component(prefixed_name(&prefix, title, ""))
}

fn prefixed_name(prefix: &str, stem: &str, ext_suffix: &str) -> String {
    let available = DATE_LEAF_BUDGET_BYTES.saturating_sub(ext_suffix.len());
    let prefix = soft_truncate_utf8(prefix, available);
    let budget = available.saturating_sub(component_bytes(&prefix) + 1);
    if budget < readable_names::ELLIPSIS.len_utf8() {
        return format!("{prefix}{ext_suffix}");
    }
    let body = soft_truncate_utf8(stem, budget);
    if body.is_empty() {
        format!("{prefix}{ext_suffix}")
    } else {
        format!("{prefix} {body}{ext_suffix}")
    }
}

fn date_prefix(facts: &NameFacts, providers: &[ProviderViewSpec]) -> String {
    let source = names::date_source_label(facts, providers);
    let date = names::date_publication_name(facts.publication.as_ref());
    if date.is_empty() {
        source
    } else {
        format!("{source} {date}")
    }
}

fn flat_body_stem(facts: &NameFacts, resolved_ext: Option<&str>) -> String {
    let title = facts.title.trim();
    if !title.is_empty() {
        return match resolved_ext {
            Some(ext) => names::strip_redundant_title_extension(title, ext).to_owned(),
            None => title.to_owned(),
        };
    }
    if let Some(original) = facts
        .presentation
        .original_name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if let Some((stem, _)) = split_ascii_extension(original)
            && !stem.trim().is_empty()
        {
            return stem.trim().to_owned();
        }
        return original.to_owned();
    }
    "untitled".into()
}

pub(crate) fn split_ascii_extension(value: &str) -> Option<(&str, &str)> {
    let (stem, ext) = value.rsplit_once('.')?;
    if stem.is_empty()
        || ext.is_empty()
        || ext.len() > 16
        || !ext.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return None;
    }
    Some((stem, ext))
}

fn finalize_date_component(value: String) -> Result<String, ConnectError> {
    finalize_clean_component(value, "untitled")
}

fn finalize_clean_component(value: String, fallback: &'static str) -> Result<String, ConnectError> {
    let mut name = if is_nfc(&value) {
        value
    } else {
        value.nfc().collect()
    };
    if name.starts_with(RESERVED_PREFIX) {
        name.replace_range(..1, "_");
    }
    if name.is_empty() || matches!(name.as_str(), "." | "..") {
        name = fallback.to_owned();
    }
    if component_bytes(&name) > DATE_LEAF_BUDGET_BYTES
        || name.contains(['/', '\0'])
        || !is_nfc(&name)
    {
        return Err(super::plan::invalid("invalid rendered view component"));
    }
    Ok(name)
}

fn sanitize_separator(separator: &str) -> String {
    let nfc: String = if is_nfc(separator) {
        separator.to_owned()
    } else {
        separator.nfc().collect()
    };
    nfc.chars()
        .map(|ch| {
            if ch == '/' || ch == '\\' || ch == '\0' || ch.is_control() || ch == '\u{FEFF}' {
                ' '
            } else {
                ch
            }
        })
        .collect()
}

/// Structured inputs for rendering a clean NFC `trove:similar_media` filename.
#[derive(Clone, Debug, Default)]
pub struct SimilarMediaNameInputs<'a> {
    pub cluster_key: &'a str,
    pub rank: i64,
    pub clarity_score: i64,
    pub clarity_grade: &'a str,
    pub effective_resolution: i64,
    pub file_size: u64,
    pub media_kind: &'a str,
    pub match_note: Option<&'a str>,
    pub title: &'a str,
    pub original_name: Option<&'a str>,
    pub mime: Option<&'a str>,
    pub role: Option<crate::library::catalog::facts::MediaRole>,
}

/// Format a positive byte count as a compact human-readable token for
/// `trove:similar_media` quality brackets (`512B`, `850KB`, `482MB`, `1.42GB`, `12.3GB`).
pub fn format_similar_media_size(bytes: u64) -> Option<String> {
    if bytes == 0 {
        return None;
    }
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;
    const TIB: u64 = 1024 * GIB;
    if bytes < KIB {
        Some(format!("{bytes}B"))
    } else if bytes < MIB {
        let kb = ((bytes as f64) / (KIB as f64)).round() as u64;
        if kb >= 1024 {
            Some("1MB".to_owned())
        } else {
            Some(format!("{kb}KB"))
        }
    } else if bytes < GIB {
        let mb = ((bytes as f64) / (MIB as f64)).round() as u64;
        if mb >= 1024 {
            Some("1.00GB".to_owned())
        } else {
            Some(format!("{mb}MB"))
        }
    } else if bytes < TIB {
        let gb = (bytes as f64) / (GIB as f64);
        if gb < 9.995 {
            Some(format!("{gb:.2}GB"))
        } else if gb < 99.95 {
            Some(format!("{gb:.1}GB"))
        } else {
            let rounded = gb.round() as u64;
            if rounded >= 1024 {
                Some("1.00TB".to_owned())
            } else {
                Some(format!("{rounded}GB"))
            }
        }
    } else {
        let tb = (bytes as f64) / (TIB as f64);
        if tb < 9.995 {
            Some(format!("{tb:.2}TB"))
        } else if tb < 99.95 {
            Some(format!("{tb:.1}TB"))
        } else {
            Some(format!("{tb:.0}TB"))
        }
    }
}

/// Render a clean NFC UTF-8 `trove:similar_media` filename strictly within
/// `DATE_LEAF_BUDGET_BYTES` (245 bytes), preserving the original/MIME-checked
/// file extension FIRST so any collision disambiguation suffix fits within 255B.
///
/// Format:
/// - Video (`media_kind != "image"`): `"{cluster_key} #{rank:02} [{grade} {eff_res}p Q{q:02} {size}{note}] {title}.{ext}"`
/// - Image (`media_kind == "image"`): `"{cluster_key} #{rank:02} [{grade} {eff_res}px Q{q:02} {size}{note}] {title}.{ext}"`
/// - When `effective_resolution <= 0`, omit the resolution token (e.g. `[S Q96 482MB]`).
/// - When `file_size == 0`, omit the size token.
/// - When `match_note` is absent, empty, or `"EXACT"`, omit `{note}`.
pub fn render_similar_media_name(
    inputs: &SimilarMediaNameInputs<'_>,
) -> Result<String, ConnectError> {
    let cluster_key = {
        let cleaned = sanitize_segment(inputs.cluster_key);
        if cleaned.is_empty() {
            "G00000".to_owned()
        } else {
            cleaned
        }
    };
    let rank = inputs.rank.clamp(0, 999_999);
    let grade = {
        let cleaned = sanitize_segment(inputs.clarity_grade);
        if cleaned.is_empty() {
            "?".to_owned()
        } else {
            cleaned
        }
    };
    let quality = inputs.clarity_score.clamp(0, 9999) / 100;
    let mut bracket_parts = Vec::with_capacity(5);
    bracket_parts.push(grade);
    if inputs.effective_resolution > 0 {
        let suffix = if inputs.media_kind.eq_ignore_ascii_case("image") {
            "px"
        } else {
            "p"
        };
        bracket_parts.push(format!("{}{suffix}", inputs.effective_resolution));
    }
    bracket_parts.push(format!("Q{quality:02}"));
    if let Some(size_tok) = format_similar_media_size(inputs.file_size) {
        bracket_parts.push(size_tok);
    }
    if let Some(note) = inputs
        .match_note
        .map(sanitize_segment)
        .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("EXACT"))
    {
        bracket_parts.push(note);
    }
    let prefix = format!("{cluster_key} #{rank:02} [{}]", bracket_parts.join(" "));

    let mut ext_facts = NameFacts {
        role: inputs.role,
        mime: inputs.mime.map(str::to_owned),
        ..Default::default()
    };
    ext_facts.presentation.original_name = inputs
        .original_name
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            let trimmed = inputs.title.trim();
            split_ascii_extension(trimmed).map(|_| trimmed.to_owned())
        });
    let resolved_ext = names::resolved_extension(&ext_facts);
    let ext_suffix = resolved_ext
        .as_deref()
        .map(|ext| format!(".{ext}"))
        .unwrap_or_default();

    let raw_stem = similar_media_stem(inputs.title, inputs.original_name, resolved_ext.as_deref());
    let cleaned_stem = sanitize_segment(&raw_stem);
    let stem = if cleaned_stem.is_empty() {
        "untitled"
    } else {
        cleaned_stem.as_str()
    };

    finalize_clean_component(prefixed_name(&prefix, stem, &ext_suffix), "unknown-file")
}

fn similar_media_stem(
    title: &str,
    original_name: Option<&str>,
    resolved_ext: Option<&str>,
) -> String {
    let title = title.trim();
    if !title.is_empty() {
        return match resolved_ext {
            Some(ext) => names::strip_redundant_title_extension(title, ext).to_owned(),
            None => title.to_owned(),
        };
    }
    if let Some(original) = original_name
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if let Some((stem, _)) = split_ascii_extension(original)
            && !stem.trim().is_empty()
        {
            return stem.trim().to_owned();
        }
        return original.to_owned();
    }
    "untitled".into()
}

/// Render a clean NFC UTF-8 directory component strictly within
/// `DATE_LEAF_BUDGET_BYTES` (245 bytes), keeping human punctuation `( ) % ~ …`
/// readable and sanitizing only filesystem-unsafe/control characters.
pub(crate) fn clean_directory_component(raw: &str) -> Result<String, ConnectError> {
    let cleaned = sanitize_segment(raw);
    let candidate = if cleaned.is_empty() {
        "untitled"
    } else {
        cleaned.as_str()
    };
    let truncated = soft_truncate_utf8(candidate, DATE_LEAF_BUDGET_BYTES);
    finalize_clean_component(truncated, "untitled")
}

/// Render a clean NFC UTF-8 file component strictly within
/// `DATE_LEAF_BUDGET_BYTES` (245 bytes), preserving ASCII file extensions FIRST
/// when truncating and keeping human punctuation `( ) % ~ …` readable.
pub(crate) fn clean_file_component(raw: &str) -> Result<String, ConnectError> {
    let cleaned = sanitize_segment(raw);
    if cleaned.is_empty() {
        return Ok("unknown-file".into());
    }
    let rendered = if component_bytes(&cleaned) <= DATE_LEAF_BUDGET_BYTES {
        cleaned
    } else if let Some((stem, ext)) = split_ascii_extension(&cleaned) {
        let ext_suffix = format!(".{ext}");
        let stem_budget = DATE_LEAF_BUDGET_BYTES.saturating_sub(ext_suffix.len());
        let trunc = soft_truncate_utf8(stem, stem_budget);
        if trunc.is_empty() {
            format!("unknown-file{ext_suffix}")
        } else {
            format!("{trunc}{ext_suffix}")
        }
    } else {
        soft_truncate_utf8(&cleaned, DATE_LEAF_BUDGET_BYTES)
    };
    finalize_clean_component(rendered, "unknown-file")
}

/// Render a clean NFC UTF-8 directory template within `DATE_LEAF_BUDGET_BYTES`
/// (245 bytes), bounding long prefix metadata so the terminal title remains
/// readable.
pub(crate) fn render_clean_directory_template(
    template: &NameTemplate,
    facts: &NameFacts,
    providers: &[ProviderViewSpec],
) -> Result<String, ConnectError> {
    readable_names::validate_template(template)?;
    if is_date_work_template(template) {
        return render_date_work_folder(facts, providers);
    }
    let raw = template.render_with(facts, providers)?;
    let cleaned = sanitize_segment(&raw);
    if template.tokens.len() <= 1 || component_bytes(&cleaned) <= DATE_LEAF_BUDGET_BYTES {
        return clean_directory_component(&raw);
    }

    let prefix_tokens = &template.tokens[..template.tokens.len() - 1];
    let raw_meta = NameTemplate {
        tokens: prefix_tokens.to_vec(),
        separator: template.separator.clone(),
    }
    .render_with(facts, providers)?;
    let meta = sanitize_segment(&raw_meta);
    if meta.is_empty() {
        return clean_directory_component(&raw);
    }
    let meta = soft_truncate_utf8(&meta, CLEAN_METADATA_MAX_BYTES);
    let sep = sanitize_separator(&template.separator);
    let title_raw = if facts.title.is_empty() {
        "untitled"
    } else {
        &facts.title
    };
    let title_cleaned = sanitize_segment(title_raw);
    let title_src = if title_cleaned.is_empty() {
        "untitled"
    } else {
        title_cleaned.as_str()
    };
    let rendered = if let Some(title_budget) =
        DATE_LEAF_BUDGET_BYTES.checked_sub(component_bytes(&meta) + component_bytes(&sep))
        && title_budget >= readable_names::ELLIPSIS.len_utf8()
    {
        let title = soft_truncate_utf8(title_src, title_budget);
        if title.is_empty() {
            meta
        } else {
            format!("{meta}{sep}{title}")
        }
    } else {
        return clean_directory_component(&raw);
    };
    let rendered = if is_nfc(&rendered) {
        rendered
    } else {
        rendered.nfc().collect()
    };
    if component_bytes(&rendered) > DATE_LEAF_BUDGET_BYTES {
        return clean_directory_component(&raw);
    }
    finalize_clean_component(rendered, "untitled")
}

/// Render a clean NFC UTF-8 file template within `DATE_LEAF_BUDGET_BYTES`
/// (245 bytes), preserving populated multi-token prefixes and the terminal file
/// extension when truncating.
pub(crate) fn render_clean_file_template(
    template: &NameTemplate,
    facts: &NameFacts,
    providers: &[ProviderViewSpec],
) -> Result<String, ConnectError> {
    if is_date_flat_template(template) {
        return render_date_flat(facts, providers);
    }
    let raw = template.render_with(facts, providers)?;
    let cleaned = sanitize_segment(&raw);
    if template.tokens.len() <= 1 || component_bytes(&cleaned) <= DATE_LEAF_BUDGET_BYTES {
        return clean_file_component(&raw);
    }

    let mut parts = Vec::new();
    for token in &template.tokens {
        let value = NameTemplate {
            tokens: vec![token.clone()],
            separator: String::new(),
        }
        .render_with(facts, providers)?;
        let part = sanitize_segment(&value);
        if !part.is_empty() {
            parts.push(part);
        }
    }
    if parts.len() <= 1 {
        return clean_file_component(&raw);
    }
    let sep = sanitize_separator(&template.separator);
    let Some(budget) =
        DATE_LEAF_BUDGET_BYTES.checked_sub(component_bytes(&sep) * (parts.len() - 1))
    else {
        return clean_file_component(&raw);
    };
    let lengths: Vec<_> = parts.iter().map(|part| component_bytes(part)).collect();
    let mut limits = vec![0usize; parts.len()];
    for _ in 0..budget {
        let Some(index) = (0..parts.len())
            .filter(|&index| limits[index] < lengths[index])
            .min_by_key(|&index| limits[index])
        else {
            break;
        };
        limits[index] += 1;
    }

    let mut rendered_parts = Vec::with_capacity(parts.len());
    for (index, part) in parts.iter().enumerate() {
        let limit = limits[index];
        if lengths[index] <= limit {
            rendered_parts.push(part.clone());
            continue;
        }
        if index + 1 == parts.len()
            && let Some((stem, ext)) = split_ascii_extension(part)
        {
            let ext_suffix = format!(".{ext}");
            let Some(stem_budget) = limit.checked_sub(ext_suffix.len()) else {
                return clean_file_component(&raw);
            };
            let trunc = soft_truncate_utf8(stem, stem_budget);
            if trunc.is_empty() {
                return clean_file_component(&raw);
            }
            rendered_parts.push(format!("{trunc}{ext_suffix}"));
        } else {
            let trunc = soft_truncate_utf8(part, limit);
            if trunc.is_empty() {
                return clean_file_component(&raw);
            }
            rendered_parts.push(trunc);
        }
    }
    let combined = rendered_parts.join(&sep);
    let combined = if is_nfc(&combined) {
        combined
    } else {
        combined.nfc().collect()
    };
    if component_bytes(&combined) > DATE_LEAF_BUDGET_BYTES {
        return clean_file_component(&raw);
    }
    finalize_clean_component(combined, "unknown-file")
}

/// Normalize to NFC, replace filesystem-unsafe and control characters with spaces,
/// collapse consecutive whitespace, and reject bare `.` or `..`.
pub(crate) fn sanitize_segment(value: &str) -> String {
    let nfc: String = if is_nfc(value) {
        value.to_owned()
    } else {
        value.nfc().collect()
    };
    let mut out = String::with_capacity(nfc.len());
    let mut prev_space = true;
    for ch in nfc.chars() {
        let mapped = if ch == '/' || ch == '\\' || ch == '\0' || ch.is_control() || ch == '\u{FEFF}'
        {
            ' '
        } else {
            ch
        };
        if mapped.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(mapped);
            prev_space = false;
        }
    }
    while out.ends_with(' ') {
        out.pop();
    }
    if matches!(out.as_str(), "." | "..") {
        out.clear();
    }
    out
}

// macOS can pass the decomposed spelling through a 255-byte path component
// check before lookup reaches FSKit. Canonical reordering preserves byte counts.
fn decomposed_bytes(ch: char) -> usize {
    let mut bytes = 0;
    decompose_canonical(ch, |part| bytes += part.len_utf8());
    bytes
}

fn component_bytes(nfc: &str) -> usize {
    if nfc.is_ascii() {
        return nfc.len();
    }
    nfc.len().max(nfc.chars().map(decomposed_bytes).sum())
}

/// Longest whole-scalar prefix of an NFC name fitting both UTF-8 spellings.
pub(super) fn component_prefix(nfc: &str, max_bytes: usize) -> &str {
    let prefix = &nfc[..nfc.floor_char_boundary(max_bytes)];
    if !prefix.is_ascii() {
        let mut remaining = max_bytes;
        for (offset, ch) in prefix.char_indices() {
            let Some(rest) = remaining.checked_sub(decomposed_bytes(ch)) else {
                return &prefix[..offset];
            };
            remaining = rest;
        }
    }
    prefix
}

// Scope is an existing NFC-only presentation limit. The whole component
// accounts for its NFD cost without altering the scope in short names.
pub(super) fn truncate_scope(scope: String) -> String {
    if scope.len() <= DATE_SCOPE_MAX_BYTES {
        return scope;
    }
    let end = scope.floor_char_boundary(DATE_SCOPE_MAX_BYTES - readable_names::ELLIPSIS.len_utf8());
    with_ellipsis(&scope[..end])
}

pub(super) fn normalized_component(value: &str) -> std::borrow::Cow<'_, str> {
    if is_nfc(value) {
        std::borrow::Cow::Borrowed(value)
    } else {
        std::borrow::Cow::Owned(value.nfc().collect())
    }
}

fn soft_truncate_utf8(value: &str, max_bytes: usize) -> String {
    let nfc = normalized_component(value);
    if nfc.len() <= max_bytes && component_bytes(&nfc) <= max_bytes {
        return nfc.into_owned();
    }
    let ellipsis_len = readable_names::ELLIPSIS.len_utf8();
    if max_bytes < ellipsis_len {
        return String::new();
    }
    with_ellipsis(component_prefix(&nfc, max_bytes - ellipsis_len))
}

fn with_ellipsis(prefix: &str) -> String {
    let trimmed = prefix.trim_end();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut result = String::with_capacity(trimmed.len() + readable_names::ELLIPSIS.len_utf8());
    result.push_str(trimmed);
    result.push(readable_names::ELLIPSIS);
    result
}

/// Strip a leading publication date prefix from `stem` when it duplicates the
/// rendered `[yy-mm-dd ...]` segment, avoiding doubled dates in `date-type`.
pub(crate) fn strip_leading_date<'a>(stem: &'a str, fact: Option<&TimeFact>) -> &'a str {
    let Some(PublicationDateParts {
        year,
        month,
        day,
        hour_min,
    }) = publication_date_parts(fact)
    else {
        return stem;
    };
    let yy = year.rem_euclid(100);
    let mut patterns = Vec::with_capacity(14);
    if let Some((hour, minute)) = hour_min {
        patterns.push(format!(
            "[{year:04}-{month:02}-{day:02} {hour:02}.{minute:02}]"
        ));
        patterns.push(format!(
            "[{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}]"
        ));
        patterns.push(format!(
            "[{yy:02}-{month:02}-{day:02} {hour:02}.{minute:02}]"
        ));
        patterns.push(format!(
            "[{yy:02}-{month:02}-{day:02} {hour:02}:{minute:02}]"
        ));
        patterns.push(format!(
            "{year:04}-{month:02}-{day:02} {hour:02}.{minute:02}"
        ));
        patterns.push(format!(
            "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}"
        ));
        patterns.push(format!("{yy:02}-{month:02}-{day:02} {hour:02}.{minute:02}"));
        patterns.push(format!("{yy:02}-{month:02}-{day:02} {hour:02}:{minute:02}"));
    }
    patterns.push(format!("[{year:04}-{month:02}-{day:02}]"));
    patterns.push(format!("[{yy:02}-{month:02}-{day:02}]"));
    patterns.push(format!("{year:04}-{month:02}-{day:02}"));
    patterns.push(format!("{year:04}_{month:02}_{day:02}"));
    patterns.push(format!("{year:04}.{month:02}.{day:02}"));
    patterns.push(format!("{yy:02}-{month:02}-{day:02}"));
    patterns.push(format!("{year:04}{month:02}{day:02}"));

    for pattern in &patterns {
        if let Some(rest) = stem.strip_prefix(pattern.as_str()) {
            let bracketed = pattern.ends_with(']');
            let separated = bracketed
                || rest.is_empty()
                || rest
                    .chars()
                    .next()
                    .is_some_and(|ch| matches!(ch, ' ' | '-' | '_' | '.' | '|' | ':' | '[' | '('));
            if !separated {
                continue;
            }
            let trimmed = rest
                .trim_start_matches(|ch: char| ch.is_whitespace() || matches!(ch, '-' | '_' | '|'));
            if !trimmed.is_empty() {
                return trimmed;
            }
        }
    }
    stem
}

struct PublicationDateParts {
    year: i32,
    month: u32,
    day: u32,
    hour_min: Option<(u32, u32)>,
}

fn publication_date_parts(fact: Option<&TimeFact>) -> Option<PublicationDateParts> {
    let fact = fact?;
    match &fact.value {
        TimeValue::Instant { utc_ms } => {
            if fact.precision == TimePrecision::Unknown {
                return None;
            }
            let local = utc_plus_8_datetime_from_ms(*utc_ms)?;
            let hour_min =
                (fact.precision != TimePrecision::Day).then_some((local.hour(), local.minute()));
            Some(PublicationDateParts {
                year: local.year(),
                month: local.month(),
                day: local.day(),
                hour_min,
            })
        }
        TimeValue::LocalDateTime { components } => {
            if fact.precision == TimePrecision::Unknown {
                return None;
            }
            let date = NaiveDate::from_ymd_opt(components.year, components.month, components.day)?;
            let time = date.and_hms_opt(components.hour, components.minute, components.second)?;
            let hour_min =
                (fact.precision != TimePrecision::Day).then_some((time.hour(), time.minute()));
            Some(PublicationDateParts {
                year: date.year(),
                month: date.month(),
                day: date.day(),
                hour_min,
            })
        }
        TimeValue::CivilDate { year, month, day } => {
            let date = NaiveDate::from_ymd_opt(*year, *month, *day)?;
            Some(PublicationDateParts {
                year: date.year(),
                month: date.month(),
                day: date.day(),
                hour_min: None,
            })
        }
        TimeValue::Unknown { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::catalog::facts::{
        FactOrigin, LocalComponents, PresentationFacts, ZoneOrigin,
    };

    fn test_time_fact(
        value: TimeValue,
        precision: TimePrecision,
        zone_origin: ZoneOrigin,
    ) -> TimeFact {
        TimeFact {
            field: TimeField::Published,
            raw: None,
            source_record: FactOrigin {
                source_key: "test".into(),
                field: "published".into(),
            },
            import_event_id: None,
            precision,
            zone_origin,
            value,
        }
    }

    #[test]
    fn calendar_mtime_is_monotonic_utc_plus_8_end_of_day() {
        let day1 = calendar_mtime_ns(super::super::DateGroupKey::Day {
            year: 2026,
            month: 12,
            day: 5,
        })
        .unwrap();
        let day2 = calendar_mtime_ns(super::super::DateGroupKey::Day {
            year: 2026,
            month: 12,
            day: 6,
        })
        .unwrap();
        assert_eq!(day2 - day1, 86_400 * 1_000_000_000);
        // 2026-12-06 23:59:59+08:00 == 2026-12-06 15:59:59 UTC
        let expected_utc = NaiveDate::from_ymd_opt(2026, 12, 6)
            .unwrap()
            .and_hms_opt(15, 59, 59)
            .unwrap()
            .and_utc()
            .timestamp()
            * 1_000_000_000;
        assert_eq!(day2, expected_utc);
        assert_eq!(
            calendar_mtime_ns(super::super::DateGroupKey::Year { year: 2026 }),
            calendar_mtime_ns(super::super::DateGroupKey::Day {
                year: 2026,
                month: 12,
                day: 31
            })
        );
        assert_eq!(
            calendar_mtime_ns(super::super::DateGroupKey::Month {
                year: 2024,
                month: 2
            }),
            calendar_mtime_ns(super::super::DateGroupKey::Day {
                year: 2024,
                month: 2,
                day: 29
            })
        );
        assert_eq!(calendar_mtime_ns(super::super::DateGroupKey::Unknown), None);
    }

    #[test]
    fn render_date_flat_respects_245_byte_budget_and_reserves_extension_first() {
        let spec = ProviderViewSpec {
            id: "alpha".into(),
            label: "Alpha".into(),
            short_code: Some("al".into()),
            layout: super::super::NativeViewLayout::CreatorWorks,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_source_label: None,
            date_creator_split_at: None,
        };
        let facts = NameFacts {
            title: "中文长标题内容".repeat(40),
            creator: Some("创作者很长的显示名称用于测试截断预算控制效果超过四十八字节".into()),
            provider: Some("alpha".into()),
            publication: Some(test_time_fact(
                TimeValue::Instant {
                    // 2026-03-14 04:30:00 UTC == 2026-03-14 12:30:00+08:00
                    utc_ms: NaiveDate::from_ymd_opt(2026, 3, 14)
                        .unwrap()
                        .and_hms_opt(4, 30, 0)
                        .unwrap()
                        .and_utc()
                        .timestamp_millis(),
                },
                TimePrecision::Minute,
                ZoneOrigin::Epoch,
            )),
            mime: Some("video/mp4".into()),
            ..NameFacts::default()
        };
        let rendered = render_date_flat(&facts, &[spec]).unwrap();
        assert!(rendered.len() <= DATE_LEAF_BUDGET_BYTES);
        assert!(is_nfc(&rendered));
        assert!(rendered.starts_with("al."));
        assert!(rendered.contains(" [26-03-14 12.30] "));
        assert!(rendered.ends_with("….mp4"));
        assert!(!rendered.contains('~'));
    }

    #[test]
    fn render_date_flat_omits_missing_date_and_strips_duplicate_leading_date() {
        let mut facts = NameFacts {
            title: "[2026-03-14] Sample Clip".into(),
            provider: Some("local".into()),
            source_rel_path: Some("organized/sub/clip.mp4".into()),
            mime: Some("video/mp4".into()),
            ..NameFacts::default()
        };
        assert_eq!(
            render_date_flat(&facts, &[]).unwrap(),
            "lc.organized [2026-03-14] Sample Clip.mp4"
        );
        facts.publication = Some(test_time_fact(
            TimeValue::CivilDate {
                year: 2026,
                month: 3,
                day: 14,
            },
            TimePrecision::Day,
            ZoneOrigin::Unknown,
        ));
        assert_eq!(
            render_date_flat(&facts, &[]).unwrap(),
            "lc.organized [26-03-14] Sample Clip.mp4"
        );
        // Empty scope degrades to `{code}.` without `unknown_creator`
        facts.source_rel_path = None;
        facts.presentation = PresentationFacts::default();
        assert_eq!(
            render_date_flat(&facts, &[]).unwrap(),
            "lc. [26-03-14] Sample Clip.mp4"
        );
        // LocalDateTime preserves literal HH.MM
        facts.publication = Some(test_time_fact(
            TimeValue::LocalDateTime {
                components: LocalComponents {
                    year: 2026,
                    month: 3,
                    day: 14,
                    hour: 9,
                    minute: 5,
                    second: 0,
                    nanosecond: 0,
                },
            },
            TimePrecision::Minute,
            ZoneOrigin::Unknown,
        ));
        assert_eq!(
            render_date_flat(&facts, &[]).unwrap(),
            "lc. [26-03-14 09.05] Sample Clip.mp4"
        );
    }

    #[test]
    fn clean_nfc_components_preserve_human_punctuation_normalize_nfd_and_sanitize_unsafe() {
        // NFD Japanese dakuten + human punctuation must stay readable NFC without percent-encoding.
        let nfd_jp = format!("{} (2007).png", "か\u{3099}".repeat(30));
        let rendered_file = clean_file_component(&nfd_jp).unwrap();
        assert_eq!(rendered_file, format!("{} (2007).png", "が".repeat(30)));
        assert!(is_nfc(&rendered_file));
        assert!(!rendered_file.contains('%'));

        for (raw, expected) in [
            ("Artist / Group", "Artist Group"),
            ("foo/bar", "foo bar"),
            ("Stash /", "Stash"),
            ("Cafe\u{301} (2) 100%~…", "Café (2) 100%~…"),
            (".weft-publish-draft", "_weft-publish-draft"),
            (".", "untitled"),
            ("..", "untitled"),
            ("///", "untitled"),
            ("a\0b\nc", "a b c"),
        ] {
            let dir = clean_directory_component(raw).unwrap();
            assert_eq!(dir, expected, "dir for {raw:?}");
            assert!(is_nfc(&dir));
            assert!(dir.len() <= DATE_LEAF_BUDGET_BYTES);
        }

        // Long file names reserve the ASCII extension first within 245B NFC.
        let long_nfd_file = format!("{}.mp4", "e\u{301}".repeat(150));
        let rendered = clean_file_component(&long_nfd_file).unwrap();
        assert!(rendered.len() <= DATE_LEAF_BUDGET_BYTES);
        assert!(is_nfc(&rendered));
        assert!(rendered.ends_with("….mp4"));
        assert!(!rendered.contains('%'));
    }

    #[test]
    fn clean_components_fit_both_spellings_and_leave_short_names_intact() {
        let kana = "が".repeat(40);
        let exact = format!("{kana}A.mp4");
        assert_eq!(exact.nfd().collect::<String>().len(), 245);
        assert_eq!(clean_file_component(&exact).unwrap(), exact);
        assert_eq!(
            clean_file_component(&format!("{kana}AB.mp4")).unwrap(),
            format!("{}….mp4", "が".repeat(39))
        );
        for scalar in ["が", "ぱ", "각", "🎨", "é"] {
            let raw = scalar.repeat(100);
            let rendered = clean_directory_component(&raw.nfd().collect::<String>()).unwrap();
            assert!(is_nfc(&rendered));
            assert!(rendered.len() <= 245);
            assert!(rendered.nfd().collect::<String>().len() <= 245);
            let retained = rendered.strip_suffix('…').unwrap();
            assert!(raw.starts_with(retained));
            assert!(
                format!("{retained}{scalar}…")
                    .nfd()
                    .collect::<String>()
                    .len()
                    > 245
            );
        }

        let scope = "が".repeat(16);
        let mut facts = NameFacts {
            provider: Some("local".into()),
            creator: Some(scope.clone()),
            title: "旅".into(),
            mime: Some("video/mp4".into()),
            ..Default::default()
        };
        assert_eq!(
            render_date_flat(&facts, &[]).unwrap(),
            format!("lc.{scope} 旅.mp4")
        );
        facts.title = "ぱ".repeat(33);
        for name in [
            render_date_flat(&facts, &[]).unwrap(),
            render_date_work_folder(&facts, &[]).unwrap(),
        ] {
            assert!(name.starts_with(&format!("lc.{scope} ぱ")));
            assert!(name.contains('…'));
            assert!(name.nfd().collect::<String>().len() <= 245);
        }
    }

    #[test]
    fn clean_templates_count_decomposed_metadata_separators_and_titles() {
        let facts = NameFacts {
            creator: Some("が".repeat(20)),
            title: "ぎ".repeat(30),
            presentation: PresentationFacts {
                original_name: Some(format!("{}.WEBM", "ぎ".repeat(30))),
                ..Default::default()
            },
            ..Default::default()
        };
        let directory = NameTemplate {
            tokens: vec![NameToken::Creator, NameToken::Title],
            separator: "ぱ".into(),
        };
        let file = NameTemplate {
            tokens: vec![NameToken::Creator, NameToken::OriginalName],
            separator: "ぱ".into(),
        };
        let folder = render_clean_directory_template(&directory, &facts, &[]).unwrap();
        let leaf = render_clean_file_template(&file, &facts, &[]).unwrap();
        for name in [&folder, &leaf] {
            assert!(name.starts_with('が') && name.contains("ぱぎ"));
            assert!(name.nfd().collect::<String>().len() <= 245);
        }
        assert!(folder.ends_with('…'));
        assert!(leaf.ends_with("….WEBM"));
    }

    #[test]
    fn placeholder_bin_resolves_to_mime_extension_in_date_and_similar_media_names() {
        let spec = ProviderViewSpec {
            id: "alpha".into(),
            label: "Alpha".into(),
            short_code: Some("al".into()),
            layout: super::super::NativeViewLayout::ChannelDateFlat,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_source_label: None,
            date_creator_split_at: None,
        };
        let pub_time = test_time_fact(
            TimeValue::CivilDate {
                year: 2026,
                month: 3,
                day: 14,
            },
            TimePrecision::Day,
            ZoneOrigin::Unknown,
        );

        // `title == "3761.bin"` + `original_name == "3761.bin"` + `video/mp4` -> `3761.mp4` (never `3761.bin.mp4`).
        let mut facts = NameFacts {
            title: "3761.bin".into(),
            provider: Some("alpha".into()),
            publication: Some(pub_time.clone()),
            presentation: PresentationFacts {
                collection: Some("Clips".into()),
                original_name: Some("3761.bin".into()),
                ..Default::default()
            },
            role: Some(crate::library::catalog::facts::MediaRole::Primary),
            mime: Some("video/mp4".into()),
            ..NameFacts::default()
        };
        assert_eq!(
            render_date_flat(&facts, std::slice::from_ref(&spec)).unwrap(),
            "al.Clips [26-03-14] 3761.mp4"
        );
        assert_eq!(
            facts.presentation.original_name.as_deref(),
            Some("3761.bin")
        );

        // Descriptive title with `.bin` original_name resolves to `.mp4`.
        facts.title = "Sample Clip".into();
        assert_eq!(
            render_date_flat(&facts, std::slice::from_ref(&spec)).unwrap(),
            "al.Clips [26-03-14] Sample Clip.mp4"
        );

        // Empty title falls back to original_name stem + resolved `.mp4`.
        facts.title.clear();
        assert_eq!(
            render_date_flat(&facts, std::slice::from_ref(&spec)).unwrap(),
            "al.Clips [26-03-14] 3761.mp4"
        );

        // Real binary files (`application/octet-stream` or missing MIME) remain `.bin`.
        facts.title = "3761.bin".into();
        for binary_mime in [Some("application/octet-stream"), None] {
            facts.mime = binary_mime.map(str::to_owned);
            assert_eq!(
                render_date_flat(&facts, std::slice::from_ref(&spec)).unwrap(),
                "al.Clips [26-03-14] 3761.bin"
            );
        }

        // `render_similar_media_name` strips `.bin` from title and resolves to `.mp4`.
        let sim_video = SimilarMediaNameInputs {
            cluster_key: "G00001",
            rank: 1,
            clarity_score: 8500,
            clarity_grade: "A",
            effective_resolution: 1080,
            file_size: 12 * 1024 * 1024,
            media_kind: "video",
            match_note: None,
            title: "3761.bin",
            original_name: Some("3761.bin"),
            mime: Some("video/mp4"),
            role: Some(crate::library::catalog::facts::MediaRole::Primary),
        };
        assert_eq!(
            render_similar_media_name(&sim_video).unwrap(),
            "G00001 #01 [A 1080p Q85 12MB] 3761.mp4"
        );

        let sim_no_orig = SimilarMediaNameInputs {
            original_name: None,
            ..sim_video.clone()
        };
        assert_eq!(
            render_similar_media_name(&sim_no_orig).unwrap(),
            "G00001 #01 [A 1080p Q85 12MB] 3761.mp4"
        );

        let sim_binary = SimilarMediaNameInputs {
            mime: Some("application/octet-stream"),
            ..sim_video
        };
        assert_eq!(
            render_similar_media_name(&sim_binary).unwrap(),
            "G00001 #01 [A 1080p Q85 12MB] 3761.bin"
        );
    }
}
