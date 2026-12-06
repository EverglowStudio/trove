//! Pure normalization: no clock, host timezone, provider, database or file access.
use super::facts::*;
use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Timelike};
use weft_core::ConnectError;

/// Exact normalized parent directory path of one source-relative path.
/// Returns an empty string for root-level files without a '/' separator.
pub fn source_parent_dir(path: &str) -> String {
    match path.rsplit_once('/') {
        Some((directories, _)) => directories.to_owned(),
        None => String::new(),
    }
}

/// Indexed raw directory components of one Source path, excluding its final
/// file component. Keep first occurrences of byte-identical strings only; do
/// not normalize, trim, expand prefixes or infer a path from a display name.
pub fn source_directory_components(path: &str) -> Vec<String> {
    let Some((directories, _)) = path.rsplit_once('/') else {
        return Vec::new();
    };
    let mut seen = std::collections::BTreeSet::new();
    directories
        .split('/')
        .filter(|component| seen.insert(*component))
        .map(str::to_owned)
        .collect()
}

/// Proleptic Gregorian calendar days relative to 1970-01-01; this is not a UTC
/// timestamp. Chrono's full NaiveDate domain fits i32 CE days. Widen before the
/// epoch subtraction so the result cannot overflow at either supported boundary.
pub fn civil_day(year: i32, month: u32, day: u32) -> Option<i64> {
    NaiveDate::from_ymd_opt(year, month, day)
        .map(|date| i64::from(date.num_days_from_ce()) - 719_163)
}

fn components(value: NaiveDateTime) -> LocalComponents {
    LocalComponents {
        year: value.year(),
        month: value.month(),
        day: value.day(),
        hour: value.hour(),
        minute: value.minute(),
        second: value.second(),
        nanosecond: value.nanosecond(),
    }
}

fn precision(value: &str) -> TimePrecision {
    if let Some((_, fraction)) = value.split_once('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        return TimePrecision::Fraction {
            digits: digits.min(u8::MAX as usize) as u8,
        };
    }
    if value.get(16..17) == Some(":") {
        TimePrecision::Second
    } else {
        TimePrecision::Minute
    }
}

pub fn normalize_time(
    field: TimeField,
    raw: Option<TimeInput>,
    source_record: FactOrigin,
    explicit_source_zone: Option<&SourceOffset>,
) -> TimeFact {
    let mut fact = TimeFact {
        field,
        raw,
        source_record,
        import_event_id: None,
        precision: TimePrecision::Unknown,
        zone_origin: ZoneOrigin::Unknown,
        value: TimeValue::Unknown {
            reason: UnknownTime::Missing,
        },
    };
    let Some(raw) = &fact.raw else {
        return fact;
    };
    match raw {
        TimeInput::EpochMilliseconds(ms) => {
            fact.precision = TimePrecision::Fraction { digits: 3 };
            fact.zone_origin = ZoneOrigin::Epoch;
            fact.value = TimeValue::Instant { utc_ms: *ms };
            return fact;
        }
        TimeInput::EpochNanoseconds(ns) => {
            fact.precision = TimePrecision::Fraction { digits: 9 };
            fact.zone_origin = ZoneOrigin::Epoch;
            fact.value = TimeValue::Instant {
                utc_ms: ns.div_euclid(1_000_000),
            };
            return fact;
        }
        TimeInput::Text(_) => {}
    }
    let TimeInput::Text(raw) = raw else {
        unreachable!()
    };
    let text = raw.trim();
    fact.value = TimeValue::Unknown {
        reason: UnknownTime::Invalid,
    };
    // Parsing a date never invents midnight, even when a source offset is known.
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        if let Some(zone) = explicit_source_zone {
            fact.zone_origin = ZoneOrigin::SourceOffset {
                seconds: zone.seconds,
                basis: zone.basis.clone(),
            };
        }
        fact.precision = TimePrecision::Day;
        fact.value = TimeValue::CivilDate {
            year: date.year(),
            month: date.month(),
            day: date.day(),
        };
        return fact;
    }
    let parsed_precision = precision(text);
    // Chrono supports nanoseconds. Keep greater precision raw and unresolved.
    if matches!(
        parsed_precision,
        TimePrecision::Fraction {
            digits: 0 | 10..=u8::MAX
        }
    ) {
        return fact;
    }
    // RFC 3339 -00:00 explicitly means an unknown offset, unlike +00:00.
    let unknown_offset = text.ends_with("-00:00");
    if !unknown_offset && let Ok(datetime) = DateTime::parse_from_rfc3339(text) {
        fact.precision = parsed_precision;
        fact.zone_origin = ZoneOrigin::ExplicitOffset {
            seconds: datetime.offset().local_minus_utc(),
        };
        fact.value = if datetime.nanosecond() >= 1_000_000_000 {
            TimeValue::Unknown {
                reason: UnknownTime::UnsupportedLeapSecond,
            }
        } else {
            TimeValue::Instant {
                utc_ms: datetime.timestamp_millis(),
            }
        };
        return fact;
    }
    let local_text = if unknown_offset {
        &text[..text.len() - 6]
    } else {
        text
    };
    let local = [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ]
    .into_iter()
    .find_map(|format| NaiveDateTime::parse_from_str(local_text, format).ok());
    let Some(local) = local else {
        return fact;
    };
    fact.precision = parsed_precision;
    if local.nanosecond() >= 1_000_000_000 {
        fact.value = TimeValue::Unknown {
            reason: UnknownTime::UnsupportedLeapSecond,
        };
        return fact;
    }
    fact.value = TimeValue::LocalDateTime {
        components: components(local),
    };
    if let Some(zone) = explicit_source_zone {
        fact.zone_origin = ZoneOrigin::SourceOffset {
            seconds: zone.seconds,
            basis: zone.basis.clone(),
        };
        fact.value = match FixedOffset::east_opt(zone.seconds)
            .filter(|_| !zone.basis.trim().is_empty() && !zone.basis.contains('\0'))
            .and_then(|zone| zone.from_local_datetime(&local).single())
        {
            Some(instant) => TimeValue::Instant {
                utc_ms: instant.timestamp_millis(),
            },
            None => TimeValue::Unknown {
                reason: UnknownTime::InvalidSourceOffset,
            },
        };
    }
    fact
}

pub fn normalize_tag_assertion(
    resolved_concept: String,
    resolved_scope: Option<String>,
    resolved_provider_tag: Option<String>,
    provenance: SourceFacts,
) -> Result<TagAssertionFacts, ConnectError> {
    let tag = TagAssertionFacts {
        concept_ref: resolved_concept,
        scope_ref: resolved_scope,
        provider_tag_ref: resolved_provider_tag,
        source: provenance,
    };
    fact_properties(&Facts {
        tag: Some(tag.clone()),
        ..Facts::default()
    })?;
    Ok(tag)
}

/// Explicit mappings alone authorize alias expansion. Display names and provider
/// spellings do not participate; callers must still filter the assertion itself.
pub fn mapping_confirmed(status: Option<&str>) -> bool {
    matches!(status, Some("confirmed" | "verified"))
}

pub fn normalize_role(raw: Option<&str>) -> MediaRole {
    match raw {
        Some("content" | "original" | "main" | "primary") => MediaRole::Primary,
        Some("attachment") => MediaRole::Attachment,
        Some("ugoira") => MediaRole::Ugoira,
        Some("subtitle") => MediaRole::Subtitle,
        Some("cover") => MediaRole::Cover,
        Some("thumbnail") => MediaRole::Thumbnail,
        Some("preview") => MediaRole::Preview,
        Some("metadata") => MediaRole::Metadata,
        Some("appledouble") => MediaRole::Appledouble,
        Some("sidecar") => MediaRole::Sidecar,
        _ => MediaRole::Unknown,
    }
}

/// MIME observations must come from the actual variant or artifact, never Blob's
/// generic storage MIME. Invalid MIME stays in the raw observation only.
pub fn normalize_mime(raw: &str) -> Option<String> {
    let essence = raw.split(';').next()?.trim().to_ascii_lowercase();
    let (top, sub) = essence.split_once('/')?;
    let token = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$&^_.+-".contains(&b))
    };
    (essence.len() <= 255 && token(top) && token(sub)).then_some(essence)
}

pub fn normalize_kind(raw: Option<&str>, mime: Option<&str>) -> MediaKind {
    match raw {
        Some("video") => MediaKind::Video,
        Some("image") => MediaKind::Image,
        Some("image_set" | "gallery") => MediaKind::ImageSet,
        Some("audio") => MediaKind::Audio,
        Some("archive") => MediaKind::Archive,
        Some("document") => MediaKind::Document,
        Some("file") => MediaKind::File,
        _ => match mime {
            Some(value) if value.starts_with("video/") => MediaKind::Video,
            Some(value) if value.starts_with("image/") => MediaKind::Image,
            Some(value) if value.starts_with("audio/") => MediaKind::Audio,
            Some(
                "application/zip" | "application/x-7z-compressed" | "application/x-rar-compressed",
            ) => MediaKind::Archive,
            Some("application/pdf") => MediaKind::Document,
            Some(value) if value.starts_with("text/") => MediaKind::Document,
            _ => MediaKind::Unknown,
        },
    }
}

/// Caller resolves the bounded Work/Artifact/variant chain before this pure call.
/// Observation order is variant first, then artifact. Binding identity is retained
/// independently of both display unit and file bytes.
pub fn normalize_representation(
    work_ref: String,
    artifact_ref: String,
    variant_ref: Option<String>,
    binding_key: String,
    source_facts: SourceFacts,
    mut presentation: PresentationFacts,
    ordinal: Option<i64>,
) -> Result<Facts, ConnectError> {
    super::facts::canonical_ref(&work_ref)?;
    super::facts::canonical_ref(&artifact_ref)?;
    if let Some(variant) = &variant_ref {
        super::facts::canonical_ref(variant)?;
    }
    super::nonempty(&binding_key, 8192, "binding key")?;
    let mime = presentation
        .mime_observations
        .iter()
        .find_map(|value| normalize_mime(&value.raw));
    let media = MediaFacts {
        kind: normalize_kind(presentation.raw_kind.as_deref(), mime.as_deref()),
        mime,
        role: normalize_role(presentation.raw_role.as_deref()),
        display_unit_ref: Some(work_ref.clone()),
        page_ordinal: ordinal,
    };
    presentation.work_ref = Some(work_ref);
    presentation.artifact_ref = Some(artifact_ref);
    presentation.variant_ref = variant_ref;
    presentation.binding_key = Some(binding_key);
    let facts = Facts {
        source: Some(source_facts),
        media: Some(media),
        presentation: Some(presentation),
        ..Facts::default()
    };
    fact_properties(&facts)?;
    Ok(facts)
}

/// An explicit real import event, supplied by the ingest owner. Migration,
/// rebuild and retry are not new events and must retain their original payload.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportEvent {
    pub id: String,
    pub at: TimeFact,
}

/// Summarize a source's complete, explicit import event set. No legacy timestamp
/// is implicitly promoted to this API. Duplicate identical events are idempotent;
/// conflicting event payloads and mixed sources are rejected.
pub fn normalize_import_events(
    source: &SourceFacts,
    events: &[ImportEvent],
) -> Result<Vec<TimeFact>, ConnectError> {
    let mut seen = std::collections::BTreeMap::new();
    let mut instants = Vec::new();
    for event in events {
        super::nonempty(&event.id, 1024, "import event ID")?;
        if event.at.source_record.source_key != source.key
            || !matches!(
                event.at.field,
                TimeField::FirstImport | TimeField::LatestImport
            )
        {
            return Err(ConnectError::invalid_argument("unrelated import event"));
        }
        if seen
            .insert(&event.id, &event.at)
            .is_some_and(|previous| previous != &event.at)
        {
            return Err(ConnectError::invalid_argument("changed import event"));
        }
        let TimeValue::Instant { utc_ms } = event.at.value else {
            // An incomplete timestamp prevents claiming an exact first/latest.
            return Err(ConnectError::invalid_argument(
                "import event needs a known instant",
            ));
        };
        instants.push((utc_ms, &event.id, &event.at));
    }
    instants.sort_by_key(|(at, id, _)| (*at, *id));
    let (Some(first), Some(latest)) = (instants.first(), instants.last()) else {
        return Ok(Vec::new());
    };
    let mut first_fact = first.2.clone();
    first_fact.field = TimeField::FirstImport;
    first_fact.import_event_id = Some(first.1.clone());
    let mut latest_fact = latest.2.clone();
    latest_fact.field = TimeField::LatestImport;
    latest_fact.import_event_id = Some(latest.1.clone());
    Ok(vec![first_fact, latest_fact])
}
