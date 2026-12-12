//! ComicRack v2.0 `ComicInfo.xml` sidecar parser.
//!
//! Enforces 1 MiB cap, BOM-aware DTD/ENTITY rejection, all 8 ComicRack creator
//! roles, strict BCP-47 `LanguageISO` validation, and ISBN-10/ISBN-13/GTIN
//! check-digit verification.

use super::{
    MAX_COMIC_INFO_BYTES, ParsedSidecarAuthor, ParsedSidecarMetadata, SidecarCollectionBudget,
    SidecarFormat, apply_summary_and_body, parse_namespaced_tag,
    xml::{DoctypePolicy, parse_xml_document},
};
use crate::library::catalog::facts;
use chrono::{NaiveDate, TimeZone, Utc};
use serde_json::Value;
use weft_core::ConnectError;

/// All 8 standard ComicRack v2.0 creator roles mapped to `(xml_element, role_slug)`.
const COMIC_RACK_ROLES: [(&str, &str); 8] = [
    ("Writer", "writer"),
    ("Penciller", "penciller"),
    ("Inker", "inker"),
    ("Colorist", "colorist"),
    ("Letterer", "letterer"),
    ("CoverArtist", "cover_artist"),
    ("Editor", "editor"),
    ("Translator", "translator"),
];

/// Parse a ComicRack v2.0 `ComicInfo.xml` document from raw bytes.
pub fn parse_comic_info(bytes: &[u8]) -> Result<ParsedSidecarMetadata, ConnectError> {
    let root = parse_xml_document(
        bytes,
        MAX_COMIC_INFO_BYTES,
        DoctypePolicy::ForbidAll,
        "ComicInfo.xml",
    )?;
    if !root.name.eq_ignore_ascii_case("ComicInfo") {
        return Err(ConnectError::invalid_argument(
            "ComicInfo.xml root element must be <ComicInfo>",
        ));
    }

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::ComicInfo),
        ..ParsedSidecarMetadata::default()
    };
    let mut budget = SidecarCollectionBudget::default();

    let series = root.first_child_text("Series").map(str::to_owned);
    let series_group = root.first_child_text("SeriesGroup").map(str::to_owned);
    let story_arc = root.first_child_text("StoryArc").map(str::to_owned);
    let number = root.first_child_text("Number").map(str::to_owned);
    let volume = root.first_child_text("Volume").map(str::to_owned);

    out.title = root
        .first_child_text("Title")
        .map(str::to_owned)
        .or_else(|| {
            series.as_ref().map(|s| match &number {
                Some(num) => format!("{s} #{num}"),
                None => s.clone(),
            })
        });
    if let Some(alt) = root.first_child_text("LocalizedSeries") {
        budget.push_alias(&mut out, alt.to_owned())?;
    }
    out.collection = series.clone().or_else(|| series_group.clone());

    if let Some(val) = series {
        out.ext.insert("series".into(), Value::String(val));
    }
    if let Some(val) = series_group {
        out.ext.insert("series_group".into(), Value::String(val));
    }
    if let Some(val) = story_arc {
        out.ext.insert("story_arc".into(), Value::String(val));
    }
    if let Some(val) = number {
        out.ext.insert("number".into(), Value::String(val));
    }
    if let Some(val) = volume {
        out.ext.insert("volume".into(), Value::String(val));
    }

    let summary = root.first_child_text("Summary").map(str::to_owned);
    let notes = root.first_child_text("Notes").map(str::to_owned);
    apply_summary_and_body(&mut out, summary, notes);

    // Date fields (`Year`, `Month`, `Day`).
    let year = parse_opt_i32(root.first_child_text("Year"), "ComicInfo Year")?;
    let month = parse_opt_u32(root.first_child_text("Month"), "ComicInfo Month")?;
    let day = parse_opt_u32(root.first_child_text("Day"), "ComicInfo Day")?;
    if let Some(y) = year {
        if !(1800..=9999).contains(&y) {
            return Err(ConnectError::invalid_argument("invalid ComicInfo Year"));
        }
        let m = month.unwrap_or(1);
        let d = day.unwrap_or(1);
        let date = NaiveDate::from_ymd_opt(y, m, d).ok_or_else(|| {
            ConnectError::invalid_argument("invalid ComicInfo Year/Month/Day date")
        })?;
        let dt = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).expect("valid midnight"));
        out.published_ms = Some(dt.timestamp_millis());
        out.published_at = Some(match (month, day) {
            (Some(m), Some(d)) => format!("{y:04}-{m:02}-{d:02}"),
            (Some(m), None) => format!("{y:04}-{m:02}"),
            _ => format!("{y:04}"),
        });
    } else if month.is_some() || day.is_some() {
        return Err(ConnectError::invalid_argument(
            "ComicInfo Month/Day requires Year",
        ));
    }

    // All 8 ComicRack roles.
    for (tag_name, role) in COMIC_RACK_ROLES {
        if let Some(raw) = root.first_child_text(tag_name) {
            for person in raw.split(',') {
                let name = person.trim();
                if !name.is_empty() {
                    budget.push_author(
                        &mut out,
                        ParsedSidecarAuthor {
                            name: name.to_owned(),
                            role: role.into(),
                            external_id: None,
                            source_url: None,
                            aliases: Vec::new(),
                        },
                    )?;
                }
            }
        }
    }

    // Tags: Genre, Tags, Characters, Teams, Locations.
    for (tag_name, namespace) in [
        ("Genre", Some("genre")),
        ("Tags", None),
        ("Characters", Some("character")),
        ("Teams", Some("team")),
        ("Locations", Some("location")),
    ] {
        if let Some(raw) = root.first_child_text(tag_name) {
            for piece in raw.split(',') {
                if let Some(parsed) = parse_namespaced_tag(piece, namespace) {
                    budget.push_tag(&mut out, parsed)?;
                }
            }
        }
    }

    // `<Web>`: one or more whitespace-separated public URLs.
    if let Some(raw_web) = root.first_child_text("Web") {
        let mut urls = Vec::new();
        for token in raw_web.split_whitespace() {
            facts::validate_public_url(token, "ComicInfo Web")?;
            if !urls.iter().any(|u| u == token) {
                urls.push(token.to_owned());
            }
        }
        if let Some(first) = urls.first() {
            out.source_url = Some(first.clone());
        }
        if urls.len() > 1 {
            out.ext.insert(
                "web_urls".into(),
                Value::Array(urls.into_iter().map(Value::String).collect()),
            );
        }
    }

    // Strict BCP-47 `LanguageISO` validation.
    if let Some(lang) = root.first_child_text("LanguageISO") {
        validate_bcp47(lang)?;
        out.ext
            .insert("language_iso".into(), Value::String(lang.to_owned()));
    }

    // Strict ISBN / GTIN validation (ComicInfo v2.0 `<GTIN>` and optional `<ISBN>`).
    for (tag_name, ext_key) in [("GTIN", "gtin"), ("ISBN", "isbn")] {
        if let Some(raw) = root.first_child_text(tag_name) {
            let normalized = validate_isbn_or_gtin(raw, tag_name)?;
            out.ext.insert(ext_key.into(), Value::String(normalized));
        }
    }

    // Additional structured ComicInfo v2.0 fields into `ext`.
    if let Some(raw_pages) = root.first_child_text("PageCount") {
        let count: i64 = raw_pages
            .parse()
            .map_err(|_| ConnectError::invalid_argument("invalid ComicInfo PageCount"))?;
        if count < 0 {
            return Err(ConnectError::invalid_argument(
                "ComicInfo PageCount must be non-negative",
            ));
        }
        out.ext.insert("page_count".into(), Value::from(count));
    }
    if let Some(manga) = root.first_child_text("Manga") {
        let normalized = match manga {
            "Unknown" | "unknown" => "unknown",
            "No" | "no" => "no",
            "Yes" | "yes" => "yes",
            "YesAndRightToLeft" | "yes_and_right_to_left" => "yes_and_right_to_left",
            _ => {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid ComicInfo Manga value '{manga}'"
                )));
            }
        };
        out.ext
            .insert("manga".into(), Value::String(normalized.into()));
    }
    for (tag_name, ext_key) in [
        ("AgeRating", "age_rating"),
        ("Publisher", "publisher"),
        ("Imprint", "imprint"),
        ("Format", "format"),
        ("BlackAndWhite", "black_and_white"),
        ("ScanInformation", "scan_information"),
    ] {
        if let Some(val) = root.first_child_text(tag_name) {
            out.ext
                .insert(ext_key.into(), Value::String(val.to_owned()));
        }
    }

    out.validate_and_finalize()?;
    Ok(out)
}

fn parse_opt_i32(raw: Option<&str>, label: &str) -> Result<Option<i32>, ConnectError> {
    raw.map(|s| {
        s.parse::<i32>()
            .map_err(|_| ConnectError::invalid_argument(format!("invalid {label}")))
    })
    .transpose()
}

fn parse_opt_u32(raw: Option<&str>, label: &str) -> Result<Option<u32>, ConnectError> {
    raw.map(|s| {
        s.parse::<u32>()
            .map_err(|_| ConnectError::invalid_argument(format!("invalid {label}")))
    })
    .transpose()
}

/// Strict BCP-47 language tag syntax check:
/// `primary(2-3 alpha) [ "-" script(4 alpha) ] [ "-" region(2 alpha | 3 digit) ]
///  *( "-" variant(5-8 alnum | digit+3 alnum) ) *( "-" singleton *( "-" 2-8 alnum ) )`
pub(crate) fn validate_bcp47(tag: &str) -> Result<(), ConnectError> {
    if tag.is_empty() || tag.len() > 64 || tag != tag.trim() {
        return Err(ConnectError::invalid_argument("invalid BCP-47 LanguageISO"));
    }
    let parts: Vec<&str> = tag.split('-').collect();
    let Some((&primary, rest)) = parts.split_first() else {
        return Err(ConnectError::invalid_argument("invalid BCP-47 LanguageISO"));
    };
    if !(2..=3).contains(&primary.len()) || !primary.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(ConnectError::invalid_argument(format!(
            "invalid BCP-47 primary language subtag '{primary}'"
        )));
    }
    let mut idx = 0;
    // Optional script subtag (4 ASCII letters, e.g. Hans, Hant, Latn).
    if let Some(&sub) = rest.get(idx)
        && sub.len() == 4
        && sub.bytes().all(|b| b.is_ascii_alphabetic())
    {
        idx += 1;
    }
    // Optional region subtag (2 ASCII letters or 3 ASCII digits, e.g. US, JP, 419).
    if let Some(&sub) = rest.get(idx)
        && ((sub.len() == 2 && sub.bytes().all(|b| b.is_ascii_alphabetic()))
            || (sub.len() == 3 && sub.bytes().all(|b| b.is_ascii_digit())))
    {
        idx += 1;
    }
    // Optional variants and extension/private-use subtags.
    let mut in_extension = false;
    let mut expecting_ext_subtag = false;
    while let Some(&sub) = rest.get(idx) {
        if sub.is_empty() || !sub.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(ConnectError::invalid_argument(format!(
                "invalid BCP-47 subtag '{sub}'"
            )));
        }
        if sub.len() == 1 {
            if expecting_ext_subtag {
                return Err(ConnectError::invalid_argument(
                    "empty BCP-47 extension singleton",
                ));
            }
            in_extension = true;
            expecting_ext_subtag = true;
        } else if in_extension {
            if !(2..=8).contains(&sub.len()) {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid BCP-47 extension subtag '{sub}'"
                )));
            }
            expecting_ext_subtag = false;
        } else {
            let valid_variant = (5..=8).contains(&sub.len())
                || (sub.len() == 4 && sub.as_bytes()[0].is_ascii_digit());
            if !valid_variant {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid BCP-47 variant subtag '{sub}'"
                )));
            }
        }
        idx += 1;
    }
    if expecting_ext_subtag {
        return Err(ConnectError::invalid_argument(
            "dangling BCP-47 extension singleton",
        ));
    }
    Ok(())
}

/// Validate ISBN-10, ISBN-13, or GTIN-8/12/13/14 check digits (after stripping `-` and spaces).
pub(crate) fn validate_isbn_or_gtin(raw: &str, field: &str) -> Result<String, ConnectError> {
    let stripped: String = raw
        .chars()
        .filter(|ch| !matches!(ch, '-' | ' '))
        .map(|ch| ch.to_ascii_uppercase())
        .collect();
    match stripped.len() {
        10 => {
            let bytes = stripped.as_bytes();
            let mut sum: u32 = 0;
            for (idx, &b) in bytes.iter().enumerate() {
                let digit = if idx == 9 && b == b'X' {
                    10
                } else if b.is_ascii_digit() {
                    u32::from(b - b'0')
                } else {
                    return Err(ConnectError::invalid_argument(format!(
                        "invalid {field} character"
                    )));
                };
                sum += digit * (10 - idx as u32);
            }
            if !sum.is_multiple_of(11) {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid {field} ISBN-10 checksum"
                )));
            }
            Ok(stripped)
        }
        8 | 12 | 13 | 14 => {
            if !stripped.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid {field} digits"
                )));
            }
            let digits: Vec<u32> = stripped.bytes().map(|b| u32::from(b - b'0')).collect();
            let payload_len = digits.len() - 1;
            let mut sum = 0u32;
            for (idx, &d) in digits[..payload_len].iter().enumerate() {
                // GS1 / ISBN-13 weighting from right to left of payload: 3, 1, 3, 1, ...
                let pos_from_right = payload_len - 1 - idx;
                let weight = if pos_from_right.is_multiple_of(2) {
                    3
                } else {
                    1
                };
                sum += d * weight;
            }
            let expected_check = (10 - (sum % 10)) % 10;
            if digits[payload_len] != expected_check {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid {field} GTIN/ISBN checksum"
                )));
            }
            Ok(stripped)
        }
        _ => Err(ConnectError::invalid_argument(format!(
            "invalid {field} length (expected ISBN-10 or GTIN-8/12/13/14)"
        ))),
    }
}
