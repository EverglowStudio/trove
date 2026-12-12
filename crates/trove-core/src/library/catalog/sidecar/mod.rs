//! Pure, WASM-safe sidecar and macOS extended-attribute metadata parsers.
//!
//! All parsers accept byte slices only (zero filesystem or network I/O), enforce
//! strict size/nesting/DTD caps, and pass every emitted string, URL, relative path,
//! and `trove:ext` payload through `facts::validate_public_*` privacy gates.

mod comic_info;
mod gallery_txt;
mod generic_json;
mod info_json;
mod nfo;
mod xattr;
mod xml;

pub use comic_info::parse_comic_info;
pub use gallery_txt::parse_gallery_info_txt;
pub use generic_json::{SidecarFieldMap, parse_generic_json, parse_generic_json_with_map};
pub use info_json::parse_downloader_info_json;
pub use nfo::parse_nfo;
pub use xattr::{
    QuarantineClue, WhereFromsClues, parse_quarantine, parse_where_froms, parse_xattr_clues,
};

use super::{facts, identity::LocalPromotionEvidence, nonempty};
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use weft_core::{
    ConnectError,
    items::{MAX_ITEM_BODY_BYTES, MAX_ITEM_TITLE_BYTES},
};

/// Hard size cap for `.nfo` (Kodi/Jellyfin XML): 1 MiB.
pub const MAX_NFO_BYTES: usize = 1024 * 1024;
/// Hard size cap for `ComicInfo.xml`: 1 MiB.
pub const MAX_COMIC_INFO_BYTES: usize = 1024 * 1024;
/// Hard size cap for gallery `info.txt`: 256 KiB.
pub const MAX_GALLERY_TXT_BYTES: usize = 256 * 1024;
/// Hard size cap for downloader `.info.json`: 2 MiB.
pub const MAX_INFO_JSON_BYTES: usize = 2 * 1024 * 1024;
/// Hard size cap for generic JSON sidecars (`trove.sidecar.v1` / field-mapped): 1 MiB.
pub const MAX_GENERIC_JSON_BYTES: usize = 1024 * 1024;
/// Hard size cap for macOS extended-attribute byte payloads: 64 KiB.
pub const MAX_XATTR_BYTES: usize = 64 * 1024;
/// Hard JSON nesting depth limit for generic sidecars.
pub const MAX_SIDECAR_JSON_DEPTH: usize = 16;
/// Hard cap on distinct/collected tags per sidecar parse (prevents namespace × tag expansion DoS).
pub const MAX_SIDECAR_TAGS: usize = 1_024;
/// Hard cap on authors per sidecar parse.
pub const MAX_SIDECAR_AUTHORS: usize = 256;
/// Hard cap on aliases per sidecar parse.
pub const MAX_SIDECAR_ALIASES: usize = 128;
/// Hard cap on tag namespace length (validated ONCE before per-tag expansion).
pub const MAX_SIDECAR_TAG_NAMESPACE_BYTES: usize = 256;
/// Cumulative byte budget across collected tags, authors, aliases, and mapped ext payloads.
pub const MAX_SIDECAR_COLLECTED_BYTES: usize = 256 * 1024;

/// Fail-closed cumulative output budget enforced while collecting sidecar tags,
/// authors, aliases, and mapped `ext` entries so pathological inputs (e.g. a
/// huge shared namespace expanded across thousands of short tags) abort
/// immediately without unbounded memory allocation.
#[derive(Clone, Debug, Default)]
pub(crate) struct SidecarCollectionBudget {
    collected_bytes: usize,
    ext_estimated_bytes: usize,
}

impl SidecarCollectionBudget {
    pub(crate) fn charge_bytes(&mut self, bytes: usize, label: &str) -> Result<(), ConnectError> {
        let next = self.collected_bytes.checked_add(bytes).ok_or_else(|| {
            ConnectError::invalid_argument(format!("{label} exceeds collected byte budget"))
        })?;
        if next > MAX_SIDECAR_COLLECTED_BYTES {
            return Err(ConnectError::invalid_argument(format!(
                "{label} exceeds maximum collected metadata budget of {MAX_SIDECAR_COLLECTED_BYTES} bytes"
            )));
        }
        self.collected_bytes = next;
        Ok(())
    }

    pub(crate) fn push_alias(
        &mut self,
        out: &mut ParsedSidecarMetadata,
        alias: String,
    ) -> Result<(), ConnectError> {
        let trimmed = alias.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        if out.aliases.len() >= MAX_SIDECAR_ALIASES {
            return Err(ConnectError::invalid_argument(format!(
                "sidecar aliases exceed maximum of {MAX_SIDECAR_ALIASES} entries"
            )));
        }
        nonempty(trimmed, MAX_ITEM_TITLE_BYTES, "sidecar alias")?;
        self.charge_bytes(trimmed.len(), "sidecar aliases")?;
        out.aliases.push(trimmed.to_owned());
        Ok(())
    }

    pub(crate) fn push_author(
        &mut self,
        out: &mut ParsedSidecarMetadata,
        author: ParsedSidecarAuthor,
    ) -> Result<(), ConnectError> {
        let name = author.name.trim();
        if name.is_empty() {
            return Ok(());
        }
        if out.authors.len() >= MAX_SIDECAR_AUTHORS {
            return Err(ConnectError::invalid_argument(format!(
                "sidecar authors exceed maximum of {MAX_SIDECAR_AUTHORS} entries"
            )));
        }
        nonempty(name, MAX_ITEM_TITLE_BYTES, "sidecar author name")?;
        let approx = name.len()
            + author.role.len()
            + author.external_id.as_deref().map_or(0, str::len)
            + author.source_url.as_deref().map_or(0, str::len)
            + author.aliases.iter().map(String::len).sum::<usize>();
        self.charge_bytes(approx, "sidecar authors")?;
        out.authors.push(author);
        Ok(())
    }

    pub(crate) fn push_tag(
        &mut self,
        out: &mut ParsedSidecarMetadata,
        tag: ParsedSidecarTag,
    ) -> Result<(), ConnectError> {
        let name = tag.name.trim();
        if name.is_empty() {
            return Ok(());
        }
        if out.tags.len() >= MAX_SIDECAR_TAGS {
            return Err(ConnectError::invalid_argument(format!(
                "sidecar tags exceed maximum of {MAX_SIDECAR_TAGS} entries"
            )));
        }
        nonempty(name, MAX_ITEM_TITLE_BYTES, "sidecar tag name")?;
        if let Some(ns) = tag.namespace.as_deref()
            && ns.len() > MAX_SIDECAR_TAG_NAMESPACE_BYTES
        {
            return Err(ConnectError::invalid_argument(format!(
                "sidecar tag namespace exceeds maximum of {MAX_SIDECAR_TAG_NAMESPACE_BYTES} bytes"
            )));
        }
        let approx = name.len() + tag.namespace.as_deref().map_or(0, str::len);
        self.charge_bytes(approx, "sidecar tags")?;
        out.tags.push(tag);
        Ok(())
    }

    pub(crate) fn insert_ext(
        &mut self,
        out: &mut ParsedSidecarMetadata,
        key: String,
        value: Value,
    ) -> Result<(), ConnectError> {
        let est = key.len() + estimate_json_value_bytes(&value, facts::MAX_EXT_BYTES + 1);
        let next_ext = self.ext_estimated_bytes.saturating_add(est);
        // Allow small serialization overhead headroom before exact `validate_ext`,
        // while failing closed immediately on huge mapped JSON subtrees.
        if next_ext > facts::MAX_EXT_BYTES * 2 {
            return Err(ConnectError::invalid_argument(
                "sidecar trove:ext exceeds 4 KiB limit",
            ));
        }
        self.charge_bytes(est, "sidecar ext")?;
        self.ext_estimated_bytes = next_ext;
        out.ext.insert(key, value);
        Ok(())
    }
}

/// Validate and normalize a shared tag namespace string ONCE BEFORE expanding it
/// across per-tag entries (prevents namespace × tag amplification DoS).
pub(crate) fn validate_shared_tag_namespace(raw: &str) -> Result<Option<String>, ConnectError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > MAX_SIDECAR_TAG_NAMESPACE_BYTES {
        return Err(ConnectError::invalid_argument(format!(
            "sidecar tag namespace exceeds maximum of {MAX_SIDECAR_TAG_NAMESPACE_BYTES} bytes"
        )));
    }
    if trimmed.contains('\0') || trimmed.chars().any(char::is_control) {
        return Err(ConnectError::invalid_argument(
            "sidecar tag namespace must not contain control or NUL characters",
        ));
    }
    let normalized = trimmed.to_ascii_lowercase();
    facts::validate_public_text(&normalized, "sidecar tag namespace")?;
    Ok(Some(normalized))
}

fn estimate_json_value_bytes(value: &Value, cap: usize) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(b) => {
            if *b {
                4
            } else {
                5
            }
        }
        Value::Number(n) => n.to_string().len(),
        Value::String(s) => s.len().saturating_add(2),
        Value::Array(items) => {
            let mut total = 2usize;
            for item in items {
                total = total.saturating_add(estimate_json_value_bytes(item, cap) + 1);
                if total >= cap {
                    return cap;
                }
            }
            total
        }
        Value::Object(map) => {
            let mut total = 2usize;
            for (k, v) in map {
                total = total
                    .saturating_add(k.len() + 3)
                    .saturating_add(estimate_json_value_bytes(v, cap) + 1);
                if total >= cap {
                    return cap;
                }
            }
            total
        }
    }
}

/// Supported pure sidecar metadata formats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SidecarFormat {
    Nfo,
    ComicInfo,
    GalleryInfoTxt,
    DownloaderInfoJson,
    GenericJson,
    MacOsXattr,
}

/// Normalized author entry extracted from a sidecar file.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParsedSidecarAuthor {
    pub name: String,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

/// Normalized tag entry extracted from a sidecar file.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParsedSidecarTag {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

/// Normalized sidecar metadata aligned with `PublicationMetadata`, `Facts`, and
/// `LocalPromotionEvidence`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParsedSidecarMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<SidecarFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    /// Inline summary strictly `<= facts::MAX_SUMMARY_BYTES` (2 KiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Full body text populated whenever the raw description/plot exceeds 2 KiB
    /// or when a sidecar supplies distinct summary + full body text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downloaded_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<ParsedSidecarAuthor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<ParsedSidecarTag>,
    #[serde(default)]
    pub evidence: LocalPromotionEvidence,
    /// Structured non-secret extension map strictly `<= facts::MAX_EXT_BYTES` (4 KiB).
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub ext: Map<String, Value>,
}

/// Dispatch sidecar parsing by explicit `SidecarFormat`.
pub fn parse_sidecar(
    format: SidecarFormat,
    bytes: &[u8],
) -> Result<ParsedSidecarMetadata, ConnectError> {
    match format {
        SidecarFormat::Nfo => parse_nfo(bytes),
        SidecarFormat::ComicInfo => parse_comic_info(bytes),
        SidecarFormat::GalleryInfoTxt => parse_gallery_info_txt(bytes),
        SidecarFormat::DownloaderInfoJson => parse_downloader_info_json(bytes),
        SidecarFormat::GenericJson => parse_generic_json(bytes),
        SidecarFormat::MacOsXattr => parse_xattr_clues(Some(bytes), None),
    }
}

impl ParsedSidecarMetadata {
    /// Enforce mandatory privacy gates, summary/body spill (> 2 KiB), deduplication,
    /// and `ext <= 4 KiB` invariants before returning parsed metadata to callers.
    pub fn validate_and_finalize(&mut self) -> Result<(), ConnectError> {
        if let Some(title) = self.title.as_mut() {
            let trimmed = title.trim().to_owned();
            if trimmed.is_empty() {
                self.title = None;
            } else {
                nonempty(&trimmed, MAX_ITEM_TITLE_BYTES, "sidecar title")?;
                facts::validate_public_text(&trimmed, "sidecar title")?;
                *title = trimmed;
            }
        }

        // Deduplicate aliases and drop any alias identical to the primary title.
        let mut collected_bytes = 0usize;
        let mut seen_aliases = BTreeSet::new();
        let mut clean_aliases = Vec::new();
        for alias in std::mem::take(&mut self.aliases) {
            let trimmed = alias.trim();
            if trimmed.is_empty() || self.title.as_deref() == Some(trimmed) {
                continue;
            }
            nonempty(trimmed, MAX_ITEM_TITLE_BYTES, "sidecar alias")?;
            facts::validate_public_text(trimmed, "sidecar alias")?;
            if seen_aliases.insert(trimmed.to_owned()) {
                if clean_aliases.len() >= MAX_SIDECAR_ALIASES {
                    return Err(ConnectError::invalid_argument(format!(
                        "sidecar aliases exceed maximum of {MAX_SIDECAR_ALIASES} entries"
                    )));
                }
                collected_bytes = collected_bytes.saturating_add(trimmed.len());
                if collected_bytes > MAX_SIDECAR_COLLECTED_BYTES {
                    return Err(ConnectError::invalid_argument(
                        "sidecar metadata exceeds maximum collected byte budget",
                    ));
                }
                clean_aliases.push(trimmed.to_owned());
            }
        }
        self.aliases = clean_aliases;

        // Apply automatic > 2 KiB summary -> body_text spill and validate both.
        if let Some(body) = self.body_text.as_mut() {
            let trimmed = body.trim().to_owned();
            if trimmed.is_empty() {
                self.body_text = None;
            } else {
                if trimmed.len() > MAX_ITEM_BODY_BYTES {
                    return Err(ConnectError::invalid_argument(
                        "sidecar body_text exceeds maximum item body size",
                    ));
                }
                facts::validate_public_text(&trimmed, "sidecar body_text")?;
                *body = trimmed;
            }
        }

        if let Some(summary) = self.summary.take() {
            let trimmed = summary.trim();
            if !trimmed.is_empty() {
                if trimmed.len() > MAX_ITEM_BODY_BYTES {
                    return Err(ConnectError::invalid_argument(
                        "sidecar summary exceeds maximum item body size",
                    ));
                }
                facts::validate_public_text(trimmed, "sidecar summary")?;
                if trimmed.len() > facts::MAX_SUMMARY_BYTES {
                    if self.body_text.is_none() {
                        self.body_text = Some(trimmed.to_owned());
                    }
                    self.summary = Some(facts::truncate_summary(trimmed).to_owned());
                } else {
                    self.summary = Some(trimmed.to_owned());
                }
            }
        }

        if self.summary.is_none()
            && let Some(body) = self.body_text.as_deref()
        {
            self.summary = Some(facts::truncate_summary(body).to_owned());
        }

        if let Some(format) = self.body_format.as_mut() {
            let normalized = format.trim().to_ascii_lowercase();
            if normalized.is_empty() {
                self.body_format = None;
            } else {
                facts::validate_body_format(&normalized)?;
                *format = normalized;
            }
        }

        if let Some(published_at) = self.published_at.as_mut() {
            let trimmed = published_at.trim().to_owned();
            if trimmed.is_empty() {
                self.published_at = None;
            } else {
                nonempty(&trimmed, 64, "sidecar published_at")?;
                facts::validate_public_text(&trimmed, "sidecar published_at")?;
                *published_at = trimmed;
            }
        }

        if let Some(url) = self.source_url.as_mut() {
            let trimmed = url.trim().to_owned();
            if trimmed.is_empty() {
                self.source_url = None;
            } else {
                facts::validate_public_url(&trimmed, "sidecar source_url")?;
                *url = trimmed;
            }
        }

        if let Some(collection) = self.collection.as_mut() {
            let trimmed = collection.trim().to_owned();
            if trimmed.is_empty() {
                self.collection = None;
            } else {
                nonempty(&trimmed, MAX_ITEM_TITLE_BYTES, "sidecar collection")?;
                facts::validate_public_text(&trimmed, "sidecar collection")?;
                *collection = trimmed;
            }
        }

        // Validate and deduplicate authors.
        let mut seen_authors = BTreeSet::new();
        let mut clean_authors = Vec::new();
        for mut author in std::mem::take(&mut self.authors) {
            author.name = author.name.trim().to_owned();
            if author.name.is_empty() {
                continue;
            }
            nonempty(&author.name, MAX_ITEM_TITLE_BYTES, "sidecar author name")?;
            facts::validate_public_text(&author.name, "sidecar author name")?;

            author.role = author.role.trim().to_ascii_lowercase();
            if author.role.is_empty() {
                author.role = "author".into();
            }
            nonempty(&author.role, 128, "sidecar author role")?;
            facts::validate_public_text(&author.role, "sidecar author role")?;

            if let Some(ext_id) = author.external_id.as_mut() {
                let trimmed = ext_id.trim().to_owned();
                if trimmed.is_empty() {
                    author.external_id = None;
                } else {
                    nonempty(&trimmed, 512, "sidecar author external_id")?;
                    facts::validate_public_text(&trimmed, "sidecar author external_id")?;
                    *ext_id = trimmed;
                }
            }
            if let Some(url) = author.source_url.as_mut() {
                let trimmed = url.trim().to_owned();
                if trimmed.is_empty() {
                    author.source_url = None;
                } else {
                    facts::validate_public_url(&trimmed, "sidecar author source_url")?;
                    *url = trimmed;
                }
            }
            let mut author_aliases = BTreeSet::new();
            for alias in std::mem::take(&mut author.aliases) {
                let trimmed = alias.trim();
                if trimmed.is_empty() || trimmed == author.name {
                    continue;
                }
                nonempty(trimmed, MAX_ITEM_TITLE_BYTES, "sidecar author alias")?;
                facts::validate_public_text(trimmed, "sidecar author alias")?;
                author_aliases.insert(trimmed.to_owned());
            }
            author.aliases = author_aliases.into_iter().collect();

            let key = (
                author.name.clone(),
                author.role.clone(),
                author.external_id.clone(),
            );
            if seen_authors.insert(key) {
                if clean_authors.len() >= MAX_SIDECAR_AUTHORS {
                    return Err(ConnectError::invalid_argument(format!(
                        "sidecar authors exceed maximum of {MAX_SIDECAR_AUTHORS} entries"
                    )));
                }
                collected_bytes = collected_bytes
                    .saturating_add(author.name.len() + author.role.len())
                    .saturating_add(author.external_id.as_deref().map_or(0, str::len))
                    .saturating_add(author.source_url.as_deref().map_or(0, str::len))
                    .saturating_add(author.aliases.iter().map(String::len).sum::<usize>());
                if collected_bytes > MAX_SIDECAR_COLLECTED_BYTES {
                    return Err(ConnectError::invalid_argument(
                        "sidecar metadata exceeds maximum collected byte budget",
                    ));
                }
                clean_authors.push(author);
            }
        }
        self.authors = clean_authors;

        // Validate and deduplicate tags.
        let mut seen_tags = BTreeSet::new();
        let mut clean_tags = Vec::new();
        for mut tag in std::mem::take(&mut self.tags) {
            tag.name = tag.name.trim().to_owned();
            if tag.name.is_empty() {
                continue;
            }
            nonempty(&tag.name, MAX_ITEM_TITLE_BYTES, "sidecar tag name")?;
            facts::validate_public_text(&tag.name, "sidecar tag name")?;

            if let Some(ns) = tag.namespace.as_mut() {
                match validate_shared_tag_namespace(ns)? {
                    Some(normalized) => *ns = normalized,
                    None => tag.namespace = None,
                }
            }
            let key = (tag.namespace.clone(), tag.name.clone());
            if seen_tags.insert(key) {
                if clean_tags.len() >= MAX_SIDECAR_TAGS {
                    return Err(ConnectError::invalid_argument(format!(
                        "sidecar tags exceed maximum of {MAX_SIDECAR_TAGS} entries"
                    )));
                }
                collected_bytes = collected_bytes
                    .saturating_add(tag.name.len())
                    .saturating_add(tag.namespace.as_deref().map_or(0, str::len));
                if collected_bytes > MAX_SIDECAR_COLLECTED_BYTES {
                    return Err(ConnectError::invalid_argument(
                        "sidecar metadata exceeds maximum collected byte budget",
                    ));
                }
                clean_tags.push(tag);
            }
        }
        self.tags = clean_tags;

        // Synchronize `source_url` <-> `LocalPromotionEvidence` and validate evidence.
        if self.evidence.source_url.is_none()
            && let Some(url) = &self.source_url
        {
            self.evidence.source_url = Some(url.clone());
        }
        if self.source_url.is_none()
            && let Some(url) = &self.evidence.source_url
        {
            self.source_url = Some(url.clone());
        }
        if self.evidence.origin_host.is_none()
            && let Some(url) = self.evidence.source_url.as_deref()
            && let Ok(parsed) = url::Url::parse(url)
            && let Some(host) = parsed.host_str()
        {
            self.evidence.origin_host = Some(host.to_ascii_lowercase());
        }
        self.evidence.validate()?;

        if !self.ext.is_empty() {
            facts::validate_ext(&self.ext)?;
        }

        Ok(())
    }
}

/// Assign description/plot and optional shorter summary text into `out`,
/// guaranteeing that any text exceeding 2 KiB spills to `body_text`.
pub(crate) fn apply_summary_and_body(
    out: &mut ParsedSidecarMetadata,
    short_summary: Option<String>,
    long_body: Option<String>,
) {
    let short = short_summary.and_then(|s| {
        let t = s.trim().to_owned();
        (!t.is_empty()).then_some(t)
    });
    let long = long_body.and_then(|s| {
        let t = s.trim().to_owned();
        (!t.is_empty()).then_some(t)
    });
    match (short, long) {
        (Some(s), Some(b)) => {
            if b.len() > facts::MAX_SUMMARY_BYTES || b != s {
                out.body_text = Some(b);
            }
            out.summary = Some(s);
        }
        (None, Some(b)) => {
            if b.len() > facts::MAX_SUMMARY_BYTES {
                out.summary = Some(facts::truncate_summary(&b).to_owned());
                out.body_text = Some(b);
            } else {
                out.summary = Some(b);
            }
        }
        (Some(s), None) => {
            out.summary = Some(s);
        }
        (None, None) => {}
    }
}

/// Parse common sidecar date/timestamp strings (RFC 3339, `YYYY-MM-DD HH:MM(:SS)`,
/// `YYYY-MM-DD`, `YYYYMMDD`, or `YYYY`) into `(published_ms, canonical_text)`.
pub(crate) fn parse_flexible_timestamp(raw: &str) -> Option<(Option<i64>, String)> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return Some((Some(dt.timestamp_millis()), dt.to_rfc3339()));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, fmt) {
            let utc = Utc.from_utc_datetime(&naive);
            return Some((Some(utc.timestamp_millis()), utc.to_rfc3339()));
        }
    }
    for fmt in ["%Y-%m-%d", "%Y/%m/%d", "%Y%m%d"] {
        if let Ok(date) = NaiveDate::parse_from_str(text, fmt) {
            let dt = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0)?);
            return Some((
                Some(dt.timestamp_millis()),
                date.format("%Y-%m-%d").to_string(),
            ));
        }
    }
    if text.len() == 4
        && text.bytes().all(|b| b.is_ascii_digit())
        && let Ok(year) = text.parse::<i32>()
        && (1800..=9999).contains(&year)
    {
        let date = NaiveDate::from_ymd_opt(year, 1, 1)?;
        let dt = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0)?);
        return Some((Some(dt.timestamp_millis()), format!("{year:04}")));
    }
    None
}

/// Convert a JSON integer or float UNIX epoch timestamp (seconds or milliseconds)
/// into UTC milliseconds.
pub(crate) fn epoch_number_to_ms(value: &Value) -> Option<i64> {
    let raw = if let Some(n) = value.as_i64() {
        n
    } else {
        let f = value.as_f64()?;
        if !f.is_finite() {
            return None;
        }
        f.trunc() as i64
    };
    // Values >= 10^11 are treated as epoch milliseconds; smaller positive values as seconds.
    if raw.abs() >= 100_000_000_000 {
        Some(raw)
    } else {
        raw.checked_mul(1000)
    }
}

/// Parse a tag string optionally prefixed with `namespace:name`.
pub(crate) fn parse_namespaced_tag(
    raw: &str,
    default_ns: Option<&str>,
) -> Option<ParsedSidecarTag> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if default_ns.is_none()
        && let Some((ns, name)) = trimmed.split_once(':')
    {
        let ns = ns.trim();
        let name = name.trim();
        if !ns.is_empty()
            && !name.is_empty()
            && !ns.contains(char::is_whitespace)
            && !ns.eq_ignore_ascii_case("http")
            && !ns.eq_ignore_ascii_case("https")
        {
            return Some(ParsedSidecarTag {
                name: name.to_owned(),
                namespace: Some(ns.to_ascii_lowercase()),
            });
        }
    }
    Some(ParsedSidecarTag {
        name: trimmed.to_owned(),
        namespace: default_ns.map(str::to_owned),
    })
}

/// Verify that raw JSON bytes do not exceed `max_depth` nested objects/arrays
/// BEFORE handing bytes to `serde_json::from_slice`.
pub(crate) fn check_json_depth(
    bytes: &[u8],
    max_depth: usize,
    label: &str,
) -> Result<(), ConnectError> {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &b in bytes {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                if depth > max_depth {
                    return Err(ConnectError::invalid_argument(format!(
                        "{label} exceeds maximum JSON nesting depth of {max_depth}"
                    )));
                }
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    Ok(())
}
