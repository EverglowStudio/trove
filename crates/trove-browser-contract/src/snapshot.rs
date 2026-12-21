//! Optional page metadata and bounded site observation snapshot carriers.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{Error, MAX_MEDIA, credential::MAX_SAFE_INTEGER, http_url, text};

pub const MAX_PAGE_TAGS: usize = 64;
pub const MAX_PAGE_SUMMARY_BYTES: usize = 16 * 1024;
pub const MAX_SELECTED_ASSETS: usize = MAX_MEDIA;
pub const MAX_OBSERVED_ASSETS: usize = MAX_MEDIA;
pub const MAX_OBSERVED_SNAPSHOT_BYTES: usize = 128 * 1024;

/// Structured page metadata extracted from canonical URL, JSON-LD, OpenGraph,
/// Twitter Card, or DOM cues.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedPageMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_url: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedAssetKind {
    Image,
    Video,
    Audio,
    Animation,
    Document,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedAuthor {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_url: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedAsset {
    pub asset_id: String,
    pub kind: ObservedAssetKind,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bitrate_bps: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<u32>,
}

/// Direct references only. An absent flag means the observation is inconclusive.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedReferences {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_reply: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_quote: Option<bool>,
}

impl ObservedReferences {
    pub fn identifiers(&self) -> impl Iterator<Item = &str> {
        [
            self.conversation_id.as_deref(),
            self.reply_to.as_deref(),
            self.reply_author.as_deref(),
            self.quotes.as_deref(),
            self.quote_author.as_deref(),
            self.author_id.as_deref(),
        ]
        .into_iter()
        .flatten()
    }
}

/// Site-agnostic structured work/asset projection passively observed from a
/// page session by a site adapter. Never carries secrets or raw headers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedSnapshot {
    /// Bounded schema identifier (e.g. `work_snapshot_v1`).
    pub schema: String,
    pub work_id: String,
    pub canonical_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<ObservedAuthor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<ObservedReferences>,
    pub assets: Vec<ObservedAsset>,
}

impl CapturedPageMetadata {
    pub fn validate(&self) -> Result<(), Error> {
        if let Some(title) = &self.title {
            text(title, 1024)?;
            if title.trim().is_empty() {
                return Err(Error::Invalid);
            }
        }
        if let Some(author) = &self.author {
            text(author, 512)?;
            if author.trim().is_empty() {
                return Err(Error::Invalid);
            }
        }
        if let Some(summary) = &self.summary {
            multiline_text(summary, MAX_PAGE_SUMMARY_BYTES)?;
        }
        if let Some(published_at) = &self.published_at {
            timestamp_text(published_at)?;
        }
        validate_tags(&self.tags)?;
        if let Some(canonical_url) = &self.canonical_url {
            validate_public_url(canonical_url)?;
        }
        Ok(())
    }
}

impl ObservedAuthor {
    pub fn validate(&self) -> Result<(), Error> {
        compact_token(&self.id, 256)?;
        if let Some(display_name) = &self.display_name {
            text(display_name, 256)?;
            if display_name.trim().is_empty() {
                return Err(Error::Invalid);
            }
        }
        if let Some(handle) = &self.handle {
            compact_token(handle, 128)?;
        }
        if let Some(profile_url) = &self.profile_url {
            validate_public_url(profile_url)?;
        }
        Ok(())
    }
}

impl ObservedAsset {
    pub fn validate(&self) -> Result<(), Error> {
        compact_token(&self.asset_id, 256)?;
        validate_public_url(&self.url)?;
        if let Some(display_name) = &self.display_name {
            text(display_name, 512)?;
            if display_name.trim().is_empty() {
                return Err(Error::Invalid);
            }
        }
        if let Some(mime_type) = &self.mime_type {
            compact_token(mime_type, 128)?;
            if !mime_type.contains('/') {
                return Err(Error::Invalid);
            }
        }
        for value in [self.duration_ms, self.bitrate_bps, self.size_bytes]
            .into_iter()
            .flatten()
        {
            if value > MAX_SAFE_INTEGER {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }
}

impl ObservedSnapshot {
    pub fn validate(&self) -> Result<(), Error> {
        let encoded = serde_json::to_vec(self).map_err(|_| Error::Invalid)?;
        if encoded.len() > MAX_OBSERVED_SNAPSHOT_BYTES {
            return Err(Error::Capacity);
        }
        schema_id(&self.schema)?;
        compact_token(&self.work_id, 256)?;
        if let Some(r) = &self.references {
            for id in r.identifiers() {
                compact_token(id, 256)?;
            }
            if r.reply_to.as_ref() == Some(&self.work_id)
                || r.quotes.as_ref() == Some(&self.work_id)
                || (r.is_reply == Some(false) && (r.reply_to.is_some() || r.reply_author.is_some()))
                || (r.is_quote == Some(false) && (r.quotes.is_some() || r.quote_author.is_some()))
                || r.author_id
                    .as_ref()
                    .zip(self.author.as_ref())
                    .is_some_and(|(id, author)| id != &author.id)
            {
                return Err(Error::Invalid);
            }
        }
        validate_public_url(&self.canonical_url)?;
        if let Some(author) = &self.author {
            author.validate()?;
        }
        if let Some(title) = &self.title {
            text(title, 1024)?;
            if title.trim().is_empty() {
                return Err(Error::Invalid);
            }
        }
        if let Some(body) = &self.body {
            multiline_text(body, MAX_PAGE_SUMMARY_BYTES)?;
        }
        if let Some(published_at) = &self.published_at {
            timestamp_text(published_at)?;
        }
        validate_tags(&self.tags)?;
        if self.assets.is_empty() || self.assets.len() > MAX_OBSERVED_ASSETS {
            return Err(Error::Capacity);
        }
        let mut seen = HashSet::new();
        for asset in &self.assets {
            asset.validate()?;
            if !seen.insert(asset.asset_id.as_str()) {
                return Err(Error::Duplicate);
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_selected_asset_ids(
    ids: &[String],
    snapshot: Option<&ObservedSnapshot>,
) -> Result<(), Error> {
    if ids.len() > MAX_SELECTED_ASSETS {
        return Err(Error::Capacity);
    }
    let mut seen = HashSet::new();
    for id in ids {
        compact_token(id, 512)?;
        if !seen.insert(id.as_str()) {
            return Err(Error::Duplicate);
        }
        if let Some(snapshot) = snapshot
            && !snapshot.assets.iter().any(|asset| asset.asset_id == *id)
        {
            return Err(Error::Invalid);
        }
    }
    Ok(())
}

fn validate_public_url(value: &str) -> Result<(), Error> {
    http_url(value)?;
    if value.chars().any(char::is_whitespace) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn schema_id(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value.as_bytes()[0].is_ascii_lowercase()
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn compact_token(value: &str, max: usize) -> Result<(), Error> {
    text(value, max)?;
    if value.chars().any(char::is_whitespace) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn timestamp_text(value: &str) -> Result<(), Error> {
    compact_token(value, 64)?;
    if !value.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn multiline_text(value: &str, max: usize) -> Result<(), Error> {
    if value.is_empty() || value.trim().is_empty() {
        return Err(Error::Invalid);
    }
    if value.len() > max {
        return Err(Error::Capacity);
    }
    if value
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\t'))
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn validate_tags(tags: &[String]) -> Result<(), Error> {
    if tags.len() > MAX_PAGE_TAGS {
        return Err(Error::Capacity);
    }
    let mut seen = HashSet::new();
    for tag in tags {
        text(tag, 128)?;
        if tag.trim() != tag || tag.is_empty() {
            return Err(Error::Invalid);
        }
        if !seen.insert(tag.as_str()) {
            return Err(Error::Duplicate);
        }
    }
    Ok(())
}
