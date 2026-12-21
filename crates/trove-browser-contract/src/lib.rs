//! Ephemeral browser handoff. No product database, credentials store or jobs.

pub mod credential;
mod identity;
#[cfg(feature = "route-context")]
mod ingest_context;
pub mod metadata;
pub mod rules;
mod snapshot;
mod validation;

pub use credential::{
    CredentialRefresh, CredentialRefreshCode, CredentialRefreshOutcome, CredentialRefreshReceipt,
    CredentialTarget,
};
pub use identity::{media_id, page_id};
#[cfg(feature = "route-context")]
pub use ingest_context::encode_ingest_context;
use serde::{Deserialize, Serialize};
pub use snapshot::{
    CapturedPageMetadata, MAX_OBSERVED_ASSETS, MAX_OBSERVED_SNAPSHOT_BYTES, MAX_PAGE_SUMMARY_BYTES,
    MAX_PAGE_TAGS, MAX_SELECTED_ASSETS, ObservedAsset, ObservedAssetKind, ObservedAuthor,
    ObservedReferences, ObservedSnapshot,
};
pub use validation::{http_url, text, unix_ms};

pub const VERSION: u32 = 1;
pub const MAX_CAPTURE_BYTES: usize = 512 * 1024;
pub const MAX_MEDIA: usize = 128;
pub const MAX_HEADERS: usize = 32;
pub const MAX_HEADER_BYTES: usize = 32 * 1024;
pub const MAX_URL_BYTES: usize = 16 * 1024;
pub const MAX_LIFETIME_MS: u64 = 300_000;

// Secret-bearing types deliberately omit Debug. Serialization is for transport only.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capture {
    pub version: u32,
    pub capture_id: String,
    pub provider: String,
    pub captured_at_ms: u64,
    pub expires_at_ms: u64,
    pub page: CapturedPage,
    pub media: Vec<CapturedMedia>,
    /// Optional structured page metadata extracted from canonical/JSON-LD/OG/DOM cues.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_metadata: Option<CapturedPageMetadata>,
    /// Optional subset of asset/item/page IDs for fine-grained partial import.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected_asset_ids: Vec<String>,
    /// Optional passively observed structured site snapshot (disallowed for generic `browser`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_snapshot: Option<ObservedSnapshot>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedPage {
    pub url: String,
    pub title: String,
    /// Only a site-specific Rust adapter may assert a canonical source key.
    pub source_key: Option<String>,
    /// Optional page-session material for a site's Rust discovery/resolution path.
    pub headers: Option<ScopedHeaders>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedMedia {
    pub url: String,
    pub display_name: String,
    /// Stable remote media/file/slot identity, verified by the consuming adapter.
    pub source_key: Option<String>,
    pub headers: ScopedHeaders,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopedHeaders {
    /// Exact scheme/host/port origin of this media request, without a trailing slash.
    pub origin: String,
    pub values: Vec<CapturedHeader>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedHeader {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptState {
    Accepted,
    Claimed,
    Revoked,
}

/// Volatile admission only. This is never a durable ingest or NAS completion receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureReceipt {
    pub version: u32,
    pub capture_id: String,
    pub page_id: String,
    pub media_ids: Vec<String>,
    pub expires_at_ms: u64,
    pub state: ReceiptState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("unsupported browser handoff version")]
    Version,
    #[error("browser handoff is expired or has an invalid lifetime")]
    Expired,
    #[error("browser handoff exceeds its resource budget")]
    Capacity,
    #[error("invalid browser handoff field")]
    Invalid,
    #[error("browser credential origin or header is not permitted")]
    HeaderScope,
    #[error("browser media identity is duplicated")]
    Duplicate,
}

impl Capture {
    pub fn parse(bytes: &[u8], now_ms: u64) -> Result<Self, Error> {
        if bytes.len() > MAX_CAPTURE_BYTES {
            return Err(Error::Capacity);
        }
        let capture: Self = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
        capture.validate(now_ms)?;
        Ok(capture)
    }

    pub fn encode(&self, now_ms: u64) -> Result<Vec<u8>, Error> {
        self.validate(now_ms)?;
        let bytes = serde_json::to_vec(self).map_err(|_| Error::Invalid)?;
        if bytes.len() > MAX_CAPTURE_BYTES {
            return Err(Error::Capacity);
        }
        Ok(bytes)
    }

    pub fn receipt(&self) -> Result<CaptureReceipt, Error> {
        Ok(CaptureReceipt {
            version: VERSION,
            capture_id: self.capture_id.clone(),
            page_id: page_id(self)?,
            media_ids: self
                .media
                .iter()
                .map(|media| media_id(self, media))
                .collect::<Result<_, _>>()?,
            expires_at_ms: self.expires_at_ms,
            state: ReceiptState::Accepted,
        })
    }
}
