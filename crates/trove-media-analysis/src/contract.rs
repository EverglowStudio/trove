//! Analyzer algorithms and limits. Replicated identifiers and declarations
//! are owned by the Trove catalog.
use serde::{Deserialize, Serialize};
use trove_core::library::catalog::{
    CATALOG_TYPE, SIMILARITY_CLUSTER_TYPE,
    facts::{SIM_TIER_CLIP_OVERLAP, SIM_TIER_EDIT_MATCH, SIM_TIER_EXACT, SIM_TIER_HIGH_SIMILAR},
};

/// Authoritative source identifier for edges written by this analyzer.
pub const SIMILARITY_SOURCE: &str = "nas-media-analysis";

/// Current per-file media analysis schema version.
pub const ANALYSIS_VERSION: i64 = 1;
/// Current similarity clustering algorithm version.
pub const ALGO_VERSION: i64 = 1;

/// Fingerprint algorithm identifier for video files.
pub const FP_ALGO_VIDEO: &str = "vpdq-v1";
/// Fingerprint algorithm identifier for still image files.
pub const FP_ALGO_IMAGE: &str = "pdq-v1";

// Clarity flag bitmask values.
pub const CLARITY_FLAG_UPSCALE_SUSPECTED: i64 = 1;
pub const CLARITY_FLAG_HEAVILY_BLOCKED: i64 = 2;
pub const CLARITY_FLAG_SOFT_BLURRED: i64 = 4;
pub const CLARITY_FLAG_HIGH_NOISE: i64 = 8;

/// Maximum compact JSON byte length for `trove:media:vpdq_summary`.
pub const MAX_VPDQ_SUMMARY_BYTES: usize = 2048;
/// Maximum number of keyframes stored in `trove:media:vpdq_summary`.
pub const MAX_VPDQ_SUMMARY_FRAMES: usize = 24;

/// Canonical lowercase BLAKE3 hex digest of an empty 0-byte payload (`blake3::hash(b"")`).
pub const EMPTY_BLAKE3_HASH: &str =
    "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";

/// Return whether a media file is an unplayable 0-byte stub (zero byte size or empty BLAKE3 hash).
pub fn is_empty_media_file(file_size: u64, cas_hash: &str) -> bool {
    file_size == 0 || cas_hash.eq_ignore_ascii_case(EMPTY_BLAKE3_HASH)
}

/// Media category supported by the analyzer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaKind {
    Video,
    Image,
}

impl MediaKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Video => "video",
            Self::Image => "image",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "video" => Some(Self::Video),
            "image" => Some(Self::Image),
            _ => None,
        }
    }

    pub fn fp_algo(self) -> &'static str {
        match self {
            Self::Video => FP_ALGO_VIDEO,
            Self::Image => FP_ALGO_IMAGE,
        }
    }
}

/// Similarity tier in descending strength order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SimilarityTier {
    Exact,
    HighSimilar,
    ClipOverlap,
    EditMatch,
}

impl SimilarityTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exact => SIM_TIER_EXACT,
            Self::HighSimilar => SIM_TIER_HIGH_SIMILAR,
            Self::ClipOverlap => SIM_TIER_CLIP_OVERLAP,
            Self::EditMatch => SIM_TIER_EDIT_MATCH,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            SIM_TIER_EXACT => Some(Self::Exact),
            SIM_TIER_HIGH_SIMILAR => Some(Self::HighSimilar),
            SIM_TIER_CLIP_OVERLAP => Some(Self::ClipOverlap),
            SIM_TIER_EDIT_MATCH => Some(Self::EditMatch),
            _ => None,
        }
    }
}

/// Convert a clarity score (`0..=9900`) into its letter grade.
pub fn clarity_grade(clarity_score: i64) -> &'static str {
    if clarity_score >= 8500 {
        "S"
    } else if clarity_score >= 7000 {
        "A"
    } else if clarity_score >= 5500 {
        "B"
    } else if clarity_score >= 3500 {
        "C"
    } else {
        "D"
    }
}

/// Format a monotonic cluster number into its canonical cluster key (`G00001`, ...).
pub fn format_cluster_key(cluster_num: i64) -> String {
    format!("G{cluster_num:05}")
}

/// Compute the composite sort ordinal `(cluster_num << 16) | rank`.
pub fn sort_ordinal(cluster_num: i64, rank: i64) -> i64 {
    (cluster_num << 16) | (rank & 0xFFFF)
}

/// Canonical `trove:similarity_cluster` item types.
pub fn similarity_cluster_types() -> Vec<String> {
    vec![CATALOG_TYPE.into(), SIMILARITY_CLUSTER_TYPE.into()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_blake3_hash_matches_blake3_of_empty_slice() {
        assert_eq!(blake3::hash(b"").to_hex().as_str(), EMPTY_BLAKE3_HASH);
        assert!(is_empty_media_file(0, &"a".repeat(64)));
        assert!(is_empty_media_file(1024, EMPTY_BLAKE3_HASH));
        assert!(is_empty_media_file(
            1024,
            &EMPTY_BLAKE3_HASH.to_ascii_uppercase()
        ));
        assert!(!is_empty_media_file(1024, &"a".repeat(64)));
    }
}
