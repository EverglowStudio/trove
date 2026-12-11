//! Exact shared CRDT property, type, relation, and SchemaSet contract for
//! media similarity analysis. Must match `trove-core` / CRDT similarity views
//! byte-for-byte.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryScope, Library,
    catalog::{CATALOG_TYPE, FILE_TYPE},
};
pub use trove_core::library::catalog::facts::{
    SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_50MB_200MB, SIM_SAVINGS_200MB_500MB, SIM_SAVINGS_500MB_2GB,
    SIM_SAVINGS_BANDS, SIM_SAVINGS_UNDER_50MB, sim_ignore_signature, sim_savings_band,
};
use weft_core::{
    ConnectError,
    items::{
        ItemSchemaCardinality, ItemSchemaValueType, PROPERTY_SCHEMA_TYPE, RELATION_SCHEMA_TYPE,
        SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE, schema::SchemaSet,
    },
};

/// Additive SchemaSet command ID for media similarity declarations (v1, immutable once applied).
pub const MEDIA_SIMILARITY_SCHEMA_ID: &str = "trove:catalog:media-similarity-schema:v1";
/// Additive SchemaSet v2 command ID declaring indexed integer `trove:sim:cluster_num`.
pub const MEDIA_SIMILARITY_SCHEMA_V2_ID: &str = "trove:catalog:media-similarity-schema:v2";
/// Additive SchemaSet v3 command ID declaring savings bands, ignore markers, and canonicalize receipts.
pub const MEDIA_SIMILARITY_SCHEMA_V3_ID: &str = "trove:catalog:media-similarity-schema:v3";

/// Cluster item type (`types: ["trove:catalog", "trove:similarity_cluster"]`).
pub const SIMILARITY_CLUSTER_TYPE: &str = "trove:similarity_cluster";
/// External ID namespace for similarity clusters (`ExternalId { namespace, value: cluster_key }`).
pub const SIMILARITY_CLUSTER_EXT_NS: &str = "trove:sim-cluster";
/// Ignore marker item type (`types: ["trove:catalog", "trove:similarity_ignore"]`).
pub const SIMILARITY_IGNORE_TYPE: &str = "trove:similarity_ignore";
/// External ID namespace for similarity ignore markers.
pub const SIMILARITY_IGNORE_EXT_NS: &str = "trove:sim-ignore";
/// Canonicalize receipt item type (`types: ["trove:catalog", "trove:similarity_canonicalize_receipt"]`).
pub const SIMILARITY_CANONICALIZE_TYPE: &str = "trove:similarity_canonicalize_receipt";
/// External ID namespace for similarity canonicalize receipts.
pub const SIMILARITY_CANONICALIZE_EXT_NS: &str = "trove:sim-canonicalize";
/// Directed relation from `trove:similarity_cluster` to `trove:file`.
pub const SIMILARITY_MEMBER_RELATION: &str = "trove:similarity_member";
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

// Per-file (`trove:file`) media analysis properties.
pub const PROP_MEDIA_ANALYZED_HASH: &str = "trove:media:analyzed_hash";
pub const PROP_MEDIA_ANALYSIS_VERSION: &str = "trove:media:analysis_version";
pub const PROP_MEDIA_FP_ALGO: &str = "trove:media:fp_algo";
pub const PROP_MEDIA_FP_DIGEST: &str = "trove:media:fp_digest";
pub const PROP_MEDIA_PDQ_HEX: &str = "trove:media:pdq_hex";
pub const PROP_MEDIA_VPDQ_SUMMARY: &str = "trove:media:vpdq_summary";
pub const PROP_MEDIA_CLARITY_SCORE: &str = "trove:media:clarity_score";
pub const PROP_MEDIA_CLARITY_GRADE: &str = "trove:media:clarity_grade";
pub const PROP_MEDIA_CLARITY_FLAGS: &str = "trove:media:clarity_flags";
pub const PROP_MEDIA_EFFECTIVE_RESOLUTION: &str = "trove:media:effective_resolution";
pub const PROP_MEDIA_CODEC: &str = "trove:media:codec";
pub const PROP_MEDIA_BITRATE_BPS: &str = "trove:media:bitrate_bps";
pub const PROP_MEDIA_FPS_MILLI: &str = "trove:media:fps_milli";

// Per-cluster (`trove:similarity_cluster`) properties.
pub const PROP_SIM_TIER: &str = "trove:sim:tier";
pub const PROP_SIM_MEDIA_KIND: &str = "trove:sim:media_kind";
pub const PROP_SIM_CLUSTER_KEY: &str = "trove:sim:cluster_key";
pub const PROP_SIM_CLUSTER_NUM: &str = "trove:sim:cluster_num";
/// Alias matching `trove_core::library::catalog::facts::SIM_CLUSTER_NUM`.
pub const SIM_CLUSTER_NUM: &str = PROP_SIM_CLUSTER_NUM;
pub const PROP_SIM_MEMBER_COUNT: &str = "trove:sim:member_count";
pub const PROP_SIM_ALGO_VERSION: &str = "trove:sim:algo_version";
pub const PROP_SIM_RECLAIMABLE_BYTES: &str = "trove:sim:reclaimable_bytes";
pub const PROP_SIM_SAVINGS_BAND: &str = "trove:sim:savings_band";
pub const PROP_SIM_IGNORE_SIGNATURE: &str = "trove:sim:ignore_signature";
pub const PROP_SIM_IGNORED_AT_MS: &str = "trove:sim:ignored_at_ms";
pub const PROP_SIM_CANONICALIZE_ID: &str = "trove:sim:canonicalize_id";
pub const PROP_SIM_CANONICALIZE_KEEP_FILE: &str = "trove:sim:keep_file_id";
pub const PROP_SIM_CANONICALIZE_UNDONE: &str = "trove:sim:undone";
pub const PROP_SIM_CANONICALIZE_CREATED_AT_MS: &str = "trove:sim:created_at_ms";
pub const PROP_SIM_CANONICALIZE_RECEIPT: &str = "trove:sim:receipt_json";

// Per-edge (`trove:similarity_member`) properties.
pub const PROP_SIM_RANK: &str = "trove:sim:rank";
pub const PROP_SIM_SORT_ORDINAL: &str = "trove:sim:sort_ordinal";
pub const PROP_SIM_CLARITY_SCORE: &str = "trove:sim:clarity_score";
pub const PROP_SIM_CLARITY_GRADE: &str = "trove:sim:clarity_grade";
pub const PROP_SIM_EFFECTIVE_RESOLUTION: &str = "trove:sim:effective_resolution";
pub const PROP_SIM_SIMILARITY_BPS: &str = "trove:sim:similarity_bps";
pub const PROP_SIM_OVERLAP_MS: &str = "trove:sim:overlap_ms";
pub const PROP_SIM_MATCH_NOTE: &str = "trove:sim:match_note";

// Similarity tier canonical string values.
pub const TIER_EXACT: &str = "01-exact";
pub const TIER_HIGH_SIMILAR: &str = "02-high-similar";
pub const TIER_CLIP_OVERLAP: &str = "03-clip-overlap";
pub const TIER_EDIT_MATCH: &str = "04-edit-match";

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
            Self::Exact => TIER_EXACT,
            Self::HighSimilar => TIER_HIGH_SIMILAR,
            Self::ClipOverlap => TIER_CLIP_OVERLAP,
            Self::EditMatch => TIER_EDIT_MATCH,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            TIER_EXACT => Some(Self::Exact),
            TIER_HIGH_SIMILAR => Some(Self::HighSimilar),
            TIER_CLIP_OVERLAP => Some(Self::ClipOverlap),
            TIER_EDIT_MATCH => Some(Self::EditMatch),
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

/// Build the additive `SchemaSet` for media analysis & similarity clustering.
pub fn media_similarity_schema() -> SchemaSet {
    let mut set = SchemaSet::new(MEDIA_SIMILARITY_SCHEMA_ID);
    set.item_type(SIMILARITY_CLUSTER_TYPE).relation(
        SIMILARITY_MEMBER_RELATION,
        &[SIMILARITY_CLUSTER_TYPE],
        &[FILE_TYPE],
        ItemSchemaCardinality::Many,
    );

    for (name, value_type, indexed) in [
        // Per-file media properties.
        (PROP_MEDIA_ANALYZED_HASH, ItemSchemaValueType::String, true),
        (
            PROP_MEDIA_ANALYSIS_VERSION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (PROP_MEDIA_FP_ALGO, ItemSchemaValueType::String, true),
        (PROP_MEDIA_FP_DIGEST, ItemSchemaValueType::String, true),
        (PROP_MEDIA_PDQ_HEX, ItemSchemaValueType::String, true),
        (PROP_MEDIA_VPDQ_SUMMARY, ItemSchemaValueType::Object, false),
        (PROP_MEDIA_CLARITY_SCORE, ItemSchemaValueType::Integer, true),
        (PROP_MEDIA_CLARITY_GRADE, ItemSchemaValueType::String, true),
        (PROP_MEDIA_CLARITY_FLAGS, ItemSchemaValueType::Integer, true),
        (
            PROP_MEDIA_EFFECTIVE_RESOLUTION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (PROP_MEDIA_CODEC, ItemSchemaValueType::String, true),
        (PROP_MEDIA_BITRATE_BPS, ItemSchemaValueType::Integer, true),
        (PROP_MEDIA_FPS_MILLI, ItemSchemaValueType::Integer, true),
        // Per-cluster & shared edge properties.
        (PROP_SIM_TIER, ItemSchemaValueType::String, true),
        (PROP_SIM_MEDIA_KIND, ItemSchemaValueType::String, true),
        (PROP_SIM_CLUSTER_KEY, ItemSchemaValueType::String, true),
        (PROP_SIM_MEMBER_COUNT, ItemSchemaValueType::Integer, true),
        (PROP_SIM_ALGO_VERSION, ItemSchemaValueType::Integer, true),
        // Per-edge properties.
        (PROP_SIM_RANK, ItemSchemaValueType::Integer, true),
        (PROP_SIM_SORT_ORDINAL, ItemSchemaValueType::Integer, true),
        (PROP_SIM_CLARITY_SCORE, ItemSchemaValueType::Integer, true),
        (PROP_SIM_CLARITY_GRADE, ItemSchemaValueType::String, true),
        (
            PROP_SIM_EFFECTIVE_RESOLUTION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (PROP_SIM_SIMILARITY_BPS, ItemSchemaValueType::Integer, true),
        (PROP_SIM_OVERLAP_MS, ItemSchemaValueType::Integer, false),
        (PROP_SIM_MATCH_NOTE, ItemSchemaValueType::String, false),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, indexed);
    }

    set
}

/// Build the additive v2 `SchemaSet` declaring indexed integer `trove:sim:cluster_num`
/// for exact O(log N) numeric range bucketing without mutating immutable v1.
pub fn media_similarity_schema_v2() -> SchemaSet {
    let mut set = SchemaSet::new(MEDIA_SIMILARITY_SCHEMA_V2_ID);
    set.property(
        PROP_SIM_CLUSTER_NUM,
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    set
}

/// Build the additive v3 `SchemaSet` declaring reclaimable-bytes savings bands,
/// ignore markers, and canonicalize rollback receipts without mutating v1 or v2.
pub fn media_similarity_schema_v3() -> SchemaSet {
    let mut set = SchemaSet::new(MEDIA_SIMILARITY_SCHEMA_V3_ID);
    set.item_type(SIMILARITY_IGNORE_TYPE);
    set.item_type(SIMILARITY_CANONICALIZE_TYPE);
    for (name, value_type, indexed) in [
        (PROP_SIM_RECLAIMABLE_BYTES, ItemSchemaValueType::Integer, true),
        (PROP_SIM_SAVINGS_BAND, ItemSchemaValueType::String, true),
        (PROP_SIM_IGNORE_SIGNATURE, ItemSchemaValueType::String, true),
        (PROP_SIM_IGNORED_AT_MS, ItemSchemaValueType::Integer, true),
        (PROP_SIM_CANONICALIZE_ID, ItemSchemaValueType::String, true),
        (
            PROP_SIM_CANONICALIZE_KEEP_FILE,
            ItemSchemaValueType::String,
            true,
        ),
        (PROP_SIM_CANONICALIZE_UNDONE, ItemSchemaValueType::Bool, true),
        (
            PROP_SIM_CANONICALIZE_CREATED_AT_MS,
            ItemSchemaValueType::Integer,
            true,
        ),
        (
            PROP_SIM_CANONICALIZE_RECEIPT,
            ItemSchemaValueType::Object,
            false,
        ),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, indexed);
    }
    set
}

/// Idempotently install additive media similarity SchemaSets v1, v2, and v3
/// if any is not already present in the workspace.
pub async fn ensure_similarity_schema(library: &Library) -> Result<bool, ConnectError> {
    let installed_v1 = if is_similarity_schema_installed(library).await? {
        false
    } else {
        apply_schema_set_idempotent(
            library,
            MEDIA_SIMILARITY_SCHEMA_ID,
            media_similarity_schema(),
            is_similarity_schema_installed(library),
        )
        .await?
    };
    let installed_v2 = if is_cluster_num_schema_installed(library).await? {
        false
    } else {
        apply_schema_set_idempotent(
            library,
            MEDIA_SIMILARITY_SCHEMA_V2_ID,
            media_similarity_schema_v2(),
            is_cluster_num_schema_installed(library),
        )
        .await?
    };
    let installed_v3 = if is_similarity_v3_schema_installed(library).await? {
        false
    } else {
        apply_schema_set_idempotent(
            library,
            MEDIA_SIMILARITY_SCHEMA_V3_ID,
            media_similarity_schema_v3(),
            is_similarity_v3_schema_installed(library),
        )
        .await?
    };
    Ok(installed_v1 || installed_v2 || installed_v3)
}

async fn apply_schema_set_idempotent<F>(
    library: &Library,
    schema_id: &str,
    schema: SchemaSet,
    verify_installed: F,
) -> Result<bool, ConnectError>
where
    F: std::future::Future<Output = Result<bool, ConnectError>>,
{
    let mutations = schema.mutations()?;
    match library.apply(schema_id.into(), None, mutations).await {
        Ok(result) if result.receipt.applied && result.receipt.durable => Ok(true),
        Ok(_) => Err(ConnectError::internal(format!(
            "media similarity schema command {schema_id} was not durably applied"
        ))),
        Err(err)
            if matches!(
                err.code,
                connectrpc::ErrorCode::Aborted | connectrpc::ErrorCode::AlreadyExists
            ) =>
        {
            if verify_installed.await? {
                Ok(false)
            } else {
                Err(err)
            }
        }
        Err(err) => Err(err),
    }
}

async fn is_similarity_schema_installed(library: &Library) -> Result<bool, ConnectError> {
    let type_names = query_schema_definition_names(library, TYPE_SCHEMA_TYPE).await?;
    if !type_names.contains(SIMILARITY_CLUSTER_TYPE) {
        return Ok(false);
    }
    let rel_names = query_schema_definition_names(library, RELATION_SCHEMA_TYPE).await?;
    if !rel_names.contains(SIMILARITY_MEMBER_RELATION) {
        return Ok(false);
    }
    let prop_names = query_schema_definition_names(library, PROPERTY_SCHEMA_TYPE).await?;
    Ok(prop_names.contains(PROP_MEDIA_ANALYZED_HASH)
        && prop_names.contains(PROP_SIM_CLUSTER_KEY)
        && prop_names.contains(PROP_SIM_SORT_ORDINAL))
}

async fn is_cluster_num_schema_installed(library: &Library) -> Result<bool, ConnectError> {
    let prop_names = query_schema_definition_names(library, PROPERTY_SCHEMA_TYPE).await?;
    Ok(prop_names.contains(PROP_SIM_CLUSTER_NUM))
}

async fn is_similarity_v3_schema_installed(library: &Library) -> Result<bool, ConnectError> {
    let type_names = query_schema_definition_names(library, TYPE_SCHEMA_TYPE).await?;
    if !type_names.contains(SIMILARITY_IGNORE_TYPE)
        || !type_names.contains(SIMILARITY_CANONICALIZE_TYPE)
    {
        return Ok(false);
    }
    let prop_names = query_schema_definition_names(library, PROPERTY_SCHEMA_TYPE).await?;
    Ok(prop_names.contains(PROP_SIM_RECLAIMABLE_BYTES)
        && prop_names.contains(PROP_SIM_SAVINGS_BAND)
        && prop_names.contains(PROP_SIM_IGNORE_SIGNATURE)
        && prop_names.contains(PROP_SIM_CANONICALIZE_ID)
        && prop_names.contains(PROP_SIM_CANONICALIZE_RECEIPT))
}

async fn query_schema_definition_names(
    library: &Library,
    schema_type: &str,
) -> Result<BTreeSet<String>, ConnectError> {
    let mut names = BTreeSet::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![schema_type.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await?;
        for entry in &page.entries {
            if !entry.item.title.is_empty() {
                names.insert(entry.item.title.clone());
            } else if let Ok(item) = library.get(entry.item.id.clone()).await
                && let Some(name) = item
                    .properties
                    .get(SCHEMA_DEFINITION_PROPERTY)
                    .and_then(|v| v.get("name"))
                    .and_then(serde_json::Value::as_str)
            {
                names.insert(name.to_owned());
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(names)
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
