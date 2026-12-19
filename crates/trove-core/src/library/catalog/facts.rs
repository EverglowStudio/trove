//! Source-owned facts. Raw evidence is never a substitute for a narrow projection.
use super::super::ItemProperties;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use weft_core::{
    ConnectError,
    items::{
        ItemMutation, ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue, ItemRef,
    },
};

pub const TAG_SCOPE_REF: &str = "trove:tag_scope_ref";
pub const PROVIDER_TAG_REF: &str = "trove:provider_tag_ref";
pub const PROVIDER_TAG_KEY: &str = "trove:provider_tag_key";
pub const SOURCE_PROVIDER: &str = "trove:source_provider";
pub const SOURCE_KEY: &str = "trove:source_key";
pub const SOURCE_URL: &str = "trove:source_url";
pub const SOURCE_HOST: &str = "trove:source_host";
pub const SOURCE_ROOT_ID: &str = "trove:source_root_id";
pub const SOURCE_PARENT_DIR: &str = "trove:source_parent_dir";
/// Original coordinate inside the exact source tree; never a display path.
pub const SOURCE_REL_PATH: &str = "trove:source_rel_path";
pub const SOURCE_DIR_COMPONENTS: &str = "trove:source_dir_components";
pub const MEDIA_KIND: &str = "trove:media_kind";
pub const MEDIA_MIME: &str = "trove:media_mime";
pub const MEDIA_ROLE: &str = "trove:media_role";
pub const DISPLAY_UNIT_REF: &str = "trove:display_unit_ref";
pub const PAGE_ORDINAL: &str = "trove:page_ordinal";
pub const WIDTH: &str = "trove:width";
pub const HEIGHT: &str = "trove:height";
pub const DURATION_MS: &str = "trove:duration_ms";
pub const RATING100: &str = "trove:rating100";
pub const VARIANT_KEY: &str = "trove:variant_key";
pub const IS_PREFERRED: &str = "trove:is_preferred";
pub const ALIASES_PROPERTY: &str = "trove:aliases";
pub const IS_PAID: &str = "trove:is_paid";
pub const VISIBILITY: &str = "trove:visibility";
pub const EXT_PROPERTY: &str = "trove:ext";
pub const SUMMARY_PROPERTY: &str = "trove:summary";
pub const BODY_FORMAT_PROPERTY: &str = "trove:body_format";
pub const USER_NOTE_PROPERTY: &str = "trove:user_note";
pub const LOCKED_FIELDS_PROPERTY: &str = "trove:locked_fields";
pub const MOVED_FROM_BINDINGS_PROPERTY: &str = "trove:moved_from_bindings";
pub const DATE_FACTS: &str = "trove:date_facts";
pub const PRESENTATION_FACTS: &str = "trove:presentation_facts";

// Media analysis and similarity CRDT contract constants.
pub use super::schema::{
    MEDIA_SIMILARITY_SCHEMA_ID, MEDIA_SIMILARITY_SCHEMA_V2_ID, MEDIA_SIMILARITY_SCHEMA_V3_ID,
};
pub use super::{
    SIMILARITY_CANONICALIZE_NAMESPACE, SIMILARITY_CANONICALIZE_TYPE, SIMILARITY_CLUSTER_NAMESPACE,
    SIMILARITY_CLUSTER_TYPE, SIMILARITY_IGNORE_NAMESPACE, SIMILARITY_IGNORE_TYPE,
    SIMILARITY_MEMBER_RELATION,
};

// Per-file (`trove:file`) media analysis properties (intentionally outside view HYDRATION_PATHS).
pub const MEDIA_ANALYZED_HASH: &str = "trove:media:analyzed_hash";
pub const MEDIA_ANALYSIS_VERSION: &str = "trove:media:analysis_version";
pub const MEDIA_FP_ALGO: &str = "trove:media:fp_algo";
pub const MEDIA_FP_DIGEST: &str = "trove:media:fp_digest";
pub const MEDIA_PDQ_HEX: &str = "trove:media:pdq_hex";
pub const MEDIA_VPDQ_SUMMARY: &str = "trove:media:vpdq_summary";
pub const MEDIA_CLARITY_SCORE: &str = "trove:media:clarity_score";
pub const MEDIA_CLARITY_GRADE: &str = "trove:media:clarity_grade";
pub const MEDIA_CLARITY_FLAGS: &str = "trove:media:clarity_flags";
pub const MEDIA_EFFECTIVE_RESOLUTION: &str = "trove:media:effective_resolution";
pub const MEDIA_CODEC: &str = "trove:media:codec";
pub const MEDIA_BITRATE_BPS: &str = "trove:media:bitrate_bps";
pub const MEDIA_FPS_MILLI: &str = "trove:media:fps_milli";

// Per-cluster (`trove:similarity_cluster`) and per-edge (`trove:similarity_member`) properties.
pub const SIM_TIER: &str = "trove:sim:tier";
pub const SIM_MEDIA_KIND: &str = "trove:sim:media_kind";
pub const SIM_CLUSTER_KEY: &str = "trove:sim:cluster_key";
pub const SIM_CLUSTER_NUM: &str = "trove:sim:cluster_num";
pub const SIM_MEMBER_COUNT: &str = "trove:sim:member_count";
pub const SIM_ALGO_VERSION: &str = "trove:sim:algo_version";
pub const SIM_RANK: &str = "trove:sim:rank";
pub const SIM_SORT_ORDINAL: &str = "trove:sim:sort_ordinal";
pub const SIM_CLARITY_SCORE: &str = "trove:sim:clarity_score";
pub const SIM_CLARITY_GRADE: &str = "trove:sim:clarity_grade";
pub const SIM_EFFECTIVE_RESOLUTION: &str = "trove:sim:effective_resolution";
pub const SIM_SIMILARITY_BPS: &str = "trove:sim:similarity_bps";
pub const SIM_OVERLAP_MS: &str = "trove:sim:overlap_ms";
pub const SIM_MATCH_NOTE: &str = "trove:sim:match_note";
pub const SIM_RECLAIMABLE_BYTES: &str = "trove:sim:reclaimable_bytes";
pub const SIM_SAVINGS_BAND: &str = "trove:sim:savings_band";
pub const SIM_IGNORE_SIGNATURE: &str = "trove:sim:ignore_signature";
pub const SIM_IGNORED_AT_MS: &str = "trove:sim:ignored_at_ms";
pub const SIM_CANONICALIZE_ID: &str = "trove:sim:canonicalize_id";
pub const SIM_CANONICALIZE_KEEP_FILE: &str = "trove:sim:keep_file_id";
pub const SIM_CANONICALIZE_UNDONE: &str = "trove:sim:undone";
pub const SIM_CANONICALIZE_CREATED_AT_MS: &str = "trove:sim:created_at_ms";
pub const SIM_CANONICALIZE_RECEIPT: &str = "trove:sim:receipt_json";

// Fixed similarity tier directory keys for `trove:similar_media`.
pub const SIM_TIER_EXACT: &str = "01-exact";
pub const SIM_TIER_HIGH_SIMILAR: &str = "02-high-similar";
pub const SIM_TIER_CLIP_OVERLAP: &str = "03-clip-overlap";
pub const SIM_TIER_EDIT_MATCH: &str = "04-edit-match";
pub const SIM_TIERS: [&str; 4] = [
    SIM_TIER_EXACT,
    SIM_TIER_HIGH_SIMILAR,
    SIM_TIER_CLIP_OVERLAP,
    SIM_TIER_EDIT_MATCH,
];

// Fixed reclaimable-savings band directory keys (largest savings first).
pub const SIM_SAVINGS_2GB_PLUS: &str = "01-2GB+";
pub const SIM_SAVINGS_500MB_2GB: &str = "02-500MB-2GB";
pub const SIM_SAVINGS_200MB_500MB: &str = "03-200MB-500MB";
pub const SIM_SAVINGS_50MB_200MB: &str = "04-50MB-200MB";
pub const SIM_SAVINGS_UNDER_50MB: &str = "05-under-50MB";
pub const SIM_SAVINGS_BANDS: [&str; 5] = [
    SIM_SAVINGS_2GB_PLUS,
    SIM_SAVINGS_500MB_2GB,
    SIM_SAVINGS_200MB_500MB,
    SIM_SAVINGS_50MB_200MB,
    SIM_SAVINGS_UNDER_50MB,
];

/// Map a cluster's reclaimable duplicate byte count into its fixed descending savings band.
pub fn sim_savings_band(reclaimable_bytes: u64) -> &'static str {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    if reclaimable_bytes >= 2 * GIB {
        SIM_SAVINGS_2GB_PLUS
    } else if reclaimable_bytes >= 500 * MIB {
        SIM_SAVINGS_500MB_2GB
    } else if reclaimable_bytes >= 200 * MIB {
        SIM_SAVINGS_200MB_500MB
    } else if reclaimable_bytes >= 50 * MIB {
        SIM_SAVINGS_50MB_200MB
    } else {
        SIM_SAVINGS_UNDER_50MB
    }
}

/// Deterministic lowercase BLAKE3 signature identifying an ignored `(tier, cas_hashes)` set.
pub fn sim_ignore_signature<S: AsRef<str>>(
    tier: &str,
    cas_hashes: impl IntoIterator<Item = S>,
) -> String {
    let unique: std::collections::BTreeSet<String> = cas_hashes
        .into_iter()
        .map(|h| h.as_ref().trim().to_ascii_lowercase())
        .filter(|h| !h.is_empty())
        .collect();
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"ignore:v1:");
    hasher.update(tier.trim().as_bytes());
    for hash in &unique {
        hasher.update(b":");
        hasher.update(hash.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

/// Allowed `trove:body_format` values (lowercase ASCII format identifiers).
pub const ALLOWED_BODY_FORMATS: &[&str] =
    &["plain", "markdown", "html", "bbcode", "richtext", "json"];

/// Allowlisted top-level field names permitted in CRDT `properties["trove:locked_fields"]`.
/// Sub-key locks of the form `"ext.<key>"` are also permitted for safe non-secret keys.
pub const ALLOWED_LOCKED_FIELDS: &[&str] = &[
    "title",
    "summary",
    "body",
    "body_format",
    "published_at",
    "source_url",
    "source_host",
    "collection",
    "is_paid",
    "visibility",
    "authors",
    "tags",
    "aliases",
    "rating100",
    "user_note",
    "ext",
];

/// Hard cap on the number of entries stored in `properties["trove:locked_fields"]`.
pub const MAX_LOCKED_FIELDS: usize = 128;

/// Default variant key when a provider publishes a single representation.
pub const DEFAULT_VARIANT_KEY: &str = "original";
/// Hard serialized byte cap for `properties["trove:ext"]` (4 KiB).
pub const MAX_EXT_BYTES: usize = 4 * 1024;
/// Maximum JSON nesting depth allowed in `properties["trove:ext"]` and public maps.
pub const MAX_EXT_DEPTH: usize = 16;
/// Inline `trove:summary` byte cap (2 KiB). Longer text spills lazily to `trove:work_body`.
pub const MAX_SUMMARY_BYTES: usize = 2 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeField {
    ContentCreated,
    Published,
    ContentModified,
    FilesystemBirth,
    FilesystemMtime,
    SiteObserved,
    FirstImport,
    LatestImport,
    BindingImported,
    TroveMigrated,
    RecordModified,
}

impl TimeField {
    pub const ALL: [Self; 11] = [
        Self::ContentCreated,
        Self::Published,
        Self::ContentModified,
        Self::FilesystemBirth,
        Self::FilesystemMtime,
        Self::SiteObserved,
        Self::FirstImport,
        Self::LatestImport,
        Self::BindingImported,
        Self::TroveMigrated,
        Self::RecordModified,
    ];

    pub const fn property(self) -> &'static str {
        match self {
            Self::ContentCreated => "trove:time:content_created_ms",
            Self::Published => "trove:time:published_ms",
            Self::ContentModified => "trove:time:content_modified_ms",
            Self::FilesystemBirth => "trove:time:filesystem_birth_ms",
            Self::FilesystemMtime => "trove:time:filesystem_mtime_ms",
            Self::SiteObserved => "trove:time:site_observed_ms",
            Self::FirstImport => "trove:time:first_import_ms",
            Self::LatestImport => "trove:time:latest_import_ms",
            Self::BindingImported => "trove:time:binding_imported_ms",
            Self::TroveMigrated => "trove:time:trove_migrated_ms",
            Self::RecordModified => "trove:time:record_modified_ms",
        }
    }

    pub const fn civil_property(self) -> &'static str {
        match self {
            Self::ContentCreated => "trove:date:content_created_day",
            Self::Published => "trove:date:published_day",
            Self::ContentModified => "trove:date:content_modified_day",
            Self::FilesystemBirth => "trove:date:filesystem_birth_day",
            Self::FilesystemMtime => "trove:date:filesystem_mtime_day",
            Self::SiteObserved => "trove:date:site_observed_day",
            Self::FirstImport => "trove:date:first_import_day",
            Self::LatestImport => "trove:date:latest_import_day",
            Self::BindingImported => "trove:date:binding_imported_day",
            Self::TroveMigrated => "trove:date:trove_migrated_day",
            Self::RecordModified => "trove:date:record_modified_day",
        }
    }
}

/// A stable source row key and an exact field/JSON pointer within that row.
/// This address is evidence, not an Item-only schema Ref.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactOrigin {
    pub source_key: String,
    pub field: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum TimeInput {
    Text(String),
    EpochMilliseconds(i64),
    EpochNanoseconds(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TimePrecision {
    Unknown,
    Day,
    Minute,
    Second,
    Fraction { digits: u8 },
}

/// Fixed source offsets are explicit evidence. Named-zone resolution belongs to
/// the caller with its pinned timezone database; no host-local lookup occurs here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceOffset {
    pub seconds: i32,
    pub basis: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ZoneOrigin {
    Unknown,
    ExplicitOffset { seconds: i32 },
    SourceOffset { seconds: i32, basis: String },
    Epoch,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalComponents {
    pub year: i32,
    pub month: u32,
    pub day: u32,
    pub hour: u32,
    pub minute: u32,
    pub second: u32,
    pub nanosecond: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TimeValue {
    Instant { utc_ms: i64 },
    CivilDate { year: i32, month: u32, day: u32 },
    LocalDateTime { components: LocalComponents },
    Unknown { reason: UnknownTime },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTime {
    Missing,
    Invalid,
    UnsupportedLeapSecond,
    InvalidSourceOffset,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeFact {
    pub field: TimeField,
    pub raw: Option<TimeInput>,
    pub source_record: FactOrigin,
    pub import_event_id: Option<String>,
    pub precision: TimePrecision,
    pub zone_origin: ZoneOrigin,
    pub value: TimeValue,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceFacts {
    pub provider: Option<String>,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderTagIdentity {
    pub provider: String,
    pub namespace: String,
    pub normalized_name: String,
}

impl ProviderTagIdentity {
    pub fn key(&self) -> Result<String, ConnectError> {
        super::nonempty(&self.provider, 1024, "provider tag provider")?;
        // Empty namespace is a real namespace, not an absent component.
        if self.namespace.len() > 1024 || self.namespace.contains('\0') {
            return Err(ConnectError::invalid_argument(
                "invalid provider tag namespace",
            ));
        }
        super::nonempty(&self.normalized_name, 4096, "provider tag name")?;
        serde_json::to_string(&(&self.provider, &self.namespace, &self.normalized_name))
            .map_err(|_| ConnectError::invalid_argument("invalid provider tag identity"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagAssertionFacts {
    pub concept_ref: String,
    pub scope_ref: Option<String>,
    pub provider_tag_ref: Option<String>,
    pub source: SourceFacts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Video,
    Image,
    ImageSet,
    Audio,
    Archive,
    Document,
    File,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaRole {
    Primary,
    Attachment,
    Ugoira,
    Subtitle,
    Cover,
    Thumbnail,
    Preview,
    Metadata,
    Appledouble,
    Sidecar,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MimeObservation {
    pub raw: String,
    pub source_record: FactOrigin,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PresentationFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_relative_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant_ref: Option<String>,
    /// Stable source binding identity, never a CAS hash or fabricated Item UUID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_key: Option<String>,
    /// Absent when no unique binding-to-artifact_source association is proven.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_source_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_kind: Option<String>,
    pub mime_observations: Vec<MimeObservation>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaFacts {
    pub kind: MediaKind,
    pub mime: Option<String>,
    pub role: MediaRole,
    pub display_unit_ref: Option<String>,
    pub page_ordinal: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Facts {
    pub source: Option<SourceFacts>,
    pub times: Vec<TimeFact>,
    pub tag: Option<TagAssertionFacts>,
    pub provider_tag: Option<ProviderTagIdentity>,
    pub media: Option<MediaFacts>,
    pub presentation: Option<PresentationFacts>,
}

pub(super) fn canonical_ref(value: &str) -> Result<(), ConnectError> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value) {
        Ok(())
    } else {
        Err(ConnectError::invalid_argument(
            "fact reference requires a canonical UUID",
        ))
    }
}

/// One owner, one source and at most one fact per time field. The raw packages
/// have no recursive value index; instants and civil dates use distinct integer keys.
pub fn fact_properties(facts: &Facts) -> Result<ItemProperties, ConnectError> {
    let mut out = ItemProperties::new();
    let source = facts
        .source
        .as_ref()
        .or(facts.tag.as_ref().map(|tag| &tag.source));
    if let (Some(source), Some(tag)) = (&facts.source, &facts.tag)
        && *source != tag.source
    {
        return Err(ConnectError::invalid_argument("mixed assertion sources"));
    }
    if let Some(source) = source {
        super::nonempty(&source.key, 8192, "source key")?;
        out.insert(SOURCE_KEY.into(), source.key.clone().into());
        if let Some(provider) = &source.provider {
            super::nonempty(provider, 1024, "source provider")?;
            out.insert(SOURCE_PROVIDER.into(), provider.clone().into());
        }
    }
    if let Some(tag) = &facts.tag {
        canonical_ref(&tag.concept_ref)?;
        for (name, value) in [
            (TAG_SCOPE_REF, &tag.scope_ref),
            (PROVIDER_TAG_REF, &tag.provider_tag_ref),
        ] {
            if let Some(value) = value {
                canonical_ref(value)?;
                out.insert(name.into(), value.clone().into());
            }
        }
    }
    if let Some(tag) = &facts.provider_tag {
        out.insert(PROVIDER_TAG_KEY.into(), tag.key()?.into());
    }
    let mut dates = BTreeMap::new();
    for time in &facts.times {
        if source.is_none_or(|source| source.key != time.source_record.source_key)
            || dates.insert(time.field, time).is_some()
        {
            return Err(ConnectError::invalid_argument(
                "duplicate or unrelated date fact",
            ));
        }
        match time.value {
            TimeValue::Instant { utc_ms } => {
                out.insert(time.field.property().into(), utc_ms.into());
            }
            TimeValue::CivilDate { year, month, day } => {
                let ordinal = super::normalize::civil_day(year, month, day)
                    .ok_or_else(|| ConnectError::invalid_argument("invalid civil date fact"))?;
                out.insert(time.field.civil_property().into(), ordinal.into());
            }
            TimeValue::Unknown { .. } | TimeValue::LocalDateTime { .. } => {}
        }
    }
    if !dates.is_empty() {
        out.insert(
            DATE_FACTS.into(),
            serde_json::to_value(dates)
                .map_err(|_| ConnectError::invalid_argument("invalid date facts"))?,
        );
    }
    if let Some(media) = &facts.media {
        out.insert(
            MEDIA_KIND.into(),
            serde_json::to_value(media.kind)
                .map_err(|_| ConnectError::invalid_argument("invalid media kind"))?,
        );
        out.insert(
            MEDIA_ROLE.into(),
            serde_json::to_value(media.role)
                .map_err(|_| ConnectError::invalid_argument("invalid media role"))?,
        );
        if let Some(mime) = &media.mime {
            out.insert(MEDIA_MIME.into(), mime.clone().into());
        }
        if let Some(unit) = &media.display_unit_ref {
            canonical_ref(unit)?;
            out.insert(DISPLAY_UNIT_REF.into(), unit.clone().into());
        }
        if let Some(ordinal) = media.page_ordinal {
            out.insert(PAGE_ORDINAL.into(), ordinal.into());
        }
    }
    if let Some(presentation) = &facts.presentation {
        for reference in [
            &presentation.work_ref,
            &presentation.artifact_ref,
            &presentation.variant_ref,
        ]
        .into_iter()
        .flatten()
        {
            canonical_ref(reference)?;
        }
        out.insert(
            PRESENTATION_FACTS.into(),
            serde_json::to_value(presentation)
                .map_err(|_| ConnectError::invalid_argument("invalid presentation facts"))?,
        );
    }
    Ok(out)
}

/// Replace the complete typed fact set of one owner through EditProperties or
/// EditEdgeProperties. Missing projections are deleted in the same command, so
/// changing Instant/CivilDate/Unknown cannot leave a stale comparable key behind.
/// Unrelated properties (including provenance and full source records) remain.
pub fn fact_property_mutations(
    facts: &Facts,
) -> Result<Vec<weft_core::items::ItemPropertyMutation>, ConnectError> {
    use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
    let properties = fact_properties(facts)?;
    let names = [
        TAG_SCOPE_REF,
        PROVIDER_TAG_REF,
        PROVIDER_TAG_KEY,
        SOURCE_PROVIDER,
        SOURCE_KEY,
        MEDIA_KIND,
        MEDIA_MIME,
        MEDIA_ROLE,
        DISPLAY_UNIT_REF,
        PAGE_ORDINAL,
        DATE_FACTS,
        PRESENTATION_FACTS,
    ];
    let mut mutations = names
        .into_iter()
        .chain(
            TimeField::ALL
                .into_iter()
                .flat_map(|field| [field.property(), field.civil_property()]),
        )
        .filter(|name| !properties.contains_key(*name))
        .map(|name| ItemPropertyMutation::MapDelete {
            path: Vec::new(),
            key: name.into(),
        })
        .collect::<Vec<_>>();
    mutations.extend(
        properties
            .into_iter()
            .map(|(key, value)| ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key,
                value: ItemPropertyValue::Atomic(value),
            }),
    );
    Ok(mutations)
}

/// Validate a canonical public `http`/`https` URL and reject credential-bearing,
/// userinfo-bearing, IP-bearing signed path, expiring-signature download URLs,
/// multi-layer percent-encoded secrets, or embedded local paths.
///
/// Shared across live catalog projection, historical `native_import`, and public
/// property/text validation.
pub fn validate_public_url(raw: &str, field: &str) -> Result<(), ConnectError> {
    validate_public_url_at_depth(raw, field, 0, false)
}

const MAX_PERCENT_DECODE_LAYERS: usize = 4;
const MAX_NESTED_URL_VALIDATION_DEPTH: usize = 3;

/// Strictly validate a URL that will be durably persisted in a secret-free capture
/// replay specification. Fails closed on fragments, >4-layer nested percent-encoding,
/// or any query/path/nested credential parameter that cannot be proven strictly public.
pub fn validate_replay_public_url(raw: &str, field: &str) -> Result<(), ConnectError> {
    validate_public_url_at_depth(raw, field, 0, true)?;
    let parsed = url::Url::parse(raw)
        .map_err(|_| ConnectError::invalid_argument(format!("invalid {field}")))?;
    if parsed.fragment().is_some() {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain a URL fragment"
        )));
    }
    Ok(())
}

/// Strictly validate text or an allowlisted non-URL header value that will be
/// durably persisted in a secret-free capture replay specification.
pub fn validate_replay_public_text(text: &str, field: &str) -> Result<(), ConnectError> {
    validate_public_text_inner(text, field, true)
}

fn validate_public_url_at_depth(
    raw: &str,
    field: &str,
    depth: usize,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    if depth > MAX_NESTED_URL_VALIDATION_DEPTH {
        return Err(ConnectError::invalid_argument(format!(
            "{field} exceeds maximum nested URL validation depth"
        )));
    }
    super::nonempty(raw, 4096, field)?;
    let parsed = url::Url::parse(raw)
        .map_err(|_| ConnectError::invalid_argument(format!("invalid {field}")))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must be a public http(s) URL without credentials"
        )));
    }

    let mut has_expiry_param = false;
    let mut has_signing_pair_param = false;

    let mut inspect_query_pair = |raw_key: &str, raw_val: &str| -> Result<(), ConnectError> {
        let (key_layers, key_nul, key_truncated) = bounded_percent_decode_layers(raw_key, true);
        let (val_layers, val_nul, val_truncated) = bounded_percent_decode_layers(raw_val, true);
        if key_nul || val_nul {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain encoded NUL bytes"
            )));
        }
        if strict_replay && (key_truncated || val_truncated) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} exceeds bounded percent-encoding depth"
            )));
        }
        for key_layer in &key_layers {
            let lower = key_layer.trim().to_ascii_lowercase();
            if is_forbidden_url_query_key(&lower) {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credentials or signed query parameters"
                )));
            }
            if is_expiry_query_key(&lower) {
                has_expiry_param = true;
            }
            if is_signing_pair_query_key(&lower) {
                has_signing_pair_param = true;
            }
            if contains_jwt(key_layer)
                || contains_bearer_token(key_layer)
                || contains_credential_header(key_layer)
                || contains_embedded_local_path_raw(key_layer)
            {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credentials or local paths in query keys"
                )));
            }
        }
        for val_layer in &val_layers {
            if contains_jwt(val_layer)
                || contains_bearer_token(val_layer)
                || contains_credential_header(val_layer)
            {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credential tokens in query values"
                )));
            }
            if contains_disallowed_scheme(val_layer)
                || contains_embedded_local_path_in_prose(val_layer)
            {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain private URLs or local paths in query values"
                )));
            }
            validate_inline_urls_single_layer(val_layer, field, depth + 1, strict_replay)?;
            validate_nested_query_or_json(val_layer, field, depth + 1, strict_replay)?;
        }
        Ok(())
    };

    for (key, value) in parsed.query_pairs() {
        inspect_query_pair(&key, &value)?;
    }
    if let Some(raw_query) = parsed.query() {
        let (query_layers, query_nul, query_truncated) =
            bounded_percent_decode_layers(raw_query, false);
        if query_nul {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain encoded NUL bytes"
            )));
        }
        if strict_replay && query_truncated {
            return Err(ConnectError::invalid_argument(format!(
                "{field} exceeds bounded percent-encoding depth in query"
            )));
        }
        for layer in &query_layers {
            for pair in layer.split(['&', ';']) {
                if pair.is_empty() {
                    continue;
                }
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                inspect_query_pair(k, v)?;
            }
        }
    }
    let (path_layers, path_nul, path_truncated) =
        bounded_percent_decode_layers(parsed.path(), false);
    if path_nul {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain encoded NUL bytes in path"
        )));
    }
    if strict_replay && path_truncated {
        return Err(ConnectError::invalid_argument(format!(
            "{field} exceeds bounded percent-encoding depth in path"
        )));
    }
    for path_layer in &path_layers {
        let path_lower = path_layer.to_ascii_lowercase();
        for pattern in [
            "~hmac=",
            "~exp=",
            "token=",
            "expires=",
            "signature=",
            "x-amz-signature=",
            "auth_key=",
            "hdnea=",
            "hdnts=",
        ] {
            if path_lower.contains(pattern) {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain signed CDN path tokens"
                )));
            }
        }
        if let Some((_, embedded_query)) = path_layer.split_once('?') {
            for pair in embedded_query.split(['&', ';']) {
                if pair.is_empty() {
                    continue;
                }
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                inspect_query_pair(k, v)?;
            }
        }
        for token in path_layer.split(['/', ';', ',', '~', '&']) {
            if let Some((k, v)) = token.split_once('=')
                && !k.is_empty()
            {
                let key_lower = k.trim().to_ascii_lowercase();
                if is_forbidden_url_query_key(&key_lower) {
                    return Err(ConnectError::invalid_argument(format!(
                        "{field} must not contain credential path parameters"
                    )));
                }
                if strict_replay {
                    validate_nested_query_or_json(v, field, depth + 1, true)?;
                }
            }
        }
        if contains_jwt(path_layer)
            || contains_bearer_token(path_layer)
            || contains_credential_header(path_layer)
        {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain credentials in URL path"
            )));
        }
        if contains_disallowed_scheme(path_layer)
            || contains_local_filesystem_path_in_url_path(path_layer)
        {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain private or local filesystem paths in URL path"
            )));
        }
        let mut path_has_key_seg = false;
        let mut path_has_ip_or_exp_seg = false;
        for segment in path_lower.split('/') {
            if segment.starts_with("key=") && segment.len() > 4 {
                path_has_key_seg = true;
            }
            if let Some(val) = segment
                .strip_prefix("data=")
                .or_else(|| segment.strip_prefix("ip="))
                .or_else(|| segment.strip_prefix("client_ip="))
                && (val.parse::<std::net::IpAddr>().is_ok() || contains_ipv4_literal(val))
            {
                path_has_ip_or_exp_seg = true;
            }
            if segment.starts_with("exp=")
                || segment.starts_with("expire=")
                || segment.starts_with("ttl=")
            {
                path_has_ip_or_exp_seg = true;
            }
        }
        if path_has_key_seg && path_has_ip_or_exp_seg {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain IP-bound or expiring signed path tokens"
            )));
        }
    }
    if has_expiry_param && has_signing_pair_param {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain expiring signed download parameters"
        )));
    }

    if let Some(fragment) = parsed.fragment() {
        let (frag_layers, frag_nul, frag_truncated) =
            bounded_percent_decode_layers(fragment, false);
        if frag_nul {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain encoded NUL bytes in fragment"
            )));
        }
        if strict_replay && frag_truncated {
            return Err(ConnectError::invalid_argument(format!(
                "{field} exceeds bounded percent-encoding depth in fragment"
            )));
        }
        for frag_layer in &frag_layers {
            let frag_lower = frag_layer.to_ascii_lowercase();
            for pattern in [
                "access_token=",
                "refresh_token=",
                "id_token=",
                "token=",
                "signature=",
                "cookie=",
                "auth_key=",
                "session=",
                "jwt=",
                "authorization=",
                "secret=",
            ] {
                if frag_lower.contains(pattern) {
                    return Err(ConnectError::invalid_argument(format!(
                        "{field} must not contain credential fragments"
                    )));
                }
            }
            for pair in frag_layer.split(['&', ';']) {
                if let Some((k, v)) = pair.split_once('=')
                    && !k.is_empty()
                {
                    let key_lower = k.trim().to_ascii_lowercase();
                    if is_forbidden_url_query_key(&key_lower) {
                        return Err(ConnectError::invalid_argument(format!(
                            "{field} must not contain credential fragments"
                        )));
                    }
                    validate_nested_query_or_json(v, field, depth + 1, strict_replay)?;
                }
            }
            if contains_jwt(frag_layer)
                || contains_bearer_token(frag_layer)
                || contains_credential_header(frag_layer)
            {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credential or JWT fragments"
                )));
            }
            if contains_disallowed_scheme(frag_layer)
                || contains_embedded_local_path_in_prose(frag_layer)
            {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain private URLs or local paths in fragment"
                )));
            }
            validate_inline_urls_single_layer(frag_layer, field, depth + 1, strict_replay)?;
        }
    }
    Ok(())
}

fn has_nested_query_or_json_structure(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    (trimmed.starts_with("//") && trimmed.len() > 2)
        || trimmed.contains('?')
        || trimmed.contains('=')
        || (trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']'))
        || (trimmed.contains('{') && trimmed.contains(':'))
}

fn validate_nested_query_or_json(
    value: &str,
    field: &str,
    depth: usize,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    if !has_nested_query_or_json_structure(value) && !(strict_replay && value.contains(':')) {
        return Ok(());
    }
    if depth > MAX_NESTED_URL_VALIDATION_DEPTH {
        if strict_replay {
            return Err(ConnectError::invalid_argument(format!(
                "{field} exceeds maximum nested validation depth"
            )));
        }
        return Ok(());
    }
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.starts_with("//") && trimmed.len() > 2 {
        let synthetic = format!("https:{trimmed}");
        validate_public_url_at_depth(&synthetic, field, depth, strict_replay)?;
    }
    if let Some((_, query_part)) = trimmed.split_once('?') {
        let query_part = query_part.split('#').next().unwrap_or(query_part);
        validate_embedded_kv_query(query_part, field, depth, strict_replay)?;
    } else if trimmed.contains('=')
        && (trimmed.contains('&') || trimmed.contains(';') || strict_replay)
    {
        validate_embedded_kv_query(trimmed, field, depth, strict_replay)?;
    }
    if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        && let Ok(parsed_json) = serde_json::from_str::<Value>(trimmed)
    {
        validate_nested_json_value(&parsed_json, field, depth, strict_replay)?;
    }
    if strict_replay && trimmed.contains(':') {
        let in_braces = trimmed.contains('{');
        for part in trimmed.split([',', '{', '}', '[', ']']) {
            if let Some((raw_k, raw_v)) = part.split_once(':') {
                let raw_trimmed = raw_k.trim();
                let quoted = (raw_trimmed.starts_with('"') && raw_trimmed.ends_with('"'))
                    || (raw_trimmed.starts_with('\'') && raw_trimmed.ends_with('\''));
                if !quoted && !in_braces {
                    continue;
                }
                let candidate_key = raw_trimmed.trim_matches(|ch: char| matches!(ch, '"' | '\''));
                if !candidate_key.is_empty()
                    && !candidate_key.contains(char::is_whitespace)
                    && is_forbidden_url_query_key(&candidate_key.to_ascii_lowercase())
                {
                    return Err(ConnectError::invalid_argument(format!(
                        "{field} must not contain credential key-value pairs"
                    )));
                }
                let val_trimmed = raw_v
                    .trim()
                    .trim_matches(|ch: char| matches!(ch, '"' | '\''));
                if has_nested_query_or_json_structure(val_trimmed) {
                    validate_nested_query_or_json(val_trimmed, field, depth + 1, strict_replay)?;
                }
            }
        }
    }
    Ok(())
}

fn validate_embedded_kv_query(
    raw_query: &str,
    field: &str,
    depth: usize,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    if depth > MAX_NESTED_URL_VALIDATION_DEPTH {
        if strict_replay {
            return Err(ConnectError::invalid_argument(format!(
                "{field} exceeds maximum nested query validation depth"
            )));
        }
        return Ok(());
    }
    let mut has_expiry = false;
    let mut has_signing = false;
    for pair in raw_query.split(['&', ';']) {
        let Some((raw_k, raw_v)) = pair.split_once('=') else {
            continue;
        };
        let raw_k = raw_k.trim();
        if raw_k.is_empty() {
            continue;
        }
        let (k_layers, k_nul, k_trunc) = bounded_percent_decode_layers(raw_k, true);
        let (v_layers, v_nul, v_trunc) = bounded_percent_decode_layers(raw_v, true);
        if k_nul || v_nul {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain encoded NUL bytes in nested query"
            )));
        }
        if strict_replay && (k_trunc || v_trunc) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} exceeds bounded percent-encoding depth in nested query"
            )));
        }
        for kl in &k_layers {
            let lower = kl.trim().to_ascii_lowercase();
            if is_forbidden_url_query_key(&lower) {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credentials in nested query parameters"
                )));
            }
            if is_expiry_query_key(&lower) {
                has_expiry = true;
            }
            if is_signing_pair_query_key(&lower) {
                has_signing = true;
            }
        }
        for vl in &v_layers {
            if contains_jwt(vl) || contains_bearer_token(vl) || contains_credential_header(vl) {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credentials in nested query values"
                )));
            }
            validate_inline_urls_single_layer(vl, field, depth + 1, strict_replay)?;
            if has_nested_query_or_json_structure(vl) {
                validate_nested_query_or_json(vl, field, depth + 1, strict_replay)?;
            }
        }
    }
    if has_expiry && has_signing {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain expiring signed parameters in nested query"
        )));
    }
    Ok(())
}

fn validate_nested_json_value(
    value: &Value,
    field: &str,
    depth: usize,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    let max_depth = if strict_replay {
        MAX_NESTED_URL_VALIDATION_DEPTH
    } else {
        MAX_NESTED_URL_VALIDATION_DEPTH + 4
    };
    if depth > max_depth {
        return Err(ConnectError::invalid_argument(format!(
            "{field} nested JSON exceeds maximum depth"
        )));
    }
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
        Value::String(s) => {
            if has_any_url_scheme_prefix(s.trim()) {
                validate_public_url_at_depth(s.trim(), field, depth + 1, strict_replay)
            } else {
                validate_public_text_at_depth(s, field, depth + 1, strict_replay)
            }
        }
        Value::Array(items) => {
            for item in items {
                validate_nested_json_value(item, field, depth + 1, strict_replay)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for (k, v) in map {
                if is_forbidden_secret_key(k) || is_forbidden_url_query_key(&k.to_ascii_lowercase())
                {
                    return Err(ConnectError::invalid_argument(format!(
                        "{field} must not contain credential keys in nested JSON"
                    )));
                }
                validate_nested_json_value(v, field, depth + 1, strict_replay)?;
            }
            Ok(())
        }
    }
}

fn is_forbidden_normalized_url_key(norm: &str) -> bool {
    if norm.is_empty() {
        return false;
    }
    matches!(
        norm,
        "signature"
            | "sig"
            | "keypairid"
            | "policy"
            | "xamzsignature"
            | "xamzcredential"
            | "xamzsecuritytoken"
            | "xamzexpires"
            | "xgoogsignature"
            | "xgoogcredential"
            | "xosssignature"
            | "xsignature"
            | "xtoken"
            | "xauthtoken"
            | "xaccesstoken"
            | "xapikey"
            | "xsecret"
            | "authkey"
            | "accesskey"
            | "accesskeyid"
            | "accesstoken"
            | "refreshtoken"
            | "idtoken"
            | "authtoken"
            | "bearertoken"
            | "sessiontoken"
            | "csrftoken"
            | "xsrftoken"
            | "oauthtoken"
            | "globalfiletoken"
            | "filetoken"
            | "downloadtoken"
            | "captchatoken"
            | "token"
            | "cookie"
            | "cookies"
            | "setcookie"
            | "expires"
            | "session"
            | "sessionid"
            | "phpsessid"
            | "jsessionid"
            | "auth"
            | "authorization"
            | "proxyauthorization"
            | "apikey"
            | "secret"
            | "secretkey"
            | "privatekey"
            | "signingkey"
            | "clientsecret"
            | "appsecret"
            | "password"
            | "passwd"
            | "pwd"
            | "passphrase"
            | "credential"
            | "credentials"
            | "jwt"
            | "bearer"
            | "hmac"
            | "hdnea"
            | "hdnts"
            | "cfchltk"
            | "cfchlrtk"
            | "cfchlftk"
            | "clientip"
            | "ipaddress"
            | "remoteip"
            | "xforwardedfor"
            | "xrealip"
    ) || norm.ends_with("token")
        || norm.ends_with("secret")
        || norm.ends_with("signature")
        || norm.ends_with("apikey")
        || norm.ends_with("authkey")
        || norm.ends_with("accesskey")
        || norm.ends_with("privatekey")
        || norm.ends_with("signingkey")
        || norm.ends_with("secretkey")
        || norm.ends_with("password")
        || norm.ends_with("passwd")
        || norm.ends_with("passphrase")
        || norm.ends_with("cookie")
        || norm.ends_with("cookies")
        || norm.ends_with("credential")
        || norm.ends_with("credentials")
        || norm.ends_with("sessionid")
        || norm.ends_with("sessid")
        || norm.ends_with("authorization")
}

fn is_forbidden_url_query_key(lower: &str) -> bool {
    let whole: String = lower
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect();
    if is_forbidden_normalized_url_key(&whole) {
        return true;
    }
    for segment in lower.split(['.', '[', ']', ':', '/']) {
        let seg_norm: String = segment
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric())
            .collect();
        if is_forbidden_normalized_url_key(&seg_norm) {
            return true;
        }
    }
    false
}

fn is_expiry_query_key(lower: &str) -> bool {
    let norm: String = lower
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect();
    matches!(
        norm.as_str(),
        "exp"
            | "expire"
            | "expireat"
            | "expiresat"
            | "e"
            | "ttl"
            | "validto"
            | "validuntil"
            | "deadline"
            | "ts"
            | "t"
    )
}

fn is_signing_pair_query_key(lower: &str) -> bool {
    let norm: String = lower
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect();
    matches!(
        norm.as_str(),
        "key"
            | "hash"
            | "h"
            | "sign"
            | "s"
            | "k"
            | "st"
            | "hmac"
            | "md5"
            | "digest"
            | "verify"
            | "sec"
            | "mac"
    )
}

/// Validate public text (`title`, `summary`, `work_body`, `user_note`, string values
/// inside `trove:ext`, etc.): rejects NUL bytes (raw or percent-encoded), embedded
/// absolute local filesystem paths (`/Users/...`, `/home/...`, `/var/...`, `/tmp/...`,
/// `C:\...`, `\\server\...`, `~/...`), inline private/signed/credentialed URLs
/// (including multi-layer percent-encoded variants), inline JWTs, and raw HTTP
/// authorization/cookie headers while preserving canonical public URLs and legitimate
/// private-library relative paths.
pub fn validate_public_text(text: &str, field: &str) -> Result<(), ConnectError> {
    validate_public_text_inner(text, field, false)
}

fn validate_public_text_inner(
    text: &str,
    field: &str,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    validate_public_text_at_depth(text, field, 0, strict_replay)
}

fn validate_public_text_at_depth(
    text: &str,
    field: &str,
    depth: usize,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    if text.contains('\0') {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain NUL bytes"
        )));
    }
    let (layers, saw_nul, truncated) = bounded_percent_decode_layers(text, false);
    if saw_nul {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain percent-encoded NUL bytes"
        )));
    }
    if strict_replay && truncated {
        return Err(ConnectError::invalid_argument(format!(
            "{field} exceeds bounded percent-encoding depth"
        )));
    }
    for layer in &layers {
        if contains_jwt(layer) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain embedded JWT tokens"
            )));
        }
        if contains_credential_header(layer) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain embedded HTTP authorization or cookie headers"
            )));
        }
        if strict_replay && contains_bearer_token(layer) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain embedded bearer tokens"
            )));
        }
        validate_inline_urls_single_layer(layer, field, depth, strict_replay)?;
        if strict_replay {
            for token in layer.split_whitespace() {
                let cleaned = token.trim_matches(|ch: char| {
                    matches!(
                        ch,
                        '"' | '\'' | '<' | '>' | '(' | ')' | '[' | ']' | '{' | '}' | '`'
                    )
                });
                validate_nested_query_or_json(cleaned, field, depth + 1, true)?;
            }
            validate_nested_query_or_json(layer, field, depth + 1, true)?;
        }
        if contains_embedded_local_path_in_prose(layer) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain embedded local filesystem paths"
            )));
        }
    }
    Ok(())
}

/// Validate `trove:body_format` against the strict allowlist of public body format identifiers.
pub fn validate_body_format(format: &str) -> Result<(), ConnectError> {
    if ALLOWED_BODY_FORMATS.contains(&format) {
        return Ok(());
    }
    Err(ConnectError::invalid_argument(format!(
        "unsupported body_format '{format}'"
    )))
}

/// Validate a single field name for CRDT `properties["trove:locked_fields"]`.
///
/// Accepts any exact name in `ALLOWED_LOCKED_FIELDS` or an `"ext.<key>"` sub-key
/// where `<key>` is non-empty ASCII (`[a-zA-Z0-9_.-]`, `<= 128` bytes) and not a
/// forbidden secret key.
pub fn validate_locked_field_name(field: &str) -> Result<(), ConnectError> {
    if ALLOWED_LOCKED_FIELDS.contains(&field) {
        return Ok(());
    }
    if let Some(subkey) = field.strip_prefix("ext.")
        && !subkey.is_empty()
        && subkey.len() <= 128
        && !subkey.starts_with('.')
        && !subkey.ends_with('.')
        && !subkey.contains("..")
        && subkey
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && !is_forbidden_secret_key(subkey)
    {
        return Ok(());
    }
    Err(ConnectError::invalid_argument(format!(
        "unsupported locked field name '{field}'"
    )))
}

/// Validate, deduplicate, and canonically sort a `trove:locked_fields` list.
pub fn validate_locked_fields(fields: &[String]) -> Result<Vec<String>, ConnectError> {
    let mut set = std::collections::BTreeSet::new();
    for field in fields {
        validate_locked_field_name(field)?;
        set.insert(field.clone());
    }
    if set.len() > MAX_LOCKED_FIELDS {
        return Err(ConnectError::invalid_argument(format!(
            "trove:locked_fields exceeds maximum of {MAX_LOCKED_FIELDS} entries"
        )));
    }
    Ok(set.into_iter().collect())
}

/// Read the active set of locked field names from an Item's properties.
pub fn read_locked_fields(item: &super::super::Item) -> std::collections::BTreeSet<String> {
    item.properties
        .get(LOCKED_FIELDS_PROPERTY)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .filter(|name| validate_locked_field_name(name).is_ok())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// Returns `true` when `field` (or its parent `"ext"` for `"ext.<subkey>"`) is locked.
pub fn is_field_locked(locked: &std::collections::BTreeSet<String>, field: &str) -> bool {
    if locked.contains(field) {
        return true;
    }
    if field.starts_with("ext.") && locked.contains("ext") {
        return true;
    }
    false
}

/// Validate a private-library relative path coordinate (`trove:source_rel_path` or
/// `trove:source_parent_dir`), running URL/scheme/credential/secret checks FIRST
/// and rejecting absolute Unix paths, Windows drive/UNC paths, `..` traversal
/// segments, backslashes, NUL, and control characters while preserving legitimate
/// nested relative paths.
pub fn validate_public_relative_path(
    raw: &str,
    allow_empty: bool,
    field: &str,
) -> Result<(), ConnectError> {
    if raw.is_empty() {
        if allow_empty {
            return Ok(());
        }
        return Err(ConnectError::invalid_argument(format!("invalid {field}")));
    }
    let trimmed = raw.trim();
    if has_any_url_scheme_prefix(trimmed) || raw.contains("://") || contains_disallowed_scheme(raw)
    {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must be a relative library path, not a URL"
        )));
    }
    validate_public_text(raw, field)?;
    if raw.contains('\0')
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
        || raw.starts_with('/')
        || (raw.len() >= 2 && raw.as_bytes()[0].is_ascii_alphabetic() && raw.as_bytes()[1] == b':')
    {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must be a relative library path"
        )));
    }
    for segment in raw.split('/') {
        if segment.is_empty() || matches!(segment, "." | "..") || segment.trim().is_empty() {
            return Err(ConnectError::invalid_argument(format!("invalid {field}")));
        }
    }
    Ok(())
}

/// Recursively validate a `trove:ext` map: checks key safety (blocking secret,
/// credential, cookie, header, device, and client-IP keys at every nesting level),
/// inline private/signed URLs inside strings/arrays/objects, recursion depth, and
/// the 4 KiB serialized byte budget.
pub fn validate_ext(ext: &Map<String, Value>) -> Result<(), ConnectError> {
    validate_public_map_recursive(ext, 0, "trove:ext")?;
    let bytes = serde_json::to_vec(ext)
        .map_err(|_| ConnectError::invalid_argument("invalid trove:ext payload"))?;
    if bytes.len() > MAX_EXT_BYTES {
        return Err(ConnectError::invalid_argument(
            "trove:ext exceeds 4 KiB limit",
        ));
    }
    Ok(())
}

/// Recursively validate all properties about to be stored on a public Catalog Item.
/// Preserves legitimate private-library relative paths while rejecting secrets,
/// credentialed/signed URLs, and disallowed nested `trove:ext` fields.
pub fn validate_public_properties(properties: &ItemProperties) -> Result<(), ConnectError> {
    for (key, value) in properties {
        validate_public_map_key(key, "catalog property key")?;
        match key.as_str() {
            EXT_PROPERTY => {
                let obj = value.as_object().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:ext must be a JSON object")
                })?;
                validate_ext(obj)?;
            }
            SOURCE_URL => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:source_url must be a string")
                })?;
                validate_public_url(raw, SOURCE_URL)?;
            }
            SUMMARY_PROPERTY => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:summary must be a string")
                })?;
                validate_public_text(raw, SUMMARY_PROPERTY)?;
            }
            BODY_FORMAT_PROPERTY => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:body_format must be a string")
                })?;
                validate_body_format(raw)?;
            }
            USER_NOTE_PROPERTY => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:user_note must be a string")
                })?;
                validate_public_text(raw, USER_NOTE_PROPERTY)?;
            }
            LOCKED_FIELDS_PROPERTY => {
                let arr = value.as_array().ok_or_else(|| {
                    ConnectError::invalid_argument(
                        "trove:locked_fields must be a JSON array of strings",
                    )
                })?;
                let mut names = Vec::with_capacity(arr.len());
                for entry in arr {
                    let name = entry.as_str().ok_or_else(|| {
                        ConnectError::invalid_argument(
                            "trove:locked_fields entries must be strings",
                        )
                    })?;
                    names.push(name.to_owned());
                }
                validate_locked_fields(&names)?;
            }
            SOURCE_ROOT_ID => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:source_root_id must be a string")
                })?;
                validate_public_root_id_value(raw, SOURCE_ROOT_ID)?;
            }
            SOURCE_REL_PATH => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:source_rel_path must be a string")
                })?;
                validate_public_relative_path(raw, false, SOURCE_REL_PATH)?;
            }
            SOURCE_PARENT_DIR => {
                let raw = value.as_str().ok_or_else(|| {
                    ConnectError::invalid_argument("trove:source_parent_dir must be a string")
                })?;
                validate_public_relative_path(raw, true, SOURCE_PARENT_DIR)?;
            }
            super::EXTERNAL_ID_PROPERTY | SOURCE_KEY | PROVIDER_TAG_KEY => {
                if let Some(raw) = value.as_str()
                    && raw.contains('\0')
                {
                    return Err(ConnectError::invalid_argument(format!(
                        "invalid {key} value"
                    )));
                }
            }
            _ => {
                validate_public_value_recursive(value, 0, key)?;
            }
        }
    }
    Ok(())
}

/// Validate a Catalog relation and its edge properties before writing to the graph.
///
/// Enforces:
/// - Targeted retirement of `Work -> File` (`trove:file`) and untyped `trove:related_to`
/// - Rejection of unregistered `trove:*` relations
/// - Required allowlisted `trove:relation_kind` on `trove:related_work` and `trove:related_artifact`
/// - Per-relation allowed edge property sets for all registered `trove:*` relations
/// - Full recursive privacy guard on all edge property values
pub fn validate_edge_properties(
    relation: &str,
    properties: &ItemProperties,
) -> Result<(), ConnectError> {
    if relation == super::WORK_FILE_RELATION {
        return Err(ConnectError::invalid_argument(
            "Work -> File relation trove:file is retired; use trove:has_artifact and trove:representation",
        ));
    }
    if relation == "trove:related_to" {
        return Err(ConnectError::invalid_argument(
            "untyped relation trove:related_to is retired; use trove:related_work or trove:related_artifact with trove:relation_kind",
        ));
    }
    if relation == super::RELATED_WORK_RELATION {
        let kind = properties
            .get(super::RELATION_KIND_PROPERTY)
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ConnectError::invalid_argument("trove:related_work requires trove:relation_kind")
            })?;
        if !super::ALLOWED_RELATED_WORK_KINDS.contains(&kind) {
            return Err(ConnectError::invalid_argument(format!(
                "unsupported trove:related_work relation_kind '{kind}'"
            )));
        }
    } else if relation == super::RELATED_ARTIFACT_RELATION {
        let kind = properties
            .get(super::RELATION_KIND_PROPERTY)
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ConnectError::invalid_argument(
                    "trove:related_artifact requires trove:relation_kind",
                )
            })?;
        if !super::ALLOWED_RELATED_ARTIFACT_KINDS.contains(&kind) {
            return Err(ConnectError::invalid_argument(format!(
                "unsupported trove:related_artifact relation_kind '{kind}'"
            )));
        }
    }

    if relation.starts_with("trove:") {
        let allowed = allowed_edge_properties_for_trove_relation(relation).ok_or_else(|| {
            ConnectError::invalid_argument(format!("unknown trove catalog relation '{relation}'"))
        })?;
        for key in properties.keys() {
            let permitted = allowed.contains(&key.as_str())
                || (relation == super::ARTIFACT_FILE_RELATION && is_time_property(key))
                || (matches!(
                    relation,
                    super::AUTHORED_RELATION
                        | super::RELATED_WORK_RELATION
                        | super::RELATED_ARTIFACT_RELATION
                        | super::WORK_TAG_RELATION
                        | super::LOCATED_AT_RELATION
                ) && is_edge_observation_time_property(key));
            if !permitted {
                return Err(ConnectError::invalid_argument(format!(
                    "property '{key}' is not allowed on relation '{relation}'"
                )));
            }
        }
    }

    validate_public_properties(properties)
}

fn is_time_property(key: &str) -> bool {
    TimeField::ALL
        .iter()
        .any(|field| field.property() == key || field.civil_property() == key)
}

fn is_edge_observation_time_property(key: &str) -> bool {
    [
        TimeField::SiteObserved,
        TimeField::FirstImport,
        TimeField::LatestImport,
    ]
    .iter()
    .any(|field| field.property() == key || field.civil_property() == key)
}

fn allowed_edge_properties_for_trove_relation(relation: &str) -> Option<&'static [&'static str]> {
    Some(match relation {
        super::PERSON_IDENTITY_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            "trove:confidence",
        ],
        super::AUTHORED_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            super::ROLE_PROPERTY,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            DATE_FACTS,
        ],
        super::IN_COLLECTION_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            "trove:position",
            PAGE_ORDINAL,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            DATE_FACTS,
        ],
        super::HAS_BODY_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            BODY_FORMAT_PROPERTY,
        ],
        super::WORK_ARTIFACT_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            PAGE_ORDINAL,
            DATE_FACTS,
            PRESENTATION_FACTS,
        ],
        super::ARTIFACT_FILE_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            VARIANT_KEY,
            IS_PREFERRED,
            MEDIA_KIND,
            MEDIA_MIME,
            MEDIA_ROLE,
            DISPLAY_UNIT_REF,
            PAGE_ORDINAL,
            WIDTH,
            HEIGHT,
            DURATION_MS,
            "trove:codec",
            "trove:bitrate",
            SOURCE_PROVIDER,
            SOURCE_KEY,
            SOURCE_URL,
            SOURCE_HOST,
            DATE_FACTS,
            PRESENTATION_FACTS,
            EXT_PROPERTY,
        ],
        super::LOCATED_AT_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            SOURCE_ROOT_ID,
            SOURCE_REL_PATH,
            SOURCE_PARENT_DIR,
            MOVED_FROM_BINDINGS_PROPERTY,
            DATE_FACTS,
        ],
        super::RELATED_WORK_RELATION | super::RELATED_ARTIFACT_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            super::RELATION_KIND_PROPERTY,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            "trove:confidence",
            DATE_FACTS,
        ],
        super::WORK_TAG_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            super::ROLE_PROPERTY,
            TAG_SCOPE_REF,
            PROVIDER_TAG_REF,
            PROVIDER_TAG_KEY,
            "trove:confidence",
            SOURCE_PROVIDER,
            SOURCE_KEY,
            DATE_FACTS,
        ],
        super::TAG_PARENT_RELATION | super::TAG_ALIAS_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            "trove:confidence",
        ],
        super::SIMILARITY_MEMBER_RELATION => &[
            super::SOURCE_PROPERTY,
            super::CONFIRMED_PROPERTY,
            SIM_CLUSTER_KEY,
            SIM_RANK,
            SIM_SORT_ORDINAL,
            SIM_CLARITY_SCORE,
            SIM_CLARITY_GRADE,
            SIM_EFFECTIVE_RESOLUTION,
            SIM_SIMILARITY_BPS,
            SIM_MEDIA_KIND,
            SIM_OVERLAP_MS,
            SIM_MATCH_NOTE,
        ],
        _ => return None,
    })
}

fn validate_public_map_key(key: &str, field: &str) -> Result<(), ConnectError> {
    super::nonempty(key, 256, field)?;
    if key.contains('\0') || key.chars().any(char::is_control) {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain control or NUL characters"
        )));
    }
    let (layers, saw_nul, _) = bounded_percent_decode_layers(key, false);
    if saw_nul {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain encoded NUL bytes"
        )));
    }
    for layer in &layers {
        if is_forbidden_secret_key(layer) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain secret or private key '{key}'"
            )));
        }
        let trimmed = layer.trim();
        if has_any_url_scheme_prefix(trimmed) {
            validate_public_url(trimmed, field)?;
        }
        validate_public_text(layer, field)?;
    }
    Ok(())
}

fn validate_public_map_recursive(
    map: &Map<String, Value>,
    depth: usize,
    field: &str,
) -> Result<(), ConnectError> {
    if depth >= MAX_EXT_DEPTH {
        return Err(ConnectError::invalid_argument(format!(
            "{field} exceeds maximum nesting depth"
        )));
    }
    for (key, value) in map {
        validate_public_map_key(key, field)?;
        if matches!(key.as_str(), "source_rel_path" | "source_relative_path")
            && let Some(raw) = value.as_str()
        {
            validate_public_relative_path(raw, false, key)?;
            continue;
        }
        if key == "source_parent_dir"
            && let Some(raw) = value.as_str()
        {
            validate_public_relative_path(raw, true, key)?;
            continue;
        }
        if key == "root_folder_id"
            && let Some(raw) = value.as_str()
        {
            if !raw.is_empty() {
                validate_public_root_id_value(raw, key)?;
            }
            continue;
        }
        validate_public_value_recursive(value, depth + 1, key)?;
    }
    Ok(())
}

fn validate_public_root_id_value(raw: &str, field: &str) -> Result<(), ConnectError> {
    let trimmed = raw.trim();
    if has_any_url_scheme_prefix(trimmed) || raw.contains("://") || contains_disallowed_scheme(raw)
    {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must be a logical root identifier, not a URL"
        )));
    }
    validate_public_text(raw, field)?;
    super::identity::validate_source_root_id(raw)?;
    Ok(())
}

fn validate_public_value_recursive(
    value: &Value,
    depth: usize,
    field: &str,
) -> Result<(), ConnectError> {
    if depth > MAX_EXT_DEPTH {
        return Err(ConnectError::invalid_argument(format!(
            "{field} exceeds maximum nesting depth"
        )));
    }
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
        Value::String(text) => {
            if text.contains('\0') {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain NUL bytes"
                )));
            }
            let trimmed = text.trim();
            if has_any_url_scheme_prefix(trimmed) {
                validate_public_url(trimmed, field)?;
            } else {
                validate_public_text(text, field)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_public_value_recursive(item, depth + 1, field)?;
            }
            Ok(())
        }
        Value::Object(map) => validate_public_map_recursive(map, depth, field),
    }
}

fn normalize_key_token(key: &str) -> String {
    let base = key.rsplit(':').next().unwrap_or(key);
    base.chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

fn is_forbidden_secret_key(key: &str) -> bool {
    let normalized = normalize_key_token(key);
    matches!(
        normalized.as_str(),
        "cookie"
            | "cookies"
            | "setcookie"
            | "authorization"
            | "proxyauthorization"
            | "authheader"
            | "authheaders"
            | "requestheader"
            | "requestheaders"
            | "responseheader"
            | "responseheaders"
            | "rawheaders"
            | "httpheaders"
            | "token"
            | "accesstoken"
            | "refreshtoken"
            | "idtoken"
            | "authtoken"
            | "bearertoken"
            | "sessiontoken"
            | "csrftoken"
            | "xsrftoken"
            | "globalfiletoken"
            | "filetoken"
            | "downloadtoken"
            | "captchatoken"
            | "apikey"
            | "secret"
            | "secretkey"
            | "privatekey"
            | "signingkey"
            | "clientsecret"
            | "appsecret"
            | "password"
            | "passwd"
            | "passphrase"
            | "credential"
            | "credentials"
            | "session"
            | "sessionid"
            | "phpsessid"
            | "jsessionid"
            | "deviceid"
            | "clientip"
            | "remoteip"
            | "xforwardedfor"
            | "xrealip"
            | "jwt"
            | "authkey"
            | "signature"
            | "xamzsignature"
            | "xamzcredential"
            | "xamzsecuritytoken"
    )
}

fn has_any_url_scheme_prefix(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("file://")
        || lower.starts_with("ftp://")
        || lower.starts_with("ftps://")
        || lower.starts_with("ws://")
        || lower.starts_with("wss://")
        || lower.starts_with("javascript:")
        || lower.starts_with("data:")
}

fn contains_disallowed_scheme(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    for scheme in [
        "file://",
        "ftp://",
        "ftps://",
        "ws://",
        "wss://",
        "javascript:",
        "data:",
    ] {
        if find_scheme_occurrence(&lower, scheme).is_some() {
            return true;
        }
    }
    false
}

fn find_scheme_occurrence(lower: &str, scheme: &str) -> Option<usize> {
    let mut offset = 0;
    while let Some(pos) = lower[offset..].find(scheme) {
        let abs = offset + pos;
        let boundary_ok = abs == 0
            || !lower.as_bytes()[abs - 1].is_ascii_alphanumeric()
                && !matches!(lower.as_bytes()[abs - 1], b'+' | b'-' | b'.');
        if boundary_ok {
            return Some(abs);
        }
        offset = abs + scheme.len();
    }
    None
}

fn validate_inline_urls_single_layer(
    text: &str,
    field: &str,
    depth: usize,
    strict_replay: bool,
) -> Result<(), ConnectError> {
    let lower = text.to_ascii_lowercase();
    for disallowed in [
        "file://",
        "ftp://",
        "ftps://",
        "ws://",
        "wss://",
        "javascript:",
        "data:",
    ] {
        if find_scheme_occurrence(&lower, disallowed).is_some() {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain private or non-http(s) URLs"
            )));
        }
    }
    for (start, end) in find_http_url_spans(text) {
        let mut candidate = &text[start..end];
        while candidate.ends_with(['.', ',', ';', '!', '?']) && !candidate.contains('?') {
            candidate = &candidate[..candidate.len() - 1];
        }
        if candidate.ends_with(['.', ',', ';']) {
            candidate = &candidate[..candidate.len() - 1];
        }
        validate_public_url_at_depth(candidate, field, depth, strict_replay)?;
    }
    Ok(())
}

fn find_http_url_spans(text: &str) -> Vec<(usize, usize)> {
    let lower = text.to_ascii_lowercase();
    let mut spans = Vec::new();
    for scheme in ["https://", "http://"] {
        let mut cursor = 0;
        while let Some(rel) = lower[cursor..].find(scheme) {
            let start = cursor + rel;
            let boundary_ok = start == 0
                || (!lower.as_bytes()[start - 1].is_ascii_alphanumeric()
                    && !matches!(lower.as_bytes()[start - 1], b'+' | b'-' | b'.'));
            if !boundary_ok {
                cursor = start + scheme.len();
                continue;
            }
            let rest = &text[start..];
            let end_offset = rest
                .find(|ch: char| {
                    ch.is_whitespace()
                        || ch.is_control()
                        || matches!(ch, '"' | '\'' | '<' | '>' | ')' | ']' | '}' | '`')
                })
                .unwrap_or(rest.len());
            spans.push((start, start + end_offset));
            cursor = start + end_offset.max(scheme.len());
        }
    }
    spans.sort_unstable();
    spans
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_once(input: &str, decode_plus: bool) -> (String, bool, bool) {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut changed = false;
    let mut saw_nul = false;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            let decoded = (hi << 4) | lo;
            if decoded == 0 {
                saw_nul = true;
            }
            out.push(decoded);
            changed = true;
            i += 3;
            continue;
        }
        if decode_plus && bytes[i] == b'+' {
            out.push(b' ');
            changed = true;
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    (String::from_utf8_lossy(&out).into_owned(), changed, saw_nul)
}

fn bounded_percent_decode_layers(input: &str, decode_plus: bool) -> (Vec<String>, bool, bool) {
    let mut layers = Vec::with_capacity(MAX_PERCENT_DECODE_LAYERS + 1);
    layers.push(input.to_owned());
    let mut saw_nul = false;
    let mut reached_limit = true;
    for _ in 0..MAX_PERCENT_DECODE_LAYERS {
        let prev = layers.last().expect("layers non-empty");
        let (next, changed, nul) = percent_decode_once(prev, decode_plus);
        saw_nul |= nul;
        if !changed || next == *prev {
            reached_limit = false;
            break;
        }
        layers.push(next);
    }
    let truncated = if reached_limit {
        let last = layers.last().expect("layers non-empty");
        let (probe, changed, nul) = percent_decode_once(last, decode_plus);
        saw_nul |= nul;
        changed && probe != *last
    } else {
        false
    };
    (layers, saw_nul, truncated)
}

fn contains_embedded_local_path_in_prose(text: &str) -> bool {
    let spans = find_http_url_spans(text);
    if spans.is_empty() {
        return contains_embedded_local_path_raw(text);
    }
    let mut cursor = 0;
    for (start, end) in spans {
        if start > cursor && contains_embedded_local_path_raw(&text[cursor..start]) {
            return true;
        }
        cursor = cursor.max(end);
    }
    cursor < text.len() && contains_embedded_local_path_raw(&text[cursor..])
}

fn contains_embedded_local_path_raw(text: &str) -> bool {
    let bytes = text.as_bytes();
    let lower = text.to_ascii_lowercase();
    let lower_bytes = lower.as_bytes();

    // 1. Windows drive paths (`C:\...` or `C:/...`) at token boundaries.
    for i in 0..bytes.len().saturating_sub(2) {
        if bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && matches!(bytes[i + 2], b'\\' | b'/')
        {
            let boundary_ok = i == 0 || is_path_start_boundary(bytes[i - 1]);
            if boundary_ok {
                return true;
            }
        }
    }

    // 2. Windows UNC paths (`\\server\share...`).
    for i in 0..bytes.len().saturating_sub(3) {
        if bytes[i] == b'\\' && bytes[i + 1] == b'\\' {
            let boundary_ok = i == 0 || is_path_start_boundary(bytes[i - 1]);
            if boundary_ok {
                let tail = &text[i + 2..];
                let host_len = tail
                    .bytes()
                    .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
                    .count();
                if host_len > 0 && tail.as_bytes().get(host_len) == Some(&b'\\') {
                    return true;
                }
            }
        }
    }

    // 3. Home shorthand (`~/...`) at token boundary.
    for i in 0..bytes.len().saturating_sub(2) {
        if bytes[i] == b'~'
            && bytes[i + 1] == b'/'
            && (i == 0 || is_path_start_boundary(bytes[i - 1]))
            && !bytes[i + 2].is_ascii_whitespace()
        {
            return true;
        }
    }

    // 4. Unix absolute filesystem root prefixes at token boundary.
    for prefix in [
        "/users/",
        "/home/",
        "/var/",
        "/tmp/",
        "/private/",
        "/volumes/",
        "/etc/",
        "/root/",
        "/opt/",
        "/srv/",
        "/mnt/",
        "/proc/",
        "/library/",
        "/applications/",
    ] {
        let mut offset = 0;
        while let Some(rel) = lower[offset..].find(prefix) {
            let abs = offset + rel;
            let boundary_ok = abs == 0 || is_path_start_boundary(lower_bytes[abs - 1]);
            if boundary_ok {
                return true;
            }
            offset = abs + prefix.len();
        }
    }
    false
}

fn contains_local_filesystem_path_in_url_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    // Reject Windows drive or UNC paths embedded inside URL path.
    for i in 0..bytes.len().saturating_sub(2) {
        if bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && matches!(bytes[i + 2], b'\\' | b'/')
            && (i == 0 || is_path_start_boundary(bytes[i - 1]) || bytes[i - 1] == b'/')
        {
            return true;
        }
        if bytes[i] == b'\\' && bytes[i + 1] == b'\\' {
            return true;
        }
    }
    let lower = path.to_ascii_lowercase();
    for sensitive in [
        "/etc/passwd",
        "/etc/shadow",
        "/private/var/",
        "/private/tmp/",
        "/var/folders/",
        "/volumes/",
        "/library/application support/",
        "/proc/self/",
    ] {
        if lower.contains(sensitive) {
            return true;
        }
    }
    false
}

fn is_path_start_boundary(byte: u8) -> bool {
    !byte.is_ascii_alphanumeric() && !matches!(byte, b'/' | b'\\' | b'.' | b'-' | b'_' | b'~')
}

fn contains_jwt(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut idx = 0;
    while idx + 3 < bytes.len() {
        if &bytes[idx..idx + 3] == b"eyJ" && (idx == 0 || !is_jwt_char(bytes[idx - 1])) {
            let rest = &text[idx..];
            let end = rest
                .find(|ch: char| !(ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')))
                .unwrap_or(rest.len());
            let token = &rest[..end];
            let mut parts = token.split('.');
            if let (Some(h), Some(p), Some(s), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
                && h.len() >= 10
                && p.len() >= 10
                && s.len() >= 8
                && p.starts_with("eyJ")
            {
                return true;
            }
            idx += end.max(3);
            continue;
        }
        idx += 1;
    }
    false
}

fn is_jwt_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
}

fn contains_bearer_token(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if let Some(pos) = lower.find("bearer ") {
        let tail = text[pos + 7..].trim_start();
        let token_len = tail
            .bytes()
            .take_while(|b| !b.is_ascii_whitespace())
            .count();
        return token_len >= 8;
    }
    false
}

fn contains_credential_header(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if let Some(pos) = lower.find("authorization:") {
        let rest = lower[pos + "authorization:".len()..].trim_start();
        if (rest.starts_with("bearer ") || rest.starts_with("basic ") || rest.starts_with("token "))
            && rest.split_whitespace().nth(1).is_some_and(|v| v.len() >= 6)
        {
            return true;
        }
    }
    if let Some(pos) = lower.find("set-cookie:") {
        let rest = lower[pos + "set-cookie:".len()..].trim_start();
        if let Some(pair) = rest.split([';', '\n', '\r']).next()
            && pair.contains('=')
        {
            let (k, v) = pair.split_once('=').unwrap_or(("", ""));
            if !k.trim().is_empty() && !v.trim().is_empty() {
                return true;
            }
        }
    }
    for line in lower.lines() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("cookie:") {
            let rest = rest.trim_start();
            if let Some(pair) = rest.split([';', '\r']).next()
                && let Some((k, v)) = pair.split_once('=')
                && !k.trim().is_empty()
                && k.trim()
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
                && !v.trim().is_empty()
            {
                return true;
            }
        }
    }
    false
}

fn contains_ipv4_literal(text: &str) -> bool {
    for token in text.split(|ch: char| !(ch.is_ascii_digit() || ch == '.')) {
        if token.split('.').count() == 4 && token.parse::<std::net::Ipv4Addr>().is_ok() {
            return true;
        }
    }
    false
}

/// Build field-level `MapSet` patch mutations for `properties["trove:ext"]` so
/// concurrent writers on separate keys merge without clobbering the object.
/// Validates that the merged object stays within `MAX_EXT_BYTES` (4 KiB).
pub fn ext_patch_mutations(
    item: ItemRef,
    existing: Option<&Map<String, Value>>,
    patch: &Map<String, Value>,
) -> Result<Vec<ItemMutation>, ConnectError> {
    ext_patch_and_unset_mutations(item, existing, patch, &[])
}

/// Build field-level `MapSet` and `MapDelete` patch mutations for `properties["trove:ext"]`
/// so concurrent writers on separate keys merge cleanly without clobbering sibling keys.
/// Validates that the merged object passes `validate_ext` and stays within `MAX_EXT_BYTES`.
pub fn ext_patch_and_unset_mutations(
    item: ItemRef,
    existing: Option<&Map<String, Value>>,
    patch: &Map<String, Value>,
    unset_keys: &[String],
) -> Result<Vec<ItemMutation>, ConnectError> {
    if patch.is_empty() && unset_keys.is_empty() {
        return Ok(Vec::new());
    }
    if !patch.is_empty() {
        validate_ext(patch)?;
    }
    for key in unset_keys {
        validate_public_map_key(key, "ext unset key")?;
    }
    let mut merged = existing.cloned().unwrap_or_default();
    let mut removed = Vec::new();
    for key in unset_keys {
        if !patch.contains_key(key) && merged.remove(key).is_some() {
            removed.push(key.clone());
        }
    }
    let mut changed = Vec::new();
    for (key, value) in patch {
        if merged.get(key) != Some(value) {
            merged.insert(key.clone(), value.clone());
            changed.push((key.clone(), value.clone()));
        }
    }
    if !merged.is_empty() {
        validate_ext(&merged)?;
    }
    if changed.is_empty() && removed.is_empty() {
        return Ok(Vec::new());
    }
    let property_mutations = if existing.is_none() {
        if merged.is_empty() {
            return Ok(Vec::new());
        }
        // Initialize as an editable LoroMap container so subsequent updates
        // can patch individual sub-keys concurrently.
        vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: EXT_PROPERTY.into(),
            value: ItemPropertyValue::Json(Value::Object(merged)),
        }]
    } else {
        let path = vec![ItemPropertyPathSegment::Key(EXT_PROPERTY.into())];
        let mut ops = Vec::with_capacity(removed.len() + changed.len());
        for key in removed {
            ops.push(ItemPropertyMutation::MapDelete {
                path: path.clone(),
                key,
            });
        }
        for (key, value) in changed {
            ops.push(ItemPropertyMutation::MapSet {
                path: path.clone(),
                key,
                value: ItemPropertyValue::Atomic(value),
            });
        }
        ops
    };
    Ok(vec![ItemMutation::EditProperties {
        item,
        mutations: property_mutations,
    }])
}

/// Truncate text at a valid UTF-8 character boundary within `MAX_SUMMARY_BYTES`.
pub fn truncate_summary(text: &str) -> &str {
    if text.len() <= MAX_SUMMARY_BYTES {
        text
    } else {
        &text[..text.floor_char_boundary(MAX_SUMMARY_BYTES)]
    }
}

#[cfg(test)]
mod privacy_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recursive_ext_guard_rejects_nested_secrets_and_preserves_safe_paths() {
        let safe = json!({
            "source_rel_path": "albums/2026/spring/clip.mp4",
            "root_folder_id": "root-alpha",
            "gallery_token": "a1b2c3d4e5",
            "nested": {
                "public_url": "https://example.org/posts/42?page=2",
                "items": ["clean value", {"origin_host": "example.org"}]
            }
        });
        validate_ext(safe.as_object().unwrap()).unwrap();

        for bad in [
            json!({"raw": {"provider": {"params": {"global_file_token": "abc123"}}}}),
            json!({"nested": [{"request_headers": {"User-Agent": "x"}}]}),
            json!({"nested": {"cookie": "sid=deadbeef"}}),
            json!({"nested": {"device_id": "dev-123"}}),
            json!({"nested": {"client_ip": "203.0.113.10"}}),
            json!({"nested": {"authorization": "Bearer secret"}}),
            json!({"links": ["https://cdn.example.org/v.mp4?Expires=1700000000&Signature=abc"]}),
            json!({"links": ["https://cdn.example.org/key=abc/data=203.0.113.10/video.mp4"]}),
            json!({"links": ["file:///Users/alice/private.mp4"]}),
            json!({"note": "Check https://user:pass@example.org/private"}),
            json!({"note": "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signaturevalue"}),
        ] {
            assert!(
                validate_ext(bad.as_object().unwrap()).is_err(),
                "expected validate_ext to reject {bad}"
            );
        }
    }

    #[test]
    fn public_text_guard_rejects_inline_private_urls_and_headers_but_keeps_public_prose() {
        for safe in [
            "Ordinary post summary with https://example.org/posts/42 and albums/2026/clip.mp4",
            "I baked a cookie: chocolate chip!",
            "Canonical viewkey link: https://example.org/watch?viewkey=deadbeef01",
        ] {
            validate_public_text(safe, "summary")
                .unwrap_or_else(|err| panic!("expected safe text {safe:?} to pass: {err}"));
        }

        for bad in [
            "Download: https://cdn.example.org/v.mp4?X-Amz-Signature=deadbeef&X-Amz-Credential=abc",
            "Direct: https://cdn.example.org/key=deadbeef/data=198.51.100.42/clip.mp4",
            "Local leak: file:///Users/alice/video.mp4",
            "Authorization: Bearer topsecretvalue123",
            "Cookie: session_id=secret123; theme=dark",
            "Set-Cookie: sid=secret123; HttpOnly",
            "JWT eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyMTIzIn0.abcdefghijk",
        ] {
            assert!(
                validate_public_text(bad, "summary").is_err(),
                "expected validate_public_text to reject {bad:?}"
            );
        }
    }

    #[test]
    fn edge_property_guard_enforces_relation_allowlists_and_retirement() {
        let mut valid_related = ItemProperties::new();
        valid_related.insert(super::super::SOURCE_PROPERTY.into(), "provider".into());
        valid_related.insert(super::super::CONFIRMED_PROPERTY.into(), true.into());
        valid_related.insert(
            super::super::RELATION_KIND_PROPERTY.into(),
            "reply_to".into(),
        );
        validate_edge_properties(super::super::RELATED_WORK_RELATION, &valid_related).unwrap();

        // Missing relation_kind is rejected.
        let mut missing_kind = valid_related.clone();
        missing_kind.remove(super::super::RELATION_KIND_PROPERTY);
        assert!(
            validate_edge_properties(super::super::RELATED_WORK_RELATION, &missing_kind).is_err()
        );

        // Wrong relation_kind for related_work vs related_artifact is rejected.
        assert!(
            validate_edge_properties(super::super::RELATED_ARTIFACT_RELATION, &valid_related)
                .is_err()
        );

        // Disallowed edge property on authored is rejected.
        let mut bad_authored = ItemProperties::new();
        bad_authored.insert(super::super::SOURCE_PROPERTY.into(), "provider".into());
        bad_authored.insert(super::super::CONFIRMED_PROPERTY.into(), true.into());
        bad_authored.insert(super::super::ROLE_PROPERTY.into(), "creator".into());
        bad_authored.insert(VARIANT_KEY.into(), "original".into());
        assert!(validate_edge_properties(super::super::AUTHORED_RELATION, &bad_authored).is_err());

        // Retired relations are rejected.
        assert!(validate_edge_properties(super::super::WORK_FILE_RELATION, &missing_kind).is_err());
        assert!(validate_edge_properties("trove:related_to", &missing_kind).is_err());
    }

    #[test]
    fn nested_path_fields_and_body_format_enforce_strict_privacy_guard() {
        let safe = json!({
            "source_rel_path": "subdir/page_001.jpg",
            "source_parent_dir": "subdir",
            "root_folder_id": "drive-root",
            "nested": {
                "source_rel_path": "albums/2026/page_002.jpg",
                "source_parent_dir": ""
            }
        });
        validate_ext(safe.as_object().unwrap()).unwrap();

        for bad in [
            json!({"source_rel_path": "/Users/secret/file.jpg"}),
            json!({"source_rel_path": "https://cdn.example.org/a?token=secret"}),
            json!({"source_rel_path": "http://example.org/public"}),
            json!({"source_rel_path": "../escape/file.jpg"}),
            json!({"source_rel_path": "a/../secret/file.jpg"}),
            json!({"source_rel_path": "C:/Users/secret/file.jpg"}),
            json!({"source_rel_path": "\\\\server\\share\\file.jpg"}),
            json!({"nested": {"source_rel_path": "/Users/secret/file.jpg"}}),
            json!({"nested": {"source_rel_path": "https://cdn.example.org/a?token=secret"}}),
            json!({"nested": {"source_parent_dir": "/etc/passwd"}}),
            json!({"nested": {"root_folder_id": "/Volumes/Private"}}),
            json!({"nested": {"root_folder_id": "https://cdn.example.org/a?token=secret"}}),
            json!({"nested": {"source_rel_path": {"token": "nested-secret"}}}),
        ] {
            assert!(
                validate_ext(bad.as_object().unwrap()).is_err(),
                "expected validate_ext to reject {bad}"
            );
        }

        for ok_fmt in ALLOWED_BODY_FORMATS {
            validate_body_format(ok_fmt).unwrap();
        }
        for bad_fmt in [
            "",
            "http://u:p@example.org",
            "https://cdn.example.org?token=s",
            "Bearer secret",
            "text/markdown",
            "MARKDOWN",
            "unknown",
        ] {
            assert!(
                validate_body_format(bad_fmt).is_err(),
                "expected validate_body_format to reject {bad_fmt:?}"
            );
        }
    }

    #[test]
    fn privacy_guard_rejects_multilayer_encoded_secrets_embedded_local_paths_and_malicious_ext_keys()
     {
        // Safe public URLs (including `/users/42` and `/home/feed`) and relative library paths MUST pass.
        for safe_url in [
            "https://example.org/users/42/posts",
            "https://example.org/home/feed?page=2&lang=en",
            "https://example.org/search?q=hello%20world",
        ] {
            validate_public_url(safe_url, "url")
                .unwrap_or_else(|e| panic!("expected safe url {safe_url:?} to pass: {e}"));
        }
        for safe_text in [
            "Profile: https://example.org/users/42 and relative albums/2026/spring/clip.mp4",
            "Nested relative foo/Users/bar.jpg and 2026/05/12 note",
            "A/B test with https://example.org/home/feed",
        ] {
            validate_public_text(safe_text, "text")
                .unwrap_or_else(|e| panic!("expected safe text {safe_text:?} to pass: {e}"));
        }

        // Multi-layer percent-encoded URL secrets, embedded credentials, and local paths MUST fail.
        for bad_url in [
            "https://cdn.example.org/v.mp4?%73ignature=deadbeef",
            "https://cdn.example.org/v.mp4?%2573ignature=deadbeef",
            "https://cdn.example.org/v.mp4?%252574oken=secret123",
            "https://cdn.example.org/%257E%2568%256D%2561%2563=deadbeef/v.mp4",
            "https://example.org/go?next=https%253A%252F%252Fcdn.example.org%252Fv.mp4%253Ftoken%253Dsecret",
            "https://example.org/open?path=%2FUsers%2Falice%2Fsecret.mp4",
            "https://example.org/open?path=%252FUsers%252Falice%252Fsecret.mp4",
            "https://example.org/open?path=C%3A%5CUsers%5Calice%5Csecret.mp4",
            "https://example.org/view#%2561ccess_token=secret123",
            "https://example.org/v.mp4?a=b%2500c",
            "https://example.org/open?hdr=Bearer%2520supersecrettoken123",
            "https://example.org/etc/passwd",
        ] {
            assert!(
                validate_public_url(bad_url, "url").is_err(),
                "expected validate_public_url to reject {bad_url:?}"
            );
        }

        // Embedded absolute local paths and multi-layer encoded URLs in prose MUST fail.
        for bad_text in [
            "Exported from /Users/alice/Downloads/clip.mp4",
            "Home dir /home/bob/.config/secret.json",
            "Temp /var/folders/ab/cd/T/file.tmp",
            "Temp /tmp/private.log",
            "Win path C:\\Users\\alice\\Desktop\\clip.mp4",
            "Win slash path C:/Users/alice/Desktop/clip.mp4",
            "UNC path \\\\fileserver\\share\\private.mkv",
            "Home shorthand ~/Downloads/private.mkv",
            "Encoded local %2FUsers%2Falice%2Fsecret.mp4",
            "Double encoded %252FUsers%252Falice%252Fsecret.mp4",
            "Encoded file scheme file%253A%252F%252F%252Fetc%252Fpasswd",
            "Encoded signed url https%253A%252F%252Fcdn.example.org%252Fv.mp4%253Ftoken%253Dsecret",
            "Encoded NUL hello%2500world",
        ] {
            assert!(
                validate_public_text(bad_text, "text").is_err(),
                "expected validate_public_text to reject {bad_text:?}"
            );
        }

        // Malicious `trove:ext` map keys MUST be rejected (not just values).
        for bad_ext in [
            json!({"%63ookie": "val"}),
            json!({"%2561uthorization": "val"}),
            json!({"/Users/alice/secret": "val"}),
            json!({"C:\\Users\\alice\\secret": "val"}),
            json!({"https://cdn.example.org/a?token=secret": "val"}),
            json!({"file:///etc/passwd": "val"}),
            json!({"nested": {"%2573ecret": "val"}}),
            json!({"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signaturevalue": "val"}),
        ] {
            assert!(
                validate_ext(bad_ext.as_object().unwrap()).is_err(),
                "expected validate_ext to reject malicious key in {bad_ext}"
            );
        }
    }

    #[test]
    fn replay_public_validators_reject_case_separator_encoded_and_nested_secret_variants() {
        for bad_url in [
            "https://cdn.example.org/video.mp4?accessToken=SYNTHETIC_SECRET_1",
            "https://cdn.example.org/video.mp4?Access_Token=SYNTHETIC_SECRET_2",
            "https://cdn.example.org/video.mp4?access-token=SYNTHETIC_SECRET_3",
            "https://cdn.example.org/video.mp4?access.token=SYNTHETIC_SECRET_4",
            "https://cdn.example.org/video.mp4?ACCESS_TOKEN=SYNTHETIC_SECRET_5",
            "https://cdn.example.org/video.mp4?auth[accessToken]=SYNTHETIC_SECRET_6",
            "https://cdn.example.org/video.mp4?access%5Ftoken=SYNTHETIC_SECRET_7",
            "https://cdn.example.org/video.mp4?%61ccess%54oken=SYNTHETIC_SECRET_8",
            "https://cdn.example.org/video.mp4?a=1;accessToken=SYNTHETIC_SECRET_9",
            "https://cdn.example.org/video.mp4?next=%2Fwatch%3FaccessToken%3DSYNTHETIC_SECRET_10",
            "https://cdn.example.org/video.mp4?u=https%3A%2F%2Fcdn.example.org%2Fv%3Faccess-token%3DSYNTHETIC_SECRET_11",
            "https://cdn.example.org/video.mp4?u=%2F%2Fcdn.example.org%2Fv%3FapiKey%3DSYNTHETIC_SECRET_12",
            "https://cdn.example.org/video.mp4?meta=%7B%22accessToken%22%3A%22SYNTHETIC_SECRET_13%22%7D",
            "https://cdn.example.org/proxy/video.mp4%3FaccessToken%3DSYNTHETIC_SECRET_14",
            "https://cdn.example.org/~accessToken=SYNTHETIC_SECRET_15/video.mp4",
            "https://cdn.example.org/video.mp4;access-token=SYNTHETIC_SECRET_16",
            "https://cdn.example.org/video.mp4?x_amz_signature=deadbeef",
            "https://cdn.example.org/video.mp4?playbackToken=SYNTHETIC_SECRET_17",
            "https://cdn.example.org/video.mp4?next=options%3DaccessToken%253DSYNTHETIC_SECRET_18",
            "https://cdn.example.org/video.mp4?a=b%3Dc%253Dd%25253De%2525253Df%252525253D1",
            "https://cdn.example.org/video.mp4?q=%25252525253Ddeeply_encoded_fail_closed",
            "https://cdn.example.org/video.mp4#fragment-disallowed-in-replay",
        ] {
            assert!(
                validate_replay_public_url(bad_url, "replay url").is_err(),
                "expected validate_replay_public_url to reject {bad_url:?}"
            );
        }

        for safe_url in [
            "https://example.org/gallery/123456/abcdef0123/?p=2",
            "https://example.org/watch?v=dQw4w9WgXcQ&lang=en",
            "https://example.org/media/clip.mp4",
            "http://127.0.0.1:8080/sample.bin",
        ] {
            validate_replay_public_url(safe_url, "replay url")
                .unwrap_or_else(|e| panic!("expected safe replay url {safe_url:?} to pass: {e}"));
        }

        for safe_text in [
            "[Circle (Author)] Super Gallery Vol. 4 [English]",
            "Secret: Behind the Scenes",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
            "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
            "#ordinal=1",
        ] {
            validate_replay_public_text(safe_text, "replay text")
                .unwrap_or_else(|e| panic!("expected safe replay text {safe_text:?} to pass: {e}"));
        }

        for bad_text in [
            "see accessToken=SYNTHETIC_SECRET",
            "https://cdn.example.org/v.mp4?accessToken=SYNTHETIC_SECRET",
            "{\"accessToken\":\"SYNTHETIC_SECRET\"}",
            "Bearer supersecrettoken12345",
            "deeply %25252525253Dencoded",
        ] {
            assert!(
                validate_replay_public_text(bad_text, "replay text").is_err(),
                "expected validate_replay_public_text to reject {bad_text:?}"
            );
        }
    }
}
