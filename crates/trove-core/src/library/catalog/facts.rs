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
pub const DATE_FACTS: &str = "trove:date_facts";
pub const PRESENTATION_FACTS: &str = "trove:presentation_facts";

/// Default variant key when a provider publishes a single representation.
pub const DEFAULT_VARIANT_KEY: &str = "original";
/// Hard serialized byte cap for `properties["trove:ext"]` (4 KiB).
pub const MAX_EXT_BYTES: usize = 4 * 1024;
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

/// Validate that a `trove:ext` map has safe keys and stays within the 4 KiB
/// serialized byte budget.
pub fn validate_ext(ext: &Map<String, Value>) -> Result<(), ConnectError> {
    for key in ext.keys() {
        super::nonempty(key, 256, "ext property key")?;
    }
    let bytes = serde_json::to_vec(ext)
        .map_err(|_| ConnectError::invalid_argument("invalid trove:ext payload"))?;
    if bytes.len() > MAX_EXT_BYTES {
        return Err(ConnectError::invalid_argument(
            "trove:ext exceeds 4 KiB limit",
        ));
    }
    Ok(())
}

/// Build field-level `MapSet` patch mutations for `properties["trove:ext"]` so
/// concurrent writers on separate keys merge without clobbering the object.
/// Validates that the merged object stays within `MAX_EXT_BYTES` (4 KiB).
pub fn ext_patch_mutations(
    item: ItemRef,
    existing: Option<&Map<String, Value>>,
    patch: &Map<String, Value>,
) -> Result<Vec<ItemMutation>, ConnectError> {
    if patch.is_empty() {
        return Ok(Vec::new());
    }
    validate_ext(patch)?;
    let mut merged = existing.cloned().unwrap_or_default();
    let mut changed = Vec::new();
    for (key, value) in patch {
        if merged.get(key) != Some(value) {
            merged.insert(key.clone(), value.clone());
            changed.push((key.clone(), value.clone()));
        }
    }
    validate_ext(&merged)?;
    if changed.is_empty() {
        return Ok(Vec::new());
    }
    let property_mutations = if existing.is_none() {
        // Initialize as an editable LoroMap container so subsequent updates
        // can patch individual sub-keys concurrently.
        vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: EXT_PROPERTY.into(),
            value: ItemPropertyValue::Json(Value::Object(merged)),
        }]
    } else {
        let path = vec![ItemPropertyPathSegment::Key(EXT_PROPERTY.into())];
        changed
            .into_iter()
            .map(|(key, value)| ItemPropertyMutation::MapSet {
                path: path.clone(),
                key,
                value: ItemPropertyValue::Atomic(value),
            })
            .collect()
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
