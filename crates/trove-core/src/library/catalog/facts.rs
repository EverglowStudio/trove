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
pub const MOVED_FROM_BINDINGS_PROPERTY: &str = "trove:moved_from_bindings";
pub const DATE_FACTS: &str = "trove:date_facts";
pub const PRESENTATION_FACTS: &str = "trove:presentation_facts";

/// Allowed `trove:body_format` values (lowercase ASCII format identifiers).
pub const ALLOWED_BODY_FORMATS: &[&str] =
    &["plain", "markdown", "html", "bbcode", "richtext", "json"];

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
/// userinfo-bearing, IP-bearing signed path, or expiring-signature download URLs.
///
/// Shared across live catalog projection, historical `native_import`, and public
/// property/text validation.
pub fn validate_public_url(raw: &str, field: &str) -> Result<(), ConnectError> {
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
    for (key, value) in parsed.query_pairs() {
        let lower = key.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "signature"
                | "sig"
                | "key-pair-id"
                | "policy"
                | "x-amz-signature"
                | "x-amz-credential"
                | "x-amz-security-token"
                | "x-amz-expires"
                | "x-goog-signature"
                | "x-goog-credential"
                | "x-oss-signature"
                | "x-signature"
                | "x-token"
                | "x-auth-token"
                | "auth_key"
                | "access_token"
                | "refresh_token"
                | "id_token"
                | "auth_token"
                | "session_token"
                | "global_file_token"
                | "token"
                | "cookie"
                | "expires"
                | "session"
                | "session_id"
                | "sessionid"
                | "auth"
                | "authorization"
                | "api_key"
                | "apikey"
                | "secret"
                | "password"
                | "passwd"
                | "pwd"
                | "jwt"
                | "hdnea"
                | "hdnts"
                | "cf_chl_tk"
                | "__cf_chl_tk"
                | "__cf_chl_rt_tk"
                | "__cf_chl_f_tk"
                | "client_ip"
                | "ip_address"
        ) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain credentials or signed query parameters"
            )));
        }
        if contains_jwt(&value) || contains_bearer_token(&value) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain credential tokens in query values"
            )));
        }
        if matches!(
            lower.as_str(),
            "exp"
                | "expire"
                | "e"
                | "ttl"
                | "validto"
                | "valid_to"
                | "validuntil"
                | "valid_until"
                | "deadline"
                | "ts"
                | "t"
        ) {
            has_expiry_param = true;
        }
        if matches!(
            lower.as_str(),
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
        ) {
            has_signing_pair_param = true;
        }
    }
    if has_expiry_param && has_signing_pair_param {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain expiring signed download parameters"
        )));
    }
    let path_lower = parsed.path().to_ascii_lowercase();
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
    if let Some(fragment) = parsed.fragment() {
        let frag_lower = fragment.to_ascii_lowercase();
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
        if contains_jwt(fragment) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain JWT fragments"
            )));
        }
    }
    Ok(())
}

/// Validate public text (`title`, `summary`, `work_body`, `user_note`, string values
/// inside `trove:ext`, etc.): rejects NUL bytes, inline private/signed/credentialed
/// URLs (`file://`, userinfo, expiring signatures, etc.), inline JWTs, and raw HTTP
/// authorization/cookie headers while preserving canonical public URLs and legitimate
/// private-library relative paths.
pub fn validate_public_text(text: &str, field: &str) -> Result<(), ConnectError> {
    if text.contains('\0') {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain NUL bytes"
        )));
    }
    if contains_jwt(text) {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain embedded JWT tokens"
        )));
    }
    if contains_credential_header(text) {
        return Err(ConnectError::invalid_argument(format!(
            "{field} must not contain embedded HTTP authorization or cookie headers"
        )));
    }
    validate_inline_urls(text, field)?;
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
        super::nonempty(key, 256, "catalog property key")?;
        if is_forbidden_secret_key(key) {
            return Err(ConnectError::invalid_argument(format!(
                "property '{key}' is forbidden in public catalog records"
            )));
        }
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
        _ => return None,
    })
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
        super::nonempty(key, 256, "ext property key")?;
        if is_forbidden_secret_key(key) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain secret or private key '{key}'"
            )));
        }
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

fn validate_inline_urls(text: &str, field: &str) -> Result<(), ConnectError> {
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
            let mut candidate = &rest[..end_offset];
            while candidate.ends_with(['.', ',', ';', '!', '?']) && !candidate.contains('?') {
                candidate = &candidate[..candidate.len() - 1];
            }
            if candidate.ends_with(['.', ',', ';']) {
                candidate = &candidate[..candidate.len() - 1];
            }
            validate_public_url(candidate, field)?;
            cursor = start + end_offset.max(scheme.len());
        }
    }
    Ok(())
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
}
