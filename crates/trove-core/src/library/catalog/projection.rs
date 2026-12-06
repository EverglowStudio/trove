//! Project a provider's public metadata onto an already published File.
mod members;
mod promote;

pub use super::facts::{MAX_EXT_BYTES, MAX_SUMMARY_BYTES, SUMMARY_PROPERTY};
pub use promote::{LocalPromotionSource, PromotionOutcome, PromotionRequest};

use super::{
    facts::{self, FactOrigin, Facts, MediaKind, MediaRole, SourceFacts, TimeField, TimeInput},
    normalize::{normalize_kind, normalize_mime, normalize_time},
    *,
};
use crate::library::{ItemFile, views::ProviderViewSpec};
use serde::de::{IntoDeserializer, MapAccess, Visitor, value::MapAccessDeserializer};
use serde_json::{Map, Value};
use std::fmt;
use weft_core::{
    ErrorCode,
    items::{
        EditItemBody, ItemBodyKey, ItemPredicate, ItemVersion, MAX_ITEM_BODY_BYTES,
        MAX_ITEM_TITLE_BYTES,
    },
};

pub const PUBLICATION_PROVIDER: &str = "trove:publication_provider";
const LOCAL_IMPORT_PROVIDER: &str = "weft.local-import";
const MAX_PUBLIC_METADATA_BYTES: usize = 1024 * 1024; // Weft target control message limit.
const MAX_SOURCE_REL_PATH_BYTES: usize = 4096;
const MAX_SOURCE_REL_PATH_DEPTH: usize = 256;
const MAX_SOURCE_ROOT_ID_BYTES: usize = 256;
pub const WORK_BODY_TEMP_ID: &str = "work-body";

// Require a JSON object at each record boundary. Serde's derived struct
// deserializer also accepts positional arrays, including for ExternalId.
fn object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }
    deserializer.deserialize_map(Object(std::marker::PhantomData))
}

// Optional fields may be omitted. A present field has its declared JSON type.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

fn present_object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    object(deserializer).map(Some)
}

fn media_kind<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<MediaKind, D::Error> {
    MediaKind::deserialize(String::deserialize(deserializer)?.into_deserializer())
}

fn media_role<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<MediaRole>, D::Error> {
    MediaRole::deserialize(String::deserialize(deserializer)?.into_deserializer()).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicMetadata {
    #[serde(default, deserialize_with = "present_object")]
    author: Option<PublicAuthor>,
    #[serde(deserialize_with = "object")]
    work: PublicWork,
    #[serde(deserialize_with = "object")]
    media: PublicMedia,
    #[serde(default)]
    tags: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicAuthor {
    #[serde(deserialize_with = "object")]
    external_id: ExternalId,
    #[serde(default, deserialize_with = "present")]
    title: Option<String>,
    #[serde(default, deserialize_with = "present")]
    role: Option<String>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default, deserialize_with = "present")]
    source_url: Option<String>,
    #[serde(default, deserialize_with = "present")]
    ext: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicWork {
    #[serde(deserialize_with = "object")]
    external_id: ExternalId,
    title: String,
    #[serde(default, deserialize_with = "present")]
    summary: Option<String>,
    #[serde(default, deserialize_with = "present")]
    body: Option<String>,
    #[serde(default, deserialize_with = "present")]
    body_format: Option<String>,
    #[serde(default, deserialize_with = "present")]
    published_at: Option<String>,
    #[serde(default, deserialize_with = "present")]
    published_at_ms: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    source_url: Option<String>,
    #[serde(default, deserialize_with = "present")]
    source_host: Option<String>,
    #[serde(default, deserialize_with = "present")]
    collection: Option<String>,
    #[serde(default, deserialize_with = "present")]
    is_paid: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    visibility: Option<String>,
    #[serde(default, deserialize_with = "present")]
    ext: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicMedia {
    #[serde(deserialize_with = "object")]
    external_id: ExternalId,
    name: String,
    #[serde(deserialize_with = "media_kind")]
    kind: MediaKind,
    #[serde(default, deserialize_with = "present")]
    mime: Option<String>,
    #[serde(default, deserialize_with = "media_role")]
    role: Option<MediaRole>,
    #[serde(default, deserialize_with = "present")]
    page_ordinal: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    collection: Option<String>,
    #[serde(default, deserialize_with = "present")]
    variant_key: Option<String>,
    #[serde(default, deserialize_with = "present")]
    is_preferred: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    width: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    height: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    duration_ms: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    source_url: Option<String>,
    #[serde(default, deserialize_with = "present")]
    source_host: Option<String>,
    #[serde(default, deserialize_with = "present")]
    source_rel_path: Option<String>,
    #[serde(skip)]
    explicit_source_root_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    ext: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalCompanion {
    companion: CompanionRole,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CompanionRole {
    Subtitle,
    Metadata,
}

/// An envelope whose immutable provider bytes passed strict structural validation.
pub struct PublicationMetadata(PublicMetadata);
pub const PUBLICATION_MEMBER_NAMESPACE: &str = "trove:publication-member";
pub const PUBLICATION_LOCATION_NAMESPACE: &str = "trove:publication-location";

/// Exact File evidence supplied by the publisher. The view source comes from
/// the registered plugin's view declaration. Import time belongs to the receipt.
#[derive(Clone, Copy, Default)]
pub struct PublishedFile<'a> {
    pub item_id: &'a str,
    pub file: Option<&'a ItemFile>,
    pub first_published_at_ms: Option<i64>,
    /// Time of a deliberate byte replacement through an import command.
    pub reimported_at_ms: Option<i64>,
    pub view: Option<&'a ProviderViewSpec>,
}

impl<'a> PublishedFile<'a> {
    fn view_source(self, provider: &str) -> Option<&'a str> {
        self.view
            .map(|view| view.id.as_str())
            .or_else(|| (provider == LOCAL_IMPORT_PROVIDER).then_some("local"))
    }
}

enum EdgePresentation<'a> {
    Plain,
    InitialFilename(&'a str),
    CreatorRole(&'a str),
}

fn derive_source_host(source_host: Option<&str>, source_url: Option<&str>) -> Option<String> {
    if let Some(host) = source_host {
        return Some(host.trim().to_ascii_lowercase());
    }
    let parsed = url::Url::parse(source_url?).ok()?;
    parsed.host_str().map(str::to_ascii_lowercase)
}

/// Validate a canonical public `http`/`https` source URL and reject
/// credential-bearing, userinfo-bearing, or signed/expiring download URLs.
fn validate_public_source_url(raw: &str, field: &str) -> Result<(), ConnectError> {
    nonempty(raw, 4096, field)?;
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
    for (key, _) in parsed.query_pairs() {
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
                | "auth_key"
                | "access_token"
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
        ) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} must not contain credentials or signed query parameters"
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
    if let Some(fragment) = parsed.fragment() {
        let frag_lower = fragment.to_ascii_lowercase();
        for pattern in [
            "access_token=",
            "token=",
            "signature=",
            "cookie=",
            "auth_key=",
        ] {
            if frag_lower.contains(pattern) {
                return Err(ConnectError::invalid_argument(format!(
                    "{field} must not contain credential fragments"
                )));
            }
        }
    }
    Ok(())
}

impl PublicationMetadata {
    pub fn work_external_id(&self) -> &ExternalId {
        &self.0.work.external_id
    }

    /// Stable logical occurrence before the publisher resolves bytes or a version.
    pub fn member_external_id(&self, provider: &str) -> Result<ExternalId, ConnectError> {
        self.0.member_external_id(provider)
    }

    /// A file-only target has the same identity before and after its bytes arrive.
    pub fn file_member_external_id(
        provider: &str,
        target: &str,
    ) -> Result<ExternalId, ConnectError> {
        let source = file_external_id(provider, target);
        member_external_id(provider, &source, &source)
    }

    /// The publisher and deletion fence use the same identity for a file-only
    /// target regardless of whether its source observed a companion role.
    pub fn target_member_external_id(
        provider: &str,
        target: &str,
        public_metadata: &[u8],
    ) -> Result<Option<ExternalId>, ConnectError> {
        if uses_file_identity(provider, public_metadata) {
            return Self::file_member_external_id(provider, target).map(Some);
        }
        match Self::parse(public_metadata) {
            Ok(public) => public.member_external_id(provider).map(Some),
            // Invalid envelopes remain errors for the per-target projection.
            Err(_) => Ok(None),
        }
    }

    /// Interpret durable evidence from source discovery. Local role evidence
    /// augments a file-only target without setting author, work, or file identity.
    pub fn from_target(
        provider: &str,
        target: &str,
        name: &str,
        file: &ItemFile,
        collection: Option<&str>,
        public_metadata: &[u8],
    ) -> Result<Self, ConnectError> {
        if !uses_file_identity(provider, public_metadata) {
            return Self::parse(public_metadata);
        }
        let mut publication = Self::from_file(provider, target, name, file, collection);
        if !public_metadata.is_empty() {
            let mut json = serde_json::Deserializer::from_slice(public_metadata);
            let evidence: LocalCompanion = object(&mut json)
                .and_then(|value| json.end().map(|()| value))
                .map_err(|_| ConnectError::invalid_argument("invalid local companion metadata"))?;
            publication.0.media.role = Some(match evidence.companion {
                CompanionRole::Subtitle => MediaRole::Subtitle,
                CompanionRole::Metadata => MediaRole::Metadata,
            });
        }
        Ok(publication)
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, ConnectError> {
        if bytes.len() > MAX_PUBLIC_METADATA_BYTES {
            return Err(ConnectError::invalid_argument(
                "public metadata exceeds the target size limit",
            ));
        }
        let mut json = serde_json::Deserializer::from_slice(bytes);
        let mut metadata: PublicMetadata = object(&mut json)
            .and_then(|value| json.end().map(|()| value))
            .map_err(|_| ConnectError::invalid_argument("invalid public publication metadata"))?;
        if let Some(author) = metadata.author.as_mut() {
            author.external_id.key()?;
            if let Some(title) = &author.title {
                nonempty(title, MAX_ITEM_TITLE_BYTES, "author title")?;
            }
            if let Some(role) = &author.role {
                nonempty(role, 128, "author role")?;
            }
            author.aliases.sort_unstable();
            author.aliases.dedup();
            for alias in &author.aliases {
                nonempty(alias, MAX_ITEM_TITLE_BYTES, "author alias")?;
            }
            if let Some(url) = &author.source_url {
                validate_public_source_url(url, "author source url")?;
            }
            if let Some(ext) = &author.ext {
                facts::validate_ext(ext)?;
            }
        }
        metadata.work.external_id.key()?;
        metadata.media.external_id.key()?;
        nonempty(&metadata.work.title, MAX_ITEM_TITLE_BYTES, "work title")?;
        if let Some(value) = &metadata.work.published_at {
            nonempty(value, 64, "work publication time")?;
            if metadata.work.published_at_ms.is_some() {
                return Err(ConnectError::invalid_argument(
                    "ambiguous work publication time",
                ));
            }
        }
        if let Some(summary) = &metadata.work.summary
            && (summary.contains('\0') || summary.len() > MAX_ITEM_BODY_BYTES)
        {
            return Err(ConnectError::invalid_argument("invalid work summary"));
        }
        if let Some(body) = &metadata.work.body
            && (body.contains('\0') || body.len() > MAX_ITEM_BODY_BYTES)
        {
            return Err(ConnectError::invalid_argument("invalid work body"));
        }
        if let Some(format) = &metadata.work.body_format {
            nonempty(format, 32, "work body format")?;
        }
        if let Some(url) = &metadata.work.source_url {
            validate_public_source_url(url, "work source url")?;
        }
        if let Some(host) = &metadata.work.source_host {
            nonempty(host, 255, "work source host")?;
        }
        if let Some(collection) = &metadata.work.collection {
            nonempty(collection, MAX_ITEM_TITLE_BYTES, "work collection")?;
        }
        if let Some(visibility) = &metadata.work.visibility {
            nonempty(visibility, 64, "work visibility")?;
        }
        if let Some(ext) = &metadata.work.ext {
            facts::validate_ext(ext)?;
        }
        nonempty(&metadata.media.name, MAX_ITEM_TITLE_BYTES, "media filename")?;
        if metadata.media.name.contains(['/', '\\'])
            || matches!(metadata.media.name.as_str(), "." | "..")
        {
            return Err(ConnectError::invalid_argument("invalid media filename"));
        }
        if let Some(mime) = &mut metadata.media.mime {
            *mime = normalize_mime(mime)
                .ok_or_else(|| ConnectError::invalid_argument("invalid media MIME type"))?;
        }
        if metadata.media.page_ordinal.is_some_and(|page| page <= 0) {
            return Err(ConnectError::invalid_argument("invalid media page ordinal"));
        }
        if let Some(collection) = &metadata.media.collection {
            nonempty(collection, MAX_ITEM_TITLE_BYTES, "media collection")?;
        }
        if let Some(variant) = &metadata.media.variant_key {
            nonempty(variant, 128, "media variant key")?;
        }
        for (value, label) in [
            (metadata.media.width, "media width"),
            (metadata.media.height, "media height"),
            (metadata.media.duration_ms, "media duration"),
        ] {
            if value.is_some_and(|n| n < 0) {
                return Err(ConnectError::invalid_argument(format!("invalid {label}")));
            }
        }
        if let Some(url) = &metadata.media.source_url {
            validate_public_source_url(url, "media source url")?;
        }
        if let Some(host) = &metadata.media.source_host {
            nonempty(host, 255, "media source host")?;
        }
        if let Some(ext) = &metadata.media.ext {
            facts::validate_ext(ext)?;
        }
        metadata.media.normalized_source_path()?;
        metadata.media.source_root_id()?;
        metadata.tags.sort_unstable();
        metadata.tags.dedup();
        for tag in &metadata.tags {
            nonempty(tag, MAX_ITEM_TITLE_BYTES, "public tag")?;
        }
        Ok(Self(metadata))
    }

    /// File-only sources contribute the canonical target and its visible name.
    /// Scope the digest by provider without publishing opaque target input.
    pub fn from_file(
        provider: &str,
        target: &str,
        name: &str,
        file: &ItemFile,
        collection: Option<&str>,
    ) -> Self {
        let external_id = file_external_id(provider, target);
        let mime = normalize_mime(&file.media_type);
        let kind = normalize_kind(None, mime.as_deref());
        Self(PublicMetadata {
            author: None,
            work: PublicWork {
                external_id: external_id.clone(),
                title: name.into(),
                published_at: None,
                published_at_ms: None,
                summary: None,
                body: None,
                body_format: None,
                source_url: None,
                source_host: None,
                collection: None,
                is_paid: None,
                visibility: None,
                ext: None,
            },
            media: PublicMedia {
                external_id,
                name: name.into(),
                kind: if kind == MediaKind::Unknown {
                    kind_from_extension(name)
                } else {
                    kind
                },
                mime,
                role: if name.starts_with("._") {
                    Some(MediaRole::Appledouble)
                } else if name == ".DS_Store" {
                    Some(MediaRole::Metadata)
                } else {
                    None
                },
                page_ordinal: None,
                collection: collection.map(str::to_owned),
                variant_key: None,
                is_preferred: None,
                width: None,
                height: None,
                duration_ms: None,
                source_url: None,
                source_host: None,
                source_rel_path: None,
                explicit_source_root_id: None,
                ext: None,
            },
            tags: Vec::new(),
        })
    }

    /// Attach verified local-import `(source_root_id, source_rel_path)` coordinates
    /// without publishing absolute host filesystem paths.
    pub fn with_source_location(
        mut self,
        root_id: Option<&str>,
        rel_path: &str,
    ) -> Result<Self, ConnectError> {
        let normalized = normalize_local_source_rel_path(rel_path)?;
        let validated_root = root_id.map(validate_source_root_id).transpose()?;
        self.0.media.source_rel_path = Some(normalized.rel_path);
        self.0.media.explicit_source_root_id = validated_root.map(str::to_owned);
        Ok(self)
    }
}

pub(super) fn validate_source_root_id(raw: &str) -> Result<&str, ConnectError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.contains('\\')
        || trimmed.split('/').any(|part| matches!(part, "." | ".."))
        || (trimmed.len() >= 2
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
            && trimmed.as_bytes()[1] == b':')
    {
        return Err(ConnectError::invalid_argument("invalid source root id"));
    }
    nonempty(trimmed, MAX_SOURCE_ROOT_ID_BYTES, "source root id")?;
    Ok(trimmed)
}

pub(super) fn normalize_local_source_rel_path(
    raw: &str,
) -> Result<NormalizedSourcePath, ConnectError> {
    if raw.starts_with('/')
        || (raw.len() >= 2 && raw.as_bytes()[0].is_ascii_alphabetic() && raw.as_bytes()[1] == b':')
    {
        return Err(ConnectError::invalid_argument(
            "source relative path must not be an absolute host path",
        ));
    }
    normalize_source_rel_path(raw)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NormalizedSourcePath {
    pub rel_path: String,
    pub parent_dir: String,
    pub leaf: String,
    pub dir_components: Vec<String>,
}

pub(super) fn normalize_source_rel_path(raw: &str) -> Result<NormalizedSourcePath, ConnectError> {
    if raw.contains('\0') || raw.contains('\\') {
        return Err(ConnectError::invalid_argument(
            "invalid source relative path",
        ));
    }
    let segments: Vec<&str> = raw.split('/').filter(|part| !part.is_empty()).collect();
    if segments.is_empty() || segments.len() > MAX_SOURCE_REL_PATH_DEPTH {
        return Err(ConnectError::invalid_argument(
            "invalid source relative path",
        ));
    }
    for segment in &segments {
        if matches!(*segment, "." | "..")
            || segment.trim().is_empty()
            || segment.len() > MAX_ITEM_TITLE_BYTES
        {
            return Err(ConnectError::invalid_argument(
                "invalid source relative path",
            ));
        }
    }
    let rel_path = segments.join("/");
    if rel_path.len() > MAX_SOURCE_REL_PATH_BYTES {
        return Err(ConnectError::invalid_argument(
            "invalid source relative path",
        ));
    }
    let parent_dir = super::normalize::source_parent_dir(&rel_path);
    let dir_components = super::normalize::source_directory_components(&rel_path);
    let leaf = (*segments.last().unwrap_or(&"")).to_owned();
    Ok(NormalizedSourcePath {
        rel_path,
        parent_dir,
        leaf,
        dir_components,
    })
}

impl PublicMedia {
    pub(super) fn normalized_source_path(
        &self,
    ) -> Result<Option<NormalizedSourcePath>, ConnectError> {
        if let Some(raw) = self.source_rel_path.as_deref() {
            return normalize_source_rel_path(raw).map(Some);
        }
        if let Some(raw) = self
            .ext
            .as_ref()
            .and_then(|ext| ext.get("source_rel_path"))
            .and_then(Value::as_str)
            && !raw.is_empty()
        {
            return normalize_source_rel_path(raw).map(Some);
        }
        Ok(None)
    }

    pub(super) fn source_root_id(&self) -> Result<Option<&str>, ConnectError> {
        if let Some(root) = self.explicit_source_root_id.as_deref() {
            return validate_source_root_id(root).map(Some);
        }
        let Some(raw) = self
            .ext
            .as_ref()
            .and_then(|ext| ext.get("root_folder_id"))
            .and_then(Value::as_str)
        else {
            return Ok(None);
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        validate_source_root_id(trimmed).map(Some)
    }
}

pub(super) fn publication_location_external_id(
    artifact_external_id: &ExternalId,
    root_id: &str,
) -> ExternalId {
    ExternalId {
        namespace: PUBLICATION_LOCATION_NAMESPACE.into(),
        value: format!("location:{root_id}:{}", artifact_external_id.value),
    }
}

fn uses_file_identity(provider: &str, public_metadata: &[u8]) -> bool {
    provider == LOCAL_IMPORT_PROVIDER || public_metadata.is_empty()
}

impl PublicMetadata {
    fn member_external_id(&self, provider: &str) -> Result<ExternalId, ConnectError> {
        member_external_id(provider, &self.work.external_id, &self.media.external_id)
    }
}

fn file_external_id(provider: &str, target: &str) -> ExternalId {
    ExternalId {
        namespace: provider.into(),
        value: blake3::hash(target.as_bytes()).to_hex().to_string(),
    }
}

fn member_external_id(
    provider: &str,
    work: &ExternalId,
    media: &ExternalId,
) -> Result<ExternalId, ConnectError> {
    let identity = serde_json::to_vec(&(provider, work, media))
        .map_err(|_| ConnectError::internal("invalid publication member identity"))?;
    Ok(ExternalId {
        namespace: PUBLICATION_MEMBER_NAMESPACE.into(),
        value: blake3::hash(&identity).to_hex().to_string(),
    })
}

fn kind_from_extension(name: &str) -> MediaKind {
    let extension = std::path::Path::new(name)
        .extension()
        .and_then(|value| value.to_str())
        .map(str::to_ascii_lowercase);
    match extension.as_deref() {
        Some(
            "mp4" | "m4v" | "mkv" | "webm" | "mov" | "avi" | "mpeg" | "mpg" | "ts" | "wmv" | "flv",
        ) => MediaKind::Video,
        Some(
            "jpg" | "jpeg" | "png" | "gif" | "webp" | "tif" | "tiff" | "heic" | "avif" | "bmp",
        ) => MediaKind::Image,
        Some("mp3" | "m4a" | "wav" | "flac" | "ogg" | "opus" | "aac") => MediaKind::Audio,
        Some("zip" | "7z" | "rar" | "tar" | "gz") => MediaKind::Archive,
        Some("pdf" | "txt" | "rtf" | "doc" | "docx") => MediaKind::Document,
        _ => MediaKind::Unknown,
    }
}

impl PublicWork {
    fn published_fact(&self, key: &str) -> Option<facts::TimeFact> {
        let (field, raw) = if let Some(text) = &self.published_at {
            ("/work/published_at", TimeInput::Text(text.clone()))
        } else {
            (
                "/work/published_at_ms",
                TimeInput::EpochMilliseconds(self.published_at_ms?),
            )
        };
        Some(normalize_time(
            TimeField::Published,
            Some(raw),
            FactOrigin {
                source_key: key.into(),
                field: field.into(),
            },
            None,
        ))
    }

    /// Return the full body text that requires a `trove:work_body` Text subitem:
    /// - when `body` exceeds `MAX_SUMMARY_BYTES` (2 KiB), OR
    /// - when both `summary` and a distinct non-empty `body` are supplied (even `<= 2 KiB`), OR
    /// - when `body` is absent and `summary` exceeds `MAX_SUMMARY_BYTES`.
    pub(super) fn body_document(&self) -> Option<&str> {
        if let Some(body) = self.body.as_deref() {
            if body.len() > MAX_SUMMARY_BYTES {
                return Some(body);
            }
            if let Some(summary) = self.summary.as_deref()
                && !body.is_empty()
                && body != summary
            {
                return Some(body);
            }
            None
        } else if let Some(summary) = self.summary.as_deref() {
            (summary.len() > MAX_SUMMARY_BYTES).then_some(summary)
        } else {
            None
        }
    }

    /// True when the metadata envelope explicitly supplies replacement body or
    /// summary text (as opposed to omitting both fields).
    fn replaces_body_text(&self) -> bool {
        self.body.is_some() || self.summary.is_some()
    }

    fn inline_summary(&self) -> Option<String> {
        if let Some(summary) = self.summary.as_deref() {
            Some(facts::truncate_summary(summary).to_owned())
        } else {
            self.body
                .as_deref()
                .map(|body| facts::truncate_summary(body).to_owned())
        }
    }

    fn properties(&self, provider: &str) -> Result<ItemProperties, ConnectError> {
        let key = self.external_id.key()?;
        let times = self.published_fact(&key).into_iter().collect();
        let mut properties = facts::fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(provider.into()),
                key,
            }),
            times,
            ..Facts::default()
        })?;
        if let Some(summary) = self.inline_summary() {
            properties.insert(SUMMARY_PROPERTY.into(), summary.into());
        }
        if let Some(format) = &self.body_format {
            properties.insert(facts::BODY_FORMAT_PROPERTY.into(), format.clone().into());
        }
        if let Some(url) = &self.source_url {
            properties.insert(facts::SOURCE_URL.into(), url.clone().into());
        }
        if let Some(host) =
            derive_source_host(self.source_host.as_deref(), self.source_url.as_deref())
        {
            properties.insert(facts::SOURCE_HOST.into(), host.into());
        }
        if let Some(is_paid) = self.is_paid {
            properties.insert(facts::IS_PAID.into(), is_paid.into());
        }
        if let Some(visibility) = &self.visibility {
            properties.insert(facts::VISIBILITY.into(), visibility.clone().into());
        }
        if let Some(ext) = &self.ext
            && !ext.is_empty()
        {
            properties.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
        }
        Ok(properties)
    }
}

fn check_binding(item: &Item, key: &str, value: &str) -> Result<(), ConnectError> {
    if item
        .properties
        .get(key)
        .is_some_and(|stored| stored.as_str() != Some(value))
    {
        return Err(ConnectError::failed_precondition(
            "publication conflicts with an existing catalog identity",
        ));
    }
    Ok(())
}

fn update_properties(
    item: &Item,
    mut properties: ItemProperties,
    mutations: &mut Vec<ItemMutation>,
) -> Result<(), ConnectError> {
    if let Some(Value::Object(patch)) = properties.remove(facts::EXT_PROPERTY) {
        let existing_ext = item
            .properties
            .get(facts::EXT_PROPERTY)
            .and_then(Value::as_object);
        mutations.extend(facts::ext_patch_mutations(
            ItemRef::Id(item.summary.id.clone()),
            existing_ext,
            &patch,
        )?);
    }
    if let Some(dates) = properties
        .get_mut(facts::DATE_FACTS)
        .and_then(Value::as_object_mut)
    {
        // Keep facts from other source observations.
        if let Some(previous) = item
            .properties
            .get(facts::DATE_FACTS)
            .and_then(Value::as_object)
        {
            for (field, fact) in previous {
                dates.entry(field.clone()).or_insert_with(|| fact.clone());
            }
        }
        for field in TimeField::ALL {
            let civil = field.civil_property();
            if !properties.contains_key(field.property()) || !item.properties.contains_key(civil) {
                continue;
            }
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(item.summary.id.clone()),
                key: civil.into(),
                value: None,
            });
        }
    }
    for (key, value) in properties {
        if item.properties.get(&key) != Some(&value) {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(item.summary.id.clone()),
                key,
                value: Some(value),
            });
        }
    }
    Ok(())
}

impl Catalog<'_> {
    /// Apply the allowlisted JSON envelope to the live File UUID from the
    /// publication receipt. Initialize the catalog before processing a job.
    /// A concurrent change to the applied version permits one fresh attempt.
    /// The caller may acknowledge the pending projection after this succeeds.
    pub async fn project_publication(
        &self,
        provider: &str,
        file_item_id: &str,
        public_metadata: &[u8],
    ) -> Result<(), ConnectError> {
        let public = PublicationMetadata::parse(public_metadata)?;
        self.project_metadata(
            provider,
            PublishedFile {
                item_id: file_item_id,
                ..PublishedFile::default()
            },
            &public,
        )
        .await
    }

    /// Apply an already parsed envelope. Errors here can depend on live Catalog or storage state.
    pub async fn project_metadata(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
    ) -> Result<(), ConnectError> {
        let version = self.library.state().await?.applied_version;
        let result = self
            .project_metadata_at(provider, file, public, version.clone())
            .await;
        if let Err(error) = &result
            && error.code == ErrorCode::Aborted
        {
            let current = self.library.state().await?.applied_version;
            if current != version {
                return self
                    .project_metadata_at(provider, file, public, current)
                    .await;
            }
        }
        result
    }

    /// Apply only against the version the host observed before checking member visibility.
    pub async fn project_metadata_at(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        version: ItemVersion,
    ) -> Result<(), ConnectError> {
        nonempty(provider, 1024, "publication provider")?;
        let mutations = self
            .publication_mutations(provider, file, public, None)
            .await?;
        let mut created_work_body = None;
        let post_apply_version = if mutations.is_empty() {
            // Each query has its own snapshot. A no-op requires one consistent version.
            if self.library.state().await?.applied_version != version {
                return Err(ConnectError::aborted(
                    "catalog changed while reading the publication",
                ));
            }
            version
        } else {
            // Weft binds command replay to the expected version and mutations.
            let payload = serde_json::to_vec(&(&version, &mutations))
                .map_err(|_| ConnectError::internal("invalid publication command"))?;
            let command = format!("trove:catalog:publication:{}", blake3::hash(&payload));
            let result = self
                .library
                .apply(command, Some(version), mutations)
                .await?;
            if !result.receipt.applied || !result.receipt.durable {
                return Err(ConnectError::failed_precondition(
                    "publication was not applied",
                ));
            }
            created_work_body = result.created_items.get(WORK_BODY_TEMP_ID).cloned();
            result.state.applied_version
        };
        self.finalize_publication_body(
            public,
            None,
            created_work_body.as_deref(),
            &post_apply_version,
        )
        .await
    }

    /// Write or verify a publication's `trove:work_body` text after applying its
    /// graph mutations (shared with subscribed-member & retained-work projection).
    ///
    /// Fences the body write against `expected_graph_version` (the catalog version
    /// immediately after the graph mutation batch) so a paused older publication
    /// cannot overwrite a newer publication's body text.
    pub async fn finalize_publication_body(
        &self,
        metadata: &PublicationMetadata,
        work_id: Option<&str>,
        created_work_body_id: Option<&str>,
        expected_graph_version: &ItemVersion,
    ) -> Result<(), ConnectError> {
        let Some(body_text) = metadata.0.work.body_document() else {
            return Ok(());
        };
        if self.library.state().await?.applied_version != *expected_graph_version {
            return Err(ConnectError::aborted(
                "catalog changed before finalizing publication work body",
            ));
        }
        let body_id = if let Some(id) = created_work_body_id {
            id.to_owned()
        } else {
            let resolved_work_id = if let Some(id) = work_id {
                id.to_owned()
            } else {
                let works = self
                    .lookup(
                        Some(WORK_TYPE.into()),
                        metadata.0.work.external_id.clone(),
                        String::new(),
                        2,
                    )
                    .await?;
                let [work] = works.entries.as_slice() else {
                    return Err(ConnectError::failed_precondition(
                        "work missing after publication",
                    ));
                };
                work.item.id.clone()
            };
            self.find_work_body(&resolved_work_id)
                .await?
                .map(|item| item.summary.id)
                .ok_or_else(|| {
                    ConnectError::failed_precondition("work body missing after publication")
                })?
        };
        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: body_id.clone(),
        };
        let current = self.library.client.item_body_get(key).await?;
        if self.library.state().await?.applied_version != *expected_graph_version {
            return Err(ConnectError::aborted(
                "catalog changed while reading publication work body",
            ));
        }
        if created_work_body_id.is_some()
            && current
                .text
                .as_deref()
                .is_some_and(|existing| !existing.is_empty() && existing != body_text)
        {
            return Err(ConnectError::aborted(
                "newly created work body was concurrently modified",
            ));
        }
        self.write_work_body_text(&body_id, body_text, Some(&current.state.applied_version))
            .await
    }

    /// Lazily create, update, or retire a `trove:work`'s body.
    ///
    /// - When `text.len() <= MAX_SUMMARY_BYTES` (2 KiB): stores `text` inline
    ///   in `trove:summary` on the `trove:work` Metadata item and retires any
    ///   obsolete `trove:has_body` -> `trove:work_body` item in the same batch.
    ///   Returns `Ok(None)`.
    /// - When `text.len() > MAX_SUMMARY_BYTES`: stores a 2 KiB UTF-8 prefix in
    ///   `trove:summary`, lazily creates (or reuses) the single `trove:work_body`
    ///   (`ItemContentKind::Text`) linked via `trove:has_body`, and writes the
    ///   full text into its body document. Returns `Ok(Some(work_body_id))`.
    pub async fn upsert_work_body(
        &self,
        work_id: &str,
        text: &str,
        format: Option<&str>,
    ) -> Result<Option<String>, ConnectError> {
        if text.contains('\0') || text.len() > MAX_ITEM_BODY_BYTES {
            return Err(ConnectError::invalid_argument("invalid work body text"));
        }
        if let Some(format) = format {
            nonempty(format, 32, "work body format")?;
        }
        let observed_version = self.library.state().await?.applied_version;
        let work = self.get(work_id.to_owned()).await?;
        if !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            return Err(ConnectError::invalid_argument("item is not a trove:work"));
        }
        let summary = facts::truncate_summary(text);
        let mut mutations = Vec::new();
        if work
            .properties
            .get(SUMMARY_PROPERTY)
            .and_then(Value::as_str)
            != Some(summary)
        {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: SUMMARY_PROPERTY.into(),
                value: Some(summary.into()),
            });
        }
        let existing_body = self.find_work_body_with_edge(work_id).await?;
        if text.len() <= MAX_SUMMARY_BYTES {
            if let Some((edge_id, body)) = existing_body {
                mutations.push(ItemMutation::Unlink { edge_id });
                mutations.push(ItemMutation::Delete {
                    item: ItemRef::Id(body.summary.id),
                });
            }
            if !mutations.is_empty() {
                let payload = serde_json::to_vec(&(&observed_version, work_id, &mutations))
                    .map_err(|_| ConnectError::internal("invalid work summary command"))?;
                let cmd = format!("trove:catalog:work-summary:{}", blake3::hash(&payload));
                self.library
                    .apply(cmd, Some(observed_version), mutations)
                    .await?;
            }
            return Ok(None);
        }
        let existing_id = existing_body
            .as_ref()
            .map(|(_, item)| item.summary.id.clone());
        match existing_body {
            Some((_, body)) => {
                if let Some(format) = format
                    && body
                        .properties
                        .get(facts::BODY_FORMAT_PROPERTY)
                        .and_then(Value::as_str)
                        != Some(format)
                {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(body.summary.id),
                        key: facts::BODY_FORMAT_PROPERTY.into(),
                        value: Some(format.into()),
                    });
                }
            }
            None => {
                mutations.push(work_body_mutation(
                    WORK_BODY_TEMP_ID.into(),
                    work.summary.title.clone(),
                    format,
                )?);
                mutations.push(assertion_mutation(
                    "work-body-edge".into(),
                    HAS_BODY_RELATION.into(),
                    ItemRef::Id(work_id.to_owned()),
                    ItemRef::Temp(WORK_BODY_TEMP_ID.into()),
                    Assertion {
                        source: "trove:work_body".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )?);
            }
        }
        let (body_id, post_apply_version) = if !mutations.is_empty() {
            let payload = serde_json::to_vec(&(&observed_version, work_id, &mutations))
                .map_err(|_| ConnectError::internal("invalid work body command"))?;
            let cmd = format!("trove:catalog:work-body-link:{}", blake3::hash(&payload));
            let applied = self
                .library
                .apply(cmd, Some(observed_version), mutations)
                .await?;
            let id = existing_id
                .or_else(|| applied.created_items.get(WORK_BODY_TEMP_ID).cloned())
                .ok_or_else(|| ConnectError::internal("missing created work body item"))?;
            (id, applied.state.applied_version)
        } else {
            let id = existing_id
                .ok_or_else(|| ConnectError::internal("missing existing work body item"))?;
            (id, observed_version)
        };
        if self.library.state().await?.applied_version != post_apply_version {
            return Err(ConnectError::aborted(
                "catalog changed before writing work body text",
            ));
        }
        self.write_work_body_text(&body_id, text, None).await?;
        Ok(Some(body_id))
    }

    async fn find_work_body(&self, work_id: &str) -> Result<Option<Item>, ConnectError> {
        Ok(self
            .find_work_body_with_edge(work_id)
            .await?
            .map(|(_, item)| item))
    }

    async fn find_work_body_with_edge(
        &self,
        work_id: &str,
    ) -> Result<Option<(String, Item)>, ConnectError> {
        let page = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.to_owned(),
                        relation: HAS_BODY_RELATION.into(),
                    },
                    predicate: ItemFilter {
                        types: vec![WORK_BODY_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await?;
        match page.entries.as_slice() {
            [] => Ok(None),
            [entry] => {
                let edge_id = entry
                    .edge
                    .as_ref()
                    .map(|edge| edge.id.clone())
                    .ok_or_else(|| ConnectError::internal("missing has_body edge"))?;
                let item = self.library.get(entry.item.id.clone()).await?;
                Ok(Some((edge_id, item)))
            }
            _ => Err(ConnectError::failed_precondition(
                "work has multiple trove:work_body items",
            )),
        }
    }

    async fn write_work_body_text(
        &self,
        body_item_id: &str,
        text: &str,
        expected_body_version: Option<&ItemVersion>,
    ) -> Result<(), ConnectError> {
        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: body_item_id.to_owned(),
        };
        let current = self.library.client.item_body_get(key.clone()).await?;
        if let Some(expected) = expected_body_version
            && current.state.applied_version != *expected
        {
            return Err(ConnectError::aborted("work body changed before write"));
        }
        if current.text.as_deref() == Some(text) {
            return Ok(());
        }
        let payload = serde_json::to_vec(&(body_item_id, &current.state.applied_version, text))
            .map_err(|_| ConnectError::internal("invalid work body edit command"))?;
        let command_id = format!("trove:catalog:work-body:{}", blake3::hash(&payload));
        self.library
            .client
            .item_body_edit(EditItemBody {
                key,
                command_id,
                expected_version: Some(current.state.applied_version),
                text: text.to_owned(),
            })
            .await?;
        Ok(())
    }

    /// Plan a publication against an observed version. The library authority
    /// can identify a Work retained by one of its own member deletions.
    pub async fn publication_mutations(
        &self,
        provider: &str,
        publication: PublishedFile<'_>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
    ) -> Result<Vec<ItemMutation>, ConnectError> {
        let public = &metadata.0;
        let file = self.library.get(publication.item_id.into()).await?;
        if !file.summary.alive || file.summary.kind != ItemContentKind::File {
            return Err(ConnectError::invalid_argument(
                "publication requires a live File item",
            ));
        }
        if publication.file.is_some() && file.summary.file.as_ref() != publication.file {
            return Err(ConnectError::aborted("published File version has changed"));
        }
        let source_provider = publication.view_source(provider).unwrap_or(provider);
        let mut mutations = Vec::new();
        let author = if let Some(author) = &public.author {
            let mut author_props =
                ItemProperties::from([(facts::SOURCE_PROVIDER.into(), source_provider.into())]);
            if publication.view_source(provider).is_some() {
                author_props.insert(PUBLICATION_PROVIDER.into(), provider.into());
            }
            if !author.aliases.is_empty() {
                author_props.insert(
                    facts::ALIASES_PROPERTY.into(),
                    serde_json::json!(author.aliases),
                );
            }
            if let Some(url) = &author.source_url {
                author_props.insert(facts::SOURCE_URL.into(), url.clone().into());
            }
            if let Some(ext) = &author.ext
                && !ext.is_empty()
            {
                author_props.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
            }
            Some(
                self.publication_record(
                    "author".into(),
                    PUBLIC_IDENTITY_TYPE,
                    &author.external_id,
                    author.title.as_deref(),
                    author_props,
                    &mut mutations,
                )
                .await?,
            )
        } else {
            None
        };
        let mut work_properties = public.work.properties(source_provider)?;
        if publication.view_source(provider).is_some() {
            work_properties.insert(PUBLICATION_PROVIDER.into(), provider.into());
        }
        let work = if let Some(item) = retained_work {
            let key = public.work.external_id.key()?;
            if !item.summary.types.iter().any(|ty| ty == WORK_TYPE)
                || item
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(Value::as_str)
                    != Some(key.as_str())
            {
                return Err(ConnectError::failed_precondition(
                    "retained Work identity differs",
                ));
            }
            update_publication_record(
                item,
                WORK_TYPE,
                Some(&public.work.title),
                work_properties,
                &mut mutations,
            )?
        } else {
            self.publication_record(
                "work".into(),
                WORK_TYPE,
                &public.work.external_id,
                Some(&public.work.title),
                work_properties,
                &mut mutations,
            )
            .await?
        };
        if public.work.body_document().is_some() {
            let existing_body = match &work {
                ItemRef::Id(work_id) => self.find_work_body(work_id).await?,
                ItemRef::Temp(_) => None,
            };
            match existing_body {
                Some(body) => {
                    if let Some(format) = public.work.body_format.as_deref()
                        && body
                            .properties
                            .get(facts::BODY_FORMAT_PROPERTY)
                            .and_then(Value::as_str)
                            != Some(format)
                    {
                        mutations.push(ItemMutation::SetProperty {
                            item: ItemRef::Id(body.summary.id),
                            key: facts::BODY_FORMAT_PROPERTY.into(),
                            value: Some(format.into()),
                        });
                    }
                }
                None => {
                    mutations.push(work_body_mutation(
                        WORK_BODY_TEMP_ID.into(),
                        public.work.title.clone(),
                        public.work.body_format.as_deref(),
                    )?);
                    self.publication_edge(
                        HAS_BODY_RELATION,
                        &work,
                        &ItemRef::Temp(WORK_BODY_TEMP_ID.into()),
                        provider,
                        EdgePresentation::Plain,
                        &mut mutations,
                    )
                    .await?;
                }
            }
        } else if public.work.replaces_body_text()
            && let ItemRef::Id(work_id) = &work
            && let Some((edge_id, body)) = self.find_work_body_with_edge(work_id).await?
        {
            mutations.push(ItemMutation::Unlink { edge_id });
            mutations.push(ItemMutation::Delete {
                item: ItemRef::Id(body.summary.id),
            });
        }
        if let Some(author_ref) = author {
            let role = public
                .author
                .as_ref()
                .and_then(|author| author.role.as_deref())
                .or_else(|| {
                    publication
                        .view
                        .map(ProviderViewSpec::effective_creator_role)
                })
                .unwrap_or("author");
            self.publication_edge(
                AUTHORED_RELATION,
                &author_ref,
                &work,
                provider,
                EdgePresentation::CreatorRole(role),
                &mut mutations,
            )
            .await?;
        }
        self.publication_edge(
            WORK_FILE_RELATION,
            &work,
            &ItemRef::Id(publication.item_id.into()),
            provider,
            EdgePresentation::InitialFilename(&public.media.name),
            &mut mutations,
        )
        .await?;
        self.publication_member(provider, publication, public, &work, &file, &mut mutations)
            .await?;
        for (index, tag) in public.tags.iter().enumerate() {
            let external_id = ExternalId {
                namespace: provider.into(),
                value: tag.clone(),
            };
            let mut tag_props =
                ItemProperties::from([(facts::SOURCE_PROVIDER.into(), source_provider.into())]);
            if publication.view_source(provider).is_some() {
                tag_props.insert(PUBLICATION_PROVIDER.into(), provider.into());
            }
            let target = self
                .publication_record(
                    format!("tag-{index}"),
                    TAG_TYPE,
                    &external_id,
                    Some(tag),
                    tag_props,
                    &mut mutations,
                )
                .await?;
            self.publication_edge(
                WORK_TAG_RELATION,
                &work,
                &target,
                provider,
                EdgePresentation::Plain,
                &mut mutations,
            )
            .await?;
        }
        Ok(mutations)
    }

    async fn publication_record(
        &self,
        temp: String,
        type_id: &str,
        external_id: &ExternalId,
        title: Option<&str>,
        properties: ItemProperties,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<ItemRef, ConnectError> {
        if type_id == PUBLIC_IDENTITY_TYPE {
            let subscriptions = self
                .lookup(
                    Some(SUBSCRIPTION_TYPE.into()),
                    external_id.clone(),
                    String::new(),
                    2,
                )
                .await?;
            if subscriptions
                .entries
                .iter()
                .any(|entry| !entry.item.types.iter().any(|ty| ty == PUBLIC_IDENTITY_TYPE))
            {
                return Err(ConnectError::failed_precondition(
                    "author identity already belongs to a collection subscription",
                ));
            }
        }
        let matches = self
            .lookup(Some(type_id.into()), external_id.clone(), String::new(), 2)
            .await?;
        match matches.entries.as_slice() {
            [] => {
                mutations.push(record_mutation(
                    temp.clone(),
                    Record {
                        type_id: type_id.into(),
                        title: title.unwrap_or_default().into(),
                        external_id: Some(external_id.clone()),
                        properties,
                    },
                )?);
                Ok(ItemRef::Temp(temp))
            }
            [entry] => {
                let item = self.library.get(entry.item.id.clone()).await?;
                update_publication_record(&item, type_id, title, properties, mutations)
            }
            _ => Err(ConnectError::failed_precondition(
                "ambiguous catalog external identity",
            )),
        }
    }

    async fn publication_edge(
        &self,
        relation: &str,
        parent: &ItemRef,
        child: &ItemRef,
        provider: &str,
        presentation: EdgePresentation<'_>,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<(), ConnectError> {
        let (name, role) = match presentation {
            EdgePresentation::Plain => (None, None),
            EdgePresentation::InitialFilename(name) => (Some(name), None),
            EdgePresentation::CreatorRole(role) => (None, Some(role)),
        };
        if let (ItemRef::Id(parent_id), ItemRef::Id(child_id)) = (parent, child) {
            let mut properties = vec![equal(SOURCE_PROPERTY, ItemScalar::String(provider.into()))];
            if let Some(role) = role {
                properties.push(equal(ROLE_PROPERTY, ItemScalar::String(role.into())));
            }
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Children {
                            parent: parent_id.clone(),
                            relation: relation.into(),
                        },
                        predicate: ItemPredicate::And {
                            predicates: vec![
                                ItemPredicate::Ids {
                                    ids: vec![child_id.clone()],
                                },
                                ItemPredicate::ScopeEdge {
                                    predicate: ItemFilter {
                                        types: Vec::new(),
                                        properties,
                                    }
                                    .into(),
                                },
                            ],
                        },
                        order: Vec::new(),
                    },
                    String::new(),
                    2,
                )
                .await?;
            match page.entries.as_slice() {
                [] => {}
                // Work to File is a content association. Exact file names can
                // differ between this Work's members bound to the same File.
                [_] => return Ok(()),
                _ => {
                    return Err(ConnectError::failed_precondition(
                        "ambiguous publication assertion",
                    ));
                }
            }
        }
        let temp = format!("edge-{}", mutations.len());
        let mut mutation = assertion_mutation(
            temp,
            relation.into(),
            parent.clone(),
            child.clone(),
            Assertion {
                source: provider.into(),
                confirmed: false,
                role: role.map(str::to_owned),
                properties: Default::default(),
            },
        )?;
        if let (Some(filename), ItemMutation::Link { name, .. }) = (name, &mut mutation) {
            *name = filename.into();
        }
        mutations.push(mutation);
        Ok(())
    }
}

fn update_publication_record(
    item: &Item,
    type_id: &str,
    title: Option<&str>,
    mut properties: ItemProperties,
    mutations: &mut Vec<ItemMutation>,
) -> Result<ItemRef, ConnectError> {
    if item.summary.kind != ItemContentKind::Metadata
        || (type_id == PUBLIC_IDENTITY_TYPE
            && !item.summary.types.iter().any(|ty| ty == AUTHOR_TYPE))
    {
        return Err(ConnectError::failed_precondition(
            "catalog identity is not metadata",
        ));
    }
    if let Some(source) = properties
        .get(facts::SOURCE_PROVIDER)
        .and_then(|v| v.as_str())
    {
        let registered_provider = properties.get(PUBLICATION_PROVIDER).and_then(Value::as_str);
        let stored_provider = item
            .properties
            .get(PUBLICATION_PROVIDER)
            .and_then(Value::as_str);
        if let Some(provider) = registered_provider {
            check_binding(item, PUBLICATION_PROVIDER, provider)?;
            if item
                .properties
                .get(facts::SOURCE_PROVIDER)
                .and_then(Value::as_str)
                != Some(provider)
            {
                check_binding(item, facts::SOURCE_PROVIDER, source)?;
            }
        } else if stored_provider == Some(source) {
            // Replay without a registered View leaves the recorded
            // display source intact while validating its publisher.
            properties.remove(facts::SOURCE_PROVIDER);
        } else if stored_provider.is_some() {
            check_binding(item, PUBLICATION_PROVIDER, source)?;
        } else {
            check_binding(item, facts::SOURCE_PROVIDER, source)?;
        }
    }
    update_properties(item, properties, mutations)?;
    let id = ItemRef::Id(item.summary.id.clone());
    if let Some(title) = title
        && type_id == WORK_TYPE
        && item.summary.title != title
    {
        mutations.push(ItemMutation::SetTitle {
            item: id.clone(),
            title: title.into(),
        });
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_source_rel_path_handles_slashes_nesting_and_rejects_traversal() {
        assert_eq!(
            normalize_source_rel_path("dir_a/dir_b/clip.mp4").unwrap(),
            NormalizedSourcePath {
                rel_path: "dir_a/dir_b/clip.mp4".into(),
                parent_dir: "dir_a/dir_b".into(),
                leaf: "clip.mp4".into(),
                dir_components: vec!["dir_a".into(), "dir_b".into()],
            }
        );
        assert_eq!(
            normalize_source_rel_path("///dir_a//dir_b///clip.mp4/").unwrap(),
            NormalizedSourcePath {
                rel_path: "dir_a/dir_b/clip.mp4".into(),
                parent_dir: "dir_a/dir_b".into(),
                leaf: "clip.mp4".into(),
                dir_components: vec!["dir_a".into(), "dir_b".into()],
            }
        );
        assert_eq!(
            normalize_source_rel_path("/top.mp4").unwrap(),
            NormalizedSourcePath {
                rel_path: "top.mp4".into(),
                parent_dir: String::new(),
                leaf: "top.mp4".into(),
                dir_components: Vec::new(),
            }
        );
        for invalid in [
            "",
            "/",
            "///",
            " ",
            "dir/ /clip.mp4",
            ".",
            "..",
            "./clip.mp4",
            "../escape.mp4",
            "dir_a/../escape.mp4",
            "dir_a/./clip.mp4",
            "dir_a/..",
            "dir_a\\clip.mp4",
            "dir_a/\0clip.mp4",
        ] {
            let err = normalize_source_rel_path(invalid).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::InvalidArgument,
                "expected InvalidArgument for {invalid:?}"
            );
        }
    }

    #[test]
    fn validate_public_source_url_accepts_canonical_and_rejects_signed_or_credentialed_urls() {
        for valid in [
            "https://example.org/watch?v=abc123",
            "https://example.org/view?viewkey=deadbeef01",
            "https://example.org/item?id=42&page=2&lang=en",
            "http://example.org/posts/2026/sample",
            "https://example.org/series/12?key=public-lookup",
        ] {
            validate_public_source_url(valid, "source url")
                .unwrap_or_else(|err| panic!("expected canonical URL {valid} to pass, got {err}"));
        }
        for rejected in [
            "ftp://example.org/file.mp4",
            "file:///Users/alice/video.mp4",
            "javascript:alert(1)",
            "https://user:secret@example.org/post/1",
            "https://token@example.org/post/1",
            "https://cdn.example.org/v.mp4?Signature=abc",
            "https://cdn.example.org/v.mp4?X-Amz-Signature=deadbeef&X-Amz-Credential=foo",
            "https://cdn.example.org/v.mp4?Key-Pair-Id=K123&Policy=eyJ",
            "https://cdn.example.org/v.mp4?auth_key=12345-0-0-deadbeef",
            "https://cdn.example.org/v.mp4?access_token=tok_123",
            "https://cdn.example.org/v.mp4?token=abc",
            "https://cdn.example.org/v.mp4?cookie=sid123",
            "https://cdn.example.org/v.mp4?Expires=1700000000",
            "https://cdn.example.org/v.mp4?sig=deadbeef",
            "https://cdn.example.org/v.mp4?session=s1",
            "https://cdn.example.org/v.mp4?exp=1700000000&hash=deadbeef",
            "https://cdn.example.org/v.mp4?e=1700000000&key=deadbeef",
            "https://cdn.example.org/~hmac=abcdef/v.mp4",
            "https://cdn.example.org/hdnea=exp=123~hmac=abc/v.mp4",
            "https://example.org/view#access_token=secret",
        ] {
            let err = validate_public_source_url(rejected, "source url").unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::InvalidArgument,
                "expected InvalidArgument for {rejected:?}"
            );
        }
    }
}
