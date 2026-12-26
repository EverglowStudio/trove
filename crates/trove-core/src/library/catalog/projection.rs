//! Project a provider's public metadata onto a published File or zero-media Work.
mod batches;
mod members;
mod patch;
mod promote;
mod quality;
mod references;

pub use references::{
    PENDING_QUOTE_PROPERTY, PENDING_REPLY_PROPERTY, WORK_REFERENCES_PROPERTY, WorkReferences,
};

pub use quality::{
    QUALITY_ARCHIVE, QUALITY_DIRECT, QUALITY_KEY, QUALITY_REVISION_KEY, QUALITY_VERIFIED,
    RESIZED_VARIANT, SOURCE_VARIANT,
};

pub use super::facts::{
    LOCKED_FIELDS_PROPERTY, MAX_EXT_BYTES, MAX_SUMMARY_BYTES, SUMMARY_PROPERTY,
};
pub use super::identity::{
    AccountScope, LocalMemberIdentity, LocalPromotionEvidence,
    MEMBER_NAMESPACE as PUBLICATION_MEMBER_NAMESPACE, MemberIdentity, NormalizedSourcePath,
    ProviderScopeMode, SOURCE_LOCATION_NAMESPACE as PUBLICATION_LOCATION_NAMESPACE,
};
pub use batches::PublicationPlan;
pub use patch::{
    PlannedWorkMetadataPatch, RatingPatch, WorkBodyPatch, WorkBodyVersion, WorkMetadataPatch,
    WorkMetadataPatchReceipt, WorkMetadataPatchResult,
};
pub use promote::{
    LocalPromotionRepresentation, LocalPromotionSource, PromotedVariantBinding, PromotionOutcome,
    PromotionRequest, PromotionSourceClass, PromotionSourcePolicy, resolve_promotion_variants,
};

use super::{
    facts::{self, FactOrigin, Facts, MediaKind, MediaRole, SourceFacts, TimeField, TimeInput},
    identity::{
        self, canonical_provider_slug, normalize_local_source_rel_path, normalize_source_rel_path,
        validate_source_root_id,
    },
    normalize::{normalize_kind, normalize_mime, normalize_time},
    *,
};
use crate::library::{ItemFile, views::ProviderViewSpec};
use serde::de::{IntoDeserializer, MapAccess, Visitor, value::MapAccessDeserializer};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};
use weft_core::{
    ErrorCode,
    items::{
        EditItemBody, ItemBodyKey, ItemPredicate, ItemVersion, MAX_ITEM_BODY_BYTES,
        MAX_ITEM_TITLE_BYTES,
    },
};

pub const PUBLICATION_PROVIDER: &str = "trove:publication_provider";
const LOCAL_IMPORT_PROVIDER: &str = identity::LOCAL_IMPORT_PLUGIN_ID;
const MAX_PUBLIC_METADATA_BYTES: usize = 1024 * 1024; // Weft target control message limit.
pub const WORK_BODY_TEMP_ID: &str = "work-body";
pub const MAX_PROJECTION_CAS_RETRIES: usize = 8;

const BODY_CONFLICT_NEWLY_CREATED: &str = "newly created work body was concurrently modified";
const BODY_CONFLICT_LOCKED: &str =
    "work body became locked concurrently during publication body write";
const BODY_CONFLICT_EDIT: &str = "publication work body was concurrently modified";
const BODY_CONFLICT_SUMMARY: &str = "work summary was concurrently modified during publication";

/// Returns true when a Connect `Aborted` error represents a semantic work-body
/// content/lock conflict rather than a retryable catalog graph version CAS race.
/// Callers must never automatically retry these aborts, as retrying could
/// overwrite a concurrent user edit to the work body.
pub fn is_body_conflict_abort(error: &ConnectError) -> bool {
    error.code == ErrorCode::Aborted
        && matches!(
            error.message.as_deref(),
            Some(
                BODY_CONFLICT_NEWLY_CREATED
                    | BODY_CONFLICT_LOCKED
                    | BODY_CONFLICT_EDIT
                    | BODY_CONFLICT_SUMMARY
            )
        )
}

/// First-observed work body/summary baseline captured before a target mutates
/// a Work. Persisted (using fixed-size hashes) across CAS retries, repairs,
/// and restarts so an unrelated graph commit can proceed while any concurrent
/// user edit to the Work's unlocked summary or long body is detected and never
/// overwritten.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedWorkBodyBaseline {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_summary_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_body_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_body_version: Option<ItemVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_body_text_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_body_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_provider_summary_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_provider_body_hash: Option<String>,
}

impl ObservedWorkBodyBaseline {
    /// Preserve the observed pre-edit Work state while substituting the target-specific
    /// expected provider summary and body hashes for `public`.
    pub fn retarget_for_publication(&self, public: &PublicationMetadata) -> Self {
        Self {
            work_id: self.work_id.clone(),
            initial_summary_hash: self.initial_summary_hash.clone(),
            initial_body_item_id: self.initial_body_item_id.clone(),
            initial_body_version: self.initial_body_version.clone(),
            initial_body_text_hash: self.initial_body_text_hash.clone(),
            created_body_item_id: self.created_body_item_id.clone(),
            expected_provider_summary_hash: public
                .0
                .work
                .inline_summary()
                .as_deref()
                .map(body_text_hash),
            expected_provider_body_hash: public.0.work.body_document().map(body_text_hash),
        }
    }
}

fn body_text_hash(text: &str) -> String {
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

fn non_empty_text_hash(text: Option<&str>) -> Option<String> {
    text.filter(|s| !s.is_empty()).map(body_text_hash)
}

enum ProjectionAttemptError {
    GraphCasConflict {
        error: ConnectError,
        observed_version: ItemVersion,
    },
    Other(ConnectError),
}

impl From<ConnectError> for ProjectionAttemptError {
    fn from(error: ConnectError) -> Self {
        Self::Other(error)
    }
}

/// Short-lived per-drain cache allowing consecutive member projections of the
/// same Work to reuse the already-converged Work, Author, and Tag graph state
/// whenever the observed Catalog version and Work-level metadata fingerprint
/// have not changed since the preceding commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedWorkCache {
    workspace_id: String,
    work_id: String,
    fingerprint: [u8; 32],
    version: ItemVersion,
}

impl ProjectedWorkCache {
    pub fn work_id(&self) -> &str {
        &self.work_id
    }
}

#[cfg(not(target_arch = "wasm32"))]
async fn projection_cas_backoff(retry_index: usize) {
    if retry_index == 0 {
        return;
    }
    let delay_ms = (25u64 << (retry_index - 1).min(4)).min(400);
    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
}

#[cfg(target_arch = "wasm32")]
async fn projection_cas_backoff(_retry_index: usize) {}

#[derive(Serialize)]
struct WorkProjectionFingerprint<'a> {
    workspace_id: &'a str,
    provider: &'a str,
    source_provider: &'a str,
    record_pub_provider: bool,
    effective_scope: Option<&'a str>,
    default_role: &'a str,
    work: &'a PublicWork,
    authors: &'a [PublicAuthor],
    tags: &'a [PublicTag],
}

fn work_projection_fingerprint(
    workspace_id: &str,
    provider: &str,
    source_provider: &str,
    record_pub_provider: bool,
    effective_scope: &AccountScope,
    default_role: &str,
    public: &PublicMetadata,
) -> Result<[u8; 32], ConnectError> {
    let encoded = serde_json::to_vec(&WorkProjectionFingerprint {
        workspace_id,
        provider,
        source_provider,
        record_pub_provider,
        effective_scope: effective_scope.as_str(),
        default_role,
        work: &public.work,
        authors: &public.authors,
        tags: &public.tags,
    })
    .map_err(|_| ConnectError::internal("failed to serialize work projection fingerprint"))?;
    Ok(*blake3::hash(&encoded).as_bytes())
}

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

/// How an observed `trove:source_location` interacts with existing locations
/// on the same member.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceLocationMode {
    /// Default multi-path coexistence: bind the observed path without retiring
    /// other existing paths on the same member under the same root.
    #[default]
    Observe,
    /// Explicit move event carrying the prior location binding: retires the
    /// exact prior `located_at` binding (`prior_binding_edge_id`) on this member
    /// and binds the new path while recording `prior_binding_edge_id` on the
    /// destination binding so replaying an already-applied move never disturbs
    /// a newly observed copy at the old path.
    ExplicitMove {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prior_root_id: Option<String>,
        prior_rel_path: String,
        prior_binding_edge_id: String,
    },
    /// Complete authoritative scan of `(account_scope, root_id)` for this
    /// member: retires any locations under the same `(account_scope, root_id)`
    /// absent from the scanned set and binds all scanned paths.
    CompleteScan {
        #[serde(default)]
        additional_rel_paths: Vec<String>,
    },
}

#[derive(Clone, Debug, Default)]
enum MetadataMemberClass {
    #[default]
    Platform,
    SingleFileTarget {
        target: String,
    },
    Local(LocalMemberIdentity),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicMetadata {
    #[serde(default, deserialize_with = "present_object")]
    author: Option<PublicAuthor>,
    #[serde(default)]
    authors: Vec<PublicAuthor>,
    #[serde(deserialize_with = "object")]
    work: PublicWork,
    #[serde(default, deserialize_with = "present_object")]
    media: Option<PublicMedia>,
    #[serde(default)]
    tags: Vec<PublicTag>,
    #[serde(default, deserialize_with = "present")]
    account_scope: Option<String>,
    #[serde(default, deserialize_with = "present")]
    scope_mode: Option<ProviderScopeMode>,
    #[serde(skip)]
    member_class: MetadataMemberClass,
}

#[derive(Clone, Serialize, Deserialize)]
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct PublicTag {
    name: String,
    namespace: Option<String>,
    key: Option<String>,
    translated_name: Option<String>,
    aliases: Vec<String>,
    ext: Option<Map<String, Value>>,
    structured: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicTagObject {
    name: String,
    #[serde(default, deserialize_with = "present")]
    namespace: Option<String>,
    #[serde(default, deserialize_with = "present")]
    key: Option<String>,
    #[serde(default, deserialize_with = "present")]
    translated_name: Option<String>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default, deserialize_with = "present")]
    ext: Option<Map<String, Value>>,
}

impl<'de> Deserialize<'de> for PublicTag {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TagVisitor;
        impl<'de> Visitor<'de> for TagVisitor {
            type Value = PublicTag;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a tag string or structured tag object")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(PublicTag {
                    name: value.to_owned(),
                    namespace: None,
                    key: None,
                    translated_name: None,
                    aliases: Vec::new(),
                    ext: None,
                    structured: false,
                })
            }

            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(PublicTag {
                    name: value,
                    namespace: None,
                    key: None,
                    translated_name: None,
                    aliases: Vec::new(),
                    ext: None,
                    structured: false,
                })
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                let obj = PublicTagObject::deserialize(MapAccessDeserializer::new(map))?;
                Ok(PublicTag {
                    name: obj.name,
                    namespace: obj.namespace,
                    key: obj.key,
                    translated_name: obj.translated_name,
                    aliases: obj.aliases,
                    ext: obj.ext,
                    structured: true,
                })
            }
        }
        deserializer.deserialize_any(TagVisitor)
    }
}

impl PublicTag {
    fn canonical_value(&self) -> String {
        if let Some(key) = &self.key {
            return key.clone();
        }
        if let Some(namespace) = &self.namespace
            && !namespace.is_empty()
        {
            return format!("{namespace}:{}", self.name);
        }
        self.name.clone()
    }

    fn effective_aliases(&self) -> Vec<String> {
        let mut out = self.aliases.clone();
        if let Some(translated) = &self.translated_name
            && translated != &self.name
        {
            out.push(translated.clone());
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicWork {
    #[serde(
        default,
        deserialize_with = "present_object",
        skip_serializing_if = "Option::is_none"
    )]
    references: Option<WorkReferences>,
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
    /// Display grouping attested by the browser publisher from the observed tab.
    #[serde(default, deserialize_with = "present")]
    site_provider: Option<String>,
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
    #[serde(default)]
    location_mode: SourceLocationMode,
    #[serde(default, deserialize_with = "present")]
    ext: Option<Map<String, Value>>,
}

/// Companion file role for local imports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalCompanionRole {
    Subtitle,
    Metadata,
}

/// Authoritative public metadata envelope for `weft.local-import` targets.
///
/// Carries the persisted `LocalMemberIdentity` (`member_uuid` + optional
/// non-secret `promotion_evidence`) plus optional local Work grouping and
/// companion role so live projection, deletion-exclusion hooks, reclamation
/// authority, and historical `native_import` all derive the exact same
/// `local-member:<uuid>` identity across renames and moves.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalTargetMetadata {
    pub local_member: LocalMemberIdentity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_external_id: Option<ExternalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub companion: Option<LocalCompanionRole>,
}

impl LocalTargetMetadata {
    pub fn new(local_member: LocalMemberIdentity) -> Result<Self, ConnectError> {
        local_member.external_id()?;
        Ok(Self {
            local_member,
            work_external_id: None,
            companion: None,
        })
    }

    pub fn from_uuid(
        member_uuid: impl Into<String>,
        promotion_evidence: LocalPromotionEvidence,
    ) -> Result<Self, ConnectError> {
        Self::new(LocalMemberIdentity::from_uuid(
            member_uuid,
            promotion_evidence,
        )?)
    }

    pub fn with_work_external_id(
        mut self,
        work_external_id: ExternalId,
    ) -> Result<Self, ConnectError> {
        work_external_id.key()?;
        identity::validate_authorized_namespace(
            identity::LOCAL_PUBLICATION_PROVIDER,
            &AccountScope::Shared,
            &work_external_id.namespace,
        )?;
        self.work_external_id = Some(work_external_id);
        Ok(self)
    }

    pub fn with_companion(mut self, companion: LocalCompanionRole) -> Self {
        self.companion = Some(companion);
        self
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, ConnectError> {
        if bytes.is_empty() {
            return Err(ConnectError::invalid_argument(
                "local import target requires persisted local_member identity",
            ));
        }
        if bytes.len() > MAX_PUBLIC_METADATA_BYTES {
            return Err(ConnectError::invalid_argument(
                "local target metadata exceeds the target size limit",
            ));
        }
        let mut json = serde_json::Deserializer::from_slice(bytes);
        let parsed: Self = object(&mut json)
            .and_then(|value| json.end().map(|()| value))
            .map_err(|_| {
                ConnectError::invalid_argument(
                    "invalid local import metadata; expected persisted local_member identity",
                )
            })?;
        parsed.local_member.external_id()?;
        if let Some(work_ext) = &parsed.work_external_id {
            work_ext.key()?;
            identity::validate_authorized_namespace(
                identity::LOCAL_PUBLICATION_PROVIDER,
                &AccountScope::Shared,
                &work_ext.namespace,
            )?;
        }
        Ok(parsed)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConnectError> {
        self.local_member.external_id()?;
        if let Some(work_ext) = &self.work_external_id {
            work_ext.key()?;
            identity::validate_authorized_namespace(
                identity::LOCAL_PUBLICATION_PROVIDER,
                &AccountScope::Shared,
                &work_ext.namespace,
            )?;
        }
        serde_json::to_vec(self)
            .map_err(|_| ConnectError::internal("failed to serialize local target metadata"))
    }
}

/// An envelope whose immutable provider bytes passed strict structural and
/// privacy validation.
pub struct PublicationMetadata(PublicMetadata);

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
    /// Optional explicit account scope for account-scoped providers.
    pub account_scope: Option<&'a str>,
}

impl<'a> PublishedFile<'a> {
    fn view_source(self, provider: &str) -> Option<&'a str> {
        self.view.map(|view| view.id.as_str()).or_else(|| {
            (provider == LOCAL_IMPORT_PROVIDER).then_some(identity::LOCAL_PROVIDER_SLUG)
        })
    }
}

enum EdgePresentation<'a> {
    Plain,
    CreatorRole(&'a str),
    RelatedWork(&'a str),
}

fn derive_source_host(source_host: Option<&str>, source_url: Option<&str>) -> Option<String> {
    if let Some(host) = source_host {
        return Some(host.trim().to_ascii_lowercase());
    }
    let parsed = url::Url::parse(source_url?).ok()?;
    parsed.host_str().map(str::to_ascii_lowercase)
}

impl PublicationMetadata {
    pub fn work_external_id(&self) -> &ExternalId {
        &self.0.work.external_id
    }

    /// True when the metadata envelope explicitly supplies replacement body or
    /// summary text (as opposed to omitting both fields).
    pub fn replaces_body_text(&self) -> bool {
        self.0.work.replaces_body_text()
    }

    /// Canonical Work `ExternalId` scoped under `(provider, account_scope)`.
    /// Account-private publications always incorporate the account scope so
    /// distinct accounts never collide on Work records.
    pub fn work_external_id_scoped(
        &self,
        provider: &str,
        account_scope: &AccountScope,
    ) -> Result<ExternalId, ConnectError> {
        let effective = self.effective_account_scope(provider, account_scope)?;
        identity::scoped_work_external_id(provider, &effective, &self.0.work.external_id)
    }

    /// Returns `true` when this envelope includes a media member (as opposed to
    /// a zero-media text/metadata-only work).
    pub fn has_media(&self) -> bool {
        self.0.media.is_some()
    }

    /// All declared author `ExternalId`s in canonical order (unscoped raw IDs).
    pub fn author_external_ids(&self) -> Vec<&ExternalId> {
        self.0
            .authors
            .iter()
            .map(|author| &author.external_id)
            .collect()
    }

    /// All declared author `ExternalId`s canonicalized and scoped under
    /// `(provider, account_scope)`.
    pub fn author_external_ids_scoped(
        &self,
        provider: &str,
        account_scope: &AccountScope,
    ) -> Result<Vec<ExternalId>, ConnectError> {
        let effective = self.effective_account_scope(provider, account_scope)?;
        self.0
            .authors
            .iter()
            .map(|author| {
                identity::scoped_author_external_id(provider, &effective, &author.external_id)
            })
            .collect()
    }

    /// Explicit `variant_key` declared in `media.variant_key`, if any.
    pub fn explicit_variant_key(&self) -> Option<&str> {
        self.0
            .media
            .as_ref()
            .and_then(|media| media.variant_key.as_deref())
    }

    /// Effective representation `variant_key` for media publications.
    pub fn variant_key(&self) -> &str {
        self.explicit_variant_key()
            .unwrap_or(facts::DEFAULT_VARIANT_KEY)
    }

    /// Resolve and validate the effective `AccountScope` combining any explicit
    /// caller scope, envelope `account_scope`, entity namespace suffixes, and
    /// declared `scope_mode`.
    pub fn effective_account_scope(
        &self,
        provider: &str,
        explicit_scope: &AccountScope,
    ) -> Result<AccountScope, ConnectError> {
        self.0.effective_account_scope(provider, explicit_scope)
    }

    /// Validate that every author, work, and media `ExternalId.namespace` is
    /// authorized for `(effective_provider, account_scope)`.
    pub fn validate_namespaces(
        &self,
        effective_provider: &str,
        account_scope: &AccountScope,
    ) -> Result<(), ConnectError> {
        let has_site = self.0.work.site_provider.is_some();
        if has_site && !identity::is_browser_provider(effective_provider) {
            return Err(ConnectError::invalid_argument(
                "site provider requires a browser publisher",
            ));
        }
        for id in std::iter::once(&self.0.work.external_id)
            .chain(self.0.authors.iter().map(|author| &author.external_id))
            .chain(self.0.media.iter().map(|media| &media.external_id))
        {
            // A display site grants no ownership of that site's catalog identities.
            if has_site
                && id.namespace.split(':').next() != Some(identity::BROWSER_PUBLICATION_PROVIDER)
            {
                return Err(ConnectError::invalid_argument(
                    "site publication requires the browser namespace",
                ));
            }
            identity::validate_authorized_namespace(
                effective_provider,
                account_scope,
                &id.namespace,
            )?;
        }
        Ok(())
    }

    /// Construct the authoritative typed `MemberIdentity` (one of the three
    /// explicit classes) or `Ok(None)` for a zero-media work.
    pub fn member_identity(
        &self,
        provider: &str,
        account_scope: AccountScope,
    ) -> Result<Option<MemberIdentity>, ConnectError> {
        self.0.member_identity(provider, &account_scope)
    }

    /// Stable logical occurrence before the publisher resolves bytes or a version.
    /// Infers `:account_scope` from envelope/namespace if present; use
    /// `member_external_id_scoped` to supply an explicit `AccountScope`.
    pub fn member_external_id(&self, provider: &str) -> Result<ExternalId, ConnectError> {
        self.member_external_id_scoped(provider, &AccountScope::Shared)
    }

    /// Stable logical occurrence under an explicit `AccountScope`.
    pub fn member_external_id_scoped(
        &self,
        provider: &str,
        account_scope: &AccountScope,
    ) -> Result<ExternalId, ConnectError> {
        let Some(identity) = self.0.member_identity(provider, account_scope)? else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication has no media member identity",
            ));
        };
        identity.external_id()
    }

    /// A single-file target has the same canonical identity before and after
    /// its bytes arrive.
    pub fn file_member_external_id(
        provider: &str,
        target: &str,
    ) -> Result<ExternalId, ConnectError> {
        Self::file_member_external_id_scoped(provider, &AccountScope::Shared, target)
    }

    /// Account-scoped single-file target member identity.
    pub fn file_member_external_id_scoped(
        provider: &str,
        account_scope: &AccountScope,
        target: &str,
    ) -> Result<ExternalId, ConnectError> {
        MemberIdentity::single_file_target(provider, account_scope.clone(), target).external_id()
    }

    /// Canonical Class 3 local unattributed member identity directly from a
    /// persisted hyphenated lowercase local member UUID.
    pub fn local_member_external_id(member_uuid: &str) -> Result<ExternalId, ConnectError> {
        identity::local_member_external_id(member_uuid)
    }

    /// The publisher and deletion fence use the same authoritative identity
    /// for a target regardless of companion role evidence or zero-media shape.
    pub fn target_member_external_id(
        provider: &str,
        target: &str,
        public_metadata: &[u8],
    ) -> Result<Option<ExternalId>, ConnectError> {
        Self::target_member_external_id_scoped(
            provider,
            &AccountScope::Shared,
            target,
            public_metadata,
        )
    }

    /// Account-scoped target member identity resolution.
    ///
    /// - For local import providers (`weft.local-import`, `trove.local`, `local`),
    ///   strictly resolves the persisted `LocalMemberIdentity` from
    ///   `LocalTargetMetadata` (`local-member:<uuid>`) and NEVER falls back to
    ///   a path-derived `SingleFileTarget`.
    /// - For non-local providers with empty `public_metadata`, constructs the
    ///   canonical Class 2 `SingleFileTarget` identity.
    /// - For structured platform envelopes, constructs the Class 1 platform
    ///   member identity.
    pub fn target_member_external_id_scoped(
        provider: &str,
        account_scope: &AccountScope,
        target: &str,
        public_metadata: &[u8],
    ) -> Result<Option<ExternalId>, ConnectError> {
        if identity::is_local_provider(provider) {
            let local = LocalTargetMetadata::parse(public_metadata)?;
            return local.local_member.external_id().map(Some);
        }
        if public_metadata.is_empty() {
            return Self::file_member_external_id_scoped(provider, account_scope, target).map(Some);
        }
        match Self::parse(public_metadata) {
            Ok(public) => match public.0.member_identity(provider, account_scope)? {
                Some(id) => id.external_id().map(Some),
                None => Ok(None),
            },
            // Invalid envelopes remain errors for the per-target projection.
            Err(_) => Ok(None),
        }
    }

    /// Interpret durable evidence from source discovery.
    ///
    /// - Local import providers (`weft.local-import`, `trove.local`, `local`)
    ///   require a `LocalTargetMetadata` envelope carrying a persisted
    ///   `LocalMemberIdentity` so renaming or moving a file never changes its
    ///   Catalog identity.
    /// - Non-local single-file targets with empty `public_metadata` construct a
    ///   Class 2 `SingleFileTarget` publication.
    /// - Non-local structured envelopes parse as Class 1 platform publications.
    pub fn from_target(
        provider: &str,
        target: &str,
        name: &str,
        file: &ItemFile,
        collection: Option<&str>,
        public_metadata: &[u8],
    ) -> Result<Self, ConnectError> {
        if identity::is_local_provider(provider) {
            let local = LocalTargetMetadata::parse(public_metadata)?;
            return Self::from_local_target(&local, name, file, collection);
        }
        if public_metadata.is_empty() {
            return Ok(Self::from_file(provider, target, name, file, collection));
        }
        Self::parse(public_metadata)
    }

    /// Construct a Class 3 local publication directly from a parsed
    /// `LocalTargetMetadata` envelope (persisted UUID + optional work grouping
    /// and companion role).
    pub fn from_local_target(
        local_target: &LocalTargetMetadata,
        name: &str,
        file: &ItemFile,
        collection: Option<&str>,
    ) -> Result<Self, ConnectError> {
        let mut publication =
            Self::from_local_member(local_target.local_member.clone(), name, file, collection)?;
        if let Some(work_ext) = &local_target.work_external_id {
            publication = publication.with_local_work_external_id(work_ext.clone())?;
        }
        if let Some(companion) = local_target.companion {
            publication = publication.with_companion_role(companion)?;
        }
        Ok(publication)
    }

    /// Set the media companion role (`subtitle` or `metadata`) on a local member publication.
    pub fn with_companion_role(
        mut self,
        companion: LocalCompanionRole,
    ) -> Result<Self, ConnectError> {
        let Some(media) = self.0.media.as_mut() else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication cannot carry a companion role",
            ));
        };
        media.role = Some(match companion {
            LocalCompanionRole::Subtitle => MediaRole::Subtitle,
            LocalCompanionRole::Metadata => MediaRole::Metadata,
        });
        Ok(self)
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
        if metadata.author.is_some() && !metadata.authors.is_empty() {
            return Err(ConnectError::invalid_argument(
                "public metadata must specify either 'author' or 'authors', not both",
            ));
        }
        if let Some(single) = metadata.author.take() {
            metadata.authors.push(single);
        }
        validate_and_dedup_authors(&mut metadata.authors)?;
        metadata.work.external_id.key()?;
        if let Some(references) = &metadata.work.references {
            references.validate(&metadata.work.external_id)?;
        }
        nonempty(&metadata.work.title, MAX_ITEM_TITLE_BYTES, "work title")?;
        facts::validate_public_text(&metadata.work.title, "work title")?;
        if let Some(value) = &metadata.work.published_at {
            nonempty(value, 64, "work publication time")?;
            if metadata.work.published_at_ms.is_some() {
                return Err(ConnectError::invalid_argument(
                    "ambiguous work publication time",
                ));
            }
        }
        if let Some(summary) = &metadata.work.summary {
            if summary.len() > MAX_ITEM_BODY_BYTES {
                return Err(ConnectError::invalid_argument("invalid work summary"));
            }
            facts::validate_public_text(summary, "work summary")?;
        }
        if let Some(body) = &metadata.work.body {
            if body.len() > MAX_ITEM_BODY_BYTES {
                return Err(ConnectError::invalid_argument("invalid work body"));
            }
            facts::validate_public_text(body, "work body")?;
        }
        if let Some(format) = &metadata.work.body_format {
            facts::validate_body_format(format)?;
        }
        if let Some(url) = &metadata.work.source_url {
            facts::validate_public_url(url, "work source url")?;
        }
        if let Some(host) = &metadata.work.source_host {
            nonempty(host, 255, "work source host")?;
            facts::validate_public_text(host, "work source host")?;
        }
        if let Some(site) = &metadata.work.site_provider {
            nonempty(site, 258, "site provider")?;
            if site.starts_with("trove.")
                || site.starts_with("weft.")
                || identity::is_local_provider(site)
                || identity::is_browser_provider(site)
                || site.split('.').any(|label| {
                    label.is_empty()
                        || label.starts_with('-')
                        || label.ends_with('-')
                        || !label
                            .bytes()
                            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'-')
                })
            {
                return Err(ConnectError::invalid_argument("invalid site provider"));
            }
        }
        if let Some(collection) = &metadata.work.collection {
            nonempty(collection, MAX_ITEM_TITLE_BYTES, "work collection")?;
            facts::validate_public_text(collection, "work collection")?;
        }
        if let Some(visibility) = &metadata.work.visibility {
            nonempty(visibility, 64, "work visibility")?;
            facts::validate_public_text(visibility, "work visibility")?;
        }
        if let Some(ext) = &metadata.work.ext {
            facts::validate_ext(ext)?;
        }
        if let Some(media) = metadata.media.as_mut() {
            validate_media(media)?;
        }
        validate_and_dedup_tags(&mut metadata.tags)?;
        if let Some(scope) = &metadata.account_scope {
            let parsed = AccountScope::account(scope.clone())?;
            if let Some(mode) = metadata.scope_mode {
                parsed.validate_for_mode(mode)?;
            }
        }
        metadata.member_class = MetadataMemberClass::Platform;
        Ok(Self(metadata))
    }

    /// Class 2: Single-file target import carrying the canonical target and its
    /// visible filename without structured platform work/media metadata.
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
            authors: Vec::new(),
            work: PublicWork {
                references: None,
                external_id: external_id.clone(),
                title: name.into(),
                published_at: None,
                published_at_ms: None,
                summary: None,
                body: None,
                body_format: None,
                source_url: None,
                source_host: None,
                site_provider: None,
                collection: None,
                is_paid: None,
                visibility: None,
                ext: None,
            },
            media: Some(PublicMedia {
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
                location_mode: SourceLocationMode::Observe,
                ext: None,
            }),
            tags: Vec::new(),
            account_scope: None,
            scope_mode: None,
            member_class: MetadataMemberClass::SingleFileTarget {
                target: target.into(),
            },
        })
    }

    /// Class 3: Local unattributed member keyed by durable `local-member:<uuid>`
    /// with optional non-secret promotion evidence so renaming or moving the
    /// file NEVER changes its Catalog identity.
    pub fn from_local_member(
        local: LocalMemberIdentity,
        name: &str,
        file: &ItemFile,
        collection: Option<&str>,
    ) -> Result<Self, ConnectError> {
        local.external_id()?;
        nonempty(name, MAX_ITEM_TITLE_BYTES, "media filename")?;
        if name.contains(['/', '\\']) || matches!(name, "." | "..") {
            return Err(ConnectError::invalid_argument("invalid media filename"));
        }
        facts::validate_public_text(name, "media filename")?;
        if let Some(col) = collection {
            nonempty(col, MAX_ITEM_TITLE_BYTES, "media collection")?;
            facts::validate_public_text(col, "media collection")?;
        }
        let work_external_id = local.work_external_id()?;
        let media_external_id = ExternalId {
            namespace: identity::LOCAL_PUBLICATION_PROVIDER.into(),
            value: format!("{}{}", identity::LOCAL_MEMBER_PREFIX, local.member_uuid),
        };
        let mime = normalize_mime(&file.media_type);
        let kind = normalize_kind(None, mime.as_deref());
        let mut ext = Map::new();
        if let Some(client) = &local.promotion_evidence.download_client {
            ext.insert("download_client".into(), client.clone().into());
        }
        if let Some(host) = &local.promotion_evidence.origin_host {
            ext.insert("origin_host".into(), host.clone().into());
        }
        if let Some(hash) = &local.promotion_evidence.content_hash {
            ext.insert("promotion_content_hash".into(), hash.clone().into());
        }
        if !ext.is_empty() {
            facts::validate_ext(&ext)?;
        }
        Ok(Self(PublicMetadata {
            author: None,
            authors: Vec::new(),
            work: PublicWork {
                references: None,
                external_id: work_external_id,
                title: name.into(),
                published_at: None,
                published_at_ms: None,
                summary: None,
                body: None,
                body_format: None,
                source_url: local.promotion_evidence.source_url.clone(),
                source_host: local.promotion_evidence.origin_host.clone(),
                site_provider: None,
                collection: None,
                is_paid: None,
                visibility: None,
                ext: None,
            },
            media: Some(PublicMedia {
                external_id: media_external_id,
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
                source_url: local.promotion_evidence.source_url.clone(),
                source_host: local.promotion_evidence.origin_host.clone(),
                source_rel_path: None,
                explicit_source_root_id: None,
                location_mode: SourceLocationMode::Observe,
                ext: (!ext.is_empty()).then_some(ext),
            }),
            tags: Vec::new(),
            account_scope: None,
            scope_mode: None,
            member_class: MetadataMemberClass::Local(local),
        }))
    }

    /// Override the Work `ExternalId` for a local member when grouping multiple
    /// local members into one local Work (e.g. a local folder or archive batch).
    pub fn with_local_work_external_id(
        mut self,
        work_external_id: ExternalId,
    ) -> Result<Self, ConnectError> {
        if !matches!(self.0.member_class, MetadataMemberClass::Local(_)) {
            return Err(ConnectError::invalid_argument(
                "with_local_work_external_id requires a local member publication",
            ));
        }
        work_external_id.key()?;
        identity::validate_authorized_namespace(
            identity::LOCAL_PUBLICATION_PROVIDER,
            &AccountScope::Shared,
            &work_external_id.namespace,
        )?;
        self.0.work.external_id = work_external_id;
        Ok(self)
    }

    /// Attach validated non-secret extension keys to `work.ext` (`trove:ext`).
    pub fn with_work_ext(mut self, ext: Map<String, Value>) -> Result<Self, ConnectError> {
        if ext.is_empty() {
            return Ok(self);
        }
        let mut merged = self.0.work.ext.clone().unwrap_or_default();
        for (key, value) in ext {
            merged.insert(key, value);
        }
        facts::validate_ext(&merged)?;
        self.0.work.ext = Some(merged);
        Ok(self)
    }

    /// Attach an explicit `AccountScope` to this publication metadata.
    pub fn with_account_scope(mut self, scope: AccountScope) -> Result<Self, ConnectError> {
        scope.validate()?;
        if let Some(mode) = self.0.scope_mode {
            scope.validate_for_mode(mode)?;
        }
        self.0.account_scope = scope.as_str().map(str::to_owned);
        Ok(self)
    }

    /// Declare whether the provider requires shared or account-scoped identity.
    pub fn with_scope_mode(mut self, mode: ProviderScopeMode) -> Result<Self, ConnectError> {
        if let Some(scope) = self.0.account_scope.as_deref() {
            AccountScope::account(scope)?.validate_for_mode(mode)?;
        }
        self.0.scope_mode = Some(mode);
        Ok(self)
    }

    /// Attach verified `(source_root_id, source_rel_path)` coordinates using
    /// default multi-path coexistence (`SourceLocationMode::Observe`).
    pub fn with_source_location(
        mut self,
        root_id: Option<&str>,
        rel_path: &str,
    ) -> Result<Self, ConnectError> {
        let Some(media) = self.0.media.as_mut() else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication cannot attach a source location",
            ));
        };
        let normalized = normalize_local_source_rel_path(rel_path)?;
        let validated_root = root_id.map(validate_source_root_id).transpose()?;
        media.source_rel_path = Some(normalized.rel_path);
        media.explicit_source_root_id = validated_root.map(str::to_owned);
        media.location_mode = SourceLocationMode::Observe;
        Ok(self)
    }

    /// Attach an explicit move event (`SourceLocationMode::ExplicitMove`) carrying
    /// the required prior location binding edge ID so the exact prior location is
    /// retired cleanly while replaying an already-applied move never disturbs a
    /// newly observed copy at the old path.
    pub fn with_source_location_move(
        mut self,
        root_id: Option<&str>,
        rel_path: &str,
        prior_root_id: Option<&str>,
        prior_rel_path: &str,
        prior_binding_edge_id: &str,
    ) -> Result<Self, ConnectError> {
        let Some(media) = self.0.media.as_mut() else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication cannot attach a source location move",
            ));
        };
        let normalized = normalize_local_source_rel_path(rel_path)?;
        let normalized_prior = normalize_local_source_rel_path(prior_rel_path)?;
        let validated_root = root_id.map(validate_source_root_id).transpose()?;
        let validated_prior_root = prior_root_id.map(validate_source_root_id).transpose()?;
        nonempty(prior_binding_edge_id, 128, "prior binding edge id")?;
        facts::validate_public_text(prior_binding_edge_id, "prior binding edge id")?;
        media.source_rel_path = Some(normalized.rel_path);
        media.explicit_source_root_id = validated_root.map(str::to_owned);
        media.location_mode = SourceLocationMode::ExplicitMove {
            prior_root_id: validated_prior_root.map(str::to_owned),
            prior_rel_path: normalized_prior.rel_path,
            prior_binding_edge_id: prior_binding_edge_id.to_owned(),
        };
        Ok(self)
    }

    /// Attach a complete authoritative scan (`SourceLocationMode::CompleteScan`)
    /// for `(account_scope, root_id)` retiring any absent paths on that root.
    pub fn with_source_location_complete_scan(
        mut self,
        root_id: Option<&str>,
        rel_path: &str,
        additional_rel_paths: Vec<String>,
    ) -> Result<Self, ConnectError> {
        let Some(media) = self.0.media.as_mut() else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication cannot attach a source location scan",
            ));
        };
        let normalized = normalize_local_source_rel_path(rel_path)?;
        let validated_root = root_id.map(validate_source_root_id).transpose()?;
        let mut normalized_extra = Vec::with_capacity(additional_rel_paths.len());
        for extra in additional_rel_paths {
            normalized_extra.push(normalize_local_source_rel_path(&extra)?.rel_path);
        }
        normalized_extra.sort();
        normalized_extra.dedup();
        media.source_rel_path = Some(normalized.rel_path);
        media.explicit_source_root_id = validated_root.map(str::to_owned);
        media.location_mode = SourceLocationMode::CompleteScan {
            additional_rel_paths: normalized_extra,
        };
        Ok(self)
    }
}

struct AuthorIdentitySnapshot {
    title: Option<String>,
    source_url: Option<String>,
    ext: Option<Map<String, Value>>,
}

fn validate_and_dedup_authors(authors: &mut Vec<PublicAuthor>) -> Result<(), ConnectError> {
    let mut canonical_by_key: BTreeMap<String, AuthorIdentitySnapshot> = BTreeMap::new();
    let mut seen_key_role: BTreeSet<(String, Option<String>)> = BTreeSet::new();
    let mut deduped = Vec::with_capacity(authors.len());

    for mut author in std::mem::take(authors) {
        let ext_key = author.external_id.key()?;
        if let Some(title) = &author.title {
            nonempty(title, MAX_ITEM_TITLE_BYTES, "author title")?;
            facts::validate_public_text(title, "author title")?;
        }
        if let Some(role) = &author.role {
            nonempty(role, 128, "author role")?;
            facts::validate_public_text(role, "author role")?;
        }
        author.aliases.sort_unstable();
        author.aliases.dedup();
        for alias in &author.aliases {
            nonempty(alias, MAX_ITEM_TITLE_BYTES, "author alias")?;
            facts::validate_public_text(alias, "author alias")?;
        }
        if let Some(url) = &author.source_url {
            facts::validate_public_url(url, "author source url")?;
        }
        if let Some(ext) = &author.ext {
            facts::validate_ext(ext)?;
        }
        if let Some(prev) = canonical_by_key.get(&ext_key) {
            if (author.title.is_some() && prev.title.is_some() && author.title != prev.title)
                || (author.source_url.is_some()
                    && prev.source_url.is_some()
                    && author.source_url != prev.source_url)
                || (author.ext.is_some() && prev.ext.is_some() && author.ext != prev.ext)
            {
                return Err(ConnectError::invalid_argument(
                    "conflicting duplicate author entries in publication metadata",
                ));
            }
        } else {
            canonical_by_key.insert(
                ext_key.clone(),
                AuthorIdentitySnapshot {
                    title: author.title.clone(),
                    source_url: author.source_url.clone(),
                    ext: author.ext.clone(),
                },
            );
        }
        if seen_key_role.insert((ext_key, author.role.clone())) {
            deduped.push(author);
        }
    }
    *authors = deduped;
    Ok(())
}

fn validate_media(media: &mut PublicMedia) -> Result<(), ConnectError> {
    media.external_id.key()?;
    nonempty(&media.name, MAX_ITEM_TITLE_BYTES, "media filename")?;
    if media.name.contains(['/', '\\']) || matches!(media.name.as_str(), "." | "..") {
        return Err(ConnectError::invalid_argument("invalid media filename"));
    }
    facts::validate_public_text(&media.name, "media filename")?;
    if let Some(mime) = &mut media.mime {
        *mime = normalize_mime(mime)
            .ok_or_else(|| ConnectError::invalid_argument("invalid media MIME type"))?;
    }
    if media.page_ordinal.is_some_and(|page| page <= 0) {
        return Err(ConnectError::invalid_argument("invalid media page ordinal"));
    }
    if let Some(collection) = &media.collection {
        nonempty(collection, MAX_ITEM_TITLE_BYTES, "media collection")?;
        facts::validate_public_text(collection, "media collection")?;
    }
    if let Some(variant) = &media.variant_key {
        nonempty(variant, 128, "media variant key")?;
        if variant != variant.trim() || variant.chars().any(char::is_control) {
            return Err(ConnectError::invalid_argument("invalid media variant key"));
        }
    }
    for (value, label) in [
        (media.width, "media width"),
        (media.height, "media height"),
        (media.duration_ms, "media duration"),
    ] {
        if value.is_some_and(|n| n < 0) {
            return Err(ConnectError::invalid_argument(format!("invalid {label}")));
        }
    }
    if let Some(url) = &media.source_url {
        facts::validate_public_url(url, "media source url")?;
    }
    if let Some(host) = &media.source_host {
        nonempty(host, 255, "media source host")?;
        facts::validate_public_text(host, "media source host")?;
    }
    if let Some(raw_path) = media.source_rel_path.as_deref() {
        facts::validate_public_relative_path(raw_path, false, "media source_rel_path")?;
    }
    if let Some(ext) = &media.ext {
        facts::validate_ext(ext)?;
    }
    let has_path = media.normalized_source_path()?.is_some();
    media.source_root_id()?;
    match &mut media.location_mode {
        SourceLocationMode::Observe => {}
        SourceLocationMode::ExplicitMove {
            prior_root_id,
            prior_rel_path,
            prior_binding_edge_id,
        } => {
            if !has_path {
                return Err(ConnectError::invalid_argument(
                    "explicit move requires a target source_rel_path",
                ));
            }
            if let Some(root) = prior_root_id.as_deref() {
                validate_source_root_id(root)?;
            }
            *prior_rel_path = normalize_source_rel_path(prior_rel_path)?.rel_path;
            nonempty(prior_binding_edge_id, 128, "prior binding edge id")?;
            facts::validate_public_text(prior_binding_edge_id, "prior binding edge id")?;
        }
        SourceLocationMode::CompleteScan {
            additional_rel_paths,
        } => {
            if !has_path {
                return Err(ConnectError::invalid_argument(
                    "complete scan requires a primary source_rel_path",
                ));
            }
            for path in additional_rel_paths.iter_mut() {
                *path = normalize_source_rel_path(path)?.rel_path;
            }
            additional_rel_paths.sort();
            additional_rel_paths.dedup();
        }
    }
    Ok(())
}

fn validate_and_dedup_tags(tags: &mut Vec<PublicTag>) -> Result<(), ConnectError> {
    let mut by_key: BTreeMap<String, PublicTag> = BTreeMap::new();
    for mut tag in std::mem::take(tags) {
        nonempty(&tag.name, MAX_ITEM_TITLE_BYTES, "public tag")?;
        facts::validate_public_text(&tag.name, "public tag")?;
        if let Some(ns) = &tag.namespace {
            if ns.len() > 1024 || ns.contains('\0') {
                return Err(ConnectError::invalid_argument(
                    "invalid public tag namespace",
                ));
            }
            facts::validate_public_text(ns, "public tag namespace")?;
        }
        if let Some(key) = &tag.key {
            nonempty(key, 2048, "public tag key")?;
            facts::validate_public_text(key, "public tag key")?;
        }
        if let Some(translated) = &tag.translated_name {
            nonempty(
                translated,
                MAX_ITEM_TITLE_BYTES,
                "public tag translated name",
            )?;
            facts::validate_public_text(translated, "public tag translated name")?;
        }
        tag.aliases.sort_unstable();
        tag.aliases.dedup();
        for alias in &tag.aliases {
            nonempty(alias, MAX_ITEM_TITLE_BYTES, "public tag alias")?;
            facts::validate_public_text(alias, "public tag alias")?;
        }
        if let Some(ext) = &tag.ext {
            facts::validate_ext(ext)?;
        }
        let canonical = tag.canonical_value();
        if let Some(existing) = by_key.get(&canonical) {
            if existing != &tag {
                return Err(ConnectError::invalid_argument(
                    "conflicting duplicate tag entries in publication metadata",
                ));
            }
        } else {
            by_key.insert(canonical, tag);
        }
    }
    *tags = by_key.into_values().collect();
    Ok(())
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

impl PublicMetadata {
    fn effective_account_scope(
        &self,
        provider: &str,
        explicit_scope: &AccountScope,
    ) -> Result<AccountScope, ConnectError> {
        explicit_scope.validate()?;
        let envelope_scope = AccountScope::from_optional(self.account_scope.as_deref())?;
        let (_, work_scope) =
            identity::resolve_namespace_account_scope(provider, &self.work.external_id.namespace)?;
        let media_scope = match &self.media {
            Some(media) => {
                identity::resolve_namespace_account_scope(provider, &media.external_id.namespace)?.1
            }
            None => AccountScope::Shared,
        };
        let mut author_scopes = Vec::with_capacity(self.authors.len());
        for author in &self.authors {
            let (_, scope) =
                identity::resolve_namespace_account_scope(provider, &author.external_id.namespace)?;
            author_scopes.push(scope);
        }
        let mut chosen: Option<&str> = None;
        for scope in [explicit_scope, &envelope_scope, &work_scope, &media_scope]
            .into_iter()
            .chain(author_scopes.iter())
        {
            if let AccountScope::Account(val) = scope {
                if let Some(prev) = chosen
                    && prev != val
                {
                    return Err(ConnectError::invalid_argument(
                        "conflicting account scopes across publication metadata and context",
                    ));
                }
                chosen = Some(val.as_str());
            }
        }
        let resolved = match chosen {
            Some(val) => AccountScope::Account(val.to_owned()),
            None => AccountScope::Shared,
        };
        if let Some(mode) = self.scope_mode {
            resolved.validate_for_mode(mode)?;
        }
        Ok(resolved)
    }

    fn member_identity(
        &self,
        provider: &str,
        explicit_scope: &AccountScope,
    ) -> Result<Option<MemberIdentity>, ConnectError> {
        let Some(media) = &self.media else {
            return Ok(None);
        };
        let scope = self.effective_account_scope(provider, explicit_scope)?;
        Ok(Some(match &self.member_class {
            MetadataMemberClass::Platform => MemberIdentity::platform(
                provider,
                scope,
                self.work.external_id.clone(),
                media.external_id.clone(),
            ),
            MetadataMemberClass::SingleFileTarget { target } => {
                MemberIdentity::single_file_target(provider, scope, target.clone())
            }
            MetadataMemberClass::Local(local) => MemberIdentity::local(local.clone()),
        }))
    }
}

fn file_external_id(provider: &str, target: &str) -> ExternalId {
    ExternalId {
        namespace: provider.into(),
        value: blake3::hash(target.as_bytes()).to_hex().to_string(),
    }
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
    facts::validate_public_properties(&properties)?;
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

fn publication_provider(provider: &str) -> &str {
    if provider == identity::BROWSER_PROVIDER_SLUG {
        identity::BROWSER_PUBLICATION_PROVIDER
    } else {
        provider
    }
}

fn resolve_provider_pair(
    provider: &str,
    view_source: Option<&str>,
    work: &PublicWork,
) -> Result<(String, bool), ConnectError> {
    // The display site never changes the publisher, account scope or external IDs.
    if let Some(site) = &work.site_provider {
        return Ok((site.clone(), true));
    }
    let source_provider = match view_source {
        Some(view_id) => canonical_provider_slug(view_id)?,
        None => canonical_provider_slug(provider)?,
    };
    let record_publication_provider = view_source.is_some() || source_provider != provider;
    Ok((source_provider, record_publication_provider))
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

    /// Project a zero-media work envelope (Work + optional `work_body` +
    /// authors + tags without any File or Artifact). Returns the canonical Work ID.
    pub async fn project_work_publication(
        &self,
        provider: &str,
        public_metadata: &[u8],
    ) -> Result<String, ConnectError> {
        let public = PublicationMetadata::parse(public_metadata)?;
        self.project_work_metadata(provider, None, None, &public)
            .await
    }

    /// Capture the first-observed work summary and `trove:work_body` baseline
    /// before this target applies its first graph or body mutation.
    pub async fn capture_work_body_baseline(
        &self,
        provider: &str,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        retained_work: Option<&Item>,
        retained_body: Option<&Item>,
    ) -> Result<ObservedWorkBodyBaseline, ConnectError> {
        let norm_provider = publication_provider(provider);
        let explicit_scope = AccountScope::from_optional(account_scope)?;
        let effective_scope = public.effective_account_scope(norm_provider, &explicit_scope)?;
        let existing_work = if let Some(work) = retained_work {
            Some(work.clone())
        } else {
            let scoped_work_ext = identity::scoped_work_external_id(
                norm_provider,
                &effective_scope,
                &public.0.work.external_id,
            )?;
            let matches = self
                .lookup(Some(WORK_TYPE.into()), scoped_work_ext, String::new(), 2)
                .await?;
            match matches.entries.as_slice() {
                [] => None,
                [entry] => Some(self.library.get(entry.item.id.clone()).await?),
                _ => {
                    return Err(ConnectError::failed_precondition(
                        "duplicate publication catalog record",
                    ));
                }
            }
        };

        let expected_provider_summary_hash = public
            .0
            .work
            .inline_summary()
            .as_deref()
            .map(body_text_hash);
        let expected_provider_body_hash = public.0.work.body_document().map(body_text_hash);

        let Some(work) = existing_work else {
            return Ok(ObservedWorkBodyBaseline {
                work_id: None,
                initial_summary_hash: None,
                initial_body_item_id: None,
                initial_body_version: None,
                initial_body_text_hash: None,
                created_body_item_id: None,
                expected_provider_summary_hash,
                expected_provider_body_hash,
            });
        };

        let initial_summary_hash = work
            .properties
            .get(SUMMARY_PROPERTY)
            .and_then(Value::as_str)
            .map(body_text_hash);

        let existing_body = if retained_work.is_some() {
            retained_body.cloned()
        } else if work.summary.alive {
            self.find_work_body(&work.summary.id).await?
        } else {
            None
        };

        let (initial_body_item_id, initial_body_version, initial_body_text_hash) =
            if let Some(body) = existing_body {
                let current = self
                    .library
                    .client
                    .item_body_get(ItemBodyKey {
                        space: self.library.space(),
                        item_id: body.summary.id.clone(),
                    })
                    .await?;
                (
                    Some(body.summary.id),
                    Some(current.state.applied_version),
                    non_empty_text_hash(current.text.as_deref()),
                )
            } else {
                (None, None, None)
            };

        Ok(ObservedWorkBodyBaseline {
            work_id: Some(work.summary.id),
            initial_summary_hash,
            initial_body_item_id,
            initial_body_version,
            initial_body_text_hash,
            created_body_item_id: None,
            expected_provider_summary_hash,
            expected_provider_body_hash,
        })
    }

    /// Verify that a Work's current unlocked summary and `trove:work_body` have
    /// not diverged from a previously observed baseline (or this target's own
    /// intended provider text). Returns a semantic body-conflict `Aborted` error
    /// if a concurrent edit is detected. Always records the resolved `work_id`
    /// onto `baseline` when a newly created Work is discovered by external ID.
    pub async fn verify_work_body_baseline(
        &self,
        provider: &str,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        baseline: &mut ObservedWorkBodyBaseline,
        retained_work: Option<&Item>,
        retained_body: Option<&Item>,
    ) -> Result<(), ConnectError> {
        let work_item = if let Some(work) = retained_work {
            Some(work.clone())
        } else if let Some(work_id) = baseline.work_id.as_deref() {
            match self.library.get(work_id.to_owned()).await {
                Ok(item) => Some(item),
                Err(error) if error.code == ErrorCode::NotFound => None,
                Err(error) => return Err(error),
            }
        } else {
            let norm_provider = publication_provider(provider);
            let explicit_scope = AccountScope::from_optional(account_scope)?;
            let effective_scope = public.effective_account_scope(norm_provider, &explicit_scope)?;
            let scoped_work_ext = identity::scoped_work_external_id(
                norm_provider,
                &effective_scope,
                &public.0.work.external_id,
            )?;
            let matches = self
                .lookup(Some(WORK_TYPE.into()), scoped_work_ext, String::new(), 2)
                .await?;
            match matches.entries.as_slice() {
                [] => None,
                [entry] => Some(self.library.get(entry.item.id.clone()).await?),
                _ => None,
            }
        };

        let Some(work_item) = work_item else {
            return Ok(());
        };
        if baseline.work_id.is_none() {
            baseline.work_id = Some(work_item.summary.id.clone());
        }
        let locked = facts::read_locked_fields(&work_item);
        let body_locked = facts::is_field_locked(&locked, "body");
        let summary_locked = facts::is_field_locked(&locked, "summary");
        if !summary_locked {
            let current_summary_hash = work_item
                .properties
                .get(SUMMARY_PROPERTY)
                .and_then(Value::as_str)
                .map(body_text_hash);
            if current_summary_hash != baseline.initial_summary_hash
                && current_summary_hash != baseline.expected_provider_summary_hash
            {
                return Err(ConnectError::aborted(BODY_CONFLICT_SUMMARY));
            }
        }
        if body_locked {
            return Ok(());
        }

        let current_body = if retained_work.is_some() {
            retained_body.cloned()
        } else if work_item.summary.alive {
            self.find_work_body(&work_item.summary.id).await?
        } else {
            None
        };

        if let Some(init_body_id) = baseline.initial_body_item_id.as_deref() {
            match current_body {
                None => {
                    if baseline.expected_provider_body_hash.is_some() {
                        return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
                    }
                }
                Some(body) => {
                    if body.summary.id != init_body_id {
                        return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
                    }
                    let current = self
                        .library
                        .client
                        .item_body_get(ItemBodyKey {
                            space: self.library.space(),
                            item_id: body.summary.id,
                        })
                        .await?;
                    let current_hash = non_empty_text_hash(current.text.as_deref());
                    if current_hash != baseline.expected_provider_body_hash
                        && Some(&current.state.applied_version)
                            != baseline.initial_body_version.as_ref()
                        && current_hash != baseline.initial_body_text_hash
                    {
                        return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
                    }
                }
            }
        } else if let Some(body) = current_body {
            let current = self
                .library
                .client
                .item_body_get(ItemBodyKey {
                    space: self.library.space(),
                    item_id: body.summary.id,
                })
                .await?;
            let current_hash = non_empty_text_hash(current.text.as_deref());
            if current_hash.is_some() && current_hash != baseline.expected_provider_body_hash {
                return Err(ConnectError::aborted(BODY_CONFLICT_NEWLY_CREATED));
            }
        }
        Ok(())
    }

    /// Project an already-parsed zero-media work envelope with bounded CAS retries.
    /// Look up the unique alive `trove:work` item ID matching a canonical
    /// `ExternalId::key()` string.
    pub async fn lookup_work_id_by_key(
        &self,
        work_key: &str,
    ) -> Result<Option<String>, ConnectError> {
        let ext_id = ExternalId::from_key(work_key)?;
        let matches = self
            .lookup(Some(WORK_TYPE.into()), ext_id, String::new(), 2)
            .await?;
        match matches.entries.as_slice() {
            [entry] if entry.item.alive => Ok(Some(entry.item.id.clone())),
            _ => Ok(None),
        }
    }

    /// Returns `true` only when the user has explicitly locked the Work's `body`
    /// field (and either locked `summary` or left `summary` unchanged from the
    /// recorded baseline/provider text), so provider projection can safely attach
    /// files/members without overwriting any user-edited body or summary.
    pub async fn is_work_body_conflict_resolved_by_lock(
        &self,
        work_item_id: &str,
        baseline: Option<&ObservedWorkBodyBaseline>,
    ) -> Result<bool, ConnectError> {
        let work_item = match self.library.get(work_item_id.to_owned()).await {
            Ok(item) => item,
            Err(error) if error.code == ErrorCode::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if !work_item.summary.alive {
            return Ok(false);
        }
        let locked = facts::read_locked_fields(&work_item);
        if !facts::is_field_locked(&locked, "body") {
            return Ok(false);
        }
        if facts::is_field_locked(&locked, "summary") {
            return Ok(true);
        }
        let Some(baseline) = baseline else {
            return Ok(false);
        };
        let current_summary_hash = work_item
            .properties
            .get(SUMMARY_PROPERTY)
            .and_then(Value::as_str)
            .map(body_text_hash);
        Ok(current_summary_hash == baseline.initial_summary_hash
            || current_summary_hash == baseline.expected_provider_summary_hash)
    }

    pub async fn project_work_metadata(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
    ) -> Result<String, ConnectError> {
        let mut baseline = None;
        self.project_work_metadata_with_baseline(
            provider,
            view,
            account_scope,
            public,
            &mut baseline,
        )
        .await
    }

    /// Project an already-parsed zero-media work envelope with bounded CAS retries
    /// while preserving a caller-tracked first-observed work body baseline.
    pub async fn project_work_metadata_with_baseline(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<String, ConnectError> {
        let mut version = self.library.state().await?.applied_version;
        for retry in 0..=MAX_PROJECTION_CAS_RETRIES {
            match self
                .project_work_metadata_at_inner(
                    provider,
                    view,
                    account_scope,
                    public,
                    version.clone(),
                    baseline,
                )
                .await
            {
                Ok(work_id) => return Ok(work_id),
                Err(ProjectionAttemptError::GraphCasConflict {
                    error,
                    observed_version,
                }) if retry < MAX_PROJECTION_CAS_RETRIES => {
                    let current = self.library.state().await?.applied_version;
                    if current == observed_version {
                        return Err(error);
                    }
                    projection_cas_backoff(retry).await;
                    version = self.library.state().await?.applied_version;
                }
                Err(
                    ProjectionAttemptError::GraphCasConflict { error, .. }
                    | ProjectionAttemptError::Other(error),
                ) => return Err(error),
            }
        }
        unreachable!("bounded loop always returns")
    }

    /// Project a zero-media work envelope against an observed catalog version.
    pub async fn project_work_metadata_at(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        version: ItemVersion,
    ) -> Result<String, ConnectError> {
        let mut baseline = None;
        self.project_work_metadata_at_with_baseline(
            provider,
            view,
            account_scope,
            public,
            version,
            &mut baseline,
        )
        .await
    }

    /// Project a zero-media work envelope against an observed catalog version,
    /// enforcing a caller-tracked first-observed work body baseline.
    pub async fn project_work_metadata_at_with_baseline(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        version: ItemVersion,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<String, ConnectError> {
        self.project_work_metadata_at_inner(
            provider,
            view,
            account_scope,
            public,
            version,
            baseline,
        )
        .await
        .map_err(|err| match err {
            ProjectionAttemptError::GraphCasConflict { error, .. }
            | ProjectionAttemptError::Other(error) => error,
        })
    }

    async fn project_work_metadata_at_inner(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        version: ItemVersion,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<String, ProjectionAttemptError> {
        nonempty(provider, 1024, "publication provider")?;
        if public.has_media() {
            return Err(ConnectError::invalid_argument(
                "publication with media requires a PublishedFile; use project_metadata",
            )
            .into());
        }
        if public.replaces_body_text() {
            if let Some(existing) = baseline.as_mut() {
                self.verify_work_body_baseline(
                    provider,
                    account_scope,
                    public,
                    existing,
                    None,
                    None,
                )
                .await?;
            } else {
                *baseline = Some(
                    self.capture_work_body_baseline(provider, account_scope, public, None, None)
                        .await?,
                );
            }
        }
        let (work_ref, plan) = self
            .plan_work_publication(provider, view, account_scope, public, None)
            .await?;
        let progress = plan
            .apply(self.library, "work-publication", version.clone())
            .await
            .map_err(|error| {
                if error.code == ErrorCode::Aborted {
                    ProjectionAttemptError::GraphCasConflict {
                        error,
                        observed_version: version,
                    }
                } else {
                    ProjectionAttemptError::Other(error)
                }
            })?;
        let work_id = match work_ref {
            ItemRef::Id(id) => id,
            ItemRef::Temp(temp) => progress
                .created_items
                .get(&temp)
                .cloned()
                .ok_or_else(|| ConnectError::internal("missing created work item"))?,
        };
        let created_body_id = progress
            .created_items
            .get(WORK_BODY_TEMP_ID)
            .map(String::as_str);
        if let Some(b) = baseline.as_mut() {
            if b.work_id.is_none() {
                b.work_id = Some(work_id.clone());
            }
            if let Some(created) = created_body_id {
                b.created_body_item_id = Some(created.to_owned());
            }
        }
        self.finalize_publication_body_inner(
            Some(provider),
            account_scope,
            public,
            Some(&work_id),
            created_body_id,
            &progress.version,
            baseline.as_ref(),
        )
        .await
        .map_err(|error| {
            if error.code == ErrorCode::Aborted && !is_body_conflict_abort(&error) {
                ProjectionAttemptError::GraphCasConflict {
                    error,
                    observed_version: progress.version.clone(),
                }
            } else {
                ProjectionAttemptError::Other(error)
            }
        })?;
        Ok(work_id)
    }

    /// Apply an already parsed envelope. Errors here can depend on live Catalog or storage state.
    pub async fn project_metadata(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
    ) -> Result<(), ConnectError> {
        let mut cache = None;
        self.project_metadata_cached(provider, file, public, &mut cache)
            .await
    }

    /// Apply an already parsed envelope with bounded CAS retries and an optional
    /// per-drain `ProjectedWorkCache` to skip redundant Work/Author/Tag planning
    /// across consecutive members of the same Work.
    pub async fn project_metadata_cached(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        cache: &mut Option<ProjectedWorkCache>,
    ) -> Result<(), ConnectError> {
        let mut baseline = None;
        self.project_metadata_cached_with_baseline(provider, file, public, cache, &mut baseline)
            .await
    }

    /// Apply an already parsed envelope with bounded CAS retries, work cache,
    /// and a caller-tracked first-observed work body baseline.
    pub async fn project_metadata_cached_with_baseline(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        cache: &mut Option<ProjectedWorkCache>,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<(), ConnectError> {
        let mut version = self.library.state().await?.applied_version;
        for retry in 0..=MAX_PROJECTION_CAS_RETRIES {
            match self
                .project_metadata_at_cached_inner(
                    provider,
                    file,
                    public,
                    version.clone(),
                    cache,
                    baseline,
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err(ProjectionAttemptError::GraphCasConflict {
                    error,
                    observed_version,
                }) if retry < MAX_PROJECTION_CAS_RETRIES => {
                    *cache = None;
                    let current = self.library.state().await?.applied_version;
                    if current == observed_version {
                        return Err(error);
                    }
                    projection_cas_backoff(retry).await;
                    version = self.library.state().await?.applied_version;
                }
                Err(
                    ProjectionAttemptError::GraphCasConflict { error, .. }
                    | ProjectionAttemptError::Other(error),
                ) => {
                    *cache = None;
                    return Err(error);
                }
            }
        }
        unreachable!("bounded loop always returns")
    }

    /// Apply only against the version the host observed before checking member visibility.
    pub async fn project_metadata_at(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        version: ItemVersion,
    ) -> Result<(), ConnectError> {
        let mut cache = None;
        self.project_metadata_at_cached(provider, file, public, version, &mut cache)
            .await
    }

    /// Apply against an observed catalog version, using `cache` when the observed
    /// graph version and Work-level metadata fingerprint match the previous commit.
    pub async fn project_metadata_at_cached(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        version: ItemVersion,
        cache: &mut Option<ProjectedWorkCache>,
    ) -> Result<(), ConnectError> {
        let mut baseline = None;
        self.project_metadata_at_cached_with_baseline(
            provider,
            file,
            public,
            version,
            cache,
            &mut baseline,
        )
        .await
    }

    /// Apply against an observed catalog version, using `cache` and enforcing
    /// a caller-tracked first-observed work body baseline.
    pub async fn project_metadata_at_cached_with_baseline(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        version: ItemVersion,
        cache: &mut Option<ProjectedWorkCache>,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<(), ConnectError> {
        self.project_metadata_at_cached_inner(provider, file, public, version, cache, baseline)
            .await
            .map_err(|err| match err {
                ProjectionAttemptError::GraphCasConflict { error, .. }
                | ProjectionAttemptError::Other(error) => error,
            })
    }

    async fn project_metadata_at_cached_inner(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        version: ItemVersion,
        cache: &mut Option<ProjectedWorkCache>,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<(), ProjectionAttemptError> {
        nonempty(provider, 1024, "publication provider")?;
        let norm_provider = publication_provider(provider);
        let explicit_scope = AccountScope::from_optional(file.account_scope)?;
        let effective_scope = public.effective_account_scope(norm_provider, &explicit_scope)?;
        let (source_provider, record_pub_provider) = resolve_provider_pair(
            norm_provider,
            file.view_source(norm_provider),
            &public.0.work,
        )?;
        let workspace_id = self.library.space().workspace_id;
        let default_role = file
            .view
            .map(ProviderViewSpec::effective_creator_role)
            .unwrap_or("author");
        let fingerprint = work_projection_fingerprint(
            &workspace_id,
            norm_provider,
            &source_provider,
            record_pub_provider,
            &effective_scope,
            default_role,
            &public.0,
        )?;

        if public.replaces_body_text() {
            if let Some(existing) = baseline.as_mut() {
                self.verify_work_body_baseline(
                    provider,
                    file.account_scope,
                    public,
                    existing,
                    None,
                    None,
                )
                .await?;
            } else {
                *baseline = Some(
                    self.capture_work_body_baseline(
                        provider,
                        file.account_scope,
                        public,
                        None,
                        None,
                    )
                    .await?,
                );
            }
        }

        if let Some(cached) = cache.as_ref()
            && cached.workspace_id == workspace_id
            && cached.version == version
            && cached.fingerprint == fingerprint
            && let Some(plan) = self
                .plan_publication_with_cached_work(
                    norm_provider,
                    &source_provider,
                    record_pub_provider,
                    &effective_scope,
                    file,
                    public,
                    &cached.work_id,
                )
                .await?
        {
            let work_id = cached.work_id.clone();
            let progress = plan
                .apply(self.library, "publication", version.clone())
                .await
                .map_err(|error| {
                    if error.code == ErrorCode::Aborted {
                        ProjectionAttemptError::GraphCasConflict {
                            error,
                            observed_version: version,
                        }
                    } else {
                        ProjectionAttemptError::Other(error)
                    }
                })?;
            if let Some(b) = baseline.as_mut()
                && b.work_id.is_none()
            {
                b.work_id = Some(work_id.clone());
            }
            self.finalize_publication_body_inner(
                Some(provider),
                file.account_scope,
                public,
                Some(&work_id),
                None,
                &progress.version,
                baseline.as_ref(),
            )
            .await
            .map_err(|error| {
                if error.code == ErrorCode::Aborted && !is_body_conflict_abort(&error) {
                    ProjectionAttemptError::GraphCasConflict {
                        error,
                        observed_version: progress.version.clone(),
                    }
                } else {
                    ProjectionAttemptError::Other(error)
                }
            })?;
            *cache = Some(ProjectedWorkCache {
                workspace_id,
                work_id,
                fingerprint,
                version: progress.version,
            });
            return Ok(());
        }

        *cache = None;
        let (work_ref, plan) = self
            .plan_publication_resolved_with_file_transfers(
                provider,
                file,
                public,
                None,
                None,
                &BTreeSet::new(),
                None,
            )
            .await?;
        let progress = plan
            .apply(self.library, "publication", version.clone())
            .await
            .map_err(|error| {
                if error.code == ErrorCode::Aborted {
                    ProjectionAttemptError::GraphCasConflict {
                        error,
                        observed_version: version,
                    }
                } else {
                    ProjectionAttemptError::Other(error)
                }
            })?;
        let work_id = match work_ref {
            ItemRef::Id(id) => id,
            ItemRef::Temp(temp) => progress
                .created_items
                .get(&temp)
                .cloned()
                .ok_or_else(|| ConnectError::internal("missing created work item"))?,
        };
        let created_body_id = progress
            .created_items
            .get(WORK_BODY_TEMP_ID)
            .map(String::as_str);
        if let Some(b) = baseline.as_mut() {
            if b.work_id.is_none() {
                b.work_id = Some(work_id.clone());
            }
            if let Some(created) = created_body_id {
                b.created_body_item_id = Some(created.to_owned());
            }
        }
        self.finalize_publication_body_inner(
            Some(provider),
            file.account_scope,
            public,
            Some(&work_id),
            created_body_id,
            &progress.version,
            baseline.as_ref(),
        )
        .await
        .map_err(|error| {
            if error.code == ErrorCode::Aborted && !is_body_conflict_abort(&error) {
                ProjectionAttemptError::GraphCasConflict {
                    error,
                    observed_version: progress.version.clone(),
                }
            } else {
                ProjectionAttemptError::Other(error)
            }
        })?;
        *cache = Some(ProjectedWorkCache {
            workspace_id,
            work_id,
            fingerprint,
            version: progress.version,
        });
        Ok(())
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
        self.finalize_publication_body_inner(
            None,
            None,
            metadata,
            work_id,
            created_work_body_id,
            expected_graph_version,
            None,
        )
        .await
    }

    /// Account-scoped variant of `finalize_publication_body` that resolves the
    /// Work using `work_external_id_scoped(provider, effective_scope)` when
    /// `work_id` is not supplied by the caller.
    pub async fn finalize_publication_body_scoped(
        &self,
        provider: &str,
        account_scope: Option<&str>,
        metadata: &PublicationMetadata,
        work_id: Option<&str>,
        created_work_body_id: Option<&str>,
        expected_graph_version: &ItemVersion,
    ) -> Result<(), ConnectError> {
        self.finalize_publication_body_inner(
            Some(provider),
            account_scope,
            metadata,
            work_id,
            created_work_body_id,
            expected_graph_version,
            None,
        )
        .await
    }

    /// Account-scoped variant of `finalize_publication_body` that verifies the
    /// Work's unlocked summary and body against `baseline` so unrelated graph
    /// commits proceed while any concurrent user body/summary edit aborts with
    /// a semantic body conflict.
    #[allow(clippy::too_many_arguments)]
    pub async fn finalize_publication_body_with_baseline(
        &self,
        provider: &str,
        account_scope: Option<&str>,
        metadata: &PublicationMetadata,
        work_id: Option<&str>,
        created_work_body_id: Option<&str>,
        expected_graph_version: &ItemVersion,
        baseline: Option<&ObservedWorkBodyBaseline>,
    ) -> Result<(), ConnectError> {
        self.finalize_publication_body_inner(
            Some(provider),
            account_scope,
            metadata,
            work_id,
            created_work_body_id,
            expected_graph_version,
            baseline,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_publication_body_inner(
        &self,
        provider: Option<&str>,
        account_scope: Option<&str>,
        metadata: &PublicationMetadata,
        work_id: Option<&str>,
        created_work_body_id: Option<&str>,
        expected_graph_version: &ItemVersion,
        baseline: Option<&ObservedWorkBodyBaseline>,
    ) -> Result<(), ConnectError> {
        self.finalize_publication_body_with_hook(
            provider,
            account_scope,
            metadata,
            work_id,
            created_work_body_id,
            expected_graph_version,
            baseline,
            || async {},
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_publication_body_with_hook<F, Fut>(
        &self,
        provider: Option<&str>,
        account_scope: Option<&str>,
        metadata: &PublicationMetadata,
        work_id: Option<&str>,
        created_work_body_id: Option<&str>,
        expected_graph_version: &ItemVersion,
        baseline: Option<&ObservedWorkBodyBaseline>,
        before_body_edit: F,
    ) -> Result<(), ConnectError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let Some(body_text) = metadata.0.work.body_document() else {
            return Ok(());
        };
        facts::validate_public_text(body_text, "work body")?;

        // Always resolve the parent Work first so concurrent user body/summary
        // edits are classified as semantic body conflicts even when the catalog
        // graph version also advanced (e.g. `patch_work_metadata` updating
        // `trove:summary` alongside `trove:work_body`).
        let resolved_work_id = if let Some(id) = work_id {
            id.to_owned()
        } else {
            let lookup_work_ext = match provider {
                Some(provider) => {
                    let scope = AccountScope::from_optional(account_scope)?;
                    metadata.work_external_id_scoped(provider, &scope)?
                }
                None => metadata.0.work.external_id.clone(),
            };
            let works = self
                .lookup(Some(WORK_TYPE.into()), lookup_work_ext, String::new(), 2)
                .await?;
            let [work] = works.entries.as_slice() else {
                return Err(ConnectError::failed_precondition(
                    "work missing after publication",
                ));
            };
            work.item.id.clone()
        };

        let graph_version_before_read = self.library.state().await?.applied_version;
        let work_item = self.library.get(resolved_work_id.clone()).await?;
        if !work_item.summary.alive {
            return Err(ConnectError::aborted(
                "parent work is no longer alive before finalizing publication work body",
            ));
        }
        let locked = facts::read_locked_fields(&work_item);
        let body_locked = facts::is_field_locked(&locked, "body");
        let summary_locked = facts::is_field_locked(&locked, "summary");
        if !summary_locked && let Some(baseline) = baseline {
            let current_summary_hash = work_item
                .properties
                .get(SUMMARY_PROPERTY)
                .and_then(Value::as_str)
                .map(body_text_hash);
            if current_summary_hash != baseline.initial_summary_hash
                && current_summary_hash != baseline.expected_provider_summary_hash
            {
                return Err(ConnectError::aborted(BODY_CONFLICT_SUMMARY));
            }
        }
        if body_locked {
            return Ok(());
        }

        let attached_body = self.find_work_body(&resolved_work_id).await?;
        let body_id = if let Some(id) = created_work_body_id {
            if let Some(attached) = attached_body.as_ref()
                && attached.summary.id != id
            {
                return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
            }
            if attached_body.is_none() {
                if baseline.is_some() {
                    return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
                }
                return Err(ConnectError::aborted(
                    "catalog changed before finalizing publication work body",
                ));
            }
            id.to_owned()
        } else {
            attached_body.map(|item| item.summary.id).ok_or_else(|| {
                if baseline.is_some() {
                    ConnectError::aborted(BODY_CONFLICT_EDIT)
                } else {
                    ConnectError::failed_precondition("work body missing after publication")
                }
            })?
        };
        if let Some(baseline) = baseline
            && let Some(init_body_id) = baseline.initial_body_item_id.as_deref()
            && body_id != init_body_id
        {
            return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
        }

        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: body_id.clone(),
        };
        let current = self.library.client.item_body_get(key.clone()).await?;
        let prev_text = current.text.clone();
        let prev_version = current.state.applied_version.clone();

        let newly_created = created_work_body_id.is_some()
            || baseline.is_some_and(|b| b.initial_body_item_id.is_none());
        if newly_created
            && prev_text
                .as_deref()
                .is_some_and(|existing| !existing.is_empty() && existing != body_text)
        {
            return Err(ConnectError::aborted(BODY_CONFLICT_NEWLY_CREATED));
        }
        if let Some(baseline) = baseline
            && baseline.initial_body_item_id.is_some()
            && prev_text.as_deref() != Some(body_text)
            && Some(&prev_version) != baseline.initial_body_version.as_ref()
            && non_empty_text_hash(prev_text.as_deref()) != baseline.initial_body_text_hash
        {
            return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
        }
        if prev_text.as_deref() == Some(body_text) {
            return Ok(());
        }

        let graph_version_after_read = self.library.state().await?.applied_version;
        if baseline.is_none() && graph_version_after_read != *expected_graph_version {
            return Err(ConnectError::aborted(
                "catalog changed before finalizing publication work body",
            ));
        }
        if graph_version_after_read != graph_version_before_read {
            // Re-verify work summary, lock, and body attachment if the graph advanced
            // during our read; unrelated graph commits may proceed safely.
            let work_recheck = self.library.get(resolved_work_id.clone()).await?;
            if !work_recheck.summary.alive {
                return Err(ConnectError::aborted(
                    "catalog changed while reading publication work body",
                ));
            }
            let recheck_locked = facts::read_locked_fields(&work_recheck);
            let recheck_body_locked = facts::is_field_locked(&recheck_locked, "body");
            let recheck_summary_locked = facts::is_field_locked(&recheck_locked, "summary");
            if !recheck_summary_locked && let Some(baseline) = baseline {
                let current_summary_hash = work_recheck
                    .properties
                    .get(SUMMARY_PROPERTY)
                    .and_then(Value::as_str)
                    .map(body_text_hash);
                if current_summary_hash != baseline.initial_summary_hash
                    && current_summary_hash != baseline.expected_provider_summary_hash
                {
                    return Err(ConnectError::aborted(BODY_CONFLICT_SUMMARY));
                }
            }
            if recheck_body_locked {
                return Ok(());
            }
            let still_attached = self
                .find_work_body(&resolved_work_id)
                .await?
                .is_some_and(|b| b.summary.id == body_id);
            if !still_attached {
                return Err(ConnectError::aborted(BODY_CONFLICT_EDIT));
            }
        }

        before_body_edit().await;

        let after_version = self
            .write_work_body_text(&body_id, body_text, Some(&prev_version))
            .await
            .map_err(|error| {
                if error.code == ErrorCode::Aborted {
                    ConnectError::aborted(BODY_CONFLICT_EDIT)
                } else {
                    error
                }
            })?;

        // Post-write linearizability guard: if a concurrent graph commit locked
        // `body`, modified `trove:summary`, or detached `has_body` while
        // `item_body_edit` was in flight, roll the body back to its exact prior
        // content (CAS-guarded on `after_version` so any newer user body edit is
        // preserved) and abort with a semantic body conflict.
        let post_graph_version = self.library.state().await?.applied_version;
        if post_graph_version != graph_version_after_read {
            let work_after = self.library.get(resolved_work_id.clone()).await?;
            let after_locked = facts::read_locked_fields(&work_after);
            let locked = facts::is_field_locked(&after_locked, "body");
            let summary_locked = facts::is_field_locked(&after_locked, "summary");
            let summary_raced = !summary_locked
                && baseline.is_some_and(|b| {
                    let current_summary_hash = work_after
                        .properties
                        .get(SUMMARY_PROPERTY)
                        .and_then(Value::as_str)
                        .map(body_text_hash);
                    current_summary_hash != b.initial_summary_hash
                        && current_summary_hash != b.expected_provider_summary_hash
                });
            let detached = !work_after.summary.alive
                || !self
                    .find_work_body(&resolved_work_id)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|b| b.summary.id == body_id);
            if locked || summary_raced || detached {
                if let Some(applied_ver) = after_version.as_ref() {
                    let rollback_text = prev_text.as_deref().unwrap_or("");
                    let _ = self
                        .write_work_body_text(&body_id, rollback_text, Some(applied_ver))
                        .await;
                }
                let reason = if locked {
                    BODY_CONFLICT_LOCKED
                } else if summary_raced {
                    BODY_CONFLICT_SUMMARY
                } else {
                    BODY_CONFLICT_EDIT
                };
                return Err(ConnectError::aborted(reason));
            }
        }
        Ok(())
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
        self.upsert_work_body_checked(work_id, text, format, None, None)
            .await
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

    /// Read the current text of a `trove:work`'s optional `trove:work_body` item.
    pub async fn read_work_body_text(&self, work_id: &str) -> Result<Option<String>, ConnectError> {
        let Some(body) = self.find_work_body(work_id).await? else {
            return Ok(None);
        };
        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: body.summary.id,
        };
        let current = self.library.client.item_body_get(key).await?;
        Ok(current.text)
    }

    /// Write validated public text directly to an existing `trove:work_body` item
    /// with optional positive `ItemVersion` CAS.
    pub async fn write_work_body_text(
        &self,
        body_item_id: &str,
        text: &str,
        expected_body_version: Option<&ItemVersion>,
    ) -> Result<Option<ItemVersion>, ConnectError> {
        facts::validate_public_text(text, "work body")?;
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
            return Ok(None);
        }
        let payload = serde_json::to_vec(&(body_item_id, &current.state.applied_version, text))
            .map_err(|_| ConnectError::internal("invalid work body edit command"))?;
        let command_id = format!("trove:catalog:work-body:{}", blake3::hash(&payload));
        let edited = self
            .library
            .client
            .item_body_edit(EditItemBody {
                key,
                command_id,
                expected_version: Some(current.state.applied_version),
                text: text.to_owned(),
            })
            .await?;
        Ok(Some(edited.snapshot.state.applied_version))
    }

    /// Write validated public text to a `trove:work_body` item while enforcing
    /// parent Work liveness, `trove:has_body` attachment, CRDT `"body"` lock checks,
    /// positive `ItemVersion` CAS, and post-write linearizable rollback if a concurrent
    /// `"body"` lock or `has_body` detachment raced mid-flight.
    pub async fn write_work_body_guarded(
        &self,
        work_id: &str,
        body_item_id: &str,
        text: &str,
        expected_body_version: Option<&ItemVersion>,
    ) -> Result<Option<ItemVersion>, ConnectError> {
        self.write_work_body_guarded_with_hook(
            work_id,
            body_item_id,
            text,
            expected_body_version,
            || async {},
        )
        .await
    }

    /// Hooked variant of [`Self::write_work_body_guarded`] allowing deterministic
    /// mid-flight race testing between pre-write verification and `item_body_edit`.
    pub async fn write_work_body_guarded_with_hook<F, Fut>(
        &self,
        work_id: &str,
        body_item_id: &str,
        text: &str,
        expected_body_version: Option<&ItemVersion>,
        before_body_edit: F,
    ) -> Result<Option<ItemVersion>, ConnectError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        facts::validate_public_text(text, "work body")?;
        let graph_ver_before = self.library.state().await?.applied_version;

        let work = self.library.get(work_id.to_owned()).await?;
        if !work.summary.alive {
            return Err(ConnectError::aborted(
                "parent work is no longer alive before body write",
            ));
        }
        if facts::is_field_locked(&facts::read_locked_fields(&work), "body") {
            return Err(ConnectError::aborted(
                "work body is locked by trove:locked_fields",
            ));
        }
        let attached_body = self.find_work_body(work_id).await?;
        if !attached_body
            .as_ref()
            .is_some_and(|b| b.summary.alive && b.summary.id == body_item_id)
        {
            return Err(ConnectError::aborted(
                "work body is detached or replaced on parent work",
            ));
        }

        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: body_item_id.to_owned(),
        };
        let current = self.library.client.item_body_get(key).await?;
        let prev_text = current.text.clone();
        let prev_version = current.state.applied_version.clone();
        if let Some(expected) = expected_body_version
            && prev_version != *expected
        {
            return Err(ConnectError::aborted("work body changed before write"));
        }
        if prev_text.as_deref() == Some(text) {
            return Ok(None);
        }

        before_body_edit().await;

        let after_version = self
            .write_work_body_text(body_item_id, text, Some(&prev_version))
            .await?;

        // Post-write linearizability check: if the graph advanced while the body edit
        // was in flight, re-verify parent liveness, `"body"` lock, and `trove:has_body`
        // attachment; roll back CAS-guarded on `after_version` if any invariant broke!
        if self.library.state().await?.applied_version != graph_ver_before {
            let work_after = self.library.get(work_id.to_owned()).await.ok();
            let still_attached = self
                .find_work_body(work_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|b| b.summary.alive && b.summary.id == body_item_id);
            let raced = !still_attached
                || work_after.as_ref().is_none_or(|w| {
                    !w.summary.alive
                        || facts::is_field_locked(&facts::read_locked_fields(w), "body")
                });
            if raced {
                if let Some(applied_ver) = after_version.as_ref() {
                    let rollback_text = prev_text.as_deref().unwrap_or("");
                    let _ = self
                        .write_work_body_text(body_item_id, rollback_text, Some(applied_ver))
                        .await;
                }
                return Err(ConnectError::aborted(
                    "work body lock or attachment raced during guarded body write",
                ));
            }
        }
        Ok(after_version)
    }

    /// Plan graph mutations for a zero-media work publication (Work + optional
    /// `trove:work_body` + multi-author + structured tags, without any File/Artifact).
    pub async fn plan_work_publication(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
    ) -> Result<(ItemRef, PublicationPlan), ConnectError> {
        self.plan_work_publication_with_retained_body(
            provider,
            view,
            account_scope,
            metadata,
            retained_work,
            None,
        )
        .await
    }

    /// Plan graph mutations for a zero-media work publication against a hidden
    /// retained Work, supplying any pre-existing hidden `trove:has_body` edge
    /// and `trove:work_body` item so `HAS_BODY_RELATION` cardinality `One` is
    /// respected.
    pub async fn plan_work_publication_with_retained_body(
        &self,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
        retained_body: Option<(&str, &Item)>,
    ) -> Result<(ItemRef, PublicationPlan), ConnectError> {
        if metadata.has_media() {
            return Err(ConnectError::invalid_argument(
                "plan_work_publication does not accept media envelopes",
            ));
        }
        let provider = publication_provider(provider);
        let explicit_scope = AccountScope::from_optional(account_scope)?;
        let effective_scope = metadata.effective_account_scope(provider, &explicit_scope)?;
        metadata.validate_namespaces(provider, &effective_scope)?;
        let view_source = view.map(|spec| spec.id.as_str()).or_else(|| {
            (provider == LOCAL_IMPORT_PROVIDER).then_some(identity::LOCAL_PROVIDER_SLUG)
        });
        let (source_provider, record_pub_provider) =
            resolve_provider_pair(provider, view_source, &metadata.0.work)?;
        let mut plan = PublicationPlan::default();
        let work = self
            .plan_work_authors_and_tags(
                provider,
                &source_provider,
                record_pub_provider,
                view,
                &effective_scope,
                &metadata.0,
                retained_work,
                retained_body,
                &mut plan,
            )
            .await?;
        Ok((work, plan))
    }

    /// Plan a publication against an observed version. The library authority
    /// can identify a Work retained by one of its own member deletions.
    pub async fn plan_publication(
        &self,
        provider: &str,
        publication: PublishedFile<'_>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
    ) -> Result<PublicationPlan, ConnectError> {
        self.plan_publication_with_file_transfers(
            provider,
            publication,
            metadata,
            retained_work,
            &BTreeSet::new(),
            None,
        )
        .await
    }

    /// Plan a publication against a hidden retained Work, supplying any
    /// pre-existing hidden `trove:has_body` edge and `trove:work_body` item
    /// read inside the storage layer.
    pub async fn plan_publication_with_retained_body(
        &self,
        provider: &str,
        publication: PublishedFile<'_>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
        retained_body: Option<(&str, &Item)>,
    ) -> Result<PublicationPlan, ConnectError> {
        let (_, plan) = self
            .plan_publication_resolved_with_file_transfers(
                provider,
                publication,
                metadata,
                retained_work,
                retained_body,
                &BTreeSet::new(),
                None,
            )
            .await?;
        Ok(plan)
    }

    pub(super) async fn plan_publication_with_file_transfers(
        &self,
        provider: &str,
        publication: PublishedFile<'_>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
        allowed_transfer_file_keys: &BTreeSet<String>,
        variant_key_override: Option<&str>,
    ) -> Result<PublicationPlan, ConnectError> {
        // Promotion can already be nested under a full enrichment apply.
        // Keep the publication planner out of the caller's future.
        let (_, plan) = Box::pin(self.plan_publication_resolved_with_file_transfers(
            provider,
            publication,
            metadata,
            retained_work,
            None,
            allowed_transfer_file_keys,
            variant_key_override,
        ))
        .await?;
        Ok(plan)
    }

    #[allow(clippy::too_many_arguments)]
    async fn plan_publication_resolved_with_file_transfers(
        &self,
        provider: &str,
        publication: PublishedFile<'_>,
        metadata: &PublicationMetadata,
        retained_work: Option<&Item>,
        retained_body: Option<(&str, &Item)>,
        allowed_transfer_file_keys: &BTreeSet<String>,
        variant_key_override: Option<&str>,
    ) -> Result<(ItemRef, PublicationPlan), ConnectError> {
        let public = &metadata.0;
        let Some(media) = &public.media else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication cannot bind a File item; use project_work_metadata",
            ));
        };
        if identity::is_local_provider(provider)
            && matches!(
                public.member_class,
                MetadataMemberClass::SingleFileTarget { .. }
            )
        {
            return Err(ConnectError::invalid_argument(
                "local import requires a persisted LocalMemberIdentity (local-member:<uuid>), not a path-derived single-file target",
            ));
        }
        let provider = publication_provider(provider);
        let explicit_scope = AccountScope::from_optional(publication.account_scope)?;
        let effective_scope = metadata.effective_account_scope(provider, &explicit_scope)?;
        metadata.validate_namespaces(provider, &effective_scope)?;

        let file = self.library.get(publication.item_id.into()).await?;
        if !file.summary.alive || file.summary.kind != ItemContentKind::File {
            return Err(ConnectError::invalid_argument(
                "publication requires a live File item",
            ));
        }
        if publication.file.is_some() && file.summary.file.as_ref() != publication.file {
            return Err(ConnectError::aborted("published File version has changed"));
        }

        let (source_provider, record_pub_provider) =
            resolve_provider_pair(provider, publication.view_source(provider), &public.work)?;
        let mut plan = PublicationPlan::default();
        let work = self
            .plan_work_authors_and_tags(
                provider,
                &source_provider,
                record_pub_provider,
                publication.view,
                &effective_scope,
                public,
                retained_work,
                retained_body,
                &mut plan,
            )
            .await?;

        self.publication_member(
            provider,
            &source_provider,
            record_pub_provider,
            &effective_scope,
            publication,
            public,
            media,
            &work,
            &file,
            allowed_transfer_file_keys,
            variant_key_override,
            &mut plan,
        )
        .await?;
        plan.snapshots.insert(file.summary.id, file.properties);
        if retained_work.is_none() {
            plan.snapshot_member_edits(self, provider, &effective_scope, metadata)
                .await?;
        }
        Ok((work, plan))
    }

    #[allow(clippy::too_many_arguments)]
    async fn plan_publication_with_cached_work(
        &self,
        provider: &str,
        source_provider: &str,
        record_pub_provider: bool,
        effective_scope: &AccountScope,
        publication: PublishedFile<'_>,
        metadata: &PublicationMetadata,
        cached_work_id: &str,
    ) -> Result<Option<PublicationPlan>, ConnectError> {
        let public = &metadata.0;
        let Some(media) = &public.media else {
            return Err(ConnectError::invalid_argument(
                "zero-media publication cannot bind a File item; use project_work_metadata",
            ));
        };
        if identity::is_local_provider(provider)
            && matches!(
                public.member_class,
                MetadataMemberClass::SingleFileTarget { .. }
            )
        {
            return Err(ConnectError::invalid_argument(
                "local import requires a persisted LocalMemberIdentity (local-member:<uuid>), not a path-derived single-file target",
            ));
        }
        metadata.validate_namespaces(provider, effective_scope)?;

        let scoped_work_key =
            identity::scoped_work_external_id(provider, effective_scope, &public.work.external_id)?
                .key()?;
        let work_item = match self.library.get(cached_work_id.to_owned()).await {
            Ok(item) => item,
            Err(error) if error.code == ErrorCode::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !work_item.summary.alive
            || !work_item.summary.types.iter().any(|ty| ty == WORK_TYPE)
            || work_item
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(Value::as_str)
                != Some(scoped_work_key.as_str())
        {
            return Ok(None);
        }

        let file = self.library.get(publication.item_id.into()).await?;
        if !file.summary.alive || file.summary.kind != ItemContentKind::File {
            return Err(ConnectError::invalid_argument(
                "publication requires a live File item",
            ));
        }
        if publication.file.is_some() && file.summary.file.as_ref() != publication.file {
            return Err(ConnectError::aborted("published File version has changed"));
        }

        let mut plan = PublicationPlan::default();
        let work = ItemRef::Id(work_item.summary.id);
        let empty_transfers = BTreeSet::new();
        self.publication_member(
            provider,
            source_provider,
            record_pub_provider,
            effective_scope,
            publication,
            public,
            media,
            &work,
            &file,
            &empty_transfers,
            None,
            &mut plan,
        )
        .await?;
        plan.snapshots.insert(file.summary.id, file.properties);
        plan.snapshot_member_edits(self, provider, effective_scope, metadata)
            .await?;
        Ok(Some(plan))
    }

    #[allow(clippy::too_many_arguments)]
    async fn plan_work_authors_and_tags(
        &self,
        provider: &str,
        source_provider: &str,
        record_pub_provider: bool,
        view: Option<&ProviderViewSpec>,
        effective_scope: &AccountScope,
        public: &PublicMetadata,
        retained_work: Option<&Item>,
        retained_body: Option<(&str, &Item)>,
        plan: &mut PublicationPlan,
    ) -> Result<ItemRef, ConnectError> {
        let scoped_work_ext =
            identity::scoped_work_external_id(provider, effective_scope, &public.work.external_id)?;
        let mut work_properties = public.work.properties(source_provider)?;
        if record_pub_provider {
            work_properties.insert(PUBLICATION_PROVIDER.into(), provider.into());
        }
        let work = if let Some(item) = retained_work {
            let key = scoped_work_ext.key()?;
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
            plan.snapshots
                .insert(item.summary.id.clone(), item.properties.clone());
            update_publication_record(
                item,
                WORK_TYPE,
                Some(&public.work.title),
                work_properties,
                &mut plan.mutations,
            )?
        } else {
            self.publication_record(
                "work".into(),
                WORK_TYPE,
                &scoped_work_ext,
                Some(&public.work.title),
                work_properties,
                plan,
            )
            .await?
        };

        let existing_work_locked = match &work {
            ItemRef::Id(work_id) => {
                let existing = match retained_work {
                    Some(item) if item.summary.id == *work_id => item.clone(),
                    _ => self.library.get(work_id.clone()).await?,
                };
                facts::read_locked_fields(&existing)
            }
            ItemRef::Temp(_) => BTreeSet::new(),
        };
        self.plan_work_references(
            provider,
            &work,
            &scoped_work_ext,
            public
                .work
                .references
                .as_ref()
                .filter(|_| !facts::is_field_locked(&existing_work_locked, "ext.references")),
            plan,
        )
        .await?;

        let body_locked = facts::is_field_locked(&existing_work_locked, "body");
        let body_format_locked = facts::is_field_locked(&existing_work_locked, "body_format");
        let authors_locked = facts::is_field_locked(&existing_work_locked, "authors");
        let tags_locked = facts::is_field_locked(&existing_work_locked, "tags");

        if !body_locked && public.work.body_document().is_some() {
            let existing_body = match &work {
                ItemRef::Id(_) if retained_work.is_some() => {
                    retained_body.map(|(_, body)| body.clone())
                }
                ItemRef::Id(work_id) => self.find_work_body(work_id).await?,
                ItemRef::Temp(_) => None,
            };
            match existing_body {
                Some(body) => {
                    if !body_format_locked && let Some(format) = public.work.body_format.as_deref()
                    {
                        facts::validate_body_format(format)?;
                        if body
                            .properties
                            .get(facts::BODY_FORMAT_PROPERTY)
                            .and_then(Value::as_str)
                            != Some(format)
                        {
                            plan.snapshots
                                .insert(body.summary.id.clone(), body.properties);
                            plan.mutations.push(ItemMutation::SetProperty {
                                item: ItemRef::Id(body.summary.id),
                                key: facts::BODY_FORMAT_PROPERTY.into(),
                                value: Some(format.into()),
                            });
                        }
                    }
                }
                None => {
                    plan.mutations.push(work_body_mutation(
                        WORK_BODY_TEMP_ID.into(),
                        public.work.title.clone(),
                        (!body_format_locked)
                            .then_some(public.work.body_format.as_deref())
                            .flatten(),
                    )?);
                    self.publication_edge(
                        HAS_BODY_RELATION,
                        &work,
                        &ItemRef::Temp(WORK_BODY_TEMP_ID.into()),
                        provider,
                        EdgePresentation::Plain,
                        &mut plan.mutations,
                    )
                    .await?;
                }
            }
        } else if !body_locked && public.work.replaces_body_text() {
            let existing_body_edge = match &work {
                ItemRef::Id(_) if retained_work.is_some() => {
                    retained_body.map(|(edge_id, body)| (edge_id.to_owned(), body.clone()))
                }
                ItemRef::Id(work_id) => self.find_work_body_with_edge(work_id).await?,
                ItemRef::Temp(_) => None,
            };
            if let Some((edge_id, body)) = existing_body_edge {
                plan.mutations.push(ItemMutation::Unlink { edge_id });
                plan.mutations.push(ItemMutation::Delete {
                    item: ItemRef::Id(body.summary.id),
                });
            }
        }

        // Both the account namespace and the view's default role are known only here.
        let mut author_refs: BTreeMap<String, (ItemRef, BTreeSet<&str>)> = BTreeMap::new();
        let default_role = view
            .map(ProviderViewSpec::effective_creator_role)
            .unwrap_or("author");
        for (idx, author) in public.authors.iter().enumerate() {
            let start = plan.mutations.len();
            let scoped_author_ext = identity::scoped_author_external_id(
                provider,
                effective_scope,
                &author.external_id,
            )?;
            let entry = author_refs.entry(scoped_author_ext.key()?);
            let (author_ref, roles) = match entry {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let mut author_props = ItemProperties::from([(
                        facts::SOURCE_PROVIDER.into(),
                        source_provider.into(),
                    )]);
                    if record_pub_provider {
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
                    let item_ref = self
                        .publication_record(
                            format!("author-{idx}"),
                            PUBLIC_IDENTITY_TYPE,
                            &scoped_author_ext,
                            author.title.as_deref(),
                            author_props,
                            plan,
                        )
                        .await?;
                    entry.insert((item_ref, BTreeSet::new()))
                }
            };
            let role = author.role.as_deref().unwrap_or(default_role);
            if !authors_locked && roles.insert(role) {
                self.publication_edge(
                    AUTHORED_RELATION,
                    author_ref,
                    &work,
                    provider,
                    EdgePresentation::CreatorRole(role),
                    &mut plan.mutations,
                )
                .await?;
            }
            plan.finish_unit(start);
        }

        // Browser tags are shared across captures, including ones without a display site.
        let tag_source = if identity::is_browser_provider(provider) {
            identity::BROWSER_PROVIDER_SLUG
        } else {
            source_provider
        };
        let tag_namespace =
            if provider.starts_with("trove.") || identity::is_local_provider(provider) {
                identity::canonical_entity_namespace(provider, effective_scope)?
            } else {
                match effective_scope {
                    AccountScope::Shared => provider.to_owned(),
                    AccountScope::Account(acct) => format!("{provider}:{acct}"),
                }
            };
        if !tags_locked {
            for (index, tag) in public.tags.iter().enumerate() {
                let start = plan.mutations.len();
                let external_id = ExternalId {
                    namespace: tag_namespace.clone(),
                    value: tag.canonical_value(),
                };
                let mut tag_props =
                    ItemProperties::from([(facts::SOURCE_PROVIDER.into(), tag_source.into())]);
                if record_pub_provider {
                    tag_props.insert(PUBLICATION_PROVIDER.into(), provider.into());
                }
                if tag.structured || tag.namespace.is_some() {
                    let provider_tag = facts::ProviderTagIdentity {
                        provider: tag_source.to_owned(),
                        namespace: tag.namespace.clone().unwrap_or_default(),
                        normalized_name: tag.name.clone(),
                    };
                    tag_props.insert(facts::PROVIDER_TAG_KEY.into(), provider_tag.key()?.into());
                }
                let aliases = tag.effective_aliases();
                if !aliases.is_empty() {
                    tag_props.insert(facts::ALIASES_PROPERTY.into(), serde_json::json!(aliases));
                }
                if let Some(ext) = &tag.ext
                    && !ext.is_empty()
                {
                    tag_props.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
                }
                let target = self
                    .publication_record(
                        format!("tag-{index}"),
                        TAG_TYPE,
                        &external_id,
                        Some(&tag.name),
                        tag_props,
                        plan,
                    )
                    .await?;
                self.publication_edge(
                    WORK_TAG_RELATION,
                    &work,
                    &target,
                    provider,
                    EdgePresentation::Plain,
                    &mut plan.mutations,
                )
                .await?;
                plan.finish_unit(start);
            }
        }

        Ok(work)
    }

    async fn publication_record(
        &self,
        temp: String,
        type_id: &str,
        external_id: &ExternalId,
        title: Option<&str>,
        properties: ItemProperties,
        plan: &mut PublicationPlan,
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
                plan.mutations.push(record_mutation(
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
                let item_ref = update_publication_record(
                    &item,
                    type_id,
                    title,
                    properties,
                    &mut plan.mutations,
                )?;
                plan.snapshots.insert(item.summary.id, item.properties);
                Ok(item_ref)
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
        let (role, kind) = match presentation {
            EdgePresentation::Plain => (None, None),
            EdgePresentation::CreatorRole(role) => (Some(role), None),
            EdgePresentation::RelatedWork(kind) => (None, Some(kind)),
        };
        if let (ItemRef::Id(parent_id), ItemRef::Id(child_id)) = (parent, child) {
            let mut properties = vec![equal(SOURCE_PROPERTY, ItemScalar::String(provider.into()))];
            if let Some(kind) = kind {
                properties.push(equal(
                    RELATION_KIND_PROPERTY,
                    ItemScalar::String(kind.into()),
                ));
            }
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
                [_] => return Ok(()),
                _ => {
                    return Err(ConnectError::failed_precondition(
                        "ambiguous publication assertion",
                    ));
                }
            }
        }
        let temp = format!("edge-{}", mutations.len());
        let mutation = assertion_mutation(
            temp,
            relation.into(),
            parent.clone(),
            child.clone(),
            Assertion {
                source: provider.into(),
                confirmed: false,
                role: role.map(str::to_owned),
                properties: kind
                    .into_iter()
                    .map(|value| (RELATION_KIND_PROPERTY.into(), value.into()))
                    .collect(),
            },
        )?;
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
            let stored_source = item
                .properties
                .get(facts::SOURCE_PROVIDER)
                .and_then(Value::as_str);
            let first_site = identity::is_browser_provider(provider)
                && stored_source.is_some_and(identity::is_browser_provider);
            if stored_source != Some(provider) && !first_site {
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
    let locked = if type_id == WORK_TYPE {
        patch::filter_locked_publication_properties(item, &mut properties);
        facts::read_locked_fields(item)
    } else {
        BTreeSet::new()
    };
    update_properties(item, properties, mutations)?;
    let id = ItemRef::Id(item.summary.id.clone());
    if let Some(title) = title
        && type_id == WORK_TYPE
        && !facts::is_field_locked(&locked, "title")
        && item.summary.title != title
    {
        facts::validate_public_text(title, "catalog record title")?;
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
            facts::validate_public_url(valid, "source url")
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
            "https://cdn.example.org/key=abc/data=203.0.113.42/v.mp4",
            "https://example.org/view#access_token=secret",
        ] {
            let err = facts::validate_public_url(rejected, "source url").unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::InvalidArgument,
                "expected InvalidArgument for {rejected:?}"
            );
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn finalize_publication_body_rolls_back_and_aborts_if_body_lock_races_mid_flight() {
        let dir = tempfile::tempdir().unwrap();
        let owner = weft_core::service::Owner::open(&format!(
            "sqlite:{}",
            dir.path().join("pub-body-lock-race.sqlite").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "pub-lock-race-space");
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();

        let original_body = format!("Locked user body. {}", "Keep this prose. ".repeat(180));
        let incoming_body = format!(
            "Incoming live overwrite. {}",
            "Should not persist. ".repeat(180)
        );

        let initial_meta = PublicationMetadata::parse(
            &serde_json::to_vec(&serde_json::json!({
                "work": {
                    "external_id": {"namespace": "trove.alpha", "value": "work:lockrace"},
                    "title": "Race Work",
                    "body": original_body
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let (work_ref, muts) = catalog
            .plan_work_publication("trove.alpha", None, None, &initial_meta, None)
            .await
            .unwrap();
        let applied = library
            .apply("seed-work-pub".into(), None, muts.mutations)
            .await
            .unwrap();
        let work_id = match work_ref {
            ItemRef::Id(id) => id,
            ItemRef::Temp(temp) => applied.created_items[&temp].clone(),
        };
        let body_id = applied.created_items[WORK_BODY_TEMP_ID].clone();
        catalog
            .finalize_publication_body_scoped(
                "trove.alpha",
                None,
                &initial_meta,
                Some(&work_id),
                Some(&body_id),
                &applied.state.applied_version,
            )
            .await
            .unwrap();

        let incoming_meta = PublicationMetadata::parse(
            &serde_json::to_vec(&serde_json::json!({
                "work": {
                    "external_id": {"namespace": "trove.alpha", "value": "work:lockrace"},
                    "title": "Race Work",
                    "body": incoming_body
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let pinned_graph_ver = library.state().await.unwrap().applied_version;

        // Simulate a concurrent `body` lock landing RIGHT BETWEEN pre-check and `item_body_edit`!
        let err = catalog
            .finalize_publication_body_with_hook(
                Some("trove.alpha"),
                None,
                &incoming_meta,
                Some(&work_id),
                None,
                &pinned_graph_ver,
                None,
                || async {
                    catalog
                        .patch_work_metadata(
                            &work_id,
                            &WorkMetadataPatch {
                                lock_fields: vec!["body".into()],
                                ..WorkMetadataPatch::default()
                            },
                            None,
                            None,
                        )
                        .await
                        .unwrap();
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Aborted);

        // The locked body text MUST be preserved (rolled back cleanly)!
        let body_snap = weft_core::client::Client::direct(owner.clone())
            .item_body_get(ItemBodyKey {
                space: library.space(),
                item_id: body_id,
            })
            .await
            .unwrap();
        assert_eq!(body_snap.text.as_deref(), Some(original_body.as_str()));

        drop(library);
        owner.close().await.unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn projected_work_cache_reuses_work_and_invalidates_on_external_edit() {
        let dir = tempfile::tempdir().unwrap();
        let owner = weft_core::service::Owner::open(&format!(
            "sqlite:{}",
            dir.path().join("pub-work-cache.sqlite").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "pub-work-cache-space");
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();

        let make_file = |idx: u8| ItemMutation::Create {
            temp_id: format!("file-{idx}"),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: format!("p{idx:04}.jpg"),
            properties: ItemProperties::new(),
            file: Some(ItemFile {
                hash: format!("{idx:02x}").repeat(32),
                size: 1024 + u64::from(idx),
                media_type: "image/jpeg".into(),
            }),
        };
        let created = library
            .apply(
                "seed-files".into(),
                None,
                vec![make_file(1), make_file(2), make_file(3)],
            )
            .await
            .unwrap();
        let tags: Vec<String> = (0..30).map(|i| format!("tag-{i:02}")).collect();
        let make_meta = |ordinal: u64, title: &str| {
            PublicationMetadata::parse(
                &serde_json::to_vec(&serde_json::json!({
                    "author": {
                        "external_id": {"namespace": "trove.alpha", "value": "author:1"},
                        "title": "Alpha Author"
                    },
                    "work": {
                        "external_id": {"namespace": "trove.alpha", "value": "work:gallery-1"},
                        "title": title,
                    },
                    "media": {
                        "external_id": {"namespace": "trove.alpha", "value": format!("work:gallery-1:p:{ordinal}")},
                        "name": format!("p{ordinal:04}.jpg"),
                        "kind": "image",
                        "mime": "image/jpeg",
                        "page_ordinal": ordinal,
                    },
                    "tags": tags,
                }))
                .unwrap(),
            )
            .unwrap()
        };

        let mut cache = None;
        catalog
            .project_metadata_cached(
                "trove.alpha",
                PublishedFile {
                    item_id: &created.created_items["file-1"],
                    ..PublishedFile::default()
                },
                &make_meta(1, "Original Gallery"),
                &mut cache,
            )
            .await
            .unwrap();
        let first_cache = cache.clone().expect("cache populated after page 1");
        let work_id = first_cache.work_id().to_owned();

        // Page 2 with unchanged catalog version hits the cache fast path and advances version.
        catalog
            .project_metadata_cached(
                "trove.alpha",
                PublishedFile {
                    item_id: &created.created_items["file-2"],
                    ..PublishedFile::default()
                },
                &make_meta(2, "Original Gallery"),
                &mut cache,
            )
            .await
            .unwrap();
        let second_cache = cache.clone().expect("cache retained after page 2");
        assert_eq!(second_cache.work_id(), work_id);
        assert_ne!(second_cache.version, first_cache.version);

        // External edit locks title and advances catalog version, invalidating the cache.
        catalog
            .patch_work_metadata(
                &work_id,
                &WorkMetadataPatch {
                    title: Some("User Locked Title".into()),
                    lock_fields: vec!["title".into()],
                    ..WorkMetadataPatch::default()
                },
                None,
                None,
            )
            .await
            .unwrap();

        // Page 3 detects version mismatch, falls back cleanly, preserves locked title, and attaches page 3.
        catalog
            .project_metadata_cached(
                "trove.alpha",
                PublishedFile {
                    item_id: &created.created_items["file-3"],
                    ..PublishedFile::default()
                },
                &make_meta(3, "Original Gallery"),
                &mut cache,
            )
            .await
            .unwrap();
        let third_cache = cache.clone().expect("cache refreshed after page 3");
        assert_eq!(third_cache.work_id(), work_id);

        let work = library.get(work_id.clone()).await.unwrap();
        assert_eq!(work.summary.title, "User Locked Title");
        let artifacts = catalog
            .children_all(&work_id, WORK_ARTIFACT_RELATION)
            .await
            .unwrap();
        assert_eq!(artifacts.len(), 3);
        let work_tags = catalog
            .children_all(&work_id, WORK_TAG_RELATION)
            .await
            .unwrap();
        assert_eq!(work_tags.len(), 30);

        drop(library);
        owner.close().await.unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn project_metadata_retries_past_concurrent_aborts() {
        let dir = tempfile::tempdir().unwrap();
        let owner = weft_core::service::Owner::open(&format!(
            "sqlite:{}",
            dir.path().join("pub-concurrent-retries.sqlite").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "pub-concurrent-space");
        library.catalog().initialize().await.unwrap();

        let count = 6u8;
        let mutations: Vec<_> = (1..=count)
            .map(|idx| ItemMutation::Create {
                temp_id: format!("file-{idx}"),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: format!("p{idx:04}.jpg"),
                properties: ItemProperties::new(),
                file: Some(ItemFile {
                    hash: format!("{idx:02x}").repeat(32),
                    size: 512 + u64::from(idx),
                    media_type: "image/jpeg".into(),
                }),
            })
            .collect();
        let created = library
            .apply("seed-concurrent-files".into(), None, mutations)
            .await
            .unwrap();

        let mut tasks = Vec::new();
        for idx in 1..=count {
            let owner = owner.clone();
            let file_id = created.created_items[&format!("file-{idx}")].clone();
            tasks.push(tokio::spawn(async move {
                let lib = Library::local(owner, "pub-concurrent-space");
                let meta = PublicationMetadata::parse(
                    &serde_json::to_vec(&serde_json::json!({
                        "work": {
                            "external_id": {"namespace": "trove.alpha", "value": "work:concurrent-1"},
                            "title": "Concurrent Gallery",
                        },
                        "media": {
                            "external_id": {"namespace": "trove.alpha", "value": format!("work:concurrent-1:p:{idx}")},
                            "name": format!("p{idx:04}.jpg"),
                            "kind": "image",
                            "mime": "image/jpeg",
                            "page_ordinal": idx,
                        },
                        "tags": ["alpha", "beta", "gamma"],
                    }))
                    .unwrap(),
                )
                .unwrap();
                lib.catalog()
                    .project_metadata(
                        "trove.alpha",
                        PublishedFile {
                            item_id: &file_id,
                            ..PublishedFile::default()
                        },
                        &meta,
                    )
                    .await
            }));
        }
        for task in tasks {
            task.await.unwrap().unwrap();
        }

        let work = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "work:concurrent-1".into(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(work.entries.len(), 1);
        let artifacts = library
            .catalog()
            .children_all(&work.entries[0].item.id, WORK_ARTIFACT_RELATION)
            .await
            .unwrap();
        assert_eq!(artifacts.len(), usize::from(count));

        drop(library);
        owner.close().await.unwrap();
    }
}
