//! Authoritative unified Catalog entity identity constructors.
//!
//! This module is the single source of truth for constructing canonical
//! `trove:external_id` identities shared across live projection, historical
//! import, local-to-provider promotion, and recently-deleted suppression:
//!
//! 1. **Platform member** (`MemberIdentity::Platform`): canonical
//!    `(provider, account_scope, work_external_id, media_external_id)`.
//! 2. **Single-file target** (`MemberIdentity::SingleFileTarget`): canonical
//!    target-keyed single-file import `(provider, account_scope, target)`.
//! 3. **Local unattributed member** (`MemberIdentity::Local`): durable
//!    `local-member:<uuid>` identity independent of filename, path, or inode,
//!    with optional promotion evidence that never participates in the key.
//!
//! Command and operation deduplication digests belong strictly to the command
//! layer (`Library::apply`) and must never be used as entity keys.

use super::{ExternalId, facts, nonempty, normalize};
use serde::{Deserialize, Serialize};
use weft_core::{ConnectError, items::MAX_ITEM_TITLE_BYTES};

/// Canonical `ExternalId.namespace` shared by all three logical member classes.
pub const MEMBER_NAMESPACE: &str = "trove:publication-member";
/// Canonical `ExternalId.namespace` for write-ownership isolated `trove:file` claims.
pub const FILE_NAMESPACE: &str = "trove:member-file";
/// Canonical `ExternalId.namespace` for `trove:source_location` path coordinates.
pub const SOURCE_LOCATION_NAMESPACE: &str = "trove:source-location";

pub const PLATFORM_MEMBER_PREFIX: &str = "platform:";
pub const SINGLE_FILE_MEMBER_PREFIX: &str = "single-file:";
pub const LOCAL_MEMBER_PREFIX: &str = "local-member:";
pub const LOCAL_WORK_PREFIX: &str = "local-work:";
pub const FILE_CLAIM_PREFIX: &str = "file:";
pub const SOURCE_LOCATION_PREFIX: &str = "loc:";

pub const LOCAL_PROVIDER_SLUG: &str = "local";
pub const LOCAL_PUBLICATION_PROVIDER: &str = "trove.local";
pub const LOCAL_IMPORT_PLUGIN_ID: &str = "weft.local-import";

pub const BROWSER_PROVIDER_SLUG: &str = "browser";
pub const BROWSER_PUBLICATION_PROVIDER: &str = "trove.browser";

const MAX_ACCOUNT_SCOPE_BYTES: usize = 256;
const MAX_SOURCE_REL_PATH_BYTES: usize = 4096;
const MAX_SOURCE_REL_PATH_DEPTH: usize = 256;
const MAX_SOURCE_ROOT_ID_BYTES: usize = 256;
const MAX_VARIANT_KEY_BYTES: usize = 128;

/// Declares whether a provider's entities and source locations are globally
/// shared across accounts or strictly isolated per account.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderScopeMode {
    /// Public/shared platform identities are identical regardless of fetching account.
    #[default]
    Shared,
    /// Account-private storage isolates Work, Artifact, File, and SourceLocation per account.
    AccountScoped,
}

/// Account isolation boundary threaded through Member, File, and SourceLocation keys.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "account", rename_all = "snake_case")]
pub enum AccountScope {
    #[default]
    Shared,
    Account(String),
}

impl AccountScope {
    pub const fn shared() -> Self {
        Self::Shared
    }

    pub fn account(scope: impl Into<String>) -> Result<Self, ConnectError> {
        let raw = scope.into();
        validate_account_scope(&raw)?;
        Ok(Self::Account(raw))
    }

    pub fn from_optional(scope: Option<&str>) -> Result<Self, ConnectError> {
        match scope {
            None => Ok(Self::Shared),
            Some(value) => Self::account(value),
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Shared => None,
            Self::Account(value) => Some(value.as_str()),
        }
    }

    pub fn validate(&self) -> Result<(), ConnectError> {
        if let Self::Account(value) = self {
            validate_account_scope(value)?;
        }
        Ok(())
    }

    pub fn validate_for_mode(&self, mode: ProviderScopeMode) -> Result<(), ConnectError> {
        self.validate()?;
        match (mode, self) {
            (ProviderScopeMode::AccountScoped, Self::Shared) => {
                Err(ConnectError::invalid_argument(
                    "account-scoped provider requires an explicit account_scope",
                ))
            }
            (ProviderScopeMode::Shared, Self::Account(_)) => Err(ConnectError::invalid_argument(
                "shared provider must not specify an account_scope",
            )),
            _ => Ok(()),
        }
    }

    /// Tagged canonical segment that cannot collide between `Shared` (`"shared"`)
    /// and an account literally named `"shared"` (`"acct:shared"`).
    pub fn canonical_key_segment(&self) -> Result<String, ConnectError> {
        self.validate()?;
        Ok(match self {
            Self::Shared => "shared".into(),
            Self::Account(value) => format!("acct:{value}"),
        })
    }
}

fn validate_account_scope(raw: &str) -> Result<(), ConnectError> {
    nonempty(raw, MAX_ACCOUNT_SCOPE_BYTES, "account scope")?;
    if raw != raw.trim()
        || raw.contains([':', '/', '\\', '\0'])
        || raw.chars().any(char::is_control)
    {
        return Err(ConnectError::invalid_argument("invalid account scope"));
    }
    Ok(())
}

/// Returns `true` when `provider` denotes the local unattributed import family.
pub fn is_local_provider(provider: &str) -> bool {
    matches!(
        provider,
        LOCAL_PROVIDER_SLUG | LOCAL_PUBLICATION_PROVIDER | LOCAL_IMPORT_PLUGIN_ID
    )
}

/// Returns `true` when `provider` denotes the built-in generic browser capture family.
pub fn is_browser_provider(provider: &str) -> bool {
    matches!(
        provider,
        BROWSER_PROVIDER_SLUG | BROWSER_PUBLICATION_PROVIDER
    )
}

/// Normalize a provider slug or plugin ID to its canonical `trove:source_provider`
/// slug so `"alpha"` and `"trove.alpha"` (and `"weft.local-import"` / `"trove.local"`
/// / `"local"`) never drift.
///
/// Non-`trove.` reversed-DNS plugin IDs (e.g. `"fixture.provider"`) are preserved.
pub fn canonical_provider_slug(provider: &str) -> Result<String, ConnectError> {
    nonempty(provider, 1024, "provider")?;
    if provider != provider.trim()
        || provider.contains([':', '/', '\\', '\0'])
        || provider.chars().any(char::is_control)
    {
        return Err(ConnectError::invalid_argument("invalid provider"));
    }
    if is_local_provider(provider) {
        return Ok(LOCAL_PROVIDER_SLUG.into());
    }
    if let Some(rest) = provider.strip_prefix("trove.") {
        if rest.is_empty() || rest.starts_with("trove.") || rest.contains('.') {
            return Err(ConnectError::invalid_argument("invalid trove provider id"));
        }
        return Ok(rest.to_owned());
    }
    Ok(provider.to_owned())
}

/// Normalize a provider slug or plugin ID to its canonical `trove:publication_provider`.
///
/// Bare slugs (`"alpha"`) become `"trove.alpha"`, `"local"` becomes `"trove.local"`,
/// and explicit dotted plugin IDs (`"trove.alpha"`, `"weft.local-import"`,
/// `"fixture.provider"`) are preserved cleanly.
pub fn canonical_publication_provider(provider: &str) -> Result<String, ConnectError> {
    nonempty(provider, 1024, "provider")?;
    if provider != provider.trim()
        || provider.contains([':', '/', '\\', '\0'])
        || provider.chars().any(char::is_control)
    {
        return Err(ConnectError::invalid_argument("invalid provider"));
    }
    if provider == LOCAL_IMPORT_PLUGIN_ID {
        return Ok(LOCAL_IMPORT_PLUGIN_ID.into());
    }
    if provider == LOCAL_PROVIDER_SLUG || provider == LOCAL_PUBLICATION_PROVIDER {
        return Ok(LOCAL_PUBLICATION_PROVIDER.into());
    }
    if let Some(rest) = provider.strip_prefix("trove.") {
        if rest.is_empty() || rest.starts_with("trove.") || rest.contains('.') {
            return Err(ConnectError::invalid_argument("invalid trove provider id"));
        }
        return Ok(provider.to_owned());
    }
    if provider.contains('.') {
        return Ok(provider.to_owned());
    }
    Ok(format!("trove.{provider}"))
}

/// Returns `true` when two provider identifiers normalize to the same canonical slug.
pub fn providers_equivalent(lhs: &str, rhs: &str) -> bool {
    matches!(
        (canonical_provider_slug(lhs), canonical_provider_slug(rhs)),
        (Ok(a), Ok(b)) if a == b
    )
}

/// Canonical entity `ExternalId.namespace` for Work / Author / Collection / Tag:
/// `"trove.<slug>"` for shared scope, `"trove.<slug>:<account>"` when account-scoped,
/// or `"<vendor.plugin>"` / `"<vendor.plugin>:<account>"` for non-`trove.` dotted plugins.
pub fn canonical_entity_namespace(
    provider: &str,
    scope: &AccountScope,
) -> Result<String, ConnectError> {
    scope.validate()?;
    let base = if is_local_provider(provider) {
        LOCAL_PUBLICATION_PROVIDER.to_owned()
    } else {
        canonical_publication_provider(provider)?
    };
    Ok(match scope {
        AccountScope::Shared => base,
        AccountScope::Account(account) => format!("{base}:{account}"),
    })
}

fn is_scoped_platform_namespace(namespace: &str) -> bool {
    namespace.starts_with("trove.")
        || namespace.starts_with("trove:")
        || namespace.starts_with("weft.")
}

/// Extract an optional `:account_scope` suffix when `namespace` belongs to `provider`,
/// and canonicalize the base namespace so `"alpha"` and `"trove.alpha"` align identically.
pub fn resolve_namespace_account_scope(
    provider: &str,
    namespace: &str,
) -> Result<(String, AccountScope), ConnectError> {
    nonempty(namespace, 1024, "external ID namespace")?;
    let slug = canonical_provider_slug(provider)?;
    let canonical_base = canonical_entity_namespace(provider, &AccountScope::Shared)?;

    let matched = [canonical_base.as_str(), slug.as_str(), provider]
        .into_iter()
        .find_map(|candidate_prefix| {
            if namespace == candidate_prefix {
                Some(None)
            } else {
                namespace
                    .strip_prefix(candidate_prefix)
                    .and_then(|rest| rest.strip_prefix(':'))
                    .map(Some)
            }
        });
    if let Some(acct_opt) = matched {
        return match acct_opt {
            None => Ok((canonical_base, AccountScope::Shared)),
            Some(acct) => {
                let scope = AccountScope::account(acct)?;
                Ok((canonical_entity_namespace(provider, &scope)?, scope))
            }
        };
    }

    // Preserve unrelated non-trove namespaces as-is without guessing a scope suffix.
    Ok((namespace.to_owned(), AccountScope::Shared))
}

/// Validate that an entity namespace in public metadata is authorized for
/// `(effective_provider, account_scope)`:
/// - Rejects reserved `trove:*` catalog namespaces.
/// - Rejects cross-provider scoped namespaces (`trove.*` / `weft.*` belonging to another provider).
/// - When `effective_provider` itself is a scoped platform provider (`trove.*` / `weft.*`),
///   requires every entity namespace to match that provider (canonical slug or full plugin ID).
/// - Rejects conflicting account scopes between the namespace suffix and `account_scope`.
pub fn validate_authorized_namespace(
    effective_provider: &str,
    account_scope: &AccountScope,
    namespace: &str,
) -> Result<(), ConnectError> {
    nonempty(namespace, 1024, "external ID namespace")?;
    account_scope.validate()?;
    if namespace.starts_with("trove:") {
        return Err(ConnectError::invalid_argument(
            "reserved catalog namespace is not allowed in public metadata",
        ));
    }
    let slug = canonical_provider_slug(effective_provider)?;
    let canonical_base = canonical_entity_namespace(effective_provider, &AccountScope::Shared)?;

    let matched: Option<Option<&str>> =
        [canonical_base.as_str(), slug.as_str(), effective_provider]
            .into_iter()
            .find_map(|candidate| {
                if namespace == candidate {
                    Some(None)
                } else {
                    namespace
                        .strip_prefix(candidate)
                        .and_then(|rest| rest.strip_prefix(':'))
                        .map(Some)
                }
            });
    if is_scoped_platform_namespace(namespace) && matched.is_none() {
        return Err(ConnectError::invalid_argument(
            "publication namespace does not belong to executing provider",
        ));
    }
    if is_scoped_platform_namespace(effective_provider) && matched.is_none() {
        return Err(ConnectError::invalid_argument(
            "entity namespace is not authorized for scoped provider",
        ));
    }
    if let Some(Some(ns_acct)) = matched {
        validate_account_scope(ns_acct)?;
        if let AccountScope::Account(expected) = account_scope
            && expected != ns_acct
        {
            return Err(ConnectError::invalid_argument(
                "entity namespace account_scope conflicts with publication account_scope",
            ));
        }
    }
    Ok(())
}

/// Canonicalize an entity `ExternalId` (Work, Author, Collection, Tag) under
/// `(provider, account_scope)`.
///
/// - Normalizes provider-owned bare slugs (`"alpha"`) and dotted IDs
///   (`"trove.alpha"`) to the same canonical namespace (`"trove.alpha"`), and
///   local providers (`"local"`, `"weft.local-import"`, `"trove.local"`) to
///   `"trove.local"`.
/// - When `account_scope` is `AccountScope::Account(acct)` (or when `raw.namespace`
///   already carries `:acct`), incorporates the canonical account scope into the
///   returned namespace so account-private Works and Authors never collide across
///   accounts or with shared entities.
/// - Strictly idempotent: calling this on an already-scoped `ExternalId` under
///   the same `(provider, account_scope)` yields the exact same `ExternalId`.
pub fn scoped_entity_external_id(
    provider: &str,
    account_scope: &AccountScope,
    raw: &ExternalId,
) -> Result<ExternalId, ConnectError> {
    raw.key()?;
    validate_authorized_namespace(provider, account_scope, &raw.namespace)?;
    let slug = canonical_provider_slug(provider)?;
    let canonical_base = canonical_entity_namespace(provider, &AccountScope::Shared)?;

    let matched: Option<Option<&str>> = [canonical_base.as_str(), slug.as_str(), provider]
        .into_iter()
        .find_map(|candidate| {
            if raw.namespace == candidate {
                Some(None)
            } else {
                raw.namespace
                    .strip_prefix(candidate)
                    .and_then(|rest| rest.strip_prefix(':'))
                    .map(Some)
            }
        });

    if let Some(ns_acct_opt) = matched {
        let effective_scope = match (account_scope, ns_acct_opt) {
            (AccountScope::Account(acct), Some(ns_acct)) => {
                if acct != ns_acct {
                    return Err(ConnectError::invalid_argument(
                        "entity namespace account_scope conflicts with publication account_scope",
                    ));
                }
                AccountScope::Account(acct.clone())
            }
            (AccountScope::Account(acct), None) => AccountScope::Account(acct.clone()),
            (AccountScope::Shared, Some(ns_acct)) => AccountScope::account(ns_acct)?,
            (AccountScope::Shared, None) => AccountScope::Shared,
        };
        let use_canonical_trove_prefix = provider.starts_with("trove.")
            || is_local_provider(provider)
            || raw.namespace.starts_with("trove.");
        let namespace = if use_canonical_trove_prefix {
            canonical_entity_namespace(provider, &effective_scope)?
        } else {
            match &effective_scope {
                AccountScope::Shared => provider.to_owned(),
                AccountScope::Account(acct) => format!("{provider}:{acct}"),
            }
        };
        return Ok(ExternalId {
            namespace,
            value: raw.value.clone(),
        });
    }

    // Non-provider custom namespace (only reachable for non-scoped providers).
    match account_scope {
        AccountScope::Shared => Ok(raw.clone()),
        AccountScope::Account(acct) => {
            if let Some((_, existing_acct)) = raw.namespace.rsplit_once(":acct:") {
                if existing_acct != acct {
                    return Err(ConnectError::invalid_argument(
                        "entity namespace account_scope conflicts with publication account_scope",
                    ));
                }
                return Ok(raw.clone());
            }
            Ok(ExternalId {
                namespace: format!("{}:acct:{acct}", raw.namespace),
                value: raw.value.clone(),
            })
        }
    }
}

/// Canonicalize a Work `ExternalId` under `(provider, account_scope)`.
pub fn scoped_work_external_id(
    provider: &str,
    account_scope: &AccountScope,
    work_external_id: &ExternalId,
) -> Result<ExternalId, ConnectError> {
    scoped_entity_external_id(provider, account_scope, work_external_id)
}

/// Canonicalize an Author `ExternalId` under `(provider, account_scope)`.
pub fn scoped_author_external_id(
    provider: &str,
    account_scope: &AccountScope,
    author_external_id: &ExternalId,
) -> Result<ExternalId, ConnectError> {
    scoped_entity_external_id(provider, account_scope, author_external_id)
}

/// Class 1: Canonical platform member identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlatformMemberIdentity {
    pub provider: String,
    #[serde(default)]
    pub account_scope: AccountScope,
    pub work_external_id: ExternalId,
    pub media_external_id: ExternalId,
}

/// Class 2: Single-file target identity for non-structured file-only targets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SingleFileTargetIdentity {
    pub provider: String,
    #[serde(default)]
    pub account_scope: AccountScope,
    pub target: String,
}

/// Durable non-secret provenance hints recorded alongside a local unattributed
/// member to aid later `local -> provider` promotion. None of these fields enter
/// the member's `ExternalId`, so renaming or moving a file never changes identity.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalPromotionEvidence {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_client: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
}

impl LocalPromotionEvidence {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if let Some(url) = &self.source_url {
            facts::validate_public_url(url, "local promotion source url")?;
        }
        if let Some(host) = &self.origin_host {
            nonempty(host, 255, "local promotion origin host")?;
            facts::validate_public_text(host, "local promotion origin host")?;
        }
        if let Some(client) = &self.download_client {
            nonempty(client, 128, "local promotion download client")?;
            facts::validate_public_text(client, "local promotion download client")?;
        }
        if let Some(name) = &self.original_name {
            nonempty(name, MAX_ITEM_TITLE_BYTES, "local promotion original name")?;
            facts::validate_public_text(name, "local promotion original name")?;
        }
        if let Some(hash) = &self.content_hash {
            nonempty(hash, 128, "local promotion content hash")?;
            if !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(ConnectError::invalid_argument(
                    "invalid local promotion content hash",
                ));
            }
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.source_url.is_none()
            && self.origin_host.is_none()
            && self.download_client.is_none()
            && self.original_name.is_none()
            && self.content_hash.is_none()
    }
}

/// Class 3: Local unattributed member with a stable durable UUID (`local-member:<uuid>`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalMemberIdentity {
    pub member_uuid: String,
    #[serde(default)]
    pub promotion_evidence: LocalPromotionEvidence,
}

impl LocalMemberIdentity {
    /// Mint a fresh durable UUIDv7 local member identity.
    pub fn new_v7(promotion_evidence: LocalPromotionEvidence) -> Result<Self, ConnectError> {
        promotion_evidence.validate()?;
        Ok(Self {
            member_uuid: uuid::Uuid::now_v7().to_string(),
            promotion_evidence,
        })
    }

    /// Construct from an already-persisted canonical hyphenated lowercase UUID.
    pub fn from_uuid(
        member_uuid: impl Into<String>,
        promotion_evidence: LocalPromotionEvidence,
    ) -> Result<Self, ConnectError> {
        let member_uuid = member_uuid.into();
        validate_canonical_uuid(&member_uuid, "local member uuid")?;
        promotion_evidence.validate()?;
        Ok(Self {
            member_uuid,
            promotion_evidence,
        })
    }

    /// Default stable Work `ExternalId` for a standalone local unattributed member.
    pub fn work_external_id(&self) -> Result<ExternalId, ConnectError> {
        validate_canonical_uuid(&self.member_uuid, "local member uuid")?;
        Ok(ExternalId {
            namespace: LOCAL_PUBLICATION_PROVIDER.into(),
            value: format!("{LOCAL_WORK_PREFIX}{}", self.member_uuid),
        })
    }

    /// Canonical `ExternalId` (`["trove:publication-member", "local-member:<uuid>"]`).
    pub fn external_id(&self) -> Result<ExternalId, ConnectError> {
        self.promotion_evidence.validate()?;
        local_member_external_id(&self.member_uuid)
    }
}

/// Construct the canonical `ExternalId` (`["trove:publication-member", "local-member:<uuid>"]`)
/// directly from a persisted hyphenated lowercase local member UUID.
pub fn local_member_external_id(member_uuid: &str) -> Result<ExternalId, ConnectError> {
    validate_canonical_uuid(member_uuid, "local member uuid")?;
    Ok(ExternalId {
        namespace: MEMBER_NAMESPACE.into(),
        value: format!("{LOCAL_MEMBER_PREFIX}{member_uuid}"),
    })
}

/// Exhaustive union of all three logical Catalog member identity classes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "class", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemberIdentity {
    Platform(PlatformMemberIdentity),
    SingleFileTarget(SingleFileTargetIdentity),
    Local(LocalMemberIdentity),
}

/// Parsed identity class tag extracted from a stored member `ExternalId`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberIdentityClass {
    Platform,
    SingleFileTarget,
    Local { member_uuid: String },
}

impl MemberIdentity {
    pub fn platform(
        provider: impl Into<String>,
        account_scope: AccountScope,
        work_external_id: ExternalId,
        media_external_id: ExternalId,
    ) -> Self {
        Self::Platform(PlatformMemberIdentity {
            provider: provider.into(),
            account_scope,
            work_external_id,
            media_external_id,
        })
    }

    pub fn single_file_target(
        provider: impl Into<String>,
        account_scope: AccountScope,
        target: impl Into<String>,
    ) -> Self {
        Self::SingleFileTarget(SingleFileTargetIdentity {
            provider: provider.into(),
            account_scope,
            target: target.into(),
        })
    }

    pub fn local(local: LocalMemberIdentity) -> Self {
        Self::Local(local)
    }

    /// Resolve the effective `AccountScope` (validating consistency between any
    /// explicit `account_scope` and `:account` suffixes inside entity namespaces).
    pub fn effective_account_scope(&self) -> Result<AccountScope, ConnectError> {
        match self {
            Self::Platform(platform) => {
                let (_, scope, _, _) = normalize_platform_member(platform)?;
                Ok(scope)
            }
            Self::SingleFileTarget(target) => {
                target.account_scope.validate()?;
                Ok(target.account_scope.clone())
            }
            Self::Local(local) => {
                validate_canonical_uuid(&local.member_uuid, "local member uuid")?;
                local.promotion_evidence.validate()?;
                Ok(AccountScope::Shared)
            }
        }
    }

    /// Construct the single authoritative `ExternalId` for this logical member.
    pub fn external_id(&self) -> Result<ExternalId, ConnectError> {
        match self {
            Self::Platform(platform) => {
                let (slug, scope, work_ns, media_ns) = normalize_platform_member(platform)?;
                let payload = serde_json::to_vec(&(
                    "trove:member:platform:v1",
                    &slug,
                    scope.as_str(),
                    &work_ns,
                    &platform.work_external_id.value,
                    &media_ns,
                    &platform.media_external_id.value,
                ))
                .map_err(|_| ConnectError::internal("invalid platform member identity"))?;
                Ok(ExternalId {
                    namespace: MEMBER_NAMESPACE.into(),
                    value: format!(
                        "{PLATFORM_MEMBER_PREFIX}{}",
                        blake3::hash(&payload).to_hex()
                    ),
                })
            }
            Self::SingleFileTarget(single) => {
                let slug = canonical_provider_slug(&single.provider)?;
                single.account_scope.validate()?;
                nonempty(&single.target, 8192, "single-file target")?;
                let payload = serde_json::to_vec(&(
                    "trove:member:single-file:v1",
                    &slug,
                    single.account_scope.as_str(),
                    &single.target,
                ))
                .map_err(|_| ConnectError::internal("invalid single-file member identity"))?;
                Ok(ExternalId {
                    namespace: MEMBER_NAMESPACE.into(),
                    value: format!(
                        "{SINGLE_FILE_MEMBER_PREFIX}{}",
                        blake3::hash(&payload).to_hex()
                    ),
                })
            }
            Self::Local(local) => local.external_id(),
        }
    }

    /// Canonical serialized scalar stored under `trove:external_id`.
    pub fn key(&self) -> Result<String, ConnectError> {
        self.external_id()?.key()
    }
}

fn normalize_platform_member(
    platform: &PlatformMemberIdentity,
) -> Result<(String, AccountScope, String, String), ConnectError> {
    let slug = canonical_provider_slug(&platform.provider)?;
    if slug == LOCAL_PROVIDER_SLUG {
        return Err(ConnectError::invalid_argument(
            "local unattributed members must use MemberIdentity::Local",
        ));
    }
    platform.account_scope.validate()?;
    platform.work_external_id.key()?;
    platform.media_external_id.key()?;

    let (work_ns_resolved, work_scope) =
        resolve_namespace_account_scope(&platform.provider, &platform.work_external_id.namespace)?;
    let (media_ns_resolved, media_scope) =
        resolve_namespace_account_scope(&platform.provider, &platform.media_external_id.namespace)?;

    let effective_scope = merge_account_scopes(&platform.account_scope, &work_scope, &media_scope)?;
    let canonical_base = canonical_entity_namespace(&platform.provider, &AccountScope::Shared)?;
    let canonical_scoped = canonical_entity_namespace(&platform.provider, &effective_scope)?;

    let apply_scope = |resolved_ns: String| -> String {
        if resolved_ns == canonical_base {
            canonical_scoped.clone()
        } else {
            resolved_ns
        }
    };

    Ok((
        slug,
        effective_scope,
        apply_scope(work_ns_resolved),
        apply_scope(media_ns_resolved),
    ))
}

fn merge_account_scopes(
    explicit: &AccountScope,
    work: &AccountScope,
    media: &AccountScope,
) -> Result<AccountScope, ConnectError> {
    let mut chosen: Option<&str> = None;
    for scope in [explicit, work, media] {
        if let AccountScope::Account(value) = scope {
            if let Some(prev) = chosen
                && prev != value
            {
                return Err(ConnectError::invalid_argument(
                    "conflicting account scopes across publication identity fields",
                ));
            }
            chosen = Some(value.as_str());
        }
    }
    Ok(match chosen {
        Some(value) => AccountScope::Account(value.to_owned()),
        None => AccountScope::Shared,
    })
}

/// Parse which of the three authoritative member classes a member `ExternalId` encodes.
pub fn parse_member_identity_class(external_id: &ExternalId) -> Option<MemberIdentityClass> {
    if external_id.namespace != MEMBER_NAMESPACE {
        return None;
    }
    if let Some(hex) = external_id.value.strip_prefix(PLATFORM_MEMBER_PREFIX) {
        return is_blake3_hex(hex).then_some(MemberIdentityClass::Platform);
    }
    if let Some(hex) = external_id.value.strip_prefix(SINGLE_FILE_MEMBER_PREFIX) {
        return is_blake3_hex(hex).then_some(MemberIdentityClass::SingleFileTarget);
    }
    if let Some(uuid) = external_id.value.strip_prefix(LOCAL_MEMBER_PREFIX) {
        return validate_canonical_uuid(uuid, "local member uuid")
            .ok()
            .map(|()| MemberIdentityClass::Local {
                member_uuid: uuid.to_owned(),
            });
    }
    None
}

/// Parse which member identity class a serialized `trove:external_id` scalar encodes.
pub fn parse_member_key_class(external_id_key: &str) -> Option<MemberIdentityClass> {
    let (namespace, value): (String, String) = serde_json::from_str(external_id_key).ok()?;
    parse_member_identity_class(&ExternalId { namespace, value })
}

pub fn is_member_external_id(external_id: &ExternalId) -> bool {
    parse_member_identity_class(external_id).is_some()
}

pub fn is_member_external_id_key(external_id_key: &str) -> bool {
    parse_member_key_class(external_id_key).is_some()
}

/// Canonical File claim identity: complete member identity + `variant_key`.
///
/// Automatically inherits provider normalization and `account_scope` from
/// `member_external_id`, preventing cross-account or cross-source File hijacking.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileIdentity {
    pub member_external_id: ExternalId,
    pub variant_key: String,
}

impl FileIdentity {
    pub fn new(
        member_external_id: ExternalId,
        variant_key: impl Into<String>,
    ) -> Result<Self, ConnectError> {
        let variant_key = variant_key.into();
        if !is_member_external_id(&member_external_id) {
            return Err(ConnectError::invalid_argument(
                "file identity requires a canonical member external_id",
            ));
        }
        nonempty(&variant_key, MAX_VARIANT_KEY_BYTES, "variant key")?;
        if variant_key != variant_key.trim() || variant_key.chars().any(char::is_control) {
            return Err(ConnectError::invalid_argument("invalid variant key"));
        }
        Ok(Self {
            member_external_id,
            variant_key,
        })
    }

    pub fn external_id(&self) -> Result<ExternalId, ConnectError> {
        file_external_id(&self.member_external_id, &self.variant_key)
    }

    pub fn key(&self) -> Result<String, ConnectError> {
        self.external_id()?.key()
    }
}

/// Construct the canonical `trove:file` claim `ExternalId` from a complete
/// member `ExternalId` and `variant_key`.
pub fn file_external_id(
    member_external_id: &ExternalId,
    variant_key: &str,
) -> Result<ExternalId, ConnectError> {
    if !is_member_external_id(member_external_id) {
        return Err(ConnectError::invalid_argument(
            "file identity requires a canonical member external_id",
        ));
    }
    nonempty(variant_key, MAX_VARIANT_KEY_BYTES, "variant key")?;
    if variant_key != variant_key.trim() || variant_key.chars().any(char::is_control) {
        return Err(ConnectError::invalid_argument("invalid variant key"));
    }
    let payload = serde_json::to_vec(&("trove:member-file:v1", member_external_id, variant_key))
        .map_err(|_| ConnectError::internal("invalid file claim identity"))?;
    Ok(ExternalId {
        namespace: FILE_NAMESPACE.into(),
        value: format!("{FILE_CLAIM_PREFIX}{}", blake3::hash(&payload).to_hex()),
    })
}

/// Normalized relative path coordinate inside a source root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedSourcePath {
    pub rel_path: String,
    pub parent_dir: String,
    pub leaf: String,
    pub dir_components: Vec<String>,
}

/// Validate a logical source root ID (never an absolute host path or traversal).
pub fn validate_source_root_id(raw: &str) -> Result<&str, ConnectError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.contains(['\\', '\0'])
        || trimmed.split('/').any(|part| matches!(part, "." | ".."))
        || (trimmed.len() >= 2
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
            && trimmed.as_bytes()[1] == b':')
        || trimmed.chars().any(char::is_control)
    {
        return Err(ConnectError::invalid_argument("invalid source root id"));
    }
    nonempty(trimmed, MAX_SOURCE_ROOT_ID_BYTES, "source root id")?;
    Ok(trimmed)
}

/// Validate a local-import relative path, rejecting absolute host paths (`/…`, `C:…`).
pub fn normalize_local_source_rel_path(raw: &str) -> Result<NormalizedSourcePath, ConnectError> {
    if raw.starts_with('/')
        || (raw.len() >= 2 && raw.as_bytes()[0].is_ascii_alphabetic() && raw.as_bytes()[1] == b':')
    {
        return Err(ConnectError::invalid_argument(
            "source relative path must not be an absolute host path",
        ));
    }
    normalize_source_rel_path(raw)
}

/// Normalize a virtual source relative path (e.g. cloud drive or local relative path),
/// stripping redundant slashes while rejecting traversal segments, NUL, and backslashes.
pub fn normalize_source_rel_path(raw: &str) -> Result<NormalizedSourcePath, ConnectError> {
    if raw.contains('\0') || raw.contains('\\') || raw.chars().any(char::is_control) {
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
    let parent_dir = normalize::source_parent_dir(&rel_path);
    let dir_components = normalize::source_directory_components(&rel_path);
    let leaf = (*segments.last().unwrap_or(&"")).to_owned();
    Ok(NormalizedSourcePath {
        rel_path,
        parent_dir,
        leaf,
        dir_components,
    })
}

/// Canonical `trove:source_location` identity keyed strictly by
/// `(account_scope, root_id, blake3(canonical_rel_path))`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceLocationIdentity {
    #[serde(default)]
    pub account_scope: AccountScope,
    pub root_id: String,
    pub canonical_rel_path: String,
}

impl SourceLocationIdentity {
    pub fn new(
        account_scope: AccountScope,
        root_id: impl Into<String>,
        rel_path: &str,
    ) -> Result<Self, ConnectError> {
        account_scope.validate()?;
        let root_id = root_id.into();
        let validated_root = validate_source_root_id(&root_id)?.to_owned();
        let normalized = normalize_source_rel_path(rel_path)?;
        Ok(Self {
            account_scope,
            root_id: validated_root,
            canonical_rel_path: normalized.rel_path,
        })
    }

    pub fn external_id(&self) -> Result<ExternalId, ConnectError> {
        source_location_external_id(&self.account_scope, &self.root_id, &self.canonical_rel_path)
    }

    pub fn key(&self) -> Result<String, ConnectError> {
        self.external_id()?.key()
    }
}

/// Construct the canonical `trove:source_location` `ExternalId` for
/// `(account_scope, root_id, blake3(canonical_rel_path))`.
pub fn source_location_external_id(
    account_scope: &AccountScope,
    root_id: &str,
    canonical_rel_path: &str,
) -> Result<ExternalId, ConnectError> {
    let scope_segment = account_scope.canonical_key_segment()?;
    let validated_root = validate_source_root_id(root_id)?;
    let normalized = normalize_source_rel_path(canonical_rel_path)?;
    let path_hash = blake3::hash(normalized.rel_path.as_bytes()).to_hex();
    Ok(ExternalId {
        namespace: SOURCE_LOCATION_NAMESPACE.into(),
        value: format!("{SOURCE_LOCATION_PREFIX}{scope_segment}:{validated_root}:{path_hash}"),
    })
}

/// Parse `(account_scope, root_id)` from a canonical `trove:source_location`
/// `trove:external_id` scalar string.
pub fn parse_source_location_scope_and_root(
    external_id_key: &str,
) -> Option<(AccountScope, String)> {
    let (namespace, value): (String, String) = serde_json::from_str(external_id_key).ok()?;
    if namespace != SOURCE_LOCATION_NAMESPACE {
        return None;
    }
    let body = value.strip_prefix(SOURCE_LOCATION_PREFIX)?;
    let (prefix_and_root, hash) = body.rsplit_once(':')?;
    if !is_blake3_hex(hash) {
        return None;
    }
    if let Some(root) = prefix_and_root.strip_prefix("shared:") {
        let root = validate_source_root_id(root).ok()?;
        return Some((AccountScope::Shared, root.to_owned()));
    }
    if let Some(rest) = prefix_and_root.strip_prefix("acct:") {
        let (acct, root) = rest.split_once(':')?;
        let scope = AccountScope::account(acct).ok()?;
        let root = validate_source_root_id(root).ok()?;
        return Some((scope, root.to_owned()));
    }
    None
}

fn validate_canonical_uuid(value: &str, field: &str) -> Result<(), ConnectError> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value) {
        Ok(())
    } else {
        Err(ConnectError::invalid_argument(format!(
            "{field} requires a canonical UUID"
        )))
    }
}

fn is_blake3_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_normalization_eliminates_trove_prefix_drift() {
        assert_eq!(canonical_provider_slug("alpha").unwrap(), "alpha");
        assert_eq!(canonical_provider_slug("trove.alpha").unwrap(), "alpha");
        assert_eq!(canonical_provider_slug("local").unwrap(), "local");
        assert_eq!(canonical_provider_slug("trove.local").unwrap(), "local");
        assert_eq!(
            canonical_provider_slug("weft.local-import").unwrap(),
            "local"
        );
        assert_eq!(
            canonical_provider_slug("fixture.provider").unwrap(),
            "fixture.provider"
        );
        assert!(canonical_provider_slug("trove.trove.alpha").is_err());
        assert!(canonical_provider_slug("trove.").is_err());
        assert!(canonical_provider_slug("alpha:acct").is_err());

        assert_eq!(
            canonical_publication_provider("alpha").unwrap(),
            "trove.alpha"
        );
        assert_eq!(
            canonical_publication_provider("trove.alpha").unwrap(),
            "trove.alpha"
        );
        assert_eq!(
            canonical_publication_provider("local").unwrap(),
            "trove.local"
        );
        assert_eq!(
            canonical_publication_provider("weft.local-import").unwrap(),
            "weft.local-import"
        );
        assert_eq!(
            canonical_publication_provider("fixture.provider").unwrap(),
            "fixture.provider"
        );
        assert!(providers_equivalent("alpha", "trove.alpha"));
        assert!(providers_equivalent("local", "weft.local-import"));
        assert!(!providers_equivalent("alpha", "beta"));
    }

    #[test]
    fn platform_member_is_identical_across_slug_and_plugin_id_and_isolated_across_accounts() {
        let work_slug = ExternalId {
            namespace: "alpha".into(),
            value: "post:123".into(),
        };
        let work_plugin = ExternalId {
            namespace: "trove.alpha".into(),
            value: "post:123".into(),
        };
        let media_slug = ExternalId {
            namespace: "alpha".into(),
            value: "post:123:video:main".into(),
        };
        let media_plugin = ExternalId {
            namespace: "trove.alpha".into(),
            value: "post:123:video:main".into(),
        };

        let from_import =
            MemberIdentity::platform("alpha", AccountScope::Shared, work_slug, media_slug)
                .external_id()
                .unwrap();
        let from_live = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::Shared,
            work_plugin.clone(),
            media_plugin.clone(),
        )
        .external_id()
        .unwrap();
        assert_eq!(from_import, from_live);
        assert_eq!(
            parse_member_identity_class(&from_live),
            Some(MemberIdentityClass::Platform)
        );

        let acct_a = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::account("acct-a").unwrap(),
            work_plugin.clone(),
            media_plugin.clone(),
        )
        .external_id()
        .unwrap();
        let acct_a_via_ns = MemberIdentity::platform(
            "alpha",
            AccountScope::Shared,
            ExternalId {
                namespace: "trove.alpha:acct-a".into(),
                value: "post:123".into(),
            },
            ExternalId {
                namespace: "trove.alpha:acct-a".into(),
                value: "post:123:video:main".into(),
            },
        )
        .external_id()
        .unwrap();
        assert_eq!(acct_a, acct_a_via_ns);

        let acct_b = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::account("acct-b").unwrap(),
            work_plugin.clone(),
            media_plugin.clone(),
        )
        .external_id()
        .unwrap();
        assert_ne!(from_live, acct_a);
        assert_ne!(acct_a, acct_b);

        // Conflicting explicit vs namespace account scopes must fail closed.
        let conflict = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::account("acct-a").unwrap(),
            ExternalId {
                namespace: "trove.alpha:acct-b".into(),
                value: "post:123".into(),
            },
            media_plugin,
        )
        .external_id();
        assert!(conflict.is_err());

        // Local providers cannot masquerade as Platform members.
        let bad_local = MemberIdentity::platform(
            "local",
            AccountScope::Shared,
            ExternalId {
                namespace: "trove.local".into(),
                value: "w".into(),
            },
            ExternalId {
                namespace: "trove.local".into(),
                value: "m".into(),
            },
        )
        .external_id();
        assert!(bad_local.is_err());
    }

    #[test]
    fn three_member_classes_and_file_location_keys_never_collide() {
        let platform = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::Shared,
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "w:1".into(),
            },
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "m:1".into(),
            },
        )
        .external_id()
        .unwrap();
        let single =
            MemberIdentity::single_file_target("trove.alpha", AccountScope::Shared, "target-1")
                .external_id()
                .unwrap();
        let local_a = LocalMemberIdentity::new_v7(LocalPromotionEvidence {
            original_name: Some("first.mp4".into()),
            ..Default::default()
        })
        .unwrap();
        let local_renamed = LocalMemberIdentity::from_uuid(
            local_a.member_uuid.clone(),
            LocalPromotionEvidence {
                original_name: Some("renamed.mp4".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let local_ext_a = MemberIdentity::local(local_a.clone())
            .external_id()
            .unwrap();
        let local_ext_renamed = MemberIdentity::local(local_renamed).external_id().unwrap();

        assert_eq!(local_ext_a, local_ext_renamed);
        assert_eq!(
            parse_member_identity_class(&single),
            Some(MemberIdentityClass::SingleFileTarget)
        );
        assert_eq!(
            parse_member_identity_class(&local_ext_a),
            Some(MemberIdentityClass::Local {
                member_uuid: local_a.member_uuid.clone(),
            })
        );
        assert_ne!(platform, single);
        assert_ne!(platform, local_ext_a);
        assert_ne!(single, local_ext_a);

        // File keys combine complete member identity + variant_key.
        let file_orig = file_external_id(&platform, "original").unwrap();
        let file_4k = file_external_id(&platform, "4k").unwrap();
        assert_ne!(file_orig, file_4k);
        let acct_platform = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::account("acct-1").unwrap(),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "w:1".into(),
            },
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "m:1".into(),
            },
        )
        .external_id()
        .unwrap();
        assert_ne!(
            file_orig,
            file_external_id(&acct_platform, "original").unwrap()
        );

        // SourceLocation keys isolate Shared vs Account("shared") vs Account("acct-1") and paths.
        let loc_shared =
            source_location_external_id(&AccountScope::Shared, "root-1", "dir/a.mp4").unwrap();
        let loc_acct_named_shared = source_location_external_id(
            &AccountScope::account("shared").unwrap(),
            "root-1",
            "dir/a.mp4",
        )
        .unwrap();
        let loc_other_path =
            source_location_external_id(&AccountScope::Shared, "root-1", "dir/b.mp4").unwrap();
        assert_ne!(loc_shared, loc_acct_named_shared);
        assert_ne!(loc_shared, loc_other_path);
        assert_eq!(
            parse_source_location_scope_and_root(&loc_shared.key().unwrap()),
            Some((AccountScope::Shared, "root-1".into()))
        );
        assert_eq!(
            parse_source_location_scope_and_root(&loc_acct_named_shared.key().unwrap()),
            Some((AccountScope::account("shared").unwrap(), "root-1".into()))
        );
    }

    #[test]
    fn scoped_entity_ids_isolate_accounts_and_are_idempotent() {
        let raw_work = ExternalId {
            namespace: "trove.cloud".into(),
            value: "work:1".into(),
        };
        let raw_slug_work = ExternalId {
            namespace: "cloud".into(),
            value: "work:1".into(),
        };
        let alice = AccountScope::account("alice").unwrap();
        let bob = AccountScope::account("bob").unwrap();

        let shared =
            scoped_work_external_id("trove.cloud", &AccountScope::Shared, &raw_work).unwrap();
        let shared_slug =
            scoped_work_external_id("trove.cloud", &AccountScope::Shared, &raw_slug_work).unwrap();
        assert_eq!(shared, shared_slug);
        assert_eq!(shared.namespace, "trove.cloud");

        let alice_work = scoped_work_external_id("trove.cloud", &alice, &raw_work).unwrap();
        let alice_slug_work =
            scoped_work_external_id("trove.cloud", &alice, &raw_slug_work).unwrap();
        let bob_work = scoped_work_external_id("trove.cloud", &bob, &raw_work).unwrap();
        assert_eq!(alice_work, alice_slug_work);
        assert_eq!(alice_work.namespace, "trove.cloud:alice");
        assert_eq!(bob_work.namespace, "trove.cloud:bob");
        assert_ne!(shared, alice_work);
        assert_ne!(alice_work, bob_work);

        // Non-trove plugin IDs preserve their namespace under Shared while isolating accounts.
        let custom_raw = ExternalId {
            namespace: "management-fixture".into(),
            value: "creator/a".into(),
        };
        assert_eq!(
            scoped_author_external_id("management-fixture", &AccountScope::Shared, &custom_raw)
                .unwrap()
                .namespace,
            "management-fixture"
        );
        assert_eq!(
            scoped_author_external_id("management-fixture", &alice, &custom_raw)
                .unwrap()
                .namespace,
            "management-fixture:alice"
        );

        // Idempotent re-application and conflict detection.
        assert_eq!(
            scoped_work_external_id("trove.cloud", &alice, &alice_work).unwrap(),
            alice_work
        );
        assert_eq!(
            scoped_work_external_id("trove.cloud", &AccountScope::Shared, &alice_work).unwrap(),
            alice_work
        );
        assert!(scoped_work_external_id("trove.cloud", &bob, &alice_work).is_err());

        // Non-provider custom namespaces remain isolated across accounts too.
        let ext_author = ExternalId {
            namespace: "external.org".into(),
            value: "author:1".into(),
        };
        let alice_ext = scoped_author_external_id("fixture.provider", &alice, &ext_author).unwrap();
        let bob_ext = scoped_author_external_id("fixture.provider", &bob, &ext_author).unwrap();
        assert_ne!(alice_ext, ext_author);
        assert_ne!(alice_ext, bob_ext);
        assert_eq!(
            scoped_author_external_id("fixture.provider", &alice, &alice_ext).unwrap(),
            alice_ext
        );
        assert!(scoped_author_external_id("fixture.provider", &bob, &alice_ext).is_err());

        // Direct local UUID helper matches LocalMemberIdentity::external_id.
        let local = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
        assert_eq!(
            local_member_external_id(&local.member_uuid).unwrap(),
            local.external_id().unwrap()
        );
        assert!(local_member_external_id("not-a-uuid").is_err());
    }
}
