//! Atomic 3-branch `local -> provider` promotion guarded by the deletion-suppression fence,
//! two-phase frozen promotion intent admission, durable promotion receipts, and
//! retained-source safety checks.
use super::{
    ownership::{LogicalFileOwner, edge_variant_key},
    schema::{entry, promotion_receipt},
    *,
};
use sea_orm::{ActiveModelTrait, sea_query::OnConflict};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemFile, ItemMutation, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, ChangeSummaryBatchPacker, EXTERNAL_ID_PROPERTY,
        LOCATED_AT_RELATION, PUBLIC_IDENTITY_TYPE, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts, identity,
        projection::{
            LocalPromotionSource, PromotionOutcome, PromotionRequest, PromotionSourceClass,
            PromotionSourcePolicy, PublicationMetadata, WorkMetadataPatch,
        },
    },
    views::ProviderViewSpec,
};
use weft_storage::items::publication::{
    publication_edge, publication_edges_from, publication_edges_to, publication_item,
    publication_state,
};

pub(crate) const STATUS_PREPARED: &str = "prepared";
pub(crate) const STATUS_GRAPH_COMMITTED: &str = "graph_committed";
pub(crate) const STATUS_COMPLETED: &str = "completed";

/// Input for promoting a local `trove:artifact` member into a canonical provider
/// identity through the 3-branch atomic protocol.
#[derive(Clone, Copy)]
pub struct LocalPromotion<'a> {
    pub workspace_id: &'a str,
    pub source_artifact_id: &'a str,
    pub provider: &'a str,
    /// Raw JSON bytes of the canonical `PublicationMetadata` envelope. Parsed and
    /// canonically frozen inside the Phase-1 promotion intent so retries cannot
    /// mutate title, body, variant_key, source locations, or any other field.
    pub metadata_json: &'a [u8],
    pub view: Option<&'a ProviderViewSpec>,
    /// Optional explicit account scope (e.g. `"alice"` for account-private works).
    pub account_scope: Option<&'a str>,
}

/// Exact retired-source binding transferred to a canonical artifact during promotion.
/// Persisted on `trove_management_promotion_receipt` so reclamation can prove that
/// hidden/tombstoned retired local bindings on the promoted `trove:file` are authorized.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferredBinding {
    pub file_id: String,
    pub file_hash: String,
    pub file_size: u64,
    pub old_artifact_id: String,
    pub old_binding_id: String,
    pub old_work_id: Option<String>,
    pub old_source_member_key: Option<String>,
    /// Resulting canonical variant key bound on `target_artifact_id`.
    pub variant_key: String,
    /// Original variant key on the retired local artifact (when distinct from `variant_key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_variant_key: Option<String>,
    pub target_artifact_id: String,
    pub target_binding_id: Option<String>,
}

/// Frozen source representation binding captured before any graph mutation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenSourceBinding {
    old_binding_id: String,
    file_id: String,
    file_hash: String,
    file_size: u64,
    source_variant_key: String,
    target_variant_key: String,
}

/// Frozen source location edge captured before any graph mutation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenSourceLocation {
    old_edge_id: String,
    location_id: String,
}

/// Durable Phase-1 promotion intent persisted under primary key `(workspace, source_artifact_id)`
/// BEFORE any graph mutation (unhide or `Catalog::promote_local_member`).
///
/// Freezes the FULL canonical publication payload (metadata JSON, account scope, view),
/// target identity, prior source bindings/locations, and any pre-existing target artifact
/// snapshot so crash recovery executes strictly from frozen inputs and proves that *this*
/// exact command retired the source artifact rather than a concurrent user deletion or
/// competing target promotion.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenPromotionIntent {
    provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_scope: Option<String>,
    canonical_metadata_json: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    view: Option<ProviderViewSpec>,
    target_work_key: String,
    target_member_key: String,
    expected_version: weft_core::items::ItemVersion,
    old_work_id: Option<String>,
    old_source_member_key: Option<String>,
    prior_bindings: Vec<FrozenSourceBinding>,
    prior_locations: Vec<FrozenSourceLocation>,
    prior_target_artifact_id: Option<String>,
    prior_target_variants: BTreeMap<String, String>,
    retained_work_id: Option<String>,
    unhid_retained_work: bool,
    block_work_retirement: bool,
}

fn canonicalize_json_value(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<(String, serde_json::Value)> = map.into_iter().collect();
            entries.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0));
            let mut sorted = serde_json::Map::with_capacity(entries.len());
            for (k, v) in entries {
                sorted.insert(k, canonicalize_json_value(v));
            }
            serde_json::Value::Object(sorted)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(canonicalize_json_value).collect())
        }
        other => other,
    }
}

fn canonicalize_metadata_json(raw: &[u8]) -> Result<String> {
    let parsed: serde_json::Value = serde_json::from_slice(raw)
        .map_err(|_| Error::Invalid("invalid promotion metadata json"))?;
    let canonical = canonicalize_json_value(parsed);
    serde_json::to_string(&canonical).map_err(|_| Error::Schema)
}

fn compute_request_command_digest(
    workspace: &str,
    source_artifact_id: &str,
    provider: &str,
    account_scope: Option<&str>,
    canonical_metadata_json: &str,
    view: Option<&ProviderViewSpec>,
) -> Result<String> {
    let canonical_provider =
        identity::canonical_publication_provider(provider).map_err(catalog_error)?;
    let canonical_view = match view {
        Some(spec) => {
            let raw = serde_json::to_value(spec).map_err(|_| Error::Schema)?;
            Some(serde_json::to_string(&canonicalize_json_value(raw)).map_err(|_| Error::Schema)?)
        }
        None => None,
    };
    let payload = serde_json::to_vec(&(
        "trove:promotion-command:v2",
        workspace,
        source_artifact_id,
        canonical_provider,
        account_scope,
        canonical_metadata_json,
        canonical_view,
    ))
    .map_err(|_| Error::Schema)?;
    Ok(blake3::hash(&payload).to_hex().to_string())
}

impl FrozenPromotionIntent {
    fn command_digest(&self, workspace: &str, source_artifact_id: &str) -> Result<String> {
        compute_request_command_digest(
            workspace,
            source_artifact_id,
            &self.provider,
            self.account_scope.as_deref(),
            &self.canonical_metadata_json,
            self.view.as_ref(),
        )
    }

    fn parse_metadata(&self) -> Result<PublicationMetadata> {
        PublicationMetadata::parse(self.canonical_metadata_json.as_bytes()).map_err(catalog_error)
    }

    // For a new member, every new author or tag and its assertion must fit
    // the atomic promotion. Existing assertions can be invisible while the
    // Work is hidden, so leave those to the full post-unhide plan.
    async fn preflight_new_work_relations(&self, library: &Library, work: &Item) -> Result<()> {
        let mut envelope: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&self.canonical_metadata_json).map_err(|_| Error::Schema)?;
        if !["author", "authors", "tags"]
            .iter()
            .any(|key| envelope.contains_key(*key))
        {
            return Ok(());
        }
        envelope.remove("media");
        let metadata =
            PublicationMetadata::parse(&serde_json::to_vec(&envelope).map_err(|_| Error::Schema)?)
                .map_err(catalog_error)?;
        let (_, plan) = library
            .catalog()
            .plan_work_publication(
                &self.provider,
                self.view.as_ref(),
                self.account_scope.as_deref(),
                &metadata,
                Some(work),
            )
            .await
            .map_err(catalog_error)?;
        let required = plan
            .into_batches(None)
            .map_err(catalog_error)?
            .into_iter()
            .flat_map(|batch| batch.units)
            .filter(|(_, unit)| {
                unit.iter().any(|mutation| match mutation {
                    ItemMutation::Create { types, .. } => types
                        .iter()
                        .any(|ty| ty == TAG_TYPE || ty == PUBLIC_IDENTITY_TYPE),
                    _ => false,
                })
            })
            .flat_map(|(_, unit)| unit)
            .collect();
        ChangeSummaryBatchPacker::with_defaults()
            .push((), required)
            .map_err(catalog_error)
    }

    fn effective_scope(&self, metadata: &PublicationMetadata) -> Result<identity::AccountScope> {
        let requested = identity::AccountScope::from_optional(self.account_scope.as_deref())
            .map_err(catalog_error)?;
        metadata
            .effective_account_scope(&self.provider, &requested)
            .map_err(catalog_error)
    }
}

enum AdmitIntent {
    Prepared(promotion_receipt::Model),
    AlreadyCommitted(promotion_receipt::Model),
    CompetingTarget,
    DigestMismatch,
}

enum SourceInspection {
    Ready {
        reps: Vec<FrozenSourceBinding>,
        locations: Vec<FrozenSourceLocation>,
        old_work_id: Option<String>,
        old_source_member_key: Option<String>,
        block_work_retirement: bool,
        retained_source_bindings: BTreeSet<String>,
    },
    SuppressedByDeletion,
    Conflict(String),
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PromotionCrashPoint {
    None,
    AfterPrepareIntent,
    AfterUnhideRetainedWork,
    AfterGraphCommit,
}

fn catalog_error(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

fn same_target(
    row: &promotion_receipt::Model,
    provider: &str,
    work_key: &str,
    member_key: &str,
) -> bool {
    identity::providers_equivalent(&row.provider, provider)
        && row.target_work_key == work_key
        && row.target_member_key == member_key
}

fn decode_frozen_intent(row: &promotion_receipt::Model) -> Result<FrozenPromotionIntent> {
    let intent: FrozenPromotionIntent =
        serde_json::from_str(&row.intent_json).map_err(|_| Error::Schema)?;
    let expected_digest = intent.command_digest(&row.workspace, &row.source_artifact_id)?;
    if row.command_digest != expected_digest {
        return Err(Error::Schema);
    }
    Ok(intent)
}

async fn synthesize_work_member_promotion_metadata(
    library: &Library,
    source_artifact_id: &str,
    canonical_provider: &str,
    target_work_external_id: &str,
    target_media_external_id: &str,
    work_title: &str,
    account_scope: Option<&str>,
) -> Result<Vec<u8>> {
    let artifact = library
        .get(source_artifact_id.to_owned())
        .await
        .map_err(catalog_error)?;
    let reps = library
        .query(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::Children {
                    parent: source_artifact_id.to_owned(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .map_err(catalog_error)?
        .entries;
    let primary_rep = reps
        .iter()
        .find(|entry| {
            entry
                .edge
                .as_ref()
                .and_then(|e| e.properties.get(facts::IS_PREFERRED))
                .and_then(serde_json::Value::as_bool)
                == Some(true)
        })
        .or_else(|| reps.first());

    let raw_name = artifact.summary.title.trim();
    let media_name = if !raw_name.is_empty() && !raw_name.contains(['/', '\\']) {
        raw_name.to_owned()
    } else if let Some(rep) = primary_rep
        && !rep.item.title.trim().is_empty()
        && !rep.item.title.contains(['/', '\\'])
    {
        rep.item.title.clone()
    } else {
        format!("{target_media_external_id}.bin")
    };

    let media_mime = artifact
        .properties
        .get(facts::MEDIA_MIME)
        .and_then(serde_json::Value::as_str)
        .filter(|m| !m.trim().is_empty())
        .or_else(|| {
            primary_rep
                .and_then(|rep| rep.item.file.as_ref())
                .map(|f| f.media_type.as_str())
                .filter(|m| !m.trim().is_empty())
        });
    let media_kind = artifact
        .properties
        .get(facts::MEDIA_KIND)
        .and_then(serde_json::Value::as_str)
        .filter(|k| !k.trim().is_empty())
        .unwrap_or_else(|| match media_mime {
            Some(m) if m.starts_with("video/") => "video",
            Some(m) if m.starts_with("image/") => "image",
            Some(m) if m.starts_with("audio/") => "audio",
            Some("application/zip" | "application/x-7z-compressed" | "application/x-tar") => {
                "archive"
            }
            Some("application/pdf" | "text/plain") => "document",
            _ => "file",
        });

    let mut media = serde_json::json!({
        "external_id": {
            "namespace": canonical_provider,
            "value": target_media_external_id,
        },
        "name": media_name,
        "kind": media_kind,
    });
    if let Some(mime) = media_mime
        && let Some(normalized) = trove_core::library::catalog::normalize::normalize_mime(mime)
    {
        media["mime"] = serde_json::Value::String(normalized);
    }

    let mut envelope = serde_json::json!({
        "work": {
            "external_id": {
                "namespace": canonical_provider,
                "value": target_work_external_id,
            },
            "title": work_title,
        },
        "media": media,
    });
    if let Some(scope) = account_scope {
        envelope["account_scope"] = serde_json::Value::String(scope.to_owned());
    }
    let bytes = serde_json::to_vec(&envelope).map_err(|_| Error::Schema)?;
    PublicationMetadata::parse(&bytes).map_err(catalog_error)?;
    Ok(bytes)
}

/// Input for promoting an entire `trove:work` (single or multi-artifact) from an
/// authorized [`PromotionSourcePolicy`] source class (`Local`, `GenericWebPage`, or
/// host-configured `LegacyImportShell`) into a canonical provider identity.
#[derive(Clone)]
pub struct WorkPromotionRequest<'a> {
    pub workspace_id: &'a str,
    pub source_work_id: &'a str,
    pub provider: &'a str,
    /// Target canonical Work `external_id.value`.
    pub target_work_external_id: &'a str,
    /// Explicit `(source_artifact_id -> target_media_external_id.value)` mapping.
    /// Required whenever the source Work has `>= 2` alive Artifacts; for a single
    /// alive Artifact, omitting this maps it to `target_work_external_id`.
    pub artifact_media_map: &'a BTreeMap<String, String>,
    /// Optional explicit canonical Work title override (defaults to source Work title).
    pub work_title: Option<&'a str>,
    /// Optional explicit per-artifact `PublicationMetadata` JSON bytes keyed by `source_artifact_id`.
    pub artifact_metadata_json: Option<&'a BTreeMap<String, Vec<u8>>>,
    /// Optional winning metadata patch landed idempotently on the surviving canonical
    /// Work UUID after promotion succeeds in BOTH Branch 2 (`CreatedCanonical`) and
    /// Branch 3 (`MergedIntoExisting`), strictly respecting CRDT `trove:locked_fields`.
    pub post_promotion_patch: Option<&'a WorkMetadataPatch>,
    pub view: Option<&'a ProviderViewSpec>,
    pub account_scope: Option<&'a str>,
    pub policy: &'a PromotionSourcePolicy,
    pub dry_run: bool,
}

/// Per-member outcome recorded during [`Management::promote_work`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkMemberPromotionResult {
    pub source_artifact_id: String,
    pub target_media_external_id: String,
    pub outcome: PromotionOutcome,
}

/// Deterministic crash-injection points for verifying crash-resumable
/// [`Management::promote_work`] recovery across partial member moves and
/// post-promotion metadata landing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkPromotionCrashPoint {
    None,
    AfterFirstMember,
    BeforePostPromotionPatch,
}

/// Deterministic outcome of [`Management::promote_work`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkPromotionOutcome {
    DryRun {
        source_work_id: String,
        source_class: PromotionSourceClass,
        planned_members: Vec<(String, String)>,
    },
    Promoted {
        canonical_work_id: String,
        member_results: Vec<WorkMemberPromotionResult>,
        retired_source_work: bool,
        metadata_applied_fields: Vec<String>,
        metadata_skipped_locked_fields: Vec<String>,
    },
    SuppressedByDeletion {
        member_results: Vec<WorkMemberPromotionResult>,
    },
    Conflict {
        reason: String,
        member_results: Vec<WorkMemberPromotionResult>,
    },
}

impl Management {
    /// Promote a local `trove:artifact` into a canonical provider entity using the
    /// default restrictive `PromotionSourcePolicy::local_only()` policy.
    pub async fn promote_local_member(
        &self,
        request: LocalPromotion<'_>,
    ) -> Result<PromotionOutcome> {
        self.promote_member_with_policy(request, &PromotionSourcePolicy::local_only())
            .await
    }

    /// Promote a `trove:artifact` authorized by a host-owned [`PromotionSourcePolicy`]
    /// (`Local`, `GenericWebPage`, or registered `LegacyImportShell`) into a canonical
    /// provider entity via the 2-phase deletion-suppression + receipt protocol.
    pub async fn promote_member_with_policy(
        &self,
        request: LocalPromotion<'_>,
        policy: &PromotionSourcePolicy,
    ) -> Result<PromotionOutcome> {
        let resolved_view = match request.view {
            Some(_) => None,
            None => self.provider_view(request.provider).await,
        };
        let effective = LocalPromotion {
            view: request.view.or(resolved_view.as_ref()),
            ..request
        };
        self.store
            .promote_member_with_policy(&self.platform, effective, policy)
            .await
    }

    /// Promote all alive Artifacts under a source `trove:work` authorized by
    /// `request.policy` into a canonical provider Work, failing closed on ambiguous
    /// multi-artifact mappings or unauthorized canonical providers, and idempotently
    /// landing `post_promotion_patch` on the surviving canonical Work UUID in BOTH
    /// Branch 2 (`CreatedCanonical`) and Branch 3 (`MergedIntoExisting`).
    pub async fn promote_work(
        &self,
        request: WorkPromotionRequest<'_>,
    ) -> Result<WorkPromotionOutcome> {
        let resolved_view = match request.view {
            Some(_) => None,
            None => self.provider_view(request.provider).await,
        };
        let effective = WorkPromotionRequest {
            view: request.view.or(resolved_view.as_ref()),
            ..request
        };
        Box::pin(self.store.promote_work(&self.platform, effective)).await
    }

    #[doc(hidden)]
    pub async fn promote_work_with_crash_for_test(
        &self,
        request: WorkPromotionRequest<'_>,
        crash: WorkPromotionCrashPoint,
    ) -> Result<WorkPromotionOutcome> {
        let resolved_view = match request.view {
            Some(_) => None,
            None => self.provider_view(request.provider).await,
        };
        let effective = WorkPromotionRequest {
            view: request.view.or(resolved_view.as_ref()),
            ..request
        };
        Box::pin(
            self.store
                .promote_work_with_crash(&self.platform, effective, crash),
        )
        .await
    }
}

impl ManagementStore {
    /// Store-level entry point for the two-phase recoverable 3-branch atomic
    /// `local -> provider` promotion transaction (`PromotionSourcePolicy::local_only()`).
    pub async fn promote_local_member(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
    ) -> Result<PromotionOutcome> {
        self.promote_member_with_policy(platform, request, &PromotionSourcePolicy::local_only())
            .await
    }

    /// Store-level entry point for policy-authorized member promotion (`Local`,
    /// `GenericWebPage`, or host-configured `LegacyImportShell`).
    pub async fn promote_member_with_policy(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
        policy: &PromotionSourcePolicy,
    ) -> Result<PromotionOutcome> {
        #[cfg(test)]
        {
            Box::pin(self.promote_local_member_inner(
                platform,
                request,
                policy,
                PromotionCrashPoint::None,
            ))
            .await
        }
        #[cfg(not(test))]
        {
            Box::pin(self.promote_local_member_inner(platform, request, policy)).await
        }
    }

    /// Store-level multi-source Work promotion orchestrator with explicit
    /// `(source_artifact_id -> target_media_external_id)` mapping validation and
    /// post-promotion metadata landing across BOTH Branch 2 and Branch 3.
    pub async fn promote_work(
        &self,
        platform: &weft_storage::Store,
        request: WorkPromotionRequest<'_>,
    ) -> Result<WorkPromotionOutcome> {
        Box::pin(self.promote_work_inner(platform, request, WorkPromotionCrashPoint::None)).await
    }

    #[doc(hidden)]
    pub async fn promote_work_with_crash(
        &self,
        platform: &weft_storage::Store,
        request: WorkPromotionRequest<'_>,
        crash: WorkPromotionCrashPoint,
    ) -> Result<WorkPromotionOutcome> {
        Box::pin(self.promote_work_inner(platform, request, crash)).await
    }

    async fn promote_work_inner(
        &self,
        platform: &weft_storage::Store,
        request: WorkPromotionRequest<'_>,
        crash: WorkPromotionCrashPoint,
    ) -> Result<WorkPromotionOutcome> {
        use crate::store::records::{
            PersistedWorkPromotionMember, PersistedWorkPromotionPlan, admit_work_promotion_plan_in,
            read_work_promotion_plan_in, upsert_work_promotion_plan_in,
        };

        store::text(request.workspace_id, 256)?;
        store::uuid(request.source_work_id)?;
        store::text(request.provider, 128)?;
        store::text(request.target_work_external_id, 2048)?;
        if let Some(view) = request.view {
            view.validate().map_err(catalog_error)?;
        }
        if let Some(patch) = request.post_promotion_patch {
            patch.validate().map_err(catalog_error)?;
            if patch.force_locked || !patch.unlock_fields.is_empty() {
                return Err(Error::Invalid(
                    "post_promotion_patch cannot set force_locked or unlock_fields",
                ));
            }
        }
        let requested_scope =
            identity::AccountScope::from_optional(request.account_scope).map_err(catalog_error)?;
        let canonical_provider =
            identity::canonical_publication_provider(request.provider).map_err(catalog_error)?;
        let expected_work_ext = identity::scoped_work_external_id(
            request.provider,
            &requested_scope,
            &trove_core::library::catalog::ExternalId {
                namespace: canonical_provider.clone(),
                value: request.target_work_external_id.to_owned(),
            },
        )
        .map_err(catalog_error)?;
        let expected_work_key = expected_work_ext.key().map_err(catalog_error)?;

        let canonical_explicit_meta: Option<BTreeMap<String, String>> =
            match request.artifact_metadata_json {
                Some(map) => {
                    let mut out = BTreeMap::new();
                    for (art_id, raw) in map {
                        out.insert(art_id.clone(), canonicalize_metadata_json(raw)?);
                    }
                    Some(out)
                }
                None => None,
            };
        let caller_digest = {
            let payload = serde_json::to_vec(&(
                "trove:work-promote:v1",
                request.workspace_id,
                request.source_work_id,
                &canonical_provider,
                request.target_work_external_id,
                requested_scope.as_str(),
                request.artifact_media_map,
                request.work_title,
                &canonical_explicit_meta,
                request.post_promotion_patch,
                request.view,
            ))
            .map_err(|_| Error::Schema)?;
            blake3::hash(&payload).to_hex().to_string()
        };

        let library = self.library(request.workspace_id)?;
        let catalog = library.catalog();

        // Check for a previously admitted frozen WorkPromotionPlan BEFORE requiring
        // `source_work` to be alive so retries after partial member moves or a crash
        // right after retiring `source_work` (before post-promotion metadata landing)
        // replay committed member receipts and finish cleanly on `canonical_work_id`!
        let existing_plan = if request.dry_run {
            None
        } else {
            read_work_promotion_plan_in(
                &self.connection,
                request.workspace_id,
                request.source_work_id,
            )
            .await?
        };

        let mut frozen_plan = if let Some(plan) = existing_plan {
            if plan.target_provider != canonical_provider
                || plan.target_work_external_id != request.target_work_external_id
                || plan.account_scope.as_deref() != requested_scope.as_str()
            {
                return Ok(WorkPromotionOutcome::Conflict {
                    reason:
                        "source work already has a promotion plan for a different canonical identity"
                            .into(),
                    member_results: Vec::new(),
                });
            }
            if plan.command_digest != caller_digest {
                return Ok(WorkPromotionOutcome::Conflict {
                    reason: "work promotion retry payload does not match admitted plan digest"
                        .into(),
                    member_results: Vec::new(),
                });
            }
            plan
        } else {
            let source_work = catalog
                .get(request.source_work_id.to_owned())
                .await
                .map_err(catalog_error)?;
            if !source_work.summary.alive
                || !source_work.summary.types.iter().any(|ty| ty == WORK_TYPE)
            {
                return Err(Error::Invalid(
                    "promotion source work must be an alive trove:work",
                ));
            }

            // Enumerate all alive child Artifacts under `source_work_id` deterministically.
            let mut artifact_ids = Vec::new();
            let mut after = String::new();
            loop {
                let page = library
                    .query(
                        trove_core::library::ItemQuery {
                            scope: trove_core::library::ItemQueryScope::Children {
                                parent: request.source_work_id.to_owned(),
                                relation: WORK_ARTIFACT_RELATION.into(),
                            },
                            predicate: trove_core::library::ItemFilter {
                                types: vec![ARTIFACT_TYPE.into()],
                                properties: Vec::new(),
                            }
                            .into(),
                            order: Vec::new(),
                        },
                        after,
                        128,
                    )
                    .await
                    .map_err(catalog_error)?;
                for entry in page.entries {
                    if entry.item.alive {
                        artifact_ids.push(entry.item.id);
                    }
                }
                if !page.has_more {
                    break;
                }
                after = page.through;
            }
            artifact_ids.sort();
            artifact_ids.dedup();

            if artifact_ids.is_empty() {
                return Ok(WorkPromotionOutcome::Conflict {
                    reason: "source work has no live artifacts to promote".into(),
                    member_results: Vec::new(),
                });
            }

            // Authorize EVERY alive artifact strictly against `request.policy` before doing anything.
            let mut resolved_source_class: Option<PromotionSourceClass> = None;
            for artifact_id in &artifact_ids {
                let class = catalog
                    .classify_promotion_source(artifact_id, request.policy)
                    .await
                    .map_err(catalog_error)?;
                if identity::providers_equivalent(
                    class.canonical_source_provider(),
                    request.provider,
                ) {
                    return Err(catalog_error(
                        connectrpc::ConnectError::failed_precondition(
                            "promotion target provider must differ from source provider",
                        ),
                    ));
                }
                if let Some(prev) = &resolved_source_class {
                    if prev != &class {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: "source work artifacts have mixed promotion source classes"
                                .into(),
                            member_results: Vec::new(),
                        });
                    }
                } else {
                    resolved_source_class = Some(class);
                }
            }
            let source_class = resolved_source_class.expect("non-empty artifacts");
            let alive_set: BTreeSet<&str> = artifact_ids.iter().map(String::as_str).collect();

            // Validate that any supplied `artifact_metadata_json` ONLY references alive artifacts.
            if let Some(explicit_meta) = request.artifact_metadata_json {
                for key in explicit_meta.keys() {
                    if !alive_set.contains(key.as_str()) {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_metadata_json references unknown or inactive artifact '{key}'"
                            ),
                            member_results: Vec::new(),
                        });
                    }
                }
            }

            // Construct explicit, deterministic `(source_artifact_id -> target_media_external_id)` mapping.
            let mut planned_members: Vec<(String, String)> = Vec::with_capacity(artifact_ids.len());
            if !request.artifact_media_map.is_empty() {
                for key in request.artifact_media_map.keys() {
                    if !alive_set.contains(key.as_str()) {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_media_map references unknown or inactive artifact '{key}'"
                            ),
                            member_results: Vec::new(),
                        });
                    }
                }
                let mut used_targets = BTreeSet::new();
                for artifact_id in &artifact_ids {
                    let Some(media_ext) = request.artifact_media_map.get(artifact_id) else {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_media_map is missing mapping for artifact '{artifact_id}'"
                            ),
                            member_results: Vec::new(),
                        });
                    };
                    if media_ext.trim().is_empty() {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_media_map has empty media external_id for artifact '{artifact_id}'"
                            ),
                            member_results: Vec::new(),
                        });
                    }
                    if !used_targets.insert(media_ext.clone()) {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "duplicate target media external_id '{media_ext}' in artifact_media_map"
                            ),
                            member_results: Vec::new(),
                        });
                    }
                    planned_members.push((artifact_id.clone(), media_ext.clone()));
                }
            } else if let Some(explicit_meta) = request.artifact_metadata_json
                && artifact_ids
                    .iter()
                    .all(|id| explicit_meta.contains_key(id.as_str()))
            {
                let mut used_targets = BTreeSet::new();
                for artifact_id in &artifact_ids {
                    let raw = &explicit_meta[artifact_id];
                    let parsed = PublicationMetadata::parse(raw).map_err(catalog_error)?;
                    let effective_scope = parsed
                        .effective_account_scope(request.provider, &requested_scope)
                        .map_err(catalog_error)?;
                    if effective_scope != requested_scope {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_metadata_json for '{artifact_id}' conflicts with requested account_scope"
                            ),
                            member_results: Vec::new(),
                        });
                    }
                    let member_ext = parsed
                        .member_external_id_scoped(request.provider, &effective_scope)
                        .map_err(catalog_error)?;
                    let member_key = member_ext.key().map_err(catalog_error)?;
                    if !used_targets.insert(member_key) {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason:
                                "duplicate canonical target media identity across work artifacts"
                                    .into(),
                            member_results: Vec::new(),
                        });
                    }
                    planned_members.push((artifact_id.clone(), member_ext.value));
                }
            } else if artifact_ids.len() == 1 {
                planned_members.push((
                    artifact_ids[0].clone(),
                    request.target_work_external_id.to_owned(),
                ));
            } else {
                return Ok(WorkPromotionOutcome::Conflict {
                    reason: format!(
                        "source work '{}' has {} live artifacts; explicit artifact_media_map is required",
                        request.source_work_id,
                        artifact_ids.len()
                    ),
                    member_results: Vec::new(),
                });
            }

            // Upfront cross-validation of EVERY `artifact_metadata_json` envelope against
            // BOTH the single canonical target Work AND `artifact_media_map` (P1-14)
            // BEFORE mutating a single artifact or admitting the frozen plan!
            let effective_title = request
                .work_title
                .filter(|t| !t.trim().is_empty())
                .unwrap_or(&source_work.summary.title);
            let mut validated_member_keys = BTreeSet::new();
            let mut frozen_members = Vec::with_capacity(planned_members.len());
            for (artifact_id, target_media_ext) in &planned_members {
                let meta_bytes = if let Some(explicit) = request
                    .artifact_metadata_json
                    .and_then(|map| map.get(artifact_id))
                {
                    let parsed = PublicationMetadata::parse(explicit).map_err(catalog_error)?;
                    let effective_scope = parsed
                        .effective_account_scope(request.provider, &requested_scope)
                        .map_err(catalog_error)?;
                    if effective_scope != requested_scope {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_metadata_json for '{artifact_id}' conflicts with requested account_scope"
                            ),
                            member_results: Vec::new(),
                        });
                    }
                    parsed
                        .validate_namespaces(request.provider, &effective_scope)
                        .map_err(catalog_error)?;
                    let parsed_work_key = parsed
                        .work_external_id_scoped(request.provider, &effective_scope)
                        .and_then(|ext| ext.key())
                        .map_err(catalog_error)?;
                    if parsed_work_key != expected_work_key {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_metadata_json for '{artifact_id}' targets a different canonical work than '{target_work}'",
                                target_work = request.target_work_external_id
                            ),
                            member_results: Vec::new(),
                        });
                    }
                    let parsed_member_ext = parsed
                        .member_external_id_scoped(request.provider, &effective_scope)
                        .map_err(catalog_error)?;
                    let parsed_member_key = parsed_member_ext.key().map_err(catalog_error)?;
                    if parsed_member_ext.value != *target_media_ext
                        && parsed_member_key != *target_media_ext
                    {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason: format!(
                                "artifact_metadata_json for '{artifact_id}' has media external_id '{}' which conflicts with mapped '{target_media_ext}'",
                                parsed_member_ext.value
                            ),
                            member_results: Vec::new(),
                        });
                    }
                    if !validated_member_keys.insert(parsed_member_key) {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason:
                                "duplicate canonical target media identity across work artifacts"
                                    .into(),
                            member_results: Vec::new(),
                        });
                    }
                    canonicalize_metadata_json(explicit)?
                } else {
                    let synthesized = synthesize_work_member_promotion_metadata(
                        &library,
                        artifact_id,
                        &canonical_provider,
                        request.target_work_external_id,
                        target_media_ext,
                        effective_title,
                        request.account_scope,
                    )
                    .await?;
                    let parsed = PublicationMetadata::parse(&synthesized).map_err(catalog_error)?;
                    let member_key = parsed
                        .member_external_id_scoped(request.provider, &requested_scope)
                        .and_then(|ext| ext.key())
                        .map_err(catalog_error)?;
                    if !validated_member_keys.insert(member_key) {
                        return Ok(WorkPromotionOutcome::Conflict {
                            reason:
                                "duplicate canonical target media identity across work artifacts"
                                    .into(),
                            member_results: Vec::new(),
                        });
                    }
                    canonicalize_metadata_json(&synthesized)?
                };
                frozen_members.push(PersistedWorkPromotionMember {
                    source_artifact_id: artifact_id.clone(),
                    target_media_external_id: target_media_ext.clone(),
                    metadata_json: meta_bytes,
                });
            }

            if request.dry_run {
                return Ok(WorkPromotionOutcome::DryRun {
                    source_work_id: request.source_work_id.to_owned(),
                    source_class,
                    planned_members,
                });
            }

            // Persist the frozen WorkPromotionPlan BEFORE moving the first member so
            // retries after partial move or post-retirement crash replay receipts cleanly!
            let candidate_plan = PersistedWorkPromotionPlan {
                version: 1,
                workspace_id: request.workspace_id.to_owned(),
                source_work_id: request.source_work_id.to_owned(),
                target_provider: canonical_provider.clone(),
                target_work_external_id: request.target_work_external_id.to_owned(),
                account_scope: requested_scope.as_str().map(str::to_owned),
                command_digest: caller_digest.clone(),
                members: frozen_members,
                canonical_work_id: None,
                retired_source_work: false,
                metadata_landed: false,
                metadata_applied_fields: Vec::new(),
                metadata_skipped_locked_fields: Vec::new(),
            };
            let tx = self.begin().await?;
            let admit_res = admit_work_promotion_plan_in(&tx, &candidate_plan).await;
            let admitted = store::finish(tx, admit_res).await?;
            if admitted.target_provider != canonical_provider
                || admitted.target_work_external_id != request.target_work_external_id
                || admitted.account_scope.as_deref() != requested_scope.as_str()
            {
                return Ok(WorkPromotionOutcome::Conflict {
                    reason:
                        "source work already has a promotion plan for a different canonical identity"
                            .into(),
                    member_results: Vec::new(),
                });
            }
            if admitted.command_digest != caller_digest {
                return Ok(WorkPromotionOutcome::Conflict {
                    reason: "work promotion retry payload does not match admitted plan digest"
                        .into(),
                    member_results: Vec::new(),
                });
            }
            admitted
        };

        let mut member_results = Vec::with_capacity(frozen_plan.members.len());
        let mut canonical_work_id: Option<String> = frozen_plan.canonical_work_id.clone();
        let mut retired_source_work = frozen_plan.retired_source_work;
        let mut all_suppressed = true;
        let mut first_conflict: Option<String> = None;

        for (idx, member) in frozen_plan.members.iter().enumerate() {
            let outcome = Box::pin(self.promote_member_with_policy(
                platform,
                LocalPromotion {
                    workspace_id: request.workspace_id,
                    source_artifact_id: &member.source_artifact_id,
                    provider: request.provider,
                    metadata_json: member.metadata_json.as_bytes(),
                    view: request.view,
                    account_scope: request.account_scope,
                },
                request.policy,
            ))
            .await?;
            match &outcome {
                PromotionOutcome::CreatedCanonical {
                    work_id,
                    retired_work_id,
                    ..
                }
                | PromotionOutcome::MergedIntoExisting {
                    work_id,
                    retired_work_id,
                    ..
                } => {
                    all_suppressed = false;
                    if retired_work_id.as_deref() == Some(request.source_work_id) {
                        retired_source_work = true;
                    }
                    if let Some(prev) = &canonical_work_id {
                        if prev != work_id {
                            first_conflict.get_or_insert_with(|| {
                                "promoted work members resolved to different canonical work IDs"
                                    .into()
                            });
                        }
                    } else {
                        canonical_work_id = Some(work_id.clone());
                    }
                }
                PromotionOutcome::SuppressedByDeletion { .. } => {}
                PromotionOutcome::Conflict { reason } => {
                    all_suppressed = false;
                    first_conflict.get_or_insert_with(|| reason.clone());
                }
            }
            member_results.push(WorkMemberPromotionResult {
                source_artifact_id: member.source_artifact_id.clone(),
                target_media_external_id: member.target_media_external_id.clone(),
                outcome,
            });

            if canonical_work_id != frozen_plan.canonical_work_id
                || retired_source_work != frozen_plan.retired_source_work
            {
                frozen_plan.canonical_work_id = canonical_work_id.clone();
                frozen_plan.retired_source_work = retired_source_work;
                let tx = self.begin().await?;
                let upsert_res = upsert_work_promotion_plan_in(&tx, &frozen_plan).await;
                store::finish(tx, upsert_res).await?;
            }

            if first_conflict.is_some() {
                break;
            }
            if crash == WorkPromotionCrashPoint::AfterFirstMember && idx == 0 {
                return Err(Error::Invalid(
                    "injected crash after first work member promotion",
                ));
            }
        }

        if let Some(reason) = first_conflict {
            return Ok(WorkPromotionOutcome::Conflict {
                reason,
                member_results,
            });
        }
        if all_suppressed {
            return Ok(WorkPromotionOutcome::SuppressedByDeletion { member_results });
        }
        let canonical_work_id = canonical_work_id.ok_or(Error::Schema)?;

        if crash == WorkPromotionCrashPoint::BeforePostPromotionPatch {
            return Err(Error::Invalid(
                "injected crash before post-promotion metadata landing",
            ));
        }

        // Post-promotion metadata landing step covering BOTH Branch 2 (`CreatedCanonical`)
        // AND Branch 3 (`MergedIntoExisting`), strictly respecting CRDT `trove:locked_fields`,
        // and idempotently persisted on `frozen_plan` so retries never drop or duplicate it!
        let (metadata_applied_fields, metadata_skipped_locked_fields) =
            if frozen_plan.metadata_landed {
                (
                    frozen_plan.metadata_applied_fields.clone(),
                    frozen_plan.metadata_skipped_locked_fields.clone(),
                )
            } else {
                let result = if let Some(patch) = request.post_promotion_patch {
                    let target_work = catalog
                        .get(canonical_work_id.clone())
                        .await
                        .map_err(catalog_error)?;
                    if target_work.summary.alive {
                        let patched = Box::pin(catalog.patch_work_metadata(
                            &canonical_work_id,
                            patch,
                            None,
                            None,
                        ))
                        .await
                        .map_err(catalog_error)?;
                        (patched.applied_fields, patched.skipped_locked_fields)
                    } else {
                        (Vec::new(), Vec::new())
                    }
                } else {
                    (Vec::new(), Vec::new())
                };
                frozen_plan.canonical_work_id = Some(canonical_work_id.clone());
                frozen_plan.retired_source_work = retired_source_work;
                frozen_plan.metadata_landed = true;
                frozen_plan.metadata_applied_fields = result.0.clone();
                frozen_plan.metadata_skipped_locked_fields = result.1.clone();
                let tx = self.begin().await?;
                let upsert_res = upsert_work_promotion_plan_in(&tx, &frozen_plan).await;
                store::finish(tx, upsert_res).await?;
                result
            };

        Ok(WorkPromotionOutcome::Promoted {
            canonical_work_id,
            member_results,
            retired_source_work,
            metadata_applied_fields,
            metadata_skipped_locked_fields,
        })
    }

    #[cfg(test)]
    pub(crate) async fn promote_local_member_with_crash_for_test(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
        crash: PromotionCrashPoint,
    ) -> Result<PromotionOutcome> {
        Box::pin(self.promote_local_member_inner(
            platform,
            request,
            &PromotionSourcePolicy::local_only(),
            crash,
        ))
        .await
    }

    async fn promote_local_member_inner(
        &self,
        platform: &weft_storage::Store,
        request: LocalPromotion<'_>,
        policy: &PromotionSourcePolicy,
        #[cfg(test)] crash: PromotionCrashPoint,
    ) -> Result<PromotionOutcome> {
        store::text(request.workspace_id, 256)?;
        store::uuid(request.source_artifact_id)?;
        store::text(request.provider, 128)?;
        if let Some(view) = request.view {
            view.validate().map_err(catalog_error)?;
        }
        let metadata = PublicationMetadata::parse(request.metadata_json).map_err(catalog_error)?;
        let canonical_metadata_json = canonicalize_metadata_json(request.metadata_json)?;
        let requested_scope =
            identity::AccountScope::from_optional(request.account_scope).map_err(catalog_error)?;
        let effective_scope = metadata
            .effective_account_scope(request.provider, &requested_scope)
            .map_err(catalog_error)?;
        metadata
            .validate_namespaces(request.provider, &effective_scope)
            .map_err(catalog_error)?;
        let work_ext = metadata
            .work_external_id_scoped(request.provider, &effective_scope)
            .map_err(catalog_error)?;
        let work_key = work_ext.key().map_err(catalog_error)?;
        let member_ext = metadata
            .member_external_id_scoped(request.provider, &effective_scope)
            .map_err(catalog_error)?;
        let member_key = member_ext.key().map_err(catalog_error)?;
        let caller_digest = compute_request_command_digest(
            request.workspace_id,
            request.source_artifact_id,
            request.provider,
            effective_scope.as_str(),
            &canonical_metadata_json,
            request.view,
        )?;
        let library = self.library(request.workspace_id)?;
        let catalog = library.catalog();

        for attempt in 0..2 {
            // Observe the catalog version BEFORE checking the deletion fence so any
            // concurrent `delete_member` invalidates `expected_version` and forces
            // a fresh fence check on retry (eliminating TOCTOU resurrection races).
            let mut expected_version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;

            // Inspect any pre-existing durable promotion receipt or Phase-1 prepared intent
            // BEFORE checking `target_deleted` so a post-graph-commit crash followed by a
            // user trashing the newly promoted target completes recovery cleanly without
            // getting stranded in `prepared` or unhiding the user's deletion.
            let mut existing_prepared: Option<(promotion_receipt::Model, FrozenPromotionIntent)> =
                None;
            let mut cached_source: Option<Item> = None;
            if let Some(receipt) = promotion_receipt::Entity::find_by_id((
                request.workspace_id.to_owned(),
                request.source_artifact_id.to_owned(),
            ))
            .one(&self.connection)
            .await?
            {
                if !same_target(&receipt, request.provider, &work_key, &member_key) {
                    let reason = if receipt.status == STATUS_PREPARED {
                        "source artifact already has a promotion intent for a different canonical identity"
                    } else {
                        "source artifact was already promoted to a different canonical identity"
                    };
                    return Ok(PromotionOutcome::Conflict {
                        reason: reason.into(),
                    });
                }
                if receipt.command_digest != caller_digest {
                    return Ok(PromotionOutcome::Conflict {
                        reason: "promotion retry payload does not match admitted command digest"
                            .into(),
                    });
                }
                match receipt.status.as_str() {
                    STATUS_COMPLETED => {
                        return self.replay_committed_receipt(&receipt).await;
                    }
                    STATUS_GRAPH_COMMITTED => {
                        Box::pin(self.finalize_promotion_receipt(&receipt)).await?;
                        return self.replay_committed_receipt(&receipt).await;
                    }
                    STATUS_PREPARED => {
                        let intent = decode_frozen_intent(&receipt)?;
                        let source = library
                            .get(request.source_artifact_id.to_owned())
                            .await
                            .map_err(catalog_error)?;
                        if !source.summary.alive {
                            return Box::pin(self.recover_prepared_promotion(
                                platform, &library, &receipt, &intent,
                            ))
                            .await;
                        }
                        cached_source = Some(source);
                        existing_prepared = Some((receipt, intent));
                    }
                    _ => return Err(Error::Schema),
                }
            }

            let target_deleted =
                ManagementStore::recently_deleted_excludes_publication_in_transaction(
                    &self.connection,
                    request.workspace_id,
                    &member_key,
                )
                .await?;
            if target_deleted {
                if let Some((prepared_row, _)) = &existing_prepared {
                    self.abort_prepared_intent(platform, &library, prepared_row, &expected_version)
                        .await?;
                }
                return Box::pin(catalog.promote_member(
                    PromotionRequest {
                        source_artifact_id: request.source_artifact_id,
                        provider: request.provider,
                        metadata: &metadata,
                        view: request.view,
                        account_scope: effective_scope.as_str(),
                        target_deleted: true,
                        expected_version,
                        retained_work_id: None,
                        block_work_retirement: false,
                        retained_source_bindings: BTreeSet::new(),
                    },
                    policy,
                ))
                .await
                .map_err(catalog_error);
            }

            let source = match cached_source {
                Some(source) => source,
                None => library
                    .get(request.source_artifact_id.to_owned())
                    .await
                    .map_err(catalog_error)?,
            };
            if !source.summary.alive {
                // Without a persisted Phase-1 `STATUS_PREPARED` intent for this exact target,
                // a trashed or externally deleted source ALWAYS fails closed with `Error::Conflict`.
                return Err(Error::Conflict);
            }

            let inspected_source = catalog
                .inspect_promotion_source(request.source_artifact_id, policy)
                .await
                .map_err(catalog_error)?;

            let (
                source_reps,
                source_locations,
                old_work_id,
                old_source_member_key,
                block_work_retirement,
                retained_source_bindings,
            ) = match Box::pin(self.inspect_source_for_promotion(
                &library,
                &source,
                &inspected_source,
                &request,
                &metadata,
                &member_key,
            ))
            .await?
            {
                SourceInspection::Ready {
                    reps,
                    locations,
                    old_work_id,
                    old_source_member_key,
                    block_work_retirement,
                    retained_source_bindings,
                } => (
                    reps,
                    locations,
                    old_work_id,
                    old_source_member_key,
                    block_work_retirement,
                    retained_source_bindings,
                ),
                SourceInspection::SuppressedByDeletion => {
                    if let Some((prepared_row, _)) = &existing_prepared {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            prepared_row,
                            &expected_version,
                        )
                        .await?;
                    }
                    return Ok(PromotionOutcome::SuppressedByDeletion {
                        member_external_id: member_ext,
                    });
                }
                SourceInspection::Conflict(reason) => {
                    if let Some((prepared_row, _)) = &existing_prepared {
                        self.abort_prepared_intent(
                            platform,
                            &library,
                            prepared_row,
                            &expected_version,
                        )
                        .await?;
                    }
                    return Ok(PromotionOutcome::Conflict { reason });
                }
            };

            // If retained deleted bindings exist on the local source, delegate immediately
            // to `Catalog::promote_local_member` without admitting a promotion intent or
            // unhiding any retained work.
            if !retained_source_bindings.is_empty() {
                if let Some((prepared_row, _)) = &existing_prepared {
                    self.abort_prepared_intent(platform, &library, prepared_row, &expected_version)
                        .await?;
                }
                return Box::pin(catalog.promote_member(
                    PromotionRequest {
                        source_artifact_id: request.source_artifact_id,
                        provider: request.provider,
                        metadata: &metadata,
                        view: request.view,
                        account_scope: effective_scope.as_str(),
                        target_deleted: false,
                        expected_version,
                        retained_work_id: None,
                        block_work_retirement,
                        retained_source_bindings,
                    },
                    policy,
                ))
                .await
                .map_err(catalog_error);
            }

            // Reuse any retained canonical Work UUID from `recently_deleted` so a
            // Work whose previous sibling artifacts were deleted never splits into
            // a duplicate Work UUID.
            let retained_work = self
                .find_retained_canonical_work(&library, request.workspace_id, &work_key)
                .await?;
            let retained_work_id = retained_work.as_ref().map(|work| work.summary.id.clone());

            // Snapshot any pre-existing live canonical target artifact (Branch 3 baseline)
            // before admitting the frozen intent.
            let (prior_target_artifact_id, prior_target_variants) = self
                .snapshot_existing_target_artifact(&library, &member_ext)
                .await?;

            // Phase 1: Atomically admit or resume the frozen promotion intent under PK
            // `(workspace, source_artifact_id)` BEFORE any graph mutation.
            let (prepared_row, mut intent) = match existing_prepared {
                Some((row, mut intent)) => {
                    if intent.prior_bindings != source_reps
                        || intent.prior_locations != source_locations
                        || intent.old_work_id != old_work_id
                        || intent.block_work_retirement != block_work_retirement
                    {
                        self.abort_prepared_intent(platform, &library, &row, &expected_version)
                            .await?;
                        return Ok(PromotionOutcome::Conflict {
                            reason: "promotion source bindings changed after intent admission"
                                .into(),
                        });
                    }
                    intent.expected_version = expected_version.clone();
                    (row, intent)
                }
                None => {
                    let candidate_intent = FrozenPromotionIntent {
                        provider: request.provider.to_owned(),
                        account_scope: effective_scope.as_str().map(str::to_owned),
                        canonical_metadata_json: canonical_metadata_json.clone(),
                        view: request.view.cloned(),
                        target_work_key: work_key.clone(),
                        target_member_key: member_key.clone(),
                        expected_version: expected_version.clone(),
                        old_work_id: old_work_id.clone(),
                        old_source_member_key: old_source_member_key.clone(),
                        prior_bindings: source_reps.clone(),
                        prior_locations: source_locations.clone(),
                        prior_target_artifact_id,
                        prior_target_variants,
                        retained_work_id: retained_work_id.clone(),
                        unhid_retained_work: false,
                        block_work_retirement,
                    };
                    match Box::pin(self.admit_promotion_intent(
                        request.workspace_id,
                        request.source_artifact_id,
                        &candidate_intent,
                    ))
                    .await?
                    {
                        AdmitIntent::Prepared(row) => {
                            let intent = decode_frozen_intent(&row)?;
                            (row, intent)
                        }
                        AdmitIntent::AlreadyCommitted(receipt) => {
                            if receipt.status == STATUS_GRAPH_COMMITTED {
                                Box::pin(self.finalize_promotion_receipt(&receipt)).await?;
                            }
                            return self.replay_committed_receipt(&receipt).await;
                        }
                        AdmitIntent::CompetingTarget => {
                            return Ok(PromotionOutcome::Conflict {
                                reason: "source artifact already has a promotion intent for a different canonical identity".into(),
                            });
                        }
                        AdmitIntent::DigestMismatch => {
                            return Ok(PromotionOutcome::Conflict {
                                reason:
                                    "promotion retry payload does not match admitted command digest"
                                        .into(),
                            });
                        }
                    }
                }
            };

            #[cfg(test)]
            if crash == PromotionCrashPoint::AfterPrepareIntent {
                return Err(Error::Invalid("injected crash after prepare intent"));
            }

            // Reconstruct Phase-1b and Phase-2 execution inputs STRICTLY from the frozen
            // intent so retries never drift from the admitted command payload.
            let frozen_metadata = intent.parse_metadata()?;
            let frozen_scope = intent.effective_scope(&frozen_metadata)?;
            let frozen_work_ext = frozen_metadata
                .work_external_id_scoped(&intent.provider, &frozen_scope)
                .map_err(catalog_error)?;

            // Phase 1b: If the canonical Work is retained & hidden in `recently_deleted`,
            // unhide it atomically together with updating `intent.unhid_retained_work = true`
            // in the SAME SQL transaction so a crash after unhide never loses rollback state.
            if let Some(retained_work) = &retained_work
                && !retained_work.summary.alive
                && !intent.unhid_retained_work
            {
                match Box::pin(self.unhide_retained_work_for_promotion(
                    platform,
                    &library,
                    (&prepared_row, &intent),
                    retained_work,
                    frozen_work_ext,
                    &expected_version,
                ))
                .await
                {
                    Ok(Some((new_version, updated_intent))) => {
                        expected_version = new_version;
                        intent = updated_intent;
                    }
                    Ok(None) => {
                        return Ok(PromotionOutcome::Conflict {
                            reason: "ambiguous canonical target work identity".into(),
                        });
                    }
                    Err(Error::Conflict) if attempt == 0 => {
                        continue;
                    }
                    Err(error) => {
                        let cleanup = self
                            .abort_prepared_intent(
                                platform,
                                &library,
                                &prepared_row,
                                &expected_version,
                            )
                            .await;
                        return Error::combine(Err(error), cleanup);
                    }
                }
            }

            #[cfg(test)]
            if crash == PromotionCrashPoint::AfterUnhideRetainedWork {
                return Err(Error::Invalid("injected crash after unhide retained work"));
            }

            // Phase 2: Commit the atomic graph promotion via `Catalog::promote_member`
            // strictly from the frozen promotion intent and host promotion policy.
            let outcome = match Box::pin(catalog.promote_member(
                PromotionRequest {
                    source_artifact_id: request.source_artifact_id,
                    provider: &intent.provider,
                    metadata: &frozen_metadata,
                    view: intent.view.as_ref(),
                    account_scope: frozen_scope.as_str(),
                    target_deleted: false,
                    expected_version: expected_version.clone(),
                    retained_work_id: intent.retained_work_id.as_deref(),
                    block_work_retirement: intent.block_work_retirement,
                    retained_source_bindings: BTreeSet::new(),
                },
                policy,
            ))
            .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    // Check whether the graph commit actually landed (e.g. body finalization
                    // aborted after graph commit) before deciding whether to retry or abort.
                    let source_still_alive = library
                        .get(request.source_artifact_id.to_owned())
                        .await
                        .is_ok_and(|item| item.summary.alive);
                    if !source_still_alive {
                        return Box::pin(self.recover_prepared_promotion(
                            platform,
                            &library,
                            &prepared_row,
                            &intent,
                        ))
                        .await;
                    }
                    if error.code == weft_core::ErrorCode::Aborted && attempt == 0 {
                        continue;
                    }
                    let cleanup = self
                        .abort_prepared_intent(platform, &library, &prepared_row, &expected_version)
                        .await;
                    return Error::combine(Err(catalog_error(error)), cleanup);
                }
            };

            let (
                target_work_id,
                target_artifact_id,
                retired_work_id,
                retired_binding_edge_ids,
                created_binding_edge_ids,
            ) = match &outcome {
                PromotionOutcome::CreatedCanonical {
                    work_id,
                    artifact_id,
                    retired_work_id,
                    retired_binding_edge_ids,
                    created_binding_edge_ids,
                    ..
                }
                | PromotionOutcome::MergedIntoExisting {
                    work_id,
                    artifact_id,
                    retired_work_id,
                    retired_binding_edge_ids,
                    created_binding_edge_ids,
                    ..
                } => (
                    work_id.clone(),
                    artifact_id.clone(),
                    retired_work_id.clone(),
                    retired_binding_edge_ids.clone(),
                    created_binding_edge_ids.clone(),
                ),
                PromotionOutcome::SuppressedByDeletion { .. }
                | PromotionOutcome::Conflict { .. } => {
                    self.abort_prepared_intent(
                        platform,
                        &library,
                        &prepared_row,
                        &expected_version,
                    )
                    .await?;
                    return Ok(outcome);
                }
            };

            #[cfg(test)]
            if crash == PromotionCrashPoint::AfterGraphCommit {
                return Err(Error::Invalid("injected crash after graph commit"));
            }

            let transferred_bindings = Box::pin(self.collect_transferred_bindings(
                &library,
                request.source_artifact_id,
                intent.old_work_id.as_deref(),
                intent.old_source_member_key.as_deref(),
                &intent.prior_bindings,
                &target_artifact_id,
                &retired_binding_edge_ids,
                &created_binding_edge_ids,
            ))
            .await?;
            let receipt = Box::pin(self.record_promotion_graph_committed(
                &prepared_row,
                &target_work_id,
                &target_artifact_id,
                retired_work_id.as_deref(),
                &transferred_bindings,
            ))
            .await?;
            Box::pin(self.finalize_promotion_receipt(&receipt)).await?;
            return Ok(outcome);
        }
        Err(Error::Conflict)
    }

    async fn unhide_retained_work_for_promotion(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        (prepared_row, intent): (&promotion_receipt::Model, &FrozenPromotionIntent),
        retained_work: &Item,
        frozen_work_ext: trove_core::library::catalog::ExternalId,
        expected_version: &weft_core::items::ItemVersion,
    ) -> Result<Option<(weft_core::items::ItemVersion, FrozenPromotionIntent)>> {
        let catalog = library.catalog();
        let live_works = catalog
            .lookup(Some(WORK_TYPE.into()), frozen_work_ext, String::new(), 2)
            .await
            .map_err(catalog_error)?;
        if !live_works.entries.is_empty() {
            self.abort_prepared_intent(platform, library, prepared_row, expected_version)
                .await?;
            return Ok(None);
        }
        if intent.retained_work_id.as_deref() != Some(retained_work.summary.id.as_str()) {
            return Err(Error::Conflict);
        }
        if intent.prior_target_artifact_id.is_none() {
            Box::pin(intent.preflight_new_work_relations(library, retained_work)).await?;
        }
        // The intent and its visibility change commit together. A fresh admission
        // after compensation needs a new command even for the same payload.
        let unhide_cmd = format!("trove:catalog:promote-unhide-work:{}", uuid::Uuid::now_v7());
        let space = library.space();
        let changes = vec![ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(retained_work.summary.id.clone()),
            tag: retained_work.summary.id.clone(),
            hidden: false,
        }];
        let tx = self.begin().await?;
        let unhide_result = async {
            let current_row = promotion_receipt::Entity::find_by_id((
                prepared_row.workspace.clone(),
                prepared_row.source_artifact_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Conflict)?;
            if current_row.status != STATUS_PREPARED
                || current_row.command_digest != prepared_row.command_digest
                || current_row.intent_json != prepared_row.intent_json
            {
                return Err(Error::Conflict);
            }
            let (applied, committed) = platform
                .item_mutate_for_publish(&tx, &space, &unhide_cmd, expected_version, &changes)
                .await
                .map_err(|error| {
                    if matches!(error, ItemError::StaleVersion) {
                        Error::Conflict
                    } else {
                        item_error(error)
                    }
                })?;
            if !applied.receipt.applied || !applied.receipt.durable {
                return Err(Error::Schema);
            }
            let mut updated_intent = intent.clone();
            updated_intent.unhid_retained_work = true;
            updated_intent.expected_version = applied.state.applied_version.clone();
            let intent_json = serde_json::to_string(&updated_intent).map_err(|_| Error::Schema)?;
            let mut active: promotion_receipt::ActiveModel = current_row.into();
            active.intent_json = Set(intent_json);
            active.update(&tx).await?;
            Ok((applied, committed, updated_intent))
        }
        .await;
        let (applied, committed, updated_intent) = store::finish(tx, unhide_result).await?;
        platform.publish_committed_items(&space, committed);
        Ok(Some((applied.state.applied_version, updated_intent)))
    }

    async fn admit_promotion_intent(
        &self,
        workspace: &str,
        source_artifact_id: &str,
        intent: &FrozenPromotionIntent,
    ) -> Result<AdmitIntent> {
        let created_at_ms = now_ms()?;
        let intent_json = serde_json::to_string(intent).map_err(|_| Error::Schema)?;
        let command_digest = intent.command_digest(workspace, source_artifact_id)?;
        let tx = self.begin().await?;
        let result = async {
            let model = promotion_receipt::ActiveModel {
                workspace: Set(workspace.to_owned()),
                source_artifact_id: Set(source_artifact_id.to_owned()),
                provider: Set(intent.provider.clone()),
                target_work_key: Set(intent.target_work_key.clone()),
                target_member_key: Set(intent.target_member_key.clone()),
                target_work_id: Set(String::new()),
                target_artifact_id: Set(String::new()),
                retired_work_id: Set(None),
                transferred_bindings_json: Set("[]".to_owned()),
                intent_json: Set(intent_json),
                command_digest: Set(command_digest.clone()),
                status: Set(STATUS_PREPARED.to_owned()),
                created_at_ms: Set(created_at_ms),
            };
            promotion_receipt::Entity::insert(model)
                .on_conflict(
                    OnConflict::columns([
                        promotion_receipt::Column::Workspace,
                        promotion_receipt::Column::SourceArtifactId,
                    ])
                    .do_nothing()
                    .to_owned(),
                )
                .exec_without_returning(&tx)
                .await?;
            let row = promotion_receipt::Entity::find_by_id((
                workspace.to_owned(),
                source_artifact_id.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Schema)?;
            if !same_target(
                &row,
                &intent.provider,
                &intent.target_work_key,
                &intent.target_member_key,
            ) {
                return Ok(AdmitIntent::CompetingTarget);
            }
            if row.command_digest != command_digest {
                return Ok(AdmitIntent::DigestMismatch);
            }
            match row.status.as_str() {
                STATUS_PREPARED => Ok(AdmitIntent::Prepared(row)),
                STATUS_GRAPH_COMMITTED | STATUS_COMPLETED => Ok(AdmitIntent::AlreadyCommitted(row)),
                _ => Err(Error::Schema),
            }
        }
        .await;
        store::finish(tx, result).await
    }

    async fn snapshot_existing_target_artifact(
        &self,
        library: &Library,
        member_ext: &trove_core::library::catalog::ExternalId,
    ) -> Result<(Option<String>, BTreeMap<String, String>)> {
        let catalog = library.catalog();
        let matches = catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                member_ext.clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        let [existing] = matches.entries.as_slice() else {
            return Ok((None, BTreeMap::new()));
        };
        let target_artifact_id = existing.item.id.clone();
        let space = library.space();
        let tx = self.begin().await?;
        let result = async {
            let edges =
                all_edges_from(&tx, &space, &target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut variants = BTreeMap::new();
            for edge in edges {
                if edge.visible {
                    variants.insert(edge_variant_key(&edge).to_owned(), edge.child);
                }
            }
            Ok((Some(target_artifact_id), variants))
        }
        .await;
        store::finish(tx, result).await
    }

    /// Fail-closed crash recovery when `status == STATUS_PREPARED` and `!source.summary.alive`.
    ///
    /// Executes strictly from the frozen promotion intent, proves from durable graph and
    /// trash state that *this* exact promotion retired `source_artifact_id` (rejecting any
    /// concurrent user `delete_member` on the local source, raw `ItemMutation::Delete`, or
    /// competing target promotion), and STILL completes cleanly even if the user subsequently
    /// trashed the newly promoted canonical target (never reversing or unhiding that deletion!).
    async fn recover_prepared_promotion(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        prepared_row: &promotion_receipt::Model,
        intent: &FrozenPromotionIntent,
    ) -> Result<PromotionOutcome> {
        let catalog = library.catalog();
        let space = library.space();
        let frozen_metadata = intent.parse_metadata()?;
        let frozen_scope = intent.effective_scope(&frozen_metadata)?;
        let work_ext = frozen_metadata
            .work_external_id_scoped(&intent.provider, &frozen_scope)
            .map_err(catalog_error)?;
        let member_ext = frozen_metadata
            .member_external_id_scoped(&intent.provider, &frozen_scope)
            .map_err(catalog_error)?;

        // 1. Fail closed if a concurrent user `delete_member` trashed this LOCAL source
        //    artifact or any of its frozen prior binding edges.
        let prior_hashes: Vec<String> = intent
            .prior_bindings
            .iter()
            .map(|b| b.file_hash.clone())
            .collect();
        let prior_binding_ids: BTreeSet<&str> = intent
            .prior_bindings
            .iter()
            .map(|b| b.old_binding_id.as_str())
            .collect();
        let trashed_rows = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(&prepared_row.workspace))
            .filter(entry::Column::FileHash.is_in(prior_hashes))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .all(&self.connection)
            .await?;
        for row in &trashed_rows {
            if let Ok(decoded) = decode_entry(row)
                && let Some(member) = decoded.member.as_option()
                && (member.artifact_id == prepared_row.source_artifact_id
                    || prior_binding_ids.contains(member.binding_id.as_str()))
            {
                let version = library
                    .state()
                    .await
                    .map_err(catalog_error)?
                    .applied_version;
                self.abort_prepared_intent(platform, library, prepared_row, &version)
                    .await?;
                return Err(Error::Conflict);
            }
        }

        // 2. Query live canonical Work and Artifact before opening our read transaction
        //    (avoiding concurrent SQLite pool checkout). Note that either or both may be
        //    hidden if the user trashed the promoted target after graph commit; in that
        //    case we resolve and verify them from durable graph + trash evidence below.
        let live_works = catalog
            .lookup(Some(WORK_TYPE.into()), work_ext.clone(), String::new(), 2)
            .await
            .map_err(catalog_error)?;
        let live_artifacts = catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                member_ext.clone(),
                String::new(),
                2,
            )
            .await
            .map_err(catalog_error)?;
        if live_works.entries.len() > 1 || live_artifacts.entries.len() > 1 {
            let version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            self.abort_prepared_intent(platform, library, prepared_row, &version)
                .await?;
            return Err(Error::Conflict);
        }
        let live_artifact_id = live_artifacts.entries.first().map(|e| e.item.id.clone());

        // 3. Prove inside one consistent read transaction that:
        //    - Every prior source binding & location edge was explicitly UNLINKED (`!edge.alive`),
        //      ruling out raw `ItemMutation::Delete(source_artifact_id)`.
        //    - A unique canonical target Artifact (`EXTERNAL_ID_PROPERTY == target_member_key`)
        //      and canonical target Work (`EXTERNAL_ID_PROPERTY == target_work_key`) are linked
        //      via an alive `WORK_ARTIFACT_RELATION` edge (live OR hidden by a post-promotion
        //      user `delete_member`).
        //    - Every prior source binding was transferred to `target_artifact` (with canonical
        //      file claim key matching `member_ext + target_variant_key`, and either still live
        //      OR hidden by an active `recently_deleted` record for `target_member_key`) OR
        //      cleanly deduplicated against a pre-existing identical-byte variant captured in
        //      `intent.prior_target_variants`.
        //    - Every prior source location is linked (`edge.alive`) to `target_artifact`.
        struct RecoveredGraphProof {
            target_work_id: String,
            target_artifact_id: String,
            target_work_alive: bool,
            retired_work_id: Option<String>,
            transferred_bindings: Vec<TransferredBinding>,
        }
        let tx = self.begin().await?;
        let proof_result: Result<Option<RecoveredGraphProof>> = async {
            // Confirm every prior binding & location edge on `source_artifact_id` was
            // explicitly unlinked (never raw Delete).
            for prior in &intent.prior_bindings {
                let old_edge = publication_edge(&tx, &space, &prior.old_binding_id)
                    .await
                    .map_err(item_error)?;
                if old_edge.is_some_and(|edge| edge.alive) {
                    return Ok(None);
                }
            }
            for prior_loc in &intent.prior_locations {
                let old_edge = publication_edge(&tx, &space, &prior_loc.old_edge_id)
                    .await
                    .map_err(item_error)?;
                if old_edge.is_some_and(|edge| edge.alive) {
                    return Ok(None);
                }
            }

            // Collect active post-promotion trash evidence for `intent.target_member_key`.
            let target_trash_rows = entry::Entity::find()
                .filter(entry::Column::Workspace.eq(&prepared_row.workspace))
                .filter(entry::Column::SourceMemberKey.eq(&intent.target_member_key))
                .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                .all(&tx)
                .await?;
            let mut trashed_target_bindings: BTreeSet<(String, String, String, String)> =
                BTreeSet::new();
            for row in &target_trash_rows {
                if let Ok(decoded) = decode_entry(row)
                    && let Some(member) = decoded.member.as_option()
                {
                    trashed_target_bindings.insert((
                        member.work_id.clone(),
                        member.artifact_id.clone(),
                        member.binding_id.clone(),
                        member.file_id.clone(),
                    ));
                }
            }

            // Resolve the unique canonical `target_artifact_id` (live or post-promotion trashed).
            let mut candidate_artifacts: BTreeSet<String> = BTreeSet::new();
            if let Some(id) = live_artifact_id {
                candidate_artifacts.insert(id);
            } else {
                for prior in &intent.prior_bindings {
                    let expected_file_key =
                        identity::file_external_id(&member_ext, &prior.target_variant_key)
                            .and_then(|ext| ext.key())
                            .map_err(catalog_error)?;
                    let Some(file_item) = publication_item(&tx, &space, &prior.file_id)
                        .await
                        .map_err(item_error)?
                    else {
                        continue;
                    };
                    if file_item
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                        != Some(expected_file_key.as_str())
                    {
                        continue;
                    }
                    let incoming =
                        all_edges_to(&tx, &space, &prior.file_id, ARTIFACT_FILE_RELATION).await?;
                    for edge in incoming {
                        if edge.parent == prepared_row.source_artifact_id
                            || edge_variant_key(&edge) != prior.target_variant_key
                        {
                            continue;
                        }
                        if let Some(parent_item) = publication_item(&tx, &space, &edge.parent)
                            .await
                            .map_err(item_error)?
                            && parent_item
                                .summary
                                .types
                                .iter()
                                .any(|ty| ty == ARTIFACT_TYPE)
                            && parent_item
                                .properties
                                .get(EXTERNAL_ID_PROPERTY)
                                .and_then(serde_json::Value::as_str)
                                == Some(intent.target_member_key.as_str())
                        {
                            candidate_artifacts.insert(edge.parent);
                        }
                    }
                }
                if candidate_artifacts.is_empty()
                    && let Some(prior_target_id) = intent.prior_target_artifact_id.as_deref()
                    && let Some(item) = publication_item(&tx, &space, prior_target_id)
                        .await
                        .map_err(item_error)?
                    && item.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
                    && item
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                        == Some(intent.target_member_key.as_str())
                {
                    candidate_artifacts.insert(prior_target_id.to_owned());
                }
            }
            if candidate_artifacts.len() != 1 {
                return Ok(None);
            }
            let target_artifact_id = candidate_artifacts.into_iter().next().unwrap();
            if target_artifact_id == prepared_row.source_artifact_id {
                return Ok(None);
            }

            // Resolve the unique canonical `target_work_id` linked to `target_artifact_id`.
            let parent_work_edges =
                all_edges_to(&tx, &space, &target_artifact_id, WORK_ARTIFACT_RELATION).await?;
            let mut candidate_works: BTreeMap<String, bool> = BTreeMap::new();
            for edge in parent_work_edges {
                if !edge.alive {
                    continue;
                }
                if let Some(work_item) = publication_item(&tx, &space, &edge.parent)
                    .await
                    .map_err(item_error)?
                    && work_item.summary.types.iter().any(|ty| ty == WORK_TYPE)
                    && work_item
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                        == Some(intent.target_work_key.as_str())
                {
                    candidate_works.insert(edge.parent, work_item.summary.alive);
                }
            }
            if candidate_works.len() != 1 {
                return Ok(None);
            }
            let (target_work_id, target_work_alive) = candidate_works.into_iter().next().unwrap();
            if intent
                .retained_work_id
                .as_deref()
                .is_some_and(|rid| rid != target_work_id)
            {
                return Ok(None);
            }

            // Confirm every prior location item is now linked (`edge.alive`) to `target_artifact_id`.
            let target_loc_ids: BTreeSet<String> =
                all_edges_from(&tx, &space, &target_artifact_id, LOCATED_AT_RELATION)
                    .await?
                    .into_iter()
                    .filter(|edge| edge.alive)
                    .map(|edge| edge.child)
                    .collect();
            for prior_loc in &intent.prior_locations {
                if !target_loc_ids.contains(&prior_loc.location_id) {
                    return Ok(None);
                }
            }

            // Inspect target artifact representations (either live visible OR hidden via
            // post-promotion user `delete_member`).
            let target_rep_edges =
                all_edges_from(&tx, &space, &target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut target_by_variant: BTreeMap<String, ItemEdge> = BTreeMap::new();
            for edge in target_rep_edges {
                let is_trashed_target = !edge.alive
                    && trashed_target_bindings.contains(&(
                        target_work_id.clone(),
                        target_artifact_id.clone(),
                        edge.id.clone(),
                        edge.child.clone(),
                    ));
                if edge.visible || is_trashed_target {
                    let variant = edge_variant_key(&edge).to_owned();
                    // Prefer a live visible edge if both exist; otherwise record the trashed one.
                    match target_by_variant.get(&variant) {
                        Some(existing) if existing.visible => {}
                        _ => {
                            target_by_variant.insert(variant, edge);
                        }
                    }
                }
            }

            let mut transferred = Vec::new();
            for prior in &intent.prior_bindings {
                let Some(target_edge) = target_by_variant.get(&prior.target_variant_key) else {
                    return Ok(None);
                };
                let Some(target_file) = publication_item(&tx, &space, &target_edge.child)
                    .await
                    .map_err(item_error)?
                else {
                    return Ok(None);
                };
                if !target_file.summary.alive
                    || target_file.summary.kind != ItemContentKind::File
                    || target_file
                        .summary
                        .file
                        .as_ref()
                        .is_none_or(|f| f.hash != prior.file_hash || f.size != prior.file_size)
                {
                    return Ok(None);
                }
                let expected_file_key =
                    identity::file_external_id(&member_ext, &prior.target_variant_key)
                        .and_then(|ext| ext.key())
                        .map_err(catalog_error)?;
                if target_edge.child == prior.file_id {
                    if target_file
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                        != Some(expected_file_key.as_str())
                    {
                        return Ok(None);
                    }
                    transferred.push(TransferredBinding {
                        file_id: prior.file_id.clone(),
                        file_hash: prior.file_hash.clone(),
                        file_size: prior.file_size,
                        old_artifact_id: prepared_row.source_artifact_id.clone(),
                        old_binding_id: prior.old_binding_id.clone(),
                        old_work_id: intent.old_work_id.clone(),
                        old_source_member_key: intent.old_source_member_key.clone(),
                        variant_key: prior.target_variant_key.clone(),
                        source_variant_key: (prior.source_variant_key != prior.target_variant_key)
                            .then(|| prior.source_variant_key.clone()),
                        target_artifact_id: target_artifact_id.clone(),
                        target_binding_id: Some(target_edge.id.clone()),
                    });
                } else {
                    // Branch 3 exact-byte deduplication: valid ONLY when the target artifact
                    // already existed with this exact variant File before our promotion began,
                    // and our retired local File was not claimed by any other live artifact.
                    let matches_prior_target = intent.prior_target_artifact_id.as_deref()
                        == Some(target_artifact_id.as_str())
                        && intent
                            .prior_target_variants
                            .get(&prior.target_variant_key)
                            .map(String::as_str)
                            == Some(target_edge.child.as_str());
                    if !matches_prior_target {
                        return Ok(None);
                    }
                    let incoming =
                        all_edges_to(&tx, &space, &prior.file_id, ARTIFACT_FILE_RELATION).await?;
                    if incoming.iter().any(|edge| edge.visible) {
                        return Ok(None);
                    }
                }
            }

            let retired_work_id = if let Some(old_work_id) = intent.old_work_id.as_deref()
                && old_work_id != target_work_id
            {
                let old_work = publication_item(&tx, &space, old_work_id)
                    .await
                    .map_err(item_error)?;
                old_work
                    .is_some_and(|item| !item.summary.alive)
                    .then(|| old_work_id.to_owned())
            } else {
                None
            };

            Ok(Some(RecoveredGraphProof {
                target_work_id,
                target_artifact_id,
                target_work_alive,
                retired_work_id,
                transferred_bindings: transferred,
            }))
        }
        .await;

        let Some(RecoveredGraphProof {
            target_work_id,
            target_artifact_id,
            target_work_alive,
            retired_work_id,
            transferred_bindings,
        }) = store::finish(tx, proof_result).await?
        else {
            let version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            self.abort_prepared_intent(platform, library, prepared_row, &version)
                .await?;
            return Err(Error::Conflict);
        };

        // Ensure any work_body document is finalized idempotently strictly from the
        // frozen intent payload, ONLY when the target Work is still live (never unhiding
        // or mutating a target Work that the user subsequently trashed).
        if target_work_alive {
            let post_version = library
                .state()
                .await
                .map_err(catalog_error)?
                .applied_version;
            catalog
                .finalize_publication_body_scoped(
                    &intent.provider,
                    frozen_scope.as_str(),
                    &frozen_metadata,
                    Some(&target_work_id),
                    None,
                    &post_version,
                )
                .await
                .map_err(catalog_error)?;
        }

        let receipt = self
            .record_promotion_graph_committed(
                prepared_row,
                &target_work_id,
                &target_artifact_id,
                retired_work_id.as_deref(),
                &transferred_bindings,
            )
            .await?;
        self.finalize_promotion_receipt(&receipt).await?;
        self.replay_committed_receipt(&receipt).await
    }

    async fn replay_committed_receipt(
        &self,
        receipt: &promotion_receipt::Model,
    ) -> Result<PromotionOutcome> {
        let bindings: Vec<TransferredBinding> =
            serde_json::from_str(&receipt.transferred_bindings_json).map_err(|_| Error::Schema)?;
        let mut retired_binding_edge_ids: Vec<String> = bindings
            .into_iter()
            .map(|binding| binding.old_binding_id)
            .collect();
        retired_binding_edge_ids.sort();
        retired_binding_edge_ids.dedup();
        Ok(PromotionOutcome::MergedIntoExisting {
            work_id: receipt.target_work_id.clone(),
            artifact_id: receipt.target_artifact_id.clone(),
            retired_artifact_id: receipt.source_artifact_id.clone(),
            retired_work_id: receipt.retired_work_id.clone(),
            retired_binding_edge_ids,
            created_binding_edge_ids: Vec::new(),
            added_variants: Vec::new(),
            added_locations: 0,
        })
    }

    async fn abort_prepared_intent(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        prepared_row: &promotion_receipt::Model,
        expected_version: &weft_core::items::ItemVersion,
    ) -> Result<()> {
        let space = library.space();
        let tx = self.begin().await?;
        let result = Box::pin(async {
            // Read the durable unhide flag under the same fence as compensation.
            // An error must leave the prepared intent available for recovery.
            let current = promotion_receipt::Entity::find_by_id((
                prepared_row.workspace.clone(),
                prepared_row.source_artifact_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Conflict)?;
            if current.status != STATUS_PREPARED
                || current.command_digest != prepared_row.command_digest
            {
                return Err(Error::Conflict);
            }
            let intent = decode_frozen_intent(&current)?;
            let mut committed = None;
            if intent.unhid_retained_work {
                let work_id = intent.retained_work_id.ok_or(Error::Schema)?;
                publication_state(&tx, &space).await.map_err(item_error)?;
                let artifacts =
                    all_edges_from(&tx, &space, &work_id, WORK_ARTIFACT_RELATION).await?;
                if !artifacts.iter().any(|edge| edge.visible) {
                    let command =
                        format!("trove:catalog:promote-rehide-work:{}", uuid::Uuid::now_v7());
                    let changes = [ItemMutation::SetManagedItemHidden {
                        item: ItemRef::Id(work_id.clone()),
                        tag: work_id,
                        hidden: true,
                    }];
                    let (applied, updates) = platform
                        .item_mutate_for_publish(&tx, &space, &command, expected_version, &changes)
                        .await
                        .map_err(item_error)?;
                    if !applied.receipt.applied || !applied.receipt.durable {
                        return Err(Error::Schema);
                    }
                    committed = Some(updates);
                }
            }
            let deleted = promotion_receipt::Entity::delete_by_id((
                current.workspace,
                current.source_artifact_id,
            ))
            .filter(promotion_receipt::Column::Status.eq(STATUS_PREPARED))
            .filter(promotion_receipt::Column::CommandDigest.eq(current.command_digest))
            .exec(&tx)
            .await?;
            if deleted.rows_affected != 1 {
                return Err(Error::Conflict);
            }
            Ok(committed)
        })
        .await;
        if let Some(committed) = store::finish(tx, result).await? {
            platform.publish_committed_items(&space, committed);
        }
        Ok(())
    }

    async fn inspect_source_for_promotion(
        &self,
        library: &Library,
        source: &Item,
        inspected: &LocalPromotionSource,
        request: &LocalPromotion<'_>,
        metadata: &PublicationMetadata,
        target_member_key: &str,
    ) -> Result<SourceInspection> {
        if source.summary.kind != ItemContentKind::Metadata
            || !source.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
        {
            return Ok(SourceInspection::Conflict(
                "promotion source must be a live trove:artifact".into(),
            ));
        }
        let resolved_variants = if inspected.representations.is_empty() {
            BTreeMap::new()
        } else {
            let resolved = match inspected.resolve_variants(metadata) {
                Ok(bindings) => bindings,
                Err(error) => {
                    return Ok(SourceInspection::Conflict(
                        error
                            .message
                            .unwrap_or_else(|| "invalid promotion variant mapping".into()),
                    ));
                }
            };
            resolved
                .into_iter()
                .map(|binding| (binding.source_binding_edge_id.clone(), binding))
                .collect::<BTreeMap<_, _>>()
        };

        let space = library.space();
        let tx = self.begin().await?;
        let result = async {
            // Check EVERY resulting target variant (e.g. local `original` -> target `4k`)
            // against active deletion suppressions BEFORE admitting any intent or mutation.
            for resolved in resolved_variants.values() {
                if ManagementStore::recently_deleted_excludes_variant_in_transaction(
                    &tx,
                    request.workspace_id,
                    target_member_key,
                    &resolved.target_variant_key,
                )
                .await?
                {
                    return Ok(SourceInspection::SuppressedByDeletion);
                }
            }

            let rep_edges = all_edges_from(
                &tx,
                &space,
                request.source_artifact_id,
                ARTIFACT_FILE_RELATION,
            )
            .await?;
            let mut reps = Vec::new();
            let mut retained_source_bindings = BTreeSet::new();
            for edge in &rep_edges {
                if !edge.alive {
                    // Record every hidden/deleted binding edge on this local artifact so
                    // `Catalog::promote_local_member` blocks retiring the shell cleanly.
                    retained_source_bindings.insert(edge.id.clone());
                    continue;
                }
                if !edge.visible {
                    continue;
                }
                let source_variant_key = edge_variant_key(edge).to_owned();
                let target_variant_key = match resolved_variants.get(&edge.id) {
                    Some(binding) => binding.target_variant_key.clone(),
                    None => {
                        return Ok(SourceInspection::Conflict(
                            "promotion source representation changed during inspection".into(),
                        ));
                    }
                };
                if ManagementStore::recently_deleted_excludes_variant_in_transaction(
                    &tx,
                    request.workspace_id,
                    target_member_key,
                    &target_variant_key,
                )
                .await?
                {
                    return Ok(SourceInspection::SuppressedByDeletion);
                }
                let Some(file_item) = publication_item(&tx, &space, &edge.child)
                    .await
                    .map_err(item_error)?
                else {
                    return Ok(SourceInspection::Conflict(
                        "source representation file is missing".into(),
                    ));
                };
                let Some(file) = file_item.summary.file else {
                    return Ok(SourceInspection::Conflict(
                        "source representation target is not a File item".into(),
                    ));
                };
                reps.push(FrozenSourceBinding {
                    old_binding_id: edge.id.clone(),
                    file_id: edge.child.clone(),
                    file_hash: file.hash,
                    file_size: file.size,
                    source_variant_key,
                    target_variant_key,
                });
            }
            if reps.is_empty() && retained_source_bindings.is_empty() {
                return Ok(SourceInspection::Conflict(
                    "promotion source artifact has no file representation".into(),
                ));
            }
            reps.sort_by(|a, b| a.old_binding_id.cmp(&b.old_binding_id));

            let mut locations: Vec<FrozenSourceLocation> =
                all_edges_from(&tx, &space, request.source_artifact_id, LOCATED_AT_RELATION)
                    .await?
                    .into_iter()
                    .filter(|edge| edge.alive && edge.visible)
                    .map(|edge| FrozenSourceLocation {
                        old_edge_id: edge.id,
                        location_id: edge.child,
                    })
                    .collect();
            locations.sort_by(|a, b| a.old_edge_id.cmp(&b.old_edge_id));

            let parent_edges = all_edges_to(
                &tx,
                &space,
                request.source_artifact_id,
                WORK_ARTIFACT_RELATION,
            )
            .await?;
            let mut old_work_id = inspected.work_id.clone();
            let mut block_work_retirement = false;
            for parent_edge in &parent_edges {
                if !parent_edge.alive {
                    continue;
                }
                if old_work_id.is_none() {
                    old_work_id = Some(parent_edge.parent.clone());
                }
                // If the local Work still owns any hidden/trashed sibling artifact or
                // retained recently-deleted entry, keep the local Work alive via
                // `PromotionRequest.block_work_retirement`.
                let siblings =
                    all_edges_from(&tx, &space, &parent_edge.parent, WORK_ARTIFACT_RELATION)
                        .await?;
                for sib in &siblings {
                    if sib.child == request.source_artifact_id {
                        continue;
                    }
                    // Sibling artifacts already promoted via a durable receipt are retired
                    // by promotion (not trashed/hidden in `recently_deleted`), so they must
                    // NOT block retiring the old source Work once the final artifact moves.
                    let sib_promoted = promotion_receipt::Entity::find_by_id((
                        request.workspace_id.to_owned(),
                        sib.child.clone(),
                    ))
                    .one(&tx)
                    .await?
                    .is_some_and(|r| {
                        matches!(r.status.as_str(), STATUS_GRAPH_COMMITTED | STATUS_COMPLETED)
                    });
                    if sib_promoted {
                        continue;
                    }
                    if !sib.alive {
                        block_work_retirement = true;
                        break;
                    }
                    let sib_item = publication_item(&tx, &space, &sib.child)
                        .await
                        .map_err(item_error)?;
                    if !sib_item.is_some_and(|item| item.summary.alive) {
                        block_work_retirement = true;
                        break;
                    }
                }
                if !block_work_retirement
                    && let Some(work_item) = publication_item(&tx, &space, &parent_edge.parent)
                        .await
                        .map_err(item_error)?
                    && let Some(src_work_key) = work_item
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                {
                    let has_retained_entry = entry::Entity::find()
                        .select_only()
                        .column(entry::Column::TrashId)
                        .filter(entry::Column::Workspace.eq(request.workspace_id))
                        .filter(entry::Column::SourceWorkKey.eq(src_work_key))
                        .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                        .into_tuple::<String>()
                        .one(&tx)
                        .await?
                        .is_some();
                    if has_retained_entry {
                        block_work_retirement = true;
                    }
                }
            }

            let old_source_member_key = source
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);

            Ok(SourceInspection::Ready {
                reps,
                locations,
                old_work_id,
                old_source_member_key,
                block_work_retirement,
                retained_source_bindings,
            })
        }
        .await;
        store::finish(tx, result).await
    }

    async fn find_retained_canonical_work(
        &self,
        library: &Library,
        workspace_id: &str,
        target_work_key: &str,
    ) -> Result<Option<Item>> {
        let Some(row) = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(workspace_id))
            .filter(entry::Column::SourceWorkKey.eq(target_work_key))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .order_by_asc(entry::Column::TrashId)
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let work_id = decode_entry(&row)?
            .member
            .into_option()
            .ok_or(Error::Schema)?
            .work_id;
        let work = library.get(work_id).await.map_err(catalog_error)?;
        Ok(Some(work))
    }

    #[allow(clippy::too_many_arguments)]
    async fn collect_transferred_bindings(
        &self,
        library: &Library,
        source_artifact_id: &str,
        old_work_id: Option<&str>,
        old_source_member_key: Option<&str>,
        source_reps: &[FrozenSourceBinding],
        target_artifact_id: &str,
        retired_binding_edge_ids: &[String],
        created_binding_edge_ids: &[String],
    ) -> Result<Vec<TransferredBinding>> {
        let retired_set: BTreeSet<&str> = retired_binding_edge_ids
            .iter()
            .map(String::as_str)
            .collect();
        let created_set: BTreeSet<&str> = created_binding_edge_ids
            .iter()
            .map(String::as_str)
            .collect();
        let space = library.space();
        let tx = self.begin().await?;
        let result = async {
            let target_edges =
                all_edges_from(&tx, &space, target_artifact_id, ARTIFACT_FILE_RELATION).await?;
            let mut target_by_file: BTreeMap<String, String> = BTreeMap::new();
            for edge in target_edges {
                if edge.visible
                    && (created_set.is_empty() || created_set.contains(edge.id.as_str()))
                {
                    target_by_file.insert(edge.child, edge.id);
                }
            }
            let mut transferred = Vec::new();
            for rep in source_reps {
                if !retired_set.is_empty() && !retired_set.contains(rep.old_binding_id.as_str()) {
                    continue;
                }
                let Some(target_binding_id) = target_by_file.get(&rep.file_id) else {
                    // Branch 3 deduplication kept the target's existing File item instead of
                    // transferring this local File item.
                    continue;
                };
                transferred.push(TransferredBinding {
                    file_id: rep.file_id.clone(),
                    file_hash: rep.file_hash.clone(),
                    file_size: rep.file_size,
                    old_artifact_id: source_artifact_id.to_owned(),
                    old_binding_id: rep.old_binding_id.clone(),
                    old_work_id: old_work_id.map(str::to_owned),
                    old_source_member_key: old_source_member_key.map(str::to_owned),
                    variant_key: rep.target_variant_key.clone(),
                    source_variant_key: (rep.source_variant_key != rep.target_variant_key)
                        .then(|| rep.source_variant_key.clone()),
                    target_artifact_id: target_artifact_id.to_owned(),
                    target_binding_id: Some(target_binding_id.clone()),
                });
            }
            Ok(transferred)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn record_promotion_graph_committed(
        &self,
        prepared_row: &promotion_receipt::Model,
        target_work_id: &str,
        target_artifact_id: &str,
        retired_work_id: Option<&str>,
        transferred_bindings: &[TransferredBinding],
    ) -> Result<promotion_receipt::Model> {
        let transferred_bindings_json =
            serde_json::to_string(transferred_bindings).map_err(|_| Error::Schema)?;
        let tx = self.begin().await?;
        let result = async {
            let current = promotion_receipt::Entity::find_by_id((
                prepared_row.workspace.clone(),
                prepared_row.source_artifact_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::Schema)?;
            if current.command_digest != prepared_row.command_digest {
                return Err(Error::Conflict);
            }
            if matches!(
                current.status.as_str(),
                STATUS_GRAPH_COMMITTED | STATUS_COMPLETED
            ) {
                return Ok(current);
            }
            if current.status != STATUS_PREPARED {
                return Err(Error::Schema);
            }
            let mut active: promotion_receipt::ActiveModel = current.into();
            active.target_work_id = Set(target_work_id.to_owned());
            active.target_artifact_id = Set(target_artifact_id.to_owned());
            active.retired_work_id = Set(retired_work_id.map(str::to_owned));
            active.transferred_bindings_json = Set(transferred_bindings_json);
            active.status = Set(STATUS_GRAPH_COMMITTED.to_owned());
            active.update(&tx).await.map_err(Error::from)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn finalize_promotion_receipt(&self, receipt: &promotion_receipt::Model) -> Result<()> {
        let bindings: Vec<TransferredBinding> =
            serde_json::from_str(&receipt.transferred_bindings_json).map_err(|_| Error::Schema)?;
        let tx = self.begin().await?;
        let result = async {
            for binding in &bindings {
                let new_owner = LogicalFileOwner {
                    source_provider: receipt.provider.clone(),
                    work_key: receipt.target_work_key.clone(),
                    member_key: receipt.target_member_key.clone(),
                    variant_key: binding.variant_key.clone(),
                };
                ManagementStore::transfer_file_ownership_in_transaction(
                    &tx,
                    &receipt.workspace,
                    &binding.file_id,
                    &new_owner,
                )
                .await?;
            }
            if let Some(current) = promotion_receipt::Entity::find_by_id((
                receipt.workspace.clone(),
                receipt.source_artifact_id.clone(),
            ))
            .one(&tx)
            .await?
                && current.status == STATUS_GRAPH_COMMITTED
            {
                let mut active: promotion_receipt::ActiveModel = current.into();
                active.status = Set(STATUS_COMPLETED.to_owned());
                active.update(&tx).await?;
            }
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    /// Inspect a persisted promotion receipt (primarily for diagnostics and crash-recovery tests).
    #[cfg(test)]
    pub(crate) async fn promotion_receipt_status(
        &self,
        workspace: &str,
        source_artifact_id: &str,
    ) -> Result<Option<String>> {
        Ok(promotion_receipt::Entity::find_by_id((
            workspace.to_owned(),
            source_artifact_id.to_owned(),
        ))
        .one(&self.connection)
        .await?
        .map(|row| row.status))
    }

    #[cfg(test)]
    pub(crate) async fn set_promotion_receipt_status_for_test(
        &self,
        workspace: &str,
        source_artifact_id: &str,
        status: &str,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            let row = promotion_receipt::Entity::find_by_id((
                workspace.to_owned(),
                source_artifact_id.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
            let mut active: promotion_receipt::ActiveModel = row.into();
            active.status = Set(status.to_owned());
            active.update(&tx).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }
}

/// Load exact `TransferredBinding` records for `(workspace, target_artifact_id, file_id, file)`
/// so deletion and reclamation recognize retired local edges belonging to a promoted File.
/// Also recognizes graph-verified post-commit `STATUS_PREPARED` intents (where the local source
/// artifact and its prior binding were already retired in the graph and the target artifact holds
/// `target_member_key`), so trashing a promoted target right after a crash before `graph_committed`
/// still hides any retired local source edges cleanly.
pub(super) async fn transferred_bindings_for_target_in_transaction(
    tx: &DatabaseTransaction,
    workspace: &str,
    target_artifact_id: &str,
    file_id: &str,
    file: &ItemFile,
) -> Result<Vec<TransferredBinding>> {
    let rows = promotion_receipt::Entity::find()
        .filter(promotion_receipt::Column::Workspace.eq(workspace))
        .filter(promotion_receipt::Column::TargetArtifactId.eq(target_artifact_id))
        .filter(promotion_receipt::Column::Status.is_in([STATUS_GRAPH_COMMITTED, STATUS_COMPLETED]))
        .all(tx)
        .await?;
    let mut matches = Vec::new();
    for row in rows {
        let bindings: Vec<TransferredBinding> =
            serde_json::from_str(&row.transferred_bindings_json).map_err(|_| Error::Schema)?;
        for binding in bindings {
            if binding.file_id == file_id
                && binding.file_hash == file.hash
                && binding.file_size == file.size
                && binding.target_artifact_id == target_artifact_id
            {
                matches.push(binding);
            }
        }
    }
    if matches.is_empty() {
        let prepared_rows = promotion_receipt::Entity::find()
            .filter(promotion_receipt::Column::Workspace.eq(workspace))
            .filter(promotion_receipt::Column::Status.eq(STATUS_PREPARED))
            .all(tx)
            .await?;
        if !prepared_rows.is_empty() {
            let space = ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace.to_owned(),
            };
            let target_item = publication_item(tx, &space, target_artifact_id)
                .await
                .map_err(item_error)?;
            let target_key = target_item
                .as_ref()
                .and_then(|item| item.properties.get(EXTERNAL_ID_PROPERTY))
                .and_then(serde_json::Value::as_str);
            if let Some(target_key) = target_key {
                for row in prepared_rows {
                    if row.target_member_key != target_key {
                        continue;
                    }
                    let Ok(intent) = decode_frozen_intent(&row) else {
                        continue;
                    };
                    let source_retired = publication_item(tx, &space, &row.source_artifact_id)
                        .await
                        .map_err(item_error)?
                        .is_some_and(|item| !item.summary.alive);
                    if !source_retired {
                        continue;
                    }
                    for prior in &intent.prior_bindings {
                        if prior.file_id != file_id
                            || prior.file_hash != file.hash
                            || prior.file_size != file.size
                        {
                            continue;
                        }
                        let old_unlinked = publication_edge(tx, &space, &prior.old_binding_id)
                            .await
                            .map_err(item_error)?
                            .is_some_and(|edge| !edge.alive);
                        if old_unlinked {
                            matches.push(TransferredBinding {
                                file_id: prior.file_id.clone(),
                                file_hash: prior.file_hash.clone(),
                                file_size: prior.file_size,
                                old_artifact_id: row.source_artifact_id.clone(),
                                old_binding_id: prior.old_binding_id.clone(),
                                old_work_id: intent.old_work_id.clone(),
                                old_source_member_key: intent.old_source_member_key.clone(),
                                variant_key: prior.target_variant_key.clone(),
                                source_variant_key: (prior.source_variant_key
                                    != prior.target_variant_key)
                                    .then(|| prior.source_variant_key.clone()),
                                target_artifact_id: target_artifact_id.to_owned(),
                                target_binding_id: None,
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(matches)
}

async fn all_edges_from(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    parent: &str,
    relation: &str,
) -> Result<Vec<ItemEdge>> {
    let mut edges: Vec<ItemEdge> = Vec::new();
    loop {
        let after = edges.last().map(|edge| edge.id.as_str());
        let mut page = publication_edges_from(tx, space, parent, relation, after, store::MAX_PAGE)
            .await
            .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        edges.append(&mut page);
        if !full {
            return Ok(edges);
        }
    }
}

async fn all_edges_to(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child: &str,
    relation: &str,
) -> Result<Vec<ItemEdge>> {
    let mut edges: Vec<ItemEdge> = Vec::new();
    loop {
        let after = edges.last().map(|edge| edge.id.as_str());
        let mut page = publication_edges_to(tx, space, child, relation, after, store::MAX_PAGE)
            .await
            .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        edges.append(&mut page);
        if !full {
            return Ok(edges);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recently_deleted::schema::file_owner;
    use std::sync::Arc;
    use trove_core::library::{
        ItemOrderTarget,
        catalog::{
            Record,
            facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, SOURCE_PROVIDER, VARIANT_KEY},
            identity::{LocalMemberIdentity, LocalPromotionEvidence},
            projection::PublishedFile,
            record_mutation,
        },
        views::presets::DATE_TYPE_VIEW,
    };
    use weft_core::{
        CancellationToken,
        files::FileStore,
        lan::{LanConfig, serve_lan_service},
        managed_files::ManagedFiles,
        peer::{PeerScope, PeerService, RouteConfig, RouteSession},
        rpc::{Handler, configured_service, router},
        service::Owner,
    };
    use weft_storage::pairings::{PairingRecord, PairingRoute};

    struct LocalShell {
        work_id: String,
        artifact_id: String,
        binding_id: String,
        file_id: String,
        file: ItemFile,
    }

    async fn create_local_shell(
        dir: &std::path::Path,
        files: &ManagedFiles,
        library: &Library,
        name: &str,
        bytes: &[u8],
    ) -> LocalShell {
        let path = dir.join(format!("{}-{name}", uuid::Uuid::now_v7()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = files.import_file(&path).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        };
        let local = LocalMemberIdentity::new_v7(LocalPromotionEvidence {
            original_name: Some(name.into()),
            ..Default::default()
        })
        .unwrap();
        let local_member_ext = local.external_id().unwrap();
        let local_work_ext = local.work_external_id().unwrap();
        let local_file_ext = identity::file_external_id(&local_member_ext, "original").unwrap();
        let created = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![
                    record_mutation(
                        "work".into(),
                        Record {
                            type_id: WORK_TYPE.into(),
                            title: format!("Local {name}"),
                            external_id: Some(local_work_ext),
                            properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                        },
                    )
                    .unwrap(),
                    record_mutation(
                        "artifact".into(),
                        Record {
                            type_id: ARTIFACT_TYPE.into(),
                            title: name.into(),
                            external_id: Some(local_member_ext),
                            properties: [
                                (SOURCE_PROVIDER.into(), "local".into()),
                                (MEDIA_KIND.into(), "video".into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                            ]
                            .into(),
                        },
                    )
                    .unwrap(),
                    ItemMutation::Create {
                        temp_id: "file".into(),
                        kind: ItemContentKind::File,
                        types: vec![
                            trove_core::library::catalog::CATALOG_TYPE.into(),
                            trove_core::library::catalog::FILE_TYPE.into(),
                        ],
                        title: name.into(),
                        properties: [(
                            EXTERNAL_ID_PROPERTY.into(),
                            local_file_ext.key().unwrap().into(),
                        )]
                        .into(),
                        file: Some(file.clone()),
                    },
                    ItemMutation::Link {
                        temp_id: "wa".into(),
                        parent: ItemRef::Temp("work".into()),
                        child: ItemRef::Temp("artifact".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "rep".into(),
                        parent: ItemRef::Temp("artifact".into()),
                        child: ItemRef::Temp("file".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: name.into(),
                        properties: [
                            (VARIANT_KEY.into(), "original".into()),
                            (IS_PREFERRED.into(), true.into()),
                            (MEDIA_KIND.into(), "video".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        LocalShell {
            work_id: created.created_items["work"].clone(),
            artifact_id: created.created_items["artifact"].clone(),
            binding_id: created.created_edges["rep"].clone(),
            file_id: created.created_items["file"].clone(),
            file,
        }
    }

    fn canonical_meta_bytes(work_val: &str, media_val: &str, title: &str, name: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": work_val }, "title": title },
            "media": { "external_id": { "namespace": "trove.alpha", "value": media_val }, "name": name, "kind": "video", "mime": "video/mp4" }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn promotion_receipt_crash_recovery_from_graph_committed_finishes_to_completed() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("promo-crash.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-crash-ws";
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "clip.mp4",
            b"crash-recovery-bytes",
        )
        .await;
        let meta = canonical_meta_bytes("post:crash", "media:crash", "Canonical Clip", "clip.mp4");

        let outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id,
            artifact_id,
            retired_binding_edge_ids,
            ..
        } = outcome
        else {
            panic!("expected CreatedCanonical, got {outcome:?}");
        };
        assert_eq!(retired_binding_edge_ids.len(), 1);
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );

        // Simulate crash between graph commit and finalization by rolling receipt back to `graph_committed`.
        store
            .set_promotion_receipt_status_for_test(
                workspace,
                &shell.artifact_id,
                STATUS_GRAPH_COMMITTED,
            )
            .await
            .unwrap();
        let version_before = library.state().await.unwrap().applied_version;
        let recovered = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            recovered,
            PromotionOutcome::MergedIntoExisting {
                work_id,
                artifact_id,
                retired_artifact_id: shell.artifact_id.clone(),
                retired_work_id: Some(shell.work_id),
                retired_binding_edge_ids,
                created_binding_edge_ids: Vec::new(),
                added_variants: Vec::new(),
                added_locations: 0,
            }
        );
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        assert_eq!(
            library.state().await.unwrap().applied_version,
            version_before
        );

        // Retrying the same source artifact against a DIFFERENT canonical target conflicts cleanly.
        let other_meta = canonical_meta_bytes("post:other", "media:other", "Other", "other.mp4");
        let conflict = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &other_meta,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(conflict, PromotionOutcome::Conflict { .. }));

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn two_phase_post_graph_commit_crash_recovers_uuids_and_transfers_file_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-post-commit-crash.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-post-commit-ws";
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "post-commit.mp4",
            b"post-graph-commit-crash-bytes",
        )
        .await;
        let meta_bytes = canonical_meta_bytes(
            "post:post-commit",
            "media:post-commit",
            "Post Commit Work",
            "post-commit.mp4",
        );
        let meta = PublicationMetadata::parse(&meta_bytes).unwrap();

        // Inject a crash IMMEDIATELY AFTER `Catalog::promote_local_member` commits to the graph,
        // leaving the receipt stuck at `STATUS_PREPARED` and `file_owner` untransferred.
        let crashed = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
                PromotionCrashPoint::AfterGraphCommit,
            )
            .await;
        assert!(crashed.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );
        assert!(
            !library
                .get(shell.artifact_id.clone())
                .await
                .unwrap()
                .summary
                .alive,
            "graph commit already retired local source artifact"
        );
        assert!(
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&store.connection)
                .await
                .unwrap()
                .is_none(),
            "ownership transfer had not yet finalized before the crash"
        );

        // Retrying against a DIFFERENT target while stuck at `STATUS_PREPARED` MUST reject.
        let competing =
            canonical_meta_bytes("post:competing", "media:competing", "Competing", "c.mp4");
        let rejected = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &competing,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(rejected, PromotionOutcome::Conflict { .. }));

        // Retrying the exact original promotion proves retirement, recovers canonical UUIDs
        // without mutating the graph twice, and transfers `trove_management_file_owner`!
        let version_after_crash = library.state().await.unwrap().applied_version;
        let recovered = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::MergedIntoExisting {
            work_id,
            artifact_id,
            retired_artifact_id,
            retired_work_id,
            retired_binding_edge_ids,
            ..
        } = recovered
        else {
            panic!("expected recovered MergedIntoExisting, got {recovered:?}");
        };
        assert_eq!(retired_artifact_id, shell.artifact_id);
        assert_eq!(retired_work_id.as_deref(), Some(shell.work_id.as_str()));
        assert_eq!(retired_binding_edge_ids, vec![shell.binding_id.clone()]);
        assert_eq!(
            library.state().await.unwrap().applied_version,
            version_after_crash,
            "recovery must not emit duplicate graph mutations"
        );
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        let owner_row =
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&store.connection)
                .await
                .unwrap()
                .expect("file ownership transferred during recovery");
        assert_eq!(owner_row.source_provider, "trove.alpha");
        assert_eq!(
            owner_row.member_key,
            meta.member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap()
        );
        // Verify canonical graph points directly to the transferred File via Work->Artifact->File.
        let files_for_work = library.catalog().files_for_work(&work_id).await.unwrap();
        assert_eq!(files_for_work.len(), 1);
        assert_eq!(files_for_work[0].summary.id, shell.file_id);
        assert!(library.get(artifact_id).await.unwrap().summary.alive);

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    async fn verify_retained_promotion_budget(
        store: &ManagementStore,
        platform: &weft_storage::Store,
        library: &Library,
        work_id: &str,
        page: LocalPromotion<'_>,
    ) {
        let mut envelope: serde_json::Value = serde_json::from_slice(page.metadata_json).unwrap();
        envelope["tags"] =
            serde_json::json!((0..90).map(|i| format!("tag-{i}")).collect::<Vec<_>>());
        let bytes = serde_json::to_vec(&envelope).unwrap();
        let large = LocalPromotion {
            metadata_json: &bytes,
            ..page
        };

        // New tags alone exceed the atomic budget. Reject before exposing the Work.
        let before = library.state().await.unwrap();
        let err = store
            .promote_local_member(platform, large)
            .await
            .unwrap_err();
        assert_eq!(err.code(), weft_core::ErrorCode::InvalidArgument);
        assert_eq!(library.state().await.unwrap(), before);
        assert!(
            store
                .promotion_receipt_status(page.workspace_id, page.source_artifact_id)
                .await
                .unwrap()
                .is_none()
        );

        // Existing tags pass preflight. Their missing assertions on this Work
        // still exceed the complete promotion budget after it becomes visible.
        envelope.as_object_mut().unwrap().remove("media");
        envelope["work"]["external_id"]["value"] = "post:tag-seed".into();
        library
            .catalog()
            .project_work_publication(page.provider, &serde_json::to_vec(&envelope).unwrap())
            .await
            .unwrap();
        let stale_version = library.state().await.unwrap().applied_version;
        let crash = store
            .promote_local_member_with_crash_for_test(
                platform,
                large,
                PromotionCrashPoint::AfterUnhideRetainedWork,
            )
            .await;
        assert!(matches!(
            crash,
            Err(Error::Invalid("injected crash after unhide retained work"))
        ));
        assert!(library.get(work_id.to_owned()).await.unwrap().summary.alive);
        let row = promotion_receipt::Entity::find_by_id((
            page.workspace_id.to_owned(),
            page.source_artifact_id.to_owned(),
        ))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(
            store
                .abort_prepared_intent(platform, library, &row, &stale_version)
                .await,
            Err(Error::Conflict)
        ));
        assert_eq!(
            store
                .promotion_receipt_status(page.workspace_id, page.source_artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // Resume the failed compensation and then repeat the same rejected
        // command from a fresh admission. Neither may strand a visible Work.
        for _ in 0..2 {
            let error = store
                .promote_local_member(platform, large)
                .await
                .unwrap_err();
            assert_eq!(error.code(), weft_core::ErrorCode::InvalidArgument);
            assert!(!library.get(work_id.to_owned()).await.unwrap().summary.alive);
            assert!(
                library
                    .get(page.source_artifact_id.to_owned())
                    .await
                    .unwrap()
                    .summary
                    .alive
            );
            assert!(
                store
                    .promotion_receipt_status(page.workspace_id, page.source_artifact_id)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn two_phase_unhide_crash_recovers_retained_canonical_work_and_competing_target_is_rejected()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("promo-unhide.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-unhide-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        // Seed canonical Work W with Page 1, then delete Page 1 into `recently_deleted`
        // so Work W is retained and hidden (`!alive`).
        let p1_path = dir.path().join("page1.mp4");
        std::fs::write(&p1_path, b"page-1-retained-work").unwrap();
        let p1_man = files.import_file(&p1_path).await.unwrap();
        let p1_file = ItemFile {
            hash: p1_man.hash.clone(),
            size: p1_man.size,
            media_type: "video/mp4".into(),
        };
        let p1_file_id = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "page1.mp4".into(),
                    properties: Default::default(),
                    file: Some(p1_file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["f"]
            .clone();
        let p1_meta = PublicationMetadata::parse(&canonical_meta_bytes(
            "post:retained",
            "media:p1",
            "Retained Work",
            "page1.mp4",
        ))
        .unwrap();
        library
            .catalog()
            .project_metadata(
                "trove.alpha",
                PublishedFile {
                    item_id: &p1_file_id,
                    file: Some(&p1_file),
                    ..Default::default()
                },
                &p1_meta,
            )
            .await
            .unwrap();
        let p1_work_id = library.catalog().works_for_file(&p1_file_id).await.unwrap()[0]
            .summary
            .id
            .clone();
        let p1_art_entry = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Parents {
                        child: p1_file_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let p1_art_id = p1_art_entry.item.id;
        let p1_binding_id = p1_art_entry.edge.unwrap().id;
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: p1_work_id.clone(),
                        artifact_id: p1_art_id.clone(),
                        binding_id: p1_binding_id,
                        file_id: p1_file_id,
                        file: Some(PublicationFile {
                            hash: p1_file.hash,
                            size: p1_file.size,
                            media_type: p1_file.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "page1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();
        assert!(!library.get(p1_work_id.clone()).await.unwrap().summary.alive);

        // Create a local shell for Page 2 and inject a crash right after unhiding Work W.
        let p2_shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "page2.mp4",
            b"page-2-promote-bytes",
        )
        .await;
        let p2_meta =
            canonical_meta_bytes("post:retained", "media:p2", "Retained Work", "page2.mp4");
        let page = LocalPromotion {
            workspace_id: workspace,
            source_artifact_id: &p2_shell.artifact_id,
            provider: "trove.alpha",
            metadata_json: &p2_meta,
            view: None,
            account_scope: None,
        };
        Box::pin(verify_retained_promotion_budget(
            &store,
            &platform,
            &library,
            &p1_work_id,
            page,
        ))
        .await;
        let crashed = store
            .promote_local_member_with_crash_for_test(
                &platform,
                page,
                PromotionCrashPoint::AfterUnhideRetainedWork,
            )
            .await;
        assert!(crashed.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &p2_shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );
        assert!(library.get(p1_work_id.clone()).await.unwrap().summary.alive);

        // Competing target promotion against the admitted `STATUS_PREPARED` intent MUST be rejected.
        let competing_meta =
            canonical_meta_bytes("post:other", "media:other", "Other", "other.mp4");
        let competing = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    metadata_json: &competing_meta,
                    ..page
                },
            )
            .await
            .unwrap();
        assert!(matches!(competing, PromotionOutcome::Conflict { .. }));
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &p2_shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // Retrying the admitted promotion finishes cleanly, reusing the exact retained Work UUID
        // while keeping deleted Page 1 hidden!
        let finished = store.promote_local_member(&platform, page).await.unwrap();
        let PromotionOutcome::CreatedCanonical { work_id, .. } = finished else {
            panic!("expected CreatedCanonical, got {finished:?}");
        };
        assert_eq!(work_id, p1_work_id);
        assert!(!library.get(p1_art_id).await.unwrap().summary.alive);
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &p2_shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn concurrent_user_deletion_rejects_stale_prepared_promotion_for_both_trash_and_raw_delete()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-concurrent-delete.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-delete-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        // Subcase 1: Concurrent `delete_member` (Trash) right after Phase 1 intent admission,
        // even when a canonical target with identical bytes ALREADY exists!
        let bytes = b"identical-bytes-concurrent-delete";
        let shell1 = create_local_shell(dir.path(), &files, &library, "del1.mp4", bytes).await;
        let meta1_bytes =
            canonical_meta_bytes("post:del1", "media:del1", "Existing Canonical", "del1.mp4");
        let meta1 = PublicationMetadata::parse(&meta1_bytes).unwrap();
        let existing_file_id = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "ef".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "del1.mp4".into(),
                    properties: Default::default(),
                    file: Some(shell1.file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["ef"]
            .clone();
        library
            .catalog()
            .project_metadata(
                "trove.alpha",
                PublishedFile {
                    item_id: &existing_file_id,
                    file: Some(&shell1.file),
                    ..Default::default()
                },
                &meta1,
            )
            .await
            .unwrap();

        // Pause promotion right after Phase 1 (`STATUS_PREPARED`).
        let paused = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell1.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta1_bytes,
                    view: None,
                    account_scope: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(paused.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell1.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // User concurrently trashes the local source artifact via `delete_member`.
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: shell1.work_id.clone(),
                        artifact_id: shell1.artifact_id.clone(),
                        binding_id: shell1.binding_id.clone(),
                        file_id: shell1.file_id.clone(),
                        file: Some(PublicationFile {
                            hash: shell1.file.hash.clone(),
                            size: shell1.file.size,
                            media_type: shell1.file.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "del1.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_227_200_000_i64),
            )
            .await
            .unwrap();

        // Retrying the stale promotion MUST reject with `Error::Conflict` and clean up
        // the aborted `STATUS_PREPARED` intent — never conflating Trash with promotion!
        let stale = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell1.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta1_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await;
        assert!(matches!(stale, Err(Error::Conflict)));
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell1.artifact_id)
                .await
                .unwrap(),
            None
        );

        // Subcase 2: Concurrent raw `ItemMutation::Delete(source_artifact_id)` without unlinking
        // its representation edge — even when target already holds matching bytes — MUST also reject!
        let shell2 = create_local_shell(dir.path(), &files, &library, "del2.mp4", bytes).await;
        let paused2 = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell2.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta1_bytes,
                    view: None,
                    account_scope: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(paused2.is_err());
        library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(shell2.artifact_id.clone()),
                }],
            )
            .await
            .unwrap();
        let stale2 = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell2.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta1_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await;
        assert!(matches!(stale2, Err(Error::Conflict)));
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell2.artifact_id)
                .await
                .unwrap(),
            None
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dual_replica_promotion_converges_and_replica_recovers_prepared_intent_after_sync() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let workspace = "promo-dual-replica-ws";
        let scope = PeerScope {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
        };

        // Open Authority (Replica 1) and Replica 2 with isolated SQLite + CAS roots.
        let r1_url = format!("sqlite:{}", dir.path().join("r1.db").display());
        let r2_url = format!("sqlite:{}", dir.path().join("r2.db").display());
        weft_storage::Store::migrate(&r1_url).await.unwrap();
        weft_storage::Store::migrate(&r2_url).await.unwrap();
        let r1_platform = Arc::new(weft_storage::Store::open_existing(&r1_url).await.unwrap());
        let r1_owner = Owner::open_existing_with_route(&r1_url, None)
            .await
            .unwrap();
        let r1_cas = FileStore::open(dir.path().join("r1-cas")).unwrap();
        r1_owner.attach_files(r1_cas.clone()).unwrap();
        let mut r1_store = ManagementStore::open(&r1_platform).await.unwrap();
        r1_store.attach_owner(&r1_owner);

        // Start LAN sync endpoint on Replica 1.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let key = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = key.cert.pem();
        let key_pem = key.signing_key.serialize_pem();
        let bearer = uuid::Uuid::now_v7().to_string().replace('-', "");
        let peer_service = PeerService::new(r1_owner.clone(), scope.clone()).unwrap();
        let app = configured_service(peer_service.register(router(Handler::for_workspace(
            r1_owner.clone(),
            false,
            scope.app_id.clone(),
            scope.workspace_id.clone(),
        ))));
        let lan_stop = CancellationToken::new();
        let lan_cfg = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), &bearer)
            .unwrap()
            .with_workspace_files(
                r1_cas.clone(),
                r1_owner.clone(),
                scope.app_id.clone(),
                scope.workspace_id.clone(),
            );
        let server_task = tokio::spawn(serve_lan_service(listener, app, lan_stop.clone(), lan_cfg));

        let pairing = PairingRecord {
            id: "promo-r1".into(),
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
            base_url: format!("https://{addr}"),
            trusted_cert_pem: cert_pem,
            bearer_token: bearer,
            route: PairingRoute::Https,
            enabled: true,
        };
        let route = RouteConfig {
            scope: scope.clone(),
            target_node_id: r1_owner.identity().to_owned(),
            lan_pairing_id: pairing.id.clone(),
            cloud: None,
            cached_lan_origins: Vec::new(),
        };
        let r2_platform = Arc::new(weft_storage::Store::open_existing(&r2_url).await.unwrap());
        let r2_owner = Owner::open_existing_with_route(&r2_url, Some(&route))
            .await
            .unwrap();
        let r2_cas = FileStore::open(dir.path().join("r2-cas")).unwrap();
        r2_owner.attach_files(r2_cas.clone()).unwrap();
        let mut r2_store = ManagementStore::open(&r2_platform).await.unwrap();
        r2_store.attach_owner(&r2_owner);

        let route_session = RouteSession::open_fixed_with_item_sync(&r2_owner, route, pairing)
            .await
            .unwrap();
        async fn sync_until(target_ver: weft_core::items::ItemVersion, lib: &Library) {
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                let mut tick = tokio::time::interval(std::time::Duration::from_millis(25));
                loop {
                    tick.tick().await;
                    let state = lib.state().await.unwrap();
                    let covered = target_ver.iter().all(|need| {
                        state.applied_version.iter().any(|have| {
                            have.peer_id == need.peer_id && have.counter >= need.counter
                        })
                    });
                    if covered && state.pending == 0 {
                        return;
                    }
                }
            })
            .await
            .expect("replica sync timed out");
        }

        let r1_lib = Library::local(r1_owner.clone(), workspace);
        let r2_lib = Library::local(r2_owner.clone(), workspace);
        r1_lib.catalog().initialize().await.unwrap();

        // Seed a local member on Replica 1 and sync it to Replica 2.
        let r1_files = r1_owner.files().unwrap();
        let shell = create_local_shell(
            dir.path(),
            &r1_files,
            &r1_lib,
            "shared-local.mp4",
            b"dual-replica-promotion-bytes",
        )
        .await;
        let seeded_ver = r1_lib.state().await.unwrap().applied_version;
        sync_until(seeded_ver, &r2_lib).await;

        let meta_bytes = canonical_meta_bytes(
            "post:dual",
            "media:dual",
            "Dual Replica Work",
            "shared-local.mp4",
        );
        let meta = PublicationMetadata::parse(&meta_bytes).unwrap();

        // Replica 2 admits a Phase-1 `STATUS_PREPARED` intent and crashes BEFORE graph commit.
        let r2_paused = r2_store
            .promote_local_member_with_crash_for_test(
                &r2_platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(r2_paused.is_err());
        assert_eq!(
            r2_store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );

        // Meanwhile, Replica 1 commits the promotion to the canonical identity and syncs to Replica 2.
        let r1_outcome = r1_store
            .promote_local_member(
                &r1_platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id: r1_work_id,
            artifact_id: r1_art_id,
            ..
        } = r1_outcome
        else {
            panic!("expected CreatedCanonical on Replica 1, got {r1_outcome:?}");
        };
        let promoted_ver = r1_lib.state().await.unwrap().applied_version;
        sync_until(promoted_ver, &r2_lib).await;

        // Replica 2 retries its prepared promotion: MUST converge cleanly to Replica 1's EXACT
        // canonical Work/Artifact UUIDs with ZERO duplicate items and transfer local `file_owner`!
        let r2_ver_before = r2_lib.state().await.unwrap().applied_version;
        let r2_recovered = r2_store
            .promote_local_member(
                &r2_platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::MergedIntoExisting {
            work_id: r2_work_id,
            artifact_id: r2_art_id,
            ..
        } = r2_recovered
        else {
            panic!("expected converged MergedIntoExisting on Replica 2, got {r2_recovered:?}");
        };
        assert_eq!(r2_work_id, r1_work_id);
        assert_eq!(r2_art_id, r1_art_id);
        assert_eq!(
            r2_lib.state().await.unwrap().applied_version,
            r2_ver_before,
            "Replica 2 convergence must not mint duplicate canonical items"
        );
        assert_eq!(
            r2_store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        let r2_owner_row =
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&r2_store.connection)
                .await
                .unwrap()
                .expect("Replica 2 transferred file ownership");
        assert_eq!(
            r2_owner_row.member_key,
            meta.member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap()
        );
        let r2_works = r2_lib
            .catalog()
            .works_for_file(&shell.file_id)
            .await
            .unwrap();
        assert_eq!(r2_works.len(), 1);
        assert_eq!(r2_works[0].summary.id, r1_work_id);

        route_session.close().await.unwrap();
        lan_stop.cancel();
        let _ = server_task.await;
        drop((r1_lib, r2_lib, r1_store, r2_store, r1_files));
        r2_owner.close().await.unwrap();
        r1_owner.close().await.unwrap();
        Arc::try_unwrap(r2_platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        Arc::try_unwrap(r1_platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn account_private_scoped_publication_promotion_and_deletion_isolate_alice_and_bob() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("acct-scope.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "acct-scope-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        // Identical raw Work, Author, and Media external IDs promoted under two distinct
        // account scopes ("alice" vs "bob") MUST produce disjoint Work, Author, Artifact,
        // WorkBody, file_owner, and recently_deleted suppression records.
        let alice_shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "alice.mp4",
            b"alice-private-bytes",
        )
        .await;
        let bob_shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "bob.mp4",
            b"bob-private-bytes",
        )
        .await;

        let make_scoped_meta = |acct: &str, body_text: &str| {
            serde_json::to_vec(&serde_json::json!({
                "scope_mode": "account_scoped",
                "account_scope": acct,
                "author": {
                    "external_id": { "namespace": format!("trove.alpha:{acct}"), "value": "author:same" },
                    "title": format!("Author ({acct})")
                },
                "work": {
                    "external_id": { "namespace": format!("trove.alpha:{acct}"), "value": "post:same" },
                    "title": format!("Private Post ({acct})"),
                    "body": body_text,
                    "body_format": "markdown"
                },
                "media": {
                    "external_id": { "namespace": format!("trove.alpha:{acct}"), "value": "media:same" },
                    "name": format!("{acct}.mp4"),
                    "kind": "video",
                    "mime": "video/mp4"
                }
            }))
            .unwrap()
        };

        let alice_bytes = make_scoped_meta("alice", "Alice confidential work body");
        let bob_bytes = make_scoped_meta("bob", "Bob confidential work body");

        let alice_outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &alice_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &alice_bytes,
                    view: None,
                    account_scope: Some("alice"),
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id: alice_work_id,
            artifact_id: alice_art_id,
            created_binding_edge_ids: alice_bindings,
            ..
        } = alice_outcome
        else {
            panic!("expected CreatedCanonical for alice, got {alice_outcome:?}");
        };

        let bob_outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &bob_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &bob_bytes,
                    view: None,
                    account_scope: Some("bob"),
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id: bob_work_id,
            artifact_id: bob_art_id,
            ..
        } = bob_outcome
        else {
            panic!("expected CreatedCanonical for bob, got {bob_outcome:?}");
        };

        assert_ne!(
            alice_work_id, bob_work_id,
            "alice and bob Works must be isolated"
        );
        assert_ne!(
            alice_art_id, bob_art_id,
            "alice and bob Artifacts must be isolated"
        );

        // Verify Author entities are isolated per account_scope.
        let alice_authors = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Parents {
                        child: alice_work_id.clone(),
                        relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries;
        let bob_authors = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Parents {
                        child: bob_work_id.clone(),
                        relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries;
        assert_eq!(alice_authors.len(), 1);
        assert_eq!(bob_authors.len(), 1);
        assert_ne!(alice_authors[0].item.id, bob_authors[0].item.id);

        // Trashing Alice's member suppresses Alice's scope ONLY; Bob's scope remains live and unaffected.
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: alice_work_id.clone(),
                        artifact_id: alice_art_id.clone(),
                        binding_id: alice_bindings[0].clone(),
                        file_id: alice_shell.file_id.clone(),
                        file: Some(PublicationFile {
                            hash: alice_shell.file.hash.clone(),
                            size: alice_shell.file.size,
                            media_type: alice_shell.file.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "alice.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_300_000_000_i64),
            )
            .await
            .unwrap();
        assert!(
            !library
                .get(alice_work_id.clone())
                .await
                .unwrap()
                .summary
                .alive
        );
        assert!(
            library
                .get(bob_work_id.clone())
                .await
                .unwrap()
                .summary
                .alive
        );
        assert!(library.get(bob_art_id.clone()).await.unwrap().summary.alive);

        // A fresh local shell trying to promote into Alice's trashed scope is blocked,
        // while a fresh local shell promoting a sibling page into Bob's scope succeeds!
        let alice_retry_shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "alice-again.mp4",
            b"alice-again-bytes",
        )
        .await;
        let suppressed = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &alice_retry_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &alice_bytes,
                    view: None,
                    account_scope: Some("alice"),
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            suppressed,
            PromotionOutcome::SuppressedByDeletion { .. }
        ));

        let bob_p2_shell =
            create_local_shell(dir.path(), &files, &library, "bob-p2.mp4", b"bob-p2-bytes").await;
        let bob_p2_bytes = serde_json::to_vec(&serde_json::json!({
            "scope_mode": "account_scoped",
            "account_scope": "bob",
            "author": {
                "external_id": { "namespace": "trove.alpha:bob", "value": "author:same" },
                "title": "Author (bob)"
            },
            "work": {
                "external_id": { "namespace": "trove.alpha:bob", "value": "post:same" },
                "title": "Private Post (bob)"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha:bob", "value": "media:page2" },
                "name": "bob-p2.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap();
        let bob_p2_outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &bob_p2_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &bob_p2_bytes,
                    view: None,
                    account_scope: Some("bob"),
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical {
            work_id: bob_p2_work_id,
            ..
        } = bob_p2_outcome
        else {
            panic!("expected CreatedCanonical for bob page 2, got {bob_p2_outcome:?}");
        };
        assert_eq!(bob_p2_work_id, bob_work_id);
        assert!(!library.get(alice_work_id).await.unwrap().summary.alive);

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn promotion_rejects_suppressed_target_variant_when_remapped_from_local_original() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-4k-suppressed.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-4k-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        // Publish canonical member with two variants ("original" and "4k"), then delete ONLY "4k".
        let make_var = |variant: &str, name: &str| {
            let bytes = serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "post:var-fence" }, "title": "Var Fence" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "media:var-fence" }, "name": name, "kind": "video", "mime": "video/mp4", "variant_key": variant }
            }))
            .unwrap();
            let parsed = PublicationMetadata::parse(&bytes).unwrap();
            (bytes, parsed)
        };
        let (_, orig_meta) = make_var("original", "orig.mp4");
        let (k4_bytes, k4_meta) = make_var("4k", "4k.mp4");

        let publish_var = async |name: &str, content: &[u8], meta: &PublicationMetadata| {
            let path = dir.path().join(format!("{}-{name}", uuid::Uuid::now_v7()));
            std::fs::write(&path, content).unwrap();
            let man = files.import_file(&path).await.unwrap();
            let item_file = ItemFile {
                hash: man.hash,
                size: man.size,
                media_type: "video/mp4".into(),
            };
            let file_id = library
                .apply(
                    uuid::Uuid::now_v7().to_string(),
                    None,
                    vec![ItemMutation::Create {
                        temp_id: "f".into(),
                        kind: ItemContentKind::File,
                        types: vec![],
                        title: name.into(),
                        properties: Default::default(),
                        file: Some(item_file.clone()),
                    }],
                )
                .await
                .unwrap()
                .created_items["f"]
                .clone();
            library
                .catalog()
                .project_metadata(
                    "trove.alpha",
                    PublishedFile {
                        item_id: &file_id,
                        file: Some(&item_file),
                        ..Default::default()
                    },
                    meta,
                )
                .await
                .unwrap();
            let rep = library
                .query(
                    trove_core::library::ItemQuery {
                        scope: trove_core::library::ItemQueryScope::Parents {
                            child: file_id.clone(),
                            relation: ARTIFACT_FILE_RELATION.into(),
                        },
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    String::new(),
                    2,
                )
                .await
                .unwrap()
                .entries
                .pop()
                .unwrap();
            let work_id = library.catalog().works_for_file(&file_id).await.unwrap()[0]
                .summary
                .id
                .clone();
            (
                work_id,
                rep.item.id,
                rep.edge.unwrap().id,
                file_id,
                item_file,
            )
        };

        let _orig = publish_var("orig.mp4", b"orig-video-bytes", &orig_meta).await;
        let (work_id, art_id, k4_binding, k4_file_id, k4_file) =
            publish_var("4k.mp4", b"4k-video-bytes", &k4_meta).await;

        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id,
                        artifact_id: art_id.clone(),
                        binding_id: k4_binding,
                        file_id: k4_file_id,
                        file: Some(PublicationFile {
                            hash: k4_file.hash,
                            size: k4_file.size,
                            media_type: k4_file.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "4k.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_310_000_000_i64),
            )
            .await
            .unwrap();

        // Create a local shell whose representation is bound as "original", then attempt to
        // promote it with target metadata `variant_key = "4k"` -> MUST be rejected BEFORE
        // admitting any intent or mutating the graph!
        let local_shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "local-orig-to-4k.mp4",
            b"new-4k-attempt-bytes",
        )
        .await;
        let version_before = library.state().await.unwrap().applied_version;
        let outcome = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &local_shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &k4_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            outcome,
            PromotionOutcome::SuppressedByDeletion {
                member_external_id: k4_meta.member_external_id("trove.alpha").unwrap(),
            }
        );
        assert_eq!(
            library.state().await.unwrap().applied_version,
            version_before,
            "suppressed target variant promotion must perform zero graph mutations"
        );
        assert!(
            library
                .get(local_shell.artifact_id.clone())
                .await
                .unwrap()
                .summary
                .alive
        );
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &local_shell.artifact_id)
                .await
                .unwrap(),
            None
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn post_graph_commit_crash_recovers_cleanly_even_after_user_trashes_promoted_target() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-trash-after-commit.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-trash-after-commit-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "trashed-promoted.mp4",
            b"trashed-after-commit-bytes",
        )
        .await;
        let meta_bytes = canonical_meta_bytes(
            "post:trash-after-commit",
            "media:trash-after-commit",
            "Trashed After Commit",
            "trashed-promoted.mp4",
        );
        let meta = PublicationMetadata::parse(&meta_bytes).unwrap();

        // 1. Crash immediately after graph commit BEFORE `STATUS_GRAPH_COMMITTED` is recorded.
        let crashed = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
                PromotionCrashPoint::AfterGraphCommit,
            )
            .await;
        assert!(crashed.is_err());
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_PREPARED)
        );
        assert!(
            !library
                .get(shell.artifact_id.clone())
                .await
                .unwrap()
                .summary
                .alive
        );

        // Locate the newly promoted canonical target Work/Artifact/binding.
        let promoted_work_id = library
            .catalog()
            .works_for_file(&shell.file_id)
            .await
            .unwrap()[0]
            .summary
            .id
            .clone();
        let promoted_rep = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Parents {
                        child: shell.file_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries
            .pop()
            .unwrap();
        let promoted_art_id = promoted_rep.item.id;
        let promoted_binding_id = promoted_rep.edge.unwrap().id;

        // 2. User immediately trashes the newly promoted target BEFORE promotion retry runs!
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: promoted_work_id.clone(),
                        artifact_id: promoted_art_id.clone(),
                        binding_id: promoted_binding_id,
                        file_id: shell.file_id.clone(),
                        file: Some(PublicationFile {
                            hash: shell.file.hash.clone(),
                            size: shell.file.size,
                            media_type: shell.file.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "trashed-promoted.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: library.space(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(1_796_320_000_000_i64),
            )
            .await
            .unwrap();
        assert!(
            !library
                .get(promoted_art_id.clone())
                .await
                .unwrap()
                .summary
                .alive
        );
        assert!(
            !library
                .get(promoted_work_id.clone())
                .await
                .unwrap()
                .summary
                .alive
        );

        // 3. Retry promotion: MUST NOT fail with SuppressedByDeletion or strand `prepared`!
        //    It must finish receipt transition to `STATUS_COMPLETED`, transfer `file_owner`,
        //    and keep the user's subsequent deletion intact (zero unhiding!).
        let ver_before_retry = library.state().await.unwrap().applied_version;
        let recovered = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &meta_bytes,
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::MergedIntoExisting {
            work_id,
            artifact_id,
            ..
        } = recovered
        else {
            panic!("expected recovered MergedIntoExisting, got {recovered:?}");
        };
        assert_eq!(work_id, promoted_work_id);
        assert_eq!(artifact_id, promoted_art_id);
        assert_eq!(
            library.state().await.unwrap().applied_version,
            ver_before_retry,
            "recovery must not unhide or mutate the user's subsequent deletion"
        );
        assert!(!library.get(promoted_art_id).await.unwrap().summary.alive);
        assert!(!library.get(promoted_work_id).await.unwrap().summary.alive);
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        let owner_row =
            file_owner::Entity::find_by_id((workspace.to_owned(), shell.file_id.clone()))
                .one(&store.connection)
                .await
                .unwrap()
                .expect("file ownership must be transferred cleanly during post-trash recovery");
        assert_eq!(
            owner_row.member_key,
            meta.member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap()
        );

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn promotion_retry_rejects_mutated_payload_and_uses_frozen_intent_for_graph_and_body() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("promo-frozen-payload.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let workspace = "promo-frozen-ws";
        let library = Library::local(owner.clone(), workspace);
        library.catalog().initialize().await.unwrap();

        let shell = create_local_shell(
            dir.path(),
            &files,
            &library,
            "frozen.mp4",
            b"frozen-intent-bytes",
        )
        .await;
        let frozen_body = format!(
            "Frozen canonical body v1 — {}",
            "durable markdown paragraph content. ".repeat(80)
        );
        let original_bytes = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:frozen-1" },
                "title": "Frozen Title",
                "body": frozen_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:frozen-1" },
                "name": "frozen.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "variant_key": "original",
                "source_rel_path": "folder/v1.mp4"
            }
        }))
        .unwrap();

        // 1. Admit Phase-1 frozen intent and crash before Phase 2.
        let paused = store
            .promote_local_member_with_crash_for_test(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: &original_bytes,
                    view: None,
                    account_scope: None,
                },
                PromotionCrashPoint::AfterPrepareIntent,
            )
            .await;
        assert!(paused.is_err());

        // 2. Retrying with the SAME Work/Media external IDs but mutated body, variant_key,
        //    or source_rel_path MUST be rejected on `command_digest` mismatch!
        let mutated_body = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:frozen-1" },
                "title": "Frozen Title",
                "body": format!("TAMPERED body v2 — {}", "different text. ".repeat(80)),
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:frozen-1" },
                "name": "frozen.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "variant_key": "original",
                "source_rel_path": "folder/v1.mp4"
            }
        }))
        .unwrap();
        let mutated_variant = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:frozen-1" },
                "title": "Frozen Title",
                "body": frozen_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:frozen-1" },
                "name": "frozen.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "variant_key": "4k",
                "source_rel_path": "folder/v1.mp4"
            }
        }))
        .unwrap();
        let mutated_location = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "post:frozen-1" },
                "title": "Frozen Title",
                "body": frozen_body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "media:frozen-1" },
                "name": "frozen.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "variant_key": "original",
                "source_rel_path": "folder/mutated.mp4"
            }
        }))
        .unwrap();

        for mutated in [&mutated_body, &mutated_variant, &mutated_location] {
            let rejected = store
                .promote_local_member(
                    &platform,
                    LocalPromotion {
                        workspace_id: workspace,
                        source_artifact_id: &shell.artifact_id,
                        provider: "trove.alpha",
                        metadata_json: mutated,
                        view: None,
                        account_scope: None,
                    },
                )
                .await
                .unwrap();
            assert!(
                matches!(rejected, PromotionOutcome::Conflict { .. }),
                "mutated retry must be rejected on digest mismatch, got {rejected:?}"
            );
        }

        // 3. Re-ordered JSON keys representing the EXACT SAME canonical payload succeed,
        //    execute Phase 2 strictly from the frozen intent, and persist the frozen body!
        let reordered_same = format!(
            r#"{{
            "media": {{
                "source_rel_path": "folder/v1.mp4",
                "variant_key": "original",
                "mime": "video/mp4",
                "kind": "video",
                "name": "frozen.mp4",
                "external_id": {{ "value": "media:frozen-1", "namespace": "trove.alpha" }}
            }},
            "work": {{
                "body_format": "markdown",
                "body": {},
                "title": "Frozen Title",
                "external_id": {{ "value": "post:frozen-1", "namespace": "trove.alpha" }}
            }}
        }}"#,
            serde_json::to_string(&frozen_body).unwrap()
        );
        let finished = store
            .promote_local_member(
                &platform,
                LocalPromotion {
                    workspace_id: workspace,
                    source_artifact_id: &shell.artifact_id,
                    provider: "trove.alpha",
                    metadata_json: reordered_same.as_bytes(),
                    view: None,
                    account_scope: None,
                },
            )
            .await
            .unwrap();
        let PromotionOutcome::CreatedCanonical { work_id, .. } = finished else {
            panic!("expected CreatedCanonical on matching canonical retry, got {finished:?}");
        };
        assert_eq!(
            store
                .promotion_receipt_status(workspace, &shell.artifact_id)
                .await
                .unwrap()
                .as_deref(),
            Some(STATUS_COMPLETED)
        );
        // Verify frozen work_body document was finalized cleanly.
        let body_entries = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Children {
                        parent: work_id,
                        relation: trove_core::library::catalog::HAS_BODY_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries;
        assert_eq!(body_entries.len(), 1);
        let body_doc = weft_core::client::Client::direct(owner.clone())
            .item_body_get(weft_core::items::ItemBodyKey {
                space: library.space(),
                item_id: body_entries[0].item.id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(body_doc.text.as_deref(), Some(frozen_body.as_str()));

        drop((library, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
