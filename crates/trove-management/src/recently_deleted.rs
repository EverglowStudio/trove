//! Authority, recovery deadlines and exact content obligations for Catalog members.
mod directory;
mod graph;
pub(crate) mod ownership;
mod promotion;
mod publication;
pub mod reclamation;
pub(crate) mod schema;
pub mod suppression_export;
#[cfg(test)]
mod tests;

pub(crate) use graph::counts_as_member;
pub use promotion::{
    LocalPromotion, TransferredBinding, WorkMemberPromotionResult, WorkPromotionCrashPoint,
    WorkPromotionOutcome, WorkPromotionRequest,
};
pub use suppression_export::{
    ActiveDeletionSuppression, DeletionSuppressionExport, DeletionSuppressionState,
    ExportedMemberClass, ExportedTrashMember, ExportedTrashOrigin,
    SUPPRESSION_EXPORT_FORMAT_VERSION, SuppressionMismatch, SuppressionReplayReport,
    SuppressionScope, SuppressionVerificationReport, UnmappedDeletionEntry,
};
pub use trove_core::library::catalog::projection::{PromotionSourceClass, PromotionSourcePolicy};

use crate::{
    Error, Management, ManagementStore, Result,
    api::*,
    store::{self, decode, encode},
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, sea_query::Expr,
};
use trove_core::library::{ItemFile, ItemSpaceKey, views::DirectoryKey};
use weft_ingest::jobs::SkipReason;
use weft_storage::items::{ItemError, publication::validate_publication_file};

use schema::{command, entry};

pub const RETENTION_MS: i64 = 15 * 24 * 60 * 60 * 1000;
const RECOVERABLE: i32 = 1;
const RESTORED: i32 = 2;
const EXPIRED: i32 = 3;

/// Established by the library host after authenticating an operator.
/// The operator ID is independent of credentials, provider accounts and OS UIDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrashScope {
    workspace: String,
    operator: String,
}

impl TrashScope {
    pub fn new(workspace: &str, operator: &str) -> Result<Self> {
        store::text(workspace, 256)?;
        store::text(operator, 256)?;
        Ok(Self {
            workspace: workspace.into(),
            operator: operator.into(),
        })
    }

    /// The current private native Management endpoints represent a library owner.
    pub fn library_owner(workspace: &str) -> Result<Self> {
        Self::new(workspace, "library-owner")
    }

    pub(crate) fn require(&self, workspace: &str) -> Result<()> {
        if self.workspace != workspace {
            return Err(Error::NotFound);
        }
        Ok(())
    }

    pub(crate) fn space(&self) -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: self.workspace.clone(),
        }
    }
}

pub(crate) fn now_ms() -> Result<i64> {
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Error::Schema)?;
    i64::try_from(time.as_millis()).map_err(|_| Error::Capacity)
}

fn validate_key(scope: &TrashScope, key: &RecentlyDeletedKey) -> Result<()> {
    store::known_fields(key)?;
    scope.require(&key.workspace_id)?;
    store::uuid(&key.trash_id)?;
    if key.deletion_revision == 0 || key.deletion_revision > i64::MAX as u64 {
        return Err(Error::Invalid("invalid deletion revision"));
    }
    Ok(())
}

fn file(member: &TrashMember) -> Result<ItemFile> {
    store::known_fields(member)?;
    for id in [
        &member.work_id,
        &member.artifact_id,
        &member.binding_id,
        &member.file_id,
    ] {
        store::uuid(id)?;
    }
    let file = member
        .file
        .as_option()
        .ok_or(Error::Invalid("exact File version required"))?;
    store::known_fields(file)?;
    let file = ItemFile {
        hash: file.hash.clone(),
        size: file.size,
        media_type: file.media_type.clone(),
    };
    validate_publication_file(&file).map_err(item_error)?;
    Ok(file)
}

fn validate_origin(scope: &TrashScope, origin: &TrashOrigin) -> Result<()> {
    store::known_fields(origin)?;
    store::text(&origin.name, 255)?;
    if !directory::valid_name(&origin.name) {
        return Err(Error::Invalid("invalid original name"));
    }
    if origin.view_version == 0 || origin.parent_json.len() > 4096 {
        return Err(Error::Invalid("invalid original directory"));
    }
    let parent: DirectoryKey = serde_json::from_slice(&origin.parent_json)
        .map_err(|_| Error::Invalid("original directory must be a Catalog DirectoryKey"))?;
    if parent.library != scope.space()
        || !matches!(
            parent.view.as_str(),
            trove_core::library::views::presets::DATE_TYPE_VIEW
                | trove_core::library::views::presets::SIMILAR_MEDIA_VIEW
        )
    {
        return Err(Error::Invalid(
            "original directory must belong to a managed trash-capable view",
        ));
    }
    Ok(())
}

fn item_error(error: ItemError) -> Error {
    match error {
        ItemError::NotFound => Error::NotFound,
        ItemError::Conflict | ItemError::StaleVersion => Error::Conflict,
        ItemError::InvalidKey | ItemError::InvalidMutation => Error::Invalid("catalog member"),
        ItemError::Capacity => Error::Capacity,
        ItemError::Database(error) => Error::Database(error),
        _ => Error::Schema,
    }
}

fn digest(kind: &'static str, request: &impl serde::Serialize) -> Result<String> {
    Ok(blake3::hash(&encode(&(kind, request))?)
        .to_hex()
        .to_string())
}

fn scope_entries(scope: &TrashScope) -> sea_orm::Select<entry::Entity> {
    entry::Entity::find()
        .filter(entry::Column::Workspace.eq(&scope.workspace))
        .filter(entry::Column::Operator.eq(&scope.operator))
}

async fn find(
    tx: &DatabaseTransaction,
    scope: &TrashScope,
    key: &RecentlyDeletedKey,
) -> Result<entry::Model> {
    let row = scope_entries(scope)
        .filter(entry::Column::TrashId.eq(&key.trash_id))
        .one(tx)
        .await?
        .ok_or(Error::NotFound)?;
    if row.deletion_revision as u64 != key.deletion_revision {
        return Err(Error::Conflict);
    }
    Ok(row)
}

async fn replay(
    tx: &DatabaseTransaction,
    scope: &TrashScope,
    command_id: &str,
    digest: &str,
) -> Result<Option<MemberTrashReceipt>> {
    let old = command::Entity::find_by_id((
        scope.workspace.clone(),
        scope.operator.clone(),
        command_id.to_owned(),
    ))
    .one(tx)
    .await?;
    old.map(|old| {
        if old.digest != digest {
            return Err(Error::Conflict);
        }
        let receipt: MemberTrashReceipt = decode(&old.receipt)?;
        if receipt.command_id != command_id {
            return Err(Error::Schema);
        }
        let key = receipt.key.as_option().ok_or(Error::Schema)?;
        validate_key(scope, key).map_err(|_| Error::Schema)?;
        Ok(receipt)
    })
    .transpose()
}

async fn record_command(
    tx: &DatabaseTransaction,
    scope: &TrashScope,
    receipt: &MemberTrashReceipt,
    digest: String,
) -> Result<()> {
    command::Entity::insert(command::ActiveModel {
        workspace: Set(scope.workspace.clone()),
        operator: Set(scope.operator.clone()),
        command_id: Set(receipt.command_id.clone()),
        digest: Set(digest),
        receipt: Set(encode(receipt)?),
    })
    .exec_without_returning(tx)
    .await?;
    Ok(())
}

async fn set_state(tx: &DatabaseTransaction, row: &entry::Model, state: i32) -> Result<()> {
    let update = entry::Entity::update_many()
        .col_expr(entry::Column::State, Expr::val(state))
        .col_expr(entry::Column::Origin, Expr::val(Option::<Vec<u8>>::None))
        .col_expr(
            entry::Column::DisplayName,
            Expr::val(Option::<String>::None),
        )
        .filter(entry::Column::TrashId.eq(&row.trash_id))
        .filter(entry::Column::State.eq(RECOVERABLE))
        .exec(tx)
        .await?;
    if update.rows_affected != 1 {
        return Err(Error::Conflict);
    }
    directory::changed(tx, &row.workspace, &row.operator).await
}

fn decode_entry(row: &entry::Model) -> Result<RecentlyDeletedEntry> {
    let mut entry: RecentlyDeletedEntry = decode(&row.entry)?;
    let deletion = entry.deletion.as_option().ok_or(Error::Schema)?;
    let key = deletion.key.as_option().ok_or(Error::Schema)?;
    let scope = TrashScope::new(&row.workspace, &row.operator).map_err(|_| Error::Schema)?;
    validate_key(&scope, key).map_err(|_| Error::Schema)?;
    let file = file(entry.member.as_option().ok_or(Error::Schema)?).map_err(|_| Error::Schema)?;
    if key.trash_id != row.trash_id
        || key.deletion_revision != row.deletion_revision as u64
        || deletion.change_head != key.deletion_revision
        || file.hash != row.file_hash
        || deletion.expires_at_ms != row.expires_at_ms
        || deletion.trashed_at_ms.checked_add(RETENTION_MS) != Some(row.expires_at_ms)
        || !matches!(row.state, RECOVERABLE | RESTORED | EXPIRED)
        || entry.origin.is_set()
        || entry.display_name.is_some()
        || row.origin.is_some() != (row.state == RECOVERABLE)
        || row.display_name.is_some() != (row.state == RECOVERABLE)
        || (row.source_variant_key.is_some() && row.source_member_key.is_none())
        || (row.deleted_variant_key.is_some() != row.source_member_key.is_some())
    {
        return Err(Error::Schema);
    }
    if let Some(bytes) = &row.origin {
        let origin = decode(bytes)?;
        validate_origin(&scope, &origin).map_err(|_| Error::Schema)?;
        entry.origin = Some(origin).into();
    }
    if row
        .display_name
        .as_deref()
        .is_some_and(|name| !directory::valid_name(name))
    {
        return Err(Error::Schema);
    }
    entry.display_name.clone_from(&row.display_name);
    Ok(entry)
}

async fn expire(tx: &DatabaseTransaction, workspace: Option<&str>, now: i64) -> Result<u64> {
    let mut due = entry::Entity::find()
        .select_only()
        .columns([entry::Column::Workspace, entry::Column::Operator])
        .distinct()
        .filter(entry::Column::State.eq(RECOVERABLE))
        .filter(entry::Column::ExpiresAtMs.lte(now));
    if let Some(workspace) = workspace {
        due = due.filter(entry::Column::Workspace.eq(workspace));
    }
    let scopes = due.into_tuple::<(String, String)>().all(tx).await?;
    if scopes.is_empty() {
        return Ok(0);
    }
    let mut update = entry::Entity::update_many()
        .col_expr(entry::Column::State, Expr::val(EXPIRED))
        .col_expr(entry::Column::Origin, Expr::val(Option::<Vec<u8>>::None))
        .col_expr(
            entry::Column::DisplayName,
            Expr::val(Option::<String>::None),
        )
        .filter(entry::Column::State.eq(RECOVERABLE))
        .filter(entry::Column::ExpiresAtMs.lte(now));
    if let Some(workspace) = workspace {
        update = update.filter(entry::Column::Workspace.eq(workspace));
    }
    let affected = update.exec(tx).await?.rows_affected;
    for (workspace, operator) in scopes {
        directory::changed(tx, &workspace, &operator).await?;
    }
    Ok(affected)
}

pub(crate) const SUBSCRIBED_MEMBER_EXCLUSION: weft_ingest::jobs::TargetExclusion =
    weft_ingest::jobs::TargetExclusion {
        identity: subscription_member_key,
        excluded: subscription_member_excluded,
        before_publish: Some(subscription_member_reserve_in_transaction),
    };

fn subscription_member_key(
    request: &weft_ingest::jobs::SubmitJob,
    source: &weft_ingest::jobs::SourceTarget,
) -> weft_ingest::jobs::JobResult<Option<String>> {
    use trove_core::library::catalog::{
        facts::DEFAULT_VARIANT_KEY,
        identity::{self, AccountScope},
        projection::PublicationMetadata,
    };
    let target_key = source.key();
    let (work_key, member_key, variant_key) = if identity::is_local_provider(&request.plugin_id) {
        match crate::runtime::scheduler::publications::parse_local_public_metadata(
            &source.public_metadata,
        ) {
            Ok(crate::runtime::scheduler::publications::LocalPublicMetadataInput::Explicit(
                local_target,
            )) => crate::runtime::scheduler::publications::local_target_owner_keys(
                &request.plugin_id,
                &local_target,
            )
            .map_err(|_| weft_ingest::jobs::JobError::Schema)?,
            Ok(crate::runtime::scheduler::publications::LocalPublicMetadataInput::Discovered {
                ..
            }) => {
                let Ok(slot_key) =
                    crate::runtime::scheduler::publications::local_member_slot_key(&source.id)
                else {
                    return ownership::encode_unparsed_target_identity(&target_key)
                        .map(Some)
                        .map_err(|_| weft_ingest::jobs::JobError::Schema);
                };
                return ownership::encode_local_slot_target_identity(&slot_key, &target_key)
                    .map(Some)
                    .map_err(|_| weft_ingest::jobs::JobError::Schema);
            }
            Err(_) => {
                // Invalid local import envelopes fail closed without falling back
                // to path-derived SingleFileTarget identities.
                return ownership::encode_unparsed_target_identity(&target_key)
                    .map(Some)
                    .map_err(|_| weft_ingest::jobs::JobError::Schema);
            }
        }
    } else if source.public_metadata.is_empty() {
        let dummy = ItemFile {
            hash: String::new(),
            size: 0,
            media_type: String::new(),
        };
        let meta = PublicationMetadata::from_file(
            &request.plugin_id,
            &source.id,
            &source.name,
            &dummy,
            None,
        );
        let work_key = meta
            .work_external_id_scoped(&request.plugin_id, &AccountScope::Shared)
            .and_then(|id| id.key())
            .map_err(|_| weft_ingest::jobs::JobError::Schema)?;
        let member_key = meta
            .member_external_id_scoped(&request.plugin_id, &AccountScope::Shared)
            .and_then(|id| id.key())
            .map_err(|_| weft_ingest::jobs::JobError::Schema)?;
        (work_key, member_key, DEFAULT_VARIANT_KEY.to_owned())
    } else {
        match PublicationMetadata::parse(&source.public_metadata) {
            Ok(meta) => {
                let Ok(effective_scope) =
                    meta.effective_account_scope(&request.plugin_id, &AccountScope::Shared)
                else {
                    return ownership::encode_unparsed_target_identity(&target_key)
                        .map(Some)
                        .map_err(|_| weft_ingest::jobs::JobError::Schema);
                };
                if meta
                    .validate_namespaces(&request.plugin_id, &effective_scope)
                    .is_err()
                {
                    // Unauthorized or cross-provider envelopes must route through Unparsed
                    // so they never reserve a publication slot before projection rejects them.
                    return ownership::encode_unparsed_target_identity(&target_key)
                        .map(Some)
                        .map_err(|_| weft_ingest::jobs::JobError::Schema);
                }
                if !meta.has_media() {
                    // Valid zero-media work targets have no File/Artifact member identity.
                    return Ok(None);
                }
                let Ok(work_key) = meta
                    .work_external_id_scoped(&request.plugin_id, &effective_scope)
                    .and_then(|id| id.key())
                else {
                    return ownership::encode_unparsed_target_identity(&target_key)
                        .map(Some)
                        .map_err(|_| weft_ingest::jobs::JobError::Schema);
                };
                let Ok(member_key) = meta
                    .member_external_id_scoped(&request.plugin_id, &effective_scope)
                    .and_then(|id| id.key())
                else {
                    return ownership::encode_unparsed_target_identity(&target_key)
                        .map(Some)
                        .map_err(|_| weft_ingest::jobs::JobError::Schema);
                };
                let variant_key = meta.variant_key().to_owned();
                (work_key, member_key, variant_key)
            }
            // Invalid envelopes still guard already-bound publication slots before `SetFile`.
            Err(_) => {
                return ownership::encode_unparsed_target_identity(&target_key)
                    .map(Some)
                    .map_err(|_| weft_ingest::jobs::JobError::Schema);
            }
        }
    };
    ownership::encode_target_identity(&work_key, &member_key, &variant_key, &target_key)
        .map(Some)
        .map_err(|_| weft_ingest::jobs::JobError::Schema)
}

fn map_exclusion_error(error: Error) -> weft_ingest::jobs::JobError {
    use weft_ingest::jobs::JobError;
    match error {
        Error::Database(cause) => JobError::Database(cause),
        Error::Conflict => JobError::Conflict,
        _ => JobError::Schema,
    }
}

fn subscription_member_excluded<'a>(
    tx: &'a DatabaseTransaction,
    request: &'a weft_ingest::jobs::SubmitJob,
    key: &'a str,
) -> futures::future::BoxFuture<'a, weft_ingest::jobs::JobResult<Option<SkipReason>>> {
    Box::pin(async move {
        match ownership::parse_target_identity(key) {
            ownership::ParsedTargetIdentity::LocalSlot {
                slot_key,
                target_key,
            } => {
                let reference = weft_ingest::jobs::PublicationRef {
                    namespace: request.key.namespace.clone(),
                    publication_scope: request.publication_scope.clone(),
                    target_key: target_key.clone(),
                };
                if let Some(persisted) = crate::store::records::read_local_member_metadata_in(
                    tx,
                    &request.space.workspace_id,
                    &request.plugin_id,
                    &slot_key,
                )
                .await
                .map_err(map_exclusion_error)?
                {
                    let (work_key, member_key, variant_key) =
                        crate::runtime::scheduler::publications::local_target_owner_keys(
                            &request.plugin_id,
                            &persisted.metadata,
                        )
                        .map_err(map_exclusion_error)?;
                    if ManagementStore::recently_deleted_excludes_variant_in_transaction(
                        tx,
                        &request.space.workspace_id,
                        &member_key,
                        &variant_key,
                    )
                    .await
                    .map_err(map_exclusion_error)?
                    {
                        return Ok(Some(SkipReason::Suppressed));
                    }
                    let owner = ownership::LogicalFileOwner {
                        source_provider: request.plugin_id.clone(),
                        work_key,
                        member_key,
                        variant_key,
                    };
                    ManagementStore::check_publication_owner_in_transaction(
                        tx,
                        &reference,
                        &request.space.workspace_id,
                        &owner,
                    )
                    .await
                    .map_err(map_exclusion_error)?;
                } else {
                    ManagementStore::ensure_unparsed_slot_unbound_in_transaction(tx, &reference)
                        .await
                        .map_err(map_exclusion_error)?;
                }
                if request.incremental.is_some()
                    && let Some(reason) =
                        subscription_completed_target_in_transaction(tx, request, &target_key)
                            .await?
                {
                    return Ok(Some(reason));
                }
                Ok(None)
            }
            ownership::ParsedTargetIdentity::Unparsed { target_key } => {
                let reference = weft_ingest::jobs::PublicationRef {
                    namespace: request.key.namespace.clone(),
                    publication_scope: request.publication_scope.clone(),
                    target_key: target_key.clone(),
                };
                ManagementStore::ensure_unparsed_slot_unbound_in_transaction(tx, &reference)
                    .await
                    .map_err(map_exclusion_error)?;
                if request.incremental.is_some()
                    && let Some(reason) =
                        subscription_completed_target_in_transaction(tx, request, &target_key)
                            .await?
                {
                    return Ok(Some(reason));
                }
                Ok(None)
            }
            ownership::ParsedTargetIdentity::Owned {
                work_key,
                member_key,
                variant_key,
                target_key,
            } => {
                if ManagementStore::recently_deleted_excludes_variant_in_transaction(
                    tx,
                    &request.space.workspace_id,
                    &member_key,
                    &variant_key,
                )
                .await
                .map_err(map_exclusion_error)?
                {
                    return Ok(Some(SkipReason::Suppressed));
                }
                let reference = weft_ingest::jobs::PublicationRef {
                    namespace: request.key.namespace.clone(),
                    publication_scope: request.publication_scope.clone(),
                    target_key: target_key.clone(),
                };
                let owner = ownership::LogicalFileOwner {
                    source_provider: request.plugin_id.clone(),
                    work_key,
                    member_key,
                    variant_key,
                };
                ManagementStore::check_publication_owner_in_transaction(
                    tx,
                    &reference,
                    &request.space.workspace_id,
                    &owner,
                )
                .await
                .map_err(map_exclusion_error)?;
                if request.incremental.is_some()
                    && let Some(reason) =
                        subscription_completed_target_in_transaction(tx, request, &target_key)
                            .await?
                {
                    return Ok(Some(reason));
                }
                Ok(None)
            }
            ownership::ParsedTargetIdentity::LegacyMember {
                member_key,
                variant_key,
            } => ManagementStore::recently_deleted_excludes_variant_in_transaction(
                tx,
                &request.space.workspace_id,
                &member_key,
                &variant_key,
            )
            .await
            .map(|excluded| excluded.then_some(SkipReason::Suppressed))
            .map_err(map_exclusion_error),
        }
    })
}

fn subscription_member_reserve_in_transaction<'a>(
    tx: &'a DatabaseTransaction,
    request: &'a weft_ingest::jobs::SubmitJob,
    source: &'a weft_ingest::jobs::SourceTarget,
    key: &'a str,
) -> futures::future::BoxFuture<'a, weft_ingest::jobs::JobResult<Option<SkipReason>>> {
    Box::pin(async move {
        match ownership::parse_target_identity(key) {
            ownership::ParsedTargetIdentity::LocalSlot {
                slot_key,
                target_key,
            } => {
                if request.incremental.is_some()
                    && let Some(reason) =
                        subscription_completed_target_in_transaction(tx, request, &target_key)
                            .await?
                {
                    return Ok(Some(reason));
                }
                let local_target = if let Some(persisted) =
                    crate::store::records::read_local_member_metadata_in(
                        tx,
                        &request.space.workspace_id,
                        &request.plugin_id,
                        &slot_key,
                    )
                    .await
                    .map_err(map_exclusion_error)?
                {
                    persisted.metadata
                } else {
                    let observation = match crate::runtime::scheduler::publications::parse_local_public_metadata(
                        &source.public_metadata,
                    ) {
                        Ok(crate::runtime::scheduler::publications::LocalPublicMetadataInput::Discovered {
                            observation,
                            ..
                        }) => observation,
                        _ => None,
                    };
                    let evidence =
                        crate::runtime::scheduler::publications::local_promotion_evidence(
                            source,
                            None,
                            observation.as_ref(),
                        );
                    crate::store::records::resolve_or_persist_local_member_metadata_in(
                        tx,
                        &request.space.workspace_id,
                        &request.plugin_id,
                        &slot_key,
                        evidence,
                    )
                    .await
                    .map_err(map_exclusion_error)?
                };
                let (work_key, member_key, variant_key) =
                    crate::runtime::scheduler::publications::local_target_owner_keys(
                        &request.plugin_id,
                        &local_target,
                    )
                    .map_err(map_exclusion_error)?;
                if request.incremental.is_some()
                    && ManagementStore::recently_deleted_excludes_variant_in_transaction(
                        tx,
                        &request.space.workspace_id,
                        &member_key,
                        &variant_key,
                    )
                    .await
                    .map_err(map_exclusion_error)?
                {
                    return Ok(Some(SkipReason::Suppressed));
                }
                let reference = weft_ingest::jobs::PublicationRef {
                    namespace: request.key.namespace.clone(),
                    publication_scope: request.publication_scope.clone(),
                    target_key: target_key.clone(),
                };
                let source_identity = ownership::encode_target_identity(
                    &work_key,
                    &member_key,
                    &variant_key,
                    &target_key,
                )
                .map_err(map_exclusion_error)?;
                let owner = ownership::LogicalFileOwner {
                    source_provider: request.plugin_id.clone(),
                    work_key,
                    member_key,
                    variant_key,
                };
                ManagementStore::reserve_publication_owner_in_transaction(
                    tx,
                    &reference,
                    &request.space.workspace_id,
                    &owner,
                    Some(&source_identity),
                )
                .await
                .map_err(map_exclusion_error)?;
                Ok(None)
            }
            ownership::ParsedTargetIdentity::Owned {
                work_key,
                member_key,
                variant_key,
                target_key,
            } => {
                if request.incremental.is_some()
                    && ManagementStore::recently_deleted_excludes_variant_in_transaction(
                        tx,
                        &request.space.workspace_id,
                        &member_key,
                        &variant_key,
                    )
                    .await
                    .map_err(map_exclusion_error)?
                {
                    return Ok(Some(SkipReason::Suppressed));
                }
                if request.incremental.is_some()
                    && let Some(reason) =
                        subscription_completed_target_in_transaction(tx, request, &target_key)
                            .await?
                {
                    return Ok(Some(reason));
                }
                if trove_core::library::catalog::identity::is_local_provider(&request.plugin_id) {
                    let explicit =
                        trove_core::library::catalog::projection::LocalTargetMetadata::parse(
                            &source.public_metadata,
                        )
                        .map_err(|_| weft_ingest::jobs::JobError::Schema)?;
                    let slot_key =
                        crate::runtime::scheduler::publications::local_member_slot_key(&source.id)
                            .map_err(map_exclusion_error)?;
                    crate::store::records::persist_local_member_metadata_in(
                        tx,
                        &request.space.workspace_id,
                        &request.plugin_id,
                        &slot_key,
                        &explicit,
                    )
                    .await
                    .map_err(map_exclusion_error)?;
                }
                let reference = weft_ingest::jobs::PublicationRef {
                    namespace: request.key.namespace.clone(),
                    publication_scope: request.publication_scope.clone(),
                    target_key: target_key.clone(),
                };
                let source_identity = ownership::encode_target_identity(
                    &work_key,
                    &member_key,
                    &variant_key,
                    &target_key,
                )
                .map_err(map_exclusion_error)?;
                let owner = ownership::LogicalFileOwner {
                    source_provider: request.plugin_id.clone(),
                    work_key,
                    member_key,
                    variant_key,
                };
                ManagementStore::reserve_publication_owner_in_transaction(
                    tx,
                    &reference,
                    &request.space.workspace_id,
                    &owner,
                    Some(&source_identity),
                )
                .await
                .map_err(map_exclusion_error)?;
                Ok(None)
            }
            ownership::ParsedTargetIdentity::Unparsed { target_key } => {
                let reference = weft_ingest::jobs::PublicationRef {
                    namespace: request.key.namespace.clone(),
                    publication_scope: request.publication_scope.clone(),
                    target_key: target_key.clone(),
                };
                ManagementStore::ensure_unparsed_slot_unbound_in_transaction(tx, &reference)
                    .await
                    .map_err(map_exclusion_error)?;
                if request.incremental.is_some()
                    && let Some(reason) =
                        subscription_completed_target_in_transaction(tx, request, &target_key)
                            .await?
                {
                    return Ok(Some(reason));
                }
                Ok(None)
            }
            ownership::ParsedTargetIdentity::LegacyMember {
                member_key,
                variant_key,
            } => ManagementStore::recently_deleted_excludes_variant_in_transaction(
                tx,
                &request.space.workspace_id,
                &member_key,
                &variant_key,
            )
            .await
            .map(|excluded| excluded.then_some(SkipReason::Suppressed))
            .map_err(map_exclusion_error),
        }
    })
}

async fn subscription_completed_target_in_transaction(
    tx: &DatabaseTransaction,
    request: &weft_ingest::jobs::SubmitJob,
    target_key: &str,
) -> weft_ingest::jobs::JobResult<Option<SkipReason>> {
    use crate::store::{entities::subscription_run as runs, records};
    let Some(run) = runs::Entity::find_by_id(&request.key.command_id)
        .one(tx)
        .await
        .map_err(|error| map_exclusion_error(error.into()))?
    else {
        return Ok(None);
    };
    if run.window_id.is_some() {
        return Ok(None);
    }
    let Some(ext) = records::read_subscription_ext_in(
        tx,
        &request.space.workspace_id,
        &request.plugin_id,
        &run.subscription_item_id,
    )
    .await
    .map_err(map_exclusion_error)?
    else {
        return Ok(None);
    };
    if ext.completed_targets.is_empty() && ext.quarantined_targets.is_empty() {
        return Ok(None);
    }
    let target =
        match weft_ingest::jobs::JobStore::target_connection(tx, &request.key, target_key).await {
            Ok(target) => target,
            Err(weft_ingest::jobs::JobError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
    let completed = ext
        .completed_targets
        .get(&target.source.id)
        .is_some_and(|recorded| recorded == &target.source.version);
    let quarantined = ext
        .quarantined_targets
        .get(&target.source.id)
        .is_some_and(|recorded| recorded.version == target.source.version);
    if quarantined || !completed {
        return Ok(quarantined.then_some(SkipReason::Quarantined));
    }
    // The completion map is bounded and can outlive local file availability.
    // Recheck the exact ledger version under the same publication transaction.
    use sea_orm::sea_query::{Alias, ExprTrait, Query};
    let mut q = Query::select();
    q.columns(["file", "file_hash"].map(Alias::new))
        .from(Alias::new("weft_publication_object"))
        .and_where(Expr::col(Alias::new("namespace")).eq(request.key.namespace.as_str()))
        .and_where(
            Expr::col(Alias::new("publication_scope")).eq(request.publication_scope.as_str()),
        )
        .and_where(Expr::col(Alias::new("target_key")).eq(target_key))
        .and_where(Expr::col(Alias::new("source_version")).eq(target.source.version.as_str()))
        .and_where(Expr::col(Alias::new("kind")).eq("file"));
    let Some(row) = tx.query_one(&q).await? else {
        return Ok(None);
    };
    let bytes: Vec<u8> = row.try_get("", "file")?;
    let file: ItemFile =
        serde_json::from_slice(&bytes).map_err(|_| weft_ingest::jobs::JobError::Schema)?;
    if row.try_get::<String>("", "file_hash")? != file.hash
        || target.source.size.is_some_and(|size| size != file.size)
    {
        return Ok(None);
    }
    Ok(
        weft_storage::file_lifecycle::has_ready_file_in(tx, &file.hash, file.size)
            .await?
            .then_some(SkipReason::AlreadyDownloaded),
    )
}

impl ManagementStore {
    /// The host may run this on admission and in idle maintenance. This ends
    /// restoration rights before per-node release can evaluate the retained version.
    pub async fn expire_recently_deleted(&self) -> Result<u64> {
        let tx = self.begin().await?;
        let result = async { expire(&tx, None, now_ms()?).await }.await;
        store::finish(tx, result).await
    }

    #[cfg(test)]
    pub(crate) async fn expire_recently_deleted_at_for_test(&self, now: i64) -> Result<u64> {
        let tx = self.begin().await?;
        let result = async { expire(&tx, None, now).await }.await;
        store::finish(tx, result).await
    }

    /// Proof read on the same lifecycle-fenced transaction as the release decision.
    pub async fn recently_deleted_retains_file_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        hash: &str,
    ) -> Result<bool> {
        Ok(entry::Entity::find()
            .select_only()
            .column(entry::Column::TrashId)
            .filter(entry::Column::State.eq(RECOVERABLE))
            .filter(entry::Column::FileHash.eq(hash))
            .into_tuple::<String>()
            .one(tx)
            .await?
            .is_some())
    }

    /// Whole-member deletion suppression (`source_variant_key IS NULL`), independent of
    /// account, version, or bytes. Single-variant deletions do not trigger whole-member
    /// suppression while sibling variants remain live.
    pub async fn recently_deleted_excludes_publication_in_transaction(
        tx: &impl ConnectionTrait,
        workspace: &str,
        source_member_key: &str,
    ) -> Result<bool> {
        Ok(entry::Entity::find()
            .select_only()
            .column(entry::Column::TrashId)
            .filter(entry::Column::Workspace.eq(workspace))
            .filter(entry::Column::SourceMemberKey.eq(source_member_key))
            .filter(entry::Column::SourceVariantKey.is_null())
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .into_tuple::<String>()
            .one(tx)
            .await?
            .is_some())
    }

    /// Representation-level deletion suppression: returns true if EITHER the whole
    /// canonical member (`source_variant_key IS NULL`) OR the specific `variant_key`
    /// has an active (`RECOVERABLE` or `EXPIRED`) deletion record.
    pub async fn recently_deleted_excludes_variant_in_transaction(
        tx: &impl ConnectionTrait,
        workspace: &str,
        source_member_key: &str,
        variant_key: &str,
    ) -> Result<bool> {
        Ok(entry::Entity::find()
            .select_only()
            .column(entry::Column::TrashId)
            .filter(entry::Column::Workspace.eq(workspace))
            .filter(entry::Column::SourceMemberKey.eq(source_member_key))
            .filter(
                sea_orm::Condition::any()
                    .add(entry::Column::SourceVariantKey.is_null())
                    .add(entry::Column::SourceVariantKey.eq(variant_key)),
            )
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .into_tuple::<String>()
            .one(tx)
            .await?
            .is_some())
    }

    /// Terminal records are ordered by trash ID and carry the exact candidate
    /// version for shared-content checks.
    pub async fn expired_member_page(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<RecentlyDeletedEntries> {
        validate_page(after, limit)?;
        let query = entry::Entity::find().filter(entry::Column::State.eq(EXPIRED));
        read_page(&self.connection, query, after, limit).await
    }

    /// Fail-closed pre-check confirming every trash record in a canonicalize receipt
    /// is still recoverable (or already restored by this exact undo command).
    pub(crate) async fn verify_trash_entries_recoverable(
        &self,
        scope: &TrashScope,
        expected: &[(String, u64, String)],
        now: i64,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            for (trash_id, deletion_revision, restore_command_id) in expected {
                let key = RecentlyDeletedKey {
                    workspace_id: scope.workspace.clone(),
                    trash_id: trash_id.clone(),
                    deletion_revision: *deletion_revision,
                    ..Default::default()
                };
                validate_key(scope, &key)?;
                let row = find(&tx, scope, &key).await?;
                match row.state {
                    RECOVERABLE => {
                        if now >= row.expires_at_ms {
                            return Err(Error::TrashExpired);
                        }
                    }
                    EXPIRED => return Err(Error::TrashExpired),
                    RESTORED => {
                        let existing = command::Entity::find_by_id((
                            scope.workspace.clone(),
                            scope.operator.clone(),
                            restore_command_id.clone(),
                        ))
                        .one(&tx)
                        .await?;
                        if existing.is_none() {
                            return Err(Error::Conflict);
                        }
                    }
                    _ => return Err(Error::Schema),
                }
            }
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    /// Move explicit canonicalized trash entries to expire at `now` while preserving the
    /// `trashed_at_ms + RETENTION_MS == expires_at_ms` entry invariant.
    pub(crate) async fn expire_canonicalized_trash_entries(
        &self,
        workspace: &str,
        trash_ids: &[String],
        now: i64,
    ) -> Result<u64> {
        if trash_ids.is_empty() {
            return Ok(0);
        }
        let adjusted_trashed_at_ms = now.checked_sub(RETENTION_MS).ok_or(Error::Capacity)?;
        let tx = self.begin().await?;
        let result = async {
            let mut due_count = 0u64;
            for chunk in trash_ids.chunks(128) {
                let rows = entry::Entity::find()
                    .filter(entry::Column::Workspace.eq(workspace))
                    .filter(entry::Column::TrashId.is_in(chunk.iter().cloned()))
                    .filter(entry::Column::State.eq(RECOVERABLE))
                    .order_by_asc(entry::Column::TrashId)
                    .all(&tx)
                    .await?;
                for row in rows {
                    if row.expires_at_ms > now {
                        let mut entry_val: RecentlyDeletedEntry = decode(&row.entry)?;
                        let mut deletion = entry_val.deletion.into_option().ok_or(Error::Schema)?;
                        deletion.trashed_at_ms = adjusted_trashed_at_ms;
                        deletion.expires_at_ms = now;
                        entry_val.deletion = Some(deletion).into();
                        let encoded = encode(&entry_val)?;
                        let updated = entry::Entity::update_many()
                            .col_expr(entry::Column::ExpiresAtMs, Expr::val(now))
                            .col_expr(entry::Column::Entry, Expr::val(encoded))
                            .filter(entry::Column::TrashId.eq(&row.trash_id))
                            .filter(entry::Column::Workspace.eq(workspace))
                            .filter(entry::Column::State.eq(RECOVERABLE))
                            .exec(&tx)
                            .await?;
                        if updated.rows_affected != 1 {
                            return Err(Error::Conflict);
                        }
                    }
                    due_count = due_count.saturating_add(1);
                }
            }
            Ok(due_count)
        }
        .await;
        store::finish(tx, result).await
    }
}

fn validate_page(after: &str, limit: u32) -> Result<()> {
    if limit == 0 || limit > store::MAX_PAGE {
        return Err(Error::Invalid("page limit must be 1 through 128"));
    }
    if !after.is_empty() {
        store::uuid(after)?;
    }
    Ok(())
}

async fn read_page(
    db: &impl ConnectionTrait,
    query: sea_orm::Select<entry::Entity>,
    after: &str,
    limit: u32,
) -> Result<RecentlyDeletedEntries> {
    let mut rows = query
        .filter(entry::Column::TrashId.gt(after))
        .order_by_asc(entry::Column::TrashId)
        .limit(u64::from(limit) + 1)
        .all(db)
        .await?;
    let next = if rows.len() > limit as usize {
        rows.pop();
        rows.last().ok_or(Error::Schema)?.trash_id.clone()
    } else {
        String::new()
    };
    Ok(RecentlyDeletedEntries {
        entries: rows.iter().map(decode_entry).collect::<Result<_>>()?,
        next,
        ..Default::default()
    })
}

impl Management {
    pub async fn delete_member(
        &self,
        scope: &TrashScope,
        request: TrashMemberRequest,
    ) -> Result<MemberTrashReceipt> {
        self.store
            .delete_member(&self.platform, scope, request, now_ms)
            .await
    }

    pub async fn restore_member(
        &self,
        scope: &TrashScope,
        request: RestoreMemberRequest,
    ) -> Result<MemberTrashReceipt> {
        self.store
            .restore_member(&self.platform, scope, request, now_ms)
            .await
    }

    pub async fn list_recently_deleted(
        &self,
        scope: &TrashScope,
        request: RecentlyDeletedPage,
    ) -> Result<RecentlyDeletedEntries> {
        store::known_fields(&request)?;
        scope.require(&request.workspace_id)?;
        validate_page(&request.after, request.limit)?;
        let tx = self.store.begin().await?;
        let result = async {
            let now = now_ms()?;
            expire(&tx, Some(&scope.workspace), now).await?;
            let revision = directory::revision(&tx, scope).await?;
            if request
                .expected_revision
                .is_some_and(|expected| expected != revision)
            {
                return Ok(None);
            }
            let query = scope_entries(scope).filter(entry::Column::State.eq(RECOVERABLE));
            let mut page = read_page(&tx, query, &request.after, request.limit).await?;
            page.revision = revision;
            page.next_expiry_ms = directory::next_deadline(&tx, scope).await?;
            page.observed_at_ms = now;
            Ok(Some(page))
        }
        .await;
        store::finish(tx, result).await?.ok_or(Error::Conflict)
    }

    pub async fn get_recently_deleted(
        &self,
        scope: &TrashScope,
        key: RecentlyDeletedKey,
    ) -> Result<RecentlyDeletedEntry> {
        validate_key(scope, &key)?;
        let tx = self.store.begin().await?;
        let result = async {
            expire(&tx, Some(&scope.workspace), now_ms()?).await?;
            let row = find(&tx, scope, &key).await?;
            Ok(if row.state == RECOVERABLE {
                Some(decode_entry(&row)?)
            } else {
                None
            })
        }
        .await;
        store::finish(tx, result).await?.ok_or(Error::NotFound)
    }
}
