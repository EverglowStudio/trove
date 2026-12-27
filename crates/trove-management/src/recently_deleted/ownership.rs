//! Atomic write-ownership reservations for `trove:file` items and publication slots.
//!
//! Enforces two invariants:
//! 1. Before `weft-ingest` can execute `SetFile` onto a reused `(namespace, publication_scope, target_key)`
//!    slot, the incoming logical owner `(source_provider, work_key, member_key, variant_key)` must match
//!    any previously reserved owner for that slot or fail closed with `Error::Conflict`.
//! 2. Before catalog projection binds a `trove:file` item, `(workspace, file_item_id)` is reserved
//!    atomically via primary-key conflict detection so concurrent projections on an unbound File can
//!    never link it into two unrelated logical members.
use super::{
    schema::{file_owner, publication_owner},
    *,
};
use sea_orm::{ActiveModelTrait, sea_query::OnConflict};
use std::collections::BTreeSet;
use trove_core::library::{
    ItemEdge,
    catalog::{
        ARTIFACT_FILE_RELATION, EXTERNAL_ID_PROPERTY,
        facts::{DEFAULT_VARIANT_KEY, VARIANT_KEY},
        identity,
    },
};
use weft_ingest::jobs::{JobStore, PublicationRef, SourceTarget, SubmitJob};
use weft_storage::items::publication::{publication_edges_to, publication_item};

const TARGET_OWNER_TAG: &str = "trove:member-target";
const LOCAL_SLOT_TARGET_TAG: &str = "trove:local-slot-target";
const UNPARSED_TARGET_TAG: &str = "trove:unparsed-target";

/// Canonical logical owner tuple for a writable `trove:file` item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LogicalFileOwner {
    pub source_provider: String,
    pub work_key: String,
    pub member_key: String,
    pub variant_key: String,
}

pub(crate) fn edge_variant_key(edge: &ItemEdge) -> &str {
    edge.properties
        .get(VARIANT_KEY)
        .and_then(serde_json::Value::as_str)
        .unwrap_or(DEFAULT_VARIANT_KEY)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ParsedTargetIdentity {
    Owned {
        work_key: String,
        member_key: String,
        variant_key: String,
        target_key: String,
    },
    LocalSlot {
        slot_key: String,
        target_key: String,
    },
    Unparsed {
        target_key: String,
    },
    LegacyMember {
        member_key: String,
        variant_key: String,
    },
}

pub(crate) fn encode_target_identity(
    work_key: &str,
    member_key: &str,
    variant_key: &str,
    target_key: &str,
) -> Result<String> {
    serde_json::to_string(&(
        TARGET_OWNER_TAG,
        work_key,
        member_key,
        variant_key,
        target_key,
    ))
    .map_err(|_| Error::Schema)
}

pub(crate) fn encode_local_slot_target_identity(
    slot_key: &str,
    target_key: &str,
) -> Result<String> {
    serde_json::to_string(&(LOCAL_SLOT_TARGET_TAG, slot_key, target_key)).map_err(|_| Error::Schema)
}

pub(crate) fn encode_unparsed_target_identity(target_key: &str) -> Result<String> {
    serde_json::to_string(&(UNPARSED_TARGET_TAG, target_key)).map_err(|_| Error::Schema)
}

pub(crate) fn parse_target_identity(identity: &str) -> ParsedTargetIdentity {
    // Use owned `String` elements because `work_key` and `member_key` contain escaped JSON quotes.
    if let Ok((tag, work_key, member_key, variant_key, target_key)) =
        serde_json::from_str::<(String, String, String, String, String)>(identity)
        && tag == TARGET_OWNER_TAG
    {
        return ParsedTargetIdentity::Owned {
            work_key,
            member_key,
            variant_key,
            target_key,
        };
    }
    if let Ok((tag, slot_key, target_key)) =
        serde_json::from_str::<(String, String, String)>(identity)
        && tag == LOCAL_SLOT_TARGET_TAG
    {
        return ParsedTargetIdentity::LocalSlot {
            slot_key,
            target_key,
        };
    }
    if let Ok((tag, target_key)) = serde_json::from_str::<(String, String)>(identity)
        && tag == UNPARSED_TARGET_TAG
    {
        return ParsedTargetIdentity::Unparsed { target_key };
    }
    ParsedTargetIdentity::LegacyMember {
        member_key: identity.to_owned(),
        variant_key: DEFAULT_VARIANT_KEY.to_owned(),
    }
}

impl ManagementStore {
    /// Fail closed if an unparsed/malformed target attempts to overwrite an already-reserved
    /// publication slot via `SetFile`.
    pub(crate) async fn ensure_unparsed_slot_unbound_in_transaction(
        tx: &DatabaseTransaction,
        reference: &PublicationRef,
    ) -> Result<()> {
        let existing = publication_owner::Entity::find_by_id((
            reference.namespace.clone(),
            reference.publication_scope.clone(),
            reference.target_key.clone(),
        ))
        .one(tx)
        .await?;
        if existing.is_some() {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Read-only exclusion check, repeated under the publication fence. A
    /// different variant can only settle as a skip, never acquire the slot.
    pub(super) async fn check_subscription_owner(
        tx: &DatabaseTransaction,
        reference: &PublicationRef,
        request: &SubmitJob,
        owner: &LogicalFileOwner,
    ) -> weft_ingest::jobs::JobResult<Option<SkipReason>> {
        use weft_ingest::jobs::JobError;
        let Some(current) = publication_owner::Entity::find_by_id((
            reference.namespace.clone(),
            reference.publication_scope.clone(),
            reference.target_key.clone(),
        ))
        .one(tx)
        .await?
        else {
            return Ok(None);
        };
        if current.workspace != request.space.workspace_id
            || !identity::providers_equivalent(&current.source_provider, &owner.source_provider)
            || current.work_key != owner.work_key
            || current.member_key != owner.member_key
        {
            return Err(JobError::Conflict);
        }
        if current.variant_key == owner.variant_key {
            return Ok(None);
        }
        if current.variant_key == DEFAULT_VARIANT_KEY
            && owner.variant_key == trove_core::library::catalog::projection::RESIZED_VARIANT
            && request.incremental.is_some()
            && !identity::is_local_provider(&owner.source_provider)
        {
            return reading_page::replay(tx, request, &current).await.map(Some);
        }
        Err(JobError::Conflict)
    }

    /// Atomically reserve or verify the logical owner for `(namespace, publication_scope, target_key)`
    /// inside a serialized `ManagementStore::begin()` transaction.
    pub(crate) async fn reserve_publication_owner_in_transaction(
        tx: &DatabaseTransaction,
        reference: &PublicationRef,
        workspace: &str,
        owner: &LogicalFileOwner,
        source_identity: Option<&str>,
    ) -> Result<()> {
        let model = publication_owner::ActiveModel {
            namespace: Set(reference.namespace.clone()),
            publication_scope: Set(reference.publication_scope.clone()),
            target_key: Set(reference.target_key.clone()),
            workspace: Set(workspace.to_owned()),
            source_provider: Set(owner.source_provider.clone()),
            work_key: Set(owner.work_key.clone()),
            member_key: Set(owner.member_key.clone()),
            variant_key: Set(owner.variant_key.clone()),
            source_identity: Set(source_identity.map(str::to_owned)),
        };
        publication_owner::Entity::insert(model)
            .on_conflict(
                OnConflict::columns([
                    publication_owner::Column::Namespace,
                    publication_owner::Column::PublicationScope,
                    publication_owner::Column::TargetKey,
                ])
                .do_nothing()
                .to_owned(),
            )
            .exec_without_returning(tx)
            .await?;

        let current = publication_owner::Entity::find_by_id((
            reference.namespace.clone(),
            reference.publication_scope.clone(),
            reference.target_key.clone(),
        ))
        .one(tx)
        .await?
        .ok_or(Error::Schema)?;

        if current.workspace != workspace
            || !identity::providers_equivalent(&current.source_provider, &owner.source_provider)
            || current.work_key != owner.work_key
            || current.member_key != owner.member_key
            || current.variant_key != owner.variant_key
        {
            return Err(Error::Conflict);
        }
        if let Some(identity) = source_identity
            && current.source_identity.is_none()
        {
            let mut active: publication_owner::ActiveModel = current.into();
            active.source_identity = Set(Some(identity.to_owned()));
            active.update(tx).await?;
        }
        Ok(())
    }

    /// Atomically reserve or verify logical ownership of `file_item_id` inside `tx`.
    /// Checks any existing `trove_management_file_owner` row AND any pre-existing catalog
    /// `trove:representation` edges so concurrent projections on an unbound File cannot race.
    pub(crate) async fn reserve_file_owner_in_transaction(
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        file_item_id: &str,
        owner: &LogicalFileOwner,
    ) -> Result<()> {
        if let Some(existing) =
            file_owner::Entity::find_by_id((space.workspace_id.clone(), file_item_id.to_owned()))
                .one(tx)
                .await?
        {
            if !identity::providers_equivalent(&existing.source_provider, &owner.source_provider)
                || existing.work_key != owner.work_key
                || existing.member_key != owner.member_key
                || existing.variant_key != owner.variant_key
            {
                return Err(Error::Conflict);
            }
            return Ok(());
        }

        // Guard against File items that were bound directly in the catalog graph
        // before a `trove_management_file_owner` reservation existed.
        let mut after: Option<String> = None;
        loop {
            let page = publication_edges_to(
                tx,
                space,
                file_item_id,
                ARTIFACT_FILE_RELATION,
                after.as_deref(),
                store::MAX_PAGE,
            )
            .await
            .map_err(item_error)?;
            let full = page.len() == store::MAX_PAGE as usize;
            after = page.last().map(|edge| edge.id.clone());
            for edge in page {
                let parent = publication_item(tx, space, &edge.parent)
                    .await
                    .map_err(item_error)?;
                let parent_key = parent
                    .as_ref()
                    .and_then(|item| item.properties.get(EXTERNAL_ID_PROPERTY))
                    .and_then(serde_json::Value::as_str);
                let bound_variant = edge_variant_key(&edge);
                if parent_key == Some(owner.member_key.as_str())
                    && bound_variant == owner.variant_key
                {
                    continue;
                }
                if edge.visible {
                    return Err(Error::Conflict);
                }
                if !edge.alive
                    && let Some(other_key) = parent_key
                    && ManagementStore::recently_deleted_excludes_variant_in_transaction(
                        tx,
                        &space.workspace_id,
                        other_key,
                        bound_variant,
                    )
                    .await?
                {
                    return Err(Error::Conflict);
                }
            }
            if !full {
                break;
            }
        }

        let model = file_owner::ActiveModel {
            workspace: Set(space.workspace_id.clone()),
            file_item_id: Set(file_item_id.to_owned()),
            source_provider: Set(owner.source_provider.clone()),
            work_key: Set(owner.work_key.clone()),
            member_key: Set(owner.member_key.clone()),
            variant_key: Set(owner.variant_key.clone()),
        };
        file_owner::Entity::insert(model)
            .on_conflict(
                OnConflict::columns([
                    file_owner::Column::Workspace,
                    file_owner::Column::FileItemId,
                ])
                .do_nothing()
                .to_owned(),
            )
            .exec_without_returning(tx)
            .await?;

        let current =
            file_owner::Entity::find_by_id((space.workspace_id.clone(), file_item_id.to_owned()))
                .one(tx)
                .await?
                .ok_or(Error::Schema)?;
        if !identity::providers_equivalent(&current.source_provider, &owner.source_provider)
            || current.work_key != owner.work_key
            || current.member_key != owner.member_key
            || current.variant_key != owner.variant_key
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Pre-ingest ownership gate: validates and reserves `(namespace, publication_scope, target_key)`
    /// AND checks any already-published File item in Weft's ledger BEFORE ingest can run `SetFile`.
    pub(crate) async fn reserve_publication_owner(
        &self,
        jobs: &JobStore,
        request: &SubmitJob,
        delegated_owner: Option<&crate::external::DelegatedPublicationOwner>,
        target: &SourceTarget,
    ) -> Result<()> {
        if target.directory {
            return Ok(());
        }
        let effective_provider = match delegated_owner {
            Some(owner) => {
                crate::external::codec::valid_delegated_provider_id(&owner.provider)?;
                owner.provider.as_str()
            }
            None => request.plugin_id.as_str(),
        };
        let owner = if identity::is_local_provider(effective_provider) {
            let local_target =
                crate::runtime::scheduler::publications::resolve_local_target_metadata(
                    self,
                    &request.space.workspace_id,
                    effective_provider,
                    target,
                    None,
                )
                .await?;
            let (work_key, member_key, variant_key) =
                crate::runtime::scheduler::publications::local_target_owner_keys(
                    effective_provider,
                    &local_target,
                )?;
            LogicalFileOwner {
                source_provider: effective_provider.to_owned(),
                work_key,
                member_key,
                variant_key,
            }
        } else {
            let Some(owner) = crate::runtime::scheduler::publications::resolve_target_owner(
                &request.plugin_id,
                delegated_owner,
                target,
            )?
            else {
                return Ok(());
            };
            owner
        };
        let reference = PublicationRef {
            namespace: request.key.namespace.clone(),
            publication_scope: request.publication_scope.clone(),
            target_key: target.key(),
        };
        // Read Weft's publication ledger before opening our write transaction to avoid
        // holding two connections concurrently on SQLite (max_connections = 1).
        let existing_object = jobs.publication_object(&reference).await?;
        let source_identity = encode_target_identity(
            &owner.work_key,
            &owner.member_key,
            &owner.variant_key,
            &reference.target_key,
        )?;
        let tx = self.begin().await?;
        let result = async {
            Self::reserve_publication_owner_in_transaction(
                &tx,
                &reference,
                &request.space.workspace_id,
                &owner,
                Some(&source_identity),
            )
            .await?;
            if let Some(object) = existing_object.as_ref() {
                Self::reserve_file_owner_in_transaction(
                    &tx,
                    &request.space,
                    &object.item_id,
                    &owner,
                )
                .await?;
            }
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    /// Atomic reservation executed during projection before binding a `trove:file` item.
    pub(crate) async fn reserve_file_ownership(
        &self,
        space: &ItemSpaceKey,
        reference: Option<&PublicationRef>,
        file_item_id: &str,
        owner: &LogicalFileOwner,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            if let Some(reference) = reference {
                let source_identity = encode_target_identity(
                    &owner.work_key,
                    &owner.member_key,
                    &owner.variant_key,
                    &reference.target_key,
                )?;
                Self::reserve_publication_owner_in_transaction(
                    &tx,
                    reference,
                    &space.workspace_id,
                    owner,
                    Some(&source_identity),
                )
                .await?;
            }
            Self::reserve_file_owner_in_transaction(&tx, space, file_item_id, owner).await
        }
        .await;
        store::finish(tx, result).await
    }

    /// Transfer recorded `trove:file` ownership during `local -> provider` promotion.
    pub(crate) async fn transfer_file_ownership_in_transaction(
        tx: &DatabaseTransaction,
        workspace: &str,
        file_item_id: &str,
        new_owner: &LogicalFileOwner,
    ) -> Result<()> {
        let model = file_owner::ActiveModel {
            workspace: Set(workspace.to_owned()),
            file_item_id: Set(file_item_id.to_owned()),
            source_provider: Set(new_owner.source_provider.clone()),
            work_key: Set(new_owner.work_key.clone()),
            member_key: Set(new_owner.member_key.clone()),
            variant_key: Set(new_owner.variant_key.clone()),
        };
        file_owner::Entity::insert(model)
            .on_conflict(
                OnConflict::columns([
                    file_owner::Column::Workspace,
                    file_owner::Column::FileItemId,
                ])
                .update_columns([
                    file_owner::Column::SourceProvider,
                    file_owner::Column::WorkKey,
                    file_owner::Column::MemberKey,
                    file_owner::Column::VariantKey,
                ])
                .to_owned(),
            )
            .exec_without_returning(tx)
            .await?;
        Ok(())
    }

    /// Return all `weft_ingest` target-exclusion source identities recorded for `(workspace, member_key, variant_key)`.
    pub(crate) async fn source_identities_for_member_in_transaction(
        tx: &DatabaseTransaction,
        workspace: &str,
        member_key: &str,
        variant_key: Option<&str>,
    ) -> Result<BTreeSet<String>> {
        let mut query = publication_owner::Entity::find()
            .filter(publication_owner::Column::Workspace.eq(workspace))
            .filter(publication_owner::Column::MemberKey.eq(member_key));
        if let Some(variant) = variant_key {
            query = query.filter(publication_owner::Column::VariantKey.eq(variant));
        }
        let rows = query.all(tx).await?;
        let mut identities = BTreeSet::new();
        let mut local_members_by_provider: std::collections::BTreeMap<
            String,
            Vec<crate::store::records::PersistedLocalMember>,
        > = std::collections::BTreeMap::new();
        for row in rows {
            if let Some(source_identity) = row.source_identity {
                identities.insert(source_identity);
            }
            if identity::is_local_provider(&row.source_provider) {
                if !local_members_by_provider.contains_key(&row.source_provider) {
                    let entries = crate::store::records::list_local_members_for_provider_in(
                        tx,
                        workspace,
                        &row.source_provider,
                    )
                    .await?;
                    local_members_by_provider.insert(row.source_provider.clone(), entries);
                }
                if let Some(entries) = local_members_by_provider.get(&row.source_provider) {
                    for entry in entries {
                        if let Ok((work_key, persisted_member_key, persisted_variant_key)) =
                            crate::runtime::scheduler::publications::local_target_owner_keys(
                                &row.source_provider,
                                &entry.metadata,
                            )
                            && work_key == row.work_key
                            && persisted_member_key == row.member_key
                            && persisted_variant_key == row.variant_key
                        {
                            identities.insert(encode_local_slot_target_identity(
                                &entry.slot_key,
                                &row.target_key,
                            )?);
                        }
                    }
                }
            }
        }
        identities.insert(member_key.to_owned());
        Ok(identities)
    }
}
