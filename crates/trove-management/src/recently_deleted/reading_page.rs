//! A direct scan may rediscover a primary page that already has the exact
//! published version. This decision cannot reserve a slot or upgrade quality.
use super::{
    ManagementStore, item_error, map_exclusion_error,
    ownership::edge_variant_key,
    ready_publication,
    schema::{file_owner, publication_owner},
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, EntityTrait,
    sea_query::{Expr, ExprTrait, JoinType, Query},
};
use trove_core::library::{
    ItemFile, ItemSpaceKey,
    catalog::{
        ARTIFACT_FILE_RELATION, EXTERNAL_ID_PROPERTY, facts::MEDIA_ROLE, identity,
        projection::PublicationMetadata,
    },
};
use weft_ingest::jobs::{JobError, JobResult, JobStore, SkipReason, SubmitJob};
use weft_storage::items::publication::{
    lock_existing_publication_space, publication_edges_to, publication_item,
};

pub(super) async fn replay(
    tx: &DatabaseTransaction,
    request: &SubmitJob,
    slot: &publication_owner::Model,
) -> JobResult<SkipReason> {
    let source = JobStore::target_connection(tx, &request.key, &slot.target_key)
        .await?
        .source;
    let metadata =
        PublicationMetadata::parse(&source.public_metadata).map_err(|_| JobError::Conflict)?;
    if source.directory
        || source.version.trim().is_empty()
        || source.size.is_none()
        || !metadata.is_direct_reading_page()
    {
        return Err(JobError::Conflict);
    }
    for variant in [slot.variant_key.as_str(), metadata.variant_key()] {
        if ManagementStore::recently_deleted_excludes_variant_in_transaction(
            tx,
            &slot.workspace,
            &slot.member_key,
            variant,
        )
        .await
        .map_err(map_exclusion_error)?
        {
            return Ok(SkipReason::Suppressed);
        }
    }
    let (id, file) = ready_publication(tx, request, &slot.target_key, &source)
        .await?
        .ok_or(JobError::Conflict)?;
    let owner = file_owner::Entity::find_by_id((slot.workspace.clone(), id.clone()))
        .one(tx)
        .await?
        .ok_or(JobError::Conflict)?;
    if !identity::providers_equivalent(&slot.source_provider, &owner.source_provider)
        || owner.work_key != slot.work_key
        || owner.member_key != slot.member_key
        || owner.variant_key != slot.variant_key
        || !visible_page(tx, &request.space, slot, &id, &file)
            .await
            .map_err(map_exclusion_error)?
    {
        return Err(JobError::Conflict);
    }
    Ok(SkipReason::AlreadyDownloaded)
}

// Catalog projection can deduplicate equal bytes onto another File. Require
// both the live ledger File and a visible binding of these bytes to this member.
async fn visible_page(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    slot: &publication_owner::Model,
    id: &str,
    file: &ItemFile,
) -> crate::Result<bool> {
    if lock_existing_publication_space(tx, space)
        .await
        .map_err(item_error)?
        .is_none()
        || !publication_item(tx, space, id)
            .await
            .map_err(item_error)?
            .is_some_and(|item| item.summary.alive && item.summary.file.as_ref() == Some(file))
    {
        return Ok(false);
    }
    let query = Query::select()
        .column(("i", "item_id"))
        .from_as("weft_item", "i")
        .join_as(
            JoinType::InnerJoin,
            "weft_item_space_key",
            "s",
            Expr::col(("i", "space_id")).equals(("s", "space_id")),
        )
        .and_where(Expr::col(("s", "app_id")).eq(&space.app_id))
        .and_where(Expr::col(("s", "workspace_id")).eq(&space.workspace_id))
        .and_where(Expr::col(("i", "file_hash")).eq(&file.hash))
        .and_where(
            Expr::col(("i", "file_size"))
                .eq(i64::try_from(file.size).map_err(|_| crate::Error::Schema)?),
        )
        .and_where(Expr::col(("i", "alive")).eq(true))
        .limit(u64::from(crate::store::MAX_PAGE))
        .to_owned();
    for row in tx.query_all(&query).await? {
        let bytes: Vec<u8> = row.try_get_by_index(0)?;
        let child = uuid::Uuid::from_slice(&bytes)
            .map_err(|_| crate::Error::Schema)?
            .to_string();
        for edge in publication_edges_to(
            tx,
            space,
            &child,
            ARTIFACT_FILE_RELATION,
            None,
            crate::store::MAX_PAGE,
        )
        .await
        .map_err(item_error)?
        {
            if edge.visible
                && edge_variant_key(&edge) == slot.variant_key
                && edge
                    .properties
                    .get(MEDIA_ROLE)
                    .and_then(serde_json::Value::as_str)
                    == Some("primary")
                && let Some(parent) = publication_item(tx, space, &edge.parent)
                    .await
                    .map_err(item_error)?
                && parent
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(serde_json::Value::as_str)
                    == Some(slot.member_key.as_str())
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
