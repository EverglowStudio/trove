//! Exact read of the existing Item projection, never a second catalog or Ready writer.
use super::{
    RetentionRequest,
    validation::{covers, valid_version},
};
use crate::{Error, Result};
use sea_orm::{
    ConnectionTrait, DbBackend,
    sea_query::{Alias, Expr, ExprTrait, LockType, Query},
};
use weft_storage::items::ItemVersion;

/// SQLite's original Immediate transaction and PG's row share locks prevent a
/// replacement between this check and retention commit. The CAS reader stays
/// pinned outside SQL. No network, disk scan, or actor wait occurs under SQL.
pub(super) async fn require(
    connection: &impl ConnectionTrait,
    request: &RetentionRequest,
) -> Result<ItemVersion> {
    let file = &request.artifact.output;
    let space = file.space();
    let mut query = Query::select();
    query
        .column(Alias::new("applied_version"))
        .from(Alias::new("weft_item_space"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id));
    if connection.get_database_backend() == DbBackend::Postgres {
        query.lock(LockType::Share);
    }
    let row = connection.query_one(&query).await?.ok_or(Error::NotFound)?;
    let bytes: Vec<u8> = row.try_get("", "applied_version")?;
    if bytes.len() > weft_storage::jobs::MAX_CONTROL_BYTES {
        return Err(Error::Schema);
    }
    let applied: ItemVersion = serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
    if !valid_version(&applied) || !covers(&applied, &file.required_applied) {
        return Err(Error::Conflict);
    }
    // Match the platform mutation lock order: space before Item.
    // The Item projection uses a local space key and binary UUID identity.
    let space_id = Query::select()
        .column(Alias::new("space_id"))
        .from(Alias::new("weft_item_space_key"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id))
        .to_owned();
    let item_id = uuid::Uuid::parse_str(&file.item_id)
        .map_err(|_| Error::Invalid("canonical UUID required"))?
        .as_bytes()
        .to_vec();
    let mut query = Query::select();
    query
        .columns(["alive", "kind", "file_hash", "file_size", "media_type"].map(Alias::new))
        .from(Alias::new("weft_item"))
        .and_where(
            Expr::col(Alias::new("space_id")).eq(Expr::SubQuery(None, Box::new(space_id.into()))),
        )
        .and_where(Expr::col(Alias::new("item_id")).eq(item_id));
    if connection.get_database_backend() == DbBackend::Postgres {
        query.lock(LockType::Share);
    }
    let row = connection.query_one(&query).await?.ok_or(Error::NotFound)?;
    if !row.try_get::<bool>("", "alive")?
        || row.try_get::<String>("", "kind")? != "file"
        || row.try_get::<Option<String>>("", "file_hash")?.as_ref() != Some(&file.file.hash)
        || row.try_get::<Option<i64>>("", "file_size")? != Some(file.file.size as i64)
        || row.try_get::<Option<String>>("", "media_type")?.as_ref() != Some(&file.file.media_type)
    {
        return Err(Error::Conflict);
    }
    // Each node's journal epoch is local. Only the source Peer is compared to
    // request.space_epoch; a target's unrelated journal must not be compared.
    Ok(applied)
}
