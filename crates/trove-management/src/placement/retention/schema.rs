use super::{RetentionRecord, validation::encode};
use crate::{Error, Result};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, Schema,
};

pub(crate) const TABLE: &str = "trove_management_retention";
pub(super) mod row {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_retention")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub key: String,
        pub node_id: String,
        pub hash: String,
        pub size: i64,
        pub revision: i64,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) async fn create(tx: &sea_orm::DatabaseTransaction) -> Result<()> {
    tx.execute(&Schema::new(tx.get_database_backend()).create_table_from_entity(row::Entity))
        .await?;
    tx.execute(
        sea_orm::sea_query::Index::create()
            .name("trove_retention_hash_node")
            .table(row::Entity)
            .col(row::Column::Hash)
            .col(row::Column::NodeId),
    )
    .await?;
    Ok(())
}

pub(crate) async fn validate_layout(connection: &impl ConnectionTrait) -> Result<()> {
    row::Entity::find().limit(0).all(connection).await?;
    Ok(())
}

pub(super) fn decode(row: row::Model) -> Result<RetentionRecord> {
    if row.payload.len() > weft_storage::jobs::MAX_CONTROL_BYTES {
        return Err(Error::Schema);
    }
    let value: RetentionRecord = serde_json::from_slice(&row.payload).map_err(|_| Error::Schema)?;
    value.validate()?;
    if row.key != value.request.key().storage_key()?
        || row.node_id != value.request.target_node_id
        || row.hash != value.request.artifact.output.file.hash
        || row.size != value.request.artifact.output.file.size as i64
        || row.revision != value.revision as i64
        || row.payload != encode(&value)?
    {
        return Err(Error::Schema);
    }
    Ok(value)
}

pub(crate) async fn check(connection: &impl ConnectionTrait, node: Option<&str>) -> Result<()> {
    let mut after = String::new();
    loop {
        let rows = row::Entity::find()
            .filter(row::Column::Key.gt(&after))
            .order_by_asc(row::Column::Key)
            .limit(u64::from(crate::store::MAX_PAGE))
            .all(connection)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            after = row.key.clone();
            let record = decode(row)?;
            if node.is_some_and(|n| n != record.request.target_node_id) {
                return Err(Error::Schema);
            }
            // No CAS or current Item check: these are historical obligations.
            // A new Ensure always checks the current metadata and full bytes.
        }
    }
}
