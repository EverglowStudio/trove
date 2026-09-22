use super::entities::{account_gate, command, dispatch, operation, source_guard};
use crate::Result;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, EntityTrait, QuerySelect, Schema, sea_query::Index,
};

pub(crate) const TABLES: [&str; 5] = [
    "trove_management_external_operation",
    "trove_management_external_command",
    "trove_management_external_dispatch",
    "trove_management_external_source_guard",
    "trove_management_account_gate",
];

/// Called only by creation of the single final Management2 layout.
pub(crate) async fn create(tx: &DatabaseTransaction) -> Result<()> {
    let schema = Schema::new(tx.get_database_backend());
    for table in [
        schema.create_table_from_entity(operation::Entity),
        schema.create_table_from_entity(command::Entity),
        schema.create_table_from_entity(dispatch::Entity),
        schema.create_table_from_entity(source_guard::Entity),
        schema.create_table_from_entity(account_gate::Entity),
    ] {
        tx.execute(&table).await?;
    }
    tx.execute(
        Index::create()
            .name("trove_management_external_owner_page")
            .table(operation::Entity)
            .col(operation::Column::NodeId)
            .col(operation::Column::Id),
    )
    .await?;
    tx.execute(
        Index::create()
            .name("trove_management_external_source_page")
            .table(operation::Entity)
            .col(operation::Column::SourceId)
            .col(operation::Column::Id),
    )
    .await?;
    tx.execute(
        Index::create()
            .name("trove_management_external_dispatch_page")
            .table(dispatch::Entity)
            .col(dispatch::Column::OperationId)
            .col(dispatch::Column::Id),
    )
    .await?;
    tx.execute(
        Index::create()
            .name("trove_management_external_recovery")
            .table(dispatch::Entity)
            .col(dispatch::Column::NodeId)
            .col(dispatch::Column::Phase)
            .col(dispatch::Column::Id),
    )
    .await?;
    tx.execute(
        Index::create()
            .name("trove_management_external_confirmation_once")
            .table(dispatch::Entity)
            .col(dispatch::Column::ConfirmationId)
            .unique(),
    )
    .await?;
    Ok(())
}

/// Column probing is read-only. A missing column is never repaired here.
pub(crate) async fn validate_layout(db: &impl ConnectionTrait) -> Result<()> {
    operation::Entity::find().limit(0).all(db).await?;
    command::Entity::find().limit(0).all(db).await?;
    dispatch::Entity::find().limit(0).all(db).await?;
    source_guard::Entity::find().limit(0).all(db).await?;
    account_gate::Entity::find().limit(0).all(db).await?;
    Ok(())
}
