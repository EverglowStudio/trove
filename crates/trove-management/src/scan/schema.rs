//! DDL fragments composed only by the Management2 schema owner.
use super::entities::*;
use sea_orm::{
    DbBackend, Schema,
    sea_query::{Index, IndexCreateStatement, TableCreateStatement},
};

pub(crate) const TABLES: &[&str] = &[
    "trove_management_scan_scope",
    "trove_management_scan_head",
    "trove_management_scan_state_set",
    "trove_management_scan_state_entry",
    "trove_management_scan",
    "trove_management_scan_run_head",
    "trove_management_scan_step",
    "trove_management_scan_page",
    "trove_management_scan_page_part",
    "trove_management_scan_record",
    "trove_management_scan_outcome",
    "trove_management_source_object",
    "trove_management_scan_target_proof",
];

pub(crate) fn tables(backend: DbBackend) -> Vec<TableCreateStatement> {
    let s = Schema::new(backend);
    vec![
        s.create_table_from_entity(scope::Entity),
        s.create_table_from_entity(head::Entity),
        s.create_table_from_entity(state_set::Entity),
        s.create_table_from_entity(state_entry::Entity),
        s.create_table_from_entity(run::Entity),
        s.create_table_from_entity(run_head::Entity),
        s.create_table_from_entity(step::Entity),
        s.create_table_from_entity(page::Entity),
        s.create_table_from_entity(page_part::Entity),
        s.create_table_from_entity(record::Entity),
        s.create_table_from_entity(outcome::Entity),
        s.create_table_from_entity(object::Entity),
        s.create_table_from_entity(target_proof::Entity),
    ]
}

pub(crate) fn indexes() -> Vec<IndexCreateStatement> {
    vec![
        Index::create()
            .name("trove_scan_scope_source")
            .table(scope::Entity)
            .col(scope::Column::SourceId)
            .col(scope::Column::Id)
            .to_owned(),
        Index::create()
            .name("trove_scan_scope_run")
            .table(run::Entity)
            .col(run::Column::ScopeId)
            .col(run::Column::CommandId)
            .to_owned(),
        Index::create()
            .name("trove_scan_owner")
            .table(run::Entity)
            .col(run::Column::NodeId)
            .col(run::Column::State)
            .col(run::Column::CommandId)
            .to_owned(),
        Index::create()
            .name("trove_scan_record_page")
            .table(record::Entity)
            .col(record::Column::ScanId)
            .col(record::Column::PageKey)
            .col(record::Column::Ordinal)
            .to_owned(),
        Index::create()
            .name("trove_scan_record_source")
            .table(record::Entity)
            .col(record::Column::ScanId)
            .col(record::Column::ObjectKey)
            .col(record::Column::Ordinal)
            .to_owned(),
        Index::create()
            .name("trove_scan_record_position")
            .table(record::Entity)
            .col(record::Column::ScanId)
            .col(record::Column::PageKey)
            .col(record::Column::Position)
            .unique()
            .to_owned(),
        Index::create()
            .name("trove_scan_record_job")
            .table(record::Entity)
            .col(record::Column::JobCommandId)
            .unique()
            .to_owned(),
        Index::create()
            .name("trove_scan_sets")
            .table(state_set::Entity)
            .col(state_set::Column::ScopeId)
            .col(state_set::Column::Id)
            .to_owned(),
        Index::create()
            .name("trove_scan_entry_identity")
            .table(state_entry::Entity)
            .col(state_entry::Column::SetId)
            .col(state_entry::Column::SetDigest)
            .col(state_entry::Column::KeyDigest)
            .unique()
            .to_owned(),
        Index::create()
            .name("trove_scan_entry_page")
            .table(state_entry::Entity)
            .col(state_entry::Column::SetId)
            .col(state_entry::Column::SetDigest)
            .col(state_entry::Column::Ordinal)
            .to_owned(),
        Index::create()
            .name("trove_scan_head_scope")
            .table(run_head::Entity)
            .col(run_head::Column::ScanId)
            .col(run_head::Column::ScopeId)
            .unique()
            .to_owned(),
        Index::create()
            .name("trove_source_object_source")
            .table(object::Entity)
            .col(object::Column::SourceId)
            .col(object::Column::PublicationScope)
            .col(object::Column::Key)
            .to_owned(),
    ]
}

/// Called only by creation of the final Management2 layout; no transaction owner.
pub(crate) async fn create(tx: &sea_orm::DatabaseTransaction) -> crate::Result<()> {
    use sea_orm::ConnectionTrait;
    for table in tables(tx.get_database_backend()) {
        tx.execute(&table).await?;
    }
    for index in indexes() {
        tx.execute(&index).await?;
    }
    Ok(())
}

/// Strict column probing even for an empty database. Never runs DDL.
pub(crate) async fn validate_layout(db: &impl sea_orm::ConnectionTrait) -> crate::Result<()> {
    use sea_orm::{EntityTrait, QuerySelect};
    scope::Entity::find().limit(0).all(db).await?;
    head::Entity::find().limit(0).all(db).await?;
    state_set::Entity::find().limit(0).all(db).await?;
    state_entry::Entity::find().limit(0).all(db).await?;
    run::Entity::find().limit(0).all(db).await?;
    run_head::Entity::find().limit(0).all(db).await?;
    step::Entity::find().limit(0).all(db).await?;
    page::Entity::find().limit(0).all(db).await?;
    page_part::Entity::find().limit(0).all(db).await?;
    record::Entity::find().limit(0).all(db).await?;
    outcome::Entity::find().limit(0).all(db).await?;
    object::Entity::find().limit(0).all(db).await?;
    target_proof::Entity::find().limit(0).all(db).await?;
    Ok(())
}
