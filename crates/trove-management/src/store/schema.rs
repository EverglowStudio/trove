use super::{entities::binding, *};
use sea_orm::{
    Schema,
    sea_query::{Alias, Func, Index, Query},
};

const COMMON_TABLES: [&str; 9] = [
    "trove_subscription_runtime",
    "trove_subscription_run_history",
    "trove_management_metadata",
    "trove_management_record",
    "trove_management_named_uuid",
    "trove_management_receipt",
    "trove_management_binding",
    "trove_management_browser_watch",
    crate::placement::retention::schema::TABLE,
];

const MANAGEMENT_SCHEMA_VERSION: i32 = 9;

// Scan, retention and external tables have their own product-specific constraints.
// The shared schema owns the singleton metadata row and durable UUID reservations.
fn metadata_schema(connection: &impl ConnectionTrait) -> weft_storage::schema::ProductSchema {
    weft_storage::schema::ProductSchema::new(
        connection.get_database_backend(),
        "trove_management_metadata",
        MANAGEMENT_SCHEMA_VERSION,
        metadata::Entity,
        "schema_version",
    )
    .table(entities::named_uuid::Entity)
    .index(
        "trove_named_uuid_value",
        "trove_management_named_uuid",
        &["id"],
        true,
    )
}

fn schema_error(error: weft_storage::StoreError) -> Error {
    match error {
        weft_storage::StoreError::Schema => Error::Schema,
        error => error.into(),
    }
}

async fn table_names(connection: &impl ConnectionTrait) -> Result<Vec<String>> {
    let mut query = Query::select();
    if connection.get_database_backend() == DbBackend::Sqlite {
        query
            .column(Alias::new("name"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("table"));
    } else {
        query
            .expr_as(Expr::col(Alias::new("table_name")), Alias::new("name"))
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            );
    }
    connection
        .query_all(&query)
        .await?
        .into_iter()
        .map(|row| row.try_get::<String>("", "name"))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Error::from)
}

pub(super) async fn validate_connection(connection: &impl ConnectionTrait) -> Result<()> {
    weft_ingest::jobs::JobStore::validate_schema(connection).await?;
    weft_route::validate_schema(connection).await?;
    weft_account_private::validate_schema(connection).await?;
    let tables = COMMON_TABLES
        .iter()
        .copied()
        .chain(crate::scan::schema::TABLES.iter().copied())
        .chain(crate::external::schema::TABLES.iter().copied())
        .collect::<Vec<_>>();
    let names = table_names(connection).await?;
    let existing: Vec<_> = names
        .iter()
        .filter(|s| s.starts_with("trove_management_") || s.starts_with("trove_subscription_"))
        .collect();
    if existing.len() != tables.len() || tables.iter().any(|name| !names.iter().any(|n| n == name))
    {
        return Err(Error::Schema);
    }
    metadata_schema(connection)
        .validate(connection)
        .await
        .map_err(schema_error)?;
    let state = metadata::Entity::find_by_id(1)
        .one(connection)
        .await?
        .ok_or(Error::Schema)?;
    if state.sequence < 0 {
        return Err(Error::Schema);
    }
    // Opening an existing layout never repairs missing columns/tables.
    rows::Entity::find().limit(1).all(connection).await?;
    receipt::Entity::find().limit(1).all(connection).await?;
    binding::Entity::find().limit(1).all(connection).await?;
    entities::browser_watch::Entity::find()
        .limit(0)
        .all(connection)
        .await?;
    entities::subscription_runtime::Entity::find()
        .limit(0)
        .all(connection)
        .await?;
    entities::subscription_run::Entity::find()
        .limit(0)
        .all(connection)
        .await?;
    crate::scan::schema::validate_layout(connection).await?;
    crate::external::schema::validate_layout(connection).await?;
    crate::placement::retention::schema::validate_layout(connection).await?;
    Ok(())
}

pub(super) async fn check_offline(connection: &impl ConnectionTrait) -> Result<()> {
    named_uuid::check_offline(connection).await?;
    let mut after = String::new();
    loop {
        let batch = rows::Entity::find()
            .filter(rows::Column::Id.gt(&after))
            .order_by_asc(rows::Column::Id)
            .limit(u64::from(MAX_PAGE))
            .all(connection)
            .await?;
        if batch.is_empty() {
            break;
        }
        for row in batch {
            let value = from_row(row.clone())?;
            let mut checked = value.clone();
            let mut identity = validate::record(&mut checked)?;
            if let Some(record::Value::Association(association)) = &value.value {
                let subscription =
                    read(connection, "subscription", &association.subscription_id).await?;
                let source = read(connection, "source", &association.source_id).await?;
                let (
                    Some(record::Value::Subscription(subscription)),
                    Some(record::Value::Source(source)),
                ) = (subscription.value, source.value)
                else {
                    return Err(Error::Schema);
                };
                if subscription.workspace_id != source.workspace_id {
                    return Err(Error::Schema);
                }
                identity.workspace = source.workspace_id;
            }
            if row.workspace != identity.workspace
                || row.provider != identity.provider
                || row.remote_key != identity.remote_key
                || row.subscription_id != identity.subscription_id
                || row.source_id != identity.source_id
                || value != checked
            {
                return Err(Error::Schema);
            }
            if let Some(record::Value::Account(account)) = &value.value {
                let metadata =
                    private_metadata_in(connection, &crate::account_private::key(&account.id))
                        .await?;
                if metadata.binding != crate::account_private::identity(account) {
                    return Err(Error::Schema);
                }
            }
            after = row.id;
        }
    }
    let mut after = String::new();
    loop {
        let batch = binding::Entity::find()
            .filter(binding::Column::CommandId.gt(&after))
            .order_by_asc(binding::Column::CommandId)
            .limit(u64::from(MAX_PAGE))
            .all(connection)
            .await?;
        if batch.is_empty() {
            break;
        }
        for row in batch {
            let value = binding_projection::decode(&row)?;
            value.request.validate()?;
            if value.request.key != job_key(&row.command_id)?
                || value.source_id != row.source_id
                || (value.source_revision == 0) != value.request.incremental.is_some()
                || value.request.space.app_id != "trove"
            {
                return Err(Error::Schema);
            }
            if value.request.incremental.is_some() {
                let run = entities::subscription_run::Entity::find_by_id(&row.command_id)
                    .one(connection)
                    .await?
                    .ok_or(Error::Schema)?;
                if run.subscription_item_id != value.source_id || run.dry_request.is_some() {
                    return Err(Error::Schema);
                }
            } else {
                let source = read(connection, "source", &value.source_id).await?;
                if source.revision < value.source_revision {
                    return Err(Error::Schema);
                }
                let Some(record::Value::Source(source)) = source.value else {
                    return Err(Error::Schema);
                };
                if value.request.space.workspace_id != source.workspace_id
                    || value.request.plugin_id != source.provider
                    || value.request.source != source.remote_id
                    || value.request.target_node != source.execution_node_id
                    || value.request.publication_scope
                        != jobs::publication_scope(
                            &source.id,
                            &source.provider,
                            &source.workspace_id,
                            &value.request.target_node,
                        )?
                    || (value.placement.is_none() && value.request.expected_root.is_some())
                {
                    return Err(Error::Schema);
                }
                if let Some(id) = &value.association_id {
                    let association = read(connection, "association", id).await?;
                    let Some(record::Value::Association(association)) = association.value else {
                        return Err(Error::Schema);
                    };
                    if association.source_id != value.source_id {
                        return Err(Error::Schema);
                    }
                }
            }
            if let Some(placement) = &value.placement {
                placement.validate_binding(&value)?;
                if row.digest != placement.placement_digest {
                    return Err(Error::Schema);
                }
                crate::placement::check_processing(connection, placement).await?;
            }
            // A bind can precede submission; absence is a durable dispatch
            // intent, not a successful job. Existing submissions must match.
            match weft_ingest::jobs::JobStore::query_connection(connection, &value.request.key)
                .await
            {
                Ok(job) => {
                    if job.key() != &value.request.key
                        || job.request_digest() != value.request.digest()?
                    {
                        return Err(Error::Schema);
                    }
                }
                Err(weft_ingest::jobs::JobError::NotFound) => {}
                Err(error) => return Err(error.into()),
            }
            after = row.command_id;
        }
    }
    check_receipts(connection).await?;
    browser_watch::check(connection).await?;
    Ok(())
}

async fn check_receipts(connection: &impl ConnectionTrait) -> Result<()> {
    let state = metadata::Entity::find_by_id(1)
        .one(connection)
        .await?
        .ok_or(Error::Schema)?;
    if receipt::Entity::find()
        .filter(receipt::Column::Sequence.lte(0))
        .one(connection)
        .await?
        .is_some()
    {
        return Err(Error::Schema);
    }
    let mut sequence = 0i64;
    loop {
        let batch = receipt::Entity::find()
            .filter(receipt::Column::Sequence.gt(sequence))
            .order_by_asc(receipt::Column::Sequence)
            .limit(u64::from(MAX_PAGE))
            .all(connection)
            .await?;
        if batch.is_empty() {
            break;
        }
        for row in batch {
            let mutation: Mutation = decode(&row.mutation)?;
            let result: Receipt = decode(&row.result)?;
            if row.sequence != sequence + 1
                || row.sequence > state.sequence
                || mutation.command_id != row.command_id
                || result.command_id != row.command_id
                || result.sequence != row.sequence as u64
                || blake3::hash(&row.mutation).to_hex().as_str() != row.digest
            {
                return Err(Error::Schema);
            }
            let mut original = mutation.record.into_option().ok_or(Error::Schema)?;
            let identity = validate::record(&mut original)?;
            original.revision = mutation
                .expected_revision
                .checked_add(1)
                .ok_or(Error::Schema)?;
            if result.record.into_option().ok_or(Error::Schema)? != original || result.duplicate {
                return Err(Error::Schema);
            }
            if read(connection, identity.kind, &identity.id)
                .await?
                .revision
                < original.revision
            {
                return Err(Error::Schema);
            }
            sequence = row.sequence;
        }
    }
    if sequence != state.sequence {
        return Err(Error::Schema);
    }
    Ok(())
}

pub(super) async fn open(store: &ManagementStore) -> Result<()> {
    let tx = store.begin().await?;
    let result = async {
        let names = table_names(&tx).await?;
        if names
            .iter()
            .any(|s| s.starts_with("trove_management_") || s.starts_with("trove_subscription_"))
        {
            validate_connection(&tx).await?;
            browser_watch::check(&tx).await?;
            crate::placement::retention::schema::check(&tx, Some(&store.node_id)).await?;
            return Ok(());
        }
        weft_ingest::jobs::JobStore::ensure_schema(&tx).await?;
        weft_route::ensure_schema(&tx).await?;
        weft_account_private::ensure_schema(&tx).await?;
        metadata_schema(&tx)
            .initialize(&tx, &[("sequence", 0i64.into())])
            .await
            .map_err(schema_error)?;
        let schema = Schema::new(tx.get_database_backend());
        for table in [
            schema.create_table_from_entity(rows::Entity),
            schema.create_table_from_entity(receipt::Entity),
            schema.create_table_from_entity(binding::Entity),
            schema.create_table_from_entity(entities::subscription_runtime::Entity),
            schema.create_table_from_entity(entities::subscription_run::Entity),
            schema
                .create_table_from_entity(entities::browser_watch::Entity)
                .check(Expr::col(entities::browser_watch::Column::Revision).gte(1))
                .check(Expr::col(entities::browser_watch::Column::TabId).gte(0))
                .to_owned(),
        ] {
            tx.execute(&table).await?;
        }
        for (name, columns, unique) in [
            (
                "trove_management_identity",
                vec![
                    rows::Column::Kind,
                    rows::Column::Workspace,
                    rows::Column::Provider,
                    rows::Column::RemoteKey,
                ],
                true,
            ),
            (
                "trove_management_kind_page",
                vec![rows::Column::Kind, rows::Column::Id],
                false,
            ),
            (
                "trove_management_workspace_page",
                vec![
                    rows::Column::Kind,
                    rows::Column::Workspace,
                    rows::Column::Id,
                ],
                false,
            ),
            (
                "trove_management_provider_page",
                vec![rows::Column::Kind, rows::Column::Provider, rows::Column::Id],
                false,
            ),
            (
                "trove_management_subscription_page",
                vec![
                    rows::Column::Kind,
                    rows::Column::SubscriptionId,
                    rows::Column::Id,
                ],
                false,
            ),
            (
                "trove_management_source_page",
                vec![rows::Column::Kind, rows::Column::SourceId, rows::Column::Id],
                false,
            ),
        ] {
            let mut index = Index::create();
            index.name(name).table(rows::Entity);
            for column in columns {
                index.col(column);
            }
            if unique {
                index.unique();
            }
            tx.execute(&index).await?;
        }
        tx.execute(
            Index::create()
                .name("trove_management_changes")
                .table(receipt::Entity)
                .col(receipt::Column::Sequence)
                .unique(),
        )
        .await?;
        use entities::subscription_run as history;
        for (name, first) in [
            (
                "trove_subscription_history_page",
                history::Column::SubscriptionItemId,
            ),
            (
                "trove_subscription_pull_page",
                history::Column::ExecutionNodeId,
            ),
            (
                "trove_subscription_compaction",
                history::Column::CompactPending,
            ),
        ] {
            tx.execute(
                Index::create()
                    .name(name)
                    .table(history::Entity)
                    .col(first)
                    .col(history::Column::CommandId),
            )
            .await?;
        }
        binding_projection::create_indexes(&tx).await?;
        crate::scan::schema::create(&tx).await?;
        crate::external::schema::create(&tx).await?;
        crate::placement::retention::schema::create(&tx).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await
}
