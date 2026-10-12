use super::{entities::binding, *};
use sea_orm::{
    Schema,
    sea_query::{Alias, Func, Index, Query},
};

const COMMON_TABLES: [&str; 6] = [
    "trove_management_metadata",
    "trove_management_record",
    "trove_management_receipt",
    "trove_management_credential",
    "trove_management_binding",
    crate::placement::retention::schema::TABLE,
];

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
    let tables = COMMON_TABLES
        .iter()
        .copied()
        .chain(crate::scan::schema::TABLES.iter().copied())
        .chain(crate::external::schema::TABLES.iter().copied())
        .collect::<Vec<_>>();
    let names = table_names(connection).await?;
    let existing: Vec<_> = names
        .iter()
        .filter(|s| s.starts_with("trove_management_"))
        .collect();
    if existing.len() != tables.len() || tables.iter().any(|name| !names.iter().any(|n| n == name))
    {
        return Err(Error::Schema);
    }
    let state = metadata::Entity::find_by_id(1)
        .one(connection)
        .await?
        .ok_or(Error::Schema)?;
    if state.schema_version != 5 || state.sequence < 0 {
        return Err(Error::Schema);
    }
    // Opening an existing layout never repairs missing columns/tables.
    rows::Entity::find().limit(1).all(connection).await?;
    receipt::Entity::find().limit(1).all(connection).await?;
    credential::Entity::find()
        .select_only()
        .column(credential::Column::NodeId)
        .column(credential::Column::AccountId)
        .column(credential::Column::Revision)
        .expr_as(
            Expr::col(credential::Column::Payload).is_not_null(),
            "present",
        )
        .limit(0)
        .into_tuple::<(String, String, i64, bool)>()
        .all(connection)
        .await?;
    binding::Entity::find().limit(1).all(connection).await?;
    crate::scan::schema::validate_layout(connection).await?;
    crate::external::schema::validate_layout(connection).await?;
    crate::placement::retention::schema::validate_layout(connection).await?;
    Ok(())
}

pub(super) async fn check_offline(connection: &impl ConnectionTrait) -> Result<()> {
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
                || value.source_revision == 0
                || value.request.space.app_id != "trove"
            {
                return Err(Error::Schema);
            }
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
                || value.request.publication_scope != jobs::publication_scope(&source)?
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
            if let Some(placement) = &value.placement {
                placement.validate_binding(&value)?;
                if row.digest != placement.placement_digest {
                    return Err(Error::Schema);
                }
                crate::placement::check_processing(connection, placement).await?;
            }
            // A bind can precede submission; absence is a durable dispatch
            // intent, not a successful job. Existing submissions must match.
            match weft_storage::jobs::JobStore::query_connection(connection, &value.request.key)
                .await
            {
                Ok(job) => {
                    if job.key() != &value.request.key
                        || job.request_digest() != value.request.digest()?
                    {
                        return Err(Error::Schema);
                    }
                }
                Err(weft_storage::jobs::JobError::NotFound) => {}
                Err(error) => return Err(error.into()),
            }
            after = row.command_id;
        }
    }
    check_receipts(connection).await?;
    check_credentials(connection).await?;
    for (source, target, keys, kind) in [(
        "trove_management_credential",
        "trove_management_record",
        &[("account_id", "id")][..],
        Some("account"),
    )] {
        let mut referenced = Query::select();
        referenced
            .expr(Expr::val(1))
            .from_as(Alias::new(target), Alias::new("target"));
        for (left, right) in keys {
            referenced.and_where(
                Expr::col((Alias::new("source"), Alias::new(*left)))
                    .eq(Expr::col((Alias::new("target"), Alias::new(*right)))),
            );
        }
        if let Some(kind) = kind {
            referenced.and_where(Expr::col((Alias::new("target"), Alias::new("kind"))).eq(kind));
        }
        let query = Query::select()
            .expr(Expr::val(1))
            .from_as(Alias::new(source), Alias::new("source"))
            .and_where(Expr::not_exists(referenced.to_owned()))
            .limit(1)
            .to_owned();
        if connection.query_one(&query).await?.is_some() {
            return Err(Error::Schema);
        }
    }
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
        if names.iter().any(|s| s.starts_with("trove_management_")) {
            validate_connection(&tx).await?;
            crate::placement::retention::schema::check(&tx, Some(&store.node_id)).await?;
            return Ok(());
        }
        let schema = Schema::new(tx.get_database_backend());
        for table in [
            schema.create_table_from_entity(metadata::Entity),
            schema.create_table_from_entity(rows::Entity),
            schema.create_table_from_entity(receipt::Entity),
            schema
                .create_table_from_entity(credential::Entity)
                .check(Expr::col(credential::Column::Revision).gte(1))
                .to_owned(),
            schema.create_table_from_entity(binding::Entity),
        ] {
            tx.execute(&table).await?;
        }
        metadata::Entity::insert(metadata::ActiveModel {
            id: Set(1),
            schema_version: Set(5),
            sequence: Set(0),
        })
        .exec_without_returning(&tx)
        .await?;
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
        binding_projection::create_indexes(&tx).await?;
        crate::scan::schema::create(&tx).await?;
        crate::external::schema::create(&tx).await?;
        crate::placement::retention::schema::create(&tx).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await
}

/// Validate only credential identities, revisions and account references. A
/// tombstone is valid; neither payload bytes nor executor state are read here.
pub(super) async fn check_credentials(connection: &impl ConnectionTrait) -> Result<()> {
    let mut after: Option<(String, String)> = None;
    loop {
        let mut query = credential::Entity::find()
            .select_only()
            .column(credential::Column::NodeId)
            .column(credential::Column::AccountId)
            .column(credential::Column::Revision)
            .order_by_asc(credential::Column::NodeId)
            .order_by_asc(credential::Column::AccountId)
            .limit(u64::from(MAX_PAGE));
        if let Some((node_id, account_id)) = &after {
            query = query.filter(
                credential::Column::NodeId
                    .gt(node_id)
                    .or(credential::Column::NodeId
                        .eq(node_id)
                        .and(credential::Column::AccountId.gt(account_id))),
            );
        }
        let batch = query
            .into_tuple::<(String, String, i64)>()
            .all(connection)
            .await?;
        if batch.is_empty() {
            return Ok(());
        }
        for (node_id, account_id, revision) in batch {
            validate::node_id(&node_id).map_err(|_| Error::Schema)?;
            uuid(&account_id).map_err(|_| Error::Schema)?;
            if revision < 1 {
                return Err(Error::Schema);
            }
            match read(connection, "account", &account_id).await {
                Ok(_) => {}
                Err(Error::NotFound) => return Err(Error::Schema),
                Err(error) => return Err(error),
            }
            after = Some((node_id, account_id));
        }
    }
}
