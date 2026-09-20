use super::{entities::binding, *};
use sea_orm::{
    Schema,
    sea_query::{Alias, Func, Index, Query},
};

const TABLES: [&str; 5] = [
    "trove_management_metadata",
    "trove_management_record",
    "trove_management_receipt",
    "trove_management_credential",
    "trove_management_binding",
];

pub(super) async fn open(store: &ManagementStore) -> Result<()> {
    let tx = store.begin().await?;
    let result = async {
        let mut query = Query::select();
        if tx.get_database_backend() == DbBackend::Sqlite {
            query
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("table"));
        } else {
            query
                .expr_as(Expr::col(Alias::new("table_name")), Alias::new("name"))
                .from((Alias::new("information_schema"), Alias::new("tables")))
                .and_where(
                    Expr::col(Alias::new("table_schema"))
                        .eq(Func::cust(Alias::new("current_schema"))),
                );
        }
        let names = tx
            .query_all(&query)
            .await?
            .into_iter()
            .map(|row| row.try_get::<String>("", "name"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let existing: Vec<_> = names
            .iter()
            .filter(|s| s.starts_with("trove_management_"))
            .collect();
        if !existing.is_empty() {
            if existing.len() != TABLES.len()
                || TABLES.iter().any(|name| !names.iter().any(|n| n == name))
            {
                return Err(Error::Schema);
            }
            let state = metadata::Entity::find_by_id(1)
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            if state.schema_version != 1 || state.sequence < 0 {
                return Err(Error::Schema);
            }
            // Opening an existing layout never repairs missing columns/tables.
            rows::Entity::find().limit(1).all(&tx).await?;
            receipt::Entity::find().limit(1).all(&tx).await?;
            credential::Entity::find()
                .select_only()
                .column(credential::Column::AccountId)
                .limit(1)
                .into_tuple::<String>()
                .all(&tx)
                .await?;
            binding::Entity::find().limit(1).all(&tx).await?;
            return Ok(());
        }
        let schema = Schema::new(tx.get_database_backend());
        for table in [
            schema.create_table_from_entity(metadata::Entity),
            schema.create_table_from_entity(rows::Entity),
            schema.create_table_from_entity(receipt::Entity),
            schema.create_table_from_entity(credential::Entity),
            schema.create_table_from_entity(binding::Entity),
        ] {
            tx.execute(&table).await?;
        }
        metadata::Entity::insert(metadata::ActiveModel {
            id: Set(1),
            schema_version: Set(1),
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
        Ok(())
    }
    .await;
    finish(tx, result).await
}
