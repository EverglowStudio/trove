//! Guards only. Platform and Management exclusively own their DDL and format checks.
use crate::host_support::{Error, Result};
use weft_storage::sea_orm::{
    ConnectOptions, ConnectionTrait, Database,
    sea_query::{Alias, Expr, ExprTrait, Func, Query},
};

pub async fn require_empty(url: &str) -> Result<()> {
    let mut options = ConnectOptions::new(url);
    options
        .sqlx_logging(false)
        .max_connections(1)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .acquire_timeout(std::time::Duration::from_secs(5));
    let connection = Database::connect(options).await?;
    let result = async {
        if connection
            .query_one(&tables().limit(1).to_owned())
            .await?
            .is_some()
        {
            return Err(Error::Invalid(
                "NAS init requires an empty dedicated PostgreSQL schema",
            ));
        }
        Ok(())
    }
    .await;
    Error::combine(result, connection.close().await.map_err(Error::from))
}

pub async fn require_management(store: &weft_storage::Store) -> Result<()> {
    let query = tables()
        .and_where(Expr::col(Alias::new("table_name")).eq("trove_management_metadata"))
        .to_owned();
    if store.connection().query_one(&query).await?.is_none() {
        return Err(Error::Invalid(
            "existing Management management schema required; run never initializes it",
        ));
    }
    weft_ingest::JobStore::validate_schema(store.connection()).await?;
    weft_route::validate_schema(store.connection()).await?;
    weft_account_private::validate_schema(store.connection()).await?;
    Ok(())
}

fn tables() -> weft_storage::sea_orm::sea_query::SelectStatement {
    Query::select()
        .column(Alias::new("table_name"))
        .from((Alias::new("information_schema"), Alias::new("tables")))
        .and_where(
            Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
        )
        .to_owned()
}

#[cfg(test)]
nas_unit_tests! {
    use super::*;
    use weft_storage::Store;

    #[tokio::test]
    #[ignore = "requires a fresh, dedicated TROVE_TEST_DATABASE_URL PostgreSQL database"]
    async fn existing_product_schema_admits_read_only_postgres() {
        let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
        require_empty(&url).await.unwrap();
        Store::migrate(&url).await.unwrap();
        let core = Store::open_existing(&url).await.unwrap();
        assert!(require_management(&core).await.is_err());
        let product = trove_management::ManagementStore::open(&core)
            .await
            .unwrap();
        drop(product);
        core.close().await.unwrap();

        let mut url = url::Url::parse(&url).unwrap();
        url.query_pairs_mut()
            .append_pair("application_name", "weft-s42-existing-schema")
            .append_pair("options", "-c default_transaction_read_only=on");
        let store = Store::open_existing(url.as_str()).await.unwrap();
        let mode = store
            .connection()
            .query_one(Query::select().expr_as(
                Func::cust(Alias::new("current_setting")).arg("transaction_read_only"),
                Alias::new("mode"),
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<String>("", "mode")
            .unwrap();
        assert_eq!(mode, "on");
        require_management(&store).await.unwrap();
        trove_management::ManagementStore::check_offline(store.connection())
            .await
            .unwrap();
        store.close().await.unwrap();
    }
}
