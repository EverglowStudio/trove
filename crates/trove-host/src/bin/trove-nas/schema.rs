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
