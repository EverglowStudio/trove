use super::*;
use sea_orm::sea_query::{Alias, Asterisk, Func, Query, SelectStatement};
use sea_orm::{AccessMode, IsolationLevel, TransactionTrait};

impl ManagementStore {
    pub(crate) async fn credential_digests(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<CredentialDigest>, String)> {
        let pg = self.connection.get_database_backend() == DbBackend::Postgres;
        let tx = self
            .connection
            .begin_with_config(
                pg.then_some(IsolationLevel::RepeatableRead),
                pg.then_some(AccessMode::ReadOnly),
            )
            .await?;
        let result = async {
            let ids = rows::Entity::find()
                .select_only()
                .column(rows::Column::Id)
                .filter(rows::Column::Kind.eq("account"))
                .filter(rows::Column::Id.gt(after))
                .order_by_asc(rows::Column::Id)
                .limit(u64::from(limit) + 1)
                .into_tuple::<String>()
                .all(&tx)
                .await?;
            let next = ids
                .get(limit as usize)
                .map(|_| ids[limit as usize - 1].clone())
                .unwrap_or_default();
            let mut page = Vec::with_capacity(ids.len().min(limit as usize));
            for account_id in ids.into_iter().take(limit as usize) {
                let status = self.credential_state_in(&tx, &account_id).await?;
                page.push(CredentialDigest {
                    account_id,
                    status: Some(status).into(),
                    ..Default::default()
                });
            }
            Ok((page, next))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn log_provider_ids(&self, ids: Vec<String>) -> Result<Vec<String>> {
        let query = Query::select()
            .distinct()
            .column("plugin_id")
            .from("weft_ingest_job")
            .and_where(Expr::col("plugin_id").is_in(ids))
            .to_owned();
        self.connection
            .query_all(&query)
            .await?
            .into_iter()
            .map(|row| Ok(row.try_get_by_index(0)?))
            .collect()
    }

    async fn scalar(&self, query: &SelectStatement) -> Result<u64> {
        let row = self
            .connection
            .query_one(query)
            .await?
            .ok_or(Error::Schema)?;
        let value: i64 = row.try_get_by_index(0)?;
        u64::try_from(value).map_err(|_| Error::Schema)
    }

    pub(crate) async fn queued_jobs(&self) -> Result<u64> {
        self.scalar(
            Query::select()
                .expr(Func::count(Expr::col(Asterisk)))
                .from("weft_ingest_job")
                .and_where(Expr::col("target_node").eq(&self.node_id))
                .and_where(Expr::col("state").eq("pending")),
        )
        .await
    }

    pub(crate) async fn database_bytes(&self) -> Result<u64> {
        let mut query = Query::select();
        match self.connection.get_database_backend() {
            DbBackend::Postgres => {
                query.expr(Func::cust("pg_database_size").arg(Func::cust("current_database")));
            }
            DbBackend::Sqlite => {
                query
                    .expr(Expr::col("page_count").mul(Expr::col("page_size")))
                    .from("pragma_page_count")
                    .from("pragma_page_size");
            }
            _ => return Err(Error::Schema),
        }
        self.scalar(&query).await
    }

    pub(crate) async fn cas_ready_bytes(&self) -> Result<u64> {
        let blobs = Query::select()
            .distinct()
            .columns(["hash", "verified_bytes"])
            .from("weft_item_local_file")
            .and_where(Expr::col("status").eq("ready"))
            .to_owned();
        let sum = Func::coalesce([
            Expr::from(Func::sum(Expr::col("verified_bytes"))),
            Expr::val(0_i64),
        ]);
        self.scalar(
            Query::select()
                .expr(Expr::from(sum).cast_as(Alias::new("bigint")))
                .from_subquery(blobs, "blobs"),
        )
        .await
    }
}
