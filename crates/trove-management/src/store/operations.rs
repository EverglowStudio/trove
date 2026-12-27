use super::*;
use sea_orm::sea_query::{Alias, Asterisk, Func, Query, SelectStatement};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DrainCounts {
    pub active: u64,
    pub queued: u64,
    pub running_ingest_jobs: u64,
    pub external_dispatch_fenced: u64,
    pub inventory_pull_active: u64,
    pub billing_cancel_fenced: u64,
}

fn json_nested_field(db: &impl ConnectionTrait, bytes: Expr, path: &[&'static str]) -> Expr {
    if db.get_database_backend() == DbBackend::Sqlite {
        let mut selector = String::from("$");
        for segment in path {
            selector.push('.');
            selector.push_str(segment);
        }
        Expr::from(
            Func::cust(Alias::new("json_extract"))
                .arg(bytes.cast_as(Alias::new("text")))
                .arg(Expr::val(selector)),
        )
    } else {
        let text = Func::cust(Alias::new("convert_from"))
            .arg(bytes)
            .arg(Expr::val("UTF8"));
        let mut func = Func::cust(Alias::new("json_extract_path_text"))
            .arg(Expr::from(text).cast_as(Alias::new("json")));
        for segment in path {
            func = func.arg(Expr::val(*segment));
        }
        Expr::from(func)
    }
}

impl ManagementStore {
    /// ItemService queries already filter both endpoints. Supply their relation names
    /// even when a workspace uses arbitrary graph relations without schema declarations.
    pub(crate) async fn catalog_relations(
        &self,
        r: CatalogRelationsRequest,
    ) -> Result<CatalogRelations> {
        use sea_orm::sea_query::{Cond, JoinType, Order};
        validate::text(&r.workspace, 256)?;
        if !r.after.is_empty() {
            validate::text(&r.after, 1024)?;
        }
        if r.source_item_ids.is_empty() || r.source_item_ids.len() > MAX_PAGE as usize {
            return Err(Error::Invalid(
                "a bounded page of source item IDs is required",
            ));
        }
        let sources = r
            .source_item_ids
            .iter()
            .map(|id| {
                ::uuid::Uuid::parse_str(id)
                    .map(|id| id.into_bytes().to_vec())
                    .map_err(|_| Error::Invalid("source item UUID required"))
            })
            .collect::<Result<Vec<_>>>()?;
        let query = Query::select()
            .distinct()
            .column(("n", "name"))
            .from_as("weft_item_space_key", "s")
            .join_as(
                JoinType::InnerJoin,
                "weft_item",
                "p",
                Expr::col(("s", "space_id")).equals(("p", "space_id")),
            )
            .join_as(
                JoinType::InnerJoin,
                "weft_item_edge",
                "e",
                Cond::all()
                    .add(Expr::col(("p", "space_id")).equals(("e", "space_id")))
                    .add(Expr::col(("p", "local_id")).equals(("e", "parent_key"))),
            )
            .join_as(
                JoinType::InnerJoin,
                "weft_item",
                "c",
                Expr::col(("e", "child_key")).equals(("c", "local_id")),
            )
            .join_as(
                JoinType::InnerJoin,
                "weft_item_name",
                "n",
                Cond::all()
                    .add(Expr::col(("e", "space_id")).equals(("n", "space_id")))
                    .add(Expr::col(("e", "relation_id")).equals(("n", "name_id"))),
            )
            .and_where(Expr::col(("s", "app_id")).eq("trove"))
            .and_where(Expr::col(("s", "workspace_id")).eq(r.workspace))
            .and_where(Expr::col(("p", "item_id")).is_in(sources))
            .and_where(Expr::col(("p", "alive")).eq(true))
            .and_where(Expr::col(("c", "alive")).eq(true))
            .and_where(Expr::col(("e", "alive")).eq(true))
            .and_where(Expr::col(("n", "name")).gt(r.after))
            .order_by(("n", "name"), Order::Asc)
            .limit(u64::from(MAX_PAGE) + 1)
            .to_owned();
        let mut names = self
            .connection
            .query_all(&query)
            .await?
            .into_iter()
            .map(|row| row.try_get_by_index::<String>(0))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let next = if names.len() > MAX_PAGE as usize {
            names.pop();
            names.last().cloned().unwrap_or_default()
        } else {
            String::new()
        };
        Ok(CatalogRelations {
            names,
            next,
            ..Default::default()
        })
    }

    pub(crate) async fn credential_digests(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<CredentialDigest>, String)> {
        // The credential progress projection locks each private scope. Acquire
        // the same outer fences and in the same order as credential_state.
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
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

    pub(crate) async fn scheduling_accounts_and_routes(
        &self,
        workspace: Option<&str>,
        provider_filter: Option<&str>,
    ) -> Result<(
        Vec<SchedulingAccountStatus>,
        std::collections::BTreeMap<String, Option<RouteChoice>>,
    )> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut account_query = rows::Entity::find()
                .filter(rows::Column::Kind.eq("account"))
                .order_by_asc(rows::Column::Id);
            if let Some(provider) = provider_filter {
                account_query = account_query.filter(rows::Column::Provider.eq(provider));
            }
            let account_rows = account_query.all(&tx).await?;
            let mut accounts = Vec::with_capacity(account_rows.len());
            for row in account_rows {
                let record = from_row(row)?;
                let Some(record::Value::Account(account)) = record.value else {
                    return Err(Error::Schema);
                };
                let status = self.credential_state_in(&tx, &account.id).await?;
                accounts.push(SchedulingAccountStatus {
                    account_id: account.id,
                    provider: account.provider,
                    remote_id: account.remote_id,
                    label: account.label,
                    enabled: account.enabled,
                    credential_ready: status.present,
                    credential_phase: status.phase,
                    account_revision: record.revision,
                    credential_revision: status.revision,
                    ..Default::default()
                });
            }
            let mut routes = std::collections::BTreeMap::new();
            if let Some(workspace) = workspace {
                let mut route_query = rows::Entity::find()
                    .filter(rows::Column::Kind.eq("subscription-provider-route"))
                    .filter(rows::Column::Workspace.eq(workspace))
                    .order_by_asc(rows::Column::Provider);
                if let Some(provider) = provider_filter {
                    route_query = route_query.filter(rows::Column::Provider.eq(provider));
                }
                for row in route_query.all(&tx).await? {
                    let record = from_row(row)?;
                    let Some(record::Value::SubscriptionProviderRoute(route)) = record.value else {
                        return Err(Error::Schema);
                    };
                    let choice = if route.inherit {
                        None
                    } else {
                        route.route.into_option()
                    };
                    routes.insert(route.provider, choice);
                }
            }
            Ok((accounts, routes))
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

    pub(crate) async fn queued_jobs(&self, workspace: Option<&str>) -> Result<u64> {
        let mut query = Query::select();
        query
            .expr(Func::count(Expr::col(Asterisk)))
            .from("weft_ingest_job")
            .and_where(Expr::col("target_node").eq(&self.node_id))
            .and_where(Expr::col("state").eq("pending"));
        if let Some(workspace) = workspace {
            query
                .and_where(Expr::col("app_id").eq("trove"))
                .and_where(Expr::col("workspace_id").eq(workspace));
        }
        self.scalar(&query).await
    }

    /// The main snapshot covers remote leases, previews without an ingest row,
    /// subscription settlement after the original ingest job became terminal,
    /// fenced external dispatches, active inventory pulls, and in-flight billing fences.
    /// Validate media tickets separately against the current local catalog.
    pub(crate) async fn drain_counts(&self) -> Result<(u64, u64)> {
        let counts = self.drain_counts_detailed().await?;
        let imports = crate::media_schedule::MediaSchedule::queued_imports(self).await?;
        Ok((counts.active, counts.queued + imports))
    }

    pub(crate) async fn drain_counts_detailed(&self) -> Result<DrainCounts> {
        use sea_orm::sea_query::{Cond, JoinType, UnionType};
        let count = || Func::count(Expr::col(Asterisk));
        let outstanding = |table: &'static str| {
            Cond::all()
                .add(Expr::col((table, "target_node")).eq(&self.node_id))
                .add(Expr::col((table, "state")).is_in(["pending", "running"]))
        };
        let cancel_state = json_nested_field(
            &self.connection,
            Expr::col(Alias::new("payload")),
            &["receipt", "state"],
        );
        let mut query = Query::select();
        query
            .column(("j", "state"))
            .expr(count())
            .from_as("weft_ingest_job", "j")
            .cond_where(outstanding("j"))
            .group_by_col(("j", "state"))
            .union(
                UnionType::All,
                Query::select()
                    .expr(Expr::val("subscription"))
                    .expr(count())
                    .from_as(entities::subscription_runtime::Entity, "s")
                    .join_as(
                        JoinType::LeftJoin,
                        entities::subscription_run::Entity,
                        "r",
                        Expr::col(("s", "active_command_id")).equals(("r", "command_id")),
                    )
                    .join_as(
                        JoinType::LeftJoin,
                        "weft_ingest_job",
                        "j",
                        outstanding("j")
                            .add(Expr::col(("j", "namespace")).eq("trove"))
                            .add(Expr::col(("s", "active_command_id")).equals(("j", "command_id"))),
                    )
                    .and_where(Expr::col(("s", "active_command_id")).is_not_null())
                    .and_where(Expr::col(("s", "paused_reason")).is_null())
                    .cond_where(
                        Cond::any()
                            .add(Expr::col(("r", "state")).is_null())
                            .add(Expr::col(("r", "state")).ne("retry_wait")),
                    )
                    .and_where(Expr::col(("j", "command_id")).is_null())
                    .to_owned(),
            )
            .union(
                UnionType::All,
                Query::select()
                    .expr(Expr::val("maintenance"))
                    .expr(count())
                    .from(crate::maintenance::schema::TABLES[1])
                    .and_where(Expr::col("terminal").eq(false))
                    .to_owned(),
            )
            .union(
                UnionType::All,
                Query::select()
                    .expr(Expr::val("external_dispatch"))
                    .expr(count())
                    .from("trove_management_external_dispatch")
                    .and_where(Expr::col("node_id").eq(&self.node_id))
                    .and_where(Expr::col("phase").eq("dispatch_fenced"))
                    .to_owned(),
            )
            .union(
                UnionType::All,
                Query::select()
                    .expr(Expr::val("inventory_pull"))
                    .expr(count())
                    .from("trove_management_inventory_rule")
                    .and_where(Expr::col("pull_command").is_not_null())
                    .to_owned(),
            )
            .union(
                UnionType::All,
                Query::select()
                    .expr(Expr::val("billing_cancel"))
                    .expr(count())
                    .from("trove_management_inventory_cancel")
                    .and_where(Expr::col("fenced").eq(true))
                    .and_where(cancel_state.eq("pending_verification"))
                    .to_owned(),
            );
        let mut counts = DrainCounts::default();
        for row in self.connection.query_all(&query).await? {
            let n = u64::try_from(row.try_get_by_index::<i64>(1)?).map_err(|_| Error::Schema)?;
            match row.try_get_by_index::<String>(0)?.as_str() {
                "pending" => counts.queued = n,
                "running" => {
                    counts.running_ingest_jobs = n;
                    counts.active += n;
                }
                "subscription" | "maintenance" => counts.active += n,
                "external_dispatch" => {
                    counts.external_dispatch_fenced = n;
                    counts.active += n;
                }
                "inventory_pull" => {
                    counts.inventory_pull_active = n;
                    counts.active += n;
                }
                "billing_cancel" => {
                    counts.billing_cancel_fenced = n;
                    counts.active += n;
                }
                _ => return Err(Error::Schema),
            }
        }
        Ok(counts)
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

    /// Bounded, server-filtered target projection for one validated Management job binding.
    /// Target names remain strictly inside this authorized response and never enter logs.
    pub(crate) async fn job_targets(
        &self,
        key: &weft_ingest::JobKey,
        after_target_key: &str,
        limit: u32,
        filter: JobTargetFilter,
        has_catalog: bool,
    ) -> Result<(Vec<JobTarget>, String)> {
        use sea_orm::sea_query::{Cond, Order};
        let mut query = Query::select();
        query
            .columns([
                "target_key",
                "name",
                "directory",
                "staged_bytes",
                "high_water_bytes",
                "sealed",
                "projected",
                "excluded",
                "failure",
            ])
            .from("weft_ingest_target")
            .and_where(Expr::col("namespace").eq(&key.namespace))
            .and_where(Expr::col("command_id").eq(&key.command_id))
            .and_where(Expr::col("target_key").gt(after_target_key))
            .order_by("target_key", Order::Asc)
            .limit(u64::from(limit) + 1);
        match filter {
            JobTargetFilter::Unspecified | JobTargetFilter::All => {}
            JobTargetFilter::Failed => {
                query.and_where(Expr::col("failure").is_not_null());
            }
            JobTargetFilter::Active => {
                let file_active = if has_catalog {
                    Cond::any()
                        .add(Expr::col("sealed").eq(false))
                        .add(Expr::col("item_id").is_null())
                        .add(Expr::col("projected").eq(false))
                } else {
                    Cond::any()
                        .add(Expr::col("sealed").eq(false))
                        .add(Expr::col("item_id").is_null())
                };
                let unfinished = Cond::any()
                    .add(
                        Cond::all()
                            .add(Expr::col("directory").eq(true))
                            .add(Expr::col("enumerated").eq(false)),
                    )
                    .add(
                        Cond::all()
                            .add(Expr::col("directory").eq(false))
                            .add(file_active),
                    );
                query
                    .and_where(Expr::col("failure").is_null())
                    .and_where(Expr::col("excluded").eq(false))
                    .cond_where(unfinished);
            }
        }
        let rows = self.connection.query_all(&query).await?;
        let has_more = rows.len() > limit as usize;
        let mut targets = Vec::with_capacity(rows.len().min(limit as usize));
        for row in rows.into_iter().take(limit as usize) {
            let target_key: String = row.try_get_by_index(0)?;
            let name: String = row.try_get_by_index(1)?;
            let directory: bool = row.try_get_by_index(2)?;
            let staged_bytes =
                u64::try_from(row.try_get_by_index::<i64>(3)?).map_err(|_| Error::Schema)?;
            let high_water_bytes =
                u64::try_from(row.try_get_by_index::<i64>(4)?).map_err(|_| Error::Schema)?;
            let sealed: bool = row.try_get_by_index(5)?;
            let projected: bool = row.try_get_by_index(6)?;
            let excluded: bool = row.try_get_by_index(7)?;
            let failure_bytes: Option<Vec<u8>> = row.try_get_by_index(8)?;
            let failure = match failure_bytes {
                Some(bytes) => {
                    let parsed: weft_ingest::jobs::JobFailure =
                        serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
                    Some(crate::runtime::operations::results::public_failure(parsed))
                }
                None => None,
            };
            targets.push(JobTarget {
                target_key,
                name,
                directory,
                staged_bytes,
                high_water_bytes,
                sealed,
                projected,
                excluded,
                failure: failure.into(),
                ..Default::default()
            });
        }
        let next_target_key = if has_more {
            targets
                .last()
                .map(|target| target.target_key.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok((targets, next_target_key))
    }
}

impl ManagementStore {
    /// Read only the selected live job state plus its binding so the runtime can
    /// compute authoritative `can_pause` / `can_resume` capabilities consistently
    /// with `GetJob` and `ListJobs`.
    pub(crate) async fn active_jobs(
        &self,
        state: &'static str,
        workspace: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<(Job, Binding)>, bool)> {
        use sea_orm::sea_query::{JoinType, Order};
        let mut query = Query::select();
        query
            .column(("b", "source_id"))
            .column(("b", "payload"))
            .columns(
                [
                    "command_id",
                    "plugin_id",
                    "workspace_id",
                    "paused_by_user",
                    "attempt",
                    "targets",
                    "published_files",
                    "published_bytes",
                    "confirmed_skips",
                    "result",
                    "bytes_done_total",
                    "bytes_retried",
                    "known_bytes",
                    "files_known",
                    "files_without_size",
                    "directories_pending",
                ]
                .map(|name| ("j", name)),
            )
            .from_as("weft_ingest_job", "j")
            .join_as(
                JoinType::InnerJoin,
                "trove_management_binding",
                "b",
                Expr::col(("j", "command_id")).equals(("b", "command_id")),
            )
            .and_where(Expr::col(("j", "namespace")).eq("trove"))
            .and_where(Expr::col(("j", "target_node")).eq(&self.node_id))
            .and_where(Expr::col(("j", "state")).eq(state))
            .order_by(("j", "command_id"), Order::Asc)
            .limit(u64::from(limit) + 1);
        if let Some(workspace) = workspace {
            query
                .and_where(Expr::col(("j", "app_id")).eq("trove"))
                .and_where(Expr::col(("j", "workspace_id")).eq(workspace));
        }
        let rows = self.connection.query_all(&query).await?;
        let more = rows.len() > limit as usize;
        let jobs = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| {
                let count = |name: &str| -> Result<u64> {
                    row.try_get::<i64>("", name)?
                        .try_into()
                        .map_err(|_| Error::Schema)
                };
                let payload: Vec<u8> = row.try_get("", "payload")?;
                let binding = decode_binding(&payload)?;
                let job = Job {
                    command_id: row.try_get("", "command_id")?,
                    provider_id: row.try_get("", "plugin_id")?,
                    workspace_id: row.try_get("", "workspace_id")?,
                    source_id: row.try_get("", "source_id")?,
                    state: state.to_owned(),
                    paused_by_user: row.try_get("", "paused_by_user")?,
                    attempt: Some(count("attempt")?),
                    targets: count("targets")?,
                    published_files: count("published_files")?,
                    published_bytes: count("published_bytes")?,
                    confirmed_skips: count("confirmed_skips")?,
                    skip_counts: crate::skips::wire(&weft_ingest::jobs::pending_skip_counts(
                        count("confirmed_skips")?,
                        row.try_get::<Option<Vec<u8>>>("", "result")?.as_deref(),
                    )?),
                    bytes_done_total: count("bytes_done_total")?,
                    bytes_retried: count("bytes_retried")?,
                    known_bytes: count("known_bytes")?,
                    files_known: count("files_known")?,
                    files_without_size: count("files_without_size")?,
                    directories_pending: count("directories_pending")?,
                    ..Default::default()
                };
                Ok((job, binding))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((jobs, more))
    }
}
