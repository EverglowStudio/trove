use crate::{Error, Result, TroveHost};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tracing::instrument::WithSubscriber;
use weft_core::{
    ConnectError, file_http::FileHttp, files::FileAuthorizer, server::UnixFileAccess,
    service::Owner,
};
use weft_file_host::FileHost;

const MAX_LOCAL_FILE_AUTH_BATCH: u64 = 64;

#[derive(Clone, Debug)]
pub struct Endpoints {
    pub management: PathBuf,
    pub platform: PathBuf,
}

pub(crate) async fn file_services_failure(files: &FileHost) -> Error {
    let owner = files.owner();
    tokio::select! {
        error = weft_route::route_worker_failure(&owner) => error.into(),
        error = files.wait_failure() => error.into(),
    }
}

impl TroveHost {
    /// Local OS access to the private directory authorizes these UDS listeners.
    /// Credentials/account/route choices remain explicit Management requests.
    pub fn listen(&self) -> Result<Endpoints> {
        let mut admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() || admission.transport.is_some() {
            return Err(Error::Invalid("listeners already started or host closing"));
        }
        let native_directory = trove_browser_helper::native::default_directory()
            .map_err(trove_management::browser_credentials::AutomaticError::from)?;
        if let Some(preview) = &admission.preview {
            preview
                .require_initialized()
                .map_err(crate::image_preview::host_error)?;
        }
        if let Some(remux) = &admission.remux {
            remux
                .require_initialized()
                .map_err(crate::remote_remux::host_error)?;
        }
        let management = self.files.bind_local("management.sock")?;
        let platform = self.files.bind_local("platform.sock")?;
        let endpoints = Endpoints {
            management: self.files.root().join("management.sock"),
            platform: self.files.root().join("platform.sock"),
        };
        let local_stop = self.local_stop.clone();
        let platform_stop = self.platform_stop.clone();
        let local = tokio::spawn(
            trove_management::rpc::serve_local(
                self.management.clone(),
                management,
                local_stop.clone(),
            )
            .with_subscriber(self.files.logging().dispatch()),
        );
        let router = platform_router(self.files.owner(), true, Arc::new(|_| Ok(())));
        let router = match &admission.preview {
            Some(preview) => preview.register(router),
            None => router,
        };
        let router = match &admission.remux {
            Some(remux) => remux.register(router),
            None => router,
        };
        let file_http = FileHttp::new(self.files.files().store());
        *self.file_http.lock().expect("Trove host file_http") = Some(file_http.clone());
        let file_authorizer = local_file_authorizer(self.files.owner());
        let core = tokio::spawn(
            weft_core::server::serve_unix_service_with_files(
                platform,
                weft_core::rpc::configured_service(router),
                Some(UnixFileAccess::new(file_http, file_authorizer)),
                platform_stop.clone(),
            )
            .with_subscriber(self.files.logging().dispatch()),
        );
        let diagnostics = self.management.clone();
        let task = tokio::spawn(async move {
            let local = weft_core::task::Owned::observe(
                async move { local.await?.map_err(Error::from) },
                Error::task_lost,
            );
            let core = weft_core::task::Owned::observe(
                async move { core.await?.map_err(Error::from) },
                Error::task_lost,
            );
            let period = Duration::from_secs(60);
            let mut interval =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = local.clone() => break,
                    _ = core.clone() => break,
                    _ = interval.tick() => { diagnostics.log_status(); }
                }
            }
            local_stop.cancel();
            platform_stop.cancel();
            Error::combine(local.await, core.await)
        });
        admission.transport = Some(weft_core::task::Owned::observe(
            async move { task.await? },
            Error::task_lost,
        ));
        admission.automatic = Some(
            trove_management::browser_credentials::AutomaticSession::start(
                self.management.clone(),
                self.files.owner().changes(),
                native_directory,
            ),
        );
        if admission.search_warmup.is_none() {
            admission.search_warmup =
                Some(Arc::new(crate::search_warmup::SearchWarmupWorker::start(
                    self.files.owner(),
                    self.files.logging().dispatch(),
                    Vec::new(),
                    self.derived_activity.clone(),
                    Some(self.files.root().join("library.sqlite-wal")),
                )));
        }
        Ok(endpoints)
    }
    /// Observe route and file failures while mount or initial sync preparation precedes local listeners.
    pub async fn wait_file_services_failure(&self) -> Error {
        file_services_failure(&self.files).await
    }

    /// The daemon selects this result against SIGINT/SIGTERM, then always closes.
    pub async fn wait_stopped(&self) -> Result<()> {
        let capture = self
            .admission
            .lock()
            .expect("Trove host admission")
            .capture
            .clone();
        let automatic = self
            .admission
            .lock()
            .expect("Trove host admission")
            .automatic
            .clone();
        #[cfg(target_os = "macos")]
        let mount = self
            .admission
            .lock()
            .expect("Trove host admission")
            .mount
            .clone();
        let done = self
            .admission
            .lock()
            .expect("Trove host admission")
            .transport
            .clone()
            .ok_or(Error::Invalid("listeners have not started"))?;
        tokio::select! {
            result = done => result,
            result = async move {
                match automatic {
                    Some(automatic) => automatic.wait_stopped().await.map_err(Error::from),
                    None => futures::future::pending::<Result<()>>().await,
                }
            } => result,
            result = async move {
                match capture {
                    Some(capture) => capture.wait_stopped().await,
                    None => futures::future::pending::<Result<()>>().await,
                }
            } => result,
            error = file_services_failure(&self.files) => Err(error),
            result = async move {
                #[cfg(target_os = "macos")]
                if let Some(mount) = mount {
                    return mount.wait_stopped().await;
                }
                futures::future::pending::<Result<()>>().await
            } => result,
        }
    }
}

/// Compose the platform and Trove's optional replication services on one transport.
pub fn platform_router(
    owner: Arc<weft_core::service::Owner>,
    local: bool,
    authorize: weft_account_private::Authorizer,
) -> connectrpc::Router {
    use trove_core::library::catalog::search::SearchService;
    let handler = weft_core::rpc::Handler::Owner {
        owner: owner.clone(),
        allow_proxy: local,
    };
    let router = weft_route::register(handler.clone(), weft_core::rpc::router(handler));
    let router = weft_account_private::PrivateService::register(owner.clone(), authorize, router);
    if local {
        SearchService::local(owner).register(router)
    } else {
        router
    }
}

fn parse_workspace_header(
    ctx: &connectrpc::RequestContext,
) -> std::result::Result<Option<String>, ConnectError> {
    let headers = ctx.headers();
    if headers.contains_key("x-weft-remote") || headers.contains_key("x-weft-pair") {
        return Err(ConnectError::permission_denied(
            "remote routing requires a local endpoint",
        ));
    }
    let mut values = headers.get_all("x-trove-workspace").iter();
    let Some(raw) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ConnectError::permission_denied(
            "ambiguous x-trove-workspace header",
        ));
    }
    let workspace = raw.to_str().map_err(|_| {
        ConnectError::invalid_argument("x-trove-workspace must be valid UTF-8")
    })?;
    if workspace.is_empty() || workspace.len() > 128 || workspace.contains('\0') {
        return Err(ConnectError::invalid_argument(
            "invalid x-trove-workspace header",
        ));
    }
    Ok(Some(workspace.to_owned()))
}

/// Per-blob UDS file authorizer verifying that `hash` is currently bound to an alive,
/// locally Ready `File` Item in an authorized `"trove"` workspace on the local `Owner`.
fn local_file_authorizer(owner: Arc<Owner>) -> FileAuthorizer {
    Arc::new(move |ctx, hash| {
        let owner = owner.clone();
        let hash = hash.to_owned();
        let header_result = parse_workspace_header(ctx);
        Box::pin(async move {
            let workspace = header_result?;
            authorize_local_file_hash(&owner, workspace.as_deref(), &hash).await
        })
    })
}

async fn authorize_local_file_hash(
    owner: &Arc<Owner>,
    workspace: Option<&str>,
    hash: &str,
) -> std::result::Result<(), ConnectError> {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
    };
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ConnectError::invalid_argument(
            "hash must be 64 lowercase hexadecimal characters",
        ));
    }
    let hash = hash.to_owned();
    let workspace = workspace.map(str::to_owned);
    let authorized = owner
        .storage(move |store| {
            Box::pin(async move {
                let conn = store.connection();
                let mut cursor: Option<(String, String)> = None;
                loop {
                    let mut ready_query = Query::select();
                    ready_query
                        .column(Alias::new("workspace_id"))
                        .column(Alias::new("item_id"))
                        .column(Alias::new("verified_bytes"))
                        .from(Alias::new("weft_item_local_file"))
                        .and_where(Expr::col(Alias::new("hash")).eq(hash.as_str()))
                        .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
                        .and_where(Expr::col(Alias::new("status")).eq("ready"))
                        .order_by(Alias::new("workspace_id"), Order::Asc)
                        .order_by(Alias::new("item_id"), Order::Asc)
                        .limit(MAX_LOCAL_FILE_AUTH_BATCH);
                    if let Some(ws) = workspace.as_deref() {
                        ready_query.and_where(Expr::col(Alias::new("workspace_id")).eq(ws));
                    }
                    if let Some((after_ws, after_id)) = cursor.as_ref() {
                        ready_query.cond_where(
                            Cond::any()
                                .add(Expr::col(Alias::new("workspace_id")).gt(after_ws.as_str()))
                                .add(
                                    Cond::all()
                                        .add(
                                            Expr::col(Alias::new("workspace_id"))
                                                .eq(after_ws.as_str()),
                                        )
                                        .add(
                                            Expr::col(Alias::new("item_id")).gt(after_id.as_str()),
                                        ),
                                ),
                        );
                    }
                    let rows = conn
                        .query_all(&ready_query)
                        .await
                        .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                    if rows.is_empty() {
                        return Ok(false);
                    }
                    let batch_len = rows.len();
                    let mut last_key = None;
                    for row in rows {
                        let ws: String = row
                            .try_get("", "workspace_id")
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        let item_id: String = row
                            .try_get("", "item_id")
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        let verified_bytes: i64 = row
                            .try_get("", "verified_bytes")
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        last_key = Some((ws.clone(), item_id.clone()));
                        let Ok(uuid) = uuid::Uuid::parse_str(&item_id) else {
                            continue;
                        };
                        let mut item_query = Query::select();
                        item_query
                            .expr(Expr::val(1i32))
                            .from_as(Alias::new("weft_item"), Alias::new("i"))
                            .join_as(
                                JoinType::InnerJoin,
                                Alias::new("weft_item_space_key"),
                                Alias::new("k"),
                                Expr::col((Alias::new("i"), Alias::new("space_id")))
                                    .eq(Expr::col((Alias::new("k"), Alias::new("space_id")))),
                            )
                            .and_where(
                                Expr::col((Alias::new("k"), Alias::new("app_id"))).eq("trove"),
                            )
                            .and_where(
                                Expr::col((Alias::new("k"), Alias::new("workspace_id")))
                                    .eq(ws.as_str()),
                            )
                            .and_where(
                                Expr::col((Alias::new("i"), Alias::new("item_id")))
                                    .eq(uuid.as_bytes().to_vec()),
                            )
                            .and_where(Expr::col((Alias::new("i"), Alias::new("alive"))).eq(true))
                            .and_where(Expr::col((Alias::new("i"), Alias::new("kind"))).eq("file"))
                            .and_where(
                                Expr::col((Alias::new("i"), Alias::new("file_hash")))
                                    .eq(hash.as_str()),
                            )
                            .and_where(
                                Expr::col((Alias::new("i"), Alias::new("file_size")))
                                    .eq(verified_bytes),
                            )
                            .limit(1);
                        let found = conn
                            .query_one(&item_query)
                            .await
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        if found.is_some() {
                            return Ok(true);
                        }
                    }
                    if (batch_len as u64) < MAX_LOCAL_FILE_AUTH_BATCH {
                        return Ok(false);
                    }
                    cursor = last_key;
                }
            })
        })
        .await?;
    if authorized {
        Ok(())
    } else {
        Err(ConnectError::permission_denied(
            "blob is not bound to an authorized ready file item",
        ))
    }
}
