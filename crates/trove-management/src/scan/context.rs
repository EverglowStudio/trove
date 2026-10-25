//! Invocation-local credentials and a route held through the owning call's join.
use super::*;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use weft_core::routes::{AcquireRoute, RouteEndpoint, RoutePermit, RouteRuntime, RouteSelection};
use weft_plugin_host::Attempt;

/// Caller settings and cancellation handles for the original owned scan.
pub(crate) struct ScanControl {
    pub(crate) call: ScanCall,
    pub(crate) stop: CancellationToken,
    pub(crate) cancel: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct InvocationContext {
    store: ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    request: PrepareScan,
    call: ScanCall,
    state: Arc<Mutex<State>>,
    ready: watch::Sender<Option<CancellationToken>>,
}
#[derive(Default)]
struct State {
    permit: Option<RoutePermit>,
    preparation_error: Option<Error>,
    started: bool,
}
impl InvocationContext {
    pub(crate) fn new(
        store: ManagementStore,
        routes: Option<Arc<RouteRuntime>>,
        request: PrepareScan,
        call: ScanCall,
    ) -> Self {
        Self {
            store,
            routes,
            request,
            call,
            state: Arc::default(),
            ready: watch::channel(None).0,
        }
    }

    pub(crate) fn callback(&self) -> weft_ingest::ContextPreparation {
        let this = self.clone();
        Arc::new(move |attempt, stop| {
            let this = this.clone();
            Box::pin(async move {
                this.prepare(&attempt, &stop).await.map_err(|error| {
                    let code = error.code();
                    this.state.lock().expect("scan context").preparation_error = Some(error);
                    weft_core::ConnectError::new(code, "scan context preparation failed")
                })
            })
        })
    }

    pub(crate) async fn prepare(
        &self,
        attempt: &Attempt,
        stop: &CancellationToken,
    ) -> Result<Vec<u8>> {
        {
            let mut state = self.state.lock().expect("scan context");
            if state.started {
                return Err(Error::Conflict);
            }
            state.started = true;
        }
        let mut context = store::json_context(&self.credentials(stop).await?)?;
        if !self.call.context_json.is_empty() {
            for (key, value) in store::json_context(&self.call.context_json)? {
                if context.insert(key, value).is_some() {
                    return Err(Error::Invalid("call context overrides account context"));
                }
            }
        }
        if context.contains_key("route") {
            return Err(Error::Invalid("route belongs to the invocation"));
        }
        let selection = match self.call.route.selection.as_ref() {
            Some(crate::api::route_choice::Selection::Direct(true)) => RouteSelection::Direct,
            Some(crate::api::route_choice::Selection::Node(id)) => RouteSelection::Node(id.clone()),
            Some(crate::api::route_choice::Selection::Pool(id)) => RouteSelection::Pool(id.clone()),
            _ => return Err(Error::Invalid("scan requires an explicit provider route")),
        };
        let invocation = attempt.invocation();
        let permit = self
            .routes
            .as_ref()
            .ok_or(Error::Invalid("route runtime is not attached"))?
            .acquire(
                AcquireRoute {
                    plugin_id: self.request.execution.binding.provider.provider_id.clone(),
                    request_id: invocation.request_id,
                    attempt: invocation.attempt,
                    selection,
                },
                stop.clone(),
            )
            .await?;
        let route = match permit.lease().endpoint {
            RouteEndpoint::Direct => serde_json::json!({"kind":"direct"}),
            RouteEndpoint::Mixed { address } => {
                serde_json::json!({"kind":"proxy","url":format!("http://{address}")})
            }
        };
        self.ready.send_replace(Some(permit.cancellation()));
        self.state.lock().expect("scan context").permit = Some(permit);
        // Route acquisition may wait. Recheck the same frozen revisions under
        // the metadata lock immediately before the provider obtains any bytes.
        self.credentials(stop).await?;
        attempt.ensure_current()?;
        context.insert("route".into(), route);
        let bytes = serde_json::to_vec(&context).map_err(|_| Error::Invalid("context JSON"))?;
        if bytes.len() > store::MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        Ok(bytes)
    }

    async fn credentials(&self, stop: &CancellationToken) -> Result<Vec<u8>> {
        if stop.is_cancelled() {
            return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
        }
        // Once admitted, the original owner must settle BEGIN and its lifecycle
        // fence even when cancelled. Selecting here would drop that SQL future.
        let tx = match self.store.begin().await {
            Ok(tx) => tx,
            Err(error) if stop.is_cancelled() => {
                return Error::combine(
                    Err(Error::Plugin(weft_plugin_host::Error::Cancelled)),
                    Err(error),
                );
            }
            Err(error) => return Err(error),
        };
        let result = async {
            // Reject before taking the management lock or reading credentials;
            // the owned transaction still reaches the explicit finish below.
            if stop.is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            ManagementStore::lock(&tx).await?;
            if stop.is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            let (_, credentials) = guard_binding(&self.store, &tx, &self.request.execution).await?;
            guard_heads(&tx, &self.request.command_id.to_string()).await?;
            Ok(credentials.payload)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn revoked(&self) {
        let mut ready = self.ready.subscribe();
        loop {
            let token = ready.borrow_and_update().clone();
            if let Some(token) = token {
                token.cancelled().await;
                return;
            }
            if ready.changed().await.is_err() {
                return;
            }
        }
    }

    /// Call only after the original provider/weft-ingest completion has been joined.
    pub(crate) async fn finish<T>(&self, result: Result<T>) -> Result<T> {
        let (permit, primary) = {
            let mut state = self.state.lock().expect("scan context");
            (state.permit.take(), state.preparation_error.take())
        };
        let result = match primary {
            Some(primary) => Error::combine(Err(primary), result.map(|_| ())),
            None => result,
        };
        let cleanup = match permit {
            Some(permit) => permit.release().await.map_err(Error::from),
            None => Ok(()),
        };
        Error::combine(result, cleanup)
    }
}

#[cfg(test)]
mod credentials_contract {
    use super::*;
    use crate::store::entities::metadata;
    use sea_orm::{
        TransactionTrait,
        sea_query::{Alias, Query},
    };
    use std::time::Duration;
    use uuid::Uuid;
    use weft_storage::Store;

    const WAIT: Duration = Duration::from_millis(100);
    const DEADLINE: Duration = Duration::from_secs(5);

    struct Fixture {
        root: tempfile::TempDir,
        platform: Store,
        other: Store,
        context: InvocationContext,
    }

    impl Fixture {
        async fn open() -> Self {
            let root = tempfile::tempdir().unwrap();
            let url = format!("sqlite:{}", root.path().join("credentials.db").display());
            let platform = Store::open(&url).await.unwrap();
            let other = Store::open_existing(&url).await.unwrap();
            let store = ManagementStore::open(&platform).await.unwrap();
            let format = Format {
                name: "contract.credentials".into(),
                version: 1,
            };
            let binding = FrozenBinding {
                workspace_id: "contract-space".into(),
                node_id: store.node_id.clone(),
                provider: ProviderIdentity {
                    provider_id: "contract".into(),
                    artifact: "v1".into(),
                },
                source: RecordRef {
                    id: Uuid::new_v4(),
                    revision: 1,
                },
                account: RecordRef {
                    id: Uuid::new_v4(),
                    revision: 1,
                },
                remote_account: None,
                credential_revision: 1,
                subscription: None,
                association: None,
                selection_digest: digest_bytes(b"all"),
                identity_format: format.clone(),
                capability: Capability::Scan,
                capability_version: 1,
                state_format: format.clone(),
            };
            let scope = binding_digest(&binding).unwrap();
            // No provider, route, CAS or real credential fixture is required.
            // An uncancelled retry must reach the missing source (NotFound).
            let request = PrepareScan {
                command_id: Uuid::new_v4(),
                scope_id: Uuid::new_v4(),
                execution: Execution {
                    binding,
                    source: StatePart::new(format.clone(), scope, b"root".to_vec()).unwrap(),
                    selection: StatePart::new(format, scope, b"all".to_vec()).unwrap(),
                },
                heads: vec![],
                max_file_bytes: 1,
                run_input: None,
            };
            let context = InvocationContext::new(
                store,
                None,
                request,
                ScanCall {
                    route: Default::default(),
                    context_json: vec![],
                },
            );
            Self {
                root,
                platform,
                other,
                context,
            }
        }

        async fn held(&self, same_pool: bool) -> DatabaseTransaction {
            let db = if same_pool {
                &self.platform
            } else {
                &self.other
            };
            db.connection()
                .begin_with_options(sea_orm::TransactionOptions {
                    sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                    ..Default::default()
                })
                .await
                .unwrap()
        }

        async fn reuse(&self) {
            let stop = CancellationToken::new();
            assert!(matches!(
                tokio::time::timeout(DEADLINE, self.context.credentials(&stop))
                    .await
                    .unwrap(),
                Err(Error::NotFound)
            ));
            let tx = self.context.store.begin().await.unwrap();
            let original = ManagementStore::lock(&tx).await.unwrap();
            metadata::Entity::update_many()
                .col_expr(
                    metadata::Column::Sequence,
                    Expr::col(metadata::Column::Sequence).add(1),
                )
                .filter(metadata::Column::Id.eq(1))
                .exec(&tx)
                .await
                .unwrap();
            assert_cancelled(store::finish::<()>(tx, Err(cancelled())).await.unwrap_err());
            let retry = tokio::time::timeout(DEADLINE, self.context.store.begin())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(ManagementStore::lock(&retry).await.unwrap(), original);
            store::finish(retry, Ok(())).await.unwrap();
        }

        async fn close(self) {
            drop(self.context);
            self.other.close().await.unwrap();
            self.platform.close().await.unwrap();
            drop(self.root);
        }
    }

    fn cancelled() -> Error {
        Error::Plugin(weft_plugin_host::Error::Cancelled)
    }

    fn assert_cancelled(error: Error) {
        assert!(matches!(
            error,
            Error::Plugin(weft_plugin_host::Error::Cancelled)
        ));
    }

    #[tokio::test]
    async fn pre_cancelled_credentials_reject_without_pool_admission() {
        let fixture = Fixture::open().await;
        let held = fixture.held(true).await;
        let stop = CancellationToken::new();
        stop.cancel();
        assert_cancelled(
            tokio::time::timeout(WAIT, fixture.context.credentials(&stop))
                .await
                .unwrap()
                .unwrap_err(),
        );
        held.rollback().await.unwrap();
        fixture.reuse().await;
        fixture.close().await;
    }

    #[tokio::test]
    async fn admitted_credentials_settle_pool_and_sqlite_begin_before_cancel_return() {
        let fixture = Fixture::open().await;
        // Cover both pool acquisition and a different SQLite connection's
        // Immediate writer. The same future stays owned across every timeout.
        for same_pool in [true, false] {
            let held = fixture.held(same_pool).await;
            let stop = CancellationToken::new();
            let result = {
                let waiting = fixture.context.credentials(&stop);
                tokio::pin!(waiting);
                assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
                stop.cancel();
                assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
                held.rollback().await.unwrap();
                tokio::time::timeout(DEADLINE, &mut waiting).await.unwrap()
            };
            assert_cancelled(fixture.context.finish(result).await.unwrap_err());
            fixture.reuse().await;
        }
        fixture.close().await;
    }

    #[tokio::test]
    async fn cancelled_begin_rolls_back_before_management_sql() {
        let fixture = Fixture::open().await;
        let held = fixture.held(false).await;
        let original = metadata::Entity::find_by_id(1)
            .one(&held)
            .await
            .unwrap()
            .unwrap();
        metadata::Entity::delete_by_id(1).exec(&held).await.unwrap();
        let stop = CancellationToken::new();
        let result = {
            let waiting = fixture.context.credentials(&stop);
            tokio::pin!(waiting);
            assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
            stop.cancel();
            assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
            held.commit().await.unwrap();
            tokio::time::timeout(DEADLINE, &mut waiting).await.unwrap()
        };
        // Touching ManagementStore::lock after this cancelled BEGIN would
        // return Schema instead. Only the platform lifecycle fence may run.
        assert_cancelled(result.unwrap_err());
        metadata::Entity::insert(original.into_active_model())
            .exec(fixture.platform.connection())
            .await
            .unwrap();
        fixture.reuse().await;
        fixture.close().await;
    }

    #[tokio::test]
    async fn cancelled_fence_failure_survives_callback_and_outer_finish() {
        // Requires source-01's ManagementStore::begin wiring as well as the
        // frozen public helper. Without it this contract intentionally fails.
        let fixture = Fixture::open().await;
        let held = fixture.held(false).await;
        let original = held
            .query_one(
                Query::select()
                    .columns([Alias::new("schema_version"), Alias::new("owner_id")])
                    .from(Alias::new("weft_metadata"))
                    .and_where(Expr::col(Alias::new("id")).eq(1)),
            )
            .await
            .unwrap()
            .unwrap();
        let version: i32 = original.try_get("", "schema_version").unwrap();
        let owner: String = original.try_get("", "owner_id").unwrap();
        held.execute(
            Query::delete()
                .from_table(Alias::new("weft_metadata"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
        let stop = CancellationToken::new();
        let callback = fixture.context.callback();
        {
            let waiting = callback(
                Attempt::new(Uuid::new_v4().to_string(), 1).unwrap(),
                stop.clone(),
            );
            tokio::pin!(waiting);
            assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
            stop.cancel();
            assert!(tokio::time::timeout(WAIT, &mut waiting).await.is_err());
            held.commit().await.unwrap();
            assert!(
                tokio::time::timeout(DEADLINE, &mut waiting)
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        let error = fixture.context.finish::<()>(Ok(())).await.unwrap_err();
        let Error::Cleanup { cause, cleanup } = error else {
            panic!("cancelled admission must retain its settlement failure");
        };
        assert!(matches!(
            cause.as_ref(),
            Error::Plugin(weft_plugin_host::Error::Cancelled)
        ));
        assert!(matches!(
            cleanup.as_ref(),
            Error::Store(weft_storage::StoreError::Schema)
        ));
        // With no pending cancellation, the same begin error keeps its class.
        let fresh_stop = CancellationToken::new();
        assert!(matches!(
            fixture.context.credentials(&fresh_stop).await,
            Err(Error::Store(weft_storage::StoreError::Schema))
        ));
        fixture
            .platform
            .connection()
            .execute(
                Query::insert()
                    .into_table(Alias::new("weft_metadata"))
                    .columns([
                        Alias::new("id"),
                        Alias::new("schema_version"),
                        Alias::new("owner_id"),
                    ])
                    .values_panic([1.into(), version.into(), owner.into()]),
            )
            .await
            .unwrap();
        fixture.reuse().await;
        drop(callback);
        fixture.close().await;
    }
}
