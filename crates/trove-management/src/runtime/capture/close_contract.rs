//! Private arbitration contracts; real RouteRuntime tokens, no provider process.
//! Typed error cases inject causes only, not a simulated SQL/provider runtime.
use super::*;
use weft_core::service::Owner;

async fn direct_permit(caller: &CancellationToken) -> (Arc<Owner>, Arc<RouteRuntime>, RoutePermit) {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    owner
        .storage(|s| {
            Box::pin(async move {
                weft_route::ensure_schema(s.connection())
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    let routes = weft_route::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let permit = acquire_capture_route(
        &routes,
        AcquireRoute {
            plugin_id: "trove.browser".into(),
            request_id: uuid::Uuid::now_v7().to_string(),
            attempt: 1,
            selection: RouteSelection::Direct,
        },
        caller,
    )
    .await
    .unwrap();
    (owner, routes, permit)
}

#[tokio::test]
async fn shutdown_wins_when_route_and_owner_stop_are_both_ready() {
    // Cover both the first poll and a previously suspended execution. The
    // arbitration future is deliberately not spawned, so it cannot run until
    // BOTH the owner token and the actual permit token are ready.
    for poll_before_shutdown in [false, true] {
        let writer_stop = CancellationToken::new();
        let (owner, routes, permit) = direct_permit(&writer_stop).await;
        let revoked = permit.cancellation();
        let control = execution::Control {
            download_admission: None,
            scratch_admission: None,
            handoff_route_sink: Arc::new(std::sync::RwLock::new(None)),
            per_provider: 1,
            wait_for_capacity: false,
            progress: super::super::progress::ProgressState::new(
                &weft_ingest::JobKey {
                    namespace: "trove".into(),
                    command_id: uuid::Uuid::now_v7().to_string(),
                },
                "control-fixture",
            ),
            cancel: CancellationToken::new(),
            pause: CancellationToken::new(),
            shutdown: CancellationToken::new(),
        };
        let (tx, mut rx) = watch::channel(None);
        let mut selected = Box::pin(stopping(&control, &mut rx));
        if poll_before_shutdown {
            assert!(futures::poll!(selected.as_mut()).is_pending());
        }
        tx.send_replace(Some(revoked.clone()));
        if poll_before_shutdown {
            assert!(futures::poll!(selected.as_mut()).is_pending());
        }
        // Shutdown and a real route disable can both be ready at the next poll.
        control.shutdown.cancel();
        writer_stop.cancel();
        routes.set_enabled("direct".into(), false).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), revoked.cancelled())
            .await
            .unwrap();
        assert!(control.shutdown.is_cancelled() && revoked.is_cancelled());
        assert!(!control.cancel.is_cancelled());
        let reason = tokio::time::timeout(Duration::from_secs(5), selected)
            .await
            .unwrap();
        assert_eq!(reason, Stop::Shutdown);
        let joined = reason
            .finish(Err(Error::Ingest(weft_ingest::Error::Closed)))
            .unwrap_err();
        // The existing execution normalizer may query the durable paused job;
        // no synthetic Route error prevents it from doing so.
        assert!(matches!(joined, Error::Ingest(weft_ingest::Error::Closed)));
        assert!(execution::interrupted(&joined));
        permit.release().await.unwrap();
        routes.close().await.unwrap();
        owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn independent_route_disable_stays_an_error_after_later_shutdown() {
    let writer_stop = CancellationToken::new();
    let (owner, routes, permit) = direct_permit(&writer_stop).await;
    let revoked = permit.cancellation();
    let control = execution::Control {
        download_admission: None,
        scratch_admission: None,
        handoff_route_sink: Arc::new(std::sync::RwLock::new(None)),
        per_provider: 1,
        wait_for_capacity: false,
        progress: super::super::progress::ProgressState::new(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
            "control-fixture",
        ),
        cancel: CancellationToken::new(),
        pause: CancellationToken::new(),
        shutdown: CancellationToken::new(),
    };
    let (_tx, mut rx) = watch::channel(Some(revoked.clone()));
    let mut selected = Box::pin(stopping(&control, &mut rx));
    assert!(futures::poll!(selected.as_mut()).is_pending());
    // The route is independently disabled after pause admission. Even
    // if ingest stops before the next poll, the revocation must survive.
    control.pause.cancel();
    routes.set_enabled("direct".into(), false).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), revoked.cancelled())
        .await
        .unwrap();
    assert!(!writer_stop.is_cancelled());
    assert!(!control.shutdown.is_cancelled());
    writer_stop.cancel();
    let reason = tokio::time::timeout(Duration::from_secs(5), selected)
        .await
        .unwrap();
    assert_eq!(reason, Stop::Revoked);
    // A later owner close while joining cannot erase the selected independent
    // revocation. Only an interruption with no real failure becomes Route.
    control.shutdown.cancel();
    let error = reason
        .finish(Err(Error::Ingest(weft_ingest::Error::Cancelled)))
        .unwrap_err();
    assert!(matches!(error, Error::Route(RouteError::Cancelled)));
    assert!(!execution::interrupted(&error));
    permit.release().await.unwrap();
    routes.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn explicit_cancel_keeps_its_existing_priority() {
    let control = execution::Control {
        download_admission: None,
        scratch_admission: None,
        handoff_route_sink: Arc::new(std::sync::RwLock::new(None)),
        per_provider: 1,
        wait_for_capacity: false,
        progress: super::super::progress::ProgressState::new(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
            "control-fixture",
        ),
        cancel: CancellationToken::new(),
        pause: CancellationToken::new(),
        shutdown: CancellationToken::new(),
    };
    let revoked = CancellationToken::new();
    control.cancel.cancel();
    control.shutdown.cancel();
    revoked.cancel();
    let (_tx, mut rx) = watch::channel(Some(revoked));
    assert_eq!(stopping(&control, &mut rx).await, Stop::Cancel);
}

#[test]
fn close_and_revocation_preserve_preparation_completion_and_release_errors() {
    let completion = Arc::new(connectrpc::ConnectError::internal("contract completion"));
    let joined = restore_cause(
        Error::Ingest(weft_ingest::Error::Cleanup {
            cause: Arc::new(weft_ingest::Error::ContextPreparation(Arc::new(
                connectrpc::ConnectError::resource_exhausted("contract preparation"),
            ))),
            cleanup: Arc::new(weft_ingest::Error::Completion(completion.clone())),
        }),
        &Error::Capacity,
    );
    for reason in [Stop::Shutdown, Stop::Revoked] {
        let result = Error::combine(
            reason.finish(Err(joined.clone())),
            Err(Error::Route(RouteError::Shutdown)),
        );
        let error = result.unwrap_err();
        assert!(!execution::interrupted(&error));
        let Error::Cleanup { cause, cleanup } = error else {
            panic!("release must remain a separate cleanup branch");
        };
        assert!(matches!(
            cleanup.as_ref(),
            Error::Route(RouteError::Shutdown)
        ));
        let Error::Cleanup { cause, cleanup } = cause.as_ref() else {
            panic!("preparation and completion must both survive");
        };
        assert!(matches!(cause.as_ref(), Error::Capacity));
        let Error::Ingest(weft_ingest::Error::Completion(actual)) = cleanup.as_ref() else {
            panic!("completion cause must retain its type");
        };
        assert!(Arc::ptr_eq(actual, &completion));
    }
}

#[test]
fn close_and_revocation_preserve_provider_cleanup_sql_and_release_errors() {
    let sql =
        weft_storage::DatabaseError::from(sea_orm::DbErr::Custom("contract SQL cause".into()));
    let joined = Error::Ingest(weft_ingest::Error::Cleanup {
        cause: Arc::new(weft_ingest::Error::Provider(
            weft_plugin_host::Error::CallCleanup {
                cause: Arc::new(weft_plugin_host::Error::Cancelled),
                cleanup: Arc::new(weft_plugin_host::Error::Timeout),
            },
        )),
        cleanup: Arc::new(weft_ingest::Error::Job(
            weft_ingest::jobs::JobError::Database(sql.clone()),
        )),
    });
    for reason in [Stop::Shutdown, Stop::Revoked] {
        let error = Error::combine(
            reason.finish(Err(joined.clone())),
            Err(Error::Route(RouteError::Unavailable)),
        )
        .unwrap_err();
        assert!(!execution::interrupted(&error));
        let Error::Cleanup { cause, cleanup } = error else {
            panic!("release failure must be retained");
        };
        assert!(matches!(
            cleanup.as_ref(),
            Error::Route(RouteError::Unavailable)
        ));
        let Error::Ingest(weft_ingest::Error::Cleanup { cause, cleanup }) = cause.as_ref() else {
            panic!("original Ingest error branches must be retained");
        };
        let weft_ingest::Error::Job(weft_ingest::jobs::JobError::Database(actual)) =
            cleanup.as_ref()
        else {
            panic!("SQL cause must retain its type");
        };
        assert!(matches!(
            actual.private_cause(),
            Some(sea_orm::DbErr::Custom(_))
        ));
        assert!(std::ptr::eq(
            actual.private_cause().unwrap(),
            sql.private_cause().unwrap(),
        ));
        let weft_ingest::Error::Provider(weft_plugin_host::Error::CallCleanup { cause, cleanup }) =
            cause.as_ref()
        else {
            panic!("provider primary and cleanup must both survive");
        };
        assert!(matches!(cause.as_ref(), weft_plugin_host::Error::Cancelled));
        assert!(matches!(cleanup.as_ref(), weft_plugin_host::Error::Timeout));
    }
}

#[test]
fn route_errors_and_canceled_transport_codes_are_not_normal_interrupts() {
    let canceled = Arc::new(connectrpc::ConnectError::canceled("contract transport"));
    for reason in [Stop::Shutdown, Stop::Revoked] {
        for route in [
            RouteError::Cancelled,
            RouteError::Storage,
            RouteError::Unavailable,
        ] {
            let error = reason.finish(Err(Error::Route(route.clone()))).unwrap_err();
            assert!(!execution::interrupted(&error));
            assert!(matches!(error, Error::Route(actual) if actual == route));
        }
        for input in [
            weft_ingest::Error::ContextPreparation(canceled.clone()),
            weft_ingest::Error::Completion(canceled.clone()),
        ] {
            let error = reason.finish(Err(Error::Ingest(input))).unwrap_err();
            assert!(!execution::interrupted(&error));
            let Error::Ingest(
                weft_ingest::Error::ContextPreparation(actual)
                | weft_ingest::Error::Completion(actual),
            ) = error
            else {
                panic!("a Canceled code cannot erase a typed failure");
            };
            assert!(Arc::ptr_eq(&actual, &canceled));
        }
    }
}
