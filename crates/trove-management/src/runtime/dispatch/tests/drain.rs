//! Real SQLite, route actor and Management dispatcher, without a provider process.
use super::*;
use crate::external::{CancelOperation, DispatchOperation};
use uuid::Uuid;
use weft_route::{AcquireRoute, RouteSelection};

async fn ready(manager: &Management, token: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            let status = manager.drain_status(token.into()).await.unwrap();
            if status.ready {
                assert_eq!((status.active, status.queued, status.routes), (0, 0, 0));
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn heartbeats_keep_admission_fenced_only_while_the_owner_is_live() {
    let f = Fixture::local().await;
    let m = &f.manager;
    let token = m.begin_drain(600_000).await.unwrap().token;
    for _ in 0..2 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(500)).await;
        tokio::time::resume();
        assert!(matches!(m.admit_work(), Err(Error::Conflict)));
        let status = m.drain_status(token.clone()).await.unwrap();
        assert!(!status.renewed && status.remaining_ms <= 100_000);
        let renewed = m.renew_drain(token.clone()).await.unwrap();
        assert!(renewed.renewed);
        assert_eq!(renewed.remaining_ms, 600_000);
    }
    m.resume_drain(token.clone()).await.unwrap();
    assert!(m.admit_work().is_ok());
    assert!(m.renew_drain(token).await.is_err());

    let lost = m.begin_drain(30_000).await.unwrap().token;
    m.renew_drain(lost.clone()).await.unwrap();
    let db = m.store.begin().await.unwrap();
    let mut late = Box::pin(m.renew_drain(lost.clone()));
    assert!(futures::poll!(late.as_mut()).is_pending());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();
    db.commit().await.unwrap();
    assert!(late.await.is_err());
    assert!(m.admit_work().is_ok());
    let current = m.begin_drain(30_000).await.unwrap().token;
    assert!(m.renew_drain(lost).await.is_err());
    m.demote_owner().await.unwrap();
    assert!(m.renew_drain(current).await.is_err());
    f.close().await;
}

#[tokio::test]
async fn deadline_reopens_admission_and_fences_stale_operators() {
    let f = Fixture::local().await;
    let m = &f.manager;
    let source = f.source("file-0").await;
    for invalid in [0, 900_001, u64::MAX] {
        assert!(matches!(
            m.begin_drain(invalid).await,
            Err(Error::Invalid(_))
        ));
    }

    // The first poll fences new work synchronously. Cancelling this observer
    // before the initial database snapshot returns must release the fence.
    let db = m.store.begin().await.unwrap();
    let mut abandoned = Box::pin(m.begin_drain(900_000));
    assert!(futures::poll!(abandoned.as_mut()).is_pending());
    assert!(matches!(m.admit_work(), Err(Error::Conflict)));
    drop(abandoned);
    db.commit().await.unwrap();

    let first = m.begin_drain(900_000).await.unwrap();
    assert!((1..=900_000).contains(&first.remaining_ms));
    assert!(matches!(m.begin_drain(1).await, Err(Error::Conflict)));
    assert!(m.resume_drain(id()).await.is_err());
    assert!(m.seal_drain(id()).await.is_err());
    assert!(matches!(
        m.submit(submit(&source, false)).await,
        Err(Error::Conflict)
    ));

    // The token is valid when seal starts, but its deadline passes while the
    // sole SQLite writer connection is still checked out.
    let db = m.store.begin().await.unwrap();
    let mut seal = Box::pin(m.seal_drain(first.token.clone()));
    assert!(futures::poll!(seal.as_mut()).is_pending());
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(900_000)).await;
    assert!(seal.await.is_err());
    assert!(m.drain_status(first.token.clone()).await.is_err());
    assert!(m.seal_drain(first.token.clone()).await.is_err());
    tokio::time::resume();
    db.commit().await.unwrap();
    let job = m.submit(submit(&source, false)).await.unwrap();
    let next = m.begin_drain(30_000).await.unwrap();
    assert_ne!(first.token, next.token);
    assert!(m.resume_drain(first.token).await.is_err());
    assert!(matches!(
        m.submit(submit(&source, false)).await,
        Err(Error::Conflict)
    ));
    let resumed = m.resume_drain(next.token.clone()).await.unwrap();
    assert!(!resumed.ready);
    assert_eq!(resumed.remaining_ms, 0);
    assert!(m.drain_status(next.token).await.is_err());
    assert_eq!(m.cancel(&job.command_id).await.unwrap().state, "cancelled");

    let last = m.begin_drain(30_000).await.unwrap();
    let db = m.store.begin().await.unwrap();
    let mut renewal = Box::pin(m.renew_drain(last.token.clone()));
    assert!(futures::poll!(renewal.as_mut()).is_pending());
    let mut resume = Box::pin(m.resume_drain(last.token.clone()));
    assert!(futures::poll!(resume.as_mut()).is_pending());
    drop(resume);
    assert!(m.admit_work().is_ok());
    assert!(m.seal_drain(last.token).await.is_err());
    let mut replacement = Box::pin(m.begin_drain(60_000));
    assert!(futures::poll!(replacement.as_mut()).is_pending());
    db.commit().await.unwrap();
    let (renewal, replacement) = tokio::join!(renewal, replacement);
    assert!(matches!(renewal, Err(Error::Conflict)));
    let replacement = replacement.unwrap();
    assert!(replacement.remaining_ms > 30_000);
    m.resume_drain(replacement.token).await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn detached_submit_fences_seal_through_binding_queue_and_cancel() {
    let f = Fixture::local().await;
    let m = &f.manager;
    let source = f.source("file-1").await;
    let input = submit(&source, false);
    let command = input.command_id.clone();
    // Hold the selector read before the binding transaction. The dispatcher
    // owns the intent but neither a durable row nor an execution exists yet.
    let gate = m.store.plugin_defaults.write().await;
    let mut observer = Box::pin(m.submit(input));
    assert!(futures::poll!(observer.as_mut()).is_pending());
    drop(observer);

    let status = m.begin_drain(30_000).await.unwrap();
    assert!(!status.ready && status.active > 0);
    assert_eq!(status.queued, 0);
    assert!(m.seal_drain(status.token.clone()).await.is_err());
    drop(gate);
    tokio::time::timeout(WAIT, async {
        while m.drain_status(status.token.clone()).await.unwrap().queued != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(m.job(&command).await.unwrap().state, "pending");
    assert!(m.renew_drain(status.token.clone()).await.unwrap().renewed);
    assert!(matches!(
        m.start(direct(&command)).await,
        Err(Error::Conflict)
    ));
    assert!(m.seal_drain(status.token.clone()).await.is_err());
    assert_eq!(m.cancel(&command).await.unwrap().state, "cancelled");
    ready(m, &status.token).await;

    // A cancellation/cleanup racing the status report must still block seal.
    let tail = m.continue_work().unwrap();
    assert!(m.seal_drain(status.token.clone()).await.is_err());
    drop(tail);
    let sealed = m.seal_drain(status.token.clone()).await.unwrap();
    assert!(sealed.ready);
    assert!(matches!(
        m.renew_drain(status.token.clone()).await,
        Err(Error::Closed)
    ));
    assert!(!m.stop.is_cancelled());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    assert!(m.resume_drain(status.token).await.is_err());
    assert!(matches!(
        m.submit(submit(&source, false)).await,
        Err(Error::Closed)
    ));
    assert!(matches!(m.begin_drain(30_000).await, Err(Error::Closed)));
    f.close().await;
}

#[tokio::test]
async fn running_lease_and_route_block_seal_while_heartbeat_and_cleanup_continue() {
    let f = Fixture::local().await;
    let m = &f.manager;
    let source = f.source("file-2").await;
    let job = m.submit(submit(&source, false)).await.unwrap();
    let key = store::job_key(&job.command_id).unwrap();
    let claim = m
        .ingest
        .jobs()
        .claim(&key, &m.store.node_id, "worker", 30_000)
        .await
        .unwrap();
    let route = m
        .routes_runtime()
        .unwrap()
        .acquire(
            AcquireRoute {
                plugin_id: "fixture".into(),
                request_id: id(),
                attempt: 1,
                selection: RouteSelection::Direct,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let status = m.begin_drain(30_000).await.unwrap();
    assert!(status.active > 0 && !status.ready);
    assert_eq!((status.queued, status.routes), (0, 1));
    assert!(matches!(
        m.claim_subscription_pull("worker", "test", "", None).await,
        Err(Error::Conflict)
    ));
    m.heartbeat_subscription_pull(&claim.lease_proof())
        .await
        .unwrap();
    assert!(m.seal_drain(status.token.clone()).await.is_err());
    m.ingest.jobs().pause(&claim).await.unwrap();
    assert!(m.seal_drain(status.token.clone()).await.is_err());
    route.release().await.unwrap();
    ready(m, &status.token).await;
    let (resume, seal) = tokio::join!(
        m.resume_drain(status.token.clone()),
        m.seal_drain(status.token.clone()),
    );
    assert_ne!(resume.is_ok(), seal.is_ok());
    assert_eq!(m.admit_work().is_ok(), resume.is_ok());
    f.close().await;
}

#[tokio::test]
async fn new_billing_and_previews_are_fenced_but_read_and_withdrawal_remain_live() {
    let f = Fixture::local().await;
    let m = &f.manager;
    let operation_id = crate::external::tests::selected(&m.store)
        .await
        .operation
        .id;
    let status = m.begin_drain(30_000).await.unwrap();
    let before = m.get_operation(operation_id).await.unwrap();
    let error = m
        .dispatch_operation(DispatchOperation {
            command_id: Uuid::now_v7(),
            operation_id,
            expected_revision: 1,
            confirmation_id: Uuid::now_v7(),
            route: RouteChoice::default(),
            context: Vec::new(),
        })
        .await
        .unwrap_err();
    assert!(matches!(error.cause, Error::Conflict));
    assert_eq!(m.get_operation(operation_id).await.unwrap(), before);
    assert!(matches!(
        m.run_subscription_now(Default::default()).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        m.put_subscription_backfill(PutSubscriptionBackfillRequest {
            dry_run: true,
            ..Default::default()
        })
        .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        m.rpc_enrich_preview(None, Default::default()).await,
        Err(Error::Conflict)
    ));
    let cancelled = m
        .cancel_operation(CancelOperation {
            command_id: Uuid::now_v7(),
            operation_id,
            expected_revision: 1,
        })
        .await
        .unwrap();
    assert!(cancelled.cancel_requested && cancelled.locally_drained);
    ready(m, &status.token).await;
    m.seal_drain(status.token).await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn shutdown_requires_a_new_failed_attempt_and_keeps_later_sql_failure() {
    use sea_orm::{ConnectionTrait, sea_query::Query};
    use weft_ingest::{FailureKind, JobFailure};

    let f = Fixture::local().await;
    let m = &f.manager;
    let source = f.source("file-0").await;
    let command = m.submit(submit(&source, false)).await.unwrap().command_id;
    let key = store::job_key(&command).unwrap();
    let mut job = JobCompletion {
        log: operations::JobLog {
            job_id: command.clone(),
            provider_id: "fixture".into(),
            subscription_id: None,
            diagnostics: None,
        },
        store: m.store.clone(),
        previous_attempt: 0,
    };
    let provider = || {
        Error::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
            Arc::new(weft_core::ConnectError::unauthenticated("fixture")),
        )))
    };
    let failure = Failure::record(provider(), "test_provider");
    let label = "plugin.rpc/unauthenticated";
    // A persisted error ID on an unclaimed job is insufficient.
    assert!(!job.persist(label, &failure).await.unwrap());
    let claim = m
        .ingest
        .jobs()
        .claim(&key, &m.store.node_id, "worker", 30_000)
        .await
        .unwrap();
    let failed = m
        .ingest
        .jobs()
        .fail(
            &claim,
            JobFailure {
                kind: FailureKind::Authentication,
                operation: "discover".into(),
                detail: "fixture".into(),
            },
        )
        .await
        .unwrap();
    assert!(job.persist(label, &failure).await.unwrap());
    job.previous_attempt = failed.attempt;
    assert!(!job.persist(label, &failure).await.unwrap());
    job.previous_attempt = 0;

    let first = owned_with_origin(
        std::future::ready(Err::<(), _>(provider())),
        "test_provider",
        &m.logging,
        m.failures.clone(),
        CompletionOrigin::Job(Arc::new(job)),
    )
    .await
    .unwrap_err();
    let db = m.store.connection.clone();
    let sql = owned(
        async move {
            let query = Query::select()
                .column("value")
                .from("absent_shutdown_fixture")
                .to_owned();
            db.query_one(&query).await?;
            Ok(())
        },
        "test_database",
        &m.logging,
        m.failures.clone(),
    )
    .await
    .unwrap_err();
    assert!(matches!(sql.cause, Error::Database(_)));
    assert_eq!(m.close_for_shutdown().await.unwrap_err().id, sql.id);
    assert_eq!(m.close().await.unwrap_err().id, first.id);
    f.host.close().await.unwrap();
    f.owner.close().await.unwrap();
    f.files.close().await.unwrap();
    m.logging.close().await.unwrap();
}

#[tokio::test]
async fn accepted_episode_blocks_seal_between_nas_scans_until_revoked() {
    use crate::{
        api::{ManagementService, RequestMediaImportRequest},
        media_schedule::{ImportState, LocalRss, MediaSchedule},
        rpc::Rpc,
    };
    use buffa::Message;
    use connectrpc::{HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::{bytes::Bytes, sync::CancellationToken};

    let f = Fixture::local().await;
    let m = &f.manager;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let subscription =
        LocalRss::approve_imports(&m.store, "media", "Series".into(), format!("{origin}/feed"))
            .await
            .unwrap();
    let schedule = MediaSchedule::open(&m.store, "media", &subscription)
        .await
        .unwrap();
    let stop = weft_core::CancellationToken::new();
    let respond = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![];
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"GET /feed "));
        let body = format!(
            r#"<rss><channel><item><guid>release</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="5000" url="{origin}/file.mp4"/></item></channel></rss>"#
        );
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    };
    tokio::time::timeout(WAIT, async {
        let (refresh, ()) = tokio::join!(schedule.refresh_rss_calendar(&stop), respond);
        refresh.unwrap();
    })
    .await
    .unwrap();
    let candidates = || MediaSchedule::import_candidates(&m.store, "media");
    let candidate = candidates().await.unwrap().pop().unwrap();
    assert_eq!(candidate.state, ImportState::Available);
    let idle = m.begin_drain(30_000).await.unwrap();
    ready(m, &idle.token).await;
    m.resume_drain(idle.token).await.unwrap();

    // Keep the consumer live but do not run its next scan before the drain.
    let rpc = Rpc::new(m.clone(), Arc::new(|_| Ok(())))
        .with_workspace_scope("media")
        .with_nas_media_imports(
            Arc::new(|_| Ok(())),
            Arc::new(std::sync::OnceLock::from(CancellationToken::new())),
        );
    let body = Bytes::from(
        RequestMediaImportRequest {
            workspace_id: "media".into(),
            subscription,
            ticket: candidate.ticket.clone(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let view = RequestMediaImportRequest::decode_view(&body).unwrap();
    rpc.request_media_import(
        RequestContext::new(Default::default()),
        ServiceRequest::from_parts(&view, &body),
    )
    .await
    .unwrap();
    drop(rpc);
    // The first snapshot counts work admitted before the fence. Verify that
    // the ticket alone still prevents sealing once those tasks have settled.
    let mut drain = m.begin_drain(30_000).await.unwrap();
    tokio::time::timeout(WAIT, async {
        while drain.active != 0 {
            assert_eq!((drain.queued, drain.ready), (1, false));
            tokio::task::yield_now().await;
            drain = m.drain_status(drain.token.clone()).await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!((drain.active, drain.queued, drain.ready), (0, 1, false));
    let processing = m.continue_work().unwrap();
    assert!(m.renew_drain(drain.token.clone()).await.unwrap().renewed);
    drop(processing);
    assert!(matches!(
        m.renew_drain(drain.token.clone()).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(m.admit_work(), Err(Error::Conflict)));
    let observed = m.drain_status(drain.token.clone()).await.unwrap();
    assert_eq!(
        (observed.active, observed.queued, observed.ready),
        (0, 1, false)
    );
    assert!(matches!(
        m.seal_drain(drain.token.clone()).await,
        Err(Error::Conflict)
    ));
    m.resume_drain(drain.token).await.unwrap();
    assert!(m.admit_work().is_ok());
    assert_eq!(candidates().await.unwrap()[0].state, ImportState::Pending);
    schedule.set_rss_imports(false).await.unwrap();
    schedule.set_rss_imports(true).await.unwrap();
    assert!(matches!(
        schedule.request_episode(&candidate.ticket).await,
        Err(Error::Disabled)
    ));
    let idle = m.begin_drain(30_000).await.unwrap();
    ready(m, &idle.token).await;
    assert!(m.seal_drain(idle.token).await.unwrap().ready);
    f.close().await;
}
