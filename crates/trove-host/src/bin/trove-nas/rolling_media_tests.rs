//! Exercise the production media gate, root lease, durable writer epochs and
//! authenticated RPC without a NAS, external feeds or a PostgreSQL service.
use super::super::execution_tests::{input, sqlite_services};
use super::*;
use buffa::{HasMessageView, Message};
use connectrpc::{RequestContext, ServiceRequest};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use trove_management::{
    api::{ListMediaImportsRequest, ManagementService, RequestMediaImportRequest},
    media_schedule::{ImportState, LocalRss, MediaSchedule, RssScope},
    rpc::Rpc,
};

async fn list(rpc: &Rpc, workspace: &str) -> std::result::Result<(), ErrorCode> {
    let body = bytes::Bytes::from(
        ListMediaImportsRequest {
            workspace_id: workspace.to_owned(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let view = ListMediaImportsRequest::decode_view(&body).unwrap();
    rpc.list_media_imports(
        RequestContext::new(http::HeaderMap::new()),
        ServiceRequest::from_parts(&view, &body),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.code)
}

async fn request(server: &TcpListener, path: &str) -> TcpStream {
    let wait = Duration::from_secs(20);
    let (mut stream, _) = timeout(wait, server.accept()).await.unwrap().unwrap();
    let mut request = vec![];
    while !request.ends_with(b"\r\n\r\n") {
        request.push(timeout(wait, stream.read_u8()).await.unwrap().unwrap());
        assert!(request.len() < 16384);
    }
    assert!(request.starts_with(format!("GET /{path} ").as_bytes()));
    stream
}

async fn activate(services: &super::super::Services, epoch: i64, workspace: &str) {
    let fence = services.platform.as_ref().unwrap().writer_fence();
    services
        .owner
        .as_ref()
        .unwrap()
        .storage(move |store| {
            Box::pin(async move {
                store.set_writer_fence(fence);
                Ok(())
            })
        })
        .await
        .unwrap();
    services
        .current_management()
        .activate_owner_with_adopted(workspace, epoch as u64, vec![])
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_media_drains_before_unlock_and_rebinds_only_to_the_current_writer() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let config = input(dir.path());
    fs::write(
        dir.path().join(".trove-volume-id"),
        config.volume.id.to_string(),
    )
    .unwrap();
    let blue = Layout::open(config.data_root.clone(), true, &config.volume).unwrap();
    let _cas = FileStore::open(blue.root.join("cas")).unwrap();
    let services = sqlite_services(dir.path()).await;
    let manager = services.current_management();
    let store = services.platform.as_ref().unwrap();
    blue.finish_initialize(store.identity().await.unwrap())
        .unwrap();
    let green = Layout::open_standby(config.data_root.clone(), &config.volume).unwrap();
    let workspace = &config.workspace_id;
    let stop = CancellationToken::new();
    let slot = || RollingMedia {
        probe: dir.path().join("unused"),
        admission: Arc::new(|| Ok(())),
        dispatch: services.logging.as_ref().unwrap().dispatch(),
        consumer: watch::channel(None).0,
        driver: None,
    };
    let rpc = |slot: &RollingMedia| {
        Rpc::new(manager.clone(), Arc::new(|_| Ok(())))
            .with_workspace_scope(workspace)
            .with_rolling_media_imports(Arc::new(|_| Ok(())), slot.consumer.subscribe())
    };
    let mut first = slot();
    let mut next = slot();
    let old_rpc = rpc(&first);
    let new_rpc = rpc(&next);
    let denied = Err(ErrorCode::PermissionDenied);
    assert_eq!(list(&old_rpc, workspace).await, denied);

    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = LocalRss::approve(
        &manager.store,
        workspace,
        "Series".into(),
        format!("http://{}/feed", server.local_addr().unwrap()),
        RssScope::All,
    )
    .await
    .unwrap();
    let schedule = MediaSchedule::open(&manager.store, workspace, &id)
        .await
        .unwrap();
    schedule.set_rss_automatic(true).await.unwrap();
    let epoch = store
        .promote_writer_epoch_from(None, None, "blue")
        .await
        .unwrap();
    activate(&services, epoch, workspace).await;
    let start = |slot: &mut RollingMedia, layout: &Layout, epoch: i64, holder: &str| {
        slot.start(
            manager.clone(),
            &config,
            &stop,
            epoch as u64,
            holder,
            layout,
        )
    };
    assert!(start(&mut next, &green, epoch, "blue").is_err());
    assert!(start(&mut first, &blue, epoch, "green").is_err());
    assert!(start(&mut first, &blue, epoch + 1, "blue").is_err());
    start(&mut first, &blue, epoch, "blue").unwrap();
    assert!(start(&mut first, &blue, epoch, "blue").is_err());
    let wait = Duration::from_secs(20);
    let mut stream = request(&server, "feed").await;
    list(&old_rpc, workspace).await.unwrap();
    assert_eq!(list(&new_rpc, workspace).await, denied);
    // Queue a real import just before handoff. The successor must discover
    // the same ticket from storage without the client resubmitting it.
    let address = server.local_addr().unwrap();
    let manual = LocalRss::approve(
        &manager.store,
        workspace,
        "Manual".into(),
        format!("http://{address}/manual"),
        RssScope::All,
    )
    .await
    .unwrap();
    let imports = MediaSchedule::open(&manager.store, workspace, &manual)
        .await
        .unwrap();
    imports.set_rss_imports(true).await.unwrap();
    let respond = async {
        let mut stream = request(&server, "manual").await;
        let body = format!(
            r#"<rss><channel><item><guid>a</guid><title>Manual S01E01 [1080p]</title><enclosure type="video/mp4" length="65536" url="http://{address}/episode"/></item></channel></rss>"#
        );
        stream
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
    let calendar_stop = weft_core::CancellationToken::new();
    let (calendar, ()) = tokio::join!(imports.refresh_rss_calendar(&calendar_stop), respond);
    calendar.unwrap();
    let ticket = LocalRss::import_candidates(&manager.store, workspace)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .ticket;
    let body = bytes::Bytes::from(
        RequestMediaImportRequest {
            workspace_id: workspace.clone(),
            subscription: manual,
            ticket: ticket.clone(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let view = RequestMediaImportRequest::decode_view(&body).unwrap();
    old_rpc
        .request_media_import(
            RequestContext::new(http::HeaderMap::new()),
            ServiceRequest::from_parts(&view, &body),
        )
        .await
        .unwrap();
    let old = first.consumer.borrow().clone().unwrap();
    timeout(wait, first.drain()).await.unwrap().unwrap();
    assert!(old.is_cancelled());
    assert_eq!(list(&old_rpc, workspace).await, denied);
    assert_eq!(
        timeout(wait, stream.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    assert!(green.acquire_exclusive().is_err());

    // A failed handoff resumes the same PG epoch with fresh consumer authority.
    manager.prepare_handoff_for_host(10_000).await.unwrap();
    assert!(start(&mut first, &blue, epoch, "blue").is_err());
    manager.resume_from_handoff(workspace).await.unwrap();
    start(&mut first, &blue, epoch, "blue").unwrap();
    assert!(old.is_cancelled());
    list(&old_rpc, workspace).await.unwrap();
    let mut pending_stream = request(&server, "manual").await;
    first.drain().await.unwrap();
    assert_eq!(
        timeout(wait, pending_stream.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_eq!(
        old_rpc
            .request_media_import(
                RequestContext::new(http::HeaderMap::new()),
                ServiceRequest::from_parts(&view, &body)
            )
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::PermissionDenied
    );
    manager.prepare_handoff_for_host(10_000).await.unwrap();
    blue.release_exclusive().unwrap();
    green.acquire_exclusive().unwrap();
    assert!(
        store
            .promote_writer_epoch_from(Some(epoch), Some("wrong"), "green")
            .await
            .is_err()
    );
    assert_eq!(list(&new_rpc, workspace).await, denied);
    let successor = store
        .promote_writer_epoch_from(Some(epoch), Some("blue"), "green")
        .await
        .unwrap();
    services
        .ingest
        .as_ref()
        .unwrap()
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    activate(&services, successor, workspace).await;
    start(&mut next, &green, successor, "green").unwrap();
    assert_eq!(list(&old_rpc, workspace).await, denied);
    list(&new_rpc, workspace).await.unwrap();
    let mut resumed = request(&server, "manual").await;
    new_rpc
        .request_media_import(
            RequestContext::new(http::HeaderMap::new()),
            ServiceRequest::from_parts(&view, &body),
        )
        .await
        .unwrap();
    let pending = LocalRss::import_candidates(&manager.store, workspace)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].state, ImportState::Pending);
    assert_eq!(pending[0].ticket, ticket);
    // A retry of the same pending ticket must not start another transfer.
    assert!(
        timeout(Duration::from_millis(200), server.accept())
            .await
            .is_err()
    );
    stop.cancel();
    assert_eq!(list(&new_rpc, workspace).await, denied);
    next.drain().await.unwrap();
    assert_eq!(
        timeout(wait, resumed.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    services.close().await.unwrap();
}

#[tokio::test]
async fn rolling_media_resume_restores_consumption_after_failed_driver_drain() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let config = input(dir.path());
    fs::write(
        dir.path().join(".trove-volume-id"),
        config.volume.id.to_string(),
    )
    .unwrap();
    let layout = Arc::new(Layout::open(config.data_root.clone(), true, &config.volume).unwrap());
    let files = FileStore::open(layout.root.join("cas")).unwrap();
    let services = sqlite_services(dir.path()).await;
    let manager = services.current_management();
    let store = services.platform.as_ref().unwrap();
    layout
        .finish_initialize(store.identity().await.unwrap())
        .unwrap();
    let controller = tests::test_controller(
        config,
        layout,
        store.clone(),
        services.owner.as_ref().unwrap().clone(),
        files,
        services.ingest.as_ref().unwrap().clone(),
        manager.clone(),
    );
    let workspace = &controller.config.workspace_id;
    let epoch = store
        .promote_writer_epoch_from(None, None, &controller.instance_id)
        .await
        .unwrap();
    activate(&services, epoch, workspace).await;
    {
        let mut state = controller.role_state.lock().unwrap();
        state.role = HostRole::Active;
        state.writer_epoch = epoch as u64;
        state.reader_gate = ReaderGate::Active {
            epoch: epoch as u64,
        };
    }
    controller
        .health_state
        .is_active
        .store(true, Ordering::Release);
    let mut media = RollingMedia {
        probe: dir.path().join("unused"),
        admission: Arc::new(|| Ok(())),
        dispatch: services.logging.as_ref().unwrap().dispatch(),
        consumer: watch::channel(None).0,
        driver: None,
    };
    let rpc = Rpc::new(manager.clone(), Arc::new(|_| Ok(())))
        .with_workspace_scope(workspace)
        .with_rolling_media_imports(Arc::new(|_| Ok(())), media.consumer.subscribe());
    // On this current-thread runtime the driver first polls after the fence
    // changes. Fail its initial storage transaction, then restore the writer.
    media
        .start(
            manager.clone(),
            &controller.config,
            &controller.process_stop,
            epoch as u64,
            &controller.instance_id,
            &controller.layout,
        )
        .unwrap();
    let old = media.consumer.borrow().clone().unwrap();
    let fence = store.writer_fence();
    store.set_writer_fence(WriterFence::ReadOnly);
    timeout(Duration::from_secs(20), old.cancelled())
        .await
        .unwrap();
    store.set_writer_fence(fence);
    assert!(matches!(
        media.driver.as_ref().unwrap().first_failure(),
        Some(trove_management::Error::Fenced)
    ));
    controller.activation.lock().await.media = Some(media);
    assert_eq!(
        list(&rpc, workspace).await,
        Err(ErrorCode::PermissionDenied)
    );
    let error = controller.handoff_prepare(10_000).await.err().unwrap();
    assert_eq!(error.code, trove_management::Error::Fenced.code());
    list(&rpc, workspace).await.unwrap();
    let status = controller.resume().await.unwrap();
    assert_eq!(status.role, "active");
    assert_eq!(status.writer_epoch, epoch as u64);
    assert!(old.is_cancelled());
    list(&rpc, workspace).await.unwrap();
    // A separate interrupted handoff may leave the active slot drained.
    controller.drain_media().await.unwrap();
    assert_eq!(
        list(&rpc, workspace).await,
        Err(ErrorCode::PermissionDenied)
    );
    assert_eq!(controller.resume().await.unwrap().role, "active");
    list(&rpc, workspace).await.unwrap();
    // If the durable writer has changed, even a matching local fence must
    // not authorize a fresh consumer or return a successful active resume.
    controller.drain_media().await.unwrap();
    let local = store.writer_fence();
    store
        .promote_writer_epoch_from(Some(epoch), Some(&controller.instance_id), "green")
        .await
        .unwrap();
    store.set_writer_fence(local);
    assert!(controller.resume().await.is_err());
    assert_eq!(controller.host_status().await.unwrap().role, "demoted");
    assert!(!controller.health_state.is_active.load(Ordering::Acquire));
    assert!(!controller.layout.holds_exclusive());
    assert_eq!(
        list(&rpc, workspace).await,
        Err(ErrorCode::PermissionDenied)
    );
    controller.close_media().await.unwrap();
    drop(rpc);
    drop(controller);
    services.close().await.unwrap();
}
