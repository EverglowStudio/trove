//! Real SQLite, authenticated HTTP and owned child contracts. None of these
//! declares a volume mounted or substitutes a fake successful mount syscall.
use super::*;
use std::{path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod callback_loss;
mod offline;
mod shared_lan;

#[tokio::test]
async fn shared_mount_keeps_uds_after_native_detach_and_observes_reopen_failure() {
    use trove_management::{api, rpc};

    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    // A missing directory rejects the subsequent reopen before any OS command.
    let config = config(&host, temp.path().join("missing")).await;
    let mounted = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let listener = transport::Listener::start(mounted.clone(), &config.mount_id)
        .await
        .unwrap();
    let client = weft_mount_bridge::MountClient::authenticated_loopback(
        &format!("http://{}", listener.resource.address),
        &listener.resource.token,
    )
    .unwrap();
    let info = client
        .bootstrap(weft_mount_bridge::BootstrapRequest {
            mount_id: config.mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(
                std::process::id(),
                uuid::Uuid::now_v7().to_string(),
            )
            .unwrap(),
        })
        .await
        .unwrap();

    // Probe only. Exercise the real native RPC and owned close without
    // constructing Mounted or installing a volume.
    let mut lifetime = Lifetime::spawn(move |signals| async move {
        let exit = native_detach(&mounted, &signals.stop).await;
        assert!(signals.stop.is_cancelled());
        mounted.close().await?;
        listener.close().await?;
        Ok(exit)
    });
    lifetime.mount_id = Some(config.mount_id.clone());
    host.admission.lock().unwrap().mount = Some(lifetime);
    let endpoints = host.listen().unwrap();
    let management = rpc::connect(&endpoints.management).await.unwrap();
    let mut serving = Box::pin(host.wait_shared_stopped());
    assert!(futures::poll!(&mut serving).is_pending());
    assert!(host.start_mount(config.clone(), false).is_err());
    let status = || async {
        management
            .get_log_status(api::Empty::default())
            .await
            .unwrap()
            .into_owned()
            .state
    };
    assert_eq!(status().await, "running");
    client.detach(info.session).await.unwrap();
    client.close_transport().await;
    host.wait_mount_stopped().await.unwrap();
    host.wait_stopped().await.unwrap();
    assert!(futures::poll!(&mut serving).is_pending());
    assert_eq!(status().await, "running");
    tokio::net::UnixStream::connect(&endpoints.platform)
        .await
        .unwrap();
    drop(management);

    assert!(host.start_mount(config.clone(), true).is_err());
    let mut other = config.clone();
    other.mount_id = uuid::Uuid::now_v7().to_string();
    assert!(host.start_mount(other, false).is_err());
    assert!(matches!(host.open_mount(config).await, Err(Error::Io(_))));
    assert!(matches!(serving.await, Err(Error::Io(_))));
    assert!(matches!(host.close().await, Err(Error::Io(_))));
}

#[tokio::test]
async fn shared_mount_explicit_shutdown_joins_native_drain() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    let (release, drain) = oneshot::channel();
    let lifetime = Lifetime::spawn(|signals| async move {
        signals.stop.cancelled().await;
        drain.await.unwrap();
        Ok(Exit::Stopped)
    });
    host.admission.lock().unwrap().mount = Some(lifetime.clone());
    host.listen().unwrap();
    let mut serving = Box::pin(host.wait_shared_stopped());
    assert!(futures::poll!(&mut serving).is_pending());
    let mut close = Box::pin(host.close());
    assert!(futures::poll!(&mut close).is_pending());
    lifetime.stop.cancelled().await;
    assert!(lifetime.done.completed().is_none());
    release.send(()).unwrap();
    close.await.unwrap();
    assert_eq!(lifetime.done.await.unwrap(), Exit::Stopped);
    host.wait_serving_mount(true).await.unwrap();
}

#[tokio::test]
async fn startup_view_window_survives_the_first_subscription_and_drops_without_receivers() {
    let temp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    assert_eq!(host.startup_views.receiver_count(), 0);
    let window = host.begin_view_publication_window();
    let worker = host.startup_views.subscribe();
    assert!(*worker.borrow());
    drop(worker);
    drop(window);
    assert!(!*host.startup_views.subscribe().borrow());
    host.close().await.unwrap();
}

pub(super) fn library(root: &Path) -> crate::Config {
    crate::Config {
        files: weft_file_host::Config {
            data_root: root.into(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 8 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub(super) async fn config(host: &TroveHost, path: PathBuf) -> Config {
    use weft_storage::items::{ItemContentKind, ItemMutation, ItemSpaceKey};
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "mount-contract".into(),
    };
    let root = host
        .files()
        .platform()
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    mount_config(path, space.workspace_id, root.created_items["root"].clone())
}

fn mount_config(path: PathBuf, workspace_id: String, root_item_id: String) -> Config {
    Config {
        workspace_id,
        root_item_id,
        mount_id: uuid::Uuid::now_v7().to_string(),
        path,
        volume_name: "Trove contract".into(),
        uid: nix::unistd::geteuid().as_raw(),
        gid: nix::unistd::getegid().as_raw(),
        max_realized_entries: 10_000,
        cache: CacheLimits::default(),
        writeback: WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        remote: None,
    }
}

async fn post(resource: &transport::Resource, method: &str, token: Option<&str>) -> String {
    let mut stream = tokio::net::TcpStream::connect(resource.address)
        .await
        .unwrap();
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST /weft.mount.v1.MountService/{method} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nConnect-Protocol-Version: 1\r\nConnection: close\r\n{authorization}Content-Length: 2\r\n\r\n{{}}",
        resource.address,
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8(response).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_real_loopback_rpc_requires_this_listener_credential_including_complete() {
    let temp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    let config = config(&host, temp.path().join("unused-mount-path")).await;
    assert_eq!(config.options().catalog.space.app_id, "trove");
    let mounted = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let listener = transport::Listener::start(mounted.clone(), &config.mount_id)
        .await
        .unwrap();
    assert!(listener.resource.address.ip().is_loopback());
    for method in [
        "GetRoot",
        "Bootstrap",
        "NativeReady",
        "Attach",
        "Detach",
        "Disconnect",
        "Synchronize",
        "Statistics",
        "Lookup",
        "Get",
        "Page",
        "Readlink",
        "SetAttributes",
        "GetXattr",
        "ListXattrs",
        "SetXattr",
        "Open",
        "Read",
        "Write",
        "Truncate",
        "Flush",
        "Close",
        "Reclaim",
        "Create",
        "Rename",
        "Remove",
        "CaptureCallback",
        "CallbackTicket",
        "BeginCallback",
        "CompleteCallback",
    ] {
        for token in [None, Some("incorrect-private-credential")] {
            let response = post(&listener.resource, method, token).await;
            assert!(
                response.starts_with("HTTP/1.1 401"),
                "authentication bypass on {method}"
            );
            assert!(!response.contains(&listener.resource.token));
            assert!(!response.contains(&listener.resource.url));
        }
    }
    let client = weft_mount_bridge::MountClient::authenticated_loopback(
        &format!("http://{}", listener.resource.address),
        &listener.resource.token,
    )
    .unwrap();
    // GetRoot issues a native retain only after Bootstrap. With no session,
    // ordinary admission reaches Stale; premature global close would be Closed.
    let before = client.get_root(config.mount_id.clone()).await.unwrap_err();
    assert!(matches!(
        before,
        weft_mount_bridge::MountError::Failure {
            code: weft_mount_bridge::FailureCode::Stale,
            ..
        }
    ));
    // Preparation survives observer drop and leaves ordinary authenticated RPC
    // admission open. This unbootstrapped contract never claims an OS mount.
    let mut preparing = Box::pin(mounted.prepare_unmount());
    let _ = futures::poll!(&mut preparing);
    drop(preparing);
    mounted.prepare_unmount().await.unwrap();
    mounted.prepare_unmount().await.unwrap();
    let after = client.get_root(config.mount_id.clone()).await.unwrap_err();
    assert!(matches!(
        after,
        weft_mount_bridge::MountError::Failure {
            code: weft_mount_bridge::FailureCode::Stale,
            ..
        }
    ));
    // Authentication succeeds, but the real unbootstrapped host rejects the
    // invalid session inside its typed response; this is not a mounted result.
    let authenticated = post(
        &listener.resource,
        "CompleteCallback",
        Some(&listener.resource.token),
    )
    .await;
    assert!(authenticated.starts_with("HTTP/1.1 200"));
    assert!(authenticated.contains("error"));
    let second = transport::Listener::start(mounted.clone(), &config.mount_id)
        .await
        .unwrap();
    assert!(listener.resource.token != second.resource.token);
    assert!(
        post(
            &second.resource,
            "CompleteCallback",
            Some(&listener.resource.token)
        )
        .await
        .starts_with("HTTP/1.1 401")
    );
    mounted.close().await.unwrap();
    let closed = client.get_root(config.mount_id.clone()).await.unwrap_err();
    assert!(matches!(
        closed,
        weft_mount_bridge::MountError::Failure {
            code: weft_mount_bridge::FailureCode::Closed,
            ..
        }
    ));
    client.close_transport().await;
    listener.close().await.unwrap();
    second.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn standalone_route_exit_cancels_unmounts_and_drains_the_mount() {
    let temp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
    let path = base.join("mount");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&base.join("library")))
        .await
        .unwrap();
    let config = config(&host, path.clone()).await;
    assert!(host.admission.lock().unwrap().transport.is_none());

    let (started, mounting) = oneshot::channel();
    let (exit, exited) = oneshot::channel();
    let (cancelled, cancellation) = oneshot::channel();
    let (release, drain) = oneshot::channel();
    let (unmounted, unmount) = oneshot::channel();
    let files = host.files();
    let management = host.management();
    let lifetime = Lifetime::spawn(move |signals| async move {
        // Hold the OS mount command in flight. The ordinary worker owns the
        // real catalog, MountHost and authenticated listener.
        let commands = MountCommands {
            mount: async move |_: &Path,
                               resource: &transport::Resource,
                               stop: CancellationToken| {
                started.send(resource.address).unwrap();
                stop.cancelled().await;
                cancelled.send(()).unwrap();
                drain.await.unwrap();
                Err(Error::MountCancelled)
            },
            unmount: async move |path: &Path, resource: &transport::Resource| {
                let result = filesystem::unmount_owned(path, resource).await;
                if result.is_ok() {
                    unmounted.send(resource.address).unwrap();
                }
                filesystem::UnmountOutcome {
                    result,
                    still_busy_owned: false,
                }
            },
            retry_unmount: async move |_: &Path, _: &transport::Resource, _: CancellationToken| {
                panic!("unexpected busy retry on unmounted route-exit contract");
            },
        };
        let route_failure = async move {
            exited.await.unwrap();
            let status = tokio::process::Command::new("/usr/bin/false")
                .status()
                .await
                .unwrap();
            assert!(!status.success());
            weft_core::ConnectError::unavailable(weft_route::RouteError::Engine.to_string()).into()
        };
        run(
            &files,
            management,
            Arc::new(crate::search_warmup::DerivedActivity::default()),
            Arc::new(std::sync::Mutex::new(None)),
            Default::default(),
            tokio::sync::watch::channel(false).1,
            config,
            true,
            signals,
            commands,
            route_failure,
        )
        .await
    });
    host.admission.lock().unwrap().mount = Some(lifetime.clone());

    tokio::time::timeout(Duration::from_secs(15), async {
        let address = mounting.await.unwrap();
        exit.send(()).unwrap();
        cancellation.await.unwrap();
        assert!(lifetime.done.completed().is_none());
        release.send(()).unwrap();
        let error = host.wait_mount_stopped().await.unwrap_err();
        assert!(matches!(error, Error::Core(ref cause)
            if cause.code == weft_core::ErrorCode::Unavailable
                && cause.message.as_deref() == Some("route engine failed")));
        assert_eq!(unmount.await.unwrap(), address);
        lifetime.done.await.unwrap_err();
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
        filesystem::require_unmounted(&path).await.unwrap();
        host.close().await.unwrap_err();
    })
    .await
    .expect("route failure must drain a standalone mount");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn busy_shutdown_unmount_retries_concurrently_during_close_drain_and_preserves_error() {
    use std::sync::Mutex;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;

    #[derive(Clone, Debug)]
    struct CapturedEvent {
        target: String,
        level: tracing::Level,
        fields: Vec<(String, String)>,
    }

    #[derive(Default)]
    struct FieldVisitor {
        fields: Vec<(String, String)>,
    }

    impl tracing::field::Visit for FieldVisitor {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.fields
                .push((field.name().to_owned(), value.to_owned()));
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.fields
                .push((field.name().to_owned(), format!("{value:?}")));
        }
    }

    struct CaptureLayer {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut visitor = FieldVisitor::default();
            event.record(&mut visitor);
            let metadata = event.metadata();
            if metadata.target() == "trove::mount" {
                self.events.lock().unwrap().push(CapturedEvent {
                    target: metadata.target().to_owned(),
                    level: *metadata.level(),
                    fields: visitor.fields,
                });
            }
        }
    }

    fn contains_error(error: &Error, predicate: &impl Fn(&Error) -> bool) -> bool {
        if predicate(error) {
            return true;
        }
        match error {
            Error::Cleanup { cause, cleanup } => {
                contains_error(cause, predicate) || contains_error(cleanup, predicate)
            }
            _ => false,
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
    let path = base.join("busy-mount-secret-path");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&base.join("library")))
        .await
        .unwrap();
    let config = config(&host, path.clone()).await;
    let mount_id = config.mount_id.clone();

    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::Registry::default().with(CaptureLayer {
        events: Arc::clone(&events),
    });

    let (bootstrapped_tx, bootstrapped_rx) = oneshot::channel();
    let (retry_started_tx, retry_started_rx) = oneshot::channel();
    let (retry_cancelled_tx, mut retry_cancelled_rx) = oneshot::channel();
    let (allow_retry_exit_tx, allow_retry_exit_rx) = oneshot::channel();
    let files = host.files();
    let management = host.management();
    let lifetime = Lifetime::spawn(move |signals| {
        async move {
            let commands = MountCommands {
                mount: async move |_: &Path,
                                   resource: &transport::Resource,
                                   _: CancellationToken| {
                    // Bootstrap a real probe-only native session so MountHost::close
                    // genuinely stays pending until Detach arrives over mount HTTP.
                    let client = weft_mount_bridge::MountClient::authenticated_loopback(
                        &format!("http://{}", resource.address),
                        &resource.token,
                    )
                    .unwrap();
                    let process = weft_file_host::mount::extension_process_identity(
                        std::process::id(),
                        uuid::Uuid::now_v7().to_string(),
                    )
                    .unwrap();
                    let info = client
                        .bootstrap(weft_mount_bridge::BootstrapRequest { mount_id, process })
                        .await
                        .unwrap();
                    bootstrapped_tx
                        .send((
                            client,
                            info.session,
                            resource.address,
                            resource.token.clone(),
                            resource.url.clone(),
                        ))
                        .ok()
                        .unwrap();
                    Err(Error::MountCancelled)
                },
                unmount: async move |_: &Path, _: &transport::Resource| {
                    filesystem::UnmountOutcome {
                        result: Error::combine(
                            Err(Error::MountCommand {
                                operation: "unmount",
                                code: Some(1),
                            }),
                            Err(Error::Invalid("owned OS mount remains after unmount")),
                        ),
                        still_busy_owned: true,
                    }
                },
                retry_unmount:
                    async move |_: &Path, _: &transport::Resource, retry_stop: CancellationToken| {
                        retry_started_tx.send(()).unwrap();
                        retry_stop.cancelled().await;
                        retry_cancelled_tx.send(()).unwrap();
                        allow_retry_exit_rx.await.unwrap();
                    },
            };
            run(
                &files,
                management,
                Arc::new(crate::search_warmup::DerivedActivity::default()),
                Arc::new(std::sync::Mutex::new(None)),
                Default::default(),
                tokio::sync::watch::channel(false).1,
                config,
                true,
                signals,
                commands,
                std::future::pending(),
            )
            .await
        }
        .with_subscriber(subscriber)
    });
    host.admission.lock().unwrap().mount = Some(lifetime.clone());

    tokio::time::timeout(Duration::from_secs(15), async {
        let (client, session, address, token, url) = bootstrapped_rx.await.unwrap();
        retry_started_rx.await.unwrap();
        assert!(lifetime.done.completed().is_none());
        assert!(retry_cancelled_rx.try_recv().is_err());

        // Deliver real Detach over the still-live loopback HTTP listener while
        // retry_unmount runs concurrently with mounted.close().
        client.detach(session).await.unwrap();
        retry_cancelled_rx.await.unwrap();
        tokio::task::yield_now().await;
        assert!(
            lifetime.done.completed().is_none(),
            "mount::run must join retry_unmount before completing"
        );

        allow_retry_exit_tx.send(()).unwrap();
        let error = lifetime.done.await.unwrap_err();
        assert!(
            contains_error(&error, &|e| matches!(
                e,
                Error::MountCommand {
                    operation: "unmount",
                    code: Some(1)
                }
            )),
            "missing MountCommand in error chain: {error:?}"
        );
        assert!(
            contains_error(&error, &|e| matches!(
                e,
                Error::Invalid("owned OS mount remains after unmount")
            )),
            "missing remaining-mount error in chain: {error:?}"
        );

        client.close_transport().await;
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
        host.close().await.unwrap_err();

        let captured = events.lock().unwrap().clone();
        let mut warnings = captured.iter().filter(|event| event.level == tracing::Level::WARN);
        let warn = warnings.next().expect("ordinary unmount busy warning");
        assert!(warnings.next().is_none());
        let stage = |name: &str, outcome: &str| {
            captured.iter().position(|event| {
                let has = |key: &str, value: &str| event.fields.iter().any(|(k, v)| k == key && v == value);
                has("operation", "shutdown") && has("stage", name) && has("outcome", outcome)
                    && has("first_error", "cancelled") && has("first_stage", "startup")
                    && event.fields.iter().any(|(k, _)| k == "elapsed_ms")
            }).expect("shutdown stage must retain the initiating failure")
        };
        let publisher = stage("publisher_drain", "ok");
        let unmount = stage("ordinary_unmount", "failed");
        let closing = stage("native_close", "waiting");
        let drained = stage("native_close", "ok");
        let listener = stage("listener", "ok");
        assert!(publisher < unmount && unmount < closing && closing < drained);
        assert!(drained < listener && listener < stage("complete", "failed"));
        assert!(captured[unmount].fields.iter().any(|(k, v)| k == "error" && v == "mount_command"));
        assert!(captured[unmount].fields.iter().any(|(k, v)| k == "cleanup_error" && v == "invalid"));
        assert_eq!(warn.target, "trove::mount");
        assert_eq!(warn.level, tracing::Level::WARN);
        assert!(warn
            .fields
            .iter()
            .any(|(k, v)| k == "operation" && v == "unmount"));
        assert!(warn.fields.iter().any(|(k, v)| {
            k == "message"
                && v == "ordinary unmount remained busy; continuing non-destructive retries during close drain"
        }));
        assert_eq!(warn.fields.len(), 2, "unexpected warning fields: {warn:?}");

        let rendered = format!("{error:?} {error} {captured:?}");
        for forbidden in [
            path.to_str().unwrap(),
            &url,
            &token,
            &address.to_string(),
        ] {
            assert!(
                !rendered.contains(forbidden),
                "leaked private identity {forbidden:?} in {rendered}"
            );
        }
    })
    .await
    .expect("busy close drain must cancel and join concurrent unmount retry");
}

#[tokio::test]
async fn standalone_wait_observes_the_owner_route_worker_before_mount_drain() {
    use weft_storage::sea_orm::ConnectionTrait;

    let temp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    let mount = Lifetime::spawn(|signals| async move {
        signals.stop.cancelled().await;
        drop(signals);
        Ok(Exit::Stopped)
    });
    host.admission.lock().unwrap().mount = Some(mount.clone());
    // A failed durable attempt ends the real, attached route supervisor while
    // this standalone mount's completion is still pending.
    let files = host.files();
    files.platform().connection()
        .execute_unprepared("CREATE TRIGGER reject_route BEFORE INSERT ON weft_route_attempt BEGIN SELECT RAISE(ABORT, 'fixture'); END")
        .await.unwrap();
    let routes = weft_route::routes(&files.owner()).unwrap();
    let request = weft_route::AcquireRoute {
        plugin_id: "provider".into(),
        request_id: "request".into(),
        attempt: 1,
        selection: weft_route::RouteSelection::Direct,
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        assert!(
            routes
                .acquire(request, CancellationToken::new())
                .await
                .is_err()
        );
        let error = host.wait_mount_stopped().await.unwrap_err();
        assert!(matches!(error, Error::Core(ref cause)
            if cause.code == weft_core::ErrorCode::Unavailable
                && cause.message.as_deref() == Some("route persistence failed")));
        assert!(mount.done.completed().is_none());
        host.close().await.unwrap_err();
    })
    .await
    .expect("standalone wait must observe the route worker");
}

#[tokio::test]
async fn dropped_startup_and_close_observers_still_close_owner_without_creating_a_mount_domain() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("library");
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    let config = config(&host, temp.path().join("uncreated-directory")).await;
    drop(host.start_mount(config.clone(), true).unwrap());
    // No await before close: the owned worker sees cancellation before it can
    // initialize a domain or launch /sbin/mount. Dropping this observer is safe.
    drop(host.start_close());
    assert!(matches!(host.close().await, Err(Error::MountCancelled)));
    assert!(matches!(host.close().await, Err(Error::MountCancelled)));
    assert!(!config.path.exists());
    let reopened = TroveHost::open(library(&root)).await.unwrap();
    assert!(
        weft_mount_catalog::CatalogStore::open(&reopened.files().platform())
            .await
            .is_err()
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn existing_mount_reopen_never_initializes_an_absent_domain() {
    let temp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
    let root = base.join("library");
    let path = base.join("mount");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    let options = config(&host, path).await;
    assert!(host.open_mount(options).await.is_err());
    assert!(
        weft_mount_catalog::CatalogStore::open(&host.files().platform())
            .await
            .is_err()
    );
    assert!(host.close().await.is_err());
    let reopened = TroveHost::open(library(&root)).await.unwrap();
    assert!(
        weft_mount_catalog::CatalogStore::open(&reopened.files().platform())
            .await
            .is_err()
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn existing_schema_does_not_allow_reopen_to_create_a_different_mount_id() {
    let temp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
    let root = base.join("library");
    let path = base.join("mount");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    let mut options = config(&host, path).await;
    let original = options.mount_id.clone();
    host.files()
        .initialize_mount(options.options())
        .await
        .unwrap();
    host.close().await.unwrap();
    let host = TroveHost::open(library(&root)).await.unwrap();
    options.mount_id = uuid::Uuid::now_v7().to_string();
    assert!(host.open_mount(options.clone()).await.is_err());
    let catalog = weft_mount_catalog::CatalogStore::open(&host.files().platform())
        .await
        .unwrap();
    assert!(
        catalog
            .get(&original, weft_mount_catalog::OccurrenceId::ROOT)
            .await
            .is_ok()
    );
    assert!(
        catalog
            .get(&options.mount_id, weft_mount_catalog::OccurrenceId::ROOT)
            .await
            .is_err()
    );
    assert!(host.close().await.is_err());
}

#[tokio::test]
async fn invalid_real_directory_failure_is_retained_and_does_not_lock_the_library() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("library");
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    let options = config(&host, temp.path().join("missing-directory")).await;
    let opening = host.start_mount(options, true).unwrap();
    assert!(matches!(opening.await, Err(Error::Io(_))));
    assert!(matches!(host.close().await, Err(Error::Io(_))));
    assert!(matches!(host.close().await, Err(Error::Io(_))));
    let reopened = TroveHost::open(library(&root)).await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_owned_child_is_reaped_even_when_its_first_observer_is_dropped() {
    let temp = tempfile::tempdir().unwrap();
    let started = temp.path().join("started");
    let mut child = tokio::process::Command::new("/bin/sh");
    child
        .args([
            "-c",
            "printf started > \"$1\"; exec /bin/sleep 60",
            "trove-child-contract",
        ])
        .arg(&started);
    let stop = CancellationToken::new();
    let done = command::run(child, Some(stop.clone()));
    let observer = done.clone();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop(observer);
    stop.cancel();
    let output = tokio::time::timeout(Duration::from_secs(10), done.clone())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        output.success("contract-child"),
        Err(Error::MountCancelled)
    ));
    assert!(!output.status.success());
    assert!(matches!(
        done.await.unwrap().success("contract-child"),
        Err(Error::MountCancelled)
    ));
}

#[tokio::test]
async fn ordinary_unmount_retries_only_the_darwin_busy_diagnostic() {
    for (message, busy) in [
        ("umount(private): Resource busy", true),
        (
            "umount(private): Resource busy -- try 'diskutil unmount'",
            true,
        ),
        ("umount(private): Operation not permitted", false),
        ("umount(Resource busy): Invalid argument", false),
    ] {
        let mut child = tokio::process::Command::new("/bin/sh");
        child.args(["-c", "echo \"$1\" >&2; exit 1", "fixture", message]);
        let output = command::run(child, None).await.unwrap();
        assert_eq!(output.resource_busy(), busy);
        assert!(output.success("unmount").is_err());
    }
}

#[tokio::test]
async fn real_child_failure_and_private_output_survive_observer_drop() {
    let mut child = tokio::process::Command::new("/bin/sh");
    child.args([
        "-c",
        "printf private-resource-on-stdout; printf private-resource-on-stderr >&2; exit 23",
    ]);
    let done = command::run(child, None);
    drop(done.clone());
    let output = done.clone().await.unwrap();
    assert_eq!(output.stdout, b"private-resource-on-stdout");
    let error = output.success("contract-child").unwrap_err();
    assert!(matches!(
        error,
        Error::MountCommand {
            operation: "contract-child",
            code: Some(23)
        }
    ));
    assert!(!format!("{error:?}: {error}").contains("private-resource"));
    assert_eq!(done.await.unwrap().status.code(), Some(23));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: production signed and enabled WeftFSKit plus explicit OS mount authorization"]
async fn actual_failed_mount_metadata_still_allows_exact_owned_unmount() {
    let temp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
    let path = base.join("mounted files");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&base.join("library")))
        .await
        .unwrap();
    let config = config(&host, path.clone()).await;
    let directory = filesystem::Directory::prepare(path.clone(), host.files().root().into())
        .await
        .unwrap();
    let mounted = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let listener = transport::Listener::start(mounted.clone(), &config.mount_id)
        .await
        .unwrap();
    let client = weft_mount_bridge::MountClient::authenticated_loopback(
        &format!("http://{}", listener.resource.address),
        &listener.resource.token,
    )
    .unwrap();
    let opened = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted
            .attach_mounted(path.clone())
            .await
            .map_err(Error::from)
    }
    .await;
    // The real extension supplies Bootstrap/Ready, and strict Attach succeeds
    // before the existing authenticated Disconnect RPC triggers a host failure.
    let failed = if let Ok(info) = &opened {
        Some((
            client.disconnect(info.session.clone()).await,
            client.get_root(config.mount_id.clone()).await,
        ))
    } else {
        None
    };
    let prepared = mounted.prepare_unmount().await;
    let metadata_guard = filesystem::require_owned(&path, &listener.resource).await;
    // Neither a failed preparation nor inaccessible mounted metadata may skip
    // the real ordinary unmount. Keep native Detach/Complete served until close.
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    client.close_transport().await;
    let listener_closed = listener.close().await;
    let host_closed = host.close().await;
    // Finish real cleanup before reporting this contract's assertions.
    opened.unwrap();
    let (disconnected, rejected) = failed.unwrap();
    assert!(matches!(
        disconnected,
        Err(weft_mount_bridge::MountError::Failure {
            code: weft_mount_bridge::FailureCode::Unavailable,
            ..
        })
    ));
    assert!(matches!(
        rejected,
        Err(weft_mount_bridge::MountError::Failure {
            code: weft_mount_bridge::FailureCode::Closed,
            ..
        })
    ));
    assert!(matches!(metadata_guard, Err(Error::Io(_))));
    unmounted.unwrap();
    listener_closed.unwrap();
    let mut cause = closed.as_ref().unwrap_err();
    while let weft_file_host::Error::Cleanup { cause: first, .. } = cause {
        cause = first;
    }
    assert!(
        matches!(cause, weft_file_host::Error::Disconnected),
        "prepare: {prepared:?}; close: {closed:?}"
    );
    assert_eq!(format!("{closed:?}"), format!("{repeated:?}"));
    assert!(host_closed.is_err());
    filesystem::require_unmounted(&path).await.unwrap();
    assert_ne!(
        nix::sys::statfs::statfs(&path)
            .unwrap()
            .filesystem_type_name(),
        "weftfs"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_mount_reads_peer_body_across_detach_reopen_and_drains_on_close() {
    use crate::transport::mount_read::{bind, denied, serve_peer};
    use weft_core::{
        client::Client,
        files::{FileClient, FileRemote, FileStore},
        items::ItemSpaceKey,
        peer::PeerScope,
        service::Owner,
    };
    use weft_file_cache::ReadPeer;
    use weft_mount_bridge::MountService;

    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    let mut config = config(&host, temp.path().join("unused")).await;
    let workspace = config.workspace_id.clone();
    let nas = Owner::open("sqlite::memory:").await.unwrap();
    let remote = FileStore::open(temp.path().join("nas")).unwrap();
    nas.attach_files(remote.clone()).unwrap();
    let path = temp.path().join("sample");
    let bytes = b"only on the paired peer";
    std::fs::write(&path, bytes).unwrap();
    let version = remote.import_file(path).unwrap();
    let hash = &version.hash;
    let item = bind(&nas, &workspace, &version).await;
    nas.item_mark_local_ready(
        ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace.clone(),
        },
        item,
    )
    .await
    .unwrap();
    bind(&host.files().owner(), &workspace, &version).await;
    let scope = PeerScope {
        app_id: "trove".into(),
        workspace_id: workspace.clone(),
    };
    let stop = weft_core::CancellationToken::new();
    let (connect, server) = serve_peer(nas.clone(), remote, scope.clone(), stop.clone()).await;
    let peer = || ReadPeer::scoped(connect(), scope.clone(), nas.identity().into()).unwrap();

    // Real Bootstrap/Detach on the file host, without any OS volume or syscall.
    let bootstrap = async |mount: Arc<MountHost>, config: &Config| {
        let info = mount
            .bootstrap(weft_mount_bridge::BootstrapRequest {
                mount_id: config.mount_id.clone(),
                process: weft_file_host::mount::extension_process_identity(
                    std::process::id(),
                    uuid::Uuid::now_v7().to_string(),
                )
                .unwrap(),
            })
            .await
            .unwrap();
        config.publish_file_source(&host.file_source, &mount);
        let mut lifetime = Lifetime::spawn(move |signals| async move {
            let exit = native_detach(&mount, &signals.stop).await;
            mount.close().await?;
            Ok(exit)
        });
        lifetime.mount_id = Some(config.mount_id.clone());
        if let Some(previous) = host.admission.lock().unwrap().mount.replace(lifetime) {
            previous.replaced.cancel();
        }
        info.session
    };
    let first = peer();
    config.remote = Some(RemoteVolume::read_only(first.clone()));
    let mount = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let session = bootstrap(mount.clone(), &config).await;
    let cache = mount.read_cache();
    let endpoints = host.listen().unwrap();
    let (lease, grant) = crate::LocalFileGrantLease::acquire(&endpoints.management, &workspace)
        .await
        .unwrap();
    let gui = Client::unix_with_headers(
        endpoints.platform.to_str().unwrap(),
        crate::file_grant_headers(&workspace, &grant).unwrap(),
    )
    .unwrap();
    let (transport, settings) = gui.connection().unwrap();
    let files = FileClient::new(transport, settings);
    assert_eq!(files.chunk(hash, 0).await.unwrap(), bytes);
    let pin = cache.pin(&version).unwrap();
    mount.detach(session).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), host.wait_mount_stopped())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(files.chunk(hash, 0).await.unwrap(), bytes);

    let second = peer();
    config.remote = Some(RemoteVolume::read_only(second.clone()));
    let reopened = host.files().open_mount(config.options()).await.unwrap();
    let session = bootstrap(reopened.clone(), &config).await;
    first.close().await;
    assert!(Arc::ptr_eq(&cache, &reopened.read_cache()));
    assert_eq!(files.chunk(hash, 0).await.unwrap(), bytes);
    assert!(host.files().files().store().open_reader(hash).is_err());
    lease.close().await.unwrap();
    denied(files.chunk(hash, 0).await.unwrap_err());
    gui.close().await;
    reopened.detach(session).await.unwrap();
    host.wait_mount_stopped().await.unwrap();

    let done = host.start_close();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !cache.snapshot().closing {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(done.completed().is_none());
    drop(pin);
    tokio::time::timeout(Duration::from_secs(30), done)
        .await
        .unwrap()
        .unwrap();
    assert!(host.file_source.lock().unwrap().is_none());
    let snapshot = cache.snapshot();
    assert_eq!(
        (
            snapshot.pins,
            snapshot.requests,
            snapshot.in_flight,
            snapshot.resident_bytes
        ),
        (0, 0, 0, 0)
    );
    second.close().await;
    stop.cancel();
    server.await.unwrap().unwrap();
    nas.close().await.unwrap();
}
