//! Real SQLite, authenticated HTTP and owned child contracts. None of these
//! declares a volume mounted or substitutes a fake successful mount syscall.
use super::*;
use std::{path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod callback_loss;
mod offline;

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
    Config {
        workspace_id: space.workspace_id,
        root_item_id: root.created_items["root"].clone(),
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
    let lifetime = Lifetime::spawn(move |stop, signals| async move {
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
                filesystem::unmount_owned(path, resource).await?;
                unmounted.send(resource.address).unwrap();
                Ok(())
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
            config,
            true,
            stop,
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

#[tokio::test]
async fn standalone_wait_observes_the_owner_route_worker_before_mount_drain() {
    use weft_storage::sea_orm::ConnectionTrait;

    let temp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(library(&temp.path().join("library")))
        .await
        .unwrap();
    let mount = Lifetime::spawn(|stop, signals| async move {
        stop.cancelled().await;
        drop(signals);
        Ok(())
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
