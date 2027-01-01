use super::*;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::time::timeout;

#[derive(Default)]
struct Gates {
    watched: tokio::sync::Notify,
    window: WatchGate,
    stop: weft_core::CancellationToken,
}

// Hold only the live-anchor RPC. File authorization uses the same multiplexed
// connection and the real daemon, including its workspace grant checks.
async fn proxy(listener: tokio::net::UnixListener, platform: PathBuf, gates: Arc<Gates>) {
    let (client, _) = listener.accept().await.unwrap();
    let upstream = tokio::net::UnixStream::connect(platform).await.unwrap();
    let (sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(upstream))
            .await
            .unwrap();
    let stop = gates.stop.clone();
    let service = hyper::service::service_fn(move |request: http::Request<Incoming>| {
        let mut sender = sender.clone();
        let gates = gates.clone();
        async move {
            let watch = request.uri().path() == "/weft.items.v1.ItemService/Watch";
            if request.uri().path() == "/weft.items.v1.ItemService/ChildrenWindow" {
                gates.window.ready.notify_one();
                gates.window.release.cancelled().await;
            }
            let response = sender.send_request(request).await?;
            Ok::<_, hyper::Error>(response.map(move |body| {
                body.map_frame(move |frame| {
                    if watch && frame.is_data() {
                        gates.watched.notify_one();
                    }
                    frame
                })
            }))
        }
    });
    let server = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
    tokio::select! {
        _ = stop.cancelled() => {},
        result = connection => result.unwrap(),
        result = server.serve_connection(TokioIo::new(client), service) => result.unwrap(),
    }
}

async fn seed(
    host: &TroveHost,
    local: &Library,
    root: &Path,
    name: &str,
    side: u32,
) -> LibraryMediaOpenTarget {
    let (item_id, file) = seed_file_item(
        host,
        local,
        root,
        name,
        name,
        &generate_real_png(side, side),
        "image/png",
    )
    .await;
    LibraryMediaOpenTarget {
        item_id,
        entry_id: String::new(),
        display_name: name.into(),
        expected_hash: file.hash,
        expected_size: file.size,
        media_type: file.media_type,
    }
}

#[tokio::test]
async fn fixed_targets_progress_during_reconcile() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let root = dir.path();
    let host = TroveHost::initialize(host_config(root.join("daemon")))
        .await
        .unwrap();
    let local = Library::local(host.files().owner(), WS_P0);
    local.catalog().initialize().await.unwrap();
    local.view_store().initialize().await.unwrap();
    let first = seed(&host, &local, root, "first.png", 24).await;
    let endpoints = host.listen().unwrap();
    let grant = host.grant_file_workspace(WS_P0).unwrap();
    let socket = root.join("gate.sock");
    let gates = Arc::new(Gates::default());
    let task = tokio::spawn(proxy(
        tokio::net::UnixListener::bind(&socket).unwrap(),
        endpoints.platform.clone(),
        gates.clone(),
    ));
    let library = TroveLibrary::connect_daemon(
        socket.to_str().unwrap().into(),
        Some(endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        Some(grant.clone()),
        root.join("cache").to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    timeout(DEADLINE, gates.watched.notified()).await.unwrap();
    assert!(
        library
            .snapshot()
            .entries
            .iter()
            .any(|e| e.item_id == first.item_id)
    );
    let second = seed(&host, &local, root, "second.png", 32).await;
    drop(local);
    timeout(DEADLINE, gates.window.ready.notified())
        .await
        .expect("watch change must reach reconcile's ChildrenWindow");

    let opens = async {
        tokio::join!(
            library.open_media_target(first.clone()),
            library.open_media_target(second.clone())
        )
    };
    tokio::pin!(opens);
    // Keep the original observers alive. On the serial worker both requests
    // succeed only once the outstanding directory RPC is allowed to return.
    let early = timeout(Duration::from_secs(3), &mut opens).await;
    let blocked = early.is_err();
    if blocked {
        gates.window.release.cancel();
    }
    let (a, b) = match early {
        Ok(pair) => pair,
        Err(_) => timeout(DEADLINE, opens).await.unwrap(),
    };
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.info().file.hash, first.expected_hash);
    assert_eq!(b.info().file.hash, second.expected_hash);
    if !blocked {
        timeout(DEADLINE, async {
            assert_eq!(
                read_media_slice(&b, 0, 8).await.unwrap().as_slice(),
                b"\x89PNG\r\n\x1a\n"
            );
            // Fill the queue in a single poll on this current-thread runtime.
            let mut stale = first.clone();
            stale.expected_hash = second.expected_hash.clone();
            let mut queued = Vec::new();
            for _ in 0..LIBRARY_COMMAND_CAPACITY {
                let mut open = Box::pin(library.open_media_target(stale.clone()));
                assert!(futures::poll!(&mut open).is_pending());
                queued.push(open);
            }
            assert_eq!(
                library.open_media_target(first.clone()).await.err(),
                Some(LibraryError::Busy)
            );
            for open in queued {
                assert_eq!(open.await.err(), Some(LibraryError::VersionChanged));
            }
            a.close().await.unwrap();
            b.close().await.unwrap();
            assert!(host.revoke_file_grant(&grant));
            assert_eq!(
                library.open_media_target(second.clone()).await.err(),
                Some(LibraryError::PermissionDenied)
            );
        })
        .await
        .expect("queued targets must settle while the window is blocked");
        library.begin_close();
        assert!(
            timeout(Duration::from_millis(200), library.close())
                .await
                .is_err()
        );
        gates.window.release.cancel();
    }
    let report = timeout(DEADLINE, library.close()).await.unwrap();
    assert!(
        report.media_drained && report.cache_closed && report.client_local_drained,
        "{report:?}"
    );
    assert_eq!(library.close().await, report);
    gates.stop.cancel();
    timeout(DEADLINE, task).await.unwrap().unwrap();
    host.close().await.unwrap();
    assert!(
        !blocked,
        "both fixed targets succeeded only after ChildrenWindow was released"
    );
}
