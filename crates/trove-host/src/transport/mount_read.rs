use super::*;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    files::{CHUNK_SIZE, FileClient, FileError, FileRemote, FileStore, Manifest},
    items::{
        ApplyItems, ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey, LocalFileStatus,
    },
    lan::{LanConfig, serve_lan_service},
    peer::{PeerScope, PeerService},
    rpc::configured_service,
};
use weft_file_cache::{FileCache, Priority, ReadPeer};

fn space(workspace: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace.into(),
    }
}

pub(crate) async fn bind(owner: &Owner, workspace: &str, manifest: &Manifest) -> String {
    owner
        .item_apply(ApplyItems {
            space: space(workspace),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "sample".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "sample".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: manifest.hash.clone(),
                    size: manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .unwrap()
        .created_items["sample"]
        .clone()
}

async fn delete(owner: &Owner, id: String) {
    owner
        .item_apply(ApplyItems {
            space: space("library"),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(id),
            }],
        })
        .await
        .unwrap();
}

pub(crate) fn denied(error: FileError) {
    assert!(
        matches!(error, FileError::Remote(ref error) if error.code == ErrorCode::PermissionDenied),
        "{error}"
    );
}

pub(crate) async fn serve_peer(
    nas: Arc<Owner>,
    remote: FileStore,
    scope: PeerScope,
    stop: CancellationToken,
) -> (
    impl Fn() -> Client,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let router = PeerService::new(nas.clone(), scope.clone())
        .unwrap()
        .register(platform_router_for_workspace(
            nas.clone(),
            &scope.workspace_id,
            Arc::new(|_| Ok(())),
        ));
    let token = "test-read-peer-0123456789abcdef-0123456789abcdef";
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let config = LanConfig::from_pem(
        cert.pem().as_bytes(),
        signing_key.serialize_pem().as_bytes(),
        token,
    )
    .unwrap()
    .with_workspace_files(remote, nas.clone(), "trove", &scope.workspace_id);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_lan_service(
        listener,
        configured_service(router),
        stop,
        config,
    ));
    (
        move || Client::peer(&origin, &cert.pem(), token).unwrap(),
        server,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_reads_missing_version_through_scoped_mount_cache_and_revalidates() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let nas = Owner::open("sqlite::memory:").await.unwrap();
    let mac = Owner::open("sqlite::memory:").await.unwrap();
    let remote = FileStore::open(root.path().join("remote")).unwrap();
    let local = FileStore::open(root.path().join("local")).unwrap();
    nas.attach_files(remote.clone()).unwrap();
    mac.attach_files(local.clone()).unwrap();
    let bytes = (0..CHUNK_SIZE + 19)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    let path = root.path().join("sample");
    std::fs::write(&path, &bytes).unwrap();
    let version = remote.import_file(&path).unwrap();
    let hash = version.hash.as_str();
    let nas_id = bind(&nas, "library", &version).await;
    nas.item_mark_local_ready(space("library"), nas_id.clone())
        .await
        .unwrap();
    let mac_id = bind(&mac, "library", &version).await;
    bind(&mac, "other", &version).await;

    let scope = PeerScope {
        app_id: "trove".into(),
        workspace_id: "library".into(),
    };
    let stop = CancellationToken::new();
    let (connect_peer, server) = serve_peer(nas.clone(), remote, scope.clone(), stop.clone()).await;
    let client = connect_peer();
    let peer = ReadPeer::scoped(client.clone(), scope.clone(), nas.identity().into()).unwrap();
    let cache =
        Arc::new(FileCache::open(root.path().join("mount-cache"), Default::default()).unwrap());
    let wrong = ReadPeer::scoped(client, scope.clone(), "other-node".into()).unwrap();
    assert!(
        wrong
            .scoped_file(&scope, version.clone(), cache.clone())
            .await
            .is_err()
    );

    let grants = Arc::new(FileWorkspaceGrants::default());
    let source = Arc::new(Mutex::new(Some(PeerFileSource {
        workspace: "library".into(),
        peer: peer.clone(),
        cache: cache.clone(),
    })));
    let access = local_file_access(mac.clone(), local.clone(), grants.clone(), source.clone());
    let http = access.http.clone();
    let socket = root.path().join("platform.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let uds = tokio::spawn(weft_core::server::serve_unix_service_with_files(
        listener,
        configured_service(local_platform_router(
            mac.clone(),
            grants.clone(),
            Arc::new(|_| Ok(())),
        )),
        Some(access),
        stop.clone(),
    ));
    let connect = |workspace: &str| {
        let grant = grants.issue(workspace).unwrap();
        let headers = file_grant_headers(workspace, &grant).unwrap();
        let client = Client::unix_with_headers(socket.to_str().unwrap(), headers).unwrap();
        let (transport, config) = client.connection().unwrap();
        (grant, client, FileClient::new(transport, config))
    };
    let (_, other, other_files) = connect("other");
    denied(other_files.manifest(hash).await.unwrap_err());
    let (grant, gui, files) = connect("library");
    assert_eq!(files.manifest(hash).await.unwrap(), version);
    let gui_cache = FileCache::open(root.path().join("gui-cache"), Default::default()).unwrap();
    let reader = gui_cache
        .open_remote(version.clone(), gui.clone(), 60)
        .unwrap();
    for (start, end) in [(CHUNK_SIZE - 7, CHUNK_SIZE), (CHUNK_SIZE, bytes.len())] {
        let read = reader
            .read_at(
                start as u64,
                end as u64,
                Priority::Foreground,
                CancellationToken::new(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(read.as_slice(), &bytes[start..end]);
    }
    assert_eq!(cache.coverage(&version).unwrap().cached_bytes, version.size);
    assert_eq!(files.chunk(hash, 1).await.unwrap(), &bytes[CHUNK_SIZE..]);
    assert_eq!(
        mac.item_file_state(space("library"), mac_id.clone())
            .await
            .unwrap()
            .status,
        LocalFileStatus::Missing
    );
    assert!(local.open_reader(hash).is_err());

    let ticket = files.open_read(hash, 60).await.unwrap();
    let request = || http::Request::get(&ticket.path).body(()).unwrap();
    assert_eq!(http.handle(request()).await.status(), http::StatusCode::OK);
    delete(&mac, mac_id).await;
    denied(files.manifest(hash).await.unwrap_err());
    let mut incorrect = version.clone();
    incorrect.size -= 1;
    let invalid = bind(&mac, "library", &incorrect).await;
    assert!(
        matches!(files.manifest(hash).await, Err(FileError::Remote(error)) if error.code == ErrorCode::DataLoss)
    );
    assert!(
        matches!(files.open_read(hash, 60).await, Err(FileError::Remote(error)) if error.code == ErrorCode::DataLoss)
    );
    delete(&mac, invalid).await;
    bind(&mac, "library", &version).await;
    assert_eq!(
        http.handle(request()).await.status(),
        http::StatusCode::FORBIDDEN
    );
    let ticket = files.open_read(hash, 60).await.unwrap();
    assert!(grants.revoke(&grant, &Mutex::new(Some(http.clone()))));
    denied(files.manifest(hash).await.unwrap_err());
    assert_eq!(
        http.handle(http::Request::get(ticket.path).body(()).unwrap())
            .await
            .status(),
        http::StatusCode::FORBIDDEN
    );

    // A local Ready binding must never retry a failed local read via this peer.
    let path = root.path().join("local-sample");
    std::fs::write(&path, b"local-only").unwrap();
    let local_version = local.import_file(&path).unwrap();
    let local_id = bind(&mac, "library", &local_version).await;
    mac.item_mark_local_ready(space("library"), local_id)
        .await
        .unwrap();
    let (_, fresh, fresh_files) = connect("library");
    assert_eq!(
        fresh_files.chunk(&local_version.hash, 0).await.unwrap(),
        b"local-only"
    );
    assert_eq!(fresh_files.manifest(hash).await.unwrap(), version);
    local.import_file(root.path().join("sample")).unwrap();
    let ready = bind(&mac, "library", &version).await;
    mac.item_mark_local_ready(space("library"), ready.clone())
        .await
        .unwrap();
    std::fs::remove_file(local.ready_path(hash).unwrap()).unwrap();
    assert!(
        matches!(fresh_files.manifest(hash).await, Err(FileError::Remote(error)) if error.code == ErrorCode::NotFound)
    );
    delete(&mac, ready).await;
    assert_eq!(fresh_files.manifest(hash).await.unwrap(), version);
    let opened = fresh_files.open_read(hash, 60).await.unwrap();
    let unused = fresh_files.open_read(hash, 60).await.unwrap();
    let request = |path: &str| http::Request::get(path).body(()).unwrap();
    delete(&nas, nas_id).await;
    assert_eq!(
        http.handle(request(&opened.path)).await.status(),
        http::StatusCode::FORBIDDEN
    );
    denied(fresh_files.manifest(hash).await.unwrap_err());
    denied(fresh_files.chunk(hash, 0).await.unwrap_err());
    assert_eq!(
        fresh_files.chunk(&local_version.hash, 0).await.unwrap(),
        b"local-only"
    );
    let rebound = bind(&nas, "library", &version).await;
    nas.item_mark_local_ready(space("library"), rebound)
        .await
        .unwrap();
    assert_eq!(fresh_files.manifest(hash).await.unwrap(), version);
    for old in [opened, unused] {
        assert_eq!(
            http.handle(request(&old.path)).await.status(),
            http::StatusCode::FORBIDDEN
        );
    }
    let new = fresh_files.open_read(hash, 60).await.unwrap();
    assert_eq!(
        http.handle(request(&new.path)).await.status(),
        http::StatusCode::OK
    );
    source.lock().unwrap().take();
    denied(fresh_files.manifest(hash).await.unwrap_err());
    assert_eq!(
        fresh_files.chunk(&local_version.hash, 0).await.unwrap(),
        b"local-only"
    );
    reader.close().await.unwrap();
    gui_cache.close().await.unwrap();
    gui.close().await;
    other.close().await;
    fresh.close().await;
    stop.cancel();
    uds.await.unwrap().unwrap();
    cache.close().await.unwrap();
    peer.close().await;
    server.await.unwrap().unwrap();
    mac.close().await.unwrap();
    nas.close().await.unwrap();
}
