mod cache_crash;
pub(super) mod placements;

use super::*;
use crate::recently_deleted::reclamation::replica::{Page, Receipt};
use crate::remote::RemoteAuthorization;
use weft_core::{
    CancellationToken,
    client::Client,
    lan::{LanConfig, serve_lan_service},
    peer::{PeerScope, PeerService, RouteConfig, RouteSession},
    rpc::{Handler, configured_service, router},
};
use weft_file_cache::{CacheLimits, FileCache, Priority, ReadPeer};
use weft_storage::{
    items::ItemVersion,
    pairings::{PairingRecord, PairingRoute},
};

struct Authority {
    addr: std::net::SocketAddr,
    cert: String,
    key: String,
    bearer: String,
    manager: String,
}

struct Listener(
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
);

impl Authority {
    async fn bind() -> (Self, tokio::net::TcpListener) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        (
            Self {
                addr: listener.local_addr().unwrap(),
                cert: key.cert.pem(),
                key: key.signing_key.serialize_pem(),
                bearer: id().replace('-', ""),
                manager: id().replace('-', ""),
            },
            listener,
        )
    }

    fn serve(&self, node: &Node, listener: tokio::net::TcpListener) -> Listener {
        let association = PeerService::new(node.owner.clone(), peer_scope()).unwrap();
        let expected = self.manager.clone();
        let management = rpc::Rpc::new(
            node.management.clone(),
            Arc::new(move |ctx| {
                if ctx
                    .header("x-trove-management")
                    .and_then(|header| header.to_str().ok())
                    == Some(expected.as_str())
                {
                    Ok(())
                } else {
                    Err(weft_core::ConnectError::permission_denied(
                        "fixture management proof",
                    ))
                }
            }),
        )
        .with_trash_scope(TrashScope::library_owner(WORKSPACE).unwrap());
        let router = association.register(router(Handler::Owner {
            owner: node.owner.clone(),
            allow_proxy: false,
        }));
        let service = configured_service(Arc::new(management).register(router));
        let config = LanConfig::from_pem(self.cert.as_bytes(), self.key.as_bytes(), &self.bearer)
            .unwrap()
            .with_files(node.cas.clone());
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve_lan_service(listener, service, stop.clone(), config));
        Listener(stop, task)
    }

    fn client(&self) -> Client {
        Client::peer(&format!("https://{}", self.addr), &self.cert, &self.bearer).unwrap()
    }

    fn pairing(&self) -> PairingRecord {
        PairingRecord {
            id: "isolated-reclamation-nas".into(),
            app_id: peer_scope().app_id,
            workspace_id: peer_scope().workspace_id,
            base_url: format!("https://{}", self.addr),
            trusted_cert_pem: self.cert.clone(),
            bearer_token: self.bearer.clone(),
            route: PairingRoute::Https,
            enabled: true,
        }
    }
}

impl Listener {
    async fn close(self) {
        self.0.cancel();
        self.1.await.unwrap().unwrap();
    }
}

fn peer_scope() -> PeerScope {
    PeerScope {
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
    }
}

async fn applied(owner: &Owner, scope: &TrashScope, required: &ItemVersion) {
    let mut changes = owner.changes();
    tokio::time::timeout(WAIT, async {
        loop {
            changes.borrow_and_update().clone().unwrap();
            let state = owner.item_state(scope.space()).await.unwrap();
            if crate::placement::retention::covers(&state.applied_version, required) {
                break;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("causal replica catch-up");
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a fresh isolated PostgreSQL database URL file"]
async fn expired_replica_postgres() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url =
        fs::read_to_string(std::env::var_os("TROVE_TEST_DATABASE_URL_FILE").unwrap()).unwrap();
    Box::pin(reconnect(root.path(), url.trim())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_replica_sqlite() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url = format!("sqlite:{}", root.path().join("primary.sqlite").display());
    Box::pin(reconnect(root.path(), &url)).await;
}

async fn reconnect(root: &Path, database: &str) {
    let server_root = root.join("authority");
    let replica_root = root.join("replica");
    fs::create_dir(&server_root).unwrap();
    fs::create_dir(&replica_root).unwrap();
    let server = Node::open(&server_root, database, true).await;
    let local_url = format!("sqlite:{}", root.join("replica.sqlite").display());
    let (authority, listener) = Authority::bind().await;
    let listener = authority.serve(&server, listener);
    let node_id = server.owner.identity().to_owned();
    let route = RouteConfig {
        scope: peer_scope(),
        target_node_id: node_id.clone(),
        lan_pairing_id: authority.pairing().id,
        cloud: None,
        cached_lan_origins: Vec::new(),
    };
    let replica = Node::open_with_route(&replica_root, &local_url, true, Some(&route)).await;
    assert_ne!(replica.owner.identity(), node_id);
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let source = root.join("synthetic-image");
    let content = vec![113_u8; 513 * 1024];
    fs::write(&source, &content).unwrap();
    let manifest = server
        .owner
        .files()
        .unwrap()
        .import_file(&source)
        .await
        .unwrap();
    let member = new_member(&server.platform, &scope, &manifest, None).await;
    let file_id = member.member.as_option().unwrap().file_id.clone();
    let version = server
        .owner
        .item_state(scope.space())
        .await
        .unwrap()
        .applied_version;
    let connected =
        RouteSession::open_fixed_with_item_sync(&replica.owner, route.clone(), authority.pairing())
            .await
            .unwrap();
    applied(&replica.owner, &scope, &version).await;

    let client = authority.client();
    let cache_path = replica_root.join("read-cache");
    let cache = Arc::new(FileCache::open(&cache_path, CacheLimits::default()).unwrap());
    let read_peer = ReadPeer::scoped(client.clone(), route.scope.clone(), node_id.clone()).unwrap();
    let reader = cache.open_remote(manifest.clone(), read_peer, 60).unwrap();
    let mut offset = 0;
    while offset < manifest.size {
        let buffer = reader
            .read_at(
                offset,
                manifest.size,
                Priority::Foreground,
                CancellationToken::new(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            buffer.as_slice(),
            &content[offset as usize..offset as usize + buffer.len()]
        );
        offset += buffer.len() as u64;
    }
    reader.close().await.unwrap();
    assert_eq!(cache.coverage(&manifest).unwrap().cached_blocks, 3);
    let cached_bytes = cache.snapshot().disk_bytes;
    let linked_record = root.join("cache-linked");
    let first_block = cache_path
        .join("blocks")
        .join(format!("{}-0000000000000000.block", manifest.hash));
    fs::hard_link(first_block, &linked_record).unwrap();
    let linked_data = fs::read(&linked_record).unwrap();
    let linked_allocation = fs::metadata(&linked_record).unwrap().blocks() * 512;
    let record_allocation: u64 = cache_path
        .join("blocks")
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().blocks() * 512)
        .sum();
    assert_eq!(
        replica
            .owner
            .files()
            .unwrap()
            .import_file(&source)
            .await
            .unwrap(),
        manifest
    );
    replica
        .platform
        .item_record_file_fact(
            &scope.space(),
            &file_id,
            &LocalFileFact {
                hash: manifest.hash.clone(),
                size: manifest.size,
                status: LocalFileStatus::Ready,
                verified_bytes: manifest.size,
            },
            false,
        )
        .await
        .unwrap();

    connected.close().await.unwrap();
    listener.close().await;
    let deleted = server
        .management
        .store
        .delete_member(&server.platform, &scope, member, || {
            Ok(now_ms()? - RETENTION_MS)
        })
        .await
        .unwrap();
    let run = server.trigger().await;
    server
        .wait_for(run, |row| row.state == RunState::Succeeded)
        .await;
    assert_eq!(
        server.receipt(&deleted).await.state,
        ReclamationState::Released
    );
    assert!(
        tokio::time::timeout(WAIT, client.peer_identity(peer_scope()))
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        replica
            .management
            .store
            .replica_reclamation_receipt(&node_id, trash_id(&deleted))
            .await
            .is_err()
    );
    assert_eq!(cache.snapshot().disk_bytes, cached_bytes);
    assert_body(&replica, &manifest).await;
    cache.close().await.unwrap();
    replica.close().await;

    let replica = Node::open_with_route(&replica_root, &local_url, false, Some(&route)).await;
    let cache = Arc::new(FileCache::open(&cache_path, CacheLimits::default()).unwrap());
    let listener = authority.serve(
        &server,
        tokio::net::TcpListener::bind(authority.addr).await.unwrap(),
    );
    let client = authority.client();
    assert_eq!(
        client.peer_identity(peer_scope()).await.unwrap().node_id,
        node_id
    );
    let management = RemoteAuthorization::new(&authority.manager)
        .unwrap()
        .connect(&client)
        .unwrap();
    let unauthorized = RemoteAuthorization::new(&id().replace('-', ""))
        .unwrap()
        .connect(&client)
        .unwrap();
    for (peer, workspace) in [
        (&unauthorized, WORKSPACE),
        (&management, "independent-library"),
    ] {
        let error = peer
            .replica_reclamation(ReplicaReclamationRequest {
                workspace_id: workspace.into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, weft_core::ErrorCode::PermissionDenied);
    }
    let grants = management
        .replica_reclamation(ReplicaReclamationRequest {
            workspace_id: WORKSPACE.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let page: Page = serde_json::from_slice(&grants.json).unwrap();
    let [grant] = page.grants.as_slice() else {
        panic!("one authority grant")
    };
    assert_eq!(grant.trash_id, trash_id(&deleted));
    let apply = || {
        replica.management.apply_replica_reclamation(
            &node_id,
            WORKSPACE,
            grant.clone(),
            cache.clone(),
            CancellationToken::new(),
        )
    };
    let pending = Box::pin(apply()).await.unwrap();
    assert_eq!(pending.cas.reason, Some(RetainedBecause::CoverageUnknown));
    let connected =
        RouteSession::open_fixed_with_item_sync(&replica.owner, route, authority.pairing())
            .await
            .unwrap();
    applied(&replica.owner, &scope, &grant.required_version).await;
    let pin = cache.pin(&manifest).unwrap();
    let pinned = Box::pin(apply()).await.unwrap();
    assert_eq!(pinned.cas.reason, Some(RetainedBecause::Busy));
    assert_eq!(cache.snapshot().disk_bytes, cached_bytes);
    assert_body(&replica, &manifest).await;
    drop(pin);
    let settled = Box::pin(apply()).await.unwrap();
    assert_eq!(settled.cas.state, ReclamationState::Released);
    assert_eq!(settled.cas.logical_bytes(), manifest.size);
    assert_eq!(settled.removed_cache_blocks, 3);
    assert_eq!(settled.removed_cache_bytes, cached_bytes);
    assert_eq!(
        settled.cache_allocated_bytes,
        record_allocation - linked_allocation
    );
    assert_eq!(settled.externally_linked_cache_blocks, 1);
    assert_eq!(settled.externally_linked_cache_bytes, linked_allocation);
    assert_eq!(fs::read(&linked_record).unwrap(), linked_data);
    assert_eq!(fs::metadata(&linked_record).unwrap().nlink(), 1);
    assert_eq!(cache.snapshot().disk_bytes, 0);
    assert_eq!(cache_path.join("blocks").read_dir().unwrap().count(), 0);
    assert!(!named(replica.cas.root(), "objects", &manifest.hash).exists());
    assert!(!named(replica.cas.root(), "manifests", &manifest.hash).exists());
    assert_eq!(
        replica
            .owner
            .item_file_state(scope.space(), file_id)
            .await
            .unwrap()
            .status,
        LocalFileStatus::Missing
    );
    assert_eq!(
        replica
            .owner
            .files()
            .unwrap()
            .import_file(&source)
            .await
            .unwrap(),
        manifest
    );
    assert_eq!(Box::pin(apply()).await.unwrap(), settled);
    assert_body(&replica, &manifest).await;
    connected.close().await.unwrap();
    listener.close().await;
    cache.close().await.unwrap();
    replica.close().await;

    let replica = Node::open(&replica_root, &local_url, false).await;
    let reply = replica
        .command(Command::GetReplicaReclamation {
            authority: node_id,
            trash_id: Uuid::parse_str(trash_id(&deleted)).unwrap(),
        })
        .await;
    let Reply::ReplicaReclamation(receipt): Reply = reply else {
        panic!("replica receipt")
    };
    let Receipt {
        removed_cache_bytes,
        cas,
        ..
    } = receipt;
    assert_eq!(cas, settled.cas);
    println!(
        "REPLICA_RECLAMATION reconnect=true cache_records=3 cache_bytes={removed_cache_bytes} cas_bytes={}",
        cas.logical_bytes()
    );
    replica.close().await;
    server.close().await;
}
