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
        let scope = peer_scope();
        let router = association.register(router(Handler::for_workspace(
            node.owner.clone(),
            false,
            scope.app_id.clone(),
            scope.workspace_id.clone(),
        )));
        let service = configured_service(Arc::new(management).register(router));
        let config = LanConfig::from_pem(self.cert.as_bytes(), self.key.as_bytes(), &self.bearer)
            .unwrap()
            .with_workspace_files(
                node.cas.clone(),
                node.owner.clone(),
                scope.app_id,
                scope.workspace_id,
            );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_variant_representation_deletion_suppression_and_replica_reclamation_without_work_file_edge()
 {
    use trove_core::library::catalog::{
        EXTERNAL_ID_PROPERTY,
        facts::{IS_PREFERRED, VARIANT_KEY},
    };

    let root = tempfile::tempdir_in("/tmp").unwrap();
    let server_root = root.path().join("authority");
    let replica_root = root.path().join("replica");
    fs::create_dir(&server_root).unwrap();
    fs::create_dir(&replica_root).unwrap();
    let server_url = format!("sqlite:{}", root.path().join("primary.sqlite").display());
    let local_url = format!("sqlite:{}", root.path().join("replica.sqlite").display());
    let server = Node::open(&server_root, &server_url, true).await;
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
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let space = scope.space();

    let path_v1 = root.path().join("variant-orig.mp4");
    let path_v2 = root.path().join("variant-1080p.mp4");
    let bytes_v1 = b"multi-variant-original-stream-payload".to_vec();
    let bytes_v2 = b"multi-variant-1080p-stream-payload-distinct".to_vec();
    fs::write(&path_v1, &bytes_v1).unwrap();
    fs::write(&path_v2, &bytes_v2).unwrap();
    let manifest_v1 = server
        .owner
        .files()
        .unwrap()
        .import_file(&path_v1)
        .await
        .unwrap();
    let manifest_v2 = server
        .owner
        .files()
        .unwrap()
        .import_file(&path_v2)
        .await
        .unwrap();
    assert_eq!(
        replica
            .owner
            .files()
            .unwrap()
            .import_file(&path_v1)
            .await
            .unwrap(),
        manifest_v1
    );
    assert_eq!(
        replica
            .owner
            .files()
            .unwrap()
            .import_file(&path_v2)
            .await
            .unwrap(),
        manifest_v2
    );

    let file_v1 = ItemFile {
        hash: manifest_v1.hash.clone(),
        size: manifest_v1.size,
        media_type: "video/mp4".into(),
    };
    let file_v2 = ItemFile {
        hash: manifest_v2.hash.clone(),
        size: manifest_v2.size,
        media_type: "video/mp4".into(),
    };
    let member_key_a = trove_core::library::catalog::identity::MemberIdentity::single_file_target(
        "trove.alpha",
        trove_core::library::catalog::identity::AccountScope::Shared,
        "mv-member-a",
    )
    .key()
    .unwrap();
    let member_key_b = trove_core::library::catalog::identity::MemberIdentity::single_file_target(
        "trove.alpha",
        trove_core::library::catalog::identity::AccountScope::Shared,
        "mv-member-b",
    )
    .key()
    .unwrap();

    // Pure vNext graph with ZERO direct `WORK_FILE_RELATION` edges:
    // - Work A -> Artifact A -> { File1 (variant_key="original", is_preferred=true),
    //                             File2 (variant_key="1080p",    is_preferred=false) }
    // - Unrelated Work B -> Artifact B -> File3 (same CAS hash as File1, isolated File item!)
    let created = server
        .platform
        .item_mutate(
            &space,
            &id(),
            None,
            &[
                ItemMutation::Create {
                    temp_id: "work-a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work A".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art-a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Artifact A".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (EXTERNAL_ID_PROPERTY.into(), member_key_a.clone().into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file-orig".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "orig.mp4".into(),
                    properties: Default::default(),
                    file: Some(file_v1.clone()),
                },
                ItemMutation::Create {
                    temp_id: "file-1080p".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "1080p.mp4".into(),
                    properties: Default::default(),
                    file: Some(file_v2.clone()),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work-a".into()),
                    child: ItemRef::Temp("art-a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep-orig".into(),
                    parent: ItemRef::Temp("art-a".into()),
                    child: ItemRef::Temp("file-orig".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "orig.mp4".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep-1080p".into(),
                    parent: ItemRef::Temp("art-a".into()),
                    child: ItemRef::Temp("file-1080p".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "1080p.mp4".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "1080p".into()),
                        (IS_PREFERRED.into(), false.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Create {
                    temp_id: "work-b".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Work B".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art-b".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "Artifact B".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (EXTERNAL_ID_PROPERTY.into(), member_key_b.clone().into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file-b".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "b.mp4".into(),
                    properties: Default::default(),
                    file: Some(file_v1.clone()),
                },
                ItemMutation::Link {
                    temp_id: "wb".into(),
                    parent: ItemRef::Temp("work-b".into()),
                    child: ItemRef::Temp("art-b".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep-b".into(),
                    parent: ItemRef::Temp("art-b".into()),
                    child: ItemRef::Temp("file-b".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "b.mp4".into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let work_a = created.created_items["work-a"].clone();
    let art_a = created.created_items["art-a"].clone();
    let file_orig = created.created_items["file-orig"].clone();
    let file_1080p = created.created_items["file-1080p"].clone();
    let rep_orig = created.created_edges["rep-orig"].clone();
    let rep_1080p = created.created_edges["rep-1080p"].clone();
    let work_b = created.created_items["work-b"].clone();
    let art_b = created.created_items["art-b"].clone();
    let file_b = created.created_items["file-b"].clone();
    let rep_b = created.created_edges["rep-b"].clone();

    let connected =
        RouteSession::open_fixed_with_item_sync(&replica.owner, route.clone(), authority.pairing())
            .await
            .unwrap();
    let version = server
        .owner
        .item_state(space.clone())
        .await
        .unwrap()
        .applied_version;
    applied(&replica.owner, &scope, &version).await;

    for (item_id, f) in [
        (&file_orig, &file_v1),
        (&file_1080p, &file_v2),
        (&file_b, &file_v1),
    ] {
        for platform in [&server.platform, &replica.platform] {
            platform
                .item_record_file_fact(
                    &space,
                    item_id,
                    &LocalFileFact {
                        hash: f.hash.clone(),
                        size: f.size,
                        status: LocalFileStatus::Ready,
                        verified_bytes: f.size,
                    },
                    false,
                )
                .await
                .unwrap();
        }
    }

    let make_trash_req = |work_id: &str,
                          artifact_id: &str,
                          binding_id: &str,
                          file_id: &str,
                          f: &ItemFile,
                          name: &str| {
        TrashMemberRequest {
            workspace_id: WORKSPACE.into(),
            command_id: id(),
            member: Some(TrashMember {
                work_id: work_id.into(),
                artifact_id: artifact_id.into(),
                binding_id: binding_id.into(),
                file_id: file_id.into(),
                file: Some(PublicationFile {
                    hash: f.hash.clone(),
                    size: f.size,
                    media_type: f.media_type.clone(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            origin: Some(TrashOrigin {
                view_version: 1,
                name: name.into(),
                parent_json: serde_json::to_vec(&DirectoryKey {
                    library: space.clone(),
                    view: DATE_TYPE_VIEW.into(),
                    node: "fixture".into(),
                    groups: Vec::new(),
                })
                .unwrap(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }
    };

    let cache =
        Arc::new(FileCache::open(replica_root.join("mv-cache"), CacheLimits::default()).unwrap());

    // Step 1: Delete ONLY the secondary variant (`1080p`) of Artifact A.
    // Artifact A, Work A, and primary variant (`original`) stay alive!
    let del_1080p = server
        .management
        .store
        .delete_member(
            &server.platform,
            &scope,
            make_trash_req(
                &work_a,
                &art_a,
                &rep_1080p,
                &file_1080p,
                &file_v2,
                "1080p.mp4",
            ),
            || Ok(now_ms()? - RETENTION_MS),
        )
        .await
        .unwrap();
    assert!(
        server
            .platform
            .item_get(&space, &work_a)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert!(
        server
            .platform
            .item_get(&space, &art_a)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );

    let run1 = server.trigger().await;
    server
        .wait_for(run1, |row| row.state == RunState::Succeeded)
        .await;
    assert_eq!(
        server.receipt(&del_1080p).await.state,
        ReclamationState::Released
    );
    assert!(!named(server.cas.root(), "objects", &manifest_v2.hash).exists());
    assert!(named(server.cas.root(), "objects", &manifest_v1.hash).exists());

    let page1 = server
        .management
        .replica_reclamation_page(&scope, WORKSPACE, "")
        .await
        .unwrap();
    let grant_v2 = page1
        .grants
        .iter()
        .find(|g| g.trash_id == trash_id(&del_1080p))
        .unwrap()
        .clone();
    applied(&replica.owner, &scope, &grant_v2.required_version).await;
    let replica_v2 = replica
        .management
        .apply_replica_reclamation(
            &node_id,
            WORKSPACE,
            grant_v2,
            cache.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(replica_v2.cas.state, ReclamationState::Released);
    assert!(!named(replica.cas.root(), "objects", &manifest_v2.hash).exists());
    assert!(named(replica.cas.root(), "objects", &manifest_v1.hash).exists());

    // Step 2: Delete remaining `original` variant of Artifact A.
    // Artifact A and Work A become hidden; deletion suppression blocks `member_key_a`;
    // CAS bytes V1 MUST be retained because unrelated Work B still owns isolated `file_b`!
    let del_orig = server
        .management
        .store
        .delete_member(
            &server.platform,
            &scope,
            make_trash_req(&work_a, &art_a, &rep_orig, &file_orig, &file_v1, "orig.mp4"),
            || Ok(now_ms()? - RETENTION_MS),
        )
        .await
        .unwrap();
    assert!(
        !server
            .platform
            .item_get(&space, &art_a)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert!(
        !server
            .platform
            .item_get(&space, &work_a)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert!(
        ManagementStore::recently_deleted_excludes_publication_in_transaction(
            &server.management.store.connection,
            WORKSPACE,
            &member_key_a,
        )
        .await
        .unwrap()
    );
    let run2 = server.trigger().await;
    server
        .wait_for(run2, |row| row.state == RunState::Succeeded)
        .await;
    let retained_v1 = server.receipt(&del_orig).await;
    assert_eq!(retained_v1.state, ReclamationState::Retained);
    assert_eq!(retained_v1.reason, Some(RetainedBecause::OtherReference));
    assert!(named(server.cas.root(), "objects", &manifest_v1.hash).exists());

    // Step 3: Delete unrelated Work B's isolated `file_b` and expire it.
    // Now BOTH isolated File items (`file_orig` and `file_b`) have all touching
    // `trove:representation` edges hidden (with zero `WORK_FILE_RELATION` edges),
    // so both authority AND replica cleanly reclaim CAS bytes V1!
    let del_b = server
        .management
        .store
        .delete_member(
            &server.platform,
            &scope,
            make_trash_req(&work_b, &art_b, &rep_b, &file_b, &file_v1, "b.mp4"),
            || Ok(now_ms()? - RETENTION_MS),
        )
        .await
        .unwrap();
    let run3 = server.trigger().await;
    server
        .wait_for(run3, |row| row.state == RunState::Succeeded)
        .await;
    assert_eq!(
        server.receipt(&del_orig).await.state,
        ReclamationState::Released
    );
    assert_eq!(
        server.receipt(&del_b).await.state,
        ReclamationState::Released
    );
    assert!(!named(server.cas.root(), "objects", &manifest_v1.hash).exists());

    let page3 = server
        .management
        .replica_reclamation_page(&scope, WORKSPACE, "")
        .await
        .unwrap();
    let grant_v1 = page3
        .grants
        .iter()
        .find(|g| g.file.hash == manifest_v1.hash)
        .unwrap()
        .clone();
    assert_eq!(grant_v1.files.len(), 2);
    applied(&replica.owner, &scope, &grant_v1.required_version).await;
    let replica_v1 = replica
        .management
        .apply_replica_reclamation(
            &node_id,
            WORKSPACE,
            grant_v1,
            cache.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(replica_v1.cas.state, ReclamationState::Released);
    assert!(!named(replica.cas.root(), "objects", &manifest_v1.hash).exists());

    connected.close().await.unwrap();
    listener.close().await;
    cache.close().await.unwrap();
    replica.close().await;
    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promoted_file_is_reclaimed_on_authority_and_replica_via_durable_promotion_receipt() {
    use crate::recently_deleted::LocalPromotion;
    use trove_core::library::{
        ItemOrderTarget, ItemQuery, ItemQueryScope, Library,
        catalog::{
            ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, ExternalId, FILE_TYPE, Record,
            WORK_ARTIFACT_RELATION, WORK_TYPE,
            facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, SOURCE_PROVIDER, VARIANT_KEY},
            projection::PromotionOutcome,
            record_mutation,
        },
        views::{DirectoryKey, presets::DATE_TYPE_VIEW},
    };
    use weft_core::items::ItemRef;

    let root = tempfile::tempdir_in("/tmp").unwrap();
    let server_root = root.path().join("server");
    let replica_root = root.path().join("replica");
    fs::create_dir_all(&server_root).unwrap();
    fs::create_dir_all(&replica_root).unwrap();
    let server_url = format!("sqlite:{}", server_root.join("server.sqlite").display());
    let replica_url = format!("sqlite:{}", replica_root.join("replica.sqlite").display());
    let server = Node::open(&server_root, &server_url, true).await;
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
    let replica = Node::open_with_route(&replica_root, &replica_url, true, Some(&route)).await;
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let space = scope.space();
    let connected =
        RouteSession::open_fixed_with_item_sync(&replica.owner, route.clone(), authority.pairing())
            .await
            .unwrap();

    let library = Library::local(server.owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();

    let src_path = root.path().join("promoted.mp4");
    fs::write(&src_path, b"promoted-local-video-for-reclamation").unwrap();
    let manifest = server
        .owner
        .files()
        .unwrap()
        .import_file(&src_path)
        .await
        .unwrap();
    let replica_manifest = replica
        .owner
        .files()
        .unwrap()
        .import_file(&src_path)
        .await
        .unwrap();
    assert_eq!(manifest, replica_manifest);
    let item_file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "video/mp4".into(),
    };

    // 1. Seed a local shell (`local Work -> local Artifact -> File`).
    let seeded = library
        .apply(
            id(),
            None,
            vec![
                record_mutation(
                    "work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Local Clip".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "local-work:reclaim".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "promoted.mp4".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "local-art:reclaim".into(),
                        }),
                        properties: [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (MEDIA_KIND.into(), "video".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "promoted.mp4".into(),
                    properties: Default::default(),
                    file: Some(item_file.clone()),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("art".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep".into(),
                    parent: ItemRef::Temp("art".into()),
                    child: ItemRef::Temp("file".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "promoted.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let local_art = seeded.created_items["art"].clone();
    let file_id = seeded.created_items["file"].clone();

    // 2. Promote local shell into canonical provider (retires local shell, persists durable promotion receipt).
    let meta_bytes = serde_json::to_vec(&serde_json::json!({
        "work": { "external_id": { "namespace": "trove.alpha", "value": "post:reclaim" }, "title": "Canonical Reclaim" },
        "media": { "external_id": { "namespace": "trove.alpha", "value": "media:reclaim" }, "name": "promoted.mp4", "kind": "video" }
    }))
    .unwrap();
    let outcome = server
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_art,
            provider: "trove.alpha",
            metadata_json: &meta_bytes,
            view: None,
            account_scope: None,
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        work_id: canon_work,
        artifact_id: canon_art,
        ..
    } = outcome
    else {
        panic!("expected CreatedCanonical, got {outcome:?}");
    };
    let canon_binding = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: canon_art.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();

    let version = library.state().await.unwrap().applied_version;
    applied(&replica.owner, &scope, &version).await;
    for platform in [&server.platform, &replica.platform] {
        platform
            .item_record_file_fact(
                &space,
                &file_id,
                &LocalFileFact {
                    hash: item_file.hash.clone(),
                    size: item_file.size,
                    status: LocalFileStatus::Ready,
                    verified_bytes: item_file.size,
                },
                false,
            )
            .await
            .unwrap();
    }

    // 3. Delete the promoted canonical member (already past retention) and run reclamation.
    let del = server
        .management
        .store
        .delete_member(
            &server.platform,
            &scope,
            TrashMemberRequest {
                workspace_id: WORKSPACE.into(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id: canon_work,
                    artifact_id: canon_art,
                    binding_id: canon_binding,
                    file_id: file_id.clone(),
                    file: Some(PublicationFile {
                        hash: item_file.hash.clone(),
                        size: item_file.size,
                        media_type: item_file.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: "promoted.mp4".into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: space.clone(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "fixture".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
            || Ok(now_ms()? - RETENTION_MS),
        )
        .await
        .unwrap();

    // Authority reclamation MUST recognize retired local binding via promotion receipt and release CAS!
    let run = server.trigger().await;
    server
        .wait_for(run, |row| row.state == RunState::Succeeded)
        .await;
    assert_eq!(server.receipt(&del).await.state, ReclamationState::Released);
    assert!(!named(server.cas.root(), "objects", &manifest.hash).exists());

    // Replica reclamation MUST also settle and release the promoted File's CAS bytes!
    let cache = Arc::new(
        FileCache::open(replica_root.join("promo-cache"), CacheLimits::default()).unwrap(),
    );
    let page = server
        .management
        .replica_reclamation_page(&scope, WORKSPACE, "")
        .await
        .unwrap();
    let grant = page
        .grants
        .iter()
        .find(|g| g.trash_id == trash_id(&del))
        .unwrap()
        .clone();
    applied(&replica.owner, &scope, &grant.required_version).await;
    let replica_receipt = replica
        .management
        .apply_replica_reclamation(
            &node_id,
            WORKSPACE,
            grant,
            cache.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(replica_receipt.cas.state, ReclamationState::Released);
    assert!(!named(replica.cas.root(), "objects", &manifest.hash).exists());

    drop(library);
    connected.close().await.unwrap();
    listener.close().await;
    cache.close().await.unwrap();
    replica.close().await;
    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn similar_media_live_cluster_edges_do_not_block_authority_or_replica_reclamation() {
    use trove_core::library::{
        ItemContentKind, ItemMutation, ItemOrderTarget, ItemProperties, Library,
        catalog::{
            ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, ExternalId, FILE_TYPE, Record,
            SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION,
            WORK_ARTIFACT_RELATION, WORK_TYPE, assertion_mutation,
            facts::{
                IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, SIM_ALGO_VERSION, SIM_CLARITY_GRADE,
                SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND,
                SIM_MEMBER_COUNT, SIM_RANK, SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER,
                SIM_TIER_EXACT, SOURCE_PROVIDER, VARIANT_KEY,
            },
            record_mutation,
        },
        views::{DirectoryKey, GroupBinding, GroupValue, presets::SIMILAR_MEDIA_VIEW},
    };
    use weft_core::items::ItemRef;

    let root = tempfile::tempdir_in("/tmp").unwrap();
    let server_root = root.path().join("server");
    let replica_root = root.path().join("replica");
    fs::create_dir_all(&server_root).unwrap();
    fs::create_dir_all(&replica_root).unwrap();
    let server_url = format!("sqlite:{}", server_root.join("server.sqlite").display());
    let replica_url = format!("sqlite:{}", replica_root.join("replica.sqlite").display());
    let server = Node::open(&server_root, &server_url, true).await;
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
    let replica = Node::open_with_route(&replica_root, &replica_url, true, Some(&route)).await;
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let space = scope.space();
    let connected =
        RouteSession::open_fixed_with_item_sync(&replica.owner, route.clone(), authority.pairing())
            .await
            .unwrap();

    let library = Library::local(server.owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();

    let src_path = root.path().join("clustered.mp4");
    fs::write(&src_path, b"similar-media-replica-reclamation-payload").unwrap();
    let manifest = server
        .owner
        .files()
        .unwrap()
        .import_file(&src_path)
        .await
        .unwrap();
    let replica_manifest = replica
        .owner
        .files()
        .unwrap()
        .import_file(&src_path)
        .await
        .unwrap();
    assert_eq!(manifest, replica_manifest);
    let item_file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "video/mp4".into(),
    };

    let make_sim_props = |rank: i64, ordinal: i64| -> ItemProperties {
        [
            (SIM_CLUSTER_KEY.into(), "G00001".into()),
            (SIM_RANK.into(), rank.into()),
            (SIM_SORT_ORDINAL.into(), ordinal.into()),
            (SIM_CLARITY_SCORE.into(), 8100.into()),
            (SIM_CLARITY_GRADE.into(), "A".into()),
            (SIM_EFFECTIVE_RESOLUTION.into(), 1080.into()),
            (SIM_SIMILARITY_BPS.into(), 10_000.into()),
            (SIM_MEDIA_KIND.into(), "video".into()),
        ]
        .into()
    };

    // 1. Seed a cataloged member AND an initial live `trove:similarity_cluster` + edge.
    let seeded = library
        .apply(
            id(),
            None,
            vec![
                record_mutation(
                    "work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Clustered Video".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "local-work:sim-reclaim".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "clustered.mp4".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "local-art:sim-reclaim".into(),
                        }),
                        properties: [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (MEDIA_KIND.into(), "video".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "clustered.mp4".into(),
                    properties: Default::default(),
                    file: Some(item_file.clone()),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("art".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep".into(),
                    parent: ItemRef::Temp("art".into()),
                    child: ItemRef::Temp("file".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "clustered.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                record_mutation(
                    "cluster".into(),
                    Record {
                        type_id: SIMILARITY_CLUSTER_TYPE.into(),
                        title: "G00001".into(),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                            value: format!("{SIM_TIER_EXACT}:G00001"),
                        }),
                        properties: [
                            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                            (SIM_MEDIA_KIND.into(), "video".into()),
                            (SIM_CLUSTER_KEY.into(), "G00001".into()),
                            (SIM_MEMBER_COUNT.into(), 2.into()),
                            (SIM_ALGO_VERSION.into(), 1.into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "sim-edge-1".into(),
                    SIMILARITY_MEMBER_RELATION.into(),
                    ItemRef::Temp("cluster".into()),
                    ItemRef::Temp("file".into()),
                    Assertion {
                        source: "trove:media-similarity".into(),
                        confirmed: true,
                        role: None,
                        properties: make_sim_props(2, 10_002),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let work_id = seeded.created_items["work"].clone();
    let art_id = seeded.created_items["art"].clone();
    let file_id = seeded.created_items["file"].clone();
    let cluster_id = seeded.created_items["cluster"].clone();
    let binding_id = seeded.created_edges["rep"].clone();

    let version = library.state().await.unwrap().applied_version;
    applied(&replica.owner, &scope, &version).await;
    for platform in [&server.platform, &replica.platform] {
        platform
            .item_record_file_fact(
                &space,
                &file_id,
                &LocalFileFact {
                    hash: item_file.hash.clone(),
                    size: item_file.size,
                    status: LocalFileStatus::Ready,
                    verified_bytes: item_file.size,
                },
                false,
            )
            .await
            .unwrap();
    }

    // 2. Soft-delete from `similar-media` origin (already past retention).
    let del = server
        .management
        .store
        .delete_member(
            &server.platform,
            &scope,
            TrashMemberRequest {
                workspace_id: WORKSPACE.into(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id,
                    artifact_id: art_id,
                    binding_id,
                    file_id: file_id.clone(),
                    file: Some(PublicationFile {
                        hash: item_file.hash.clone(),
                        size: item_file.size,
                        media_type: item_file.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: "G00001 #02 [A 1080p Q81] Clustered Video.mp4".into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: space.clone(),
                        view: SIMILAR_MEDIA_VIEW.into(),
                        node: format!("similar_media:{SIM_TIER_EXACT}"),
                        groups: vec![GroupBinding {
                            node: "similar_media:tiers".into(),
                            value: GroupValue::Branch {
                                id: SIM_TIER_EXACT.into(),
                            },
                        }],
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
            || Ok(now_ms()? - RETENTION_MS),
        )
        .await
        .unwrap();

    // 3. Add a brand-new live `trove:similarity_member` edge AFTER soft-delete
    //    (before authority reclamation).
    library
        .apply(
            id(),
            None,
            vec![
                assertion_mutation(
                    "sim-edge-2".into(),
                    SIMILARITY_MEMBER_RELATION.into(),
                    ItemRef::Id(cluster_id.clone()),
                    ItemRef::Id(file_id.clone()),
                    Assertion {
                        source: "trove:media-similarity".into(),
                        confirmed: true,
                        role: None,
                        properties: make_sim_props(3, 10_003),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();

    // Authority reclamation MUST ignore all live `trove:similarity_member` edges,
    // exclude them from `AuthorizedFile.edges`, and release CAS bytes cleanly.
    let run = server.trigger().await;
    server
        .wait_for(run, |row| row.state == RunState::Succeeded)
        .await;
    assert_eq!(server.receipt(&del).await.state, ReclamationState::Released);
    assert!(!named(server.cas.root(), "objects", &manifest.hash).exists());

    let page = server
        .management
        .replica_reclamation_page(&scope, WORKSPACE, "")
        .await
        .unwrap();
    let grant = page
        .grants
        .iter()
        .find(|g| g.trash_id == trash_id(&del))
        .unwrap()
        .clone();
    assert_eq!(
        grant.files[0].edges.len(),
        1,
        "AuthorizedFile.edges must exclude derived trove:similarity_member edges"
    );

    // 4. Add YET ANOTHER live `trove:similarity_member` edge AFTER grant issuance and
    //    sync to replica: `replica_obligations` / `apply_replica_reclamation` MUST still
    //    succeed and release CAS bytes on the replica!
    library
        .apply(
            id(),
            None,
            vec![
                assertion_mutation(
                    "sim-edge-3".into(),
                    SIMILARITY_MEMBER_RELATION.into(),
                    ItemRef::Id(cluster_id),
                    ItemRef::Id(file_id),
                    Assertion {
                        source: "trove:media-similarity".into(),
                        confirmed: true,
                        role: None,
                        properties: make_sim_props(4, 10_004),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let post_grant_version = library.state().await.unwrap().applied_version;
    applied(&replica.owner, &scope, &post_grant_version).await;

    let cache =
        Arc::new(FileCache::open(replica_root.join("sim-cache"), CacheLimits::default()).unwrap());
    let replica_receipt = replica
        .management
        .apply_replica_reclamation(
            &node_id,
            WORKSPACE,
            grant,
            cache.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(replica_receipt.cas.state, ReclamationState::Released);
    assert!(!named(replica.cas.root(), "objects", &manifest.hash).exists());

    drop(library);
    connected.close().await.unwrap();
    listener.close().await;
    cache.close().await.unwrap();
    replica.close().await;
    server.close().await;
}
