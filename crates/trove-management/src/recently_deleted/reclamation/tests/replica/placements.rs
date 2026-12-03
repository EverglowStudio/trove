use super::*;
use crate::recently_deleted::reclamation::replica::{Grant, edge_digest};
use std::collections::BTreeSet;
use weft_storage::items::{
    DIRECTORY_RELATION, MAX_ITEM_MUTATIONS, publication::publication_edges_touching,
};

pub(in super::super) async fn verify_replica(
    server: &Node,
    root: &Path,
    scope: &TrashScope,
    source: &Path,
    deletion: &MemberTrashReceipt,
    file: &ItemFile,
    original: &[(String, String)],
) {
    let (authority, socket) = Authority::bind().await;
    let listener = authority.serve(server, socket);
    let authority_id = server.owner.identity();
    let client = authority.client();
    assert_eq!(
        client.peer_identity(peer_scope()).await.unwrap().node_id,
        authority_id
    );
    let response = RemoteAuthorization::new(&authority.manager)
        .unwrap()
        .connect(&client)
        .unwrap()
        .replica_reclamation(ReplicaReclamationRequest {
            workspace_id: WORKSPACE.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let page: Page = serde_json::from_slice(&response.json).unwrap();
    let grant = page
        .grants
        .into_iter()
        .find(|grant| grant.trash_id == trash_id(deletion))
        .expect("authenticated grant for all of the source positions");
    assert_eq!(&grant.file, file);
    let [proof] = grant.files.as_slice() else {
        panic!("one File for all managed locations");
    };

    let store = &server.management.store;
    let tx = store.begin().await.unwrap();
    let edges =
        publication_edges_touching(&tx, &scope.space(), &proof.id, MAX_ITEM_MUTATIONS as u32)
            .await
            .unwrap();
    tx.commit().await.unwrap();
    assert!(edges.iter().all(|edge| !edge.alive));
    let actual_positions: BTreeSet<_> = edges
        .iter()
        .filter(|edge| edge.relation == DIRECTORY_RELATION)
        .map(|edge| (edge.parent.clone(), edge.id.clone()))
        .collect();
    assert_eq!(original.len(), 129);
    assert_eq!(actual_positions, original.iter().cloned().collect());
    let expected: BTreeSet<_> = edges
        .into_iter()
        .map(|edge| edge_digest(edge).unwrap())
        .collect();
    assert_eq!(proof.edges.len(), expected.len());
    assert_eq!(
        proof.edges.iter().cloned().collect::<BTreeSet<_>>(),
        expected
    );
    let route = RouteConfig {
        scope: peer_scope(),
        target_node_id: authority_id.into(),
        lan_pairing_id: authority.pairing().id,
        cloud: None,
        cached_lan_origins: Vec::new(),
    };
    let manifest = Manifest {
        hash: file.hash.clone(),
        size: file.size,
    };

    let destination = root.join("placement-replica");
    let replica = seed(&destination, &authority, &route, scope, &grant, source).await;
    let cache =
        Arc::new(FileCache::open(destination.join("cache"), CacheLimits::default()).unwrap());

    let mut oversized = grant.clone();
    oversized.files[0]
        .edges
        .resize(MAX_ITEM_MUTATIONS + 1, "0".repeat(64));
    assert!(matches!(
        apply(&replica, &oversized, cache.clone()).await,
        Err(Error::Schema)
    ));
    assert_body(&replica, &manifest).await;

    let mut changed = grant.clone();
    changed.files[0].edges[0] = "0".repeat(64);
    let retained = apply(&replica, &changed, cache.clone()).await.unwrap();
    assert_eq!(retained.cas.reason, Some(RetainedBecause::OtherReference));
    assert_body(&replica, &manifest).await;

    let released = apply(&replica, &grant, cache.clone()).await.unwrap();
    assert_eq!(released.cas.state, ReclamationState::Released);
    assert_eq!(released.cas.logical_bytes(), file.size);
    assert!(!named(replica.cas.root(), "objects", &file.hash).exists());
    assert_eq!(
        replica
            .owner
            .item_file_state(scope.space(), proof.id.clone())
            .await
            .unwrap()
            .status,
        LocalFileStatus::Missing
    );
    cache.close().await.unwrap();
    replica.close().await;

    let replica =
        Node::open_with_route(&destination, &url(&destination), false, Some(&route)).await;
    let cache =
        Arc::new(FileCache::open(destination.join("cache"), CacheLimits::default()).unwrap());
    assert_eq!(
        replica
            .management
            .store
            .replica_reclamation_receipt(authority_id, trash_id(deletion))
            .await
            .unwrap(),
        released
    );
    assert_eq!(
        apply(&replica, &grant, cache.clone()).await.unwrap(),
        released
    );
    cache.close().await.unwrap();
    replica.close().await;

    let destination = root.join("placement-overbound");
    let replica = seed(&destination, &authority, &route, scope, &grant, source).await;
    let cache =
        Arc::new(FileCache::open(destination.join("cache"), CacheLimits::default()).unwrap());
    let extra: Vec<_> = (expected.len()..=MAX_ITEM_MUTATIONS)
        .map(|index| ItemMutation::Link {
            temp_id: format!("link-{index}"),
            parent: ItemRef::Id(original[0].0.clone()),
            child: ItemRef::Id(proof.id.clone()),
            relation: format!("trove:fixture-reference-{index}"),
            types: Vec::new(),
            name: format!("reference-{index}"),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        })
        .collect();
    replica
        .platform
        .item_mutate(&scope.space(), &id(), None, &extra)
        .await
        .unwrap();
    let retained = apply(&replica, &grant, cache.clone()).await.unwrap();
    assert_eq!(retained.cas.reason, Some(RetainedBecause::CoverageUnknown));
    assert_eq!(retained.cas.logical_bytes(), 0);
    assert_eq!(
        apply(&replica, &grant, cache.clone()).await.unwrap(),
        retained
    );
    assert_body(&replica, &manifest).await;
    assert_eq!(
        fs::read(named(replica.cas.root(), "objects", &manifest.hash)).unwrap(),
        fs::read(source).unwrap()
    );
    assert_eq!(
        replica
            .owner
            .item_file_state(scope.space(), proof.id.clone())
            .await
            .unwrap()
            .status,
        LocalFileStatus::Ready
    );
    cache.close().await.unwrap();
    replica.close().await;
    listener.close().await;
    println!(
        "REPLICA_SOURCE_POSITIONS managed={} authorized_edges={} overbound_edges={} reopened=true mismatch_retained=true overbound_retained=true released_bytes={}",
        actual_positions.len(),
        expected.len(),
        expected.len() + extra.len(),
        released.cas.logical_bytes()
    );
}

async fn seed(
    root: &Path,
    authority: &Authority,
    route: &RouteConfig,
    scope: &TrashScope,
    grant: &Grant,
    source: &Path,
) -> Node {
    fs::create_dir(root).unwrap();
    let replica = Node::open_with_route(root, &url(root), true, Some(route)).await;
    let connected =
        RouteSession::open_fixed_with_item_sync(&replica.owner, route.clone(), authority.pairing())
            .await
            .unwrap();
    applied(&replica.owner, scope, &grant.required_version).await;
    connected.close().await.unwrap();

    let local = replica
        .owner
        .files()
        .unwrap()
        .import_file(source)
        .await
        .unwrap();
    assert_eq!(local.hash, grant.file.hash);
    assert_eq!(local.size, grant.file.size);
    replica
        .platform
        .item_record_file_fact(
            &scope.space(),
            &grant.files[0].id,
            &LocalFileFact {
                hash: local.hash,
                size: local.size,
                status: LocalFileStatus::Ready,
                verified_bytes: local.size,
            },
            false,
        )
        .await
        .unwrap();
    replica.close().await;
    Node::open_with_route(root, &url(root), false, Some(route)).await
}

fn url(root: &Path) -> String {
    format!("sqlite:{}", root.join("library.sqlite").display())
}

async fn apply(replica: &Node, grant: &Grant, cache: Arc<FileCache>) -> Result<Receipt> {
    replica
        .management
        .apply_replica_reclamation(
            &grant.authority,
            WORKSPACE,
            grant.clone(),
            cache,
            CancellationToken::new(),
        )
        .await
}
