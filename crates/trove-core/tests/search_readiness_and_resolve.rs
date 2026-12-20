#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeSet;
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PAGE_ORDINAL, RATING100},
        search::{
            READINESS_PATH, ResolvedSearchHit, SEARCH_PATH, SearchField, SearchHit, SearchKind,
            SearchMatch, SearchRequest, SearchService,
        },
    },
};
use weft_core::{
    ErrorCode,
    client::Client,
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE, ItemPredicate, ItemQueryScope, ItemReadVersion},
    port::Endpoint,
    service::Owner,
};

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct ConnectedSearchNode {
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    client: Client,
    pumps: Vec<tokio::task::JoinHandle<()>>,
}

impl ConnectedSearchNode {
    fn connect(owner: Arc<Owner>, authorized_space: &str) -> Self {
        let handler = weft_core::rpc::Handler::Owner {
            owner: owner.clone(),
            allow_proxy: false,
        };
        let router = SearchService::for_workspace(owner, authorized_space.to_owned())
            .register(weft_core::rpc::router(handler));

        let (caller, mut requests) =
            Endpoint::with_service(None, 1401, &[SEARCH_PATH, READINESS_PATH]).unwrap();
        let (server, mut responses) = Endpoint::with_service(
            Some(weft_core::rpc::configured_service(router)),
            1401,
            &[SEARCH_PATH, READINESS_PATH],
        )
        .unwrap();
        let server_weak = Arc::downgrade(&server);
        let caller_weak = Arc::downgrade(&caller);
        let pumps = vec![
            tokio::spawn(async move {
                while let Some(bytes) = requests.recv().await {
                    let Some(server) = server_weak.upgrade() else {
                        break;
                    };
                    server.receive(bytes).unwrap();
                }
            }),
            tokio::spawn(async move {
                while let Some(bytes) = responses.recv().await {
                    let Some(caller) = caller_weak.upgrade() else {
                        break;
                    };
                    caller.receive(bytes).unwrap();
                }
            }),
        ];
        let client = Client::port(caller.clone());
        Self {
            caller,
            server,
            client,
            pumps,
        }
    }

    async fn close(self) {
        assert!(self.client.close().await);
        assert!(self.caller.close().await);
        drop(self.caller);
        drop(self.server);
        drop(self.client);
        for pump in self.pumps {
            pump.await.unwrap();
        }
    }
}

#[tokio::test]
async fn search_readiness_connect_rpc_tracks_index_state_and_enforces_workspace_auth() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("search-rpc.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let space = "search-rpc-space";

    let local_lib = Library::local(owner.clone(), space);
    local_lib.catalog().initialize().await.unwrap();

    // Seed one Work so the graph watermark advances ahead of any local search index!
    local_lib
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "w".into(),
                kind: ItemContentKind::Metadata,
                types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                title: "Nebula Atlas".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();

    let node = ConnectedSearchNode::connect(owner.clone(), space);
    // Remote Library has NO local `search_owner`: calls travel over real Connect RPC!
    let remote_lib = Library::new(node.client.clone(), space);

    let before_direct = remote_lib.search_readiness_remote().await.unwrap();
    let before_catalog = remote_lib.catalog().search_readiness().await.unwrap();
    assert_eq!(before_direct, before_catalog);
    assert!(
        !before_direct.index_caught_up,
        "before warmup/indexing, readiness must distinguish preparing state from caught-up empty"
    );
    assert!(!before_direct.building);
    assert_eq!(before_direct.search_version, None);

    // Warm/build the index by executing a real Connect RPC search.
    let page = remote_lib
        .catalog()
        .search(SearchRequest {
            text: "Nebula".into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            limit: 10,
            after: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(page.hits.len(), 1);

    let after = remote_lib.search_readiness_remote().await.unwrap();
    assert!(after.index_caught_up);
    assert!(!after.building);
    assert_eq!(after.search_version.as_ref(), Some(&after.graph_version));

    // Mutate the graph -> readiness immediately reflects stale index (`index_caught_up == false`)!
    local_lib
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "w2".into(),
                kind: ItemContentKind::Metadata,
                types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                title: "Comet Log".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let stale = remote_lib.search_readiness_remote().await.unwrap();
    assert!(!stale.index_caught_up);
    assert_ne!(stale.search_version.as_ref(), Some(&stale.graph_version));

    // Unauthorized workspace rejected with PermissionDenied.
    let wrong_space = Library::new(node.client.clone(), "unauthorized-space");
    assert_eq!(
        wrong_space
            .search_readiness_remote()
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    // Proxy/remote forwarding header rejected with PermissionDenied.
    let proxied = node.client.via_remote("http://127.0.0.1:9999").unwrap();
    let proxied_lib = Library::new(proxied, space);
    assert_eq!(
        proxied_lib
            .search_readiness_remote()
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    node.close().await;
}

#[tokio::test]
async fn a04_resolve_search_hit_handles_dir_work_single_multi_orphan_revoked_and_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("resolve.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let space = "resolve-space";
    let library = Library::local(owner.clone(), space);
    library.catalog().initialize().await.unwrap();

    let single_hash = blake3::hash(b"single-file").to_hex().to_string();
    let shared_hash = blake3::hash(b"shared-file").to_hex().to_string();
    let orphan_hash = blake3::hash(b"orphan-file").to_hex().to_string();
    let work_img2_hash = blake3::hash(b"work-img2").to_hex().to_string();

    let created = library
        .apply(
            new_id(),
            None,
            vec![
                // Directory chain: Root / Albums / KyotoTrip
                ItemMutation::Create {
                    temp_id: "d_root".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Root".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "d_albums".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Albums".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "d_trip".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "KyotoTrip".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "d_empty".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "EmptyScope".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "ed1".into(),
                    parent: ItemRef::Temp("d_root".into()),
                    child: ItemRef::Temp("d_albums".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "Albums".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "ed2".into(),
                    parent: ItemRef::Temp("d_albums".into()),
                    child: ItemRef::Temp("d_trip".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "KyotoTrip".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                // Work 1 (2 Artifacts: single_file + work_img2) & Work 2 (shares shared_file with Work 1's 3rd Artifact? No, keep Work 1 = 2 Artifacts and Work 2 = shared_file!)
                ItemMutation::Create {
                    temp_id: "w1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Primary Gallery Work".into(),
                    properties: [(RATING100.into(), 80.into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "w2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Companion Work".into(),
                    properties: [(RATING100.into(), 60.into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Page 1".into(),
                    properties: [
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/jpeg".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 1.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Page 2".into(),
                    properties: [
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/jpeg".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 2.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a_shared_1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Shared Ref 1".into(),
                    properties: [
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 3.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a_shared_2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Shared Ref 2".into(),
                    properties: [
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "attachment".into()),
                        (PAGE_ORDINAL.into(), 1.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_single".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "solo_frame.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: single_hash.clone(),
                        size: 2048,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "f_img2".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "second_frame.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: work_img2_hash,
                        size: 4096,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "f_shared".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "shared_clip.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: shared_hash.clone(),
                        size: 9000,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "f_orphan".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "loose_orphan.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: orphan_hash.clone(),
                        size: 1024,
                        media_type: "image/png".into(),
                    }),
                },
                // Link orphan into directory only (NO Work binding!)
                ItemMutation::Link {
                    temp_id: "ed_orf".into(),
                    parent: ItemRef::Temp("d_trip".into()),
                    child: ItemRef::Temp("f_orphan".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "loose_orphan.png".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                // Work 1 -> a1, a2, a_shared_1
                ItemMutation::Link {
                    temp_id: "l1".into(),
                    parent: ItemRef::Temp("w1".into()),
                    child: ItemRef::Temp("a1".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l2".into(),
                    parent: ItemRef::Temp("w1".into()),
                    child: ItemRef::Temp("a2".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l3".into(),
                    parent: ItemRef::Temp("w1".into()),
                    child: ItemRef::Temp("a_shared_1".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                // Work 2 -> a_shared_2
                ItemMutation::Link {
                    temp_id: "l4".into(),
                    parent: ItemRef::Temp("w2".into()),
                    child: ItemRef::Temp("a_shared_2".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                // Artifact -> File bindings
                ItemMutation::Link {
                    temp_id: "r1".into(),
                    parent: ItemRef::Temp("a1".into()),
                    child: ItemRef::Temp("f_single".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "r2".into(),
                    parent: ItemRef::Temp("a2".into()),
                    child: ItemRef::Temp("f_img2".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "r3".into(),
                    parent: ItemRef::Temp("a_shared_1".into()),
                    child: ItemRef::Temp("f_shared".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "r4".into(),
                    parent: ItemRef::Temp("a_shared_2".into()),
                    child: ItemRef::Temp("f_shared".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_ROLE.into(), "attachment".into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let d_trip = created.created_items["d_trip"].clone();
    let d_empty = created.created_items["d_empty"].clone();
    let w1 = created.created_items["w1"].clone();
    let w2 = created.created_items["w2"].clone();
    let f_single = created.created_items["f_single"].clone();
    let f_shared = created.created_items["f_shared"].clone();
    let f_orphan = created.created_items["f_orphan"].clone();

    let catalog = library.catalog();
    let pinned_ver: ItemReadVersion = ItemReadVersion::from(&library.state().await.unwrap());

    // 1. Directory hit via real search resolves full `path_hint`.
    let dir_search = catalog
        .search(SearchRequest {
            text: "KyotoTrip".into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            limit: 10,
            after: String::new(),
        })
        .await
        .unwrap();
    let dir_hit = dir_search
        .hits
        .iter()
        .find(|h| h.item_id == d_trip)
        .expect("KyotoTrip directory hit");
    assert_eq!(dir_hit.kind, SearchKind::Directory);
    let resolved_dir = catalog
        .resolve_search_hit(dir_hit, Some(&pinned_ver))
        .await
        .unwrap();
    assert_eq!(
        resolved_dir,
        ResolvedSearchHit::Directory {
            item_id: d_trip,
            title: "KyotoTrip".into(),
            path_hint: Some("Root/Albums/KyotoTrip".into()),
            read_version: pinned_ver.clone(),
        }
    );

    // 2. Work hit resolves ordered media sequence & rating100.
    let work_search = catalog
        .search(SearchRequest {
            text: "Primary Gallery".into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            limit: 10,
            after: String::new(),
        })
        .await
        .unwrap();
    let work_hit = work_search
        .hits
        .iter()
        .find(|h| h.item_id == w1)
        .expect("Work 1 hit");
    let resolved_work = catalog
        .resolve_search_hit(work_hit, Some(&pinned_ver))
        .await
        .unwrap();
    let ResolvedSearchHit::Work {
        work_id,
        rating100,
        members,
        ..
    } = resolved_work
    else {
        panic!("expected Work resolution");
    };
    assert_eq!(work_id, w1);
    assert_eq!(rating100, Some(80));
    assert_eq!(members.len(), 3);
    assert_eq!(members[0].file_id, f_single);

    // 3. Single-work File hit -> `isolated == false`, 1 binding.
    let single_hit = SearchHit {
        item_id: f_single.clone(),
        kind: SearchKind::File,
        title: "solo_frame.jpg".into(),
        field: SearchField::Title,
        matched_as: SearchMatch::Exact,
        snippet: String::new(),
    };
    let resolved_single = catalog
        .resolve_search_hit(&single_hit, Some(&pinned_ver))
        .await
        .unwrap();
    let ResolvedSearchHit::File {
        file_id,
        file,
        work_bindings,
        isolated,
        ..
    } = resolved_single
    else {
        panic!("expected File resolution");
    };
    assert_eq!(file_id, f_single);
    assert_eq!(file.hash, single_hash);
    assert!(!isolated);
    assert_eq!(work_bindings.len(), 1);
    assert_eq!(work_bindings[0].work_id, w1);

    // 4. Multi-work File hit -> `isolated == false`, explicit 2-work disambiguation list!
    let shared_hit = SearchHit {
        item_id: f_shared.clone(),
        kind: SearchKind::File,
        title: "shared_clip.mp4".into(),
        field: SearchField::Title,
        matched_as: SearchMatch::Exact,
        snippet: String::new(),
    };
    let resolved_shared = catalog
        .resolve_search_hit(&shared_hit, Some(&pinned_ver))
        .await
        .unwrap();
    let ResolvedSearchHit::File {
        work_bindings,
        isolated,
        ..
    } = resolved_shared
    else {
        panic!("expected File resolution");
    };
    assert!(!isolated);
    let bound_ids: BTreeSet<String> = work_bindings.into_iter().map(|b| b.work_id).collect();
    assert_eq!(bound_ids, BTreeSet::from([w1, w2]));

    // 5. Orphan/isolated File hit -> `isolated == true`, 0 work bindings (previewable, not rateable!).
    let orphan_hit = SearchHit {
        item_id: f_orphan.clone(),
        kind: SearchKind::File,
        title: "loose_orphan.png".into(),
        field: SearchField::Title,
        matched_as: SearchMatch::Exact,
        snippet: String::new(),
    };
    let resolved_orphan = catalog
        .resolve_search_hit(&orphan_hit, Some(&pinned_ver))
        .await
        .unwrap();
    let ResolvedSearchHit::File {
        file,
        work_bindings,
        isolated,
        ..
    } = resolved_orphan
    else {
        panic!("expected File resolution");
    };
    assert!(isolated);
    assert!(work_bindings.is_empty());
    assert_eq!(file.hash, orphan_hash);

    // 6. Replaced/mismatched `expected_file` hash or size fails closed with `Aborted`!
    let wrong_file = ItemFile {
        hash: blake3::hash(b"different-content").to_hex().to_string(),
        size: 2048,
        media_type: "image/jpeg".into(),
    };
    assert_eq!(
        catalog
            .resolve_search_hit_checked(
                &single_hit,
                &ItemQueryScope::All,
                Some(&pinned_ver),
                Some(&wrong_file),
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );

    // 7. Revoked / out-of-scope hit fails closed with `NotFound`!
    assert_eq!(
        catalog
            .resolve_search_hit_checked(
                &single_hit,
                &ItemQueryScope::Children {
                    parent: d_empty,
                    relation: DIRECTORY_RELATION.into(),
                },
                Some(&pinned_ver),
                None,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );

    // 8. Deleted file fails with `Aborted` under stale `pinned_ver`, and `NotFound` at latest!
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(f_single.clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .resolve_search_hit(&single_hit, Some(&pinned_ver))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        catalog
            .resolve_search_hit(&single_hit, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}
