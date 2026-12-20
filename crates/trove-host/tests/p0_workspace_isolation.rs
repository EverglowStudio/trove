//! P0-1 reverse-case cross-workspace isolation integration contract.
//!
//! Proves that ONE `Owner` hosting Workspace A and Workspace B with distinct items,
//! files, views, and management records strictly isolates Workspace A's remote router
//! (`platform_router_for_workspace` + `ManagementService` + `PeerService` + `FileHttp`):
//! - Workspace A reads/mutations/search/view-queries/management/files succeed.
//! - Every Workspace B read or mutation via `ItemService` (`state`/`get`/`query`/`apply`/`watch`),
//!   `SearchService` (`search`/`readiness`), `ViewQueryService` (`query_view_page`/
//!   `query_saved_view_page`/`locate_view_anchor`/`resolve_work_members`), `PeerService`,
//!   and `ManagementService` is denied fail-closed (`PermissionDenied` / hidden `NotFound`).
//! - Workspace B's state, version, items, views, and jobs remain 100% unchanged.
#![cfg(unix)]

use futures::StreamExt;
use http::{Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty};
use std::{path::PathBuf, sync::Arc, time::Duration};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemQueryScope,
    ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS,
            PresentationFacts, SOURCE_PROVIDER, TimeField, VARIANT_KEY,
        },
        search::SearchRequest,
    },
    views::{CREATED_VIEW, ViewAnchor, ViewQueryClient, ViewQueryRequest, ViewSource, presets},
};
use trove_host::{
    Config, FILE_GRANT_HEADER, TroveHost, WORKSPACE_HEADER, file_grant_headers,
    issue_local_file_grant, platform_router, platform_router_for_workspace,
};
use trove_management::{
    api::{
        CatalogRelationsRequest, JobKey, JobPage, Key, ListSubscriptionsRequest,
        ManagementServiceClient, ManagementServiceExt, Mutation, RecentlyDeletedPage, Record,
        RemoteKey, Source, Submit, record,
    },
    recently_deleted::TrashScope,
    rpc as management_rpc,
};
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    files::{FileClient, FileRemote},
    items::{GetItem, ItemQuery, ItemSpaceKey, QueryItems},
    lan::{LanConfig, serve_lan_service},
    peer::{PeerScope, PeerService},
};

const WS_A: &str = "workspace-a";
const WS_B: &str = "workspace-b";
const TOKEN: &str = "p0-workspace-isolation-token-0123456789abcdef";
const DEADLINE: Duration = Duration::from_secs(15);

fn host_config(data_root: PathBuf) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root,
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(60),
                max_staging_bytes: 64 * 1024 * 1024,
            },
            log_filter: "error".into(),
        },
        routes: None,
    }
}

struct SeededWorkspace {
    work_id: String,
    file_hash: String,
    file_bytes: Vec<u8>,
    saved_view_id: String,
    source_id: String,
    job_id: String,
}

async fn seed_workspace(
    host: &Arc<TroveHost>,
    staging: &std::path::Path,
    workspace: &str,
    title: &str,
    file_name: &str,
    payload: Vec<u8>,
) -> SeededWorkspace {
    let owner = host.files().owner();
    let lib = Library::local(owner.clone(), workspace);
    lib.catalog().initialize().await.expect("catalog init");
    lib.view_store()
        .initialize()
        .await
        .expect("view_store init");

    // Stage and import one real CAS blob.
    let src_path = staging.join(format!("{workspace}-{file_name}"));
    std::fs::write(&src_path, &payload).expect("write staging blob");
    let store = host.files().files().store();
    let imported = tokio::task::spawn_blocking(move || store.import_file(&src_path))
        .await
        .expect("import join")
        .expect("import blob");

    let ts = 1_741_564_800_000i64;
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some(file_name.into()),
        ..Default::default()
    })
    .unwrap();
    let work_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), "fixture".into()),
        (TimeField::Published.property().into(), ts.into()),
    ]
    .into();
    let art_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), "fixture".into()),
        (MEDIA_KIND.into(), "image".into()),
        (MEDIA_MIME.into(), "image/jpeg".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (TimeField::LatestImport.property().into(), ts.into()),
        (PRESENTATION_FACTS.into(), pres.clone()),
    ]
    .into();

    let created = lib
        .apply(
            format!("seed-work-{workspace}"),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: title.into(),
                    properties: work_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: file_name.into(),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: file_name.into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: imported.hash.clone(),
                        size: imported.size,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a".into()),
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
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("a".into()),
                    child: ItemRef::Temp("f".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (PRESENTATION_FACTS.into(), pres),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("seed work/artifact/file")
        .created_items;

    let work_id = created["w"].clone();
    let file_id = created["f"].clone();
    owner
        .item_mark_local_ready(lib.space(), file_id)
        .await
        .expect("mark file ready");

    // Persist one saved `trove:view` Item in this workspace.
    let mut builtin_spec = presets::app_builtin_views()
        .into_iter()
        .find(|view| matches!(view.spec.source, ViewSource::Works))
        .expect("builtin Works app view")
        .spec;
    builtin_spec.name = format!("Saved View {workspace}");
    let saved_view = lib
        .view_store()
        .create(format!("seed-view-{workspace}"), None, builtin_spec, true)
        .await
        .expect("create saved view");
    let saved_view_id = saved_view.created_items[CREATED_VIEW].clone();

    // Create one Management Source and one pending Job in this workspace.
    let source_id = uuid::Uuid::now_v7().to_string();
    host.management()
        .store
        .mutate(Mutation {
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_revision: 0,
            record: Some(Record {
                revision: 0,
                value: Some(record::Value::Source(Box::new(Source {
                    id: source_id.clone(),
                    workspace_id: workspace.into(),
                    provider: "trove.isolation-fixture".into(),
                    remote_id: format!("remote:{workspace}"),
                    label: format!("Source {workspace}"),
                    entry_name: format!("entry-{workspace}"),
                    enabled: true,
                    execution_node_id: owner.identity().to_owned(),
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .expect("create management source");

    let job_id = uuid::Uuid::now_v7().to_string();
    host.management()
        .submit(Submit {
            command_id: job_id.clone(),
            source_id: source_id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .expect("submit pending job");

    SeededWorkspace {
        work_id,
        file_hash: imported.hash,
        file_bytes: payload,
        saved_view_id,
        source_id,
        job_id,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_workspace_router_enforces_cross_workspace_isolation_and_leaves_workspace_b_untouched()
 {
    let dir = tempfile::tempdir_in("/tmp").expect("tempdir");
    let root = dir.path().canonicalize().expect("canonicalize");
    let staging = root.join("staging");
    std::fs::create_dir_all(&staging).expect("staging dir");

    let host = TroveHost::initialize(host_config(root.join("host")))
        .await
        .expect("init host");
    let owner = host.files().owner();

    let ws_a = seed_workspace(
        &host,
        &staging,
        WS_A,
        "Alpha Nebula Work",
        "frame-a.jpg",
        b"alpha-workspace-payload-bytes".to_vec(),
    )
    .await;
    let ws_b = seed_workspace(
        &host,
        &staging,
        WS_B,
        "Bravo Secret Work",
        "frame-b.jpg",
        b"bravo-workspace-secret-bytes".to_vec(),
    )
    .await;

    // Warm search indices on both workspaces so SearchService hits real data on A and would hit on B if unguarded.
    let direct_a = Library::local(owner.clone(), WS_A);
    let direct_b = Library::local(owner.clone(), WS_B);
    assert_eq!(
        direct_a
            .catalog()
            .search(SearchRequest {
                text: "Alpha".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect("direct search A")
            .hits
            .len(),
        1
    );
    assert_eq!(
        direct_b
            .catalog()
            .search(SearchRequest {
                text: "Bravo".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect("direct search B")
            .hits
            .len(),
        1
    );

    // Snapshot Workspace B state/version/item BEFORE exposing Workspace A's remote router.
    let ws_b_state_before = direct_b.state().await.expect("ws-b state before");
    let ws_b_work_before = direct_b
        .get(ws_b.work_id.clone())
        .await
        .expect("ws-b work before");
    let ws_b_job_before = host
        .management()
        .job_in_workspace(&ws_b.job_id, Some(WS_B))
        .await
        .expect("ws-b job before");

    // Mount Workspace A's remote router (`platform_router_for_workspace` + `PeerService` + `ManagementService` + `FileHttp`).
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed cert");
    let cert_pem = cert.pem();
    let lan_cfg = LanConfig::from_pem(
        cert_pem.as_bytes(),
        signing_key.serialize_pem().as_bytes(),
        TOKEN,
    )
    .expect("lan config");
    let lan_cfg = host
        .files()
        .with_lan_files(lan_cfg, "trove", WS_A)
        .expect("with_lan_files");

    let router = platform_router_for_workspace(owner.clone(), WS_A, Arc::new(|_| Ok(())));
    let router = PeerService::new(
        owner.clone(),
        PeerScope {
            app_id: "trove".into(),
            workspace_id: WS_A.into(),
        },
    )
    .expect("peer service")
    .register(router);
    let trash_scope = TrashScope::library_owner(WS_A).expect("trash scope");
    let router = Arc::new(
        management_rpc::Rpc::new(host.management(), Arc::new(|_| Ok(())))
            .with_trash_scope(trash_scope)
            .with_workspace_scope(WS_A),
    )
    .register(router);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tls listener");
    let base_url = format!("https://{}", listener.local_addr().expect("local addr"));
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_lan_service(
        listener,
        weft_core::rpc::configured_service(router),
        stop.clone(),
        lan_cfg,
    ));

    let client = Client::peer(&base_url, &cert_pem, TOKEN).expect("paired peer client");
    let space_a = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WS_A.into(),
    };
    let space_b = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WS_B.into(),
    };
    let wrong_app_space = ItemSpaceKey {
        app_id: "other-app".into(),
        workspace_id: WS_A.into(),
    };

    // -------------------------------------------------------------------------
    // 1. Positive controls: Workspace A succeeds across all mounted services!
    // -------------------------------------------------------------------------
    let remote_lib_a = Library::new(client.clone(), WS_A);
    assert_eq!(
        remote_lib_a
            .get(ws_a.work_id.clone())
            .await
            .expect("ItemService::get on ws-a")
            .summary
            .title,
        "Alpha Nebula Work"
    );
    let a_query = client
        .item_query(QueryItems {
            space: space_a.clone(),
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: Vec::new(),
            },
            after: String::new(),
            limit: 16,
        })
        .await
        .expect("ItemService::query on ws-a");
    assert!(!a_query.entries.is_empty());

    let mut watch_a = client.item_watch(space_a.clone());
    let first_watch_a = tokio::time::timeout(DEADLINE, watch_a.next())
        .await
        .expect("watch-a timeout")
        .expect("watch-a stream item")
        .expect("watch-a ok");
    assert_eq!(first_watch_a.key, space_a);
    drop(watch_a);

    // Mutate Workspace A via ItemService::apply.
    remote_lib_a
        .apply(
            "remote-mutate-ws-a".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(ws_a.work_id.clone()),
                key: "trove.test_marker".into(),
                value: Some("mutated-on-a".into()),
            }],
        )
        .await
        .expect("ItemService::apply on ws-a must succeed");

    // SearchService on Workspace A.
    let search_a = remote_lib_a
        .catalog()
        .search(SearchRequest {
            text: "Alpha".into(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            after: String::new(),
            limit: 16,
        })
        .await
        .expect("SearchService::search on ws-a");
    assert_eq!(search_a.hits.len(), 1);
    let _ = remote_lib_a
        .catalog()
        .search_readiness()
        .await
        .expect("SearchService::readiness on ws-a");

    // ViewQueryService on Workspace A (`query_saved_view_page` + `resolve_work_members`).
    let vq_a = ViewQueryClient::new(client.clone(), WS_A);
    let page_a = vq_a
        .query_saved_view_page(ws_a.saved_view_id.clone(), ViewQueryRequest::default(), &[])
        .await
        .expect("ViewQueryService::query_saved_view_page on ws-a");
    assert_eq!(page_a.rows.len(), 1);
    let members_a = vq_a
        .resolve_work_members(ws_a.work_id.clone(), ItemQueryScope::All, None, None)
        .await
        .expect("ViewQueryService::resolve_work_members on ws-a");
    assert_eq!(members_a.members.len(), 1);

    // PeerService on Workspace A.
    let peer_a = client
        .peer_identity(PeerScope {
            app_id: "trove".into(),
            workspace_id: WS_A.into(),
        })
        .await
        .expect("PeerService::peer_identity on ws-a");
    assert_eq!(peer_a.workspace_id, WS_A);

    // FileService + FileHttp read of Workspace A's blob.
    let (transport, cfg) = client.connection().expect("peer connection");
    let file_client = FileClient::new(transport.clone(), cfg.clone());
    let ticket_a = file_client
        .open_read(&ws_a.file_hash, 60)
        .await
        .expect("FileService::open_read on ws-a");
    let file_uri: Uri = format!("{base_url}{}", ticket_a.path)
        .parse()
        .expect("file http uri");
    let http_client = weft_core::lan::http_client(&cert_pem).expect("tls http client");
    use connectrpc::client::ClientTransport;
    let file_resp = http_client
        .send(
            Request::get(file_uri)
                .header("if-match", &ticket_a.etag)
                .body(
                    Empty::<bytes::Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .expect("file request"),
        )
        .await
        .expect("FileHttp GET");
    assert_eq!(file_resp.status(), StatusCode::OK);
    let downloaded = file_resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    assert_eq!(downloaded.as_ref(), ws_a.file_bytes.as_slice());

    // ManagementService on Workspace A.
    let mgmt = ManagementServiceClient::new(transport, cfg);
    let jobs_a = mgmt
        .list_jobs(JobPage {
            workspace_id: Some(WS_A.into()),
            limit: 32,
            ..Default::default()
        })
        .await
        .expect("ManagementService::list_jobs on ws-a")
        .into_owned();
    assert_eq!(jobs_a.jobs.len(), 1);
    assert_eq!(jobs_a.jobs[0].command_id, ws_a.job_id);
    // Unfiltered list_jobs on Workspace A's router must STILL only return Workspace A jobs!
    let unfiltered_jobs = mgmt
        .list_jobs(JobPage {
            limit: 32,
            ..Default::default()
        })
        .await
        .expect("ManagementService::list_jobs unfiltered on ws-a router")
        .into_owned();
    assert_eq!(unfiltered_jobs.jobs.len(), 1);
    assert_eq!(unfiltered_jobs.jobs[0].command_id, ws_a.job_id);

    // -------------------------------------------------------------------------
    // 2. Mandatory P0-1 Reverse Cases: Workspace B MUST be denied (`PermissionDenied`)
    //    across ItemService, SearchService, ViewQueryService, PeerService, ManagementService!
    // -------------------------------------------------------------------------
    assert_eq!(
        client
            .item_state(space_b.clone())
            .await
            .expect_err("ItemService::state on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        client
            .item_get(GetItem {
                space: space_b.clone(),
                item_id: ws_b.work_id.clone(),
            })
            .await
            .expect_err("ItemService::get on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        client
            .item_query(QueryItems {
                space: space_b.clone(),
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                after: String::new(),
                limit: 16,
            })
            .await
            .expect_err("ItemService::query on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    let remote_lib_b = Library::new(client.clone(), WS_B);
    assert_eq!(
        remote_lib_b
            .apply(
                "forbidden-mutate-ws-b".into(),
                None,
                vec![
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(ws_b.work_id.clone()),
                        key: "trove.pwned".into(),
                        value: Some("nope".into()),
                    },
                    ItemMutation::Delete {
                        item: ItemRef::Id(ws_b.work_id.clone()),
                    },
                ],
            )
            .await
            .expect_err("ItemService::apply mutation on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    let mut watch_b = client.item_watch(space_b.clone());
    let watch_b_item = tokio::time::timeout(DEADLINE, watch_b.next())
        .await
        .expect("watch-b timeout")
        .expect("watch-b error item");
    assert_eq!(
        watch_b_item
            .expect_err("ItemService::watch on ws-b must yield PermissionDenied")
            .code,
        ErrorCode::PermissionDenied
    );
    drop(watch_b);
    assert_eq!(
        client
            .item_state(wrong_app_space)
            .await
            .expect_err("ItemService::state with wrong app_id must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        client
            .peer_identity(PeerScope {
                app_id: "trove".into(),
                workspace_id: WS_B.into(),
            })
            .await
            .expect_err("PeerService::peer_identity on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );

    // SearchService on Workspace B.
    assert_eq!(
        remote_lib_b
            .catalog()
            .search(SearchRequest {
                text: "Bravo".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect_err("SearchService::search on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        remote_lib_b
            .catalog()
            .search_readiness()
            .await
            .expect_err("SearchService::readiness on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );

    // ViewQueryService on Workspace B (`query_view_page`, `query_saved_view_page`, `locate_view_anchor`, `resolve_work_members`).
    let vq_b = ViewQueryClient::new(client.clone(), WS_B);
    let default_spec = presets::app_builtin_views()
        .into_iter()
        .find(|view| matches!(view.spec.source, ViewSource::Works))
        .expect("builtin Works spec")
        .spec;
    assert_eq!(
        vq_b.query_view_page(&default_spec, ViewQueryRequest::default(), &[])
            .await
            .expect_err("ViewQueryService::query_view_page on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        vq_b.query_saved_view_page(ws_b.saved_view_id.clone(), ViewQueryRequest::default(), &[])
            .await
            .expect_err("ViewQueryService::query_saved_view_page on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        vq_b.locate_view_anchor(
            &default_spec,
            ItemQueryScope::All,
            ViewAnchor {
                row_id: ws_b.work_id.clone(),
                last_known_keys: None,
            },
            16,
            &[],
        )
        .await
        .expect_err("ViewQueryService::locate_view_anchor on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        vq_b.resolve_work_members(ws_b.work_id.clone(), ItemQueryScope::All, None, None)
            .await
            .expect_err("ViewQueryService::resolve_work_members on ws-b must be denied")
            .code,
        ErrorCode::PermissionDenied
    );

    // ManagementService on Workspace B.
    assert_eq!(
        mgmt.list_jobs(JobPage {
            workspace_id: Some(WS_B.into()),
            limit: 32,
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::list_jobs on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.get_job(JobKey {
            command_id: ws_b.job_id.clone(),
            workspace_id: Some(WS_B.into()),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::get_job on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.get_job_progress(JobKey {
            command_id: ws_b.job_id.clone(),
            workspace_id: Some(WS_B.into()),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::get_job_progress on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.pause_job(JobKey {
            command_id: ws_b.job_id.clone(),
            workspace_id: Some(WS_B.into()),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::pause_job on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.resume_job(JobKey {
            command_id: ws_b.job_id.clone(),
            workspace_id: Some(WS_B.into()),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::resume_job on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.cancel_job(JobKey {
            command_id: ws_b.job_id.clone(),
            workspace_id: Some(WS_B.into()),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::cancel_job on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.get_job(JobKey {
            command_id: ws_b.job_id.clone(),
            workspace_id: None,
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::get_job without workspace_id must not leak ws-b job")
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        mgmt.list_subscriptions(ListSubscriptionsRequest {
            workspace_id: WS_B.into(),
            limit: 32,
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::list_subscriptions on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.list_recently_deleted(RecentlyDeletedPage {
            workspace_id: WS_B.into(),
            limit: 32,
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::list_recently_deleted on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.list_catalog_relations(CatalogRelationsRequest {
            workspace: WS_B.into(),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::list_catalog_relations on ws-b must be denied")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.get(Key {
            kind: "source".into(),
            id: ws_b.source_id.clone(),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::get on ws-b source must fail")
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        mgmt.lookup_remote(RemoteKey {
            kind: "source".into(),
            provider: "trove.isolation-fixture".into(),
            workspace_id: WS_B.into(),
            remote_id: format!("remote:{WS_B}"),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::lookup_remote on ws-b must fail")
        .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        mgmt.mutate(Mutation {
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_revision: 0,
            record: Some(Record {
                revision: 0,
                value: Some(record::Value::Source(Box::new(Source {
                    id: uuid::Uuid::now_v7().to_string(),
                    workspace_id: WS_B.into(),
                    provider: "trove.isolation-fixture".into(),
                    remote_id: "remote:injected".into(),
                    label: "Injected".into(),
                    entry_name: "injected".into(),
                    enabled: true,
                    execution_node_id: owner.identity().to_owned(),
                    ..Default::default()
                }))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .expect_err("ManagementService::mutate creating ws-b source must be denied")
        .code,
        ErrorCode::PermissionDenied
    );

    // -------------------------------------------------------------------------
    // 3. Verify Workspace B's state, version, items, and jobs are 100% UNCHANGED!
    // -------------------------------------------------------------------------
    let ws_b_state_after = direct_b.state().await.expect("ws-b state after");
    assert_eq!(ws_b_state_after, ws_b_state_before);
    let ws_b_work_after = direct_b
        .get(ws_b.work_id.clone())
        .await
        .expect("ws-b work after");
    assert_eq!(ws_b_work_after, ws_b_work_before);
    let ws_b_job_after = host
        .management()
        .job_in_workspace(&ws_b.job_id, Some(WS_B))
        .await
        .expect("ws-b job after");
    assert_eq!(ws_b_job_after.state, ws_b_job_before.state);
    assert_eq!(ws_b_job_after.revision, ws_b_job_before.revision);

    // -------------------------------------------------------------------------
    // 4. Verify unscoped remote `platform_router(owner, false, ...)` fails closed!
    // -------------------------------------------------------------------------
    let unscoped_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind unscoped tls listener");
    let unscoped_url = format!("https://{}", unscoped_listener.local_addr().unwrap());
    let unscoped_lan = LanConfig::from_pem(
        cert_pem.as_bytes(),
        signing_key.serialize_pem().as_bytes(),
        TOKEN,
    )
    .expect("unscoped lan config");
    let unscoped_stop = CancellationToken::new();
    let unscoped_server = tokio::spawn(serve_lan_service(
        unscoped_listener,
        weft_core::rpc::configured_service(platform_router(
            owner.clone(),
            false,
            Arc::new(|_| Ok(())),
        )),
        unscoped_stop.clone(),
        unscoped_lan,
    ));
    let unscoped_client = Client::peer(&unscoped_url, &cert_pem, TOKEN).expect("unscoped client");
    assert_eq!(
        unscoped_client
            .item_state(space_a)
            .await
            .expect_err("unscoped remote platform_router must fail closed on ws-a")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        unscoped_client
            .item_state(space_b)
            .await
            .expect_err("unscoped remote platform_router must fail closed on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );

    unscoped_client.close().await;
    unscoped_stop.cancel();
    let _ = unscoped_server.await;
    client.close().await;
    stop.cancel();
    let _ = server.await;
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_platform_uds_grant_and_revocation_enforced_across_item_search_and_view_query_services()
 {
    let dir = tempfile::tempdir_in("/tmp").expect("tempdir");
    let root = dir.path().canonicalize().expect("canonicalize");
    let staging = root.join("staging");
    std::fs::create_dir_all(&staging).expect("staging dir");

    let host = TroveHost::initialize(host_config(root.join("host")))
        .await
        .expect("init host");
    let owner = host.files().owner();

    let ws_a = seed_workspace(
        &host,
        &staging,
        WS_A,
        "Alpha UDS Work",
        "uds-a.jpg",
        b"alpha-uds-bytes".to_vec(),
    )
    .await;
    let ws_b = seed_workspace(
        &host,
        &staging,
        WS_B,
        "Bravo UDS Secret",
        "uds-b.jpg",
        b"bravo-uds-bytes".to_vec(),
    )
    .await;

    let direct_a = Library::local(owner.clone(), WS_A);
    let direct_b = Library::local(owner.clone(), WS_B);
    assert_eq!(
        direct_a
            .catalog()
            .search(SearchRequest {
                text: "Alpha".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect("warm search A")
            .hits
            .len(),
        1
    );
    assert_eq!(
        direct_b
            .catalog()
            .search(SearchRequest {
                text: "Bravo".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect("warm search B")
            .hits
            .len(),
        1
    );

    let endpoints = host.listen().expect("listen local UDS");
    let platform_sock = endpoints.platform.to_str().expect("platform sock utf8");
    let grant_a = issue_local_file_grant(&endpoints.management, WS_A)
        .await
        .expect("issue local grant for ws-a");

    let works_spec = presets::app_builtin_views()
        .into_iter()
        .find(|view| matches!(view.spec.source, ViewSource::Works))
        .expect("builtin Works spec")
        .spec;

    // 1. Client with ws-a file grant + x-trove-workspace header.
    let grant_headers = file_grant_headers(WS_A, &grant_a).expect("build grant headers");
    let grant_client =
        Client::unix_with_headers(platform_sock, grant_headers).expect("grant client");
    let grant_lib_a = Library::new(grant_client.clone(), WS_A);
    let grant_lib_b = Library::new(grant_client.clone(), WS_B);
    let grant_vq_a = ViewQueryClient::new(grant_client.clone(), WS_A);
    let grant_vq_b = ViewQueryClient::new(grant_client.clone(), WS_B);

    // Workspace A succeeds across ItemService, SearchService, and ViewQueryService.
    assert!(grant_lib_a.state().await.is_ok());
    assert_eq!(
        grant_lib_a
            .catalog()
            .search(SearchRequest {
                text: "Alpha".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect("grant client search on ws-a")
            .hits
            .len(),
        1
    );
    assert!(grant_lib_a.catalog().search_readiness().await.is_ok());
    assert_eq!(
        grant_vq_a
            .query_view_page(&works_spec, ViewQueryRequest::default(), &[])
            .await
            .expect("grant client query_view_page on ws-a")
            .rows
            .len(),
        1
    );
    assert_eq!(
        grant_vq_a
            .query_saved_view_page(ws_a.saved_view_id.clone(), ViewQueryRequest::default(), &[])
            .await
            .expect("grant client query_saved_view_page on ws-a")
            .rows
            .len(),
        1
    );
    assert_eq!(
        grant_vq_a
            .resolve_work_members(ws_a.work_id.clone(), ItemQueryScope::All, None, None)
            .await
            .expect("grant client resolve_work_members on ws-a")
            .members
            .len(),
        1
    );

    // Workspace B MUST be denied (`PermissionDenied`) with ws-a's grant across ALL query services!
    assert_eq!(
        grant_lib_b
            .state()
            .await
            .expect_err("ws-a grant must be denied ItemService on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_lib_b
            .catalog()
            .search(SearchRequest {
                text: "Bravo".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect_err("ws-a grant must be denied SearchService::search on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_lib_b
            .catalog()
            .search_readiness()
            .await
            .expect_err("ws-a grant must be denied SearchService::readiness on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_b
            .query_view_page(&works_spec, ViewQueryRequest::default(), &[])
            .await
            .expect_err("ws-a grant must be denied ViewQueryService::query_view_page on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_b
            .query_saved_view_page(ws_b.saved_view_id.clone(), ViewQueryRequest::default(), &[])
            .await
            .expect_err("ws-a grant must be denied ViewQueryService::query_saved_view_page on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_b
            .locate_view_anchor(
                &works_spec,
                ItemQueryScope::All,
                ViewAnchor {
                    row_id: ws_b.work_id.clone(),
                    last_known_keys: None,
                },
                16,
                &[],
            )
            .await
            .expect_err("ws-a grant must be denied ViewQueryService::locate_view_anchor on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_b
            .resolve_work_members(ws_b.work_id.clone(), ItemQueryScope::All, None, None)
            .await
            .expect_err("ws-a grant must be denied ViewQueryService::resolve_work_members on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );

    // 2. Client carrying ONLY `x-trove-file-grant` (no `x-trove-workspace`) MUST STILL be denied on ws-b.
    let grant_only_client = Client::unix_with_headers(
        platform_sock,
        vec![(
            http::HeaderName::from_static(FILE_GRANT_HEADER),
            http::HeaderValue::from_str(&grant_a).expect("grant header"),
        )],
    )
    .expect("grant-only client");
    assert_eq!(
        Library::new(grant_only_client.clone(), WS_B)
            .catalog()
            .search(SearchRequest {
                text: "Bravo".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect_err("grant-only client must be denied SearchService on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        ViewQueryClient::new(grant_only_client.clone(), WS_B)
            .query_view_page(&works_spec, ViewQueryRequest::default(), &[])
            .await
            .expect_err("grant-only client must be denied ViewQueryService on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );

    // 3. Client carrying ONLY `x-trove-workspace: workspace-a` MUST be denied on ws-b.
    let ws_header_client = Client::unix_with_headers(
        platform_sock,
        vec![(
            http::HeaderName::from_static(WORKSPACE_HEADER),
            http::HeaderValue::from_static(WS_A),
        )],
    )
    .expect("workspace-header client");
    assert_eq!(
        Library::new(ws_header_client.clone(), WS_B)
            .catalog()
            .search_readiness()
            .await
            .expect_err("x-trove-workspace=ws-a must be denied SearchService on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        ViewQueryClient::new(ws_header_client.clone(), WS_B)
            .resolve_work_members(ws_b.work_id.clone(), ItemQueryScope::All, None, None)
            .await
            .expect_err("x-trove-workspace=ws-a must be denied ViewQueryService on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );

    // 4. Live grant revocation MUST immediately deny Workspace A across ItemService, SearchService, and ViewQueryService!
    assert!(host.revoke_file_grant(&grant_a));
    assert_eq!(
        grant_lib_a
            .state()
            .await
            .expect_err("revoked grant must be denied ItemService on ws-a")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_lib_a
            .catalog()
            .search(SearchRequest {
                text: "Alpha".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect_err("revoked grant must be denied SearchService::search on ws-a")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_lib_a
            .catalog()
            .search_readiness()
            .await
            .expect_err("revoked grant must be denied SearchService::readiness on ws-a")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_a
            .query_view_page(&works_spec, ViewQueryRequest::default(), &[])
            .await
            .expect_err("revoked grant must be denied ViewQueryService::query_view_page on ws-a")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_a
            .locate_view_anchor(
                &works_spec,
                ItemQueryScope::All,
                ViewAnchor {
                    row_id: ws_a.work_id.clone(),
                    last_known_keys: None,
                },
                16,
                &[],
            )
            .await
            .expect_err("revoked grant must be denied ViewQueryService::locate_view_anchor on ws-a")
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        grant_vq_a
            .resolve_work_members(ws_a.work_id.clone(), ItemQueryScope::All, None, None)
            .await
            .expect_err(
                "revoked grant must be denied ViewQueryService::resolve_work_members on ws-a"
            )
            .code,
        ErrorCode::PermissionDenied
    );

    // 5. Direct local admin UDS client (no grant/workspace headers) continues working on both workspaces.
    let admin_client = Client::unix(platform_sock).expect("admin client");
    assert_eq!(
        Library::new(admin_client.clone(), WS_A)
            .catalog()
            .search(SearchRequest {
                text: "Alpha".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 16,
            })
            .await
            .expect("admin search on ws-a")
            .hits
            .len(),
        1
    );
    assert_eq!(
        ViewQueryClient::new(admin_client.clone(), WS_B)
            .query_view_page(&works_spec, ViewQueryRequest::default(), &[])
            .await
            .expect("admin view query on ws-b")
            .rows
            .len(),
        1
    );

    admin_client.close().await;
    ws_header_client.close().await;
    grant_only_client.close().await;
    grant_client.close().await;
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");
}

async fn send_tls_file_http(
    http: &connectrpc::client::HttpClient,
    base_url: &str,
    method: http::Method,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, bytes::Bytes) {
    use connectrpc::client::ClientTransport;
    let uri: Uri = format!("{base_url}{path}").parse().expect("valid uri");
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder
        .body(
            Empty::<bytes::Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("build http request");
    let resp = http.send(req).await.expect("send file http request");
    let status = resp.status();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect response body")
        .to_bytes();
    (status, body)
}

async fn send_uds_file_http(
    client: &Client,
    method: http::Method,
    path: &str,
) -> (StatusCode, bytes::Bytes) {
    use connectrpc::client::ClientTransport;
    let (transport, config) = client.connection().expect("UDS connection");
    let base = config.base_uri();
    let uri = Uri::builder()
        .scheme(base.scheme().cloned().expect("scheme"))
        .authority(base.authority().cloned().expect("authority"))
        .path_and_query(path)
        .build()
        .expect("uds file uri");
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .body(
            Empty::<bytes::Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("uds http request");
    *req.headers_mut() = config.default_headers().clone();
    let resp = transport.send(req).await.expect("send uds file http");
    let status = resp.status();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect uds response body")
        .to_bytes();
    (status, body)
}

async fn assert_file_service_denied(files: &FileClient, hash: &str, label: &str) {
    use weft_core::files::FileError;
    let err = files
        .manifest(hash)
        .await
        .expect_err(&format!("{label}: manifest must be denied"));
    assert!(
        matches!(err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{label}: expected PermissionDenied on manifest, got {err:?}"
    );
    let err = files
        .manifest_page(hash, 0)
        .await
        .expect_err(&format!("{label}: manifest_page must be denied"));
    assert!(
        matches!(err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{label}: expected PermissionDenied on manifest_page, got {err:?}"
    );
    let err = files
        .chunk(hash, 0)
        .await
        .expect_err(&format!("{label}: chunk must be denied"));
    assert!(
        matches!(err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{label}: expected PermissionDenied on chunk, got {err:?}"
    );
    let err = files
        .open_read(hash, 60)
        .await
        .err()
        .unwrap_or_else(|| panic!("{label}: open_read must be denied"));
    assert!(
        matches!(err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "{label}: expected PermissionDenied on open_read, got {err:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nas_dual_workspace_shared_cas_revocation_and_unused_ticket_non_revival() {
    use weft_core::lan::{AccessConfig, serve_ssh_loopback_service};

    let dir = tempfile::tempdir_in("/tmp").expect("tempdir");
    let root = dir.path().canonicalize().expect("canonicalize");
    let host = TroveHost::initialize(host_config(root.join("host")))
        .await
        .expect("init host");
    let owner = host.files().owner();
    let file_store = host.files().files().store();

    // Multi-chunk shared CAS blob bound in BOTH Workspace A and Workspace B.
    let shared_bytes: Vec<u8> = (0..(weft_core::files::CHUNK_SIZE + 513))
        .map(|n| (n % 251) as u8)
        .collect();
    let src_path = root.join("shared.bin");
    std::fs::write(&src_path, &shared_bytes).expect("write shared blob");
    let shared_store = file_store.clone();
    let shared_manifest = tokio::task::spawn_blocking(move || shared_store.import_file(&src_path))
        .await
        .expect("import join")
        .expect("import shared blob");

    let bind_file = |workspace: &'static str, cmd: &'static str, title: &'static str| {
        let owner = owner.clone();
        let manifest = shared_manifest.clone();
        async move {
            let lib = Library::local(owner.clone(), workspace);
            let created = lib
                .apply(
                    cmd.into(),
                    None,
                    vec![ItemMutation::Create {
                        temp_id: "f".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: title.into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: manifest.hash,
                            size: manifest.size,
                            media_type: "application/octet-stream".into(),
                        }),
                    }],
                )
                .await
                .expect("create file item")
                .created_items;
            let file_id = created["f"].clone();
            owner
                .item_mark_local_ready(lib.space(), file_id.clone())
                .await
                .expect("mark file ready");
            file_id
        }
    };

    let item_a_id = bind_file(WS_A, "bind-shared-a", "shared-a.bin").await;
    let _item_b_id = bind_file(WS_B, "bind-shared-b", "shared-b.bin").await;

    // Serve Workspace A and Workspace B over real NAS-style `serve_lan_service` using `with_workspace_files`,
    // plus Workspace A over authenticated SSH-loopback (`AccessConfig::with_workspace_files`).
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed cert");
    let cert_pem = cert.pem();
    let key_pem = signing_key.serialize_pem();
    let token_a = "nas-shared-cas-workspace-a-token-0123456789abcdef";
    let token_b = "nas-shared-cas-workspace-b-token-0123456789abcdef";

    let lan_a = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), token_a)
        .expect("lan_a")
        .with_workspace_files(file_store.clone(), owner.clone(), "trove", WS_A);
    let lan_b = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), token_b)
        .expect("lan_b")
        .with_workspace_files(file_store.clone(), owner.clone(), "trove", WS_B);
    let loopback_a = AccessConfig::new(token_a)
        .expect("loopback_a")
        .with_workspace_files(file_store.clone(), owner.clone(), "trove", WS_A);

    let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_a = format!("https://{}", listener_a.local_addr().unwrap());
    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_b = format!("https://{}", listener_b.local_addr().unwrap());
    let listener_loop = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url_loop = format!("http://{}", listener_loop.local_addr().unwrap());

    let stop = CancellationToken::new();
    let server_a = tokio::spawn(serve_lan_service(
        listener_a,
        weft_core::rpc::configured_service(platform_router_for_workspace(
            owner.clone(),
            WS_A,
            Arc::new(|_| Ok(())),
        )),
        stop.clone(),
        lan_a,
    ));
    let server_b = tokio::spawn(serve_lan_service(
        listener_b,
        weft_core::rpc::configured_service(platform_router_for_workspace(
            owner.clone(),
            WS_B,
            Arc::new(|_| Ok(())),
        )),
        stop.clone(),
        lan_b,
    ));
    let server_loop = tokio::spawn(serve_ssh_loopback_service(
        listener_loop,
        weft_core::rpc::configured_service(platform_router_for_workspace(
            owner.clone(),
            WS_A,
            Arc::new(|_| Ok(())),
        )),
        stop.clone(),
        loopback_a,
    ));

    let client_a = Client::peer(&url_a, &cert_pem, token_a).expect("client_a");
    let (ta, ca) = client_a.connection().unwrap();
    let files_a = FileClient::new(ta, ca);
    let client_b = Client::peer(&url_b, &cert_pem, token_b).expect("client_b");
    let (tb, cb) = client_b.connection().unwrap();
    let files_b = FileClient::new(tb, cb);
    let client_loop = Client::authenticated_loopback(&url_loop, token_a).expect("client_loop");
    let (tl, cl) = client_loop.connection().unwrap();
    let files_loop = FileClient::new(tl, cl);

    let tls_http = weft_core::lan::http_client(&cert_pem).expect("tls http client");
    let plain_http = connectrpc::client::HttpClient::plaintext();

    // 1. Positive controls on Workspace A (TLS + SSH-loopback) and Workspace B (TLS).
    assert_eq!(
        files_a.manifest(&shared_manifest.hash).await.unwrap(),
        shared_manifest
    );
    assert_eq!(
        files_a.chunk(&shared_manifest.hash, 0).await.unwrap(),
        shared_bytes[..weft_core::files::CHUNK_SIZE]
    );
    let t_a = files_a.open_read(&shared_manifest.hash, 120).await.unwrap();
    let t_a_unused = files_a.open_read(&shared_manifest.hash, 120).await.unwrap();
    let t_loop = files_loop
        .open_read(&shared_manifest.hash, 120)
        .await
        .unwrap();
    let t_loop_unused = files_loop
        .open_read(&shared_manifest.hash, 120)
        .await
        .unwrap();

    let (status, body) =
        send_tls_file_http(&tls_http, &url_a, http::Method::GET, &t_a.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    let (status, _) =
        send_tls_file_http(&tls_http, &url_a, http::Method::HEAD, &t_a.path, &[]).await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) =
        send_tls_file_http(&plain_http, &url_loop, http::Method::GET, &t_loop.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());

    assert_eq!(
        files_b.manifest(&shared_manifest.hash).await.unwrap(),
        shared_manifest
    );
    let t_b = files_b.open_read(&shared_manifest.hash, 120).await.unwrap();
    let (status, body) =
        send_tls_file_http(&tls_http, &url_b, http::Method::GET, &t_b.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());

    // 2. Delete Workspace A's binding while Workspace B retains the exact same CAS blob!
    Library::local(owner.clone(), WS_A)
        .apply(
            "revoke-shared-a".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(item_a_id),
            }],
        )
        .await
        .expect("delete ws-a file item");

    // Workspace A (both TLS and SSH-loopback) immediately fails closed on FileService and old tickets!
    assert_file_service_denied(&files_a, &shared_manifest.hash, "ws-a TLS after delete").await;
    assert_file_service_denied(
        &files_loop,
        &shared_manifest.hash,
        "ws-a SSH-loopback after delete",
    )
    .await;
    assert_eq!(
        send_tls_file_http(&tls_http, &url_a, http::Method::GET, &t_a.path, &[])
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_tls_file_http(&tls_http, &url_a, http::Method::HEAD, &t_a.path, &[])
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_tls_file_http(&plain_http, &url_loop, http::Method::GET, &t_loop.path, &[])
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_tls_file_http(
            &plain_http,
            &url_loop,
            http::Method::HEAD,
            &t_loop.path,
            &[]
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    // Workspace B STILL reads the exact same CAS blob cleanly via FileService AND FileHttp!
    assert_eq!(
        files_b.manifest(&shared_manifest.hash).await.unwrap(),
        shared_manifest
    );
    let (status, body) =
        send_tls_file_http(&tls_http, &url_b, http::Method::GET, &t_b.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());
    let (status, _) =
        send_tls_file_http(&tls_http, &url_b, http::Method::HEAD, &t_b.path, &[]).await;
    assert_eq!(status, StatusCode::OK);

    // 3. Re-bind the exact same CAS blob in Workspace A -> previously unused revoked tickets
    //    MUST NOT revive (durable revocation epoch), while freshly minted tickets work!
    let _rebound_a = bind_file(WS_A, "rebind-shared-a", "shared-a-rebound.bin").await;
    assert_eq!(
        send_tls_file_http(&tls_http, &url_a, http::Method::GET, &t_a_unused.path, &[])
            .await
            .0,
        StatusCode::FORBIDDEN,
        "unused revoked TLS ticket must never revive after re-bind"
    );
    assert_eq!(
        send_tls_file_http(&tls_http, &url_a, http::Method::HEAD, &t_a_unused.path, &[])
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_tls_file_http(
            &plain_http,
            &url_loop,
            http::Method::GET,
            &t_loop_unused.path,
            &[]
        )
        .await
        .0,
        StatusCode::FORBIDDEN,
        "unused revoked SSH-loopback ticket must never revive after re-bind"
    );

    let t_a_fresh = files_a.open_read(&shared_manifest.hash, 120).await.unwrap();
    let (status, body) =
        send_tls_file_http(&tls_http, &url_a, http::Method::GET, &t_a_fresh.path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), shared_bytes.as_slice());

    client_a.close().await;
    client_b.close().await;
    client_loop.close().await;
    stop.cancel();
    let _ = server_a.await;
    let _ = server_b.await;
    let _ = server_loop.await;
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn derived_preview_revocation_and_unused_ticket_non_revival_over_nas_lan_and_local_uds() {
    let dir = tempfile::tempdir_in("/tmp").expect("tempdir");
    let root = dir.path().canonicalize().expect("canonicalize");
    let host = TroveHost::initialize(host_config(root.join("host")))
        .await
        .expect("init host");
    let owner = host.files().owner();
    let file_store = host.files().files().store();

    let src_bytes = b"original-source-photo-payload".to_vec();
    let prev_bytes = b"derived-preview-webp-payload".to_vec();
    let src_path = root.join("orig.jpg");
    let prev_path = root.join("preview.webp");
    std::fs::write(&src_path, &src_bytes).unwrap();
    std::fs::write(&prev_path, &prev_bytes).unwrap();

    let store_import = file_store.clone();
    let (src_manifest, prev_manifest) = tokio::task::spawn_blocking(move || {
        (
            store_import.import_file(&src_path).unwrap(),
            store_import.import_file(&prev_path).unwrap(),
        )
    })
    .await
    .unwrap();

    let lib_a = Library::local(owner.clone(), WS_A);
    let created = lib_a
        .apply(
            "seed-source-and-preview".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "src".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "orig.jpg".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: src_manifest.hash.clone(),
                        size: src_manifest.size,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "prev".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "preview.webp".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: prev_manifest.hash.clone(),
                        size: prev_manifest.size,
                        media_type: "image/webp".into(),
                    }),
                },
            ],
        )
        .await
        .unwrap()
        .created_items;
    let src_item_id = created["src"].clone();
    let prev_item_id = created["prev"].clone();
    owner
        .item_mark_local_ready(lib_a.space(), src_item_id.clone())
        .await
        .unwrap();
    owner
        .item_mark_local_ready(lib_a.space(), prev_item_id.clone())
        .await
        .unwrap();

    // Link derived preview item -> source item hash/size in weft_publication_scope/object
    // matching production `weft.media-derive` lineage metadata.
    let canonical_id = serde_json::json!({
        "source": { "hash": src_manifest.hash, "size": src_manifest.size }
    })
    .to_string();
    let prev_id_copy = prev_item_id.clone();
    let prev_hash_copy = prev_manifest.hash.clone();
    owner
        .storage_write(move |st| {
            Box::pin(async move {
                use weft_core::service::Owner;
                use weft_storage::sea_orm::{ConnectionTrait, Statement, Value};
                let conn = st.connection();
                let backend = conn.get_database_backend();
                conn.execute_raw(Statement::from_sql_and_values(
                    backend,
                    "INSERT INTO weft_publication_scope
                     (namespace, publication_scope, plugin_id, target_node, app_id, workspace_id)
                     VALUES (?, ?, ?, ?, ?, ?)",
                    [
                        Value::from("weft.media-derive"),
                        Value::from("derive-scope-a"),
                        Value::from("weft.media-derive"),
                        Value::from("node-nas"),
                        Value::from("trove"),
                        Value::from(WS_A),
                    ],
                ))
                .await
                .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                conn.execute_raw(Statement::from_sql_and_values(
                    backend,
                    "INSERT INTO weft_publication_object
                     (namespace, publication_scope, target_key, canonical_id, item_id, revision, source_version, kind, file, file_hash, baseline)
                     VALUES (?, ?, ?, ?, ?, 1, 'v1', 'file', NULL, ?, X'00')",
                    [
                        Value::from("weft.media-derive"),
                        Value::from("derive-scope-a"),
                        Value::from("derived-preview-key"),
                        Value::from(canonical_id),
                        Value::from(prev_id_copy),
                        Value::from(prev_hash_copy),
                    ],
                ))
                .await
                .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                Ok(())
            })
        })
        .await
        .expect("record derived preview lineage");

    // Start BOTH NAS-style LAN TLS listener AND local daemon UDS listener on the same host!
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert_pem = cert.pem();
    let lan_cfg = LanConfig::from_pem(
        cert_pem.as_bytes(),
        signing_key.serialize_pem().as_bytes(),
        TOKEN,
    )
    .unwrap()
    .with_workspace_files(file_store.clone(), owner.clone(), "trove", WS_A);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("https://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_lan_service(
        listener,
        weft_core::rpc::configured_service(platform_router_for_workspace(
            owner.clone(),
            WS_A,
            Arc::new(|_| Ok(())),
        )),
        stop.clone(),
        lan_cfg,
    ));

    let endpoints = host.listen().expect("listen local daemon UDS");
    let grant_a = issue_local_file_grant(&endpoints.management, WS_A)
        .await
        .expect("issue local file grant");
    let uds_client = Client::unix_with_headers(
        endpoints.platform.to_str().unwrap(),
        file_grant_headers(WS_A, &grant_a).unwrap(),
    )
    .expect("uds client");
    let (tu, cu) = uds_client.connection().unwrap();
    let uds_files = FileClient::new(tu, cu);

    let lan_client = Client::peer(&base_url, &cert_pem, TOKEN).unwrap();
    let (tl, cl) = lan_client.connection().unwrap();
    let lan_files = FileClient::new(tl, cl);
    let tls_http = weft_core::lan::http_client(&cert_pem).unwrap();

    // 1. Positive controls: BOTH NAS LAN and local UDS serve the derived preview while source is live.
    let lan_prev_used = lan_files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let lan_prev_unused = lan_files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let uds_prev_used = uds_files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let uds_prev_unused = uds_files.open_read(&prev_manifest.hash, 120).await.unwrap();

    let (status, body) = send_tls_file_http(
        &tls_http,
        &base_url,
        http::Method::GET,
        &lan_prev_used.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());

    let (status, body) =
        send_uds_file_http(&uds_client, http::Method::GET, &uds_prev_used.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());

    // 2. Delete ONLY the original source Item (leaving the derived preview File Item untouched!).
    //    BOTH NAS LAN and local daemon UDS must immediately deny the derived preview hash AND revoke tickets!
    lib_a
        .apply(
            "delete-original-source".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(src_item_id),
            }],
        )
        .await
        .expect("delete source item");

    assert_file_service_denied(
        &lan_files,
        &prev_manifest.hash,
        "LAN derived preview after source delete",
    )
    .await;
    assert_file_service_denied(
        &uds_files,
        &prev_manifest.hash,
        "UDS derived preview after source delete",
    )
    .await;
    assert_eq!(
        send_tls_file_http(
            &tls_http,
            &base_url,
            http::Method::GET,
            &lan_prev_used.path,
            &[],
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_tls_file_http(
            &tls_http,
            &base_url,
            http::Method::HEAD,
            &lan_prev_used.path,
            &[],
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_uds_file_http(&uds_client, http::Method::GET, &uds_prev_used.path)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_uds_file_http(&uds_client, http::Method::HEAD, &uds_prev_used.path)
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    // 3. Re-bind the source Item in Workspace A -> previously unused preview tickets on BOTH LAN and UDS
    //    MUST remain permanently revoked (non-revival), while fresh preview tickets succeed!
    let rebound = lib_a
        .apply(
            "rebind-original-source".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "src2".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "orig-rebound.jpg".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: src_manifest.hash.clone(),
                    size: src_manifest.size,
                    media_type: "image/jpeg".into(),
                }),
            }],
        )
        .await
        .unwrap()
        .created_items;
    owner
        .item_mark_local_ready(lib_a.space(), rebound["src2"].clone())
        .await
        .unwrap();

    assert_eq!(
        send_tls_file_http(
            &tls_http,
            &base_url,
            http::Method::GET,
            &lan_prev_unused.path,
            &[],
        )
        .await
        .0,
        StatusCode::FORBIDDEN,
        "unused revoked LAN derived preview ticket must not revive"
    );
    assert_eq!(
        send_uds_file_http(&uds_client, http::Method::GET, &uds_prev_unused.path)
            .await
            .0,
        StatusCode::FORBIDDEN,
        "unused revoked UDS derived preview ticket must not revive"
    );

    let lan_prev_fresh = lan_files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let uds_prev_fresh = uds_files.open_read(&prev_manifest.hash, 120).await.unwrap();
    let (status, body) = send_tls_file_http(
        &tls_http,
        &base_url,
        http::Method::GET,
        &lan_prev_fresh.path,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());
    let (status, body) =
        send_uds_file_http(&uds_client, http::Method::GET, &uds_prev_fresh.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), prev_bytes.as_slice());

    lan_client.close().await;
    uds_client.close().await;
    stop.cancel();
    let _ = server.await;
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_uds_file_grant_revocation_immediately_frees_full_ticket_quota() {
    use weft_core::{file_http::MAX_READ_TICKETS, files::FileError};

    let dir = tempfile::tempdir_in("/tmp").expect("tempdir");
    let root = dir.path().canonicalize().expect("canonicalize");
    let staging = root.join("staging");
    std::fs::create_dir_all(&staging).expect("staging dir");

    let host = TroveHost::initialize(host_config(root.join("host")))
        .await
        .expect("init host");

    let ws_a = seed_workspace(
        &host,
        &staging,
        WS_A,
        "Quota Work A",
        "quota-a.jpg",
        b"quota-workspace-a-payload".to_vec(),
    )
    .await;
    let ws_b = seed_workspace(
        &host,
        &staging,
        WS_B,
        "Quota Work B",
        "quota-b.jpg",
        b"quota-workspace-b-payload".to_vec(),
    )
    .await;

    let endpoints = host.listen().expect("listen local daemon UDS");
    let platform_sock = endpoints.platform.to_str().expect("platform sock utf8");

    let grant_a1 = issue_local_file_grant(&endpoints.management, WS_A)
        .await
        .expect("issue grant_a1");
    let grant_b = issue_local_file_grant(&endpoints.management, WS_B)
        .await
        .expect("issue grant_b");

    let client_a1 =
        Client::unix_with_headers(platform_sock, file_grant_headers(WS_A, &grant_a1).unwrap())
            .expect("client_a1");
    let (ta1, ca1) = client_a1.connection().unwrap();
    let files_a1 = FileClient::new(ta1, ca1);

    let client_b =
        Client::unix_with_headers(platform_sock, file_grant_headers(WS_B, &grant_b).unwrap())
            .expect("client_b");
    let (tb, cb) = client_b.connection().unwrap();
    let files_b = FileClient::new(tb, cb);

    // 1. Exhaust ALL 1,024 FileHttp ticket slots under Workspace A's grant without accessing any!
    for i in 0..MAX_READ_TICKETS {
        files_a1
            .open_read(&ws_a.file_hash, 300)
            .await
            .unwrap_or_else(|e| panic!("expected ticket #{i} under grant_a1 to succeed: {e:?}"));
    }

    // Confirm the 1,024-ticket quota is genuinely saturated (ticket #1,025 under WS_B fails Busy).
    let saturated = files_b
        .open_read(&ws_b.file_hash, 300)
        .await
        .err()
        .expect("ticket #1025 must fail while 1024 tickets are held");
    assert!(
        matches!(saturated, FileError::Busy)
            || matches!(
                saturated,
                FileError::Remote(ref e) if e.code == ErrorCode::ResourceExhausted
            ),
        "expected ResourceExhausted/Busy at full quota, got {saturated:?}"
    );

    // 2. Revoke grant_a1 WITHOUT touching any of the 1,024 unused tickets:
    //    ALL 1,024 composite-scoped tickets must be evicted from FileHttp immediately!
    assert!(host.revoke_file_grant(&grant_a1));

    let ticket_b = files_b
        .open_read(&ws_b.file_hash, 300)
        .await
        .expect("WS_B must immediately issue a ticket after revoking grant_a1");
    let (status, body) = send_uds_file_http(&client_b, http::Method::GET, &ticket_b.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), ws_b.file_bytes.as_slice());

    // 3. Verify bulk workspace revocation (`revoke_file_workspace`) also immediately frees
    //    the entire remaining quota AND returns the exact revoked grant count (1, not 1024).
    let grant_a2 = issue_local_file_grant(&endpoints.management, WS_A)
        .await
        .expect("issue grant_a2");
    let client_a2 =
        Client::unix_with_headers(platform_sock, file_grant_headers(WS_A, &grant_a2).unwrap())
            .expect("client_a2");
    let (ta2, ca2) = client_a2.connection().unwrap();
    let files_a2 = FileClient::new(ta2, ca2);

    // Fill the remaining 1,023 slots (since `ticket_b` occupies 1 slot).
    for i in 0..(MAX_READ_TICKETS - 1) {
        files_a2
            .open_read(&ws_a.file_hash, 300)
            .await
            .unwrap_or_else(|e| panic!("expected ticket #{i} under grant_a2 to succeed: {e:?}"));
    }
    assert!(
        files_b.open_read(&ws_b.file_hash, 300).await.is_err(),
        "quota must be saturated again before revoke_file_workspace"
    );

    assert_eq!(
        host.revoke_file_workspace(WS_A),
        1,
        "revoke_file_workspace must return exact number of revoked grants"
    );
    let ticket_b2 = files_b
        .open_read(&ws_b.file_hash, 300)
        .await
        .expect("WS_B must immediately issue a ticket after revoke_file_workspace(WS_A)");
    let (status, body) = send_uds_file_http(&client_b, http::Method::GET, &ticket_b2.path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), ws_b.file_bytes.as_slice());

    client_a1.close().await;
    client_a2.close().await;
    client_b.close().await;
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");
}
