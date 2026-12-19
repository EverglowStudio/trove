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
    files::FileClient,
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
    lib.view_store().initialize().await.expect("view_store init");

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
    let lan_cfg = host.files().with_lan_files(lan_cfg).expect("with_lan_files");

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
            .expect_err("revoked grant must be denied ViewQueryService::resolve_work_members on ws-a")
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
