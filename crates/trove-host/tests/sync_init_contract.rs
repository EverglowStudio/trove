#![cfg(unix)]
#![forbid(unsafe_code)]

use std::{
    fs, io::Write, net::SocketAddr, os::unix::fs::OpenOptionsExt, path::Path, sync::Arc,
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    Library,
    catalog::{HAS_BODY_RELATION, WORK_BODY_TYPE, WORK_TYPE},
    views::{
        CREATED_VIEW, CompiledQuery, DatePolicy, DateSourceReduce, DateSourceSelector,
        DateTimeZone, DateUnitSelector, MemberOpen, Node, Operation, QueryRef, QueryRegistry,
        QuerySpec, ResultUnit, ViewDefinition, ViewRef, ViewSpec,
        names::{NameTemplate, NameToken},
        presets,
    },
};
use trove_host::{
    Config, Error, TroveHost,
    progress::{ProgressEmitter, ProgressSnapshot},
    sync_init::{
        ConvergenceDecision, ConvergenceObservation, ConvergenceTracker, DEFAULT_POLL_INTERVAL_MS,
        FrozenTarget, SyncError, SyncInitOptions, SyncInitReport, run_sync_init, version_covers,
    },
};
use weft_core::{
    items::{
        DIRECTORY_TYPE, EditItemBody, GetItemFragment, ItemBodyKey, ItemContentKind, ItemFilter,
        ItemMutation, ItemOrderTarget, ItemPeerVersion, ItemPredicate, ItemQueryScope, ItemRef,
        ItemSpaceKey, PageItems, ReceiveItemFragment, ReceiveItemManifest,
    },
    lan::{LanConfig, serve_lan_service},
    peer::{PeerScope, PeerService, RouteConfig},
    rpc::{Handler, configured_service, router},
};
use weft_storage::{
    Store,
    pairings::{PairingRecord, PairingRoute},
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

const TOKEN: &str = "sync-init-contract-bearer-token-0123456789abcdef";
const WORKSPACE: &str = "sync-init-ws";
const PAIRING_ID: &str = "candidate-nas";
const WORK_BODY_TEXT: &str = "unique-sync-init-work-body-payload-9911";

fn host_config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_path_buf(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 8 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
    }
}

fn uuid_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn write_private(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

struct TlsFixture {
    cert_pem: String,
    key_pem: String,
}

impl TlsFixture {
    fn generate() -> Self {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        Self {
            cert_pem: cert.pem(),
            key_pem: signing_key.serialize_pem(),
        }
    }

    fn lan_config(&self) -> LanConfig {
        LanConfig::from_pem(self.cert_pem.as_bytes(), self.key_pem.as_bytes(), TOKEN).unwrap()
    }
}

struct PeerServer {
    addr: SocketAddr,
    stop: weft_core::CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl PeerServer {
    async fn start(host: &Arc<TroveHost>, tls: &TlsFixture, bind_addr: SocketAddr) -> Self {
        let owner = host.files().owner();
        let rpc_router = router(Handler::for_workspace(
            owner.clone(),
            false,
            "trove",
            WORKSPACE,
        ));
        let rpc_router = PeerService::new(
            owner,
            PeerScope {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
            },
        )
        .unwrap()
        .register(rpc_router);
        let listener = TcpListener::bind(bind_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = weft_core::CancellationToken::new();
        let task = tokio::spawn(serve_lan_service(
            listener,
            configured_service(rpc_router),
            stop.clone(),
            tls.lan_config(),
        ));
        Self { addr, stop, task }
    }

    fn url(&self) -> String {
        format!("https://{}", self.addr)
    }

    async fn stop(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

fn route_and_record(
    expected_node_id: &str,
    base_url: &str,
    cert_pem: &str,
) -> (RouteConfig, PairingRecord) {
    let route = RouteConfig {
        scope: PeerScope {
            app_id: "trove".into(),
            workspace_id: WORKSPACE.into(),
        },
        target_node_id: expected_node_id.to_owned(),
        lan_pairing_id: PAIRING_ID.into(),
        cloud: None,
        cached_lan_origins: Vec::new(),
    };
    let record = PairingRecord {
        id: PAIRING_ID.into(),
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
        base_url: base_url.to_owned(),
        trusted_cert_pem: cert_pem.to_owned(),
        bearer_token: TOKEN.into(),
        route: PairingRoute::Https,
        enabled: true,
    };
    (route, record)
}

fn rated_view_program() -> (ViewDefinition, CompiledQuery) {
    let query = QueryRef {
        id: "trove:rated:works".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let matching = registry.compile(&query).unwrap();
    let definition = ViewDefinition {
        identity: ViewRef {
            id: "trove:rated".into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                trove_core::library::catalog::facts::TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: Vec::new(),
        providers: Vec::new(),
        tree: Node {
            id: "rated:files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    };
    (definition, matching)
}

async fn seed_source_library(host: &Arc<TroveHost>) -> (String, Vec<String>, String) {
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();

    // Create mount root directory item.
    let root_id = library
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Library Root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["root"]
        .clone();

    // Create two `trove:view` items (date-type + rated).
    let date_def = presets::date_type();
    let date_matching = presets::registry()
        .unwrap()
        .compile(&date_def.query)
        .unwrap();
    let date_view_id = library
        .view_store()
        .create(
            uuid_id(),
            None,
            ViewSpec::for_mount("date-type", date_def, date_matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let (rated_def, rated_matching) = rated_view_program();
    let rated_view_id = library
        .view_store()
        .create(
            uuid_id(),
            None,
            ViewSpec::for_mount("rated", rated_def, rated_matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    // Create a work and an owned `trove:work_body` Text item, and populate its body text.
    let work_created = library
        .apply(
            uuid_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Sample Work".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "body".into(),
                    kind: ItemContentKind::Text,
                    types: vec![WORK_BODY_TYPE.into()],
                    title: "Sample Work Body".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "has_body".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("body".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let work_body_id = work_created.created_items["body"].clone();
    let body_key = ItemBodyKey {
        space: space(),
        item_id: work_body_id.clone(),
    };
    let initial = owner.item_body_get(body_key.clone()).await.unwrap();
    owner
        .item_body_edit(EditItemBody {
            key: body_key,
            command_id: uuid_id(),
            expected_version: Some(initial.state.applied_version),
            text: WORK_BODY_TEXT.into(),
        })
        .await
        .unwrap();

    (root_id, vec![date_view_id, rated_view_id], work_body_id)
}

async fn sqlite_stat1_row_count(host: &Arc<TroveHost>) -> usize {
    let query = Query::select()
        .column(Alias::new("tbl"))
        .from(Alias::new("sqlite_stat1"))
        .to_owned();
    host.files()
        .platform()
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_init_end_to_end_verifies_root_views_work_body_analyze_and_progress_file() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let target_root = root.join("target");
    let cli_target_root = root.join("cli-target");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    let (root_id, view_ids, work_body_id) = seed_source_library(&source).await;
    let source_state = source.files().owner().item_state(space()).await.unwrap();

    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;

    // Initialize local library, then reopen strictly via open_for_sync.
    TroveHost::initialize(host_config(&target_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );
    let target = TroveHost::open_for_sync(host_config(&target_root), None, route.clone())
        .await
        .unwrap();

    let progress_path = root.join("sync-progress.json");
    let emitter = ProgressEmitter::new(progress_path.clone(), &target_root).unwrap();
    let report = run_sync_init(
        &target,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: Some(FrozenTarget {
                epoch: Some(source_state.epoch.clone()),
                applied_version: source_state.applied_version.clone(),
            }),
            root_item_id: Some(root_id.clone()),
            view_ids: view_ids.clone(),
            work_body_ids: vec![work_body_id.clone()],
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
        },
        Some(&emitter),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(report.synced);
    assert!(report.session_drained);
    assert!(!report.search_warmup_deferred);
    assert!(report.frozen_target_used);
    assert_eq!(report.local_pending, 0);
    assert_eq!(report.remote_epoch, source_state.epoch);
    assert!(version_covers(
        &report.local_applied_version,
        &source_state.applied_version
    ));
    assert!(report.checks.root.checked && report.checks.root.ready);
    assert!(report.checks.root.alive && report.checks.root.is_directory);
    assert!(report.checks.views.ready);
    assert_eq!(report.checks.views.expected_count, 2);
    assert_eq!(report.checks.views.verified_count, 2);
    assert_eq!(report.checks.views.total_discovered, 2);
    assert!(report.checks.views.missing_ids.is_empty());
    assert!(report.checks.work_bodies.ready);
    assert_eq!(report.checks.work_bodies.selected_count, 1);
    assert_eq!(report.checks.work_bodies.ready_count, 1);
    assert!(report.body_readiness.ready);
    assert_eq!(report.body_readiness.total_alive_bodies, 1);
    assert_eq!(report.body_readiness.selected_bodies, 1);
    assert_eq!(report.body_readiness.unselected_bodies, 0);
    assert_eq!(report.body_readiness.pending_bodies, 0);
    assert_eq!(report.body_readiness.ready_bodies, 1);
    assert!(report.search_readiness.ready);
    assert!(report.search_readiness.change_head >= report.local_change_head);
    assert!(report.analyze.executed);

    // Verify SQLite ANALYZE populated sqlite_stat1.
    assert!(sqlite_stat1_row_count(&target).await > 0);

    // Verify selected work_body text actually replicated and is readable.
    let body_snapshot = target
        .files()
        .owner()
        .item_body_get(ItemBodyKey {
            space: space(),
            item_id: work_body_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(body_snapshot.text.as_deref(), Some(WORK_BODY_TEXT));

    // Verify atomic progress heartbeat was emitted cleanly with no secret/path leakage.
    let hb_raw = fs::read_to_string(&progress_path).unwrap();
    assert!(!hb_raw.contains(TOKEN));
    let hb: ProgressSnapshot = serde_json::from_str(&hb_raw).unwrap();
    assert_eq!(hb.phase, "ready");
    assert_eq!(hb.pending, 0);
    assert!(hb.updated_at_monotonic_ms > 0);
    assert!(hb.rss_kib > 0);
    assert!(hb.items_done > 0);
    assert!(hb.cursor.contains("miss=0"));

    target.close().await.unwrap();

    // Also exercise the real `trove-daemon sync-init` CLI binary end-to-end.
    TroveHost::initialize(host_config(&cli_target_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let cert_file = root.join("cert.pem");
    let token_file = root.join("token");
    let pair_file = root.join("pair.json");
    let mapping_file = root.join("remote-read.json");
    let target_file = root.join("target-version.json");
    let cli_progress = root.join("cli-progress.json");
    write_private(&cert_file, tls.cert_pem.as_bytes());
    write_private(&token_file, TOKEN.as_bytes());
    write_private(
        &pair_file,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": WORKSPACE,
            "pairing_id": PAIRING_ID,
            "base_url": server.url(),
            "trusted_cert_file": cert_file,
            "token_file": token_file,
        }))
        .unwrap(),
    );
    write_private(
        &mapping_file,
        &serde_json::to_vec(&serde_json::json!({
            "local_workspace_id": WORKSPACE,
            "remote_workspace_id": WORKSPACE,
            "expected_node_id": source.files().owner().identity(),
            "pair_file": pair_file,
        }))
        .unwrap(),
    );
    fs::write(&target_file, serde_json::to_vec(&source_state).unwrap()).unwrap();

    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-daemon"))
        .args([
            "--data-root",
            cli_target_root.to_str().unwrap(),
            "--progress-file",
            cli_progress.to_str().unwrap(),
            "sync-init",
            "--remote-read-config",
            mapping_file.to_str().unwrap(),
            "--workspace-id",
            WORKSPACE,
            "--target-version",
            target_file.to_str().unwrap(),
            "--root-item-id",
            &root_id,
            "--view",
            &view_ids[0],
            "--view",
            &view_ids[1],
            "--select-all-work-bodies",
            "--timeout-seconds",
            "30",
            "--poll-interval-ms",
            "25",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "trove-daemon sync-init failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let cli_report: SyncInitReport = serde_json::from_slice(&output.stdout).unwrap();
    assert!(cli_report.synced);
    assert!(cli_report.checks.root.ready);
    assert!(cli_report.checks.views.ready);
    assert!(cli_report.checks.work_bodies.ready);
    assert_eq!(cli_report.checks.work_bodies.selected_count, 1);
    assert_eq!(cli_report.checks.work_bodies.ready_count, 1);
    assert!(cli_report.analyze.executed);
    assert!(cli_report.session_drained);
    let cli_hb: ProgressSnapshot =
        serde_json::from_slice(&fs::read(&cli_progress).unwrap()).unwrap();
    assert_eq!(cli_hb.phase, "ready");
    assert_eq!(cli_hb.pending, 0);

    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_for_sync_isolates_from_old_authority_peer_without_network_contact() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let local_root = root.join("local");
    let old_authority = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    old_authority.set_nonblocking(true).unwrap();
    let old_addr = old_authority.local_addr().unwrap();

    // Initialize local library and persist an enabled old authority pairing in weft_pairing.
    let init_host = TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap();
    let tls = TlsFixture::generate();
    let old_record = PairingRecord {
        id: "old-authority".into(),
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
        base_url: format!("https://{old_addr}"),
        trusted_cert_pem: tls.cert_pem.clone(),
        bearer_token: TOKEN.into(),
        route: PairingRoute::Https,
        enabled: true,
    };
    init_host
        .files()
        .platform()
        .pairing_save(old_record.clone())
        .await
        .unwrap();
    init_host.close().await.unwrap();

    // Attempting open_for_sync for candidate-nas must fail BEFORE Owner starts,
    // and zero connections may reach the old authority peer.
    let candidate_route = RouteConfig {
        scope: PeerScope {
            app_id: "trove".into(),
            workspace_id: WORKSPACE.into(),
        },
        target_node_id: "candidate-node".into(),
        lan_pairing_id: PAIRING_ID.into(),
        cloud: None,
        cached_lan_origins: Vec::new(),
    };
    let Err(error) =
        TroveHost::open_for_sync(host_config(&local_root), None, candidate_route.clone()).await
    else {
        panic!("open_for_sync must refuse a library with another enabled authority pairing");
    };
    assert!(matches!(
        error,
        Error::SyncInit(ref sync) if matches!(sync.as_ref(), SyncError::PeerIsolationViolation)
    ));
    assert_eq!(
        old_authority.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    // Once the old authority pairing is disabled, open_for_sync succeeds cleanly.
    let db_url = format!(
        "sqlite://{}?mode=rw",
        local_root.join("library.sqlite").display()
    );
    let store = Store::open_existing(&db_url).await.unwrap();
    let mut disabled = old_record;
    disabled.enabled = false;
    store.pairing_save(disabled).await.unwrap();
    store.close().await.unwrap();

    let isolated = TroveHost::open_for_sync(host_config(&local_root), None, candidate_route)
        .await
        .unwrap();
    isolated.close().await.unwrap();
    assert_eq!(
        old_authority.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn counter_example_1_real_sqlite_equal_scalar_heads_but_diverged_writer_vectors() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let local_root = root.join("local");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    let local_init = TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap();

    // Independently commit 3 items on source and 3 different items on local.
    for (host, prefix) in [(&source, "source"), (&local_init, "local")] {
        let lib = Library::local(host.files().owner(), WORKSPACE);
        for index in 0..3 {
            lib.apply(
                uuid_id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "folder".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: format!("{prefix}-{index}"),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        }
    }

    let source_state = source.files().owner().item_state(space()).await.unwrap();
    let local_state = local_init
        .files()
        .owner()
        .item_state(space())
        .await
        .unwrap();
    // Both SQLite stores have identical scalar head=3, change_head=3, pending=0,
    // yet diverged writer version vectors.
    assert_eq!(local_state.head, 3);
    assert_eq!(source_state.head, 3);
    assert_eq!(local_state.change_head, 3);
    assert_eq!(source_state.change_head, 3);
    assert_eq!(local_state.pending, 0);
    assert_eq!(source_state.pending, 0);
    assert_ne!(local_state.applied_version, source_state.applied_version);

    let mut tracker = ConvergenceTracker::new(space(), None).unwrap();
    let decision = tracker
        .evaluate(&ConvergenceObservation {
            local: local_state,
            remote: source_state.clone(),
            route_generation: 1,
        })
        .unwrap();
    assert!(
        matches!(
            decision,
            ConvergenceDecision::InProgress(ref progress)
                if !progress.covers_target && progress.missing_operations == 3
        ),
        "equal scalar heads with diverged writer vectors must NOT converge: {decision:?}"
    );
    local_init.close().await.unwrap();

    // Now sync local against source via run_sync_init; local must pull all 3 missing source ops.
    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );
    let local = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();
    let report = run_sync_init(
        &local,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: Some(FrozenTarget {
                epoch: Some(source_state.epoch.clone()),
                applied_version: source_state.applied_version.clone(),
            }),
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(report.synced);
    assert_eq!(report.local_head, 6);
    assert_eq!(report.local_change_head, 6);
    assert_eq!(report.local_pending, 0);
    assert!(version_covers(
        &report.local_applied_version,
        &source_state.applied_version
    ));

    // Warm live-mode re-sync (zero work_bodies selected, source now carries local's own writer ops):
    // verifies shared-manifest witness passes on genuine shared history AND post-verification live
    // recheck succeeds cleanly without work_body items.
    let warm_report = run_sync_init(
        &local,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(warm_report.synced);
    assert!(!warm_report.frozen_target_used);
    assert_eq!(warm_report.local_head, 6);
    assert_eq!(warm_report.local_pending, 0);

    local.close().await.unwrap();
    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn counter_example_2_real_sqlite_prefetched_pending_manifest_blocks_convergence() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let local_root = root.join("local");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    let src_owner = source.files().owner();
    let src_lib = Library::local(src_owner.clone(), WORKSPACE);
    for index in 0..2 {
        src_lib
            .apply(
                uuid_id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "dir".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: format!("batch-{index}"),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
    }
    let source_state = src_owner.item_state(space()).await.unwrap();
    assert_eq!(source_state.head, 2);
    assert_eq!(source_state.change_head, 2);

    // Fetch raw manifests & chunks from source and stage batch 1 completely + batch 2 manifest ONLY
    // (simulating prefetch ahead of applied: local.head == 2 == source.head, yet pending == 1!).
    let page = src_owner
        .item_page(PageItems {
            space: space(),
            epoch: Some(source_state.epoch.clone()),
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);

    let local_init = TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap();
    let loc_owner = local_init.files().owner();

    // Apply batch 1 (manifest + all fragment chunks).
    let batch1 = &page.entries[0];
    loc_owner
        .item_receive_manifest(ReceiveItemManifest {
            space: space(),
            manifest: batch1.manifest.clone(),
        })
        .await
        .unwrap();
    for part in &batch1.manifest.parts {
        let chunk = src_owner
            .item_fragment(GetItemFragment {
                space: space(),
                batch_id: batch1.batch_id.clone(),
                doc_id: part.doc_id.clone(),
                offset: 0,
            })
            .await
            .unwrap()
            .unwrap();
        loc_owner
            .item_receive_fragment(ReceiveItemFragment {
                space: space(),
                chunk,
            })
            .await
            .unwrap();
    }
    let after_batch1 = loc_owner.item_state(space()).await.unwrap();
    assert_eq!(after_batch1.pending, 0);
    assert_eq!(after_batch1.change_head, 1);

    // Prefetch batch 2 manifest ONLY (no chunks yet -> pending == 1, head == 2, change_head == 1).
    let batch2 = &page.entries[1];
    loc_owner
        .item_receive_manifest(ReceiveItemManifest {
            space: space(),
            manifest: batch2.manifest.clone(),
        })
        .await
        .unwrap();
    let prefetched_local = loc_owner.item_state(space()).await.unwrap();
    assert_eq!(prefetched_local.head, 2);
    assert_eq!(prefetched_local.change_head, 1);
    assert_eq!(prefetched_local.pending, 1);

    // Even when frozen target is only batch 1 (already covered by applied_version!),
    // pending > 0 MUST block convergence.
    let mut frozen_tracker = ConvergenceTracker::new(
        space(),
        Some(FrozenTarget {
            epoch: Some(source_state.epoch.clone()),
            applied_version: after_batch1.applied_version.clone(),
        }),
    )
    .unwrap();
    let decision = frozen_tracker
        .evaluate(&ConvergenceObservation {
            local: prefetched_local.clone(),
            remote: source_state.clone(),
            route_generation: 1,
        })
        .unwrap();
    assert!(matches!(
        decision,
        ConvergenceDecision::InProgress(ref p)
            if p.covers_target && !p.local_fully_applied && p.local_pending == 1
    ));

    // And in live mode (target = batch 2), equal head=2 MUST NOT converge while pending == 1.
    let mut live_tracker = ConvergenceTracker::new(space(), None).unwrap();
    let decision = live_tracker
        .evaluate(&ConvergenceObservation {
            local: prefetched_local,
            remote: source_state.clone(),
            route_generation: 1,
        })
        .unwrap();
    assert!(matches!(
        decision,
        ConvergenceDecision::InProgress(ref p)
            if !p.covers_target && p.local_pending == 1 && p.missing_operations == 1
    ));
    local_init.close().await.unwrap();

    // Now run real sync-init: repairs missing chunk, drains pending to 0, and converges cleanly.
    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );
    let local = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();
    let report = run_sync_init(
        &local,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(report.synced);
    assert_eq!(report.local_head, 2);
    assert_eq!(report.local_change_head, 2);
    assert_eq!(report.local_pending, 0);
    assert!(version_covers(
        &report.local_applied_version,
        &source_state.applied_version
    ));

    local.close().await.unwrap();
    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn counter_example_3_real_https_reconnect_with_changed_remote_epoch_fails() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source1_root = root.join("source-1");
    let source2_root = root.join("source-2");
    let local_root = root.join("local");

    // Source 1 has 1 item (epoch E1, writer peer P1 counter 1).
    let source1 = TroveHost::initialize(host_config(&source1_root))
        .await
        .unwrap();
    let shared_node_id = source1.files().owner().identity().to_owned();
    Library::local(source1.files().owner(), WORKSPACE)
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "dir".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "first-incarnation".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let state1 = source1.files().owner().item_state(space()).await.unwrap();
    let epoch1 = state1.epoch.clone();
    let writer1 = state1.applied_version[0].peer_id;

    // Prepare Source 2 with the EXACT SAME node_id (simulating a DB rebuild behind the same peer)
    // but a distinct database epoch E2!
    TroveHost::initialize(host_config(&source2_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    {
        let db2_url = format!(
            "sqlite://{}?mode=rw",
            source2_root.join("library.sqlite").display()
        );
        let store2 = Store::open_existing(&db2_url).await.unwrap();
        let update = Query::update()
            .table(Alias::new("weft_metadata"))
            .value(Alias::new("owner_id"), shared_node_id.clone())
            .and_where(Expr::col(Alias::new("id")).eq(1))
            .to_owned();
        store2.connection().execute(&update).await.unwrap();
        store2.close().await.unwrap();
    }
    let source2 = TroveHost::open(host_config(&source2_root)).await.unwrap();
    assert_eq!(source2.files().owner().identity(), shared_node_id);
    // Give Source 2 its own distinct item so we can prove ZERO ops are pushed or pulled on reconnect.
    Library::local(source2.files().owner(), WORKSPACE)
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "dir".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "replacement-incarnation".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let state2 = source2.files().owner().item_state(space()).await.unwrap();
    let epoch2 = state2.epoch.clone();
    assert_ne!(epoch1, epoch2);
    assert_eq!(state2.head, 1);

    // Start Server 1 on an ephemeral port.
    let tls = TlsFixture::generate();
    let server1 = PeerServer::start(&source1, &tls, "127.0.0.1:0".parse().unwrap()).await;
    let bound_addr = server1.addr;
    let server_url = server1.url();

    TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let (route, record) = route_and_record(&shared_node_id, &server_url, &tls.cert_pem);
    let local = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();
    let progress_path = root.join("reconnect-progress.json");
    let emitter = ProgressEmitter::new(progress_path.clone(), &local_root).unwrap();

    // Target asks for writer1 counter=2 (while Source 1 only has counter=1) and leaves epoch=None
    // so run_sync_init latches epoch1 dynamically on route_generation=1 and waits for counter=2.
    let target = FrozenTarget {
        epoch: None,
        applied_version: vec![ItemPeerVersion {
            peer_id: writer1,
            counter: 2,
        }],
    };
    let sync_local = local.clone();
    let sync_task = tokio::spawn(async move {
        run_sync_init(
            &sync_local,
            route,
            record,
            SyncInitOptions {
                workspace_id: WORKSPACE.into(),
                frozen_target: Some(target),
                root_item_id: None,
                view_ids: Vec::new(),
                work_body_ids: Vec::new(),
                select_all_work_bodies: false,
                timeout: Duration::from_secs(30),
                poll_interval: Duration::from_millis(25),
            },
            Some(&emitter),
            CancellationToken::new(),
        )
        .await
    });

    // Deterministically await generation 1 observation via the atomic progress file.
    let wait_gen1 = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(bytes) = fs::read(&progress_path)
                && let Ok(snapshot) = serde_json::from_slice::<ProgressSnapshot>(&bytes)
                && snapshot.phase == "syncing"
                && snapshot.cursor.starts_with("gen=1:")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await;
    assert!(
        wait_gen1.is_ok(),
        "sync-init did not latch generation 1 before server swap"
    );

    // Stop Server 1 and bring up Server 2 (same node_id, same TLS cert, same port, NEW epoch E2).
    server1.stop().await;
    source1.close().await.unwrap();
    let server2 = PeerServer::start(&source2, &tls, bound_addr).await;

    // RouteSession reconnects on route_generation >= 2; sync-init MUST detect the epoch change
    // and fail cleanly instead of declaring convergence or timing out silently.
    let result = tokio::time::timeout(Duration::from_secs(20), sync_task)
        .await
        .expect("sync-init should fail promptly after reconnect with changed epoch")
        .unwrap();
    let err = result.unwrap_err();
    match &err {
        Error::SyncInit(sync) => match sync.as_ref() {
            SyncError::RemoteEpochChanged {
                expected,
                observed,
                route_generation,
            } => {
                assert_eq!(expected, &epoch1);
                assert_eq!(observed, &epoch2);
                assert!(*route_generation >= 2);
            }
            other => panic!("expected RemoteEpochChanged, got: {other:?}"),
        },
        other => panic!("expected RemoteEpochChanged, got: {other:?}"),
    }

    // Verify preflight rejected the replacement DB BEFORE enabling bidirectional replication:
    // neither local nor source2 exchanged any operations after the swap.
    let local_after = local.files().owner().item_state(space()).await.unwrap();
    let source2_after = source2.files().owner().item_state(space()).await.unwrap();
    assert_eq!(
        local_after.head, 1,
        "local must not pull ops from replacement epoch"
    );
    assert_eq!(
        source2_after.head, 1,
        "local must not push ops to replacement epoch"
    );

    local.close().await.unwrap();
    server2.stop().await;
    source2.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_init_fails_verification_when_required_root_or_view_is_missing() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let target_root = root.join("target");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    Library::local(source.files().owner(), WORKSPACE)
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "dir".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Existing".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();

    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    TroveHost::initialize(host_config(&target_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );
    let target = TroveHost::open_for_sync(host_config(&target_root), None, route.clone())
        .await
        .unwrap();

    let err = run_sync_init(
        &target,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: Some("99999999-9999-4999-8999-999999999999".into()),
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync)
            if matches!(sync.as_ref(), SyncError::VerificationFailed("root item check failed"))
    ));

    let err = run_sync_init(
        &target,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: vec!["88888888-8888-4888-8888-888888888888".into()],
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync)
            if matches!(sync.as_ref(), SyncError::VerificationFailed("view check failed"))
    ));

    let err = run_sync_init(
        &target,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: vec!["77777777-7777-4777-8777-777777777777".into()],
            select_all_work_bodies: false,
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync)
            if matches!(
                sync.as_ref(),
                SyncError::VerificationFailed("work_body readiness check failed")
            )
    ));

    target.close().await.unwrap();
    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frozen_epoch_mismatch_rejects_on_initial_connect_before_exchanging_any_operations() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let local_root = root.join("local");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    let src_lib = Library::local(source.files().owner(), WORKSPACE);
    for idx in 0..2 {
        src_lib
            .apply(
                uuid_id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "dir".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: format!("src-{idx}"),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
    }
    let source_state = source.files().owner().item_state(space()).await.unwrap();
    assert_eq!(source_state.head, 2);

    let local_init = TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap();
    Library::local(local_init.files().owner(), WORKSPACE)
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "dir".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "local-only".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    local_init.close().await.unwrap();

    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );
    let local = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();

    let pinned_epoch = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".to_owned();
    assert_ne!(pinned_epoch, source_state.epoch);
    let err = run_sync_init(
        &local,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: Some(FrozenTarget {
                epoch: Some(pinned_epoch.clone()),
                applied_version: source_state.applied_version.clone(),
            }),
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync)
            if matches!(
                sync.as_ref(),
                SyncError::RemoteEpochChanged { expected, observed, route_generation: 1 }
                    if expected == &pinned_epoch && observed == &source_state.epoch
            )
    ));

    // Verify ZERO operations were exchanged in either direction.
    let local_after = local.files().owner().item_state(space()).await.unwrap();
    let source_after = source.files().owner().item_state(space()).await.unwrap();
    assert_eq!(local_after.head, 1);
    assert_eq!(source_after.head, 2);

    local.close().await.unwrap();
    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_sync_init_rejects_workspace_and_app_scope_mismatch_without_network_contact() {
    let temp = tempfile::tempdir().unwrap();
    let local_root = temp.path().join("local");
    TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    let sentinel_listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    sentinel_listener.set_nonblocking(true).unwrap();
    let sentinel_url = format!("https://{}", sentinel_listener.local_addr().unwrap());
    let tls = TlsFixture::generate();
    let (route, record) = route_and_record("remote-node", &sentinel_url, &tls.cert_pem);
    let local = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();

    // Workspace mismatch between options.workspace_id and route.scope.workspace_id.
    let err = run_sync_init(
        &local,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: "different-workspace".into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync) if matches!(sync.as_ref(), SyncError::InvalidInput(_))
    ));
    assert_eq!(
        sentinel_listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    // Non-trove app_id in route.scope must also be rejected before any network contact.
    let mut bad_app_route = route;
    bad_app_route.scope.app_id = "other-app".into();
    let mut bad_app_record = record;
    bad_app_record.app_id = "other-app".into();
    let err = run_sync_init(
        &local,
        bad_app_route,
        bad_app_record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync) if matches!(sync.as_ref(), SyncError::InvalidInput(_))
    ));
    assert_eq!(
        sentinel_listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    local.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_id_collision_rejected_before_replication_on_real_sqlite() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let third_root = root.join("third");
    let local_direct_root = root.join("local-direct");
    let local_third_root = root.join("local-third");

    // Seed source with 1 direct op (peer_id = P_src).
    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    Library::local(source.files().owner(), WORKSPACE)
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "dir".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "source-origin".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let source_state = source.files().owner().item_state(space()).await.unwrap();
    let source_peer_id = source_state.peer_id;

    // Seed third_node with 1 op (peer_id = P_third), then copy its manifest+chunks into source
    // so source has applied_version containing P_third while source.peer_id == P_src != P_third.
    let third = TroveHost::initialize(host_config(&third_root))
        .await
        .unwrap();
    Library::local(third.files().owner(), WORKSPACE)
        .apply(
            uuid_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "dir".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "third-origin".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let third_owner = third.files().owner();
    let third_state = third_owner.item_state(space()).await.unwrap();
    let third_peer_id = third_state.peer_id;
    assert_ne!(third_peer_id, source_peer_id);
    let third_page = third_owner
        .item_page(PageItems {
            space: space(),
            epoch: Some(third_state.epoch.clone()),
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();
    let entry = &third_page.entries[0];
    source
        .files()
        .owner()
        .item_receive_manifest(ReceiveItemManifest {
            space: space(),
            manifest: entry.manifest.clone(),
        })
        .await
        .unwrap();
    for part in &entry.manifest.parts {
        let chunk = third_owner
            .item_fragment(GetItemFragment {
                space: space(),
                batch_id: entry.batch_id.clone(),
                doc_id: part.doc_id.clone(),
                offset: 0,
            })
            .await
            .unwrap()
            .unwrap();
        source
            .files()
            .owner()
            .item_receive_fragment(ReceiveItemFragment {
                space: space(),
                chunk,
            })
            .await
            .unwrap();
    }
    third.close().await.unwrap();
    let source_state = source.files().owner().item_state(space()).await.unwrap();
    assert_eq!(source_state.head, 2);
    assert_eq!(source_state.pending, 0);

    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );

    // Helper to create an initialized local library whose weft_item_space.peer_id collides with `forced_peer_id`.
    async fn init_with_peer_id(root: &Path, forced_peer_id: u64) {
        let host = TroveHost::initialize(host_config(root)).await.unwrap();
        let _ = host.files().owner().item_state(space()).await.unwrap();
        host.close().await.unwrap();
        let db_url = format!("sqlite://{}?mode=rw", root.join("library.sqlite").display());
        let store = Store::open_existing(&db_url).await.unwrap();
        let update = Query::update()
            .table(Alias::new("weft_item_space"))
            .value(Alias::new("peer_id"), forced_peer_id.to_string())
            .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(WORKSPACE))
            .to_owned();
        store.connection().execute(&update).await.unwrap();
        store.close().await.unwrap();
    }

    // Case A: Direct local.peer_id == remote.peer_id collision -> rejected in preflight BEFORE replication.
    init_with_peer_id(&local_direct_root, source_peer_id).await;
    let local_direct =
        TroveHost::open_for_sync(host_config(&local_direct_root), None, route.clone())
            .await
            .unwrap();
    let err = run_sync_init(
        &local_direct,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync)
            if matches!(sync.as_ref(), SyncError::WriterIdCollision { peer_id } if *peer_id == source_peer_id)
    ));
    assert_eq!(
        local_direct
            .files()
            .owner()
            .item_state(space())
            .await
            .unwrap()
            .head,
        0,
        "direct writer collision must stop before pulling any operations"
    );
    local_direct.close().await.unwrap();

    // Case B: Distinct local.peer_id != remote.peer_id, yet remote's applied_version contains
    // local.peer_id from a third node without shared history -> rejected in preflight BEFORE replication.
    init_with_peer_id(&local_third_root, third_peer_id).await;
    let local_third = TroveHost::open_for_sync(host_config(&local_third_root), None, route.clone())
        .await
        .unwrap();
    let err = run_sync_init(
        &local_third,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::SyncInit(ref sync)
            if matches!(sync.as_ref(), SyncError::WriterIdCollision { peer_id } if *peer_id == third_peer_id)
    ));
    assert_eq!(
        local_third
            .files()
            .owner()
            .item_state(space())
            .await
            .unwrap()
            .head,
        0,
        "third-writer collision must stop before pulling any operations"
    );
    local_third.close().await.unwrap();

    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_drain_pending_real_sqlite_state_is_rejected_before_returning_synced() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let local_root = root.join("local");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    let src_owner = source.files().owner();
    let src_lib = Library::local(src_owner.clone(), WORKSPACE);
    for idx in 0..2 {
        src_lib
            .apply(
                uuid_id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "dir".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: format!("post-drain-{idx}"),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
    }
    let source_state = src_owner.item_state(space()).await.unwrap();
    let page = src_owner
        .item_page(PageItems {
            space: space(),
            epoch: Some(source_state.epoch.clone()),
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();

    let local = TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap();
    let loc_owner = local.files().owner();

    // Apply batch 1 completely so tracker converges on frozen target = batch 1.
    let batch1 = &page.entries[0];
    loc_owner
        .item_receive_manifest(ReceiveItemManifest {
            space: space(),
            manifest: batch1.manifest.clone(),
        })
        .await
        .unwrap();
    for part in &batch1.manifest.parts {
        let chunk = src_owner
            .item_fragment(GetItemFragment {
                space: space(),
                batch_id: batch1.batch_id.clone(),
                doc_id: part.doc_id.clone(),
                offset: 0,
            })
            .await
            .unwrap()
            .unwrap();
        loc_owner
            .item_receive_fragment(ReceiveItemFragment {
                space: space(),
                chunk,
            })
            .await
            .unwrap();
    }
    let converged_local = loc_owner.item_state(space()).await.unwrap();
    assert_eq!(converged_local.pending, 0);
    let frozen_version = converged_local.applied_version.clone();

    let mut tracker = ConvergenceTracker::new(
        space(),
        Some(FrozenTarget {
            epoch: Some(source_state.epoch.clone()),
            applied_version: frozen_version.clone(),
        }),
    )
    .unwrap();
    let decision = tracker
        .evaluate(&ConvergenceObservation {
            local: converged_local,
            remote: source_state,
            route_generation: 1,
        })
        .unwrap();
    assert!(matches!(decision, ConvergenceDecision::Converged(_)));

    // Simulate a late partial manifest arriving just before session drain completes:
    // final_local still covers frozen_version, yet pending == 1 and change_head < head!
    let batch2 = &page.entries[1];
    loc_owner
        .item_receive_manifest(ReceiveItemManifest {
            space: space(),
            manifest: batch2.manifest.clone(),
        })
        .await
        .unwrap();
    let final_local = loc_owner.item_state(space()).await.unwrap();
    assert_eq!(final_local.pending, 1);
    assert!(version_covers(
        &final_local.applied_version,
        &frozen_version
    ));
    assert_eq!(
        tracker.verify_drained_local(&final_local, &frozen_version),
        Err(SyncError::PostDrainNotConverged {
            local_pending: 1,
            missing_operations: 0,
        })
    );

    local.close().await.unwrap();
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_peer_respects_short_timeout_and_cancellation_with_clean_drain() {
    let temp = tempfile::tempdir().unwrap();
    let local_root = temp.path().join("local");
    TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    // Blackhole listener: accepts TCP connections and holds them open without responding.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blackhole_addr = listener.local_addr().unwrap();
    let stop_blackhole = CancellationToken::new();
    let stop_clone = stop_blackhole.clone();
    let blackhole_task = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            tokio::select! {
                _ = stop_clone.cancelled() => break,
                accepted = listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        held.push(stream);
                    }
                }
            }
        }
    });

    let tls = TlsFixture::generate();
    let (route, record) = route_and_record(
        "stalled-node",
        &format!("https://{blackhole_addr}"),
        &tls.cert_pem,
    );
    let local = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();

    // Part A: Short 1s timeout interrupts the stalled in-flight TLS/RPC connect promptly.
    let started = std::time::Instant::now();
    let err = run_sync_init(
        &local,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(1),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "stalled RPC ignored short timeout: elapsed={:?}",
        started.elapsed()
    );
    assert!(matches!(
        err,
        Error::SyncInit(ref sync) if matches!(sync.as_ref(), SyncError::DeadlineExceeded { .. })
    ));

    // Part B: CancellationToken aborts an in-flight stalled RPC promptly and drains cleanly.
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        cancel_trigger.cancel();
    });
    let started = std::time::Instant::now();
    let err = run_sync_init(
        &local,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
        },
        None,
        cancel,
    )
    .await
    .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "stalled RPC ignored cancellation: elapsed={:?}",
        started.elapsed()
    );
    assert!(matches!(
        err,
        Error::SyncInit(ref sync) if matches!(sync.as_ref(), SyncError::Cancelled)
    ));

    local.close().await.unwrap();
    stop_blackhole.cancel();
    let _ = blackhole_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_init_auto_selects_all_work_bodies_reports_readiness_and_warms_full_body_search() {
    use trove_core::library::catalog::search::SearchRequest;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source_root = root.join("source");
    let target_root = root.join("target");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    let (root_id, view_ids, first_body_id) = seed_source_library(&source).await;

    // Add a second alive work_body with a unique token beyond the 2 KiB summary
    // prefix AND a third work_body that is deleted so readiness must report
    // exactly 2 alive selected bodies and 0 deleted selected bodies.
    let lib = Library::local(source.files().owner(), WORKSPACE);
    let created = lib
        .apply(
            uuid_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work-deep".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Deep Body Chronicle".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "body-deep".into(),
                    kind: ItemContentKind::Text,
                    types: vec![WORK_BODY_TYPE.into()],
                    title: "Deep Body".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "link-deep".into(),
                    parent: ItemRef::Temp("work-deep".into()),
                    child: ItemRef::Temp("body-deep".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: Default::default(),
                },
                ItemMutation::Create {
                    temp_id: "body-deleted".into(),
                    kind: ItemContentKind::Text,
                    types: vec![WORK_BODY_TYPE.into()],
                    title: "Deleted Body".into(),
                    properties: Default::default(),
                    file: None,
                },
            ],
        )
        .await
        .unwrap();
    let deep_work_id = created.created_items["work-deep"].clone();
    let deep_body_id = created.created_items["body-deep"].clone();
    let deleted_body_id = created.created_items["body-deleted"].clone();
    let deep_token = "xylophone9472tailmarker";
    let long_body = format!("{} {deep_token}", "ordinary prose ".repeat(220));
    assert!(long_body.len() > 3000);
    let deep_key = ItemBodyKey {
        space: space(),
        item_id: deep_body_id.clone(),
    };
    let deep_initial = source
        .files()
        .owner()
        .item_body_get(deep_key.clone())
        .await
        .unwrap();
    source
        .files()
        .owner()
        .item_body_edit(EditItemBody {
            key: deep_key,
            command_id: uuid_id(),
            expected_version: Some(deep_initial.state.applied_version),
            text: long_body.clone(),
        })
        .await
        .unwrap();
    let deleted_key = ItemBodyKey {
        space: space(),
        item_id: deleted_body_id.clone(),
    };
    let deleted_initial = source
        .files()
        .owner()
        .item_body_get(deleted_key.clone())
        .await
        .unwrap();
    source
        .files()
        .owner()
        .item_body_edit(EditItemBody {
            key: deleted_key,
            command_id: uuid_id(),
            expected_version: Some(deleted_initial.state.applied_version),
            text: "removed-body-text".into(),
        })
        .await
        .unwrap();
    lib.apply(
        uuid_id(),
        None,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(deleted_body_id),
        }],
    )
    .await
    .unwrap();

    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    TroveHost::initialize(host_config(&target_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );
    let target = TroveHost::open_for_sync(host_config(&target_root), None, route.clone())
        .await
        .unwrap();

    // Intentionally pass NO `--work-body` IDs and `select_all_work_bodies: false`:
    // automatic `trove:work_body` selection policy must select and drain BOTH alive bodies!
    let report = run_sync_init(
        &target,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: None,
            root_item_id: Some(root_id),
            view_ids,
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(25),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(report.synced);
    assert!(report.session_drained);
    assert!(!report.search_warmup_deferred);
    assert_eq!(report.local_pending, 0);
    assert!(report.analyze.executed);
    assert!(sqlite_stat1_row_count(&target).await > 0);

    // Verify body readiness invariants and JSON report fields.
    assert!(report.body_readiness.ready);
    assert_eq!(report.body_readiness.total_alive_bodies, 2);
    assert_eq!(report.body_readiness.selected_bodies, 2);
    assert_eq!(report.body_readiness.unselected_bodies, 0);
    assert_eq!(report.body_readiness.pending_bodies, 0);
    assert_eq!(report.body_readiness.ready_bodies, 2);
    assert_eq!(report.body_readiness.deleted_selected_bodies, 0);

    // Verify search readiness invariant.
    assert!(report.search_readiness.ready);
    assert_eq!(report.search_readiness.epoch, report.local_epoch);
    assert!(report.search_readiness.change_head >= report.local_change_head);

    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["body_readiness"]["total_alive_bodies"], 2);
    assert_eq!(json["body_readiness"]["selected_bodies"], 2);
    assert_eq!(json["body_readiness"]["pending_bodies"], 0);
    assert_eq!(json["body_readiness"]["ready_bodies"], 2);
    assert_eq!(json["search_readiness"]["ready"], true);

    // Both alive work bodies replicated cleanly on target.
    for (body_id, expected) in [
        (&first_body_id, WORK_BODY_TEXT),
        (&deep_body_id, long_body.as_str()),
    ] {
        let snap = target
            .files()
            .owner()
            .item_body_get(ItemBodyKey {
                space: space(),
                item_id: body_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(snap.text.as_deref(), Some(expected));
    }

    // Immediate foreground search recalls the deep token beyond the 2 KiB summary prefix.
    let target_lib = Library::local(target.files().owner(), WORKSPACE);
    let page = target_lib
        .catalog()
        .search(SearchRequest {
            text: deep_token.into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    assert!(
        page.hits.iter().any(|hit| hit.item_id == deep_work_id),
        "expected full-body search hit for {deep_work_id}, got {:?}",
        page.hits
            .iter()
            .map(|hit| (&hit.item_id, &hit.title))
            .collect::<Vec<_>>()
    );

    target.close().await.unwrap();
    server.stop().await;
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_host_runs_non_blocking_background_search_warmup_and_auto_selects_work_bodies() {
    use trove_core::library::catalog::search::SearchRequest;

    let temp = tempfile::tempdir().unwrap();
    let data_root = temp.path().join("library");

    // Seed a library with a Work + long work_body, then close WITHOUT running search.
    let seeded = TroveHost::initialize(host_config(&data_root))
        .await
        .unwrap();
    let lib = Library::local(seeded.files().owner(), WORKSPACE);
    lib.catalog().initialize().await.unwrap();
    let created = lib
        .apply(
            uuid_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Warmup Verification Work".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "body".into(),
                    kind: ItemContentKind::Text,
                    types: vec![WORK_BODY_TYPE.into()],
                    title: "Warmup Body".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "link".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("body".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();
    let work_id = created.created_items["work"].clone();
    let body_id = created.created_items["body"].clone();
    let warmup_token = "quasarwarmup7731marker";
    let body_text = format!("{} {warmup_token}", "background warmup filler ".repeat(160));
    let body_key = ItemBodyKey {
        space: space(),
        item_id: body_id.clone(),
    };
    let body_initial = seeded
        .files()
        .owner()
        .item_body_get(body_key.clone())
        .await
        .unwrap();
    seeded
        .files()
        .owner()
        .item_body_edit(EditItemBody {
            key: body_key.clone(),
            command_id: uuid_id(),
            expected_version: Some(body_initial.state.applied_version),
            text: body_text,
        })
        .await
        .unwrap();
    seeded.close().await.unwrap();

    // Reopen host: must return promptly while background warmup catches up search index.
    let reopened = TroveHost::open(host_config(&data_root)).await.unwrap();
    assert_eq!(
        reopened.files().owner().auto_select_bodies(),
        Some(trove_host::work_body_selection_policy())
    );
    let mut warmup_rx = reopened
        .search_warmup_status()
        .expect("TroveHost::open must start background search warmup");
    let mut first_cycle = 0u64;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            {
                let snap = warmup_rx.borrow_and_update();
                if snap.cycles_completed >= 1 && snap.warmed_workspaces.contains(WORKSPACE) {
                    assert!(
                        snap.last_error.is_none(),
                        "warmup error: {:?}",
                        snap.last_error
                    );
                    first_cycle = snap.cycles_completed;
                    break;
                }
            }
            warmup_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("background search warmup should finish promptly");

    // Verify search_readiness covers current head & body cursor and search_if_ready
    // serves the hit immediately without blocking.
    let state = reopened.files().owner().item_state(space()).await.unwrap();
    let search_state =
        trove_host::search_warmup::search_readiness(&reopened.files().owner(), WORKSPACE)
            .await
            .unwrap();
    assert!(search_state.is_fully_ready());
    assert!(search_state.index_caught_up);
    assert_eq!(search_state.graph_version.epoch, state.epoch);
    assert_eq!(search_state.graph_version.change_head, state.change_head);
    let incarnation_before = search_state
        .search_incarnation
        .clone()
        .expect("warmed search index must report incarnation");

    let library = Library::local(reopened.files().owner(), WORKSPACE);
    let page = library
        .catalog()
        .search_if_ready(SearchRequest {
            text: warmup_token.into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap()
        .expect("warmed index must serve search_if_ready immediately");
    assert!(page.hits.iter().any(|hit| hit.item_id == work_id));

    // Edit the work_body text (advancing body_cursor without graph head change)
    // and verify background warmup incrementally indexes the new body token
    // while keeping the exact same search incarnation (zero full rebuild).
    let updated_token = "incbodywarmup9981marker";
    let body_current = reopened
        .files()
        .owner()
        .item_body_get(body_key.clone())
        .await
        .unwrap();
    reopened
        .files()
        .owner()
        .item_body_edit(EditItemBody {
            key: body_key,
            command_id: uuid_id(),
            expected_version: Some(body_current.state.applied_version),
            text: format!("{} {updated_token}", "incremental body update ".repeat(80)),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            {
                let snap = warmup_rx.borrow_and_update();
                if snap.cycles_completed > first_cycle {
                    assert!(
                        snap.last_error.is_none(),
                        "incremental warmup error: {:?}",
                        snap.last_error
                    );
                    break;
                }
            }
            warmup_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("background warmup should incrementally catch up after work_body edit");

    let search_after =
        trove_host::search_warmup::search_readiness(&reopened.files().owner(), WORKSPACE)
            .await
            .unwrap();
    assert!(search_after.is_fully_ready());
    assert_eq!(
        search_after.search_incarnation.as_deref(),
        Some(incarnation_before.as_str()),
        "incremental work_body warmup must preserve search incarnation without full rebuild"
    );
    let updated_page = library
        .catalog()
        .search_if_ready(SearchRequest {
            text: updated_token.into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap()
        .expect("incrementally warmed work_body token must be immediately searchable");
    assert!(updated_page.hits.iter().any(|hit| hit.item_id == work_id));

    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_init_resumes_cleanly_from_persisted_cursor_after_interruption_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let source_root = temp.path().join("source");
    let local_root = temp.path().join("local");

    let source = TroveHost::initialize(host_config(&source_root))
        .await
        .unwrap();
    TroveHost::initialize(host_config(&local_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    let source_lib = Library::local(source.files().owner(), WORKSPACE);
    source_lib.catalog().initialize().await.unwrap();
    let base_head = source
        .files()
        .owner()
        .item_state(space())
        .await
        .unwrap()
        .head;
    for idx in 0..3 {
        source_lib
            .apply(
                uuid_id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: format!("phase1-{idx}"),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: format!("Phase 1 Work {idx}"),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
    }
    let phase1_source = source.files().owner().item_state(space()).await.unwrap();
    assert_eq!(phase1_source.head, base_head + 3);

    let tls = TlsFixture::generate();
    let server = PeerServer::start(&source, &tls, "127.0.0.1:0".parse().unwrap()).await;
    let (route, record) = route_and_record(
        source.files().owner().identity(),
        &server.url(),
        &tls.cert_pem,
    );

    // Phase 1 sync using the default 5000ms poll interval (verifies change-driven fast convergence).
    let local1 = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();
    let report1 = run_sync_init(
        &local1,
        route.clone(),
        record.clone(),
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: Some(FrozenTarget {
                epoch: Some(phase1_source.epoch.clone()),
                applied_version: phase1_source.applied_version.clone(),
            }),
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(DEFAULT_POLL_INTERVAL_MS),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(report1.synced);
    assert_eq!(report1.local_head, phase1_source.head);
    assert_eq!(report1.local_pending, 0);
    let local_epoch_before = report1.local_epoch.clone();
    local1.close().await.unwrap();

    // Advance source while local is offline (simulating resumption after an earlier partial run).
    for idx in 0..3 {
        source_lib
            .apply(
                uuid_id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: format!("phase2-{idx}"),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: format!("Phase 2 Work {idx}"),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
    }
    let phase2_source = source.files().owner().item_state(space()).await.unwrap();
    assert_eq!(phase2_source.head, phase1_source.head + 3);

    // Reopen local and verify persisted cursor is at phase 1 before resuming to phase 2.
    let local2 = TroveHost::open_for_sync(host_config(&local_root), None, route.clone())
        .await
        .unwrap();
    let pre_resume = local2.files().owner().item_state(space()).await.unwrap();
    assert_eq!(pre_resume.epoch, local_epoch_before);
    assert_eq!(pre_resume.head, phase1_source.head);
    assert_eq!(pre_resume.pending, 0);

    let report2 = run_sync_init(
        &local2,
        route,
        record,
        SyncInitOptions {
            workspace_id: WORKSPACE.into(),
            frozen_target: Some(FrozenTarget {
                epoch: Some(phase2_source.epoch.clone()),
                applied_version: phase2_source.applied_version.clone(),
            }),
            root_item_id: None,
            view_ids: Vec::new(),
            work_body_ids: Vec::new(),
            select_all_work_bodies: false,
            timeout: Duration::from_secs(30),
            poll_interval: Duration::from_millis(DEFAULT_POLL_INTERVAL_MS),
        },
        None,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(report2.synced);
    assert_eq!(report2.local_epoch, local_epoch_before);
    assert_eq!(report2.local_head, phase2_source.head);
    assert_eq!(report2.local_change_head, phase2_source.change_head);
    assert_eq!(report2.local_pending, 0);
    assert_eq!(report2.local_item_count, phase2_source.item_count);
    assert!(version_covers(
        &report2.local_applied_version,
        &phase2_source.applied_version
    ));

    local2.close().await.unwrap();
    server.stop().await;
    source.close().await.unwrap();
}
