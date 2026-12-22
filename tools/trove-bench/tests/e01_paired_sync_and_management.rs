//! Acceptance Verification Suite (E01, F01, P0-1, C01–C04, D02–D06):
//!
//! - **E01 + F01**: Dual-node paired `TroveHost` sync over local HTTPS/TLS
//!   (`platform_router_for_workspace` + `weft_core::lan` + `Owner::item_pair`), offline edits
//!   (`LocalSaved` / `PendingSync`) tracked in `LiveConnectionSession`, anti-self-confirmation
//!   guards, reconnect, genuine HTTPS convergence & `confirm_remote_watermark_snapshot` promotion
//!   to `RemoteConfirmed`, `mount_plan_digest()` invariance on app-only View edits, and concurrent
//!   conflicting `trove:view` OCC rejection (`Aborted`/`FailedPrecondition`) without silent
//!   overwrite followed by clean rebase resolution.
//! - **P0-1 + C01–C04 + D02–D06**: Shared-`Owner` cross-workspace isolation over HTTPS/TLS
//!   (`ItemService`, `SearchService`, `ViewQueryService`, `ManagementService` all fail closed on
//!   Workspace B with B's version unchanged), provider groups & per-provider pagination,
//!   capability-driven subscription config, `RunSubscriptionNow`, Paid Sync preview/apply/
//!   idempotency/indeterminate-row protection (`indeterminate_count > 0` blocks `pause_missing`),
//!   Route write-only subscription masking & effective route precedence, D02/D03 parallel
//!   `stage_instance` isolation, D04 live 500ms zero-speed heartbeat vs disconnect, D05 `PauseJob`
//!   -> `ResumeJob` by original `run_command_id` & retry accounting, and D06 exact distinct File
//!   vs Work counts + `batch_member_ids` highlighting & `pending_sync` visibility.
//!
//! All databases, sockets, and TLS keys live strictly inside `tempfile::TempDir`.
#![cfg(unix)]
// The generated management router exceeds rustc's default query depth in release builds.
#![recursion_limit = "256"]

use futures::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    path::Path,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixListener},
    sync::{Mutex, watch},
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemPredicate,
    ItemQueryOrder, ItemQueryScope, ItemRef, ItemSortDirection, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, ExternalId, FILE_TYPE,
        SubscriptionConfig, SubscriptionDraft, SubscriptionInitialWindowKind, SubscriptionKind,
        SubscriptionRoute, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, MediaRole, PAGE_ORDINAL, PRESENTATION_FACTS,
            PresentationFacts, RATING100, SOURCE_PROVIDER, TimeField,
        },
        search::SearchRequest,
    },
    views::{
        CREATED_VIEW, CompiledQuery, DatePolicy, DateSourceReduce, DateSourceSelector,
        DateTimeZone, DateUnitSelector, FieldFormat, MemberOpen, Node, Operation,
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, QueryRef, QueryRegistry,
        QuerySpec, RepresentationPolicy, ResultUnit, ScopedOrder, SubscriptionTargetCapabilities,
        ViewAnchor, ViewDefinition, ViewFieldDisplay, ViewLayout, ViewQueryClient,
        ViewQueryRequest, ViewRef, ViewSource, ViewSpec,
        names::{NameTemplate, NameToken},
        presets,
    },
};
use trove_host::{Config, TroveHost, platform_router_for_workspace, sync_init::version_covers};
use trove_management::{
    api::{ManagementServiceExt, *},
    progress_meter::{
        ExecutionPath, ObservationMeta, ProgressMeter, TargetObservation, TestMonotonicClock,
    },
    remote::RemoteAuthorization,
    rpc::{self, Rpc},
    summarize_job_results,
};
use trove_ui::{
    action_center::{ActionIntent, CommandStatus, WorkRatingInput},
    connection::{Capabilities, ConnectionIntent, ConnectionPhase, SyncCommitState},
    driver::{
        LiveActionCenter, LiveConnectionSession, LiveViewSession,
        confirm_remote_watermark_snapshot, query_library_sync_watermark,
        resolve_media_sequence_for_source,
    },
    error::UiErrorCode,
    media_stage::MediaSequenceSource,
    view_session::{PageRequestDirection, ViewIntent, ViewPhase, build_batch_view_context},
};
use uuid::Uuid;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode,
    client::Client,
    items::{GetItem, ItemQuery, ItemSpaceKey, QueryItems},
    lan::{LanConfig, serve_lan_service},
    peer::{PeerScope, PeerService},
    proto::weft::items::v1::{ItemSpaceKey as WireSpaceKey, PairRequest},
    rpc::configured_service,
};
use weft_plugin_host::{Endpoint, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, CancellationToken as PluginStop, DiscoverRequest,
    DiscoveryFrame, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame,
    ReadRequest, Server as PluginServer, Target, check_action_request, check_action_response,
    check_echo, incremental_discovery,
};

const LIBRARY_TOKEN: &str = "w6-verify-library-bearer-token-0123456789abcdef";
const MANAGEMENT_TOKEN: &str = "w6-verify-management-proof-token-fedcba9876543210";
const MANAGEMENT_HEADER: &str = "x-trove-management";
const SYNC_WORKSPACE: &str = "w6-e01-sync";
const PAIRING_ID: &str = "node-b-https";
const MIB: u64 = 1024 * 1024;

const PAID_PROVIDER: &str = "synthetic-paid";
const BASIC_PROVIDER: &str = "synthetic-basic";
const MISSING_PROVIDER: &str = "synthetic-missing";
const COLLECTION_MEMBERSHIPS: &str = "memberships";

fn new_id() -> String {
    Uuid::now_v7().to_string()
}

macro_rules! wait_ui_snapshot {
    ($stream:expr, $pred:expr) => {{
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(item) = ($stream).next().await {
                let published = item.expect("UI session stream error");
                if ($pred)(&published.view) {
                    return published.view;
                }
            }
            panic!("UI session stream closed before matching snapshot");
        })
        .await
        .expect("timed out waiting for UI session snapshot")
    }};
}

fn host_config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_path_buf(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 10_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 8 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

/// Generate an isolated RFC 5280 test CA + leaf TLS certificate for `127.0.0.1`
/// inside `dir` using the system `openssl` CLI (zero extra Cargo dependencies).
struct TlsFixture {
    ca_cert_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
}

impl TlsFixture {
    fn generate(dir: &Path) -> Self {
        let ca_key = dir.join("ca-key.pem");
        let ca_cert = dir.join("ca-cert.pem");
        let leaf_key = dir.join("leaf-key.pem");
        let leaf_csr = dir.join("leaf.csr");
        let leaf_cert = dir.join("leaf-cert.pem");
        let ext_file = dir.join("leaf-ext.cnf");

        let run_openssl = |args: &[&str]| {
            let output = Command::new("openssl")
                .args(args)
                .output()
                .expect("openssl must be installed to generate isolated loopback TLS cert");
            assert!(
                output.status.success(),
                "openssl {:?} failed: {}",
                args,
                String::from_utf8_lossy(&output.stderr)
            );
        };

        run_openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_cert.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=Trove W6 Isolated Test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ]);

        run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            leaf_key.to_str().unwrap(),
            "-out",
            leaf_csr.to_str().unwrap(),
            "-subj",
            "/CN=127.0.0.1",
        ]);

        std::fs::write(
            &ext_file,
            "basicConstraints=critical,CA:FALSE\n\
             keyUsage=critical,digitalSignature,keyEncipherment\n\
             extendedKeyUsage=serverAuth\n\
             subjectAltName=IP:127.0.0.1\n",
        )
        .unwrap();

        run_openssl(&[
            "x509",
            "-req",
            "-in",
            leaf_csr.to_str().unwrap(),
            "-CA",
            ca_cert.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            leaf_cert.to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            ext_file.to_str().unwrap(),
        ]);

        Self {
            ca_cert_pem: std::fs::read_to_string(&ca_cert).unwrap(),
            server_cert_pem: std::fs::read_to_string(&leaf_cert).unwrap(),
            server_key_pem: std::fs::read_to_string(&leaf_key).unwrap(),
        }
    }

    fn lan_config(&self) -> LanConfig {
        LanConfig::from_pem(
            self.server_cert_pem.as_bytes(),
            self.server_key_pem.as_bytes(),
            LIBRARY_TOKEN,
        )
        .unwrap()
    }

    fn trusted_pem(&self) -> &str {
        &self.ca_cert_pem
    }
}

struct PeerTlsServer {
    addr: SocketAddr,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl PeerTlsServer {
    async fn start_peer_only(
        host: &Arc<TroveHost>,
        workspace: &str,
        tls: &TlsFixture,
        bind_addr: SocketAddr,
    ) -> Self {
        let owner = host.files().owner();
        let rpc_router =
            platform_router_for_workspace(owner.clone(), workspace, Arc::new(|_| Ok(())));
        let rpc_router = PeerService::new(
            owner,
            PeerScope {
                app_id: "trove".into(),
                workspace_id: workspace.into(),
            },
        )
        .unwrap()
        .register(rpc_router);
        let listener = TcpListener::bind(bind_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve_lan_service(
            listener,
            configured_service(rpc_router),
            stop.clone(),
            tls.lan_config(),
        ));
        Self { addr, stop, task }
    }

    async fn start_with_scoped_management(
        host: &Arc<TroveHost>,
        workspace: &str,
        tls: &TlsFixture,
        bind_addr: SocketAddr,
    ) -> Self {
        let owner = host.files().owner();
        let rpc_router =
            platform_router_for_workspace(owner.clone(), workspace, Arc::new(|_| Ok(())));
        let rpc_router = PeerService::new(
            owner,
            PeerScope {
                app_id: "trove".into(),
                workspace_id: workspace.into(),
            },
        )
        .unwrap()
        .register(rpc_router);
        let mgmt_rpc = Rpc::new(
            host.management(),
            Arc::new(|ctx| {
                if ctx.header("x-weft-remote").is_some() || ctx.header("x-weft-pair").is_some() {
                    return Err(ConnectError::permission_denied(
                        "direct HTTPS management connection required",
                    ));
                }
                match ctx.header(MANAGEMENT_HEADER).and_then(|v| v.to_str().ok()) {
                    Some(val) if val == MANAGEMENT_TOKEN => Ok(()),
                    _ => Err(ConnectError::permission_denied(
                        "valid x-trove-management credential required",
                    )),
                }
            }),
        )
        .with_workspace_scope(workspace);
        let rpc_router = Arc::new(mgmt_rpc).register(rpc_router);
        let listener = TcpListener::bind(bind_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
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

fn pair_request(workspace: &str, base_url: &str, cert_pem: &str, enabled: bool) -> PairRequest {
    PairRequest {
        pairing_id: PAIRING_ID.into(),
        scope: Some(WireSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
            ..Default::default()
        })
        .into(),
        base_url: base_url.to_owned(),
        trusted_cert_pem: cert_pem.to_owned(),
        bearer_token: LIBRARY_TOKEN.into(),
        ssh_loopback: false,
        enabled,
        ..Default::default()
    }
}

fn mount_works_program() -> (ViewDefinition, CompiledQuery) {
    let query = QueryRef {
        id: "trove:w6:works".into(),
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
            id: "trove:w6:mount".into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "w6:works".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::Directory {
                    next: Box::new(Node {
                        id: "w6:files".into(),
                        operation: Operation::ExpandWork {
                            policy: RepresentationPolicy {
                                artifacts: WORK_ARTIFACT_RELATION.into(),
                                files: ARTIFACT_FILE_RELATION.into(),
                                roles: vec![MediaRole::Primary],
                                order: vec![ItemQueryOrder::Time {
                                    path: vec![PAGE_ORDINAL.into()],
                                    direction: ItemSortDirection::Asc,
                                }],
                                artifact_predicate: None,
                            },
                            name: NameTemplate {
                                tokens: vec![NameToken::OriginalName],
                                separator: " ".into(),
                            },
                        },
                    }),
                },
            },
        },
    };
    (definition, matching)
}

async fn wait_until_converged(node_a: &Arc<TroveHost>, node_b: &Arc<TroveHost>, workspace: &str) {
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace.into(),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let sa = node_a.files().owner().item_state(space.clone()).await;
        let sb = node_b.files().owner().item_state(space.clone()).await;
        if let (Ok(a), Ok(b)) = (sa, sb)
            && a.pending == 0
            && b.pending == 0
            && version_covers(&b.applied_version, &a.applied_version)
            && version_covers(&a.applied_version, &b.applied_version)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for paired sync convergence"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ============================================================================
// TEST 1: E01 + F01 Dual-Node Paired Sync, Offline Convergence, Mount Digest & OCC
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e01_f01_dual_node_paired_sync_offline_convergence_mount_digest_and_occ() {
    let root = tempfile::tempdir().unwrap();
    let node_a_root = root.path().join("node-a");
    let node_b_root = root.path().join("node-b");
    let tls_dir = root.path().join("tls");
    std::fs::create_dir_all(&tls_dir).unwrap();
    let tls = TlsFixture::generate(&tls_dir);

    let node_a = TroveHost::initialize(host_config(&node_a_root))
        .await
        .unwrap();
    let node_b = TroveHost::initialize(host_config(&node_b_root))
        .await
        .unwrap();

    let lib_a = Library::local(node_a.files().owner(), SYNC_WORKSPACE);
    let lib_b = Library::local(node_b.files().owner(), SYNC_WORKSPACE);
    lib_a.catalog().initialize().await.unwrap();
    lib_a.view_store().initialize().await.unwrap();

    // Create published mount `trove:view`, an independent Save-As app view, and a rated Work on Node A.
    let (mount_def, mount_matching) = mount_works_program();
    let mount_spec = ViewSpec::for_mount("e01-mount", mount_def, mount_matching, Vec::new(), true);
    let initial_mount_digest = mount_spec
        .mount_plan_digest()
        .unwrap()
        .expect("published mount must have a mount_plan_digest");

    let mount_view_id = lib_a
        .view_store()
        .create(new_id(), None, mount_spec.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let saved_as = lib_a
        .view_store()
        .save_as(mount_view_id.clone(), "Display Copy".into(), None, true)
        .await
        .unwrap();
    assert!(
        saved_as.record.spec.mount.is_none(),
        "Save-As display view must strip mount configuration"
    );

    let work_created = lib_a
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Paired Sync Work".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "e01-fixture".into()),
                        (RATING100.into(), 60.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Paired Artifact".into(),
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
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "paired.jpg".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: blake3::hash(b"paired-image").to_hex().to_string(),
                        size: 4096,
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
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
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
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            PRESENTATION_FACTS.into(),
                            serde_json::to_value(PresentationFacts {
                                original_name: Some("paired.jpg".into()),
                                ..Default::default()
                            })
                            .unwrap(),
                        ),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let work_id = work_created.created_items["w"].clone();

    // Start Node B's HTTPS/TLS PeerServer and pair Node A -> Node B!
    let server_b = PeerTlsServer::start_peer_only(
        &node_b,
        SYNC_WORKSPACE,
        &tls,
        "127.0.0.1:0".parse().unwrap(),
    )
    .await;
    let peer_addr = server_b.addr;
    node_a
        .files()
        .owner()
        .item_pair(pair_request(
            SYNC_WORKSPACE,
            &server_b.url(),
            tls.trusted_pem(),
            true,
        ))
        .await
        .unwrap();

    // Initial convergence Node A -> Node B.
    wait_until_converged(&node_a, &node_b, SYNC_WORKSPACE).await;
    let b_work = lib_b.get(work_id.clone()).await.unwrap();
    assert_eq!(b_work.properties[RATING100], json!(60));
    let b_mount_rec = lib_b.view_store().get(mount_view_id.clone()).await.unwrap();
    assert_eq!(
        b_mount_rec.mount_plan_digest().unwrap().as_deref(),
        Some(initial_mount_digest.as_str())
    );
    let b_saved_as = lib_b
        .view_store()
        .get(saved_as.item_id.clone())
        .await
        .unwrap();
    assert_eq!(b_saved_as.spec.name, "Display Copy");

    // ------------------------------------------------------------------------
    // F01: App-only View edit (layout, columns, random seed) leaves
    //      `mount_plan_digest()` strictly identical on BOTH Node A & Node B!
    // ------------------------------------------------------------------------
    let mut app_only_rec = lib_a.view_store().get(mount_view_id.clone()).await.unwrap();
    app_only_rec.spec.presentation.layout = ViewLayout::Gallery;
    app_only_rec
        .spec
        .presentation
        .fields
        .push(ViewFieldDisplay::new("dir.rating100", FieldFormat::Rating));
    app_only_rec.spec.query.orders.push(ScopedOrder::random(
        std::iter::empty::<&str>(),
        "f01-app-seed-01",
    ));
    assert_eq!(
        app_only_rec.mount_plan_digest().unwrap().as_deref(),
        Some(initial_mount_digest.as_str()),
        "app-only layout/columns/random seed edits must not alter mount_plan_digest"
    );
    let preview_cosmetic = lib_a
        .view_store()
        .preview_mount_diff(mount_view_id.clone(), &app_only_rec.spec, None)
        .await
        .unwrap();
    assert!(!preview_cosmetic.mount_changed);
    assert!(!preview_cosmetic.requires_confirmation);

    let ver_before_app_edit = lib_a.state().await.unwrap().applied_version;
    lib_a
        .view_store()
        .replace(new_id(), Some(ver_before_app_edit), app_only_rec)
        .await
        .unwrap();
    wait_until_converged(&node_a, &node_b, SYNC_WORKSPACE).await;

    let a_after_f01 = lib_a.view_store().get(mount_view_id.clone()).await.unwrap();
    let b_after_f01 = lib_b.view_store().get(mount_view_id.clone()).await.unwrap();
    assert_eq!(a_after_f01.spec.presentation.layout, ViewLayout::Gallery);
    assert_eq!(b_after_f01.spec.presentation.layout, ViewLayout::Gallery);
    assert_eq!(
        a_after_f01.mount_plan_digest().unwrap().as_deref(),
        Some(initial_mount_digest.as_str())
    );
    assert_eq!(
        b_after_f01.mount_plan_digest().unwrap().as_deref(),
        Some(initial_mount_digest.as_str())
    );
    // Sibling Save-As view remains completely untouched!
    assert_eq!(
        lib_b
            .view_store()
            .get(saved_as.item_id.clone())
            .await
            .unwrap()
            .spec
            .presentation
            .layout,
        saved_as.record.spec.presentation.layout
    );

    // Confirm structural mount edit DOES change `mount_plan_digest` & triggers confirmation.
    let mut structural_spec = a_after_f01.spec.clone();
    structural_spec.mount.as_mut().unwrap().publish = false;
    assert_ne!(
        structural_spec.mount_plan_digest().unwrap().as_deref(),
        Some(initial_mount_digest.as_str())
    );
    let preview_structural = lib_a
        .view_store()
        .preview_mount_diff(mount_view_id.clone(), &structural_spec, None)
        .await
        .unwrap();
    assert!(preview_structural.mount_changed);
    assert!(preview_structural.requires_confirmation);

    // ------------------------------------------------------------------------
    // E01: Offline (`LocalSaved` / `PendingSync`) -> LiveConnectionSession
    //      anti-self-confirmation -> Reconnect -> Genuine HTTPS Convergence &
    //      `confirm_remote_watermark_snapshot` Promotion to `RemoteConfirmed`!
    // ------------------------------------------------------------------------
    let node_a_id = node_a.files().platform().identity().await.unwrap();
    let node_b_id = node_b.files().platform().identity().await.unwrap();
    assert_ne!(
        node_a_id, node_b_id,
        "dual-host sync test requires two genuinely distinct node identities"
    );
    let lib_a_arc = Arc::new(Library::local(node_a.files().owner(), SYNC_WORKSPACE));
    let live_actions_a = LiveActionCenter::start(lib_a_arc.clone()).unwrap();
    let live_conn_a = LiveConnectionSession::start(
        node_a_id.clone(),
        SYNC_WORKSPACE,
        Capabilities {
            local_library: true,
            search_ready: true,
            ..Capabilities::none()
        },
        lib_a_arc.clone(),
    )
    .unwrap();
    let mut act_u = live_actions_a.updates();
    let mut conn_u = live_conn_a.updates();
    live_conn_a
        .dispatch(ConnectionIntent::Connect)
        .await
        .unwrap();
    let _ = wait_ui_snapshot!(conn_u, |v: &trove_ui::connection::ConnectionSnapshot| {
        v.phase == ConnectionPhase::Connected
    });

    node_a
        .files()
        .owner()
        .item_pair(pair_request(
            SYNC_WORKSPACE,
            &server_b.url(),
            tls.trusted_pem(),
            false,
        ))
        .await
        .unwrap();
    server_b.stop().await;

    // Make offline Work rating (60 -> 100) via `LiveActionCenter` + View edit (Gallery -> Column) on Node A.
    let offline_rate_cmd = new_id();
    live_actions_a
        .dispatch(ActionIntent::RateWork {
            command_id: offline_rate_cmd.clone(),
            work_id: work_id.clone(),
            binding_id: None,
            input: WorkRatingInput::Stars { stars: 5 },
            previous_rating100: Some(60),
            expected_version: None,
            active_filter_may_exclude: false,
        })
        .await
        .unwrap();
    let act_snap = wait_ui_snapshot!(
        act_u,
        |v: &trove_ui::action_center::ActionCenterSnapshot| {
            v.commands
                .get(&offline_rate_cmd)
                .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
        }
    );
    let rate_receipt = match &act_snap.commands[&offline_rate_cmd].status {
        CommandStatus::Succeeded { receipt } => receipt.as_ref().clone(),
        _ => unreachable!(),
    };
    assert!(
        live_conn_a
            .record_action_receipt(&rate_receipt, true)
            .await
            .unwrap()
    );

    let mut offline_view_rec = lib_a.view_store().get(mount_view_id.clone()).await.unwrap();
    offline_view_rec.spec.presentation.layout = ViewLayout::Column;
    let offline_ver = lib_a.state().await.unwrap().applied_version;
    let offline_view_cmd = new_id();
    let offline_view_res = lib_a
        .view_store()
        .replace(
            offline_view_cmd.clone(),
            Some(offline_ver),
            offline_view_rec,
        )
        .await
        .unwrap();
    live_conn_a
        .record_view_save(
            offline_view_cmd.clone(),
            offline_view_res.state.applied_version.clone(),
            true,
        )
        .await
        .unwrap();

    let pending_snap = wait_ui_snapshot!(conn_u, |v: &trove_ui::connection::ConnectionSnapshot| {
        v.sync_commits.contains_key(&offline_rate_cmd)
            && v.sync_commits.contains_key(&offline_view_cmd)
    });
    assert!(matches!(
        pending_snap.sync_commits[&offline_rate_cmd].state,
        SyncCommitState::PendingSync { .. }
    ));
    assert!(matches!(
        pending_snap.sync_commits[&offline_view_cmd].state,
        SyncCommitState::PendingSync { .. }
    ));

    // Negative anti-self-confirmation guards: local library / same node_id MUST NEVER self-confirm!
    let self_lib_err = live_conn_a
        .poll_remote_watermarks(&node_b_id, &lib_a_arc)
        .await
        .expect_err("local library pointer must NEVER self-confirm remote sync");
    assert_eq!(self_lib_err.code, UiErrorCode::FailedPrecondition);
    let same_node_err = live_conn_a
        .poll_remote_watermarks(&node_a_id, &lib_b)
        .await
        .expect_err("same node_id must NEVER self-confirm remote sync");
    assert_eq!(same_node_err.code, UiErrorCode::FailedPrecondition);
    let local_wm_offline = query_library_sync_watermark(&node_a_id, &lib_a_arc)
        .await
        .unwrap();
    let self_snap_err =
        confirm_remote_watermark_snapshot(&local_wm_offline, &local_wm_offline, &pending_snap)
            .expect_err("confirm_remote_watermark_snapshot must reject self-confirmation");
    assert_eq!(self_snap_err.code, UiErrorCode::FailedPrecondition);

    // While offline, unsynced Node B's watermark MUST NOT confirm Node A's pending edits!
    let remote_wm_b_offline = query_library_sync_watermark(&node_b_id, &lib_b)
        .await
        .unwrap();
    assert!(
        confirm_remote_watermark_snapshot(&local_wm_offline, &remote_wm_b_offline, &pending_snap)
            .unwrap()
            .is_none(),
        "unsynced remote peer watermark must NOT confirm pending local writes"
    );
    assert!(
        live_conn_a
            .poll_remote_watermarks(&node_b_id, &lib_b)
            .await
            .unwrap()
            .is_empty()
    );

    // Verify `LocalSaved` / `PendingSync`: Node A has new state, Node B does NOT cover Node A's version!
    let state_a_offline = lib_a.state().await.unwrap();
    let state_b_offline = lib_b.state().await.unwrap();
    assert!(
        !version_covers(
            &state_b_offline.applied_version,
            &state_a_offline.applied_version
        ),
        "while offline, Node B watermark must NOT cover Node A's pending edits"
    );
    assert_eq!(
        lib_a.get(work_id.clone()).await.unwrap().properties[RATING100],
        json!(100)
    );
    assert_eq!(
        lib_b.get(work_id.clone()).await.unwrap().properties[RATING100],
        json!(60)
    );
    assert_eq!(
        lib_b
            .view_store()
            .get(mount_view_id.clone())
            .await
            .unwrap()
            .spec
            .presentation
            .layout,
        ViewLayout::Gallery
    );

    // Reconnect Node B TLS server and re-enable pairing on Node A!
    let server_b_reconnected =
        PeerTlsServer::start_peer_only(&node_b, SYNC_WORKSPACE, &tls, peer_addr).await;
    node_a
        .files()
        .owner()
        .item_pair(pair_request(
            SYNC_WORKSPACE,
            &server_b_reconnected.url(),
            tls.trusted_pem(),
            true,
        ))
        .await
        .unwrap();
    wait_until_converged(&node_a, &node_b, SYNC_WORKSPACE).await;

    // Fetch Node B's authoritative remote watermark OVER GENUINE HTTPS/TLS (not local self-confirm!)
    // and verify `confirm_remote_watermark_snapshot` + `LiveConnectionSession::poll_remote_watermarks`
    // promote BOTH offline commits from `PendingSync` -> `RemoteConfirmed`!
    let remote_https_client_b = Client::peer(
        &server_b_reconnected.url(),
        tls.trusted_pem(),
        LIBRARY_TOKEN,
    )
    .unwrap();
    let remote_https_lib_b = Library::new(remote_https_client_b.clone(), SYNC_WORKSPACE);
    let local_wm_after = query_library_sync_watermark(&node_a_id, &lib_a_arc)
        .await
        .unwrap();
    let remote_wm_after = query_library_sync_watermark(&node_b_id, &remote_https_lib_b)
        .await
        .unwrap();
    let before_confirm_snap = live_conn_a.snapshot().unwrap().view;
    let confirm_intent =
        confirm_remote_watermark_snapshot(&local_wm_after, &remote_wm_after, &before_confirm_snap)
            .unwrap()
            .expect("converged HTTPS remote watermark must produce ConfirmRemoteWatermark intent");
    match confirm_intent {
        ConnectionIntent::ConfirmRemoteWatermark {
            commit_ids,
            watermark,
        } => {
            assert!(commit_ids.contains(&offline_rate_cmd));
            assert!(commit_ids.contains(&offline_view_cmd));
            assert!(watermark.starts_with(&format!("{node_b_id}:")));
        }
        other => panic!("expected ConfirmRemoteWatermark, got {other:?}"),
    }
    let confirmed_ids = live_conn_a
        .poll_remote_watermarks(&node_b_id, &remote_https_lib_b)
        .await
        .unwrap();
    assert!(confirmed_ids.contains(&offline_rate_cmd));
    assert!(confirmed_ids.contains(&offline_view_cmd));
    let confirmed_snap =
        wait_ui_snapshot!(conn_u, |v: &trove_ui::connection::ConnectionSnapshot| {
            matches!(
                v.sync_commits[&offline_rate_cmd].state,
                SyncCommitState::RemoteConfirmed { .. }
            ) && matches!(
                v.sync_commits[&offline_view_cmd].state,
                SyncCommitState::RemoteConfirmed { .. }
            )
        });
    assert!(
        confirmed_snap
            .remote_confirmed_watermark
            .as_deref()
            .is_some_and(|wm| wm.starts_with(&format!("{node_b_id}:"))),
        "remote_confirmed_watermark must carry remote peer node_id: {:?}",
        confirmed_snap.remote_confirmed_watermark
    );
    live_actions_a.close().await.unwrap();
    live_conn_a.close().await.unwrap();
    remote_https_client_b.close().await;

    let state_a_reconnected = lib_a.state().await.unwrap();
    let state_b_reconnected = lib_b.state().await.unwrap();
    assert!(version_covers(
        &state_b_reconnected.applied_version,
        &state_a_offline.applied_version
    ));
    assert_eq!(
        state_a_reconnected.item_count,
        state_b_reconnected.item_count
    );
    assert_eq!(
        lib_b.get(work_id.clone()).await.unwrap().properties[RATING100],
        json!(100)
    );
    let b_reconnected_view = lib_b.view_store().get(mount_view_id.clone()).await.unwrap();
    assert_eq!(
        b_reconnected_view.spec.presentation.layout,
        ViewLayout::Column
    );
    assert_eq!(
        b_reconnected_view.mount_plan_digest().unwrap().as_deref(),
        Some(initial_mount_digest.as_str())
    );

    // ------------------------------------------------------------------------
    // E01: Concurrent Conflicting `trove:view` Edits -> OCC Conflict Rejection
    //      without silent overwrite, followed by clean rebase & convergence!
    // ------------------------------------------------------------------------
    let shared_base_ver = lib_a.state().await.unwrap().applied_version;
    assert_eq!(
        shared_base_ver,
        lib_b.state().await.unwrap().applied_version
    );

    // Node A wins the race from `shared_base_ver`.
    let mut node_a_edit = lib_a.view_store().get(mount_view_id.clone()).await.unwrap();
    node_a_edit.spec.name = "Node A Concurrent Winner".into();
    lib_a
        .view_store()
        .replace(new_id(), Some(shared_base_ver.clone()), node_a_edit)
        .await
        .unwrap();

    // Sync to Node B so Node B's live state reflects Node A's commit.
    wait_until_converged(&node_a, &node_b, SYNC_WORKSPACE).await;

    // Node B tries to commit its stale concurrent draft against `shared_base_ver` -> MUST BE REJECTED!
    let mut node_b_stale_edit = lib_b.view_store().get(mount_view_id.clone()).await.unwrap();
    node_b_stale_edit.spec.name = "Node B Stale Overwrite Attempt".into();
    let occ_err = lib_b
        .view_store()
        .replace(new_id(), Some(shared_base_ver), node_b_stale_edit)
        .await
        .unwrap_err();
    assert!(
        matches!(
            occ_err.code,
            ErrorCode::Aborted | ErrorCode::FailedPrecondition
        ),
        "stale ViewStore::replace must reject with Aborted/FailedPrecondition, got {occ_err:?}"
    );
    // Verify ZERO silent overwrite!
    assert_eq!(
        lib_b
            .view_store()
            .get(mount_view_id.clone())
            .await
            .unwrap()
            .spec
            .name,
        "Node A Concurrent Winner"
    );

    // Node B re-reads fresh version, rebases, saves cleanly, and converges back to Node A!
    let fresh_ver = lib_b.state().await.unwrap().applied_version;
    let mut rebased = lib_b.view_store().get(mount_view_id.clone()).await.unwrap();
    rebased.spec.name = "Node B Resolved Rebased View".into();
    lib_b
        .view_store()
        .replace(new_id(), Some(fresh_ver), rebased)
        .await
        .unwrap();
    wait_until_converged(&node_a, &node_b, SYNC_WORKSPACE).await;

    assert_eq!(
        lib_a
            .view_store()
            .get(mount_view_id.clone())
            .await
            .unwrap()
            .spec
            .name,
        "Node B Resolved Rebased View"
    );
    assert_eq!(
        lib_b
            .view_store()
            .get(mount_view_id)
            .await
            .unwrap()
            .spec
            .name,
        "Node B Resolved Rebased View"
    );

    node_a.close().await.unwrap();
    server_b_reconnected.stop().await;
    node_b.close().await.unwrap();
}

// ============================================================================
// Synthetic Plugin for Management Acceptance Tests (Zero extra Cargo deps!)
// ============================================================================

type InventoryPageKey = (String, Option<String>);
type InventoryPageValue = Result<(Vec<Value>, Option<String>), (ErrorCode, String)>;
type DiscoverFileSpec = (String, String, Vec<u8>);
type DiscoverStep = (Vec<DiscoverFileSpec>, Vec<u8>);

#[derive(Default)]
struct SyntheticPluginState {
    /// Queued paid-sync membership pages keyed by `(collection, after_cursor)`.
    inventory_pages: BTreeMap<InventoryPageKey, InventoryPageValue>,
    /// Optional deterministic sticky barrier held during non-describe `discover_stream` (D04/D05).
    discover_gate: Option<(watch::Sender<bool>, watch::Receiver<bool>)>,
    /// Queued `(files, checkpoint)` steps for `discover_stream`.
    discover_steps: VecDeque<DiscoverStep>,
    /// File bytes by target id.
    file_bodies: BTreeMap<String, Vec<u8>>,
}

struct SyntheticPlugin {
    provider_id: String,
    artifact: String,
    supports_paid_sync: bool,
    state: Arc<Mutex<SyntheticPluginState>>,
    cancel_calls: Arc<AtomicU64>,
}

impl SyntheticPlugin {
    fn descriptor_json(&self) -> Value {
        let capabilities = if self.supports_paid_sync {
            json!([{
                "kind": "account_inventory",
                "version": 1,
                "formats": [
                    {"name": "creator", "version": 1},
                    {"name": "plan", "version": 1}
                ],
                "collections": [
                    {"id": COLLECTION_MEMBERSHIPS, "mode": "remote"}
                ],
                "cancellation": true
            }])
        } else {
            json!([])
        };
        json!({
            "version": 1,
            "provider": {
                "provider_id": self.provider_id,
                "artifact": self.artifact
            },
            "identity_format": {"name": "creator", "version": 1},
            "account_format": {"name": "account", "version": 1},
            "capabilities": capabilities
        })
    }
}

fn membership_observation_json(
    target_key: &str,
    display_name: &str,
    plan: &str,
    paid: Option<bool>,
    state: &str,
    expires_at_ms: Option<i64>,
) -> Value {
    json!({
        "kind": "membership",
        "membership": {
            "key": {
                "target": {"format": {"name": "creator", "version": 1}, "key": target_key},
                "plan": {"format": {"name": "plan", "version": 1}, "key": plan}
            },
            "label": plan,
            "target_display_name": display_name,
            "target_handle": format!("@{target_key}"),
            "paid": paid,
            "renews": true,
            "renews_at_ms": expires_at_ms,
            "expires_at_ms": expires_at_ms,
            "state": state
        }
    })
}

impl Plugin for SyntheticPlugin {
    fn manifest(&self) -> Manifest {
        let metadata = serde_json::to_vec(&ProviderManifestMetadata {
            view: None,
            discovery_stats: false,
            quality_upgrade: false,
            quality_views_only_v2: false,
            diagnostics: Vec::new(),
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/".into()),
                    initial_windows: vec![
                        SubscriptionInitialWindowKind::All,
                        SubscriptionInitialWindowKind::HeadOnly,
                    ],
                    default_initial_window: None,
                    video_qualities: Vec::new(),
                    filter_rebind: false,
                    author_username: false,
                    retry_scan: false,
                    continuous_history: false,
                    history_target: false,
                    manual_only: false,
                }],
            }),
        })
        .unwrap();
        let mut capabilities = vec!["discover".into(), "read".into()];
        if self.supports_paid_sync {
            capabilities.push("action".into());
        }
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.provider_id.clone(),
            artifact: self.artifact.clone(),
            capabilities,
            metadata,
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        if !self.supports_paid_sync {
            return Err(ConnectError::unimplemented("actions unsupported"));
        }
        check_action_request(&request)?;
        if request.action != "trove.integration.v1" {
            return Err(ConnectError::unimplemented("unknown integration action"));
        }
        check_echo(request.invocation.as_option(), &call.invocation)?;
        let req_digest = blake3::hash(&request.payload);
        let req_digest_arr: Vec<u8> = req_digest.as_bytes().to_vec();
        let envelope: Value = serde_json::from_slice(&request.payload)
            .map_err(|_| ConnectError::invalid_argument("invalid envelope json"))?;
        let method = envelope["request"]["method"]
            .as_str()
            .ok_or_else(|| ConnectError::invalid_argument("missing method"))?;

        let response_val = match method {
            "describe" => json!({
                "method": "describe",
                "value": self.descriptor_json()
            }),
            "account_inventory" => {
                let inner = &envelope["request"]["value"];
                let remote_account = inner["access"]["remote_account"].clone();
                let action_kind = inner["action"]["kind"]
                    .as_str()
                    .ok_or_else(|| ConnectError::invalid_argument("missing action.kind"))?;
                match action_kind {
                    "page" => {
                        let collection = inner["action"]["collection"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned();
                        let after = inner["action"]["after"].as_str().map(str::to_owned);
                        let page = {
                            let st = self.state.lock().await;
                            st.inventory_pages
                                .get(&(collection, after))
                                .cloned()
                                .unwrap_or_else(|| Ok((Vec::new(), None)))
                        };
                        match page {
                            Ok((rows, next)) => {
                                let snap_hash: Vec<u8> =
                                    blake3::hash(br#""snap-v1""#).as_bytes().to_vec();
                                json!({
                                    "method": "account_inventory",
                                    "value": {
                                        "remote_account": remote_account,
                                        "result": {
                                            "kind": "page",
                                            "value": {
                                                "rows": rows,
                                                "next": next,
                                                "snapshot": snap_hash
                                            }
                                        }
                                    }
                                })
                            }
                            Err((code, msg)) => return Err(ConnectError::new(code, msg)),
                        }
                    }
                    "cancel" => {
                        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
                        json!({
                            "method": "account_inventory",
                            "value": {
                                "remote_account": remote_account,
                                "result": {
                                    "kind": "cancel",
                                    "value": "sent"
                                }
                            }
                        })
                    }
                    _ => return Err(ConnectError::unimplemented("unsupported inventory action")),
                }
            }
            _ => {
                return Err(ConnectError::unimplemented(
                    "unsupported integration method",
                ));
            }
        };

        let resp_envelope = json!({
            "version": 1,
            "request_digest": req_digest_arr,
            "response": response_val
        });
        let payload = serde_json::to_vec(&resp_envelope)
            .map_err(|_| ConnectError::internal("failed to encode response envelope"))?;
        let response = ActionResponse {
            invocation: Some(call.invocation).into(),
            payload,
            ..Default::default()
        };
        check_action_response(&response)?;
        Ok(response)
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        if let Some(body) = self
            .state
            .lock()
            .await
            .file_bodies
            .get(&request.target)
            .cloned()
        {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target.clone(),
                    display_name: request
                        .target
                        .rsplit('/')
                        .next()
                        .unwrap_or(&request.target)
                        .to_owned(),
                    version: "v1".into(),
                    size: Some(body.len() as u64),
                    directory: false,
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }
        if request.describe_only {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target.clone(),
                    display_name: format!("Dir {}", request.target.replace('/', "_")),
                    version: "1".into(),
                    directory: true,
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }
        let gate = {
            let mut st = self.state.lock().await;
            st.discover_gate.take()
        };
        if let Some((entered_tx, mut release_rx)) = gate {
            let _ = entered_tx.send(true);
            let wait_release = async {
                while !*release_rx.borrow_and_update() {
                    if release_rx.changed().await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = wait_release => {}
                _ = call.cancelled.cancelled() => {
                    return Err(ConnectError::canceled("discover cancelled"));
                }
            }
        }
        let step = {
            let mut st = self.state.lock().await;
            st.discover_steps.pop_front()
        };
        let (files, checkpoint) = step.unwrap_or_else(|| (Vec::new(), b"cp-empty".to_vec()));
        {
            let mut st = self.state.lock().await;
            for (fid, _, bytes) in &files {
                st.file_bodies.insert(fid.clone(), bytes.clone());
            }
        }
        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            entry: Some(Target {
                id: request.target.clone(),
                display_name: format!("Dir {}", request.target.replace('/', "_")),
                version: "1".into(),
                directory: true,
                ..Default::default()
            })
            .into(),
            sequence: 1,
            r#final: true,
            targets: files
                .into_iter()
                .map(|(fid, name, bytes)| Target {
                    id: fid,
                    display_name: name,
                    version: "v1".into(),
                    size: Some(bytes.len() as u64),
                    directory: false,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        if matches!(
            request.incremental.start.as_ref(),
            Some(
                incremental_discovery::Start::Checkpoint(_)
                    | incremental_discovery::Start::Backfill(_)
            )
        ) {
            frame.candidate_checkpoint = checkpoint;
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let body = self
            .state
            .lock()
            .await
            .file_bodies
            .get(&request.target.id)
            .cloned()
            .unwrap_or_else(|| format!("synthetic-bytes:{}", request.target.id).into_bytes());
        let size = body.len() as u64;
        let end = request
            .length
            .map_or(Some(size), |len| request.offset.checked_add(len))
            .filter(|end| request.offset <= *end && *end <= size)
            .ok_or_else(|| ConnectError::out_of_range("range"))?;
        let mut frames = Vec::new();
        if request.offset < end {
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                offset: request.offset,
                data: body[request.offset as usize..end as usize].to_vec(),
                ..Default::default()
            }));
        }
        frames.push(Ok(ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: 2,
            offset: end,
            complete: true,
            ..Default::default()
        }));
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}

async fn attach_synthetic_plugin(
    host: &Arc<TroveHost>,
    sock_dir: &Path,
    provider_id: &str,
    supports_paid_sync: bool,
    state: Arc<Mutex<SyntheticPluginState>>,
    stop: PluginStop,
) -> (tokio::task::JoinHandle<std::io::Result<()>>, Arc<AtomicU64>) {
    let cancel_calls = Arc::new(AtomicU64::new(0));
    let socket = sock_dir.join(format!("plugin-{provider_id}.sock"));
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).unwrap();
    let plugin = SyntheticPlugin {
        provider_id: provider_id.into(),
        artifact: "v1-synthetic".into(),
        supports_paid_sync,
        state,
        cancel_calls: cancel_calls.clone(),
    };
    let server = PluginServer::new(plugin).unwrap();
    let task = tokio::spawn(async move { server.serve(listener, stop).await });
    let handle = host
        .files()
        .plugins()
        .register(Registration {
            plugin_id: provider_id.into(),
            artifact: "v1-synthetic".into(),
            endpoint: Endpoint::DevelopmentSocket(socket),
            startup_timeout: Duration::from_secs(10),
            shutdown_timeout: Duration::from_secs(5),
        })
        .await
        .unwrap();
    host.management().attach_plugin(handle, None).await.unwrap();
    (task, cancel_calls)
}

async fn create_account(host: &Arc<TroveHost>, provider: &str, remote_id: &str) -> String {
    let account_id = new_id();
    host.management()
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.clone(),
                        provider: provider.into(),
                        remote_id: remote_id.into(),
                        label: format!("Account {remote_id}"),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    host.management()
        .put_credential(
            &account_id,
            0,
            br#"{"version":1,"credentials":{"token":"synthetic-token"}}"#.to_vec(),
            &new_id(),
        )
        .await
        .unwrap();
    account_id
}

async fn create_source(
    host: &Arc<TroveHost>,
    node_id: &str,
    workspace_id: &str,
    provider: &str,
    target: &str,
) -> String {
    let source_id = new_id();
    host.management()
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: workspace_id.into(),
                        provider: provider.into(),
                        remote_id: target.into(),
                        entry_name: target.into(),
                        label: format!("Source {workspace_id}:{target}"),
                        execution_node_id: node_id.into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    source_id
}

struct EnsureSubSpec<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    provider: &'a str,
    target_key: &'a str,
    account_id: Option<&'a str>,
    route_policy: SubscriptionRoute,
    enabled: bool,
}

async fn ensure_sub(host: &Arc<TroveHost>, spec: EnsureSubSpec<'_>) -> SubscriptionEntry {
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: format!("Creator {}", spec.target_key),
        external_id: ExternalId {
            namespace: "creator".into(),
            value: spec.target_key.into(),
        },
        source_provider: spec.provider.into(),
        config: SubscriptionConfig {
            enabled: spec.enabled,
            interval_secs: 3600,
            manual_only: false,
            filters: Default::default(),
            route_policy: spec.route_policy,
            execution_node_id: spec.node_id.into(),
            parent_item_id: None,
            account_ref: spec.account_id.map(str::to_owned),
            initial_window: None,
        },
    };
    host.management()
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: spec.workspace_id.into(),
            command_id: new_id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
}

fn direct_route() -> RouteChoice {
    RouteChoice {
        selection: Some(route_choice::Selection::Direct(true)),
        ..Default::default()
    }
}

fn node_route(node: &str) -> RouteChoice {
    RouteChoice {
        selection: Some(route_choice::Selection::Node(node.into())),
        ..Default::default()
    }
}

fn obs_meta(seq: u64, gen_num: u64) -> ObservationMeta {
    ObservationMeta {
        attempt: 1,
        stage_instance: 1,
        observation_id: format!("obs-g{gen_num}"),
        sequence: seq,
        generation: gen_num,
    }
}

// ============================================================================
// TEST 2: E01 (Workspace Auth), C01–C04, D03 + D05 ProgressMeter & D06 Summary
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e01_c01_c04_d03_d05_d06_management_integration() {
    // Use `/tmp` tempdir so Unix domain socket paths always stay well within SUN_LEN (104 bytes on macOS).
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let host_root = root.path().join("host");
    let sock_dir = root.path().join("sock");
    let tls_dir = root.path().join("tls");
    std::fs::create_dir_all(&sock_dir).unwrap();
    std::fs::create_dir_all(&tls_dir).unwrap();
    let tls = TlsFixture::generate(&tls_dir);

    let host = TroveHost::initialize(host_config(&host_root))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    let admin = rpc::connect(&endpoints.management).await.unwrap();
    let node_id = host.files().platform().identity().await.unwrap();

    for ws in ["ws-alpha", "ws-beta"] {
        let lib = Library::local(host.files().owner(), ws);
        lib.catalog().initialize().await.unwrap();
        lib.view_store().initialize().await.unwrap();
    }

    // Seed distinct Works, Files, saved `trove:view`s, and warmed search indices in BOTH
    // `ws-alpha` and `ws-beta` on the SAME `Owner` to verify P0-1 cross-workspace isolation!
    let seed_ws_work = |ws: &'static str, title: &'static str, file_name: &'static str| {
        let owner = host.files().owner();
        async move {
            let lib = Library::local(owner, ws);
            let ts = 1_741_564_800_000i64;
            let pres = serde_json::to_value(PresentationFacts {
                original_name: Some(file_name.into()),
                ..Default::default()
            })
            .unwrap();
            let res = lib
                .apply(
                    new_id(),
                    None,
                    vec![
                        ItemMutation::Create {
                            temp_id: "w".into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                            title: title.into(),
                            properties: [
                                (SOURCE_PROVIDER.into(), "e01-isolation".into()),
                                (RATING100.into(), 80.into()),
                            ]
                            .into(),
                            file: None,
                        },
                        ItemMutation::Create {
                            temp_id: "a".into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                            title: file_name.into(),
                            properties: [
                                (MEDIA_KIND.into(), "image".into()),
                                (MEDIA_MIME.into(), "image/jpeg".into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                                (PAGE_ORDINAL.into(), 1.into()),
                                (TimeField::LatestImport.property().into(), ts.into()),
                            ]
                            .into(),
                            file: None,
                        },
                        ItemMutation::Create {
                            temp_id: "f".into(),
                            kind: ItemContentKind::File,
                            types: vec![FILE_TYPE.into()],
                            title: file_name.into(),
                            properties: Default::default(),
                            file: Some(ItemFile {
                                hash: blake3::hash(format!("{ws}:{file_name}").as_bytes())
                                    .to_hex()
                                    .to_string(),
                                size: 2048,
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
                            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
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
                                (CONFIRMED_PROPERTY.into(), true.into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                                (PRESENTATION_FACTS.into(), pres),
                            ]
                            .into(),
                            order: ItemOrderTarget::End,
                        },
                    ],
                )
                .await
                .unwrap();
            let mut works_spec = presets::app_builtin_views()
                .into_iter()
                .find(|v| matches!(v.spec.source, ViewSource::Works))
                .unwrap()
                .spec;
            works_spec.name = format!("Isolation View {ws}");
            let view_res = lib
                .view_store()
                .create(new_id(), None, works_spec, true)
                .await
                .unwrap();
            lib.catalog().rebuild_search().await.unwrap();
            (
                res.created_items["w"].clone(),
                view_res.created_items[CREATED_VIEW].clone(),
            )
        }
    };
    let (alpha_work_id, alpha_view_id) =
        seed_ws_work("ws-alpha", "Alpha Nebula Isolation Work", "alpha.jpg").await;
    let (beta_work_id, beta_view_id) =
        seed_ws_work("ws-beta", "Bravo Secret Isolation Work", "bravo.jpg").await;

    // Attach synthetic paid-sync plugin + basic plugin.
    let plugin_stop = PluginStop::new();
    let paid_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let basic_state = Arc::new(Mutex::new(SyntheticPluginState::default()));
    let (paid_task, cancel_calls) = attach_synthetic_plugin(
        &host,
        &sock_dir,
        PAID_PROVIDER,
        true,
        paid_state.clone(),
        plugin_stop.clone(),
    )
    .await;
    let (basic_task, _) = attach_synthetic_plugin(
        &host,
        &sock_dir,
        BASIC_PROVIDER,
        false,
        basic_state.clone(),
        plugin_stop.clone(),
    )
    .await;

    // ------------------------------------------------------------------------
    // E01: Workspace-Scoped Management Authorization over HTTPS/TLS + Pairing Isolation
    // ------------------------------------------------------------------------
    let mut alpha_jobs = Vec::new();
    for i in 0..3 {
        let src = create_source(
            &host,
            &node_id,
            "ws-alpha",
            BASIC_PROVIDER,
            &format!("a-{i}"),
        )
        .await;
        let cmd = new_id();
        host.management()
            .submit(Submit {
                command_id: cmd.clone(),
                source_id: src,
                artifact: "v1-synthetic".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        alpha_jobs.push(cmd);
    }
    let mut beta_jobs = Vec::new();
    for i in 0..2 {
        let src = create_source(
            &host,
            &node_id,
            "ws-beta",
            BASIC_PROVIDER,
            &format!("b-{i}"),
        )
        .await;
        let cmd = new_id();
        host.management()
            .submit(Submit {
                command_id: cmd.clone(),
                source_id: src,
                artifact: "v1-synthetic".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        beta_jobs.push(cmd);
    }

    // Snapshot Workspace B state BEFORE exposing Workspace A's HTTPS/TLS router!
    let direct_beta = Library::local(host.files().owner(), "ws-beta");
    let beta_state_before = direct_beta.state().await.unwrap();
    let beta_work_before = direct_beta.get(beta_work_id.clone()).await.unwrap();

    let scoped_server = PeerTlsServer::start_with_scoped_management(
        &host,
        "ws-alpha",
        &tls,
        "127.0.0.1:0".parse().unwrap(),
    )
    .await;
    let peer_client = Client::peer(&scoped_server.url(), tls.trusted_pem(), LIBRARY_TOKEN).unwrap();

    // ------------------------------------------------------------------------
    // P0-1: Shared-Owner Cross-Workspace Isolation over HTTPS/TLS
    //       (`ItemService`, `SearchService`, `ViewQueryService`, `ManagementService`)
    // ------------------------------------------------------------------------
    Box::pin(async {
        let remote_alpha = Library::new(peer_client.clone(), "ws-alpha");
        let remote_beta = Library::new(peer_client.clone(), "ws-beta");
        let space_beta = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "ws-beta".into(),
        };

        // Positive controls on `ws-alpha` over HTTPS/TLS succeed across all services:
        assert_eq!(
            remote_alpha
                .get(alpha_work_id.clone())
                .await
                .unwrap()
                .summary
                .title,
            "Alpha Nebula Isolation Work"
        );
        assert_eq!(
            remote_alpha
                .catalog()
                .search(SearchRequest {
                    text: "Alpha Nebula".into(),
                    scope: ItemQueryScope::All,
                    predicate: Default::default(),
                    after: String::new(),
                    limit: 16,
                })
                .await
                .unwrap()
                .hits
                .len(),
            1
        );
        let vq_alpha = ViewQueryClient::new(peer_client.clone(), "ws-alpha");
        assert_eq!(
            vq_alpha
                .query_saved_view_page(alpha_view_id.clone(), ViewQueryRequest::default(), &[])
                .await
                .unwrap()
                .rows
                .len(),
            1
        );
        assert_eq!(
            vq_alpha
                .resolve_work_members(alpha_work_id.clone(), ItemQueryScope::All, None, None)
                .await
                .unwrap()
                .members
                .len(),
            1
        );

        // Reverse cases on `ws-beta` MUST ALL fail closed (`PermissionDenied`)!
        assert_eq!(
            peer_client
                .item_state(space_beta.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            peer_client
                .item_get(GetItem {
                    space: space_beta.clone(),
                    item_id: beta_work_id.clone(),
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            peer_client
                .item_query(QueryItems {
                    space: space_beta.clone(),
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    after: String::new(),
                    limit: 16,
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            remote_beta
                .apply(
                    new_id(),
                    None,
                    vec![
                        ItemMutation::SetProperty {
                            item: ItemRef::Id(beta_work_id.clone()),
                            key: "trove.forbidden".into(),
                            value: Some("denied".into()),
                        },
                        ItemMutation::Delete {
                            item: ItemRef::Id(beta_work_id.clone()),
                        },
                    ],
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            remote_beta
                .catalog()
                .search(SearchRequest {
                    text: "Bravo Secret".into(),
                    scope: ItemQueryScope::All,
                    predicate: Default::default(),
                    after: String::new(),
                    limit: 16,
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            remote_beta
                .catalog()
                .search_readiness()
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        let vq_beta = ViewQueryClient::new(peer_client.clone(), "ws-beta");
        let default_works_spec = presets::app_builtin_views()
            .into_iter()
            .find(|v| matches!(v.spec.source, ViewSource::Works))
            .unwrap()
            .spec;
        assert_eq!(
            vq_beta
                .query_view_page(&default_works_spec, ViewQueryRequest::default(), &[])
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            vq_beta
                .query_saved_view_page(beta_view_id.clone(), ViewQueryRequest::default(), &[])
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            vq_beta
                .locate_view_anchor(
                    &default_works_spec,
                    ItemQueryScope::All,
                    ViewAnchor {
                        row_id: beta_work_id.clone(),
                        last_known_keys: None,
                    },
                    16,
                    &[],
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            vq_beta
                .resolve_work_members(beta_work_id.clone(), ItemQueryScope::All, None, None)
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
    })
    .await;

    // Ordinary library pairing token CANNOT be reused as Management proof!
    assert!(
        RemoteAuthorization::new(LIBRARY_TOKEN)
            .unwrap()
            .connect(&peer_client)
            .is_err(),
        "Library pairing token must be rejected as Management authorization"
    );

    // Wrong management token is rejected with PermissionDenied!
    let wrong_mgmt = RemoteAuthorization::new("wrong-management-token-0123456789abcdef")
        .unwrap()
        .connect(&peer_client)
        .unwrap();
    assert_eq!(
        wrong_mgmt
            .list_jobs(JobPage {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    // Valid management token scoped strictly to `ws-alpha`!
    let scoped_alpha = RemoteAuthorization::new(MANAGEMENT_TOKEN)
        .unwrap()
        .connect(&peer_client)
        .unwrap();
    let p1 = scoped_alpha
        .list_jobs(JobPage {
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(p1.jobs.len(), 2);
    assert!(p1.jobs.iter().all(|j| j.workspace_id == "ws-alpha"));
    assert!(!p1.next.is_empty());

    let p2 = scoped_alpha
        .list_jobs(JobPage {
            after: p1.next,
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(p2.jobs.len(), 1);
    assert!(p2.jobs.iter().all(|j| j.workspace_id == "ws-alpha"));
    assert!(p2.next.is_empty());

    // Cross-workspace requests MUST fail with PermissionDenied / NotFound (zero leakage)!
    assert_eq!(
        scoped_alpha
            .list_jobs(JobPage {
                workspace_id: Some("ws-beta".into()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .get_job(JobKey {
                command_id: beta_jobs[0].clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        scoped_alpha
            .get_job(JobKey {
                command_id: beta_jobs[0].clone(),
                workspace_id: Some("ws-beta".into()),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        scoped_alpha
            .list_subscriptions(ListSubscriptionsRequest {
                workspace_id: "ws-beta".into(),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    // Confirm Workspace B's state, version, and Work remain 100% unchanged after every cross-workspace attempt!
    let beta_state_after = direct_beta.state().await.unwrap();
    assert_eq!(
        beta_state_after.applied_version,
        beta_state_before.applied_version
    );
    assert_eq!(beta_state_after.change_head, beta_state_before.change_head);
    assert_eq!(beta_state_after.item_count, beta_state_before.item_count);
    assert_eq!(
        direct_beta.get(beta_work_id).await.unwrap(),
        beta_work_before
    );

    // ------------------------------------------------------------------------
    // C01: Provider Groups, Capability-Driven Subscription Config & Per-Provider Pagination
    // ------------------------------------------------------------------------
    let basic_acct = create_account(&host, BASIC_PROVIDER, "acct-basic").await;
    let sub_inherit = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: BASIC_PROVIDER,
            target_key: "creator/inherit",
            account_id: Some(&basic_acct),
            route_policy: SubscriptionRoute::Inherit,
            enabled: false,
        },
    )
    .await;
    let sub_direct = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: BASIC_PROVIDER,
            target_key: "creator/direct",
            account_id: Some(&basic_acct),
            route_policy: SubscriptionRoute::Direct,
            enabled: false,
        },
    )
    .await;
    let _sub_third = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: BASIC_PROVIDER,
            target_key: "creator/third",
            account_id: Some(&basic_acct),
            route_policy: SubscriptionRoute::Direct,
            enabled: false,
        },
    )
    .await;
    let _sub_missing = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: MISSING_PROVIDER,
            target_key: "creator/missing",
            account_id: None,
            route_policy: SubscriptionRoute::Inherit,
            enabled: false,
        },
    )
    .await;

    // Capability-driven subscription config exposed from manifest metadata!
    let caps = admin
        .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
            workspace_id: "ws-alpha".into(),
            provider_id: BASIC_PROVIDER.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let basic_cap = caps
        .providers
        .iter()
        .find(|p| p.provider_id == BASIC_PROVIDER)
        .expect("BASIC_PROVIDER capability");
    assert!(basic_cap.plugin_registered);
    let parsed_meta: ProviderManifestMetadata =
        serde_json::from_slice(&basic_cap.manifest_metadata).unwrap();
    let sub_caps = parsed_meta
        .subscriptions
        .expect("subscription capabilities");
    assert_eq!(
        sub_caps.targets[0].target_prefix.as_deref(),
        Some("creator/")
    );

    // Provider groups union: PAID_PROVIDER (empty addable!), BASIC_PROVIDER (3), MISSING_PROVIDER (1)!
    let groups_reply = admin
        .list_subscription_provider_groups(ListSubscriptionProviderGroupsRequest {
            workspace_id: "ws-alpha".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let by_provider: BTreeMap<String, SubscriptionProviderGroup> = groups_reply
        .groups
        .into_iter()
        .map(|g| (g.provider.clone(), g))
        .collect();
    assert!(by_provider[PAID_PROVIDER].plugin_available);
    assert!(by_provider[PAID_PROVIDER].supports_paid_sync);
    assert_eq!(by_provider[PAID_PROVIDER].subscription_count, 0);
    assert_eq!(by_provider[BASIC_PROVIDER].subscription_count, 3);
    assert!(!by_provider[BASIC_PROVIDER].supports_paid_sync);
    assert!(!by_provider[MISSING_PROVIDER].plugin_available);
    assert_eq!(
        by_provider[MISSING_PROVIDER].unavailable_reason.as_deref(),
        Some("plugin_not_registered")
    );

    // Independent per-provider pagination (`BASIC_PROVIDER`, limit=2 -> 2 + 1, zero missing-provider leak).
    let sub_p1 = admin
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-alpha".into(),
            provider: Some(BASIC_PROVIDER.into()),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(sub_p1.entries.len(), 2);
    assert!(!sub_p1.next.is_empty());
    let sub_p2 = admin
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-alpha".into(),
            provider: Some(BASIC_PROVIDER.into()),
            after: sub_p1.next,
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(sub_p2.entries.len(), 1);
    assert!(sub_p2.next.is_empty());
    for entry in sub_p1.entries.iter().chain(&sub_p2.entries) {
        let draft: SubscriptionDraft = serde_json::from_slice(&entry.draft_json).unwrap();
        assert_eq!(draft.source_provider, BASIC_PROVIDER);
    }

    // ------------------------------------------------------------------------
    // C04: Route Write-Only Subscription Masking & Effective Route Precedence
    // ------------------------------------------------------------------------
    let secret_sub_url = "https://routes.invalid/feed?token=super-secret-sub-token-999";
    let secret_node_pass = "super-secret-trojan-pass-888";
    let yaml_payload = format!(
        "proxies:\n  - {{ name: synthetic-exit-a, type: trojan, server: exit-a.invalid, port: 443, password: {secret_node_pass} }}\n"
    );
    admin
        .import_routes(RouteImport {
            subscription_id: "sub-feed-1".into(),
            url: secret_sub_url.into(),
            content: yaml_payload.into_bytes(),
            first_port: 24_000,
            ..Default::default()
        })
        .await
        .unwrap();
    let route_list = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let list = admin
                .list_routes(Empty::default())
                .await
                .unwrap()
                .into_owned();
            if !list.candidate_pending && list.subscriptions.len() == 1 {
                break list;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for staged route catalog to activate: {list:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    assert_eq!(route_list.subscriptions.len(), 1);
    assert_eq!(route_list.subscriptions[0].id, "sub-feed-1");
    assert_eq!(route_list.subscriptions[0].node_count, 1);
    assert_eq!(route_list.nodes.len(), 1);
    let imported_node_id = route_list.nodes[0].id.clone();

    // Strict write-only masking: neither secret URL token nor node password may EVER appear!
    let route_debug = format!("{route_list:?}");
    assert!(!route_debug.contains("super-secret-sub-token-999"));
    assert!(!route_debug.contains(secret_node_pass));

    // Effective route precedence BEFORE provider override:
    // - Inherit -> Unconfigured (NEVER silent Direct!)
    // - Direct -> SubscriptionConfig(Direct, ready=true)
    let eff_inherit = sub_inherit.effective_route.as_option().unwrap();
    assert_eq!(
        eff_inherit.source.as_known(),
        Some(EffectiveRouteSource::Unconfigured)
    );
    assert!(!eff_inherit.ready);
    assert_eq!(
        eff_inherit.unavailable_reason.as_deref(),
        Some("route_unconfigured")
    );
    let eff_direct = sub_direct.effective_route.as_option().unwrap();
    assert_eq!(
        eff_direct.source.as_known(),
        Some(EffectiveRouteSource::SubscriptionConfig)
    );
    assert!(eff_direct.ready);

    // Provider route override takes precedence over BOTH Inherit and Direct!
    let route_policy_id = new_id();
    host.management()
        .store
        .mutate(Mutation {
            command_id: new_id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::SubscriptionProviderRoute(
                    SubscriptionProviderRoute {
                        id: route_policy_id.clone(),
                        workspace_id: "ws-alpha".into(),
                        provider: BASIC_PROVIDER.into(),
                        route: Some(node_route(&imported_node_id)).into(),
                        inherit: false,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let sub_direct_key = sub_direct.key.into_option().unwrap();
    let after_override = admin
        .get_subscription(sub_direct_key.clone())
        .await
        .unwrap()
        .into_owned();
    let eff_override = after_override.effective_route.as_option().unwrap();
    assert_eq!(
        eff_override.source.as_known(),
        Some(EffectiveRouteSource::ProviderOverride)
    );
    assert_eq!(
        eff_override
            .choice
            .as_option()
            .and_then(|c| c.selection.as_ref()),
        Some(&route_choice::Selection::Node(imported_node_id))
    );

    // Switch provider override to Direct so RunNow can execute against SyntheticPlugin.
    host.management()
        .store
        .mutate(Mutation {
            command_id: new_id(),
            expected_revision: 1,
            record: Some(Record {
                value: Some(record::Value::SubscriptionProviderRoute(
                    SubscriptionProviderRoute {
                        id: route_policy_id,
                        workspace_id: "ws-alpha".into(),
                        provider: BASIC_PROVIDER.into(),
                        route: Some(direct_route()).into(),
                        inherit: false,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();

    // ------------------------------------------------------------------------
    // C02: RunSubscriptionNow Receipt, Idempotent Command Replay & Query
    // ------------------------------------------------------------------------
    admin
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(sub_direct_key.clone()).into(),
            checkpoint: b"cp-0".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let enabled_sub = admin
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            key: Some(sub_direct_key.clone()).into(),
            command_id: new_id(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    basic_state
        .lock()
        .await
        .discover_steps
        .push_back((Vec::new(), b"cp-1".to_vec()));
    host.management().start_scheduler("ws-alpha");

    let run_now_cmd = new_id();
    let receipt_1 = admin
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: run_now_cmd.clone(),
            key: Some(sub_direct_key.clone()).into(),
            expected_revision: enabled_sub.revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        matches!(receipt_1.status.as_str(), "accepted" | "reused"),
        "expected accepted/reused RunNow receipt, got {receipt_1:?}"
    );
    assert!(!receipt_1.run_command_id.is_empty());

    // Idempotent replay with the exact same request command_id returns the exact same `run_command_id`!
    let receipt_replay = admin
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: run_now_cmd.clone(),
            key: Some(sub_direct_key.clone()).into(),
            expected_revision: enabled_sub.revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(receipt_replay.duplicate);
    assert_eq!(receipt_replay.run_command_id, receipt_1.run_command_id);

    // Query by original command_id succeeds cleanly.
    let receipt_query = admin
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: run_now_cmd,
            key: Some(sub_direct_key.clone()).into(),
            expected_revision: enabled_sub.revision,
            query: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(receipt_query.run_command_id, receipt_1.run_command_id);

    // ------------------------------------------------------------------------
    // C03: Paid Subscription Sync Preview, Idempotent Apply & Safety Guards
    // ------------------------------------------------------------------------
    // 1) Non-capable provider rejected with FailedPrecondition.
    assert_eq!(
        admin
            .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
                workspace_id: "ws-alpha".into(),
                provider: BASIC_PROVIDER.into(),
                account_id: basic_acct,
                route: Some(direct_route()).into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );

    let paid_acct_a = create_account(&host, PAID_PROVIDER, "paid-remote-a").await;
    let paid_acct_b = create_account(&host, PAID_PROVIDER, "paid-remote-b").await;
    let _sub_existing = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: PAID_PROVIDER,
            target_key: "creator-existing",
            account_id: Some(&paid_acct_a),
            route_policy: SubscriptionRoute::Inherit,
            enabled: true,
        },
    )
    .await;
    let _sub_conflict = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: PAID_PROVIDER,
            target_key: "creator-conflict",
            account_id: Some(&paid_acct_b),
            route_policy: SubscriptionRoute::Inherit,
            enabled: true,
        },
    )
    .await;
    let sub_manual_stale = ensure_sub(
        &host,
        EnsureSubSpec {
            node_id: &node_id,
            workspace_id: "ws-alpha",
            provider: PAID_PROVIDER,
            target_key: "creator-manual-stale",
            account_id: Some(&paid_acct_a),
            route_policy: SubscriptionRoute::Inherit,
            enabled: true,
        },
    )
    .await;
    let manual_stale_key = sub_manual_stale.key.into_option().unwrap();

    let future_exp = 1_900_000_000_000i64;
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            Ok((
                vec![
                    membership_observation_json(
                        "creator-new",
                        "New Creator",
                        "gold",
                        Some(true),
                        "active",
                        Some(future_exp),
                    ),
                    membership_observation_json(
                        "creator-existing",
                        "Existing Creator",
                        "silver",
                        Some(true),
                        "active",
                        Some(future_exp),
                    ),
                ],
                Some("page-2".into()),
            )),
        );
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), Some("page-2".into())),
            Ok((
                vec![
                    membership_observation_json(
                        "creator-conflict",
                        "Conflict Creator",
                        "gold",
                        Some(true),
                        "active",
                        Some(future_exp),
                    ),
                    // Free/unpaid membership MUST be ignored!
                    membership_observation_json(
                        "creator-free",
                        "Free Follower",
                        "free",
                        Some(false),
                        "active",
                        None,
                    ),
                ],
                None,
            )),
        );
    }

    let preview = admin
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-alpha".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview.complete);
    assert_eq!(preview.indeterminate_count, 0);
    assert!(preview.warnings.is_empty());
    assert_eq!(preview.added_count, 1);
    assert_eq!(preview.existing_count, 1);
    assert_eq!(preview.conflict_count, 1);
    assert_eq!(
        preview.may_pause_count, 0,
        "manual subscriptions must NEVER be marked MayPause by paid sync"
    );

    let apply_cmd = new_id();
    let apply_req = ApplyPaidSubscriptionSyncRequest {
        command_id: apply_cmd,
        preview_id: preview.preview_id,
        node_id: preview.node_id,
        workspace_id: "ws-alpha".into(),
        provider: PAID_PROVIDER.into(),
        account_id: paid_acct_a.clone(),
        batch_id: preview.batch_id,
        rule_version: preview.rule_version,
        pause_missing: false,
        expect_complete: true,
        ..Default::default()
    };
    let apply_receipt = admin
        .apply_paid_subscription_sync(apply_req.clone())
        .await
        .unwrap()
        .into_owned();
    assert!(!apply_receipt.duplicate);
    assert_eq!(apply_receipt.created_count, 1);
    assert_eq!(apply_receipt.reused_count, 1);
    assert_eq!(apply_receipt.conflict_count, 1);
    assert_eq!(apply_receipt.paused_count, 0);
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);

    // Idempotent replay produces zero duplicate subscriptions!
    let apply_replay = admin
        .apply_paid_subscription_sync(apply_req)
        .await
        .unwrap()
        .into_owned();
    assert!(apply_replay.duplicate);
    assert_eq!(apply_replay.created_count, 1);

    // Manual stale subscription remains strictly enabled.
    let stale_after = admin
        .get_subscription(manual_stale_key)
        .await
        .unwrap()
        .into_owned();
    let stale_draft: SubscriptionDraft = serde_json::from_slice(&stale_after.draft_json).unwrap();
    assert!(stale_draft.config.enabled);

    // C03 Indeterminate paid row protection:
    // Complete paginated snapshot (`next: None`) containing rows with `paid: None` and
    // `state: "unknown"` MUST mark `complete == false`, report `indeterminate_count == 2` +
    // warnings, protect `creator-new` from `MayPause`, and reject `pause_missing: true` even
    // when the caller explicitly confirms `expect_complete: false`!
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            Ok((
                vec![
                    membership_observation_json(
                        "creator-existing",
                        "Existing Creator",
                        "silver",
                        Some(true),
                        "active",
                        Some(future_exp),
                    ),
                    // Managed subscription `creator-new` arrives with unknown paid flag (`paid: null`)!
                    membership_observation_json(
                        "creator-new",
                        "New Creator",
                        "gold",
                        None,
                        "active",
                        Some(future_exp),
                    ),
                    // Another row has unknown membership state (`state: "unknown"`)!
                    membership_observation_json(
                        "creator-unknown-state",
                        "Unknown State Creator",
                        "gold",
                        Some(true),
                        "unknown",
                        Some(future_exp),
                    ),
                    // A new confirmed paid creator can still be added safely with `pause_missing: false`.
                    membership_observation_json(
                        "creator-confirmed-safe",
                        "Confirmed Safe Creator",
                        "gold",
                        Some(true),
                        "active",
                        Some(future_exp),
                    ),
                ],
                None,
            )),
        );
    }
    let indet_preview = admin
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-alpha".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!indet_preview.complete);
    assert_eq!(indet_preview.indeterminate_count, 2);
    assert_eq!(
        indet_preview.incomplete_reason.as_deref(),
        Some("indeterminate_membership_rows")
    );
    assert!(
        indet_preview
            .warnings
            .iter()
            .any(|w| w.contains("pause_missing withheld") && w.contains("2 indeterminate")),
        "expected pause_missing withheld warning, got {:?}",
        indet_preview.warnings
    );
    assert_eq!(
        indet_preview.may_pause_count, 0,
        "indeterminate rows must protect managed subscriptions from MayPause"
    );
    // Attempting `pause_missing: true` MUST fail closed EVEN WITH `expect_complete: false`!
    let indet_pause_err = admin
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: new_id(),
            preview_id: indet_preview.preview_id.clone(),
            node_id: indet_preview.node_id.clone(),
            workspace_id: "ws-alpha".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            batch_id: indet_preview.batch_id.clone(),
            rule_version: indet_preview.rule_version,
            pause_missing: true,
            expect_complete: false,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(indet_pause_err.code, ErrorCode::FailedPrecondition);

    // Applying with `pause_missing: false, expect_complete: false` adds confirmed targets safely
    // while keeping `creator-new` enabled and triggering ZERO upstream unsubscribes!
    let safe_indet_apply = admin
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: new_id(),
            preview_id: indet_preview.preview_id,
            node_id: indet_preview.node_id,
            workspace_id: "ws-alpha".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            batch_id: indet_preview.batch_id,
            rule_version: indet_preview.rule_version,
            pause_missing: false,
            expect_complete: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(safe_indet_apply.created_count, 1);
    assert_eq!(safe_indet_apply.paused_count, 0);
    assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);
    let paid_subs_after = admin
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: "ws-alpha".into(),
            provider: Some(PAID_PROVIDER.into()),
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let creator_new_draft = paid_subs_after
        .entries
        .iter()
        .map(|e| serde_json::from_slice::<SubscriptionDraft>(&e.draft_json).unwrap())
        .find(|d| d.external_id.value == "creator-new")
        .expect("creator-new managed subscription must remain");
    assert!(
        creator_new_draft.config.enabled,
        "indeterminate paid row must NEVER pause managed subscription"
    );

    // Safety guard on incomplete remote inventory (page 2 fails -> complete=false, pause_missing blocked!).
    {
        let mut st = paid_state.lock().await;
        st.inventory_pages.clear();
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), None),
            Ok((
                vec![membership_observation_json(
                    "creator-existing",
                    "Existing Creator",
                    "silver",
                    Some(true),
                    "active",
                    Some(future_exp),
                )],
                Some("page-2".into()),
            )),
        );
        st.inventory_pages.insert(
            (COLLECTION_MEMBERSHIPS.into(), Some("page-2".into())),
            Err((ErrorCode::Unavailable, "simulated remote timeout".into())),
        );
    }
    let incomplete_preview = admin
        .preview_paid_subscriptions(PaidSubscriptionPreviewRequest {
            workspace_id: "ws-alpha".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a.clone(),
            route: Some(direct_route()).into(),
            preview_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!incomplete_preview.complete);
    let blocked_err = admin
        .apply_paid_subscription_sync(ApplyPaidSubscriptionSyncRequest {
            command_id: new_id(),
            preview_id: incomplete_preview.preview_id,
            node_id: incomplete_preview.node_id,
            workspace_id: "ws-alpha".into(),
            provider: PAID_PROVIDER.into(),
            account_id: paid_acct_a,
            batch_id: incomplete_preview.batch_id,
            rule_version: incomplete_preview.rule_version,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(blocked_err.code, ErrorCode::FailedPrecondition);

    // ------------------------------------------------------------------------
    // D03 + D05: ProgressMeter Multi-Stage, 1 Hz Stall & Retry Accounting
    // ------------------------------------------------------------------------
    for path in [
        ExecutionPath::LocalImport,
        ExecutionPath::NasDownload,
        ExecutionPath::MacProxy,
    ] {
        let clock = Arc::new(TestMonotonicClock::new());
        let mut meter = ProgressMeter::new(clock.clone(), path);
        meter.set_targets_final(true);

        // Parallel SourceDownload (10 MiB/s) + Transfer (5 MiB/s) on same 100 MiB asset:
        assert!(meter.observe_frame(
            obs_meta(1, 1),
            vec![
                TargetObservation::running(
                    "asset-1",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    0,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    obs_meta(1, 1),
                ),
                TargetObservation::running(
                    "asset-1",
                    TaskPhase::Transfer,
                    TaskUnit::Bytes,
                    0,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    obs_meta(1, 1),
                ),
            ],
        ));
        for sec in 1..=5u64 {
            clock.advance_secs(1);
            let seq = sec + 1;
            assert!(meter.observe_frame(
                obs_meta(seq, 1),
                vec![
                    TargetObservation::running(
                        "asset-1",
                        TaskPhase::SourceDownload,
                        TaskUnit::Bytes,
                        10 * sec * MIB,
                        Some(100 * MIB),
                        TaskTotalKind::Exact,
                        obs_meta(seq, 1),
                    ),
                    TargetObservation::running(
                        "asset-1",
                        TaskPhase::Transfer,
                        TaskUnit::Bytes,
                        5 * sec * MIB,
                        Some(100 * MIB),
                        TaskTotalKind::Exact,
                        obs_meta(seq, 1),
                    ),
                ],
            ));
        }
        let par = meter.snapshot();
        assert_eq!(par.stage_meters.len(), 2);
        assert_ne!(par.total, Some(200 * MIB));
        assert_eq!(
            par.eta_seconds,
            Some(15),
            "critical-path ETA = max(5s, 15s)"
        );

        // 1 Hz stall detection: 6 ticks with zero delta -> Stalled, rate=0.0, ETA=None!
        for _ in 0..6 {
            clock.advance_secs(1);
            meter.sample_tick();
        }
        let stalled = meter.snapshot();
        assert_eq!(stalled.waiting_reason, ProgressWaitingReason::Stalled);
        assert_eq!(stalled.rate_per_sec, Some(0.0));
        assert_eq!(stalled.eta_seconds, None);

        // Post-transfer Verify/Publish & disconnect stay capped <= 99%; terminal Succeeded reaches 100%.
        clock.advance_secs(1);
        assert!(meter.observe_target(TargetObservation::running(
            "asset-1",
            TaskPhase::Publish,
            TaskUnit::Items,
            1,
            Some(1),
            TaskTotalKind::Exact,
            obs_meta(20, 1),
        )));
        assert!(meter.snapshot().percent.unwrap() <= 99);
        meter.mark_disconnected();
        let disc = meter.snapshot();
        assert!(disc.observation_stale);
        assert!(disc.percent.unwrap() <= 99);
        meter.mark_terminal(TaskState::Succeeded);
        assert_eq!(meter.snapshot().percent, Some(100));
    }

    // D02/D03: Parallel stage-instance isolation (non-focused targets passing `stage_instance = 0`
    // MUST retain independent 5s rates, ETAs, and retry bytes without spurious baseline resets!).
    {
        let clock = Arc::new(TestMonotonicClock::new());
        let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
        let frame_meta = |seq: u64, stage_instance: u64| ObservationMeta {
            attempt: 1,
            stage_instance,
            observation_id: "obs-stage-iso".into(),
            sequence: seq,
            generation: 1,
        };
        let mut a_done = 0u64;
        let mut b_done = 0u64;
        for sec in 0u64..=5 {
            if sec > 0 {
                clock.advance_secs(1);
                a_done += 4 * MIB;
                b_done += 8 * MIB;
            }
            let seq = sec + 1;
            let focus_a = sec % 2 == 0;
            assert!(meter.observe_frame(
                frame_meta(seq, if focus_a { 10 } else { 20 }),
                vec![
                    TargetObservation::running(
                        "target-a",
                        TaskPhase::SourceDownload,
                        TaskUnit::Bytes,
                        a_done,
                        Some(100 * MIB),
                        TaskTotalKind::Exact,
                        frame_meta(seq, if focus_a { 10 } else { 0 }),
                    ),
                    TargetObservation::running(
                        "target-b",
                        TaskPhase::SourceDownload,
                        TaskUnit::Bytes,
                        b_done,
                        Some(200 * MIB),
                        TaskTotalKind::Exact,
                        frame_meta(seq, if focus_a { 0 } else { 20 }),
                    ),
                ],
            ));
            if sec >= 1 {
                let snap = meter.snapshot();
                assert_eq!(snap.targets["target-a"].stage_instance, 10);
                assert_eq!(snap.targets["target-b"].stage_instance, 20);
                assert_eq!(
                    snap.targets["target-a"].waiting_reason,
                    ProgressWaitingReason::None
                );
                assert_eq!(
                    snap.targets["target-b"].waiting_reason,
                    ProgressWaitingReason::None
                );
            }
        }
        let at_5s = meter.snapshot();
        assert_eq!(at_5s.targets["target-a"].eta_seconds, Some(20));
        assert_eq!(at_5s.targets["target-b"].eta_seconds, Some(20));
        assert_eq!(at_5s.eta_seconds, Some(20));

        // Retry on target-b (`stage_instance` 20 -> 21, 40 -> 30 MiB) isolates target-a completely!
        clock.advance_secs(1);
        a_done += 4 * MIB;
        assert!(meter.observe_frame(
            frame_meta(7, 21),
            vec![
                TargetObservation::running(
                    "target-a",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    a_done,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    frame_meta(7, 0),
                ),
                TargetObservation::running(
                    "target-b",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    30 * MIB,
                    Some(200 * MIB),
                    TaskTotalKind::Exact,
                    frame_meta(7, 21),
                ),
            ],
        ));
        let at_6s = meter.snapshot();
        assert_eq!(at_6s.targets["target-a"].stage_instance, 10);
        assert_eq!(
            at_6s.targets["target-a"].waiting_reason,
            ProgressWaitingReason::None
        );
        assert_eq!(at_6s.targets["target-a"].eta_seconds, Some(19));
        assert_eq!(at_6s.targets["target-a"].bytes_retried, 0);
        assert_eq!(at_6s.targets["target-b"].stage_instance, 21);
        assert_eq!(
            at_6s.targets["target-b"].waiting_reason,
            ProgressWaitingReason::Estimating
        );

        clock.advance_secs(1);
        a_done += 4 * MIB;
        assert!(meter.observe_frame(
            frame_meta(8, 10),
            vec![
                TargetObservation::running(
                    "target-a",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    a_done,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    frame_meta(8, 10),
                ),
                TargetObservation::running(
                    "target-b",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    44 * MIB,
                    Some(200 * MIB),
                    TaskTotalKind::Exact,
                    frame_meta(8, 0),
                ),
            ],
        ));
        let at_7s = meter.snapshot();
        assert_eq!(at_7s.targets["target-a"].bytes_retried, 0);
        assert_eq!(at_7s.targets["target-b"].bytes_retried, 10 * MIB);
        assert_eq!(at_7s.targets["target-b"].eta_seconds, Some(39));
    }

    // D04 Live 500ms zero-speed heartbeat vs disconnect + D05 Pause -> Resume by original `run_command_id`!
    Box::pin(async {
        let d05_source =
            create_source(&host, &node_id, "ws-alpha", BASIC_PROVIDER, "d04-d05-live").await;
        let d05_cmd = new_id();
        admin
            .submit_job(Submit {
                command_id: d05_cmd.clone(),
                source_id: d05_source,
                artifact: "v1-synthetic".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();

        // Unstarted pending job cannot be resumed yet.
        assert_eq!(
            admin
                .resume_job(JobKey {
                    command_id: d05_cmd.clone(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition
        );

        let (entered_tx, mut entered_rx) = watch::channel(false);
        let (_release_tx, release_rx) = watch::channel(false);
        {
            let mut st = basic_state.lock().await;
            st.discover_gate = Some((entered_tx, release_rx));
        }
        let started = admin
            .start_job(Start {
                command_id: d05_cmd.clone(),
                anonymous: true,
                route: Some(direct_route()).into(),
                return_on_admission: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(started.command_id, d05_cmd);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !*entered_rx.borrow_and_update() {
                entered_rx
                    .changed()
                    .await
                    .expect("discover_gate entered channel closed unexpectedly");
            }
        })
        .await
        .expect("d04/d05 job entered discover_gate");

        // D04: Watch live progress over real Connect RPC while job sits idle at 0 B/s!
        // Server MUST emit periodic ~500ms live heartbeat frames (`observation_status == Live`,
        // `!observation_stale`, strictly increasing `sequence`, advancing `sampled_at_ms`,
        // zero fabricated bytes) so clients distinguish healthy 0 B/s liveness from disconnect!
        let mut live_watch = admin
            .watch_job_progress(JobKey {
                command_id: d05_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let hb0 = tokio::time::timeout(Duration::from_secs(2), live_watch.message())
            .await
            .expect("initial live frame timeout")
            .unwrap()
            .expect("live stream open")
            .to_owned_message();
        assert_eq!(
            hb0.observation_status.as_known(),
            Some(ProgressObservationStatus::Live)
        );
        assert!(!hb0.observation_stale);
        let mut prev_seq = hb0.sequence;
        let mut prev_ts = hb0.sampled_at_ms.unwrap_or(0);
        let mut heartbeats_seen = 0u32;
        for _ in 0..3 {
            let hb = tokio::time::timeout(Duration::from_millis(950), live_watch.message())
                .await
                .expect("live 500ms zero-speed heartbeat MUST arrive within < 1s (no false disconnect!)")
                .unwrap()
                .expect("live stream must stay open while running")
                .to_owned_message();
            assert_eq!(
                hb.observation_status.as_known(),
                Some(ProgressObservationStatus::Live)
            );
            assert!(!hb.observation_stale);
            assert!(
                hb.sequence > prev_seq,
                "live heartbeat sequence must advance ({prev_seq} -> {})",
                hb.sequence
            );
            let ts = hb.sampled_at_ms.expect("heartbeat sampled_at_ms");
            assert!(
                ts >= prev_ts,
                "live heartbeat sampled_at_ms must not regress ({prev_ts} -> {ts})"
            );
            assert_eq!(hb.bytes_done_total, 0, "live heartbeat must never fabricate bytes");
            prev_seq = hb.sequence;
            prev_ts = ts;
            heartbeats_seen += 1;
        }
        assert_eq!(heartbeats_seen, 3);
        drop(live_watch);

        // D05: Pause active job -> Resume by ORIGINAL `run_command_id` -> completes cleanly!
        let paused = admin
            .pause_job(JobKey {
                command_id: d05_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(paused.command_id, d05_cmd);
        assert_eq!(paused.state, "paused");
        assert!(paused.paused_by_user);
        let paused_rev = paused.revision.unwrap_or(0);

        {
            let mut st = basic_state.lock().await;
            st.discover_steps.push_back((
                vec![
                    ("d05/img1.bin".into(), "img1.bin".into(), b"d05-payload-1".to_vec()),
                    ("d05/img2.bin".into(), "img2.bin".into(), b"d05-payload-2".to_vec()),
                ],
                b"cp-d05-resumed".to_vec(),
            ));
        }
        let resumed = admin
            .resume_job(JobKey {
                command_id: d05_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(resumed.command_id, d05_cmd);
        assert!(!resumed.paused_by_user);
        assert!(resumed.revision.unwrap_or(0) > paused_rev);

        let finished = admin
            .wait_job(JobKey {
                command_id: d05_cmd.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(finished.command_id, d05_cmd);
        assert_eq!(finished.state, "completed");
        assert_eq!(finished.published_files, 2);

        // Terminal completed job rejects ResumeJob cleanly; unknown job returns NotFound.
        assert_eq!(
            admin
                .resume_job(JobKey {
                    command_id: d05_cmd,
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition
        );
        assert_eq!(
            admin
                .resume_job(JobKey {
                    command_id: new_id(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::NotFound
        );
    })
    .await;

    // D05 retry accounting: 40 MiB -> regress to 30 MiB -> advance to 50 MiB => completed=50 MiB, bytes_retried=10 MiB!
    {
        let clock = Arc::new(TestMonotonicClock::new());
        let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
        meter.set_targets_final(true);
        assert!(meter.observe_target(TargetObservation::running(
            "retry-target",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            40 * MIB,
            Some(100 * MIB),
            TaskTotalKind::Exact,
            obs_meta(1, 1),
        )));
        clock.advance_secs(1);
        assert!(meter.observe_target(TargetObservation::running(
            "retry-target",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            30 * MIB,
            Some(100 * MIB),
            TaskTotalKind::Exact,
            obs_meta(2, 1),
        )));
        clock.advance_secs(1);
        assert!(meter.observe_target(TargetObservation::running(
            "retry-target",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            50 * MIB,
            Some(100 * MIB),
            TaskTotalKind::Exact,
            obs_meta(3, 1),
        )));
        // Stale sequence (seq=2 < 3) must be rejected cleanly!
        assert!(!meter.observe_target(TargetObservation::running(
            "retry-target",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            10 * MIB,
            Some(100 * MIB),
            TaskTotalKind::Exact,
            obs_meta(2, 1),
        )));
        let snap = meter.snapshot();
        assert_eq!(snap.completed, 50 * MIB);
        assert_eq!(snap.bytes_retried, 10 * MIB);
        assert_eq!(snap.targets["retry-target"].bytes_retried, 10 * MIB);
    }

    // ------------------------------------------------------------------------
    // D06: JobResultsSummary Exact Distinct File vs Work Counts
    // ------------------------------------------------------------------------
    let mut skip_fail = Vec::new();
    for i in 0..119 {
        skip_fail.push(JobResult {
            target_key: format!("skip-{i}"),
            outcome: "skipped".into(),
            ..Default::default()
        });
    }
    for i in 0..5 {
        skip_fail.push(JobResult {
            target_key: format!("fail-{i}"),
            outcome: "failed".into(),
            ..Default::default()
        });
    }
    let zero_import_summary = summarize_job_results(&skip_fail, 0, "complete", &BTreeMap::new());
    assert_eq!(zero_import_summary.processed_count, 124);
    assert_eq!(zero_import_summary.skipped_count, 119);
    assert_eq!(zero_import_summary.failed_count, 5);
    assert_eq!(zero_import_summary.imported_file_count, 0);
    assert_eq!(zero_import_summary.imported_work_count, 0);

    // Mixed batch: 3 projected files mapped to 2 distinct Works (f1+f2 -> w1, f3 -> w2),
    // 1 projected file missing a Work mapping (f4), 1 unprojected file (f5),
    // 1 unchanged, 1 quarantined, 1 directory -> exact distinct File vs Work counts!
    let mixed_results = vec![
        JobResult {
            target_key: "t1".into(),
            outcome: "created".into(),
            file_id: Some("f1".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "t2".into(),
            outcome: "created".into(),
            file_id: Some("f2".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "t3".into(),
            outcome: "updated".into(),
            file_id: Some("f3".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "t4".into(),
            outcome: "created".into(),
            file_id: Some("f4-unmapped".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "t5".into(),
            outcome: "created".into(),
            file_id: Some("f5-unprojected".into()),
            projected: false,
            ..Default::default()
        },
        JobResult {
            target_key: "t6".into(),
            outcome: "unchanged".into(),
            file_id: Some("f6-unchanged".into()),
            projected: true,
            ..Default::default()
        },
        JobResult {
            target_key: "t7".into(),
            outcome: "quarantined".into(),
            file_id: Some("f7-quar".into()),
            quarantined: true,
            projected: false,
            ..Default::default()
        },
        JobResult {
            target_key: "t8".into(),
            outcome: "created".into(),
            directory: true,
            projected: true,
            ..Default::default()
        },
    ];
    let mut work_map = BTreeMap::new();
    work_map.insert("f1".into(), vec!["work-1".into()]);
    work_map.insert("f2".into(), vec!["work-1".into()]);
    work_map.insert("f3".into(), vec!["work-2".into()]);

    let mixed_summary = summarize_job_results(&mixed_results, 0, "complete", &work_map);
    assert_eq!(mixed_summary.imported_file_count, 4); // f1, f2, f3, f4-unmapped (projected added/updated)
    assert_eq!(mixed_summary.imported_work_count, 2); // distinct work-1 & work-2!
    assert_eq!(mixed_summary.unchanged_count, 1);
    assert_eq!(mixed_summary.quarantined_count, 1);
    assert_eq!(mixed_summary.directory_count, 1);
    assert_eq!(mixed_summary.missing_mapping_count, 2); // f4-unmapped + f5-unprojected!

    // D06: Batch member highlighting (`batch_member_ids` on an existing Work that gained 1 new
    //      image, plus `pending_sync` visibility & focused media sequence navigation)!
    Box::pin(async {
        let lib_alpha = Arc::new(Library::local(host.files().owner(), "ws-alpha"));
        let day_old = 1_741_478_400_000i64;
        let day_new = 1_741_564_800_000i64;
        let d06_created = lib_alpha
            .apply(
                new_id(),
                None,
                vec![
                    ItemMutation::Create {
                        temp_id: "w_exist".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                        title: "Existing Work Gaining 1 New Image".into(),
                        properties: [(SOURCE_PROVIDER.into(), "d06-fixture".into())].into(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "a_old".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                        title: "Pre-existing Image".into(),
                        properties: [
                            (MEDIA_KIND.into(), "image".into()),
                            (MEDIA_MIME.into(), "image/jpeg".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                            (PAGE_ORDINAL.into(), 1.into()),
                            (TimeField::LatestImport.property().into(), day_old.into()),
                        ]
                        .into(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "f_old".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: "existing-old.jpg".into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: blake3::hash(b"d06-old-img").to_hex().to_string(),
                            size: 1024,
                            media_type: "image/jpeg".into(),
                        }),
                    },
                    ItemMutation::Create {
                        temp_id: "a_new".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                        title: "Newly Added Batch Image".into(),
                        properties: [
                            (MEDIA_KIND.into(), "image".into()),
                            (MEDIA_MIME.into(), "image/png".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                            (PAGE_ORDINAL.into(), 2.into()),
                            (TimeField::LatestImport.property().into(), day_new.into()),
                        ]
                        .into(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "f_new".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: "added-batch-new.png".into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: blake3::hash(b"d06-new-img").to_hex().to_string(),
                            size: 2048,
                            media_type: "image/png".into(),
                        }),
                    },
                    ItemMutation::Link {
                        temp_id: "wa_old".into(),
                        parent: ItemRef::Temp("w_exist".into()),
                        child: ItemRef::Temp("a_old".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "af_old".into(),
                        parent: ItemRef::Temp("a_old".into()),
                        child: ItemRef::Temp("f_old".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [
                            (CONFIRMED_PROPERTY.into(), true.into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "wa_new".into(),
                        parent: ItemRef::Temp("w_exist".into()),
                        child: ItemRef::Temp("a_new".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "af_new".into(),
                        parent: ItemRef::Temp("a_new".into()),
                        child: ItemRef::Temp("f_new".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [
                            (CONFIRMED_PROPERTY.into(), true.into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        let d06_work_id = d06_created.created_items["w_exist"].clone();
        let d06_new_file_id = d06_created.created_items["f_new"].clone();
        let pending_sync_file_id = "remote-file-pending-sync".to_owned();

        let (batch_spec, batch_ctx) = build_batch_view_context(
            "run-d06-existing-work",
            std::slice::from_ref(&d06_work_id),
            std::slice::from_ref(&d06_new_file_id),
            std::slice::from_ref(&pending_sync_file_id),
        )
        .unwrap();
        assert!(batch_ctx.has_pending_sync);
        assert_eq!(batch_ctx.batch_member_ids, vec![d06_new_file_id.clone()]);

        let batch_session = LiveViewSession::start_with_batch_context(
            "bench-d06-batch",
            batch_spec.clone(),
            batch_ctx.clone(),
            lib_alpha.clone(),
        )
        .unwrap();
        let mut batch_u = batch_session.updates();
        batch_session
            .dispatch(ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .await
            .unwrap();
        let batch_snap = wait_ui_snapshot!(batch_u, |v: &trove_ui::view_session::ViewSnapshot| {
            v.phase == ViewPhase::Ready
        });
        // Must show ONLY the batch Work (never unrelated works like `alpha_work_id`!).
        assert_eq!(batch_snap.rows.len(), 1);
        assert_eq!(batch_snap.rows[0].row_id, d06_work_id);
        assert_eq!(
            batch_snap.rows[0].highlighted_member_ids,
            vec![d06_new_file_id.clone()],
            "existing Work gaining 1 new image must highlight ONLY the new batch member"
        );
        assert!(
            batch_snap.rows[0]
                .badges
                .iter()
                .any(|b| b.key == "batch.new_member")
        );
        let surfaced_ctx = batch_snap
            .batch_context
            .as_ref()
            .expect("batch_context must be surfaced");
        assert!(surfaced_ctx.has_pending_sync);
        assert_eq!(
            surfaced_ctx.pending_sync_file_ids,
            vec![pending_sync_file_id]
        );

        // Media sequence anchored on this batch automatically opens on the newly added member (index 1)!
        let batch_seq = resolve_media_sequence_for_source(
            &lib_alpha,
            "bench-d06-batch",
            1,
            MediaSequenceSource::Batch {
                context: Box::new(batch_ctx),
                spec: Box::new(batch_spec),
                scope: ItemQueryScope::All,
                read_version: None,
            },
            Some(&d06_work_id),
            None,
            None,
            16,
        )
        .await
        .unwrap();
        assert_eq!(batch_seq.group_index, 0);
        assert_eq!(batch_seq.member_index, 1);
        assert_eq!(
            batch_seq
                .window
                .sequence
                .get(batch_seq.group_index, batch_seq.member_index)
                .unwrap()
                .file_id,
            d06_new_file_id
        );
        batch_session.close().await.unwrap();
    })
    .await;

    // Clean shutdown of servers, plugins, and host.
    peer_client.close().await;
    scoped_server.stop().await;
    plugin_stop.cancel();
    host.close().await.unwrap();
    let _ = paid_task.await;
    let _ = basic_task.await;
}
