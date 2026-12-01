use super::*;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{path::PathBuf, sync::Arc};
use trove_management::{Management, ManagementStore, account_private::*, api, rpc};
use weft_core::{
    CancellationToken,
    files::FileStore,
    items::*,
    lan,
    managed_files::ManagedFiles,
    peer::{PeerScope, PeerService},
};
use weft_host_logging::Logging;
use weft_ingest::IngestRuntime;
use weft_plugin_host::Host;
use weft_storage::Store;

#[path = "private_pull/cli.rs"]
mod cli;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn private(value: &impl serde::Serialize) -> PrivateAccountInput {
    PrivateAccountInput {
        private_json: serde_json::to_vec(value).unwrap(),
        ..Default::default()
    }
}

// A real local Management router and Owner. No subscription scheduler, plugins,
// business CAS or NAS volume are opened by this credential-only fixture.
struct Node {
    _root: tempfile::TempDir,
    pool: Arc<Store>,
    owner: Arc<Owner>,
    management: Arc<Management>,
    files: Arc<ManagedFiles>,
    plugins: Arc<Host>,
    logging: Arc<Logging>,
    stop: tokio_util::sync::CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    socket: PathBuf,
    workspace: String,
}

impl Node {
    async fn open(pg: Option<(&str, &str)>, workspace: &str) -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let sqlite = format!("sqlite:{}", root.path().join("owner.db").display());
        let url = pg.map(|(url, _)| url).unwrap_or(&sqlite);
        if pg.is_none() {
            Owner::migrate(url).await.unwrap();
        }
        let pool = Arc::new(Store::open_existing(url).await.unwrap());
        if let Some((_, expected)) = pg {
            assert_eq!(pool.identity().await.unwrap(), expected);
            // The production NAS open checks this before opening Management.
            crate::schema::require_management(&pool).await.unwrap();
        }
        assert!(pool.pairing_restore().await.unwrap().is_empty());
        let owner = Owner::open_existing(url).await.unwrap();
        let mut store = ManagementStore::open(&pool).await.unwrap();
        store.attach_owner(&owner);
        store.bind_private_pull_workspace(workspace).unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("unused-cas")).unwrap(),
        ));
        let plugins = Arc::new(Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                pool.clone(),
                files.clone(),
                root.path().join("staging"),
                weft_ingest::Config {
                    provider_capacity: plugins.capacity(),
                    lease_ms: 3000,
                    call_timeout: WAIT,
                    max_staging_bytes: 1 << 20,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(root.path().join("logs"), "warn").unwrap());
        let management = Management::new(
            store,
            pool.clone(),
            ingest,
            plugins.clone(),
            None,
            logging.clone(),
        );
        let socket = root.path().join("management.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let server = tokio::spawn(rpc::serve_local(management.clone(), listener, stop.clone()));
        Self {
            _root: root,
            pool,
            owner,
            management,
            files,
            plugins,
            logging,
            stop,
            server,
            socket,
            workspace: workspace.into(),
        }
    }

    async fn close(self) {
        self.stop.cancel();
        self.server.await.unwrap().unwrap();
        self.management.close().await.unwrap();
        drop(self.management);
        self.plugins.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        Arc::try_unwrap(self.pool)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

struct Peer {
    client: Client,
    stop: CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    observer: tokio::task::JoinHandle<()>,
    connections: Arc<AtomicUsize>,
    private_calls: Arc<AtomicUsize>,
}

impl Peer {
    async fn start(node: &Node) -> Self {
        let token = id();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert = cert.pem();
        let config = lan::LanConfig::from_pem(
            cert.as_bytes(),
            signing_key.serialize_pem().as_bytes(),
            &token,
        )
        .unwrap();
        let authorize = crate::retention::authorizer(&token);
        let private_calls = Arc::new(AtomicUsize::new(0));
        let calls = private_calls.clone();
        let router = weft_account_private::PrivateService::register(
            node.owner.clone(),
            Arc::new(move |ctx| {
                authorize(ctx)?;
                if !matches!(
                    ctx.path(),
                    Some(
                        "/weft.account_private.v1.AccountPrivateService/PrivatePage"
                            | "/weft.account_private.v1.AccountPrivateService/PrivateAck"
                    )
                ) {
                    return Err(connectrpc::ConnectError::permission_denied(
                        "pull-only source",
                    ));
                }
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }),
            connectrpc::Router::new(),
        );
        let router = PeerService::new(
            node.owner.clone(),
            PeerScope {
                app_id: APP_ID.into(),
                workspace_id: node.workspace.clone(),
            },
        )
        .unwrap()
        .register(router);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        // Count TCP handshakes without inspecting the encrypted TLS stream.
        let observed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::peer(
            &format!("https://{}", observed.local_addr().unwrap()),
            &cert,
            &token,
        )
        .unwrap();
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        let observer = tokio::spawn(async move {
            let mut streams = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    Some(done)=streams.join_next() => { done.unwrap(); }
                    stream=observed.accept() => {
                        let (mut downstream,_)=stream.unwrap();
                        accepted.fetch_add(1,Ordering::Relaxed);
                        streams.spawn(async move {
                            let mut server=tokio::net::TcpStream::connect(upstream).await.unwrap();
                            let _=tokio::io::copy_bidirectional(&mut downstream,&mut server).await;
                        });
                    }
                }
            }
            streams.shutdown().await;
        });
        let server = tokio::spawn(lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(router),
            stop.clone(),
            config,
        ));
        Self {
            client,
            stop,
            server,
            observer,
            connections,
            private_calls,
        }
    }
    async fn close(self) {
        self.client.close().await;
        self.stop.cancel();
        self.server.await.unwrap().unwrap();
        self.observer.await.unwrap();
    }
}

fn account_key(id: &str) -> Key {
    Key {
        kind: "account".into(),
        id: id.into(),
        ..Default::default()
    }
}
fn state_key(id: &str) -> AccountKey {
    AccountKey {
        account_id: id.into(),
        ..Default::default()
    }
}

async fn enrollment(source: &Node, dest: &Node) -> AcceptPull {
    let client = rpc::connect(&source.socket).await.unwrap();
    let mut create = mutation();
    let account_id = match create
        .record
        .as_option_mut()
        .unwrap()
        .value
        .as_mut()
        .unwrap()
    {
        record::Value::Account(account) => {
            account.remote_id = id();
            account.id.clone()
        }
        _ => unreachable!(),
    };
    client.mutate(create).await.unwrap();
    client
        .put_credential(CredentialWrite {
            command_id: id(),
            account_id: account_id.clone(),
            context_json: br#"{"credentials":{"synthetic":"initial"}}"#.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let record = client
        .get(account_key(&account_id))
        .await
        .unwrap()
        .into_owned();
    let Some(record::Value::Account(account)) = record.value else {
        panic!("Account required")
    };
    let request = GrantRequest {
        account_id: account.id.clone(),
        peer_id: dest.owner.identity().to_owned(),
    };
    let grant = client
        .issue_private_grant(private(&request))
        .await
        .unwrap()
        .into_owned();
    let receipt: GrantReceipt = serde_json::from_slice(&grant.private_json).unwrap();
    AcceptPull {
        binding_id: id(),
        destination_node: dest.owner.identity().into(),
        destination_workspace: dest.workspace.clone(),
        source_node: source.owner.identity().into(),
        source_workspace: source.workspace.clone(),
        expected_binding_revision: 0,
        issuance: Issuance {
            request,
            provider: account.provider.clone(),
            remote_id: account.remote_id.clone(),
            receipt,
        },
        account: AccountPrivateBinding {
            account_id: account.id,
            command_id: id(),
            provider: account.provider,
            remote_id: account.remote_id,
            label: "synthetic receiver".into(),
            enabled: true,
            expected_account_revision: 0,
        },
    }
}

fn key(input: &AcceptPull) -> PullKey {
    PullKey {
        binding_id: input.binding_id.clone(),
        expected_revision: 1,
        destination_node: input.destination_node.clone(),
        destination_workspace: input.destination_workspace.clone(),
    }
}
fn accept(input: &AcceptPull) -> PrivateAccountInput {
    private(&json!({"account_pull_only":input}))
}

async fn pull(node: &Node, input: &AcceptPull) -> Result<PullReceipt, connectrpc::ConnectError> {
    let reply = rpc::connect(&node.socket)
        .await?
        .sync_private_pull(private(&key(input)))
        .await?
        .into_owned();
    Ok(serde_json::from_slice(&reply.private_json).unwrap())
}

async fn issuer_status(node: &Node, request: &GrantRequest) -> IssuerAck {
    let reply = rpc::connect(&node.socket)
        .await
        .unwrap()
        .private_ack_status(private(request))
        .await
        .unwrap()
        .into_owned();
    let ack: IssuerAck = serde_json::from_slice(&reply.private_json).unwrap();
    assert_eq!(ack.owner, node.owner.identity());
    assert_eq!(ack.progress.scope.account_id, request.account_id);
    assert_eq!(ack.progress.scope.space.workspace_id, WORKSPACE_ID);
    assert_eq!(ack.progress.scope.space.app_id, APP_ID);
    assert_eq!(ack.progress.peer_id, request.peer_id);
    assert_eq!(ack.progress.resource, CREDENTIAL_RESOURCE);
    ack
}

async fn evidence(source: &Node, dest: &Node, input: &AcceptPull, receipt: &PullReceipt) -> Value {
    let client = rpc::connect(&dest.socket).await.unwrap();
    let account_id = &input.account.account_id;
    let dest_record = client
        .get(account_key(account_id))
        .await
        .unwrap()
        .into_owned();
    let Some(record::Value::Account(account)) = dest_record.value else {
        panic!("Account required")
    };
    assert_eq!(account.provider, input.account.provider);
    assert_eq!(account.remote_id, input.account.remote_id);
    let dest_state = client
        .credential_state(state_key(account_id))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(dest_state.phase, api::CredentialPhase::Ready);
    let progress = issuer_status(source, &input.issuance.request)
        .await
        .progress;
    assert_eq!(
        progress.status,
        weft_account_private::PrivateSyncStatus::Synced
    );
    let applied = receipt.applied.as_ref().unwrap();
    let acknowledged = progress.acknowledged.as_ref().unwrap();
    assert_eq!(
        (&applied.epoch, applied.position),
        (&acknowledged.epoch, acknowledged.position)
    );
    assert_eq!(Some(&applied.digest), progress.acknowledged_digest.as_ref());
    assert!(source.pool.pairing_restore().await.unwrap().is_empty());
    assert!(dest.pool.pairing_restore().await.unwrap().is_empty());
    json!({"source_node":source.owner.identity(),"destination_node":dest.owner.identity(),
        "source_workspace":source.workspace,"destination_workspace":dest.workspace,"binding_id":input.binding_id,
        "account":account,"account_revision":dest_record.revision,"credential_state":dest_state,
        "bootstrap":{"resource":CREDENTIAL_RESOURCE,"cursor":{"epoch":applied.epoch,"position":applied.position},"digest":applied.digest},
        "issuer_ack":{"progress":progress},"through":receipt.through,"confirmed":receipt.confirmed})
}

async fn admitted(dest: &Node, input: &AcceptPull) {
    let admin = rpc::connect(&dest.socket).await.unwrap();
    let response = admin
        .accept_private_binding(accept(input))
        .await
        .unwrap()
        .into_owned();
    let r: BindingReceipt = serde_json::from_slice(&response.private_json).unwrap();
    assert_eq!((r.binding_revision, r.account_revision), (1, 1));
    let status = admin
        .credential_state(state_key(&input.account.account_id))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status.phase, api::CredentialPhase::Bootstrapping);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_tls_sources_acknowledge_only_their_own_accounts() {
    let dest = Node::open(None, "catalog-scope-lab").await;
    let a = Node::open(None, "subscriptions-v4").await;
    let b = Node::open(None, "subscriptions-v4").await;
    let pa = Peer::start(&a).await;
    let pb = Peer::start(&b).await;
    let local = rpc::connect(&dest.socket).await.unwrap();
    let inputs = [enrollment(&a, &dest).await, enrollment(&b, &dest).await];
    let mut mismatch = inputs[0].clone();
    mismatch.source_node = b.owner.identity().into();
    let error = local
        .accept_private_binding(accept(&mismatch))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    assert_eq!(
        local
            .get(account_key(&mismatch.account.account_id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let mut wrong_account = inputs[0].clone();
    wrong_account.issuance.remote_id = id();
    assert_eq!(
        local
            .accept_private_binding(accept(&wrong_account))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        local
            .get(account_key(&wrong_account.account.account_id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let pending = issuer_status(&a, &inputs[0].issuance.request)
        .await
        .progress;
    assert!(pending.acknowledged.is_none() && pending.acknowledged_digest.is_none());
    admitted(&dest, &inputs[0]).await;
    admitted(&dest, &inputs[0]).await;
    let unavailable = pull(&dest, &inputs[0]).await.err().unwrap();
    assert_eq!(unavailable.code, ErrorCode::FailedPrecondition);
    dest.management
        .store
        .attach_private_pull_source(a.owner.identity(), &pa.client)
        .unwrap();
    dest.management
        .store
        .attach_private_pull_source(b.owner.identity(), &pb.client)
        .unwrap();
    admitted(&dest, &inputs[1]).await;
    let wrong_peer =
        weft_account_private::private_pull_once(&dest.owner, &pb.client, &inputs[0].binding_id, 1)
            .await
            .unwrap_err();
    assert_eq!(wrong_peer.code, ErrorCode::PermissionDenied);
    assert_eq!(pb.private_calls.load(Ordering::Relaxed), 0);
    assert!(
        issuer_status(&a, &inputs[0].issuance.request)
            .await
            .progress
            .acknowledged
            .is_none()
    );
    let items = ItemSpaceKey {
        app_id: APP_ID.into(),
        workspace_id: a.workspace.clone(),
    };
    let source_client = Client::direct(a.owner.clone());
    source_client
        .item_apply(ApplyItems {
            space: items.clone(),
            command_id: id(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "private-fixture".into(),
                kind: ItemContentKind::Metadata,
                title: "unrelated item".into(),
                types: vec![DIRECTORY_TYPE.into()],
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    assert!(source_client.item_state(items.clone()).await.unwrap().head > 0);
    for (source, input) in [(&a, &inputs[0]), (&b, &inputs[1])] {
        let first = pull(&dest, input).await.unwrap();
        assert_eq!((first.confirmed, first.has_more), (1, false));
        evidence(source, &dest, input, &first).await;
        let replay = pull(&dest, input).await.unwrap();
        assert_eq!(replay.confirmed, 0);
        assert_eq!(replay.applied, first.applied);
    }
    assert_eq!(dest.owner.item_state(items).await.unwrap().head, 0);
    let changed = &inputs[0];
    let issuing = rpc::connect(&a.socket).await.unwrap();
    issuing
        .put_credential(CredentialWrite {
            account_id: changed.account.account_id.clone(),
            command_id: id(),
            expected_revision: 1,
            context_json: br#"{"credentials":{"synthetic":"updated"}}"#.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let updated = pull(&dest, changed).await.unwrap();
    assert_eq!(updated.confirmed, 1);
    evidence(&a, &dest, changed, &updated).await;
    let mut wrong_scope = enrollment(&a, &dest).await;
    wrong_scope.source_workspace = "different-source".into();
    admitted(&dest, &wrong_scope).await;
    assert!(pull(&dest, &wrong_scope).await.is_err());
    assert!(
        issuer_status(&a, &wrong_scope.issuance.request)
            .await
            .progress
            .acknowledged
            .is_none()
    );
    assert_eq!(
        local
            .credential_state(state_key(&wrong_scope.account.account_id))
            .await
            .unwrap()
            .into_owned()
            .phase,
        api::CredentialPhase::Bootstrapping
    );
    issuing
        .revoke_private_grant(PrivateGrantKey {
            grant_id: changed.issuance.receipt.grant_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        pull(&dest, changed).await.err().unwrap().code,
        ErrorCode::PermissionDenied
    );
    local
        .revoke_private_pull(private(&key(&inputs[1])))
        .await
        .unwrap();
    assert!(pull(&dest, &inputs[1]).await.is_err());
    for peer in [&pa, &pb] {
        assert!(peer.private_calls.load(Ordering::Relaxed) >= 3);
        assert_eq!(peer.connections.load(Ordering::Relaxed), 1);
    }
    drop(local);
    drop(issuing);
    source_client.close().await;
    pa.close().await;
    pb.close().await;
    dest.close().await;
    a.close().await;
    b.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "operator-provided, stopped synthetic receiver PG; retains admitted account for frozen Host reopen"]
async fn handoff_to_frozen_receiver() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated receiver PostgreSQL URL");
    let db = url::Url::parse(&url).unwrap();
    assert!(
        matches!(db.scheme(), "postgres" | "postgresql")
            && matches!(db.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
    );
    let owner = std::env::var("TROVE_TEST_PULL_RECEIVER_OWNER").unwrap();
    let workspace = std::env::var("TROVE_TEST_PULL_RECEIVER_WORKSPACE").unwrap();
    let artifact = PathBuf::from(std::env::var_os("TROVE_TEST_PULL_RECEIPT").unwrap());
    assert!(artifact.is_absolute() && !artifact.exists());
    let report = pg_pull(&url, &owner, &workspace).await;
    write(&artifact, &serde_json::to_vec_pretty(&report).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "fresh, dedicated empty PostgreSQL database for credential admission"]
async fn admit_into_empty_local_pg() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    let address = url::Url::parse(&url).unwrap();
    assert!(matches!(
        address.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    crate::schema::require_empty(&url).await.unwrap();
    Owner::migrate(&url).await.unwrap();
    let platform = Store::open_existing(&url).await.unwrap();
    ManagementStore::open(&platform).await.unwrap();
    let owner = platform.identity().await.unwrap();
    platform.close().await.unwrap();
    pg_pull(&url, &owner, "catalog-scope-lab").await;
}

async fn pg_pull(url: &str, owner: &str, workspace: &str) -> Value {
    let source = Node::open(None, "subscriptions-v4").await;
    let dest = Node::open(Some((url, owner)), workspace).await;
    let peer = Peer::start(&source).await;
    dest.management
        .store
        .attach_private_pull_source(source.owner.identity(), &peer.client)
        .unwrap();
    let input = enrollment(&source, &dest).await;
    admitted(&dest, &input).await;
    let receipt = pull(&dest, &input).await.unwrap();
    assert_eq!(receipt.confirmed, 1);
    let replay = pull(&dest, &input).await.unwrap();
    assert_eq!(replay.confirmed, 0);
    assert_eq!(replay.applied, receipt.applied);
    let report = evidence(&source, &dest, &input, &receipt).await;
    peer.close().await;
    dest.close().await;
    source.close().await;
    report
}
