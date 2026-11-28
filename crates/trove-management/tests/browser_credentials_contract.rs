#![cfg(unix)]
#![forbid(unsafe_code)]
//! Product contracts with real SQLite, Management, UDS and loopback HTTP.
//! Synthetic material only; no CLI, provider subprocess, external site or mock RPC.

#[path = "browser_rule_support/provider.rs"]
mod provider;
#[path = "browser_rule_support/rules.rs"]
mod rules;
use reqwest::{Client, Method, StatusCode};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, TransactionOptions, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::UnixListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::{
    CredentialRefreshCode, CredentialRefreshOutcome as Outcome, CredentialRefreshReceipt, unix_ms,
};
use trove_management::{
    Management, ManagementStore, api,
    browser_credentials::{Config, Connection, Session},
    rpc,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::Host;
use weft_storage::Store;

const TIMEOUT: Duration = Duration::from_secs(5);
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const COOKIE: &str = "auth_token=fixture-refreshed; ct0=fixture-csrf";
const USER_AGENT: &str = "fixture-browser-agent";

#[test]
fn native_capacity_failure_retains_the_public_resource_exhausted_code() {
    let error = trove_management::browser_credentials::Error::Native(
        trove_browser_helper::native::Error::ResourceExhausted,
    );
    assert_eq!(error.code(), CredentialRefreshCode::ResourceExhausted);
}

// Real SDK development sockets carry explicitly registered declarations.
// No provider subprocess, external site or credentials are involved.
struct Fixture {
    root: tempfile::TempDir,
    database: String,
    platform: Arc<Store>,
    management: Arc<Management>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    files: Arc<ManagedFiles>,
    logging: Arc<Logging>,
    socket: PathBuf,
    transport_stop: CancellationToken,
    server: Option<JoinHandle<std::io::Result<()>>>,
    account: api::Account,
    node_id: String,
    context: Value,
    providers: std::sync::Mutex<Vec<provider::Registered>>,
}

impl Fixture {
    async fn open() -> Self {
        let root = tempfile::Builder::new()
            .prefix("bcred-")
            .tempdir_in("/tmp")
            .unwrap();
        let database = format!("sqlite:{}", root.path().join("data.db").display());
        let platform = Arc::new(Store::open(&database).await.unwrap());
        let node_id = platform.identity().await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                IngestConfig {
                    provider_capacity: Default::default(),
                    lease_ms: 3000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 4 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let host = Arc::new(Host::new());
        let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        );
        let account = api::Account {
            id: uuid::Uuid::now_v7().to_string(),
            provider: "trove.alpha".into(),
            remote_id: "user-selected-display-identity".into(),
            label: "Selected browser account".into(),
            enabled: true,
            ..Default::default()
        };
        management
            .store
            .mutate(mutation(&account, 0))
            .await
            .unwrap();
        let context = json!({
            "version": 1,
            "credentials": {"kind": "session", "cookie": "auth_token=fixture-old"},
            "filters": {"include_tags": ["preserved"], "tag_match": "exact"},
            "web_base": "https://alpha.example/",
            "static_base": "https://static.alpha.example/",
            "request_interval_ms": 1234,
            "since_id": "9007199254740993"
        });
        management
            .store
            .put_credential(
                &account.id,
                0,
                serde_json::to_vec(&context).unwrap(),
                &::uuid::Uuid::now_v7().to_string(),
            )
            .await
            .unwrap();
        let socket = root.path().join("management.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let transport_stop = CancellationToken::new();
        let server = Some(tokio::spawn(rpc::serve_local(
            management.clone(),
            listener,
            transport_stop.clone(),
        )));
        let fixture = Self {
            root,
            database,
            platform,
            management,
            ingest,
            host,
            files,
            logging,
            socket,
            transport_stop,
            server,
            account,
            node_id,
            context,
            providers: Default::default(),
        };
        fixture.register_browser("trove.alpha").await;
        fixture
    }

    async fn register_browser(&self, provider: &str) {
        let server = provider::Registered::start(
            &self.management,
            self.root.path(),
            provider,
            "fixture-v1",
            Some(rules::declaration(provider)),
        )
        .await;
        self.providers.lock().unwrap().push(server);
    }

    async fn start(&self) -> (Arc<Session>, Connection) {
        let client = tokio::time::timeout(TIMEOUT, rpc::connect(&self.socket))
            .await
            .unwrap()
            .unwrap();
        let session = Session::start(
            client,
            Config {
                account_id: self.account.id.clone(),
                extension_origin: ORIGIN.into(),
                listen: ([127, 0, 0, 1], 0).into(),
            },
        );
        let connection = tokio::time::timeout(TIMEOUT, session.connection())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(connection.target.node_id, self.node_id);
        assert_eq!(connection.target.account_id, self.account.id);
        (session, connection)
    }

    async fn status(&self) -> api::CredentialStatus {
        // Exercise the live Management endpoint, not the secret fixture query.
        let client = rpc::connect(&self.socket).await.unwrap();
        client
            .credential_state(api::AccountKey {
                account_id: self.account.id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
    }

    async fn stored(&self) -> (u64, Value) {
        stored(self.platform.connection(), &self.account.id).await
    }

    async fn stop_transport(&mut self) {
        self.transport_stop.cancel();
        tokio::time::timeout(TIMEOUT, self.server.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        // serve_local has joined all accepted connections; this socket is ours.
        std::fs::remove_file(&self.socket).unwrap();
    }

    fn restart_transport(&mut self) {
        assert!(self.server.is_none());
        let listener = UnixListener::bind(&self.socket).unwrap();
        self.transport_stop = CancellationToken::new();
        self.server = Some(tokio::spawn(rpc::serve_local(
            self.management.clone(),
            listener,
            self.transport_stop.clone(),
        )));
    }

    async fn finish(mut self) {
        self.stop_transport().await;
        self.management.close().await.unwrap();
        self.host.close().await.unwrap();
        for provider in self.providers.into_inner().unwrap() {
            provider.close().await;
        }
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        Arc::try_unwrap(self.platform)
            .ok()
            .expect("all Management database borrowers closed")
            .close()
            .await
            .unwrap();
        self.root.close().unwrap();
    }
}

fn mutation(account: &api::Account, expected_revision: u64) -> api::Mutation {
    api::Mutation {
        command_id: uuid::Uuid::now_v7().to_string(),
        expected_revision,
        record: Some(api::Record {
            value: Some(api::record::Value::Account(account.clone().into())),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

// There is no secret read RPC. This fixture reads the actual synthetic projection.
async fn stored(db: &impl ConnectionTrait, account_id: &str) -> (u64, Value) {
    use weft_account_private::{AccountPrivateScope, PrivateKey, private_read_in};
    use weft_storage::items::ItemSpaceKey;
    let view = private_read_in(
        db,
        &PrivateKey {
            scope: AccountPrivateScope {
                space: ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "accounts".into(),
                },
                account_id: account_id.into(),
            },
            resource: "credentials".into(),
        },
    )
    .await
    .unwrap();
    (
        view.revision,
        serde_json::from_slice(view.ready_payload().unwrap()).unwrap(),
    )
}

async fn lock_metadata(platform: &Store) -> DatabaseTransaction {
    let tx = platform
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let changed = tx
        .execute(
            Query::update()
                .table(Alias::new("trove_management_metadata"))
                .value(Alias::new("sequence"), Expr::col(Alias::new("sequence")))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    tx
}

fn http() -> Client {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(TIMEOUT)
        .build()
        .unwrap()
}

struct BrowserRequest {
    id: String,
    bytes: Vec<u8>,
}

fn request(connection: &Connection) -> BrowserRequest {
    let id = uuid::Uuid::now_v7().to_string();
    let now = unix_ms().unwrap();
    let value = json!({
        "version": 1, "request_id": id, "session_id": connection.target.session_id,
        "provider": "trove.alpha", "origin": "https://alpha.example",
        "captured_at_ms": now,
        "expires_at_ms": std::cmp::min(now + 60_000, connection.expires_at_ms),
        "rule_ref": connection.target.rule_ref,
        "materials": rules::materials(json!({"cookie": COOKIE, "user_agent": USER_AGENT}))
    });
    BrowserRequest {
        id,
        bytes: serde_json::to_vec(&value).unwrap(),
    }
}

async fn http_json(
    client: &Client,
    connection: &Connection,
    method: Method,
    path: &str,
    body: Option<&[u8]>,
    expected: StatusCode,
) -> Value {
    let mut request = client
        .request(method, format!("{}{path}", connection.endpoint))
        .bearer_auth(&connection.capture_token)
        .header("origin", ORIGIN);
    if let Some(body) = body {
        request = request
            .header("content-type", "application/json")
            .body(body.to_vec());
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), expected);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body = response.bytes().await.unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    for secret in [
        "fixture-old",
        "fixture-refreshed",
        "fixture-csrf",
        USER_AGENT,
    ] {
        assert!(
            !text.contains(secret),
            "public HTTP response exposed fixture material"
        );
    }
    serde_json::from_slice(&body).unwrap()
}

async fn post(client: &Client, connection: &Connection, request: &BrowserRequest) -> Value {
    http_json(
        client,
        connection,
        Method::POST,
        "/v1/browser/credentials",
        Some(&request.bytes),
        StatusCode::ACCEPTED,
    )
    .await
}

async fn receipt_when(
    session: &Session,
    ready: impl Fn(&Outcome) -> bool,
) -> CredentialRefreshReceipt {
    let mut states = session.states();
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let snapshot = states.borrow_and_update().clone();
            if let Some(receipt) = snapshot.receipt
                && ready(&receipt.outcome)
            {
                return receipt;
            }
            assert!(!snapshot.closed, "session closed before expected receipt");
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("bounded public Session observation")
}

fn terminal(outcome: &Outcome) -> bool {
    matches!(
        outcome,
        Outcome::Updated { .. }
            | Outcome::Rejected { .. }
            | Outcome::Unconfirmed { .. }
            | Outcome::Cancelled
    )
}

async fn closed_http(client: &Client, connection: &Connection) {
    assert!(
        client
            .get(format!(
                "{}/v1/browser/credential-target",
                connection.endpoint
            ))
            .bearer_auth(&connection.capture_token)
            .header("origin", ORIGIN)
            .send()
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_target_refresh_commits_once_preserves_context_and_closes() {
    let fixture = Fixture::open().await;
    let (session, connection) = fixture.start().await;
    let client = http();
    let target = http_json(
        &client,
        &connection,
        Method::GET,
        "/v1/browser/credential-target",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(target["account_id"], fixture.account.id);
    assert_eq!(target["remote_id"], fixture.account.remote_id);
    assert_eq!(target["node_id"], fixture.node_id);
    assert_eq!(target["account_revision"], "1");
    assert_eq!(target["credential_revision"], "1");
    let input = request(&connection);
    assert_eq!(
        post(&client, &connection, &input).await["request_id"],
        input.id
    );
    let receipt = receipt_when(&session, terminal).await;
    assert_eq!(receipt.request_id, input.id);
    assert!(
        matches!(receipt.outcome, Outcome::Updated { credential_revision } if credential_revision == "2")
    );
    let repeated = post(&client, &connection, &input).await;
    assert_eq!(
        repeated["outcome"],
        json!({"state":"updated", "credential_revision":"2"})
    );
    let readback = http_json(
        &client,
        &connection,
        Method::GET,
        &format!("/v1/browser/credentials/{}", input.id),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(readback, repeated);
    let status = fixture.status().await;
    assert!(status.present);
    assert_eq!(status.revision, 2);
    let mut expected = fixture.context.clone();
    expected["credentials"] = json!({"kind":"session", "cookie":COOKIE, "user_agent":USER_AGENT});
    assert_eq!(fixture.stored().await, (2, expected));
    session.begin_close();
    tokio::time::timeout(TIMEOUT, session.close())
        .await
        .unwrap()
        .unwrap();
    session.wait_stopped().await.unwrap();
    assert!(session.snapshot().closed);
    assert!(!session.snapshot().accepting);
    assert!(session.snapshot().failure.is_none());
    closed_http(&client, &connection).await;
    assert_eq!(fixture.status().await.revision, 2);
    drop(session);
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_account_and_credential_competitors_are_rejected_without_overwrite() {
    let fixture = Fixture::open().await;
    let client = http();
    for change_account in [false, true] {
        let (session, connection) = fixture.start().await;
        if change_account {
            let mut edited = fixture.account.clone();
            edited.label = "Selection changed after prepare".into();
            fixture
                .management
                .store
                .mutate(mutation(
                    &edited,
                    connection.target.account_revision.parse().unwrap(),
                ))
                .await
                .unwrap();
        } else {
            let mut competing = fixture.context.clone();
            competing["credentials"]["cookie"] = json!("auth_token=fixture-competing");
            fixture
                .management
                .store
                .put_credential(
                    &fixture.account.id,
                    connection.target.credential_revision.parse().unwrap(),
                    serde_json::to_vec(&competing).unwrap(),
                    &::uuid::Uuid::now_v7().to_string(),
                )
                .await
                .unwrap();
        }
        let before = fixture.stored().await;
        let input = request(&connection);
        post(&client, &connection, &input).await;
        let receipt = receipt_when(&session, terminal).await;
        assert!(matches!(
            receipt.outcome,
            Outcome::Rejected {
                code: CredentialRefreshCode::Conflict
            }
        ));
        let receipt = http_json(
            &client,
            &connection,
            Method::GET,
            &format!("/v1/browser/credentials/{}", input.id),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            receipt["outcome"],
            json!({"state":"rejected", "code":"conflict"})
        );
        assert_eq!(fixture.stored().await, before);
        let close = tokio::time::timeout(TIMEOUT, session.close())
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(close.code(), CredentialRefreshCode::Conflict));
        assert!(matches!(
            session.wait_stopped().await.unwrap_err().code(),
            CredentialRefreshCode::Conflict
        ));
        assert!(session.snapshot().closed);
        closed_http(&client, &connection).await;
        assert_eq!(fixture.stored().await, before);
        drop(session);
    }
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_close_observer_keeps_writing_owned_until_real_transaction_commit() {
    let fixture = Fixture::open().await;
    let (session, connection) = fixture.start().await;
    // A separate real pool holds the database writer lock, not merely a watch
    // flag or the Management pool's single connection.
    let locker = Store::open(&fixture.database).await.unwrap();
    let tx = lock_metadata(&locker).await;
    let client = http();
    let input = request(&connection);
    post(&client, &connection, &input).await;
    receipt_when(&session, |outcome| matches!(outcome, Outcome::Writing)).await;
    // timeout drops this close future. The claimed RPC must remain owned.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), session.close())
            .await
            .is_err()
    );
    let closing = session.close();
    tokio::pin!(closing);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut closing)
            .await
            .is_err()
    );
    assert!(!session.snapshot().closed);
    assert!(matches!(
        session.snapshot().receipt.unwrap().outcome,
        Outcome::Writing
    ));
    assert_eq!(
        stored(&tx, &fixture.account.id).await,
        (1, fixture.context.clone())
    );
    tx.commit().await.unwrap();
    tokio::time::timeout(TIMEOUT, &mut closing)
        .await
        .unwrap()
        .unwrap();
    session.wait_stopped().await.unwrap();
    assert!(session.snapshot().closed);
    assert!(
        matches!(session.snapshot().receipt.unwrap().outcome, Outcome::Updated { credential_revision } if credential_revision == "2")
    );
    let (revision, persisted) = fixture.stored().await;
    assert_eq!(revision, 2);
    assert_eq!(persisted["credentials"]["cookie"], COOKIE);
    assert_eq!(persisted["filters"], fixture.context["filters"]);
    assert_eq!(fixture.status().await.revision, 2);
    closed_http(&client, &connection).await;
    locker.close().await.unwrap();
    fixture.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_uds_reports_unconfirmed_and_restoration_does_not_replay_write() {
    let mut fixture = Fixture::open().await;
    let (session, connection) = fixture.start().await;
    // Preparation was real. Lose the actual UDS transport before dispatch;
    // this establishes transport uncertainty, not a simulated lost-ACK commit.
    fixture.stop_transport().await;
    let client = http();
    let input = request(&connection);
    post(&client, &connection, &input).await;
    let receipt = receipt_when(&session, terminal).await;
    assert!(matches!(receipt.outcome, Outcome::Unconfirmed { .. }));
    assert!(session.snapshot().failure.is_some());
    assert_eq!(fixture.stored().await, (1, fixture.context.clone()));
    fixture.restart_transport();
    // Prove restoration with a fresh real RPC, then query/replay the original
    // HTTP receipt. Neither action authorizes another credential write.
    assert_eq!(fixture.status().await.revision, 1);
    let replay = post(&client, &connection, &input).await;
    assert_eq!(replay["outcome"]["state"], "unconfirmed");
    let observed = http_json(
        &client,
        &connection,
        Method::GET,
        &format!("/v1/browser/credentials/{}", input.id),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(observed, replay);
    assert!(
        tokio::time::timeout(TIMEOUT, session.close())
            .await
            .unwrap()
            .is_err()
    );
    assert!(session.wait_stopped().await.is_err());
    assert!(session.snapshot().closed);
    assert!(matches!(
        session.snapshot().receipt.unwrap().outcome,
        Outcome::Unconfirmed { .. }
    ));
    assert_eq!(fixture.stored().await, (1, fixture.context.clone()));
    assert_eq!(fixture.status().await.revision, 1);
    closed_http(&client, &connection).await;
    drop(session);
    fixture.finish().await;
}

// Synthetic native peer; Management remains the real private UDS service and Store.
// The helper's own contract separately runs the actual framed native host owner.
async fn native_frame(stream: &mut tokio::net::UnixStream, frame: &Value) {
    use tokio::io::AsyncWriteExt;
    let bytes = serde_json::to_vec(frame).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_ne_bytes())
        .await
        .unwrap();
    stream.write_all(&bytes).await.unwrap();
    stream.flush().await.unwrap();
}

async fn native_request(stream: &mut tokio::net::UnixStream) -> Value {
    use tokio::io::AsyncReadExt;
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length).await.unwrap();
    let length = u32::from_ne_bytes(length) as usize;
    assert!(length <= trove_browser_helper::native::MAX_CONTROL_BYTES);
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn native_cookie_session_handoff_updates_only_the_explicit_account_through_management() {
    use std::os::unix::fs::PermissionsExt;
    use trove_management::browser_credentials::{NativeConfig, refresh_native};
    const PROFILE: &str = "10000000-0000-4000-8000-000000000001";
    let fixture = Fixture::open().await;
    let directory = fixture.root.path().join("native");
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    for (provider, page, cookie) in [
        (
            "trove.beta",
            "https://www.beta.example/",
            "BETA_SESS=synthetic; cf_clearance=synthetic",
        ),
        (
            "trove.gamma",
            "https://www.gamma.example/home",
            "session_id=synthetic; browser_flags={\"enabled\":true,\"group\":\"fixture\"}",
        ),
    ] {
        fixture.register_browser(provider).await;
        let account = api::Account {
            id: uuid::Uuid::now_v7().to_string(),
            provider: provider.into(),
            remote_id: "explicit-display-id-not-authenticated".into(),
            label: "Native fixture".into(),
            enabled: true,
            ..Default::default()
        };
        fixture
            .management
            .store
            .mutate(mutation(&account, 0))
            .await
            .unwrap();
        let path = directory.join(format!("{PROFILE}.sock"));
        let listener = UnixListener::bind(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let expected_account = account.id.clone();
        let expected_node = fixture.node_id.clone();
        let browser = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            native_frame(&mut stream, &json!({"version":1,"type":"connected", "browser_id":PROFILE,"extension_origin":ORIGIN})).await;
            let request = native_request(&mut stream).await;
            assert_eq!(request["type"], "credentials");
            assert_eq!(request["page_url"], page);
            assert_eq!(request["tab_id"], 7);
            assert_eq!(request["target"]["account_id"], expected_account);
            assert_eq!(request["target"]["provider"], provider);
            assert_eq!(request["target"]["node_id"], expected_node);
            assert_eq!(request["target"]["credential_revision"], "0");
            native_frame(&mut stream, &json!({"version":1,"type":"result","request_id":request["request_id"],
                "result":{"type":"credentials", "refresh":{"version":1,"request_id":request["request_id"],
                    "session_id":request["target"]["session_id"],"provider":provider,
                    "origin":trove_browser_contract::http_url(page).unwrap().origin().ascii_serialization(),
                    "captured_at_ms":unix_ms().unwrap(),"expires_at_ms":request["expires_at_ms"],
                    "rule_ref":request["target"]["rule_ref"],"materials":rules::materials(json!({"cookie":cookie,"user_agent":USER_AGENT}))}}})).await;
        });
        let client = rpc::connect(&fixture.socket).await.unwrap();
        let receipt = tokio::time::timeout(
            TIMEOUT,
            refresh_native(
                &client,
                NativeConfig {
                    account_id: account.id.clone(),
                    extension_origin: ORIGIN.into(),
                    directory: directory.clone(),
                    page_url: page.into(),
                    selected: trove_browser_helper::native::Selection {
                        browser_id: PROFILE.into(),
                        tab_id: 7,
                    },
                },
                &CancellationToken::new(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            receipt.outcome,
            Outcome::Updated {
                credential_revision: "1".into()
            }
        );
        let visible = serde_json::to_string(&receipt).unwrap();
        assert!(!visible.contains(cookie));
        assert!(!visible.contains(USER_AGENT));
        assert!(!visible.contains("authenticated"));
        let (revision, saved) = stored(fixture.platform.connection(), &account.id).await;
        assert_eq!(revision, 1);
        assert_eq!(
            saved,
            json!({"version":1,"credentials":{"kind":"session","cookie":cookie,"user_agent":USER_AGENT}})
        );
        assert_eq!(
            fixture
                .management
                .prepare_browser_credential(&account.id)
                .await
                .unwrap()
                .account
                .into_option()
                .unwrap(),
            account
        );
        assert_eq!(fixture.stored().await, (1, fixture.context.clone()));
        tokio::time::timeout(TIMEOUT, browser)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_file(path).unwrap();
    }
    fixture.finish().await;
}

fn provider_sessions() -> Vec<(&'static str, &'static str, Value, Value, Value)> {
    let ua = USER_AGENT;
    let flat = json!({"cookie":"uid=123; uid_sig=synthetic", "user_agent":ua});
    let multi_origin = json!({"cookie":"member_id=123; pass_hash=synthetic; mirror_flag=synthetic", "user_agent":ua});
    let headers = json!({"authorization":"Token token=synthetic", "cookie":"api_session=synthetic", "client_data":"synthetic-data", "user_agent":ua});
    let identity = json!({"account_id":"9007199254740993", "auth_token":"synthetic-token", "client_id":"synthetic-client", "session_id":"synthetic-session", "check_key":"synthetic-check", "user_agent":ua});
    let cookie_bound = json!({"cookie":"auth_id=123; aux=synthetic", "auth_id":"123", "x_bc":"synthetic-bc", "app_token":"synthetic-app", "x_rev":"synthetic-rev", "user_agent":ua});
    let bearer = json!({"device_id":"synthetic-device", "access_token":"synthetic-access", "captcha_token":"synthetic-captcha", "user_agent":ua});
    let rules = json!({"url":"https://public.invalid/rules.json","time_unit":"milliseconds","user_id_mode":"session"});
    vec![
        (
            "trove.flat-api",
            "https://flat.example",
            flat.clone(),
            json!({"version":1,"cookie":"uid=old; uid_sig=old","user_agent":"old","api_origin":"https://flat.example/","signed_path":"query"}),
            json!({"version":1,"cookie":flat["cookie"],"user_agent":ua,"api_origin":"https://flat.example/","signed_path":"query"}),
        ),
        (
            "trove.multi-origin",
            "https://mirror.example",
            multi_origin.clone(),
            json!({"version":1,"cookie":null,"user_agent":null,"site":"https://mirror.example/","request_interval_ms":2000}),
            json!({"version":1,"cookie":multi_origin["cookie"],"user_agent":ua,"site":"https://mirror.example/","request_interval_ms":2000}),
        ),
        (
            "trove.headers",
            "https://headers.example",
            headers.clone(),
            json!({"version":1,"credentials":{"authorization":"Token token=old","cookie":"old=old","client_data":"old"},"user_agent":"old","scope":"subscribed","media":"all"}),
            json!({"version":1,"credentials":{"authorization":headers["authorization"],"cookie":headers["cookie"],"client_data":headers["client_data"]},"user_agent":ua,"scope":"subscribed","media":"all"}),
        ),
        (
            "trove.identity",
            "https://identity.example",
            identity.clone(),
            json!({"version":1,"credentials":identity,"filters":{"content":"all","accessible_only":false}}),
            json!({"version":1,"credentials":identity,"filters":{"content":"all","accessible_only":false}}),
        ),
        (
            "trove.cookie-bound",
            "https://bound.example",
            cookie_bound.clone(),
            json!({"version":1,"credentials":cookie_bound,"rule_source":rules}),
            json!({"version":1,"credentials":cookie_bound,"rule_source":rules}),
        ),
        (
            "trove.bearer",
            "https://bearer.example",
            bearer.clone(),
            json!({"version":1,"credentials":{"kind":"browser","device_id":"old","access_token":"old","captcha_token":"old","user_agent":"old"},"auth_base":"https://auth.bearer.example/"}),
            json!({"version":1,"credentials":{"kind":"browser","device_id":bearer["device_id"],"access_token":bearer["access_token"],"captcha_token":bearer["captcha_token"],"user_agent":ua},"auth_base":"https://auth.bearer.example/"}),
        ),
        (
            "trove.session",
            "https://www.session.example",
            Value::Null,
            Value::Null,
            Value::Null,
        ),
    ]
}

#[tokio::test]
async fn native_all_new_provider_shapes_project_through_real_management_and_preserve_context() {
    use std::os::unix::fs::PermissionsExt;
    use trove_management::browser_credentials::{NativeConfig, refresh_native};
    const PROFILE: &str = "10000000-0000-4000-8000-000000000001";
    let fixture = Fixture::open().await;
    let directory = fixture.root.path().join("native-providers");
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    for (provider, origin, material, initial, mut expected) in provider_sessions() {
        fixture.register_browser(provider).await;
        let account = api::Account {
            id: uuid::Uuid::now_v7().to_string(),
            provider: provider.into(),
            remote_id: "selected-not-authenticated".into(),
            label: "Native provider fixture".into(),
            enabled: true,
            ..Default::default()
        };
        fixture
            .management
            .store
            .mutate(mutation(&account, 0))
            .await
            .unwrap();
        let previous = if initial.is_null() {
            0
        } else {
            fixture
                .management
                .store
                .put_credential(
                    &account.id,
                    0,
                    serde_json::to_vec(&initial).unwrap(),
                    &::uuid::Uuid::now_v7().to_string(),
                )
                .await
                .unwrap()
                .revision
        };
        assert_eq!(previous, u64::from(!initial.is_null()));
        if !initial.is_null() {
            assert_eq!(
                stored(fixture.platform.connection(), &account.id).await,
                (1, initial.clone())
            );
        }
        let page = format!("{origin}/");
        let path = directory.join(format!("{PROFILE}.sock"));
        let listener = UnixListener::bind(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let expected_account = account.id.clone();
        let expected_node = fixture.node_id.clone();
        let expected_page = page.clone();
        let browser = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            native_frame(&mut stream, &json!({"version":1,"type":"connected","browser_id":PROFILE,"extension_origin":ORIGIN})).await;
            let request = native_request(&mut stream).await;
            assert_eq!(request["type"], "credentials");
            assert_eq!(request["page_url"], expected_page);
            assert_eq!(request["tab_id"], 7);
            assert_eq!(request["target"]["account_id"], expected_account);
            assert_eq!(request["target"]["provider"], provider);
            assert_eq!(request["target"]["node_id"], expected_node);
            assert_eq!(
                request["target"]["credential_revision"],
                previous.to_string()
            );
            let now = unix_ms().unwrap();
            let session = if provider == "trove.session" {
                json!({"secret":"0123456789abcdef","capture":{"version":1,"capture_id":request["request_id"],"provider":"session",
                    "captured_at_ms":now,"expires_at_ms":request["expires_at_ms"],
                    "page":{"url":expected_page,"title":"synthetic session","source_key":null,
                        "headers":{"origin":origin,"values":[{"name":"authorization","value":"Bearer synthetic-token"},{"name":"user-agent","value":USER_AGENT}]}},"media":[]}})
            } else {
                material
            };
            native_frame(&mut stream, &json!({"version":1,"type":"result","request_id":request["request_id"],
                "result":{"type":"credentials","refresh":{"version":1,"request_id":request["request_id"],
                    "session_id":request["target"]["session_id"],"provider":provider,"origin":origin,
                    "captured_at_ms":now,"expires_at_ms":request["expires_at_ms"],"rule_ref":request["target"]["rule_ref"],"materials":rules::materials(session.clone())}}})).await;
            session
        });
        let client = rpc::connect(&fixture.socket).await.unwrap();
        let receipt = tokio::time::timeout(
            TIMEOUT,
            refresh_native(
                &client,
                NativeConfig {
                    account_id: account.id.clone(),
                    extension_origin: ORIGIN.into(),
                    directory: directory.clone(),
                    page_url: page,
                    selected: trove_browser_helper::native::Selection {
                        browser_id: PROFILE.into(),
                        tab_id: 7,
                    },
                },
                &CancellationToken::new(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let session = tokio::time::timeout(TIMEOUT, browser)
            .await
            .unwrap()
            .unwrap();
        if provider == "trove.session" {
            expected = json!({"browser":{"version":1,"capture":session["capture"]},"secret":session["secret"]});
        }
        // These two fixtures already contain the exact captured materials.
        // A successful receipt does not advance an unchanged private projection.
        let unchanged = matches!(provider, "trove.identity" | "trove.cookie-bound");
        if unchanged {
            assert_eq!(initial["credentials"], session);
        }
        assert_eq!(initial == expected, unchanged, "{provider}");
        let expected_revision = previous + u64::from(!unchanged);
        assert_eq!(
            receipt.outcome,
            Outcome::Updated {
                credential_revision: expected_revision.to_string()
            }
        );
        assert_eq!(
            stored(fixture.platform.connection(), &account.id).await,
            (expected_revision, expected)
        );
        assert_eq!(
            fixture
                .management
                .prepare_browser_credential(&account.id)
                .await
                .unwrap()
                .account
                .into_option()
                .unwrap(),
            account
        );
        assert_eq!(fixture.stored().await, (1, fixture.context.clone()));
        let visible = serde_json::to_string(&receipt).unwrap();
        assert!(!visible.contains("synthetic"));
        assert!(!visible.contains(USER_AGENT));
        assert!(!visible.contains("authenticated"));
        std::fs::remove_file(path).unwrap();
    }
    fixture.finish().await;
}
