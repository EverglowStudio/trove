#![cfg(unix)]
#![forbid(unsafe_code)]
//! Real SQLite, the existing Owner/Management and native messaging pipes.
//! Browser frames contain synthetic material; neither RPC nor persistence is mocked.

#[path = "browser_rule_support/provider.rs"]
mod provider;
#[path = "browser_rule_support/rules.rs"]
mod rules;

#[path = "browser_automatic_support/status.rs"]
mod status;

#[path = "browser_automatic_support/headers.rs"]
mod headers;

#[path = "browser_automatic_support/enrollment.rs"]
mod enrollment;

use std::{os::unix::fs::DirBuilderExt, sync::Arc, time::Duration};

use sea_orm::TransactionTrait;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::JoinHandle,
};
use trove_browser_contract::{CredentialRefreshCode, CredentialRefreshOutcome as Outcome, unix_ms};
use trove_browser_helper::native::{self, Pipe};
use trove_management::{
    Management, ManagementStore, api,
    browser_credentials::{AutomaticCollection as Collection, AutomaticSession, AutomaticSnapshot},
    browser_watch::{BrowserWatchBinding, BrowserWatchBindingRecord},
};
use weft_account_private::*;
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::Host;
use weft_storage::{Store, items::ItemSpaceKey};

const WAIT: Duration = Duration::from_secs(5);
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PROFILE: &str = "10000000-0000-4000-8000-000000000001";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct Fixture {
    root: tempfile::TempDir,
    platform: Arc<Store>,
    owner: Arc<Owner>,
    management: Arc<Management>,
    ingest: Arc<IngestRuntime>,
    files: Arc<ManagedFiles>,
    host: Arc<Host>,
    logging: Arc<Logging>,
    providers: Vec<provider::Registered>,
}

impl Fixture {
    async fn open() -> Self {
        Self::open_at(
            tempfile::Builder::new()
                .prefix("auto-")
                .tempdir_in("/tmp")
                .unwrap(),
        )
        .await
    }

    async fn open_at(root: tempfile::TempDir) -> Self {
        let mut fixture = Self::open_unregistered(root).await;
        for name in ["trove.alpha", "trove.gamma"] {
            fixture.providers.push(
                provider::Registered::start(
                    &fixture.management,
                    fixture.root.path(),
                    name,
                    "fixture-v1",
                    Some(rules::declaration(name)),
                )
                .await,
            );
        }
        fixture
    }

    async fn open_unregistered(root: tempfile::TempDir) -> Self {
        let database = format!("sqlite:{}", root.path().join("data.db").display());
        let platform = Arc::new(Store::open(&database).await.unwrap());
        let owner = Owner::open(&database).await.unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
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
                    call_timeout: WAIT,
                    max_staging_bytes: 1024 * 1024,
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
        let directory = root.path().join("native");
        if !directory.exists() {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&directory)
                .unwrap();
        }
        Self {
            root,
            platform,
            owner,
            management,
            ingest,
            files,
            host,
            logging,
            providers: Vec::new(),
        }
    }

    fn native(&self) -> native::Config {
        native::Config {
            directory: self.root.path().join("native"),
            extension_origin: ORIGIN.into(),
        }
    }

    async fn bind(&self, provider: &str, tab_id: u64) -> BrowserWatchBindingRecord {
        let account = api::Account {
            id: id(),
            provider: provider.into(),
            remote_id: id(),
            label: "Explicit fixture account".into(),
            enabled: true,
            ..Default::default()
        };
        self.management
            .store
            .mutate(api::Mutation {
                command_id: id(),
                record: Some(api::Record {
                    value: Some(api::record::Value::Account(account.clone().into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        self.management
            .put_browser_watch_binding(
                BrowserWatchBinding {
                    binding_id: id(),
                    account_id: account.id,
                    browser_id: PROFILE.into(),
                    tab_id,
                    page_url: format!("{}/home", rules::origin(provider)),
                    extension_origin: ORIGIN.into(),
                    enabled: true,
                },
                0,
            )
            .await
            .unwrap()
    }

    fn start(&self) -> Arc<AutomaticSession> {
        AutomaticSession::start(
            self.management.clone(),
            self.owner.changes(),
            self.native().directory,
        )
    }

    async fn credential(&self, binding: &BrowserWatchBindingRecord) -> api::CredentialStatus {
        self.management
            .store
            .credential_state(&binding.binding.account_id)
            .await
            .unwrap()
    }

    async fn payload(&self, binding: &BrowserWatchBindingRecord) -> Value {
        let view = private_read_in(
            self.platform.connection(),
            &key(&binding.binding.account_id),
        )
        .await
        .unwrap();
        serde_json::from_slice(view.ready_payload().unwrap()).unwrap()
    }

    async fn finish(self) -> tempfile::TempDir {
        self.management.close().await.unwrap();
        self.host.close().await.unwrap();
        for provider in self.providers {
            provider.close().await;
        }
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        drop(self.owner);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        self.root
    }
}

fn key(account: &str) -> PrivateKey {
    PrivateKey {
        scope: AccountPrivateScope {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "accounts".into(),
            },
            account_id: account.into(),
        },
        resource: "credentials".into(),
    }
}

struct Browser {
    input: Pipe,
    output: Pipe,
    host: JoinHandle<Result<(), native::Error>>,
    status: Vec<native::CredentialStatusFrame>,
    buffered: Vec<u8>,
}

impl Browser {
    async fn open(config: native::Config) -> Self {
        let (host_input, browser_input) = std::io::pipe().unwrap();
        let (browser_output, host_output) = std::io::pipe().unwrap();
        let host = tokio::spawn(native::run_host(
            config.clone(),
            Pipe::new(host_input.into()).unwrap(),
            Pipe::new(host_output.into()).unwrap(),
        ));
        let mut browser = Self {
            input: Pipe::new(browser_input.into()).unwrap(),
            output: Pipe::new(browser_output.into()).unwrap(),
            host,
            status: Vec::new(),
            buffered: Vec::new(),
        };
        browser
            .send(json!({"version":1,"type":"hello","browser_id":PROFILE}))
            .await;
        tokio::time::timeout(WAIT, async {
            while !config.directory.join(format!("{PROFILE}.sock")).exists() {
                assert!(!browser.host.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        browser
    }

    async fn send(&mut self, value: Value) {
        let bytes = serde_json::to_vec(&value).unwrap();
        self.input
            .write_all(&(bytes.len() as u32).to_ne_bytes())
            .await
            .unwrap();
        self.input.write_all(&bytes).await.unwrap();
        self.input.flush().await.unwrap();
    }

    async fn raw(&mut self) -> Value {
        // Keep partial frames across quiet/observation deadlines.
        loop {
            if self.buffered.len() >= 4 {
                let size = u32::from_ne_bytes(self.buffered[..4].try_into().unwrap()) as usize;
                assert!(size > 0 && size <= native::MAX_CONTROL_BYTES);
                if self.buffered.len() >= size + 4 {
                    let value = serde_json::from_slice(&self.buffered[4..size + 4]).unwrap();
                    self.buffered.drain(..size + 4);
                    return value;
                }
            }
            let mut buffer = [0; 4096];
            let count = self.output.read(&mut buffer).await.unwrap();
            assert_ne!(count, 0);
            self.buffered.extend_from_slice(&buffer[..count]);
        }
    }

    fn remember_status(&mut self, value: &Value) -> bool {
        if value["type"] != "credential_status" {
            return false;
        }
        let frame: native::CredentialStatusFrame = serde_json::from_value(value.clone()).unwrap();
        frame.validate(PROFILE, unix_ms().unwrap()).unwrap();
        self.status.push(frame);
        true
    }

    async fn read(&mut self) -> Value {
        loop {
            let value = self.raw().await;
            if !self.remember_status(&value) {
                return value;
            }
        }
    }

    async fn displayed(
        &mut self,
        predicate: impl Fn(&native::CredentialStatusFrame) -> bool,
    ) -> native::CredentialStatusFrame {
        tokio::time::timeout(WAIT, async {
            loop {
                if let Some(frame) = self.status.iter().rev().find(|frame| predicate(frame)) {
                    return frame.clone();
                }
                let value = self.raw().await;
                assert!(
                    self.remember_status(&value),
                    "unexpected operation while observing status"
                );
            }
        })
        .await
        .unwrap()
    }

    async fn next(&mut self) -> Value {
        tokio::time::timeout(WAIT, self.read()).await.unwrap()
    }

    async fn quiet(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), self.read())
                .await
                .is_err(),
            "unexpected native operation"
        );
    }

    async fn watch(&mut self) -> Value {
        let request = self.next().await;
        assert_eq!(request["type"], "watch_credentials");
        self.send(json!({"version":1,"type":"result","request_id":request["request_id"],"result":{"type":"watching"}})).await;
        self.change(&request, 1, "dirty", "subscribed").await;
        request
    }

    async fn change(&mut self, request: &Value, sequence: u64, state: &str, reason: &str) {
        let bindings: Vec<_> = request["bindings"].as_array().unwrap().iter().map(|binding| json!({
            "binding_id": binding["binding_id"], "generation": sequence, "state": state, "reason": reason
        })).collect();
        self.send(json!({"version":1,"type":"credential_watch","snapshot":{
            "request_id":request["request_id"], "sequence":sequence, "bindings":bindings
        }}))
        .await;
    }

    async fn credentials(&mut self, request: &Value, suffix: &str) {
        assert_eq!(request["type"], "credentials");
        let target = &request["target"];
        let provider = target["provider"].as_str().unwrap();
        let materials = match provider {
            "trove.alpha" => {
                json!({"cookie":format!("auth_token=fixture-{suffix}; ct0=fixture-csrf"), "user_agent":"fixture-agent"})
            }
            "trove.gamma" => {
                json!({"cookie":format!("session_id=fixture-{suffix}"), "user_agent":"fixture-agent"})
            }
            "trove.headers" => {
                json!({"authorization":format!("Bearer fixture-{suffix}"), "user_agent":"fixture-agent"})
            }
            "trove.flat-api" => {
                json!({"cookie":format!("uid=123; uid_sig=fixture-{suffix}"), "user_agent":"fixture-agent"})
            }
            _ => panic!("unexpected provider"),
        };
        let refresh = json!({
            "version":1,"request_id":request["request_id"],"session_id":target["session_id"],"provider":provider,
            "origin":rules::origin(provider),"captured_at_ms":unix_ms().unwrap(),"expires_at_ms":target["expires_at_ms"],
            "rule_ref":target["rule_ref"], "materials":rules::materials(materials)
        });
        self.send(json!({"version":1,"type":"result","request_id":request["request_id"],"result":{"type":"credentials","refresh":refresh}})).await;
    }

    async fn cancelled(&mut self, request: &Value) {
        assert_eq!(request["type"], "cancel");
        self.send(json!({"version":1,"type":"result","request_id":request["request_id"],"result":{"type":"error","code":"cancelled"}})).await;
    }

    async fn stop_session(&mut self, session: &AutomaticSession, watch: &Value) {
        session.begin_close();
        let cancel = self.next().await;
        assert_eq!(cancel["request_id"], watch["request_id"]);
        self.cancelled(&cancel).await;
        tokio::time::timeout(WAIT, session.close())
            .await
            .unwrap()
            .unwrap();
        assert!(session.snapshot().closed);
    }

    async fn close(self) {
        drop(self.input);
        tokio::time::timeout(WAIT, self.host)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    async fn disconnect(self) {
        drop(self.input);
        assert_eq!(
            tokio::time::timeout(WAIT, self.host)
                .await
                .unwrap()
                .unwrap(),
            Err(native::Error::Disconnected)
        );
    }
}

async fn state(
    session: &AutomaticSession,
    predicate: impl Fn(&AutomaticSnapshot) -> bool,
) -> AutomaticSnapshot {
    let mut states = session.states();
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = states.borrow_and_update().clone();
            if predicate(&snapshot) {
                return snapshot;
            }
            assert!(
                !snapshot.closed,
                "automatic session stopped: {:?}",
                snapshot.failure
            );
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

async fn saved(session: &AutomaticSession, revision: u64, count: usize) -> AutomaticSnapshot {
    state(session, |snapshot| {
        snapshot.bindings.len() == count
            && snapshot.bindings.iter().all(|binding| {
                matches!(binding.collection, Collection::Saved)
                    && binding
                        .credential
                        .as_ref()
                        .is_some_and(|credential| credential.revision == revision)
            })
    })
    .await
}

#[tokio::test]
async fn one_profile_shares_watch_and_dirty_recaptures_without_resubscription_or_secret_queue() {
    let fixture = Fixture::open().await;
    let alpha = fixture.bind("trove.alpha", 7).await;
    let gamma = fixture.bind("trove.gamma", 8).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let watch = browser.watch().await;
    assert_eq!(watch["bindings"].as_array().unwrap().len(), 2);
    for _ in 0..2 {
        let request = browser.next().await;
        browser.credentials(&request, "first").await;
    }
    let snapshot = saved(&session, 1, 2).await;
    let public = serde_json::to_string(&snapshot).unwrap();
    assert!(public.contains("unverified"));
    assert!(!public.contains("fixture-first"));
    assert!(!public.contains("fixture-agent"));
    assert!(
        snapshot
            .bindings
            .iter()
            .all(|binding| binding.credential.as_ref().unwrap().sync.state
                == api::CredentialSyncState::LocalOnly)
    );
    // Credential saves and unrelated Owner wakeups are not new subscriptions.
    fixture.owner.notify_storage_changed().await.unwrap();
    browser.quiet().await;
    // Cookie remove/add is one dirty generation; the current value is read again.
    browser.change(&watch, 2, "dirty", "cookie_changed").await;
    for _ in 0..2 {
        let request = browser.next().await;
        assert_eq!(request["target"]["credential_revision"], "1");
        browser.credentials(&request, "first").await;
    }
    saved(&session, 1, 2).await;
    browser.quiet().await;
    assert_eq!(fixture.credential(&alpha).await.revision, 1);
    assert_eq!(fixture.credential(&gamma).await.revision, 1);
    browser
        .change(&watch, 3, "page_changed", "page_changed")
        .await;
    state(&session, |snapshot| {
        snapshot
            .bindings
            .iter()
            .all(|binding| matches!(binding.collection, Collection::PageChanged))
    })
    .await;
    let discovery = browser.next().await;
    assert_eq!(discovery["type"], "credential_tabs");
    browser
        .send(json!({
            "version":1,"type":"result","request_id":discovery["request_id"],
            "result":{"type":"credential_tabs","tabs":[]},
        }))
        .await;
    browser.quiet().await;
    browser
        .change(&watch, 4, "page_not_found", "page_closed")
        .await;
    state(&session, |snapshot| {
        snapshot
            .bindings
            .iter()
            .all(|binding| matches!(binding.collection, Collection::PageNotFound))
    })
    .await;
    assert_eq!(
        fixture.credential(&alpha).await.phase,
        api::CredentialPhase::Ready
    );
    browser.stop_session(&session, &watch).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn disconnect_and_full_service_reopen_resample_latest_for_the_same_explicit_binding() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let first = browser.watch().await;
    let request = browser.next().await;
    browser.credentials(&request, "first").await;
    saved(&session, 1, 1).await;
    browser.disconnect().await;
    state(&session, |snapshot| {
        matches!(
            snapshot.bindings[0].collection,
            Collection::RetryWaiting { .. }
        )
    })
    .await;
    let mut browser = Browser::open(fixture.native()).await;
    let second = browser.watch().await;
    assert_ne!(first["request_id"], second["request_id"]);
    let request = browser.next().await;
    assert_eq!(fixture.credential(&binding).await.revision, 1);
    browser.credentials(&request, "second").await;
    saved(&session, 2, 1).await;
    browser.stop_session(&session, &second).await;
    browser.close().await;
    drop(session);
    let fixture = Fixture::open_at(fixture.finish().await).await;
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        vec![binding.clone()]
    );
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let third = browser.watch().await;
    let request = browser.next().await;
    assert_eq!(request["target"]["credential_revision"], "2");
    browser.credentials(&request, "third").await;
    saved(&session, 3, 1).await;
    assert!(
        fixture
            .payload(&binding)
            .await
            .to_string()
            .contains("fixture-third")
    );
    browser.stop_session(&session, &third).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn close_waits_for_both_native_terminals_and_cannot_save_a_cancelled_capture() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let watch = browser.watch().await;
    let capture = browser.next().await;
    assert_eq!(capture["type"], "credentials");
    session.begin_close();
    let one = browser.next().await;
    let two = browser.next().await;
    let (watch_cancel, capture_cancel) = if one["request_id"] == watch["request_id"] {
        (one, two)
    } else {
        (two, one)
    };
    assert_eq!(capture_cancel["request_id"], capture["request_id"]);
    browser.cancelled(&watch_cancel).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), session.wait_stopped())
            .await
            .is_err()
    );
    browser.cancelled(&capture_cancel).await;
    tokio::time::timeout(WAIT, session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fixture.credential(&binding).await.phase,
        api::CredentialPhase::Missing
    );
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn stale_browser_target_cannot_overwrite_a_newer_private_revision() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let watch = browser.watch().await;
    let capture = browser.next().await;
    fixture.management.store.put_credential(&binding.binding.account_id, 0,
        serde_json::to_vec(&json!({"version":1,"credentials":{"kind":"session","cookie":"auth_token=fixture-manual"}})).unwrap(), &id()).await.unwrap();
    browser.credentials(&capture, "stale").await;
    state(&session, |snapshot| {
        snapshot.bindings[0]
            .receipt
            .as_ref()
            .is_some_and(|receipt| {
                matches!(
                    receipt.outcome,
                    Outcome::Rejected {
                        code: CredentialRefreshCode::Conflict
                    }
                )
            })
    })
    .await;
    assert!(
        fixture
            .payload(&binding)
            .await
            .to_string()
            .contains("fixture-manual")
    );
    browser.quiet().await;
    browser.change(&watch, 2, "dirty", "cookie_changed").await;
    let current = browser.next().await;
    assert_ne!(capture["request_id"], current["request_id"]);
    assert_eq!(current["target"]["credential_revision"], "1");
    browser.credentials(&current, "current").await;
    saved(&session, 2, 1).await;
    browser.stop_session(&session, &watch).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn deleted_and_conflicted_accounts_are_publicly_blocked_without_browser_writes() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    fixture.management.store.put_credential(&binding.binding.account_id, 0,
        serde_json::to_vec(&json!({"version":1,"credentials":{"kind":"session","cookie":"auth_token=fixture-local"}})).unwrap(), &id()).await.unwrap();
    let private_key = key(&binding.binding.account_id);
    let tx = fixture.platform.connection().begin().await.unwrap();
    weft_storage::lock_file_lifecycle(&tx).await.unwrap();
    let local = private_read_in(&tx, &private_key).await.unwrap();
    let dot = Dot {
        writer: if local.state.clock[0].writer == 1 {
            2
        } else {
            1
        },
        counter: 1,
    };
    let remote = PrivateState {
        key: private_key, binding: local.state.binding, clock: vec![dot], delete_clock: vec![],
        candidates: vec![Candidate { dot, delete_clock_seen: vec![], payload: serde_json::to_vec(&json!({"version":1,"credentials":{"kind":"session","cookie":"auth_token=fixture-remote"}})).unwrap() }],
    };
    let merged = private_merge_in(&tx, &remote).await.unwrap();
    tx.commit().await.unwrap();
    fixture
        .management
        .store
        .issue_private_grant(trove_management::account_private::GrantRequest {
            account_id: binding.binding.account_id.clone(),
            peer_id: "blocked-member".into(),
        })
        .await
        .unwrap();
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    state(&session, |snapshot| {
        snapshot
            .bindings
            .first()
            .is_some_and(|binding| matches!(binding.collection, Collection::Conflict))
    })
    .await;
    browser.quiet().await;
    let conflict = browser
        .displayed(|frame| {
            frame
                .bindings
                .first()
                .is_some_and(|binding| binding.phase == native::CredentialPhase::Conflict)
        })
        .await;
    assert!(!conflict.bindings[0].saved);
    assert_eq!(
        conflict.bindings[0].members[0].current_phase,
        native::CredentialPhase::Conflict
    );
    assert_eq!(
        conflict.bindings[0].members[0].delivery,
        native::CredentialDelivery::Pending
    );
    fixture
        .management
        .store
        .delete_credential(&binding.binding.account_id, merged.revision, &id())
        .await
        .unwrap();
    state(&session, |snapshot| {
        matches!(snapshot.bindings[0].collection, Collection::Deleted)
    })
    .await;
    browser.quiet().await;
    assert_eq!(
        fixture.credential(&binding).await.phase,
        api::CredentialPhase::Deleted
    );
    let deleted = browser
        .displayed(|frame| {
            frame
                .bindings
                .first()
                .is_some_and(|binding| binding.phase == native::CredentialPhase::Deleted)
        })
        .await;
    assert!(!deleted.bindings[0].saved);
    assert_eq!(
        deleted.bindings[0].members[0].current_phase,
        native::CredentialPhase::Deleted
    );
    assert_eq!(
        deleted.bindings[0].site_authentication,
        native::CredentialAuthentication::Unverified
    );
    session.close().await.unwrap();
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn bootstrapping_projection_never_starts_collection() {
    let fixture = Fixture::open().await;
    let account = api::Account {
        id: id(),
        provider: "trove.alpha".into(),
        remote_id: id(),
        label: "Explicit new member".into(),
        enabled: true,
        ..Default::default()
    };
    let tx = fixture.platform.connection().begin().await.unwrap();
    weft_storage::lock_file_lifecycle(&tx).await.unwrap();
    private_ensure_scope_in(
        &tx,
        &key(&account.id).scope,
        &AccountBinding {
            provider: account.provider.clone(),
            remote_id: account.remote_id.clone(),
        },
        ScopeInitialization::Bootstrap,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    fixture
        .management
        .store
        .mutate(api::Mutation {
            command_id: id(),
            record: Some(api::Record {
                value: Some(api::record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Trusted Store configuration can outlive the Ready projection; the runtime
    // must independently refuse writes even if an enabled binding already exists.
    let binding = fixture
        .management
        .store
        .put_browser_watch_binding(
            BrowserWatchBinding {
                binding_id: id(),
                account_id: account.id,
                browser_id: PROFILE.into(),
                tab_id: 7,
                page_url: format!("{}/home", rules::origin(&account.provider)),
                extension_origin: ORIGIN.into(),
                enabled: true,
            },
            0,
        )
        .await
        .unwrap();
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    state(&session, |snapshot| {
        snapshot
            .bindings
            .first()
            .is_some_and(|binding| matches!(binding.collection, Collection::Bootstrapping))
    })
    .await;
    browser.quiet().await;
    assert_eq!(fixture.credential(&binding).await.revision, 0);
    let bootstrapping = browser
        .displayed(|frame| {
            frame
                .bindings
                .first()
                .is_some_and(|binding| binding.phase == native::CredentialPhase::Bootstrapping)
        })
        .await;
    assert_eq!(
        bootstrapping.bindings[0].sync,
        native::CredentialSyncState::Bootstrapping
    );
    assert!(!bootstrapping.bindings[0].saved);
    session.close().await.unwrap();
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn explicit_rebinding_joins_the_old_listener_before_starting_the_new_tab() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let first = browser.watch().await;
    let capture = browser.next().await;
    browser.credentials(&capture, "before").await;
    saved(&session, 1, 1).await;
    let mut changed = binding.binding.clone();
    changed.tab_id = 9;
    fixture
        .management
        .put_browser_watch_binding(changed, binding.revision)
        .await
        .unwrap();
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], first["request_id"]);
    browser.quiet().await;
    browser.cancelled(&cancel).await;
    let second = browser.watch().await;
    assert_eq!(second["bindings"][0]["tab_id"], 9);
    assert_ne!(second["request_id"], first["request_id"]);
    let capture = browser.next().await;
    assert_eq!(capture["tab_id"], 9);
    browser.credentials(&capture, "after").await;
    saved(&session, 2, 1).await;
    browser.stop_session(&session, &second).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn close_joins_an_accepted_management_write_after_the_browser_listener_has_stopped() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let watch = browser.watch().await;
    let capture = browser.next().await;
    let tx = fixture.platform.connection().begin().await.unwrap();
    weft_storage::lock_file_lifecycle(&tx).await.unwrap();
    browser.credentials(&capture, "owned").await;
    state(&session, |snapshot| {
        matches!(snapshot.bindings[0].collection, Collection::Writing)
    })
    .await;
    session.begin_close();
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], watch["request_id"]);
    browser.cancelled(&cancel).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(30), session.wait_stopped())
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    tokio::time::timeout(WAIT, session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.credential(&binding).await.revision, 1);
    assert!(
        fixture
            .payload(&binding)
            .await
            .to_string()
            .contains("fixture-owned")
    );
    assert!(matches!(
        session.snapshot().bindings[0]
            .receipt
            .as_ref()
            .unwrap()
            .outcome,
        Outcome::Updated { .. }
    ));
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn account_revision_and_disable_enable_wake_automatic_rebinding_after_commit() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let first = browser.watch().await;
    let capture = browser.next().await;
    browser.credentials(&capture, "before-account-change").await;
    saved(&session, 1, 1).await;
    let mut record = fixture
        .management
        .store
        .get(api::Key {
            kind: "account".into(),
            id: binding.binding.account_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let Some(api::record::Value::Account(account)) = record.value.as_mut() else {
        panic!("account required")
    };
    account.label = "Changed explicit account label".into();
    let mutation = api::Mutation {
        command_id: id(),
        expected_revision: record.revision,
        record: Some(record).into(),
        ..Default::default()
    };
    let receipt = fixture
        .management
        .store
        .mutate(mutation.clone())
        .await
        .unwrap();
    assert_eq!(receipt.record.revision, 2);
    // No dirty event or unrelated Owner notification assists this transition.
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], first["request_id"]);
    browser.quiet().await;
    browser.cancelled(&cancel).await;
    let second = browser.watch().await;
    let capture = browser.next().await;
    assert_eq!(capture["target"]["account_revision"], "2");
    assert_eq!(
        capture["target"]["account_label"],
        "Changed explicit account label"
    );
    browser.credentials(&capture, "after-account-change").await;
    saved(&session, 2, 1).await;
    let changed = browser
        .displayed(|frame| {
            frame.bindings.first().is_some_and(|binding| {
                binding.account_revision == "2"
                    && binding.credential_revision == "2"
                    && binding.label == "Changed explicit account label"
            })
        })
        .await;
    assert_eq!(changed.bindings[0].account_id, binding.binding.account_id);
    assert!(
        fixture
            .management
            .store
            .mutate(mutation)
            .await
            .unwrap()
            .duplicate
    );
    browser.quiet().await;

    let mut record = receipt.record.into_option().unwrap();
    let Some(api::record::Value::Account(account)) = record.value.as_mut() else {
        panic!("account required")
    };
    account.enabled = false;
    let receipt = fixture
        .management
        .store
        .mutate(api::Mutation {
            command_id: id(),
            expected_revision: record.revision,
            record: Some(record).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], second["request_id"]);
    browser.quiet().await;
    browser.cancelled(&cancel).await;
    state(&session, |snapshot| {
        matches!(
            snapshot.bindings[0].collection,
            Collection::Unavailable { .. }
        )
    })
    .await;
    browser.quiet().await;
    assert_eq!(fixture.credential(&binding).await.revision, 2);

    let mut record = receipt.record.into_option().unwrap();
    let Some(api::record::Value::Account(account)) = record.value.as_mut() else {
        panic!("account required")
    };
    account.enabled = true;
    fixture
        .management
        .store
        .mutate(api::Mutation {
            command_id: id(),
            expected_revision: record.revision,
            record: Some(record).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let third = browser.watch().await;
    let capture = browser.next().await;
    assert_eq!(capture["target"]["account_revision"], "4");
    browser.credentials(&capture, "reenabled").await;
    saved(&session, 3, 1).await;
    browser.stop_session(&session, &third).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn persisted_watch_starts_on_late_registration_and_joins_before_rule_replacement() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let mut fixture = Fixture::open_unregistered(fixture.finish().await).await;
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        vec![binding]
    );
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    state(&session, |snapshot| {
        snapshot.bindings.first().is_some_and(|binding| {
            matches!(
                binding.collection,
                Collection::Unavailable {
                    code: CredentialRefreshCode::NotFound
                }
            )
        })
    })
    .await;
    browser.quiet().await;
    // Only the actual Management registration wakes the previously empty plan.
    fixture.providers.push(
        provider::Registered::start(
            &fixture.management,
            fixture.root.path(),
            "trove.alpha",
            "fixture-v1",
            Some(rules::declaration("trove.alpha")),
        )
        .await,
    );
    let first = browser.watch().await;
    let capture = browser.next().await;
    browser.credentials(&capture, "late-registration").await;
    saved(&session, 1, 1).await;

    fixture
        .management
        .remove_plugin("trove.alpha")
        .await
        .unwrap();
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], first["request_id"]);
    state(&session, |snapshot| {
        matches!(
            snapshot.bindings[0].collection,
            Collection::Unavailable {
                code: CredentialRefreshCode::NotFound
            }
        )
    })
    .await;
    browser.quiet().await;
    let mut replacement = rules::declaration("trove.alpha");
    replacement
        .collection
        .fields
        .iter_mut()
        .find(|field| field.id == "user_agent")
        .unwrap()
        .required = true;
    // Exercise the real Host handle attach path while old listener removal is pending.
    fixture.providers.push(
        provider::Registered::attach(
            &fixture.management,
            &fixture.host,
            fixture.root.path(),
            "trove.alpha",
            "fixture-v2",
            Some(replacement),
        )
        .await,
    );
    browser.quiet().await;
    browser.cancelled(&cancel).await;
    let second = browser.watch().await;
    assert_ne!(
        first["bindings"][0]["rule_ref"]["declaration_digest"],
        second["bindings"][0]["rule_ref"]["declaration_digest"]
    );
    assert_eq!(second["bindings"][0]["rule_ref"]["artifact"], "fixture-v2");
    assert!(
        second["bindings"][0]["collection"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .any(|field| field["id"] == "user_agent" && field["required"] == true)
    );
    let capture = browser.next().await;
    assert_eq!(
        capture["target"]["rule_ref"],
        second["bindings"][0]["rule_ref"]
    );
    browser.credentials(&capture, "replacement").await;
    saved(&session, 2, 1).await;
    // A real Host removal can precede Management's cleanup. Its subsequent typed
    // already-removed failure must survive while the changed registry still wakes.
    fixture.host.remove("trove.alpha").await.unwrap();
    assert!(matches!(
        fixture.management.remove_plugin("trove.alpha").await,
        Err(trove_management::Error::Plugin(
            weft_plugin_host::Error::Invalid(_)
        ))
    ));
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], second["request_id"]);
    state(&session, |snapshot| {
        matches!(
            snapshot.bindings[0].collection,
            Collection::Unavailable {
                code: CredentialRefreshCode::NotFound
            }
        )
    })
    .await;
    browser.quiet().await;
    browser.cancelled(&cancel).await;
    tokio::time::timeout(WAIT, session.close())
        .await
        .unwrap()
        .unwrap();
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}
