use super::*;
use weft_plugin_sdk::{ActionRequest, ActionResponse};

struct Probe {
    calls: Arc<AtomicUsize>,
    account: String,
    response: Response,
}

enum Response {
    LegacyManifest,
    Success,
    Limited(bool),
    Block {
        ready: tokio::sync::mpsc::UnboundedSender<String>,
        resume: Arc<tokio::sync::Notify>,
        version: u8,
        reserve: u64,
    },
}

impl Plugin for Probe {
    fn manifest(&self) -> Manifest {
        let mut manifest = Fixture(self.calls.clone(), None).manifest();
        if matches!(self.response, Response::LegacyManifest) {
            manifest.metadata = br#"{"quality_upgrade":true}"#.to_vec();
        }
        manifest.capabilities.push("action".into());
        manifest
    }

    async fn discover_stream(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        panic!("an allowance check must not start discovery")
    }

    async fn read(
        &self,
        _: Call,
        _: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        panic!("an allowance check must not read any media")
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> std::result::Result<ActionResponse, ConnectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.action, "trove.quality_allowance.v2");
        assert!(request.payload.is_empty());
        assert_eq!(call.invocation.account_ref.as_ref(), Some(&self.account));
        let input: Value = serde_json::from_slice(&request.context).unwrap();
        assert_eq!(input["cookie"], "session=fixture");
        assert_eq!(input["quality_account"]["cookie"], "session=budget");
        assert!(input["route"].is_object());
        assert_eq!(input["version"], 1);
        assert_eq!(input["quality_account"]["version"], 1);
        assert_eq!(input["quality_account"].as_object().unwrap().len(), 2);
        assert!(input["allowance_expires_at_ms"].as_i64().unwrap() > 0);
        assert_eq!(input.as_object().unwrap().len(), 5);
        let (version, reserve) = match &self.response {
            Response::LegacyManifest => panic!("legacy provider received an allowance request"),
            Response::Success => (2, 10_000),
            Response::Limited(with_delay) => {
                let mut error = ConnectError::resource_exhausted("quality_rate_limited");
                if *with_delay {
                    error
                        .trailers_mut()
                        .insert("retry-after", "71".parse().unwrap());
                }
                return Err(error);
            }
            Response::Block {
                ready,
                resume,
                version,
                reserve,
            } => {
                ready
                    .send(input["route"]["lease_id"].as_str().unwrap().into())
                    .unwrap();
                tokio::select! {
                    _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("stopped")),
                    _ = resume.notified() => (*version, *reserve),
                }
            }
        };
        Ok(ActionResponse {
            invocation: Some(call.invocation).into(),
            payload: serde_json::to_vec(&json!({
                "version":version,"same_member":true,"views_used":99,"views_limit":50_000,
                "views_reserve":reserve,"balance_lower":0,"balance_unit":10,"balance_reserve":25
            }))
            .unwrap(),
            ..Default::default()
        })
    }
}

#[test]
fn preview_reads_allowance_once_without_candidates_and_preserves_unknown_outcome() {
    run_import_contract(probe);
}

#[tokio::main(flavor = "current_thread")]
async fn probe() {
    let now = 1_800_000_000_000i64;
    let mut host = TestHost::open_with_time(tempfile::tempdir().unwrap(), Some(now)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let store = &host.management.store;
    let account = create_account(store, PROVIDER, "content")
        .await
        .account
        .id
        .to_string();
    let budget = create_account(store, PROVIDER, "budget")
        .await
        .account
        .id
        .to_string();
    store
        .put_credential(
            &budget,
            1,
            br#"{"version":1,"cookie":"session=budget"}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();
    let request = id();
    let mut config = json!({"mode":"preview","workspace":SPACE,
        "execution_node_id":store.node_id,"provider":PROVIDER,
        "account_ref":account,"quota_account_ref":budget,"route":"direct",
        "allowance_check":{"request_id":request,"expires_at_ms":now+60_000}});
    let root = host._root.path().to_path_buf();
    let receipt = |key: &str| root.join(format!("quality-allowance-{key}.json"));
    let write = |config: &Value| {
        std::fs::write(root.join("quality-backfill.json"), config.to_string()).unwrap()
    };
    let plugin = || Probe {
        calls: calls.clone(),
        account: budget.clone(),
        response: Response::Success,
    };
    host.attach_plugin(plugin()).await;
    write(&config);
    let preview = status(&host).await;
    assert_eq!(preview["inventory"]["candidates"], 0);
    assert_eq!(preview["queue"]["ready"], 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let bytes = std::fs::read_to_string(receipt(&request)).unwrap();
    assert!(!bytes.contains("session=") && !bytes.contains(&account) && !bytes.contains(&budget));
    let report: Value = serde_json::from_str(&bytes).unwrap();
    assert_eq!(report["state"], "checked");
    assert_eq!(report["allowance"]["version"], 2);
    assert_eq!(report["allowance"]["views_reserve"], 10_000);
    assert_eq!(report["allowance"]["views_used"], 99);
    assert_eq!(report["allowance"]["balance_lower"], 0);
    let pending = id();
    let expired = id();
    std::fs::write(receipt(&pending), br#"{"state":"unconfirmed"}"#).unwrap();
    for (key, elapsed) in [(&request, 1), (&pending, 2), (&expired, 60_000)] {
        let dir = host.close().await;
        config["allowance_check"]["request_id"] = json!(key);
        write(&config);
        host = TestHost::open_with_time(dir, Some(now + elapsed)).await;
        host.attach_plugin(plugin()).await;
        let preview = status(&host).await;
        assert_eq!(preview["queue"]["ready"], 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    assert_eq!(std::fs::read_to_string(receipt(&request)).unwrap(), bytes);
    assert_eq!(
        std::fs::read_to_string(receipt(&pending)).unwrap(),
        r#"{"state":"unconfirmed"}"#
    );
    assert!(!receipt(&expired).exists());
    // A different plugin instance cannot spend the next request before the
    // previous generation's protected window expires.
    let second = id();
    config["allowance_check"] = json!({"request_id":second, "expires_at_ms":now+600_000});
    for (elapsed, expected) in [(100_000, 1), (300_001, 2)] {
        host = TestHost::open_with_time(host.close().await, Some(now + elapsed)).await;
        host.attach_plugin(plugin()).await;
        write(&config);
        assert_eq!(status(&host).await["queue"]["ready"], 0);
        assert_eq!(calls.load(Ordering::SeqCst), expected);
        assert_eq!(receipt(&second).exists(), expected == 2);
    }
    host.close().await;
}

fn configure_check(
    host: &TestHost,
    provider: &str,
    account: &str,
    budget: &str,
) -> std::path::PathBuf {
    let store = &host.management.store;
    let request = id();
    let config = json!({"mode":"preview","workspace":SPACE,
        "execution_node_id":store.node_id,"provider":provider,
        "account_ref":account,"quota_account_ref":budget,"route":"direct",
        "allowance_check":{"request_id":request,"expires_at_ms":store.now_ms()+600_000}});
    let root = host._root.path();
    std::fs::write(root.join("quality-backfill.json"), config.to_string()).unwrap();
    root.join(format!("quality-allowance-{request}.json"))
}

async fn account_with(host: &TestHost, provider: &str, name: &str, payload: &Value) -> String {
    let store = &host.management.store;
    let key = create_account(store, provider, name)
        .await
        .account
        .id
        .to_string();
    store
        .put_credential(&key, 1, serde_json::to_vec(payload).unwrap(), &id())
        .await
        .unwrap();
    key
}

#[test]
fn allowance_preserves_shared_limits_and_drains_revoked_calls() {
    // The deadline case advances Tokio time. Each scenario must start
    // with a fresh clock for the SDK's real socket handshake.
    for scenario in [
        "limited",
        "bare_limit",
        "expired",
        "changed",
        "stopped",
        "missing",
        "revoked",
        "legacy_manifest",
        "legacy",
        "wrong_reserve",
    ] {
        run_import_contract(move || admission(scenario));
    }
}

#[tokio::main(flavor = "current_thread")]
async fn admission(scenario: &'static str) {
    let now = 1_800_000_000_000;
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let account = create_account(&host.management.store, PROVIDER, "content")
        .await
        .account
        .id
        .to_string();
    let budget = account_with(
        &host,
        PROVIDER,
        "budget",
        &json!({"version":1,"cookie":"session=budget"}),
    )
    .await;
    let receipt = configure_check(&host, PROVIDER, &account, &budget);
    if scenario == "expired" {
        let path = host._root.path().join("quality-backfill.json");
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["allowance_check"]["expires_at_ms"] = json!(now + 60_000);
        std::fs::write(&path, config.to_string()).unwrap();
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let resume = Arc::new(tokio::sync::Notify::new());
    let response = match scenario {
        "legacy_manifest" => Response::LegacyManifest,
        "limited" | "bare_limit" => Response::Limited(scenario == "limited"),
        "missing" => {
            host.management
                .store
                .delete_credential(&budget, 2, &id())
                .await
                .unwrap();
            Response::Success
        }
        _ => Response::Block {
            ready: tx,
            resume: resume.clone(),
            version: if scenario == "legacy" { 1 } else { 2 },
            reserve: if scenario == "wrong_reserve" {
                5_000
            } else {
                10_000
            },
        },
    };
    host.attach_plugin(Probe {
        calls: calls.clone(),
        account: budget.clone(),
        response,
    })
    .await;
    if scenario == "legacy_manifest" {
        let report = status(&host).await;
        assert_eq!(report["allowance_error"], false, "{report}");
        assert!(!receipt.try_exists().unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        host.close().await;
        return;
    }
    if matches!(scenario, "limited" | "bare_limit" | "missing") {
        let report = status(&host).await;
        assert_eq!(report["inventory"]["candidates"], 0);
        assert_eq!(report["observed_ms"], now);
        assert_eq!(report["partial"], false);
        for key in [&account, &budget] {
            let held = host
                .management
                .store
                .check_account_hold(SPACE, PROVIDER, key)
                .await
                .unwrap();
            assert_eq!(
                held,
                match scenario {
                    "limited" => Some(71_000),
                    "bare_limit" => Some(300_000),
                    _ => None,
                }
            );
        }
    } else {
        assert!(!host._root.path().join("quality-status.json").exists());
        let _ticks = host.management.start_history_scheduler_for_test(SPACE);
        let lease = tokio::time::timeout(Duration::from_secs(8), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let token = host._routes.watch_lease(lease.clone()).await.unwrap();
        assert!(!token.is_cancelled());
        let pending: Value = serde_json::from_slice(&std::fs::read(&receipt).unwrap()).unwrap();
        assert_eq!(pending["state"], "unconfirmed");
        if scenario == "expired" {
            // The route is already live. Expire the local request before
            // the transport timeout without releasing the provider gate.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(61)).await;
            tokio::time::resume();
            assert_eq!(await_report(&host, scenario).await["queue"]["ready"], 0);
        } else if scenario == "stopped" {
            tokio::time::timeout(Duration::from_secs(8), host.management.close())
                .await
                .unwrap()
                .unwrap();
        } else {
            if scenario == "changed" {
                host.management
                    .store
                    .delete_credential(&budget, 2, &id())
                    .await
                    .unwrap();
            } else if scenario == "revoked" {
                std::fs::remove_file(host._root.path().join("quality-backfill.json")).unwrap();
            }
            resume.notify_one();
            assert_eq!(await_report(&host, scenario).await["queue"]["ready"], 0);
        }
        assert!(host._routes.watch_lease(lease).await.is_err());
    }
    let report: Value = serde_json::from_slice(&std::fs::read(&receipt).unwrap()).unwrap();
    assert_eq!(report["state"], "failed", "{scenario}");
    assert!(report.get("allowance").is_none());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        usize::from(scenario != "missing")
    );
    host.close().await;
}

#[test]
fn revocation_during_the_receipt_write_prevents_both_outbound_calls() {
    run_import_contract(revoke_before_dispatch);
}

#[tokio::main(flavor = "current_thread")]
async fn revoke_before_dispatch() {
    for revoke_budget in [false, true] {
        let mut host = TestHost::open().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let content = create_account(&host.management.store, PROVIDER, "content")
            .await
            .account
            .id
            .to_string();
        let budget = account_with(
            &host,
            PROVIDER,
            "budget",
            &json!({"version":1,"cookie":"session=budget"}),
        )
        .await;
        let path = configure_check(&host, PROVIDER, &content, &budget);
        host.attach_plugin(Probe {
            calls: calls.clone(),
            account: budget.clone(),
            response: Response::Success,
        })
        .await;
        let (key, rev) = if revoke_budget {
            (budget, 2)
        } else {
            (content, 1)
        };
        let manager = Arc::downgrade(&host.management);
        let receipt = path.clone();
        let removed = Arc::new(tokio::sync::Notify::new());
        let completed = removed.clone();
        *host.management.allowance_claim_hook.lock().unwrap() = Some(Arc::new(move || {
            let host = manager.upgrade().unwrap();
            let key = key.clone();
            let receipt = receipt.clone();
            let completed = completed.clone();
            Box::pin(async move {
                let pending: Value =
                    serde_json::from_slice(&std::fs::read(receipt).unwrap()).unwrap();
                assert_eq!(pending["state"], "unconfirmed");
                // A fresh workspace must support the actual indexed inventory
                // query before the scheduler can claim the allowance.
                let library = host.store.library(SPACE).unwrap();
                let page = scan(
                    &library,
                    &host.store,
                    PROVIDER,
                    "",
                    128,
                    &Evidence::default(),
                )
                .await
                .unwrap();
                assert!(page.candidates.is_empty() && page.next.is_none());
                host.store
                    .delete_credential(&key, rev, &id())
                    .await
                    .unwrap();
                completed.notify_one();
            })
        }));
        let preview = status(&host).await;
        tokio::time::timeout(Duration::from_secs(1), removed.notified())
            .await
            .unwrap();
        assert_eq!(preview["queue"]["ready"], 0);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "received stale credentials"
        );
        let status: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(status["state"], "failed");
        assert!(status.get("allowance").is_none());
        host.close().await;
    }
}

#[test]
#[ignore = "requires a provider executable and two loopback origins"]
fn allowance_external_provider_roundtrip() {
    run_import_contract(external);
}

#[tokio::main(flavor = "current_thread")]
async fn external() {
    #[derive(Deserialize)]
    struct Sample {
        provider: String,
        artifact: String,
        executable: std::path::PathBuf,
        content: Value,
        budget: Value,
        expected: Value,
    }
    let sample: Sample = serde_json::from_slice(
        &std::fs::read(std::env::var_os("TROVE_TEST_QUALITY_SAMPLE").unwrap()).unwrap(),
    )
    .unwrap();
    let host = TestHost::open().await;
    let mut registration =
        Registration::executable(&sample.provider, &sample.artifact, sample.executable);
    let Endpoint::Executable(exec) = &mut registration.endpoint else {
        unreachable!()
    };
    exec.env.insert(
        "TROVE_QUALITY_DIR".into(),
        host._root.path().as_os_str().into(),
    );
    let handle = host.host.register(registration).await.unwrap();
    host.management.attach_plugin(handle, None).await.unwrap();
    let account = account_with(&host, &sample.provider, "content", &sample.content).await;
    let budget = account_with(&host, &sample.provider, "budget", &sample.budget).await;
    let receipt = configure_check(&host, &sample.provider, &account, &budget);
    let preview = status(&host).await;
    assert_eq!(preview["inventory"]["candidates"], 0);
    assert_eq!(preview["queue"]["ready"], 0);
    let report: Value = serde_json::from_slice(&std::fs::read(receipt).unwrap()).unwrap();
    assert_eq!(report["state"], "checked");
    assert_eq!(report["allowance"], sample.expected);
    host.close().await;
}
