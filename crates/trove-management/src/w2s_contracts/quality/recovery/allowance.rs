use super::*;
use weft_plugin_sdk::{ActionRequest, ActionResponse};

struct Probe {
    calls: Arc<AtomicUsize>,
    account: String,
}

impl Plugin for Probe {
    fn manifest(&self) -> Manifest {
        let mut manifest = Fixture(self.calls.clone(), None).manifest();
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
        assert_eq!(request.action, "trove.quality_allowance.v1");
        assert!(request.payload.is_empty());
        assert_eq!(call.invocation.account_ref.as_ref(), Some(&self.account));
        let input: Value = serde_json::from_slice(&request.context).unwrap();
        assert_eq!(input["cookie"], "session=fixture");
        assert_eq!(input["quality_account"]["cookie"], "session=budget");
        assert!(input["route"].is_object());
        assert_eq!(input["version"], 1);
        assert_eq!(input["quality_account"]["version"], 1);
        assert_eq!(input["quality_account"].as_object().unwrap().len(), 2);
        assert_eq!(input.as_object().unwrap().len(), 4);
        Ok(ActionResponse {
            invocation: Some(call.invocation).into(),
            payload: serde_json::to_vec(&json!({
                "version":1,"same_member":true,"views_used":99,"views_limit":100,
                "views_reserve":5,"balance_lower":0,"balance_unit":10,"balance_reserve":25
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
        account: account.clone(),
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
    host.close().await;
}
