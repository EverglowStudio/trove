use super::*;
use crate::w2s_contracts::{TestHost, base_draft};
use tokio::{net::UnixListener, sync::Barrier};
use trove_core::library::views::ProviderDiagnosticRule;
use weft_plugin_sdk::{
    Call, ConnectError, DiscoverRequest, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin,
    PluginStream, ReadRequest, Server,
};

fn rules(declared: bool) -> Vec<ProviderDiagnosticRule> {
    if !declared {
        return vec![];
    }
    vec![ProviderDiagnosticRule {
        code: "resource_exhausted".into(),
        message_exact: None,
        message_prefix: Some("Rate ".into()),
        label: "plugin.rpc/resource_exhausted/fixture.http_429".into(),
        http_status: None,
    }]
}

struct Provider {
    artifact: &'static str,
    declared: bool,
    gate: Arc<Barrier>,
}

impl Plugin for Provider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "fixture".into(),
            artifact: self.artifact.into(),
            capabilities: vec!["discover".into(), "read".into()],
            incremental_discovery: true,
            metadata: serde_json::to_vec(&ProviderManifestMetadata {
                diagnostics: rules(self.declared),
                ..Default::default()
            })
            .unwrap(),
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        assert_eq!(self.artifact, "v1");
        self.gate.wait().await;
        self.gate.wait().await;
        Err(ConnectError::resource_exhausted("Rate retry_after=7200"))
    }

    async fn read(
        &self,
        _: Call,
        _: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        unreachable!()
    }
}

#[tokio::test]
async fn pinned_rpc_rules_survive_default_changes_through_failure_settlement() {
    let now = 1_700_000_000_000;
    for declared in [false, true] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let path = root.path().to_owned();
        let host = TestHost::open_with_time(root, Some(now)).await;
        let m = &host.management;
        let gate = Arc::new(Barrier::new(2));
        let stop = CancellationToken::new();
        let mut tasks = Vec::new();
        let mut serve = |artifact: &'static str, declared| {
            let socket = path.join(format!("{artifact}.sock"));
            let listener = UnixListener::bind(&socket).unwrap();
            let server = Server::new(Provider {
                artifact,
                declared,
                gate: gate.clone(),
            })
            .unwrap();
            let shutdown = stop.clone();
            tasks.push(tokio::spawn(async move {
                server.serve(listener, shutdown).await
            }));
            Registration {
                plugin_id: "fixture".into(),
                artifact: artifact.into(),
                endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(socket),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            }
        };
        let original = serve("v1", declared);
        let replacement = serve("v2", !declared);
        // Reuse the synthetic account without retaining the fixture's artifact pin.
        let selection = crate::external::tests::selected(&m.store).await;
        let account = selection.execution.binding.account.id.to_string();
        m.store
            .external_cancel(&crate::external::CancelOperation {
                command_id: uuid::Uuid::now_v7(),
                operation_id: selection.operation.id,
                expected_revision: 1,
            })
            .await
            .unwrap();
        m.restore_plugin_versions(path.join("plugins.json"), vec![(original, None)], |_| {
            Err(Error::NotFound)
        })
        .await
        .unwrap();
        let draft = base_draft(
            &m.store.node_id,
            "fixture",
            "creator/limits",
            Some(account.clone()),
        );
        let key = m
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: "space".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
                draft_json: serde_json::to_vec(&draft).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .key
            .into_option()
            .unwrap();
        // Change the default while the original discovery RPC is in flight.
        let switch = async {
            gate.wait().await;
            m.activate_plugin_version("v2".into(), (replacement, None))
                .await
                .unwrap();
            gate.wait().await;
        };
        let (checked, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(m.check_subscription_for_test("space", &key.item_id), switch)
        })
        .await
        .unwrap();
        checked.unwrap();

        let expected = if declared {
            "plugin.rpc/resource_exhausted/fixture.http_429/retry_after_7200"
        } else {
            "plugin.rpc/resource_exhausted"
        };
        let history = m
            .store
            .subscription_history(&key, "", 1, true)
            .await
            .unwrap();
        let run = &history.runs[0];
        assert_eq!(run.state, "failed");
        assert_eq!(run.diagnostic_label.as_deref(), Some(expected));
        assert_eq!(
            m.store
                .job_diagnostic(&run.command_id)
                .await
                .unwrap()
                .as_deref(),
            Some(expected)
        );
        assert_eq!(
            store::records::provider_hold_until(&m.store.connection, "space", "fixture", &account)
                .await
                .unwrap(),
            declared.then_some(now + 7_200_000)
        );
        let logging = m.logging.clone();
        stop.cancel();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        let root = host.close().await;
        logging.close().await.unwrap();
        let log = std::fs::read_to_string(
            root.path()
                .join("logs")
                .join(weft_host_logging::ACTIVE_FILE),
        )
        .unwrap();
        assert!(!log.contains("Rate retry_after="));
        assert!(log.lines().any(|line| {
            let entry: serde_json::Value = serde_json::from_str(line).unwrap();
            let fields = &entry["fields"];
            fields["operation"] == "run_job"
                && fields["job_id"] == run.command_id
                && fields["diagnostic_label"] == expected
        }));
    }
}
