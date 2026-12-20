use super::*;
use crate::subscription_pull::{CredentialReady, PullClaim, PullUpdate};
use crate::w2s_contracts::{TestHost, base_draft};
use weft_plugin_sdk as sdk;

const NOW: i64 = 1_700_000_000_000;
const SPACE: &str = "space";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn subscription(m: &Management, node: &str, account: &str, name: &str) -> SubscriptionItem {
    let draft = base_draft(node, "fixture", name, Some(account.into()));
    let entry = m
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    m.store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(entry.key.into_option().unwrap().item_id)
        .await
        .unwrap()
}

#[tokio::test]
async fn remote_credential_ready_reclaims_the_original_command_exclusively() {
    let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(NOW)).await;
    let m = &host.management;
    let node = "remote-worker";
    let account = id();
    let item = subscription(m, node, &account, "creator/remote").await;
    let run = m
        .store
        .admit_subscription(SPACE, &item, "v1", None, None, NOW)
        .await
        .unwrap()
        .unwrap();
    let PullClaim::Assigned((_, _, claim)) = m
        .claim_subscription_pull(node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected initial lease");
    };
    m.record_subscription_pull(
        &claim.lease_proof(),
        PullUpdate::Failed {
            kind: FailureKind::Authentication,
            credential_revision: Some(1),
        },
    )
    .await
    .unwrap();
    m.check_subscription_for_test(SPACE, &item.item_id)
        .await
        .unwrap();
    let PullClaim::Waiting(wait) = m
        .claim_subscription_pull(node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected credential pause");
    };
    assert_eq!(wait.command_id, run.command_id);
    let mut ready = CredentialReady {
        command_id: wait.command_id,
        failed_attempt: wait.failed_attempt,
        revision: wait.failed_revision,
    };
    assert!(matches!(
        m.claim_subscription_pull(node, SPACE, "", Some(&ready))
            .await,
        Err(Error::Conflict)
    ));
    ready.revision += 1;
    let PullClaim::Assigned((_, _, retry)) = m
        .claim_subscription_pull(node, SPACE, "", Some(&ready))
        .await
        .unwrap()
    else {
        panic!("expected retry lease");
    };
    assert_eq!(retry.lease_proof().key, claim.lease_proof().key);
    assert_eq!(retry.lease_proof().attempt, wait.failed_attempt + 1);
    let peer = subscription(m, node, &account, "creator/peer").await;
    assert!(
        m.store
            .admit_subscription(SPACE, &peer, "v1", None, None, NOW)
            .await
            .unwrap()
            .is_none()
    );
    host.close().await;
}

struct Fixture;

impl sdk::Plugin for Fixture {
    fn manifest(&self) -> sdk::Manifest {
        sdk::Manifest {
            protocol_version: sdk::PROTOCOL_VERSION,
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _: sdk::Call,
        _: sdk::DiscoverRequest,
    ) -> std::result::Result<sdk::DiscoveryStream, sdk::ConnectError> {
        unreachable!()
    }

    async fn read(
        &self,
        _: sdk::Call,
        _: sdk::ReadRequest,
    ) -> std::result::Result<sdk::PluginStream, sdk::ConnectError> {
        unreachable!()
    }
}

async fn paused_history(m: &Management, account: &str) -> runs::Model {
    let store = &m.store;
    let item = subscription(m, &store.node_id, account, "creator/history").await;
    let head = store
        .admit_subscription(SPACE, &item, "v1", None, None, NOW)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(
            Some(&item),
            &head,
            RunOutcome {
                state: "completed",
                discovered: 0,
                skipped: 0,
                skip_counts: Default::default(),
                published: 0,
                files: storage::FileSettlement {
                    checkpoint: Some(b"head".to_vec()),
                    all_expected_published_and_projected: true,
                    ..Default::default()
                },
                error: None,
                retry_after_ms: 0,
                diagnostic_label: None,
                paused_credential_revision: None,
            },
            NOW,
        )
        .await
        .unwrap();
    let caps = serde_json::from_value(serde_json::json!({
        "kind": item.subscription.kind, "continuous_history": true
    }))
    .unwrap();
    let run = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            Some(&caps),
            NOW,
            storage::Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let jobs = m.ingest.jobs();
    let claim = jobs
        .claim(
            &store::job_key(&run.command_id).unwrap(),
            &store.node_id,
            "worker",
            60_000,
        )
        .await
        .unwrap();
    jobs.fail(
        &claim,
        weft_ingest::jobs::JobFailure {
            kind: FailureKind::Authentication,
            operation: "discover".into(),
            detail: "0".into(),
        },
    )
    .await
    .unwrap();
    m.check_subscription_for_test(SPACE, &item.item_id)
        .await
        .unwrap();
    store
        .put_credential(account, 0, br#"{"version":1}"#.to_vec(), &id())
        .await
        .unwrap();
    run
}

#[tokio::test]
async fn credential_history_pairs_in_both_orders_past_a_waiting_manual_window() {
    for history_first in [true, false] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let socket = root.path().join("fixture.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let server = sdk::Server::new(Fixture).unwrap();
        let stop = CancellationToken::new();
        let done = stop.clone();
        let task = tokio::spawn(async move { server.serve(listener, done).await });
        let host = TestHost::open_with_time(root, Some(NOW)).await;
        let m = &host.management;
        m.register(
            Registration {
                plugin_id: "fixture".into(),
                artifact: "v1".into(),
                endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(socket),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();
        let store = &m.store;
        let account = id();
        store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(
                        Account {
                            id: account.clone(),
                            provider: "fixture".into(),
                            remote_id: "account".into(),
                            label: "Account".into(),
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
        let page = paused_history(m, &account).await;
        let due = subscription(m, &store.node_id, &account, "creator/due").await;
        let manual = subscription(m, &store.node_id, &account, "creator/manual").await;
        let key = SubscriptionKey {
            workspace_id: SPACE.into(),
            item_id: manual.item_id,
            ..Default::default()
        };
        store
            .put_backfill(
                &key,
                PutSubscriptionBackfillRequest {
                    window_id: id(),
                    after: b"start".to_vec(),
                    through: b"end".to_vec(),
                    ..Default::default()
                },
                NOW,
            )
            .await
            .unwrap();
        let library = store.library(SPACE).unwrap();
        let mut probes = history::Probes::default();
        let mut turns = history::Turns::default();
        let mut scan = AdmissionScan::new(&mut probes, &mut turns);
        let (first, second) = if history_first {
            (&page.subscription_item_id, &due.item_id)
        } else {
            (&due.item_id, &page.subscription_item_id)
        };
        let epoch_stop = m.current_active_token();
        let a = m
            .prepare_subscription_check(SPACE, &library, first, false, &mut scan, None, &epoch_stop)
            .await
            .unwrap()
            .unwrap();
        assert!(
            m.prepare_subscription_check(
                SPACE,
                &library,
                &key.item_id,
                false,
                &mut scan,
                None,
                &epoch_stop
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(scan.deferred(&account, a.account_guard.as_ref().unwrap().kind));
        let b = m
            .prepare_subscription_check(
                SPACE,
                &library,
                second,
                false,
                &mut scan,
                None,
                &epoch_stop,
            )
            .await
            .unwrap()
            .unwrap();
        let (retry, ordinary) = if history_first { (a, b) } else { (b, a) };
        assert_eq!(retry.run.command_id, page.command_id);
        assert_eq!(retry.run.state, "retrying");
        assert_eq!(retry.account_guard.as_ref().unwrap().kind, RunKind::History);
        assert_eq!(
            ordinary.account_guard.as_ref().unwrap().kind,
            RunKind::Ordinary
        );
        assert!(
            storage::state_in(&store.connection, &key)
                .await
                .unwrap()
                .active_command_id
                .is_none()
        );
        drop((retry, ordinary, library));
        stop.cancel();
        task.await.unwrap().unwrap();
        host.close().await;
    }
}
