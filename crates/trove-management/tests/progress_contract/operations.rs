use super::*;
use std::fs;

const PRIVATE_TEXT: &str = "synthetic-private-material";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operational_digest_reads_admitted_work_storage_and_public_credentials() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut account_ids = [id(), id()];
    account_ids.sort();
    for account_id in &account_ids {
        h.management
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(
                        Account {
                            id: account_id.clone(),
                            provider: "management-fixture".into(),
                            remote_id: format!("{PRIVATE_TEXT}/{account_id}"),
                            label: PRIVATE_TEXT.into(),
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
    }
    h.management
        .store
        .put_credential(
            &account_ids[0],
            0,
            serde_json::to_vec(&serde_json::json!({"credentials":{"token": PRIVATE_TEXT}}))
                .unwrap(),
            &id(),
        )
        .await
        .unwrap();
    let command = submit(&h, "file").await;
    let first = client
        .get_status_digest(StatusDigestRequest {
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(first.credentials.len(), 1);
    assert_eq!(first.credentials[0].account_id, account_ids[0]);
    assert_eq!(first.credentials[0].status.phase, CredentialPhase::Ready);
    assert_eq!(first.next_account, account_ids[0]);
    assert_eq!(first.workload.queued_jobs, 1);
    assert_eq!(first.workload.registered_providers, 1);
    assert_eq!(first.storage.cas_ready_bytes, 0);
    assert!(first.storage.database_bytes > 0);
    assert!(first.storage.cas_volume_available_bytes.unwrap() > 0);
    assert!(
        first.storage.cas_volume_total_bytes.unwrap()
            >= first.storage.cas_volume_available_bytes.unwrap()
    );
    assert!(first.storage.load_one_minute.unwrap() >= 0.0);
    assert!(!first.routes.closed && !first.routes.failed);
    assert!(
        !serde_json::to_string(&first)
            .unwrap()
            .contains(PRIVATE_TEXT)
    );
    h.management
        .start(start(&command))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let second = client
        .get_status_digest(StatusDigestRequest {
            after_account: first.next_account,
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(second.credentials[0].account_id, account_ids[1]);
    assert_eq!(second.credentials[0].status.phase, CredentialPhase::Missing);
    assert!(second.next_account.is_empty());
    assert_eq!(second.workload.active_jobs, 0);
    assert_eq!(second.workload.queued_jobs, 0);
    assert_eq!(second.storage.cas_ready_bytes, CONTENT.len() as u64);
    // A real job produces correlated host events. The final failure/code is
    // handled by the same owner that records these successful phase transitions.
    h.logging.close().await.unwrap();
    let log = client
        .query_logs(QueryLogsRequest {
            filter: Some(HostLogFilter {
                job_id: Some(command),
                provider_id: Some("management-fixture".into()),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        log.entries
            .iter()
            .any(|e| e.phase == Some(TaskPhase::Done.into()))
    );
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_filters_cursor_rotation_tail_and_redaction_cross_connect() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let job = id();
    let subscription = id();
    let error = id();
    let emit = |received_bytes: u64| {
        tracing::dispatcher::with_default(&h.logging.dispatch(), || {
            tracing::warn!(target: "trove::management", job_id = %job, subscription_id = %subscription,
                provider_id = "management-fixture", error_id = %error, error_code = 16,
                phase = 5, received_bytes, error = PRIVATE_TEXT, "{PRIVATE_TEXT}");
        });
    };
    let filter = HostLogFilter {
        level: Some(LogLevel::Warn.into()),
        provider_id: Some("management-fixture".into()),
        subscription_id: Some(subscription.clone()),
        job_id: Some(job.clone()),
        ..Default::default()
    };
    let request = |after: String| QueryLogsRequest {
        filter: Some(filter.clone()).into(),
        after,
        limit: 1,
        ..Default::default()
    };
    emit(1);
    // Wait for a definitive writer receipt before opening a tail at the active EOF.
    let first = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let page = client
                .query_logs(request(String::new()))
                .await
                .unwrap()
                .into_owned();
            if let Some(entry) = page.entries.into_iter().next() {
                break entry;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut tail = client
        .tail_logs(TailLogsRequest {
            filter: Some(filter.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    emit(2);
    let next = tokio::time::timeout(Duration::from_secs(10), tail.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert_eq!(next.received_bytes, Some(2));
    assert_eq!(next.error_code, Some(TaskErrorCode::Unauthenticated.into()));
    assert_eq!(next.phase, Some(TaskPhase::SourceDownload.into()));
    assert_eq!(next.error_id.as_deref(), Some(error.as_str()));
    drop(tail);
    tracing::dispatcher::with_default(&h.logging.dispatch(), || {
        tracing::warn!(target: "trove::management", job_id = %job, provider_id = PRIVATE_TEXT, operation = PRIVATE_TEXT, "{PRIVATE_TEXT}");
        tracing::warn!(target: "arbitrary.synthetic-private-material", error_id = %error, field = PRIVATE_TEXT);
    });
    h.logging.close().await.unwrap();
    let page = client
        .query_logs(request(String::new()))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(page.entries, std::slice::from_ref(&first));
    assert_eq!(page.next, first.cursor);
    let dir = h.root.path().join("logs");
    // Exercise the rename/create window with a gap in the retained numbers.
    fs::rename(dir.join("host.jsonl"), dir.join("host.2.jsonl")).unwrap();
    let resumed = client
        .query_logs(request(page.next))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resumed.entries, std::slice::from_ref(&next));
    assert!(resumed.next.is_empty());
    let mut tail = client
        .tail_logs(TailLogsRequest {
            after: first.cursor.clone(),
            filter: Some(filter.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    fs::File::create(dir.join("host.jsonl")).unwrap();
    assert_eq!(
        tail.message().await.unwrap().unwrap().to_owned_message(),
        next
    );
    drop(tail);
    let all = client
        .query_logs(QueryLogsRequest {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!serde_json::to_string(&all).unwrap().contains(PRIVATE_TEXT));
    assert!(
        all.entries
            .iter()
            .any(|e| e.component == "other" && e.error_id.is_none())
    );
    for excluded in [
        HostLogFilter {
            since_ms: Some(next.timestamp_ms + 1),
            ..filter.clone()
        },
        HostLogFilter {
            until_ms: Some(first.timestamp_ms - 1),
            ..filter.clone()
        },
        HostLogFilter {
            level: Some(LogLevel::Error.into()),
            ..filter.clone()
        },
        HostLogFilter {
            job_id: Some(id()),
            ..filter.clone()
        },
        HostLogFilter {
            provider_id: Some(PRIVATE_TEXT.into()),
            ..Default::default()
        },
        HostLogFilter {
            subscription_id: Some(id()),
            ..filter.clone()
        },
    ] {
        assert!(
            client
                .query_logs(QueryLogsRequest {
                    filter: Some(excluded).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned()
                .entries
                .is_empty()
        );
    }
    let window = client
        .query_logs(QueryLogsRequest {
            filter: Some(HostLogFilter {
                since_ms: Some(next.timestamp_ms),
                until_ms: Some(next.timestamp_ms),
                ..filter.clone()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!window.entries.is_empty());
    assert!(
        window
            .entries
            .iter()
            .all(|entry| entry.timestamp_ms == next.timestamp_ms)
    );
    let invalid = client
        .query_logs(QueryLogsRequest {
            filter: Some(HostLogFilter {
                since_ms: Some(2),
                until_ms: Some(1),
                ..filter.clone()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(invalid.code, connectrpc::ErrorCode::InvalidArgument);
    fs::remove_file(dir.join("host.2.jsonl")).unwrap();
    assert_eq!(
        client
            .query_logs(request(first.cursor))
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::OutOfRange
    );
    assert_eq!(
        client
            .query_logs(QueryLogsRequest {
                limit: 129,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::InvalidArgument
    );
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_digest_pages_durable_backfill_state_without_private_material() {
    use trove_core::library::catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute,
    };
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut items = Vec::new();
    for i in 0..2 {
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::Collection,
            title: format!("digest fixture {i}"),
            external_id: ExternalId {
                namespace: "fixture:catalog".into(),
                value: format!("sub-{i}"),
            },
            source_provider: "management-fixture".into(),
            config: SubscriptionConfig {
                enabled: false,
                interval_secs: 3600,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: h.platform.identity().await.unwrap(),
                parent_item_id: None,
                account_ref: None,
            },
        };
        let entry = client
            .ensure_subscription(EnsureSubscriptionRequest {
                command_id: id(),
                workspace_id: "operations".into(),
                draft_json: serde_json::to_vec(&draft).unwrap().into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        let key = entry.key.into_option().unwrap();
        let window = client
            .put_subscription_backfill(PutSubscriptionBackfillRequest {
                key: Some(key.clone()).into(),
                window_id: id(),
                after: PRIVATE_TEXT.as_bytes().to_vec().into(),
                through: b"end".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(window.runtime.backfills.len(), 1);
        items.push(key.item_id);
    }
    items.sort();
    let mut after = String::new();
    for expected in &items {
        let digest = client
            .get_status_digest(StatusDigestRequest {
                after_subscription: after,
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert!(digest.subscription_runtime_available);
        assert_eq!(digest.subscriptions.len(), 1);
        let sub = &digest.subscriptions[0];
        assert_eq!(&sub.subscription_id, expected);
        assert_eq!(sub.provider_id, "management-fixture");
        assert_eq!((sub.backfill_pending, sub.backfill_completed), (1, 0));
        assert_eq!(sub.last_run_at_ms, None);
        assert_eq!(sub.next_run_at_ms, None);
        assert_eq!(sub.last_error, None);
        assert!(
            !serde_json::to_string(&digest)
                .unwrap()
                .contains(PRIVATE_TEXT)
        );
        after = digest.next_subscription;
    }
    assert!(after.is_empty());
    assert_eq!(h.finish().await, None);
}
