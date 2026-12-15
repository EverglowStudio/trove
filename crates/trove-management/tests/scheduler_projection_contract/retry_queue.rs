use super::*;
use std::collections::BTreeSet;
use weft_ingest::jobs::{JobBudget, JobClaim, MAX_PAGE, TargetSnapshot};
use weft_plugin_sdk::TargetCheckpoint;

const PREFIX: &[u8] = &[0xff, 0, b'p'];
const HEAD: &[u8] = &[0, 0xfe, b'h'];
const SKIP: &str = "always-skipped";

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn user_seed_keeps_its_key_and_serialized_size_limits() {
    let h = Harness::open().await;
    let (key, _) = ensure_disabled(&h, "seed-limits").await;
    let seed = |retry_keys| SeedSubscriptionRuntimeRequest {
        key: Some(key.clone()).into(),
        retry_keys,
        ..Default::default()
    };
    assert!(matches!(
        h.management
            .seed_subscription_runtime(seed(vec!["x".repeat(1025)]))
            .await,
        Err(trove_management::Error::Invalid(_))
    ));
    let escaped: Vec<_> = (0..24)
        .map(|i| format!("{i:02}{}", "\u{1}".repeat(1022)))
        .collect();
    assert!(serde_json::to_vec(&escaped).unwrap().len() > 128 * 1024);
    assert!(matches!(
        h.management.seed_subscription_runtime(seed(escaped)).await,
        Err(trove_management::Error::Capacity)
    ));
    let valid = vec!["x".repeat(1024)];
    let entry = h
        .management
        .seed_subscription_runtime(seed(valid.clone()))
        .await
        .unwrap();
    assert_eq!(entry.runtime.retry_keys, valid);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn large_retry_queue_survives_reopen_and_dispatches_fairly() {
    let disk = tempfile::tempdir().unwrap();
    exercise(format!("sqlite:{}", disk.path().join("library").display())).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_large_retry_queue_survives_reopen_and_dispatches_fairly() {
    let url = env::var("TROVE_TEST_DATABASE_URL").unwrap();
    weft_core::service::Owner::migrate(&url).await.unwrap();
    exercise(url).await;
}

async fn settle(
    h: &Harness,
    claim: &JobClaim,
    root: &TargetSnapshot,
    ids: &[String],
    recovered: Option<&str>,
) {
    let proof = claim.lease_proof();
    for (page, chunk) in ids.chunks(MAX_PAGE as usize).enumerate() {
        let offset = page * MAX_PAGE as usize;
        let last = offset + chunk.len() == ids.len();
        let mut targets = Vec::new();
        let mut checkpoints = Vec::new();
        for (i, key) in chunk.iter().enumerate() {
            targets.push(SourceTarget {
                id: key.clone(),
                name: format!("file-{}", offset + i),
                size: Some(3),
                directory: false,
                version: "1".into(),
                public_metadata: Vec::new(),
            });
            checkpoints.push(TargetCheckpoint {
                target_id: key.clone(),
                position: (offset + i + 1) as u64,
                checkpoint: PREFIX.into(),
                ..Default::default()
            });
        }
        let files = h
            .ingest
            .jobs()
            .record_page(
                claim,
                &root.key,
                if page == 0 { &[] } else { &[1] },
                DiscoveryPage {
                    next_cursor: if last { &[] } else { &[1] },
                    candidate_checkpoint: if last { HEAD } else { &[] },
                    targets: &targets,
                    checkpoints: &checkpoints,
                    confirmed_skips: 0,
                    skip_counts: Default::default(),
                },
            )
            .await
            .unwrap();
        for file in files {
            if Some(file.source.id.as_str()) == recovered {
                publish_file(h, claim, &file).await;
            } else {
                h.management
                    .record_subscription_pull(
                        &proof,
                        PullUpdate::TargetFailed {
                            target_key: file.key,
                            code: connectrpc::ErrorCode::Unavailable.grpc_code() as i32,
                        },
                    )
                    .await
                    .unwrap();
            }
        }
    }
    h.management
        .complete_subscription_pull(&proof)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
}

async fn due(h: &Harness, sub: &SubscriptionKey) {
    let mut entry = h.management.get_subscription(sub.clone()).await.unwrap();
    let mut config: SubscriptionConfig =
        serde_json::from_slice::<SubscriptionDraft>(&entry.draft_json)
            .unwrap()
            .config;
    for enabled in [false, true] {
        config.enabled = enabled;
        entry = h
            .management
            .update_subscription(UpdateSubscriptionRequest {
                key: Some(sub.clone()).into(),
                command_id: id(),
                config_json: serde_json::to_vec(&config).unwrap(),
                expected_revision: entry.revision,
                ..Default::default()
            })
            .await
            .unwrap();
    }
}

async fn finished(
    h: &Harness,
    sub: &SubscriptionKey,
    command: &str,
) -> trove_management::api::SubscriptionRun {
    until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == command && r.finished_at_ms.is_some())
    })
    .await
}

async fn exercise(url: String) {
    let open =
        || Harness::database_with_budget(Some(url.clone()), None, JobBudget::new(1).unwrap());
    let h = open().await;
    let sub = subscribe_with_skip(&h, "long-retry-keys", vec![SKIP.into()]).await;
    let mut ids: Vec<_> = (0..128)
        .map(|i| format!("{i:03}-{}", "x".repeat(1020)))
        .collect();
    assert!(ids.iter().all(|id| id.len() == 1024));
    assert!(serde_json::to_vec(&ids).unwrap().len() > 128 * 1024);
    // Discovery admits 4096-byte IDs. This one expands to nearly 24 KiB in JSON.
    ids.push(format!("z{}", "\u{1}".repeat(4095)));
    let all: BTreeSet<_> = ids.iter().cloned().collect();
    let permanent = ids[0].clone();
    ids.push(SKIP.into());
    start(&h);
    let (claim, root) = claim_root(&h, &sub).await;
    settle(&h, &claim, &root, &ids, None).await;
    let run = finished(&h, &sub, &claim.lease_proof().key.command_id).await;
    assert_eq!(run.state, "failed");
    assert_eq!((run.failed, run.published), (130, 0));
    assert_eq!(run.previous_checkpoint, PREVIOUS);
    assert_eq!(run.committed_checkpoint, PREFIX);
    assert!(h.finish().await.is_none());

    let mut h = open().await;
    let state = h
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert!(state.active_command_id.is_none());
    assert_eq!(state.checkpoint, PREFIX);
    assert_eq!(state.skip_keys, [SKIP]);
    assert_eq!(state.retry_keys, all.iter().cloned().collect::<Vec<_>>());
    start(&h);
    let mut seen = BTreeSet::new();
    let mut recovered = None;
    let mut next_head = None;
    for round in 0..6 {
        due(&h, &sub).await;
        if round == 0 {
            let frozen = until(async || {
                h.management
                    .store
                    .pull_subscription_assignments("fixture-peer", "", 8)
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|run| run.subscription_id == sub.item_id)
            })
            .await;
            assert!(h.finish().await.is_none());
            h = open().await;
            start(&h);
            let restored = h
                .management
                .store
                .pull_subscription_assignment("fixture-peer", &frozen.request.key.command_id)
                .await
                .unwrap();
            assert_eq!(restored.start, frozen.start);
        }
        let (claim, root) = claim_root(&h, &sub).await;
        let command = claim.lease_proof().key.command_id;
        let assignment = h
            .management
            .store
            .pull_subscription_assignment("fixture-peer", &command)
            .await
            .unwrap();
        let bytes = &assignment.start.context_json;
        assert!(bytes.len() <= 64 * 1024);
        assert!(serde_json::to_vec(&assignment.start).unwrap().len() <= 128 * 1024);
        let selectors: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(selectors["skip_keys"], serde_json::json!([SKIP]));
        let issued: Vec<String> = serde_json::from_value(selectors["retry_keys"].clone()).unwrap();
        assert!(!issued.is_empty() && issued.len() < all.len());
        assert!(issued.iter().all(|key| all.contains(key)));
        if round == 0 {
            // An executor's account context can leave no room for the offered retry keys.
            // Only an unrelated discovery failure is returned to the scheduler.
            next_head = Some(issued[1].clone());
            settle(&h, &claim, &root, &[SKIP.into()], None).await;
            let run = finished(&h, &sub, &command).await;
            assert_eq!(
                (run.failed, run.committed_checkpoint.as_slice()),
                (1, PREFIX)
            );
            continue;
        }
        if let Some(expected) = next_head.take() {
            assert_eq!(issued.first(), Some(&expected));
        }
        assert!(issued.iter().any(|key| !seen.contains(key)));
        seen.extend(issued.iter().cloned());
        let mut observed = issued.clone();
        if !observed.contains(&permanent) {
            observed.push(permanent.clone());
        }
        let success = if round == 1 {
            let key = issued
                .iter()
                .find(|key| **key != permanent)
                .unwrap()
                .clone();
            recovered = Some(key);
            recovered.as_deref()
        } else {
            None
        };
        settle(&h, &claim, &root, &observed, success).await;
        let run = finished(&h, &sub, &command).await;
        assert_eq!(run.failed + run.published, observed.len() as u64);
        assert_eq!(run.published, u64::from(success.is_some()));
        assert_eq!(run.committed_checkpoint, PREFIX);
        if seen == all {
            break;
        }
    }
    assert_eq!(seen, all);
    let mut expected = all;
    assert!(expected.remove(&recovered.unwrap()));
    let state = h
        .management
        .get_subscription(sub)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert!(state.active_command_id.is_none());
    assert_eq!(state.retry_keys, expected.into_iter().collect::<Vec<_>>());
    assert_eq!(state.skip_keys, [SKIP]);
    assert!(h.finish().await.is_none());
}
