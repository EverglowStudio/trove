use super::*;
use trove_management::api::PutSubscriptionBackfillRequest;
use weft_ingest::jobs::MAX_PAGE;
use weft_plugin_sdk::TargetCheckpoint;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Listing {
    Certified,
    MissingBoundary,
    Unfinished,
    Nested,
    Backfill,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancellation_checks_every_target_page_before_committing_a_prefix() {
    for listing in [
        Listing::Certified,
        Listing::MissingBoundary,
        Listing::Unfinished,
        Listing::Nested,
        Listing::Backfill,
    ] {
        let h = Harness::open().await;
        let sub = subscribe(&h, "look-through-all-pages").await;
        if listing == Listing::Backfill {
            h.management
                .put_subscription_backfill(PutSubscriptionBackfillRequest {
                    key: Some(sub.clone()).into(),
                    window_id: id(),
                    after: b"lo".to_vec(),
                    through: b"hi".to_vec(),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        start(&h);
        let (claim, root) = claim_root(&h, &sub).await;
        let proof = claim.lease_proof();
        let jobs = h.ingest.jobs();
        let mut files: Vec<_> = (0..=MAX_PAGE)
            .map(|n| SourceTarget {
                id: format!("source-{n}"),
                name: format!("file-{n}"),
                version: "1".into(),
                directory: false,
                size: Some(3),
                public_metadata: vec![],
            })
            .collect();
        // Force the earliest unresolved provider position onto the second SQL page.
        files.sort_by_cached_key(SourceTarget::key);
        let last = files.len() - 1;
        if listing == Listing::Nested {
            files[1].directory = true;
            files[1].size = None;
        }
        for (page, chunk) in files.chunks(MAX_PAGE as usize).enumerate() {
            let mut checkpoints = Vec::new();
            for (index, file) in chunk.iter().enumerate() {
                let index = page * MAX_PAGE as usize + index;
                if !file.directory && !(index == last && listing == Listing::MissingBoundary) {
                    let position = if index == last { 1 } else { index as u64 + 2 };
                    checkpoints.push(TargetCheckpoint {
                        target_id: file.id.clone(),
                        position,
                        checkpoint: position.to_le_bytes().into(),
                        ..Default::default()
                    });
                }
            }
            let final_page = page == 1 && listing != Listing::Unfinished;
            h.management
                .record_subscription_pull(
                    &proof,
                    PullUpdate::Page {
                        directory: root.key.clone(),
                        cursor: if page == 0 { vec![] } else { vec![1] },
                        next_cursor: if final_page {
                            vec![]
                        } else {
                            vec![page as u8 + 1]
                        },
                        candidate_checkpoint: if final_page { b"end".to_vec() } else { vec![] },
                        targets: chunk.to_vec(),
                        checkpoints,
                        confirmed_skips: 1,
                        skip_counts: Default::default(),
                    },
                )
                .await
                .unwrap();
        }
        // The first File was delivered. Two particular targets failed. All others are unattempted.
        let child = jobs.target(&proof.key, &files[0].key()).await.unwrap();
        publish_file(&h, &claim, &child).await;
        let failed = [files[2].id.clone(), files[last].id.clone()];
        for index in [2, last] {
            let report = PullUpdate::TargetFailed {
                target_key: files[index].key(),
                code: connectrpc::ErrorCode::Unavailable.grpc_code() as i32,
            };
            h.management
                .record_subscription_pull(&proof, report)
                .await
                .unwrap();
        }
        assert!(
            h.management
                .complete_subscription_pull(&proof)
                .await
                .is_err()
        );
        assert!(
            h.management
                .record_subscription_pull(
                    &proof,
                    PullUpdate::TargetFailed {
                        target_key: files[3].key(),
                        code: connectrpc::ErrorCode::Unauthenticated.grpc_code() as i32,
                    }
                )
                .await
                .is_err()
        );
        jobs.cancel(&proof.key).await.unwrap();
        h.management.wake_subscription_scheduler();
        until(async || (run_state(&h, &sub).await.0 == "cancelled").then_some(())).await;
        let history = h
            .management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let run = &history.runs[0];
        assert_eq!((run.failed, run.published), (2, 1));
        let runtime = h
            .management
            .get_subscription(sub)
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        let head: &[u8] = if listing == Listing::Certified {
            &1u64.to_le_bytes()
        } else {
            PREVIOUS
        };
        assert_eq!(runtime.checkpoint, head);
        assert_eq!(run.committed_checkpoint, head);
        let mut expected = failed;
        expected.sort();
        assert_eq!(runtime.retry_keys, expected);
        if listing == Listing::Backfill {
            assert!(!runtime.backfills[0].completed);
        }
        assert!(jobs.target(&proof.key, &child.key).await.unwrap().projected);
        assert!(h.finish().await.is_none());
    }
}
