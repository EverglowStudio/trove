#![cfg(unix)]
//! Source-only direct contracts. Run only after central B/C wiring and build admission.
#[allow(dead_code)]
mod placement_support;
#[allow(dead_code)]
mod retention_support;
use placement_support::{WAIT, config};
use retention_support::{Fixture, LostReply, TOKEN, changed, wait_metadata};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use trove_host::{TroveHost, execution_placement::replication::*};
use trove_management::{
    Error,
    placement::{ReleaseState, retention::*},
};

#[test]
#[ignore = "SDK fixture child process, invoked only by the real Host"]
fn placement_fixture() {
    placement_support::serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_and_remote_use_same_item_full_bytes_and_durable_receipts_without_reprocessing() {
    let f = Fixture::new(false, true).await;
    let provider = (f.e.count("resolve"), f.e.count("read"));
    f.replicate(Arc::new(f.receiver()))
        .await
        .wait()
        .await
        .unwrap();
    f.verify_bytes().await;
    let snapshot =
        f.e.host
            .management()
            .store
            .placement(&f.request.artifact.key)
            .await
            .unwrap();
    assert_eq!(snapshot.release, ReleaseState::Pending);
    assert_eq!(snapshot.saves.len(), 2);
    for slot in &snapshot.saves {
        assert_eq!(slot.state, SaveState::Retained);
        assert!(slot.first_error.is_none());
        slot.receipt
            .as_ref()
            .unwrap()
            .validate(&RetentionRequest {
                target_node_id: slot.node_id.clone(),
                ..f.request.clone()
            })
            .unwrap();
    }
    let first = f.receiver().get_retention(&f.request.key()).await.unwrap();
    // Same intent is idempotent, but fresh Ensure verifies again after history.
    assert_eq!(
        f.target
            .management()
            .store
            .ensure_retention_intent(f.request.clone())
            .await
            .unwrap(),
        first
    );
    let second = f
        .receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(second.revision > first.revision);
    second.current_receipt().unwrap();
    assert!(matches!(
        f.target
            .management()
            .store
            .ensure_retention_intent(changed(f.request.clone()))
            .await,
        Err(Error::Conflict)
    ));
    assert!(
        f.target
            .management()
            .store
            .retains_hash(&f.request.artifact.output.file.hash)
            .await
            .unwrap()
    );
    f.replicate(Arc::new(f.receiver()))
        .await
        .wait()
        .await
        .unwrap();
    assert_eq!(provider, (f.e.count("resolve"), f.e.count("read")));
    assert_eq!(f.processing_calls.load(Ordering::SeqCst), 0);
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_reply_preserves_partial_success_and_history_then_reopen_ensure_reverifies() {
    let mut f = Fixture::new(false, true).await;
    let provider = f.e.count("read");
    let lost = LostReply {
        receiver: f.receiver(),
        once: Arc::new(AtomicBool::new(true)),
    };
    assert!(f.replicate(Arc::new(lost)).await.wait().await.is_err());
    let snapshot =
        f.e.host
            .management()
            .store
            .placement(&f.request.artifact.key)
            .await
            .unwrap();
    let remote = snapshot
        .saves
        .iter()
        .find(|v| v.node_id == f.request.target_node_id)
        .unwrap();
    assert_eq!(remote.state, SaveState::Failed);
    assert!(remote.receipt.is_some());
    assert_eq!(remote.first_error, Some(RetentionFailure::Unavailable));
    assert!(
        snapshot
            .saves
            .iter()
            .any(|v| v.node_id != f.request.target_node_id && v.state == SaveState::Retained)
    );
    assert!(
        f.e.host
            .files()
            .files()
            .ready_path(&f.request.artifact.output.file.hash)
            .await
            .is_ok()
    );
    let before = f.receiver().get_retention(&f.request.key()).await.unwrap();
    f.target.close().await.unwrap();
    f.target = TroveHost::open(config(&f.root.path().join("target")))
        .await
        .unwrap();
    wait_metadata(&f.target.files().owner(), &f.request).await;
    assert_eq!(
        f.receiver().get_retention(&f.request.key()).await.unwrap(),
        before
    );
    f.replicate(Arc::new(f.receiver()))
        .await
        .wait()
        .await
        .unwrap();
    let after = f.receiver().get_retention(&f.request.key()).await.unwrap();
    assert!(after.revision > before.revision);
    f.verify_bytes().await;
    let final_state =
        f.e.host
            .management()
            .store
            .placement(&f.request.artifact.key)
            .await
            .unwrap();
    assert!(
        final_state
            .saves
            .iter()
            .all(|v| v.state == SaveState::Retained)
    );
    assert_eq!(
        final_state
            .saves
            .iter()
            .find(|v| v.node_id == f.request.target_node_id)
            .unwrap()
            .first_error,
        remote.first_error
    );
    assert_eq!(f.e.count("read"), provider);
    assert_eq!(f.processing_calls.load(Ordering::SeqCst), 0);
    // Original first failure remains observable at close even after recovery.
    f.close(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_receipt_cannot_certify_corrupt_or_truncated_bytes_after_reopen() {
    for truncate in [false, true] {
        let mut f = Fixture::new(false, true).await;
        let retained = f
            .receiver()
            .start(f.request.clone())
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        let path = f
            .target
            .files()
            .files()
            .ready_path(&f.request.artifact.output.file.hash)
            .await
            .unwrap();
        f.target.close().await.unwrap();
        if truncate {
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(17)
                .unwrap();
        } else {
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[0] ^= 1;
            std::fs::write(&path, bytes).unwrap();
        }
        f.target = TroveHost::open(config(&f.root.path().join("target")))
            .await
            .unwrap();
        assert_eq!(
            f.receiver().get_retention(&f.request.key()).await.unwrap(),
            retained
        );
        assert!(
            f.receiver()
                .start(f.request.clone())
                .await
                .unwrap()
                .wait()
                .await
                .is_err()
        );
        let failed = f.receiver().get_retention(&f.request.key()).await.unwrap();
        assert_eq!(failed.phase, RetentionPhase::Failed);
        assert_eq!(failed.retained, retained.retained);
        assert!(failed.current_receipt().is_err());
        f.close(false, true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_object_is_retransferred_instead_of_accepting_historical_retained() {
    let f = Fixture::new(false, true).await;
    let before = f
        .receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let path = f
        .target
        .files()
        .files()
        .ready_path(&f.request.artifact.output.file.hash)
        .await
        .unwrap();
    std::fs::remove_file(path).unwrap(); // Fault only in this test's private CAS.
    assert_eq!(
        f.receiver().get_retention(&f.request.key()).await.unwrap(),
        before
    );
    let after = f
        .receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(after.revision > before.revision);
    f.verify_bytes().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_wrong_node_scope_reverse_pair_fence_and_changed_payload() {
    let f = Fixture::new(false, true).await;
    let mut wrong = f.request.clone();
    wrong.target_node_id = "wrong-node".into();
    wrong.save_node_ids.push(wrong.target_node_id.clone());
    wrong.save_node_ids.sort();
    assert!(f.receiver().start(wrong).await.is_err());
    let mut access = f.access();
    access.reverse_pairing_id = None;
    assert!(
        RetentionReceiver::new(f.target.management(), f.target.files().owner(), access).is_err()
    );
    let mut access = f.access();
    access.space.workspace_id = "other".into();
    assert!(
        RetentionReceiver::new(f.target.management(), f.target.files().owner(), access)
            .unwrap()
            .start(f.request.clone())
            .await
            .is_err()
    );
    let mut access = f.access();
    access.reverse_pairing_id = Some("missing".into());
    let missing =
        RetentionReceiver::new(f.target.management(), f.target.files().owner(), access).unwrap();
    assert!(
        missing
            .start(f.request.clone())
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    let failed = f.receiver().get_retention(&f.request.key()).await.unwrap();
    assert_eq!(failed.phase, RetentionPhase::Failed);
    assert!(failed.retained.is_none());
    let mut wrong = f.request.clone();
    wrong.artifact.output.required_applied[0].counter += 1;
    wrong.artifact.original = wrong.artifact.output.clone();
    // The prior failed run retains this key's digest at synchronous admission.
    assert!(matches!(
        f.receiver().start(wrong).await,
        Err(Error::Conflict)
    ));
    f.receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_same_hash_size_and_unapplied_metadata_never_commit_retained() {
    let f = Fixture::new(false, false).await;
    // The target has neither Item metadata nor content; a claim cannot create it.
    assert!(
        f.receiver()
            .start(f.request.clone())
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert!(
        f.receiver()
            .get_retention(&f.request.key())
            .await
            .unwrap()
            .retained
            .is_none()
    );
    f.lan.pair(&f.target.files().owner(), TOKEN).await;
    wait_metadata(&f.target.files().owner(), &f.request).await;
    f.receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let mut wrong = f.request.clone();
    wrong.artifact.output.file.size += 1;
    wrong.artifact.output.target.size = Some(wrong.artifact.output.file.size);
    wrong.artifact.output.target_key = wrong.artifact.output.target.key();
    wrong.artifact.output.publication.expected_root = Some(wrong.artifact.output.target.clone());
    wrong.artifact.original = wrong.artifact.output.clone();
    assert!(
        f.target
            .management()
            .store
            .ensure_retention_intent(wrong)
            .await
            .is_err()
    );
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cancel_joins_inflight_transfer_and_keeps_intent_for_retry() {
    let f = Fixture::new(true, true).await;
    let receiver = f.receiver();
    let run = receiver.start(f.request.clone()).await.unwrap();
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    let intent = receiver.get_retention(&f.request.key()).await.unwrap();
    assert_eq!(intent.phase, RetentionPhase::Receiving);
    assert!(intent.retained.is_none());
    run.cancel();
    gate.release.cancel();
    assert!(
        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .is_err()
    );
    let cancelled = receiver.get_retention(&f.request.key()).await.unwrap();
    assert_eq!(cancelled.phase, RetentionPhase::Cancelled);
    assert!(cancelled.retained.is_none());
    receiver
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.verify_bytes().await;
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_observers_do_not_cancel_but_management_close_joins_real_transfer() {
    let f = Fixture::new(true, true).await;
    let run = f.receiver().start(f.request.clone()).await.unwrap();
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    drop(run);
    assert_eq!(
        f.receiver()
            .get_retention(&f.request.key())
            .await
            .unwrap()
            .phase,
        RetentionPhase::Receiving
    );
    let target = f.target.clone();
    let closing = tokio::spawn(async move { target.close().await });
    tokio::time::timeout(WAIT, async {
        loop {
            match f.receiver().start(f.request.clone()).await {
                Err(Error::Closed) => break,
                Ok(observer) => drop(observer),
                Err(error) => panic!("unexpected admission result: {error}"),
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    gate.release.cancel();
    assert!(
        tokio::time::timeout(WAIT, closing)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(
        f.target
            .files()
            .files()
            .open_reader(&f.request.artifact.output.file.hash)
            .await
            .is_err()
    );
    // Repeated close retains the same failure; source bytes and Item survive.
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_cas_same_hash_wrong_size_still_fails_exact_manifest_verification() {
    let f = Fixture::new(false, true).await;
    // Cache real full bytes without any retention/Ready injection.
    let input = f.root.path().join("cached-input");
    std::fs::write(&input, retention_support::content()).unwrap();
    f.target.files().files().import_file(&input).await.unwrap();
    let mut wrong = f.request.clone();
    wrong.artifact.output.file.size += 1;
    wrong.artifact.output.target.size = Some(wrong.artifact.output.file.size);
    wrong.artifact.output.target_key = wrong.artifact.output.target.key();
    wrong.artifact.output.publication.expected_root = Some(wrong.artifact.output.target.clone());
    // Fault injection through the public metadata API: source/target agree on
    // the wrong size, while the actual cached manifest has the correct size.
    let update =
        f.e.host
            .files()
            .owner()
            .item_apply(weft_core::items::ApplyItems {
                space: wrong.artifact.output.space().clone(),
                command_id: placement_support::id(),
                expected_version: None,
                mutations: vec![weft_core::items::ItemMutation::SetFile {
                    item: weft_core::items::ItemRef::Id(wrong.artifact.output.item_id.clone()),
                    file: wrong.artifact.output.file.clone(),
                }],
            })
            .await
            .unwrap();
    wrong.artifact.output.required_applied = update.state.applied_version;
    wrong.artifact.original = wrong.artifact.output.clone();
    wrong.validate().unwrap();
    wait_metadata(&f.target.files().owner(), &wrong).await;
    let failure = f
        .receiver()
        .start(wrong.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    assert_eq!(failure.connect_error().code, weft_core::ErrorCode::DataLoss);
    let record = f.receiver().get_retention(&wrong.key()).await.unwrap();
    assert!(record.retained.is_none());
    assert_eq!(record.phase, RetentionPhase::Failed);
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_wrong_bearer_and_wrong_expected_source_node_are_rejected_even_with_cached_bytes() {
    let f = Fixture::new(false, true).await;
    f.receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.lan
        .pair(
            &f.target.files().owner(),
            "p25-synthetic-wrong-bearer-0123456789abcdef",
        )
        .await;
    let error = f
        .receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    assert_eq!(
        error.connect_error().code,
        weft_core::ErrorCode::Unauthenticated
    );
    let history = f.receiver().get_retention(&f.request.key()).await.unwrap();
    assert!(history.retained.is_some());
    assert_eq!(history.phase, RetentionPhase::Failed);
    f.close(false, true).await;

    let f = Fixture::new(false, true).await;
    let mut wrong = f.request.clone();
    wrong.artifact.key.execution_node_id = "different-source-node".into();
    wrong.artifact.output.publication.target_node = wrong.artifact.key.execution_node_id.clone();
    wrong.artifact.original = wrong.artifact.output.clone();
    let receiver = RetentionReceiver::new(
        f.target.management(),
        f.target.files().owner(),
        RetentionAccess {
            execution_node_id: wrong.artifact.key.execution_node_id.clone(),
            ..f.access()
        },
    )
    .unwrap();
    assert!(
        receiver
            .start(wrong.clone())
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert!(
        receiver
            .get_retention(&wrong.key())
            .await
            .unwrap()
            .retained
            .is_none()
    );
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_version_replacement_during_actual_transfer_prevents_retention_commit() {
    let f = Fixture::new(true, true).await;
    let run = f.receiver().start(f.request.clone()).await.unwrap();
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    let input = f.root.path().join("replacement");
    std::fs::write(&input, b"replacement version").unwrap();
    let manifest = f.e.host.files().files().import_file(&input).await.unwrap();
    let file = &f.request.artifact.output;
    f.e.host
        .files()
        .owner()
        .item_apply(weft_core::items::ApplyItems {
            space: file.space().clone(),
            command_id: placement_support::id(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::SetFile {
                item: weft_core::items::ItemRef::Id(file.item_id.clone()),
                file: weft_core::items::ItemFile {
                    hash: manifest.hash,
                    size: manifest.size,
                    media_type: file.file.media_type.clone(),
                },
            }],
        })
        .await
        .unwrap();
    gate.release.cancel();
    assert!(run.wait().await.is_err());
    assert!(
        f.receiver()
            .get_retention(&f.request.key())
            .await
            .unwrap()
            .retained
            .is_none()
    );
    assert!(
        f.e.host
            .files()
            .files()
            .ready_path(&file.file.hash)
            .await
            .is_ok()
    );
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unapplied_fence_is_rejected_before_any_file_transfer() {
    let f = Fixture::new(true, true).await;
    let mut request = f.request.clone();
    request.artifact.output.required_applied[0].counter += 1000;
    request.artifact.original = request.artifact.output.clone();
    assert!(
        f.receiver()
            .start(request.clone())
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert_eq!(
        f.lan.gate.as_ref().unwrap().chunks.load(Ordering::SeqCst),
        0
    );
    assert!(
        f.receiver()
            .get_retention(&request.key())
            .await
            .unwrap()
            .retained
            .is_none()
    );
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_detaches_only_and_cancel_after_commit_preserves_retained() {
    let f = Fixture::new(true, true).await;
    let receiver = f.receiver();
    let run = receiver.start(f.request.clone()).await.unwrap();
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    drop(run);
    gate.release.cancel();
    let retained = tokio::time::timeout(WAIT, async {
        loop {
            let record = receiver.get_retention(&f.request.key()).await.unwrap();
            if record.phase == RetentionPhase::Retained {
                break record;
            }
            assert!(matches!(
                record.phase,
                RetentionPhase::Receiving | RetentionPhase::Verifying
            ));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        receiver.cancel_and_wait(&f.request).await.unwrap(),
        retained
    );
    f.verify_bytes().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_version_or_artifact_cannot_rebind_a_retention_key() {
    let f = Fixture::new(false, true).await;
    let original = f
        .receiver()
        .start(f.request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let mut version = f.request.clone();
    version.artifact.output.target.version = "different-version".into();
    version.artifact.output.target_key = version.artifact.output.target.key();
    version.artifact.output.publication.expected_root =
        Some(version.artifact.output.target.clone());
    version.artifact.original = version.artifact.output.clone();
    let mut producer = f.request.clone();
    producer.artifact.output.publication.artifact = "different-provider-artifact".into();
    producer.artifact.original = producer.artifact.output.clone();
    for changed in [version, producer, changed(f.request.clone())] {
        changed.validate().unwrap();
        assert!(matches!(
            f.target
                .management()
                .store
                .ensure_retention_intent(changed)
                .await,
            Err(Error::Conflict)
        ));
    }
    assert_eq!(
        f.receiver().get_retention(&f.request.key()).await.unwrap(),
        original
    );
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_local_save_persists_and_verifies_without_any_listener() {
    let e = placement_support::Harness::open(&retention_support::content()).await;
    let intent = e
        .intent(
            "only-local",
            trove_management::placement::Processing::Original,
        )
        .await;
    let local = RetentionReceiver::new(
        e.host.management(),
        e.host.files().owner(),
        RetentionAccess {
            execution_node_id: e.host.files().owner().identity().into(),
            space: weft_core::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
            reverse_pairing_id: None,
        },
    )
    .unwrap();
    let control = e
        .host
        .execution_placement()
        .unwrap()
        .with_retention_targets(vec![Arc::new(local)])
        .unwrap();
    control.submit(intent.clone()).await.unwrap();
    control
        .run(&intent.key, placement_support::start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let snapshot = control.snapshot(&intent.key).await.unwrap();
    assert_eq!(snapshot.saves.len(), 1);
    assert_eq!(snapshot.saves[0].state, SaveState::Retained);
    assert_eq!(snapshot.release, ReleaseState::Pending);
    assert_eq!(e.count("read"), 1);
    e.host.close().await.unwrap();
}
