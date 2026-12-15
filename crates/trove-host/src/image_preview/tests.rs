//! Source contracts for the actual admission/observer primitive. These gates
//! represent completion barriers, not substitute media workers or Ready proofs.
mod file_use;

use super::{failure, operation};
use file_use::Cas;
use std::sync::{Arc, Mutex};
use trove_core::library::preview::{
    ImageRegion, PreviewFailureCode as Code, PreviewOperation, PreviewRequest, ThumbnailRequest,
    TileRequest,
};
use weft_core::items::ItemFile;

fn identity() -> PreviewOperation {
    PreviewOperation {
        producer_node_id: "preview-contract-node".into(),
        operation_id: uuid::Uuid::now_v7().to_string(),
        request: PreviewRequest::Thumbnail(ThumbnailRequest {
            workspace_id: "preview-contract".into(),
            source_item_id: uuid::Uuid::now_v7().to_string(),
            expected: ItemFile {
                hash: "a".repeat(64),
                size: 100,
                media_type: "image/tiff".into(),
            },
        }),
    }
}

fn thumbnail_mut(operation: &mut PreviewOperation) -> &mut ThumbnailRequest {
    match &mut operation.request {
        PreviewRequest::Thumbnail(value) => value,
        PreviewRequest::Tile(_) => panic!("thumbnail identity fixture"),
    }
}

fn tile_identity() -> PreviewOperation {
    let mut operation = identity();
    let PreviewRequest::Thumbnail(value) = operation.request else {
        panic!("thumbnail identity fixture")
    };
    operation.request = PreviewRequest::Tile(TileRequest {
        workspace_id: value.workspace_id,
        source_item_id: value.source_item_id,
        expected: value.expected,
        region: ImageRegion {
            x: 1250,
            y: 2250,
            width: 1500,
            height: 1500,
        },
        max_edge: 1000,
        view_epoch: 42,
    });
    operation
}

#[tokio::test]
async fn detached_observer_signals_but_slot_stays_busy_until_actual_completion() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let (signaled, saw_signal) = tokio::sync::oneshot::channel();
    let (reap, reaped) = tokio::sync::oneshot::channel();
    let run = operation::admit(&state, identity(), cas.acquire().await, |stop| async move {
        stop.cancelled().await;
        signaled.send(()).unwrap();
        reaped.await.unwrap();
        Err(failure::failure(Code::Cancelled))
    })
    .unwrap();
    let done = state
        .lock()
        .unwrap()
        .active
        .as_ref()
        .unwrap()
        .work
        .done
        .clone();
    drop(run);
    tokio::time::timeout(std::time::Duration::from_secs(5), saw_signal)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state.lock().unwrap().check_available().unwrap_err().primary,
        Code::Busy
    );
    assert!(done.completed().is_none());
    reap.send(()).unwrap();
    assert_eq!(done.await.unwrap_err().primary, Code::Cancelled);
    assert!(state.lock().unwrap().active.is_none());
    assert!(state.lock().unwrap().failure.is_none());
}

#[tokio::test]
async fn terminal_is_shared_until_last_observer_releases_then_unknown_is_not_ack() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let id = identity();
    let run = operation::admit(&state, id.clone(), cas.acquire().await, |stop| async move {
        stop.cancelled().await;
        Err(failure::failure(Code::Cancelled))
    })
    .unwrap();
    let control = operation::observe(&state, &id).unwrap();
    let first = control.cancel_and_wait().await.unwrap_err();
    assert_eq!(first, run.wait().await.unwrap_err());
    drop(control);
    assert!(state.lock().unwrap().active.is_some());
    assert_eq!(
        state.lock().unwrap().check_available().unwrap_err().primary,
        Code::Busy
    );
    drop(run);
    assert_eq!(
        operation::observe(&state, &id).err().unwrap().code,
        weft_core::ErrorCode::NotFound
    );
    assert!(state.lock().unwrap().check_available().is_ok());
}

#[tokio::test]
async fn cancel_identity_covers_node_operation_scope_source_and_complete_item_file() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let id = identity();
    let run = operation::admit(&state, id.clone(), cas.acquire().await, |stop| async move {
        stop.cancelled().await;
        Err(failure::failure(Code::Cancelled))
    })
    .unwrap();
    let mut candidates = vec![id.clone(); 7];
    candidates[0].producer_node_id = "another-node".into();
    candidates[1].operation_id = uuid::Uuid::now_v7().to_string();
    thumbnail_mut(&mut candidates[2]).workspace_id = "another-space".into();
    thumbnail_mut(&mut candidates[3]).source_item_id = uuid::Uuid::now_v7().to_string();
    thumbnail_mut(&mut candidates[4]).expected.hash = "b".repeat(64);
    thumbnail_mut(&mut candidates[5]).expected.size += 1;
    thumbnail_mut(&mut candidates[6]).expected.media_type = "image/png".into();
    for changed in candidates {
        assert_eq!(
            operation::observe(&state, &changed).err().unwrap().code,
            weft_core::ErrorCode::NotFound
        );
    }
    assert!(
        !state
            .lock()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .work
            .stop
            .is_cancelled()
    );
    assert_eq!(
        run.cancel_and_wait().await.unwrap_err().primary,
        Code::Cancelled
    );
}

#[tokio::test]
async fn tile_and_thumbnail_share_one_slot_and_tile_cancel_matches_all_fields() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let id = tile_identity();
    let (reap, reaped) = tokio::sync::oneshot::channel();
    let run = operation::admit(&state, id.clone(), cas.acquire().await, |stop| async move {
        stop.cancelled().await;
        reaped.await.unwrap();
        Err(failure::failure(Code::Cancelled))
    })
    .unwrap();
    for request in [identity(), tile_identity()] {
        let executed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let called = executed.clone();
        let rejected = operation::admit(&state, request, cas.acquire().await, |_| async move {
            called.store(true, std::sync::atomic::Ordering::SeqCst);
            Err(failure::failure(Code::Worker))
        });
        assert_eq!(rejected.err().unwrap().primary, Code::Busy);
        assert!(!executed.load(std::sync::atomic::Ordering::SeqCst));
    }
    for field in 0..7 {
        let mut changed = id.clone();
        let PreviewRequest::Tile(value) = &mut changed.request else {
            panic!("tile identity fixture")
        };
        match field {
            0 => value.region.x += 1,
            1 => value.region.y += 1,
            2 => value.region.width -= 1,
            3 => value.region.height -= 1,
            4 => value.max_edge += 1,
            5 => value.view_epoch += 1,
            _ => value.expected.media_type = "image/png".into(),
        }
        assert_eq!(
            operation::observe(&state, &changed).err().unwrap().code,
            weft_core::ErrorCode::NotFound
        );
    }
    let mut wrong_kind = id.clone();
    wrong_kind.request = identity().request;
    assert_eq!(
        operation::observe(&state, &wrong_kind).err().unwrap().code,
        weft_core::ErrorCode::NotFound
    );
    assert!(
        !state
            .lock()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .work
            .stop
            .is_cancelled()
    );
    run.request_cancel();
    assert!(
        state
            .lock()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .work
            .done
            .completed()
            .is_none()
    );
    assert_eq!(
        state.lock().unwrap().check_available().unwrap_err().primary,
        Code::Busy
    );
    reap.send(()).unwrap();
    assert_eq!(run.wait().await.unwrap_err().primary, Code::Cancelled);
    drop(run);
    assert!(state.lock().unwrap().check_available().is_ok());
    assert!(state.lock().unwrap().failure.is_none());
}

#[tokio::test]
async fn closed_admission_rejects_before_work_and_retains_primary_plus_cleanup() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let expected = trove_core::library::preview::PreviewFailure {
        primary: Code::Cancelled,
        cleanup: vec![Code::Io, Code::Host],
    };
    let result = expected.clone();
    let run = operation::admit(&state, identity(), cas.acquire().await, |stop| async move {
        stop.cancelled().await;
        Err(result)
    })
    .unwrap();
    {
        let mut state = state.lock().unwrap();
        state.closing = true;
        state.active.as_ref().unwrap().work.stop.cancel();
    }
    let executed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let invoked = executed.clone();
    let rejected = operation::admit(&state, identity(), cas.acquire().await, |_| async move {
        invoked.store(true, std::sync::atomic::Ordering::SeqCst);
        Err(failure::failure(Code::Worker))
    });
    assert_eq!(rejected.err().unwrap().primary, Code::Closed);
    assert!(!executed.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(run.wait().await.unwrap_err(), expected);
    drop(run);
    assert_eq!(state.lock().unwrap().failure.as_ref(), Some(&expected));
}

#[tokio::test]
async fn later_cleanup_cannot_be_hidden_by_an_earlier_business_failure() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let first = operation::admit(&state, identity(), cas.acquire().await, |_| async {
        Err(failure::failure(Code::VersionChanged))
    })
    .unwrap();
    assert_eq!(
        first.wait().await.unwrap_err().primary,
        Code::VersionChanged
    );
    drop(first);
    let second = operation::admit(&state, identity(), cas.acquire().await, |_| async {
        Err(trove_core::library::preview::PreviewFailure {
            primary: Code::Cancelled,
            cleanup: vec![Code::Io, Code::Host],
        })
    })
    .unwrap();
    assert_eq!(
        second.wait().await.unwrap_err().cleanup,
        vec![Code::Io, Code::Host]
    );
    drop(second);
    let state = state.lock().unwrap();
    let retained = state.failure.as_ref().unwrap();
    assert_eq!(retained.primary, Code::VersionChanged);
    assert_eq!(
        retained.cleanup,
        vec![Code::Cancelled, Code::Io, Code::Host]
    );
    assert_eq!(state.check_available().unwrap_err().primary, Code::Closed);
}

#[tokio::test]
async fn close_joins_cleanup_once_before_or_after_terminal_publication() {
    let cas = Cas::open().await;
    for completed_before_close in [false, true] {
        let state = Arc::new(Mutex::new(operation::State::default()));
        let first = operation::admit(&state, identity(), cas.acquire().await, |_| async {
            Err(failure::failure(Code::VersionChanged))
        })
        .unwrap();
        assert_eq!(
            first.wait().await.unwrap_err().primary,
            Code::VersionChanged
        );
        drop(first);

        let (cancelled, saw_cancel) = tokio::sync::oneshot::channel();
        let (reap, reaped) = tokio::sync::oneshot::channel();
        let current =
            operation::admit(&state, identity(), cas.acquire().await, |stop| async move {
                stop.cancelled().await;
                cancelled.send(()).unwrap();
                reaped.await.unwrap();
                Err(trove_core::library::preview::PreviewFailure {
                    primary: Code::Cancelled,
                    cleanup: vec![Code::Io, Code::Host, Code::Host],
                })
            })
            .unwrap();
        current.request_cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), saw_cancel)
            .await
            .unwrap()
            .unwrap();
        let mut reap = Some(reap);
        if completed_before_close {
            reap.take().unwrap().send(()).unwrap();
            assert_eq!(current.wait().await.unwrap_err().primary, Code::Cancelled);
        }

        let active = {
            let mut state = state.lock().unwrap();
            state.closing = true;
            state.active.as_ref().unwrap().work.clone()
        };
        let closing = state.clone();
        let close =
            tokio::spawn(async move { operation::finish_close(&closing, Some(active)).await });
        // The slot may release its final observer while close still owns the join.
        drop(current);
        if let Some(reap) = reap {
            assert!(!close.is_finished());
            reap.send(()).unwrap();
        }
        let expected = trove_core::library::preview::PreviewFailure {
            primary: Code::VersionChanged,
            cleanup: vec![Code::Cancelled, Code::Io, Code::Host, Code::Host],
        };
        assert_eq!(close.await.unwrap().unwrap_err(), expected);
        assert!(state.lock().unwrap().active.is_none());
        assert_eq!(
            operation::finish_close(&state, None).await.unwrap_err(),
            expected
        );
        assert_eq!(
            state.lock().unwrap().check_available().unwrap_err().primary,
            Code::Closed
        );
    }
}

#[test]
fn independent_failures_with_equal_categories_keep_each_cause() {
    let primary = failure::failure(Code::Io);
    let cleanup = failure::failure(Code::Io);
    assert_eq!(
        failure::combine::<()>(Err(primary), Err(cleanup)).unwrap_err(),
        trove_core::library::preview::PreviewFailure {
            primary: Code::Io,
            cleanup: vec![Code::Io],
        }
    );
}

#[test]
fn nested_cleanup_keeps_every_leaf_and_rejects_wire_overflow_without_truncation() {
    use weft_media_derive::Error;
    let mapped = failure::derivation(Error::Cleanup {
        primary: Arc::new(Error::Cleanup {
            primary: Arc::new(Error::Changed),
            cleanup: Arc::new(Error::Worker),
        }),
        cleanup: Arc::new(Error::Cleanup {
            primary: Arc::new(Error::Capacity),
            cleanup: Arc::new(Error::Ingest(Arc::new(weft_ingest::Error::Cleanup {
                cause: Arc::new(weft_ingest::Error::Closed),
                cleanup: Arc::new(weft_ingest::Error::Provider(
                    weft_plugin_host::Error::CallCleanup {
                        cause: Arc::new(weft_plugin_host::Error::Cancelled),
                        cleanup: Arc::new(weft_plugin_host::Error::Closed),
                    },
                )),
            }))),
        }),
    });
    assert_eq!(mapped.primary, Code::VersionChanged);
    assert_eq!(
        mapped.cleanup,
        vec![
            Code::Worker,
            Code::Busy,
            Code::Ingest,
            Code::Host,
            Code::Host
        ]
    );
    let mut error = Error::Cancelled;
    for _ in 0..32 {
        error = Error::Cleanup {
            primary: Arc::new(error),
            cleanup: Arc::new(Error::Worker),
        };
    }
    let mapped = failure::derivation(error);
    assert_eq!(mapped.cleanup.len(), 32);
    assert!(mapped.validate().is_err());
}

mod receipt_contracts {
    use super::*;
    use trove_core::library::preview::{PreviewReady, RECIPE_VERSION, THUMBNAIL_MAX_EDGE};
    use weft_core::items::ItemSpaceKey;
    use weft_ingest::{JobSnapshot, JobState};
    use weft_media_derive::{
        CasSource, DerivationRequest, ImageFacts, ImagePixelSize, ImageSourceInfo, Operation,
        ReadyDerivation, Region, ToolFingerprint, ToolIdentity,
    };

    // Receipt projection input only, never a substitute weft-ingest/Ready/CAS proof.
    // The fresh root feedback integration contract supplies that real proof.
    fn ready_for(operation: &PreviewOperation) -> ReadyDerivation {
        let request = &operation.request;
        let fingerprint = ToolFingerprint {
            version: "receipt-contract".into(),
            executable_blake3: "c".repeat(64),
            version_output_blake3: "d".repeat(64),
        };
        let recipe = DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source: CasSource {
                hash: request.expected().hash.clone(),
                size: request.expected().size,
                version: request.expected().hash.clone(),
            },
            operation: match request {
                PreviewRequest::Thumbnail(_) => Operation::Thumbnail {
                    max_edge: THUMBNAIL_MAX_EDGE,
                },
                PreviewRequest::Tile(tile) => Operation::Tile {
                    region: Region {
                        x: tile.region.x,
                        y: tile.region.y,
                        width: tile.region.width,
                        height: tile.region.height,
                    },
                    max_edge: tile.max_edge,
                },
            },
            tools: ToolIdentity::Vips {
                vips: fingerprint.clone(),
                vipsheader: fingerprint,
            },
        };
        let submitted = recipe
            .submit(
                operation.producer_node_id.clone(),
                ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: request.workspace_id().to_owned(),
                },
                None,
            )
            .unwrap();
        let (width, height) = match request {
            PreviewRequest::Thumbnail(_) => (500, 500),
            PreviewRequest::Tile(_) => (6000, 4000),
        };
        let facts = ImageFacts {
            original: ImageSourceInfo {
                source: recipe.source.clone(),
                stored_width: width,
                stored_height: height,
                exif_orientation: 1,
                oriented_width: width,
                oriented_height: height,
            },
            output: ImagePixelSize {
                width: 500,
                height: 500,
            },
        };
        ReadyDerivation {
            job: JobSnapshot {
                candidate_checkpoint: None,
                confirmed_skips: 0,
                skip_counts: Default::default(),
                paused_by_user: false,
                request_digest: submitted.digest().unwrap(),
                request: submitted,
                state: JobState::Completed,
                attempt: 1,
                worker_id: None,
                lease_until_ms: None,
                revision: 1,
                root_target: Some("e".repeat(64)),
                targets: 1,
                placements: 1,
                published_files: 1,
                published_bytes: request.expected().size,
                failure: None,
            },
            request: recipe,
            item_id: request.source_item_id().to_owned(),
            file: request.expected().clone(),
            report: None,
            image_facts: Some(facts),
            reused: false,
        }
    }

    #[test]
    fn same_item_thumbnail_receipt_preserves_complete_file_and_publication() {
        for reused in [false, true] {
            for mime in ["application/octet-stream", "image/png"] {
                let mut id = identity();
                thumbnail_mut(&mut id).expected.media_type = mime.into();
                let mut ready = ready_for(&id);
                ready.reused = reused;
                let PreviewReady::Thumbnail(receipt) =
                    operation::receipt(&ready, &id.request).unwrap()
                else {
                    panic!("thumbnail receipt")
                };
                assert_eq!(receipt.output_item_id, id.request.source_item_id());
                assert_eq!(&receipt.published_file, id.request.expected());
                assert_eq!(receipt.recipe_key, ready.request.key().unwrap());
                assert_eq!(receipt.producer_artifact, ready.job.request.artifact);
                assert_eq!(
                    receipt.publication_command_id,
                    ready.job.request.key.command_id
                );
                assert_eq!(receipt.reused, reused);
                assert_eq!(receipt.original_metadata.oriented_width, 500);
                assert_eq!(receipt.output_pixels.width, 500);
                assert!(receipt.validate().is_ok());
            }
        }
    }

    #[test]
    fn same_item_thumbnail_receipt_rejects_each_file_mismatch_and_missing_facts() {
        for reused in [false, true] {
            let mut id = identity();
            thumbnail_mut(&mut id).expected.media_type = "application/octet-stream".into();
            let mut ready = ready_for(&id);
            ready.reused = reused;
            for field in 0..3 {
                let mut changed = ready.clone();
                match field {
                    0 => changed.file.hash = "b".repeat(64),
                    1 => changed.file.size += 1,
                    _ => changed.file.media_type = "image/png".into(),
                }
                assert_eq!(
                    operation::receipt(&changed, &id.request).unwrap_err(),
                    failure::failure(Code::NotReady)
                );
            }
            let mut changed = ready.clone();
            changed.image_facts = None;
            assert_eq!(
                operation::receipt(&changed, &id.request).unwrap_err(),
                failure::failure(Code::NotReady)
            );
            let mut changed = ready;
            changed.image_facts.as_mut().unwrap().original.source.hash = "b".repeat(64);
            assert_eq!(
                operation::receipt(&changed, &id.request).unwrap_err(),
                failure::failure(Code::NotReady)
            );
        }
    }

    #[test]
    fn tile_receipt_requires_distinct_item_even_with_complete_file_match() {
        for reused in [false, true] {
            let mut id = tile_identity();
            let PreviewRequest::Tile(tile) = &mut id.request else {
                panic!("tile request fixture")
            };
            tile.expected.media_type = "application/octet-stream".into();
            let mut ready = ready_for(&id);
            ready.reused = reused;
            assert_eq!(
                operation::receipt(&ready, &id.request).unwrap_err(),
                failure::failure(Code::NotReady)
            );
            ready.item_id = uuid::Uuid::now_v7().to_string();
            let PreviewReady::Tile(receipt) = operation::receipt(&ready, &id.request).unwrap()
            else {
                panic!("tile receipt")
            };
            assert_eq!(receipt.output_item_id, ready.item_id);
            assert_eq!(&receipt.published_file, id.request.expected());
            assert!(receipt.validate().is_ok());
        }
    }
}
