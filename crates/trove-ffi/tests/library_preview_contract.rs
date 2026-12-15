#![cfg(all(unix, not(target_os = "ios")))]
//! Source-only contracts for the central queue. Only the ignored real-tool cases
//! claim an media derivation result; fault peers below never emit a Ready publication.

#[path = "library_preview_support/mod.rs"]
mod support;

use futures::{StreamExt, poll};
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::*;
use trove_core::library::preview::{self, PreviewFailure, PreviewFailureCode as Code};
use trove_ffi::{
    ImageFormat, LibraryError, MediaPhase, Representation, SourceIdentity, TroveImageSession,
    TroveLibrary, WorkPriority,
};

fn spawn_preview(
    product: &Arc<TroveLibrary>,
    original: Arc<trove_ffi::TroveLibraryMedia>,
) -> tokio::task::JoinHandle<Result<Arc<trove_ffi::TroveLibraryMedia>, LibraryError>> {
    let product = product.clone();
    tokio::spawn(async move { product.preview_image(original).await })
}

async fn controlled(
    h: &Harness,
    control: Arc<Control>,
) -> (Server, Arc<RangeIo>, Arc<TroveLibrary>) {
    let router = preview::register(h.router(), Arc::new(ControlService(control)));
    let server = Server::start(&h.host, router).await;
    let io = Arc::new(RangeIo::default());
    let product = h.web(&server, io.clone()).await;
    (server, io, product)
}

#[tokio::test]
async fn preview_rejects_foreign_retired_closed_original_and_unenabled_local_host() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let product = h.local().await;
    // Each native Library exclusively owns its Host's media-cache root.
    let other_h = Harness::open().await;
    let other = other_h.local().await;
    let original = selected(&product, &item, &file).await;
    assert_eq!(
        other.preview_image(original.clone()).await.err(),
        Some(LibraryError::InvalidInput)
    );
    assert_eq!(
        product.preview_image(original.clone()).await.err(),
        Some(LibraryError::Unsupported)
    );
    product.refresh().await.unwrap();
    assert_eq!(
        product.preview_image(original).await.err(),
        Some(LibraryError::Cancelled)
    );
    let closed = selected(&product, &item, &file).await;
    closed.close().await.unwrap();
    assert_eq!(
        product.preview_image(closed).await.err(),
        Some(LibraryError::Closed)
    );
    let report = product.close().await;
    assert_eq!(report.first_error, Some(LibraryError::Unsupported));
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    assert_eq!(other.close().await.first_error, None);
    other_h.close().await;
    h.close().await;
}

async fn cancel_barrier(before_accepted: bool, detach: bool) {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control::default());
    if !before_accepted {
        control.accept.cancel();
    }
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let preview = spawn_preview(&product, original.clone());
    reached(&control.started).await;
    if !before_accepted {
        reached(&control.accepted).await;
    }
    if detach {
        preview.abort();
    }
    let close_product = product.clone();
    let mut close = tokio::spawn(async move { close_product.close().await });
    if before_accepted {
        assert_eq!(control.cancel_calls.load(Ordering::Acquire), 0);
        assert!(poll!(&mut close).is_pending());
        assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
        control.accept.cancel();
    }
    reached(&control.cancelled).await;
    assert!(
        poll!(&mut close).is_pending(),
        "owned close must wait for the actual control terminal"
    );
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    assert!(!control.settled.is_cancelled());
    control.drain.cancel();
    let report = tokio::time::timeout(WAIT, close).await.unwrap().unwrap();
    if detach {
        assert!(matches!(preview.await, Err(error) if error.is_cancelled()));
    } else {
        assert_eq!(preview.await.unwrap().err(), Some(LibraryError::Cancelled));
    }
    assert_eq!(control.cancel_calls.load(Ordering::Acquire), 1);
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    assert_eq!(product.close().await, report);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn observer_drop_before_accepted_retains_start_then_cancels_and_joins_both_controls() {
    cancel_barrier(true, true).await;
}

#[tokio::test]
async fn library_close_after_accepted_joins_cancellation_before_unique_range_io_close() {
    cancel_barrier(false, false).await;
}

#[tokio::test]
async fn observer_drop_after_accepted_still_joins_owned_cancellation() {
    cancel_barrier(false, true).await;
}

async fn cancel_not_found_barrier(normal_eof: bool) {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control {
        hold_eof: true,
        fail_eof: !normal_eof,
        cancel_not_found: true,
        ..Control::default()
    });
    control.accept.cancel();
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let preview = spawn_preview(&product, original.clone());
    reached(&control.accepted).await;
    let close_product = product.clone();
    let mut close = tokio::spawn(async move { close_product.close().await });
    reached(&control.cancelled).await;
    control.drain.cancel();
    // The peer has emitted both events, but still withholds normal EOF. Even a
    // matching Finished payload cannot make concurrent NotFound prove cleanup.
    reached(&control.eof_waiting).await;
    assert!(poll!(&mut close).is_pending());
    assert!(!preview.is_finished());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    control.eof.cancel();
    let result = tokio::time::timeout(WAIT, preview).await.unwrap().unwrap();
    let report = tokio::time::timeout(WAIT, close).await.unwrap().unwrap();
    if normal_eof {
        assert_eq!(result.err(), Some(LibraryError::Cancelled));
        assert_eq!(report.first_error, None);
        assert!(report.cleanup_errors.is_empty());
    } else {
        let error = result.err().expect("failed EOF cannot deliver a preview");
        assert_eq!(report.first_error, Some(error));
        assert_eq!(
            report.cleanup_errors,
            [LibraryError::NotFound, LibraryError::Unavailable]
        );
    }
    assert_eq!(control.cancel_calls.load(Ordering::Acquire), 1);
    assert_eq!(original.info().representation, Representation::Original);
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(product.close().await, report);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn cancel_not_found_requires_matching_finished_and_normal_eof() {
    cancel_not_found_barrier(true).await;
}

#[tokio::test]
async fn cancel_not_found_without_normal_eof_keeps_cleanup_unconfirmed() {
    cancel_not_found_barrier(false).await;
}

#[tokio::test]
async fn original_close_cancels_preview_without_expanding_five_media_slots() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control::default());
    control.accept.cancel();
    let (server, io, product) = controlled(&h, control.clone()).await;
    assert_eq!(trove_ffi::LIBRARY_MAX_MEDIA, 5);
    let mut media = Vec::new();
    for _ in 0..trove_ffi::LIBRARY_MAX_MEDIA {
        media.push(selected(&product, &item, &file).await);
    }
    assert_eq!(
        product
            .open_item(item.clone(), file.hash.clone(), file.size)
            .await
            .err(),
        Some(LibraryError::Busy)
    );
    let preview = spawn_preview(&product, media[0].clone());
    reached(&control.accepted).await;
    media[0].begin_close();
    reached(&control.cancelled).await;
    assert!(!preview.is_finished());
    control.drain.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, preview)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(LibraryError::Cancelled)
    );
    for sibling in &media[1..] {
        assert_eq!(bytes(sibling).await, b"M13 fixed original CAS bytes");
        assert_eq!(sibling.info().representation, Representation::Original);
    }
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    let report = product.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.media_drained && report.client_local_drained);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn revision_invalidation_cancels_active_preview_and_preserves_the_sixteen_command_budget() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control::default());
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let preview = spawn_preview(&product, original);
    reached(&control.started).await;
    assert_eq!(trove_ffi::LIBRARY_COMMAND_CAPACITY, 16);
    let mut refreshes = Vec::new();
    for _ in 0..trove_ffi::LIBRARY_COMMAND_CAPACITY {
        let mut refresh = Box::pin(product.refresh());
        assert!(poll!(refresh.as_mut()).is_pending());
        refreshes.push(refresh);
    }
    assert_eq!(product.refresh().await, Err(LibraryError::Busy));
    assert_eq!(product.next_page().await, Err(LibraryError::NotReady));
    assert_eq!(
        product.show_directory(Some(String::new())).await,
        Err(LibraryError::InvalidInput)
    );
    control.accept.cancel();
    reached(&control.cancelled).await;
    assert!(!preview.is_finished());
    control.drain.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, preview)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(LibraryError::Cancelled)
    );
    for (index, refresh) in refreshes.into_iter().enumerate() {
        // Earlier queued pages were superseded by later admitted pages.
        let expected = if index + 1 == trove_ffi::LIBRARY_COMMAND_CAPACITY {
            Ok(())
        } else {
            Err(LibraryError::Cancelled)
        };
        assert_eq!(refresh.await, expected);
    }
    let report = product.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.media_drained && report.client_local_drained);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn typed_failure_keeps_primary_and_every_cleanup_leaf_without_a_ready_object() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control::default());
    *control.failure.lock().unwrap() = Some(PreviewFailure {
        primary: Code::VersionChanged,
        cleanup: vec![Code::Storage, Code::Worker, Code::Tool],
    });
    control.accept.cancel();
    control.drain.cancel();
    let (server, io, product) = controlled(&h, control).await;
    let original = selected(&product, &item, &file).await;
    assert_eq!(
        product.preview_image(original.clone()).await.err(),
        Some(LibraryError::VersionChanged)
    );
    assert_eq!(original.info().representation, Representation::Original);
    assert_eq!(original.info().file.hash, file.hash);
    let report = product.close().await;
    assert_eq!(report.first_error, Some(LibraryError::VersionChanged));
    assert_eq!(
        report.cleanup_errors,
        [
            LibraryError::Storage,
            LibraryError::Worker,
            LibraryError::Derivation
        ]
    );
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn lost_accepted_transport_retains_unconfirmed_cleanup_and_never_delivers_a_preview() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control::default());
    control.accept.cancel();
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let preview = spawn_preview(&product, original.clone());
    reached(&control.accepted).await;
    let close_product = product.clone();
    let close = tokio::spawn(async move { close_product.close().await });
    // A received cancel proves that this client learned the actual Accepted ID.
    reached(&control.cancelled).await;
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    server.disconnect();
    assert!(
        tokio::time::timeout(WAIT, preview)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let report = tokio::time::timeout(WAIT, close).await.unwrap().unwrap();
    assert!(report.first_error.is_some());
    assert!(report.cleanup_errors.contains(&LibraryError::Unavailable));
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(original.info().representation, Representation::Original);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
#[ignore = "central queue: actual Library derivation image, libvips and fixed media derivation executable required"]
async fn local_actual_thumbnail_waits_for_original_lease_and_reuses_real_ready() {
    let h = Harness::open().await;
    h.host.enable_image_preview(tools()).await.unwrap();
    let input = env_path("WEFT_M13_IMAGE");
    let input_hash = Sha256::digest(std::fs::read(&input).unwrap());
    let (item, file) = h.import_path(&input, "image/tiff").await;
    let product = h.local().await;
    let original = selected(&product, &item, &file).await;
    let session = original.media();
    let task = session
        .read_at(session.snapshot().generation, 0, 16, WorkPriority::Visible)
        .unwrap();
    let lease = task.wait().await.unwrap();
    let mut pending = spawn_preview(&product, original.clone());
    tokio::time::timeout(Duration::from_secs(240), async {
        let mut states = session.states();
        while let Some(state) = states.next().await {
            if state.unwrap().phase == MediaPhase::Closing {
                return;
            }
        }
        panic!("original never reached its owned close barrier");
    })
    .await
    .unwrap();
    assert!(
        poll!(&mut pending).is_pending(),
        "resident bytes cannot be refunded before actual release"
    );
    drop(lease);
    let preview = tokio::time::timeout(WAIT, pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    let ready = preview
        .derivation()
        .expect("Local retains the real media derivation ReadyDerivation");
    assert_eq!(ready.job.state, weft_ingest::JobState::Completed);
    assert_eq!(ready.request.source.hash, file.hash);
    assert_eq!(ready.request.source.version, file.hash);
    assert_eq!(ready.request.source.size, file.size);
    assert_eq!(
        ready.request.operation,
        weft_media_derive::Operation::Thumbnail { max_edge: 1024 }
    );
    let output = std::fs::read(
        h.host
            .files()
            .files()
            .ready_path(&ready.file.hash)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        Sha256::digest(bytes(&preview).await),
        Sha256::digest(&output)
    );
    assert_preview(&preview, &item, &file.hash).await;
    assert_eq!(
        h.library
            .get(item.clone())
            .await
            .unwrap()
            .summary
            .file
            .unwrap(),
        file
    );
    assert_eq!(Sha256::digest(std::fs::read(&input).unwrap()), input_hash);
    assert_eq!(
        product.preview_image(preview.clone()).await.err(),
        Some(LibraryError::InvalidInput)
    );
    preview.close().await.unwrap();
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        loop {
            let view = states.next().await.unwrap().unwrap();
            if !view.loading
                && view
                    .entries
                    .iter()
                    .any(|entry| entry.item_id == ready.item_id)
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    let again = selected(&product, &item, &file).await;
    let reused = tokio::time::timeout(Duration::from_secs(240), product.preview_image(again))
        .await
        .unwrap()
        .unwrap();
    let reused_ready = reused.derivation().unwrap();
    assert!(reused_ready.reused);
    assert_eq!(reused_ready.job.request, ready.job.request);
    assert_eq!(reused_ready.file, ready.file);
    assert_eq!(
        Sha256::digest(bytes(&reused).await),
        Sha256::digest(&output)
    );
    let report = product.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    h.close().await;
}

#[tokio::test]
#[ignore = "central queue: actual Library derivation image, libvips and fixed media derivation executable required"]
async fn web_actual_typed_preview_uses_shared_file_service_and_preserves_original_lineage() {
    let h = Harness::open().await;
    h.host.enable_image_preview(tools()).await.unwrap();
    let (item, file) = h
        .import_path(&env_path("WEFT_M13_IMAGE"), "image/tiff")
        .await;
    let server = Server::start(&h.host, h.host.register_image_preview(h.router()).unwrap()).await;
    let io = Arc::new(RangeIo::default());
    let product = h.web(&server, io.clone()).await;
    let original = selected(&product, &item, &file).await;
    let preview = tokio::time::timeout(
        Duration::from_secs(240),
        product.preview_image(original.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    assert!(
        preview.derivation().is_none(),
        "a wire receipt is never a local Ready proof"
    );
    let stored = h
        .host
        .files()
        .files()
        .ready_path(&preview.info().file.hash)
        .await
        .unwrap();
    assert_eq!(
        Sha256::digest(bytes(&preview).await),
        Sha256::digest(std::fs::read(stored).unwrap())
    );
    assert_preview(&preview, &item, &file.hash).await;
    assert_eq!(
        h.library.get(item).await.unwrap().summary.file.unwrap(),
        file
    );
    assert!(io.calls.load(Ordering::Acquire) > 0);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    let report = product.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

// Closing the probe also closes this selection's Media; finish its body reads first.
async fn assert_preview(preview: &trove_ffi::TroveLibraryMedia, item: &str, original_hash: &str) {
    let info = preview.info();
    assert_eq!(info.item_id, item);
    assert_eq!(info.file.media_type, "image/png");
    assert_eq!(
        info.representation,
        Representation::Preview {
            original: SourceIdentity::Cas {
                hash: original_hash.into()
            }
        }
    );
    assert_eq!(
        preview.media().snapshot().source.identity,
        SourceIdentity::Cas {
            hash: info.file.hash
        }
    );
    let image = TroveImageSession::open(preview.media()).unwrap();
    let header = image.probe().await.unwrap().header.unwrap();
    assert_eq!(header.format, ImageFormat::Png);
    assert!(header.stored_width > 0 && header.stored_width <= 1024);
    assert!(header.stored_height > 0 && header.stored_height <= 1024);
    image.close().await.unwrap();
}
