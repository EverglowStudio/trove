#![cfg(unix)]

#[path = "library_remux_support/mod.rs"]
mod support;

use futures::{StreamExt, poll};
use std::sync::{Arc, atomic::Ordering};
use support::{
    Control, ControlService, Fault, Harness, RangeIo, Server, Step, WAIT, bytes, producer, reached,
    ready, selected, streams,
};
use trove_core::library::remux::{
    self, PreviewFailure, PreviewFailureCode as Code, RemoteRemuxRequest,
};
use trove_ffi::{
    LibraryError, LibraryVideoStreamKind, MediaPhase, Representation, SourceIdentity, TroveLibrary,
    TroveLibraryMedia, TroveLibraryVideoProbe, WorkPriority,
};
use weft_core::items::GetItem;

async fn controlled(
    h: &Harness,
    control: Arc<Control>,
) -> (Server, Arc<RangeIo>, Arc<TroveLibrary>) {
    let server = Server::start(
        &h.host,
        remux::register(h.router(), Arc::new(ControlService(control))),
    )
    .await;
    let io = Arc::new(RangeIo::new());
    let product = h.web(&server, io.clone()).await;
    (server, io, product)
}

fn spawn_probe(
    product: &Arc<TroveLibrary>,
    original: Arc<TroveLibraryMedia>,
) -> tokio::task::JoinHandle<Result<Arc<TroveLibraryVideoProbe>, LibraryError>> {
    let product = product.clone();
    tokio::spawn(async move { product.probe_video(original).await })
}

fn spawn_remux(
    product: &Arc<TroveLibrary>,
    probe: Arc<TroveLibraryVideoProbe>,
) -> tokio::task::JoinHandle<Result<Arc<TroveLibraryMedia>, LibraryError>> {
    let product = product.clone();
    tokio::spawn(async move { product.remote_remux(probe, vec![2, 7]).await })
}

async fn fresh(product: &TroveLibrary) {
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        while let Some(Ok(view)) = states.next().await {
            if !view.loading && !view.thumbnails.validation_pending {
                return;
            }
        }
        panic!("Library closed while waiting for current page");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn actual_indices_opaque_probe_five_slots_original_identity_and_output_ranges() {
    let h = Harness::open().await;
    let (item, source) = h.original().await;
    let (output_item, output, expected_bytes) = h.output().await;
    let step = Step::open();
    *step.outcome.lock().unwrap() = Some(Ok(ready(output_item.clone(), output.clone())));
    let control = Control::new(Step::open(), step);
    let (server, io, product) = controlled(&h, control.clone()).await;
    assert_eq!(trove_ffi::LIBRARY_MAX_MEDIA, 5);
    let mut originals = Vec::new();
    for _ in 0..trove_ffi::LIBRARY_MAX_MEDIA {
        originals.push(selected(&product, &item, &source).await);
    }
    let original = originals[0].clone();
    let before = original.info();
    let probe = product.probe_video(original.clone()).await.unwrap();
    let facts = probe.streams();
    assert_eq!(
        facts.iter().map(|v| v.index).collect::<Vec<_>>(),
        [2, 7, 11, 19, 129]
    );
    assert_eq!(facts[0].kind, LibraryVideoStreamKind::Video);
    assert_eq!((facts[0].width, facts[0].height), (Some(1920), Some(1080)));
    assert_eq!(facts[1].kind, LibraryVideoStreamKind::Audio);
    assert_eq!(
        (facts[1].sample_rate, facts[1].channels),
        (Some(48000), Some(2))
    );
    assert_eq!(facts[2].kind, LibraryVideoStreamKind::Subtitle);
    assert_eq!(facts[3].kind, LibraryVideoStreamKind::Other);
    for (actual, expected) in facts.iter().zip(streams()) {
        assert_eq!(actual.codec, expected.codec);
        assert_eq!(actual.time_base, expected.time_base);
    }
    let initial = probe.remux_draft(vec![]);
    assert!(!initial.can_submit);
    assert_eq!(initial.max_streams, 8);
    assert_eq!(initial.selectable, [2, 7, 11]);
    let checked = probe.remux_draft(vec![7, 2]);
    assert_eq!(checked.selected, [2, 7]);
    assert!(checked.can_submit);
    assert_eq!(checked.selectable, [2, 7, 11]);
    for invalid in [vec![2, 2], vec![19], vec![129], (0..9).collect()] {
        assert!(!probe.remux_draft(invalid).can_submit);
    }
    let mut draft = probe.streams();
    draft[0].index = 0;
    assert_eq!(probe.streams()[0].index, 2);
    assert_eq!(
        product
            .open_item(item.clone(), source.hash.clone(), source.size)
            .await
            .err(),
        Some(LibraryError::Busy)
    );
    for invalid in [
        vec![],
        vec![0],
        vec![2, 2],
        vec![7, 2],
        vec![19],
        vec![129],
        (0..9).collect(),
    ] {
        assert_eq!(
            product.remote_remux(probe.clone(), invalid).await.err(),
            Some(LibraryError::InvalidInput)
        );
    }
    assert!(!control.remux.started.is_cancelled());
    let remuxed = product.remote_remux(probe, vec![2, 7]).await.unwrap();
    let info = remuxed.info();
    assert_eq!(
        (info.item_id, info.entry_id, info.display_name),
        (before.item_id, before.entry_id, before.display_name)
    );
    assert_eq!(info.file.hash, output.hash);
    assert_eq!(info.file.size, output.size);
    assert_eq!(info.file.media_type, "video/mp4");
    assert_eq!(
        info.representation,
        Representation::Remux {
            original: SourceIdentity::Cas {
                hash: source.hash.clone()
            }
        }
    );
    assert!(
        remuxed.derivation().is_none(),
        "remote receipt is not a local media derivation proof"
    );
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    let request = control
        .remux
        .operation
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .request
        .clone();
    let RemoteRemuxRequest::Remux(request) = request else {
        panic!("expected Remux");
    };
    assert_eq!(request.streams, [2, 7]);
    assert_eq!(request.expected_producer, producer());
    assert_eq!(request.source.expected, source);
    assert_eq!(
        h.client
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: item.clone()
            })
            .await
            .unwrap(),
        source
    );
    assert_eq!(
        h.client
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: output_item
            })
            .await
            .unwrap(),
        output
    );
    // Start at an unbuffered block before reading the complete output.
    let offset = 2 * weft_media::READ_BLOCK_BYTES as u64 + 3;
    let session = remuxed.media();
    let read = session
        .read_at(
            session.snapshot().generation,
            offset,
            13,
            WorkPriority::Visible,
        )
        .unwrap();
    let mut bytes_at_offset = [0; 13];
    read.wait()
        .await
        .unwrap()
        .copy_into(&mut bytes_at_offset)
        .unwrap();
    assert_eq!(
        bytes_at_offset,
        expected_bytes[offset as usize..offset as usize + 13]
    );
    drop(read);
    assert_eq!(bytes(&remuxed).await, expected_bytes);
    assert!(
        server
            .probe
            .range_hashes
            .lock()
            .unwrap()
            .iter()
            .all(|hash| hash == &output.hash)
    );
    assert!(
        server
            .probe
            .ranges
            .lock()
            .unwrap()
            .iter()
            .any(|(start, _)| *start >= 2 * weft_media::READ_BLOCK_BYTES as u64)
    );
    assert!(
        server
            .probe
            .statuses
            .lock()
            .unwrap()
            .iter()
            .all(|status| *status == 206)
    );
    assert_eq!(
        product
            .open_item(item, source.hash, source.size)
            .await
            .err(),
        Some(LibraryError::Busy)
    );
    assert_eq!(
        io.calls.load(Ordering::Acquire),
        io.joined.load(Ordering::Acquire)
    );
    assert_eq!(product.close().await.first_error, None);
    assert_eq!(io.close_pending.load(Ordering::Acquire), 0);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn a_full_remux_draft_accepts_only_removal_and_never_starts_an_operation() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Control::new(Step::open(), Step::open());
    let audio = streams()[1].clone();
    let receipt = remux::VideoProbeReceipt {
        source: remux::VideoSourceRequest {
            workspace_id: h.library.space().workspace_id,
            source_item_id: item.clone(),
            expected: file.clone(),
        },
        producer: producer(),
        streams: (0..9)
            .map(|index| remux::VideoStreamInfo {
                index,
                ..audio.clone()
            })
            .collect(),
    };
    *control.probe.outcome.lock().unwrap() = Some(Ok(remux::RemoteRemuxResult::Probed(receipt)));
    let (server, _, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    let mut full = probe.remux_draft((1..9).rev().collect());
    assert!(full.can_submit);
    assert_eq!(full.selected, (1..9).collect::<Vec<_>>());
    assert_eq!(full.selectable, full.selected);
    full.selected.pop();
    let revised = probe.remux_draft(full.selected);
    assert!(revised.can_submit);
    assert_eq!(revised.selectable, (0..9).collect::<Vec<_>>());
    assert!(!control.remux.started.is_cancelled());
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn local_without_capability_foreign_closed_and_retired_original_are_rejected() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let local = h.local().await;
    let original = selected(&local, &item, &file).await;
    assert_eq!(
        local.probe_video(original.clone()).await.err(),
        Some(LibraryError::Unsupported)
    );
    let other_h = Harness::open().await;
    let other = other_h.local().await;
    assert_eq!(
        other.probe_video(original.clone()).await.err(),
        Some(LibraryError::InvalidInput)
    );
    local.refresh().await.unwrap();
    assert_eq!(
        local.probe_video(original).await.err(),
        Some(LibraryError::Cancelled)
    );
    let closed = selected(&local, &item, &file).await;
    closed.close().await.unwrap();
    assert_eq!(
        local.probe_video(closed).await.err(),
        Some(LibraryError::Closed)
    );
    assert_eq!(local.close().await.first_error, None);
    assert_eq!(other.close().await.first_error, None);
    other_h.close().await;
    h.close().await;
}

#[tokio::test]
async fn probe_handle_cannot_cross_library_or_revision() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Control::new(Step::open(), Step::default());
    let (server, _, product) = controlled(&h, control.clone()).await;
    let other = h.web(&server, Arc::new(RangeIo::new())).await;
    fresh(&other).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    assert_eq!(
        other.remote_remux(probe.clone(), vec![2]).await.err(),
        Some(LibraryError::InvalidInput)
    );
    product.refresh().await.unwrap();
    assert_eq!(
        product.remote_remux(probe, vec![2]).await.err(),
        Some(LibraryError::Cancelled)
    );
    assert!(!control.remux.started.is_cancelled());
    assert_eq!(other.close().await.first_error, None);
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

async fn cancellation(before_accepted: bool, detach: bool, probing: bool) {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let step = Step::default();
    if !before_accepted {
        step.accept.cancel();
    }
    let control = if probing {
        Control::new(step, Step::default())
    } else {
        Control::new(Step::open(), step)
    };
    let active = if probing {
        control.probe.clone()
    } else {
        control.remux.clone()
    };
    let (server, io, product) = controlled(&h, control).await;
    let original = selected(&product, &item, &file).await;
    let probe = if probing {
        None
    } else {
        Some(product.probe_video(original.clone()).await.unwrap())
    };
    let p = product.clone();
    let source = original.clone();
    let work = tokio::spawn(async move {
        match probe {
            None => p.probe_video(source).await.map(|_| ()),
            Some(probe) => p.remote_remux(probe, vec![2, 7]).await.map(|_| ()),
        }
    });
    reached(&active.started).await;
    if detach {
        work.abort();
    }
    let p = product.clone();
    let mut close = tokio::spawn(async move { p.close().await });
    if before_accepted {
        assert_eq!(active.cancel_calls.load(Ordering::Acquire), 0);
        assert!(poll!(&mut close).is_pending());
        assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
        active.accept.cancel();
    }
    reached(&active.cancelled).await;
    assert!(poll!(&mut close).is_pending());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    active.drain.cancel();
    let report = tokio::time::timeout(WAIT, close).await.unwrap().unwrap();
    if detach {
        assert!(work.await.unwrap_err().is_cancelled());
    } else {
        assert_eq!(work.await.unwrap().err(), Some(LibraryError::Cancelled));
    }
    assert_eq!(active.cancel_calls.load(Ordering::Acquire), 1);
    assert!(active.settled.is_cancelled());
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    assert_eq!(product.close().await, report);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn preaccepted_probe_close_keeps_start_owned_until_identity_and_both_terminals() {
    cancellation(true, false, true).await;
}
#[tokio::test]
async fn preaccepted_remux_observer_drop_and_close_join_accepted_work() {
    cancellation(true, true, false).await;
}
#[tokio::test]
async fn accepted_remux_close_waits_before_unique_io_close() {
    cancellation(false, false, false).await;
}

#[tokio::test]
async fn observer_drop_alone_cancels_and_releases_foreground_after_eof() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let step = Step::default();
    step.accept.cancel();
    let control = Control::new(step, Step::default());
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let work = spawn_probe(&product, original.clone());
    reached(&control.probe.accepted).await;
    work.abort();
    assert!(matches!(work.await, Err(error) if error.is_cancelled()));
    reached(&control.probe.cancelled).await;
    let mut refresh = Box::pin(product.refresh());
    assert!(poll!(refresh.as_mut()).is_pending());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    control.probe.drain.cancel();
    tokio::time::timeout(WAIT, refresh).await.unwrap().unwrap();
    assert_eq!(original.info().representation, Representation::Original);
    assert_eq!(bytes(&original).await, b"M13 fixed original CAS bytes");
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn original_close_and_navigation_cancel_remux_without_selecting_output() {
    for navigation in [false, true] {
        let h = Harness::open().await;
        let (item, file) = h.original().await;
        let step = Step::default();
        step.accept.cancel();
        let control = Control::new(Step::open(), step);
        let (server, _, product) = controlled(&h, control.clone()).await;
        let original = selected(&product, &item, &file).await;
        let probe = product.probe_video(original.clone()).await.unwrap();
        let work = spawn_remux(&product, probe);
        reached(&control.remux.accepted).await;
        let mut refresh = Box::pin(product.show_directory(None));
        if navigation {
            assert!(poll!(refresh.as_mut()).is_pending());
        } else {
            original.begin_close();
        }
        reached(&control.remux.cancelled).await;
        assert!(!work.is_finished());
        control.remux.drain.cancel();
        assert_eq!(
            tokio::time::timeout(WAIT, work)
                .await
                .unwrap()
                .unwrap()
                .err(),
            Some(LibraryError::Cancelled)
        );
        if navigation {
            tokio::time::timeout(WAIT, refresh).await.unwrap().unwrap();
        }
        assert_eq!(original.info().representation, Representation::Original);
        assert_eq!(product.close().await.first_error, None);
        server.close().await;
        h.close().await;
    }
}

async fn unknown_ack(normal_eof: bool, mismatch: bool) {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let mut step = Step::default();
    step.hold_eof = true;
    step.fail_eof = !normal_eof;
    step.cancel_not_found = !mismatch;
    step.cancel_mismatch = mismatch;
    step.accept.cancel();
    let control = Control::new(Step::open(), step);
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let sibling = selected(&product, &item, &file).await;
    let probe = product.probe_video(original.clone()).await.unwrap();
    let work = spawn_remux(&product, probe);
    reached(&control.remux.accepted).await;
    original.begin_close();
    reached(&control.remux.cancelled).await;
    control.remux.drain.cancel();
    reached(&control.remux.eof_waiting).await;
    assert!(!work.is_finished());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    control.remux.eof.cancel();
    let error = tokio::time::timeout(WAIT, work)
        .await
        .unwrap()
        .unwrap()
        .err()
        .unwrap();
    if normal_eof && !mismatch {
        assert_eq!(error, LibraryError::Cancelled);
    } else {
        assert_eq!(
            product.probe_video(sibling).await.err(),
            Some(LibraryError::Unavailable),
            "uncertain control cannot admit another foreground operation"
        );
    }
    let report = product.close().await;
    if normal_eof && !mismatch {
        assert_eq!(report.first_error, None);
        assert!(report.cleanup_errors.is_empty());
    } else {
        assert_eq!(report.first_error, Some(error));
        if mismatch {
            assert_eq!(error, LibraryError::Integrity);
            assert_eq!(
                report.cleanup_errors,
                [
                    LibraryError::Worker,
                    LibraryError::Derivation,
                    LibraryError::Storage,
                    LibraryError::Unavailable
                ]
            );
        } else {
            assert_eq!(
                report.cleanup_errors,
                [LibraryError::NotFound, LibraryError::Unavailable]
            );
        }
    }
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn not_found_ack_needs_original_finished_and_normal_eof() {
    unknown_ack(true, false).await;
}
#[tokio::test]
async fn not_found_ack_and_broken_eof_remain_unconfirmed() {
    unknown_ack(false, false).await;
}
#[tokio::test]
async fn mismatched_typed_ack_keeps_ordered_failures_and_uncertain_control() {
    unknown_ack(true, true).await;
}

#[tokio::test]
async fn bad_source_producer_or_selected_streams_never_open_output() {
    for fault in [
        Fault::ProbeSource,
        Fault::ReadyProducer,
        Fault::ReadyStreams,
    ] {
        let h = Harness::open().await;
        let (item, file) = h.original().await;
        let (output_item, output, _) = h.output().await;
        let mut probe_step = Step::open();
        let mut remux_step = Step::open();
        *remux_step.outcome.lock().unwrap() = Some(Ok(ready(output_item, output)));
        if matches!(fault, Fault::ProbeSource) {
            probe_step.fault = Some(fault);
        } else {
            remux_step.fault = Some(fault);
        }
        let control = Control::new(probe_step, remux_step);
        let (server, io, product) = controlled(&h, control.clone()).await;
        let original = selected(&product, &item, &file).await;
        let error = match product.probe_video(original.clone()).await {
            Err(error) => error,
            Ok(probe) => product.remote_remux(probe, vec![2, 7]).await.err().unwrap(),
        };
        assert_eq!(error, LibraryError::Integrity);
        assert_eq!(original.info().representation, Representation::Original);
        assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);
        assert_eq!(io.calls.load(Ordering::Acquire), 0);
        let report = product.close().await;
        assert_eq!(report.first_error, Some(LibraryError::Integrity));
        assert_eq!(
            report.cleanup_errors.last(),
            Some(&LibraryError::Unavailable)
        );
        server.close().await;
        h.close().await;
    }
}

#[tokio::test]
async fn source_mutation_while_accepted_cancels_and_joins_both_paths() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let (_, replacement, _) = h.output().await;
    let step = Step::default();
    step.accept.cancel();
    let control = Control::new(Step::open(), step);
    let (server, io, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    let work = spawn_remux(&product, probe);
    reached(&control.remux.accepted).await;
    h.replace(&item, replacement).await;
    reached(&control.remux.cancelled).await;
    assert!(!work.is_finished());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    control.remux.drain.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, work)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(LibraryError::VersionChanged)
    );
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn persisted_publication_mime_is_compared_before_presentation_override() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let (output_item, mut output, _) = h.output().await;
    output.media_type = "video/mp4".into();
    let step = Step::open();
    *step.outcome.lock().unwrap() = Some(Ok(ready(output_item, output)));
    let (server, _, product) = controlled(&h, Control::new(Step::open(), step)).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original.clone()).await.unwrap();
    assert_eq!(
        product.remote_remux(probe, vec![2, 7]).await.err(),
        Some(LibraryError::VersionChanged)
    );
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);
    assert_eq!(bytes(&original).await, b"M13 fixed original CAS bytes");
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn remote_primary_and_cleanup_order_survive_library_close() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let step = Step::open();
    *step.outcome.lock().unwrap() = Some(Err(PreviewFailure {
        primary: Code::Tool,
        cleanup: vec![Code::Worker, Code::Host, Code::Storage],
    }));
    let (server, _, product) = controlled(&h, Control::new(Step::open(), step)).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    assert_eq!(
        product.remote_remux(probe, vec![2, 7]).await.err(),
        Some(LibraryError::Derivation)
    );
    let report = product.close().await;
    assert_eq!(report.first_error, Some(LibraryError::Derivation));
    assert_eq!(
        report.cleanup_errors,
        [
            LibraryError::Worker,
            LibraryError::Derivation,
            LibraryError::Storage
        ]
    );
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn late_output_open_is_owned_and_rechecked_before_delivery() {
    for mode in 0..3 {
        let h = Harness::open().await;
        let (item, file) = h.original().await;
        let (output_item, output, _) = h.output().await;
        let step = Step::open();
        *step.outcome.lock().unwrap() = Some(Ok(ready(output_item, output.clone())));
        let (server, io, product) = controlled(&h, Control::new(Step::open(), step)).await;
        let original = selected(&product, &item, &file).await;
        let probe = product.probe_video(original.clone()).await.unwrap();
        let gate = server.probe.pause("/OpenRead");
        let work = spawn_remux(&product, probe);
        gate.entered().await;
        assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
        match mode {
            0 => work.abort(),
            1 => product.begin_close(),
            _ => h.replace(&item, output).await,
        }
        let mut close = Box::pin(product.close());
        if mode != 2 {
            assert!(poll!(close.as_mut()).is_pending());
            assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
        }
        gate.release.cancel();
        let result = tokio::time::timeout(WAIT, work).await.unwrap();
        match mode {
            0 => assert!(matches!(result, Err(error) if error.is_cancelled())),
            1 => assert_eq!(result.unwrap().err(), Some(LibraryError::Closed)),
            _ => assert_eq!(result.unwrap().err(), Some(LibraryError::VersionChanged)),
        }
        let report = tokio::time::timeout(WAIT, close.as_mut()).await.unwrap();
        assert_eq!(report.first_error, None);
        assert!(report.media_drained && report.client_local_drained);
        assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
        assert_eq!(io.pending.load(Ordering::Acquire), 0);
        assert!(gate.settled.is_cancelled());
        drop(close);
        server.close().await;
        h.close().await;
    }
}

#[tokio::test]
async fn output_range_cancellation_joins_real_driver_before_library_io_close() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let (output_item, output, _) = h.output().await;
    let step = Step::open();
    *step.outcome.lock().unwrap() = Some(Ok(ready(output_item, output)));
    let (server, io, product) = controlled(&h, Control::new(Step::open(), step)).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    let output = product.remote_remux(probe, vec![2, 7]).await.unwrap();
    let gate = io.pause();
    let session = output.media();
    let read = session
        .read_at(session.snapshot().generation, 0, 101, WorkPriority::Visible)
        .unwrap();
    gate.entered().await;
    product.begin_close();
    gate.cancelled().await;
    assert_eq!(io.joined.load(Ordering::Acquire), 1);
    assert_eq!(io.pending.load(Ordering::Acquire), 1);
    let mut close = Box::pin(product.close());
    assert!(poll!(close.as_mut()).is_pending());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    gate.release.cancel();
    assert!(read.wait().await.is_err());
    drop(read);
    let report = tokio::time::timeout(WAIT, close).await.unwrap();
    assert_eq!(report.first_error, None);
    assert!(report.media_drained && report.client_local_drained);
    assert_eq!(io.pending.load(Ordering::Acquire), 0);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(io.close_pending.load(Ordering::Acquire), 0);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn completed_publication_winning_cancel_is_preserved_but_never_selected() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let (output_item, output, _) = h.output().await;
    let step = Step::default();
    step.accept.cancel();
    *step.outcome.lock().unwrap() = Some(Ok(ready(output_item.clone(), output.clone())));
    let control = Control::new(Step::open(), step);
    let (server, _, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original.clone()).await.unwrap();
    let work = spawn_remux(&product, probe);
    reached(&control.remux.accepted).await;
    original.begin_close();
    reached(&control.remux.cancelled).await;
    assert!(!work.is_finished());
    control.remux.drain.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, work)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(LibraryError::Cancelled)
    );
    assert_eq!(server.probe.tickets.load(Ordering::Acquire), 1);
    assert_eq!(
        h.client
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: item
            })
            .await
            .unwrap(),
        file
    );
    assert_eq!(
        h.client
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: output_item
            })
            .await
            .unwrap(),
        output
    );
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn probe_foreground_yields_existing_thumbnail_and_waits_for_its_eof() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let thumbnail = Arc::new(support::PreviewControl {
        hold_eof: true,
        ..Default::default()
    });
    thumbnail.accept.cancel();
    let control = Control::new(Step::open(), Step::default());
    let router = trove_core::library::preview::register(
        h.router(),
        Arc::new(support::PreviewControlService(thumbnail.clone())),
    );
    let router = remux::register(router, Arc::new(ControlService(control.clone())));
    let server = Server::start(&h.host, router).await;
    let io = Arc::new(RangeIo::new());
    let product = h.web(&server, io.clone()).await;
    let original = selected(&product, &item, &file).await;
    let view = product.snapshot();
    let entry = view
        .entries
        .iter()
        .find(|entry| entry.item_id == item)
        .unwrap()
        .clone();
    product
        .set_visible_thumbnails(view.revision, vec![entry])
        .unwrap();
    reached(&thumbnail.accepted).await;
    let work = spawn_probe(&product, original);
    reached(&thumbnail.cancelled).await;
    assert!(!control.probe.started.is_cancelled());
    thumbnail.drain.cancel();
    reached(&thumbnail.eof_waiting).await;
    assert!(!control.probe.started.is_cancelled());
    assert!(!work.is_finished());
    thumbnail.eof.cancel();
    let probe = tokio::time::timeout(WAIT, work)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(probe.streams()[0].index, 2);
    assert_eq!(thumbnail.cancel_calls.load(Ordering::Acquire), 1);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    assert_eq!(product.close().await.first_error, None);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn moving_source_out_of_admitted_root_window_cancels_without_changing_its_file() {
    use trove_core::library::{ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef};
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let step = Step::default();
    step.accept.cancel();
    let control = Control::new(Step::open(), step);
    let (server, _, product) = controlled(&h, control.clone()).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    let work = spawn_remux(&product, probe);
    reached(&control.remux.accepted).await;
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "folder".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: "Moved".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("folder".into()),
                    child: ItemRef::Id(item.clone()),
                    name: "Alias".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    reached(&control.remux.cancelled).await;
    assert!(!work.is_finished());
    control.remux.drain.cancel();
    assert_eq!(
        tokio::time::timeout(WAIT, work)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(LibraryError::VersionChanged)
    );
    assert_eq!(
        h.client
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: item
            })
            .await
            .unwrap(),
        file
    );
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[cfg(not(target_os = "ios"))]
#[tokio::test]
#[ignore = "central queue only: fixed media fixture corpus, pinned media derivation worker, real tools and Host ingest"]
async fn actual_host_probe_remux_library_range_and_full_completed_reuse() {
    let h = Harness::open().await;
    let (item, file) = h.import_path(&support::actual::sample(), "video/mp4").await;
    let _service = h
        .host
        .enable_remote_remux(support::actual::tools())
        .await
        .unwrap();
    let server = Server::start(&h.host, h.host.register_remote_remux(h.router()).unwrap()).await;
    let io = Arc::new(RangeIo::new());
    let product = h.web(&server, io.clone()).await;
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original.clone()).await.unwrap();
    assert_eq!(
        h.library
            .children(None, String::new(), 64)
            .await
            .unwrap()
            .entries
            .len(),
        1,
        "Probe creates no output Item"
    );
    let facts = probe.streams();
    // Explicitly choose actual video and audio tracks, never assumed 0/1 or Vec positions.
    let mut indices: Vec<_> = [LibraryVideoStreamKind::Video, LibraryVideoStreamKind::Audio]
        .into_iter()
        .map(|kind| {
            facts
                .iter()
                .find(|stream| stream.kind == kind)
                .unwrap()
                .index
        })
        .collect();
    indices.sort_unstable();
    let output = product.remote_remux(probe, indices.clone()).await.unwrap();
    let info = output.info();
    assert_eq!(info.item_id, item);
    assert_ne!(info.file.hash, file.hash);
    assert_eq!(info.file.media_type, "video/mp4");
    assert_eq!(
        info.representation,
        Representation::Remux {
            original: SourceIdentity::Cas {
                hash: file.hash.clone()
            }
        }
    );
    assert!(output.derivation().is_none());
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    let page = h.library.children(None, String::new(), 64).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    let published = page
        .entries
        .iter()
        .find(|entry| entry.item.id != item)
        .unwrap();
    let published_file = published.item.file.as_ref().unwrap();
    assert_eq!(published_file.hash, info.file.hash);
    assert_eq!(published_file.size, info.file.size);
    let session = output.media();
    let offset = info.file.size / 2;
    let read = session
        .read_at(
            session.snapshot().generation,
            offset,
            17,
            WorkPriority::Visible,
        )
        .unwrap();
    assert_eq!(read.wait().await.unwrap().length(), 17);
    assert_eq!(bytes(&output).await.len() as u64, info.file.size);
    assert!(
        server
            .probe
            .range_hashes
            .lock()
            .unwrap()
            .iter()
            .all(|hash| hash == &info.file.hash)
    );
    output.close().await.unwrap();
    let original = selected(&product, &item, &file).await;
    let probe = product.probe_video(original).await.unwrap();
    let reused = product.remote_remux(probe, indices).await.unwrap();
    assert_eq!(reused.info().file, info.file);
    assert_eq!(
        h.library
            .children(None, String::new(), 64)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    assert_eq!(
        h.client
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: item
            })
            .await
            .unwrap(),
        file
    );
    let report = product.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}
