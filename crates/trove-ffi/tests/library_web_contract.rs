#![cfg(not(target_arch = "wasm32"))]
//! Real Client, SQLite, FileService and HTTP byte contracts for the portable backing.
//! These are source-only inputs to the central queue, not browser/rendering evidence.

#[path = "library_web_support/mod.rs"]
mod support;

use futures::{future::join_all, poll};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::*;
use trove_core::library::{ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef, Library};
use trove_ffi::{
    LibraryError, LibraryRangeIoError, MediaError, ReadChannel, Representation, SourceIdentity,
    TroveLibrary, WorkPriority,
};
use weft_core::client::Client;

#[tokio::test]
async fn exact_alias_opens_its_own_row_and_rejects_stale_or_ambiguous_selection() {
    let h = Harness::open().await;
    let file = h.import(1024, 3).await;
    let item = h.add(file.clone()).await;
    let mut mutations = vec![ItemMutation::Create {
        temp_id: "folder".into(),
        kind: ItemContentKind::Metadata,
        types: vec![weft_core::items::DIRECTORY_TYPE.into()],
        title: "Folder".into(),
        properties: Default::default(),
        file: None,
    }];
    for name in ["first", "second"] {
        mutations.push(ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: name.into(),
            parent: ItemRef::Temp("folder".into()),
            child: ItemRef::Id(item.clone()),
            name: name.into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let added = h.library.apply(h.command(), None, mutations).await.unwrap();
    let product = h.product().await;
    product
        .show_directory(Some(added.created_items["folder"].clone()))
        .await
        .unwrap();
    let rows = product.snapshot().entries;
    assert_eq!(rows.len(), 2);
    assert_ne!(rows[0].entry_id, rows[1].entry_id);
    assert_eq!(
        product.open_item(item, file.hash, file.size).await.err(),
        Some(LibraryError::InvalidInput)
    );
    let mut stale = rows[1].clone();
    stale.entry_id = rows[0].entry_id.clone();
    assert_eq!(
        product.open_entry(stale).await.err(),
        Some(LibraryError::VersionChanged)
    );
    let media = product.open_entry(rows[1].clone()).await.unwrap();
    assert_eq!(media.info().entry_id, rows[1].entry_id);
    assert_eq!(media.info().display_name, rows[1].display_name);
    assert_eq!(read(&media, 0, 64).await.unwrap(), pattern(0, 64, 3));
    media.close().await.unwrap();
    drained(&product.close().await);
    h.close().await;
}

#[tokio::test]
async fn authenticated_directory_pages_and_child_entries_come_from_real_client() {
    let h = Harness::open().await;
    let file = h.import(1024, 3).await;
    let item = h.add(file.clone()).await;
    let mut mutations = Vec::new();
    for n in 0..66 {
        mutations.push(ItemMutation::Create {
            temp_id: format!("folder-{n}"),
            kind: ItemContentKind::Metadata,
            types: vec![weft_core::items::DIRECTORY_TYPE.into()],
            title: format!("Folder {n}"),
            properties: Default::default(),
            file: None,
        });
    }
    let receipt = h.library.apply(h.command(), None, mutations).await.unwrap();
    let folder = &receipt.created_items["folder-0"];
    h.library
        .apply(
            h.command(),
            None,
            vec![ItemMutation::Link {
                relation: weft_core::items::DIRECTORY_RELATION.into(),
                types: Vec::new(),
                temp_id: "entry".into(),
                parent: ItemRef::Id(folder.clone()),
                child: ItemRef::Id(item.clone()),
                name: "Named media".into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            }],
        )
        .await
        .unwrap();
    let product = h.product().await;
    assert_eq!(product.snapshot().entries.len(), 64);
    assert!(product.snapshot().has_more);
    product.next_page().await.unwrap();
    assert_eq!(product.snapshot().entries.len(), 2);
    assert!(!product.snapshot().has_more);
    product.show_directory(Some(folder.clone())).await.unwrap();
    let view = product.snapshot();
    assert_eq!(view.entries.len(), 1);
    assert_eq!(view.entries[0].item_id, item);
    assert_eq!(view.entries[0].display_name, "Named media");
    assert!(view.entries[0].entry_id.is_some());
    let media = selected(&product, &item, &file).await;
    assert_eq!(read(&media, 3, 17).await.unwrap(), pattern(3, 17, 3));
    media.close().await.unwrap();
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    drained(&product.close().await);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    assert!(!h.client.lifetime().is_cancelled());
    assert!(
        Library::new(h.client.clone(), WORKSPACE)
            .children(None, String::new(), 1)
            .await
            .is_ok()
    );

    let denied = Client::authenticated_loopback(
        &h.server.origin,
        "wrong-m12-contract-token-000000000000000000",
    )
    .unwrap();
    let io = Arc::new(RangeIo::new());
    assert_eq!(
        TroveLibrary::from_client(&denied, WORKSPACE.into(), io.clone())
            .await
            .err(),
        Some(LibraryError::PermissionDenied)
    );
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(io.calls.load(Ordering::Acquire), 0);
    denied.close().await;
    h.close().await;
}

#[tokio::test]
async fn large_original_stays_fixed_after_item_replacement_and_ticket_registry_restart() {
    let h = Harness::open().await;
    let file = h.import(9 * 1024 * 1024 + 19, 7).await;
    let replacement = h.import(9 * 1024 * 1024 + 19, 31).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let first = selected(&product, &item, &file).await;
    let sibling = selected(&product, &item, &file).await;
    let descriptor = first.media().snapshot().source;
    assert_eq!(
        descriptor.identity,
        SourceIdentity::Cas {
            hash: file.hash.clone()
        }
    );
    assert_eq!(descriptor.size, file.size);
    assert_eq!(descriptor.representation, Representation::Original);
    assert_eq!(descriptor.channel, ReadChannel::Pinned);
    assert_eq!(
        read(&first, 262_139, 262_157).await.unwrap(),
        pattern(262_139, 262_157, 7)
    );
    first.close().await.unwrap();
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    h.replace(&item, replacement.clone()).await;
    view_matching(&product, |view| {
        view.entries.iter().any(|entry| {
            entry
                .file
                .as_ref()
                .is_some_and(|f| f.hash == replacement.hash)
        })
    })
    .await;
    h.server.probe.revoke_tickets();
    assert_eq!(
        read(&sibling, 8 * 1024 * 1024 + 5, 17).await.unwrap(),
        pattern(8 * 1024 * 1024 + 5, 17, 7)
    );
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), 3); // Two selections and one same-hash renewal.
    assert!(
        h.server
            .probe
            .statuses
            .lock()
            .unwrap()
            .windows(2)
            .any(|pair| pair == [403, 206])
    );
    assert!(
        h.server
            .probe
            .range_hashes
            .lock()
            .unwrap()
            .iter()
            .all(|hash| hash == &file.hash)
    );
    assert_eq!(sibling.media().snapshot().source, descriptor);
    assert_eq!(sibling.media().snapshot().source_renewals, 0);
    let new = selected(&product, &item, &replacement).await;
    assert_eq!(read(&new, 17, 91).await.unwrap(), pattern(17, 91, 31));
    drained(&product.close().await);
    assert_eq!(h.io.pending.load(Ordering::Acquire), 0);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(h.io.close_pending.load(Ordering::Acquire), 0);
    h.close().await;
}

#[tokio::test]
async fn concurrent_expiry_renews_one_fixed_ticket_and_does_not_requery_item() {
    let h = Harness::open().await;
    let file = h.import(1024 * 1024, 9).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let media = selected(&product, &item, &file).await;
    h.server.probe.revoke_tickets();
    let values = join_all((0..4).map(|index| read(&media, index * 262_144, 101))).await;
    for (index, value) in values.into_iter().enumerate() {
        assert_eq!(value.unwrap(), pattern(index * 262_144, 101, 9));
    }
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), 2);
    assert!(
        h.server
            .probe
            .range_hashes
            .lock()
            .unwrap()
            .iter()
            .all(|hash| hash == &file.hash)
    );
    drained(&product.close().await);
    h.close().await;
}

#[tokio::test]
async fn zero_length_and_invalid_media_ranges_never_start_http() {
    let h = Harness::open().await;
    let file = h.import(1024, 5).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let media = selected(&product, &item, &file).await;
    assert_eq!(read(&media, file.size, 0).await.unwrap(), Vec::<u8>::new());
    for (offset, length) in [(u64::MAX, 1), (file.size, 1), (0, 1024 * 1024 + 1)] {
        assert_eq!(
            read(&media, offset, length).await.err(),
            Some(MediaError::InvalidInput)
        );
    }
    assert_eq!(h.io.calls.load(Ordering::Acquire), 0);
    drained(&product.close().await);
    h.close().await;
}

#[tokio::test]
async fn actual_metadata_conflict_refreshes_instead_of_opening_replacement() {
    let h = Harness::open().await;
    let file = h.import(101, 1).await;
    let next = h.import(107, 2).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let gate = h.server.probe.pause("/Get");
    let mut opening = Box::pin(product.open_item(item.clone(), file.hash.clone(), file.size));
    assert!(poll!(opening.as_mut()).is_pending());
    gate.entered().await;
    h.replace(&item, next.clone()).await;
    gate.release.cancel();
    assert_eq!(opening.await.err(), Some(LibraryError::VersionChanged));
    view_matching(&product, |view| {
        view.entries
            .iter()
            .any(|entry| entry.file.as_ref().is_some_and(|f| f.hash == next.hash))
    })
    .await;
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), 0);
    assert_eq!(h.io.calls.load(Ordering::Acquire), 0);
    drained(&product.close().await);
    h.close().await;
}

#[tokio::test]
async fn real_ticket_size_must_equal_selected_item_and_unsupported_connections_fail() {
    let h = Harness::open().await;
    let mut file = h.import(101, 1).await;
    file.size += 1;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    assert_eq!(
        product.open_item(item, file.hash, file.size).await.err(),
        Some(LibraryError::Integrity)
    );
    assert_eq!(h.io.calls.load(Ordering::Acquire), 0);
    drained(&product.close().await);
    for client in [
        h.local.clone(),
        h.client.via_remote(&h.server.origin).unwrap(),
        h.client.via_pair("trove", WORKSPACE, "pair").await.unwrap(),
    ] {
        let io = Arc::new(RangeIo::new());
        assert_eq!(
            TroveLibrary::from_client(&client, WORKSPACE.into(), io.clone())
                .await
                .err(),
            Some(LibraryError::Unsupported)
        );
        assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
        assert!(!client.lifetime().is_cancelled());
    }
    let closed = h.client.independent();
    closed.close().await;
    let io = Arc::new(RangeIo::new());
    assert_eq!(
        TroveLibrary::from_client(&closed, WORKSPACE.into(), io.clone())
            .await
            .err(),
        Some(LibraryError::Closed)
    );
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0); // Ownership was not accepted.
    h.close().await;
}

#[tokio::test]
async fn real_http_and_adapter_faults_keep_precise_media_classification() {
    let h = Harness::open().await;
    let file = h.import(4096, 1).await;
    let item = h.add(file.clone()).await;
    let cases = [
        (Some(Fault::Status(412)), None, MediaError::SourceChanged),
        (Some(Fault::Status(200)), None, MediaError::Integrity),
        (Some(Fault::Status(416)), None, MediaError::Integrity),
        (Some(Fault::Etag), None, MediaError::Integrity),
        (Some(Fault::Range), None, MediaError::Integrity),
        (Some(Fault::Length), None, MediaError::Integrity),
        (Some(Fault::MissingLength), None, MediaError::Integrity),
        (Some(Fault::Encoding), None, MediaError::Integrity),
        (Some(Fault::Status(503)), None, MediaError::Io),
        (Some(Fault::Disconnect), None, MediaError::Io),
        (None, Some(BodyFault::Short), MediaError::Integrity),
        (None, Some(BodyFault::Oversize), MediaError::Integrity),
        (None, Some(BodyFault::Io), MediaError::Io),
        (None, Some(BodyFault::ByteLimit), MediaError::Integrity),
    ];
    for (wire, body, expected) in cases {
        *h.server.probe.fault.lock().unwrap() = wire;
        let io = Arc::new(RangeIo::new());
        *io.fault.lock().unwrap() = body;
        let product = TroveLibrary::from_client(&h.client, WORKSPACE.into(), io.clone())
            .await
            .unwrap();
        let media = selected(&product, &item, &file).await;
        assert_eq!(read(&media, 11, 31).await.err(), Some(expected));
        let report = product.close().await;
        assert!(report.first_error.is_some());
        assert!(report.client_local_drained);
        assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
        assert_eq!(io.close_pending.load(Ordering::Acquire), 0);
        assert_eq!(io.pending.load(Ordering::Acquire), 0);
    }
    h.close().await;
}

#[tokio::test]
async fn auth_rejection_retries_once_and_failed_renewal_never_reconnects() {
    let h = Harness::open().await;
    let file = h.import(4096, 1).await;
    let item = h.add(file.clone()).await;
    for status in [401, 403] {
        let before = h.server.probe.tickets.load(Ordering::Acquire);
        let io = Arc::new(RangeIo::new());
        let product = TroveLibrary::from_client(&h.client, WORKSPACE.into(), io.clone())
            .await
            .unwrap();
        let media = selected(&product, &item, &file).await;
        *h.server.probe.fault.lock().unwrap() = Some(Fault::Status(status));
        assert_eq!(read(&media, 0, 11).await.err(), Some(MediaError::Io));
        assert_eq!(io.calls.load(Ordering::Acquire), 2);
        assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), before + 2);
        assert_eq!(product.close().await.first_error, Some(LibraryError::Media));
    }
    *h.server.probe.fault.lock().unwrap() = None;
    let product = h.product().await;
    let media = selected(&product, &item, &file).await;
    let before = h.server.probe.tickets.load(Ordering::Acquire);
    h.server.probe.revoke_tickets();
    h.server
        .probe
        .denied_controls
        .store(true, Ordering::Release);
    assert_eq!(read(&media, 0, 11).await.err(), Some(MediaError::Io));
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), before + 1);
    assert_eq!(h.io.calls.load(Ordering::Acquire), 1);
    assert_eq!(product.close().await.first_error, Some(LibraryError::Media));
    h.close().await;
}

#[tokio::test]
async fn cancelling_playback_drains_its_range_and_keeps_the_sibling_readable() {
    use futures::StreamExt;
    use trove_ffi::{BackendEvent, BackendReport, MediaCloseResult, MediaCommand, PlaybackIntent};

    let h = Harness::open().await;
    let file = h.import(1024, 9).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let playing = selected(&product, &item, &file).await;
    let sibling = selected(&product, &item, &file).await;
    let session = playing.media();
    // Exercise the typed playback protocol with a real authenticated Range read.
    let mut requests = session.attach_backend().unwrap();
    session.command(MediaCommand::Play).unwrap();
    let play = requests.next().await.unwrap().unwrap();
    assert_eq!(play.target.intent, PlaybackIntent::Playing);
    let gate = h.io.pause();
    let pending = session
        .read_at(play.generation, 0, 101, WorkPriority::Visible)
        .unwrap();
    gate.entered().await;
    playing.begin_close();
    gate.cancelled().await;
    let close = requests.next().await.unwrap().unwrap();
    assert_eq!(close.target.intent, PlaybackIntent::Closed);
    session
        .report_backend(BackendReport {
            sequence: close.sequence,
            generation: close.generation,
            event: BackendEvent::Closed {
                result: MediaCloseResult::default(),
            },
        })
        .unwrap();
    let mut closing = Box::pin(playing.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(session.snapshot().budget.in_flight > 0);
    assert_eq!(h.io.joined.load(Ordering::Acquire), 1);
    // The active callback owns its gate. Let only future requests through.
    h.io.gate.lock().unwrap().take();
    assert_eq!(read(&sibling, 64, 8).await.unwrap(), pattern(64, 8, 9));
    assert!(poll!(closing.as_mut()).is_pending());
    gate.release.cancel();
    tokio::time::timeout(WAIT, closing).await.unwrap().unwrap();
    assert!(gate.settled.is_cancelled());
    assert_eq!(pending.wait().await.err(), Some(MediaError::Cancelled));
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    assert_eq!(read(&sibling, 0, 64).await.unwrap(), pattern(0, 64, 9));
    drained(&product.close().await);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    h.close().await;
}

#[tokio::test]
async fn detached_read_and_close_observers_keep_real_body_drain_and_budget_owned() {
    let h = Harness::open().await;
    let file = h.import(1024, 4).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let media = selected(&product, &item, &file).await;
    let session = media.media();
    let gate = h.io.pause();
    let task = session
        .read_at(session.snapshot().generation, 0, 101, WorkPriority::Visible)
        .unwrap();
    gate.entered().await;
    let mut read = Box::pin(task.wait());
    assert!(poll!(read.as_mut()).is_pending());
    drop(read); // Cancels the observer; the source callback is still alive.
    drop(task);
    let mut closing = Box::pin(product.close());
    assert!(poll!(closing.as_mut()).is_pending());
    drop(closing);
    gate.cancelled().await; // Actual TCP driver joined, callback cleanup still pending.
    assert_eq!(h.io.pending.load(Ordering::Acquire), 1);
    assert_eq!(h.io.joined.load(Ordering::Acquire), 1);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    assert!(session.snapshot().budget.in_flight > 0);
    assert!(session.snapshot().budget.resources > 0);
    assert!(!product.snapshot().closed);
    gate.release.cancel();
    let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
    drained(&report);
    assert_eq!(product.close().await, report);
    assert!(gate.settled.is_cancelled());
    assert_eq!(session.snapshot().budget.in_flight, 0);
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    assert_eq!(h.io.close_pending.load(Ordering::Acquire), 0);
    assert!(!h.client.lifetime().is_cancelled());
    h.close().await;
}

#[tokio::test]
async fn http_first_failure_survives_body_abort_and_independent_cleanup_error() {
    let h = Harness::open().await;
    let file = h.import(1024, 4).await;
    let item = h.add(file.clone()).await;
    for (fault, expected, media_error) in [
        (
            Fault::Status(412),
            LibraryError::VersionChanged,
            MediaError::SourceChanged,
        ),
        (Fault::Etag, LibraryError::Integrity, MediaError::Integrity),
    ] {
        let io = Arc::new(RangeIo::new());
        let product = TroveLibrary::from_client(&h.client, WORKSPACE.into(), io.clone())
            .await
            .unwrap();
        let media = selected(&product, &item, &file).await;
        *h.server.probe.fault.lock().unwrap() = Some(fault);
        *io.cleanup_fault.lock().unwrap() = Some(LibraryRangeIoError::Io);
        let gate = io.pause();
        let session = media.media();
        let task = session
            .read_at(session.snapshot().generation, 0, 101, WorkPriority::Visible)
            .unwrap();
        gate.entered().await;
        product.begin_close();
        gate.cancelled().await;
        assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
        gate.release.cancel();
        drop(task);
        let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
        assert_eq!(report.first_error, Some(expected));
        assert_eq!(report.cleanup_errors, vec![LibraryError::Media]);
        let media_report = session.close().await.unwrap();
        assert_eq!(media_report.first_error, Some(media_error));
        assert_eq!(media_report.cleanup_errors, vec![MediaError::Io]);
        assert_eq!(media_report.omitted_cleanup_errors, 0);
        assert_eq!(session.close().await.unwrap(), media_report);
        assert_eq!(media.close().await, Err(expected));
        assert_eq!(session.snapshot().close_result, Some(media_report));
        assert!(report.client_local_drained);
        assert_eq!(report, product.close().await);
        assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    }
    h.close().await;
}

#[tokio::test]
async fn accepted_open_read_is_awaited_after_detach_before_shared_io_and_client_close() {
    let h = Harness::open().await;
    let file = h.import(1024, 3).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let gate = h.server.probe.pause("/OpenRead");
    let mut opening = Box::pin(product.open_item(item, file.hash, file.size));
    assert!(poll!(opening.as_mut()).is_pending());
    gate.entered().await;
    drop(opening);
    let mut closing = Box::pin(product.close());
    assert!(poll!(closing.as_mut()).is_pending());
    drop(closing);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    assert!(h.server.probe.active_controls.load(Ordering::Acquire) > 0);
    assert!(!gate.settled.is_cancelled());
    gate.release.cancel();
    let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
    drained(&report);
    assert!(gate.settled.is_cancelled());
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), 1);
    assert_eq!(h.io.calls.load(Ordering::Acquire), 0);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    h.close().await;
}

#[tokio::test]
async fn cancelled_renewal_keeps_the_client_future_and_media_reservation_until_completion() {
    let h = Harness::open().await;
    let file = h.import(1024, 6).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let media = selected(&product, &item, &file).await;
    h.server.probe.revoke_tickets();
    let gate = h.server.probe.pause("/OpenRead");
    let session = media.media();
    let task = session
        .read_at(session.snapshot().generation, 0, 101, WorkPriority::Visible)
        .unwrap();
    gate.entered().await;
    drop(task);
    let mut closing = Box::pin(product.close());
    assert!(poll!(closing.as_mut()).is_pending());
    drop(closing);
    assert_eq!(h.io.pending.load(Ordering::Acquire), 0); // The actual 403 response has drained.
    assert_eq!(h.io.joined.load(Ordering::Acquire), 1);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    assert!(session.snapshot().budget.in_flight > 0);
    assert!(!gate.settled.is_cancelled());
    gate.release.cancel();
    let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
    drained(&report);
    assert!(gate.settled.is_cancelled());
    assert_eq!(h.io.calls.load(Ordering::Acquire), 1); // Cancellation prevents a retry GET.
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), 2);
    assert_eq!(session.snapshot().budget.in_flight, 0);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    h.close().await;
}

#[tokio::test]
async fn detached_constructor_closes_its_late_runtime_and_io_without_closing_parent() {
    let h = Harness::open().await;
    let gate = h.server.probe.pause("/Children");
    let mut opening = Box::pin(TroveLibrary::from_client(
        &h.client,
        WORKSPACE.into(),
        h.io.clone(),
    ));
    assert!(poll!(opening.as_mut()).is_pending());
    gate.entered().await;
    drop(opening);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 0);
    gate.release.cancel();
    tokio::time::timeout(WAIT, async {
        while !h.io.closed.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(gate.settled.is_cancelled());
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    assert!(!h.client.lifetime().is_cancelled());
    assert!(h.library.state().await.is_ok());
    h.close().await;
}

#[tokio::test]
async fn sole_io_close_failure_is_retained_and_client_still_drains() {
    let h = Harness::open().await;
    let product = h.product().await;
    *h.io.cleanup_fault.lock().unwrap() = Some(LibraryRangeIoError::Io);
    let report = product.close().await;
    assert_eq!(report.first_error, Some(LibraryError::Media));
    assert!(report.media_drained && report.client_local_drained);
    assert_eq!(report, product.close().await);
    assert_eq!(h.io.close_calls.load(Ordering::Acquire), 1);
    h.close().await;
}

#[tokio::test]
#[ignore = "central queue: real 60-second FileHttp ticket expiry, no clock or TTL override"]
async fn actual_server_time_expiry_403_renews_same_hash_after_item_changes() {
    let h = Harness::open().await;
    let file = h.import(4096, 1).await;
    let item = h.add(file.clone()).await;
    let product = h.product().await;
    let media = selected(&product, &item, &file).await;
    assert_eq!(read(&media, 0, 11).await.unwrap(), pattern(0, 11, 1));
    let next = h.import(4096, 2).await;
    h.replace(&item, next).await;
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(read(&media, 211, 11).await.unwrap(), pattern(211, 11, 1));
    assert_eq!(*h.server.probe.statuses.lock().unwrap(), [206, 403, 206]);
    assert_eq!(h.server.probe.tickets.load(Ordering::Acquire), 2);
    assert!(
        h.server
            .probe
            .range_hashes
            .lock()
            .unwrap()
            .iter()
            .all(|hash| hash == &file.hash)
    );
    drained(&product.close().await);
    h.close().await;
}
