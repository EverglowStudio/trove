#![cfg(all(unix, not(target_os = "ios")))]
//! Real Library/SQLite/CAS and typed fault-control contracts. Only explicit
//! ignored tests below use real media derivation outputs; no peer fabricates a Ready value.

#[path = "library_preview_support/mod.rs"]
pub mod support;

use futures::{StreamExt, poll};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use support::*;
use trove_core::library::preview;
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef};
use trove_ffi::{
    LibraryEntry, LibraryError, LibraryThumbnailPhase as Phase, LibraryView, TroveLibrary,
    TroveLibraryThumbnail,
};

async fn view(product: &TroveLibrary, predicate: impl Fn(&LibraryView) -> bool) -> LibraryView {
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert!(!state.closed);
            if predicate(&state) {
                return state;
            }
        }
        panic!("Library ended before the required view");
    })
    .await
    .unwrap()
}

async fn settled(product: &TroveLibrary) -> LibraryView {
    view(product, |view| {
        !view.loading && !view.thumbnails.validation_pending && !view.thumbnails.closing
    })
    .await
}

fn visible(product: &TroveLibrary, page: &LibraryView, entries: Vec<LibraryEntry>) -> u64 {
    product
        .set_visible_thumbnails(page.revision, entries)
        .unwrap()
}

async fn controlled(
    h: &Harness,
    control: Arc<Control>,
) -> (Server, Arc<RangeIo>, Arc<TroveLibrary>) {
    let server = Server::start(
        &h.host,
        preview::register(h.router(), Arc::new(ControlService(control))),
    )
    .await;
    let io = Arc::new(RangeIo::default());
    let product = h.web(&server, io.clone()).await;
    (server, io, product)
}

#[tokio::test]
async fn complete_row_admission_is_atomic_and_local_unsupported_is_explicit() {
    let h = Harness::open().await;
    h.original().await;
    let product = h.local().await;
    let page = settled(&product).await;
    assert_eq!(
        page.thumbnails.max_rows as usize + 1,
        trove_ffi::LIBRARY_MAX_MEDIA
    );
    let original = page.entries[0].clone();
    let mut changed = original.clone();
    changed.file.as_mut().unwrap().media_type = "image/png".into();
    assert_eq!(
        product.set_visible_thumbnails(page.revision, vec![changed]),
        Err(LibraryError::VersionChanged)
    );
    changed = original.clone();
    changed.display_name = "stale display name".into();
    assert_eq!(
        product.set_visible_thumbnails(page.revision, vec![changed]),
        Err(LibraryError::VersionChanged)
    );
    assert_eq!(
        product.set_visible_thumbnails(page.revision, vec![original.clone(); 2]),
        Err(LibraryError::InvalidInput)
    );
    assert_eq!(
        product.set_visible_thumbnails(
            page.revision,
            vec![original.clone(); page.thumbnails.max_rows as usize + 1]
        ),
        Err(LibraryError::InvalidInput)
    );
    assert_eq!(
        product.set_visible_thumbnails(page.revision + 1, vec![original.clone(); 2]),
        Err(LibraryError::InvalidInput)
    );
    assert_eq!(
        product.set_visible_thumbnails(page.revision + 1, vec![original.clone()]),
        Err(LibraryError::VersionChanged)
    );
    assert!(product.snapshot().thumbnails.rows.is_empty());
    let epoch = visible(&product, &page, vec![original]);
    assert_eq!(
        product.thumbnail(epoch, 0).err(),
        Some(LibraryError::NotReady)
    );
    view(&product, |v| {
        v.thumbnails
            .rows
            .first()
            .is_some_and(|r| r.phase == Phase::Failed)
    })
    .await;
    assert_eq!(
        product.snapshot().thumbnails.rows[0].error,
        Some(LibraryError::Unsupported)
    );
    let closed = product.close_thumbnails().await;
    assert_eq!(closed.first_error, Some(LibraryError::Unsupported));
    assert!(closed.cleanup_errors.is_empty() && closed.operation_settled && closed.media_drained);
    assert_eq!(product.close_thumbnails().await, closed);
    assert_eq!(product.close().await.first_error, closed.first_error);
    h.close().await;
}

#[tokio::test]
async fn empty_window_before_accepted_is_owned_even_when_close_observer_detaches() {
    let h = Harness::open().await;
    h.original().await;
    let control = Arc::new(Control::default());
    let (server, io, product) = controlled(&h, control.clone()).await;
    let page = settled(&product).await;
    visible(&product, &page, page.entries.clone());
    reached(&control.started).await;
    product
        .set_visible_thumbnails(u64::MAX, Vec::new())
        .unwrap();
    let observed = product.clone();
    let mut close = tokio::spawn(async move { observed.close_thumbnails().await });
    assert!(poll!(&mut close).is_pending());
    assert_eq!(control.cancel_calls.load(Ordering::Acquire), 0);
    close.abort();
    assert!(close.await.unwrap_err().is_cancelled());
    assert_eq!(
        product.set_visible_thumbnails(page.revision + 1, page.entries.clone()),
        Err(LibraryError::Busy)
    );
    assert_eq!(
        product.set_visible_thumbnails(page.revision, page.entries),
        Err(LibraryError::Busy)
    );
    control.accept.cancel();
    reached(&control.cancelled).await;
    let mut close = Box::pin(product.close_thumbnails());
    assert!(poll!(&mut close).is_pending());
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    control.drain.cancel();
    let report = tokio::time::timeout(WAIT, close).await.unwrap();
    assert!(report.operation_settled && report.media_drained);
    assert_eq!(report.first_error, None);
    assert_eq!(control.cancel_calls.load(Ordering::Acquire), 1);
    assert_eq!(product.close_thumbnails().await, report);
    assert_eq!(product.close().await.first_error, None);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn foreground_open_keeps_polling_thumbnail_control_until_real_settlement() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control::default());
    let (server, _, product) = controlled(&h, control.clone()).await;
    let page = settled(&product).await;
    visible(&product, &page, page.entries.clone());
    reached(&control.started).await;
    let foreground = product.clone();
    let mut open =
        tokio::spawn(async move { foreground.open_item(item, file.hash, file.size).await });
    view(&product, |v| v.thumbnails.rows[0].phase == Phase::Yielded).await;
    assert!(poll!(&mut open).is_pending());
    control.accept.cancel();
    reached(&control.cancelled).await;
    assert!(poll!(&mut open).is_pending());
    // Retract demand before releasing the controlled operation, so the fixture
    // observes one handoff, not a second requested thumbnail preparation.
    product.set_visible_thumbnails(0, Vec::new()).unwrap();
    control.drain.cancel();
    let media = tokio::time::timeout(WAIT, open)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(control.settled.is_cancelled());
    assert_eq!(control.cancel_calls.load(Ordering::Acquire), 1);
    media.close().await.unwrap();
    assert_eq!(product.close().await.first_error, None);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn unconfirmed_thumbnail_cleanup_is_retained_once_and_blocks_new_foreground() {
    let h = Harness::open().await;
    let (item, file) = h.original().await;
    let control = Arc::new(Control {
        hold_eof: true,
        fail_eof: true,
        cancel_not_found: true,
        ..Control::default()
    });
    control.accept.cancel();
    let (server, _, product) = controlled(&h, control.clone()).await;
    let page = settled(&product).await;
    visible(&product, &page, page.entries.clone());
    reached(&control.accepted).await;
    product.set_visible_thumbnails(0, Vec::new()).unwrap();
    reached(&control.cancelled).await;
    control.drain.cancel();
    reached(&control.eof_waiting).await;
    let mut closed = Box::pin(product.close_thumbnails());
    assert!(poll!(&mut closed).is_pending());
    control.eof.cancel();
    let report = tokio::time::timeout(WAIT, closed).await.unwrap();
    assert!(!report.operation_settled);
    assert_eq!(
        report.cleanup_errors,
        [LibraryError::NotFound, LibraryError::Unavailable]
    );
    assert_eq!(
        product.open_item(item, file.hash, file.size).await.err(),
        Some(LibraryError::Unavailable)
    );
    let parent = product.close().await;
    assert_eq!(parent.first_error, report.first_error);
    assert_eq!(parent.cleanup_errors, report.cleanup_errors);
    assert_eq!(product.close_thumbnails().await, report);
    server.close().await;
    h.close().await;
}

#[tokio::test]
async fn host_busy_has_no_automatic_retry_and_explicit_same_window_starts_one_new_attempt() {
    let h = Harness::open().await;
    let (item, _) = h.original().await;
    let control = Arc::new(Control::default());
    *control.failure.lock().unwrap() = Some(preview::PreviewFailure {
        primary: preview::PreviewFailureCode::Busy,
        cleanup: Vec::new(),
    });
    control.accept.cancel();
    control.drain.cancel();
    let (server, _, product) = controlled(&h, control.clone()).await;
    let page = settled(&product).await;
    let epoch = visible(&product, &page, page.entries.clone());
    view(&product, |v| {
        v.thumbnails.rows[0].error == Some(LibraryError::Busy)
    })
    .await;
    let operation = control.operation.lock().unwrap().clone().unwrap();
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(item),
                title: "renamed without retry".into(),
            }],
        )
        .await
        .unwrap();
    let renamed = view(&product, |v| {
        !v.loading
            && !v.thumbnails.validation_pending
            && v.entries[0].display_name == "renamed without retry"
    })
    .await;
    assert_eq!(control.operation.lock().unwrap().as_ref(), Some(&operation));
    assert_eq!(renamed.thumbnails.rows[0].error, Some(LibraryError::Busy));
    assert_eq!(visible(&product, &renamed, renamed.entries.clone()), epoch);
    view(&product, |v| {
        v.thumbnails.rows[0].error == Some(LibraryError::Busy)
    })
    .await;
    assert_ne!(control.operation.lock().unwrap().as_ref(), Some(&operation));
    let report = product.close().await;
    assert_eq!(report.first_error, Some(LibraryError::Busy));
    assert!(report.cleanup_errors.is_empty());
    server.close().await;
    h.close().await;
}

async fn directory(h: &Harness, file: &ItemFile, count: usize) -> String {
    let mut changes = vec![ItemMutation::Create {
        temp_id: "folder".into(),
        kind: ItemContentKind::Metadata,
        types: vec![weft_core::items::DIRECTORY_TYPE.into()],
        title: "Folder".into(),
        properties: Default::default(),
        file: None,
    }];
    for index in 0..count {
        let name = format!("source-{index:03}");
        changes.push(ItemMutation::Create {
            temp_id: name.clone(),
            kind: ItemContentKind::File,
            types: Vec::new(),
            title: name.clone(),
            properties: Default::default(),
            file: Some(file.clone()),
        });
        changes.push(ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: format!("edge-{index}"),
            parent: ItemRef::Temp("folder".into()),
            child: ItemRef::Temp(name.clone()),
            name,
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    h.library
        .apply(uuid::Uuid::now_v7().to_string(), None, changes)
        .await
        .unwrap()
        .created_items["folder"]
        .clone()
}

#[tokio::test]
async fn second_page_follows_its_entry_anchor_and_removed_anchor_never_jumps_to_first() {
    let h = Harness::open().await;
    let (_, file) = h.original().await;
    let folder = directory(&h, &file, 130).await;
    let product = h.local().await;
    product.show_directory(Some(folder.clone())).await.unwrap();
    product.next_page().await.unwrap();
    let page = settled(&product).await;
    assert_eq!(page.entries[0].display_name, "source-064");
    let anchor = page.entries[0].entry_id.clone().unwrap();
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::ReorderEdge {
                edge_id: anchor.clone(),
                order: ItemOrderTarget::Start,
            }],
        )
        .await
        .unwrap();
    let rebased = view(&product, |v| !v.loading && v.revision > page.revision).await;
    assert_eq!(rebased.entries[0].entry_id.as_ref(), Some(&anchor));
    assert_eq!(rebased.entries[1].display_name, "source-000");
    assert!(!rebased.through.is_empty());
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::Unlink { edge_id: anchor }],
        )
        .await
        .unwrap();
    let invalid = view(&product, |v| v.error == Some(LibraryError::VersionChanged)).await;
    assert!(
        invalid.through.is_empty() && !invalid.has_more && invalid.thumbnails.validation_pending
    );
    assert_eq!(product.next_page().await, Err(LibraryError::NotReady));
    assert_eq!(
        product.set_visible_thumbnails(invalid.revision, vec![invalid.entries[0].clone()]),
        Err(LibraryError::NotReady)
    );
    product.refresh().await.unwrap();
    assert_eq!(
        settled(&product).await.entries[0].display_name,
        "source-000"
    );
    assert_eq!(product.close().await.first_error, None);
    h.close().await;
}

#[tokio::test]
async fn root_that_gains_an_incoming_edge_is_an_explicit_missing_anchor() {
    let h = Harness::open().await;
    let (item, _) = h.original().await;
    let product = h.local().await;
    let page = settled(&product).await;
    assert_eq!(page.entries[0].item_id, item);
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "parent".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: "Parent".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("parent".into()),
                    child: ItemRef::Id(item.clone()),
                    name: "moved".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let invalid = view(&product, |v| v.error == Some(LibraryError::VersionChanged)).await;
    assert_eq!(invalid.entries[0].item_id, item);
    assert!(invalid.through.is_empty());
    product.refresh().await.unwrap();
    assert_eq!(settled(&product).await.entries[0].display_name, "Parent");
    assert_eq!(product.close().await.first_error, None);
    h.close().await;
}

async fn ready(product: &TroveLibrary, count: usize) -> LibraryView {
    tokio::time::timeout(Duration::from_secs(240), async {
        let mut states = product.states();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert!(!state.closed);
            for row in &state.thumbnails.rows {
                assert_ne!(row.phase, Phase::Failed, "{:?}", row.error);
            }
            if !state.loading
                && !state.thumbnails.validation_pending
                && state
                    .thumbnails
                    .rows
                    .iter()
                    .filter(|r| r.phase == Phase::Ready)
                    .count()
                    == count
            {
                return state;
            }
        }
        panic!("Library ended before actual thumbnails");
    })
    .await
    .unwrap()
}

async fn verify_png(h: &Harness, output: &TroveLibraryThumbnail, original: &ItemFile) {
    use sha2::{Digest, Sha256};
    use trove_ffi::{Representation, SourceIdentity, WorkPriority};
    let info = output.info();
    assert_eq!(info.file.media_type, "image/png");
    assert_eq!(
        info.representation,
        Representation::Preview {
            original: SourceIdentity::Cas {
                hash: original.hash.clone()
            }
        }
    );
    let media = output.media();
    let mut data = vec![0; info.file.size as usize];
    for offset in (0..info.file.size).step_by(weft_media::READ_BLOCK_BYTES) {
        let length = (info.file.size - offset).min(weft_media::READ_BLOCK_BYTES as u64) as u32;
        let read = media
            .read_at(
                media.snapshot().generation,
                offset,
                length,
                WorkPriority::Visible,
            )
            .unwrap();
        let start = offset as usize;
        read.wait()
            .await
            .unwrap()
            .copy_into(&mut data[start..start + length as usize])
            .unwrap();
    }
    let path = h
        .host
        .files()
        .files()
        .ready_path(&info.file.hash)
        .await
        .unwrap();
    assert_eq!(
        Sha256::digest(&data),
        Sha256::digest(std::fs::read(path).unwrap())
    );
    assert_eq!(&data[..8], b"\x89PNG\r\n\x1a\n");
    let width = u32::from_be_bytes(data[16..20].try_into().unwrap());
    let height = u32::from_be_bytes(data[20..24].try_into().unwrap());
    assert!((1..=1024).contains(&width) && (1..=1024).contains(&height));
}

#[tokio::test]
#[ignore = "central queue: actual Library derivation input and trusted media derivation worker/vips/vipsheader"]
async fn actual_second_page_thumbnail_reuses_same_output_and_full_source_guard_rejects_mime_change()
{
    let h = Harness::open().await;
    h.host.enable_image_preview(tools()).await.unwrap();
    let (_, file) = h
        .import_path(&env_path("WEFT_M13_IMAGE"), "image/tiff")
        .await;
    let folder = directory(&h, &file, 130).await;
    let product = h.local().await;
    product.show_directory(Some(folder)).await.unwrap();
    product.next_page().await.unwrap();
    let page = settled(&product).await;
    let source = page.entries[0].clone();
    let epoch = visible(&product, &page, vec![source.clone()]);
    let after = ready(&product, 1).await;
    assert_eq!(after.entries[0].entry_id, source.entry_id);
    let output = product.thumbnail(epoch, 0).unwrap();
    assert!(Arc::ptr_eq(&output, &product.thumbnail(epoch, 0).unwrap()));
    verify_png(&h, &output, &file).await;
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::SetEdgeName {
                edge_id: source.entry_id.clone().unwrap(),
                name: "renamed visible source".into(),
            }],
        )
        .await
        .unwrap();
    let renamed = view(&product, |v| {
        !v.loading
            && !v.thumbnails.validation_pending
            && v.entries[0].display_name == "renamed visible source"
    })
    .await;
    assert_eq!(
        visible(&product, &renamed, vec![renamed.entries[0].clone()]),
        epoch
    );
    assert!(Arc::ptr_eq(&output, &product.thumbnail(epoch, 0).unwrap()));
    assert_eq!(output.ensure_current(epoch), Ok(()));
    let mut changed = file.clone();
    changed.media_type = "image/x-tiff".into();
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(source.item_id),
                file: changed,
            }],
        )
        .await
        .unwrap();
    view(&product, |v| {
        v.thumbnails.rows[0].error == Some(LibraryError::VersionChanged)
    })
    .await;
    assert_eq!(
        output.ensure_current(epoch),
        Err(LibraryError::VersionChanged)
    );
    assert_eq!(product.close_thumbnails().await.first_error, None);
    let updated = settled(&product).await;
    let next_epoch = visible(&product, &updated, vec![updated.entries[0].clone()]);
    ready(&product, 1).await;
    let next = product.thumbnail(next_epoch, 0).unwrap();
    let published = h
        .library
        .children(None, String::new(), 128)
        .await
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| {
            entry
                .item
                .file
                .as_ref()
                .is_some_and(|f| f.hash == next.info().file.hash)
        })
        .unwrap();
    let mut changed_output = published.item.file.unwrap();
    changed_output.media_type = "image/x-published-change".into();
    h.library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(published.item.id),
                file: changed_output,
            }],
        )
        .await
        .unwrap();
    view(&product, |v| {
        v.thumbnails.rows[0].error == Some(LibraryError::VersionChanged)
    })
    .await;
    assert_eq!(
        next.ensure_current(next_epoch),
        Err(LibraryError::VersionChanged)
    );
    assert_eq!(product.close().await.first_error, None);
    h.close().await;
}

async fn image_idle(image: &trove_ffi::TroveLibraryImage) {
    tokio::time::timeout(WAIT, async {
        let mut states = image.states();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert_ne!(state.phase, trove_ffi::LibraryImagePhase::Failed);
            if !state.source_validation_pending
                && matches!(
                    state.phase,
                    trove_ffi::LibraryImagePhase::Selected
                        | trove_ffi::LibraryImagePhase::PreviewReady
                )
            {
                return;
            }
        }
        panic!("image owner ended before idle");
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "central queue: actual Library derivation input and trusted media derivation worker/vips/vipsheader"]
async fn actual_roi_yields_visible_tail_before_real_lease_drain_and_keeps_total_five_slots() {
    use trove_ffi::{ImageViewport, ResourceKind, WorkPriority};
    assert_eq!(trove_ffi::LIBRARY_MAX_MEDIA, 5);
    let h = Harness::open().await;
    h.host.enable_image_preview(tools()).await.unwrap();
    let (_, file) = h
        .import_path(&env_path("WEFT_M13_IMAGE"), "image/tiff")
        .await;
    let folder = directory(&h, &file, 4).await;
    let product = h.local().await;
    product.show_directory(Some(folder)).await.unwrap();
    let page = settled(&product).await;
    let source = &page.entries[0];
    h.host
        .files()
        .owner()
        .item_mark_local_ready(h.library.space(), source.item_id.clone())
        .await
        .unwrap();
    let original = product
        .open_item(source.item_id.clone(), file.hash.clone(), file.size)
        .await
        .unwrap();
    let image = product.select_image(original.clone()).unwrap();
    let mut viewport = ImageViewport {
        width: 1000,
        height: 1000,
        zoom: 4.0,
        center_x: 0.25,
        center_y: 0.5,
    };
    let first_view = image.set_view(viewport.clone()).unwrap().view_epoch;
    let visible_epoch = visible(&product, &page, page.entries.clone());
    ready(&product, 4).await;
    let outputs: Vec<_> = (0..4)
        .map(|i| product.thumbnail(visible_epoch, i).unwrap())
        .collect();
    image_idle(&image).await;
    let preview = tokio::time::timeout(Duration::from_secs(240), image.prepare_preview())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        original.media().snapshot().phase,
        trove_ffi::MediaPhase::Closed
    );
    ready(&product, 4).await;
    let tail = outputs[3].media();
    let tail_lease = tail
        .reserve_resource(
            tail.snapshot().generation,
            ResourceKind::Decoded,
            4,
            WorkPriority::Visible,
        )
        .unwrap();
    image_idle(&image).await;
    let owner = image.clone();
    let mut detail = tokio::spawn(async move { owner.detail(first_view).await });
    tokio::time::timeout(Duration::from_secs(240), async {
        let mut states = product.states();
        while let Some(v) = states.next().await {
            if v.unwrap().thumbnails.rows[3].phase == Phase::Yielded {
                return;
            }
        }
        panic!("foreground never yielded the tail");
    })
    .await
    .unwrap();
    assert_eq!(
        outputs[3].ensure_current(visible_epoch),
        Err(LibraryError::Cancelled)
    );
    assert!(poll!(&mut detail).is_pending());
    assert_eq!(tail.snapshot().phase, trove_ffi::MediaPhase::Closing);
    drop(tail_lease);
    let old_detail = tokio::time::timeout(WAIT, detail)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let three = ready(&product, 3).await;
    assert_eq!(three.thumbnails.rows[3].phase, Phase::Yielded);
    let old_media = old_detail.media();
    let old_lease = old_media
        .reserve_resource(
            old_media.snapshot().generation,
            ResourceKind::Decoded,
            4,
            WorkPriority::Visible,
        )
        .unwrap();
    let next_tail = outputs[2].media();
    let next_tail_lease = next_tail
        .reserve_resource(
            next_tail.snapshot().generation,
            ResourceKind::Decoded,
            4,
            WorkPriority::Visible,
        )
        .unwrap();
    image_idle(&image).await;
    viewport.center_x = 0.75;
    let second_view = image.set_view(viewport).unwrap().view_epoch;
    let owner = image.clone();
    let mut next_detail = tokio::spawn(async move { owner.detail(second_view).await });
    tokio::time::timeout(Duration::from_secs(240), async {
        let mut states = product.states();
        while let Some(v) = states.next().await {
            if v.unwrap().thumbnails.rows[2].phase == Phase::Yielded {
                return;
            }
        }
        panic!("replacement did not yield capacity while old detail drains");
    })
    .await
    .unwrap();
    assert!(poll!(&mut next_detail).is_pending());
    assert_eq!(
        outputs[2].ensure_current(visible_epoch),
        Err(LibraryError::Cancelled)
    );
    drop(next_tail_lease);
    let new_detail = tokio::time::timeout(WAIT, next_detail)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    ready(&product, 2).await;
    assert_eq!(old_media.snapshot().phase, trove_ffi::MediaPhase::Closing);
    drop(old_lease);
    old_detail.close().await.unwrap();
    ready(&product, 3).await;
    // Empty is synchronous even when a close observer is subsequently dropped.
    let retained = outputs[0].media();
    let lease = retained
        .reserve_resource(
            retained.snapshot().generation,
            ResourceKind::Decoded,
            4,
            WorkPriority::Visible,
        )
        .unwrap();
    product
        .set_visible_thumbnails(u64::MAX, Vec::new())
        .unwrap();
    assert_eq!(
        outputs[0].ensure_current(visible_epoch),
        Err(LibraryError::Cancelled)
    );
    let observed = product.clone();
    let mut close = tokio::spawn(async move { observed.close_thumbnails().await });
    assert!(poll!(&mut close).is_pending());
    close.abort();
    assert!(close.await.unwrap_err().is_cancelled());
    drop(lease);
    let closed = tokio::time::timeout(WAIT, product.close_thumbnails())
        .await
        .unwrap();
    assert!(closed.operation_settled && closed.media_drained && closed.cleanup_errors.is_empty());
    assert_eq!(closed.first_error, None);
    preview.close().await.unwrap();
    new_detail.close().await.unwrap();
    assert_eq!(image.owned_cancel_and_wait().await.first_error, None);
    assert_eq!(product.close().await.first_error, None);
    h.close().await;
}

#[tokio::test]
#[ignore = "central queue: actual Library derivation input and trusted media derivation worker/vips/vipsheader"]
async fn actual_remote_thumbnail_uses_typed_ready_and_one_shared_range_owner() {
    let h = Harness::open().await;
    h.host.enable_image_preview(tools()).await.unwrap();
    let (_, file) = h
        .import_path(&env_path("WEFT_M13_IMAGE"), "image/tiff")
        .await;
    let server = Server::start(&h.host, h.host.register_image_preview(h.router()).unwrap()).await;
    let io = Arc::new(RangeIo::default());
    let product = h.web(&server, io.clone()).await;
    let page = settled(&product).await;
    let source = page.entries[0].clone();
    let epoch = visible(&product, &page, vec![source.clone()]);
    let ready = ready(&product, 1).await;
    assert_eq!(ready.entries[0].item_id, source.item_id);
    let output = product.thumbnail(epoch, 0).unwrap();
    verify_png(&h, &output, &file).await;
    assert!(io.calls.load(Ordering::Acquire) > 0);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    assert!(Arc::ptr_eq(&output, &product.thumbnail(epoch, 0).unwrap()));
    product.set_visible_thumbnails(0, Vec::new()).unwrap();
    assert_eq!(output.ensure_current(epoch), Err(LibraryError::Cancelled));
    let report = product.close_thumbnails().await;
    assert!(report.operation_settled && report.media_drained && report.cleanup_errors.is_empty());
    assert_eq!(report.first_error, None);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 0);
    let closed = product.close().await;
    assert_eq!(closed.first_error, None);
    assert!(closed.media_drained && closed.client_local_drained);
    assert!(!closed.client_cleanup_acknowledged);
    assert_eq!(io.close_calls.load(Ordering::Acquire), 1);
    server.close().await;
    h.close().await;
}
