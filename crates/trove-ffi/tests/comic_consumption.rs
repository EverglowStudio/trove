//! Real fixture consumption at the new FFI boundary, not archive/pixel simulation.
#![cfg(unix)]

use futures::StreamExt;
use std::{path::PathBuf, sync::Arc, time::Duration};
use trove_ffi::*;

fn fixture() -> String {
    PathBuf::from(
        std::env::var_os("TROVE_MEDIA_CORPUS").expect("original media fixture corpus is required"),
    )
    .join("comic/pages.cbz")
    .to_str()
    .expect("fixture path must be UTF-8")
    .to_owned()
}

#[tokio::test]
#[ignore = "central queue: requires original media fixture corpus"]
async fn real_cbz_typed_navigation_page_image_and_drain() {
    let media = TroveMediaSession::open_file(fixture()).await.unwrap();
    let comic = TroveComicSession::open(media.clone(), ComicFormat::Zip)
        .await
        .unwrap();
    let first = comic.index_page(None, Some(2)).unwrap();
    assert_eq!(
        first
            .pages
            .iter()
            .map(|page| page.name.as_str())
            .collect::<Vec<_>>(),
        ["page-1.png", "page-2.jpg"]
    );
    let second = comic.index_page(first.next, Some(2)).unwrap();
    assert_eq!(
        second
            .pages
            .iter()
            .map(|page| page.name.as_str())
            .collect::<Vec<_>>(),
        ["page-3-broken.png", "page-10.png"]
    );
    assert!(second.next.is_none());
    let spread = comic
        .set_layout(ComicMode::DoublePage, ComicDirection::RightToLeft)
        .unwrap();
    assert_eq!(spread.visible, [1, 0]);
    assert_eq!(comic.turn(ComicTurn::Forward).unwrap().visible, [3, 2]);
    assert_eq!(comic.turn(ComicTurn::Backward).unwrap().visible, [1, 0]);
    comic
        .set_layout(ComicMode::VerticalStrip, ComicDirection::LeftToRight)
        .unwrap();
    assert_eq!(
        comic.measure_strip(0.0, 100.0, 200.0).unwrap().visible,
        [0, 1]
    );
    let page = comic.open_page(0).await.unwrap();
    assert_eq!(page.generation(), comic.snapshot().generation);
    let page_media = page.media();
    assert!(page_media.snapshot().capabilities.is_none());
    let image = TroveImageSession::open(page_media.clone()).unwrap();
    let state = image.probe().await.unwrap();
    assert_eq!(state.phase, ImagePhase::AwaitingMetadata);
    assert!(
        state.metadata.is_none(),
        "header/index success is not decoded pixels"
    );
    assert!(
        page_media.snapshot().capabilities.is_none(),
        "the image path never attaches a video backend"
    );
    image.close().await.unwrap();
    assert_eq!(
        page_media.close().await.unwrap(),
        trove_ffi::MediaCloseResult::default()
    );
    drop(image);
    drop(page_media);
    drop(page);
    tokio::time::timeout(Duration::from_secs(5), comic.close())
        .await
        .unwrap()
        .unwrap();
    assert!(comic.snapshot().closed);
    assert_eq!(media.snapshot().budget.resources, 0);
    assert_eq!(media.snapshot().budget.compressed_bytes, 0);
    assert_eq!(media.snapshot().budget.in_flight, 0);
}

#[tokio::test]
#[ignore = "central queue: requires original media fixture corpus"]
async fn close_waits_for_real_page_source_release_through_ffi() {
    let media = TroveMediaSession::open_file(fixture()).await.unwrap();
    let comic = TroveComicSession::open(media.clone(), ComicFormat::Zip)
        .await
        .unwrap();
    let page = comic.open_page(0).await.unwrap();
    let page_media = page.media();
    assert!(futures::poll!(Box::pin(comic.close())).is_pending());
    assert!(media.snapshot().budget.resources > 0);
    assert_eq!(
        page_media.close().await.unwrap(),
        trove_ffi::MediaCloseResult::default()
    );
    drop(page_media);
    drop(page);
    tokio::time::timeout(Duration::from_secs(5), comic.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(media.snapshot().budget.resources, 0);
}

// Synthetic fixture. The ZIP stores pages 10 through 1 in reverse order. Each
// GIF has two 1x1 black/white frames at 100 ms. Page 10 has a 4096² logical screen.
// These contracts test Rust planning and actual byte owners, not platform drawing.
async fn open_book() -> (
    tempfile::TempDir,
    Arc<TroveMediaSession>,
    Arc<TroveComicSession>,
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("story.CBZ");
    std::fs::write(&path, include_bytes!("fixtures/reader.cbz")).unwrap();
    let media = TroveMediaSession::open_file(path.to_str().unwrap().to_owned())
        .await
        .unwrap();
    let hint = MediaFileHint {
        name: "story.CBZ".into(),
        media_type: None,
        platform_kind: None,
    };
    let MediaSelectionKind::Comic { format } = media.select_reader(hint, None).await.unwrap()
    else {
        panic!("archive selection must precede decoder attachment");
    };
    let book = TroveComicSession::open(media.clone(), format)
        .await
        .unwrap();
    (dir, media, book)
}

#[tokio::test]
async fn reader_owns_cursors_direction_window_invalidation_and_drain() {
    let (_dir, media, book) = open_book().await;
    let mut states = book.states();
    let initial = states.next().await.unwrap().unwrap();
    assert_eq!(initial.visible, [0]);
    assert_eq!(initial.left_turn, ComicTurn::Backward);
    assert!(initial.can_turn_forward && !initial.can_turn_backward);
    let first = book.index_page(None, None).unwrap();
    assert_eq!(first.first, 0);
    assert!(first.previous.is_none());
    assert_eq!(first.pages.len(), 8);
    let second = book.index_page(first.next, None).unwrap();
    assert_eq!(second.first, 8);
    assert!(second.next.is_none());
    assert_eq!(second.pages[1].name, "page-10.gif");
    let previous = book.index_page(second.previous, None).unwrap();
    assert_eq!(previous.first, 0);
    assert_eq!(previous.pages[0].name, "page-1.gif");
    let mut foreign = previous.next.unwrap();
    foreign.archive_key.push('x');
    assert!(matches!(
        book.index_page(Some(foreign), None),
        Err(ComicError::InvalidInput)
    ));

    let spread = book
        .set_layout(ComicMode::DoublePage, ComicDirection::RightToLeft)
        .unwrap();
    assert_eq!(spread.visible, [1, 0]);
    let old = book.open_page(0).await.unwrap();
    assert_eq!(old.generation(), spread.generation);
    let next = book.turn(spread.left_turn).unwrap();
    assert_eq!(next.visible, [3, 2]);
    assert_eq!(next.prefetch, [4, 5]);
    let stale = old.media().read_at(1, 0, 6, WorkPriority::Visible).unwrap();
    assert!(matches!(stale.wait().await, Err(MediaError::Stale)));
    assert_eq!(
        old.media().close().await.unwrap(),
        MediaCloseResult::default()
    );
    assert_eq!(book.turn(next.right_turn).unwrap().visible, [1, 0]);
    book.set_layout(ComicMode::VerticalStrip, ComicDirection::LeftToRight)
        .unwrap();
    let strip = book.measure_strip(-10.0, 100.0, 100.0).unwrap();
    assert_eq!(strip.visible, [0]);
    let strip = book.measure_strip(125.0, 100.0, 100.0).unwrap();
    assert_eq!(strip.visible, [1, 2]);
    assert_eq!(
        book.measure_strip(150.0, 100.0, 100.0).unwrap().generation,
        strip.generation
    );
    assert_eq!(
        book.measure_strip(125.0, 100.0, 500.0).unwrap().visible,
        [1, 2, 3]
    );
    assert!(matches!(
        book.measure_strip(f64::NAN, 1.0, 1.0),
        Err(ComicError::InvalidInput)
    ));
    let end = book.measure_strip(1_200.0, 100.0, 100.0).unwrap();
    assert_eq!(end.visible, [9]);
    assert!(!end.can_turn_forward && end.can_turn_backward);
    assert_eq!(
        states.next().await.unwrap().unwrap().generation,
        end.generation
    );
    let page = book.open_page(9).await.unwrap();
    let image = TroveImageSession::open(page.media()).unwrap();
    let state = image.probe().await.unwrap();
    assert_eq!(state.phase, ImagePhase::DerivativeRequired);
    // The large GIF can zoom a bounded preview without decoding an animation.
    assert!(state.can_adjust_view && !state.can_animate);
    for (zoom, origin, side) in [(1.0, 0, 4096), (2.0, 1024, 2048)] {
        let view = image
            .set_view(ImageViewport {
                width: 320,
                height: 320,
                zoom,
                center_x: 0.5,
                center_y: 0.5,
            })
            .unwrap();
        assert!(view.can_adjust_view && !view.can_animate);
        let preview = image
            .preview_request(ImageMetadata {
                width: 4096,
                height: 4096,
                frame_count: 2,
                loop_count: None,
            })
            .unwrap();
        assert_eq!(preview.frame_index, 0);
        assert_eq!((preview.output_width, preview.output_height), (320, 320));
        let region = preview.region;
        assert_eq!((region.x, region.y), (origin, origin));
        assert_eq!((region.width, region.height), (side, side));
        assert!(!image.advance(100_000).unwrap());
    }
    assert!(image.reserve_input().unwrap().is_none());
    assert!(image.next_frame().unwrap().is_none());
    assert_eq!(page.media().snapshot().budget.resources, 0);
    let close = book.close();
    futures::pin_mut!(close);
    assert!(futures::poll!(&mut close).is_pending());
    assert!(media.snapshot().budget.compressed_bytes > 0);
    let terminal = states.next().await.unwrap().unwrap();
    assert!(terminal.closed && !terminal.can_turn_forward && !terminal.can_turn_backward);
    assert!(states.next().await.is_none());
    assert!(matches!(book.open_page(0).await, Err(ComicError::Closed)));
    image.close().await.unwrap();
    close.await.unwrap();
    assert_eq!(media.snapshot().budget.resources, 0);
    assert_eq!(media.snapshot().budget.compressed_bytes, 0);
}

#[tokio::test]
async fn stale_animation_work_cannot_fail_a_new_view_or_escape_close_accounting() {
    let (_dir, media, book) = open_book().await;
    let page = book.open_page(0).await.unwrap();
    let source = page.media();
    let hint = MediaFileHint {
        name: "misleading.mp4".into(),
        media_type: Some("video/mp4".into()),
        platform_kind: None,
    };
    assert_eq!(
        source.select_reader(hint, None).await.unwrap(),
        MediaSelectionKind::Image
    );
    let image = TroveImageSession::open(source.clone()).unwrap();
    assert!(!image.advance(0).unwrap());
    let state = image.probe().await.unwrap();
    let header = state.header.unwrap();
    assert_eq!(header.format, ImageFormat::Gif);
    let input = image.reserve_input().unwrap().unwrap();
    let length = u32::try_from(state.source.size).unwrap();
    let mut encoded = vec![0; length as usize];
    source
        .read_at(state.source_generation, 0, length, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .copy_into(&mut encoded)
        .unwrap();
    assert_eq!(&encoded[..6], b"GIF89a");
    input.finish().unwrap();
    image
        .configure(ImageMetadata {
            width: header.stored_width,
            height: header.stored_height,
            frame_count: 2,
            loop_count: Some(1),
        })
        .unwrap();
    let mut view = ImageViewport {
        width: 10,
        height: 10,
        zoom: 1.0,
        center_x: 0.5,
        center_y: 0.5,
    };
    let initial = image.set_view(view.clone()).unwrap();
    assert!(initial.can_animate && initial.can_adjust_view);
    image.set_animating(true).unwrap();
    let frame = image.next_frame().unwrap().unwrap();
    let request = frame.request().unwrap();
    assert_eq!(request.generation, initial.generation);
    assert_eq!(request.frame_index, 0);
    assert!(!image.advance(1_000_000).unwrap(), "no submitted frame yet");
    let cancel = frame.cancellation().unwrap();
    let charged = frame.reserved_bytes().unwrap();
    view.zoom = 2.0;
    let new = image.set_view(view).unwrap();
    assert!(new.generation > initial.generation && cancel.is_cancelled());
    assert_eq!(frame.ensure_current(), Err(MediaError::Stale));
    assert!(!frame.failed(MediaError::Integrity).unwrap());
    assert_eq!(image.snapshot().error, None);
    assert_eq!(source.snapshot().budget.decoded_bytes, charged);
    drop(frame);
    assert_eq!(source.snapshot().budget.decoded_bytes, 0);

    let work = image.next_frame().unwrap().unwrap();
    assert_eq!(work.request().unwrap().generation, new.generation);
    assert!(work.failed(MediaError::Backend).unwrap());
    let failed = image.snapshot();
    assert_eq!(failed.phase, ImagePhase::Failed);
    assert!(!failed.can_animate && !failed.can_adjust_view);
    assert!(!image.advance(2_000_000).unwrap());
    let close = image.close();
    futures::pin_mut!(close);
    assert!(futures::poll!(&mut close).is_pending());
    drop(work);
    assert!(futures::poll!(&mut close).is_pending());
    drop(encoded);
    drop(input);
    assert_eq!(close.await, Err(MediaError::Backend));
    assert_eq!(image.close().await, Err(MediaError::Backend));
    assert_eq!(source.snapshot().budget.resources, 0);
    let replacement = book.open_page(1).await.unwrap().media();
    let next = TroveImageSession::open(replacement.clone()).unwrap();
    assert_eq!(
        next.probe().await.unwrap().phase,
        ImagePhase::AwaitingMetadata
    );
    assert_eq!(next.snapshot().error, None);
    next.close().await.unwrap();
    book.close().await.unwrap();
    assert_eq!(media.snapshot().budget.resources, 0);
}
