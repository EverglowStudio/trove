//! Real fixture consumption at the new FFI boundary, not archive/pixel simulation.
#![cfg(unix)]

use std::{path::PathBuf, time::Duration};
use trove_ffi::{
    ComicDirection, ComicFormat, ComicMode, ComicTurn, ImagePhase, TroveComicSession,
    TroveImageSession, TroveMediaSession,
};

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
    let first = comic.index_page(None, 2).unwrap();
    assert_eq!(
        first
            .pages
            .iter()
            .map(|page| page.name.as_str())
            .collect::<Vec<_>>(),
        ["page-1.png", "page-2.jpg"]
    );
    let second = comic.index_page(first.next, 2).unwrap();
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
    assert_eq!(comic.set_strip_window(0, 2).unwrap().visible, [0, 1]);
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
    assert!(
        tokio::time::timeout(Duration::from_millis(100), comic.close())
            .await
            .is_err()
    );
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
