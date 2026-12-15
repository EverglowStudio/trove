#![cfg(all(unix, feature = "library-example"))]

use futures::StreamExt;
use rust_runtime::BoxStream;
use std::{collections::BTreeSet, io::Cursor, time::Duration};
use trove_ffi::*;

async fn page(states: &mut BoxStream<'static, Result<LibraryView, LibraryError>>) -> LibraryView {
    loop {
        let view = states.next().await.expect("library stream ended").unwrap();
        assert_eq!(view.error, None);
        assert!(!view.closing);
        if !view.loading && !view.thumbnails.validation_pending {
            return view;
        }
    }
}

async fn browse(root: &str, create: bool) -> LibraryEntry {
    let library = TroveLibrary::open_example(root.into(), create)
        .await
        .unwrap();
    let mut states = library.states();
    let roots = page(&mut states).await;
    assert_eq!(roots.parent_item_id, None);
    assert_eq!(roots.entries.len(), 2);
    let folder = |name| {
        let entry = roots
            .entries
            .iter()
            .find(|e| e.display_name == name)
            .unwrap();
        assert_eq!(entry.kind, LibraryItemKind::Folder);
        Some(entry.item_id.clone())
    };
    library.show_directory(folder("Pages")).await.unwrap();
    let first = page(&mut states).await;
    assert_eq!(first.parent_item_id, folder("Pages"));
    assert_eq!(first.entries.len(), 64);
    assert!(first.has_more && !first.through.is_empty());
    library.next_page().await.unwrap();
    let last = page(&mut states).await;
    assert_eq!(last.parent_item_id, folder("Pages"));
    assert_eq!(last.entries.len(), 1);
    assert!(!last.has_more);
    let ids: BTreeSet<_> = first
        .entries
        .iter()
        .chain(&last.entries)
        .map(|e| &e.item_id)
        .collect();
    assert_eq!(ids.len(), 65);
    library.show_directory(folder("Pictures")).await.unwrap();
    let pictures = page(&mut states).await;
    assert_eq!(pictures.parent_item_id, folder("Pictures"));
    assert_eq!(pictures.entries.len(), 1);
    let entry = pictures.entries[0].clone();
    assert_eq!(entry.display_name, "Palette.png");

    let a = library.open_entry(entry.clone()).await.unwrap();
    let b = library.open_entry(entry.clone()).await.unwrap();
    let image = TroveImageSession::open(a.media()).unwrap();
    let mut images = image.states();
    assert_eq!(
        images.next().await.unwrap().unwrap().phase,
        ImagePhase::Probing
    );
    let header = image.probe().await.unwrap().header.unwrap();
    assert_eq!(header.format, ImageFormat::Png);
    assert_eq!((header.stored_width, header.stored_height), (2, 2));
    image.close().await.unwrap();
    let closed = images.next().await.unwrap().unwrap();
    assert!(closed.close_complete && closed.close_error.is_none());
    assert!(images.next().await.is_none());
    a.close().await.unwrap();

    let media = b.media();
    let state = media.snapshot();
    let input = media
        .reserve_resource(
            state.generation,
            ResourceKind::Compressed,
            2 * state.source.size,
            WorkPriority::Visible,
        )
        .unwrap();
    let task = media
        .read_at(
            state.generation,
            0,
            state.source.size.try_into().unwrap(),
            WorkPriority::Visible,
        )
        .unwrap();
    let buffer = task.wait().await.unwrap();
    let mut bytes = vec![0; buffer.length() as usize];
    buffer.copy_into(&mut bytes).unwrap();
    #[cfg(feature = "owned-byte-bindings")]
    assert_eq!(buffer.copy_bytes().unwrap(), bytes);
    let mut decoder = png::Decoder::new(Cursor::new(bytes)).read_info().unwrap();
    let mut pixels = [0; 12];
    let frame = decoder.next_frame(&mut pixels).unwrap();
    assert_eq!(
        (frame.width, frame.height, frame.color_type),
        (2, 2, png::ColorType::Rgb)
    );
    assert_eq!(pixels, [255, 0, 0, 0, 255, 0, 0, 0, 255, 255, 255, 0]);
    drop(decoder);
    library.show_directory(None).await.unwrap();
    assert_eq!(page(&mut states).await.entries, roots.entries);
    assert!(matches!(
        library.open_entry(entry.clone()).await,
        Err(LibraryError::VersionChanged)
    ));
    let cancelled = input.cancellation().unwrap();
    library.begin_close();
    cancelled.cancelled().await;
    assert!(input.ensure_current().is_err());
    assert!(input.finish().is_err());
    let draining = media.snapshot().budget;
    assert_eq!(draining.in_flight, 0);
    assert!(draining.compressed_bytes >= state.source.size * 2);
    let mut destination = vec![0; buffer.length() as usize];
    assert!(buffer.copy_into(&mut destination).is_err());
    assert!(destination.iter().all(|byte| *byte == 0));
    #[cfg(feature = "owned-byte-bindings")]
    assert!(buffer.copy_bytes().is_err());
    drop(buffer);
    drop(input);
    let report = library.close().await;
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    assert!(report.client_cleanup_acknowledged);
    assert_eq!(report.host_closed, Some(true));
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert_eq!(report, library.close().await);
    assert!(states.next().await.unwrap().unwrap().closed);
    assert!(states.next().await.is_none());
    assert_eq!(media.snapshot().phase, MediaPhase::Closed);
    assert_eq!(media.snapshot().budget.resources, 0);
    b.close().await.unwrap();
    entry
}

#[tokio::test]
async fn two_previews_share_a_persisted_file_and_drain_independently() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("library");
        let root = path.to_str().unwrap();
        assert!(
            TroveLibrary::open_example(root.into(), false)
                .await
                .is_err()
        );
        assert!(!path.exists());
        let entry = browse(root, true).await;
        assert!(TroveLibrary::open_example(root.into(), true).await.is_err());
        assert_eq!(entry, browse(root, false).await);
    })
    .await
    .expect("example did not drain");
}
