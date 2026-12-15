use super::{rows::*, window::Thumbnails, *};
use crate::library::{LibraryFile, LibraryItemKind};

pub(super) fn row(item: &str, edge: Option<&str>) -> LibraryEntry {
    LibraryEntry {
        item_id: item.into(),
        entry_id: edge.map(str::to_owned),
        display_name: item.into(),
        kind: LibraryItemKind::File,
        file: Some(LibraryFile {
            hash: "a".repeat(64),
            size: 19,
            media_type: "image/png".into(),
        }),
    }
}

#[test]
fn admission_keeps_parallel_entries_distinct_and_checks_the_complete_file() {
    let a = row("same-item", Some("first-entry"));
    let b = row("same-item", Some("second-entry"));
    assert_eq!(validate_entries(&[a.clone(), b.clone()]), Ok(()));
    assert_eq!(
        validate_entries(&[a.clone(), a.clone()]),
        Err(LibraryError::InvalidInput)
    );
    let mut changed = a.clone();
    changed.file.as_mut().unwrap().media_type = "image/tiff".into();
    assert!(!same_source(&a, &changed));
    assert!(!same_source(&a, &b));
    changed = a.clone();
    changed.kind = LibraryItemKind::Folder;
    assert_eq!(
        validate_entries(&[changed]),
        Err(LibraryError::InvalidInput)
    );
}

#[test]
fn identity_order_controls_epoch_while_metadata_refresh_keeps_the_owned_rows() {
    let a = row("a", None);
    let b = row("b", None);
    let mut window = Thumbnails::new(Default::default());
    let first = window.install(vec![a.clone(), b.clone()]).unwrap();
    let ids: Vec<_> = window.state().rows.iter().map(|row| row.id).collect();
    let mut renamed = a.clone();
    renamed.display_name = "new title".into();
    assert_eq!(window.install(vec![renamed.clone(), b.clone()]), Ok(first));
    assert_eq!(
        window
            .state()
            .rows
            .iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        ids
    );
    let second = window.install(vec![b, renamed]).unwrap();
    assert!(second > first);
    assert_eq!(
        window
            .state()
            .rows
            .iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        [ids[1], ids[0]]
    );
    window.withdraw();
    assert_eq!(window.install(vec![a.clone()]), Err(LibraryError::Busy));
    let old_done = window.done.clone();
    window.finish_close();
    let retained = old_done.completed().unwrap();
    assert!(retained.operation_settled && retained.media_drained);
    window.install(vec![a]).unwrap();
    assert_eq!(old_done.completed().as_ref(), Some(&retained));
    assert!(window.done.completed().is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn reap_retains_media_cleanup_once_in_the_window_and_parent() {
    use crate::library::runtime::close_tests::{Fixture, cleanup, report};
    use std::sync::{Arc, Mutex};
    for imported_first in [false, true] {
        let fixture = Fixture::open(None).await;
        let closed = fixture.close(report()).await;
        if imported_first {
            fixture
                .shared
                .media_failure(&fixture.media, Ok(closed.clone()));
        }
        let entry = row("close-item", None);
        let output = Arc::new(output::Output {
            media: fixture.media.clone(),
            parent: Arc::downgrade(&fixture.shared),
            row: 1,
            navigation: 0,
            source: entry.clone(),
            published_item: "published".into(),
            published_file: weft_core::items::ItemFile {
                hash: "b".repeat(64),
                size: 19,
                media_type: "image/png".into(),
            },
            sealed: Mutex::new(None),
        });
        {
            let mut state = fixture.shared.lock();
            state.thumbnails.install(vec![entry]).unwrap();
            let (task, _) = state.thumbnails.prepare().unwrap();
            assert!(
                state
                    .thumbnails
                    .prepared(task, Ok(Arc::new(TroveLibraryThumbnail { inner: output })))
            );
            state.thumbnails.withdraw();
        }
        control::reap(&fixture.shared);
        let retained = fixture.shared.lock().thumbnails.done.completed().unwrap();
        assert_eq!(retained.first_error, Some(LibraryError::Integrity));
        assert_eq!(retained.cleanup_errors, cleanup());
        assert!(retained.operation_settled);
        assert!(!retained.media_drained);
        control::reap(&fixture.shared);
        fixture
            .shared
            .media_failure(&fixture.media, fixture.media.close().await);
        fixture.assert_parent_errors(LibraryError::Integrity, &cleanup(), true);
        assert_eq!(
            fixture.shared.lock().thumbnails.done.completed().as_ref(),
            Some(&retained)
        );
        assert_eq!(
            fixture.media.session.inner.snapshot().close_result,
            Some(closed)
        );
    }
}
