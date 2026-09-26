use super::{window::*, *};
use crate::library::{LibraryFile, LibraryItemKind};

fn row(item: &str, edge: Option<&str>) -> LibraryEntry {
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
    let mut window = Thumbnails::default();
    let first = window.install(1, vec![a.clone(), b.clone()]).unwrap();
    let ids: Vec<_> = window.rows.iter().map(|row| row.id).collect();
    let mut renamed = a.clone();
    renamed.display_name = "new title".into();
    assert_eq!(
        window.install(2, vec![renamed.clone(), b.clone()]),
        Ok(first)
    );
    assert_eq!(
        window.rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        ids
    );
    let second = window.install(2, vec![b, renamed]).unwrap();
    assert!(second > first);
    assert_eq!(
        window.rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        [ids[1], ids[0]]
    );
    window.withdraw();
    assert_eq!(window.install(3, vec![a.clone()]), Err(LibraryError::Busy));
    let old_done = window.done.subscribe();
    window.finish_close();
    let retained = old_done.borrow().clone().unwrap();
    assert!(retained.operation_settled && retained.media_drained);
    window.install(3, vec![a]).unwrap();
    assert_eq!(old_done.borrow().as_ref(), Some(&retained));
    assert!(window.done.borrow().is_none());
}
