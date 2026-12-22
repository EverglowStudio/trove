use super::*;
use crate::library::LibraryItemKind;
use rust_state::TestStore;
use std::num::NonZeroUsize;
use weft_core::items::ItemSpaceKey;

fn page(name: &str) -> Loaded {
    Loaded {
        entries: vec![LibraryEntry {
            item_id: name.to_owned(),
            entry_id: None,
            display_name: format!("synthetic/{name}"),
            kind: LibraryItemKind::File,
            file: Some(LibraryFile {
                hash: "hash".into(),
                size: 10,
                media_type: "image/png".into(),
            }),
        }],
        through: "cursor".into(),
        has_more: true,
        stamp: ItemSpaceState {
            key: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "test".into(),
            },
            epoch: "epoch".into(),
            peer_id: 1,
            head: 1,
            change_head: 1,
            applied_version: vec![],
            pending: 0,
            item_count: 1,
            edge_count: 0,
        },
        rows: vec![],
    }
}

#[test]
fn switching_folders_retires_old_reads_before_next_and_replays_without_a_client() {
    let tape = TestStore::record(
        Directory::default(),
        Page::default(),
        NonZeroUsize::new(16).unwrap(),
        |s| {
            let show = |s: &mut TestStore<Directory>, parent: &str, previous: Option<TaskId>| {
                let parent = Some(parent.to_owned());
                s.send(Intent::Navigate(Navigation::Show(parent.clone())), |e| {
                    if let Some(id) = previous {
                        e.cancel(id);
                    }
                    let id = e.run(Query::Children {
                        parent: parent.clone(),
                        after: String::new(),
                        expected: None,
                    });
                    e.state.navigation_epoch += 1;
                    e.state.generation += 1;
                    e.state.pending = true;
                    e.state.read = Some(id);
                    e.view.parent_item_id = parent;
                    e.view.loading = true;
                    e.view.revision += 1;
                    e.state.page = e.view.clone();
                    e.fact(Fact::Invalidate(Some(LibraryError::Cancelled)));
                    id
                })
            };
            let a = show(s, "a", None);
            let b = show(s, "b", Some(a));
            let reply = |parent: &str, after: &str, result| Read {
                cursor: if after.is_empty() {
                    Cursor::First {
                        parent: Some(parent.into()),
                    }
                } else {
                    Cursor::Next {
                        parent: Some(parent.into()),
                        after: after.into(),
                    }
                },
                result,
            };
            s.late(a, reply("a", "", Ok(page("stale"))));
            s.invalid_reply(b, reply("a", "", Err(LibraryError::Storage)));
            s.send(Intent::Navigate(Navigation::Next), |e| {
                e.fact(Fact::Rejected(LibraryError::NotReady))
            });
            let loaded = page("current");
            s.receive(b, reply("b", "", Ok(loaded.clone())), |e| {
                e.state.read = None;
                e.state.pending = false;
                e.state.stamp = Some(loaded.stamp.clone());
                e.view.entries = loaded.entries.clone();
                e.view.through = loaded.through.clone();
                e.view.has_more = true;
                e.view.loading = false;
                e.state.page = e.view.clone();
                e.fact(Fact::Loaded);
                e.metric(LibraryMetric::PageLoaded);
            });
            let next = s.send(Intent::Navigate(Navigation::Next), |e| {
                let id = e.run(Query::Children {
                    parent: Some("b".into()),
                    after: "cursor".into(),
                    expected: Some(loaded.stamp.clone()),
                });
                e.state.pending = true;
                e.state.read = Some(id);
                e.state.page.loading = true;
                e.view.loading = true;
                id
            });
            let mut obsolete = page("obsolete");
            obsolete.stamp.change_head += 1;
            s.invalid_reply(next, reply("b", "cursor", Ok(obsolete)));
            s.invalid_reply(next, reply("b", "", Err(LibraryError::Storage)));
            s.send(Intent::Close(None), |e| {
                e.cancel(next);
                e.state.read = None;
                e.state.navigation_epoch += 1;
                e.view.closing = true;
                e.view.loading = false;
                e.state.page = e.view.clone();
                e.fact(Fact::Invalidate(None));
            });
            s.late(next, reply("b", "cursor", Err(LibraryError::Storage)));
            s.send(Intent::Navigate(Navigation::Refresh), |e| {
                e.fact(Fact::Rejected(LibraryError::Closed))
            });
            s.send(Intent::Closed(None), |e| {
                e.state.page.closed = true;
                e.view.closed = true;
            });
        },
    );
    tape.verify().unwrap();
    let replayed = tape.replay().unwrap();
    assert_eq!(replayed.page.entries, page("current").entries);
    assert!(replayed.page.closed);
    assert_eq!(
        tape.metrics().collect::<Vec<_>>(),
        [(6, &LibraryMetric::PageLoaded)]
    );
    assert!(!format!("{:?}", tape.trace().collect::<Vec<_>>()).contains("synthetic"));
}

#[test]
fn selecting_an_original_requires_the_live_row_and_the_previous_drain() {
    let page = Page {
        revision: 3,
        entries: page("current").entries,
        ..Page::default()
    };
    let mut original = Original {
        revision: 1,
        item: "current".into(),
        entry: None,
        file: page.entries[0].file.clone().unwrap(),
        owned_original: true,
        closed: false,
        registered: true,
        previous_drained: false,
        target_validated: false,
    };
    let mut s = TestStore::new(
        Directory {
            page: page.clone(),
            ..Directory::default()
        },
        page,
    );
    s.send(Intent::Select(original.clone()), |e| {
        e.fact(Fact::Rejected(LibraryError::Cancelled))
    });
    original.revision = 3;
    s.send(Intent::Select(original.clone()), |e| {
        e.fact(Fact::Rejected(LibraryError::Busy))
    });
    original.previous_drained = true;
    s.send(Intent::Select(original.clone()), |e| {
        e.state.selection_id = 1;
        e.fact(Fact::Selected);
        e.metric(LibraryMetric::ImageSelected);
    });
    original.file.media_type = "image/gif".into();
    s.send(Intent::Select(original.clone()), |e| {
        e.fact(Fact::Rejected(LibraryError::VersionChanged))
    });
    // Cross-directory `open_media_target` originals bypass legacy page membership while still
    // enforcing ownership, liveness, registration, and previous-selection drain.
    original.item = "cross-directory-item".into();
    original.revision = 0;
    original.target_validated = true;
    s.send(Intent::Select(original), |e| {
        e.state.selection_id = 2;
        e.fact(Fact::Selected);
        e.metric(LibraryMetric::ImageSelected);
    });
    s.finish();
}

#[test]
fn replaying_an_interrupted_window_proof_never_fabricates_a_reply() {
    use rust_state::{Effect, Mismatch, Recorder};

    let initial = page("anchor");
    let mut recording = Recorder::new(
        Directory {
            page: Page {
                revision: 7,
                entries: initial.entries.clone(),
                through: initial.through,
                has_more: true,
                ..Page::default()
            },
            observed: Some(initial.stamp.clone()),
            stamp: Some(initial.stamp.clone()),
            ..Directory::default()
        },
        NonZeroUsize::new(4).unwrap(),
    );
    let mut next = initial.stamp;
    next.change_head += 1;
    let pending = recording.send(Intent::Changed(next.clone()));
    assert_eq!(pending.step.facts, [Fact::SourceChanged]);
    let proof = recording.send(Intent::Validate);
    assert!(matches!(
        proof.step.effects.as_slice(),
        [Effect::Run { id: 1, .. }]
    ));
    next.change_head += 1;
    let invalidated = recording.send(Intent::Changed(next));
    assert_eq!(invalidated.step.effects, [Effect::Cancel { id: 1 }]);
    let replacement = recording.send(Intent::Validate);
    assert!(matches!(
        replacement.step.effects.as_slice(),
        [Effect::Run { id: 2, .. }]
    ));

    let tape = recording.finish();
    assert_eq!(tape.verify().unwrap_err().mismatch, Mismatch::Unfinished(4));
    let state = tape.replay_prefix(&[2], &[]).unwrap();
    assert_eq!(state.page.entries, initial.entries);
    assert_eq!(state.generation, 2);
    assert!(state.page.loading && state.pending && !state.page.has_more);
    assert!(state.page.through.is_empty());
    assert_eq!(state.read, Some(2));
    assert_eq!(tape.metrics().count(), 0);
}

#[test]
fn ready_capture_only_resolves_the_current_parent_alias_and_complete_version() {
    use crate::library::{CaptureMapping, CaptureReadyFile};

    let mut directory = Directory::default();
    directory.page.parent_item_id = Some("folder".into());
    directory.page.entries = page("captured").entries;
    directory.page.entries[0].entry_id = Some("alias".into());
    let row = directory.page.entries[0].clone();
    let file = row.file.as_ref().unwrap();
    let mut ready = CaptureReadyFile {
        mapping: CaptureMapping {
            provider: "provider".into(),
            remote_id: "remote".into(),
            version: "v".into(),
            item_id: row.item_id.clone(),
            entry_id: row.entry_id.clone(),
            parent_item_id: directory.page.parent_item_id.clone(),
            directory: false,
            source_id: "source".into(),
            target_key: "target".into(),
        },
        hash: file.hash.clone(),
        size: file.size,
        verified_bytes: file.size,
        media_type: file.media_type.clone(),
    };
    assert_eq!(ready.current_entry(&directory), Some(row.clone()));
    directory.pending = true;
    assert_eq!(ready.current_entry(&directory), None);
    directory.pending = false;
    ready.mapping.parent_item_id = None;
    assert_eq!(ready.current_entry(&directory), None);
    ready.mapping.parent_item_id = directory.page.parent_item_id.clone();
    ready.mapping.entry_id = None;
    assert_eq!(ready.current_entry(&directory), None);
    ready.mapping.entry_id = row.entry_id.clone();
    ready.hash.push('x');
    assert_eq!(ready.current_entry(&directory), None);
    ready.hash = file.hash.clone();
    ready.size += 1;
    assert_eq!(ready.current_entry(&directory), None);
    ready.size = file.size;
    ready.media_type = "image/gif".into();
    assert_eq!(ready.current_entry(&directory), None);
    ready.media_type = file.media_type.clone();
    assert_eq!(ready.current_entry(&directory), Some(row));
    directory.page.closing = true;
    assert_eq!(ready.current_entry(&directory), None);
}
