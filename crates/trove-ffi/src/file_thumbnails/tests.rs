use super::*;
use rust_state::TestStore;
use std::num::NonZeroUsize;

#[test]
fn strip_bounds_cover_selection_without_wrapping() {
    let page = |total, index| {
        let p = file_thumbnail_page(total, index);
        (p.index, p.page_count, p.start..p.end)
    };
    assert_eq!(page(0, 3), (0, 1, 0..0));
    assert_eq!(page(4, 1), (0, 1, 0..4));
    assert_eq!(page(5, 0), (0, 2, 0..4));
    assert_eq!(page(5, 9), (1, 2, 4..5));
    assert_eq!(page(u32::MAX, u32::MAX).2, u32::MAX - 3..u32::MAX);
}

#[test]
fn late_open_and_withdrawal_replay_without_files_or_platform_resources() {
    use FileThumbnailAction::{Drain, Open};
    let tape = TestStore::record(
        Window::default(),
        None,
        NonZeroUsize::new(16).unwrap(),
        |s| {
            let drain = s.send(Intent::Show(vec![false, true, false, true, true]), |e| {
                e.state.slots = [1, 3].into();
                let id = e.run(Drain);
                let task = Some(FileThumbnailTask { id, action: Drain });
                e.state.current = task;
                *e.view = task;
                id
            });
            let open = s.receive(drain, Completion::Drained, |e| {
                e.state.slots = [3].into();
                let id = e.run(Open { slot: 1 });
                let task = Some(FileThumbnailTask {
                    id,
                    action: Open { slot: 1 },
                });
                e.state.current = task;
                *e.view = task;
                id
            });
            s.send(Intent::Show(vec![true]), |e| {
                e.drain(open);
                e.state.current = None;
                *e.view = None;
                e.state.retired = Some((open, 1));
                e.state.slots = [0].into();
            });
            s.late(open, Completion::OpenFinished { slot: 1 });
            s.send(Intent::Close, |e| {
                e.state.closed = true;
                e.state.slots.clear();
            });
            s.send(Intent::ReleaseCancelledOpen { id: open, slot: 2 }, |_| {});
            let final_drain = s.send(Intent::ReleaseCancelledOpen { id: open, slot: 1 }, |e| {
                e.drained(open);
                e.state.retired = None;
                let id = e.run(Drain);
                let task = Some(FileThumbnailTask { id, action: Drain });
                e.state.current = task;
                *e.view = task;
                id
            });
            s.receive(final_drain, Completion::Drained, |e| {
                e.state.current = None;
                *e.view = None;
            });
            s.send(Intent::Close, |_| {});
        },
    );
    assert_eq!(
        tape.replay().unwrap(),
        Window {
            closed: true,
            ..Window::default()
        }
    );
}

#[test]
fn old_source_settles_before_latest_page_starts_and_duplicate_replies_are_inert() {
    use FileThumbnailAction::{Drain, Open};
    let strip = TroveFileThumbnails::open();
    let drain = strip.show(vec![true; 8]).unwrap();
    assert_eq!(drain.action, Drain);
    assert!(strip.finish_open(drain.id, 0).is_none());
    let old = strip.finish_drain(drain.id).unwrap();
    assert!(strip.finish_drain(old.id).is_none());
    assert!(strip.finish_open(old.id, 1).is_none());
    assert_eq!(old.action, Open { slot: 0 });
    assert!(strip.is_current(old.id));
    assert!(strip.show(vec![true]).is_none());
    assert!(!strip.is_current(old.id));
    assert!(strip.show(vec![false, true]).is_none());
    assert!(strip.finish_drain(drain.id).is_none());
    let drain = strip.finish_open(old.id, 0).unwrap();
    assert_eq!(drain.action, Drain);
    assert!(strip.finish_open(old.id, 0).is_none());
    assert!(strip.show(vec![false, false, true, true, true]).is_none());
    let work = strip.finish_drain(drain.id).unwrap();
    assert_eq!(work.action, Open { slot: 2 });
    assert!(strip.is_current(work.id));
    let last = strip.finish_open(work.id, 2).unwrap();
    assert_eq!(last.action, Open { slot: 3 });
    assert!(!strip.is_current(work.id));
    assert!(strip.finish_open(work.id, 2).is_none());
    assert!(strip.is_current(last.id));
    assert!(strip.finish_open(last.id, 3).is_none());
    let withdraw = strip.show(vec![]).unwrap();
    assert_eq!(withdraw.action, Drain);
    assert!(strip.finish_drain(withdraw.id).is_none());
    let reopen = strip.show(vec![true]).unwrap();
    let work = strip.finish_drain(reopen.id).unwrap();
    assert!(strip.begin_close().is_none());
    assert!(!strip.is_current(work.id));
    assert!(strip.show(vec![true]).is_none());
    let final_drain = strip.finish_open(work.id, 0).unwrap();
    assert_eq!(final_drain.action, Drain);
    assert!(strip.begin_close().is_none());
    assert!(strip.finish_drain(final_drain.id).is_none());
    assert!(strip.show(vec![true]).is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn withdrawal_waits_for_a_real_file_buffer_before_reopening() {
    use crate::{MediaCloseResult, TroveMediaSession, WorkPriority};
    use FileThumbnailAction::{Drain, Open};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("selected.bin");
    std::fs::write(&path, b"synthetic source").unwrap();
    let strip = TroveFileThumbnails::open();
    let initial = strip.show(vec![true]).unwrap();
    let open = strip.finish_drain(initial.id).unwrap();
    let media = TroveMediaSession::open_file(path.to_str().unwrap().into())
        .await
        .unwrap();
    assert!(strip.is_current(open.id));
    let buffer = media
        .read_at(media.snapshot().generation, 0, 9, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(strip.finish_open(open.id, 0).is_none());

    let drain = strip.show(vec![]).unwrap();
    assert_eq!(drain.action, Drain);
    let close = media.close();
    futures::pin_mut!(close);
    assert!(futures::poll!(&mut close).is_pending());
    assert!(strip.show(vec![false, true]).is_none());
    assert!(media.snapshot().close_result.is_none());
    drop(buffer);
    assert_eq!(close.await.unwrap(), MediaCloseResult::default());
    assert_eq!(media.snapshot().budget.resources, 0);
    let next = strip.finish_drain(drain.id).unwrap();
    assert_eq!(next.action, Open { slot: 1 });
    assert!(strip.finish_open(next.id, 1).is_none());
    let last = strip.begin_close().unwrap();
    assert!(strip.finish_drain(last.id).is_none());
}
