use super::*;
use std::time::Instant;
use weft_mount_bridge::{self as wire, MountService};

async fn live_fixture() -> DateFixture {
    // The fixture installs the first generation through catalog callbacks.
    // Reopen so the host registers that boundary before admitting a lease.
    let mut f = DateFixture::new().await;
    f.close().await;
    f.host = crate::TroveHost::open(mount_tests::library(&f.directory.path().join("library")))
        .await
        .unwrap();
    let owner = f.host.files().owner();
    f.library = Library::local(owner.clone(), &f.config.workspace_id);
    f.namespace = Arc::new(Namespace::for_mount(owner, f.host.management(), None));
    let mut options = f.config.options();
    options.derived_namespace = Some(f.namespace.clone());
    f.mount = f.host.files().open_mount(options).await.unwrap();
    f.catalog = CatalogStore::open(&f.host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(f.namespace.clone()));
    f
}

fn target(session: &wire::MountSession, snapshot: &wire::Snapshot) -> wire::ItemRequest {
    wire::ItemRequest {
        session: session.clone(),
        item: snapshot.entry.identity(),
        native_incarnation: snapshot.native_incarnation,
    }
}

async fn lookup(f: &DateFixture, parent: &wire::ItemRequest, name: &str) -> wire::Snapshot {
    f.mount
        .lookup(wire::LookupRequest {
            target: parent.clone(),
            name: name.into(),
        })
        .await
        .unwrap()
}

async fn reclaim(f: &DateFixture, session: &wire::MountSession, entry: wire::Snapshot) {
    f.mount
        .reclaim(wire::ReclaimRequest {
            target: target(session, &entry),
            retain_id: entry.retain_id.unwrap(),
        })
        .await
        .unwrap();
}

struct OldDay {
    root: wire::ItemRequest,
    page: wire::PageRequest,
    file: wire::Snapshot,
}

async fn open_old_day(f: &DateFixture) -> OldDay {
    let info = f
        .mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: f.config.mount_id.clone(),
            process: weft_file_host::mount::extension_process_identity(std::process::id(), id())
                .unwrap(),
        })
        .await
        .unwrap();
    let root = target(&info.session, &info.root);
    let calendar = lookup(f, &root, "date-type").await;
    let day = lookup(f, &target(&info.session, &calendar), "2026-07-01").await;
    let parent = target(&info.session, &day);
    let physical = lookup_path(&f.catalog, &f.config.mount_id, &f.root, "2026-07-01")
        .await
        .unwrap();
    assert_eq!(parent.item.file_id, physical.file_id.0);
    assert_ne!(parent.item.occurrence_id, physical.occurrence_id.0);
    let lease_id = id();
    f.mount
        .begin_directory(wire::BeginDirectoryRequest {
            target: parent.clone(),
            lease_id: lease_id.clone(),
        })
        .await
        .unwrap();
    let mut page = wire::PageRequest {
        target: parent,
        through: String::new(),
        limit: 1,
        lease_id: Some(lease_id),
        include_dots: false,
    };
    let first = f.mount.page(page.clone()).await.unwrap();
    assert!(first.has_more && !first.through.is_empty());
    assert_eq!(first.entries.len(), 1);
    assert!(first.entries[0].retain_id.is_none());
    assert_eq!(first.entries[0].entry.name, "other");
    page.through = first.through;
    let file = lookup(f, &page.target, &mounted_name("old.mp4")).await;
    // End the two directory lookups. The admitted enumeration owns its
    // generation independently, and the file retains its exact identity.
    reclaim(f, &info.session, day).await;
    reclaim(f, &info.session, calendar).await;
    OldDay { root, page, file }
}

async fn finish_old_day(f: &DateFixture, old: OldDay) {
    let session = old.root.session.clone();
    let last = f.mount.page(old.page.clone()).await.unwrap();
    assert!(!last.has_more);
    assert_eq!(last.entries.len(), 1);
    let file = &last.entries[0];
    assert!(file.retain_id.is_none());
    assert_eq!(file.entry.name, mounted_name("old.mp4"));
    assert_eq!(file.entry.identity(), old.file.entry.identity());
    assert_eq!(file.native_incarnation, old.file.native_incarnation);
    let opened = f
        .mount
        .open(wire::OpenRequest {
            target: target(&session, file),
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let handle = wire::HandleRequest {
        session: session.clone(),
        handle_id: opened.handle_id,
    };
    let read = f
        .mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(read.data.as_slice(), b"old");
    MountService::close(f.mount.as_ref(), handle).await.unwrap();
    reclaim(f, &session, old.file).await;
    f.mount
        .end_directory(wire::EndDirectoryRequest {
            session: session.clone(),
            lease_id: old.page.lease_id.unwrap(),
        })
        .await
        .unwrap();
    let calendar = lookup(f, &old.root, "date-type").await;
    let day = lookup(f, &target(&session, &calendar), "2026-07-01").await;
    let renamed = lookup(f, &target(&session, &day), &mounted_name("renamed.mp4")).await;
    assert_eq!(renamed.entry.name, mounted_name("renamed.mp4"));
    for entry in [renamed, day, calendar] {
        reclaim(f, &session, entry).await;
    }
    f.mount.detach(session).await.unwrap();
}

async fn retry_multiple_days(edit_second_day: bool) {
    let floor = now_ns();
    let f = live_fixture().await;
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    let installed = current(catalog, mount).await;
    let old = open_old_day(&f).await;
    let owner = f.host.files().owner();
    let path = f.directory.path().join("publication");
    let source = publish(&f.library, &owner, &path, "shared.mp4", b"shared", JULY_02).await;
    let focus;
    let edits = if edit_second_day {
        focus = publish(&f.library, &owner, &path, "focus.mp4", b"focus", JULY_02).await;
        *f.namespace.pending_pages.lock().unwrap() = PendingPages::with_limits(16, 256, 2048);
        [(&f.old_file, "renamed.mp4"), (&focus, "second.mp4")]
    } else {
        [
            (&f.old_file, "intermediate.mp4"),
            (&f.old_file, "renamed.mp4"),
        ]
    };
    let counts = [
        MAX_PAGE as usize,
        MAX_PAGE as usize + 2,
        MAX_PAGE as usize + 4,
    ];
    for (i, count) in counts.into_iter().enumerate() {
        let days = std::iter::repeat_n(JULY_01 + i as i64 * DAY_MS, count);
        f.library
            .apply(id(), None, flat_members(&source, days))
            .await
            .unwrap();
    }

    let probe = f.namespace.retry_probe.get_or_init(Default::default);
    probe.pause_retries.lock().unwrap().insert(1);
    let start = Instant::now();
    let mut refresh = Box::pin(f.mount.refresh_derived());
    let mut stale = Vec::new();
    for (file, title) in edits {
        tokio::select! {
            result = &mut refresh => panic!("refresh finished before the barrier: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(30), probe.arrived.notified()) => result.unwrap(),
        }
        if !stale.is_empty() {
            // The second pin has released the edited day before replaying
            // the first clean one. The installed generation is still live.
            let completed = probe.completed.lock().unwrap();
            assert_eq!(completed.len(), 4);
            assert_eq!(
                completed[..3]
                    .iter()
                    .filter(|weak| weak.upgrade().is_some())
                    .count(),
                2
            );
        }
        assert_eq!(current(catalog, mount).await, installed);
        assert!(lookup_path(catalog, mount, &f.root, CONTROL).await.is_ok());
        assert!(matches!(
            lookup_path(catalog, mount, &f.root, "2026-07-02").await,
            Err(CatalogError::NotFound)
        ));
        let binding = catalog
            .derived_generations(mount)
            .await
            .unwrap()
            .into_iter()
            .find(|g| g.phase == DerivedPhase::Preparing)
            .unwrap()
            .binding;
        stale.push(binding);
        rename_existing(&f, file, title).await;
        probe.resume.notify_one();
    }
    assert!(refresh.await.unwrap());
    let elapsed = start.elapsed();
    let reads = {
        let days = probe.materialized.lock().unwrap();
        assert_eq!(days.len(), probe.day_reads.load(Ordering::Relaxed));
        [1, 2, 3].map(|day| {
            days.iter()
                .filter(|key| {
                    **key
                        == DateGroupKey::Day {
                            year: 2026,
                            month: 7,
                            day,
                        }
                })
                .count()
        })
    };
    eprintln!(
        "date-type retry members={counts:?} edit_second_day={edit_second_day} day_reads={reads:?} refresh_s={:.6}",
        elapsed.as_secs_f64()
    );
    {
        let builds = probe.builds.lock().unwrap();
        assert_eq!(builds.len(), 3);
        assert_eq!(builds[0].outcome, DerivedBuildOutcome::Stale);
        assert_eq!(builds[1].outcome, DerivedBuildOutcome::Stale);
        assert_eq!(builds[2].outcome, DerivedBuildOutcome::Ready);
        assert!(builds.iter().all(|b| matches!(
            b.decision,
            DerivedBuildDecision::RootAppend | DerivedBuildDecision::Partial
        )));
        let completed = probe.completed.lock().unwrap();
        assert_eq!(completed.len(), 9);
        assert_eq!(
            probe.spills.load(Ordering::Relaxed),
            if edit_second_day { 9 } else { 0 }
        );
        assert!(completed.iter().all(|weak| weak.upgrade().is_none()));
    }
    assert_eq!(
        reads,
        if edit_second_day {
            [2, 2, 1]
        } else {
            [3, 1, 1]
        }
    );
    assert_eq!(f.namespace.pending_pages.lock().unwrap().iter().count(), 0);
    let next = current(catalog, mount).await;
    assert!(stale[0].input.version.change_head < stale[1].input.version.change_head);
    assert!(stale[1].input.version.change_head < next.input.version.change_head);
    assert_eq!(
        probe.proofs.lock().unwrap().as_slice(),
        [
            (
                stale[0].input.version.change_head,
                stale[1].input.version.change_head
            ),
            (
                stale[1].input.version.change_head,
                next.input.version.change_head
            ),
        ]
    );
    let generations = catalog.derived_generations(mount).await.unwrap();
    assert!(generations.iter().all(|g| {
        !stale
            .iter()
            .any(|s| g.binding.generation_id == s.generation_id)
    }));
    finish_old_day(&f, old).await;

    let root = catalog
        .applied_lookup(mount, f.request.parent, &f.request.name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.canonical_item_id, next.generation_id);
    let actual = snapshot_tree(catalog, mount, root.occurrence_id, floor).await;
    assert_eq!(
        actual.1.values().filter(|e| e.file.is_some()).count(),
        counts.iter().sum::<usize>() + 2 + usize::from(edit_second_day)
    );
    assert!(actual.1[RENAMED].file.is_some());
    assert!(!actual.1.contains_key(CONTROL));
    if edit_second_day {
        assert!(actual.1["2026-07-02/fixture. second.mp4"].file.is_some());
        assert!(!actual.1.contains_key("2026-07-02/fixture. focus.mp4"));
    }
    for day in ["2026-07-01", "2026-07-02", "2026-07-03"] {
        assert!(actual.1[day].semantic_mtime_ns.is_some());
    }
    let snapshot = f.pin().await;
    assert_eq!(snapshot.input, next.input);
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt = generation::install_generation(catalog, full.unwrap(), Some(root.stamp())).await;
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    drop(snapshot);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_conflicts_keep_clean_days_and_rebuild_the_edited_day() {
    Box::pin(retry_multiple_days(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consecutive_conflicts_invalidate_different_spilled_days() {
    Box::pin(retry_multiple_days(true)).await;
}
