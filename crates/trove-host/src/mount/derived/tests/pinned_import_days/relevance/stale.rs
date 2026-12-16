use super::*;
use std::time::Duration;
use trove_core::library::catalog::facts::SOURCE_KEY;
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
use weft_mount_catalog::{DerivedBuildDecision, DerivedBuildOutcome, MAX_PAGE};

mod budget;
mod multiple;

async fn rename_existing(f: &DateFixture, file: &str, title: &str) {
    let mut child = file.to_owned();
    let mut changes = Vec::new();
    for relation in [ARTIFACT_FILE_RELATION, WORK_ARTIFACT_RELATION] {
        let page = f
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        relation: relation.into(),
                        child,
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        let [parent] = page.entries.as_slice() else {
            panic!("expected one parent")
        };
        if relation == ARTIFACT_FILE_RELATION {
            changes.push(ItemMutation::EditEdgeProperties {
                edge_id: parent.edge.as_ref().unwrap().id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SOURCE_KEY.into(),
                    value: ItemPropertyValue::Json(format!("fixture:resynced-{title}").into()),
                }],
            });
        }
        child = parent.item.id.clone();
        changes.push(ItemMutation::SetTitle {
            item: ItemRef::Id(child.clone()),
            title: title.into(),
        });
    }
    f.library.apply(id(), None, changes).await.unwrap();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Edit {
    RenameElsewhere,
    RemoveLastElsewhere,
    RenameFocus,
    MoveIntoFocus,
}

async fn retry_day(edit: Edit, spill: bool) {
    let floor = now_ns();
    let f = DateFixture::new().await;
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    let installed = current(catalog, mount).await;
    let owner = f.host.files().owner();
    let path = f.directory.path().join("publication");
    let focus = publish(&f.library, &owner, &path, "focus.mp4", b"focus", JULY_02).await;
    let source = publish(&f.library, &owner, &path, "shared.mp4", b"shared", JULY_02).await;
    let days = std::iter::repeat_n(JULY_02, MAX_PAGE as usize - 2);
    f.library
        .apply(id(), None, flat_members(&source, days))
        .await
        .unwrap();
    if spill {
        *f.namespace.pending_pages.lock().unwrap() = PendingPages::with_limits(16, 256, 2048);
    }
    let probe = f.namespace.retry_probe.get_or_init(Default::default);
    let mut refresh = Box::pin(f.mount.refresh_derived());
    tokio::select! {
        result = &mut refresh => panic!("refresh finished before the barrier: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(30), probe.arrived.notified()) => result.unwrap(),
    }
    // A has encoded the new day's last page, before the catalog's final transaction.
    let stale = catalog
        .derived_generations(mount)
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.phase == DerivedPhase::Preparing)
        .unwrap()
        .binding;
    assert_eq!(current(catalog, mount).await, installed);
    assert!(matches!(
        lookup_path(catalog, mount, &f.root, "2026-07-02").await,
        Err(CatalogError::NotFound)
    ));
    match edit {
        Edit::RenameElsewhere => rename_existing(&f, &f.old_file, "renamed.mp4").await,
        Edit::RemoveLastElsewhere => {
            let old = lookup_path(catalog, mount, &f.root, CONTROL).await.unwrap();
            let selected = catalog
                .selected_derived_file(mount, old.stamp())
                .await
                .unwrap()
                .unwrap();
            f.namespace.remove_file(&id(), &selected).await.unwrap();
        }
        Edit::RenameFocus => {
            // The added edges and subsequent existing-edge edit cannot be
            // scoped together. The retry must read beyond the clean prefix.
            publish(&f.library, &owner, &path, "extra.mp4", b"extra", JULY_01).await;
            rename_existing(&f, &focus, "renamed.mp4").await;
        }
        Edit::MoveIntoFocus => set_import_time(&f.library, &f.old_file, JULY_02).await,
    }
    probe.resume.notify_one();
    assert!(refresh.await.unwrap());

    let next = current(catalog, mount).await;
    assert_ne!(next.generation_id, installed.generation_id);
    assert!(next.input.version.change_head > stale.input.version.change_head);
    assert!(
        catalog
            .derived_generations(mount)
            .await
            .unwrap()
            .iter()
            .all(|g| g.binding.generation_id != stale.generation_id)
    );
    let root = catalog
        .applied_lookup(mount, f.request.parent, &f.request.name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.canonical_item_id, next.generation_id);
    {
        let builds = probe.builds.lock().unwrap();
        let reusable = matches!(edit, Edit::RenameElsewhere | Edit::RemoveLastElsewhere);
        assert_eq!(builds.len(), 2);
        assert_eq!(builds[0].outcome, DerivedBuildOutcome::Stale);
        assert_eq!(builds[1].outcome, DerivedBuildOutcome::Ready);
        assert_eq!(builds[0].decision, DerivedBuildDecision::RootAppend);
        assert!(builds.iter().all(|b| b.metrics.product_pages >= 2));
        if edit == Edit::RemoveLastElsewhere {
            assert_eq!(builds[1].decision, DerivedBuildDecision::Partial);
            assert_eq!(builds[1].metrics.merged_root_pages, 0);
        }
        let completed = probe.completed.lock().unwrap();
        if edit == Edit::MoveIntoFocus {
            assert_eq!(builds[1].decision, DerivedBuildDecision::Full);
            assert_eq!(completed.len(), 1);
        } else {
            assert!(matches!(
                builds[1].decision,
                DerivedBuildDecision::Partial | DerivedBuildDecision::RootAppend
            ));
            assert_eq!(completed.len(), 2);
            assert_eq!(completed[0].ptr_eq(&completed[1]), reusable);
        }
        assert_eq!(
            probe.day_reads.load(Ordering::Relaxed),
            if reusable { 1 } else { 2 }
        );
        assert!(completed.iter().all(|weak| weak.upgrade().is_none()));
        assert_eq!(
            probe.spills.load(Ordering::Relaxed),
            if spill { 2 } else { 0 }
        );
    }
    assert_eq!(f.namespace.pending_pages.lock().unwrap().iter().count(), 0);
    let actual = snapshot_tree(catalog, mount, root.occurrence_id, floor).await;
    assert_eq!(
        actual.1.values().filter(|e| e.file.is_some()).count(),
        MAX_PAGE as usize
            + usize::from(edit != Edit::RemoveLastElsewhere)
            + usize::from(edit == Edit::RenameFocus)
    );
    assert!(actual.1["2026-07-02"].semantic_mtime_ns.is_some());
    let changed = match edit {
        Edit::RenameElsewhere => RENAMED,
        Edit::RemoveLastElsewhere => {
            assert!(!actual.1.contains_key("2026-07-01"));
            "2026-07-02/fixture. focus.mp4"
        }
        Edit::RenameFocus => "2026-07-02/fixture. renamed.mp4",
        Edit::MoveIntoFocus => "2026-07-02/fixture. old.mp4",
    };
    assert!(actual.1[changed].file.is_some());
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
async fn stale_retry_reuses_a_completed_day_after_another_day_changes() {
    Box::pin(retry_day(Edit::RenameElsewhere, false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_retry_replays_an_anonymous_spill_from_the_first_page() {
    Box::pin(retry_day(Edit::RenameElsewhere, true)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_retry_relists_the_calendar_after_deleting_the_last_file_of_another_day() {
    Box::pin(retry_day(Edit::RemoveLastElsewhere, false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_retry_recomputes_a_day_renamed_after_its_last_page() {
    Box::pin(retry_day(Edit::RenameFocus, false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_retry_discards_the_day_on_a_full_refresh_after_a_move() {
    Box::pin(retry_day(Edit::MoveIntoFocus, false)).await;
}

async fn cancel_after_days(days: &[u8]) {
    let f = DateFixture::new().await;
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    let previous = current(catalog, mount).await;
    for &day in days {
        let dates = std::iter::repeat_n(JULY_01 + i64::from(day - 1) * DAY_MS, MAX_PAGE as usize);
        f.library
            .apply(id(), None, flat_members(&f.old_file, dates))
            .await
            .unwrap();
    }
    *f.namespace.pending_pages.lock().unwrap() = PendingPages::with_limits(16, 256, 2048);
    let mut pins = f.namespace.refresh_pins(&previous.plan, &f.space).unwrap();
    let snapshot = pins.pin().await.unwrap().unwrap();
    let DerivedRefresh::Partial {
        plan,
        dirty_directories,
        dirty_subtrees,
        root_append,
    } = partial_plan(&snapshot, &previous, days, &[], true).await
    else {
        unreachable!()
    };
    let candidate = catalog
        .begin_derived_using(mount, &f.request, Some(&snapshot))
        .await
        .unwrap();

    // Cancel at the first host checkpoint after all complete days were retained.
    let probe = f.namespace.retry_probe.get_or_init(Default::default);
    probe.resume.notify_one();
    let result = catalog
        .complete_derived_with_checkpoints(
            mount,
            &candidate.binding,
            &plan,
            Some(DerivedReuse {
                previous: &previous,
                dirty_directories: &dirty_directories,
                dirty_subtrees: &dirty_subtrees,
                root_append: root_append.as_ref(),
            }),
            Some(&snapshot),
            &|| {
                if probe.completed.lock().unwrap().len() < days.len() {
                    Ok(())
                } else {
                    Err(CatalogError::Closed)
                }
            },
        )
        .await;
    assert!(matches!(result, Err(CatalogError::Closed)));
    assert_eq!(probe.spills.load(Ordering::Relaxed), days.len());
    drop(snapshot);
    let retained = probe.completed.lock().unwrap().clone();
    assert_eq!(retained.len(), days.len());
    assert!(retained.iter().all(|weak| weak.upgrade().is_some()));
    drop(pins);
    assert!(retained.iter().all(|weak| weak.upgrade().is_none()));
    assert_eq!(f.namespace.pending_pages.lock().unwrap().iter().count(), 0);
    catalog
        .release_derived(mount, &candidate.binding.generation_id)
        .await
        .unwrap();
    assert_eq!(current(catalog, mount).await, previous);
    assert!(catalog.pending_generations(mount).await.unwrap().is_empty());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_after_the_last_page_drops_the_spill_without_publication() {
    Box::pin(cancel_after_days(&[2])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_after_two_days_drops_both_spills_without_publication() {
    Box::pin(cancel_after_days(&[2, 3])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_an_unfinished_day_discards_its_pages_and_cursor() {
    let f = DateFixture::new().await;
    let mount = &f.config.mount_id;
    let previous = current(&f.catalog, mount).await;
    f.publish_file("added.mp4", JULY_02).await;
    let mut pins = f.namespace.refresh_pins(&previous.plan, &f.space).unwrap();
    let mut cursor = String::new();
    let before = f.namespace.materialization_count();
    for attempt in 0..2 {
        let snapshot = pins.pin().await.unwrap().unwrap();
        let DerivedRefresh::Partial {
            plan,
            dirty_directories,
            ..
        } = partial_plan(&snapshot, &previous, &[2], &[], true).await
        else {
            unreachable!()
        };
        let day = DerivedDirectory {
            key: dirty_directories
                .into_iter()
                .find(|key| *key != plan.root.key)
                .unwrap(),
        };
        let candidate = f
            .catalog
            .begin_derived_using(mount, &f.request, Some(&snapshot))
            .await
            .unwrap();
        let binding = DerivedBinding {
            plan,
            ..candidate.binding
        };
        if attempt == 1 {
            assert!(matches!(
                snapshot.reader.page(&binding, &day, &cursor, 1).await,
                Err(CatalogError::StaleDirectory)
            ));
        }
        let page = snapshot.reader.page(&binding, &day, "", 1).await.unwrap();
        assert!(page.has_more);
        cursor = page.through;
        assert_eq!(f.namespace.pending_pages.lock().unwrap().iter().count(), 1);
        drop(snapshot);
        assert_eq!(f.namespace.pending_pages.lock().unwrap().iter().count(), 0);
        f.catalog
            .release_derived(mount, &binding.generation_id)
            .await
            .unwrap();
        if attempt == 0 {
            f.edit_subscription(true).await;
        }
    }
    assert_eq!(f.namespace.materialization_count() - before, 2);
    drop(pins);
    assert_eq!(current(&f.catalog, mount).await, previous);
    f.close().await;
}
