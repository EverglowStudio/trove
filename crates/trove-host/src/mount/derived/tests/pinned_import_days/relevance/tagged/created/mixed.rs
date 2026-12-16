use super::*;

fn rename_target(target: &str, binding: &str) -> Vec<ItemMutation> {
    vec![
        ItemMutation::SetTitle {
            item: ItemRef::Id(target.into()),
            title: "Revised display".into(),
        },
        ItemMutation::EditEdgeProperties {
            edge_id: binding.into(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: SOURCE_KEY.into(),
                value: ItemPropertyValue::Json("updated".into()),
            }],
        },
    ]
}

fn file_on_day<'a>(
    entries: &'a BTreeMap<String, snapshots::TreeEntrySnapshot>,
    day: &str,
) -> &'a str {
    entries
        .iter()
        .find(|(path, entry)| path.starts_with(day) && entry.file.is_some())
        .map(|(path, _)| path.as_str())
        .unwrap()
}

#[derive(Debug)]
enum Window {
    TagThenSibling,
    RenameThenOtherTag,
    UntaggedWork,
    UntaggedMembers,
    TagThenSubscription,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_then_sibling_rename_checks_cross_day_display_references() {
    Box::pin(check_window(Window::TagThenSibling, true)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn untagged_targets_require_coverage_before_a_tag_or_in_one_commit() {
    for window in [
        Window::RenameThenOtherTag,
        Window::UntaggedWork,
        Window::UntaggedMembers,
    ] {
        Box::pin(check_window(window, true)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn covered_references_stay_local_with_and_without_a_tag() {
    for window in [
        Window::TagThenSibling,
        Window::RenameThenOtherTag,
        Window::UntaggedWork,
        Window::UntaggedMembers,
    ] {
        Box::pin(check_window(window, false)).await;
    }
    // The fourth day points to a sibling left untouched by either commit.
    Box::pin(check_window(Window::TagThenSubscription, true)).await;
}

async fn check_window(window: Window, external: bool) {
    let floor = now_ns();
    let f = DateFixture::new().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let separate = matches!(window, Window::RenameThenOtherTag);
    let seed = f
        .library
        .apply(
            id(),
            None,
            flat_members(
                &f.old_file,
                [JULY_02]
                    .into_iter()
                    .chain((!separate).then_some(JULY_02 + DAY_MS)),
            ),
        )
        .await
        .unwrap();
    let outside = f
        .library
        .apply(
            id(),
            None,
            flat_members(&f.old_file, [JULY_02 + 2 * DAY_MS]),
        )
        .await
        .unwrap();
    let work = &seed.created_items["work"];
    let a = &seed.created_items["member-0"];
    let a_binding = &seed.created_edges["file-0"];
    let second_work;
    let (b, b_binding) = if separate {
        second_work = f
            .library
            .apply(id(), None, flat_members(&f.old_file, [JULY_02 + DAY_MS]))
            .await
            .unwrap();
        (
            &second_work.created_items["member-0"],
            &second_work.created_edges["file-0"],
        )
    } else {
        (
            &seed.created_items["member-1"],
            &seed.created_edges["file-1"],
        )
    };
    let target = if matches!(window, Window::UntaggedWork) {
        work
    } else {
        b
    };
    let referring = if external {
        &outside.created_edges["file-0"]
    } else if matches!(window, Window::UntaggedMembers) {
        a_binding
    } else {
        b_binding
    };
    f.library
        .apply(id(), None, vec![set_display_unit(referring, target)])
        .await
        .unwrap();
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let before = snapshot_tree(catalog, mount, baseline.occurrence_id, floor).await;
    let previous = current(catalog, mount).await;
    let tag = || create_tag_and_resync(work, a, a_binding);
    let mut rename = rename_target(target, b_binding);
    let commits = match window {
        Window::TagThenSibling => vec![tag(), rename],
        Window::RenameThenOtherTag => vec![rename, tag()],
        Window::UntaggedWork => vec![rename],
        Window::UntaggedMembers => {
            rename.extend(rename_target(a, a_binding));
            vec![rename]
        }
        Window::TagThenSubscription => vec![tag()],
    };
    let unrelated = matches!(window, Window::TagThenSubscription);
    let count = commits.len() as u64 + u64::from(unrelated);
    for commit in commits {
        f.library.apply(id(), None, commit).await.unwrap();
    }
    if unrelated {
        f.edit_subscription(true).await;
    }
    let snapshot = f.pin().await;
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + count
    );
    let reads = f.namespace.materialization_count();
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    let next = complete_planned(&f, &snapshot, &previous, &refresh)
        .await
        .unwrap();
    let installed = generation::install_generation(catalog, next, Some(baseline.stamp())).await;
    let reads = f.namespace.materialization_count() - reads;
    let actual = snapshot_tree(catalog, mount, installed.occurrence_id, floor).await;
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(installed.stamp())).await;
    let expected = snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await;
    let day = if external {
        "2026-07-04/"
    } else if matches!(window, Window::UntaggedMembers) {
        "2026-07-02/"
    } else {
        "2026-07-03/"
    };
    let old = file_on_day(&before.1, day);
    let planned = file_on_day(&actual.1, day);
    let full = file_on_day(&expected.1, day);
    eprintln!(
        "{window:?} partial={} reads={reads} before={old} planned={planned} full={full}",
        matches!(refresh, DerivedRefresh::Partial { .. })
    );
    if unrelated {
        assert_eq!(old, full);
    } else {
        assert_ne!(old, full);
        assert!(full.contains("Revised display"));
    }
    assert_eq!(planned, full);
    assert_eq!(actual, expected);
    if external && !unrelated {
        assert!(matches!(refresh, DerivedRefresh::Full(_)));
    } else {
        assert_dirty_days(&refresh, &[2, 3], &[]);
        assert_eq!(reads, 2);
    }
    drop(snapshot);
    f.close().await;
}
