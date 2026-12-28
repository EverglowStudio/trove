use super::*;

mod browser;
mod existing;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn link_only_resync_with_a_prior_visible_tag_assertion_stays_partial() {
    Box::pin(check_link_only(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn link_only_resync_with_two_new_assertions_updates_cross_day_siblings() {
    Box::pin(check_link_only(true)).await;
}

async fn check_link_only(same_batch: bool) {
    let floor = now_ns();
    let f = album_fixture().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let file = if same_batch {
        let first = f.stage_file("first.jpg", JULY_02).await;
        let second = f.stage_file("second.jpg", JULY_02 + DAY_MS).await;
        project_page(&f, &first, JULY_02, "first.jpg", 1, "Album").await;
        project_page(&f, &second, JULY_02 + DAY_MS, "second.jpg", 2, "Album").await;
        first.0
    } else {
        // The publication supplies the first tag assertion and an author.
        f.publish_file("member.mp4", JULY_02).await
    };
    let (work, artifact, binding) = f.representation(&file).await;
    let baseline = generation::install_generation(
        catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert!(before.keys().all(|name| !name.contains("Updated")));
    let previous = current(catalog, mount).await;
    let mut changes = resync(&work, &artifact, &binding, &f.tag);
    if same_batch {
        let mut second = changes.last().unwrap().clone();
        let ItemMutation::Link { temp_id, .. } = &mut second else {
            unreachable!()
        };
        *temp_id = "parallel".into();
        changes.push(second);
    }
    refresh_dates(&f, &artifact, &mut changes).await;
    let edit = f.library.apply(id(), None, changes).await.unwrap();
    assert_eq!(edit.created_edges.len(), 1 + usize::from(same_batch));
    let tags = f
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work.clone(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            3,
        )
        .await
        .unwrap();
    assert_eq!(tags.entries.len(), 2);
    assert!(tags.entries.iter().all(|entry| entry.item.id == f.tag));
    let snapshot = f.pin().await;
    assert_resync_summary(&f, &previous, &snapshot.input, &work, &artifact, &file).await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    assert_eq!(summary.property_paths.len(), 21);
    let (days, other): (&[u8], &[u8]) = if same_batch {
        (&[2, 3], &[2, 3])
    } else {
        (&[2], &[])
    };
    check_refresh(
        &f,
        &baseline,
        &previous,
        &snapshot,
        &before,
        floor,
        (days, other),
    )
    .await;
    drop(snapshot);
    f.close().await;
}

async fn refresh_dates(f: &DateFixture, artifact: &str, changes: &mut [ItemMutation]) {
    // Refresh provenance while preserving the two indexed import times.
    let item = f.library.get(artifact.into()).await.unwrap();
    let mut dates = item.properties[DATE_FACTS].clone();
    for field in ["first_import", "latest_import"] {
        dates[field]["raw"] = serde_json::json!({
            "kind": "epoch_nanoseconds", "value": JULY_02 * 1_000_000
        });
        dates[field]["source_record"]["field"] = "/publication/import_ns".into();
        dates[field]["import_event_id"] = "refresh".into();
    }
    let ItemMutation::SetProperty { value, .. } = &mut changes[1] else {
        unreachable!()
    };
    *value = Some(dates);
}

async fn check_refresh(
    f: &DateFixture,
    baseline: &Entry,
    previous: &DerivedBinding,
    snapshot: &DerivedSnapshot<'_>,
    before: &BTreeMap<String, ItemFile>,
    floor: i64,
    (days, other): (&[u8], &[u8]),
) {
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let mut window = observation::ChangeWindow::new(previous, &snapshot.input);
    let (refresh, reason) = f.namespace.refresh_plan(&mut window, None).await.unwrap();
    if matches!(refresh, DerivedRefresh::Full(_)) {
        panic!("unexpected Full({reason})");
    }
    assert_eq!(reason, "root_append");
    assert_dirty_days(&refresh, days, other);
    let count = f.namespace.materialization_count();
    let pinned = partial_plan(snapshot, previous, days, other, true).await;
    let (_, result) = complete(catalog, mount, &f.request, snapshot, previous, &pinned).await;
    let partial =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let reads = f.namespace.materialization_count() - count;
    let actual = snapshot_tree(catalog, mount, partial.occurrence_id, floor).await;
    assert_eq!(actual.1[CONTROL].file.as_ref(), Some(&before[CONTROL]));
    for day in days {
        let prefix = format!("2026-07-{day:02}/");
        let old = before
            .keys()
            .find(|path| path.starts_with(&prefix))
            .unwrap();
        assert!(!actual.1.contains_key(old));
        assert!(
            actual
                .1
                .iter()
                .any(|(path, entry)| path.starts_with(&prefix)
                    && path.contains("Updated")
                    && entry.file.as_ref() == Some(&before[old]))
        );
    }
    let count = f.namespace.materialization_count();
    let (_, full) = complete_full(catalog, mount, &f.request, snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(partial.stamp())).await;
    let full_reads = f.namespace.materialization_count() - count;
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    assert!(reads < full_reads, "partial={reads}, full={full_reads}");
}
