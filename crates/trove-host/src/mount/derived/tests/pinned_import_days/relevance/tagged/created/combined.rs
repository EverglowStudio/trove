use super::*;

async fn mixed_resync(
    f: &DateFixture,
    work: &str,
    artifact: &str,
    binding: &str,
) -> Vec<ItemMutation> {
    let labels = ["edited-a", "edited-b", "shared-a", "shared-b", "unlinked"];
    let prior = f
        .library
        .apply(
            id(),
            None,
            labels.iter().map(|label| new_tag(label, label)).collect(),
        )
        .await
        .unwrap();
    let tags = labels.map(|label| &prior.created_items[label]);
    // Both edited tags and two untouched tags already have visible assertions.
    let links = |count| {
        tags.iter()
            .take(count)
            .enumerate()
            .map(|(index, tag)| updated::other_assertion(work, tag, index as u32))
            .collect::<Vec<_>>()
    };
    f.library.apply(id(), None, links(4)).await.unwrap();

    let mut changes = resync_to(work, artifact, binding, ItemRef::Temp("fresh".into()));
    let item = f.library.get(artifact.into()).await.unwrap();
    let mut dates = item.properties[DATE_FACTS].clone();
    for field in ["first_import", "latest_import"] {
        dates[field]["raw"] = serde_json::json!({
            "kind": "epoch_nanoseconds", "value": JULY_02 * 1_000_000
        });
        dates[field]["source_record"]["field"] = "/publication/import_ns".into();
    }
    dates["latest_import"]["import_event_id"] = "refresh".into();
    for change in &mut changes {
        if let ItemMutation::SetProperty { key, value, .. } = change {
            *value = Some(match key.as_str() {
                DATE_FACTS => dates.clone(),
                PRESENTATION_FACTS => serde_json::json!({
                    "raw_role": "primary", "raw_kind": "image", "mime_observations": []
                }),
                _ => unreachable!(),
            });
        }
    }
    changes.insert(0, new_tag("fresh", "New label"));
    changes.extend(multiple::second_tag(work));
    changes.push(ItemMutation::SetTitle {
        item: ItemRef::Id(work.into()),
        title: "Revised album".into(),
    });
    changes.extend(tags[..2].iter().map(|tag| set_provider(tag, "album")));
    changes.extend(links(tags.len()));
    changes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_tag_assertions_and_work_rename_refresh_only_retained_days() {
    let f = album_fixture().await;
    let a = f.stage_file("first.jpg", JULY_02).await;
    project_page(&f, &a, JULY_02, "first.jpg", 1, "Album").await;
    let (work, artifact, binding) = f.representation(&a.0).await;
    let changes = mixed_resync(&f, &work, &artifact, &binding).await;
    generation::install_generation(
        &f.catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    let previous = current(&f.catalog, &f.config.mount_id).await;
    f.library.apply(id(), None, changes).await.unwrap();
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    assert_eq!(summary.touched_item_ids.len(), 6);
    assert_eq!(summary.created_item_ids.len(), 2);
    assert_eq!(summary.membership_item_ids, summary.created_item_ids);
    assert_eq!(summary.title_item_ids.len(), 3);
    assert!(summary.title_item_ids.contains(&work));
    assert_eq!(summary.edge_endpoint_ids.len(), 10);
    assert_eq!(summary.added_edges.len(), 7);
    assert_eq!(summary.properties.len(), 8);
    assert_eq!(summary.property_paths.len(), 24);
    let mut window = observation::ChangeWindow::new(&previous, &snapshot.input);
    let (refresh, reason) = f.namespace.refresh_plan(&mut window, None).await.unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Partial { .. }),
        "{reason}"
    );
    assert_dirty_days(&refresh, &[2], &[2]);
    drop(snapshot);
    f.close().await;
}
