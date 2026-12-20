use super::*;
use weft_storage::items::AddedItemRelation;

mod guards;

struct MixedResync {
    changes: Vec<ItemMutation>,
    tags: BTreeMap<String, String>,
    prior: BTreeMap<String, String>,
}

async fn mixed_resync(f: &DateFixture, work: &str, artifact: &str, binding: &str) -> MixedResync {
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
    let assertions = f.library.apply(id(), None, links(4)).await.unwrap();

    let mut changes = resync_to(work, artifact, binding, ItemRef::Temp("fresh".into()));
    let item = f.library.get(artifact.into()).await.unwrap();
    let mut dates = item.properties[DATE_FACTS].clone();
    for field in ["first_import", "latest_import"] {
        let ms = dates[field]["raw"]["value"].as_i64().unwrap();
        dates[field]["raw"] = serde_json::json!({
            "kind": "epoch_nanoseconds", "value": ms * 1_000_000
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
    MixedResync {
        changes,
        tags: prior.created_items,
        prior: assertions.created_edges,
    }
}

fn assert_mixed_summary(
    summary: &ItemChangeSummary,
    work: &str,
    artifact: &str,
    file: &str,
    prior: &BTreeMap<String, String>,
    new: &BTreeMap<String, String>,
) {
    let created = BTreeSet::from([new["fresh"].clone(), new["second"].clone()]);
    let tags: BTreeSet<_> = prior.values().chain(&created).cloned().collect();
    let mut endpoints = tags.clone();
    endpoints.extend([work, artifact, file].map(String::from));
    let mut touched = created.clone();
    touched.extend([work, artifact, &prior["edited-a"], &prior["edited-b"]].map(String::from));
    let mut titles = created.clone();
    titles.insert(work.into());
    assert_eq!(
        summary,
        &ItemChangeSummary {
            existing_edges_changed: true,
            lifecycle_membership: true,
            touched_item_ids: touched,
            created_item_ids: created.clone(),
            membership_item_ids: created,
            title_item_ids: titles,
            touched_types: [ARTIFACT_TYPE, CATALOG_TYPE, TAG_TYPE, WORK_TYPE]
                .map(String::from)
                .into(),
            membership_types: [CATALOG_TYPE, TAG_TYPE].map(String::from).into(),
            title_types: [CATALOG_TYPE, TAG_TYPE, WORK_TYPE].map(String::from).into(),
            properties: [
                CONFIRMED_PROPERTY,
                DATE_FACTS,
                EXTERNAL_ID_PROPERTY,
                PRESENTATION_FACTS,
                PUBLICATION_PROVIDER,
                SOURCE_PROPERTY,
                SOURCE_KEY,
                SOURCE_PROVIDER,
            ]
            .map(String::from)
            .into(),
            property_paths: summary.property_paths.clone(),
            relations: [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
                .map(String::from)
                .into(),
            edge_endpoint_ids: endpoints,
            added_edges: tags
                .into_iter()
                .map(|child| AddedItemRelation {
                    relation: WORK_TAG_RELATION.into(),
                    parent: work.into(),
                    child,
                })
                .collect(),
            ..Default::default()
        }
    );
    for key in &summary.properties {
        let expected = match key.as_str() {
            DATE_FACTS => 14,
            PRESENTATION_FACTS => 4,
            _ => 1,
        };
        assert_eq!(
            summary
                .property_paths
                .iter()
                .filter(|p| &p[0] == key)
                .count(),
            expected,
            "{key}"
        );
    }
    assert_eq!(summary.property_paths.len(), 24);
}

async fn visible_tags(f: &DateFixture, work: &str) -> BTreeMap<String, usize> {
    let page = f
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work.into(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            weft_storage::items::MAX_ITEM_PAGE,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    let mut counts = BTreeMap::new();
    for entry in page.entries {
        *counts.entry(entry.item.id).or_default() += 1;
    }
    counts
}

async fn install_baseline(f: &DateFixture) -> Entry {
    generation::install_generation(
        &f.catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_tag_assertions_and_work_rename_refresh_only_retained_days() {
    Box::pin(check_retained_days()).await;
}

async fn check_retained_days() {
    let floor = now_ns();
    let f = album_fixture().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let a = f.stage_file("first.jpg", JULY_02).await;
    let b = f.stage_file("second.jpg", JULY_02 + DAY_MS).await;
    project_page(&f, &a, JULY_02, "first.jpg", 1, "Album").await;
    project_page(&f, &b, JULY_02 + DAY_MS, "second.jpg", 2, "Album").await;
    let (work, artifact, binding) = f.representation(&a.0).await;
    // Two untouched video siblings on a third day have colliding names.
    let mut videos = flat_members(&f.old_file, [JULY_02 + 2 * DAY_MS; 2]);
    videos.remove(0);
    for mutation in &mut videos {
        if let ItemMutation::Link {
            relation, parent, ..
        } = mutation
            && relation == WORK_ARTIFACT_RELATION
        {
            *parent = ItemRef::Id(work.clone());
        }
    }
    let siblings = f.library.apply(id(), None, videos).await.unwrap();
    f.library
        .apply(
            id(),
            None,
            vec![set_display_unit(&siblings.created_edges["file-0"], &work)],
        )
        .await
        .unwrap();
    let batch = mixed_resync(&f, &work, &artifact, &binding).await;
    let mut expected: BTreeMap<_, usize> = ["edited-a", "edited-b", "shared-a", "shared-b"]
        .map(|key| (batch.tags[key].clone(), 1))
        .into();
    assert_eq!(visible_tags(&f, &work).await, expected);
    let baseline = install_baseline(&f).await;
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    let previous = current(catalog, mount).await;
    let edit = f.library.apply(id(), None, batch.changes).await.unwrap();
    for tag in batch.tags.values().chain(edit.created_items.values()) {
        *expected.entry(tag.clone()).or_default() += 1;
    }
    assert_eq!(edit.created_edges.len(), expected.len());
    assert_eq!(visible_tags(&f, &work).await, expected);
    assert_eq!(
        f.representation(&a.0).await,
        (work.clone(), artifact.clone(), binding)
    );
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    assert_mixed_summary(
        &summary,
        &work,
        &artifact,
        &a.0,
        &batch.tags,
        &edit.created_items,
    );
    let mut window = observation::ChangeWindow::new(&previous, &snapshot.input);
    let (refresh, reason) = f.namespace.refresh_plan(&mut window, None).await.unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Partial { .. }),
        "{reason}"
    );
    let pinned = partial_plan(&snapshot, &previous, &[2, 3, 4], &[2, 3], true).await;
    assert_eq!(refresh, pinned);
    let count = f.namespace.materialization_count();
    let (_, result) = complete(catalog, mount, &f.request, &snapshot, &previous, &pinned).await;
    let partial =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let reads = f.namespace.materialization_count() - count;
    let actual = snapshot_tree(catalog, mount, partial.occurrence_id, floor).await;
    let count = f.namespace.materialization_count();
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(partial.stamp())).await;
    let full_reads = f.namespace.materialization_count() - count;
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    assert!(reads < full_reads, "partial={reads}, full={full_reads}");
    assert_eq!(before.len(), 5);
    assert_eq!(actual.1[CONTROL].file.as_ref(), Some(&before[CONTROL]));
    for path in before.keys().filter(|path| path.as_str() != CONTROL) {
        assert!(!actual.1.contains_key(path), "{path}");
    }
    let renamed: Vec<_> = actual
        .1
        .iter()
        .filter(|(path, entry)| entry.file.is_some() && path.contains("Revised album"))
        .map(|(path, _)| path)
        .collect();
    assert_eq!(renamed.len(), before.len() - 1);
    assert!(
        renamed
            .iter()
            .any(|p| p.starts_with("2026-07-04/") && p.ends_with(" (2).mp4"))
    );
    drop(snapshot);
    f.close().await;
}
