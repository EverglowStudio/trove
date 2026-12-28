use super::*;
use trove_core::library::catalog::projection::PUBLICATION_PROVIDER;
use weft_storage::items::{AddedItemRelation, MAX_ITEM_PAGE};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_updated_tags_without_renaming_refresh_both_days() {
    Box::pin(check_existing(Edit::Updated)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_link_only_tags_with_artifact_rename_refresh_both_days() {
    Box::pin(check_existing(Edit::TwoLinks)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_link_only_tag_with_artifact_rename_refreshes_both_days() {
    Box::pin(check_existing(Edit::OneLink)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_tags_reject_hidden_parallel_edges_mixed_updates_and_work_titles() {
    for edit in [Edit::Hidden, Edit::FullPage, Edit::Mixed, Edit::WorkTitle] {
        Box::pin(check_existing(edit)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_link_only_tags_without_a_rename_check_prior_assertions() {
    Box::pin(check_existing(Edit::NoTitle)).await;
}

enum Edit {
    NoTitle,
    Updated,
    TwoLinks,
    OneLink,
    Hidden,
    FullPage,
    Mixed,
    WorkTitle,
}

async fn check_existing(edit: Edit) {
    let floor = now_ns();
    let f = album_fixture().await;
    let first = f.stage_file("first.jpg", JULY_02).await;
    let second = f.stage_file("second.jpg", JULY_02 + DAY_MS).await;
    project_page(&f, &first, JULY_02, "first.jpg", 1, "Album").await;
    project_page(&f, &second, JULY_02 + DAY_MS, "second.jpg", 2, "Album").await;
    let (work, artifact, binding) = f.representation(&first.0).await;
    let mut changes = resync(&work, &artifact, &binding, &f.tag);
    prepare_facts(
        &f,
        &artifact,
        &mut changes,
        matches!(edit, Edit::Updated | Edit::Mixed),
    )
    .await;
    let tags = prepare_tags(&f, &work, &edit, &mut changes).await;
    match edit {
        Edit::NoTitle => {}
        Edit::Updated | Edit::Mixed => {
            let count = if matches!(edit, Edit::Mixed) { 1 } else { 2 };
            changes.extend(
                tags.iter()
                    .take(count)
                    .map(|tag| ItemMutation::SetProperty {
                        item: ItemRef::Id(tag.clone()),
                        key: PUBLICATION_PROVIDER.into(),
                        value: Some(PROVIDER.into()),
                    }),
            );
        }
        _ => {
            changes.push(ItemMutation::SetTitle {
                item: ItemRef::Id(if matches!(edit, Edit::WorkTitle) {
                    work.clone()
                } else {
                    artifact.clone()
                }),
                title: "Revised member".into(),
            });
        }
    }
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let baseline = generation::install_generation(
        catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    if matches!(
        edit,
        Edit::Hidden | Edit::FullPage | Edit::Mixed | Edit::WorkTitle
    ) {
        assert_full(&f, changes).await;
        f.close().await;
        return;
    }
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), 3);
    let previous = current(catalog, mount).await;
    let result = f.library.apply(id(), None, changes).await.unwrap();
    assert_eq!(result.created_edges.len(), tags.len());
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    assert_shape(&summary, &work, &artifact, &first.0, &tags, &edit);
    let mismatches = if matches!(edit, Edit::NoTitle) {
        let mut incomplete = (*summary).clone();
        assert!(incomplete.properties.remove(SOURCE_KEY));
        let mut unknown = *summary;
        unknown.removed_membership_types_unknown = true;
        vec![incomplete, unknown]
    } else if !matches!(edit, Edit::Updated) {
        let mut missing_type = (*summary).clone();
        assert!(missing_type.title_types.remove(ARTIFACT_TYPE));
        let mut missing_id = (*summary).clone();
        missing_id.title_item_ids.clear();
        let mut untyped = *summary;
        untyped.untyped_titles = true;
        vec![missing_type, missing_id, untyped]
    } else {
        Vec::new()
    };
    for mismatch in mismatches {
        assert!(
            f.namespace
                .summary_requires_full_for_test(
                    decode_plan(&previous.plan).unwrap(),
                    snapshot.input.clone(),
                    mismatch
                )
                .await
        );
    }
    check_refresh(
        &f,
        &baseline,
        &previous,
        &snapshot,
        &before,
        floor,
        (&[2, 3], &[2, 3]),
    )
    .await;
    drop(snapshot);
    f.close().await;
}

fn assert_shape(
    summary: &ItemChangeSummary,
    work: &str,
    artifact: &str,
    file: &str,
    tags: &[String],
    edit: &Edit,
) {
    let updated = matches!(edit, Edit::Updated);
    let mut expected = ItemChangeSummary {
        existing_edges_changed: true,
        touched_item_ids: [work, artifact].map(String::from).into(),
        touched_types: [CATALOG_TYPE, WORK_TYPE, ARTIFACT_TYPE]
            .map(String::from)
            .into(),
        properties: [
            CONFIRMED_PROPERTY,
            DATE_FACTS,
            PRESENTATION_FACTS,
            SOURCE_PROPERTY,
            SOURCE_KEY,
        ]
        .map(String::from)
        .into(),
        property_paths: summary.property_paths.clone(),
        relations: [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
            .map(String::from)
            .into(),
        edge_endpoint_ids: [work, artifact, file].map(String::from).into(),
        added_edges: tags
            .iter()
            .map(|tag| AddedItemRelation {
                relation: WORK_TAG_RELATION.into(),
                parent: work.into(),
                child: tag.clone(),
            })
            .collect(),
        ..Default::default()
    };
    expected.edge_endpoint_ids.extend(tags.iter().cloned());
    if updated {
        expected.touched_item_ids.extend(tags.iter().cloned());
        expected.touched_types.insert(TAG_TYPE.into());
        expected.properties.insert(PUBLICATION_PROVIDER.into());
    } else if !matches!(edit, Edit::NoTitle) {
        expected.title_item_ids.insert(artifact.into());
        expected
            .title_types
            .extend([CATALOG_TYPE, ARTIFACT_TYPE].map(String::from));
    }
    assert_eq!(summary, &expected);
    assert_eq!(summary.property_paths.len(), 22);
    for (key, depth, count) in [
        (DATE_FACTS, 2, 4),
        (DATE_FACTS, 3, 4),
        (DATE_FACTS, 4, 5),
        (PRESENTATION_FACTS, 2, if updated { 3 } else { 4 }),
    ] {
        assert_eq!(
            summary
                .property_paths
                .iter()
                .filter(|path| path.len() == depth && path[0] == key)
                .count(),
            count,
            "{key} at depth {depth}"
        );
    }
}

async fn prepare_tags(
    f: &DateFixture,
    work: &str,
    edit: &Edit,
    changes: &mut Vec<ItemMutation>,
) -> Vec<String> {
    let mut tags = vec![f.tag.clone()];
    if !matches!(edit, Edit::OneLink) {
        let other = f
            .library
            .catalog()
            .create(
                id(),
                Record {
                    type_id: TAG_TYPE.into(),
                    title: "Other label".into(),
                    external_id: None,
                    properties: [(SOURCE_PROVIDER.into(), PROVIDER.into())].into(),
                },
            )
            .await
            .unwrap();
        let tag = &other.created_items["record"];
        changes.push(updated::other_assertion(work, tag, MAX_ITEM_PAGE));
        tags.push(tag.clone());
    }
    // Charge every prior assertion, even when they share an endpoint pair.
    let count = if matches!(edit, Edit::FullPage) {
        MAX_ITEM_PAGE - 1
    } else {
        1
    };
    let last = tags.last().unwrap();
    let prior = f
        .library
        .apply(
            id(),
            None,
            (0..count)
                .map(|i| updated::other_assertion(work, last, i))
                .collect(),
        )
        .await
        .unwrap();
    if matches!(edit, Edit::Hidden) {
        f.library
            .apply(
                id(),
                None,
                vec![ItemMutation::Unlink {
                    edge_id: prior.created_edges["other-0"].clone(),
                }],
            )
            .await
            .unwrap();
    }
    tags
}

// Keep indexed import times unchanged. Each of four dates changes one field,
// with two raw timestamp pairs and one source pointer below those fields.
async fn prepare_facts(
    f: &DateFixture,
    artifact: &str,
    changes: &mut [ItemMutation],
    updated: bool,
) {
    let item = f.library.get(artifact.into()).await.unwrap();
    let mut dates = item.properties[DATE_FACTS].clone();
    for name in ["site_observed", "published"] {
        dates[name] = dates["first_import"].clone();
        dates[name]["field"] = name.into();
    }
    f.library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(artifact.into()),
                key: DATE_FACTS.into(),
                value: Some(dates.clone()),
            }],
        )
        .await
        .unwrap();

    for field in ["first_import", "latest_import"] {
        dates[field]["raw"] = serde_json::json!({
            "kind": "epoch_nanoseconds", "value": JULY_02 * 1_000_000
        });
    }
    dates["site_observed"]["source_record"]["field"] = "/publication/observed_ms".into();
    dates["published"]["import_event_id"] = "refresh".into();
    for change in changes {
        if let ItemMutation::SetProperty {
            key,
            value: Some(facts),
            ..
        } = change
        {
            match key.as_str() {
                DATE_FACTS => *facts = dates.clone(),
                PRESENTATION_FACTS => {
                    facts["raw_role"] = "primary".into();
                    if !updated {
                        facts["raw_kind"] = "image".into();
                    }
                }
                _ => unreachable!(),
            }
        }
    }
}
