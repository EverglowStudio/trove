use super::*;
use trove_core::library::catalog::{EXTERNAL_ID_PROPERTY, projection::PUBLICATION_PROVIDER};
use weft_storage::items::AddedItemRelation;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn updated_tag_and_artifact_rename_refresh_both_days() {
    Box::pin(check_batch(Batch::Rename)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_and_reused_link_without_rename_refresh_both_days() {
    Box::pin(check_batch(Batch::Create)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_reused_links_without_a_rename_refresh_both_days() {
    Box::pin(check_batch(Batch::Links(2))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_reused_links_without_a_rename_refresh_both_days() {
    Box::pin(check_batch(Batch::Links(3))).await;
}

enum Batch {
    Rename,
    Create,
    Links(u32),
}

async fn check_batch(batch: Batch) {
    let floor = now_ns();
    let f = album_fixture().await;
    let first = f.stage_file("first.jpg", JULY_02).await;
    let second = f.stage_file("second.jpg", JULY_02 + DAY_MS).await;
    project_page(&f, &first, JULY_02, "first.jpg", 1, "Album").await;
    project_page(&f, &second, JULY_02 + DAY_MS, "second.jpg", 2, "Album").await;
    let (work, artifact, binding) = f.representation(&first.0).await;
    let mut extra_tags = Vec::new();
    let mut changes = if let Batch::Links(count) = batch {
        let mut changes = resync(&work, &artifact, &binding, &f.tag);
        for index in 1..count {
            let tag = f
                .library
                .catalog()
                .create(
                    id(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: format!("Additional label {index}"),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .await
                .unwrap();
            let tag = tag.created_items["record"].clone();
            changes.push(updated::other_assertion(&work, &tag, index));
            extra_tags.push(tag);
        }
        changes
    } else if matches!(batch, Batch::Create) {
        let mut changes = created::create_tag_and_resync(&work, &artifact, &binding);
        changes.retain(|m| !matches!(m, ItemMutation::SetTitle { .. }));
        changes.push(updated::other_assertion(&work, &f.tag, 0));
        changes
    } else {
        let mut changes = updated::retag(&work, &artifact, &binding, &f.tag);
        changes.push(ItemMutation::SetTitle {
            item: ItemRef::Id(artifact.clone()),
            title: "Revised attachment".into(),
        });
        changes
    };

    // Reproduce the provenance edits without moving the indexed import day.
    let item = f.library.get(artifact.clone()).await.unwrap();
    let mut dates = item.properties[DATE_FACTS].clone();
    for name in ["binding_imported", "published"] {
        dates[name] = dates["first_import"].clone();
        dates[name]["field"] = name.into();
    }
    f.library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact.clone()),
                    key: DATE_FACTS.into(),
                    value: Some(dates.clone()),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(work.clone()),
                    key: PRESENTATION_FACTS.into(),
                    value: Some(serde_json::json!({"mime_observations": []})),
                },
            ],
        )
        .await
        .unwrap();
    for name in [
        "binding_imported",
        "first_import",
        "latest_import",
        "published",
    ] {
        dates[name]["source_record"]["field"] = "/publication/import_ns".into();
    }
    dates["binding_imported"]["source_record"]["source_key"] = "updated".into();
    for change in &mut changes {
        if let ItemMutation::SetProperty {
            key,
            value: Some(facts),
            ..
        } = change
        {
            match key.as_str() {
                DATE_FACTS => *facts = dates.clone(),
                PRESENTATION_FACTS => {
                    facts["artifact_ref"] = "attachment".into();
                    facts["work_ref"] = "album".into();
                    if matches!(batch, Batch::Rename) {
                        facts["original_name"] = "revised.jpg".into();
                    }
                }
                _ => {}
            }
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
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    let previous = current(catalog, mount).await;
    let result = f.library.apply(id(), None, changes).await.unwrap();
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    let link = |tag: &String| AddedItemRelation {
        relation: WORK_TAG_RELATION.into(),
        parent: work.clone(),
        child: tag.clone(),
    };
    let mut expected = ItemChangeSummary {
        existing_edges_changed: true,
        touched_item_ids: [work.clone(), artifact.clone()].into(),
        touched_types: [WORK_TYPE, CATALOG_TYPE, ARTIFACT_TYPE]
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
        relations: [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
            .map(String::from)
            .into(),
        edge_endpoint_ids: [work.clone(), artifact.clone(), first.0, f.tag.clone()].into(),
        added_edges: [link(&f.tag)].into(),
        ..Default::default()
    };
    if let Batch::Links(count) = batch {
        for tag in &extra_tags {
            expected.edge_endpoint_ids.insert(tag.clone());
            expected.added_edges.insert(link(tag));
        }
        assert_eq!(expected.added_edges.len(), count as usize);
    } else {
        let touched_tag = if matches!(batch, Batch::Create) {
            &result.created_items["fresh"]
        } else {
            &f.tag
        };
        expected.touched_item_ids.insert(touched_tag.clone());
        expected.touched_types.insert(TAG_TYPE.into());
        expected.properties.insert(PUBLICATION_PROVIDER.into());
        if matches!(batch, Batch::Create) {
            expected.lifecycle_membership = true;
            expected.created_item_ids.insert(touched_tag.clone());
            expected.membership_item_ids = expected.created_item_ids.clone();
            expected.membership_types = [CATALOG_TYPE, TAG_TYPE].map(String::from).into();
            expected.title_item_ids = expected.created_item_ids.clone();
            expected.title_types = expected.membership_types.clone();
            expected
                .properties
                .extend([EXTERNAL_ID_PROPERTY, SOURCE_PROVIDER].map(String::from));
            expected.edge_endpoint_ids.insert(touched_tag.clone());
            expected.added_edges.insert(link(touched_tag));
        } else {
            expected.title_item_ids.insert(artifact.clone());
            expected.title_types = [CATALOG_TYPE, ARTIFACT_TYPE].map(String::from).into();
        }
    }
    let paths = &mut expected.property_paths;
    paths.extend(expected.properties.iter().map(|key| vec![key.clone()]));
    for name in [
        "binding_imported",
        "first_import",
        "latest_import",
        "published",
    ] {
        let path = [DATE_FACTS, name, "source_record", "field"].map(String::from);
        paths.extend((2..=4).map(|depth| path[..depth].to_vec()));
    }
    paths.insert(
        [
            DATE_FACTS,
            "binding_imported",
            "source_record",
            "source_key",
        ]
        .map(String::from)
        .into(),
    );
    for key in ["collection", "artifact_ref", "work_ref"] {
        paths.insert([PRESENTATION_FACTS, key].map(String::from).into());
    }
    if matches!(batch, Batch::Rename) {
        paths.insert(
            [PRESENTATION_FACTS, "original_name"]
                .map(String::from)
                .into(),
        );
    }
    assert_eq!(*summary, expected);

    // An incomplete title witness cannot establish the retained scope.
    let mut missing_type = (*summary).clone();
    let mut missing_id = (*summary).clone();
    let mut untyped = *summary;
    untyped.untyped_titles = true;
    if matches!(batch, Batch::Links(_)) {
        missing_type.title_item_ids.insert(artifact.clone());
        missing_id
            .title_types
            .extend([ARTIFACT_TYPE, CATALOG_TYPE].map(String::from));
    } else {
        assert!(missing_type.title_types.remove(CATALOG_TYPE));
        missing_id.title_item_ids.clear();
    }
    for mismatch in [missing_type, missing_id, untyped] {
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
