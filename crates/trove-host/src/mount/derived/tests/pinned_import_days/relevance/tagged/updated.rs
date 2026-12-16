use super::*;
use trove_core::library::catalog::projection::PUBLICATION_PROVIDER;
use weft_storage::items::{AddedItemRelation, MAX_ITEM_PAGE};

fn retag(work: &str, artifact: &str, binding: &str, tag: &str) -> Vec<ItemMutation> {
    let mut changes = resync(work, artifact, binding, tag);
    changes.push(ItemMutation::SetProperty {
        item: ItemRef::Id(tag.into()),
        key: PUBLICATION_PROVIDER.into(),
        value: Some(PROVIDER.into()),
    });
    changes
}

fn earlier_assertion(work: &str, tag: &str, index: u32) -> ItemMutation {
    assertion_mutation(
        format!("earlier-{index}"),
        WORK_TAG_RELATION.into(),
        ItemRef::Id(work.into()),
        ItemRef::Id(tag.into()),
        Assertion {
            source: format!("previous-{index}"),
            confirmed: true,
            role: None,
            properties: Default::default(),
        },
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_with_parallel_assertions_refreshes_only_the_retained_day() {
    let floor = now_ns();
    let f = album_fixture().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let page = f.stage_file("first.jpg", JULY_02).await;
    project_page(&f, &page, JULY_02, "first.jpg", 1, "Album").await;
    let (work, artifact, binding) = f.representation(&page.0).await;
    f.library
        .apply(
            id(),
            None,
            vec![
                earlier_assertion(&work, &f.tag, 0),
                set_display_unit(&binding, &work),
            ],
        )
        .await
        .unwrap();
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let previous = current(catalog, mount).await;
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), 2);
    assert!(before.keys().all(|path| !path.contains("Updated")));
    f.library
        .apply(id(), None, retag(&work, &artifact, &binding, &f.tag))
        .await
        .unwrap();
    let assertions = f
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work.clone(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            3,
        )
        .await
        .unwrap();
    assert_eq!(assertions.entries.len(), 2);
    assert!(assertions.entries.iter().all(|e| e.item.id == f.tag));
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    assert_eq!(
        *summary,
        ItemChangeSummary {
            existing_edges_changed: true,
            touched_item_ids: [work.clone(), artifact.clone(), f.tag.clone()].into(),
            touched_types: [WORK_TYPE, CATALOG_TYPE, ARTIFACT_TYPE, TAG_TYPE]
                .map(String::from)
                .into(),
            properties: [
                CONFIRMED_PROPERTY,
                DATE_FACTS,
                PRESENTATION_FACTS,
                PUBLICATION_PROVIDER,
                SOURCE_PROPERTY,
                SOURCE_KEY
            ]
            .map(String::from)
            .into(),
            property_paths: summary.property_paths.clone(),
            relations: [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
                .map(String::from)
                .into(),
            edge_endpoint_ids: [work.clone(), artifact, f.tag.clone(), page.0].into(),
            added_edges: [AddedItemRelation {
                relation: WORK_TAG_RELATION.into(),
                parent: work,
                child: f.tag.clone()
            }]
            .into(),
            ..Default::default()
        }
    );

    let count = f.namespace.materialization_count();
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    let next = created::complete_planned(&f, &snapshot, &previous, &refresh)
        .await
        .unwrap();
    let installed = generation::install_generation(catalog, next, Some(baseline.stamp())).await;
    let reads = f.namespace.materialization_count() - count;
    let actual = snapshot_tree(catalog, mount, installed.occurrence_id, floor).await;
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(installed.stamp())).await;
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    assert!(
        actual
            .1
            .iter()
            .any(|(path, entry)| path.starts_with("2026-07-02/")
                && path.contains("Updated")
                && entry.file.as_ref() == Some(&page.1))
    );
    assert_dirty_days(&refresh, &[2], &[2]);
    assert_eq!(reads, 3);
    drop(snapshot);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_rejects_hidden_incomplete_or_unproved_bindings() {
    enum Edit {
        HiddenTag,
        FullPage,
        DisplayTag,
        OtherOwner,
        HiddenBinding,
        ExtraProperty,
        TagTitle,
    }
    for edit in [
        Edit::HiddenTag,
        Edit::FullPage,
        Edit::DisplayTag,
        Edit::OtherOwner,
        Edit::HiddenBinding,
        Edit::ExtraProperty,
        Edit::TagTitle,
    ] {
        let f = DateFixture::new().await;
        let other = f.representation(&f.old_file).await.0;
        let seed = f
            .library
            .apply(id(), None, flat_members(&f.old_file, [JULY_02]))
            .await
            .unwrap();
        let work = if matches!(edit, Edit::OtherOwner) {
            other
        } else {
            seed.created_items["work"].clone()
        };
        let artifact = seed.created_items["member-0"].clone();
        let binding = seed.created_edges["file-0"].clone();
        let count = if matches!(edit, Edit::FullPage) {
            MAX_ITEM_PAGE - 1
        } else {
            1
        };
        let assertions = (0..count)
            .map(|i| earlier_assertion(&work, &f.tag, i))
            .collect();
        let prior = f.library.apply(id(), None, assertions).await.unwrap();
        let mut changes = retag(&work, &artifact, &binding, &f.tag);
        match edit {
            Edit::HiddenTag => {
                f.library
                    .apply(
                        id(),
                        None,
                        vec![ItemMutation::Unlink {
                            edge_id: prior.created_edges["earlier-0"].clone(),
                        }],
                    )
                    .await
                    .unwrap();
            }
            Edit::DisplayTag => {
                f.library
                    .apply(id(), None, vec![set_display_unit(&binding, &f.tag)])
                    .await
                    .unwrap();
            }
            Edit::HiddenBinding => changes.push(ItemMutation::Unlink { edge_id: binding }),
            Edit::ExtraProperty => changes.push(ItemMutation::SetProperty {
                item: ItemRef::Id(artifact),
                key: SOURCE_PROVIDER.into(),
                value: Some("other".into()),
            }),
            Edit::TagTitle => changes.push(ItemMutation::SetTitle {
                item: ItemRef::Id(f.tag.clone()),
                title: "Other label".into(),
            }),
            Edit::OtherOwner | Edit::FullPage => {}
        }
        generation::install_generation(
            &f.catalog,
            f.mount.prepare_derived(f.request.clone()).await.unwrap(),
            Some(f.root.stamp()),
        )
        .await;
        assert_full(&f, changes).await;
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_preserves_work_eligibility_filters() {
    let (definition, _) = daily_definition();
    let query = presets::date_type_query(
        definition.query.clone(),
        ItemPredicate::PropertyState {
            property: PRESENTATION_FACTS.into(),
            state: trove_core::library::ItemPropertyState::Present,
        },
    )
    .unwrap();
    let matching = QueryRegistry::new(vec![query])
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let f = DateFixture::from_definition((definition, matching)).await;
    let seed = f
        .library
        .apply(id(), None, flat_members(&f.old_file, [JULY_02]))
        .await
        .unwrap();
    let work = &seed.created_items["work"];
    f.library
        .apply(id(), None, vec![earlier_assertion(work, &f.tag, 0)])
        .await
        .unwrap();
    let baseline = generation::install_generation(
        &f.catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    let has_day = |files: &BTreeMap<String, ItemFile>| {
        files.keys().any(|path| path.starts_with("2026-07-02/"))
    };
    let mount = &f.config.mount_id;
    assert!(!has_day(
        &all_files(&f.catalog, mount, baseline.occurrence_id).await
    ));
    let changes = retag(
        work,
        &seed.created_items["member-0"],
        &seed.created_edges["file-0"],
        &f.tag,
    );
    f.library.apply(id(), None, changes).await.unwrap();
    let rebuilt = install_full_for_unproved_change(&f, &baseline).await;
    assert!(has_day(
        &all_files(&f.catalog, mount, rebuilt.occurrence_id).await
    ));
    f.close().await;
}
