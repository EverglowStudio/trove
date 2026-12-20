use super::*;
use trove_core::library::catalog::projection::PUBLICATION_PROVIDER;
use weft_storage::items::{AddedItemRelation, MAX_ITEM_PAGE};

pub(super) fn retag(work: &str, artifact: &str, binding: &str, tag: &str) -> Vec<ItemMutation> {
    let mut changes = resync(work, artifact, binding, tag);
    changes.push(ItemMutation::SetProperty {
        item: ItemRef::Id(tag.into()),
        key: PUBLICATION_PROVIDER.into(),
        value: Some(PROVIDER.into()),
    });
    changes
}

pub(super) fn other_assertion(work: &str, tag: &str, index: u32) -> ItemMutation {
    assertion_mutation(
        format!("other-{index}"),
        WORK_TAG_RELATION.into(),
        ItemRef::Id(work.into()),
        ItemRef::Id(tag.into()),
        Assertion {
            source: format!("independent-{index}"),
            confirmed: true,
            role: None,
            properties: Default::default(),
        },
    )
    .unwrap()
}

async fn assert_visible_tags(f: &DateFixture, work: &str, expected: usize) {
    let assertions = f
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work.into(),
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
    assert!(!assertions.has_more);
    assert_eq!(assertions.entries.len(), expected);
    assert!(assertions.entries.iter().all(|e| e.item.id == f.tag));
}

pub(super) fn assert_touched_summary(
    summary: &ItemChangeSummary,
    work: &str,
    artifact: &str,
    file: &str,
    tag: &str,
    provider_changed: bool,
) {
    let mut properties: BTreeSet<String> = [
        CONFIRMED_PROPERTY,
        DATE_FACTS,
        PRESENTATION_FACTS,
        PUBLICATION_PROVIDER,
        SOURCE_PROPERTY,
        SOURCE_KEY,
    ]
    .map(String::from)
    .into();
    if provider_changed {
        properties.insert(SOURCE_PROVIDER.into());
    }
    assert_eq!(
        summary,
        &ItemChangeSummary {
            existing_edges_changed: true,
            touched_item_ids: [work, artifact, tag].map(String::from).into(),
            touched_types: [WORK_TYPE, CATALOG_TYPE, ARTIFACT_TYPE, TAG_TYPE]
                .map(String::from)
                .into(),
            properties,
            property_paths: summary.property_paths.clone(),
            relations: [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
                .map(String::from)
                .into(),
            edge_endpoint_ids: [work, artifact, tag, file].map(String::from).into(),
            added_edges: [AddedItemRelation {
                relation: WORK_TAG_RELATION.into(),
                parent: work.into(),
                child: tag.into(),
            }]
            .into(),
            ..Default::default()
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_with_parallel_assertions_refreshes_only_the_retained_day() {
    Box::pin(check_parallel_assertions(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_with_two_assertions_added_in_one_batch_matches_a_full_rebuild() {
    Box::pin(check_parallel_assertions(true)).await;
}

async fn check_parallel_assertions(same_batch: bool) {
    let floor = now_ns();
    let f = album_fixture().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let page = f.stage_file("first.jpg", JULY_02).await;
    project_page(&f, &page, JULY_02, "first.jpg", 1, "Album").await;
    let (work, artifact, binding) = f.representation(&page.0).await;
    let mut setup = vec![set_display_unit(&binding, &work)];
    let mut changes = retag(&work, &artifact, &binding, &f.tag);
    let other = other_assertion(&work, &f.tag, 0);
    if same_batch {
        changes.push(other);
    } else {
        setup.push(other);
    }
    f.library.apply(id(), None, setup).await.unwrap();
    assert_visible_tags(&f, &work, usize::from(!same_batch)).await;
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let previous = current(catalog, mount).await;
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), 2);
    assert!(before.keys().all(|path| !path.contains("Updated")));
    let edit = f.library.apply(id(), None, changes).await.unwrap();
    assert_eq!(edit.created_edges.len(), 1 + usize::from(same_batch));
    assert_visible_tags(&f, &work, 2).await;
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    // Both histories collapse to one added endpoint pair.
    assert_touched_summary(&summary, &work, &artifact, &page.0, &f.tag, false);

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
            .map(|i| other_assertion(&work, &f.tag, i))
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
                            edge_id: prior.created_edges["other-0"].clone(),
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
                key: TimeField::LatestImport.property().into(),
                value: Some((JULY_02 + DAY_MS).into()),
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
    Box::pin(check_work_filter(ItemPredicate::PropertyState {
        property: PRESENTATION_FACTS.into(),
        state: trove_core::library::ItemPropertyState::Present,
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_with_a_work_provider_filter_requires_a_full_rebuild() {
    Box::pin(check_work_filter(ItemPredicate::from(ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec![SOURCE_PROVIDER.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(PROVIDER.into()),
        }],
    })))
    .await;
}

async fn check_work_filter(predicate: ItemPredicate) {
    let filters_provider = matches!(predicate, ItemPredicate::Filter { .. });
    let (definition, _) = daily_definition();
    let query = presets::date_type_query(definition.query.clone(), predicate).unwrap();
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
        .apply(id(), None, vec![other_assertion(work, &f.tag, 0)])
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
    assert_eq!(
        has_day(&all_files(&f.catalog, mount, baseline.occurrence_id).await),
        filters_provider
    );
    let mut changes = retag(
        work,
        &seed.created_items["member-0"],
        &seed.created_edges["file-0"],
        &f.tag,
    );
    if filters_provider {
        // The same keys can also remove the Work from a saved selection.
        changes.push(created::set_provider(work, "different"));
    }
    let previous = current(&f.catalog, mount).await;
    f.library.apply(id(), None, changes).await.unwrap();
    {
        let snapshot = f.pin().await;
        let summary = resync_summary(&f, &previous, &snapshot.input).await;
        assert_touched_summary(
            &summary,
            work,
            &seed.created_items["member-0"],
            &f.old_file,
            &f.tag,
            filters_provider,
        );
    }
    let rebuilt = install_full_for_unproved_change(&f, &baseline).await;
    assert_eq!(
        has_day(&all_files(&f.catalog, mount, rebuilt.occurrence_id).await),
        !filters_provider
    );
    f.close().await;
}
