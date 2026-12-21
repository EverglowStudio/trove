use super::*;
use trove_core::library::catalog::{
    AUTHOR_TYPE, AUTHORED_RELATION, EXTERNAL_ID_PROPERTY, projection::PUBLICATION_PROVIDER,
    record_mutation,
};

mod combined;
mod mixed;
mod multiple;

fn new_tag(temp: &str, title: &str) -> ItemMutation {
    record_mutation(
        temp.into(),
        Record {
            type_id: TAG_TYPE.into(),
            title: title.into(),
            external_id: Some(ExternalId {
                namespace: PROVIDER.into(),
                value: temp.into(),
            }),
            properties: [
                (SOURCE_PROVIDER.into(), PROVIDER.into()),
                (PUBLICATION_PROVIDER.into(), PROVIDER.into()),
            ]
            .into(),
        },
    )
    .unwrap()
}

pub(super) fn create_tag_and_resync(
    work: &str,
    artifact: &str,
    binding: &str,
) -> Vec<ItemMutation> {
    let mut changes = vec![
        new_tag("fresh", "New label"),
        ItemMutation::SetTitle {
            item: ItemRef::Id(artifact.into()),
            title: "Revised member".into(),
        },
    ];
    changes.extend(resync_to(
        work,
        artifact,
        binding,
        ItemRef::Temp("fresh".into()),
    ));
    changes
}

pub(super) fn set_provider(item: &str, provider: &str) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(item.into()),
        key: SOURCE_PROVIDER.into(),
        value: Some(provider.into()),
    }
}

fn assert_created_summary(
    s: &ItemChangeSummary,
    work: &str,
    artifact: &str,
    file: &str,
    tags: &[&str],
    retitled_artifact: bool,
) {
    assert!(s.existing_edges_changed && s.lifecycle_membership);
    assert!(!s.files_changed && !s.edge_reparented && !s.definitions_changed);
    assert!(!s.items_overflow && !s.edges_overflow && !s.sets_overflow);
    assert!(s.untyped_item_ids.is_empty() && !s.untyped_membership && !s.untyped_titles);
    assert!(!s.removed_membership_types_unknown && s.removed_membership_types.is_empty());
    assert!(s.file_item_ids.is_empty());
    assert_eq!(s.created_item_ids.len(), tags.len());
    assert_eq!(
        s.created_item_ids,
        tags.iter()
            .copied()
            .map(String::from)
            .collect::<BTreeSet<_>>()
    );
    assert_eq!(s.membership_item_ids, s.created_item_ids);
    let mut ids = s.created_item_ids.clone();
    assert!(ids.insert(work.into()));
    assert!(ids.insert(artifact.into()));
    assert_eq!(s.touched_item_ids, ids);
    assert!(ids.insert(file.into()));
    assert_eq!(s.edge_endpoint_ids, ids);
    assert_eq!(
        s.touched_types,
        [ARTIFACT_TYPE, CATALOG_TYPE, TAG_TYPE, WORK_TYPE]
            .map(String::from)
            .into()
    );
    assert_eq!(
        s.membership_types,
        [CATALOG_TYPE, TAG_TYPE].map(String::from).into()
    );
    if retitled_artifact {
        let mut titles = s.created_item_ids.clone();
        assert!(titles.insert(artifact.into()));
        assert_eq!(s.title_item_ids, titles);
        assert_eq!(
            s.title_types,
            [ARTIFACT_TYPE, CATALOG_TYPE, TAG_TYPE]
                .map(String::from)
                .into()
        );
    } else {
        assert_eq!(s.title_item_ids, s.created_item_ids);
        assert_eq!(s.title_types, s.membership_types);
    }
    assert_eq!(
        s.relations,
        [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
            .map(String::from)
            .into()
    );
    assert_eq!(s.added_edges.len(), tags.len());
    for tag in tags {
        assert!(
            s.added_edges
                .iter()
                .any(|edge| edge.relation == WORK_TAG_RELATION
                    && edge.parent == work
                    && edge.child == *tag)
        );
    }
    assert_eq!(
        s.properties,
        [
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
        .into()
    );
}

#[derive(Debug)]
enum CalendarEdit {
    TagTitleOnly,
    TwoTagTitles,
    TagAndArtifactTitle,
    TwoTagsAndArtifactTitle,
    ProviderRegrouping,
    TouchedTagProviderRegrouping,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_without_artifact_title_refreshes_only_the_retained_day() {
    Box::pin(check_calendar(CalendarEdit::TagTitleOnly)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_new_tags_refresh_only_the_retained_day() {
    Box::pin(check_calendar(CalendarEdit::TwoTagTitles)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_and_artifact_title_refresh_only_the_two_retained_days() {
    Box::pin(check_calendar(CalendarEdit::TagAndArtifactTitle)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_new_tags_and_artifact_title_refresh_only_the_two_retained_days() {
    Box::pin(check_calendar(CalendarEdit::TwoTagsAndArtifactTitle)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_with_provider_regrouping_removes_the_old_split_directory() {
    Box::pin(check_calendar(CalendarEdit::ProviderRegrouping)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn touched_tag_with_provider_regrouping_removes_the_old_split_directory() {
    Box::pin(check_calendar(CalendarEdit::TouchedTagProviderRegrouping)).await;
}

async fn creator_fixture() -> DateFixture {
    let (daily, _) = daily_definition();
    let mut grouped = daily.providers[0].clone();
    grouped.group_as_work_in_date_type = true;
    grouped.date_creator_split_at = None;
    let mut creator = grouped.clone();
    creator.id = "album".into();
    creator.group_as_work_in_date_type = false;
    creator.date_creator_split_at = Some(1);
    let definition = presets::date_type_with_providers(&[creator, grouped]);
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    DateFixture::from_definition((definition, matching)).await
}

async fn check_calendar(case: CalendarEdit) {
    let tag_title_only = matches!(
        case,
        CalendarEdit::TagTitleOnly | CalendarEdit::TwoTagTitles
    );
    let two_tags = matches!(
        case,
        CalendarEdit::TwoTagTitles | CalendarEdit::TwoTagsAndArtifactTitle
    );
    let touched_tag = matches!(case, CalendarEdit::TouchedTagProviderRegrouping);
    let regroup = touched_tag || matches!(case, CalendarEdit::ProviderRegrouping);
    let (days, expected_files, expected_reads): (&[u8], usize, usize) = match case {
        CalendarEdit::TagTitleOnly | CalendarEdit::TwoTagTitles => (&[2], 2, 3),
        CalendarEdit::TagAndArtifactTitle | CalendarEdit::TwoTagsAndArtifactTitle => {
            (&[2, 3], 15, 6)
        }
        CalendarEdit::ProviderRegrouping | CalendarEdit::TouchedTagProviderRegrouping => {
            (&[2, 3], 16, 7)
        }
    };
    let floor = now_ns();
    let f = if regroup {
        creator_fixture().await
    } else {
        album_fixture().await
    };
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    let a = f.stage_file("first.jpg", JULY_02).await;
    project_page(&f, &a, JULY_02, "first.jpg", 1, "Album").await;
    let (work, artifact, binding) = f.representation(&a.0).await;
    let mut changes = if touched_tag {
        updated::retag(&work, &artifact, &binding, &f.tag)
    } else {
        create_tag_and_resync(&work, &artifact, &binding)
    };
    if two_tags {
        changes.extend(multiple::second_tag(&work));
    }
    let b;
    let mut pages = vec![("2026-07-02/", &a.1)];
    if tag_title_only {
        // One retained child with an explicit reference to its Work.
        f.library
            .apply(id(), None, vec![set_display_unit(&binding, &work)])
            .await
            .unwrap();
        changes.retain(|mutation| !matches!(mutation, ItemMutation::SetTitle { .. }));
    } else {
        b = f.stage_file("second.jpg", JULY_02 + DAY_MS).await;
        project_page(&f, &b, JULY_02 + DAY_MS, "second.jpg", 2, "Album").await;
        pages.push(("2026-07-03/", &b.1));
        f.library
            .apply(
                id(),
                None,
                flat_members(&f.old_file, (3..15).map(|i| JULY_01 + i * DAY_MS)),
            )
            .await
            .unwrap();
    }
    if regroup {
        // Two members exceed the creator threshold. Moving one into the
        // other provider's Work branch leaves its untouched peer flat.
        let peer = f.stage_file("peer.jpg", JULY_02).await;
        project_page(&f, &peer, JULY_02, "peer.jpg", 3, "Album").await;
        f.library
            .apply(
                id(),
                None,
                vec![
                    record_mutation(
                        "creator".into(),
                        Record {
                            type_id: AUTHOR_TYPE.into(),
                            title: "Artist".into(),
                            external_id: None,
                            properties: Default::default(),
                        },
                    )
                    .unwrap(),
                    assertion_mutation(
                        "authored".into(),
                        AUTHORED_RELATION.into(),
                        ItemRef::Temp("creator".into()),
                        ItemRef::Id(work.clone()),
                        Assertion {
                            source: PROVIDER.into(),
                            confirmed: true,
                            role: Some("creator".into()),
                            properties: Default::default(),
                        },
                    )
                    .unwrap(),
                ],
            )
            .await
            .unwrap();
        changes.push(set_provider(&artifact, PROVIDER));
    }
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), expected_files);
    let old = before.iter().find(|(_, file)| *file == &a.1).unwrap().0;
    let old_group = old.rsplit_once('/').unwrap().0;
    if regroup {
        assert_eq!(
            old_group.split('/').count(),
            4,
            "expected day/other/creator/work"
        );
    }
    let control = lookup_path(catalog, mount, &baseline, CONTROL)
        .await
        .unwrap();
    let previous = current(catalog, mount).await;
    let plan = decode_plan(&previous.plan).unwrap();
    let footprint = ViewFootprint::of(&plan, &plan.root).unwrap();
    assert!(footprint.has_adaptive && footprint.structural_properties.contains(SOURCE_PROVIDER));
    let edit = f.library.apply(id(), None, changes).await.unwrap();
    let snapshot = f.pin().await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    if touched_tag {
        updated::assert_touched_summary(&summary, &work, &artifact, &a.0, &f.tag, true);
    } else {
        let mut tags = vec![edit.created_items["fresh"].as_str()];
        if two_tags {
            tags.push(&edit.created_items["second"]);
        }
        assert_created_summary(&summary, &work, &artifact, &a.0, &tags, !tag_title_only);
    }

    let mut mismatch = *summary;
    if touched_tag {
        // A source provider edit cannot replace a required property.
        assert!(mismatch.properties.remove(PUBLICATION_PROVIDER));
    } else if matches!(case, CalendarEdit::TwoTagsAndArtifactTitle) {
        // The right count and types alone cannot prove which IDs were renamed.
        assert!(
            mismatch
                .title_item_ids
                .remove(&edit.created_items["second"])
        );
        assert!(mismatch.title_item_ids.insert(work.clone()));
    } else if tag_title_only {
        assert!(mismatch.title_types.insert(ARTIFACT_TYPE.into()));
    } else {
        assert!(mismatch.title_types.remove(ARTIFACT_TYPE));
    }
    assert!(
        f.namespace
            .summary_requires_full_for_test(plan, snapshot.input.clone(), mismatch)
            .await
    );

    // Execute either production decision before asserting locality, so this
    // fixture also measures the unmodified planner with only the test patch.
    let count = f.namespace.materialization_count();
    let start = Instant::now();
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    let planned = start.elapsed();
    let next = complete_planned(&f, &snapshot, &previous, &refresh).await;
    let installed =
        generation::install_generation(catalog, next.unwrap(), Some(baseline.stamp())).await;
    let elapsed = start.elapsed();
    let reads = f.namespace.materialization_count() - count;
    let unchanged = lookup_path(catalog, mount, &installed, CONTROL)
        .await
        .unwrap();
    let clean = lookup_path(catalog, mount, &installed, "2026-07-01/other")
        .await
        .unwrap();
    let actual = snapshot_tree(catalog, mount, installed.occurrence_id, floor).await;
    let count = f.namespace.materialization_count();
    let start = Instant::now();
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(installed.stamp())).await;
    let full_reads = f.namespace.materialization_count() - count;
    eprintln!(
        "tag {case:?} partial={} plan={planned:?} refresh={elapsed:?} materializations={reads} full={:?} materializations={full_reads}",
        matches!(refresh, DerivedRefresh::Partial { .. }),
        start.elapsed()
    );
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    assert!(!actual.1.contains_key(old_group));
    assert!(!actual.1.contains_key(old));
    assert!(actual.1["2026-07-02"].semantic_mtime_ns.is_some());
    assert_eq!(
        actual.1.values().filter(|e| e.file.is_some()).count(),
        before.len()
    );
    if regroup {
        let creator = old_group.rsplit_once('/').unwrap().0;
        let day = actual
            .1
            .iter()
            .filter(|(path, entry)| path.starts_with("2026-07-02/") && entry.file.is_some())
            .collect::<Vec<_>>();
        assert_eq!(day.len(), 2);
        assert!(day.iter().all(|(path, _)| path.split('/').count() == 4));
        assert!(
            day.iter()
                .any(|(path, e)| path.rsplit_once('/').unwrap().0 == creator
                    && e.file.as_ref() != Some(&a.1))
        );
        assert!(
            day.iter()
                .any(|(path, e)| path.rsplit_once('/').unwrap().0 != creator
                    && e.file.as_ref() == Some(&a.1))
        );
    } else {
        for (day, file) in pages {
            assert!(actual.1.iter().any(|(path, e)| path.starts_with(day)
                && path.contains("Updated")
                && e.file.as_ref() == Some(file)));
        }
    }
    let DerivedRefresh::Partial { root_append, .. } = &refresh else {
        panic!("expected a local refresh of July {days:?}");
    };
    assert_dirty_days(&refresh, days, days);
    assert_eq!(root_append.as_ref().unwrap().entries.len(), days.len());
    assert_eq!(reads, expected_reads);
    assert!(reads < full_reads);
    assert!(weft_mount_catalog::shared_occurrence_ordinal(clean.occurrence_id).is_some());
    assert_eq!(unchanged.file_id, control.file_id);
    assert_eq!(unchanged.native_incarnation, control.native_incarnation);
    drop(snapshot);
    f.close().await;
}

pub(super) async fn complete_planned(
    f: &DateFixture,
    snapshot: &DerivedSnapshot<'_>,
    previous: &DerivedBinding,
    refresh: &DerivedRefresh,
) -> CatalogResult<GenerationRootRef> {
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    match refresh {
        DerivedRefresh::Partial { .. } => {
            complete(catalog, mount, &f.request, snapshot, previous, refresh)
                .await
                .1
        }
        DerivedRefresh::Full(plan) => {
            let candidate = catalog
                .begin_derived_using(mount, &f.request, Some(snapshot))
                .await
                .unwrap();
            catalog
                .complete_derived_using(mount, &candidate.binding, plan, None, Some(snapshot))
                .await
        }
        DerivedRefresh::Unchanged(_) => panic!("expected a metadata refresh"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_preserves_work_provider_and_title_filters() {
    for predicate in [
        ItemPredicate::from(ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec![SOURCE_PROVIDER.into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String(PROVIDER.into()),
            }],
        }),
        ItemPredicate::Title {
            value: "Publication".into(),
            prefix: false,
        },
    ] {
        let filters_provider = matches!(predicate, ItemPredicate::Filter { .. });
        let (definition, _) = daily_definition();
        let query = presets::date_type_query(definition.query.clone(), predicate).unwrap();
        let matching = QueryRegistry::new(vec![query])
            .unwrap()
            .compile(&definition.query)
            .unwrap();
        let f = DateFixture::from_definition((definition, matching)).await;
        let catalog = &f.catalog;
        let mount = &f.config.mount_id;
        let seed = f
            .library
            .apply(id(), None, flat_members(&f.old_file, [JULY_02]))
            .await
            .unwrap();
        let work = &seed.created_items["work"];
        let artifact = &seed.created_items["member-0"];
        let mut changes = create_tag_and_resync(work, artifact, &seed.created_edges["file-0"]);
        if filters_provider {
            // The same set of changed keys can remove an entire Work.
            changes.push(set_provider(work, "different"));
        }
        let baseline = generation::install_generation(
            catalog,
            f.mount.prepare_derived(f.request.clone()).await.unwrap(),
            Some(f.root.stamp()),
        )
        .await;
        let has_member = |files: &BTreeMap<String, ItemFile>| {
            files.keys().any(|path| path.starts_with("2026-07-02/"))
        };
        assert!(has_member(
            &all_files(catalog, mount, baseline.occurrence_id).await
        ));
        let previous = current(catalog, mount).await;
        let edit = f.library.apply(id(), None, changes).await.unwrap();
        {
            let snapshot = f.pin().await;
            let summary = resync_summary(&f, &previous, &snapshot.input).await;
            assert_created_summary(
                &summary,
                work,
                artifact,
                &f.old_file,
                &[&edit.created_items["fresh"]],
                true,
            );
        }
        let rebuilt = install_full_for_unproved_change(&f, &baseline).await;
        assert_eq!(
            has_member(&all_files(catalog, mount, rebuilt.occurrence_id).await),
            !filters_provider
        );
        f.close().await;
    }
}

#[tokio::test]
async fn new_tag_cannot_be_a_display_target_in_the_pinned_version() {
    let f = DateFixture::new().await;
    let (work, artifact, binding) = f.representation(&f.old_file).await;
    let previous = current(&f.catalog, &f.config.mount_id).await;
    let edit = f
        .library
        .apply(
            id(),
            None,
            create_tag_and_resync(&work, &artifact, &binding),
        )
        .await
        .unwrap();
    // Local UUIDs are allocated during Create. The next commit can use the
    // new ID on an existing binding. A split prefix still reads the final pin.
    f.library
        .apply(
            id(),
            None,
            vec![set_display_unit(&binding, &edit.created_items["fresh"])],
        )
        .await
        .unwrap();
    let snapshot = f.pin().await;
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + 2
    );
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(matches!(refresh, DerivedRefresh::Full(_)));
    drop(snapshot);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_tag_rejects_unproved_roles_visibility_and_partition_changes() {
    enum Edit {
        AuthorTag,
        HiddenBinding,
        WorkTitle,
        ImportDay,
    }
    for edit in [
        Edit::AuthorTag,
        Edit::HiddenBinding,
        Edit::WorkTitle,
        Edit::ImportDay,
    ] {
        let f = DateFixture::new().await;
        let (work, artifact, binding) = f.representation(&f.old_file).await;
        let mut changes = create_tag_and_resync(&work, &artifact, &binding);
        changes.push(match edit {
            Edit::AuthorTag => ItemMutation::AddType {
                item: ItemRef::Temp("fresh".into()),
                type_id: AUTHOR_TYPE.into(),
            },
            Edit::HiddenBinding => ItemMutation::Unlink { edge_id: binding },
            Edit::WorkTitle => ItemMutation::SetTitle {
                item: ItemRef::Id(work),
                title: "Another Work".into(),
            },
            Edit::ImportDay => ItemMutation::SetProperty {
                item: ItemRef::Id(artifact),
                key: TimeField::LatestImport.property().into(),
                value: Some(JULY_02.into()),
            },
        });
        assert_full(&f, changes).await;
        f.close().await;
    }
}
