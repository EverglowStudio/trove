use super::*;
use std::time::Instant;
use trove_core::library::catalog::{
    ARTIFACT_TYPE, Assertion, CATALOG_TYPE, CONFIRMED_PROPERTY, SOURCE_PROPERTY, WORK_TAG_RELATION,
    WORK_TYPE, assertion_mutation,
    facts::{DATE_FACTS, DISPLAY_UNIT_REF, PRESENTATION_FACTS, SOURCE_KEY},
};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
use weft_storage::items::{ItemChangeDelta, ItemChangeSummary, MAX_CHANGE_SUMMARY_IDS};

mod created;
mod scope;
mod updated;

fn resync(work: &str, artifact: &str, binding: &str, tag: &str) -> Vec<ItemMutation> {
    resync_to(work, artifact, binding, ItemRef::Id(tag.into()))
}

fn resync_to(work: &str, artifact: &str, binding: &str, tag: ItemRef) -> Vec<ItemMutation> {
    vec![
        ItemMutation::SetProperty {
            item: ItemRef::Id(work.into()),
            key: PRESENTATION_FACTS.into(),
            value: Some(serde_json::json!({"collection": "Updated", "mime_observations": []})),
        },
        ItemMutation::SetProperty {
            item: ItemRef::Id(artifact.into()),
            key: DATE_FACTS.into(),
            value: Some(serde_json::json!({})),
        },
        ItemMutation::EditEdgeProperties {
            edge_id: binding.into(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: SOURCE_KEY.into(),
                value: ItemPropertyValue::Json("updated".into()),
            }],
        },
        assertion_mutation(
            "tag".into(),
            WORK_TAG_RELATION.into(),
            ItemRef::Id(work.into()),
            tag,
            Assertion {
                source: PROVIDER.into(),
                confirmed: true,
                role: None,
                properties: Default::default(),
            },
        )
        .unwrap(),
    ]
}

async fn resync_summary(
    f: &DateFixture,
    previous: &DerivedBinding,
    target: &DerivedInputVersion,
) -> Box<ItemChangeSummary> {
    let from = previous.input.version.clone();
    let to = target.version.clone();
    assert_eq!(to.change_head, from.change_head + 1);
    let space = f.space.clone();
    f.namespace
        .owner
        .storage(move |store| {
            Box::pin(async move {
                let ItemChangeDelta::Summary(summary) =
                    store.item_change_summary(&space, &from, &to).await.unwrap()
                else {
                    panic!("expected one complete summary")
                };
                Ok(summary)
            })
        })
        .await
        .unwrap()
}

async fn assert_resync_summary(
    f: &DateFixture,
    previous: &DerivedBinding,
    target: &DerivedInputVersion,
    work: &str,
    artifact: &str,
    file: &str,
) {
    let summary = resync_summary(f, previous, target).await;
    assert!(summary.created_item_ids.is_empty());
    assert_eq!(
        summary.touched_item_ids,
        BTreeSet::from([work.into(), artifact.into()])
    );
    assert_eq!(
        summary.touched_types,
        [WORK_TYPE, CATALOG_TYPE, ARTIFACT_TYPE]
            .map(String::from)
            .into()
    );
    assert_eq!(
        summary.properties,
        [
            CONFIRMED_PROPERTY,
            DATE_FACTS,
            PRESENTATION_FACTS,
            SOURCE_PROPERTY,
            SOURCE_KEY
        ]
        .map(String::from)
        .into()
    );
    assert!(summary.existing_edges_changed && !summary.edge_reparented);
    assert_eq!(
        summary.relations,
        [ARTIFACT_FILE_RELATION, WORK_TAG_RELATION]
            .map(String::from)
            .into()
    );
    assert_eq!(summary.added_edges.len(), 1);
    let edge = summary.added_edges.first().unwrap();
    assert_eq!(edge.relation, WORK_TAG_RELATION);
    assert_eq!(edge.parent, work);
    assert_eq!(edge.child, f.tag);
    assert_eq!(
        summary.edge_endpoint_ids,
        BTreeSet::from([work.into(), artifact.into(), file.into(), f.tag.clone()])
    );
    assert!(
        !summary.files_changed && !summary.lifecycle_membership && !summary.definitions_changed
    );
    assert!(summary.membership_item_ids.is_empty());
    assert!(summary.untyped_item_ids.is_empty());
    assert!(summary.title_item_ids.is_empty());
    assert!(!summary.items_overflow && !summary.edges_overflow && !summary.sets_overflow);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tagged_resync_refreshes_the_work_and_its_existing_siblings() {
    let floor = now_ns();
    let f = album_fixture().await;
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    let a = f.stage_file("first.jpg", JULY_02).await;
    let b = f.stage_file("second.jpg", JULY_02 + DAY_MS).await;
    project_page(&f, &a, JULY_02, "first.jpg", 1, "Album").await;
    project_page(&f, &b, JULY_02 + DAY_MS, "second.jpg", 2, "Album").await;
    let (work, artifact, binding) = f.representation(&a.0).await;
    f.library
        .apply(
            id(),
            None,
            flat_members(&f.old_file, (3..15).map(|i| JULY_01 + i * DAY_MS)),
        )
        .await
        .unwrap();
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), 15);
    assert!(before.keys().all(|path| !path.contains("Updated")));
    let previous = current(catalog, mount).await;
    let control = lookup_path(catalog, mount, &baseline, CONTROL)
        .await
        .unwrap();
    f.library
        .apply(id(), None, resync(&work, &artifact, &binding, &f.tag))
        .await
        .unwrap();
    let snapshot = f.pin().await;
    assert_resync_summary(&f, &previous, &snapshot.input, &work, &artifact, &a.0).await;

    let count = f.namespace.materialization_count();
    let start = Instant::now();
    // The Work's collection also renames the untouched page on July 3.
    let refresh = partial_plan(&snapshot, &previous, &[2, 3], &[2, 3], true).await;
    let planned = start.elapsed();
    let (_, result) = complete(catalog, mount, &f.request, &snapshot, &previous, &refresh).await;
    let partial =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let elapsed = start.elapsed();
    let reads = f.namespace.materialization_count() - count;
    let unchanged = lookup_path(catalog, mount, &partial, CONTROL)
        .await
        .unwrap();
    assert_eq!(unchanged.file_id, control.file_id);
    assert_eq!(unchanged.native_incarnation, control.native_incarnation);
    let actual = snapshot_tree(catalog, mount, partial.occurrence_id, floor).await;
    assert_eq!(actual.1.values().filter(|e| e.file.is_some()).count(), 15);
    assert!(actual.1["2026-07-02"].semantic_mtime_ns.is_some());
    for file in [&a.1, &b.1] {
        assert!(
            actual
                .1
                .iter()
                .any(|(path, entry)| path.contains("Updated") && entry.file.as_ref() == Some(file))
        );
    }
    let count = f.namespace.materialization_count();
    let start = Instant::now();
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(partial.stamp())).await;
    eprintln!(
        "tagged resync planned={planned:?} partial={elapsed:?} materializations={reads} full={:?} materializations={}",
        start.elapsed(),
        f.namespace.materialization_count() - count
    );
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    // Only each affected day, its "other" directory and its album were re-read.
    assert_eq!(reads, 6);
    drop(snapshot);
    f.close().await;
}

enum DisplayReference {
    Sibling,
    Moved,
    OtherWork,
    Artifact,
}

fn set_display_unit(binding: &str, target: &str) -> ItemMutation {
    ItemMutation::EditEdgeProperties {
        edge_id: binding.into(),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: DISPLAY_UNIT_REF.into(),
            value: ItemPropertyValue::Json(target.into()),
        }],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tagged_resync_requires_coverage_of_explicit_display_references() {
    for reference in [
        DisplayReference::Moved,
        DisplayReference::OtherWork,
        DisplayReference::Artifact,
        DisplayReference::Sibling,
    ] {
        Box::pin(check_display_reference(reference)).await;
    }
}

async fn check_display_reference(reference: DisplayReference) {
    let floor = now_ns();
    let f = DateFixture::new().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let (other, _, _) = f.representation(&f.old_file).await;
    let siblings = matches!(
        reference,
        DisplayReference::Moved | DisplayReference::Sibling
    );
    let seed = f
        .library
        .apply(
            id(),
            None,
            flat_members(
                &f.old_file,
                [JULY_02]
                    .into_iter()
                    .chain(siblings.then_some(JULY_02 + DAY_MS)),
            ),
        )
        .await
        .unwrap();
    let work = &seed.created_items["work"];
    let artifact = &seed.created_items["member-0"];
    let binding = &seed.created_edges["file-0"];
    let second = if siblings {
        seed.created_edges["file-1"].clone()
    } else {
        let other = f
            .library
            .apply(id(), None, flat_members(&f.old_file, [JULY_02 + DAY_MS]))
            .await
            .unwrap();
        other.created_edges["file-0"].clone()
    };
    let mut changes = resync(work, artifact, binding, &f.tag);
    let display = if matches!(reference, DisplayReference::Artifact) {
        // The Ref property does not constrain its target to Works.
        changes.push(ItemMutation::SetProperty {
            item: ItemRef::Id(artifact.clone()),
            key: PRESENTATION_FACTS.into(),
            value: Some(serde_json::json!({"collection": "Updated", "mime_observations": []})),
        });
        artifact
    } else {
        work
    };
    f.library
        .apply(id(), None, vec![set_display_unit(&second, display)])
        .await
        .unwrap();
    if matches!(reference, DisplayReference::Moved) {
        // Move the membership before installing the baseline. The explicit
        // display unit survives, but the old parent has no retained edge.
        f.library
            .apply(
                id(),
                None,
                vec![ItemMutation::MoveEdge {
                    edge_id: seed.created_edges["work-1"].clone(),
                    parent: ItemRef::Id(other),
                    order: ItemOrderTarget::End,
                }],
            )
            .await
            .unwrap();
    }
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    let old = before
        .keys()
        .find(|path| path.starts_with("2026-07-03/"))
        .unwrap();
    assert!(!old.contains("Updated"));
    let previous = current(catalog, mount).await;
    f.library.apply(id(), None, changes).await.unwrap();
    let snapshot = f.pin().await;
    assert_resync_summary(&f, &previous, &snapshot.input, work, artifact, &f.old_file).await;
    let result = if matches!(reference, DisplayReference::Sibling) {
        let refresh = partial_plan(&snapshot, &previous, &[2, 3], &[], true).await;
        complete(catalog, mount, &f.request, &snapshot, &previous, &refresh)
            .await
            .1
    } else {
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        let DerivedRefresh::Full(plan) = refresh else {
            panic!("a display reference outside the retained siblings requires a rebuild")
        };
        let candidate = catalog
            .begin_derived_using(mount, &f.request, Some(&snapshot))
            .await
            .unwrap();
        catalog
            .complete_derived_using(mount, &candidate.binding, &plan, None, Some(&snapshot))
            .await
    };
    let installed =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let actual = snapshot_tree(catalog, mount, installed.occurrence_id, floor).await;
    assert!(!actual.1.contains_key(old));
    assert!(
        actual
            .1
            .keys()
            .any(|path| path.starts_with("2026-07-03/") && path.contains("Updated"))
    );
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(installed.stamp())).await;
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    drop(snapshot);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tagged_resync_rechecks_work_eligibility() {
    use trove_core::library::{ItemPropertyState, ItemRelationDirection};
    let tagged = ItemPredicate::Exists {
        relation: WORK_TAG_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: Default::default(),
        target_predicate: Box::default(),
    };
    for (predicate, creates_tag) in [
        (tagged.clone(), false),
        (tagged, true),
        (
            ItemPredicate::PropertyState {
                property: PRESENTATION_FACTS.into(),
                state: ItemPropertyState::Present,
            },
            false,
        ),
    ] {
        let f = DateFixture::new().await;
        let catalog = &f.catalog;
        let mount = &f.config.mount_id;
        let seed = f
            .library
            .apply(id(), None, flat_members(&f.old_file, [JULY_02]))
            .await
            .unwrap();
        let work = &seed.created_items["work"];
        let member = &seed.created_items["member-0"];
        let binding = &seed.created_edges["file-0"];
        let changes = if creates_tag {
            created::create_tag_and_resync(work, member, binding)
        } else {
            resync(work, member, binding, &f.tag)
        };
        let mut request = f.request.clone();
        let definition = decode_plan(&request.plan).unwrap().definition;
        let query = presets::date_type_query(definition.query.clone(), predicate).unwrap();
        let plan = Views::new(
            &f.library,
            QueryRegistry::new(vec![query]).unwrap(),
            vec![definition.clone()],
        )
        .unwrap()
        .open(&definition.identity)
        .await
        .unwrap();
        request.plan = mount_plan(&plan, &plan.root).unwrap();
        let baseline = generation::install_generation(
            catalog,
            f.mount.prepare_derived(request.clone()).await.unwrap(),
            Some(f.root.stamp()),
        )
        .await;
        let before = all_files(catalog, mount, baseline.occurrence_id).await;
        assert!(before.keys().all(|path| !path.starts_with("2026-07-02/")));
        let previous = current(catalog, mount).await;
        f.library.apply(id(), None, changes).await.unwrap();
        let target = DerivedInputVersion {
            space: f.space.clone(),
            version: (&f.library.state().await.unwrap()).into(),
        };
        let refresh = f.namespace.plan_refresh(&previous, &target).await.unwrap();
        assert!(matches!(refresh, DerivedRefresh::Full(_)));
        let rebuilt = generation::install_generation(
            catalog,
            f.mount.prepare_derived(request).await.unwrap(),
            Some(baseline.stamp()),
        )
        .await;
        let after = all_files(catalog, mount, rebuilt.occurrence_id).await;
        assert!(
            after
                .keys()
                .any(|path| path.starts_with("2026-07-02/") && path.contains("Updated"))
        );
        f.close().await;
    }
}

#[tokio::test]
async fn tagged_resync_cannot_reuse_the_old_import_day_after_a_move() {
    let f = DateFixture::new().await;
    let (work, artifact, binding) = f.representation(&f.old_file).await;
    let mut changes = resync(&work, &artifact, &binding, &f.tag);
    changes.push(ItemMutation::SetProperty {
        item: ItemRef::Id(artifact),
        key: TimeField::LatestImport.property().into(),
        value: Some(JULY_02.into()),
    });
    f.library.apply(id(), None, changes).await.unwrap();
    let rebuilt = install_full_for_unproved_change(&f, &f.root).await;
    let files = all_files(&f.catalog, &f.config.mount_id, rebuilt.occurrence_id).await;
    assert_eq!(files.len(), 1);
    assert!(files.keys().all(|path| path.starts_with("2026-07-02/")));
    f.close().await;
}

async fn assert_full(f: &DateFixture, changes: Vec<ItemMutation>) {
    let previous = current(&f.catalog, &f.config.mount_id).await;
    f.library.apply(id(), None, changes).await.unwrap();
    let snapshot = f.pin().await;
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + 1
    );
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(matches!(refresh, DerivedRefresh::Full(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tagged_resync_requires_exclusive_roles_including_existing_siblings() {
    use trove_core::library::catalog::AUTHOR_TYPE;
    enum Role {
        AuthorTag,
        AuthorSibling,
        UnknownSibling,
    }
    for role in [Role::AuthorTag, Role::AuthorSibling, Role::UnknownSibling] {
        let f = DateFixture::new().await;
        let seed = f
            .library
            .apply(
                id(),
                None,
                flat_members(&f.old_file, [JULY_02, JULY_02 + DAY_MS]),
            )
            .await
            .unwrap();
        let sibling = ItemRef::Id(seed.created_items["member-1"].clone());
        let setup = match role {
            Role::AuthorTag => vec![ItemMutation::AddType {
                item: ItemRef::Id(f.tag.clone()),
                type_id: AUTHOR_TYPE.into(),
            }],
            Role::AuthorSibling => vec![ItemMutation::AddType {
                item: sibling,
                type_id: AUTHOR_TYPE.into(),
            }],
            // Tombstones still participate in the retained membership proof.
            Role::UnknownSibling => vec![
                ItemMutation::Unlink {
                    edge_id: seed.created_edges["work-1"].clone(),
                },
                ItemMutation::Unlink {
                    edge_id: seed.created_edges["file-1"].clone(),
                },
                ItemMutation::RemoveType {
                    item: sibling,
                    type_id: ARTIFACT_TYPE.into(),
                },
            ],
        };
        f.library.apply(id(), None, setup).await.unwrap();
        // The role change predates the edit. It is absent from the change summary.
        generation::install_generation(
            &f.catalog,
            f.mount.prepare_derived(f.request.clone()).await.unwrap(),
            Some(f.root.stamp()),
        )
        .await;
        let changes = resync(
            &seed.created_items["work"],
            &seed.created_items["member-0"],
            &seed.created_edges["file-0"],
            &f.tag,
        );
        assert_full(&f, changes).await;
        f.close().await;
    }
}

#[tokio::test]
async fn tagged_resync_counts_all_endpoints_towards_the_member_limit() {
    // The Work, Tag and File take the union one ID over the limit.
    check_retained_limit(MAX_CHANGE_SUMMARY_IDS - 2, 0).await;
}

#[tokio::test]
async fn tagged_resync_charges_display_references_to_the_same_edge_limit() {
    // All IDs fit. Member edges, tag assertions and display references share one cap.
    check_retained_limit(MAX_CHANGE_SUMMARY_IDS - 3, 4).await;
}

async fn check_retained_limit(members: usize, references: usize) {
    let f = DateFixture::new().await;
    let days = std::iter::repeat_n(JULY_02, members);
    let seed = f
        .library
        .apply(id(), None, flat_members(&f.old_file, days))
        .await
        .unwrap();
    if references > 0 {
        let refs = (0..references)
            .map(|i| {
                set_display_unit(
                    &seed.created_edges[&format!("file-{i}")],
                    &seed.created_items["work"],
                )
            })
            .collect();
        f.library.apply(id(), None, refs).await.unwrap();
    }
    generation::install_generation(
        &f.catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    let changes = resync(
        &seed.created_items["work"],
        &seed.created_items["member-0"],
        &seed.created_edges["file-0"],
        &f.tag,
    );
    assert_full(&f, changes).await;
    f.close().await;
}

#[tokio::test]
async fn tagged_resync_rejects_hidden_parallel_and_other_edges() {
    enum Edit {
        HideBinding,
        HiddenParallelTag,
        FullTagPage,
        ArtifactTag,
        OtherRelation,
    }
    for edit in [
        Edit::HideBinding,
        Edit::HiddenParallelTag,
        Edit::FullTagPage,
        Edit::ArtifactTag,
        Edit::OtherRelation,
    ] {
        let f = DateFixture::new().await;
        let (work, artifact, binding) = f.representation(&f.old_file).await;
        let mut changes = resync(&work, &artifact, &binding, &f.tag);
        match edit {
            Edit::HideBinding => changes.push(ItemMutation::Unlink { edge_id: binding }),
            Edit::HiddenParallelTag => {
                let prior = f
                    .library
                    .apply(id(), None, vec![changes.last().unwrap().clone()])
                    .await
                    .unwrap();
                generation::install_generation(
                    &f.catalog,
                    f.mount.prepare_derived(f.request.clone()).await.unwrap(),
                    Some(f.root.stamp()),
                )
                .await;
                changes.push(ItemMutation::Unlink {
                    edge_id: prior.created_edges["tag"].clone(),
                });
            }
            Edit::FullTagPage => {
                let link = changes.last().unwrap().clone();
                for i in 1..weft_storage::items::MAX_ITEM_PAGE {
                    let mut parallel = link.clone();
                    let ItemMutation::Link { temp_id, .. } = &mut parallel else {
                        unreachable!()
                    };
                    *temp_id = format!("parallel-{i}");
                    changes.push(parallel);
                }
            }
            Edit::ArtifactTag => {
                let Some(ItemMutation::Link { parent, .. }) = changes.last_mut() else {
                    unreachable!()
                };
                *parent = ItemRef::Id(artifact);
            }
            Edit::OtherRelation => {
                changes.pop();
                changes.push(ItemMutation::Link {
                    temp_id: "other".into(),
                    parent: ItemRef::Id(f.config.root_item_id.clone()),
                    child: ItemRef::Id(f.old_file.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "other.mp4".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                });
            }
        }
        assert_full(&f, changes).await;
        f.close().await;
    }
}
