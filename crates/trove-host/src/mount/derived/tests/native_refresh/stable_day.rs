//! An in-place representation update must leave the rest of the channel shared.
use super::*;
use trove_core::library::catalog::facts::{PRESENTATION_FACTS, SOURCE_KEY};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
use weft_storage::items::ItemChangeDelta;

mod merged;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Edit {
    Stable,
    Retitle,
    Move,
    Unlink,
}

async fn resync(h: &NativeHarness, work: &str, file: &str, edit: Edit) -> String {
    let parents = h
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: file.into(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [entry] = parents.entries.as_slice() else {
        panic!("expected one existing representation")
    };
    let artifact = &entry.item.id;
    let mut presentation =
        h.library.get(artifact.clone()).await.unwrap().properties[PRESENTATION_FACTS].clone();
    presentation["original_name"] = "updated.mp4".into();
    let imported = TimeField::BindingImported.property();
    let mut changes = vec![
        ItemMutation::SetProperty {
            item: ItemRef::Id(work.into()),
            key: SOURCE_KEY.into(),
            value: Some("fixture:resynced".into()),
        },
        ItemMutation::SetProperty {
            item: ItemRef::Id(artifact.clone()),
            key: PRESENTATION_FACTS.into(),
            value: Some(presentation),
        },
    ];
    let edge_id = entry.edge.as_ref().unwrap().id.clone();
    if edit == Edit::Retitle {
        for (item, title) in [(work, "Collision"), (artifact.as_str(), "updated.mp4")] {
            changes.push(ItemMutation::SetTitle {
                item: ItemRef::Id(item.into()),
                title: title.into(),
            });
        }
    }
    if edit == Edit::Unlink {
        changes.push(ItemMutation::Unlink { edge_id });
    } else {
        changes.push(ItemMutation::EditEdgeProperties {
            edge_id,
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: imported.into(),
                value: ItemPropertyValue::Json((JULY_02 + 1_000).into()),
            }],
        });
    }
    if edit == Edit::Move {
        changes.push(ItemMutation::SetProperty {
            item: ItemRef::Id(work.into()),
            key: TimeField::Published.property().into(),
            value: Some((JULY_02 + DAY_MS).into()),
        });
    }
    h.library.apply(id(), None, changes).await.unwrap();

    artifact.clone()
}

fn assert_channel(dirty_subtrees: &BTreeSet<Vec<u8>>) {
    assert_eq!(dirty_subtrees.len(), 1);
    let dir: DirectoryKey = decode(dirty_subtrees.first().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    let groups = dir.groups.iter().map(|g| &g.value).collect::<Vec<_>>();
    assert!(matches!(groups.as_slice(), [
        GroupValue::Branch { id: arm }, GroupValue::Branch { id: provider },
        GroupValue::Branch { id: kind }, GroupValue::Item { .. }
    ] if arm == "registered" && provider == "beta" && kind == "creators"));
}

async fn filtered_binding(h: &NativeHarness) -> DerivedBinding {
    let def = decode_plan(&h.request.plan).unwrap().definition;
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: def.query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![
                trove_core::library::ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: vec![],
                }
                .into(),
                ItemPredicate::PropertyState {
                    property: SOURCE_KEY.into(),
                    state: trove_core::library::ItemPropertyState::Present,
                },
            ],
        }
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let state = h.library.state().await.unwrap();
    let plan = ViewPlan::new(def, &registry, &state).unwrap();
    DerivedBinding {
        generation_id: id(),
        plan: mount_plan(&plan, &plan.root).unwrap(),
        input: DerivedInputVersion {
            space: h.library.space(),
            version: (&state).into(),
        },
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Channel {
    Creator,
    Collection,
}

async fn refresh_day(
    h: &NativeHarness,
    snapshot: &DerivedSnapshot<'_>,
    work: String,
    artifact: String,
    file: &str,
    edit: Edit,
    channel: Channel,
) -> Entry {
    let previous = current_binding(&h.catalog, &h.mount_id).await;
    let from = previous.input.version.clone();
    let to = snapshot.input.version.clone();
    assert_eq!(to.change_head, from.change_head + 1);
    let space = h.space.clone();
    let summary = h
        .namespace
        .owner
        .storage(move |store| {
            Box::pin(async move {
                let ItemChangeDelta::Summary(summary) =
                    store.item_change_summary(&space, &from, &to).await.unwrap()
                else {
                    panic!("expected one complete change summary")
                };
                Ok(summary)
            })
        })
        .await
        .unwrap();
    assert!(summary.existing_edges_changed && !summary.edge_reparented);
    assert!(summary.created_item_ids.is_empty() && summary.added_edges.is_empty());
    assert!(summary.membership_item_ids.is_empty());
    if edit == Edit::Retitle {
        assert_eq!(summary.title_item_ids, summary.touched_item_ids);
    } else {
        assert!(summary.title_item_ids.is_empty());
    }
    assert_eq!(
        summary.relations,
        BTreeSet::from([ARTIFACT_FILE_RELATION.into()])
    );
    assert_eq!(
        summary.touched_item_ids,
        BTreeSet::from([work, artifact.clone()])
    );
    assert_eq!(
        summary.edge_endpoint_ids,
        BTreeSet::from([artifact, file.into()])
    );
    let mut properties = BTreeSet::from([SOURCE_KEY.to_owned(), PRESENTATION_FACTS.to_owned()]);
    if edit != Edit::Unlink {
        properties.insert(TimeField::BindingImported.property().into());
    }
    if edit == Edit::Move {
        properties.insert(TimeField::Published.property().into());
    }
    assert_eq!(summary.properties, properties);

    Box::pin(install_refresh(h, snapshot, previous, edit, channel)).await
}

async fn install_refresh(
    h: &NativeHarness,
    snapshot: &DerivedSnapshot<'_>,
    previous: DerivedBinding,
    edit: Edit,
    channel: Channel,
) -> Entry {
    let DerivedRefresh::Partial {
        plan,
        dirty_directories,
        dirty_subtrees,
        root_append: None,
    } = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap()
    else {
        panic!("expected a partial refresh for an existing representation")
    };
    if matches!(edit, Edit::Stable | Edit::Retitle) {
        assert_eq!(dirty_subtrees.len(), 1);
        let day: DirectoryKey =
            decode(dirty_subtrees.first().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
        let branch = match channel {
            Channel::Creator => "creators",
            Channel::Collection => "collections",
        };
        let groups: Vec<_> = day.groups.iter().map(|g| &g.value).collect();
        assert!(
            matches!(groups.as_slice(), [
            GroupValue::Branch { id: arm },
            GroupValue::Branch { id: provider },
            GroupValue::Branch { id: kind },
            GroupValue::Item { .. },
            GroupValue::Date { key: DateGroupKey::Day { year: 2026, month: 7, day: 2 } }
        ] if arm == "registered" && provider == "beta" && kind == branch),
            "only the existing Work's day should be recursive, got {day:?}"
        );
    } else {
        assert_channel(&dirty_subtrees);
    }

    let candidate = h
        .catalog
        .begin_derived_using(&h.mount_id, &h.request, Some(snapshot))
        .await
        .unwrap();
    let next = Box::pin(h.catalog.complete_derived_using(
        &h.mount_id,
        &candidate.binding,
        &plan,
        Some(DerivedReuse {
            previous: &previous,
            dirty_directories: &dirty_directories,
            dirty_subtrees: &dirty_subtrees,
            root_append: None,
        }),
        Some(snapshot),
    ))
    .await
    .unwrap();
    Box::pin(generation::install_generation(
        &h.catalog,
        next,
        Some(h.root.stamp()),
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_representation_resync_rebuilds_only_its_published_day() {
    Box::pin(exercise(Edit::Stable, Channel::Creator)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retitled_work_and_artifact_share_other_days_but_recompute_same_day_names() {
    Box::pin(exercise(Edit::Retitle, Channel::Creator)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_day_move_with_the_same_resync_evicts_the_old_day() {
    Box::pin(exercise(Edit::Move, Channel::Creator)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hidden_representation_with_the_same_resync_cannot_reuse_the_channel() {
    Box::pin(exercise(Edit::Unlink, Channel::Creator)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collection_precedes_creator_and_reuses_other_days_on_retitle() {
    Box::pin(exercise(Edit::Retitle, Channel::Collection)).await;
}

async fn group_in_collection(h: &NativeHarness, work: &str, sibling: String) {
    use trove_core::library::catalog::{COLLECTION_TYPE, IN_COLLECTION_RELATION};
    let (earlier, _) = Box::pin(publish_work_media(
        &h.library,
        &h.host.files().owner(),
        &h.scratch,
        "beta",
        "creator-b",
        "Creator B",
        "other",
        "Control",
        "control-clip",
        "control.mp4",
        "video",
        b"control",
        JULY_01,
    ))
    .await;
    let mut mutations = vec![ItemMutation::Create {
        temp_id: "group".into(),
        kind: ItemContentKind::Metadata,
        types: vec![COLLECTION_TYPE.into()],
        title: "Series".into(),
        properties: Default::default(),
        file: None,
    }];
    for child in [earlier, work.to_owned(), sibling] {
        mutations.push(ItemMutation::Link {
            temp_id: id(),
            parent: ItemRef::Temp("group".into()),
            child: ItemRef::Id(child),
            relation: IN_COLLECTION_RELATION.into(),
            types: vec![],
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    h.library.apply(id(), None, mutations).await.unwrap();
}

async fn baseline_root(h: &NativeHarness) -> Entry {
    let catalog = &h.catalog;
    let mount = &h.mount_id;
    let baseline = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let full = Box::pin(complete_full_native(catalog, mount, &h.request, &baseline)).await;
    Box::pin(generation::install_generation(
        catalog,
        full,
        Some(h.root.stamp()),
    ))
    .await
}

async fn exercise(edit: Edit, channel: Channel) {
    let mut providers = native_providers();
    providers[1].layout = NativeViewLayout::ChannelDateFlat;
    let mut h = Box::pin(NativeHarness::with_providers(providers)).await;
    // Creator B already has a single Work on July 1.
    let (work, file) = Box::pin(publish_work_media(
        &h.library,
        &h.host.files().owner(),
        &h.scratch,
        "beta",
        "creator-b",
        "Creator B",
        "episode",
        "Episode",
        "clip",
        "episode.mp4",
        "video",
        b"episode",
        JULY_02,
    ))
    .await;
    let catalog = &h.catalog;
    let mount = &h.mount_id;
    if edit == Edit::Retitle {
        let (sibling, _) = Box::pin(publish_work_media(
            &h.library,
            &h.host.files().owner(),
            &h.scratch,
            "beta",
            "creator-b",
            "Creator B",
            "sibling",
            "Collision",
            "sibling-clip",
            "updated.mp4",
            "video",
            b"sibling",
            JULY_02,
        ))
        .await;
        if channel == Channel::Collection {
            Box::pin(group_in_collection(&h, &work, sibling)).await;
        }
    }
    h.root = Box::pin(baseline_root(&h)).await;
    let control = match channel {
        Channel::Creator => "Beta/Creator B/2026-07-01",
        Channel::Collection => "Beta/Series/2026-07-01",
    };
    let day = lookup_path(catalog, mount, &h.root, control).await;
    let before = first_child(catalog, mount, &day).await;
    let published = h.library.get(work.clone()).await.unwrap();
    assert_eq!(
        published.properties[TimeField::Published.property()].as_i64(),
        Some(JULY_02)
    );

    let filtered = Box::pin(filtered_binding(&h)).await;
    let artifact = Box::pin(resync(&h, &work, &file, edit)).await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    if edit == Edit::Stable {
        let DerivedRefresh::Partial { dirty_subtrees, .. } = h
            .namespace
            .plan_refresh(&filtered, &snapshot.input)
            .await
            .unwrap()
        else {
            panic!("expected a channel refresh for a filtered Work");
        };
        assert_channel(&dirty_subtrees);
    }
    h.root = Box::pin(refresh_day(
        &h, &snapshot, work, artifact, &file, edit, channel,
    ))
    .await;
    let day = lookup_path(catalog, mount, &h.root, control).await;
    let after = first_child(catalog, mount, &day).await;
    assert_eq!(after.file_id, before.file_id);
    if matches!(edit, Edit::Stable | Edit::Retitle) {
        assert!(weft_mount_catalog::shared_occurrence_ordinal(after.occurrence_id).is_some());
    }
    if edit != Edit::Unlink {
        let path = if edit == Edit::Move {
            let channel = lookup_path(catalog, mount, &h.root, "Beta/Creator B").await;
            let days = catalog
                .page(mount, channel.occurrence_id, "", 16)
                .await
                .unwrap();
            assert_eq!(
                days.entries
                    .iter()
                    .map(|e| e.name.as_str())
                    .collect::<Vec<_>>(),
                ["2026-07-03", "2026-07-01"]
            );
            "Beta/Creator B/2026-07-03"
        } else {
            match channel {
                Channel::Creator => "Beta/Creator B/2026-07-02",
                Channel::Collection => "Beta/Series/2026-07-02",
            }
        };
        let updated = lookup_path(catalog, mount, &h.root, path).await;
        let entries = catalog
            .page(mount, updated.occurrence_id, "", 16)
            .await
            .unwrap()
            .entries;
        assert_eq!(entries.len(), if edit == Edit::Retitle { 2 } else { 1 });
        assert!(entries.iter().any(|entry| entry.canonical_item_id == file));
        if edit == Edit::Retitle {
            assert_ne!(entries[0].name, entries[1].name);
        }
    }
    h.root = Box::pin(assert_matches_full(
        catalog,
        mount,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);
    h.close().await;
}

/// Reuse the paged fixture and compare the installed result to a fresh
/// compilation at the same pin. Include planning and installation in timing.
pub(super) async fn paged_resync(h: &mut NativeHarness, work: &str, file: &str) {
    Box::pin(resync(h, work, file, Edit::Stable)).await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let before = h.namespace.materialization_count();
    let start = std::time::Instant::now();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root.clone(),
        &["beta"],
    ))
    .await;
    let materializations = h.namespace.materialization_count() - before;
    eprintln!(
        "native in-place representation, 132 days: {:?}, {materializations} materializations",
        start.elapsed()
    );
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root.clone(),
        h.compile_floor_ns,
    ))
    .await;
}
