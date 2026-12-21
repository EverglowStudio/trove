//! An in-place representation update must leave the rest of the channel shared.
use super::*;
use trove_core::library::catalog::facts::{PRESENTATION_FACTS, SOURCE_KEY};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
use weft_storage::items::ItemChangeDelta;

async fn resync(h: &NativeHarness, work: &str, file: &str) -> String {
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
    let changes = vec![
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
        ItemMutation::EditEdgeProperties {
            edge_id: entry.edge.as_ref().unwrap().id.clone(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: imported.into(),
                value: ItemPropertyValue::Json((JULY_02 + 1_000).into()),
            }],
        },
    ];
    h.library.apply(id(), None, changes).await.unwrap();

    artifact.clone()
}

async fn refresh_day(
    h: &NativeHarness,
    snapshot: &DerivedSnapshot<'_>,
    work: String,
    artifact: String,
    file: &str,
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
    assert!(summary.title_item_ids.is_empty() && summary.membership_item_ids.is_empty());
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
    assert_eq!(
        summary.properties,
        [
            SOURCE_KEY,
            PRESENTATION_FACTS,
            TimeField::BindingImported.property()
        ]
        .map(String::from)
        .into()
    );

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
    assert_eq!(dirty_subtrees.len(), 1);
    let day: DirectoryKey = decode(dirty_subtrees.first().unwrap(), MAX_DERIVED_KEY_BYTES).unwrap();
    let groups: Vec<_> = day.groups.iter().map(|g| &g.value).collect();
    assert!(
        matches!(groups.as_slice(), [
            GroupValue::Branch { id: arm },
            GroupValue::Branch { id: provider },
            GroupValue::Branch { id: kind },
            GroupValue::Item { .. },
            GroupValue::Date { key: DateGroupKey::Day { year: 2026, month: 7, day: 2 } }
        ] if arm == "registered" && provider == "beta" && kind == "creators"),
        "only the existing Work's day should be recursive, got {day:?}"
    );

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
    let baseline = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let full = Box::pin(complete_full_native(catalog, mount, &h.request, &baseline)).await;
    h.root = Box::pin(generation::install_generation(
        catalog,
        full,
        Some(h.root.stamp()),
    ))
    .await;
    drop(baseline);
    let control = "Beta/Creator B/2026-07-01";
    let day = lookup_path(catalog, mount, &h.root, control).await;
    let before = first_child(catalog, mount, &day).await;
    let published = h.library.get(work.clone()).await.unwrap();
    assert_eq!(
        published.properties[TimeField::Published.property()].as_i64(),
        Some(JULY_02)
    );

    let artifact = Box::pin(resync(&h, &work, &file)).await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(refresh_day(&h, &snapshot, work, artifact, &file)).await;
    let day = lookup_path(catalog, mount, &h.root, control).await;
    let after = first_child(catalog, mount, &day).await;
    assert_eq!(after.file_id, before.file_id);
    assert!(weft_mount_catalog::shared_occurrence_ordinal(after.occurrence_id).is_some());
    let updated = lookup_path(catalog, mount, &h.root, "Beta/Creator B/2026-07-02").await;
    assert_eq!(
        first_child(catalog, mount, &updated)
            .await
            .canonical_item_id,
        file
    );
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
