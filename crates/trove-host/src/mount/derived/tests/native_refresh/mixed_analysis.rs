//! A similarity write alone must not expand another operation's native refresh.
use super::super::similar_media::create_pair_cluster;
use super::*;
use trove_core::library::catalog::facts::{SIM_TIER_EXACT, SOURCE_KEY};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adjacent_cluster_members_do_not_expand_native_ownership() {
    let mut h = Box::pin(NativeHarness::new()).await;
    let owner = h.host.files().owner();
    let mut files = Vec::new();
    for i in 0..4 {
        let key = format!("peer-{i}");
        let (_, file) = Box::pin(publish_work_media(
            &h.library,
            &owner,
            &h.scratch,
            "beta",
            &format!("author-{i}"),
            &key,
            &key,
            &key,
            &format!("media-{i}"),
            &format!("{key}.mp4"),
            "video",
            &[1, 2, i],
            JULY_02,
        ))
        .await;
        files.push(file);
    }
    let (work, file) = Box::pin(publish_work_media(
        &h.library,
        &owner,
        &h.scratch,
        "alpha",
        "a",
        "Creator",
        "primary",
        "First",
        "primary-media",
        "input.mp4",
        "video",
        b"primary",
        JULY_02,
    ))
    .await;
    let parents = h
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    relation: ARTIFACT_FILE_RELATION.into(),
                    child: file.clone(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [entry] = parents.entries.as_slice() else {
        panic!("one representation expected")
    };
    let pin = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let all = complete_full_native(&h.catalog, &h.mount_id, &h.request, &pin).await;
    h.root = generation::install_generation(&h.catalog, all, Some(h.root.stamp())).await;
    drop(pin);

    let cluster = async |i: usize| {
        Box::pin(create_pair_cluster(
            &h.library,
            SIM_TIER_EXACT,
            &format!("G{:05}", i + 1),
            &files[2 * i],
            &files[2 * i + 1],
            10_000 * (i as i64 + 1),
            None,
        ))
        .await;
    };
    // Exercise both orderings. The last pair also contains the edited file.
    for i in 0..3 {
        if i == 0 {
            cluster(i).await;
            // One cluster and eight title commits still fit in one page.
            for revision in 1..8 {
                h.library
                    .apply(
                        id(),
                        None,
                        vec![ItemMutation::SetTitle {
                            item: ItemRef::Id(work.clone()),
                            title: format!("Interim {revision}"),
                        }],
                    )
                    .await
                    .unwrap();
            }
        }
        let mut changes = vec![ItemMutation::SetTitle {
            item: ItemRef::Id(work.clone()),
            title: format!("Renamed {i}"),
        }];
        if i > 0 {
            changes.push(ItemMutation::SetTitle {
                item: ItemRef::Id(entry.item.id.clone()),
                title: format!("revised-{i}.mp4"),
            });
            changes.push(ItemMutation::EditEdgeProperties {
                edge_id: entry.edge.as_ref().unwrap().id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SOURCE_KEY.into(),
                    value: ItemPropertyValue::Json(format!("source:{i}").into()),
                }],
            });
        }
        h.library.apply(id(), None, changes).await.unwrap();
        if i == 1 {
            cluster(i).await;
        } else if i == 2 {
            Box::pin(create_pair_cluster(
                &h.library,
                SIM_TIER_EXACT,
                "G00003",
                &file,
                &files[0],
                30_000,
                None,
            ))
            .await;
        }
        let pin = h
            .namespace
            .pin(&h.request.plan, &h.space)
            .await
            .unwrap()
            .unwrap();
        if i == 0 {
            let previous = current_binding(&h.catalog, &h.mount_id).await;
            assert_eq!(
                pin.input.version.change_head,
                previous.input.version.change_head + 9
            );
        }
        h.root = Box::pin(complete_partial_native(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &pin,
            h.root,
            &["alpha"],
        ))
        .await;
        h.root = Box::pin(assert_matches_full(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &pin,
            h.root,
            h.compile_floor_ns,
        ))
        .await;
        drop(pin);
    }
    h.close().await;
}
