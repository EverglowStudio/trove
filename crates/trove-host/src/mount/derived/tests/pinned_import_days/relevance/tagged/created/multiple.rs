use super::*;

pub(super) fn second_tag(work: &str) -> [ItemMutation; 2] {
    [
        new_tag("second", "Another label"),
        assertion_mutation(
            "second-edge".into(),
            WORK_TAG_RELATION.into(),
            ItemRef::Id(work.into()),
            ItemRef::Temp("second".into()),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_tags_reject_ambiguous_roles_edges_and_titles() {
    enum Edit {
        DifferentParent,
        Parallel,
        ExistingAuthorTag,
        WorkAndArtifactTitles,
    }
    for edit in [
        Edit::DifferentParent,
        Edit::Parallel,
        Edit::ExistingAuthorTag,
        Edit::WorkAndArtifactTitles,
    ] {
        let f = DateFixture::new().await;
        let (work, artifact, binding) = f.representation(&f.old_file).await;
        let mut changes = create_tag_and_resync(&work, &artifact, &binding);
        if !matches!(edit, Edit::WorkAndArtifactTitles) {
            changes.retain(|m| !matches!(m, ItemMutation::SetTitle { .. }));
        }
        let [tag, mut link] = second_tag(&work);
        if !matches!(edit, Edit::ExistingAuthorTag) {
            changes.push(tag);
        }
        if matches!(edit, Edit::Parallel) {
            changes.push(link.clone());
        }
        let ItemMutation::Link {
            parent,
            child,
            temp_id,
            ..
        } = &mut link
        else {
            unreachable!()
        };
        match edit {
            Edit::DifferentParent => *parent = ItemRef::Id(artifact),
            Edit::ExistingAuthorTag => {
                // The summary only adds a link to this Tag. Its other role
                // must be detected at the pin, outside the change window.
                f.library
                    .apply(
                        id(),
                        None,
                        vec![ItemMutation::AddType {
                            item: ItemRef::Id(f.tag.clone()),
                            type_id: AUTHOR_TYPE.into(),
                        }],
                    )
                    .await
                    .unwrap();
                generation::install_generation(
                    &f.catalog,
                    f.mount.prepare_derived(f.request.clone()).await.unwrap(),
                    Some(f.root.stamp()),
                )
                .await;
                *child = ItemRef::Id(f.tag.clone());
            }
            Edit::Parallel => *temp_id = "parallel".into(),
            Edit::WorkAndArtifactTitles => changes.push(ItemMutation::SetTitle {
                item: ItemRef::Id(work),
                title: "Another Work".into(),
            }),
        }
        changes.push(link);
        assert_full(&f, changes).await;
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_new_tags_check_every_display_target_and_visible_edge_at_the_final_pin() {
    for hide in [false, true] {
        let f = DateFixture::new().await;
        let (work, artifact, binding) = f.representation(&f.old_file).await;
        let previous = current(&f.catalog, &f.config.mount_id).await;
        let mut changes = create_tag_and_resync(&work, &artifact, &binding);
        changes.retain(|m| !matches!(m, ItemMutation::SetTitle { .. }));
        changes.extend(second_tag(&work));
        let receipt = f.library.apply(id(), None, changes).await.unwrap();
        let summary = {
            let snapshot = f.pin().await;
            resync_summary(&f, &previous, &snapshot.input).await
        };
        // Probe the last target in summary order even if UUID assignment varies.
        let last = &summary.added_edges.last().unwrap().child;
        let edit = if hide {
            let edge = if last == &receipt.created_items["fresh"] {
                "tag"
            } else {
                "second-edge"
            };
            ItemMutation::Unlink {
                edge_id: receipt.created_edges[edge].clone(),
            }
        } else {
            set_display_unit(&binding, last)
        };
        f.library.apply(id(), None, vec![edit]).await.unwrap();
        let snapshot = f.pin().await;
        let plan = decode_plan(&previous.plan).unwrap();
        assert!(
            f.namespace
                .summary_requires_full_for_test(plan, snapshot.input.clone(), *summary)
                .await
        );
        drop(snapshot);
        f.close().await;
    }
}

#[tokio::test]
async fn two_new_tags_both_count_towards_the_member_limit() {
    let f = DateFixture::new().await;
    // The Work, File and first Tag fit exactly. The second Tag exceeds the cap.
    let days = std::iter::repeat_n(JULY_02, MAX_CHANGE_SUMMARY_IDS - 3);
    let seed = f
        .library
        .apply(id(), None, flat_members(&f.old_file, days))
        .await
        .unwrap();
    generation::install_generation(
        &f.catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    let work = &seed.created_items["work"];
    let mut changes = resync_to(
        work,
        &seed.created_items["member-0"],
        &seed.created_edges["file-0"],
        ItemRef::Temp("fresh".into()),
    );
    changes.insert(0, new_tag("fresh", "New label"));
    changes.extend(second_tag(work));
    assert_full(&f, changes).await;
    f.close().await;
}
