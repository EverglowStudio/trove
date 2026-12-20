use super::*;
use trove_core::library::ItemRelationDirection;
use weft_storage::items::MAX_ITEM_PAGE;

enum Guard {
    NewParallel,
    HiddenPrior,
    FullTagPage,
    AmbiguousTag,
    DifferentParent,
    UnrelatedTag,
    TagDisplay,
    OutsideDisplay,
    ExtraTitle,
    MovedDay,
    MovedBinding,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_tags_require_exact_roles_assertions_titles_and_display_coverage() {
    for guard in [
        Guard::NewParallel,
        Guard::HiddenPrior,
        Guard::FullTagPage,
        Guard::AmbiguousTag,
        Guard::DifferentParent,
        Guard::UnrelatedTag,
        Guard::TagDisplay,
        Guard::OutsideDisplay,
        Guard::ExtraTitle,
        Guard::MovedDay,
        Guard::MovedBinding,
    ] {
        Box::pin(check_guard(guard)).await;
    }
}

async fn check_guard(guard: Guard) {
    let f = DateFixture::new().await;
    let file = f.publish_file("member.mp4", JULY_02).await;
    let (work, artifact, binding) = f.representation(&file).await;
    let mut batch = mixed_resync(&f, &work, &artifact, &binding).await;
    let mut setup = Vec::new();
    match guard {
        Guard::NewParallel => {
            let [_, mut duplicate] = multiple::second_tag(&work);
            let ItemMutation::Link { temp_id, .. } = &mut duplicate else {
                unreachable!()
            };
            *temp_id = "parallel".into();
            batch.changes.push(duplicate);
        }
        Guard::HiddenPrior => setup.push(ItemMutation::Unlink {
            edge_id: batch.prior["other-2"].clone(),
        }),
        Guard::FullTagPage => setup.extend(
            (0..MAX_ITEM_PAGE - 1)
                .map(|i| updated::other_assertion(&work, &batch.tags["unlinked"], i)),
        ),
        Guard::AmbiguousTag => setup.push(ItemMutation::AddType {
            item: ItemRef::Id(batch.tags["shared-b"].clone()),
            type_id: AUTHOR_TYPE.into(),
        }),
        Guard::DifferentParent => {
            let Some(ItemMutation::Link { parent, .. }) = batch.changes.last_mut() else {
                unreachable!()
            };
            *parent = ItemRef::Id(artifact);
        }
        Guard::UnrelatedTag => batch.changes.push(set_provider(&f.tag, "other")),
        Guard::TagDisplay => setup.push(set_display_unit(&binding, &batch.tags["edited-b"])),
        Guard::OutsideDisplay => {
            let (_, _, other) = f.representation(&f.old_file).await;
            setup.push(set_display_unit(&other, &work));
        }
        Guard::ExtraTitle => batch.changes.push(ItemMutation::SetTitle {
            item: ItemRef::Id(batch.tags["edited-a"].clone()),
            title: "Renamed tag".into(),
        }),
        Guard::MovedDay => batch.changes.push(ItemMutation::SetProperty {
            item: ItemRef::Id(artifact),
            key: TimeField::LatestImport.property().into(),
            value: Some((JULY_02 + DAY_MS).into()),
        }),
        Guard::MovedBinding => {
            let (_, other, _) = f.representation(&f.old_file).await;
            batch.changes.push(ItemMutation::MoveEdge {
                edge_id: binding,
                parent: ItemRef::Id(other),
                order: ItemOrderTarget::End,
            });
        }
    }
    if !setup.is_empty() {
        f.library.apply(id(), None, setup).await.unwrap();
    }
    install_baseline(&f).await;
    assert_full(&f, batch.changes).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_tags_share_the_edge_limit_with_members_and_display_references() {
    for overflow in [false, true] {
        let f = DateFixture::new().await;
        let (work, artifact, binding) = f.representation(&f.old_file).await;
        let batch = mixed_resync(&f, &work, &artifact, &binding).await;
        let added = batch
            .changes
            .iter()
            .filter(|m| matches!(m, ItemMutation::Link { .. }))
            .count();
        // One Work member and one display reference. Keep each reused pair
        // below a full page so only the aggregate budget can reject it.
        let extra = MAX_CHANGE_SUMMARY_IDS - batch.prior.len() - added - 2 + usize::from(overflow);
        let mut setup = vec![set_display_unit(&binding, &work)];
        setup.extend(
            batch
                .tags
                .values()
                .cycle()
                .take(extra)
                .enumerate()
                .map(|(i, tag)| updated::other_assertion(&work, tag, i as u32)),
        );
        f.library.apply(id(), None, setup).await.unwrap();
        install_baseline(&f).await;
        if overflow {
            assert_full(&f, batch.changes).await;
        } else {
            let previous = current(&f.catalog, &f.config.mount_id).await;
            f.library.apply(id(), None, batch.changes).await.unwrap();
            let snapshot = f.pin().await;
            partial_plan(&snapshot, &previous, &[1], &[], true).await;
        }
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_tags_preserve_saved_selection_guards() {
    let f = DateFixture::new().await;
    let (work, artifact, binding) = f.representation(&f.old_file).await;
    let batch = mixed_resync(&f, &work, &artifact, &binding).await;
    install_baseline(&f).await;
    let previous = current(&f.catalog, &f.config.mount_id).await;
    let state = f.library.state().await.unwrap();
    f.library.apply(id(), None, batch.changes).await.unwrap();
    let snapshot = f.pin().await;
    let summary = *resync_summary(&f, &previous, &snapshot.input).await;
    let definition = decode_plan(&previous.plan).unwrap().definition;
    for predicate in [
        ItemPredicate::Title {
            value: "Revised album".into(),
            prefix: false,
        },
        ItemPredicate::Exists {
            relation: WORK_TAG_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: Default::default(),
            target_predicate: Box::default(),
        },
        ItemPredicate::Ids {
            ids: vec![batch.tags["shared-b"].clone()],
        },
        ItemPredicate::from(ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec![SOURCE_PROVIDER.into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String(PROVIDER.into()),
            }],
        }),
    ] {
        let query = presets::date_type_query(definition.query.clone(), predicate).unwrap();
        let registry = QueryRegistry::new(vec![query]).unwrap();
        let plan = ViewPlan::new(definition.clone(), &registry, &state).unwrap();
        assert!(
            f.namespace
                .summary_requires_full_for_test(plan, snapshot.input.clone(), summary.clone())
                .await
        );
    }
    drop(snapshot);
    f.close().await;
}
