use super::*;

// Construct the large lifecycle future outside the test's poll frame, then
// keep it on the heap while its real product operations are polled.
#[inline(never)]
fn boxed_fixture<F: std::future::Future>(make_future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make_future())
}

#[tokio::test]
async fn saved_program_crud_receipts_paging_registry_closure_and_reopen() {
    boxed_fixture(crud_lifecycle).await;
}

async fn crud_lifecycle() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("saved.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "saved");
    initialize(&library).await;
    let work = library
        .apply(
            "work".into(),
            None,
            vec![item(
                "work",
                "work",
                [(TimeField::Published.property().into(), 1000.into())].into(),
                vec![WORK_TYPE.into()],
            )],
        )
        .await
        .unwrap()
        .created_items["work"]
        .clone();
    let saved = library.saved_views();
    let mut definition = definition("fixture:closure");
    let leaf = definition.query.clone();
    definition.query = QueryRef {
        id: "fixture:outer".into(),
        version: 1,
    };
    let registry = |predicate: ItemPredicate| {
        QueryRegistry::new(vec![
            QuerySpec {
                identity: leaf.clone(),
                scope: ItemQueryScope::All,
                predicate: predicate.into(),
                result_unit: ResultUnit::Work,
            },
            QuerySpec {
                identity: definition.query.clone(),
                scope: ItemQueryScope::All,
                predicate: Match::Ref {
                    query: leaf.clone(),
                },
                result_unit: ResultUnit::Work,
            },
        ])
        .unwrap()
    };
    let original = registry(
        ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        }
        .into(),
    );
    let matching = original.compile(&definition.query).unwrap();
    assert_eq!(matching.references.len(), 2);
    let expected = Some(library.state().await.unwrap().applied_version);
    let made = saved
        .create(
            "save".into(),
            expected.clone(),
            definition.clone(),
            matching.clone(),
            true,
        )
        .await
        .unwrap();
    assert!(made.receipt.durable && made.receipt.applied && !made.receipt.duplicate);
    let item_id = made.created_items[CREATED_VIEW].clone();
    assert_eq!(
        uuid::Uuid::parse_str(&item_id).unwrap().to_string(),
        item_id
    );
    let retried = saved
        .create(
            "save".into(),
            expected.clone(),
            definition.clone(),
            matching.clone(),
            true,
        )
        .await
        .unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(retried.receipt.batch_id, made.receipt.batch_id);
    assert_eq!(retried.created_items, made.created_items);
    assert_eq!(
        saved
            .create(
                "save".into(),
                expected,
                definition.clone(),
                matching.clone(),
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let raw = library.get(item_id.clone()).await.unwrap();
    assert_eq!(raw.summary.kind, ItemContentKind::Metadata);
    assert_eq!(raw.summary.types, [SAVED_VIEW_TYPE]);
    let program = &raw.properties[PROGRAM_PROPERTY];
    assert_eq!(program.as_object().unwrap().len(), 2);
    assert_eq!(
        program["definition"],
        serde_json::to_value(&definition).unwrap()
    );
    assert_eq!(
        program["matching"],
        serde_json::to_value(&matching).unwrap()
    );
    assert!(!raw.properties.contains_key("epoch"));
    assert!(!raw.properties.contains_key("change_head"));
    let exact = SavedView {
        item_id: item_id.clone(),
        definition: definition.clone(),
        matching: matching.clone(),
        enabled: true,
    };
    assert_eq!(saved.get(item_id.clone()).await.unwrap(), exact);

    // Another registry can reuse the same labels but cannot alter the saved
    // expanded program, either before or after reopening the actual database.
    let changed_registry = registry(ItemPredicate::Or {
        predicates: Vec::new(),
    });
    let changed = changed_registry.compile(&definition.query).unwrap();
    assert_ne!(changed, matching);
    let plan = saved.open(item_id.clone()).await.unwrap();
    assert_eq!(plan.matching, matching);
    let current = library.state().await.unwrap();
    assert_eq!(plan.generation.change_head, current.change_head);
    let live_plan = ViewPlan::new(definition.clone(), &original, &current).unwrap();
    assert_eq!(plan.generation, live_plan.generation);
    let old_matching_page = boxed_fixture(|| {
        saved.page(
            item_id.clone(),
            request(&plan, plan.root.clone(), String::new(), 128),
        )
    })
    .await
    .unwrap();
    assert_eq!(old_matching_page.entries.len(), 1);
    assert_eq!(work_id(&old_matching_page.entries[0]), work);
    let drifted = Views::new(&library, changed_registry, vec![definition.clone()]).unwrap();
    let drifted_plan = drifted.open(&definition.identity).await.unwrap();
    assert!(
        boxed_fixture(|| {
            drifted.page(request(
                &drifted_plan,
                drifted_plan.root.clone(),
                String::new(),
                128,
            ))
        })
        .await
        .unwrap()
        .entries
        .is_empty()
    );
    drop(drifted);

    library
        .apply(
            "note".into(),
            None,
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(item_id.clone()),
                    title: "custom catalog title".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: "fixture:note".into(),
                    value: Some(serde_json::json!({"keep": [1, 2]})),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        saved
            .set_enabled(
                "stale-disable".into(),
                Some(current.applied_version),
                item_id.clone(),
                false
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let expected = Some(library.state().await.unwrap().applied_version);
    let disabled = saved
        .set_enabled("disable".into(), expected.clone(), item_id.clone(), false)
        .await
        .unwrap();
    let retried = saved
        .set_enabled("disable".into(), expected, item_id.clone(), false)
        .await
        .unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(disabled.receipt.batch_id, retried.receipt.batch_id);
    let mut raw_disabled = library.get(item_id.clone()).await.unwrap();
    assert_eq!(raw_disabled.properties[PROGRAM_PROPERTY], *program);
    assert_eq!(raw_disabled.summary.title, "custom catalog title");
    assert_eq!(
        raw_disabled.properties["fixture:note"],
        serde_json::json!({"keep": [1, 2]})
    );
    assert!(!saved.get(item_id.clone()).await.unwrap().enabled);
    // The disabled flag is demand state, not an authorization to hide a view.
    assert_eq!(
        saved.open(item_id.clone()).await.unwrap().matching,
        matching
    );

    let mut replacement = definition.clone();
    replacement.identity.version = 2;
    replacement.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Desc,
    }];
    let expected = Some(library.state().await.unwrap().applied_version);
    let replacement_record = SavedView {
        item_id: item_id.clone(),
        definition: replacement.clone(),
        matching: matching.clone(),
        enabled: false,
    };
    let replaced = saved
        .replace(
            "replace".into(),
            expected.clone(),
            replacement_record.clone(),
        )
        .await
        .unwrap();
    let duplicate = saved
        .replace("replace".into(), expected, replacement_record)
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, replaced.receipt.batch_id);
    assert!(replaced.created_items.is_empty());
    let mut after = library.get(item_id.clone()).await.unwrap();
    raw_disabled.properties.remove(PROGRAM_PROPERTY);
    after.properties.remove(PROGRAM_PROPERTY);
    assert_eq!(after, raw_disabled);
    assert_ne!(
        saved.open(item_id.clone()).await.unwrap().generation.plan,
        plan.generation.plan
    );
    saved
        .set_enabled("enable".into(), None, item_id.clone(), true)
        .await
        .unwrap();

    // A second equivalent definition has its own catalog UUID. Listing does
    // not deduplicate records or silently return only one matching ViewRef.
    let second = saved
        .create(
            "second".into(),
            None,
            replacement.clone(),
            matching.clone(),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let first_page = saved.list(String::new(), 1).await.unwrap();
    assert_eq!(first_page.entries.len(), 1);
    assert!(first_page.has_more);
    let second_page = saved.list(first_page.through, 128).await.unwrap();
    assert_eq!(second_page.entries.len(), 1);
    assert!(!second_page.has_more);
    assert_eq!(
        first_page
            .entries
            .into_iter()
            .chain(second_page.entries)
            .map(|view| view.item_id)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([item_id.clone(), second.clone()])
    );
    let other = Library::new(Client::direct(owner.clone()), "other-workspace");
    other.saved_views().initialize().await.unwrap();
    assert!(
        other
            .saved_views()
            .list(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(other.saved_views().get(item_id.clone()).await.is_err());
    drop(other);
    let final_record = saved.get(item_id.clone()).await.unwrap();
    let final_plan = saved.open(item_id.clone()).await.unwrap();
    drop(saved);
    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "saved");
    let saved = library.saved_views();
    assert_eq!(saved.get(item_id.clone()).await.unwrap(), final_record);
    assert_eq!(
        saved.open(item_id.clone()).await.unwrap().generation.plan,
        final_plan.generation.plan
    );
    let reopened_plan = saved.open(item_id.clone()).await.unwrap();
    let reopened_page = boxed_fixture(|| {
        saved.page(
            item_id.clone(),
            request(
                &reopened_plan,
                reopened_plan.root.clone(),
                String::new(),
                128,
            ),
        )
    })
    .await
    .unwrap();
    assert_eq!(reopened_page.entries.len(), 1);
    assert_eq!(work_id(&reopened_page.entries[0]), work);
    let expected = Some(library.state().await.unwrap().applied_version);
    let removed = saved
        .remove("remove".into(), expected.clone(), item_id.clone())
        .await
        .unwrap();
    let repeated = saved
        .remove("remove".into(), expected, item_id.clone())
        .await
        .unwrap();
    assert!(repeated.receipt.duplicate);
    assert_eq!(removed.receipt.batch_id, repeated.receipt.batch_id);
    assert_eq!(
        saved.get(item_id.clone()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(saved.open(item_id).await.is_err());
    let remaining = saved.list(String::new(), 128).await.unwrap();
    assert_eq!(remaining.entries.len(), 1);
    assert_eq!(remaining.entries[0].item_id, second);
    drop(saved);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn saved_work_pages_keep_binding_identity_and_retained_unvisited_children_after_reopen() {
    boxed_fixture(paging_lifecycle).await;
}

async fn paging_lifecycle() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("saved-pages.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "pages");
    let ids = fixture(&library).await;
    let definition = definition("fixture:published");
    let saved = library.saved_views();
    let item_id = saved
        .create(
            "save".into(),
            None,
            definition.clone(),
            compile(&definition),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = saved.open(item_id.clone()).await.unwrap();
    let mut entries = Vec::new();
    let mut after = String::new();
    for _ in 0..4 {
        let page = boxed_fixture(|| {
            saved.page(item_id.clone(), request(&plan, plan.root.clone(), after, 2))
        })
        .await
        .unwrap();
        assert!(page.read_only);
        entries.extend(page.entries);
        after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(entries.len(), 7);
    let mut ties = vec![ids["tie-a"].clone(), ids["tie-b"].clone()];
    ties.sort();
    let expected = [
        vec![ids["latest"].clone()],
        ties,
        vec![
            ids["tie-z"].clone(),
            ids["civil"].clone(),
            ids["fallback"].clone(),
            ids["unknown"].clone(),
        ],
    ]
    .concat();
    assert_eq!(
        entries.iter().map(work_id).collect::<Vec<_>>(),
        expected.iter().map(String::as_str).collect::<Vec<_>>()
    );
    assert_eq!(entries[4].field_used.as_deref(), Some("published"));
    assert_eq!(entries[4].date_family, Some(DateFamily::Civil));
    assert_eq!(entries[5].field_used.as_deref(), Some("content_created"));
    assert_eq!(entries[5].date_family, Some(DateFamily::Instant));
    assert!(entries[6].field_used.is_none());
    assert!(entries[6].date_family.is_none());
    assert!(entries[0].name.starts_with("latest"));
    assert!(plan.read_only().is_err());
    assert_eq!(
        boxed_fixture(|| saved.lookup(
            item_id.clone(),
            ViewLookupRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: plan.generation.clone(),
                name: entries[0].name.clone(),
            }
        ))
        .await
        .unwrap()
        .entry,
        Some(entries[0].clone())
    );
    let files = directory(&entries[0]);
    let first = boxed_fixture(|| {
        saved.page(
            item_id.clone(),
            request(&plan, files.clone(), String::new(), 128),
        )
    })
    .await
    .unwrap();
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    let rest = boxed_fixture(|| {
        saved.page(
            item_id.clone(),
            request(&plan, files.clone(), first.through.clone(), 128),
        )
    })
    .await
    .unwrap();
    assert_eq!(rest.entries.len(), 2);
    assert!(!rest.has_more);
    assert_eq!(first.entries[0].name, "0001.jpg");
    assert_eq!(rest.entries[1].name, "0130.jpg");
    let bindings = first
        .entries
        .iter()
        .chain(&rest.entries)
        .map(|entry| match &entry.identity {
            EntryIdentity::Representation {
                work,
                artifact,
                binding,
                file,
            } => {
                assert_eq!(work, &ids["latest"]);
                assert_eq!(artifact, &ids["artifact"]);
                assert_eq!(file, &ids["file"]);
                binding.clone()
            }
            _ => panic!("expected full binding identity"),
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(bindings.len(), 130);
    assert_eq!(
        boxed_fixture(|| saved.lookup(
            item_id.clone(),
            ViewLookupRequest {
                view: definition.identity.clone(),
                directory: files.clone(),
                generation: plan.generation.clone(),
                name: rest.entries[1].name.clone(),
            }
        ))
        .await
        .unwrap()
        .entry,
        Some(rest.entries[1].clone())
    );
    let unopened_child = directory(
        entries
            .iter()
            .find(|entry| work_id(entry) == ids["tie-a"])
            .unwrap(),
    );
    let space = library.space();
    let input = owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_retain_current(&space, "saved-view-fixture")
                    .await
                    .map_err(|_| ConnectError::failed_precondition("retain fixture"))
            })
        })
        .await
        .unwrap();
    let retained_plan = RetainedViewPlan::new(plan.clone(), input.clone()).unwrap();
    let retained = RetainedView::new(owner.clone(), retained_plan.clone()).unwrap();
    let reader = retained.views().unwrap();
    let root_request = request(&plan, plan.root.clone(), String::new(), 2);
    let old_root = boxed_fixture(|| reader.page(root_request.clone()))
        .await
        .unwrap();
    let retained_first =
        boxed_fixture(|| reader.page(request(&plan, files.clone(), String::new(), 128)))
            .await
            .unwrap();
    // Identical page contents have read-point-specific cursors, even while the
    // retained input shares the current physical source. Neither is transferable.
    assert_ne!(retained_first.through, first.through);
    assert_eq!(
        retained_first,
        ViewPage {
            through: retained_first.through.clone(),
            ..first.clone()
        }
    );
    assert_eq!(
        boxed_fixture(|| reader.page(request(&plan, files.clone(), first.through.clone(), 128)))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(
        boxed_fixture(|| saved.page(
            item_id.clone(),
            request(&plan, files.clone(), retained_first.through.clone(), 128),
        ))
        .await
        .unwrap_err()
        .code,
        ErrorCode::Aborted
    );

    library
        .apply(
            "live-edit".into(),
            None,
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(ids["latest"].clone()),
                    title: "changed latest".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(ids["latest"].clone()),
                    key: TimeField::Published.property().into(),
                    value: Some(0.into()),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(ids["file"].clone()),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        boxed_fixture(|| saved.page(item_id.clone(), root_request.clone()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let new_plan = saved.open(item_id.clone()).await.unwrap();
    assert_eq!(new_plan.generation.plan, plan.generation.plan);
    assert_ne!(new_plan.generation.change_head, plan.generation.change_head);
    let live = boxed_fixture(|| {
        saved.page(
            item_id.clone(),
            request(&new_plan, new_plan.root.clone(), String::new(), 128),
        )
    })
    .await
    .unwrap();
    assert_ne!(work_id(&live.entries[0]), ids["latest"]);
    assert!(
        boxed_fixture(|| saved.page(
            item_id.clone(),
            request(&new_plan, files.clone(), String::new(), 128)
        ))
        .await
        .unwrap()
        .entries
        .is_empty()
    );
    assert_eq!(
        boxed_fixture(|| reader.page(root_request.clone()))
            .await
            .unwrap(),
        old_root
    );
    assert_eq!(
        boxed_fixture(|| reader.page(request(&plan, files.clone(), String::new(), 128)))
            .await
            .unwrap(),
        retained_first
    );
    // Continue the pre-edit retained cursor after the backing source switches to
    // history. All 130 original bindings remain covered by these exact pages.
    let retained_rest = boxed_fixture(|| {
        reader.page(request(
            &plan,
            files.clone(),
            retained_first.through.clone(),
            128,
        ))
    })
    .await
    .unwrap();
    assert_eq!(retained_rest, rest);
    saved
        .set_enabled("disable".into(), None, item_id.clone(), false)
        .await
        .unwrap();
    let disabled = saved.open(item_id.clone()).await.unwrap();
    assert_eq!(
        boxed_fixture(|| saved.page(
            item_id.clone(),
            request(&disabled, disabled.root.clone(), String::new(), 128)
        ))
        .await
        .unwrap()
        .entries,
        live.entries
    );
    let mut replacement = definition.clone();
    replacement.identity.version += 1;
    replacement.order.reverse();
    saved
        .replace(
            "replace".into(),
            None,
            SavedView {
                item_id: item_id.clone(),
                definition: replacement.clone(),
                matching: compile(&replacement),
                enabled: false,
            },
        )
        .await
        .unwrap();
    assert_ne!(
        saved.open(item_id.clone()).await.unwrap().generation.plan,
        plan.generation.plan
    );
    assert_eq!(
        boxed_fixture(|| reader.page(root_request.clone()))
            .await
            .unwrap(),
        old_root
    );
    let bytes = serde_json::to_vec(&retained_plan).unwrap();
    drop(reader);
    drop(retained);
    drop(saved);
    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "pages");
    assert_eq!(
        library
            .saved_views()
            .get(item_id.clone())
            .await
            .unwrap()
            .definition,
        replacement
    );
    assert!(
        !library
            .saved_views()
            .get(item_id.clone())
            .await
            .unwrap()
            .enabled
    );
    let retained =
        RetainedView::new(owner.clone(), RetainedViewPlan::from_json(&bytes).unwrap()).unwrap();
    let reader = retained.views().unwrap();
    assert_eq!(
        boxed_fixture(|| reader.page(root_request.clone()))
            .await
            .unwrap(),
        old_root
    );
    assert_eq!(
        boxed_fixture(|| reader.page(request(&plan, files.clone(), String::new(), 128)))
            .await
            .unwrap(),
        retained_first
    );
    assert_eq!(
        boxed_fixture(|| reader.page(request(&plan, files, retained_first.through, 128)))
            .await
            .unwrap(),
        retained_rest
    );
    // Resolve a retained filename before this child has ever been listed.
    let cold_child = boxed_fixture(|| {
        reader.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: unopened_child.clone(),
            generation: plan.generation.clone(),
            name: "original.jpg".into(),
        })
    })
    .await
    .unwrap()
    .entry
    .unwrap();
    assert_eq!(cold_child.name, "original.jpg");
    // This child was never visited before the live edit or database reopen.
    let child =
        boxed_fixture(|| reader.page(request(&plan, unopened_child.clone(), String::new(), 128)))
            .await
            .unwrap();
    assert_eq!(child.entries.len(), 1);
    assert_eq!(child.entries[0], cold_child);
    assert!(child.read_only);
    match &child.entries[0].identity {
        EntryIdentity::Representation {
            work,
            binding,
            file,
            ..
        } => {
            assert_eq!(work, &ids["tie-a"]);
            assert_eq!(file, &ids["file"]);
            assert!(!bindings.contains(binding));
        }
        _ => panic!("expected independent retained binding"),
    }
    assert_eq!(
        boxed_fixture(|| reader.lookup(ViewLookupRequest {
            view: definition.identity.clone(),
            directory: unopened_child,
            generation: plan.generation.clone(),
            name: child.entries[0].name.clone(),
        }))
        .await
        .unwrap()
        .entry,
        Some(child.entries[0].clone())
    );
    library
        .saved_views()
        .remove("remove".into(), None, item_id)
        .await
        .unwrap();
    assert_eq!(
        boxed_fixture(|| reader.page(root_request.clone()))
            .await
            .unwrap(),
        old_root
    );
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_release_retained(&input)
                    .await
                    .map_err(|_| ConnectError::failed_precondition("release fixture"))
            })
        })
        .await
        .unwrap();
    assert!(boxed_fixture(|| reader.page(root_request)).await.is_err());
    drop(reader);
    drop(retained);
    drop(library);
    owner.close().await.unwrap();
}
