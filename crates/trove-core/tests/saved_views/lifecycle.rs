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
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn saved_work_pages_keep_binding_identity_and_reject_a_changed_generation() {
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
    assert_eq!(rest.entries.len(), 3);
    assert!(!rest.has_more);
    assert_eq!(first.entries[0].name, "0001.jpg");
    assert_eq!(rest.entries[1].name, "0130.jpg");
    assert_eq!(rest.entries[2].name, "cover.jpg");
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
                ..
            } => {
                assert_eq!(work, &ids["latest"]);
                assert_eq!(artifact, &ids["artifact"]);
                assert_eq!(file, &ids["file"]);
                binding.clone()
            }
            _ => panic!("expected full binding identity"),
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(bindings.len(), 131);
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
    let root_request = request(&plan, plan.root.clone(), String::new(), 2);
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
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn saved_preset_views_round_trip_25_providers_under_16kib_budget() {
    boxed_fixture(preset_views_25_providers_fixture).await;
}

fn synthetic_provider_spec(index: usize) -> ProviderViewSpec {
    let layouts = [
        NativeViewLayout::CreatorWorks,
        NativeViewLayout::CreatorMediaHybrid,
        NativeViewLayout::CreatorFlat,
        NativeViewLayout::ChannelDateFlat,
        NativeViewLayout::YearFlat,
        NativeViewLayout::SourceTree,
        NativeViewLayout::FlatWorks,
    ];
    let layout = layouts[index % layouts.len()];
    let id = format!("provider_{index:02}");
    let label = format!("Provider {index:02}");
    let short_code = Some(format!("p{index:02}"));
    let creator_role = match layout {
        NativeViewLayout::CreatorWorks
        | NativeViewLayout::CreatorMediaHybrid
        | NativeViewLayout::CreatorFlat
        | NativeViewLayout::ChannelDateFlat => Some("creator".into()),
        _ => None,
    };
    let group_as_work_in_date_type = matches!(
        layout,
        NativeViewLayout::CreatorWorks | NativeViewLayout::CreatorMediaHybrid
    );
    let date_keep_videos_flat = layout == NativeViewLayout::CreatorMediaHybrid;
    let date_creator_split_at = (index < 3).then_some(25);
    let date_source_label = index.is_multiple_of(3).then(|| DateSourceLabel {
        code: Some(format!("p{index:02}")),
        separator: Some(".".into()),
        max_chars: 24,
    });
    ProviderViewSpec {
        id,
        label,
        short_code,
        layout,
        creator_role,
        group_as_work_in_date_type,
        date_keep_videos_flat,
        date_source_label,
        date_creator_split_at,
    }
}

async fn preset_views_25_providers_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("saved-presets.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "saved-presets");
    initialize(&library).await;
    let saved = library.saved_views();

    let providers: Vec<ProviderViewSpec> = (0..25).map(synthetic_provider_spec).collect();
    let native_def = presets::native_with_providers(&providers);
    let date_def = presets::date_type_with_providers(&providers);
    let registry = presets::registry().unwrap();
    let native_matching = registry.compile(&native_def.query).unwrap();
    let date_matching = registry.compile(&date_def.query).unwrap();

    // Confirm the expanded native tree would blow past the 16 KiB property cap
    // without compact preset encoding.
    let expanded_native_bytes = serde_json::to_vec(&serde_json::json!({
        "definition": &native_def,
        "matching": &native_matching,
    }))
    .unwrap()
    .len();
    assert!(
        expanded_native_bytes > MAX_ITEM_PROPERTIES_BYTES,
        "expected expanded 25-provider native definition to exceed 16 KiB, got {expanded_native_bytes}"
    );

    let native_id = saved
        .create(
            "create-native-25".into(),
            None,
            native_def.clone(),
            native_matching.clone(),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let date_id = saved
        .create(
            "create-date-25".into(),
            None,
            date_def.clone(),
            date_matching.clone(),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    for (item_id, expected_preset, expected_version, expected_def, expected_matching) in [
        (
            &native_id,
            "native",
            presets::VIEW_VERSION,
            &native_def,
            &native_matching,
        ),
        (
            &date_id,
            "date_type",
            presets::DATE_TYPE_VIEW_VERSION,
            &date_def,
            &date_matching,
        ),
    ] {
        let raw = library.get(item_id.clone()).await.unwrap();
        let stored_bytes = serde_json::to_vec(&raw.properties).unwrap().len();
        assert!(
            stored_bytes < MAX_ITEM_PROPERTIES_BYTES,
            "stored {expected_preset} properties should stay well under 16 KiB, got {stored_bytes}"
        );
        let program = &raw.properties[PROGRAM_PROPERTY];
        assert_eq!(program["preset"], expected_preset);
        assert_eq!(program["version"], expected_version);
        assert!(program.get("definition").is_none());

        let loaded = saved.get(item_id.clone()).await.unwrap();
        assert_eq!(loaded.definition, *expected_def);
        assert_eq!(loaded.matching, *expected_matching);
        assert!(loaded.enabled);

        let opened = saved.open(item_id.clone()).await.unwrap();
        let state = library.state().await.unwrap();
        let live_plan = ViewPlan::new(expected_def.clone(), &registry, &state).unwrap();
        assert_eq!(opened.definition, *expected_def);
        assert_eq!(opened.matching, *expected_matching);
        assert_eq!(opened.generation.plan, live_plan.generation.plan);
    }

    let listed = saved.list(String::new(), 128).await.unwrap();
    assert_eq!(listed.entries.len(), 2);
    assert!(
        listed
            .entries
            .iter()
            .any(|v| v.item_id == native_id && v.definition == native_def)
    );
    assert!(
        listed
            .entries
            .iter()
            .any(|v| v.item_id == date_id && v.definition == date_def)
    );

    // Replace with 26 providers (still compact) and verify plan digest updates cleanly.
    let mut providers_26 = providers.clone();
    providers_26.push(synthetic_provider_spec(25));
    let native_26 = presets::native_with_providers(&providers_26);
    let old_plan = saved.open(native_id.clone()).await.unwrap();
    saved
        .replace(
            "replace-native-26".into(),
            None,
            SavedView {
                item_id: native_id.clone(),
                definition: native_26.clone(),
                matching: native_matching.clone(),
                enabled: false,
            },
        )
        .await
        .unwrap();
    let replaced = saved.get(native_id.clone()).await.unwrap();
    assert_eq!(replaced.definition, native_26);
    assert!(!replaced.enabled);
    let new_plan = saved.open(native_id.clone()).await.unwrap();
    assert_ne!(new_plan.generation.plan, old_plan.generation.plan);
    let live_26 = ViewPlan::new(
        native_26.clone(),
        &registry,
        &library.state().await.unwrap(),
    )
    .unwrap();
    assert_eq!(new_plan.generation.plan, live_26.generation.plan);

    // Corrupt stored PresetProgram payloads and verify strict decode rejection + replace repair.
    let raw_native = library.get(native_id.clone()).await.unwrap();
    let valid_program = raw_native.properties[PROGRAM_PROPERTY].clone();

    let mut wrong_version = valid_program.clone();
    wrong_version["version"] = serde_json::json!(999);

    let mut duplicate_provider = valid_program.clone();
    let first = duplicate_provider["providers"][0].clone();
    duplicate_provider["providers"]
        .as_array_mut()
        .unwrap()
        .push(first);

    let mut invalid_provider = valid_program.clone();
    invalid_provider["providers"][0]["id"] = serde_json::json!("local");

    let mut unknown_field = valid_program.clone();
    unknown_field["extra"] = serde_json::json!(true);

    let mut wrong_matching = valid_program.clone();
    wrong_matching["matching"] = serde_json::to_value(&date_matching).unwrap();

    for (idx, corrupt) in [
        wrong_version,
        duplicate_provider,
        invalid_provider,
        unknown_field,
        wrong_matching,
    ]
    .into_iter()
    .enumerate()
    {
        library
            .apply(
                format!("corrupt-preset-{idx}"),
                None,
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(native_id.clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: PROGRAM_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(corrupt),
                    }],
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            saved.get(native_id.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument,
            "corrupt preset case {idx} must be rejected"
        );
        assert_eq!(
            saved.list(String::new(), 128).await.unwrap_err().code,
            ErrorCode::InvalidArgument,
            "corrupt preset case {idx} must fail list"
        );
    }

    // Repair via SavedViews::replace and verify full persistence across database reopen.
    saved
        .replace("repair-preset".into(), None, replaced.clone())
        .await
        .unwrap();
    assert_eq!(saved.get(native_id.clone()).await.unwrap(), replaced);

    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "saved-presets");
    let reopened = library.saved_views();
    assert_eq!(reopened.get(native_id.clone()).await.unwrap(), replaced);
    assert_eq!(
        reopened.open(native_id).await.unwrap().generation.plan,
        live_26.generation.plan
    );
    assert_eq!(reopened.get(date_id).await.unwrap().definition, date_def);

    drop(library);
    owner.close().await.unwrap();
}
