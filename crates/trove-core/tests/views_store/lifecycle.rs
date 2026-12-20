use super::*;

#[inline(never)]
fn boxed_fixture<F: std::future::Future>(make_future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make_future())
}

#[tokio::test]
async fn view_store_crud_receipts_paging_registry_closure_and_reopen() {
    boxed_fixture(crud_lifecycle).await;
}

async fn crud_lifecycle() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("views.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "views");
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
    let store = library.view_store();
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
    let spec = mount_spec(definition.clone(), matching.clone());
    let expected = Some(library.state().await.unwrap().applied_version);
    let made = store
        .create("save".into(), expected.clone(), spec.clone(), true)
        .await
        .unwrap();
    assert!(made.receipt.durable && made.receipt.applied && !made.receipt.duplicate);
    let item_id = made.created_items[CREATED_VIEW].clone();
    assert_eq!(
        uuid::Uuid::parse_str(&item_id).unwrap().to_string(),
        item_id
    );
    let retried = store
        .create("save".into(), expected.clone(), spec.clone(), true)
        .await
        .unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(retried.receipt.batch_id, made.receipt.batch_id);
    assert_eq!(retried.created_items, made.created_items);
    assert_eq!(
        store
            .create("save".into(), expected, spec.clone(), false)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let raw = library.get(item_id.clone()).await.unwrap();
    assert_eq!(raw.summary.kind, ItemContentKind::Metadata);
    assert_eq!(raw.summary.types, [VIEW_TYPE]);
    let stored_def = &raw.properties[VIEW_DEFINITION_PROPERTY];
    assert_eq!(
        stored_def["mount"]["program"]["definition"],
        serde_json::to_value(&definition).unwrap()
    );
    assert_eq!(
        stored_def["mount"]["program"]["matching"],
        serde_json::to_value(&matching).unwrap()
    );
    assert!(!raw.properties.contains_key("epoch"));
    assert!(!raw.properties.contains_key("change_head"));
    let exact = ViewRecord {
        item_id: item_id.clone(),
        spec: spec.clone(),
        enabled: true,
    };
    assert_eq!(store.get(item_id.clone()).await.unwrap(), exact);

    // Another registry can reuse the same labels but cannot alter the persisted
    // expanded program, either before or after reopening the actual database.
    let changed_registry = registry(ItemPredicate::Or {
        predicates: Vec::new(),
    });
    let changed = changed_registry.compile(&definition.query).unwrap();
    assert_ne!(changed, matching);
    let plan = store.open_mount(item_id.clone()).await.unwrap();
    assert_eq!(plan.matching, matching);
    let current = library.state().await.unwrap();
    assert_eq!(plan.generation.change_head, current.change_head);
    let live_plan = ViewPlan::new(definition.clone(), &original, &current).unwrap();
    assert_eq!(plan.generation, live_plan.generation);
    let old_matching_page = boxed_fixture(|| {
        store.page_mount(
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
        store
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
    let disabled = store
        .set_enabled("disable".into(), expected.clone(), item_id.clone(), false)
        .await
        .unwrap();
    let retried = store
        .set_enabled("disable".into(), expected, item_id.clone(), false)
        .await
        .unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(disabled.receipt.batch_id, retried.receipt.batch_id);
    let mut raw_disabled = library.get(item_id.clone()).await.unwrap();
    assert_eq!(
        raw_disabled.properties[VIEW_DEFINITION_PROPERTY],
        *stored_def
    );
    assert_eq!(raw_disabled.summary.title, "custom catalog title");
    assert_eq!(
        raw_disabled.properties["fixture:note"],
        serde_json::json!({"keep": [1, 2]})
    );
    assert!(!store.get(item_id.clone()).await.unwrap().enabled);
    assert_eq!(
        store.open_mount(item_id.clone()).await.unwrap().matching,
        matching
    );

    // Editing presentation / actions / name leaves `mount_plan_digest` strictly unchanged
    // and `preview_mount_diff` reports `mount_changed: false`!
    let mut presentation_only = spec.clone();
    presentation_only.name = "Renamed Display".into();
    presentation_only.presentation.layout = ViewLayout::Gallery;
    presentation_only
        .presentation
        .fields
        .push(ViewFieldDisplay::new("dir.rating100", FieldFormat::Rating));
    assert_eq!(
        presentation_only.mount_plan_digest().unwrap(),
        spec.mount_plan_digest().unwrap()
    );
    let diff = store
        .preview_mount_diff(item_id.clone(), &presentation_only, None)
        .await
        .unwrap();
    assert!(!diff.mount_changed);
    assert!(!diff.requires_confirmation);

    // Changing mount ordering changes `mount_plan_digest` and triggers diff confirmation.
    let mut replacement_def = definition.clone();
    replacement_def.identity.version = 2;
    replacement_def.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Desc,
    }];
    let replacement_spec = mount_spec(replacement_def.clone(), matching.clone());
    assert_ne!(
        replacement_spec.mount_plan_digest().unwrap(),
        spec.mount_plan_digest().unwrap()
    );
    let mount_diff = store
        .preview_mount_diff(item_id.clone(), &replacement_spec, None)
        .await
        .unwrap();
    assert!(mount_diff.mount_changed);
    assert!(mount_diff.requires_confirmation);

    let expected = Some(library.state().await.unwrap().applied_version);
    let replacement_record = ViewRecord {
        item_id: item_id.clone(),
        spec: replacement_spec.clone(),
        enabled: false,
    };
    let replaced = store
        .replace(
            "replace".into(),
            expected.clone(),
            replacement_record.clone(),
        )
        .await
        .unwrap();
    let duplicate = store
        .replace("replace".into(), expected, replacement_record)
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, replaced.receipt.batch_id);
    assert!(replaced.created_items.is_empty());
    let mut after = library.get(item_id.clone()).await.unwrap();
    raw_disabled.properties.remove(VIEW_DEFINITION_PROPERTY);
    after.properties.remove(VIEW_DEFINITION_PROPERTY);
    assert_eq!(after, raw_disabled);
    assert_ne!(
        store
            .open_mount(item_id.clone())
            .await
            .unwrap()
            .generation
            .plan,
        plan.generation.plan
    );
    store
        .set_enabled("enable".into(), None, item_id.clone(), true)
        .await
        .unwrap();

    // Save-As creates a brand-new UUIDv7 Item, strips `mount`, and preserves a read
    // reference to the original mounted directory view.
    let saved_copy = store
        .save_as(item_id.clone(), "My Copy".into(), None, true)
        .await
        .unwrap();
    assert_ne!(saved_copy.item_id, item_id);
    assert!(saved_copy.record.spec.mount.is_none());
    assert_eq!(saved_copy.record.spec.name, "My Copy");
    assert_eq!(
        saved_copy.record.spec.source,
        ViewSource::Directory {
            view_id: Some(item_id.clone()),
            subroot: Vec::new(),
        }
    );
    // Opening the saved-as copy resolves cleanly through its `view_id` reference!
    let copy_plan = store.open_mount(saved_copy.item_id.clone()).await.unwrap();
    assert_eq!(
        copy_plan.generation.plan,
        store
            .open_mount(item_id.clone())
            .await
            .unwrap()
            .generation
            .plan
    );

    let first_page = store.list(String::new(), 1).await.unwrap();
    assert_eq!(first_page.entries.len(), 1);
    assert!(first_page.has_more);
    let second_page = store.list(first_page.through, 128).await.unwrap();
    assert_eq!(second_page.entries.len(), 1);
    assert!(!second_page.has_more);
    assert_eq!(
        first_page
            .entries
            .into_iter()
            .chain(second_page.entries)
            .map(|view| view.item_id)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([item_id.clone(), saved_copy.item_id.clone()])
    );

    let other = Library::new(Client::direct(owner.clone()), "other-workspace");
    other.view_store().initialize().await.unwrap();
    assert!(
        other
            .view_store()
            .list(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(other.view_store().get(item_id.clone()).await.is_err());
    drop(other);

    let final_record = store.get(item_id.clone()).await.unwrap();
    let final_plan = store.open_mount(item_id.clone()).await.unwrap();
    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "views");
    let store = library.view_store();
    assert_eq!(store.get(item_id.clone()).await.unwrap(), final_record);
    assert_eq!(
        store
            .open_mount(item_id.clone())
            .await
            .unwrap()
            .generation
            .plan,
        final_plan.generation.plan
    );
    let reopened_plan = store.open_mount(item_id.clone()).await.unwrap();
    let reopened_page = boxed_fixture(|| {
        store.page_mount(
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
    let removed = store
        .remove("remove".into(), expected.clone(), item_id.clone())
        .await
        .unwrap();
    let repeated = store
        .remove("remove".into(), expected, item_id.clone())
        .await
        .unwrap();
    assert!(repeated.receipt.duplicate);
    assert_eq!(removed.receipt.batch_id, repeated.receipt.batch_id);
    assert_eq!(
        store.get(item_id.clone()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(store.open_mount(item_id).await.is_err());
    // Saved-as copy's dangling reference now fails cleanly on open_mount!
    assert_eq!(
        store
            .open_mount(saved_copy.item_id.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let remaining = store.list(String::new(), 128).await.unwrap();
    assert_eq!(remaining.entries.len(), 1);
    assert_eq!(remaining.entries[0].item_id, saved_copy.item_id);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn view_store_work_pages_keep_binding_identity_and_reject_changed_generation() {
    boxed_fixture(paging_lifecycle).await;
}

async fn paging_lifecycle() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("view-pages.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "pages");
    let ids = fixture(&library).await;
    let definition = definition("fixture:published");
    let store = library.view_store();
    let item_id = store
        .create(
            "save".into(),
            None,
            mount_spec(definition.clone(), compile(&definition)),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = store.open_mount(item_id.clone()).await.unwrap();
    let mut entries = Vec::new();
    let mut after = String::new();
    for _ in 0..4 {
        let page = boxed_fixture(|| {
            store.page_mount(item_id.clone(), request(&plan, plan.root.clone(), after, 2))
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
        boxed_fixture(|| store.lookup_mount(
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
        store.page_mount(
            item_id.clone(),
            request(&plan, files.clone(), String::new(), 128),
        )
    })
    .await
    .unwrap();
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    let rest = boxed_fixture(|| {
        store.page_mount(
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
        boxed_fixture(|| store.lookup_mount(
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
        boxed_fixture(|| store.page_mount(item_id.clone(), root_request.clone()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let new_plan = store.open_mount(item_id.clone()).await.unwrap();
    assert_eq!(new_plan.generation.plan, plan.generation.plan);
    assert_ne!(new_plan.generation.change_head, plan.generation.change_head);
    let live = boxed_fixture(|| {
        store.page_mount(
            item_id.clone(),
            request(&new_plan, new_plan.root.clone(), String::new(), 128),
        )
    })
    .await
    .unwrap();
    assert_ne!(work_id(&live.entries[0]), ids["latest"]);
    assert!(
        boxed_fixture(|| store.page_mount(
            item_id.clone(),
            request(&new_plan, files.clone(), String::new(), 128)
        ))
        .await
        .unwrap()
        .entries
        .is_empty()
    );
    store
        .set_enabled("disable".into(), None, item_id.clone(), false)
        .await
        .unwrap();
    let disabled = store.open_mount(item_id.clone()).await.unwrap();
    assert_eq!(
        boxed_fixture(|| store.page_mount(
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
    store
        .replace(
            "replace".into(),
            None,
            ViewRecord {
                item_id: item_id.clone(),
                spec: mount_spec(replacement.clone(), compile(&replacement)),
                enabled: false,
            },
        )
        .await
        .unwrap();
    assert_ne!(
        store
            .open_mount(item_id.clone())
            .await
            .unwrap()
            .generation
            .plan,
        plan.generation.plan
    );
    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "pages");
    let loaded = library.view_store().get(item_id.clone()).await.unwrap();
    assert_eq!(loaded.spec.mount.unwrap().definition, replacement);
    assert!(!loaded.enabled);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn preset_mount_views_round_trip_25_providers_under_16kib_budget() {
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
    let db = format!("sqlite:{}", temp.path().join("view-presets.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "view-presets");
    initialize(&library).await;
    let store = library.view_store();

    let providers: Vec<ProviderViewSpec> = (0..25).map(synthetic_provider_spec).collect();
    let native_def = presets::native_with_providers(&providers);
    let date_def = presets::date_type_with_providers(&providers);
    let registry = presets::registry().unwrap();
    let native_matching = registry.compile(&native_def.query).unwrap();
    let date_matching = registry.compile(&date_def.query).unwrap();

    // Confirm expanded native tree exceeds 16 KiB without compact preset encoding.
    let expanded_native_bytes = serde_json::to_vec(&serde_json::json!({
        "definition": &native_def,
        "matching": &native_matching,
    }))
    .unwrap()
    .len();
    assert!(expanded_native_bytes > MAX_ITEM_PROPERTIES_BYTES);

    let native_id = store
        .create(
            "create-native-25".into(),
            None,
            mount_spec(native_def.clone(), native_matching.clone()),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let date_id = store
        .create(
            "create-date-25".into(),
            None,
            mount_spec(date_def.clone(), date_matching.clone()),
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
        let program = &raw.properties[VIEW_DEFINITION_PROPERTY]["mount"]["program"];
        assert_eq!(program["preset"], expected_preset);
        assert_eq!(program["version"], expected_version);
        assert!(program.get("definition").is_none());

        let loaded = store.get(item_id.clone()).await.unwrap();
        let mount = loaded.spec.mount.as_ref().unwrap();
        assert_eq!(mount.definition, *expected_def);
        assert_eq!(mount.matching, *expected_matching);
        assert!(loaded.enabled);

        let opened = store.open_mount(item_id.clone()).await.unwrap();
        let state = library.state().await.unwrap();
        let live_plan = ViewPlan::new(expected_def.clone(), &registry, &state).unwrap();
        assert_eq!(opened.definition, *expected_def);
        assert_eq!(opened.matching, *expected_matching);
        assert_eq!(opened.generation.plan, live_plan.generation.plan);
    }

    let listed = store.list(String::new(), 128).await.unwrap();
    assert_eq!(listed.entries.len(), 2);

    // Replace with 26 providers (still compact) and verify plan digest updates cleanly.
    let mut providers_26 = providers.clone();
    providers_26.push(synthetic_provider_spec(25));
    let native_26 = presets::native_with_providers(&providers_26);
    let old_plan = store.open_mount(native_id.clone()).await.unwrap();
    let record_26 = ViewRecord {
        item_id: native_id.clone(),
        spec: mount_spec(native_26.clone(), native_matching.clone()),
        enabled: false,
    };
    store
        .replace("replace-native-26".into(), None, record_26)
        .await
        .unwrap();
    let replaced = store.get(native_id.clone()).await.unwrap();
    assert_eq!(replaced.spec.mount.as_ref().unwrap().definition, native_26);
    assert!(!replaced.enabled);
    let new_plan = store.open_mount(native_id.clone()).await.unwrap();
    assert_ne!(new_plan.generation.plan, old_plan.generation.plan);
    let live_26 = ViewPlan::new(
        native_26.clone(),
        &registry,
        &library.state().await.unwrap(),
    )
    .unwrap();
    assert_eq!(new_plan.generation.plan, live_26.generation.plan);

    // Corrupt stored PresetMountProgram payloads and verify strict decode rejection + replace repair.
    let raw_native = library.get(native_id.clone()).await.unwrap();
    let valid_def = raw_native.properties[VIEW_DEFINITION_PROPERTY].clone();

    let mut wrong_version = valid_def.clone();
    wrong_version["mount"]["program"]["version"] = serde_json::json!(999);

    let mut duplicate_provider = valid_def.clone();
    let first = duplicate_provider["mount"]["program"]["providers"][0].clone();
    duplicate_provider["mount"]["program"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(first);

    let mut invalid_provider = valid_def.clone();
    invalid_provider["mount"]["program"]["providers"][0]["id"] = serde_json::json!("local");

    let mut unknown_field = valid_def.clone();
    unknown_field["mount"]["program"]["extra"] = serde_json::json!(true);

    let mut wrong_matching = valid_def.clone();
    wrong_matching["mount"]["program"]["matching"] = serde_json::to_value(&date_matching).unwrap();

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
                        key: VIEW_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(corrupt),
                    }],
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            store.get(native_id.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument,
            "corrupt preset case {idx} must be rejected"
        );
        assert_eq!(
            store.list(String::new(), 128).await.unwrap_err().code,
            ErrorCode::InvalidArgument,
            "corrupt preset case {idx} must fail list"
        );
    }

    // Repair via ViewStore::replace and verify full persistence across database reopen.
    store
        .replace("repair-preset".into(), None, replaced.clone())
        .await
        .unwrap();
    assert_eq!(store.get(native_id.clone()).await.unwrap(), replaced);

    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "view-presets");
    let reopened = library.view_store();
    assert_eq!(reopened.get(native_id.clone()).await.unwrap(), replaced);
    assert_eq!(
        reopened
            .open_mount(native_id)
            .await
            .unwrap()
            .generation
            .plan,
        live_26.generation.plan
    );
    assert_eq!(
        reopened
            .get(date_id)
            .await
            .unwrap()
            .spec
            .mount
            .unwrap()
            .definition,
        date_def
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn p1_05_mount_subroot_rejects_escape_reads_and_previews_accurate_subroot_diffs() {
    boxed_fixture(subroot_enforcement_and_diff_fixture).await;
}

async fn subroot_enforcement_and_diff_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("subroot-p1-05.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "subroot-p1-05");
    initialize(&library).await;

    // Seed files under `local/GalleryA/sub/a.jpg` and sibling `local/GalleryB/b.jpg`.
    let ts = 1_741_564_800_000i64;
    for (suffix, title, parent_dir, rel_path, fname) in [
        ("a", "Work A", "GalleryA/sub", "GalleryA/sub/a.jpg", "a.jpg"),
        ("b", "Work B", "GalleryB", "GalleryB/b.jpg", "b.jpg"),
    ] {
        let pres = serde_json::to_value(PresentationFacts {
            original_name: Some(fname.into()),
            ..Default::default()
        })
        .unwrap();
        let hash = blake3::hash(format!("p1-05-{suffix}").as_bytes())
            .to_hex()
            .to_string();
        library
            .apply(
                format!("seed-{suffix}"),
                None,
                vec![
                    item(
                        "w",
                        title,
                        [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (TimeField::Published.property().into(), ts.into()),
                        ]
                        .into(),
                        vec![CATALOG_TYPE.into(), WORK_TYPE.into()],
                    ),
                    item(
                        "a",
                        fname,
                        [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (MEDIA_KIND.into(), "image".into()),
                            (MEDIA_MIME.into(), "image/jpeg".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                            (TimeField::LatestImport.property().into(), ts.into()),
                            (PRESENTATION_FACTS.into(), pres.clone()),
                        ]
                        .into(),
                        vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    ),
                    ItemMutation::Create {
                        temp_id: "f".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: fname.into(),
                        properties: ItemProperties::new(),
                        file: Some(ItemFile {
                            hash,
                            size: 1024,
                            media_type: "image/jpeg".into(),
                        }),
                    },
                    item(
                        "loc",
                        fname,
                        [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (SOURCE_PARENT_DIR.into(), parent_dir.into()),
                            (SOURCE_REL_PATH.into(), rel_path.into()),
                        ]
                        .into(),
                        vec![SOURCE_LOCATION_TYPE.into()],
                    ),
                    ItemMutation::Link {
                        temp_id: "wa".into(),
                        parent: ItemRef::Temp("w".into()),
                        child: ItemRef::Temp("a".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [
                            (SOURCE_PROPERTY.into(), "fixture".into()),
                            (CONFIRMED_PROPERTY.into(), true.into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "af".into(),
                        parent: ItemRef::Temp("a".into()),
                        child: ItemRef::Temp("f".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [
                            (SOURCE_PROPERTY.into(), "fixture".into()),
                            (CONFIRMED_PROPERTY.into(), true.into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                            (VARIANT_KEY.into(), "original".into()),
                            (IS_PREFERRED.into(), true.into()),
                            (PRESENTATION_FACTS.into(), pres),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "aloc".into(),
                        parent: ItemRef::Temp("a".into()),
                        child: ItemRef::Temp("loc".into()),
                        relation: LOCATED_AT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: ItemProperties::new(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
    }

    let store = library.view_store();
    let native_def = presets::native_with_providers(&[]);
    let native_match = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();

    // Create a mount restricted strictly to subroot `["local", "GalleryA"]`.
    let spec_a = ViewSpec::for_mount(
        "GalleryA Mount",
        native_def.clone(),
        native_match.clone(),
        vec!["local".into(), "GalleryA".into()],
        true,
    );
    let view_a_id = store
        .create("create-view-a".into(), None, spec_a.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let (plan, effective_root) = store
        .open_mount_effective_root(view_a_id.clone(), None)
        .await
        .unwrap();
    let local_dir = store
        .resolve_subroot(&plan, &["local".into()])
        .await
        .unwrap();
    let sibling_dir = store
        .resolve_subroot(&plan, &["local".into(), "GalleryB".into()])
        .await
        .unwrap();
    let descendant_dir = store
        .resolve_subroot(&plan, &["local".into(), "GalleryA".into(), "sub".into()])
        .await
        .unwrap();

    // 1. In-subroot reads (effective_root and descendant) succeed.
    let root_page = store
        .page_mount(
            view_a_id.clone(),
            request(&plan, effective_root.clone(), String::new(), 64),
        )
        .await
        .unwrap();
    assert_eq!(
        root_page
            .entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        vec!["sub"]
    );
    let sub_page = store
        .page_mount(
            view_a_id.clone(),
            request(&plan, descendant_dir.clone(), String::new(), 64),
        )
        .await
        .unwrap();
    assert_eq!(
        sub_page
            .entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a.jpg"]
    );
    let sub_hit = store
        .lookup_mount(
            view_a_id.clone(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: descendant_dir.clone(),
                generation: plan.generation.clone(),
                name: "a.jpg".into(),
            },
        )
        .await
        .unwrap();
    assert!(sub_hit.entry.is_some());

    // 2. Ancestor (`plan.root`, `local`) and Sibling (`local/GalleryB`) reads MUST BE REJECTED
    //    for BOTH `page_mount` and `lookup_mount`!
    for forbidden_dir in [plan.root.clone(), local_dir.clone(), sibling_dir.clone()] {
        assert_eq!(
            store
                .page_mount(
                    view_a_id.clone(),
                    request(&plan, forbidden_dir.clone(), String::new(), 64),
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            store
                .lookup_mount(
                    view_a_id.clone(),
                    ViewLookupRequest {
                        view: plan.definition.identity.clone(),
                        directory: forbidden_dir,
                        generation: plan.generation.clone(),
                        name: "b.jpg".into(),
                    },
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }

    // 3. A referencing view narrowing subroot further (`["sub"]`) rejects parent `effective_root` too!
    let narrowed_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "GalleryA Sub Ref".into(),
        source: ViewSource::Directory {
            view_id: Some(view_a_id.clone()),
            subroot: vec!["sub".into()],
        },
        query: AppViewQuery::default(),
        presentation: ViewPresentation {
            layout: ViewLayout::Column,
            fields: vec![ViewFieldDisplay::new("dir.name", FieldFormat::Text)],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    let narrowed_id = store
        .create("create-narrowed-ref".into(), None, narrowed_spec, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let (narrowed_plan, narrowed_root) = store
        .open_mount_effective_root(narrowed_id.clone(), None)
        .await
        .unwrap();
    assert_eq!(narrowed_root, descendant_dir);
    assert_eq!(
        store
            .page_mount(
                narrowed_id.clone(),
                request(&narrowed_plan, effective_root.clone(), String::new(), 64),
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let narrowed_ok = store
        .page_mount(
            narrowed_id,
            request(&narrowed_plan, narrowed_root, String::new(), 64),
        )
        .await
        .unwrap();
    assert_eq!(
        narrowed_ok
            .entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a.jpg"]
    );

    // 4. Subroot-only edit (`["local", "GalleryA"]` -> `["local", "GalleryB"]`) MUST produce
    //    accurate, non-empty path diffs in `preview_mount_diff`!
    let mut proposed_b = spec_a.clone();
    proposed_b.mount.as_mut().unwrap().subroot = vec!["local".into(), "GalleryB".into()];
    proposed_b.source = ViewSource::Directory {
        view_id: None,
        subroot: vec!["local".into(), "GalleryB".into()],
    };
    let diff = store
        .preview_mount_diff(view_a_id.clone(), &proposed_b, None)
        .await
        .unwrap();
    assert!(diff.mount_changed);
    assert!(!diff.publish_changed);
    assert!(diff.requires_confirmation);
    assert_eq!(diff.removed_paths, vec!["sub", "sub/a.jpg"]);
    assert_eq!(diff.added_paths, vec!["b.jpg"]);
    assert!(diff.renamed_paths.is_empty());

    // 5. Subroot widening (`["local", "GalleryA"]` -> `[]` full root) detects renames + additions accurately!
    let mut proposed_root = spec_a;
    proposed_root.mount.as_mut().unwrap().subroot = Vec::new();
    proposed_root.source = ViewSource::Directory {
        view_id: None,
        subroot: Vec::new(),
    };
    let widen_diff = store
        .preview_mount_diff(view_a_id, &proposed_root, None)
        .await
        .unwrap();
    assert!(widen_diff.mount_changed);
    assert!(widen_diff.requires_confirmation);
    assert!(
        widen_diff
            .renamed_paths
            .contains(&("sub/a.jpg".into(), "local/GalleryA/sub/a.jpg".into())),
        "expected file relocation rename in diff: {widen_diff:?}"
    );
    assert!(
        widen_diff
            .added_paths
            .contains(&"local/GalleryB/b.jpg".into()),
        "expected sibling file added on widen: {widen_diff:?}"
    );

    drop(library);
    owner.close().await.unwrap();
}
