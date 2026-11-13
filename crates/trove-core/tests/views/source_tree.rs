use super::*;

#[tokio::test]
async fn native_source_tree_uses_view_namespaces_and_preserves_duplicate_source_rows() {
    boxed_fixture(native_source_tree_fixture).await;
}

async fn native_source_tree_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("sources.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "sources");
    initialize(&library).await;
    composite::relations(
        &library,
        &[
            "file-store:source_artifact",
            "file-store:source_view",
            "file-store:source_path",
            "file-store:path_blob",
        ],
    )
    .await;
    let component = "Cafe\u{301}🦋".repeat(60);
    let raw = format!("original/{component}/leaf.jpg");
    let facts = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("drive".into()),
            key: "work".into(),
        }),
        ..Default::default()
    })
    .unwrap();
    let mut records = vec![
        item("work", facts, vec![WORK_TYPE.into()], "work"),
        item("artifact", ItemProperties::new(), Vec::new(), "artifact"),
        item("imported-files", ItemProperties::new(), Vec::new(), "v1"),
        // Same display label never merges canonical source View identities.
        item("imported-files", ItemProperties::new(), Vec::new(), "v2"),
        item("path", ItemProperties::new(), Vec::new(), "path"),
        item(
            "unrelated path",
            ItemProperties::new(),
            Vec::new(),
            "other-path",
        ),
        composite::file(),
    ];
    for key in ["s1", "s2", "s3"] {
        records.push(item(
            key,
            [
                (SOURCE_REL_PATH.into(), serde_json::json!(raw)),
                (
                    SOURCE_DIR_COMPONENTS.into(),
                    serde_json::json!(source_directory_components(&raw)),
                ),
            ]
            .into(),
            Vec::new(),
            key,
        ));
    }
    let ids = library
        .apply("records".into(), None, records)
        .await
        .unwrap()
        .created_items;
    let mut links = vec![
        link(
            "work",
            &ids["work"],
            &ids["artifact"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "file",
            &ids["path"],
            &ids["file"],
            "file-store:path_blob",
            ItemProperties::new(),
        ),
        // An unrelated Path to the same File must never supply a Source path.
        link(
            "other-file",
            &ids["other-path"],
            &ids["file"],
            "file-store:path_blob",
            ItemProperties::new(),
        ),
    ];
    for (s, v) in [("s1", "v1"), ("s2", "v1"), ("s3", "v2")] {
        for (suffix, target, relation) in [
            ("a", "artifact", "file-store:source_artifact"),
            ("v", v, "file-store:source_view"),
            ("p", "path", "file-store:source_path"),
        ] {
            links.push(link(
                &format!("{s}-{suffix}"),
                &ids[s],
                &ids[target],
                relation,
                ItemProperties::new(),
            ));
        }
    }
    library.apply("links".into(), None, links).await.unwrap();
    let views = library.views().unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let providers = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let drive = directory(
        providers
            .entries
            .iter()
            .find(|row| row.name == "drive")
            .unwrap(),
    );
    let mut namespace_ids = [ids["v1"].clone(), ids["v2"].clone()];
    namespace_ids.sort();
    for (name, id) in ["imported-files", "imported-files (2)"]
        .into_iter()
        .zip(&namespace_ids)
    {
        let entry = boxed_fixture(|| {
            views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: drive.clone(),
                generation: plan.generation.clone(),
                name: name.into(),
            })
        })
        .await
        .unwrap()
        .entry
        .unwrap();
        assert_eq!(entry.name, name);
        assert!(matches!(
            &directory(&entry).groups.last().unwrap().value,
            GroupValue::SourcePath { namespace, components }
                if namespace == id && components.is_empty()
        ));
    }
    let first = page(&views, &plan, drive.clone(), String::new(), 1).await;
    assert!(first.has_more);
    let second = page(&views, &plan, drive.clone(), first.through, 1).await;
    assert!(!second.has_more);
    let namespaces = [first.entries[0].clone(), second.entries[0].clone()];
    assert_eq!(
        namespaces
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["imported-files", "imported-files (2)"])
    );
    let mut retained_directory = None;
    for namespace in namespaces {
        assert_eq!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: drive.clone(),
                generation: plan.generation.clone(),
                name: namespace.name.clone()
            }))
            .await
            .unwrap()
            .entry,
            Some(namespace.clone())
        );
        let root = directory(&namespace);
        let GroupValue::SourcePath { namespace: v, .. } = root.groups.last().unwrap().value.clone()
        else {
            panic!("expected Source namespace key");
        };
        // A complete component must resolve before listing its parent.
        let original = boxed_fixture(|| {
            views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: root.clone(),
                generation: plan.generation.clone(),
                name: "original".into(),
            })
        })
        .await
        .unwrap()
        .entry
        .unwrap();
        assert_eq!(original.name, "original");
        let originals = page(&views, &plan, root.clone(), String::new(), 128).await;
        assert_eq!(originals.entries, vec![original.clone()]);
        let long_name = directory_component(&component).unwrap();
        assert!(long_name.starts_with("Cafe%CC%81%F0%9F%A6%8B"));
        assert!(long_name.ends_with('…'));
        assert!(long_name.len() <= 248);
        // A truncated raw NFD component is resolved by its decoded raw prefix.
        let cold_nested = boxed_fixture(|| {
            views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: directory(&original),
                generation: plan.generation.clone(),
                name: long_name.clone(),
            })
        })
        .await
        .unwrap()
        .entry
        .unwrap();
        let nested = page(
            &views,
            &plan,
            directory(&originals.entries[0]),
            String::new(),
            128,
        )
        .await;
        assert_eq!(nested.entries, vec![cold_nested]);
        assert_eq!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: directory(&originals.entries[0]),
                generation: plan.generation.clone(),
                name: nested.entries[0].name.clone(),
            }))
            .await
            .unwrap()
            .entry
            .as_ref(),
            Some(&nested.entries[0])
        );
        // A different readable prefix cannot select this raw component.
        assert!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: directory(&originals.entries[0]),
                generation: plan.generation.clone(),
                name: "wrong…".into(),
            }))
            .await
            .unwrap()
            .entry
            .is_none()
        );
        // The same component is not an immediate child of the namespace root.
        assert!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: root.clone(),
                generation: plan.generation.clone(),
                name: nested.entries[0].name.clone(),
            }))
            .await
            .unwrap()
            .entry
            .is_none()
        );
        let nested_key = directory(&nested.entries[0]);
        plan.validate_descendant(&root, &nested_key).unwrap();
        assert_eq!(nested_key.groups.len(), root.groups.len());
        let mut foreign_root = root.clone();
        if let GroupValue::SourcePath { namespace, .. } =
            &mut foreign_root.groups.last_mut().unwrap().value
        {
            *namespace = if v == ids["v1"] {
                ids["v2"].clone()
            } else {
                ids["v1"].clone()
            };
        }
        assert!(
            plan.validate_descendant(&foreign_root, &nested_key)
                .is_err()
        );
        let mut deep = root.clone();
        if let GroupValue::SourcePath { components, .. } =
            &mut deep.groups.last_mut().unwrap().value
        {
            *components = vec!["x".into(); 256];
        }
        // Depth does not multiply the full path into every ancestor binding.
        assert!(serde_json::to_vec(&deep).unwrap().len() < 16 * 1024);
        plan.validate_descendant(&root, &deep).unwrap();
        assert_eq!(nested.entries[0].name, long_name);
        assert!(
            matches!(&nested_key.groups.last().unwrap().value, GroupValue::SourcePath { namespace, components }
            if namespace == &v && components == &vec!["original".to_string(), component.clone()])
        );
        let a = page(&views, &plan, nested_key.clone(), String::new(), 1).await;
        let mut leaves = a.entries;
        if v == ids["v1"] {
            retained_directory = Some(nested_key.clone());
            assert!(a.has_more);
            let b = page(&views, &plan, nested_key.clone(), a.through, 1).await;
            assert!(!b.has_more);
            leaves.extend(b.entries);
            assert_eq!(leaves.len(), 2);
            assert_ne!(leaves[0].name, leaves[1].name);
        } else {
            assert_eq!(v, ids["v2"]);
            assert!(!a.has_more);
        }
        for leaf in leaves {
            match &leaf.identity {
                EntryIdentity::SourceOccurrence {
                    namespace,
                    source,
                    path,
                    binding,
                    file,
                    components,
                } => {
                    assert_eq!(namespace, &v);
                    assert_eq!(path, &ids["path"]);
                    assert_eq!(file, &ids["file"]);
                    assert_eq!(components.join("/"), raw);
                    assert_eq!(
                        leaf.name,
                        stable_occurrence_name("leaf.jpg", source, path, binding).unwrap()
                    );
                    assert!(if v == ids["v1"] {
                        source == &ids["s1"] || source == &ids["s2"]
                    } else {
                        source == &ids["s3"]
                    });
                }
                _ => panic!("expected Source occurrence"),
            }
            assert_eq!(
                boxed_fixture(|| views.lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: nested_key.clone(),
                    generation: plan.generation.clone(),
                    name: leaf.name.clone()
                }))
                .await
                .unwrap()
                .entry,
                Some(leaf)
            );
        }
        // File identity is checked inside the selected namespace, not globally.
        let foreign = if v == ids["v1"] {
            &ids["s3"]
        } else {
            &ids["s1"]
        };
        let first_leaf = page(&views, &plan, nested_key.clone(), String::new(), 1).await;
        let (_, path, edge) = name_occurrence_identity(&first_leaf.entries[0].name).unwrap();
        assert!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: nested_key,
                generation: plan.generation.clone(),
                name: stable_occurrence_name("leaf.jpg", foreign, &path, &edge).unwrap()
            }))
            .await
            .unwrap()
            .entry
            .is_none()
        );
    }
    let key = retained_directory.unwrap();
    let before = page(&views, &plan, key.clone(), String::new(), 128).await;
    let space = library.space();
    let input = owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_retain_current(&space, "source-tree-fixture")
                    .await
                    .map_err(|e| {
                        weft_core::ConnectError::failed_precondition("fixture retain")
                            .with_source(e)
                    })
            })
        })
        .await
        .unwrap();
    let saved = RetainedViewPlan::new(plan.clone(), input.clone()).unwrap();
    let retained = RetainedView::new(owner.clone(), saved.clone()).unwrap();
    library
        .apply(
            "source-moved".into(),
            None,
            ["s1", "s2", "s3"]
                .into_iter()
                .flat_map(|source| {
                    [
                        ItemMutation::SetProperty {
                            item: ItemRef::Id(ids[source].clone()),
                            key: SOURCE_REL_PATH.into(),
                            value: Some(serde_json::json!("elsewhere/new-name.jpg")),
                        },
                        ItemMutation::SetProperty {
                            item: ItemRef::Id(ids[source].clone()),
                            key: SOURCE_DIR_COMPONENTS.into(),
                            value: Some(serde_json::json!(["elsewhere"])),
                        },
                    ]
                })
                .collect(),
        )
        .await
        .unwrap();
    let reader = retained.views().unwrap();
    let mut parent = key.clone();
    let GroupValue::SourcePath { components, .. } = &mut parent.groups.last_mut().unwrap().value
    else {
        panic!("expected Source path key");
    };
    let component = components.pop().unwrap();
    let name = directory_component(&component).unwrap();
    let lookup = ViewLookupRequest {
        view: plan.definition.identity.clone(),
        directory: parent.clone(),
        generation: plan.generation.clone(),
        name,
    };
    assert_eq!(
        directory(
            boxed_fixture(|| reader.lookup(lookup.clone()))
                .await
                .unwrap()
                .entry
                .as_ref()
                .unwrap()
        ),
        key
    );
    let current = views.open(&plan.definition.identity).await.unwrap();
    assert!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            generation: current.generation,
            ..lookup.clone()
        }))
        .await
        .unwrap()
        .entry
        .is_none()
    );
    assert_eq!(
        boxed_fixture(|| reader.page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: key.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 128
        }))
        .await
        .unwrap(),
        before
    );
    for leaf in &before.entries {
        assert_eq!(
            boxed_fixture(|| reader.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: key.clone(),
                generation: plan.generation.clone(),
                name: leaf.name.clone()
            }))
            .await
            .unwrap()
            .entry,
            Some(leaf.clone())
        );
    }
    drop(reader);
    drop(retained);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open(&db).await.unwrap();
    let retained = RetainedView::new(reopened.clone(), saved).unwrap();
    let reader = retained.views().unwrap();
    // Reopening must not depend on a previously populated name cache.
    assert_eq!(
        directory(
            boxed_fixture(|| reader.lookup(lookup))
                .await
                .unwrap()
                .entry
                .as_ref()
                .unwrap()
        ),
        key
    );
    let mut root = parent.clone();
    let GroupValue::SourcePath { components, .. } = &mut root.groups.last_mut().unwrap().value
    else {
        panic!("expected Source namespace key");
    };
    components.clear();
    assert_eq!(
        directory(
            boxed_fixture(|| reader.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: root,
                generation: plan.generation.clone(),
                name: "original".into(),
            }))
            .await
            .unwrap()
            .entry
            .as_ref()
            .unwrap()
        ),
        parent
    );
    assert_eq!(
        boxed_fixture(|| reader.page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: key,
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 128,
        }))
        .await
        .unwrap(),
        before
    );
    drop(reader);
    drop(retained);
    reopened
        .storage_write(move |store| {
            Box::pin(async move {
                store.item_release_retained(&input).await.map_err(|e| {
                    weft_core::ConnectError::failed_precondition("fixture release").with_source(e)
                })
            })
        })
        .await
        .unwrap();
    reopened.close().await.unwrap();
}
