use super::*;
use std::collections::BTreeMap;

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
            provider: Some("cloud".into()),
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
    for key in ["s1", "s2", "s3", "s4"] {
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
    for (s, v) in [("s1", "v1"), ("s2", "v1"), ("s3", "v2"), ("s4", "v1")] {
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
    let edges = library
        .apply("links".into(), None, links)
        .await
        .unwrap()
        .created_edges;
    let views = library.views_with_providers(&test_providers()).unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let providers = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let cloud = directory(
        providers
            .entries
            .iter()
            .find(|row| row.name == "cloud")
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
                directory: cloud.clone(),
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
    let first = page(&views, &plan, cloud.clone(), String::new(), 1).await;
    assert!(first.has_more);
    let second = page(&views, &plan, cloud.clone(), first.through, 1).await;
    assert!(!second.has_more);
    let namespaces = [first.entries[0].clone(), second.entries[0].clone()];
    let complete_namespaces = page(&views, &plan, cloud.clone(), String::new(), 2).await;
    assert!(!complete_namespaces.has_more);
    assert_eq!(complete_namespaces.entries.as_slice(), &namespaces);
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
                directory: cloud.clone(),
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
        let mut sources = if v == ids["v1"] {
            retained_directory = Some(nested_key.clone());
            vec![ids["s1"].clone(), ids["s2"].clone(), ids["s4"].clone()]
        } else {
            assert_eq!(v, ids["v2"]);
            vec![ids["s3"].clone()]
        };
        sources.sort();
        let mut cold = BTreeMap::new();
        // Resolve file names before listing this directory, including the last
        // duplicate whose candidate lies beyond either one- or two-row pages.
        for (index, source) in sources.into_iter().enumerate() {
            let name = if index == 0 {
                "leaf.jpg".to_owned()
            } else {
                format!("leaf ({}).jpg", index + 1)
            };
            let leaf = readable::lookup(&views, &plan, nested_key.clone(), &name).await;
            assert_eq!(leaf.name, name);
            assert_eq!(
                leaf.identity,
                EntryIdentity::SourceOccurrence {
                    namespace: v.clone(),
                    source,
                    path: ids["path"].clone(),
                    binding: edges["file"].clone(),
                    file: ids["file"].clone(),
                    components: raw.split('/').map(str::to_owned).collect(),
                }
            );
            assert!(matches!(leaf.target, ViewTarget::File { .. }));
            cold.insert(name, leaf);
        }
        for limit in [1, 2] {
            assert_eq!(
                readable::entries(&views, &plan, nested_key.clone(), limit).await,
                cold
            );
        }
        // Other namespaces cannot contribute candidates to this file bucket.
        if v == ids["v2"] {
            assert!(
                boxed_fixture(|| views.lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: nested_key,
                    generation: plan.generation.clone(),
                    name: "leaf (2).jpg".into(),
                }))
                .await
                .unwrap()
                .entry
                .is_none()
            );
        }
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
    let retained_first = {
        let reader = retained.views().unwrap();
        boxed_fixture(|| {
            reader.page(ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: key.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 1,
            })
        })
        .await
        .unwrap()
    };
    assert_eq!(retained_first.entries.len(), 1);
    assert!(retained_first.has_more);
    library
        .apply(
            "source-moved".into(),
            None,
            ["s1", "s2", "s3", "s4"]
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
    for leaf in &before.entries {
        assert_eq!(
            boxed_fixture(|| reader.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: key.clone(),
                generation: plan.generation.clone(),
                name: leaf.name.clone(),
            }))
            .await
            .unwrap()
            .entry,
            Some(leaf.clone())
        );
    }
    let continuation = ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory: key.clone(),
        generation: Some(plan.generation.clone()),
        after: retained_first.through.clone(),
        limit: 2,
    };
    let retained_rest = boxed_fixture(|| reader.page(continuation.clone()))
        .await
        .unwrap();
    assert_eq!(retained_rest.entries.len(), 2);
    assert!(!retained_rest.has_more);
    assert_eq!(
        [
            retained_first.entries.clone(),
            retained_rest.entries.clone()
        ]
        .concat(),
        before.entries
    );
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
    // Two namespaces are visible, but their indexed *global* title bucket
    // can still exceed 128 due to unrelated Items. The page must fail exactly
    // like cold lookup; the retained generation still has only two candidates.
    library
        .apply(
            "unrelated-namespace-titles".into(),
            None,
            (0..127)
                .map(|n| {
                    item(
                        "imported-files",
                        ItemProperties::new(),
                        Vec::new(),
                        &format!("alias-{n}"),
                    )
                })
                .collect(),
        )
        .await
        .unwrap();
    let current = views.open(&plan.definition.identity).await.unwrap();
    let request = ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory: cloud.clone(),
        generation: Some(current.generation.clone()),
        after: String::new(),
        limit: 128,
    };
    assert_eq!(
        boxed_fixture(|| views.page(request.clone()))
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::ResourceExhausted
    );
    assert_eq!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: cloud,
            generation: current.generation,
            name: "imported-files".into(),
        }))
        .await
        .unwrap_err()
        .code,
        weft_core::ErrorCode::ResourceExhausted
    );
    assert_eq!(
        boxed_fixture(|| reader.page(ViewPageRequest {
            generation: Some(plan.generation.clone()),
            ..request
        }))
        .await
        .unwrap(),
        complete_namespaces
    );
    drop(reader);
    drop(retained);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open(&db).await.unwrap();
    let retained = RetainedView::new(reopened.clone(), saved).unwrap();
    let reader = retained.views().unwrap();
    for leaf in &before.entries {
        assert_eq!(
            boxed_fixture(|| reader.lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: key.clone(),
                generation: plan.generation.clone(),
                name: leaf.name.clone(),
            }))
            .await
            .unwrap()
            .entry,
            Some(leaf.clone())
        );
    }
    assert_eq!(
        boxed_fixture(|| reader.page(continuation)).await.unwrap(),
        retained_rest
    );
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
