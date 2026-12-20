//! Daily entry points backed by the current imported Library, not retired runtime state.
use super::*;
use trove_core::library::catalog::{ARTIFACT_FILE_RELATION, FILE_TYPE};

#[derive(Debug, Serialize)]
pub struct Selection {
    pub item_id: String,
    pub name: String,
    pub path: Vec<String>,
}

async fn save_program(
    library: &Library,
    name: &str,
    key: &str,
    definition: ViewDefinition,
    matching: CompiledQuery,
) -> Result<String> {
    let views = library.view_store();
    let spec = ViewSpec::for_mount(name, definition.clone(), matching.clone(), Vec::new(), true);
    let receipt = views
        .create(format!("stash:daily-view:v3:{key}"), None, spec, true)
        .await
        .map_err(|_| Failure("daily_view_create"))?;
    metadata::check_receipt(&receipt)?;
    let id = receipt
        .created_items
        .get(CREATED_VIEW)
        .cloned()
        .ok_or(Failure("daily_view_receipt"))?;
    let actual = views
        .get(id.clone())
        .await
        .map_err(|_| Failure("daily_view_read"))?;
    let Some(actual_mount) = actual.spec.mount.as_ref() else {
        return Err(Failure("daily_view_changed"));
    };
    if actual_mount.definition != definition
        || actual_mount.matching != matching
        || !actual_mount.publish
        || !actual.enabled
    {
        return Err(Failure("daily_view_changed"));
    }
    Ok(id)
}

fn catalog_matching(
    definition: &ViewDefinition,
    snapshot: &str,
    date_type: bool,
) -> Result<CompiledQuery> {
    let exclude = ItemPredicate::Not {
        predicate: Box::new(metadata::snapshot_predicate(snapshot)),
    };
    let spec = if date_type {
        presets::date_type_query(definition.query.clone(), exclude)
            .map_err(|_| Failure("daily_view_query"))?
    } else {
        QuerySpec {
            identity: definition.query.clone(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec![WORK_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    exclude,
                ],
            }
            .into(),
            result_unit: ResultUnit::Work,
        }
    };
    let registry = QueryRegistry::new(vec![spec]).map_err(|_| Failure("daily_view_query"))?;
    registry
        .compile(&definition.query)
        .map_err(|_| Failure("daily_view_query"))
}

pub(super) async fn save(
    library: &Library,
    providers: &[ProviderViewSpec],
    snapshot: &str,
    key: &str,
    rated: &str,
    stash: &str,
) -> Result<Vec<Selection>> {
    let mut selections = Vec::new();
    let native = presets::native_with_providers(providers);
    let date = presets::date_type_with_providers(providers);
    let provider_key = digest(&(key, providers))?;
    for (name, definition) in [("date-type", date), ("native", native)] {
        let date_type = name == "date-type";
        let version = definition.identity.version;
        let matching = catalog_matching(&definition, snapshot, date_type)?;
        let command_key = format!("{name}:v{version}:{provider_key}");
        let item_id = save_program(library, name, &command_key, definition, matching).await?;
        selections.push(Selection {
            item_id,
            name: name.into(),
            path: vec![],
        });
    }
    let (definition, matching) = source_tree::location_program(&format!("loc:{key}"), snapshot)?;
    let item_id = save_program(
        library,
        "imported-file",
        &format!("location:{key}"),
        definition,
        matching,
    )
    .await?;
    selections.push(Selection {
        item_id,
        name: "imported-file".into(),
        path: vec![],
    });

    let query = QueryRef {
        id: format!("stash:daily-objects-query:{key}"),
        version: 3,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Or {
            predicates: vec![
                ItemFilter {
                    types: vec![FILE_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                ItemPredicate::Exists {
                    relation: ARTIFACT_FILE_RELATION.into(),
                    direction: ItemRelationDirection::Incoming,
                    edge_predicate: ItemEdgePredicate::default(),
                    target_predicate: Box::new(ItemPredicate::default()),
                },
            ],
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .map_err(|_| Failure("daily_view_query"))?;
    let matching = registry
        .compile(&query)
        .map_err(|_| Failure("daily_view_query"))?;
    let definition = ViewDefinition {
        identity: ViewRef {
            id: format!("stash:daily-objects:{key}"),
            version: 3,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: Vec::new(),
        providers: Vec::new(),
        tree: Node {
            id: "daily:objects".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::FileHash],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    };
    let item_id = save_program(
        library,
        "_objects",
        &format!("objects:{key}"),
        definition,
        matching,
    )
    .await?;
    selections.push(Selection {
        item_id,
        name: "_objects".into(),
        path: vec![],
    });
    selections.push(Selection {
        item_id: rated.into(),
        name: "rated".into(),
        path: vec![],
    });
    selections.push(Selection {
        item_id: stash.into(),
        name: "stash".into(),
        path: vec!["Stash".into(), "data".into()],
    });
    Ok(selections)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{Fixture, close_source, imported};
    use trove_core::library::catalog::projection::{PublicationMetadata, PublishedFile};

    #[tokio::test]
    async fn daily_date_selection_keeps_the_managed_preset_identity() {
        let providers: Vec<ProviderViewSpec> = (0..14)
            .map(|i| {
                serde_json::from_value(serde_json::json!({
                    "id": format!("fixture-{i:02}"),
                    "label": format!("Fixture Provider {i:02}"),
                    "short_code": format!("ft{i:02}"),
                    "creator_role": if i < 6 { Some("uploader") } else { None },
                    "layout": "creator_works",
                    "group_as_work_in_date_type": i < 5,
                    "date_keep_videos_flat": i == 4,
                    "date_creator_split_at": (i == 3).then_some(500),
                    "date_source_label": if i < 9 {
                        serde_json::json!({"separator":".","max_chars":18})
                    } else {
                        serde_json::Value::Null
                    },
                }))
                .unwrap()
            })
            .collect();

        let fixture = Fixture::new(2).await;
        let manifest = std::env::var_os("TROVE_TEST_DATE_PROVIDERS").map_or_else(
            || {
                let manifest = fixture.directory.path().join("date-providers.json");
                std::fs::write(&manifest, serde_json::to_vec(&providers).unwrap()).unwrap();
                manifest
            },
            PathBuf::from,
        );
        let source = fixture.source().await;
        let (host, library) = imported(&fixture, &source).await;
        let report = Box::pin(super::super::run(
            &source,
            &host,
            &library,
            &Options {
                date_providers: Some(manifest),
            },
        ))
        .await
        .unwrap();
        drop(library);
        host.close().await.unwrap();

        let (reopened, marker) = metadata::open_target(&fixture.root, &source, false)
            .await
            .unwrap();
        let library = Library::local(reopened.files().owner(), marker.workspace);
        let (file_id, file_hash) =
            publish_sample(&library, &reopened, fixture.directory.path()).await;
        assert_eq!(
            report
                .daily_views
                .iter()
                .map(|selection| selection.name.as_str())
                .collect::<Vec<_>>(),
            [
                "date-type",
                "native",
                "imported-file",
                "_objects",
                "rated",
                "stash"
            ]
        );
        let views = library.view_store();
        for selection in report.daily_views {
            let plan = views.open_mount(selection.item_id.clone()).await.unwrap();
            match selection.name.as_str() {
                "date-type" => {
                    assert!(selection.path.is_empty());
                    assert_eq!(plan.definition.providers.len(), 14);
                    assert_eq!(plan.definition.identity, presets::date_type().identity);
                    assert_eq!(plan.root.view, presets::DATE_TYPE_VIEW);
                    assert_eq!(plan.matching.result_unit, ResultUnit::Artifact);
                    assert!(plan.has_partitioned_import_days(&plan.root));
                    let lookup = |directory, name: &str| {
                        views.lookup_mount(
                            selection.item_id.clone(),
                            ViewLookupRequest {
                                view: plan.definition.identity.clone(),
                                directory,
                                generation: plan.generation.clone(),
                                name: name.into(),
                            },
                        )
                    };
                    let mut directory = plan.root.clone();
                    for name in ["2026-12-03"] {
                        let entry = lookup(directory, name).await.unwrap().entry.unwrap();
                        let ViewTarget::Directory { key } = entry.target else {
                            panic!("expected a directory");
                        };
                        directory = key;
                    }
                    let entry = lookup(directory, "fixture-live. sample.mp4")
                        .await
                        .unwrap()
                        .entry
                        .unwrap();
                    assert!(
                        matches!(entry.target, ViewTarget::File { item } if item.id == file_id)
                    );
                }
                "native" => {
                    assert!(selection.path.is_empty());
                    assert_eq!(plan.definition.providers.len(), 14);
                    assert_eq!(plan.definition.identity, presets::native().identity);
                    assert_eq!(plan.root.view, presets::NATIVE_VIEW);
                    assert!(plan.has_partitioned_native(&plan.root));
                }
                "imported-file" => {
                    assert!(selection.path.is_empty());
                    assert!(matches!(
                        plan.definition.tree.operation,
                        Operation::LocationTree { .. }
                    ));
                }
                "_objects" => {
                    assert!(selection.path.is_empty());
                    let entry = views
                        .lookup_mount(
                            selection.item_id.clone(),
                            ViewLookupRequest {
                                view: plan.definition.identity.clone(),
                                directory: plan.root.clone(),
                                generation: plan.generation.clone(),
                                name: file_hash.clone(),
                            },
                        )
                        .await
                        .unwrap()
                        .entry
                        .unwrap();
                    assert!(
                        matches!(entry.target, ViewTarget::File { item } if item.id == file_id)
                    );
                }
                "stash" => {
                    assert_eq!(selection.path, ["Stash", "data"]);
                    let works = library
                        .query(
                            ItemQuery {
                                scope: ItemQueryScope::All,
                                predicate: ItemFilter {
                                    types: vec![WORK_TYPE.into()],
                                    properties: vec![ItemPropertyFilter {
                                        path: vec![metadata::SNAPSHOT.into()],
                                        operator: ItemPropertyOperator::Eq,
                                        value: ItemScalar::String(source.snapshot().to_owned()),
                                    }],
                                }
                                .into(),
                                order: Vec::new(),
                            },
                            String::new(),
                            1,
                        )
                        .await
                        .unwrap();
                    let work_id = works.entries[0].item.id.clone();
                    source_tree::record_file(
                        &library,
                        source.snapshot(),
                        &work_id,
                        1,
                        "/data/sample.mp4",
                        &file_id,
                    )
                    .await
                    .unwrap();
                    let plan = views.open_mount(selection.item_id.clone()).await.unwrap();
                    let mut directory = plan.root.clone();
                    for component in &selection.path {
                        let entry = views
                            .lookup_mount(
                                selection.item_id.clone(),
                                ViewLookupRequest {
                                    view: plan.definition.identity.clone(),
                                    directory,
                                    generation: plan.generation.clone(),
                                    name: component.clone(),
                                },
                            )
                            .await
                            .unwrap()
                            .entry
                            .unwrap_or_else(|| {
                                panic!("expected stash path component {component:?} to resolve")
                            });
                        let ViewTarget::Directory { key } = entry.target else {
                            panic!("expected {component:?} to be a directory");
                        };
                        directory = key;
                    }
                    let leaf = views
                        .lookup_mount(
                            selection.item_id.clone(),
                            ViewLookupRequest {
                                view: plan.definition.identity.clone(),
                                directory,
                                generation: plan.generation.clone(),
                                name: "sample.mp4".into(),
                            },
                        )
                        .await
                        .unwrap()
                        .entry
                        .expect("expected sample.mp4 inside Stash/data");
                    assert!(matches!(leaf.target, ViewTarget::File { item } if item.id == file_id));
                }
                _ => {}
            }
        }
        drop(library);
        reopened.close().await.unwrap();
        close_source(source).await;
    }

    async fn publish_sample(
        library: &Library,
        host: &TroveHost,
        directory: &std::path::Path,
    ) -> (String, String) {
        let input = directory.join("sample.mp4");
        std::fs::write(&input, b"daily view publication fixture").unwrap();
        let manifest = host
            .files()
            .owner()
            .files()
            .unwrap()
            .import_file(input)
            .await
            .unwrap();
        let file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "video/mp4".into(),
        };
        let command = library
            .apply(
                "daily-sample".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "sample.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap();
        let item_id = &command.created_items["file"];
        let external_id = |value| serde_json::json!({"namespace": "fixture-live", "value": value});
        let public = serde_json::json!({
            "author": {"external_id": external_id("author"), "title": "sample author"},
            "work": {"external_id": external_id("work"), "title": "sample"},
            "media": {"external_id": external_id("sample"), "name": "sample.mp4", "kind": "video"}
        });
        let public = PublicationMetadata::parse(&serde_json::to_vec(&public).unwrap()).unwrap();
        library
            .catalog()
            .project_metadata(
                "fixture-live",
                PublishedFile {
                    item_id,
                    file: Some(&file),
                    first_published_at_ms: Some(1_796_227_260_000),
                    ..Default::default()
                },
                &public,
            )
            .await
            .unwrap();
        (item_id.clone(), manifest.hash)
    }
}
