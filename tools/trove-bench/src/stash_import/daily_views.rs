//! Daily entry points backed by the current imported Library, not retired runtime state.
use super::*;

#[derive(Debug, Serialize)]
pub struct Selection {
    pub item_id: String,
    pub name: String,
    pub path: Vec<String>,
}

async fn save_program(
    library: &Library,
    key: &str,
    definition: ViewDefinition,
    matching: CompiledQuery,
) -> Result<String> {
    let saved = library.saved_views();
    let receipt = saved
        .create(
            format!("stash:daily-view:v2:{key}"),
            None,
            definition.clone(),
            matching.clone(),
            true,
        )
        .await
        .map_err(|_| Failure("daily_view_create"))?;
    metadata::check_receipt(&receipt)?;
    let id = receipt
        .created_items
        .get(CREATED_VIEW)
        .cloned()
        .ok_or(Failure("daily_view_receipt"))?;
    let actual = saved
        .get(id.clone())
        .await
        .map_err(|_| Failure("daily_view_read"))?;
    if actual.definition != definition || actual.matching != matching || !actual.enabled {
        return Err(Failure("daily_view_changed"));
    }
    Ok(id)
}

fn file_store_matching(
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
    let native = presets::native();
    let date = presets::date_type_with_providers(providers);
    let date_key = digest(&(key, providers))?;
    for (name, mut definition) in [("date-type", date), ("native", native)] {
        let date_type = name == "date-type";
        let key = if date_type { date_key.as_str() } else { key };
        let version = if date_type { 8 } else { 2 };
        // The date preset identity routes mounted leaves to their member
        // file numbers and the corresponding removal authority.
        if !date_type {
            definition.identity = ViewRef {
                id: format!("stash:daily:{name}:{key}"),
                version,
            };
        }
        definition.query = QueryRef {
            id: if date_type {
                "stash:daily-query:date-type".into()
            } else {
                format!("stash:daily-query:{name}:{key}")
            },
            version,
        };
        let matching = file_store_matching(&definition, snapshot, date_type)?;
        let key = if date_type {
            format!("{name}:v{version}:{key}")
        } else {
            format!("{name}:{key}")
        };
        let item_id = save_program(library, &key, definition, matching).await?;
        selections.push(Selection {
            item_id,
            name: name.into(),
            path: vec![],
        });
    }
    let (definition, matching) = source_tree::file_store_program(&format!("fs:{key}"), snapshot)?;
    let item_id = save_program(library, &format!("source:{key}"), definition, matching).await?;
    selections.push(Selection {
        item_id,
        name: "imported-file".into(),
        path: vec!["imported-files".into()],
    });

    let query = QueryRef {
        id: format!("stash:daily-objects-query:{key}"),
        version: 2,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec!["file-store:blob".into()],
            properties: Vec::new(),
        })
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
            version: 2,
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
    let item_id = save_program(library, &format!("objects:{key}"), definition, matching).await?;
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
        path: vec!["Stash %2F".into(), "data".into()],
    });
    Ok(selections)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn daily_date_selection_keeps_the_managed_preset_identity() {
        let temp = tempfile::tempdir().unwrap();
        let database = format!("sqlite:{}", temp.path().join("library.sqlite").display());
        let owner = weft_core::service::Owner::open(&database).await.unwrap();
        let library = Library::local(owner.clone(), "fixture");
        library.catalog().initialize().await.unwrap();
        library.saved_views().initialize().await.unwrap();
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
                    "date_fold_historical_video": i == 6,
                    "date_source_label": if i < 9 {
                        serde_json::json!({"separator":".","max_chars":18})
                    } else {
                        serde_json::Value::Null
                    },
                }))
                .unwrap()
            })
            .collect();
        let snapshot = "a".repeat(64);
        let daily = save(&library, &providers, &snapshot, &snapshot, "rated", "stash")
            .await
            .unwrap();
        let date = daily.iter().find(|view| view.name == "date-type").unwrap();
        assert!(date.path.is_empty());
        let plan = library
            .saved_views()
            .open(date.item_id.clone())
            .await
            .unwrap();
        assert_eq!(plan.definition.identity, presets::date_type().identity);
        assert_eq!(plan.root.view, presets::DATE_TYPE_VIEW);
        owner.close().await.unwrap();
    }
}
