//! Exercise the product adapter at successive committed library heads.
use super::*;
use serde_json::json;
use std::collections::BTreeMap;
use trove_core::library::{catalog::WORK_TYPE, *};
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};
use weft_mount_catalog::DerivedRefresh;

fn item(name: &str, types: &[&str]) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        title: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|t| (*t).into()).collect(),
        properties: Default::default(),
        file: None,
    }
}
fn link(a: &str, b: &str, r: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: uuid::Uuid::now_v7().to_string(),
        parent: ItemRef::Temp(a.into()),
        child: ItemRef::Temp(b.into()),
        relation: r.into(),
        types: vec![],
        name: String::new(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    }
}
fn name(token: NameToken) -> NameTemplate {
    NameTemplate {
        tokens: vec![token],
        separator: " ".into(),
    }
}
async fn apply(lib: &Library, changes: Vec<ItemMutation>) -> BTreeMap<String, String> {
    lib.apply(uuid::Uuid::now_v7().to_string(), None, changes)
        .await
        .unwrap()
        .created_items
}
async fn input(lib: &Library) -> DerivedInputVersion {
    DerivedInputVersion {
        space: lib.space(),
        version: (&lib.state().await.unwrap()).into(),
    }
}
async fn bind(lib: &Library, ns: &Namespace, rated: bool) -> DerivedBinding {
    let label = if rated { "rated" } else { "source" };
    let query = QueryRef {
        id: label.into(),
        version: 1,
    };
    let predicate = ItemFilter {
        types: vec![WORK_TYPE.into()],
        properties: if rated {
            vec![ItemPropertyFilter {
                path: vec!["test:rating".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(4),
            }]
        } else {
            vec![]
        },
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(predicate).into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let op = if rated {
        Operation::Members {
            name: name(NameToken::Title),
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: "leaves".into(),
                    operation: Operation::ExpandWork {
                        policy: presets::representations(),
                        name: name(NameToken::OriginalName),
                    },
                }),
            },
        }
    } else {
        Operation::PreserveSourceTree {
            source: SourceTree {
                source: vec![presets::step(
                    "test:source",
                    ItemRelationDirection::Outgoing,
                    Default::default(),
                )],
                namespace_relation: "test:namespace".into(),
                path_relation: "test:path".into(),
                file_relation: "test:blob".into(),
                path: vec!["trove:source_rel_path".into()],
                component_path: vec!["trove:source_dir_components".into()],
                max_depth: 64,
            },
            name: name(NameToken::OriginalName),
        }
    };
    let def = ViewDefinition {
        identity: ViewRef {
            id: label.into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                trove_core::library::catalog::facts::TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Fixed { seconds: 0 },
        },
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: vec![],
        tree: Node {
            id: "root".into(),
            operation: op,
        },
    };
    let plan = Views::new(lib, registry, vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    let input = input(lib).await;
    let plan = ns
        .prepare(&saved_plan(&plan, &plan.root).unwrap(), &input)
        .await
        .unwrap();
    DerivedBinding {
        input,
        plan,
        generation_id: uuid::Uuid::now_v7().to_string(),
    }
}
async fn step(ns: &Namespace, lib: &Library, b: &mut DerivedBinding) -> DerivedRefresh {
    let target = input(lib).await;
    let result = ns.plan_refresh(b, &target).await.unwrap();
    b.plan = match &result {
        DerivedRefresh::Full(p)
        | DerivedRefresh::Unchanged(p)
        | DerivedRefresh::Partial { plan: p, .. } => p.clone(),
    };
    b.input = target;
    result
}

#[tokio::test]
async fn rated_and_source_selectors_check_namespace_titles_removal_file_facts_and_schema() {
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", dir.path().join("views.db").display()))
        .await
        .unwrap();
    let lib = Library::local(owner.clone(), "refresh");
    lib.catalog().initialize().await.unwrap();
    let ns = Namespace::new(owner.clone());
    let mut set = SchemaSet::new("test:refresh");
    set.property(
        "test:rating",
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    let schema = apply(&lib, set.mutations().unwrap())
        .await
        .into_values()
        .next()
        .unwrap();
    let file = ItemFile {
        hash: "12".repeat(32),
        size: 37,
        media_type: "application/octet-stream".into(),
    };
    let ids = apply(
        &lib,
        vec![
            item("work", &[WORK_TYPE]),
            item("source", &[]),
            item("ns", &[]),
            item("path", &[]),
            ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "file".into(),
                properties: Default::default(),
                file: Some(file.clone()),
            },
            ItemMutation::SetProperty {
                item: ItemRef::Temp("work".into()),
                key: "test:rating".into(),
                value: Some(json!(5)),
            },
            link("work", "source", "test:source"),
            link("source", "ns", "test:namespace"),
            link("source", "path", "test:path"),
            link("path", "file", "test:blob"),
        ],
    )
    .await;
    let mut rated = bind(&lib, &ns, true).await;
    let mut source = bind(&lib, &ns, false).await;
    apply(
        &lib,
        vec![item("scratch", &[]), item("note", &["notes:memo"])],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Unchanged(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(ids["ns"].clone()),
            title: "renamed namespace".into(),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetProperty {
            item: ItemRef::Id(ids["work"].clone()),
            key: "test:rating".into(),
            value: None,
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Partial { .. }
    ));
    assert!(
        ns.page(&rated, &rated.plan.root, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Unchanged(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetFile {
            item: ItemRef::Id(ids["file"].clone()),
            file: ItemFile {
                hash: "34".repeat(32),
                size: 55,
                ..file
            },
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Unchanged(_)
    ));
    assert!(matches!(
        step(&ns, &lib, &mut source).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(schema.clone()),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    assert!(matches!(
        ns.page(&rated, &rated.plan.root, "", 128).await,
        Err(CatalogError::Item(ItemError::PropertyNotIndexed { .. }))
    ));
    apply(
        &lib,
        vec![ItemMutation::Restore {
            item: ItemRef::Id(schema),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    assert!(
        ns.page(&rated, &rated.plan.root, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    // This artifact is a child of a Work. Its own UUID cannot name the Work's
    // member directory, even if title is a dependency of the mounted plan.
    let artifact = apply(&lib, vec![item("artifact", &[])]).await["artifact"].clone();
    apply(
        &lib,
        vec![ItemMutation::Link {
            temp_id: "representation".into(),
            parent: ItemRef::Id(ids["work"].clone()),
            child: ItemRef::Id(artifact.clone()),
            relation: presets::ARTIFACT_RELATION.into(),
            types: vec![],
            name: String::new(),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(artifact),
            title: "new artifact title".into(),
        }],
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    apply(
        &lib,
        (0..257).map(|i| item(&format!("note-{i}"), &[])).collect(),
    )
    .await;
    assert!(matches!(
        step(&ns, &lib, &mut rated).await,
        DerivedRefresh::Full(_)
    ));
    drop(lib);
    drop(ns);
    owner.close().await.unwrap();
}
