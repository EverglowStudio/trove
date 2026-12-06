//! Daily SavedView creation and in-place replacement from bundle provider specs.
use super::bundle::BoxError;
use serde::Serialize;
use std::collections::BTreeMap;
use trove_core::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator,
    ItemQueryOrder, ItemQueryScope, ItemRelationDirection, ItemScalar, ItemSortDirection, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, FILE_TYPE, WORK_TYPE,
        facts::{RATING100, TimeField},
    },
    views::{
        CompiledQuery, DatePolicy, DateSourceReduce, DateSourceSelector, DateTimeZone,
        DateUnitSelector, MemberOpen, Node, Operation, ProviderViewSpec, QueryRef, QueryRegistry,
        QuerySpec, ResultUnit, ViewDefinition, ViewRef,
        names::{NameTemplate, NameToken},
        presets,
        saved::{CREATED_VIEW, SavedView},
    },
};

pub const IMPORTED_FILE_VIEW_ID: &str = "trove:imported_file";
pub const OBJECTS_VIEW_ID: &str = "trove:objects";
pub const RATED_VIEW_ID: &str = "trove:rated";
pub const RECENTLY_DELETED_VIEW_ID: &str = "trove:recently_deleted";

#[derive(Clone, Debug, Serialize)]
pub struct SavedDailyView {
    pub name: String,
    pub view_id: String,
    pub kind: &'static str,
    pub item_id: Option<String>,
    pub action: &'static str,
}

fn compile_single(spec: QuerySpec) -> Result<CompiledQuery, BoxError> {
    let query = spec.identity.clone();
    let registry = QueryRegistry::new(vec![spec])?;
    Ok(registry.compile(&query)?)
}

pub fn date_type_program(
    providers: &[ProviderViewSpec],
) -> Result<(ViewDefinition, CompiledQuery), BoxError> {
    let definition = presets::date_type_with_providers(providers);
    let spec = presets::date_type_query(definition.query.clone(), ItemPredicate::default())?;
    let matching = compile_single(spec)?;
    Ok((definition, matching))
}

pub fn native_program(
    providers: &[ProviderViewSpec],
) -> Result<(ViewDefinition, CompiledQuery), BoxError> {
    let definition = presets::native_with_providers(providers);
    let registry = presets::registry()?;
    let matching = registry.compile(&definition.query)?;
    Ok((definition, matching))
}

pub fn imported_file_program() -> Result<(ViewDefinition, CompiledQuery), BoxError> {
    let query = QueryRef {
        id: "trove:imported_file:works".into(),
        version: 1,
    };
    let matching = compile_single(QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit: ResultUnit::Work,
    })?;
    let definition = ViewDefinition {
        identity: ViewRef {
            id: IMPORTED_FILE_VIEW_ID.into(),
            version: 1,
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
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "imported-file:locations".into(),
            operation: Operation::LocationTree {
                tree: presets::location_tree_spec(),
                name: NameTemplate {
                    tokens: vec![NameToken::OriginalName],
                    separator: " ".into(),
                },
            },
        },
    };
    Ok((definition, matching))
}

pub fn objects_program() -> Result<(ViewDefinition, CompiledQuery), BoxError> {
    let query = QueryRef {
        id: "trove:objects:files".into(),
        version: 1,
    };
    let matching = compile_single(QuerySpec {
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
    })?;
    let definition = ViewDefinition {
        identity: ViewRef {
            id: OBJECTS_VIEW_ID.into(),
            version: 1,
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
            id: "objects:files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::FileHash],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    };
    Ok((definition, matching))
}

pub fn rated_program() -> Result<(ViewDefinition, CompiledQuery), BoxError> {
    let query = QueryRef {
        id: "trove:rated:works".into(),
        version: 1,
    };
    let matching = compile_single(QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: vec![ItemPropertyFilter {
                path: vec![RATING100.into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(0),
            }],
        })
        .into(),
        result_unit: ResultUnit::Work,
    })?;
    let definition = ViewDefinition {
        identity: ViewRef {
            id: RATED_VIEW_ID.into(),
            version: 1,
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
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "rated:files".into(),
            operation: Operation::ExpandWork {
                policy: presets::primary_representations(),
                name: NameTemplate {
                    tokens: vec![NameToken::WorkFileLeaf],
                    separator: " ".into(),
                },
            },
        },
    };
    Ok((definition, matching))
}

async fn list_all_saved(library: &Library) -> Result<BTreeMap<String, SavedView>, BoxError> {
    let saved = library.saved_views();
    let mut existing = BTreeMap::new();
    let mut after = String::new();
    loop {
        let page = saved.list(after.clone(), 128).await?;
        for view in page.entries {
            existing
                .entry(view.definition.identity.id.clone())
                .or_insert(view);
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    Ok(existing)
}

pub async fn save_daily_views(
    library: &Library,
    providers: &[ProviderViewSpec],
) -> Result<Vec<SavedDailyView>, BoxError> {
    let saved = library.saved_views();
    saved.initialize().await?;
    let existing = list_all_saved(library).await?;

    let programs = [
        ("date-type", date_type_program(providers)?),
        ("native", native_program(providers)?),
        ("imported-file", imported_file_program()?),
        ("_objects", objects_program()?),
        ("rated", rated_program()?),
    ];

    let mut out = Vec::with_capacity(6);
    for (name, (definition, matching)) in programs {
        let view_id = definition.identity.id.clone();
        let payload_hash = blake3::hash(&serde_json::to_vec(&(&definition, &matching))?)
            .to_hex()
            .to_string();
        if let Some(current) = existing.get(&view_id) {
            if current.definition == definition && current.matching == matching && current.enabled {
                out.push(SavedDailyView {
                    name: name.into(),
                    view_id,
                    kind: "saved_view",
                    item_id: Some(current.item_id.clone()),
                    action: "unchanged",
                });
                continue;
            }
            let cmd = format!("native-import:view-replace:{view_id}:{payload_hash}");
            saved
                .replace(
                    cmd,
                    None,
                    SavedView {
                        item_id: current.item_id.clone(),
                        definition,
                        matching,
                        enabled: true,
                    },
                )
                .await?;
            out.push(SavedDailyView {
                name: name.into(),
                view_id,
                kind: "saved_view",
                item_id: Some(current.item_id.clone()),
                action: "replaced",
            });
        } else {
            let cmd = format!("native-import:view-create:{view_id}:{payload_hash}");
            let receipt = saved.create(cmd, None, definition, matching, true).await?;
            let item_id = receipt
                .created_items
                .get(CREATED_VIEW)
                .cloned()
                .ok_or_else(|| format!("missing created view item id for {view_id}"))?;
            out.push(SavedDailyView {
                name: name.into(),
                view_id,
                kind: "saved_view",
                item_id: Some(item_id),
                action: "created",
            });
        }
    }

    // `recently-deleted` is managed by trove-host as a private mount boundary rather than
    // a `trove:saved_view` item, so record it explicitly as host-managed.
    out.push(SavedDailyView {
        name: "recently-deleted".into(),
        view_id: RECENTLY_DELETED_VIEW_ID.into(),
        kind: "host_managed",
        item_id: None,
        action: "host_managed",
    });

    Ok(out)
}
