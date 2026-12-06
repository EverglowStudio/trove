//! Exact Stash source coordinates expressed as ordinary Items and Edges.
use super::{Failure, Result, digest, metadata};
use serde_json::json;
use trove_core::library::{
    catalog::{
        WORK_TYPE,
        facts::{SOURCE_DIR_COMPONENTS, SOURCE_KEY, SOURCE_PROVIDER, SOURCE_REL_PATH, TimeField},
        normalize::source_directory_components,
    },
    views::{names::*, presets, *},
    *,
};
use weft_core::items::{
    ItemRelationDefinition, ItemSchemaCardinality, MAX_ITEM_PROPERTIES_BYTES, MAX_ITEM_TITLE_BYTES,
    RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
};

const WORK_SOURCE: &str = "stash:work_source";
const SOURCE_VIEW: &str = "stash:source_view";
const SOURCE_PATH: &str = "stash:source_path";
const PATH_FILE: &str = "stash:path_file";

fn coordinate(declared: &str) -> Result<(&str, &str)> {
    // SourceTree accepts relative coordinates. The explicit namespace carries
    // the root, so absolute and relative declarations cannot collapse together.
    let (root, relative) = match declared.strip_prefix('/') {
        Some(relative) => ("/", relative),
        None => ("relative", declared),
    };
    let components = relative.split('/').map(str::to_owned).collect::<Vec<_>>();
    validate_components(&components, 256).map_err(|_| Failure("source_tree_path"))?;
    if components
        .last()
        .is_none_or(|leaf| leaf.len() > MAX_ITEM_TITLE_BYTES)
    {
        return Err(Failure("source_tree_path"));
    }
    Ok((root, relative))
}

fn item(temp: &str, title: &str, properties: ItemProperties) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types: Vec::new(),
        title: title.into(),
        properties,
        file: None,
    }
}

fn link(temp: &str, parent: ItemRef, child: ItemRef, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent,
        child,
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        order: ItemOrderTarget::End,
        properties: ItemProperties::new(),
    }
}

pub(super) async fn initialize(library: &Library) -> Result<()> {
    let mutations = [WORK_SOURCE, SOURCE_VIEW, SOURCE_PATH, PATH_FILE]
        .into_iter()
        .map(|relation| {
            Ok(ItemMutation::Create {
                temp_id: relation.into(),
                kind: ItemContentKind::Metadata,
                types: vec![RELATION_SCHEMA_TYPE.into()],
                title: relation.into(),
                properties: [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemRelationDefinition {
                        name: relation.into(),
                        source_types: if relation == WORK_SOURCE {
                            vec![WORK_TYPE.into()]
                        } else {
                            Vec::new()
                        },
                        target_types: Vec::new(),
                        cardinality: ItemSchemaCardinality::Many,
                    })
                    .map_err(|_| Failure("source_tree_schema"))?,
                )]
                .into(),
                file: None,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    metadata::check_receipt(
        &library
            .apply("stash:source-tree-schema:v1".into(), None, mutations)
            .await
            .map_err(|_| Failure("source_tree_schema"))?,
    )
}

/// Record a proven imported File at its Stash-declared coordinate, never its
/// backup path. ZIP members retain the `.zip` component as an ordinary directory;
/// callers do not record the containing Gallery ZIP as a file leaf.
///
/// A source is identified by snapshot, Stash file ID and complete declaration.
/// Its File binding is part of the stable command payload, so changing that
/// binding is rejected rather than guessed from a basename or silently replaced.
pub(super) async fn record_file(
    library: &Library,
    snapshot: &str,
    work_id: &str,
    source_file_id: i64,
    declared_path: &str,
    file_id: &str,
) -> Result<()> {
    if snapshot.is_empty()
        || snapshot.len() > 1024
        || snapshot.contains('\0')
        || source_file_id <= 0
    {
        return Err(Failure("source_tree_identity"));
    }
    for id in [work_id, file_id] {
        if !uuid::Uuid::parse_str(id).is_ok_and(|value| value.to_string() == id) {
            return Err(Failure("source_tree_identity"));
        }
    }
    let (root, relative) = coordinate(declared_path)?;
    let source_identity = serde_json::to_string(&(source_file_id, declared_path))
        .map_err(|_| Failure("source_tree_identity"))?;
    let properties: ItemProperties = [
        (metadata::SNAPSHOT.into(), json!(snapshot)),
        (SOURCE_PROVIDER.into(), json!("stash")),
        (SOURCE_KEY.into(), json!(source_identity)),
        (SOURCE_REL_PATH.into(), json!(relative)),
        (
            SOURCE_DIR_COMPONENTS.into(),
            json!(source_directory_components(relative)),
        ),
    ]
    .into();
    if serde_json::to_vec(&properties)
        .map_err(|_| Failure("source_tree_properties"))?
        .len()
        > MAX_ITEM_PROPERTIES_BYTES
    {
        return Err(Failure("source_tree_properties"));
    }
    let work = library
        .get(work_id.into())
        .await
        .map_err(|_| Failure("source_tree_work"))?;
    if !work.summary.alive
        || !work.summary.types.iter().any(|kind| kind == WORK_TYPE)
        || work
            .properties
            .get(metadata::SNAPSHOT)
            .and_then(serde_json::Value::as_str)
            != Some(snapshot)
    {
        return Err(Failure("source_tree_work"));
    }
    let file = library
        .get(file_id.into())
        .await
        .map_err(|_| Failure("source_tree_file"))?;
    if !file.summary.alive
        || file.summary.kind != ItemContentKind::File
        || file.summary.file.is_none()
    {
        return Err(Failure("source_tree_file"));
    }
    initialize(library).await?;
    let namespace_key = digest(&("stash:source-namespace:v1", snapshot, root))?;
    let namespace = library
        .apply(
            format!("stash:source-namespace:v1:{namespace_key}"),
            None,
            vec![item(
                "namespace",
                &format!("Stash {root}"),
                [
                    (metadata::SNAPSHOT.into(), json!(snapshot)),
                    (SOURCE_PROVIDER.into(), json!("stash")),
                    (SOURCE_KEY.into(), json!(root)),
                ]
                .into(),
            )],
        )
        .await
        .map_err(|_| Failure("source_tree_namespace"))?;
    metadata::check_receipt(&namespace)?;
    let namespace = namespace
        .created_items
        .get("namespace")
        .cloned()
        .ok_or(Failure("source_tree_namespace_receipt"))?;
    let key = digest(&(
        "stash:source-file:v1",
        snapshot,
        source_file_id,
        declared_path,
    ))?;
    let leaf = relative
        .rsplit('/')
        .next()
        .ok_or(Failure("source_tree_path"))?;
    let recorded = library
        .apply(
            format!("stash:source-file:v1:{key}"),
            None,
            vec![
                item("source", leaf, properties),
                item("path", leaf, ItemProperties::new()),
                link(
                    "namespace",
                    ItemRef::Temp("source".into()),
                    ItemRef::Id(namespace),
                    SOURCE_VIEW,
                ),
                link(
                    "source-path",
                    ItemRef::Temp("source".into()),
                    ItemRef::Temp("path".into()),
                    SOURCE_PATH,
                ),
                link(
                    "file",
                    ItemRef::Temp("path".into()),
                    ItemRef::Id(file_id.into()),
                    PATH_FILE,
                ),
            ],
        )
        .await
        .map_err(|_| Failure("source_tree_record"))?;
    metadata::check_receipt(&recorded)?;
    let source = recorded
        .created_items
        .get("source")
        .cloned()
        .ok_or(Failure("source_tree_record_receipt"))?;
    let work_key = digest(&("stash:work-source:v1", work_id, &key))?;
    metadata::check_receipt(
        &library
            .apply(
                format!("stash:work-source:v1:{work_key}"),
                None,
                vec![link(
                    "source",
                    ItemRef::Id(work_id.into()),
                    ItemRef::Id(source),
                    WORK_SOURCE,
                )],
            )
            .await
            .map_err(|_| Failure("source_tree_work_link"))?,
    )
}

/// The original Stash coordinates. The mount selects the namespace/data child
/// as its root; no source coordinate is rewritten and no wrapper is exposed.
pub(super) fn program(key: &str, snapshot: &str) -> Result<(ViewDefinition, CompiledQuery)> {
    let source = SourceTree {
        source: vec![DateRelationStep {
            relation: WORK_SOURCE.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: metadata::snapshot_predicate(snapshot),
        }],
        namespace_relation: SOURCE_VIEW.into(),
        path_relation: SOURCE_PATH.into(),
        file_relation: PATH_FILE.into(),
        path: vec![SOURCE_REL_PATH.into()],
        component_path: vec![SOURCE_DIR_COMPONENTS.into()],
        max_depth: 256,
    };
    tree_program(key, source, metadata::snapshot_predicate(snapshot))
}

pub(super) fn location_program(
    key: &str,
    snapshot: &str,
) -> Result<(ViewDefinition, CompiledQuery)> {
    let query = QueryRef {
        id: format!("stash:location-query:{key}"),
        version: 3,
    };
    let exclude = ItemPredicate::Not {
        predicate: Box::new(metadata::snapshot_predicate(snapshot)),
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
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
    }])
    .map_err(|_| Failure("source_tree_query"))?;
    let matching = registry
        .compile(&query)
        .map_err(|_| Failure("source_tree_query"))?;
    Ok((
        ViewDefinition {
            identity: ViewRef {
                id: format!("stash:location-tree:{key}"),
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
            order: vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            providers: Vec::new(),
            tree: Node {
                id: "source:locations".into(),
                operation: Operation::LocationTree {
                    tree: presets::location_tree_spec(),
                    name: NameTemplate {
                        tokens: vec![NameToken::OriginalName],
                        separator: " ".into(),
                    },
                },
            },
        },
        matching,
    ))
}

fn tree_program(
    key: &str,
    source: SourceTree,
    predicate: ItemPredicate,
) -> Result<(ViewDefinition, CompiledQuery)> {
    let query = QueryRef {
        id: format!("stash:source-query:{key}"),
        version: 2,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![
                ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                predicate,
            ],
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .map_err(|_| Failure("source_tree_query"))?;
    let matching = registry
        .compile(&query)
        .map_err(|_| Failure("source_tree_query"))?;
    Ok((
        ViewDefinition {
            identity: ViewRef {
                id: format!("stash:source-tree:{key}"),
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
            order: vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            providers: Vec::new(),
            tree: Node {
                id: "source:tree".into(),
                operation: Operation::PreserveSourceTree {
                    source,
                    name: NameTemplate {
                        tokens: vec![NameToken::OriginalName],
                        separator: " ".into(),
                    },
                },
            },
        },
        matching,
    ))
}

#[cfg(test)]
#[path = "source_tree_tests.rs"]
mod tests;
