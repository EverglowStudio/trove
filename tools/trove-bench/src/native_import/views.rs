//! Daily `trove:view` creation and in-place replacement from bundle provider specs.
use super::bundle::BoxError;
use serde::Serialize;
use std::collections::BTreeMap;
use trove_core::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemQueryOrder, ItemQueryScope,
    ItemRelationDirection, ItemSortDirection, ItemVersion, Library,
    catalog::{ARTIFACT_FILE_RELATION, FILE_TYPE, WORK_TYPE, facts::TimeField},
    views::{
        CREATED_VIEW, CompiledQuery, DatePolicy, DateSourceReduce, DateSourceSelector, DateTimeZone,
        DateUnitSelector, MemberOpen, Node, Operation, ProviderViewSpec, QueryRef, QueryRegistry,
        QuerySpec, ResultUnit, ViewDefinition, ViewMountSpec, ViewRecord, ViewRef, ViewSpec,
        names::{NameTemplate, NameToken},
        presets,
    },
};
use weft_core::ErrorCode;

pub const IMPORTED_FILE_VIEW_ID: &str = "trove:imported_file";
pub const OBJECTS_VIEW_ID: &str = "trove:objects";
pub const RATED_VIEW_ID: &str = presets::RATED_VIEW;
pub const RECENTLY_DELETED_VIEW_ID: &str = "trove:recently_deleted";

#[derive(Clone, Debug, Serialize)]
pub struct DailyViewEntry {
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
    Ok(presets::rated_program()?)
}

/// Consistent point-in-time snapshot of persisted `trove:view` records paired with
/// the exact `ItemVersion` used for optimistic concurrency control (`expected_version`).
#[derive(Clone, Debug)]
pub struct DailyViewsSnapshot {
    pub version: ItemVersion,
    pub by_item_id: BTreeMap<String, ViewRecord>,
    pub by_view_id: BTreeMap<String, Vec<ViewRecord>>,
}

pub async fn read_daily_views_snapshot(library: &Library) -> Result<DailyViewsSnapshot, BoxError> {
    let views = library.view_store();
    for attempt in 0..3usize {
        let before = library.state().await?;
        let mut by_item_id = BTreeMap::new();
        let mut by_view_id: BTreeMap<String, Vec<ViewRecord>> = BTreeMap::new();
        let mut after = String::new();
        let mut retry = false;
        loop {
            match views.list(after.clone(), 128).await {
                Ok(page) => {
                    for view in page.entries {
                        if let Some(mount) = &view.spec.mount {
                            by_view_id
                                .entry(mount.definition.identity.id.clone())
                                .or_default()
                                .push(view.clone());
                        }
                        by_item_id.insert(view.item_id.clone(), view);
                    }
                    if !page.has_more {
                        break;
                    }
                    after = page.through;
                }
                Err(error) if error.code == ErrorCode::Aborted && attempt + 1 < 3 => {
                    retry = true;
                    break;
                }
                Err(error) => return Err(error.into()),
            }
        }
        if retry {
            continue;
        }
        let after_state = library.state().await?;
        if before.key == after_state.key
            && before.epoch == after_state.epoch
            && before.change_head == after_state.change_head
            && before.applied_version == after_state.applied_version
        {
            return Ok(DailyViewsSnapshot {
                version: before.applied_version,
                by_item_id,
                by_view_id,
            });
        }
    }
    Err("concurrent edits contended while snapshotting existing daily views".into())
}

fn resolve_target_view<'a>(
    snapshot: &'a DailyViewsSnapshot,
    view_id: &str,
    persisted_item_id: Option<&str>,
) -> Result<Option<&'a ViewRecord>, BoxError> {
    if let Some(item_id) = persisted_item_id {
        if let Some(record) = snapshot.by_item_id.get(item_id) {
            let Some(mount) = record.spec.mount.as_ref() else {
                return Err(format!(
                    "persisted importer view {item_id} for {view_id} no longer declares a mount spec; refusing to overwrite"
                )
                .into());
            };
            if mount.definition.identity.id != view_id {
                return Err(format!(
                    "persisted importer view {item_id} mount identity {} differs from expected {view_id}; refusing to overwrite",
                    mount.definition.identity.id
                )
                .into());
            }
            return Ok(Some(record));
        }
        if let Some(other_matches) = snapshot.by_view_id.get(view_id)
            && !other_matches.is_empty()
        {
            let ids: Vec<&str> = other_matches.iter().map(|v| v.item_id.as_str()).collect();
            return Err(format!(
                "persisted importer view {item_id} for {view_id} was deleted while other view(s) ({}) match {view_id}; refusing ambiguous overwrite",
                ids.join(", ")
            )
            .into());
        }
        return Ok(None);
    }

    let Some(matches) = snapshot.by_view_id.get(view_id) else {
        return Ok(None);
    };
    match matches.as_slice() {
        [] => Ok(None),
        [single] => Ok(Some(single)),
        many => {
            let ids: Vec<&str> = many.iter().map(|v| v.item_id.as_str()).collect();
            Err(format!(
                "ambiguous daily view match for {view_id}: found {} records ({}); refusing to overwrite without persisted importer item_id",
                many.len(),
                ids.join(", ")
            )
            .into())
        }
    }
}

/// Apply daily `trove:view` creates/replacements against a previously captured
/// `DailyViewsSnapshot` using version-checked (`expected_version`) optimistic
/// concurrency, preserving user-controlled `enabled`, `mount.publish`, `subroot`,
/// and app-level presentation/query settings on existing records.
pub async fn apply_daily_views_from_snapshot(
    library: &Library,
    snapshot: DailyViewsSnapshot,
    providers: &[ProviderViewSpec],
    mut owned_view_ids: Option<&mut BTreeMap<String, String>>,
) -> Result<Vec<DailyViewEntry>, BoxError> {
    let views = library.view_store();
    let programs = [
        ("date-type", date_type_program(providers)?),
        ("native", native_program(providers)?),
        ("imported-file", imported_file_program()?),
        ("_objects", objects_program()?),
        ("rated", rated_program()?),
    ];

    let mut expected_version = snapshot.version.clone();
    let mut out = Vec::with_capacity(6);
    for (name, (definition, matching)) in programs {
        let view_id = definition.identity.id.clone();
        let persisted_item_id = owned_view_ids
            .as_deref()
            .and_then(|ids| ids.get(&view_id))
            .map(String::as_str);
        if let Some(current) = resolve_target_view(&snapshot, &view_id, persisted_item_id)? {
            let current_mount = current
                .spec
                .mount
                .as_ref()
                .ok_or_else(|| format!("existing daily view {} missing mount spec", current.item_id))?;
            if let Some(ids) = owned_view_ids.as_deref_mut() {
                ids.insert(view_id.clone(), current.item_id.clone());
            }
            // Strictly preserve user-controlled `subroot`, `publish`, `enabled`, and all
            // app-level `ViewSpec` fields when refreshing importer-owned daily views.
            let mount = ViewMountSpec {
                definition,
                matching,
                subroot: current_mount.subroot.clone(),
                publish: current_mount.publish,
            };
            if current.spec.mount.as_ref() == Some(&mount) {
                out.push(DailyViewEntry {
                    name: name.into(),
                    view_id,
                    kind: "view",
                    item_id: Some(current.item_id.clone()),
                    action: "unchanged",
                });
                continue;
            }
            let mut spec = current.spec.clone();
            spec.mount = Some(mount);
            let payload_hash = blake3::hash(&serde_json::to_vec(&(
                &current.item_id,
                &spec,
                current.enabled,
                &expected_version,
            ))?)
            .to_hex()
            .to_string();
            let cmd = format!("native-import:view-replace:{view_id}:{payload_hash}");
            let receipt = views
                .replace(
                    cmd,
                    Some(expected_version.clone()),
                    ViewRecord {
                        item_id: current.item_id.clone(),
                        spec,
                        enabled: current.enabled,
                    },
                )
                .await?;
            expected_version = receipt.state.applied_version;
            out.push(DailyViewEntry {
                name: name.into(),
                view_id,
                kind: "view",
                item_id: Some(current.item_id.clone()),
                action: "replaced",
            });
        } else {
            let spec = ViewSpec::for_mount(name, definition, matching, Vec::new(), true);
            let payload_hash =
                blake3::hash(&serde_json::to_vec(&(&spec, true, &expected_version))?)
                    .to_hex()
                    .to_string();
            let cmd = format!("native-import:view-create:{view_id}:{payload_hash}");
            let receipt = views
                .create(cmd, Some(expected_version.clone()), spec, true)
                .await?;
            expected_version = receipt.state.applied_version;
            let item_id = receipt
                .created_items
                .get(CREATED_VIEW)
                .cloned()
                .ok_or_else(|| format!("missing created view item id for {view_id}"))?;
            if let Some(ids) = owned_view_ids.as_deref_mut() {
                ids.insert(view_id.clone(), item_id.clone());
            }
            out.push(DailyViewEntry {
                name: name.into(),
                view_id,
                kind: "view",
                item_id: Some(item_id),
                action: "created",
            });
        }
    }

    // `recently-deleted` is managed by trove-host as a private mount boundary rather than
    // a `trove:view` item, so record it explicitly as host-managed.
    out.push(DailyViewEntry {
        name: "recently-deleted".into(),
        view_id: RECENTLY_DELETED_VIEW_ID.into(),
        kind: "host_managed",
        item_id: None,
        action: "host_managed",
    });

    Ok(out)
}

pub async fn save_daily_views_with_owned_ids(
    library: &Library,
    providers: &[ProviderViewSpec],
    owned_view_ids: Option<&mut BTreeMap<String, String>>,
) -> Result<Vec<DailyViewEntry>, BoxError> {
    library.view_store().initialize().await?;
    let snapshot = read_daily_views_snapshot(library).await?;
    apply_daily_views_from_snapshot(library, snapshot, providers, owned_view_ids).await
}

pub async fn save_daily_views(
    library: &Library,
    providers: &[ProviderViewSpec],
) -> Result<Vec<DailyViewEntry>, BoxError> {
    save_daily_views_with_owned_ids(library, providers, None).await
}
