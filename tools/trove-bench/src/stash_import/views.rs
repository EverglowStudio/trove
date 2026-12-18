//! Persisted rated Works and original source paths sharing one ordinary mount root.
//! The caller owns host/source shutdown. Mounting and publication belong to the
//! daemon: open this `trove:view` and publish its plan/root on that same host.
use super::{Failure, Result, digest, metadata, source::Source, source_tree};
use serde::Serialize;
use std::sync::Arc;
use std::{io::Read, path::PathBuf};
use trove_core::library::{
    catalog::{
        ARTIFACT_FILE_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{self, Facts, MediaFacts, MediaKind, MediaRole, PresentationFacts, TimeField},
    },
    views::{CREATED_VIEW, names::*, presets, *},
    *,
};
use trove_host::TroveHost;
use weft_core::items::DIRECTORY_TYPE;

#[path = "daily_views.rs"]
mod daily;

#[derive(clap::Args, Clone, Debug, Default)]
pub struct Options {
    #[arg(long, help = "保存到日常日期视图的来源声明 JSON 数组")]
    date_providers: Option<PathBuf>,
}

impl Options {
    fn date_providers(&self) -> Result<Vec<ProviderViewSpec>> {
        let Some(path) = &self.date_providers else {
            return Ok(Vec::new());
        };
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(64 * 1024 + 1).read_to_end(&mut bytes))
            .map_err(|_| Failure("date_provider_specs"))?;
        if bytes.len() > 64 * 1024 {
            return Err(Failure("date_provider_specs"));
        }
        serde_json::from_slice(&bytes).map_err(|_| Failure("date_provider_specs"))
    }
}

/// Only identities and bounded counts are returned, never titles or file paths.
#[derive(Debug, Serialize)]
pub struct Report {
    pub view_item_id: String,
    pub source_tree_view_id: String,
    pub root_item_id: String,
    pub view_duplicate: bool,
    pub source_tree_view_duplicate: bool,
    pub root_duplicate: bool,
    pub first_page_entries: usize,
    pub first_page_has_more: bool,
    pub published: bool,
    pub daily_views: Vec<daily::Selection>,
}

/// Add these facts to each actual `trove:representation` assertion (`Artifact -> File`)
/// at import time, including Gallery members. `trove:role` alone is not a representation
/// role. Ordinals are one-based source order; secondary files may use
/// `MediaRole::Attachment`. No File Item or content availability is invented.
pub fn binding_properties(
    work_id: &str,
    kind: MediaKind,
    role: MediaRole,
    original_basename: &str,
    positive_ordinal: Option<i64>,
) -> Result<ItemProperties> {
    if original_basename.is_empty()
        || original_basename.contains(['/', '\0'])
        || original_basename.len() > weft_core::items::MAX_ITEM_TITLE_BYTES
        || positive_ordinal.is_some_and(|ordinal| ordinal <= 0)
    {
        return Err(Failure("view_binding_facts"));
    }
    facts::fact_properties(&Facts {
        media: Some(MediaFacts {
            kind,
            mime: None,
            role,
            display_unit_ref: Some(work_id.into()),
            page_ordinal: positive_ordinal,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(original_basename.into()),
            work_ref: Some(work_id.into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .map_err(|_| Failure("view_binding_facts"))
}

fn program(key: &str, snapshot: &str) -> Result<(ViewDefinition, CompiledQuery)> {
    let query = QueryRef {
        id: format!("stash:rated-query:{key}"),
        version: 2,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: vec![
                ItemPropertyFilter {
                    path: vec![metadata::SNAPSHOT.into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String(snapshot.into()),
                },
                ItemPropertyFilter {
                    path: vec![metadata::RATING.into()],
                    operator: ItemPropertyOperator::Gte,
                    value: ItemScalar::Integer(0),
                },
            ],
        })
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .map_err(|_| Failure("view_query"))?;
    let matching = registry
        .compile(&query)
        .map_err(|_| Failure("view_query"))?;
    let definition = ViewDefinition {
        identity: ViewRef {
            id: format!("stash:rated:{key}"),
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
            id: "rated:layout".into(),
            operation: Operation::Branch {
                directories: false,
                branches: vec![
                    Branch {
                        id: "video".into(),
                        label: "video".into(),
                        predicate: video_predicate(),
                        date_sources: Vec::new(),
                        independent: false,
                        omit_if_empty: false,
                        next: files_node("rated:videos", NameToken::OriginalName),
                    },
                    Branch {
                        id: "gallery".into(),
                        label: "gallery".into(),
                        predicate: ItemPredicate::Not {
                            predicate: Box::new(video_predicate()),
                        },
                        date_sources: Vec::new(),
                        independent: false,
                        omit_if_empty: false,
                        next: Node {
                            id: "rated:galleries".into(),
                            operation: Operation::Members {
                                name: NameTemplate {
                                    tokens: vec![NameToken::Title],
                                    separator: " ".into(),
                                },
                                open: MemberOpen::Directory {
                                    next: Box::new(files_node("rated:pages", NameToken::WorkLeaf)),
                                },
                            },
                        },
                    },
                ],
            },
        },
    };
    Ok((definition, matching))
}

fn video_predicate() -> ItemPredicate {
    ItemFilter {
        types: Vec::new(),
        properties: vec![ItemPropertyFilter {
            path: vec![facts::MEDIA_KIND.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String("video".into()),
        }],
    }
    .into()
}

fn files_node(id: &str, token: NameToken) -> Node {
    Node {
        id: id.into(),
        operation: Operation::ExpandWork {
            policy: RepresentationPolicy {
                artifacts: WORK_ARTIFACT_RELATION.into(),
                files: ARTIFACT_FILE_RELATION.into(),
                roles: vec![
                    MediaRole::Primary,
                    MediaRole::Attachment,
                    MediaRole::Ugoira,
                    MediaRole::Subtitle,
                    MediaRole::Cover,
                    MediaRole::Thumbnail,
                    MediaRole::Preview,
                    MediaRole::Metadata,
                    MediaRole::Appledouble,
                    MediaRole::Sidecar,
                    MediaRole::Unknown,
                ],
                order: vec![ItemQueryOrder::Time {
                    path: vec![facts::PAGE_ORDINAL.into()],
                    direction: ItemSortDirection::Asc,
                }],
                artifact_predicate: None,
            },
            name: NameTemplate {
                tokens: vec![token],
                separator: " ".into(),
            },
        },
    }
}

/// Save/reuse both exact programs and their shared root, then read bounded pages.
/// This is not a full binding audit or a CAS-readiness claim. The importer must
/// supply `binding_properties` on real file assertions before mount acceptance.
pub async fn run(
    source: &Source,
    host: &Arc<TroveHost>,
    library: &Library,
    options: &Options,
) -> Result<Report> {
    source.check()?;
    let providers = options.date_providers()?;
    let space = library.space();
    let local = Library::local(host.files().owner(), &space.workspace_id);
    let supplied = library
        .state()
        .await
        .map_err(|_| Failure("view_state"))?;
    let owned = local
        .state()
        .await
        .map_err(|_| Failure("view_state"))?;
    if supplied.key != owned.key || supplied.epoch != owned.epoch {
        return Err(Failure("view_host_mismatch"));
    }
    let key = digest(&("stash:rated:v3", &space, source.snapshot()))?;
    let (definition, matching) = program(&key, source.snapshot())?;
    // Admit both indexed properties even when the source has no rated Works.
    local
        .query(matching.query.clone(), String::new(), 1)
        .await
        .map_err(|_| Failure("view_query"))?;
    let views = local.view_store();
    metadata::check_receipt(
        &views
            .initialize()
            .await
            .map_err(|_| Failure("view_schema"))?,
    )?;
    let rated_spec = ViewSpec::for_mount(
        "rated",
        definition.clone(),
        matching.clone(),
        Vec::new(),
        true,
    );
    let created = views
        .create(format!("stash:rated-view:v3:{key}"), None, rated_spec, true)
        .await
        .map_err(|_| Failure("view_create"))?;
    metadata::check_receipt(&created)?;
    let view_item_id = created
        .created_items
        .get(CREATED_VIEW)
        .cloned()
        .ok_or(Failure("view_receipt"))?;
    let actual = views
        .get(view_item_id.clone())
        .await
        .map_err(|_| Failure("view_read"))?;
    let Some(actual_mount) = actual.spec.mount.as_ref() else {
        return Err(Failure("view_changed"));
    };
    if actual_mount.definition != definition
        || actual_mount.matching != matching
        || !actual_mount.publish
        || !actual.enabled
    {
        return Err(Failure("view_changed"));
    }
    let root = local
        .apply(
            format!("stash:rated-root:v3:{key}"),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Trove".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .map_err(|_| Failure("view_root_create"))?;
    metadata::check_receipt(&root)?;
    let root_item_id = root
        .created_items
        .get("root")
        .cloned()
        .ok_or(Failure("view_root_receipt"))?;
    let root_item = local
        .get(root_item_id.clone())
        .await
        .map_err(|_| Failure("view_root_read"))?;
    if !root_item.summary.alive
        || root_item.summary.kind != ItemContentKind::Metadata
        || !root_item
            .summary
            .types
            .iter()
            .any(|kind| kind == DIRECTORY_TYPE)
    {
        return Err(Failure("view_root_changed"));
    }
    let source_key = digest(&("stash:source-tree:v2", &space, source.snapshot()))?;
    source_tree::initialize(&local).await?;
    let (source_definition, source_matching) =
        source_tree::program(&source_key, source.snapshot())?;
    let source_spec = ViewSpec::for_mount(
        "source-tree",
        source_definition.clone(),
        source_matching.clone(),
        Vec::new(),
        true,
    );
    let source_created = views
        .create(
            format!("stash:source-tree-view:v2:{source_key}"),
            None,
            source_spec,
            true,
        )
        .await
        .map_err(|_| Failure("source_tree_view_create"))?;
    metadata::check_receipt(&source_created)?;
    let source_tree_view_id = source_created
        .created_items
        .get(CREATED_VIEW)
        .cloned()
        .ok_or(Failure("source_tree_view_receipt"))?;
    let actual = views
        .get(source_tree_view_id.clone())
        .await
        .map_err(|_| Failure("source_tree_view_read"))?;
    let Some(actual_source_mount) = actual.spec.mount.as_ref() else {
        return Err(Failure("source_tree_view_changed"));
    };
    if actual_source_mount.definition != source_definition
        || actual_source_mount.matching != source_matching
        || !actual_source_mount.publish
        || !actual.enabled
    {
        return Err(Failure("source_tree_view_changed"));
    }
    let source_plan = views
        .open_mount(source_tree_view_id.clone())
        .await
        .map_err(|_| Failure("source_tree_view_open"))?;
    views
        .page_mount(
            source_tree_view_id.clone(),
            ViewPageRequest {
                view: source_plan.definition.identity,
                directory: source_plan.root,
                generation: Some(source_plan.generation),
                after: String::new(),
                limit: 128,
            },
        )
        .await
        .map_err(|_| Failure("source_tree_view_page"))?;
    let plan = views
        .open_mount(view_item_id.clone())
        .await
        .map_err(|_| Failure("view_open"))?;
    let page = views
        .page_mount(
            view_item_id.clone(),
            ViewPageRequest {
                view: plan.definition.identity,
                directory: plan.root,
                generation: Some(plan.generation),
                after: String::new(),
                limit: 128,
            },
        )
        .await
        .map_err(|_| Failure("view_page"))?;
    let daily_views = daily::save(
        &local,
        &providers,
        source.snapshot(),
        &key,
        &view_item_id,
        &source_tree_view_id,
    )
    .await?;
    source.check()?;
    Ok(Report {
        view_item_id,
        source_tree_view_id,
        root_item_id,
        view_duplicate: created.receipt.duplicate,
        source_tree_view_duplicate: source_created.receipt.duplicate,
        root_duplicate: root.receipt.duplicate,
        first_page_entries: page.entries.len(),
        first_page_has_more: page.has_more,
        published: false,
        daily_views,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use weft_core::{items::*, service::Owner};

    fn create(temp: &str, types: Vec<String>, properties: ItemProperties) -> ItemMutation {
        ItemMutation::Create {
            temp_id: temp.into(),
            kind: ItemContentKind::Metadata,
            types,
            title: temp.into(),
            properties,
            file: None,
        }
    }

    fn request(plan: &ViewPlan, directory: DirectoryKey, after: String) -> ViewPageRequest {
        ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory,
            generation: Some(plan.generation.clone()),
            after,
            limit: 1,
        }
    }

    #[tokio::test]
    async fn saved_rated_view_flattens_video_keeps_zero_and_pages_gallery_bindings() {
        let temp = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", temp.path().join("synthetic.sqlite").display());
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::local(owner.clone(), "synthetic");
        library.catalog().initialize().await.unwrap();
        let schema = [
            (metadata::SNAPSHOT, ItemSchemaValueType::String),
            (metadata::RATING, ItemSchemaValueType::Integer),
        ]
        .into_iter()
        .map(|(name, value_type)| {
            create(
                name,
                vec![PROPERTY_SCHEMA_TYPE.into()],
                [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemPropertyDefinition {
                        name: name.into(),
                        value_type,
                        cardinality: ItemSchemaCardinality::One,
                        ref_types: Vec::new(),
                        value_index: true,
                    })
                    .unwrap(),
                )]
                .into(),
            )
        })
        .collect();
        library.apply("schema".into(), None, schema).await.unwrap();
        let mut records = Vec::new();
        for (name, snapshot, rating, work) in [
            ("zero", "snapshot-a", Some(json!(0)), true),
            ("gallery", "snapshot-a", Some(json!(100)), true),
            // The importer represents a Stash NULL rating by omitting this key.
            ("absent", "snapshot-a", None, true),
            ("negative", "snapshot-a", Some(json!(-1)), true),
            ("other-snapshot", "snapshot-b", Some(json!(80)), true),
            ("other-type", "snapshot-a", Some(json!(80)), false),
        ] {
            let mut properties: ItemProperties =
                [(metadata::SNAPSHOT.into(), json!(snapshot))].into();
            properties.insert(
                facts::MEDIA_KIND.into(),
                json!(if name == "zero" { "video" } else { "image" }),
            );
            if let Some(rating) = rating {
                properties.insert(metadata::RATING.into(), rating);
            }
            records.push(create(
                name,
                if work {
                    vec![WORK_TYPE.into()]
                } else {
                    Vec::new()
                },
                properties,
            ));
        }
        records.push(ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec![trove_core::library::catalog::FILE_TYPE.into()],
            title: "synthetic.jpg".into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: "ab".repeat(32),
                size: 1,
                media_type: "image/jpeg".into(),
            }),
        });
        for artifact in ["video-artifact", "gallery-artifact-1", "gallery-artifact-2"] {
            records.push(create(
                artifact,
                vec![trove_core::library::catalog::ARTIFACT_TYPE.into()],
                ItemProperties::new(),
            ));
        }
        let ids = library
            .apply("records".into(), None, records)
            .await
            .unwrap()
            .created_items;
        // Explicit JSON null violates the registered Integer property. Keep
        // that rejection separate from the valid data used by the view.
        let invalid = library
            .apply(
                "reject-null-rating".into(),
                None,
                vec![ItemMutation::SetProperty {
                    item: ItemRef::Id(ids["absent"].clone()),
                    key: metadata::RATING.into(),
                    value: Some(json!(null)),
                }],
            )
            .await
            .unwrap_err();
        assert_eq!(invalid.code, weft_core::ErrorCode::InvalidArgument);
        assert!(
            !library
                .get(ids["absent"].clone())
                .await
                .unwrap()
                .properties
                .contains_key(metadata::RATING)
        );
        let mut edges = Vec::new();
        for ordinal in 1..=2 {
            let artifact_key = format!("gallery-artifact-{ordinal}");
            edges.push(ItemMutation::Link {
                temp_id: format!("gallery-has-artifact-{ordinal}"),
                parent: ItemRef::Id(ids["gallery"].clone()),
                child: ItemRef::Id(ids[&artifact_key].clone()),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: ItemProperties::new(),
            });
            edges.push(ItemMutation::Link {
                temp_id: format!("binding-{ordinal}"),
                parent: ItemRef::Id(ids[&artifact_key].clone()),
                child: ItemRef::Id(ids["file"].clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: binding_properties(
                    &ids["gallery"],
                    MediaKind::Image,
                    MediaRole::Primary,
                    "synthetic.jpg",
                    Some(ordinal),
                )
                .unwrap(),
            });
        }
        edges.push(ItemMutation::Link {
            temp_id: "video-has-artifact".into(),
            parent: ItemRef::Id(ids["zero"].clone()),
            child: ItemRef::Id(ids["video-artifact"].clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            order: ItemOrderTarget::End,
            properties: ItemProperties::new(),
        });
        edges.push(ItemMutation::Link {
            temp_id: "video-binding".into(),
            parent: ItemRef::Id(ids["video-artifact"].clone()),
            child: ItemRef::Id(ids["file"].clone()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            order: ItemOrderTarget::End,
            properties: binding_properties(
                &ids["zero"],
                MediaKind::Video,
                MediaRole::Primary,
                "synthetic.mp4",
                None,
            )
            .unwrap(),
        });
        library.apply("bindings".into(), None, edges).await.unwrap();
        let views = library.view_store();
        views.initialize().await.unwrap();
        let key = digest(&("stash:rated:v3", library.space(), "snapshot-a")).unwrap();
        let (definition, matching) = program(&key, "snapshot-a").unwrap();
        let spec = ViewSpec::for_mount("rated", definition, matching, Vec::new(), true);
        let first = views
            .create("save".into(), None, spec.clone(), true)
            .await
            .unwrap();
        let repeated = views
            .create("save".into(), None, spec, true)
            .await
            .unwrap();
        assert!(repeated.receipt.duplicate);
        assert_eq!(first.created_items, repeated.created_items);
        let id = first.created_items[CREATED_VIEW].clone();
        assert_eq!(
            library.get(id.clone()).await.unwrap().summary.kind,
            ItemContentKind::Metadata
        );
        let plan = views.open_mount(id.clone()).await.unwrap();
        let zero = {
            views.page_mount(
                id.clone(),
                request(&plan, plan.root.clone(), String::new()),
            )
        }
        .await
        .unwrap();
        assert!(zero.has_more);
        assert_eq!(zero.entries.len(), 1);
        assert!(
            matches!(&zero.entries[0].target, ViewTarget::File { .. }),
            "videos must be direct files"
        );
        assert!(
            matches!(&zero.entries[0].identity, EntryIdentity::Representation { work, artifact, .. } if work == &ids["zero"] && artifact == &ids["video-artifact"])
        );
        let gallery = {
            views.page_mount(
                id.clone(),
                request(&plan, plan.root.clone(), zero.through.clone()),
            )
        }
        .await
        .unwrap();
        assert!(!gallery.has_more);
        assert_eq!(gallery.entries.len(), 1);
        let ViewTarget::Directory { key } = &gallery.entries[0].target else {
            panic!("Work directory")
        };
        assert!(
            matches!(&key.groups.last().unwrap().value, GroupValue::Item { id } if id == &ids["gallery"])
        );
        let one = views
            .page_mount(id.clone(), request(&plan, key.clone(), String::new()))
            .await
            .unwrap();
        let two = {
            views.page_mount(id.clone(), request(&plan, key.clone(), one.through.clone()))
        }
        .await
        .unwrap();
        assert!(one.has_more && !two.has_more);
        assert_ne!(one.entries[0].identity, two.entries[0].identity);
        for (entry, expected_artifact) in [
            (&one.entries[0], &ids["gallery-artifact-1"]),
            (&two.entries[0], &ids["gallery-artifact-2"]),
        ] {
            assert!(
                matches!(&entry.identity, EntryIdentity::Representation { work, artifact, file, .. }
                if work == &ids["gallery"] && artifact == expected_artifact && file == &ids["file"])
            );
            let found = {
                views.lookup_mount(
                    id.clone(),
                    ViewLookupRequest {
                        view: plan.definition.identity.clone(),
                        directory: key.clone(),
                        generation: plan.generation.clone(),
                        name: entry.name.clone(),
                    },
                )
            }
            .await
            .unwrap();
            assert_eq!(found.entry.as_ref(), Some(entry));
        }
        let found = {
            views.lookup_mount(
                id.clone(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: plan.root.clone(),
                    generation: plan.generation.clone(),
                    name: zero.entries[0].name.clone(),
                },
            )
        }
        .await
        .unwrap();
        assert_eq!(found.entry.as_ref(), Some(&zero.entries[0]));
        drop(library);
        owner.close().await.unwrap();
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::local(owner.clone(), "synthetic");
        assert_eq!(
            library.view_store().open_mount(id).await.unwrap().matching,
            plan.matching
        );
        drop(library);
        owner.close().await.unwrap();
    }
}
