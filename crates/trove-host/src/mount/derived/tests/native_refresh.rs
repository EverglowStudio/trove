//! Generalized `PartitionedViewRefresh` for `native`: live pinned additive
//! ingestion (incremental browse-while-importing), non-view metadata enrichment
//! (`Unchanged`), hybrid layout transitions, visibility changes, conservative
//! `Full` fallbacks, CoW subtree reuse, and item-for-item equivalence with full
//! recompilation.
use super::*;
use crate::mount::tests as mount_tests;
use std::{collections::BTreeSet, path::Path};
use trove_core::library::{
    ItemOrderTarget, ItemProperties, ItemQuery,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, ExternalId, HAS_BODY_RELATION,
        LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION, WORK_BODY_TYPE,
        WORK_TYPE,
        facts::{
            EXT_PROPERTY, Facts, MediaFacts, MediaKind, MediaRole, PresentationFacts,
            SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH, SOURCE_ROOT_ID, SUMMARY_PROPERTY,
            SourceFacts, TimeField, fact_properties,
        },
        projection::{PublicationMetadata, PublishedFile},
    },
    views::{NativeViewLayout, ProviderViewSpec, presets},
};
use weft_mount_catalog::{CatalogStore, DerivedPhase, DerivedReuse, Entry, GenerationRootRef};

mod channel_history;
mod clean_name_upgrade;
mod mixed_analysis;
mod progress;
mod stable_day;
mod startup;

const JULY_01: i64 = 1_782_835_200_000;
const DAY_MS: i64 = 86_400_000;
const JULY_02: i64 = JULY_01 + DAY_MS;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn native_providers() -> Vec<ProviderViewSpec> {
    vec![
        ProviderViewSpec {
            id: "alpha".into(),
            label: "Alpha".into(),
            short_code: Some("al".into()),
            layout: NativeViewLayout::CreatorMediaHybrid,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_source_label: None,
            date_creator_split_at: None,
        },
        ProviderViewSpec {
            id: "beta".into(),
            label: "Beta".into(),
            short_code: Some("bt".into()),
            layout: NativeViewLayout::CreatorWorks,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_source_label: None,
            date_creator_split_at: None,
        },
    ]
}

async fn import_file_item(
    library: &Library,
    owner: &Owner,
    scratch: &Path,
    name: &str,
    media_type: &str,
    bytes: &[u8],
) -> (String, ItemFile) {
    std::fs::write(scratch, bytes).unwrap();
    let manifest = owner.files().unwrap().import_file(scratch).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: media_type.into(),
    };
    let item_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![trove_core::library::catalog::FILE_TYPE.into()],
                title: name.into(),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items
        .remove("file")
        .unwrap();
    (item_id, file)
}

#[allow(clippy::too_many_arguments)]
async fn publish_work_media(
    library: &Library,
    owner: &Owner,
    scratch: &Path,
    provider: &str,
    author_key: &str,
    author_title: &str,
    work_key: &str,
    work_title: &str,
    media_key: &str,
    filename: &str,
    kind: &str,
    bytes: &[u8],
    published_at_ms: i64,
) -> (String, String) {
    let media_type = match kind {
        "video" => "video/mp4",
        "image" => "image/jpeg",
        _ => "application/octet-stream",
    };
    let payload = serde_json::json!({
        "author": {
            "external_id": { "namespace": provider, "value": author_key },
            "title": author_title,
            "role": "creator",
        },
        "work": {
            "external_id": { "namespace": provider, "value": work_key },
            "title": work_title,
            "published_at_ms": published_at_ms,
        },
        "media": {
            "external_id": { "namespace": provider, "value": media_key },
            "name": filename,
            "kind": kind,
        }
    });
    let metadata = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    let file_ext_key = trove_core::library::catalog::identity::file_external_id(
        &metadata.member_external_id(provider).unwrap(),
        metadata.variant_key(),
    )
    .unwrap()
    .key()
    .unwrap();
    std::fs::write(scratch, bytes).unwrap();
    let manifest = owner.files().unwrap().import_file(scratch).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: media_type.into(),
    };
    let mut file_properties = ItemProperties::default();
    file_properties.insert(
        trove_core::library::catalog::EXTERNAL_ID_PROPERTY.into(),
        file_ext_key.into(),
    );
    let file_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![
                    trove_core::library::catalog::CATALOG_TYPE.into(),
                    trove_core::library::catalog::FILE_TYPE.into(),
                ],
                title: filename.into(),
                properties: file_properties,
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items
        .remove("file")
        .unwrap();
    library
        .catalog()
        .project_metadata(
            provider,
            PublishedFile {
                item_id: &file_id,
                file: Some(&file),
                first_published_at_ms: Some(published_at_ms),
                ..Default::default()
            },
            &metadata,
        )
        .await
        .unwrap();
    let looked_up = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: provider.into(),
                value: work_key.into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let work_id = looked_up.entries[0].item.id.clone();
    (work_id, file_id)
}

#[allow(clippy::too_many_arguments)]
async fn publish_local_location_work(
    library: &Library,
    owner: &Owner,
    scratch: &Path,
    work_title: &str,
    parent_dir: &str,
    filename: &str,
    bytes: &[u8],
    timestamp_ms: i64,
) -> (String, String) {
    let (file_id, _file) = import_file_item(
        library,
        owner,
        scratch,
        filename,
        "application/octet-stream",
        bytes,
    )
    .await;
    let rel_path = format!("{parent_dir}/{filename}");
    let work_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), serde_json::json!("local")),
        (TimeField::Published.property().into(), timestamp_ms.into()),
    ]
    .into();
    let artifact_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), serde_json::json!("local")),
        (
            TimeField::FirstImport.property().into(),
            timestamp_ms.into(),
        ),
        (
            TimeField::LatestImport.property().into(),
            timestamp_ms.into(),
        ),
    ]
    .into();
    let loc_props: ItemProperties = [
        (SOURCE_ROOT_ID.into(), serde_json::json!("local-root-1")),
        (SOURCE_PARENT_DIR.into(), serde_json::json!(parent_dir)),
        (SOURCE_REL_PATH.into(), serde_json::json!(rel_path)),
    ]
    .into();
    let edge_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("local".into()),
            key: format!("local:{rel_path}"),
        }),
        media: Some(MediaFacts {
            kind: MediaKind::Document,
            mime: Some("application/octet-stream".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: Some(1),
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(filename.into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    let applied = library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: work_title.into(),
                    properties: work_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: filename.into(),
                    properties: artifact_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "loc".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![SOURCE_LOCATION_TYPE.into()],
                    title: filename.into(),
                    properties: loc_props,
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("artifact".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("artifact".into()),
                    child: ItemRef::Id(file_id.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: edge_props,
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "al".into(),
                    parent: ItemRef::Temp("artifact".into()),
                    child: ItemRef::Temp("loc".into()),
                    relation: LOCATED_AT_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    (applied.created_items["work"].clone(), file_id)
}

async fn current_binding(catalog: &CatalogStore, mount_id: &str) -> DerivedBinding {
    catalog
        .derived_generations(mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.phase == DerivedPhase::Current)
        .unwrap()
        .binding
}

fn decode_dirty_providers(dirty_subtrees: &BTreeSet<Vec<u8>>) -> BTreeSet<String> {
    dirty_subtrees
        .iter()
        .map(|raw| {
            let key: DirectoryKey = decode(raw, MAX_DERIVED_KEY_BYTES).unwrap();
            assert!(
                key.groups.len() >= 3,
                "expected creator/top-group/work-scoped native dirty subtree (>=3 groups), got {key:?}"
            );
            match &key.groups[1].value {
                GroupValue::Branch { id } => id.clone(),
                GroupValue::Scalar {
                    value: trove_core::library::ItemScalar::String(id),
                } => id.clone(),
                GroupValue::Missing => "unknown".into(),
                other => panic!("unexpected native partition provider key: {other:?}"),
            }
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn online_import_scope_is_independent_of_adjacent_media_analysis() {
    use trove_core::library::catalog::facts::{MEDIA_ANALYSIS_VERSION, MEDIA_FP_DIGEST};

    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), "mixed-window");
    library.catalog().initialize().await.unwrap();
    let scratch = tmp.path().join("scratch.bin");
    let (work, local) = Box::pin(publish_local_location_work(
        &library,
        &owner,
        &scratch,
        "Local",
        "archive/notes",
        "local.bin",
        b"local",
        JULY_01,
    ))
    .await;
    let ns = Namespace::new(owner.clone());
    let imported = super::refresh_scope::imported_file_plan(&library).await;
    let def = presets::native_with_providers(&native_providers());
    let native = Views::new(&library, presets::registry().unwrap(), vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    let input = async || DerivedInputVersion {
        space: library.space(),
        version: (&library.state().await.unwrap()).into(),
    };
    let bindings = |input: DerivedInputVersion| {
        [&imported, &native].map(|plan| {
            let bound = plan
                .with_input_version(&input.space, &input.version)
                .unwrap();
            DerivedBinding {
                generation_id: id(),
                plan: mount_plan(&bound, &bound.root).unwrap(),
                input: input.clone(),
            }
        })
    };
    let analyze = async |version: i32| {
        library
            .apply(
                id(),
                None,
                vec![
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(local.clone()),
                        key: MEDIA_ANALYSIS_VERSION.into(),
                        value: Some(version.into()),
                    },
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(local.clone()),
                        key: MEDIA_FP_DIGEST.into(),
                        value: Some(format!("digest-{version}").into()),
                    },
                ],
            )
            .await
            .unwrap();
    };
    let scope = async |start: &[DerivedBinding; 2]| {
        let target = input().await;
        let location = ns.plan_refresh(&start[0], &target).await.unwrap();
        let DerivedRefresh::Partial {
            dirty_directories,
            dirty_subtrees,
            root_append,
            ..
        } = ns.plan_refresh(&start[1], &target).await.unwrap()
        else {
            panic!("expected partial native refresh");
        };
        (
            matches!(location, DerivedRefresh::Unchanged(_)),
            dirty_directories,
            dirty_subtrees,
            root_append,
        )
    };

    // Compare overlapping windows of the same history, with no intermediate publication.
    let before_analysis = bindings(input().await);
    analyze(1).await;
    let before_import = bindings(input().await);
    Box::pin(publish_work_media(
        &library,
        &owner,
        &scratch,
        "alpha",
        "author",
        "Author",
        "work",
        "Work",
        "media",
        "online.mp4",
        "video",
        b"online",
        JULY_02,
    ))
    .await;
    let import_only = scope(&before_import).await;
    assert!(import_only.0);
    assert_eq!(
        decode_dirty_providers(&import_only.2),
        BTreeSet::from(["alpha".into()])
    );
    let analysis_first = scope(&before_analysis).await;
    analyze(2).await;
    let import_first = scope(&before_import).await;
    for window in [analysis_first, import_first] {
        assert_eq!(
            (window.0, decode_dirty_providers(&window.2)),
            (true, BTreeSet::from(["alpha".into()])),
        );
        assert_eq!(window, import_only);
    }

    // A second commit on the same File can still change a display-only
    // hydration property. It must reach both views.
    let start = bindings(input().await);
    analyze(3).await;
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(local.clone()),
                key: trove_core::library::catalog::facts::MEDIA_MIME.into(),
                value: Some("application/octet-stream".into()),
            }],
        )
        .await
        .unwrap();
    let change = scope(&start).await;
    assert!(!change.0);
    assert_eq!(
        decode_dirty_providers(&change.2),
        BTreeSet::from(["local".into()])
    );

    // The same media key can be a saved view's actual selection predicate.
    let state = library.state().await.unwrap();
    let start = [imported.definition.clone(), native.definition.clone()].map(|def| {
        let registry = QueryRegistry::new(vec![QuerySpec {
            identity: def.query.clone(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    trove_core::library::ItemFilter {
                        types: vec![WORK_TYPE.into()],
                        properties: vec![],
                    }
                    .into(),
                    ItemPredicate::PropertyState {
                        property: MEDIA_FP_DIGEST.into(),
                        state: trove_core::library::ItemPropertyState::Present,
                    },
                ],
            }
            .into(),
            result_unit: ResultUnit::Work,
        }])
        .unwrap();
        let plan = ViewPlan::new(def, &registry, &state).unwrap();
        DerivedBinding {
            generation_id: id(),
            plan: mount_plan(&plan, &plan.root).unwrap(),
            input: DerivedInputVersion {
                space: library.space(),
                version: (&state).into(),
            },
        }
    });
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(work),
                key: MEDIA_FP_DIGEST.into(),
                value: Some("selected".into()),
            }],
        )
        .await
        .unwrap();
    let change = scope(&start).await;
    assert!(!change.0);
    assert_eq!(
        decode_dirty_providers(&change.2),
        BTreeSet::from(["local".into()])
    );
    host.close().await.unwrap();
}

async fn complete_partial_native(
    catalog: &CatalogStore,
    mount_id: &str,
    request: &DerivedMount,
    snapshot: &DerivedSnapshot<'_>,
    old: Entry,
    expected_providers: &[&str],
) -> Entry {
    let previous = current_binding(catalog, mount_id).await;
    let DerivedRefresh::Partial {
        plan,
        dirty_directories,
        dirty_subtrees,
        root_append,
    } = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap()
    else {
        panic!("expected DerivedRefresh::Partial for native providers {expected_providers:?}");
    };
    assert!(
        root_append.is_none(),
        "native root must re-list its small provider root rather than ASCII-merging"
    );
    let expected: BTreeSet<String> = expected_providers.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(decode_dirty_providers(&dirty_subtrees), expected);
    assert!(dirty_subtrees.is_subset(&dirty_directories));
    // A day refresh must also re-list its channel to discover inserted days.
    let mut channels = BTreeSet::new();
    for raw in &dirty_subtrees {
        let mut key: DirectoryKey = decode(raw, MAX_DERIVED_KEY_BYTES).unwrap();
        if let Some(group) = key.groups.pop()
            && matches!(
                group.value,
                GroupValue::Date {
                    key: DateGroupKey::Day { .. }
                }
            )
        {
            key.node = group.node;
            channels.insert(encode(&key, MAX_DERIVED_KEY_BYTES).unwrap());
        }
    }
    assert!(channels.is_subset(&dirty_directories));
    assert_eq!(
        dirty_directories.len(),
        1 + expected.len() + channels.len() + dirty_subtrees.len()
    );

    let candidate = catalog
        .begin_derived_using(mount_id, request, Some(snapshot))
        .await
        .unwrap();
    let next = Box::pin(catalog.complete_derived_using(
        mount_id,
        &candidate.binding,
        &plan,
        Some(DerivedReuse {
            previous: &previous,
            dirty_directories: &dirty_directories,
            dirty_subtrees: &dirty_subtrees,
            root_append: None,
        }),
        Some(snapshot),
    ))
    .await
    .unwrap();
    Box::pin(generation::install_generation(
        catalog,
        next,
        Some(old.stamp()),
    ))
    .await
}

async fn complete_full_native(
    catalog: &CatalogStore,
    mount_id: &str,
    request: &DerivedMount,
    snapshot: &DerivedSnapshot<'_>,
) -> GenerationRootRef {
    let candidate = catalog
        .begin_derived_using(mount_id, request, Some(snapshot))
        .await
        .unwrap();
    let plan = snapshot
        .reader
        .prepare(&request.plan, &snapshot.input)
        .await
        .unwrap();
    Box::pin(catalog.complete_derived_using(
        mount_id,
        &candidate.binding,
        &plan,
        None,
        Some(snapshot),
    ))
    .await
    .unwrap()
}

async fn assert_matches_full(
    catalog: &CatalogStore,
    mount_id: &str,
    request: &DerivedMount,
    snapshot: &DerivedSnapshot<'_>,
    partial_root: Entry,
    compile_floor_ns: i64,
) -> Entry {
    let (partial_order, partial_tree) = snapshot_tree(
        catalog,
        mount_id,
        partial_root.occurrence_id,
        compile_floor_ns,
    )
    .await;
    let full_ref = complete_full_native(catalog, mount_id, request, snapshot).await;
    let full_root =
        generation::install_generation(catalog, full_ref, Some(partial_root.stamp())).await;
    let (full_order, full_tree) =
        snapshot_tree(catalog, mount_id, full_root.occurrence_id, compile_floor_ns).await;
    assert_eq!(
        partial_order, full_order,
        "display order diverged from full"
    );
    assert_eq!(
        partial_tree, full_tree,
        "partial refresh output diverged from full recompilation"
    );
    // Confirm semantic mtimes were genuinely captured and verified across both trees.
    assert!(
        partial_tree
            .values()
            .any(|row| row.semantic_mtime_ns.is_some()),
        "expected semantic directory mtimes in native tree"
    );
    full_root
}

async fn lookup_path(catalog: &CatalogStore, mount: &str, root: &Entry, path: &str) -> Entry {
    let mut current = root.clone();
    for component in path.split('/') {
        current = catalog
            .lookup(mount, current.occurrence_id, component)
            .await
            .unwrap();
    }
    current
}

async fn first_child(catalog: &CatalogStore, mount: &str, dir: &Entry) -> Entry {
    catalog
        .page(mount, dir.occurrence_id, "", 4)
        .await
        .unwrap()
        .entries
        .into_iter()
        .next()
        .expect("expected at least one child inside CoW-shared creator directory")
}

struct NativeHarness {
    _tmp: tempfile::TempDir,
    host: Arc<crate::TroveHost>,
    mount: Arc<weft_file_host::mount::MountHost>,
    catalog: CatalogStore,
    namespace: Arc<Namespace>,
    library: Library,
    space: ItemSpaceKey,
    mount_id: String,
    request: DerivedMount,
    root: Entry,
    scratch: std::path::PathBuf,
    alpha_work_id: String,
    gamma_work_id: String,
    compile_floor_ns: i64,
}

impl NativeHarness {
    async fn new() -> Self {
        Box::pin(Self::with_providers(native_providers())).await
    }

    async fn with_providers(providers: Vec<ProviderViewSpec>) -> Self {
        let compile_floor_ns = now_ns();
        let tmp = tempfile::tempdir().unwrap();
        let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
            .await
            .unwrap();
        let config = mount_tests::config(&host, tmp.path().join("unused")).await;
        let owner = host.files().owner();
        let library = Library::local(owner.clone(), &config.workspace_id);
        let space = library.space();
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        let scratch = tmp.path().join("scratch.bin");
        let (alpha_work_id, _) = Box::pin(publish_work_media(
            &library,
            &owner,
            &scratch,
            "alpha",
            "creator-a",
            "Creator A",
            "alpha-w1",
            "Solo Clip",
            "alpha-m1",
            "solo.mp4",
            "video",
            b"alpha-video-1",
            JULY_01,
        ))
        .await;
        Box::pin(publish_work_media(
            &library,
            &owner,
            &scratch,
            "alpha",
            "creator-a2",
            "Creator A2",
            "alpha-sibling-w1",
            "Sibling Clip",
            "alpha-sibling-m1",
            "sibling.mp4",
            "video",
            b"alpha-sibling-video",
            JULY_01,
        ))
        .await;
        Box::pin(publish_work_media(
            &library,
            &owner,
            &scratch,
            "beta",
            "creator-b",
            "Creator B",
            "beta-w1",
            "Control Gallery",
            "beta-m1",
            "page1.jpg",
            "image",
            b"beta-image-1",
            JULY_01,
        ))
        .await;
        Box::pin(publish_local_location_work(
            &library,
            &owner,
            &scratch,
            "Local Doc",
            "archive/notes",
            "readme.bin",
            b"local-doc-1",
            JULY_01,
        ))
        .await;
        let (gamma_work_id, _) = Box::pin(publish_work_media(
            &library,
            &owner,
            &scratch,
            "gamma",
            "creator-g",
            "Creator G",
            "gamma-w1",
            "Dynamic Item",
            "gamma-m1",
            "item.jpg",
            "image",
            b"gamma-image-1",
            JULY_01,
        ))
        .await;

        let def = presets::native_with_providers(&providers);
        let matching = presets::registry().unwrap().compile(&def.query).unwrap();
        let plan = ViewPlan::from_compiled(
            def,
            matching,
            &read::ViewReadState {
                space: space.clone(),
                version: (&library.state().await.unwrap()).into(),
            },
        )
        .unwrap();
        assert!(plan.has_partitioned_native(&plan.root));
        assert!(plan.is_partitioned(&plan.root));

        let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
        let encoded = mount_plan(&plan, &plan.root).unwrap();
        assert!(namespace.live_directories(&encoded));
        assert!(namespace.foreground_refresh(&encoded));

        let mut options = config.options();
        options.derived_namespace = Some(namespace.clone());
        let mount = host.files().initialize_mount(options).await.unwrap();
        let catalog = CatalogStore::open(&host.files().platform())
            .await
            .unwrap()
            .with_derived_namespace(Some(namespace.clone()));
        let mount_id = config.mount_id.clone();
        let request = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "native".into(),
            plan: encoded,
        };
        let prepared = Box::pin(mount.prepare_derived(request.clone()))
            .await
            .unwrap();
        let root = Box::pin(generation::install_generation(&catalog, prepared, None)).await;
        Self {
            _tmp: tmp,
            host,
            mount,
            catalog,
            namespace,
            library,
            space,
            mount_id,
            request,
            root,
            scratch,
            alpha_work_id,
            gamma_work_id,
            compile_floor_ns,
        }
    }

    async fn close(self) {
        self.mount.close().await.unwrap();
        self.host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_channel_same_day_additions_share_history_and_match_full() {
    let mut providers = native_providers();
    let beta = providers.iter_mut().find(|p| p.id == "beta").unwrap();
    beta.layout = NativeViewLayout::ChannelDateFlat;
    let mut h = Box::pin(NativeHarness::with_providers(providers)).await;
    let owner = h.host.files().owner();

    // The harness already has July 1. Install a second day before adding
    // nine distinct Works with colliding leaf names to that existing day.
    for batch in [0..1, 1..10] {
        let mut works = BTreeSet::new();
        let mut files = BTreeSet::new();
        for index in batch.clone() {
            let (work, file) = Box::pin(publish_work_media(
                &h.library,
                &owner,
                &h.scratch,
                "beta",
                "creator-b",
                "Creator B",
                &format!("episode-{index}"),
                "Episode",
                &format!("clip-{index}"),
                "episode.mp4",
                "video",
                format!("video-{index}").as_bytes(),
                JULY_02 + index,
            ))
            .await;
            let item = h.library.get(work.clone()).await.unwrap();
            assert_eq!(
                item.properties[TimeField::Published.property()].as_i64(),
                Some(JULY_02 + index)
            );
            assert!(works.insert(work));
            assert!(files.insert(file));
        }
        let history = lookup_path(
            &h.catalog,
            &h.mount_id,
            &h.root,
            "Beta/Creator B/2026-07-01",
        )
        .await;
        let old_file = first_child(&h.catalog, &h.mount_id, &history).await;
        let snapshot = h
            .namespace
            .pin(&h.request.plan, &h.space)
            .await
            .unwrap()
            .unwrap();
        let before = h.namespace.materialization_count();
        h.root = Box::pin(complete_partial_native(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &snapshot,
            h.root,
            &["beta"],
        ))
        .await;
        // Re-render provider siblings and the dirty leaf. The fixed root
        // and the additive channel calendar use their installed listings.
        assert_eq!(h.namespace.materialization_count() - before, 2);
        let history = lookup_path(
            &h.catalog,
            &h.mount_id,
            &h.root,
            "Beta/Creator B/2026-07-01",
        )
        .await;
        let file = first_child(&h.catalog, &h.mount_id, &history).await;
        assert_eq!(file.file_id, old_file.file_id);
        assert!(weft_mount_catalog::shared_occurrence_ordinal(file.occurrence_id).is_some());
        let channel = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
        let days = h
            .catalog
            .page(&h.mount_id, channel.occurrence_id, "", 16)
            .await
            .unwrap();
        assert_eq!(
            days.entries
                .iter()
                .map(|e| e.name.as_str())
                .collect::<Vec<_>>(),
            ["2026-07-02", "2026-07-01"]
        );
        let today = h
            .catalog
            .page(&h.mount_id, days.entries[0].occurrence_id, "", 16)
            .await
            .unwrap();
        assert_eq!(today.entries.len(), batch.end as usize);
        for file in today.entries {
            let attrs = h
                .catalog
                .attributes_native(&h.mount_id, file.occurrence_id, file.native_incarnation)
                .await
                .unwrap();
            assert_eq!(attrs.attributes.link_count, 1);
        }
        h.root = Box::pin(assert_matches_full(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &snapshot,
            h.root,
            h.compile_floor_ns,
        ))
        .await;
    }
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_incremental_refresh_additive_pinned_and_enrichment_matches_full() {
    Box::pin(exercise_native_additive_and_enrichment()).await;
}

async fn exercise_native_additive_and_enrichment() {
    let mut h = Box::pin(NativeHarness::new()).await;
    let owner = h.host.files().owner();

    // Verify semantic mtime_ns propagated to native provider directories and capture
    // CoW-shared control subtrees: sibling provider `Beta/Creator B` AND sibling
    // creator `Alpha/Creator A2` (plus its child entry) inside the SAME provider `Alpha`!
    let beta_creator_initial =
        lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    let alpha_sibling_initial =
        lookup_path(&h.catalog, &h.mount_id, &h.root, "Alpha/Creator A2").await;
    let alpha_sibling_child_initial =
        first_child(&h.catalog, &h.mount_id, &alpha_sibling_initial).await;
    let gamma_initial = lookup_path(&h.catalog, &h.mount_id, &h.root, "gamma").await;
    let gamma_attrs = h
        .catalog
        .attributes_native(
            &h.mount_id,
            gamma_initial.occurrence_id,
            gamma_initial.native_incarnation,
        )
        .await
        .unwrap();
    let expected_july_01_mtime =
        trove_core::library::views::date_layout::calendar_mtime_ns(DateGroupKey::Day {
            year: 2026,
            month: 7,
            day: 1,
        })
        .unwrap();
    assert_eq!(
        gamma_attrs.attributes.modify_time_ns,
        expected_july_01_mtime
    );

    // 1. Live additive ingestion into `alpha` and `local` while pinned.
    Box::pin(publish_work_media(
        &h.library,
        &owner,
        &h.scratch,
        "alpha",
        "creator-a",
        "Creator A",
        "alpha-w2",
        "Second Clip",
        "alpha-m2",
        "second.mp4",
        "video",
        b"alpha-video-2",
        JULY_02,
    ))
    .await;
    Box::pin(publish_local_location_work(
        &h.library,
        &owner,
        &h.scratch,
        "Local Photo",
        "archive/photos",
        "shot.bin",
        b"local-photo-2",
        JULY_02,
    ))
    .await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    // Commit another Work AFTER pinning to prove snapshot isolation.
    Box::pin(publish_work_media(
        &h.library,
        &owner,
        &h.scratch,
        "gamma",
        "creator-g",
        "Creator G",
        "gamma-w2",
        "Post-Pin Work",
        "gamma-m2",
        "post.jpg",
        "image",
        b"gamma-post-pin",
        JULY_02,
    ))
    .await;

    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha", "local"],
    ))
    .await;
    // Untouched sibling provider `Beta/Creator B` AND untouched sibling creator
    // `Alpha/Creator A2` (same provider `Alpha`!) were both CoW-shared in O(1).
    let beta_creator_after_add =
        lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    assert_eq!(beta_creator_after_add.file_id, beta_creator_initial.file_id);
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(beta_creator_after_add.occurrence_id)
            .is_some()
    );
    assert_eq!(
        beta_creator_after_add.native_incarnation,
        beta_creator_after_add.occurrence_id.0
    );
    assert_ne!(
        beta_creator_after_add.native_incarnation,
        beta_creator_initial.native_incarnation
    );
    let alpha_sibling_after_add =
        lookup_path(&h.catalog, &h.mount_id, &h.root, "Alpha/Creator A2").await;
    assert_eq!(
        alpha_sibling_after_add.file_id,
        alpha_sibling_initial.file_id
    );
    // `Alpha` was re-listed, while `Alpha/Creator A2`'s entire child slab was
    // CoW-shared in O(1), preserving the exact file_id & native_incarnation
    // of every entry inside `Alpha/Creator A2/` without recompiling it!
    let alpha_sibling_child_after_add =
        first_child(&h.catalog, &h.mount_id, &alpha_sibling_after_add).await;
    assert_eq!(
        alpha_sibling_child_after_add.file_id,
        alpha_sibling_child_initial.file_id
    );
    assert_eq!(
        alpha_sibling_child_after_add.native_incarnation,
        alpha_sibling_child_initial.native_incarnation
    );
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // Catch up the post-pin `gamma` work via partial refresh (only `gamma` dirty!).
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["gamma"],
    ))
    .await;
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // 2. Non-view enrichment (`trove:ext`, `trove:summary`, `trove:work_body`) -> Unchanged!
    h.library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(h.alpha_work_id.clone()),
                    key: EXT_PROPERTY.into(),
                    value: Some(serde_json::json!({ "likes": 42 })),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(h.alpha_work_id.clone()),
                    key: SUMMARY_PROPERTY.into(),
                    value: Some("Slow-batch enriched summary".into()),
                },
                ItemMutation::Create {
                    temp_id: "body".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_BODY_TYPE.into()],
                    title: "Solo Clip body".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "body-edge".into(),
                    parent: ItemRef::Id(h.alpha_work_id.clone()),
                    child: ItemRef::Temp("body".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let prev = current_binding(&h.catalog, &h.mount_id).await;
    let unchanged = snapshot
        .reader
        .plan_refresh(&prev, &snapshot.input)
        .await
        .unwrap();
    assert!(
        matches!(unchanged, DerivedRefresh::Unchanged(_)),
        "expected Unchanged for ext/summary/work_body enrichment, got {unchanged:?}"
    );
    drop(snapshot);

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_incremental_refresh_hybrid_rename_and_visibility_matches_full() {
    Box::pin(exercise_native_hybrid_rename_and_visibility()).await;
}

async fn exercise_native_hybrid_rename_and_visibility() {
    let mut h = Box::pin(NativeHarness::new()).await;
    let owner = h.host.files().owner();

    // 1. CreatorMediaHybrid: initially Creator A has ONLY a flat video and NO `other/` folder.
    let (_, initial_tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert!(
        !initial_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator A/other")),
        "pure-video hybrid creator must omit empty `other/` folder: {initial_tree:?}"
    );
    assert!(
        initial_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator A/")
                && !p.contains("/other")
                && p.ends_with(".mp4")),
        "expected flat video directly under Alpha/Creator A/: {initial_tree:?}"
    );

    // Adding an image to `Solo Clip` creates `Alpha/Creator A/other/<pub> Solo Clip/still.jpg`
    // while keeping the flat `.mp4` directly under `Alpha/Creator A/` with zero duplication!
    let (_, still_file_id) = Box::pin(publish_work_media(
        &h.library,
        &owner,
        &h.scratch,
        "alpha",
        "creator-a",
        "Creator A",
        "alpha-w1",
        "Solo Clip",
        "alpha-m1-img",
        "still.jpg",
        "image",
        b"alpha-still-image",
        JULY_01,
    ))
    .await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let beta_creator_before = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha"],
    ))
    .await;
    let beta_creator_after = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    assert_eq!(beta_creator_after.file_id, beta_creator_before.file_id);
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(beta_creator_after.occurrence_id).is_some()
    );
    assert_eq!(
        beta_creator_after.native_incarnation,
        beta_creator_after.occurrence_id.0
    );
    assert_ne!(
        beta_creator_after.native_incarnation,
        beta_creator_before.native_incarnation
    );
    let (_, hybrid_tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert!(
        hybrid_tree.keys().any(|p| p.starts_with("Alpha/Creator A/")
            && !p.contains("/other")
            && p.ends_with(".mp4")),
        "flat video must remain directly under Alpha/Creator A/ in {hybrid_tree:?}"
    );
    assert!(
        hybrid_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator A/other/")
                && p.contains("Solo Clip")
                && p.ends_with("/still.jpg")),
        "expected still.jpg inside Alpha/Creator A/other/<work>/ in {hybrid_tree:?}"
    );
    assert!(
        !hybrid_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator A/other/") && p.ends_with(".mp4")),
        "video must not duplicate inside Alpha/Creator A/other/ in {hybrid_tree:?}"
    );
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // 1b. Deleting the added image artifact/file removes the now-empty `other/` folder cleanly
    // while keeping the flat `.mp4` intact and CoW-sharing Beta/Creator B!
    let still_artifact_id = h
        .library
        .query(
            ItemQuery {
                scope: trove_core::library::ItemQueryScope::Parents {
                    child: still_file_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    h.library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Delete {
                    item: ItemRef::Id(still_artifact_id),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(still_file_id),
                },
            ],
        )
        .await
        .unwrap();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let beta_creator_before_rm =
        lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha"],
    ))
    .await;
    let beta_creator_after_rm =
        lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    assert_eq!(
        beta_creator_after_rm.file_id,
        beta_creator_before_rm.file_id
    );
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(beta_creator_after_rm.occurrence_id)
            .is_some()
    );
    assert_eq!(
        beta_creator_after_rm.native_incarnation,
        beta_creator_after_rm.occurrence_id.0
    );
    assert_ne!(
        beta_creator_after_rm.native_incarnation,
        beta_creator_before_rm.native_incarnation
    );
    let (_, after_rm_tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert!(
        !after_rm_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator A/other")),
        "emptied `other/` folder must disappear after deleting its last image: {after_rm_tree:?}"
    );
    assert!(
        after_rm_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator A/")
                && !p.contains("/other")
                && p.ends_with(".mp4")),
        "flat video must remain directly under Alpha/Creator A/: {after_rm_tree:?}"
    );
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // 2. Existing Work title edit in unregistered provider `gamma` -> Partial refresh (only `gamma`)!
    h.library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(h.gamma_work_id.clone()),
                title: "Renamed Dynamic Item".into(),
            }],
        )
        .await
        .unwrap();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["gamma"],
    ))
    .await;
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // 3. Managed delete & restore via `Management` authority -> Partial refresh (only `alpha`)!
    use trove_management::{
        api::{
            PublicationFile, RestoreMemberRequest, TrashMember, TrashMemberRequest, TrashOrigin,
        },
        recently_deleted::TrashScope,
    };
    let alpha_artifacts = h
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: h.alpha_work_id.clone(),
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    let target_artifact = alpha_artifacts.entries[0].item.id.clone();
    let bindings = h
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: target_artifact.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap();
    let binding_edge_id = bindings.entries[0].edge.as_ref().unwrap().id.clone();
    let file_item = &bindings.entries[0].item;
    let file_bytes = file_item.file.as_ref().unwrap();
    let scope = TrashScope::library_owner(&h.space.workspace_id).unwrap();
    let management = h.host.management();
    let receipt = management
        .delete_member(
            &scope,
            TrashMemberRequest {
                workspace_id: h.space.workspace_id.clone(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id: h.alpha_work_id.clone(),
                    artifact_id: target_artifact,
                    binding_id: binding_edge_id,
                    file_id: file_item.id.clone(),
                    file: Some(PublicationFile {
                        hash: file_bytes.hash.clone(),
                        size: file_bytes.size,
                        media_type: file_bytes.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: h.space.clone(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "date_type:video".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    name: file_item.title.clone(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha"],
    ))
    .await;
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: receipt.key,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha"],
    ))
    .await;
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    h.close().await;
}

async fn assert_native_full_fallback(
    namespace: &Namespace,
    catalog: &CatalogStore,
    mount_id: &str,
    space: &ItemSpaceKey,
    request: &DerivedMount,
    root: weft_mount_catalog::Entry,
) -> weft_mount_catalog::Entry {
    let snapshot = namespace.pin(&request.plan, space).await.unwrap().unwrap();
    let prev = current_binding(catalog, mount_id).await;
    let decision = snapshot
        .reader
        .plan_refresh(&prev, &snapshot.input)
        .await
        .unwrap();
    assert!(matches!(decision, DerivedRefresh::Full(_)));
    let full = Box::pin(complete_full_native(catalog, mount_id, request, &snapshot)).await;
    let updated = Box::pin(generation::install_generation(
        catalog,
        full,
        Some(root.stamp()),
    ))
    .await;
    drop(snapshot);
    updated
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_refresh_falls_back_to_full_on_unprovable_cross_provider_or_overflow_changes() {
    Box::pin(exercise_native_full_fallbacks()).await;
}

async fn exercise_native_full_fallbacks() {
    let tmp = tempfile::tempdir().unwrap();
    let host = crate::TroveHost::initialize(mount_tests::library(&tmp.path().join("library")))
        .await
        .unwrap();
    let config = mount_tests::config(&host, tmp.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    let space = library.space();
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();

    let scratch = tmp.path().join("scratch.bin");
    let (work_a, _) = Box::pin(publish_work_media(
        &library,
        &owner,
        &scratch,
        "alpha",
        "creator-a",
        "Creator A",
        "w-move",
        "Movable Work",
        "m-move",
        "move.mp4",
        "video",
        b"move-video",
        JULY_01,
    ))
    .await;
    let (work_del, _) = Box::pin(publish_work_media(
        &library,
        &owner,
        &scratch,
        "beta",
        "creator-b",
        "Creator B",
        "w-del",
        "Deletable Work",
        "m-del",
        "del.jpg",
        "image",
        b"del-image",
        JULY_01,
    ))
    .await;

    let providers = native_providers();
    let def = presets::native_with_providers(&providers);
    let matching = presets::registry().unwrap().compile(&def.query).unwrap();
    let plan = ViewPlan::from_compiled(
        def,
        matching,
        &read::ViewReadState {
            space: space.clone(),
            version: (&library.state().await.unwrap()).into(),
        },
    )
    .unwrap();
    let namespace = Arc::new(Namespace::for_mount(owner.clone(), host.management(), None));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace.clone()));
    let mount_id = &config.mount_id;
    let request = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: mount_plan(&plan, &plan.root).unwrap(),
    };
    let mut root = Box::pin(generation::install_generation(
        &catalog,
        mount.prepare_derived(request.clone()).await.unwrap(),
        None,
    ))
    .await;

    // A missing previous generation must not be substituted with another
    // generation of the same view, even at exactly the same input head.
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(work_a),
                key: SOURCE_PROVIDER.into(),
                value: Some("beta".into()),
            }],
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let mut absent = current_binding(&catalog, mount_id).await;
    absent.generation_id = id();
    assert!(matches!(
        snapshot
            .reader
            .plan_refresh(&absent, &snapshot.input)
            .await
            .unwrap(),
        DerivedRefresh::Full(_)
    ));
    root = Box::pin(complete_partial_native(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        root,
        &["alpha", "beta"],
    ))
    .await;
    let (_, tree) = Box::pin(snapshot_tree(
        &catalog,
        mount_id,
        root.occurrence_id,
        now_ns(),
    ))
    .await;
    assert!(!tree.keys().any(|key| key.starts_with("Alpha/Creator A")));
    assert!(
        tree.keys()
            .any(|key| key.starts_with("Beta/Creator A/") && key.ends_with(".mp4"))
    );
    drop(snapshot);

    // Creator rename (`SetTitle` on Author) stays partitioned to the affected
    // creator subtree (`beta` ancestor + creator subtree) while CoW-sharing
    // sibling creators under the same provider!
    let compile_floor_ns = now_ns();
    let authors = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: trove_core::library::ItemFilter {
                    types: vec![AUTHOR_TYPE.into()],
                    properties: vec![],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    let author_a = authors
        .entries
        .iter()
        .find(|e| e.item.title == "Creator A")
        .expect("Creator A author")
        .item
        .id
        .clone();
    let beta_creator_b_before = lookup_path(&catalog, mount_id, &root, "Beta/Creator B").await;
    let beta_creator_b_child_before = first_child(&catalog, mount_id, &beta_creator_b_before).await;
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(author_a),
                title: "Creator A Renamed".into(),
            }],
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    root = Box::pin(complete_partial_native(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        root,
        &["beta"],
    ))
    .await;
    let beta_creator_b_after = lookup_path(&catalog, mount_id, &root, "Beta/Creator B").await;
    assert_eq!(beta_creator_b_after.file_id, beta_creator_b_before.file_id);
    let beta_creator_b_child_after = first_child(&catalog, mount_id, &beta_creator_b_after).await;
    assert_eq!(
        beta_creator_b_child_after.file_id,
        beta_creator_b_child_before.file_id
    );
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(beta_creator_b_child_after.occurrence_id)
            .is_some()
    );
    assert_eq!(
        beta_creator_b_child_after.native_incarnation,
        beta_creator_b_child_after.occurrence_id.0
    );
    assert_ne!(
        beta_creator_b_child_after.native_incarnation,
        beta_creator_b_child_before.native_incarnation
    );
    root = Box::pin(assert_matches_full(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        root,
        compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // Hard-deleting the last Work of `Creator B` stays partitioned to `beta` / `Creator B`,
    // cleanly removing the now-empty creator bucket while CoW-sharing `Creator A Renamed`!
    let creator_a_before_del =
        lookup_path(&catalog, mount_id, &root, "Beta/Creator A Renamed").await;
    let creator_a_child_before_del = first_child(&catalog, mount_id, &creator_a_before_del).await;
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(work_del),
            }],
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    root = Box::pin(complete_partial_native(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        root,
        &["beta"],
    ))
    .await;
    let creator_a_after_del =
        lookup_path(&catalog, mount_id, &root, "Beta/Creator A Renamed").await;
    assert_eq!(creator_a_after_del.file_id, creator_a_before_del.file_id);
    let creator_a_child_after_del = first_child(&catalog, mount_id, &creator_a_after_del).await;
    assert_eq!(
        creator_a_child_after_del.file_id,
        creator_a_child_before_del.file_id
    );
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(creator_a_child_after_del.occurrence_id)
            .is_some()
    );
    assert_eq!(
        creator_a_child_after_del.native_incarnation,
        creator_a_child_after_del.occurrence_id.0
    );
    assert_ne!(
        creator_a_child_after_del.native_incarnation,
        creator_a_child_before_del.native_incarnation
    );
    assert!(
        catalog
            .lookup(
                mount_id,
                lookup_path(&catalog, mount_id, &root, "Beta")
                    .await
                    .occurrence_id,
                "Creator B"
            )
            .await
            .is_err(),
        "empty creator bucket must be removed after deleting its last work"
    );
    root = Box::pin(assert_matches_full(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        root,
        compile_floor_ns,
    ))
    .await;
    drop(snapshot);

    // A complete multi-page commit of unconnected items is provably irrelevant.
    let bulk: Vec<_> = (0..260)
        .map(|i| ItemMutation::Create {
            temp_id: format!("bulk-{i}"),
            kind: ItemContentKind::Metadata,
            types: vec![],
            title: format!("bulk-{i}"),
            properties: Default::default(),
            file: None,
        })
        .collect();
    let created = library.apply(id(), None, bulk).await.unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let previous = current_binding(&catalog, mount_id).await;
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + 1
    );
    assert!(matches!(
        snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap(),
        DerivedRefresh::Unchanged(_)
    ));
    drop(snapshot);

    // One owner's path set cannot fit in a page. Even an unrelated property
    // must force Full if its commit cannot produce a complete summary.
    let paths = (0..300)
        .map(|i| (format!("field{i}"), serde_json::json!(i)))
        .collect();
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(created.created_items["bulk-0"].clone()),
                key: EXT_PROPERTY.into(),
                value: Some(serde_json::Value::Object(paths)),
            }],
        )
        .await
        .unwrap();
    let _root = Box::pin(assert_native_full_fallback(
        &namespace, &catalog, mount_id, &space, &request, root,
    ))
    .await;

    mount.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn native_add_work_for_prolific_author_stays_partial_and_rename_fails_closed() {
    let harness = NativeHarness::new().await;
    let NativeHarness {
        _tmp,
        host,
        mount,
        catalog,
        namespace,
        library,
        space,
        mount_id,
        request,
        root,
        ..
    } = harness;
    let mount_id = mount_id.as_str();

    // Create ONE existing author with 270 (> MAX_CHANGE_SUMMARY_IDS = 256) existing Works.
    let author_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "prolific".into(),
                kind: ItemContentKind::Metadata,
                types: vec![
                    trove_core::library::catalog::CATALOG_TYPE.into(),
                    AUTHOR_TYPE.into(),
                ],
                title: "Prolific Channel".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items
        .remove("prolific")
        .unwrap();

    for batch in 0..9usize {
        let mut mutations = Vec::new();
        for idx in 0..30usize {
            let n = batch * 30 + idx;
            let work_temp = format!("w-{n}");
            let mut work_props = ItemProperties::default();
            work_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("beta"));
            mutations.push(ItemMutation::Create {
                temp_id: work_temp.clone(),
                kind: ItemContentKind::Metadata,
                types: vec![
                    trove_core::library::catalog::CATALOG_TYPE.into(),
                    WORK_TYPE.into(),
                ],
                title: format!("Work {n:04}"),
                properties: work_props,
                file: None,
            });
            let mut edge_props = ItemProperties::default();
            edge_props.insert(
                trove_core::library::catalog::ROLE_PROPERTY.into(),
                serde_json::json!("creator"),
            );
            mutations.push(ItemMutation::Link {
                temp_id: id(),
                parent: ItemRef::Id(author_id.clone()),
                child: ItemRef::Temp(work_temp),
                relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                types: vec![],
                name: String::new(),
                order: ItemOrderTarget::End,
                properties: edge_props,
            });
        }
        library.apply(id(), None, mutations).await.unwrap();
    }

    // Bring current generation up to the 270-work baseline.
    let _root = {
        let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
        let next = Box::pin(complete_full_native(
            &catalog, mount_id, &request, &snapshot,
        ))
        .await;
        Box::pin(generation::install_generation(
            &catalog,
            next,
            Some(root.stamp()),
        ))
        .await
    };

    // 1. Adding 1 new Work linked to this 270-work author MUST plan Partial
    // (never expanding all 270 existing works of the untouched edge endpoint!).
    let mut new_work_props = ItemProperties::default();
    new_work_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("beta"));
    let mut edge_props = ItemProperties::default();
    edge_props.insert(
        trove_core::library::catalog::ROLE_PROPERTY.into(),
        serde_json::json!("creator"),
    );
    let new_work_applied = library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "new-work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![
                        trove_core::library::catalog::CATALOG_TYPE.into(),
                        WORK_TYPE.into(),
                    ],
                    title: "Work 0270".into(),
                    properties: new_work_props,
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "new-authored".into(),
                    parent: ItemRef::Id(author_id.clone()),
                    child: ItemRef::Temp("new-work".into()),
                    relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: edge_props,
                },
            ],
        )
        .await
        .unwrap();
    let new_authored_edge = new_work_applied.created_edges["new-authored"].clone();

    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let previous = current_binding(&catalog, mount_id).await;
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Partial { .. }),
        "adding a work to a >256-work author must plan Partial, got {refresh:?}"
    );
    drop(snapshot);

    // 1b. Reparenting an existing `trove:authored` edge (`MoveEdge`) to another
    // author without caller-supplied old_ownership MUST fail closed to Full so the
    // previous creator subtree is never left stale.
    let author_b = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "author-b".into(),
                kind: ItemContentKind::Metadata,
                types: vec![
                    trove_core::library::catalog::CATALOG_TYPE.into(),
                    AUTHOR_TYPE.into(),
                ],
                title: "Second Channel".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items
        .remove("author-b")
        .unwrap();
    let _root = {
        let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
        let next = Box::pin(complete_full_native(
            &catalog, mount_id, &request, &snapshot,
        ))
        .await;
        Box::pin(generation::install_generation(
            &catalog,
            next,
            Some(_root.stamp()),
        ))
        .await
    };
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::MoveEdge {
                edge_id: new_authored_edge,
                parent: ItemRef::Id(author_b),
                order: ItemOrderTarget::End,
            }],
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let previous = current_binding(&catalog, mount_id).await;
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Full(_)),
        "moving an existing authored edge without old_ownership must fail closed to Full, got {refresh:?}"
    );
    drop(snapshot);

    // 2. Renaming the 270-work author MUST still expand candidate_authors and safely
    // fail closed to Full because outgoing authored edges exceed MAX_CHANGE_SUMMARY_IDS.
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(author_id),
                title: "Prolific Channel Renamed".into(),
            }],
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let previous = current_binding(&catalog, mount_id).await;
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Full(_)),
        "renaming a >256-work author must safely fail closed to Full, got {refresh:?}"
    );
    drop(snapshot);

    mount.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_assigning_first_creator_to_unowned_hybrid_work_evicts_provider_other_entry() {
    Box::pin(exercise_unowned_hybrid_assign_first_creator()).await;
}

async fn seed_unowned_hybrid_image_work(
    library: &Library,
    owner: &weft_core::service::Owner,
    scratch: &Path,
    work_title: &str,
    filename: &str,
    bytes: &[u8],
) -> String {
    let (file_id, _) =
        import_file_item(library, owner, scratch, filename, "image/jpeg", bytes).await;
    let work_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("alpha".into()),
            key: format!("orphan-{filename}"),
        }),
        ..Default::default()
    })
    .unwrap();
    let art_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("alpha".into()),
            key: format!("orphan-art-{filename}"),
        }),
        media: Some(MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: Some(1),
        }),
        ..Default::default()
    })
    .unwrap();
    let rep_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some("alpha".into()),
            key: format!("orphan-rep-{filename}"),
        }),
        media: Some(MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: Some(1),
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(filename.into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    let created = library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![
                        trove_core::library::catalog::CATALOG_TYPE.into(),
                        WORK_TYPE.into(),
                    ],
                    title: work_title.into(),
                    properties: work_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![
                        trove_core::library::catalog::CATALOG_TYPE.into(),
                        ARTIFACT_TYPE.into(),
                    ],
                    title: filename.into(),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("art".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("art".into()),
                    child: ItemRef::Id(file_id),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: rep_props,
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    created.created_items["work"].clone()
}

async fn exercise_unowned_hybrid_assign_first_creator() {
    let mut h = Box::pin(NativeHarness::new()).await;
    let owner = h.host.files().owner();

    // Seed TWO unowned non-video works in `alpha` (`CreatorMediaHybrid`), so BOTH live
    // inside provider-level `Alpha/other/<pub> <title>/`.
    let orphan_1 = Box::pin(seed_unowned_hybrid_image_work(
        &h.library,
        &owner,
        &h.scratch,
        "Orphan Alpha One",
        "orphan1.jpg",
        b"orphan-1-bytes",
    ))
    .await;
    let _orphan_2 = Box::pin(seed_unowned_hybrid_image_work(
        &h.library,
        &owner,
        &h.scratch,
        "Orphan Alpha Two",
        "orphan2.jpg",
        b"orphan-2-bytes",
    ))
    .await;

    // Bring derived catalog up to date with both unowned works present under `Alpha/other/`.
    {
        let snapshot = h
            .namespace
            .pin(&h.request.plan, &h.space)
            .await
            .unwrap()
            .unwrap();
        h.root = Box::pin(complete_partial_native(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &snapshot,
            h.root,
            &["alpha"],
        ))
        .await;
        drop(snapshot);
    }
    let (_, before_tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert!(
        before_tree
            .keys()
            .any(|p| p.starts_with("Alpha/other/Orphan Alpha One/")),
        "expected Orphan Alpha One under provider-level Alpha/other/: {before_tree:?}"
    );
    assert!(
        before_tree
            .keys()
            .any(|p| p.starts_with("Alpha/other/Orphan Alpha Two/")),
        "expected Orphan Alpha Two under provider-level Alpha/other/: {before_tree:?}"
    );

    // Assign a first creator (`Creator First`) to `Orphan Alpha One` while `Orphan Alpha Two`
    // keeps provider-level `Alpha/other/` visible!
    h.library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "creator-first".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![
                        trove_core::library::catalog::CATALOG_TYPE.into(),
                        AUTHOR_TYPE.into(),
                    ],
                    title: "Creator First".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "authored-first".into(),
                    parent: ItemRef::Temp("creator-first".into()),
                    child: ItemRef::Id(orphan_1),
                    relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(
                        trove_core::library::catalog::ROLE_PROPERTY.into(),
                        serde_json::json!("creator"),
                    )]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let beta_creator_before = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha"],
    ))
    .await;
    let beta_creator_after = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    assert_eq!(beta_creator_after.file_id, beta_creator_before.file_id);
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(beta_creator_after.occurrence_id).is_some()
    );
    assert_eq!(
        beta_creator_after.native_incarnation,
        beta_creator_after.occurrence_id.0
    );
    assert_ne!(
        beta_creator_after.native_incarnation,
        beta_creator_before.native_incarnation
    );

    let (_, after_tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert!(
        after_tree
            .keys()
            .any(|p| p.starts_with("Alpha/Creator First/other/Orphan Alpha One/")),
        "assigned work must appear under Alpha/Creator First/other/: {after_tree:?}"
    );
    assert!(
        !after_tree
            .keys()
            .any(|p| p.starts_with("Alpha/other/Orphan Alpha One")),
        "assigned work must be evicted from provider-level Alpha/other/ with zero stale duplicate: {after_tree:?}"
    );
    assert!(
        after_tree
            .keys()
            .any(|p| p.starts_with("Alpha/other/Orphan Alpha Two/")),
        "remaining unowned work must stay visible under Alpha/other/: {after_tree:?}"
    );

    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_moves_shared_work_between_providers_and_creators_without_stale_copies() {
    Box::pin(exercise_shared_provider_move()).await;
}

async fn exercise_shared_provider_move() {
    let mut h = Box::pin(NativeHarness::new()).await;
    // The old creator must survive with one other Work. A root-only
    // refresh would leave the moved file in this still-visible directory.
    Box::pin(publish_work_media(
        &h.library,
        &h.host.files().owner(),
        &h.scratch,
        "alpha",
        "creator-a",
        "Creator A",
        "another",
        "Another Clip",
        "second",
        "second.mp4",
        "video",
        b"second-video",
        JULY_01,
    ))
    .await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha"],
    ))
    .await;
    drop(snapshot);

    h.library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(h.gamma_work_id.clone()),
                title: "Renamed".into(),
            }],
        )
        .await
        .unwrap();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["gamma"],
    ))
    .await;
    drop(snapshot);
    let old = lookup_path(&h.catalog, &h.mount_id, &h.root, "Alpha/Creator A").await;
    assert!(weft_mount_catalog::shared_occurrence_ordinal(old.occurrence_id).is_some());
    let sibling = lookup_path(&h.catalog, &h.mount_id, &h.root, "Alpha/Creator A2").await;
    let sibling_file = first_child(&h.catalog, &h.mount_id, &sibling).await;
    let author = h
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: h.alpha_work_id.clone(),
                    relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap();
    let edge_id = author.entries[0].edge.as_ref().unwrap().id.clone();
    h.library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(h.alpha_work_id.clone()),
                    key: SOURCE_PROVIDER.into(),
                    value: Some("beta".into()),
                },
                ItemMutation::Create {
                    temp_id: "new-creator".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "New Creator".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::MoveEdge {
                    edge_id,
                    parent: ItemRef::Temp("new-creator".into()),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["alpha", "beta"],
    ))
    .await;
    let sibling = lookup_path(&h.catalog, &h.mount_id, &h.root, "Alpha/Creator A2").await;
    let shared = first_child(&h.catalog, &h.mount_id, &sibling).await;
    assert_eq!(shared.file_id, sibling_file.file_id);
    assert!(weft_mount_catalog::shared_occurrence_ordinal(shared.occurrence_id).is_some());
    let other = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(
            first_child(&h.catalog, &h.mount_id, &other)
                .await
                .occurrence_id
        )
        .is_some()
    );
    let unrelated = lookup_path(&h.catalog, &h.mount_id, &h.root, "gamma").await;
    assert!(
        weft_mount_catalog::shared_occurrence_ordinal(
            first_child(&h.catalog, &h.mount_id, &unrelated)
                .await
                .occurrence_id
        )
        .is_some()
    );
    let (_, tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert_eq!(
        tree.keys()
            .filter(|p| p.starts_with("Alpha/Creator A/") && p.ends_with(".mp4"))
            .count(),
        1
    );
    assert_eq!(
        tree.keys()
            .filter(|p| p.starts_with("Beta/New Creator/") && p.ends_with(".mp4"))
            .count(),
        1
    );
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "large native directory work regression"]
async fn native_channel_partial_with_paged_history_matches_full() {
    use trove_core::library::catalog::{AUTHORED_RELATION, ROLE_PROPERTY};
    let mut providers = native_providers();
    providers[1].layout = NativeViewLayout::ChannelDateFlat;
    let mut h = Box::pin(NativeHarness::with_providers(providers)).await;
    let owner = h.host.files().owner();
    let channel = h
        .library
        .catalog()
        .lookup(
            Some(AUTHOR_TYPE.into()),
            ExternalId {
                namespace: "beta".into(),
                value: "creator-b".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let authors = h
        .library
        .apply(
            id(),
            None,
            (0..15)
                .map(|i| ItemMutation::Create {
                    temp_id: format!("author-{i}"),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Sibling".into(),
                    properties: Default::default(),
                    file: None,
                })
                .collect(),
        )
        .await
        .unwrap()
        .created_items;
    // Cross both the aggregate assertion probe budget and the 128-day page boundary.
    for batch in 0..25 {
        let mut mutations = Vec::new();
        for n in batch * 32..(batch + 1) * 32 {
            let work = format!("work-{n}");
            let (author, days) = if n < 130 {
                (&channel, n + 1)
            } else {
                (&authors[&format!("author-{}", n % 15)], 0)
            };
            mutations.push(ItemMutation::Create {
                temp_id: work.clone(),
                kind: ItemContentKind::Metadata,
                types: vec![WORK_TYPE.into()],
                title: work.clone(),
                properties: [
                    (SOURCE_PROVIDER.into(), "beta".into()),
                    (
                        TimeField::Published.property().into(),
                        (JULY_01 - days * DAY_MS).into(),
                    ),
                ]
                .into(),
                file: None,
            });
            mutations.push(ItemMutation::Link {
                temp_id: id(),
                parent: ItemRef::Id(author.clone()),
                child: ItemRef::Temp(work),
                relation: AUTHORED_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: [(ROLE_PROPERTY.into(), "creator".into())].into(),
                order: ItemOrderTarget::End,
            });
        }
        h.library.apply(id(), None, mutations).await.unwrap();
    }
    {
        let snapshot = h
            .namespace
            .pin(&h.request.plan, &h.space)
            .await
            .unwrap()
            .unwrap();
        let next = Box::pin(complete_full_native(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &snapshot,
        ))
        .await;
        h.root = Box::pin(generation::install_generation(
            &h.catalog,
            next,
            Some(h.root.stamp()),
        ))
        .await;
    }
    let (work, file) = Box::pin(publish_work_media(
        &h.library,
        &owner,
        &h.scratch,
        "beta",
        "creator-b",
        "Creator B",
        "new-work",
        "New",
        "new-clip",
        "new.mp4",
        "video",
        b"new",
        JULY_02,
    ))
    .await;
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let before = h.namespace.materialization_count();
    let start = std::time::Instant::now();
    h.root = Box::pin(complete_partial_native(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        &["beta"],
    ))
    .await;
    let materializations = h.namespace.materialization_count() - before;
    eprintln!(
        "native partial 800 historical Works, 16 channels, 1 new day: {:?}, {materializations} materializations",
        start.elapsed()
    );
    assert_eq!(materializations, 2);
    let channel = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    let page = h
        .catalog
        .page(&h.mount_id, channel.occurrence_id, "", 128)
        .await
        .unwrap();
    assert_eq!(page.entries[0].name, "2026-07-02");
    assert!(page.has_more);
    let tail = h
        .catalog
        .page(&h.mount_id, channel.occurrence_id, &page.through, 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len() + tail.entries.len(), 132);
    assert!(!tail.has_more);
    h.root = Box::pin(assert_matches_full(
        &h.catalog,
        &h.mount_id,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);
    Box::pin(stable_day::paged_resync(&mut h, &work, &file)).await;
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_channel_refresh_keeps_unknown_last_and_drops_vacated_days() {
    use trove_core::library::catalog::{AUTHORED_RELATION, ROLE_PROPERTY};
    let mut providers = native_providers();
    providers[1].layout = NativeViewLayout::ChannelDateFlat;
    let mut h = Box::pin(NativeHarness::with_providers(providers)).await;
    let owner = h.host.files().owner();
    let author = h
        .library
        .catalog()
        .lookup(
            Some(AUTHOR_TYPE.into()),
            ExternalId {
                namespace: "beta".into(),
                value: "creator-b".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    h.library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "undated".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Undated".into(),
                    properties: [(SOURCE_PROVIDER.into(), "beta".into())].into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: id(),
                    parent: ItemRef::Id(author),
                    child: ItemRef::Temp("undated".into()),
                    relation: AUTHORED_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: [(ROLE_PROPERTY.into(), "creator".into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let channel = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta/Creator B").await;
    let mut moved = String::new();
    for round in 0..3 {
        if round == 1 {
            // Add days on both sides of the current one, plus a same-name sibling.
            for (label, author, day) in [
                ("future", "creator-b", 2),
                ("past", "creator-b", -1),
                ("sibling", "creator-b2", 1),
            ] {
                let (work, _) = Box::pin(publish_work_media(
                    &h.library,
                    &owner,
                    &h.scratch,
                    "beta",
                    author,
                    "Creator B",
                    label,
                    label,
                    label,
                    "episode.mp4",
                    "video",
                    label.as_bytes(),
                    JULY_01 + day * DAY_MS,
                ))
                .await;
                if label == "future" {
                    moved = work;
                }
            }
        } else if round == 2 {
            // One new day must not retain a vacated date from the same change window.
            h.library
                .apply(
                    id(),
                    None,
                    vec![ItemMutation::SetProperty {
                        item: ItemRef::Id(moved.clone()),
                        key: TimeField::Published.property().into(),
                        value: Some(JULY_02.into()),
                    }],
                )
                .await
                .unwrap();
            Box::pin(publish_work_media(
                &h.library,
                &owner,
                &h.scratch,
                "beta",
                "creator-b",
                "Creator B",
                "older",
                "Older",
                "older",
                "episode.mp4",
                "video",
                b"older",
                JULY_01 - 2 * DAY_MS,
            ))
            .await;
        }
        let snapshot = h
            .namespace
            .pin(&h.request.plan, &h.space)
            .await
            .unwrap()
            .unwrap();
        h.root = Box::pin(complete_partial_native(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &snapshot,
            h.root,
            &["beta"],
        ))
        .await;
        let provider = lookup_path(&h.catalog, &h.mount_id, &h.root, "Beta").await;
        let groups = h
            .catalog
            .page(&h.mount_id, provider.occurrence_id, "", 16)
            .await
            .unwrap()
            .entries;
        assert_eq!(groups.len(), if round == 0 { 1 } else { 2 });
        let current = groups
            .iter()
            .find(|group| group.file_id == channel.file_id)
            .unwrap();
        let days = h
            .catalog
            .page(&h.mount_id, current.occurrence_id, "", 16)
            .await
            .unwrap();
        let expected: &[&str] = match round {
            0 => &["2026-07-01", "unknown-date"],
            1 => &["2026-07-03", "2026-07-01", "2026-06-30", "unknown-date"],
            _ => &[
                "2026-07-02",
                "2026-07-01",
                "2026-06-30",
                "2026-06-29",
                "unknown-date",
            ],
        };
        assert_eq!(
            days.entries
                .iter()
                .map(|entry| entry.name.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        h.root = Box::pin(assert_matches_full(
            &h.catalog,
            &h.mount_id,
            &h.request,
            &snapshot,
            h.root,
            h.compile_floor_ns,
        ))
        .await;
    }
    h.close().await;
}
