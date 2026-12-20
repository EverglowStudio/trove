use super::*;
use crate::mount::tests as mount_tests;
use std::{collections::BTreeMap, path::Path};
use trove_core::library::{
    ItemFilter, ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemScalar,
    catalog::{
        facts::TimeField,
        projection::{PublicationMetadata, PublishedFile},
    },
};
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};
use weft_mount_catalog::{CatalogStore, DerivedPhase, DerivedReuse, Entry, GenerationRootRef};

mod paged;
mod relevance;

const JULY_01: i64 = 1_782_835_200_000;
const DAY_MS: i64 = 86_400_000;
const JULY_02: i64 = JULY_01 + DAY_MS;
const OTHER_SNAPSHOT: &str = "stash:snapshot";

fn mounted_name(name: &str) -> String {
    format!("fixture. {name}")
}

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn publish(
    library: &Library,
    owner: &Owner,
    input: &Path,
    name: &str,
    bytes: &[u8],
    time: i64,
) -> String {
    Box::pin(async move {
        std::fs::write(input, bytes).unwrap();
        let manifest = owner.files().unwrap().import_file(input).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: if name.ends_with(".jpg") {
                "image/jpeg"
            } else {
                "video/mp4"
            }
            .into(),
        };
        let metadata = PublicationMetadata::from_file("fixture", name, name, &file, None);
        let file_ext_key = trove_core::library::catalog::identity::file_external_id(
            &metadata.member_external_id("fixture").unwrap(),
            metadata.variant_key(),
        )
        .unwrap()
        .key()
        .unwrap();
        let mut file_properties = trove_core::library::ItemProperties::default();
        file_properties.insert(
            trove_core::library::catalog::EXTERNAL_ID_PROPERTY.into(),
            file_ext_key.into(),
        );
        let item_id = library
            .apply(
                id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "body".into(),
                    kind: ItemContentKind::File,
                    types: vec![
                        trove_core::library::catalog::CATALOG_TYPE.into(),
                        trove_core::library::catalog::FILE_TYPE.into(),
                    ],
                    title: name.into(),
                    properties: file_properties,
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items
            .remove("body")
            .unwrap();
        library
            .catalog()
            .project_metadata(
                "fixture",
                PublishedFile {
                    item_id: &item_id,
                    file: Some(&file),
                    first_published_at_ms: Some(time),
                    ..Default::default()
                },
                &metadata,
            )
            .await
            .unwrap();
        item_id
    })
    .await
}

async fn initialize_snapshot_filter(library: &Library) {
    let mut schema = SchemaSet::new("test:daily_date_filter");
    schema.property(
        OTHER_SNAPSHOT,
        ItemSchemaValueType::String,
        ItemSchemaCardinality::One,
        true,
    );
    library
        .apply(
            "test:daily_date_filter".into(),
            None,
            schema.mutations().unwrap(),
        )
        .await
        .unwrap();
}

fn daily_definition() -> (ViewDefinition, CompiledQuery) {
    let mut definition = presets::date_type_with_providers(&[ProviderViewSpec {
        id: "fixture".into(),
        label: String::new(),
        short_code: None,
        layout: NativeViewLayout::FlatWorks,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: Some(500),
    }]);
    definition.identity.id = "daily-date-view".into();
    definition.query.id = "daily-artifacts".into();
    let query = presets::date_type_query(
        definition.query.clone(),
        ItemPredicate::Not {
            predicate: Box::new(ItemPredicate::from(ItemFilter {
                types: Vec::new(),
                properties: vec![ItemPropertyFilter {
                    path: vec![OTHER_SNAPSHOT.into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String("other-catalog".into()),
                }],
            })),
        },
    )
    .unwrap();
    let matching = QueryRegistry::new(vec![query])
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    (definition, matching)
}

async fn set_import_time(library: &Library, file: &str, instant: i64) {
    let owners = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    relation: presets::FILE_RELATION.into(),
                    child: file.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(owners.entries.len(), 1);
    let artifact = &owners.entries[0].item.id;
    library
        .apply(
            id(),
            None,
            [TimeField::FirstImport, TimeField::LatestImport]
                .into_iter()
                .map(|field| ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact.clone()),
                    key: field.property().into(),
                    value: Some(instant.into()),
                })
                .collect(),
        )
        .await
        .unwrap();
}

async fn all_files(
    catalog: &CatalogStore,
    mount: &str,
    root: OccurrenceId,
) -> BTreeMap<String, ItemFile> {
    let mut pending = vec![(String::new(), root)];
    let mut files = BTreeMap::new();
    while let Some((path, parent)) = pending.pop() {
        let mut after = String::new();
        loop {
            let page = catalog.page(mount, parent, &after, 16).await.unwrap();
            for child in page.entries {
                let name = format!("{path}{}", child.name);
                if let Some(file) = child.file {
                    assert!(files.insert(name, file).is_none());
                } else {
                    pending.push((format!("{name}/"), child.occurrence_id));
                }
            }
            if !page.has_more {
                break;
            }
            after = page.through;
        }
    }
    files
}

async fn assert_body(owner: &Owner, files: &BTreeMap<String, ItemFile>, name: &str, bytes: &[u8]) {
    let path = format!("2026-07-02/{}", mounted_name(name));
    let file = files
        .get(&path)
        .unwrap_or_else(|| panic!("missing {path} in {files:?}"));
    let cas = owner.files().unwrap();
    let ready = cas.ready_path(&file.hash).await.unwrap();
    assert_eq!(std::fs::read(ready).unwrap(), bytes);
}

#[cfg(target_os = "macos")]
async fn assert_mounted_body(
    mount: &weft_file_host::mount::MountHost,
    session: &weft_mount_bridge::MountSession,
    root: &weft_mount_bridge::Snapshot,
    name: &str,
    bytes: &[u8],
) {
    use weft_mount_bridge::{self as wire, MountService};
    let target = |item: &wire::Snapshot| wire::ItemRequest {
        session: session.clone(),
        item: item.entry.identity(),
        native_incarnation: item.native_incarnation,
    };
    let leaf_name = mounted_name(name);
    let mut chain = vec![root.clone()];
    for component in ["date-type", "2026-07-02", leaf_name.as_str()] {
        let item = mount
            .lookup(wire::LookupRequest {
                target: target(chain.last().unwrap()),
                name: component.into(),
            })
            .await
            .unwrap();
        chain.push(item);
    }
    let opened = mount
        .open(wire::OpenRequest {
            target: target(chain.last().unwrap()),
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    let handle = wire::HandleRequest {
        session: session.clone(),
        handle_id: opened.handle_id,
    };
    let loaded = mount
        .read(wire::ReadRequest {
            handle: handle.clone(),
            offset: 0,
            length: 128,
        })
        .await
        .unwrap();
    assert_eq!(loaded.data, bytes);
    MountService::close(mount, handle).await.unwrap();
    for entry in chain.into_iter().skip(1).rev() {
        mount
            .reclaim(wire::ReclaimRequest {
                target: target(&entry),
                retain_id: entry.retain_id.unwrap(),
            })
            .await
            .unwrap();
    }
}

async fn current(catalog: &CatalogStore, mount_id: &str) -> DerivedBinding {
    catalog
        .derived_generations(mount_id)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.phase == DerivedPhase::Current)
        .unwrap()
        .binding
}

async fn complete_partial(
    catalog: &CatalogStore,
    mount_id: &str,
    request: &DerivedMount,
    snapshot: &DerivedSnapshot<'_>,
    old: Entry,
    expected_days: &[DateGroupKey],
    append_days: bool,
) -> Entry {
    Box::pin(async move {
        let previous = current(catalog, mount_id).await;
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
            panic!(
                "the member change should refresh {expected_days:?}, calendar merge {append_days}"
            );
        };
        assert_eq!(dirty_directories.len(), 1 + expected_days.len());
        assert!(dirty_directories.contains(&request.plan.root.key));
        assert!(dirty_subtrees.is_empty(), "video changes must reuse other");
        assert_eq!(
            root_append.as_ref().map(|append| append.entries.len()),
            append_days.then_some(expected_days.len())
        );
        for raw in &dirty_directories {
            if raw == &request.plan.root.key {
                continue;
            }
            let dirty_day: DirectoryKey = decode(raw, MAX_DERIVED_KEY_BYTES).unwrap();
            assert_eq!(dirty_day.groups.len(), 1);
            let GroupValue::Date { key } = dirty_day.groups[0].value else {
                panic!("a date partition requires a calendar key")
            };
            assert!(expected_days.contains(&key));
        }
        let candidate = catalog
            .begin_derived_using(mount_id, request, Some(snapshot))
            .await
            .unwrap();
        let next = catalog
            .complete_derived_using(
                mount_id,
                &candidate.binding,
                &plan,
                Some(DerivedReuse {
                    previous: &previous,
                    dirty_directories: &dirty_directories,
                    dirty_subtrees: &dirty_subtrees,
                    root_append: root_append.as_ref(),
                }),
                Some(snapshot),
            )
            .await
            .unwrap();
        generation::install_generation(catalog, next, Some(old.stamp())).await
    })
    .await
}

async fn complete_full(
    catalog: &CatalogStore,
    mount_id: &str,
    request: &DerivedMount,
    snapshot: &DerivedSnapshot<'_>,
) -> (DerivedBinding, CatalogResult<GenerationRootRef>) {
    Box::pin(async move {
        let candidate = catalog
            .begin_derived_using(mount_id, request, Some(snapshot))
            .await
            .unwrap();
        let plan = snapshot
            .reader
            .prepare(&request.plan, &snapshot.input)
            .await
            .unwrap();
        let result = catalog
            .complete_derived_using(mount_id, &candidate.binding, &plan, None, Some(snapshot))
            .await;
        (candidate.binding, result)
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_members_publish_pinned_days_while_the_library_keeps_committing() {
    // Keep the checked query executor on a separate frame under the test runner.
    Box::pin(pinned_import_days()).await;
}

async fn pinned_import_days() {
    let directory = tempfile::tempdir().unwrap();
    let host =
        crate::TroveHost::initialize(mount_tests::library(&directory.path().join("library")))
            .await
            .unwrap();
    let config = mount_tests::config(&host, directory.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    let space = library.space();
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    initialize_snapshot_filter(&library).await;
    let input = directory.path().join("publication");
    publish(&library, &owner, &input, "old.mp4", b"old bytes", JULY_01).await;
    let (definition, matching) = daily_definition();
    let plan = ViewPlan::from_compiled(
        definition,
        matching,
        &read::ViewReadState {
            space: space.clone(),
            version: (&library.state().await.unwrap()).into(),
        },
    )
    .unwrap();
    assert!(plan.is_partitioned(&plan.root));
    let namespace = Arc::new(Namespace::new(owner.clone()));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace.clone()));
    let request = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: mount_plan(&plan, &plan.root).unwrap(),
    };
    let mount_id = &config.mount_id;
    let old = generation::install_generation(
        &catalog,
        mount.prepare_derived(request.clone()).await.unwrap(),
        None,
    )
    .await;
    let initial_files = all_files(&catalog, mount_id, old.occurrence_id).await;
    assert_eq!(initial_files.len(), 1);
    #[cfg(target_os = "macos")]
    let info = {
        use weft_mount_bridge::MountService;
        mount
            .bootstrap(weft_mount_bridge::BootstrapRequest {
                mount_id: mount_id.clone(),
                process: weft_file_host::mount::extension_process_identity(
                    std::process::id(),
                    id(),
                )
                .unwrap(),
            })
            .await
            .unwrap()
    };

    let a = publish(&library, &owner, &input, "a.mp4", b"publication A", JULY_02).await;
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let raw_b = JULY_02 + DAY_MS;
    let b = publish(&library, &owner, &input, "b.mp4", b"publication B", raw_b).await;
    let day = DateGroupKey::Day {
        year: 2026,
        month: 7,
        day: 2,
    };
    let first = complete_partial(&catalog, mount_id, &request, &snapshot, old, &[day], true).await;
    let actual = all_files(&catalog, mount_id, first.occurrence_id).await;
    assert_eq!(actual.len(), 2);
    assert_body(&owner, &actual, "a.mp4", b"publication A").await;
    #[cfg(target_os = "macos")]
    assert_mounted_body(&mount, &info.session, &info.root, "a.mp4", b"publication A").await;
    drop(snapshot);

    set_import_time(&library, &b, JULY_02).await;
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "unrelated".into(),
                title: "unrelated".into(),
                kind: ItemContentKind::Metadata,
                types: vec![],
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let second =
        complete_partial(&catalog, mount_id, &request, &snapshot, first, &[day], true).await;
    let actual = all_files(&catalog, mount_id, second.occurrence_id).await;
    assert_eq!(actual.len(), 3);
    assert_body(&owner, &actual, "a.mp4", b"publication A").await;
    assert_body(&owner, &actual, "b.mp4", b"publication B").await;
    #[cfg(target_os = "macos")]
    assert_mounted_body(&mount, &info.session, &info.root, "b.mp4", b"publication B").await;
    drop(snapshot);

    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let (_, full) = complete_full(&catalog, mount_id, &request, &snapshot).await;
    let full = generation::install_generation(&catalog, full.unwrap(), Some(second.stamp())).await;
    assert_eq!(
        all_files(&catalog, mount_id, full.occurrence_id).await,
        actual
    );
    drop(snapshot);

    publish(&library, &owner, &input, "c.mp4", b"publication C", JULY_02).await;
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(a),
            }],
        )
        .await
        .unwrap();
    let (stale, result) = complete_full(&catalog, mount_id, &request, &snapshot).await;
    assert!(matches!(result, Err(CatalogError::StaleDirectory)));
    drop(snapshot);
    catalog
        .release_derived(mount_id, &stale.generation_id)
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let (_, next) = complete_full(&catalog, mount_id, &request, &snapshot).await;
    let latest = generation::install_generation(&catalog, next.unwrap(), Some(full.stamp())).await;
    let files = all_files(&catalog, mount_id, latest.occurrence_id).await;
    assert_eq!(files.len(), 3);
    assert!(!files.contains_key("2026-07-02/fixture. a.mp4"));
    assert_body(&owner, &files, "b.mp4", b"publication B").await;
    assert_body(&owner, &files, "c.mp4", b"publication C").await;
    drop(snapshot);

    let b_version = &files["2026-07-02/fixture. b.mp4"];
    library
        .catalog()
        .project_metadata(
            "fixture",
            PublishedFile {
                item_id: &b,
                file: Some(b_version),
                first_published_at_ms: Some(raw_b),
                reimported_at_ms: Some(raw_b + DAY_MS),
                ..Default::default()
            },
            &PublicationMetadata::from_file("fixture", "b.mp4", "b.mp4", b_version, None),
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let before_move = current(&catalog, mount_id).await;
    assert!(matches!(
        snapshot
            .reader
            .plan_refresh(&before_move, &snapshot.input)
            .await
            .unwrap(),
        DerivedRefresh::Full(_)
    ));
    let (_, moved) = complete_full(&catalog, mount_id, &request, &snapshot).await;
    let moved =
        generation::install_generation(&catalog, moved.unwrap(), Some(latest.stamp())).await;
    let after_move = all_files(&catalog, mount_id, moved.occurrence_id).await;
    assert_eq!(after_move.len(), 3);
    assert!(!after_move.contains_key("2026-07-02/fixture. b.mp4"));
    assert_eq!(&after_move["2026-07-04/fixture. b.mp4"], b_version);
    assert_body(&owner, &after_move, "c.mp4", b"publication C").await;
    drop(snapshot);
    #[cfg(target_os = "macos")]
    {
        use weft_mount_bridge::MountService;
        mount.detach(info.session).await.unwrap();
    }
    mount.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_member_and_reused_work_refresh_only_affected_dates() {
    Box::pin(retained_day()).await;
}

async fn retained_day() {
    use trove_core::library::catalog::EXTERNAL_ID_PROPERTY;
    use trove_management::{
        api::{RecentlyDeletedPage, RestoreMemberRequest},
        recently_deleted::TrashScope,
    };

    let directory = tempfile::tempdir().unwrap();
    let host =
        crate::TroveHost::initialize(mount_tests::library(&directory.path().join("library")))
            .await
            .unwrap();
    let config = mount_tests::config(&host, directory.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    let space = library.space();
    library.catalog().initialize().await.unwrap();
    let input = directory.path().join("publication");
    publish(
        &library,
        &owner,
        &input,
        "control.mp4",
        b"control body",
        JULY_01,
    )
    .await;
    let member = publish(
        &library,
        &owner,
        &input,
        "selected.mp4",
        b"selected body",
        JULY_02,
    )
    .await;
    set_import_time(&library, &member, JULY_02 + DAY_MS).await;

    let views = library.view_store();
    views.initialize().await.unwrap();
    let definition = presets::date_type();
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount("date-type", definition, matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = views.open_mount(view_id).await.unwrap();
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
        name: "date-type".into(),
        plan: mount_plan(&plan, &plan.root).unwrap(),
    };
    let old = generation::install_generation(
        &catalog,
        mount.prepare_derived(request.clone()).await.unwrap(),
        None,
    )
    .await;
    let files = all_files(&catalog, mount_id, old.occurrence_id).await;
    assert_eq!(files.len(), 2);
    let day = catalog
        .lookup(mount_id, old.occurrence_id, "2026-07-03")
        .await
        .unwrap();
    let first = catalog
        .page(mount_id, day.occurrence_id, "", 1)
        .await
        .unwrap();
    assert_eq!(first.entries[0].name, "other");
    assert!(first.has_more);
    assert!(
        catalog
            .page(mount_id, first.entries[0].occurrence_id, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(matches!(
        catalog.lookup(mount_id, day.occurrence_id, "video").await,
        Err(CatalogError::NotFound)
    ));
    let original = catalog
        .lookup(mount_id, day.occurrence_id, "fixture. selected.mp4")
        .await
        .unwrap();
    let selected = catalog
        .selected_derived_file(mount_id, original.stamp())
        .await
        .unwrap()
        .unwrap();
    namespace.remove_file(&id(), &selected).await.unwrap();

    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let expected = DateGroupKey::Day {
        year: 2026,
        month: 7,
        day: 3,
    };
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "concurrent".into(),
                title: "Concurrent item".into(),
                kind: ItemContentKind::Metadata,
                types: vec![],
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let after_delete = complete_partial(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        old,
        &[expected],
        false,
    )
    .await;
    assert!(matches!(
        catalog
            .lookup(mount_id, after_delete.occurrence_id, "2026-07-03")
            .await,
        Err(CatalogError::NotFound)
    ));
    let remaining = all_files(&catalog, mount_id, after_delete.occurrence_id).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(
        remaining["2026-07-01/fixture. control.mp4"],
        files["2026-07-01/fixture. control.mp4"]
    );
    drop(snapshot);

    let scope = TrashScope::library_owner(&config.workspace_id).unwrap();
    let management = host.management();
    let removed = management
        .list_recently_deleted(
            &scope,
            RecentlyDeletedPage {
                workspace_id: config.workspace_id.clone(),
                limit: 16,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let receipt = removed.entries[0].deletion.as_option().unwrap();
    management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: receipt.key.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let restored = complete_partial(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        after_delete,
        &[expected],
        true,
    )
    .await;
    assert_eq!(
        all_files(&catalog, mount_id, restored.occurrence_id).await,
        files
    );
    let day = catalog
        .lookup(mount_id, restored.occurrence_id, "2026-07-03")
        .await
        .unwrap();
    let restored_file = catalog
        .lookup(mount_id, day.occurrence_id, &original.name)
        .await
        .unwrap();
    assert_eq!(restored_file.file_id, original.file_id);
    drop(snapshot);

    let EntryIdentity::Representation { work, .. } =
        decode::<EntryIdentity>(&selected.member_key, MAX_DERIVED_KEY_BYTES).unwrap()
    else {
        panic!("expected original Work and Artifact")
    };
    let work = library.get(work).await.unwrap();
    let (source, work_key): (&str, &str) =
        serde_json::from_str(work.properties[EXTERNAL_ID_PROPERTY].as_str().unwrap()).unwrap();
    let public = serde_json::json!({
        "author": { "external_id": { "namespace": "fixture", "value": "fixture-author" } },
        "work": { "external_id": { "namespace": source, "value": work_key }, "title": "Edited Work" },
        "media": {
            "external_id": { "namespace": "fixture", "value": "another-member" },
            "name": "new member.mp4", "kind": "video",
        },
    });
    let metadata = PublicationMetadata::parse(&serde_json::to_vec(&public).unwrap()).unwrap();
    let member2 = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "body2".into(),
                kind: ItemContentKind::File,
                types: vec![trove_core::library::catalog::FILE_TYPE.into()],
                title: "new member.mp4".into(),
                properties: Default::default(),
                file: restored_file.file.clone(),
            }],
        )
        .await
        .unwrap()
        .created_items
        .remove("body2")
        .unwrap();
    let _ = member;
    library
        .catalog()
        .project_metadata(
            "fixture",
            PublishedFile {
                item_id: &member2,
                file: restored_file.file.as_ref(),
                first_published_at_ms: Some(JULY_02 + 2 * DAY_MS),
                ..Default::default()
            },
            &metadata,
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let new_day = DateGroupKey::Day {
        year: 2026,
        month: 7,
        day: 4,
    };
    let with_member = complete_partial(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        restored,
        &[expected, new_day],
        true,
    )
    .await;
    let additional = all_files(&catalog, mount_id, with_member.occurrence_id).await;
    assert_eq!(additional.len(), 3);
    assert_eq!(
        &additional["2026-07-04/fixture. Edited Work.mp4"],
        restored_file.file.as_ref().unwrap()
    );
    let (_, full) = complete_full(&catalog, mount_id, &request, &snapshot).await;
    let full =
        generation::install_generation(&catalog, full.unwrap(), Some(with_member.stamp())).await;
    assert_eq!(
        all_files(&catalog, mount_id, full.occurrence_id).await,
        additional
    );
    drop(snapshot);
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
