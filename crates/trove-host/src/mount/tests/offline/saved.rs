//! Compile real product definitions and exercise persisted directory entries across reopen.
use super::{ROOTS, config, id, library, peer};
use crate::{TroveHost, mount::derived};
use std::{collections::BTreeSet, net::TcpListener, sync::Arc};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemPredicate, ItemQueryOrder, ItemQueryScope,
    ItemRef, ItemSortDirection, Library,
    catalog::facts::{
        SOURCE_DIR_COMPONENTS, SOURCE_KEY, SOURCE_PROVIDER, SOURCE_REL_PATH, TimeField,
    },
    views::{
        names::{NameTemplate, NameToken},
        presets, *,
    },
};
use weft_mount_catalog::{
    CatalogStore, DerivedMount, Entry, EntryKind, EntryStamp, GenerationExecution,
    GenerationRootRef, GenerationStep, GenerationSwitch, OccurrenceId, PublicationCallback,
};

fn levels(name: &str) -> &'static [(&'static str, &'static str)] {
    match name {
        "imported-file" => &[(SOURCE_REL_PATH, "imported-files")],
        "stash" => &[(SOURCE_PROVIDER, "Stash"), (SOURCE_KEY, "data")],
        _ => &[],
    }
}

// Drive the public catalog callback protocol in an isolated database. Native syscall and
// FSKit delivery have separate contracts; this fixture owns no mounted volume.
async fn install(
    catalog: &CatalogStore,
    next: GenerationRootRef,
    expected: Option<EntryStamp>,
) -> Entry {
    let mount = &next.mount_id;
    let operation = id();
    let publication = catalog
        .prepare_generation_switch(&GenerationSwitch {
            operation_id: operation.clone(),
            next: next.clone(),
            expected,
        })
        .await
        .unwrap();
    let stage = catalog.staging(mount, &operation).await.unwrap().unwrap();
    let temp = &stage.temporary;
    let (source, destination_parent, destination_name) =
        if let Some(previous) = &publication.previous {
            (previous, temp.parent, temp.name.clone())
        } else {
            catalog
                .publication_callback(
                    mount,
                    &operation,
                    &PublicationCallback::Create {
                        parent: temp.parent,
                        name: temp.name.clone(),
                        kind: EntryKind::Directory,
                        link_target: None,
                    },
                )
                .await
                .unwrap();
            (temp, next.parent, next.name.clone())
        };
    let rename = PublicationCallback::Rename {
        file_id: source.file_id,
        native_incarnation: source.native_incarnation,
        source_parent: source.parent,
        source_name: source.name.clone(),
        destination_parent,
        destination_name,
        over_file_id: None,
        over_native_incarnation: None,
    };
    let session = id();
    catalog
        .generation_issued(
            mount,
            &operation,
            &GenerationStep {
                session_id: session.clone(),
                step: 2,
                callback: rename.clone(),
            },
        )
        .await
        .unwrap();
    catalog
        .publication_callback(mount, &operation, &rename)
        .await
        .unwrap();
    catalog
        .generation_executed(
            mount,
            &operation,
            &GenerationExecution {
                session_id: session.clone(),
                step: 2,
                syscall_started_ns: 1,
                syscall_returned_ns: 3,
                callbacks_drained_ns: 4,
            },
        )
        .await
        .unwrap();
    let step = if let Some(previous) = publication.previous {
        catalog
            .publication_callback(
                mount,
                &operation,
                &PublicationCallback::Remove {
                    file_id: previous.file_id,
                    native_incarnation: previous.native_incarnation,
                    parent: temp.parent,
                    name: temp.name.clone(),
                },
            )
            .await
            .unwrap();
        3
    } else {
        2
    };
    catalog
        .settle_generation(mount, &operation, &session, step)
        .await
        .unwrap();
    catalog
        .lookup(mount, next.parent, &next.name)
        .await
        .unwrap()
}

// One canonical File belongs to two indexed groups. A second File with the same
// title only shares its first group, giving the two occurrences different names.
fn aliases() -> Node {
    Node {
        id: "components".into(),
        operation: Operation::Group {
            key: Grouping::Property {
                source: DateSourceSelector::Unit,
                path: vec![SOURCE_DIR_COMPONENTS.into()],
            },
            direction: ItemSortDirection::Asc,
            next: Box::new(Node {
                id: "alias-files".into(),
                operation: Operation::Members {
                    name: NameTemplate {
                        tokens: vec![NameToken::Title],
                        separator: " ".into(),
                    },
                    open: MemberOpen::File,
                },
            }),
        },
    }
}

async fn prepare(
    library: &Library,
    mount: &weft_file_host::mount::MountHost,
    catalog: &CatalogStore,
) -> String {
    library.catalog().initialize().await.unwrap();
    let views = library.view_store();
    views.initialize().await.unwrap();
    let receipt = library
        .apply(
            id(),
            None,
            [
                ("alpha", "alpha", "a1", vec!["first"]),
                ("beta", "beta", "b2", vec![]),
                ("collision", "alpha", "c3", vec!["first"]),
            ]
            .into_iter()
            .map(|(slot, title, hash, groups)| ItemMutation::Create {
                temp_id: slot.into(),
                title: title.into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                properties: [
                    (SOURCE_REL_PATH.into(), "imported-files".into()),
                    (SOURCE_PROVIDER.into(), "Stash /".into()),
                    (SOURCE_KEY.into(), "data".into()),
                    (SOURCE_DIR_COMPONENTS.into(), serde_json::json!(groups)),
                ]
                .into(),
                file: Some(ItemFile {
                    hash: hash.repeat(32),
                    size: 1,
                    media_type: "text/plain".into(),
                }),
            })
            .collect(),
        )
        .await
        .unwrap();
    let mut duplicates = [
        receipt.created_items["alpha"].clone(),
        receipt.created_items["collision"].clone(),
    ];
    duplicates.sort();
    // Readable-name buckets rank Item identities in UUID order. The second
    // File gets the ordinal in the first directory and its base name in the other.
    let [collision, alpha] = duplicates;
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(alpha.clone()),
                key: SOURCE_DIR_COMPONENTS.into(),
                value: Some(serde_json::json!(["first", "second"])),
            }],
        )
        .await
        .unwrap();
    let query = QueryRef {
        id: "offline-files".into(),
        version: 1,
    };
    let alias_query = QueryRef {
        id: "offline-aliases".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(
        [
            (&query, &receipt.created_items["beta"]),
            (&alias_query, &collision),
        ]
        .into_iter()
        .map(|(identity, other)| QuerySpec {
            identity: identity.clone(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Ids {
                ids: vec![alpha.clone(), other.clone()],
            }
            .into(),
            result_unit: ResultUnit::Artifact,
        })
        .collect(),
    )
    .unwrap();
    let mut selections = Vec::new();
    for name in ROOTS.into_iter().chain(["aliases"]) {
        let query = if name == "aliases" {
            &alias_query
        } else {
            &query
        };
        let matching = registry.compile(query).unwrap();
        let mut tree = Node {
            id: "files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        };
        if name == "aliases" {
            tree = aliases();
        }
        for &(field, _) in levels(name).iter().rev() {
            tree = Node {
                id: field.into(),
                operation: Operation::Group {
                    key: Grouping::Property {
                        source: DateSourceSelector::Unit,
                        path: vec![field.into()],
                    },
                    direction: ItemSortDirection::Asc,
                    next: Box::new(tree),
                },
            };
        }
        let definition = ViewDefinition {
            identity: ViewRef {
                id: format!("fixture-{name}"),
                version: 1,
            },
            query: query.clone(),
            unit: DateUnitSelector::Identity,
            dates: DatePolicy {
                fields: vec![presets::field(
                    TimeField::Published,
                    DateSourceSelector::Unit,
                )],
                reduce: DateSourceReduce::Earliest,
                group_tz: DateTimeZone::Fixed { seconds: 0 },
            },
            minimum_date: None,
            order: vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            providers: Vec::new(),
            tree,
        };
        let stored = views
            .create(
                id(),
                None,
                ViewSpec::for_mount(name, definition, matching, Vec::new(), true),
                true,
            )
            .await
            .unwrap();
        let item = &stored.created_items[CREATED_VIEW];
        let plan = views.open_mount(item.clone()).await.unwrap();
        let mut directory = plan.root.clone();
        for &(_, component) in levels(name) {
            let found = views
                .lookup_mount(
                    item.clone(),
                    ViewLookupRequest {
                        view: plan.definition.identity.clone(),
                        generation: plan.generation.clone(),
                        directory,
                        name: component.into(),
                    },
                )
                .await
                .unwrap()
                .entry
                .unwrap();
            let ViewTarget::Directory { key } = found.target else {
                panic!("expected {component} directory")
            };
            directory = key;
        }
        selections.push(DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: name.into(),
            plan: derived::mount_plan(&plan, &directory).unwrap(),
        });
    }
    for selection in selections {
        let next = mount.prepare_derived(selection).await.unwrap();
        install(catalog, next, None).await;
    }
    alpha
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn six_view_roots_and_selected_subdirectories_page_after_offline_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("library");
    let endpoint = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    endpoint.set_nonblocking(true).unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])
        .unwrap()
        .cert
        .pem();
    let host = TroveHost::initialize(library(&data)).await.unwrap();
    let mut config = config(&host, temp.path().join("unused")).await;
    let initial_peer = peer(&endpoint, &cert);
    config.remote = Some(crate::mount::RemoteVolume::read_only(initial_peer.clone()));
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(derived::Namespace::new(host.files().owner())));
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    let alpha = prepare(
        &Library::local(host.files().owner(), config.workspace_id.clone()),
        &mount,
        &catalog,
    )
    .await;
    drop(catalog);
    host.close().await.unwrap();
    initial_peer.close().await;
    drop(mount);
    drop(host);

    let read_peer = peer(&endpoint, &cert);
    config.remote = Some(crate::mount::RemoteVolume::read_only(read_peer.clone()));
    let host = TroveHost::open(library(&data)).await.unwrap();
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(derived::Namespace::new(host.files().owner())));
    let mount = host.files().open_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    let library = Library::local(host.files().owner(), config.workspace_id.clone());
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(alpha.clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    let rows = catalog.derived_generations(&config.mount_id).await.unwrap();
    let names: BTreeSet<_> = rows.iter().map(|row| row.name.as_str()).collect();
    assert_eq!(names, ROOTS.into_iter().chain(["aliases"]).collect());
    for name in ROOTS {
        let root = catalog
            .lookup(&config.mount_id, OccurrenceId::ROOT, name)
            .await
            .unwrap();
        let first = catalog
            .page(&config.mount_id, root.occurrence_id, "", 1)
            .await
            .unwrap();
        assert!(first.has_more && !first.through.is_empty());
        assert_eq!(first.entries.len(), 1);
        assert_eq!(first.entries[0].name, "alpha");
        let second = catalog
            .page(&config.mount_id, root.occurrence_id, &first.through, 1)
            .await
            .unwrap();
        assert!(!second.has_more);
        assert_eq!(second.entries.len(), 1);
        assert_eq!(second.entries[0].name, "beta");
    }
    let old = catalog
        .lookup(&config.mount_id, OccurrenceId::ROOT, "aliases")
        .await
        .unwrap();
    let activation = old.occurrence_id.0.to_string();
    let aliases = rows.into_iter().find(|row| row.name == "aliases").unwrap();
    let next = mount
        .prepare_derived(DerivedMount {
            boundary_id: aliases.boundary_id,
            parent: aliases.parent,
            name: aliases.name,
            plan: aliases.binding.plan,
        })
        .await
        .unwrap();
    let latest = install(&catalog, next, Some(old.stamp())).await;
    assert_ne!(latest.occurrence_id, old.occurrence_id);
    let mut previous = Vec::new();
    for label in ["first", "second"] {
        let parent = catalog
            .lookup_with_generation(
                &config.mount_id,
                old.occurrence_id,
                label,
                Some(&activation),
            )
            .await
            .unwrap();
        let old_page = catalog
            .page_with_generation(
                &config.mount_id,
                parent.occurrence_id,
                "",
                8,
                Some(&activation),
            )
            .await
            .unwrap();
        assert!(!old_page.has_more);
        let entry = old_page
            .entries
            .into_iter()
            .find(|row| row.canonical_item_id == alpha)
            .unwrap();
        assert_eq!(
            catalog
                .lookup_with_generation(
                    &config.mount_id,
                    parent.occurrence_id,
                    &entry.name,
                    Some(&activation)
                )
                .await
                .unwrap(),
            entry
        );
        let snapshot = catalog
            .attributes_native(
                &config.mount_id,
                entry.occurrence_id,
                entry.native_incarnation,
            )
            .await
            .unwrap();
        assert_eq!(snapshot.attributes.link_count, 2);
        let new_parent = catalog
            .lookup(&config.mount_id, latest.occurrence_id, label)
            .await
            .unwrap();
        let current = catalog
            .lookup(&config.mount_id, new_parent.occurrence_id, "changed")
            .await
            .unwrap();
        assert_eq!(current.file_id, entry.file_id);
        previous.push(entry);
    }
    assert_ne!(previous[0].occurrence_id, previous[1].occurrence_id);
    assert_eq!(previous[0].name, "alpha (2)");
    assert_eq!(previous[1].name, "alpha");
    assert_eq!(previous[0].file_id, previous[1].file_id);
    assert_eq!(
        previous[0].native_incarnation,
        previous[1].native_incarnation
    );
    assert_eq!(previous[0].file, previous[1].file);
    host.close().await.unwrap();
    read_peer.close().await;
    assert_eq!(
        endpoint.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
