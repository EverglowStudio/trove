//! Prepared saved boundaries exercise the retained directory executor without a native publication.
use super::{ROOTS, config, id, library, peer};
use crate::{TroveHost, mount::derived};
use std::{collections::BTreeSet, net::TcpListener, sync::Arc};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemPredicate, ItemQueryOrder, ItemQueryScope,
    ItemSortDirection, Library,
    catalog::facts::{SOURCE_KEY, SOURCE_PROVIDER, SOURCE_REL_PATH, TimeField},
    views::{
        names::{NameTemplate, NameToken},
        presets,
        saved::CREATED_VIEW,
        *,
    },
};
use weft_mount_catalog::{CatalogStore, DerivedMount, DerivedNamespace, OccurrenceId};

fn levels(name: &str) -> &'static [(&'static str, &'static str)] {
    match name {
        "imported-file" => &[(SOURCE_REL_PATH, "imported-files")],
        "stash" => &[(SOURCE_PROVIDER, "Stash %2F"), (SOURCE_KEY, "data")],
        _ => &[],
    }
}

async fn prepare(library: &Library, mount: &weft_file_host::mount::MountHost) {
    library.catalog().initialize().await.unwrap();
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let receipt = library
        .apply(
            id(),
            None,
            [("alpha", "a1"), ("beta", "b2")]
                .into_iter()
                .map(|(title, hash)| ItemMutation::Create {
                    temp_id: title.into(),
                    title: title.into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    properties: [
                        (SOURCE_REL_PATH.into(), "imported-files".into()),
                        (SOURCE_PROVIDER.into(), "Stash /".into()),
                        (SOURCE_KEY.into(), "data".into()),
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
    let query = QueryRef {
        id: "offline-files".into(),
        version: 1,
    };
    let matching = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: receipt.created_items.into_values().collect(),
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap()
    .compile(&query)
    .unwrap();
    for name in ROOTS {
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
        let stored = saved
            .create(id(), None, definition, matching.clone(), true)
            .await
            .unwrap();
        let item = &stored.created_items[CREATED_VIEW];
        let plan = saved.open(item.clone()).await.unwrap();
        let mut directory = plan.root.clone();
        for &(_, component) in levels(name) {
            let found = saved
                .lookup(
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
        mount
            .prepare_derived(DerivedMount {
                boundary_id: id(),
                parent: OccurrenceId::ROOT,
                name: name.into(),
                plan: derived::saved_plan(&plan, &directory).unwrap(),
            })
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn six_saved_view_roots_and_selected_subdirectories_page_after_offline_reopen() {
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
    config.remote = Some(initial_peer.clone());
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(derived::Namespace::new(host.files().owner())));
    let mount = host.files().initialize_mount(options).await.unwrap();
    prepare(
        &Library::local(host.files().owner(), config.workspace_id.clone()),
        &mount,
    )
    .await;
    host.close().await.unwrap();
    initial_peer.close().await;
    drop(mount);
    drop(host);

    let read_peer = peer(&endpoint, &cert);
    config.remote = Some(read_peer.clone());
    let host = TroveHost::open(library(&data)).await.unwrap();
    let namespace = Arc::new(derived::Namespace::new(host.files().owner()));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    host.files().open_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    let rows = catalog.derived_generations(&config.mount_id).await.unwrap();
    assert_eq!(rows.len(), ROOTS.len());
    let names: BTreeSet<_> = rows.iter().map(|row| row.name.as_str()).collect();
    assert_eq!(names, ROOTS.into_iter().collect());
    for row in rows {
        let binding = &row.binding;
        let root = &binding.plan.root;
        let first = namespace.page(binding, root, "", 1).await.unwrap();
        assert!(first.has_more && !first.through.is_empty());
        assert_eq!(first.entries.len(), 1);
        assert_eq!(first.entries[0].name, "alpha");
        let second = namespace
            .page(binding, root, &first.through, 1)
            .await
            .unwrap();
        assert!(!second.has_more);
        assert_eq!(second.entries.len(), 1);
        assert_eq!(second.entries[0].name, "beta");
    }
    host.close().await.unwrap();
    read_peer.close().await;
    assert_eq!(
        endpoint.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
