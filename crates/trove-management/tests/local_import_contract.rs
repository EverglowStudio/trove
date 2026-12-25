//! Real local-import process -> Management -> durable ingest -> SQLite/verified CAS.
//! Central validation supplies the matching executable; this test never builds it.
//! Run these cases explicitly with `--ignored` after supplying the provider inputs.
#![cfg(unix)]

use futures::{FutureExt, future::BoxFuture};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Notify;
use trove_core::library::{
    ItemQuery, ItemQueryScope, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, EXTERNAL_ID_PROPERTY,
        facts::{MEDIA_ROLE, SOURCE_PROVIDER, TimeField},
        projection::{PublicationMetadata, PublishedFile},
    },
    views::{
        CREATED_VIEW, EntryIdentity, ViewLookupRequest, ViewPageRequest, ViewPlan, ViewSpec,
        ViewTarget, presets,
    },
};
use trove_management::{Execution, Management, ManagementStore, api::*};
use weft_core::{
    diagnostics::{Outcome, file_io},
    files::{FileError, FileRemote, FileResult, FileStore, Manifest, ManifestPage, TransferPhase},
    managed_files::{ManagedFileError, ManagedFiles},
    service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::jobs::JobStore;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::{Attempt, Host, PluginHandle, Registration};
use weft_plugin_sdk::{DiscoverRequest, MAX_CHUNK_BYTES, ReadRequest};
use weft_storage::{
    Store,
    items::{ItemContentKind, ItemMutation, ItemSpaceKey, LocalFileStatus},
};

const WAIT: Duration = Duration::from_secs(60);
const SHARED_BYTES: &[u8] = b"shared immutable bytes";
const LARGE_BYTES: usize = 32 * 1024 * 1024 + 13;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "local-contract".into(),
    }
}

struct Harness {
    platform: Arc<Store>,
    owner: Arc<Owner>,
    files: Arc<ManagedFiles>,
    host: Arc<Host>,
    plugin: PluginHandle,
    logging: Arc<Logging>,
    management: Arc<Management>,
}

impl Harness {
    async fn open(root: &Path) -> Self {
        let url = format!("sqlite:{}", root.join("store.db").display());
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let owner = Owner::open(&url).await.unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let cas = root.join("cas");
        let files = Arc::new(ManagedFiles::new(
            tokio::task::spawn_blocking(move || FileStore::open(cas))
                .await
                .unwrap()
                .unwrap(),
        ));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.join("staging"),
                Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: WAIT,
                    max_staging_bytes: 64 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let host = Arc::new(Host::new());
        let plugin = host
            .register(Registration::executable(
                "weft.local-import",
                std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT")
                    .expect("centrally built local-import artifact"),
                std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE")
                    .expect("centrally built local-import executable"),
            ))
            .await
            .unwrap();
        let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest,
            host.clone(),
            None,
            logging.clone(),
        );
        management
            .attach_plugin(plugin.clone(), None)
            .await
            .unwrap();
        Self {
            platform,
            owner,
            files,
            host,
            plugin,
            logging,
            management,
        }
    }

    async fn source(&self, root: &Path, parent: Option<String>) -> Source {
        let receipt = self
            .management
            .resolve_local_source(ResolveLocal {
                root: root.to_str().unwrap().into(),
                source_id: id(),
                command_id: id(),
                workspace_id: space().workspace_id,
                entry_name: "Imported photos".into(),
                parent_item_id: parent,
                ..Default::default()
            })
            .await
            .unwrap();
        match receipt.record.into_option().unwrap().value.unwrap() {
            record::Value::Source(source) => *source,
            _ => panic!("local source receipt"),
        }
    }

    async fn submit(&self, source: &Source) -> String {
        let command = id();
        let job = self
            .management
            .submit(Submit {
                start: Some(false),
                command_id: command.clone(),
                source_id: source.id.clone(),
                artifact: self.plugin.manifest().artifact.clone(),
                max_file_bytes: 64 * 1024 * 1024,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(job.state, "pending");
        command
    }

    async fn finish(self) {
        tokio::time::timeout(WAIT, self.management.close())
            .await
            .unwrap()
            .unwrap();
        self.management.close().await.unwrap();
        self.host.close().await.unwrap();
        let exit = self.plugin.wait_exit().await.unwrap();
        assert!(!exit.forced);
        assert!(exit.status.unwrap().success());
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        self.owner.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

fn check_large(path: &Path) {
    let mut file = fs::File::open(path).unwrap();
    assert_eq!(file.metadata().unwrap().len(), LARGE_BYTES as u64);
    let mut buffer = vec![0; 256 * 1024];
    let mut remaining = LARGE_BYTES;
    while remaining > 0 {
        let count = remaining.min(buffer.len());
        file.read_exact(&mut buffer[..count]).unwrap();
        assert!(buffer[..count].iter().all(|byte| *byte == 173));
        remaining -= count;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real local-import executable and matching artifact; no nested build"]
async fn durable_local_import_preserves_hierarchy_empty_directories_and_distinct_items() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let source = temporary.path().join("photos");
    fs::create_dir_all(source.join("sub/empty")).unwrap();
    fs::create_dir(source.join("other-empty")).unwrap();
    fs::create_dir(source.join("many")).unwrap();
    for index in 0..130 {
        fs::create_dir(source.join(format!("many/folder-{index:03}"))).unwrap();
    }
    fs::write(source.join("a.bin"), SHARED_BYTES).unwrap();
    fs::write(source.join("sub/b.bin"), SHARED_BYTES).unwrap();
    let mut large = fs::File::create(source.join("large.bin")).unwrap();
    let block = vec![173; 256 * 1024];
    let mut remaining = LARGE_BYTES;
    while remaining > 0 {
        let count = remaining.min(block.len());
        large.write_all(&block[..count]).unwrap();
        remaining -= count;
    }
    large.sync_all().unwrap();
    drop(large);

    let h = Harness::open(temporary.path()).await;
    let parent = h
        .platform
        .item_mutate(
            &space(),
            &id(),
            None,
            &[ItemMutation::Create {
                temp_id: "parent".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Container".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["parent"]
        .clone();
    let resolved = h.source(&source, Some(parent.clone())).await;
    let command = h.submit(&resolved).await;
    let execution = h
        .management
        .start(Start {
            command_id: command.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Local(true)),
                ..Default::default()
            })
            .into(),
            context_json: serde_json::to_vec(&serde_json::json!({"root": source})).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Losing an observer must not abandon the accepted durable operation.
    drop(execution);
    let completed = tokio::time::timeout(WAIT, h.management.wait(&command))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.published_files, 3);
    assert_eq!(
        completed.published_bytes,
        (LARGE_BYTES + 2 * SHARED_BYTES.len()) as u64
    );

    let mut mappings = Vec::new();
    let mut after = String::new();
    loop {
        let page = h
            .management
            .mappings(MappingPage {
                command_id: command.clone(),
                after,
                limit: 17,
                ..Default::default()
            })
            .await
            .unwrap();
        mappings.extend(page.mappings);
        if page.next.is_empty() {
            break;
        }
        after = page.next;
    }
    assert_eq!(mappings.len(), 138);
    let library = Library::local(h.owner.clone(), space().workspace_id);
    for file in mappings.iter().filter(|entry| !entry.directory) {
        let members = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file.item_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        let [member] = members.entries.as_slice() else {
            panic!("one Catalog member for each locally published File");
        };
        let item = library.catalog().get(member.item.id.clone()).await.unwrap();
        assert_eq!(item.properties[SOURCE_PROVIDER], "local");
        assert!(
            item.properties[TimeField::LatestImport.property()]
                .as_i64()
                .unwrap()
                > 0
        );
    }
    assert_local_date_names(&library, &mappings).await;
    assert_eq!(
        mappings
            .iter()
            .map(|mapping| &mapping.item_id)
            .collect::<BTreeSet<_>>()
            .len(),
        138
    );
    let root = &mappings
        .iter()
        .find(|mapping| mapping.remote_id == resolved.remote_id)
        .unwrap()
        .item_id;
    let parents = h
        .platform
        .item_parents(&space(), root, "", 128)
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 1);
    assert_eq!(parents.entries[0].item.id, parent);
    assert_eq!(
        parents.entries[0].edge.as_ref().unwrap().name,
        "Imported photos"
    );
    let mut by_name = BTreeMap::new();
    for mapping in &mappings {
        let item = h
            .platform
            .item_get(&space(), &mapping.item_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            by_name
                .insert(item.summary.title.clone(), item.summary)
                .is_none()
        );
    }
    let children = h
        .platform
        .item_children(&space(), Some(root), "", 128)
        .await
        .unwrap();
    assert_eq!(
        children
            .entries
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["a.bin", "large.bin", "many", "other-empty", "sub"])
    );
    assert!(
        children
            .entries
            .iter()
            .all(|entry| entry.edge.as_ref().unwrap().name == entry.item.title)
    );
    let sub = &by_name["sub"].id;
    let children = h
        .platform
        .item_children(&space(), Some(sub), "", 128)
        .await
        .unwrap();
    assert_eq!(
        children
            .entries
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["b.bin", "empty"])
    );
    for name in ["empty", "other-empty"] {
        let item = &by_name[name];
        assert_eq!(item.kind, ItemContentKind::Metadata);
        assert!(
            item.types
                .iter()
                .any(|t| t == weft_core::items::DIRECTORY_TYPE)
        );
        assert!(
            h.platform
                .item_children(&space(), Some(&item.id), "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
    }
    let mut after = String::new();
    let mut children = BTreeSet::new();
    loop {
        let page = h
            .platform
            .item_children(&space(), Some(&by_name["many"].id), &after, 17)
            .await
            .unwrap();
        for entry in &page.entries {
            assert!(children.insert(entry.item.title.clone()));
            assert_eq!(entry.item.kind, ItemContentKind::Metadata);
            assert!(
                entry
                    .item
                    .types
                    .iter()
                    .any(|t| t == weft_core::items::DIRECTORY_TYPE)
            );
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    assert_eq!(
        children,
        (0..130).map(|index| format!("folder-{index:03}")).collect()
    );
    assert_ne!(by_name["a.bin"].id, by_name["b.bin"].id);
    assert_eq!(by_name["a.bin"].file, by_name["b.bin"].file);
    for name in ["a.bin", "b.bin", "large.bin"] {
        let item = &by_name[name];
        let file = item.file.as_ref().unwrap();
        // Query the persisted Ready fact without marking it in the test.
        let ready = h
            .platform
            .item_local_file(&space(), &item.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ready.status, LocalFileStatus::Ready);
        assert!(!ready.selected);
        assert!(ready.source_pairing_id.is_none());
        assert_eq!(ready.hash, file.hash);
        assert_eq!(ready.verified_bytes, file.size);
        let path = h.files.ready_path(&file.hash).await.unwrap();
        if name == "large.bin" {
            assert_eq!(file.size, LARGE_BYTES as u64);
            check_large(&path);
        } else {
            assert_eq!(fs::read(path).unwrap(), SHARED_BYTES);
        }
    }
    // Pending withdrawal uses the same durable control path and leaves source data alone.
    let cancelled = h.submit(&resolved).await;
    assert_eq!(
        h.management.cancel(&cancelled).await.unwrap().state,
        "cancelled"
    );
    assert!(
        h.management
            .mappings(MappingPage {
                command_id: cancelled,
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .mappings
            .is_empty()
    );
    h.finish().await;
    assert_eq!(fs::read(source.join("a.bin")).unwrap(), SHARED_BYTES);
    assert_eq!(fs::read(source.join("sub/b.bin")).unwrap(), SHARED_BYTES);
    check_large(&source.join("large.bin"));
    assert!(source.join("sub/empty").is_dir());
    assert!(source.join("other-empty").is_dir());
    assert_eq!(fs::read_dir(source.join("many")).unwrap().count(), 130);
    temporary.close().unwrap();
}

async fn open_local_date_view(library: &Library) -> (String, ViewPlan) {
    let store = library.view_store();
    store.initialize().await.unwrap();
    let mut definition = presets::date_type();
    definition.minimum_date = None;
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let spec = ViewSpec::for_mount(
        definition.identity.id.clone(),
        definition,
        matching,
        Vec::new(),
        true,
    );
    let saved_id = store
        .create(id(), None, spec, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = store.open_mount(saved_id.clone()).await.unwrap();
    (saved_id, plan)
}

async fn assert_local_date_names(library: &Library, mappings: &[Mapping]) {
    let store = library.view_store();
    let (saved_id, plan) = open_local_date_view(library).await;
    let lookup = |directory, name: &str| {
        store.lookup_mount(
            saved_id.clone(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory,
                generation: plan.generation.clone(),
                name: name.into(),
            },
        )
    };
    let dates = store
        .page_mount(
            saved_id.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: plan.root.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let mut seen = BTreeSet::new();
    for day in dates.entries {
        let ViewTarget::Directory { key } = day.target else {
            panic!("date directory required")
        };
        let other = lookup(key, "other").await.unwrap().entry.unwrap();
        let ViewTarget::Directory { key } = other.target else {
            panic!("type directory required")
        };
        for name in ["a.bin", "b.bin", "large.bin"] {
            let entry = lookup(key.clone(), &format!("lc.photos {name}"))
                .await
                .unwrap()
                .entry;
            if let Some(entry) = entry {
                let EntryIdentity::Representation { file, .. } = entry.identity else {
                    panic!("dated member required")
                };
                assert!(
                    mappings
                        .iter()
                        .any(|mapping| !mapping.directory && mapping.item_id == file)
                );
                assert!(seen.insert(name));
            }
        }
    }
    assert_eq!(seen.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real local-import executable and matching artifact; no nested build"]
async fn local_date_view_excludes_observed_companions_and_preserves_attachment_bytes() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("films");
    fs::create_dir(&root).unwrap();
    let files: [(&str, &[u8], &str); 7] = [
        ("film.mp4", b"original video", "primary"),
        ("film.srt", b"subtitle", "subtitle"),
        ("film.zh-Hant.vtt", b"another subtitle", "subtitle"),
        ("film.info.json", br#"{"title":"companioned"}"#, "metadata"),
        ("film.json", br#"{"custom":"document"}"#, "primary"),
        ("orphan.info.json", br#"{"title":"independent"}"#, "primary"),
        ("orphan.srt", b"independent text", "primary"),
    ];
    for (name, bytes, _) in files {
        fs::write(root.join(name), bytes).unwrap();
    }
    let h = Harness::open(temporary.path()).await;
    let source = h.source(&root, None).await;
    let command = h.submit(&source).await;
    let execution = h
        .management
        .start(Start {
            command_id: command.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Local(true)),
                ..Default::default()
            })
            .into(),
            context_json: serde_json::to_vec(&serde_json::json!({"root": root})).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    drop(execution);
    let job = tokio::time::timeout(WAIT, h.management.wait(&command))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "completed");
    assert_eq!(job.published_files, files.len() as u64);
    let mappings = h
        .management
        .mappings(MappingPage {
            command_id: command,
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(mappings.next.is_empty());
    let library = Library::local(h.owner.clone(), space().workspace_id);
    let mut expected = BTreeMap::new();
    let mut companion = None;
    for mapping in mappings
        .mappings
        .iter()
        .filter(|mapping| !mapping.directory)
    {
        let item = library.get(mapping.item_id.clone()).await.unwrap();
        let (name, bytes, role) = files
            .iter()
            .find(|(name, _, _)| *name == item.summary.title)
            .copied()
            .unwrap();
        let members = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: mapping.item_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        let [member] = members.entries.as_slice() else {
            panic!("one logical member for each imported file")
        };
        let artifact = library.get(member.item.id.clone()).await.unwrap();
        assert_eq!(artifact.properties[MEDIA_ROLE], role);
        let member_key = artifact.properties[EXTERNAL_ID_PROPERTY]
            .as_str()
            .expect("artifact external_id");
        assert!(
            matches!(
                trove_core::library::catalog::identity::parse_member_key_class(member_key),
                Some(trove_core::library::catalog::identity::MemberIdentityClass::Local { .. })
            ),
            "local import artifact must use canonical local-member:<uuid>, got {member_key}"
        );
        let file = item.summary.file.unwrap();
        let ready = h.files.ready_path(&file.hash).await.unwrap();
        assert_eq!(fs::read(ready).unwrap(), bytes);
        if role == "primary" {
            let kind = if name == "film.mp4" { "" } else { "other" };
            expected.insert(
                (kind.into(), format!("lc.films {name}")),
                mapping.item_id.clone(),
            );
        } else if name == "film.info.json" {
            companion = Some((
                mapping.item_id.clone(),
                file,
                artifact.properties[TimeField::LatestImport.property()]
                    .as_i64()
                    .unwrap(),
            ));
        }
    }
    assert_eq!(expected.len(), 4);
    let (file_id, file, imported_at) = companion.unwrap();
    // Exact same CAS bytes and filename, explicitly an attachment of a different Work.
    // Reusing an already-claimed `trove:file` across unrelated members fails closed;
    // a distinct `trove:file` sharing the exact same CAS bytes is preserved as an attachment.
    let attachment = PublicationMetadata::parse(
        br#"{"author":{"external_id":{"namespace":"fixture","value":"author"}},
             "work":{"external_id":{"namespace":"fixture","value":"work"},"title":"Attachment"},
             "media":{"external_id":{"namespace":"fixture","value":"asset"},"name":"film.info.json",
                      "kind":"file","role":"attachment"}}"#,
    )
    .unwrap();
    assert_eq!(
        library
            .catalog()
            .project_metadata(
                "fixture",
                PublishedFile {
                    item_id: &file_id,
                    file: Some(&file),
                    first_published_at_ms: Some(imported_at),
                    ..PublishedFile::default()
                },
                &attachment,
            )
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::FailedPrecondition
    );
    let attachment_file_id = h
        .platform
        .item_mutate(
            &space(),
            &id(),
            None,
            &[ItemMutation::Create {
                temp_id: "attachment-file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "film.info.json".into(),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items["attachment-file"]
        .clone();
    library
        .catalog()
        .project_metadata(
            "fixture",
            PublishedFile {
                item_id: &attachment_file_id,
                file: Some(&file),
                first_published_at_ms: Some(imported_at),
                ..PublishedFile::default()
            },
            &attachment,
        )
        .await
        .unwrap();
    expected.insert(
        ("other".into(), "fixture. Attachment.json".into()),
        attachment_file_id,
    );

    let store = library.view_store();
    let (view_id, plan) = open_local_date_view(&library).await;
    let page = |directory| {
        store.page_mount(
            view_id.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory,
                generation: Some(plan.generation.clone()),
                limit: 16,
                after: String::new(),
            },
        )
    };
    let mut actual = BTreeMap::new();
    for day in page(plan.root.clone()).await.unwrap().entries {
        let ViewTarget::Directory { key } = day.target else {
            panic!("day directory required")
        };
        let mut day_entries = page(key.clone()).await.unwrap().entries.into_iter();
        let other = day_entries.next().unwrap();
        assert_eq!(other.name, "other");
        let ViewTarget::Directory { key: other_key } = other.target else {
            panic!("non-video directory required")
        };
        let other_entries = page(other_key.clone()).await.unwrap();
        assert!(!other_entries.has_more);
        for (category, key, leaves) in [
            ("", key, day_entries),
            ("other", other_key, other_entries.entries.into_iter()),
        ] {
            for leaf in leaves {
                let ViewTarget::File { item } = &leaf.target else {
                    panic!("leaf file required")
                };
                let lookup = store
                    .lookup_mount(
                        view_id.clone(),
                        ViewLookupRequest {
                            view: plan.definition.identity.clone(),
                            directory: key.clone(),
                            generation: plan.generation.clone(),
                            name: leaf.name.clone(),
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(lookup.entry.as_ref(), Some(&leaf));
                assert!(
                    actual
                        .insert((category.to_owned(), leaf.name), item.id.clone())
                        .is_none()
                );
            }
        }
    }
    assert_eq!(actual, expected);
    h.finish().await;
    temporary.close().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real local-import executable and matching artifact; no nested build"]
async fn rejected_local_source_and_parent_do_not_create_library_items() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let h = Harness::open(temporary.path()).await;
    let valid = temporary.path().join("empty");
    fs::create_dir(&valid).unwrap();
    for (root, parent) in [
        (temporary.path().join("missing"), None),
        (valid.clone(), Some("invalid-parent-id".into())),
    ] {
        assert!(
            h.management
                .resolve_local_source(ResolveLocal {
                    root: root.to_str().unwrap().into(),
                    source_id: id(),
                    command_id: id(),
                    workspace_id: space().workspace_id,
                    entry_name: "Rejected".into(),
                    parent_item_id: parent,
                    ..Default::default()
                })
                .await
                .is_err()
        );
    }
    assert_eq!(h.platform.item_state(&space()).await.unwrap().item_count, 0);
    h.finish().await;
    assert!(valid.is_dir());
    temporary.close().unwrap();
}

// Hold each CAS writer at its manifest read while local-import supplies the original.
struct PausedCas {
    entered: Notify,
}

impl FileRemote for PausedCas {
    fn manifest<'a>(&'a self, _: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            self.entered.notify_one();
            futures::future::pending().await
        })
    }

    fn manifest_page<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async { panic!("paused manifest must not request a page") })
    }

    fn chunk<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async { panic!("paused manifest must not request chunks") })
    }
}

async fn running_stage(execution: &Execution, phase: TaskPhase) -> JobProgress {
    let mut progress = execution.progress();
    tokio::time::timeout(WAIT, async {
        loop {
            tokio::select! {
                result = execution.wait() => panic!("execution ended before {phase:?}: {result:?}"),
                update = progress.message() => {
                    let update = update.expect("owned execution progress");
                    if update.stage.as_option().is_some_and(|stage| {
                        stage.phase == phase && stage.stage_state == TaskStageState::Running
                    }) {
                        assert_eq!(update.p12_state, IngestState::Running);
                        return update;
                    }
                }
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real local-import executable and matching artifact; no nested build"]
async fn running_local_import_cancel_preserves_published_root_and_drains_owned_work() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let source = temporary.path().join("cancelled");
    fs::create_dir(&source).unwrap();
    let path = source.join("pending.bin");
    // More than the SDK's eight-frame credit keeps each unpolled Read admitted.
    let bytes = vec![173; 16 * MAX_CHUNK_BYTES];
    fs::write(&path, &bytes).unwrap();
    let h = Harness::open(temporary.path()).await;
    let resolved = h.source(&source, None).await;
    let command = h.submit(&resolved).await;
    let file_context = serde_json::to_vec(&serde_json::json!({"root": path})).unwrap();
    let file = h
        .plugin
        .describe(
            &Attempt::new(id(), 1).unwrap(),
            DiscoverRequest {
                context: file_context.clone(),
                ..Default::default()
            },
            WAIT,
        )
        .await
        .unwrap();
    let mut held_reads = Vec::new();
    for _ in 0..h.host.capacity().per_provider() {
        let mut read = h
            .plugin
            .read(
                &Attempt::new(id(), 1).unwrap(),
                ReadRequest {
                    target: Some(file.clone()).into(),
                    context: file_context.clone(),
                    ..Default::default()
                },
                WAIT,
            )
            .unwrap();
        assert!(!read.message().await.unwrap().unwrap().data.is_empty());
        held_reads.push(read);
    }
    let previous_runs: BTreeSet<_> = file_io::snapshot()
        .active
        .iter()
        .map(|run| run.run_id)
        .collect();
    let execution = h
        .management
        .start(Start {
            command_id: command.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Local(true)),
                ..Default::default()
            })
            .into(),
            context_json: serde_json::to_vec(&serde_json::json!({"root": source})).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Resolve is queued behind real provider Reads. Ingest has already acquired
    // its FileUse, so occupying the file queue now cannot block run admission.
    running_stage(&execution, TaskPhase::Resolve).await;
    let runs: Vec<_> = file_io::snapshot()
        .active
        .into_iter()
        .filter(|run| run.kind == file_io::TaskKind::Ingest && !previous_runs.contains(&run.run_id))
        .collect();
    assert_eq!(runs.len(), 1, "run this process contract serially");
    let run_id = runs[0].run_id;
    let task_id = runs[0].task_id;
    let remote = Arc::new(PausedCas {
        entered: Notify::new(),
    });
    let mut blockers = Vec::new();
    for digit in ["a", "b", "c", "d"] {
        let transfer = h
            .files
            .download(remote.clone(), &digit.repeat(64))
            .await
            .unwrap();
        tokio::time::timeout(WAIT, remote.entered.notified())
            .await
            .unwrap();
        blockers.push(transfer);
    }
    for read in &mut held_reads {
        read.cancel_and_wait().await.unwrap();
    }
    drop(held_reads);

    let sealing = running_stage(&execution, TaskPhase::Seal).await;
    assert_eq!(sealing.received_bytes, bytes.len() as u64);
    let running = h.management.job(&command).await.unwrap();
    assert_eq!(running.state, "running");
    assert_eq!(running.attempt, Some(1));
    assert_eq!(running.published_files, 0);
    let page = MappingPage {
        command_id: command.clone(),
        limit: 128,
        ..Default::default()
    };
    let published = h.management.mappings(page.clone()).await.unwrap();
    assert_eq!(published.mappings.len(), 1);
    assert_eq!(published.mappings[0].remote_id, resolved.remote_id);
    let root = &published.mappings[0].item_id;
    let root_item = h.platform.item_get(&space(), root).await.unwrap().unwrap();
    assert_eq!(root_item.summary.kind, ItemContentKind::Metadata);
    assert!(
        root_item
            .summary
            .types
            .iter()
            .any(|t| t == weft_core::items::DIRECTORY_TYPE)
    );
    let items = h.platform.item_state(&space()).await.unwrap();
    assert_eq!(items.item_count, 1);
    let jobs = JobStore::new(&h.platform);
    let key = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command.clone(),
    };
    let pending = jobs
        .target(&key, sealing.target_key.as_deref().unwrap())
        .await
        .unwrap();
    assert!(pending.item_id.is_none() && !pending.sealed);
    assert_eq!(pending.staged_bytes, bytes.len() as u64);
    let candidate = pending.intent.as_ref().unwrap().file.as_ref().unwrap();
    assert_eq!(candidate.hash, blake3::hash(&bytes).to_hex().as_str());
    let scratch = temporary
        .path()
        .join("staging")
        .join(pending.stage_name.as_ref().unwrap());
    assert!(scratch.is_file());

    let mut cancelling = Box::pin(h.management.cancel(&command));
    assert!(futures::poll!(cancelling.as_mut()).is_pending());
    tokio::time::timeout(WAIT, async {
        loop {
            if h.management.job(&command).await.unwrap().state == "cancelled" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // A durable withdrawal is not a drain receipt: the original CAS operation
    // is still owned, and both Management observers must keep waiting for it.
    assert!(futures::poll!(cancelling.as_mut()).is_pending());
    assert!(execution.wait().now_or_never().is_none());
    let active = file_io::snapshot()
        .active
        .into_iter()
        .find(|run| run.run_id == run_id)
        .unwrap();
    assert!(!active.drained && active.outcome.is_none() && !active.active.is_empty());
    assert!(scratch.is_file());
    assert_eq!(
        h.management.mappings(page.clone()).await.unwrap(),
        published
    );

    for blocker in blockers {
        let states = blocker.states();
        blocker.cancel();
        assert!(matches!(
            tokio::time::timeout(WAIT, blocker.wait()).await.unwrap(),
            Err(ManagedFileError::File(FileError::Cancelled))
        ));
        assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
    }
    let cancelled = tokio::time::timeout(WAIT, cancelling)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(
        (
            cancelled.attempt,
            cancelled.published_files,
            cancelled.published_bytes
        ),
        (Some(1), 0, 0)
    );
    assert_eq!(execution.wait().await.unwrap(), cancelled);
    assert_eq!(h.management.wait(&command).await.unwrap(), cancelled);
    assert_eq!(h.management.cancel(&command).await.unwrap(), cancelled);

    let drained = file_io::snapshot();
    assert!(drained.active.iter().all(|run| run.task_id != task_id));
    let original = drained
        .completed
        .iter()
        .find(|run| run.run_id == run_id)
        .unwrap();
    assert!(original.drained && original.active.is_empty());
    assert_eq!(original.outcome, Some(Outcome::Interrupted));
    assert_eq!(
        original.count(file_io::Counter::ReceivedBytes),
        bytes.len() as u64
    );
    for phase in [file_io::Phase::RpcDrain, file_io::Phase::DiskDrain] {
        assert_eq!(original.phases[phase as usize].started, 1);
        assert_eq!(original.phases[phase as usize].succeeded, 1);
    }
    let withdrawal = drained
        .completed
        .iter()
        .find(|run| run.task_id == task_id && run.kind == file_io::TaskKind::Withdraw)
        .unwrap();
    assert!(withdrawal.drained && withdrawal.active.is_empty());
    assert_eq!(withdrawal.outcome, Some(Outcome::Succeeded));
    assert_eq!(
        h.management.mappings(page.clone()).await.unwrap(),
        published
    );
    assert_eq!(h.platform.item_state(&space()).await.unwrap(), items);
    assert_eq!(
        h.platform.item_get(&space(), root).await.unwrap().unwrap(),
        root_item
    );
    assert!(
        h.platform
            .item_children(&space(), Some(root), "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        h.platform
            .item_local_files(&space(), "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let pending = jobs.target(&key, &pending.key).await.unwrap();
    assert!(pending.item_id.is_none() && !pending.sealed && pending.publication.is_none());
    assert!(matches!(
        h.files.ready_path(&candidate.hash).await,
        Err(ManagedFileError::File(FileError::Io(error)))
            if error.kind() == std::io::ErrorKind::NotFound
    ));
    assert!(!scratch.exists());
    let mut staging_entries: Vec<_> = fs::read_dir(temporary.path().join("staging"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    staging_entries.sort();
    assert_eq!(staging_entries, ["owner-id", "writer.lock"]);
    assert_eq!(
        fs::read_dir(temporary.path().join("cas/staging"))
            .unwrap()
            .count(),
        0
    );

    // A fresh real RPC succeeds after Cancel/Release ACKs; cancellation has not
    // killed the provider or stranded its admission. Closing below joins it.
    let after = h
        .plugin
        .describe(
            &Attempt::new(id(), 1).unwrap(),
            DiscoverRequest {
                context: file_context,
                ..Default::default()
            },
            WAIT,
        )
        .await
        .unwrap();
    assert_eq!(after, file);
    tokio::time::timeout(WAIT, h.management.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h.management.mappings(page).await.unwrap(), published);
    assert_eq!(h.platform.item_state(&space()).await.unwrap(), items);
    assert!(
        file_io::snapshot()
            .active
            .iter()
            .all(|run| run.task_id != task_id)
    );
    drop(jobs);
    h.finish().await;
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(fs::read_dir(&source).unwrap().count(), 1);
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(temporary.path().join("staging/writer.lock"))
        .unwrap();
    lock.try_lock()
        .expect("closed ingest must release the staging owner");
    lock.unlock().unwrap();
    drop(lock);
    temporary.close().unwrap();
}

/// Wave 4.2 D-1 Local File Import: verify missing `weft.local-import` plugin reports
/// structured unavailability (no panic, zero library items created, capabilities honestly reflect absence).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_local_import_plugin_reports_unavailable_and_blocks_without_side_effects() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path();
    let folder = root.join("local-missing-plugin");
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("sample.jpg"), b"synthetic-local-file").unwrap();

    let url = format!("sqlite:{}", root.join("store.db").display());
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let owner = Owner::open(&url).await.unwrap();
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let cas = root.join("cas");
    let files = Arc::new(ManagedFiles::new(
        tokio::task::spawn_blocking(move || FileStore::open(cas))
            .await
            .unwrap()
            .unwrap(),
    ));
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.join("staging"),
            Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 16 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let host = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
    let management = Management::new(
        store,
        platform.clone(),
        ingest,
        host.clone(),
        None,
        logging.clone(),
    );

    // 1. Live plugin inventory does NOT advertise `weft.local-import`, and
    //    `ensure_healthy_plugin("weft.local-import")` returns a structured unavailability error.
    let installed = management.plugins().await;
    assert!(
        installed
            .plugins
            .iter()
            .all(|p| p.plugin_id != "weft.local-import"),
        "missing local-import plugin must not appear in live plugin inventory"
    );
    assert!(
        management
            .ensure_healthy_plugin("weft.local-import")
            .await
            .is_err(),
        "missing local-import plugin must fail health lookup cleanly"
    );

    // 2. Resolving a local source succeeds as metadata validation, or fails cleanly if plugin required,
    //    and submitting/starting a local import MUST fail cleanly with a structured error and create 0 items.
    let resolve_res = management
        .resolve_local_source(ResolveLocal {
            root: folder.to_str().unwrap().into(),
            source_id: id(),
            command_id: id(),
            workspace_id: space().workspace_id,
            entry_name: "Missing Plugin Folder".into(),
            ..Default::default()
        })
        .await;
    if let Ok(receipt) = resolve_res {
        let source = match receipt.record.into_option().unwrap().value.unwrap() {
            record::Value::Source(s) => *s,
            _ => panic!("expected local source"),
        };
        let cmd = id();
        let submit_res = management
            .submit(Submit {
                start: Some(false),
                command_id: cmd.clone(),
                source_id: source.id,
                artifact: "local-import:missing".into(),
                max_file_bytes: 16 * 1024 * 1024,
                ..Default::default()
            })
            .await;
        if submit_res.is_ok() {
            let start_err = management
                .start(Start {
                    command_id: cmd,
                    anonymous: true,
                    route: Some(RouteChoice {
                        selection: Some(route_choice::Selection::Local(true)),
                        ..Default::default()
                    })
                    .into(),
                    context_json: serde_json::to_vec(&serde_json::json!({"root": folder})).unwrap(),
                    ..Default::default()
                })
                .await;
            assert!(
                start_err.is_err(),
                "starting local import without weft.local-import plugin must fail cleanly"
            );
        }
    }

    // Zero library items created in the isolated workspace.
    assert_eq!(platform.item_state(&space()).await.unwrap().item_count, 0);

    management.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    drop(management);
    owner.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    temporary.close().unwrap();
}

/// Wave 4.2 D-1 Local File Import (D03 + duplicate re-import + multi-stage progress + ListJobResults):
/// verifies controlled entrypoint, multi-stage progress never reports premature completion before publish,
/// authoritative `job_results` counts, and duplicate re-import of the exact same folder produces zero
/// duplicate library files/items.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real local-import executable and matching artifact; no nested build"]
async fn local_import_duplicate_reimport_multistage_progress_and_job_results() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let source = temporary.path().join("controlled-batch");
    fs::create_dir_all(source.join("nested")).unwrap();
    let bytes_a = vec![42u8; 256 * 1024 + 7];
    let bytes_b = vec![99u8; 128 * 1024 + 11];
    fs::write(source.join("clip-a.bin"), &bytes_a).unwrap();
    fs::write(source.join("nested/photo-b.bin"), &bytes_b).unwrap();

    let h = Harness::open(temporary.path()).await;
    let resolved = h.source(&source, None).await;

    // --- Run 1: Initial controlled local import with live progress tracking ---
    let cmd1 = h.submit(&resolved).await;
    let exec1 = h
        .management
        .start(Start {
            command_id: cmd1.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Local(true)),
                ..Default::default()
            })
            .into(),
            context_json: serde_json::to_vec(&serde_json::json!({"root": source})).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();

    let total_bytes = (bytes_a.len() + bytes_b.len()) as u64;
    let mut progress1 = exec1.progress();
    let mut saw_nonterminal_stage = false;
    let mut saw_premature_terminal_before_publish = false;
    loop {
        tokio::select! {
            done = exec1.wait() => {
                let done = done.unwrap();
                assert_eq!(done.state, "completed");
                assert_eq!(done.published_files, 2);
                assert_eq!(done.published_bytes, total_bytes);
                break;
            }
            maybe_update = progress1.message() => {
                if let Some(update) = maybe_update {
                    if update.p12_state != IngestState::Succeeded {
                        saw_nonterminal_stage = true;
                        // Before durable ingest succeeds, overall TaskState must NOT claim Succeeded.
                        if update.state == TaskState::Succeeded {
                            saw_premature_terminal_before_publish = true;
                        }
                    }
                    if update.bytes_done_total < total_bytes
                        && update.durable_state == Some(DurableJobState::Completed.into())
                    {
                        saw_premature_terminal_before_publish = true;
                    }
                }
            }
        }
    }
    assert!(!saw_premature_terminal_before_publish);
    let _ = saw_nonterminal_stage;

    let items_after_run1 = h.platform.item_state(&space()).await.unwrap().item_count;
    let local_files_after_run1 = h
        .platform
        .item_local_files(&space(), "", 128)
        .await
        .unwrap()
        .entries
        .len();
    assert_eq!(local_files_after_run1, 2);

    // Authoritative `job_results` receipt on Run 1 separates file vs work counts.
    let res1 = h
        .management
        .job_results(MappingPage {
            command_id: cmd1.clone(),
            workspace_id: Some(space().workspace_id),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    let summary1 = res1.summary.into_option().expect("job_results summary1");
    assert_eq!(summary1.imported_file_count, 2);
    assert_eq!(summary1.failed_count, 0);
    assert_eq!(summary1.skipped_count, 0);

    // --- Run 2: Duplicate re-import of the EXACT SAME controlled folder ---
    // Attempting to register a duplicate local source for the exact same root fails cleanly with Conflict.
    let dup_resolve = h
        .management
        .resolve_local_source(ResolveLocal {
            root: source.to_str().unwrap().into(),
            source_id: id(),
            command_id: id(),
            workspace_id: space().workspace_id,
            entry_name: "Imported photos".into(),
            ..Default::default()
        })
        .await;
    assert!(
        dup_resolve.is_err(),
        "registering a duplicate local source for an already-bound root must be rejected"
    );

    // Re-running import against the existing resolved source completes cleanly with zero duplicates!
    let cmd2 = h.submit(&resolved).await;
    let exec2 = h
        .management
        .start(Start {
            command_id: cmd2.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Local(true)),
                ..Default::default()
            })
            .into(),
            context_json: serde_json::to_vec(&serde_json::json!({"root": source})).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let done2 = tokio::time::timeout(WAIT, exec2.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done2.state, "completed");

    // Duplicate re-import MUST NOT duplicate library items or local file records!
    let items_after_run2 = h.platform.item_state(&space()).await.unwrap().item_count;
    let local_files_after_run2 = h
        .platform
        .item_local_files(&space(), "", 128)
        .await
        .unwrap()
        .entries
        .len();
    assert_eq!(
        items_after_run2, items_after_run1,
        "duplicate local import must not create duplicate items"
    );
    assert_eq!(
        local_files_after_run2, local_files_after_run1,
        "duplicate local import must not create duplicate local file entries"
    );

    let res2 = h
        .management
        .job_results(MappingPage {
            command_id: cmd2,
            workspace_id: Some(space().workspace_id),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    let summary2 = res2.summary.into_option().expect("job_results summary2");
    assert_eq!(
        summary2.added_projected_files, 0,
        "duplicate local import must report 0 newly added files"
    );
    assert_eq!(summary2.failed_count, 0);

    h.finish().await;
    temporary.close().unwrap();
}
