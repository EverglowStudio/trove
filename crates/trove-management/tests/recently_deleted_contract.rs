#![cfg(unix)]

use serde_json::json;
use std::{collections::BTreeMap, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, process::Command};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        projection::{PublicationMetadata, PublishedFile},
    },
    views::{
        DirectoryKey, EntryIdentity, GroupValue, ViewPageRequest, ViewRef, ViewTarget,
        presets::date_type,
    },
};
use trove_management::{Error, Management, ManagementStore, api::*, recently_deleted::TrashScope};
use weft_core::{
    files::FileStore, items::DateGroupKey, managed_files::ManagedFiles, service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::Host;
use weft_storage::Store;

const WORKSPACE: &str = "synthetic.recently-deleted";
const BEFORE_MIDNIGHT: i64 = 1_796_227_140_000;
const AFTER_MIDNIGHT: i64 = 1_796_227_260_000;
const CONTENT: &[u8] = b"one immutable object, several Catalog members";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct HostFixture {
    owner: Arc<Owner>,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    logging: Arc<Logging>,
    management: Arc<Management>,
    socket: std::path::PathBuf,
    stop: CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl HostFixture {
    async fn open(root: &Path, url: &str) -> Self {
        let owner = Owner::open(url).await.unwrap();
        let platform = Arc::new(Store::open(url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let root_cas = root.join("cas");
        let files = Arc::new(ManagedFiles::new(FileStore::open(root_cas).unwrap()));
        let host = Arc::new(Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.join("staging"),
                Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        );
        let socket = root.join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let stop = CancellationToken::new();
        let server = tokio::spawn(trove_management::rpc::serve_local(
            management.clone(),
            listener,
            stop.clone(),
        ));
        Self {
            owner,
            platform,
            files,
            ingest,
            host,
            logging,
            management,
            socket,
            stop,
            server,
        }
    }

    async fn close(self) {
        self.stop.cancel();
        self.server.await.unwrap().unwrap();
        std::fs::remove_file(self.socket).unwrap();
        self.management.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    async fn cli<T: serde::de::DeserializeOwned>(&self, args: &[&str], input: Vec<u8>) -> T {
        let mut child = Command::new(env!("CARGO_BIN_EXE_trove"))
            .arg("--socket")
            .arg(&self.socket)
            .arg("recently-deleted")
            .args(args)
            .args(["--workspace", WORKSPACE])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(&input).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        serde_json::from_slice(&result.stdout).unwrap()
    }
}

async fn publish_page(library: &Library, file: &ItemFile, page: &str, date: i64) -> String {
    let record = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: format!("{page}.jpg"),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = record.created_items["file"].clone();
    let public = PublicationMetadata::parse(&serde_json::to_vec(&json!({
        "author": { "external_id": { "namespace": "synthetic", "value": "creator" }, "title": "Creator" },
        "work": { "external_id": { "namespace": "synthetic", "value": "two-pages" }, "title": "跨日作品" },
        "media": { "external_id": { "namespace": "synthetic", "value": page },
            "name": "跨日图.jpg", "kind": "image", "mime": "image/jpeg" }
    })).unwrap()).unwrap();
    library
        .catalog()
        .project_metadata(
            "synthetic",
            PublishedFile {
                item_id: &file_id,
                file: Some(file),
                first_published_at_ms: Some(date),
                ..Default::default()
            },
            &public,
        )
        .await
        .unwrap();
    file_id
}

async fn independent_binding(library: &Library, file_id: &str) -> String {
    use trove_core::library::catalog::facts::{
        MEDIA_KIND, MEDIA_ROLE, PRESENTATION_FACTS, PresentationFacts, TimeField,
    };
    let item = |temp_id: &str, ty, properties| ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::Metadata,
        types: vec![ty],
        title: temp_id.into(),
        properties,
        file: None,
    };
    let link = |temp: &str, parent: &str, child, relation: &str, name: &str, properties| {
        ItemMutation::Link {
            temp_id: temp.into(),
            parent: ItemRef::Temp(parent.into()),
            child,
            relation: relation.into(),
            types: Vec::new(),
            name: name.into(),
            properties,
            order: ItemOrderTarget::End,
        }
    };
    let result = library
        .apply(
            id(),
            None,
            vec![
                item("independent", WORK_TYPE.into(), Default::default()),
                item(
                    "artifact",
                    ARTIFACT_TYPE.into(),
                    [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            TimeField::FirstImport.property().into(),
                            BEFORE_MIDNIGHT.into(),
                        ),
                        (
                            TimeField::LatestImport.property().into(),
                            BEFORE_MIDNIGHT.into(),
                        ),
                    ]
                    .into(),
                ),
                link(
                    "artifact-link",
                    "independent",
                    ItemRef::Temp("artifact".into()),
                    WORK_ARTIFACT_RELATION,
                    "",
                    Default::default(),
                ),
                link(
                    "binding-link",
                    "artifact",
                    ItemRef::Id(file_id.into()),
                    ARTIFACT_FILE_RELATION,
                    "independent.jpg",
                    [
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            PRESENTATION_FACTS.into(),
                            serde_json::to_value(PresentationFacts {
                                original_name: Some("independent.jpg".into()),
                                ..Default::default()
                            })
                            .unwrap(),
                        ),
                    ]
                    .into(),
                ),
            ],
        )
        .await
        .unwrap();
    result.created_edges["binding-link"].clone()
}

type Visible = BTreeMap<String, (TrashMember, DirectoryKey, String)>;

async fn date_members(library: &Library) -> Visible {
    let view: ViewRef = date_type().identity;
    let views = library.views().unwrap();
    let plan = views.open(&view).await.unwrap();
    let mut dirs = vec![plan.root];
    let mut found = BTreeMap::new();
    while let Some(parent) = dirs.pop() {
        let page = Box::pin(views.page(ViewPageRequest {
            view: view.clone(),
            directory: parent.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 64,
        }))
        .await
        .unwrap();
        assert!(!page.has_more);
        for entry in page.entries {
            match (entry.identity, entry.target) {
                (_, ViewTarget::Directory { key }) => dirs.push(key),
                (
                    EntryIdentity::Representation {
                        work,
                        artifact,
                        binding,
                        file,
                        ..
                    },
                    ViewTarget::File { item },
                ) => {
                    let version = item.file.unwrap();
                    let member = TrashMember {
                        work_id: work,
                        artifact_id: artifact,
                        binding_id: binding.clone(),
                        file_id: file,
                        file: Some(PublicationFile {
                            hash: version.hash,
                            size: version.size,
                            media_type: version.media_type,
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    };
                    assert!(
                        found
                            .insert(binding, (member, parent.clone(), entry.name))
                            .is_none()
                    );
                }
                _ => panic!("unexpected date leaf"),
            }
        }
    }
    found
}

fn delete_request(member: &(TrashMember, DirectoryKey, String)) -> TrashMemberRequest {
    TrashMemberRequest {
        workspace_id: WORKSPACE.into(),
        command_id: id(),
        member: Some(member.0.clone()).into(),
        origin: Some(TrashOrigin {
            parent_json: serde_json::to_vec(&member.1).unwrap(),
            view_version: date_type().identity.version,
            name: member.2.clone(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

async fn delete(host: &HostFixture, request: &TrashMemberRequest) -> MemberTrashReceipt {
    host.cli(&["delete"], serde_json::to_vec(request).unwrap())
        .await
}

async fn restore(
    host: &HostFixture,
    key: &RecentlyDeletedKey,
    command: &str,
) -> MemberTrashReceipt {
    host.cli(
        &[
            "restore",
            &key.trash_id,
            "--deletion-revision",
            &key.deletion_revision.to_string(),
            "--command-id",
            command,
        ],
        Vec::new(),
    )
    .await
}

async fn contract(root: &Path, url: &str) {
    let host = HostFixture::open(root, url).await;
    let library = Library::local(host.owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();

    let path = root.join("input.jpg");
    std::fs::write(&path, CONTENT).unwrap();
    let manifest = host.files.import_file(path).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "image/jpeg".into(),
    };
    let before_id = publish_page(&library, &file, "before", BEFORE_MIDNIGHT).await;
    let after_id = publish_page(&library, &file, "after", AFTER_MIDNIGHT).await;
    let independent = independent_binding(&library, &before_id).await;
    let initial = date_members(&library).await;
    assert_eq!(initial.len(), 3);
    let before = initial
        .values()
        .find(|v| v.0.file_id == before_id && v.0.binding_id != independent)
        .unwrap();
    let after = initial.values().find(|v| v.0.file_id == after_id).unwrap();
    assert_eq!(before.0.work_id, after.0.work_id);
    for (page, day) in [(before, 2), (after, 3)] {
        assert!(page.1.groups.iter().any(|group| group.value
            == GroupValue::Date {
                key: DateGroupKey::Day {
                    year: 2026,
                    month: 12,
                    day
                },
            }));
    }

    let first = delete_request(before);
    let first_receipt = delete(&host, &first).await;
    let first_key = first_receipt.key.as_option().unwrap();
    assert_eq!(first_receipt, delete(&host, &first).await);
    let survivors = date_members(&library).await;
    assert!(!survivors.contains_key(&before.0.binding_id));
    assert_eq!(survivors[&after.0.binding_id], *after);
    assert_eq!(survivors[&independent], initial[&independent]);
    let mut reader = host.files.open_reader(&file.hash).await.unwrap();
    assert_eq!(&reader.read_at(0, file.size).unwrap()[..], CONTENT);
    drop(reader);

    let foreign = TrashScope::new(WORKSPACE, "another-library-user").unwrap();
    assert!(matches!(
        host.management
            .get_recently_deleted(&foreign, first_key.clone())
            .await,
        Err(Error::NotFound)
    ));

    let second_receipt = delete(&host, &delete_request(after)).await;
    assert_eq!(before.2, after.2);
    let first_page: RecentlyDeletedEntries = host.cli(&["list", "--limit", "1"], Vec::new()).await;
    assert_eq!(
        first_page.next_expiry_ms,
        Some(
            first_receipt
                .expires_at_ms
                .min(second_receipt.expires_at_ms)
        )
    );
    assert!(!first_page.next.is_empty());
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let next_page = RecentlyDeletedPage {
        workspace_id: WORKSPACE.into(),
        after: first_page.next.clone(),
        limit: 1,
        expected_revision: Some(first_page.revision),
        ..Default::default()
    };
    let second_page = host
        .management
        .list_recently_deleted(&scope, next_page.clone())
        .await
        .unwrap();
    assert_eq!(second_page.revision, first_page.revision);
    assert!(second_page.next.is_empty());
    let mut names = std::collections::BTreeMap::new();
    for row in first_page.entries.iter().chain(&second_page.entries) {
        let key = row.deletion.as_option().unwrap().key.as_option().unwrap();
        names.insert(key.trash_id.clone(), row.display_name.clone().unwrap());
    }
    assert_eq!(names[&first_key.trash_id], before.2);
    let other_name = &names[&second_receipt.key.as_option().unwrap().trash_id];
    assert!(other_name.ends_with(" (2).jpg"));
    assert!(
        !library
            .get(before.0.work_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert_eq!(
        date_members(&library).await.keys().collect::<Vec<_>>(),
        vec![&independent]
    );
    library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Restore {
                    item: ItemRef::Id(before.0.artifact_id.clone()),
                },
                ItemMutation::RestoreEdge {
                    edge_id: before.0.binding_id.clone(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(date_members(&library).await.len(), 1);

    let restore_id = id();
    let restored = restore(&host, first_key, &restore_id).await;
    assert!(matches!(
        host.management
            .list_recently_deleted(&scope, next_page)
            .await,
        Err(Error::Conflict)
    ));
    assert_eq!(date_members(&library).await[&before.0.binding_id], *before);
    assert!(
        !date_members(&library)
            .await
            .contains_key(&after.0.binding_id)
    );
    drop(library);
    host.close().await;

    let host = HostFixture::open(root, url).await;
    let list: RecentlyDeletedEntries = host.cli(&["list"], Vec::new()).await;
    assert_eq!(list.entries.len(), 1);
    assert_eq!(list.entries[0].deletion.as_option(), Some(&second_receipt));
    assert_eq!(list.entries[0].display_name.as_ref(), Some(other_name));
    assert!(list.revision > first_page.revision);
    let second_key = second_receipt.key.as_option().unwrap();
    let got: RecentlyDeletedEntry = host
        .cli(
            &[
                "get",
                &second_key.trash_id,
                "--deletion-revision",
                &second_key.deletion_revision.to_string(),
            ],
            Vec::new(),
        )
        .await;
    assert_eq!(got, list.entries[0]);
    assert_eq!(got.member.as_option(), Some(&after.0));
    assert_eq!(restored, restore(&host, first_key, &restore_id).await);
    assert_eq!(first_receipt, delete(&host, &first).await);
    let mut reader = host.files.open_reader(&file.hash).await.unwrap();
    assert_eq!(&reader.read_at(0, file.size).unwrap()[..], CONTENT);
    drop(reader);
    let library = Library::local(host.owner.clone(), WORKSPACE);
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(before.0.work_id.clone()),
            }],
        )
        .await
        .unwrap();
    restore(&host, second_key, &id()).await;
    assert!(
        !library
            .get(before.0.work_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert_eq!(
        date_members(&library).await,
        BTreeMap::from([(independent.clone(), initial[&independent].clone())])
    );
    drop(library);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cli_restores_one_original_cross_day_member_and_replays_after_reopen() {
    let temp = tempfile::Builder::new()
        .prefix("trash-")
        .tempdir_in("/tmp")
        .unwrap();
    let url = format!("sqlite:{}", temp.path().join("library.db").display());
    contract(temp.path(), &url).await;
    temp.close().unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_cli_recently_deleted_members() {
    let temp = tempfile::Builder::new()
        .prefix("trash-pg-")
        .tempdir_in("/tmp")
        .unwrap();
    let db =
        std::fs::read_to_string(std::env::var_os("TROVE_TEST_DATABASE_URL_FILE").unwrap()).unwrap();
    Owner::migrate(&db).await.unwrap();
    contract(temp.path(), &db).await;
    temp.close().unwrap();
}
