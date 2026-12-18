//! Frozen SQLite source -> existing NAS workspace -> same saved date View on Mac.
#[path = "date_finder.rs"]
pub(super) mod finder;
#[path = "date_subscription.rs"]
mod subscription;
use super::{
    NasHost, import_local, remote_read,
    support::{self, WAIT, id},
};
use serde_json::{Value, json};
use std::{fs, path::Path};
use tokio::process::Command;
use trove_core::library::{
    ItemContentKind, ItemMutation, ItemQuery, ItemQueryScope, Library,
    catalog::{ARTIFACT_FILE_RELATION, facts::TimeField},
    views::{
        CREATED_VIEW, ViewEntry, ViewLookupRequest, ViewPageRequest, ViewSpec, ViewTarget, presets,
    },
};
use trove_host::{TroveHost, mount};
use weft_core::{
    CancellationToken,
    files::Manifest,
    items::{DIRECTORY_TYPE, ItemVersion},
    service::Owner,
};
use weft_file_cache::{FileCache, Priority, ReadPeer};

async fn checked(command: &mut Command) -> Vec<u8> {
    let output = tokio::time::timeout(WAIT, command.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "fixture command failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

async fn merge_frozen_source(root: &Path, pg_file: &Path, historical_bytes: &Path) -> Value {
    let importer = std::env::var_os("TROVE_TEST_IMPORT_BINARY")
        .expect("build the product metadata_import executable");
    let prepare = std::env::var_os("TROVE_TEST_IMPORT_FIXTURE")
        .expect("build the candidate fixture test executable");
    let fixture = root.join("frozen");
    checked(
        Command::new(prepare)
            .args(["--ignored", "candidate_tests::candidate_fixture_prepare"])
            .env("TROVE_METADATA_TEST_BIN", &importer)
            .env("TROVE_METADATA_FIXTURE_BYTES", historical_bytes)
            .env("TROVE_METADATA_FIXTURE_DIR", &fixture)
            .env("TROVE_METADATA_TEST_POSTGRES_URL_FILE", pg_file),
    )
    .await;
    let seed: Value =
        serde_json::from_slice(&fs::read(fixture.join("seed.json")).unwrap()).unwrap();
    assert_ne!(
        seed["source_id"].as_str().unwrap(),
        seed["workspace_id"].as_str().unwrap()
    );
    for op in ["import", "audit", "reopen"] {
        let bytes = checked(
            Command::new(&importer)
                .arg(op)
                .arg("--source")
                .arg(fixture.join("source.sqlite"))
                .arg("--data-root")
                .arg(fixture.join("journal"))
                .arg("--candidate-postgres")
                .arg(fixture.join("candidate.json")),
        )
        .await;
        let receipt: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(receipt["status"], "passed");
        assert_eq!(receipt["result"]["workspace_id"], seed["workspace_id"]);
    }
    seed
}

pub(super) async fn catch_up(owner: &Owner, library: &Library, target: ItemVersion) {
    let mut changes = owner.changes();
    tokio::time::timeout(WAIT, async {
        loop {
            changes.borrow_and_update().clone().unwrap();
            let seen = library.state().await.unwrap().applied_version;
            if target.iter().all(|wanted| {
                seen.iter()
                    .any(|got| got.peer_id == wanted.peer_id && got.counter >= wanted.counter)
            }) {
                return;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("Mac did not receive the NAS commits");
}

pub(super) async fn dated_files(library: &Library, view_id: &str, day: &str) -> Vec<ViewEntry> {
    let views = library.view_store();
    let plan = views.open_mount(view_id.into()).await.unwrap();
    let mut directory = plan.root;
    for name in [day, "other"] {
        let entry = views
            .lookup_mount(
                view_id.into(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    generation: plan.generation.clone(),
                    directory,
                    name: name.into(),
                },
            )
            .await
            .unwrap()
            .entry
            .unwrap_or_else(|| panic!("missing date-type component {name}"));
        let ViewTarget::Directory { key } = entry.target else {
            panic!("expected directory {name}")
        };
        directory = key;
    }
    let page = views
        .page_mount(
            view_id.into(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                generation: Some(plan.generation.clone()),
                directory: directory.clone(),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    for entry in &page.entries {
        let exact = views
            .lookup_mount(
                view_id.into(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    generation: plan.generation.clone(),
                    directory: directory.clone(),
                    name: entry.name.clone(),
                },
            )
            .await
            .unwrap()
            .entry;
        assert_eq!(exact.as_ref(), Some(entry));
    }
    page.entries
}

pub(super) async fn file_at_date(
    library: &Library,
    view_id: &str,
    day: &str,
    file_id: &str,
) -> ViewEntry {
    let mut matches = dated_files(library, view_id, day)
        .await
        .into_iter()
        .filter(|entry| matches!(&entry.target, ViewTarget::File { item } if item.id == file_id));
    let entry = matches.next().expect("missing file in its dated directory");
    assert!(matches.next().is_none());
    entry
}

async fn read_entry(cache: &FileCache, peer: &ReadPeer, entry: &ViewEntry, expected: &[u8]) {
    let ViewTarget::File { item } = &entry.target else {
        panic!("expected a file")
    };
    let file = item.file.as_ref().unwrap();
    let version = Manifest {
        hash: file.hash.clone(),
        size: file.size,
    };
    assert_eq!(version.hash, blake3::hash(expected).to_hex().as_str());
    assert_eq!(cache.coverage(&version).unwrap().cached_bytes, 0);
    let reader = cache.open_remote(version, peer.clone(), 60).unwrap();
    let task = reader
        .read_at(0, file.size, Priority::Foreground, CancellationToken::new())
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, task.wait())
            .await
            .unwrap()
            .unwrap()
            .as_slice(),
        expected
    );
    reader.close().await.unwrap();
}

pub(super) async fn imported_day(owner: &Owner, library: &Library, file_id: &str) -> String {
    let mut changes = owner.changes();
    let millis = tokio::time::timeout(WAIT, async {
        loop {
            changes.borrow_and_update().clone().unwrap();
            let members = library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Parents {
                            child: file_id.into(),
                            relation: ARTIFACT_FILE_RELATION.into(),
                        },
                        predicate: Default::default(),
                        order: vec![],
                    },
                    String::new(),
                    2,
                )
                .await
                .unwrap();
            if let [entry] = members.entries.as_slice() {
                let member = library.catalog().get(entry.item.id.clone()).await.unwrap();
                return member.properties[TimeField::LatestImport.property()]
                    .as_i64()
                    .unwrap();
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("local-import member was not projected");
    let day = checked(
        Command::new("/bin/date")
            .env("TZ", "Asia/Shanghai")
            .arg("-r")
            .arg((millis / 1000).to_string())
            .arg("+%Y-%m-%d"),
    )
    .await;
    String::from_utf8(day).unwrap().trim().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable PG, the metadata_import product/candidate fixture, management SDK fixture and local-import provider"]
async fn a_frozen_file_and_new_ingest_share_one_saved_date_view_on_a_cold_mac() {
    Box::pin(round_trip(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the signed weftfs test window, an unlocked Finder, a disposable PG and the Finder observation tool"]
async fn signed_date_volume_displays_and_reads_two_subscribed_files_before_completion() {
    Box::pin(round_trip(true)).await;
}

async fn round_trip(signed: bool) {
    const OLD: &[u8] = b"frozen historical bytes";
    const NEW: &[u8] = b"new local-import bytes";
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let root = temp.path();
    let mut input = support::input(root);
    NasHost::initialize(input.config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let historical_bytes = root.join("old.bin");
    support::write(&historical_bytes, OLD);
    let seed = merge_frozen_source(root, &input.config.database_url_file, &historical_bytes).await;
    let workspace = seed["workspace_id"].as_str().unwrap();
    input.config.workspace_id = workspace.into();
    let historical_file = seed["file_id"].as_str().unwrap();
    let nas = NasHost::open(input.config).await.unwrap();
    assert_eq!(nas.owner().identity(), seed["owner_id"].as_str().unwrap());
    let library = Library::local(nas.owner(), workspace);
    let manifest = nas
        .owner()
        .files()
        .unwrap()
        .import_file(historical_bytes)
        .await
        .unwrap();
    assert_eq!(manifest.hash, seed["hash"].as_str().unwrap());
    nas.owner()
        .item_mark_local_ready(library.space(), historical_file.into())
        .await
        .unwrap();
    library.view_store().initialize().await.unwrap();
    let events = subscription::register(&nas, root).await;
    let definition = presets::date_type_with_providers(&nas.management().provider_views().await);
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = library
        .view_store()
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
    let mount_root = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["root"]
        .clone();
    let pair = support::pair_file_for(
        root,
        &format!("https://{}", nas.endpoints().unwrap().listen),
        workspace,
    );
    let mapping = root.join("mount-peer.json");
    support::write(
        &mapping,
        &serde_json::to_vec(&json!({
            "local_workspace_id":workspace, "remote_workspace_id":workspace,
            "expected_node_id":nas.owner().identity(), "pair_file":pair,
        }))
        .unwrap(),
    );
    let mac_root = root.join("mac");
    TroveHost::initialize(support::mac(&mac_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let mut peer = remote_read::read(&mapping, workspace, true).unwrap();
    let mac = TroveHost::open_for_mount(support::mac(&mac_root), None, peer.metadata_route())
        .await
        .unwrap();
    let local_owner = mac.files().owner();
    let session = peer.start_metadata(&local_owner).await.unwrap().unwrap();
    mount::wait_for_inputs(&mac, workspace, &mount_root, &[&view], WAIT)
        .await
        .unwrap();
    let replica = Library::local(local_owner.clone(), workspace);
    catch_up(
        &local_owner,
        &replica,
        library.state().await.unwrap().applied_version,
    )
    .await;
    let old = file_at_date(&replica, &view, "2026-06-02", historical_file).await;
    assert!(old.name.ends_with("old.bin"));
    let cache = FileCache::open(root.join("cache"), Default::default()).unwrap();
    read_entry(&cache, peer.volume.read_peer(), &old, OLD).await;

    let directory = root.join("source");
    fs::create_dir(&directory).unwrap();
    support::write(&directory.join("new.bin"), NEW);
    let (_, mappings) = import_local(&nas, workspace, &directory, NEW.len()).await;
    let new_file = &mappings
        .mappings
        .iter()
        .find(|item| !item.directory)
        .unwrap()
        .item_id;
    let day = imported_day(&nas.owner(), &library, new_file).await;
    catch_up(
        &local_owner,
        &replica,
        library.state().await.unwrap().applied_version,
    )
    .await;
    let current = file_at_date(&replica, &view, &day, new_file).await;
    assert!(current.name.starts_with("lc") && current.name.ends_with("new.bin"));
    read_entry(&cache, peer.volume.read_peer(), &current, NEW).await;
    assert_eq!(
        file_at_date(&replica, &view, "2026-06-02", historical_file).await,
        old
    );
    let observe = async |folder: Option<(&Path, &finder::Volume)>| {
        Box::pin(subscription::observe(
            &nas,
            &replica,
            &local_owner,
            &view,
            peer.volume.read_peer(),
            root,
            events,
            folder,
        ))
        .await;
    };
    if signed {
        let volume = finder::Volume::new(&mapping, workspace, &mount_root, &view)
            .await
            .unwrap();
        let session = volume
            .mounted(true, async |mounted| {
                let folder = mounted.join("date-type").join(&day).join("other");
                observe(Some((&folder, &volume))).await;
                Ok(())
            })
            .await
            .unwrap();
        volume.verify_finder_cache().await.unwrap();
        let reopened = volume
            .mounted(false, async |mounted| {
                let folder = mounted.join("date-type").join(&day).join("other");
                for (source, body) in subscription::samples() {
                    assert_eq!(
                        tokio::fs::read(folder.join(format!("fx.Sample room {source}.bin")))
                            .await?,
                        body
                    );
                }
                Ok(())
            })
            .await
            .unwrap();
        assert_ne!(session, reopened);
    } else {
        observe(None).await;
    }
    cache.close().await.unwrap();
    session.close().await.unwrap();
    mac.close().await.unwrap();
    peer.volume.close().await;
    nas.close().await.unwrap();
}
