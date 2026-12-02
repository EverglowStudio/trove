use super::*;
use crate::{
    maintenance::{
        Command, DailyWindow, Finding, Operation, Plan, Reply, Run, RunState, Step, Wait,
    },
    rpc,
};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, WORK_ARTIFACT_RELATION, WORK_FILE_RELATION,
        WORK_TYPE, facts::MEDIA_ROLE,
    },
    views::presets::DATE_TYPE_VIEW,
};
use uuid::Uuid;
use weft_core::{files::FileStore, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::IngestRuntime;
use weft_plugin_host::Host;
use weft_storage::{
    Store,
    items::{LocalFileFact, LocalFileStatus},
};

mod crash;
mod process;
mod publication;
mod replica;

const WORKSPACE: &str = "expired-member-reclamation";
const WAIT: Duration = Duration::from_secs(45);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_reclamation_sqlite() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url = format!("sqlite:{}", root.path().join("library.sqlite").display());
    exercise(root.path(), &url, "sqlite").await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a fresh isolated PostgreSQL database URL file"]
async fn expired_reclamation_postgres() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE").unwrap();
    let url = fs::read_to_string(url_file).unwrap();
    exercise(root.path(), url.trim(), "postgres").await;
}

struct Node {
    platform: Arc<Store>,
    owner: Arc<Owner>,
    management: Arc<Management>,
    logging: Arc<Logging>,
    host: Arc<Host>,
    cas: FileStore,
    control: rpc::UnixClient,
    socket: PathBuf,
    stop: tokio_util::sync::CancellationToken,
    listener: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Node {
    async fn open(root: &Path, url: &str, initialize: bool) -> Self {
        Self::open_with_route(root, url, initialize, None).await
    }

    async fn open_with_route(
        root: &Path,
        url: &str,
        initialize: bool,
        route: Option<&weft_core::peer::RouteConfig>,
    ) -> Self {
        if initialize {
            Store::migrate(url).await.unwrap();
        }
        let platform = Arc::new(Store::open_existing(url).await.unwrap());
        let owner = Owner::open_existing_with_route(url, route).await.unwrap();
        let cas = FileStore::open(fixture_cas(root)).unwrap();
        owner.attach_files(cas.clone()).unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                owner.files().unwrap(),
                root.join("staging"),
                weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3000,
                    call_timeout: WAIT,
                    max_staging_bytes: 4 * 1024 * 1024,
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
        let stop = tokio_util::sync::CancellationToken::new();
        let socket = root.join(format!(
            "{}.sock",
            if initialize { "first" } else { "reopen" }
        ));
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let listener = tokio::spawn(rpc::serve_local(management.clone(), listener, stop.clone()));
        let control = rpc::connect(&socket).await.unwrap();
        Self {
            platform,
            owner,
            management,
            logging,
            host,
            cas,
            control,
            socket,
            stop,
            listener,
        }
    }

    async fn command(&self, command: Command) -> Reply {
        let response = self
            .control
            .maintenance(MaintenanceInput {
                json: serde_json::to_vec(&command).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        serde_json::from_slice(&response.json).unwrap()
    }

    async fn receipt(&self, deletion: &MemberTrashReceipt) -> ReclamationReceipt {
        let Reply::Reclamation(receipt) = self
            .command(Command::GetReclamation {
                trash_id: Uuid::parse_str(trash_id(deletion)).unwrap(),
            })
            .await
        else {
            panic!("expected a reclamation receipt")
        };
        receipt
    }

    async fn trigger(&self) -> Uuid {
        let id = Uuid::now_v7();
        let command = Command::PutPlan {
            plan: Plan {
                id,
                workspace_id: WORKSPACE.into(),
                node_id: self.owner.identity().into(),
                enabled: false,
                window: DailyWindow {
                    start_minute: 0,
                    duration_minutes: 1440,
                },
                interval_secs: 86_400,
                idle_secs: 1,
                minimum_free_bytes: 1,
                steps: vec![Step {
                    id: "expired".into(),
                    depends_on: vec![],
                    action: Operation::ReclaimExpired,
                }],
            },
            expected_revision: 0,
        };
        let reply = if let Some(binary) = std::env::var_os("TROVE_TEST_CLI") {
            use tokio::io::AsyncWriteExt;
            let mut cli = tokio::process::Command::new(binary)
                .arg("--socket")
                .arg(&self.socket)
                .args(["maintenance", "--stdin"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            cli.stdin
                .take()
                .unwrap()
                .write_all(&serde_json::to_vec(&command).unwrap())
                .await
                .unwrap();
            let output = cli.wait_with_output().await.unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            serde_json::from_slice(&output.stdout).unwrap()
        } else {
            self.command(command).await
        };
        let Reply::Plan(plan) = reply else {
            panic!("expected plan")
        };
        let Reply::Run(run) = self
            .command(Command::Trigger {
                id,
                expected_revision: plan.revision,
            })
            .await
        else {
            panic!("expected run")
        };
        run.id
    }

    async fn wait_for(&self, run_id: Uuid, ready: impl Fn(&Run) -> bool) -> Run {
        let mut tick = tokio::time::interval(Duration::from_millis(25));
        tokio::time::timeout(WAIT, async {
            loop {
                tick.tick().await;
                let Reply::Run(run) = self.command(Command::GetRun { run_id }).await else {
                    panic!("expected run")
                };
                if ready(&run) {
                    return run;
                }
                assert!(
                    !matches!(run.state, RunState::Failed | RunState::InputChanged),
                    "{run:?}"
                );
            }
        })
        .await
        .expect("reclamation transition")
    }

    async fn close(self) {
        self.stop.cancel();
        self.listener.await.unwrap().unwrap();
        fs::remove_file(&self.socket).unwrap();
        self.management.close().await.unwrap();
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

async fn exercise(root: &Path, url: &str, backend: &str) {
    let node = Node::open(root, url, true).await;
    let store = &node.management.store;
    let workspace = TrashScope::library_owner(WORKSPACE).unwrap();
    let second_workspace = TrashScope::library_owner("other-library").unwrap();
    let bytes = (0..(2 * 1024 * 1024))
        .map(|value| (value % 251) as u8)
        .collect::<Vec<_>>();
    let source = root.join("source");
    fs::write(&source, &bytes).unwrap();
    let file = node
        .owner
        .files()
        .unwrap()
        .import_file(&source)
        .await
        .unwrap();
    let member = new_member(&node.platform, &workspace, &file, None).await;
    let managed_file_id = member.member.as_option().unwrap().file_id.clone();
    let same_file = new_member(
        &node.platform,
        &workspace,
        &file,
        Some(managed_file_id.clone()),
    )
    .await;
    let other = new_member(&node.platform, &second_workspace, &file, None).await;
    let deadline = now_ms().unwrap() - 1000;
    let first = store
        .delete_member(&node.platform, &workspace, member, || {
            Ok(deadline - RETENTION_MS)
        })
        .await
        .unwrap();

    let reader = node
        .owner
        .files()
        .unwrap()
        .open_reader(&file.hash)
        .await
        .unwrap();
    let run_id = node.trigger().await;
    node.wait_for(run_id, |run| run.waiting == Some(Wait::Foreground))
        .await;
    drop(reader);
    let refused = node
        .wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(refused.steps[0].retained, 1);
    assert_eq!(
        node.receipt(&first).await.reason,
        Some(RetainedBecause::OtherReference)
    );
    assert_body(&node, &file).await;

    let recoverable = store
        .delete_member(&node.platform, &second_workspace, other.clone(), now_ms)
        .await
        .unwrap();
    let run_id = node.trigger().await;
    node.wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(
        node.receipt(&first).await.reason,
        Some(RetainedBecause::RecoverableMember)
    );
    store
        .restore_member(
            &node.platform,
            &second_workspace,
            RestoreMemberRequest {
                command_id: id(),
                key: recoverable.key,
                ..Default::default()
            },
            now_ms,
        )
        .await
        .unwrap();
    let mut other = other;
    other.command_id = id();
    let other = store
        .delete_member(&node.platform, &second_workspace, other, || {
            Ok(deadline - RETENTION_MS)
        })
        .await
        .unwrap();
    let same = store
        .delete_member(&node.platform, &workspace, same_file, || {
            Ok(deadline - RETENTION_MS)
        })
        .await
        .unwrap();
    let before_expiry = RestoreMemberRequest {
        command_id: id(),
        key: first.key.clone(),
        ..Default::default()
    };
    assert!(matches!(
        store
            .restore_member(&node.platform, &workspace, before_expiry, || Ok(deadline))
            .await,
        Err(Error::TrashExpired)
    ));
    node.platform
        .item_set_file_choice(
            &workspace.space(),
            &managed_file_id,
            Some("reclamation-fixture-peer"),
            true,
        )
        .await
        .unwrap();
    let run_id = node.trigger().await;
    node.wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(
        node.receipt(&first).await.reason,
        Some(RetainedBecause::Selected)
    );
    node.platform
        .item_set_file_choice(&workspace.space(), &managed_file_id, None, false)
        .await
        .unwrap();

    let unobserved = FileStore::open(node.cas.root())
        .unwrap()
        .open_reader(&file.hash)
        .unwrap();
    let run_id = node.trigger().await;
    node.wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(
        node.receipt(&first).await.reason,
        Some(RetainedBecause::Busy)
    );
    drop(unobserved);

    let blob = named(node.cas.root(), "objects", &file.hash);
    let manifest = named(node.cas.root(), "manifests", &file.hash);
    let volume = node.cas.root().parent().unwrap().to_owned();
    let link = volume.join("outside-library");
    fs::hard_link(&blob, &link).unwrap();
    let inode = fs::metadata(&link).unwrap();
    assert_eq!(inode.nlink(), 2);
    let detached = volume.join("detached");
    fs::rename(node.cas.root(), &detached).unwrap();
    let run_id = node.trigger().await;
    node.wait_for(run_id, |run| {
        run.waiting == Some(Wait::ObservationUnavailable)
    })
    .await;
    let available_before = available(&volume);
    fs::rename(&detached, node.cas.root()).unwrap();
    let flushed = node
        .wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(flushed.steps[0].bytes, file.size);
    assert!(!blob.exists() && !manifest.exists());
    let available_after = available(&volume);
    let retained = fs::metadata(&link).unwrap();
    assert_eq!(
        (retained.dev(), retained.ino(), retained.nlink()),
        (inode.dev(), inode.ino(), 1)
    );
    assert_eq!(
        blake3::hash(&fs::read(&link).unwrap()).to_hex().as_str(),
        file.hash
    );
    let first_receipt = node.receipt(&first).await;
    assert_eq!(first_receipt.state, ReclamationState::Released);
    assert_eq!(first_receipt.logical_bytes(), file.size);
    assert_eq!(first_receipt.allocated_bytes(true), inode.blocks() * 512);
    for deletion in [&same, &other] {
        let receipt = node.receipt(deletion).await;
        assert_eq!(receipt.state, ReclamationState::Released);
        assert_eq!(receipt.credited_trash_id, first_receipt.trash_id);
        assert_eq!(receipt.logical_bytes(), 0);
    }
    let local = node
        .owner
        .item_file_state(workspace.space(), managed_file_id.clone())
        .await
        .unwrap();
    assert_eq!(local.status, LocalFileStatus::Missing);
    let Reply::Report(report) = node
        .command(Command::Report {
            run_id,
            after: None,
            limit: 16,
        })
        .await
    else {
        panic!("expected report")
    };
    assert!(
        report
            .entries
            .iter()
            .any(|entry| entry.finding == Finding::Reclaimed)
    );

    // Reopen the same node, then recreate the same bytes without a new deletion.
    crash::exercise_crashes(node, root, url, backend).await;
    let node = Node::open(root, url, false).await;
    assert_eq!(node.receipt(&first).await, first_receipt);
    assert_eq!(
        node.owner
            .files()
            .unwrap()
            .import_file(&source)
            .await
            .unwrap(),
        file
    );
    let run_id = node.trigger().await;
    let replay = node
        .wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(replay.steps[0].processed, 0);
    assert_body(&node, &file).await;
    assert_eq!(node.receipt(&first).await, first_receipt);
    println!(
        "RECLAMATION backend={backend} external_inode={} external_blocks_bytes={} logical_bytes={} measured_available_delta={} released_manifest_blocks_bytes={}",
        inode.ino(),
        inode.blocks() * 512,
        file.size,
        i128::from(available_after) - i128::from(available_before),
        first_receipt.allocated_bytes(false)
    );
    Box::pin(publication::exercise(&node, root, &workspace, backend)).await;
    node.close().await;
}

async fn assert_body(node: &Node, file: &Manifest) {
    assert_eq!(
        node.owner
            .files()
            .unwrap()
            .open_reader(&file.hash)
            .await
            .unwrap()
            .manifest(),
        file
    );
}

fn available(root: &Path) -> u64 {
    let disk = rustix::fs::statvfs(root).unwrap();
    disk.f_bavail.saturating_mul(disk.f_frsize)
}

fn fixture_cas(root: &Path) -> PathBuf {
    let Some(volume) = std::env::var_os("TROVE_TEST_RECLAMATION_VOLUME") else {
        return root.join("cas");
    };
    let volume = PathBuf::from(volume);
    assert!(volume.is_absolute());
    assert_ne!(
        fs::metadata(&volume).unwrap().dev(),
        fs::metadata(root).unwrap().dev()
    );
    let fixture = blake3::hash(root.as_os_str().as_encoded_bytes()).to_hex();
    volume.join(fixture.as_str()).join("cas")
}

fn named(root: &Path, group: &str, hash: &str) -> PathBuf {
    root.join(group)
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash)
}

fn id() -> String {
    Uuid::now_v7().to_string()
}

fn trash_id(deletion: &MemberTrashReceipt) -> &str {
    &deletion.key.as_option().unwrap().trash_id
}

async fn new_member(
    platform: &Store,
    scope: &TrashScope,
    file: &Manifest,
    reuse: Option<String>,
) -> TrashMemberRequest {
    let value = ItemFile {
        hash: file.hash.clone(),
        size: file.size,
        media_type: "image/jpeg".into(),
    };
    let space = scope.space();
    let create = |temp: &str, types, kind, file, properties| ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types,
        title: format!("{temp}.jpg"),
        properties,
        file,
    };
    let file_ref = reuse
        .clone()
        .map(ItemRef::Id)
        .unwrap_or(ItemRef::Temp("file".into()));
    let mut mutations = vec![
        create(
            "work",
            vec![WORK_TYPE.into()],
            ItemContentKind::Metadata,
            None,
            Default::default(),
        ),
        create(
            "artifact",
            vec![ARTIFACT_TYPE.into()],
            ItemContentKind::Metadata,
            None,
            [(MEDIA_ROLE.into(), "primary".into())].into(),
        ),
    ];
    if reuse.is_none() {
        mutations.push(create(
            "file",
            vec![],
            ItemContentKind::File,
            Some(value.clone()),
            Default::default(),
        ));
    }
    let link = |key: &str, parent: &str, child, relation: &str| ItemMutation::Link {
        temp_id: key.into(),
        parent: ItemRef::Temp(parent.into()),
        child,
        relation: relation.into(),
        types: vec![],
        name: key.into(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    };
    mutations.extend([
        link(
            "member",
            "work",
            ItemRef::Temp("artifact".into()),
            WORK_ARTIFACT_RELATION,
        ),
        link(
            "binding",
            "artifact",
            file_ref.clone(),
            ARTIFACT_FILE_RELATION,
        ),
        link("alias", "work", file_ref, WORK_FILE_RELATION),
    ]);
    let created = platform
        .item_mutate(&space, &id(), None, &mutations)
        .await
        .unwrap();
    let file_id = reuse.unwrap_or_else(|| created.created_items["file"].clone());
    platform
        .item_record_file_fact(
            &space,
            &file_id,
            &LocalFileFact {
                hash: value.hash.clone(),
                size: value.size,
                status: LocalFileStatus::Ready,
                verified_bytes: value.size,
            },
            false,
        )
        .await
        .unwrap();
    TrashMemberRequest {
        workspace_id: space.workspace_id.clone(),
        command_id: id(),
        member: Some(TrashMember {
            work_id: created.created_items["work"].clone(),
            artifact_id: created.created_items["artifact"].clone(),
            binding_id: created.created_edges["binding"].clone(),
            file_id,
            file: Some(PublicationFile {
                hash: value.hash,
                size: value.size,
                media_type: value.media_type,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .into(),
        origin: Some(TrashOrigin {
            view_version: 1,
            name: "member.jpg".into(),
            parent_json: serde_json::to_vec(&DirectoryKey {
                library: space,
                view: DATE_TYPE_VIEW.into(),
                node: "fixture".into(),
                groups: Vec::new(),
            })
            .unwrap(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}
