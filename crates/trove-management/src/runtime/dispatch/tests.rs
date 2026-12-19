use super::*;
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_plugin_host::{Endpoint, Executable};

mod drain;

const WAIT: Duration = Duration::from_secs(15);

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct Fixture {
    root: tempfile::TempDir,
    manager: Arc<Management>,
    owner: Arc<Owner>,
    files: Arc<ManagedFiles>,
    host: Arc<Host>,
}

impl Fixture {
    async fn local() -> Self {
        let root = tempfile::Builder::new()
            .prefix("dispatch-")
            .tempdir_in("/tmp")
            .unwrap();
        let url = format!("sqlite:{}", root.path().join("state.db").display());
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let owner = Owner::open(&url).await.unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let host = Arc::new(Host::new());
        let routes = weft_route::attach_routes(&owner, None, host.capacity())
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                weft_ingest::Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 3000,
                    call_timeout: WAIT,
                    max_staging_bytes: 1 << 20,
                },
            )
            .await
            .unwrap(),
        );
        let manager = Management::new(
            store,
            platform,
            ingest,
            host.clone(),
            Some(routes),
            Arc::new(Logging::open(root.path().join("logs"), "warn").unwrap()),
        );
        manager
            .enable_route(RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
        Self {
            root,
            manager,
            owner,
            files,
            host,
        }
    }

    async fn open(gate: Option<&Path>) -> Self {
        let fixture = Self::local().await;
        let mut exe = Executable::new(std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap());
        exe.env
            .insert("WEFT_FIXTURE_FILE_BYTES".into(), "1024".into());
        if let Some(gate) = gate {
            exe.env.insert(
                "WEFT_FIXTURE_FRAME_GATE".into(),
                gate.as_os_str().to_owned(),
            );
        }
        fixture
            .manager
            .register(
                Registration {
                    plugin_id: "fixture".into(),
                    artifact: "fixture-v1".into(),
                    endpoint: Endpoint::Executable(exe),
                    startup_timeout: WAIT,
                    shutdown_timeout: WAIT,
                },
                None,
            )
            .await
            .unwrap();
        fixture
    }

    async fn mutate(&self, value: record::Value) {
        self.manager
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(value),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    async fn source(&self, remote: &str) -> String {
        let source_id = id();
        self.mutate(record::Value::Source(
            Source {
                id: source_id.clone(),
                workspace_id: "test".into(),
                provider: "fixture".into(),
                execution_node_id: self.manager.store.node_id.clone(),
                remote_id: remote.into(),
                label: "file".into(),
                entry_name: remote.into(),
                enabled: true,
                ..Default::default()
            }
            .into(),
        ))
        .await;
        source_id
    }

    async fn close(self) {
        self.manager.close().await.unwrap();
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        drop(self.manager);
        drop(self.root);
    }
}

fn submit(source: &str, start: bool) -> Submit {
    Submit {
        command_id: id(),
        source_id: source.into(),
        artifact: "fixture-v1".into(),
        max_file_bytes: 1 << 20,
        start: Some(start),
        ..Default::default()
    }
}

fn direct(command: &str) -> Start {
    Start {
        command_id: command.into(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

async fn wait_job(manager: &Management, command: &str) -> Job {
    tokio::time::timeout(WAIT, async {
        loop {
            match manager.job(command).await {
                Ok(_) => break,
                Err(Error::NotFound) => tokio::task::yield_now().await,
                Err(error) => panic!("{error}"),
            }
        }
        manager.wait(command).await.unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the real protocol fixture executable"]
async fn dropped_submit_and_released_capacity_dispatch_without_another_submit() {
    let f = Fixture::open(None).await;
    let source = f.source("file-0").await;
    let first = submit(&source, true);
    let first_id = first.command_id.clone();
    // Hold the write lock until the caller has sent its request and dropped the response.
    let tx = f.manager.store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let mut caller = Box::pin(f.manager.submit(first));
    assert!(futures::poll!(caller.as_mut()).is_pending());
    drop(caller);
    tx.commit().await.unwrap();
    assert_eq!(wait_job(&f.manager, &first_id).await.state, "completed");

    let second = submit(&source, true);
    let second_id = second.command_id.clone();
    let key = store::job_key(&second_id).unwrap();
    let mut reservations = Vec::new();
    {
        let mut admission = f.manager.admission.lock().unwrap();
        while admission.execution_capacity(&second_id).is_ok() {
            let reservation = id();
            let (complete, done) =
                Owned::channel(weft_core::CancellationToken::new(), completion_lost);
            admission.executions.insert(
                reservation.clone(),
                Execution {
                    recovered_placement: None,
                    done,
                    cancel: CancellationToken::new(),
                    pause: CancellationToken::new(),
                    progress: progress::ProgressState::new(&key, &f.manager.store.node_id),
                    handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                },
            );
            reservations.push((reservation, complete));
        }
    }
    assert_eq!(f.manager.submit(second).await.unwrap().state, "pending");
    {
        let mut admission = f.manager.admission.lock().unwrap();
        for (reservation, _complete) in reservations {
            admission.executions.remove(&reservation);
        }
    }
    assert_eq!(wait_job(&f.manager, &second_id).await.state, "completed");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the real protocol fixture executable"]
async fn rejected_start_preserves_selectors_and_ephemeral_start_clears_them() {
    let directory = tempfile::Builder::new()
        .prefix("gate-")
        .tempdir_in("/tmp")
        .unwrap();
    let path = directory.path().join("frames");
    let gate = tokio::net::UnixListener::bind(&path).unwrap();
    let f = Fixture::open(Some(&path)).await;
    let source = f.source("file-0").await;
    let input = submit(&source, false);
    let command = input.command_id.clone();
    f.manager.submit(input).await.unwrap();
    let selection = direct(&command);
    let first = f.manager.start(selection.clone()).await.unwrap();
    let (mut socket, _) = tokio::time::timeout(WAIT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(socket.read_u64().await.unwrap(), 1024);
    let mut duplicate = selection.clone();
    duplicate.anonymous = false;
    duplicate.account_id = Some(id());
    assert!(matches!(
        f.manager.start(duplicate).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        f.manager
            .store
            .binding(&command)
            .await
            .unwrap()
            .recovery_start,
        Some(selection.clone())
    );
    f.manager.pause(&command).await.unwrap();
    first.wait().await.unwrap();
    drop(socket);

    let mut ephemeral = selection;
    ephemeral.context_json = br#"{"ephemeral":"test"}"#.to_vec();
    let run = f.manager.start(ephemeral).await.unwrap();
    assert!(
        f.manager
            .store
            .binding(&command)
            .await
            .unwrap()
            .recovery_start
            .is_none()
    );
    assert!(!f.manager.job(&command).await.unwrap().paused_by_user);
    let (mut socket, _) = tokio::time::timeout(WAIT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(socket.read_u64().await.unwrap(), 1024);
    socket.write_u8(1).await.unwrap();
    assert_eq!(run.wait().await.unwrap().state, "completed");
    f.close().await;
}
