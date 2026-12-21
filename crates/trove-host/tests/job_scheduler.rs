#![cfg(unix)]
use nix::{
    sys::signal::{Signal, killpg},
    time::{ClockId, clock_gettime},
    unistd::Pid,
};
use std::{
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::Command,
};
use trove_host::{Config, TroveHost};
use trove_management::{Management, api::*};
use weft_plugin_host::{Endpoint, Executable, Registration};

const WAIT: Duration = Duration::from_secs(15);
fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn open(root: &Path, initialize: bool, gate: Option<&Path>) -> std::sync::Arc<TroveHost> {
    let config = Config {
        files: weft_file_host::Config {
            data_root: root.join("library"),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(90),
                max_staging_bytes: 32 << 20,
            },
        },
        routes: None,
    };
    let host = if initialize {
        TroveHost::initialize(config).await
    } else {
        TroveHost::open(config).await
    }
    .unwrap();
    if initialize {
        host.management()
            .enable_route(RouteEnable {
                node_id: "direct".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    for provider in ["scheduler-a", "scheduler-b"] {
        let mut exe = Executable::new(
            std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").expect("protocol fixture binary"),
        );
        exe.env.insert("WEFT_FIXTURE_ID".into(), provider.into());
        exe.env
            .insert("WEFT_FIXTURE_FILE_BYTES".into(), "65536".into());
        if let Some(gate) = gate {
            exe.env
                .insert("WEFT_FIXTURE_FRAME_GATE".into(), gate.as_os_str().into());
        }
        host.management()
            .register(
                Registration {
                    plugin_id: provider.into(),
                    artifact: "fixture-v1".into(),
                    endpoint: Endpoint::Executable(exe),
                    startup_timeout: WAIT,
                    shutdown_timeout: WAIT,
                },
                None,
            )
            .await
            .unwrap();
    }
    host
}
async fn mutate(m: &Management, value: record::Value) {
    m.store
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
async fn source(host: &TroveHost, index: usize) -> String {
    let source = Source {
        id: id(),
        workspace_id: "scheduler".into(),
        provider: if index.is_multiple_of(2) {
            "scheduler-a".into()
        } else {
            "scheduler-b".into()
        },
        execution_node_id: host.files().owner().identity().to_owned(),
        remote_id: format!("file-{index}"),
        label: format!("File {index}"),
        entry_name: format!("file-{index}"),
        enabled: true,
        ..Default::default()
    };
    let key = source.id.clone();
    mutate(&host.management(), record::Value::Source(source.into())).await;
    key
}
fn submit(source: String, start: Option<bool>) -> Submit {
    Submit {
        command_id: id(),
        source_id: source,
        artifact: "fixture-v1".into(),
        max_file_bytes: 1 << 20,
        start,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "owned subprocess for the native crash recovery contract"]
async fn host_worker() {
    let root = PathBuf::from(std::env::var_os("TROVE_SCHEDULER_ROOT").unwrap());
    let path = root.join("gate");
    let holding = std::env::var("TROVE_SCHEDULER_PASS").unwrap() == "first";
    let gate = if holding {
        Some(tokio::net::UnixListener::bind(&path).unwrap())
    } else {
        None
    };
    let host = open(&root, holding, holding.then_some(path.as_path())).await;
    let management = host.management();
    if let Some(gate) = gate {
        let mut commands = Vec::new();
        for index in 0..4 {
            let request = submit(source(&host, index).await, (index == 3).then_some(false));
            commands.push(request.command_id.clone());
            management.submit(request).await.unwrap();
        }
        let paused = management.pause(&commands[3]).await.unwrap();
        assert!(paused.paused_by_user);
        assert_eq!(paused.state, "paused");
        let mut parked = Vec::new();
        for _ in 0..3 {
            let (mut socket, _) = tokio::time::timeout(WAIT, gate.accept())
                .await
                .unwrap()
                .unwrap();
            assert!(socket.read_u64().await.unwrap() > 0);
            parked.push(socket);
        }
        for id in &commands[..3] {
            assert_eq!(management.job(id).await.unwrap().state, "running");
        }
        std::fs::write(
            root.join("commands.json"),
            serde_json::to_vec(&commands).unwrap(),
        )
        .unwrap();
        println!("THREE_RUNNING");
        std::future::pending::<()>().await;
    } else {
        let commands: Vec<String> =
            serde_json::from_slice(&std::fs::read(root.join("commands.json")).unwrap()).unwrap();
        for id in &commands[..3] {
            let job = tokio::time::timeout(WAIT, management.wait(id))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (job.state.as_str(), job.attempt, job.published_files),
                ("completed", Some(2), 1)
            );
        }
        let paused = management.job(&commands[3]).await.unwrap();
        assert_eq!(
            (paused.state.as_str(), paused.paused_by_user, paused.attempt),
            ("paused", true, Some(0))
        );
        println!("THREE_RECOVERED");
        host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "SIGKILLs a host with an admitted placement and a created-only placement"]
async fn interrupted_placement_recovers_after_real_host_kill() {
    let root = tempfile::Builder::new()
        .prefix("s1-p-")
        .tempdir_in("/tmp")
        .unwrap();
    kill_restart(
        root.path(),
        "placement_worker",
        "PLACEMENT_RUNNING",
        "PLACEMENT_RECOVERED",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "owned child for the placement restart contract"]
async fn placement_worker() {
    use trove_management::placement::{PlacementIntent, PlacementKey, Processing};
    use weft_ingest::jobs::{JobKey, SourceTarget};
    let root = PathBuf::from(std::env::var_os("TROVE_SCHEDULER_ROOT").unwrap());
    let path = root.join("gate");
    let holding = std::env::var("TROVE_SCHEDULER_PASS").unwrap() == "first";
    let gate = holding.then(|| tokio::net::UnixListener::bind(&path).unwrap());
    let host = open(&root, holding, holding.then_some(path.as_path())).await;
    let m = host.management();
    let placement = host.execution_placement().unwrap();
    let keys = root.join("placement-keys.json");
    if let Some(gate) = gate {
        let node = host.files().owner().identity().to_owned();
        let key = PlacementKey {
            execution_node_id: node.clone(),
            job: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
        };
        let mut intent = PlacementIntent {
            key: key.clone(),
            source_id: source(&host, 0).await,
            expected_source_revision: 1,
            artifact: "fixture-v1".into(),
            max_file_bytes: 1 << 20,
            expected_root: SourceTarget {
                public_metadata: Vec::new(),
                id: "file-0".into(),
                name: "File 0".into(),
                version: "synthetic-v1".into(),
                size: Some(65536),
                directory: false,
            },
            save_node_ids: vec![node],
            processing: Processing::Original,
        };
        placement.submit(intent.clone()).await.unwrap();
        intent.key.job.command_id = id();
        placement.submit(intent.clone()).await.unwrap();
        placement
            .run(
                &key,
                Start {
                    command_id: key.job.command_id.clone(),
                    anonymous: true,
                    route: Some(RouteChoice {
                        selection: Some(route_choice::Selection::Direct(true)),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (mut socket, _) = tokio::time::timeout(WAIT, gate.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(socket.read_u64().await.unwrap(), 65536);
        std::fs::write(keys, serde_json::to_vec(&[key, intent.key]).unwrap()).unwrap();
        println!("PLACEMENT_RUNNING");
        std::future::pending::<()>().await;
    } else {
        let [admitted, created]: [PlacementKey; 2] =
            serde_json::from_slice(&std::fs::read(keys).unwrap()).unwrap();
        let job = tokio::time::timeout(WAIT, m.wait(&admitted.job.command_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (job.state.as_str(), job.attempt, job.published_files),
            ("completed", Some(2), 1)
        );
        assert!(
            placement
                .snapshot(&admitted)
                .await
                .unwrap()
                .artifact()
                .is_some()
        );
        let pending = m.job(&created.job.command_id).await.unwrap();
        assert_eq!(
            (pending.state.as_str(), pending.attempt),
            ("pending", Some(0))
        );
        assert!(
            placement
                .snapshot(&created)
                .await
                .unwrap()
                .artifact()
                .is_none()
        );
        println!("PLACEMENT_RECOVERED");
        host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "SIGKILLs an isolated native Trove host with three live provider reads"]
async fn three_running_jobs_recover_after_real_host_kill_and_manual_pause_survives() {
    let root = tempfile::Builder::new()
        .prefix("s1-r-")
        .tempdir_in("/tmp")
        .unwrap();
    let seconds = kill_restart(
        root.path(),
        "host_worker",
        "THREE_RUNNING",
        "THREE_RECOVERED",
    )
    .await;
    println!(
        "HOST_RECOVERY killed_running=3 recovered_attempt_2=3 user_paused=1 seconds={seconds:.4}"
    );
}

async fn kill_restart(root: &Path, worker: &str, ready: &str, recovered: &str) -> f64 {
    let launch = |pass: &str| {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", worker, "--ignored", "--nocapture"])
            .env("TROVE_SCHEDULER_ROOT", root)
            .env("TROVE_SCHEDULER_PASS", pass)
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true);
        cmd.as_std_mut().process_group(0);
        cmd.spawn().unwrap()
    };
    let mut first = launch("first");
    let mut lines = BufReader::new(first.stdout.take().unwrap()).lines();
    tokio::time::timeout(WAIT, async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("first host exited without active reads");
            if line == ready {
                break;
            }
        }
    })
    .await
    .unwrap();
    killpg(Pid::from_raw(first.id().unwrap() as i32), Signal::SIGKILL).unwrap();
    assert!(!first.wait().await.unwrap().success());
    let restart = Instant::now();
    let mut second = launch("second");
    let mut lines = BufReader::new(second.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("restarted host did not recover the work");
            if line == recovered {
                break;
            }
        }
    })
    .await
    .unwrap();
    let seconds = restart.elapsed().as_secs_f64();
    assert!(second.wait().await.unwrap().success());
    seconds
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measures a native management host with 1000 real idle subscriptions"]
async fn subscription_incremental_check_and_idle_cpu() {
    use nix::sys::time::TimeValLike;
    let root = tempfile::Builder::new()
        .prefix("s1-h-")
        .tempdir_in("/tmp")
        .unwrap();
    let host = open(root.path(), true, None).await;
    let m = host.management();
    use trove_core::library::catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind, SubscriptionRoute,
    };
    let mut exe = Executable::new(std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap());
    exe.env
        .insert("WEFT_FIXTURE_ID".into(), "subscription-fixture".into());
    exe.env
        .insert("WEFT_FIXTURE_MODE".into(), "incremental".into());
    m.register(
        Registration {
            plugin_id: "subscription-fixture".into(),
            artifact: "fixture-v1".into(),
            endpoint: Endpoint::Executable(exe),
            startup_timeout: WAIT,
            shutdown_timeout: WAIT,
        },
        None,
    )
    .await
    .unwrap();
    let owner = host.files().owner();
    let library = trove_core::library::Library::local(owner.clone(), "scheduler");
    library.catalog().initialize().await.unwrap();
    let mut draft = SubscriptionDraft {
        kind: SubscriptionKind::Collection,
        title: "Idle".into(),
        external_id: ExternalId {
            namespace: "subscription-fixture".into(),
            value: String::new(),
        },
        source_provider: "subscription-fixture".into(),
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            manual_only: false,
            execution_node_id: owner.identity().into(),
            route_policy: SubscriptionRoute::Direct,
            account_ref: None,
            parent_item_id: None,
            filters: Default::default(),
            initial_window: None,
        },
    };
    for i in 0..1000 {
        draft.external_id.value = format!("idle-{i}");
        library
            .catalog()
            .ensure_subscription(id(), draft.clone())
            .await
            .unwrap();
    }
    draft.external_id.value = "root".into();
    let entry = m
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: "scheduler".into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let rev = entry.revision;
    let active = entry.key.into_option().unwrap();
    // The fixture has 257 source records. An up-to-date subscription reads only the frontier.
    m.seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
        key: Some(active.clone()).into(),
        checkpoint: 257u64.to_le_bytes().to_vec(),
        ..Default::default()
    })
    .await
    .unwrap();
    draft.config.enabled = true;
    m.update_subscription(UpdateSubscriptionRequest {
        command_id: id(),
        key: Some(active.clone()).into(),
        config_json: serde_json::to_vec(&draft.config).unwrap(),
        expected_revision: rev,
        ..Default::default()
    })
    .await
    .unwrap();
    let start = Instant::now();
    m.start_scheduler("scheduler");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let history = m
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(active.clone()).into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = history.runs.iter().find(|r| r.state == "completed") {
                assert_eq!(run.published, 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let immediate = start.elapsed().as_secs_f64() * 1000.;
    // Let the Item version containing the published root finish the initial reconciliation.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let clock = || {
        clock_gettime(ClockId::CLOCK_PROCESS_CPUTIME_ID)
            .unwrap()
            .num_nanoseconds()
    };
    let baseline = clock();
    let wall = Instant::now();
    tokio::time::sleep(Duration::from_secs(6)).await;
    let percent = (clock() - baseline) as f64 / (wall.elapsed().as_secs_f64() * 1e9) * 100.0;
    println!(
        "SUBSCRIPTION first_completed_ms={immediate:.3} idle_subscriptions=1000 process_cpu_percent={percent:.4}"
    );
    assert!(percent < 1.0);
    host.close().await.unwrap();
}
