use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_management::api;
use weft_plugin_host::{Endpoint, Executable, Registration};

const PROVIDER: &str = "maintenance-fixture";
const CHUNK: u64 = weft_core::files::CHUNK_SIZE as u64;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable isolated PostgreSQL database and the SDK fixture executable"]
async fn real_nas_maintenance_yields_to_ingest_and_drains_cancel() {
    let mut input = Input::new();
    input.config.staging_bytes = 4 * CHUNK;
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .unwrap()
        .into();
    let initialized = NasHost::initialize(input.config.clone()).await.unwrap();
    initialized.close().await.unwrap();
    drop(initialized);
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let control = management_rpc::connect(nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    let owner = nas.owner();
    let managed = owner.files().unwrap();
    let store = managed.store();
    let (manifest, sha256, source, first) = seed_historical(input.root.path(), 1);
    let pinned = fs::metadata(&source).unwrap();
    let parked = hold_writer(store.root(), &first.hash);
    let mut plan = Plan {
        id: Uuid::now_v7(),
        workspace_id: WORKSPACE.into(),
        node_id: owner.identity().into(),
        enabled: false,
        window: DailyWindow {
            start_minute: 0,
            duration_minutes: 1440,
        },
        interval_secs: 86_400,
        idle_secs: 1,
        minimum_free_bytes: 1,
        steps: vec![
            Step {
                id: "history".into(),
                depends_on: Vec::new(),
                action: Operation::AdoptHistory {
                    manifest,
                    sha256,
                    source_root: source.clone(),
                    source_device: pinned.dev(),
                    source_inode: pinned.ino(),
                },
            },
            Step {
                id: "audit".into(),
                depends_on: vec!["history".into()],
                action: Operation::InspectCas,
            },
        ],
    };
    let gate_path = input.root.path().join("frames");
    let gate = tokio::net::UnixListener::bind(&gate_path).unwrap();
    let source_id = register(&nas, &control, &gate_path).await;
    let run = trigger_plan(&control, plan.clone()).await;
    let waiting_on_writer = || async {
        let state = get(&control, run.id).await;
        (state.active_io && use_held(store.root())).then_some(state)
    };
    eventually(waiting_on_writer).await;

    let mut queued_plan = plan.clone();
    queued_plan.id = Uuid::now_v7();
    let queued = trigger_plan(&control, queued_plan).await;
    assert!(run.id < queued.id);
    let queued = reply_run(
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            rpc_call(&control, Command::Cancel { run_id: queued.id }),
        )
        .await
        .expect("cancel must finish while the first run still owns I/O"),
    );
    assert_eq!(queued.state, RunState::Cancelled);
    assert!(!queued.active_io);
    assert!(get(&control, run.id).await.active_io && use_held(store.root()));

    let key = begin_ingest(&control, source_id).await;
    let (mut frames, _) = tokio::time::timeout(WAIT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, frames.read_u64())
            .await
            .unwrap()
            .unwrap(),
        CHUNK
    );
    frames.write_u8(1).await.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, frames.read_u64())
            .await
            .unwrap()
            .unwrap(),
        2 * CHUNK
    );
    eventually(|| async {
        let progress = control
            .get_job_progress(key.clone())
            .await
            .unwrap()
            .into_owned();
        (progress.received_bytes == CHUNK).then_some(())
    })
    .await;
    let waiting = eventually(|| async {
        let state = get(&control, run.id).await;
        (state.waiting == Some(Wait::Foreground)).then_some(state)
    })
    .await;
    assert!(!waiting.active_io);
    assert_eq!(waiting.steps[0].processed, 0);
    assert!(waiting.metrics.yielded_batches > 0);

    let final_write = Instant::now();
    frames.write_u8(1).await.unwrap();
    let job = tokio::time::timeout(WAIT, control.wait_job(key.clone()))
        .await
        .unwrap()
        .unwrap()
        .into_owned();
    let write_micros = final_write.elapsed().as_micros();
    assert_eq!(
        (job.state.as_str(), job.published_files, job.published_bytes),
        ("completed", 1, 2 * CHUNK)
    );

    eventually(waiting_on_writer).await;
    let cancel_started = Instant::now();
    let cancel = || Command::Cancel { run_id: run.id };
    let cancelled = reply_run(
        tokio::time::timeout(WAIT, rpc_call(&control, cancel()))
            .await
            .unwrap(),
    );
    let drain_micros = cancel_started.elapsed().as_micros();
    assert_eq!(cancelled.state, RunState::Cancelled);
    assert!(!cancelled.active_io);
    assert!(!use_held(store.root()));
    assert_eq!(reply_run(rpc_call(&control, cancel()).await), cancelled);
    assert_eq!(cancelled.steps[1].processed, 0);
    assert!(read_report(&control, run.id).await.is_empty());
    assert!(managed.open_reader(&first.hash).await.is_err());
    drop(parked);

    plan.id = Uuid::now_v7();
    fs::remove_file(history_object(&source, &first.hash)).unwrap();
    let failed = trigger_plan(&control, plan).await;
    let failed = eventually(|| async {
        let run = get(&control, failed.id).await;
        (run.state == RunState::Failed).then_some(run)
    })
    .await;
    assert_eq!(failed.steps[0].failed, 1);
    assert_eq!(failed.steps[1].processed, 0);
    assert!(failed.steps[1].input.is_none());
    let report = read_report(&control, failed.id).await;
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].finding, Finding::AdoptionFailed);
    assert_eq!(report[0].reason.as_deref(), Some("object_missing"));

    let cas = store.root();
    let relocated = cas.with_file_name("detached-cas");
    fs::rename(cas, &relocated).unwrap();
    fs::create_dir(cas).unwrap();
    let idle = Plan {
        id: Uuid::now_v7(),
        workspace_id: WORKSPACE.into(),
        node_id: owner.identity().into(),
        enabled: false,
        window: DailyWindow {
            start_minute: 0,
            duration_minutes: 1440,
        },
        interval_secs: 86_400,
        idle_secs: 1,
        minimum_free_bytes: 1,
        steps: vec![Step {
            id: "audit".into(),
            depends_on: vec![],
            action: Operation::InspectCas,
        }],
    };
    let offline = trigger_plan(&control, idle).await;
    let offline = eventually(|| async {
        let run = get(&control, offline.id).await;
        (run.waiting == Some(Wait::ObservationUnavailable)).then_some(run)
    })
    .await;
    assert_eq!(offline.steps[0].processed, 0);
    assert!(!offline.active_io);
    fs::remove_dir(cas).unwrap();
    fs::rename(relocated, cas).unwrap();
    let offline = reply_run(rpc_call(&control, Command::Cancel { run_id: offline.id }).await);
    assert_eq!(offline.state, RunState::Cancelled);

    close(&nas).await;
    drop(nas);
    let reopened = NasHost::open(input.config.clone()).await.unwrap();
    let control = management_rpc::connect(reopened.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    assert_eq!(get(&control, cancelled.id).await, cancelled);
    assert_eq!(get(&control, failed.id).await, failed);
    close(&reopened).await;
    println!(
        "MAINTENANCE_INGEST writer_bytes={} final_frame_to_publication_us={write_micros} max_yield_us={} drain_us={drain_micros}",
        job.published_bytes, waiting.metrics.max_yield_micros,
    );
}

async fn register(nas: &NasHost, control: &UnixClient, gate_path: &Path) -> String {
    let mut exe = Executable::new(std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap());
    exe.env.extend([
        ("WEFT_FIXTURE_ID".into(), PROVIDER.into()),
        (
            "WEFT_FIXTURE_FILE_BYTES".into(),
            (2 * CHUNK).to_string().into(),
        ),
        ("WEFT_FIXTURE_CHUNK_BYTES".into(), CHUNK.to_string().into()),
        (
            "WEFT_FIXTURE_FRAME_GATE".into(),
            gate_path.as_os_str().into(),
        ),
    ]);
    nas.management()
        .register(
            Registration {
                plugin_id: PROVIDER.into(),
                artifact: "fixture-v1".into(),
                endpoint: Endpoint::Executable(exe),
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            },
            None,
        )
        .await
        .unwrap();
    control
        .enable_route(api::RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let source = api::Source {
        id: Uuid::now_v7().to_string(),
        workspace_id: WORKSPACE.into(),
        provider: PROVIDER.into(),
        remote_id: "file-0".into(),
        label: "Maintenance ingest".into(),
        entry_name: "Fixture file".into(),
        enabled: true,
        execution_node_id: nas.owner().identity().into(),
        ..Default::default()
    };
    let source_id = source.id.clone();
    control
        .mutate(api::Mutation {
            command_id: Uuid::now_v7().to_string(),
            record: Some(api::Record {
                value: Some(api::record::Value::Source(source.into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    source_id
}

async fn begin_ingest(control: &UnixClient, source_id: String) -> api::JobKey {
    let command_id = Uuid::now_v7().to_string();
    control
        .submit_job(api::Submit {
            start: Some(false),
            command_id: command_id.clone(),
            source_id,
            artifact: "fixture-v1".into(),
            max_file_bytes: 2 * CHUNK,
            ..Default::default()
        })
        .await
        .unwrap();
    control
        .start_job(api::Start {
            command_id: command_id.clone(),
            anonymous: true,
            return_on_admission: true,
            route: Some(api::RouteChoice {
                selection: Some(api::route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    api::JobKey {
        command_id,
        ..Default::default()
    }
}
