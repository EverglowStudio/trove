use crate::{runtime::NasHost, support::*};
use bytes::Bytes;
use connectrpc::client::ClientTransport;
use http_body_util::{BodyExt, Empty};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Instant,
};
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, Library};
use trove_management::{
    api::MaintenanceInput,
    maintenance::{
        Command, DailyWindow, Finding, Operation, Plan, Reply, Run, RunState, Step, Wait,
    },
    rpc::{self as management_rpc, UnixClient},
};
use uuid::Uuid;
use weft_core::{
    client::Client,
    files::{FileClient, Manifest},
};

#[path = "maintenance_ingest.rs"]
mod ingest;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable PostgreSQL database, Trove CLI and cas_adopt fixture"]
async fn real_nas_maintenance_waits_for_https_reads_and_reopens_the_same_run() {
    let mut input = Input::new();
    input.enable();
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .unwrap()
        .into();
    let initialized = NasHost::initialize(input.config.clone()).await.unwrap();
    initialized.close().await.unwrap();
    drop(initialized);
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let socket = nas.endpoints().unwrap().management_socket;
    let control = management_rpc::connect(&socket).await.unwrap();
    let owner = nas.owner();
    let library = Library::local(owner.clone(), WORKSPACE);
    let managed = owner.files().unwrap();
    let store = managed.store();

    let foreground_root = input.root.path().join("read-source");
    write_pattern(&foreground_root, 0x7b, 64);
    let foreground = managed.import_file(&foreground_root).await.unwrap();
    let old = seed_historical(input.root.path(), 32);
    let (manifest, hash, source, first) = old;
    let parked_hash = history_hash(&manifest, 9);
    let second = Manifest {
        hash: history_hash(&manifest, 2),
        size: first.size,
    };
    let external_source = history_object(&source, &first.hash);
    let parked = hold_writer(store.root(), &parked_hash);
    let operations = manifest.parent().unwrap().to_owned();
    let cursor = operations.join("cursor");
    let gate = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .append(true)
        .open(operations.join(".adoption.lock"))
        .unwrap();
    gate.try_lock().unwrap();
    let pinned = fs::metadata(&source).unwrap();
    let before = Library::local(owner.clone(), WORKSPACE);
    create_reference(&before, "historical", &first).await;
    let never = Manifest {
        hash: "f".repeat(64),
        size: 1024,
    };
    create_reference(&library, "missing historical", &never).await;
    create_reference(&library, "actively read", &foreground).await;
    let damaged_input = input.root.path().join("isolated-damaged");
    write_pattern(&damaged_input, 0xfa, 1);
    let damaged = managed.import_file(&damaged_input).await.unwrap();
    let damaged_path = store
        .root()
        .join("objects")
        .join(&damaged.hash[..2])
        .join(&damaged.hash[2..4])
        .join(&damaged.hash);
    write_pattern(&damaged_path, 0xf9, 1);
    create_reference(&library, "damaged content", &damaged).await;

    let platform = input.client(&nas, LIBRARY_TOKEN);
    let remote = rpc(&platform, &[MANAGEMENT_TOKEN]);
    assert_eq!(
        remote
            .maintenance(MaintenanceInput::default())
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied,
    );
    let address = format!("https://{}", nas.endpoints().unwrap().listen);
    let baseline = measure_range(&platform, &address, &foreground, 4096).await;
    let held = range(&platform, &address, &foreground, foreground.size - 1).await;
    eventually(|| async { (store.activity().active != 0).then_some(()) }).await;
    let config = Plan {
        id: Uuid::now_v7(),
        workspace_id: WORKSPACE.into(),
        node_id: owner.identity().into(),
        enabled: true,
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
                depends_on: vec![],
                action: Operation::AdoptHistory {
                    manifest,
                    sha256: hash,
                    source_root: source,
                    source_device: pinned.dev(),
                    source_inode: pinned.ino(),
                },
            },
            Step {
                id: "inspection".into(),
                depends_on: vec!["history".into()],
                action: Operation::InspectCas,
            },
        ],
    };
    let cli = PathBuf::from(std::env::var_os("TROVE_TEST_CLI").unwrap());
    let Reply::Plan(saved) = cli_call(
        &cli,
        &socket,
        Command::PutPlan {
            plan: config.clone(),
            expected_revision: 0,
        },
    )
    .await
    else {
        panic!("expected saved plan");
    };
    let trigger = || Command::Trigger {
        id: config.id,
        expected_revision: saved.revision,
    };
    let scheduled = eventually(|| async {
        let result = control
            .maintenance(maintenance_input(&Command::LatestRun { id: config.id }))
            .await;
        match result {
            Ok(response) => Some(reply_run(
                serde_json::from_slice(&response.into_owned().json).unwrap(),
            )),
            Err(error) if error.code == connectrpc::ErrorCode::NotFound => None,
            Err(error) => panic!("read due maintenance: {error}"),
        }
    })
    .await;
    let run = reply_run(rpc_call(&control, trigger()).await);
    assert_eq!(run.id, scheduled.id);
    assert_eq!(reply_run(rpc_call(&control, trigger()).await).id, run.id);
    let read_wait = eventually(|| async {
        let state = get(&control, run.id).await;
        (state.waiting == Some(Wait::Foreground)).then_some(state)
    })
    .await;
    assert_eq!(read_wait.steps[0].processed, 0);
    assert!(managed.open_reader(&first.hash).await.is_err());
    drop(held);
    eventually(|| async {
        let state = get(&control, run.id).await;
        (state.waiting == Some(Wait::CasBusy)).then_some(state)
    })
    .await;
    assert_eq!(fs::read_to_string(&cursor).unwrap(), "0\n");
    let mut queued_plan = config.clone();
    queued_plan.id = Uuid::now_v7();
    queued_plan.enabled = false;
    let queued = trigger_plan(&control, queued_plan).await;
    assert!(run.id < queued.id);
    let cancel_queued = Command::Cancel { run_id: queued.id };
    let queued_at = Instant::now();
    let queued_cancelled = reply_run(
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cli_call(&cli, &socket, cancel_queued.clone()),
        )
        .await
        .expect("cancel must finish while the first run remains blocked by .adoption.lock"),
    );
    let queued_cancel_micros = queued_at.elapsed().as_micros();
    assert_eq!(queued_cancelled.state, RunState::Cancelled);
    assert!(!queued_cancelled.active_io);
    assert_eq!(queued_cancelled.steps[0].processed, 0);
    assert_eq!(
        reply_run(rpc_call(&control, cancel_queued).await),
        queued_cancelled
    );
    assert_eq!(get(&control, run.id).await.steps[0].processed, 0);
    assert_eq!(fs::read_to_string(&cursor).unwrap(), "0\n");
    assert!(read_report(&control, queued.id).await.is_empty());

    let external = tokio::process::Command::new(std::env::var_os("TROVE_TEST_CAS_ADOPT").unwrap())
        .arg(store.root())
        .arg(&external_source)
        .arg(&first.hash)
        .arg(first.size.to_string())
        .output()
        .await
        .unwrap();
    assert!(
        external.status.success(),
        "{}",
        String::from_utf8_lossy(&external.stderr)
    );
    let outcome: serde_json::Value = serde_json::from_slice(&external.stdout).unwrap();
    assert_eq!(outcome["outcome"], "linked");
    assert_eq!(outcome["hash"], first.hash);
    fs::write(operations.join("cursor.next"), "1\n").unwrap();
    fs::rename(operations.join("cursor.next"), &cursor).unwrap();
    drop(gate);
    let partial = eventually(|| async {
        let state = get(&control, run.id).await;
        (state.steps[0].processed > 0
            && !state.steps[0].completed
            && state.active_io
            && use_held(store.root()))
        .then_some(state)
    })
    .await;

    let overlapping = (0..4).map(|_| measure_range(&platform, &address, &foreground, 4096));
    let overlap = futures::future::join_all(overlapping).await;
    let held = range(&platform, &address, &foreground, foreground.size - 1).await;
    let checkpoint = eventually(|| async {
        let state = get(&control, run.id).await;
        (state.waiting == Some(Wait::Foreground)).then_some(state)
    })
    .await;
    assert!(checkpoint.steps[0].processed >= partial.steps[0].processed);
    assert!(!checkpoint.steps[0].cursor.is_empty());
    let Reply::Report(prefix) = rpc_call(
        &control,
        Command::Report {
            run_id: run.id,
            after: None,
            limit: 128,
        },
    )
    .await
    else {
        panic!("expected report")
    };
    assert_eq!(prefix.through, checkpoint.steps[0].processed);
    drop(held);
    drop(library);
    drop(before);
    drop(managed);
    drop(owner);
    platform.close().await;
    close(&nas).await;
    drop(nas);
    drop(parked);
    let durable_cursor = checkpoint.steps[0].cursor.parse::<u64>().unwrap();
    assert_eq!(durable_cursor, checkpoint.steps[0].processed);
    assert_eq!(
        fs::read_to_string(&cursor).unwrap(),
        format!("{durable_cursor}\n")
    );
    // Reproduce a restart after SQL had committed the last row but the shared
    // cursor publication had not reached the filesystem.
    fs::write(
        operations.join("cursor.next"),
        format!("{}\n", durable_cursor - 1),
    )
    .unwrap();
    fs::rename(operations.join("cursor.next"), &cursor).unwrap();

    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let socket = nas.endpoints().unwrap().management_socket;
    let control = management_rpc::connect(&socket).await.unwrap();
    assert_eq!(get(&control, queued.id).await, queued_cancelled);
    let replay = reply_run(cli_call(&cli, &socket, trigger()).await);
    assert_eq!(replay.id, checkpoint.id);
    assert_eq!(replay.steps[0].cursor, checkpoint.steps[0].cursor);
    let result = eventually(|| async {
        let run = get(&control, checkpoint.id).await;
        (!matches!(run.state, RunState::Running | RunState::Waiting)).then_some(run)
    })
    .await;
    assert_eq!(result.state, RunState::Succeeded, "{result:?}");
    assert!(result.metrics.yielded_batches > 0, "{result:?}");
    let history = &result.steps[0];
    assert_eq!(
        (history.adopted, history.reused, history.failed),
        (31, 1, 0)
    );
    assert_eq!(history.bytes, history.candidate_bytes);
    assert_eq!(history.remaining_bytes, 0);
    assert_eq!(history.cursor, "32");
    assert_eq!(fs::read_to_string(&cursor).unwrap(), "32\n");
    assert!(result.steps[1].completed);
    let report = read_report(&control, result.id).await;
    let mut resumed_report = prefix.entries;
    resumed_report.extend(read_report_from(&control, result.id, Some(prefix.through)).await);
    assert_eq!(resumed_report, report);
    let unique: std::collections::HashSet<_> = report.iter().map(|row| &row.key).collect();
    assert_eq!(unique.len(), report.len());
    assert_eq!(
        report
            .iter()
            .filter(|row| row.finding == Finding::Adopted)
            .count(),
        31
    );
    assert!(
        report
            .iter()
            .any(|row| row.finding == Finding::Reused && row.hash == first.hash)
    );
    assert_eq!(
        report
            .iter()
            .filter(|row| row.finding == Finding::Missing)
            .count(),
        1
    );
    assert_eq!(
        report
            .iter()
            .filter(|row| row.finding == Finding::PossibleOrphan)
            .count(),
        31
    );
    assert!(
        report
            .iter()
            .any(|row| row.finding == Finding::Corrupt && row.hash == damaged.hash)
    );
    assert_eq!(result.steps[1].corrupt, 1);
    let platform = input.client(&nas, LIBRARY_TOKEN);
    let address = format!("https://{}", nas.endpoints().unwrap().listen);
    let mut response = range(&platform, &address, &second, 32767).await;
    let ready = response.body_mut().collect().await.unwrap().to_bytes();
    assert_eq!(&ready[..], vec![2u8; 32768]);
    assert!(
        fs::metadata(history_object(
            &input.root.path().join("source"),
            &first.hash
        ))
        .unwrap()
        .nlink()
            >= 2
    );
    let mut wrong = config.clone();
    wrong.id = Uuid::now_v7();
    wrong.enabled = false;
    let Operation::AdoptHistory { sha256, .. } = &mut wrong.steps[0].action else {
        unreachable!();
    };
    *sha256 = "c".repeat(64);
    let changed = trigger_plan(&control, wrong).await;
    let rejected = eventually(|| async {
        let run = get(&control, changed.id).await;
        (run.state == RunState::InputChanged).then_some(run)
    })
    .await;
    assert_eq!(rejected.steps[1].processed, 0);
    assert!(read_report(&control, changed.id).await.is_empty());

    let mut deferred = config;
    deferred.id = Uuid::now_v7();
    deferred.enabled = false;
    deferred.minimum_free_bytes = u64::MAX;
    let cancelled = trigger_plan(&control, deferred).await;
    eventually(|| async {
        (get(&control, cancelled.id).await.waiting == Some(Wait::LowSpace)).then_some(())
    })
    .await;
    let cancel = || Command::Cancel {
        run_id: cancelled.id,
    };
    let first = reply_run(rpc_call(&control, cancel()).await);
    assert_eq!(first.state, RunState::Cancelled);
    assert_eq!(reply_run(rpc_call(&control, cancel()).await), first);
    println!(
        "MAINTENANCE baseline_us={baseline} overlap_max_us={} max_yield_us={} yielded_batches={} candidate_bytes={} history_io_us={} io_us={} run_bytes={} queued_cancel_us={queued_cancel_micros}",
        overlap.iter().max().unwrap(),
        result.metrics.max_yield_micros,
        result.metrics.yielded_batches,
        history.candidate_bytes,
        history.io_micros,
        result.metrics.io_micros,
        history.bytes
    );
    platform.close().await;
    close(&nas).await;
}

async fn create_reference(library: &Library, title: &str, value: &Manifest) {
    library
        .apply(
            Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::Create {
                temp_id: "body".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: title.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: value.hash.clone(),
                    size: value.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .unwrap();
}

fn seed_historical(root: &Path, count: u8) -> (PathBuf, String, PathBuf, Manifest) {
    let source = root.join("source").canonicalize().unwrap_or_else(|_| {
        fs::create_dir(root.join("source")).unwrap();
        root.join("source").canonicalize().unwrap()
    });
    let operations = root.join("history-ops");
    fs::create_dir(&operations).unwrap();
    let path = operations.join("remaining.tsv");
    let mut rows = String::new();
    let mut first = None;
    for i in 1..=count {
        let file = source.join(format!("{i}.bin"));
        let manifest = write_pattern(&file, i, 2);
        let target = history_object(&source, &manifest.hash);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::rename(file, target).unwrap();
        rows.push_str(&format!("{}\t{}\n", manifest.hash, manifest.size));
        first.get_or_insert(manifest);
    }
    fs::write(&path, rows.as_bytes()).unwrap();
    let digest = format!("{:x}", Sha256::digest(rows.as_bytes()));
    fs::write(
        operations.join("inventory.sha256"),
        format!("{digest}  remaining.tsv\n"),
    )
    .unwrap();
    fs::write(operations.join("cursor"), "0\n").unwrap();
    (path, digest, source, first.unwrap())
}

fn history_object(source: &Path, hash: &str) -> PathBuf {
    source.join(&hash[..2]).join(&hash[2..4]).join(hash)
}

fn history_hash(manifest: &Path, row: usize) -> String {
    fs::read_to_string(manifest)
        .unwrap()
        .lines()
        .nth(row - 1)
        .unwrap()
        .split_once('\t')
        .unwrap()
        .0
        .to_owned()
}

fn hold_writer(cas: &Path, hash: &str) -> fs::File {
    let root = cas.join("locks").join(&hash[..2]).join(&hash[2..4]);
    fs::create_dir_all(&root).unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(root.join(format!("{hash}.lock")))
        .unwrap();
    lock.try_lock().unwrap();
    lock
}

fn use_held(cas: &Path) -> bool {
    let probe = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(cas.join("use.lock"));
    match probe {
        Ok(lock) => match lock.try_lock() {
            Ok(()) => false,
            Err(fs::TryLockError::WouldBlock) => true,
            Err(error) => panic!("use gate: {error}"),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => panic!("use gate: {error}"),
    }
}

fn write_pattern(path: &Path, value: u8, mib: usize) -> Manifest {
    let mut file = fs::File::create(path).unwrap();
    let mut hash = blake3::Hasher::new();
    let pattern = vec![value; 1024 * 1024];
    for _ in 0..mib {
        file.write_all(&pattern).unwrap();
        hash.update(&pattern);
    }
    file.sync_all().unwrap();
    Manifest {
        hash: hash.finalize().to_hex().to_string(),
        size: (mib * pattern.len()) as u64,
    }
}

async fn rpc_call(rpc: &UnixClient, command: Command) -> Reply {
    let response = rpc
        .maintenance(maintenance_input(&command))
        .await
        .unwrap()
        .into_owned();
    serde_json::from_slice(&response.json).unwrap()
}

fn maintenance_input(command: &Command) -> MaintenanceInput {
    MaintenanceInput {
        json: serde_json::to_vec(command).unwrap(),
        ..Default::default()
    }
}

async fn cli_call(binary: &Path, socket: &Path, command: Command) -> Reply {
    use tokio::io::AsyncWriteExt;
    let mut cli = tokio::process::Command::new(binary)
        .args([
            "--socket",
            socket.to_str().unwrap(),
            "maintenance",
            "--stdin",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = cli.stdin.take().unwrap();
    input
        .write_all(&serde_json::to_vec(&command).unwrap())
        .await
        .unwrap();
    drop(input);
    let result = cli.wait_with_output().await.unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    serde_json::from_slice(&result.stdout).unwrap()
}

fn reply_run(reply: Reply) -> Run {
    let Reply::Run(run) = reply else {
        panic!("expected run");
    };
    run
}

async fn get(rpc: &UnixClient, id: Uuid) -> Run {
    reply_run(rpc_call(rpc, Command::GetRun { run_id: id }).await)
}

async fn read_report(
    rpc: &UnixClient,
    id: Uuid,
) -> Vec<trove_management::maintenance::ReportEntry> {
    read_report_from(rpc, id, None).await
}

async fn read_report_from(
    rpc: &UnixClient,
    id: Uuid,
    mut after: Option<u64>,
) -> Vec<trove_management::maintenance::ReportEntry> {
    let mut entries = Vec::new();
    loop {
        let Reply::Report(page) = rpc_call(
            rpc,
            Command::Report {
                run_id: id,
                after,
                limit: 7,
            },
        )
        .await
        else {
            panic!("expected report");
        };
        entries.extend(page.entries);
        if page.next.is_none() {
            return entries;
        }
        after = page.next;
    }
}

async fn trigger_plan(control: &UnixClient, plan: Plan) -> Run {
    let id = plan.id;
    let Reply::Plan(saved) = rpc_call(
        control,
        Command::PutPlan {
            plan,
            expected_revision: 0,
        },
    )
    .await
    else {
        panic!("expected a saved plan");
    };
    reply_run(
        rpc_call(
            control,
            Command::Trigger {
                id,
                expected_revision: saved.revision,
            },
        )
        .await,
    )
}

async fn eventually<T>(mut condition: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(WAIT, async {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(25));
        loop {
            tick.tick().await;
            if let Some(value) = condition().await {
                break value;
            }
        }
    })
    .await
    .expect("maintenance transition")
}

async fn measure_range(client: &Client, url: &str, file: &Manifest, amount: u64) -> u128 {
    let start = Instant::now();
    let mut result = range(client, url, file, amount - 1).await;
    let body = result.body_mut().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from(vec![0x7b; amount as usize]));
    start.elapsed().as_micros()
}

async fn range(
    client: &Client,
    url: &str,
    file: &Manifest,
    end: u64,
) -> http::Response<weft_core::transport::Body> {
    let (transport, access) = client.connection().unwrap();
    let files = FileClient::new(transport.clone(), access.clone());
    let ticket = files.open_read(&file.hash, 30).await.unwrap();
    assert_eq!(
        (ticket.hash.as_str(), ticket.size),
        (file.hash.as_str(), file.size)
    );
    let mut request = http::Request::builder()
        .method("GET")
        .uri(format!("{url}{}", ticket.path))
        .header("range", format!("bytes=0-{end}"));
    for (name, value) in access.default_headers() {
        request = request.header(name, value);
    }
    let response = transport
        .send(
            request
                .body(
                    Empty::<Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::PARTIAL_CONTENT);
    response
}
