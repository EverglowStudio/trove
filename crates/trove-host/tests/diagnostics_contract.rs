#![cfg(unix)]
//! Real SQLite/UDS host diagnostics over a Task suspended at an owned wait.
use futures::FutureExt;
use serde_json::Value;
use std::{future::Future, path::Path, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle};
use trove_host::{Config, TroveHost};
use trove_management::{api, rpc};
use weft_core::diagnostics::{
    Outcome,
    file_io::{Phase, Task, TaskKind, WaitReason},
};
use weft_host_logging::{ACTIVE_FILE, Logging};

const WAIT: Duration = Duration::from_secs(10);
const FILTER: &str = "off,weft.file_io=info,diagnostics_contract=info";

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: FILTER.into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 1024 * 1024,
            },
        },
        routes: None,
    }
}

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future)
        .await
        .expect("diagnostics contract deadline")
}

struct WaitingTask {
    run_id: u64,
    release: oneshot::Sender<()>,
    done: JoinHandle<()>,
}

impl WaitingTask {
    async fn start(logging: &Logging) -> Self {
        let task = tracing::dispatcher::with_default(&logging.dispatch(), || {
            Task::begin(TaskKind::Close, None)
        });
        let run_id = task.run_id();
        let (release, released) = oneshot::channel();
        let (ready, waiting) = oneshot::channel();
        let done = tokio::spawn(async move {
            let result = task
                .context()
                .phase(Phase::CompletionDrain, WaitReason::OwnedDrain)
                .observe(async move {
                    ready.send(()).unwrap();
                    released.await
                })
                .await;
            task.finish(
                if result.is_ok() {
                    Outcome::Succeeded
                } else {
                    Outcome::Interrupted
                },
                true,
            );
        });
        bounded(waiting).await.unwrap();
        Self {
            run_id,
            release,
            done,
        }
    }

    async fn finish(self) {
        self.release.send(()).unwrap();
        bounded(self.done).await.unwrap();
    }
}

fn records(directory: &Path) -> Vec<Value> {
    std::fs::read(directory.join(ACTIVE_FILE))
        .unwrap()
        .split_inclusive(|byte| *byte == b'\n')
        // The periodic contract reads while the real writer is still active.
        .filter(|line| line.ends_with(b"\n"))
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

fn marker(logging: &Logging, marker: &str) {
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::info!(target: "diagnostics_contract", event = "contract.marker", marker);
    });
}

fn active_phases(records: &[Value], run_id: u64) -> usize {
    records
        .iter()
        .filter(|record| {
            let fields = &record["fields"];
            fields["event"] == "file_io.active_phase" && fields["run_id"] == run_id
        })
        .inspect(|record| {
            assert_eq!(record["target"], "weft.file_io");
            assert_eq!(record["fields"]["phase"], "CompletionDrain");
            assert_eq!(record["fields"]["wait"], "OwnedDrain");
            assert!(record["fields"]["operation_id"].as_u64().unwrap() > 0);
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_log_status_exports_active_wait_with_host_filter_loss_and_close() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("trove");
    let host = bounded(TroveHost::initialize(config(&root))).await.unwrap();
    assert!(root.join("library.sqlite").is_file());
    let management = host.management();
    let logging = host.files().logging();
    let task = WaitingTask::start(&logging).await;
    let run_id = task.run_id;
    let endpoints = host.listen().unwrap();
    assert!(host.listen().is_err());
    let client = bounded(rpc::connect(&endpoints.management)).await.unwrap();
    assert_eq!(
        bounded(client.get_log_status(api::Empty::default()))
            .await
            .unwrap()
            .into_owned()
            .state,
        "running"
    );

    // A direct caller's unrelated subscriber must not capture this host's export.
    let ambient_dir = temporary.path().join("ambient");
    let ambient = Logging::open(&ambient_dir, "trace").unwrap();
    let direct = tracing::dispatcher::with_default(&ambient.dispatch(), || management.log_status());
    assert_eq!(direct.state, "running");
    bounded(ambient.close()).await.unwrap();
    assert!(records(&ambient_dir).is_empty());

    bounded(client.set_log_filter(api::LogFilter {
        filter: "off,diagnostics_contract=info".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    marker(&logging, "filtered.start");
    bounded(client.get_log_status(api::Empty::default()))
        .await
        .unwrap();
    management.log_status();
    marker(&logging, "filtered.end");
    bounded(client.set_log_filter(api::LogFilter {
        filter: FILTER.into(),
        ..Default::default()
    }))
    .await
    .unwrap();

    let before = logging.counts();
    assert_eq!(before.dropped, 0, "filtered snapshots are not lost records");
    assert_eq!(before.oversized, 0);
    tracing::dispatcher::with_default(&logging.dispatch(), || {
        tracing::info!(target: "diagnostics_contract", token = "synthetic-rejected-secret");
        let oversized = "x".repeat(weft_host_logging::MAX_FIELD_BYTES + 1);
        tracing::info!(target: "diagnostics_contract", oversized = oversized.as_str());
    });
    let status = bounded(client.get_log_status(api::Empty::default()))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status.dropped, before.dropped + 1);
    assert_eq!(status.oversized, before.oversized + 1);
    assert_eq!(status.io_errors, 0);
    assert!(
        !task.done.is_finished(),
        "queries must not release the wait"
    );
    task.finish().await;
    drop(client);
    bounded(host.close()).await.unwrap();
    let closed_counts = logging.counts();
    bounded(host.close()).await.unwrap();
    for _ in 0..2 {
        let closed = management.log_status();
        assert_eq!(closed.state, "closed");
        assert_eq!(closed.dropped, closed_counts.dropped);
        assert_eq!(closed.oversized, closed_counts.oversized);
        assert_eq!(closed.io_errors, closed_counts.io_errors);
    }
    assert_eq!(logging.counts(), closed_counts);

    let log = records(&root.join("logs"));
    assert!(active_phases(&log, run_id) >= 4);
    let start = log
        .iter()
        .position(|r| r["fields"]["marker"] == "filtered.start")
        .unwrap();
    let end = log
        .iter()
        .position(|r| r["fields"]["marker"] == "filtered.end")
        .unwrap();
    assert!(
        log[start + 1..end]
            .iter()
            .all(|r| r["target"] != "weft.file_io")
    );
    let finished = log
        .iter()
        .position(|r| r["fields"]["event"] == "file_io.finished" && r["fields"]["run_id"] == run_id)
        .unwrap();
    assert_eq!(log[finished]["fields"]["drained"], true);
    assert!(
        log[finished + 1..]
            .iter()
            .any(|r| r["fields"]["event"] == "file_io.capacity")
    );
    let bytes = std::fs::read(root.join("logs").join(ACTIVE_FILE)).unwrap();
    assert!(bytes.ends_with(b"\n"));
    assert!(
        !String::from_utf8(bytes)
            .unwrap()
            .contains("synthetic-rejected-secret")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_close_without_listeners_exports_once_before_logger_drain() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("trove");
    let host = bounded(TroveHost::initialize(config(&root))).await.unwrap();
    let logging = host.files().logging();
    // Dropping the close observer must not drop the owned close/export work.
    let _ = host.close().now_or_never();
    bounded(host.close()).await.unwrap();
    let counts = logging.counts();
    assert_eq!(host.management().log_status().state, "closed");
    bounded(host.close()).await.unwrap();
    assert_eq!(logging.counts(), counts);
    assert_eq!(
        records(&root.join("logs"))
            .iter()
            .filter(|r| r["fields"]["event"] == "file_io.capacity")
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "waits for the production 60-second diagnostic interval; central runner only"]
async fn sqlite_supervisor_exports_waiting_task_without_status_queries() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("trove");
    let host = bounded(TroveHost::initialize(config(&root))).await.unwrap();
    let task = WaitingTask::start(&host.files().logging()).await;
    let run_id = task.run_id;
    host.listen().unwrap();
    assert!(host.listen().is_err());
    // Observing or dropping a supervisor wait does not start a new timer.
    for _ in 0..3 {
        assert!(host.wait_stopped().now_or_never().is_none());
    }
    let logs = root.join("logs");
    tokio::time::timeout(Duration::from_secs(75), async {
        loop {
            if active_phases(&records(&logs), run_id) != 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the existing supervisor must export the pending task");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(active_phases(&records(&logs), run_id), 1);
    assert!(!task.done.is_finished());
    task.finish().await;
    bounded(host.close()).await.unwrap();
    bounded(host.close()).await.unwrap();
    assert_eq!(active_phases(&records(&logs), run_id), 1);
    assert_eq!(host.management().log_status().state, "closed");
}
