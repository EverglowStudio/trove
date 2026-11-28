//! Direct contracts for explicit maintenance; all stores are temporary and real.
#[path = "recovery_compaction.rs"]
mod compaction;

use super::*;
use std::fs::File;
use trove_host::product_runtime::{Action, PROTOCOL, Request, SourceLockFd, execute};
use weft_ingest::jobs::{JobKey, JobRecord, JobSnapshot, JobState, JobStore, SubmitJob};
use weft_storage::{
    Store,
    sea_orm::{DatabaseTransaction, SqliteTransactionMode, TransactionOptions, TransactionTrait},
};

fn process(fixture: &Fixture, case: &str) {
    let output = Command::new("python3")
        .args([
            "-B",
            "-c",
            concat!(
                include_str!("../../../../tools/uuid_v7.py"),
                "\n",
                include_str!("recovery_process.py")
            ),
            env!("CARGO_BIN_EXE_trove-product-runtime"),
            case,
        ])
        .arg(&fixture.instance)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{case}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn store(fixture: &Fixture) -> Store {
    let url = url::Url::from_file_path(fixture.data.join("library/library.sqlite")).unwrap();
    Store::open_existing(&format!("sqlite://{}?mode=rw", url.path()))
        .await
        .unwrap()
}

async fn claims(fixture: &Fixture, count: usize) -> Vec<JobSnapshot> {
    let store = store(fixture).await;
    let node = store.identity().await.unwrap();
    let jobs = JobStore::new(&store);
    let mut snapshots = Vec::new();
    for index in 0..count {
        let request = SubmitJob {
            incremental: None,
            key: JobKey {
                namespace: "p22-recovery".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
            publication_scope: "p22-recovery".into(),
            target_node: node.clone(),
            plugin_id: "unstarted-provider".into(),
            artifact: "fixture-no-process".into(),
            space: weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "library".into(),
            },
            parent_item_id: None,
            source: format!("object-{index}"),
            expected_root: None,
            name: format!("Object {index}"),
            max_file_bytes: 1024,
        };
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &node, "lost-owner", 60_000)
            .await
            .unwrap();
        snapshots.push(claim.snapshot().clone());
    }
    drop(jobs);
    store.close().await.unwrap();
    snapshots
}

async fn paused_without_losing_intent(fixture: &Fixture, before: Vec<JobSnapshot>) {
    let store = store(fixture).await;
    let jobs = JobStore::new(&store);
    for mut expected in before {
        let JobRecord::Full(actual) = jobs.query(&expected.request.key).await.unwrap() else {
            panic!("recovery compacted a nonterminal job")
        };
        assert_eq!(actual.state, JobState::Paused);
        assert!(actual.worker_id.is_none() && actual.lease_until_ms.is_none());
        assert_eq!(actual.revision, expected.revision + 1);
        expected.state = JobState::Paused;
        expected.worker_id = None;
        expected.lease_until_ms = None;
        expected.revision = actual.revision;
        assert_eq!(
            *actual, expected,
            "recovery changed original intent or proof"
        );
    }
    drop(jobs);
    store.close().await.unwrap();
}

#[test]
fn recover_empty_and_partial_generations_never_initialize() {
    for fixture in [Fixture::new(), Fixture::external()] {
        process(&fixture, "empty");
        assert_eq!(fs::read_dir(&fixture.data).unwrap().count(), 0);
        fs::create_dir(fixture.data.join("library")).unwrap();
        process(&fixture, "rejected");
        assert_eq!(
            fs::read_dir(fixture.data.join("library")).unwrap().count(),
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recover_exact_response_sessions_and_three_real_gates() {
    for fixture in [Fixture::new(), Fixture::external()] {
        fixture.populated().await;
        process(&fixture, "admission");
        process(&fixture, "clean");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_explicit_recover_drains_more_than_one_ingest_page_without_new_intents() {
    let fixture = Fixture::external();
    fixture.populated().await;
    let before = claims(&fixture, 129).await;
    process(&fixture, "pending");
    paused_without_losing_intent(&fixture, before).await;
    generation_case(&fixture, "readonly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recover_rejects_foreign_owner_before_writing_local_claims() {
    let fixture = Fixture::external();
    fixture.populated().await;
    let local = claims(&fixture, 1).await;
    // Give the foreign request a separate scope, not an alternate owner for the
    // same publication identity. Its real claim must still fail admission.
    let store = store(&fixture).await;
    let jobs = JobStore::new(&store);
    let mut request = local[0].request.clone();
    request.key.command_id = uuid::Uuid::now_v7().to_string();
    request.publication_scope = "foreign-recovery".into();
    request.target_node = format!("owner-{}", uuid::Uuid::now_v7());
    jobs.submit(request.clone()).await.unwrap();
    let foreign = jobs
        .claim(&request.key, &request.target_node, "foreign-owner", 60_000)
        .await
        .unwrap()
        .snapshot()
        .clone();
    drop(jobs);
    store.close().await.unwrap();
    process(&fixture, "rejected");
    let store = self::store(&fixture).await;
    let jobs = JobStore::new(&store);
    for expected in local.into_iter().chain([foreign]) {
        assert_eq!(
            jobs.query(&expected.request.key).await.unwrap(),
            JobRecord::Full(Box::new(expected))
        );
    }
    drop(jobs);
    store.close().await.unwrap();
}

fn busy(path: PathBuf) -> bool {
    match File::open(path).unwrap().try_lock_shared() {
        Err(fs::TryLockError::WouldBlock) => true,
        Ok(()) => false,
        Err(error) => panic!("gate probe: {error}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recover_rejects_management1_without_schema_open_or_repair() {
    let fixture = Fixture::external();
    fixture.populated().await;
    let store = store(&fixture).await;
    // A current wire token cannot authorize bootstrap/upgrade of an old DB.
    store
        .connection()
        .execute(
            &Query::update()
                .table(Alias::new("trove_management_metadata"))
                .value(Alias::new("schema_version"), Expr::val(1_i32))
                .to_owned(),
        )
        .await
        .unwrap();
    store.close().await.unwrap();
    process(&fixture, "rejected");
}

// The shared-lock probe and the one-shot exclusive flock must not overlap.
// SQLite holds its writer transaction on the real connection throughout.
#[tokio::test]
async fn abandoned_recover_observer_keeps_all_gates_until_real_database_close() {
    let fixture = Fixture::external();
    fixture.populated().await;
    let before = claims(&fixture, 1).await;
    let blocking_store = store(&fixture).await;
    // A real SQLite RESERVED writer blocks maintenance's first transaction
    // while immutable read admission remains possible; no timing hook or sleep.
    let transaction: DatabaseTransaction = blocking_store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let writer = File::open(fixture.instance.join("writer.lock")).unwrap();
    writer.try_lock().unwrap();
    let sources = fixture.source_guards();
    let request = Request {
        protocol: PROTOCOL.into(),
        action: Action::Recover,
        request_id: "1".repeat(32),
        instance_id: "1234567890abcdef1234567890abcdef".into(),
        session_id: "offline".into(),
        artifact: "a".repeat(64),
        instance_root: fixture.instance.to_str().unwrap().into(),
        generation: fixture.generation.clone(),
        generation_sha256: fixture.generation_sha256.clone(),
        data_root: fixture.data.to_str().unwrap().into(),
        target: format!("unix:{}", fixture.instance.join("s").display()),
        format: FORMAT.into(),
        writer_lock_fd: Some(writer.as_raw_fd()),
        source_lock_fds: sources
            .iter()
            .zip(["file-store-migration", "file-store-writers"])
            .map(|(file, role)| SourceLockFd {
                role: role.into(),
                fd: file.as_raw_fd(),
            })
            .collect(),
    };
    let observer = tokio::spawn(execute(request, Some(writer), sources));
    let host_lock = fixture.data.join("library/host.lock");
    tokio::time::timeout(Duration::from_secs(15), async {
        while !busy(host_lock.clone()) {
            assert!(!observer.is_finished(), "maintenance ended before locking");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    observer.abort();
    assert!(matches!(observer.await, Err(error) if error.is_cancelled()));
    let gates = [
        fixture.instance.join("writer.lock"),
        fixture.instance.join("legacy/migration.lock"),
        fixture.instance.join("legacy/active-writers.lock"),
        host_lock,
    ];
    assert!(gates.iter().all(|path| busy(path.clone())));
    transaction.rollback().await.unwrap();
    blocking_store.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while gates.iter().any(|path| busy(path.clone())) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    paused_without_losing_intent(&fixture, before).await;
    generation_case(&fixture, "readonly");
}
