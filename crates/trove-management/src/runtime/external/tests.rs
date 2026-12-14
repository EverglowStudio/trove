//! External operation contracts with a real Management owner and SQLite.
use super::*;
use weft_core::{files::FileStore, managed_files::ManagedFiles};

async fn open_ingest(
    root: &tempfile::TempDir,
    platform: &Arc<Store>,
) -> (Arc<ManagedFiles>, Arc<IngestRuntime>) {
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.path().join("staging"),
            weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    (files, ingest)
}

#[tokio::test]
async fn close_drains_admitted_cancel_before_the_platform_pool_can_close() {
    let root = tempfile::tempdir().unwrap();
    let platform = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            root.path().join("owner.db").display()
        ))
        .await
        .unwrap(),
    );
    let store = ManagementStore::open(&platform).await.unwrap();
    let input = crate::external::tests::selected(&store).await;
    let (files, ingest) = open_ingest(&root, &platform).await;
    let host = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
    );
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let command = CancelOperation {
        command_id: Uuid::now_v7(),
        operation_id: input.operation.id,
        expected_revision: 1,
    };
    let done = management
        .external_admit(
            command.command_id,
            Some(command.operation_id),
            digest(&command).unwrap(),
            Command::Cancel(command, Vec::new()),
        )
        .unwrap();
    drop(done);
    {
        let closing = management.close();
        tokio::pin!(closing);
        assert!(futures::poll!(&mut closing).is_pending());
        store::finish(tx, Ok(())).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut closing)
            .await
            .unwrap()
            .unwrap();
    }
    let row = store.get_operation(input.operation.id).await.unwrap();
    assert_eq!(row.state, wire::ExternalState::Withdrawn);
    assert!(row.cancel_requested && row.locally_drained);
    assert!(management.get_operation(input.operation.id).await.is_err());
    host.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    drop(management);
    drop(store);
    drop(ingest);
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[test]
fn publication_error_saves_only_the_original_failed_job_before_replay() {
    run_failed_publication(false);
}

#[test]
fn late_failed_publication_preserves_the_newer_command_and_revision() {
    run_failed_publication(true);
}

fn run_failed_publication(supersede: bool) {
    // The full debug publish path exceeds the default libtest thread stack.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || check_failed_publication(supersede))
        .unwrap()
        .join()
        .unwrap();
}

#[tokio::main(flavor = "current_thread")]
async fn check_failed_publication(supersede: bool) {
    use weft_ingest::jobs::{FailureKind, JobFailure};

    let root = tempfile::tempdir().unwrap();
    let platform = Arc::new(Store::open("sqlite::memory:").await.unwrap());
    let store = ManagementStore::open(&platform).await.unwrap();
    let (publish, ready) = crate::external::tests::ready_publication(&store).await;
    let id = publish.operation_id;
    let key = store::job_key(&publish.command_id.to_string()).unwrap();
    let (files, ingest) = open_ingest(&root, &platform).await;
    let host = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
    let failure = JobFailure {
        kind: FailureKind::Provider,
        operation: "download".into(),
        detail: "remote plugin call deadline exceeded".into(),
    };
    // The admission hook runs after submit. Commit a real failure there, then let
    // the missing fixture plugin return an error without a RunHandle snapshot.
    let failed = Arc::new(tokio::sync::Notify::new());
    let resume = CancellationToken::new();
    let admit: DownloadAdmission = {
        let jobs = ingest.jobs().clone();
        let key = key.clone();
        let node = store.node_id.clone();
        let failure = failure.clone();
        let failed = failed.clone();
        let resume = resume.clone();
        Arc::new(move || {
            tokio::runtime::Handle::current().block_on(async {
                if jobs.query(&key).await.unwrap().state() == JobState::Pending {
                    let claim = jobs.claim(&key, &node, "worker", 60_000).await.unwrap();
                    jobs.fail(&claim, failure.clone()).await.unwrap();
                    if supersede {
                        failed.notify_one();
                        tokio::time::timeout(Duration::from_secs(10), resume.cancelled())
                            .await
                            .unwrap();
                    }
                }
            });
            Ok(())
        })
    };
    let management = Management::new_with_download_admission(
        store,
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
        Some(admit),
    );
    let mut first = Box::pin(management.publish_operation(publish.clone()));
    let newer = if supersede {
        // Hold A after ingest commits Failed until B has submitted its own job.
        let _release = resume.drop_guard();
        tokio::select! {
            _ = failed.notified() => {},
            result = &mut first => panic!("publish returned before the failure hook: {result:?}"),
        }
        Some(submit_pending_retry(&management, &publish).await)
    } else {
        None
    };
    let error = first.await.unwrap_err();
    assert!(matches!(error.cause, Error::NotFound));
    let original = ingest.jobs().query(&key).await.unwrap();
    assert!(
        matches!(&original, JobRecord::Full(job) if job.state == JobState::Failed
        && job.attempt == 1 && job.failure.as_ref() == Some(&failure))
    );
    let current = management.get_operation(id).await.unwrap();
    let list = management
        .list_operations(OperationPage {
            source_id: current.binding.source.id,
            after: None,
            limit: 1,
        })
        .await
        .unwrap();
    assert_eq!(list.operations[0].publication, current.publication);
    assert_eq!(list.operations[0].revision, current.revision);

    let recorded = management
        .store
        .external_command(publish.command_id)
        .await
        .unwrap();
    assert_eq!(recorded.command_id, publish.command_id);
    let saved = recorded.publication.as_ref().unwrap();
    assert_eq!(saved.job.as_ref(), Some(&original));
    assert_eq!(saved.ready, ready);
    assert!(saved.completed.is_none() && saved.proof.is_none());

    let (pending, first_failure) = if let Some((pending, retry_error)) = newer {
        assert_eq!(current, pending);
        (pending, retry_error)
    } else {
        assert_eq!(recorded.publication, current.publication);
        let (pending, _) = submit_pending_retry(&management, &publish).await;
        (pending, error.id)
    };

    let replay = management.publish_operation(publish).await.unwrap();
    assert_eq!(replay, recorded);
    assert_eq!(management.get_operation(id).await.unwrap(), pending);
    assert_eq!(ingest.jobs().query(&key).await.unwrap(), original);
    assert_eq!(management.close().await.unwrap_err().id, first_failure);
    host.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    drop((management, ingest));
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

async fn submit_pending_retry(
    management: &Management,
    publish: &PublishOperation,
) -> (OperationReceipt, String) {
    // A new publish on the same accepted order has no durable failure.
    let id = publish.operation_id;
    let current = management.get_operation(id).await.unwrap();
    let retry = PublishOperation {
        command_id: Uuid::now_v7(),
        expected_revision: current.revision,
        ..publish.clone()
    };
    let retry_key = store::job_key(&retry.command_id.to_string()).unwrap();
    let error = management.publish_operation(retry).await.unwrap_err();
    assert!(matches!(error.cause, Error::NotFound));
    let job = management.ingest.jobs().query(&retry_key).await.unwrap();
    assert_eq!(job.state(), JobState::Pending);
    let pending = management.get_operation(id).await.unwrap();
    let publication = pending.publication.as_ref().unwrap();
    assert_eq!(publication.request.key, retry_key);
    assert!(publication.job.is_none());
    assert_eq!(pending.last_dispatch, current.last_dispatch);
    assert_eq!(pending.accepted, current.accepted);

    (pending, error.id)
}
