#![cfg(unix)]
//! Host budget contracts over temporary SQLite, without provider execution.

use std::{path::Path, time::Duration};
use trove_host::{Config, JobBudget, TroveHost};
use trove_management::{
    Error,
    api::{Job, JobPage, Mutation, Record, Source, Submit, record},
};
use weft_ingest::jobs::{JobError, JobKey, JobRecord, JobState};

const WORKSPACE: &str = "job-budget-contract";

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn source(source_id: &str, node: &str) -> Mutation {
    Mutation {
        command_id: id(),
        record: Some(Record {
            value: Some(record::Value::Source(
                Source {
                    id: source_id.into(),
                    workspace_id: WORKSPACE.into(),
                    provider: "fixture".into(),
                    remote_id: "synthetic-source".into(),
                    label: "Synthetic budget source".into(),
                    entry_name: "Synthetic files".into(),
                    enabled: true,
                    execution_node_id: node.into(),
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

fn submit(source_id: &str) -> Submit {
    Submit {
        start: Some(false),
        command_id: id(),
        source_id: source_id.into(),
        artifact: "fixture:job-budget-contract".into(),
        max_file_bytes: 1024,
        ..Default::default()
    }
}

fn key(command_id: &str) -> JobKey {
    JobKey {
        namespace: "trove".into(),
        command_id: command_id.into(),
    }
}

fn assert_budget(host: &TroveHost, expected: u32) {
    assert_eq!(host.management().store.job_budget().max_jobs(), expected);
    assert_eq!(
        host.files().ingest().jobs().job_budget().max_jobs(),
        expected
    );
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    jobs: Vec<Job>,
    // Full records include the immutable request, digest and all durable job state.
    retained: Vec<JobRecord>,
}

async fn snapshot(host: &TroveHost) -> Snapshot {
    let management = host.management();
    assert!(management.plugins().await.plugins.is_empty());
    let page = management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(page.next.is_empty());
    let retained = host
        .files()
        .ingest()
        .jobs()
        .list("trove", "", 128)
        .await
        .unwrap();
    assert_eq!(page.jobs.len(), retained.len());
    for (job, stored) in page.jobs.iter().zip(&retained) {
        let JobRecord::Full(stored) = stored else {
            panic!("unstarted jobs must retain their original requests");
        };
        assert_eq!(job.command_id, stored.request.key.command_id);
        assert_eq!(job.state, "pending");
        assert_eq!(stored.state, JobState::Pending);
        assert_eq!(stored.attempt, 0);
        assert_eq!(stored.revision, 1);
        assert_eq!(stored.request.plugin_id, "fixture");
        assert_eq!(stored.request.source, "synthetic-source");
        assert_eq!(stored.request.target_node, host.files().owner().identity());
        assert_eq!(stored.request.space.app_id, "trove");
        assert_eq!(stored.request.space.workspace_id, WORKSPACE);
        assert_eq!(stored.request_digest, stored.request.digest().unwrap());
    }
    Snapshot {
        jobs: page.jobs,
        retained,
    }
}

async fn assert_replay_and_conflict(host: &TroveHost, commands: &[Submit], expected: &Snapshot) {
    assert_eq!(&snapshot(host).await, expected);
    let management = host.management();
    for command in commands {
        let original = expected
            .jobs
            .iter()
            .find(|job| job.command_id == command.command_id)
            .unwrap();
        assert_eq!(&management.submit(command.clone()).await.unwrap(), original);
        assert_eq!(
            &management.job(&command.command_id).await.unwrap(),
            original
        );
        let mut changed = command.clone();
        changed.max_file_bytes += 1;
        assert!(matches!(
            management.submit(changed).await,
            Err(Error::Conflict)
        ));
    }
    assert_eq!(&snapshot(host).await, expected);
}

async fn assert_capacity_without_insert(host: &TroveHost, command: &Submit) {
    let management = host.management();
    assert!(matches!(
        management.submit(command.clone()).await,
        Err(Error::Job(JobError::Capacity))
    ));
    // The failed quota reservation rolls back both the binding and the job.
    assert!(matches!(
        management.job(&command.command_id).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        host.files()
            .ingest()
            .jobs()
            .query(&key(&command.command_id))
            .await,
        Err(JobError::NotFound)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_budget_is_shared_and_strict_reopen_preserves_jobs_and_requests() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("library");
    let host =
        TroveHost::initialize_with_job_budget(config(&root), None, JobBudget::new(2).unwrap())
            .await
            .unwrap();
    assert_budget(&host, 2);
    let node = host.files().owner().identity().to_owned();
    let source_id = id();
    host.management()
        .store
        .mutate(source(&source_id, &node))
        .await
        .unwrap();
    let mut commands = vec![submit(&source_id), submit(&source_id)];
    for command in &commands {
        let job = host.management().submit(command.clone()).await.unwrap();
        assert_eq!(job.command_id, command.command_id);
        assert_eq!(job.source_id, source_id);
        assert_eq!(job.state, "pending");
    }
    let original = snapshot(&host).await;
    assert_eq!(original.jobs.len(), 2);
    let third = submit(&source_id);
    assert_capacity_without_insert(&host, &third).await;
    assert_replay_and_conflict(&host, &commands, &original).await;
    host.close().await.unwrap();
    drop(host);

    // An admission budget below retained usage must not rewrite or hide existing work.
    let host = TroveHost::open_with_job_budget(config(&root), None, JobBudget::new(1).unwrap())
        .await
        .unwrap();
    assert_budget(&host, 1);
    assert_eq!(host.files().owner().identity(), node);
    assert_replay_and_conflict(&host, &commands, &original).await;
    assert_capacity_without_insert(&host, &third).await;
    assert_eq!(snapshot(&host).await, original);
    host.close().await.unwrap();
    drop(host);

    let host = TroveHost::open_with_job_budget(config(&root), None, JobBudget::new(3).unwrap())
        .await
        .unwrap();
    assert_budget(&host, 3);
    assert_eq!(host.files().owner().identity(), node);
    assert_replay_and_conflict(&host, &commands, &original).await;
    let appended = host.management().submit(third.clone()).await.unwrap();
    assert_eq!(appended.command_id, third.command_id);
    assert_eq!(appended.source_id, source_id);
    assert_eq!(appended.state, "pending");
    commands.push(third);
    let extended = snapshot(&host).await;
    assert_eq!(extended.jobs.len(), 3);
    assert!(extended.jobs.contains(&appended));
    for job in &original.jobs {
        assert!(extended.jobs.contains(job));
    }
    for stored in &original.retained {
        assert!(extended.retained.contains(stored));
    }
    let fourth = submit(&source_id);
    assert_capacity_without_insert(&host, &fourth).await;
    assert_replay_and_conflict(&host, &commands, &extended).await;
    host.close().await.unwrap();
    drop(host);

    let host = TroveHost::open_with_job_budget(config(&root), None, JobBudget::new(3).unwrap())
        .await
        .unwrap();
    assert_budget(&host, 3);
    assert_eq!(host.files().owner().identity(), node);
    assert_replay_and_conflict(&host, &commands, &extended).await;
    assert_capacity_without_insert(&host, &fourth).await;
    assert_eq!(snapshot(&host).await, extended);
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_host_keeps_the_4096_budget_on_initialize_and_strict_reopen() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("library");
    assert_eq!(JobBudget::default().max_jobs(), 4096);
    let host = TroveHost::initialize(config(&root)).await.unwrap();
    assert_budget(&host, 4096);
    let node = host.files().owner().identity().to_owned();
    host.close().await.unwrap();
    drop(host);

    let host = TroveHost::open(config(&root)).await.unwrap();
    assert_budget(&host, 4096);
    assert_eq!(host.files().owner().identity(), node);
    host.close().await.unwrap();
}
