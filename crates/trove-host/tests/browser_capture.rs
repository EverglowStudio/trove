#![cfg(unix)]
mod browser_capture_support;

use browser_capture_support::*;
use std::time::Duration;
use trove_host::browser_capture::{Outcome, Snapshot};
use trove_management::api::*;

const WAIT: Duration = Duration::from_secs(30);

async fn observe(
    capture: &trove_host::browser_capture::BrowserCapture,
    predicate: impl Fn(&Snapshot) -> bool,
) -> Snapshot {
    let mut states = capture.states();
    tokio::time::timeout(WAIT, async {
        loop {
            let value = states.borrow_and_update().clone();
            if predicate(&value) {
                return value;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("capture state deadline")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the production browser executable, SHA256 and artifact; no nested build"]
async fn host_claims_once_publishes_and_reopens_without_a_manual_receipt() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let data = root.path().join("library");
    let host = open(&data).await;
    let peer = Peer::open(false).await;
    let service = host.enable_browser_capture(capture_config()).await.unwrap();
    let connection = service.connection().await.unwrap();
    let capture = capture(&peer.origin);
    for _ in 0..2 {
        let response = post(&connection, &capture).await;
        assert_eq!(response.0, 202);
        let receipt: trove_browser_contract::CaptureReceipt =
            serde_json::from_slice(&response.1).unwrap();
        assert_eq!(receipt.capture_id, capture.capture_id);
    }
    let completed = observe(&service, |state| {
        state
            .transfers
            .first()
            .is_some_and(|transfer| transfer.outcome.is_some())
    })
    .await;
    assert_eq!(completed.transfers.len(), 1);
    let transfer = &completed.transfers[0];
    let Some(Outcome::Job(job)) = &transfer.outcome else {
        panic!("capture did not settle successfully");
    };
    assert_eq!(job.state, "completed");
    assert_eq!(job.attempt, Some(1));
    assert_eq!(
        (job.published_files, job.published_bytes),
        (1, CONTENT.len() as u64)
    );
    let original = job.as_ref().clone();
    let command = transfer.command_id.clone();
    let jobs = host
        .management()
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(jobs.jobs.len(), 1);
    let mappings = host
        .management()
        .mappings(MappingPage {
            command_id: command.clone(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(mappings.mappings.len(), 1);
    let mapping = &mappings.mappings[0];
    let read = host
        .read_file(
            "capture-product".into(),
            mapping.item_id.clone(),
            0,
            CONTENT.len() as u32,
        )
        .await
        .unwrap();
    assert!(read.eof);
    assert_eq!(read.bytes, CONTENT);
    let gets = peer.gets();
    assert_eq!(gets, 1);
    host.close().await.unwrap();
    assert!(service.snapshot().closed);
    assert!(service.connection().await.is_err());
    assert!(
        tokio::net::TcpStream::connect(
            connection
                .endpoint
                .strip_prefix("http://")
                .unwrap()
                .split('/')
                .next()
                .unwrap()
        )
        .await
        .is_err()
    );
    let reopened = trove_host::TroveHost::open(config(&data)).await.unwrap();
    assert_eq!(reopened.management().job(&command).await.unwrap(), original);
    let read = reopened
        .read_file(
            "capture-product".into(),
            mapping.item_id.clone(),
            0,
            CONTENT.len() as u32,
        )
        .await
        .unwrap();
    assert_eq!(read.bytes, CONTENT);
    assert_eq!(peer.gets(), gets);
    reopened.close().await.unwrap();
    peer.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the production browser executable, SHA256 and artifact; no nested build"]
async fn host_close_joins_an_active_capture_after_the_close_observer_is_dropped() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let data = root.path().join("library");
    let host = open(&data).await;
    let peer = Peer::open(true).await;
    let service = host.enable_browser_capture(capture_config()).await.unwrap();
    let connection = service.connection().await.unwrap();
    let capture = capture(&peer.origin);
    assert_eq!(post(&connection, &capture).await.0, 202);
    tokio::time::timeout(WAIT, peer.read_started.cancelled())
        .await
        .unwrap();
    let snapshot = observe(&service, |state| {
        state
            .transfers
            .first()
            .is_some_and(|transfer| transfer.job.is_some())
    })
    .await;
    let command = snapshot.transfers[0].command_id.clone();
    let observer = tokio::spawn({
        let service = service.clone();
        async move { service.close().await }
    });
    // begin_close is synchronous and seals HTTP admission. The observer owns no work.
    service.begin_close();
    observer.abort();
    let _ = observer.await;
    tokio::time::timeout(WAIT, host.close())
        .await
        .unwrap()
        .unwrap();
    assert!(service.snapshot().closed);
    service.close().await.unwrap();
    let stopped = service.snapshot();
    let Some(Outcome::Job(job)) = &stopped.transfers[0].outcome else {
        panic!("capture cancellation did not settle");
    };
    assert_eq!(job.state, "cancelled");
    assert_eq!(job.published_files, 0);
    let reopened = trove_host::TroveHost::open(config(&data)).await.unwrap();
    assert_eq!(
        reopened.management().job(&command).await.unwrap().state,
        "cancelled"
    );
    reopened.close().await.unwrap();
    peer.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the production browser executable, SHA256 and artifact; no nested build"]
async fn multi_media_capture_dispatches_each_file_and_unregistered_provider_creates_no_job() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let host = open(&root.path().join("library")).await;
    let peer = Peer::open(false).await;
    let service = host.enable_browser_capture(capture_config()).await.unwrap();
    let connection = service.connection().await.unwrap();

    let mut multi = capture(&peer.origin);
    let mut second = multi.media[0].clone();
    second.url.push_str("?second");
    second.display_name = "capture-2.bin".into();
    multi.media.push(second);
    assert_eq!(post(&connection, &multi).await.0, 202);
    let settled = observe(&service, |state| {
        state
            .transfers
            .first()
            .is_some_and(|transfer| transfer.outcome.is_some())
    })
    .await;
    let Some(Outcome::Job(job)) = &settled.transfers[0].outcome else {
        panic!("multi-media capture did not settle successfully");
    };
    assert_eq!(job.state, "completed");
    assert_eq!(job.published_files, 2);
    assert_eq!(settled.transfers[0].items.len(), 2);

    let mut invalid = capture(&peer.origin);
    invalid.provider = "unregistered-provider".into();
    assert_eq!(post(&connection, &invalid).await.0, 202);
    let rejected = observe(&service, |state| {
        state
            .transfers
            .get(1)
            .is_some_and(|transfer| transfer.outcome.is_some())
    })
    .await;
    assert!(matches!(
        rejected.transfers[1].outcome,
        Some(Outcome::Failed(_))
    ));
    assert!(rejected.transfers[1].job.is_none());
    host.close().await.unwrap();
    peer.close().await;
}
