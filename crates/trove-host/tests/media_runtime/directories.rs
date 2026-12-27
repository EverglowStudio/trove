use super::*;
use std::time::Instant;
use trove_management::media_schedule::LocalDirectory;

const THREE_HOURS: Duration = Duration::from_secs(3 * 3600);

async fn fixture() -> Fixture {
    let f = Fixture::new().await;
    // A listing must leave an initialized media collection empty. The
    // directory worker does not install browse indexes or touch media items.
    Library::local(f.host.files().owner(), WORKSPACE)
        .media()
        .initialize()
        .await
        .unwrap();
    f
}

async fn approve(f: &Fixture, allow_local: bool) -> Result<String, Error> {
    LocalDirectory::approve(
        &f.host.management().store,
        WORKSPACE,
        "Blue Skies".into(),
        f.url("shows/"),
        Some(2),
        allow_local,
    )
    .await
}

async fn open(f: &Fixture, id: &str) -> MediaSchedule {
    MediaSchedule::open(&f.host.management().store, WORKSPACE, id)
        .await
        .unwrap()
}

#[path = "webdav.rs"]
mod webdav;
use webdav::{listing, propfind};

async fn no_import(f: &Fixture, schedule: &MediaSchedule) {
    assert!(schedule.pending().await.unwrap().is_empty());
    let library = Library::local(f.host.files().owner(), WORKSPACE);
    let (clips, next) = library.media().filed_clips(String::new()).await.unwrap();
    assert!(clips.is_empty() && next.is_none());
    f.quiet().await;
}

async fn check_index(
    schedule: &MediaSchedule,
    service: &NasMedia,
    count: usize,
) -> (i64, i64, String) {
    timeout(WAIT, async {
        loop {
            assert!(
                service.first_failure().is_none(),
                "{:?}",
                service.first_failure()
            );
            if let Some(index) = schedule.directory_index().await.unwrap()
                && index.scanned == count as u32 + 1
            {
                assert!(index.indexed_at_ms > 0 && index.matched_at_ms >= index.indexed_at_ms);
                assert_eq!(index.hits.len(), count);
                let mut hits = index.hits;
                hits.sort_by_key(|hit| hit.episode.number);
                for (i, hit) in hits.iter().enumerate() {
                    assert_eq!(hit.episode.season, 2);
                    assert_eq!(hit.episode.number, i as u32 + 1);
                    assert_eq!(hit.edition, ["original", "v2"][i]);
                    assert!(!hit.source_id.is_empty());
                }
                if count == 2 {
                    assert_ne!(hits[0].source_id, hits[1].source_id);
                }
                return (
                    index.indexed_at_ms,
                    index.matched_at_ms,
                    hits[0].source_id.clone(),
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

async fn watch(timed: bool) {
    let mut f = fixture().await;
    let start = Instant::now();
    let id = approve(&f, true).await.unwrap();
    let schedule = open(&f, &id).await;
    assert!(schedule.directory_index().await.unwrap().is_none());
    let service = f.start(f.dir.path().join("unused"));
    let mut socket = propfind(&f.server, WAIT).await;
    socket.write_all(listing(1).as_bytes()).await.unwrap();
    drop(socket);
    let first = check_index(&schedule, &service, 1).await;
    let visible = Instant::now();
    no_import(&f, &schedule).await;
    timeout(WAIT, service.close()).await.unwrap().unwrap();
    assert!(service.first_failure().is_none());
    drop((schedule, service));
    f.host.close().await.unwrap();
    f.host = TroveHost::open(f.config.clone()).await.unwrap();

    let schedule = open(&f, &id).await;
    let service = f.start(f.dir.path().join("unused"));
    assert_eq!(check_index(&schedule, &service, 1).await, first);
    f.quiet().await;
    if timed {
        // Episode two is visible throughout the restart and the idle interval.
        let mut socket = propfind(&f.server, THREE_HOURS).await;
        let discovery = visible.elapsed();
        assert!(start.elapsed() >= Duration::from_secs(178 * 60));
        socket.write_all(listing(2).as_bytes()).await.unwrap();
        drop(socket);
        let second = check_index(&schedule, &service, 2).await;
        assert!(second.0 > first.1);
        assert_eq!(second.2, first.2);
        let matched_ms = second.1 - second.0;
        println!(
            "nas_directory discovery_ms={} match_ms={matched_ms}",
            discovery.as_millis()
        );
        assert!(discovery <= THREE_HOURS && matched_ms <= 300_000);
    }
    timeout(WAIT, service.close()).await.unwrap().unwrap();
    assert!(service.first_failure().is_none());
    no_import(&f, &schedule).await;
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_index_and_deadline_survive_restart() {
    timeout(3 * WAIT, watch(false)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "waits for the real 178-minute NAS directory deadline"]
async fn directory_discovers_second_episode_after_restart() {
    timeout(THREE_HOURS, watch(true)).await.unwrap();
}

async fn interrupt(revoke: bool) {
    let f = fixture().await;
    if revoke {
        assert!(approve(&f, false).await.is_err());
        let idle = f.start(f.dir.path().join("unused"));
        f.quiet().await;
        idle.close().await.unwrap();
        assert!(idle.first_failure().is_none());
    }
    let id = approve(&f, true).await.unwrap();
    let schedule = open(&f, &id).await;
    let service = f.start(f.dir.path().join("unused"));
    let mut socket = propfind(&f.server, WAIT).await;
    let response = listing(1);
    let (partial, last) = response.as_bytes().split_at(response.len() - 1);
    socket.write_all(partial).await.unwrap();
    assert!(
        timeout(Duration::from_millis(100), socket.read_u8())
            .await
            .is_err()
    );
    assert!(schedule.directory_index().await.unwrap().is_none());
    timeout(WAIT, async {
        if revoke {
            schedule.set_directory_automatic(false).await.unwrap();
        } else {
            service.close().await.unwrap();
        }
        assert!(socket.read_u8().await.is_err());
    })
    .await
    .unwrap();
    // A delayed final byte must not publish the abandoned result.
    let _ = socket.write_all(last).await;
    no_import(&f, &schedule).await;
    if revoke {
        assert!(matches!(
            schedule.directory_index().await,
            Err(Error::Disabled)
        ));
        timeout(WAIT, service.close()).await.unwrap().unwrap();
        let reopened = f.start(f.dir.path().join("unused"));
        f.quiet().await;
        reopened.close().await.unwrap();
        assert!(reopened.first_failure().is_none());
        assert!(matches!(
            open(&f, &id).await.directory_index().await,
            Err(Error::Disabled)
        ));
    } else {
        assert!(schedule.directory_index().await.unwrap().is_none());
    }
    assert!(service.first_failure().is_none());
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_requires_local_consent_and_revocation_drains_the_body() {
    timeout(3 * WAIT, interrupt(true)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_directory_worker_drains_the_body_without_publishing() {
    timeout(3 * WAIT, interrupt(false)).await.unwrap();
}
