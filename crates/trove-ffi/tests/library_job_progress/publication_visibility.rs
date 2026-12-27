//! Loopback RSS through four independent, already paired Item replicas.
use super::*;
use crate::{open_pair, paired_media::converged};
use std::{collections::HashSet, time::Instant};
use trove_core::library::{
    Library,
    media::{MediaFile, MediaFileRole},
};
use trove_management::media_schedule::Download;

async fn observe(
    authority: &Library,
    replica: &Library,
    clip: &str,
    primary: &MediaFile,
    number: u32,
    start: Instant,
) -> Duration {
    converged(authority, replica).await;
    let media = replica.media();
    let mut after = String::new();
    let mut seen = HashSet::new();
    loop {
        let (rows, next) = media.filed_clips(after).await.unwrap();
        for row in rows {
            if row.clip_id == clip {
                assert_eq!(row.season, ((number - 1) / 35 + 1).to_string());
                assert_eq!(row.episode, ((number - 1) % 35 + 1).to_string());
            }
            assert!(seen.insert(row.clip_id));
        }
        let Some(cursor) = next else { break };
        after = cursor;
    }
    assert_eq!(seen.len(), number as usize);
    assert!(seen.contains(clip));
    let files = media.clip_files(clip).await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].item_id, primary.item_id);
    assert_eq!(files[0].role, MediaFileRole::Primary);
    assert_eq!(files[0].file, primary.file);
    assert!(!files[0].local_ready);
    start.elapsed()
}

fn ffprobe() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|d| d.join("ffprobe"))
        .find(|p| p.is_file())
        .unwrap()
}

async fn approved_feed(h: &support::Harness) -> (TcpListener, MediaSchedule) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", listener.local_addr().unwrap());
    let store = &h.host.management().store;
    let sub = LocalRss::approve(store, WORKSPACE, "Series".into(), url, RssScope::All)
        .await
        .unwrap();
    let feed = MediaSchedule::open(store, WORKSPACE, &sub).await.unwrap();
    (listener, feed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the generated episodes, ffprobe and 40 GiB free"]
async fn publication_to_four_item_replicas() {
    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let mut bytes = std::fs::read(fixtures.join("e1.mp4")).unwrap();
    // A legal free box makes every episode a distinct CAS object.
    bytes.extend_from_slice(b"\0\0\0\x0cfree");
    let prefix = bytes.len();
    let probe = ffprobe();
    let h = support::Harness::open().await;
    let authority = Library::local(h.host.files().owner(), WORKSPACE);
    authority.media().initialize().await.unwrap();
    let mut identities = HashSet::from([authority.state().await.unwrap().peer_id]);
    let mut pairs = Vec::new();
    let mut replicas = Vec::new();
    for _ in 0..4 {
        let root = tempfile::tempdir_in(h.temporary.path()).unwrap();
        let pair = open_pair(&h.host, root.path()).await;
        let replica = Library::local(pair.mac.files().owner(), WORKSPACE);
        Box::pin(converged(&authority, &replica)).await;
        assert!(identities.insert(replica.state().await.unwrap().peer_id));
        pairs.push((pair, root));
        replicas.push(replica);
    }
    let (listener, feed) = approved_feed(&h).await;
    let stage = tempfile::tempdir_in(h.temporary.path()).unwrap();
    let stop = CancellationToken::new();
    let mut samples = Vec::new();
    let mut hashes = HashSet::new();
    for number in 1..=105u32 {
        bytes.truncate(prefix);
        bytes.extend_from_slice(&number.to_be_bytes());
        // Start before the feed request, including transfer, verification and publication.
        let start = Instant::now();
        let report = timeout(Duration::from_secs(30), async {
            let episodes = [number];
            let requests = [0, 4096, bytes.len()];
            let (_, result) = tokio::join!(
                serve_feed(&listener, &bytes, &episodes, &requests),
                Box::pin(feed.refresh_rss(stage.path().into(), probe.clone(), &stop))
            );
            result.unwrap()
        })
        .await
        .unwrap();
        let published = start.elapsed();
        assert!(report.failed.is_empty(), "{report:?}");
        let [Download::Published { clip_id, file_id }] = report.published.as_slice() else {
            panic!("unexpected publication {report:?}")
        };
        let files = authority.media().clip_files(clip_id).await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(files[0].local_ready);
        assert_eq!(files[0].item_id, *file_id);
        assert_eq!(files[0].file.size, bytes.len() as u64);
        assert!(hashes.insert(files[0].file.hash.clone()));
        let times = futures::future::join_all(
            replicas
                .iter()
                .map(|replica| observe(&authority, replica, clip_id, &files[0], number, start)),
        )
        .await;
        println!(
            "rss number={number} published_us={} visible_us={:?}",
            published.as_micros(),
            times.iter().map(Duration::as_micros).collect::<Vec<_>>()
        );
        if number > 5 {
            samples.push(*times.iter().max().unwrap());
        }
    }
    drop((feed, replicas, authority));
    for (pair, root) in pairs {
        pair.close().await;
        root.close().unwrap();
    }
    stage.close().unwrap();
    h.close().await;
    samples.sort_unstable();
    assert_eq!(samples.len(), 100);
    println!(
        "publication_visibility loopback samples=100 observers=4 p50_us={} p95_us={} max_us={}",
        samples[49].as_micros(),
        samples[94].as_micros(),
        samples[99].as_micros()
    );
    assert!(samples[94] <= Duration::from_secs(5));
}

/// Publish once to put the real NAS loop on its regular deadline. Announce a
/// new episode as soon as the queue is idle, without waking or advancing time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "15 real minutes, two generated episodes, ffprobe and 40 GiB free"]
async fn automatic_discovery_with_an_idle_queue() {
    measure_discovery(Duration::ZERO).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "15 real minutes, two generated episodes, ffprobe and 40 GiB free"]
async fn automatic_discovery_with_upstream_delay() {
    measure_discovery(Duration::from_secs(1)).await;
}

async fn measure_discovery(feed_delay: Duration) {
    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let first = std::fs::read(fixtures.join("e1.mp4")).unwrap();
    let next = std::fs::read(fixtures.join("e2.mp4")).unwrap();
    let h = support::Harness::open().await;
    let stage = tempfile::tempdir_in(h.temporary.path()).unwrap();
    let (listener, feed) = approved_feed(&h).await;
    feed.set_rss_automatic(true).await.unwrap();
    let store = &h.host.management().store;
    let stop = CancellationToken::new();
    let ready = tokio::sync::Notify::new();
    let upstream = async {
        serve_feed(&listener, &first, &[1], &[0, 4096, first.len()]).await;
        ready.notified().await;
        let visible = Instant::now();
        // Completion of the first media range proves that discovery and
        // release matching have already happened.
        serve_series(&listener, "Series", &next, &[2], &[0, 4096], feed_delay).await;
        let discovered = visible.elapsed();
        serve_feed(&listener, &next, &[2], &[next.len()]).await;
        (visible, discovered)
    };
    let mut calls = 0;
    let start = Instant::now();
    let driver = MediaSchedule::run_nas(store, WORKSPACE, &stop, |_, ticket| {
        assert!(matches!(
            ticket,
            trove_management::media_schedule::NasRefresh::Feed
        ));
        calls += 1;
        let number = calls;
        let feed = &feed;
        let stop = &stop;
        let ready = &ready;
        let root = stage.path();
        async move {
            let report = Box::pin(feed.refresh_due_rss(root.into(), ffprobe(), stop))
                .await
                .unwrap();
            assert!(report.failed.is_empty(), "{report:?}");
            assert_eq!(report.published.len(), 1);
            println!(
                "automatic episode={number} elapsed_ms={}",
                start.elapsed().as_millis()
            );
            match number {
                1 => ready.notify_one(),
                2 => stop.cancel(),
                _ => panic!("unexpected poll"),
            }
        }
    });
    let ((visible, discovered), status) = timeout(Duration::from_secs(960), async {
        tokio::join!(upstream, Box::pin(driver))
    })
    .await
    .unwrap();
    status.unwrap();
    let published = visible.elapsed();
    assert_eq!(calls, 2);
    let media = Library::local(h.host.files().owner(), WORKSPACE);
    let (rows, next) = media.media().filed_clips(String::new()).await.unwrap();
    assert!(next.is_none());
    assert_eq!(rows.len(), 2);
    let mut episodes: Vec<_> = rows.into_iter().map(|clip| clip.episode).collect();
    episodes.sort_unstable();
    assert_eq!(episodes, ["1", "2"]);
    drop((media, feed));
    stage.close().unwrap();
    h.close().await;
    println!(
        "automatic feed_delay_ms={} discovery_us={} published_us={}",
        feed_delay.as_millis(),
        discovered.as_micros(),
        published.as_micros()
    );
    assert!(discovered <= Duration::from_secs(900));
}
