use super::*;
use std::{collections::HashSet, num::NonZeroU32};
use tokio::{
    sync::watch,
    time::{Duration, Instant, sleep_until},
};
use weft_core::CancellationToken;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated BT load requires TROVE_CONTENTION_SECONDS, ffmpeg, ffprobe and 40 GiB free"]
async fn loopback_torrent_contention() {
    let (seconds, count): (u64, u32) = match std::env::var("TROVE_CONTENTION_SECONDS").as_deref() {
        Ok("12") => (12, 2),
        Ok("1800") => (1800, 100),
        _ => panic!("set TROVE_CONTENTION_SECONDS to 12 or 1800"),
    };
    let window = Duration::from_secs(seconds);
    let interval = window / count;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let seed = root.join("seed");
    let staging = root.join("staging");
    std::fs::create_dir(&seed).unwrap();
    std::fs::create_dir(&staging).unwrap();
    let (video, expected, probe) = synthetic_mp4(&seed);
    let size = expected.len() as u64;
    let digest = blake3::hash(&expected);
    drop(expected);
    let bt = LoopbackTorrent::prepare("fixture", video, staging.clone(), probe)
        .await
        .unwrap();
    let f = Fixture::open(&format!("sqlite:{}", root.join("load.db").display())).await;
    f.owner
        .attach_files(weft_core::files::FileStore::open(root.join("cas")).unwrap())
        .unwrap();
    let library = f.store.library("media").unwrap();
    library.media().initialize().await.unwrap();
    let (schedule, item) = f.subscribe().await;
    let stop = CancellationToken::new();
    let limit = NonZeroU32::new(2 * 1024 * 1024);
    let mut clips = BTreeMap::new();
    let mut files = HashSet::new();
    let mut verified = 0;
    let mut max_wait = Duration::ZERO;
    let start = Instant::now();
    eprintln!("bt start seconds={seconds} episodes={count} seed_bytes={size} blake3={digest}");
    for number in 1..=count {
        let target = EpisodeMatch {
            target: Target {
                episode: episode(1, number),
                edition: "original".into(),
            },
            kind: ReleaseKind::Single,
            height: 1080,
            simplified_chinese: true,
            subtitle_group: None,
        };
        let (send, receive) = watch::channel(BtProgress::default());
        // A slow publication delays the next slot without shifting the whole clock.
        let due = start + interval * (number - 1);
        if number > 1 {
            sleep_until(due).await;
        }
        let began = Instant::now();
        let wait = began.duration_since(due);
        max_wait = max_wait.max(wait);
        eprintln!(
            "bt begin episode={number} elapsed_ms={} wait_ms={}",
            start.elapsed().as_millis(),
            wait.as_millis()
        );
        let Download::Published { file_id, clip_id } =
            Box::pin(bt.download(&schedule, &target, &stop, send.clone(), limit))
                .await
                .unwrap()
        else {
            panic!("BT episode {number} skipped on first download")
        };
        let publish_ms = began.elapsed().as_millis();
        let progress = *receive.borrow();
        assert_eq!(progress.restored, 0);
        assert_eq!(progress.total, size);
        assert_eq!(progress.verified, size);
        verified += progress.verified;
        assert!(files.insert(file_id.clone()));
        assert!(clips.insert(clip_id.clone(), number.to_string()).is_none());
        assert_eq!(
            Box::pin(bt.download(&schedule, &target, &stop, send, limit))
                .await
                .unwrap(),
            Download::Skipped
        );
        let rows = library.media().clip_files(&clip_id).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].item_id, file_id);
        assert!(rows[0].local_ready);
        assert_eq!(rows[0].file.size, size);
        let path = f
            .owner
            .files()
            .unwrap()
            .ready_path(&rows[0].file.hash)
            .await
            .unwrap();
        assert_eq!(blake3::hash(&tokio::fs::read(path).await.unwrap()), digest);
        assert!(schedule.pending().await.unwrap().is_empty());
        assert!(staging.read_dir().unwrap().next().is_none());
        eprintln!(
            "bt published episode={number} clip={clip_id} file={file_id} publish_ms={publish_ms} elapsed_ms={} verified_bytes={verified}",
            start.elapsed().as_millis()
        );
    }
    let drained = start.elapsed();
    sleep_until(start + window).await;

    // The catalog pages at 40 clips, so check every page of the long run.
    let mut after = String::new();
    loop {
        let (page, next) = library.media().filed_clips(after).await.unwrap();
        for clip in page {
            assert_eq!(clip.instance, "fixture");
            assert_eq!(clip.work, item.subscription.external_id.value);
            assert_eq!(clip.season, "1");
            assert_eq!(clip.cut, "original");
            assert_eq!(clips.remove(&clip.clip_id), Some(clip.episode));
        }
        let Some(cursor) = next else { break };
        after = cursor;
    }
    assert!(clips.is_empty());
    assert_eq!(verified, size * u64::from(count));
    drop((library, schedule, bt));
    f.close().await;
    dir.close().unwrap();
    eprintln!(
        "bt complete episodes={count} verified_bytes={verified} max_wait_ms={} drained_ms={} elapsed_ms={}",
        max_wait.as_millis(),
        drained.as_millis(),
        start.elapsed().as_millis()
    );
}
