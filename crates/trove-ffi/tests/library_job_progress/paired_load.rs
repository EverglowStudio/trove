use super::{WORKSPACE, converged, seed_episode, support};
use crate::open_pair;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, sleep_until};
use trove_core::library::Library;
use trove_ffi::{LibraryLocation, TroveLibrary, TroveMediaBrowser, TroveOnlinePlayback};

const EPISODES: [&str; 2] = ["e1", "e2"];

async fn select_episode(
    browser: &TroveMediaBrowser,
    episode: &str,
    clip: &str,
    position: u64,
) -> Arc<TroveOnlinePlayback> {
    browser
        .paired_files("authority".into(), true)
        .await
        .unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 2);
    let title = format!("{episode}.mp4");
    let index = page
        .entries
        .iter()
        .position(|row| row.title == title && !row.folder)
        .unwrap();
    let playback = browser
        .play(page.revision, index as u32, "sender".into())
        .await
        .unwrap();
    assert_eq!(playback.clip_id(), clip);
    assert!(playback.is_filed() && !playback.is_local());
    assert_eq!(playback.position_ms(), position);
    playback
}

// Query both rows locally so a switch cannot silently overwrite the other episode.
async fn observe(
    authority: &Library,
    replica: &Library,
    clips: &[String; 2],
    expected: &[(u64, u64); 2],
    start: Instant,
) -> Duration {
    Box::pin(converged(authority, replica)).await;
    let page = replica.media().continue_page(String::new()).await.unwrap();
    assert_eq!(page.rows.len(), 2);
    assert!(page.next.is_none());
    for (i, clip) in clips.iter().enumerate() {
        let row = page
            .rows
            .iter()
            .find(|row| row.clip.clip_id == *clip)
            .unwrap();
        assert_eq!(row.clip.episode, EPISODES[i]);
        assert_eq!(row.sessions.len(), 1);
        let head = &row.sessions[0];
        assert_eq!(&head.clip_id, clip);
        assert_eq!(head.device, "sender");
        assert!(!head.completed);
        assert_eq!((head.sequence, head.position_ms), expected[i]);
    }
    start.elapsed()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "loopback contention companion, requires TROVE_MEDIA_FIXTURES and TROVE_CONTENTION_SECONDS"]
async fn paired_episode_contention() {
    let (seconds, rounds) = match std::env::var("TROVE_CONTENTION_SECONDS").as_deref() {
        Ok("12") => (12, 2usize),
        Ok("1800") => (1800, 100),
        _ => panic!("TROVE_CONTENTION_SECONDS must be 12 or 1800"),
    };
    let duration = Duration::from_secs(seconds);
    let interval = duration / rounds as u32;
    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let h = support::Harness::open().await;
    let authority = Library::local(h.host.files().owner(), WORKSPACE);
    let (work, first) = Box::pin(seed_episode(&h, &authority, &fixtures, "e1", false)).await;
    let (other_work, second) = Box::pin(seed_episode(&h, &authority, &fixtures, "e2", false)).await;
    assert_eq!(work, other_work);
    assert_ne!(first, second);
    let clips = [first, second];
    let roots =
        std::array::from_fn::<_, 3, _>(|_| tempfile::tempdir_in(h.temporary.path()).unwrap());
    let sender = Box::pin(open_pair(&h.host, roots[0].path())).await;
    let left = Box::pin(open_pair(&h.host, roots[1].path())).await;
    let right = Box::pin(open_pair(&h.host, roots[2].path())).await;
    let writer = Library::local(sender.mac.files().owner(), WORKSPACE);
    let a = Library::local(left.mac.files().owner(), WORKSPACE);
    let b = Library::local(right.mac.files().owner(), WORKSPACE);
    let local =
        TroveLibrary::from_host(sender.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
            .await
            .unwrap();
    let browser = TroveMediaBrowser::new(local.clone());

    // Retain only closed playback handles for late saves, even in the two-round run.
    let mut previous = Vec::new();
    for (i, episode) in EPISODES.iter().enumerate() {
        let old = select_episode(&browser, episode, &clips[i], 0).await;
        assert!(old.media().close().await.unwrap().first_error.is_none());
        previous.push(old);
    }
    let mut expected = [(0, 0); 2];
    Box::pin(converged(&authority, &writer)).await;
    let mut ids = std::collections::HashSet::new();
    for node in [&authority, &writer, &a, &b] {
        assert!(ids.insert(node.state().await.unwrap().peer_id));
    }
    for replica in [&a, &b] {
        Box::pin(observe(
            &authority,
            replica,
            &clips,
            &expected,
            Instant::now(),
        ))
        .await;
    }

    let mut samples = Vec::with_capacity(rounds);
    let epoch = Instant::now();
    for round in 0..rounds {
        let due = epoch + interval * round as u32;
        if round > 0 {
            sleep_until(due).await;
        }
        let query = Instant::now();
        let i = round % 2;
        let episode = EPISODES[i];
        let current = select_episode(&browser, episode, &clips[i], expected[i].1).await;
        let sequence = round as u64 + 1;
        let position = 500 + (sequence * 4211) % 11000;
        let start = Instant::now();
        assert!(current.save(sequence, position, false).await.unwrap());
        let saved = start.elapsed();
        expected[i] = (sequence, position);
        let (left_visible, right_visible, stale) = tokio::join!(
            Box::pin(observe(&authority, &a, &clips, &expected, start)),
            Box::pin(observe(&authority, &b, &clips, &expected, start)),
            previous[i].save(sequence + 100, 1, true),
        );
        assert!(!stale.unwrap(), "superseded {episode} save succeeded");
        let visible = left_visible.max(right_visible);
        samples.push(visible);
        println!(
            "paired_contention sequence={sequence} episode={episode} position_ms={position} offset_us={} lag_us={} query_play_us={} saved_us={} left_us={} right_us={} visible_us={}",
            (query - epoch).as_micros(),
            (query - due).as_micros(),
            (start - query).as_micros(),
            saved.as_micros(),
            left_visible.as_micros(),
            right_visible.as_micros(),
            visible.as_micros()
        );
        assert!(current.media().close().await.unwrap().first_error.is_none());
        previous[i] = current;
    }
    sleep_until(epoch + duration).await;
    for replica in [&a, &b] {
        Box::pin(observe(
            &authority,
            replica,
            &clips,
            &expected,
            Instant::now(),
        ))
        .await;
    }
    Box::pin(converged(&authority, &writer)).await;
    drop(previous);
    browser.close().await;
    drop(browser);
    support::drained(&local.close().await, false);
    drop((local, writer, a, b, authority));
    sender.close().await;
    left.close().await;
    right.close().await;
    for root in roots {
        root.close().unwrap();
    }
    h.close().await;
    samples.sort_unstable();
    let p95 = samples[(rounds * 95).div_ceil(100) - 1];
    println!(
        "paired_contention seconds={seconds} samples={rounds} min_us={} p95_us={} max_us={}",
        samples[0].as_micros(),
        p95.as_micros(),
        samples[rounds - 1].as_micros()
    );
    assert!(p95 <= Duration::from_secs(3));
}
