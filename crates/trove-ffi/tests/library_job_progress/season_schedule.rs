//! Exercise independent scheduled feeds across real library restarts. Only the
//! scheduler clock advances here. The idle-queue test uses the physical clock.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use trove_core::library::Library;
use trove_management::media_schedule::{Episode, RSS_INTERVAL_MS};

const BOOKED: &str = "Next season";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated episodes, WEFT_M10_FFPROBE and 40 GiB free"]
async fn three_current_series_and_one_booking_survive_restart() {
    let fixture = support::env_path("TROVE_MEDIA_FIXTURES");
    let bytes = std::fs::read(fixture.join("e2.mp4")).unwrap();
    let probe = support::env_path("WEFT_M10_FFPROBE");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let stage = tempfile::tempdir_in(dir.path()).unwrap();
    let mut origins = BTreeMap::new();
    let mut published = BTreeSet::new();
    for pass in 0..3 {
        let app = if pass == 0 {
            TroveLibrary::initialize_local(root.clone(), WORKSPACE.into()).await
        } else {
            TroveLibrary::open_existing(root.clone(), WORKSPACE.into(), LibraryLocation::Local)
                .await
        }
        .unwrap();
        let host = app.native_host().unwrap();
        let now = 1_800_000_000_000 + pass * RSS_INTERVAL_MS;
        let store = host
            .management()
            .store
            .clone()
            .with_clock(Arc::new(move || now));
        if pass == 0 {
            for name in ["Spring", "Summer", "Autumn", BOOKED] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}/feed", listener.local_addr().unwrap());
                let scope = if name == BOOKED {
                    RssScope::Season(2)
                } else {
                    RssScope::NewSeason(1)
                };
                let id = LocalRss::approve(&store, WORKSPACE, name.into(), url, scope)
                    .await
                    .unwrap();
                let feed = MediaSchedule::open(&store, WORKSPACE, &id).await.unwrap();
                feed.set_rss_automatic(true).await.unwrap();
                assert!(origins.insert(id, (listener, name)).is_none());
            }
        }
        let mut polled = BTreeSet::new();
        let stop = CancellationToken::new();
        let poll = MediaSchedule::run_nas(&store, WORKSPACE, &stop, |id, request| {
            assert!(
                matches!(request, trove_management::media_schedule::NasRefresh::Feed)
                    && polled.insert(id.clone())
            );
            let last = polled.len() == origins.len();
            let (listener, name) = &origins[&id];
            let (store, stop, bytes, probe, stage) = (&store, &stop, &bytes, &probe, stage.path());
            async move {
                let feed = MediaSchedule::open(store, WORKSPACE, &id).await.unwrap();
                // Do not fetch the baseline, the out-of-scope season or any
                // already published episode, even on the next process start.
                let rows = match (pass, *name == BOOKED) {
                    (0, _) => &[9][..],
                    (_, true) => &[9, 71, 36],
                    (_, false) => &[9, 36, 10],
                };
                let sizes = if pass == 1 {
                    vec![0, 4096, bytes.len()]
                } else {
                    vec![0]
                };
                let (_, report) = tokio::join!(
                    serve_series(listener, name, bytes, rows, &sizes, Duration::ZERO),
                    Box::pin(feed.refresh_due_rss(stage.into(), probe.clone(), stop))
                );
                let report = report.unwrap();
                assert!(report.failed.is_empty(), "{name}: {report:?}");
                assert_eq!(report.unmatched, 0);
                assert_eq!(report.discovered, rows.len());
                assert_eq!(report.published.len(), usize::from(pass == 1));
                assert_eq!(report.skipped + report.published.len(), rows.len());
                if last {
                    stop.cancel();
                }
            }
        });
        timeout(Duration::from_secs(45), poll)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(polled.len(), 4);
        let subscriptions = LocalRss::list(&store, WORKSPACE).await.unwrap();
        assert_eq!(subscriptions.len(), 4);
        for row in subscriptions {
            assert_eq!(row.next_poll_ms, Some(now + RSS_INTERVAL_MS));
            let selected = if row.title == BOOKED {
                Episode {
                    season: 2,
                    number: 1,
                }
            } else {
                Episode {
                    season: 1,
                    number: 10,
                }
            };
            assert_eq!(row.calendar.len(), if pass == 0 { 1 } else { 3 });
            for item in row.calendar {
                assert_eq!(item.published, item.episode == selected);
            }
        }
        let library = Library::local(host.files().owner(), WORKSPACE);
        let (clips, cursor) = library.media().filed_clips(String::new()).await.unwrap();
        assert!(cursor.is_none());
        let ids: BTreeSet<_> = clips.into_iter().map(|c| c.clip_id).collect();
        assert_eq!(ids.len(), if pass == 0 { 0 } else { 4 });
        if pass == 1 {
            published = ids;
        } else {
            assert_eq!(ids, published);
        }
        drop((library, store, host));
        support::drained(&app.close().await, true);
    }
}
