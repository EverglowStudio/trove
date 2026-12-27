//! Each sample reopens the existing test library in a fresh process. Only the
//! owning parent rotates the test cache, and only between fully closed hosts.
use super::*;
use std::process::Command;

const SAMPLE: &str = "TROVE_OFFLINE_CHILD";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Metal and TROVE_MEDIA_FIXTURES, with fresh child processes"]
async fn cold_originals() {
    if let Some(input) = std::env::var_os(SAMPLE) {
        child(&input.into_string().unwrap()).await;
        return;
    }
    let (viewport, rounds) = parameters();
    let fixtures = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap())
        .canonicalize()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let host = dir.path().canonicalize().unwrap();
    let root = host.join("host");
    let films = timeout(Duration::from_secs(120), prepare(&root, &fixtures))
        .await
        .unwrap();
    let app = TroveLibrary::open_existing(
        root.display().to_string(),
        "local".into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let cache = app
        .native_host()
        .unwrap()
        .files()
        .root()
        .join("media-cache");
    assert!(cache.canonicalize().unwrap().starts_with(&host));
    for film in &films {
        verify(&app, film).await;
    }
    let closed = app.close().await;
    assert!(
        closed.first_error.is_none()
            && closed.cleanup_errors.is_empty()
            && closed.media_drained
            && closed.cache_closed,
        "{closed:?}"
    );
    drop(app);
    let routes = [Route::File, Route::Cas, Route::Saved];
    let mut times: [[Series; 3]; 2] = Default::default();
    for round in 0..rounds {
        for turn in 0..routes.len() {
            let index = (turn + round) % routes.len();
            for (episode, film) in films.iter().enumerate() {
                let empty = tempfile::tempdir_in(&host).unwrap();
                std::fs::rename(&cache, empty.path().join("previous")).unwrap();
                assert!(!cache.try_exists().unwrap());
                empty.close().unwrap();
                let target = &film.target;
                let input = json!({
                    "viewport":viewport, "route":routes[index],
                    "path":film.path, "clip":film.clip, "item":target.item_id,
                    "entry":target.entry_id, "name":target.display_name,
                    "hash":target.expected_hash, "size":target.expected_size, "type":target.media_type
                });
                let sample = Command::new(std::env::current_exe().unwrap())
                    .current_dir(&host)
                    .env(SAMPLE, input.to_string())
                    .args([
                        "--ignored",
                        "--exact",
                        "local::cold::cold_originals",
                        "--test-threads=1",
                        "--nocapture",
                    ])
                    .status()
                    .unwrap();
                assert!(sample.success(), "{sample}");
                let receipt = host.join("result.json");
                let mut measured: Series =
                    serde_json::from_slice(&std::fs::read(&receipt).unwrap()).unwrap();
                std::fs::remove_file(receipt).unwrap();
                let all = &mut times[episode][index];
                all.open.append(&mut measured.open);
                all.seek.append(&mut measured.seek);
                all.close.append(&mut measured.close);
            }
        }
    }
    report(&films, times, rounds);
}

async fn child(input: &str) {
    let row: serde_json::Value = serde_json::from_str(input).unwrap();
    let text = |key: &str| row[key].as_str().unwrap().to_owned();
    let film = Film {
        path: PathBuf::from(text("path")),
        clip: text("clip"),
        target: LibraryMediaOpenTarget {
            item_id: text("item"),
            entry_id: text("entry"),
            display_name: text("name"),
            expected_hash: text("hash"),
            expected_size: row["size"].as_u64().unwrap(),
            media_type: text("type"),
        },
    };
    let viewport = serde_json::from_value(row["viewport"].clone()).unwrap();
    let route = serde_json::from_value(row["route"].clone()).unwrap();
    let root = std::env::current_dir().unwrap().join("host");
    let app = TroveLibrary::open_existing(
        root.display().to_string(),
        "local".into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(app.clone());
    let mut slot = 0;
    if matches!(route, Route::Saved) {
        browser.downloads().await.unwrap();
        let page = browser.snapshot();
        assert_eq!(page.entries.len(), 2);
        slot = page
            .entries
            .iter()
            .position(|e| e.title == film.target.display_name)
            .unwrap() as u32;
    }
    let playback = Playback {
        app: &app,
        browser: &browser,
        revision: browser.snapshot().revision,
        viewport,
    };
    let mut samples = Series::default();
    timeout(
        Duration::from_secs(35),
        Box::pin(playback.sample(&film, slot, route, &mut samples)),
    )
    .await
    .unwrap();
    let shutdown = Instant::now();
    browser.close().await;
    drop(browser);
    let closed = app.close().await;
    assert!(
        closed.first_error.is_none()
            && closed.cleanup_errors.is_empty()
            && closed.media_drained
            && closed.cache_closed,
        "{closed:?}"
    );
    assert!(shutdown.elapsed() <= Duration::from_secs(5));
    serde_json::to_writer(std::fs::File::create_new("result.json").unwrap(), &samples).unwrap();
}
