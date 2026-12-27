use super::*;

#[path = "local/cold.rs"]
mod cold;

struct Film {
    path: PathBuf,
    target: LibraryMediaOpenTarget,
    clip: String,
}

async fn prepare(root: &Path, fixtures: &Path) -> [Film; 2] {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let paths = ["e1.mp4", "e2.mp4"].map(|name| fixtures.join(name));
    let link = Arc::new(Link {
        film: paths[0].clone(),
        import: paths[1].clone(),
        lane: Mutex::default(),
        wait: Default::default(),
        bytes: Default::default(),
    });
    let stop = CancellationToken::new();
    let server = tokio::spawn(link.serve(listener, stop.clone()));
    let client = Client::open(root, &base).await;
    let mut films = Vec::new();
    for (slot, path) in [0, 2].into_iter().zip(paths) {
        let playback = client
            .browser
            .play(client.revision, slot, "offline".into())
            .await
            .unwrap();
        let target = playback
            .download_offline(path.file_name().unwrap().to_str().unwrap().into())
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(target.expected_size, path.metadata().unwrap().len());
        films.push(Film {
            path,
            target,
            clip: playback.clip_id(),
        });
        assert_eq!(
            playback.media().close().await.unwrap(),
            MediaCloseResult::default()
        );
    }
    client.close().await;
    stop.cancel();
    server.await.unwrap();
    assert_ne!(films[0].clip, films[1].clip);
    assert_ne!(films[0].target.expected_hash, films[1].target.expected_hash);
    films.try_into().ok().unwrap()
}

async fn verify(app: &TroveLibrary, film: &Film) {
    let opened = app.open_media_target(film.target.clone()).await.unwrap();
    let media = opened.media();
    let snapshot = media.snapshot();
    let bytes = std::fs::read(&film.path).unwrap();
    assert_eq!(snapshot.source.size, bytes.len() as u64);
    for (i, expected) in bytes.chunks(256 << 10).enumerate() {
        let mut chunk = vec![0; expected.len()];
        media
            .read_at(
                snapshot.generation,
                (i * (256 << 10)) as u64,
                chunk.len() as u32,
                WorkPriority::Visible,
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
            .copy_into(&mut chunk)
            .unwrap();
        assert!(chunk == expected);
    }
    opened.close().await.unwrap();
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
enum Route {
    File,
    Cas,
    Saved,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Series {
    open: Vec<u128>,
    seek: Vec<u128>,
    close: Vec<u128>,
}

fn stats(list: &mut [u128]) -> [u128; 3] {
    list.sort_unstable();
    [50, 95, 100].map(|p| list[(list.len() * p).div_ceil(100) - 1])
}

impl Series {
    fn report(&mut self, name: &str, route: Route, n: usize) -> bool {
        assert_eq!(
            (self.open.len(), self.seek.len(), self.close.len()),
            (n, 4 * n, n)
        );
        let start = stats(&mut self.open);
        let seek = stats(&mut self.seek);
        let close = stats(&mut self.close);
        let pass = start[1] <= 1_000_000 && seek[1] <= 700_000 && close[1] <= 2_000_000;
        println!(
            "local film={name} via={route:?} samples={n} p50_p95_max_us start={start:?} seek={seek:?} close={close:?} pass={pass}"
        );
        pass
    }
}

struct Playback<'a> {
    app: &'a TroveLibrary,
    browser: &'a TroveMediaBrowser,
    revision: u64,
    viewport: (u32, u32),
}

impl Playback<'_> {
    async fn sample(&self, film: &Film, slot: u32, route: Route, samples: &mut Series) {
        let name = film.path.file_name().unwrap().to_str().unwrap();
        let (w, h) = self.viewport;
        let begin = Instant::now();
        let mut original = None;
        let mut saved = None;
        let session = match route {
            Route::File => TroveMediaSession::open_file(film.path.display().to_string())
                .await
                .unwrap(),
            Route::Cas => {
                let file = self
                    .app
                    .open_media_target(film.target.clone())
                    .await
                    .unwrap();
                let session = file.media();
                original = Some(file);
                session
            }
            Route::Saved => {
                let episode = self
                    .browser
                    .play(self.revision, slot, "offline".into())
                    .await
                    .unwrap();
                assert!(episode.is_local());
                assert_eq!(episode.clip_id(), film.clip);
                let session = episode.media();
                saved = Some(episode);
                session
            }
        };
        assert_eq!(session.snapshot().source.size, film.target.expected_size);
        let open_us = begin.elapsed().as_micros();
        let renderer = session.present_native(w, h, 1., 2).await.unwrap();
        renderer.set_audio(true, 0.).await.unwrap();
        let mut ticks = interval(Duration::from_secs_f64(1. / 60.));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut generation = None;
        for target in [0, 6_000_000, 500_000, 6_500_000, 2_000_000] {
            let (since, action) = if target == 0 {
                (begin, MediaCommand::Play)
            } else {
                (
                    Instant::now(),
                    MediaCommand::Seek {
                        position_us: target,
                    },
                )
            };
            let accepted = session.command(action).unwrap().generation;
            assert!(generation.is_none_or(|last| accepted > last));
            generation = Some(accepted);
            let mut picture = None;
            let mut audio = None;
            loop {
                ticks.tick().await;
                renderer.draw(w, h, 1., 1. / 60., 1.).unwrap();
                let state = session.snapshot();
                assert!(state.error.is_none(), "{route:?} {:?}", state.error);
                let f = renderer.observations();
                assert!(
                    since.elapsed() < Duration::from_secs(5),
                    "{name} {route:?} {target} {f:?}"
                );
                if f.generation != accepted {
                    continue;
                }
                if f.audio_read > 0 {
                    audio.get_or_insert(since.elapsed());
                }
                if let (Some(pts), Some(clock)) = (f.first_picture_us, f.first_report_position_us) {
                    assert!(
                        pts.abs_diff(target) < 100_000 && clock.abs_diff(target) < 100_000,
                        "{name} {route:?} {target} {f:?}"
                    );
                    picture.get_or_insert(since.elapsed());
                }
                if let (Some(video), Some(sound)) = (picture, audio) {
                    println!(
                        "local film={name} via={route:?} target_us={target} generation={accepted} open_us={open_us} video_us={} read_us={} pts_us={} clock_us={}",
                        video.as_micros(),
                        sound.as_micros(),
                        f.first_picture_us.unwrap(),
                        f.first_report_position_us.unwrap()
                    );
                    assert!(sound <= video + Duration::from_millis(300));
                    if target == 0 {
                        samples.open.push(video.as_micros());
                    } else {
                        samples.seek.push(video.as_micros());
                    }
                    break;
                }
            }
        }
        let close = Instant::now();
        assert_eq!(renderer.close().await.unwrap(), MediaCloseResult::default());
        if let Some(source) = original {
            source.close().await.unwrap();
        }
        drop(saved);
        let elapsed = close.elapsed();
        assert!(elapsed <= Duration::from_secs(5));
        samples.close.push(elapsed.as_micros());
        let budget = session.snapshot().budget;
        assert_eq!(
            (
                budget.resources,
                budget.in_flight,
                budget.compressed_bytes,
                budget.decoded_bytes
            ),
            (0, 0, 0, 0)
        );
        println!(
            "local film={name} via={route:?} close_us={}",
            elapsed.as_micros()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Metal and TROVE_MEDIA_FIXTURES with two HD or UHD originals"]
async fn offline_originals_after_reopen() {
    run(Some(parameters())).await;
}

fn parameters() -> ((u32, u32), usize) {
    let rounds = std::env::var("TROVE_LOCAL_ROUNDS")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    assert!(matches!(rounds, 1 | 5 | 30));
    let viewport = match std::env::var("TROVE_MEDIA_RTT_PROFILE").as_deref() {
        Ok("mp4-hd") => (1920, 1080),
        Ok("uhd") => (3840, 2160),
        _ => panic!("expected HD or UHD"),
    };
    (viewport, rounds)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES with two HD or UHD originals"]
async fn offline_bytes_after_reopen() {
    run(None).await;
}

async fn run(display: Option<((u32, u32), usize)>) {
    let fixtures = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host");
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
    let browser = TroveMediaBrowser::new(app.clone());
    browser.downloads().await.unwrap();
    let revision = browser.snapshot().revision;
    assert_eq!(browser.snapshot().entries.len(), 2);
    let mut slots = [None; 2];
    for i in 0..2 {
        let view = browser.play(revision, i, "offline".into()).await.unwrap();
        let index = films.iter().position(|f| f.clip == view.clip_id()).unwrap();
        assert!(slots[index].replace(i).is_none());
        assert!(view.is_local());
        assert_eq!(
            view.media().close().await.unwrap(),
            MediaCloseResult::default()
        );
        verify(&app, &films[index]).await;
        println!(
            "verified saved index={index} size={}",
            films[index].target.expected_size
        );
    }
    if let Some((viewport, rounds)) = display {
        let playback = Playback {
            app: &app,
            browser: &browser,
            revision,
            viewport,
        };
        let routes = [Route::File, Route::Cas, Route::Saved];
        let mut times: [[Series; 3]; 2] = Default::default();
        // Keep switching episodes and rotate the first route on each round.
        for round in 0..rounds {
            for r in 0..routes.len() {
                let index = (r + round) % routes.len();
                for (slot, film) in films.iter().enumerate() {
                    timeout(
                        Duration::from_secs(35),
                        Box::pin(playback.sample(
                            film,
                            slots[slot].unwrap(),
                            routes[index],
                            &mut times[slot][index],
                        )),
                    )
                    .await
                    .unwrap();
                }
            }
        }
        report(&films, times, rounds)
    }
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
}

fn report(films: &[Film; 2], mut times: [[Series; 3]; 2], rounds: usize) {
    let mut passed = true;
    for (rows, film) in times.iter_mut().zip(films) {
        for (data, route) in rows.iter_mut().zip([Route::File, Route::Cas, Route::Saved]) {
            passed &= data.report(
                film.path.file_name().unwrap().to_str().unwrap(),
                route,
                rounds,
            );
        }
    }
    assert!(passed);
}
