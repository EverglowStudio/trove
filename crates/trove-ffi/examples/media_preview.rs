//! Loopback catalog and visible AppKit playback with the production bridge.
#[cfg(target_os = "macos")]
mod mac {
    use std::time::{Duration, Instant};
    use trove_ffi as ffi;

    #[allow(dead_code, unused_imports)]
    mod fixture {
        include!("../../trove-media-library/tests/host.rs");

        pub async fn serve() -> (String, impl Drop) {
            let dir = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
            let data = ["e1.mp4", "e2.mp4"].map(|name| std::fs::read(dir.join(name)).unwrap());
            let server = Server::start(data).await;
            (server.base.clone(), server)
        }
    }

    #[link(name = "AppKit", kind = "framework")]
    unsafe extern "C" {
        fn weft_test_show(retained_layer: u64);
        fn weft_test_tick();
        fn weft_test_hide();
    }

    struct Window;
    impl Drop for Window {
        fn drop(&mut self) {
            // SAFETY: one guard per mounted layer on the AppKit thread.
            unsafe { weft_test_hide() }
        }
    }

    type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

    pub fn run() -> Outcome<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()?;
        rt.block_on(preview())
    }

    async fn preview() -> Outcome<()> {
        let (base, _server) = fixture::serve().await;
        if std::env::args().nth(1).as_deref() == Some("--serve-tests") {
            // Keep the same approved, loopback-only fixture alive for hosted XCTest.
            use std::io::Write;
            println!("{base}");
            std::io::stdout().flush()?;
            std::io::stdin().read_line(&mut String::new())?;
            return Ok(());
        }
        let path = tempfile::tempdir()?;
        let library = ffi::TroveLibrary::initialize_local(
            path.path().join("library").display().to_string(),
            "personal".into(),
        )
        .await?;
        let browser = ffi::TroveMediaBrowser::new(library.clone());
        let index = ffi::TroveMediaIndex::fetch(format!("{base}/index"), true).await?;
        assert_eq!(index.plugins(), ["series", "meta"]);
        let mut keys = vec![];
        for n in 0..2 {
            let preview = index.inspect(n).await?;
            let grant = ffi::MediaPluginGrant {
                digest: preview.info().digest,
                instance: "test".into(),
                base: base.clone(),
                allow_local: true,
                allow_post: false,
                scraper_id: None,
                access: None,
            };
            let trial = if n == 0 {
                ffi::MediaTrial::Catalog {
                    title: "A&B".into(),
                }
            } else {
                ffi::MediaTrial::Metadata {
                    query: "A&B".into(),
                }
            };
            keys.push(browser.install(preview, grant, trial).await?);
        }
        browser.close().await;
        let browser = ffi::TroveMediaBrowser::new(library.clone());
        browser.restore().await?;
        assert_eq!(browser.snapshot().plugins.len(), 2);
        browser.browse(keys[0].clone(), String::new()).await?;
        let page = browser.snapshot();
        assert_eq!(page.entries.len(), 2);
        let candidates = browser.lookup(keys[1].clone(), "A&B".into()).await?;
        browser
            .set_metadata_priority(ffi::MediaMetadataPriority {
                title: vec!["meta".into()],
                summary: vec!["meta".into()],
            })
            .await?;
        let mut saved = vec![];
        for n in 0..2 {
            let start = Instant::now();
            let playback = browser.play(page.revision, n, "phone".into()).await?;
            playback
                .accept(vec![candidates[n as usize].clone()])
                .await?;
            let session = playback.media();
            let renderer = playback.present(640, 360, 1., 2).await?;
            // SAFETY: block_on polls this future on main. Consume one retained native layer.
            unsafe { weft_test_show(renderer.retained_layer()) }
            let _window = Window;
            let mut target = None;
            let mut first = None;
            let result: Outcome<()> = async {
                loop {
                    // SAFETY: on the main thread, while the guard owns the window.
                    unsafe { weft_test_tick() }
                    renderer.draw(640, 360, 1., 1. / 60., 1.)?;
                    let state = session.snapshot();
                    if let Some(error) = state.error {
                        return Err(error.into());
                    }
                    let stats = renderer.observations();
                    if start.elapsed() > Duration::from_secs(20) {
                        return Err("presentation timed out".into());
                    }
                    if stats.frames > 0 && first.is_none() {
                        first = Some(start.elapsed());
                    }
                    if stats.audio_read == 0 || stats.frames < 2 {
                        continue;
                    }
                    if target.is_none() && stats.position_us >= 1_500_000 {
                        println!(
                            "episode={} initial_frame_report={first:?} before={stats:?}",
                            n + 1
                        );
                        assert!(stats.subtitle_frames > 0 && stats.danmaku_frames > 0);
                        for index in 0..20 {
                            let position_us = if index == 19 {
                                6_000_000
                            } else {
                                (index % 8 + 1) * 1_000_000
                            };
                            target = Some(
                                session
                                    .command(ffi::MediaCommand::Seek { position_us })?
                                    .generation,
                            );
                            renderer.draw(640, 360, 1., 1. / 60., 1.)?;
                        }
                    }
                    if target == Some(stats.generation) && stats.position_us >= 6_600_000 {
                        assert_eq!(stats.generation, 21);
                        assert!(
                            stats.position_us < 7_600_000
                                && stats.subtitle_frames > 0
                                && stats.danmaku_frames > 0
                        );
                        println!("episode={} after={stats:?}", n + 1);
                        assert!(playback.checkpoint().await?);
                        saved.push(playback.clip_id());
                        if n == 0 {
                            session.command(ffi::MediaCommand::Seek {
                                position_us: 3_000_000,
                            })?;
                        }
                        return Ok(());
                    }
                }
            }
            .await;
            let closed = tokio::time::timeout(Duration::from_secs(5), session.close()).await??;
            assert_eq!(closed, Default::default());
            result?;
        }
        assert_ne!(saved[0], saved[1]);
        for (n, clip) in saved.iter().enumerate() {
            let reopened = browser.play(page.revision, n as u32, "tv".into()).await?;
            assert_eq!(reopened.clip_id(), *clip);
            assert!((6_000..7_600).contains(&reopened.position_ms()));
            println!("episode={} restored={}ms", n + 1, reopened.position_ms());
            assert_eq!(reopened.media().close().await?, Default::default());
        }
        browser.close().await;
        drop(browser);
        let report = library.close().await;
        assert!(report.media_drained && report.first_error.is_none());
        Ok(())
    }
}
#[cfg(target_os = "macos")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    mac::run()
}
#[cfg(not(target_os = "macos"))]
fn main() -> Result<(), &'static str> {
    Err("media_preview requires AppKit on macOS")
}
