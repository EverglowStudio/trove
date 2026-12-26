#![cfg(target_os = "macos")]
include!("host.rs");

#[ignore = "requires the generated media fixtures"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_decode() {
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let bytes = ["e1", "e2"].map(|id| std::fs::read(root.join(format!("{id}.mp4"))).unwrap());
    let server = Server::start(bytes).await;
    let source = server.approve(Package::parse(&template(&server.base, false), None).unwrap());
    let page = source.catalog("", None).await.unwrap();
    let mut images = vec![];
    for entry in &page.items {
        let session = entry.open().await.unwrap().session;
        let report = weft_liberika::decode_session(session, 6_000_000)
            .await
            .unwrap();
        println!("{} {report:?}", entry.key);
        assert_eq!((report.first.width, report.first.height), (640, 360));
        assert_eq!((report.first.pts_us, report.seeked.pts_us), (0, 6_000_000));
        assert!(report.first.pcm_frames > 0 && report.seeked.pcm_frames > 0);
        assert!(report.first.generation < report.seeked.generation);
        assert!(report.close.first_error.is_none() && report.close.cleanup_errors.is_empty());
        images.push((report.first.luma_sum, report.seeked.luma_sum));
    }
    assert_eq!(images.len(), 2);
    assert_ne!(images[0].0, images[1].0);
    assert_ne!(images[0].1, images[1].1);
    source.disable().await;
}

mod presenter;

// Observe the first actual Metal report for a generation which requested
// pinned bytes while the origin was down. A successful HTTP read is not a
// presentation receipt.
#[ignore = "requires generated media fixtures and an offscreen Metal device"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_presenter_recovers_the_same_revision_after_outage() {
    use tokio::time::{Instant, sleep, timeout};
    use weft_liberika::live::{Player, Sidecars};
    use weft_media::{MediaCommand, MediaPhase};
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let original = std::fs::read(root.join("e1.mp4")).unwrap();
    for fault in [Fault::Disconnect, Fault::Stall] {
        let server = Server::start([original.clone(), vec![]]).await;
        let source = server.script("js", CATALOG);
        let item = source.catalog("", None).await.unwrap().items.remove(0);
        let session = item.open().await.unwrap().session;
        let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
        player.set_audio(true, 0.).await.unwrap();
        let open = session.command(MediaCommand::Play).unwrap();
        let initial = presenter::first_frame(
            &player,
            open.generation,
            (640, 360),
            Duration::from_secs(10),
        )
        .await;
        assert!(initial.first_report_position_us.unwrap() < 100_000);
        let position_us = 10_000_000;
        let resume = Instant::now() + Duration::from_secs(10);
        *server.metrics.fault.lock().unwrap() = Some((fault, resume));
        let seek = session.command(MediaCommand::Seek { position_us }).unwrap();
        let observed = presenter::first_frame(
            &player,
            seek.generation,
            (640, 360),
            Duration::from_secs(15),
        )
        .await;
        let now = Instant::now();
        timeout(Duration::from_secs(1), server.metrics.block.notified())
            .await
            .unwrap();
        assert!(now >= resume && now - resume <= Duration::from_secs(5));
        assert!(
            observed
                .first_report_position_us
                .unwrap()
                .abs_diff(position_us)
                < 100_000
        );
        assert_eq!(session.snapshot().capabilities.unwrap().output, "Metal");
        assert!(!server.metrics.unpinned.load(Ordering::SeqCst));
        println!(
            "recover_ms={} generation={} first_us={} reads={}",
            (now - resume).as_millis(),
            seek.generation,
            observed.first_report_position_us.unwrap(),
            server.metrics.reads.load(Ordering::SeqCst)
        );
        assert_eq!(
            timeout(Duration::from_secs(5), player.close())
                .await
                .unwrap()
                .unwrap(),
            Default::default()
        );
        sleep(Duration::from_millis(150)).await;
        assert_eq!(session.snapshot().phase, MediaPhase::Closed);
        assert_eq!(session.snapshot().budget, Default::default());
        source.disable().await;
    }
}
