// Installed into an isolated integration snapshot by the workspace media runner.
// The normal Trove build does not depend on an unverified decoder artifact.
include!("host.rs");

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
