use super::*;

#[tokio::test]
#[ignore = "requires ffmpeg with libx265 and AAC"]
async fn mac_rss_requires_local_video_and_intact_audio_samples() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("episode.mp4");
    let stop = CancellationToken::new();
    assert!(
        std::process::Command::new("ffmpeg")
            .args([
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=blue:s=64x64:r=10",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:sample_rate=48000",
                "-map",
                "0:v:0",
                "-map",
                "1:a:0",
                "-map",
                "1:a:0",
                "-disposition:a:0",
                "default",
                "-disposition:a:1",
                "0",
                "-t",
                "1",
                "-c:v",
                "libx265",
                "-x265-params",
                "pools=none:frame-threads=1:log-level=error",
                "-tag:v",
                "hvc1",
                "-c:a",
                "aac",
                "-movflags",
                "+faststart",
            ])
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let bytes = std::fs::read(&path).unwrap();
    let len = bytes.len() as u64;
    let check = || probe(&path, len, &stop, true);
    assert!(matches!(check().await, Ok(Probe::Verified)));
    assert!(probe(&path, len + 1, &stop, true).await.is_err());

    for (tag, field) in [(b"url ", 7), (b"mvhd", 20)] {
        let mut edited = bytes.clone();
        let pos = bytes.windows(4).position(|v| v == tag).unwrap() + field;
        if tag == b"url " {
            edited[pos] = 0;
        } else {
            edited[pos..pos + 4].fill(0);
        }
        std::fs::write(&path, edited).unwrap();
        assert!(matches!(check().await, Ok(Probe::External)));
    }
    let offsets: Vec<_> = bytes
        .windows(4)
        .enumerate()
        .filter_map(|(i, tag)| (tag == b"stco").then_some(i))
        .collect();
    assert_eq!(offsets.len(), 3);
    for offset in offsets {
        let mut damaged = bytes.clone();
        damaged[offset + 12..offset + 16].fill(0);
        std::fs::write(&path, damaged).unwrap();
        assert!(matches!(check().await, Err(Error::Evidence(_))));
    }
    stop.cancel();
    assert!(matches!(check().await, Err(Error::Closed)));
}
