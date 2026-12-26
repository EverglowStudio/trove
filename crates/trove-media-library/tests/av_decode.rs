#![cfg(target_os = "macos")]
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use weft_liberika::erika::{
    ffmpeg::{FfmpegError, MediaProbe},
    playback::{PlaybackError, PlaybackSessionConfig, VideoDecodePreference, VideoPlaybackEngine},
    subtitle::SubtitleTextFormat,
};
use weft_liberika::{decode_session, register_session};
use weft_media::{LocalFileSource, MediaError, MediaPhase, MediaSession};

fn session(name: &str) -> Arc<MediaSession> {
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_AV_FIXTURES").expect("AV fixture root"));
    let file = LocalFileSource::open(root.join(name)).expect("open generated file");
    MediaSession::open(Arc::new(file)).expect("local session")
}

fn config() -> PlaybackSessionConfig {
    PlaybackSessionConfig {
        video_decode: VideoDecodePreference::Software,
        ..Default::default()
    }
}

fn inspect(owner: &Arc<MediaSession>, name: &str) -> MediaProbe {
    let input = register_session(owner.clone(), owner.snapshot().generation);
    let probe = input
        .probe()
        .unwrap_or_else(|e| panic!("{name} probe: {e}"));
    let v = probe.video.first().expect("video stream");
    let container = probe.container.format.as_deref().unwrap();
    println!(
        "{name} probe={container} video={:?}/{:?}/{:?} {}x{} audio={:?} subtitles={}",
        v.codec,
        v.profile,
        v.pixel_format,
        v.params.width,
        v.params.height,
        probe
            .audio
            .iter()
            .map(|a| (&a.codec, a.channels))
            .collect::<Vec<_>>(),
        probe.subtitles.len()
    );
    let format = if name == "multi-ass.mkv" {
        "matroska"
    } else {
        "mp4"
    };
    assert!(
        container.split(',').any(|s| s == format),
        "{name} actual container"
    );
    let (codec, profile, pixels, size) = match name {
        "hevc-4k.mp4" => ("hevc", "Main 10", "yuv420p10le", (3840, 2160)),
        "high10.mp4" => ("h264", "High 10", "yuv420p10le", (640, 360)),
        _ => ("h264", "High", "yuv420p", (640, 360)),
    };
    assert_eq!(v.codec.as_deref(), Some(codec));
    assert_eq!(v.profile.as_deref(), Some(profile));
    assert_eq!(v.pixel_format.as_deref(), Some(pixels));
    assert_eq!((v.params.width, v.params.height), size);
    assert!(
        probe
            .tracks
            .iter()
            .all(|t| t.dolby_vision_profile.is_none())
    );
    assert_eq!(probe.audio[0].codec.as_deref(), Some("aac"));
    assert_eq!(probe.audio[0].channels, 2);
    probe
}

fn closed(owner: &MediaSession) {
    let state = owner.snapshot();
    assert_eq!(state.phase, MediaPhase::Closed);
    assert_eq!(state.budget, Default::default());
    let close = state.close_result.expect("terminal close report");
    assert!(close.cleanup_errors.is_empty());
    assert_eq!(close.omitted_cleanup_errors, 0);
}

async fn movie(name: &'static str, seek_us: u64) -> (u64, u64) {
    let owner = session(name);
    let worker = owner.clone();
    let probe = tokio::task::spawn_blocking(move || inspect(&worker, name))
        .await
        .unwrap();
    let video = &probe.video[0].params;
    let report = decode_session(owner.clone(), seek_us)
        .await
        .unwrap_or_else(|e| panic!("{name} software decode: {e}"));
    println!("{name} seek_us={seek_us} {report:?}");
    for (frame, target) in [(&report.first, 0), (&report.seeked, seek_us)] {
        assert_eq!((frame.width, frame.height), (video.width, video.height));
        assert!(frame.pts_us.abs_diff(target) < 100_000, "{name} PTS");
        assert!(frame.luma_sum > 0 && frame.pcm_frames > 0);
    }
    assert_ne!(report.first.luma_sum, report.seeked.luma_sum);
    assert!(report.first.generation < report.seeked.generation);
    assert_eq!(report.close, Default::default());
    closed(&owner);
    (report.first.luma_sum, report.seeked.luma_sum)
}

#[ignore = "requires the generated media fixtures"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn av_decode_hevc_4k() {
    movie("hevc-4k.mp4", 500_000).await;
}

#[ignore = "requires the generated media fixtures"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn av_decode_high10() {
    movie("high10.mp4", 1_000_000).await;
}

#[ignore = "requires the generated media fixtures"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn av_decode_tail_index_and_misleading_extension() {
    let a = movie("tail-index.mp4", 1_500_000).await;
    let b = movie("wrong-extension.mkv", 1_500_000).await;
    assert_eq!(
        a, b,
        "identical bytes must decode identically without filename hints"
    );
}

// Check decoded samples rather than accepting a changed track ID as evidence.
// The generated stereo track is 880 Hz. The second track's SL burst is 640 Hz
// from 2.05 to 2.45 s. This checks selection, not physical surround output.
fn sample(engine: &mut VideoPlaybackEngine, target: Duration, hz: u32, cue: Option<&str>) {
    let started = Instant::now();
    let mut picture = None;
    let mut tone = None;
    let mut text = None;
    while started.elapsed() < Duration::from_secs(6) {
        if let Some(v) = engine.tick().expect("video tick")
            && picture.is_none()
        {
            let pts = v.pts.expect("frame PTS");
            assert!(
                pts.abs_diff(target) < Duration::from_millis(100),
                "picture {pts:?} target {target:?}"
            );
            let luma = v.frame.luma_plane_view().expect("luma");
            assert_eq!((luma.width(), luma.height()), (640, 360));
            assert!(
                luma.row(120)
                    .unwrap()
                    .windows(2)
                    .any(|pair| pair[0] != pair[1])
            );
            picture = Some(pts);
        }
        if let Some(a) = engine.tick_audio().expect("PCM tick")
            && tone.is_none()
        {
            let pcm = &a.frame;
            let channels = pcm.format.channels as usize;
            let frames = pcm.samples.chunks_exact(channels);
            if frames.len() >= 512 && pcm.samples.iter().any(|s| s.abs() > 0.003) {
                let mut crossings = 0;
                let mut last = 0.;
                for frame in frames {
                    let mono = frame.iter().sum::<f32>();
                    if last <= 0. && mono > 0. {
                        crossings += 1;
                    }
                    last = mono;
                }
                let measured = crossings * pcm.format.sample_rate / pcm.frames as u32;
                if measured.abs_diff(hz) <= 60 {
                    let pts = a.pts.expect("PCM PTS");
                    assert!(
                        pts.abs_diff(target) < Duration::from_millis(100),
                        "PCM {pts:?} target {target:?}"
                    );
                    tone = Some((pts, measured));
                }
            }
        }
        if let Some(sub) = engine.tick_subtitle().expect("ASS tick") {
            assert_eq!(
                Some(sub.frame.track_id),
                engine.info().selected_subtitle_track
            );
            for line in &sub.frame.text {
                assert_eq!(line.format, SubtitleTextFormat::Ass);
                let display = line.display_text();
                if cue.is_some_and(|s| display.contains(s)) {
                    let start = sub.frame.start.expect("cue start");
                    let end = sub.frame.end.expect("cue end");
                    assert!(start <= sub.media_time && sub.media_time < end);
                    if !target.is_zero() {
                        assert!(start < target && target < end);
                    }
                    text = Some(display);
                }
            }
        }
        if picture.is_some() && tone.is_some() && (cue.is_none() || text.is_some()) {
            println!(
                "multi-ass.mkv audio={:?} frame={picture:?} pcm={tone:?} ASS={text:?}",
                engine.info().selected_audio_track
            );
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!(
        "multi-ass.mkv target={target:?} expected={hz} Hz {cue:?} frame={picture:?} pcm={tone:?} ASS={text:?}"
    );
}

#[ignore = "requires the generated media fixtures"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn av_decode_tracks_and_chinese_ass() {
    let owner = session("multi-ass.mkv");
    let worker = owner.clone();
    let result = tokio::task::spawn_blocking(move || {
        let probe = inspect(&worker, "multi-ass.mkv");
        assert_eq!(probe.audio.len(), 2);
        assert_eq!(probe.audio[1].codec.as_deref(), Some("ac3"));
        assert_eq!(probe.audio[1].channels, 6);
        assert_eq!(probe.subtitles.len(), 1);
        let sub = probe.subtitles[0].id;
        let aac = probe.audio[0].track_id;
        let ac3 = probe.audio[1].track_id;
        let input = register_session(worker.clone(), worker.snapshot().generation);
        let mut engine = VideoPlaybackEngine::open(&input.request(), config()).expect("open MKV");
        engine.select_audio_track(Some(aac)).unwrap();
        engine.select_subtitle_track(Some(sub)).unwrap();
        engine.play().unwrap();
        sample(&mut engine, Duration::ZERO, 880, Some("中文测试：左右声道"));
        engine
            .select_audio_track(Some(ac3))
            .expect("switch to AC-3");
        assert_eq!(engine.info().selected_audio_track, Some(ac3));
        let seek = Duration::from_millis(2100);
        engine.seek(seek).unwrap();
        sample(&mut engine, seek, 640, Some("切换音轨后仍有字幕"));
        engine.select_subtitle_track(None).unwrap();
        assert_eq!(engine.info().selected_subtitle_track, None);
        engine
            .select_audio_track(Some(aac))
            .expect("switch back to AAC");
        assert_eq!(engine.info().selected_audio_track, Some(aac));
        engine.seek(Duration::from_millis(500)).unwrap();
        sample(&mut engine, Duration::from_millis(500), 880, None);
    })
    .await;
    assert_eq!(owner.close().await.unwrap(), Default::default());
    closed(&owner);
    result.unwrap();
}

#[ignore = "requires the generated media fixtures"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn av_decode_rejects_missing_index_and_recovers() {
    let owner = session("corrupt.mp4");
    let worker = owner.clone();
    tokio::task::spawn_blocking(move || {
        let input = register_session(worker.clone(), worker.snapshot().generation);
        let failure = input.probe().expect_err("missing index must fail probing");
        println!("corrupt.mp4 probe rejected: {failure}");
        let invalid = |err| {
            assert!(
                matches!(
                    err,
                    PlaybackError::Ffmpeg(FfmpegError::Api {
                        operation: "avformat_open_input(custom_io)",
                        code: -1_094_995_529, // AVERROR_INVALIDDATA
                        ..
                    })
                ),
                "unexpected open failure: {err}"
            )
        };
        invalid(failure);
        match VideoPlaybackEngine::open(&input.request(), config()) {
            Ok(_) => panic!("opened truncated MP4"),
            Err(error) => invalid(error),
        }
    })
    .await
    .unwrap();
    let failure = decode_session(owner.clone(), 500_000).await.unwrap_err();
    println!("corrupt.mp4 decode rejected: {failure:?}");
    assert!(matches!(failure, MediaError::Backend));
    closed(&owner);
    movie("tail-index.mp4", 500_000).await;
}
