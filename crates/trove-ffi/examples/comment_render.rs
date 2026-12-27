//! Main-thread host for the same two ignored comment binding replays.
#[cfg(all(target_os = "macos", not(test)))]
#[path = "../tests/media_online/comment_binding.rs"]
mod comment_binding;

#[cfg(all(target_os = "macos", not(test)))]
fn main() {
    assert_eq!(std::env::var("TROVE_COMMENT_RENDER").as_deref(), Ok("1"));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    for source in ["video", "dav"] {
        runtime.block_on(comment_binding::replay(source));
        println!("{source}: comment replay drained");
    }
}

#[cfg(not(target_os = "macos"))]
fn main() {
    panic!("comment_render requires AppKit on macOS");
}

#[cfg(all(target_os = "macos", not(test)))]
mod metal {
    use std::time::Duration;
    use tokio::time::timeout;
    use trove_ffi::{MediaPhase, TroveOnlinePlayback};

    #[link(name = "AppKit", kind = "framework")]
    unsafe extern "C" {
        fn weft_test_show(retained_layer: u64);
        fn weft_test_tick();
        fn weft_test_hide();
    }

    struct Window;
    impl Drop for Window {
        fn drop(&mut self) {
            // SAFETY: the block_on future never leaves the AppKit thread.
            unsafe { weft_test_hide() }
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    pub(super) enum Track {
        Xml,
        Online,
        Both,
        Empty,
    }

    pub(super) async fn render(player: &TroveOnlinePlayback, track: Track) {
        use Track::*;
        if track == Online {
            player
                .filter_comments(vec!["companion".into()], false)
                .await
                .unwrap();
            assert_eq!(player.comment_count().await.unwrap(), 1);
        }
        let session = player.media();
        let renderer = player.present(640, 360, 1., 2).await.unwrap();
        // SAFETY: main polls this future directly. AppKit consumes the +1 exactly once.
        unsafe { weft_test_show(renderer.retained_layer()) }
        let _window = Window;
        let mut early = 0;
        let mut late = 0;
        let mut unexpected = false;
        let mut gpu_completed = false;
        let mut passes = 0;
        let mut frames = 0;
        let result = timeout(Duration::from_secs(10), async {
            renderer.set_audio(true, 0.).await?;
            loop {
                // SAFETY: the main thread still owns the mounted window.
                unsafe { weft_test_tick() }
                renderer.draw(640, 360, 1., 1. / 60., 1.)?;
                // Let the outer select poll the loopback HTTP server between draws.
                tokio::task::yield_now().await;
                let state = session.snapshot();
                if let Some(error) = state.error {
                    return Err(error);
                }
                let sample = renderer.observations();
                let timing = sample.timing;
                gpu_completed |= !timing.gpu.is_zero();
                let fresh = sample.frames > frames && timing.danmaku_passes > passes;
                frames = sample.frames;
                passes = timing.danmaku_passes;
                if track == Empty || (track == Online && sample.position_us < 2_200_000) {
                    unexpected |= passes != 0 || timing.danmaku_vertices != 0;
                }
                if fresh && timing.danmaku_vertices > 0 {
                    match (sample.position_us, timing.placed_comments) {
                        (1_200_000..2_300_000, 1) => early += 1,
                        (2_700_000..3_900_000, 1) if track == Online => late += 1,
                        (2_700_000..3_900_000, 2) if track == Both => late += 1,
                        _ => {}
                    }
                }
                if sample.position_us >= 3_900_000
                    && sample.frames > 1
                    && timing.pictures > 1
                    && sample.generation == state.generation
                    && state.presented_reports > 0
                {
                    return Ok(sample);
                }
            }
        })
        .await;
        let closed = timeout(Duration::from_secs(5), renderer.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(closed, Default::default());
        let state = session.snapshot();
        assert_eq!(state.phase, MediaPhase::Closed);
        assert_eq!(state.close_result, Some(closed));
        assert_eq!(state.budget.in_flight, 0);
        assert_eq!(state.budget.prefetch_in_flight, 0);
        assert_eq!(state.budget.resources, 0);
        assert_eq!(state.budget.compressed_bytes, 0);
        assert_eq!(state.budget.decoded_bytes, 0);
        let sample = result.unwrap().unwrap();
        println!("{track:?}: early={early} late={late} {sample:?}");
        assert!(gpu_completed, "{track:?}: no completed Metal buffer timing");
        assert!(!unexpected, "{track:?}: unexpected Metal comment pass");
        if matches!(track, Xml | Both) {
            assert!(early >= 2, "{track:?}: missing XML");
        }
        if matches!(track, Online | Both) {
            assert!(late >= 2, "{track:?}: missing selection");
        }
        if track == Empty {
            assert_eq!(sample.danmaku_frames, 0);
        }
    }
}
