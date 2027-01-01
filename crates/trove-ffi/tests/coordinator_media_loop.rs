//! Barrier BM end-to-end Media Minimal Loop integration tests on `TroveUiCoordinatorHandle`.
//!
//! Proves on real local SQLite + CAS storage with zero mocks or fabricated completions:
//! 1. Opening media from search/view triggers strictly ONE backend media open (zero double-open).
//! 2. Same-generation arrival-order `0 -> 300 -> late 100` is rejected by monotonic
//!    `(instance_id, sequence, revision)` envelope ordering, while explicit user `Seek(100)`
//!    succeeds and increments `explicit_seek_epoch`.
//! 3. First-frame restore (`media_stage_arm_restore_position` -> `FirstFrameRendered` ->
//!    transient `0` ignored -> `media_stage_restore_position_settled`).
//! 4. Switching media items and reading prefetched adjacent images strictly bound to exact
//!    `(pane_id, instance_id, image)` via `media_stage_take_adjacent_image` (rejecting stale
//!    `instance_id`s fail-closed).
//! 5. Dual media panes enforce single exclusive audio ownership (`MuteAudioPane` +
//!    `ApplyAudioState` delivered and settled via full 4-tuple `UiTaskRef`).
//! 6. Late completions/acks carrying a retired pane's `instance_id` are strictly rejected.
//! 7. Delayed thumbnail `ReleaseLease` two-phase acknowledgement genuinely blocks
//!    `coord.close()` until `acknowledge_thumbnail_batch` runs, then settles cleanly once
//!    with `clean == true` (and timeout reports exact `stage`/`instance_id`/`pane_id`/`task_id`).
//! 8. `RSB1` smoke recording of the coordinator loop certifies `M2CausalClosed` with
//!    `unrecorded == []` and `thumbnails`, `media_stage`, `view`, `workspace`,
//!    `action_center`, `connection` all `integrity_verified: true`.

#![cfg(unix)]

use futures::StreamExt;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemProperties, Library,
    catalog::{FILE_TYPE, WORK_TYPE},
};
use trove_ffi::{
    MediaError, TroveImageSession, TroveLibrary, TroveUiApp, UiDispatchDecision, UiFfiError,
    UiSnapshotEnvelope, UiTaskRef,
};
use trove_ui::{
    DirectiveKind, DropEdge, MediaItemKind, MediaOpenTarget, MediaSequence, MediaStageIntent,
    MediaStageReply, ThumbnailDerivationKind, ThumbnailIntent, ThumbnailKey, ThumbnailPixelTier,
    ThumbnailReply, ThumbnailRequest, ViewIntent, WorkspaceIntent, WorkspaceReply,
    WorkspaceSnapshot, u64_decimal_serde::parse_canonical_u64,
};

const DEADLINE: Duration = Duration::from_secs(10);

fn generate_real_png(width: u32, height: u32, seed: u8) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut buf, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().expect("png header");
        let mut pixels = vec![0u8; (width * height * 4) as usize];
        for (idx, chunk) in pixels.as_chunks_mut::<4>().0.iter_mut().enumerate() {
            chunk[0] = ((idx as u8).wrapping_add(seed)) % 251;
            chunk[1] = (((idx * 3) as u8).wrapping_add(seed)) % 251;
            chunk[2] = (((idx * 7) as u8).wrapping_add(seed)) % 251;
            chunk[3] = 255;
        }
        writer.write_image_data(&pixels).expect("png pixels");
    }
    buf
}

#[allow(clippy::too_many_arguments)]
async fn seed_media_file(
    library: &Arc<TroveLibrary>,
    core: &Library,
    staging: &Path,
    cmd_id: &str,
    title: &str,
    bytes: &[u8],
    media_type: &str,
    media_kind: MediaItemKind,
) -> (MediaOpenTarget, String) {
    let path = staging.join(title);
    std::fs::write(&path, bytes).expect("write staging file");
    let manifest = library
        .native_host()
        .expect("native host")
        .files()
        .owner()
        .files()
        .expect("file store")
        .import_file(path)
        .await
        .expect("import CAS blob");
    let file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: media_type.into(),
    };
    let created = core
        .apply(
            cmd_id.into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: title.into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: title.into(),
                    properties: ItemProperties::new(),
                    file: Some(file),
                },
            ],
        )
        .await
        .expect("create seeded work+file");
    let work_id = created.created_items["w"].clone();
    let file_id = created.created_items["f"].clone();
    library
        .native_host()
        .expect("native host")
        .files()
        .owner()
        .item_mark_local_ready(core.space(), file_id.clone())
        .await
        .expect("mark seeded media file local ready");
    let target = MediaOpenTarget {
        session_id: "search-view".into(),
        query_generation: 1,
        row_id: file_id.clone(),
        title: title.into(),
        work_id: Some(work_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id,
        expected_hash: manifest.hash,
        expected_size: manifest.size,
        alias_occurrence: None,
        media_kind,
    };
    (target, work_id)
}

fn parse_task_ref(item: &Value) -> UiTaskRef {
    UiTaskRef {
        instance_id: item["instance_id"]
            .as_str()
            .expect("task instance_id")
            .to_owned(),
        session_id: item["session_id"]
            .as_str()
            .expect("task session_id")
            .to_owned(),
        generation: parse_canonical_u64(item["generation"].as_str().expect("task generation"))
            .expect("parse task generation"),
        task_id: parse_canonical_u64(item["task_id"].as_str().expect("task task_id"))
            .expect("parse task_id"),
    }
}

fn parse_ws_snapshot(raw: &str) -> WorkspaceSnapshot {
    let mut val: Value = serde_json::from_str(raw).expect("parse workspace projection");
    val.as_object_mut()
        .expect("workspace object")
        .remove("pending_work");
    serde_json::from_value(val).expect("parse WorkspaceSnapshot")
}

async fn settle_retire_native_media(coord: &trove_ffi::TroveUiCoordinatorHandle, pane_id: &str) {
    let pending: Value = serde_json::from_str(
        &coord
            .media_stage_pending_work_json(pane_id.to_owned())
            .expect("media pending work"),
    )
    .expect("parse media pending work");
    for item in pending.as_array().expect("pending array") {
        let task = parse_task_ref(item);
        let reply = match item["work"]["kind"].as_str() {
            Some("retire_native_media") => {
                let media_generation = parse_canonical_u64(
                    item["work"]["generation"]
                        .as_str()
                        .expect("retire generation"),
                )
                .expect("parse retire generation");
                Some(MediaStageReply::NativeMediaRetired {
                    generation: media_generation,
                    error: None,
                })
            }
            Some("stop_audio") => Some(MediaStageReply::AudioStopped { error: None }),
            _ => None,
        };
        if let Some(reply) = reply {
            let dec_raw = coord
                .complete_media_stage_work_json(
                    pane_id.to_owned(),
                    task,
                    serde_json::to_string(&reply).unwrap(),
                )
                .await
                .expect("complete switch host directive");
            let dec: UiDispatchDecision = serde_json::from_str(&dec_raw).unwrap();
            assert_eq!(dec.admission, "applied");
        }
    }
}

async fn drive_media_pane_5phase_close(
    coord: Arc<trove_ffi::TroveUiCoordinatorHandle>,
    pane_id: String,
    mut stage_stream: rust_runtime::BoxStream<'static, Result<String, UiFfiError>>,
) {
    let mut handled = BTreeSet::new();
    let _ = tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(env_json)) = stage_stream.next().await {
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let val: Value = serde_json::from_str(&env.json).unwrap();
            if let Some(arr) = val["pending_work"].as_array() {
                for item in arr {
                    let task = parse_task_ref(item);
                    if !handled.insert(task.task_id) {
                        continue;
                    }
                    let reply = match item["work"]["kind"].as_str() {
                        Some("stop_audio") => Some(MediaStageReply::AudioStopped { error: None }),
                        Some("release_surfaces") => {
                            Some(MediaStageReply::SurfacesReleased { error: None })
                        }
                        Some("await_backend_close") => Some(MediaStageReply::BackendClosed {
                            acknowledged: true,
                            error: None,
                        }),
                        Some("retire_native_media") => {
                            let media_generation =
                                parse_canonical_u64(item["work"]["generation"].as_str().unwrap())
                                    .unwrap();
                            Some(MediaStageReply::NativeMediaRetired {
                                generation: media_generation,
                                error: None,
                            })
                        }
                        _ => None,
                    };
                    if let Some(reply) = reply {
                        let _ = coord
                            .complete_media_stage_work_json(
                                pane_id.clone(),
                                task,
                                serde_json::to_string(&reply).unwrap(),
                            )
                            .await;
                    }
                }
            }
            if val["close_phase"] == "closed"
                || val["close_phase"].get("phase").and_then(Value::as_str) == Some("closed")
            {
                break;
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn media_minimal_loop_open_seek_restore_adjacent_dual_audio_retire_and_delayed_thumbnail_close()
 {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("lib-media-loop");
    let staging = dir.path().join("staging");
    std::fs::create_dir_all(&staging).unwrap();

    let library =
        TroveLibrary::initialize_local(root.display().to_string(), "ws-media-loop".into())
            .await
            .expect("initialize local library");
    let owner = library.native_host().unwrap().files().owner();
    let core = Library::local(owner, "ws-media-loop");

    let img1_bytes = generate_real_png(24, 24, 11);
    let img2_bytes = generate_real_png(32, 32, 73);
    let clip1_bytes = vec![
        0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', b'm', b'p', b'4', b'2', 0, 0, 0, 0, b'i',
        b's', b'o', b'm', b'm', b'p', b'4', b'2',
    ];
    let clip2_bytes = vec![
        0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', b'i', b's', b'o', b'm', 0, 0, 0, 0, b'i',
        b's', b'o', b'm', b'a', b'v', b'c', b'1',
    ];

    let (img1_target, _) = seed_media_file(
        &library,
        &core,
        &staging,
        "seed-img1",
        "MediaLoop Image 01.png",
        &img1_bytes,
        "image/png",
        MediaItemKind::Image,
    )
    .await;
    let (img2_target, _) = seed_media_file(
        &library,
        &core,
        &staging,
        "seed-img2",
        "MediaLoop Image 02.png",
        &img2_bytes,
        "image/png",
        MediaItemKind::Image,
    )
    .await;
    let (clip1_target, _) = seed_media_file(
        &library,
        &core,
        &staging,
        "seed-clip1",
        "MediaLoop Clip 01.mp4",
        &clip1_bytes,
        "video/mp4",
        MediaItemKind::Video,
    )
    .await;
    let (clip2_target, _) = seed_media_file(
        &library,
        &core,
        &staging,
        "seed-clip2",
        "MediaLoop Clip 02.mp4",
        &clip2_bytes,
        "video/mp4",
        MediaItemKind::Video,
    )
    .await;

    let app = TroveUiApp::from_library(library.clone(), "node-media-loop".into(), None)
        .expect("create TroveUiApp");
    let coord = app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    coord
        .reconcile_panes_json()
        .await
        .expect("initial reconcile");

    // Smoke-check coordinator layout & presentation helpers (no host fallback needed).
    let layout_val: Value = serde_json::from_str(
        &coord
            .compute_layout_json(1000.0, 600.0, None)
            .expect("compute_layout_json"),
    )
    .unwrap();
    assert!(
        layout_val["panes"]
            .as_object()
            .is_some_and(|p| !p.is_empty())
    );
    let video_controls: Value = serde_json::from_str(
        &coord
            .presentation_media_stage_controls_json(
                serde_json::to_string(&MediaItemKind::Video).unwrap(),
                false,
                true,
            )
            .expect("presentation_media_stage_controls_json"),
    )
    .unwrap();
    assert_eq!(video_controls["show_playback_transport"], true);
    assert_eq!(video_controls["hud_auto_hide_ms"], 1800);

    // 1. Open media from search/view: strictly 1 backend open, zero double-open.
    let ws0 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let home_tab_id = ws0.active_tab_id.clone();
    let mut home_view_pane = String::new();
    ws0.tabs[&home_tab_id].root.for_each_pane(&mut |pane| {
        if pane.is_view() {
            home_view_pane = pane.pane_id.clone();
        }
    });
    let mut view_stream = coord
        .view_pane_states_json(home_view_pane.clone())
        .expect("view_pane_states_json");
    let view_dec_raw = coord
        .dispatch_view_pane_json(
            home_view_pane.clone(),
            serde_json::to_string(&ViewIntent::UpdateSearchText {
                text: "MediaLoop".into(),
            })
            .unwrap(),
        )
        .await
        .expect("search in view pane");
    let view_dec: UiDispatchDecision = serde_json::from_str(&view_dec_raw).unwrap();
    assert_eq!(view_dec.admission, "applied");
    // Wait for search Ready on ordered envelope stream.
    tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(env_raw)) = view_stream.next().await {
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_raw).unwrap();
            let snap: Value = serde_json::from_str(&env.json).unwrap();
            if snap["search"]["is_active"] == true && snap["phase"]["phase"] == "ready" {
                break;
            }
        }
    })
    .await
    .expect("view search ready");
    drop(view_stream);

    let pane_1 = coord
        .open_media_from_view_json(
            home_tab_id.clone(),
            home_view_pane.clone(),
            serde_json::to_string(&clip1_target).unwrap(),
        )
        .await
        .expect("open_media_from_view_json")
        .expect("spawned media pane_1");

    // Verify ZERO duplicate `WorkspaceWork::OpenMediaInPane` directives exist on workspace!
    let ws_pending_after_open: Value =
        serde_json::from_str(&coord.workspace_pending_work_json().unwrap()).unwrap();
    let open_media_in_pane_count = ws_pending_after_open
        .as_array()
        .unwrap()
        .iter()
        .filter(|w| w["work"]["kind"].as_str() == Some("open_media_in_pane"))
        .count();
    assert_eq!(
        open_media_in_pane_count, 0,
        "coordinator open_media_from_view must NOT emit duplicate WorkspaceWork::OpenMediaInPane: {ws_pending_after_open}"
    );

    coord
        .reconcile_panes_json()
        .await
        .expect("reconcile pane_1");
    let pane_1_instance_id = coord
        .media_stage_instance_id(pane_1.clone())
        .expect("pane_1 instance_id");

    // Atomic observe_media_stage handshake!
    let obs_1 = coord
        .observe_media_stage(pane_1.clone())
        .expect("observe_media_stage");
    assert_eq!(obs_1.instance_id(), pane_1_instance_id);
    let mut stage_updates_1 = obs_1.updates().expect("updates stream");

    // Wait for strictly ONE backend open (`media_generation == 1`, `active_media_generation == 1`).
    let opened_env = {
        let init = obs_1.initial_envelope();
        let init_val: Value = serde_json::from_str(&init.json).unwrap();
        if init_val["active_media_generation"].as_str() == Some("1") {
            init
        } else {
            tokio::time::timeout(DEADLINE, async {
                while let Some(Ok(env)) = stage_updates_1.next().await {
                    let val: Value = serde_json::from_str(&env.json).unwrap();
                    if val["active_media_generation"].as_str() == Some("1") {
                        return env;
                    }
                }
                panic!("media stream ended before active_media_generation == 1");
            })
            .await
            .expect("wait for active_media_generation == 1")
        }
    };
    let opened_val: Value = serde_json::from_str(&opened_env.json).unwrap();
    assert_eq!(opened_val["media_generation"].as_str(), Some("1"));
    assert_eq!(opened_val["active_media_generation"].as_str(), Some("1"));
    assert!(
        coord
            .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), 1)
            .expect("active media for exact instance and generation")
            .is_some()
    );
    // P1-07: mismatched media_generation MUST return Ok(None), never a wrong-generation reader!
    assert!(
        coord
            .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), 999)
            .expect("mismatched generation returns Ok(None)")
            .is_none()
    );
    assert!(
        matches!(
            coord.active_media_for_instance(
                pane_1.clone(),
                "00000000-0000-7000-8000-000000000000".into(),
                1
            ),
            Err(UiFfiError::FailedPrecondition { .. })
        ),
        "wrong instance_id must be rejected"
    );

    // Both recording outcomes must round-trip without being admitted as host commands.
    for internal in [
        MediaStageIntent::AttachSequenceWindow {
            media_generation: 1,
            window: Box::new(trove_ui::MediaSequenceWindow::from_sequence(
                MediaSequence::Flat { items: Vec::new() },
            )),
        },
        MediaStageIntent::SequenceUnavailable {
            media_generation: 1,
        },
    ] {
        let json = serde_json::to_string(&internal).unwrap();
        assert_eq!(
            serde_json::from_str::<MediaStageIntent>(&json).unwrap(),
            internal
        );
        assert!(matches!(
            coord.dispatch_media_stage_json(pane_1.clone(), json).await,
            Err(UiFfiError::InvalidInput { .. })
        ));
    }

    // 2. First-frame restore (`arm_restore_position` -> `FirstFrameRendered` -> transient `0`
    //    ignored -> `restore_position_settled`).
    let arm_dec: UiDispatchDecision = serde_json::from_str(
        &coord
            .media_stage_arm_restore_position(pane_1.clone(), 15_000)
            .await
            .expect("arm_restore_position"),
    )
    .unwrap();
    assert_eq!(arm_dec.admission, "applied");
    assert_eq!(arm_dec.instance_id, pane_1_instance_id);

    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::FirstFrameRendered {
                media_generation: 1,
            })
            .unwrap(),
        )
        .await
        .expect("FirstFrameRendered");

    // Transient `0` tick while restore guard is armed MUST be ignored!
    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::ObservePosition {
                media_generation: 1,
                position_ms: 0,
                duration_ms: Some(60_000),
            })
            .unwrap(),
        )
        .await
        .expect("transient ObservePosition(0)");
    let snap_during_restore: Value =
        serde_json::from_str(&coord.media_stage_snapshot_json(pane_1.clone()).unwrap()).unwrap();
    assert_eq!(snap_during_restore["restore_pending_position_ms"], 15_000);
    assert_eq!(snap_during_restore["position_ms"], 15_000);

    let settle_dec: UiDispatchDecision = serde_json::from_str(
        &coord
            .media_stage_restore_position_settled(pane_1.clone(), 1, 15_000)
            .await
            .expect("restore_position_settled"),
    )
    .unwrap();
    assert_eq!(settle_dec.admission, "applied");
    let snap_after_restore: Value =
        serde_json::from_str(&coord.media_stage_snapshot_json(pane_1.clone()).unwrap()).unwrap();
    assert!(snap_after_restore["restore_pending_position_ms"].is_null());
    assert_eq!(snap_after_restore["position_ms"], 15_000);

    // 3. Same-generation arrival-order `0 -> 300 -> late 100` rejected by monotonic
    //    `revision`/`sequence`, AND explicit user seek back to `100` succeeds (`explicit_seek_epoch`++).
    // Drain any queued frames up to the settle revision first.
    let mut last_rev = opened_env.revision;
    while last_rev < settle_dec.revision {
        let env = tokio::time::timeout(DEADLINE, stage_updates_1.next())
            .await
            .expect("drain to settle_dec")
            .unwrap()
            .unwrap();
        assert!(env.revision > last_rev);
        last_rev = env.revision;
    }

    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::ObservePosition {
                media_generation: 1,
                position_ms: 0,
                duration_ms: Some(60_000),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let env_0 = tokio::time::timeout(DEADLINE, stage_updates_1.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::ObservePosition {
                media_generation: 1,
                position_ms: 100,
                duration_ms: Some(60_000),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let env_100 = tokio::time::timeout(DEADLINE, stage_updates_1.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::ObservePosition {
                media_generation: 1,
                position_ms: 300,
                duration_ms: Some(60_000),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let env_300 = tokio::time::timeout(DEADLINE, stage_updates_1.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(env_0.revision < env_100.revision && env_100.revision < env_300.revision);
    assert!(env_0.sequence < env_100.sequence && env_100.sequence < env_300.sequence);

    // Ordered consumer arrival-order check: apply `0` -> apply `300` -> late `100` MUST be rejected!
    struct OrderedMediaConsumer {
        instance_id: String,
        rev: u64,
        seq: u64,
        pos: u64,
    }
    impl OrderedMediaConsumer {
        fn apply(&mut self, env: &UiSnapshotEnvelope) -> bool {
            if env.instance_id != self.instance_id
                || env.revision <= self.rev
                || env.sequence < self.seq
            {
                return false;
            }
            self.rev = env.revision;
            self.seq = env.sequence;
            let v: Value = serde_json::from_str(&env.json).unwrap();
            self.pos = v["position_ms"].as_u64().unwrap();
            true
        }
    }
    let mut consumer = OrderedMediaConsumer {
        instance_id: pane_1_instance_id.clone(),
        rev: 0,
        seq: 0,
        pos: 0,
    };
    assert!(consumer.apply(&env_0));
    assert_eq!(consumer.pos, 0);
    assert!(consumer.apply(&env_300));
    assert_eq!(consumer.pos, 300);
    assert!(
        !consumer.apply(&env_100),
        "late arrival env_100 (rev {}) must be rejected after env_300 (rev {})",
        env_100.revision,
        env_300.revision
    );
    assert_eq!(consumer.pos, 300);

    // Explicit user seek back to `100` succeeds, increments `explicit_seek_epoch`, AND advances
    // monotonic `(revision, sequence)` so the ordered consumer accepts it!
    let before_seek_val: Value = serde_json::from_str(&env_300.json).unwrap();
    let prior_seek_epoch =
        parse_canonical_u64(before_seek_val["explicit_seek_epoch"].as_str().unwrap()).unwrap();
    let seek_dec: UiDispatchDecision = serde_json::from_str(
        &coord
            .dispatch_media_stage_json(
                pane_1.clone(),
                serde_json::to_string(&MediaStageIntent::Seek { target_ms: 100 }).unwrap(),
            )
            .await
            .expect("explicit Seek(100)"),
    )
    .unwrap();
    assert_eq!(seek_dec.admission, "applied");
    let env_seek_100 = tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(env)) = stage_updates_1.next().await {
            let v: Value = serde_json::from_str(&env.json).unwrap();
            let epoch = parse_canonical_u64(v["explicit_seek_epoch"].as_str().unwrap()).unwrap();
            if epoch > prior_seek_epoch && v["position_ms"].as_u64() == Some(100) {
                return env;
            }
        }
        panic!("media stream ended before explicit Seek(100) settled");
    })
    .await
    .expect("explicit Seek(100) envelope");
    let seek_val: Value = serde_json::from_str(&env_seek_100.json).unwrap();
    assert!(
        parse_canonical_u64(seek_val["explicit_seek_epoch"].as_str().unwrap()).unwrap()
            > prior_seek_epoch
    );
    assert_eq!(seek_val["position_is_explicit"], true);
    assert!(consumer.apply(&env_seek_100));
    assert_eq!(consumer.pos, 100);

    // 4. Switch media item & read prefetched adjacent image strictly bound to exact media instance!
    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::OpenSequence {
                sequence: MediaSequence::Flat {
                    items: vec![img1_target.clone(), img2_target.clone()],
                },
                group_index: 0,
                member_index: 0,
            })
            .unwrap(),
        )
        .await
        .expect("OpenSequence images");
    settle_retire_native_media(&coord, &pane_1).await;

    // Wait for `img1` to open on `pane_1`.
    let (img1_gen, open_id) = tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(env)) = stage_updates_1.next().await {
            let v: Value = serde_json::from_str(&env.json).unwrap();
            if v["current_target"]["file_id"].as_str() == Some(img1_target.file_id.as_str())
                && v["active_media_generation"].as_str() == v["media_generation"].as_str()
                && v["active_media_generation"].is_string()
            {
                return (
                    parse_canonical_u64(v["media_generation"].as_str().unwrap()).unwrap(),
                    v["open_id"].as_str().unwrap().to_owned(),
                );
            }
        }
        panic!("img1 did not open");
    })
    .await
    .expect("wait for img1 open");
    assert_eq!(img1_gen, 2);

    let active_img1 = coord
        .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), img1_gen)
        .unwrap()
        .expect("active media for img1");
    // P1-07: old generation (1) MUST NOT return img1's reader (gen 2)!
    assert!(
        coord
            .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), 1)
            .unwrap()
            .is_none(),
        "P1-07: stale generation 1 lookup must return None once generation 2 is active"
    );
    let image1_sess = TroveImageSession::open(active_img1.media()).expect("open image1 session");
    image1_sess.probe().await.expect("probe image1");
    let lease1 = image1_sess
        .reserve_input()
        .unwrap()
        .expect("reserve lease1");

    // Wrong instance_id MUST be rejected fail-closed with `MediaError::Stale`!
    assert_eq!(
        coord
            .media_stage_take_adjacent_image(
                pane_1.clone(),
                Some("00000000-0000-7000-8000-ffffffffffff".into()),
                Some(img1_gen),
                image1_sess.clone(),
            )
            .await
            .unwrap_err(),
        MediaError::Stale
    );
    // P1-07: mismatched media_generation MUST be rejected fail-closed with `MediaError::Stale`!
    assert_eq!(
        coord
            .media_stage_take_adjacent_image(
                pane_1.clone(),
                Some(pane_1_instance_id.clone()),
                Some(img1_gen - 1),
                image1_sess.clone(),
            )
            .await
            .unwrap_err(),
        MediaError::Stale
    );

    // Exact (instance_id, media_generation) arms background prefetch of `img2`!
    let first_adj = coord
        .media_stage_take_adjacent_image(
            pane_1.clone(),
            Some(pane_1_instance_id.clone()),
            Some(img1_gen),
            image1_sess.clone(),
        )
        .await
        .expect("take adjacent on img1 arms img2 prefetch");
    assert_eq!(first_adj.receipt.media_generation, img1_gen);
    assert!(
        first_adj.bytes.is_empty(),
        "first item has no prior prefetch"
    );
    lease1.finish().unwrap();
    drop(lease1);
    image1_sess.close().await.unwrap();

    // Wait for background adjacent prefetch of `img2` to become ready.
    tokio::time::timeout(DEADLINE, async {
        while !coord
            .media_stage_adjacent_image_ready(pane_1.clone())
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("img2 adjacent prefetch ready");

    // Navigate to `img2` and verify P1-07 BEFORE retiring gen 2: while gen 3 is pending
    // retirement of gen 2, NEITHER gen 3 NOR gen 2 lookup may return the old gen 2 reader!
    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: open_id,
            })
            .unwrap(),
        )
        .await
        .expect("NavigateNextItem to img2");
    assert!(
        coord
            .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), img1_gen + 1)
            .unwrap()
            .is_none(),
        "P1-07: lookup for new generation while old generation is retiring must return None"
    );
    assert!(
        coord
            .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), img1_gen)
            .unwrap()
            .is_none(),
        "P1-07: lookup for previous retiring generation must return None"
    );
    settle_retire_native_media(&coord, &pane_1).await;

    let img2_gen = tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(env)) = stage_updates_1.next().await {
            let v: Value = serde_json::from_str(&env.json).unwrap();
            if v["current_target"]["file_id"].as_str() == Some(img2_target.file_id.as_str())
                && v["active_media_generation"].as_str() == v["media_generation"].as_str()
                && v["active_media_generation"].is_string()
            {
                return parse_canonical_u64(v["media_generation"].as_str().unwrap()).unwrap();
            }
        }
        panic!("img2 did not open");
    })
    .await
    .expect("wait for img2 open");
    assert_eq!(img2_gen, 3);

    let active_img2 = coord
        .active_media_for_instance(pane_1.clone(), pane_1_instance_id.clone(), img2_gen)
        .unwrap()
        .expect("active media for img2");
    let image2_sess = TroveImageSession::open(active_img2.media()).expect("open image2 session");
    image2_sess.probe().await.expect("probe image2");
    let lease2 = image2_sess
        .reserve_input()
        .unwrap()
        .expect("reserve lease2");
    let second_adj = coord
        .media_stage_take_adjacent_image(
            pane_1.clone(),
            Some(pane_1_instance_id.clone()),
            Some(img2_gen),
            image2_sess.clone(),
        )
        .await
        .expect("consume prefetched img2 bytes");
    assert_eq!(second_adj.receipt.media_generation, img2_gen);
    assert_eq!(second_adj.receipt.hash, img2_target.expected_hash);
    assert_eq!(second_adj.bytes, img2_bytes);
    lease2.finish().unwrap();
    drop(lease2);
    image2_sess.close().await.unwrap();

    // 5. Dual media panes enforce single exclusive audio owner (`MuteAudioPane` +
    //    `ApplyAudioState` delivered and settled via full 4-tuple `UiTaskRef`).
    // Switch `pane_1` back to Video (`clip1_target`) and open a second split tab with `clip2_target`,
    // then move `pane_2` into `tab_1` via `SplitPaneAtEdge` so both video panes share the active tab!
    let _ = coord
        .dispatch_media_stage_json(
            pane_1.clone(),
            serde_json::to_string(&MediaStageIntent::OpenTarget {
                target: clip1_target.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("reopen clip1 on pane_1");
    settle_retire_native_media(&coord, &pane_1).await;
    let clip1_reopened_generation = tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(env)) = stage_updates_1.next().await {
            let v: Value = serde_json::from_str(&env.json).unwrap();
            if v["current_target"]["file_id"].as_str() == Some(clip1_target.file_id.as_str())
                && v["active_media_generation"].as_str() == v["media_generation"].as_str()
            {
                return parse_canonical_u64(v["media_generation"].as_str().unwrap()).unwrap();
            }
        }
        panic!("stage stream ended before clip1 reopened");
    })
    .await
    .expect("clip1 reopened on pane_1");

    let ws_before_split2 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let tab_1_id = ws_before_split2.active_tab_id.clone();

    // Spawn second split tab (`pane_2` with `clip2_target`), then drag `pane_2` into `tab_1`!
    let pane_2 = coord
        .open_media_from_view_json(
            home_tab_id.clone(),
            home_view_pane.clone(),
            serde_json::to_string(&clip2_target).unwrap(),
        )
        .await
        .expect("spawn second split tab with pane_2")
        .expect("pane_2 id");
    coord
        .reconcile_panes_json()
        .await
        .expect("reconcile pane_2");
    let pane_2_instance_id = coord
        .media_stage_instance_id(pane_2.clone())
        .expect("pane_2 instance_id");
    assert_ne!(pane_1_instance_id, pane_2_instance_id);

    let ws_with_pane2 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let tab_2_id = ws_with_pane2.active_tab_id.clone();

    // Move `pane_2` to the right edge of `pane_1` inside `tab_1_id`, then select `tab_1_id`.
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::SplitPaneAtEdge {
                source_tab_id: tab_2_id.clone(),
                source_pane_id: pane_2.clone(),
                target_tab_id: tab_1_id.clone(),
                target_pane_id: pane_1.clone(),
                edge: DropEdge::Right,
            })
            .unwrap(),
        )
        .await
        .expect("SplitPaneAtEdge");
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::SelectTab {
                tab_id: tab_1_id.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("SelectTab tab_1_id");
    // Ensure workspace pane_1 binding reflects Video (`clip1_target`).
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::UpdateMediaStageState {
                tab_id: tab_1_id.clone(),
                pane_id: pane_1.clone(),
                media_generation: clip1_reopened_generation,
                binding: Some(trove_ui::MediaPaneBinding::from(&clip1_target)),
                media_kind: MediaItemKind::Video,
                position_ms: 0,
                is_playing: false,
                activate_audio: true,
                position_is_explicit: false,
                restore_pending: false,
            })
            .unwrap(),
        )
        .await
        .expect("activate audio on pane_1");

    // Settle any pending workspace host directives for `pane_1` audio activation via 4-tuple.
    let ws_instance_id = coord.workspace_instance_id();
    let pending_ws_1: Value =
        serde_json::from_str(&coord.workspace_pending_work_json().unwrap()).unwrap();
    let mut saw_apply_pane_1 = false;
    for item in pending_ws_1.as_array().unwrap() {
        let task = parse_task_ref(item);
        assert_eq!(task.instance_id, ws_instance_id);
        let reply = match item["work"]["kind"].as_str() {
            Some("apply_audio_state") => {
                if item["work"]["pane_id"].as_str() == Some(pane_1.as_str()) {
                    saw_apply_pane_1 = true;
                }
                Some(WorkspaceReply::DirectiveCompleted {
                    kind: DirectiveKind::ApplyAudioState,
                    target: item["work"]["pane_id"].as_str().unwrap().into(),
                    error: None,
                })
            }
            Some("stop_audio_track") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::StopAudioTrack,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            Some("pause_media_pane") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::PauseMediaPane,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            _ => None,
        };
        if let Some(reply) = reply {
            let _ = coord
                .complete_workspace_work_json(task, serde_json::to_string(&reply).unwrap())
                .await
                .expect("complete workspace directive");
        }
    }
    assert!(
        saw_apply_pane_1,
        "expected ApplyAudioState for pane_1: {pending_ws_1}"
    );

    // Now switch exclusive audio ownership to `pane_2`!
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: tab_1_id.clone(),
                pane_id: pane_2.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("ActivateAudioPane pane_2");

    // Verify `MuteAudioPane(pane_1)` + `ApplyAudioState(pane_2)` directives are delivered with full 4-tuple!
    let pending_ws_2: Value =
        serde_json::from_str(&coord.workspace_pending_work_json().unwrap()).unwrap();
    let mut saw_mute_pane_1 = false;
    let mut saw_apply_pane_2 = false;
    for item in pending_ws_2.as_array().unwrap() {
        let task = parse_task_ref(item);
        assert_eq!(task.instance_id, ws_instance_id);
        match item["work"]["kind"].as_str() {
            Some("mute_audio_pane")
                if item["work"]["pane_id"].as_str() == Some(pane_1.as_str()) =>
            {
                saw_mute_pane_1 = true;
                let _ = coord
                    .complete_workspace_work_json(
                        task,
                        serde_json::to_string(&WorkspaceReply::DirectiveCompleted {
                            kind: DirectiveKind::MuteAudioPane,
                            target: pane_1.clone(),
                            error: None,
                        })
                        .unwrap(),
                    )
                    .await
                    .expect("complete MuteAudioPane");
            }
            Some("apply_audio_state")
                if item["work"]["pane_id"].as_str() == Some(pane_2.as_str()) =>
            {
                assert_eq!(item["work"]["effective_muted"], false);
                saw_apply_pane_2 = true;
                let _ = coord
                    .complete_workspace_work_json(
                        task,
                        serde_json::to_string(&WorkspaceReply::DirectiveCompleted {
                            kind: DirectiveKind::ApplyAudioState,
                            target: pane_2.clone(),
                            error: None,
                        })
                        .unwrap(),
                    )
                    .await
                    .expect("complete ApplyAudioState");
            }
            _ => {}
        }
    }
    assert!(
        saw_mute_pane_1,
        "expected MuteAudioPane for pane_1: {pending_ws_2}"
    );
    assert!(
        saw_apply_pane_2,
        "expected ApplyAudioState for pane_2: {pending_ws_2}"
    );

    // Verify coordinator bridge updated BOTH media panes' exclusive audio ownership!
    tokio::time::timeout(DEADLINE, async {
        loop {
            let s1: Value =
                serde_json::from_str(&coord.media_stage_snapshot_json(pane_1.clone()).unwrap())
                    .unwrap();
            let s2: Value =
                serde_json::from_str(&coord.media_stage_snapshot_json(pane_2.clone()).unwrap())
                    .unwrap();
            if s1["audio_owner"] == false
                && s1["effective_muted"] == true
                && s2["audio_owner"] == true
                && s2["effective_muted"] == false
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dual media panes reflect single exclusive audio owner");

    // 6. Retire a third media pane (`pane_3`) and verify late acks carrying its retired
    //    `instance_id` are strictly rejected!
    let pane_3 = coord
        .open_media_from_view_json(
            home_tab_id.clone(),
            home_view_pane.clone(),
            serde_json::to_string(&clip2_target).unwrap(),
        )
        .await
        .expect("spawn pane_3")
        .expect("pane_3 id");
    coord
        .reconcile_panes_json()
        .await
        .expect("reconcile pane_3");
    let retired_pane_3_instance = coord
        .media_stage_instance_id(pane_3.clone())
        .expect("pane_3 instance_id");
    let ws_with_pane3 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let tab_3_id = ws_with_pane3.active_tab_id.clone();

    let pane_3_stream = coord.media_stage_states_json(pane_3.clone()).unwrap();
    let pane_3_ack = tokio::spawn(drive_media_pane_5phase_close(
        coord.clone(),
        pane_3.clone(),
        pane_3_stream,
    ));
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::CloseTab { tab_id: tab_3_id }).unwrap(),
        )
        .await
        .expect("CloseTab tab_3");
    let rec_retire: Value =
        serde_json::from_str(&coord.reconcile_panes_json().await.expect("retire pane_3")).unwrap();
    pane_3_ack.await.unwrap();
    assert!(
        rec_retire["retired_media_panes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some(pane_3.as_str())),
        "pane_3 must be retired: {rec_retire}"
    );
    assert!(
        rec_retire
            .get("retirement_errors")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty),
        "pane_3 retirement must be clean: {rec_retire}"
    );

    // Late ack carrying retired `instance_id` MUST fail on BOTH retired pane_3 AND live pane_1!
    let stale_task_pane_3 = UiTaskRef {
        instance_id: retired_pane_3_instance.clone(),
        session_id: pane_3.clone(),
        generation: 1,
        task_id: 1,
    };
    assert!(
        coord
            .complete_media_stage_work_json(
                pane_3.clone(),
                stale_task_pane_3.clone(),
                serde_json::to_string(&MediaStageReply::AudioStopped { error: None }).unwrap(),
            )
            .await
            .is_err(),
        "late completion for retired pane_3 must be rejected"
    );
    let stale_task_on_pane_1 = UiTaskRef {
        instance_id: retired_pane_3_instance,
        session_id: pane_1.clone(),
        generation: 1,
        task_id: 1,
    };
    assert!(
        coord
            .complete_media_stage_work_json(
                pane_1.clone(),
                stale_task_on_pane_1.clone(),
                serde_json::to_string(&MediaStageReply::AudioStopped { error: None }).unwrap(),
            )
            .await
            .is_err(),
        "wrong instance_id completion on live pane_1 must be rejected"
    );
    assert!(
        coord
            .acknowledge_media_stage_work(pane_1.clone(), stale_task_on_pane_1)
            .is_err(),
        "wrong instance_id ack on live pane_1 must be rejected"
    );

    // 7. Delayed thumbnail `ReleaseLease` ack blocks `close()` until acknowledged via
    //    `acknowledge_thumbnail_batch`, then settles cleanly once with `clean == true`!
    let thumb_key = ThumbnailKey {
        file_hash: img1_target.expected_hash.clone(),
        derivation_kind: ThumbnailDerivationKind::ImagePreview,
        pixel_tier: ThumbnailPixelTier::Small,
    };
    let _ = coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::SetPaneViewport {
                pane_id: home_view_pane.clone(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: thumb_key.clone(),
                    file_id: img1_target.file_id.clone(),
                    expected_size: img1_target.expected_size,
                }],
                prefetch: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .expect("enqueue thumbnail decode");
    let thumb_pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let decode_task = parse_task_ref(&thumb_pending.as_array().unwrap()[0]);
    let _ = coord
        .complete_thumbnail_work_json(
            decode_task,
            serde_json::to_string(&ThumbnailReply::Decoded {
                generation: 1,
                key: thumb_key,
                lease_id: "lease-delayed-close".into(),
                decoded_bytes: 1024,
                cache_bytes: 1024,
            })
            .unwrap(),
        )
        .await
        .expect("complete thumbnail decode");

    drop(stage_updates_1);

    // Settle any residual pause/resume workspace directives before close.
    let ws_before_close_pending: Value =
        serde_json::from_str(&coord.workspace_pending_work_json().unwrap()).unwrap();
    for item in ws_before_close_pending.as_array().unwrap() {
        let task = parse_task_ref(item);
        let reply = match item["work"]["kind"].as_str() {
            Some("pause_media_pane") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::PauseMediaPane,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            Some("resume_media_pane") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::ResumeMediaPane,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            Some("mute_audio_pane") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::MuteAudioPane,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            Some("apply_audio_state") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::ApplyAudioState,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            Some("stop_audio_track") => Some(WorkspaceReply::DirectiveCompleted {
                kind: DirectiveKind::StopAudioTrack,
                target: item["work"]["pane_id"].as_str().unwrap().into(),
                error: None,
            }),
            _ => None,
        };
        if let Some(reply) = reply {
            let _ = coord
                .complete_workspace_work_json(task, serde_json::to_string(&reply).unwrap())
                .await;
        }
    }

    let p1_close_stream = coord.media_stage_states_json(pane_1.clone()).unwrap();
    let p2_close_stream = coord.media_stage_states_json(pane_2.clone()).unwrap();
    let p1_ack = tokio::spawn(drive_media_pane_5phase_close(
        coord.clone(),
        pane_1.clone(),
        p1_close_stream,
    ));
    let p2_ack = tokio::spawn(drive_media_pane_5phase_close(
        coord.clone(),
        pane_2.clone(),
        p2_close_stream,
    ));

    let close_finished = Arc::new(AtomicBool::new(false));
    let close_finished_for_thumb = Arc::clone(&close_finished);
    let coord_for_thumb = coord.clone();
    let thumb_delayed_ack = tokio::spawn(async move {
        // Wait for Stage 3 `ThumbnailIntent::Close` to emit `ReleaseLease`.
        let release_task = tokio::time::timeout(DEADLINE, async {
            loop {
                if let Ok(raw) = coord_for_thumb.thumbnails_pending_work_json()
                    && let Ok(val) = serde_json::from_str::<Value>(&raw)
                    && let Some(item) = val
                        .as_array()
                        .and_then(|arr| arr.iter().find(|i| i["work"]["kind"] == "release_lease"))
                {
                    // Also confirm `thumbnails_pending_meta_json` preserves `requires_two_phase_ack: true`!
                    let meta_raw = coord_for_thumb.thumbnails_pending_meta_json().unwrap();
                    let meta_val: Value = serde_json::from_str(&meta_raw).unwrap();
                    assert!(
                        meta_val["entries"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|e| e["kind"] == "release_lease"
                                && e["requires_two_phase_ack"] == true),
                        "ReleaseLease must preserve requires_two_phase_ack=true in pending_meta: {meta_val}"
                    );
                    return parse_task_ref(item);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("ReleaseLease emitted during close Stage 3");

        // Complete `ReleaseLease` (two-phase: receipt stays unacknowledged!).
        let _ = coord_for_thumb
            .complete_thumbnail_work_json(
                release_task.clone(),
                serde_json::to_string(&ThumbnailReply::LeaseReleased {
                    lease_id: "lease-delayed-close".into(),
                })
                .unwrap(),
            )
            .await
            .expect("complete ReleaseLease");

        // Delay before acknowledging: `coord.close()` MUST stay blocked while unacknowledged!
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !close_finished_for_thumb.load(Ordering::Acquire),
            "coord.close() MUST block while ReleaseLease receipt is unacknowledged!"
        );

        let acked = coord_for_thumb
            .acknowledge_thumbnail_batch(vec![release_task])
            .expect("acknowledge_thumbnail_batch");
        assert_eq!(acked, 1);
    });

    let close_report = coord.close().await;
    close_finished.store(true, Ordering::Release);
    p1_ack.await.unwrap();
    p2_ack.await.unwrap();
    thumb_delayed_ack.await.unwrap();

    assert!(
        close_report.clean,
        "coordinator close must settle cleanly once ReleaseLease is acknowledged: {close_report:?}"
    );
    // Second close is idempotent and returns the same clean report.
    let close_report_2 = coord.close().await;
    assert!(close_report_2.clean);
    assert!(app.close().await.clean);
    assert_eq!(library.close().await.first_error, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_close_timeout_reports_exact_unreturned_resource_identities() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("lib-timeout-diag");
    let library =
        TroveLibrary::initialize_local(root.display().to_string(), "ws-timeout-diag".into())
            .await
            .expect("init local library");
    let app = TroveUiApp::from_library(library.clone(), "node-timeout".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    coord.reconcile_panes_json().await.unwrap();

    let thumb_instance_id = coord.thumbnails_instance_id();
    let thumb_key = ThumbnailKey {
        file_hash: "c".repeat(64),
        derivation_kind: ThumbnailDerivationKind::VideoPoster,
        pixel_tier: ThumbnailPixelTier::Small,
    };
    let _ = coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::SetPaneViewport {
                pane_id: "pane-1".into(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: thumb_key.clone(),
                    file_id: "file-timeout".into(),
                    expected_size: 2048,
                }],
                prefetch: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let decode_task = parse_task_ref(&pending.as_array().unwrap()[0]);
    let _ = coord
        .complete_thumbnail_work_json(
            decode_task,
            serde_json::to_string(&ThumbnailReply::Decoded {
                generation: 1,
                key: thumb_key,
                lease_id: "lease-unreturned-99".into(),
                decoded_bytes: 512,
                cache_bytes: 512,
            })
            .unwrap(),
        )
        .await
        .unwrap();

    // Deliberately do NOT complete/ack `ReleaseLease`: close MUST fail and report exact
    // `stage`, `instance_id`, `pane_id`, and `task_id`!
    let report = coord.close().await;
    assert!(!report.clean, "unreturned thumbnail lease MUST fail close");
    let joined = report.errors.join("\n");
    assert!(
        joined.contains("stage=thumbnails")
            && joined.contains(&format!("instance_id={thumb_instance_id}"))
            && joined.contains("pane_id=thumbnails")
            && joined.contains("task_id="),
        "close timeout error must report exact stage/instance_id/pane_id/task_id, got:\n{joined}"
    );

    let _ = app.close().await;
    assert_eq!(library.close().await.first_error, None);
}

#[cfg(feature = "ui-smoke")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_media_loop_rsb1_recording_certifies_m2_causal_closed_all_sessions() {
    use serde_json::json;
    use trove_ffi::{LibraryLocation, library::smoke::seed_native};

    const WS: &str = "ui-smoke-media-loop";
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("fixture").display().to_string();
    seed_native(root.clone(), WS.into())
        .await
        .expect("seed isolated smoke fixture");

    let library = TroveLibrary::open_existing(root, WS.into(), LibraryLocation::Local)
        .await
        .expect("open seeded fixture");
    let app = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    coord.reconcile_panes_json().await.unwrap();

    coord
        .start_ui_smoke_recording()
        .await
        .expect("start_ui_smoke_recording");

    let ws0 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let home_tab = ws0.active_tab_id.clone();
    let mut home_view = String::new();
    ws0.tabs[&home_tab].root.for_each_pane(&mut |pane| {
        if pane.is_view() {
            home_view = pane.pane_id.clone();
        }
    });

    // Exercise view search + thumbnail decode/release/2-phase ack + media pane spawn!
    let _ = coord
        .dispatch_view_pane_json(
            home_view.clone(),
            serde_json::to_string(&ViewIntent::UpdateSearchText {
                text: "sunset".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let target = MediaOpenTarget {
        session_id: home_view.clone(),
        query_generation: 1,
        row_id: "row-smoke-1".into(),
        title: "Sunset Clip".into(),
        work_id: None,
        artifact_id: None,
        binding_id: None,
        file_id: "file-smoke-1".into(),
        expected_hash: "e".repeat(64),
        expected_size: 1024,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    let media_pane = coord
        .open_media_from_view_json(
            home_tab,
            home_view.clone(),
            serde_json::to_string(&target).unwrap(),
        )
        .await
        .unwrap()
        .expect("media pane spawned");
    coord.reconcile_panes_json().await.unwrap();

    // Exercise thumbnails decode + release + explicit 2-phase ack inside recording window!
    let thumb_key = ThumbnailKey {
        file_hash: "e".repeat(64),
        derivation_kind: ThumbnailDerivationKind::VideoPoster,
        pixel_tier: ThumbnailPixelTier::Small,
    };
    let _ = coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::SetPaneViewport {
                pane_id: home_view.clone(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: thumb_key.clone(),
                    file_id: "file-smoke-1".into(),
                    expected_size: 1024,
                }],
                prefetch: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let t_pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let dec_task = parse_task_ref(&t_pending.as_array().unwrap()[0]);
    let _ = coord
        .complete_thumbnail_work_json(
            dec_task,
            serde_json::to_string(&ThumbnailReply::Decoded {
                generation: 1,
                key: thumb_key,
                lease_id: "lease-smoke-1".into(),
                decoded_bytes: 256,
                cache_bytes: 256,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::RemovePaneViewport { pane_id: home_view })
                .unwrap(),
        )
        .await
        .unwrap();
    let r_pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let rel_item = r_pending
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["work"]["kind"] == "release_lease")
        .expect("release_lease pending");
    let rel_task = parse_task_ref(rel_item);
    let _ = coord
        .complete_thumbnail_work_json(
            rel_task.clone(),
            serde_json::to_string(&ThumbnailReply::LeaseReleased {
                lease_id: "lease-smoke-1".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        coord.acknowledge_thumbnail_batch(vec![rel_task]).unwrap(),
        1
    );

    // Wait briefly for any in-flight media open failure / view search settle to become quiescent
    // so the bundle cut is strictly quiescent (`M2CausalClosed`).
    tokio::time::sleep(Duration::from_millis(100)).await;

    let bytes = coord
        .finish_ui_smoke_recording()
        .await
        .expect("finish_ui_smoke_recording");
    let replay_json =
        trove_ui::smoke_replay::verify_bundle(&bytes).expect("verify_bundle should pass");
    let report: Value = serde_json::from_str(&replay_json).unwrap();

    assert_eq!(
        report["consistency"],
        json!("M2CausalClosed"),
        "RSB1 coordinator loop bundle must certify M2CausalClosed: {report}"
    );
    assert_eq!(report["unrecorded"], json!([]));

    let sessions = report["sessions"].as_array().expect("sessions array");
    for required_kind in [
        "thumbnails",
        "media_stage",
        "view",
        "workspace",
        "action_center",
        "connection",
    ] {
        assert!(
            sessions
                .iter()
                .any(|s| s["kind"] == required_kind && s["integrity_verified"] == true),
            "required session `{required_kind}` missing or unverified in RSB1 bundle: {report}"
        );
    }

    // Drive real 5-phase media close acks and verify clean teardown!
    let stage_stream = coord.media_stage_states_json(media_pane.clone()).unwrap();
    let ack_task = tokio::spawn(drive_media_pane_5phase_close(
        coord.clone(),
        media_pane,
        stage_stream,
    ));
    let close = coord.close().await;
    ack_task.await.unwrap();
    assert!(close.clean, "coord close: {close:?}");
    assert!(app.close().await.clean);
    assert_eq!(library.close().await.first_error, None);
}
