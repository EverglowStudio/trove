//! End-to-end verification suite for Track W1B-3:
//! - Unified Recording M2 Hardening (strict `M2CausalClosed`, zero `unrecorded`, per-scenario
//!   roles/actions/causal edges, zero skipped required roles, R3 management proof separation,
//!   crash-injection vs normal-exit distinction)
//! - Real Executable 6-Scenario Fixtures (PNG + H.264/AAC MP4 CAS & isolated Web OPFS media,
//!   Save-As conflict view, deep nested directories, isolated loopback Connect management mock)
//! - Complete negative verifier rejection matrix.

#![cfg(all(unix, feature = "ui-smoke"))]

use bytes::Bytes;
use futures::StreamExt;
use http::{HeaderValue, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    client::legacy::Client as HyperClient,
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder as ConnBuilder,
};
use rust_state::recording::{
    ReplayLimits,
    bundle::{CausalLink, ConsistencyMode, RsBundle},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryPageRequest, ItemQueryScope,
    catalog::{WORK_TYPE, facts::RATING100},
};
use trove_ffi::{
    LibraryError, LibraryLocation, LibraryMediaOpenTarget, TroveLibrary, TroveUiApp,
    TroveUiCoordinatorHandle, UiFfiError, UiSnapshotEnvelope, UiTaskRef, WorkPriority,
    library::web::{is_isolated_smoke_scope, open_isolated_smoke_media_source},
};
use trove_ui::{
    ActionIntent, InspectorIntent, InspectorTarget, MediaItemKind, MediaOpenTarget,
    MediaStageReply, ThumbnailDerivationKind, ThumbnailIntent, ThumbnailKey, ThumbnailPixelTier,
    ThumbnailReply, ThumbnailRequest, ViewIntent, ViewPhase, WorkRatingInput, WorkspaceIntent,
    WorkspaceSnapshot,
    smoke::{self, CrashInjectionPoint, SmokeScenario},
    smoke_fixture::{
        SeededFileRecord, scenario_expected_work_titles, verify_mp4_has_video_and_audio,
        verify_png_decodable,
    },
    smoke_replay::{
        correlate_strict, verify_bundle, verify_environment, verify_environment_report,
        verify_management_lifecycle_proof, verify_scenario_bundle, verify_u64_string_wire,
    },
    u64_decimal_serde::parse_canonical_u64,
};
use weft_core::items::ItemFile;
use weft_media::{MediaCommand, MediaSession, Representation};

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

async fn drive_media_pane_5phase_close(
    coord: Arc<TroveUiCoordinatorHandle>,
    pane_id: String,
    mut stream: rust_runtime::BoxStream<'static, Result<String, UiFfiError>>,
) {
    let mut acked: BTreeSet<u64> = BTreeSet::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(Ok(env_json)) = stream.next().await {
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let doc: Value = serde_json::from_str(&env.json).unwrap_or_default();
            if let Some(pending) = doc["pending_work"].as_array() {
                for item in pending {
                    let task = parse_task_ref(item);
                    if !acked.insert(task.task_id) {
                        continue;
                    }
                    let kind = item["work"]["kind"].as_str().unwrap_or("");
                    let reply = match kind {
                        "stop_audio" => MediaStageReply::AudioStopped { error: None },
                        "release_surfaces" => MediaStageReply::SurfacesReleased { error: None },
                        "await_backend_close" => MediaStageReply::BackendClosed {
                            acknowledged: true,
                            error: None,
                        },
                        "retire_native_media" => MediaStageReply::NativeMediaRetired {
                            generation: task.generation,
                            error: None,
                        },
                        _ => continue,
                    };
                    let _ = coord
                        .complete_media_stage_work_json(
                            pane_id.clone(),
                            task,
                            serde_json::to_string(&reply).unwrap(),
                        )
                        .await;
                }
            }
            if doc["closed"].as_bool() == Some(true) {
                break;
            }
        }
    })
    .await;
}

#[tokio::test]
async fn all_six_scenarios_generate_deterministic_plans_and_seed_isolated_libraries() {
    for (idx, scenario) in SmokeScenario::ALL.into_iter().enumerate() {
        let ws = format!("ui-smoke-s{}", idx + 1);
        let run_id = format!("run-s{}", idx + 1);

        // Deterministic plan generation across platforms
        let p1 = smoke::plan_for_scenario(scenario.as_str(), &run_id, "web", &ws).unwrap();
        let p2 = smoke::plan_for_scenario(scenario.as_str(), &run_id, "web", &ws).unwrap();
        assert_eq!(p1, p2);
        let plan_doc: Value = serde_json::from_str(&p1).unwrap();
        assert_eq!(plan_doc["scenario"], scenario.as_str());
        assert_eq!(plan_doc["workspace_id"], ws);

        // Seed isolated native library cleanly
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("lib").display().to_string();
        let fixture_json = TroveLibrary::seed_ui_smoke_native_scenario(
            root.clone(),
            ws.clone(),
            scenario.as_str(),
        )
        .await
        .unwrap_or_else(|e| panic!("seed {} failed: {e:?}", scenario.as_str()));

        // Re-seeding an existing directory MUST fail
        assert_eq!(
            TroveLibrary::seed_ui_smoke_native_scenario(
                root.clone(),
                ws.clone(),
                scenario.as_str()
            )
            .await,
            Err(LibraryError::InvalidInput)
        );

        // Production / non-ui-smoke workspace MUST fail
        let bad_root = dir.path().join("prod").display().to_string();
        assert_eq!(
            TroveLibrary::seed_ui_smoke_native_scenario(
                bad_root,
                "personal".into(),
                scenario.as_str()
            )
            .await,
            Err(LibraryError::InvalidInput)
        );

        // Open seeded library and verify expected works & scenario-specific fixtures
        let library = TroveLibrary::open_existing(root, ws.clone(), LibraryLocation::Local)
            .await
            .unwrap();
        let host = library.native_host().unwrap();
        let core = trove_core::library::Library::local(host.files().owner(), &ws);
        let page = core
            .query_page(ItemQueryPageRequest {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![WORK_TYPE.into()],
                        ..Default::default()
                    }
                    .into(),
                    order: Vec::new(),
                },
                after: String::new(),
                limit: 64,
                paths: vec![vec![RATING100.into()]],
            })
            .await
            .unwrap();
        let mut actual_titles: Vec<String> = page
            .page
            .entries
            .iter()
            .map(|e| e.item.title.clone())
            .collect();
        actual_titles.sort();
        assert_eq!(
            actual_titles,
            scenario_expected_work_titles(scenario),
            "scenario {} work titles mismatch",
            scenario.as_str()
        );

        let fixture_doc: Value = serde_json::from_str(&fixture_json).unwrap();
        if scenario == SmokeScenario::RateUndoSaveAs {
            assert!(
                fixture_doc["saved_views"]["Existing Saved View"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()),
                "Scenario 4 must seed conflicting saved view"
            );
            let ratings: BTreeMap<String, Option<i64>> = page
                .page
                .entries
                .iter()
                .zip(page.properties.iter())
                .map(|(entry, props)| {
                    let rating = props
                        .values
                        .first()
                        .and_then(|v| v.value.as_ref())
                        .and_then(Value::as_i64);
                    (entry.item.title.clone(), rating)
                })
                .collect();
            assert_eq!(ratings["Rate Target 01"], None);
            assert_eq!(ratings["Rate Target 02"], Some(60));
            assert_eq!(ratings["Rate Target 03"], Some(100));
            assert_eq!(ratings["Rate Control 01"], None);
        }
        if scenario == SmokeScenario::ListAndInteractions {
            assert_eq!(actual_titles.len(), 36);
            let dirs = fixture_doc["directories"].as_array().unwrap();
            assert_eq!(dirs.len(), 4);
            assert_eq!(dirs[0]["name"], "Archive Root");
            assert_eq!(dirs[3]["name"], "Dusk Frames");
            let leaf_dir_id = dirs[3]["item_id"].as_str().unwrap().to_owned();
            // Verify deep nested directory actually exists in library
            let leaf_item = core.get(leaf_dir_id).await.unwrap();
            assert_eq!(leaf_item.summary.title, "Dusk Frames");
        }

        drop(core);
        drop(host);
        assert_eq!(library.close().await.first_error, None);
    }
}

#[tokio::test]
async fn scenario2_real_png_and_mp4_decode_through_native_cas_and_web_isolated_source() {
    const WS: &str = "ui-smoke-media-s2";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("media-lib").display().to_string();
    let fixture_json = TroveLibrary::seed_ui_smoke_native_scenario(
        root.clone(),
        WS.into(),
        SmokeScenario::PublishAndMedia.as_str(),
    )
    .await
    .unwrap();
    let fixture_doc: Value = serde_json::from_str(&fixture_json).unwrap();
    let files: Vec<SeededFileRecord> =
        serde_json::from_value(fixture_doc["files"].clone()).unwrap();
    assert_eq!(files.len(), 6, "Scenario 2 seeds 4 PNGs + 2 MP4s");

    // 1. Read every seeded PNG and MP4 back through real native TroveLibrary CAS reader!
    let library = TroveLibrary::open_existing(root, WS.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let mut verified_pngs = 0usize;
    let mut verified_mp4s = 0usize;
    for rec in &files {
        let media = library
            .open_media_target(LibraryMediaOpenTarget {
                item_id: rec.file_item_id.clone(),
                entry_id: String::new(),
                display_name: rec.filename.clone(),
                expected_hash: rec.hash.clone(),
                expected_size: rec.size,
                media_type: rec.media_type.clone(),
            })
            .await
            .unwrap_or_else(|e| panic!("open native CAS media `{}` failed: {e:?}", rec.filename));
        let native_gen = media.media().snapshot().generation;
        let read = media
            .media()
            .read_at(native_gen, 0, rec.size as u32, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let mut native_bytes = vec![0u8; read.length() as usize];
        read.copy_into(&mut native_bytes).unwrap();
        // Release the ReadBuffer reservation before awaiting MediaSession::close().
        drop(read);
        assert_eq!(native_bytes.len() as u64, rec.size);
        assert_eq!(blake3::hash(&native_bytes).to_hex().as_str(), rec.hash);

        match rec.media_type.as_str() {
            "image/png" => {
                let info = verify_png_decodable(&native_bytes).unwrap();
                assert_eq!(info.width, 32);
                assert_eq!(info.height, 32);
                verified_pngs += 1;
            }
            "video/mp4" => {
                let info = verify_mp4_has_video_and_audio(&native_bytes).unwrap();
                assert!(info.moov_before_mdat);
                assert!(info.duration_ms >= 1_000);
                assert!(info.video_sample_count > 0);
                assert!(info.audio_sample_count > 0);
                verified_mp4s += 1;
            }
            other => panic!("unexpected media type {other}"),
        }
        media.close().await.unwrap();

        // 2. Verify Web authorized isolated fixture media source serves the exact same bytes
        //    through weft_media::MediaSession cleanly!
        let item_file = ItemFile {
            hash: rec.hash.clone(),
            size: rec.size,
            media_type: rec.media_type.clone(),
        };
        let web_src =
            open_isolated_smoke_media_source(WS, WS, &item_file, Representation::Original)
                .expect("isolated ui-smoke-* Web source must open");
        let session = MediaSession::open(web_src).unwrap();
        let web_gen = session.snapshot().generation;
        let web_read = session
            .read_at(
                web_gen,
                0,
                rec.size as usize,
                weft_media::WorkPriority::Visible,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(web_read.bytes().unwrap(), native_bytes.as_slice());
        // Release the ReadBuffer reservation before awaiting MediaSession::close().
        drop(web_read);
        let _ = session.command(MediaCommand::Close);
        let close_res = session.close().await.unwrap();
        assert_eq!(close_res.first_error, None);
    }
    assert_eq!(verified_pngs, 4);
    assert_eq!(verified_mp4s, 2);

    // 3. Strictly reject production / mismatched / tampered scopes on Web isolated source!
    let sample_file = ItemFile {
        hash: files[0].hash.clone(),
        size: files[0].size,
        media_type: files[0].media_type.clone(),
    };
    assert!(!is_isolated_smoke_scope("personal", "personal"));
    assert!(!is_isolated_smoke_scope("ui-smoke-", "ui-smoke-"));
    assert!(!is_isolated_smoke_scope("ui-smoke-a", "ui-smoke-b"));
    assert!(is_isolated_smoke_scope("ui-smoke-a", "ui-smoke-a"));

    for (sk, ws) in [
        ("personal", "personal"),
        ("local", "local"),
        ("ui-smoke-", "ui-smoke-"),
        ("ui-smoke-a", "ui-smoke-b"),
        ("prod-store", "ui-smoke-a"),
    ] {
        assert_eq!(
            open_isolated_smoke_media_source(sk, ws, &sample_file, Representation::Original).err(),
            Some(LibraryError::PermissionDenied),
            "must reject scope ({sk}, {ws})"
        );
    }
    let tampered = ItemFile {
        hash: "f".repeat(64),
        size: sample_file.size,
        media_type: sample_file.media_type.clone(),
    };
    assert_eq!(
        open_isolated_smoke_media_source(WS, WS, &tampered, Representation::Original).err(),
        Some(LibraryError::Unsupported)
    );

    assert_eq!(library.close().await.first_error, None);
}

async fn record_real_scenario1_bundle(ws: &str) -> (Vec<u8>, BTreeMap<String, String>) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("s1-lib").display().to_string();
    let fixture_json =
        TroveLibrary::seed_ui_smoke_native_scenario(root.clone(), ws.into(), "search_and_rate")
            .await
            .unwrap();
    let works: BTreeMap<String, String> = serde_json::from_value(
        serde_json::from_str::<Value>(&fixture_json).unwrap()["works"].clone(),
    )
    .unwrap();

    let library = TroveLibrary::open_existing(root, ws.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    coord.reconcile_panes_json().await.unwrap();

    let ws0 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let mut home_view = String::new();
    ws0.tabs[&ws0.active_tab_id]
        .root
        .for_each_pane(&mut |pane| {
            if pane.is_view() {
                home_view = pane.pane_id.clone();
            }
        });
    assert!(!home_view.is_empty());

    // Start unified M2 recording
    coord.start_ui_smoke_recording().await.unwrap();

    // User action 1: search "sunset"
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
    let _ = coord
        .dispatch_view_pane_json(
            home_view.clone(),
            serde_json::to_string(&ViewIntent::SubmitSearch).unwrap(),
        )
        .await
        .unwrap();

    // Wait for search results (3 hits)
    let sunset01_work_id = works["Sunset 01"].clone();
    let mut row_id_target = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let snap: trove_ui::ViewSnapshot =
            serde_json::from_str(&coord.view_snapshot_json(home_view.clone()).unwrap()).unwrap();
        if snap.phase == ViewPhase::Ready
            && snap.search.is_active
            && snap.rows.len() == 3
            && let Some(row) = snap
                .rows
                .iter()
                .find(|r| r.work_id.as_deref() == Some(sunset01_work_id.as_str()))
        {
            row_id_target = Some(row.row_id.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let row_id = row_id_target.expect("search must hit Sunset 01");

    // User action 2: select row & load inspector
    let _ = coord
        .dispatch_view_pane_json(
            home_view.clone(),
            serde_json::to_string(&ViewIntent::Select {
                row_id: Some(row_id.clone()),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = coord
        .dispatch_inspector_json(
            home_view.clone(),
            serde_json::to_string(&InspectorIntent::Select {
                target: InspectorTarget {
                    row_id,
                    item_id: None,
                    work_id: Some(sunset01_work_id.clone()),
                    artifact_id: None,
                    binding_id: None,
                    file_id: None,
                    expected_hash: None,
                    expected_size: None,
                },
            })
            .unwrap(),
        )
        .await
        .unwrap();

    // User action 3: rate Sunset 01 to 4 stars (80)
    let cmd_id = uuid::Uuid::now_v7().to_string();
    let _ = coord
        .dispatch_action_center_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_id.clone(),
                work_id: sunset01_work_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 4 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();

    // Wait for ActionCenter command settlement + Bridge propagation to View (`action_center->views`)
    let settle_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < settle_deadline {
        let view_snap: trove_ui::ViewSnapshot =
            serde_json::from_str(&coord.view_snapshot_json(home_view.clone()).unwrap()).unwrap();
        let rated_in_view = view_snap.rows.iter().any(|r| {
            r.work_id.as_deref() == Some(sunset01_work_id.as_str())
                && r.current_rating100 == Some(80)
        });
        if rated_in_view {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Export RSB1 with bounded quiescence (no manual sleep required!)
    let bytes = coord.finish_ui_smoke_recording().await.unwrap();

    assert!(coord.close().await.clean);
    assert!(app.close().await.clean);
    assert_eq!(library.close().await.first_error, None);
    (bytes, works)
}

#[tokio::test]
async fn scenario1_and_scenario2_live_coordinator_recordings_pass_strict_m2_and_scenario_checks() {
    // 1. Scenario 1 (`search_and_rate`) real coordinator recording
    let (s1_bytes, _works) = record_real_scenario1_bundle("ui-smoke-s1-live").await;
    let s1_report: Value = serde_json::from_str(&verify_bundle(&s1_bytes).unwrap()).unwrap();
    assert_eq!(s1_report["consistency"], "M2CausalClosed");
    assert_eq!(s1_report["unrecorded"], json!([]));
    let s1_scen: Value = serde_json::from_str(
        &verify_scenario_bundle(SmokeScenario::SearchAndRate, 1, &s1_bytes).unwrap(),
    )
    .unwrap();
    assert_eq!(s1_scen["consistency"], "M2CausalClosed");
    assert_eq!(s1_scen["unrecorded"], json!([]));
    let s1_env = verify_environment(&s1_bytes).await.unwrap();
    verify_environment_report(&s1_env, SmokeScenario::SearchAndRate.required_roles(1)).unwrap();

    // 2. Scenario 2 (`publish_and_media`) real coordinator recording with real MP4 + thumbnails 2-phase ack
    const WS2: &str = "ui-smoke-s2-live";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("s2-lib").display().to_string();
    let fixture_json = TroveLibrary::seed_ui_smoke_native_scenario(
        root.clone(),
        WS2.into(),
        SmokeScenario::PublishAndMedia.as_str(),
    )
    .await
    .unwrap();
    let fixture_doc: Value = serde_json::from_str(&fixture_json).unwrap();
    let files: Vec<SeededFileRecord> =
        serde_json::from_value(fixture_doc["files"].clone()).unwrap();
    let clip_a = files
        .iter()
        .find(|f| f.filename == "clip-a.mp4")
        .expect("clip-a.mp4 seeded");

    let library = TroveLibrary::open_existing(root, WS2.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    coord.reconcile_panes_json().await.unwrap();
    coord.start_ui_smoke_recording().await.unwrap();

    let ws0 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let home_tab = ws0.active_tab_id.clone();
    let mut home_view = String::new();
    let mut home_view_session_id = String::new();
    ws0.tabs[&home_tab].root.for_each_pane(&mut |pane| {
        if let Some(view) = pane.as_view() {
            home_view = pane.pane_id.clone();
            home_view_session_id = view.session_id.clone();
        }
    });

    // Open Playable Clip A via WorkspaceIntent::OpenResolvedMedia (triggers `workspace->media_panes`!)
    let target = MediaOpenTarget {
        session_id: home_view_session_id,
        query_generation: 1,
        row_id: format!("row-{}", clip_a.work_id),
        title: clip_a.work_title.clone(),
        work_id: Some(clip_a.work_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id: clip_a.file_item_id.clone(),
        expected_hash: clip_a.hash.clone(),
        expected_size: clip_a.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::OpenResolvedMedia {
                tab_id: home_tab.clone(),
                pane_id: home_view.clone(),
                target: Box::new(target.clone()),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    coord.reconcile_panes_json().await.unwrap();

    // Find spawned media pane
    let ws1 = parse_ws_snapshot(&coord.workspace_snapshot_json().unwrap());
    let mut media_pane_id = None;
    for tab in ws1.tabs.values() {
        tab.root.for_each_pane(&mut |pane| {
            if pane.is_media() {
                media_pane_id = Some(pane.pane_id.clone());
            }
        });
    }
    let media_pane = media_pane_id.expect("media pane spawned");
    let media_tab = ws1.active_tab_id.clone();

    // Activate audio on the spawned media pane (emits WorkspaceFact::AudioOwnerChanged -> `workspace->media_panes`!)
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: media_tab,
                pane_id: media_pane.clone(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    // Exercise thumbnails decode + release + 2-phase ack inside recording window
    let thumb_key = ThumbnailKey {
        file_hash: clip_a.hash.clone(),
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
                    file_id: clip_a.file_item_id.clone(),
                    expected_size: clip_a.size,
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
                lease_id: "lease-s2-1".into(),
                decoded_bytes: 512,
                cache_bytes: 512,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::RemovePaneViewport {
                pane_id: home_view.clone(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let r_pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let rel_task = parse_task_ref(
        r_pending
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["work"]["kind"] == "release_lease")
            .unwrap(),
    );
    let _ = coord
        .complete_thumbnail_work_json(
            rel_task.clone(),
            serde_json::to_string(&ThumbnailReply::LeaseReleased {
                lease_id: "lease-s2-1".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        coord.acknowledge_thumbnail_batch(vec![rel_task]).unwrap(),
        1
    );

    // Wait briefly for MediaStage OpenMedia driver completion before cutting
    let open_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < open_deadline {
        let stage_json = coord.media_stage_snapshot_json(media_pane.clone()).unwrap();
        let stage: Value = serde_json::from_str(&stage_json).unwrap();
        if stage["audio_owner"].as_bool() == Some(true)
            && stage["phase"].as_str().is_some_and(|p| p != "opening")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let s2_bytes = coord.finish_ui_smoke_recording().await.unwrap();
    let s2_report: Value = serde_json::from_str(&verify_bundle(&s2_bytes).unwrap()).unwrap();
    assert_eq!(s2_report["consistency"], "M2CausalClosed");
    assert_eq!(s2_report["unrecorded"], json!([]));
    let s2_scen: Value = serde_json::from_str(
        &verify_scenario_bundle(SmokeScenario::PublishAndMedia, 1, &s2_bytes).unwrap(),
    )
    .unwrap();
    assert_eq!(s2_scen["consistency"], "M2CausalClosed");
    assert!(
        s2_scen["causal_edge_rules"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "workspace->media_panes")
    );
    let s2_env = verify_environment(&s2_bytes).await.unwrap();
    verify_environment_report(&s2_env, SmokeScenario::PublishAndMedia.required_roles(1)).unwrap();

    // Clean 5-phase media teardown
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

#[tokio::test]
async fn scenario4_crash_injection_distinguishes_from_normal_exit_and_forbids_fabricated_tapes() {
    let (s1_bytes, _) = record_real_scenario1_bundle("ui-smoke-s4-helper").await;

    for (point, pre_status, post_status, reconciled_id) in [
        (CrashInjectionPoint::PrePersist, "absent", "absent", None),
        (
            CrashInjectionPoint::PostPersist,
            "pending",
            "confirmed_failed",
            Some("cmd-orig-42"),
        ),
        (
            CrashInjectionPoint::ServiceSucceededWithoutReceipt,
            "pending",
            "confirmed_succeeded",
            Some("cmd-orig-42"),
        ),
    ] {
        let corr = json!({
            "scenario": "rate_undo_save_as",
            "run_id": "run-crash-4",
            "round": 1,
            "platform": "mac",
            "launch": 1,
            "workspace_id": "ui-smoke-crash-4",
            "library_id": "lib-s4",
            "exit_mode": { "kind": "crash_injection", "point": point.as_str() },
            "change_head": "9007199254740993",
            "revision": "18446744073709551615"
        });
        let report = json!({
            "correlation": corr,
            "crash_injection": {
                "point": point.as_str(),
                "command_id": "cmd-orig-42",
                "work_id": "work-42",
                "pre_crash_journal_status": pre_status,
                "post_reopen_reconciled_status": post_status,
                "reconciled_command_id": reconciled_id,
                "duplicate_writes_detected": 0,
                "post_reopen_close": { "ui_clean": true, "library_clean": true, "ack": true, "exited": true },
                "fabricated_normal_exit_tape_present": false
            }
        });
        // Valid crash-injection correlation (no normal-exit bundle!) passes
        correlate_strict(&corr.to_string(), &report.to_string(), None, None).unwrap();

        // Supplying a fabricated normal-exit RSB1 bundle for a crashed process MUST be rejected!
        assert!(
            correlate_strict(
                &corr.to_string(),
                &report.to_string(),
                Some(&s1_bytes),
                None
            )
            .is_err()
        );

        // Fabricating a normal-exit close_report on a crashed process MUST be rejected!
        let mut fake_close = corr.clone();
        fake_close["close_report"] =
            json!({ "ui_clean": true, "library_clean": true, "ack": true, "exited": true });
        assert!(
            correlate_strict(&fake_close.to_string(), &report.to_string(), None, None).is_err()
        );
    }
}

#[tokio::test]
async fn scenario5_isolated_loopback_management_fixture_and_companion_r3_proof() {
    const WS: &str = "ui-smoke-mgmt-s5";
    let bearer = format!("smoke-bearer-{}", uuid::Uuid::now_v7().simple());
    let mgmt_token = format!("smoke-mgmt-tok-{}", uuid::Uuid::now_v7().simple());
    let revoked = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(Mutex::new(BTreeSet::<String>::new()));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let s_bearer = bearer.clone();
    let s_mgmt = mgmt_token.clone();
    let s_revoked = Arc::clone(&revoked);
    let s_cancelled = Arc::clone(&cancelled);
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let b = s_bearer.clone();
            let m = s_mgmt.clone();
            let r = Arc::clone(&s_revoked);
            let c = Arc::clone(&s_cancelled);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let b = b.clone();
                    let m = m.clone();
                    let r = Arc::clone(&r);
                    let c = Arc::clone(&c);
                    async move {
                        let path = req.uri().path().to_owned();
                        if path == "/redirect-trap" {
                            let mut res = Response::new(Full::new(Bytes::new()));
                            *res.status_mut() = StatusCode::FOUND;
                            res.headers_mut().insert(
                                header::LOCATION,
                                HeaderValue::from_static("http://127.0.0.1/other"),
                            );
                            return Ok::<_, hyper::Error>(res);
                        }
                        let ok_auth = !r.load(Ordering::Acquire)
                            && req
                                .headers()
                                .get(header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok())
                                == Some(format!("Bearer {b}").as_str())
                            && req
                                .headers()
                                .get("x-trove-management")
                                .and_then(|v| v.to_str().ok())
                                == Some(m.as_str());
                        if !ok_auth {
                            let mut res = Response::new(Full::new(Bytes::from(
                                json!({"code": "unauthenticated", "message": "denied"}).to_string(),
                            )));
                            *res.status_mut() = StatusCode::UNAUTHORIZED;
                            return Ok(res);
                        }
                        let raw = req.into_body().collect().await?.to_bytes();
                        let body: Value =
                            serde_json::from_slice(&raw).unwrap_or_else(|_| json!({}));
                        if let Some(ws) = body.get("workspaceId").and_then(Value::as_str)
                            && ws != WS
                        {
                            let mut res = Response::new(Full::new(Bytes::from(
                                json!({"code": "permission_denied", "message": "wrong workspace"})
                                    .to_string(),
                            )));
                            *res.status_mut() = StatusCode::FORBIDDEN;
                            return Ok(res);
                        }
                        let payload = match path.as_str() {
                            "/trove.management.v1.ManagementService/ListJobs" => json!({
                                "jobs": [
                                    {"commandId": "job-pending-zero", "state": "pending", "targets": "0", "workspaceId": WS},
                                    {"commandId": "job-replaced", "state": "failed", "canRetry": true, "replacedByCommandId": "job-replacement", "workspaceId": WS}
                                ],
                                "next": ""
                            }),
                            "/trove.management.v1.ManagementService/CancelJob" => {
                                let id = body["commandId"].as_str().unwrap_or("").to_owned();
                                c.lock().unwrap().insert(id.clone());
                                json!({"commandId": id, "state": "cancelled", "workspaceId": WS})
                            }
                            _ => json!({}),
                        };
                        let mut res = Response::new(Full::new(Bytes::from(payload.to_string())));
                        *res.status_mut() = StatusCode::OK;
                        res.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("application/json"),
                        );
                        Ok(res)
                    }
                });
                let _ = ConnBuilder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    let client = HyperClient::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let base = format!("http://{addr}");

    // 1. Redirect trap returns 302 (never auto-followed by secure management transport!)
    let redir = client
        .request(
            Request::builder()
                .uri(format!("{base}/redirect-trap"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(redir.status(), StatusCode::FOUND);

    // 2. Unauthenticated call rejected with 401
    let unauth = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "{base}/trove.management.v1.ManagementService/ListJobs"
                ))
                .body(Full::new(Bytes::from(
                    json!({"workspaceId": WS}).to_string(),
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 3. Authorized call with wrong workspace rejected with 403
    let wrong_ws = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "{base}/trove.management.v1.ManagementService/ListJobs"
                ))
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .header("x-trove-management", &mgmt_token)
                .body(Full::new(Bytes::from(
                    json!({"workspaceId": "ui-smoke-other"}).to_string(),
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_ws.status(), StatusCode::FORBIDDEN);

    // 4. Authorized call returns `pending, targets=0` + replacement job vector
    let ok_res = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "{base}/trove.management.v1.ManagementService/ListJobs"
                ))
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .header("x-trove-management", &mgmt_token)
                .body(Full::new(Bytes::from(
                    json!({"workspaceId": WS}).to_string(),
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_res.status(), StatusCode::OK);
    let jobs_val: Value =
        serde_json::from_slice(&ok_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(jobs_val["jobs"][0]["commandId"], "job-pending-zero");
    assert_eq!(jobs_val["jobs"][0]["targets"], "0");

    // 5. Cancel + live revocation
    let cancel_res = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "{base}/trove.management.v1.ManagementService/CancelJob"
                ))
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .header("x-trove-management", &mgmt_token)
                .body(Full::new(Bytes::from(
                    json!({"commandId": "job-pending-zero", "workspaceId": WS}).to_string(),
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancel_res.status(), StatusCode::OK);
    revoked.store(true, Ordering::Release);
    let post_revoke = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "{base}/trove.management.v1.ManagementService/ListJobs"
                ))
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .header("x-trove-management", &mgmt_token)
                .body(Full::new(Bytes::from(
                    json!({"workspaceId": WS}).to_string(),
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_revoke.status(), StatusCode::UNAUTHORIZED);
    server.abort();

    // 6. Seed Scenario 5 isolated library, record real M2 bundle, and validate with companion R3 proof!
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("s5-lib").display().to_string();
    TroveLibrary::seed_ui_smoke_native_scenario(
        root.clone(),
        WS.into(),
        SmokeScenario::ManagementObserveCancel.as_str(),
    )
    .await
    .unwrap();
    let library = TroveLibrary::open_existing(root, WS.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    coord.reconcile_panes_json().await.unwrap();
    coord.start_ui_smoke_recording().await.unwrap();
    let s5_bytes = coord.finish_ui_smoke_recording().await.unwrap();
    assert!(coord.close().await.clean);
    assert!(app.close().await.clean);
    assert_eq!(library.close().await.first_error, None);

    let corr = json!({
        "scenario": "management_observe_cancel",
        "run_id": "run-s5",
        "round": 1,
        "platform": "web",
        "launch": 1,
        "workspace_id": WS,
        "library_id": "lib-s5",
        "exit_mode": { "kind": "normal_exit" },
        "change_head": "10",
        "revision": "20",
        "close_report": { "ui_clean": true, "library_clean": true, "ack": true, "exited": true }
    });
    let report = json!({"correlation": corr, "steps_completed": ["connect", "cancel", "revoke"], "assertions_passed": true});
    let proof = json!({
        "schema_version": 1,
        "proof_class": "r3_sanitized_lifecycle",
        "integrity_verified_for_rst4": false,
        "run_id": "run-s5",
        "round": 1,
        "platform": "web",
        "workspace_id": WS,
        "auth_generation": "2",
        "sequence_start": "1",
        "sequence_end": "4",
        "sequence_numbers": [1, 2, 3, 4],
        "evicted_events": 0,
        "event_cursor": "4",
        "cursor_aligned": true,
        "terminal_receipt_id": "rcpt-s5-ok",
        "terminal_status": "revoked_drained",
        "pending_zero_targets_verified": true,
        "pagination_verified": true,
        "unknown_enum_handled": true,
        "replacement_retry_verified": true,
        "late_progress_ignored": true,
        "revocation_drained": true,
        "redirect_rejected": true,
        "no_ambient_credentials": true
    });

    // Companion proof required and passes cleanly
    correlate_strict(
        &corr.to_string(),
        &report.to_string(),
        Some(&s5_bytes),
        Some(&proof.to_string()),
    )
    .unwrap();
    // Missing companion proof rejected for Scenario 5
    assert!(
        correlate_strict(
            &corr.to_string(),
            &report.to_string(),
            Some(&s5_bytes),
            None
        )
        .is_err()
    );
    // Spoofed RST4 integrity_verified or leaked bearer token rejected!
    let mut spoofed = proof.clone();
    spoofed["integrity_verified_for_rst4"] = json!(true);
    assert!(
        verify_management_lifecycle_proof(&spoofed.to_string(), "run-s5", 1, "web", WS).is_err()
    );
    let mut leaked = proof.clone();
    leaked["terminal_receipt_id"] = json!(format!("Bearer {bearer}"));
    assert!(
        verify_management_lifecycle_proof(&leaked.to_string(), "run-s5", 1, "web", WS).is_err()
    );
}

#[tokio::test]
async fn negative_verifier_rejects_every_required_failure_mode() {
    const WS: &str = "ui-smoke-neg-all";
    let (valid_bytes, _) = record_real_scenario1_bundle(WS).await;
    let valid_bundle = RsBundle::from_bytes(&valid_bytes, &ReplayLimits::default()).unwrap();

    // Baseline valid correlation envelope
    let base_corr = json!({
        "scenario": "search_and_rate",
        "run_id": "run-neg",
        "round": 1,
        "platform": "electron",
        "launch": 1,
        "workspace_id": WS,
        "library_id": "lib-neg",
        "exit_mode": { "kind": "normal_exit" },
        "change_head": "9007199254740993",
        "revision": "18446744073709551615",
        "close_report": { "ui_clean": true, "library_clean": true, "ack": true, "exited": true }
    });
    let base_report = json!({
        "correlation": base_corr,
        "steps_completed": ["open", "search", "select", "rate", "quit"],
        "assertions_passed": true
    });
    correlate_strict(
        &base_corr.to_string(),
        &base_report.to_string(),
        Some(&valid_bytes),
        None,
    )
    .unwrap();

    // 1. Mismatched run_id / round / platform / launch / workspace / library -> REJECTED!
    for (field, wrong) in [
        ("run_id", json!("run-other")),
        ("round", json!(2)),
        ("platform", json!("web")),
        ("launch", json!(2)),
        ("workspace_id", json!("ui-smoke-other")),
        ("library_id", json!("lib-other")),
    ] {
        let mut bad_corr = base_corr.clone();
        bad_corr[field] = wrong;
        assert!(
            correlate_strict(
                &bad_corr.to_string(),
                &base_report.to_string(),
                Some(&valid_bytes),
                None,
            )
            .is_err(),
            "must reject mismatched {field}"
        );
    }

    // 2. Missing close_report or incomplete close_report -> REJECTED!
    let mut no_close = base_corr.clone();
    no_close.as_object_mut().unwrap().remove("close_report");
    assert!(
        correlate_strict(
            &no_close.to_string(),
            &base_report.to_string(),
            Some(&valid_bytes),
            None,
        )
        .is_err()
    );
    for flag in ["ui_clean", "library_clean", "ack", "exited"] {
        let mut bad_close = base_corr.clone();
        bad_close["close_report"][flag] = json!(false);
        assert!(
            correlate_strict(
                &bad_close.to_string(),
                &base_report.to_string(),
                Some(&valid_bytes),
                None,
            )
            .is_err(),
            "must reject close_report.{flag}=false"
        );
    }

    // 3. Missing `thumbnails` session -> REJECTED!
    let mut no_thumbs = valid_bundle.clone();
    let thumb_id = no_thumbs
        .manifest
        .sessions
        .iter()
        .find(|s| s.kind == "thumbnails")
        .unwrap()
        .instance_id;
    no_thumbs
        .manifest
        .sessions
        .retain(|s| s.kind != "thumbnails");
    no_thumbs.session_tapes.remove(&thumb_id);
    no_thumbs
        .global_event_index
        .retain(|e| e.session_instance_id != thumb_id);
    assert!(verify_bundle(&no_thumbs.to_bytes(1).unwrap()).is_err());

    // 4. Missing required causal edge (`action_center->views`) -> REJECTED!
    let mut no_edge = valid_bundle.clone();
    no_edge.causal_links.retain(|l| {
        !matches!(
            l,
            CausalLink::BridgeEdge { rule, .. } if rule == "action_center->views"
        )
    });
    assert!(
        verify_scenario_bundle(
            SmokeScenario::SearchAndRate,
            1,
            &no_edge.to_bytes(1).unwrap()
        )
        .is_err(),
        "must reject missing required causal edge"
    );

    // 5. M1Parallel downgrade -> REJECTED!
    let mut m1 = valid_bundle.clone();
    m1.manifest.consistency = ConsistencyMode::M1Parallel;
    assert!(verify_bundle(&m1.to_bytes(1).unwrap()).is_err());

    // 6. Truncated bundle bytes -> REJECTED!
    assert!(verify_bundle(&valid_bytes[..valid_bytes.len() / 2]).is_err());
    assert!(verify_bundle(b"RSB1").is_err());

    // 7. Required-role `skipped` replay -> REJECTED!
    let skipped_env_json = json!({
        "sessions": [
            {"kind": "connection", "result": {"verified": true, "events": 1}},
            {"kind": "workspace", "result": {"verified": true, "events": 1}},
            {"kind": "action_center", "result": {"verified": true, "events": 1}},
            {"kind": "thumbnails", "result": {"verified": false, "skipped": "non-empty checkpoint"}}
        ]
    });
    assert!(
        verify_environment_report(
            &skipped_env_json.to_string(),
            &["connection", "workspace", "action_center", "thumbnails"],
        )
        .is_err()
    );

    // Also prove real `verify_environment` rejects a tape with a non-empty starting checkpoint
    // (`UnsupportedNonEmptyCheckpoint` is NEVER silently marked `skipped`!).
    {
        use rust_state::{
            Input, Store,
            recording::{FlightConfig, FlightLog, TapeMeta},
        };
        let mut store = Store::new(trove_ui::ThumbnailWindowSession::new(
            "vp",
            trove_ui::ResourceBudget::default(),
        ));
        // Dispatch SetPaneViewport BEFORE starting FlightLog so checkpoint has pending DecodeThumbnail work!
        let _ = store.step_at(
            1,
            &Input::Send(ThumbnailIntent::SetPaneViewport {
                pane_id: "p1".into(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: ThumbnailKey {
                        file_hash: "a".repeat(64),
                        derivation_kind: ThumbnailDerivationKind::VideoPoster,
                        pixel_tier: ThumbnailPixelTier::Small,
                    },
                    file_id: "f1".into(),
                    expected_size: 128,
                }],
                prefetch: Vec::new(),
            }),
        );
        let log = FlightLog::new_flight(&store, FlightConfig::default(), thumb_id).unwrap();
        let non_empty_tape = log
            .export_tape(&store, None, TapeMeta::default())
            .unwrap()
            .to_bytes()
            .unwrap();
        let mut skipped_bundle = valid_bundle.clone();
        skipped_bundle
            .session_tapes
            .insert(thumb_id, non_empty_tape);
        if let Some(span) = skipped_bundle
            .manifest
            .sessions
            .iter_mut()
            .find(|s| s.instance_id == thumb_id)
        {
            span.event_count = 0;
            span.first_event_index = 0;
            span.last_event_index = 0;
        }
        skipped_bundle
            .global_event_index
            .retain(|e| e.session_instance_id != thumb_id);
        let skipped_bytes = skipped_bundle.to_bytes(1).unwrap();
        assert!(
            verify_environment(&skipped_bytes).await.is_err(),
            "verify_environment MUST reject skipped required role (non-empty checkpoint)"
        );
    }

    // 8. Non-canonical or overflow U64String -> REJECTED!
    for bad in [
        "",
        "00",
        "01",
        "+1",
        "-1",
        " 1",
        "1 ",
        "1e5",
        "1.0",
        "18446744073709551616",
        "9999999999999999999999999",
    ] {
        assert!(verify_u64_string_wire(bad).is_err(), "must reject `{bad}`");
        let mut bad_corr = base_corr.clone();
        bad_corr["change_head"] = json!(bad);
        assert!(
            correlate_strict(
                &bad_corr.to_string(),
                &base_report.to_string(),
                Some(&valid_bytes),
                None,
            )
            .is_err()
        );
    }
    let mut num_corr = base_corr.clone();
    num_corr["change_head"] = json!(42);
    assert!(
        correlate_strict(
            &num_corr.to_string(),
            &base_report.to_string(),
            Some(&valid_bytes),
            None,
        )
        .is_err(),
        "must reject raw numeric JSON where U64String is required"
    );

    // 9. Revoked recording export AND production (non-`ui-smoke-`) workspace recording -> REJECTED!
    let dir = tempfile::tempdir().unwrap();
    // Production workspace rejected even if seeded with works!
    let prod_lib = TroveLibrary::initialize_local(
        dir.path().join("prod-ws").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let prod_app = TroveUiApp::from_library(prod_lib.clone(), "local".into(), None).unwrap();
    let prod_coord = prod_app.open_coordinator(None, None).await.unwrap();
    let prod_err = prod_coord.start_ui_smoke_recording().await.unwrap_err();
    assert!(
        matches!(prod_err, UiFfiError::PermissionDenied { .. }),
        "production workspace recording must fail with PermissionDenied, got {prod_err:?}"
    );
    assert!(prod_coord.close().await.clean);
    assert!(prod_app.close().await.clean);
    assert_eq!(prod_lib.close().await.first_error, None);

    // Revoked recording export fails closed!
    let rev_root = dir.path().join("rev-ws").display().to_string();
    TroveLibrary::seed_ui_smoke_native_scenario(
        rev_root.clone(),
        "ui-smoke-rev".into(),
        "search_and_rate",
    )
    .await
    .unwrap();
    let rev_lib =
        TroveLibrary::open_existing(rev_root, "ui-smoke-rev".into(), LibraryLocation::Local)
            .await
            .unwrap();
    let rev_app = TroveUiApp::from_library(rev_lib.clone(), "local".into(), None).unwrap();
    let rev_coord = rev_app.open_coordinator(None, None).await.unwrap();
    // Exporting before start fails
    assert!(rev_coord.finish_ui_smoke_recording().await.is_err());
    // Start, export once (which auto-revokes), second export fails closed!
    rev_coord.start_ui_smoke_recording().await.unwrap();
    let _ = rev_coord.finish_ui_smoke_recording().await.unwrap();
    assert!(
        rev_coord.finish_ui_smoke_recording().await.is_err(),
        "post-revocation export must fail closed"
    );
    // Start again, close (which revokes), export fails closed!
    rev_coord.start_ui_smoke_recording().await.unwrap();
    assert!(rev_coord.close().await.clean);
    assert!(rev_coord.finish_ui_smoke_recording().await.is_err());
    assert!(rev_app.close().await.clean);
    assert_eq!(rev_lib.close().await.first_error, None);

    // P1-14: Fraudulent `verified: true` paired with `skipped` MUST be rejected!
    let fraudulent_skipped = json!({
        "sessions": [
            {"kind": "connection", "result": {"verified": true, "events": 1}},
            {"kind": "workspace", "result": {"verified": true, "events": 1}},
            {"kind": "action_center", "result": {"verified": true, "events": 1}},
            {"kind": "thumbnails", "result": {"verified": true, "events": 0, "skipped": "unsupported"}},
            {"kind": "view", "result": {"verified": true, "events": 1}},
        ]
    });
    assert!(
        verify_environment_report(
            &fraudulent_skipped.to_string(),
            SmokeScenario::SearchAndRate.required_roles(2),
        )
        .is_err(),
        "P1-14: environment report with `verified: true` + `skipped` MUST be rejected"
    );
}
