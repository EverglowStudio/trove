//! W0B baseline reproduction tests for `trove-ffi` coordinator, wire codec,
//! single-root ownership, and `RSB1` smoke recording convergence.
//!
//! Every test asserts the TARGET (post-Wave 1) invariant and is marked `#[ignore]`
//! until Wave 1 lands so default `cargo test --workspace` stays green while
//! `cargo test --locked -p trove-ffi --features ui-smoke --test convergence_repro -- --ignored`
//! proves each real baseline defect reproduces deterministically.

#![cfg(unix)]

use futures::StreamExt;
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use trove_core::library::{
    ItemReadVersion,
    views::{ViewLayout, ViewSourceKind},
};
use trove_ffi::{TroveLibrary, TroveUiApp, UiTaskRef};
use trove_ui::{
    ListColumnsLayoutSnapshot, MediaItemKind, MediaPaneBinding, MediaStageClosePhase,
    MediaStageSnapshot, PaneKind, PlaybackIntent, PlaybackState, SearchReadinessPhase,
    SearchUiState, SubscriptionOpsIntent, ViewCapabilities, ViewPhase, ViewSnapshot,
    WorkspaceIntent, WorkspaceSnapshot,
};

struct LocalHost {
    app: Arc<TroveUiApp>,
    library: Arc<TroveLibrary>,
    _dir: tempfile::TempDir,
}

impl LocalHost {
    async fn open(workspace_id: &str) -> Self {
        let dir = tempfile::tempdir().expect("create tempdir");
        let root = dir.path().join("lib").display().to_string();
        let library = TroveLibrary::initialize_local(root, workspace_id.to_owned())
            .await
            .expect("initialize local library");
        let app = TroveUiApp::from_library(library.clone(), "node-repro".into(), None)
            .expect("create TroveUiApp");
        Self {
            app,
            library,
            _dir: dir,
        }
    }

    async fn close(self) {
        let _ = self.app.close().await;
        let report = self.library.close().await;
        assert!(
            report.first_error.is_none(),
            "library close failed: {:?}",
            report.first_error
        );
    }
}

/// Repro 1A (trove-ffi): Coordinator `workspace_states_json` / `media_stage_states_json`
/// currently emit raw snapshot JSON without an authoritative ordered `UiSnapshotEnvelope`
/// (`instance_id`, `sequence`, `revision`, `view_revision`, `pending_revision`, `event_cursor`),
/// and `dispatch_workspace_json` returns a renderable snapshot directly instead of a pure
/// `UiDispatchDecision`.
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro1a_coordinator_streams_require_ordered_envelope_and_pure_dispatch_decision() {
    let host = LocalHost::open("ws-repro-1a").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile panes");

    let mut ws_stream = coord.workspace_states_json();
    let first_stream_item = tokio::time::timeout(Duration::from_secs(5), ws_stream.next())
        .await
        .expect("workspace stream timeout")
        .expect("workspace stream item")
        .expect("workspace stream ok");
    drop(ws_stream);

    let initial_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().expect("ws snapshot"))
            .expect("parse workspace snapshot");
    let dispatch_return = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::SelectTab {
                tab_id: initial_ws.active_tab_id.clone(),
            })
            .expect("serialize select_tab"),
        )
        .await
        .expect("dispatch workspace intent");

    let _ = coord.close().await;
    host.close().await;

    let stream_val: Value =
        serde_json::from_str(&first_stream_item).expect("parse stream payload JSON");
    let dispatch_val: Value =
        serde_json::from_str(&dispatch_return).expect("parse dispatch return JSON");

    let mut violations = Vec::new();
    for field in [
        "instance_id",
        "sequence",
        "revision",
        "view_revision",
        "pending_revision",
        "event_cursor",
        "json",
    ] {
        if stream_val.get(field).is_none() {
            violations.push(format!(
                "workspace_states_json frame missing authoritative UiSnapshotEnvelope field `{field}`"
            ));
        }
    }
    for field in [
        "admission",
        "instance_id",
        "sequence",
        "view_revision",
        "pending_revision",
    ] {
        if dispatch_val.get(field).is_none() {
            violations.push(format!(
                "dispatch_workspace_json return missing pure UiDispatchDecision field `{field}`"
            ));
        }
    }
    if dispatch_val.get("tabs").is_some() {
        violations.push(
            "dispatch_workspace_json returned renderable WorkspaceSnapshot (`tabs` present) \
             instead of pure UiDispatchDecision"
                .into(),
        );
    }

    assert!(
        violations.is_empty(),
        "target ordered-publisher contract violated ({} issues):\n- {}",
        violations.len(),
        violations.join("\n- ")
    );
}

/// Repro 1B (trove-ffi): Pure-pending out-of-commit updates (such as claiming queued host work
/// without a Store commit) advance `pending_meta().revision`, yet the unified `states_json()`
/// stream does NOT publish an ordered frame with the incremented `pending_revision`.
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro1b_pure_pending_out_of_commit_update_must_publish_on_unified_stream() {
    let host = LocalHost::open("ws-repro-1b").await;
    host.app
        .set_management_authorization(true, false, Some("node-repro".into()))
        .await
        .expect("authorize local management");
    let mgmt = host
        .app
        .open_portable_management(Some("node-repro".into()))
        .expect("open portable management");

    let mut states = mgmt.states_json();
    // Consume initial snapshot.
    let _initial = tokio::time::timeout(Duration::from_secs(5), states.next())
        .await
        .expect("initial states timeout")
        .expect("initial state item")
        .expect("initial state ok");

    // Dispatch a store-committing intent that enqueues host work (`LoadProviderGroups`).
    mgmt.dispatch_subscriptions_json(
        serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups)
            .expect("serialize load_provider_groups"),
    )
    .await
    .expect("dispatch subscriptions load_provider_groups");

    // Drain the store-commit state update.
    let _after_refresh = tokio::time::timeout(Duration::from_secs(5), states.next())
        .await
        .expect("post-refresh state timeout")
        .expect("post-refresh state item")
        .expect("post-refresh state ok");

    let before_meta: Value = serde_json::from_str(
        &mgmt
            .pending_meta_json("subscriptions".into())
            .expect("pending_meta before claim"),
    )
    .expect("parse pending_meta before claim");
    let before_pending_rev = before_meta["revision"]
        .as_u64()
        .expect("numeric baseline pending_meta revision before claim");
    assert!(
        !before_meta["entries"]
            .as_array()
            .expect("entries array")
            .is_empty(),
        "expected queued subscription work before claim"
    );

    // Pure-pending out-of-commit mutation: `claim_ready_json` moves work from `Queued` -> `Claimed`
    // and bumps `pending_revision` WITHOUT performing a Store commit.
    let claimed_raw = mgmt
        .claim_ready_json("subscriptions".into())
        .expect("claim ready subscriptions work");
    let claimed: Value = serde_json::from_str(&claimed_raw).expect("parse claimed items");
    assert!(
        !claimed.as_array().expect("claimed array").is_empty(),
        "expected at least one claimed host task"
    );

    let after_meta: Value = serde_json::from_str(
        &mgmt
            .pending_meta_json("subscriptions".into())
            .expect("pending_meta after claim"),
    )
    .expect("parse pending_meta after claim");
    let after_pending_rev = after_meta["revision"]
        .as_u64()
        .expect("numeric baseline pending_meta revision after claim");
    assert!(
        after_pending_rev > before_pending_rev,
        "claim_ready_json must advance pending revision (before={before_pending_rev}, after={after_pending_rev})"
    );

    // Target behavior: unified `states_json()` MUST subscribe to `observe_pending()` and publish
    // a new ordered envelope reflecting `after_pending_rev` even without a Store commit.
    let pure_pending_frame = tokio::time::timeout(Duration::from_millis(250), states.next()).await;
    drop(states);

    let _ = mgmt.close().await;
    host.close().await;

    let frame_json = pure_pending_frame
        .expect(
            "target contract violated: pure-pending out-of-commit `claim_ready_json` advanced \
             pending_revision without emitting ANY frame on unified `states_json()`",
        )
        .expect("stream unexpectedly ended")
        .expect("stream item error");
    let frame_val: Value = serde_json::from_str(&frame_json).expect("parse frame JSON");
    assert_eq!(
        frame_val.get("pending_revision").and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
        }),
        Some(after_pending_rev),
        "unified stream frame must carry incremented pending_revision={after_pending_rev}, got: {frame_val}"
    );
}

/// Repro 2 (trove-ffi): The coordinator's workspace driver (`coordinator.rs:259-278`) currently
/// auto-completes `WorkspaceWork::OpenMediaInPane`, `ApplyAudioState`, `DrainTabResources`, and
/// `DrainAllSessions` inside Rust with fabricated `DirectiveCompleted` / `TabDrained` /
/// `AllSessionsDrained` replies without delivering host directives or actually draining child
/// media panes.
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro2_coordinator_workspace_driver_must_not_fabricate_open_media_or_drain_completion() {
    let host = LocalHost::open("ws-repro-2").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile panes");

    let initial_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().expect("ws snapshot"))
            .expect("parse workspace snapshot");
    let source_tab_id = initial_ws.active_tab_id.clone();
    let mut source_pane_ids = Vec::new();
    initial_ws.tabs[&source_tab_id]
        .root
        .collect_pane_ids(&mut source_pane_ids);
    let source_view_pane_id = source_pane_ids
        .into_iter()
        .next()
        .expect("initial view pane id");

    // 1) Dispatch `DoubleClickMedia` (video), which emits `CloneViewSession`, `OpenMediaInPane`,
    //    and `ApplyAudioState` in `WorkspaceSession`.
    let video_binding = MediaPaneBinding {
        title: "Sample Clip.mp4".into(),
        row_id: "row-video-1".into(),
        work_id: Some("work-video-1".into()),
        artifact_id: Some("art-video-1".into()),
        binding_id: Some("bind-video-1".into()),
        file_id: "file-video-1".into(),
        expected_hash: "0123456789abcdef".into(),
        expected_size: 4096,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: source_tab_id,
                pane_id: source_view_pane_id,
                media: video_binding,
            })
            .expect("serialize double_click_media"),
        )
        .await
        .expect("dispatch double_click_media");

    let ws_after_open_raw = coord.workspace_snapshot_json().expect("ws snapshot after open");
    let ws_after_open_val: Value =
        serde_json::from_str(&ws_after_open_raw).expect("parse ws json after open");
    let ws_after_open: WorkspaceSnapshot =
        serde_json::from_str(&ws_after_open_raw).expect("parse WorkspaceSnapshot after open");
    let split_tab_id = ws_after_open.active_tab_id.clone();

    let mut media_pane_id = None;
    ws_after_open.tabs[&split_tab_id]
        .root
        .for_each_pane(&mut |pane| {
            if matches!(pane.kind, PaneKind::Media(_)) {
                media_pane_id = Some(pane.pane_id.clone());
            }
        });
    let media_pane_id = media_pane_id.expect("split tab must contain a media pane");

    // Mount the spawned media pane inside the coordinator.
    coord
        .reconcile_panes_json()
        .await
        .expect("reconcile split media pane");

    let ws_open_pending_count = ws_after_open_val
        .get("pending_work")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let media_open_pending_raw = coord
        .media_stage_pending_work_json(media_pane_id.clone())
        .expect("media pending work after reconcile");
    let media_open_pending: Value =
        serde_json::from_str(&media_open_pending_raw).expect("parse media pending work");
    let media_open_pending_count = media_open_pending.as_array().map_or(0, Vec::len);

    // 2) Dispatch `CloseTab` for the split tab while the media pane is still active and has
    //    never been drained by the host. This emits `WorkspaceWork::DrainTabResources`.
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::CloseTab {
                tab_id: split_tab_id,
            })
            .expect("serialize close_tab"),
        )
        .await
        .expect("dispatch close_tab");

    let ws_after_close_val: Value = serde_json::from_str(
        &coord
            .workspace_snapshot_json()
            .expect("ws snapshot after close_tab"),
    )
    .expect("parse ws json after close_tab");
    let ws_close_pending_count = ws_after_close_val
        .get("pending_work")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);

    // Inspect whether the active media pane was actually told to close/drain or left untouched
    // because `coordinator.rs:259` fabricated `WorkspaceReply::TabDrained` immediately.
    let media_snap_after_close = coord
        .media_stage_snapshot_json(media_pane_id.clone())
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
    let media_still_idle = media_snap_after_close
        .as_ref()
        .and_then(|v| v.get("close_phase"))
        .and_then(|p| p.get("phase"))
        .and_then(Value::as_str)
        == Some("idle");
    let media_close_pending_count = coord
        .media_stage_pending_work_json(media_pane_id.clone())
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.as_array().map(Vec::len))
        .unwrap_or(0);

    let _ = coord.close().await;
    host.close().await;

    let mut violations = Vec::new();
    if ws_open_pending_count == 0 && media_open_pending_count == 0 {
        violations.push(format!(
            "DoubleClickMedia (`OpenMediaInPane` / `ApplyAudioState`) was fabricated inside Rust \
             with zero unsettled host work on both workspace (pending={ws_open_pending_count}) \
             and media pane `{media_pane_id}` (pending={media_open_pending_count})"
        ));
    }
    if ws_close_pending_count == 0 && media_still_idle && media_close_pending_count == 0 {
        violations.push(format!(
            "CloseTab (`DrainTabResources`) fabricated immediate `TabDrained` completion while \
             media pane `{media_pane_id}` remained untouched (ws_pending={ws_close_pending_count}, \
             media_still_idle={media_still_idle}, media_pending={media_close_pending_count})"
        ));
    }
    assert!(
        violations.is_empty(),
        "target workspace host-directive contract violated ({} issues):\n- {}",
        violations.len(),
        violations.join("\n- ")
    );
}

/// Repro 3 (trove-ffi): Lossless `u64` (`> 2^53`) wire encoding gap.
///
/// Target behavior (delivery plan §2.1):
/// - `change_head`, `revision`, `generation`, `media_generation`, `explicit_seek_epoch`, and
///   `task_id` across boundary values `2^53 - 1`, `2^53`, `2^53 + 1`, and `u64::MAX` MUST
///   serialize as canonical decimal JSON strings (`U64String`) — including in `rows.rs` manual
///   JSON serialization (`UiRowFrame.snapshot.json`) — and round-trip losslessly.
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro3_u64_wire_payloads_must_encode_canonical_decimal_strings_including_rows() {
    const BOUNDARY_U64S: [(&str, u64); 4] = [
        ("2^53 - 1", (1u64 << 53) - 1),
        ("2^53", 1u64 << 53),
        ("2^53 + 1", (1u64 << 53) + 1),
        ("u64::MAX", u64::MAX),
    ];

    let mut failures = Vec::new();

    for (label, value) in BOUNDARY_U64S {
        let expected = value.to_string();

        // 1) `ViewSnapshot` (`generation`, `revision`, `read_version.change_head`)
        let view_snap = ViewSnapshot {
            session_id: "vs-u64".into(),
            view_id: "recent_imports".into(),
            title: "Recent".into(),
            source_kind: ViewSourceKind::Works,
            generation: value,
            revision: value,
            read_version: Some(ItemReadVersion {
                epoch: "00000000-0000-7000-8000-000000000001".into(),
                change_head: value,
            }),
            definition_version: None,
            phase: ViewPhase::Ready,
            capabilities: ViewCapabilities {
                can_search: true,
                can_rate: true,
                can_edit_view: true,
                can_rerandomize: false,
                supported_layouts: vec![ViewLayout::List],
            },
            read_only_ceiling: false,
            layout: ViewLayout::List,
            path: Vec::new(),
            active_sort_field: None,
            active_sort_direction: None,
            sections: Vec::new(),
            rendered_groups: Vec::new(),
            rows: Vec::new(),
            selection: None,
            anchor: None,
            has_previous: false,
            has_next: false,
            resident_page_count: 0,
            total_rows: 0,
            pending_actions: Vec::new(),
            refresh_notice: None,
            search: SearchUiState {
                is_active: false,
                input_expanded: false,
                query_text: String::new(),
                readiness: SearchReadinessPhase::Ready,
                restore_context: None,
            },
            column_navigator: None,
            column_anchor_restore: None,
            list_columns: ListColumnsLayoutSnapshot {
                is_compact: false,
                show_sticky_header: true,
                available_width: 800.0,
                min_wide_width: 500.0,
                visible_columns: Vec::new(),
                overflow_to_inspector: Vec::new(),
            },
            resolved_media: None,
            media_error: None,
            last_refresh_error: None,
            batch_context: None,
            random_order_rules: Vec::new(),
        };
        let view_json = serde_json::to_value(&view_snap).expect("serialize ViewSnapshot");
        if view_json["read_version"]["change_head"] != Value::String(expected.clone()) {
            failures.push(format!(
                "ViewSnapshot.read_version.change_head ({label}): expected JSON string \"{expected}\", got {}",
                view_json["read_version"]["change_head"]
            ));
        }
        if view_json["revision"] != Value::String(expected.clone()) {
            failures.push(format!(
                "ViewSnapshot.revision ({label}): expected JSON string \"{expected}\", got {}",
                view_json["revision"]
            ));
        }
        let view_rt: ViewSnapshot =
            serde_json::from_value(view_json).expect("round-trip ViewSnapshot");
        assert_eq!(view_rt.revision, value);
        assert_eq!(view_rt.read_version.as_ref().unwrap().change_head, value);

        // 2) `MediaStageSnapshot` (`media_generation`, `explicit_seek_epoch`)
        let stage_snap = MediaStageSnapshot {
            pane_id: "media-u64".into(),
            media_generation: value,
            active_media_generation: Some(value),
            current_target: None,
            next_image: None,
            group_index: None,
            member_index: None,
            playback_state: PlaybackState::Paused,
            playback_intent: PlaybackIntent::Paused,
            position_ms: 0,
            target_position_ms: 0,
            restore_pending_position_ms: None,
            position_is_explicit: false,
            explicit_seek_epoch: value,
            first_frame_rendered: false,
            duration_ms: None,
            volume: 1.0,
            user_muted: false,
            audio_owner: true,
            effective_muted: false,
            last_rendered_frame_generation: Some(value),
            boundary_notice: None,
            has_prev_page: false,
            has_next_page: false,
            loading_boundary: false,
            boundary_request: None,
            close_phase: MediaStageClosePhase::Idle,
        };
        let stage_json = serde_json::to_value(&stage_snap).expect("serialize MediaStageSnapshot");
        if stage_json["media_generation"] != Value::String(expected.clone()) {
            failures.push(format!(
                "MediaStageSnapshot.media_generation ({label}): expected JSON string \"{expected}\", got {}",
                stage_json["media_generation"]
            ));
        }
        if stage_json["explicit_seek_epoch"] != Value::String(expected.clone()) {
            failures.push(format!(
                "MediaStageSnapshot.explicit_seek_epoch ({label}): expected JSON string \"{expected}\", got {}",
                stage_json["explicit_seek_epoch"]
            ));
        }
        let stage_rt: MediaStageSnapshot =
            serde_json::from_value(stage_json).expect("round-trip MediaStageSnapshot");
        assert_eq!(stage_rt.media_generation, value);
        assert_eq!(stage_rt.explicit_seek_epoch, value);

        // 3) `UiTaskRef` (`generation`, `task_id`)
        let task_ref = UiTaskRef {
            session_id: "sess-u64".into(),
            generation: value,
            task_id: value,
        };
        let task_json = serde_json::to_value(&task_ref).expect("serialize UiTaskRef");
        if task_json["task_id"] != Value::String(expected.clone()) {
            failures.push(format!(
                "UiTaskRef.task_id ({label}): expected JSON string \"{expected}\", got {}",
                task_json["task_id"]
            ));
        }
        let task_rt: UiTaskRef = serde_json::from_value(task_json).expect("round-trip UiTaskRef");
        assert_eq!(task_rt.task_id, value);
    }

    // 4) Live `rows.rs` manual JSON output (`serialize_view_header_json` via `view_row_updates`)
    let host = LocalHost::open("ws-repro-3").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile panes");
    let coord_snap: Value =
        serde_json::from_str(&coord.snapshot_json().expect("coord snapshot")).expect("parse snap");
    let view_pane_id = coord_snap["active_view_pane_ids"][0]
        .as_str()
        .expect("active view pane id")
        .to_owned();
    let mut row_stream = coord
        .view_row_updates(view_pane_id)
        .expect("open view_row_updates");
    let first_frame = tokio::time::timeout(Duration::from_secs(5), row_stream.next())
        .await
        .expect("row frame timeout")
        .expect("row frame item")
        .expect("row frame ok");
    drop(row_stream);
    let _ = coord.close().await;
    host.close().await;

    let rows_header: Value =
        serde_json::from_str(&first_frame.snapshot.json).expect("parse rows.rs header JSON");
    if !rows_header["generation"].is_string() {
        failures.push(format!(
            "rows.rs UiRowFrame.snapshot.json `generation`: expected canonical decimal string, got {}",
            rows_header["generation"]
        ));
    }
    if !rows_header["revision"].is_string() {
        failures.push(format!(
            "rows.rs UiRowFrame.snapshot.json `revision`: expected canonical decimal string, got {}",
            rows_header["revision"]
        ));
    }

    assert!(
        failures.is_empty(),
        "target lossless U64String wire contract violated ({} fields serialized as JSON numbers):\n- {}",
        failures.len(),
        failures.join("\n- ")
    );
}

/// Repro 4 (trove-ffi): Coordinator `RSB1` smoke recording (`smoke_recording.rs`) currently
/// produces `consistency == "M1Parallel"` and `unrecorded == ["thumbnails"]` without a
/// `"thumbnails"` session tape.
///
/// Target behavior (delivery plan §2.5):
/// - `trove_ui::smoke_replay::verify_bundle(&bytes)` MUST report `consistency == "M2CausalClosed"`,
///   `unrecorded == []`, and `"thumbnails"` present in `sessions`.
#[cfg(feature = "ui-smoke")]
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro4_coordinator_smoke_recording_must_be_m2_causal_closed_with_thumbnails() {
    use serde_json::json;
    use trove_ffi::{LibraryLocation, library::smoke::seed_native};

    const WS: &str = "ui-smoke-repro4";
    let dir = tempfile::tempdir().expect("create tempdir");
    let root = dir.path().join("fixture").display().to_string();
    seed_native(root.clone(), WS.into())
        .await
        .expect("seed isolated smoke fixture");

    let library = TroveLibrary::open_existing(root, WS.into(), LibraryLocation::Local)
        .await
        .expect("open seeded smoke fixture");
    let app = TroveUiApp::from_library(library.clone(), "local".into(), None)
        .expect("open TroveUiApp");
    let handle = app.open_coordinator(None, None).expect("open coordinator");
    handle
        .reconcile_panes_json()
        .await
        .expect("reconcile panes");

    handle
        .start_ui_smoke_recording()
        .await
        .expect("start coordinator smoke recording");
    let bytes = handle
        .finish_ui_smoke_recording()
        .await
        .expect("finish coordinator smoke recording");

    let replay_json =
        trove_ui::smoke_replay::verify_bundle(&bytes).expect("verify_bundle should parse RSB1");
    let report: Value = serde_json::from_str(&replay_json).expect("parse verify_bundle report");

    assert!(handle.close().await.clean, "coordinator close must be clean");
    assert!(app.close().await.clean, "app close must be clean");
    assert!(
        library.close().await.first_error.is_none(),
        "library close must succeed"
    );

    let has_thumbnails = report["sessions"]
        .as_array()
        .is_some_and(|sessions| sessions.iter().any(|s| s["kind"] == "thumbnails"));
    assert_eq!(
        report["consistency"],
        json!("M2CausalClosed"),
        "target contract violated: coordinator RSB1 smoke bundle downgraded to {:?} \
         (unrecorded={:?}, has_thumbnails={has_thumbnails})",
        report["consistency"],
        report["unrecorded"]
    );
    assert_eq!(
        report["unrecorded"],
        json!([]),
        "target contract violated: unrecorded sessions remain: {}",
        report["unrecorded"]
    );
    assert!(
        has_thumbnails,
        "target contract violated: `thumbnails` session tape missing from RSB1 manifest sessions"
    );
}

/// Repro 6B (trove-ffi): Factory-level single-root guard (`delivery-plan.md` §2.2).
///
/// Target behavior:
/// - Opening a second coordinator while one root is already active for the same workspace
///   instance MUST either return an error (conflict) or return the exact same active root
///   (`Arc::ptr_eq`), never spawn two independent `TroveUiCoordinatorHandle` roots.
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro6b_single_root_coordinator_rejects_second_live_root_for_same_app() {
    let host = LocalHost::open("ws-repro-6b").await;
    let root1 = host
        .app
        .open_coordinator(None, None)
        .expect("open first coordinator root");
    let second = host.app.open_coordinator(None, None);

    let spawned_distinct_second_root = match &second {
        Ok(root2) => !Arc::ptr_eq(&root1, root2),
        Err(_) => false,
    };

    if let Ok(root2) = second
        && !Arc::ptr_eq(&root1, &root2)
    {
        let _ = root2.close().await;
    }
    let _ = root1.close().await;
    host.close().await;

    assert!(
        !spawned_distinct_second_root,
        "target single-root invariant violated: TroveUiApp::open_coordinator allowed spawning a \
         second distinct live TroveUiCoordinatorHandle root while the first root was still active"
    );
}
