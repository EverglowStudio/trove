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
use trove_ffi::{TroveLibrary, TroveUiApp, UiDispatchDecision, UiSnapshotEnvelope, UiTaskRef};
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
/// emit canonical ordered `UiSnapshotEnvelope` frames (`instance_id`, `sequence`, `revision`,
/// `view_revision`, `pending_revision`, `event_cursor`, `json`), and `dispatch_workspace_json`
/// returns ONLY a pure `UiDispatchDecision` (never embeds a renderable snapshot).
#[tokio::test]
async fn repro1a_coordinator_streams_require_ordered_envelope_and_pure_dispatch_decision() {
    let host = LocalHost::open("ws-repro-1a").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile panes");

    let mut ws_stream = coord.workspace_states_json();
    let first_stream_item = tokio::time::timeout(Duration::from_secs(5), ws_stream.next())
        .await
        .expect("workspace stream timeout")
        .expect("workspace stream item")
        .expect("workspace stream ok");
    drop(ws_stream);

    let mut initial_ws_val: Value =
        serde_json::from_str(&coord.workspace_snapshot_json().expect("ws snapshot"))
            .expect("parse workspace projection");
    initial_ws_val
        .as_object_mut()
        .expect("workspace object")
        .remove("pending_work");
    let initial_ws: WorkspaceSnapshot =
        serde_json::from_value(initial_ws_val).expect("parse workspace snapshot");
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

/// Repro 1B (trove-ffi): Pure-pending out-of-commit updates (two-phase receipt acknowledgement
/// on coordinator thumbnails and out-of-commit host work claims on `TroveUiSubscriptions`)
/// MUST advance `pending_revision` and publish an ordered `UiSnapshotEnvelope` frame on the
/// unified stream without requiring a Store commit.
#[tokio::test]
async fn repro1b_pure_pending_out_of_commit_update_must_publish_on_unified_stream() {
    use trove_ui::{
        ThumbnailDerivationKind, ThumbnailIntent, ThumbnailKey, ThumbnailPixelTier, ThumbnailReply,
        ThumbnailRequest,
    };

    let host = LocalHost::open("ws-repro-1b").await;

    // Part 1: Coordinator `thumbnails_states_json()` publishes an out-of-commit ordered frame
    // when two-phase `acknowledge_thumbnail_batch` retires a `ReleaseLease` receipt.
    let coord = host
        .app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile panes");

    let mut thumb_stream = coord.thumbnails_states_json();
    let first_raw = tokio::time::timeout(Duration::from_secs(5), thumb_stream.next())
        .await
        .expect("initial thumb frame timeout")
        .expect("initial thumb frame")
        .expect("initial thumb ok");
    let first_env: UiSnapshotEnvelope =
        serde_json::from_str(&first_raw).expect("parse initial thumb envelope");

    let key = ThumbnailKey {
        file_hash: "a".repeat(64),
        derivation_kind: ThumbnailDerivationKind::VideoPoster,
        pixel_tier: ThumbnailPixelTier::Medium,
    };
    coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::SetPaneViewport {
                pane_id: "pane-1".into(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: key.clone(),
                    file_id: "file-1".into(),
                    expected_size: 1024,
                }],
                prefetch: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .expect("enqueue decode");
    let decode_pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let decode_item = &decode_pending.as_array().unwrap()[0];
    let decode_task = UiTaskRef {
        instance_id: decode_item["instance_id"].as_str().unwrap().into(),
        session_id: decode_item["session_id"].as_str().unwrap().into(),
        generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
            decode_item["generation"].as_str().unwrap(),
        )
        .unwrap(),
        task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
            decode_item["task_id"].as_str().unwrap(),
        )
        .unwrap(),
    };
    coord
        .complete_thumbnail_work_json(
            decode_task,
            serde_json::to_string(&ThumbnailReply::Decoded {
                generation: 1,
                key: key.clone(),
                lease_id: "lease-repro-1b".into(),
                decoded_bytes: 512,
                cache_bytes: 512,
            })
            .unwrap(),
        )
        .await
        .expect("complete decode");

    // Clear viewport to trigger a two-phase `ReleaseLease` directive.
    coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::RemovePaneViewport {
                pane_id: "pane-1".into(),
            })
            .unwrap(),
        )
        .await
        .expect("remove viewport");
    let release_pending: Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let release_item = release_pending
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["work"]["kind"] == "release_lease")
        .expect("release_lease pending directive");
    let release_task = UiTaskRef {
        instance_id: release_item["instance_id"].as_str().unwrap().into(),
        session_id: release_item["session_id"].as_str().unwrap().into(),
        generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
            release_item["generation"].as_str().unwrap(),
        )
        .unwrap(),
        task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
            release_item["task_id"].as_str().unwrap(),
        )
        .unwrap(),
    };

    // Complete `ReleaseLease` (two-phase: remains unacknowledged until `acknowledge_thumbnail_batch`).
    coord
        .complete_thumbnail_work_json(
            release_task.clone(),
            serde_json::to_string(&ThumbnailReply::LeaseReleased {
                lease_id: "lease-repro-1b".into(),
            })
            .unwrap(),
        )
        .await
        .expect("complete release_lease");

    // Drain stream frames through the commit for `LeaseReleased`.
    let pre_ack_env = loop {
        let raw = tokio::time::timeout(Duration::from_secs(5), thumb_stream.next())
            .await
            .expect("pre-ack frame timeout")
            .expect("pre-ack frame")
            .expect("pre-ack ok");
        let env: UiSnapshotEnvelope = serde_json::from_str(&raw).unwrap();
        let snap: Value = serde_json::from_str(&env.json).unwrap();
        if snap["pending_work"].as_array().is_some_and(Vec::is_empty) {
            break env;
        }
    };
    assert_eq!(pre_ack_env.instance_id, first_env.instance_id);

    // Pure-pending out-of-commit mutation: `acknowledge_thumbnail_batch` performs NO Store commit,
    // yet MUST publish a fresh ordered frame with incremented `revision` and `pending_revision`.
    let acked = coord
        .acknowledge_thumbnail_batch(vec![release_task])
        .expect("acknowledge_thumbnail_batch");
    assert_eq!(acked, 1);

    let post_ack_raw = tokio::time::timeout(Duration::from_secs(2), thumb_stream.next())
        .await
        .expect("pure-pending ack must publish on thumbnails_states_json")
        .expect("stream still open")
        .expect("stream ok");
    let post_ack_env: UiSnapshotEnvelope = serde_json::from_str(&post_ack_raw).unwrap();
    assert_eq!(post_ack_env.instance_id, pre_ack_env.instance_id);
    assert_eq!(post_ack_env.sequence, pre_ack_env.sequence);
    assert_eq!(post_ack_env.view_revision, pre_ack_env.view_revision);
    assert!(post_ack_env.revision > pre_ack_env.revision);
    assert!(post_ack_env.pending_revision > pre_ack_env.pending_revision);
    drop(thumb_stream);
    assert!(coord.close().await.clean);

    // Part 2: Redacted `TroveUiPortableManagement` publishes out-of-commit claim on unified stream.
    host.app
        .set_management_authorization(true, false, Some("node-repro".into()))
        .await
        .expect("authorize local management");
    let mgmt = host
        .app
        .open_portable_management(Some("node-repro".into()))
        .expect("open_portable_management");
    let mut sub_states = mgmt.states_json();
    let _ = tokio::time::timeout(Duration::from_secs(5), sub_states.next())
        .await
        .expect("initial mgmt timeout")
        .expect("initial mgmt item")
        .expect("initial mgmt ok");
    let _ = mgmt
        .dispatch_subscriptions_json(
            serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
        )
        .await
        .expect("dispatch LoadProviderGroups");
    let before_claim_raw = tokio::time::timeout(Duration::from_secs(5), sub_states.next())
        .await
        .expect("post-dispatch mgmt timeout")
        .expect("post-dispatch mgmt item")
        .expect("post-dispatch mgmt ok");
    let before_claim: UiSnapshotEnvelope = serde_json::from_str(&before_claim_raw).unwrap();
    let claimed_raw = mgmt
        .claim_ready_json("subscriptions".into())
        .expect("claim_ready_json");
    let claimed: Value = serde_json::from_str(&claimed_raw).unwrap();
    assert!(!claimed.as_array().unwrap().is_empty());
    let after_claim_raw = tokio::time::timeout(Duration::from_secs(2), sub_states.next())
        .await
        .expect("pure-pending claim must publish on unified states_json()")
        .expect("mgmt stream open")
        .expect("mgmt stream ok");
    let after_claim: UiSnapshotEnvelope = serde_json::from_str(&after_claim_raw).unwrap();
    assert_eq!(after_claim.sequence, before_claim.sequence);
    assert!(after_claim.revision > before_claim.revision);
    assert!(after_claim.pending_revision > before_claim.pending_revision);
    drop(sub_states);
    let _ = mgmt.close().await;
    host.close().await;
}

/// Repro 1B (portable management): `TroveUiPortableManagement` publishes out-of-commit
/// pure-pending updates on its unified ordered `UiSnapshotEnvelope` stream.
#[tokio::test]
async fn repro1b_portable_management_pure_pending_out_of_commit_update() {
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
        .or_else(|| {
            before_meta["revision"]
                .as_str()
                .and_then(|s| s.parse().ok())
        })
        .expect("pending_meta revision before claim");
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
        .or_else(|| after_meta["revision"].as_str().and_then(|s| s.parse().ok()))
        .expect("pending_meta revision after claim");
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

/// Repro 2 (trove-ffi): The coordinator's workspace driver uses real `Delivery::Host` and
/// NEVER auto-completes `WorkspaceWork::OpenMediaInPane`, `ApplyAudioState`,
/// `DrainTabResources`, or `DrainAllSessions` with fabricated replies.
#[tokio::test]
async fn repro2_coordinator_workspace_driver_must_not_fabricate_open_media_or_drain_completion() {
    let host = LocalHost::open("ws-repro-2").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile panes");

    let parse_ws_snapshot = |raw: &str| -> WorkspaceSnapshot {
        let mut val: Value = serde_json::from_str(raw).expect("parse ws json");
        val.as_object_mut()
            .expect("workspace object")
            .remove("pending_work");
        serde_json::from_value(val).expect("parse WorkspaceSnapshot")
    };
    let initial_ws = parse_ws_snapshot(&coord.workspace_snapshot_json().expect("ws snapshot"));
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

    let ws_after_open_raw = coord
        .workspace_snapshot_json()
        .expect("ws snapshot after open");
    let ws_after_open_val: Value =
        serde_json::from_str(&ws_after_open_raw).expect("parse ws json after open");
    let ws_after_open = parse_ws_snapshot(&ws_after_open_raw);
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

/// Repro 3 (trove-ffi): Lossless `u64` (`> 2^53`) wire encoding (`U64String`) across
/// `ViewSnapshot`, `MediaStageSnapshot`, 4-tuple `UiTaskRef`, `UiSnapshotEnvelope`,
/// `UiDispatchDecision`, and `rows.rs` manual JSON serialization — plus strict rejection
/// of non-canonical, out-of-range, or numeric wire inputs (delivery plan §2.1).
#[tokio::test]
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
            media_source: None,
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
        if view_json["generation"] != Value::String(expected.clone()) {
            failures.push(format!(
                "ViewSnapshot.generation ({label}): expected JSON string \"{expected}\", got {}",
                view_json["generation"]
            ));
        }
        let view_rt: ViewSnapshot =
            serde_json::from_value(view_json).expect("round-trip ViewSnapshot");
        assert_eq!(view_rt.generation, value);
        assert_eq!(view_rt.revision, value);
        assert_eq!(view_rt.read_version.as_ref().unwrap().change_head, value);

        // 2) `MediaStageSnapshot` (`media_generation`, `active_media_generation`,
        //    `explicit_seek_epoch`, `last_rendered_frame_generation`)
        let stage_snap = MediaStageSnapshot {
            pane_id: "media-u64".into(),
            open_id: "test-open".into(),
            media_generation: value,
            active_media_generation: Some(value),
            current_target: None,
            next_image: None,
            previous_image: None,
            needs_sequence: false,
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
        assert_eq!(stage_rt.active_media_generation, Some(value));
        assert_eq!(stage_rt.explicit_seek_epoch, value);
        assert_eq!(stage_rt.last_rendered_frame_generation, Some(value));

        // 3) 4-tuple `UiTaskRef` (`instance_id`, `session_id`, `generation`, `task_id`)
        let task_ref = UiTaskRef {
            instance_id: "inst-u64".into(),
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
        if task_json["generation"] != Value::String(expected.clone()) {
            failures.push(format!(
                "UiTaskRef.generation ({label}): expected JSON string \"{expected}\", got {}",
                task_json["generation"]
            ));
        }
        let task_rt: UiTaskRef = serde_json::from_value(task_json).expect("round-trip UiTaskRef");
        assert_eq!(task_rt, task_ref);

        // 4) `UiSnapshotEnvelope` & `UiDispatchDecision`
        let envelope = UiSnapshotEnvelope {
            instance_id: "inst-u64".into(),
            decision_json: None,
            sequence: value,
            revision: value,
            view_revision: value,
            pending_revision: value,
            event_cursor: value,
            generation: value,
            json: "{}".into(),
        };
        let env_json = serde_json::to_value(&envelope).expect("serialize UiSnapshotEnvelope");
        for field in [
            "sequence",
            "revision",
            "view_revision",
            "pending_revision",
            "event_cursor",
            "generation",
        ] {
            if env_json[field] != Value::String(expected.clone()) {
                failures.push(format!(
                    "UiSnapshotEnvelope.{field} ({label}): expected JSON string \"{expected}\", got {}",
                    env_json[field]
                ));
            }
        }
        assert!(env_json.get("decision_json").is_none());
        let env_rt: UiSnapshotEnvelope =
            serde_json::from_value(env_json).expect("round-trip UiSnapshotEnvelope");
        assert_eq!(env_rt, envelope);

        let decision = UiDispatchDecision {
            admission: "applied".into(),
            instance_id: "inst-u64".into(),
            sequence: value,
            revision: value,
            view_revision: value,
            pending_revision: value,
            event_cursor: value,
            facts_json: vec!["{\"kind\":\"noop\"}".into()],
        };
        let dec_json = serde_json::to_value(&decision).expect("serialize UiDispatchDecision");
        for field in [
            "sequence",
            "revision",
            "view_revision",
            "pending_revision",
            "event_cursor",
        ] {
            if dec_json[field] != Value::String(expected.clone()) {
                failures.push(format!(
                    "UiDispatchDecision.{field} ({label}): expected JSON string \"{expected}\", got {}",
                    dec_json[field]
                ));
            }
        }
        let dec_rt: UiDispatchDecision =
            serde_json::from_value(dec_json).expect("round-trip UiDispatchDecision");
        assert_eq!(dec_rt, decision);
    }

    // 5) Reject non-canonical, overflow, float, and numeric wire inputs on UiTaskRef / Envelope.
    for bad in [
        Value::String("01".into()),
        Value::String("-1".into()),
        Value::String("+1".into()),
        Value::String("18446744073709551616".into()),
        Value::String("1e5".into()),
        Value::String(" 1 ".into()),
        Value::String("1.0".into()),
        serde_json::json!(1),
        serde_json::json!(1.5),
    ] {
        let bad_task = serde_json::json!({
            "instance_id": "inst-u64",
            "session_id": "sess-u64",
            "generation": "1",
            "task_id": bad,
        });
        assert!(
            serde_json::from_value::<UiTaskRef>(bad_task.clone()).is_err(),
            "UiTaskRef must reject invalid wire task_id: {bad_task}"
        );
        let bad_env = serde_json::json!({
            "instance_id": "inst-u64",
            "sequence": bad,
            "revision": "1",
            "view_revision": "1",
            "pending_revision": "0",
            "event_cursor": "0",
            "generation": "1",
            "json": "{}",
        });
        assert!(
            serde_json::from_value::<UiSnapshotEnvelope>(bad_env.clone()).is_err(),
            "UiSnapshotEnvelope must reject invalid wire sequence: {bad_env}"
        );
    }

    // 6) Live `rows.rs` manual JSON output (`serialize_view_header_json` via `view_row_updates`)
    let host = LocalHost::open("ws-repro-3").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .await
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
    if let Some(rv) = rows_header.get("read_version")
        && !rv.is_null()
        && !rv["change_head"].is_string()
    {
        failures.push(format!(
            "rows.rs UiRowFrame.snapshot.json `read_version.change_head`: expected canonical decimal string, got {}",
            rv["change_head"]
        ));
    }

    assert!(
        failures.is_empty(),
        "target lossless U64String wire contract violated ({} issues):\n- {}",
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
    let app =
        TroveUiApp::from_library(library.clone(), "local".into(), None).expect("open TroveUiApp");
    let handle = app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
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

    assert!(
        handle.close().await.clean,
        "coordinator close must be clean"
    );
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
async fn repro6b_single_root_coordinator_rejects_second_live_root_for_same_app() {
    let host = LocalHost::open("ws-repro-6b").await;
    let root1 = host
        .app
        .open_coordinator(None, None)
        .await
        .expect("open first coordinator root");
    let second = host.app.open_coordinator(None, None).await;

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

/// P1-05: Rust coordinator has exclusive settlement authority for `DrainTabResources`
/// and `DrainAllSessions`. Host calls to `complete_workspace_work_json` (or two-phase)
/// attempting to settle `TabDrained` or `AllSessionsDrained` MUST fail closed!
#[tokio::test]
async fn p1_05_host_cannot_settle_coordinator_owned_drain_tab_or_drain_all_sessions() {
    use trove_ffi::UiTaskRef;
    use trove_ui::{WorkspaceIntent, WorkspaceReply};

    let host = LocalHost::open("ws-p1-05").await;
    let coord = host
        .app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    coord.reconcile_panes_json().await.expect("reconcile");

    // Add a second tab, then close it so `WorkspaceWork::DrainTabResources` is pending.
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::AddViewTab {
                tab_id: "tab-p1-05".into(),
                view_id: "recent_imports".into(),
                title: "Close Me".into(),
                layout: None,
                select: true,
            })
            .unwrap(),
        )
        .await
        .expect("AddViewTab");
    coord.reconcile_panes_json().await.expect("reconcile add");
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::CloseTab {
                tab_id: "tab-p1-05".into(),
            })
            .unwrap(),
        )
        .await
        .expect("CloseTab");

    let pending: Vec<Value> =
        serde_json::from_str(&coord.workspace_pending_work_json().unwrap()).unwrap();
    let drain_item = pending
        .iter()
        .find(|w| w["work"]["kind"].as_str() == Some("drain_tab_resources"))
        .expect("expected pending drain_tab_resources work");
    let drain_task = UiTaskRef {
        instance_id: drain_item["instance_id"].as_str().unwrap().to_owned(),
        session_id: drain_item["session_id"].as_str().unwrap().to_owned(),
        generation: trove_ui::u64_decimal_serde::parse_canonical_u64(
            drain_item["generation"].as_str().unwrap(),
        )
        .unwrap(),
        task_id: trove_ui::u64_decimal_serde::parse_canonical_u64(
            drain_item["task_id"].as_str().unwrap(),
        )
        .unwrap(),
    };

    // 1. Host attempting to settle `TabDrained` MUST fail with PermissionDenied!
    let tab_err = coord
        .complete_workspace_work_json(
            drain_task.clone(),
            serde_json::to_string(&WorkspaceReply::TabDrained {
                tab_id: "tab-p1-05".into(),
            })
            .unwrap(),
        )
        .await
        .expect_err("host MUST NOT settle TabDrained");
    assert!(matches!(
        tab_err,
        trove_ffi::UiFfiError::PermissionDenied { .. }
    ));

    // 2. Host attempting to settle `AllSessionsDrained` MUST fail with PermissionDenied!
    let all_err = coord
        .complete_workspace_work_json(
            drain_task.clone(),
            serde_json::to_string(&WorkspaceReply::AllSessionsDrained).unwrap(),
        )
        .await
        .expect_err("host MUST NOT settle AllSessionsDrained");
    assert!(matches!(
        all_err,
        trove_ffi::UiFfiError::PermissionDenied { .. }
    ));

    // 3. Two-phase host endpoint MUST ALSO reject `TabDrained` and `AllSessionsDrained`!
    let two_phase_err = coord
        .complete_workspace_work_two_phase_json(
            drain_task,
            serde_json::to_string(&WorkspaceReply::TabDrained {
                tab_id: "tab-p1-05".into(),
            })
            .unwrap(),
        )
        .await
        .expect_err("host two-phase MUST NOT settle TabDrained");
    assert!(matches!(
        two_phase_err,
        trove_ffi::UiFfiError::PermissionDenied { .. }
    ));

    // Internal coordinator reconcile cleanly settles the tab drain!
    coord
        .reconcile_panes_json()
        .await
        .expect("internal coordinator settles tab drain");
    assert!(coord.close().await.clean);
    host.close().await;
}
