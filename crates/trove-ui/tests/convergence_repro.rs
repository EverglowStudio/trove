//! W0B baseline reproduction tests for `trove-ui` Rust state convergence.
//!
//! Every test asserts the TARGET (post-Wave 1) invariant and is marked `#[ignore]`
//! until Wave 1 lands so default `cargo test --workspace` stays green while
//! `cargo test --locked -p trove-ui --features flight-recording,ui-smoke --test convergence_repro -- --ignored`
//! proves each real baseline defect reproduces deterministically.

use std::sync::Arc;
use trove_ui::{
    DualClassCommandJournal, InMemoryJournalStoragePort, JOURNAL_NS_ORDINARY, OrdinaryJournalEntry,
};

/// Repro 6 (trove-ui): `OrdinaryJournalEntry` MUST NOT carry or accept `replay_intent`,
/// and unresolved journal entries after restart are reconciled strictly by original
/// `command_id` without re-dispatching a saved `replay_intent` (delivery plan §2.4).
#[tokio::test]
async fn repro6_ordinary_journal_must_not_accept_or_persist_replay_intent() {
    let payload_with_replay_intent = serde_json::json!({
        "command_id": "cmd-repro-replay-1",
        "workspace_id": "ws-repro",
        "category": "work_write",
        "action_key": "work.rate",
        "target_entity_id": "work-1",
        "frozen": {
            "target_entity_id": "work-1",
            "binding_id": null,
            "expected_version": null,
            "params": { "kind": "stars", "stars": 4 },
            "previous_rating100": null,
            "active_filter_may_exclude": false
        },
        "idempotent_reconcilable": true,
        "created_at_ms": 1_700_000_000_000u64,
        "status": "pending",
        "replay_intent": {
            "kind": "rate_work",
            "command_id": "cmd-repro-replay-1",
            "work_id": "work-1",
            "binding_id": null,
            "expected_version": null,
            "previous_rating100": null,
            "input": { "kind": "stars", "stars": 4 },
            "active_filter_may_exclude": false
        }
    });

    let parsed = serde_json::from_value::<OrdinaryJournalEntry>(payload_with_replay_intent);
    if let Ok(entry) = parsed {
        let storage = Arc::new(InMemoryJournalStoragePort::new());
        let journal = DualClassCommandJournal::new(storage.clone());
        journal
            .record_ordinary_pending(entry)
            .await
            .expect("baseline record_ordinary_pending");
        journal
            .mark_all_ordinary_unknown("ws-repro")
            .await
            .expect("baseline mark_all_ordinary_unknown");
        let persisted_raw = storage
            .snapshot()
            .get(&(JOURNAL_NS_ORDINARY.to_owned(), "ws-repro".to_owned()))
            .cloned()
            .unwrap_or_default();
        panic!(
            "target contract violated: OrdinaryJournalEntry must reject `replay_intent` and \
             never persist replay intents across restart, but baseline accepted it and persisted: \
             {persisted_raw}"
        );
    }
}

/// Repro 4 (trove-ui): `TroveUiCoordinator::enable_ui_smoke_recording()` records the
/// non-sensitive `thumbnails` engine with `RecordingPolicy::Replayable` (preserving strict
/// two-phase lease/eviction acknowledgement via `Engine::complete` vs `complete_and_acknowledge`)
/// so `export_bundle()` includes `"thumbnails"` and certifies `ConsistencyMode::M2CausalClosed`.
#[cfg(all(feature = "ui-smoke", not(target_arch = "wasm32")))]
#[tokio::test]
async fn repro4_coordinator_ui_smoke_recording_must_include_thumbnails_and_m2_closure() {
    use rust_state::{
        ActorError, Engine,
        recording::{TapeMeta, bundle::ConsistencyMode},
    };
    use std::num::NonZeroUsize;
    use trove_ui::{
        ActionCenter, ActionReply, ConnectionPhase, ConnectionReply, ConnectionSession,
        ResourceBudget, ThumbnailWindowSession, ThumbnailWork, TroveUiCoordinator, UiError,
        WorkspaceReply, WorkspaceSession, WorkspaceWork,
    };

    let cap = NonZeroUsize::new(64).unwrap();
    let conn = Arc::new(
        Engine::builder(ConnectionSession::new("node-repro", "ui-smoke-repro"))
            .events(cap)
            .start(|_, _, _| async {
                Ok::<ConnectionReply, _>(ConnectionReply::RouteFailed {
                    route_generation: 0,
                    phase: ConnectionPhase::Offline,
                    error: UiError::not_found("stub"),
                })
            })
            .expect("start connection engine"),
    );
    let ws = Arc::new(
        Engine::builder(WorkspaceSession::new("ui-smoke-repro"))
            .events(cap)
            .start(|_, work, _| async move {
                match work {
                    WorkspaceWork::PersistWorkspace { .. } => {
                        Ok::<WorkspaceReply, _>(WorkspaceReply::Persisted)
                    }
                    WorkspaceWork::DrainTabResources { tab_id, .. } => {
                        Ok(WorkspaceReply::TabDrained { tab_id })
                    }
                    WorkspaceWork::DrainAllSessions { .. } => {
                        Ok(WorkspaceReply::AllSessionsDrained)
                    }
                    WorkspaceWork::DebounceTimer { slot, .. } => {
                        Ok(WorkspaceReply::DebounceTimerFired { slot })
                    }
                    other => {
                        let (kind, target) = other.directive().expect("workspace directive");
                        Ok(WorkspaceReply::DirectiveCompleted {
                            kind,
                            target: target.to_owned(),
                            error: None,
                        })
                    }
                }
            })
            .expect("start workspace engine"),
    );
    let action = Arc::new(
        Engine::builder(ActionCenter::new())
            .events(cap)
            .start(|_, _, _| async {
                Ok::<ActionReply, _>(ActionReply::Failed {
                    command_id: String::new(),
                    error: UiError::not_found("stub"),
                })
            })
            .expect("start action center engine"),
    );
    let thumbs = Arc::new(
        Engine::builder(ThumbnailWindowSession::new(
            "coordinator",
            ResourceBudget::default(),
        ))
        .events(cap)
        .external(
            1,
            |work| {
                Some(match work {
                    ThumbnailWork::DecodeThumbnail { generation, .. } => *generation,
                    ThumbnailWork::ReleaseLease { .. } | ThumbnailWork::EvictCacheEntry { .. } => 1,
                })
            },
            cap,
        )
        .pending_log(cap)
        .reserve_host(ThumbnailWindowSession::handoff_slots)
        .reserve_followups(ThumbnailWindowSession::reply_slots, |_| 0)
        .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
        .expect("start non-sensitive replayable thumbnail engine"),
    );

    let coord = TroveUiCoordinator::start(conn, ws, action, thumbs).expect("start coordinator");
    coord
        .enable_ui_smoke_recording()
        .await
        .expect("enable ui smoke recording");
    let bundle = coord
        .export_bundle(TapeMeta::default())
        .await
        .expect("export smoke bundle");
    coord
        .revoke_flight_recording()
        .await
        .expect("revoke smoke recording");
    let _ = coord.close().await;

    let session_kinds: Vec<&str> = bundle
        .manifest
        .sessions
        .iter()
        .map(|s| s.kind.as_str())
        .collect();
    assert!(
        bundle.manifest.consistency == ConsistencyMode::M2CausalClosed
            && session_kinds.contains(&"thumbnails"),
        "target contract violated: coordinator smoke bundle must certify M2CausalClosed with \
         `thumbnails` recorded, but got consistency={:?}, sessions={session_kinds:?}",
        bundle.manifest.consistency
    );
}

/// P1-04: Failed media pane close timeout during `reconcile_panes` MUST be persisted so a
/// second `reconcile_panes` call (and final `close()` barrier) CANNOT falsely settle
/// `TabDrained` or `AllSessionsDrained`!
#[tokio::test]
async fn p1_04_failed_media_pane_retirement_persists_across_second_reconcile_and_close_barrier() {
    use rust_state::{ActorError, Engine};
    use std::num::NonZeroUsize;
    use trove_ui::{
        ActionCenter, ActionReply, ConnectionPhase, ConnectionReply, ConnectionSession,
        InspectorReply, InspectorSession, MediaItemKind, MediaOpenTarget, MediaPaneBinding,
        MediaStageReply, MediaStageSession, MediaStageWork, ResourceBudget, ThumbnailWindowSession,
        TroveUiCoordinator, UiError, ViewReply, ViewSession, WorkspaceIntent, WorkspaceReply,
        WorkspaceSession, WorkspaceWork,
    };

    let cap = NonZeroUsize::new(64).unwrap();
    let conn = Arc::new(
        Engine::builder(ConnectionSession::new("node-p1-04", "ws-p1-04"))
            .events(cap)
            .start(|_, _, _| async {
                Ok::<ConnectionReply, _>(ConnectionReply::RouteFailed {
                    route_generation: 0,
                    phase: ConnectionPhase::Offline,
                    error: UiError::not_found("stub"),
                })
            })
            .unwrap(),
    );
    // Real Delivery::Host for WorkspaceSession drain work (NO auto-fabrication!).
    let ws = Arc::new(
        Engine::builder(WorkspaceSession::new("ws-p1-04"))
            .events(cap)
            .external(
                1,
                |work| match work {
                    WorkspaceWork::PersistWorkspace { .. }
                    | WorkspaceWork::DebounceTimer { .. } => None,
                    _ => Some(1),
                },
                cap,
            )
            .reserve_host(WorkspaceSession::host_slots)
            .start(|_, work, _| async move {
                match work {
                    WorkspaceWork::PersistWorkspace { .. } => {
                        Ok::<WorkspaceReply, _>(WorkspaceReply::Persisted)
                    }
                    WorkspaceWork::DebounceTimer { slot, .. } => {
                        Ok(WorkspaceReply::DebounceTimerFired { slot })
                    }
                    _ => Err(ActorError::ExecutorStopped),
                }
            })
            .unwrap(),
    );
    let action = Arc::new(
        Engine::builder(ActionCenter::new())
            .events(cap)
            .start(|_, _, _| async {
                Ok::<ActionReply, _>(ActionReply::Failed {
                    command_id: String::new(),
                    error: UiError::not_found("stub"),
                })
            })
            .unwrap(),
    );
    let thumbs = Arc::new(
        Engine::builder(ThumbnailWindowSession::new(
            "p1-04",
            ResourceBudget::default(),
        ))
        .events(cap)
        .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
        .unwrap(),
    );
    let coord = TroveUiCoordinator::start(conn, Arc::clone(&ws), action, thumbs).unwrap();

    // Open a view tab and double-click a media item to spawn an unpinned split tab
    // containing a media pane whose host NEVER acknowledges 5-phase close!
    ws.dispatch(WorkspaceIntent::AddViewTab {
        tab_id: "tab-view-source".into(),
        view_id: "recent_imports".into(),
        title: "Recent".into(),
        layout: None,
        select: true,
    })
    .await
    .unwrap();
    let source_view_pane_id = {
        let snap = ws.snapshot().unwrap().view;
        let tab = snap.tabs.get("tab-view-source").unwrap();
        let mut found = None;
        tab.root.for_each_pane(&mut |p| {
            if p.is_view() {
                found = Some(p.pane_id.clone());
            }
        });
        found.expect("source view pane")
    };
    let target = MediaOpenTarget {
        session_id: "vs-1".into(),
        query_generation: 1,
        row_id: "row-v1".into(),
        title: "Stuck Video".into(),
        work_id: None,
        artifact_id: None,
        binding_id: None,
        file_id: "file-v1".into(),
        expected_hash: "a".repeat(64),
        expected_size: 4096,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    ws.dispatch(WorkspaceIntent::DoubleClickMedia {
        tab_id: "tab-view-source".into(),
        pane_id: source_view_pane_id,
        media: MediaPaneBinding::from(&target),
    })
    .await
    .unwrap();
    let media_tab_id = {
        let snap = ws.snapshot().unwrap().view;
        snap.tabs
            .iter()
            .find_map(|(tid, tab)| {
                let mut has_media = false;
                tab.root.for_each_pane(&mut |p| {
                    if p.is_media() {
                        has_media = true;
                    }
                });
                has_media.then(|| tid.clone())
            })
            .expect("media split tab spawned")
    };

    let default_spec = trove_core::library::views::presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "recent_imports")
        .unwrap()
        .spec;
    let spawn_view = {
        let spec = default_spec.clone();
        move |pid: &String, sid: &String, _ctx: &trove_ui::ViewPaneContext| {
            Engine::builder(ViewSession::new(sid.clone(), pid.clone(), spec.clone()))
                .events(cap)
                .start(|_, _, _| async {
                    Ok::<ViewReply, _>(ViewReply::Failed {
                        generation: 1,
                        direction: None,
                        error: UiError::not_found("stub"),
                    })
                })
                .map(Arc::new)
                .map_err(|_| UiError::new(trove_ui::UiErrorCode::Internal, "spawn view"))
        }
    };
    let spawn_media = |pid: &String| {
        Engine::builder(MediaStageSession::new(pid.clone()))
            .events(cap)
            .external(
                1,
                |work| match work {
                    MediaStageWork::RetireNativeMedia { generation, .. } => Some(*generation),
                    MediaStageWork::StopAudio {
                        media_generation, ..
                    } => Some(media_generation.unwrap_or(0)),
                    MediaStageWork::ReleaseSurfaces { .. }
                    | MediaStageWork::AwaitBackendClose { .. } => Some(0),
                    _ => None,
                },
                cap,
            )
            .reserve_host(|_, _| 3)
            .start(|_, work, _| async move {
                match work {
                    MediaStageWork::OpenMedia {
                        media_generation, ..
                    } => Ok(MediaStageReply::MediaOpened {
                        media_generation,
                        duration_ms: Some(10_000),
                    }),
                    MediaStageWork::DrainReads { .. } => {
                        Ok(MediaStageReply::ReadsDrained { error: None })
                    }
                    MediaStageWork::CloseRustReader { .. } => {
                        Ok(MediaStageReply::RustReaderClosed { error: None })
                    }
                    _ => Err(ActorError::ExecutorStopped),
                }
            })
            .map(Arc::new)
            .map_err(|_| UiError::new(trove_ui::UiErrorCode::Internal, "spawn media"))
    };
    let spawn_inspector = |_pid: &String| {
        Engine::builder(InspectorSession::new())
            .events(cap)
            .start(|_, _, _| async {
                Ok::<InspectorReply, _>(InspectorReply::LoadFailed {
                    generation: 1,
                    error: UiError::not_found("stub"),
                })
            })
            .map(Arc::new)
            .map_err(|_| UiError::new(trove_ui::UiErrorCode::Internal, "spawn inspector"))
    };

    // Spawn the media pane via initial reconcile.
    let s0 = coord
        .reconcile_panes(&spawn_view, spawn_media, spawn_inspector)
        .await
        .expect("initial reconcile");
    assert_eq!(s0.spawned_media_panes.len(), 1);

    // Close the media split tab -> emits `WorkspaceWork::DrainTabResources { tab_id: media_tab_id, .. }`.
    ws.dispatch(WorkspaceIntent::CloseTab {
        tab_id: media_tab_id.clone(),
    })
    .await
    .unwrap();
    assert!(
        ws.pending().work.values().any(|w| matches!(
            w,
            WorkspaceWork::DrainTabResources { tab_id, .. } if tab_id == &media_tab_id
        )),
        "closing media tab must emit DrainTabResources"
    );

    // Reconcile #1: media pane 5-phase close times out because host never acknowledges!
    let s1 = coord
        .reconcile_panes(&spawn_view, spawn_media, spawn_inspector)
        .await
        .expect("reconcile 1");
    assert!(
        !s1.retirement_errors.is_empty(),
        "reconcile #1 must report media close timeout error"
    );
    assert!(
        ws.pending().work.values().any(|w| matches!(
            w,
            WorkspaceWork::DrainTabResources { tab_id, .. } if tab_id == &media_tab_id
        )),
        "reconcile #1 must NOT settle DrainTabResources after media drain failure"
    );

    // Reconcile #2: media pane is no longer in `media_panes`, YET persisted failure MUST STILL
    // block `TabDrained` from settling!
    let s2 = coord
        .reconcile_panes(&spawn_view, spawn_media, spawn_inspector)
        .await
        .expect("reconcile 2");
    assert!(s2.retired_media_panes.is_empty());
    assert!(
        ws.pending().work.values().any(|w| matches!(
            w,
            WorkspaceWork::DrainTabResources { tab_id, .. } if tab_id == &media_tab_id
        )),
        "P1-04: second reconcile_panes MUST NOT settle TabDrained after prior failed retirement!"
    );

    // Final close barrier MUST ALSO respect persisted failure (MUST NOT report clean!).
    let report = coord.close().await;
    assert!(
        !report.is_clean(),
        "P1-04: final close barrier MUST NOT report clean after persisted failed retirement"
    );
}
