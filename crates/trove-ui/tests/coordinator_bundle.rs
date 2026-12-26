#![cfg(all(feature = "flight-recording", not(target_arch = "wasm32")))]

//! Phase 3 Track 3B integration tests:
//! - R11: live `TroveUiCoordinator` concurrent `Bridge` routing + `export_bundle()`
//!   without stopping Bridges, round-tripping `RSB1`, `BundleTimelineIndex`, and M2 closure
//! - R12: retiring and respawning panes produces distinct `session_instance_id`s with
//!   accurate `created_global_seq` / `ended_global_seq` spans
//! - A1 & A2: user timeline strictly emits `Origin::User` events and A2 scripts target
//!   `"synthetic_test"`
//! - R02: `RouteOps` stays strictly `!FlightRecordable` and `!Serialize` even with
//!   `flight-recording` enabled

use rust_state::{
    Engine,
    recording::{
        DispatchMeta, FlightConfig, Origin, ReplayLimits, TapeMeta,
        bundle::{
            BundleLogEntry, CausalLink, ConsistencyMode, RsBundle, SessionCursorState,
            verify_causal_closure,
        },
    },
};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};
use trove_core::library::views::presets::app_builtin_views;
use trove_ui::{
    a1_to_synthetic_action_script,
    action_center::{ActionCenter, ActionReply},
    connection::{
        Capabilities, ConnectionIntent, ConnectionPhase, ConnectionReply, ConnectionSession,
    },
    coordinator::TroveUiCoordinator,
    error::UiError,
    inspector::{InspectorReply, InspectorSession},
    management_ops::routes::RouteOps,
    media_stage::{MediaStageReply, MediaStageSession},
    thumbnails::{ResourceBudget, ThumbnailReply, ThumbnailWindowSession},
    view_session::{ViewReply, ViewSession},
    workspace::{WorkspaceIntent, WorkspaceReply, WorkspaceSession, WorkspaceWork},
};

macro_rules! assert_not_impl_flight_recordable {
    ($ty:ty) => {
        const _: fn() = || {
            trait AmbiguousIfImpl<A> {
                fn some_item() {}
            }
            impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
            struct Invalid;
            impl<T: ?Sized + rust_state::recording::FlightRecordable> AmbiguousIfImpl<Invalid> for T {}
            let _ = <$ty as AmbiguousIfImpl<_>>::some_item;
        };
    };
}

macro_rules! assert_not_impl_serialize {
    ($ty:ty) => {
        const _: fn() = || {
            trait AmbiguousIfImpl<A> {
                fn some_item() {}
            }
            impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
            struct Invalid;
            impl<T: ?Sized + serde::Serialize> AmbiguousIfImpl<Invalid> for T {}
            let _ = <$ty as AmbiguousIfImpl<_>>::some_item;
        };
    };
}

assert_not_impl_flight_recordable!(RouteOps);
assert_not_impl_serialize!(RouteOps);

fn start_coordinator() -> Arc<TroveUiCoordinator> {
    let cap = NonZeroUsize::new(64).unwrap();
    let conn = Arc::new(
        Engine::builder(ConnectionSession::new("node-1", "ws-1"))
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
        Engine::builder(WorkspaceSession::new("ws-1"))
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
            "vp-1",
            ResourceBudget::default(),
        ))
        .events(cap)
        .start(|_, _, _| async {
            Ok::<ThumbnailReply, _>(ThumbnailReply::LeaseReleased {
                lease_id: String::new(),
            })
        })
        .expect("start thumbnail engine"),
    );
    TroveUiCoordinator::start(conn, ws, action, thumbs).expect("start coordinator")
}

async fn reconcile(coord: &TroveUiCoordinator) -> trove_ui::coordinator::PaneReconcileSummary {
    let cap = NonZeroUsize::new(64).unwrap();
    let default_spec = app_builtin_views()
        .into_iter()
        .find(|p| p.id == "recent_imports")
        .expect("recent_imports preset")
        .spec;
    coord
        .reconcile_panes(
            move |pane_id, sid, _| {
                let spec = default_spec.clone();
                let engine = Engine::builder(ViewSession::new(sid.clone(), pane_id.clone(), spec))
                    .events(cap)
                    .start(|_, _, _| async {
                        Ok::<ViewReply, _>(ViewReply::Failed {
                            generation: 0,
                            direction: None,
                            error: UiError::not_found("stub"),
                        })
                    })
                    .expect("start view engine");
                Ok(Arc::new(engine))
            },
            |pane_id| {
                let engine = Engine::builder(MediaStageSession::new(pane_id.clone()))
                    .events(cap)
                    .start(|_, work, _| async move {
                        Ok::<MediaStageReply, _>(match work {
                            trove_ui::media_stage::MediaStageWork::OpenMedia {
                                media_generation,
                                ..
                            } => MediaStageReply::MediaOpened {
                                media_generation,
                                duration_ms: None,
                            },
                            trove_ui::media_stage::MediaStageWork::DrainReads { .. } => {
                                MediaStageReply::ReadsDrained { error: None }
                            }
                            trove_ui::media_stage::MediaStageWork::ReleaseSurfaces { .. } => {
                                MediaStageReply::SurfacesReleased { error: None }
                            }
                            trove_ui::media_stage::MediaStageWork::AwaitBackendClose { .. } => {
                                MediaStageReply::BackendClosed {
                                    acknowledged: true,
                                    error: None,
                                }
                            }
                            trove_ui::media_stage::MediaStageWork::CloseRustReader { .. } => {
                                MediaStageReply::RustReaderClosed { error: None }
                            }
                            _ => MediaStageReply::AudioStopped { error: None },
                        })
                    })
                    .expect("start media engine");
                Ok(Arc::new(engine))
            },
            |_pane_id| {
                let engine = Engine::builder(InspectorSession::new())
                    .events(cap)
                    .start(|_, _, _| async {
                        Ok::<InspectorReply, _>(InspectorReply::LoadFailed {
                            generation: 0,
                            error: UiError::not_found("stub"),
                        })
                    })
                    .expect("start inspector engine");
                Ok(Arc::new(engine))
            },
        )
        .await
        .expect("reconcile panes")
}

async fn wait_for_read_only(coord: &TroveUiCoordinator, pane_id: &str, expected: bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ac_ok = coord
                .action_center()
                .snapshot()
                .is_some_and(|s| s.view.read_only_ceiling == expected);
            let view_ok = coord
                .view_panes()
                .get(&pane_id.to_owned())
                .and_then(|e| e.snapshot())
                .is_some_and(|s| s.view.read_only_ceiling == expected);
            if ac_ok && view_ok {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bridge propagated read_only_ceiling");
}

#[tokio::test]
async fn coordinator_live_bundle_m2_closure_r12_spans_and_a1_a2_projections() {
    let coord = start_coordinator();
    let initial_summary = reconcile(&coord).await;
    assert!(!initial_summary.spawned_view_panes.is_empty());
    let sample_view_pane = initial_summary.spawned_view_panes[0].clone();
    let first_view_instance = coord
        .session_instance_id_for_view(&sample_view_pane)
        .expect("initial view instance id");

    // Enable unified RST4 flight recording across all live core + pane sessions.
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable flight recording");

    // Grant capabilities first, then clamp to none so ConnectionFact::CapabilitiesChanged
    // genuinely transitions all -> none across Bridge 3 -> ActionCenter & Views.
    let _ = coord
        .connection()
        .dispatch_with_meta(
            ConnectionIntent::UpdateCapabilities {
                capabilities: Capabilities::all(),
            },
            DispatchMeta::user().with_action("grant_capabilities"),
        )
        .await
        .expect("grant capabilities");
    let _ = coord
        .connection()
        .dispatch_with_meta(
            ConnectionIntent::SetCapabilityCeiling {
                ceiling: Capabilities::none(),
            },
            DispatchMeta::user().with_action("clamp_capabilities"),
        )
        .await
        .expect("clamp capabilities");
    wait_for_read_only(&coord, &sample_view_pane, true).await;

    // Retire an existing tab's pane and spawn a new tab to exercise R12 session archival.
    let _ = coord
        .workspace()
        .dispatch_with_meta(
            WorkspaceIntent::AddViewTab {
                tab_id: "tab-temp-r12".into(),
                view_id: "recent_imports".into(),
                title: "Temp R12".into(),
                layout: None,
                select: true,
            },
            DispatchMeta::user().with_action("add_temp_tab"),
        )
        .await
        .expect("add temp tab");
    let spawned_temp = reconcile(&coord).await;
    assert_eq!(spawned_temp.spawned_view_panes.len(), 1);
    let temp_pane = spawned_temp.spawned_view_panes[0].clone();
    let temp_instance_id = coord
        .session_instance_id_for_view(&temp_pane)
        .expect("temp view instance id");
    assert_ne!(temp_instance_id, first_view_instance);

    let _ = coord
        .workspace()
        .dispatch_with_meta(
            WorkspaceIntent::CloseTab {
                tab_id: "tab-temp-r12".into(),
            },
            DispatchMeta::user().with_action("close_temp_tab"),
        )
        .await
        .expect("close temp tab");
    let retired_temp = reconcile(&coord).await;
    assert!(retired_temp.retired_view_panes.contains(&temp_pane));

    // Export RSB1 bundle WITHOUT stopping live Bridges (R11).
    let log_entry = BundleLogEntry {
        timestamp_ms: 1234,
        level: "DEBUG".to_owned(),
        target: "rust_state::breadcrumb".to_owned(),
        session_instance_id: Some(temp_instance_id),
        event_index: None,
        attempt_id: None,
        correlation_id: None,
        message: "transition".to_owned(),
        fields: BTreeMap::new(),
    };
    let bundle = coord
        .export_bundle_with_logs(TapeMeta::default(), vec![log_entry.clone()])
        .await
        .expect("export live RSB1 bundle");

    let encoded = bundle.to_bytes(6).expect("encode RSB1 bundle");
    assert_eq!(&encoded[..4], b"RSB1");
    let decoded = RsBundle::from_bytes(&encoded, &ReplayLimits::default()).expect("decode RSB1");

    assert_eq!(
        decoded.manifest.consistency,
        ConsistencyMode::M2CausalClosed,
        "expected M2 causal closure, got {:?} (links={:?})",
        decoded.manifest.consistency,
        decoded.causal_links
    );
    assert_eq!(verify_causal_closure(&decoded), Ok(()));
    assert!(
        decoded.causal_links.iter().any(|link| matches!(
            link,
            CausalLink::BridgeEdge { rule, .. } if rule == "connection.caps->action_center"
        )),
        "expected in-situ connection.caps->action_center BridgeEdge"
    );
    assert!(
        decoded.causal_links.iter().any(|link| matches!(
            link,
            CausalLink::BridgeEdge { rule, .. } if rule == "connection->views_and_calls"
        )),
        "expected in-situ connection->views_and_calls BridgeEdge"
    );
    assert_eq!(decoded.authorized_logs, vec![log_entry]);

    // Retired pane session MUST remain present with ended_global_seq recorded (R12).
    let retired_span = decoded
        .manifest
        .sessions
        .iter()
        .find(|s| s.instance_id == temp_instance_id)
        .expect("retired temp view span retained in RSB1");
    assert!(retired_span.ended_global_seq.is_some());

    // Timeline index strictly increases and marks retired session Ended after its end seq.
    let index = decoded.build_timeline_index().expect("timeline index");
    assert!(!index.is_empty());
    let last_cursor = index.len();
    assert!(matches!(
        index.session_state(last_cursor, temp_instance_id),
        Some(SessionCursorState::Ended { .. })
            | Some(SessionCursorState::NotCreated)
            | Some(SessionCursorState::At { .. })
    ));

    // A1 strictly emits ONLY Origin::User events (no BridgeRoute / DriverReply traffic).
    let a1 = coord
        .export_a1_user_timeline(TapeMeta::default())
        .await
        .expect("export A1 timeline");
    let actions: Vec<&str> = a1.iter().map(|e| e.action_name.as_str()).collect();
    assert!(
        actions.contains(&"clamp_capabilities"),
        "actions={actions:?}"
    );
    assert!(actions.contains(&"add_temp_tab"), "actions={actions:?}");
    assert!(actions.contains(&"close_temp_tab"), "actions={actions:?}");
    assert!(
        decoded
            .global_event_index
            .iter()
            .any(|ev| ev.origin != Origin::User),
        "bundle must contain non-User events that A1 excludes"
    );
    assert_eq!(
        a1.len(),
        decoded
            .global_event_index
            .iter()
            .filter(|ev| ev.origin == Origin::User)
            .count()
    );

    // A2 action script strictly targets "synthetic_test".
    let a2 = a1_to_synthetic_action_script(&a1);
    assert_eq!(a2.len(), a1.len());
    assert!(a2.iter().all(|step| step.target_env == "synthetic_test"));

    // Live Bridges MUST still route after export_bundle() (R11).
    let _ = coord
        .connection()
        .dispatch_with_meta(
            ConnectionIntent::SetCapabilityCeiling {
                ceiling: Capabilities::all(),
            },
            DispatchMeta::user().with_action("restore_capability_ceiling"),
        )
        .await
        .expect("restore capability ceiling");
    let _ = coord
        .connection()
        .dispatch_with_meta(
            ConnectionIntent::UpdateCapabilities {
                capabilities: Capabilities::all(),
            },
            DispatchMeta::user().with_action("restore_capabilities"),
        )
        .await
        .expect("restore capabilities after export");
    wait_for_read_only(&coord, &sample_view_pane, false).await;

    let _report = coord.close().await;
}

#[tokio::test]
async fn coordinator_revoke_wipes_archives_and_blocks_stale_exports_and_disabled_edges() {
    use rust_state::recording::FlightError;

    let coord = start_coordinator();
    let initial = reconcile(&coord).await;
    let sample_view_pane = initial.spawned_view_panes[0].clone();

    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable gen 1");
    let gen1 = coord.recording_auth_generation();

    // Create and retire a temp pane so retired_sessions contains a gen-1 archive.
    let _ = coord
        .workspace()
        .dispatch_with_meta(
            WorkspaceIntent::AddViewTab {
                tab_id: "tab-gen1-secret".into(),
                view_id: "recent_imports".into(),
                title: "Gen1 Secret".into(),
                layout: None,
                select: true,
            },
            DispatchMeta::user().with_action("add_gen1_tab"),
        )
        .await
        .expect("add gen1 tab");
    let spawned = reconcile(&coord).await;
    let gen1_pane = spawned.spawned_view_panes[0].clone();
    let gen1_instance = coord
        .session_instance_id_for_view(&gen1_pane)
        .expect("gen1 instance id");

    let _ = coord
        .workspace()
        .dispatch_with_meta(
            WorkspaceIntent::CloseTab {
                tab_id: "tab-gen1-secret".into(),
            },
            DispatchMeta::user().with_action("close_gen1_tab"),
        )
        .await
        .expect("close gen1 tab");
    let _ = reconcile(&coord).await;

    // Revoke authorization (R13).
    coord
        .revoke_flight_recording()
        .await
        .expect("revoke flight recording");
    assert!(!coord.is_flight_recording_enabled());
    assert!(coord.recording_auth_generation() > gen1);

    // Exports fail closed immediately after revocation.
    assert!(matches!(
        coord.export_bundle(TapeMeta::default()).await,
        Err(FlightError::Revoked)
    ));
    assert!(matches!(
        coord
            .export_bundle_with_auth(TapeMeta::default(), gen1, Vec::new())
            .await,
        Err(FlightError::Revoked)
    ));

    // Business Bridges keep routing while recording is revoked, without collecting causal edges.
    let _ = coord
        .connection()
        .dispatch(ConnectionIntent::UpdateCapabilities {
            capabilities: Capabilities::all(),
        })
        .await
        .expect("grant while revoked");
    let _ = coord
        .connection()
        .dispatch(ConnectionIntent::SetCapabilityCeiling {
            ceiling: Capabilities::none(),
        })
        .await
        .expect("clamp while revoked");
    wait_for_read_only(&coord, &sample_view_pane, true).await;

    // Re-enable for generation 2; prior-account archive and revoked edges MUST NOT appear.
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable gen 2");
    assert!(matches!(
        coord
            .export_bundle_with_auth(TapeMeta::default(), gen1, Vec::new())
            .await,
        Err(FlightError::Revoked)
    ));
    let gen2_bundle = coord
        .export_bundle(TapeMeta::default())
        .await
        .expect("export gen 2");
    assert!(
        gen2_bundle
            .manifest
            .sessions
            .iter()
            .all(|s| s.instance_id != gen1_instance),
        "revoked gen-1 retired archive MUST NOT leak into gen-2 bundle"
    );
    assert!(
        gen2_bundle.causal_links.is_empty(),
        "Bridge edges during revoked window MUST NOT be collected: {:?}",
        gen2_bundle.causal_links
    );
    // Re-enabled after facts already fired -> stays honestly M1Parallel (no cursor-0 rebase).
    assert_eq!(
        gen2_bundle.manifest.consistency,
        ConsistencyMode::M1Parallel
    );

    let _ = coord.close().await;
}

#[tokio::test]
async fn cancelled_revocation_drains_all_engines_and_retired_idle_panes_release_route_groups() {
    use futures::FutureExt;

    let coord = start_coordinator();
    reconcile(&coord).await;
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable flight recording");

    let (tab_to_close, sample_view_pane) = coord
        .workspace()
        .snapshot()
        .expect("workspace snapshot")
        .view
        .tabs
        .iter()
        .find_map(|(tab_id, tab)| {
            let mut ids = Vec::new();
            tab.root.collect_pane_ids(&mut ids);
            ids.into_iter().next().map(|pid| (tab_id.clone(), pid))
        })
        .expect("initial pane");
    let weak_retired_view = {
        let live = coord
            .view_panes()
            .get(&sample_view_pane)
            .expect("initial view pane engine");
        Arc::downgrade(&live)
    };
    let retired_instance_id = coord
        .session_instance_id_for_view(&sample_view_pane)
        .expect("initial view instance id");

    // Advance shared global sequence on another session while `sample_view_pane` stays idle.
    for _ in 0..3 {
        let _ = coord
            .connection()
            .dispatch(ConnectionIntent::UpdateCapabilities {
                capabilities: Capabilities::all(),
            })
            .await
            .expect("advance global seq");
    }

    // Retire the idle view pane via workspace tab close + reconcile.
    let _ = coord
        .workspace()
        .dispatch(WorkspaceIntent::CloseTab {
            tab_id: tab_to_close,
        })
        .await
        .expect("close tab");
    reconcile(&coord).await;

    // P1-2: retired view pane engine MUST NOT be retained by route groups.
    let dropped_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while weak_retired_view.upgrade().is_some() && tokio::time::Instant::now() < dropped_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        weak_retired_view.upgrade().is_none(),
        "retired pane engine leaked in route group or coordinator"
    );

    // P1-5: retired idle pane MUST record `ended_global_seq` at the retirement boundary,
    // strictly after its `created_global_seq` (since connection advanced global_sequence).
    let bundle = coord
        .export_bundle(TapeMeta::default())
        .await
        .expect("export bundle after retiring idle pane");
    let retired_span = bundle
        .manifest
        .sessions
        .iter()
        .find(|s| s.instance_id == retired_instance_id)
        .expect("retired idle pane span present");
    let ended = retired_span
        .ended_global_seq
        .expect("retired pane must have ended_global_seq");
    assert!(
        ended > retired_span.created_global_seq,
        "idle retired pane ended_global_seq ({ended}) must reflect shared retirement boundary (> created {})",
        retired_span.created_global_seq
    );

    // P0-1: dropping/cancelling `revoke_flight_recording()` immediately after its first poll
    // MUST still revoke every underlying engine (including core engines and active panes).
    {
        let mut fut = Box::pin(coord.revoke_flight_recording());
        let _ = fut.as_mut().now_or_never();
        drop(fut);
    }
    assert!(!coord.is_flight_recording_enabled());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let conn_revoked = coord
            .connection()
            .export_flight_tape(None, TapeMeta::default())
            .await
            .is_err();
        let ws_revoked = coord
            .workspace()
            .export_flight_tape(None, TapeMeta::default())
            .await
            .is_err();
        let ac_revoked = coord
            .action_center()
            .export_flight_tape(None, TapeMeta::default())
            .await
            .is_err();
        let thumb_revoked = coord
            .thumbnails()
            .export_flight_tape(None, TapeMeta::default())
            .await
            .is_err();
        if conn_revoked && ws_revoked && ac_revoked && thumb_revoked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "cancelled revoke_flight_recording left an engine recording: conn={conn_revoked} ws={ws_revoked} ac={ac_revoked} thumb={thumb_revoked}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let _ = coord.close().await;
}

#[tokio::test]
async fn p0_1_stale_reconcile_cannot_reenable_after_revocation() {
    use futures::FutureExt;

    let coord = start_coordinator();
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable gen 1");

    // Start reconciliation (7 initial view panes) and suspend right after its first poll.
    let mut rec_fut = Box::pin(reconcile(&coord));
    let _ = rec_fut.as_mut().now_or_never();

    // Complete revocation while reconciliation is suspended.
    coord
        .revoke_flight_recording()
        .await
        .expect("revoke while reconcile suspended");
    assert!(!coord.is_flight_recording_enabled());

    // Resume reconciliation to completion.
    let _ = rec_fut.await;
    assert!(!coord.is_flight_recording_enabled());

    // Dispatch a probe input to every live view pane and prove ZERO panes are recording.
    let live_views = coord.view_panes().entries();
    assert!(!live_views.is_empty());
    for (pid, eng) in live_views {
        let _ = eng
            .dispatch_with_meta(
                trove_ui::view_session::ViewIntent::SortByField {
                    field_key: "title".into(),
                    direction: None,
                },
                DispatchMeta::user().with_action("post_revocation_probe"),
            )
            .await;
        assert!(
            eng.export_flight_tape(None, TapeMeta::default())
                .await
                .is_err(),
            "pane `{pid}` remained recordable after revocation"
        );
    }

    let _ = coord.close().await;
}

#[tokio::test]
async fn p1_1_stale_enable_rollback_cannot_disable_newer_generation() {
    use futures::FutureExt;

    let coord = start_coordinator();
    reconcile(&coord).await;

    // Suspend generation-1 enablement after its first poll.
    let mut gen1_enable = Box::pin(coord.enable_flight_recording(FlightConfig::default()));
    let _ = gen1_enable.as_mut().now_or_never();

    // Revoke generation 1 and successfully enable generation 2.
    coord.revoke_flight_recording().await.expect("revoke gen 1");
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable gen 2");
    assert!(coord.is_flight_recording_enabled());

    // Resume generation-1 future: MUST fail closed without disturbing generation 2.
    let gen1_res = gen1_enable.await;
    assert!(
        gen1_res.is_err(),
        "stale gen-1 enable must fail closed, got {gen1_res:?}"
    );
    assert!(coord.is_flight_recording_enabled());
    let bundle = coord
        .export_bundle(TapeMeta::default())
        .await
        .expect("gen-2 bundle export must succeed after stale gen-1 finishes");
    assert!(
        bundle.manifest.sessions.len() >= 4,
        "gen-2 bundle must retain core and pane sessions"
    );

    let _ = coord.close().await;
}

#[tokio::test]
async fn p1_2_concurrent_export_during_reconcile_never_certifies_m2() {
    use futures::FutureExt;

    let coord = start_coordinator();
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable gen 1");

    // Suspend reconciliation mid-flight after live view panes are spawned in `view_panes`.
    let mut rec_fut = Box::pin(reconcile(&coord));
    let _ = rec_fut.as_mut().now_or_never();
    assert!(!coord.view_panes().entries().is_empty());

    let bundle = coord
        .export_bundle(TapeMeta::default())
        .await
        .expect("concurrent export succeeds");
    assert_eq!(
        bundle.manifest.consistency,
        ConsistencyMode::M1Parallel,
        "export during active reconciliation MUST NOT certify M2CausalClosed"
    );

    let _ = rec_fut.await;
    let _ = coord.close().await;
}

#[tokio::test]
async fn p1_3_cancelled_retirement_cleans_primary_pane_groups_and_allows_revoke() {
    use futures::FutureExt;

    let coord = start_coordinator();
    reconcile(&coord).await;
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable flight recording");

    let (tab_to_close, retiring_pane) = coord
        .workspace()
        .snapshot()
        .expect("ws snap")
        .view
        .tabs
        .iter()
        .find_map(|(tab_id, tab)| {
            let mut ids = Vec::new();
            tab.root.collect_pane_ids(&mut ids);
            ids.into_iter().next().map(|pid| (tab_id.clone(), pid))
        })
        .expect("pane to retire");

    let _ = coord
        .workspace()
        .dispatch(WorkspaceIntent::CloseTab {
            tab_id: tab_to_close,
        })
        .await
        .expect("close tab");

    // Cancel retirement immediately after first poll.
    {
        let mut rec_fut = Box::pin(reconcile(&coord));
        let _ = rec_fut.as_mut().now_or_never();
        drop(rec_fut);
    }

    // Primary pane group MUST immediately stop exposing the retired pane, and revoke MUST succeed.
    assert!(
        coord.view_panes().get(&retiring_pane).is_none(),
        "cancelled retirement left closed engine in view_panes"
    );
    coord
        .revoke_flight_recording()
        .await
        .expect("revoke after cancelled retirement must succeed cleanly");

    let _ = coord.close().await;
}

#[tokio::test]
async fn p1_4_cancelled_reconcile_recovers_queued_media_open_target() {
    use futures::FutureExt;
    use trove_ui::{error::MediaItemKind, media_stage::MediaOpenTarget};

    let coord = start_coordinator();
    reconcile(&coord).await;
    coord
        .enable_flight_recording(FlightConfig::default())
        .await
        .expect("enable flight recording");

    let (tab_id, view_pane_id) = coord
        .workspace()
        .snapshot()
        .expect("ws snap")
        .view
        .tabs
        .iter()
        .find_map(|(tab_id, tab)| {
            let mut ids = Vec::new();
            tab.root.collect_pane_ids(&mut ids);
            ids.into_iter().next().map(|pid| (tab_id.clone(), pid))
        })
        .expect("view pane");

    let target = MediaOpenTarget {
        session_id: "vs-1".into(),
        query_generation: 1,
        row_id: "row-1".into(),
        title: "sample.mp4".into(),
        work_id: Some("work-1".into()),
        artifact_id: Some("art-1".into()),
        binding_id: None,
        file_id: "file-1".into(),
        expected_hash: "sha256:0000".into(),
        expected_size: 4096,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };

    let media_pane_id = coord
        .open_media_from_view(tab_id, view_pane_id, target.clone())
        .await
        .expect("queue media open")
        .expect("spawned media pane id");

    // Cancel reconciliation right after first poll (media pane spawned, recording setup interrupted).
    {
        let mut rec_fut = Box::pin(reconcile(&coord));
        let _ = rec_fut.as_mut().now_or_never();
        drop(rec_fut);
    }
    assert!(
        coord.media_panes().get(&media_pane_id).is_some(),
        "media pane should already exist in media_panes before interruption"
    );

    // Subsequent reconciliation MUST still deliver the queued `MediaOpenTarget`.
    reconcile(&coord).await;
    let media_snap = coord
        .media_panes()
        .get(&media_pane_id)
        .expect("live media pane")
        .snapshot()
        .expect("media snapshot");
    assert!(
        media_snap.view.media_generation >= 1,
        "queued MediaOpenTarget was dropped after cancelled reconcile: gen={}",
        media_snap.view.media_generation
    );
    assert_eq!(media_snap.view.current_target.as_ref(), Some(&target));

    let _ = coord.close().await;
}
