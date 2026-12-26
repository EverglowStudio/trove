#![cfg(not(target_arch = "wasm32"))]

//! R08: `WorkspaceSession` checkpointing preserves transient `split_preview`
//! in `RST4` tapes while keeping `WorkspaceSnapshot` persistence untouched,
//! rejects exhausted allocator state, and reconciles preview/debounce state
//! across tab closure and pane-tree reorganization.

use rust_state::{
    Feature, Input, Store,
    recording::{
        Continuity, DispatchMeta, FlightConfig, FlightError, FlightLog, Integrity, ReplayLimits,
        ReplayPlayer, ReplaySession, TapeMeta,
    },
};
use serde_json::json;
use trove_ui::workspace::*;

fn ratio(snapshot: &WorkspaceSnapshot) -> f64 {
    let PaneNode::Split { ratio, .. } = &snapshot.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };
    *ratio
}

fn divider_x(state: &WorkspaceSession) -> f64 {
    state
        .compute_active_layout(Rect::new(0.0, 0.0, 1000.0, 600.0), LayoutChrome::net())
        .expect("active layout")
        .dividers[0]
        .frame
        .x
}

fn leaf_pane(snapshot: &WorkspaceSnapshot, tab: &str) -> String {
    let PaneNode::Leaf(pane) = &snapshot.tabs[tab].root else {
        panic!("expected leaf");
    };
    pane.pane_id.clone()
}

fn record_send(
    store: &mut Store<WorkspaceSession>,
    flight: &mut FlightLog<WorkspaceSession>,
    prev_ms: u64,
    now_ms: u64,
    intent: WorkspaceIntent,
) -> (
    rust_state::Step<WorkspaceWork, WorkspaceFact>,
    WorkspaceSnapshot,
) {
    let input = Input::Send(intent);
    let step = store.step_at(now_ms, &input);
    let view = store.state().view();
    flight
        .record_input(
            store,
            prev_ms,
            now_ms,
            now_ms,
            &input,
            &step,
            &view,
            &DispatchMeta::user(),
        )
        .expect("record step");
    assert_eq!(store.state().check(), Ok(()));
    (step, view)
}

#[test]
fn workspace_session_checkpoint_mid_preview_replays_and_discards_identically() {
    let mut store = Store::new(WorkspaceSession::new("checkpoint-r08"));
    let mut flight = FlightLog::new_flight(&store, FlightConfig::default(), 8)
        .expect("create WorkspaceSession flight log");
    let initial = store.state().view();

    let (_, split_view) = record_send(
        &mut store,
        &mut flight,
        0,
        10,
        WorkspaceIntent::SplitPaneAtEdge {
            source_tab_id: TAB_RATED.into(),
            source_pane_id: leaf_pane(&initial, TAB_RATED),
            target_tab_id: TAB_RECENT_IMPORTS.into(),
            target_pane_id: leaf_pane(&initial, TAB_RECENT_IMPORTS),
            edge: DropEdge::Right,
        },
    );

    let PaneNode::Split { id: split_id, .. } = &split_view.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };

    let (preview_step, preview_view) = record_send(
        &mut store,
        &mut flight,
        10,
        20,
        WorkspaceIntent::ResizeSplit {
            tab_id: TAB_RECENT_IMPORTS.into(),
            split_id: split_id.clone(),
            ratio: 0.65,
            commit: false,
        },
    );
    assert!(preview_step.effects.is_empty());

    assert_eq!(divider_x(store.state()), 650.0);
    let snapshot_json = serde_json::to_string(&preview_view).expect("serialize snapshot");
    assert_eq!(
        ratio(&serde_json::from_str(&snapshot_json).expect("deserialize snapshot")),
        0.5,
        "WorkspaceSnapshot persistence format must stay committed-only"
    );

    let anchor = flight
        .mark_checkpoint(&store)
        .expect("mark mid-preview checkpoint");

    for (label, anchor_id, expected_len) in [("full", None, 2), ("checkpoint", Some(anchor), 0)] {
        let tape = flight
            .export_tape(&store, anchor_id, TapeMeta::default())
            .expect("export RST4 tape");
        let bytes = tape.to_bytes().expect("encode RST4 tape");
        assert_eq!(&bytes[..4], b"RST4", "{label} tape must use RST4 framing");

        let player =
            ReplayPlayer::<WorkspaceSession>::from_cloneable(&bytes, ReplayLimits::default())
                .expect("replay WorkspaceSession RST4 tape");
        assert_eq!(player.summary().integrity, Integrity::Verified, "{label}");
        assert_eq!(player.summary().continuity, Continuity::Complete, "{label}");
        assert_eq!(player.len(), expected_len, "{label}");

        let restored = player
            .into_final_state()
            .expect("extract restored WorkspaceSession");
        assert_eq!(restored.check(), Ok(()), "{label}");
        assert_eq!(&restored, store.state(), "{label} mid-preview mismatch");
        assert_eq!(restored.view(), store.state().view(), "{label} view");
        assert_eq!(divider_x(&restored), 650.0, "{label} live preview ratio");

        let mut live_after_discard = store.state().clone();
        live_after_discard.discard_preview();
        let mut restored_after_discard = restored;
        restored_after_discard.discard_preview();

        assert_eq!(restored_after_discard, live_after_discard, "{label}");
        assert_eq!(restored_after_discard.check(), Ok(()), "{label}");
        assert_eq!(divider_x(&restored_after_discard), 500.0, "{label}");
    }
}

#[test]
fn workspace_session_rejects_exhausted_next_seq_without_hanging() {
    let mut store = Store::new(WorkspaceSession::new("exhausted-seq"));
    let initial = store.state().view();
    let _ = store.send(WorkspaceIntent::SplitPaneAtEdge {
        source_tab_id: TAB_RATED.into(),
        source_pane_id: leaf_pane(&initial, TAB_RATED),
        target_tab_id: TAB_RECENT_IMPORTS.into(),
        target_pane_id: leaf_pane(&initial, TAB_RECENT_IMPORTS),
        edge: DropEdge::Right,
    });

    let mut raw = serde_json::to_value(store.state()).expect("serialize session");
    raw["next_seq"] = json!(u64::MAX);
    raw["tabs"][TAB_RECENT_IMPORTS]["root"]["id"] = json!(format!("sp-{}", u64::MAX));
    let exhausted: WorkspaceSession =
        serde_json::from_value(raw).expect("deserialize exhausted session");

    assert_eq!(exhausted.check(), Err("workspace.next_seq_exhausted"));

    // Mutating transitions that allocate IDs must terminate immediately as a no-op.
    let mut exhausted_store = Store::new(exhausted);
    let before = exhausted_store.state().clone();
    let step = exhausted_store.send(WorkspaceIntent::SplitPaneAtEdge {
        source_tab_id: TAB_STASH.into(),
        source_pane_id: leaf_pane(&before.view(), TAB_STASH),
        target_tab_id: TAB_RECENT_IMPORTS.into(),
        target_pane_id: leaf_pane(&initial, TAB_RECENT_IMPORTS),
        edge: DropEdge::Bottom,
    });
    assert!(step.step.effects.is_empty());
    assert_eq!(exhausted_store.state(), &before);

    // Both FlightLog recording and ReplaySession initial-frame checks reject the exhausted state cleanly.
    assert!(matches!(
        FlightLog::new_flight(&exhausted_store, FlightConfig::default(), 9),
        Err(FlightError::CheckpointInvalid(ref msg))
            if msg == "checkpoint.workspace.next_seq_exhausted"
    ));
    let frame = ReplaySession::<WorkspaceSession>::initial_frame(&exhausted_store, 0, 0, None);
    assert_eq!(frame.check_error, Some("workspace.next_seq_exhausted"));
}

#[test]
fn workspace_session_close_tab_and_reorg_reconcile_active_split_preview() {
    // (a) SplitPaneAtEdge -> ResizeSplit(commit=false) -> CloseTab on active split tab.
    let mut close_store = Store::new(WorkspaceSession::new("close-preview"));
    let mut close_flight = FlightLog::new_flight(&close_store, FlightConfig::default(), 10)
        .expect("create close-tab flight log");
    let initial = close_store.state().view();

    let (_, split_view) = record_send(
        &mut close_store,
        &mut close_flight,
        0,
        10,
        WorkspaceIntent::SplitPaneAtEdge {
            source_tab_id: TAB_RATED.into(),
            source_pane_id: leaf_pane(&initial, TAB_RATED),
            target_tab_id: TAB_RECENT_IMPORTS.into(),
            target_pane_id: leaf_pane(&initial, TAB_RECENT_IMPORTS),
            edge: DropEdge::Right,
        },
    );
    let PaneNode::Split { id: split_id, .. } = &split_view.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };
    let _ = record_send(
        &mut close_store,
        &mut close_flight,
        10,
        20,
        WorkspaceIntent::ResizeSplit {
            tab_id: TAB_RECENT_IMPORTS.into(),
            split_id: split_id.clone(),
            ratio: 0.65,
            commit: false,
        },
    );
    let _ = record_send(
        &mut close_store,
        &mut close_flight,
        20,
        30,
        WorkspaceIntent::CloseTab {
            tab_id: TAB_RECENT_IMPORTS.into(),
        },
    );

    let close_bytes = close_flight
        .export_tape(&close_store, None, TapeMeta::default())
        .expect("export close-tab tape")
        .to_bytes()
        .expect("encode close-tab tape");
    let close_player =
        ReplayPlayer::<WorkspaceSession>::from_cloneable(&close_bytes, ReplayLimits::default())
            .expect("replay close-tab tape");
    assert_eq!(close_player.summary().integrity, Integrity::Verified);
    assert_eq!(close_player.summary().continuity, Continuity::Complete);
    let close_restored = close_player.into_final_state().expect("restored state");
    assert_eq!(close_restored.check(), Ok(()));
    assert_eq!(&close_restored, close_store.state());

    // (b) SplitPaneAtEdge -> ResizeSplitDebounced -> pane reorg collapsing the previewed split.
    let mut reorg_store = Store::new(WorkspaceSession::new("reorg-preview"));
    let mut reorg_flight = FlightLog::new_flight(&reorg_store, FlightConfig::default(), 11)
        .expect("create reorg flight log");
    let initial = reorg_store.state().view();
    let rated_pane = leaf_pane(&initial, TAB_RATED);
    let recent_pane = leaf_pane(&initial, TAB_RECENT_IMPORTS);
    let stash_pane = leaf_pane(&initial, TAB_STASH);

    let (_, split_view) = record_send(
        &mut reorg_store,
        &mut reorg_flight,
        0,
        10,
        WorkspaceIntent::SplitPaneAtEdge {
            source_tab_id: TAB_RATED.into(),
            source_pane_id: rated_pane.clone(),
            target_tab_id: TAB_RECENT_IMPORTS.into(),
            target_pane_id: recent_pane.clone(),
            edge: DropEdge::Right,
        },
    );
    let PaneNode::Split { id: split_id, .. } = &split_view.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };
    let (debounce_step, _) = record_send(
        &mut reorg_store,
        &mut reorg_flight,
        10,
        20,
        WorkspaceIntent::ResizeSplitDebounced {
            tab_id: TAB_RECENT_IMPORTS.into(),
            split_id: split_id.clone(),
            ratio: 0.72,
            delay_ms: Some(100),
        },
    );
    assert!(
        debounce_step.effects.iter().any(|eff| matches!(
            eff,
            rust_state::Effect::Run {
                work: WorkspaceWork::DebounceTimer {
                    slot: WorkspaceDebounceSlot::Divider,
                    ..
                },
                ..
            }
        )),
        "expected divider debounce timer"
    );
    let (reorg_step, _) = record_send(
        &mut reorg_store,
        &mut reorg_flight,
        20,
        30,
        WorkspaceIntent::MergePaneToCenter {
            source_tab_id: TAB_RECENT_IMPORTS.into(),
            source_pane_id: rated_pane,
            target_tab_id: TAB_STASH.into(),
            target_pane_id: stash_pane,
        },
    );
    assert!(
        reorg_step
            .effects
            .iter()
            .any(|eff| matches!(eff, rust_state::Effect::Cancel { .. })),
        "collapsing previewed split must cancel pending divider debounce timer"
    );

    let reorg_bytes = reorg_flight
        .export_tape(&reorg_store, None, TapeMeta::default())
        .expect("export reorg tape")
        .to_bytes()
        .expect("encode reorg tape");
    let reorg_player =
        ReplayPlayer::<WorkspaceSession>::from_cloneable(&reorg_bytes, ReplayLimits::default())
            .expect("replay reorg tape");
    assert_eq!(reorg_player.summary().integrity, Integrity::Verified);
    assert_eq!(reorg_player.summary().continuity, Continuity::Complete);
    let reorg_restored = reorg_player.into_final_state().expect("restored state");
    assert_eq!(reorg_restored.check(), Ok(()));
    assert_eq!(&reorg_restored, reorg_store.state());

    // (c) EqualizeSplits with active ResizeSplitDebounced clears preview and cancels timer.
    let mut eq_store = Store::new(WorkspaceSession::new("eq-preview"));
    let mut eq_flight = FlightLog::new_flight(&eq_store, FlightConfig::default(), 12)
        .expect("create equalize flight log");
    let eq_init = eq_store.state().view();
    let (_, eq_split) = record_send(
        &mut eq_store,
        &mut eq_flight,
        0,
        10,
        WorkspaceIntent::SplitPaneAtEdge {
            source_tab_id: TAB_RATED.into(),
            source_pane_id: leaf_pane(&eq_init, TAB_RATED),
            target_tab_id: TAB_RECENT_IMPORTS.into(),
            target_pane_id: leaf_pane(&eq_init, TAB_RECENT_IMPORTS),
            edge: DropEdge::Right,
        },
    );
    let PaneNode::Split {
        id: eq_split_id, ..
    } = &eq_split.tabs[TAB_RECENT_IMPORTS].root
    else {
        panic!("expected split");
    };
    let _ = record_send(
        &mut eq_store,
        &mut eq_flight,
        10,
        20,
        WorkspaceIntent::ResizeSplitDebounced {
            tab_id: TAB_RECENT_IMPORTS.into(),
            split_id: eq_split_id.clone(),
            ratio: 0.7,
            delay_ms: Some(100),
        },
    );
    let (eq_step, _) = record_send(
        &mut eq_store,
        &mut eq_flight,
        20,
        30,
        WorkspaceIntent::EqualizeSplits {
            tab_id: TAB_RECENT_IMPORTS.into(),
        },
    );
    assert!(
        eq_step
            .effects
            .iter()
            .any(|eff| matches!(eff, rust_state::Effect::Cancel { .. })),
        "EqualizeSplits must cancel pending divider debounce timer"
    );
    assert_eq!(divider_x(eq_store.state()), 500.0);
}

#[test]
fn close_first_active_and_last_independent_tab_maintains_valid_active_selection() {
    use trove_ui::workspace::TAB_SUBSCRIPTIONS;

    let mut store = Store::new(WorkspaceSession::new("close-first-tab"));
    let init = store.state().view();
    assert!(init.tabs.contains_key(TAB_SUBSCRIPTIONS));

    // Selecting and closing the first active independent tab (`TAB_SUBSCRIPTIONS`) MUST
    // switch to a remaining tab instead of selecting the deleted tab ID.
    let _ = store.dispatch(rust_state::Input::Send(WorkspaceIntent::SelectTab {
        tab_id: TAB_SUBSCRIPTIONS.into(),
    }));
    let _ = store.dispatch(rust_state::Input::Send(WorkspaceIntent::CloseTab {
        tab_id: TAB_SUBSCRIPTIONS.into(),
    }));
    let after_first = store.state().view();
    assert!(!after_first.tabs.contains_key(TAB_SUBSCRIPTIONS));
    assert_ne!(after_first.active_tab_id, TAB_SUBSCRIPTIONS);
    assert!(
        after_first.tabs.contains_key(&after_first.active_tab_id),
        "active_tab_id `{}` must exist in tabs",
        after_first.active_tab_id
    );
    assert_eq!(store.state().check(), Ok(()));

    // Closing all remaining tabs down to the final tab MUST reopen `TAB_RECENT_IMPORTS`
    // as a valid active fallback present in both `tabs` and sidebar sections.
    loop {
        let current = store.state().view();
        if current.tabs.len() == 1 {
            let last_id = current.active_tab_id.clone();
            let _ = store.dispatch(rust_state::Input::Send(WorkspaceIntent::CloseTab {
                tab_id: last_id,
            }));
            break;
        }
        let next_to_close = current.active_tab_id.clone();
        let _ = store.dispatch(rust_state::Input::Send(WorkspaceIntent::CloseTab {
            tab_id: next_to_close,
        }));
    }
    let after_last = store.state().view();
    assert_eq!(after_last.active_tab_id, TAB_RECENT_IMPORTS);
    assert!(after_last.tabs.contains_key(TAB_RECENT_IMPORTS));
    assert!(
        after_last
            .icon_only_tabs
            .contains(&TAB_RECENT_IMPORTS.to_string())
            || after_last
                .normal_tabs
                .contains(&TAB_RECENT_IMPORTS.to_string())
            || after_last
                .unpinned_tabs
                .contains(&TAB_RECENT_IMPORTS.to_string()),
        "reopened fallback tab must remain in sidebar sections"
    );
    assert_eq!(store.state().check(), Ok(()));
}
