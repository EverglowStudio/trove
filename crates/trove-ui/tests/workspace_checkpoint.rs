#![cfg(not(target_arch = "wasm32"))]

//! R08: `WorkspaceSession` checkpointing preserves transient `split_preview`
//! in `RST4` tapes while keeping `WorkspaceSnapshot` persistence untouched.

use rust_state::{
    Feature, Input, Store,
    recording::{
        Continuity, DispatchMeta, FlightConfig, FlightLog, Integrity, ReplayLimits, ReplayPlayer,
        TapeMeta,
    },
};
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

#[test]
fn workspace_session_checkpoint_mid_preview_replays_and_discards_identically() {
    let mut store = Store::new(WorkspaceSession::new("checkpoint-r08"));
    let mut flight = FlightLog::new_flight(&store, FlightConfig::default(), 8)
        .expect("create WorkspaceSession flight log");
    let initial = store.state().view();
    let pane = |tab: &str| {
        let PaneNode::Leaf(pane) = &initial.tabs[tab].root else {
            panic!("expected leaf");
        };
        pane.pane_id.clone()
    };

    let split_intent = WorkspaceIntent::SplitPaneAtEdge {
        source_tab_id: TAB_RATED.into(),
        source_pane_id: pane(TAB_RATED),
        target_tab_id: TAB_RECENT_IMPORTS.into(),
        target_pane_id: pane(TAB_RECENT_IMPORTS),
        edge: DropEdge::Right,
    };
    let split_input = Input::Send(split_intent);
    let split_step = store.step_at(10, &split_input);
    let split_view = store.state().view();
    flight
        .record_input(
            &store,
            0,
            10,
            10,
            &split_input,
            &split_step,
            &split_view,
            &DispatchMeta::user(),
        )
        .expect("record split");

    let PaneNode::Split { id: split_id, .. } = &split_view.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };

    let preview_intent = WorkspaceIntent::ResizeSplit {
        tab_id: TAB_RECENT_IMPORTS.into(),
        split_id: split_id.clone(),
        ratio: 0.65,
        commit: false,
    };
    let preview_input = Input::Send(preview_intent);
    let preview_step = store.step_at(20, &preview_input);
    assert!(preview_step.effects.is_empty());
    let preview_view = store.state().view();
    flight
        .record_input(
            &store,
            10,
            20,
            20,
            &preview_input,
            &preview_step,
            &preview_view,
            &DispatchMeta::user(),
        )
        .expect("record preview");

    assert_eq!(store.state().check(), Ok(()));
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
        assert_eq!(
            player.summary().continuity,
            Continuity::Complete,
            "{label}"
        );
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
