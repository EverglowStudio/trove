//! Divider previews must affect layout without leaking into any save path.

use rust_state::{Effect, Feature, Store};
use trove_ui::workspace::*;

fn ratio(snapshot: &WorkspaceSnapshot) -> f64 {
    let PaneNode::Split { ratio, .. } = &snapshot.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };
    *ratio
}

fn saved_ratio(step: &rust_state::Step<WorkspaceWork, WorkspaceFact>) -> f64 {
    step.effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Run {
                work: WorkspaceWork::PersistWorkspace { snapshot },
                ..
            } => Some(ratio(snapshot)),
            _ => None,
        })
        .expect("workspace save")
}

#[test]
fn drag_preview_is_live_but_only_release_is_durable() {
    let mut store = Store::new(WorkspaceSession::new("drag"));
    let initial = store.state().view();
    let pane = |tab: &str| {
        let PaneNode::Leaf(pane) = &initial.tabs[tab].root else {
            panic!("expected leaf");
        };
        pane.pane_id.clone()
    };
    let split = store.send(WorkspaceIntent::SplitPaneAtEdge {
        source_tab_id: TAB_RATED.into(),
        source_pane_id: pane(TAB_RATED),
        target_tab_id: TAB_RECENT_IMPORTS.into(),
        target_pane_id: pane(TAB_RECENT_IMPORTS),
        edge: DropEdge::Right,
    });
    let PaneNode::Split { id, .. } = &split.view.tabs[TAB_RECENT_IMPORTS].root else {
        panic!("expected split");
    };
    let resize = |ratio, commit| WorkspaceIntent::ResizeSplit {
        tab_id: TAB_RECENT_IMPORTS.into(),
        split_id: id.clone(),
        ratio,
        commit,
    };
    let divider_x = |state: &WorkspaceSession| {
        state
            .compute_active_layout(Rect::new(0.0, 0.0, 1000.0, 600.0), LayoutChrome::net())
            .unwrap()
            .dividers[0]
            .frame
            .x
    };

    let drag = store.send(resize(0.6, false));
    assert!(drag.step.effects.is_empty());
    assert_eq!(divider_x(store.state()), 600.0);
    assert_eq!(ratio(&drag.view), 0.6);
    assert_eq!(ratio(&drag.view.for_restart_recovery()), 0.5);
    let json = serde_json::to_string(&drag.view).unwrap();
    assert_eq!(ratio(&serde_json::from_str(&json).unwrap()), 0.5);

    let reorder = store.send(WorkspaceIntent::ReorderTabInSection {
        tab_id: TAB_RECENT_IMPORTS.into(),
        target_index: 0,
    });
    assert_eq!(saved_ratio(&reorder.step), 0.5);
    assert_eq!(divider_x(store.state()), 600.0);

    let cancelled = store.send(resize(0.5, false));
    assert!(cancelled.step.effects.is_empty());
    assert_eq!(divider_x(store.state()), 500.0);

    let _ = store.send(resize(0.4, false));
    let released = store.send(resize(0.45, true));
    assert_eq!(saved_ratio(&released.step), 0.45);
    assert_eq!(divider_x(store.state()), 450.0);

    let _ = store.send(resize(0.65, false));
    let close = store.send(WorkspaceIntent::CloseWorkspace);
    assert_eq!(saved_ratio(&close.step), 0.45);
}
