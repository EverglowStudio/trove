//! Deterministic `rust-state` state-machine tests for `trove-ui`.
//!
//! Portable across both native targets and `wasm32-unknown-unknown` (no sleeps,
//! no mock call-count assertions, no filesystem dependencies).

use rust_state::{Admission, Effect, Feature, Input, Store};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    ItemReadVersion, ItemVersion,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute, projection::RatingPatch,
    },
    views::{
        ActionScope, AppPredicate, AppViewQuery, CursorSortKey, EntryIdentity, FieldFormat,
        MountDiffPreview, OrderDirection, OrderKind, ScopedOrder, SidebarPinState, ViewLayout,
        ViewMountSpec, ViewRecord, ViewSource, ViewSpec, presets::app_builtin_views,
        validate_view_spec,
    },
};
use trove_ui::{
    action_center::*,
    connection::*,
    error::{MediaItemKind, PaneId, UiError, UiErrorCode},
    inspector::*,
    management_ops::*,
    media_stage::*,
    thumbnails::*,
    view_editor::*,
    view_session::*,
    workspace::*,
};
use weft_core::items::ItemPeerVersion;

fn ver(counter: u32) -> ItemVersion {
    vec![ItemPeerVersion {
        peer_id: 1,
        counter,
    }]
}

fn read_ver(change_head: u64) -> ItemReadVersion {
    ItemReadVersion {
        epoch: "epoch-1".into(),
        change_head,
    }
}

fn preset_spec(id: &str) -> ViewSpec {
    app_builtin_views()
        .into_iter()
        .find(|p| p.id == id)
        .map(|p| p.spec)
        .expect("builtin preset must exist")
}

fn sample_row(id: &str, work_id: Option<&str>, rating100: Option<i64>, is_dir: bool) -> ViewRow {
    let mut fields = Vec::new();
    if let Some(r) = rating100 {
        fields.push(RowFieldValue {
            key: "work.rating100".into(),
            format: FieldFormat::Rating,
            value: FieldDisplayValue::Rating100 { value: r },
        });
    }
    ViewRow {
        row_id: id.into(),
        item_id: Some(id.into()),
        work_id: work_id.map(str::to_owned),
        binding: Some(RowBinding {
            artifact_id: work_id.map(|w| format!("art-{w}")),
            binding_id: work_id.map(|w| format!("bind-{w}")),
            file_id: (!is_dir).then(|| format!("file-{id}")),
            expected_hash: (!is_dir).then(|| format!("hash-{id}")),
            expected_size: (!is_dir).then_some(4096),
            entry_identity: work_id.map(|w| EntryIdentity::Representation {
                work: w.into(),
                artifact: format!("art-{w}"),
                binding: format!("bind-{w}"),
                file: format!("file-{id}"),
                alias: None,
            }),
            directory_key: None,
            alias_occurrence: None,
            is_directory: is_dir,
        }),
        group_path: Vec::new(),
        sort_keys: vec![CursorSortKey::text(OrderDirection::Asc, Some(id.into()))],
        title: format!("Title {id}"),
        subtitle: Some(format!("Sub {id}")),
        fields,
        badges: Vec::new(),
        media_ref: if is_dir {
            None
        } else {
            Some(MediaRef {
                file_id: format!("file-{id}"),
                expected_hash: format!("hash-{id}"),
                expected_size: 4096,
                media_type: "video/mp4".into(),
                media_kind: MediaItemKind::Video,
                width: Some(1920),
                height: Some(1080),
                duration_ms: Some(12_000),
            })
        },
        highlighted_member_ids: Vec::new(),
        available_actions: vec![AvailableAction {
            key: "work.rate".into(),
            scope: ActionScope::Row,
            enabled: work_id.is_some(),
            disabled_reason: None,
            input: Some("stars".into()),
        }],
        current_rating100: rating100,
        work_version: work_id.map(|_| ver(1)),
    }
}

fn sample_page(
    rows: Vec<ViewRow>,
    next_cursor: Option<&str>,
    prev_cursor: Option<&str>,
) -> ResidentPage {
    ResidentPage {
        sections: Vec::new(),
        rows,
        prev_cursor: prev_cursor.map(str::to_owned),
        next_cursor: next_cursor.map(str::to_owned),
        has_previous: prev_cursor.is_some(),
        has_more: next_cursor.is_some(),
        verified_definition_version: None,
    }
}

fn sample_media_target(
    file_id: &str,
    work_id: Option<&str>,
    kind: MediaItemKind,
) -> MediaOpenTarget {
    MediaOpenTarget {
        session_id: "sess-1".into(),
        query_generation: 1,
        row_id: work_id.unwrap_or(file_id).into(),
        title: format!("Media {file_id}"),
        work_id: work_id.map(str::to_owned),
        artifact_id: work_id.map(|w| format!("art-{w}")),
        binding_id: work_id.map(|w| format!("bind-{w}")),
        file_id: file_id.into(),
        expected_hash: format!("hash-{file_id}"),
        expected_size: 8192,
        alias_occurrence: None,
        media_kind: kind,
    }
}

fn sample_media_binding(
    row_id: &str,
    file_id: &str,
    title: &str,
    kind: MediaItemKind,
) -> MediaPaneBinding {
    MediaPaneBinding {
        title: title.into(),
        row_id: row_id.into(),
        work_id: Some(row_id.into()),
        artifact_id: None,
        binding_id: None,
        file_id: file_id.into(),
        expected_hash: format!("hash-{file_id}"),
        expected_size: 8192,
        alias_occurrence: None,
        media_kind: kind,
    }
}

fn sample_subscription_draft(provider: &str, account_id: &str, target: &str) -> SubscriptionDraft {
    SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: format!("Sub {target}"),
        external_id: ExternalId {
            namespace: "creator".into(),
            value: target.into(),
        },
        source_provider: provider.into(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "node-1".into(),
            parent_item_id: None,
            account_ref: Some(account_id.into()),
            initial_window: None,
        },
    }
}

fn sample_provider_group(provider: &str, accounts: Vec<(&str, bool)>) -> ProviderGroupState {
    ProviderGroupState {
        provider_id: provider.into(),
        label: format!("Provider {provider}"),
        plugin_available: true,
        authorized: true,
        unavailable_reason: None,
        total_subscription_count: 0,
        supports_paid_sync: true,
        provider_route_override: None,
        route_ready: true,
        route_unavailable_reason: None,
        accounts: accounts
            .into_iter()
            .map(|(id, ready)| ProviderAccountOption {
                account_id: id.into(),
                provider: provider.into(),
                label: format!("Account {id}"),
                enabled: true,
                credential_ready: ready,
            })
            .collect(),
        manifest_metadata: None,
        entries: Vec::new(),
        next_cursor: None,
        has_more: false,
        loading_page: false,
    }
}

// ============================================================================
// 1. ConnectionSession: strict remote watermark, route invalidation, revocation
// ============================================================================

#[test]
fn connection_watermark_invalidation_and_revocation() {
    let mut store = Store::new(ConnectionSession::new("node-a", "ws-1"));

    // Local write stays LocalSaved when no remote sync is configured, and PendingSync when configured (never RemoteConfirmed!).
    let t0 = store.send(ConnectionIntent::RecordLocalWrite {
        commit_id: "c-0".into(),
        local_version: ver(1),
        remote_sync_configured: false,
    });
    assert!(matches!(
        t0.view.sync_commits["c-0"].state,
        SyncCommitState::LocalSaved { .. }
    ));

    let t1 = store.send(ConnectionIntent::RecordLocalWrite {
        commit_id: "c-1".into(),
        local_version: ver(1),
        remote_sync_configured: true,
    });
    assert!(matches!(
        t1.view.sync_commits["c-1"].state,
        SyncCommitState::PendingSync { .. }
    ));

    // Connect & verify route: network Connected MUST NOT promote c-1 to RemoteConfirmed!
    let t2 = store.send(ConnectionIntent::Connect);
    let verify_id = match &t2.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected VerifyRoute, got {other:?}"),
    };
    let t3 = store.receive(
        verify_id,
        ConnectionReply::RouteVerified {
            node_id: "node-a".into(),
            workspace_id: "ws-1".into(),
            route_generation: 1,
            capabilities: Capabilities {
                local_library: true,
                local_management: true,
                remote_media: true,
                remote_management: true,
                search_ready: true,
            },
        },
    );
    assert_eq!(t3.view.phase, ConnectionPhase::Connected);
    assert!(
        matches!(
            t3.view.sync_commits["c-0"].state,
            SyncCommitState::LocalSaved { .. }
        ),
        "connecting network must NEVER fabricate RemoteConfirmed for LocalSaved commit"
    );
    assert!(
        matches!(
            t3.view.sync_commits["c-1"].state,
            SyncCommitState::PendingSync { .. }
        ),
        "connecting network must NEVER fabricate RemoteConfirmed"
    );

    // Empty remote watermark MUST be rejected!
    let t_bad = store.send(ConnectionIntent::ConfirmRemoteWatermark {
        commit_ids: vec!["c-1".into()],
        watermark: "   ".into(),
    });
    assert!(matches!(
        t_bad.view.sync_commits["c-1"].state,
        SyncCommitState::PendingSync { .. }
    ));
    assert!(
        t_bad
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ConnectionFact::RemoteWatermarkRejected { .. }))
    );

    // Explicit non-empty remote confirmation watermark promotes to RemoteConfirmed!
    let t_ok = store.send(ConnectionIntent::ConfirmRemoteWatermark {
        commit_ids: vec!["c-1".into()],
        watermark: "nas-wm-42".into(),
    });
    assert!(matches!(
        &t_ok.view.sync_commits["c-1"].state,
        SyncCommitState::RemoteConfirmed {
            confirmed_watermark,
            ..
        } if confirmed_watermark == "nas-wm-42"
    ));

    // Register a read and track an in-flight command, then invalidate route:
    // route_generation bumps, read is cancelled, command moves to reconciliation (NEVER dropped!).
    let t_read = store.send(ConnectionIntent::RegisterRead {
        read_key: "view-read-1".into(),
    });
    let read_tid = match &t_read.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected RunScopedRead, got {other:?}"),
    };
    let _ = store.send(ConnectionIntent::TrackInFlightCommand {
        command_id: "cmd-rate-1".into(),
    });

    let t_inv = store.send(ConnectionIntent::InvalidateRoute {
        reason: "daemon restarted".into(),
    });
    assert_eq!(t_inv.view.route_generation, 2);
    assert!(
        t_inv
            .step
            .effects
            .contains(&Effect::Cancel { id: read_tid })
    );
    assert!(
        t_inv
            .view
            .reconciling_commands
            .contains(&"cmd-rate-1".to_owned())
    );

    // Late completion of cancelled read from old generation MUST be rejected as Stale!
    let t_late = store.receive(
        read_tid,
        ConnectionReply::ScopedReadCompleted {
            read_key: "view-read-1".into(),
            route_generation: 1,
        },
    );
    assert_eq!(t_late.step.admission, Admission::Stale);

    // Authorization revocation immediately clears capabilities and sets Unauthorized!
    let t_rev = store.send(ConnectionIntent::RevokeAuthorization {
        reason: "token revoked".into(),
    });
    assert_eq!(t_rev.view.phase, ConnectionPhase::Unauthorized);
    assert_eq!(t_rev.view.capabilities, Capabilities::default());
    assert!(t_rev.view.sync_commits.is_empty());
}

// ============================================================================
// 2. ViewSession: late search reply dropped (TestStore::late), readiness, Esc
// ============================================================================

#[test]
fn view_session_late_search_reply_readiness_and_escape_restore() {
    let spec = preset_spec("recent_imports");
    let mut store = Store::new(ViewSession::new("sess-search", "recent_imports", spec));

    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_tid = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected QueryPage, got {other:?}"),
    };
    let _ = store.receive(
        init_tid,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(
                vec![
                    sample_row("w-1", Some("w-1"), None, false),
                    sample_row("w-2", Some("w-2"), Some(80), false),
                ],
                None,
                None,
            ),
            total_rows: 2,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    let _ = store.send(ViewIntent::Select {
        row_id: Some("w-2".into()),
    });

    // Enter search -> expands search input and snapshots prior selection/anchor/layout.
    let entered = store.send(ViewIntent::EnterSearch);
    assert!(!entered.view.search.is_active);
    assert!(entered.view.search.input_expanded);

    // Type "al" -> activates search & dispatches search generation 3.
    let s1 = store.send(ViewIntent::UpdateSearchText { text: "al".into() });
    assert!(s1.view.search.is_active);
    let tid1 = match &s1.step.effects[0] {
        Effect::Run {
            id,
            work: ViewWork::ExecuteSearch { generation, .. },
        } => {
            assert_eq!(*generation, 3);
            *id
        }
        other => panic!("expected ExecuteSearch gen 3, got {other:?}"),
    };

    // Type "alpha" -> cancels tid1 and dispatches search generation 4!
    let s2 = store.send(ViewIntent::UpdateSearchText {
        text: "alpha".into(),
    });
    assert!(s2.step.effects.contains(&Effect::Cancel { id: tid1 }));
    let tid2 = s2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ViewWork::ExecuteSearch { generation: 4, .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected ExecuteSearch gen 4");

    // Late reply from "al" (tid1) MUST be dropped as Stale without mutating state!
    let late_step = store.receive(
        tid1,
        ViewReply::SearchLoaded {
            generation: 3,
            direction: PageRequestDirection::Initial,
            readiness: SearchReadinessPhase::Ready,
            read_version: Some(read_ver(1)),
            page: sample_page(
                vec![sample_row("stale", Some("stale"), None, false)],
                None,
                None,
            ),
            total_rows: 1,
        },
    );
    assert_eq!(late_step.step.admission, Admission::Stale);
    assert!(late_step.view.rows.iter().all(|r| r.row_id != "stale"));

    // Readiness distinction: Preparing with 0 rows is NOT Ready zero-hits!
    let prep = store.receive(
        tid2,
        ViewReply::SearchLoaded {
            generation: 4,
            direction: PageRequestDirection::Initial,
            readiness: SearchReadinessPhase::Preparing,
            read_version: Some(read_ver(1)),
            page: sample_page(Vec::new(), None, None),
            total_rows: 0,
        },
    );
    assert_eq!(prep.view.phase, ViewPhase::IndexPreparing);
    assert_eq!(prep.view.search.readiness, SearchReadinessPhase::Preparing);

    // Submit again -> Ready hit list arrives.
    let sub = store.send(ViewIntent::SubmitSearch);
    let tid3 = match &sub.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected ExecuteSearch, got {other:?}"),
    };
    let ready = store.receive(
        tid3,
        ViewReply::SearchLoaded {
            generation: 5,
            direction: PageRequestDirection::Initial,
            readiness: SearchReadinessPhase::Ready,
            read_version: Some(read_ver(1)),
            page: sample_page(
                vec![sample_row("hit-alpha", Some("w-alpha"), None, false)],
                None,
                None,
            ),
            total_rows: 1,
        },
    );
    assert_eq!(ready.view.phase, ViewPhase::Ready);
    assert_eq!(ready.view.rows.len(), 1);
    assert_eq!(ready.view.rows[0].row_id, "hit-alpha");

    // CollapseSearchInput (blur) MUST preserve active search query & results!
    let collapsed = store.send(ViewIntent::CollapseSearchInput);
    assert!(collapsed.view.search.is_active);
    assert!(!collapsed.view.search.input_expanded);
    assert_eq!(collapsed.view.search.query_text, "alpha");
    assert_eq!(collapsed.view.rows[0].row_id, "hit-alpha");

    // ExitSearch (Esc) MUST restore exact prior selection & anchor and issue Relocate query!
    let exited = store.send(ViewIntent::ExitSearch);
    assert!(!exited.view.search.is_active);
    assert_eq!(exited.view.selection.as_deref(), Some("w-2"));
    assert_eq!(
        exited.view.anchor.as_ref().map(|a| a.row_id.as_str()),
        Some("w-2")
    );
    assert!(exited.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::SearchExitedRestored {
            restored_selection: Some(sel),
            ..
        } if sel == "w-2"
    )));
}

// ============================================================================
// 3. ViewSession: separate PagePrev / PageNext slots & 3-page sliding window
// ============================================================================

#[test]
fn view_session_separate_prev_next_pagination_and_three_page_window() {
    let mut store = Store::new(ViewSession::new(
        "sess-page",
        "recent_imports",
        preset_spec("recent_imports"),
    ));

    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_id = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected Run"),
    };
    let _ = store.receive(
        init_id,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(
                vec![sample_row("p1-r1", Some("p1-r1"), None, false)],
                Some("cur-next-2"),
                Some("cur-prev-0"),
            ),
            total_rows: 10,
            anchor_row_id: None,
            directory_mount: None,
        },
    );

    // Issue PagePrev AND PageNext concurrently -> PageNext MUST NOT cancel PagePrev!
    let prev_step = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Prev,
    });
    let prev_id = match &prev_step.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected Prev Run"),
    };

    let next_step = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Next,
    });
    assert!(
        !next_step
            .step
            .effects
            .contains(&Effect::Cancel { id: prev_id }),
        "PageNext must NEVER cancel in-flight PagePrev!"
    );
    let next_id = match &next_step.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected Next Run"),
    };

    // Duplicate PageNext with same cursor MUST be deduplicated!
    let dup = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Next,
    });
    assert!(dup.step.effects.is_empty());

    let _ = store.receive(
        prev_id,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Prev,
            read_version: read_ver(1),
            page: sample_page(
                vec![sample_row("p0-r1", Some("p0-r1"), None, false)],
                Some("cur-next-1"),
                None,
            ),
            total_rows: 10,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    let _ = store.receive(
        next_id,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Next,
            read_version: read_ver(1),
            page: sample_page(
                vec![sample_row("p2-r1", Some("p2-r1"), None, false)],
                Some("cur-next-3"),
                Some("cur-prev-1"),
            ),
            total_rows: 10,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    assert_eq!(store.state().view().resident_page_count, 3);

    // Load 4th page (p3) -> sliding window evicts p0 and emits ViewFact::PagesEvicted!
    let p3_req = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Next,
    });
    let p3_id = match &p3_req.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected Next p3"),
    };
    let p3_done = store.receive(
        p3_id,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Next,
            read_version: read_ver(1),
            page: sample_page(
                vec![sample_row("p3-r1", Some("p3-r1"), None, false)],
                None,
                Some("cur-prev-2"),
            ),
            total_rows: 10,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    assert_eq!(p3_done.view.resident_page_count, MAX_RESIDENT_PAGES);
    assert!(p3_done.view.rows.iter().all(|r| r.row_id != "p0-r1"));
    assert!(p3_done.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::PagesEvicted { evicted_row_ids, .. } if evicted_row_ids == &vec!["p0-r1".to_owned()]
    )));
}

// ============================================================================
// 4. Dual-instance isolation (F02) + targeted Work rating update
// ============================================================================

#[test]
fn view_session_dual_instance_isolation_and_targeted_rating() {
    let spec = preset_spec("recent_imports");
    let mut inst_a = Store::new(ViewSession::new("sess-a", "recent_imports", spec.clone()));
    let mut inst_b = Store::new(ViewSession::new("sess-b", "recent_imports", spec));

    for inst in [&mut inst_a, &mut inst_b] {
        let req = inst.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        });
        let tid = match &req.step.effects[0] {
            Effect::Run { id, .. } => *id,
            _ => panic!("expected Run"),
        };
        let _ = inst.receive(
            tid,
            ViewReply::PageLoaded {
                generation: 2,
                direction: PageRequestDirection::Initial,
                read_version: read_ver(1),
                page: sample_page(
                    vec![
                        sample_row("work-a", Some("work-a"), None, false),
                        sample_row("work-b", Some("work-b"), Some(60), false),
                    ],
                    None,
                    None,
                ),
                total_rows: 2,
                anchor_row_id: None,
                directory_mount: None,
            },
        );
    }

    // Instance A selects work-a and enters search; Instance B selects work-b and stays in browse mode.
    let _ = inst_a.send(ViewIntent::Select {
        row_id: Some("work-a".into()),
    });
    let _ = inst_a.send(ViewIntent::EnterSearch);
    let _ = inst_a.send(ViewIntent::UpdateSearchText { text: "foo".into() });

    let _ = inst_b.send(ViewIntent::Select {
        row_id: Some("work-b".into()),
    });

    assert!(inst_a.state().view().search.is_active);
    assert!(!inst_b.state().view().search.is_active);
    assert_eq!(inst_b.state().view().selection.as_deref(), Some("work-b"));

    // Targeted invalidation for work-a updates ONLY work-a, keeping work-b and anchor intact!
    let upd_b = inst_b.send(ViewIntent::TargetedWorkInvalidated {
        work_id: "work-a".into(),
        new_rating100: Some(100),
        removed_from_filter: false,
    });
    assert_eq!(upd_b.view.selection.as_deref(), Some("work-b"));
    let row_a = upd_b
        .view
        .rows
        .iter()
        .find(|r| r.row_id == "work-a")
        .unwrap();
    let row_b = upd_b
        .view
        .rows
        .iter()
        .find(|r| r.row_id == "work-b")
        .unwrap();
    assert!(row_a.fields.iter().any(|f| {
        f.key == "work.rating100" && f.value == FieldDisplayValue::Rating100 { value: 100 }
    }));
    assert!(row_b.fields.iter().any(|f| {
        f.key == "work.rating100" && f.value == FieldDisplayValue::Rating100 { value: 60 }
    }));
}

// ============================================================================
// 5. ColumnNavigator (A02) & Device-Local List Columns narrow collapse (A08)
// ============================================================================

#[test]
fn view_session_column_navigator_and_list_narrow_collapse() {
    let mut spec = preset_spec("native");
    spec.presentation.layout = ViewLayout::Column;
    let mut store = Store::new(ViewSession::new("sess-col", "native", spec));

    let dir_a = sample_row("dir-a", None, None, true);
    let dir_b = sample_row("dir-b", None, None, true);
    let mut alias_1 = sample_row("file-alias-1", Some("w-1"), Some(80), false);
    if let Some(b) = &mut alias_1.binding {
        b.alias_occurrence = Some("1".into());
        b.entry_identity = Some(EntryIdentity::Representation {
            work: "w-1".into(),
            artifact: "art-w-1".into(),
            binding: "bind-w-1".into(),
            file: "file-w-1".into(),
            alias: Some("1".into()),
        });
    }
    let mut alias_2 = sample_row("file-alias-2", Some("w-1"), Some(80), false);
    if let Some(b) = &mut alias_2.binding {
        b.alias_occurrence = Some("2".into());
        b.entry_identity = Some(EntryIdentity::Representation {
            work: "w-1".into(),
            artifact: "art-w-1".into(),
            binding: "bind-w-1".into(),
            file: "file-w-1".into(),
            alias: Some("2".into()),
        });
    }
    assert_ne!(
        alias_1.binding.as_ref().unwrap().entry_identity,
        alias_2.binding.as_ref().unwrap().entry_identity,
        "aliases MUST retain distinct EntryIdentity"
    );
    assert!(store.state().view().column_navigator.is_some());

    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_id = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected Run"),
    };
    let _ = store.receive(
        init_id,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(vec![dir_a, dir_b, alias_1, alias_2], None, None),
            total_rows: 4,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::List,
    });
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });

    // Click dir-a -> opens column 1 & issues LoadColumnPage!
    let open_a = store.send(ViewIntent::ColumnSelectEntry {
        column_index: 0,
        row_id: "dir-a".into(),
    });
    let col1_task = match &open_a.step.effects[0] {
        Effect::Run {
            id,
            work: ViewWork::LoadColumnPage {
                column_index: 1, ..
            },
        } => *id,
        other => panic!("expected LoadColumnPage col 1, got {other:?}"),
    };

    // Click dir-b in col 0 before col 1 finishes -> cancels col 1 task & replaces ONLY right descendants!
    let open_b = store.send(ViewIntent::ColumnSelectEntry {
        column_index: 0,
        row_id: "dir-b".into(),
    });
    assert!(
        open_b
            .step
            .effects
            .contains(&Effect::Cancel { id: col1_task })
    );
    let col1b_task = open_b
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::LoadColumnPage {
                        column_index: 1,
                        column_generation,
                        ..
                    },
            } => Some((*id, *column_generation)),
            _ => None,
        })
        .expect("expected LoadColumnPage for dir-b");

    let child_file = sample_row("leaf-file", Some("w-leaf"), Some(100), false);
    let loaded_b = store.receive(
        col1b_task.0,
        ViewReply::ColumnPageLoaded {
            column_index: 1,
            column_generation: col1b_task.1,
            direction: Some(PageRequestDirection::Initial),
            rows: vec![child_file],
            next_cursor: None,
            has_more: false,
            append: false,
        },
    );
    assert_eq!(
        loaded_b
            .view
            .column_navigator
            .as_ref()
            .unwrap()
            .columns
            .len(),
        2
    );

    // Click file inside column 1 -> displays right inspector file without removing parent columns!
    let sel_file = store.send(ViewIntent::ColumnSelectEntry {
        column_index: 1,
        row_id: "leaf-file".into(),
    });
    let nav_snap = sel_file.view.column_navigator.as_ref().unwrap();
    assert_eq!(
        nav_snap.inspector_file.as_ref().map(|r| r.row_id.as_str()),
        Some("leaf-file")
    );

    // Narrow width collapses farthest ancestor columns while keeping breadcrumb + current column + inspector!
    let narrow = store.send(ViewIntent::SetAvailableWidth { width: 520.0 });
    let narrow_cols = narrow.view.column_navigator.as_ref().unwrap();
    assert!(!narrow_cols.breadcrumb_collapsed_ancestors.is_empty());
    assert!(narrow_cols.inspector_file.is_some());

    // ColumnBack closes inspector first, then pops column 1 and restores parent anchor ("dir-b")!
    let _ = store.send(ViewIntent::ColumnBack);
    let back_to_root = store.send(ViewIntent::ColumnBack);
    assert_eq!(back_to_root.view.selection.as_deref(), Some("dir-b"));

    // Wide List mode: reorder & resize columns, then shrink -> compact WITHOUT mutating persisted prefs (A08)!
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::List,
    });
    let _ = store.send(ViewIntent::SetAvailableWidth { width: 1200.0 });
    let reordered = store.send(ViewIntent::ReorderListColumn {
        from_index: 1,
        to_index: 2,
    });
    let saved_order: Vec<String> = reordered
        .view
        .list_columns
        .visible_columns
        .iter()
        .map(|c| c.field_key.clone())
        .collect();
    let resized_key = saved_order[0].clone();
    let _ = store.send(ViewIntent::ResizeListColumn {
        field_key: resized_key.clone(),
        width: 310.0,
    });

    let compact = store.send(ViewIntent::SetAvailableWidth { width: 320.0 });
    assert!(compact.view.list_columns.is_compact);

    let restored_wide = store.send(ViewIntent::SetAvailableWidth { width: 1200.0 });
    assert!(!restored_wide.view.list_columns.is_compact);
    let restored_order: Vec<String> = restored_wide
        .view
        .list_columns
        .visible_columns
        .iter()
        .map(|c| c.field_key.clone())
        .collect();
    assert_eq!(
        restored_order, saved_order,
        "narrow collapse MUST NOT overwrite persisted column order!"
    );
    let resized_col = restored_wide
        .view
        .list_columns
        .visible_columns
        .iter()
        .find(|c| c.field_key == resized_key)
        .unwrap();
    assert!((resized_col.width - 310.0).abs() < 1e-6);
}

// ============================================================================
// 6. InspectorSession: run_latest cancel, multi-work disambiguation, orphan
// ============================================================================

#[test]
fn inspector_run_latest_multi_work_disambiguation_and_orphan() {
    let mut store = Store::new(InspectorSession::new());

    let s1 = store.send(InspectorIntent::Select {
        target: InspectorTarget {
            row_id: "r1".into(),
            item_id: Some("r1".into()),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: Some("file-1".into()),
            expected_hash: None,
            expected_size: None,
        },
    });
    let t1 = match &s1.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected LoadDetail"),
    };

    // Select file-2 -> cancels t1 and starts gen 2!
    let s2 = store.send(InspectorIntent::Select {
        target: InspectorTarget {
            row_id: "r2".into(),
            item_id: Some("r2".into()),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: Some("file-2".into()),
            expected_hash: None,
            expected_size: None,
        },
    });
    assert!(s2.step.effects.contains(&Effect::Cancel { id: t1 }));
    let t2 = s2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run { id, .. } => Some(*id),
            _ => None,
        })
        .unwrap();

    // Late reply for t1 MUST be rejected as Stale!
    let late = store.receive(
        t1,
        InspectorReply::DetailLoaded {
            generation: 1,
            detail: Box::new(InspectorDetail {
                title: "Stale".into(),
                source_provider: None,
                media_count: 1,
                rating100: None,
                locked_fields: Vec::new(),
                fields: Vec::new(),
                relations: Vec::new(),
                members: Vec::new(),
                disambiguation: DisambiguationState::SingleWork {
                    work_id: "w-old".into(),
                    work_title: "Old".into(),
                    artifact_id: None,
                    binding_id: None,
                    rating100: None,
                },
                expected_version: Some(ver(1)),
            }),
        },
    );
    assert_eq!(late.step.admission, Admission::Stale);

    // Load file-2 as multi-work ambiguous file -> rating MUST be blocked until disambiguated!
    let loaded = store.receive(
        t2,
        InspectorReply::DetailLoaded {
            generation: 2,
            detail: Box::new(InspectorDetail {
                title: "Shared Media".into(),
                source_provider: None,
                media_count: 1,
                rating100: None,
                locked_fields: Vec::new(),
                fields: Vec::new(),
                relations: Vec::new(),
                members: Vec::new(),
                disambiguation: DisambiguationState::AmbiguousMultiWork {
                    file_id: "file-2".into(),
                    candidates: vec![
                        WorkBindingCandidate {
                            work_id: "w-10".into(),
                            work_title: "Work Ten".into(),
                            artifact_id: "art-10".into(),
                            binding_id: "bind-10".into(),
                            rating100: Some(60),
                        },
                        WorkBindingCandidate {
                            work_id: "w-20".into(),
                            work_title: "Work Twenty".into(),
                            artifact_id: "art-20".into(),
                            binding_id: "bind-20".into(),
                            rating100: None,
                        },
                    ],
                    chosen_work_id: None,
                    chosen_artifact_id: None,
                    chosen_binding_id: None,
                },
                expected_version: Some(ver(2)),
            }),
        },
    );
    assert!(!loaded.view.can_rate);
    let blocked = store.send(InspectorIntent::PrepareWriteAction {
        action_key: "work.rate".into(),
        params: json!({ "stars": 4 }),
    });
    assert!(
        blocked
            .step
            .facts
            .iter()
            .any(|f| matches!(f, InspectorFact::WriteRejected { .. }))
    );

    // Disambiguate to w-20 -> PrepareWriteAction freezes (target_id, binding_id, expected_version)!
    let _ = store.send(InspectorIntent::SelectDisambiguatedWork {
        work_id: "w-20".into(),
    });
    let prepared = store.send(InspectorIntent::PrepareWriteAction {
        action_key: "work.rate".into(),
        params: json!({ "stars": 4 }),
    });
    let frozen = prepared
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            InspectorFact::WritePrepared { frozen } => Some(frozen.clone()),
            _ => None,
        })
        .expect("expected WritePrepared after disambiguation");
    assert_eq!(frozen.target_id, "w-20");
    assert_eq!(frozen.binding_id.as_deref(), Some("bind-20"));
    assert_eq!(frozen.expected_version, Some(ver(2)));

    // Orphan/isolated file: previewable, rating explicitly disabled!
    let s3 = store.send(InspectorIntent::Select {
        target: InspectorTarget {
            row_id: "orphan-1".into(),
            item_id: Some("orphan-1".into()),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: Some("file-orphan".into()),
            expected_hash: None,
            expected_size: None,
        },
    });
    let t3 = match &s3.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected Run"),
    };
    let orphan = store.receive(
        t3,
        InspectorReply::DetailLoaded {
            generation: 3,
            detail: Box::new(InspectorDetail {
                title: "Loose Clip".into(),
                source_provider: None,
                media_count: 1,
                rating100: None,
                locked_fields: Vec::new(),
                fields: Vec::new(),
                relations: Vec::new(),
                members: Vec::new(),
                disambiguation: DisambiguationState::OrphanFile {
                    file_id: "file-orphan".into(),
                },
                expected_version: None,
            }),
        },
    );
    assert!(!orphan.view.can_rate);
    assert!(orphan.view.can_preview);
    let rej = store.send(InspectorIntent::PrepareWriteAction {
        action_key: "work.rate".into(),
        params: json!({ "stars": 5 }),
    });
    assert!(
        rej.step
            .facts
            .iter()
            .any(|f| matches!(f, InspectorFact::WriteRejected { .. }))
    );
}

// ============================================================================
// 7. ActionCenter: Work rating 1..=5, Clear, historical 0 & 79, Undo, Reconcile
// ============================================================================

#[test]
fn action_center_rating_stars_clear_historical_undo_and_reconcile() {
    assert_eq!(
        WorkRatingInput::Stars { stars: 1 }
            .to_rating_patch()
            .unwrap(),
        RatingPatch::Set { value: 20 }
    );
    assert_eq!(
        WorkRatingInput::Stars { stars: 4 }
            .to_rating_patch()
            .unwrap(),
        RatingPatch::Set { value: 80 }
    );
    assert_eq!(
        WorkRatingInput::Stars { stars: 5 }
            .to_rating_patch()
            .unwrap(),
        RatingPatch::Set { value: 100 }
    );
    assert_eq!(
        WorkRatingInput::Stars { stars: 0 }
            .to_rating_patch()
            .unwrap(),
        RatingPatch::Clear
    );
    assert_eq!(
        WorkRatingInput::Clear.to_rating_patch().unwrap(),
        RatingPatch::Clear
    );
    assert!(is_work_rated(Some(0)), "historical 0 MUST remain rated!");
    assert!(!is_work_rated(None), "missing rating100 is unrated");
    assert!(
        !matches_min_stars(Some(79), 4),
        "historical 79 MUST NOT be rounded up into 4-star >= 80!"
    );
    assert!(matches_min_stars(Some(80), 4));

    let mut store = Store::new(ActionCenter::new());

    let t_rate = store.send(ActionIntent::RateWork {
        command_id: "cmd-rate-a".into(),
        work_id: "work-a".into(),
        binding_id: Some("bind-a".into()),
        expected_version: Some(ver(10)),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 4 },
        active_filter_may_exclude: true,
    });
    let rate_tid = match &t_rate.step.effects[0] {
        Effect::Run {
            id,
            work:
                ActionWork::ExecuteWorkRating {
                    work_id,
                    patch: RatingPatch::Set { value: 80 },
                    ..
                },
        } => {
            assert_eq!(work_id, "work-a");
            *id
        }
        other => panic!("expected ExecuteWorkRating 80, got {other:?}"),
    };

    // Duplicate click while pending MUST deduplicate and emit zero new work!
    let dup = store.send(ActionIntent::RateWork {
        command_id: "cmd-rate-a-dup".into(),
        work_id: "work-a".into(),
        binding_id: Some("bind-a".into()),
        expected_version: Some(ver(10)),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 4 },
        active_filter_may_exclude: true,
    });
    assert!(dup.step.effects.is_empty());
    assert!(dup.step.facts.iter().any(|f| matches!(
        f,
        ActionFact::DuplicateDeduplicated { existing_command_id, .. } if existing_command_id == "cmd-rate-a"
    )));

    // Receipt commits -> emits targeted WorkRatingCommitted with retain_playback=true and UndoToken!
    let done = store.receive(
        rate_tid,
        ActionReply::Succeeded {
            command_id: "cmd-rate-a".into(),
            receipt: Box::new(CommandReceipt {
                command_id: "cmd-rate-a".into(),
                confirmed_version: Some(ver(11)),
                new_rating100: Some(80),
                rating_cleared: false,
                skipped_locked_fields: Vec::new(),
                undo_token: None,
                detail: None,
            }),
        },
    );
    let undo_token = done
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            ActionFact::WorkRatingCommitted {
                work_id,
                retain_playback,
                undo_token,
                ..
            } => {
                assert_eq!(work_id, "work-a");
                assert!(*retain_playback);
                undo_token.clone()
            }
            _ => None,
        })
        .expect("expected UndoToken when active filter may exclude rated Work");
    assert_eq!(undo_token.confirmed_version, ver(11));
    assert_eq!(undo_token.restore_rating100, None);

    // Undo dispatches a NEW command against confirmed version v11 restoring prior Missing state!
    let undo_step = store.send(ActionIntent::DispatchUndo {
        new_command_id: "cmd-undo-a".into(),
        undo_token,
    });
    let undo_tid = match &undo_step.step.effects[0] {
        Effect::Run {
            id,
            work:
                ActionWork::ExecuteWorkRating {
                    command_id,
                    work_id,
                    patch: RatingPatch::Clear,
                    expected_version,
                },
        } => {
            assert_eq!(command_id, "cmd-undo-a");
            assert_eq!(work_id, "work-a");
            assert_eq!(*expected_version, Some(ver(11)));
            *id
        }
        other => panic!("expected Undo Clear rating, got {other:?}"),
    };
    let undo_conflict = store.receive(
        undo_tid,
        ActionReply::Failed {
            command_id: "cmd-undo-a".into(),
            error: UiError::conflict("work changed concurrently"),
        },
    );
    assert!(undo_conflict.step.facts.iter().any(|f| matches!(
        f,
        ActionFact::ConflictRequiresReload {
            command_id,
            target_entity_id,
            ..
        } if command_id == "cmd-undo-a" && target_entity_id == "work-a"
    )));

    // Dropped command receipt & restart recovery (F03):
    // Non-idempotent commands MUST NOT auto-retry or auto-reconcile without explicit user handling;
    // idempotent reconcilable commands MUST reconcile by original command_id on restart.
    let disp = store.send(ActionIntent::Dispatch {
        command_id: "cmd-non-idem".into(),
        category: ActionCategory::TaskControl,
        action_key: "subscription.run_now".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "sub-1".into(),
            binding_id: None,
            expected_version: None,
            params: json!({}),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: false,
    });
    assert!(!disp.step.effects.is_empty());

    let disp_idem = store.send(ActionIntent::Dispatch {
        command_id: "cmd-idem".into(),
        category: ActionCategory::TaskControl,
        action_key: "subscription.run_now".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "sub-2".into(),
            binding_id: None,
            expected_version: None,
            params: json!({}),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: true,
    });
    assert!(!disp_idem.step.effects.is_empty());

    let interrupted = store.send(ActionIntent::ConnectionInterrupted {
        reason: "socket closed".into(),
    });
    assert_eq!(
        interrupted.view.commands["cmd-non-idem"].status,
        CommandStatus::UnknownAwaitingReconcile {
            reason: "socket closed".into()
        }
    );
    assert_eq!(
        interrupted.view.commands["cmd-idem"].status,
        CommandStatus::UnknownAwaitingReconcile {
            reason: "socket closed".into()
        }
    );

    // Persisting unresolved commands across process restart & reconciling by original command_id:
    let persisted = store.state().unresolved_commands();
    assert_eq!(persisted.len(), 2);
    let mut restored = Store::new(ActionCenter::from_persisted(persisted));
    let rec = restored.send(ActionIntent::ReconcilePending);
    assert_eq!(rec.step.effects.len(), 1);
    assert!(matches!(
        &rec.step.effects[0],
        Effect::Run {
            work: ActionWork::ReconcileCommand { command_id, .. },
            ..
        } if command_id == "cmd-idem"
    ));
    let rec_tid = match &rec.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ReconcileCommand"),
    };
    let settled = restored.receive(
        rec_tid,
        ActionReply::Reconciled {
            command_id: "cmd-idem".into(),
            outcome: ReconcileOutcome::ConfirmedSucceeded {
                receipt: Box::new(CommandReceipt {
                    command_id: "cmd-idem".into(),
                    confirmed_version: None,
                    new_rating100: None,
                    rating_cleared: false,
                    skipped_locked_fields: Vec::new(),
                    undo_token: None,
                    detail: Some("verified".into()),
                }),
            },
        },
    );
    assert!(matches!(
        settled.view.commands["cmd-idem"].status,
        CommandStatus::Succeeded { .. }
    ));
    assert!(matches!(
        settled.view.commands["cmd-non-idem"].status,
        CommandStatus::UnknownAwaitingReconcile { .. }
    ));
}

// ============================================================================
// 8. Workspace layout solver (B02) & non-destructive narrow degradation
// ============================================================================

fn make_view_pane(pane_id: &str, session_id: &str, view_id: &str) -> Pane {
    Pane {
        pane_id: pane_id.into(),
        kind: PaneKind::View(ViewPaneState {
            session_id: session_id.into(),
            context: ViewPaneContext {
                view_id: view_id.into(),
                ..ViewPaneContext::default()
            },
            inspector: None,
            search_input_expanded: false,
            list_columns_min_width: None,
            column_depth: 0,
        }),
    }
}

fn make_media_pane(pane_id: &str) -> Pane {
    Pane {
        pane_id: pane_id.into(),
        kind: PaneKind::Media(MediaPaneState {
            binding: None,
            awaiting_stage_open: false,
            stage_generation: 0,
            position_ms: 0,
            is_playing: false,
            was_playing_before_leave: false,
            player_pinned: false,
            volume: 1.0,
            user_muted: false,
        }),
    }
}

#[test]
fn workspace_layout_math_and_non_destructive_narrow_degradation() {
    let view_pane = make_view_pane("p-view", "sess-1", "recent_imports");
    let media_pane = make_media_pane("p-media");
    let tree = PaneNode::Split {
        id: "split-main".into(),
        axis: SplitAxis::Horizontal,
        ratio: DEFAULT_VIEW_PLAYER_RATIO,
        first: Box::new(PaneNode::Leaf(view_pane)),
        second: Box::new(PaneNode::Leaf(media_pane)),
    };
    let zero_chrome = LayoutChrome::net();

    // Exact §02 / B02 math: W = 1000 -> 350 / 650; W = 840 -> 300 / 540!
    let l1000 = compute_layout(
        &tree,
        Rect {
            x: 0.0,
            y: 0.0,
            width: 1000.0,
            height: 600.0,
        },
        zero_chrome,
    );
    assert!(l1000.degradation.stacked_subtrees.is_empty());
    assert!((l1000.panes["p-view"].frame.width - 350.0).abs() < 1e-6);
    assert!((l1000.panes["p-media"].frame.width - 650.0).abs() < 1e-6);

    let l840 = compute_layout(
        &tree,
        Rect {
            x: 0.0,
            y: 0.0,
            width: 840.0,
            height: 600.0,
        },
        zero_chrome,
    );
    assert!((l840.panes["p-view"].frame.width - 300.0).abs() < 1e-6);
    assert!((l840.panes["p-media"].frame.width - 540.0).abs() < 1e-6);

    // 1024x600 window: >= 14 visible list rows at 36pt compact row height inside content_frame!
    let l1024 = compute_layout(
        &tree,
        Rect {
            x: 0.0,
            y: 0.0,
            width: 1024.0,
            height: 600.0,
        },
        LayoutChrome::default(),
    );
    let visible_rows = (l1024.panes["p-view"].content_frame.height / 36.0).floor() as usize;
    assert!(
        visible_rows >= 14,
        "expected >= 14 rows, got {visible_rows}"
    );

    // Narrow degradation (< 660.0): temporary stacked subtree WITHOUT mutating tree.ratio!
    let l500 = compute_layout(
        &tree,
        Rect {
            x: 0.0,
            y: 0.0,
            width: 500.0,
            height: 600.0,
        },
        zero_chrome,
    );
    assert_eq!(l500.degradation.stacked_subtrees.len(), 1);
    if let PaneNode::Split { ratio, .. } = &tree {
        assert!((*ratio - DEFAULT_VIEW_PLAYER_RATIO).abs() < 1e-9);
    }

    // Two (view + player) pairs stacked into 2 horizontal rows:
    let pair1 = PaneNode::Split {
        id: "row-1".into(),
        axis: SplitAxis::Horizontal,
        ratio: DEFAULT_VIEW_PLAYER_RATIO,
        first: Box::new(PaneNode::Leaf(make_view_pane("v1", "s1", "v"))),
        second: Box::new(PaneNode::Leaf(make_media_pane("m1"))),
    };
    let pair2 = PaneNode::Split {
        id: "row-2".into(),
        axis: SplitAxis::Horizontal,
        ratio: DEFAULT_VIEW_PLAYER_RATIO,
        first: Box::new(PaneNode::Leaf(make_view_pane("v2", "s2", "v"))),
        second: Box::new(PaneNode::Leaf(make_media_pane("m2"))),
    };
    let two_pairs = PaneNode::Split {
        id: "outer".into(),
        axis: SplitAxis::Vertical,
        ratio: DEFAULT_EQUAL_RATIO,
        first: Box::new(pair1),
        second: Box::new(pair2),
    };
    let lp = compute_layout(
        &two_pairs,
        Rect {
            x: 0.0,
            y: 0.0,
            width: 1000.0,
            height: 700.0,
        },
        zero_chrome,
    );
    assert!(lp.degradation.stacked_subtrees.is_empty());
    assert!((lp.panes["v1"].frame.height - 350.0).abs() < 1e-6);
    assert!((lp.panes["v2"].frame.height - 350.0).abs() < 1e-6);
    assert!((lp.panes["v1"].frame.width - 350.0).abs() < 1e-6);
    assert!((lp.panes["m2"].frame.width - 650.0).abs() < 1e-6);
}

// ============================================================================
// 9. Dual playback audio ownership: Mute(old) BEFORE Apply(new), manual mute
// ============================================================================

fn first_pane_id(node: &PaneNode) -> PaneId {
    let mut ids = Vec::new();
    node.collect_pane_ids(&mut ids);
    ids.into_iter().next().expect("tab has at least one pane")
}

#[test]
fn workspace_reused_player_ignores_late_stage_progress_but_accepts_navigation() {
    let mut ws = Store::new(WorkspaceSession::new("ws-reuse"));
    let recent = first_pane_id(&ws.state().tab(TAB_RECENT_IMPORTS).unwrap().root);
    let mut b = sample_media_target("file-2", None, MediaItemKind::Video);
    let opened = ws.send(WorkspaceIntent::OpenCoordinatorMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent,
        media: MediaPaneBinding::from(&b),
    });
    let (tab, source, player) = opened
        .step
        .facts
        .iter()
        .find_map(|fact| match fact {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                view_pane_id,
                media_pane_id,
                ..
            } => Some((tab_id, view_pane_id, media_pane_id)),
            _ => None,
        })
        .unwrap();
    let root = &opened.view.tabs[tab].root;
    let source_view = root.find_pane(source).unwrap().as_view().unwrap();
    let mut c = sample_media_target("file-3", None, MediaItemKind::Video);
    c.session_id = source_view.session_id.clone();
    let mut stage = Store::new(MediaStageSession::new(player.clone()));
    let _ = stage.send(MediaStageIntent::OpenTarget { target: b.clone() });
    let update = |view: &MediaStageSnapshot| view.to_workspace_stage_update(tab, false).unwrap();
    let delayed = update(
        &stage
            .send(MediaStageIntent::Seek { target_ms: 42_000 })
            .view,
    );

    let replaced = ws.send(WorkspaceIntent::OpenResolvedMedia {
        tab_id: tab.clone(),
        pane_id: source.clone(),
        target: Box::new(c.clone()),
    });
    let media = |view: &WorkspaceSnapshot| {
        let pane = view.tabs[tab]
            .root
            .find_pane(player)
            .unwrap()
            .as_media()
            .unwrap();
        (pane.binding.clone(), pane.position_ms)
    };
    let expected = Some(MediaPaneBinding::from(&c));
    assert_eq!(media(&replaced.view), (expected.clone(), 0));
    let late = ws.send(delayed.clone());
    let persisted = late.step.effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::Run {
                work: WorkspaceWork::PersistWorkspace { .. },
                ..
            }
        )
    });

    // After the new open is observed, navigating back to the same file is legitimate.
    b.session_id = c.session_id.clone();
    let _ = stage.send(MediaStageIntent::OpenSequence {
        sequence: MediaSequence::Flat {
            items: vec![b.clone(), c],
        },
        group_index: 0,
        member_index: 1,
    });
    let confirmed = stage.send(MediaStageIntent::Seek { target_ms: 7_000 });
    assert_eq!(
        media(&ws.send(update(&confirmed.view)).view),
        (expected.clone(), 7_000)
    );
    // Queue the very same old progress behind the new stage's confirmation.
    let queued = ws.send(delayed.clone());
    assert_eq!(media(&queued.view), (expected.clone(), 7_000));
    assert!(queued.step.effects.is_empty());
    assert!(queued.step.facts.is_empty());

    let prev = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        media(&ws.send(update(&prev.view)).view).0,
        Some(MediaPaneBinding::from(&b))
    );
    // Back on B, its previous incarnation must still not overwrite this one.
    let earlier_b = ws.send(delayed);
    assert_eq!(
        media(&earlier_b.view),
        (Some(MediaPaneBinding::from(&b)), 0)
    );
    assert!(earlier_b.step.effects.is_empty());
    let next = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(media(&ws.send(update(&next.view)).view).0, expected);

    assert_eq!((media(&late.view), persisted), ((expected, 0), false));
}

#[test]
fn workspace_double_click_only_skips_host_open_for_the_confirmed_current_item() {
    let mut ws = Store::new(WorkspaceSession::new("ws-repeat"));
    let recent = first_pane_id(&ws.state().tab(TAB_RECENT_IMPORTS).unwrap().root);
    let mut b = sample_media_target("file-2", None, MediaItemKind::Video);
    let c = sample_media_target("file-3", None, MediaItemKind::Video);
    let opened = ws.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent,
        media: MediaPaneBinding::from(&b),
    });
    let tab = &opened.view.active_tab_id;
    let mut ids = Vec::new();
    opened.view.tabs[tab].root.collect_pane_ids(&mut ids);
    let [source, player] = ids.as_slice() else {
        panic!("expected split")
    };
    let opens_player = |effect: &Effect<WorkspaceWork>| {
        matches!(effect,
            Effect::Run { work: WorkspaceWork::OpenMediaInPane { pane_id, .. }, .. } if pane_id == player
        )
    };
    let click = |target: &MediaOpenTarget| WorkspaceIntent::DoubleClickMedia {
        tab_id: tab.clone(),
        pane_id: source.clone(),
        media: MediaPaneBinding::from(target),
    };
    assert!(opened.step.effects.iter().any(opens_player));
    assert!(ws.send(click(&b)).step.effects.iter().any(opens_player));
    let mut stage = Store::new(MediaStageSession::new(player.clone()));
    let first = stage.send(MediaStageIntent::OpenTarget { target: b.clone() });
    let ack = first.view.to_workspace_stage_update(tab, false).unwrap();
    let mut wire = serde_json::to_value(&ack).unwrap();
    assert_eq!(
        wire["media_generation"],
        first.view.media_generation.to_string()
    );
    wire.as_object_mut().unwrap().remove("media_generation");
    assert!(serde_json::from_value::<WorkspaceIntent>(wire).is_err());
    let _ = ws.send(ack.clone());

    // C's host open never reaches the stage. B can confirm with its original frame.
    assert!(ws.send(click(&c)).step.effects.iter().any(opens_player));
    assert!(ws.send(click(&b)).step.effects.iter().any(opens_player));
    let confirmed = ws.send(ack);
    let media = |view: &WorkspaceSnapshot| {
        view.tabs[tab]
            .root
            .find_pane(player)
            .unwrap()
            .as_media()
            .unwrap()
            .clone()
    };
    assert!(!media(&confirmed.view).awaiting_stage_open);
    assert_eq!(
        media(&confirmed.view).stage_generation,
        first.view.media_generation
    );
    assert_eq!(
        media(&confirmed.view.for_restart_recovery()).stage_generation,
        0
    );
    let persisted = serde_json::to_string(&confirmed.view).unwrap();
    assert!(!persisted.contains("stage_generation"));
    assert!(!ws.send(click(&b)).step.effects.iter().any(opens_player));
    b.title = "New title".into();
    let renamed = ws.send(click(&b));
    assert!(!renamed.step.effects.iter().any(opens_player));
    assert_eq!(
        media(&renamed.view).binding,
        Some(MediaPaneBinding::from(&b))
    );
}

#[test]
fn workspace_only_latest_reuse_can_confirm_at_zero_before_immediate_navigation() {
    let mut ws = Store::new(WorkspaceSession::new("ws-rapid-reuse"));
    let recent = first_pane_id(&ws.state().tab(TAB_RECENT_IMPORTS).unwrap().root);
    let mut d = sample_media_target("shared", Some("work"), MediaItemKind::Video);
    d.alias_occurrence = Some("second".into());
    let mut b = d.clone();
    b.alias_occurrence = Some("first".into());
    let mut c = d.clone();
    c.binding_id = Some("another-binding".into());
    let opened = ws.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent,
        media: MediaPaneBinding::from(&b),
    });
    let tab = &opened.view.active_tab_id;
    let mut ids = vec![];
    opened.view.tabs[tab].root.collect_pane_ids(&mut ids);
    let [source, player] = ids.as_slice() else {
        panic!("expected split")
    };
    let pane = |view: &WorkspaceSnapshot| {
        view.tabs[tab]
            .root
            .find_pane(player)
            .unwrap()
            .as_media()
            .unwrap()
            .clone()
    };
    let mut stage = Store::new(MediaStageSession::new(player.clone()));
    let update = |view: &MediaStageSnapshot| view.to_workspace_stage_update(tab, true).unwrap();
    let _ = stage.send(MediaStageIntent::OpenTarget { target: b.clone() });
    let playing_b = update(&stage.send(MediaStageIntent::Play).view);
    let play = ws.send(playing_b.clone());
    assert!(pane(&play.view).is_playing);
    let click = |target: &MediaOpenTarget| WorkspaceIntent::DoubleClickMedia {
        tab_id: tab.clone(),
        pane_id: source.clone(),
        media: MediaPaneBinding::from(target),
    };
    let reused = ws.send(click(&c));
    assert!(!pane(&reused.view).is_playing);
    assert!(pane(&reused.view).awaiting_stage_open);
    let _ = stage.send(MediaStageIntent::Pause);
    let _ = stage.send(MediaStageIntent::OpenTarget { target: c.clone() });
    let restore_c = stage.send(MediaStageIntent::RestoreTarget {
        target: c,
        position_ms: 83_000,
    });
    assert_eq!(restore_c.view.restore_pending_position_ms, Some(83_000));
    let latest = ws.send(WorkspaceIntent::OpenCoordinatorMedia {
        tab_id: tab.clone(),
        pane_id: source.clone(),
        media: MediaPaneBinding::from(&d),
    });
    assert_eq!(pane(&latest.view).binding, Some(MediaPaneBinding::from(&d)));
    assert!(pane(&latest.view).awaiting_stage_open);
    assert!(!pane(&latest.view.for_restart_recovery()).awaiting_stage_open);
    assert!(
        !serde_json::to_string(&latest.view)
            .unwrap()
            .contains("awaiting_stage_open")
    );
    let repeated = ws.send(click(&d));
    assert!(pane(&repeated.view).awaiting_stage_open);
    for stale in [playing_b, update(&restore_c.view)] {
        let ignored = ws.send(stale);
        assert_eq!(ignored.view, repeated.view);
        assert!(ignored.step.effects.is_empty());
        assert!(ignored.step.facts.is_empty());
    }

    let zero = stage.send(MediaStageIntent::OpenSequence {
        sequence: MediaSequence::Flat {
            items: vec![b.clone(), d.clone()],
        },
        group_index: 0,
        member_index: 1,
    });
    let confirmed = ws.send(zero.view.to_workspace_stage_update(tab, false).unwrap());
    let current = pane(&confirmed.view);
    assert!(!current.awaiting_stage_open);
    assert_eq!(current.position_ms, 0);
    assert_eq!(current.binding, pane(&latest.view).binding);
    // The host can reuse an already open stage without publishing another frame.
    d.title = "Renamed".into();
    let same = ws.send(click(&d));
    assert!(!pane(&same.view).awaiting_stage_open);
    // The live stage still carries the old title. A seek must only update progress.
    let seek = stage.send(MediaStageIntent::Seek { target_ms: 9_000 });
    assert!(seek.view.position_is_explicit);
    let progress = ws.send(seek.view.to_workspace_stage_update(tab, false).unwrap());
    assert_eq!(pane(&progress.view).position_ms, 9_000);
    assert_eq!(
        pane(&progress.view).binding,
        Some(MediaPaneBinding::from(&d))
    );
    assert_eq!(progress.view.tabs[tab].title, same.view.tabs[tab].title);
    assert!(progress.step.effects.iter().any(|effect| matches!(effect,
        Effect::Run { work: WorkspaceWork::PersistWorkspace { snapshot }, .. }
            if pane(snapshot) == pane(&progress.view)
    )));
    let back = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        pane(&ws.send(update(&back.view)).view).binding,
        Some(MediaPaneBinding::from(&b))
    );

    let playing = stage.send(MediaStageIntent::Play);
    let _ = ws.send(update(&playing.view));
    let left = ws.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_RECENT_IMPORTS.into(),
    });
    assert!(pane(&left.view).was_playing_before_leave);
    let replaced = ws.send(click(&d));
    assert!(!pane(&replaced.view).was_playing_before_leave);
    let returned = ws.send(WorkspaceIntent::SelectTab {
        tab_id: tab.clone(),
    });
    assert!(!returned.step.effects.iter().any(|effect| matches!(
        effect,
        Effect::Run {
            work: WorkspaceWork::ResumeMediaPane { .. },
            ..
        }
    )));
}

#[test]
fn workspace_late_pane_focus_cannot_override_tab_selection() {
    let mut store = Store::new(WorkspaceSession::new("ws-focus"));
    let initial = store.state().view();
    let recent = first_pane_id(&initial.tabs[TAB_RECENT_IMPORTS].root);
    let rated = first_pane_id(&initial.tabs[TAB_RATED].root);
    assert_eq!(initial.focused_pane_id.as_ref(), Some(&recent));

    let selected = store.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_RATED.into(),
    });
    assert_eq!(selected.view.focused_pane_id.as_ref(), Some(&rated));

    let delayed = store.send(WorkspaceIntent::FocusPane {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent,
    });
    assert_eq!(delayed.view.active_tab_id, TAB_RATED);
    assert_eq!(delayed.view.focused_pane_id.as_ref(), Some(&rated));
}

#[test]
fn workspace_restoring_context_drops_the_search_result_inspector() {
    let mut store = Store::new(WorkspaceSession::new("ws-search"));
    let initial = store.state().view();
    let pane_id = first_pane_id(&initial.tabs[TAB_RECENT_IMPORTS].root);
    let selected = store.send(WorkspaceIntent::SingleClickRow {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: pane_id.clone(),
        selection: PaneInspectorSelection {
            row_id: "search-b".into(),
            item_id: None,
            work_id: Some("b".into()),
            file_id: None,
        },
    });
    let view = selected.view.tabs[TAB_RECENT_IMPORTS]
        .root
        .find_pane(&pane_id)
        .unwrap()
        .as_view()
        .unwrap();
    assert!(view.inspector.is_some());
    let restored = store.send(WorkspaceIntent::UpdateViewContext {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: pane_id.clone(),
        context: ViewPaneContext {
            selection: Some("original-a".into()),
            ..view.context.clone()
        },
    });
    let view = restored.view.tabs[TAB_RECENT_IMPORTS]
        .root
        .find_pane(&pane_id)
        .unwrap()
        .as_view()
        .unwrap();
    assert_eq!(view.context.selection.as_deref(), Some("original-a"));
    assert!(view.inspector.is_none());
}

#[test]
fn workspace_stacked_switch_focuses_only_a_current_visible_choice() {
    let mut store = Store::new(WorkspaceSession::new("ws-stacked"));
    let initial = store.state().view();
    let a = first_pane_id(&initial.tabs[TAB_RECENT_IMPORTS].root);
    let b = first_pane_id(&initial.tabs[TAB_RATED].root);
    let _ = store.send(WorkspaceIntent::SplitPaneAtEdge {
        source_tab_id: TAB_RATED.into(),
        source_pane_id: b.clone(),
        target_tab_id: TAB_RECENT_IMPORTS.into(),
        target_pane_id: a.clone(),
        edge: DropEdge::Right,
    });
    let bounds = Rect {
        x: 0.0,
        y: 0.0,
        width: 490.0,
        height: 500.0,
    };
    let chrome = LayoutChrome::net();
    let before = store.state().compute_active_layout(bounds, chrome).unwrap();
    let stack = &before.degradation.stacked_subtrees[0];
    assert_eq!(stack.active_pane_id, a);
    let select = |split_id: &str, pane_id: &str| WorkspaceIntent::SelectStackedPane {
        tab_id: TAB_RECENT_IMPORTS.into(),
        split_id: split_id.into(),
        pane_id: pane_id.into(),
    };
    let switched = store.send(select(&stack.split_id, &b));
    assert_eq!(switched.view.focused_pane_id.as_ref(), Some(&b));
    assert_eq!(
        switched.view.active_audio_pane_id,
        initial.active_audio_pane_id
    );
    let after = store.state().compute_active_layout(bounds, chrome).unwrap();
    assert!(after.panes[&a].degradation.stacked_hidden);
    assert!(!after.panes[&b].degradation.stacked_hidden);

    let stale = store.send(select("removed-split", &a));
    assert_eq!(stale.view.focused_pane_id.as_ref(), Some(&b));
    let other = store.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_NATIVE.into(),
    });
    let late = store.send(select(&stack.split_id, &a));
    assert_eq!(late.view.focused_pane_id, other.view.focused_pane_id);
    assert_eq!(
        late.view.tabs[TAB_RECENT_IMPORTS].stacked_selections[&stack.split_id],
        b
    );
}

#[test]
fn workspace_dual_playback_audio_ownership_ordering() {
    let mut store = Store::new(WorkspaceSession::new("ws-audio"));

    let recent_pane_id = first_pane_id(&store.state().view().tabs[TAB_RECENT_IMPORTS].root);
    let rated_pane_id = first_pane_id(&store.state().view().tabs[TAB_RATED].root);

    let t_open1 = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane_id,
        media: sample_media_binding("w1", "f1", "Clip 1", MediaItemKind::Video),
    });
    let (split_tab_id, view_pane_id, media_1_id) = t_open1
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                view_pane_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), view_pane_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();

    let t_open2 = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RATED.into(),
        pane_id: rated_pane_id,
        media: sample_media_binding("w2", "f2", "Clip 2", MediaItemKind::Video),
    });
    let (split_tab_2, media_2_id) = t_open2
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();

    // Move media_2_id into split_tab_id at Bottom edge -> stable pane_id preserved!
    let merged = store.send(WorkspaceIntent::SplitPaneAtEdge {
        source_tab_id: split_tab_2,
        source_pane_id: media_2_id.clone(),
        target_tab_id: split_tab_id.clone(),
        target_pane_id: media_1_id.clone(),
        edge: DropEdge::Bottom,
    });
    assert!(merged.step.facts.iter().any(|f| matches!(
        f,
        WorkspaceFact::PaneTreeReorganized { preserved_pane_ids, .. }
            if preserved_pane_ids.contains(&media_1_id) && preserved_pane_ids.contains(&media_2_id)
    )));

    let _ = store.send(WorkspaceIntent::SelectTab {
        tab_id: split_tab_id.clone(),
    });
    let _ = store.send(WorkspaceIntent::ActivateAudioPane {
        tab_id: split_tab_id.clone(),
        pane_id: media_1_id.clone(),
    });
    assert_eq!(
        store.state().view().active_audio_pane_id.as_deref(),
        Some(media_1_id.as_str())
    );

    // Clicking list pane MUST NOT change active_audio_pane_id!
    let focus_list = store.send(WorkspaceIntent::FocusPane {
        tab_id: split_tab_id.clone(),
        pane_id: view_pane_id.clone(),
    });
    assert_eq!(focus_list.view.focused_pane_id, Some(view_pane_id));
    assert_eq!(
        focus_list.view.active_audio_pane_id.as_deref(),
        Some(media_1_id.as_str())
    );

    // Manually mute media_2_id, then switch audio focus to media_2_id:
    // MUST emit MuteAudioPane(media_1) STRICTLY BEFORE ApplyAudioState(media_2, effective_muted=true)!
    let _ = store.send(WorkspaceIntent::SetMediaVolume {
        tab_id: split_tab_id.clone(),
        pane_id: media_2_id.clone(),
        volume: 0.65,
    });
    let _ = store.send(WorkspaceIntent::SetMediaUserMuted {
        tab_id: split_tab_id.clone(),
        pane_id: media_2_id.clone(),
        muted: true,
    });

    let switch = store.send(WorkspaceIntent::ActivateAudioPane {
        tab_id: split_tab_id.clone(),
        pane_id: media_2_id.clone(),
    });
    let audio_ops: Vec<&WorkspaceWork> = switch
        .step
        .effects
        .iter()
        .filter_map(|e| match e {
            Effect::Run { work, .. }
                if matches!(
                    work,
                    WorkspaceWork::MuteAudioPane { .. } | WorkspaceWork::ApplyAudioState { .. }
                ) =>
            {
                Some(work)
            }
            _ => None,
        })
        .collect();
    assert_eq!(audio_ops.len(), 2);
    assert_eq!(
        audio_ops[0],
        &WorkspaceWork::MuteAudioPane {
            pane_id: media_1_id
        },
        "Mute(old) MUST precede Apply(new)!"
    );
    assert_eq!(
        audio_ops[1],
        &WorkspaceWork::ApplyAudioState {
            pane_id: media_2_id.clone(),
            volume: 0.65,
            effective_muted: true,
        }
    );

    // Switching media_2_id to an Image immediately stops its audio track!
    let to_img = store.send(WorkspaceIntent::UpdateMediaKind {
        tab_id: split_tab_id,
        pane_id: media_2_id.clone(),
        media_kind: MediaItemKind::Image,
    });
    assert!(to_img.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: WorkspaceWork::StopAudioTrack { pane_id },
            ..
        } if pane_id == &media_2_id
    )));
    assert_eq!(to_img.view.active_audio_pane_id, None);
}

// ============================================================================
// 10. Split-tab lifecycle, leave/return pause/resume, restart recovery, sidebar
// ============================================================================

#[test]
fn workspace_split_tab_lifecycle_leave_return_restart_and_sidebar() {
    let mut store = Store::new(WorkspaceSession::new("ws-life"));
    let snap0 = store.state().view();

    // Default sidebar layout matches §02 & A01:
    assert_eq!(snap0.active_tab_id, TAB_RECENT_IMPORTS);
    assert_eq!(snap0.fixed_bottom.len(), 2);
    assert_eq!(
        snap0.tabs[TAB_SUBSCRIPTIONS].pin_state,
        SidebarPinState::IconOnly
    );
    assert_eq!(
        snap0.tabs[TAB_RECENT_IMPORTS].pin_state,
        SidebarPinState::IconOnly
    );
    assert_eq!(snap0.tabs[TAB_RATED].pin_state, SidebarPinState::IconOnly);
    assert_eq!(snap0.tabs[TAB_NATIVE].pin_state, SidebarPinState::Normal);
    assert_eq!(
        snap0.tabs[TAB_IMPORTED_FILE].pin_state,
        SidebarPinState::Normal
    );
    assert_eq!(snap0.tabs[TAB_STASH].pin_state, SidebarPinState::Normal);
    assert_eq!(snap0.tabs[TAB_SIMILAR].pin_state, SidebarPinState::Normal);

    // Single click updates ONLY local pane inspector (sidebar & active tab untouched).
    let recent_pane_id = first_pane_id(&snap0.tabs[TAB_RECENT_IMPORTS].root);
    let sc = store.send(WorkspaceIntent::SingleClickRow {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane_id.clone(),
        selection: PaneInspectorSelection {
            row_id: "w-1".into(),
            item_id: Some("w-1".into()),
            work_id: Some("w-1".into()),
            file_id: Some("f-1".into()),
        },
    });
    assert_eq!(sc.view.active_tab_id, TAB_RECENT_IMPORTS);
    assert!(sc.step.effects.is_empty());

    // Double-click media from independent tab -> creates ONE Unpinned split tab cloning view context!
    let dc1 = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane_id,
        media: sample_media_binding("w-1", "f-1", "Alpha Video", MediaItemKind::Video),
    });
    let (split_id, split_view_pane, split_media_pane) = dc1
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                view_pane_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), view_pane_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        dc1.view.tabs[&split_id].pin_state,
        SidebarPinState::Unpinned
    );
    assert_eq!(
        dc1.view.tabs[&split_id].title,
        "Recent Imports + Alpha Video"
    );
    assert!(dc1.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: WorkspaceWork::CloneViewSession { .. },
            ..
        }
    )));

    // Double-click inside split tab with unpinned player -> REUSES existing player!
    let dc_reuse = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: split_id.clone(),
        pane_id: split_view_pane.clone(),
        media: sample_media_binding("w-2", "f-2", "Beta Video", MediaItemKind::Video),
    });
    assert!(dc_reuse.step.facts.iter().any(|f| matches!(
        f,
        WorkspaceFact::PlayerReused { media_pane_id, .. } if media_pane_id == &split_media_pane
    )));

    // Pin player (`player_pinned = true`), mark playing at 42_000 ms, then double-click -> new split tab!
    let _ = store.send(WorkspaceIntent::SetPlayerPinned {
        tab_id: split_id.clone(),
        pane_id: split_media_pane.clone(),
        pinned: true,
    });
    let _ = store.send(WorkspaceIntent::UpdateMediaPlayback {
        tab_id: split_id.clone(),
        pane_id: split_media_pane.clone(),
        position_ms: 42_000,
        is_playing: true,
    });
    let dc_pinned = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: split_id.clone(),
        pane_id: split_view_pane,
        media: sample_media_binding("w-3", "f-3", "Gamma Video", MediaItemKind::Video),
    });
    let split_id_2 = dc_pinned
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned { tab_id, .. } => Some(tab_id.clone()),
            _ => None,
        })
        .expect("pinned player MUST spawn new Unpinned split tab");
    assert_ne!(split_id_2, split_id);
    assert!(dc_pinned.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: WorkspaceWork::PauseMediaPane { pane_id },
            ..
        } if pane_id == &split_media_pane
    )));

    // Switching back to `split_id` MUST resume ONLY playing pane at 42_000 ms!
    let back = store.send(WorkspaceIntent::SelectTab {
        tab_id: split_id.clone(),
    });
    assert!(back.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: WorkspaceWork::ResumeMediaPane {
                pane_id,
                position_ms: 42_000
            },
            ..
        } if pane_id == &split_media_pane
    )));

    // Process restart recovery MUST force `was_playing_before_leave = false` and `is_playing = false`!
    let persisted = back.view.for_restart_recovery();
    let restarted = WorkspaceSession::from_persisted_snapshot(persisted);
    let restored_pane = restarted.view().tabs[&split_id]
        .root
        .find_pane(&split_media_pane)
        .unwrap()
        .clone();
    let PaneKind::Media(restored_media) = restored_pane.kind else {
        panic!("expected Media pane");
    };
    assert!(!restored_media.is_playing);
    assert!(!restored_media.was_playing_before_leave);
    assert_eq!(restored_media.position_ms, 42_000);

    // Closing background tab (`split_id_2`) MUST keep current focus on `split_id`!
    let close_bg = store.send(WorkspaceIntent::CloseTab { tab_id: split_id_2 });
    assert_eq!(close_bg.view.active_tab_id, split_id);

    // Closing active split tab returns to source independent tab (`recent_imports`)!
    let close_active = store.send(WorkspaceIntent::CloseTab { tab_id: split_id });
    assert_eq!(close_active.view.active_tab_id, TAB_RECENT_IMPORTS);
}

// ============================================================================
// 11. ViewEditorSession: isolated draft, validation, mount confirm, OCC, SaveAs
// ============================================================================

#[test]
fn view_editor_isolated_draft_validation_mount_confirm_occ_and_save_as() {
    let mut base_spec = preset_spec("similar");
    let (mount_def, mount_query) =
        trove_core::library::views::presets::similar_media_program().unwrap();
    base_spec.mount = Some(ViewMountSpec {
        definition: mount_def,
        matching: mount_query,
        subroot: Vec::new(),
        publish: false,
    });
    let record = ViewRecord {
        item_id: "view-sim-1".into(),
        spec: base_spec,
        enabled: true,
    };

    let mut store = Store::new(ViewEditorSession::from_record(
        &record,
        Some(ver(5)),
        EditorPermissions::default(),
    ));

    // Live-field sort (`run.rate`) MUST fail validation!
    let _ = store.send(ViewEditorIntent::AddOrder {
        order: ScopedOrder {
            scope: Vec::new(),
            kind: OrderKind::Field {
                field: "run.rate".into(),
                direction: OrderDirection::Desc,
            },
        },
    });
    assert!(!store.state().view().validation_errors.is_empty());
    let blocked = store.send(ViewEditorIntent::Save {
        command_id: "cmd-invalid".into(),
    });
    assert!(blocked.step.effects.is_empty());
    assert!(
        blocked
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
    );

    // Remove invalid order -> valid again.
    let invalid_idx = store.state().view().draft.query.orders.len() - 1;
    let _ = store.send(ViewEditorIntent::RemoveOrder { index: invalid_idx });
    assert!(store.state().view().validation_errors.is_empty());

    // Source change impact detects incompatible predicates cleanly!
    let mut works_editor = Store::new(ViewEditorSession::for_new_spec(
        preset_spec("recent_imports"),
        EditorPermissions::default(),
    ));
    let _ = works_editor.send(ViewEditorIntent::AddMinStarsFilter { min_stars: 4 });
    let changed = works_editor.send(ViewEditorIntent::ChangeSource {
        source: ViewSource::Similar,
    });
    assert!(!changed.view.source_change_impact.is_empty());

    // ReRandomize generates new seed and triggers isolated preview!
    let rand_idx = store
        .state()
        .view()
        .draft
        .query
        .orders
        .iter()
        .position(|o| matches!(o.kind, OrderKind::Random { .. }))
        .expect("similar preset has a Random order");
    let rerand = store.send(ViewEditorIntent::ReRandomize {
        order_index: rand_idx,
        new_seed: Some("seed-deterministic-99".into()),
    });
    let preview_tid = match &rerand.step.effects[0] {
        Effect::Run {
            id,
            work: ViewEditorWork::RunIsolatedPreview { .. },
        } => *id,
        other => panic!("expected RunIsolatedPreview, got {other:?}"),
    };

    // Preview reports mount_plan_digest change -> Save MUST require ConfirmMountChanges!
    let expected_digest = store.state().draft().mount_plan_digest().unwrap();
    let preview_done = store.receive(
        preview_tid,
        ViewEditorReply::PreviewReady {
            preview: Box::new(ViewPreviewResult {
                sections: Vec::new(),
                rows: Vec::new(),
                total_rows: 12,
                mount_diff: Some(MountDiffPreview {
                    current_digest: Some("dig-old".into()),
                    proposed_digest: expected_digest,
                    mount_changed: true,
                    publish_changed: false,
                    added_paths: Vec::new(),
                    removed_paths: Vec::new(),
                    renamed_paths: Vec::new(),
                    conflicts: Vec::new(),
                    truncated: false,
                    requires_confirmation: true,
                }),
            }),
        },
    );
    assert!(preview_done.view.mount_confirmation_required);

    let save_blocked = store.send(ViewEditorIntent::Save {
        command_id: "cmd-save-1".into(),
    });
    assert!(save_blocked.step.effects.is_empty());
    assert!(
        save_blocked
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::MountConfirmationRequired { .. }))
    );

    // Confirm mount changes -> Save now dispatches with expected_version = v5!
    let _ = store.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    let save_go = store.send(ViewEditorIntent::Save {
        command_id: "cmd-save-2".into(),
    });
    let save_tid = match &save_go.step.effects[0] {
        Effect::Run {
            id,
            work: ViewEditorWork::SaveView {
                expected_version, ..
            },
        } => {
            assert_eq!(*expected_version, Some(ver(5)));
            *id
        }
        other => panic!("expected SaveView, got {other:?}"),
    };

    // OCC Conflict -> enters ConflictResolution (never blind overwrite!)
    let mut remote = record.clone();
    remote.spec.name = "Remote Edited".into();
    let conflicted = store.receive(
        save_tid,
        ViewEditorReply::SaveConflict {
            current_remote: Box::new(remote),
            remote_version: ver(6),
        },
    );
    assert!(matches!(
        conflicted.view.phase,
        ViewEditorPhase::Conflict { .. }
    ));

    // ResolveConflictRebaseRetry retries with expected_version = v6!
    let mut rebased = store.state().view().draft.clone();
    rebased.name = "Merged Name".into();
    let retry = store.send(ViewEditorIntent::ResolveConflictRebaseRetry {
        command_id: "cmd-save-3".into(),
        resolved_spec: Box::new(rebased),
    });
    let retry_tid = match &retry.step.effects[0] {
        Effect::Run {
            id,
            work: ViewEditorWork::SaveView {
                expected_version, ..
            },
        } => {
            assert_eq!(*expected_version, Some(ver(6)));
            *id
        }
        other => panic!("expected rebased SaveView, got {other:?}"),
    };
    let _ = store.receive(
        retry_tid,
        ViewEditorReply::Saved {
            record: Box::new(record.clone()),
            new_version: ver(7),
        },
    );

    // SaveAs strips mount and emits SavedAsNewView { open_unpinned_tab: true }!
    let save_as = store.send(
        ViewEditorIntent::SaveAs {
            command_id: None,
            new_name: "My Random Copy".into(),
        }
        .prepare_save_as(None, || "cmd-first".into()),
    );
    let save_as_tid = match &save_as.step.effects[0] {
        Effect::Run {
            id,
            work: ViewEditorWork::SaveAsView { spec, .. },
        } => {
            assert!(spec.mount.is_none(), "SaveAs MUST strip mount/publish!");
            assert_eq!(spec.name, "My Random Copy");
            *id
        }
        other => panic!("expected SaveAsView, got {other:?}"),
    };
    let mut copy_rec = record;
    copy_rec.item_id = "view-copy-99".into();
    copy_rec.spec.name = "My Random Copy".into();
    copy_rec.spec.mount = None;
    assert!(validate_view_spec(&copy_rec.spec).is_ok());
    let done_as = store.receive(
        save_as_tid,
        ViewEditorReply::SavedAs {
            record: Box::new(copy_rec),
            new_version: ver(8),
        },
    );
    assert!(done_as.step.facts.iter().any(|f| matches!(
        f,
        ViewEditorFact::SavedAsNewView {
            open_unpinned_tab: true,
            ..
        }
    )));
}

// ============================================================================
// 12. MediaStageSession: B03 nav, re-randomize identity, stale gen, close drain
// ============================================================================

#[test]
fn direct_image_open_attaches_neighbors_without_reopening_or_replacing_the_reader() {
    let mut stage = Store::new(MediaStageSession::new("images"));
    let first = sample_media_target("first", Some("work"), MediaItemKind::Image);
    let next = sample_media_target("next", Some("work"), MediaItemKind::Image);
    let opened = stage.send(MediaStageIntent::OpenTarget {
        target: first.clone(),
    });
    assert!(opened.view.needs_sequence);
    let generation = opened.view.media_generation;
    let attach = |media_generation| MediaStageIntent::AttachSequenceWindow {
        media_generation,
        window: Box::new(MediaSequenceWindow::from_sequence(MediaSequence::Flat {
            items: vec![first.clone(), next.clone()],
        })),
    };
    let stale = stage.send(attach(generation + 1));
    assert!(stale.view.next_image.is_none());
    let ready = stage.send(attach(generation));
    assert!(ready.step.effects.is_empty());
    assert_eq!(ready.view.current_target.as_ref(), Some(&first));
    assert_eq!(ready.view.next_image.as_ref(), Some(&next));
    assert!(!ready.view.needs_sequence);
    let advanced = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(advanced.view.current_target.as_ref(), Some(&next));
    let late = stage.send(attach(generation));
    assert_eq!(late.view.current_target.as_ref(), Some(&next));
    assert_eq!(late.view.media_generation, advanced.view.media_generation);
}

#[test]
fn delayed_workspace_restore_never_supersedes_a_direct_open() {
    let mut stage = Store::new(MediaStageSession::new("images"));
    let first = sample_media_target("first", Some("work"), MediaItemKind::Image);
    let next = sample_media_target("next", Some("work"), MediaItemKind::Image);
    let opened = stage.send(MediaStageIntent::OpenTarget {
        target: first.clone(),
    });
    let generation = opened.view.media_generation;
    let mut persisted = first.clone();
    persisted.session_id = "workspace-tab".into();
    let restore = || MediaStageIntent::RestoreTarget {
        target: persisted.clone(),
        position_ms: 0,
    };
    let late = stage.send(restore());
    assert!(late.step.effects.is_empty());
    assert!(late.view.needs_sequence);
    assert_eq!(late.view.media_generation, generation);
    assert_eq!(late.view.current_target.as_ref(), Some(&first));
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    let ready = stage.send(MediaStageIntent::AttachSequenceWindow {
        media_generation: generation,
        window: Box::new(MediaSequenceWindow::from_sequence(MediaSequence::Flat {
            items: vec![first.clone(), next.clone()],
        })),
    });
    assert_eq!(ready.view.current_target.as_ref(), Some(&next));
    let stale = stage.send(restore());
    assert!(stale.step.effects.is_empty());
    assert_eq!(stale.view.current_target.as_ref(), Some(&next));
}

#[test]
fn exact_video_restore_arms_the_open_reader_without_replacing_its_neighbors() {
    let mut stage = Store::new(MediaStageSession::new("video"));
    let target = sample_media_target("clip", Some("work"), MediaItemKind::Video);
    let opened = stage.send(MediaStageIntent::OpenTarget {
        target: target.clone(),
    });
    let generation = opened.view.media_generation;
    let restore = |target| MediaStageIntent::RestoreTarget {
        target,
        position_ms: 42_000,
    };
    let mut stale_target = target.clone();
    stale_target.query_generation += 1;
    let stale = stage.send(restore(stale_target));
    assert_eq!(stale.view.restore_pending_position_ms, None);

    let restored = stage.send(restore(target.clone()));
    assert!(restored.step.effects.is_empty());
    assert_eq!(restored.view.media_generation, generation);
    assert!(restored.view.needs_sequence);
    assert_eq!(restored.view.target_position_ms, 42_000);
    assert_eq!(restored.view.restore_pending_position_ms, Some(42_000));
    let ready = stage.send(MediaStageIntent::ObserveBackendReady {
        media_generation: generation,
        duration_ms: Some(60_000),
    });
    assert!(ready.step.effects.iter().any(|effect| matches!(
        effect,
        Effect::Run {
            work: MediaStageWork::SeekMedia {
                target_ms: 42_000,
                ..
            },
            ..
        }
    )));
    let _ = stage.send(MediaStageIntent::Seek { target_ms: 0 });
    let late = stage.send(restore(target));
    assert_eq!(late.view.target_position_ms, 0);
    assert_eq!(late.view.restore_pending_position_ms, None);
    assert!(late.step.effects.is_empty());
}

#[test]
fn direct_open_reuses_only_an_exact_anchor_in_the_same_query() {
    let first = sample_media_target("first", Some("work"), MediaItemKind::Image);
    let next = sample_media_target("next", Some("work"), MediaItemKind::Image);
    for change in ["none", "session", "generation", "hash", "size", "binding"] {
        let mut stage = Store::new(MediaStageSession::new("images"));
        let _ = stage.send(MediaStageIntent::OpenSequence {
            sequence: MediaSequence::Flat {
                items: vec![first.clone(), next.clone()],
            },
            group_index: 0,
            member_index: 1,
        });
        let mut target = first.clone();
        match change {
            "session" => target.session_id.push('2'),
            "generation" => target.query_generation += 1,
            "hash" => target.expected_hash.push('2'),
            "size" => target.expected_size += 1,
            "binding" => target.binding_id = None,
            _ => {}
        }
        let opened = stage.send(MediaStageIntent::OpenTarget { target });
        assert_eq!(opened.view.needs_sequence, change != "none", "{change}");
        assert_eq!(
            opened.view.next_image.as_ref(),
            (change == "none").then_some(&next),
            "{change}"
        );
    }
}

#[test]
fn direct_open_defers_one_navigation_until_the_matching_window_arrives() {
    let mut stage = Store::new(MediaStageSession::new("images"));
    let first = sample_media_target("first", Some("work"), MediaItemKind::Image);
    let next = sample_media_target("next", Some("work"), MediaItemKind::Image);
    let open = MediaStageIntent::OpenTarget {
        target: first.clone(),
    };
    let old = stage.send(open.clone()).view.media_generation;
    let _ = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    let generation = stage.send(open).view.media_generation;
    let attach = |media_generation| MediaStageIntent::AttachSequenceWindow {
        media_generation,
        window: Box::new(MediaSequenceWindow::from_sequence(MediaSequence::Flat {
            items: vec![first.clone(), next.clone()],
        })),
    };
    assert!(stage.send(attach(old)).view.needs_sequence);
    for _ in 0..2 {
        let waiting = stage.send(MediaStageIntent::NavigateNextItem {
            expected_open_id: stage.state().view().open_id,
        });
        assert!(waiting.view.boundary_notice.is_none());
        assert!(waiting.step.facts.is_empty());
    }
    assert!(
        stage
            .send(MediaStageIntent::SequenceUnavailable {
                media_generation: old
            })
            .view
            .needs_sequence
    );
    let advanced = stage.send(attach(generation));
    assert_eq!(advanced.view.current_target.as_ref(), Some(&next));
    assert_eq!(advanced.view.media_generation, generation + 1);
    assert!(advanced.view.boundary_notice.is_none());
    assert!(!advanced.view.needs_sequence);
    let end = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        end.view.boundary_notice,
        Some(BoundaryNotice::EndOfSequence)
    );
}

#[test]
fn close_discards_deferred_navigation_and_late_neighbors() {
    let mut stage = Store::new(MediaStageSession::new("images"));
    let first = sample_media_target("first", None, MediaItemKind::Image);
    let next = sample_media_target("next", None, MediaItemKind::Image);
    let opened = stage.send(MediaStageIntent::OpenTarget {
        target: first.clone(),
    });
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    let closing = stage.send(MediaStageIntent::Close);
    assert!(!closing.view.needs_sequence);
    let late = stage.send(MediaStageIntent::AttachSequenceWindow {
        media_generation: opened.view.media_generation,
        window: Box::new(MediaSequenceWindow::from_sequence(MediaSequence::Flat {
            items: vec![first, next],
        })),
    });
    assert_eq!(late.view, closing.view);
    assert!(late.step.effects.is_empty());
}

#[test]
fn navigation_is_bound_to_the_explicit_open_across_replay_and_pane_reuse() {
    let initial = MediaStageSession::new("same-pane");
    let recorded = serde_json::to_string(&initial).unwrap();
    let mut stage = Store::new(initial);
    let first = sample_media_target("first", Some("work"), MediaItemKind::Image);
    let second = sample_media_target("second", Some("work"), MediaItemKind::Video);
    let sequence = MediaSequence::Flat {
        items: vec![first.clone(), second.clone()],
    };
    let open = MediaStageIntent::OpenSequence {
        sequence: sequence.clone(),
        group_index: 0,
        member_index: 0,
    };
    let opened = stage.send(open.clone()).view;
    let mut replay = Store::new(serde_json::from_str::<MediaStageSession>(&recorded).unwrap());
    assert_eq!(replay.send(open.clone()).view, opened);
    let queued = MediaStageIntent::NavigateNextItem {
        expected_open_id: opened.open_id.clone(),
    };
    assert!(serde_json::from_str::<MediaStageIntent>(r#"{"kind":"navigate_next_item"}"#).is_err());
    let advanced = stage.send(queued.clone()).view;
    assert_eq!(advanced.current_target, Some(second.clone()));
    assert_eq!(advanced.open_id, opened.open_id);

    // A key already in transit must not move a new selection in the same query.
    let replaced = stage
        .send(MediaStageIntent::OpenTarget { target: first })
        .view;
    assert_ne!(replaced.open_id, opened.open_id);
    let stale = stage.send(queued.clone());
    assert_eq!(stale.view, replaced);
    assert!(stale.step.effects.is_empty() && stale.step.facts.is_empty());
    let reopened = stage.send(open.clone()).view;
    let repeated = stage.send(open.clone()).view;
    assert_ne!(reopened.open_id, repeated.open_id);
    let refreshed = stage
        .send(MediaStageIntent::UpdateSequence {
            sequence: sequence.clone(),
        })
        .view;
    assert_ne!(refreshed.open_id, repeated.open_id);
    let paged = stage
        .send(MediaStageIntent::UpdateSequenceWindow {
            window: Box::new(MediaSequenceWindow::from_sequence(sequence.clone())),
        })
        .view;
    assert_ne!(paged.open_id, refreshed.open_id);
    let restored = stage
        .send(MediaStageIntent::RestoreSequence {
            sequence,
            group_index: 0,
            member_index: 0,
            position_ms: 0,
        })
        .view;
    assert_ne!(restored.open_id, paged.open_id);
    assert_eq!(stage.send(queued.clone()).view, restored);

    let mut reused = Store::new(MediaStageSession::new("same-pane"));
    let fresh = reused.send(open).view;
    assert_eq!(fresh.media_generation, opened.media_generation);
    assert_ne!(fresh.open_id, opened.open_id);
    let stale = reused.send(queued);
    assert_eq!(stale.view, fresh);
    assert!(stale.step.effects.is_empty() && stale.step.facts.is_empty());
}

#[test]
fn direct_open_defers_work_navigation_and_settles_missing_neighbors() {
    let mut stage = Store::new(MediaStageSession::new("images"));
    let first = sample_media_target("first", Some("a"), MediaItemKind::Image);
    let next = sample_media_target("next", Some("b"), MediaItemKind::Image);
    let open = MediaStageIntent::OpenTarget {
        target: next.clone(),
    };
    let generation = stage.send(open.clone()).view.media_generation;
    let _ = stage.send(MediaStageIntent::NavigateNextWork {
        expected_open_id: stage.state().view().open_id,
    });
    let failed = stage.send(MediaStageIntent::SequenceUnavailable {
        media_generation: generation,
    });
    assert!(!failed.view.needs_sequence);
    assert!(failed.view.boundary_notice.is_none());
    let generation = stage.send(open).view.media_generation;
    let waiting = stage.send(MediaStageIntent::NavigatePrevWork {
        expected_open_id: stage.state().view().open_id,
    });
    assert_ne!(failed.view.open_id, waiting.view.open_id);
    let pending = stage.state().clone();
    let stale = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: failed.view.open_id,
    });
    assert_eq!(stage.state(), &pending);
    assert!(stale.step.effects.is_empty() && stale.step.facts.is_empty());
    assert!(waiting.view.boundary_notice.is_none());
    let groups = [first.clone(), next]
        .into_iter()
        .map(|target| WorkMediaGroup {
            work_id: target.work_id.clone().unwrap(),
            title: target.title.clone(),
            rating100: None,
            members: vec![target],
        })
        .collect();
    let advanced = stage.send(MediaStageIntent::AttachSequenceWindow {
        media_generation: generation,
        window: Box::new(MediaSequenceWindow::from_sequence(MediaSequence::Works {
            groups,
        })),
    });
    assert_eq!(advanced.view.open_id, waiting.view.open_id);
    assert_eq!(advanced.view.current_target.as_ref(), Some(&first));
}

#[test]
fn single_item_sequences_restores_and_sourceless_targets_do_not_wait_for_neighbors() {
    let mut stage = Store::new(MediaStageSession::new("images"));
    let mut target = sample_media_target("first", None, MediaItemKind::Image);
    let single = stage.send(MediaStageIntent::OpenSequence {
        sequence: MediaSequence::Flat {
            items: vec![target.clone()],
        },
        group_index: 0,
        member_index: 0,
    });
    assert!(!single.view.needs_sequence);
    let end = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        end.view.boundary_notice,
        Some(BoundaryNotice::EndOfSequence)
    );
    let restored = stage.send(MediaStageIntent::RestoreTarget {
        target: target.clone(),
        position_ms: 0,
    });
    assert!(!restored.view.needs_sequence);
    target.session_id.clear();
    let standalone = stage.send(MediaStageIntent::OpenTarget { target });
    assert!(!standalone.view.needs_sequence);
}

#[test]
fn media_open_without_duration_publishes_the_confirmed_reader_once() {
    let mut stage = rust_state::Hub::new(MediaStageSession::new("opening"));
    let opening = stage.apply(
        rust_state::Input::Send(MediaStageIntent::RestoreTarget {
            target: sample_media_target("file", Some("work"), MediaItemKind::Video),
            position_ms: 0,
        }),
        1,
    );
    assert_eq!(opening.view.active_media_generation, None);
    let id = opening
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    MediaStageWork::OpenMedia {
                        media_generation: 1,
                        ..
                    },
            } => Some(*id),
            _ => None,
        })
        .expect("opening the first reader");
    let opened = |media_generation| MediaStageReply::MediaOpened {
        media_generation,
        duration_ms: None,
    };
    let wrong = stage.complete(id, opened(2), 2);
    assert_eq!(wrong.step.admission, Admission::InvalidReply);
    assert!(!wrong.changed);
    assert_eq!(wrong.view.active_media_generation, None);
    let ready = stage.complete(id, opened(1), 3);
    assert!(ready.changed);
    assert_eq!(ready.revision, opening.revision + 1);
    assert_eq!(ready.view.active_media_generation, Some(1));
    assert_eq!(ready.view.playback_intent, PlaybackIntent::Paused);
    assert_eq!(ready.view.duration_ms, None);
    let duplicate = stage.complete(id, opened(1), 4);
    assert_eq!(duplicate.step.admission, Admission::Stale);
    assert!(!duplicate.changed);
    let close = stage.apply(rust_state::Input::Send(MediaStageIntent::Close), 5);
    assert_eq!(close.view.active_media_generation, None);
}

#[test]
fn media_stage_navigation_rerandomize_stale_rejection_retry_and_close_drain() {
    let seq = MediaSequence::Works {
        groups: vec![
            WorkMediaGroup {
                work_id: "w1".into(),
                title: "Work 1".into(),
                rating100: None,
                members: vec![
                    sample_media_target("w1-m1", Some("w1"), MediaItemKind::Video),
                    sample_media_target("w1-m2", Some("w1"), MediaItemKind::Image),
                ],
            },
            WorkMediaGroup {
                work_id: "w2".into(),
                title: "Work 2".into(),
                rating100: Some(80),
                members: vec![sample_media_target(
                    "w2-m1",
                    Some("w2"),
                    MediaItemKind::Video,
                )],
            },
        ],
    };

    let mut store = Store::new(MediaStageSession::new("media-1"));

    // First open MUST start Paused (B03).
    let open = store.send(MediaStageIntent::OpenSequence {
        sequence: seq,
        group_index: 0,
        member_index: 0,
    });
    assert_eq!(open.view.playback_intent, PlaybackIntent::Paused);
    assert_eq!(open.view.media_generation, 1);

    // Hit start boundary on NavigatePrevItem -> emits BoundaryNotice!
    let start_b = store.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: store.state().view().open_id,
    });
    assert!(start_b.step.facts.iter().any(|f| matches!(
        f,
        MediaStageFact::HitBoundary {
            notice: BoundaryNotice::StartOfSequence,
            ..
        }
    )));

    // Start playing, then NavigateNextItem -> preserves Playing intent across item switches
    // and emits RetireNativeMedia + StopAudio for generation 1 before opening generation 2!
    let _ = store.send(MediaStageIntent::Play);
    let next1 = store.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: store.state().view().open_id,
    });
    assert_eq!(next1.view.media_generation, 2);
    assert_eq!(next1.view.current_target.as_ref().unwrap().file_id, "w1-m2");
    assert_eq!(next1.view.playback_intent, PlaybackIntent::Playing);
    let stop1_id = next1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::StopAudio { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("switching away from active video must emit StopAudio");
    let retire1_id = next1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::RetireNativeMedia { generation: 1, .. },
            } => Some(*id),
            _ => None,
        })
        .expect("switching away from active gen 1 must emit RetireNativeMedia");
    let _ = store.receive(stop1_id, MediaStageReply::AudioStopped { error: None });
    let opened2 = store.receive(
        retire1_id,
        MediaStageReply::NativeMediaRetired {
            generation: 1,
            error: None,
        },
    );
    assert!(opened2.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: MediaStageWork::OpenMedia {
                media_generation: 2,
                target,
                ..
            },
            ..
        } if target.file_id == "w1-m2"
    )));

    // NavigateNextItem again wraps from w1's last member to w2's first member!
    let next2 = store.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: store.state().view().open_id,
    });
    assert_eq!(next2.view.current_target.as_ref().unwrap().file_id, "w2-m1");
    let retire2_id = next2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::RetireNativeMedia { generation: 2, .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected RetireNativeMedia for gen 2");
    let _ = store.receive(
        retire2_id,
        MediaStageReply::NativeMediaRetired {
            generation: 2,
            error: None,
        },
    );

    // NavigatePrevWork jumps to w1's first member (`w1-m1`)!
    let prev_w = store.send(MediaStageIntent::NavigatePrevWork {
        expected_open_id: store.state().view().open_id,
    });
    assert_eq!(
        prev_w.view.current_target.as_ref().unwrap().file_id,
        "w1-m1"
    );
    let stop3_id = prev_w
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::StopAudio { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected StopAudio for gen 3 video");
    let retire3_id = prev_w
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::RetireNativeMedia { generation: 3, .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected RetireNativeMedia for gen 3");
    let _ = store.receive(stop3_id, MediaStageReply::AudioStopped { error: None });
    let _ = store.receive(
        retire3_id,
        MediaStageReply::NativeMediaRetired {
            generation: 3,
            error: None,
        },
    );
    let cur_gen = prev_w.view.media_generation;

    // Observe valid position, then re-randomize sequence order [w2, w1]:
    // MUST keep playing w1-m1 at its position AND resolve successor by stable identity!
    let _ = store.send(MediaStageIntent::ObservePosition {
        media_generation: cur_gen,
        position_ms: 5_500,
        duration_ms: Some(12_000),
    });
    let reordered = MediaSequence::Works {
        groups: vec![
            WorkMediaGroup {
                work_id: "w2".into(),
                title: "Work 2".into(),
                rating100: Some(80),
                members: vec![sample_media_target(
                    "w2-m1",
                    Some("w2"),
                    MediaItemKind::Video,
                )],
            },
            WorkMediaGroup {
                work_id: "w1".into(),
                title: "Work 1".into(),
                rating100: None,
                members: vec![
                    sample_media_target("w1-m1", Some("w1"), MediaItemKind::Video),
                    sample_media_target("w1-m2", Some("w1"), MediaItemKind::Image),
                ],
            },
        ],
    };
    let upd = store.send(MediaStageIntent::UpdateSequence {
        sequence: reordered,
    });
    assert_eq!(upd.view.current_target.as_ref().unwrap().file_id, "w1-m1");
    assert_eq!(upd.view.position_ms, 5_500);
    assert_eq!(upd.view.group_index, Some(1));

    // Stale frame/position/error from old generation MUST be strictly rejected!
    let stale_frame = store.send(MediaStageIntent::ObserveFrame {
        media_generation: 1,
        position_ms: 99_999,
    });
    assert_eq!(stale_frame.view.position_ms, 5_500);
    assert!(stale_frame.step.facts.iter().any(|f| matches!(
        f,
        MediaStageFact::StaleObservationRejected {
            observed_generation: 1,
            ..
        }
    )));

    // Read error keeps current target & position and offers RetryCurrent (NEVER silently skips!).
    let err_step = store.send(MediaStageIntent::ObserveError {
        media_generation: cur_gen,
        error: MediaStageError {
            kind: MediaStageErrorKind::VersionChanged,
            message: "hash mismatch".into(),
            error_id: None,
            can_retry_in_place: true,
        },
    });
    assert!(matches!(
        err_step.view.playback_state,
        PlaybackState::Error { .. }
    ));
    assert_eq!(
        err_step.view.current_target.as_ref().unwrap().file_id,
        "w1-m1"
    );
    let retry = store.send(MediaStageIntent::RetryCurrent);
    let stop_retry = retry
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::StopAudio { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("RetryCurrent from active video must stop audio first");
    let retire_retry = retry
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::RetireNativeMedia { generation, .. },
            } if *generation == cur_gen => Some(*id),
            _ => None,
        })
        .expect("RetryCurrent from active generation must emit RetireNativeMedia first");
    let _ = store.receive(stop_retry, MediaStageReply::AudioStopped { error: None });
    let retry_opened = store.receive(
        retire_retry,
        MediaStageReply::NativeMediaRetired {
            generation: cur_gen,
            error: None,
        },
    );
    assert!(retry_opened.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: MediaStageWork::OpenMedia { target, .. },
            ..
        } if target.file_id == "w1-m1"
    )));

    // Strict multi-phase idempotent close drain!
    let c1 = store.send(MediaStageIntent::Close);
    assert_eq!(c1.view.close_phase, MediaStageClosePhase::DrainingReads);
    let drain_id = c1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::DrainReads { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected DrainReads effect");
    let c2 = store.send(MediaStageIntent::Close);
    assert!(c2.step.effects.is_empty());
    assert!(c2.step.facts.iter().any(|f| matches!(
        f,
        MediaStageFact::CloseCoalesced {
            coalesced_count: 1,
            ..
        }
    )));

    let r1 = store.receive(drain_id, MediaStageReply::ReadsDrained { error: None });
    let stop_id = match &r1.step.effects[0] {
        Effect::Run {
            id,
            work: MediaStageWork::StopAudio { .. },
        } => *id,
        other => panic!("expected StopAudio, got {other:?}"),
    };
    let r2 = store.receive(stop_id, MediaStageReply::AudioStopped { error: None });
    let rel_id = match &r2.step.effects[0] {
        Effect::Run {
            id,
            work: MediaStageWork::ReleaseSurfaces { .. },
        } => *id,
        other => panic!("expected ReleaseSurfaces, got {other:?}"),
    };
    let r3 = store.receive(rel_id, MediaStageReply::SurfacesReleased { error: None });
    let ack_id = match &r3.step.effects[0] {
        Effect::Run {
            id,
            work: MediaStageWork::AwaitBackendClose { .. },
        } => *id,
        other => panic!("expected AwaitBackendClose, got {other:?}"),
    };
    let r4 = store.receive(
        ack_id,
        MediaStageReply::BackendClosed {
            acknowledged: true,
            error: None,
        },
    );
    let rust_id = match &r4.step.effects[0] {
        Effect::Run {
            id,
            work: MediaStageWork::CloseRustReader { .. },
        } => *id,
        other => panic!("expected CloseRustReader, got {other:?}"),
    };
    let r5 = store.receive(rust_id, MediaStageReply::RustReaderClosed { error: None });
    match &r5.view.close_phase {
        MediaStageClosePhase::Closed { report } => {
            assert_eq!(report.coalesced_close_requests, 1);
            assert!(report.is_clean());
        }
        other => panic!("expected Closed phase, got {other:?}"),
    }
}

// ============================================================================
// 13. ThumbnailWindowSession: dedup, priority, empty cancel, late lease, budget
// ============================================================================

#[test]
fn thumbnails_dedup_priority_empty_cancel_late_lease_and_pressure_budget() {
    let budget = ResourceBudget {
        max_active_players: 2,
        max_concurrent_decodes: 2,
        max_decoded_pixel_bytes: 3 * 160 * 160 * 4,
        max_visible_output_leases: 4,
        max_cache_bytes: 1000,
        cache_low_watermark_bytes: 400,
    };
    let mut store = Store::new(ThumbnailWindowSession::new("vp-list", budget));
    let _ = store.send(ThumbnailIntent::SetActivePlayers { active_players: 2 });

    let req = |hash: &str| ThumbnailRequest {
        key: ThumbnailKey {
            file_hash: hash.into(),
            derivation_kind: ThumbnailDerivationKind::ImagePreview,
            pixel_tier: ThumbnailPixelTier::Small,
        },
        file_id: format!("f-{hash}"),
        expected_size: 200,
    };

    // Visible (with duplicate h1!) + Prefetch h3: visible ALWAYS precedes prefetch, duplicate deduped!
    let s1 = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-list".into(),
        generation: 1,
        visible: vec![req("h1"), req("h1"), req("h2")],
        prefetch: vec![req("h3")],
    });
    assert_eq!(s1.step.effects.len(), 2, "max_concurrent_decodes == 2");
    let mut tids = Vec::new();
    for eff in &s1.step.effects {
        if let Effect::Run {
            id,
            work:
                ThumbnailWork::DecodeThumbnail {
                    priority, request, ..
                },
        } = eff
        {
            assert_eq!(*priority, ThumbnailPriority::Visible);
            tids.push((*id, request.key.clone()));
        }
    }
    assert_eq!(tids.len(), 2);

    // Complete h1 -> opens slot for prefetch h3!
    let d1 = store.receive(
        tids[0].0,
        ThumbnailReply::Decoded {
            key: tids[0].1.clone(),
            generation: 1,
            lease_id: "lease-h1".into(),
            decoded_bytes: 200,
            cache_bytes: 600,
        },
    );
    let h3_tid = d1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ThumbnailWork::DecodeThumbnail {
                        priority, request, ..
                    },
            } if *priority == ThumbnailPriority::Prefetch && request.key.file_hash == "h3" => {
                Some(*id)
            }
            _ => None,
        })
        .expect("prefetch h3 should start once slot opens");

    // ApplyBudgetPressure: cancels prefetch h3 & reclaims cache while ALWAYS protecting 2 players!
    let pressure = store.send(ThumbnailIntent::ApplyBudgetPressure);
    assert_eq!(pressure.metrics, [ThumbnailMetric::PressureReclaimed]);
    assert!(
        pressure
            .step
            .effects
            .contains(&Effect::Cancel { id: h3_tid })
    );
    assert!(pressure.step.facts.iter().any(|f| matches!(
        f,
        ThumbnailFact::PressureReclaimed {
            cancelled_prefetch: 1,
            protected_active_players: 2,
            ..
        }
    )));
    assert_eq!(pressure.view.active_players, 2);

    // Move viewport to gen 2 with empty visible set -> cancels obsolete h2 & releases h1 lease!
    let empty = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-list".into(),
        generation: 2,
        visible: Vec::new(),
        prefetch: Vec::new(),
    });
    assert!(
        empty
            .step
            .effects
            .contains(&Effect::Cancel { id: tids[1].0 })
    );
    assert!(empty.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ThumbnailWork::ReleaseLease { lease_id, .. },
            ..
        } if lease_id == "lease-h1"
    )));

    // Late completion with stale generation MUST immediately release lease!
    let s3 = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-list".into(),
        generation: 2,
        visible: vec![req("h9")],
        prefetch: Vec::new(),
    });
    let h9_tid = match &s3.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected DecodeThumbnail h9"),
    };
    let _ = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-list".into(),
        generation: 3,
        visible: vec![req("h9")],
        prefetch: vec![],
    });
    let late_gen = store.receive(
        h9_tid,
        ThumbnailReply::Decoded {
            key: req("h9").key,
            generation: 2,
            lease_id: "lease-stale-h9".into(),
            decoded_bytes: 200,
            cache_bytes: 200,
        },
    );
    assert_eq!(late_gen.metrics, [ThumbnailMetric::LateDiscarded]);
    assert!(late_gen.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ThumbnailWork::ReleaseLease { lease_id, .. },
            ..
        } if lease_id == "lease-stale-h9"
    )));
    assert!(late_gen.step.facts.iter().any(|f| matches!(
        f,
        ThumbnailFact::LateCompletionDiscarded {
            observed_generation: 2,
            current_generation: 3,
            ..
        }
    )));
}

// ============================================================================
// 14. SubscriptionOps: groups, account isolation, RunNow, PaidSync safety
// ============================================================================

#[test]
fn management_subscription_ops_groups_run_now_and_paid_sync() {
    let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));

    let acct_a1 = "01950000-0000-7000-8000-0000000000a1";
    let acct_b1 = "01950000-0000-7000-8000-0000000000b1";

    let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: None,
            groups: vec![
                sample_provider_group("provider-a", vec![(acct_a1, true)]),
                sample_provider_group("provider-b", vec![(acct_b1, true)]),
            ],
        },
    );

    // Cross-group account leak MUST be rejected by capability-driven validation!
    let bad_draft = sample_subscription_draft("provider-a", acct_b1, "creator-1");
    let bad = store.send(SubscriptionOpsIntent::CreateSubscription {
        command_id: "cmd-bad".into(),
        provider_id: "provider-a".into(),
        draft: Box::new(bad_draft),
    });
    assert!(bad.step.effects.is_empty());
    assert!(
        bad.step
            .facts
            .iter()
            .any(|f| matches!(f, SubscriptionOpsFact::ValidationRejected { .. }))
    );

    // Valid draft in empty group dispatches EnsureSubscription!
    let good_draft = sample_subscription_draft("provider-a", acct_a1, "creator-1");
    let good = store.send(SubscriptionOpsIntent::CreateSubscription {
        command_id: "cmd-good".into(),
        provider_id: "provider-a".into(),
        draft: Box::new(good_draft.clone()),
    });
    let ens_tid = match &good.step.effects[0] {
        Effect::Run {
            id,
            work: SubscriptionOpsWork::EnsureSubscription { .. },
        } => *id,
        other => panic!("expected EnsureSubscription, got {other:?}"),
    };
    let upsert = store.receive(
        ens_tid,
        SubscriptionOpsReply::SubscriptionUpserted {
            entry: Box::new(SubscriptionRowState {
                subscription_id: "sub-1".into(),
                revision: 1,
                draft: good_draft,
                draft_dirty: false,
                draft_base_revision: None,
                draft_conflict: false,
                server_revision: Some(1),
                next_check_at_ms: Some(1_000_000),
                next_run_at_ms: Some(1_000_000),
                blocked_reason: None,
                effective_route: EffectiveRouteDisplay {
                    source: EffectiveRouteSource::SubscriptionConfig,
                    choice: Some(RouteChoiceValue::Direct),
                    ready: true,
                    unavailable_reason: None,
                },
                active_run_command_id: None,
                active_route_choice: None,
                live_progress: None,
                run_now: None,
                can_withdraw_pending: false,
                can_cancel_active_job: false,
                observation_key: None,
                last_settled_run: None,
                settled_quarantine_count: 0,
                settlement_reconciliation_pending_run_id: None,
                settlement_reconciliation_lagging: false,
                run_history: Vec::new(),
            }),
        },
    );

    assert_eq!(upsert.metrics, [SubscriptionOpsMetric::SubscriptionMutated]);

    // RunNow tracks request_id vs run_command_id separately and deduplicates while pending!
    let rn = store.send(SubscriptionOpsIntent::RunNow {
        request_id: "req-1".into(),
        subscription_id: "sub-1".into(),
        expected_revision: 1,
        defer: true,
    });
    assert_eq!(rn.metrics, [SubscriptionOpsMetric::RunNowDispatched]);
    let rn_tid = match &rn.step.effects[0] {
        Effect::Run {
            id,
            work:
                SubscriptionOpsWork::RunSubscriptionNow {
                    request_id,
                    defer: true,
                    query: false,
                    cancel: false,
                    ..
                },
        } => {
            assert_eq!(request_id, "req-1");
            *id
        }
        other => panic!("expected RunSubscriptionNow, got {other:?}"),
    };
    let dup_rn = store.send(SubscriptionOpsIntent::RunNow {
        request_id: "req-2".into(),
        subscription_id: "sub-1".into(),
        expected_revision: 1,
        defer: true,
    });
    assert!(dup_rn.step.effects.is_empty() && dup_rn.metrics.is_empty());
    assert!(dup_rn.step.facts.iter().any(|f| matches!(
        f,
        SubscriptionOpsFact::RunNowPendingDeduplicated {
            existing_request_id,
            ..
        } if existing_request_id == "req-1"
    )));

    // Withdrawing while still Pending MUST succeed with `cancel: true` (C02)!
    let wd_pending = store.send(SubscriptionOpsIntent::WithdrawPendingRunNow {
        subscription_id: "sub-1".into(),
        request_id: "req-1".into(),
        expected_revision: 1,
    });
    assert!(wd_pending.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: SubscriptionOpsWork::RunSubscriptionNow { cancel: true, .. },
            ..
        }
    )));

    // Once Accepted and linked to a job, WithdrawPendingRunNow MUST be rejected (never cancels a running job)!
    let rn_ok = store.receive(
        rn_tid,
        SubscriptionOpsReply::RunNowReceipt {
            subscription_id: "sub-1".into(),
            state: RunNowState::Accepted {
                request_id: "req-1".into(),
                run_command_id: "job-run-77".into(),
            },
        },
    );
    assert!(rn_ok.step.facts.iter().any(|f| matches!(
        f,
        SubscriptionOpsFact::RunNowLinkedToJob {
            request_id,
            run_command_id,
            ..
        } if request_id == "req-1" && run_command_id == "job-run-77"
    )));

    let wd_accepted = store.send(SubscriptionOpsIntent::WithdrawPendingRunNow {
        subscription_id: "sub-1".into(),
        request_id: "req-1".into(),
        expected_revision: 1,
    });
    assert!(wd_accepted.step.effects.is_empty());
    assert!(
        wd_accepted
            .step
            .facts
            .iter()
            .any(|f| matches!(f, SubscriptionOpsFact::ValidationRejected { .. }))
    );

    // PaidSync safety: incomplete preview FORBIDS pause_missing == true, and expired preview is rejected!
    let pv = store.send(SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: acct_a1.into(),
        route: RouteChoiceValue::Direct,
    });
    let pv_tid = match &pv.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected PreviewPaidSync"),
    };
    let _ = store.dispatch_at(
        1000,
        Input::Receive {
            id: pv_tid,
            reply: SubscriptionOpsReply::PaidSyncPreviewLoaded {
                sampled_unix_ms: Some(1000),
                preview: Box::new(PaidSyncPreviewState {
                    preview_id: "pv-1".into(),
                    node_id: "node-1".into(),
                    workspace_id: "ws-1".into(),
                    provider: "provider-a".into(),
                    account_id: acct_a1.into(),
                    batch_id: "batch-1".into(),
                    rule_version: 1,
                    created_at_ms: 1000,
                    expires_at_ms: 5000,
                    complete: false,
                    is_expired: false,
                    can_apply_pause_missing: false,
                    incomplete_reason: Some("page truncated".into()),
                    indeterminate_count: 0,
                    warnings: Vec::new(),
                    items: Vec::new(),
                    added_count: 2,
                    existing_count: 1,
                    conflict_count: 0,
                    may_pause_count: 1,
                    last_receipt: None,
                }),
            },
        },
    );
    let rej_incomplete = store.dispatch_at(
        2000,
        Input::Send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms: Some(2000),
            command_id: "cmd-paid-1".into(),
            preview_id: "pv-1".into(),
            account_id: acct_a1.into(),
            pause_missing: true,
        }),
    );
    assert!(rej_incomplete.step.effects.is_empty());
    assert!(
        rej_incomplete
            .step
            .facts
            .iter()
            .any(|f| matches!(f, SubscriptionOpsFact::PaidSyncRejected { .. }))
    );

    // After expires_at_ms (6000 > 5000), even pause_missing=false MUST be rejected!
    let rej_expired = store.dispatch_at(
        6000,
        Input::Send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms: Some(6000),
            command_id: "cmd-paid-2".into(),
            preview_id: "pv-1".into(),
            account_id: acct_a1.into(),
            pause_missing: false,
        }),
    );
    assert!(rej_expired.step.effects.is_empty());
    assert!(
        rej_expired
            .step
            .facts
            .iter()
            .any(|f| matches!(f, SubscriptionOpsFact::PaidSyncRejected { .. }))
    );
}

// ============================================================================
// 15. RouteOps: write-only URLs, effective precedence, frozen in-flight routes
// ============================================================================

#[test]
fn management_route_ops_write_only_precedence_and_frozen_runs() {
    let mut store = Store::new(RouteOps::new("node-1"));

    // Write-only URL feed: snapshot NEVER stores or echoes raw URL!
    let sub = store.send(RouteOpsIntent::SubscribeRouteFeed {
        subscription_id: "feed-secret".into(),
        url: "https://secret.example.invalid/token=supersecret123".into(),
        first_port: 10800,
        fetch_route: RouteChoiceValue::Direct,
    });
    let serialized = serde_json::to_string(&sub.view).unwrap();
    assert!(!serialized.contains("supersecret123"));
    assert_eq!(
        mask_route_subscription_label("feed-secret"),
        "subscription:feed-secret (url hidden)"
    );

    let load = store.send(RouteOpsIntent::LoadRoutes);
    let load_tid = match &load.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListRoutes"),
    };
    let loaded = store.receive(
        load_tid,
        RouteOpsReply::RoutesLoaded {
            catalog: RouteCatalogSnapshot {
                generation: 4,
                direct_enabled: true,
                active_leases: 1,
                queued_leases: 0,
                closed: false,
                candidate_pending: false,
                failure: None,
                subscriptions: vec![RouteSubscriptionDisplay {
                    subscription_id: "feed-secret".into(),
                    masked_label: mask_route_subscription_label("feed-secret"),
                    node_count: 1,
                    refresh_pending: false,
                    last_refreshed_at_ms: Some(1000),
                    last_error: None,
                }],
                nodes: vec![RouteNodeDisplay {
                    id: "rn-1".into(),
                    name: "Edge 1".into(),
                    enabled: true,
                    subscription_id: "feed-secret".into(),
                }],
                pools: vec![RoutePoolDisplay {
                    id: "pool-1".into(),
                    node_ids: vec!["rn-1".into()],
                    selected_node: "rn-1".into(),
                }],
            },
            provider_overrides: None,
            frozen_active_routes: None,
        },
    );

    // Effective route precedence: ProviderOverride -> SubscriptionConfig -> Unconfigured!
    let r_unconf = resolve_effective_route(
        "prov-x",
        None,
        &RouteChoiceValue::Inherit,
        &loaded.view.catalog,
    );
    assert_eq!(r_unconf.source, EffectiveRouteSource::Unconfigured);
    assert!(!r_unconf.ready);

    let r_sub = resolve_effective_route(
        "prov-x",
        None,
        &RouteChoiceValue::Pool {
            pool_id: "pool-1".into(),
        },
        &loaded.view.catalog,
    );
    assert_eq!(r_sub.source, EffectiveRouteSource::SubscriptionConfig);
    assert!(r_sub.ready);

    let r_over = resolve_effective_route(
        "prov-x",
        Some(&RouteChoiceValue::Node {
            node_id: "rn-1".into(),
        }),
        &RouteChoiceValue::Direct,
        &loaded.view.catalog,
    );
    assert_eq!(r_over.source, EffectiveRouteSource::ProviderOverride);
    assert_eq!(
        r_over.choice,
        Some(RouteChoiceValue::Node {
            node_id: "rn-1".into()
        })
    );

    // Freeze active route on in-flight run -> updating ProviderOverride MUST NOT mutate frozen run!
    let _ = store.send(RouteOpsIntent::FreezeRunRoute {
        run_command_id: "run-9".into(),
        route: RouteChoiceValue::Node {
            node_id: "rn-1".into(),
        },
    });
    let after_override = store.send(RouteOpsIntent::SetProviderOverride {
        provider_id: "prov-x".into(),
        route: RouteChoiceValue::Direct,
    });
    assert_eq!(
        after_override.view.frozen_active_routes["run-9"],
        RouteChoiceValue::Node {
            node_id: "rn-1".into()
        }
    );
    let wire = serde_json::to_value(&after_override.view).unwrap();
    let frozen_fields: Vec<_> = wire
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .filter(|key| key.starts_with("frozen_"))
        .collect();
    assert_eq!(frozen_fields, ["frozen_active_routes"]);
    let released = store.send(RouteOpsIntent::ReleaseRunRoute {
        run_command_id: "run-9".into(),
    });
    let wire = serde_json::to_value(&released.view).unwrap();
    assert_eq!(wire["frozen_active_routes"], json!({}));
}

// ============================================================================
// 16. ActivitySession: shared observation refcount, staleness, ViewThisBatch
// ============================================================================

#[test]
fn management_activity_shared_observation_staleness_and_view_this_batch() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));

    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: "trove".into(),
        run_command_id: "job-10".into(),
    };

    // Two surfaces (Subscription row + Jobs panel) observe the SAME job -> ONLY ONE StartWatchJobProgress!
    let a1 = store.send(ActivityIntent::AcquireObservation {
        key: key.clone(),
        observer_id: "subscription-row".into(),
    });
    assert_eq!(a1.step.effects.len(), 1);
    assert!(matches!(
        &a1.step.effects[0],
        Effect::Run {
            work: ActivityWork::StartWatchJobProgress { key: k, .. },
            ..
        } if k == &key
    ));

    let a2 = store.send(ActivityIntent::AcquireObservation {
        key: key.clone(),
        observer_id: "jobs-panel".into(),
    });
    assert!(
        a2.step.effects.is_empty(),
        "second observer MUST share existing WatchJobProgress stream!"
    );

    // Frame with exact_percent = 99.8 while Running MUST clamp display_percent <= 99!
    let f1 = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 10,
                    stage_instance: 1,
                    observation_id: "obs-1".into(),
                },
                state: ObservedJobState::Running,
                phase: "source_download".into(),
                completed: 998,
                total: Some(1000),
                total_kind: TotalKind::Exact,
                exact_percent: Some(99.8),
                display_percent: Some(100),
                bytes_retried: 0,
                rate_per_sec: Some(100.0),
                eta_seconds: Some(1),
                eta_basis: "ewma".into(),
                waiting_reason: WaitingReason::None,
                observation_status: ObservationLifecycleStatus::Live,
                observation_stale: false,
                targets_known: 2,
                targets_done: 1,
                targets_final: true,
                last_sample_at_ms: 1000,
                stage_meters: Vec::new(),
            }),
            active_targets: Vec::new(),
        }),
    );
    let job10 = f1
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-10")
        .unwrap();
    assert_eq!(job10.progress.display_percent, Some(99));

    // Stale frame (sequence 9 < 10) MUST be strictly rejected!
    let stale = store.dispatch_at(
        1100,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 9,
                    stage_instance: 1,
                    observation_id: "obs-1".into(),
                },
                state: ObservedJobState::Running,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    assert!(stale.step.facts.iter().any(|f| matches!(
        f,
        ActivityFact::StaleFrameRejected {
            observed_sequence: 9,
            current_sequence: 10,
            ..
        }
    )));

    // Disconnect -> after OBSERVATION_STALE_AFTER_MS (<= 1000ms), observation_stale=true & ETA stops!
    let _ = store.dispatch_at(
        2000,
        Input::Send(ActivityIntent::StreamDisconnected {
            watch_generation: 1,
            key: key.clone(),
        }),
    );
    let ticked = store.dispatch_at(
        2000 + OBSERVATION_STALE_AFTER_MS,
        Input::Send(ActivityIntent::TickStaleness),
    );
    let job10_stale = ticked
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-10")
        .unwrap();
    assert!(job10_stale.progress.observation_stale);
    assert_eq!(job10_stale.progress.eta_seconds, None);
    assert_eq!(
        job10_stale.progress.waiting_reason,
        WaitingReason::Disconnected
    );

    // Release first observer -> watch stays alive; release last observer -> stops watch WITHOUT cancelling job!
    let rel1 = store.send(ActivityIntent::ReleaseObservation {
        key: key.clone(),
        observer_id: "subscription-row".into(),
    });
    assert!(rel1.step.effects.is_empty());

    let rel2 = store.send(ActivityIntent::ReleaseObservation {
        key: key.clone(),
        observer_id: "jobs-panel".into(),
    });
    assert!(rel2.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ActivityWork::StopWatchJobProgress { key: k, .. },
            ..
        } if k == &key
    )));
    assert!(rel2.step.effects.iter().all(|e| !matches!(
        e,
        Effect::Run {
            work: ActivityWork::CancelJob { .. },
            ..
        }
    )));
    assert!(rel2.step.facts.iter().any(|f| matches!(
        f,
        ActivityFact::ObservationStoppedWithoutCancellingJob { .. }
    )));

    // ViewThisBatch: 124 processed (119 skipped + 5 failed => 0 imported) -> Empty!
    let open_b = store.send(ActivityIntent::OpenViewThisBatch {
        run_command_id: "job-empty".into(),
    });
    let b_tid = match &open_b.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobResults"),
    };
    let mut empty_entries = Vec::new();
    for i in 0..119 {
        empty_entries.push(BatchResultEntry {
            target_key: format!("skip-{i}"),
            outcome: BatchResultOutcome::Skipped,
            projected: false,
            quarantined: false,
            directory: false,
            file_id: None,
            work_id: None,
            work_ids: Vec::new(),
        });
    }
    for i in 0..5 {
        empty_entries.push(BatchResultEntry {
            target_key: format!("fail-{i}"),
            outcome: BatchResultOutcome::Failed,
            projected: false,
            quarantined: false,
            directory: false,
            file_id: None,
            work_id: None,
            work_ids: Vec::new(),
        });
    }
    let res_empty = store.receive(
        b_tid,
        ActivityReply::JobResultsLoaded {
            run_command_id: "job-empty".into(),
            coverage: ResultsCoverage::Complete,
            entries: empty_entries,
            summary: None,
            next_cursor: None,
            local_visible_files: None,
        },
    );
    let bv = res_empty.view.view_this_batch.as_ref().unwrap();
    assert_eq!(bv.status, BatchViewStatus::Empty);
    assert_eq!(bv.imported_file_count(), 0);
    assert_eq!(bv.skipped_count, 119);
    assert_eq!(bv.failed_count, 5);

    // ViewThisBatch: SyncLag -> local recheck resolves to Ready with deduplicated file_ids & work_ids!
    let open_lag = store.send(ActivityIntent::OpenViewThisBatch {
        run_command_id: "job-lag".into(),
    });
    let lag_tid = match &open_lag.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobResults"),
    };
    let lag_res = store.receive(
        lag_tid,
        ActivityReply::JobResultsLoaded {
            run_command_id: "job-lag".into(),
            coverage: ResultsCoverage::Complete,
            entries: vec![BatchResultEntry {
                target_key: "t-1".into(),
                outcome: BatchResultOutcome::Added,
                projected: true,
                quarantined: false,
                directory: false,
                file_id: Some("f-new-1".into()),
                work_id: Some("w-new-1".into()),
                work_ids: vec!["w-new-1".into()],
            }],
            summary: None,
            next_cursor: None,
            local_visible_files: Some(BTreeSet::new()),
        },
    );
    assert_eq!(
        lag_res.view.view_this_batch.as_ref().unwrap().status,
        BatchViewStatus::SyncLag
    );

    let recheck = store.send(ActivityIntent::RecheckBatchLocalVisibility);
    let rc_tid = match &recheck.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected CheckLocalFileVisibility"),
    };
    let mut visible_map = BTreeMap::new();
    visible_map.insert("f-new-1".into(), vec!["w-new-1".into()]);
    let ready = store.receive(
        rc_tid,
        ActivityReply::LocalFileVisibilityChecked {
            run_command_id: "job-lag".into(),
            visible_file_to_works: visible_map,
        },
    );
    let bv_ready = ready.view.view_this_batch.as_ref().unwrap();
    assert_eq!(bv_ready.status, BatchViewStatus::Ready);
    assert_eq!(bv_ready.imported_file_ids, vec!["f-new-1".to_owned()]);
    assert_eq!(bv_ready.imported_work_ids, vec!["w-new-1".to_owned()]);

    // ViewThisBatch: Expired coverage MUST NOT guess by import date!
    let open_exp = store.send(ActivityIntent::OpenViewThisBatch {
        run_command_id: "job-exp".into(),
    });
    let exp_tid = match &open_exp.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobResults"),
    };
    let exp_res = store.receive(
        exp_tid,
        ActivityReply::JobResultsLoaded {
            run_command_id: "job-exp".into(),
            coverage: ResultsCoverage::Expired,
            entries: Vec::new(),
            summary: None,
            next_cursor: None,
            local_visible_files: None,
        },
    );
    assert_eq!(
        exp_res.view.view_this_batch.as_ref().unwrap().status,
        BatchViewStatus::ResultsExpired
    );
}

// ============================================================================
// 17. P0-06 & P0-07: Published-mount permission, preview confirmation & OCC
// ============================================================================

#[test]
fn view_editor_published_mount_permission_confirmation_and_conflict_rebase_gates() {
    let (mount_def, mount_query) =
        trove_core::library::views::presets::similar_media_program().unwrap();
    let published_mount = ViewMountSpec {
        definition: mount_def.clone(),
        matching: mount_query.clone(),
        subroot: Vec::new(),
        publish: true,
    };

    // (a) `for_new_spec` with `mount.publish = true` MUST treat baseline mount as None,
    // detect a mount change, and reject save without `can_publish_mounts`.
    let mut new_spec = preset_spec("similar");
    new_spec.mount = Some(published_mount.clone());

    let no_pub_perms = EditorPermissions {
        can_publish_mounts: false,
        ..Default::default()
    };
    let mut new_unauth = Store::new(ViewEditorSession::for_new_spec(
        new_spec.clone(),
        no_pub_perms.clone(),
    ));
    assert!(new_unauth.state().view().mount_plan_changed);
    assert!(!new_unauth.state().view().validation_errors.is_empty());
    let blocked_new = new_unauth.send(ViewEditorIntent::Save {
        command_id: "cmd-new-unauth".into(),
    });
    assert!(blocked_new.step.effects.is_empty());
    assert!(
        blocked_new
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
    );

    // (b) Even with `can_publish_mounts = true`, a brand-new published mount requires
    // a matching successful preview BEFORE `ConfirmMountChanges` succeeds.
    let mut new_auth = Store::new(ViewEditorSession::for_new_spec(
        new_spec.clone(),
        EditorPermissions::full_local(),
    ));
    assert!(new_auth.state().view().mount_plan_changed);
    assert!(new_auth.state().view().mount_confirmation_required);

    // ConfirmMountChanges without any preview MUST be rejected!
    let premature_confirm = new_auth.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    assert!(!premature_confirm.view.mount_changes_confirmed);
    assert!(
        premature_confirm
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
    );
    let blocked_unconfirmed = new_auth.send(ViewEditorIntent::Save {
        command_id: "cmd-new-unconfirmed".into(),
    });
    assert!(blocked_unconfirmed.step.effects.is_empty());
    assert!(
        blocked_unconfirmed
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::MountConfirmationRequired { .. }))
    );

    // Preview with a MISMATCHED proposed_digest MUST NOT unlock ConfirmMountChanges!
    let pv_req = new_auth.send(ViewEditorIntent::RequestPreview);
    let pv_tid = match &pv_req.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected RunIsolatedPreview, got {other:?}"),
    };
    let _ = new_auth.receive(
        pv_tid,
        ViewEditorReply::PreviewReady {
            preview: Box::new(ViewPreviewResult {
                sections: Vec::new(),
                rows: Vec::new(),
                total_rows: 1,
                mount_diff: Some(MountDiffPreview {
                    current_digest: None,
                    proposed_digest: Some("wrong-digest".into()),
                    mount_changed: true,
                    publish_changed: true,
                    added_paths: Vec::new(),
                    removed_paths: Vec::new(),
                    renamed_paths: Vec::new(),
                    conflicts: Vec::new(),
                    truncated: false,
                    requires_confirmation: true,
                }),
            }),
        },
    );
    let mismatch_confirm = new_auth.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    assert!(!mismatch_confirm.view.mount_changes_confirmed);

    // Preview with exact matching proposed_digest unlocks ConfirmMountChanges -> Save succeeds!
    let pv_req2 = new_auth.send(ViewEditorIntent::RequestPreview);
    let pv_tid2 = match &pv_req2.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected RunIsolatedPreview, got {other:?}"),
    };
    let exact_digest = new_auth.state().draft().mount_plan_digest().unwrap();
    let _ = new_auth.receive(
        pv_tid2,
        ViewEditorReply::PreviewReady {
            preview: Box::new(ViewPreviewResult {
                sections: Vec::new(),
                rows: Vec::new(),
                total_rows: 1,
                mount_diff: Some(MountDiffPreview {
                    current_digest: None,
                    proposed_digest: exact_digest,
                    mount_changed: true,
                    publish_changed: true,
                    added_paths: vec!["a".into()],
                    removed_paths: Vec::new(),
                    renamed_paths: Vec::new(),
                    conflicts: Vec::new(),
                    truncated: false,
                    requires_confirmation: true,
                }),
            }),
        },
    );
    let confirmed = new_auth.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    assert!(confirmed.view.mount_changes_confirmed);

    // Editing the mount AFTER confirmation immediately invalidates the confirmation!
    let mut edited_mount = published_mount.clone();
    edited_mount.subroot = vec!["tier-exact".into()];
    let after_edit = new_auth.send(ViewEditorIntent::SetMount {
        mount: Some(Box::new(edited_mount)),
    });
    assert!(!after_edit.view.mount_changes_confirmed);
    let save_after_edit = new_auth.send(ViewEditorIntent::Save {
        command_id: "cmd-stale-confirm".into(),
    });
    assert!(save_after_edit.step.effects.is_empty());

    // (c) `ResolveConflictRebaseRetry` MUST enforce BOTH mount confirmation against the new
    // `remote_version` AND `can_publish_mounts` independently of digest equality!
    let mut base_spec = preset_spec("similar");
    base_spec.mount = Some(ViewMountSpec {
        definition: mount_def.clone(),
        matching: mount_query.clone(),
        subroot: Vec::new(),
        publish: false,
    });
    let record = ViewRecord {
        item_id: "view-rebase-1".into(),
        spec: base_spec.clone(),
        enabled: true,
    };
    let mut existing = Store::new(ViewEditorSession::from_record(
        &record,
        Some(ver(5)),
        EditorPermissions::full_local(),
    ));
    let _ = existing.send(ViewEditorIntent::SetMount {
        mount: Some(Box::new(published_mount.clone())),
    });
    let pv = existing.send(ViewEditorIntent::RequestPreview);
    let pv_id = match &pv.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected preview"),
    };
    let pub_digest = existing.state().draft().mount_plan_digest().unwrap();
    let _ = existing.receive(
        pv_id,
        ViewEditorReply::PreviewReady {
            preview: Box::new(ViewPreviewResult {
                sections: Vec::new(),
                rows: Vec::new(),
                total_rows: 1,
                mount_diff: Some(MountDiffPreview {
                    current_digest: record.spec.mount_plan_digest().unwrap(),
                    proposed_digest: pub_digest.clone(),
                    mount_changed: true,
                    publish_changed: true,
                    added_paths: Vec::new(),
                    removed_paths: Vec::new(),
                    renamed_paths: Vec::new(),
                    conflicts: Vec::new(),
                    truncated: false,
                    requires_confirmation: true,
                }),
            }),
        },
    );
    let _ = existing.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    let save1 = existing.send(ViewEditorIntent::Save {
        command_id: "cmd-save-v5".into(),
    });
    let save1_tid = match &save1.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected SaveView"),
    };

    // Concurrent edit advances remote to v6 (still unpublished).
    let mut remote_v6 = record.clone();
    remote_v6.spec.name = "Remote Renamed".into();
    let _ = existing.receive(
        save1_tid,
        ViewEditorReply::SaveConflict {
            current_remote: Box::new(remote_v6),
            remote_version: ver(6),
        },
    );

    // Rebase with published mount MUST NOT reuse v5 confirmation to bypass v6 preview!
    let mut rebased = existing.state().draft().clone();
    rebased.name = "Merged Published".into();
    let rebase_step = existing.send(ViewEditorIntent::ResolveConflictRebaseRetry {
        command_id: "cmd-rebase-bypass".into(),
        resolved_spec: Box::new(rebased),
    });
    assert!(
        rebase_step.step.effects.is_empty(),
        "ResolveConflictRebaseRetry must NEVER bypass fresh mount confirmation for v6!"
    );
    assert!(
        rebase_step
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::MountConfirmationRequired { .. }))
    );
    // Confirming without a v6 preview MUST still be rejected!
    let bad_confirm_v6 = existing.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    assert!(!bad_confirm_v6.view.mount_changes_confirmed);

    // Fresh preview against v6 + confirm -> Save dispatches with expected_version = Some(v6)!
    let pv_v6 = existing.send(ViewEditorIntent::RequestPreview);
    let pv_v6_id = match &pv_v6.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected v6 preview"),
    };
    let _ = existing.receive(
        pv_v6_id,
        ViewEditorReply::PreviewReady {
            preview: Box::new(ViewPreviewResult {
                sections: Vec::new(),
                rows: Vec::new(),
                total_rows: 1,
                mount_diff: Some(MountDiffPreview {
                    current_digest: record.spec.mount_plan_digest().unwrap(),
                    proposed_digest: pub_digest,
                    mount_changed: true,
                    publish_changed: true,
                    added_paths: Vec::new(),
                    removed_paths: Vec::new(),
                    renamed_paths: Vec::new(),
                    conflicts: Vec::new(),
                    truncated: false,
                    requires_confirmation: true,
                }),
            }),
        },
    );
    let _ = existing.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: None,
        base_version_digest: None,
    });
    let save_v6 = existing.send(ViewEditorIntent::Save {
        command_id: "cmd-save-v6".into(),
    });
    assert!(matches!(
        &save_v6.step.effects[0],
        Effect::Run {
            work: ViewEditorWork::SaveView {
                expected_version,
                ..
            },
            ..
        } if *expected_version == Some(ver(6))
    ));

    // Permission check on `ResolveConflictRebaseRetry` even when digests are equal!
    let mut published_record = record;
    published_record.spec.mount = Some(published_mount);
    let mut unauth_existing = Store::new(ViewEditorSession::from_record(
        &published_record,
        Some(ver(1)),
        no_pub_perms,
    ));
    let blocked_edit = unauth_existing.send(ViewEditorIntent::Save {
        command_id: "cmd-unauth-existing".into(),
    });
    assert!(blocked_edit.step.effects.is_empty());
    assert!(
        blocked_edit
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
    );
}

#[test]
fn view_editor_existing_definition_requires_expected_version() {
    let record = ViewRecord {
        item_id: "view-existing-no-ver".into(),
        spec: preset_spec("recent_imports"),
        enabled: true,
    };
    let mut store = Store::new(ViewEditorSession::from_record(
        &record,
        None,
        EditorPermissions::default(),
    ));
    let _ = store.send(ViewEditorIntent::SetName {
        name: "Renamed".into(),
    });
    let res = store.send(ViewEditorIntent::Save {
        command_id: "cmd-no-ver".into(),
    });
    assert!(res.step.effects.is_empty());
    assert!(res.step.facts.iter().any(|f| matches!(
        f,
        ViewEditorFact::ValidationBlocked { errors }
            if errors.iter().any(|e| e.contains("expected_version"))
    )));
}

// ============================================================================
// 18. P1-11, P1-12, P1-13: Observation generations, durable revision, no loop
// ============================================================================

#[test]
fn activity_observation_generations_durable_revision_separation_and_no_reconnect_loop() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: "trove".into(),
        run_command_id: "job-rev-10".into(),
    };

    // P1-12: Load durable job with high `durable_revision = 10` and `watermark.generation = 0`.
    let load = store.send(ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        reset: true,
    });
    let load_tid = match &load.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobs"),
    };
    let durable_row = JobRowState {
        run_command_id: "job-rev-10".into(),
        workspace_id: "ws-1".into(),
        namespace: "trove".into(),
        node_id: "node-1".into(),
        name: "Sync Run".into(),
        provider_id: "prov-a".into(),
        origin: None,
        durable_revision: Some(10),
        progress: JobProgressView {
            watermark: ObservationWatermark {
                attempt: 1,
                generation: 0,
                sequence: 0,
                stage_instance: 0,
                observation_id: String::new(),
            },
            observation_status: ObservationLifecycleStatus::Live,
            state: ObservedJobState::Running,
            phase: "downloading".into(),
            completed: 0,
            total: Some(1000),
            total_kind: TotalKind::Exact,
            ..JobProgressView::default()
        },
        expanded: false,
        targets: BTreeMap::new(),
        next_target_cursor: None,
        has_more_targets: false,
        supports_pause: true,
        supports_resume: false,
        supports_cancel: true,
        supports_retry: false,
        server_can_pause: Some(true),
        server_can_resume: Some(false),
        error_id: None,
    };
    let _ = store.receive(
        load_tid,
        ActivityReply::JobsLoaded {
            jobs: vec![durable_row.clone()],
            next_cursor: None,
            append: false,
        },
    );

    // Live frame with `generation = 1` MUST be accepted despite `durable_revision == 10`!
    let _ = store.send(ActivityIntent::AcquireObservation {
        key: key.clone(),
        observer_id: "panel".into(),
    });
    let live1 = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 5,
                    stage_instance: 1,
                    observation_id: "obs-gen1".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "downloading".into(),
                completed: 420,
                total: Some(1000),
                total_kind: TotalKind::Exact,
                exact_percent: Some(42.0),
                display_percent: Some(42),
                rate_per_sec: Some(50.0),
                eta_seconds: Some(12),
                last_sample_at_ms: 1000,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    let row_after_live1 = live1
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-rev-10")
        .unwrap();
    assert_eq!(row_after_live1.durable_revision, Some(10));
    assert_eq!(row_after_live1.progress.completed, 420);
    assert_eq!(row_after_live1.progress.watermark.generation, 1);

    // Merging a newer durable ListJobs reply (`durable_revision = 11`, `generation = 0`)
    // MUST preserve live progress while updating `durable_revision`!
    let reload = store.send(ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        reset: false,
    });
    let reload_tid = match &reload.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobs"),
    };
    let mut durable_row_11 = durable_row.clone();
    durable_row_11.durable_revision = Some(11);
    let merged = store.receive(
        reload_tid,
        ActivityReply::JobsLoaded {
            jobs: vec![durable_row_11],
            next_cursor: None,
            append: false,
        },
    );
    let row_merged = merged
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-rev-10")
        .unwrap();
    assert_eq!(row_merged.durable_revision, Some(11));
    assert_eq!(row_merged.progress.completed, 420);
    assert_eq!(row_merged.progress.watermark.observation_id, "obs-gen1");

    // P1-11: Advance to `generation = 2` with `"obs-gen2"` -> retires `"obs-gen1"`.
    let live2 = store.dispatch_at(
        1200,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 2,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-gen2".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                completed: 600,
                total: Some(1000),
                total_kind: TotalKind::Exact,
                last_sample_at_ms: 1200,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    assert_eq!(live2.view.jobs[0].progress.completed, 600);

    // Delayed frame from retired `"obs-gen1"` MUST be rejected even with higher sequence or forged generation!
    let delayed_retired = store.dispatch_at(
        1300,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 2,
                    sequence: 99,
                    stage_instance: 1,
                    observation_id: "obs-gen1".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                completed: 100,
                total: Some(1000),
                total_kind: TotalKind::Exact,
                last_sample_at_ms: 1300,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    assert_eq!(delayed_retired.view.jobs[0].progress.completed, 600);
    assert!(
        delayed_retired
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ActivityFact::StaleFrameRejected { .. }))
    );

    // P1-13: `INACTIVE_UNOBSERVED` EOF (`StreamCompleted`) MUST NOT mark stale or loop `Watch -> GetJob -> Watch`!
    let inactive_key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: "trove".into(),
        run_command_id: "job-paused".into(),
    };
    let _ = store.send(ActivityIntent::AcquireObservation {
        key: inactive_key.clone(),
        observer_id: "panel".into(),
    });
    let _ = store.dispatch_at(
        2000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 2,
            key: inactive_key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-paused".into(),
                },
                observation_status: ObservationLifecycleStatus::InactiveUnobserved,
                state: ObservedJobState::Paused,
                last_sample_at_ms: 2000,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    let completed = store.dispatch_at(
        2050,
        Input::Send(ActivityIntent::StreamCompleted {
            watch_generation: 2,
            key: inactive_key.clone(),
            status: ObservationLifecycleStatus::InactiveUnobserved,
        }),
    );
    assert!(
        completed.step.effects.is_empty(),
        "InactiveUnobserved stream completion must emit ZERO reconnect/GetJob effects!"
    );
    let paused_row = completed
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-paused")
        .unwrap();
    assert!(!paused_row.progress.observation_stale);
    assert_eq!(
        paused_row.progress.observation_status,
        ObservationLifecycleStatus::InactiveUnobserved
    );

    // Even after TickStaleness, a cleanly completed `InactiveUnobserved` observation stays non-stale!
    let ticked = store.dispatch_at(
        2050 + OBSERVATION_STALE_AFTER_MS * 2,
        Input::Send(ActivityIntent::TickStaleness),
    );
    let paused_after_tick = ticked
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-paused")
        .unwrap();
    assert!(!paused_after_tick.progress.observation_stale);

    // DurableJobLoaded returning Paused after a Live disconnect MUST NOT emit StartWatchJobProgress!
    let disc = store.dispatch_at(
        5000,
        Input::Send(ActivityIntent::StreamDisconnected {
            watch_generation: 1,
            key: key.clone(),
        }),
    );
    let durable_tid = disc
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActivityWork::ReadDurableJobState { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("Live disconnect should read durable job state");
    let mut paused_durable = durable_row;
    paused_durable.progress.state = ObservedJobState::Paused;
    let after_paused = store.receive(
        durable_tid,
        ActivityReply::DurableJobLoaded {
            key,
            job: Box::new(paused_durable),
        },
    );
    assert!(
        after_paused.step.effects.is_empty(),
        "Durable Paused state MUST NOT start a new WatchJobProgress loop!"
    );
}

// ============================================================================
// 19. P1-14: ActionCenter awaits persistence on Close & releases queue on reconcile
// ============================================================================

#[test]
fn action_center_close_awaits_persistence_and_reconcile_releases_queue() {
    let mut store = Store::new(ActionCenter::new());
    let r1 = store.send(ActionIntent::RateWork {
        command_id: "cmd-persist-1".into(),
        work_id: "work-q".into(),
        binding_id: None,
        expected_version: Some(ver(1)),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 4 },
        active_filter_may_exclude: false,
    });
    assert_eq!(r1.step.effects.len(), 1);
    // Second rating on same Work is queued behind `cmd-persist-1`.
    let r2 = store.send(ActionIntent::RateWork {
        command_id: "cmd-persist-2".into(),
        work_id: "work-q".into(),
        binding_id: None,
        expected_version: Some(ver(2)),
        previous_rating100: Some(80),
        input: WorkRatingInput::Stars { stars: 5 },
        active_filter_may_exclude: false,
    });
    assert!(r2.step.effects.is_empty());

    let _ = store.send(ActionIntent::ConnectionInterrupted {
        reason: "link lost".into(),
    });

    // Close MUST emit PersistUnresolved and wait before setting `closed = true`!
    let closing = store.send(ActionIntent::Close);
    assert!(!closing.view.closed);
    let persist_tid = match &closing.step.effects[0] {
        Effect::Run {
            id,
            work: ActionWork::PersistUnresolved { commands },
        } => {
            assert_eq!(commands.len(), 1);
            assert_eq!(commands[0].command_id, "cmd-persist-1");
            *id
        }
        other => panic!("expected PersistUnresolved, got {other:?}"),
    };
    let persisted_cmds = store.state().unresolved_commands();
    let closed = store.receive(persist_tid, ActionReply::UnresolvedPersisted);
    assert!(closed.view.closed);
    assert!(
        closed
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ActionFact::Closed { .. }))
    );

    // Restore from persisted unresolved commands -> ReconcilePending emits ReconcileCommand with frozen payload!
    let mut restored = Store::new(ActionCenter::from_persisted(persisted_cmds));
    let rec = restored.send(ActionIntent::ReconcilePending);
    let rec_tid = match &rec.step.effects[0] {
        Effect::Run {
            id,
            work:
                ActionWork::ReconcileCommand {
                    command_id, frozen, ..
                },
        } => {
            assert_eq!(command_id, "cmd-persist-1");
            assert_eq!(frozen.target_entity_id, "work-q");
            *id
        }
        other => panic!("expected ReconcileCommand, got {other:?}"),
    };

    // ConfirmedNotApplied settles cleanly and unlocks `work-q` for subsequent commands!
    let not_applied = restored.receive(
        rec_tid,
        ActionReply::Reconciled {
            command_id: "cmd-persist-1".into(),
            outcome: ReconcileOutcome::ConfirmedNotApplied,
        },
    );
    assert!(matches!(
        not_applied.view.commands["cmd-persist-1"].status,
        CommandStatus::Failed { .. }
    ));

    let next_rate = restored.send(ActionIntent::RateWork {
        command_id: "cmd-after-reconcile".into(),
        work_id: "work-q".into(),
        binding_id: None,
        expected_version: Some(ver(1)),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 3 },
        active_filter_may_exclude: false,
    });
    assert!(matches!(
        &next_rate.step.effects[0],
        Effect::Run {
            work: ActionWork::ExecuteWorkRating { command_id, .. },
            ..
        } if command_id == "cmd-after-reconcile"
    ));
}

// ============================================================================
// 20. P1-15: Search backward pagination after sliding-window eviction
// ============================================================================

#[test]
fn view_session_search_backward_pagination_after_window_eviction() {
    let mut store = Store::new(ViewSession::new(
        "sess-search-back",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let _ = store.send(ViewIntent::EnterSearch);
    let s0 = store.send(ViewIntent::UpdateSearchText {
        text: "needle".into(),
    });
    let t0 = match &s0.step.effects[0] {
        Effect::Run {
            id,
            work:
                ViewWork::ExecuteSearch {
                    direction: PageRequestDirection::Initial,
                    cursor: None,
                    ..
                },
        } => *id,
        other => panic!("expected initial ExecuteSearch, got {other:?}"),
    };
    let search_gen = s0.view.generation;
    let _ = store.receive(
        t0,
        ViewReply::SearchLoaded {
            generation: search_gen,
            direction: PageRequestDirection::Initial,
            readiness: SearchReadinessPhase::Ready,
            read_version: Some(read_ver(1)),
            page: sample_page(
                vec![sample_row("hit-p0", Some("hit-p0"), None, false)],
                Some("sc-1"),
                None,
            ),
            total_rows: 5,
        },
    );

    // Load 4 more search pages (p1..p4) -> evicts p0 and p1 from the 3-page resident window!
    let cursors = [
        ("hit-p1", Some("sc-2"), "sc-1"),
        ("hit-p2", Some("sc-3"), "sc-2"),
        ("hit-p3", Some("sc-4"), "sc-3"),
        ("hit-p4", None, "sc-4"),
    ];
    for (row_id, next_cur, expected_req_cur) in cursors {
        let step = store.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Next,
        });
        let tid = match &step.step.effects[0] {
            Effect::Run {
                id,
                work:
                    ViewWork::ExecuteSearch {
                        direction: PageRequestDirection::Next,
                        cursor,
                        ..
                    },
            } => {
                assert_eq!(cursor.as_deref(), Some(expected_req_cur));
                *id
            }
            other => panic!("expected Next ExecuteSearch, got {other:?}"),
        };
        let _ = store.receive(
            tid,
            ViewReply::SearchLoaded {
                generation: search_gen,
                direction: PageRequestDirection::Next,
                readiness: SearchReadinessPhase::Ready,
                read_version: Some(read_ver(1)),
                page: sample_page(
                    vec![sample_row(row_id, Some(row_id), None, false)],
                    next_cur,
                    None,
                ),
                total_rows: 5,
            },
        );
    }

    assert!(
        store
            .state()
            .view()
            .rows
            .iter()
            .all(|r| r.row_id != "hit-p0")
    );
    assert!(
        store
            .state()
            .view()
            .rows
            .iter()
            .all(|r| r.row_id != "hit-p1")
    );
    assert!(store.state().view().has_previous);

    // Request Prev -> MUST dispatch `ExecuteSearch { direction: Prev, cursor: Some("sc-1") }` (NOT QueryPage!)
    let prev1 = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Prev,
    });
    let prev1_tid = match &prev1.step.effects[0] {
        Effect::Run {
            id,
            work:
                ViewWork::ExecuteSearch {
                    direction: PageRequestDirection::Prev,
                    cursor,
                    ..
                },
        } => {
            assert_eq!(cursor.as_deref(), Some("sc-1"));
            *id
        }
        other => panic!("expected Prev ExecuteSearch for p1, got {other:?}"),
    };
    let restored_p1 = store.receive(
        prev1_tid,
        ViewReply::SearchLoaded {
            generation: search_gen,
            direction: PageRequestDirection::Prev,
            readiness: SearchReadinessPhase::Ready,
            read_version: Some(read_ver(1)),
            page: sample_page(
                vec![sample_row("hit-p1", Some("hit-p1"), None, false)],
                Some("sc-2"),
                None,
            ),
            total_rows: 5,
        },
    );
    assert_eq!(restored_p1.view.rows[0].row_id, "hit-p1");
    assert!(restored_p1.view.has_previous);

    // Request Prev again -> MUST dispatch `ExecuteSearch { direction: Prev, cursor: None }` to restore Page 0!
    let prev0 = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Prev,
    });
    let prev0_tid = match &prev0.step.effects[0] {
        Effect::Run {
            id,
            work:
                ViewWork::ExecuteSearch {
                    direction: PageRequestDirection::Prev,
                    cursor,
                    ..
                },
        } => {
            assert_eq!(*cursor, None);
            *id
        }
        other => panic!("expected Prev ExecuteSearch for p0, got {other:?}"),
    };
    let restored_p0 = store.receive(
        prev0_tid,
        ViewReply::SearchLoaded {
            generation: search_gen,
            direction: PageRequestDirection::Prev,
            readiness: SearchReadinessPhase::Ready,
            read_version: Some(read_ver(1)),
            page: sample_page(
                vec![sample_row("hit-p0", Some("hit-p0"), None, false)],
                Some("sc-1"),
                None,
            ),
            total_rows: 5,
        },
    );
    assert_eq!(restored_p0.view.rows[0].row_id, "hit-p0");
    assert!(!restored_p0.view.has_previous);
}

// ============================================================================
// 21. P1-16: PermissionDenied / Unauthenticated purges snapshot & columns
// ============================================================================

#[test]
fn view_session_permission_denied_clears_published_snapshot_and_columns() {
    let mut spec = preset_spec("native");
    spec.presentation.layout = ViewLayout::Column;
    let mut store = Store::new(ViewSession::new("sess-perm", "native", spec));

    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_tid = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected QueryPage"),
    };
    let loaded = store.receive(
        init_tid,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(
                vec![
                    sample_row("dir-secret", None, None, true),
                    sample_row("file-secret", Some("w-secret"), Some(80), false),
                ],
                Some("next-cur"),
                None,
            ),
            total_rows: 2,
            anchor_row_id: Some("file-secret".into()),
            directory_mount: None,
        },
    );
    assert_eq!(loaded.view.rows.len(), 2);

    // Open column 1 AND keep a page-next request in flight.
    let col_req = store.send(ViewIntent::ColumnSelectEntry {
        column_index: 0,
        row_id: "dir-secret".into(),
    });
    let col_tid = match &col_req.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected LoadColumnPage"),
    };
    // The next cursor belongs to the parent column, never to the loading child.
    let next_req = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
    let (next_tid, column_generation) = match &next_req.step.effects[0] {
        Effect::Run {
            id,
            work:
                ViewWork::LoadColumnPage {
                    column_generation,
                    direction: PageRequestDirection::Next,
                    ..
                },
        } => (*id, *column_generation),
        _ => panic!("expected the next parent page"),
    };
    let gen_before = store.state().view().generation;

    // Denial on the parent must also purge and cancel its pending child.
    let denied = store.receive(
        next_tid,
        ViewReply::ColumnFailed {
            column_index: 0,
            column_generation,
            error: UiError::permission_denied("access revoked"),
        },
    );
    assert!(denied.view.generation > gen_before);
    assert!(denied.view.rows.is_empty());
    assert!(denied.view.selection.is_none());
    assert!(denied.view.anchor.is_none());
    assert_eq!(denied.view.total_rows, 0);
    assert_eq!(denied.view.resident_page_count, 0);
    assert!(
        denied
            .step
            .effects
            .contains(&Effect::Cancel { id: col_tid }),
        "outstanding column load must be cancelled on auth revocation"
    );
    let nav = denied.view.column_navigator.as_ref().unwrap();
    assert!(nav.columns.iter().all(|c| c.rows.is_empty()));
    assert!(nav.inspector_file.is_none());
    assert!(denied.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::AuthorizationRevoked { generation, .. } if *generation == denied.view.generation
    )));
}

// ============================================================================
// 22. P1-17: ViewSession waits for verified MediaResolved & checks generation
// ============================================================================

#[test]
fn view_session_media_open_waits_for_live_resolution_and_checks_generation() {
    let mut store = Store::new(ViewSession::new(
        "sess-media",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_tid = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected QueryPage"),
    };
    let _ = store.receive(
        init_tid,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Initial,
            read_version: read_ver(7),
            page: sample_page(
                vec![sample_row("w-1", Some("w-1"), Some(80), false)],
                None,
                None,
            ),
            total_rows: 1,
            anchor_row_id: None,
            directory_mount: None,
        },
    );

    // OpenMedia MUST emit ResolveOpenMedia and MUST NOT publish MediaOpenReady yet!
    let open = store.send(ViewIntent::OpenMedia {
        row_id: "w-1".into(),
        member_index: Some(1),
    });
    assert!(open.view.resolved_media.is_none());
    assert!(
        open.step
            .facts
            .iter()
            .all(|f| !matches!(f, ViewFact::MediaOpenReady { .. }))
    );
    let res_tid = match &open.step.effects[0] {
        Effect::Run {
            id,
            work:
                ViewWork::ResolveOpenMedia {
                    generation,
                    row_id,
                    member_index,
                    read_version,
                    ..
                },
        } => {
            assert_eq!(*generation, 2);
            assert_eq!(row_id, "w-1");
            assert_eq!(*member_index, Some(1));
            assert_eq!(*read_version, Some(read_ver(7)));
            *id
        }
        other => panic!("expected ResolveOpenMedia, got {other:?}"),
    };

    // Stale generation reply MUST be dropped!
    let stale = store.receive(
        res_tid,
        ViewReply::MediaResolved {
            generation: 1,
            target: Box::new(sample_media_target(
                "f-stale",
                Some("w-1"),
                MediaItemKind::Video,
            )),
        },
    );
    assert!(stale.view.resolved_media.is_none());
    assert!(stale.step.facts.is_empty());

    assert_eq!(stale.step.admission, Admission::InvalidReply);
    // A corrected result on the original task still publishes MediaOpenReady.
    let mut target = sample_media_target("f-verified", Some("w-1"), MediaItemKind::Video);
    target.session_id = "sess-media".into();
    target.query_generation = 2;
    target.row_id = "w-1".into();
    let ok = store.receive(
        res_tid,
        ViewReply::MediaResolved {
            generation: 2,
            target: Box::new(target),
        },
    );
    assert_eq!(
        ok.view.resolved_media.as_ref().map(|t| t.file_id.as_str()),
        Some("f-verified")
    );
    assert!(ok.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::MediaOpenReady { target } if target.file_id == "f-verified"
    )));

    // MediaResolveFailed surfaces typed error and clears resolved_media!
    let open3 = store.send(ViewIntent::OpenMedia {
        row_id: "w-1".into(),
        member_index: None,
    });
    let res_tid3 = match &open3.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ResolveOpenMedia"),
    };
    let fail = store.receive(
        res_tid3,
        ViewReply::MediaResolveFailed {
            generation: 2,
            row_id: "w-1".into(),
            error: UiError::version_changed("file replaced"),
        },
    );
    assert!(fail.view.resolved_media.is_none());
    assert_eq!(
        fail.view.media_error.as_ref().map(|e| e.code),
        Some(UiErrorCode::VersionChanged)
    );
    assert!(fail.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::MediaOpenFailed { error, .. } if error.code == UiErrorCode::VersionChanged
    )));
}

// ============================================================================
// 23. P1-18: Thumbnail pixel-byte budget, no prefetch thrash, bounded failures
// ============================================================================

#[test]
fn thumbnails_enforce_pixel_budget_stop_prefetch_thrash_and_cap_failures() {
    const TILE_BYTES: u64 = 160 * 160 * 4;
    let budget = ResourceBudget {
        max_active_players: 2,
        max_concurrent_decodes: 4,
        max_decoded_pixel_bytes: 2 * TILE_BYTES,
        max_visible_output_leases: 4,
        max_cache_bytes: 10_000_000,
        cache_low_watermark_bytes: 5_000_000,
    };
    let mut store = Store::new(ThumbnailWindowSession::new("vp-budget", budget));
    let req = |hash: &str| ThumbnailRequest {
        key: ThumbnailKey {
            file_hash: hash.into(),
            derivation_kind: ThumbnailDerivationKind::ImagePreview,
            pixel_tier: ThumbnailPixelTier::Small,
        },
        file_id: format!("f-{hash}"),
        expected_size: 400,
    };

    // (a) Even though max_concurrent_decodes == 4 and max_visible_output_leases == 4,
    // two small RGBA outputs exhaust the pixel budget.
    let s1 = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-budget".into(),
        generation: 1,
        visible: vec![req("v1")],
        prefetch: vec![req("p1"), req("p2"), req("p3")],
    });
    assert_eq!(
        s1.step.effects.len(),
        2,
        "decoded pixel byte budget MUST cap scheduled decodes to 2!"
    );

    // Complete v1 and p1 -> pixel byte budget is now saturated.
    let t_v1 = match &s1.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected v1"),
    };
    let t_p1 = match &s1.step.effects[1] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected p1"),
    };
    let _ = store.receive(
        t_v1,
        ThumbnailReply::Decoded {
            key: req("v1").key,
            generation: 1,
            lease_id: "lease-v1".into(),
            decoded_bytes: TILE_BYTES,
            cache_bytes: 4096,
        },
    );
    let d_p1 = store.receive(
        t_p1,
        ThumbnailReply::Decoded {
            key: req("p1").key,
            generation: 1,
            lease_id: "lease-p1".into(),
            decoded_bytes: TILE_BYTES,
            cache_bytes: 4096,
        },
    );
    // (b) Saturated prefetch MUST NOT evict p1 just to schedule p2/p3 in an infinite thrash loop!
    assert!(
        d_p1.step.effects.is_empty(),
        "saturated prefetch must stop scheduling instead of evicting & thrashing!"
    );
    assert_eq!(d_p1.view.decoded_pixel_bytes, 2 * TILE_BYTES);
    assert_eq!(d_p1.view.ready_leases.len(), 2);

    // (c) Permanent decode failure (`retryable == false`) MUST NOT loop infinitely within the same generation!
    let s2 = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-budget".into(),
        generation: 2,
        visible: vec![req("bad-perm")],
        prefetch: Vec::new(),
    });
    let perm_tid = s2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ThumbnailWork::DecodeThumbnail { request, .. },
            } if request.key.file_hash == "bad-perm" => Some(*id),
            _ => None,
        })
        .expect("expected decode for bad-perm");
    let failed_perm = store.receive(
        perm_tid,
        ThumbnailReply::DecodeFailed {
            key: req("bad-perm").key,
            generation: 2,
            error: UiError::failed_precondition("corrupt image"),
        },
    );
    assert!(
        failed_perm.step.effects.is_empty(),
        "permanent decode failure MUST NOT reschedule!"
    );
    let repeat_vp = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-budget".into(),
        generation: 2,
        visible: vec![req("bad-perm")],
        prefetch: Vec::new(),
    });
    assert!(
        repeat_vp.step.effects.is_empty(),
        "same generation must keep permanent failure suppressed until RetryFailed or new generation!"
    );

    // Explicit RetryFailed allows re-attempting the failed key!
    let retried = store.send(ThumbnailIntent::RetryFailed);
    assert_eq!(retried.step.effects.len(), 1);

    // (d) Retryable failure (`retryable == true`) stops after MAX_RETRYABLE_DECODE_ATTEMPTS!
    let s3 = store.send(ThumbnailIntent::SetViewport {
        viewport_id: "vp-budget".into(),
        generation: 3,
        visible: vec![req("flaky")],
        prefetch: Vec::new(),
    });
    let mut next_tid = s3
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ThumbnailWork::DecodeThumbnail { request, .. },
            } if request.key.file_hash == "flaky" => Some(*id),
            _ => None,
        })
        .expect("expected initial flaky decode");
    for attempt in 1..=MAX_RETRYABLE_DECODE_ATTEMPTS {
        let step = store.receive(
            next_tid,
            ThumbnailReply::DecodeFailed {
                key: req("flaky").key,
                generation: 3,
                error: UiError::new(UiErrorCode::Unavailable, "transient io").with_retryable(true),
            },
        );
        if attempt < MAX_RETRYABLE_DECODE_ATTEMPTS {
            next_tid = match &step.step.effects[0] {
                Effect::Run { id, .. } => *id,
                other => panic!("expected bounded retry {attempt}, got {other:?}"),
            };
        } else {
            assert!(
                step.step.effects.is_empty(),
                "retryable failures MUST halt after MAX_RETRYABLE_DECODE_ATTEMPTS!"
            );
        }
    }
}

// ============================================================================
// 24. P1-19: Stale switch-time StopAudio reply cannot advance Close drain
// ============================================================================

#[test]
fn media_stage_stale_switch_stop_audio_cannot_advance_close_drain() {
    let seq = MediaSequence::Works {
        groups: vec![WorkMediaGroup {
            work_id: "w1".into(),
            title: "Work 1".into(),
            rating100: None,
            members: vec![
                sample_media_target("vid-1", Some("w1"), MediaItemKind::Video),
                sample_media_target("vid-2", Some("w1"), MediaItemKind::Video),
            ],
        }],
    };
    let mut store = Store::new(MediaStageSession::new("media-close-race"));
    let _ = store.send(MediaStageIntent::OpenSequence {
        sequence: seq,
        group_index: 0,
        member_index: 0,
    });

    // Switching from vid-1 (Video) to vid-2 (Video) emits switch-time StopAudio first!
    let switched = store.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: store.state().view().open_id,
    });
    let switch_stop_tid = switched
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::StopAudio { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected switch-time StopAudio");

    // Begin Close BEFORE switch-time StopAudio finishes!
    let close_start = store.send(MediaStageIntent::Close);
    assert!(
        close_start.step.effects.contains(&Effect::Cancel {
            id: switch_stop_tid
        }),
        "Close must cancel switch-time StopAudio"
    );
    let drain_tid = close_start
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::DrainReads { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected DrainReads");

    let drained = store.receive(drain_tid, MediaStageReply::ReadsDrained { error: None });
    assert_eq!(
        drained.view.close_phase,
        MediaStageClosePhase::StoppingAudio
    );
    let close_stop_tid = match &drained.step.effects[0] {
        Effect::Run {
            id,
            work: MediaStageWork::StopAudio { .. },
        } => *id,
        other => panic!("expected close-slot StopAudio, got {other:?}"),
    };
    assert_ne!(switch_stop_tid, close_stop_tid);

    // Deliver the STALE switch-time AudioStopped reply -> MUST NOT advance StoppingAudio!
    let stale_reply = store.receive(
        switch_stop_tid,
        MediaStageReply::AudioStopped { error: None },
    );
    assert_eq!(
        stale_reply.view.close_phase,
        MediaStageClosePhase::StoppingAudio,
        "stale switch-time AudioStopped MUST NEVER advance close drain!"
    );
    assert!(stale_reply.step.effects.is_empty());

    // Deliver the authoritative close-slot AudioStopped reply -> advances to ReleasingSurfaces!
    let real_reply = store.receive(
        close_stop_tid,
        MediaStageReply::AudioStopped { error: None },
    );
    assert_eq!(
        real_reply.view.close_phase,
        MediaStageClosePhase::ReleasingSurfaces
    );
    assert!(matches!(
        &real_reply.step.effects[0],
        Effect::Run {
            work: MediaStageWork::ReleaseSurfaces { .. },
            ..
        }
    ));
}

// ============================================================================
// 25. P1-20 & P1-21: RunNow tracking & PaidSync non-replaceable apply slot
// ============================================================================

#[test]
fn subscriptions_run_now_failure_refresh_persistence_and_mismatched_receipt() {
    let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));
    let acct = "01950000-0000-7000-8000-0000000000a1";

    let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: None,
            groups: vec![sample_provider_group("provider-a", vec![(acct, true)])],
        },
    );
    let row = SubscriptionRowState {
        subscription_id: "sub-rn".into(),
        revision: 5,
        draft: sample_subscription_draft("provider-a", acct, "creator-rn"),
        draft_dirty: false,
        draft_base_revision: None,
        draft_conflict: false,
        server_revision: Some(5),
        next_check_at_ms: None,
        next_run_at_ms: None,
        blocked_reason: None,
        effective_route: EffectiveRouteDisplay {
            source: EffectiveRouteSource::SubscriptionConfig,
            choice: Some(RouteChoiceValue::Direct),
            ready: true,
            unavailable_reason: None,
        },
        active_run_command_id: None,
        active_route_choice: None,
        live_progress: None,
        run_now: None,
        can_withdraw_pending: false,
        can_cancel_active_job: false,
        observation_key: None,
        last_settled_run: None,
        settled_quarantine_count: 0,
        settlement_reconciliation_pending_run_id: None,
        settlement_reconciliation_lagging: false,
        run_history: Vec::new(),
    };
    let gp = store.send(SubscriptionOpsIntent::LoadGroupPage {
        provider_id: "provider-a".into(),
        reset: true,
    });
    let gp_tid = match &gp.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListGroupSubscriptions"),
    };
    let _ = store.receive(
        gp_tid,
        SubscriptionOpsReply::GroupPageLoaded {
            provider_id: "provider-a".into(),
            entries: vec![row.clone()],
            next_cursor: None,
            append: false,
        },
    );

    // (a) Definitive RunNowFailed clears Pending state and unblocks retry!
    let rn1 = store.send(SubscriptionOpsIntent::RunNow {
        request_id: "req-fail".into(),
        subscription_id: "sub-rn".into(),
        expected_revision: 5,
        defer: true,
    });
    let rn1_tid = match &rn1.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected RunSubscriptionNow"),
    };
    let failed = store.receive(
        rn1_tid,
        SubscriptionOpsReply::RunNowFailed {
            subscription_id: "sub-rn".into(),
            request_id: "req-fail".into(),
            error: UiError::failed_precondition("account disabled"),
        },
    );
    assert!(failed.view.groups[0].entries[0].run_now.is_none());
    assert!(failed.view.last_error.is_some());

    // Subsequent RunNow click succeeds immediately!
    let rn2 = store.send(SubscriptionOpsIntent::RunNow {
        request_id: "req-ok".into(),
        subscription_id: "sub-rn".into(),
        expected_revision: 5,
        defer: true,
    });
    let rn2_tid = match &rn2.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected second RunSubscriptionNow"),
    };

    // (b) Group refresh MUST preserve unresolved RunNow tracking & frozen expected_revision!
    let gp2 = store.send(SubscriptionOpsIntent::LoadGroupPage {
        provider_id: "provider-a".into(),
        reset: true,
    });
    let gp2_tid = match &gp2.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListGroupSubscriptions"),
    };
    let refreshed = store.receive(
        gp2_tid,
        SubscriptionOpsReply::GroupPageLoaded {
            provider_id: "provider-a".into(),
            entries: vec![row],
            next_cursor: None,
            append: false,
        },
    );
    assert!(matches!(
        &refreshed.view.groups[0].entries[0].run_now,
        Some(RunNowState::Pending { request_id }) if request_id == "req-ok"
    ));

    // (c) Late mismatched RunNowReceipt (stale task_id OR wrong request_id) MUST be ignored!
    let late_mismatch = store.receive(
        rn1_tid,
        SubscriptionOpsReply::RunNowReceipt {
            subscription_id: "sub-rn".into(),
            state: RunNowState::Accepted {
                request_id: "req-fail".into(),
                run_command_id: "job-wrong".into(),
            },
        },
    );
    assert!(matches!(
        &late_mismatch.view.groups[0].entries[0].run_now,
        Some(RunNowState::Pending { request_id }) if request_id == "req-ok"
    ));

    let wrong_req_id = store.receive(
        rn2_tid,
        SubscriptionOpsReply::RunNowReceipt {
            subscription_id: "sub-rn".into(),
            state: RunNowState::Accepted {
                request_id: "req-other".into(),
                run_command_id: "job-wrong-2".into(),
            },
        },
    );
    assert!(matches!(
        &wrong_req_id.view.groups[0].entries[0].run_now,
        Some(RunNowState::Pending { request_id }) if request_id == "req-ok"
    ));

    // ConnectionInterrupted -> ReconcileRunNow preserves frozen expected_revision == 5!
    let _ = store.send(SubscriptionOpsIntent::ConnectionInterrupted {
        reason: "disconnect".into(),
    });
    let recon = store.send(SubscriptionOpsIntent::ReconcileRunNow);
    assert!(matches!(
        &recon.step.effects[0],
        Effect::Run {
            work: SubscriptionOpsWork::RunSubscriptionNow {
                request_id,
                expected_revision: 5,
                query: true,
                ..
            },
            ..
        } if request_id == "req-ok"
    ));
}

#[test]
fn subscriptions_paid_sync_preview_clear_binding_and_non_replaceable_apply() {
    let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));
    let acct1 = "01950000-0000-7000-8000-0000000000a1";
    let acct2 = "01950000-0000-7000-8000-0000000000a2";

    let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: None,
            groups: vec![sample_provider_group(
                "provider-a",
                vec![(acct1, true), (acct2, true)],
            )],
        },
    );

    let make_preview = |id: &str, acct: &str| PaidSyncPreviewState {
        preview_id: id.into(),
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        provider: "provider-a".into(),
        account_id: acct.into(),
        batch_id: format!("batch-{id}"),
        rule_version: 1,
        created_at_ms: 1000,
        expires_at_ms: 9000,
        complete: true,
        is_expired: false,
        can_apply_pause_missing: false,
        incomplete_reason: None,
        indeterminate_count: 0,
        warnings: Vec::new(),
        items: Vec::new(),
        added_count: 1,
        existing_count: 0,
        conflict_count: 0,
        may_pause_count: 0,
        last_receipt: None,
    };

    // Load preview pv-1.
    let pv1 = store.send(SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: acct1.into(),
        route: RouteChoiceValue::Direct,
    });
    let pv1_tid = match &pv1.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected PreviewPaidSync"),
    };
    let loaded1 = store.dispatch_at(
        1000,
        Input::Receive {
            id: pv1_tid,
            reply: SubscriptionOpsReply::PaidSyncPreviewLoaded {
                sampled_unix_ms: Some(1000),
                preview: Box::new(make_preview("pv-1", acct1)),
            },
        },
    );
    assert_eq!(
        loaded1
            .view
            .paid_sync_preview
            .as_ref()
            .map(|p| p.preview_id.as_str()),
        Some("pv-1")
    );

    // (a) Requesting a second preview IMMEDIATELY clears pv-1 before the new preview arrives!
    let pv2 = store.send(SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: acct1.into(),
        route: RouteChoiceValue::Direct,
    });
    assert!(
        pv2.view.paid_sync_preview.is_none(),
        "new RequestPaidSyncPreview MUST clear prior preview immediately!"
    );
    let pv2_tid = match &pv2.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected second PreviewPaidSync"),
    };
    let _ = store.dispatch_at(
        1500,
        Input::Receive {
            id: pv2_tid,
            reply: SubscriptionOpsReply::PaidSyncPreviewLoaded {
                sampled_unix_ms: Some(1500),
                preview: Box::new(make_preview("pv-2", acct1)),
            },
        },
    );

    // Mismatched preview_id or account_id MUST be rejected!
    let bad_pv = store.dispatch_at(
        2000,
        Input::Send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms: Some(2000),
            command_id: "cmd-bad-pv".into(),
            preview_id: "pv-1".into(),
            account_id: acct1.into(),
            pause_missing: false,
        }),
    );
    assert!(bad_pv.step.effects.is_empty());
    let bad_acct = store.dispatch_at(
        2000,
        Input::Send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms: Some(2000),
            command_id: "cmd-bad-acct".into(),
            preview_id: "pv-2".into(),
            account_id: acct2.into(),
            pause_missing: false,
        }),
    );
    assert!(bad_acct.step.effects.is_empty());

    // Submit valid ApplyPaidSync -> runs in a non-replaceable slot!
    let apply = store.dispatch_at(
        2000,
        Input::Send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms: Some(2000),
            command_id: "cmd-apply-1".into(),
            preview_id: "pv-2".into(),
            account_id: acct1.into(),
            pause_missing: false,
        }),
    );
    let apply_tid = match &apply.step.effects[0] {
        Effect::Run {
            id,
            work: SubscriptionOpsWork::ApplyPaidSync { .. },
        } => *id,
        other => panic!("expected ApplyPaidSync, got {other:?}"),
    };
    assert!(
        apply
            .view
            .in_flight_paid_sync_applies
            .contains(&"cmd-apply-1".to_owned())
    );

    // (b) Requesting a new preview OR dismissing the dialog MUST NOT cancel `apply_tid`!
    let new_pv = store.send(SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: acct2.into(),
        route: RouteChoiceValue::Direct,
    });
    assert!(
        !new_pv
            .step
            .effects
            .contains(&Effect::Cancel { id: apply_tid }),
        "RequestPaidSyncPreview must NEVER cancel an in-flight ApplyPaidSync!"
    );
    let dismissed = store.send(SubscriptionOpsIntent::CancelPaidSyncPreview);
    assert!(
        !dismissed
            .step
            .effects
            .contains(&Effect::Cancel { id: apply_tid }),
        "CancelPaidSyncPreview must NEVER cancel an in-flight ApplyPaidSync!"
    );
    assert!(
        dismissed
            .view
            .in_flight_paid_sync_applies
            .contains(&"cmd-apply-1".to_owned())
    );

    // Receipt still lands cleanly in `last_paid_sync_receipt` even after dialog dismissal!
    let applied = store.receive(
        apply_tid,
        SubscriptionOpsReply::PaidSyncApplied {
            receipt: Box::new(PaidSyncApplyReceiptState {
                command_id: "cmd-apply-1".into(),
                preview_id: "pv-2".into(),
                complete: true,
                pause_missing: false,
                duplicate: false,
                created_count: 1,
                reused_count: 0,
                paused_count: 0,
                conflict_count: 0,
                items: Vec::new(),
            }),
        },
    );
    assert!(applied.view.in_flight_paid_sync_applies.is_empty());
    assert_eq!(
        applied
            .view
            .last_paid_sync_receipt
            .as_ref()
            .map(|r| r.command_id.as_str()),
        Some("cmd-apply-1")
    );
}

// ============================================================================
// 26. P1-23: Authoritative whole-command batch summary & multi-Work mappings
// ============================================================================

#[test]
fn activity_view_this_batch_authoritative_summary_and_multi_work_ids() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let open = store.send(ActivityIntent::OpenViewThisBatch {
        run_command_id: "job-batch-sum".into(),
    });
    let tid1 = match &open.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobResults"),
    };

    let summary = BatchResultsSummary {
        processed_count: 126,
        added_projected_files: 2,
        updated_projected_files: 0,
        imported_file_count: 2,
        imported_work_count: 3,
        unchanged_count: 0,
        confirmed_skip_count: 119,
        skipped_count: 119,
        failed_count: 5,
        quarantined_count: 0,
        directory_count: 0,
        missing_mapping_count: 0,
        total_targets: 126,
        results_expired: false,
        imported_file_ids: vec!["f-1".into(), "f-2".into()],
        imported_work_ids: vec!["w-1".into(), "w-2".into(), "w-3".into()],
    };

    // Page 1 has a multi-Work file (`f-1` bound to both `w-1` and `w-2`) + whole-command summary.
    let p1 = store.receive(
        tid1,
        ActivityReply::JobResultsLoaded {
            run_command_id: "job-batch-sum".into(),
            coverage: ResultsCoverage::Complete,
            entries: vec![BatchResultEntry {
                target_key: "t-1".into(),
                outcome: BatchResultOutcome::Added,
                projected: true,
                quarantined: false,
                directory: false,
                file_id: Some("f-1".into()),
                work_id: Some("w-1".into()),
                work_ids: vec!["w-1".into(), "w-2".into()],
            }],
            summary: Some(summary.clone()),
            next_cursor: Some("page-2".into()),
            local_visible_files: None,
        },
    );
    let bv1 = p1.view.view_this_batch.as_ref().unwrap();
    assert_eq!(bv1.confirmed_skip_count, 119);
    assert_eq!(bv1.failed_count, 5);
    assert_eq!(bv1.total_targets, 126);
    assert_eq!(bv1.imported_file_count(), 2);
    assert_eq!(bv1.imported_work_count(), 3);
    assert_eq!(bv1.imported_work_ids, vec!["w-1", "w-2", "w-3"]);

    // Page 2 repeats the authoritative summary + adds `f-2` (`w-3`): counts MUST NOT double!
    let next = store.send(ActivityIntent::LoadNextBatchResultsPage);
    let tid2 = match &next.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected second ListJobResults"),
    };
    let p2 = store.receive(
        tid2,
        ActivityReply::JobResultsLoaded {
            run_command_id: "job-batch-sum".into(),
            coverage: ResultsCoverage::Complete,
            entries: vec![BatchResultEntry {
                target_key: "t-2".into(),
                outcome: BatchResultOutcome::Added,
                projected: true,
                quarantined: false,
                directory: false,
                file_id: Some("f-2".into()),
                work_id: Some("w-3".into()),
                work_ids: vec!["w-3".into()],
            }],
            summary: Some(summary),
            next_cursor: None,
            local_visible_files: None,
        },
    );
    let bv2 = p2.view.view_this_batch.as_ref().unwrap();
    assert_eq!(bv2.status, BatchViewStatus::Ready);
    assert_eq!(bv2.confirmed_skip_count, 119);
    assert_eq!(bv2.skipped_count, 119);
    assert_eq!(bv2.failed_count, 5);
    assert_eq!(bv2.total_targets, 126);
    assert_eq!(bv2.imported_file_count(), 2);
    assert_eq!(bv2.imported_work_count(), 3);
    assert_eq!(bv2.imported_file_ids, vec!["f-1", "f-2"]);
    assert_eq!(bv2.imported_work_ids, vec!["w-1", "w-2", "w-3"]);
}

#[test]
fn action_center_persist_failed_retains_error_and_unresolved_commands() {
    let mut store = Store::new(ActionCenter::new());
    let _ = store.send(ActionIntent::RateWork {
        command_id: "cmd-fail-persist".into(),
        work_id: "work-fail-persist".into(),
        binding_id: None,
        expected_version: Some(ver(1)),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 4 },
        active_filter_may_exclude: false,
    });
    let _ = store.send(ActionIntent::ConnectionInterrupted {
        reason: "socket closed".into(),
    });

    let closing = store.send(ActionIntent::Close);
    assert!(!closing.view.closed);
    assert!(closing.view.last_persist_error.is_none());
    let persist_tid = match &closing.step.effects[0] {
        Effect::Run {
            id,
            work: ActionWork::PersistUnresolved { commands },
        } => {
            assert_eq!(commands.len(), 1);
            assert_eq!(commands[0].command_id, "cmd-fail-persist");
            *id
        }
        other => panic!("expected PersistUnresolved, got {other:?}"),
    };

    let persist_err = UiError::new(UiErrorCode::Internal, "disk full");
    let failed = store.receive(
        persist_tid,
        ActionReply::PersistFailed {
            error: persist_err.clone(),
        },
    );
    assert!(failed.view.closed);
    assert_eq!(failed.view.last_persist_error, Some(persist_err));
    assert_eq!(failed.view.unresolved_count, 1);
    assert_eq!(store.state().unresolved_commands().len(), 1);
    assert_eq!(
        store.state().unresolved_commands()[0].command_id,
        "cmd-fail-persist"
    );
}

#[test]
fn item_version_u64_max_peer_id_round_trips_losslessly_as_decimal_string_only() {
    let max_ver = vec![
        ItemPeerVersion {
            peer_id: u64::MAX,
            counter: 42,
        },
        ItemPeerVersion {
            peer_id: (1u64 << 53) + 7,
            counter: 9,
        },
    ];

    // 1. ActionCenter UndoToken + ActionIntent::RateWork
    let token = UndoToken {
        work_id: "work-max".into(),
        restore_rating100: Some(80),
        confirmed_version: max_ver.clone(),
        original_command_id: "cmd-max".into(),
        retain_playback: false,
    };
    let token_json = serde_json::to_string(&token).expect("serialize UndoToken");
    let token_val: serde_json::Value = serde_json::from_str(&token_json).unwrap();
    assert_eq!(
        token_val["confirmed_version"][0]["peer_id"],
        serde_json::Value::String(u64::MAX.to_string())
    );
    assert_eq!(
        token_val["confirmed_version"][1]["peer_id"],
        serde_json::Value::String(((1u64 << 53) + 7).to_string())
    );
    let token_back: UndoToken = serde_json::from_str(&token_json).expect("deserialize UndoToken");
    assert_eq!(token_back, token);

    let intent = ActionIntent::RateWork {
        command_id: "cmd-rate-max".into(),
        work_id: "work-max".into(),
        binding_id: None,
        expected_version: Some(max_ver.clone()),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 5 },
        active_filter_may_exclude: false,
    };
    let intent_json = serde_json::to_string(&intent).expect("serialize RateWork");
    let intent_val: serde_json::Value = serde_json::from_str(&intent_json).unwrap();
    assert_eq!(
        intent_val["expected_version"][0]["peer_id"],
        serde_json::Value::String(u64::MAX.to_string())
    );
    let intent_back: ActionIntent =
        serde_json::from_str(&intent_json).expect("deserialize RateWork");
    assert_eq!(intent_back, intent);

    // A malformed peer must invalidate the whole frontier, including optional versions.
    for invalid in [
        serde_json::json!(0),
        serde_json::json!(u64::MAX),
        serde_json::json!(null),
        serde_json::json!(""),
        serde_json::json!("01"),
        serde_json::json!("+1"),
        serde_json::json!("-1"),
        serde_json::json!("1.0"),
        serde_json::json!(" 1"),
        serde_json::json!("18446744073709551616"),
    ] {
        let mut bad_intent = intent_val.clone();
        bad_intent["expected_version"][1]["peer_id"] = invalid.clone();
        assert!(
            serde_json::from_value::<ActionIntent>(bad_intent).is_err(),
            "{invalid}"
        );
        let mut bad_token = token_val.clone();
        bad_token["confirmed_version"][1]["peer_id"] = invalid.clone();
        assert!(
            serde_json::from_value::<UndoToken>(bad_token).is_err(),
            "{invalid}"
        );
    }

    // 2. InspectorDetail + Connection SyncCommitState
    let detail = InspectorDetail {
        title: "Work".into(),
        source_provider: None,
        media_count: 1,
        rating100: Some(80),
        locked_fields: Vec::new(),
        fields: Vec::new(),
        relations: Vec::new(),
        members: Vec::new(),
        disambiguation: DisambiguationState::None,
        expected_version: Some(max_ver.clone()),
    };
    let detail_json = serde_json::to_string(&detail).unwrap();
    let detail_val: serde_json::Value = serde_json::from_str(&detail_json).unwrap();
    assert_eq!(
        detail_val["expected_version"][0]["peer_id"],
        serde_json::Value::String(u64::MAX.to_string())
    );
    assert_eq!(
        serde_json::from_str::<InspectorDetail>(&detail_json).unwrap(),
        detail
    );

    let commit_state = SyncCommitState::Conflict {
        local_version: max_ver.clone(),
        remote_version: Some(max_ver),
        reason: "diverged".into(),
    };
    let commit_json = serde_json::to_string(&commit_state).unwrap();
    let commit_val: serde_json::Value = serde_json::from_str(&commit_json).unwrap();
    assert_eq!(
        commit_val["local_version"][0]["peer_id"],
        serde_json::Value::String(u64::MAX.to_string())
    );
    assert_eq!(
        commit_val["remote_version"][0]["peer_id"],
        serde_json::Value::String(u64::MAX.to_string())
    );
    assert_eq!(
        serde_json::from_str::<SyncCommitState>(&commit_json).unwrap(),
        commit_state
    );
}

// ============================================================================
// Final Cross-Platform Review Fixes (Items #1–#13)
// ============================================================================

#[test]
fn media_stage_retire_native_media_before_replacing_active_generation() {
    let mut store = Store::new(MediaStageSession::new("pane-retire"));
    let t1 = sample_media_target("img-1", Some("w-1"), MediaItemKind::Image);
    let t2 = sample_media_target("img-2", Some("w-2"), MediaItemKind::Image);

    // First open when no media is active emits OpenMedia immediately (backward compatible).
    let open1 = store.send(MediaStageIntent::OpenTarget { target: t1 });
    assert_eq!(open1.view.media_generation, 1);
    assert!(open1.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: MediaStageWork::OpenMedia {
                media_generation: 1,
                ..
            },
            ..
        }
    )));
    assert!(!open1.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: MediaStageWork::RetireNativeMedia { .. },
            ..
        }
    )));

    // Replacing active generation 1 with target 2 MUST emit RetireNativeMedia { generation: 1 }
    // FIRST and MUST NOT emit OpenMedia until NativeMediaRetired { generation: 1 } arrives!
    let switch = store.send(MediaStageIntent::OpenTarget { target: t2 });
    assert_eq!(switch.view.media_generation, 2);
    assert!(
        !switch.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: MediaStageWork::OpenMedia { .. },
                ..
            }
        )),
        "OpenMedia MUST wait until RetireNativeMedia is acknowledged"
    );
    let retire_tid = switch
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    MediaStageWork::RetireNativeMedia {
                        pane_id,
                        generation,
                    },
            } if pane_id == "pane-retire" && *generation == 1 => Some(*id),
            _ => None,
        })
        .expect("expected RetireNativeMedia { generation: 1 }");

    // A bad receipt does not consume the original retirement request.
    let wrong_ack = store.receive(
        retire_tid,
        MediaStageReply::NativeMediaRetired {
            generation: 99,
            error: None,
        },
    );
    assert!(
        !wrong_ack.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: MediaStageWork::OpenMedia { .. },
                ..
            }
        )),
        "wrong generation ack MUST NOT unblock OpenMedia"
    );
    assert_eq!(wrong_ack.step.admission, Admission::InvalidReply);
    assert!(wrong_ack.step.effects.is_empty());

    // Exact generation 1 acknowledgement unblocks OpenMedia for generation 2!
    let ack = store.receive(
        retire_tid,
        MediaStageReply::NativeMediaRetired {
            generation: 1,
            error: None,
        },
    );
    assert!(ack.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: MediaStageWork::OpenMedia {
                media_generation: 2,
                target,
                ..
            },
            ..
        } if target.file_id == "img-2"
    )));
}

#[test]
fn media_stage_unacknowledged_backend_close_skips_blocking_reader_close() {
    let mut store = Store::new(MediaStageSession::new("pane-unack"));
    let _ = store.send(MediaStageIntent::OpenTarget {
        target: sample_media_target("vid-1", Some("w-1"), MediaItemKind::Video),
    });

    let c1 = store.send(MediaStageIntent::Close);
    let drain_id = c1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::DrainReads { .. },
            } => Some(*id),
            _ => None,
        })
        .unwrap();
    let r1 = store.receive(drain_id, MediaStageReply::ReadsDrained { error: None });
    let stop_id = match &r1.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected StopAudio, got {other:?}"),
    };
    let r2 = store.receive(stop_id, MediaStageReply::AudioStopped { error: None });
    let rel_id = match &r2.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected ReleaseSurfaces, got {other:?}"),
    };
    let r3 = store.receive(rel_id, MediaStageReply::SurfacesReleased { error: None });
    let ack_id = match &r3.step.effects[0] {
        Effect::Run {
            id,
            work: MediaStageWork::AwaitBackendClose { .. },
        } => *id,
        other => panic!("expected AwaitBackendClose, got {other:?}"),
    };

    // Deserialize wire JSON with `acknowledged: false` and string error `"renderer unack"`.
    let unack_reply: MediaStageReply = serde_json::from_str(
        r#"{"kind":"backend_closed","acknowledged":false,"error":"renderer unack"}"#,
    )
    .expect("deserialize BackendClosed with acknowledged=false and string error");
    let r4 = store.receive(ack_id, unack_reply);

    // MUST NOT emit CloseRustReader; MUST transition directly to terminal Closed with clean=false!
    assert!(
        !r4.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: MediaStageWork::CloseRustReader { .. },
                ..
            }
        )),
        "unacknowledged backend close MUST skip blocking CloseRustReader"
    );
    match &r4.view.close_phase {
        MediaStageClosePhase::Closed { report } => {
            assert!(!report.is_clean());
            assert!(report.skipped_rust_reader_close);
            assert!(
                report
                    .backend_errors
                    .iter()
                    .any(|e| e.message.contains("renderer unack"))
            );
            assert!(report.backend_errors.iter().any(|e| {
                e.message
                    .contains("backend close unacknowledged; skipped blocking reader close")
            }));
        }
        other => panic!("expected immediate terminal Closed, got {other:?}"),
    }

    // Legacy JSON omitting `acknowledged` defaults to `acknowledged: true` and runs CloseRustReader!
    let legacy_reply: MediaStageReply =
        serde_json::from_str(r#"{"kind":"backend_closed","error":null}"#)
            .expect("legacy BackendClosed defaults acknowledged=true");
    assert!(matches!(
        legacy_reply,
        MediaStageReply::BackendClosed {
            acknowledged: true,
            error: None
        }
    ));
}

#[test]
fn view_session_sort_by_field_toggles_valid_and_rejects_live_or_unregistered() {
    let spec = preset_spec("recent_imports");
    let mut store = Store::new(ViewSession::new("s-sort", "recent_imports", spec));
    let _ = store.send(ViewIntent::Select {
        row_id: Some("w-anchor".into()),
    });

    // Reject unregistered field with SortRejected + InvalidArgument (no query emitted!).
    let bad_unreg = store.send(ViewIntent::SortByField {
        field_key: "work.nonexistentField".into(),
        direction: None,
    });
    assert!(bad_unreg.step.effects.is_empty());
    assert!(bad_unreg.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::SortRejected {
            field_key,
            error,
            ..
        } if field_key == "work.nonexistentField" && error.code == UiErrorCode::InvalidArgument
    )));

    // Reject non-sortable field (`work.tags` has `sort: false`) cleanly!
    let bad_unsort = store.send(ViewIntent::SortByField {
        field_key: "work.tags".into(),
        direction: None,
    });
    assert!(bad_unsort.step.effects.is_empty());
    assert!(bad_unsort.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::SortRejected { field_key, .. } if field_key == "work.tags"
    )));

    // Reject live field (`run.progress` on Jobs source has `origin == Live`) cleanly!
    let mut jobs_spec = preset_spec("recent_imports");
    jobs_spec.source = ViewSource::Jobs;
    jobs_spec.query = AppViewQuery::default();
    jobs_spec.presentation.fields.clear();
    jobs_spec.presentation.inspector.clear();
    jobs_spec.actions.clear();
    let mut jobs_store = Store::new(ViewSession::new("s-jobs", "jobs", jobs_spec));
    let bad_live = jobs_store.send(ViewIntent::SortByField {
        field_key: "run.progress".into(),
        direction: None,
    });
    assert!(bad_live.step.effects.is_empty());
    assert!(bad_live.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::SortRejected { field_key, error, .. }
            if field_key == "run.progress" && error.message.contains("live")
    )));

    // Valid sort by `work.rating100` defaults to Asc, clears groups, preserves anchor, and requeries!
    let sort_asc = store.send(ViewIntent::SortByField {
        field_key: "work.rating100".into(),
        direction: None,
    });
    assert_eq!(
        sort_asc.view.active_sort_field.as_deref(),
        Some("work.rating100")
    );
    assert_eq!(
        sort_asc.view.active_sort_direction,
        Some(SortDirection::Asc)
    );
    assert!(sort_asc.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ViewWork::QueryPage { spec, .. },
            ..
        } if spec.query.groups.is_empty()
            && spec.query.orders == vec![ScopedOrder::field(Vec::<String>::new(), "work.rating100", SortDirection::Asc)]
    )));

    // Second SortByField on the same field without explicit direction toggles Asc -> Desc!
    let sort_desc = store.send(ViewIntent::SortByField {
        field_key: "work.rating100".into(),
        direction: None,
    });
    assert_eq!(
        sort_desc.view.active_sort_direction,
        Some(SortDirection::Desc)
    );
    assert!(sort_desc.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ViewWork::QueryPage { spec, .. },
            ..
        } if spec.query.orders == vec![ScopedOrder::field(Vec::<String>::new(), "work.rating100", SortDirection::Desc)]
    )));
}

#[test]
fn inspector_disambiguation_updates_member_binding_and_target_identity() {
    let mut store = Store::new(InspectorSession::new());
    let sel = store.send(InspectorIntent::Select {
        target: InspectorTarget {
            row_id: "file-shared".into(),
            item_id: Some("file-shared".into()),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: Some("file-shared".into()),
            expected_hash: Some("h-shared".into()),
            expected_size: Some(4096),
        },
    });
    let tid = match &sel.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected LoadDetail"),
    };
    let loaded = store.receive(
        tid,
        InspectorReply::DetailLoaded {
            generation: 1,
            detail: Box::new(InspectorDetail {
                title: "shared.png".into(),
                source_provider: None,
                media_count: 1,
                rating100: None,
                locked_fields: Vec::new(),
                fields: Vec::new(),
                relations: Vec::new(),
                members: vec![InspectorMemberSummary {
                    artifact_id: "art-A".into(),
                    binding_id: "bind-A".into(),
                    file_id: "file-shared".into(),
                    title: "shared.png".into(),
                    media_kind: MediaItemKind::Image,
                    expected_hash: "h-shared".into(),
                    expected_size: 4096,
                }],
                disambiguation: DisambiguationState::AmbiguousMultiWork {
                    file_id: "file-shared".into(),
                    candidates: vec![
                        WorkBindingCandidate {
                            work_id: "work-A".into(),
                            work_title: "Work A".into(),
                            artifact_id: "art-A".into(),
                            binding_id: "bind-A".into(),
                            rating100: Some(40),
                        },
                        WorkBindingCandidate {
                            work_id: "work-B".into(),
                            work_title: "Work B".into(),
                            artifact_id: "art-B".into(),
                            binding_id: "bind-B".into(),
                            rating100: Some(100),
                        },
                    ],
                    chosen_work_id: None,
                    chosen_artifact_id: None,
                    chosen_binding_id: None,
                },
                expected_version: Some(ver(3)),
            }),
        },
    );
    assert_eq!(loaded.view.resolved_work_id, None);
    assert_eq!(loaded.view.resolved_binding_id, None);

    // Disambiguate to Work B -> updates resolved IDs, member binding, AND target!
    let disambig = store.send(InspectorIntent::SelectDisambiguatedWork {
        work_id: "work-B".into(),
    });
    assert_eq!(disambig.view.resolved_work_id.as_deref(), Some("work-B"));
    assert_eq!(disambig.view.resolved_artifact_id.as_deref(), Some("art-B"));
    assert_eq!(disambig.view.resolved_binding_id.as_deref(), Some("bind-B"));
    let detail = disambig.view.detail.as_ref().unwrap();
    assert_eq!(detail.rating100, Some(100));
    assert_eq!(detail.members[0].artifact_id, "art-B");
    assert_eq!(detail.members[0].binding_id, "bind-B");
    let target = disambig.view.target.as_ref().unwrap();
    assert_eq!(target.work_id.as_deref(), Some("work-B"));
    assert_eq!(target.artifact_id.as_deref(), Some("art-B"));
    assert_eq!(target.binding_id.as_deref(), Some("bind-B"));

    // Both rating writes AND generic work writes freeze Work B's binding_id `bind-B`!
    let prep = store.send(InspectorIntent::PrepareWriteAction {
        action_key: "work.note".into(),
        params: json!({ "note": "updated" }),
    });
    let frozen = prep
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            InspectorFact::WritePrepared { frozen } => Some(frozen),
            _ => None,
        })
        .expect("expected WritePrepared");
    assert_eq!(frozen.target_id, "work-B");
    assert_eq!(frozen.binding_id.as_deref(), Some("bind-B"));
}

#[test]
fn view_session_restore_context_and_set_list_column_prefs() {
    let spec = preset_spec("recent_imports");
    let mut store = Store::new(ViewSession::new("s-restore", "recent_imports", spec));
    let mut custom_prefs = ListColumnPreferences::default_works_list();
    custom_prefs.columns.swap(0, 1); // Put Rating before Title
    custom_prefs.columns[1].width = 360.0;

    let restore = store.send(ViewIntent::RestoreContext {
        layout: ViewLayout::Column,
        path: vec!["2026".into(), "Photos".into()],
        query_override: Some(Box::new(AppViewQuery {
            predicate: None,
            groups: Vec::new(),
            orders: vec![ScopedOrder::field(
                Vec::<String>::new(),
                "work.title",
                SortDirection::Asc,
            )],
            group_tz: None,
        })),
        selection: Some("row-77".into()),
        anchor: Some("row-77".into()),
        list_column_prefs: Some(custom_prefs.clone()),
    });
    assert_eq!(restore.view.layout, ViewLayout::Column);
    assert_eq!(
        restore.view.path,
        vec!["2026".to_owned(), "Photos".to_owned()]
    );
    assert_eq!(restore.view.selection.as_deref(), Some("row-77"));
    assert_eq!(
        restore.view.anchor.as_ref().map(|a| a.row_id.as_str()),
        Some("row-77")
    );
    assert_eq!(
        restore.view.active_sort_field.as_deref(),
        Some("work.title")
    );
    assert_eq!(
        restore.view.list_columns.visible_columns[0].field_key,
        "work.rating100"
    );
    assert_eq!(restore.view.list_columns.visible_columns[1].width, 360.0);
    assert!(restore.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ViewWork::QueryPage {
                direction: PageRequestDirection::Relocate { anchor },
                ..
            },
            ..
        } if anchor.row_id == "row-77"
    )));

    // SetListColumnPreferences updates columns independently without discarding state!
    let mut next_prefs = ListColumnPreferences::default_works_list();
    next_prefs.columns[0].width = 410.0;
    let updated = store.send(ViewIntent::SetListColumnPreferences { prefs: next_prefs });
    assert_eq!(
        updated.view.list_columns.visible_columns[0].field_key,
        "work.title"
    );
    assert_eq!(updated.view.list_columns.visible_columns[0].width, 410.0);
}

#[test]
fn action_center_rejects_category_mismatch_and_enforces_read_only_ceiling() {
    assert_eq!(
        canonical_category_for_action_key("work.rate"),
        Some(ActionCategory::WorkWrite)
    );
    assert_eq!(
        canonical_category_for_action_key("view.save"),
        Some(ActionCategory::WorkWrite)
    );
    assert_eq!(
        canonical_category_for_action_key("item.open"),
        Some(ActionCategory::ReadNav)
    );

    let mut store = Store::new(ActionCenter::new());

    // (a) Disguising `work.rate` under `ActionCategory::ReadNav` MUST be rejected with InvalidArgument!
    let disguised = store.send(ActionIntent::Dispatch {
        command_id: "cmd-disguised".into(),
        category: ActionCategory::ReadNav,
        action_key: "work.rate".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "work-1".into(),
            binding_id: None,
            expected_version: None,
            params: json!({ "stars": 5 }),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: true,
    });
    assert!(
        disguised.step.effects.is_empty(),
        "disguised category MUST emit ZERO ActionWork"
    );
    assert!(disguised.step.facts.iter().any(|f| matches!(
        f,
        ActionFact::CommandRejected {
            command_id,
            error,
            ..
        } if command_id == "cmd-disguised" && error.code == UiErrorCode::InvalidArgument
    )));

    // (b) Enabling read_only_ceiling rejects ALL write categories & RateWork with PermissionDenied
    //     BEFORE emitting any ActionWork!
    let ro = store.send(ActionIntent::SetReadOnlyCeiling { read_only: true });
    assert!(ro.view.read_only_ceiling);

    let ro_dispatch = store.send(ActionIntent::Dispatch {
        command_id: "cmd-ro-write".into(),
        category: ActionCategory::WorkWrite,
        action_key: "work.rate".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "work-1".into(),
            binding_id: None,
            expected_version: None,
            params: json!({ "stars": 4 }),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: true,
    });
    assert!(ro_dispatch.step.effects.is_empty());
    assert!(ro_dispatch.step.facts.iter().any(|f| matches!(
        f,
        ActionFact::CommandRejected {
            command_id,
            error,
            ..
        } if command_id == "cmd-ro-write" && error.code == UiErrorCode::PermissionDenied
    )));

    let ro_rate = store.send(ActionIntent::RateWork {
        command_id: "cmd-ro-rate".into(),
        work_id: "work-1".into(),
        binding_id: None,
        expected_version: None,
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars: 3 },
        active_filter_may_exclude: false,
    });
    assert!(ro_rate.step.effects.is_empty());
    assert!(ro_rate.step.facts.iter().any(|f| matches!(
        f,
        ActionFact::CommandRejected {
            command_id,
            error,
            ..
        } if command_id == "cmd-ro-rate" && error.code == UiErrorCode::PermissionDenied
    )));

    // ReadNav actions remain permitted under read_only_ceiling!
    let ro_read = store.send(ActionIntent::Dispatch {
        command_id: "cmd-ro-read".into(),
        category: ActionCategory::ReadNav,
        action_key: "item.open".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "item-1".into(),
            binding_id: None,
            expected_version: None,
            params: json!({}),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: false,
    });
    assert_eq!(ro_read.step.effects.len(), 1);
}

#[test]
fn view_editor_set_mount_clears_stale_diff_and_confirm_binds_reviewed_digests() {
    let base_spec = preset_spec("similar");
    let rec = ViewRecord {
        item_id: "view-mount-bind".into(),
        spec: base_spec.clone(),
        enabled: true,
    };
    let mut store = Store::new(ViewEditorSession::from_record(
        &rec,
        Some(ver(5)),
        EditorPermissions::full_local(),
    ));

    let (mount_def, mount_query) =
        trove_core::library::views::presets::similar_media_program().unwrap();
    let mount_a = ViewMountSpec {
        definition: mount_def,
        matching: mount_query,
        subroot: vec!["sub-a".into()],
        publish: true,
    };
    let _ = store.send(ViewEditorIntent::SetMount {
        mount: Some(Box::new(mount_a.clone())),
    });
    let pv = store.send(ViewEditorIntent::RequestPreview);
    let pv_tid = match &pv.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected RunIsolatedPreview"),
    };
    let digest_a = store
        .state()
        .draft()
        .mount_plan_digest()
        .unwrap()
        .expect("mount digest");
    let after_pv = store.receive(
        pv_tid,
        ViewEditorReply::PreviewReady {
            preview: Box::new(ViewPreviewResult {
                sections: Vec::new(),
                rows: Vec::new(),
                total_rows: 0,
                mount_diff: Some(MountDiffPreview {
                    current_digest: None,
                    proposed_digest: Some(digest_a.clone()),
                    mount_changed: true,
                    publish_changed: true,
                    added_paths: Vec::new(),
                    removed_paths: Vec::new(),
                    renamed_paths: Vec::new(),
                    conflicts: Vec::new(),
                    truncated: false,
                    requires_confirmation: true,
                }),
            }),
        },
    );
    assert!(after_pv.view.preview.as_ref().unwrap().mount_diff.is_some());
    assert_eq!(
        after_pv.view.preview_proposed_mount_digest.as_deref(),
        Some(digest_a.as_str())
    );
    let base_digest = after_pv
        .view
        .base_version_digest
        .clone()
        .expect("base_version_digest");

    // Wrong proposed_digest or wrong base_version_digest MUST be rejected!
    let bad_proposed = store.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: Some("wrong-digest".into()),
        base_version_digest: Some(base_digest.clone()),
    });
    assert!(!bad_proposed.view.mount_changes_confirmed);
    assert!(
        bad_proposed
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
    );

    let bad_base = store.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: Some(digest_a.clone()),
        base_version_digest: Some("99:99".into()),
    });
    assert!(!bad_base.view.mount_changes_confirmed);
    assert!(
        bad_base
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewEditorFact::ValidationBlocked { .. }))
    );

    // Exact matching digests succeed!
    let ok_confirm = store.send(ViewEditorIntent::ConfirmMountChanges {
        proposed_digest: Some(digest_a),
        base_version_digest: Some(base_digest),
    });
    assert!(ok_confirm.view.mount_changes_confirmed);

    // Changing mount via SetMount MUST ALSO clear cached `preview.mount_diff`!
    let mut mount_b = mount_a;
    mount_b.subroot = vec!["sub-b".into()];
    let after_edit = store.send(ViewEditorIntent::SetMount {
        mount: Some(Box::new(mount_b)),
    });
    assert!(!after_edit.view.mount_changes_confirmed);
    assert_eq!(after_edit.view.preview_proposed_mount_digest, None);
    assert!(
        after_edit
            .view
            .preview
            .as_ref()
            .is_none_or(|p| p.mount_diff.is_none()),
        "SetMount MUST clear stale preview.mount_diff immediately"
    );
}

#[test]
fn management_ops_exposes_authoritative_eligibility_and_batch_counts() {
    let mut sub_store = Store::new(SubscriptionOps::new("node-auth", "ws-1"));
    let acct = "01950000-0000-7000-8000-0000000000a1";
    let lg = sub_store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = sub_store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: Some("node-from-server".into()),
            groups: vec![sample_provider_group("provider-a", vec![(acct, true)])],
        },
    );
    let gp = sub_store.send(SubscriptionOpsIntent::LoadGroupPage {
        provider_id: "provider-a".into(),
        reset: true,
    });
    let gp_tid = match &gp.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListGroupSubscriptions"),
    };
    let _ = sub_store.receive(
        gp_tid,
        SubscriptionOpsReply::GroupPageLoaded {
            provider_id: "provider-a".into(),
            entries: vec![SubscriptionRowState {
                subscription_id: "sub-elig".into(),
                revision: 2,
                draft: sample_subscription_draft("provider-a", acct, "creator-1"),
                draft_dirty: false,
                draft_base_revision: None,
                draft_conflict: false,
                server_revision: Some(2),
                next_check_at_ms: None,
                next_run_at_ms: None,
                blocked_reason: None,
                effective_route: EffectiveRouteDisplay {
                    source: EffectiveRouteSource::SubscriptionConfig,
                    choice: Some(RouteChoiceValue::Direct),
                    ready: true,
                    unavailable_reason: None,
                },
                active_run_command_id: None,
                active_route_choice: None,
                live_progress: None,
                run_now: None,
                can_withdraw_pending: false,
                can_cancel_active_job: false,
                observation_key: None,
                last_settled_run: None,
                settled_quarantine_count: 0,
                settlement_reconciliation_pending_run_id: None,
                settlement_reconciliation_lagging: false,
                run_history: Vec::new(),
            }],
            next_cursor: None,
            append: false,
        },
    );

    // Pending RunNow: can_withdraw_pending == true, can_cancel_active_job == false!
    let pending = sub_store.send(SubscriptionOpsIntent::RunNow {
        request_id: "req-elig".into(),
        subscription_id: "sub-elig".into(),
        expected_revision: 2,
        defer: true,
    });
    let rn_tid = match &pending.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected RunSubscriptionNow"),
    };
    let row_pending = &pending.view.groups[0].entries[0];
    assert!(row_pending.can_withdraw_pending);
    assert!(!row_pending.can_cancel_active_job);
    assert_eq!(row_pending.observation_key, None);

    // Accepted RunNow: can_withdraw_pending == false, can_cancel_active_job == true,
    // observation_key uses canonical namespace `"trove"` and server node_id `"node-from-server"`!
    let accepted = sub_store.receive(
        rn_tid,
        SubscriptionOpsReply::RunNowReceipt {
            subscription_id: "sub-elig".into(),
            state: RunNowState::Accepted {
                request_id: "req-elig".into(),
                run_command_id: "run-777".into(),
            },
        },
    );
    let row_acc = &accepted.view.groups[0].entries[0];
    assert!(!row_acc.can_withdraw_pending);
    assert!(row_acc.can_cancel_active_job);
    assert_eq!(
        row_acc.observation_key,
        Some(JobObservationKey {
            node_id: "node-from-server".into(),
            workspace_id: "ws-1".into(),
            namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
            run_command_id: "run-777".into(),
        })
    );

    // Settled SyncLiveProgress clears active RunNow & cancel controls!
    let settled = sub_store.send(SubscriptionOpsIntent::SyncLiveProgress {
        subscription_id: "sub-elig".into(),
        run_command_id: Some("run-777".into()),
        progress: None,
        settled: true,
    });
    let row_settled = &settled.view.groups[0].entries[0];
    assert!(!row_settled.can_cancel_active_job);
    assert_eq!(row_settled.active_run_command_id, None);
    assert_eq!(row_settled.observation_key, None);

    // PaidSyncPreviewState computes `is_expired` & `can_apply_pause_missing` authoritatively!
    let pv = sub_store.send(SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: acct.into(),
        route: RouteChoiceValue::Direct,
    });
    let pv_tid = match &pv.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected PreviewPaidSync"),
    };
    let loaded_pv = sub_store.dispatch_at(
        1000,
        Input::Receive {
            id: pv_tid,
            reply: SubscriptionOpsReply::PaidSyncPreviewLoaded {
                sampled_unix_ms: Some(1000),
                preview: Box::new(PaidSyncPreviewState {
                    preview_id: "pv-elig".into(),
                    node_id: "node-from-server".into(),
                    workspace_id: "ws-1".into(),
                    provider: "provider-a".into(),
                    account_id: acct.into(),
                    batch_id: "b-1".into(),
                    rule_version: 1,
                    created_at_ms: 1000,
                    expires_at_ms: 5000,
                    complete: true,
                    is_expired: false,
                    can_apply_pause_missing: false,
                    incomplete_reason: None,
                    indeterminate_count: 0,
                    warnings: Vec::new(),
                    items: Vec::new(),
                    added_count: 1,
                    existing_count: 0,
                    conflict_count: 0,
                    may_pause_count: 1,
                    last_receipt: None,
                }),
            },
        },
    );
    let snap_pv = loaded_pv.view.paid_sync_preview.as_ref().unwrap();
    assert!(!snap_pv.is_expired);
    assert!(snap_pv.can_apply_pause_missing);

    // Session duration alone cannot advance an absolute deadline.
    let later = sub_store.dispatch_at(6000, Input::Send(SubscriptionOpsIntent::ReconcileRunNow));
    assert!(!later.view.paid_sync_preview.unwrap().is_expired);
    let expired_step = sub_store.send(SubscriptionOpsIntent::PreviewClock {
        preview_id: "pv-elig".into(),
        expires_at_ms: 5000,
        sampled_unix_ms: Some(6000),
    });
    let snap_exp = expired_step.view.paid_sync_preview.as_ref().unwrap();
    assert!(snap_exp.is_expired);
    assert!(!snap_exp.can_apply_pause_missing);

    // ViewThisBatchState computes distinct_file_count & distinct_work_count authoritatively!
    let mut batch = ViewThisBatchState::loading("run-batch-9");
    batch.apply_page(
        ResultsCoverage::Complete,
        &[
            BatchResultEntry {
                target_key: "t1".into(),
                outcome: BatchResultOutcome::Added,
                projected: true,
                quarantined: false,
                directory: false,
                file_id: Some("f-1".into()),
                work_id: Some("w-1".into()),
                work_ids: vec!["w-1".into(), "w-2".into()],
            },
            BatchResultEntry {
                target_key: "t2".into(),
                outcome: BatchResultOutcome::Added,
                projected: true,
                quarantined: false,
                directory: false,
                file_id: Some("f-2".into()),
                work_id: Some("w-2".into()),
                work_ids: vec!["w-2".into()],
            },
        ],
        None,
        None,
    );
    assert_eq!(batch.distinct_file_count, 2);
    assert_eq!(batch.distinct_work_count, 2);
}

#[test]
fn route_ops_set_and_clear_provider_override_persist_via_work_and_keep_frozen_routes() {
    let mut store = Store::new(RouteOps::for_workspace("node-1", "ws-1"));
    let _ = store.send(RouteOpsIntent::FreezeRunRoute {
        run_command_id: "run-active-1".into(),
        route: RouteChoiceValue::Node {
            node_id: "rn-1".into(),
        },
    });

    // SetProviderOverride MUST emit PersistProviderRouteOverride and NOT mutate in-memory map before receipt!
    let set_step = store.send(RouteOpsIntent::SetProviderOverride {
        provider_id: "prov-a".into(),
        route: RouteChoiceValue::Direct,
    });
    assert!(
        set_step.view.provider_overrides.is_empty(),
        "provider_overrides must wait for persistence receipt"
    );
    let persist_tid = set_step
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    RouteOpsWork::PersistProviderRouteOverride {
                        workspace_id,
                        provider_id,
                        route,
                        ..
                    },
            } if workspace_id == "ws-1"
                && provider_id == "prov-a"
                && *route == Some(RouteChoiceValue::Direct) =>
            {
                Some(*id)
            }
            _ => None,
        })
        .expect("expected PersistProviderRouteOverride work");
    let persisted = store.receive(
        persist_tid,
        RouteOpsReply::ProviderRouteOverridePersisted {
            provider_id: "prov-a".into(),
            route: Some(RouteChoiceValue::Direct),
        },
    );
    assert_eq!(
        persisted.view.provider_overrides.get("prov-a"),
        Some(&RouteChoiceValue::Direct)
    );
    assert_eq!(
        persisted.view.frozen_active_routes.get("run-active-1"),
        Some(&RouteChoiceValue::Node {
            node_id: "rn-1".into(),
        })
    );

    // ClearProviderOverride emits PersistProviderRouteOverride { route: None } and clears on receipt!
    let clear_step = store.send(RouteOpsIntent::ClearProviderOverride {
        provider_id: "prov-a".into(),
    });
    let clear_tid = clear_step
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    RouteOpsWork::PersistProviderRouteOverride {
                        provider_id,
                        route: None,
                        ..
                    },
            } if provider_id == "prov-a" => Some(*id),
            _ => None,
        })
        .expect("expected PersistProviderRouteOverride { route: None }");
    let cleared = store.receive(
        clear_tid,
        RouteOpsReply::ProviderRouteOverridePersisted {
            provider_id: "prov-a".into(),
            route: None,
        },
    );
    assert!(!cleared.view.provider_overrides.contains_key("prov-a"));
}

#[test]
fn activity_focus_or_load_job_fetches_absent_job_and_expands_it() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));

    // Job is absent from currently loaded page -> FocusOrLoadJob emits ReadDurableJobState (`GetJob`)!
    let focus = store.send(ActivityIntent::FocusOrLoadJob {
        run_command_id: "job-offpage-42".into(),
    });
    assert_eq!(
        focus.view.focused_run_command_id.as_deref(),
        Some("job-offpage-42")
    );
    let read_tid = focus
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActivityWork::ReadDurableJobState { key },
            } if key.run_command_id == "job-offpage-42"
                && key.namespace == CANONICAL_OBSERVATION_NAMESPACE =>
            {
                Some(*id)
            }
            _ => None,
        })
        .expect("expected ReadDurableJobState for absent job");

    let loaded = store.receive(
        read_tid,
        ActivityReply::DurableJobLoaded {
            key: JobObservationKey {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                run_command_id: "job-offpage-42".into(),
            },
            job: Box::new(JobRowState {
                run_command_id: "job-offpage-42".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                workspace_id: "ws-1".into(),
                node_id: "node-1".into(),
                name: "Offpage Job".into(),
                provider_id: "prov-a".into(),
                origin: None,
                durable_revision: Some(3),
                progress: JobProgressView {
                    state: ObservedJobState::Succeeded,
                    ..Default::default()
                },
                expanded: false,
                targets: BTreeMap::new(),
                next_target_cursor: None,
                has_more_targets: false,
                supports_pause: false,
                supports_resume: false,
                supports_cancel: false,
                supports_retry: false,
                server_can_pause: Some(false),
                server_can_resume: Some(false),
                error_id: None,
            }),
        },
    );
    let row = loaded
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-offpage-42")
        .expect("off-page job must be added to ActivitySnapshot.jobs");
    assert!(row.expanded, "focused job must be expanded automatically");
    assert!(loaded.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ActivityWork::ListJobTargets { run_command_id, .. },
            ..
        } if run_command_id == "job-offpage-42"
    )));
}

// ============================================================================
// 19. Queued Write Capability Downgrade (P0-3) & ReconcileOutcome::Unknown
// ============================================================================

#[test]
fn action_center_queued_write_rejected_on_read_only_downgrade_while_in_flight_reconciles() {
    let mut store = Store::new(ActionCenter::new());

    // Queue two different ratings for the SAME Work:
    // cmd-1 dispatches immediately (`Pending`); cmd-2 queues behind it (`Queued`).
    let q1 = store.send(ActionIntent::RateWork {
        command_id: "cmd-rate-1".into(),
        work_id: "w-downgrade".into(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 4 },
        previous_rating100: None,
        expected_version: Some(ver(1)),
        active_filter_may_exclude: false,
    });
    let cmd1_tid = match &q1.step.effects[0] {
        Effect::Run {
            id,
            work: ActionWork::ExecuteWorkRating { command_id, .. },
        } if command_id == "cmd-rate-1" => *id,
        other => panic!("expected ExecuteWorkRating for cmd-rate-1, got {other:?}"),
    };

    let q2 = store.send(ActionIntent::RateWork {
        command_id: "cmd-rate-2".into(),
        work_id: "w-downgrade".into(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 5 },
        previous_rating100: Some(80),
        expected_version: Some(ver(1)),
        active_filter_may_exclude: false,
    });
    assert!(
        q2.step.effects.is_empty(),
        "second rating for same work must wait in queue"
    );
    assert_eq!(q2.view.commands["cmd-rate-2"].status, CommandStatus::Queued);

    // Downgrade capability to read-only BEFORE cmd-1 completes:
    // - cmd-2 (Queued, not yet dispatched) MUST be rejected with PermissionDenied before write layer!
    // - cmd-1 (already Pending in flight) MUST remain eligible for completion/reconciliation!
    let downgraded = store.send(ActionIntent::SetReadOnlyCeiling { read_only: true });
    assert!(
        downgraded.step.effects.is_empty(),
        "read-only downgrade must NEVER dispatch cmd-rate-2 to write layer"
    );
    assert!(downgraded.step.facts.iter().any(|f| matches!(
        f,
        ActionFact::CommandRejected {
            command_id,
            error,
            ..
        } if command_id == "cmd-rate-2" && error.code == UiErrorCode::PermissionDenied
    )));
    assert!(matches!(
        &downgraded.view.commands["cmd-rate-2"].status,
        CommandStatus::Failed { error } if error.code == UiErrorCode::PermissionDenied
    ));
    assert_eq!(
        downgraded.view.commands["cmd-rate-1"].status,
        CommandStatus::Pending,
        "already-in-flight cmd-rate-1 must remain active for completion/reconciliation"
    );

    // First command fails with a valid version -> queue drains WITHOUT executing cmd-rate-2!
    let fail1 = store.receive(
        cmd1_tid,
        ActionReply::Failed {
            command_id: "cmd-rate-1".into(),
            error: UiError::version_changed("stale expected_version"),
        },
    );
    assert!(
        !fail1.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: ActionWork::ExecuteWorkRating { command_id, .. },
                ..
            } if command_id == "cmd-rate-2"
        )),
        "cmd-rate-2 must NEVER reach the write layer even after cmd-rate-1 settles"
    );
    assert!(matches!(
        &fail1.view.commands["cmd-rate-1"].status,
        CommandStatus::Failed { error } if error.code == UiErrorCode::VersionChanged
    ));

    // Now test in-flight command reconciling cleanly under read-only ceiling + transient Unknown:
    let _ = store.send(ActionIntent::SetReadOnlyCeiling { read_only: false });
    let q3 = store.send(ActionIntent::RateWork {
        command_id: "cmd-inflight-recon".into(),
        work_id: "w-recon".into(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 3 },
        previous_rating100: None,
        expected_version: Some(ver(2)),
        active_filter_may_exclude: false,
    });
    assert!(matches!(
        &q3.step.effects[0],
        Effect::Run {
            work: ActionWork::ExecuteWorkRating { command_id, .. },
            ..
        } if command_id == "cmd-inflight-recon"
    ));

    // Queue a second write on w-recon, then interrupt connection AND switch to read_only: true!
    let _ = store.send(ActionIntent::RateWork {
        command_id: "cmd-blocked-behind-recon".into(),
        work_id: "w-recon".into(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 5 },
        previous_rating100: Some(60),
        expected_version: Some(ver(2)),
        active_filter_may_exclude: false,
    });
    let _ = store.send(ActionIntent::ConnectionInterrupted {
        reason: "offline".into(),
    });
    let ro = store.send(ActionIntent::SetReadOnlyCeiling { read_only: true });
    assert!(matches!(
        &ro.view.commands["cmd-blocked-behind-recon"].status,
        CommandStatus::Failed { error } if error.code == UiErrorCode::PermissionDenied
    ));
    assert!(matches!(
        &ro.view.commands["cmd-inflight-recon"].status,
        CommandStatus::UnknownAwaitingReconcile { .. }
    ));

    // Reconcile under read_only: true -> transient ReconcileOutcome::Unknown keeps entity held
    // and preserves the EXACT original command_id for retry!
    let rec1 = store.send(ActionIntent::ReconcilePending);
    let rec1_tid = rec1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActionWork::ReconcileCommand { command_id, .. },
            } if command_id == "cmd-inflight-recon" => Some(*id),
            _ => None,
        })
        .expect(
            "in-flight UnknownAwaitingReconcile command must remain reconcilable under read-only",
        );
    let still_unknown = store.receive(
        rec1_tid,
        ActionReply::Reconciled {
            command_id: "cmd-inflight-recon".into(),
            outcome: ReconcileOutcome::Unknown {
                reason: "temporary network timeout".into(),
            },
        },
    );
    assert!(matches!(
        &still_unknown.view.commands["cmd-inflight-recon"].status,
        CommandStatus::UnknownAwaitingReconcile { .. }
    ));
    assert_eq!(
        still_unknown
            .view
            .active_by_entity
            .get("w-recon")
            .map(String::as_str),
        Some("cmd-inflight-recon"),
        "transient Unknown must keep entity queue held"
    );

    // Retry reconciliation succeeds -> receipt confirmed cleanly under read-only ceiling!
    let rec2 = store.send(ActionIntent::ReconcilePending);
    let rec2_tid = rec2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActionWork::ReconcileCommand { command_id, .. },
            } if command_id == "cmd-inflight-recon" => Some(*id),
            _ => None,
        })
        .expect("retry reconciliation must preserve original command_id");
    let settled = store.receive(
        rec2_tid,
        ActionReply::Reconciled {
            command_id: "cmd-inflight-recon".into(),
            outcome: ReconcileOutcome::ConfirmedSucceeded {
                receipt: Box::new(CommandReceipt {
                    command_id: "cmd-inflight-recon".into(),
                    confirmed_version: Some(ver(3)),
                    new_rating100: Some(60),
                    rating_cleared: false,
                    skipped_locked_fields: Vec::new(),
                    undo_token: None,
                    detail: None,
                }),
            },
        },
    );
    assert!(matches!(
        &settled.view.commands["cmd-inflight-recon"].status,
        CommandStatus::Succeeded { .. }
    ));
    assert!(settled.view.active_by_entity.is_empty());
}

// ============================================================================
// 20. ViewEditor Least-Privilege Permissions (F03) & Save-As Command-ID Reuse
// ============================================================================

#[test]
fn view_editor_default_permissions_least_privilege_blocks_management_actions_and_reuses_save_as_command_id()
 {
    let default_perms = EditorCapabilities::default();
    assert!(!default_perms.allow_management_actions);
    assert!(!default_perms.can_publish_mounts);
    assert!(
        !default_perms
            .granted_action_permissions
            .iter()
            .any(|p| p.starts_with("management.")),
        "default editor permissions must NOT grant management.* permissions"
    );

    // Attempting to bind a management action without management auth MUST be rejected cleanly!
    let mut spec = preset_spec("subscriptions");
    spec.actions
        .push(trove_core::library::views::ViewActionSpec::new(
            "subscription.runNow",
            ActionScope::Row,
        ));

    let mut restricted = Store::new(ViewEditorSession::for_new_spec(
        spec.clone(),
        EditorCapabilities::default(),
    ));
    assert!(
        restricted
            .state()
            .view()
            .validation_errors
            .iter()
            .any(|e| e.contains("permission denied for management action")),
        "management action without management auth must fail validation with permission denied"
    );
    let save_blocked = restricted.send(ViewEditorIntent::Save {
        command_id: "cmd-mgmt-blocked".into(),
    });
    assert!(save_blocked.step.effects.is_empty());
    assert!(save_blocked.step.facts.iter().any(|f| matches!(
        f,
        ViewEditorFact::ValidationBlocked { errors }
            if errors.iter().any(|e| e.contains("permission denied for management action"))
    )));
    let save_as_blocked = restricted.send(ViewEditorIntent::SaveAs {
        command_id: None,
        new_name: "Escalated Copy".into(),
    });
    assert!(save_as_blocked.step.effects.is_empty());

    // With explicit management authorization (`full_local`), the same action validates cleanly.
    let authorized = Store::new(ViewEditorSession::for_new_spec(
        spec,
        EditorCapabilities::full_local(),
    ));
    assert!(authorized.state().view().validation_errors.is_empty());

    // Save-As retry idempotency: retrying SaveAs after a failed attempt reuses the EXACT same command_id!
    let mut editor = Store::new(ViewEditorSession::for_new_spec(
        preset_spec("recent_imports"),
        EditorCapabilities::default(),
    ));
    let first_attempt = editor.send(
        ViewEditorIntent::SaveAs {
            command_id: None,
            new_name: "Idempotent Copy".into(),
        }
        .prepare_save_as(None, || "cmd-first".into()),
    );
    let (tid1, cmd_id_1) = match &first_attempt.step.effects[0] {
        Effect::Run {
            id,
            work: ViewEditorWork::SaveAsView { command_id, .. },
        } => (*id, command_id.clone()),
        other => panic!("expected SaveAsView, got {other:?}"),
    };
    assert!(!cmd_id_1.is_empty());

    // Simulate disconnect-after-write failure before receipt arrives.
    let _ = editor.receive(
        tid1,
        ViewEditorReply::SaveFailed {
            error: UiError::new(UiErrorCode::Unavailable, "connection dropped after commit"),
        },
    );

    // Retry SaveAs for the same name/spec -> MUST reuse exact original command_id!
    let retry_attempt = editor.send(
        ViewEditorIntent::SaveAs {
            command_id: None,
            new_name: "Idempotent Copy".into(),
        }
        .prepare_save_as(editor.state().pending_save_as(), || {
            panic!("retry allocated a new command")
        }),
    );
    let cmd_id_2 = match &retry_attempt.step.effects[0] {
        Effect::Run {
            work: ViewEditorWork::SaveAsView { command_id, .. },
            ..
        } => command_id.clone(),
        other => panic!("expected retry SaveAsView, got {other:?}"),
    };
    assert_eq!(
        cmd_id_1, cmd_id_2,
        "SaveAs retry must deterministically reuse original command_id so zero duplicates are created"
    );
}

// ============================================================================
// 21. Media Stage Image <-> Video Transitions, Audio Routing & Recovery (B04/B05)
// ============================================================================

#[test]
fn workspace_media_stage_image_to_video_transition_routes_audio_and_persists_pause_position() {
    let mut ws = Store::new(WorkspaceSession::new("ws-b04-b05"));

    // Spawn Split Tab A playing Video A (owns active audio).
    let mut pane_ids = Vec::new();
    ws.state()
        .tab(TAB_RECENT_IMPORTS)
        .unwrap()
        .root
        .collect_pane_ids(&mut pane_ids);
    let recent_pane = pane_ids[0].clone();
    let dc_a = ws.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane.clone(),
        media: sample_media_binding("w-a", "vid-a", "Video A", MediaItemKind::Video),
    });
    let (tab_a, media_a) = dc_a
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();
    let _ = ws.send(WorkspaceIntent::ActivateAudioPane {
        tab_id: tab_a.clone(),
        pane_id: media_a.clone(),
    });
    assert_eq!(ws.state().active_audio_pane_id(), Some(media_a.as_str()));

    // Spawn Split Tab B starting on Image 1 of a 2-image + 1-video Work!
    let _ = ws.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_RECENT_IMPORTS.into(),
    });
    let dc_b = ws.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane,
        media: sample_media_binding("w-mix", "img-1", "Mix Image 1", MediaItemKind::Image),
    });
    let (tab_b, media_b) = dc_b
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();

    // Drive MediaStageSession on Tab B: Open Image 1 -> step Image 2 -> step Video 1!
    let mut stage = Store::new(MediaStageSession::new(media_b.clone()));
    let seq = MediaSequence::Works {
        groups: vec![WorkMediaGroup {
            work_id: "w-mix".into(),
            title: "Mixed Work".into(),
            rating100: None,
            members: vec![
                MediaOpenTarget {
                    session_id: "vs-mix".into(),
                    query_generation: 1,
                    row_id: "w-mix".into(),
                    title: "Mix Image 1".into(),
                    work_id: Some("w-mix".into()),
                    artifact_id: Some("a-1".into()),
                    binding_id: Some("b-1".into()),
                    file_id: "img-1".into(),
                    expected_hash: "h-1".into(),
                    expected_size: 100,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Image,
                },
                MediaOpenTarget {
                    session_id: "vs-mix".into(),
                    query_generation: 1,
                    row_id: "w-mix".into(),
                    title: "Mix Image 2".into(),
                    work_id: Some("w-mix".into()),
                    artifact_id: Some("a-2".into()),
                    binding_id: Some("b-2".into()),
                    file_id: "img-2".into(),
                    expected_hash: "h-2".into(),
                    expected_size: 200,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Image,
                },
                MediaOpenTarget {
                    session_id: "vs-mix".into(),
                    query_generation: 1,
                    row_id: "w-mix".into(),
                    title: "Mix Video 1".into(),
                    work_id: Some("w-mix".into()),
                    artifact_id: Some("a-3".into()),
                    binding_id: Some("b-3".into()),
                    file_id: "vid-1".into(),
                    expected_hash: "h-3".into(),
                    expected_size: 5000,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Video,
                },
            ],
        }],
    };
    let _ = stage.send(MediaStageIntent::OpenSequence {
        sequence: seq,
        group_index: 0,
        member_index: 0,
    });
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    let to_video = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert!(to_video.step.facts.iter().any(|f| matches!(
        f,
        MediaStageFact::ItemSwitched {
            file_id,
            media_kind: MediaItemKind::Video,
            ..
        } if file_id == "vid-1"
    )));

    // Enable manual mute on media_b BEFORE activating audio to verify manual mute ALWAYS wins!
    let _ = ws.send(WorkspaceIntent::SetMediaUserMuted {
        tab_id: tab_b.clone(),
        pane_id: media_b.clone(),
        muted: true,
    });

    // Play video on stage & sync to WorkspaceSession:
    let played = stage.send(MediaStageIntent::Play);
    let stage_update = played
        .view
        .to_workspace_stage_update(tab_b.clone(), true)
        .expect("stage snapshot must produce workspace stage update");
    let ws_video = ws.send(stage_update);
    assert_eq!(ws.state().active_audio_pane_id(), Some(media_b.as_str()));

    let audio_ops: Vec<&WorkspaceWork> = ws_video
        .step
        .effects
        .iter()
        .filter_map(|e| match e {
            Effect::Run { work, .. }
                if matches!(
                    work,
                    WorkspaceWork::MuteAudioPane { .. } | WorkspaceWork::ApplyAudioState { .. }
                ) =>
            {
                Some(work)
            }
            _ => None,
        })
        .collect();
    assert_eq!(audio_ops.len(), 2);
    assert_eq!(
        audio_ops[0],
        &WorkspaceWork::MuteAudioPane {
            pane_id: media_a.clone(),
        },
        "previous active video player MUST be muted BEFORE applying audio to new video pane"
    );
    assert_eq!(
        audio_ops[1],
        &WorkspaceWork::ApplyAudioState {
            pane_id: media_b.clone(),
            volume: 1.0,
            effective_muted: true,
        },
        "manual mute MUST remain enforced when stepping Image -> Video and owning audio"
    );

    // Seek to 01:23 (83_000 ms), pause, and sync into WorkspaceSession -> persisted cleanly!
    let media_gen = stage.state().media_generation();
    let _ = stage.send(MediaStageIntent::ObservePosition {
        media_generation: media_gen,
        position_ms: 83_000,
        duration_ms: Some(180_000),
    });
    let paused = stage.send(MediaStageIntent::Pause);
    let pause_update = paused
        .view
        .to_workspace_stage_update(tab_b.clone(), false)
        .unwrap();
    let ws_paused = ws.send(pause_update);
    let persisted_snapshot = ws_paused
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                work: WorkspaceWork::PersistWorkspace { snapshot },
                ..
            } => Some((**snapshot).clone()),
            _ => None,
        })
        .expect("pausing video at 01:23 must persist workspace snapshot");

    // Switch away to another tab and back: video binding & 83_000ms pause position survive!
    let _ = ws.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_RATED.into(),
    });
    let returned = ws.send(WorkspaceIntent::SelectTab {
        tab_id: tab_b.clone(),
    });
    let restored_media_tab = returned.view.tabs[&tab_b]
        .root
        .find_pane(&media_b)
        .and_then(Pane::as_media)
        .unwrap();
    assert_eq!(restored_media_tab.media_kind(), MediaItemKind::Video);
    assert_eq!(
        restored_media_tab.binding.as_ref().unwrap().file_id,
        "vid-1"
    );
    assert_eq!(restored_media_tab.position_ms, 83_000);
    assert!(!restored_media_tab.is_playing);

    // Full app restart recovery from persisted snapshot preserves video binding + 01:23 paused!
    let restarted = WorkspaceSession::from_persisted_snapshot(persisted_snapshot);
    let recovered_pane = restarted
        .tab(&tab_b)
        .unwrap()
        .root
        .find_pane(&media_b)
        .and_then(Pane::as_media)
        .unwrap();
    assert_eq!(recovered_pane.media_kind(), MediaItemKind::Video);
    assert_eq!(recovered_pane.binding.as_ref().unwrap().file_id, "vid-1");
    assert_eq!(recovered_pane.position_ms, 83_000);
    assert!(!recovered_pane.is_playing);
}

// ============================================================================
// 22. Management Ops: Live-Observed Cancel, Target Departure Reconcile,
//     500ms Heartbeats (Live + Stalled), Subscription Settlement Stats, C03
// ============================================================================

#[test]
fn activity_live_observed_run_cancel_target_departure_reconcile_and_heartbeat_stalled() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        run_command_id: "job-obs-cancel".into(),
    };
    let _ = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::AcquireObservation {
            key: key.clone(),
            observer_id: "jobs-panel".into(),
        }),
    );

    let mk_target =
        |k: &str, seq: u64, done: u64, rate: Option<f64>, sealed: bool| JobTargetRowState {
            target_key: k.into(),
            name: format!("File {k}"),
            media_kind: "image".into(),
            directory: false,
            watermark: ObservationWatermark {
                attempt: 1,
                generation: 1,
                sequence: seq,
                stage_instance: 1,
                observation_id: "obs-1".into(),
            },
            phase: if sealed {
                "done".into()
            } else {
                "download".into()
            },
            unit: "bytes".into(),
            completed: done,
            total: Some(1000),
            total_kind: TotalKind::Exact,
            percent: Some((done as f64 / 1000.0) * 100.0),
            rate_per_sec: rate,
            eta_seconds: rate.map(|_| 5),
            eta_basis: "ewma".into(),
            waiting_reason: WaitingReason::None,
            bytes_retried: 0,
            sealed,
            projected: sealed,
            excluded: false,
            observation_stale: false,
            awaiting_durable_reconcile: false,
            failure_label: None,
            stage_meters: Vec::new(),
        };

    // Frame 1 at t=1000: job discovered ONLY via live stream with targets A & B active!
    let f1 = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-1".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                completed: 400,
                total: Some(2000),
                total_kind: TotalKind::Exact,
                exact_percent: Some(20.0),
                display_percent: Some(20),
                rate_per_sec: Some(200.0),
                eta_seconds: Some(8),
                last_sample_at_ms: 1000,
                ..JobProgressView::default()
            }),
            active_targets: vec![
                mk_target("target-A", 1, 200, Some(100.0), false),
                mk_target("target-B", 1, 200, Some(100.0), false),
            ],
        }),
    );
    let job_row = f1
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-obs-cancel")
        .unwrap();
    assert!(
        job_row.supports_cancel,
        "active run discovered via live stream MUST allow cancel when management capability permits"
    );

    // Expand job so target departure triggers immediate durable target reconciliation.
    let _ = store.dispatch_at(
        1050,
        Input::Send(ActivityIntent::SetJobExpanded {
            run_command_id: "job-obs-cancel".into(),
            expanded: true,
        }),
    );

    // Frame 2 at t=1500: target A completes & leaves `active_targets` while B continues!
    let f2 = store.dispatch_at(
        1500,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 2,
                    stage_instance: 1,
                    observation_id: "obs-1".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                completed: 1400,
                total: Some(2000),
                total_kind: TotalKind::Exact,
                exact_percent: Some(70.0),
                display_percent: Some(70),
                rate_per_sec: Some(250.0),
                eta_seconds: Some(2),
                last_sample_at_ms: 1500,
                ..JobProgressView::default()
            }),
            active_targets: vec![mk_target("target-B", 2, 400, Some(250.0), false)],
        }),
    );
    let job_after_a = f2
        .view
        .jobs
        .iter()
        .find(|j| j.run_command_id == "job-obs-cancel")
        .unwrap();
    let target_a = &job_after_a.targets["target-A"];
    assert!(
        !target_a.sealed,
        "departed target A must NOT be fabricated as sealed/done before durable confirmation"
    );
    assert!(target_a.awaiting_durable_reconcile);
    assert_eq!(
        target_a.rate_per_sec, None,
        "stale speed on departed target A must be cleared"
    );
    assert_eq!(
        target_a.eta_seconds, None,
        "stale ETA on departed target A must be cleared"
    );

    // Durable ListJobTargets reconcile was triggered! Feed durable page 1 (with watermark gen=0)
    // and page 2 (`append: true`) -> terminal target A MUST be accepted and survive pagination
    // AND collapse/expand while active target B keeps its live rate!
    let recon_tid = f2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActivityWork::ListJobTargets { run_command_id, .. },
            } if run_command_id == "job-obs-cancel" => Some(*id),
            _ => None,
        })
        .expect("departed target A must trigger durable ListJobTargets reconcile");
    let mut durable_a = mk_target("target-A", 0, 1000, None, true);
    durable_a.watermark = ObservationWatermark::default();
    let mut durable_b = mk_target("target-B", 0, 100, None, false);
    durable_b.watermark = ObservationWatermark::default();
    let p1 = store.receive(
        recon_tid,
        ActivityReply::TargetsLoaded {
            run_command_id: "job-obs-cancel".into(),
            targets: vec![durable_a.clone(), durable_b],
            next_target_key: Some("target-B".into()),
            append: false,
        },
    );
    let j_p1 = &p1.view.jobs[0];
    assert_eq!(j_p1.targets["target-A"].completed, 1000);
    assert!(j_p1.targets["target-A"].projected);
    assert_eq!(j_p1.targets["target-A"].rate_per_sec, None);
    assert_eq!(
        j_p1.targets["target-B"].rate_per_sec,
        Some(250.0),
        "durable target page must not clobber live metering on active target B"
    );

    // Paginate to page 2 -> target A terminal counts preserved!
    let more = store.send(ActivityIntent::LoadMoreTargets {
        run_command_id: "job-obs-cancel".into(),
    });
    let more_tid = match &more.step.effects[0] {
        Effect::Run { id, .. } => *id,
        other => panic!("expected ListJobTargets page 2, got {other:?}"),
    };
    let mut durable_c = mk_target("target-C", 0, 500, None, true);
    durable_c.watermark = ObservationWatermark::default();
    let p2 = store.receive(
        more_tid,
        ActivityReply::TargetsLoaded {
            run_command_id: "job-obs-cancel".into(),
            targets: vec![durable_c],
            next_target_key: None,
            append: true,
        },
    );
    assert_eq!(p2.view.jobs[0].targets["target-A"].completed, 1000);
    assert_eq!(p2.view.jobs[0].targets["target-C"].completed, 500);

    // Collapse & expand -> terminal counts preserved!
    let _ = store.send(ActivityIntent::SetJobExpanded {
        run_command_id: "job-obs-cancel".into(),
        expanded: false,
    });
    let reexpanded = store.send(ActivityIntent::SetJobExpanded {
        run_command_id: "job-obs-cancel".into(),
        expanded: true,
    });
    assert_eq!(reexpanded.view.jobs[0].targets["target-A"].completed, 1000);

    // 500ms server heartbeats at 0 B/s MUST remain Live + Stalled (NEVER Disconnected)!
    for (seq, ts) in [(3u64, 2000u64), (4, 2500), (5, 3000)] {
        let hb = store.dispatch_at(
            ts,
            Input::Send(ActivityIntent::ReceiveProgressFrame {
                watch_generation: 1,
                key: key.clone(),
                progress: Box::new(JobProgressView {
                    watermark: ObservationWatermark {
                        attempt: 1,
                        generation: 1,
                        sequence: seq,
                        stage_instance: 1,
                        observation_id: "obs-1".into(),
                    },
                    observation_status: ObservationLifecycleStatus::Live,
                    state: ObservedJobState::Running,
                    phase: "download".into(),
                    completed: 1400,
                    total: Some(2000),
                    total_kind: TotalKind::Exact,
                    exact_percent: Some(70.0),
                    display_percent: Some(70),
                    rate_per_sec: Some(0.0),
                    eta_seconds: None,
                    waiting_reason: WaitingReason::None,
                    last_sample_at_ms: ts,
                    ..JobProgressView::default()
                }),
                active_targets: vec![mk_target("target-B", seq, 400, Some(0.0), false)],
            }),
        );
        let ticked = store.dispatch_at(ts + 400, Input::Send(ActivityIntent::TickStaleness));
        let j = &ticked.view.jobs[0];
        assert!(
            !j.progress.observation_stale,
            "500ms heartbeat must not mark stale"
        );
        assert_eq!(
            j.progress.observation_status,
            ObservationLifecycleStatus::Live
        );
        assert_eq!(j.progress.waiting_reason, WaitingReason::Stalled);
        let _ = hb;
    }

    // Genuine stream silence >= 1000ms after last heartbeat at t=3000 -> Disconnected!
    let silent = store.dispatch_at(
        3000 + OBSERVATION_STALE_AFTER_MS,
        Input::Send(ActivityIntent::TickStaleness),
    );
    assert!(silent.view.jobs[0].progress.observation_stale);
    assert_eq!(
        silent.view.jobs[0].progress.waiting_reason,
        WaitingReason::Disconnected
    );

    // Cancelling the live-observed active run emits ActivityWork::CancelJob when permitted,
    // and is blocked once management capability is revoked!
    let cancel_ok = store.send(ActivityIntent::CancelJob {
        run_command_id: "job-obs-cancel".into(),
    });
    assert!(cancel_ok.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ActivityWork::CancelJob { run_command_id, .. },
            ..
        } if run_command_id == "job-obs-cancel"
    )));
    let _ = store.send(ActivityIntent::SetManagementCapabilities {
        can_control_jobs: false,
    });
    let cancel_denied = store.send(ActivityIntent::CancelJob {
        run_command_id: "job-obs-cancel".into(),
    });
    assert!(cancel_denied.step.effects.is_empty());
}

#[test]
fn subscriptions_settlement_refreshes_final_stats_in_place_and_surfaces_next_run_and_indeterminate_warnings()
 {
    let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));
    let acct = "01950000-0000-7000-8000-0000000000f1";

    let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: Some("node-1".into()),
            groups: vec![sample_provider_group("provider-a", vec![(acct, true)])],
        },
    );

    let mut original_draft = sample_subscription_draft("provider-a", acct, "creator-settle");
    original_draft.title = "Custom User Title".into();
    let prior_settled = SettledRunSummary {
        command_id: "run-prev".into(),
        started_at_ms: 1_000,
        finished_at_ms: Some(2_000),
        state: "completed".into(),
        published: 3,
        failed: 0,
        skipped: 1,
        projection_quarantined: 0,
        discovery_quarantined_skips: 0,
        diagnostic_label: None,
    };

    let gp = store.send(SubscriptionOpsIntent::LoadGroupPage {
        provider_id: "provider-a".into(),
        reset: true,
    });
    let gp_tid = match &gp.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListGroupSubscriptions"),
    };
    let _ = store.receive(
        gp_tid,
        SubscriptionOpsReply::GroupPageLoaded {
            provider_id: "provider-a".into(),
            entries: vec![SubscriptionRowState {
                subscription_id: "sub-settle".into(),
                revision: 4,
                draft: original_draft.clone(),
                draft_dirty: false,
                draft_base_revision: None,
                draft_conflict: false,
                server_revision: Some(4),
                next_check_at_ms: Some(5_000_000),
                next_run_at_ms: Some(5_000_000),
                blocked_reason: None,
                effective_route: EffectiveRouteDisplay {
                    source: EffectiveRouteSource::SubscriptionConfig,
                    choice: Some(RouteChoiceValue::Direct),
                    ready: true,
                    unavailable_reason: None,
                },
                active_run_command_id: Some("run-next".into()),
                active_route_choice: Some(RouteChoiceValue::Direct),
                live_progress: Some(SubscriptionLiveProgress {
                    run_command_id: "run-next".into(),
                    phase: "download".into(),
                    percent: Some(60),
                    rate_per_sec: Some(120.0),
                    eta_seconds: Some(3),
                    stale: false,
                }),
                run_now: None,
                can_withdraw_pending: false,
                can_cancel_active_job: true,
                observation_key: None,
                last_settled_run: Some(prior_settled.clone()),
                settled_quarantine_count: 0,
                settlement_reconciliation_pending_run_id: None,
                settlement_reconciliation_lagging: false,
                run_history: vec![prior_settled.clone()],
            }],
            next_cursor: None,
            append: false,
        },
    );

    // Settlement clears live values while KEEPING prior stats until final stats arrive,
    // and immediately triggers targeted `RefreshSubscriptionStats`!
    let settled = store.send(SubscriptionOpsIntent::SyncLiveProgress {
        subscription_id: "sub-settle".into(),
        run_command_id: Some("run-next".into()),
        progress: None,
        settled: true,
    });
    let row_before_refresh = &settled.view.groups[0].entries[0];
    assert!(row_before_refresh.live_progress.is_none());
    assert!(row_before_refresh.active_run_command_id.is_none());
    assert_eq!(
        row_before_refresh
            .last_settled_run
            .as_ref()
            .map(|r| r.published),
        Some(3),
        "prior settled stats must remain visible until final stats refresh completes"
    );
    let refresh_tid = settled
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    SubscriptionOpsWork::RefreshSubscriptionStats {
                        subscription_id,
                        provider_id,
                        ..
                    },
            } if subscription_id == "sub-settle" && provider_id == "provider-a" => Some(*id),
            _ => None,
        })
        .expect("settlement must trigger targeted RefreshSubscriptionStats");

    let final_run = SettledRunSummary {
        command_id: "run-next".into(),
        started_at_ms: 3_000,
        finished_at_ms: Some(4_500),
        state: "completed".into(),
        published: 7,
        failed: 0,
        skipped: 2,
        projection_quarantined: 1,
        discovery_quarantined_skips: 0,
        diagnostic_label: None,
    };
    let refreshed = store.receive(
        refresh_tid,
        SubscriptionOpsReply::SubscriptionStatsRefreshed {
            subscription_id: "sub-settle".into(),
            revision: Some(5),
            draft: None,
            next_check_at_ms: Some(9_999_000),
            blocked_reason: None,
            last_settled_run: Some(final_run.clone()),
            settled_quarantine_count: 1,
            run_history: vec![final_run, prior_settled],
            active_run_command_id: None,
        },
    );
    let row_after = &refreshed.view.groups[0].entries[0];
    assert_eq!(row_after.last_settled_run.as_ref().unwrap().published, 7);
    assert_eq!(row_after.settled_quarantine_count, 1);
    assert_eq!(row_after.next_check_at_ms, Some(9_999_000));
    assert_eq!(row_after.next_run_at_ms, Some(9_999_000));
    assert_eq!(
        row_after.draft, original_draft,
        "targeted stats refresh must NEVER overwrite Plane 1 subscription config"
    );

    // C03: Paid-sync preview surfacing `indeterminate_count` & `warnings` blocks `pause_missing`!
    let pv_req = store.send(SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: acct.into(),
        route: RouteChoiceValue::Direct,
    });
    let pv_tid = match &pv_req.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected PreviewPaidSync"),
    };
    let loaded_pv = store.dispatch_at(
        1_000,
        Input::Receive {
            id: pv_tid,
            reply: SubscriptionOpsReply::PaidSyncPreviewLoaded {
                sampled_unix_ms: Some(1000),
                preview: Box::new(PaidSyncPreviewState {
                    preview_id: "pv-indet".into(),
                    node_id: "node-1".into(),
                    workspace_id: "ws-1".into(),
                    provider: "provider-a".into(),
                    account_id: acct.into(),
                    batch_id: "b-indet".into(),
                    rule_version: 1,
                    created_at_ms: 1_000,
                    expires_at_ms: 9_000,
                    complete: true,
                    is_expired: false,
                    can_apply_pause_missing: false,
                    incomplete_reason: None,
                    indeterminate_count: 2,
                    warnings: vec!["2 indeterminate membership rows".into()],
                    items: Vec::new(),
                    added_count: 1,
                    existing_count: 0,
                    conflict_count: 0,
                    may_pause_count: 1,
                    last_receipt: None,
                }),
            },
        },
    );
    let pv = loaded_pv.view.paid_sync_preview.as_ref().unwrap();
    assert_eq!(pv.indeterminate_count, 2);
    assert_eq!(
        pv.warnings,
        vec!["2 indeterminate membership rows".to_owned()]
    );
    assert!(
        !pv.can_apply_pause_missing,
        "indeterminate_count > 0 MUST withhold pause_missing eligibility"
    );
    let rej = store.dispatch_at(
        2_000,
        Input::Send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms: Some(2000),
            command_id: "cmd-indet-apply".into(),
            preview_id: "pv-indet".into(),
            account_id: acct.into(),
            pause_missing: true,
        }),
    );
    assert!(rej.step.effects.is_empty());
    assert!(
        rej.step
            .facts
            .iter()
            .any(|f| matches!(f, SubscriptionOpsFact::PaidSyncRejected { .. }))
    );
}

#[test]
fn pending_batch_never_queries_unrelated_works() {
    let mut store = Store::new(ViewSession::pending_batch("session", "run-1"));
    let first = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    assert!(first.step.effects.is_empty());
    assert!(first.view.rows.is_empty());
    let bind = |run: &str, works: &[&str]| ViewIntent::SetBatchContext {
        context: Some(trove_ui::BatchViewOpenContext {
            run_command_id: run.into(),
            work_ids: works.iter().map(|id| (*id).to_owned()).collect(),
            ..Default::default()
        }),
    };
    assert!(store.send(bind("run-2", &["w2"])).step.effects.is_empty());
    assert!(store.send(bind("run-1", &[])).step.effects.is_empty());
    let applied = store.send(bind("run-1", &["w1", "w3", "w1"]));
    let expected = build_batch_works_view_spec("run-1", &["w1".into(), "w3".into()]).unwrap();
    assert_eq!(applied.view.batch_context.unwrap().work_ids, ["w1", "w3"]);
    assert!(applied.step.effects.iter().any(|effect| matches!(
        effect,
        Effect::Run { work: ViewWork::QueryPage { spec, .. }, .. } if **spec == expected
    )));
}

#[test]
fn pending_batch_revocation_blocks_late_binding_and_still_allows_close() {
    let mut store = Store::new(ViewSession::pending_batch("session", "run-1"));
    let before = store.state().generation();
    let revoked = store.send(ViewIntent::RevokeAuthorization {
        reason: "access revoked".into(),
    });
    assert_eq!(revoked.view.generation, before + 1);
    assert_eq!(revoked.view.phase, ViewPhase::PermissionDenied);
    assert!(revoked.step.effects.is_empty());
    assert!(revoked.step.facts.iter().any(|fact| matches!(
        fact,
        ViewFact::AuthorizationRevoked { session_id, generation, cleared_row_ids }
            if session_id == "session" && *generation == revoked.view.generation && cleared_row_ids.is_empty()
    )));

    let late = store.send(ViewIntent::SetBatchContext {
        context: Some(trove_ui::BatchViewOpenContext {
            run_command_id: "run-1".into(),
            work_ids: vec!["w1".into()],
            ..Default::default()
        }),
    });
    assert!(late.step.effects.is_empty());
    assert!(late.view.batch_context.is_none());
    assert_eq!(late.view.phase, ViewPhase::PermissionDenied);
    assert_eq!(late.view.generation, revoked.view.generation);
    let page = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    assert!(page.step.effects.is_empty());
    assert_eq!(store.send(ViewIntent::Close).view.phase, ViewPhase::Closed);
}

#[test]
fn batch_works_view_spec_chunks_large_work_id_lists_validly() {
    assert!(build_batch_works_view_spec("run-1", &[]).is_err());
    assert!(build_batch_works_view_spec("   ", &["w-1".into()]).is_err());

    let ids: Vec<String> = (0..260).map(|i| format!("work-{i:04}")).collect();
    let spec = build_batch_works_view_spec("run-large", &ids).expect("valid chunked batch spec");
    assert_eq!(spec.source, ViewSource::Works);
    assert!(spec.validate().is_ok());
    assert!(matches!(spec.query.predicate, Some(AppPredicate::Any(_))));
}

// ============================================================================
// 23. Review Regression Tests (P0/P1 Hardening)
// ============================================================================

#[test]
fn view_session_rerandomize_enforces_read_only_write_auth_non_replaceable_commands_and_refresh_error_separation()
 {
    let mut store = Store::new(ViewSession::new(
        "s-rr-auth",
        "similar",
        preset_spec("similar"),
    ));

    // 1. Read-only ceiling MUST reject view.rerandomize before emitting any ViewWork!
    let ro = store.send(ViewIntent::SetReadOnlyCeiling { read_only: true });
    assert!(!ro.view.capabilities.can_rerandomize);
    assert!(!ro.view.capabilities.can_edit_view);
    assert!(!ro.view.capabilities.can_rate);

    let denied_ro = store.send(ViewIntent::RunAction {
        action_key: "view.rerandomize".into(),
        row_id: None,
        command_id: "cmd-ro-blocked".into(),
        payload: serde_json::json!({ "new_seed": "seed-blocked-ro" }),
    });
    assert!(denied_ro.step.effects.is_empty());
    assert!(denied_ro.view.pending_actions.is_empty());
    assert!(denied_ro.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::ActionFailed { command_id, error, .. }
            if command_id == "cmd-ro-blocked" && error.code == UiErrorCode::PermissionDenied
    )));

    // 2. Missing write authorization MUST also reject view.rerandomize!
    let _ = store.send(ViewIntent::SetReadOnlyCeiling { read_only: false });
    let no_write = store.send(ViewIntent::SetWriteAuthorization {
        can_write_views: false,
    });
    assert!(!no_write.view.capabilities.can_rerandomize);
    let denied_write = store.send(ViewIntent::RunAction {
        action_key: "view.rerandomize".into(),
        row_id: None,
        command_id: "cmd-no-write".into(),
        payload: serde_json::json!({ "new_seed": "seed-blocked-write" }),
    });
    assert!(denied_write.step.effects.is_empty());
    assert!(denied_write.view.pending_actions.is_empty());
    assert!(denied_write.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::ActionFailed { command_id, error, .. }
            if command_id == "cmd-no-write" && error.code == UiErrorCode::PermissionDenied
    )));

    // 3. Re-enable write auth & dispatch TWO rapid re-randomize commands ->
    //    BOTH run as non-replaceable tasks (neither cancels the first!) and neither strands in pending_actions!
    let _ = store.send(ViewIntent::SetWriteAuthorization {
        can_write_views: true,
    });
    let r1 = store.send(ViewIntent::RunAction {
        action_key: "view.rerandomize".into(),
        row_id: None,
        command_id: "cmd-rr-1".into(),
        payload: serde_json::json!({ "new_seed": "seed-111" }),
    });
    let (tid1, gen1) = match &r1.step.effects[0] {
        Effect::Run {
            id,
            work:
                ViewWork::ReRandomizeView {
                    command_id,
                    generation,
                    ..
                },
        } if command_id == "cmd-rr-1" => (*id, *generation),
        other => panic!("expected ReRandomizeView cmd-rr-1, got {other:?}"),
    };
    let r2 = store.send(ViewIntent::RunAction {
        action_key: "view.rerandomize".into(),
        row_id: None,
        command_id: "cmd-rr-2".into(),
        payload: serde_json::json!({ "new_seed": "seed-222" }),
    });
    assert!(
        !r2.step
            .effects
            .iter()
            .any(|e| matches!(e, Effect::Cancel { id } if *id == tid1)),
        "second re-randomize click MUST NOT cancel first durable write task"
    );
    let (tid2, gen2) = r2
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::ReRandomizeView {
                        command_id,
                        generation,
                        ..
                    },
            } if command_id == "cmd-rr-2" => Some((*id, *generation)),
            _ => None,
        })
        .expect("second ReRandomizeView must be dispatched");
    assert_eq!(r2.view.pending_actions, vec!["cmd-rr-1", "cmd-rr-2"]);

    // Advance view generation via layout/query change BEFORE replies arrive ->
    // durable receipts MUST NOT be dropped!
    let _ = store.send(ViewIntent::EnterSearch);
    let current = store.send(ViewIntent::ExitSearch);
    assert!(current.view.generation > gen1 && current.view.generation > gen2);

    // 4. First commit succeeds, second commit succeeds with a post-persist refresh_error:
    //    BOTH clear pending_actions, BOTH emit ViewReRandomized, and refresh_error emits RefreshFailed
    //    (NEVER ActionFailed)!
    let mut spec1 = preset_spec("similar");
    for o in &mut spec1.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = "seed-111".into();
        }
    }
    let mut spec2 = preset_spec("similar");
    for o in &mut spec2.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = "seed-222".into();
        }
    }

    let first = ViewReply::ReRandomized {
        generation: gen1,
        command_id: "cmd-rr-1".into(),
        persisted_view_id: Some("01950000-0000-7000-8000-0000000000aa".into()),
        updated_spec: Box::new(spec1),
        rerandomized_scope: vec!["similarity".into(), "savingsBand".into()],
        new_seed: "seed-111".into(),
        new_version: ver(10),
        read_version: Some(read_ver(10)),
        page: Some(ResidentPage {
            sections: Vec::new(),
            rows: Vec::new(),
            next_cursor: None,
            prev_cursor: None,
            has_more: false,
            has_previous: false,
            verified_definition_version: None,
        }),
        total_rows: Some(0),
        refresh_error: None,
    };
    // The current page is not the issuer. A forged generation leaves
    // both durable writes pending, even with the correct task and command IDs.
    let mut wrong = first.clone();
    let ViewReply::ReRandomized { generation, .. } = &mut wrong else {
        unreachable!()
    };
    *generation = current.view.generation;
    let refused = store.receive(tid1, wrong);
    assert_eq!(refused.step.admission, Admission::InvalidReply);
    assert_eq!(refused.view.pending_actions, vec!["cmd-rr-1", "cmd-rr-2"]);
    let done1 = store.receive(tid1, first);
    assert_eq!(done1.step.admission, Admission::Applied);
    assert_eq!(done1.view.pending_actions, vec!["cmd-rr-2"]);
    assert_eq!(done1.view.definition_version, Some(ver(10)));
    assert!(done1.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::ViewReRandomized { command_id, new_seed, .. }
            if command_id == "cmd-rr-1" && new_seed == "seed-111"
    )));

    let done2 = store.receive(
        tid2,
        ViewReply::ReRandomized {
            generation: gen2,
            command_id: "cmd-rr-2".into(),
            persisted_view_id: Some("01950000-0000-7000-8000-0000000000aa".into()),
            updated_spec: Box::new(spec2),
            rerandomized_scope: vec!["similarity".into(), "savingsBand".into()],
            new_seed: "seed-222".into(),
            new_version: ver(11),
            read_version: None,
            page: None,
            total_rows: None,
            refresh_error: Some(UiError::new(
                UiErrorCode::Unavailable,
                "follow-up query temporarily unavailable",
            )),
        },
    );
    assert!(done2.view.pending_actions.is_empty());
    assert_eq!(done2.view.definition_version, Some(ver(11)));
    assert!(done2.view.last_refresh_error.is_some());
    assert!(done2.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::ViewReRandomized { command_id, new_seed, new_version, .. }
            if command_id == "cmd-rr-2" && new_seed == "seed-222" && *new_version == ver(11)
    )));
    assert!(done2.step.facts.iter().any(|f| matches!(
        f,
        ViewFact::RefreshFailed { command_id, error, .. }
            if command_id.as_deref() == Some("cmd-rr-2") && error.code == UiErrorCode::Unavailable
    )));
    assert!(
        !done2
            .step
            .facts
            .iter()
            .any(|f| matches!(f, ViewFact::ActionFailed { .. })),
        "post-persist refresh failure MUST NOT falsely report the durable write as failed"
    );
}

#[test]
fn subscriptions_dirty_draft_pins_base_revision_flags_conflict_and_preserves_occ_on_settlement_refresh()
 {
    let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));
    let acct = "01950000-0000-7000-8000-0000000000f1";

    let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: Some("node-1".into()),
            groups: vec![sample_provider_group("provider-a", vec![(acct, true)])],
        },
    );

    let base_draft = sample_subscription_draft("provider-a", acct, "creator-occ");
    let gp = store.send(SubscriptionOpsIntent::LoadGroupPage {
        provider_id: "provider-a".into(),
        reset: true,
    });
    let gp_tid = match &gp.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListGroupSubscriptions"),
    };
    let _ = store.receive(
        gp_tid,
        SubscriptionOpsReply::GroupPageLoaded {
            provider_id: "provider-a".into(),
            entries: vec![SubscriptionRowState {
                subscription_id: "sub-occ".into(),
                revision: 4,
                draft: base_draft.clone(),
                draft_dirty: false,
                draft_base_revision: None,
                draft_conflict: false,
                server_revision: Some(4),
                next_check_at_ms: Some(1_000_000),
                next_run_at_ms: Some(1_000_000),
                blocked_reason: None,
                effective_route: EffectiveRouteDisplay {
                    source: EffectiveRouteSource::SubscriptionConfig,
                    choice: Some(RouteChoiceValue::Direct),
                    ready: true,
                    unavailable_reason: None,
                },
                active_run_command_id: Some("run-occ-1".into()),
                active_route_choice: Some(RouteChoiceValue::Direct),
                live_progress: None,
                run_now: None,
                can_withdraw_pending: false,
                can_cancel_active_job: true,
                observation_key: None,
                last_settled_run: None,
                settled_quarantine_count: 0,
                settlement_reconciliation_pending_run_id: None,
                settlement_reconciliation_lagging: false,
                run_history: Vec::new(),
            }],
            next_cursor: None,
            append: false,
        },
    );

    // User edits config locally at base revision 4 (marks draft dirty).
    let mut edited_draft = base_draft.clone();
    edited_draft.config.interval_secs = 7200;
    let edited = store.send(SubscriptionOpsIntent::EditSubscriptionDraft {
        subscription_id: "sub-occ".into(),
        draft: Box::new(edited_draft.clone()),
    });
    let row_dirty = &edited.view.groups[0].entries[0];
    assert!(row_dirty.draft_dirty);
    assert_eq!(row_dirty.revision, 4);
    assert_eq!(row_dirty.draft_base_revision, Some(4));
    assert!(!row_dirty.draft_conflict);

    // Meanwhile another client saves revision 5 AND run settles -> settlement refresh arrives!
    let settled = store.send(SubscriptionOpsIntent::SyncLiveProgress {
        subscription_id: "sub-occ".into(),
        run_command_id: Some("run-occ-1".into()),
        progress: None,
        settled: true,
    });
    let refresh_tid = settled
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: SubscriptionOpsWork::RefreshSubscriptionStats { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("settlement must trigger RefreshSubscriptionStats");
    let mut other_client_draft = base_draft;
    other_client_draft.config.interval_secs = 1800;
    let after_refresh = store.receive(
        refresh_tid,
        SubscriptionOpsReply::SubscriptionStatsRefreshed {
            subscription_id: "sub-occ".into(),
            revision: Some(5),
            draft: Some(Box::new(other_client_draft)),
            next_check_at_ms: Some(9_000_000),
            blocked_reason: None,
            last_settled_run: Some(SettledRunSummary {
                command_id: "run-occ-1".into(),
                started_at_ms: 100,
                finished_at_ms: Some(200),
                state: "completed".into(),
                published: 4,
                failed: 0,
                skipped: 0,
                projection_quarantined: 0,
                discovery_quarantined_skips: 0,
                diagnostic_label: None,
            }),
            settled_quarantine_count: 0,
            run_history: Vec::new(),
            active_run_command_id: None,
        },
    );
    let row_after = &after_refresh.view.groups[0].entries[0];
    assert_eq!(
        row_after.revision, 4,
        "settlement refresh MUST NOT advance row.revision while draft is dirty"
    );
    assert_eq!(row_after.draft_base_revision, Some(4));
    assert_eq!(row_after.server_revision, Some(5));
    assert!(
        row_after.draft_conflict,
        "server revision change during dirty edit MUST flag draft_conflict"
    );
    assert_eq!(
        row_after.draft.config.interval_secs, 7200,
        "dirty local draft MUST remain preserved"
    );
    assert_eq!(row_after.last_settled_run.as_ref().unwrap().published, 4);

    // Submitting UpdateSubscription MUST send the dirty draft's original expected_revision (4),
    // even if a caller passes a bumped revision (5)!
    let submit = store.send(SubscriptionOpsIntent::UpdateSubscription {
        command_id: "cmd-save-occ".into(),
        provider_id: "provider-a".into(),
        subscription_id: "sub-occ".into(),
        expected_revision: 5,
        config: Box::new(edited_draft.config.clone()),
    });
    match &submit.step.effects[0] {
        Effect::Run {
            work:
                SubscriptionOpsWork::UpdateSubscription {
                    expected_revision, ..
                },
            ..
        } => {
            assert_eq!(
                *expected_revision, 4,
                "dirty draft submission MUST send original base_revision=4 for OCC conflict detection"
            );
        }
        other => panic!("expected UpdateSubscription work, got {other:?}"),
    }
}

#[test]
fn media_stage_delayed_boundary_response_ignored_after_backward_navigation() {
    let mut stage = Store::new(MediaStageSession::new("pane-delay-boundary"));
    let mk = |id: &str| MediaOpenTarget {
        session_id: "s-bd".into(),
        query_generation: 1,
        row_id: id.into(),
        title: id.into(),
        work_id: Some(id.into()),
        artifact_id: Some(format!("a-{id}")),
        binding_id: Some(format!("b-{id}")),
        file_id: format!("f-{id}"),
        expected_hash: format!("h-{id}"),
        expected_size: 100,
        alias_occurrence: None,
        media_kind: MediaItemKind::Image,
    };

    let page1 = MediaSequenceWindow {
        sequence: MediaSequence::Works {
            groups: vec![
                WorkMediaGroup {
                    work_id: "w-1".into(),
                    title: "W1".into(),
                    rating100: None,
                    members: vec![mk("w-1")],
                },
                WorkMediaGroup {
                    work_id: "w-2".into(),
                    title: "W2".into(),
                    rating100: None,
                    members: vec![mk("w-2")],
                },
            ],
        },
        source: Some(Box::new(MediaSequenceSource::Search {
            query_text: "test".into(),
            scope: trove_core::library::ItemQueryScope::All,
        })),
        prev_cursor: None,
        next_cursor: Some("cursor-page-2".into()),
        has_prev_page: false,
        has_next_page: true,
    };

    // Open anchored on w-2 (last item of page 1).
    let _ = stage.send(MediaStageIntent::OpenPagedSequence {
        window: Box::new(page1),
        group_index: 1,
        member_index: 0,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, "f-w-2");

    // Step forward at boundary -> requests page 2 (`request_id`).
    let req = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    let req_id = req
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            MediaStageFact::SequenceBoundaryRequested {
                request_id,
                direction: SequenceContinuationDirection::Next,
                ..
            } => Some(*request_id),
            _ => None,
        })
        .expect("must emit Next boundary request");

    // Before page 2 arrives, user navigates BACKWARD to w-1!
    let back = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(back.view.current_target.as_ref().unwrap().file_id, "f-w-1");
    let gen_after_back = stage.state().media_generation();

    // Delayed Next boundary response arrives -> MUST be completely ignored!
    let delayed = stage.send(MediaStageIntent::ApplySequenceBoundary {
        request_id: req_id,
        direction: SequenceContinuationDirection::Next,
        page: MediaSequence::Works {
            groups: vec![WorkMediaGroup {
                work_id: "w-3".into(),
                title: "W3".into(),
                rating100: None,
                members: vec![mk("w-3")],
            }],
        },
        prev_cursor: None,
        next_cursor: None,
        has_more_in_direction: false,
    });
    assert!(delayed.step.facts.is_empty());
    assert_eq!(stage.state().media_generation(), gen_after_back);
    assert_eq!(
        stage.state().current_target().unwrap().file_id,
        "f-w-1",
        "delayed next-page boundary MUST NOT undo newer backward navigation"
    );

    // Delayed boundary failure for the invalidated request MUST also be ignored!
    let delayed_fail = stage.send(MediaStageIntent::SequenceBoundaryFailed {
        request_id: req_id,
        direction: SequenceContinuationDirection::Next,
        error: UiError::new(UiErrorCode::Unavailable, "late timeout"),
    });
    assert!(delayed_fail.step.facts.is_empty());
}

#[test]
fn activity_departed_targets_never_fabricated_reconcile_failed_and_offpage_targets() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        run_command_id: "job-dep".into(),
    };
    let _ = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::AcquireObservation {
            key: key.clone(),
            observer_id: "panel".into(),
        }),
    );

    let mk_target =
        |k: &str, seq: u64, done: u64, rate: Option<f64>, phase: &str, fail: Option<&str>| {
            JobTargetRowState {
                target_key: k.into(),
                name: format!("File {k}"),
                media_kind: "image".into(),
                directory: false,
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: seq,
                    stage_instance: 1,
                    observation_id: "obs-dep".into(),
                },
                phase: phase.into(),
                unit: "bytes".into(),
                completed: done,
                total: Some(1000),
                total_kind: TotalKind::Exact,
                percent: Some((done as f64 / 1000.0) * 100.0),
                rate_per_sec: rate,
                eta_seconds: rate.map(|_| 4),
                eta_basis: "ewma".into(),
                waiting_reason: WaitingReason::None,
                bytes_retried: 0,
                sealed: false,
                projected: false,
                excluded: false,
                observation_stale: false,
                awaiting_durable_reconcile: false,
                failure_label: fail.map(str::to_owned),
                stage_meters: Vec::new(),
            }
        };

    let _ = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-dep".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                completed: 600,
                total: Some(3000),
                total_kind: TotalKind::Exact,
                last_sample_at_ms: 1000,
                ..JobProgressView::default()
            }),
            active_targets: vec![
                mk_target("t-failed", 1, 200, Some(50.0), "download", None),
                mk_target("t-offpage", 1, 350, Some(75.0), "download", None),
                mk_target("t-active", 1, 50, Some(90.0), "download", None),
            ],
        }),
    );
    let _ = store.dispatch_at(
        1050,
        Input::Send(ActivityIntent::SetJobExpanded {
            run_command_id: "job-dep".into(),
            expanded: true,
        }),
    );

    // Next frame: BOTH `t-failed` and `t-offpage` depart `active_targets` while `t-active` continues!
    let departed = store.dispatch_at(
        1500,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 2,
                    stage_instance: 1,
                    observation_id: "obs-dep".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                completed: 800,
                total: Some(3000),
                total_kind: TotalKind::Exact,
                last_sample_at_ms: 1500,
                ..JobProgressView::default()
            }),
            active_targets: vec![mk_target("t-active", 2, 250, Some(100.0), "download", None)],
        }),
    );
    let j0 = &departed.view.jobs[0];
    for dep_k in ["t-failed", "t-offpage"] {
        let t = &j0.targets[dep_k];
        assert!(
            !t.sealed,
            "departed target {dep_k} must NOT be fabricated as sealed"
        );
        assert_ne!(
            t.phase, "done",
            "departed target {dep_k} must NOT be fabricated as done"
        );
        assert_ne!(
            t.percent,
            Some(100.0),
            "departed target {dep_k} must NOT be fabricated as 100%"
        );
        assert!(t.awaiting_durable_reconcile);
        assert_eq!(t.rate_per_sec, None);
        assert_eq!(t.eta_seconds, None);
    }

    let page1_tid = departed
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ActivityWork::ListJobTargets {
                        after_target_key, ..
                    },
            } if after_target_key.is_empty() => Some(*id),
            _ => None,
        })
        .expect("must trigger durable ListJobTargets page 1");

    // Durable page 1 contains `t-failed` (REAL status = failed!) + `t-active`, while `t-offpage`
    // lives on page 2 (`next_target_key = Some("cursor-p2")`)!
    let mut durable_failed = mk_target("t-failed", 0, 200, None, "failed", Some("HTTP 403"));
    durable_failed.watermark = ObservationWatermark::default();
    let mut durable_active = mk_target("t-active", 0, 100, None, "download", None);
    durable_active.watermark = ObservationWatermark::default();
    let after_p1 = store.receive(
        page1_tid,
        ActivityReply::TargetsLoaded {
            run_command_id: "job-dep".into(),
            targets: vec![durable_failed, durable_active],
            next_target_key: Some("cursor-p2".into()),
            append: false,
        },
    );
    let j_p1 = &after_p1.view.jobs[0];
    assert_eq!(j_p1.targets["t-failed"].phase, "failed");
    assert_eq!(
        j_p1.targets["t-failed"].failure_label.as_deref(),
        Some("HTTP 403")
    );
    assert_eq!(j_p1.targets["t-failed"].completed, 200);
    assert!(!j_p1.targets["t-failed"].awaiting_durable_reconcile);
    assert!(
        j_p1.targets.contains_key("t-offpage")
            && j_p1.targets["t-offpage"].awaiting_durable_reconcile,
        "off-page departed target must remain tracked until page 2 arrives"
    );

    // Must AUTOMATICALLY dispatch page 2 to resolve `t-offpage`!
    let page2_tid = after_p1
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ActivityWork::ListJobTargets {
                        after_target_key, ..
                    },
            } if after_target_key == "cursor-p2" => Some(*id),
            _ => None,
        })
        .expect("unresolved off-page departed target MUST automatically trigger page 2 reconcile");
    let mut durable_offpage = mk_target("t-offpage", 0, 350, None, "cancelled", None);
    durable_offpage.watermark = ObservationWatermark::default();
    let after_p2 = store.receive(
        page2_tid,
        ActivityReply::TargetsLoaded {
            run_command_id: "job-dep".into(),
            targets: vec![durable_offpage],
            next_target_key: None,
            append: true,
        },
    );
    let j_p2 = &after_p2.view.jobs[0];
    assert_eq!(j_p2.targets["t-offpage"].phase, "cancelled");
    assert_eq!(j_p2.targets["t-offpage"].completed, 350);
    assert!(!j_p2.targets["t-offpage"].awaiting_durable_reconcile);
    assert_eq!(j_p2.targets["t-active"].rate_per_sec, Some(100.0));
}

#[test]
fn activity_queued_pending_resume_reattaches_live_observation() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        run_command_id: "job-resume-pending".into(),
    };

    let _ = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::AcquireObservation {
            key: key.clone(),
            observer_id: "panel".into(),
        }),
    );
    // Load durable job metadata confirming server_can_resume = true, then pause & end stream.
    let load_jobs = store.send(ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        reset: true,
    });
    let load_jobs_tid = match &load_jobs.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobs"),
    };
    let _ = store.receive(
        load_jobs_tid,
        ActivityReply::JobsLoaded {
            jobs: vec![JobRowState {
                run_command_id: "job-resume-pending".into(),
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                name: "Queued Resume".into(),
                origin: None,
                durable_revision: Some(4),
                progress: JobProgressView {
                    state: ObservedJobState::Paused,
                    phase: "paused".into(),
                    ..JobProgressView::default()
                },
                expanded: false,
                targets: BTreeMap::new(),
                next_target_cursor: None,
                has_more_targets: false,
                supports_pause: false,
                supports_resume: true,
                supports_cancel: true,
                supports_retry: false,
                server_can_pause: Some(false),
                server_can_resume: Some(true),
                error_id: None,
            }],
            next_cursor: None,
            append: false,
        },
    );
    // Job pauses and its watch stream ends with InactiveUnobserved.
    let _ = store.dispatch_at(
        1100,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-p".into(),
                },
                observation_status: ObservationLifecycleStatus::InactiveUnobserved,
                state: ObservedJobState::Paused,
                phase: "paused".into(),
                last_sample_at_ms: 1100,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    let _ = store.dispatch_at(
        1150,
        Input::Send(ActivityIntent::StreamCompleted {
            watch_generation: 1,
            key: key.clone(),
            status: ObservationLifecycleStatus::InactiveUnobserved,
        }),
    );

    // ResumeJob returns durable `Pending` (scheduler-queued resume) -> MUST re-attach live watch!
    let resume = store.send(ActivityIntent::ResumeJob {
        run_command_id: "job-resume-pending".into(),
    });
    let resume_tid = match &resume.step.effects[0] {
        Effect::Run {
            id,
            work: ActivityWork::ResumeJob { .. },
        } => *id,
        other => panic!("expected ResumeJob work, got {other:?}"),
    };
    let resumed = store.receive(
        resume_tid,
        ActivityReply::JobControlApplied {
            job: Box::new(JobRowState {
                run_command_id: "job-resume-pending".into(),
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                provider_id: "provider-a".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                name: "Queued Resume".into(),
                origin: None,
                durable_revision: Some(5),
                progress: JobProgressView {
                    state: ObservedJobState::Pending,
                    phase: "queued".into(),
                    ..JobProgressView::default()
                },
                expanded: false,
                targets: BTreeMap::new(),
                next_target_cursor: None,
                has_more_targets: false,
                supports_pause: true,
                supports_resume: false,
                supports_cancel: true,
                supports_retry: false,
                server_can_pause: Some(true),
                server_can_resume: Some(false),
                error_id: None,
            }),
        },
    );
    assert_eq!(
        resumed.view.jobs[0].progress.state,
        ObservedJobState::Pending
    );
    assert!(
        resumed.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: ActivityWork::StartWatchJobProgress { key: k, .. },
                ..
            } if *k == key
        )),
        "queued Pending resume MUST restart live observation stream"
    );
}

#[test]
fn subscriptions_late_settlement_for_older_run_does_not_clear_newer_run_progress() {
    let mut store = Store::new(SubscriptionOps::new("node-1", "ws-1"));
    let acct = "01950000-0000-7000-8000-0000000000f1";

    let lg = store.send(SubscriptionOpsIntent::LoadProviderGroups);
    let lg_tid = match &lg.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListProviderGroups"),
    };
    let _ = store.receive(
        lg_tid,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: Some("node-1".into()),
            groups: vec![sample_provider_group("provider-a", vec![(acct, true)])],
        },
    );
    let gp = store.send(SubscriptionOpsIntent::LoadGroupPage {
        provider_id: "provider-a".into(),
        reset: true,
    });
    let gp_tid = match &gp.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListGroupSubscriptions"),
    };
    let _ = store.receive(
        gp_tid,
        SubscriptionOpsReply::GroupPageLoaded {
            provider_id: "provider-a".into(),
            entries: vec![SubscriptionRowState {
                subscription_id: "sub-late".into(),
                revision: 2,
                draft: sample_subscription_draft("provider-a", acct, "creator-late"),
                draft_dirty: false,
                draft_base_revision: None,
                draft_conflict: false,
                server_revision: Some(2),
                next_check_at_ms: None,
                next_run_at_ms: None,
                blocked_reason: None,
                effective_route: EffectiveRouteDisplay {
                    source: EffectiveRouteSource::SubscriptionConfig,
                    choice: Some(RouteChoiceValue::Direct),
                    ready: true,
                    unavailable_reason: None,
                },
                active_run_command_id: Some("run-2".into()),
                active_route_choice: Some(RouteChoiceValue::Direct),
                live_progress: Some(SubscriptionLiveProgress {
                    run_command_id: "run-2".into(),
                    phase: "download".into(),
                    percent: Some(55),
                    rate_per_sec: Some(200.0),
                    eta_seconds: Some(12),
                    stale: false,
                }),
                run_now: None,
                can_withdraw_pending: false,
                can_cancel_active_job: true,
                observation_key: None,
                last_settled_run: None,
                settled_quarantine_count: 0,
                settlement_reconciliation_pending_run_id: None,
                settlement_reconciliation_lagging: false,
                run_history: Vec::new(),
            }],
            next_cursor: None,
            append: false,
        },
    );

    // Late terminal notification for superseded `run-1` MUST NOT clear `run-2`!
    let late_old = store.send(SubscriptionOpsIntent::SyncLiveProgress {
        subscription_id: "sub-late".into(),
        run_command_id: Some("run-1".into()),
        progress: None,
        settled: true,
    });
    assert!(late_old.step.effects.is_empty());
    let row = &late_old.view.groups[0].entries[0];
    assert_eq!(row.active_run_command_id.as_deref(), Some("run-2"));
    assert_eq!(row.live_progress.as_ref().and_then(|p| p.percent), Some(55));
    assert!(row.can_cancel_active_job);

    // Matching settlement for `run-2` clears cleanly and triggers RefreshSubscriptionStats!
    let settle_new = store.send(SubscriptionOpsIntent::SyncLiveProgress {
        subscription_id: "sub-late".into(),
        run_command_id: Some("run-2".into()),
        progress: None,
        settled: true,
    });
    let row_done = &settle_new.view.groups[0].entries[0];
    assert_eq!(row_done.active_run_command_id, None);
    assert!(row_done.live_progress.is_none());
    assert!(!row_done.can_cancel_active_job);
    assert!(settle_new.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: SubscriptionOpsWork::RefreshSubscriptionStats { subscription_id, .. },
            ..
        } if subscription_id == "sub-late"
    )));
}

// ============================================================================
// Remediation Regression Suite (State Machines)
// ============================================================================

#[test]
fn workspace_restart_after_closing_split_never_overwrites_pinned_split() {
    // Exact repro: 7 default tabs + split X -> restart -> open split A -> pin A (with playback
    // position 83s & selection) -> close X -> restart (now 8 tabs!) -> open split B ->
    // B MUST get a distinct tab ID & distinct pane IDs, and pinned split A MUST be 100% preserved!
    let mut store = Store::new(WorkspaceSession::new("ws-repro"));
    assert_eq!(store.state().view().tabs.len(), 7);
    let recent_pane_id = first_pane_id(&store.state().view().tabs[TAB_RECENT_IMPORTS].root);

    // 1. Open split X (8 tabs total).
    let open_x = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane_id.clone(),
        media: sample_media_binding("work-x", "file-x", "Item X", MediaItemKind::Image),
    });
    let split_x_id = open_x.view.active_tab_id.clone();
    assert_eq!(open_x.view.tabs.len(), 8);

    // 2. Restart #1 from persisted snapshot.
    let snap_1 = store.state().view();
    let json_1 = serde_json::to_string(&snap_1).unwrap();
    let restored_1: WorkspaceSnapshot = serde_json::from_str(&json_1).unwrap();
    let mut store = Store::new(WorkspaceSession::from_persisted_snapshot(restored_1));

    // 3. Switch back to default view tab and open split A.
    let _ = store.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_RECENT_IMPORTS.into(),
    });
    let recent_pane_id_1 = first_pane_id(&store.state().view().tabs[TAB_RECENT_IMPORTS].root);
    let open_a = store.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane_id_1,
        media: sample_media_binding("work-a", "file-a", "Video A", MediaItemKind::Video),
    });
    let (split_a_id, a_view_pane, a_media_pane) = open_a
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                view_pane_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), view_pane_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();
    assert_ne!(split_a_id, split_x_id);
    assert_eq!(open_a.view.tabs.len(), 9);

    // Populate playback position (83_000 ms), selection, and pin split A!
    let _ = store.send(WorkspaceIntent::UpdateViewContext {
        tab_id: split_a_id.clone(),
        pane_id: a_view_pane.clone(),
        context: ViewPaneContext {
            view_id: TAB_RECENT_IMPORTS.into(),
            layout: Some(ViewLayout::List),
            column_path: vec!["2026".into()],
            selection: Some("row-a".into()),
            anchor: Some(trove_core::library::views::ViewAnchor {
                row_id: "row-a".into(),
                last_known_keys: None,
            }),
            ..ViewPaneContext::default()
        },
    });
    let _ = store.send(WorkspaceIntent::UpdateMediaPlayback {
        tab_id: split_a_id.clone(),
        pane_id: a_media_pane.clone(),
        position_ms: 83_000,
        is_playing: false,
    });
    let _ = store.send(WorkspaceIntent::SetTabPinState {
        tab_id: split_a_id.clone(),
        pin_state: SidebarPinState::Normal,
        target_index: None,
    });

    // 4. Close split X -> now back to 8 tabs total!
    let after_close_x = store.send(WorkspaceIntent::CloseTab {
        tab_id: split_x_id.clone(),
    });
    assert_eq!(after_close_x.view.tabs.len(), 8);
    assert!(after_close_x.view.tabs.contains_key(&split_a_id));

    // 5. Restart #2 (BOTH with persisted `next_seq` AND testing legacy snapshot without `next_seq`).
    let snap_2 = store.state().view();
    assert!(snap_2.next_seq.is_some());
    let mut legacy_snap = snap_2.clone();
    legacy_snap.next_seq = None;

    for candidate in [snap_2, legacy_snap] {
        let mut restarted = Store::new(WorkspaceSession::from_persisted_snapshot(candidate));
        let _ = restarted.send(WorkspaceIntent::SelectTab {
            tab_id: TAB_RECENT_IMPORTS.into(),
        });
        let recent_pane_id_2 =
            first_pane_id(&restarted.state().view().tabs[TAB_RECENT_IMPORTS].root);
        let open_b = restarted.send(WorkspaceIntent::DoubleClickMedia {
            tab_id: TAB_RECENT_IMPORTS.into(),
            pane_id: recent_pane_id_2,
            media: sample_media_binding("work-b", "file-b", "Item B", MediaItemKind::Image),
        });
        let split_b_id = open_b.view.active_tab_id.clone();
        assert_ne!(
            split_b_id, split_a_id,
            "new split B after restart MUST NEVER collide with or overwrite pinned split A"
        );
        assert_eq!(open_b.view.tabs.len(), 9);

        let a_tab = open_b
            .view
            .tabs
            .get(&split_a_id)
            .expect("pinned split A must remain intact");
        assert_eq!(a_tab.pin_state, SidebarPinState::Normal);
        let a_media = a_tab
            .root
            .find_pane(&a_media_pane)
            .expect("split A media pane must survive");
        assert_eq!(
            a_media.as_media().map(|m| m.position_ms),
            Some(83_000),
            "pinned split A playback position must be 100% preserved"
        );
        let a_view = a_tab
            .root
            .find_pane(&a_view_pane)
            .expect("split A view pane must survive");
        assert_eq!(
            a_view
                .as_view()
                .and_then(|v| v.context.selection.as_deref()),
            Some("row-a"),
            "pinned split A selection must be 100% preserved"
        );

        let b_tab = open_b.view.tabs.get(&split_b_id).unwrap();
        let mut a_pane_ids = Vec::new();
        a_tab.root.collect_pane_ids(&mut a_pane_ids);
        let mut b_pane_ids = Vec::new();
        b_tab.root.collect_pane_ids(&mut b_pane_ids);
        for pid in b_pane_ids {
            assert!(
                !a_pane_ids.contains(&pid),
                "split B pane ID `{pid}` collided with split A pane IDs"
            );
        }
    }
}

#[test]
fn view_session_column_navigator_bounded_three_page_window_and_bidirectional_reload() {
    let dir_spec = preset_spec("native");
    let mut store = Store::new(ViewSession::new("s-col-100", "native", dir_spec));

    // Seed root column with a child directory.
    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_id = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected QueryPage"),
    };
    let dir_big = sample_row("dir-big", None, None, true);
    let _ = store.receive(
        init_id,
        ViewReply::PageLoaded {
            generation: 2,
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(vec![dir_big], None, None),
            total_rows: 1,
            anchor_row_id: None,
            directory_mount: None,
        },
    );

    // Drill into column 1 (`dir-big`).
    let drill = store.send(ViewIntent::ColumnSelectEntry {
        column_index: 0,
        row_id: "dir-big".into(),
    });
    let (mut next_tid, col_gen) = drill
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::LoadColumnPage {
                        column_index: 1,
                        column_generation,
                        direction: PageRequestDirection::Initial,
                        ..
                    },
            } => Some((*id, *column_generation)),
            _ => None,
        })
        .expect("expected initial LoadColumnPage for col 1");

    let make_page_rows = |page_idx: usize| -> Vec<ViewRow> {
        (0..64)
            .map(|i| {
                let id = format!("p{page_idx:03}-r{i:02}");
                sample_row(&id, Some(&format!("w-{id}")), None, false)
            })
            .collect()
    };

    // Simulate scrolling through 100 full pages (6,400 total entries) in column 1!
    for page_idx in 0..100usize {
        let dir = if page_idx == 0 {
            PageRequestDirection::Initial
        } else {
            PageRequestDirection::Next
        };
        let loaded = store.receive(
            next_tid,
            ViewReply::ColumnPageLoaded {
                column_index: 1,
                column_generation: col_gen,
                direction: Some(dir),
                rows: make_page_rows(page_idx),
                next_cursor: (page_idx + 1 < 100).then(|| format!("c-{}", page_idx + 1)),
                has_more: page_idx + 1 < 100,
                append: page_idx > 0,
            },
        );
        let col1 = &loaded.view.column_navigator.as_ref().unwrap().columns[1];
        assert!(
            col1.rows.len() <= MAX_RESIDENT_PAGES * 64,
            "page {page_idx}: resident rows {} exceeded bounded 3-page window (192)",
            col1.rows.len()
        );
        assert!(col1.resident_page_count <= MAX_RESIDENT_PAGES);
        if page_idx >= MAX_RESIDENT_PAGES {
            assert!(
                loaded
                    .step
                    .facts
                    .iter()
                    .any(|f| matches!(f, ViewFact::PagesEvicted { evicted_row_ids, .. } if evicted_row_ids.len() == 64)),
                "page {page_idx} must emit PagesEvicted for evicted top page"
            );
            assert!(col1.has_prev);
            assert_eq!(col1.window_start_index, page_idx + 1 - MAX_RESIDENT_PAGES);
        }
        if page_idx + 1 < 100 {
            let req = store.send(ViewIntent::ColumnRequestPage { column_index: 1 });
            next_tid = req
                .step
                .effects
                .iter()
                .find_map(|e| match e {
                    Effect::Run {
                        id,
                        work:
                            ViewWork::LoadColumnPage {
                                column_index: 1,
                                direction: PageRequestDirection::Next,
                                cursor,
                                ..
                            },
                    } => {
                        assert_eq!(
                            cursor.as_deref(),
                            Some(format!("c-{}", page_idx + 1).as_str())
                        );
                        Some(*id)
                    }
                    _ => None,
                })
                .expect("expected next LoadColumnPage");
        }
    }

    // At page 99: window holds pages [97, 98, 99] (192 rows total).
    let col_at_end = &store.state().view().column_navigator.unwrap().columns[1];
    assert_eq!(col_at_end.rows.len(), 192);
    assert_eq!(col_at_end.window_start_index, 97);
    assert_eq!(col_at_end.rows.first().unwrap().row_id, "p097-r00");
    assert_eq!(col_at_end.rows.last().unwrap().row_id, "p099-r63");
    assert!(col_at_end.has_prev);
    assert!(!col_at_end.has_more);

    // Scroll backward via `ColumnRequestPrevPage` -> reloads evicted page 96 & evicts page 99!
    let prev_req = store.send(ViewIntent::ColumnRequestPrevPage { column_index: 1 });
    let prev_tid = prev_req
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::LoadColumnPage {
                        column_index: 1,
                        direction: PageRequestDirection::Prev,
                        cursor,
                        ..
                    },
            } => {
                assert_eq!(cursor.as_deref(), Some("c-96"));
                Some(*id)
            }
            _ => None,
        })
        .expect("expected Prev LoadColumnPage with checkpoint cursor c-96");

    let after_prev = store.receive(
        prev_tid,
        ViewReply::ColumnPageLoaded {
            column_index: 1,
            column_generation: col_gen,
            direction: Some(PageRequestDirection::Prev),
            rows: make_page_rows(96),
            next_cursor: Some("c-97".into()),
            has_more: true,
            append: false,
        },
    );
    let col_after_prev = &after_prev.view.column_navigator.as_ref().unwrap().columns[1];
    assert_eq!(col_after_prev.rows.len(), 192);
    assert_eq!(col_after_prev.window_start_index, 96);
    assert_eq!(col_after_prev.rows.first().unwrap().row_id, "p096-r00");
    assert_eq!(col_after_prev.rows.last().unwrap().row_id, "p098-r63");
    assert!(col_after_prev.has_more);
    assert!(col_after_prev.has_prev);
}

#[test]
fn media_stage_cross_page_work_merge_preserves_straddling_member_65() {
    let mk_target = |work_id: &str, file_id: &str, binding_id: &str| MediaOpenTarget {
        session_id: "s-merge".into(),
        query_generation: 1,
        row_id: format!("row-{file_id}"),
        title: format!("Item {file_id}"),
        work_id: Some(work_id.into()),
        artifact_id: Some(format!("art-{file_id}")),
        binding_id: Some(binding_id.into()),
        file_id: file_id.into(),
        expected_hash: format!("hash-{file_id}"),
        expected_size: 1024,
        alias_occurrence: None,
        media_kind: MediaItemKind::Image,
    };

    // Page 1 has 63 earlier works + item #64 belonging to Work W (`file-64`, `bind-64`).
    let mut page1_groups: Vec<WorkMediaGroup> = (1..=63)
        .map(|i| WorkMediaGroup {
            work_id: format!("work-{i:02}"),
            title: format!("Work {i:02}"),
            rating100: None,
            members: vec![mk_target(
                &format!("work-{i:02}"),
                &format!("file-{i:02}"),
                &format!("bind-{i:02}"),
            )],
        })
        .collect();
    page1_groups.push(WorkMediaGroup {
        work_id: "work-straddle".into(),
        title: "Straddling Work".into(),
        rating100: None,
        members: vec![mk_target("work-straddle", "file-64", "bind-64")],
    });

    let mut store = Store::new(MediaStageSession::new("stage-merge"));
    let _ = store.send(MediaStageIntent::OpenPagedSequence {
        window: Box::new(MediaSequenceWindow {
            sequence: MediaSequence::Works {
                groups: page1_groups,
            },
            source: Some(Box::new(MediaSequenceSource::Search {
                query_text: "straddle".into(),
                scope: trove_core::library::ItemQueryScope::All,
            })),
            prev_cursor: None,
            next_cursor: Some("page-2".into()),
            has_prev_page: false,
            has_next_page: true,
        }),
        group_index: 63,
        member_index: 0,
    });
    assert_eq!(
        store
            .state()
            .view()
            .current_target
            .as_ref()
            .unwrap()
            .file_id,
        "file-64"
    );

    // Trigger right navigation at the end of page 1 to issue a Next boundary request!
    let nav_req = store.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: store.state().view().open_id,
    });
    let boundary_req_id = nav_req
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            MediaStageFact::SequenceBoundaryRequested { request_id, .. } => Some(*request_id),
            _ => None,
        })
        .expect("expected SequenceBoundaryRequested at page boundary");

    assert!(
        matches!(store.state().view().boundary_request, Some(MediaStageFact::SequenceBoundaryRequested {
        request_id, direction: SequenceContinuationDirection::Next, ..
    }) if request_id == boundary_req_id)
    );

    // A stale work step must not overwrite the pending item step on the same page.
    let pending = store.state().clone();
    let stale = store.send(MediaStageIntent::NavigateNextWork {
        expected_open_id: "stale-open".into(),
    });
    assert_eq!(store.state(), &pending);
    assert!(stale.step.effects.is_empty() && stale.step.facts.is_empty());

    // Page 2 starts with item #65 belonging to the SAME `work-straddle` (`file-65`, `bind-65`),
    // plus a duplicate copy of `file-64` and a subsequent work `work-66`!
    let page2_seq = MediaSequence::Works {
        groups: vec![
            WorkMediaGroup {
                work_id: "work-straddle".into(),
                title: "Straddling Work".into(),
                rating100: None,
                members: vec![
                    mk_target("work-straddle", "file-64", "bind-64"),
                    mk_target("work-straddle", "file-65", "bind-65"),
                ],
            },
            WorkMediaGroup {
                work_id: "work-66".into(),
                title: "Work 66".into(),
                rating100: None,
                members: vec![mk_target("work-66", "file-66", "bind-66")],
            },
        ],
    };

    let merged = store.send(MediaStageIntent::ApplySequenceBoundary {
        request_id: boundary_req_id,
        direction: SequenceContinuationDirection::Next,
        page: page2_seq,
        prev_cursor: None,
        next_cursor: None,
        has_more_in_direction: false,
    });
    assert!(merged.view.boundary_request.is_none());
    // Completing the pending NavigateNextItem step MUST land directly on merged sibling #65!
    assert_eq!(
        merged.view.current_target.as_ref().unwrap().file_id,
        "file-65",
        "member #65 MUST be merged into work-straddle, never dropped across page boundary"
    );
    assert_eq!(merged.view.group_index, Some(63));
    assert_eq!(merged.view.member_index, Some(1));

    // Stepping left (`←`) goes back to member #64 inside the SAME Work!
    assert_eq!(store.state().view().open_id, nav_req.view.open_id);
    let back_to_64 = store.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: store.state().view().open_id,
    });
    assert_eq!(
        back_to_64.view.current_target.as_ref().unwrap().file_id,
        "file-64"
    );
    assert_eq!(back_to_64.view.member_index, Some(0));

    // Stepping down (`↓`) moves to `work-66`!
    let next_work = store.send(MediaStageIntent::NavigateNextWork {
        expected_open_id: store.state().view().open_id,
    });
    assert_eq!(
        next_work.view.current_target.as_ref().unwrap().file_id,
        "file-66"
    );
}

#[test]
fn media_stage_eof_pauses_once_and_replays_only_after_rewind() {
    let mut stage = Store::new(MediaStageSession::new("video"));
    let open = stage.send(MediaStageIntent::OpenTarget {
        target: sample_media_target("a", None, MediaItemKind::Video),
    });
    let media_generation = open.view.media_generation;
    let _ = stage.send(MediaStageIntent::Play);
    let tick = stage.send(MediaStageIntent::ObservePosition {
        media_generation,
        position_ms: 10_000,
        duration_ms: Some(10_000),
    });
    assert_eq!(tick.view.playback_state, PlaybackState::Playing);
    let eof = |backend_generation| MediaStageIntent::ObserveEnded {
        media_generation,
        backend_generation,
        position_ms: 9_994,
        duration_ms: Some(10_000),
    };
    let end = stage.send(eof(1));
    assert_eq!(end.view.playback_state, PlaybackState::Ended);
    assert_eq!(end.view.playback_intent, PlaybackIntent::Paused);
    assert_eq!(end.view.position_ms, 9_994);
    assert!(matches!(
        end.step.effects.as_slice(),
        [Effect::Notify {
            work: MediaStageWork::SetPlayback { playing: false, .. },
        }]
    ));
    assert!(matches!(
        end.view.to_workspace_stage_update("tab", false),
        Some(WorkspaceIntent::UpdateMediaStageState {
            position_ms: 0,
            position_is_explicit: true,
            is_playing: false,
            ..
        })
    ));
    assert!(stage.send(eof(1)).step.effects.is_empty());
    assert!(stage.send(MediaStageIntent::Pause).step.effects.is_empty());

    let late_pause = stage.send(MediaStageIntent::SetPlaybackIntent {
        media_generation,
        intent: PlaybackIntent::Paused,
    });
    assert!(late_pause.step.effects.is_empty());
    assert_eq!(late_pause.view.playback_state, PlaybackState::Ended);
    let replay = stage.send(MediaStageIntent::SetPlaybackIntent {
        media_generation,
        intent: PlaybackIntent::Playing,
    });
    let [
        Effect::Run {
            id,
            work: MediaStageWork::SeekMedia { target_ms: 0, .. },
        },
    ] = replay.step.effects.as_slice()
    else {
        panic!("replay must seek before play")
    };
    assert_eq!(replay.view.position_ms, 0);
    assert!(stage.send(eof(1)).step.effects.is_empty());
    let started = stage.receive(
        *id,
        MediaStageReply::SeekCompleted {
            media_generation,
            position_ms: 0,
        },
    );
    assert_eq!(started.view.playback_state, PlaybackState::Playing);
    assert!(matches!(
        started.step.effects.as_slice(),
        [Effect::Notify {
            work: MediaStageWork::SetPlayback { playing: true, .. },
        }]
    ));
    assert_eq!(
        stage.send(eof(1)).view.playback_state,
        PlaybackState::Playing
    );

    let _ = stage.send(MediaStageIntent::Pause);
    let resume = stage.send(MediaStageIntent::TogglePlayPause);
    assert!(matches!(
        resume.step.effects.as_slice(),
        [Effect::Notify {
            work: MediaStageWork::SetPlayback { playing: true, .. },
        }]
    ));
    let _ = stage.send(eof(2));
    let scrub = stage.send(MediaStageIntent::Seek { target_ms: 4_000 });
    let [
        Effect::Run {
            id,
            work: MediaStageWork::SeekMedia {
                target_ms: 4_000, ..
            },
        },
    ] = scrub.step.effects.as_slice()
    else {
        panic!("explicit seek must replace EOF")
    };
    let paused = stage.receive(
        *id,
        MediaStageReply::SeekCompleted {
            media_generation,
            position_ms: 4_000,
        },
    );
    assert!(paused.step.effects.is_empty());
    assert_eq!(paused.view.playback_state, PlaybackState::Paused);
    assert_eq!(stage.send(eof(2)).view.position_ms, 4_000);
    let _ = stage.send(MediaStageIntent::OpenTarget {
        target: sample_media_target("b", None, MediaItemKind::Video),
    });
    let late_play = stage.send(MediaStageIntent::SetPlaybackIntent {
        media_generation,
        intent: PlaybackIntent::Playing,
    });
    assert!(late_play.step.effects.is_empty());
    assert_eq!(late_play.view.playback_intent, PlaybackIntent::Paused);
    let _ = stage.send(MediaStageIntent::Play);
    assert_eq!(
        stage.send(eof(3)).view.playback_state,
        PlaybackState::Playing
    );
}

#[test]
fn media_stage_close_preserves_eof_resume_point_and_manual_pause() {
    for ended in [false, true] {
        let mut stage = Store::new(MediaStageSession::new("video"));
        let open = stage.send(MediaStageIntent::OpenTarget {
            target: sample_media_target("a", None, MediaItemKind::Video),
        });
        let media_generation = open.view.media_generation;
        let before = stage.send(if ended {
            MediaStageIntent::ObserveEnded {
                media_generation,
                backend_generation: 1,
                position_ms: 9_994,
                duration_ms: Some(10_000),
            }
        } else {
            MediaStageIntent::ObservePosition {
                media_generation,
                position_ms: 9_994,
                duration_ms: Some(10_000),
            }
        });
        let close = stage.send(MediaStageIntent::Close);
        assert_eq!(close.view.position_ms, if ended { 0 } else { 9_994 });
        assert_eq!(close.view.position_is_explicit, ended);
        assert_eq!(
            close.view.to_workspace_stage_update("tab", false),
            before.view.to_workspace_stage_update("tab", false)
        );
    }
}

#[test]
fn media_stage_early_play_waits_for_restore_seek_and_respects_pause() {
    for cancel in [false, true] {
        let mut stage = Store::new(MediaStageSession::new("video"));
        let restore = stage.send(MediaStageIntent::RestoreTarget {
            target: sample_media_target("a", None, MediaItemKind::Video),
            position_ms: 4_000,
        });
        let media_generation = restore.view.media_generation;
        let [Effect::Run { id, .. }] = restore.step.effects.as_slice() else {
            panic!("expected open")
        };
        let early = stage.send(MediaStageIntent::SetPlaybackIntent {
            media_generation,
            intent: PlaybackIntent::Playing,
        });
        assert_eq!(early.view.playback_intent, PlaybackIntent::Playing);
        assert_eq!(early.view.playback_state, PlaybackState::Paused);
        assert!(early.step.effects.is_empty());
        let _ = stage.receive(
            *id,
            MediaStageReply::MediaOpened {
                media_generation,
                duration_ms: None,
            },
        );
        let ready = stage.send(MediaStageIntent::ObserveBackendReady {
            media_generation,
            duration_ms: Some(10_000),
        });
        let [
            Effect::Run {
                id,
                work:
                    MediaStageWork::SeekMedia {
                        target_ms: 4_000, ..
                    },
            },
        ] = ready.step.effects.as_slice()
        else {
            panic!("expected restore seek")
        };
        if cancel {
            let _ = stage.send(MediaStageIntent::Pause);
        }
        let settled = stage.receive(
            *id,
            MediaStageReply::SeekCompleted {
                media_generation,
                position_ms: 4_000,
            },
        );
        if cancel {
            assert_eq!(settled.view.playback_state, PlaybackState::Paused);
            assert!(settled.step.effects.is_empty());
        } else {
            assert_eq!(settled.view.playback_state, PlaybackState::Playing);
            assert!(matches!(
                settled.step.effects.as_slice(),
                [Effect::Notify {
                    work: MediaStageWork::SetPlayback { playing: true, .. },
                }]
            ));
        }
    }
}

#[test]
fn media_stage_restores_saved_endpoint_at_start_after_backend_open() {
    let mut stage = Store::new(MediaStageSession::new("video"));
    let restore = stage.send(MediaStageIntent::RestoreTarget {
        target: sample_media_target("a", None, MediaItemKind::Video),
        position_ms: 10_000,
    });
    let media_generation = restore.view.media_generation;
    let [
        Effect::Run {
            id,
            work: MediaStageWork::OpenMedia { .. },
        },
    ] = restore.step.effects.as_slice()
    else {
        panic!("expected open")
    };
    let opened = stage.receive(
        *id,
        MediaStageReply::MediaOpened {
            media_generation,
            duration_ms: None,
        },
    );
    assert!(opened.step.effects.is_empty());
    assert_eq!(opened.view.restore_pending_position_ms, Some(10_000));
    let ready = stage.send(MediaStageIntent::ObserveBackendReady {
        media_generation,
        duration_ms: Some(10_000),
    });
    assert!(ready.step.effects.is_empty());
    assert_eq!(ready.view.playback_state, PlaybackState::Paused);
    assert_eq!(ready.view.duration_ms, Some(10_000));
    assert_eq!(ready.view.position_ms, 0);
    assert!(ready.view.position_is_explicit);
    assert_eq!(ready.view.restore_pending_position_ms, None);
}

#[test]
fn media_stage_and_workspace_protect_restored_83s_position_from_transient_zero_until_explicit_seek()
{
    let video_target = MediaOpenTarget {
        session_id: "s-vid".into(),
        query_generation: 1,
        row_id: "row-vid".into(),
        title: "Paused Video".into(),
        work_id: Some("w-vid".into()),
        artifact_id: Some("art-vid".into()),
        binding_id: Some("bind-vid".into()),
        file_id: "file-vid".into(),
        expected_hash: "hash-vid".into(),
        expected_size: 8_388_608,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };

    // 1. Restore paused video at 01:23 (83_000 ms) in MediaStageSession.
    let mut stage = Store::new(MediaStageSession::new("stage-restore"));
    let restored = stage.send(MediaStageIntent::RestoreTarget {
        target: video_target.clone(),
        position_ms: 83_000,
    });
    assert_eq!(restored.view.position_ms, 83_000);
    assert_eq!(restored.view.restore_pending_position_ms, Some(83_000));
    assert!(!restored.view.position_is_explicit);
    let gen_1 = restored.view.media_generation;
    let open_tid = restored
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::OpenMedia { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected OpenMedia");

    // Transient 0 before open completes MUST NOT overwrite 83_000 ms!
    let pre_open_zero = stage.send(MediaStageIntent::ObservePosition {
        media_generation: gen_1,
        position_ms: 0,
        duration_ms: None,
    });
    assert_eq!(pre_open_zero.view.position_ms, 83_000);
    assert_eq!(pre_open_zero.view.restore_pending_position_ms, Some(83_000));

    // Open failure MUST NOT wipe out 83_000 ms!
    let failed = stage.receive(
        open_tid,
        MediaStageReply::MediaOpenFailed {
            media_generation: gen_1,
            error: MediaStageError {
                kind: MediaStageErrorKind::Unavailable,
                message: "delayed storage unavailable".into(),
                error_id: None,
                can_retry_in_place: true,
            },
        },
    );
    assert_eq!(failed.metrics, [MediaStageMetric::ReadFailed]);
    assert_eq!(failed.view.position_ms, 83_000);
    assert_eq!(failed.view.restore_pending_position_ms, Some(83_000));

    // Retry opens the library handle. Native reader selection still requires Opening.
    let retry = stage.send(MediaStageIntent::RetryCurrent);
    let gen_2 = retry.view.media_generation;
    let retry_tid = retry
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::OpenMedia { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected retry OpenMedia");
    let wrong = stage.receive(
        retry_tid,
        MediaStageReply::MediaOpened {
            media_generation: gen_2 + 1,
            duration_ms: None,
        },
    );
    assert_eq!(wrong.step.admission, Admission::InvalidReply);
    assert!(wrong.metrics.is_empty());
    let opened = stage.receive(
        retry_tid,
        MediaStageReply::MediaOpened {
            media_generation: gen_2,
            duration_ms: Some(300_000),
        },
    );
    assert_eq!(opened.metrics, [MediaStageMetric::Opened]);
    assert_eq!(opened.view.position_ms, 83_000);
    assert_eq!(opened.view.restore_pending_position_ms, Some(83_000));
    assert!(opened.step.effects.is_empty());
    let ready = stage.send(MediaStageIntent::ObserveBackendReady {
        media_generation: gen_2,
        duration_ms: Some(300_000),
    });
    let seek_tid = ready
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: MediaStageWork::SeekMedia { target_ms, .. },
            } if *target_ms == 83_000 => Some(*id),
            _ => None,
        })
        .expect("Native backend readiness must dispatch SeekMedia(83_000)");

    // Transient 0 reported while SeekMedia is still in flight MUST NOT overwrite 83_000 ms!
    let in_flight_zero = stage.send(MediaStageIntent::ObservePosition {
        media_generation: gen_2,
        position_ms: 0,
        duration_ms: Some(300_000),
    });
    assert_eq!(in_flight_zero.view.position_ms, 83_000);

    // 2. Verify WorkspaceSession ALSO protects restored 83_000 ms from transient 0 across restart!
    let mut ws = Store::new(WorkspaceSession::new("ws-restore-83s"));
    let recent_pane_id = first_pane_id(&ws.state().view().tabs[TAB_RECENT_IMPORTS].root);
    let split = ws.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: recent_pane_id,
        media: sample_media_binding("w-vid", "file-vid", "Paused Video", MediaItemKind::Video),
    });
    let (split_tab_id, media_pane_id) = split
        .step
        .facts
        .iter()
        .find_map(|f| match f {
            WorkspaceFact::SplitTabSpawned {
                tab_id,
                media_pane_id,
                ..
            } => Some((tab_id.clone(), media_pane_id.clone())),
            _ => None,
        })
        .unwrap();
    let _ = ws.send(WorkspaceIntent::UpdateMediaPlayback {
        tab_id: split_tab_id.clone(),
        pane_id: media_pane_id.clone(),
        position_ms: 83_000,
        is_playing: false,
    });

    // Restart WorkspaceSession from persisted snapshot.
    let mut ws_restarted = Store::new(WorkspaceSession::from_persisted_snapshot(ws.state().view()));
    // Transient 0 update from an unready player bridge MUST NOT overwrite 83_000 ms!
    let after_ws_zero = ws_restarted.send(WorkspaceIntent::UpdateMediaPlayback {
        tab_id: split_tab_id.clone(),
        pane_id: media_pane_id.clone(),
        position_ms: 0,
        is_playing: false,
    });
    let pos_after_transient = after_ws_zero.view.tabs[&split_tab_id]
        .root
        .find_pane(&media_pane_id)
        .unwrap()
        .as_media()
        .unwrap()
        .position_ms;
    assert_eq!(
        pos_after_transient, 83_000,
        "WorkspaceSession MUST protect restored 83_000 ms from transient 0 before playback ready"
    );

    // Also exit-before-ready restart still preserves 83_000 ms!
    let ws_restarted_again =
        WorkspaceSession::from_persisted_snapshot(ws_restarted.state().view()).view();
    let pos_after_second_restart = ws_restarted_again.tabs[&split_tab_id]
        .root
        .find_pane(&media_pane_id)
        .unwrap()
        .as_media()
        .unwrap()
        .position_ms;
    assert_eq!(pos_after_second_restart, 83_000);

    // 3. Syncing the restored 83_000 ms snapshot into WorkspaceSession MUST NOT disarm
    //    workspace restore protection, AND SeekCompleted (ack of SeekMedia dispatch) MUST keep
    //    `restore_pending_position_ms` armed against a transient 0 on the SAME generation!
    let mut pending_stage_for_ws = stage.state().view();
    pending_stage_for_ws.pane_id = media_pane_id.clone();
    assert_eq!(
        pending_stage_for_ws.restore_pending_position_ms,
        Some(83_000)
    );
    let _ = ws_restarted.send(
        pending_stage_for_ws
            .to_workspace_stage_update(split_tab_id.clone(), false)
            .expect("pending restore snapshot produces UpdateMediaStageState"),
    );

    let after_seek_ack = stage.receive(
        seek_tid,
        MediaStageReply::SeekCompleted {
            media_generation: gen_2,
            position_ms: 83_000,
        },
    );
    assert_eq!(
        after_seek_ack.view.restore_pending_position_ms,
        Some(83_000),
        "SeekCompleted must keep restore protection armed until actual playback confirms position"
    );
    assert_eq!(after_seek_ack.view.position_ms, 83_000);

    // Transient 0 observation on the SAME generation right after SeekCompleted MUST be ignored!
    let after_late_zero = stage.send(MediaStageIntent::ObservePosition {
        media_generation: gen_2,
        position_ms: 0,
        duration_ms: Some(300_000),
    });
    assert_eq!(after_late_zero.view.position_ms, 83_000);
    assert_eq!(
        after_late_zero.view.restore_pending_position_ms,
        Some(83_000)
    );

    // And a transient 0 synced to WorkspaceSession right after the 83_000 ms sync MUST ALSO stay 83_000!
    let ws_after_late_zero = ws_restarted.send(WorkspaceIntent::UpdateMediaPlayback {
        tab_id: split_tab_id.clone(),
        pane_id: media_pane_id.clone(),
        position_ms: 0,
        is_playing: false,
    });
    assert_eq!(
        ws_after_late_zero.view.tabs[&split_tab_id]
            .root
            .find_pane(&media_pane_id)
            .unwrap()
            .as_media()
            .unwrap()
            .position_ms,
        83_000
    );

    // Once actual playback confirms reaching 83_000 ms, restore protection disarms cleanly!
    let settled = stage.send(MediaStageIntent::ObservePosition {
        media_generation: gen_2,
        position_ms: 83_000,
        duration_ms: Some(300_000),
    });
    assert_eq!(settled.view.restore_pending_position_ms, None);
    assert_eq!(settled.view.position_ms, 83_000);

    // Explicit user seek to 0 MUST update both stage & workspace to 0!
    let explicit_zero = stage.send(MediaStageIntent::Seek { target_ms: 0 });
    assert_eq!(explicit_zero.view.position_ms, 0);
    assert!(explicit_zero.view.position_is_explicit);
    assert_eq!(explicit_zero.view.restore_pending_position_ms, None);

    let mut stage_for_ws = explicit_zero.view.clone();
    stage_for_ws.pane_id = media_pane_id.clone();
    let ws_explicit_zero = ws_restarted.send(
        stage_for_ws
            .to_workspace_stage_update(split_tab_id.clone(), false)
            .expect("media stage with active target must produce workspace update"),
    );
    let pos_after_explicit = ws_explicit_zero.view.tabs[&split_tab_id]
        .root
        .find_pane(&media_pane_id)
        .unwrap()
        .as_media()
        .unwrap()
        .position_ms;
    assert_eq!(
        pos_after_explicit, 0,
        "explicit user seek to 0 MUST update persisted position to 0"
    );
}

#[test]
fn view_editor_save_as_timeout_preserves_command_id_across_cancel_and_reopen() {
    let base_spec = preset_spec("rated");
    let mut store = Store::new(ViewEditorSession::for_new_spec(
        base_spec,
        EditorPermissions::full_local(),
    ));

    // Issue Save-As with original command_id.
    let save_as = store.send(ViewEditorIntent::SaveAs {
        new_name: "My Custom Rated".into(),
        command_id: Some("cmd-save-as-orig-1".into()),
    });
    let save_tid = save_as
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ViewEditorWork::SaveAsView { command_id, .. },
            } if command_id == "cmd-save-as-orig-1" => Some(*id),
            _ => None,
        })
        .expect("expected initial SaveAsView with original command_id");

    // Simulate response drop / timeout -> OutcomeUnknown.
    let timed_out = store.receive(
        save_tid,
        ViewEditorReply::SaveFailed {
            error: UiError::new(
                UiErrorCode::OutcomeUnknown,
                "timeout waiting for Save-As receipt",
            ),
        },
    );
    let pending = timed_out
        .view
        .pending_save_as
        .as_ref()
        .expect("pending_save_as MUST be preserved on timeout");
    assert_eq!(pending.command_id, "cmd-save-as-orig-1");
    assert!(pending.awaiting_reconcile);

    // Close / cancel editor -> pending_save_as MUST survive!
    let cancelled = store.send(ViewEditorIntent::Cancel);
    assert_eq!(cancelled.view.phase, ViewEditorPhase::Cancelled);
    assert_eq!(
        cancelled
            .view
            .pending_save_as
            .as_ref()
            .map(|p| p.command_id.as_str()),
        Some("cmd-save-as-orig-1"),
        "Cancel after Save-As timeout MUST NOT drop original command_id"
    );

    // Reopen editor -> pending_save_as STILL intact!
    let reopened = store.send(ViewEditorIntent::Reopen);
    assert_ne!(reopened.view.phase, ViewEditorPhase::Cancelled);
    assert_eq!(
        reopened
            .view
            .pending_save_as
            .as_ref()
            .map(|p| p.command_id.as_str()),
        Some("cmd-save-as-orig-1")
    );

    // Retry Save-As (even if caller generates a different command_id!) MUST reuse `cmd-save-as-orig-1`!
    let retried = store.send(ViewEditorIntent::SaveAs {
        new_name: "My Custom Rated".into(),
        command_id: Some("cmd-new-duplicate-id-must-not-be-used".into()),
    });
    assert!(
        retried.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: ViewEditorWork::SaveAsView { command_id, .. },
                ..
            } if command_id == "cmd-save-as-orig-1"
        )),
        "Save-As retry after cancel+reopen MUST reuse original command_id"
    );
}

#[test]
fn activity_first_expand_after_pre_arrived_live_samples_fetches_durable_queued_targets_and_real_names()
 {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        run_command_id: "job-d02".into(),
    };
    let _ = store.send(ActivityIntent::AcquireObservation {
        key: key.clone(),
        observer_id: "obs-1".into(),
    });

    // Live active samples for A & B arrive BEFORE user ever expands job-d02!
    let live_target = |k: &str, seq: u64, rate: f64| JobTargetRowState {
        target_key: k.into(),
        name: k.into(), // live frame only carries raw target_key placeholder
        media_kind: "file".into(),
        directory: false,
        watermark: ObservationWatermark {
            attempt: 1,
            generation: 1,
            sequence: seq,
            stage_instance: 1,
            observation_id: "obs-live".into(),
        },
        phase: "download".into(),
        unit: "bytes".into(),
        completed: 500,
        total: Some(1000),
        total_kind: TotalKind::Exact,
        percent: Some(50.0),
        rate_per_sec: Some(rate),
        eta_seconds: Some(10),
        eta_basis: "ewma".into(),
        waiting_reason: WaitingReason::None,
        bytes_retried: 0,
        sealed: false,
        projected: false,
        excluded: false,
        observation_stale: false,
        awaiting_durable_reconcile: false,
        failure_label: None,
        stage_meters: Vec::new(),
    };

    let _ = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-live".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                completed: 1000,
                total: Some(3000),
                total_kind: TotalKind::Exact,
                targets_known: 3,
                targets_done: 0,
                targets_final: true,
                last_sample_at_ms: 1000,
                ..JobProgressView::default()
            }),
            active_targets: vec![live_target("t-a", 1, 1000.0), live_target("t-b", 1, 2000.0)],
        }),
    );
    assert_eq!(store.state().view().jobs[0].targets.len(), 2);

    // First expand MUST still fetch durable page 1 even though `job.targets` already has A & B!
    let expand = store.send(ActivityIntent::SetJobExpanded {
        run_command_id: "job-d02".into(),
        expanded: true,
    });
    let list_tid = expand
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ActivityWork::ListJobTargets {
                        run_command_id,
                        after_target_key,
                        ..
                    },
            } if run_command_id == "job-d02" && after_target_key.is_empty() => Some(*id),
            _ => None,
        })
        .expect("first expand MUST fetch durable page 1 even after pre-arrived live samples");

    let durable_target = |k: &str, name: &str, kind: &str, phase: &str| JobTargetRowState {
        target_key: k.into(),
        name: name.into(),
        media_kind: kind.into(),
        directory: false,
        watermark: ObservationWatermark::default(),
        phase: phase.into(),
        unit: "bytes".into(),
        completed: 0,
        total: Some(1000),
        total_kind: TotalKind::Exact,
        percent: None,
        rate_per_sec: None,
        eta_seconds: None,
        eta_basis: String::new(),
        waiting_reason: WaitingReason::None,
        bytes_retried: 0,
        sealed: false,
        projected: false,
        excluded: false,
        observation_stale: false,
        awaiting_durable_reconcile: false,
        failure_label: None,
        stage_meters: Vec::new(),
    };

    let loaded = store.receive(
        list_tid,
        ActivityReply::TargetsLoaded {
            run_command_id: "job-d02".into(),
            targets: vec![
                durable_target("t-a", "Alpha Video.mp4", "video", "download"),
                durable_target("t-b", "Beta Photo.jpg", "image", "download"),
                durable_target("t-c", "Gamma Queued.mp4", "video", "queued"),
            ],
            next_target_key: None,
            append: false,
        },
    );
    let targets = &loaded.view.jobs[0].targets;
    assert_eq!(
        targets.len(),
        3,
        "queued target C MUST appear alongside active A & B"
    );
    assert_eq!(targets["t-a"].name, "Alpha Video.mp4");
    assert_eq!(targets["t-a"].media_kind, "video");
    assert_eq!(targets["t-a"].rate_per_sec, Some(1000.0));
    assert_eq!(targets["t-b"].name, "Beta Photo.jpg");
    assert_eq!(targets["t-b"].media_kind, "image");
    assert_eq!(targets["t-b"].rate_per_sec, Some(2000.0));
    assert_eq!(targets["t-c"].name, "Gamma Queued.mp4");
    assert_eq!(targets["t-c"].phase, "queued");

    // Subsequent live frame with placeholder names MUST preserve durable display names & queued C!
    let next_live = store.dispatch_at(
        2000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key,
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 2,
                    stage_instance: 1,
                    observation_id: "obs-live".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                completed: 1500,
                total: Some(3000),
                total_kind: TotalKind::Exact,
                targets_known: 3,
                targets_done: 0,
                targets_final: true,
                last_sample_at_ms: 2000,
                ..JobProgressView::default()
            }),
            active_targets: vec![live_target("t-a", 2, 1500.0), live_target("t-b", 2, 2500.0)],
        }),
    );
    let t_after = &next_live.view.jobs[0].targets;
    assert_eq!(t_after.len(), 3);
    assert_eq!(t_after["t-a"].name, "Alpha Video.mp4");
    assert_eq!(t_after["t-a"].rate_per_sec, Some(1500.0));
    assert_eq!(t_after["t-b"].name, "Beta Photo.jpg");
    assert_eq!(t_after["t-b"].rate_per_sec, Some(2500.0));
    assert_eq!(t_after["t-c"].name, "Gamma Queued.mp4");

    // Collapse & re-expand loses nothing!
    let _ = store.send(ActivityIntent::SetJobExpanded {
        run_command_id: "job-d02".into(),
        expanded: false,
    });
    let re_expanded = store.send(ActivityIntent::SetJobExpanded {
        run_command_id: "job-d02".into(),
        expanded: true,
    });
    assert_eq!(re_expanded.view.jobs[0].targets.len(), 3);
}

#[test]
fn activity_active_run_inactive_unobserved_stays_visible_and_respects_server_can_pause_resume() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let key = JobObservationKey {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        run_command_id: "job-uuid-nonrestartable".into(),
    };

    // Load durable job reporting server-authoritative `can_pause = false, can_resume = false`.
    let load = store.send(ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        reset: true,
    });
    let load_tid = match &load.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected ListJobs"),
    };
    let loaded = store.receive(
        load_tid,
        ActivityReply::JobsLoaded {
            jobs: vec![JobRowState {
                run_command_id: "job-uuid-nonrestartable".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                workspace_id: "ws-1".into(),
                node_id: "node-1".into(),
                name: "Non-restartable Source".into(),
                provider_id: "provider-a".into(),
                origin: None,
                durable_revision: Some(1),
                progress: JobProgressView {
                    observation_status: ObservationLifecycleStatus::Live,
                    state: ObservedJobState::Running,
                    phase: "download".into(),
                    ..JobProgressView::default()
                },
                expanded: false,
                targets: BTreeMap::new(),
                next_target_cursor: None,
                has_more_targets: false,
                supports_pause: false,
                supports_resume: false,
                supports_cancel: true,
                supports_retry: false,
                server_can_pause: Some(false),
                server_can_resume: Some(false),
                error_id: None,
            }],
            next_cursor: None,
            append: false,
        },
    );
    assert!(!loaded.view.jobs[0].supports_pause);
    assert!(!loaded.view.jobs[0].supports_resume);

    // PauseJob MUST be rejected with zero effects!
    let pause_attempt = store.send(ActivityIntent::PauseJob {
        run_command_id: "job-uuid-nonrestartable".into(),
    });
    assert!(pause_attempt.step.effects.is_empty());

    // Live running frame MUST NEVER re-enable `supports_pause`!
    let _ = store.send(ActivityIntent::AcquireObservation {
        key: key.clone(),
        observer_id: "obs-1".into(),
    });
    let after_live = store.dispatch_at(
        1000,
        Input::Send(ActivityIntent::ReceiveProgressFrame {
            watch_generation: 1,
            key: key.clone(),
            progress: Box::new(JobProgressView {
                watermark: ObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 1,
                    stage_instance: 1,
                    observation_id: "obs-delegated".into(),
                },
                observation_status: ObservationLifecycleStatus::Live,
                state: ObservedJobState::Running,
                phase: "download".into(),
                last_sample_at_ms: 1000,
                ..JobProgressView::default()
            }),
            active_targets: Vec::new(),
        }),
    );
    assert!(!after_live.view.jobs[0].supports_pause);
    assert!(!after_live.view.jobs[0].supports_resume);

    // `InactiveUnobserved` while job is actively Running MUST NOT mark completed;
    // must keep active + stale visibility and trigger `ReadDurableJobState` reconciliation!
    let unobserved = store.dispatch_at(
        2000,
        Input::Send(ActivityIntent::StreamCompleted {
            watch_generation: 1,
            key: key.clone(),
            status: ObservationLifecycleStatus::InactiveUnobserved,
        }),
    );
    let row = &unobserved.view.jobs[0];
    assert_eq!(row.progress.state, ObservedJobState::Running);
    assert!(row.progress.observation_stale);
    assert!(
        unobserved.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: ActivityWork::ReadDurableJobState { key: k },
                ..
            } if k == &key
        )),
        "InactiveUnobserved on active run must trigger durable state reconciliation"
    );
}

#[test]
fn view_session_column_layout_switches_preserve_evicted_window_and_prev_cursor() {
    let dir_spec = preset_spec("native");
    let mut store = Store::new(ViewSession::new("s-col-layout-prev", "native", dir_spec));
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });

    let make_rows = |page_num: usize| -> Vec<ViewRow> {
        (0..VIEW_PAGE_SIZE as usize)
            .map(|i| {
                let idx = page_num * (VIEW_PAGE_SIZE as usize) + i;
                sample_row(&format!("dir-p{page_num}-{idx}"), None, None, false)
            })
            .collect()
    };

    // Load page 0 (initial), then pages 1, 2, 3 via ColumnRequestPage -> resident pages [1, 2, 3],
    // page 0 evicted (`window_start_index == 1`, `has_prev == true`)!
    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_tid = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected initial QueryPage"),
    };
    let _ = store.receive(
        init_tid,
        ViewReply::PageLoaded {
            generation: store.state().generation(),
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(make_rows(0), Some("cur-1"), None),
            total_rows: 256,
            anchor_row_id: None,
            directory_mount: None,
        },
    );

    for p in 1..=3usize {
        let req = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
        let (tid, col_gen) = req
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work:
                        ViewWork::LoadColumnPage {
                            column_generation, ..
                        },
                } => Some((*id, *column_generation)),
                _ => None,
            })
            .expect("expected LoadColumnPage Next");
        let _ = store.receive(
            tid,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                direction: Some(PageRequestDirection::Next),
                rows: make_rows(p),
                next_cursor: Some(format!("cur-{}", p + 1)),
                has_more: true,
                append: true,
            },
        );
    }

    let before_switch = store.state().view();
    let col0_before = &before_switch.column_navigator.as_ref().unwrap().columns[0];
    assert_eq!(col0_before.window_start_index, 1);
    assert!(col0_before.has_prev);
    assert_eq!(col0_before.resident_page_count, MAX_RESIDENT_PAGES);
    assert_eq!(col0_before.rows[0].row_id, "dir-p1-64");

    // Switch Column -> List -> Gallery -> Column: MUST preserve `window_start_index == 1` & `has_prev`!
    let list_tr = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::List,
    });
    assert!(list_tr.view.has_previous);
    assert_eq!(list_tr.view.rows[0].row_id, "dir-p1-64");

    let gallery_tr = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Gallery,
    });
    assert!(gallery_tr.view.has_previous);

    let back_col = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });
    let col0_after = &back_col.view.column_navigator.as_ref().unwrap().columns[0];
    assert_eq!(
        col0_after.window_start_index, 1,
        "switching Column -> List -> Gallery -> Column MUST NOT reset window_start_index"
    );
    assert!(
        col0_after.has_prev,
        "switching layouts MUST preserve has_prev for evicted page 0"
    );

    // Requesting prev page MUST reload evicted page 0 (`cursor: None`) cleanly!
    let prev_req = store.send(ViewIntent::ColumnRequestPrevPage { column_index: 0 });
    let (prev_tid, prev_gen, prev_cursor) = prev_req
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::LoadColumnPage {
                        column_generation,
                        direction: PageRequestDirection::Prev,
                        cursor,
                        ..
                    },
            } => Some((*id, *column_generation, cursor.clone())),
            _ => None,
        })
        .expect("ColumnRequestPrevPage MUST reload evicted page 0 after layout roundtrip");
    assert_eq!(prev_cursor, None, "page 0 checkpoint cursor must be None");

    let reloaded = store.receive(
        prev_tid,
        ViewReply::ColumnPageLoaded {
            column_index: 0,
            column_generation: prev_gen,
            direction: Some(PageRequestDirection::Prev),
            rows: make_rows(0),
            next_cursor: Some("cur-1".into()),
            has_more: true,
            append: false,
        },
    );
    let col0_reloaded = &reloaded.view.column_navigator.as_ref().unwrap().columns[0];
    assert_eq!(col0_reloaded.window_start_index, 0);
    assert!(!col0_reloaded.has_prev);
    assert_eq!(col0_reloaded.rows[0].row_id, "dir-p0-0");
    assert_eq!(
        col0_reloaded.rows.len(),
        MAX_RESIDENT_PAGES * (VIEW_PAGE_SIZE as usize)
    );
}

#[test]
fn view_session_column_concurrent_prev_and_next_never_creates_window_gap() {
    let make_rows = |page_num: usize| -> Vec<ViewRow> {
        (0..4usize)
            .map(|i| sample_row(&format!("p{page_num}-{i}"), None, None, false))
            .collect()
    };

    let build_at_pages_1_2_3 = || {
        let dir_spec = preset_spec("native");
        let mut store = Store::new(ViewSession::new("s-col-race", "native", dir_spec));
        let _ = store.send(ViewIntent::SetLayout {
            layout: ViewLayout::Column,
        });
        let init = store.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        });
        let init_tid = match &init.step.effects[0] {
            Effect::Run { id, .. } => *id,
            _ => panic!("expected initial QueryPage"),
        };
        let _ = store.receive(
            init_tid,
            ViewReply::PageLoaded {
                generation: store.state().generation(),
                direction: PageRequestDirection::Initial,
                read_version: read_ver(1),
                page: sample_page(make_rows(0), Some("c-1"), None),
                total_rows: 24,
                anchor_row_id: None,
                directory_mount: None,
            },
        );
        for p in 1..=3usize {
            let req = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
            let (tid, col_gen) = req
                .step
                .effects
                .iter()
                .find_map(|e| match e {
                    Effect::Run {
                        id,
                        work:
                            ViewWork::LoadColumnPage {
                                column_generation, ..
                            },
                    } => Some((*id, *column_generation)),
                    _ => None,
                })
                .unwrap();
            let _ = store.receive(
                tid,
                ViewReply::ColumnPageLoaded {
                    column_index: 0,
                    column_generation: col_gen,
                    direction: Some(PageRequestDirection::Next),
                    rows: make_rows(p),
                    next_cursor: Some(format!("c-{}", p + 1)),
                    has_more: true,
                    append: true,
                },
            );
        }
        store
    };

    // Case A: resident pages [1, 2, 3]. Fire concurrent Prev (page 0) + Next (page 4).
    // Next arrives FIRST -> [2, 3, 4]. Late Prev (page 0) MUST be discarded (NEVER creating [0, 2, 3] gap!).
    {
        let mut store = build_at_pages_1_2_3();
        let prev_tr = store.send(ViewIntent::ColumnRequestPrevPage { column_index: 0 });
        let (prev_tid, col_gen) = prev_tr
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work:
                        ViewWork::LoadColumnPage {
                            column_generation, ..
                        },
                } => Some((*id, *column_generation)),
                _ => None,
            })
            .unwrap();
        let next_tr = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
        let next_tid = next_tr
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work: ViewWork::LoadColumnPage { .. },
                } => Some(*id),
                _ => None,
            })
            .unwrap();

        let _ = store.receive(
            next_tid,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                direction: Some(PageRequestDirection::Next),
                rows: make_rows(4),
                next_cursor: Some("c-5".into()),
                has_more: true,
                append: true,
            },
        );
        let after_stale_prev = store.receive(
            prev_tid,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                direction: Some(PageRequestDirection::Prev),
                rows: make_rows(0),
                next_cursor: Some("c-1".into()),
                has_more: true,
                append: false,
            },
        );
        let col = &after_stale_prev
            .view
            .column_navigator
            .as_ref()
            .unwrap()
            .columns[0];
        assert_eq!(col.window_start_index, 2);
        let first_ids: Vec<&str> = col
            .rows
            .iter()
            .step_by(4)
            .map(|r| r.row_id.as_str())
            .collect();
        assert_eq!(
            first_ids,
            vec!["p2-0", "p3-0", "p4-0"],
            "stale Prev reply MUST be discarded so window stays strictly contiguous [2, 3, 4]"
        );
        assert_eq!(col.prev_cursor.as_deref(), Some("c-1"));
    }

    // Case B: resident pages [1, 2, 3]. Fire concurrent Prev (page 0) + Next (page 4).
    // Prev arrives FIRST -> [0, 1, 2]. Late Next (page 4) MUST be discarded (NEVER creating [1, 2, 4] gap!).
    {
        let mut store = build_at_pages_1_2_3();
        let prev_tr = store.send(ViewIntent::ColumnRequestPrevPage { column_index: 0 });
        let (prev_tid, col_gen) = prev_tr
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work:
                        ViewWork::LoadColumnPage {
                            column_generation, ..
                        },
                } => Some((*id, *column_generation)),
                _ => None,
            })
            .unwrap();
        let next_tr = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
        let next_tid = next_tr
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work: ViewWork::LoadColumnPage { .. },
                } => Some(*id),
                _ => None,
            })
            .unwrap();

        let _ = store.receive(
            prev_tid,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                direction: Some(PageRequestDirection::Prev),
                rows: make_rows(0),
                next_cursor: Some("c-1".into()),
                has_more: true,
                append: false,
            },
        );
        let after_stale_next = store.receive(
            next_tid,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col_gen,
                direction: Some(PageRequestDirection::Next),
                rows: make_rows(4),
                next_cursor: Some("c-5".into()),
                has_more: true,
                append: true,
            },
        );
        let col = &after_stale_next
            .view
            .column_navigator
            .as_ref()
            .unwrap()
            .columns[0];
        assert_eq!(col.window_start_index, 0);
        let first_ids: Vec<&str> = col
            .rows
            .iter()
            .step_by(4)
            .map(|r| r.row_id.as_str())
            .collect();
        assert_eq!(
            first_ids,
            vec!["p0-0", "p1-0", "p2-0"],
            "stale Next reply MUST be discarded so window stays strictly contiguous [0, 1, 2]"
        );
        assert_eq!(col.cursor.as_deref(), Some("c-3"));
    }
}

#[test]
fn view_session_exit_search_never_resurrects_completed_column_pending_tasks() {
    let dir_spec = preset_spec("native");
    let mut store = Store::new(ViewSession::new("s-col-search-wedge", "native", dir_spec));
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });
    let init = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let init_tid = match &init.step.effects[0] {
        Effect::Run { id, .. } => *id,
        _ => panic!("expected initial QueryPage"),
    };
    let _ = store.receive(
        init_tid,
        ViewReply::PageLoaded {
            generation: store.state().generation(),
            direction: PageRequestDirection::Initial,
            read_version: read_ver(1),
            page: sample_page(
                vec![sample_row("r0", None, None, false)],
                Some("cur-1"),
                None,
            ),
            total_rows: 128,
            anchor_row_id: None,
            directory_mount: None,
        },
    );

    // Start a column page load (in-flight `pending_task`).
    let req = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
    let (in_flight_tid, in_flight_gen) = req
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::LoadColumnPage {
                        column_generation, ..
                    },
            } => Some((*id, *column_generation)),
            _ => None,
        })
        .expect("expected LoadColumnPage");

    // Enter search while column load is in flight -> cancels & clears pending_task!
    let enter = store.send(ViewIntent::UpdateSearchText {
        text: "query".into(),
    });
    assert!(
        enter
            .step
            .effects
            .iter()
            .any(|e| matches!(e, Effect::Cancel { id } if *id == in_flight_tid)),
        "entering search must cancel in-flight pre-search column page load"
    );

    // Even if the late column reply arrives during search, it is safely ignored.
    let _ = store.receive(
        in_flight_tid,
        ViewReply::ColumnPageLoaded {
            column_index: 0,
            column_generation: in_flight_gen,
            direction: Some(PageRequestDirection::Next),
            rows: vec![sample_row("stale-late", None, None, false)],
            next_cursor: Some("cur-2".into()),
            has_more: true,
            append: true,
        },
    );

    // Exit search -> restores clean idle column with NO resurrected pending_task!
    let exit = store.send(ViewIntent::ExitSearch);
    let reload_tid = exit
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ViewWork::QueryPage { .. },
            } => Some(*id),
            _ => None,
        })
        .unwrap();
    let _ = store.receive(
        reload_tid,
        ViewReply::PageLoaded {
            generation: store.state().generation(),
            direction: PageRequestDirection::Initial,
            read_version: read_ver(2),
            page: sample_page(
                vec![sample_row("r0", None, None, false)],
                Some("cur-1"),
                None,
            ),
            total_rows: 128,
            anchor_row_id: None,
            directory_mount: None,
        },
    );

    // Subsequent `ColumnRequestPage` MUST dispatch cleanly (NOT permanently wedged)!
    let after_exit_req = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
    assert!(
        after_exit_req.step.effects.iter().any(|e| matches!(
            e,
            Effect::Run {
                work: ViewWork::LoadColumnPage {
                    column_index: 0,
                    direction: PageRequestDirection::Next,
                    ..
                },
                ..
            }
        )),
        "ColumnRequestPage after exiting search MUST dispatch cleanly without wedged pending_task"
    );
}

#[test]
fn activity_preserves_readable_name_and_reapplies_filters_on_live_updates() {
    let mut store = Store::new(ActivitySession::new("node-1", "ws-1"));
    let _ = store.send(ActivityIntent::SetManagementCapabilities {
        can_control_jobs: true,
    });

    // 1. Load running capture job under status_filter = Some("running").
    let load = store.send(ActivityIntent::LoadJobs {
        status_filter: Some("running".into()),
        provider_filter: None,
        origin_filter: None,
        reset: true,
    });
    let list_tid = load
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActivityWork::ListJobs { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected ListJobs work");
    let running_cap = JobRowState {
        run_command_id: "cmd-cap-1".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        workspace_id: "ws-1".into(),
        node_id: "node-1".into(),
        name: "Captured Gallery Vol. 1".into(),
        provider_id: "trove.browser".into(),
        origin: Some("capture".into()),
        durable_revision: Some(1),
        progress: JobProgressView {
            state: ObservedJobState::Running,
            ..Default::default()
        },
        expanded: false,
        targets: BTreeMap::new(),
        next_target_cursor: None,
        has_more_targets: false,
        supports_pause: true,
        supports_resume: false,
        supports_cancel: true,
        supports_retry: false,
        server_can_pause: Some(true),
        server_can_resume: Some(false),
        error_id: None,
    };
    let loaded = store.receive(
        list_tid,
        ActivityReply::JobsLoaded {
            jobs: vec![running_cap.clone()],
            next_cursor: None,
            append: false,
        },
    );
    assert_eq!(loaded.view.jobs.len(), 1);
    assert_eq!(loaded.view.jobs[0].name, "Captured Gallery Vol. 1");

    // 2. Cancelling returns a receipt with fallback name -> job leaves "running" filter, AND
    //    clearing filters proves the readable title & origin were preserved!
    let cancel_out = store.send(ActivityIntent::CancelJob {
        run_command_id: "cmd-cap-1".into(),
    });
    let cancel_tid = cancel_out
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActivityWork::CancelJob { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected CancelJob work");
    let mut fallback_cancelled = running_cap.clone();
    fallback_cancelled.name = "trove.browser (cmd-cap-1)".into();
    fallback_cancelled.origin = None;
    fallback_cancelled.progress.state = ObservedJobState::Cancelled;
    let after_cancel = store.receive(
        cancel_tid,
        ActivityReply::JobControlApplied {
            job: Box::new(fallback_cancelled),
        },
    );
    assert!(
        after_cancel.view.jobs.is_empty(),
        "cancelled job must be excluded from active 'running' filter view"
    );

    // Clear filters -> cached row is visible again with its readable title & origin preserved!
    let unfiltered = store.send(ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        reset: true,
    });
    assert_eq!(unfiltered.view.jobs.len(), 1);
    assert_eq!(unfiltered.view.jobs[0].name, "Captured Gallery Vol. 1");
    assert_eq!(unfiltered.view.jobs[0].origin.as_deref(), Some("capture"));

    // 3. Under origin_filter = Some("capture"), DurableJobLoaded for a subscription must NOT leak
    //    into the filtered view.
    let cap_load = store.send(ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: Some("capture".into()),
        reset: true,
    });
    let focus_out = store.send(ActivityIntent::FocusOrLoadJob {
        run_command_id: "cmd-sub-99".into(),
    });
    let read_tid = focus_out
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: ActivityWork::ReadDurableJobState { .. },
            } => Some(*id),
            _ => None,
        })
        .expect("expected ReadDurableJobState");
    let mut sub_row = running_cap;
    sub_row.run_command_id = "cmd-sub-99".into();
    sub_row.name = "Creator Alpha Studio".into();
    sub_row.provider_id = "trove.alpha".into();
    sub_row.origin = Some("subscription".into());
    sub_row.progress.state = ObservedJobState::Succeeded;
    let after_sub_loaded = store.receive(
        read_tid,
        ActivityReply::DurableJobLoaded {
            key: JobObservationKey {
                node_id: "node-1".into(),
                workspace_id: "ws-1".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                run_command_id: "cmd-sub-99".into(),
            },
            job: Box::new(sub_row),
        },
    );
    let _ = cap_load;
    assert!(
        after_sub_loaded
            .view
            .jobs
            .iter()
            .all(|j| j.run_command_id != "cmd-sub-99"),
        "subscription row loaded via DurableJobLoaded must not leak into capture-filtered view"
    );
}

#[test]
fn view_session_directory_list_can_retry_after_column_selection_invalidates_next() {
    use PageRequestDirection::{Initial, Next};
    for failed in [false, true] {
        let mut store = Store::new(ViewSession::new("switch", "native", preset_spec("native")));
        let _ = store.send(ViewIntent::SetLayout {
            layout: ViewLayout::List,
        });
        let init = store.send(ViewIntent::RequestPage { direction: Initial });
        let Effect::Run { id, .. } = &init.step.effects[0] else {
            panic!()
        };
        let generation = init.view.generation;
        let loaded = |direction, name: &str, cursor: Option<&str>| ViewReply::PageLoaded {
            generation,
            direction,
            read_version: read_ver(1),
            page: sample_page(vec![sample_row(name, None, None, false)], cursor, None),
            total_rows: 2,
            anchor_row_id: None,
            directory_mount: None,
        };
        let _ = store.receive(*id, loaded(Initial, "file", Some("more")));
        let next = store.send(ViewIntent::RequestPage { direction: Next });
        let Effect::Run { id, .. } = &next.step.effects[0] else {
            panic!()
        };
        let _ = store.send(ViewIntent::SetLayout {
            layout: ViewLayout::Column,
        });
        let selected = store.send(ViewIntent::ColumnSelectEntry {
            column_index: 0,
            row_id: "file".into(),
        });
        assert!(selected.view.generation > generation);
        let reply = if failed {
            ViewReply::Failed {
                generation,
                direction: Some(Next),
                error: UiError::version_changed("old"),
            }
        } else {
            loaded(Next, "late", None)
        };
        assert_eq!(store.receive(*id, reply).view, selected.view);
        let _ = store.send(ViewIntent::SetLayout {
            layout: ViewLayout::List,
        });
        let retry = store.send(ViewIntent::RequestPage { direction: Next });
        assert!(matches!(retry.step.effects.as_slice(), [Effect::Run {
            work: ViewWork::QueryPage { direction: Next, cursor: Some(cursor), generation, .. }, ..
        }] if cursor == "more" && *generation == selected.view.generation));
    }
}

#[test]
fn view_session_works_column_continues_first_page_with_the_list_cursor() {
    use PageRequestDirection::{Initial, Next};
    let mut store = Store::new(ViewSession::new(
        "works",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let init = store.send(ViewIntent::RequestPage { direction: Initial });
    let Effect::Run { id, .. } = &init.step.effects[0] else {
        panic!()
    };
    let rows = (0..VIEW_PAGE_SIZE)
        .map(|i| {
            let name = format!("w{i}");
            sample_row(&name, Some(&name), None, false)
        })
        .collect();
    let _ = store.receive(
        *id,
        ViewReply::PageLoaded {
            generation: init.view.generation,
            direction: Initial,
            read_version: read_ver(1),
            page: sample_page(rows, Some("works-more"), None),
            total_rows: u64::from(VIEW_PAGE_SIZE) + 1,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });
    let next = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
    assert!(matches!(next.step.effects.as_slice(), [Effect::Run {
        work: ViewWork::QueryPage {
            direction: Next, cursor: Some(c), expected_read_version: Some(v), ..
        }, ..
    }] if c == "works-more" && v == &read_ver(1)));
    let selected = store.send(ViewIntent::ColumnSelectEntry {
        column_index: 0,
        row_id: "w0".into(),
    });
    assert_eq!(selected.view.generation, init.view.generation);
    assert_eq!(
        selected
            .view
            .column_navigator
            .unwrap()
            .inspector_file
            .unwrap()
            .row_id,
        "w0"
    );
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::List,
    });
    assert!(
        store
            .send(ViewIntent::RequestPage { direction: Next })
            .step
            .effects
            .is_empty()
    );
}

#[test]
fn view_session_opposite_page_reply_cannot_cross_an_evicted_boundary() {
    use PageRequestDirection::{Initial, Next, Prev};
    for next_first in [true, false] {
        let mut store = Store::new(ViewSession::new(
            "race",
            "recent_imports",
            preset_spec("recent_imports"),
        ));
        let loaded = |direction, n: usize| {
            let name = format!("p{n}");
            ViewReply::PageLoaded {
                generation: 2,
                direction,
                read_version: read_ver(1),
                page: sample_page(
                    vec![sample_row(&name, Some(&name), None, false)],
                    Some(&format!("after-{n}")),
                    Some(&format!("before-{n}")),
                ),
                total_rows: 6,
                anchor_row_id: None,
                directory_mount: None,
            }
        };
        for (dir, n) in [(Initial, 2), (Next, 3), (Next, 4)] {
            let req = store.send(ViewIntent::RequestPage {
                direction: dir.clone(),
            });
            let Effect::Run { id, .. } = &req.step.effects[0] else {
                panic!()
            };
            let _ = store.receive(*id, loaded(dir, n));
        }
        let prev = store.send(ViewIntent::RequestPage { direction: Prev });
        let next = store.send(ViewIntent::RequestPage { direction: Next });
        let [Effect::Run { id: p, .. }] = prev.step.effects.as_slice() else {
            panic!()
        };
        let [Effect::Run { id: n, .. }] = next.step.effects.as_slice() else {
            panic!()
        };
        let (first, late, expected, retry, cursor) = if next_first {
            (
                store.receive(*n, loaded(Next, 5)),
                store.receive(*p, loaded(Prev, 1)),
                ["p3", "p4", "p5"],
                Prev,
                "before-3",
            )
        } else {
            (
                store.receive(*p, loaded(Prev, 1)),
                store.receive(*n, loaded(Next, 5)),
                ["p1", "p2", "p3"],
                Next,
                "after-3",
            )
        };
        assert_eq!(
            first
                .view
                .rows
                .iter()
                .map(|r| r.row_id.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(late.view, first.view);
        assert!(late.step.facts.is_empty());
        let req = store.send(ViewIntent::RequestPage { direction: retry });
        assert!(matches!(req.step.effects.as_slice(), [Effect::Run {
            work: ViewWork::QueryPage { cursor: Some(c), .. }, ..
        }] if c == cursor));
    }
}

#[test]
fn view_session_prev_recovers_deleted_edge_and_bounds_repeated_version_changes() {
    use PageRequestDirection::{Initial, Next, Prev, Relocate};
    let mut store = Store::new(ViewSession::new(
        "prev",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let init = store.send(ViewIntent::RequestPage { direction: Initial });
    let Effect::Run { id, .. } = &init.step.effects[0] else {
        panic!()
    };
    let row = |id: &str| sample_row(id, Some(id), None, false);
    let loaded = store.receive(
        *id,
        ViewReply::PageLoaded {
            generation: init.view.generation,
            direction: Initial,
            read_version: read_ver(1),
            page: sample_page(vec![row("b"), row("c")], Some("next"), Some("prev")),
            total_rows: 6,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    let _ = store.send(ViewIntent::ExternalChangeObserved {
        new_version: read_ver(2),
    });
    let next = store.send(ViewIntent::RequestPage { direction: Next });
    let Effect::Run { id: next_id, .. } = &next.step.effects[0] else {
        panic!()
    };
    let prev = store.send(ViewIntent::RequestPage { direction: Prev });
    let Effect::Run { id, .. } = &prev.step.effects[0] else {
        panic!()
    };
    let failed = |generation, direction| ViewReply::Failed {
        generation,
        direction: Some(direction),
        error: UiError::version_changed("changed"),
    };
    let retry = store.receive(*id, failed(loaded.view.generation, Prev));
    assert!(
        retry
            .step
            .effects
            .contains(&Effect::Cancel { id: *next_id })
    );
    assert_eq!(retry.view.phase, ViewPhase::Ready);
    assert_eq!(
        store
            .receive(*next_id, failed(loaded.view.generation, Next))
            .step
            .admission,
        Admission::Stale
    );
    let (id, direction) = retry
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    ViewWork::QueryPage {
                        direction: dir @ Relocate { anchor },
                        cursor: None,
                        expected_read_version: None,
                        ..
                    },
            } => {
                assert_eq!(anchor.row_id, "b");
                assert_eq!(anchor.last_known_keys.as_ref(), Some(&row("b").sort_keys));
                Some((*id, dir.clone()))
            }
            _ => None,
        })
        .unwrap();
    let neighbor = store.receive(
        id,
        ViewReply::PageLoaded {
            generation: retry.view.generation,
            direction,
            read_version: read_ver(2),
            page: sample_page(vec![row("c"), row("d")], Some("next2"), Some("prev2")),
            total_rows: 5,
            anchor_row_id: Some("c".into()),
            directory_mount: None,
        },
    );
    assert_eq!(neighbor.view.rows, loaded.view.rows);
    assert_eq!(neighbor.view.read_version, Some(read_ver(1)));
    let [
        Effect::Run {
            id,
            work:
                ViewWork::QueryPage {
                    direction: Prev,
                    expected_read_version: Some(version),
                    cursor: Some(cursor),
                    ..
                },
        },
    ] = neighbor.step.effects.as_slice()
    else {
        panic!()
    };
    assert_eq!(version, &read_ver(2));
    assert_eq!(cursor, "prev2");
    let done = store.receive(
        *id,
        ViewReply::PageLoaded {
            generation: retry.view.generation,
            direction: Prev,
            read_version: read_ver(2),
            page: sample_page(vec![row("a")], Some("to-c"), None),
            total_rows: 5,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    assert_eq!(
        done.view
            .rows
            .iter()
            .map(|r| r.row_id.as_str())
            .collect::<Vec<_>>(),
        ["a", "c", "d"]
    );
    assert_eq!(done.view.phase, ViewPhase::Ready);
    let mut step = store.send(ViewIntent::RequestPage { direction: Next });
    for _ in 0..4 {
        let [
            Effect::Run {
                id,
                work: ViewWork::QueryPage { direction, .. },
            },
        ] = step.step.effects.as_slice()
        else {
            panic!()
        };
        assert_eq!(step.view.phase, ViewPhase::Ready);
        step = store.receive(*id, failed(step.view.generation, direction.clone()));
    }
    assert!(step.step.effects.is_empty());
    assert_eq!(step.view.phase, ViewPhase::Stale);
    assert_eq!(step.view.refresh_notice, done.view.refresh_notice);
    assert!(
        store
            .send(ViewIntent::RequestPage { direction: Next })
            .step
            .effects
            .is_empty()
    );
}

fn initial_view_page(generation: u64, head: u64) -> ViewReply {
    ViewReply::PageLoaded {
        generation,
        direction: PageRequestDirection::Initial,
        read_version: read_ver(head),
        page: sample_page(vec![sample_row("first", None, None, false)], None, None),
        total_rows: 1,
        anchor_row_id: None,
        directory_mount: None,
    }
}

#[test]
fn view_session_watch_waits_for_first_page_and_ignores_old_heartbeats() {
    for head in [4, 5, 6] {
        let mut store = Store::new(ViewSession::new(
            "watch",
            "recent_imports",
            preset_spec("recent_imports"),
        ));
        let open = store.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        });
        let [Effect::Run { id, .. }] = open.step.effects.as_slice() else {
            panic!()
        };
        for new_version in [read_ver(3), read_ver(5), read_ver(5), read_ver(4)] {
            let watch = store.send(ViewIntent::ExternalChangeObserved { new_version });
            assert_eq!(watch.view, open.view);
            assert!(watch.step.effects.is_empty());
        }
        let ready = store.receive(*id, initial_view_page(open.view.generation, head));
        assert_eq!(ready.view.phase, ViewPhase::Ready);
        assert_eq!(
            ready.view.refresh_notice,
            (head < 5).then(|| RefreshNotice::NewItemsAvailable {
                version: read_ver(5)
            })
        );
        for new_version in [read_ver(head), read_ver(5), read_ver(3)] {
            assert_eq!(
                store
                    .send(ViewIntent::ExternalChangeObserved { new_version })
                    .view,
                ready.view
            );
        }
    }
}

#[test]
fn view_session_watch_preserves_definition_notice_and_pending_epoch_change() {
    let mut store = Store::new(ViewSession::new(
        "watch",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let open = store.send(ViewIntent::ApplyRefresh);
    let [Effect::Run { id, .. }] = open.step.effects.as_slice() else {
        panic!()
    };
    let ready = store.receive(*id, initial_view_page(open.view.generation, 7));
    let changed = store.send(ViewIntent::ExternalChangeObserved {
        new_version: read_ver(8),
    });
    assert_eq!(changed.view.revision, ready.view.revision + 1);
    assert_eq!(
        changed.view.refresh_notice,
        Some(RefreshNotice::NewItemsAvailable {
            version: read_ver(8)
        })
    );
    assert_eq!(
        store
            .send(ViewIntent::ExternalChangeObserved {
                new_version: read_ver(8)
            })
            .view,
        changed.view
    );

    // Refresh can race the watch and return a page from before the change.
    for head in [7, 8] {
        let refresh = store.send(ViewIntent::ApplyRefresh);
        let [Effect::Run { id, .. }] = refresh.step.effects.as_slice() else {
            panic!()
        };
        let loaded = store.receive(*id, initial_view_page(refresh.view.generation, head));
        assert_eq!(loaded.view.refresh_notice.is_some(), head == 7);
    }

    let reload = store.send(ViewIntent::DefinitionRefreshed {
        view_id: "recent_imports".into(),
        spec: Box::new(preset_spec("recent_imports")),
        rerandomized_scope: None,
    });
    let [Effect::Run { id, .. }] = reload.step.effects.as_slice() else {
        panic!()
    };
    assert!(matches!(
        reload.view.refresh_notice,
        Some(RefreshNotice::DefinitionUpdated { .. })
    ));
    let version = ItemReadVersion {
        epoch: "epoch-2".into(),
        change_head: 0,
    };
    let watch = store.send(ViewIntent::ExternalChangeObserved {
        new_version: version.clone(),
    });
    assert_eq!(watch.view, reload.view);
    let loaded = store.receive(*id, initial_view_page(reload.view.generation, 9));
    assert_eq!(
        loaded.view.refresh_notice,
        Some(RefreshNotice::NewItemsAvailable { version })
    );
}

#[test]
fn view_session_failed_refresh_restores_only_uncovered_watch_notice() {
    let mut store = Store::new(ViewSession::new(
        "watch",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let open = store.send(ViewIntent::ApplyRefresh);
    let [Effect::Run { id, .. }] = open.step.effects.as_slice() else {
        panic!()
    };
    let loaded = store.receive(*id, initial_view_page(open.view.generation, 7));
    assert!(loaded.view.refresh_notice.is_none());
    let changed = store.send(ViewIntent::ExternalChangeObserved {
        new_version: read_ver(8),
    });
    let notice = Some(RefreshNotice::NewItemsAvailable {
        version: read_ver(8),
    });
    assert_eq!(changed.view.refresh_notice, notice);

    // Once a retry has loaded version 8, another failure must not revive the notice.
    for (head, expected) in [(7, notice), (8, None)] {
        let refresh = store.send(ViewIntent::ApplyRefresh);
        let [Effect::Run { id, .. }] = refresh.step.effects.as_slice() else {
            panic!()
        };
        assert!(refresh.view.refresh_notice.is_none());
        let failed = store.receive(
            *id,
            ViewReply::Failed {
                generation: refresh.view.generation,
                direction: Some(PageRequestDirection::Initial),
                error: UiError::new(UiErrorCode::DeadlineExceeded, "refresh timed out"),
            },
        );
        assert_eq!(failed.view.read_version, Some(read_ver(head)));
        assert_eq!(failed.view.refresh_notice, expected);
        assert!(failed.step.effects.is_empty());
        for new_version in [read_ver(8), read_ver(7)] {
            let heartbeat = store.send(ViewIntent::ExternalChangeObserved { new_version });
            assert_eq!(heartbeat.view, failed.view);
            assert!(heartbeat.step.effects.is_empty());
        }

        let retry = store.send(ViewIntent::ApplyRefresh);
        let [Effect::Run { id, .. }] = retry.step.effects.as_slice() else {
            panic!()
        };
        let ready = store.receive(*id, initial_view_page(retry.view.generation, 8));
        assert_eq!(ready.view.phase, ViewPhase::Ready);
        assert!(ready.view.refresh_notice.is_none());
    }
}

#[test]
fn view_session_directory_deadline_allows_retry_without_restarting_first_page() {
    let error = UiError::new(UiErrorCode::DeadlineExceeded, "directory read timed out");
    assert_directory_retry(error.clone(), ViewPhase::Error { error });
}

#[test]
fn view_session_disconnected_directory_retries_empty_first_page_once() {
    assert_directory_retry(
        UiError::new(UiErrorCode::Unavailable, "directory disconnected"),
        ViewPhase::Disconnected,
    );
}

fn assert_directory_retry(error: UiError, phase: ViewPhase) {
    let mut store = Store::new(ViewSession::new("retry", "native", preset_spec("native")));
    let open = store.send(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    });
    let [Effect::Run { id, .. }] = open.step.effects.as_slice() else {
        panic!()
    };
    let failed = store.receive(
        *id,
        ViewReply::Failed {
            generation: open.view.generation,
            direction: Some(PageRequestDirection::Initial),
            error,
        },
    );
    assert_eq!(failed.view.phase, phase);
    assert!(failed.view.rows.is_empty());
    assert!(failed.view.last_refresh_error.is_some_and(|e| e.retryable));
    assert!(failed.step.effects.is_empty());

    let retry = store.send(ViewIntent::ApplyRefresh);
    let [
        Effect::Run {
            id: fresh,
            work:
                ViewWork::QueryPage {
                    direction: PageRequestDirection::Initial,
                    cursor: None,
                    ..
                },
        },
    ] = retry.step.effects.as_slice()
    else {
        panic!()
    };
    assert!(retry.view.generation > open.view.generation);
    let duplicate = store.send(ViewIntent::ApplyRefresh);
    assert!(duplicate.step.effects.is_empty());
    assert_eq!(duplicate.view, retry.view);
    assert_eq!(
        store
            .receive(*id, initial_view_page(open.view.generation, 1))
            .view,
        retry.view
    );
    let ready = store.receive(*fresh, initial_view_page(retry.view.generation, 2));
    assert_eq!(ready.view.phase, ViewPhase::Ready);
    assert!(ready.view.last_refresh_error.is_none());
    assert_eq!(ready.view.rows[0].row_id, "first");

    let refresh = store.send(ViewIntent::ApplyRefresh);
    let newer = store.send(ViewIntent::ApplyRefresh);
    assert!(newer.view.generation > refresh.view.generation);
}

#[test]
fn view_session_directory_initial_reopens_after_import_and_bounds_retries() {
    use PageRequestDirection::Initial;
    let mut store = Store::new(ViewSession::new(
        "open",
        "imported-file",
        preset_spec("imported_file"),
    ));
    let failed = |generation, error| ViewReply::Failed {
        generation,
        direction: Some(Initial),
        error,
    };
    let mut step = store.send(ViewIntent::RequestPage { direction: Initial });
    for attempt in 0..=3 {
        let [
            Effect::Run {
                id,
                work:
                    ViewWork::QueryPage {
                        generation,
                        direction: Initial,
                        cursor: None,
                        ..
                    },
            },
        ] = step.step.effects.as_slice()
        else {
            panic!("expected fresh directory open {attempt}");
        };
        assert_eq!(step.view.phase, ViewPhase::Loading);
        step = store.receive(*id, failed(*generation, UiError::version_changed("import")));
    }
    assert!(step.step.effects.is_empty());
    assert_eq!(step.view.phase, ViewPhase::Stale);
    assert_eq!(
        step.view.refresh_notice,
        Some(RefreshNotice::CursorInvalidated)
    );

    for error in [
        None,
        Some(UiError::not_found("gone")),
        Some(UiError::permission_denied("revoked")),
    ] {
        let open = store.send(ViewIntent::ApplyRefresh);
        let [Effect::Run { id, .. }] = open.step.effects.as_slice() else {
            panic!()
        };
        let retry = store.receive(
            *id,
            failed(open.view.generation, UiError::version_changed("import")),
        );
        let [Effect::Run { id: fresh, .. }] = retry.step.effects.as_slice() else {
            panic!()
        };
        assert!(retry.view.generation > open.view.generation);
        assert_eq!(
            store
                .receive(
                    *id,
                    failed(open.view.generation, UiError::not_found("late"))
                )
                .view,
            retry.view
        );
        let generation = retry.view.generation;
        let (reply, expected) = match error {
            None => (
                ViewReply::PageLoaded {
                    generation,
                    direction: Initial,
                    read_version: read_ver(7),
                    page: sample_page(vec![sample_row("local", None, None, true)], None, None),
                    total_rows: 1,
                    anchor_row_id: None,
                    directory_mount: None,
                },
                ViewPhase::Ready,
            ),
            Some(error) => {
                let phase = if error.code == UiErrorCode::PermissionDenied {
                    ViewPhase::PermissionDenied
                } else {
                    ViewPhase::Error {
                        error: error.clone(),
                    }
                };
                (failed(generation, error), phase)
            }
        };
        let done = store.receive(*fresh, reply);
        assert_eq!(done.view.phase, expected);
        assert!(done.step.effects.is_empty());
        if expected == ViewPhase::PermissionDenied {
            assert!(done.view.rows.is_empty());
            assert!(done.view.read_version.is_none());
        }
    }
}

#[test]
fn view_session_directory_column_recovery_rejects_late_rows_and_purges_on_denial() {
    use PageRequestDirection::{Initial, Next};
    let mut store = Store::new(ViewSession::new("column", "native", preset_spec("native")));
    let open = store.send(ViewIntent::RequestPage { direction: Initial });
    let [Effect::Run { id, .. }] = open.step.effects.as_slice() else {
        panic!()
    };
    let _ = store.receive(
        *id,
        ViewReply::PageLoaded {
            generation: open.view.generation,
            direction: Initial,
            read_version: read_ver(1),
            page: sample_page(
                vec![sample_row("visible", None, None, false)],
                Some("old"),
                None,
            ),
            total_rows: 2,
            anchor_row_id: None,
            directory_mount: None,
        },
    );
    let next = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
    let [Effect::Run { id, .. }] = next.step.effects.as_slice() else {
        panic!()
    };
    let column_generation = next.view.column_navigator.unwrap().columns[0].generation;
    let retry = store.receive(
        *id,
        ViewReply::ColumnFailed {
            column_index: 0,
            column_generation,
            error: UiError::version_changed("import"),
        },
    );
    let [Effect::Run { id: fresh, .. }] = retry.step.effects.as_slice() else {
        panic!()
    };
    let late = store.receive(
        *id,
        ViewReply::ColumnPageLoaded {
            column_index: 0,
            column_generation,
            direction: Some(Next),
            append: true,
            rows: vec![sample_row("late", None, None, false)],
            next_cursor: None,
            has_more: false,
        },
    );
    assert_eq!(late.view, retry.view);
    assert_eq!(late.view.rows.len(), 1);
    let denied = store.receive(
        *fresh,
        ViewReply::Failed {
            generation: retry.view.generation,
            direction: Some(Initial),
            error: UiError::permission_denied("revoked"),
        },
    );
    assert_eq!(denied.view.phase, ViewPhase::PermissionDenied);
    assert!(denied.view.rows.is_empty());
    assert!(denied.view.column_navigator.unwrap().columns.is_empty());
    assert!(denied.step.effects.is_empty());
}

mod directory_reopen {
    use super::*;
    use trove_core::library::{
        ItemSpaceKey,
        views::{DirectoryKey, ViewGeneration, ViewRef},
    };

    fn key(node: &str) -> DirectoryKey {
        DirectoryKey {
            library: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "directory".into(),
            },
            view: "native".into(),
            node: node.into(),
            groups: vec![],
        }
    }

    fn folder(id: &str) -> ViewRow {
        let mut row = sample_row(id, None, None, true);
        row.binding.as_mut().unwrap().directory_key = Some(key(id));
        row
    }

    // Model a forward-only mount. Page zero has no cursor, even when reached via Prev.
    fn read(work: &ViewWork, head: u64, parents: &[ViewRow]) -> ViewReply {
        let (dir, cursor, limit, mount) = match work {
            ViewWork::QueryPage {
                directory_key,
                cursor,
                limit,
                directory_mount,
                ..
            }
            | ViewWork::LoadColumnPage {
                directory_key,
                cursor,
                limit,
                directory_mount,
                ..
            } => (directory_key, cursor, *limit as usize, directory_mount),
            _ => panic!("expected a directory read"),
        };
        if !matches!(
            work,
            ViewWork::QueryPage {
                direction: PageRequestDirection::Initial | PageRequestDirection::Relocate { .. },
                ..
            }
        ) {
            assert_eq!(mount.as_ref().unwrap().generation.change_head, head);
        }
        let child = [sample_row("child", None, None, false)];
        let rows = if dir.as_ref().is_none_or(|k| k.node == "root") {
            parents
        } else {
            &child
        };
        let start = cursor.as_ref().map_or(0, |c| {
            c.strip_prefix(&format!("{head}/"))
                .unwrap()
                .parse::<usize>()
                .unwrap()
        });
        let end = (start + limit).min(rows.len());
        let next = (end < rows.len()).then(|| format!("{head}/{end}"));
        let page = sample_page(rows[start..end].to_vec(), next.as_deref(), None);
        match work {
            ViewWork::QueryPage {
                generation,
                direction,
                ..
            } => ViewReply::PageLoaded {
                generation: *generation,
                direction: direction.clone(),
                read_version: read_ver(head),
                page,
                total_rows: rows.len() as u64,
                anchor_row_id: None,
                directory_mount: Some(Box::new(DirectoryMountContext {
                    view_item_id: "mount".into(),
                    effective_root: key("root"),
                    view_ref: ViewRef {
                        id: "native".into(),
                        version: 1,
                    },
                    generation: ViewGeneration {
                        epoch: read_ver(head).epoch,
                        change_head: head,
                        plan: "native".into(),
                    },
                })),
            },
            ViewWork::LoadColumnPage {
                column_index,
                column_generation,
                direction,
                ..
            } => ViewReply::ColumnPageLoaded {
                column_index: *column_index,
                column_generation: *column_generation,
                direction: Some(direction.clone()),
                append: matches!(direction, PageRequestDirection::Next),
                rows: page.rows,
                next_cursor: next,
                has_more: page.has_more,
            },
            _ => unreachable!(),
        }
    }

    enum Scenario {
        Back,
        ParentPrev,
        ShiftedSelection,
    }

    fn exercise(scenario: Scenario) {
        use Scenario::*;
        let mut store = Store::new(ViewSession::new("reopen", "native", preset_spec("native")));
        let _ = store.send(ViewIntent::SetLayout {
            layout: ViewLayout::Column,
        });
        let count = if matches!(scenario, ParentPrev) {
            200
        } else {
            63
        };
        let mut parents: Vec<_> = (1..=count).map(|i| folder(&format!("D{i:03}"))).collect();
        let mut step = store.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        });
        loop {
            let [Effect::Run { id, work }] = step.step.effects.as_slice() else {
                panic!()
            };
            step = store.receive(*id, read(work, 1, &parents));
            if !step.view.has_next {
                break;
            }
            step = store.send(ViewIntent::ColumnRequestPage { column_index: 0 });
        }
        let selected = format!("D{count:03}");
        step = store.send(ViewIntent::ColumnSelectEntry {
            column_index: 0,
            row_id: selected.clone(),
        });
        let stale = UiError::version_changed("import");
        if matches!(scenario, ShiftedSelection) {
            let [
                Effect::Run {
                    id,
                    work:
                        ViewWork::LoadColumnPage {
                            column_generation, ..
                        },
                },
            ] = step.step.effects.as_slice()
            else {
                panic!()
            };
            parents.insert(0, folder("D000a"));
            step = store.receive(
                *id,
                ViewReply::ColumnFailed {
                    column_index: 1,
                    column_generation: *column_generation,
                    error: stale,
                },
            );
        } else {
            let [Effect::Run { id, work }] = step.step.effects.as_slice() else {
                panic!()
            };
            let _ = store.receive(*id, read(work, 1, &parents));
            step = store.send(ViewIntent::ApplyRefresh);
            let [
                Effect::Run {
                    id,
                    work:
                        ViewWork::QueryPage {
                            generation,
                            direction,
                            ..
                        },
                },
            ] = step.step.effects.as_slice()
            else {
                panic!()
            };
            step = store.receive(
                *id,
                ViewReply::Failed {
                    generation: *generation,
                    direction: Some(direction.clone()),
                    error: stale,
                },
            );
        }
        parents.insert(0, folder("D000"));
        if matches!(scenario, Back) {
            let [Effect::Run { id, work }] = step.step.effects.as_slice() else {
                panic!()
            };
            let back = store.send(ViewIntent::ColumnBack);
            assert!(back.step.effects.contains(&Effect::Cancel { id: *id }));
            assert_eq!(back.view.phase, ViewPhase::Ready);
            assert_eq!(back.view.rows.len(), 63);
            assert_eq!(store.receive(*id, read(work, 2, &parents)).view, back.view);
            return;
        }
        for _ in 0..6 {
            let [Effect::Run { id, work }] = step.step.effects.as_slice() else {
                panic!()
            };
            step = store.receive(*id, read(work, 2, &parents));
            if step.step.effects.is_empty() {
                break;
            }
            assert_eq!(step.view.read_version, Some(read_ver(1)));
        }
        assert_eq!(step.view.read_version, Some(read_ver(2)));
        assert_eq!(step.view.rows[0].row_id, "child");
        let back = store.send(ViewIntent::ColumnBack);
        assert_eq!(back.view.selection.as_ref(), Some(&selected));
        if matches!(scenario, ParentPrev) {
            let prev = store.send(ViewIntent::ColumnRequestPrevPage { column_index: 0 });
            let [Effect::Run { id, work }] = prev.step.effects.as_slice() else {
                panic!()
            };
            let page = store.receive(*id, read(work, 2, &parents));
            let ids = |rows: &[ViewRow]| rows.iter().map(|r| r.row_id.clone()).collect::<Vec<_>>();
            assert_eq!(ids(&page.view.rows), ids(&parents[..192]));
        } else {
            assert_eq!(back.view.rows.last().unwrap().row_id, selected);
            let reopen = store.send(ViewIntent::ColumnSelectEntry {
                column_index: 0,
                row_id: selected,
            });
            assert!(matches!(
                reopen.step.effects.as_slice(),
                [Effect::Run {
                    work: ViewWork::LoadColumnPage {
                        column_index: 1,
                        ..
                    },
                    ..
                }]
            ));
        }
    }

    #[test]
    fn back_cancels_child_refresh_retry() {
        exercise(Scenario::Back);
    }

    #[test]
    fn parent_prev_after_child_refresh_uses_one_generation() {
        exercise(Scenario::ParentPrev);
    }

    #[test]
    fn parent_selection_shifted_past_first_page_remains_navigable() {
        exercise(Scenario::ShiftedSelection);
    }
}

#[path = "state_machines/evolution.rs"]
mod evolution;
