//! Consumer oracle. Apply only public runs, never reuse the producer's
//! key extraction, offsets, delta algorithm or retained reset to merge edits.
use super::*;

use serde_json::{Value, json};

#[cfg(not(target_arch = "wasm32"))]
#[path = "cost.rs"]
mod cost;

const SESSION: &str = "77171628-9c0a-4c18-b013-7b6d997e6220";
const LARGE: u64 = 9_007_199_254_740_993;

fn envelope(value: &Value, revision: u64, generation: u64) -> UiSnapshotEnvelope {
    UiSnapshotEnvelope {
        instance_id: SESSION.into(),
        revision,
        generation,
        sequence: LARGE + revision,
        view_revision: revision,
        pending_revision: 1,
        event_cursor: LARGE,
        decision_json: None,
        json: serde_json::to_string(value).unwrap(),
    }
}

fn list_path(header: &Value, column: Option<u32>) -> String {
    match column {
        Some(n) => format!("/column_navigator/columns/{n}/rows"),
        None if header.get("jobs").is_some() => "/jobs".into(),
        None if header.get("activity").is_some() => "/activity/jobs".into(),
        None => "/rows".into(),
    }
}

fn merge(previous: &mut Value, frame: UiRowFrame) -> Value {
    let mut value: Value = serde_json::from_str(&frame.snapshot.json).unwrap();
    if frame.base.is_none() {
        assert!(frame.lists.is_empty());
        return value;
    }
    for batch in frame.lists {
        let path = list_path(&value, batch.column);
        let source = previous.pointer_mut(&path).unwrap().as_array_mut().unwrap();
        let target = value.pointer_mut(&path).unwrap().as_array_mut().unwrap();
        assert!(target.is_empty());
        assert_eq!(source.len(), batch.before_count as usize);
        target.reserve(batch.after_count as usize);
        for run in batch.runs {
            let count = run.count as usize;
            assert!(count > 0);
            match (run.start, run.json) {
                (Some(offset), None) => {
                    let start = offset as usize;
                    for item in &mut source[start..start + count] {
                        assert!(item.is_object(), "duplicate or non-row copy");
                        target.push(item.take());
                    }
                }
                (None, Some(json)) => {
                    let inserted: Vec<Value> = serde_json::from_str(&json).unwrap();
                    assert_eq!(inserted.len(), count);
                    target.extend(inserted);
                }
                _ => panic!("a run must specify exactly one source"),
            }
        }
        assert_eq!(target.len(), batch.after_count as usize);
    }
    value
}

fn row(id: usize) -> Value {
    json!({"row_id":format!("item-{id}"),"title":format!("page \"{id}\" 📖"),"size":LARGE})
}

fn column(index: u32, rows: Vec<Value>) -> Value {
    json!({"column_index":index, "generation":LARGE.to_string(), "path":["collection", index.to_string()],
        "directory_key":{"node":"local","id":index},"rows":rows})
}

fn job(id: usize) -> Value {
    json!({"run_command_id":format!("run-{id}"),"node_id":"node","workspace_id":"books",
        "namespace":"ingest","name":format!("batch {id}"),"expanded":false,
        "durable_revision":u64::MAX,"progress":{"done":id,"total":LARGE}})
}

fn view() -> Value {
    json!({"column_navigator":{"columns":[column(3,vec![row(0),row(1)]),column(5,vec![])]},
        "rows":[row(0),row(1)],"pending_work":[{"task_id":LARGE.to_string(),"kind":"save"}]})
}

#[test]
fn reordered_arrays_use_display_positions_and_preserve_unmodified_columns() {
    let before = view();
    let mut after = before.clone();
    after["rows"] = json!([row(1), row(0), row(2)]);
    after["column_navigator"]["columns"][0]["rows"] = json!([row(1)]);
    after["pending_work"][0]["task_id"] = json!(u64::MAX.to_string());
    let initial = Frame::new(envelope(&before, 1, 9), Layout::View, SESSION, None).unwrap();
    let next = Frame::new(
        envelope(&after, 2, 9),
        Layout::View,
        SESSION,
        Some(&initial),
    )
    .unwrap();
    let patch = next.read(SESSION, Some(1));
    assert_eq!(patch.base, Some(1));
    assert_eq!(patch.snapshot.sequence, LARGE + 2);
    assert_eq!(
        patch.lists.iter().map(|b| b.column).collect::<Vec<_>>(),
        [None, Some(0), Some(1)]
    );
    assert_eq!(patch.lists[0].before_count, 2);
    assert_eq!(patch.lists[0].after_count, 3);
    assert_eq!(patch.lists[2].after_count, 0);
    assert!(patch.lists[2].runs.is_empty());
    assert_eq!(merge(&mut before.clone(), patch), after);
    for cursor in [None, Some(0), Some(2), Some(99)] {
        let reset = next.read(SESSION, cursor);
        assert_eq!(reset.base, None);
        assert_eq!(merge(&mut Value::Null, reset), after);
    }
}

#[test]
fn each_column_identity_component_and_generation_fences_patches() {
    let before = view();
    let original = Frame::new(envelope(&before, 1, 9), Layout::View, SESSION, None).unwrap();
    for (path, changed) in [
        ("column_index", json!(4)),
        ("generation", json!((LARGE + 1).to_string())),
        ("path", json!(["other"])),
        ("directory_key", json!({"node":"remote","id":3})),
        ("directory_key", Value::Null),
    ] {
        let mut after = before.clone();
        after["column_navigator"]["columns"][0][path] = changed;
        let next = Frame::new(
            envelope(&after, 2, 9),
            Layout::View,
            SESSION,
            Some(&original),
        )
        .unwrap();
        let reset = next.read(SESSION, Some(1));
        assert_eq!(reset.base, None, "{path}");
        assert!(!Arc::ptr_eq(
            &original.raw.as_ref().unwrap().indices[1].indexed,
            &next.raw.as_ref().unwrap().indices[1].indexed
        ));
        assert_eq!(merge(&mut Value::Null, reset), after);
    }
    for (rev, generation) in [(2, 10), (4, 9)] {
        let reset = Frame::new(
            envelope(&before, rev, generation),
            Layout::View,
            SESSION,
            Some(&original),
        )
        .unwrap();
        assert_eq!(reset.read(SESSION, Some(1)).base, None);
        if generation != original.meta.generation {
            assert!(!Arc::ptr_eq(
                &original.raw.as_ref().unwrap().indices[0].indexed,
                &reset.raw.as_ref().unwrap().indices[0].indexed
            ));
        }
    }
}

#[test]
fn duplicate_identity_is_rejected_on_initial_frame_patch_and_reset() {
    let activity = json!({"workspace_id":"books","node_id":"node","jobs":[job(1)]});
    for (layout, value, path) in [
        (Layout::View, view(), "/rows"),
        (Layout::View, view(), "/column_navigator/columns/0/rows"),
        (Layout::Activity, activity.clone(), "/jobs"),
        #[cfg(unix)]
        (
            Layout::Management,
            json!({"activity":activity}),
            "/activity/jobs",
        ),
    ] {
        let original = Frame::new(envelope(&value, 1, 9), layout, SESSION, None).unwrap();
        let mut duplicate = value.clone();
        let entries = duplicate.pointer_mut(path).unwrap().as_array_mut().unwrap();
        let mut other = entries[0].clone();
        other["non_key"] = json!("different payload, same identity");
        entries.push(other);
        for (generation, previous) in [
            (9, None),
            (9, Some(original.as_ref())),
            (10, Some(original.as_ref())),
        ] {
            assert!(
                Frame::new(
                    envelope(&duplicate, 2, generation),
                    layout,
                    SESSION,
                    previous
                )
                .is_err(),
                "{path} generation {generation}"
            );
        }
        assert_eq!(
            original.read(SESSION, None).snapshot.json,
            envelope(&value, 1, 9).json
        );
    }
}

#[test]
fn activity_keys_include_namespace_and_workspace_and_raw_payloads_keep_exact_digits() {
    let mut second = job(1);
    second["namespace"] = json!("other");
    let original = json!({"workspace_id":"books","node_id":"node","jobs":[job(1),second]});
    let frame = Frame::new(envelope(&original, 1, 1), Layout::Activity, SESSION, None).unwrap();
    let mut edited = original.clone();
    edited["jobs"][0]["durable_revision"] = json!(LARGE);
    let next = Frame::new(
        envelope(&edited, 2, 1),
        Layout::Activity,
        SESSION,
        Some(&frame),
    )
    .unwrap();
    let patch = next.read(SESSION, Some(1));
    assert_eq!(patch.base, Some(1));
    assert_eq!(merge(&mut original.clone(), patch), edited);
    for field in ["workspace_id", "node_id"] {
        let mut other = edited.clone();
        other[field] = json!("new");
        let replacement = Frame::new(
            envelope(&other, 3, 1),
            Layout::Activity,
            SESSION,
            Some(&next),
        )
        .unwrap();
        assert_eq!(replacement.read(SESSION, Some(2)).base, None);
    }
    // A generic JSON number round-trip can lose digits above u64::MAX.
    let mut exact = envelope(&edited, 2, 1);
    let digits = u128::MAX.to_string();
    exact.json = exact.json.replacen(&LARGE.to_string(), &digits, 1);
    let raw = Frame::new(exact, Layout::Activity, SESSION, Some(&frame)).unwrap();
    let patch = raw.read(SESSION, Some(1));
    assert!(
        patch.lists[0].runs[0]
            .json
            .as_deref()
            .unwrap()
            .contains(&digits)
    );
}

#[cfg(unix)]
#[test]
fn management_changes_only_the_nested_activity_list() {
    let mut value = json!({"node":"server","activity":{"node_id":"node","workspace_id":"books","jobs":[job(1)]}});
    let initial = Frame::new(envelope(&value, 1, 1), Layout::Management, SESSION, None).unwrap();
    let mut changed = value.clone();
    changed["activity"]["jobs"] = json!([job(2), job(1)]);
    let next = Frame::new(
        envelope(&changed, 2, 1),
        Layout::Management,
        SESSION,
        Some(&initial),
    )
    .unwrap();
    let patch = next.read(SESSION, Some(1));
    assert_eq!(patch.base, Some(1));
    assert_eq!(merge(&mut value, patch), changed);
}

#[cfg(not(target_arch = "wasm32"))]
mod subscriptions {
    use super::*;
    use crate::ui::{
        UiTaskRef, UiWorkDisposition,
        session::{Delivery, UiSession},
    };
    use futures::{FutureExt, StreamExt};
    use rust_state::{Context, Feature, Input, Store, TaskId};

    // Use the production session writer and host handoff. A tiny feature only
    // supplies the data and makes each interleaving deterministic.
    #[derive(Clone, PartialEq)]
    struct Model {
        generation: u64,
        items: Vec<usize>,
    }
    enum Action {
        Request,
        Show(u64, Vec<usize>),
    }
    impl Feature for Model {
        const SCHEMA: &'static str = "rows-test/v1";
        type Intent = Action;
        type Work = u64;
        type Reply = u64;
        type ExpectedReply = u64;
        type Fact = ();
        type View = Self;
        type Metric = trove_ui::ViewMetric;
        fn expected(work: &u64) -> u64 {
            *work
        }
        fn accepts(&self, _: TaskId, expected: &u64, reply: &u64) -> bool {
            expected == reply
        }
        fn view(&self) -> Self {
            self.clone()
        }
        fn reduce(&mut self, input: &Input<Action, u64>, cx: &mut Context<u64, ()>) {
            match input {
                Input::Send(Action::Request) => {
                    cx.run(LARGE);
                }
                Input::Send(Action::Show(generation, items)) => {
                    self.generation = *generation;
                    self.items.clone_from(items);
                }
                Input::Receive { .. } => {}
            }
        }
    }

    #[tokio::test]
    async fn fast_and_lagging_readers_retain_the_same_work_across_reset_and_ack() {
        let session = UiSession::start_from_store(
            Store::new(Model {
                generation: 1,
                items: vec![1],
            }),
            |view| view.generation,
            |view, pending| {
                let rows: Vec<_> = view.items.iter().copied().map(row).collect();
                serde_json::to_string(&json!({"rows": rows, "pending_work": pending.items()}))
            },
            Layout::View,
            Delivery::Host {
                generation: |_| Some(1),
                reserve: |_, _| 1,
                reply_slots: |_, _| 0,
                private_slots: |_| 0,
            },
            |_, _, _| async { unreachable!() },
        )
        .unwrap();
        session.set_metrics_enabled(true);
        let mut fast = session.row_updates();
        let mut slow = session.row_updates();
        let first = fast.next().await.unwrap().unwrap();
        assert_eq!(first.base, None);
        assert_eq!(first.snapshot.revision, 0);
        assert_eq!(slow.next().await.unwrap().unwrap(), first);
        let task = UiTaskRef {
            instance_id: first.session_id.clone(),
            session_id: first.session_id.clone(),
            generation: 1,
            task_id: 1,
        };
        let mut display = merge(&mut Value::Null, first);
        assert_eq!(display, json!({"rows":[row(1)],"pending_work":[]}));
        let response = session.dispatch(Action::Request).await.unwrap();
        assert!(response.decision_json.is_some());
        let pending = json!([{
            "instance_id": task.instance_id,
            "session_id": task.session_id,
            "generation": "1",
            "task_id": "1",
            "work": LARGE
        }]);
        let work = fast.next().await.unwrap().unwrap();
        assert_eq!(work.base, Some(0));
        assert_eq!(work.snapshot.view_revision, 0);
        assert_eq!(work.snapshot.pending_revision, 1);
        assert_eq!(work.snapshot.decision_json, None);
        display = merge(&mut display, work);
        assert_eq!(display["pending_work"], pending);
        for (base, items) in [(1, vec![2, 1]), (2, vec![1, 3])] {
            session
                .dispatch(Action::Show(1, items.clone()))
                .await
                .unwrap();
            let patch = fast.next().await.unwrap().unwrap();
            assert_eq!(patch.base, Some(base));
            assert_eq!(patch.session_id, task.session_id);
            display = merge(&mut display, patch);
            let expected = items.into_iter().map(row).collect::<Vec<_>>();
            assert_eq!(display, json!({"rows":expected,"pending_work":pending}));
        }
        let reset = slow.next().await.unwrap().unwrap();
        assert_eq!(reset.base, None);
        assert_eq!(reset.snapshot.revision, 3);
        let diagnostics = session.drain_diagnostics();
        assert_eq!((diagnostics.gaps, diagnostics.resets), (1, 1));
        assert_eq!(session.drain_diagnostics(), crate::UiDiagnostics::default());
        assert_eq!(merge(&mut Value::Null, reset), display);
        assert_eq!(
            session.disposition(task.clone()).unwrap(),
            UiWorkDisposition::Outstanding
        );
        assert_eq!(
            serde_json::from_str::<Value>(&session.pending_work_json().unwrap()).unwrap(),
            pending
        );
        let rejected = session.receive(task.clone(), 0).await.unwrap();
        assert_eq!(rejected.disposition, UiWorkDisposition::InvalidReply);
        assert!(slow.next().now_or_never().is_none());
        assert!(fast.next().now_or_never().is_none());
        let accepted = session.receive(task.clone(), LARGE).await.unwrap();
        assert_eq!(accepted.disposition, UiWorkDisposition::Accepted);
        assert_eq!(
            accepted.state.unacknowledged.as_slice(),
            std::slice::from_ref(&task)
        );
        let fast_ack = fast.next().await.unwrap().unwrap();
        assert_eq!(fast_ack.base, Some(3));
        assert_eq!(slow.next().await.unwrap().unwrap(), fast_ack);
        display = merge(&mut display, fast_ack);
        assert_eq!(display, json!({"rows":[row(1),row(3)],"pending_work":[]}));
        assert!(session.acknowledge(task).unwrap());
        drop(fast);
        session.dispatch(Action::Show(2, vec![])).await.unwrap();
        let switched = slow.next().await.unwrap().unwrap();
        assert_eq!(switched.base, None);
        assert_eq!(switched.snapshot.generation, 2);
        assert_eq!(
            merge(&mut display, switched),
            json!({"rows":[],"pending_work":[]})
        );
        assert!(session.shutdown().await.clean);
        assert!(slow.next().await.is_none());
    }
}

#[test]
fn borrowed_element_ranges_preserve_brackets_escapes_and_opaque_values() {
    let mut before = view();
    before["rows"] = json!([row(0), row(1), row(2)]);
    let mut initial = envelope(&before, 1, 9);
    initial.json = serde_json::to_string_pretty(&before).unwrap();
    let prior = Frame::new(initial, Layout::View, SESSION, None).unwrap();
    let mut after = before.clone();
    after["rows"][1]["title"] = json!("a string with ], [ and a \"quote\"");
    after["rows"][1]["opaque"] = json!([u64::MAX, {"nested":[true]}]);
    after["column_navigator"]["columns"][0]["rows"] = json!([]);
    let mut next = envelope(&after, 2, 9);
    next.json = serde_json::to_string_pretty(&after).unwrap();
    let current = Frame::new(next, Layout::View, SESSION, Some(&prior)).unwrap();
    let patch = current.read(SESSION, Some(1));
    assert_eq!(patch.base, Some(1));
    assert!(Arc::ptr_eq(
        &prior.raw.as_ref().unwrap().indices[0].indexed,
        &current.raw.as_ref().unwrap().indices[0].indexed
    ));
    assert_ne!(
        prior.raw.as_ref().unwrap().indices[0].spans[2],
        current.raw.as_ref().unwrap().indices[0].spans[2]
    );
    assert_eq!(patch.lists[0].runs.len(), 3);
    assert_eq!(patch.lists[0].runs[0].start, Some(0));
    assert_eq!(patch.lists[0].runs[1].start, None);
    assert_eq!(patch.lists[0].runs[2].start, Some(2));
    assert_eq!(merge(&mut before, patch), after);

    let mut duplicate = envelope(&after, 3, 9);
    duplicate.json = duplicate.json.replace("item-1", r"item-\u0030");
    assert!(Frame::new(duplicate, Layout::View, SESSION, Some(&current)).is_err());
    assert_eq!(merge(&mut Value::Null, current.read(SESSION, None)), after);
}

#[test]
fn matching_contents_do_not_hide_a_replaced_identity_or_a_duplicate_in_the_suffix() {
    let mut before = view();
    let initial = Frame::new(envelope(&before, 1, 9), Layout::View, SESSION, None).unwrap();
    let mut after = before.clone();
    after["rows"][0]["row_id"] = json!("item-1");
    assert!(
        Frame::new(
            envelope(&after, 2, 9),
            Layout::View,
            SESSION,
            Some(&initial)
        )
        .is_err()
    );

    after["rows"][0]["row_id"] = json!("new");
    let next = Frame::new(
        envelope(&after, 2, 9),
        Layout::View,
        SESSION,
        Some(&initial),
    )
    .unwrap();
    assert!(!Arc::ptr_eq(
        &initial.raw.as_ref().unwrap().indices[0].indexed,
        &next.raw.as_ref().unwrap().indices[0].indexed
    ));
    let patch = next.read(SESSION, Some(1));
    assert_eq!(patch.lists[0].runs[1].start, Some(1));
    assert_eq!(merge(&mut before, patch), after);
}

#[test]
fn job_identity_retains_field_boundaries_and_decodes_json_escapes() {
    // All four concatenations are identical, including a non-ASCII suffix.
    let jobs = [
        ["a", "b", "c", "🌱"], ["", "a", "b", "c🌱"],
        ["a", "", "b", "c🌱"], ["a", "b", "", "c🌱"],
    ].map(|[node, workspace, namespace, command]| json!({
        "node_id": node, "workspace_id": workspace, "namespace": namespace, "run_command_id": command
    }));
    let mut before = json!({"node_id":"top", "workspace_id":"books", "jobs":jobs});
    let initial = Frame::new(envelope(&before, 1, 1), Layout::Activity, SESSION, None).unwrap();
    let mut after = before.clone();
    after["jobs"].as_array_mut().unwrap().reverse();
    let next = Frame::new(
        envelope(&after, 2, 1),
        Layout::Activity,
        SESSION,
        Some(&initial),
    )
    .unwrap();
    let patch = next.read(SESSION, Some(1));
    assert_eq!(
        patch.lists[0]
            .runs
            .iter()
            .map(|r| r.start)
            .collect::<Vec<_>>(),
        [Some(3), Some(2), Some(1), Some(0)]
    );
    assert_eq!(merge(&mut before, patch), after);

    after["jobs"][1] = after["jobs"][0].clone();
    let mut duplicate = envelope(&after, 3, 1);
    let raw = duplicate
        .json
        .replacen(r#""node_id":"a""#, r#""node_id":"\u0061""#, 1);
    assert_ne!(raw, duplicate.json);
    duplicate.json = raw;
    assert!(Frame::new(duplicate, Layout::Activity, SESSION, Some(&next)).is_err());
}

fn sample_view_row(id: usize, title: &str) -> ViewRow {
    ViewRow {
        row_id: format!("item-{id}"),
        item_id: Some(format!("it-{id}")),
        work_id: Some(format!("wk-{id}")),
        binding: None,
        group_path: vec!["2026".into(), "12".into()],
        sort_keys: Vec::new(),
        title: title.to_owned(),
        subtitle: Some(format!("subtitle-{id}")),
        fields: Vec::new(),
        badges: Vec::new(),
        media_ref: None,
        available_actions: Vec::new(),
        highlighted_member_ids: Vec::new(),
        current_rating100: Some(80),
        work_version: None,
    }
}

fn sample_view_snapshot(
    root_rows: Vec<ViewRow>,
    col_rows: Vec<Vec<ViewRow>>,
    generation: u64,
) -> ViewSnapshot {
    use trove_core::library::{
        ItemSpaceKey,
        views::{DirectoryKey, ViewLayout, ViewSourceKind},
    };
    use trove_ui::{
        ColumnNavigatorSnapshot, ListColumnPreferences, SearchUiState, ViewCapabilities, ViewPhase,
    };

    let columns = col_rows
        .into_iter()
        .enumerate()
        .map(|(idx, rows)| {
            let mut nav = trove_ui::ColumnNavigator::new(
                format!("col-{idx}"),
                vec!["root".into(), idx.to_string()],
                Some(DirectoryKey {
                    library: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: "ws-1".into(),
                    },
                    view: "recent_imports".into(),
                    node: format!("dir-{idx}"),
                    groups: Vec::new(),
                }),
            );
            let mut col = nav.columns.pop().unwrap();
            col.column_index = idx;
            col.generation = generation;
            col.rows = rows;
            col.resident_page_count = 1;
            col
        })
        .collect();
    let total_rows = root_rows.len() as u64;
    ViewSnapshot {
        session_id: "vs-1".into(),
        view_id: "recent_imports".into(),
        title: "Recent".into(),
        source_kind: ViewSourceKind::Works,
        generation,
        revision: 1,
        read_version: None,
        definition_version: None,
        phase: ViewPhase::Ready,
        capabilities: ViewCapabilities::for_source(ViewSourceKind::Works, false),
        read_only_ceiling: false,
        layout: ViewLayout::Column,
        path: vec!["root".into()],
        active_sort_field: None,
        active_sort_direction: None,
        sections: Vec::new(),
        rendered_groups: Vec::new(),
        rows: root_rows,
        selection: Some("item-0".into()),
        anchor: None,
        has_previous: false,
        has_next: false,
        resident_page_count: 1,
        total_rows,
        pending_actions: Vec::new(),
        refresh_notice: None,
        search: SearchUiState::default(),
        column_navigator: Some(ColumnNavigatorSnapshot {
            breadcrumb_collapsed_ancestors: Vec::new(),
            visible_column_indices: vec![0, 1],
            columns,
            inspector_file: None,
        }),
        column_anchor_restore: None,
        list_columns: ListColumnPreferences::default().layout_for_width(900.0),
        resolved_media: None,
        media_error: None,
        media_source: None,
        last_refresh_error: None,
        batch_context: None,
        random_order_rules: Vec::new(),
    }
}

fn sample_job_row(id: usize, name: &str) -> JobRowState {
    use trove_ui::{
        JobProgressView, ObservationLifecycleStatus, ObservationWatermark, ObservedJobState,
        TotalKind, WaitingReason,
    };
    JobRowState {
        run_command_id: format!("run-{id}"),
        namespace: "ingest".into(),
        workspace_id: "ws-1".into(),
        node_id: "node-1".into(),
        name: name.to_owned(),
        provider_id: "example".into(),
        origin: Some("manual".into()),
        durable_revision: Some(id as u64),
        progress: JobProgressView {
            watermark: ObservationWatermark::default(),
            observation_status: ObservationLifecycleStatus::Live,
            state: ObservedJobState::Running,
            phase: "fetch".into(),
            completed: id as u64,
            total: Some(100),
            total_kind: TotalKind::Exact,
            exact_percent: Some(50.0),
            display_percent: Some(50),
            bytes_retried: 0,
            rate_per_sec: None,
            eta_seconds: None,
            eta_basis: "items".into(),
            waiting_reason: WaitingReason::None,
            observation_stale: false,
            targets_known: 1,
            targets_done: 0,
            targets_final: false,
            last_sample_at_ms: 1_000,
            stage_meters: Vec::new(),
        },
        expanded: false,
        targets: Default::default(),
        next_target_cursor: None,
        has_more_targets: false,
        supports_pause: true,
        supports_resume: false,
        supports_cancel: true,
        supports_retry: false,
        server_can_pause: Some(true),
        server_can_resume: Some(false),
        error_id: None,
    }
}

#[test]
fn typed_view_wire_matches_view_snapshot_serde_and_never_materializes_full_on_patch() {
    let snap0 = sample_view_snapshot(
        vec![sample_view_row(0, "a"), sample_view_row(1, "b")],
        vec![
            vec![sample_view_row(10, "c0"), sample_view_row(11, "c1")],
            vec![],
        ],
        7,
    );
    let expected0: Value = serde_json::to_value(&snap0).unwrap();

    let meta0 = FrameMeta {
        sequence: 1,
        revision: 1,
        view_revision: 1,
        pending_revision: 0,
        event_cursor: 0,
        generation: 7,
    };
    let frame0 = Frame::from_typed_view(meta0, &snap0, SESSION, None).unwrap();
    assert!(!frame0.is_full_json_materialized());
    let first = frame0.read(SESSION, None);
    assert_eq!(first.base, None);
    assert!(first.lists.is_empty());
    let actual0: Value = serde_json::from_str(&first.snapshot.json).unwrap();
    assert_eq!(
        actual0, expected0,
        "typed ViewSnapshotWire must match serde verbatim"
    );

    // Edit 1 row in column 0 without touching root rows or key ordering.
    let mut snap1 = snap0.clone();
    snap1.column_navigator.as_mut().unwrap().columns[0].rows[0].title = "updated-c0".into();
    let expected1: Value = serde_json::to_value(&snap1).unwrap();
    let meta1 = FrameMeta {
        sequence: 2,
        revision: 2,
        view_revision: 2,
        pending_revision: 0,
        event_cursor: 0,
        generation: 7,
    };
    let frame1 = Frame::from_typed_view(meta1, &snap1, SESSION, Some(&frame0)).unwrap();
    assert!(
        !frame1.is_full_json_materialized(),
        "R1 typed patch frame must NEVER eagerly serialize full JSON"
    );
    // Shares R1 KeyIndex across both root and column 0 because key ordering is unchanged!
    if let (Some(TypedData::View { lists: l0, .. }), Some(TypedData::View { lists: l1, .. })) = (
        frame0.typed.as_ref().map(|t| &t.data),
        frame1.typed.as_ref().map(|t| &t.data),
    ) {
        assert!(l0[0].shares_index(&l1[0]));
        assert!(l0[1].shares_index(&l1[1]));
    } else {
        panic!("expected typed view frames");
    }

    let patch1 = frame1.read(SESSION, Some(1));
    assert_eq!(patch1.base, Some(1));
    assert!(
        !frame1.is_full_json_materialized(),
        "reading a contiguous patch must NOT materialize full JSON"
    );
    let mut display = expected0.clone();
    let merged1 = merge(&mut display, patch1);
    assert_eq!(merged1, expected1);

    // Edit-then-reverse verifies the current_rows invariant (updated-c0 is copied, not stale c0!).
    let mut snap2 = snap1.clone();
    snap2.rows.reverse();
    snap2.column_navigator.as_mut().unwrap().columns[0]
        .rows
        .reverse();
    let expected2: Value = serde_json::to_value(&snap2).unwrap();
    let meta2 = FrameMeta {
        sequence: 3,
        revision: 3,
        view_revision: 3,
        pending_revision: 0,
        event_cursor: 0,
        generation: 7,
    };
    let frame2 = Frame::from_typed_view(meta2, &snap2, SESSION, Some(&frame1)).unwrap();
    let patch2 = frame2.read(SESSION, Some(2));
    assert_eq!(patch2.base, Some(2));
    // Pure reverse emits zero Insert JSON runs!
    for batch in &patch2.lists {
        for run in &batch.runs {
            assert!(run.json.is_none(), "pure reverse must only emit Copy runs");
        }
    }
    let merged2 = merge(&mut expected1.clone(), patch2);
    assert_eq!(merged2, expected2);

    // Slow reader with stale cursor gets full reset automatically.
    let reset = frame2.read(SESSION, Some(0));
    assert_eq!(reset.base, None);
    assert!(reset.lists.is_empty());
    assert_eq!(merge(&mut Value::Null, reset), expected2);

    // Duplicate row_id is rejected on initial and on patch.
    let mut dup = snap0.clone();
    dup.rows.push(sample_view_row(0, "duplicate"));
    assert!(Frame::from_typed_view(meta0, &dup, SESSION, None).is_err());
    assert!(Frame::from_typed_view(meta1, &dup, SESSION, Some(&frame0)).is_err());
}

#[test]
fn typed_activity_and_management_frames_preserve_exact_wire_format_and_reject_duplicates() {
    let act0 = ActivitySnapshot {
        node_id: "node-1".into(),
        workspace_id: "ws-1".into(),
        can_control_jobs: true,
        jobs: vec![sample_job_row(0, "first"), sample_job_row(1, "second")],
        next_cursor: None,
        has_more: false,
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        badge: JobsBadge::default(),
        active_observation_counts: Default::default(),
        focused_run_command_id: None,
        view_this_batch: None,
        loading: false,
        last_error: None,
        closed: false,
    };
    let meta0 = FrameMeta {
        sequence: 1,
        revision: 1,
        view_revision: 1,
        pending_revision: 0,
        event_cursor: 0,
        generation: 0,
    };
    let f0 = Frame::from_typed_activity(meta0, &act0, &[], SESSION, None).unwrap();
    let first = f0.read(SESSION, None);
    let mut display: Value = serde_json::from_str(&first.snapshot.json).unwrap();
    assert_eq!(display["jobs"].as_array().unwrap().len(), 2);

    let mut act1 = act0.clone();
    act1.jobs[1].name = "second-updated".into();
    let meta1 = FrameMeta {
        revision: 2,
        ..meta0
    };
    let f1 = Frame::from_typed_activity(meta1, &act1, &[], SESSION, Some(&f0)).unwrap();
    assert!(!f1.is_full_json_materialized());
    let patch = f1.read(SESSION, Some(1));
    assert_eq!(patch.base, Some(1));
    let merged = merge(&mut display, patch);
    assert_eq!(merged["jobs"][1]["name"], "second-updated");
    assert_eq!(merged["jobs"][0]["name"], "first");

    // Duplicate job key rejected.
    let mut dup = act1.clone();
    dup.jobs.push(sample_job_row(0, "dup"));
    assert!(Frame::from_typed_activity(meta1, &dup, &[], SESSION, Some(&f0)).is_err());
}
