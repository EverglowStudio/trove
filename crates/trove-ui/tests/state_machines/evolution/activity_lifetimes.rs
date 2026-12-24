use super::*;

fn row(node: &str, name: &str) -> JobRowState {
    JobRowState {
        run_command_id: "x".into(),
        namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
        workspace_id: "ws".into(),
        node_id: node.into(),
        name: name.into(),
        provider_id: "source".into(),
        origin: None,
        durable_revision: Some(1),
        progress: JobProgressView {
            state: ObservedJobState::Running,
            ..Default::default()
        },
        expanded: false,
        targets: BTreeMap::new(),
        next_target_cursor: Some("target-2".into()),
        has_more_targets: true,
        supports_pause: true,
        supports_resume: false,
        supports_cancel: true,
        supports_retry: false,
        server_can_pause: Some(true),
        server_can_resume: Some(false),
        error_id: None,
    }
}

fn switch(node: &str) -> ActivityIntent {
    ActivityIntent::SetNodeId {
        node_id: node.into(),
    }
}

#[test]
fn missing_focus_read_exits_with_node() {
    let mut log = recording(ActivitySession::new("A", "ws"));
    let read = only_task(
        &log.send(ActivityIntent::FocusOrLoadJob {
            run_command_id: "x".into(),
        })
        .step
        .effects,
    );
    let changed = log.send(switch("B"));
    assert_eq!(changed.step.effects, [Effect::Cancel { id: read }]);
    let stale = log.receive(
        read,
        ActivityReply::DurableJobLoaded {
            key: JobObservationKey {
                node_id: "A".into(),
                workspace_id: "ws".into(),
                namespace: CANONICAL_OBSERVATION_NAMESPACE.into(),
                run_command_id: "x".into(),
            },
            job: Box::new(row("A", "old")),
        },
    );
    assert_eq!(stale.step.admission, Admission::Stale);
    assert_eq!(stale.view.node_id, "B");
    assert!(stale.view.jobs.is_empty() && stale.view.focused_run_command_id.is_none());
    assert!(stale.step.effects.is_empty());
    log.finish().verify().unwrap();
}

#[test]
fn switch_retires_pages_but_settles_dispatched_writes_only_for_their_original_node() {
    let mut log = recording(ActivitySession::new("A", "ws").with_management_control(true));
    let load = || ActivityIntent::LoadJobs {
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        reset: true,
    };
    let jobs = |name: &str| ActivityReply::JobsLoaded {
        jobs: vec![row("A", name)],
        next_cursor: None,
        append: false,
    };
    let first = only_task(&log.send(load()).step.effects);
    assert_eq!(log.receive(first, jobs("previous")).view.jobs.len(), 1);
    let page = only_task(
        &log.send(ActivityIntent::LoadMoreTargets {
            run_command_id: "x".into(),
        })
        .step
        .effects,
    );
    let control = only_task(
        &log.send(ActivityIntent::PauseJob {
            run_command_id: "x".into(),
        })
        .step
        .effects,
    );
    let cancel = only_task(
        &log.send(ActivityIntent::CancelJob {
            run_command_id: "x".into(),
        })
        .step
        .effects,
    );
    assert_eq!(
        log.send(switch("B")).step.effects,
        [Effect::Cancel { id: page }]
    );
    let _ = log.send(switch("A"));
    let current = only_task(&log.send(load()).step.effects);
    let _ = log.receive(current, jobs("current"));
    let stale = log.receive(
        page,
        ActivityReply::TargetsLoaded {
            run_command_id: "x".into(),
            targets: vec![],
            next_target_key: None,
            append: true,
        },
    );
    assert_eq!(stale.step.admission, Admission::Stale);
    let ack = |node: &str| ActivityReply::JobControlApplied {
        job: Box::new(row(node, "obsolete")),
    };
    assert_eq!(
        log.receive(control, ack("B")).step.admission,
        Admission::InvalidReply
    );
    let settled = log.receive(control, ack("A"));
    assert_eq!(settled.step.admission, Admission::Applied);
    assert_eq!(settled.view.jobs[0].name, "current");
    assert_eq!(
        settled.view.jobs[0].next_target_cursor.as_deref(),
        Some("target-2")
    );
    let failed = log.receive(
        cancel,
        ActivityReply::Failed {
            error: UiError::new(UiErrorCode::Closed, "retired"),
        },
    );
    assert_eq!(failed.step.admission, Admission::Applied);
    assert!(failed.view.last_error.is_none());
    log.finish().verify().unwrap();
}

#[test]
fn closing_and_reopening_same_batch_retires_both_page_and_visibility_reads() {
    let mut log = recording(ActivitySession::new("A", "ws"));
    let open = || ActivityIntent::OpenViewThisBatch {
        run_command_id: "x".into(),
    };
    let page = |file: &str, cursor: &str| ActivityReply::JobResultsLoaded {
        run_command_id: "x".into(),
        coverage: ResultsCoverage::Complete,
        entries: vec![BatchResultEntry {
            target_key: "one".into(),
            outcome: BatchResultOutcome::Added,
            projected: true,
            quarantined: false,
            directory: false,
            file_id: Some(file.into()),
            work_id: Some("work".into()),
            work_ids: vec!["work".into()],
        }],
        summary: None,
        next_cursor: Some(cursor.into()),
        local_visible_files: None,
    };
    let initial = only_task(&log.send(open()).step.effects);
    let _ = log.receive(initial, page("old", "page-2"));
    let more = only_task(
        &log.send(ActivityIntent::LoadNextBatchResultsPage)
            .step
            .effects,
    );
    let check = only_task(
        &log.send(ActivityIntent::RecheckBatchLocalVisibility)
            .step
            .effects,
    );
    let closed = log.send(ActivityIntent::CloseViewThisBatch);
    assert_eq!(
        closed.step.effects,
        [Effect::Cancel { id: more }, Effect::Cancel { id: check }]
    );
    let reopened = only_task(&log.send(open()).step.effects);
    let _ = log.receive(reopened, page("current", "current-page-2"));
    let stale = log.receive(more, page("retired", "obsolete-page-3"));
    assert_eq!(stale.step.admission, Admission::Stale);
    let stale = log.receive(
        check,
        ActivityReply::LocalFileVisibilityChecked {
            run_command_id: "x".into(),
            visible_file_to_works: BTreeMap::new(),
        },
    );
    assert_eq!(stale.step.admission, Admission::Stale);
    let batch = stale.view.view_this_batch.unwrap();
    assert_eq!(batch.next_cursor.as_deref(), Some("current-page-2"));
    assert_eq!(batch.imported_file_ids, ["current"]);
    assert!(batch.sync_lag_file_ids.is_empty());
    let more = only_task(
        &log.send(ActivityIntent::LoadNextBatchResultsPage)
            .step
            .effects,
    );
    assert_eq!(
        log.send(switch("B")).step.effects,
        [Effect::Cancel { id: more }]
    );
    log.finish().verify().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn full_control_queue_can_settle_without_any_earlier_receipt_to_acknowledge() {
    use rust_state::{Disposition, Engine};
    let session = Engine::builder(ActivitySession::new("A", "ws").with_management_control(true))
        .external(42, |_| Some(1), NonZeroUsize::new(4).unwrap())
        .reserve_host(ActivitySession::host_slots)
        .reserve_followups(ActivitySession::reply_slots, |_| 0)
        .start(|_, _, _| async { unreachable!() })
        .unwrap();
    session
        .dispatch(ActivityIntent::LoadJobs {
            status_filter: None,
            provider_filter: None,
            origin_filter: None,
            reset: true,
        })
        .await
        .unwrap();
    let first = session.pending().tasks[&1];
    let loaded = ActivityReply::JobsLoaded {
        jobs: vec![row("A", "start")],
        next_cursor: None,
        append: false,
    };
    assert_eq!(
        session.complete(first, loaded).await.unwrap().disposition,
        Some(Disposition::Accepted)
    );
    assert!(session.acknowledge(first));
    for _ in 0..4 {
        let result = session
            .dispatch(ActivityIntent::PauseJob {
                run_command_id: "x".into(),
            })
            .await
            .unwrap();
        assert_eq!(result.admission, Admission::Applied);
    }
    let pending = session.pending();
    assert_eq!(pending.tasks.len(), 4);
    assert!(session.unacknowledged().is_empty());
    let reply = || ActivityReply::JobControlApplied {
        job: Box::new(row("A", "settled")),
    };
    let mut controls = pending.tasks.into_values();
    let task = controls.next().unwrap();
    assert_eq!(
        session.complete(task, reply()).await.unwrap().disposition,
        Some(Disposition::Accepted)
    );
    let close = session.begin_close();
    assert_eq!(
        session
            .cleanup(ActivityIntent::Close)
            .await
            .unwrap()
            .admission,
        Admission::Applied
    );
    for task in controls {
        assert_eq!(
            session.complete(task, reply()).await.unwrap().disposition,
            Some(Disposition::Accepted)
        );
    }
    assert!(session.pending().tasks.is_empty());
    assert_eq!(session.unacknowledged().len(), 4);
    for task in session.unacknowledged() {
        assert!(session.acknowledge(task));
    }
    assert!(close.wait().await.is_clean());
}
