use super::*;
use rust_state::{Mismatch, Recording, TestStore};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

fn fixture() -> (Batch, Event) {
    let draft = Draft {
        id: Uuid::now_v7().to_string(),
        clicked_at_ms: Some(1),
        selection_ms: Some(1),
        prepare_ms: Some(2),
        encode_ms: Some(1),
        entries: vec![Selection {
            capture_id: "sample".into(),
            groups: vec![vec![1, 2]],
        }],
    };
    let batch = Batch::new(&draft, "node").unwrap();
    let start = Event::Prepare {
        draft,
        index: 0,
        target_node_id: "node".into(),
        capture_id: "sample".into(),
        captured_at_ms: None,
        expires_at_ms: None,
    };
    (batch, start)
}

#[test]
fn compensation_and_late_reports_replay_without_dispatch_or_double_counting() {
    let (initial, start) = fixture();
    let entry = &initial.entries[0];
    let request_id = entry.request_id.clone();
    let command_id = entry.commands[0].report.command_id.clone();
    let cancelled = |node_id: &str| Event::Reconcile {
        request_id: request_id.clone(),
        jobs: vec![Lookup {
            node_id: node_id.into(),
            command_id: command_id.clone(),
            requested_id: command_id.clone(),
            state: BridgeJobState::Cancelled,
        }],
    };
    let mut report = entry.commands[0].report.clone();
    report.admission = Admission::Submitted;
    report.error = Some(Code::Failed);
    report.cancellation = Some(Cancellation::Unknown);
    let outcome = |capture_id: &str| Event::Report {
        request_id: request_id.clone(),
        worker_ms: None,
        roundtrip_ms: None,
        result: Box::new(BridgeResult::CaptureReport {
            target_node_id: "node".into(),
            capture_id: capture_id.into(),
            received_at_ms: 10,
            elapsed_ms: 5,
            plan_ms: 2,
            artifact_digest: None,
            commands: vec![report.clone()],
        }),
    };
    let tape = TestStore::record(initial, None, NonZeroUsize::new(8).unwrap(), |s| {
        s.advance_ms(8);
        s.send(start.clone(), |e| {
            let entry = &mut e.state.entries[0];
            entry.dispatched_at_ms = Some(8);
            entry.commands[0].report.admission = Admission::Unknown;
            *e.view = Some(Pending {
                index: 0,
                command_ids: vec![command_id.clone()],
            });
            e.fact(Fact::Prepared(0));
            e.metric(Metric::Prepared);
        });
        s.send(start.clone(), |e| e.fact(Fact::Blocked(0)));
        s.send(outcome("unrelated"), |_| {});
        s.advance_ms(12);
        s.send(outcome("sample"), |e| {
            let entry = &mut e.state.entries[0];
            entry.received_at_ms = Some(10);
            entry.elapsed_ms = Some(5);
            entry.plan_ms = Some(2);
            entry.response_at_ms = Some(20);
            entry.commands[0].report = report.clone();
            e.fact(Fact::Reported(0));
            e.metric(Metric::Unknown);
        });
        s.send(cancelled("other"), |e| {
            e.state.entries[0].checked = true;
            e.fact(Fact::Checked(0));
        });
        s.send(cancelled("node"), |e| {
            e.state.entries[0].commands[0].report.cancellation = Some(Cancellation::Cancelled);
            *e.view = None;
            e.fact(Fact::Checked(0));
            e.metric(Metric::Reconciled);
        });
        s.send(outcome("sample"), |_| {});
        s.send(start, |_| {});
    });
    tape.verify().unwrap();
    let restored = tape.replay().unwrap();
    assert!(restored.pending().is_none());
    assert_eq!(restored.entries[0].outcome(), Outcome::CaptureIncomplete);
    assert_eq!(
        tape.metrics().collect::<Vec<_>>(),
        [
            (1, &Metric::Prepared),
            (4, &Metric::Unknown),
            (6, &Metric::Reconciled),
        ]
    );
    let changed = |path: &str, replacement: Value| {
        let mut value = serde_json::to_value(&tape).unwrap();
        *value.pointer_mut(path).unwrap() = replacement;
        serde_json::from_value::<Recording<Batch>>(value)
            .unwrap()
            .verify()
            .unwrap_err()
            .mismatch
    };
    assert_eq!(changed("/schema", json!("unknown")), Mismatch::Schema);
    assert_eq!(
        changed("/frames/0/transition/metrics/0", json!("Confirmed")),
        Mismatch::Metrics(1)
    );
    assert_eq!(
        changed(
            "/frames/3/transition/input/Send/result/capture_id",
            json!("other")
        ),
        Mismatch::Facts(4)
    );
    assert_eq!(
        changed("/frames/4/transition/step/seq", json!(3)),
        Mismatch::Sequence(5)
    );
}

#[test]
fn metrics_are_opt_in_bounded_and_tied_to_a_new_decision() {
    let mut metrics = Metrics::new(NonZeroUsize::new(64).unwrap());
    let update = || Update {
        checkpoint: None,
        event: fixture().1,
    };
    advance(update(), 0, &mut metrics).unwrap();
    assert!(metrics.drain().events.is_empty());
    metrics.set_enabled(true);
    for now in 1..=67 {
        let input = update();
        let decision = advance(input.clone(), now, &mut metrics).unwrap();
        let duplicate = advance(
            Update {
                checkpoint: Some(decision.checkpoint.clone()),
                event: input.event,
            },
            now,
            &mut metrics,
        )
        .unwrap();
        assert_eq!(duplicate.outcome, Outcome::Unconfirmed);
        assert_eq!(duplicate.checkpoint, decision.checkpoint);
    }
    let batch = metrics.drain();
    assert_eq!(batch.dropped, 3);
    assert_eq!(batch.events, vec![Metric::Prepared; 64]);
    assert!(metrics.drain().events.is_empty());
    advance(update(), 70, &mut metrics).unwrap();
    metrics.set_enabled(false);
    assert!(metrics.drain().events.is_empty());
}
