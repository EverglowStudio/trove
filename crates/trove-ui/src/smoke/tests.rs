use super::*;
use crate::{
    action_center::ActionCenter,
    view_session::{ViewSession, build_batch_works_view_spec},
};
use rust_state::Feature;
use serde_json::{Value, json};

fn sample() -> (String, Value, Value) {
    let plan = plan("trial", "web", "ui-smoke-test").unwrap();
    let spec: Value = serde_json::from_str(&plan).unwrap();
    let fixture = json!({"works": {
        "Sunset 01": "a", "Sunset 02": "b", "Sunset 03": "c", "Forest 01": "d"
    }});
    let mut report = json!({
        "scenario": "search_and_rate", "run_id": "trial", "workspace_id": "ui-smoke-test",
        "platform": "web", "steps": spec["steps"]
    });
    for (i, step) in report["steps"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        step["pid"] = json!(if i < 5 { 77 } else { 88 });
        if i == 4 || i == 6 {
            step["close"] =
                json!({"ui_clean": true, "library_clean": true, "ack": true, "exited": true});
            continue;
        }
        let mut rows = vec![];
        for title in TITLES
            .into_iter()
            .rev()
            .chain([CONTROL])
            .take(if i == 0 { 4 } else { 3 })
        {
            rows.push(json!({"title": title, "work_id": fixture["works"][title],
                "rating100": (i >= 3 && title == TITLES[0]).then_some(80)}));
        }
        let selected = (i >= 2).then_some("a");
        step["rust"] = json!({
            "ready": true, "query": if i == 0 { "" } else { "sunset" },
            "selected": selected, "inspected": selected, "rows": rows, "commands": []
        });
        step["ui"] = match i {
            0 => json!({"opened": true}),
            1 => json!({"titles": ["Sunset 03", "Sunset 01", "Sunset 02"]}),
            2 => json!({"title": "Sunset 01", "stars": null, "enabled": true}),
            3 => {
                step["rust"]["commands"] = json!([{"id": "cmd", "work_id": "a",
                    "rating100": 80, "confirmed": true, "status": "succeeded", "reason": null}]);
                json!({"title": "Sunset 01", "stars": 4})
            }
            5 => json!({"titles": TITLES, "title": "Sunset 01", "stars": 4,
                "neighbor_title": "Sunset 02", "neighbor_stars": null}),
            _ => unreachable!(),
        };
    }
    (plan, fixture, report)
}

#[test]
fn accepts_reordered_hits_and_rejects_mixed_or_incomplete_runs() {
    let (plan, mut fixture, report) = sample();
    validate(&plan, &fixture.to_string(), &report.to_string()).unwrap();
    for (path, wrong) in [
        ("/run_id", json!("other")),
        ("/platform", json!("mac")),
        ("/workspace_id", json!("ui-smoke-other")),
        ("/steps/0/ui/opened", json!(false)),
        ("/steps/1/action", json!("select")),
        ("/steps/1/step", json!(1)),
        ("/steps/1/launch", json!(2)),
        ("/steps/3/pid", json!(99)),
        ("/steps/4/close/ack", json!(false)),
        ("/steps/6/close/ui_clean", json!(false)),
        ("/steps/6/close/library_clean", json!(false)),
        ("/steps/6/close/exited", json!(false)),
    ] {
        let mut bad = report.clone();
        *bad.pointer_mut(path).unwrap() = wrong;
        assert!(
            validate(&plan, &fixture.to_string(), &bad.to_string()).is_err(),
            "{path}"
        );
    }
    let mut bad = report.clone();
    bad["steps"][5]["pid"] = json!(77);
    bad["steps"][6]["pid"] = json!(77);
    assert!(validate(&plan, &fixture.to_string(), &bad.to_string()).is_err());
    bad["steps"].as_array_mut().unwrap().pop();
    assert!(validate(&plan, &fixture.to_string(), &bad.to_string()).is_err());
    let mut altered: Value = serde_json::from_str(&plan).unwrap();
    altered["stars"] = json!(3);
    assert!(
        validate(
            &altered.to_string(),
            &fixture.to_string(),
            &report.to_string()
        )
        .is_err()
    );
    fixture["works"]["Forest 01"] = json!("a");
    assert!(validate(&plan, &fixture.to_string(), &report.to_string()).is_err());
}

#[test]
fn rejects_stale_ui_missing_nulls_wrong_targets_and_retries() {
    let (plan, fixture, report) = sample();
    let commands = &report["steps"][3]["rust"]["commands"];
    for (path, wrong) in [
        ("/1/rust/query", json!("sun")),
        ("/1/rust/ready", json!(false)),
        (
            "/1/rust/rows/0",
            report["steps"][1]["rust"]["rows"][1].clone(),
        ),
        ("/1/ui/titles/0", json!("Forest 01")),
        ("/2/rust/selected", json!("b")),
        ("/2/rust/inspected", Value::Null),
        ("/2/rust/rows/2/rating100", json!(0)),
        ("/2/rust/commands", commands.clone()),
        ("/2/ui/enabled", json!(false)),
        ("/3/rust/commands", json!([])),
        ("/3/rust/commands", json!([commands[0], commands[0]])),
        ("/3/rust/commands/0/work_id", json!("b")),
        (
            "/3/rust/commands/0/status",
            json!("unknown_awaiting_reconcile"),
        ),
        ("/3/rust/commands/0/reason", json!("rejected")),
        ("/3/rust/commands/0/confirmed", json!(false)),
        ("/3/rust/commands/0/rating100", json!(60)),
        ("/3/ui/stars", json!(3)),
        ("/5/rust/commands", commands.clone()),
        ("/5/rust/rows/2/work_id", json!("other")),
        ("/5/rust/rows/2/rating100", Value::Null),
        ("/5/rust/rows/1/rating100", json!(80)),
        ("/5/ui/neighbor_stars", json!(4)),
    ] {
        let mut bad = report.clone();
        *bad["steps"].pointer_mut(path).unwrap() = wrong;
        assert!(
            validate(&plan, &fixture.to_string(), &bad.to_string()).is_err(),
            "{path}"
        );
    }
    for (path, key) in [
        ("/2/ui", "stars"),
        ("/5/ui", "neighbor_stars"),
        ("/5/rust/rows/1", "rating100"),
    ] {
        let mut bad = report.clone();
        bad["steps"]
            .pointer_mut(path)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(key);
        assert!(
            validate(&plan, &fixture.to_string(), &bad.to_string()).is_err(),
            "{key}"
        );
    }
}

#[test]
fn observes_real_snapshot_types_and_checks_receipt_identity() {
    let spec = build_batch_works_view_spec("trial", &["a".into()]).unwrap();
    let mut view = ViewSession::new("session", "view", spec).view();
    view.phase = ViewPhase::Ready;
    view.source_kind = ViewSourceKind::Search;
    view.search.is_active = true;
    view.search.query_text = "sunset".into();
    view.selection = Some("row-a".into());
    view.total_rows = 1;
    view.rows.push(serde_json::from_value(json!({
        "row_id":"row-a", "work_id":"a", "title":"Sunset 01", "current_rating100":80,
        "fields":[{"key":"search.rating100","format":"rating","value":{"kind":"rating100","value":80}}]
    })).unwrap());
    let inspector = json!({
        "generation":1, "phase":{"phase":"ready"}, "target":{"row_id":"row-a","work_id":"a"},
        "resolved_work_id":"a","can_preview":true,"can_rate":true,
        "detail":{"title":"Sunset 01","media_count":1,"rating100":80,"locked_fields":[],
            "fields":[],"relations":[],"members":[],
            "disambiguation":{"kind":"single_work","work_id":"a","work_title":"Sunset 01","rating100":80}}
    });
    let mut actions = serde_json::to_value(ActionCenter::new().view()).unwrap();
    actions["commands"]["cmd"] = json!({
        "command_id":"cmd","category":"work_write","action_key":"work.rate","target_entity_id":"a",
        "frozen":{"target_entity_id":"a","params":{"action":"set","value":80}},
        "idempotent_reconcilable":true,"created_at_ms":1,"updated_at_ms":2,
        "status":{"status":"succeeded","receipt":{"command_id":"cmd","new_rating100":80,
            "confirmed_version":[{"peer_id":"1","counter":1}],"detail":"private"}}
    });
    let project = |view: &ViewSnapshot, inspector: &Value, actions: &Value| {
        let text = observe(
            &encode(view).unwrap(),
            &inspector.to_string(),
            &actions.to_string(),
        )
        .unwrap();
        assert!(!text.contains("private"));
        serde_json::from_str::<Value>(&text).unwrap()
    };
    let facts = project(&view, &inspector, &actions);
    assert!(facts["commands"][0].get("reason").is_none());
    assert_eq!(facts["ready"], true);
    assert_eq!(facts["selected"], "a");
    assert_eq!(facts["inspected"], "a");
    assert_eq!(facts["commands"][0]["confirmed"], true);
    actions["commands"]["cmd"]["status"]["receipt"]["command_id"] = json!("old");
    view.search.readiness = SearchReadinessPhase::CatchingUp;
    let stale = project(&view, &Value::Null, &actions);
    assert_eq!(stale["ready"], false);
    assert!(stale["inspected"].is_null());
    assert_eq!(stale["commands"][0]["confirmed"], false);
    assert!(
        !observe(r#"{"private":1}"#, "null", "{}")
            .unwrap_err()
            .contains("private")
    );
}

#[test]
fn lost_rating_receipt_reconciles_original_command_without_resending() {
    use crate::action_center::{
        ActionIntent, ActionReply, ActionWork, ReconcileOutcome, WorkRatingInput,
    };
    use rust_state::{Effect, Store};

    for outcome in [
        ReconcileOutcome::ConfirmedSucceeded {
            receipt: serde_json::from_value(json!({
                "command_id":"cmd","new_rating100":80,
                "confirmed_version":[{"peer_id":"1","counter":1}]
            }))
            .unwrap(),
        },
        ReconcileOutcome::ConfirmedFailed {
            error: crate::error::UiError::conflict("version changed"),
        },
    ] {
        let mut store = Store::new(ActionCenter::new());
        let rate = store.send(ActionIntent::RateWork {
            command_id: "cmd".into(),
            work_id: "a".into(),
            binding_id: None,
            expected_version: None,
            previous_rating100: None,
            input: WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: true,
        });
        let Effect::Run {
            id,
            work: ActionWork::ExecuteWorkRating { .. },
        } = &rate.step.effects[0]
        else {
            panic!("expected a rating write")
        };
        let lost = store.receive(
            *id,
            ActionReply::OutcomeUnknown {
                command_id: "cmd".into(),
                reason: "receipt lost".into(),
            },
        );
        let pending = commands(lost.view).unwrap();
        assert_eq!(pending[0].status, "unknown_awaiting_reconcile");
        assert_eq!(pending[0].reason.as_deref(), Some("receipt lost"));

        let check = store.send(ActionIntent::ReconcilePending);
        let [
            Effect::Run {
                id,
                work:
                    ActionWork::ReconcileCommand {
                        command_id,
                        target_entity_id,
                        ..
                    },
            },
        ] = check.step.effects.as_slice()
        else {
            panic!("expected only a receipt query")
        };
        assert_eq!(command_id, &pending[0].id);
        assert_eq!(target_entity_id, &pending[0].work_id);
        let success = matches!(&outcome, ReconcileOutcome::ConfirmedSucceeded { .. });
        let done = store.receive(
            *id,
            ActionReply::Reconciled {
                command_id: command_id.clone(),
                outcome,
            },
        );
        let result = commands(done.view).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].id, pending[0].id);
        assert_eq!(result[0].confirmed, success);
        if success {
            assert_eq!(result[0].rating100, Some(80));
            assert!(result[0].reason.is_none());
        } else {
            assert_eq!(result[0].status, "failed");
            assert_eq!(
                result[0].reason.as_deref(),
                Some("Conflict: version changed")
            );
        }
    }
}
