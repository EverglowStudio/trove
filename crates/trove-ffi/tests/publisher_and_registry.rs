//! Targeted unit & integration tests for W1A-1b:
//! - Unified ordered publisher (`PublishedSession<S>`, `PublishedStream`, `PaneInstanceRegistry`)
//! - Out-of-commit pending updates (`claim_one`, `claim_ready`, `acknowledge`, `acknowledge_cancelled`)
//! - Pane reuse fresh UUIDv7 `instance_id` allocation & immediate old-stream termination
//! - Revocation halting delivery before drain & gap recovery checks
//! - Single-root Rust factory registry (`CoordinatorRootRegistry` & `TroveUiApp::open_coordinator`)

use futures::StreamExt;
use rust_state::{
    ClaimAuthority, Context, Feature, Input, Store, TaskId, TaskRef, WorkClassification,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use trove_ffi::ui::{
    UiDispatchDecision, UiFfiError, UiSnapshotEnvelope, UiTaskRef,
    publisher::{HostWorkConfig, PaneInstanceRegistry, PublishedSession},
    registry::{CoordinatorRootPhase, CoordinatorRootRegistry},
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TestView {
    generation: u64,
    counter: u64,
    label: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum TestIntent {
    Bump(String),
    SetGeneration(u64),
    EmitHostWork { tag: String, two_phase: bool },
    EmitFactOnly(String),
    CancelTask(TaskId),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TestWork {
    kind: String,
    two_phase: bool,
    sensitive: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TestReply {
    ok: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TestFact {
    kind: String,
    detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TestFeature {
    generation: u64,
    counter: u64,
    label: String,
}

impl TestFeature {
    fn new() -> Self {
        Self {
            generation: 1,
            counter: 0,
            label: "initial".into(),
        }
    }
}

impl Feature for TestFeature {
    const SCHEMA: &'static str = "publisher-test/v1";
    type Intent = TestIntent;
    type Work = TestWork;
    type Reply = TestReply;
    type ExpectedReply = ();
    type Fact = TestFact;
    type View = TestView;
    type Metric = trove_ui::ViewMetric;

    fn expected(_: &Self::Work) -> Self::ExpectedReply {}

    fn accepts(&self, _: TaskId, _: &Self::ExpectedReply, reply: &Self::Reply) -> bool {
        reply.ok
    }

    fn view(&self) -> Self::View {
        TestView {
            generation: self.generation,
            counter: self.counter,
            label: self.label.clone(),
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send(TestIntent::Bump(label)) => {
                self.counter += 1;
                self.label = label.clone();
                cx.fact(TestFact {
                    kind: "bumped".into(),
                    detail: label.clone(),
                });
            }
            Input::Send(TestIntent::SetGeneration(generation)) => {
                self.generation = *generation;
            }
            Input::Send(TestIntent::EmitHostWork { tag, two_phase }) => {
                self.counter += 1;
                self.label = tag.clone();
                cx.run(TestWork {
                    kind: tag.clone(),
                    two_phase: *two_phase,
                    sensitive: !*two_phase,
                });
                cx.fact(TestFact {
                    kind: "work_enqueued".into(),
                    detail: tag.clone(),
                });
            }
            Input::Send(TestIntent::EmitFactOnly(detail)) => {
                cx.fact(TestFact {
                    kind: "fact_only".into(),
                    detail: detail.clone(),
                });
            }
            Input::Send(TestIntent::CancelTask(id)) => {
                cx.cancel(*id);
            }
            Input::Receive { .. } => {
                self.counter += 1;
                self.label = "completed".into();
                cx.fact(TestFact {
                    kind: "work_completed".into(),
                    detail: "done".into(),
                });
            }
        }
    }
}

fn classify_test_work(work: &TestWork) -> WorkClassification {
    WorkClassification {
        sensitive: work.sensitive,
        kind: Some(work.kind.clone()),
        privileged: false,
        irreversible_once_claimed: false,
        requires_two_phase_ack: work.two_phase,
    }
}

async fn next_envelope(
    stream: &mut (impl futures::Stream<Item = Result<UiSnapshotEnvelope, UiFfiError>> + Unpin),
    label: &str,
) -> UiSnapshotEnvelope {
    tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for envelope: {label}"))
        .unwrap_or_else(|| panic!("stream ended unexpectedly waiting for envelope: {label}"))
        .unwrap_or_else(|err| panic!("stream returned error waiting for envelope {label}: {err}"))
}

#[tokio::test]
async fn out_of_commit_claim_ready_and_acknowledge_cancelled_publish_on_unified_stream() {
    let authority = ClaimAuthority::new();
    let token = authority.token();
    let session = PublishedSession::start_redacted_host(
        Store::new(TestFeature::new()),
        Some("pane-r3-1".into()),
        |v| v.generation,
        classify_test_work,
        authority,
        |view, pending| {
            let statuses: Vec<String> = pending
                .iter()
                .map(|m| format!("{}:{:?}", m.task.id, m.status))
                .collect();
            serde_json::to_string(&json!({
                "view": view,
                "pending": statuses,
            }))
        },
    )
    .expect("start redacted published session");

    let mut obs = session
        .observe_initial_and_stream()
        .expect("atomic observe_initial_and_stream");
    assert_eq!(obs.initial.instance_id, session.instance_id());
    assert_eq!(obs.initial.sequence, 0);
    assert_eq!(obs.initial.revision, 0);
    assert_eq!(obs.initial.view_revision, 0);
    assert_eq!(obs.initial.pending_revision, 0);
    assert_eq!(obs.initial.decision_json, None);

    // 1. Store commit enqueues sensitive host work.
    let decision: UiDispatchDecision = session
        .dispatch_decision(TestIntent::EmitHostWork {
            tag: "secret_sync".into(),
            two_phase: false,
        })
        .await
        .expect("dispatch_decision");
    assert_eq!(decision.admission, "applied");
    assert_eq!(decision.instance_id, session.instance_id());
    assert_eq!(decision.sequence, 1);
    assert_eq!(decision.view_revision, 1);
    assert_eq!(decision.pending_revision, 1);
    assert_eq!(decision.facts_json.len(), 1);
    // Pure decision MUST NOT embed renderable snapshot fields.
    let dec_val = serde_json::to_value(&decision).expect("serialize decision");
    assert!(dec_val.get("json").is_none());
    assert!(dec_val.get("view").is_none());

    let commit_env = next_envelope(&mut obs.stream, "store commit").await;
    assert_eq!(commit_env.instance_id, session.instance_id());
    assert_eq!(commit_env.sequence, 1);
    assert_eq!(commit_env.revision, 1);
    assert_eq!(commit_env.view_revision, 1);
    assert_eq!(commit_env.pending_revision, 1);
    assert_eq!(commit_env.decision_json, None);
    let commit_body: Value = serde_json::from_str(&commit_env.json).unwrap();
    assert_eq!(commit_body["pending"], json!(["1:Queued"]));

    // 2. Pure out-of-commit `claim_ready` mutates Pending WITHOUT a Store commit.
    let claimed = session.claim_ready(&token).expect("claim_ready");
    assert_eq!(claimed.len(), 1);
    let claimed_task = claimed[0].task;
    let after_claim_meta = session.pending_meta_raw();
    assert_eq!(after_claim_meta.revision, 2);

    let claimed_env = next_envelope(&mut obs.stream, "out-of-commit claim_ready").await;
    assert_eq!(claimed_env.instance_id, session.instance_id());
    assert_eq!(
        claimed_env.sequence, commit_env.sequence,
        "sequence must remain unchanged on pure-pending claim_ready"
    );
    assert_eq!(
        claimed_env.view_revision, commit_env.view_revision,
        "view_revision must remain unchanged on pure-pending claim_ready"
    );
    assert!(claimed_env.revision > commit_env.revision);
    assert_eq!(claimed_env.pending_revision, after_claim_meta.revision);
    assert_eq!(claimed_env.decision_json, None);
    let claimed_body: Value = serde_json::from_str(&claimed_env.json).unwrap();
    assert_eq!(claimed_body["view"]["label"], json!("secret_sync"));
    assert_eq!(claimed_body["pending"], json!(["1:Claimed"]));

    // 3. Out-of-commit `begin_close` transitions Claimed -> CancelRequested.
    let close_handle = session.begin_close_raw();
    let cancel_req_meta = session.pending_meta_raw();
    assert_eq!(cancel_req_meta.revision, 3);

    let cancel_req_env = next_envelope(&mut obs.stream, "out-of-commit begin_close").await;
    assert_eq!(cancel_req_env.sequence, commit_env.sequence);
    assert_eq!(cancel_req_env.view_revision, commit_env.view_revision);
    assert!(cancel_req_env.revision > claimed_env.revision);
    assert_eq!(cancel_req_env.pending_revision, cancel_req_meta.revision);
    let cancel_req_body: Value = serde_json::from_str(&cancel_req_env.json).unwrap();
    assert_eq!(cancel_req_body["pending"], json!(["1:CancelRequested"]));

    // 4. Out-of-commit `acknowledge_cancelled` retires the task WITHOUT a Store commit.
    assert!(session.acknowledge_cancelled_raw(claimed_task));
    let after_ack_meta = session.pending_meta_raw();
    assert_eq!(after_ack_meta.revision, 4);

    let ack_cancelled_env =
        next_envelope(&mut obs.stream, "out-of-commit acknowledge_cancelled").await;
    assert_eq!(ack_cancelled_env.sequence, commit_env.sequence);
    assert_eq!(ack_cancelled_env.view_revision, commit_env.view_revision);
    assert!(ack_cancelled_env.revision > cancel_req_env.revision);
    assert_eq!(ack_cancelled_env.pending_revision, after_ack_meta.revision);
    let ack_body: Value = serde_json::from_str(&ack_cancelled_env.json).unwrap();
    assert_eq!(ack_body["pending"], json!([]));

    let report = close_handle.wait().await;
    assert!(report.is_clean(), "close must be clean: {report:?}");
    // Stream terminates cleanly after close.
    assert!(obs.stream.next().await.is_none());
}

#[tokio::test]
async fn out_of_commit_claim_one_and_two_phase_acknowledge_publish_on_redacted_and_host_streams() {
    // Part A: R3 redacted session with `ClaimAuthority` + two-phase `requires_two_phase_ack: true`
    // covering `claim_one` AND two-phase `acknowledge` out-of-commit publications.
    let authority = ClaimAuthority::new();
    let token = authority.token();
    let redacted = PublishedSession::start_redacted_host(
        Store::new(TestFeature::new()),
        Some("pane-redacted-2phase".into()),
        |v| v.generation,
        classify_test_work,
        authority,
        |view, pending| {
            let statuses: Vec<String> = pending
                .iter()
                .map(|m| format!("{}:{:?}", m.task.id, m.status))
                .collect();
            serde_json::to_string(&json!({
                "view": view,
                "pending": statuses,
            }))
        },
    )
    .expect("start redacted two-phase session");

    let mut obs = redacted
        .observe_initial_and_stream()
        .expect("observe redacted two-phase session");

    // 1. Enqueue two-phase host work.
    let enq = redacted
        .dispatch_decision(TestIntent::EmitHostWork {
            tag: "lease_release".into(),
            two_phase: true,
        })
        .await
        .expect("dispatch EmitHostWork");
    assert_eq!(enq.admission, "applied");
    let f1 = next_envelope(&mut obs.stream, "enqueued two-phase work").await;
    assert_eq!(f1.sequence, 1);
    assert_eq!(f1.revision, 1);
    assert_eq!(f1.view_revision, 1);
    assert_eq!(f1.pending_revision, 1);

    let task_ref = TaskRef {
        session: redacted.owner_id(),
        generation: 1,
        id: 1,
    };
    let ui_task_ref = UiTaskRef {
        instance_id: redacted.instance_id().to_owned(),
        session_id: redacted.session_id().to_owned(),
        generation: 1,
        task_id: 1,
    };

    // 2. Out-of-commit `claim_one` publishes on the unified stream.
    let claimed = redacted.claim_one(task_ref, &token).expect("claim_one");
    assert_eq!(claimed.task, task_ref);
    let f2 = next_envelope(&mut obs.stream, "out-of-commit claim_one").await;
    assert_eq!(f2.sequence, 1);
    assert_eq!(f2.view_revision, 1);
    assert_eq!(f2.revision, 2);
    assert_eq!(f2.pending_revision, 2);

    // 3. Complete task (retains two-phase receipt until explicit acknowledge).
    let comp = redacted
        .complete_decision(ui_task_ref.clone(), TestReply { ok: true })
        .await
        .expect("complete_decision");
    assert_eq!(comp.admission, "applied");
    let f3 = next_envelope(&mut obs.stream, "completed two-phase work").await;
    assert_eq!(f3.sequence, 2);
    assert_eq!(f3.view_revision, 2);
    assert_eq!(f3.revision, 3);
    assert_eq!(f3.pending_revision, 3);

    // 4. Out-of-commit `acknowledge` retires the two-phase receipt and emits a monotonic update.
    assert!(
        redacted
            .acknowledge(ui_task_ref.clone())
            .expect("acknowledge")
    );
    let f4 = next_envelope(&mut obs.stream, "out-of-commit acknowledge").await;
    assert_eq!(f4.sequence, 2);
    assert_eq!(f4.view_revision, 2);
    assert_eq!(f4.revision, 4);
    assert_eq!(f4.pending_revision, 4);

    // 5. Duplicate acknowledge is a no-op and emits nothing.
    assert!(
        !redacted
            .acknowledge(ui_task_ref)
            .expect("duplicate acknowledge")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(60), obs.stream.next())
            .await
            .is_err(),
        "duplicate acknowledge must not emit a spurious frame"
    );
    assert!(redacted.shutdown().await.clean);

    // Part B: Non-redacted host session (`start_host` with raw `observe`) also publishes
    // two-phase `acknowledge` updates on its unified ordered stream.
    let host_session = PublishedSession::start_host(
        Store::new(TestFeature::new()),
        Some("pane-host-2phase".into()),
        |v| v.generation,
        |view, pending, instance_id, session_id| {
            let items: Vec<Value> = pending
                .work
                .iter()
                .map(|(id, work)| {
                    json!({
                        "instance_id": instance_id,
                        "session_id": session_id,
                        "task_id": id.to_string(),
                        "work": work,
                    })
                })
                .collect();
            serde_json::to_string(&json!({
                "view": view,
                "pending_work": items,
            }))
        },
        HostWorkConfig {
            generation: |_| Some(1),
            classify: Some(classify_test_work),
            reserve: |_, _| 2,
            reply_slots: |_, _| 0,
            private_slots: |_| 0,
        },
        |_, _, _| async { unreachable!("host work only") },
    )
    .expect("start non-redacted host session");

    let mut host_obs = host_session
        .observe_initial_and_stream()
        .expect("observe non-redacted host session");
    host_session
        .dispatch_decision(TestIntent::EmitHostWork {
            tag: "surface_release".into(),
            two_phase: true,
        })
        .await
        .expect("dispatch host two-phase work");
    let hf1 = next_envelope(&mut host_obs.stream, "host enqueued").await;
    assert_eq!(
        (hf1.sequence, hf1.revision, hf1.pending_revision),
        (1, 1, 1)
    );

    let host_task = UiTaskRef {
        instance_id: host_session.instance_id().to_owned(),
        session_id: host_session.session_id().to_owned(),
        generation: 1,
        task_id: 1,
    };
    host_session
        .complete_decision(host_task.clone(), TestReply { ok: true })
        .await
        .expect("host complete_decision");
    let hf2 = next_envelope(&mut host_obs.stream, "host completed").await;
    assert_eq!(
        (hf2.sequence, hf2.revision, hf2.pending_revision),
        (2, 2, 2)
    );

    assert!(
        host_session
            .acknowledge(host_task)
            .expect("host acknowledge")
    );
    let hf3 = next_envelope(&mut host_obs.stream, "host acknowledge").await;
    assert_eq!(hf3.sequence, 2);
    assert_eq!(hf3.view_revision, 2);
    assert_eq!(hf3.revision, 3);
    assert_eq!(hf3.pending_revision, 3);

    assert!(host_session.shutdown().await.clean);
}

#[tokio::test]
async fn reusing_pane_id_allocates_fresh_uuidv7_instance_id_and_terminates_old_stream() {
    let pane_id = "pane-media-reuse";
    let registry = PaneInstanceRegistry::new();

    let s1 = PublishedSession::start_plain(
        Store::new(TestFeature::new()),
        Some(pane_id.into()),
        |v| v.generation,
        |_, _, _| async { unreachable!() },
    )
    .expect("start pane session 1");
    let id1 = s1.instance_id().to_owned();
    assert_eq!(
        uuid::Uuid::parse_str(&id1)
            .expect("valid uuid")
            .get_version_num(),
        7,
        "instance_id must be UUIDv7"
    );
    assert_eq!(s1.session_id(), pane_id);
    assert!(registry.install(pane_id, s1.clone()).unwrap().is_none());

    let mut obs1 = s1.observe_with_facts().expect("observe s1");
    assert_eq!(obs1.initial.instance_id, id1);

    // Reusing the same `pane_id` with the SAME `instance_id` is rejected.
    let dup_err = registry
        .install(pane_id, s1.clone())
        .err()
        .expect("must reject same instance_id");
    assert!(matches!(dup_err, UiFfiError::FailedPrecondition { .. }));

    // Reopening the same `pane_id` allocates a fresh UUIDv7 `instance_id` and terminates s1's stream.
    let s2 = PublishedSession::start_plain(
        Store::new(TestFeature::new()),
        Some(pane_id.into()),
        |v| v.generation,
        |_, _, _| async { unreachable!() },
    )
    .expect("start pane session 2");
    let id2 = s2.instance_id().to_owned();
    assert_eq!(
        uuid::Uuid::parse_str(&id2)
            .expect("valid uuid")
            .get_version_num(),
        7
    );
    assert_ne!(
        id1, id2,
        "reused pane_id must receive a fresh UUIDv7 instance_id"
    );
    assert_eq!(s2.session_id(), pane_id);

    let replaced = registry
        .install(pane_id, s2.clone())
        .expect("install replacement pane")
        .expect("prior pane returned for drain");
    assert_eq!(replaced.instance_id(), id1);
    assert!(
        replaced.is_revoked(),
        "old instance must be revoked immediately on replacement"
    );
    assert_eq!(
        registry.active_instance_id(pane_id).as_deref(),
        Some(id2.as_str())
    );

    // Old stream and fact stream terminate immediately.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), obs1.stream.next())
            .await
            .expect("old state stream must terminate promptly")
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), obs1.facts.next())
            .await
            .expect("old fact stream must terminate promptly")
            .is_none()
    );

    // Late task confirmation carrying old `instance_id` MUST be rejected by the new instance.
    let stale_task = UiTaskRef {
        instance_id: id1,
        session_id: pane_id.into(),
        generation: 1,
        task_id: 1,
    };
    assert!(
        s2.complete_decision(stale_task, TestReply { ok: true })
            .await
            .is_err(),
        "new pane instance must reject late UiTaskRef from retired instance_id"
    );

    // Replacement stream delivers ordered frames under `id2`.
    let mut obs2 = s2.observe_initial_and_stream().expect("observe s2");
    assert_eq!(obs2.initial.instance_id, id2);
    let dec = s2
        .dispatch_decision(TestIntent::Bump("after-reopen".into()))
        .await
        .expect("dispatch on s2");
    assert_eq!(dec.instance_id, id2);
    let next2 = next_envelope(&mut obs2.stream, "s2 bump").await;
    assert_eq!(next2.instance_id, id2);
    assert_eq!(next2.revision, 1);

    assert!(replaced.shutdown().await.clean);
    assert!(s2.shutdown().await.clean);
}

#[tokio::test]
async fn revocation_halts_delivery_before_drain_and_gap_recovery_validates_instance_id() {
    let authority = ClaimAuthority::new();
    let token = authority.token();
    let session = PublishedSession::start_redacted_host(
        Store::new(TestFeature::new()),
        Some("pane-revoke-test".into()),
        |v| v.generation,
        classify_test_work,
        authority,
        |view, pending| {
            serde_json::to_string(&json!({
                "counter": view.counter,
                "label": view.label,
                "pending_count": pending.len(),
            }))
        },
    )
    .expect("start redacted session");

    let live_id = session.instance_id().to_owned();
    let mut full_obs = session.observe_with_facts().expect("observe_with_facts");
    assert_eq!(full_obs.initial.event_cursor, 0);

    // Fact-only commit advances `event_cursor` without changing view_revision.
    let fact_dec = session
        .dispatch_decision(TestIntent::EmitFactOnly("ping".into()))
        .await
        .expect("emit fact only");
    assert_eq!(fact_dec.event_cursor, 1);
    assert_eq!(fact_dec.view_revision, 0);
    let fact = tokio::time::timeout(Duration::from_secs(2), full_obs.facts.next())
        .await
        .expect("fact timeout")
        .expect("fact item")
        .expect("fact ok");
    assert_eq!(fact.cursor, 1);
    assert_eq!(fact.kind, "fact_only");

    // Enqueue + claim work so engine cannot exit immediately until acknowledged.
    session
        .dispatch_decision(TestIntent::EmitHostWork {
            tag: "inflight".into(),
            two_phase: false,
        })
        .await
        .expect("enqueue inflight work");
    let _ = next_envelope(&mut full_obs.stream, "inflight enqueued").await;
    let claimed = session.claim_ready(&token).expect("claim inflight");
    let claimed_task = claimed[0].task;
    let _ = next_envelope(&mut full_obs.stream, "inflight claimed").await;

    // Gap recovery succeeds for the active `instance_id` and aligns `event_cursor` atomically.
    let mut recovered = session
        .recover_from_gap(&live_id)
        .expect("gap recovery for active instance_id must succeed");
    assert_eq!(recovered.initial.instance_id, live_id);
    assert_eq!(
        recovered.initial.event_cursor,
        session.counters().event_cursor
    );
    assert!(
        matches!(
            session.recover_from_gap("00000000-0000-7000-8000-000000000000"),
            Err(UiFfiError::Closed)
        ),
        "gap recovery for retired/mismatched instance_id must return Closed"
    );

    // Revoke MUST stop delivery FIRST, synchronously, BEFORE draining/cancelling the Engine.
    session.revoke();
    assert!(session.is_revoked());
    assert!(
        tokio::time::timeout(Duration::from_millis(200), full_obs.stream.next())
            .await
            .expect("stream must end immediately upon revoke before drain")
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), recovered.stream.next())
            .await
            .expect("recovered stream must end immediately upon revoke before drain")
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), full_obs.facts.next())
            .await
            .expect("facts stream must end immediately upon revoke before drain")
            .is_none()
    );
    assert!(matches!(session.snapshot(), Err(UiFfiError::Closed)));
    assert!(matches!(
        session.observe_initial_and_stream(),
        Err(UiFfiError::Closed)
    ));
    assert!(matches!(
        session.recover_from_gap(&live_id),
        Err(UiFfiError::Closed)
    ));
    let post_revoke_dec = session
        .dispatch_decision(TestIntent::Bump("post-revoke".into()))
        .await
        .expect("dispatch_decision after revoke returns closed decision");
    assert_eq!(post_revoke_dec.admission, "closed");

    // Underlying Engine can still be cleanly drained/settled after delivery stopped.
    let close_handle = session.begin_close_raw();
    assert!(session.acknowledge_cancelled_raw(claimed_task));
    assert!(close_handle.wait().await.is_clean());
}

#[test]
fn coordinator_root_registry_state_machine_enforces_strict_single_root_lifecycle() {
    struct FakeRoot {
        _name: &'static str,
    }

    let registry = Arc::new(CoordinatorRootRegistry::<FakeRoot>::new());
    let ws_a = "lib-1:ws-a";
    let ws_b = "lib-1:ws-b";

    assert_eq!(registry.phase(ws_a), CoordinatorRootPhase::Idle);

    // 1. Idle -> Opening(id1); concurrent open during Opening MUST fail with FailedPrecondition.
    let guard1 = registry
        .begin_open(ws_a)
        .expect("begin_open Idle -> Opening");
    let id1 = guard1.instance_id().to_owned();
    assert_eq!(
        registry.phase(ws_a),
        CoordinatorRootPhase::Opening {
            instance_id: id1.clone()
        }
    );
    assert!(matches!(
        registry.begin_open(ws_a),
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // Different workspace instance opens independently without conflict.
    let guard_b = registry
        .begin_open(ws_b)
        .expect("independent workspace opens");
    let root_b = Arc::new(FakeRoot { _name: "b" });
    let hook_b = guard_b.activate(&root_b).expect("activate ws-b");
    assert_eq!(
        registry.phase(ws_b),
        CoordinatorRootPhase::Active {
            instance_id: hook_b.instance_id().to_owned()
        }
    );

    // 2. Mid-init failure rollback: dropping guard1 restores Idle cleanly.
    drop(guard1);
    assert_eq!(registry.phase(ws_a), CoordinatorRootPhase::Idle);

    // 3. Reopen succeeds and activates: Idle -> Opening(id2) -> Active(id2).
    let guard2 = registry.begin_open(ws_a).expect("reopen after rollback");
    let id2 = guard2.instance_id().to_owned();
    assert_ne!(id1, id2);
    let root2 = Arc::new(FakeRoot { _name: "a-2" });
    let hook2 = guard2.activate(&root2).expect("activate root2");
    assert_eq!(
        registry.phase(ws_a),
        CoordinatorRootPhase::Active {
            instance_id: id2.clone()
        }
    );

    // Concurrent open while Active MUST fail with FailedPrecondition.
    assert!(matches!(
        registry.begin_open(ws_a),
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // Jumping directly Active -> Closed without Closing MUST fail.
    assert!(matches!(
        hook2.mark_closed(),
        Err(UiFfiError::FailedPrecondition { .. })
    ));
    // Wrong instance_id cannot transition to Closing.
    assert!(matches!(
        registry.register_closing(ws_a, &id1),
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // 4. Active -> Closing(id2); concurrent open while Closing MUST still be rejected!
    hook2.register_closing().expect("Active -> Closing");
    hook2.register_closing().expect("Closing is idempotent");
    assert_eq!(
        registry.phase(ws_a),
        CoordinatorRootPhase::Closing {
            instance_id: id2.clone()
        }
    );
    assert!(matches!(
        registry.begin_open(ws_a),
        Err(UiFfiError::FailedPrecondition { .. })
    ));
    assert!(
        registry.active_handle(ws_a).is_none(),
        "Closing root must not appear as Active"
    );

    // Wrong instance_id cannot mark Closed.
    assert!(matches!(
        registry.mark_closed(ws_a, &id1),
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // 5. Closing(id2) -> Closed; ONLY NOW may a new root open!
    hook2.mark_closed().expect("Closing -> Closed");
    hook2.mark_closed().expect("Closed is idempotent");
    assert_eq!(
        registry.phase(ws_a),
        CoordinatorRootPhase::Closed {
            last_instance_id: Some(id2.clone())
        }
    );

    // 6. Mid-init rollback from Closed restores Closed { last_instance_id: Some(id2) }.
    let guard3_fail = registry.begin_open(ws_a).expect("begin_open after Closed");
    let id3_fail = guard3_fail.instance_id().to_owned();
    assert_ne!(id2, id3_fail);
    guard3_fail.rollback();
    assert_eq!(
        registry.phase(ws_a),
        CoordinatorRootPhase::Closed {
            last_instance_id: Some(id2.clone())
        }
    );

    // 7. Subsequent open succeeds with a fresh instance_id.
    let guard3 = registry
        .begin_open(ws_a)
        .expect("open after rollback from Closed");
    let id3 = guard3.instance_id().to_owned();
    assert_ne!(id2, id3);
    let root3 = Arc::new(FakeRoot { _name: "a-3" });
    let _hook3 = guard3.activate(&root3).expect("activate root3");
    assert_eq!(
        registry.phase(ws_a),
        CoordinatorRootPhase::Active { instance_id: id3 }
    );
}

#[cfg(unix)]
#[tokio::test]
async fn app_open_coordinator_enforces_single_root_rollback_and_reopen_after_closed() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use trove_ffi::{TroveLibrary, TroveUiApp, UiStoragePort};

    struct FailOnceStoragePort {
        fail_load: AtomicBool,
    }

    impl UiStoragePort for FailOnceStoragePort {
        fn load(&self, _namespace: String, _key: String) -> Result<Option<String>, UiFfiError> {
            if self.fail_load.load(Ordering::Acquire) {
                Err(UiFfiError::Unavailable {
                    message: "injected journal load failure".into(),
                })
            } else {
                Ok(None)
            }
        }

        fn save(
            &self,
            _namespace: String,
            _key: String,
            _payload: Option<String>,
        ) -> Result<(), UiFfiError> {
            Ok(())
        }

        fn compare_and_swap(
            &self,
            _namespace: String,
            _key: String,
            _expected: Option<String>,
            _next: Option<String>,
        ) -> Result<bool, UiFfiError> {
            Ok(true)
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("lib").display().to_string();
    let library = TroveLibrary::initialize_local(root, "ws-single-root".into())
        .await
        .expect("initialize local library");
    let app = TroveUiApp::from_library(library.clone(), "node-single-root".into(), None)
        .expect("create TroveUiApp");

    assert_eq!(app.coordinator_root_phase(), CoordinatorRootPhase::Idle);

    // 1. Mid-init failures (validation + storage load) MUST roll back cleanly to Idle.
    assert!(matches!(
        app.open_coordinator(None, Some("   ".into())).await,
        Err(UiFfiError::InvalidInput { .. })
    ));
    assert_eq!(app.coordinator_root_phase(), CoordinatorRootPhase::Idle);

    assert!(matches!(
        app.open_coordinator(Some("{not-valid-json".into()), None)
            .await,
        Err(UiFfiError::InvalidInput { .. })
    ));
    assert_eq!(app.coordinator_root_phase(), CoordinatorRootPhase::Idle);

    let port = Arc::new(FailOnceStoragePort {
        fail_load: AtomicBool::new(true),
    });
    app.attach_storage_port(port.clone())
        .expect("attach storage port");
    assert!(
        app.open_coordinator(None, None).await.is_err(),
        "failing storage load must fail closed"
    );
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Idle,
        "mid-init failure must roll slot back to Idle"
    );

    // 2. Concurrent `open_coordinator` calls: strictly one succeeds, the other gets FailedPrecondition.
    port.fail_load.store(false, Ordering::Release);
    let (r1, r2) = tokio::join!(
        app.open_coordinator(None, None),
        app.open_coordinator(None, None),
    );
    let (coord1, rejected) = match (r1, r2) {
        (Ok(c), Err(e)) | (Err(e), Ok(c)) => (c, e),
        (Ok(_), Ok(_)) => panic!("concurrent open_coordinator spawned two live roots!"),
        (Err(e1), Err(e2)) => panic!("both concurrent open_coordinator calls failed: {e1}, {e2}"),
    };
    assert!(
        matches!(rejected, UiFfiError::FailedPrecondition { .. }),
        "concurrent open must fail with FailedPrecondition, got: {rejected:?}"
    );
    let id1 = match app.coordinator_root_phase() {
        CoordinatorRootPhase::Active { instance_id } => instance_id,
        other => panic!("expected Active phase, got {other:?}"),
    };

    // 3. Another open while Active is strictly rejected.
    assert!(matches!(
        app.open_coordinator(None, None).await,
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // 4. Transition to Closing: reopen MUST STILL be rejected until CloseBarrier finishes -> Closed!
    app.register_coordinator_closing(&id1)
        .expect("register_coordinator_closing");
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Closing {
            instance_id: id1.clone()
        }
    );
    assert!(matches!(
        app.open_coordinator(None, None).await,
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // Complete CloseBarrier and mark Closed.
    assert!(coord1.close().await.clean, "coord1 close must be clean");
    app.mark_coordinator_closed(&id1)
        .expect("mark_coordinator_closed");
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Closed {
            last_instance_id: Some(id1.clone())
        }
    );

    // 5. Reopening ONLY AFTER Closed succeeds cleanly with a fresh instance_id.
    let coord2 = app
        .open_coordinator(None, None)
        .await
        .expect("reopen after Closed must succeed");
    let id2 = match app.coordinator_root_phase() {
        CoordinatorRootPhase::Active { instance_id } => instance_id,
        other => panic!("expected Active phase after reopen, got {other:?}"),
    };
    assert_ne!(id1, id2);

    // 6. `app.close()` while `coord2` is still live drains it cleanly through Closing -> Closed.
    assert!(app.close().await.clean, "app close must be clean");
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Closed {
            last_instance_id: Some(id2)
        }
    );
    drop(coord2);
    assert!(library.close().await.first_error.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn r3_portable_management_publishes_out_of_commit_claim_on_unified_states_stream() {
    use trove_ffi::{TroveLibrary, TroveUiApp, UiSnapshotEnvelope};
    use trove_ui::SubscriptionOpsIntent;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("lib-r3-subs").display().to_string();
    let library = TroveLibrary::initialize_local(root, "ws-r3-subs".into())
        .await
        .expect("initialize local library");
    let app = TroveUiApp::from_library(library.clone(), "node-r3-subs".into(), None)
        .expect("create TroveUiApp");
    app.set_management_authorization(true, false, Some("node-r3-subs".into()))
        .await
        .expect("authorize local management");

    let mgmt = app
        .open_portable_management(Some("node-r3-subs".into()))
        .expect("open_portable_management");
    let mut states = mgmt.states_json();
    let initial_raw = tokio::time::timeout(Duration::from_secs(3), states.next())
        .await
        .expect("initial mgmt timeout")
        .expect("initial mgmt stream open")
        .expect("initial mgmt stream ok");
    let initial: UiSnapshotEnvelope = serde_json::from_str(&initial_raw).expect("parse initial");
    assert_eq!(initial.pending_revision, 0);

    // Enqueue host work via Store commit.
    let _ = mgmt
        .dispatch_subscriptions_json(
            serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups)
                .expect("serialize intent"),
        )
        .await
        .expect("dispatch LoadProviderGroups");
    let after_dispatch_raw = tokio::time::timeout(Duration::from_secs(3), states.next())
        .await
        .expect("post-dispatch mgmt timeout")
        .expect("post-dispatch mgmt stream open")
        .expect("post-dispatch mgmt stream ok");
    let after_dispatch: UiSnapshotEnvelope =
        serde_json::from_str(&after_dispatch_raw).expect("parse post-dispatch");
    assert!(after_dispatch.pending_revision >= 1);

    // Out-of-commit claim via `claim_ready_json` MUST emit a monotonic ordered frame.
    let claimed_json = mgmt
        .claim_ready_json("subscriptions".into())
        .expect("claim_ready_json");
    let claimed: Value = serde_json::from_str(&claimed_json).expect("parse claimed");
    assert!(
        !claimed.as_array().expect("claimed array").is_empty(),
        "expected claimed subscription work"
    );

    let after_claim_raw = tokio::time::timeout(Duration::from_secs(3), states.next())
        .await
        .expect("post-claim mgmt timeout")
        .expect("post-claim mgmt stream open")
        .expect("post-claim mgmt stream ok");
    let after_claim: UiSnapshotEnvelope =
        serde_json::from_str(&after_claim_raw).expect("parse post-claim");
    assert_eq!(after_claim.instance_id, after_dispatch.instance_id);
    assert_eq!(after_claim.sequence, after_dispatch.sequence);
    assert_eq!(after_claim.view_revision, after_dispatch.view_revision);
    assert!(after_claim.revision > after_dispatch.revision);
    assert!(after_claim.pending_revision > after_dispatch.pending_revision);

    drop(states);
    let _ = mgmt.close().await;
    let _ = app.close().await;
    assert!(library.close().await.first_error.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn p1_02_repeated_close_of_retired_coordinator_never_corrupts_replacement_root() {
    use trove_ffi::{TroveLibrary, TroveUiApp};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("lib-p1-02").display().to_string();
    let library = TroveLibrary::initialize_local(root, "ws-p1-02".into())
        .await
        .expect("init local library");
    let app = TroveUiApp::from_library(library.clone(), "node-p1-02".into(), None)
        .expect("create TroveUiApp");

    // 1. Open A -> Close A
    let coord_a = app.open_coordinator(None, None).await.expect("open A");
    let id_a = match app.coordinator_root_phase() {
        CoordinatorRootPhase::Active { instance_id } => instance_id,
        other => panic!("expected Active(A), got {other:?}"),
    };
    assert!(coord_a.close().await.clean, "A close must be clean");
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Closed {
            last_instance_id: Some(id_a)
        }
    );

    // 2. Open replacement root B
    let coord_b = app.open_coordinator(None, None).await.expect("open B");
    let id_b = match app.coordinator_root_phase() {
        CoordinatorRootPhase::Active { instance_id } => instance_id,
        other => panic!("expected Active(B), got {other:?}"),
    };

    // 3. Call `A.close()` AGAIN -> B MUST remain Active and still receive permission broadcasts!
    assert!(coord_a.close().await.clean, "repeated A.close() idempotent");
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Active {
            instance_id: id_b.clone()
        },
        "P1-02: repeated close of retired coordinator A MUST NOT corrupt replacement root B!"
    );

    // 4. Broadcast live permission change -> B MUST receive read-only ceiling update!
    let mut ac_stream = coord_b.action_center_states_json();
    let _initial = ac_stream.next().await.unwrap().unwrap();
    app.set_read_only_ceiling(true)
        .await
        .expect("set_read_only_ceiling(true)");
    let updated_ac = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Ok(env_raw)) = ac_stream.next().await {
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_raw).unwrap();
            let val: Value = serde_json::from_str(&env.json).unwrap();
            if val["read_only_ceiling"].as_bool() == Some(true) {
                return val;
            }
        }
        panic!("B stream closed before receiving read_only_ceiling broadcast");
    })
    .await
    .expect("P1-02: replacement root B must still receive live permission broadcasts");
    assert_eq!(updated_ac["read_only_ceiling"].as_bool(), Some(true));
    drop(ac_stream);

    assert!(coord_b.close().await.clean);
    assert!(app.close().await.clean);
    assert!(library.close().await.first_error.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn p1_03_dropping_coordinator_handle_without_close_still_drains_engines_and_barrier_on_app_close()
 {
    use trove_ffi::{TroveLibrary, TroveUiApp};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("lib-p1-03").display().to_string();
    let library = TroveLibrary::initialize_local(root, "ws-p1-03".into())
        .await
        .expect("init local library");
    let app = TroveUiApp::from_library(library.clone(), "node-p1-03".into(), None)
        .expect("create TroveUiApp");

    let coord = app.open_coordinator(None, None).await.expect("open coord");
    let id = match app.coordinator_root_phase() {
        CoordinatorRootPhase::Active { instance_id } => instance_id,
        other => panic!("expected Active, got {other:?}"),
    };
    coord
        .reconcile_panes_json()
        .await
        .expect("reconcile initial panes");

    // Hold live observation streams to prove underlying engines actually stop on Drop + app.close()!
    let mut ws_stream = coord.workspace_states_json();
    let mut ac_stream = coord.action_center_states_json();
    let _ = ws_stream.next().await.unwrap().unwrap();
    let _ = ac_stream.next().await.unwrap().unwrap();

    // Drop `TroveUiCoordinatorHandle` WITHOUT calling `.close()`!
    drop(coord);

    // Call `app.close()` -> MUST join the retained CoordinatorDrainEndpoint, stop engines, and close slot!
    let app_report = app.close().await;
    assert!(
        app_report.clean,
        "P1-03: app.close() after dropped coordinator handle must drain cleanly: {app_report:?}"
    );
    assert_eq!(
        app.coordinator_root_phase(),
        CoordinatorRootPhase::Closed {
            last_instance_id: Some(id)
        }
    );

    // Verify underlying engines actually stopped (streams terminate cleanly, not left alive)!
    tokio::time::timeout(Duration::from_secs(2), async {
        while ws_stream.next().await.is_some() {}
        while ac_stream.next().await.is_some() {}
    })
    .await
    .expect("P1-03: coordinator engines must be stopped after handle drop + app.close()");

    assert!(library.close().await.first_error.is_none());
}
