//! Metric oracles are fixed here, independently of the replay snapshots.
use super::*;

#[test]
fn cancel_is_counted_only_on_the_transition_into_cancelled() {
    let mut log = recording(ViewEditorSession::for_new_spec(
        preset_spec("rated"),
        EditorPermissions::full_local(),
    ));
    assert_eq!(
        log.send(ViewEditorIntent::Cancel).metrics,
        [ViewEditorMetric::Cancelled]
    );
    assert!(log.send(ViewEditorIntent::Cancel).metrics.is_empty());
    assert!(log.send(ViewEditorIntent::Reopen).metrics.is_empty());
    assert_eq!(
        log.send(ViewEditorIntent::Cancel).metrics,
        [ViewEditorMetric::Cancelled]
    );
    log.finish().verify().unwrap();
}

#[test]
fn pending_and_unknown_commands_do_not_count_as_failed_or_reconciled() {
    let mut log = recording(ActionCenter::new());
    let rate = |name: &str| ActionIntent::RateWork {
        command_id: name.into(),
        work_id: "one".into(),
        binding_id: None,
        expected_version: Some(ver(1)),
        previous_rating100: None,
        input: WorkRatingInput::Clear,
        active_filter_may_exclude: false,
    };
    let _ = log.send(ActionIntent::SetReadOnlyCeiling { read_only: true });
    let refused = log.send(rate("refused"));
    assert!(matches!(
        &refused.step.facts[..],
        [ActionFact::CommandRejected { .. }]
    ));
    assert!(refused.step.effects.is_empty() && refused.metrics.is_empty());
    let _ = log.send(ActionIntent::SetReadOnlyCeiling { read_only: false });
    let request = log.send(rate("test"));
    assert_eq!(request.metrics, [ActionMetric::CommandDispatched]);
    let lost = log.receive(
        only_task(&request.step.effects),
        ActionReply::Failed {
            command_id: "test".into(),
            error: UiError::new(UiErrorCode::OutcomeUnknown, "test"),
        },
    );
    assert_eq!(lost.metrics, [ActionMetric::CommandUnknown]);
    for (outcome, expected) in [
        (ReconcileOutcome::StillPending, ActionMetric::CommandUnknown),
        (
            ReconcileOutcome::Unknown {
                reason: "test".into(),
            },
            ActionMetric::CommandUnknown,
        ),
        (
            ReconcileOutcome::ConfirmedNotApplied,
            ActionMetric::CommandReconciled,
        ),
    ] {
        let read = log.send(ActionIntent::ReconcilePending);
        assert!(read.metrics.is_empty());
        let done = log.receive(
            only_task(&read.step.effects),
            ActionReply::Reconciled {
                command_id: "test".into(),
                outcome,
            },
        );
        assert_eq!(done.metrics, [expected]);
    }
    log.finish().verify().unwrap();
}

#[test]
fn switching_workspace_is_not_an_authentication_failure() {
    let mut log = recording(ConnectionSession::new("node", "before"));
    let switch = log.send(ConnectionIntent::SwitchWorkspace {
        node_id: "node".into(),
        workspace_id: "after".into(),
    });
    assert!(switch.metrics.is_empty());
    let disconnected = log.receive(
        only_task(&switch.step.effects),
        ConnectionReply::RouteFailed {
            route_generation: switch.view.route_generation,
            phase: ConnectionPhase::Offline,
            error: UiError::unavailable("offline"),
        },
    );
    assert_eq!(disconnected.metrics, [ConnectionMetric::Disconnected]);
    let started = log.send(ConnectionIntent::BeginReconnect);
    assert_eq!(started.metrics, [ConnectionMetric::Reconnecting]);
    let denied = log.receive(
        only_task(&started.step.effects),
        ConnectionReply::RouteFailed {
            route_generation: started.view.route_generation,
            phase: ConnectionPhase::Unauthorized,
            error: UiError::new(UiErrorCode::Unauthenticated, "gone"),
        },
    );
    assert_eq!(denied.metrics, [ConnectionMetric::Unauthorized]);
    let _ = log.send(ConnectionIntent::Close);
    assert!(
        log.send(ConnectionIntent::BeginReconnect)
            .metrics
            .is_empty()
    );
    log.finish().verify().unwrap();
}

#[test]
fn empty_pressure_is_not_reclamation() {
    let mut store = Store::new(ThumbnailWindowSession::default());
    let empty = store.send(ThumbnailIntent::ApplyBudgetPressure);
    assert!(empty.step.effects.is_empty() && empty.metrics.is_empty());
    assert!(
        store
            .send(ThumbnailIntent::ApplyBudgetPressure)
            .metrics
            .is_empty()
    );
}

#[test]
fn a_write_receipt_ignored_by_the_closed_subscription_session_is_not_a_mutation() {
    let request = || SubscriptionOpsIntent::ToggleEnabled {
        command_id: "toggle".into(),
        subscription_id: "s".into(),
        enabled: true,
        clear_credential_pause: false,
    };
    let row = SubscriptionRowState {
        subscription_id: "s".into(),
        revision: 2,
        draft: sample_subscription_draft("provider-a", "a", "target"),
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
        run_history: vec![],
    };
    for closed in [false, true] {
        let mut store = Store::new(SubscriptionOps::new("node", "ws"));
        let id = only_task(&store.send(request()).step.effects);
        if closed {
            let _ = store.send(SubscriptionOpsIntent::Close);
        }
        let done = store.receive(
            id,
            SubscriptionOpsReply::SubscriptionUpserted {
                entry: Box::new(row.clone()),
            },
        );
        assert_eq!(
            done.metrics,
            if closed {
                vec![]
            } else {
                vec![SubscriptionOpsMetric::SubscriptionMutated]
            }
        );
        assert!(store.pending().is_empty());
    }
}
