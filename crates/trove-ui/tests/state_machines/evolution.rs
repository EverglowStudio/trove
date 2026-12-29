//! Synthetic recordings. These fixtures declare the product outcomes independently of replay.

use super::*;
use rust_state::{Recorder, TaskId, TransitionOf};
use std::num::NonZeroUsize;

fn recording<S: Feature + Clone>(state: S) -> Recorder<S>
where
    TransitionOf<S>: Clone,
{
    Recorder::new(state, NonZeroUsize::new(64).unwrap())
}

fn only_task<W: std::fmt::Debug>(effects: &[Effect<W>]) -> TaskId {
    let [Effect::Run { id, .. }] = effects else {
        panic!("expected one request, got {effects:?}")
    };
    *id
}

#[test]
fn each_close_request_rejects_the_other_four_receipts_and_can_still_complete() {
    use MediaStageClosePhase as P;
    use MediaStageReply as R;
    let stages = [
        (P::DrainingReads, R::ReadsDrained { error: None }),
        (P::StoppingAudio, R::AudioStopped { error: None }),
        (P::ReleasingSurfaces, R::SurfacesReleased { error: None }),
        (
            P::AwaitingBackendAck,
            R::BackendClosed {
                acknowledged: true,
                error: None,
            },
        ),
        (P::AwaitingRustClose, R::RustReaderClosed { error: None }),
    ];
    let mut log = recording(MediaStageSession::new("test-pane"));
    let mut next = log.send(MediaStageIntent::Close);
    let mut rejected = 0;
    for (i, (phase, correct)) in stages.iter().enumerate() {
        assert_eq!(next.view.close_phase, *phase);
        let id = only_task(&next.step.effects);
        for (j, (_, wrong)) in stages.iter().enumerate() {
            if i == j {
                continue;
            }
            let invalid = log.receive(id, wrong.clone());
            assert_eq!(invalid.step.admission, Admission::InvalidReply);
            assert_eq!(invalid.view.close_phase, *phase);
            assert!(
                invalid.step.facts.is_empty()
                    && invalid.step.effects.is_empty()
                    && invalid.metrics.is_empty()
            );
            rejected += 1;
        }
        next = log.receive(id, correct.clone());
        assert_eq!(next.step.admission, Admission::Applied);
        assert_eq!(
            log.receive(id, correct.clone()).step.admission,
            Admission::Stale
        );
    }
    assert_eq!(rejected, 20);
    let P::Closed { report } = next.view.close_phase else {
        panic!("reader remained open")
    };
    assert!(report.is_clean());
    assert_eq!(next.metrics, [MediaStageMetric::Closed]);
    assert!(log.send(MediaStageIntent::Close).metrics.is_empty());
    log.finish().verify().unwrap();
}

#[test]
fn unacknowledged_backend_exposes_unreleased_reader_and_all_prior_errors() {
    let mut log = recording(MediaStageSession::new("test-pane"));
    let mut next = log.send(MediaStageIntent::Close);
    for reply in [
        MediaStageReply::ReadsDrained {
            error: Some(UiError::unavailable("read")),
        },
        MediaStageReply::AudioStopped {
            error: Some(UiError::unavailable("audio")),
        },
        MediaStageReply::SurfacesReleased {
            error: Some(UiError::unavailable("surface")),
        },
        MediaStageReply::BackendClosed {
            acknowledged: false,
            error: None,
        },
    ] {
        next = log.receive(only_task(&next.step.effects), reply);
    }
    assert!(next.step.effects.is_empty());
    let MediaStageClosePhase::Closed { report } = next.view.close_phase else {
        panic!("missing shared close report")
    };
    assert!(report.skipped_rust_reader_close);
    assert!(!report.is_clean());
    assert_eq!(
        report.read_errors.len() + report.cleanup_errors.len() + report.backend_errors.len(),
        4
    );
    log.finish().verify().unwrap();
}

#[test]
fn thumbnail_delivery_is_bound_to_original_request_and_lease_until_acknowledged() {
    let request = ThumbnailRequest {
        key: ThumbnailKey {
            file_hash: "test-hash".into(),
            derivation_kind: ThumbnailDerivationKind::ImagePreview,
            pixel_tier: ThumbnailPixelTier::Small,
        },
        file_id: "test-file".into(),
        expected_size: 32,
    };
    let viewport = |generation, show: bool| ThumbnailIntent::SetViewport {
        viewport_id: "vp".into(),
        generation,
        visible: if show { vec![request.clone()] } else { vec![] },
        prefetch: vec![],
    };
    let decode = |generation, lease: &str| ThumbnailReply::Decoded {
        key: request.key.clone(),
        generation,
        lease_id: lease.into(),
        decoded_bytes: 64,
        cache_bytes: 0,
    };
    let release = |lease: &str| ThumbnailReply::LeaseReleased {
        lease_id: lease.into(),
    };
    let mut log = recording(ThumbnailWindowSession::new("vp", ResourceBudget::default()));
    let first = only_task(&log.send(viewport(1, true)).step.effects);
    for wrong in [
        release("first"),
        decode(2, "first"),
        ThumbnailReply::CacheEvicted {
            key: request.key.clone(),
        },
    ] {
        let rejected = log.receive(first, wrong);
        assert_eq!(rejected.step.admission, Admission::InvalidReply);
        assert!(rejected.metrics.is_empty());
        assert_eq!(rejected.view.in_flight_visible, 1);
        assert!(rejected.view.ready_leases.is_empty());
    }
    let ready = log.receive(first, decode(1, "first"));
    assert_eq!(ready.metrics, [ThumbnailMetric::Decoded]);
    assert_eq!(ready.view.ready_leases[&request.key].lease_id, "first");
    let old_release = only_task(&log.send(viewport(2, false)).step.effects);
    let replacement = only_task(&log.send(viewport(3, true)).step.effects);
    assert_eq!(
        log.receive(replacement, decode(3, "first")).step.admission,
        Admission::InvalidReply
    );
    let replaced = log.receive(replacement, decode(3, "replacement"));
    assert_eq!(
        replaced.view.ready_leases[&request.key].lease_id,
        "replacement"
    );
    assert_eq!(
        log.receive(old_release, release("replacement"))
            .step
            .admission,
        Admission::InvalidReply
    );
    assert_eq!(replaced.metrics, [ThumbnailMetric::Decoded]);
    let old_done = log.receive(old_release, release("first"));
    assert!(old_done.metrics.is_empty());
    assert_eq!(
        old_done.view.ready_leases[&request.key].lease_id,
        "replacement"
    );
    assert_eq!(
        log.receive(old_release, release("first")).step.admission,
        Admission::Stale
    );
    let second_release = only_task(&log.send(viewport(4, false)).step.effects);
    let _ = log.receive(second_release, release("replacement"));
    let cancelled = only_task(&log.send(viewport(5, true)).step.effects);
    let empty = log.send(viewport(6, false));
    assert!(
        empty
            .step
            .effects
            .contains(&Effect::Cancel { id: cancelled })
    );
    let late = log.receive(cancelled, decode(5, "retained-by-host"));
    assert_eq!(late.step.admission, Admission::Stale);
    assert!(late.view.ready_leases.is_empty() && late.step.effects.is_empty());
    log.finish().verify().unwrap();
}

#[test]
fn save_as_generation_happens_before_recording_and_retry_reuses_the_same_work() {
    for explicit in [None, Some("explicit".to_string())] {
        let mut log = recording(ViewEditorSession::for_new_spec(
            preset_spec("rated"),
            EditorPermissions::full_local(),
        ));
        let expected = explicit.as_deref().unwrap_or("allocated");
        let intent = ViewEditorIntent::SaveAs {
            new_name: "Test Copy".into(),
            command_id: explicit.clone(),
        }
        .prepare_save_as(None, || {
            assert!(explicit.is_none());
            "allocated".into()
        });
        let tx = log.send(intent);
        let first = only_task(&tx.step.effects);
        let Effect::Run { work, .. } = &tx.step.effects[0] else {
            unreachable!()
        };
        assert!(matches!(work,ViewEditorWork::SaveAsView{command_id,..} if command_id==expected));
        let dropped = log.receive(
            first,
            ViewEditorReply::SaveFailed {
                error: UiError::unavailable("disconnected"),
            },
        );
        assert!(dropped.metrics.is_empty());
        let pending = dropped.view.pending_save_as.as_ref().unwrap();
        assert!(pending.awaiting_reconcile);
        assert_eq!(pending.command_id, expected);
        let retry = log.send(
            ViewEditorIntent::SaveAs {
                new_name: "Test Copy".into(),
                command_id: None,
            }
            .prepare_save_as(Some(pending), || panic!("unexpected allocation")),
        );
        assert!(matches!(&retry.step.effects[..], [Effect::Run{work:again,..}] if again==work));
        let retry_id = only_task(&retry.step.effects);
        let saved = log.receive(
            retry_id,
            ViewEditorReply::SavedAs {
                record: Box::new(ViewRecord {
                    item_id: "definitive-copy".into(),
                    spec: pending.spec.clone(),
                    enabled: true,
                }),
                new_version: ver(6),
            },
        );
        assert_eq!(saved.metrics, [ViewEditorMetric::SavedAs]);
        let receipt = saved.view.saved_as_receipt.as_ref().unwrap();
        assert_eq!(receipt.command_id, expected);
        assert_eq!(receipt.record.item_id, "definitive-copy");
        assert!(saved.view.pending_save_as.is_none());
        assert!(
            matches!(&saved.step.facts[..], [ViewEditorFact::SavedAsNewView {
            command_id, item_id, ..
        }] if command_id == expected && item_id == "definitive-copy")
        );
        log.finish().verify().unwrap();
    }
}

#[test]
fn paid_sync_absolute_deadline_is_idle_driven_sticky_and_replayable() {
    const END: u64 = 1_900_000_000_000;
    const ACCOUNT: &str = "01950000-0000-7000-8000-0000000000a1";
    let mut log = recording(SubscriptionOps::new("node-1", "ws-1"));
    let groups = only_task(
        &log.send(SubscriptionOpsIntent::LoadProviderGroups)
            .step
            .effects,
    );
    let _ = log.receive(
        groups,
        SubscriptionOpsReply::ProviderGroupsLoaded {
            node_id: None,
            groups: vec![sample_provider_group("provider-a", vec![(ACCOUNT, true)])],
        },
    );
    let load = || SubscriptionOpsIntent::RequestPaidSyncPreview {
        provider_id: "provider-a".into(),
        account_id: ACCOUNT.into(),
        route: RouteChoiceValue::Direct,
    };
    let loaded = |id: &str, sample| SubscriptionOpsReply::PaidSyncPreviewLoaded {
        sampled_unix_ms: sample,
        preview: Box::new(PaidSyncPreviewState {
            preview_id: id.into(),
            node_id: "node-1".into(),
            workspace_id: "ws-1".into(),
            provider: "provider-a".into(),
            account_id: ACCOUNT.into(),
            batch_id: "batch".into(),
            rule_version: 1,
            created_at_ms: END - 100,
            expires_at_ms: END,
            complete: true,
            is_expired: false,
            can_apply_pause_missing: true,
            incomplete_reason: None,
            indeterminate_count: 0,
            warnings: vec![],
            items: vec![],
            added_count: 1,
            existing_count: 0,
            conflict_count: 0,
            may_pause_count: 0,
            last_receipt: None,
        }),
    };
    let tick = |id: &str, now: u64| SubscriptionOpsIntent::PreviewClock {
        preview_id: id.into(),
        expires_at_ms: END,
        sampled_unix_ms: Some(now),
    };
    let first = only_task(&log.send(load()).step.effects);
    let shown = log.receive(first, loaded("one", Some(END - 2)));
    assert!(
        shown
            .view
            .paid_sync_preview
            .unwrap()
            .can_apply_pause_missing
    );
    for (now, expired) in [
        (END - 1, false),
        (END, true),
        (END + 1, true),
        (END - 10, true),
    ] {
        let tx = log.send(tick("one", now));
        let preview = tx.view.paid_sync_preview.unwrap();
        assert_eq!(preview.is_expired, expired);
        assert_eq!(preview.can_apply_pause_missing, !expired);
    }
    let second = only_task(&log.send(load()).step.effects);
    let _ = log.receive(second, loaded("two", Some(END - 2)));
    let old = log.send(tick("one", END + 3));
    assert!(old.metrics.is_empty());
    assert!(!old.view.paid_sync_preview.unwrap().is_expired);
    let expired = log.send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
        sampled_unix_ms: Some(END),
        command_id: "cmd".into(),
        preview_id: "two".into(),
        account_id: ACCOUNT.into(),
        pause_missing: false,
    });
    assert!(expired.step.effects.is_empty());
    assert!(matches!(
        &expired.step.facts[..],
        [SubscriptionOpsFact::PaidSyncRejected { .. }]
    ));
    let ready = only_task(&log.send(load()).step.effects);
    let _ = log.receive(ready, loaded("queued", Some(END - 1)));
    let command = log.send(SubscriptionOpsIntent::ConfirmApplyPaidSync {
        sampled_unix_ms: Some(END - 1),
        command_id: "queued-command".into(),
        preview_id: "queued".into(),
        account_id: ACCOUNT.into(),
        pause_missing: false,
    });
    assert!(command.metrics.is_empty());
    let job = only_task(&command.step.effects);
    let rejected = |sample| SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
        command_id: "queued-command".into(),
        preview_id: "queued".into(),
        expires_at_ms: END,
        rule_version: 1,
        sampled_unix_ms: sample,
    };
    let premature = log.receive(job, rejected(Some(END - 1)));
    assert_eq!(premature.step.admission, Admission::InvalidReply);
    assert!(premature.metrics.is_empty());
    let late = log.receive(job, rejected(Some(END)));
    assert!(late.metrics.is_empty());
    assert!(late.view.paid_sync_preview.unwrap().is_expired);
    assert!(late.view.in_flight_paid_sync_applies.is_empty());
    assert!(matches!(
        &late.step.facts[..],
        [SubscriptionOpsFact::PaidSyncRejected { .. }]
    ));
    let third = only_task(&log.send(load()).step.effects);
    let missing = log.receive(third, loaded("three", None));
    assert!(missing.view.paid_sync_preview.unwrap().is_expired);
    log.finish().verify().unwrap();
}

#[test]
fn only_real_supported_layout_changes_count_as_success() {
    let mut log = recording(ViewSession::new("s", "similar", preset_spec("similar")));
    let before = log.state().view().layout;
    let rejected = log.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });
    assert!(rejected.metrics.is_empty() && rejected.step.facts.is_empty());
    assert_eq!(rejected.view.layout, before);
    let layout = if before == ViewLayout::List {
        ViewLayout::Gallery
    } else {
        ViewLayout::List
    };
    assert_eq!(
        log.send(ViewIntent::SetLayout { layout }).metrics,
        [ViewMetric::LayoutSwitched]
    );
    assert!(
        log.send(ViewIntent::SetLayout { layout })
            .metrics
            .is_empty()
    );
    log.finish().verify().unwrap();
}

#[test]
fn inactive_pane_cannot_take_focus_and_close_cancels_unacknowledged_open() {
    let mut log = recording(WorkspaceSession::new("ws"));
    let pane = first_pane_id(&log.state().view().tabs[TAB_RECENT_IMPORTS].root);
    let opened = log.send(WorkspaceIntent::DoubleClickMedia {
        tab_id: TAB_RECENT_IMPORTS.into(),
        pane_id: pane,
        media: sample_media_binding("w", "file", "video", MediaItemKind::Video),
    });
    let (id, tab, target) = opened
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work:
                    WorkspaceWork::OpenMediaInPane {
                        tab_id, pane_id, ..
                    },
            } => Some((*id, tab_id.clone(), pane_id.clone())),
            _ => None,
        })
        .unwrap();
    let ack = |kind| WorkspaceReply::DirectiveCompleted {
        kind,
        target: target.clone(),
        error: None,
    };
    assert_eq!(
        log.receive(id, ack(DirectiveKind::StopAudioTrack))
            .step
            .admission,
        Admission::InvalidReply
    );
    let selected = log.send(WorkspaceIntent::SelectTab {
        tab_id: TAB_RECENT_IMPORTS.into(),
    });
    assert_eq!(selected.metrics, [WorkspaceMetric::TabSelected]);
    let stale = log.send(WorkspaceIntent::FocusPane {
        tab_id: tab.clone(),
        pane_id: target.clone(),
    });
    assert_eq!(stale.view.focused_pane_id, selected.view.focused_pane_id);
    let muted = log.send(WorkspaceIntent::ActivateAudioPane {
        tab_id: tab.clone(),
        pane_id: target.clone(),
    });
    assert!(muted.metrics.is_empty() && muted.step.effects.is_empty());
    let close = log.send(WorkspaceIntent::CloseTab { tab_id: tab });
    assert!(close.step.effects.contains(&Effect::Cancel { id }));
    assert_eq!(
        log.receive(id, ack(DirectiveKind::OpenMediaInPane))
            .step
            .admission,
        Admission::Stale
    );
    // Only the latest persistence and tab-drain requests may outlive this pane;
    // superseded PersistWorkspace tasks are explicitly cancelled and rejected as Stale.
    let cancelled: std::collections::BTreeSet<_> = opened
        .step
        .effects
        .iter()
        .chain(&selected.step.effects)
        .chain(&close.step.effects)
        .filter_map(|e| match e {
            Effect::Cancel { id } => Some(*id),
            _ => None,
        })
        .collect();
    let mut applied_persist = 0usize;
    let mut applied_drain = 0usize;
    for effect in opened
        .step
        .effects
        .iter()
        .chain(&selected.step.effects)
        .chain(&close.step.effects)
    {
        if let Effect::Run { id, work } = effect {
            let (reply, is_persist) = match work {
                WorkspaceWork::PersistWorkspace { .. } => (WorkspaceReply::Persisted, true),
                WorkspaceWork::DrainTabResources { tab_id, .. } => (
                    WorkspaceReply::TabDrained {
                        tab_id: tab_id.clone(),
                    },
                    false,
                ),
                _ => continue,
            };
            let expected = if is_persist && cancelled.contains(id) {
                Admission::Stale
            } else {
                if is_persist {
                    applied_persist += 1;
                } else {
                    applied_drain += 1;
                }
                Admission::Applied
            };
            assert_eq!(log.receive(*id, reply).step.admission, expected);
        }
    }
    assert_eq!(applied_persist, 1);
    assert_eq!(applied_drain, 1);
    log.finish().verify().unwrap();
}

#[test]
fn observation_reopened_for_the_same_run_rejects_old_frames_and_old_disconnect() {
    let mut log = recording(ActivitySession::new("node", "ws"));
    let key = JobObservationKey {
        node_id: "node".into(),
        workspace_id: "ws".into(),
        namespace: "trove".into(),
        run_command_id: "run".into(),
    };
    let acquire = |id: &str| ActivityIntent::AcquireObservation {
        key: key.clone(),
        observer_id: id.into(),
    };
    let release = |id: &str| ActivityIntent::ReleaseObservation {
        key: key.clone(),
        observer_id: id.into(),
    };
    let generation = |effects: &[Effect<ActivityWork>]| {
        effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    work:
                        ActivityWork::StartWatchJobProgress {
                            watch_generation, ..
                        },
                    ..
                } => Some(*watch_generation),
                _ => None,
            })
            .unwrap()
    };
    let started = log.send(acquire("a"));
    assert_eq!(started.metrics, [ActivityMetric::ObservationStarted]);
    let first = generation(&started.step.effects);
    let shared = log.send(acquire("b"));
    assert!(shared.step.effects.is_empty() && shared.metrics.is_empty());
    let retained = log.send(release("a"));
    assert!(retained.step.effects.is_empty() && retained.metrics.is_empty());
    let stopped = log.send(release("b"));
    assert_eq!(stopped.metrics, [ActivityMetric::ObservationStopped]);
    assert!(stopped.step.effects.iter().any(|e|matches!(e,Effect::Run{work:ActivityWork::StopWatchJobProgress {watch_generation,..},..} if *watch_generation==first)));
    assert!(!stopped.step.effects.iter().any(|e| matches!(
        e,
        Effect::Run {
            work: ActivityWork::CancelJob { .. },
            ..
        }
    )));
    let second = generation(&log.send(acquire("a")).step.effects);
    assert!(second > first);
    let frame = |watch_generation, sequence| ActivityIntent::ReceiveProgressFrame {
        key: key.clone(),
        watch_generation,
        progress: Box::new(JobProgressView {
            watermark: ObservationWatermark {
                generation: 1,
                sequence,
                attempt: 1,
                observation_id: "sample".into(),
                ..Default::default()
            },
            state: ObservedJobState::Running,
            phase: "download".into(),
            ..Default::default()
        }),
        active_targets: vec![],
    };
    assert!(log.send(frame(first, 100)).view.jobs.is_empty());
    assert!(
        log.send(ActivityIntent::StreamDisconnected {
            key: key.clone(),
            watch_generation: first
        })
        .step
        .effects
        .is_empty()
    );
    let accepted = log.send(frame(second, 1));
    assert_eq!(accepted.view.jobs[0].progress.watermark.sequence, 1);
    let stale = log.send(frame(second, 0));
    assert_eq!(stale.view.jobs[0].progress.watermark.sequence, 1);
    // The first watch was revoked. Only its stop and the next watch remain.
    log.finish().replay_prefix(&[2, 3], &[]).unwrap();
}

#[test]
fn wrong_command_receipt_cannot_release_the_next_writer_on_the_same_entity() {
    let mut log = recording(ActionCenter::new());
    let rate = |id: &str, stars| ActionIntent::RateWork {
        command_id: id.into(),
        work_id: "one".into(),
        binding_id: None,
        expected_version: Some(ver(1)),
        previous_rating100: None,
        input: WorkRatingInput::Stars { stars },
        active_filter_may_exclude: false,
    };
    let started = log.send(rate("a", 2));
    assert_eq!(started.metrics, [ActionMetric::CommandDispatched]);
    let a = only_task(&started.step.effects);
    let queued = log.send(rate("b", 4));
    assert!(queued.step.effects.is_empty() && queued.metrics.is_empty());
    let fail = |id: &str| ActionReply::Failed {
        command_id: id.into(),
        error: UiError::invalid_argument("test"),
    };
    assert_eq!(
        log.receive(a, fail("b")).step.admission,
        Admission::InvalidReply
    );
    let next = log.receive(a, fail("a"));
    assert_eq!(
        next.metrics,
        [ActionMetric::CommandFailed, ActionMetric::CommandDispatched]
    );
    assert_eq!(next.view.active_by_entity["one"], "b");
    let b = only_task(&next.step.effects);
    let finished = log.receive(b, fail("b"));
    assert!(finished.view.active_by_entity.is_empty());
    log.finish().verify().unwrap();
}

#[test]
fn connection_generation_and_remote_confirmation_are_separate_evidence() {
    let mut log = recording(ConnectionSession::new("node", "ws"));
    let initial = only_task(&log.send(ConnectionIntent::Connect).step.effects);
    let verified = |route_generation| ConnectionReply::RouteVerified {
        node_id: "node".into(),
        workspace_id: "ws".into(),
        route_generation,
        capabilities: Capabilities::none(),
    };
    assert_eq!(
        log.receive(initial, verified(9)).step.admission,
        Admission::InvalidReply
    );
    let ready = log.receive(initial, verified(1));
    assert_eq!(ready.metrics, [ConnectionMetric::Connected]);
    assert_eq!(ready.view.phase, ConnectionPhase::Connected);
    let _ = log.send(ConnectionIntent::RecordLocalWrite {
        commit_id: "one".into(),
        local_version: ver(1),
        remote_sync_configured: true,
    });
    let unrelated = log.send(ConnectionIntent::ConfirmRemoteWatermark {
        commit_ids: vec!["unknown".into()],
        watermark: "remote".into(),
    });
    assert!(unrelated.view.remote_confirmed_watermark.is_none());
    assert!(unrelated.metrics.is_empty());
    let read = only_task(
        &log.send(ConnectionIntent::RegisterRead {
            read_key: "row".into(),
        })
        .step
        .effects,
    );
    let revoked = log.send(ConnectionIntent::RevokeAuthorization {
        reason: "test".into(),
    });
    assert_eq!(revoked.metrics, [ConnectionMetric::Unauthorized]);
    assert!(revoked.step.effects.contains(&Effect::Cancel { id: read }));
    assert!(revoked.view.sync_commits.is_empty());
    assert_eq!(
        log.receive(
            read,
            ConnectionReply::ScopedReadCompleted {
                read_key: "row".into(),
                route_generation: 1
            }
        )
        .step
        .admission,
        Admission::Stale
    );
    log.finish().verify().unwrap();
}

#[test]
fn inspector_rejects_cross_selection_detail_and_preserves_version_for_a_write() {
    let mut log = recording(InspectorSession::new());
    let task = only_task(
        &log.send(InspectorIntent::Select {
            target: InspectorTarget {
                row_id: "r".into(),
                work_id: Some("work".into()),
                item_id: Some("work".into()),
                artifact_id: None,
                binding_id: Some("binding".into()),
                file_id: None,
                expected_hash: None,
                expected_size: None,
            },
        })
        .step
        .effects,
    );
    let loaded = |work: &str| InspectorReply::DetailLoaded {
        generation: 1,
        detail: Box::new(InspectorDetail {
            title: "Title".into(),
            source_provider: None,
            media_count: 1,
            rating100: None,
            locked_fields: vec![],
            fields: vec![],
            relations: vec![],
            members: vec![],
            disambiguation: DisambiguationState::SingleWork {
                work_id: work.into(),
                work_title: "Title".into(),
                artifact_id: None,
                binding_id: Some("binding".into()),
                rating100: None,
            },
            expected_version: Some(ver(42)),
        }),
    };
    let wrong = log.receive(task, loaded("wrong"));
    assert_eq!(wrong.step.admission, Admission::InvalidReply);
    assert!(wrong.metrics.is_empty());
    let detail = log.receive(task, loaded("work"));
    assert_eq!(detail.view.phase, InspectorPhase::Ready);
    assert_eq!(detail.metrics, [InspectorMetric::DetailLoaded]);
    let prepare = log.send(InspectorIntent::PrepareWriteAction {
        action_key: "work.rate".into(),
        params: json!({}),
    });
    assert!(
        matches!(&prepare.step.facts[..],[InspectorFact::WritePrepared { frozen }] if frozen.target_id=="work" && frozen.binding_id.as_deref()==Some("binding") && frozen.expected_version==Some(ver(42)) && frozen.previous_rating100.is_none())
    );
    assert_eq!(prepare.metrics, [InspectorMetric::WritePrepared]);
    let frozen = serde_json::to_value(&prepare.step.facts[0]).unwrap();
    assert_eq!(
        frozen["frozen"].get("previous_rating100"),
        Some(&serde_json::Value::Null)
    );
    let _ = log.send(InspectorIntent::WorkRatingUpdated {
        work_id: "work".into(),
        new_rating100: Some(80),
        new_version: Some(ver(43)),
    });
    let updated = log.send(InspectorIntent::PrepareWriteAction {
        action_key: "work.clearRating".into(),
        params: json!({}),
    });
    assert!(
        matches!(&updated.step.facts[..],[InspectorFact::WritePrepared { frozen }] if frozen.previous_rating100 == Some(80))
    );
    assert!(
        matches!(&prepare.step.facts[..],[InspectorFact::WritePrepared { frozen }] if frozen.previous_rating100.is_none())
    );
    log.finish().verify().unwrap();
}

#[test]
fn catalog_cannot_roll_back_and_node_switch_invalidates_in_flight_mutations() {
    let mut log = recording(RouteOps::for_workspace("node", "ws"));
    let catalog = |generation| RouteOpsReply::RoutesLoaded {
        catalog: RouteCatalogSnapshot {
            generation,
            direct_enabled: true,
            ..Default::default()
        },
        provider_overrides: None,
        frozen_active_routes: None,
    };
    let id = only_task(&log.send(RouteOpsIntent::LoadRoutes).step.effects);
    let _ = log.receive(id, catalog(4));
    let id = only_task(&log.send(RouteOpsIntent::LoadRoutes).step.effects);
    let old = log.receive(id, catalog(3));
    assert_eq!(old.view.catalog.generation, 4);
    assert!(old.metrics.is_empty());
    let _ = log.send(RouteOpsIntent::FreezeRunRoute {
        run_command_id: "run".into(),
        route: RouteChoiceValue::Direct,
    });
    let refresh = || RouteOpsIntent::RefreshRouteFeed {
        subscription_id: "feed".into(),
        fetch_route: RouteChoiceValue::Direct,
    };
    let started = log.send(refresh());
    assert!(started.metrics.is_empty());
    let id = only_task(&started.step.effects);
    assert!(log.send(refresh()).metrics.is_empty());
    let failure = || RouteOpsReply::Failed {
        subscription_id: Some("feed".into()),
        error: UiError::unavailable("https://feed.invalid/private"),
    };
    let failed = log.receive(id, failure());
    assert_eq!(failed.metrics, [RouteOpsMetric::RouteError]);
    assert_eq!(failed.view.catalog.generation, 4);
    assert_eq!(
        failed.view.frozen_active_routes["run"],
        RouteChoiceValue::Direct
    );
    assert!(
        !serde_json::to_string(&failed.view)
            .unwrap()
            .contains("feed.invalid")
    );
    let id = only_task(&log.send(refresh()).step.effects);
    let wrong = log.receive(
        id,
        RouteOpsReply::MutationSucceeded {
            subscription_id: Some("feed".into()),
        },
    );
    assert_eq!(wrong.step.admission, Admission::InvalidReply);
    assert!(wrong.metrics.is_empty());
    let done = log.receive(
        id,
        RouteOpsReply::FeedRefreshed {
            subscription_id: "feed".into(),
        },
    );
    assert_eq!(done.metrics, [RouteOpsMetric::RouteRefreshed]);
    let loaded = log.receive(only_task(&done.step.effects), catalog(5));
    assert_eq!(loaded.metrics, [RouteOpsMetric::RoutesLoaded]);
    let id = only_task(&log.send(refresh()).step.effects);
    let switched = log.send(RouteOpsIntent::SetNodeId {
        node_id: "other".into(),
    });
    assert!(switched.step.effects.contains(&Effect::Cancel { id }));
    assert_eq!(switched.view.catalog.generation, 0);
    assert_eq!(log.receive(id, failure()).step.admission, Admission::Stale);
    log.finish().verify().unwrap();
}

#[test]
fn cache_metadata_is_bounded_and_pressure_reserves_the_entire_burst() {
    let key = |index: usize| ThumbnailKey {
        file_hash: format!("synthetic-{index}"),
        derivation_kind: ThumbnailDerivationKind::ImagePreview,
        pixel_tier: ThumbnailPixelTier::Small,
    };
    let mut state = Store::new(ThumbnailWindowSession::default());
    let track = |index| ThumbnailIntent::TrackCacheEntry {
        entry: CacheEntry {
            key: key(index),
            cache_bytes: 0,
        },
    };
    for index in 0..MAX_CACHE_ENTRIES {
        assert!(state.send(track(index)).step.effects.is_empty());
    }
    assert_eq!(state.state().host_slots(&track(MAX_CACHE_ENTRIES)), 1);
    let burst = state.send(track(MAX_CACHE_ENTRIES));
    let id = only_task(&burst.step.effects);
    assert_eq!(
        burst.step.effects,
        [Effect::Run {
            id,
            work: ThumbnailWork::EvictCacheEntry { key: key(0) },
        }]
    );
    assert_eq!(
        state
            .receive(id, ThumbnailReply::CacheEvicted { key: key(0) })
            .step
            .admission,
        Admission::Applied
    );
    let invalidate = ThumbnailIntent::InvalidateHashes {
        file_hashes: (1..=MAX_CACHE_ENTRIES)
            .map(|index| key(index).file_hash)
            .collect(),
    };
    assert_eq!(state.state().host_slots(&invalidate), MAX_CACHE_ENTRIES);
    let effects = state.send(invalidate).step.effects;
    assert_eq!(effects.len(), MAX_CACHE_ENTRIES);
    for effect in effects {
        let Effect::Run {
            id,
            work: ThumbnailWork::EvictCacheEntry { key },
        } = effect
        else {
            panic!("expected cache cleanup");
        };
        assert_eq!(
            state
                .receive(id, ThumbnailReply::CacheEvicted { key })
                .step
                .admission,
            Admission::Applied
        );
    }
    assert!(state.pending().is_empty());
    assert_eq!(
        state
            .state()
            .host_slots(&ThumbnailIntent::ApplyBudgetPressure),
        0
    );
}

#[path = "evolution/activity_lifetimes.rs"]
mod activity_lifetimes;

#[path = "evolution/metrics.rs"]
mod metrics;
