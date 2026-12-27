//! W0B baseline reproduction tests for `trove-ui` Rust state convergence.
//!
//! Every test asserts the TARGET (post-Wave 1) invariant and is marked `#[ignore]`
//! until Wave 1 lands so default `cargo test --workspace` stays green while
//! `cargo test --locked -p trove-ui --features flight-recording,ui-smoke --test convergence_repro -- --ignored`
//! proves each real baseline defect reproduces deterministically.

use std::sync::Arc;
use trove_ui::{
    DualClassCommandJournal, InMemoryJournalStoragePort, JOURNAL_NS_ORDINARY,
    OrdinaryJournalEntry,
};

/// Repro 6 (trove-ui): `OrdinaryJournalEntry` currently carries and persists `replay_intent`
/// even across `mark_all_ordinary_unknown` (crash/restart boundary).
///
/// Target behavior (delivery plan §2.4):
/// - `OrdinaryJournalEntry` (`#[serde(deny_unknown_fields)]`) MUST NOT carry or accept
///   `replay_intent`, and unresolved journal entries after restart are reconciled strictly
///   by original `command_id` without re-dispatching a saved `replay_intent`.
#[test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
fn repro6_ordinary_journal_must_not_accept_or_persist_replay_intent() {
    let payload_with_replay_intent = serde_json::json!({
        "command_id": "cmd-repro-replay-1",
        "workspace_id": "ws-repro",
        "category": "work_write",
        "action_key": "work.rate",
        "target_entity_id": "work-1",
        "frozen": {
            "target_entity_id": "work-1",
            "binding_id": null,
            "expected_version": null,
            "params": { "kind": "stars", "stars": 4 },
            "previous_rating100": null,
            "active_filter_may_exclude": false
        },
        "idempotent_reconcilable": true,
        "created_at_ms": 1_700_000_000_000u64,
        "status": "pending",
        "replay_intent": {
            "kind": "rate_work",
            "command_id": "cmd-repro-replay-1",
            "work_id": "work-1",
            "binding_id": null,
            "expected_version": null,
            "previous_rating100": null,
            "input": { "kind": "stars", "stars": 4 },
            "active_filter_may_exclude": false
        }
    });

    let parsed = serde_json::from_value::<OrdinaryJournalEntry>(payload_with_replay_intent);
    if let Ok(entry) = parsed {
        // Prove the baseline defect end-to-end: `DualClassCommandJournal` accepts the
        // `replay_intent` entry and retains `"replay_intent"` in durable storage even after
        // `mark_all_ordinary_unknown` (crash/restart boundary).
        let storage = Arc::new(InMemoryJournalStoragePort::new());
        let journal = DualClassCommandJournal::new(storage.clone());
        journal
            .record_ordinary_pending(entry)
            .expect("baseline record_ordinary_pending");
        journal
            .mark_all_ordinary_unknown("ws-repro")
            .expect("baseline mark_all_ordinary_unknown");
        let persisted_raw = storage
            .snapshot()
            .get(&(JOURNAL_NS_ORDINARY.to_owned(), "ws-repro".to_owned()))
            .cloned()
            .unwrap_or_default();
        panic!(
            "target contract violated: OrdinaryJournalEntry must reject `replay_intent` and \
             never persist replay intents across restart, but baseline accepted it and persisted: \
             {persisted_raw}"
        );
    }
}

/// Repro 4 (trove-ui): `TroveUiCoordinator::enable_ui_smoke_recording()` currently skips the
/// `thumbnails` engine (when `classify_host_work` marks `ReleaseLease`/`EvictCacheEntry` as
/// `requires_two_phase_ack: true`, `sensitive: false`), causing `export_bundle()` to omit
/// `"thumbnails"` and downgrade `manifest.consistency` from `M2CausalClosed` to `M1Parallel`.
///
/// Target behavior (delivery plan §2.5):
/// - Smoke recording over a coordinator with production-classified thumbnails MUST include the
///   `"thumbnails"` session and certify `ConsistencyMode::M2CausalClosed`.
#[cfg(all(feature = "ui-smoke", not(target_arch = "wasm32")))]
#[tokio::test]
#[ignore = "W0B baseline repro: fails until Wave 1 fix"]
async fn repro4_coordinator_ui_smoke_recording_must_include_thumbnails_and_m2_closure() {
    use rust_state::{
        ActorError, Engine, WorkClassification,
        recording::{TapeMeta, bundle::ConsistencyMode},
    };
    use std::num::NonZeroUsize;
    use trove_ui::{
        ActionCenter, ActionReply, ConnectionPhase, ConnectionReply, ConnectionSession,
        ResourceBudget, ThumbnailWindowSession, ThumbnailWork, TroveUiCoordinator, UiError,
        WorkspaceReply, WorkspaceSession, WorkspaceWork,
    };

    let cap = NonZeroUsize::new(64).unwrap();
    let conn = Arc::new(
        Engine::builder(ConnectionSession::new("node-repro", "ui-smoke-repro"))
            .events(cap)
            .start(|_, _, _| async {
                Ok::<ConnectionReply, _>(ConnectionReply::RouteFailed {
                    route_generation: 0,
                    phase: ConnectionPhase::Offline,
                    error: UiError::not_found("stub"),
                })
            })
            .expect("start connection engine"),
    );
    let ws = Arc::new(
        Engine::builder(WorkspaceSession::new("ui-smoke-repro"))
            .events(cap)
            .start(|_, work, _| async move {
                match work {
                    WorkspaceWork::PersistWorkspace { .. } => {
                        Ok::<WorkspaceReply, _>(WorkspaceReply::Persisted)
                    }
                    WorkspaceWork::DrainTabResources { tab_id, .. } => {
                        Ok(WorkspaceReply::TabDrained { tab_id })
                    }
                    WorkspaceWork::DrainAllSessions { .. } => {
                        Ok(WorkspaceReply::AllSessionsDrained)
                    }
                    WorkspaceWork::DebounceTimer { slot, .. } => {
                        Ok(WorkspaceReply::DebounceTimerFired { slot })
                    }
                    other => {
                        let (kind, target) = other.directive().expect("workspace directive");
                        Ok(WorkspaceReply::DirectiveCompleted {
                            kind,
                            target: target.to_owned(),
                            error: None,
                        })
                    }
                }
            })
            .expect("start workspace engine"),
    );
    let action = Arc::new(
        Engine::builder(ActionCenter::new())
            .events(cap)
            .start(|_, _, _| async {
                Ok::<ActionReply, _>(ActionReply::Failed {
                    command_id: String::new(),
                    error: UiError::not_found("stub"),
                })
            })
            .expect("start action center engine"),
    );
    let thumbs = Arc::new(
        Engine::builder(ThumbnailWindowSession::new(
            "coordinator",
            ResourceBudget::default(),
        ))
        .events(cap)
        .external(
            1,
            |work| {
                Some(match work {
                    ThumbnailWork::DecodeThumbnail { generation, .. } => *generation,
                    ThumbnailWork::ReleaseLease { .. } | ThumbnailWork::EvictCacheEntry { .. } => 1,
                })
            },
            cap,
        )
        .classify_host_work(|work| match work {
            ThumbnailWork::DecodeThumbnail { .. } => WorkClassification {
                sensitive: false,
                kind: Some("decode_thumbnail".into()),
                privileged: false,
                irreversible_once_claimed: false,
                requires_two_phase_ack: false,
            },
            ThumbnailWork::ReleaseLease { .. } => WorkClassification {
                sensitive: false,
                kind: Some("release_lease".into()),
                privileged: false,
                irreversible_once_claimed: false,
                requires_two_phase_ack: true,
            },
            ThumbnailWork::EvictCacheEntry { .. } => WorkClassification {
                sensitive: false,
                kind: Some("evict_cache_entry".into()),
                privileged: false,
                irreversible_once_claimed: false,
                requires_two_phase_ack: true,
            },
        })
        .pending_log(cap)
        .reserve_host(ThumbnailWindowSession::handoff_slots)
        .reserve_followups(ThumbnailWindowSession::reply_slots, |_| 0)
        .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
        .expect("start production-classified thumbnail engine"),
    );

    let coord = TroveUiCoordinator::start(conn, ws, action, thumbs).expect("start coordinator");
    coord
        .enable_ui_smoke_recording()
        .await
        .expect("enable ui smoke recording");
    let bundle = coord
        .export_bundle(TapeMeta::default())
        .await
        .expect("export smoke bundle");
    coord
        .revoke_flight_recording()
        .await
        .expect("revoke smoke recording");
    let _ = coord.close().await;

    let session_kinds: Vec<&str> = bundle
        .manifest
        .sessions
        .iter()
        .map(|s| s.kind.as_str())
        .collect();
    assert!(
        bundle.manifest.consistency == ConsistencyMode::M2CausalClosed
            && session_kinds.contains(&"thumbnails"),
        "target contract violated: coordinator smoke bundle must certify M2CausalClosed with \
         `thumbnails` recorded, but got consistency={:?}, sessions={session_kinds:?}",
        bundle.manifest.consistency
    );
}
