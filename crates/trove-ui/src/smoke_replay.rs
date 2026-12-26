//! Offline verification of isolated UI smoke recordings. No product drivers are started.

use crate::{
    ActionCenter, ConnectionSession, InspectorSession, MediaStageSession, ThumbnailWindowSession,
    ViewSession, WorkspaceSession,
};
use rust_state::recording::{
    Continuity, FlightReplayable, Integrity, ReplayLimits, ReplayPlayer,
    bundle::{
        CausalDeliveryOutcome, CausalLink, ConsistencyMode, GlobalEventEntry, RsBundle,
        SessionSpan, project_a1_user_timeline, verify_causal_closure,
    },
};
use rust_state::recording::{Origin, ReplayEnvError, ReplayEnvironment};
use serde_json::json;
use std::collections::BTreeSet;

// Keep the wire-kind mapping identical for both replay passes.
macro_rules! with_session {
    ($kind:expr, $session:ident, $body:block) => {
        match $kind {
            "connection" => {
                type $session = ConnectionSession;
                $body
            }
            "workspace" => {
                type $session = WorkspaceSession;
                $body
            }
            "action_center" => {
                type $session = ActionCenter;
                $body
            }
            "thumbnails" => {
                type $session = ThumbnailWindowSession;
                $body
            }
            "view" => {
                type $session = ViewSession;
                $body
            }
            "media_stage" => {
                type $session = MediaStageSession;
                $body
            }
            "inspector" => {
                type $session = InspectorSession;
                $body
            }
            _ => return Err("unknown smoke session kind".into()),
        }
    };
}

fn verify_session<S: FlightReplayable + Clone>(
    span: &SessionSpan,
    bytes: &[u8],
    index: &mut Vec<GlobalEventEntry>,
) -> Result<(), String> {
    // Construction performs the full canonical pass, including the terminal digest.
    let player = ReplayPlayer::<S>::from_cloneable(bytes, ReplayLimits::default())
        .map_err(|error| error.to_string())?;
    let summary = player.summary();
    if let Integrity::Mismatch(divergence) = &summary.integrity {
        return Err(format!("replay divergence: {divergence}"));
    }
    if summary.integrity != Integrity::Verified
        || !span.integrity_verified
        || summary.continuity == Continuity::Truncated
        || summary.session_instance_id != span.instance_id
        || summary.schema != span.schema
        || summary.total_events as u64 != span.event_count
        || summary.window_start_event_index != span.window_start_event_index
        || summary.first_event_index != span.first_event_index
        || summary.last_event_index != span.last_event_index
        || summary.evicted_prefix_events != span.evicted_prefix_events
        || summary.continuity != span.continuity
        || summary.completion != span.completion
    {
        return Err("unverified, truncated or inconsistent session".into());
    }
    for event in player.events() {
        if event.global_event_seq == 0
            || event.global_event_seq < span.created_global_seq
            || span
                .ended_global_seq
                .is_some_and(|end| event.global_event_seq > end)
        {
            return Err(format!(
                "invalid global sequence at event {}",
                event.event_index
            ));
        }
        index.push(GlobalEventEntry {
            global_event_seq: event.global_event_seq,
            observed_ms: event.observed_ms,
            session_instance_id: span.instance_id,
            event_index: event.event_index,
            origin: event.origin,
            action_name: event.action_name.clone(),
            correlation_id: event
                .correlation_id
                .as_ref()
                .map(|id| id.as_str().to_owned()),
        });
    }
    Ok(())
}

fn checked_bundle(bytes: &[u8]) -> Result<RsBundle, String> {
    let bundle =
        RsBundle::from_bytes(bytes, &ReplayLimits::default()).map_err(|e| e.to_string())?;
    let manifest = &bundle.manifest;
    if bytes[5] != manifest.consistency as u8
        || manifest.sessions.len() != bundle.session_tapes.len()
        || !bundle.authorized_logs.is_empty()
        || !bundle.attempts.is_empty()
        || !bundle.publication_refs.is_empty()
    {
        return Err("invalid smoke bundle manifest or attachments".into());
    }
    let mut ids = BTreeSet::new();
    let mut index = Vec::with_capacity(bundle.global_event_index.len());
    for span in &manifest.sessions {
        let id = span.instance_id;
        if !ids.insert(id) {
            return Err(format!("duplicate session {id}"));
        }
        let tape = bundle
            .session_tapes
            .get(&id)
            .ok_or_else(|| format!("missing tape {id}"))?;
        with_session!(span.kind.as_str(), S, {
            verify_session::<S>(span, tape, &mut index)
        })
        .map_err(|error| format!("{} session {id}: {error}", span.kind))?;
    }
    let thumbnails = manifest
        .sessions
        .iter()
        .filter(|s| s.kind == "thumbnails")
        .count();
    if thumbnails > 1 || (thumbnails == 0 && manifest.consistency != ConsistencyMode::M1Parallel) {
        return Err("unexpected thumbnail coverage for consistency level".into());
    }
    for kind in ["connection", "workspace", "action_center"] {
        if manifest.sessions.iter().filter(|s| s.kind == kind).count() != 1 {
            return Err(format!("expected one {kind} session"));
        }
    }
    index.sort_unstable_by_key(|entry| entry.global_event_seq);
    if index != bundle.global_event_index {
        return Err("global timeline does not match recorded events".into());
    }
    bundle.build_timeline_index().map_err(|e| e.to_string())?;
    if manifest.consistency == ConsistencyMode::M2CausalClosed {
        if manifest
            .sessions
            .iter()
            .any(|s| s.evicted_prefix_events != 0)
        {
            return Err("causal closure requires complete session histories".into());
        }
        // The library verifier checks sources only for targets inside the cut.
        for link in &bundle.causal_links {
            let CausalLink::BridgeEdge {
                target_instance,
                target_event_index,
                outcome,
                ..
            } = link
            else {
                return Err("unexpected call chain in coordinator recording".into());
            };
            match target_event_index {
                Some(event)
                    if !manifest.sessions.iter().any(|s| {
                        s.instance_id == *target_instance
                            && s.event_count > 0
                            && (s.first_event_index..=s.last_event_index).contains(event)
                    }) =>
                {
                    return Err("causal target outside session history".into());
                }
                None if *outcome == CausalDeliveryOutcome::Applied => {
                    return Err("missing applied causal target".into());
                }
                _ => {}
            }
        }
        verify_causal_closure(&bundle).map_err(|error| format!("causal violation: {error:?}"))?;
    }
    Ok(bundle)
}

/// Validate each RST4 tape and return the actual coverage and A1 user timeline.
/// M1 only permits parallel inspection, never cross-session causal claims.
pub fn verify_bundle(bytes: &[u8]) -> Result<String, String> {
    let bundle = checked_bundle(bytes)?;
    let timeline = project_a1_user_timeline(&bundle);
    let draft: Vec<_> = crate::a1_to_synthetic_action_script(&timeline)
        .into_iter()
        .filter_map(|action| {
            // Keep only scenario aliases and independently specified expectations.
            let (name, alias, expect) = match action.action.as_str() {
                "submit_search" => ("search", "sunset", json!({"hits":3})),
                "work.rate" => ("rate", "sunset-01", json!({"rating100":80,"stars":4})),
                // The action name alone cannot distinguish a target from its neighbor.
                _ => return None,
            };
            Some(
                json!({"source_step": action.step, "target_env": action.target_env,
                        "action": name, "alias":alias, "expect": expect}),
            )
        })
        .collect();
    Ok(json!({
        "consistency": format!("{:?}", bundle.manifest.consistency),
        "sessions": bundle.manifest.sessions,
        "user_actions": timeline,
        "synthetic_draft": draft,
        "unrecorded": if bundle.manifest.sessions.iter().any(|s|s.kind == "thumbnails") {
            vec![]
        } else {
            vec!["thumbnails"]
        },
    })
    .to_string())
}

/// Verify the actual launch and rating command before crediting a recording.
pub fn correlate(report: &str, launch: u8, workspace: &str, bytes: &[u8]) -> Result<(), String> {
    let standalone = bytes.starts_with(b"RST4");
    let mut player = if standalone {
        let player = checked_action_tape(bytes)?;
        if action_workspace(&player)? != workspace {
            return Err("recording belongs to a different workspace".into());
        }
        player
    } else {
        let bundle = checked_bundle(bytes)?;
        let session = |kind: &str| {
            let span = bundle
                .manifest
                .sessions
                .iter()
                .find(|s| s.kind == kind)
                .ok_or("missing session")?;
            bundle
                .session_tapes
                .get(&span.instance_id)
                .ok_or("missing recording")
        };
        let ws = ReplayPlayer::<WorkspaceSession>::from_cloneable(
            session("workspace")?,
            ReplayLimits::default(),
        )
        .map_err(|e| e.to_string())?;
        if ws.current_frame().view.workspace_id != workspace {
            return Err("recording belongs to a different workspace".into());
        }
        ReplayPlayer::<ActionCenter>::from_cloneable(
            session("action_center")?,
            ReplayLimits::default(),
        )
        .map_err(|e| e.to_string())?
    };
    let frame = player
        .seek(player.summary().total_events)
        .map_err(|e| e.to_string())?;
    crate::smoke::match_recording(report, launch, workspace, standalone, frame.view.clone())
}

fn action_workspace(player: &ReplayPlayer<ActionCenter>) -> Result<&str, String> {
    player
        .summary()
        .meta
        .app_version
        .split_once("+workspace.")
        .map(|(_, id)| id)
        .filter(|id| id.starts_with("ui-smoke-") && *id != "ui-smoke-")
        .ok_or_else(|| "missing smoke workspace in ActionCenter recording".into())
}

fn checked_action_tape(bytes: &[u8]) -> Result<ReplayPlayer<ActionCenter>, String> {
    let player = ReplayPlayer::<ActionCenter>::from_cloneable(bytes, ReplayLimits::default())
        .map_err(|e| e.to_string())?;
    let summary = player.summary();
    if summary.integrity != Integrity::Verified
        || summary.continuity == Continuity::Truncated
        || summary.evicted_prefix_events != 0
    {
        return Err("unverified or incomplete ActionCenter recording".into());
    }
    Ok(player)
}

/// Catalyst records the standalone ActionCenter that handles the visible controls.
pub fn verify_action_tape(bytes: &[u8]) -> Result<String, String> {
    let player = checked_action_tape(bytes)?;
    let workspace = action_workspace(&player)?;
    let summary = player.summary();
    let users: Vec<_> = player
        .events()
        .iter()
        .filter(|event| event.origin == Origin::User)
        .map(|e| {
            json!({"action_name":e.action_name,"event_index":e.event_index,
                       "correlation_id":e.correlation_id.as_ref().map(|c|c.as_str())})
        })
        .collect();
    Ok(json!({
        "consistency":"single_session",
        "workspace_id":workspace,
        "sessions":[{"kind":"action_center","event_count":summary.total_events}],
        "user_actions":users,
        "unrecorded":["workspace","view","inspector","thumbnails","connection"]
    })
    .to_string())
}

async fn scheduled<S>(tape: &[u8]) -> Result<serde_json::Value, String>
where
    S: rust_state::RuntimeFeature + FlightReplayable + Clone,
    S::Intent: PartialEq + Clone,
    S::Reply: PartialEq + Clone + Sync,
    S::Work: PartialEq + Clone + Sync,
{
    let result = match ReplayEnvironment::<S>::from_tape_bytes(tape, ReplayLimits::default()) {
        Ok(mut env) => Box::pin(env.run_to_end()).await,
        Err(error) => Err(error),
    };
    match result {
        Ok(report) => Ok(json!({"verified": true, "events": report.executed_events})),
        Err(
            error @ (ReplayEnvError::UnsupportedNonEmptyCheckpoint { .. }
            | ReplayEnvError::UnsupportedTapeSchedule(_)
            | ReplayEnvError::UnsupportedPreEpochTimestamp { .. }),
        ) => Ok(json!({"verified": false, "skipped": error.to_string()})),
        Err(error) => Err(error.to_string()),
    }
}

/// Unsupported starting checkpoints are reported separately. A divergence always fails.
pub async fn verify_environment(bytes: &[u8]) -> Result<String, String> {
    let mut sessions = Vec::new();
    if bytes.starts_with(b"RST4") {
        verify_action_tape(bytes)?;
        let result = scheduled::<ActionCenter>(bytes).await?;
        sessions.push(json!({"kind":"action_center","result":result}));
    } else {
        let bundle = checked_bundle(bytes)?;
        for span in &bundle.manifest.sessions {
            let id = span.instance_id;
            let tape = &bundle.session_tapes[&id];
            let status = with_session!(span.kind.as_str(), S, {
                Box::pin(scheduled::<S>(tape)).await
            })
            .map_err(|error| format!("{} session {id}: {error}", span.kind))?;
            sessions.push(json!({"instance_id": id, "kind": span.kind, "result": status}));
        }
    }
    Ok(json!({"sessions": sessions}).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Capabilities, ConnectionIntent, ResourceBudget,
        coordinator_recording::{
            CutConditions, DecodedSessionIndex, assemble_bundle, decode_tape_index,
        },
    };
    use rust_state::{
        Input, Store,
        recording::{DispatchMeta, FlightConfig, FlightLog, TapeMeta},
    };
    use std::sync::Arc;

    fn session<S: FlightReplayable + Clone>(
        id: u64,
        kind: &'static str,
        initial: S,
        intent: Option<S::Intent>,
    ) -> Arc<DecodedSessionIndex> {
        let mut store = Store::new(initial);
        let mut log = FlightLog::new_flight(&store, FlightConfig::default(), id).unwrap();
        if let Some(intent) = intent {
            let input = Input::Send(intent);
            let step = store.step_at(1, &input);
            log.record_input(
                &store,
                0,
                1,
                1,
                &input,
                &step,
                &store.state().view(),
                &DispatchMeta::user().with_action("test_capabilities"),
            )
            .unwrap();
        }
        let bytes = log
            .export_tape(&store, None, TapeMeta::default())
            .unwrap()
            .to_bytes()
            .unwrap();
        Arc::new(
            decode_tape_index::<S>(
                id,
                kind,
                0,
                true,
                false,
                None,
                bytes,
                &ReplayLimits::default(),
            )
            .unwrap(),
        )
    }

    fn example() -> RsBundle {
        let sessions = vec![
            session(
                1,
                "connection",
                ConnectionSession::new("local", "ui-smoke-test"),
                Some(ConnectionIntent::UpdateCapabilities {
                    capabilities: Capabilities::all(),
                }),
            ),
            session(2, "workspace", WorkspaceSession::new("ui-smoke-test"), None),
            session(3, "action_center", ActionCenter::new(), None),
            session(
                4,
                "thumbnails",
                ThumbnailWindowSession::new("test", ResourceBudget::default()),
                None,
            ),
        ];
        assemble_bundle(
            TapeMeta::default(),
            sessions,
            vec![],
            CutConditions {
                topology_unchanged: true,
                quiescent_in_flight: true,
                quiescent_global_seq: true,
                no_retiring_sessions: true,
                no_archive_failures: true,
                all_active_recorded: true,
                causal_edges_evicted: false,
                retired_sessions_evicted: false,
            },
            vec![],
            &ReplayLimits::default(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn replays_real_tapes_and_checks_terminal_hashes() {
        let bytes = example().to_bytes(1).unwrap();
        let report: serde_json::Value =
            serde_json::from_str(&verify_bundle(&bytes).unwrap()).unwrap();
        assert_eq!(report["consistency"], "M2CausalClosed");
        assert_eq!(
            report["user_actions"][0]["action_name"],
            "test_capabilities"
        );
        let scheduled: serde_json::Value =
            serde_json::from_str(&verify_environment(&bytes).await.unwrap()).unwrap();
        let sessions = scheduled["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 4);
        assert!(sessions.iter().all(|s| s["result"]["verified"] == true));
        assert_eq!(sessions[0]["result"]["events"], 1);
    }

    fn reopened_report(platform: &str, workspace: &str) -> String {
        let plan: serde_json::Value =
            serde_json::from_str(&crate::smoke::plan("run-a", platform, workspace).unwrap())
                .unwrap();
        let mut report = json!({
            "scenario": "search_and_rate", "run_id": "run-a", "workspace_id": workspace,
            "platform": platform, "steps": plan["steps"]
        });
        for (i, step) in report["steps"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            step["pid"] = json!(if i < 5 { 77 } else { 88 });
        }
        report["steps"][5]["rust"] = json!({
            "ready": true, "query": "sunset", "rows": [], "commands": [],
            "selected": null, "inspected": null
        });
        report.to_string()
    }

    #[test]
    fn rejects_an_unrelated_reopen_report_even_with_the_bundles_workspace_argument() {
        let bytes = example().to_bytes(1).unwrap();
        let id = "ui-smoke-test";
        for platform in ["web", "electron"] {
            correlate(&reopened_report(platform, id), 2, id, &bytes).unwrap();
            let other = reopened_report(platform, "ui-smoke-other");
            assert!(correlate(&other, 2, id, &bytes).is_err());
        }
        assert!(correlate(&reopened_report("mac", id), 2, id, &bytes).is_err());
    }

    #[test]
    fn rejects_swapped_second_launch_tapes_with_empty_commands() {
        fn tape(version: &str) -> Vec<u8> {
            let store = Store::new(ActionCenter::new());
            let log = FlightLog::new_flight(&store, FlightConfig::default(), 1).unwrap();
            let meta = TapeMeta {
                dto_version: 1,
                app_version: version.into(),
                ..TapeMeta::default()
            };
            log.export_tape(&store, None, meta)
                .unwrap()
                .to_bytes()
                .unwrap()
        }
        let a = "ui-smoke-aaaaaaaaaaaaaaaaaaaaaaaa";
        let b = "ui-smoke-bbbbbbbbbbbbbbbbbbbbbbbb";
        let report = reopened_report("mac", a);
        let own = tape(&format!("0.1.0+workspace.{a}"));
        let other = tape(&format!("0.1.0+workspace.{b}"));
        correlate(&report, 2, a, &own).unwrap();
        for platform in ["web", "electron"] {
            assert!(correlate(&reopened_report(platform, a), 2, a, &own).is_err());
        }
        verify_action_tape(&other).unwrap();
        assert!(correlate(&report, 2, a, &other).is_err());
        assert!(correlate(&report, 2, b, &other).is_err());
        assert!(correlate(&report, 2, a, &tape("0.1.0")).is_err());
    }

    #[test]
    fn refuses_false_closure_and_forged_timeline() {
        let mut bundle = example();
        bundle.causal_links.push(CausalLink::BridgeEdge {
            source_instance: 1,
            source_event_index: 1,
            fact_cursor: 1,
            rule: "test".into(),
            delivery_index: 1,
            target_instance: 2,
            target_event_index: Some(99),
            outcome: CausalDeliveryOutcome::Applied,
        });
        assert!(verify_bundle(&bundle.to_bytes(1).unwrap()).is_err());
        bundle.manifest.consistency = ConsistencyMode::M1Parallel;
        assert!(
            verify_bundle(&bundle.to_bytes(1).unwrap())
                .unwrap()
                .contains("M1Parallel")
        );
        bundle.global_event_index[0].action_name = Some("forged".into());
        assert!(verify_bundle(&bundle.to_bytes(1).unwrap()).is_err());
    }
}
