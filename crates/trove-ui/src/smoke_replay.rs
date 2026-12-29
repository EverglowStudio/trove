//! Offline verification of isolated UI smoke recordings. No product drivers are started.
//!
//! Enforces strict `M2CausalClosed` guarantees across all 6 scenarios:
//! - Rejects `M1Parallel` downgrade, non-empty `unrecorded`, missing `thumbnails`, truncated bytes,
//!   or required-role `skipped` environment replays.
//! - Enforces per-scenario required roles, required A1 user actions, and applied Bridge causal edges.
//! - Strictly separates companion sanitized R3 management lifecycle proofs (Scenario 5) from
//!   `RsBundle.manifest.sessions[*].integrity_verified` (never spoofing RST4 integrity from
//!   `MetadataOnly` counts).
//! - Distinguishes normal-exit runs from crash-injection runs (Scenario 4) and refuses any
//!   fabricated normal-exit close report or tape for a crashed process.

use crate::{
    ActionCenter, ConnectionSession, InspectorSession, MediaStageSession, MediaStageWork,
    ThumbnailWindowSession, ThumbnailWork, ViewSession, WorkspaceSession, WorkspaceWork,
    smoke::{
        CorrelationEnvelope, CrashInjectionEvidence, RunExitMode, SmokeScenario,
        validate_smoke_workspace_id,
    },
    u64_decimal_serde::parse_canonical_u64,
};
use rust_state::recording::{
    Continuity, FlightReplayable, Integrity, ReplayEnvError, ReplayEnvironment, ReplayHostConfig,
    ReplayLimits, ReplayPlayer,
    bundle::{
        CausalDeliveryOutcome, CausalLink, ConsistencyMode, GlobalEventEntry, RsBundle,
        SessionSpan, project_a1_user_timeline, verify_causal_closure,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeSet, num::NonZeroUsize};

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

fn thumbnail_host_select(work: &ThumbnailWork) -> Option<u64> {
    Some(match work {
        ThumbnailWork::DecodeThumbnail { generation, .. } => *generation,
        ThumbnailWork::ReleaseLease { .. } | ThumbnailWork::EvictCacheEntry { .. } => 1,
    })
}

fn workspace_host_select(work: &WorkspaceWork) -> Option<u64> {
    match work {
        WorkspaceWork::DebounceTimer { .. } | WorkspaceWork::PersistWorkspace { .. } => None,
        WorkspaceWork::CloneViewSession { .. }
        | WorkspaceWork::OpenMediaInPane { .. }
        | WorkspaceWork::PauseMediaPane { .. }
        | WorkspaceWork::ResumeMediaPane { .. }
        | WorkspaceWork::MuteAudioPane { .. }
        | WorkspaceWork::ApplyAudioState { .. }
        | WorkspaceWork::StopAudioTrack { .. }
        | WorkspaceWork::DrainTabResources { .. }
        | WorkspaceWork::DrainAllSessions { .. } => Some(1),
    }
}

fn media_host_select(work: &MediaStageWork) -> Option<u64> {
    match work {
        MediaStageWork::RetireNativeMedia { generation, .. } => Some(*generation),
        MediaStageWork::StopAudio {
            media_generation, ..
        } => Some(media_generation.unwrap_or(0)),
        MediaStageWork::ReleaseSurfaces { .. } | MediaStageWork::AwaitBackendClose { .. } => {
            Some(0)
        }
        MediaStageWork::OpenMedia { .. }
        | MediaStageWork::SetPlayback { .. }
        | MediaStageWork::SeekMedia { .. }
        | MediaStageWork::ApplyAudio { .. }
        | MediaStageWork::DrainReads { .. }
        | MediaStageWork::CloseRustReader { .. } => None,
    }
}

/// Validate a canonical wire `U64String` strictly matching `^(0|[1-9][0-9]*)$` in `0..=u64::MAX`.
pub fn verify_u64_string_wire(raw: &str) -> Result<u64, String> {
    parse_canonical_u64(raw)
        .ok_or_else(|| format!("non-canonical or out-of-range U64String `{raw}`"))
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
    if bytes.len() < 8 || !bytes.starts_with(b"RSB1") {
        return Err("invalid or truncated RSB1 smoke bundle header".into());
    }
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
    // Strictly require M2CausalClosed for ALL smoke bundles; explicitly reject M1Parallel downgrade.
    if manifest.consistency != ConsistencyMode::M2CausalClosed {
        return Err(format!(
            "smoke bundle downgraded to {:?}; ConsistencyMode::M2CausalClosed is strictly required",
            manifest.consistency
        ));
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
    // Core sessions — including non-sensitive replayable `thumbnails` — are strictly mandatory.
    let thumbnails = manifest
        .sessions
        .iter()
        .filter(|s| s.kind == "thumbnails")
        .count();
    if thumbnails != 1 {
        return Err(format!(
            "missing or duplicate required thumbnails session (count={thumbnails}); unrecorded roles are forbidden"
        ));
    }
    for kind in ["connection", "workspace", "action_center"] {
        if manifest.sessions.iter().filter(|s| s.kind == kind).count() != 1 {
            return Err(format!("expected exactly one {kind} session"));
        }
    }
    index.sort_unstable_by_key(|entry| entry.global_event_seq);
    if index != bundle.global_event_index {
        return Err("global timeline does not match recorded events".into());
    }
    bundle.build_timeline_index().map_err(|e| e.to_string())?;
    if manifest
        .sessions
        .iter()
        .any(|s| s.evicted_prefix_events != 0)
    {
        return Err(
            "causal closure requires complete session histories (evicted_prefix_events must be 0)"
                .into(),
        );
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
    Ok(bundle)
}

fn applied_causal_rules(bundle: &RsBundle) -> BTreeSet<String> {
    bundle
        .causal_links
        .iter()
        .filter_map(|link| match link {
            CausalLink::BridgeEdge {
                rule,
                outcome: CausalDeliveryOutcome::Applied,
                ..
            } => Some(rule.clone()),
            _ => None,
        })
        .collect()
}

fn bundle_workspace_id(bundle: &RsBundle) -> Result<String, String> {
    let span = bundle
        .manifest
        .sessions
        .iter()
        .find(|s| s.kind == "workspace")
        .ok_or("missing workspace session")?;
    let tape = bundle
        .session_tapes
        .get(&span.instance_id)
        .ok_or("missing workspace recording")?;
    let ws = ReplayPlayer::<WorkspaceSession>::from_cloneable(tape, ReplayLimits::default())
        .map_err(|e| e.to_string())?;
    Ok(ws.current_frame().view.workspace_id.clone())
}

/// Validate each RST4 tape inside an `RSB1` smoke bundle under strict `M2CausalClosed` rules.
/// Explicitly rejects `M1Parallel`, missing `thumbnails`, non-empty `unrecorded`, or truncated data.
pub fn verify_bundle(bytes: &[u8]) -> Result<String, String> {
    let bundle = checked_bundle(bytes)?;
    let timeline = project_a1_user_timeline(&bundle);
    let causal_rules: Vec<String> = applied_causal_rules(&bundle).into_iter().collect();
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
            Some(json!({
                "source_step": action.step,
                "target_env": action.target_env,
                "action": name,
                "alias": alias,
                "expect": expect,
            }))
        })
        .collect();
    Ok(json!({
        "consistency": format!("{:?}", bundle.manifest.consistency),
        "sessions": bundle.manifest.sessions,
        "user_actions": timeline,
        "synthetic_draft": draft,
        "causal_edge_rules": causal_rules,
        "causal_link_count": bundle.causal_links.len(),
        "unrecorded": Vec::<&str>::new(),
    })
    .to_string())
}

/// Strictly verify an `RSB1` bundle against one of the 6 scenarios' required roles,
/// required A1 user actions, forbidden user actions, and required applied Bridge causal edges.
pub fn verify_scenario_bundle(
    scenario: SmokeScenario,
    launch: u8,
    bytes: &[u8],
) -> Result<String, String> {
    if launch == 0 {
        return Err("launch must be >= 1".into());
    }
    let bundle = checked_bundle(bytes)?;
    let workspace = bundle_workspace_id(&bundle)?;
    validate_smoke_workspace_id(&workspace)?;

    // 1. Verify all required session roles are recorded and integrity-verified.
    for required_role in scenario.required_roles(launch) {
        let present = bundle
            .manifest
            .sessions
            .iter()
            .any(|s| s.kind == *required_role && s.integrity_verified);
        if !present {
            return Err(format!(
                "scenario `{}` launch {launch} missing required verified session role `{required_role}`",
                scenario.as_str()
            ));
        }
    }

    // 2. Verify required and forbidden A1 user actions.
    let timeline = project_a1_user_timeline(&bundle);
    let observed_actions: BTreeSet<&str> =
        timeline.iter().map(|e| e.action_name.as_str()).collect();
    for group in scenario.required_user_action_groups(launch) {
        if !group.iter().any(|action| observed_actions.contains(action)) {
            return Err(format!(
                "scenario `{}` launch {launch} missing required user action (one of {:?}); observed {:?}",
                scenario.as_str(),
                group,
                observed_actions
            ));
        }
    }
    for forbidden in scenario.forbidden_user_actions(launch) {
        if observed_actions.contains(forbidden) {
            return Err(format!(
                "scenario `{}` launch {launch} contained forbidden user action `{forbidden}`",
                scenario.as_str()
            ));
        }
    }

    // 3. Verify all required applied Bridge causal edges exist inside the cut.
    let applied_rules = applied_causal_rules(&bundle);
    for required_rule in scenario.required_causal_edges(launch) {
        if !applied_rules.contains(*required_rule) {
            return Err(format!(
                "scenario `{}` launch {launch} missing required applied Bridge causal edge `{required_rule}`; observed {:?}",
                scenario.as_str(),
                applied_rules
            ));
        }
    }

    Ok(json!({
        "scenario": scenario.as_str(),
        "launch": launch,
        "workspace_id": workspace,
        "consistency": "M2CausalClosed",
        "unrecorded": Vec::<&str>::new(),
        "sessions": bundle.manifest.sessions,
        "user_actions": timeline,
        "causal_edge_rules": applied_rules.into_iter().collect::<Vec<_>>(),
    })
    .to_string())
}

/// Companion sanitized R3 management lifecycle proof for Scenario 5 (`management_observe_cancel`).
///
/// Strictly separate from `RsBundle.manifest.sessions[*].integrity_verified`: NEVER fakes
/// deterministic RST4 replay integrity from `MetadataOnly` counts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagementLifecycleProof {
    pub schema_version: u32,
    pub proof_class: String,
    /// Must ALWAYS be `false` — R3 sanitized lifecycle proofs never claim RST4 replay integrity.
    pub integrity_verified_for_rst4: bool,
    pub run_id: String,
    pub round: u32,
    pub platform: String,
    pub workspace_id: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub auth_generation: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub sequence_start: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub sequence_end: u64,
    pub sequence_numbers: Vec<u64>,
    pub evicted_events: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub event_cursor: u64,
    pub cursor_aligned: bool,
    pub terminal_receipt_id: String,
    pub terminal_status: String,
    pub pending_zero_targets_verified: bool,
    pub pagination_verified: bool,
    pub unknown_enum_handled: bool,
    pub replacement_retry_verified: bool,
    pub late_progress_ignored: bool,
    pub revocation_drained: bool,
    pub redirect_rejected: bool,
    pub no_ambient_credentials: bool,
}

fn contains_secret_leak(raw: &str) -> bool {
    let lowered = raw.to_ascii_lowercase();
    for forbidden in [
        "bearer ",
        "authorization:",
        "x-trove-management",
        "smoke-bearer-",
        "smoke-mgmt-tok-",
        "password=",
        "secret_key",
        "api_key=",
    ] {
        if lowered.contains(forbidden) {
            return true;
        }
    }
    false
}

/// Validate a companion sanitized R3 management lifecycle proof JSON for Scenario 5.
pub fn verify_management_lifecycle_proof(
    proof_json: &str,
    expected_run_id: &str,
    expected_round: u32,
    expected_platform: &str,
    expected_workspace_id: &str,
) -> Result<String, String> {
    if contains_secret_leak(proof_json) {
        return Err("management lifecycle proof leaked sensitive credential material".into());
    }
    let proof: ManagementLifecycleProof = serde_json::from_str(proof_json).map_err(|_| {
        "invalid management lifecycle proof JSON or non-canonical U64String".to_owned()
    })?;
    if proof.schema_version != 1 {
        return Err("unsupported management lifecycle proof schema_version".into());
    }
    if proof.proof_class != "r3_sanitized_lifecycle" {
        return Err(
            "management lifecycle proof must declare proof_class = r3_sanitized_lifecycle".into(),
        );
    }
    if proof.integrity_verified_for_rst4 {
        return Err(
            "R3 sanitized management proof MUST NOT claim integrity_verified_for_rst4 = true"
                .into(),
        );
    }
    validate_smoke_workspace_id(&proof.workspace_id)?;
    if proof.run_id != expected_run_id
        || proof.round != expected_round
        || proof.platform != expected_platform
        || proof.workspace_id != expected_workspace_id
    {
        return Err("management lifecycle proof identity mismatch".into());
    }
    if proof.evicted_events != 0 {
        return Err("management lifecycle proof has evicted events".into());
    }
    if !proof.cursor_aligned || proof.event_cursor < proof.sequence_end {
        return Err("management lifecycle proof cursor not aligned with terminal sequence".into());
    }
    if proof.sequence_numbers.is_empty()
        || proof.sequence_start == 0
        || proof.sequence_end < proof.sequence_start
        || *proof.sequence_numbers.first().unwrap_or(&0) != proof.sequence_start
        || *proof.sequence_numbers.last().unwrap_or(&0) != proof.sequence_end
    {
        return Err("management lifecycle proof sequence bounds invalid".into());
    }
    for pair in proof.sequence_numbers.windows(2) {
        if pair[1] != pair[0].saturating_add(1) {
            return Err("management lifecycle proof sequence numbers are not contiguous".into());
        }
    }
    if proof.terminal_receipt_id.trim().is_empty()
        || !matches!(
            proof.terminal_status.as_str(),
            "revoked_drained" | "cancelled" | "completed"
        )
    {
        return Err("management lifecycle proof missing valid terminal receipt or status".into());
    }
    let flags = [
        (
            "pending_zero_targets_verified",
            proof.pending_zero_targets_verified,
        ),
        ("pagination_verified", proof.pagination_verified),
        ("unknown_enum_handled", proof.unknown_enum_handled),
        (
            "replacement_retry_verified",
            proof.replacement_retry_verified,
        ),
        ("late_progress_ignored", proof.late_progress_ignored),
        ("revocation_drained", proof.revocation_drained),
        ("redirect_rejected", proof.redirect_rejected),
        ("no_ambient_credentials", proof.no_ambient_credentials),
    ];
    for (name, ok) in flags {
        if !ok {
            return Err(format!(
                "management lifecycle proof missing required verification flag `{name}`"
            ));
        }
    }
    Ok(json!({
        "proof_class": proof.proof_class,
        "integrity_verified_for_rst4": false,
        "sequence_count": proof.sequence_numbers.len(),
        "workspace_id": proof.workspace_id,
        "terminal_status": proof.terminal_status,
    })
    .to_string())
}

/// Strict full-envelope correlation across all 6 scenarios: validates identity, canonical
/// `U64String` fields, close reports, `M2CausalClosed` per-scenario bundles, companion R3
/// management proofs, and Scenario 4 crash-injection reconciliation.
pub fn correlate_strict(
    correlation_json: &str,
    report_json: &str,
    bundle_bytes: Option<&[u8]>,
    management_proof_json: Option<&str>,
) -> Result<String, String> {
    let envelope: CorrelationEnvelope = serde_json::from_str(correlation_json)
        .map_err(|_| "invalid correlation envelope or non-canonical U64String".to_owned())?;
    envelope.validate_identity()?;

    let report_val: serde_json::Value =
        serde_json::from_str(report_json).map_err(|_| "invalid smoke report JSON".to_owned())?;

    // Cross-check report identity fields when present in top-level or nested `correlation`.
    let report_corr = report_val.get("correlation").unwrap_or(&report_val);
    if let Some(s) = report_corr
        .get("scenario")
        .and_then(serde_json::Value::as_str)
        && s != envelope.scenario.as_str()
    {
        return Err("correlation scenario mismatch with report".into());
    }
    if let Some(r) = report_corr
        .get("run_id")
        .and_then(serde_json::Value::as_str)
        && r != envelope.run_id
    {
        return Err("correlation run_id mismatch with report".into());
    }
    if let Some(rd) = report_corr.get("round").and_then(serde_json::Value::as_u64)
        && rd != u64::from(envelope.round)
    {
        return Err("correlation round mismatch with report".into());
    }
    if let Some(p) = report_corr
        .get("platform")
        .and_then(serde_json::Value::as_str)
        && p != envelope.platform
    {
        return Err("correlation platform mismatch with report".into());
    }
    if let Some(l) = report_corr
        .get("launch")
        .and_then(serde_json::Value::as_u64)
        && l != u64::from(envelope.launch)
    {
        return Err("correlation launch mismatch with report".into());
    }
    if let Some(w) = report_corr
        .get("workspace_id")
        .and_then(serde_json::Value::as_str)
        && w != envelope.workspace_id
    {
        return Err("correlation workspace_id mismatch with report".into());
    }
    if let Some(lib) = report_corr
        .get("library_id")
        .and_then(serde_json::Value::as_str)
        && lib != envelope.library_id
    {
        return Err("correlation library_id mismatch with report".into());
    }

    match envelope.exit_mode {
        RunExitMode::NormalExit => {
            let bytes = bundle_bytes.ok_or("normal-exit run missing required RSB1 bundle")?;
            let verified = verify_scenario_bundle(envelope.scenario, envelope.launch, bytes)?;
            let bundle = checked_bundle(bytes)?;
            let bundle_ws = bundle_workspace_id(&bundle)?;
            if bundle_ws != envelope.workspace_id {
                return Err("RSB1 bundle workspace_id mismatch".into());
            }
            if envelope.scenario == SmokeScenario::SearchAndRate
                && report_val.get("steps").is_some()
            {
                let span = bundle
                    .manifest
                    .sessions
                    .iter()
                    .find(|s| s.kind == "action_center")
                    .ok_or("missing action_center session")?;
                let tape = bundle
                    .session_tapes
                    .get(&span.instance_id)
                    .ok_or("missing action_center tape")?;
                let mut player =
                    ReplayPlayer::<ActionCenter>::from_cloneable(tape, ReplayLimits::default())
                        .map_err(|e| e.to_string())?;
                let frame = player
                    .seek(player.summary().total_events)
                    .map_err(|e| e.to_string())?;
                crate::smoke::match_bundle_recording(
                    report_json,
                    envelope.launch,
                    &envelope.workspace_id,
                    frame.view.clone(),
                )?;
            }
            let mgmt_proof_summary = if envelope.scenario.requires_management_proof() {
                let proof_raw = management_proof_json.ok_or(
                    "scenario management_observe_cancel requires companion sanitized R3 management proof",
                )?;
                let summary = verify_management_lifecycle_proof(
                    proof_raw,
                    &envelope.run_id,
                    envelope.round,
                    &envelope.platform,
                    &envelope.workspace_id,
                )?;
                Some(serde_json::from_str::<serde_json::Value>(&summary).unwrap_or(json!(null)))
            } else {
                None
            };
            let bundle_val: serde_json::Value =
                serde_json::from_str(&verified).map_err(|e| e.to_string())?;
            Ok(json!({
                "mode": "normal_exit",
                "scenario": envelope.scenario.as_str(),
                "run_id": envelope.run_id,
                "round": envelope.round,
                "platform": envelope.platform,
                "launch": envelope.launch,
                "workspace_id": envelope.workspace_id,
                "library_id": envelope.library_id,
                "bundle": bundle_val,
                "management_proof": mgmt_proof_summary,
            })
            .to_string())
        }
        RunExitMode::CrashInjection { point } => {
            if bundle_bytes.is_some() {
                return Err(
                    "crash-injection run MUST NOT supply a fabricated normal-exit RSB1 bundle"
                        .into(),
                );
            }
            let crash_val = report_val
                .get("crash_injection")
                .ok_or("crash-injection report missing crash_injection evidence")?;
            let crash: CrashInjectionEvidence = serde_json::from_value(crash_val.clone())
                .map_err(|_| "invalid crash_injection evidence".to_owned())?;
            if crash.point != point {
                return Err("crash_injection point does not match correlation exit_mode".into());
            }
            crash.validate()?;
            Ok(json!({
                "mode": "crash_injection",
                "point": point.as_str(),
                "scenario": envelope.scenario.as_str(),
                "run_id": envelope.run_id,
                "round": envelope.round,
                "platform": envelope.platform,
                "launch": envelope.launch,
                "workspace_id": envelope.workspace_id,
                "library_id": envelope.library_id,
                "command_id": crash.command_id,
                "reconciled_status": crash.post_reopen_reconciled_status,
            })
            .to_string())
        }
    }
}

/// Verify the actual launch and rating command before crediting an `RSB1` coordinator bundle.
/// Also invokes [`verify_scenario_bundle`] for the report's scenario (defaulting to
/// `search_and_rate`) so required roles (`view` + `inspector` on launch 1, `view` on launch 2,
/// plus core roles) and user actions cannot be bypassed.
pub fn correlate(report: &str, launch: u8, workspace: &str, bytes: &[u8]) -> Result<(), String> {
    if bytes.starts_with(b"RST4") {
        return Err(
            "standalone RST4 tapes are retired; expected an RSB1 coordinator bundle".into(),
        );
    }
    let scenario = serde_json::from_str::<serde_json::Value>(report)
        .ok()
        .and_then(|v| {
            v.get("scenario")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .map(|raw| SmokeScenario::parse(&raw))
        .transpose()?
        .unwrap_or(SmokeScenario::SearchAndRate);
    let _ = verify_scenario_bundle(scenario, launch, bytes)?;
    let bundle = checked_bundle(bytes)?;
    if bundle_workspace_id(&bundle)? != workspace {
        return Err("recording belongs to a different workspace".into());
    }
    let span = bundle
        .manifest
        .sessions
        .iter()
        .find(|s| s.kind == "action_center")
        .ok_or("missing session")?;
    let tape = bundle
        .session_tapes
        .get(&span.instance_id)
        .ok_or("missing recording")?;
    let mut player = ReplayPlayer::<ActionCenter>::from_cloneable(tape, ReplayLimits::default())
        .map_err(|e| e.to_string())?;
    let frame = player
        .seek(player.summary().total_events)
        .map_err(|e| e.to_string())?;
    crate::smoke::match_bundle_recording(report, launch, workspace, frame.view.clone())
}

async fn scheduled_strict<S>(
    kind: &str,
    tape: &[u8],
    host_select: Option<fn(&S::Work) -> Option<u64>>,
) -> Result<serde_json::Value, String>
where
    S: rust_state::RuntimeFeature + FlightReplayable + Clone,
    S::Intent: PartialEq + Clone,
    S::Reply: PartialEq + Clone + Sync,
    S::Work: PartialEq + Clone + Sync,
{
    let limits = ReplayLimits::default();
    let initial = match ReplayEnvironment::<S>::from_tape_bytes(tape, limits) {
        Ok(mut env) => Box::pin(env.run_to_end()).await,
        Err(error) => Err(error),
    };
    let result = match (initial, host_select) {
        (Err(ReplayEnvError::UnsupportedTapeSchedule(_)), Some(select)) => {
            let host_cfg = ReplayHostConfig {
                session: 1,
                select,
                capacity: NonZeroUsize::new(256).expect("non-zero replay host capacity"),
            };
            match ReplayEnvironment::<S>::from_host_tape_bytes(tape, limits, host_cfg, None) {
                Ok(mut env) => Box::pin(env.run_to_end()).await,
                Err(error) => Err(error),
            }
        }
        (other, _) => other,
    };
    match result {
        Ok(report) => Ok(json!({"verified": true, "events": report.executed_events})),
        Err(error) => Err(format!(
            "required role `{kind}` failed or skipped environment replay: {error}"
        )),
    }
}

/// Strictly verify environment replay for every session in the `RSB1` coordinator bundle.
/// Standalone `RST4` tapes and any required role that fails or would be skipped (non-empty
/// checkpoint, unsupported schedule, or divergence) are explicitly REJECTED with `Err`.
pub async fn verify_environment(bytes: &[u8]) -> Result<String, String> {
    if bytes.starts_with(b"RST4") {
        return Err(
            "standalone RST4 tapes are retired; expected an RSB1 coordinator bundle".into(),
        );
    }
    let mut sessions = Vec::new();
    let bundle = checked_bundle(bytes)?;
    for span in &bundle.manifest.sessions {
        let id = span.instance_id;
        let tape = &bundle.session_tapes[&id];
        let status = match span.kind.as_str() {
            "connection" => {
                Box::pin(scheduled_strict::<ConnectionSession>(
                    "connection",
                    tape,
                    None,
                ))
                .await
            }
            "workspace" => {
                Box::pin(scheduled_strict::<WorkspaceSession>(
                    "workspace",
                    tape,
                    Some(workspace_host_select),
                ))
                .await
            }
            "action_center" => {
                Box::pin(scheduled_strict::<ActionCenter>(
                    "action_center",
                    tape,
                    None,
                ))
                .await
            }
            "thumbnails" => {
                Box::pin(scheduled_strict::<ThumbnailWindowSession>(
                    "thumbnails",
                    tape,
                    Some(thumbnail_host_select),
                ))
                .await
            }
            "view" => Box::pin(scheduled_strict::<ViewSession>("view", tape, None)).await,
            "media_stage" => {
                Box::pin(scheduled_strict::<MediaStageSession>(
                    "media_stage",
                    tape,
                    Some(media_host_select),
                ))
                .await
            }
            "inspector" => {
                Box::pin(scheduled_strict::<InspectorSession>(
                    "inspector",
                    tape,
                    None,
                ))
                .await
            }
            _ => Err("unknown smoke session kind".into()),
        }
        .map_err(|error| format!("{} session {id}: {error}", span.kind))?;
        sessions.push(json!({"instance_id": id, "kind": span.kind, "result": status}));
    }
    Ok(json!({"sessions": sessions}).to_string())
}

/// Strictly verify environment replay for every session in the `RSB1` coordinator bundle
/// AND require every role mandated by `(scenario, launch)` to be present with `verified: true`
/// and zero `skipped` markers.
pub async fn verify_scenario_environment(
    scenario: SmokeScenario,
    launch: u8,
    bytes: &[u8],
) -> Result<String, String> {
    if launch == 0 {
        return Err("launch must be >= 1".into());
    }
    let report_json = verify_environment(bytes).await?;
    verify_environment_report(&report_json, scenario.required_roles(launch))?;
    Ok(report_json)
}

/// Validate an environment replay report JSON, rejecting any required role that is missing,
/// unverified, or marked `skipped`.
pub fn verify_environment_report(report_json: &str, required_roles: &[&str]) -> Result<(), String> {
    let doc: serde_json::Value = serde_json::from_str(report_json)
        .map_err(|_| "invalid environment replay report JSON".to_owned())?;
    let sessions = doc
        .get("sessions")
        .and_then(serde_json::Value::as_array)
        .ok_or("environment report missing sessions array")?;
    for role in required_roles {
        let matching: Vec<_> = sessions
            .iter()
            .filter(|s| s.get("kind").and_then(serde_json::Value::as_str) == Some(*role))
            .collect();
        if matching.is_empty() {
            return Err(format!("environment report missing required role `{role}`"));
        }
        for entry in matching {
            let result = entry
                .get("result")
                .ok_or_else(|| format!("environment report role `{role}` missing result"))?;
            if result.get("skipped").is_some()
                || result.get("verified").and_then(serde_json::Value::as_bool) != Some(true)
            {
                return Err(format!(
                    "required role `{role}` was skipped or unverified in environment replay"
                ));
            }
        }
    }
    Ok(())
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
        Feature, Input, Store,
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
        assert_eq!(report["unrecorded"], json!([]));
        assert_eq!(
            report["user_actions"][0]["action_name"],
            "test_capabilities"
        );
        let scheduled_str = verify_environment(&bytes).await.unwrap();
        verify_environment_report(
            &scheduled_str,
            &["connection", "workspace", "action_center", "thumbnails"],
        )
        .unwrap();
        let scheduled: serde_json::Value = serde_json::from_str(&scheduled_str).unwrap();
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

    fn example_search_and_rate_launch2() -> RsBundle {
        let rec = crate::coordinator_recording::CoordinatorRecording::new();
        let mut conn_store = Store::new(ConnectionSession::new("local", "ui-smoke-test"));
        let mut conn_log = FlightLog::new_flight(&conn_store, rec.config.clone(), 1).unwrap();
        let conn_input = Input::Send(ConnectionIntent::UpdateCapabilities {
            capabilities: Capabilities::all(),
        });
        let conn_step = conn_store.step_at(1, &conn_input);
        conn_log
            .record_input(
                &conn_store,
                0,
                1,
                1,
                &conn_input,
                &conn_step,
                &conn_store.state().view(),
                &DispatchMeta::user().with_action("test_capabilities"),
            )
            .unwrap();
        let conn_tape = conn_log
            .export_tape(&conn_store, None, TapeMeta::default())
            .unwrap()
            .to_bytes()
            .unwrap();
        let conn_session = Arc::new(
            decode_tape_index::<ConnectionSession>(
                1,
                "connection",
                0,
                true,
                false,
                None,
                conn_tape,
                &ReplayLimits::default(),
            )
            .unwrap(),
        );

        let spec = trove_core::library::views::app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;
        let mut view_store = Store::new(ViewSession::new("view-1", "recent_imports", spec));
        let mut view_log = FlightLog::new_flight(&view_store, rec.config.clone(), 5).unwrap();
        let search_input = Input::Send(crate::ViewIntent::SubmitSearch);
        let search_step = view_store.step_at(2, &search_input);
        view_log
            .record_input(
                &view_store,
                0,
                2,
                2,
                &search_input,
                &search_step,
                &view_store.state().view(),
                &DispatchMeta::user().with_action("submit_search"),
            )
            .unwrap();
        let view_tape = view_log
            .export_tape(&view_store, None, TapeMeta::default())
            .unwrap()
            .to_bytes()
            .unwrap();
        let view_session = Arc::new(
            decode_tape_index::<ViewSession>(
                5,
                "view",
                0,
                true,
                false,
                None,
                view_tape,
                &ReplayLimits::default(),
            )
            .unwrap(),
        );
        let sessions = vec![
            conn_session,
            session(2, "workspace", WorkspaceSession::new("ui-smoke-test"), None),
            session(3, "action_center", ActionCenter::new(), None),
            session(
                4,
                "thumbnails",
                ThumbnailWindowSession::new("test", ResourceBudget::default()),
                None,
            ),
            view_session,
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

    #[test]
    fn rejects_an_unrelated_reopen_report_even_with_the_bundles_workspace_argument() {
        let missing_view_bytes = example().to_bytes(1).unwrap();
        let id = "ui-smoke-test";
        // Launch 2 of search_and_rate MUST reject a bundle missing required `view` role!
        assert!(
            correlate(&reopened_report("web", id), 2, id, &missing_view_bytes).is_err(),
            "correlate MUST invoke verify_scenario_bundle and reject missing `view` role"
        );
        let bytes = example_search_and_rate_launch2().to_bytes(1).unwrap();
        for platform in ["web", "electron", "mac"] {
            correlate(&reopened_report(platform, id), 2, id, &bytes).unwrap();
            let other = reopened_report(platform, "ui-smoke-other");
            assert!(correlate(&other, 2, id, &bytes).is_err());
        }
    }

    #[test]
    fn rejects_retired_standalone_rst4_tapes_on_all_platforms() {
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
        let own = tape(&format!("0.1.0+workspace.{a}"));
        for platform in ["mac", "web", "electron"] {
            let err = correlate(&reopened_report(platform, a), 2, a, &own).unwrap_err();
            assert!(err.contains("RSB1"), "unexpected error: {err}");
        }
    }

    #[test]
    fn refuses_m1_downgrade_missing_thumbnails_truncated_and_forged_timeline() {
        let mut bundle = example();
        // False causal closure rejected.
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

        // M1Parallel downgrade MUST now be explicitly REJECTED.
        let mut m1 = example();
        m1.manifest.consistency = ConsistencyMode::M1Parallel;
        let err = verify_bundle(&m1.to_bytes(1).unwrap()).unwrap_err();
        assert!(err.contains("M1Parallel"), "unexpected error: {err}");

        // Missing thumbnails session MUST be explicitly REJECTED.
        let mut no_thumbs = example();
        let thumb_id = no_thumbs
            .manifest
            .sessions
            .iter()
            .find(|s| s.kind == "thumbnails")
            .unwrap()
            .instance_id;
        no_thumbs
            .manifest
            .sessions
            .retain(|s| s.kind != "thumbnails");
        no_thumbs.session_tapes.remove(&thumb_id);
        let err = verify_bundle(&no_thumbs.to_bytes(1).unwrap()).unwrap_err();
        assert!(err.contains("thumbnails"), "unexpected error: {err}");

        // Truncated bundle bytes MUST be rejected.
        let valid_bytes = example().to_bytes(1).unwrap();
        assert!(verify_bundle(&valid_bytes[..valid_bytes.len() / 2]).is_err());

        // Forged timeline MUST be rejected.
        let mut forged = example();
        forged.global_event_index[0].action_name = Some("forged".into());
        assert!(verify_bundle(&forged.to_bytes(1).unwrap()).is_err());
    }

    #[test]
    fn validates_r3_management_proof_separately_and_rejects_spoofing_or_leaks() {
        let valid = json!({
            "schema_version": 1,
            "proof_class": "r3_sanitized_lifecycle",
            "integrity_verified_for_rst4": false,
            "run_id": "run-mgmt-1",
            "round": 1,
            "platform": "web",
            "workspace_id": "ui-smoke-mgmt",
            "auth_generation": "2",
            "sequence_start": "1",
            "sequence_end": "3",
            "sequence_numbers": [1, 2, 3],
            "evicted_events": 0,
            "event_cursor": "3",
            "cursor_aligned": true,
            "terminal_receipt_id": "rcpt-001",
            "terminal_status": "revoked_drained",
            "pending_zero_targets_verified": true,
            "pagination_verified": true,
            "unknown_enum_handled": true,
            "replacement_retry_verified": true,
            "late_progress_ignored": true,
            "revocation_drained": true,
            "redirect_rejected": true,
            "no_ambient_credentials": true
        });
        verify_management_lifecycle_proof(
            &valid.to_string(),
            "run-mgmt-1",
            1,
            "web",
            "ui-smoke-mgmt",
        )
        .unwrap();

        // Reject faking RST4 integrity_verified
        let mut spoofed = valid.clone();
        spoofed["integrity_verified_for_rst4"] = json!(true);
        assert!(
            verify_management_lifecycle_proof(
                &spoofed.to_string(),
                "run-mgmt-1",
                1,
                "web",
                "ui-smoke-mgmt"
            )
            .is_err()
        );

        // Reject secret leak in proof
        let mut leaked = valid.clone();
        leaked["terminal_receipt_id"] = json!("Bearer top-secret-token");
        assert!(
            verify_management_lifecycle_proof(
                &leaked.to_string(),
                "run-mgmt-1",
                1,
                "web",
                "ui-smoke-mgmt"
            )
            .is_err()
        );

        // Reject skipped required role in environment report
        let skipped = json!({
            "sessions": [
                {"kind": "connection", "result": {"verified": true, "events": 1}},
                {"kind": "thumbnails", "result": {"verified": false, "skipped": "non-empty checkpoint"}}
            ]
        });
        assert!(
            verify_environment_report(&skipped.to_string(), &["connection", "thumbnails"]).is_err()
        );
    }
}
