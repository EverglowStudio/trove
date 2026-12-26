//! Opt-in (`flight-recording`) multi-session `RSB1` bundle export, in-situ
//! `BridgeCausalEvent` recording, distinct `session_instance_id` tracking (R12),
//! A1 user timeline projection, and A2 synthetic action script export for
//! [`super::TroveUiCoordinator`].

use crate::error::PaneId;
use rust_state::{
    BridgeCausalEvent, BridgeCausalOutcome, Engine, RuntimeFeature,
    recording::{
        FlightConfig, FlightError, FlightReplayable, Integrity, RecordingPolicy, RecordingProfile,
        ReplayLimits, ReplayPlayer, TapeMeta,
        bundle::{
            A1TimelineEntry, ActionScriptEntry, BundleLogEntry, BundleManifest,
            CausalDeliveryOutcome, CausalLink, ConsistencyMode, GlobalEventEntry, RsBundle,
            SessionSpan, project_a1_user_timeline, verify_causal_closure,
        },
    },
};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

/// Maximum number of in-situ `BridgeCausalEvent` edges retained in memory.
pub const MAX_CAUSAL_EDGES: usize = 4096;
/// Maximum number of retired pane session tapes retained for R12 replay export.
pub const MAX_RETIRED_SESSIONS: usize = 64;

#[derive(Clone, Debug)]
pub(crate) struct SessionMeta {
    pub instance_id: u64,
    pub kind: &'static str,
    pub created_global_seq: u64,
    pub recorded: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct RecordedCausalEdge {
    pub source_instance: u64,
    pub fact_cursor: u64,
    pub rule: String,
    pub delivery_index: u64,
    pub target_instance: Option<u64>,
    pub target_sequence: Option<u64>,
    pub outcome: CausalDeliveryOutcome,
}

#[derive(Clone, Debug)]
pub(crate) struct DecodedSessionIndex {
    pub span: SessionSpan,
    pub tape_bytes: Vec<u8>,
    pub global_entries: Vec<GlobalEventEntry>,
    pub fact_to_event: BTreeMap<u64, u64>,
    pub seq_to_event: BTreeMap<u64, u64>,
}

pub(crate) struct CoordinatorRecording {
    pub enabled: bool,
    pub config: FlightConfig,
    pub global_sequence: Arc<AtomicU64>,
    pub next_instance_id: Arc<AtomicU64>,
    pub connection: SessionMeta,
    pub workspace: SessionMeta,
    pub action_center: SessionMeta,
    pub thumbnails: SessionMeta,
    pub active_views: BTreeMap<PaneId, SessionMeta>,
    pub active_media: BTreeMap<PaneId, SessionMeta>,
    pub active_inspectors: BTreeMap<PaneId, SessionMeta>,
    pub retired_sessions: VecDeque<DecodedSessionIndex>,
    pub retired_sessions_evicted: bool,
    pub causal_edges: VecDeque<RecordedCausalEdge>,
    pub causal_edges_evicted: bool,
}

impl CoordinatorRecording {
    pub fn new() -> Self {
        let global_sequence = Arc::new(AtomicU64::new(0));
        let next_instance_id = Arc::new(AtomicU64::new(1));
        let alloc = |seq: &AtomicU64| seq.fetch_add(1, Ordering::AcqRel);
        let config = FlightConfig::default().with_global_sequence(Arc::clone(&global_sequence));
        let connection = SessionMeta {
            instance_id: alloc(&next_instance_id),
            kind: "connection",
            created_global_seq: 0,
            recorded: false,
        };
        let workspace = SessionMeta {
            instance_id: alloc(&next_instance_id),
            kind: "workspace",
            created_global_seq: 0,
            recorded: false,
        };
        let action_center = SessionMeta {
            instance_id: alloc(&next_instance_id),
            kind: "action_center",
            created_global_seq: 0,
            recorded: false,
        };
        let thumbnails = SessionMeta {
            instance_id: alloc(&next_instance_id),
            kind: "thumbnails",
            created_global_seq: 0,
            recorded: false,
        };
        Self {
            enabled: false,
            config,
            global_sequence,
            next_instance_id,
            connection,
            workspace,
            action_center,
            thumbnails,
            active_views: BTreeMap::new(),
            active_media: BTreeMap::new(),
            active_inspectors: BTreeMap::new(),
            retired_sessions: VecDeque::new(),
            retired_sessions_evicted: false,
            causal_edges: VecDeque::new(),
            causal_edges_evicted: false,
        }
    }

    pub fn alloc_pane(&self, kind: &'static str) -> SessionMeta {
        // `BundleTimelineIndex` treats `created_global_seq` as inclusive (`gseq >= created`),
        // so a newly spawned pane starts strictly after the last emitted global event.
        SessionMeta {
            instance_id: self.next_instance_id.fetch_add(1, Ordering::AcqRel),
            kind,
            created_global_seq: self.global_sequence.load(Ordering::Acquire).saturating_add(1),
            recorded: false,
        }
    }

    pub fn push_causal_edge(&mut self, edge: RecordedCausalEdge) {
        if self.causal_edges.len() >= MAX_CAUSAL_EDGES {
            self.causal_edges.pop_front();
            self.causal_edges_evicted = true;
        }
        self.causal_edges.push_back(edge);
    }

    pub fn push_retired(&mut self, retired: DecodedSessionIndex) {
        if self.retired_sessions.len() >= MAX_RETIRED_SESSIONS {
            self.retired_sessions.pop_front();
            self.retired_sessions_evicted = true;
        }
        self.retired_sessions.push_back(retired);
    }
}

pub(crate) fn map_causal_outcome(outcome: &BridgeCausalOutcome) -> CausalDeliveryOutcome {
    match outcome {
        BridgeCausalOutcome::Applied => CausalDeliveryOutcome::Applied,
        BridgeCausalOutcome::Rejected(adm) => CausalDeliveryOutcome::Rejected(*adm),
        BridgeCausalOutcome::TargetClosed => CausalDeliveryOutcome::TargetClosed,
        BridgeCausalOutcome::TargetFailed(_) => CausalDeliveryOutcome::TargetFailed,
        BridgeCausalOutcome::TargetMissing => CausalDeliveryOutcome::TargetMissing,
    }
}

pub(crate) fn unquote_pane_key(raw: &str) -> String {
    serde_json::from_str::<String>(raw).unwrap_or_else(|_| raw.trim_matches('"').to_owned())
}

pub(crate) fn record_bridge_event(
    state: &Arc<Mutex<CoordinatorRecording>>,
    source_instance: u64,
    event: BridgeCausalEvent,
    resolve_target: impl FnOnce(&CoordinatorRecording, Option<&str>) -> Option<u64>,
) {
    let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
    let unquoted = event.target_key.as_deref().map(unquote_pane_key);
    let target_instance = resolve_target(&guard, unquoted.as_deref());
    guard.push_causal_edge(RecordedCausalEdge {
        source_instance,
        fact_cursor: event.fact_cursor,
        rule: event.rule.to_owned(),
        delivery_index: event.delivery_index,
        target_instance,
        target_sequence: event.target_sequence,
        outcome: map_causal_outcome(&event.outcome),
    });
}

pub(crate) async fn enable_engine_recording<S>(
    engine: &Engine<S>,
    config: &FlightConfig,
    meta: &SessionMeta,
) -> Result<(), FlightError>
where
    S: RuntimeFeature + rust_state::recording::FlightRecordable,
{
    engine
        .enable_flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            config.clone(),
            meta.instance_id,
        )
        .await
}

pub(crate) async fn export_session_index<S>(
    engine: &Engine<S>,
    meta: &SessionMeta,
    ended_global_seq: Option<u64>,
    tape_meta: TapeMeta,
    limits: &ReplayLimits,
) -> Result<DecodedSessionIndex, FlightError>
where
    S: RuntimeFeature + FlightReplayable + Clone,
{
    let tape = engine.export_flight_tape(None, tape_meta).await?;
    let tape_bytes = tape.to_bytes()?;
    decode_tape_index::<S>(
        meta.instance_id,
        meta.kind,
        meta.created_global_seq,
        ended_global_seq,
        tape_bytes,
        limits,
    )
}

pub(crate) fn decode_tape_index<S>(
    instance_id: u64,
    kind: &'static str,
    created_global_seq: u64,
    ended_global_seq: Option<u64>,
    tape_bytes: Vec<u8>,
    limits: &ReplayLimits,
) -> Result<DecodedSessionIndex, FlightError>
where
    S: FlightReplayable + Clone,
{
    let mut player = ReplayPlayer::<S>::from_cloneable(&tape_bytes, *limits)?;
    let summary = player.summary().clone();
    let integrity_verified = summary.integrity == Integrity::Verified;

    let mut global_entries = Vec::with_capacity(player.events().len());
    let mut seq_to_event = BTreeMap::new();
    for env in player.events() {
        seq_to_event.entry(env.store_seq).or_insert(env.event_index);
        if env.global_event_seq > 0 {
            global_entries.push(GlobalEventEntry {
                global_event_seq: env.global_event_seq,
                observed_ms: env.observed_ms,
                session_instance_id: instance_id,
                event_index: env.event_index,
                origin: env.origin,
                action_name: env.action_name.clone(),
                correlation_id: env.correlation_id.as_ref().map(|c| c.as_str().to_owned()),
            });
        }
    }

    let mut fact_to_event = BTreeMap::new();
    let mut fact_cursor = 0u64;
    let total_steps = player.len();
    for _ in 0..total_steps {
        let frame = player.step_forward()?;
        for _ in 0..frame.facts.len() {
            fact_cursor = fact_cursor.saturating_add(1);
            fact_to_event.insert(fact_cursor, frame.event_index);
        }
    }

    let span = SessionSpan {
        instance_id,
        kind: kind.to_owned(),
        schema: S::SCHEMA.to_owned(),
        window_start_event_index: summary.window_start_event_index,
        first_event_index: summary.first_event_index,
        last_event_index: summary.last_event_index,
        event_count: summary.total_events as u64,
        evicted_prefix_events: summary.evicted_prefix_events,
        created_global_seq,
        ended_global_seq,
        continuity: summary.continuity,
        completion: summary.completion,
        integrity_verified,
    };

    Ok(DecodedSessionIndex {
        span,
        tape_bytes,
        global_entries,
        fact_to_event,
        seq_to_event,
    })
}

pub(crate) fn assemble_bundle(
    meta: TapeMeta,
    decoded_sessions: Vec<DecodedSessionIndex>,
    causal_edges: Vec<RecordedCausalEdge>,
    causal_edges_evicted: bool,
    retired_sessions_evicted: bool,
    authorized_logs: Vec<BundleLogEntry>,
) -> RsBundle {
    let mut sessions = Vec::with_capacity(decoded_sessions.len());
    let mut session_tapes = BTreeMap::new();
    let mut global_event_index = Vec::new();
    let mut by_instance: BTreeMap<u64, &DecodedSessionIndex> = BTreeMap::new();

    for decoded in &decoded_sessions {
        sessions.push(decoded.span.clone());
        session_tapes.insert(decoded.span.instance_id, decoded.tape_bytes.clone());
        global_event_index.extend(decoded.global_entries.iter().cloned());
        by_instance.insert(decoded.span.instance_id, decoded);
    }
    sessions.sort_by_key(|s| (s.created_global_seq, s.instance_id));
    global_event_index.sort_by_key(|e| (e.global_event_seq, e.session_instance_id, e.event_index));

    let mut all_edges_closed = true;
    let mut causal_links = Vec::with_capacity(causal_edges.len());
    for edge in causal_edges {
        let source_event_index = by_instance
            .get(&edge.source_instance)
            .and_then(|s| s.fact_to_event.get(&edge.fact_cursor).copied());
        let target_event_index = match (edge.target_instance, edge.target_sequence) {
            (Some(ti), Some(seq)) => by_instance
                .get(&ti)
                .and_then(|t| t.seq_to_event.get(&seq).copied()),
            _ => None,
        };
        let (Some(target_instance), Some(src_ev)) = (edge.target_instance, source_event_index)
        else {
            if edge.outcome == CausalDeliveryOutcome::Applied {
                all_edges_closed = false;
            }
            continue;
        };
        if edge.outcome == CausalDeliveryOutcome::Applied && target_event_index.is_none() {
            all_edges_closed = false;
        }
        causal_links.push(CausalLink::BridgeEdge {
            source_instance: edge.source_instance,
            source_event_index: src_ev,
            fact_cursor: edge.fact_cursor,
            rule: edge.rule,
            delivery_index: edge.delivery_index,
            target_instance,
            target_event_index,
            outcome: edge.outcome,
        });
    }

    let mut bundle = RsBundle {
        manifest: BundleManifest {
            meta,
            consistency: ConsistencyMode::M1Parallel,
            sessions,
        },
        session_tapes,
        global_event_index,
        attempts: Vec::new(),
        publication_refs: Vec::new(),
        causal_links,
        authorized_logs,
    };

    let closed = all_edges_closed
        && !causal_edges_evicted
        && !retired_sessions_evicted
        && bundle.manifest.sessions.iter().all(|s| s.integrity_verified)
        && verify_causal_closure(&bundle).is_ok();
    if closed {
        bundle.manifest.consistency = ConsistencyMode::M2CausalClosed;
    }
    bundle
}

/// Track A2 helper: map an A1 user behavior timeline into synthetic test action
/// script entries strictly targeting `"synthetic_test"` (never raw reducer `Intent`s
/// and never production backends).
pub fn a1_to_synthetic_action_script(timeline: &[A1TimelineEntry]) -> Vec<ActionScriptEntry> {
    timeline
        .iter()
        .enumerate()
        .map(|(idx, entry)| {
            let mut params = BTreeMap::new();
            params.insert(
                "session_instance_id".to_owned(),
                entry.session_instance_id.to_string(),
            );
            params.insert("outcome".to_owned(), entry.outcome.clone());
            if let Some(ev) = entry.event_index {
                params.insert("event_index".to_owned(), ev.to_string());
            }
            if let Some(corr) = &entry.correlation_id {
                params.insert("correlation_id".to_owned(), corr.clone());
            }
            ActionScriptEntry {
                step: idx as u64 + 1,
                action: entry.action_name.clone(),
                target_env: "synthetic_test".to_owned(),
                wait_condition: Some("session_settled".to_owned()),
                params,
            }
        })
        .collect()
}

pub(crate) fn project_user_timeline(bundle: &RsBundle) -> Vec<A1TimelineEntry> {
    project_a1_user_timeline(bundle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::WorkspaceSession;
    use rust_state::{Feature, Input, Store, recording::FlightLog};

    #[test]
    fn recreating_same_pane_id_key_emits_distinct_non_colliding_session_spans() {
        let mut rec = CoordinatorRecording::new();
        rec.enabled = true;
        let first_meta = rec.alloc_pane("view");
        rec.active_views
            .insert("p1".to_owned(), first_meta.clone());

        let mut store1 = Store::new(WorkspaceSession::new("ws-1"));
        let mut log1 = FlightLog::new_flight(&store1, rec.config.clone(), first_meta.instance_id)
            .expect("flight log 1");
        let input1 = Input::Send(crate::workspace::WorkspaceIntent::UpdateJobsBadge {
            badge: crate::workspace::JobsBadge {
                active_count: 1,
                has_error: false,
            },
        });
        let step1 = store1.step_at(10, &input1);
        let view1 = store1.state().view();
        log1.record_input(
            &store1,
            0,
            10,
            10,
            &input1,
            &step1,
            &view1,
            &rust_state::recording::DispatchMeta::user().with_action("first_p1"),
        )
        .expect("record 1");
        let tape1 = log1
            .export_tape(&store1, None, TapeMeta::default())
            .expect("tape 1")
            .to_bytes()
            .expect("bytes 1");
        let ended_seq = rec.global_sequence.load(Ordering::Acquire);
        let decoded1 = decode_tape_index::<WorkspaceSession>(
            first_meta.instance_id,
            "workspace",
            first_meta.created_global_seq,
            Some(ended_seq),
            tape1,
            &ReplayLimits::default(),
        )
        .expect("decode 1");
        rec.active_views.remove("p1");
        rec.push_retired(decoded1);

        // Recreate exact same PaneId key `"p1"`.
        let second_meta = rec.alloc_pane("view");
        assert_ne!(first_meta.instance_id, second_meta.instance_id);
        assert!(second_meta.created_global_seq >= ended_seq);
        rec.active_views
            .insert("p1".to_owned(), second_meta.clone());

        let mut store2 = Store::new(WorkspaceSession::new("ws-2"));
        let mut log2 = FlightLog::new_flight(&store2, rec.config.clone(), second_meta.instance_id)
            .expect("flight log 2");
        let input2 = Input::Send(crate::workspace::WorkspaceIntent::UpdateJobsBadge {
            badge: crate::workspace::JobsBadge {
                active_count: 2,
                has_error: false,
            },
        });
        let step2 = store2.step_at(20, &input2);
        let view2 = store2.state().view();
        log2.record_input(
            &store2,
            0,
            20,
            20,
            &input2,
            &step2,
            &view2,
            &rust_state::recording::DispatchMeta::user().with_action("second_p1"),
        )
        .expect("record 2");
        let tape2 = log2
            .export_tape(&store2, None, TapeMeta::default())
            .expect("tape 2")
            .to_bytes()
            .expect("bytes 2");
        let decoded2 = decode_tape_index::<WorkspaceSession>(
            second_meta.instance_id,
            "workspace",
            second_meta.created_global_seq,
            None,
            tape2,
            &ReplayLimits::default(),
        )
        .expect("decode 2");

        let mut sessions: Vec<_> = rec.retired_sessions.iter().cloned().collect();
        sessions.push(decoded2);
        let bundle = assemble_bundle(
            TapeMeta::default(),
            sessions,
            Vec::new(),
            false,
            false,
            Vec::new(),
        );
        assert_eq!(bundle.manifest.sessions.len(), 2);
        assert_ne!(
            bundle.manifest.sessions[0].instance_id,
            bundle.manifest.sessions[1].instance_id
        );
        assert_eq!(
            bundle.manifest.sessions[0].ended_global_seq,
            Some(ended_seq)
        );
        assert!(bundle.manifest.sessions[1].created_global_seq >= ended_seq);
        let index = bundle.build_timeline_index().expect("timeline index");
        assert_eq!(index.len(), 2);
        assert_eq!(
            index.session_state(1, second_meta.instance_id),
            Some(rust_state::recording::bundle::SessionCursorState::NotCreated)
        );
        assert!(matches!(
            index.session_state(1, first_meta.instance_id),
            Some(rust_state::recording::bundle::SessionCursorState::Ended { .. })
        ));
        assert!(matches!(
            index.session_state(2, second_meta.instance_id),
            Some(rust_state::recording::bundle::SessionCursorState::At { .. })
        ));
    }
}
