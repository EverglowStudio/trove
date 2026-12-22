//! The extension persists only this bounded, content-free checkpoint. A native
//! port can disappear between any two steps. Never infer delivery from a timeout.
use super::{
    BridgeErrorCode as Code, BridgeJobState, BridgeResult, CaptureAdmission as Admission,
    CaptureCancellation as Cancellation, CaptureCommand, validate_id, wire,
};
use rust_state::{Context, Feature, Hub, Input, Metrics, Step, TaskId};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashSet;
use trove_browser_contract::MAX_MEDIA;
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Draft {
    id: String,
    clicked_at_ms: Option<u64>,
    selection_ms: Option<u64>,
    prepare_ms: Option<u64>,
    encode_ms: Option<u64>,
    entries: Vec<Selection>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    capture_id: String,
    groups: Vec<Vec<u64>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    id: String,
    clicked_at_ms: Option<u64>,
    selection_ms: Option<u64>,
    prepare_ms: Option<u64>,
    encode_ms: Option<u64>,
    target_node_id: String,
    entries: Vec<Entry>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    request_id: String,
    capture_key: String,
    captured_at_ms: Option<u64>,
    expires_at_ms: Option<u64>,
    dispatched_at_ms: Option<u64>,
    response_at_ms: Option<u64>,
    worker_ms: Option<u64>,
    roundtrip_ms: Option<u64>,
    received_at_ms: Option<u64>,
    plan_ms: Option<u64>,
    elapsed_ms: Option<u64>,
    artifact_digest: Option<String>,
    commands: Vec<Command>,
    checked: bool,
    acknowledged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Command {
    ordinals: Vec<u64>,
    reconciled: bool,
    #[serde(flatten)]
    report: CaptureCommand,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    requested_id: String,
    node_id: String,
    command_id: String,
    state: BridgeJobState,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Event {
    Prepare {
        draft: Draft,
        index: usize,
        target_node_id: String,
        capture_id: String,
        captured_at_ms: Option<u64>,
        expires_at_ms: Option<u64>,
    },
    Report {
        request_id: String,
        result: Box<BridgeResult>,
        worker_ms: Option<u64>,
        roundtrip_ms: Option<u64>,
    },
    Reconcile {
        request_id: String,
        jobs: Vec<Lookup>,
    },
    Acknowledge {
        request_id: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    checkpoint: Option<Batch>,
    event: Event,
}

// A malformed, browser-restored checkpoint rejects this RPC without tearing
// down other users of the native port.
pub(super) fn decode<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Box<Update>>, D::Error> {
    Ok(serde_json::from_value(serde_json::Value::deserialize(d)?).ok())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    checkpoint: Batch,
    index: usize,
    outcome: Outcome,
    code: Option<Code>,
    pending: Option<Pending>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    index: usize,
    command_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Dispatch,
    Unconfirmed,
    CaptureIncomplete,
    CaptureSubmitted,
}

/// Only these payload-free decisions may leave the native session's metrics buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    Prepared,
    Confirmed,
    Incomplete,
    Unknown,
    Reconciled,
    Acknowledged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Serialize, Deserialize))]
enum Fact {
    Prepared(usize),
    Reported(usize),
    Checked(usize),
    Acknowledged(usize),
    Blocked(usize),
}

fn v7(id: &str) -> bool {
    wire::uuid(id).is_ok()
        && id.as_bytes()[14] == b'7'
        && matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn key(request_id: &str, capture_id: &str) -> String {
    blake3::hash(format!("trove-capture-v1:{request_id}:{capture_id}").as_bytes())
        .to_hex()
        .to_string()
}

fn time(value: Option<u64>) -> Option<u64> {
    value.filter(|&n| n <= wire::JS_MAX)
}

impl Command {
    fn unknown(&self) -> bool {
        self.report.admission == Admission::Unknown
            || self.report.cancellation == Some(Cancellation::Unknown)
    }

    fn matches(&self, reply: &CaptureCommand) -> bool {
        reply.command_id == self.report.command_id
            && (reply.admission != Admission::Admitted
                || (reply.error.is_none()
                    && time(reply.start_ms).is_some()
                    && time(reply.submit_ms).is_some()
                    && time(reply.source_ms).is_some()))
    }

    fn reconcile(&mut self, job: &Lookup) {
        if self.report.admission == Admission::Unknown {
            self.report.admission = match job.state {
                BridgeJobState::Running | BridgeJobState::Completed => Admission::Admitted,
                BridgeJobState::Cancelled | BridgeJobState::Failed | BridgeJobState::Paused => {
                    Admission::Submitted
                }
                BridgeJobState::Unknown | BridgeJobState::Pending => return,
            };
            if self.report.error == Some(Code::Unconfirmed) {
                self.report.error = None;
                self.report.error_id = None;
            }
            self.reconciled = true;
        }
        if self.report.cancellation == Some(Cancellation::Unknown)
            && job.state == BridgeJobState::Cancelled
        {
            self.report.cancellation = Some(Cancellation::Cancelled);
        }
    }
}

impl Entry {
    fn outcome(&self) -> Outcome {
        if self.commands.iter().any(Command::unknown) {
            Outcome::Unconfirmed
        } else if self
            .commands
            .iter()
            .all(|c| c.report.admission == Admission::Admitted && c.report.cancellation.is_none())
        {
            Outcome::CaptureSubmitted
        } else {
            Outcome::CaptureIncomplete
        }
    }

    fn accept(&mut self, node: &str, result: &BridgeResult) -> bool {
        // The host emits exactly one ordered admission report. A second copy
        // cannot undo a partial report or subsequent read-only reconciliation.
        if self.response_at_ms.is_some() {
            return false;
        }
        match result {
            BridgeResult::CaptureReport {
                target_node_id,
                capture_id,
                received_at_ms,
                plan_ms,
                elapsed_ms,
                artifact_digest,
                commands,
            } if target_node_id == node
                && self.capture_key == key(&self.request_id, capture_id)
                && commands.len() == self.commands.len()
                && self
                    .commands
                    .iter()
                    .zip(commands)
                    .all(|(c, r)| c.matches(r)) =>
            {
                for (command, reply) in self.commands.iter_mut().zip(commands) {
                    if !command.reconciled {
                        command.report = reply.clone();
                        command.report.error_id = reply.error_id.clone().filter(|id| v7(id));
                        command.report.source_ms = time(reply.source_ms);
                        command.report.submit_ms = time(reply.submit_ms);
                        command.report.start_ms = time(reply.start_ms);
                        command.report.cancel_ms = time(reply.cancel_ms);
                    }
                }
                self.received_at_ms = time(Some(*received_at_ms));
                self.plan_ms = time(Some(*plan_ms));
                self.elapsed_ms = time(Some(*elapsed_ms));
                self.artifact_digest = artifact_digest.clone().filter(|d| digest(d));
            }
            BridgeResult::Error { code, .. }
                if *code != Code::Unconfirmed && !self.commands.iter().any(|c| c.reconciled) =>
            {
                for command in &mut self.commands {
                    command.report.admission = Admission::Unsent;
                    command.report.error = Some(*code);
                }
            }
            _ => return false,
        }
        true
    }
}

impl Batch {
    // Generate IDs outside the reducer. The first checkpoint already binds
    // every future command, even for a second group that was never dispatched.
    fn new(draft: &Draft, node: &str) -> Result<Self, Code> {
        if !(1..=2).contains(&draft.entries.len())
            || draft
                .entries
                .iter()
                .any(|s| !(1..=MAX_MEDIA).contains(&s.groups.len()))
        {
            return Err(Code::InvalidRequest);
        }
        let mut captures = HashSet::new();
        let mut entries = Vec::new();
        for selection in &draft.entries {
            if !crate::valid_id(&selection.capture_id) || !captures.insert(&selection.capture_id) {
                return Err(Code::InvalidRequest);
            }
            let request_id = Uuid::now_v7().to_string();
            entries.push(Entry {
                capture_key: key(&request_id, &selection.capture_id),
                request_id,
                commands: selection
                    .groups
                    .iter()
                    .map(|ordinals| Command {
                        ordinals: ordinals.clone(),
                        reconciled: false,
                        report: CaptureCommand {
                            command_id: Uuid::now_v7().to_string(),
                            admission: Admission::Unsent,
                            source_ms: None,
                            submit_ms: None,
                            start_ms: None,
                            cancel_ms: None,
                            cancellation: None,
                            error: None,
                            error_id: None,
                        },
                    })
                    .collect(),
                ..Default::default()
            });
        }
        Ok(Self {
            id: draft.id.clone(),
            target_node_id: node.to_owned(),
            entries,
            clicked_at_ms: time(draft.clicked_at_ms),
            selection_ms: time(draft.selection_ms),
            prepare_ms: time(draft.prepare_ms),
            encode_ms: time(draft.encode_ms),
        })
    }

    fn valid(&self) -> bool {
        let mut ids = HashSet::new();
        let mut ordinals = HashSet::new();
        v7(&self.id)
            && ids.insert(&self.id)
            && [
                self.clicked_at_ms,
                self.selection_ms,
                self.prepare_ms,
                self.encode_ms,
            ]
            .into_iter()
            .flatten()
            .all(|n| n <= wire::JS_MAX)
            && validate_id(&self.target_node_id).is_ok()
            && (1..=2).contains(&self.entries.len())
            && self.entries.iter().all(|e| {
                v7(&e.request_id)
                    && [
                        e.captured_at_ms,
                        e.expires_at_ms,
                        e.dispatched_at_ms,
                        e.response_at_ms,
                        e.worker_ms,
                        e.roundtrip_ms,
                        e.received_at_ms,
                        e.plan_ms,
                        e.elapsed_ms,
                    ]
                    .into_iter()
                    .flatten()
                    .all(|n| n <= wire::JS_MAX)
                    && (!e.acknowledged || e.checked)
                    && (e.dispatched_at_ms.is_some()
                        || (e.response_at_ms.is_none()
                            && !e.checked
                            && e.commands
                                .iter()
                                .all(|c| c.report.admission == Admission::Unsent && !c.reconciled)))
                    && ids.insert(&e.request_id)
                    && digest(&e.capture_key)
                    && e.artifact_digest.as_deref().is_none_or(digest)
                    && (1..=MAX_MEDIA).contains(&e.commands.len())
                    && e.commands.iter().map(|c| c.ordinals.len()).sum::<usize>() <= MAX_MEDIA
                    && e.commands.iter().all(|c| {
                        v7(&c.report.command_id)
                            && [
                                c.report.start_ms,
                                c.report.submit_ms,
                                c.report.source_ms,
                                c.report.cancel_ms,
                            ]
                            .into_iter()
                            .flatten()
                            .all(|n| n <= wire::JS_MAX)
                            && ids.insert(&c.report.command_id)
                            && c.report.error_id.as_deref().is_none_or(v7)
                            && (1..=MAX_MEDIA).contains(&c.ordinals.len())
                            && c.ordinals
                                .iter()
                                .all(|&n| (1..=wire::JS_MAX).contains(&n) && ordinals.insert(n))
                    })
            })
    }

    fn pending(&self) -> Option<Pending> {
        let index = self
            .entries
            .iter()
            .position(|e| !e.acknowledged && e.commands.iter().any(Command::unknown))?;
        let command_ids = self.entries[index]
            .commands
            .iter()
            .filter(|c| c.unknown())
            .map(|c| c.report.command_id.clone())
            .collect();
        Some(Pending { index, command_ids })
    }

    fn apply(&mut self, event: &Event, now: u64) -> Option<Fact> {
        let request_id = match event {
            Event::Prepare {
                draft,
                index,
                target_node_id,
                capture_id,
                captured_at_ms,
                expires_at_ms,
            } => {
                if let Some(pending) = self.pending() {
                    return Some(Fact::Blocked(pending.index));
                }
                let entry = self.entries.get(*index)?;
                if draft.id != self.id
                    || *target_node_id != self.target_node_id
                    || entry.dispatched_at_ms.is_some()
                    || entry.capture_key != key(&entry.request_id, capture_id)
                    || self.entries.len() != draft.entries.len()
                    || self
                        .entries
                        .iter()
                        .zip(&draft.entries)
                        .any(|(e, selection)| {
                            e.capture_key != key(&e.request_id, &selection.capture_id)
                                || !e.commands.iter().map(|c| &c.ordinals).eq(&selection.groups)
                        })
                    || self.entries[..*index]
                        .iter()
                        .any(|e| e.outcome() != Outcome::CaptureSubmitted)
                {
                    return None;
                }
                let entry = &mut self.entries[*index];
                entry.dispatched_at_ms = Some(now);
                entry.captured_at_ms = time(*captured_at_ms);
                entry.expires_at_ms = time(*expires_at_ms);
                for c in &mut entry.commands {
                    c.report.admission = Admission::Unknown;
                }
                return Some(Fact::Prepared(*index));
            }
            Event::Report { request_id, .. }
            | Event::Reconcile { request_id, .. }
            | Event::Acknowledge { request_id } => request_id,
        };
        let index = self
            .entries
            .iter()
            .position(|e| &e.request_id == request_id && e.commands.iter().any(Command::unknown))?;
        let entry = &mut self.entries[index];
        match event {
            Event::Report {
                result,
                worker_ms,
                roundtrip_ms,
                ..
            } => {
                if !entry.accept(&self.target_node_id, result) {
                    return None;
                }
                entry.response_at_ms = Some(now);
                entry.worker_ms = time(*worker_ms);
                entry.roundtrip_ms = time(*roundtrip_ms);
                Some(Fact::Reported(index))
            }
            Event::Reconcile { jobs, .. } if jobs.len() <= MAX_MEDIA && !entry.acknowledged => {
                for c in &mut entry.commands {
                    if let Some(job) = jobs.iter().find(|j| {
                        j.node_id == self.target_node_id
                            && j.requested_id == j.command_id
                            && j.command_id == c.report.command_id
                    }) {
                        c.reconcile(job);
                    }
                }
                entry.checked = true;
                Some(Fact::Checked(index))
            }
            Event::Acknowledge { .. } if entry.checked && !entry.acknowledged => {
                entry.acknowledged = true;
                Some(Fact::Acknowledged(index))
            }
            _ => None,
        }
    }
}

/// Capture delivery happens in the browser. Restoring a checkpoint can
/// never restore a native operation or manufacture a completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum NoEffect {}

impl Feature for Batch {
    const SCHEMA: &'static str = "trove/browser-capture/v2";
    type Intent = Event;
    type Reply = NoEffect;
    type Work = NoEffect;
    type ExpectedReply = NoEffect;
    type Fact = Fact;
    type Metric = Metric;
    type View = Option<Pending>;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        match *work {}
    }

    fn accepts(&self, _: TaskId, _: &Self::ExpectedReply, reply: &Self::Reply) -> bool {
        match *reply {}
    }

    fn view(&self) -> Self::View {
        self.pending()
    }

    fn reduce(&mut self, input: &Input<Event, NoEffect>, cx: &mut Context<NoEffect, Fact>) {
        let event = match input {
            Input::Send(event) => event,
            Input::Receive { reply, .. } => match *reply {},
        };
        if let Some(fact) = self.apply(event, cx.now_ms()) {
            cx.fact(fact);
        }
    }

    fn metrics(&self, _: &Input<Event, NoEffect>, step: &Step<NoEffect, Fact>) -> Vec<Metric> {
        match step.facts.as_slice() {
            [Fact::Prepared(_)] => vec![Metric::Prepared],
            [Fact::Reported(i)] => vec![match self.entries[*i].outcome() {
                Outcome::CaptureSubmitted => Metric::Confirmed,
                Outcome::CaptureIncomplete => Metric::Incomplete,
                _ => Metric::Unknown,
            }],
            [Fact::Checked(i)] if self.entries[*i].outcome() != Outcome::Unconfirmed => {
                vec![Metric::Reconciled]
            }
            [Fact::Acknowledged(_)] => vec![Metric::Acknowledged],
            _ => vec![],
        }
    }
}

pub(crate) fn advance(
    update: Update,
    now: u64,
    metrics: &mut Metrics<Metric>,
) -> Result<Decision, Code> {
    let batch = match update.checkpoint {
        Some(batch) => batch,
        None => match &update.event {
            Event::Prepare {
                draft,
                index: 0,
                target_node_id,
                ..
            } => Batch::new(draft, target_node_id)?,
            _ => return Err(Code::Conflict),
        },
    };
    if now > wire::JS_MAX || !batch.valid() {
        return Err(Code::InvalidRequest);
    }
    let mut hub = Hub::new(batch);
    hub.enable_metrics(metrics.enabled());
    let transition = hub.apply(Input::Send(update.event), now);
    metrics.extend(transition.metrics);
    let batch = hub.state();
    let (index, outcome) = match transition.step.facts.as_slice() {
        [Fact::Prepared(i)] => (*i, Outcome::Dispatch),
        [Fact::Blocked(i) | Fact::Reported(i) | Fact::Checked(i) | Fact::Acknowledged(i)] => {
            (*i, batch.entries[*i].outcome())
        }
        _ => return Err(Code::Conflict),
    };
    Ok(Decision {
        checkpoint: batch.clone(),
        index,
        outcome,
        pending: transition.view,
        code: batch.entries[index]
            .commands
            .iter()
            .find_map(|c| c.report.error),
    })
}

#[cfg(test)]
mod tests;
