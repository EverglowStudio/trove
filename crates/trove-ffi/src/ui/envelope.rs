//! Authoritative wire envelopes, pure dispatch decisions, and 4-tuple host task identity
//! for ordered Rust UI publication across Swift, Electron, and Web hosts.

use super::UiFfiError;
pub use super::receipts::UiTaskRef;
use rust_state::{Admission, Decision};
use serde::{Deserialize, Serialize};

/// Canonical 4-tuple host task identity alias (`(instance_id, session_id, generation, task_id)`).
pub type UiHostTaskIdentity = UiTaskRef;

/// Authoritative ordered snapshot envelope delivered via `observe_*` / `states()` streams.
///
/// Every `u64` ordering counter encodes and decodes strictly as a canonical decimal JSON string
/// (`U64String`) so values above `2^53` round-trip losslessly across JavaScript and Swift.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Record)]
pub struct UiSnapshotEnvelope {
    /// Unique UUIDv7 per opened session/pane instance; rotates when a `pane_id` is reused.
    pub instance_id: String,
    /// Legacy per-call acknowledgement attached only on deprecated standalone `dispatch_json`
    /// responses during Wave 1 migration; NEVER set on streams and omitted from JSON when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_json: Option<String>,
    /// Store commit sequence (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub sequence: u64,
    /// Monotonic publisher revision; increments on store commits AND pure-pending updates.
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub revision: u64,
    /// Store view revision (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub view_revision: u64,
    /// Pending host-work revision (advances independently on claim/cancel/ack).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub pending_revision: u64,
    /// Monotonic event log cursor aligned with this publication cut.
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub event_cursor: u64,
    /// Domain generation (view query generation, media generation, route generation, etc.).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub generation: u64,
    /// Authoritative snapshot payload JSON.
    pub json: String,
}

impl UiSnapshotEnvelope {
    /// Attach legacy per-call dispatch metadata on standalone handles retained until Barrier B2.
    pub(super) fn respond<F: Serialize>(
        &mut self,
        decision: &Decision<F>,
    ) -> Result<(), UiFfiError> {
        #[derive(Serialize)]
        struct Ack<'a, F> {
            admission: &'static str,
            facts: &'a [F],
            #[serde(with = "trove_ui::u64_decimal_serde")]
            view_revision: u64,
            #[serde(with = "trove_ui::u64_decimal_serde")]
            pending_revision: u64,
        }
        self.sequence = decision.sequence;
        self.decision_json = Some(
            serde_json::to_string(&Ack {
                admission: UiDispatchDecision::admission_str(decision.admission),
                facts: &decision.facts,
                view_revision: decision.revision,
                pending_revision: decision.pending_revision,
            })
            .map_err(UiFfiError::serialization)?,
        );
        Ok(())
    }
}

/// Pure admission + cursor decision returned by `dispatch_*` methods.
///
/// NEVER contains a renderable snapshot payload; all UI rendering consumes ordered
/// [`UiSnapshotEnvelope`] frames exclusively from subscription streams.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Record)]
pub struct UiDispatchDecision {
    /// Admission outcome (`"applied"`, `"stale"`, `"unknown_task"`, `"invalid_reply"`,
    /// `"time_went_back"`, `"busy"`, `"rejected"`, `"closed"`).
    pub admission: String,
    /// Unique UUIDv7 of the live session/pane instance that processed this dispatch.
    pub instance_id: String,
    /// Store commit sequence at the decision point (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub sequence: u64,
    /// Monotonic publisher revision at the decision point (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub revision: u64,
    /// Store view revision at the decision point (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub view_revision: u64,
    /// Pending host-work revision at the decision point (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub pending_revision: u64,
    /// Monotonic event cursor at the decision point (canonical decimal string in JSON).
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub event_cursor: u64,
    /// Non-renderable domain facts serialized as JSON strings emitted by this dispatch.
    #[serde(default)]
    pub facts_json: Vec<String>,
}

impl UiDispatchDecision {
    pub const fn admission_str(admission: Admission) -> &'static str {
        match admission {
            Admission::Applied => "applied",
            Admission::Stale => "stale",
            Admission::UnknownTask => "unknown_task",
            Admission::InvalidReply => "invalid_reply",
            Admission::TimeWentBack => "time_went_back",
            Admission::Busy => "busy",
        }
    }

    pub fn from_decision<F: Serialize>(
        instance_id: impl Into<String>,
        revision: u64,
        event_cursor: u64,
        decision: &Decision<F>,
    ) -> Result<Self, UiFfiError> {
        let mut facts_json = Vec::with_capacity(decision.facts.len());
        for fact in &decision.facts {
            facts_json.push(serde_json::to_string(fact).map_err(UiFfiError::serialization)?);
        }
        Ok(Self {
            admission: Self::admission_str(decision.admission).to_owned(),
            instance_id: instance_id.into(),
            sequence: decision.sequence,
            revision,
            view_revision: decision.revision,
            pending_revision: decision.pending_revision,
            event_cursor,
            facts_json,
        })
    }

    pub fn rejected(
        admission: &'static str,
        instance_id: impl Into<String>,
        sequence: u64,
        revision: u64,
        view_revision: u64,
        pending_revision: u64,
        event_cursor: u64,
    ) -> Self {
        Self {
            admission: admission.to_owned(),
            instance_id: instance_id.into(),
            sequence,
            revision,
            view_revision,
            pending_revision,
            event_cursor,
            facts_json: Vec::new(),
        }
    }
}
