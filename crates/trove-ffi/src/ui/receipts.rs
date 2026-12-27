//! Host-facing 4-tuple task identity `(instance_id, session_id, generation, task_id)`.
//! UUIDs and `u64` counters stay lossless canonical strings through JSON and JavaScript.
use super::{UiFfiError, UiSnapshotEnvelope};
use rust_state::{Disposition, Pending, TaskRef};
use serde::{Deserialize, Serialize};

/// Full 4-tuple host task identity `(instance_id, session_id, generation, task_id)`.
///
/// Rejects late confirmations from prior session/pane instances even when a logical
/// `pane_id` or `session_id` is reused.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Record)]
pub struct UiTaskRef {
    /// Unique UUIDv7 of the live session/pane instance that emitted this task.
    pub instance_id: String,
    pub session_id: String,
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub generation: u64,
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub task_id: u64,
}

impl UiTaskRef {
    pub(super) fn resolve(
        &self,
        expected_instance_id: &str,
        session: &str,
        owner: u64,
    ) -> Result<TaskRef, UiFfiError> {
        if self.instance_id.is_empty() || self.instance_id != expected_instance_id {
            return Err(UiFfiError::invalid_input(
                "task.instance_id belongs to a different session instance",
            ));
        }
        if self.session_id != session {
            return Err(UiFfiError::invalid_input(
                "task.session_id belongs to a different session",
            ));
        }
        Ok(TaskRef {
            session: owner,
            generation: self.generation,
            id: self.task_id,
        })
    }

    pub(super) fn new(instance_id: &str, session: &str, task: TaskRef) -> Self {
        Self {
            instance_id: instance_id.to_owned(),
            session_id: session.to_owned(),
            generation: task.generation,
            task_id: task.id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum UiWorkDisposition {
    Outstanding,
    Accepted,
    Duplicate,
    Conflict,
    WrongSource,
    Retired,
    Busy,
    InvalidReply,
}
impl From<Disposition> for UiWorkDisposition {
    fn from(value: Disposition) -> Self {
        match value {
            Disposition::Outstanding => Self::Outstanding,
            Disposition::Accepted => Self::Accepted,
            Disposition::Duplicate => Self::Duplicate,
            Disposition::WrongSource => Self::WrongSource,
            Disposition::Retired => Self::Retired,
            Disposition::Conflict => Self::Conflict,
            Disposition::Busy => Self::Busy,
            Disposition::Rejected(_) => Self::InvalidReply,
        }
    }
}

/// The snapshot contains the matching, ordered pending work. The accepted set
/// is retained until the host confirms that its side of each transfer is done.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiWorkState {
    pub snapshot: UiSnapshotEnvelope,
    pub unacknowledged: Vec<UiTaskRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiWorkResult {
    pub disposition: UiWorkDisposition,
    pub state: UiWorkState,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct PendingWorkDirective<W> {
    #[serde(flatten)]
    pub task: UiTaskRef,
    pub work: W,
}

pub(super) struct Directives<'a, W> {
    pub instance_id: &'a str,
    pub session: &'a str,
    pub pending: &'a Pending<W>,
}
impl<'a, W> Directives<'a, W> {
    pub fn items(&self) -> Vec<PendingWorkDirective<&'a W>> {
        self.pending
            .work
            .iter()
            .map(|(id, work)| PendingWorkDirective {
                task: UiTaskRef::new(self.instance_id, self.session, self.pending.tasks[id]),
                work,
            })
            .collect()
    }
}
