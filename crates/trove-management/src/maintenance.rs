//! Durable, node-local CAS maintenance on an existing Trove host.
mod executor;
mod history;
mod inspect;
pub(crate) mod schema;
mod state;

pub(crate) use executor::Execution;

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};
use uuid::Uuid;

pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
const MAX_STEPS: usize = 16;
const PAGE: u32 = 32;
const BATCH_BYTES: u64 = 64 * 1024 * 1024;
const BATCH_TIME: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub id: Uuid,
    pub workspace_id: String,
    pub node_id: String,
    pub enabled: bool,
    /// UTC minutes since midnight. A duration of 1440 permits all day.
    pub window: DailyWindow,
    pub interval_secs: u32,
    pub idle_secs: u32,
    pub minimum_free_bytes: u64,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyWindow {
    pub start_minute: u16,
    pub duration_minutes: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: String,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub action: Operation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    InspectCas,
    ReclaimExpired,
    AdoptHistory {
        manifest: PathBuf,
        sha256: String,
        source_root: PathBuf,
        /// Filesystem identity of the explicitly authorized source root.
        source_device: u64,
        source_inode: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    PutPlan {
        plan: Plan,
        expected_revision: u64,
    },
    GetPlan {
        id: Uuid,
    },
    /// The current interval is the shared identity for manual and due work.
    Trigger {
        id: Uuid,
        expected_revision: u64,
    },
    GetRun {
        run_id: Uuid,
    },
    LatestRun {
        id: Uuid,
    },
    GetReclamation {
        trash_id: Uuid,
    },
    GetReplicaReclamation {
        authority: String,
        trash_id: Uuid,
    },
    Cancel {
        run_id: Uuid,
    },
    Report {
        run_id: Uuid,
        after: Option<u64>,
        limit: u32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Reply {
    Plan(SavedPlan),
    Run(Run),
    Report(Report),
    Reclamation(crate::recently_deleted::reclamation::ReclamationReceipt),
    ReplicaReclamation(crate::recently_deleted::reclamation::replica::Receipt),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedPlan {
    pub plan: Plan,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Waiting,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    InputChanged,
}

impl RunState {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::InputChanged
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Wait {
    OutsideWindow,
    Foreground,
    Settling,
    ObservationUnavailable,
    LowSpace,
    CasBusy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub id: Uuid,
    pub plan_id: Uuid,
    pub revision: u64,
    pub slot: i64,
    pub state: RunState,
    pub waiting: Option<Wait>,
    pub current_step: Option<String>,
    pub steps: Vec<Progress>,
    pub error: Option<String>,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub metrics: RunMetrics,
    pub active_io: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunMetrics {
    pub io_micros: u64,
    pub yielded_batches: u64,
    /// Time from an observed foreground transition through the blocking worker's join.
    pub max_yield_micros: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    pub id: String,
    pub phase: u8,
    pub cursor: String,
    pub page_offset: u32,
    pub input: Option<String>,
    pub completed: bool,
    pub processed: u64,
    pub bytes: u64,
    pub missing: u64,
    pub corrupt: u64,
    pub orphan_candidates: u64,
    pub adopted: u64,
    pub reused: u64,
    pub reclaimed: u64,
    pub retained: u64,
    pub already_absent: u64,
    pub candidates: u64,
    pub candidate_bytes: u64,
    pub remaining_bytes: u64,
    pub failed: u64,
    pub io_micros: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Finding {
    Missing,
    Corrupt,
    PossibleOrphan,
    Adopted,
    Reused,
    AdoptionFailed,
    Reclaimed,
    ReclamationRetained,
    AlreadyAbsent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportEntry {
    pub key: String,
    pub step: String,
    pub hash: String,
    pub size: Option<u64>,
    pub finding: Finding,
    pub input: String,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub entries: Vec<ReportEntry>,
    pub next: Option<u64>,
    /// Last observed sequence. Poll from here to read later entries in a live run.
    pub through: u64,
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Command> {
    if bytes.is_empty() || bytes.len() > MAX_REQUEST_BYTES {
        return Err(Error::Invalid("bounded maintenance command required"));
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid maintenance command"))
}

fn stored<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| Error::Schema)
}

fn hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl DailyWindow {
    fn contains(self, now: i64) -> bool {
        let minute = now.div_euclid(60_000).rem_euclid(1440);
        (minute - i64::from(self.start_minute)).rem_euclid(1440) < i64::from(self.duration_minutes)
    }
}

impl Plan {
    fn validate(&self, node: &str) -> Result<()> {
        if self.id.is_nil()
            || self.node_id != node
            || self.workspace_id.is_empty()
            || self.workspace_id.len() > 128
            || self.workspace_id.chars().any(char::is_control)
            || self.interval_secs == 0
            || self.idle_secs == 0
            || self.window.start_minute >= 1440
            || !(1..=1440).contains(&self.window.duration_minutes)
            || !(1..=MAX_STEPS).contains(&self.steps.len())
        {
            return Err(Error::Invalid("maintenance plan scope or bounds"));
        }
        let mut earlier = std::collections::BTreeSet::new();
        for step in &self.steps {
            if step.id.is_empty()
                || step.id.len() > 32
                || !step
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                || !step.depends_on.iter().all(|id| earlier.contains(id))
                || !earlier.insert(step.id.clone())
            {
                return Err(Error::Invalid(
                    "maintenance steps must be in dependency order",
                ));
            }
            if let Operation::AdoptHistory {
                manifest,
                sha256,
                source_root,
                source_device,
                source_inode,
            } = &step.action
                && (!manifest.is_absolute()
                    || !source_root.is_absolute()
                    || !hex(sha256)
                    || *source_device == 0
                    || *source_inode == 0)
            {
                return Err(Error::Invalid("invalid frozen history source"));
            }
        }
        Ok(())
    }
}
