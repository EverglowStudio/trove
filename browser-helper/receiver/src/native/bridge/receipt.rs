//! Compare two projections of the same scoped operation. No target, title,
//! quote, selection or diagnostic text is needed to order task updates.
use super::{Error, ExternalOperationState, validate_id, wire};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Version {
    revision: u64,
    state: ExternalOperationState,
    confirmed: bool,
    ready: bool,
    published: bool,
    cancel_requested: bool,
    job_command_id: Option<String>,
    error: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    Advanced,
    Unchanged,
    Stale,
}

impl Version {
    pub(super) fn validate(&self) -> Result<(), Error> {
        if !(1..=wire::JS_MAX).contains(&self.revision) {
            return Err(Error::InvalidRequest);
        }
        if let Some(id) = &self.job_command_id {
            wire::uuid(id)?;
        }
        if let Some(error) = &self.error {
            validate_id(error)?;
        }
        Ok(())
    }

    pub(crate) fn compare(&self, next: &Self) -> Progress {
        if next == self {
            return Progress::Unchanged;
        }
        // A repeated Get can carry the accepted dispatch from before an
        // inspection failed. It cannot erase that failure by arriving last.
        if next.revision < self.revision || (self.published && !next.published) {
            return Progress::Stale;
        }
        if next.revision > self.revision
            || (next.ready && !self.ready)
            || (next.confirmed && !self.confirmed)
            || (next.cancel_requested && !self.cancel_requested)
            || (next.job_command_id.is_some() && next.job_command_id != self.job_command_id)
            || (next.published && !self.published)
            || (next.error.is_some() && next.error != self.error)
            || (next.state == ExternalOperationState::Withdrawn && next.state != self.state)
        {
            Progress::Advanced
        } else {
            Progress::Stale
        }
    }
}
