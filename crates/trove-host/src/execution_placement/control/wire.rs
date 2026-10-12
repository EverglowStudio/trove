use super::{
    ExecutionIdentity, Finished, MAX_CONTROL_BYTES, PlacementScope, RunOptions, Snapshot,
    api as pb, rejected,
};
use crate::execution_placement::replication::control::{api as retention, wire as shared};
use buffa::Message;
use connectrpc::ConnectError;
use trove_management::{api as common, placement::*};

mod intent;
mod snapshot;

pub(super) fn checked<M: Message + buffa::ExtensionSet>(v: &M) -> Result<(), ConnectError> {
    if !v.unknown_fields().is_empty() {
        return Err(ConnectError::invalid_argument("unknown placement fields"));
    }
    if v.compute_size(&mut Default::default()) as usize > MAX_CONTROL_BYTES {
        return Err(ConnectError::resource_exhausted("placement control budget"));
    }
    Ok(())
}
pub(super) fn missing() -> ConnectError {
    ConnectError::invalid_argument("missing or invalid placement field")
}
pub(super) fn uuid(value: &str) -> Result<(), ConnectError> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value) {
        Ok(())
    } else {
        Err(missing())
    }
}
fn hash(value: &str) -> Result<(), ConnectError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        Ok(())
    } else {
        Err(missing())
    }
}
fn job(value: &common::Job, key: &PlacementKey) -> Result<(), ConnectError> {
    checked(value)?;
    if value.command_id != key.job.command_id {
        return Err(ConnectError::data_loss("placement job identity"));
    }
    uuid(&value.source_id)?;
    if let Some(id) = &value.error_id {
        uuid(id)?;
    }
    Ok(())
}
fn live_failure(
    job: &common::Job,
    failure: &Option<super::ControlFailure>,
) -> Result<(), ConnectError> {
    if failure
        .as_ref()
        .is_some_and(|failure| job.error_id.as_deref() != Some(failure.error_id.as_str()))
    {
        return Err(ConnectError::data_loss("placement live failure identity"));
    }
    Ok(())
}
impl TryFrom<pb::Scope> for PlacementScope {
    type Error = ConnectError;
    fn try_from(v: pb::Scope) -> Result<Self, Self::Error> {
        checked(&v)?;
        let space = v.space.into_option().ok_or_else(missing)?;
        checked(&space)?;
        let value = Self {
            execution_node_id: v.execution_node_id,
            space: weft_storage::items::ItemSpaceKey {
                app_id: space.app_id,
                workspace_id: space.workspace_id,
            },
        };
        value.validate()?;
        Ok(value)
    }
}
impl TryFrom<PlacementScope> for pb::Scope {
    type Error = ConnectError;
    fn try_from(v: PlacementScope) -> Result<Self, Self::Error> {
        v.validate()?;
        Ok(Self {
            execution_node_id: v.execution_node_id,
            space: Some(v.space.into()).into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::RunOptions> for RunOptions {
    type Error = ConnectError;
    fn try_from(v: pb::RunOptions) -> Result<Self, Self::Error> {
        checked(&v)?;
        let identity = match v.identity.ok_or_else(missing)? {
            pb::run_options::Identity::Anonymous(v) => {
                checked(v.as_ref())?;
                ExecutionIdentity::Anonymous
            }
            pb::run_options::Identity::AccountId(id) => ExecutionIdentity::Account(id),
        };
        let value = Self {
            identity,
            route: v.route.into_option().ok_or_else(missing)?,
        };
        value.validate()?;
        Ok(value)
    }
}
impl TryFrom<RunOptions> for pb::RunOptions {
    type Error = ConnectError;
    fn try_from(v: RunOptions) -> Result<Self, Self::Error> {
        v.validate()?;
        let identity = match v.identity {
            ExecutionIdentity::Anonymous => {
                pb::run_options::Identity::Anonymous(pb::Empty::default().into())
            }
            ExecutionIdentity::Account(id) => pb::run_options::Identity::AccountId(id),
        };
        Ok(Self {
            identity: Some(identity),
            route: Some(v.route).into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::Snapshot> for Snapshot {
    type Error = ConnectError;
    fn try_from(v: pb::Snapshot) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            placement: v.placement.into_option().ok_or_else(missing)?.try_into()?,
            job: v.job.into_option().ok_or_else(missing)?,
            execution_failure: v
                .execution_failure
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
        };
        job(&value.job, &value.placement.intent.key)?;
        live_failure(&value.job, &value.execution_failure)?;
        if value.job.source_id != value.placement.intent.source_id {
            return Err(ConnectError::data_loss("placement source identity"));
        }
        Ok(value)
    }
}
impl TryFrom<Snapshot> for pb::Snapshot {
    type Error = ConnectError;
    fn try_from(v: Snapshot) -> Result<Self, Self::Error> {
        job(&v.job, &v.placement.intent.key)?;
        live_failure(&v.job, &v.execution_failure)?;
        if v.job.source_id != v.placement.intent.source_id {
            return Err(ConnectError::data_loss("placement source identity"));
        }
        let value = Self {
            placement: Some(v.placement.try_into()?).into(),
            job: Some(v.job).into(),
            execution_failure: v
                .execution_failure
                .map(TryInto::try_into)
                .transpose()?
                .into(),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::Finished> for Finished {
    type Error = ConnectError;
    fn try_from(v: pb::Finished) -> Result<Self, Self::Error> {
        checked(&v)?;
        let key = v.key.into_option().ok_or_else(missing)?.try_into()?;
        let outcome = match v.outcome.ok_or_else(missing)? {
            pb::finished::Outcome::Job(v) => {
                job(&v, &key)?;
                Ok(*v)
            }
            pb::finished::Outcome::Failed(v) => Err((*v).try_into()?),
        };
        Ok(Self { key, outcome })
    }
}
impl TryFrom<Finished> for pb::Finished {
    type Error = ConnectError;
    fn try_from(v: Finished) -> Result<Self, Self::Error> {
        let outcome = match v.outcome {
            Ok(job_value) => {
                job(&job_value, &v.key)?;
                pb::finished::Outcome::Job(job_value.into())
            }
            Err(error) => {
                pb::finished::Outcome::Failed(retention::Failure::try_from(error)?.into())
            }
        };
        let value = Self {
            key: Some(v.key.try_into()?).into(),
            outcome: Some(outcome),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
