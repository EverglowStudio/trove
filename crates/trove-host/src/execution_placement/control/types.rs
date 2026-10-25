use super::{ControlFailure, api, rejected, rpc_error, wire};
use crate::execution_placement::replication::control::{self as retention, failure};
use connectrpc::ConnectError;
use trove_management::{
    api as common,
    placement::{PlacementKey, PlacementSnapshot},
};
use weft_storage::items::ItemSpaceKey;

/// Mandatory trusted binding, checked against both the Owner and each Source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementScope {
    pub execution_node_id: String,
    pub space: ItemSpaceKey,
}
impl PlacementScope {
    pub fn validate(&self) -> Result<(), ConnectError> {
        retention::RetentionScope {
            execution_node_id: self.execution_node_id.clone(),
            target_node_id: self.execution_node_id.clone(),
            space: self.space.clone(),
        }
        .validate()
    }
    pub(super) fn key(&self, key: &PlacementKey) -> Result<(), ConnectError> {
        key.validate().map_err(rejected)?;
        if key.execution_node_id != self.execution_node_id {
            return Err(ConnectError::permission_denied(
                "placement execution node not authorized",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionIdentity {
    Anonymous,
    Account(String),
}

/// Account and route references only. Credentials stay in Management's store.
#[derive(Clone, Debug, PartialEq)]
pub struct RunOptions {
    pub identity: ExecutionIdentity,
    pub route: common::RouteChoice,
}
impl RunOptions {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if let ExecutionIdentity::Account(id) = &self.identity {
            wire::uuid(id)?;
        }
        wire::checked(&self.route)?;
        match self.route.selection.as_ref() {
            Some(
                common::route_choice::Selection::Local(true)
                | common::route_choice::Selection::Direct(true),
            ) => Ok(()),
            Some(
                common::route_choice::Selection::Node(id)
                | common::route_choice::Selection::Pool(id),
            ) if !id.is_empty() && id.len() <= 128 && !id.contains('\0') => Ok(()),
            _ => Err(ConnectError::invalid_argument(
                "explicit placement route required",
            )),
        }
    }
    pub(super) fn start(self, key: &PlacementKey) -> Result<common::Start, ConnectError> {
        self.validate()?;
        let account_id = match self.identity {
            ExecutionIdentity::Anonymous => None,
            ExecutionIdentity::Account(id) => Some(id),
        };
        Ok(common::Start {
            command_id: key.job.command_id.clone(),
            anonymous: account_id.is_none(),
            account_id,
            route: Some(self.route).into(),
            ..Default::default()
        })
    }
}

/// Durable placement/weft-ingest facts. This is not an execution join acknowledgement.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    pub placement: PlacementSnapshot,
    pub job: common::Job,
    /// Captured nonblocking from the original completion, absent after restart.
    pub execution_failure: Option<ControlFailure>,
}

/// The captured original execution completion, including ordered cleanup causes.
#[derive(Clone, Debug, PartialEq)]
pub struct Finished {
    pub key: PlacementKey,
    pub outcome: Result<common::Job, ControlFailure>,
}
impl Finished {
    pub fn into_result(self) -> trove_management::Result<common::Job> {
        // The wire conversion also validates locally constructed values.
        let _: api::Finished = self.clone().try_into().map_err(rpc_error)?;
        self.outcome.map_err(failure::restore)
    }
}
