use super::failure;
use connectrpc::ConnectError;
use trove_management::placement::retention::*;
use weft_storage::items::ItemSpaceKey;

/// Trusted host binding, independent of transport/file-read authorization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionScope {
    pub execution_node_id: String,
    pub target_node_id: String,
    pub space: ItemSpaceKey,
}
impl RetentionScope {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.space.app_id != "trove"
            || self.space.workspace_id.is_empty()
            || self.space.workspace_id.len() > 128
            || !self
                .space
                .workspace_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            || self.execution_node_id.is_empty()
            || self.target_node_id.is_empty()
            || self.execution_node_id.len() > 128
            || self.target_node_id.len() > 128
            || [&self.execution_node_id, &self.target_node_id]
                .iter()
                .any(|node| {
                    !node
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                })
        {
            return Err(ConnectError::invalid_argument("invalid retention scope"));
        }
        Ok(())
    }
    pub(super) fn request(&self, request: &RetentionRequest) -> Result<(), ConnectError> {
        request.validate().map_err(failure::connect)?;
        self.key(&request.key(), request.artifact.output.space())
    }
    pub(super) fn key(&self, key: &RetentionKey, space: &ItemSpaceKey) -> Result<(), ConnectError> {
        key.validate().map_err(failure::connect)?;
        if key.target_node_id != self.target_node_id
            || key.placement.execution_node_id != self.execution_node_id
            || *space != self.space
        {
            return Err(ConnectError::permission_denied(
                "retention scope not authorized",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Accepted {
    pub request: RetentionRequest,
    pub run_id: String,
}
impl Accepted {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.request.validate().map_err(failure::connect)?;
        canonical_uuid(&self.run_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlFailure {
    pub error_id: String,
    pub primary: RetentionFailure,
    pub cleanup: Vec<RetentionFailure>,
}
impl ControlFailure {
    pub(super) fn validate(&self) -> Result<(), ConnectError> {
        canonical_uuid(&self.error_id)?;
        if self.cleanup.len() > 31 {
            return Err(ConnectError::resource_exhausted("retention failure budget"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Finished {
    pub accepted: Accepted,
    pub outcome: Result<RetentionRecord, ControlFailure>,
}
impl Finished {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.accepted.validate()?;
        match &self.outcome {
            Ok(record) => {
                record.current_receipt().map_err(failure::connect)?;
                if record.request != self.accepted.request {
                    return Err(ConnectError::data_loss("retention completion identity"));
                }
            }
            Err(error) => error.validate()?,
        }
        Ok(())
    }
    pub fn into_result(self) -> trove_management::Result<RetentionRecord> {
        self.validate().map_err(super::super::verify::rpc)?;
        self.outcome.map_err(failure::restore)
    }
}

fn canonical_uuid(value: &str) -> Result<(), ConnectError> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value) {
        Ok(())
    } else {
        Err(ConnectError::invalid_argument(
            "invalid retention run/error identity",
        ))
    }
}
