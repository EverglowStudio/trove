use super::*;
use crate::{Error, store};

impl RetentionKey {
    pub fn validate(&self) -> Result<()> {
        self.placement.validate()?;
        store::node_id(&self.target_node_id)
    }
    pub fn storage_key(&self) -> Result<String> {
        self.validate()?;
        digest(self)
    }
}

impl RetentionRequest {
    pub fn key(&self) -> RetentionKey {
        RetentionKey {
            placement: self.artifact.key.clone(),
            target_node_id: self.target_node_id.clone(),
        }
    }
    pub fn validate(&self) -> Result<()> {
        self.artifact.validate()?;
        self.key().validate()?;
        store::uuid(&self.space_epoch)?;
        if self.save_node_ids.is_empty()
            || self.save_node_ids.len() > super::super::MAX_SAVE_NODES
            || self.save_node_ids.windows(2).any(|v| v[0] >= v[1])
            || !self.save_node_ids.contains(&self.target_node_id)
        {
            return Err(Error::Invalid(
                "canonical nonempty retention save set required",
            ));
        }
        for node in &self.save_node_ids {
            store::node_id(node)?;
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<String> {
        self.validate()?;
        digest(self)
    }
}

impl RetentionReceipt {
    pub fn validate(&self, request: &RetentionRequest) -> Result<()> {
        let file = &request.artifact.output;
        if self.key != request.key()
            || self.request_digest != request.digest()?
            || self.retained_revision == 0
            || self.retained_revision > i64::MAX as u64
            || self.item_id != file.item_id
            || self.file != file.file
            || self.space_epoch != request.space_epoch
            || !valid_version(&self.applied)
            || !covers(&self.applied, &file.required_applied)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

impl RetentionRecord {
    pub fn validate(&self) -> Result<()> {
        if self.request_digest != self.request.digest()?
            || self.revision == 0
            || self.revision > i64::MAX as u64
        {
            return Err(Error::Schema);
        }
        if let Some(receipt) = &self.retained {
            receipt.validate(&self.request)?;
            if receipt.retained_revision > self.revision {
                return Err(Error::Schema);
            }
        }
        if self.phase == RetentionPhase::Retained
            && self
                .retained
                .as_ref()
                .is_none_or(|r| r.retained_revision != self.revision)
            || matches!(
                self.phase,
                RetentionPhase::Failed | RetentionPhase::Cancelled
            ) && self.first_error.is_none()
        {
            return Err(Error::Schema);
        }
        Ok(())
    }
    pub fn current_receipt(&self) -> Result<&RetentionReceipt> {
        self.validate()?;
        if self.phase != RetentionPhase::Retained {
            return Err(Error::Evidence(
                "fresh retention verification is not complete",
            ));
        }
        self.retained.as_ref().ok_or(Error::Schema)
    }
}

impl SaveTargetState {
    pub fn pending(node_id: String) -> Self {
        Self {
            node_id,
            state: SaveState::Pending,
            request_digest: None,
            receipt: None,
            first_error: None,
        }
    }
    pub fn validate(&self, request: &RetentionRequest) -> Result<()> {
        let digest = request.digest()?;
        if self.node_id != request.target_node_id
            || self.request_digest.as_ref().is_some_and(|d| d != &digest)
        {
            return Err(Error::Conflict);
        }
        if let Some(receipt) = &self.receipt {
            receipt.validate(request)?;
        }
        if self.state == SaveState::Retained && self.receipt.is_none()
            || self.state != SaveState::Pending && self.request_digest.is_none()
            || matches!(self.state, SaveState::Failed | SaveState::Cancelled)
                && self.first_error.is_none()
        {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

impl RetentionFailure {
    pub fn from_error(error: &crate::Error) -> Self {
        use connectrpc::ErrorCode as C;
        match error.code() {
            C::Aborted | C::InvalidArgument | C::FailedPrecondition => Self::Conflict,
            C::PermissionDenied => Self::PermissionDenied,
            C::Unauthenticated => Self::Unauthenticated,
            C::NotFound => Self::NotFound,
            C::Unavailable => Self::Unavailable,
            C::DeadlineExceeded => Self::DeadlineExceeded,
            C::ResourceExhausted => Self::Capacity,
            C::Canceled => Self::Cancelled,
            C::DataLoss => Self::Integrity,
            _ => Self::Storage,
        }
    }
}

pub fn covers(actual: &ItemVersion, required: &ItemVersion) -> bool {
    required.iter().all(|r| {
        actual
            .iter()
            .any(|a| a.peer_id == r.peer_id && a.counter >= r.counter)
    })
}
pub(super) fn valid_version(value: &ItemVersion) -> bool {
    !value.is_empty()
        && value.len() <= weft_storage::items::MAX_SPACE_PEERS
        && value
            .iter()
            .all(|v| v.counter > 0 && v.counter <= i32::MAX as u32)
        && !value.windows(2).any(|v| v[0].peer_id >= v[1].peer_id)
}
pub(super) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > weft_storage::jobs::MAX_CONTROL_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}
fn digest(value: &impl Serialize) -> Result<String> {
    Ok(blake3::hash(&encode(value)?).to_hex().to_string())
}
