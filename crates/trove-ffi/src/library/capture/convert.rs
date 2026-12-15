use super::*;
use trove_host::browser_capture as host;
use trove_management::api;

#[path = "error.rs"]
mod errors;

impl From<host::Connection> for CaptureConnection {
    fn from(v: host::Connection) -> Self {
        Self {
            endpoint: v.endpoint,
            capture_token: v.capture_token,
            expires_at_ms: v.expires_at_ms,
        }
    }
}

impl From<trove_browser_contract::CaptureReceipt> for CaptureReceipt {
    fn from(v: trove_browser_contract::CaptureReceipt) -> Self {
        use trove_browser_contract::ReceiptState;
        Self {
            version: v.version,
            capture_id: v.capture_id,
            page_id: v.page_id,
            media_ids: v.media_ids,
            expires_at_ms: v.expires_at_ms,
            state: match v.state {
                ReceiptState::Accepted => CaptureReceiptState::Accepted,
                ReceiptState::Claimed => CaptureReceiptState::Claimed,
                ReceiptState::Revoked => CaptureReceiptState::Revoked,
            },
        }
    }
}

impl From<api::Job> for CaptureJob {
    fn from(v: api::Job) -> Self {
        use api::job::CompactedResult;
        Self {
            command_id: v.command_id,
            source_id: v.source_id,
            state: v.state,
            attempt: v.attempt,
            revision: v.revision,
            targets: v.targets,
            published_files: v.published_files,
            published_bytes: v.published_bytes,
            failure_kind: v.failure_kind,
            error_id: v.error_id.and_then(errors::safe_id),
            // Job.failure carries raw operation/detail diagnostics. Only the public category
            // and validated error ID above cross the foreign boundary.
            compacted_result: v.compacted_result.as_ref().map(|value| match value {
                CompactedResult::Compacting(receipt) => CaptureCompactedResult::Compacting {
                    receipt: completed(receipt),
                },
                CompactedResult::Compacted(receipt) => CaptureCompactedResult::Compacted {
                    receipt: completed(receipt),
                },
            }),
        }
    }
}

fn completed(v: &api::PublicationCompleted) -> CapturePublicationCompleted {
    CapturePublicationCompleted {
        key: v.key.as_option().map(|key| CapturePublicationJobKey {
            namespace: key.namespace.clone(),
            command_id: key.command_id.clone(),
        }),
        request_digest: v.request_digest.clone(),
        root: v.root.as_option().map(|root| CapturePublicationReference {
            namespace: root.namespace.clone(),
            publication_scope: root.publication_scope.clone(),
            target_key: root.target_key.clone(),
        }),
        root_item_id: v.root_item_id.clone(),
        root_object_revision: v.root_object_revision,
        targets: v.targets,
        placements: v.placements,
        published_files: v.published_files,
        published_bytes: v.published_bytes,
    }
}

impl From<api::Mapping> for CaptureMapping {
    fn from(v: api::Mapping) -> Self {
        Self {
            provider: v.provider,
            remote_id: v.remote_id,
            version: v.version,
            item_id: v.item_id,
            entry_id: v.entry_id,
            parent_item_id: v.parent_item_id,
            directory: v.directory,
            source_id: v.source_id,
            target_key: v.target_key,
        }
    }
}

impl From<host::Outcome> for CaptureOutcome {
    fn from(v: host::Outcome) -> Self {
        match v {
            host::Outcome::Job(job) => Self::Job {
                job: Box::new((*job).into()),
            },
            host::Outcome::Failed(error) => Self::Failed {
                error: error.into(),
            },
            host::Outcome::CancelledBeforeDispatch => Self::CancelledBeforeDispatch,
            host::Outcome::Unconfirmed(error) => Self::Unconfirmed {
                error: error.into(),
            },
            host::Outcome::Detached => Self::Detached,
        }
    }
}

impl From<host::RemoteStage> for CaptureRemoteStage {
    fn from(v: host::RemoteStage) -> Self {
        match v {
            host::RemoteStage::Preparing => Self::Preparing,
            host::RemoteStage::Submitting => Self::Submitting,
            host::RemoteStage::Starting => Self::Starting,
            host::RemoteStage::Observing => Self::Observing,
            host::RemoteStage::Unconfirmed => Self::Unconfirmed,
            host::RemoteStage::Settled => Self::Settled,
            host::RemoteStage::Detached => Self::Detached,
        }
    }
}

impl From<host::ReadyFile> for CaptureReadyFile {
    fn from(v: host::ReadyFile) -> Self {
        Self {
            mapping: v.mapping.into(),
            hash: v.hash,
            size: v.size,
            verified_bytes: v.verified_bytes,
            media_type: v.media_type,
        }
    }
}

impl From<host::RemoteObservation> for CaptureRemoteObservation {
    fn from(v: host::RemoteObservation) -> Self {
        Self {
            stage: v.stage.into(),
            node_id: v.node_id,
            service_generation: v.service_generation,
            remote_id: v.remote_id,
            mapping: v.mapping.map(Into::into),
            ready: v.ready.map(Into::into),
            progress: v.progress.map(Into::into),
            failure: v.failure.map(Into::into),
        }
    }
}

impl From<host::Transfer> for CaptureTransfer {
    fn from(v: host::Transfer) -> Self {
        Self::project(v, false)
    }
}

impl CaptureTransfer {
    fn project(v: host::Transfer, closed: bool) -> Self {
        Self {
            can_query: !closed && v.can_query(),
            can_cancel: !closed && v.can_cancel(),
            control_active: !closed
                && v.remote
                    .as_ref()
                    .is_some_and(|remote| remote.control_active),
            receipt: v.receipt.into(),
            command_id: v.command_id,
            source_id: v.source_id,
            job: v.job.map(Into::into),
            outcome: v.outcome.map(Into::into),
            remote: v.remote.map(Into::into),
        }
    }
}

impl From<host::Snapshot> for CaptureSnapshot {
    fn from(v: host::Snapshot) -> Self {
        Self {
            accepting: v.accepting,
            closed: v.closed,
            transfers: v
                .transfers
                .into_iter()
                .map(|t| CaptureTransfer::project(t, v.closed))
                .collect(),
            evicted: v.evicted,
            cancelled_before_dispatch: v.cancelled_before_dispatch,
            failure: v.failure.map(Into::into),
        }
    }
}
