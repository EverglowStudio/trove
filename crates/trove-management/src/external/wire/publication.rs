//! Output-only projection of the original weft-ingest facts. No client-provided proof
//! is accepted as an ACK or permission to compact a job.
use super::*;
use weft_ingest::jobs as j;
use weft_storage::items as i;
impl From<j::JobKey> for a::PublicationJobKey {
    fn from(v: j::JobKey) -> Self {
        Self {
            namespace: v.namespace,
            command_id: v.command_id,
            ..Default::default()
        }
    }
}
impl From<i::ItemSpaceKey> for a::PublicationItemSpace {
    fn from(v: i::ItemSpaceKey) -> Self {
        Self {
            app_id: v.app_id,
            workspace_id: v.workspace_id,
            ..Default::default()
        }
    }
}
impl From<j::SourceTarget> for a::PublicationSourceTarget {
    fn from(v: j::SourceTarget) -> Self {
        Self {
            id: v.id,
            name: v.name,
            version: v.version,
            size: v.size,
            directory: v.directory,
            public_metadata: v.public_metadata,
            ..Default::default()
        }
    }
}
impl From<j::SubmitJob> for a::PublicationSubmitJob {
    fn from(v: j::SubmitJob) -> Self {
        Self {
            publication_scope: v.publication_scope,
            target_node: v.target_node,
            plugin_id: v.plugin_id,
            artifact: v.artifact,
            parent_item_id: v.parent_item_id,
            source: v.source,
            name: v.name,
            max_file_bytes: v.max_file_bytes,
            key: Some(v.key.into()).into(),
            space: Some(v.space.into()).into(),
            expected_root: v.expected_root.map(Into::into).into(),
            incremental_discovery: v.incremental.as_ref().map(|bounds| {
                buffa::Message::encode_to_vec(&weft_plugin_sdk::IncrementalDiscovery::from(bounds))
            }),
            ..Default::default()
        }
    }
}
impl From<j::PublicationRef> for a::PublicationReference {
    fn from(v: j::PublicationRef) -> Self {
        Self {
            namespace: v.namespace,
            publication_scope: v.publication_scope,
            target_key: v.target_key,
            ..Default::default()
        }
    }
}
impl From<i::ItemFile> for a::PublicationFile {
    fn from(v: i::ItemFile) -> Self {
        Self {
            hash: v.hash,
            size: v.size,
            media_type: v.media_type,
            ..Default::default()
        }
    }
}
impl From<i::ItemBatchReceipt> for a::PublicationItemReceipt {
    fn from(v: i::ItemBatchReceipt) -> Self {
        Self {
            durable: v.durable,
            applied: v.applied,
            duplicate: v.duplicate,
            batch_id: v.batch_id,
            sequence: v.sequence,
            ..Default::default()
        }
    }
}
impl From<j::PublishIntent> for a::PublicationIntent {
    fn from(v: j::PublishIntent) -> Self {
        Self {
            digest: v.digest,
            file: v.file.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<j::CompletedJobReceipt> for a::PublicationCompleted {
    fn from(v: j::CompletedJobReceipt) -> Self {
        Self {
            request_digest: v.request_digest,
            root_item_id: v.root_item_id,
            root_object_revision: v.root_object_revision,
            candidate_checkpoint: v.candidate_checkpoint,
            confirmed_skips: v.confirmed_skips,
            skip_counts: crate::skips::wire(&v.skip_counts),
            targets: v.targets,
            placements: v.placements,
            published_files: v.published_files,
            published_bytes: v.published_bytes,
            key: Some(v.key.into()).into(),
            root: Some(v.root.into()).into(),
            ..Default::default()
        }
    }
}
impl From<j::TargetSnapshot> for a::PublicationTarget {
    fn from(v: j::TargetSnapshot) -> Self {
        Self {
            key: v.key,
            parent_item_id: v.parent_item_id,
            name: v.name,
            cursor: v.cursor,
            enumerated: v.enumerated,
            item_id: v.item_id,
            edge_id: v.edge_id,
            stage_name: v.stage_name,
            staged_bytes: v.staged_bytes,
            sealed: v.sealed,
            projected: v.projected,
            excluded: v.excluded,
            source: Some(v.source.into()).into(),
            intent: v.intent.map(Into::into).into(),
            publication: v.publication.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<OperationPublication> for a::ExternalPublication {
    fn from(v: OperationPublication) -> Self {
        Self {
            request: Some(v.request.into()).into(),
            ready: Some(v.ready.into()).into(),
            job: v.job.map(Into::into).into(),
            proof: v.proof.map(Into::into).into(),
            completed: v.completed.map(Into::into).into(),
            ..Default::default()
        }
    }
}

impl From<j::PublicationObject> for a::PublicationObject {
    fn from(v: j::PublicationObject) -> Self {
        let kind = match v.kind {
            i::ItemContentKind::Metadata => 1,
            i::ItemContentKind::Text => 2,
            i::ItemContentKind::Structured => 3,
            i::ItemContentKind::File => 4,
        };
        Self {
            reference: Some(v.reference.into()).into(),
            revision: v.revision,
            item_id: v.item_id,
            source_version: v.source_version,
            kind: kind.into(),
            file: v.file.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<j::PublicationReceipt> for a::PublicationReceipt {
    fn from(v: j::PublicationReceipt) -> Self {
        let effect = match v.effect {
            j::PublicationEffect::Created => 1,
            j::PublicationEffect::Updated => 2,
            j::PublicationEffect::Unchanged => 3,
        };
        Self {
            object: Some(v.object.into()).into(),
            effect: effect.into(),
            item_receipt: v.item_receipt.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<j::JobFailure> for a::PublicationFailure {
    fn from(v: j::JobFailure) -> Self {
        let diagnostic_label = Some(crate::error::publication_label(&v.kind).to_owned());
        let kind = match v.kind {
            j::FailureKind::Authentication => 1,
            j::FailureKind::Route => 2,
            j::FailureKind::Provider => 3,
            j::FailureKind::Protocol => 4,
            j::FailureKind::SourceChanged => 5,
            j::FailureKind::Disk => 6,
            j::FailureKind::Database => 7,
            j::FailureKind::Item => 8,
            j::FailureKind::Capacity => 9,
            j::FailureKind::Worker => 10,
        };
        Self {
            kind: kind.into(),
            diagnostic_label,
            operation: v.operation,
            detail: v.detail,
            ..Default::default()
        }
    }
}
impl From<j::JobSnapshot> for a::PublicationSnapshot {
    fn from(v: j::JobSnapshot) -> Self {
        let state = match v.state {
            j::JobState::Pending => 1,
            j::JobState::Running => 2,
            j::JobState::Paused => 3,
            j::JobState::Completed => 4,
            j::JobState::Cancelled => 5,
            j::JobState::Failed => 6,
        };
        Self {
            request: Some(v.request.into()).into(),
            request_digest: v.request_digest,
            state: state.into(),
            attempt: v.attempt,
            worker_id: v.worker_id,
            lease_until_ms: v.lease_until_ms,
            revision: v.revision,
            root_target: v.root_target,
            candidate_checkpoint: v.candidate_checkpoint,
            confirmed_skips: v.confirmed_skips,
            skip_counts: crate::skips::wire(&v.skip_counts),
            targets: v.targets,
            placements: v.placements,
            published_files: v.published_files,
            published_bytes: v.published_bytes,
            failure: v.failure.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<j::SettledJobReceipt> for a::PublicationSnapshot {
    fn from(v: j::SettledJobReceipt) -> Self {
        let state = match v.state {
            j::JobState::Pending => 1,
            j::JobState::Running => 2,
            j::JobState::Paused => 3,
            j::JobState::Completed => 4,
            j::JobState::Cancelled => 5,
            j::JobState::Failed => 6,
        };
        Self {
            request: None.into(),
            request_digest: v.request_digest,
            state: state.into(),
            attempt: v.attempt,
            worker_id: None,
            lease_until_ms: None,
            revision: v.revision,
            root_target: v.root_target,
            candidate_checkpoint: v.candidate_checkpoint,
            confirmed_skips: v.confirmed_skips,
            skip_counts: crate::skips::wire(&v.skip_counts),
            targets: v.targets,
            placements: v.placements,
            published_files: v.published_files,
            published_bytes: v.published_bytes,
            failure: v.failure.map(Into::into).into(),
            ..Default::default()
        }
    }
}
impl From<j::JobRecord> for a::PublicationJobRecord {
    fn from(v: j::JobRecord) -> Self {
        use a::publication_job_record::Record;
        Self {
            record: Some(match v {
                j::JobRecord::Full(v) => Record::Full(a::PublicationSnapshot::from(*v).into()),
                j::JobRecord::Compacting(v) => {
                    Record::Compacting(a::PublicationCompleted::from(v).into())
                }
                j::JobRecord::Compacted(v) => {
                    Record::Compacted(a::PublicationCompleted::from(v).into())
                }
                j::JobRecord::CompactingUnsuccessful(v)
                | j::JobRecord::CompactedUnsuccessful(v) => {
                    Record::Full(a::PublicationSnapshot::from(*v).into())
                }
            }),
            ..Default::default()
        }
    }
}
