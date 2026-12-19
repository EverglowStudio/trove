use super::*;
use connectrpc::client::CallOptions;
use trove_management::{
    api::{DelegatedProgressReport, Start},
    subscription_pull::{CredentialReady, CredentialWait, PullClaim, PullUpdate, PullWork},
};
use weft_ingest::jobs::{FileDelivery, JobLeaseProof, PublicationReceipt, SubmitJob};

pub struct Assignment {
    pub subscription_id: String,
    pub request: SubmitJob,
    pub start: Start,
    pub proof: JobLeaseProof,
}
impl Assignment {
    pub fn file_delivery(
        &self,
        target: &weft_ingest::jobs::SourceTarget,
        parent_item_id: Option<String>,
        name: String,
        file: weft_core::items::ItemFile,
    ) -> FileDelivery {
        let target_key = target.key();
        FileDelivery {
            command_id: delivery_id(&self.proof.key, &target_key),
            publication_scope: self.request.publication_scope.clone(),
            target_key,
            source_version: target.version.clone(),
            parent_item_id,
            name,
            file,
        }
    }
}
pub struct PullClient {
    peer: Client,
    rpc: wire::SubscriptionPullClient<weft_core::transport::Transport>,
    workspace: String,
    node: String,
}

impl PullClient {
    pub fn new(
        peer: Client,
        workspace: String,
        nas_node: String,
        token: &str,
    ) -> Result<Self, ConnectError> {
        let (transport, config) = https(&peer)?;
        let cfg = config
            .with_default_header(AUTH, secret(token)?)
            .with_default_max_message_size(CONTROL_LIMIT)
            .with_default_element_memory_limit(CONTROL_LIMIT * 2);
        Ok(Self {
            rpc: wire::SubscriptionPullClient::new(transport, cfg),
            peer,
            workspace,
            node: nas_node,
        })
    }
    pub(super) fn workspace(&self) -> &str {
        &self.workspace
    }
    pub async fn claim(
        &self,
        after_waiting_command: &str,
        ready: Option<&CredentialReady>,
    ) -> Result<PullClaim<Assignment>, ConnectError> {
        identify(&self.peer, &self.workspace, &self.node).await?;
        let response = self
            .rpc
            .claim_with_options(
                wire::ClaimRequest {
                    after_waiting_command: after_waiting_command.into(),
                    ready: ready
                        .map(|r| wire::CredentialReady {
                            command_id: r.command_id.clone(),
                            failed_attempt: r.failed_attempt,
                            revision: r.revision,
                            ..Default::default()
                        })
                        .into(),
                    ..Default::default()
                },
                CallOptions::default().with_timeout(RPC_TIMEOUT),
            )
            .await?;
        let token = response.headers().get(CLAIM).cloned();
        let r = response.into_owned();
        if r.subscription_id.is_empty()
            && r.attempt == 0
            && token.is_none()
            && r.request_json.is_empty()
            && r.start_json.is_empty()
        {
            if let Some(w) = r.waiting.into_option() {
                if ready.is_some()
                    || uuid::Uuid::parse_str(&w.command_id).is_err()
                    || w.command_id.as_str() <= after_waiting_command
                    || uuid::Uuid::parse_str(&w.account_id).is_err()
                    || w.failed_attempt == 0
                    || w.failed_revision > i64::MAX as u64
                {
                    return Err(ConnectError::data_loss(
                        "invalid subscription credential wait",
                    ));
                }
                return Ok(PullClaim::Waiting(CredentialWait {
                    command_id: w.command_id,
                    failed_attempt: w.failed_attempt,
                    account_id: w.account_id,
                    failed_revision: w.failed_revision,
                }));
            }
            return Ok(PullClaim::Idle);
        }
        let token = token
            .as_ref()
            .and_then(|t| t.to_str().ok())
            .ok_or_else(|| ConnectError::data_loss("missing claim capability"))?;
        let request: SubmitJob = decode(&r.request_json)?;
        let start: Start = decode(&r.start_json)?;
        request
            .validate()
            .map_err(|_| ConnectError::data_loss("invalid subscription assignment"))?;
        if uuid::Uuid::parse_str(&r.subscription_id).is_err()
            || r.attempt == 0
            || token.len() != 64
            || request.key.namespace != "trove"
            || request.space
                != (ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: self.workspace.clone(),
                })
            || request.target_node != self.node
            || start.command_id != request.key.command_id
            || r.waiting.is_set()
            || ready.is_some_and(|v| {
                v.command_id != request.key.command_id
                    || v.failed_attempt.checked_add(1) != Some(r.attempt)
            })
            || start.captured_file.is_set()
            || !public_selectors(&start.context_json)?
        {
            return Err(ConnectError::data_loss("subscription assignment mismatch"));
        }
        let proof = JobLeaseProof {
            key: request.key.clone(),
            attempt: r.attempt,
            token: token.into(),
        };
        Ok(PullClaim::Assigned(Assignment {
            subscription_id: r.subscription_id,
            request,
            start,
            proof,
        }))
    }
    pub async fn heartbeat(&self, proof: &JobLeaseProof) -> Result<(), ConnectError> {
        self.heartbeat_with_progress(proof, None).await
    }
    pub async fn heartbeat_with_progress(
        &self,
        proof: &JobLeaseProof,
        progress: Option<&DelegatedProgressReport>,
    ) -> Result<(), ConnectError> {
        let progress_json = match progress {
            Some(report) => encode(report)?,
            None => Vec::new(),
        };
        self.rpc
            .heartbeat_with_options(
                wire::HeartbeatRequest {
                    lease: Some(lease(proof)).into(),
                    progress_json,
                    ..Default::default()
                },
                options(proof)?.with_timeout(RPC_TIMEOUT),
            )
            .await?;
        Ok(())
    }
    pub async fn report_progress(
        &self,
        proof: &JobLeaseProof,
        report: &DelegatedProgressReport,
    ) -> Result<(), ConnectError> {
        self.rpc
            .report_progress_with_options(
                message(proof, report)?,
                options(proof)?.with_timeout(RPC_TIMEOUT),
            )
            .await?;
        Ok(())
    }
    pub async fn next(&self, proof: &JobLeaseProof) -> Result<PullWork, ConnectError> {
        decode(
            &self
                .rpc
                .next_with_options(lease(proof), options(proof)?.with_timeout(RPC_TIMEOUT))
                .await?
                .into_owned()
                .value_json,
        )
    }
    pub async fn record(
        &self,
        proof: &JobLeaseProof,
        update: &PullUpdate,
    ) -> Result<bool, ConnectError> {
        Ok(self
            .rpc
            .record_with_options(
                message(proof, update)?,
                options(proof)?.with_timeout(RPC_TIMEOUT),
            )
            .await?
            .into_owned()
            .excluded)
    }
    pub async fn deliver(
        &self,
        proof: &JobLeaseProof,
        delivery: &FileDelivery,
    ) -> Result<Option<PublicationReceipt>, ConnectError> {
        // The file data plane bounds individual requests. Large verified files
        // can take longer than one lease while heartbeats run independently.
        let ack: DeliveryAck = decode(
            &self
                .rpc
                .deliver_with_options(
                    message(proof, delivery)?,
                    options(proof)?.with_timeout(Duration::from_secs(3600)),
                )
                .await
                .map_err(|error| {
                    // A truncated unary response body is reported as Internal after headers.
                    // The exact command can already have committed on the NAS.
                    if error.code == weft_core::ErrorCode::Internal {
                        ConnectError::unavailable(
                            "subscription delivery acknowledgement incomplete",
                        )
                    } else {
                        error
                    }
                })?
                .into_owned()
                .value_json,
        )?;
        if ack.command_id != delivery.command_id || ack.target_key != delivery.target_key {
            return Err(ConnectError::data_loss(
                "subscription delivery identity mismatch",
            ));
        }
        if ack.receipt.as_ref().is_some_and(|r| {
            let object = &r.object;
            object.reference.namespace != proof.key.namespace
                || object.reference.publication_scope != delivery.publication_scope
                || object.reference.target_key != delivery.target_key
                || object.source_version != delivery.source_version
                || object.file.as_ref() != Some(&delivery.file)
        }) {
            return Err(ConnectError::data_loss("subscription receipt mismatch"));
        }
        Ok(ack.receipt)
    }
    pub async fn complete(&self, proof: &JobLeaseProof) -> Result<(), ConnectError> {
        self.rpc
            .complete_with_options(lease(proof), options(proof)?.with_timeout(RPC_TIMEOUT))
            .await?;
        Ok(())
    }
}
fn options(proof: &JobLeaseProof) -> Result<CallOptions, ConnectError> {
    Ok(CallOptions::default().with_header(CLAIM, secret(&proof.token)?))
}
fn lease(proof: &JobLeaseProof) -> wire::Lease {
    wire::Lease {
        command_id: proof.key.command_id.clone(),
        attempt: proof.attempt,
        ..Default::default()
    }
}
fn message<T: Serialize>(proof: &JobLeaseProof, value: &T) -> Result<wire::Update, ConnectError> {
    Ok(wire::Update {
        lease: Some(lease(proof)).into(),
        value_json: encode(value)?,
        ..Default::default()
    })
}

fn public_selectors(bytes: &[u8]) -> Result<bool, ConnectError> {
    if bytes.is_empty() {
        return Ok(true);
    }
    let values: serde_json::Map<String, serde_json::Value> = decode(bytes)?;
    Ok(values
        .keys()
        .all(|name| matches!(name.as_str(), "filters" | "retry_keys" | "skip_keys")))
}
