use super::*;
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use trove_management::{
    Management,
    subscription_pull::{CredentialReady, PullAdmission, PullClaim, rpc_error},
};
use weft_core::{
    files::{FileError, Manifest, fixed_file_remote},
    items::ItemSpaceKey,
    managed_files::{ManagedFileError, ManagedFiles},
    service::Owner,
};
use weft_ingest::jobs::{FileDelivery, JobLeaseProof, SubmitJob};

pub struct Receiver {
    management: Arc<Management>,
    owner: Arc<Owner>,
    files: Arc<ManagedFiles>,
    workspace: String,
    node: String,
    worker_token: http::HeaderValue,
    mac: Client,
    transfer: Semaphore,
}
impl Receiver {
    pub fn new(
        management: Arc<Management>,
        owner: Arc<Owner>,
        workspace_id: String,
        mac_node_id: String,
        token: &str,
        mac: Client,
    ) -> Result<Arc<Self>, ConnectError> {
        PeerScope {
            app_id: "trove".into(),
            workspace_id: workspace_id.clone(),
        }
        .validate()
        .map_err(|_| ConnectError::invalid_argument("invalid pull workspace"))?;
        if mac_node_id.is_empty() || mac_node_id.len() > 256 || mac_node_id == owner.identity() {
            return Err(ConnectError::invalid_argument(
                "invalid assigned Mac identity",
            ));
        }
        https(&mac)?;
        Ok(Arc::new(Self {
            management,
            files: owner.files()?,
            owner,
            workspace: workspace_id,
            node: mac_node_id,
            worker_token: secret(token)?,
            mac,
            transfer: Semaphore::new(1),
        }))
    }
    pub fn register(self: &Arc<Self>, router: connectrpc::Router) -> connectrpc::Router {
        wire::SubscriptionPullExt::register(self.clone(), router)
    }
    fn authorize(&self, ctx: &RequestContext) -> Result<(), ConnectError> {
        let mut tokens = ctx.headers().get_all(AUTH).iter();
        if !tokens
            .next()
            .is_some_and(|h| bool::from(h.as_bytes().ct_eq(self.worker_token.as_bytes())))
            || tokens.next().is_some()
            || ctx.headers().contains_key("x-weft-pair")
            || ctx.headers().contains_key("x-weft-remote")
        {
            return Err(ConnectError::permission_denied(
                "assigned worker capability required",
            ));
        }
        Ok(())
    }

    async fn binding(
        &self,
        ctx: &RequestContext,
        lease: &wire::Lease,
    ) -> Result<(JobLeaseProof, SubmitJob), ConnectError> {
        self.authorize(ctx)?;
        let mut values = ctx.headers().get_all(CLAIM).iter();
        let token = values
            .next()
            .and_then(|h| h.to_str().ok())
            .filter(|t| t.len() == 64 && t.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or_else(|| ConnectError::permission_denied("claim proof required"))?;
        if values.next().is_some() || lease.attempt == 0 {
            return Err(ConnectError::permission_denied("invalid claim proof"));
        }
        let proof = JobLeaseProof {
            key: JobKey {
                namespace: "trove".into(),
                command_id: lease.command_id.clone(),
            },
            attempt: lease.attempt,
            token: token.into(),
        };
        let request = self
            .management
            .pull_request(&self.node, &self.workspace, &proof)
            .await
            .map_err(rpc_error)?;
        Ok((proof, request))
    }

    async fn verify(
        &self,
        expected: &Manifest,
        request: &SubmitJob,
        proof: &JobLeaseProof,
        delivery: &FileDelivery,
        guard: &weft_core::files::FileUse,
    ) -> Result<PullAdmission, ConnectError> {
        let admission = self
            .management
            .admit_pull_download(request, proof, delivery, guard)
            .await
            .map_err(rpc_error)?;
        if matches!(admission, PullAdmission::Acknowledge(_)) {
            return Ok(admission);
        }
        let dest_space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: self.workspace.clone(),
        };
        let workspace_owns_ready = self
            .owner
            .item_has_ready_file_hash(dest_space, expected.hash.clone())
            .await?;
        let remote =
            fixed_file_remote(self.mac.clone(), expected.clone()).map_err(file_error)?;
        // Never trust a local shared-CAS hit from another workspace: when the
        // destination workspace does not already hold an authorized Ready File
        // Item for this hash, require live peer identity and remote
        // `FileService::Manifest` authorization before reusing local CAS or downloading.
        if !workspace_owns_ready {
            identify(&self.mac, &self.workspace, &self.node).await?;
            let remote_manifest = remote.manifest(&expected.hash).await.map_err(file_error)?;
            if &remote_manifest != expected {
                return Err(ConnectError::data_loss("delivered size or hash differs"));
            }
        }
        match self.files.ready_path(&expected.hash).await {
            Ok(_) => {}
            Err(ManagedFileError::File(FileError::Io(e)))
                if e.kind() == std::io::ErrorKind::NotFound =>
            {
                if workspace_owns_ready {
                    identify(&self.mac, &self.workspace, &self.node).await?;
                }
                self.files
                    .download(remote, &expected.hash)
                    .await
                    .map_err(cas_error)?
                    .wait()
                    .await
                    .map_err(cas_error)?;
                self.files
                    .ready_path(&expected.hash)
                    .await
                    .map_err(cas_error)?;
            }
            Err(error) => return Err(cas_error(error)),
        }
        let reader = self
            .files
            .open_reader(&expected.hash)
            .await
            .map_err(cas_error)?;
        if reader.manifest() != expected {
            return Err(ConnectError::data_loss("delivered size or hash differs"));
        }
        Ok(admission)
    }
}

pub(super) fn file_error(error: FileError) -> ConnectError {
    match error {
        FileError::Remote(e) => ConnectError::new(e.code, "subscription file transfer failed"),
        FileError::Integrity(_) => ConnectError::data_loss("subscription file verification failed"),
        FileError::Invalid(_) => ConnectError::invalid_argument("invalid subscription file"),
        FileError::Busy => ConnectError::resource_exhausted("subscription file busy"),
        FileError::Cancelled => ConnectError::canceled("subscription file transfer cancelled"),
        _ => ConnectError::internal("subscription file I/O failed"),
    }
}
pub(super) fn cas_error(error: ManagedFileError) -> ConnectError {
    match error {
        ManagedFileError::File(error) => file_error(error),
        ManagedFileError::Capacity => ConnectError::resource_exhausted("subscription CAS busy"),
        _ => ConnectError::unavailable("subscription CAS unavailable"),
    }
}

#[allow(refining_impl_trait)]
impl wire::SubscriptionPull for Receiver {
    async fn claim(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::ClaimRequest>,
    ) -> ServiceResult<wire::Assignment> {
        self.authorize(&ctx)?;
        let request = input.to_owned_message();
        let ready = request.ready.into_option().map(|r| CredentialReady {
            command_id: r.command_id,
            failed_attempt: r.failed_attempt,
            revision: r.revision,
        });
        match self
            .management
            .claim_subscription_pull(
                &self.node,
                &self.workspace,
                &request.after_waiting_command,
                ready.as_ref(),
            )
            .await
            .map_err(rpc_error)?
        {
            PullClaim::Idle => Ok(Response::new(wire::Assignment::default())),
            PullClaim::Waiting(w) => Ok(Response::new(wire::Assignment {
                waiting: Some(wire::CredentialWait {
                    command_id: w.command_id,
                    failed_attempt: w.failed_attempt,
                    account_id: w.account_id,
                    failed_revision: w.failed_revision,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })),
            PullClaim::Assigned((subscription_id, start, claim)) => {
                let proof = claim.lease_proof();
                Ok(Response::new(wire::Assignment {
                    subscription_id,
                    request_json: encode(&claim.snapshot().request)?,
                    start_json: encode(&start)?,
                    attempt: proof.attempt,
                    ..Default::default()
                })
                .with_header(CLAIM, secret(&proof.token)?))
            }
        }
    }
    async fn heartbeat(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::HeartbeatRequest>,
    ) -> ServiceResult<wire::Empty> {
        self.authorize(&ctx)?;
        let req = input.to_owned_message();
        let (proof, _) = self
            .binding(
                &ctx,
                req.lease
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("missing lease"))?,
            )
            .await?;
        let progress = if req.progress_json.is_empty() {
            None
        } else {
            Some(decode::<trove_management::api::DelegatedProgressReport>(
                &req.progress_json,
            )?)
        };
        self.management
            .heartbeat_subscription_pull_with_progress(&proof, progress)
            .await
            .map_err(rpc_error)?;
        Ok(Response::new(wire::Empty::default()))
    }
    async fn report_progress(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::Update>,
    ) -> ServiceResult<wire::Empty> {
        self.authorize(&ctx)?;
        let op = input.to_owned_message();
        let (proof, _) = self
            .binding(
                &ctx,
                op.lease
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("missing lease"))?,
            )
            .await?;
        let report: trove_management::api::DelegatedProgressReport = decode(&op.value_json)?;
        self.management
            .report_subscription_pull_progress(&proof, report)
            .await
            .map_err(rpc_error)?;
        Ok(Response::new(wire::Empty::default()))
    }
    async fn next(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::Lease>,
    ) -> ServiceResult<wire::Value> {
        let (proof, _) = self.binding(&ctx, &input.to_owned_message()).await?;
        let work = self
            .management
            .next_subscription_pull_work(&proof)
            .await
            .map_err(rpc_error)?;
        Ok(Response::new(wire::Value {
            value_json: encode(&work)?,
            ..Default::default()
        }))
    }
    async fn record(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::Update>,
    ) -> ServiceResult<wire::UpdateReceipt> {
        self.authorize(&ctx)?;
        let op = input.to_owned_message();
        let (proof, _) = self
            .binding(
                &ctx,
                op.lease
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("missing lease"))?,
            )
            .await?;
        let excluded = self
            .management
            .record_subscription_pull(&proof, decode(&op.value_json)?)
            .await
            .map_err(rpc_error)?;
        Ok(Response::new(wire::UpdateReceipt {
            excluded,
            ..Default::default()
        }))
    }
    async fn deliver(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::Update>,
    ) -> ServiceResult<wire::Value> {
        self.authorize(&ctx)?;
        let op = input.to_owned_message();
        let (proof, request) = self
            .binding(
                &ctx,
                op.lease
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("missing lease"))?,
            )
            .await?;
        let delivery: FileDelivery = decode(&op.value_json)?;
        if delivery.publication_scope != request.publication_scope
            || delivery.file.size > request.max_file_bytes
            || delivery.command_id != delivery_id(&proof.key, &delivery.target_key)
        {
            return Err(ConnectError::failed_precondition(
                "file is outside the subscription delivery",
            ));
        }
        let _slot = self
            .transfer
            .try_acquire()
            .map_err(|_| ConnectError::resource_exhausted("subscription delivery busy"))?;
        let expected = Manifest {
            hash: delivery.file.hash.clone(),
            size: delivery.file.size,
        };
        let guard = self.files.acquire_use().await.map_err(cas_error)?;
        let receipt = match self
            .verify(&expected, &request, &proof, &delivery, &guard)
            .await?
        {
            PullAdmission::VerifyRecorded(receipt) => Some(receipt),
            PullAdmission::Acknowledge(receipt) => receipt,
            PullAdmission::Transfer => self
                .management
                .publish_subscription_pull(&proof, &delivery, &guard)
                .await
                .map_err(rpc_error)?,
        };
        Ok(Response::new(wire::Value {
            value_json: encode(&DeliveryAck {
                command_id: delivery.command_id,
                target_key: delivery.target_key,
                receipt,
            })?,
            ..Default::default()
        }))
    }
    async fn complete(
        &self,
        ctx: RequestContext,
        input: ServiceRequest<'_, wire::Lease>,
    ) -> ServiceResult<wire::Empty> {
        let (proof, _) = self.binding(&ctx, &input.to_owned_message()).await?;
        self.management
            .complete_subscription_pull(&proof)
            .await
            .map_err(rpc_error)?;
        Ok(Response::new(wire::Empty::default()))
    }
}
