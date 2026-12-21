//! Each admitted quality operation owns its route, provider generation and account windows.
mod allowance;
use super::*;
use crate::store::provider_calls::ProviderCalls;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::AsyncWriteExt;
use trove_core::library::ItemFile;
use weft_plugin_host::{Attempt, DataCallPolicy};
use weft_plugin_sdk::{DiscoverRequest, ReadRequest, ReleaseRequest, Target};
use weft_route::{AcquireRoute, RoutePermit};

const TIMEOUT: Duration = Duration::from_secs(180);
const MAX_BYTES: u64 = 512 * 1024 * 1024;

// Every credential used by a data call observes the same generation and
// real provider cooldowns. Quality-specific quota waits belong to this lane.
struct Deadline {
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    expires_at_ms: i64,
}

#[derive(Default)]
struct Admission {
    deadline: Option<Deadline>,
    calls: Vec<Arc<ProviderCalls>>,
    dispatched: AtomicBool,
}

impl DataCallPolicy for Admission {
    fn admit(&self) -> std::result::Result<(), connectrpc::ConnectError> {
        // The host also calls admit after waiting for an executor. Once
        // Describe is sent, local reads of its pinned bytes may finish.
        if !self.dispatched.load(Ordering::Acquire)
            && let Some(deadline) = &self.deadline
            && (deadline.clock)() >= deadline.expires_at_ms
        {
            return Err(connectrpc::ConnectError::failed_precondition(
                "quality request expired",
            ));
        }
        self.calls.iter().try_for_each(|call| call.admit())
    }

    fn dispatched(&self) {
        self.dispatched.store(true, Ordering::Release);
        for call in &self.calls {
            call.dispatched();
        }
    }

    fn failed(&self, error: &connectrpc::ConnectError) {
        if error.code == connectrpc::ErrorCode::ResourceExhausted
            && matches!(
                error.message.as_deref(),
                Some("quality_page_deferred" | "quality_account_deferred")
            )
        {
            return;
        }
        for call in &self.calls {
            call.failed(error);
        }
    }
}

impl Admission {
    async fn try_enter(
        &mut self,
        manager: &Management,
        config: &Config,
        plugin: &PluginHandle,
    ) -> Result<bool> {
        let manifest = plugin.manifest();
        let store = &manager.store;
        self.deadline = config.single_request.as_ref().map(|request| Deadline {
            clock: store.clock(),
            expires_at_ms: request.expires_at_ms,
        });
        let executor = store::executor(store.plugin_defaults.read().await.as_ref())?;
        for account in config.accounts() {
            let calls = ProviderCalls::attach(
                store,
                &config.workspace,
                &config.provider,
                account,
                manager.diagnostics.clone(),
            )
            .await?;
            calls.bind_manifest(&manifest.metadata)?;
            if calls
                .enter_window(&executor, &manifest.artifact, &manifest.instance_id)
                .await?
                .is_some()
            {
                return Ok(false);
            }
            self.calls.push(calls);
        }
        Ok(true)
    }

    async fn drain<T>(&self, mut result: Result<T>) -> Result<T> {
        for calls in &self.calls {
            result = Error::combine(result, calls.drain().await);
        }
        result
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Allowance {
    version: u8,
    same_member: bool,
    views_used: u64,
    views_limit: u64,
    views_reserve: u64,
    // Balance fields are observations only and never authorize a transfer.
    balance_lower: u64,
    balance_unit: u64,
    balance_reserve: u64,
}

#[derive(PartialEq, Eq)]
struct Credentials {
    content: store::CredentialSnapshot,
    budget: Option<store::CredentialSnapshot>,
}

impl Plan {
    async fn quality_plugin(&self, manager: &Management) -> Result<Option<PluginHandle>> {
        let plugin = manager.ensure_healthy_plugin(&self.config.provider).await?;
        // Check the pinned generation before either one-shot authorization is claimed.
        let metadata =
            ProviderManifestMetadata::parse(&plugin.manifest().metadata).map_err(catalog_error)?;
        Ok((metadata.quality_upgrade && metadata.quality_views_only_v2).then_some(plugin))
    }

    async fn acquire(
        &self,
        manager: &Management,
        stop: &CancellationToken,
        account_ref: &str,
    ) -> Result<(Attempt, RoutePermit)> {
        let config = &self.config;
        let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1)?;
        attempt.bind_account_ref(Some(account_ref))?;
        let invocation = attempt.invocation();
        let routes = manager.routes_runtime().ok_or(Error::Disabled)?;
        let permit = routes
            .acquire(
                AcquireRoute {
                    plugin_id: config.provider.clone(),
                    request_id: invocation.request_id,
                    attempt: invocation.attempt,
                    selection: config.selection()?,
                },
                stop.child_token(),
            )
            .await?;
        Ok((attempt, permit))
    }

    pub(super) async fn read_allowance(
        &self,
        manager: &Management,
        stop: &CancellationToken,
        receipt: &mut super::allowance::Receipt,
    ) -> Result<Option<Allowance>> {
        let config = &self.config;
        let check = config.allowance_check.as_ref().ok_or(Error::Disabled)?;
        let budget = config.quota_account_ref.as_deref().ok_or(Error::Disabled)?;
        store::uuid(&config.account_ref)?;
        store::uuid(budget)?;
        if budget == config.account_ref {
            return Err(Error::Invalid("duplicate quality account"));
        }
        if stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let Some(plugin) = self
            .quality_plugin(manager)
            .await
            .map_err(allowance::safe_error)?
        else {
            return Ok(None);
        };
        if !plugin
            .manifest()
            .capabilities
            .iter()
            .any(|name| name == "action")
        {
            return Err(Error::Disabled);
        }
        let snapshots = allowance::snapshots(&manager.store, config, budget).await?;
        // Only the quota account makes a network request for this action.
        // Match its ordinary provider bucket while protecting both windows.
        let (attempt, permit) = self.acquire(manager, stop, budget).await?;
        let mut admission = Admission::default();
        let result = async {
            if !admission.try_enter(manager, config, &plugin).await? {
                return Ok(None);
            }
            let request = allowance::request(&snapshots, permit.lease(), check.expires_at_ms)?;
            let revoked = permit.cancellation();
            receipt.claim(manager.store.now_ms()).await?;
            self.check_authorized(manager, stop).await?;
            // Both the durable claim and policy reload may race a credential
            // change. Keep this the final asynchronous step before dispatch.
            if snapshots != allowance::snapshots(&manager.store, config, budget).await? {
                return Err(Error::Conflict);
            }
            admission.start_action(&manager.store, check.expires_at_ms, stop, &revoked)?;
            let call = plugin.action(&attempt, request, TIMEOUT);
            tokio::pin!(call);
            let response = tokio::select! { biased;
                _ = stop.cancelled() => { attempt.cancel(); call.await }
                _ = revoked.cancelled() => { attempt.cancel(); call.await }
                result = &mut call => result,
            }
            .map_err(|error| admission.action_error(error))?;
            if snapshots != allowance::snapshots(&manager.store, config, budget).await? {
                return Err(Error::Conflict);
            }
            if stop.is_cancelled() || revoked.is_cancelled() {
                return Err(Error::Closed);
            }
            self.check_authorized(manager, stop).await?;
            Allowance::decode(response).map(Some)
        }
        .await;
        // This ephemeral request ID is never reused or replayed.
        let result = Error::combine(
            result,
            permit.release_and_retire().await.map_err(Error::from),
        );
        let value = admission.drain(result).await?;
        if stop.is_cancelled() {
            return Err(Error::Closed);
        }
        Ok(value)
    }
}

impl PageRun<'_> {
    async fn credentials(&self) -> Result<Credentials> {
        let config = &self.plan.config;
        let store = &self.manager.store;
        if let Some(id) = config.quota_account_ref.as_deref() {
            return allowance::snapshots(store, config, id).await;
        }
        Ok(Credentials {
            content: store
                .credential_snapshot(&config.account_ref, &config.provider)
                .await?,
            budget: None,
        })
    }

    pub(super) async fn authorize_publication(&self, pending: &Pending) -> Result<()> {
        let config = &self.plan.config;
        if pending.account_ref != config.account_ref
            || pending.quota_account_ref != config.quota_account_ref
        {
            return Err(Error::Disabled);
        }
        let credentials = self.credentials().await?;
        store::json_context(&credentials.content.payload)?;
        if let Some(second) = credentials.budget {
            store::json_context(&second.payload)?;
        }
        Ok(())
    }

    pub(super) async fn download(&self, phase: &mut Phase) -> Result<Pending> {
        let config = &self.plan.config;
        let plugin = self
            .plan
            .quality_plugin(self.manager)
            .await?
            .ok_or(Error::Disabled)?;
        let credentials = self.credentials().await?;
        let (attempt, permit) = self
            .plan
            .acquire(self.manager, self.stop, &config.account_ref)
            .await?;
        let mut admission = Arc::new(Admission::default());
        let result = async {
            if !Arc::get_mut(&mut admission)
                .expect("unbound policy")
                .try_enter(self.manager, config, &plugin)
                .await?
            {
                return Err(Error::Conflict);
            }
            attempt.bind_data_policy(admission.clone())?;
            let revoked = permit.cancellation();
            let mut transfer =
                Box::pin(self.transfer(&plugin, &attempt, &permit, &credentials, phase));
            tokio::select! { biased;
                _ = self.stop.cancelled() => { attempt.cancel(); transfer.await }
                _ = revoked.cancelled() => { attempt.cancel(); transfer.await }
                result = &mut transfer => result,
            }
        }
        .await;
        if matches!(*phase, Phase::Dispatched) && !admission.dispatched.load(Ordering::Acquire) {
            *phase = Phase::Unsent;
        }
        let result = Error::combine(result, permit.release().await.map_err(Error::from));
        admission.drain(result).await
    }

    async fn transfer(
        &self,
        plugin: &PluginHandle,
        attempt: &Attempt,
        permit: &RoutePermit,
        credentials: &Credentials,
        phase: &mut Phase,
    ) -> Result<Pending> {
        let c = &self.claim.candidate;
        let mut input = store::json_context(&credentials.content.payload)?;
        if let Some(second) = &credentials.budget {
            input.insert(
                "quality_account".into(),
                Value::Object(store::json_context(&second.payload)?),
            );
        }
        let skipped = self.skip_keys().await?;
        if !skipped.is_empty() {
            input.insert("skip_keys".into(), json!(skipped));
        }
        input.insert(
            "quality_upgrade".into(),
            json!({
                "policy": "views_only_v2",
                "work_key": c.work_key, "member_key": c.member_key,
                "source_url": c.source_url, "revision": c.revision, "expected_hash": c.file.hash,
            }),
        );
        input.insert(
            "route".into(),
            serde_json::to_value(permit.lease()).map_err(|_| Error::Schema)?,
        );
        let context = trove_integration_protocol::encode_bounded(&input, store::MAX_CONTEXT_BYTES)?;
        let scratch = tempfile::NamedTempFile::new_in(&self.plan.root)?;
        if &self.credentials().await? != credentials
            || !self.eligible().await?
            || skipped != self.skip_keys().await?
            || self.stop.is_cancelled()
            || permit.cancellation().is_cancelled()
        {
            return Err(Error::Conflict);
        }
        self.plan
            .consume_single(self.manager, &self.claim.id)
            .await?;
        // Describe may spend quota, even if no descriptor ever reaches the host.
        self.manager
            .store
            .quality_mark_dispatched(self.claim)
            .await?;
        *phase = Phase::Unsent;
        #[cfg(test)]
        {
            let after = self
                .manager
                .allowance_claim_hook
                .lock()
                .expect("quality claim")
                .take();
            if let Some(after) = after {
                after().await;
            }
        }
        // Both durable writes can race a policy change or revocation. Read
        // the account revisions under one fence as the last await before RPC.
        let root = self.plan.root.clone();
        let current = tokio::task::spawn_blocking(move || Config::load(&root)).await??;
        if current.as_ref() != Some(&self.plan.config)
            || &self.credentials().await? != credentials
            || self.stop.is_cancelled()
            || permit.cancellation().is_cancelled()
            || !self.plan.may_send(self.manager.store.now_ms())
        {
            return Err(Error::Disabled);
        }
        *phase = Phase::Dispatched;
        let entry = match plugin
            .describe_when_ready(
                attempt,
                DiscoverRequest {
                    target: c.member_key.clone(),
                    context: context.clone(),
                    ..Default::default()
                },
                TIMEOUT,
            )
            .await
        {
            Ok(entry) => entry,
            Err(error) => {
                phase.describe_error(&error, self.manager.store.now_ms());
                return Err(error.into());
            }
        };
        let result = self
            .receive(plugin, attempt, &entry, &context, scratch)
            .await;
        if result.is_ok() {
            *phase = Phase::Staged;
            if &self.credentials().await? != credentials {
                return Err(Error::Conflict);
            }
        } else if entry.release_lease_id != 0 {
            // Only release the original lease. Stop may already have cancelled
            // the data attempt; cleanup has no data policy and never calls Read.
            let inv = attempt.invocation();
            let cleanup = Attempt::new(inv.request_id, inv.attempt)?;
            cleanup.bind_account_ref(Some(&self.plan.config.account_ref))?;
            return Error::combine(
                result,
                plugin
                    .release_when_ready(
                        &cleanup,
                        ReleaseRequest {
                            target: Some(entry).into(),
                            context,
                            ..Default::default()
                        },
                        TIMEOUT,
                    )
                    .await
                    .map_err(Error::from),
            );
        }
        result
    }

    async fn receive(
        &self,
        plugin: &PluginHandle,
        attempt: &Attempt,
        entry: &Target,
        context: &[u8],
        scratch: tempfile::NamedTempFile,
    ) -> Result<Pending> {
        let c = &self.claim.candidate;
        let size = entry
            .size
            .filter(|v| (1..=MAX_BYTES).contains(v))
            .ok_or(Error::Schema)?;
        if entry.directory || entry.id != c.member_key {
            return Err(Error::Evidence("mismatched quality target"));
        }
        let metadata: Value =
            serde_json::from_slice(&entry.public_metadata).map_err(|_| Error::Schema)?;
        let (_, _, hash, mime) = publication::proof(c, &metadata)?;
        let file = ItemFile {
            hash: hash.into(),
            size,
            media_type: mime.into(),
        };
        let request = read_request(entry.clone(), context.to_vec());
        let mut stream = plugin.read_when_ready(attempt, request, TIMEOUT).await?;
        let (fd, path) = scratch.into_parts();
        let mut output = tokio::fs::File::from_std(fd);
        let mut digest = Sha256::new();
        let mut hash = blake3::Hasher::new();
        let mut written = 0;
        let result: Result<()> = async {
            while let Some(frame) = stream.message().await? {
                written += frame.data.len() as u64;
                if written > file.size {
                    return Err(Error::Capacity);
                }
                if !frame.data.is_empty() {
                    output.write_all(&frame.data).await?;
                    digest.update(&frame.data);
                    hash.update(&frame.data);
                }
            }
            output.flush().await?;
            output.sync_all().await?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            return Error::combine(
                Err(error),
                stream.cancel_and_wait().await.map_err(Error::from),
            );
        }
        if written != file.size || hash.finalize().to_hex().as_str() != file.hash {
            return Err(Error::Evidence("quality snapshot changed"));
        }
        drop(output);
        let pending = Pending {
            command_id: uuid::Uuid::now_v7().to_string(),
            account_ref: self.plan.config.account_ref.clone(),
            quota_account_ref: self.plan.config.quota_account_ref.clone(),
            sha256: format!("{:x}", digest.finalize()),
            file,
            metadata,
        };
        let destination = self.plan.staged_path(&pending);
        tokio::task::spawn_blocking(move || -> Result<()> {
            path.persist_noclobber(&destination).map_err(|e| e.error)?;
            #[cfg(unix)]
            std::fs::File::open(destination.parent().ok_or(Error::Schema)?)?.sync_all()?;
            Ok(())
        })
        .await??;
        // Persist the intent before sealing or creating any catalog objects.
        // Ambiguous database commits retain the private file for reconciliation.
        self.manager
            .store
            .quality_stage(self.claim, pending.clone())
            .await?;
        Ok(pending)
    }
}

fn read_request(entry: Target, context: Vec<u8>) -> ReadRequest {
    ReadRequest {
        length: entry.size,
        target: Some(entry).into(),
        context,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicI64;

    #[test]
    fn deadline_applies_after_waiting_for_dispatch_but_not_to_pin_reads() {
        let now = Arc::new(AtomicI64::new(9));
        let clock = now.clone();
        let gate = Admission {
            deadline: Some(Deadline {
                clock: Arc::new(move || clock.load(Ordering::SeqCst)),
                expires_at_ms: 10,
            }),
            ..Default::default()
        };
        gate.admit().unwrap();
        now.store(10, Ordering::SeqCst);
        assert!(gate.admit().is_err());
        now.store(9, Ordering::SeqCst);
        gate.admit().unwrap();
        gate.dispatched();
        now.store(11, Ordering::SeqCst);
        gate.admit().unwrap();
    }
}
