use super::{verify::*, *};
use futures::FutureExt;
use std::sync::Arc;
use trove_management::{Error, Management, ManagementStore};
use weft_core::{
    client::Client,
    files::{Manifest, fixed_file_remote},
    service::Owner,
};

/// Borrows the target's existing owner, database and admission; no new runtime.
#[derive(Clone)]
pub struct RetentionReceiver {
    management: Arc<Management>,
    owner: Arc<Owner>,
    access: RetentionAccess,
}
impl RetentionReceiver {
    pub fn new(
        management: Arc<Management>,
        owner: Arc<Owner>,
        access: RetentionAccess,
    ) -> Result<Self> {
        if access.space.app_id != "trove"
            || access.execution_node_id.is_empty()
            || (access.execution_node_id == owner.identity()) != access.reverse_pairing_id.is_none()
        {
            return Err(rpc(weft_core::ConnectError::permission_denied(
                "explicit retention authorization and reverse Pair required",
            )));
        }
        Ok(Self {
            management,
            owner,
            access,
        })
    }
    fn authorize(&self, request: &RetentionRequest) -> Result<()> {
        request.validate()?;
        if request.target_node_id != self.owner.identity() {
            return Err(Error::Conflict);
        }
        if request.artifact.key.execution_node_id != self.access.execution_node_id
            || request.artifact.output.space() != &self.access.space
        {
            return Err(rpc(weft_core::ConnectError::permission_denied(
                "retention scope not authorized",
            )));
        }
        Ok(())
    }
    pub async fn start(&self, request: RetentionRequest) -> Result<RetentionRun> {
        self.authorize(&request)?;
        // Acquisition belongs to the same Owner and precedes synchronous admission.
        let file_use = self
            .owner
            .files()
            .map_err(rpc)?
            .acquire_use()
            .await
            .map_err(cas)?;
        self.management
            .start_retention(request, Arc::new(self.clone()), file_use)
    }
    /// The original admission owns the returned completion; this only observes it.
    pub fn accepted_run(&self, request: &RetentionRequest, run_id: &str) -> Result<RetentionRun> {
        self.authorize(request)?;
        self.management.retention_run(request, run_id)
    }
    pub async fn get_retention(&self, key: &RetentionKey) -> Result<RetentionRecord> {
        let record = self.management.store.retention(key).await?;
        self.authorize(&record.request)?;
        Ok(record)
    }
    pub async fn cancel_and_wait(&self, request: &RetentionRequest) -> Result<RetentionRecord> {
        self.authorize(request)?;
        self.management.cancel_retention(request).await
    }

    async fn receive(
        &self,
        store: ManagementStore,
        record: RetentionRecord,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<RetentionRecord> {
        self.authorize(&record.request)?;
        stop(&cancel, &shutdown)?;
        // The durable Intent/Receiving row already exists. Missing metadata is
        // an explicit rejection, never a guessed import or an automatic select.
        metadata(&self.owner, &record.request).await?;
        let client = if let Some(pairing) = &self.access.reverse_pairing_id {
            tokio::time::timeout(
                CALL,
                Client::direct(self.owner.clone()).via_pair(
                    &self.access.space.app_id,
                    &self.access.space.workspace_id,
                    pairing,
                ),
            )
            .await
            .map_err(|_| {
                rpc(weft_core::ConnectError::deadline_exceeded(
                    "retention Pair timed out",
                ))
            })?
            .map_err(rpc)?
        } else {
            Client::direct(self.owner.clone())
        };
        let result = self
            .receive_from(&store, record, &client, &cancel, &shutdown)
            .await;
        // The same Pair lives until all started I/O and SQL have actually joined.
        client.close().await;
        result
    }

    async fn receive_from(
        &self,
        store: &ManagementStore,
        mut record: RetentionRecord,
        client: &Client,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<RetentionRecord> {
        let generation = self.check_source(client, &record.request).await?;
        stop(cancel, shutdown)?;
        if self.access.reverse_pairing_id.is_some() {
            let file = &record.request.artifact.output.file;
            let remote = fixed_file_remote(
                client.clone(),
                Manifest {
                    hash: file.hash.clone(),
                    size: file.size,
                },
            )
            .map_err(|e| cas(e.into()))?;
            let transfer = self
                .owner
                .files()
                .map_err(rpc)?
                .download(remote, &file.hash)
                .await
                .map_err(cas)?;
            let signal = transfer.cancellation_token();
            let wait = transfer.wait();
            tokio::pin!(wait);
            let received = tokio::select! { biased;
                result = &mut wait => result,
                _ = cancel.cancelled() => { signal.cancel(); wait.await },
                _ = shutdown.cancelled() => { signal.cancel(); wait.await },
            };
            received.map_err(cas)?;
        }
        stop(cancel, shutdown)?;
        record = store
            .record_retention(&record, RetentionPhase::Verifying, None)
            .await?;
        let pin = bytes(&self.owner, &record.request).await?;
        metadata(&self.owner, &record.request).await?;
        if self.check_source(client, &record.request).await? != generation {
            return Err(Error::Conflict);
        }
        stop(cancel, shutdown)?;
        let file = &record.request.artifact.output;
        self.owner
            .item_mark_local_ready(file.space().clone(), file.item_id.clone())
            .await
            .map_err(rpc)?;
        // No select/drop around this transaction. A commit wins a late cancel.
        let result = store
            .record_retention(&record, RetentionPhase::Retained, None)
            .await;
        drop(pin);
        result
    }

    async fn check_source(
        &self,
        client: &Client,
        request: &RetentionRequest,
    ) -> Result<Option<String>> {
        if self.access.reverse_pairing_id.is_some() {
            return source(client, request).await.map(Some);
        }
        // Direct Owner identity has no PeerService incarnation. Local saves
        // recheck that same owner and journal instead of inventing a generation.
        let state = self
            .owner
            .item_state(request.artifact.output.space().clone())
            .await
            .map_err(rpc)?;
        if self.owner.identity() != request.artifact.key.execution_node_id
            || state.epoch != request.space_epoch
        {
            return Err(Error::Conflict);
        }
        metadata(&self.owner, request).await?;
        Ok(None)
    }
}

impl RetentionWorker for RetentionReceiver {
    fn retain(
        &self,
        store: ManagementStore,
        record: RetentionRecord,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move { this.receive(store, record, cancel, shutdown).await }.boxed()
    }
}

impl RetentionTarget for RetentionReceiver {
    fn node_id(&self) -> &str {
        self.owner.identity()
    }
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move {
            stop(&cancel, &shutdown)?;
            let run = this.start(request).await?;
            let wait = run.wait();
            tokio::pin!(wait);
            // Returning only after wait keeps remote/direct adapters honest:
            // cancellation is a signal, never a substitute for actual join.
            tokio::select! { biased;
                result = &mut wait => result,
                _ = cancel.cancelled() => { run.cancel(); wait.await },
                _ = shutdown.cancelled() => { run.cancel(); wait.await },
            }
            .map_err(|failure| failure.cause)
        }
        .boxed()
    }
    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move { this.get_retention(&key).await }.boxed()
    }
}
