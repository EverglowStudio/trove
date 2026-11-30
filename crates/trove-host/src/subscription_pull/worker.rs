use super::*;
use receiver::{cas_error, file_error};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use tokio::{io::AsyncWriteExt, net::TcpListener};
use tokio_util::sync::CancellationToken;
use trove_management::{
    Management,
    subscription_pull::{CredentialReady, LEASE_MS, PullClaim, PullUpdate, PullWork, rpc_error},
};
use weft_core::{
    ErrorCode,
    files::{FileStore, Manifest},
    items::ItemFile,
    lan::LanConfig,
    managed_files::ManagedFiles,
    peer::PeerService,
    service::Owner,
};
use weft_ingest::jobs::{FailureKind, SourceTarget};
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{DiscoverRequest, ReadRequest, Target};

const PROVIDER_TIMEOUT: Duration = Duration::from_secs(300);
const WINDOW: u64 = 64 * 1024 * 1024;

/// This worker's FileService exposes only the temporary CAS for claimed
/// subscriptions. The daemon's ordinary library and CAS are separate.
pub struct Worker {
    management: Arc<Management>,
    peer: PeerService,
    client: PullClient,
    stage: FileStore,
    files: Arc<ManagedFiles>,
    scratch: tempfile::TempDir,
    local_roots: BTreeMap<String, PathBuf>,
    max_file_bytes: u64,
}

impl Worker {
    pub fn new(
        management: Arc<Management>,
        owner: Arc<Owner>,
        client: PullClient,
        local_roots: BTreeMap<String, PathBuf>,
        max_file_bytes: u64,
    ) -> Result<Self, ConnectError> {
        for (id, path) in &local_roots {
            if uuid::Uuid::parse_str(id).is_err() || !path.is_absolute() {
                return Err(ConnectError::invalid_argument(
                    "invalid local subscription root",
                ));
            }
        }
        let peer = PeerService::new(
            owner,
            PeerScope {
                app_id: "trove".into(),
                workspace_id: client.workspace().to_owned(),
            },
        )
        .map_err(|_| ConnectError::invalid_argument("invalid Mac peer scope"))?;
        let scratch = tempfile::Builder::new()
            .prefix("trove-subscription-")
            .tempdir()
            .map_err(io_error)?;
        let stage = FileStore::open(scratch.path().join("cas")).map_err(file_error)?;
        Ok(Self {
            management,
            peer,
            client,
            files: Arc::new(ManagedFiles::new(stage.clone())),
            stage,
            scratch,
            local_roots,
            max_file_bytes,
        })
    }

    pub async fn run(
        &self,
        listener: TcpListener,
        tls: LanConfig,
        stop: CancellationToken,
    ) -> Result<(), ConnectError> {
        let server_stop = weft_core::CancellationToken::new();
        let server = weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(self.peer.register(connectrpc::Router::new())),
            server_stop.clone(),
            tls.with_files(self.stage.clone()),
        );
        let poll = self.poll(&stop);
        tokio::pin!(server, poll);
        let result = tokio::select! {
            result = &mut server => {
                stop.cancel();
                let _ = poll.await;
                result.map_err(|_| ConnectError::unavailable("Mac subscription file listener stopped"))
            },
            result = &mut poll => {
                server_stop.cancel();
                let closed = server.await.map_err(|_| ConnectError::unavailable("Mac subscription file listener stopped"));
                result.and(closed)
            }
        };
        let closed = self.files.close().await.map_err(cas_error);
        result.and(closed)
    }

    async fn claim(&self) -> Result<Option<Assignment>, ConnectError> {
        let mut after = String::new();
        let mut ready = None;
        loop {
            match self.client.claim(&after, ready.take().as_ref()).await? {
                PullClaim::Assigned(assignment) => return Ok(Some(assignment)),
                PullClaim::Idle => return Ok(None),
                PullClaim::Waiting(w) => {
                    after.clone_from(&w.command_id);
                    match self.management.store.credential_state(&w.account_id).await {
                        Ok(status) if status.present && status.revision > w.failed_revision => {
                            ready = Some(CredentialReady {
                                command_id: w.command_id,
                                failed_attempt: w.failed_attempt,
                                revision: status.revision,
                            });
                        }
                        Ok(_) | Err(trove_management::Error::NotFound) => {}
                        Err(error) => {
                            tracing::warn!(target: "trove::subscription_pull", code = ?rpc_error(error).code, "subscription credential lookup failed");
                        }
                    }
                }
            }
        }
    }

    async fn poll(&self, stop: &CancellationToken) -> Result<(), ConnectError> {
        while !stop.is_cancelled() {
            let claim = tokio::select! {
                _ = stop.cancelled() => break,
                result = self.claim() => result,
            };
            match claim {
                Ok(Some(assignment)) => {
                    if let Err(error) = self.execute(assignment, stop.child_token()).await {
                        tracing::warn!(target: "trove::subscription_pull", code = ?error.code, "subscription attempt stopped");
                    } else {
                        continue;
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(target: "trove::subscription_pull", code = ?error.code, "subscription claim failed");
                }
            }
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
        Ok(())
    }

    async fn execute(
        &self,
        mut assignment: Assignment,
        stop: CancellationToken,
    ) -> Result<(), ConnectError> {
        // Paths are node-local authorization. A remote selector can never set the root.
        if assignment.request.plugin_id == "weft.local-import" {
            let root = self
                .local_roots
                .get(&assignment.subscription_id)
                .ok_or_else(|| ConnectError::permission_denied("local subscription root required"));
            match root {
                Ok(root) => {
                    let context = &mut assignment.start.context_json;
                    let mut selectors: serde_json::Map<String, serde_json::Value> =
                        if context.is_empty() {
                            Default::default()
                        } else {
                            decode(context)?
                        };
                    selectors.insert("root".into(), serde_json::json!(root));
                    *context = encode(&selectors)?;
                }
                Err(error) => {
                    self.client
                        .record(
                            &assignment.proof,
                            &PullUpdate::Failed {
                                kind: FailureKind::Authentication,
                                credential_revision: None,
                            },
                        )
                        .await?;
                    return Err(error);
                }
            }
        }
        let work = async {
            self.management
                .with_subscription_pull_provider(
                    &assignment.request,
                    assignment.start.clone(),
                    assignment.proof.attempt,
                    stop.clone(),
                    |plugin, attempt, context, cancel| async {
                        let execution = Execution {
                            worker: self,
                            assignment: &assignment,
                            plugin,
                            attempt,
                            context,
                            cancel,
                        };
                        execution.run().await
                    },
                )
                .await?;
            self.client
                .complete(&assignment.proof)
                .await
                .map_err(|e| (e, None))
        };
        let heartbeat = async {
            let mut timer = tokio::time::interval(Duration::from_millis(u64::from(LEASE_MS) / 3));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            timer.tick().await;
            loop {
                timer.tick().await;
                self.client.heartbeat(&assignment.proof).await?;
            }
        };
        tokio::pin!(work, heartbeat);
        let result = tokio::select! {
            biased;
            result = &mut work => result,
            error = &mut heartbeat => {
                stop.cancel();
                let _ = work.await;
                return error;
            }
        };
        if stop.is_cancelled() {
            return result.map_err(|(error, _)| error);
        }
        if let Err((error, revision)) = &result {
            // Unknown transport outcomes are retried under the durable NAS frontier.
            if !matches!(
                error.code,
                ErrorCode::Unavailable
                    | ErrorCode::DeadlineExceeded
                    | ErrorCode::Aborted
                    | ErrorCode::Canceled
            ) {
                let kind = match error.code {
                    ErrorCode::Unauthenticated | ErrorCode::PermissionDenied => {
                        FailureKind::Authentication
                    }
                    ErrorCode::DataLoss | ErrorCode::FailedPrecondition => {
                        FailureKind::SourceChanged
                    }
                    ErrorCode::OutOfRange | ErrorCode::ResourceExhausted => FailureKind::Capacity,
                    _ => FailureKind::Provider,
                };
                let credential_revision = if kind == FailureKind::Authentication {
                    *revision
                } else {
                    None
                };
                self.client
                    .record(
                        &assignment.proof,
                        &PullUpdate::Failed {
                            kind,
                            credential_revision,
                        },
                    )
                    .await?;
            }
        }
        result.map_err(|(error, _)| error)
    }
}

struct Execution<'a> {
    worker: &'a Worker,
    assignment: &'a Assignment,
    plugin: PluginHandle,
    attempt: Attempt,
    context: Vec<u8>,
    cancel: CancellationToken,
}
impl Execution<'_> {
    async fn run(&self) -> Result<(), ConnectError> {
        let client = &self.worker.client;
        let proof = &self.assignment.proof;
        loop {
            let next = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(cancelled()),
                next = client.next(proof) => next?,
            };
            match next {
                PullWork::Root => {
                    let target = self
                        .describe(&self.assignment.request.source)
                        .await
                        .map_err(provider_error)?;
                    client
                        .record(proof, &PullUpdate::Root(source(&target)))
                        .await?;
                }
                PullWork::Directory {
                    target,
                    cursor,
                    root,
                } => self.directory(target, cursor, root).await?,
                PullWork::File {
                    target,
                    parent_item_id,
                    name,
                } => {
                    self.transfer_file(&target, parent_item_id.as_deref(), &name)
                        .await?
                }
                PullWork::Complete => return Ok(()),
            }
        }
    }
    async fn describe(&self, id: &str) -> Result<Target, weft_plugin_host::Error> {
        self.plugin
            .describe(
                &self.attempt,
                DiscoverRequest {
                    target: id.to_owned(),
                    context: self.context.clone(),
                    ..Default::default()
                },
                PROVIDER_TIMEOUT,
            )
            .await
    }

    async fn directory(
        &self,
        target: SourceTarget,
        mut cursor: Vec<u8>,
        root: bool,
    ) -> Result<(), ConnectError> {
        let mut frames = self
            .plugin
            .discover_stream(
                &self.attempt,
                DiscoverRequest {
                    target: target.id.clone(),
                    cursor: cursor.clone(),
                    page_size: weft_ingest::jobs::MAX_PAGE,
                    incremental: self
                        .assignment
                        .request
                        .incremental
                        .as_ref()
                        .filter(|_| root)
                        .map(Into::into)
                        .into(),
                    context: self.context.clone(),
                    ..Default::default()
                },
                PROVIDER_TIMEOUT,
            )
            .map_err(provider_error)?;
        let result = async {
            loop {
                let frame = frames
                    .message()
                    .await
                    .map_err(provider_error)?
                    .ok_or_else(|| ConnectError::data_loss("subscription discovery ended early"))?;
                if frame.entry.id != target.id
                    || frame.entry.version != target.version
                    || !frame.entry.directory
                {
                    return Err(ConnectError::failed_precondition("directory changed"));
                }
                if frame.r#final && frames.message().await.map_err(provider_error)?.is_some() {
                    return Err(ConnectError::data_loss(
                        "discovery continued after final page",
                    ));
                }
                let next_cursor = frame.cursor;
                self.worker
                    .client
                    .record(
                        &self.assignment.proof,
                        &PullUpdate::Page {
                            directory: target.key(),
                            cursor,
                            next_cursor: next_cursor.clone(),
                            targets: frame.targets.iter().map(source).collect(),
                            checkpoints: frame.checkpoints,
                            candidate_checkpoint: frame.candidate_checkpoint,
                            confirmed_skips: frame.confirmed_skips,
                        },
                    )
                    .await?;
                if frame.r#final {
                    return Ok(());
                }
                cursor = next_cursor;
            }
        }
        .await;
        let closed = frames.cancel_and_wait().await.map_err(provider_error);
        result.and(closed)
    }

    async fn transfer_file(
        &self,
        target: &SourceTarget,
        parent: Option<&str>,
        name: &str,
    ) -> Result<(), ConnectError> {
        let mut retried = false;
        loop {
            match self.file(target, parent, name).await {
                Ok(()) => return Ok(()),
                Err(FileError::Job(e)) => return Err(e),
                Err(FileError::Target(code))
                    if !retried
                        && matches!(code, ErrorCode::Unavailable | ErrorCode::DeadlineExceeded) =>
                {
                    retried = true;
                    tokio::select! {
                        _ = self.cancel.cancelled() => return Err(cancelled()),
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                }
                Err(FileError::Target(code)) => {
                    return self
                        .worker
                        .client
                        .record(
                            &self.assignment.proof,
                            &PullUpdate::TargetFailed {
                                target_key: target.key(),
                                code: code.grpc_code() as i32,
                            },
                        )
                        .await;
                }
            }
        }
    }

    async fn file(
        &self,
        target: &SourceTarget,
        parent_item_id: Option<&str>,
        name: &str,
    ) -> Result<(), FileError> {
        let resolved = self
            .describe(&target.id)
            .await
            .map_err(FileError::provider)?;
        if resolved.id != target.id
            || resolved.directory
            || (!target.version.is_empty() && resolved.version != target.version)
            || target.size.zip(resolved.size).is_some_and(|(a, b)| a != b)
        {
            return Err(FileError::Target(ErrorCode::Aborted));
        }
        let mut pinned = source(&resolved);
        pinned.size = pinned.size.or(target.size);
        let limit = self
            .assignment
            .request
            .max_file_bytes
            .min(self.worker.max_file_bytes);
        if pinned.size.is_some_and(|size| size > limit) {
            return Err(FileError::Target(ErrorCode::OutOfRange));
        }
        self.worker
            .client
            .record(
                &self.assignment.proof,
                &PullUpdate::Resolved(pinned.clone()),
            )
            .await?;
        let scratch =
            tempfile::NamedTempFile::new_in(self.worker.scratch.path()).map_err(io_error)?;
        let mut file = tokio::fs::File::from_std(scratch.reopen().map_err(io_error)?);
        self.read(&resolved, pinned.size, limit, &mut file).await?;
        file.flush().await.map_err(io_error)?;
        drop(file);
        let stop = weft_core::CancellationToken::new();
        let manifest = {
            let import = self
                .worker
                .files
                .import_file_cancellable(scratch.path(), stop.clone());
            tokio::pin!(import);
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    stop.cancel();
                    let _ = import.await;
                    return Err(cancelled().into());
                }
                manifest = &mut import => manifest.map_err(cas_error)?,
            }
        };
        drop(scratch);
        let proof = &self.assignment.proof;
        let delivery = self.assignment.file_delivery(
            &pinned,
            parent_item_id.map(str::to_owned),
            name.to_owned(),
            ItemFile {
                hash: manifest.hash.clone(),
                size: manifest.size,
                media_type: "application/octet-stream".into(),
            },
        );
        let result = async {
            let mut delays = [Duration::from_secs(1), Duration::from_secs(2)].into_iter();
            loop {
                let outcome = tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Err(cancelled()),
                    result = self.worker.client.deliver(proof, &delivery) => result,
                };
                match outcome {
                    Ok(_) => return Ok(()),
                    Err(error) if transient(&error) => {
                        let Some(delay) = delays.next() else {
                            // Leave the durable frontier eligible for another attempt.
                            return Err(ConnectError::unavailable(
                                "subscription delivery unconfirmed",
                            ));
                        };
                        tokio::select! {
                            _ = self.cancel.cancelled() => return Err(cancelled()),
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        .await;
        // Only this temporary staging CAS contains this copy. NAS owns the published file.
        let cleanup = remove_staged(&self.worker.files, manifest).await;
        cleanup?;
        result.map_err(FileError::Job)
    }
    async fn read(
        &self,
        target: &Target,
        size: Option<u64>,
        limit: u64,
        destination: &mut tokio::fs::File,
    ) -> Result<(), FileError> {
        let mut offset = 0u64;
        loop {
            let length = size.map(|size| (size - offset).min(WINDOW));
            let end = length.map(|n| offset + n);
            let mut stream = self
                .plugin
                .read(
                    &self.attempt,
                    ReadRequest {
                        target: Some(target.clone()).into(),
                        offset,
                        length,
                        context: self.context.clone(),
                        ..Default::default()
                    },
                    PROVIDER_TIMEOUT,
                )
                .map_err(FileError::provider)?;
            let result = async {
                let mut complete = false;
                while let Some(frame) = stream.message().await.map_err(FileError::provider)? {
                    if complete || frame.offset != offset {
                        return Err(FileError::Target(ErrorCode::DataLoss));
                    }
                    offset = offset
                        .checked_add(frame.data.len() as u64)
                        .ok_or(FileError::Target(ErrorCode::DataLoss))?;
                    if offset > limit {
                        return Err(FileError::Target(ErrorCode::OutOfRange));
                    }
                    if end.is_some_and(|n| offset > n) {
                        return Err(FileError::Target(ErrorCode::DataLoss));
                    }
                    destination.write_all(&frame.data).await.map_err(io_error)?;
                    complete = frame.complete;
                }
                if !complete || end.is_some_and(|n| offset != n) {
                    return Err(FileError::Target(ErrorCode::DataLoss));
                }
                Ok(())
            }
            .await;
            let closed = stream.cancel_and_wait().await.map_err(FileError::provider);
            if let Err(FileError::Job(e)) = closed {
                return Err(FileError::Job(e));
            }
            result.and(closed)?;
            if end == size {
                return Ok(());
            }
        }
    }
}

enum FileError {
    // Only a known failure of the current source may advance the NAS frontier.
    Target(ErrorCode),
    Job(ConnectError),
}

impl FileError {
    fn provider(error: weft_plugin_host::Error) -> Self {
        use weft_plugin_host::Error as Host;
        let scoped = matches!(error, Host::Rpc(_) | Host::RemoteTimeout(_) | Host::Timeout)
            && !error.requires_quarantine();
        let e = provider_error(error);
        if scoped && trove_management::subscription_pull::target_failure_kind(e.code).is_some() {
            Self::Target(e.code)
        } else {
            Self::Job(e)
        }
    }
}

impl From<ConnectError> for FileError {
    fn from(e: ConnectError) -> Self {
        Self::Job(e)
    }
}

async fn remove_staged(files: &ManagedFiles, manifest: Manifest) -> Result<(), ConnectError> {
    let guard = files
        .try_release_exact(&manifest)
        .await
        .map_err(cas_error)?;
    tokio::task::spawn_blocking(move || {
        let mut guard = guard;
        guard.remove_exact()
    })
    .await
    .map_err(|_| ConnectError::internal("subscription cleanup stopped"))?
    .map_err(file_error)?;
    Ok(())
}
fn source(target: &Target) -> SourceTarget {
    SourceTarget {
        id: target.id.clone(),
        name: target.display_name.clone(),
        version: target.version.clone(),
        size: target.size,
        directory: target.directory,
        public_metadata: target.public_metadata.clone(),
    }
}
fn provider_error(error: weft_plugin_host::Error) -> ConnectError {
    rpc_error(trove_management::Error::from(error))
}
fn io_error(_: std::io::Error) -> ConnectError {
    ConnectError::internal("subscription scratch I/O failed")
}
fn cancelled() -> ConnectError {
    ConnectError::canceled("subscription worker stopped")
}
fn transient(error: &ConnectError) -> bool {
    matches!(
        error.code,
        ErrorCode::Unavailable | ErrorCode::DeadlineExceeded | ErrorCode::ResourceExhausted
    )
}
