//! Deliver original mount and capture publications through the same verified NAS receiver.
use super::{
    Completion, POLL, cancelled, completion, mismatch,
    observation::Observation,
    peer,
    rpc::ReceiverClient,
    types::{PeerInstance, Reply, Request},
};
use crate::host_support::{Error, Result};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use trove_host::TroveHost;
use trove_management::ManagementStore;
use weft_core::{
    client::Client,
    items::{ItemSpaceKey, ItemVersion},
};
use weft_file_host::FileHost;
use weft_writeback::Phase;

pub struct Config {
    pub source: PeerInstance,
    pub target_node_id: String,
    pub pairing_id: String,
    pub mount_id: String,
    pub space: ItemSpaceKey,
}

/// Observations, not RPC counters or a synthetic durable receipt history.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Status {
    pub phase: &'static str,
    pub session_id: Option<String>,
    pub failure: Option<&'static str>,
}

pub struct Coordinator {
    stop: CancellationToken,
    done: Completion,
    status: watch::Receiver<Status>,
}

struct Worker {
    files: Arc<FileHost>,
    captures: ManagementStore,
    config: Config,
    stop: CancellationToken,
    status: watch::Sender<Status>,
    observations: Arc<Observation>,
}

enum Origin {
    Mount,
    Capture,
}

struct Publication<'a> {
    origin: Origin,
    session: &'a str,
    receipt: &'a weft_writeback::FileReceipt,
    epoch: &'a str,
    applied: &'a ItemVersion,
}

impl Coordinator {
    pub fn start(
        host: &TroveHost,
        config: Config,
        observations: Arc<Observation>,
    ) -> Result<Arc<Self>> {
        let files = host.files();
        if files.owner().identity() != config.source.node_id
            || config.space.app_id != "trove"
            || !super::types::component(&config.space.workspace_id)
            || !super::types::component(&config.target_node_id)
            || !super::types::component(&config.pairing_id)
            || !super::types::uuid(&config.mount_id)
            || !super::types::uuid(&config.source.service_generation)
            || config.source.node_id == config.target_node_id
            || !observations.bound_to(&files, &config.source, &config.space, &config.mount_id)
        {
            return Err(mismatch());
        }
        let stop = CancellationToken::new();
        let (send, status) = watch::channel(Status {
            phase: "watching_local",
            session_id: None,
            failure: None,
        });
        let worker = Worker {
            files,
            captures: host.management().store.clone(),
            config,
            stop: stop.clone(),
            status: send,
            observations,
        };
        let task = tokio::spawn(worker.run());
        Ok(Arc::new(Self {
            stop,
            done: completion(task),
            status,
        }))
    }

    pub fn status(&self) -> watch::Receiver<Status> {
        self.status.clone()
    }
    pub fn begin_close(&self) {
        self.stop.cancel();
    }
    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        self.done.clone().await
    }
    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.clone().await
    }
}

impl Drop for Coordinator {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Worker {
    fn publish(&self, phase: &'static str, session: Option<&str>, failure: Option<&'static str>) {
        self.status.send_replace(Status {
            phase,
            session_id: session.map(str::to_owned),
            failure,
        });
    }

    async fn run(self) -> Result<()> {
        let mut delay = Duration::from_secs(1);
        let result = loop {
            if self.stop.is_cancelled() {
                break Ok(());
            }
            match self.sweep().await {
                Ok(retrying) => {
                    delay = if retrying {
                        (delay * 2).min(Duration::from_secs(30))
                    } else {
                        Duration::from_secs(1)
                    };
                }
                Err(error) => break Err(error),
            }
            tokio::select! { biased;
                _ = self.stop.cancelled() => break Ok(()),
                _ = tokio::time::sleep(delay) => {},
            }
        };
        self.publish(
            if result.is_ok() { "closed" } else { "failed" },
            None,
            result.as_ref().err().map(|_| "local_worker"),
        );
        result
    }

    async fn sweep(&self) -> Result<bool> {
        let mounts_retrying = self.sweep_mounts().await?;
        match self.sweep_captures().await {
            Ok(retrying) => Ok(retrying || mounts_retrying),
            // Missing or inconsistent local capture evidence cannot authorize an
            // ACK. Keep subsequent mount sessions eligible on the next sweep.
            Err(Error::Management(error))
                if matches!(
                    *error,
                    trove_management::Error::Conflict | trove_management::Error::Schema
                ) =>
            {
                self.publish(
                    "capture_writeback_failed",
                    None,
                    Some("original_publication"),
                );
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }

    async fn sweep_mounts(&self) -> Result<bool> {
        let mut after = String::new();
        let mut retrying = false;
        loop {
            if self.stop.is_cancelled() {
                return Ok(retrying);
            }
            // Never race/drop an admitted host gate. Host/native close comes later.
            let page = self.files.writeback_page(after.clone(), 128).await?;
            if page.mount_id != self.config.mount_id
                || page.space != self.config.space
                || page.source_node_id != self.config.source.node_id
                || page.entries.len() > 128
            {
                return Err(mismatch());
            }
            for snapshot in &page.entries {
                if self.stop.is_cancelled() {
                    return Ok(retrying);
                }
                if snapshot.request.space != self.config.space {
                    return Err(mismatch());
                }
                if snapshot.phase != Phase::Published {
                    continue;
                }
                let receipt = snapshot
                    .published_receipt()
                    .map_err(weft_file_host::Error::from)?
                    .ok_or_else(mismatch)?;
                let pending = snapshot.pending.as_ref().ok_or_else(mismatch)?;
                let session = &snapshot.request.session_id;
                if pending.remote_acknowledged {
                    match self.files.retire_writeback(session.clone()).await {
                        Ok(()) => self.publish("retired_after_ack", Some(session), None),
                        Err(weft_file_host::Error::Writeback(weft_writeback::Error::Busy)) => {
                            retrying = true
                        }
                        Err(error) => return Err(error.into()),
                    }
                    continue;
                }
                retrying |= self
                    .deliver(Publication {
                        origin: Origin::Mount,
                        session,
                        receipt: &receipt,
                        epoch: &page.source_epoch,
                        applied: &page.required_applied,
                    })
                    .await?;
            }
            if page.exhausted {
                return Ok(retrying);
            }
            if page.through.is_empty() || page.through <= after {
                return Err(mismatch());
            }
            after = page.through;
        }
    }

    async fn sweep_captures(&self) -> Result<bool> {
        let mut after = String::new();
        let mut retrying = false;
        while !self.stop.is_cancelled() {
            let page = self
                .captures
                .pending_capture_writebacks(&self.config.space, &after, 128)
                .await?;
            if !page.entries.is_empty() {
                // Read the same Owner's causal fence AFTER reading these original publications.
                let state = self
                    .files
                    .owner()
                    .item_state(self.config.space.clone())
                    .await?;
                for (session, receipt) in &page.entries {
                    if self.stop.is_cancelled() {
                        return Ok(retrying);
                    }
                    retrying |= self
                        .deliver(Publication {
                            origin: Origin::Capture,
                            session,
                            receipt,
                            epoch: &state.epoch,
                            applied: &state.applied_version,
                        })
                        .await?;
                }
            }
            let Some(next) = page.next else { break };
            after = next;
        }
        Ok(retrying)
    }

    async fn deliver(&self, publication: Publication<'_>) -> Result<bool> {
        let session = publication.session;
        self.publish("local_published_pending_nas", Some(session), None);
        let result = async {
            let client = Client::direct(self.files.owner())
                .via_pair(
                    "trove",
                    &self.config.space.workspace_id,
                    &self.config.pairing_id,
                )
                .await?;
            let result = self.deliver_to(publication, &client).await;
            client.close().await;
            result
        }
        .await;
        match result {
            Ok(()) => Ok(false),
            Err(Error::Connect(error)) => {
                if !self.stop.is_cancelled() {
                    self.publish(
                        "local_published_pending_nas",
                        Some(session),
                        Some(category(error.code)),
                    );
                }
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }

    async fn deliver_to(&self, publication: Publication<'_>, client: &Client) -> Result<()> {
        let Publication {
            origin,
            session,
            receipt,
            epoch,
            applied,
        } = publication;
        let request = Request {
            source: self.config.source.clone(),
            target: peer::identify(client, &self.config.space, &self.config.target_node_id).await?,
            space: self.config.space.clone(),
            mount_id: self.config.mount_id.clone(),
            session_id: session.into(),
            receipt: receipt.into(),
            source_epoch: epoch.to_owned(),
            required_applied: applied.clone(),
        };
        request.validate()?;
        let rpc = ReceiverClient::new(client.clone())?;
        loop {
            let reply = tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(cancelled()),
                result = rpc.receive(&request) => result?,
            };
            match reply {
                Reply::Pending(_) => self.publish("nas_receiving_pending_ack", Some(session), None),
                Reply::Ready(ready) => {
                    ready.verify(&request)?;
                    peer::require(client, &request.space, &request.target).await?;
                    if self.stop.is_cancelled() {
                        return Err(cancelled());
                    }
                    // This is the only ACK transition. Preserve all four receipt fields.
                    // Once admitted, await it through cancellation/observer drop.
                    match origin {
                        Origin::Mount => {
                            self.files
                                .acknowledge_writeback(session.into(), receipt.clone())
                                .await?
                        }
                        Origin::Capture => {
                            self.captures
                                .acknowledge_capture_writeback(&request.space, session, receipt)
                                .await?
                        }
                    }
                    self.observations.acknowledged(&ready);
                    self.publish("nas_confirmed", Some(session), None);
                    return Ok(());
                }
            }
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(cancelled()),
                _ = tokio::time::sleep(POLL) => {},
            }
        }
    }
}

fn category(code: weft_core::ErrorCode) -> &'static str {
    use weft_core::ErrorCode;
    match code {
        ErrorCode::Unauthenticated | ErrorCode::PermissionDenied => "authentication",
        ErrorCode::FailedPrecondition => "identity_or_lifecycle",
        ErrorCode::ResourceExhausted => "busy",
        ErrorCode::DataLoss => "integrity",
        ErrorCode::DeadlineExceeded => "timeout",
        _ => "unavailable",
    }
}
