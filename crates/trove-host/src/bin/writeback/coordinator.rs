//! Mac writeback remains the durable queue. This task only coordinates existing APIs.
use super::{
    Completion, POLL, cancelled, completion, mismatch,
    observation::Observation,
    peer,
    rpc::ReceiverClient,
    types::{PeerInstance, Receipt, Reply, Request},
};
use crate::host_support::{Error, Result};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use weft_core::{client::Client, items::ItemSpaceKey};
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
    config: Config,
    stop: CancellationToken,
    status: watch::Sender<Status>,
    observations: Arc<Observation>,
}

impl Coordinator {
    pub fn start(
        files: Arc<FileHost>,
        config: Config,
        observations: Arc<Observation>,
    ) -> Result<Arc<Self>> {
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
                self.publish("local_published_pending_nas", Some(session), None);
                let result = self.deliver(&page, session, &receipt).await;
                match result {
                    Ok(()) => {}
                    Err(Error::Connect(error))
                        if self.stop.is_cancelled()
                            && error.code == weft_core::ErrorCode::Canceled =>
                    {
                        return Ok(true);
                    }
                    Err(Error::Connect(error)) => {
                        // Transport, identity, data and unknown remote outcomes never ACK.
                        self.publish(
                            "local_published_pending_nas",
                            Some(session),
                            Some(category(error.code)),
                        );
                        retrying = true;
                    }
                    Err(error) => return Err(error),
                }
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

    async fn deliver(
        &self,
        page: &weft_file_host::mount::WritebackPage,
        session: &str,
        receipt: &weft_writeback::FileReceipt,
    ) -> Result<()> {
        let client = Client::direct(self.files.owner())
            .via_pair(
                "trove",
                &self.config.space.workspace_id,
                &self.config.pairing_id,
            )
            .await?;
        let result = self.deliver_to(page, session, receipt, &client).await;
        client.close().await;
        result
    }

    async fn deliver_to(
        &self,
        page: &weft_file_host::mount::WritebackPage,
        session: &str,
        receipt: &weft_writeback::FileReceipt,
        client: &Client,
    ) -> Result<()> {
        let request = Request {
            source: self.config.source.clone(),
            target: peer::identify(client, &self.config.space, &self.config.target_node_id).await?,
            space: page.space.clone(),
            mount_id: page.mount_id.clone(),
            session_id: session.into(),
            receipt: Receipt {
                operation_id: receipt.operation_id.clone(),
                canonical_item_id: receipt.canonical_item_id.clone(),
                file: receipt.file.clone(),
                catalog_revision: receipt.catalog_revision,
            },
            source_epoch: page.source_epoch.clone(),
            required_applied: page.required_applied.clone(),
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
                    self.files
                        .acknowledge_writeback(session.into(), receipt.clone())
                        .await?;
                    self.observations.acknowledged(&ready);
                    self.publish("nas_confirmed", Some(session), None);
                    // Retirement is a separate next-sweep writeback operation with its own pin gate.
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
