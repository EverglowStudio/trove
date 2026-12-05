//! UDS client hooks for Trove Host to publish live multi-node state and handle
//! interactive browser bridge RPCs (capture dispatch, Catalog dedup, jobs, and
//! W2-S Connect subscription query/create/update).

use std::{future::Future, time::Duration};

use tokio::{io::AsyncWriteExt, sync::watch};
use tokio_util::sync::CancellationToken;

use super::{
    BridgeAttachFrame, BridgeAttachKind, BridgeRequestFrame, BridgeResponseFrame,
    BridgeStateSnapshot, Client, Error, MAX_CONTROL_BYTES, MAX_FRAME_BYTES,
    bridge::{BRIDGE_STATE_FRESHNESS_MS, BRIDGE_STATE_HEARTBEAT_MS, BridgeStateAck},
    framing, wire,
};

impl Client {
    /// Publish live multi-node state (paired nodes, capabilities, remembered targets,
    /// active/recent jobs) to the connected extension without occupying the capture slot.
    pub async fn publish_bridge_state(
        &self,
        browser_id: &str,
        updates: &mut watch::Receiver<BridgeStateSnapshot>,
        stop: &CancellationToken,
    ) -> Result<(), Error> {
        let expires = wire::now()?
            .checked_add(BRIDGE_STATE_FRESHNESS_MS)
            .ok_or(Error::Expired)?;
        let (mut reader, mut writer) = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            connected = self.connect(browser_id, expires) => connected?,
        };
        let instance = uuid::Uuid::now_v7().to_string();
        let mut sequence = 0_u64;
        let mut closing = false;
        loop {
            sequence = sequence.checked_add(1).ok_or(Error::Protocol)?;
            let mut snapshot = updates.borrow_and_update().clone();
            if closing || stop.is_cancelled() {
                closing = true;
                snapshot.host_connected = false;
            }
            let frame = snapshot.frame(browser_id, &instance, sequence, wire::now()?)?;
            tokio::time::timeout(Duration::from_millis(BRIDGE_STATE_FRESHNESS_MS), async {
                framing::write(&mut writer, &frame, MAX_CONTROL_BYTES).await?;
                let ack: BridgeStateAck = framing::read(&mut reader, MAX_CONTROL_BYTES)
                    .await?
                    .ok_or(Error::Disconnected)?;
                if ack.host_instance_id != instance || ack.sequence != sequence {
                    return Err(Error::Protocol);
                }
                match ack.error {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            })
            .await
            .map_err(|_| Error::Expired)??;
            if closing {
                writer.shutdown().await.map_err(|_| Error::Disconnected)?;
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => closing = true,
                changed = updates.changed() => { if changed.is_err() { closing = true; } },
                _ = tokio::time::sleep(Duration::from_millis(BRIDGE_STATE_HEARTBEAT_MS)) => {},
            }
        }
    }

    /// Attach a Trove Host bridge controller to handle interactive requests from the
    /// Chrome extension (SubmitCapture, CheckCatalogDedup, JobAction, QuerySubscription,
    /// CreateSubscription, UpdateSubscription). Ready to bind directly to local
    /// Management and paired remote ManagementServiceClient Connect RPCs.
    pub async fn serve_bridge_requests<H, Fut>(
        &self,
        browser_id: &str,
        mut handler: H,
        stop: &CancellationToken,
    ) -> Result<(), Error>
    where
        H: FnMut(BridgeRequestFrame) -> Fut,
        Fut: Future<Output = BridgeResponseFrame>,
    {
        let expires = wire::now()?
            .checked_add(BRIDGE_STATE_FRESHNESS_MS)
            .ok_or(Error::Expired)?;
        let (mut reader, mut writer) = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            connected = self.connect(browser_id, expires) => connected?,
        };
        let attach = BridgeAttachFrame {
            version: 1,
            kind: BridgeAttachKind::BridgeAttach,
            controller_id: uuid::Uuid::now_v7().to_string(),
        };
        framing::write(&mut writer, &attach, MAX_CONTROL_BYTES).await?;
        loop {
            let incoming = tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    let _ = writer.shutdown().await;
                    return Ok(());
                }
                frame = framing::read::<_, BridgeRequestFrame>(&mut reader, MAX_FRAME_BYTES) => frame?,
            };
            let Some(request) = incoming else {
                return Ok(());
            };
            let response = handler(request).await;
            framing::write(&mut writer, &response, MAX_FRAME_BYTES).await?;
        }
    }
}
