//! UDS client hooks for Trove Host to publish live multi-node state and handle
//! interactive browser bridge RPCs (capture dispatch, Catalog dedup, jobs, and
//! W2-S Connect subscription query/create/update).

use std::{future::Future, time::Duration};

use tokio::{io::AsyncWriteExt, sync::watch};
use tokio_util::sync::CancellationToken;

use super::{
    BridgeAttachFrame, BridgeAttachKind, BridgeRequestFrame, BridgeResponseFrame,
    BridgeStateSnapshot, Client, Error, MAX_CONTROL_BYTES, MAX_FRAME_BYTES,
    bridge::{
        BRIDGE_STATE_FRESHNESS_MS, BRIDGE_STATE_HEARTBEAT_MS, BridgeAttachAck, BridgeStateAck,
    },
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
        let instance = uuid::Uuid::now_v7().to_string();
        self.publish_bridge_state_with_instance(browser_id, &instance, updates, stop)
            .await
    }

    async fn publish_bridge_state_with_instance(
        &self,
        browser_id: &str,
        instance: &str,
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
        let mut sequence = 0_u64;
        let mut closing = false;
        loop {
            sequence = sequence.checked_add(1).ok_or(Error::Protocol)?;
            let mut snapshot = updates.borrow_and_update().clone();
            if closing || stop.is_cancelled() {
                closing = true;
                snapshot.host_connected = false;
            }
            let frame = snapshot.frame(browser_id, instance, sequence, wire::now()?)?;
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
    /// CreateSubscription, UpdateSubscription).
    pub async fn serve_bridge_requests<H, Fut>(
        &self,
        browser_id: &str,
        handler: H,
        stop: &CancellationToken,
    ) -> Result<(), Error>
    where
        H: FnMut(BridgeRequestFrame) -> Fut,
        Fut: Future<Output = BridgeResponseFrame>,
    {
        self.serve_bridge_requests_with_instance(browser_id, None, handler, stop)
            .await
    }

    async fn serve_bridge_requests_with_instance<H, Fut>(
        &self,
        browser_id: &str,
        host_instance_id: Option<String>,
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
        let controller_id = uuid::Uuid::now_v7().to_string();
        let attach = BridgeAttachFrame {
            version: 1,
            kind: BridgeAttachKind::BridgeAttach,
            controller_id: controller_id.clone(),
            host_instance_id,
        };
        tokio::time::timeout(Duration::from_millis(BRIDGE_STATE_FRESHNESS_MS), async {
            framing::write(&mut writer, &attach, MAX_CONTROL_BYTES).await?;
            let ack: BridgeAttachAck = framing::read(&mut reader, MAX_CONTROL_BYTES)
                .await?
                .ok_or(Error::Disconnected)?;
            if ack.controller_id != controller_id {
                return Err(Error::Protocol);
            }
            match ack.error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        })
        .await
        .map_err(|_| Error::Expired)??;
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

    /// Run a unified host bridge session binding both live state publication and
    /// interactive request handling to one shared `host_instance_id`, rejecting
    /// concurrent competing hosts with `Error::Busy` and cleanly draining both
    /// UDS streams on cancellation.
    pub async fn run_bridge_session<H, Fut>(
        &self,
        browser_id: &str,
        updates: &mut watch::Receiver<BridgeStateSnapshot>,
        handler: H,
        stop: &CancellationToken,
    ) -> Result<(), Error>
    where
        H: FnMut(BridgeRequestFrame) -> Fut,
        Fut: Future<Output = BridgeResponseFrame>,
    {
        let instance = uuid::Uuid::now_v7().to_string();
        let session_stop = stop.child_token();
        let mut state_fut = Box::pin(self.publish_bridge_state_with_instance(
            browser_id,
            &instance,
            updates,
            &session_stop,
        ));
        let mut ctrl_fut = Box::pin(self.serve_bridge_requests_with_instance(
            browser_id,
            Some(instance.clone()),
            handler,
            &session_stop,
        ));
        let (state_res, ctrl_res) = tokio::select! {
            res = &mut state_fut => {
                session_stop.cancel();
                let ctrl = ctrl_fut.await;
                (res, ctrl)
            }
            res = &mut ctrl_fut => {
                session_stop.cancel();
                let state = state_fut.await;
                (state, res)
            }
        };
        state_res.and(ctrl_res)
    }
}
