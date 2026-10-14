use std::time::Duration;

use tokio::{io::AsyncWriteExt, sync::watch};
use tokio_util::sync::CancellationToken;

use super::{
    Client, CredentialHostState, CredentialStatusSnapshot, Error, MAX_CONTROL_BYTES,
    STATUS_FRESHNESS_MS, STATUS_HEARTBEAT_MS, credential_status::StatusAck, framing, wire,
};

impl Client {
    /// Publish only current public facts. This connection never enters the operation
    /// slot. Its native ACK means pipe delivery, never credential or member success.
    /// Cancel and await; the final closed frame is flushed before this UDS closes.
    pub async fn publish_credential_status(
        &self,
        browser_id: &str,
        updates: &mut watch::Receiver<CredentialStatusSnapshot>,
        stop: &CancellationToken,
    ) -> Result<(), Error> {
        let expires = wire::now()?
            .checked_add(STATUS_FRESHNESS_MS)
            .ok_or(Error::Expired)?;
        let (mut reader, mut writer) = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            connected = self.connect(browser_id, expires) => connected?,
        };
        let instance = uuid::Uuid::new_v4().to_string();
        let mut sequence = 0_u64;
        let mut closing = false;
        loop {
            sequence = sequence.checked_add(1).ok_or(Error::Protocol)?;
            let snapshot = if closing || stop.is_cancelled() {
                closing = true;
                let mut closed = CredentialStatusSnapshot::cleared(CredentialHostState::Closed);
                closed.failure = updates.borrow().failure;
                closed
            } else {
                updates.borrow_and_update().clone()
            };
            let frame = snapshot.frame(browser_id, &instance, sequence, wire::now()?)?;
            // No business operation is cancelled or replayed here. A broken display
            // pipe expires; reconnect obtains a fresh complete projection only.
            tokio::time::timeout(Duration::from_millis(STATUS_FRESHNESS_MS), async {
                framing::write(&mut writer, &frame, MAX_CONTROL_BYTES).await?;
                let ack: StatusAck = framing::read(&mut reader, MAX_CONTROL_BYTES)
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
            if closing || snapshot.host_state == CredentialHostState::Closed {
                writer.shutdown().await.map_err(|_| Error::Disconnected)?;
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => closing = true,
                changed = updates.changed() => { if changed.is_err() { closing = true; } },
                _ = tokio::time::sleep(Duration::from_millis(STATUS_HEARTBEAT_MS)) => {},
            }
        }
    }
}
