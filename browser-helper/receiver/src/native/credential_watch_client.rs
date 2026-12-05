use std::time::Duration;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Client, CredentialWatchBinding, CredentialWatchSnapshot, Error, MAX_CONTROL_BYTES, framing,
    wire::{self, BrowserFrame, Outcome, Request},
};

impl Client {
    /// Observe one explicit profile's account/rule bindings without occupying
    /// its capture/credentials slot. `expires_at_ms` bounds setup (<=5 minutes);
    /// after setup the caller's cancellation token owns the subscription.
    ///
    /// The latest complete non-secret snapshot replaces the previous one. The
    /// caller compares per-binding generations, rereads with `credentials`,
    /// and owns account persistence/deduplication. No operation is replayed.
    /// Cancel and await this future before replacing bindings or closing the
    /// caller: completion waits for Chrome listener removal or transport EOF.
    pub async fn watch_credentials(
        &self,
        browser_id: &str,
        bindings: Vec<CredentialWatchBinding>,
        expires_at_ms: u64,
        updates: watch::Sender<Option<CredentialWatchSnapshot>>,
        stop: &CancellationToken,
    ) -> Result<(), Error> {
        updates.send_replace(None);
        let result = self
            .watch_credentials_inner(browser_id, bindings, expires_at_ms, &updates, stop)
            .await;
        updates.send_replace(None);
        result
    }

    async fn watch_credentials_inner(
        &self,
        browser_id: &str,
        bindings: Vec<CredentialWatchBinding>,
        expires_at_ms: u64,
        updates: &watch::Sender<Option<CredentialWatchSnapshot>>,
        stop: &CancellationToken,
    ) -> Result<(), Error> {
        let request = Request::WatchCredentials {
            version: 1,
            request_id: Uuid::now_v7().to_string(),
            bindings: bindings.clone(),
            expires_at_ms,
        };
        request.validate(wire::now()?)?;
        let (mut reader, mut writer) = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(Error::Cancelled),
            connected = self.connect(browser_id, expires_at_ms) => connected?,
        };
        let remaining = expires_at_ms
            .checked_sub(wire::now()?)
            .filter(|time| *time > 0)
            .ok_or(Error::Expired)?;
        tokio::time::timeout(
            Duration::from_millis(remaining),
            framing::write(&mut writer, &request, MAX_CONTROL_BYTES),
        )
        .await
        .map_err(|_| Error::Expired)??;
        let mut subscribed = false;
        let mut cancelled = None;
        let mut previous: Option<CredentialWatchSnapshot> = None;
        loop {
            // One pinned frame survives cancellation; never restart a partial
            // UDS read at the middle of a length prefix or JSON body.
            let incoming = framing::read::<_, BrowserFrame>(&mut reader, MAX_CONTROL_BYTES);
            tokio::pin!(incoming);
            let frame = tokio::select! {
                biased;
                _ = stop.cancelled(), if cancelled.is_none() => None,
                _ = updates.closed(), if cancelled.is_none() => None,
                _ = tokio::time::sleep(Duration::from_millis(expires_at_ms.saturating_sub(wire::now()?))),
                    if !subscribed && cancelled.is_none() => { cancelled = Some(Error::Expired); None },
                frame = &mut incoming => Some(frame),
            };
            let frame = match frame {
                Some(frame) => frame?,
                None => {
                    cancelled.get_or_insert(Error::Cancelled);
                    framing::write(&mut writer, &request.cancel(), MAX_CONTROL_BYTES).await?;
                    incoming.await?
                }
            }
            .ok_or(Error::Disconnected)?;
            match frame {
                BrowserFrame::Result(reply) => {
                    if reply.version != 1 || reply.request_id != request.id() {
                        return Err(Error::Protocol);
                    }
                    match reply.result {
                        Outcome::Watching if !subscribed => {
                            subscribed = true;
                            // If setup and cancellation crossed, keep draining
                            // to the separate terminal, not merely this ACK.
                        }
                        Outcome::Error { code } => return Err(cancelled.unwrap_or(code)),
                        _ => return Err(Error::Protocol),
                    }
                }
                BrowserFrame::Watch(frame) => {
                    if !subscribed || frame.version != 1 {
                        return Err(Error::Protocol);
                    }
                    frame
                        .snapshot
                        .validate(request.id(), &bindings, previous.as_ref())?;
                    if cancelled.is_none() {
                        updates.send_replace(Some(frame.snapshot.clone()));
                    }
                    previous = Some(frame.snapshot);
                }
                BrowserFrame::BridgeRequest(_) => return Err(Error::Protocol),
            }
        }
    }
}
