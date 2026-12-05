use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

use super::*;
use crate::native::{
    CredentialHostState, CredentialStatusFrame, CredentialStatusSnapshot, STATUS_FRESHNESS_MS,
    credential_status::StatusAck,
};

pub(super) async fn connection(
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
    browser_id: &str,
    commands: mpsc::Sender<Command>,
    first: CredentialStatusFrame,
) -> Result<(), Error> {
    let owner = Uuid::now_v7();
    let result = async {
        let mut next = Some(first);
        loop {
            let Some(frame) = next.take() else {
                return Ok(());
            };
            frame.validate(browser_id, wire::now()?)?;
            let mut ack = StatusAck {
                host_instance_id: frame.host_instance_id.clone(),
                sequence: frame.sequence,
                error: None,
            };
            let (reply, received) = oneshot::channel();
            commands
                .send(Command::Status {
                    owner,
                    frame,
                    reply,
                })
                .await
                .map_err(|_| Error::Disconnected)?;
            ack.error = received.await.map_err(|_| Error::Disconnected)?.err();
            framing::write(&mut writer, &ack, MAX_CONTROL_BYTES).await?;
            if let Some(error) = ack.error {
                return Err(error);
            }
            next = match tokio::time::timeout(
                Duration::from_millis(STATUS_FRESHNESS_MS),
                framing::read::<_, NativeMessage>(&mut reader, MAX_CONTROL_BYTES),
            )
            .await
            .map_err(|_| Error::Expired)??
            {
                Some(NativeMessage::Status(frame)) => Some(frame),
                None => None,
                Some(_) => return Err(Error::Protocol),
            };
        }
    }
    .await;
    let cleanup = commands
        .send(Command::StatusEnded { owner })
        .await
        .map_err(|_| Error::Disconnected);
    result.and(cleanup)
}

pub(super) struct Publication {
    browser_id: String,
    active: Option<(Uuid, CredentialStatusFrame)>,
}

impl Publication {
    pub fn new(browser_id: String) -> Self {
        Self {
            browser_id,
            active: None,
        }
    }

    pub fn initial(&self) -> Result<Outgoing, Error> {
        Ok(Outgoing {
            message: NativeMessage::Status(
                CredentialStatusSnapshot::cleared(CredentialHostState::Unavailable).frame(
                    &self.browser_id,
                    &Uuid::now_v7().to_string(),
                    1,
                    wire::now()?,
                )?,
            ),
            delivered: None,
            limit: MAX_CONTROL_BYTES,
        })
    }

    pub fn accept(
        &mut self,
        owner: Uuid,
        frame: CredentialStatusFrame,
        reply: oneshot::Sender<Result<(), Error>>,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        let checked = frame
            .validate(&self.browser_id, wire::now()?)
            .and_then(|()| {
                if let Some((current, previous)) = &self.active {
                    if *current != owner {
                        return Err(Error::Busy);
                    }
                    if previous.host_instance_id != frame.host_instance_id
                        || frame.sequence <= previous.sequence
                        || previous.host_state == CredentialHostState::Closed
                    {
                        return Err(Error::Protocol);
                    }
                } else if frame.sequence != 1 {
                    return Err(Error::Protocol);
                }
                Ok(())
            });
        if let Err(error) = checked {
            let _ = reply.send(Err(error));
            return Ok(());
        }
        self.active = Some((owner, frame.clone()));
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::Status(frame),
                delivered: Some(reply),
                limit: MAX_CONTROL_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }

    pub fn ended(&mut self, owner: Uuid, outgoing: &mpsc::Sender<Outgoing>) -> Result<(), Error> {
        if !self
            .active
            .as_ref()
            .is_some_and(|(current, _)| *current == owner)
        {
            return Ok(());
        }
        let (_, previous) = self.active.take().ok_or(Error::Protocol)?;
        if previous.host_state == CredentialHostState::Closed {
            return Ok(());
        }
        let frame = CredentialStatusSnapshot::cleared(CredentialHostState::Unavailable).frame(
            &self.browser_id,
            &previous.host_instance_id,
            previous.sequence.checked_add(1).ok_or(Error::Protocol)?,
            wire::now()?,
        )?;
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::Status(frame),
                delivered: None,
                limit: MAX_CONTROL_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }
}
