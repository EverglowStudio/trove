//! A host may only release a remote write after it has durably stored the
//! exact command. An attempt token cannot be reused for a later retry.
use super::{
    ExportedSaveAsLedgerWire, PendingSaveAsCommand, PendingSaveAsKey, SaveAsLedgerStore, UiError,
    UiErrorCode, UiFfiError,
};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiSaveAsCheckpoint {
    pub token: String,
    pub command_id: String,
    pub library_identity: String,
}

struct Waiting {
    checkpoint: UiSaveAsCheckpoint,
    key: PendingSaveAsKey,
    command: PendingSaveAsCommand,
    result: oneshot::Sender<bool>,
}

#[derive(Clone, Default)]
pub(super) struct Checkpoints(Arc<Mutex<Option<Waiting>>>);

pub(super) struct Permit {
    token: String,
    command_id: String,
    owner: Checkpoints,
    ledger: SaveAsLedgerStore,
    result: oneshot::Receiver<bool>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut slot = self.owner.0.lock().unwrap();
        if slot
            .as_ref()
            .is_some_and(|w| w.checkpoint.token == self.token)
        {
            let previous = slot.take();
            drop(slot);
            drop(previous);
        }
        self.ledger.release(&self.command_id);
    }
}

impl Permit {
    pub async fn persisted(&mut self) -> bool {
        (&mut self.result).await.unwrap_or(false)
    }
}

impl Checkpoints {
    pub fn begin(
        &self,
        ledger: &SaveAsLedgerStore,
        identity: &str,
        key: PendingSaveAsKey,
        command: PendingSaveAsCommand,
    ) -> Result<Permit, UiError> {
        let mut slot = self.0.lock().unwrap();
        if slot.is_some() {
            return Err(UiError::new(
                UiErrorCode::Unavailable,
                "checkpoint already pending",
            ));
        }
        ledger.record_in_flight(key.clone(), command.clone())?;
        let token = uuid::Uuid::now_v7().to_string();
        let command_id = command.command_id.clone();
        let (sender, result) = oneshot::channel();
        *slot = Some(Waiting {
            checkpoint: UiSaveAsCheckpoint {
                token: token.clone(),
                command_id: command_id.clone(),
                library_identity: identity.to_owned(),
            },
            key,
            command,
            result: sender,
        });
        Ok(Permit {
            token,
            command_id,
            owner: self.clone(),
            ledger: ledger.clone(),
            result,
        })
    }

    pub fn current(&self) -> Option<UiSaveAsCheckpoint> {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .map(|w| w.checkpoint.clone())
    }

    pub fn confirm(&self, token: &str, committed: Option<&str>) -> Result<bool, UiFfiError> {
        let wire = committed
            .map(serde_json::from_str::<ExportedSaveAsLedgerWire>)
            .transpose()
            .map_err(|_| UiFfiError::invalid_input("invalid save-as checkpoint"))?;
        let waiting = {
            let mut slot = self.0.lock().unwrap();
            let Some(waiting) = slot.as_ref().filter(|w| w.checkpoint.token == token) else {
                return Ok(false);
            };
            if let Some(wire) = &wire {
                let mut matches = wire
                    .entries
                    .iter()
                    .filter(|r| r.command.command_id == waiting.command.command_id);
                if wire.version != 1
                    || wire.library_identity != waiting.checkpoint.library_identity
                    || wire.workspace_id != waiting.key.workspace_id
                    || !matches
                        .next()
                        .is_some_and(|r| r.key == waiting.key && r.command == waiting.command)
                    || matches.next().is_some()
                {
                    return Err(UiFfiError::invalid_input(
                        "save-as checkpoint does not match the prepared command",
                    ));
                }
            }
            slot.take().unwrap()
        };
        Ok(waiting.result.send(wire.is_some()).is_ok())
    }
}
