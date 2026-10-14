//! A bounded display projection and its connection, owned by the existing session.
use std::{path::Path, time::Duration};

use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::CredentialRefreshCode;
use trove_browser_helper::native::{self, CredentialStatusSnapshot};
use weft_storage::account_private::{PrivatePhase, PrivateSyncStatus, private_progress_in};

use super::{AutomaticBindingStatus, AutomaticCollection, AutomaticFailure, Result};
use crate::{Management, ManagementStore, account_private, api, store};

pub(super) struct Publisher {
    pub origin: String,
    stop: CancellationToken,
    updates: watch::Sender<CredentialStatusSnapshot>,
    pub task: JoinHandle<Result<()>>,
}

impl Publisher {
    pub fn start(
        directory: &Path,
        browser_id: String,
        origin: String,
        initial: CredentialStatusSnapshot,
    ) -> Result<Self> {
        let client = native::Client::new(native::Config {
            directory: directory.to_owned(),
            extension_origin: origin.clone(),
        })?;
        let stop = CancellationToken::new();
        let (updates, receiver) = watch::channel(initial);
        let task = tokio::spawn(run(client, browser_id, receiver, stop.clone()));
        Ok(Self {
            origin,
            stop,
            updates,
            task,
        })
    }

    pub fn replace(&self, latest: CredentialStatusSnapshot) {
        self.updates.send_if_modified(|previous| {
            if *previous == latest {
                false
            } else {
                *previous = latest;
                true
            }
        });
    }

    pub fn close(&self, failure: Option<CredentialRefreshCode>) {
        let mut closed = CredentialStatusSnapshot::cleared(native::CredentialHostState::Closed);
        closed.failure = failure;
        self.updates.send_replace(closed);
        self.stop.cancel();
    }
}

async fn run(
    client: native::Client,
    browser_id: String,
    mut updates: watch::Receiver<CredentialStatusSnapshot>,
    stop: CancellationToken,
) -> Result<()> {
    let mut delay = Duration::from_millis(250);
    while !stop.is_cancelled() {
        let started = tokio::time::Instant::now();
        let result = client
            .publish_credential_status(&browser_id, &mut updates, &stop)
            .await;
        if stop.is_cancelled() {
            return match result {
                // EOF is a definite display disconnect, with no business write to replay.
                Ok(()) | Err(native::Error::Disconnected | native::Error::Busy) => Ok(()),
                Err(error) => Err(error.into()),
            };
        }
        match result {
            Ok(()) => return Ok(()),
            Err(
                native::Error::Disconnected
                | native::Error::Busy
                | native::Error::Expired
                | native::Error::ResourceExhausted,
            ) => {}
            Err(error) => return Err(error.into()),
        }
        if started.elapsed() >= Duration::from_secs(30) {
            delay = Duration::from_millis(250);
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            _ = tokio::time::sleep(delay) => {},
        }
        delay = (delay * 2).min(Duration::from_secs(30));
    }
    Ok(())
}

pub(super) fn failure(value: &AutomaticFailure) -> CredentialRefreshCode {
    match value {
        AutomaticFailure::Management { code } | AutomaticFailure::Owner { code } => *code,
        AutomaticFailure::Native { code } => super::super::Error::Native(*code).code(),
        AutomaticFailure::Task => CredentialRefreshCode::Internal,
    }
}

/// Read metadata and ACK progress under the same original Store transaction,
/// without fetching credential payloads. Cursors, digests and remote identity
/// stay inside Rust; only the listed display fields leave this boundary.
pub(super) async fn binding(
    management: &Management,
    observed: &AutomaticBindingStatus,
) -> crate::Result<native::CredentialBindingStatus> {
    let config = &observed.binding.binding;
    let tx = management.store.begin().await?;
    let result = async {
        ManagementStore::lock(&tx).await?;
        let record = store::read(&tx, "account", &config.account_id).await?;
        let Some(api::record::Value::Account(account)) = record.value else {
            return Err(crate::Error::Schema);
        };
        let metadata = management
            .store
            .private_metadata_in(&tx, &config.account_id)
            .await?;
        let progress = private_progress_in(&tx, &account_private::key(&config.account_id)).await?;
        let credential = account_private::status(&metadata, &progress);
        let phase = match metadata.phase {
            PrivatePhase::Missing => native::CredentialPhase::Missing,
            PrivatePhase::Ready => native::CredentialPhase::Ready,
            PrivatePhase::Conflict => native::CredentialPhase::Conflict,
            PrivatePhase::Deleted => native::CredentialPhase::Deleted,
            PrivatePhase::Bootstrapping => native::CredentialPhase::Bootstrapping,
        };
        let sync = credential
            .sync
            .as_option()
            .ok_or(crate::Error::Schema)?
            .state;
        let sync = if sync == api::CredentialSyncState::LocalOnly {
            native::CredentialSyncState::LocalOnly
        } else if sync == api::CredentialSyncState::Pending {
            native::CredentialSyncState::Pending
        } else if sync == api::CredentialSyncState::Synchronized {
            native::CredentialSyncState::Synchronized
        } else if sync == api::CredentialSyncState::Bootstrapping {
            native::CredentialSyncState::Bootstrapping
        } else if sync == api::CredentialSyncState::PermissionDenied {
            native::CredentialSyncState::PermissionDenied
        } else {
            return Err(crate::Error::Schema);
        };
        let (collection, collection_error) = collection(&observed.collection);
        Ok(native::CredentialBindingStatus {
            binding_id: config.binding_id.clone(),
            binding_revision: observed.binding.revision.to_string(),
            account_id: config.account_id.clone(),
            account_revision: record.revision.to_string(),
            provider: account.provider,
            label: account.label,
            enabled: config.enabled,
            tab_id: config.tab_id,
            collection,
            collection_error,
            saved: credential.present,
            credential_revision: metadata.revision.to_string(),
            phase,
            sync,
            members: progress
                .into_iter()
                .map(|member| native::CredentialMemberStatus {
                    peer_id: member.peer_id,
                    current_phase: phase,
                    delivery: match member.status {
                        PrivateSyncStatus::Synced => native::CredentialDelivery::Confirmed,
                        PrivateSyncStatus::PermissionDenied => native::CredentialDelivery::Denied,
                        PrivateSyncStatus::Bootstrapping => {
                            native::CredentialDelivery::Bootstrapping
                        }
                        PrivateSyncStatus::Pending | PrivateSyncStatus::LocalOnly => {
                            native::CredentialDelivery::Pending
                        }
                    },
                    confirmed_revision: (member.status == PrivateSyncStatus::Synced)
                        .then(|| metadata.revision.to_string()),
                })
                .collect(),
            site_authentication: native::CredentialAuthentication::Unverified,
        })
    }
    .await;
    store::finish(tx, result).await
}

fn collection(
    value: &AutomaticCollection,
) -> (
    native::CredentialCollectionState,
    Option<CredentialRefreshCode>,
) {
    use native::CredentialCollectionState as State;
    match value {
        AutomaticCollection::Disabled => (State::Disabled, None),
        AutomaticCollection::Starting => (State::Starting, None),
        AutomaticCollection::Observing => (State::Observing, None),
        AutomaticCollection::Collecting => (State::Collecting, None),
        AutomaticCollection::Writing => (State::Writing, None),
        AutomaticCollection::Saved => (State::Saved, None),
        AutomaticCollection::Conflict => (State::Conflict, None),
        AutomaticCollection::Deleted => (State::Deleted, None),
        AutomaticCollection::Bootstrapping => (State::Bootstrapping, None),
        AutomaticCollection::PermissionRequired => (State::PermissionRequired, None),
        AutomaticCollection::PageChanged => (State::PageChanged, None),
        AutomaticCollection::PageNotFound => (State::PageNotFound, None),
        AutomaticCollection::Unavailable { code } => (State::Unavailable, Some(*code)),
        AutomaticCollection::Rejected { code } => (State::Rejected, Some(*code)),
        AutomaticCollection::Unconfirmed { code } => (State::Unconfirmed, Some(*code)),
        AutomaticCollection::RetryWaiting { code, .. } => (
            State::RetryWaiting,
            Some(super::super::Error::Native(*code).code()),
        ),
        AutomaticCollection::Closed => (State::Closed, None),
    }
}
