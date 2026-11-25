//! A profile owns one listener and serial fresh captures through the existing CAS.

use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use trove_browser_contract::{
    CredentialRefreshOutcome as Outcome, CredentialRefreshReceipt, MAX_LIFETIME_MS,
    rules::Collector, unix_ms,
};
use trove_browser_helper::native::{
    self, CredentialWatchReason, CredentialWatchSnapshot, CredentialWatchState,
};

use super::{
    AutomaticBindingStatus, AutomaticCollection as Collection, AutomaticError, AutomaticSnapshot,
    NativeError, Prepared, ProfileSpec, Result, blocked, prepare, read_when_available,
};
use crate::{
    Management,
    browser_credentials::{
        Error, confirmed_revision, now, outcome, refresh_request, target_from_binding,
    },
};

const FIRST_RETRY: Duration = Duration::from_millis(250);
const MAX_RETRY: Duration = Duration::from_secs(30);

pub(super) struct Profile {
    pub management: Arc<Management>,
    pub directory: PathBuf,
    pub spec: ProfileSpec,
    pub stop: CancellationToken,
    pub state: watch::Sender<AutomaticSnapshot>,
}

impl Profile {
    pub async fn run(self) -> Result<()> {
        let mut delay = FIRST_RETRY;
        while !self.stop.is_cancelled() {
            // Reopen with the current rule and configuration, never an old payload.
            // A changed plan returns to the supervisor, which cancels/joins before binding.
            if !self.current().await? {
                return Ok(());
            }
            self.each(Collection::Starting);
            let started = tokio::time::Instant::now();
            let code = self.connection().await?;
            if self.stop.is_cancelled() {
                return match code {
                    NativeError::Cancelled | NativeError::Disconnected => Ok(()),
                    error => Err(error.into()),
                };
            }
            if !matches!(
                code,
                NativeError::Disconnected | NativeError::Busy | NativeError::Expired
            ) {
                self.each(native_state(code));
                if matches!(code, NativeError::Protocol) {
                    return Err(code.into());
                }
                // Permission, page and invalid-binding failures need explicit local action.
                self.stop.cancelled().await;
                return Ok(());
            }
            if started.elapsed() >= MAX_RETRY {
                delay = FIRST_RETRY;
            }
            self.each(Collection::RetryWaiting {
                code,
                delay_ms: delay.as_millis() as u64,
            });
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Ok(()),
                _ = tokio::time::sleep(delay) => {},
            }
            delay = (delay * 2).min(MAX_RETRY);
        }
        Ok(())
    }

    async fn current(&self) -> Result<bool> {
        Ok(read_when_available(&self.stop, || self.read_current())
            .await?
            .unwrap_or(false))
    }

    async fn read_current(&self) -> crate::Result<bool> {
        let records = self.management.store.list_browser_watch_bindings().await?;
        let browser_id = &self.spec.0[0].record.binding.browser_id;
        let mut current = Vec::new();
        for record in records
            .into_iter()
            .filter(|record| &record.binding.browser_id == browser_id)
        {
            let credential = self
                .management
                .store
                .credential_state(&record.binding.account_id)
                .await?;
            if let (Some(prepared), _) = prepare(&self.management, &record, &credential).await? {
                current.push(prepared);
            }
        }
        Ok(current == self.spec.0)
    }

    async fn connection(&self) -> Result<NativeError> {
        let first = &self.spec.0[0].record.binding;
        let browser = native::Client::new(native::Config {
            directory: self.directory.clone(),
            extension_origin: first.extension_origin.clone(),
        })?;
        let browser_id = first.browser_id.clone();
        let bindings = self
            .spec
            .0
            .iter()
            .map(|prepared| prepared.watch.clone())
            .collect();
        let expires = unix_ms()
            .map_err(crate::Error::from)?
            .checked_add(MAX_LIFETIME_MS)
            .ok_or(crate::Error::Schema)?;
        let connection_stop = self.stop.child_token();
        let watcher_stop = connection_stop.clone();
        let capture_stop = connection_stop.child_token();
        let ended_capture = capture_stop.clone();
        let (updates, mut changes) = watch::channel(None);
        let mut watcher = tokio::spawn(async move {
            let result = browser
                .watch_credentials(&browser_id, bindings, expires, updates, &watcher_stop)
                .await;
            // A dead observer cannot authorize writes from an in-flight browser read.
            ended_capture.cancel();
            result
        });
        let mut seen = BTreeMap::<String, (String, u64)>::new();
        let mut cursor = 0;
        let mut terminal = None;
        let result: Result<()> = async {
            loop {
                if self.stop.is_cancelled() {
                    break;
                }
                let snapshot: Option<CredentialWatchSnapshot> = changes.borrow_and_update().clone();
                if !capture_stop.is_cancelled()
                    && let Some(snapshot) = snapshot
                {
                    let next = (0..self.spec.0.len())
                        .map(|offset| (cursor + offset) % self.spec.0.len())
                        .find(|index| {
                            let change = &snapshot.bindings[*index];
                            seen.get(&change.binding_id)
                                != Some(&(snapshot.request_id.clone(), change.generation))
                        });
                    if let Some(index) = next {
                        cursor = (index + 1) % self.spec.0.len();
                        let prepared = &self.spec.0[index];
                        let change = &snapshot.bindings[index];
                        seen.insert(
                            change.binding_id.clone(),
                            (snapshot.request_id.clone(), change.generation),
                        );
                        self.modify(prepared, |status| {
                            status.observation = Some(super::WatchObservation {
                                state: change.state,
                                reason: change.reason,
                                received_at: std::time::Instant::now(),
                            });
                        });
                        match change.state {
                            CredentialWatchState::Dirty => {
                                if !self.unconfirmed(prepared) {
                                    if matches!(
                                        prepared.watch.collection.collector,
                                        Collector::RequestHeadersV1(_)
                                            | Collector::TokenIdentityV1(_)
                                            | Collector::SessionCaptureV1(_)
                                    ) && change.reason != CredentialWatchReason::RequestObserved
                                    {
                                        // These collectors consume completed requests retained by
                                        // the watch. Initial/page/cookie events have none to read;
                                        // collecting could block the profile or discard pending work.
                                        self.update(prepared, Collection::Observing);
                                    } else {
                                        self.collect(prepared, &capture_stop).await?;
                                    }
                                }
                            }
                            CredentialWatchState::PermissionRequired => {
                                self.update(prepared, Collection::PermissionRequired)
                            }
                            CredentialWatchState::PageChanged => {
                                self.update(prepared, Collection::PageChanged)
                            }
                            CredentialWatchState::PageNotFound => {
                                self.update(prepared, Collection::PageNotFound)
                            }
                        }
                        continue;
                    }
                }
                tokio::select! {
                    biased;
                    _ = self.stop.cancelled() => break,
                    result = &mut watcher => { terminal = Some(result); break; },
                    changed = changes.changed() => { if changed.is_err() { break; } },
                }
            }
            Ok(())
        }
        .await;
        // Never abort the native task. Close accounts for actual listener removal/EOF.
        connection_stop.cancel();
        let terminal = match terminal {
            Some(result) => result,
            None => watcher.await,
        };
        let cleanup = terminal
            .map_err(|error| AutomaticError::Task(Arc::new(error)))
            .map(|result| result.err().unwrap_or(NativeError::Protocol));
        match (result, cleanup) {
            (Ok(()), result) => result,
            (Err(error), Ok(NativeError::Cancelled | NativeError::Disconnected)) => Err(error),
            (Err(error), Ok(cleanup)) => {
                AutomaticError::combine(Err(error), Err(cleanup.into())).map(|()| cleanup)
            }
            (Err(error), Err(cleanup)) => {
                AutomaticError::combine(Err(error), Err(cleanup)).map(|()| NativeError::Protocol)
            }
        }
    }

    async fn collect(&self, prepared: &Prepared, stop: &CancellationToken) -> Result<()> {
        if stop.is_cancelled() {
            return Ok(());
        }
        if !self.current().await? {
            // The Owner wake will retire this subscription. Do not use its stale dirty bit.
            return Ok(());
        }
        self.update(prepared, Collection::Collecting);
        let binding = &prepared.record.binding;
        let result = self.refresh(prepared, stop).await;
        match result {
            Ok(receipt) => {
                let collection = match &receipt.outcome {
                    Outcome::Updated { .. } => Collection::Saved,
                    Outcome::Rejected { code } => Collection::Rejected { code: *code },
                    Outcome::Unconfirmed { code } => Collection::Unconfirmed { code: *code },
                    Outcome::Cancelled => Collection::Observing,
                    _ => return Err(NativeError::Protocol.into()),
                };
                self.modify(prepared, |status| {
                    status.receipt = Some(receipt);
                    status.collection = collection;
                });
            }
            Err(Error::Native(code)) => self.update(prepared, native_state(code)),
            // Prepare/collection failures have not dispatched a credential write.
            Err(error) => self.update(prepared, Collection::Rejected { code: error.code() }),
        }
        let Some(credential) = read_when_available(&self.stop, || {
            self.management.store.credential_state(&binding.account_id)
        })
        .await?
        else {
            return Ok(());
        };
        self.modify(prepared, |status| {
            if let Some(blocked) = blocked(&credential) {
                status.collection = blocked;
            }
            status.credential = Some(credential);
        });
        Ok(())
    }

    async fn refresh(
        &self,
        prepared: &Prepared,
        stop: &CancellationToken,
    ) -> super::super::Result<CredentialRefreshReceipt> {
        if stop.is_cancelled() {
            return Err(Error::Native(NativeError::Cancelled));
        }
        let binding = &prepared.record.binding;
        let target = target_from_binding(
            self.management
                .prepare_browser_credential(&binding.account_id)
                .await
                .map_err(management_error)?,
            &binding.account_id,
            MAX_LIFETIME_MS,
        )?;
        if target.rule_ref != prepared.watch.rule_ref
            || target.collection != prepared.watch.collection
        {
            return Err(Error::Invalid("browser watch rule changed"));
        }
        let request_id = uuid::Uuid::now_v7().to_string();
        let browser = native::Client::new(native::Config {
            directory: self.directory.clone(),
            extension_origin: binding.extension_origin.clone(),
        })
        .map_err(Error::Native)?;
        let refresh = browser
            .credentials(
                &request_id,
                &binding.page_url,
                target.expires_at_ms,
                target.clone(),
                &native::Selection {
                    browser_id: binding.browser_id.clone(),
                    tab_id: binding.tab_id,
                },
                stop,
            )
            .await
            .map_err(Error::Native)?;
        let outcome = if stop.is_cancelled() {
            Outcome::Cancelled
        } else if now()? >= target.expires_at_ms {
            Outcome::Rejected {
                code: trove_browser_contract::CredentialRefreshCode::DeadlineExceeded,
            }
        } else {
            // Same-instance calls use the original Management operation. Never put an
            // accepted SQL write in a cancellation select or impose a second timeout.
            let written = async {
                let request = refresh_request(&target, refresh)?;
                self.update(prepared, Collection::Writing);
                let status = self
                    .management
                    .refresh_browser_credential(request)
                    .await
                    .map_err(management_error)?;
                confirmed_revision(&target, status)
            }
            .await;
            match written {
                Ok(revision) => Outcome::Updated {
                    credential_revision: revision.to_string(),
                },
                Err(error) => outcome(&error),
            }
        };
        Ok(CredentialRefreshReceipt {
            version: 1,
            request_id,
            session_id: target.session_id,
            expires_at_ms: target.expires_at_ms,
            outcome,
        })
    }

    fn unconfirmed(&self, prepared: &Prepared) -> bool {
        self.state
            .borrow()
            .bindings
            .iter()
            .find(|status| status.binding == prepared.record)
            .is_none_or(is_unconfirmed)
    }

    fn modify(&self, prepared: &Prepared, apply: impl FnOnce(&mut AutomaticBindingStatus)) {
        self.state.send_modify(|state| {
            if let Some(status) = state
                .bindings
                .iter_mut()
                .find(|status| status.binding == prepared.record)
            {
                apply(status);
            }
        });
    }

    fn update(&self, prepared: &Prepared, collection: Collection) {
        self.modify(prepared, |status| {
            if !is_unconfirmed(status) {
                status.collection = status
                    .credential
                    .as_ref()
                    .and_then(blocked)
                    .unwrap_or(collection);
            }
        });
    }

    fn each(&self, collection: Collection) {
        for prepared in &self.spec.0 {
            if matches!(collection, Collection::Starting) {
                self.modify(prepared, |status| status.observation = None);
            }
            self.update(prepared, collection.clone());
        }
    }
}

fn is_unconfirmed(status: &AutomaticBindingStatus) -> bool {
    status
        .receipt
        .as_ref()
        .is_some_and(|receipt| matches!(receipt.outcome, Outcome::Unconfirmed { .. }))
}

fn native_state(code: NativeError) -> Collection {
    match code {
        NativeError::PermissionRequired => Collection::PermissionRequired,
        NativeError::PageChanged => Collection::PageChanged,
        NativeError::PageNotFound => Collection::PageNotFound,
        NativeError::Cancelled => Collection::Observing,
        code => Collection::Rejected {
            code: Error::Native(code).code(),
        },
    }
}

fn management_error(error: crate::Error) -> Error {
    Error::Rpc(Arc::new(connectrpc::ConnectError::new(
        error.code(),
        "automatic browser management request failed",
    )))
}
