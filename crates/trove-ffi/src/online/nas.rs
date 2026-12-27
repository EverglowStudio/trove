//! An explicit, short-lived management session for an already paired library.
//! Only the server can resolve a ticket to an approved local feed and transfer.

use super::{LibraryError, TroveLibrary, TroveMediaBrowser, catalog_task};
use crate::library::authorized::LivePairingAuth;
use rust_runtime::BoxStream;
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};
use trove_management::api::{self, ManagementServiceClient};
use weft_core::{CancellationToken, transport::Transport};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Enum))]
pub enum NasImportPhase {
    Available,
    Pending,
    Published,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct NasImportEpisode {
    pub title: String,
    pub season: u32,
    pub number: u32,
    pub edition: String,
    pub phase: NasImportPhase,
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct NasImportPage {
    pub revision: u64,
    pub episodes: Vec<NasImportEpisode>,
}

struct Choice {
    subscription: String,
    ticket: String,
    episode: NasImportEpisode,
}

impl TryFrom<api::MediaImport> for Choice {
    type Error = LibraryError;

    fn try_from(row: api::MediaImport) -> Result<Self, Self::Error> {
        let phase = match row.state.as_str() {
            "available" => NasImportPhase::Available,
            "pending" => NasImportPhase::Pending,
            "published" => NasImportPhase::Published,
            "failed" => NasImportPhase::Failed,
            _ => return Err(LibraryError::Integrity),
        };
        let edition = row.edition.as_str();
        let version = edition.strip_prefix('v').is_some_and(|v| {
            !v.starts_with('0')
                && v.bytes().all(|b| b.is_ascii_digit())
                && matches!(v.parse::<u8>(), Ok(2..=99))
        });
        if !(1..=999).contains(&row.season)
            || !(1..=99_999).contains(&row.number)
            || (edition != "original" && !version)
            || [&row.subscription, &row.ticket, &row.title]
                .into_iter()
                .any(|s| s.trim().is_empty() || s.len() > 1024 || s.chars().any(char::is_control))
        {
            return Err(LibraryError::Integrity);
        }
        Ok(Self {
            subscription: row.subscription,
            ticket: row.ticket,
            episode: NasImportEpisode {
                title: row.title,
                season: row.season,
                number: row.number,
                edition: row.edition,
                phase,
            },
        })
    }
}

#[derive(Default)]
struct Page {
    revision: u64,
    choices: Vec<Choice>,
}

impl Page {
    fn replace(&mut self, values: Vec<api::MediaImport>) -> Result<(), LibraryError> {
        if values.len() > 256 {
            return Err(LibraryError::Integrity);
        }
        let choices = values
            .into_iter()
            .map(Choice::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let mut seen = BTreeSet::new();
        let mut targets = BTreeSet::new();
        if choices.iter().any(|row| {
            !seen.insert((&row.subscription, &row.ticket))
                || !targets.insert((
                    &row.subscription,
                    row.episode.season,
                    row.episode.number,
                    &row.episode.edition,
                ))
        }) {
            return Err(LibraryError::Integrity);
        }
        self.choices = choices;
        Ok(())
    }

    fn reserve(&mut self, revision: u64, index: u32) -> Result<&Choice, LibraryError> {
        if self.revision != revision {
            return Err(LibraryError::VersionChanged);
        }
        let row = self
            .choices
            .get(index as usize)
            .ok_or(LibraryError::InvalidInput)?;
        if row.episode.phase != NasImportPhase::Available {
            return Err(LibraryError::NotReady);
        }
        // Invalidate the UI revision before dispatch. An interrupted write
        // requires a read of the NAS receipt, never an automatic resubmission.
        self.revision = self.revision.checked_add(1).ok_or(LibraryError::Busy)?;
        Ok(row)
    }

    fn record(&mut self, index: usize, value: api::MediaImport) -> Result<(), LibraryError> {
        let expected = &mut self.choices[index];
        let result = Choice::try_from(value)?;
        if result.ticket != expected.ticket
            || result.subscription != expected.subscription
            || result.episode.title != expected.episode.title
            || result.episode.season != expected.episode.season
            || result.episode.number != expected.episode.number
            || result.episode.edition != expected.episode.edition
            || result.episode.phase == NasImportPhase::Available
        {
            return Err(LibraryError::Integrity);
        }
        *expected = result;
        Ok(())
    }
}

struct Access {
    client: ManagementServiceClient<Transport>,
    page: Page,
}

// Register before resolving the pairing so a revoke/regrant cannot revive
// an opening panel. The management client is released on either close path.
#[derive(Default)]
pub(crate) struct NasImportSession {
    access: Arc<Mutex<Option<Access>>>,
    stop: CancellationToken,
}

impl NasImportSession {
    pub(crate) fn is_closed(&self) -> bool {
        // A regrant must not replace the weak registration while an old
        // opening still owns the token or its unpublished client.
        self.stop.is_cancelled() && self.access.try_lock().is_ok()
    }

    pub(crate) fn revoke(&self) {
        self.stop.cancel();
    }

    pub(crate) async fn close(&self) {
        self.revoke();
        self.access.lock().await.take();
    }
}

// Drop the token before unlocking, even if the catalog task never starts.
struct Opening {
    management_token: String,
    access: OwnedMutexGuard<Option<Access>>,
    session: Arc<NasImportSession>,
}

impl Opening {
    fn new(management_token: String) -> Self {
        let session = Arc::new(NasImportSession::default());
        Self {
            management_token,
            access: session
                .access
                .clone()
                .try_lock_owned()
                .expect("a new import session has no other owners"),
            session,
        }
    }
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveNasImports {
    library: Arc<TroveLibrary>,
    pairing: Arc<LivePairingAuth>,
    session: Arc<NasImportSession>,
    tx: watch::Sender<NasImportPage>,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    /// A Library pairing alone never confers NAS administration rights.
    pub async fn paired_imports(
        &self,
        pairing_id: String,
        management_token: String,
    ) -> Result<Arc<TroveNasImports>, LibraryError> {
        let opening = Opening::new(management_token);
        {
            let mut state = self.lock();
            if state.closed {
                return Err(LibraryError::Closed);
            }
            self.management
                .upgrade()
                .ok_or(LibraryError::PermissionDenied)?
                .register_imports(&opening.session)?;
            state.imports = Arc::downgrade(&opening.session);
        }
        let library = self.library.clone();
        catalog_task(move || opening.connect(library, pairing_id)).await
    }
}

impl Opening {
    async fn connect(
        mut self,
        library: Arc<TroveLibrary>,
        pairing_id: String,
    ) -> Result<Arc<TroveNasImports>, LibraryError> {
        let closing = library.media_stop();
        let (peer, pairing) = tokio::select! {
            biased;
            _ = self.session.stop.cancelled() => return Err(LibraryError::Closed),
            _ = closing.cancelled() => return Err(LibraryError::Closed),
            result = library.paired_control(&pairing_id) => result?,
        };
        let client =
            trove_host::browser_capture::paired_management_client(&peer, &self.management_token);
        drop(self.management_token);
        peer.close().await;
        if self.session.stop.is_cancelled() || closing.is_cancelled() {
            return Err(LibraryError::Closed);
        }
        *self.access = Some(Access {
            client: client.map_err(|_| LibraryError::InvalidInput)?,
            page: Page::default(),
        });
        drop(self.access);
        let service = Arc::new(TroveNasImports {
            session: self.session,
            library,
            pairing: Arc::new(pairing),
            tx: watch::channel(NasImportPage::default()).0,
        });
        service.exchange(None).await?;
        Ok(service)
    }
}

impl TroveNasImports {
    async fn exchange(&self, selection: Option<(u64, u32)>) -> Result<(), LibraryError> {
        let mut guard = self
            .session
            .access
            .try_lock()
            .map_err(|_| LibraryError::Busy)?;
        let access = guard.as_mut().ok_or(LibraryError::Closed)?;
        let closing = self.library.media_stop();
        let result = tokio::select! {
            biased;
            _ = closing.cancelled() => Err(LibraryError::Closed),
            _ = self.session.stop.cancelled() => Err(LibraryError::Closed),
            result = tokio::time::timeout(Duration::from_secs(15), self.send(access, selection)) => {
                result.unwrap_or(Err(LibraryError::Unavailable))
            }
        };
        if matches!(
            result,
            Err(LibraryError::Closed | LibraryError::PermissionDenied)
        ) {
            self.session.revoke();
            guard.take();
        }
        result
    }

    async fn send(
        &self,
        access: &mut Access,
        selection: Option<(u64, u32)>,
    ) -> Result<(), LibraryError> {
        let workspace_id = self.library.workspace_id().to_string();
        self.pairing.verify_active_timed().await?;
        if self.session.stop.is_cancelled() {
            return Err(LibraryError::Closed);
        }
        let page = &mut access.page;
        if let Some((revision, index)) = selection {
            let row = page.reserve(revision, index)?;
            let request = api::RequestMediaImportRequest {
                workspace_id,
                subscription: row.subscription.clone(),
                ticket: row.ticket.clone(),
                ..Default::default()
            };
            let receipt = access
                .client
                .request_media_import(request)
                .await?
                .into_owned();
            page.record(index as usize, receipt)?;
        } else {
            let query = api::ListMediaImportsRequest {
                workspace_id,
                ..Default::default()
            };
            let list = access.client.list_media_imports(query).await?.into_owned();
            page.replace(list.candidates)?;
        }
        self.pairing.verify_active_timed().await?;
        if self.session.stop.is_cancelled() {
            return Err(LibraryError::Closed);
        }
        page.revision = page.revision.checked_add(1).ok_or(LibraryError::Busy)?;
        self.tx.send_replace(NasImportPage {
            revision: page.revision,
            episodes: page.choices.iter().map(|v| v.episode.clone()).collect(),
        });
        Ok(())
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveNasImports {
    pub fn states(&self) -> BoxStream<'static, Result<NasImportPage, LibraryError>> {
        let mut rx = self.tx.subscribe();
        rx.mark_changed();
        let stop = self.session.stop.clone();
        let closing = self.library.media_stop();
        let pairing = self.pairing.clone();
        Box::pin(futures::stream::unfold(
            (rx, stop, closing, pairing),
            |(mut rx, stop, closing, pairing)| async move {
                let result = tokio::select! {
                    biased;
                    _ = closing.cancelled() => return None,
                    _ = stop.cancelled() => return None,
                    result = async {
                        rx.changed().await.ok()?;
                        let value = rx.borrow_and_update().clone();
                        Some(pairing.verify_active_timed().await.map(|_| value))
                    } => result?,
                };
                if result.is_err() {
                    stop.cancel();
                }
                Some((result, (rx, stop, closing, pairing)))
            },
        ))
    }

    pub async fn reload(self: Arc<Self>) -> Result<(), LibraryError> {
        catalog_task(move || async move { self.exchange(None).await }).await
    }

    pub async fn request(self: Arc<Self>, revision: u64, index: u32) -> Result<(), LibraryError> {
        catalog_task(move || async move { self.exchange(Some((revision, index))).await }).await
    }

    pub async fn close(&self) {
        self.session.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nas_ticket_rejects_a_different_edition_and_duplicate_rows() {
        let row = |ticket: &str, edition: &str| api::MediaImport {
            subscription: "subscription".into(),
            ticket: ticket.into(),
            edition: edition.into(),
            season: 1,
            number: 2,
            title: "Series".into(),
            state: "available".into(),
            ..Default::default()
        };
        let mut page = Page::default();
        for malformed in ["", "V2", "v01", "v1", "v02", "v100", "v+2"] {
            assert!(page.replace(vec![row("t", malformed)]).is_err());
        }
        assert!(page.replace(vec![row("a", "v2"), row("b", "v2")]).is_err());
        assert!(
            page.replace(vec![row("a", "v2"), row("a", "original")])
                .is_err()
        );
        page.replace(vec![row("a", "original"), row("b", "v2")])
            .unwrap();
        let mut receipt = row("b", "original");
        receipt.state = "pending".into();
        assert!(matches!(
            page.record(1, receipt),
            Err(LibraryError::Integrity)
        ));
        assert_eq!(page.choices[1].episode.edition, "v2");
        assert_eq!(page.choices[1].episode.phase, NasImportPhase::Available);
    }

    #[tokio::test]
    async fn close_waits_for_cancelled_nas_import_opening() {
        let opening = Opening::new("test-token".into());
        let session = opening.session.clone();
        // Cancellation has been requested, but the worker still owns the
        // token and has not yet published a client to the session.
        session.revoke();
        assert!(!session.is_closed());
        let mut close = std::pin::pin!(session.close());
        assert!(futures::poll!(&mut close).is_pending());
        drop(opening);
        assert!(futures::poll!(&mut close).is_ready());
        assert!(session.is_closed());
    }
}
