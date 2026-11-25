//! First and lost-page watches use the selected profile and public tab metadata only.
//! Discovery never reads credentials or guesses an account, profile or page.

use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

use trove_browser_contract::{CredentialRefreshCode, rules::CollectionRule, unix_ms};
use trove_browser_helper::native;

use super::{
    AutomaticCollection, AutomaticError, EnrollmentObservation, Result, Worker, joined,
    pool_timeout, read_when_available,
};
use crate::{
    Error,
    api::BrowserEnrollmentState as State,
    browser_credentials::{dto, receipt_code},
    browser_watch::{BrowserWatchBinding, BrowserWatchBindingRecord},
};

const INTERVAL: Duration = Duration::from_secs(30);
const DISCOVERY_MS: u64 = 5_000;

impl Worker {
    fn lost_page(&self, record: &BrowserWatchBindingRecord) -> bool {
        self.state.borrow().bindings.iter().any(|status| {
            status.binding == *record
                && record.binding.enabled
                && matches!(
                    status.collection,
                    AutomaticCollection::PageNotFound | AutomaticCollection::PageChanged
                )
                && !status.receipt.as_ref().is_some_and(|receipt| {
                    matches!(
                        receipt.outcome,
                        trove_browser_contract::CredentialRefreshOutcome::Unconfirmed { .. }
                    )
                })
        })
    }

    fn has_lost_page(&self) -> bool {
        let records: Vec<_> = self
            .state
            .borrow()
            .bindings
            .iter()
            .map(|s| s.binding.clone())
            .collect();
        records.iter().any(|record| self.lost_page(record))
    }

    pub(super) fn schedule_rebinding(&mut self) {
        if self.enrollment_due.is_none() && self.has_lost_page() {
            self.enrollment_due = Some(tokio::time::Instant::now());
        }
    }

    pub(super) async fn enroll(&mut self) -> Result<()> {
        let snapshot = match read_when_available(&self.stop, || {
            self.management.store.browser_enrollment_snapshot()
        })
        .await
        {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return Ok(()),
            // An incomplete account set cannot establish uniqueness. Existing
            // explicit watches remain usable at the original configuration cap.
            Err(Error::Capacity) => {
                self.enrollment_due = self
                    .has_lost_page()
                    .then(|| tokio::time::Instant::now() + INTERVAL);
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let registered: BTreeSet<_> = self
            .management
            .plugins()
            .await
            .plugins
            .into_iter()
            .map(|plugin| plugin.plugin_id)
            .collect();
        let mut candidates: Vec<_> = snapshot
            .candidates()
            .into_iter()
            .chain(snapshot.rebind_candidates().into_iter().filter(|account| {
                snapshot
                    .bindings
                    .iter()
                    .any(|record| record.binding.account_id == account.id && self.lost_page(record))
            }))
            .filter(|account| registered.contains(&account.provider))
            .collect();
        if candidates.is_empty() || self.stop.is_cancelled() {
            self.enrollment_due = self
                .has_lost_page()
                .then(|| tokio::time::Instant::now() + INTERVAL);
            return Ok(());
        }
        candidates.sort_by(|a, b| a.id.cmp(&b.id));
        let now = tokio::time::Instant::now();
        if self.enrollment_due.is_some_and(|due| due > now) {
            return Ok(());
        }
        self.enrollment_due = Some(now + INTERVAL);
        let account = candidates
            .iter()
            .find(|account| {
                self.enrollment_after
                    .as_ref()
                    .is_none_or(|after| account.id > *after)
            })
            .unwrap_or(&candidates[0]);
        self.enrollment_after = Some(account.id.clone());
        self.state.send_modify(|state| {
            state.last_enrollment = Some(EnrollmentObservation {
                account_id: account.id.clone(),
                provider: account.provider.clone(),
                state: State::Preparing,
                collection_error: None,
                native_error: None,
                matching_tab_count: None,
                received_at: Instant::now(),
            });
        });
        let prepared = match read_when_available(&self.stop, || {
            self.management.prepare_browser_credential(&account.id)
        })
        .await
        {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return Ok(()),
            Err(
                error @ (Error::NotFound
                | Error::Disabled
                | Error::Invalid(_)
                | Error::CredentialUnavailable(_)),
            ) => {
                self.enrollment_error(error, None);
                return Ok(());
            }
            Err(error) => return Err(self.enrollment_error(error, None)),
        };
        let rule = dto::rule_contract(
            prepared
                .rule
                .into_option()
                .ok_or_else(|| self.enrollment_error(Error::Schema, None))?,
        );
        let collection: CollectionRule = serde_json::from_slice(&prepared.collection_json)
            .map_err(|_| self.enrollment_error(Error::Schema, None))?;
        let (browser_id, extension_origin) = snapshot
            .profile()
            .ok_or_else(|| self.enrollment_error(Error::Conflict, None))?;
        let browser = native::Client::new(native::Config {
            directory: self.directory.clone(),
            extension_origin: extension_origin.into(),
        })
        .map_err(|error| self.enrollment_native_error(error))?;
        let expires = unix_ms()
            .map_err(|error| self.enrollment_error(Error::from(error), None))?
            .checked_add(DISCOVERY_MS)
            .ok_or_else(|| self.enrollment_error(Error::Schema, None))?;
        self.observe_enrollment(State::Discovering, None, None, None);
        let tabs = match browser
            .credential_tabs(browser_id, rule.clone(), collection, expires, &self.stop)
            .await
        {
            Ok(tabs) => tabs,
            Err(error) => {
                self.enrollment_native_error(error);
                // A page/permission/old frontend failure is local to enrollment.
                // No existing listener or account write is retried or discarded.
                tracing::debug!(target: "trove::management", code = %error,
                    "browser watch enrollment unavailable");
                return Ok(());
            }
        };
        // The native response already enforces MAX_TABS, well below u32::MAX.
        let matching_tab_count = Some(tabs.len() as u32);
        let mut selected = tabs.iter().filter(|tab| tabs.len() == 1 || tab.selected);
        let tab = match (selected.next(), selected.next()) {
            (Some(tab), None) => tab,
            _ => {
                let state = if tabs.is_empty() {
                    State::NoMatchingPage
                } else {
                    State::AmbiguousPages
                };
                self.observe_enrollment(state, None, None, matching_tab_count);
                return Ok(());
            }
        };
        if self.stop.is_cancelled() {
            self.observe_enrollment(
                State::Cancelled,
                Some(CredentialRefreshCode::Canceled),
                None,
                matching_tab_count,
            );
            return Ok(());
        }
        let previous = snapshot
            .bindings
            .iter()
            .find(|record| record.binding.account_id == account.id);
        let binding = BrowserWatchBinding {
            binding_id: previous.map_or_else(
                || uuid::Uuid::now_v7().to_string(),
                |r| r.binding.binding_id.clone(),
            ),
            account_id: account.id.clone(),
            browser_id: browser_id.into(),
            tab_id: tab.tab_id,
            page_url: tab.page_url.clone(),
            extension_origin: extension_origin.into(),
            enabled: true,
        };
        if let Some(previous) = previous {
            // Discovery cannot authorize a stale replacement after the page recovers.
            if !self.lost_page(previous) {
                return Ok(());
            }
            // Drain the old listener and capture before changing its persisted binding.
            // A concurrent manual/account edit is still rejected by the Store snapshot CAS.
            if let Some(profile) = self.profiles.remove(browser_id) {
                profile.stop.cancel();
                joined(profile.task.await)?;
            }
            if self.stop.is_cancelled() || !self.lost_page(previous) {
                return Ok(());
            }
        }
        match self
            .management
            .enroll_browser_watch(&snapshot, binding, &rule)
            .await
        {
            Ok(_) => {
                self.observe_enrollment(State::Enrolled, None, None, matching_tab_count);
                Ok(())
            }
            Err(
                error @ (Error::Conflict
                | Error::Capacity
                | Error::NotFound
                | Error::Disabled
                | Error::CredentialUnavailable(_)),
            ) => {
                self.enrollment_error(error, matching_tab_count);
                Ok(())
            }
            Err(error) if pool_timeout(&error) => {
                // The next scheduled enrollment checks a fresh Store snapshot.
                self.enrollment_error(error, matching_tab_count);
                Ok(())
            }
            Err(error) => Err(self.enrollment_error(error, matching_tab_count)),
        }
    }

    fn observe_enrollment(
        &self,
        state: State,
        collection_error: Option<CredentialRefreshCode>,
        native_error: Option<native::Error>,
        matching_tab_count: Option<u32>,
    ) {
        self.state.send_modify(|snapshot| {
            if let Some(observed) = &mut snapshot.last_enrollment {
                observed.state = state;
                observed.collection_error = collection_error;
                observed.native_error = native_error;
                observed.matching_tab_count = matching_tab_count;
                observed.received_at = Instant::now();
            }
        });
    }

    fn enrollment_error(&self, error: Error, matching_tab_count: Option<u32>) -> AutomaticError {
        self.observe_enrollment(
            State::Rejected,
            Some(receipt_code(error.code())),
            None,
            matching_tab_count,
        );
        error.into()
    }

    fn enrollment_native_error(&self, error: native::Error) -> AutomaticError {
        self.observe_enrollment(
            if error == native::Error::Cancelled {
                State::Cancelled
            } else {
                State::Rejected
            },
            Some(super::super::Error::Native(error).code()),
            Some(error),
            None,
        );
        error.into()
    }
}
