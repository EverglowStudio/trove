//! Non-secret invalidations only. The caller owns binding persistence, rereads,
//! account writes and deduplication; this transport never retries a write.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use trove_browser_contract::rules::{CollectionRule, RuleRef};

use super::{Error, MAX_CONTROL_BYTES, wire};

pub const MAX_CREDENTIAL_WATCH_BINDINGS: usize = 16;

/// Explicit account/rule/profile-tab binding supplied by the Rust owner after
/// first-site permission. The extension independently checks Chrome permission.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialWatchBinding {
    pub binding_id: String,
    pub account_id: String,
    pub tab_id: u64,
    pub page_url: String,
    pub rule_ref: RuleRef,
    pub collection: CollectionRule,
}

pub(super) fn validate_bindings(bindings: &[CredentialWatchBinding]) -> Result<(), Error> {
    if bindings.is_empty() || bindings.len() > MAX_CREDENTIAL_WATCH_BINDINGS {
        return Err(Error::InvalidRequest);
    }
    let mut ids = HashSet::new();
    let mut accounts = HashSet::new();
    for binding in bindings {
        wire::uuid(&binding.binding_id)?;
        wire::uuid(&binding.account_id)?;
        wire::page(&binding.page_url)?;
        binding
            .rule_ref
            .validate()
            .map_err(|_| Error::InvalidRequest)?;
        binding
            .collection
            .validate()
            .map_err(|_| Error::InvalidRequest)?;
        let url = trove_browser_contract::http_url(&binding.page_url)
            .map_err(|_| Error::InvalidRequest)?;
        binding
            .collection
            .validate_origin(&url.origin().ascii_serialization())
            .map_err(|_| Error::InvalidRequest)?;
        if url.as_str() != binding.page_url
            || binding.tab_id > wire::JS_MAX
            || !ids.insert(&binding.binding_id)
            || !accounts.insert(&binding.account_id)
        {
            return Err(Error::InvalidRequest);
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialWatchState {
    Dirty,
    PermissionRequired,
    PageChanged,
    PageNotFound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialWatchReason {
    Subscribed,
    CookieChanged,
    RequestObserved,
    PageReady,
    PageChanged,
    PageClosed,
    PermissionChanged,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialWatchChange {
    pub binding_id: String,
    pub generation: u64,
    pub state: CredentialWatchState,
    pub reason: CredentialWatchReason,
}

/// A complete latest snapshot, not a queue of changes or an account version.
/// Compare per-binding generations. A new subscription always starts dirty,
/// including after browser/worker restart; reread before any account decision.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialWatchSnapshot {
    pub request_id: String,
    pub sequence: u64,
    pub bindings: Vec<CredentialWatchChange>,
}

impl CredentialWatchSnapshot {
    pub(super) fn validate(
        &self,
        request_id: &str,
        bindings: &[CredentialWatchBinding],
        previous: Option<&Self>,
    ) -> Result<(), Error> {
        if self.request_id != request_id
            || self.sequence == 0
            || self.sequence > wire::JS_MAX
            || self.bindings.len() != bindings.len()
            || previous.is_some_and(|old| self.sequence <= old.sequence)
            || serde_json::to_vec(self).map_err(|_| Error::Protocol)?.len() > MAX_CONTROL_BYTES
        {
            return Err(Error::Protocol);
        }
        for (index, (change, binding)) in self.bindings.iter().zip(bindings).enumerate() {
            use CredentialWatchReason as R;
            use CredentialWatchState as S;
            let valid = matches!(
                (change.state, change.reason),
                (
                    S::Dirty,
                    R::Subscribed | R::CookieChanged | R::RequestObserved | R::PageReady
                ) | (S::PermissionRequired, R::PermissionChanged)
                    | (S::PageChanged, R::PageChanged)
                    | (S::PageNotFound, R::PageClosed)
            );
            if change.binding_id != binding.binding_id
                || change.generation == 0
                || change.generation > self.sequence
                || !valid
                || previous.is_some_and(|old| {
                    let before = &old.bindings[index];
                    change.generation < before.generation
                        || (change.generation == before.generation && change != before)
                })
            {
                return Err(Error::Protocol);
            }
        }
        Ok(())
    }
}
