//! Display-only facts supplied by the existing Management owner. Never material.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use trove_browser_contract::CredentialRefreshCode;

use super::{Error, MAX_CONTROL_BYTES, MAX_CREDENTIAL_WATCH_BINDINGS, wire};

pub const MAX_STATUS_BINDINGS: usize = MAX_CREDENTIAL_WATCH_BINDINGS;
pub const MAX_STATUS_MEMBERS: usize = 64;
pub const STATUS_FRESHNESS_MS: u64 = 30_000;
pub const STATUS_HEARTBEAT_MS: u64 = 10_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialStatusFrame {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: CredentialStatusKind,
    pub browser_id: String,
    /// A fresh publication connection UUID, including after native reconnect.
    pub host_instance_id: String,
    pub sequence: u64,
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
    pub host_state: CredentialHostState,
    #[serde(deserialize_with = "required_nullable")]
    pub failure: Option<CredentialRefreshCode>,
    pub bindings: Vec<CredentialBindingStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CredentialStatusKind {
    #[serde(rename = "credential_status")]
    CredentialStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialHostState {
    Live,
    Closed,
    Unavailable,
}

/// Latest complete projection. Replacement drops the previous non-secret view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CredentialStatusSnapshot {
    pub host_state: CredentialHostState,
    pub failure: Option<CredentialRefreshCode>,
    pub bindings: Vec<CredentialBindingStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialBindingStatus {
    pub binding_id: String,
    pub binding_revision: String,
    pub account_id: String,
    pub account_revision: String,
    pub provider: String,
    pub label: String,
    pub enabled: bool,
    pub tab_id: u64,
    pub collection: CredentialCollectionState,
    #[serde(deserialize_with = "required_nullable")]
    pub collection_error: Option<CredentialRefreshCode>,
    pub saved: bool,
    pub credential_revision: String,
    pub phase: CredentialPhase,
    pub sync: CredentialSyncState,
    pub members: Vec<CredentialMemberStatus>,
    pub site_authentication: CredentialAuthentication,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialCollectionState {
    Disabled,
    Starting,
    Observing,
    Collecting,
    Writing,
    Saved,
    Conflict,
    Deleted,
    Bootstrapping,
    PermissionRequired,
    PageChanged,
    PageNotFound,
    Unavailable,
    RetryWaiting,
    Rejected,
    Unconfirmed,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialPhase {
    Missing,
    Ready,
    Conflict,
    Deleted,
    Bootstrapping,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialSyncState {
    LocalOnly,
    Pending,
    Synchronized,
    Bootstrapping,
    PermissionDenied,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialMemberStatus {
    pub peer_id: String,
    pub delivery: CredentialDelivery,
    /// Phase of the local current state being delivered, not a remote read.
    pub current_phase: CredentialPhase,
    /// Set only when Store confirms this exact current publication/digest.
    #[serde(deserialize_with = "required_nullable")]
    pub confirmed_revision: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialDelivery {
    Pending,
    Confirmed,
    Denied,
    Bootstrapping,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialAuthentication {
    Unverified,
}

impl CredentialStatusFrame {
    pub fn validate(&self, browser_id: &str, now: u64) -> Result<(), Error> {
        wire::uuid(&self.browser_id)?;
        wire::uuid(&self.host_instance_id)?;
        if self.version != 1
            || self.browser_id != browser_id
            || self.sequence == 0
            || self.sequence > wire::JS_MAX
            || self.issued_at_ms > now
            || self.expires_at_ms <= now
            || self.expires_at_ms > wire::JS_MAX
            || self.expires_at_ms.checked_sub(self.issued_at_ms) != Some(STATUS_FRESHNESS_MS)
            || self.bindings.len() > MAX_STATUS_BINDINGS
            || (self.host_state != CredentialHostState::Live && !self.bindings.is_empty())
            || (self.host_state == CredentialHostState::Live && self.failure.is_some())
        {
            return Err(Error::InvalidRequest);
        }
        let mut bindings = HashSet::new();
        let mut accounts = HashSet::new();
        for binding in &self.bindings {
            wire::uuid(&binding.binding_id)?;
            wire::uuid(&binding.account_id)?;
            if !bindings.insert(&binding.binding_id)
                || !accounts.insert(&binding.account_id)
                || binding.tab_id > wire::JS_MAX
                || binding.provider.is_empty()
                || binding.provider.len() > 128
                || binding.label.len() > 1024
                || binding.members.len() > MAX_STATUS_MEMBERS
                || binding.saved != (binding.phase == CredentialPhase::Ready)
            {
                return Err(Error::InvalidRequest);
            }
            revision(&binding.binding_revision, true)?;
            revision(&binding.account_revision, true)?;
            revision(&binding.credential_revision, false)?;
            let mut peers = HashSet::new();
            for member in &binding.members {
                if member.peer_id.is_empty()
                    || member.peer_id.len() > 128
                    || !member
                        .peer_id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
                {
                    return Err(Error::InvalidRequest);
                }
                if !peers.insert(&member.peer_id)
                    || member.current_phase != binding.phase
                    || (member.delivery == CredentialDelivery::Confirmed
                        && member.confirmed_revision.as_ref() != Some(&binding.credential_revision))
                    || (member.delivery != CredentialDelivery::Confirmed
                        && member.confirmed_revision.is_some())
                {
                    return Err(Error::InvalidRequest);
                }
            }
        }
        if serde_json::to_vec(self)
            .map_err(|_| Error::InvalidRequest)?
            .len()
            > MAX_CONTROL_BYTES
        {
            return Err(Error::ResourceExhausted);
        }
        Ok(())
    }
}

impl CredentialStatusSnapshot {
    pub fn frame(
        &self,
        browser_id: &str,
        host_instance_id: &str,
        sequence: u64,
        now: u64,
    ) -> Result<CredentialStatusFrame, Error> {
        let mut frame = CredentialStatusFrame {
            version: 1,
            kind: CredentialStatusKind::CredentialStatus,
            browser_id: browser_id.into(),
            host_instance_id: host_instance_id.into(),
            sequence,
            issued_at_ms: now,
            expires_at_ms: now.checked_add(STATUS_FRESHNESS_MS).ok_or(Error::Expired)?,
            host_state: self.host_state,
            failure: self.failure,
            bindings: self.bindings.clone(),
        };
        if let Err(error) = frame.validate(browser_id, now) {
            // Reject the whole projection, never omit an arbitrary account/member.
            frame.host_state = CredentialHostState::Unavailable;
            frame.bindings.clear();
            frame.failure = Some(if error == Error::ResourceExhausted {
                CredentialRefreshCode::ResourceExhausted
            } else {
                CredentialRefreshCode::DataLoss
            });
            frame.validate(browser_id, now)?;
        }
        Ok(frame)
    }

    pub fn cleared(host_state: CredentialHostState) -> Self {
        Self {
            host_state,
            failure: None,
            bindings: Vec::new(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatusAck {
    pub host_instance_id: String,
    pub sequence: u64,
    #[serde(deserialize_with = "required_nullable")]
    pub error: Option<Error>,
}

fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}

fn revision(value: &str, positive: bool) -> Result<(), Error> {
    let parsed: u64 = value.parse().map_err(|_| Error::InvalidRequest)?;
    if parsed > i64::MAX as u64 || (positive && parsed == 0) || parsed.to_string() != value {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}
