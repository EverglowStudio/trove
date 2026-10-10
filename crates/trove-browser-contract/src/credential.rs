//! Explicit, one-session credential refresh. Serialization is for transport only.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

use crate::rules::{CollectionRule, MAX_FIELDS, Material, MaterialValue, RuleRef};
use crate::{Error, MAX_LIFETIME_MS, VERSION, text};

pub const MAX_CREDENTIAL_BYTES: usize = 32 * 1024;
pub const MAX_COOKIE_BYTES: usize = 16 * 1024;
pub const MAX_USER_AGENT_BYTES: usize = 1024;
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Fixed by the host before admission. Revisions are canonical decimal u64 strings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialTarget {
    pub version: u32,
    pub session_id: String,
    pub provider: String,
    pub account_id: String,
    pub account_label: String,
    pub remote_id: String,
    pub node_id: String,
    pub account_revision: String,
    pub credential_revision: String,
    pub expires_at_ms: u64,
    pub rule_ref: RuleRef,
    pub collection: CollectionRule,
}

// Secret-bearing types deliberately omit Debug.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRefresh {
    pub version: u32,
    pub request_id: String,
    pub session_id: String,
    pub provider: String,
    pub origin: String,
    pub captured_at_ms: u64,
    pub expires_at_ms: u64,
    pub rule_ref: RuleRef,
    pub materials: Vec<Material>,
}

/// Sanitized status, retained until helper cleanup. Expiry is the target's expiry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRefreshReceipt {
    pub version: u32,
    pub request_id: String,
    pub session_id: String,
    pub expires_at_ms: u64,
    pub outcome: CredentialRefreshOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum CredentialRefreshOutcome {
    Accepted,
    Writing,
    Updated { credential_revision: String },
    Rejected { code: CredentialRefreshCode },
    Unconfirmed { code: CredentialRefreshCode },
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialRefreshCode {
    InvalidArgument,
    NotFound,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Conflict,
    Canceled,
    DeadlineExceeded,
    Unavailable,
    Unauthenticated,
    DataLoss,
    Internal,
    Unknown,
}

impl CredentialTarget {
    pub fn validate(&self, now_ms: u64) -> Result<(), Error> {
        if self.version != VERSION {
            return Err(Error::Version);
        }
        validate_uuid(&self.session_id)?;
        validate_uuid(&self.account_id)?;
        self.rule_ref.validate()?;
        self.collection.validate()?;
        if self.provider != self.rule_ref.provider || revision(&self.account_revision)? == 0 {
            return Err(Error::Invalid);
        }
        revision(&self.credential_revision)?;
        for value in [&self.account_label, &self.remote_id, &self.node_id] {
            text(value, usize::MAX)?;
        }
        if self.expires_at_ms > MAX_SAFE_INTEGER || self.expires_at_ms <= now_ms {
            return Err(Error::Expired);
        }
        if serde_json::to_vec(self).map_err(|_| Error::Invalid)?.len() > MAX_CREDENTIAL_BYTES {
            return Err(Error::Capacity);
        }
        Ok(())
    }
}

impl CredentialRefresh {
    /// Structural validation alone grants no write. Native/receiver must also
    /// validate_for the prepared target; the store rechecks the registered rule.
    pub fn parse(bytes: &[u8], now_ms: u64) -> Result<Self, Error> {
        if bytes.len() > MAX_CREDENTIAL_BYTES {
            return Err(Error::Capacity);
        }
        let value: Self = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
        value.validate(now_ms)?;
        Ok(value)
    }

    pub fn encode(&self, now_ms: u64) -> Result<Vec<u8>, Error> {
        self.validate(now_ms)?;
        serde_json::to_vec(self).map_err(|_| Error::Invalid)
    }

    pub fn validate(&self, now_ms: u64) -> Result<(), Error> {
        if self.version != VERSION {
            return Err(Error::Version);
        }
        validate_uuid(&self.request_id)?;
        validate_uuid(&self.session_id)?;
        self.rule_ref.validate()?;
        if self.provider != self.rule_ref.provider {
            return Err(Error::Invalid);
        }
        crate::rules::checked_origin(&self.origin)?;
        if self.captured_at_ms > MAX_SAFE_INTEGER
            || self.expires_at_ms > MAX_SAFE_INTEGER
            || self.expires_at_ms <= now_ms
            || self.captured_at_ms > now_ms.saturating_add(30_000)
            || self.expires_at_ms <= self.captured_at_ms
            || self.expires_at_ms - self.captured_at_ms > MAX_LIFETIME_MS
        {
            return Err(Error::Expired);
        }
        if self.materials.len() > MAX_FIELDS
            || serde_json::to_vec(self).map_err(|_| Error::Invalid)?.len() > MAX_CREDENTIAL_BYTES
        {
            return Err(Error::Capacity);
        }
        let mut seen = BTreeSet::new();
        for material in &self.materials {
            crate::rules::validate_field_id(&material.id)?;
            if !seen.insert(&material.id) {
                return Err(Error::Duplicate);
            }
            match &material.value {
                MaterialValue::Text(value) => {
                    if value.len() > MAX_COOKIE_BYTES {
                        return Err(Error::Capacity);
                    }
                    text(value, MAX_COOKIE_BYTES)?;
                }
                MaterialValue::CaptureV1(capture) => capture.validate(now_ms)?,
            }
        }
        Ok(())
    }

    pub fn validate_for(&self, target: &CredentialTarget, now_ms: u64) -> Result<(), Error> {
        self.validate(now_ms)?;
        target.validate(now_ms)?;
        if self.session_id != target.session_id
            || self.provider != target.provider
            || self.rule_ref != target.rule_ref
        {
            return Err(Error::Invalid);
        }
        if self.expires_at_ms > target.expires_at_ms {
            return Err(Error::Expired);
        }
        target.collection.validate_materials(self, now_ms)
    }
}

impl CredentialRefreshOutcome {
    /// Only the owner of a claimed write may finish it. An ACK must name exactly
    /// the expected credential revision plus one; overflow cannot mean success.
    pub fn validate_finish(&self, expected_revision: &str) -> Result<(), Error> {
        match self {
            Self::Accepted | Self::Writing => Err(Error::Invalid),
            Self::Updated {
                credential_revision,
            } => {
                if revision(expected_revision)?.checked_add(1)
                    == Some(revision(credential_revision)?)
                {
                    Ok(())
                } else {
                    Err(Error::Invalid)
                }
            }
            Self::Rejected { .. } | Self::Unconfirmed { .. } | Self::Cancelled => Ok(()),
        }
    }
}

/// UUID syntax only; identity comparisons retain the complete original string.
pub fn validate_uuid(value: &str) -> Result<(), Error> {
    if value.len() != 36
        || !value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

pub(crate) fn revision(value: &str) -> Result<u64, Error> {
    if value.is_empty()
        || value.len() > 20
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(Error::Invalid);
    }
    value.parse().map_err(|_| Error::Invalid)
}
