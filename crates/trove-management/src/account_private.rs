//! Trusted local Account admission and the public credential availability boundary.
use crate::{Error, Result, api::Account};
use serde::{Deserialize, Serialize};
use weft_account_private::{
    AccountBinding, AccountPrivateScope, PrivateKey, PrivateMetadata, PrivatePhase,
    PrivateProgress, PrivateSyncStatus,
};

pub const APP_ID: &str = "trove";
pub const WORKSPACE_ID: &str = "accounts";
pub const CREDENTIAL_RESOURCE: &str = "credentials";
pub const MAX_PRIVATE_INPUT_BYTES: usize = 64 * 1024;

pub(crate) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_PRIVATE_INPUT_BYTES {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid("private account configuration"))
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > MAX_PRIVATE_INPUT_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

pub(crate) fn key(account_id: &str) -> PrivateKey {
    PrivateKey {
        scope: AccountPrivateScope {
            space: weft_storage::items::ItemSpaceKey {
                app_id: APP_ID.into(),
                workspace_id: WORKSPACE_ID.into(),
            },
            account_id: account_id.into(),
        },
        resource: CREDENTIAL_RESOURCE.into(),
    }
}

pub(crate) fn identity(account: &Account) -> AccountBinding {
    AccountBinding {
        provider: account.provider.clone(),
        remote_id: account.remote_id.clone(),
    }
}

pub(crate) fn require_ready(phase: PrivatePhase) -> Result<()> {
    let unavailable = match phase {
        PrivatePhase::Ready => return Ok(()),
        PrivatePhase::Missing => CredentialUnavailable::Missing,
        PrivatePhase::Conflict => CredentialUnavailable::Conflict,
        PrivatePhase::Deleted => CredentialUnavailable::Deleted,
        PrivatePhase::Bootstrapping => CredentialUnavailable::Bootstrapping,
    };
    Err(unavailable.into())
}

pub(crate) fn status(
    metadata: &PrivateMetadata,
    progress: &[PrivateProgress],
) -> crate::api::CredentialStatus {
    use crate::api::{CredentialPhase, CredentialSyncState, CredentialSyncStatus};
    let phase = match metadata.phase {
        PrivatePhase::Missing => CredentialPhase::Missing,
        PrivatePhase::Ready => CredentialPhase::Ready,
        PrivatePhase::Conflict => CredentialPhase::Conflict,
        PrivatePhase::Deleted => CredentialPhase::Deleted,
        PrivatePhase::Bootstrapping => CredentialPhase::Bootstrapping,
    };
    let state = if metadata.phase == PrivatePhase::Bootstrapping {
        CredentialSyncState::Bootstrapping
    } else if progress
        .iter()
        .any(|p| p.status == PrivateSyncStatus::PermissionDenied)
    {
        CredentialSyncState::PermissionDenied
    } else if progress.is_empty()
        || progress
            .iter()
            .all(|p| p.status == PrivateSyncStatus::LocalOnly)
    {
        CredentialSyncState::LocalOnly
    } else if progress
        .iter()
        .all(|p| p.status == PrivateSyncStatus::Synced)
    {
        CredentialSyncState::Synchronized
    } else {
        CredentialSyncState::Pending
    };
    crate::api::CredentialStatus {
        present: metadata.phase == PrivatePhase::Ready,
        revision: metadata.revision,
        phase: phase.into(),
        sync: Some(CredentialSyncStatus {
            state: state.into(),
            authorized_members: progress.len() as u32,
            pending_members: progress
                .iter()
                .filter(|p| {
                    !matches!(
                        p.status,
                        PrivateSyncStatus::Synced | PrivateSyncStatus::LocalOnly
                    )
                })
                .count() as u32,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

/// Explicit local configuration for an already authorized logical Account.
/// Only trusted Rust or the private local-admin UDS may admit this DTO.
/// Network synchronization callbacks never create product Account rows.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountPrivateBinding {
    pub command_id: String,
    pub account_id: String,
    pub provider: String,
    pub remote_id: String,
    /// Local presentation and policy for a new Account; never copied by sync.
    pub label: String,
    pub enabled: bool,
    pub expected_account_revision: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantRequest {
    pub account_id: String,
    pub peer_id: String,
}

/// Contains a capability. Never format this value or attach it to diagnostics.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantReceipt {
    pub grant_id: String,
    pub token: String,
    pub audience: String,
    pub revision: u64,
}

/// The Library Pair's address space is independent of trove/accounts.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptBinding {
    pub account: AccountPrivateBinding,
    pub binding_id: String,
    pub pair_space: weft_storage::items::ItemSpaceKey,
    pub pairing_id: String,
    pub expected_remote_node: String,
    pub grant: GrantReceipt,
    pub expected_binding_revision: u64,
    pub enabled: bool,
}

/// The issuer's local management request, observed Account identity, and its
/// corresponding receipt. Only the receiver's local administrator admits this.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Issuance {
    pub request: GrantRequest,
    pub provider: String,
    pub remote_id: String,
    pub receipt: GrantReceipt,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptPull {
    pub account: AccountPrivateBinding,
    pub binding_id: String,
    pub destination_node: String,
    pub destination_workspace: String,
    pub source_node: String,
    pub source_workspace: String,
    pub issuance: Issuance,
    pub expected_binding_revision: u64,
}

// The explicit wrapper keeps a pull-only admission outside the grammar of
// the frozen Library Pair server, including when both speak the same RPC.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Admission {
    Pull { account_pull_only: AcceptPull },
    Library(AcceptBinding),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullKey {
    pub binding_id: String,
    pub expected_revision: u64,
    pub destination_node: String,
    pub destination_workspace: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullReceipt {
    pub confirmed: u32,
    pub has_more: bool,
    pub through: weft_account_private::PrivateCursor,
    pub applied: Option<AppliedCredential>,
}

/// Public issuer evidence for one authorized peer and the credentials resource.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IssuerAck {
    pub owner: String,
    pub progress: PrivateProgress,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppliedCredential {
    pub epoch: String,
    pub position: u64,
    pub digest: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingReceipt {
    pub binding_id: String,
    pub binding_revision: u64,
    pub account_revision: u64,
}

impl AccountPrivateBinding {
    pub fn validate(&self) -> Result<()> {
        crate::store::uuid(&self.command_id)?;
        crate::store::uuid(&self.account_id)?;
        crate::store::text(&self.provider, 128)?;
        crate::store::text(&self.remote_id, 1024)?;
        crate::store::text(&self.label, 512)?;
        if self.expected_account_revision >= i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        Ok(())
    }

    pub(crate) fn account(&self) -> Account {
        Account {
            id: self.account_id.clone(),
            provider: self.provider.clone(),
            remote_id: self.remote_id.clone(),
            label: self.label.clone(),
            enabled: self.enabled,
            ..Default::default()
        }
    }
}

/// A local credential projection that cannot supply execution material.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CredentialUnavailable {
    #[error("account credentials are missing")]
    Missing,
    #[error("account credentials require explicit conflict resolution")]
    Conflict,
    #[error("account credentials were deleted; explicit restore required")]
    Deleted,
    #[error("account credentials are bootstrapping")]
    Bootstrapping,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> AccountPrivateBinding {
        AccountPrivateBinding {
            command_id: "00000000-0000-4000-8000-000000000001".into(),
            account_id: "00000000-0000-4000-8000-000000000002".into(),
            provider: "trove.new-json-site".into(),
            remote_id: "explicit-account-identity".into(),
            label: "This device's label".into(),
            enabled: false,
            expected_account_revision: 0,
        }
    }

    #[test]
    fn trusted_binding_preserves_explicit_identity_and_local_settings() {
        let binding = binding();
        binding.validate().unwrap();
        let account = binding.account();
        assert_eq!(account.id, binding.account_id);
        assert_eq!(account.provider, binding.provider);
        assert_eq!(account.remote_id, binding.remote_id);
        assert_eq!(account.label, binding.label);
        assert!(!account.enabled);
        assert_eq!(
            (APP_ID, WORKSPACE_ID, CREDENTIAL_RESOURCE),
            ("trove", "accounts", "credentials")
        );
    }

    #[test]
    fn trusted_binding_rejects_secret_fields_and_noncanonical_identity() {
        let mut value = serde_json::to_value(binding()).unwrap();
        value["context_json"] = serde_json::json!({"credentials":"must-not-be-a-binding"});
        assert!(serde_json::from_value::<AccountPrivateBinding>(value).is_err());
        let mut binding = binding();
        binding.account_id = "same-display-name-is-not-an-account".into();
        assert!(matches!(binding.validate(), Err(Error::Invalid(_))));
        binding.account_id = uuid::Uuid::nil().to_string();
        assert!(matches!(binding.validate(), Err(Error::Invalid(_))));
        binding.account_id = "00000000-0000-4000-8000-000000000002".into();
        binding.provider.clear();
        assert!(matches!(binding.validate(), Err(Error::Invalid(_))));
    }

    #[test]
    fn public_status_separates_availability_from_persistent_sync_confirmation() {
        use crate::api::{CredentialPhase, CredentialSyncState};
        let binding = binding();
        let metadata = PrivateMetadata {
            key: key(&binding.account_id),
            binding: identity(&binding.account()),
            revision: 3,
            phase: PrivatePhase::Ready,
            publication: None,
        };
        let local = status(&metadata, &[]);
        assert!(local.present);
        assert_eq!(local.phase, CredentialPhase::Ready);
        assert_eq!(local.sync.state, CredentialSyncState::LocalOnly);
        let mut progress = vec![PrivateProgress {
            scope: metadata.key.scope.clone(),
            peer_id: "fixture-peer".into(),
            resource: CREDENTIAL_RESOURCE.into(),
            initialized: true,
            remote_checkpoint: None,
            acknowledged: None,
            acknowledged_digest: None,
            status: PrivateSyncStatus::Pending,
        }];
        assert_eq!(
            status(&metadata, &progress).sync.state,
            CredentialSyncState::Pending
        );
        progress[0].status = PrivateSyncStatus::Synced;
        assert_eq!(
            status(&metadata, &progress).sync.state,
            CredentialSyncState::Synchronized
        );
        progress[0].status = PrivateSyncStatus::PermissionDenied;
        assert_eq!(
            status(&metadata, &progress).sync.state,
            CredentialSyncState::PermissionDenied
        );
        for (phase, expected) in [
            (PrivatePhase::Conflict, CredentialPhase::Conflict),
            (PrivatePhase::Deleted, CredentialPhase::Deleted),
            (PrivatePhase::Bootstrapping, CredentialPhase::Bootstrapping),
        ] {
            let value = status(
                &PrivateMetadata {
                    phase,
                    ..metadata.clone()
                },
                &progress,
            );
            assert!(!value.present);
            assert_eq!(value.phase, expected);
            assert!(require_ready(phase).is_err());
            let json = serde_json::to_string(&value).unwrap();
            for private in ["payload", "token", "candidate", "digest", "fixture-peer"] {
                assert!(!json.contains(private));
            }
        }
    }

    #[test]
    fn private_configuration_decoding_is_bounded_and_never_formats_input() {
        let error = decode::<AcceptBinding>(br#"{"token":"synthetic-secret"}"#)
            .err()
            .unwrap();
        assert!(!format!("{error:?};{error}").contains("synthetic-secret"));
        assert!(matches!(
            decode::<GrantRequest>(&vec![b' '; MAX_PRIVATE_INPUT_BYTES + 1]),
            Err(Error::Capacity)
        ));
    }
}
