//! Account-scoped observations and membership cancellation over Action.
use crate::{validate, *};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountAccess {
    pub provider: ProviderIdentity,
    pub account: RecordRef,
    pub credential_revision: u64,
    pub remote_account: TypedRef,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryMode {
    Remote,
    CandidateOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryCollection {
    pub id: String,
    pub mode: InventoryMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipKey {
    pub target: TypedRef,
    pub plan: TypedRef,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MembershipState {
    Unknown,
    Active,
    Ended,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Membership {
    pub key: MembershipKey,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_handle: Option<String>,
    pub paid: Option<bool>,
    pub renews: Option<bool>,
    pub renews_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub expires_at_is_charge_time: bool,
    pub state: MembershipState,
}

impl Membership {
    /// Returns the explicit billing charge timestamp for this membership.
    /// Prefers `renews_at_ms`; uses `expires_at_ms` only when the provider
    /// explicitly confirms `expires_at_is_charge_time`.
    pub fn billing_charge_at_ms(&self) -> Option<i64> {
        self.renews_at_ms.or_else(|| {
            self.expires_at_is_charge_time
                .then_some(self.expires_at_ms)
                .flatten()
        })
    }
}

/// Read-only authenticated remote account identity returned by `InventoryAction::WhoAmI`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountIdentity {
    pub remote_account: TypedRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InventoryObservation {
    Follow {
        target: TypedRef,
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_handle: Option<String>,
    },
    Membership {
        membership: Membership,
    },
}

impl InventoryObservation {
    pub fn identity(&self) -> Result<Digest> {
        match self {
            Self::Follow { target, .. } => digest(&("follow", target)),
            Self::Membership { membership } => digest(&("membership", &membership.key)),
        }
    }

    pub fn target(&self) -> &TypedRef {
        match self {
            Self::Follow { target, .. } => target,
            Self::Membership { membership } => &membership.key.target,
        }
    }

    pub fn display_name(&self) -> Option<&str> {
        match self {
            Self::Follow { label, .. } => (!label.is_empty()).then_some(label.as_str()),
            Self::Membership { membership } => membership
                .target_display_name
                .as_deref()
                .filter(|value| !value.is_empty()),
        }
    }

    pub fn target_handle(&self) -> Option<&str> {
        match self {
            Self::Follow { target_handle, .. } => {
                target_handle.as_deref().filter(|value| !value.is_empty())
            }
            Self::Membership { membership } => membership
                .target_handle
                .as_deref()
                .filter(|value| !value.is_empty()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancellationEffect {
    KeepAccessUntilExpiry,
    EndAccessImmediately,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancellationReason {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancellationTerms {
    pub membership: Membership,
    pub effect: CancellationEffect,
    pub reasons: Vec<CancellationReason>,
    /// A provider-owned commitment to other relevant terms (for example price).
    pub provider_revision: Digest,
}

impl CancellationTerms {
    pub fn accepts_reason(&self, reason: Option<&str>) -> bool {
        if self.reasons.is_empty() {
            reason.is_none()
        } else {
            self.reasons
                .iter()
                .any(|choice| Some(choice.id.as_str()) == reason)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InventoryAction {
    Page {
        collection: String,
        after: Option<String>,
        limit: u32,
    },
    Review {
        key: MembershipKey,
    },
    Cancel {
        terms: CancellationTerms,
        reason: Option<String>,
    },
    Verify {
        key: MembershipKey,
    },
    WhoAmI,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryRequest {
    pub access: AccountAccess,
    pub action: InventoryAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryPage {
    pub rows: Vec<InventoryObservation>,
    pub next: Option<String>,
    /// Identifies one stable, full source snapshot. An unproven source omits this
    /// even when it returns a final page.
    pub snapshot: Option<Digest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancellationDispatch {
    TermsChangedBeforeSend,
    Sent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CancellationVerification {
    RenewalOff { membership: Membership },
    Ended { membership: Membership },
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum InventoryResult {
    Page(InventoryPage),
    Review(Option<CancellationTerms>),
    Cancel(CancellationDispatch),
    Verify(CancellationVerification),
    WhoAmI(AccountIdentity),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryResponse {
    pub remote_account: TypedRef,
    pub result: InventoryResult,
}

fn membership_key(key: &MembershipKey, spec: &CapabilitySpec) -> Result<()> {
    for reference in [&key.target, &key.plan] {
        validate::reference(reference)?;
        validate::declared(&reference.format, spec)?;
    }
    Ok(())
}

fn membership(value: &Membership, spec: &CapabilitySpec) -> Result<()> {
    membership_key(&value.key, spec)?;
    validate::text(&value.label, 512, "membership label")?;
    if let Some(name) = &value.target_display_name {
        validate::text(name, 512, "target display name")?;
    }
    if let Some(handle) = &value.target_handle {
        validate::text(handle, 256, "target handle")?;
    }
    if value.renews_at_ms.is_some_and(|time| time <= 0)
        || value.expires_at_ms.is_some_and(|time| time <= 0)
        || (value.expires_at_is_charge_time && value.expires_at_ms.is_none())
    {
        return Err(Error::Invalid("billing time"));
    }
    Ok(())
}

pub fn validate_inventory_observation(
    value: &InventoryObservation,
    spec: &CapabilitySpec,
) -> Result<()> {
    match value {
        InventoryObservation::Follow {
            target,
            label,
            target_handle,
        } => {
            validate::reference(target)?;
            validate::declared(&target.format, spec)?;
            validate::text(label, 512, "target label")?;
            if let Some(handle) = target_handle {
                validate::text(handle, 256, "target handle")?;
            }
            Ok(())
        }
        InventoryObservation::Membership { membership: value } => membership(value, spec),
    }
}

fn terms(value: &CancellationTerms, spec: &CapabilitySpec) -> Result<()> {
    membership(&value.membership, spec)?;
    if value.membership.state != MembershipState::Active
        || value.membership.renews != Some(true)
        || value.provider_revision == Digest::default()
        || value.reasons.len() > 32
    {
        return Err(Error::Invalid("cancellation terms"));
    }
    for (index, reason) in value.reasons.iter().enumerate() {
        validate::text(&reason.id, 128, "reason identity")?;
        validate::text(&reason.label, 512, "reason label")?;
        if value.reasons[..index]
            .iter()
            .any(|previous| previous.id == reason.id)
        {
            return Err(Error::Invalid("duplicate cancellation reason"));
        }
    }
    Ok(())
}

pub(crate) fn request(value: &InventoryRequest, descriptor: &Descriptor) -> Result<()> {
    let access = &value.access;
    validate::record_ref(&access.account)?;
    validate::reference(&access.remote_account)?;
    if access.provider != descriptor.provider
        || access.credential_revision == 0
        || access.remote_account.format != descriptor.account_format
    {
        return Err(Error::Mismatch("inventory account binding"));
    }
    let spec = descriptor.capability(Capability::AccountInventory)?;
    let CapabilitySpec::AccountInventory {
        collections,
        cancellation,
        whoami,
        ..
    } = spec
    else {
        return Err(Error::Unsupported("inventory capability"));
    };
    match &value.action {
        InventoryAction::Page {
            collection,
            after,
            limit,
        } => {
            if !(1..=MAX_PAGE_ROWS as u32).contains(limit)
                || !collections
                    .iter()
                    .any(|row| row.id == *collection && row.mode == InventoryMode::Remote)
            {
                return Err(Error::Unsupported(
                    "remote inventory collection or page limit",
                ));
            }
            if let Some(after) = after {
                validate::text(after, 1024, "inventory cursor")?;
            }
        }
        InventoryAction::Review { key } | InventoryAction::Verify { key } if *cancellation => {
            membership_key(key, spec)?;
            if key.target.format != descriptor.identity_format {
                return Err(Error::Mismatch("membership target format"));
            }
        }
        InventoryAction::Cancel {
            terms: reviewed,
            reason,
        } if *cancellation => {
            terms(reviewed, spec)?;
            if reviewed.membership.key.target.format != descriptor.identity_format {
                return Err(Error::Mismatch("membership target format"));
            }
            if !reviewed.accepts_reason(reason.as_deref()) {
                return Err(Error::Invalid("cancellation reason"));
            }
        }
        InventoryAction::WhoAmI if *whoami => {}
        InventoryAction::WhoAmI => {
            return Err(Error::Unsupported("account identity lookup"));
        }
        _ => return Err(Error::Unsupported("membership cancellation")),
    }
    Ok(())
}

pub(crate) fn response(
    input: &InventoryRequest,
    value: &InventoryResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    if !matches!(input.action, InventoryAction::WhoAmI)
        && value.remote_account != input.access.remote_account
    {
        return Err(Error::Mismatch("inventory reply account"));
    }
    let spec = descriptor.capability(Capability::AccountInventory)?;
    match (&input.action, &value.result) {
        (InventoryAction::Page { after, limit, .. }, InventoryResult::Page(page)) => {
            if page.rows.len() > *limit as usize
                || page
                    .next
                    .as_ref()
                    .is_some_and(|next| Some(next) == after.as_ref())
                || page.snapshot == Some(Digest::default())
            {
                return Err(Error::Invalid("inventory page boundary"));
            }
            if let Some(next) = &page.next {
                validate::text(next, 1024, "inventory cursor")?;
            }
            for row in &page.rows {
                validate_inventory_observation(row, spec)?;
                if row.target().format != descriptor.identity_format {
                    return Err(Error::Mismatch("inventory target format"));
                }
            }
        }
        (InventoryAction::Review { key }, InventoryResult::Review(reviewed)) => {
            if let Some(reviewed) = reviewed {
                terms(reviewed, spec)?;
                if &reviewed.membership.key != key {
                    return Err(Error::Mismatch("reviewed membership"));
                }
            }
        }
        (InventoryAction::Cancel { .. }, InventoryResult::Cancel(_)) => {}
        (InventoryAction::Verify { key }, InventoryResult::Verify(result)) => {
            let verified = match result {
                CancellationVerification::RenewalOff { membership }
                    if membership.state == MembershipState::Active
                        && membership.renews == Some(false) =>
                {
                    membership
                }
                CancellationVerification::Ended { membership }
                    if membership.state == MembershipState::Ended
                        && membership.renews == Some(false) =>
                {
                    membership
                }
                CancellationVerification::Pending => return Ok(()),
                _ => return Err(Error::Invalid("cancellation verification")),
            };
            membership(verified, spec)?;
            if &verified.key != key {
                return Err(Error::Mismatch("verified membership"));
            }
        }
        (InventoryAction::WhoAmI, InventoryResult::WhoAmI(identity)) => {
            validate::reference(&value.remote_account)?;
            validate::reference(&identity.remote_account)?;
            if value.remote_account.format != descriptor.account_format
                || identity.remote_account != value.remote_account
            {
                return Err(Error::Mismatch("account identity reply"));
            }
            if let Some(name) = &identity.display_name {
                validate::text(name, 512, "account display name")?;
            }
            if let Some(handle) = &identity.handle {
                validate::text(handle, 256, "account handle")?;
            }
        }
        _ => return Err(Error::Mismatch("inventory response method")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Format, TypedRef};

    fn test_spec() -> CapabilitySpec {
        CapabilitySpec::AccountInventory {
            version: 1,
            collections: vec![InventoryCollection {
                id: "memberships".into(),
                mode: InventoryMode::Remote,
            }],
            formats: vec![
                Format {
                    name: "fixture.creator".into(),
                    version: 1,
                },
                Format {
                    name: "fixture.plan".into(),
                    version: 1,
                },
            ],
            cancellation: false,
            whoami: false,
        }
    }

    fn test_descriptor(whoami: bool) -> Descriptor {
        Descriptor {
            version: VERSION,
            provider: ProviderIdentity {
                provider_id: "fixture.provider".into(),
                artifact: "fixture:v1".into(),
            },
            identity_format: Format {
                name: "fixture.creator".into(),
                version: 1,
            },
            account_format: Format {
                name: "fixture.account".into(),
                version: 1,
            },
            capabilities: vec![CapabilitySpec::AccountInventory {
                version: VERSION,
                collections: vec![InventoryCollection {
                    id: "memberships".into(),
                    mode: InventoryMode::Remote,
                }],
                formats: vec![
                    Format {
                        name: "fixture.creator".into(),
                        version: 1,
                    },
                    Format {
                        name: "fixture.plan".into(),
                        version: 1,
                    },
                ],
                cancellation: false,
                whoami,
            }],
        }
    }

    fn typed_ref(format: &str, key: &str) -> TypedRef {
        TypedRef {
            format: Format {
                name: format.into(),
                version: 1,
            },
            key: key.into(),
        }
    }

    #[test]
    fn observation_display_name_and_handle_round_trip_and_validate() {
        let spec = test_spec();
        let membership_obs = InventoryObservation::Membership {
            membership: Membership {
                key: MembershipKey {
                    target: typed_ref("fixture.creator", "creator/42"),
                    plan: typed_ref("fixture.plan", "tier-a"),
                },
                label: "Tier A".into(),
                target_display_name: Some("Studio Aurora".into()),
                target_handle: Some("aurora_art".into()),
                paid: Some(true),
                renews: Some(true),
                renews_at_ms: Some(2_000_000_000_000),
                expires_at_ms: None,
                expires_at_is_charge_time: false,
                state: MembershipState::Active,
            },
        };
        validate_inventory_observation(&membership_obs, &spec).unwrap();
        assert_eq!(membership_obs.display_name(), Some("Studio Aurora"));
        assert_eq!(membership_obs.target_handle(), Some("aurora_art"));
        let json = serde_json::to_string(&membership_obs).unwrap();
        assert!(json.contains("\"target_display_name\":\"Studio Aurora\""));
        assert!(json.contains("\"target_handle\":\"aurora_art\""));
        assert!(!json.contains("expires_at_is_charge_time"));
        let decoded: InventoryObservation = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, membership_obs);

        let minimal_follow = InventoryObservation::Follow {
            target: typed_ref("fixture.creator", "creator/43"),
            label: "Creator 43".into(),
            target_handle: None,
        };
        validate_inventory_observation(&minimal_follow, &spec).unwrap();
        assert_eq!(minimal_follow.display_name(), Some("Creator 43"));
        assert_eq!(minimal_follow.target_handle(), None);
        let follow_json = serde_json::to_string(&minimal_follow).unwrap();
        assert!(!follow_json.contains("target_handle"));

        let oversized_handle = InventoryObservation::Follow {
            target: typed_ref("fixture.creator", "creator/44"),
            label: "Creator 44".into(),
            target_handle: Some("x".repeat(257)),
        };
        assert!(validate_inventory_observation(&oversized_handle, &spec).is_err());

        let oversized_name = InventoryObservation::Membership {
            membership: Membership {
                key: MembershipKey {
                    target: typed_ref("fixture.creator", "creator/45"),
                    plan: typed_ref("fixture.plan", "tier-b"),
                },
                label: "Tier B".into(),
                target_display_name: Some("n".repeat(513)),
                target_handle: None,
                paid: Some(false),
                renews: Some(false),
                renews_at_ms: None,
                expires_at_ms: None,
                expires_at_is_charge_time: false,
                state: MembershipState::Ended,
            },
        };
        assert!(validate_inventory_observation(&oversized_name, &spec).is_err());
    }

    #[test]
    fn whoami_capability_is_backward_compatible_and_validates_identity_replies() {
        let legacy = test_descriptor(false);
        assert!(!legacy.supports_whoami());
        let legacy_json = serde_json::to_string(&legacy).unwrap();
        assert!(!legacy_json.contains("\"whoami\""));
        let decoded: Descriptor = serde_json::from_str(&legacy_json).unwrap();
        assert_eq!(decoded, legacy);

        let access = AccountAccess {
            provider: legacy.provider.clone(),
            account: RecordRef {
                id: uuid::Uuid::now_v7(),
                revision: 1,
            },
            credential_revision: 1,
            remote_account: typed_ref("fixture.account", "placeholder"),
        };
        let req = Request::AccountInventory(InventoryRequest {
            access: access.clone(),
            action: InventoryAction::WhoAmI,
        });
        assert!(matches!(
            validate_request(&req, &legacy),
            Err(Error::Unsupported("account identity lookup"))
        ));

        let capable = test_descriptor(true);
        assert!(capable.supports_whoami());
        validate_request(&req, &capable).unwrap();

        let canonical = typed_ref("fixture.account", "user-42");
        let resp = Response::AccountInventory(InventoryResponse {
            remote_account: canonical.clone(),
            result: InventoryResult::WhoAmI(AccountIdentity {
                remote_account: canonical.clone(),
                display_name: Some("Alice".into()),
                handle: Some("alice_handle".into()),
            }),
        });
        validate_response(&req, &resp, &capable).unwrap();

        let mismatched = Response::AccountInventory(InventoryResponse {
            remote_account: canonical,
            result: InventoryResult::WhoAmI(AccountIdentity {
                remote_account: typed_ref("fixture.account", "user-99"),
                display_name: None,
                handle: None,
            }),
        });
        assert!(matches!(
            validate_response(&req, &mismatched, &capable),
            Err(Error::Mismatch("account identity reply"))
        ));
    }

    #[test]
    fn billing_charge_time_prefers_renews_at_and_requires_explicit_expiry_confirmation() {
        let spec = test_spec();
        let mut m = Membership {
            key: MembershipKey {
                target: typed_ref("fixture.creator", "creator/1"),
                plan: typed_ref("fixture.plan", "tier-1"),
            },
            label: "Tier 1".into(),
            target_display_name: None,
            target_handle: None,
            paid: Some(true),
            renews: Some(true),
            renews_at_ms: Some(2_000_000_000_000),
            expires_at_ms: Some(2_000_000_100_000),
            expires_at_is_charge_time: true,
            state: MembershipState::Active,
        };
        assert_eq!(m.billing_charge_at_ms(), Some(2_000_000_000_000));
        m.renews_at_ms = None;
        assert_eq!(m.billing_charge_at_ms(), Some(2_000_000_100_000));
        m.expires_at_is_charge_time = false;
        assert_eq!(m.billing_charge_at_ms(), None);

        // Claiming expiry==charge without expires_at_ms fails validation.
        m.expires_at_ms = None;
        m.expires_at_is_charge_time = true;
        assert!(
            validate_inventory_observation(
                &InventoryObservation::Membership { membership: m },
                &spec
            )
            .is_err()
        );
    }
}
