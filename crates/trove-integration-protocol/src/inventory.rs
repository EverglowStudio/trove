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
    pub paid: Option<bool>,
    pub renews: Option<bool>,
    pub renews_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    pub state: MembershipState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InventoryObservation {
    Follow { target: TypedRef, label: String },
    Membership { membership: Membership },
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
    if value.renews_at_ms.is_some_and(|time| time <= 0)
        || value.expires_at_ms.is_some_and(|time| time <= 0)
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
        InventoryObservation::Follow { target, label } => {
            validate::reference(target)?;
            validate::declared(&target.format, spec)?;
            validate::text(label, 512, "target label")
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
        _ => return Err(Error::Unsupported("membership cancellation")),
    }
    Ok(())
}

pub(crate) fn response(
    input: &InventoryRequest,
    value: &InventoryResponse,
    descriptor: &Descriptor,
) -> Result<()> {
    if value.remote_account != input.access.remote_account {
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
        _ => return Err(Error::Mismatch("inventory response method")),
    }
    Ok(())
}
