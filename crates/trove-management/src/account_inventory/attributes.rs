//! Account observations have a fixed set of singleton typed attributes.
use super::{
    schema::{attribute, observation},
    *,
};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, Set};
use std::collections::BTreeMap;
use weft_storage::items::ItemScalar;

const LABEL: &str = "label";
const TARGET_DISPLAY_NAME: &str = "target_display_name";
const TARGET_HANDLE: &str = "target_handle";
const PAID: &str = "paid";
const RENEWS: &str = "renews";
const RENEWAL: &str = "renews_at_ms";
const EXPIRY: &str = "expires_at_ms";
const EXPIRES_IS_CHARGE: &str = "expires_at_is_charge_time";
const STATE: &str = "state";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Subject {
    target: p::TypedRef,
    plan: Option<p::TypedRef>,
}

type Attributes = BTreeMap<&'static str, ItemScalar>;

pub(super) fn write(value: &p::InventoryObservation) -> (Subject, Attributes) {
    let mut fields = Attributes::new();
    let (plan, label) = match value {
        p::InventoryObservation::Follow {
            label,
            target_handle,
            ..
        } => {
            if let Some(handle) = target_handle {
                fields.insert(TARGET_HANDLE, ItemScalar::String(handle.clone()));
            }
            (None, label)
        }
        p::InventoryObservation::Membership { membership: value } => {
            let state = match value.state {
                p::MembershipState::Unknown => "unknown",
                p::MembershipState::Active => "active",
                p::MembershipState::Ended => "ended",
            };
            fields.insert(STATE, ItemScalar::String(state.into()));
            fields.extend(
                [
                    (
                        TARGET_DISPLAY_NAME,
                        value.target_display_name.clone().map(ItemScalar::String),
                    ),
                    (
                        TARGET_HANDLE,
                        value.target_handle.clone().map(ItemScalar::String),
                    ),
                    (PAID, value.paid.map(ItemScalar::Bool)),
                    (RENEWS, value.renews.map(ItemScalar::Bool)),
                    (RENEWAL, value.renews_at_ms.map(ItemScalar::Integer)),
                    (EXPIRY, value.expires_at_ms.map(ItemScalar::Integer)),
                    (
                        EXPIRES_IS_CHARGE,
                        value
                            .expires_at_is_charge_time
                            .then_some(ItemScalar::Bool(true)),
                    ),
                ]
                .into_iter()
                .filter_map(|(name, value)| Some((name, value?))),
            );
            (Some(value.key.plan.clone()), &value.label)
        }
    };
    fields.insert(LABEL, ItemScalar::String(label.clone()));
    (
        Subject {
            target: value.target().clone(),
            plan,
        },
        fields,
    )
}

pub(super) async fn replace(
    tx: &DatabaseTransaction,
    owner: &str,
    collection: &str,
    id: &str,
    fields: Attributes,
) -> Result<()> {
    use attribute::Column::*;
    attribute::Entity::delete_many()
        .filter(AccountId.eq(owner))
        .filter(Collection.eq(collection))
        .filter(Identity.eq(id))
        .exec(tx)
        .await?;
    let values = fields
        .into_iter()
        .map(|(name, value)| {
            let (text, flag, number) = match value {
                ItemScalar::String(text) => (Some(text), None, None),
                ItemScalar::Bool(flag) => (None, Some(flag), None),
                ItemScalar::Integer(number) => (None, None, Some(number)),
                _ => return Err(Error::Schema),
            };
            Ok(attribute::ActiveModel {
                account_id: Set(owner.to_owned()),
                collection: Set(collection.to_owned()),
                identity: Set(id.to_owned()),
                name: Set(name.to_owned()),
                text_value: Set(text),
                bool_value: Set(flag),
                integer_value: Set(number),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    attribute::Entity::insert_many(values)
        .exec_without_returning(tx)
        .await?;
    Ok(())
}

pub(super) async fn observations(
    db: &impl sea_orm::ConnectionTrait,
    rows: Vec<observation::Model>,
) -> Result<BTreeMap<String, Observation>> {
    use attribute::Column::*;
    let mut result = BTreeMap::new();
    for page in rows.chunks(500) {
        let first = &page[0];
        let raw = attribute::Entity::find()
            .filter(AccountId.eq(&first.account_id))
            .filter(Collection.eq(&first.collection))
            .filter(Identity.is_in(page.iter().map(|row| &row.identity)))
            .all(db)
            .await?;
        let mut fields: BTreeMap<String, Attributes> = BTreeMap::new();
        for row in raw {
            let (name, value) = match (
                row.name.as_str(),
                row.text_value,
                row.bool_value,
                row.integer_value,
            ) {
                (LABEL, Some(text), None, None) => (LABEL, ItemScalar::String(text)),
                (TARGET_DISPLAY_NAME, Some(text), None, None) => {
                    (TARGET_DISPLAY_NAME, ItemScalar::String(text))
                }
                (TARGET_HANDLE, Some(text), None, None) => {
                    (TARGET_HANDLE, ItemScalar::String(text))
                }
                (STATE, Some(text), None, None) => (STATE, ItemScalar::String(text)),
                (PAID, None, Some(flag), None) => (PAID, ItemScalar::Bool(flag)),
                (RENEWS, None, Some(flag), None) => (RENEWS, ItemScalar::Bool(flag)),
                (RENEWAL, None, None, Some(time)) if time > 0 => {
                    (RENEWAL, ItemScalar::Integer(time))
                }
                (EXPIRY, None, None, Some(time)) if time > 0 => (EXPIRY, ItemScalar::Integer(time)),
                (EXPIRES_IS_CHARGE, None, Some(flag), None) => {
                    (EXPIRES_IS_CHARGE, ItemScalar::Bool(flag))
                }
                _ => return Err(Error::Schema),
            };
            fields.entry(row.identity).or_default().insert(name, value);
        }
        for row in page {
            if row.account_id != first.account_id || row.collection != first.collection {
                return Err(Error::Schema);
            }
            let values = fields.remove(&row.identity).ok_or(Error::Schema)?;
            result.insert(row.identity.clone(), decode_observation(row, values)?);
        }
    }
    Ok(result)
}

fn decode_observation(row: &observation::Model, mut fields: Attributes) -> Result<Observation> {
    let Subject { target, plan } = decode(&row.subject)?;
    let Some(ItemScalar::String(label)) = fields.remove(LABEL) else {
        return Err(Error::Schema);
    };
    let target_handle = match fields.remove(TARGET_HANDLE) {
        Some(ItemScalar::String(value)) => Some(value),
        None => None,
        _ => return Err(Error::Schema),
    };
    let value = match plan {
        Some(plan) => {
            let target_display_name = match fields.remove(TARGET_DISPLAY_NAME) {
                Some(ItemScalar::String(value)) => Some(value),
                None => None,
                _ => return Err(Error::Schema),
            };
            let state = match fields.remove(STATE) {
                Some(ItemScalar::String(state)) if state == "unknown" => {
                    p::MembershipState::Unknown
                }
                Some(ItemScalar::String(state)) if state == "active" => p::MembershipState::Active,
                Some(ItemScalar::String(state)) if state == "ended" => p::MembershipState::Ended,
                _ => return Err(Error::Schema),
            };
            let mut flag = |name| match fields.remove(name) {
                Some(ItemScalar::Bool(value)) => Ok(Some(value)),
                None => Ok(None),
                _ => Err(Error::Schema),
            };
            let paid = flag(PAID)?;
            let renews = flag(RENEWS)?;
            let expires_at_is_charge_time = flag(EXPIRES_IS_CHARGE)?.unwrap_or(false);
            let mut time = |name| match fields.remove(name) {
                Some(ItemScalar::Integer(value)) => Ok(Some(value)),
                None => Ok(None),
                _ => Err(Error::Schema),
            };
            p::InventoryObservation::Membership {
                membership: p::Membership {
                    key: p::MembershipKey { target, plan },
                    label,
                    target_display_name,
                    target_handle,
                    paid,
                    renews,
                    renews_at_ms: time(RENEWAL)?,
                    expires_at_ms: time(EXPIRY)?,
                    expires_at_is_charge_time,
                    state,
                },
            }
        }
        None => p::InventoryObservation::Follow {
            target,
            label,
            target_handle,
        },
    };
    if !fields.is_empty()
        || row.identity != value.identity()?.to_hex()
        || row.target != p::digest(value.target())?.to_hex()
    {
        return Err(Error::Schema);
    }
    Ok(Observation {
        value,
        present: row.present,
        observed_at_ms: row.observed_at_ms,
    })
}
