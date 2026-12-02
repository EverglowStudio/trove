//! A private directory generation and its stable, volume-safe names.
use super::*;
use schema::revision;
use sea_orm::{ActiveModelTrait, IntoActiveModel};

pub(super) async fn revision(tx: &DatabaseTransaction, scope: &TrashScope) -> Result<u64> {
    let value = revision::Entity::find_by_id((scope.workspace.clone(), scope.operator.clone()))
        .select_only()
        .column(revision::Column::Value)
        .into_tuple::<i64>()
        .one(tx)
        .await?
        .unwrap_or(0);
    u64::try_from(value).map_err(|_| Error::Schema)
}

// Every caller holds the library's file-lifecycle fence in this transaction.
pub(super) async fn changed(
    tx: &DatabaseTransaction,
    workspace: &str,
    operator: &str,
) -> Result<()> {
    let key = (workspace.to_owned(), operator.to_owned());
    match revision::Entity::find_by_id(key).one(tx).await? {
        Some(old) => {
            let next = old.value.checked_add(1).ok_or(Error::Capacity)?;
            let mut row = old.into_active_model();
            row.value = Set(next);
            row.update(tx).await?;
        }
        None => {
            revision::Entity::insert(revision::ActiveModel {
                workspace: Set(workspace.to_owned()),
                operator: Set(operator.to_owned()),
                value: Set(1),
            })
            .exec_without_returning(tx)
            .await?;
        }
    }
    Ok(())
}

pub(super) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !matches!(name, "." | "..")
        && !name.contains(['/', '\0'])
        && !name.starts_with(".weft-publish-")
        && unicode_normalization::is_nfc(name)
}

fn numbered(name: &str, ordinal: u64) -> String {
    let suffix = format!(" ({ordinal})");
    let (stem, ext) = name
        .rfind('.')
        .filter(|at| *at > 0 && at + 1 < name.len() && name.len() - at + suffix.len() < 255)
        .map_or((name, ""), |at| name.split_at(at));
    let end = stem.floor_char_boundary((255 - ext.len() - suffix.len()).min(stem.len()));
    format!("{}{suffix}{ext}", &stem[..end])
}

pub(super) async fn claim_name(
    tx: &DatabaseTransaction,
    scope: &TrashScope,
    origin: &str,
) -> Result<String> {
    let mut name = origin.to_owned();
    let mut ordinal = 1u64;
    loop {
        let occupied = scope_entries(scope)
            .filter(entry::Column::DisplayName.eq(&name))
            .select_only()
            .column(entry::Column::TrashId)
            .into_tuple::<String>()
            .one(tx)
            .await?;
        if occupied.is_none() {
            return Ok(name);
        }
        ordinal = ordinal.checked_add(1).ok_or(Error::Capacity)?;
        name = numbered(origin, ordinal);
    }
}

pub(super) async fn next_deadline(
    tx: &DatabaseTransaction,
    scope: &TrashScope,
) -> Result<Option<i64>> {
    Ok(scope_entries(scope)
        .filter(entry::Column::State.eq(RECOVERABLE))
        .select_only()
        .column(entry::Column::ExpiresAtMs)
        .order_by_asc(entry::Column::ExpiresAtMs)
        .into_tuple::<i64>()
        .one(tx)
        .await?)
}
