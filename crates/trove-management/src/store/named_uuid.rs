//! Durable UUIDs for product identities addressed by an immutable natural key.
use super::{entities::named_uuid as row, *};
use ::uuid::{Uuid, Variant};

fn identity(model: row::Model) -> Result<String> {
    let id = Uuid::from_slice(&model.id).map_err(|_| Error::Schema)?;
    if model.key.len() != 32 || id.get_version_num() != 7 || id.get_variant() != Variant::RFC4122 {
        return Err(Error::Schema);
    }
    Ok(id.to_string())
}

impl ManagementStore {
    /// Read the first UUID assigned to this domain-separated natural key.
    pub async fn lookup_named_uuid(&self, key: [u8; 32]) -> Result<String> {
        let model = row::Entity::find_by_id(key.to_vec())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        identity(model)
    }

    /// Reserve before publishing a side effect. Conflicting inserts across
    /// independent pools read back the original reservation after it commits.
    pub async fn reserve_named_uuid(&self, key: [u8; 32]) -> Result<String> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(model) = row::Entity::find_by_id(key.to_vec()).one(&tx).await? {
                return identity(model);
            }
            row::Entity::insert(row::ActiveModel {
                key: Set(key.to_vec()),
                id: Set(Uuid::now_v7().as_bytes().to_vec()),
            })
            .on_conflict(OnConflict::column(row::Column::Key).do_nothing().to_owned())
            .exec_without_returning(&tx)
            .await?;
            let model = row::Entity::find_by_id(key.to_vec())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            identity(model)
        }
        .await;
        finish(tx, result).await
    }
}

pub(super) async fn check_offline(connection: &impl ConnectionTrait) -> Result<()> {
    let mut after = None;
    loop {
        let mut query = row::Entity::find()
            .order_by_asc(row::Column::Key)
            .limit(u64::from(MAX_PAGE));
        if let Some(key) = after {
            query = query.filter(row::Column::Key.gt(key));
        }
        let batch = query.all(connection).await?;
        let Some(last) = batch.last() else {
            return Ok(());
        };
        after = Some(last.key.clone());
        for model in batch {
            identity(model)?;
        }
    }
}
