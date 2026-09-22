use super::{entities::account_gate, facts::now_ms};
use crate::{Error, ManagementStore, Result, store};
use sea_orm::{EntityTrait, IntoActiveModel, Set};

impl ManagementStore {
    /// Reserve one node-local account request slot. The current actor supplies
    /// zero spacing; this slot and its authentication pause are never consent.
    pub(crate) async fn external_gate(
        &self,
        account_id: &str,
        credential_revision: u64,
        spacing_ms: u64,
    ) -> Result<u64> {
        store::uuid(account_id)?;
        if credential_revision == 0
            || credential_revision >= i64::MAX as u64
            || spacing_ms > 86_400_000
        {
            return Err(Error::Invalid("external account gate"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let credential = store::entities::credential::Entity::find_by_id((
                self.node_id.clone(),
                account_id.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(Error::NotFound)?;
            if credential.revision as u64 != credential_revision || credential.payload.is_none() {
                return Err(Error::Conflict);
            }
            let now = now_ms()?;
            let key = (self.node_id.clone(), account_id.to_owned());
            let previous = account_gate::Entity::find_by_id(key).one(&tx).await?;
            let existed = previous.is_some();
            let mut value = previous.unwrap_or(account_gate::Model {
                node_id: self.node_id.clone(),
                account_id: account_id.into(),
                credential_revision: credential_revision as i64,
                next_request_ms: 0,
                retry_at_ms: 0,
                auth_paused: false,
            });
            if value.credential_revision != credential_revision as i64 {
                value.credential_revision = credential_revision as i64;
                value.auth_paused = false;
            }
            if value.auth_paused {
                return Err(Error::Disabled);
            }
            let slot = now.max(value.next_request_ms).max(value.retry_at_ms);
            if slot - now > 86_400_000 {
                return Err(Error::Capacity);
            }
            value.next_request_ms = slot.checked_add(spacing_ms as i64).ok_or(Error::Capacity)?;
            let mut model = value.clone().into_active_model();
            model.credential_revision = Set(value.credential_revision);
            model.next_request_ms = Set(value.next_request_ms);
            model.auth_paused = Set(value.auth_paused);
            if existed {
                account_gate::Entity::update(model).exec(&tx).await?;
            } else {
                account_gate::Entity::insert(model)
                    .exec_without_returning(&tx)
                    .await?;
            }
            Ok((slot - now) as u64)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_pause(
        &self,
        account_id: &str,
        credential_revision: u64,
        authentication: bool,
        retry_after_ms: Option<u64>,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let value =
                account_gate::Entity::find_by_id((self.node_id.clone(), account_id.to_owned()))
                    .one(&tx)
                    .await?
                    .ok_or(Error::Schema)?;
            if value.credential_revision as u64 != credential_revision {
                return Ok(());
            }
            let mut model = value.clone().into_active_model();
            model.auth_paused = Set(value.auth_paused || authentication);
            if let Some(delay) = retry_after_ms {
                let until = now_ms()?
                    .checked_add(delay.min(86_400_000) as i64)
                    .ok_or(Error::Capacity)?;
                model.retry_at_ms = Set(value.retry_at_ms.max(until));
            }
            account_gate::Entity::update(model).exec(&tx).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }
}
