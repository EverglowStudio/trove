use super::*;
use std::future::Future;
use weft_core::{
    ErrorCode,
    items::{ApplyItemIntent, ApplyItems, ItemCommandIntent, ItemIntentResult, QueryItemIntent},
};

/// Captured in the same operation as the mutations. A create resolves its
/// temporary reference through the original Weft receipt.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Outcome {
    item: ItemRef,
    subscription: SubscriptionDraft,
}

pub(super) struct SubscriptionWrite {
    outcome: Outcome,
    mutations: Vec<ItemMutation>,
}

impl SubscriptionWrite {
    pub(super) fn new(
        item: ItemRef,
        subscription: SubscriptionDraft,
        mutations: Vec<ItemMutation>,
    ) -> Self {
        Self {
            outcome: Outcome { item, subscription },
            mutations,
        }
    }

    pub(super) fn existing(item: SubscriptionItem, mutations: Vec<ItemMutation>) -> Self {
        Self::new(ItemRef::Id(item.item_id), item.subscription, mutations)
    }
}

fn committed(result: ItemIntentResult) -> Result<SubscriptionItem, ConnectError> {
    if !result.mutation.receipt.durable || !result.mutation.receipt.applied {
        return Err(ConnectError::failed_precondition(
            "subscription command is pending",
        ));
    }
    let invalid = || ConnectError::failed_precondition("invalid subscription command outcome");
    let outcome: Outcome = serde_json::from_slice(&result.outcome).map_err(|_| invalid())?;
    let item_id = match outcome.item {
        ItemRef::Id(id) => id,
        ItemRef::Temp(temp) => result
            .mutation
            .created_items
            .get(&temp)
            .cloned()
            .ok_or_else(invalid)?,
    };
    Ok(SubscriptionItem {
        item_id,
        subscription: outcome.subscription,
    })
}

impl Catalog<'_> {
    pub(super) fn subscription_intent(
        &self,
        command_id: &str,
        operation: &str,
        input: &impl Serialize,
    ) -> Result<QueryItemIntent, ConnectError> {
        nonempty(command_id, 128, "subscription command ID")?;
        let mut digest = blake3::Hasher::new();
        serde_json::to_writer(&mut digest, input)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription command"))?;
        let intent = ItemCommandIntent {
            operation: operation.into(),
            content_digest: *digest.finalize().as_bytes(),
        };
        Ok(QueryItemIntent {
            space: self.library.space(),
            command_id: command_id.into(),
            intent,
        })
    }

    pub(super) fn update_intent(
        &self,
        command_id: &str,
        item_id: &str,
        config: &SubscriptionConfig,
    ) -> Result<QueryItemIntent, ConnectError> {
        self.subscription_intent(command_id, "trove:subscription:update", &(item_id, config))
    }

    async fn subscription_receipt(
        &self,
        lookup: &QueryItemIntent,
    ) -> Result<Option<SubscriptionItem>, ConnectError> {
        self.library
            .client
            .item_replay_intent(lookup.clone())
            .await?
            .map(committed)
            .transpose()
    }

    /// Check an update before enforcing current scheduler state. A replay has
    /// already passed admission. A command ID bound to another intent is a conflict.
    pub async fn subscription_update_receipt(
        &self,
        command_id: &str,
        item_id: &str,
        config: &SubscriptionConfig,
    ) -> Result<Option<SubscriptionItem>, ConnectError> {
        self.subscription_receipt(&self.update_intent(command_id, item_id, config)?)
            .await
    }

    pub(super) async fn subscription_command<F>(
        &self,
        lookup: QueryItemIntent,
        prepare: impl Fn() -> F,
    ) -> Result<SubscriptionItem, ConnectError>
    where
        F: Future<Output = Result<SubscriptionWrite, ConnectError>>,
    {
        if let Some(result) = self.subscription_receipt(&lookup).await? {
            return Ok(result);
        }
        // Another Item in the same space can advance the frontier while preparing
        // this write. A conflicting command ID is resolved by lookup before retry.
        for _ in 0..4 {
            let version = self.library.state().await?.applied_version;
            let result = match prepare().await {
                Ok(plan) => {
                    let outcome = serde_json::to_vec(&plan.outcome).map_err(|_| {
                        ConnectError::internal("subscription outcome encoding failed")
                    })?;
                    self.library
                        .client
                        .item_apply_intent(ApplyItemIntent {
                            command: ApplyItems {
                                space: lookup.space.clone(),
                                command_id: lookup.command_id.clone(),
                                expected_version: Some(version),
                                mutations: plan.mutations,
                            },
                            intent: lookup.intent.clone(),
                            outcome,
                        })
                        .await
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(result) => return committed(result),
                Err(error) => {
                    // A concurrent request may have completed after the first lookup,
                    // including while a newer assignment invalidated the prepared state.
                    if let Some(result) = self.subscription_receipt(&lookup).await? {
                        return Ok(result);
                    }
                    if error.code != ErrorCode::Aborted {
                        return Err(error);
                    }
                }
            }
        }
        Err(ConnectError::aborted(
            "catalog changed during subscription command",
        ))
    }
}
