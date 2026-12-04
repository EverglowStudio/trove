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
    #[serde(default)]
    revision: u64,
    #[serde(default)]
    created: bool,
    subscription: SubscriptionDraft,
}

pub(super) struct SubscriptionWrite {
    outcome: Outcome,
    mutations: Vec<ItemMutation>,
}

impl SubscriptionWrite {
    pub(super) fn new(
        item: ItemRef,
        revision: u64,
        created: bool,
        subscription: SubscriptionDraft,
        mutations: Vec<ItemMutation>,
    ) -> Self {
        Self {
            outcome: Outcome {
                item,
                revision,
                created,
                subscription,
            },
            mutations,
        }
    }

    pub(super) fn existing(
        item: SubscriptionItem,
        created: bool,
        mutations: Vec<ItemMutation>,
    ) -> Self {
        Self::new(
            ItemRef::Id(item.item_id),
            item.revision,
            created,
            item.subscription,
            mutations,
        )
    }
}

fn committed(result: ItemIntentResult) -> Result<(SubscriptionItem, bool), ConnectError> {
    if !result.mutation.receipt.durable || !result.mutation.receipt.applied {
        return Err(ConnectError::failed_precondition(
            "subscription command is pending",
        ));
    }
    let invalid = || ConnectError::failed_precondition("invalid subscription command outcome");
    let outcome: Outcome = serde_json::from_slice(&result.outcome).map_err(|_| invalid())?;
    let revision = if outcome.revision == 0 {
        subscription_cas_revision(default_revision_counter(), &outcome.subscription.config)
            .map_err(|_| invalid())?
    } else if subscription_revision_counter(outcome.revision) == 0 {
        return Err(invalid());
    } else {
        outcome.revision
    };
    let item_id = match outcome.item {
        ItemRef::Id(id) => id,
        ItemRef::Temp(temp) => result
            .mutation
            .created_items
            .get(&temp)
            .cloned()
            .ok_or_else(invalid)?,
    };
    Ok((
        SubscriptionItem {
            item_id,
            revision,
            subscription: outcome.subscription,
        },
        outcome.created,
    ))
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
        expected_revision: u64,
        config: &SubscriptionConfig,
    ) -> Result<QueryItemIntent, ConnectError> {
        self.subscription_intent(
            command_id,
            "trove:subscription:update",
            &(item_id, expected_revision, config),
        )
    }

    pub(super) async fn subscription_receipt_outcome(
        &self,
        lookup: &QueryItemIntent,
    ) -> Result<Option<(SubscriptionItem, bool)>, ConnectError> {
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
        expected_revision: u64,
        config: &SubscriptionConfig,
    ) -> Result<Option<SubscriptionItem>, ConnectError> {
        Ok(self
            .subscription_receipt_outcome(&self.update_intent(
                command_id,
                item_id,
                expected_revision,
                config,
            )?)
            .await?
            .map(|(item, _)| item))
    }

    pub(super) async fn subscription_command_outcome<F>(
        &self,
        lookup: QueryItemIntent,
        prepare: impl Fn() -> F,
    ) -> Result<(SubscriptionItem, bool), ConnectError>
    where
        F: Future<Output = Result<SubscriptionWrite, ConnectError>>,
    {
        if let Some(result) = self.subscription_receipt_outcome(&lookup).await? {
            return Ok(result);
        }
        // Another Item in the same space can advance the frontier while preparing
        // this write. A conflicting command ID is resolved by lookup before retry.
        let mut retried = false;
        loop {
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
                                expected_version: Some(version.clone()),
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
                    if let Some(result) = self.subscription_receipt_outcome(&lookup).await? {
                        return Ok(result);
                    }
                    if error.code != ErrorCode::Aborted
                        || retried
                        || self.library.state().await?.applied_version == version
                    {
                        return Err(error);
                    }
                    retried = true;
                }
            }
        }
    }

    pub(super) async fn subscription_command<F>(
        &self,
        lookup: QueryItemIntent,
        prepare: impl Fn() -> F,
    ) -> Result<SubscriptionItem, ConnectError>
    where
        F: Future<Output = Result<SubscriptionWrite, ConnectError>>,
    {
        self.subscription_command_outcome(lookup, prepare)
            .await
            .map(|(item, _)| item)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[tokio::test]
async fn replans_after_an_unrelated_write_and_preserves_an_abort_at_the_same_frontier() {
    use weft_core::service::Owner;
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("retry.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "retry");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let draft: SubscriptionDraft = serde_json::from_value(serde_json::json!({
        "kind": "collection", "title": "Subject", "source_provider": "fixture",
        "external_id": {"namespace":"fixture", "value":"subject"},
        "config": {"enabled": false, "interval_secs": 60, "route_policy": "direct", "execution_node_id":"a"}
    })).unwrap();
    let bound = catalog
        .ensure_subscription("bind".into(), draft)
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(bound.revision), 1);
    let other = catalog
        .create(
            "other".into(),
            Record {
                type_id: PERSON_TYPE.into(),
                title: "Before".into(),
                external_id: None,
                properties: Default::default(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let mut updated = bound.subscription.config;
    updated.interval_secs += 30;
    let lookup = catalog
        .update_intent("update", &bound.item_id, bound.revision, &updated)
        .unwrap();
    let result = catalog
        .subscription_command(lookup, || async {
            if library.get(other.clone()).await?.summary.title == "Before" {
                library
                    .apply(
                        "intervening".into(),
                        None,
                        vec![ItemMutation::SetTitle {
                            item: ItemRef::Id(other.clone()),
                            title: "After".into(),
                        }],
                    )
                    .await?;
            }
            catalog
                .prepare_config(&bound.item_id, bound.revision, &updated, false)
                .await
        })
        .await
        .unwrap();
    assert_eq!(subscription_revision_counter(result.revision), 2);
    assert_ne!(result.revision, bound.revision);
    assert_eq!(result.subscription.config, updated);
    assert_eq!(
        catalog.subscription(bound.item_id.clone()).await.unwrap(),
        result
    );
    let before = library.state().await.unwrap();
    let lookup = catalog
        .update_intent("rejected", &bound.item_id, result.revision, &updated)
        .unwrap();
    let error = catalog
        .subscription_command(lookup, || async {
            Err(ConnectError::aborted("source assertion conflicted"))
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.message.as_deref(),
        Some("source assertion conflicted")
    );
    assert!(
        catalog
            .subscription_update_receipt("rejected", &bound.item_id, result.revision, &updated)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(library.state().await.unwrap(), before);
    drop(library);
    owner.close().await.unwrap();
}
