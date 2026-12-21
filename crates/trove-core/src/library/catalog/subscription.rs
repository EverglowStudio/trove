//! Synchronized subscription identity and intent on ordinary Catalog Items.
mod commands;
mod config;
pub use config::{
    IncludeTagMode, ResolvedInitialWindow, SUBSCRIPTION_RUN_CONTEXT_KEY, SubscriptionConfig,
    SubscriptionFilters, SubscriptionInitialWindow, SubscriptionInitialWindowKind,
    SubscriptionPrice, SubscriptionRating, SubscriptionRoute, SubscriptionRunContext,
    SubscriptionVideoQuality, TagMatch, canonical_rfc3339_utc,
};

use super::{facts::SOURCE_PROVIDER, projection::PUBLICATION_PROVIDER, *};
use commands::SubscriptionWrite;
use config::{check_size, component, identifier, new_title};
use futures::{StreamExt, TryStreamExt, stream};
use serde_json::{Map, Value};
use weft_core::items::{ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue};

pub const SUBSCRIPTION_TYPE: &str = "trove:subscription";
pub const SUBSCRIPTION_CONFIG_PROPERTY: &str = "trove:subscription_config";
pub const SUBSCRIPTION_REVISION_PROPERTY: &str = "trove:subscription_revision";

const REVISION_HASH_BITS: u32 = 40;
const REVISION_HASH_MASK: u64 = (1u64 << REVISION_HASH_BITS) - 1;
const MAX_SUBSCRIPTION_REVISION_COUNTER: u64 = (1u64 << (64 - REVISION_HASH_BITS)) - 1;

pub(super) const fn default_revision_counter() -> u64 {
    1
}

/// Extract the monotonic edit counter encoded in the high bits of a CAS revision.
pub const fn subscription_revision_counter(revision: u64) -> u64 {
    revision >> REVISION_HASH_BITS
}

/// Derive a deterministic CAS revision from `(monotonic_counter, merged_config)` so
/// concurrent disconnected CRDT merges never collide with pre-merge revision tokens.
pub fn subscription_cas_revision(
    counter: u64,
    config: &SubscriptionConfig,
) -> Result<u64, ConnectError> {
    if !(1..=MAX_SUBSCRIPTION_REVISION_COUNTER).contains(&counter) {
        return Err(ConnectError::resource_exhausted(
            "subscription revision overflow",
        ));
    }
    let mut hasher = blake3::Hasher::new();
    serde_json::to_writer(&mut hasher, &("trove:subscription:cas-v1", counter, config))
        .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest.as_bytes()[..8]);
    let fingerprint = u64::from_le_bytes(bytes) & REVISION_HASH_MASK;
    Ok((counter << REVISION_HASH_BITS) | fingerprint)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionKind {
    PublicIdentity,
    Collection,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionDraft {
    pub kind: SubscriptionKind,
    pub title: String,
    pub external_id: ExternalId,
    pub source_provider: String,
    pub config: SubscriptionConfig,
}

impl SubscriptionDraft {
    /// Validate a proposed binding, including the whole encoded public property map.
    pub fn validate(&self) -> Result<(), ConnectError> {
        new_title(&self.title)?;
        self.properties().map(drop)
    }

    fn validate_fields(&self) -> Result<(), ConnectError> {
        identifier(&self.external_id.namespace, 1024, "external ID namespace")?;
        identifier(&self.external_id.value, 2048, "external ID value")?;
        let _ = self.external_id.key()?;
        component(&self.source_provider, b"-_.", "source provider")?;
        self.config.validate()
    }

    fn properties(&self) -> Result<ItemProperties, ConnectError> {
        self.validate_fields()?;
        let config = serde_json::to_value(&self.config)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        let properties = [
            (EXTERNAL_ID_PROPERTY.into(), self.external_id.key()?.into()),
            (SOURCE_PROVIDER.into(), self.source_provider.clone().into()),
            (SUBSCRIPTION_CONFIG_PROPERTY.into(), config),
            (
                SUBSCRIPTION_REVISION_PROPERTY.into(),
                default_revision_counter().into(),
            ),
        ]
        .into();
        check_size(&properties)?;
        Ok(properties)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionItem {
    pub item_id: String,
    #[serde(default)]
    pub revision: u64,
    pub subscription: SubscriptionDraft,
}

/// A bounded list of validated subscriptions in catalog cursor order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscriptionPage {
    pub entries: Vec<SubscriptionItem>,
    pub through: String,
    pub has_more: bool,
}

fn has_type(item: &Item, name: &str) -> bool {
    item.summary.types.iter().any(|ty| ty == name)
}

fn kind(item: &Item) -> Result<SubscriptionKind, ConnectError> {
    if item.summary.kind != ItemContentKind::Metadata || !item.summary.alive {
        return Err(ConnectError::failed_precondition(
            "subscription requires live Metadata",
        ));
    }
    match (
        has_type(item, PUBLIC_IDENTITY_TYPE),
        has_type(item, AUTHOR_TYPE),
    ) {
        (true, true) => Ok(SubscriptionKind::PublicIdentity),
        (false, false) if has_type(item, SUBSCRIPTION_TYPE) => Ok(SubscriptionKind::Collection),
        _ => Err(ConnectError::failed_precondition(
            "incompatible subscription identity types",
        )),
    }
}

fn stored_provider_value(item: &Item) -> Option<&Value> {
    item.properties
        .get(PUBLICATION_PROVIDER)
        .or_else(|| item.properties.get(SOURCE_PROVIDER))
}

fn decode(item: &Item) -> Result<SubscriptionItem, ConnectError> {
    if !item.summary.alive || !has_type(item, SUBSCRIPTION_TYPE) {
        return Err(ConnectError::not_found("subscription item not found"));
    }
    let invalid = || ConnectError::failed_precondition("invalid stored subscription");
    check_size(&item.properties)?;
    let key = item
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let (namespace, value) = serde_json::from_str(key).map_err(|_| invalid())?;
    let external_id = ExternalId { namespace, value };
    if external_id.key().map_err(|_| invalid())? != key {
        return Err(invalid());
    }
    let source_provider = stored_provider_value(item)
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let config = item
        .properties
        .get(SUBSCRIPTION_CONFIG_PROPERTY)
        .ok_or_else(invalid)?;
    let counter = match item.properties.get(SUBSCRIPTION_REVISION_PROPERTY) {
        None => default_revision_counter(),
        Some(value) => value
            .as_u64()
            .filter(|&revision| (1..=MAX_SUBSCRIPTION_REVISION_COUNTER).contains(&revision))
            .ok_or_else(invalid)?,
    };
    let subscription = SubscriptionDraft {
        kind: kind(item)?,
        title: item.summary.title.clone(),
        external_id,
        source_provider: source_provider.to_owned(),
        config: serde_json::from_value(config.clone()).map_err(|_| invalid())?,
    };
    // Validate field invariants against the already-checked stored property map
    // without synthesizing an extra revision property on legacy v17 items.
    subscription.validate_fields().map_err(|_| invalid())?;
    let revision =
        subscription_cas_revision(counter, &subscription.config).map_err(|_| invalid())?;
    Ok(SubscriptionItem {
        item_id: item.summary.id.clone(),
        revision,
        subscription,
    })
}

fn config_fields(value: &Value) -> Result<&Map<String, Value>, ConnectError> {
    value
        .as_object()
        .ok_or_else(|| ConnectError::internal("subscription config must serialize as an object"))
}

/// Each top-level field has its own register in the same mergeable map on every replica.
/// Filters and route choices are each replaced as a complete public value.
fn config_edits_split(
    item: ItemRef,
    previous: Option<&Map<String, Value>>,
    fields: &Map<String, Value>,
) -> (Vec<ItemMutation>, Vec<ItemMutation>) {
    let path = vec![ItemPropertyPathSegment::Key(
        SUBSCRIPTION_CONFIG_PROPERTY.into(),
    )];
    let mut edits = Vec::new();
    if let Some(previous) = previous {
        for key in previous.keys().filter(|key| !fields.contains_key(*key)) {
            edits.push(ItemPropertyMutation::MapDelete {
                path: path.clone(),
                key: key.clone(),
            });
        }
    } else {
        edits.push(ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: SUBSCRIPTION_CONFIG_PROPERTY.into(),
            value: ItemPropertyValue::Json(Value::Object(Map::new())),
        });
    }

    let mut growing = Vec::new();
    for (key, value) in fields {
        let old = previous.and_then(|fields| fields.get(key));
        if old == Some(value) {
            continue;
        }
        let set = ItemPropertyMutation::MapSet {
            path: path.clone(),
            key: key.clone(),
            value: ItemPropertyValue::Atomic(value.clone()),
        };
        // Weft checks the projected size after each edit. Free space before growing
        // another field when both the previous and the final configs are at the limit.
        if old.is_some_and(|old| value.to_string().len() <= old.to_string().len()) {
            edits.push(set);
        } else {
            growing.push(set);
        }
    }
    let wrap = |list: Vec<ItemPropertyMutation>| {
        list.into_iter()
            .map(|edit| ItemMutation::EditProperties {
                item: item.clone(),
                mutations: vec![edit],
            })
            .collect()
    };
    // Each edit has its own path/operand budget, all in the same Item command.
    (wrap(edits), wrap(growing))
}

fn config_edits(
    item: ItemRef,
    previous: Option<&Map<String, Value>>,
    fields: &Map<String, Value>,
) -> Vec<ItemMutation> {
    let (mut edits, growing) = config_edits_split(item, previous, fields);
    edits.extend(growing);
    edits
}

impl Catalog<'_> {
    /// Get or create by the same exact ExternalId used by public identity projection.
    /// Binding preserves the existing identity's title, assertions and properties.
    /// Each new command sees the current configuration. Replaying a command returns
    /// its original binding and configuration, even after later edits.
    pub async fn ensure_subscription(
        &self,
        command_id: String,
        draft: SubscriptionDraft,
    ) -> Result<SubscriptionItem, ConnectError> {
        self.ensure_subscription_outcome(command_id, draft)
            .await
            .map(|(item, _)| item)
    }

    /// Same as `ensure_subscription`, additionally returning whether this command
    /// created/bound the subscription (`true`) or reused an existing subscription (`false`).
    pub async fn ensure_subscription_outcome(
        &self,
        command_id: String,
        draft: SubscriptionDraft,
    ) -> Result<(SubscriptionItem, bool), ConnectError> {
        let intent = self.subscription_intent(&command_id, "trove:subscription:ensure", &draft)?;
        self.subscription_command_outcome(intent, || self.prepare_binding(&draft))
            .await
    }

    /// Look up an already-committed `ensure_subscription` receipt by the caller's
    /// raw request payload, independent of dynamic plugin defaults.
    pub async fn subscription_ensure_receipt(
        &self,
        command_id: &str,
        requested: &SubscriptionDraft,
    ) -> Result<Option<SubscriptionItem>, ConnectError> {
        let intent =
            self.subscription_intent(command_id, "trove:subscription:ensure", requested)?;
        Ok(self
            .subscription_receipt_outcome(&intent)
            .await?
            .map(|(item, _)| item))
    }

    /// Ensure a subscription whose idempotency digest binds `requested` while a
    /// fresh creation applies `resolved` (e.g., manifest default `initial_window`).
    pub async fn ensure_subscription_with_defaults(
        &self,
        command_id: String,
        requested: &SubscriptionDraft,
        resolved: SubscriptionDraft,
    ) -> Result<SubscriptionItem, ConnectError> {
        let intent =
            self.subscription_intent(&command_id, "trove:subscription:ensure", requested)?;
        self.subscription_command(intent, || self.prepare_binding(&resolved))
            .await
    }

    /// Ensure a subscription returning `(item, created)` whose idempotency digest
    /// binds `requested` while a fresh creation applies `resolved` defaults.
    pub async fn ensure_subscription_outcome_with_defaults(
        &self,
        command_id: String,
        requested: &SubscriptionDraft,
        resolved: SubscriptionDraft,
    ) -> Result<(SubscriptionItem, bool), ConnectError> {
        let intent =
            self.subscription_intent(&command_id, "trove:subscription:ensure", requested)?;
        self.subscription_command_outcome(intent, || self.prepare_binding(&resolved))
            .await
    }

    async fn prepare_binding(
        &self,
        draft: &SubscriptionDraft,
    ) -> Result<SubscriptionWrite, ConnectError> {
        let mut properties = draft.properties()?;
        let facets = [PUBLIC_IDENTITY_TYPE, SUBSCRIPTION_TYPE].map(|ty| {
            ItemFilter {
                types: vec![ty.into()],
                properties: Vec::new(),
            }
            .into()
        });
        let page = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::And {
                        predicates: vec![
                            external_id_filter(&draft.external_id)?.into(),
                            ItemPredicate::Or {
                                predicates: facets.into(),
                            },
                        ],
                    },
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await?;
        match page.entries.as_slice() {
            [] => {
                new_title(&draft.title)?;
                let mut types = vec![CATALOG_TYPE.into(), SUBSCRIPTION_TYPE.into()];
                if draft.kind == SubscriptionKind::PublicIdentity {
                    types.extend([PUBLIC_IDENTITY_TYPE.into(), AUTHOR_TYPE.into()]);
                }
                let item = ItemRef::Temp("subscription".into());
                let fields = config_edits(
                    item.clone(),
                    None,
                    config_fields(&properties[SUBSCRIPTION_CONFIG_PROPERTY])?,
                );
                properties.remove(SUBSCRIPTION_CONFIG_PROPERTY);
                let mut mutations = vec![ItemMutation::Create {
                    temp_id: "subscription".into(),
                    kind: ItemContentKind::Metadata,
                    types,
                    title: draft.title.clone(),
                    properties,
                    file: None,
                }];
                mutations.extend(fields);
                Ok(SubscriptionWrite::new(
                    item,
                    subscription_cas_revision(default_revision_counter(), &draft.config)?,
                    true,
                    draft.clone(),
                    mutations,
                ))
            }
            [entry] => {
                let mut item = self.get(entry.item.id.clone()).await?;
                if item.properties.get(EXTERNAL_ID_PROPERTY) != properties.get(EXTERNAL_ID_PROPERTY)
                {
                    return Err(ConnectError::aborted(
                        "catalog identity changed during lookup",
                    ));
                }
                if kind(&item)? != draft.kind
                    || stored_provider_value(&item)
                        .is_some_and(|v| v.as_str() != Some(&draft.source_provider))
                {
                    return Err(ConnectError::failed_precondition(
                        "subscription identity conflicts with catalog binding",
                    ));
                }
                if has_type(&item, SUBSCRIPTION_TYPE) {
                    return Ok(SubscriptionWrite::existing(
                        decode(&item)?,
                        false,
                        Vec::new(),
                    ));
                }
                let id = &item.summary.id;
                let config = properties[SUBSCRIPTION_CONFIG_PROPERTY].clone();
                let revision = Value::from(default_revision_counter());
                let set_source_provider = !item.properties.contains_key(SOURCE_PROVIDER);
                if set_source_provider {
                    item.properties
                        .insert(SOURCE_PROVIDER.into(), properties[SOURCE_PROVIDER].clone());
                }
                item.properties
                    .insert(SUBSCRIPTION_CONFIG_PROPERTY.into(), config.clone());
                item.properties
                    .insert(SUBSCRIPTION_REVISION_PROPERTY.into(), revision.clone());
                item.summary.types.push(SUBSCRIPTION_TYPE.into());
                let item_ref = ItemRef::Id(id.clone());
                let mut mutations = vec![ItemMutation::AddType {
                    item: item_ref.clone(),
                    type_id: SUBSCRIPTION_TYPE.into(),
                }];
                if set_source_provider {
                    mutations.push(ItemMutation::SetProperty {
                        item: item_ref.clone(),
                        key: SOURCE_PROVIDER.into(),
                        value: Some(properties[SOURCE_PROVIDER].clone()),
                    });
                }
                mutations.push(ItemMutation::SetProperty {
                    item: item_ref.clone(),
                    key: SUBSCRIPTION_REVISION_PROPERTY.into(),
                    value: Some(revision),
                });
                mutations.extend(config_edits(item_ref, None, config_fields(&config)?));
                Ok(SubscriptionWrite::existing(decode(&item)?, true, mutations))
            }
            _ => Err(ConnectError::failed_precondition(
                "ambiguous external subscription identity",
            )),
        }
    }

    pub async fn subscription(&self, item_id: String) -> Result<SubscriptionItem, ConnectError> {
        decode(&self.get(item_id).await?)
    }

    /// Apply the fields that changed on this replica with atomic revision CAS.
    /// Moving an assignment requires a paused Item and permission from the
    /// workspace scheduler after its run drains.
    pub async fn update_subscription(
        &self,
        command_id: String,
        item_id: String,
        expected_revision: u64,
        config: SubscriptionConfig,
        allow_reassignment: bool,
    ) -> Result<SubscriptionItem, ConnectError> {
        self.update_subscription_with_intent(
            command_id,
            item_id,
            expected_revision,
            &config,
            config.clone(),
            allow_reassignment,
        )
        .await
    }

    /// Apply `effective` config while binding the idempotency digest to `requested`
    /// (for example, preserving canonical committed filter representation on no-op
    /// filter reorderings).
    pub async fn update_subscription_with_intent(
        &self,
        command_id: String,
        item_id: String,
        expected_revision: u64,
        requested: &SubscriptionConfig,
        effective: SubscriptionConfig,
        allow_reassignment: bool,
    ) -> Result<SubscriptionItem, ConnectError> {
        let intent = self.update_intent(&command_id, &item_id, expected_revision, requested)?;
        self.subscription_command(intent, || {
            self.prepare_config(&item_id, expected_revision, &effective, allow_reassignment)
        })
        .await
    }

    /// Replay by the intended toggle alone, irrespective of intervening config edits.
    pub async fn set_subscription_enabled(
        &self,
        command_id: String,
        item_id: String,
        enabled: bool,
    ) -> Result<SubscriptionItem, ConnectError> {
        let intent = self.subscription_intent(
            &command_id,
            "trove:subscription:set-enabled",
            &(&item_id, enabled),
        )?;
        self.subscription_command(intent, || async {
            let mut raw = self.get(item_id.clone()).await?;
            let mut item = decode(&raw)?;
            let mut mutations = Vec::new();
            if item.subscription.config.enabled != enabled {
                let next_counter = subscription_revision_counter(item.revision)
                    .checked_add(1)
                    .filter(|&c| c <= MAX_SUBSCRIPTION_REVISION_COUNTER)
                    .ok_or_else(|| {
                        ConnectError::resource_exhausted("subscription revision overflow")
                    })?;
                item.subscription.config.enabled = enabled;
                item.revision = subscription_cas_revision(next_counter, &item.subscription.config)?;
                item.subscription.validate_fields()?;
                let value = serde_json::to_value(&item.subscription.config).map_err(|_| {
                    ConnectError::invalid_argument("invalid subscription configuration")
                })?;
                raw.properties
                    .insert(SUBSCRIPTION_CONFIG_PROPERTY.into(), value);
                raw.properties
                    .insert(SUBSCRIPTION_REVISION_PROPERTY.into(), next_counter.into());
                check_size(&raw.properties)?;
                mutations.push(ItemMutation::EditProperties {
                    item: ItemRef::Id(item_id.clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![ItemPropertyPathSegment::Key(
                            SUBSCRIPTION_CONFIG_PROPERTY.into(),
                        )],
                        key: "enabled".into(),
                        value: ItemPropertyValue::Atomic(enabled.into()),
                    }],
                });
                mutations.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: SUBSCRIPTION_REVISION_PROPERTY.into(),
                    value: Some(next_counter.into()),
                });
            }
            Ok(SubscriptionWrite::existing(item, false, mutations))
        })
        .await
    }

    async fn prepare_config(
        &self,
        item_id: &str,
        expected_revision: u64,
        config: &SubscriptionConfig,
        allow_reassignment: bool,
    ) -> Result<SubscriptionWrite, ConnectError> {
        config.validate()?;
        let mut item = self.get(item_id.to_owned()).await?;
        let mut current = decode(&item)?;
        if current.revision != expected_revision {
            return Err(ConnectError::aborted(
                "subscription config revision conflict",
            ));
        }
        let previous = &current.subscription.config;
        if previous == config {
            return Ok(SubscriptionWrite::existing(current, false, Vec::new()));
        }
        if previous.execution_node_id != config.execution_node_id {
            if !allow_reassignment {
                return Err(ConnectError::aborted(
                    "reassignment requires the workspace scheduler and a drained run",
                ));
            }
            if previous.enabled {
                return Err(ConnectError::failed_precondition(
                    "pause and drain before changing the execution node",
                ));
            }
        }
        let next_counter = subscription_revision_counter(current.revision)
            .checked_add(1)
            .filter(|&c| c <= MAX_SUBSCRIPTION_REVISION_COUNTER)
            .ok_or_else(|| ConnectError::resource_exhausted("subscription revision overflow"))?;
        let next_revision = subscription_cas_revision(next_counter, config)?;
        let before = serde_json::to_value(previous)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        let value = serde_json::to_value(config)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        let (mut changes, growing) = config_edits_split(
            ItemRef::Id(item_id.into()),
            Some(config_fields(&before)?),
            config_fields(&value)?,
        );
        changes.push(ItemMutation::SetProperty {
            item: ItemRef::Id(item_id.into()),
            key: SUBSCRIPTION_REVISION_PROPERTY.into(),
            value: Some(next_counter.into()),
        });
        changes.extend(growing);
        item.properties
            .insert(SUBSCRIPTION_CONFIG_PROPERTY.into(), value);
        item.properties
            .insert(SUBSCRIPTION_REVISION_PROPERTY.into(), next_counter.into());
        check_size(&item.properties)?;
        current.revision = next_revision;
        current.subscription.config = config.clone();
        Ok(SubscriptionWrite::existing(current, false, changes))
    }

    /// Read full items in a bounded window. A serial loop can wait behind a
    /// long graph scan once per item. Selected properties alone would lose
    /// the size check on the whole map after a concurrent metadata merge.
    pub async fn subscription_page(
        &self,
        after: String,
        limit: u32,
    ) -> Result<SubscriptionPage, ConnectError> {
        let page = self.subscriptions(after, limit).await?;
        let entries = stream::iter(page.entries)
            .map(|entry| self.subscription(entry.item.id))
            .buffered(16)
            .try_collect()
            .await?;
        Ok(SubscriptionPage {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    pub async fn subscriptions(&self, after: String, limit: u32) -> Result<ItemList, ConnectError> {
        self.library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![CATALOG_TYPE.into(), SUBSCRIPTION_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                limit,
            )
            .await
    }
}
