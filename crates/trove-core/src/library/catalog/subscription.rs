//! Synchronized subscription identity and intent on ordinary Catalog Items.
mod commands;
mod config;
pub use config::{
    IncludeTagMode, SubscriptionConfig, SubscriptionFilters, SubscriptionPrice, SubscriptionRating,
    SubscriptionRoute, TagMatch,
};

use super::{facts::SOURCE_PROVIDER, *};
use commands::SubscriptionWrite;
use config::{check_size, component, identifier, new_title};
use serde_json::{Map, Value};
use weft_core::items::{ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue};

pub const SUBSCRIPTION_TYPE: &str = "trove:subscription";
pub const SUBSCRIPTION_CONFIG_PROPERTY: &str = "trove:subscription_config";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

    fn properties(&self) -> Result<ItemProperties, ConnectError> {
        identifier(&self.external_id.namespace, 1024, "external ID namespace")?;
        identifier(&self.external_id.value, 2048, "external ID value")?;
        component(&self.source_provider, b"-_.", "source provider")?;
        self.config.validate()?;
        let config = serde_json::to_value(&self.config)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        let properties = [
            (EXTERNAL_ID_PROPERTY.into(), self.external_id.key()?.into()),
            (SOURCE_PROVIDER.into(), self.source_provider.clone().into()),
            (SUBSCRIPTION_CONFIG_PROPERTY.into(), config),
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
    pub subscription: SubscriptionDraft,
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
    let source_provider = item
        .properties
        .get(SOURCE_PROVIDER)
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let config = item
        .properties
        .get(SUBSCRIPTION_CONFIG_PROPERTY)
        .ok_or_else(invalid)?;
    let subscription = SubscriptionDraft {
        kind: kind(item)?,
        title: item.summary.title.clone(),
        external_id,
        source_provider: source_provider.to_owned(),
        config: serde_json::from_value(config.clone()).map_err(|_| invalid())?,
    };
    subscription.properties().map_err(|_| invalid())?;
    Ok(SubscriptionItem {
        item_id: item.summary.id.clone(),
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
fn config_edits(
    item: ItemRef,
    previous: Option<&Map<String, Value>>,
    fields: &Map<String, Value>,
) -> Vec<ItemMutation> {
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
    // Each edit has its own path/operand budget, all in the same Item command.
    edits
        .into_iter()
        .chain(growing)
        .map(|edit| ItemMutation::EditProperties {
            item: item.clone(),
            mutations: vec![edit],
        })
        .collect()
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
        let intent = self.subscription_intent(&command_id, "trove:subscription:ensure", &draft)?;
        self.subscription_command(intent, || self.prepare_binding(&draft))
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
                Ok(SubscriptionWrite::new(item, draft.clone(), mutations))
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
                    || item
                        .properties
                        .get(SOURCE_PROVIDER)
                        .is_some_and(|v| v.as_str() != Some(&draft.source_provider))
                {
                    return Err(ConnectError::failed_precondition(
                        "subscription identity conflicts with catalog binding",
                    ));
                }
                if has_type(&item, SUBSCRIPTION_TYPE) {
                    return Ok(SubscriptionWrite::existing(decode(&item)?, Vec::new()));
                }
                let id = &item.summary.id;
                let provider = properties[SOURCE_PROVIDER].clone();
                let config = properties[SUBSCRIPTION_CONFIG_PROPERTY].clone();
                item.properties
                    .insert(SOURCE_PROVIDER.into(), provider.clone());
                item.properties
                    .insert(SUBSCRIPTION_CONFIG_PROPERTY.into(), config.clone());
                item.summary.types.push(SUBSCRIPTION_TYPE.into());
                let item_ref = ItemRef::Id(id.clone());
                let mut mutations = vec![
                    ItemMutation::AddType {
                        item: item_ref.clone(),
                        type_id: SUBSCRIPTION_TYPE.into(),
                    },
                    ItemMutation::SetProperty {
                        item: item_ref.clone(),
                        key: SOURCE_PROVIDER.into(),
                        value: Some(provider),
                    },
                ];
                mutations.extend(config_edits(item_ref, None, config_fields(&config)?));
                Ok(SubscriptionWrite::existing(decode(&item)?, mutations))
            }
            _ => Err(ConnectError::failed_precondition(
                "ambiguous external subscription identity",
            )),
        }
    }

    pub async fn subscription(&self, item_id: String) -> Result<SubscriptionItem, ConnectError> {
        decode(&self.get(item_id).await?)
    }

    /// Apply the fields that changed on this replica. Moving an assignment requires
    /// a paused Item and permission from the workspace scheduler after its run drains.
    pub async fn update_subscription(
        &self,
        command_id: String,
        item_id: String,
        config: SubscriptionConfig,
        allow_reassignment: bool,
    ) -> Result<SubscriptionItem, ConnectError> {
        let intent = self.update_intent(&command_id, &item_id, &config)?;
        self.subscription_command(intent, || {
            self.prepare_config(&item_id, &config, allow_reassignment)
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
            let mut item = self.subscription(item_id.clone()).await?;
            let mut mutations = Vec::new();
            if item.subscription.config.enabled != enabled {
                item.subscription.config.enabled = enabled;
                item.subscription.validate()?;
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
            }
            Ok(SubscriptionWrite::existing(item, mutations))
        })
        .await
    }

    async fn prepare_config(
        &self,
        item_id: &str,
        config: &SubscriptionConfig,
        allow_reassignment: bool,
    ) -> Result<SubscriptionWrite, ConnectError> {
        config.validate()?;
        let mut item = self.get(item_id.to_owned()).await?;
        let mut current = decode(&item)?;
        let previous = &current.subscription.config;
        if previous == config {
            return Ok(SubscriptionWrite::existing(current, Vec::new()));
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
        let before = serde_json::to_value(previous)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        let value = serde_json::to_value(config)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        let changes = config_edits(
            ItemRef::Id(item_id.into()),
            Some(config_fields(&before)?),
            config_fields(&value)?,
        );
        item.properties
            .insert(SUBSCRIPTION_CONFIG_PROPERTY.into(), value);
        check_size(&item.properties)?;
        current.subscription.config = config.clone();
        Ok(SubscriptionWrite::existing(current, changes))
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
