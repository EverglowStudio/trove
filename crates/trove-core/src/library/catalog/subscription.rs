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
use serde_json::Value;
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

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

fn set_config(item: &str, config: Value) -> ItemMutation {
    ItemMutation::EditProperties {
        item: ItemRef::Id(item.into()),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: SUBSCRIPTION_CONFIG_PROPERTY.into(),
            value: ItemPropertyValue::Atomic(config),
        }],
    }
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
        let properties = draft.properties()?;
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
                Ok(SubscriptionWrite::new(
                    ItemRef::Temp("subscription".into()),
                    draft.clone(),
                    vec![
                        ItemMutation::InitialAtomicProperties {
                            keys: [SUBSCRIPTION_CONFIG_PROPERTY.into()].into(),
                        },
                        ItemMutation::Create {
                            temp_id: "subscription".into(),
                            kind: ItemContentKind::Metadata,
                            types,
                            title: draft.title.clone(),
                            properties,
                            file: None,
                        },
                    ],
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
                Ok(SubscriptionWrite::existing(
                    decode(&item)?,
                    vec![
                        ItemMutation::AddType {
                            item: ItemRef::Id(id.clone()),
                            type_id: SUBSCRIPTION_TYPE.into(),
                        },
                        ItemMutation::SetProperty {
                            item: ItemRef::Id(id.clone()),
                            key: SOURCE_PROVIDER.into(),
                            value: Some(provider),
                        },
                        set_config(id, config),
                    ],
                ))
            }
            _ => Err(ConnectError::failed_precondition(
                "ambiguous external subscription identity",
            )),
        }
    }

    pub async fn subscription(&self, item_id: String) -> Result<SubscriptionItem, ConnectError> {
        decode(&self.get(item_id).await?)
    }

    /// Replace one atomic configuration register. Moving an assignment requires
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
            if previous.enabled || config.enabled {
                return Err(ConnectError::failed_precondition(
                    "pause and drain before changing the execution node",
                ));
            }
        }
        let value = serde_json::to_value(config)
            .map_err(|_| ConnectError::invalid_argument("invalid subscription configuration"))?;
        item.properties
            .insert(SUBSCRIPTION_CONFIG_PROPERTY.into(), value.clone());
        check_size(&item.properties)?;
        current.subscription.config = config.clone();
        Ok(SubscriptionWrite::existing(
            current,
            vec![set_config(item_id, value)],
        ))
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
