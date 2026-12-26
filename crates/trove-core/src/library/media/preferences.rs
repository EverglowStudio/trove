//! Synced wishes only. Local installation, approval and credentials live outside the graph.
use super::*;
use std::collections::BTreeMap;
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

const PREFERENCE: &str = "trove:media_preference";
const VALUE: &str = "trove:media_preference_value";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginReference {
    pub id: String,
    pub version: String,
    pub digest: String,
    pub repository: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
enum Preference {
    Plugin(PluginReference),
    Priority(MetadataPriority),
}

fn public_id(id: &str) -> Result<(), ConnectError> {
    identifier(id)?;
    if id.contains(':') || !id.is_ascii() {
        return Err(ConnectError::invalid_argument("invalid plugin identifier"));
    }
    facts::validate_replay_public_text(id, "plugin identifier")
}

impl Preference {
    fn key(&self) -> Result<String, ConnectError> {
        match self {
            Self::Plugin(p) => {
                public_id(&p.id)?;
                public_id(&p.version)?;
                let invalid = || ConnectError::invalid_argument("invalid public plugin reference");
                if blake3::Hash::from_hex(&p.digest).is_err() {
                    return Err(invalid());
                }
                facts::validate_replay_public_url(&p.repository, "plugin repository")?;
                let url = url::Url::parse(&p.repository).map_err(|_| invalid())?;
                let domain = url.domain().ok_or_else(invalid)?;
                if url.scheme() != "https"
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || !domain.contains('.')
                    || domain.ends_with('.')
                    || [".local", ".localhost", ".internal", ".lan", ".home.arpa"]
                        .iter()
                        .any(|suffix| domain.ends_with(suffix))
                    || p.repository.contains(['@', '%', '\\'])
                    || !url
                        .path()
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_./".contains(&c))
                    || (p.repository != url.as_str()
                        && format!("{}/", p.repository) != url.as_str())
                {
                    return Err(invalid());
                }
                Ok(format!("plugin:{}", p.id))
            }
            Self::Priority(priority) => {
                for list in [&priority.title, &priority.summary] {
                    let mut seen = std::collections::BTreeSet::new();
                    if list.len() > 32 {
                        return Err(ConnectError::invalid_argument(
                            "too many metadata providers",
                        ));
                    }
                    for provider in list {
                        public_id(provider)?;
                        if !seen.insert(provider) {
                            return Err(ConnectError::invalid_argument(
                                "duplicate metadata provider",
                            ));
                        }
                    }
                }
                Ok("priority".into())
            }
        }
    }
}

impl MediaLibrary<'_> {
    pub(super) async fn initialize_preferences(&self) -> Result<(), ConnectError> {
        let mut schema = SchemaSet::new("trove:media:preferences:v1");
        schema.item_type(PREFERENCE).property(
            VALUE,
            ItemSchemaValueType::Object,
            ItemSchemaCardinality::One,
            false,
        );
        self.0
            .client
            .item_apply(schema.command(self.0.space())?)
            .await?;
        Ok(())
    }

    async fn preferences(
        &self,
    ) -> Result<BTreeMap<String, Vec<(String, Preference)>>, ConnectError> {
        let mut grouped = BTreeMap::new();
        let entries = self
            .entries(
                ItemQueryScope::All,
                ItemFilter {
                    types: vec![PREFERENCE.into()],
                    properties: vec![],
                }
                .into(),
            )
            .await?;
        for entry in entries {
            let item = self.0.get(entry.item.id).await?;
            let invalid = || ConnectError::failed_precondition("invalid media preference");
            let value: Preference =
                serde_json::from_value(item.properties.get(VALUE).ok_or_else(invalid)?.clone())
                    .map_err(|_| invalid())?;
            grouped
                .entry(value.key()?)
                .or_insert_with(Vec::new)
                .push((item.summary.id, value));
        }
        // Concurrent first writes can create separate Items. All replicas
        // choose the same root and the next explicit edit retires duplicates.
        for values in grouped.values_mut() {
            values.sort_by(|a, b| b.0.cmp(&a.0));
        }
        Ok(grouped)
    }

    async fn edit_preference(
        &self,
        key: String,
        value: Option<Preference>,
    ) -> Result<(), ConnectError> {
        let state = self.0.state().await?;
        let mut existing = self
            .preferences()
            .await?
            .remove(&key)
            .unwrap_or_default()
            .into_iter();
        let mut batch = vec![];
        if let Some(value) = value {
            let value = serde_json::json!(value);
            if let Some((id, old)) = existing.next() {
                if serde_json::json!(old) != value {
                    batch.push(ItemMutation::EditProperties {
                        item: ItemRef::Id(id),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: vec![],
                            key: VALUE.into(),
                            value: ItemPropertyValue::Atomic(value),
                        }],
                    });
                }
            } else {
                batch.push(ItemMutation::InitialAtomicProperties {
                    keys: [VALUE.into()].into(),
                });
                batch.push(ItemMutation::Create {
                    temp_id: "preference".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![PREFERENCE.into()],
                    title: key,
                    properties: [(VALUE.into(), value)].into(),
                    file: None,
                });
            }
        }
        batch.extend(existing.map(|(id, _)| ItemMutation::Delete {
            item: ItemRef::Id(id),
        }));
        if !batch.is_empty() {
            self.write(state, batch).await?;
        }
        Ok(())
    }

    pub async fn put_plugin(&self, reference: &PluginReference) -> Result<(), ConnectError> {
        let value = Preference::Plugin(reference.clone());
        self.edit_preference(value.key()?, Some(value)).await
    }
    pub async fn remove_plugin(&self, id: &str) -> Result<(), ConnectError> {
        public_id(id)?;
        self.edit_preference(format!("plugin:{id}"), None).await
    }
    pub async fn plugins(&self) -> Result<Vec<PluginReference>, ConnectError> {
        Ok(self
            .preferences()
            .await?
            .into_values()
            .filter_map(|v| match v.into_iter().next()?.1 {
                Preference::Plugin(p) => Some(p),
                _ => None,
            })
            .collect())
    }
    pub async fn set_metadata_priority(
        &self,
        priority: &MetadataPriority,
    ) -> Result<(), ConnectError> {
        let value = Preference::Priority(priority.clone());
        self.edit_preference(value.key()?, Some(value)).await
    }
    pub async fn metadata_priority(&self) -> Result<MetadataPriority, ConnectError> {
        Ok(self
            .preferences()
            .await?
            .remove("priority")
            .and_then(|v| match v.into_iter().next()?.1 {
                Preference::Priority(p) => Some(p),
                _ => None,
            })
            .unwrap_or_default())
    }
}
