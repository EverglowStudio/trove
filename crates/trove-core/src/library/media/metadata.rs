//! User-selected scraper results. Manual locks and writes are owned by Catalog.
use super::*;
use catalog::projection::{WorkMetadataPatch, WorkMetadataPatchResult};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

const TITLE_ORIGIN: &str = "trove:media_title_origin";
const SUMMARY_ORIGIN: &str = "trove:media_summary_origin";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaMetadata {
    pub provider: String,
    pub revision: String,
    pub title: Option<String>,
    pub summary: Option<String>,
}

/// Provider names in decreasing priority. Omitted providers cannot supply that field.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataPriority {
    pub title: Vec<String>,
    pub summary: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataOrigin {
    pub provider: String,
    pub revision: String,
    digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaCredits {
    pub title: Option<MetadataOrigin>,
    pub summary: Option<MetadataOrigin>,
}

fn digest(text: &str) -> String {
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

fn origin(item: &Item, key: &str, text: &str) -> Result<Option<MetadataOrigin>, ConnectError> {
    let Some(raw) = item.properties.get(key) else {
        return Ok(None);
    };
    let stored: MetadataOrigin = serde_json::from_value(raw.clone())
        .map_err(|_| ConnectError::failed_precondition("invalid metadata origin"))?;
    // An independent manual edit must never inherit a scraper's credit.
    Ok((stored.digest == digest(text)).then_some(stored))
}

impl MediaLibrary<'_> {
    pub(super) async fn initialize_metadata(&self) -> Result<(), ConnectError> {
        let mut schema = SchemaSet::new("trove:media:origins:v1");
        for key in [TITLE_ORIGIN, SUMMARY_ORIGIN] {
            schema.property(
                key,
                ItemSchemaValueType::Object,
                ItemSchemaCardinality::One,
                false,
            );
        }
        self.0
            .client
            .item_apply(schema.command(self.0.space())?)
            .await?;
        Ok(())
    }

    pub async fn metadata_credits(&self, work_id: &str) -> Result<MediaCredits, ConnectError> {
        let item = self.0.catalog().get(work_id.into()).await?;
        let summary = item
            .properties
            .get(facts::SUMMARY_PROPERTY)
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        Ok(MediaCredits {
            title: origin(&item, TITLE_ORIGIN, &item.summary.title)?,
            summary: origin(&item, SUMMARY_ORIGIN, summary)?,
        })
    }

    /// Apply only explicitly approved candidates, one per provider. The caller
    /// resolves ambiguous matches before calling this method. No automatic overwrite.
    pub async fn apply_metadata(
        &self,
        work_id: &str,
        candidates: &[MediaMetadata],
        priority: &MetadataPriority,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        let mut providers = std::collections::BTreeMap::new();
        for candidate in candidates {
            identifier(&candidate.provider)?;
            identifier(&candidate.revision)?;
            if providers.insert(&candidate.provider, candidate).is_some() {
                return Err(ConnectError::invalid_argument(
                    "ambiguous media metadata provider",
                ));
            }
        }
        let version = self.0.state().await?.applied_version;
        let item = self.0.catalog().get(work_id.into()).await?;
        let locked = facts::read_locked_fields(&item);
        let mut mutations = vec![];
        let mut select = |field: &str,
                          key: &str,
                          order: &[String],
                          get: fn(&MediaMetadata) -> Option<&String>|
         -> Option<String> {
            for name in order {
                let Some(candidate) = providers.get(name) else {
                    continue;
                };
                let Some(text) = get(candidate).filter(|v| !v.trim().is_empty()) else {
                    continue;
                };
                if !facts::is_field_locked(&locked, field) {
                    let source = serde_json::json!(MetadataOrigin {
                        provider: name.clone(),
                        revision: candidate.revision.clone(),
                        digest: digest(text)
                    });
                    if item.properties.get(key) != Some(&source) {
                        mutations.push(ItemMutation::EditProperties {
                            item: ItemRef::Id(work_id.into()),
                            mutations: vec![ItemPropertyMutation::MapSet {
                                path: vec![],
                                key: key.into(),
                                value: ItemPropertyValue::Atomic(source),
                            }],
                        });
                    }
                }
                return Some(text.clone());
            }
            None
        };
        let patch = WorkMetadataPatch {
            title: select("title", TITLE_ORIGIN, &priority.title, |c| c.title.as_ref()),
            summary: select("summary", SUMMARY_ORIGIN, &priority.summary, |c| {
                c.summary.as_ref()
            }),
            ..Default::default()
        };
        if patch
            .summary
            .as_ref()
            .is_some_and(|v| v.len() > facts::MAX_SUMMARY_BYTES)
        {
            return Err(ConnectError::invalid_argument(
                "media summary exceeds inline limit",
            ));
        }
        self.0
            .catalog()
            .patch_work_metadata_with_extra_mutations(
                work_id,
                &patch,
                mutations,
                Some(version),
                None,
            )
            .await
    }
}
