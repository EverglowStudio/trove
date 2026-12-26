//! Explicitly approved metadata. Locks, validation and atomic patches belong to Catalog.
use super::*;
use catalog::projection::{WorkMetadataPatch, WorkMetadataPatchResult};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

mod revision;
pub use revision::MetadataUndo;
use revision::{Revision, atomic};

const TITLE_ORIGIN: &str = "trove:media_title_origin";
const SUMMARY_ORIGIN: &str = "trove:media_summary_origin";
pub const NFO_PROVIDER: &str = "local.nfo";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaMetadata {
    pub provider: String,
    pub revision: String,
    pub title: Option<String>,
    pub summary: Option<String>,
}

impl MediaMetadata {
    /// Parse bytes already selected by the caller. No path, URL or art reference
    /// is opened or returned. Catalog enforces its XML and public-text budgets.
    pub fn from_nfo(bytes: &[u8]) -> Result<Self, ConnectError> {
        let parsed = catalog::sidecar::parse_nfo(bytes)
            .map_err(|_| ConnectError::invalid_argument("invalid or oversized NFO"))?;
        if !matches!(
            parsed.ext.get("nfo_root").and_then(|v| v.as_str()),
            Some("movie" | "tvshow" | "episodedetails" | "musicvideo")
        ) || (parsed.title.is_none() && parsed.summary.is_none())
        {
            return Err(ConnectError::invalid_argument("unsupported or empty NFO"));
        }
        Ok(Self {
            provider: NFO_PROVIDER.into(),
            revision: blake3::hash(bytes).to_hex().to_string(),
            title: parsed.title,
            summary: parsed.summary,
        })
    }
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
    pub command_id: String,
    digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaCredits {
    pub title: Option<MetadataOrigin>,
    pub summary: Option<MetadataOrigin>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataField {
    Title,
    Summary,
}

impl MetadataField {
    fn name(self) -> &'static str {
        match self {
            Self::Title => "title",
            Self::Summary => "summary",
        }
    }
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

fn summary(item: &Item) -> Option<&str> {
    item.properties
        .get(facts::SUMMARY_PROPERTY)
        .and_then(|v| v.as_str())
}

impl MediaCredits {
    /// Use the same snapshot for text, locks and attribution.
    pub fn from_work(item: &Item) -> Result<Self, ConnectError> {
        Ok(Self {
            title: origin(item, TITLE_ORIGIN, &item.summary.title)?,
            summary: origin(item, SUMMARY_ORIGIN, summary(item).unwrap_or_default())?,
        })
    }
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
        self.0
            .client
            .item_apply(revision::schema().command(self.0.space())?)
            .await?;
        Ok(())
    }

    pub async fn metadata_credits(&self, work_id: &str) -> Result<MediaCredits, ConnectError> {
        let item = self.0.catalog().get(work_id.into()).await?;
        MediaCredits::from_work(&item)
    }

    /// Only a direct user edit may override an existing lock. A lock-only
    /// operation preserves the original batch and its undo eligibility.
    pub async fn edit_metadata_field(
        &self,
        work_id: &str,
        field: MetadataField,
        value: Option<String>,
        locked: bool,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        let version = self.0.state().await?.applied_version;
        let mut patch = WorkMetadataPatch::default();
        if locked {
            patch.lock_fields.push(field.name().into());
        } else {
            patch.unlock_fields.push(field.name().into());
        }
        let mut extra = vec![];
        if let Some(text) = value {
            patch.force_locked = true;
            let key = match field {
                MetadataField::Title => {
                    patch.title = Some(text);
                    TITLE_ORIGIN
                }
                MetadataField::Summary => {
                    if text.len() > facts::MAX_SUMMARY_BYTES {
                        return Err(ConnectError::invalid_argument(
                            "media summary exceeds inline limit",
                        ));
                    }
                    patch.summary = Some(text);
                    SUMMARY_ORIGIN
                }
            };
            let item = self.0.catalog().get(work_id.to_owned()).await?;
            if item.properties.contains_key(key) {
                extra.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(work_id.into()),
                    key: key.into(),
                    value: None,
                });
            }
        }
        Box::pin(self.0.catalog().patch_work_metadata_with_extra_mutations(
            work_id,
            &patch,
            extra,
            Some(version),
            None,
        ))
        .await
    }

    /// Read this workspace's selection and commit against the same graph version.
    /// An empty priority list authorizes no provider for that field.
    pub async fn apply_library_metadata(
        &self,
        work_id: &str,
        candidates: &[MediaMetadata],
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        let version = self.0.state().await?.applied_version;
        let priority = self.metadata_priority().await?;
        self.apply_at(work_id, candidates, &priority, version).await
    }

    /// Apply only explicitly approved candidates, one per provider. The caller
    /// resolves ambiguous matches before calling this method. No automatic overwrite.
    pub async fn apply_metadata(
        &self,
        work_id: &str,
        candidates: &[MediaMetadata],
        priority: &MetadataPriority,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        let version = self.0.state().await?.applied_version;
        self.apply_at(work_id, candidates, priority, version).await
    }

    async fn apply_at(
        &self,
        work_id: &str,
        candidates: &[MediaMetadata],
        priority: &MetadataPriority,
        version: ItemVersion,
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
        let item = self.0.catalog().get(work_id.into()).await?;
        let locked = facts::read_locked_fields(&item);
        let mut mutations = vec![];
        let command = Uuid::now_v7().to_string();
        let mut record = Revision::new(work_id);
        let mut patch = WorkMetadataPatch::default();
        for (field, key, order, previous) in [
            (
                "title",
                TITLE_ORIGIN,
                &priority.title,
                Some(item.summary.title.as_str()),
            ),
            ("summary", SUMMARY_ORIGIN, &priority.summary, summary(&item)),
        ] {
            for name in order {
                let Some(candidate) = providers.get(name) else {
                    continue;
                };
                let value = if field == "title" {
                    &candidate.title
                } else {
                    &candidate.summary
                };
                let Some(text) = value.as_deref().filter(|v| !v.trim().is_empty()) else {
                    continue;
                };
                if field == "title" {
                    patch.title = value.clone();
                } else {
                    if text.len() > facts::MAX_SUMMARY_BYTES {
                        return Err(ConnectError::invalid_argument(
                            "media summary exceeds inline limit",
                        ));
                    }
                    patch.summary = value.clone();
                }
                if facts::is_field_locked(&locked, field) {
                    break;
                }
                let before = origin(&item, key, previous.unwrap_or_default())?;
                if before.as_ref().is_some_and(|old| {
                    old.provider == *name
                        && old.revision == candidate.revision
                        && previous == Some(text)
                }) {
                    break;
                }
                let after = MetadataOrigin {
                    provider: name.clone(),
                    revision: candidate.revision.clone(),
                    command_id: command.clone(),
                    digest: digest(text),
                };
                mutations.push(atomic(
                    ItemRef::Id(work_id.into()),
                    key,
                    serde_json::json!(after),
                ));
                record.capture(field, previous, before, after);
                break;
            }
        }
        let command_id = if mutations.is_empty() {
            None
        } else {
            record.append(&command, &mut mutations);
            Some(command)
        };
        self.0
            .catalog()
            .patch_work_metadata_with_extra_mutations_and_command_id(
                work_id,
                &patch,
                mutations,
                Some(version),
                None,
                command_id,
            )
            .await
    }
}
