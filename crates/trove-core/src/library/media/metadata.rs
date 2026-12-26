//! Explicitly approved metadata. Locks, validation and atomic patches belong to Catalog.
use super::*;
use catalog::projection::{WorkMetadataPatch, WorkMetadataPatchResult};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

mod authors;
pub use authors::{AuthorBatch, append_author_mutations};
mod candidate;
pub mod scoring;
pub use candidate::{EnrichmentAuthor, EnrichmentCandidatePatch, EnrichmentTag, field_rank};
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
        let parsed = EnrichmentCandidatePatch::from(&parsed);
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
    /// Install the shared origin and undo schema before the first pinned write.
    pub async fn initialize_metadata(&self) -> Result<(), ConnectError> {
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
        let mut patch = WorkMetadataPatch::default();
        let mut mutations = vec![];
        let mut revision = MetadataRevision::new(&item);
        for (field, order) in [
            (MetadataField::Title, &priority.title),
            (MetadataField::Summary, &priority.summary),
        ] {
            let winner = order
                .iter()
                .enumerate()
                .filter_map(|(index, name)| {
                    let candidate = *providers.get(name)?;
                    let text = match field {
                        MetadataField::Title => candidate.title.as_deref(),
                        MetadataField::Summary => candidate.summary.as_deref(),
                    }?;
                    if text.trim().is_empty() {
                        return None;
                    }
                    Some((
                        field_rank(0, u16::MAX.saturating_sub(index as u16), 0, 0, name),
                        candidate,
                        text,
                    ))
                })
                .min_by_key(|(rank, _, _)| *rank);
            let Some((_, candidate, text)) = winner else {
                continue;
            };
            match field {
                MetadataField::Title => patch.title = Some(text.into()),
                MetadataField::Summary => {
                    if text.len() > facts::MAX_SUMMARY_BYTES {
                        return Err(ConnectError::invalid_argument(
                            "media summary exceeds inline limit",
                        ));
                    }
                    patch.summary = Some(text.into());
                }
            }
            revision.capture(field, text, &candidate.provider, &candidate.revision)?;
        }
        let command_id = revision.append(&mut mutations);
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

/// Build a revision alongside the Catalog mutations for the same pinned snapshot.
/// This never writes independently, so budget splitting, replay and CAS cover both.
pub struct MetadataRevision<'a> {
    item: &'a Item,
    command: String,
    record: Revision,
    origins: Vec<ItemMutation>,
}

impl<'a> MetadataRevision<'a> {
    pub fn new(item: &'a Item) -> Self {
        Self {
            item,
            command: Uuid::now_v7().to_string(),
            record: Revision::new(&item.summary.id),
            origins: Vec::new(),
        }
    }

    pub fn capture(
        &mut self,
        field: MetadataField,
        text: &str,
        provider: &str,
        revision: &str,
    ) -> Result<(), ConnectError> {
        identifier(provider)?;
        identifier(revision)?;
        if facts::is_field_locked(&facts::read_locked_fields(self.item), field.name()) {
            return Ok(());
        }
        let (key, previous) = match field {
            MetadataField::Title => (TITLE_ORIGIN, Some(self.item.summary.title.as_str())),
            MetadataField::Summary => (SUMMARY_ORIGIN, summary(self.item)),
        };
        let before = origin(self.item, key, previous.unwrap_or_default())?;
        if before.as_ref().is_some_and(|old| {
            old.provider == provider && old.revision == revision && previous == Some(text)
        }) {
            return Ok(());
        }
        let after = MetadataOrigin {
            provider: provider.into(),
            revision: revision.into(),
            command_id: self.command.clone(),
            digest: digest(text),
        };
        self.origins.push(atomic(
            ItemRef::Id(self.item.summary.id.clone()),
            key,
            serde_json::json!(after),
        ));
        self.record.capture(field.name(), previous, before, after);
        Ok(())
    }

    pub fn append(self, mutations: &mut Vec<ItemMutation>) -> Option<String> {
        if self.origins.is_empty() && self.record.authors.is_empty() {
            return None;
        }
        mutations.extend(self.origins);
        self.record.append(&self.command, mutations);
        Some(self.command)
    }
}
