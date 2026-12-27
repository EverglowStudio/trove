//! Online media and playback in the existing Trove Item space.
mod browse;
mod files;
pub use files::{MediaFile, MediaFileRole};
mod preferences;
mod search;
pub use browse::{ContinuePage, ContinueRow, MediaClip, MediaPerson};
pub use preferences::PluginReference;
pub mod metadata;
mod playback;
pub use metadata::{
    MediaCredits, MediaMetadata, MetadataField, MetadataOrigin, MetadataPriority, MetadataUndo,
    NFO_PROVIDER,
};
pub use playback::{PlaybackSession, PlaybackStart};

use super::{catalog::*, *};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use weft_core::{
    ConnectError,
    items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet},
};

const CLIP: &str = "trove:media_clip";
const LOCATION: &str = "trove:media_location";
const PROGRESS: &str = "trove:playback";
const CURRENT: &str = "trove:playback_current";
const CLIP_KEY: &str = "trove:playback_clip";
const CHECKPOINT: &str = "trove:playback_checkpoint";

/// Media revisions must be a single, nonempty strong HTTP entity tag that
/// both the listing client and a conditional range reader can represent.
pub fn is_strong_media_etag(tag: &str) -> bool {
    (3..=512).contains(&tag.len())
        && tag.starts_with('"')
        && tag.ends_with('"')
        && tag.as_bytes()[1..tag.len() - 1]
            .iter()
            .all(|&byte| byte.is_ascii_graphic() && byte != b'"')
}

/// Stable public identifiers. Instance is the catalog namespace, including
/// instance/account scope where necessary. No resolver URLs or credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSource {
    pub instance: String,
    pub work: String,
    pub season: String,
    pub episode: String,
    pub cut: String,
    pub source: String,
    pub revision: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaBinding {
    pub work_id: String,
    pub clip_id: String,
    pub source_id: String,
}

pub struct MediaLibrary<'a>(&'a Library);

impl Library {
    pub fn media(&self) -> MediaLibrary<'_> {
        MediaLibrary(self)
    }
}

fn identifier(value: &str) -> Result<(), ConnectError> {
    if value.is_empty()
        || value.len() > 192
        || !value
            .chars()
            .all(|c| c.is_alphanumeric() || "-_.:".contains(c))
    {
        return Err(ConnectError::invalid_argument(
            "invalid public media identifier",
        ));
    }
    facts::validate_public_text(value, "media identifier")
}

fn external(namespace: &str, value: String) -> ExternalId {
    ExternalId {
        namespace: namespace.into(),
        value,
    }
}

fn favorites() -> ExternalId {
    external("trove:media", "favorites".into())
}

fn link(
    name: &str,
    relation: &str,
    parent: ItemRef,
    child: ItemRef,
) -> Result<ItemMutation, ConnectError> {
    assertion_mutation(
        name.into(),
        relation.into(),
        parent,
        child,
        Assertion {
            source: "trove:media".into(),
            confirmed: true,
            role: None,
            properties: Default::default(),
        },
    )
}

fn resolve(reference: ItemRef, result: &ItemMutationResult) -> String {
    match reference {
        ItemRef::Id(id) => id,
        ItemRef::Temp(key) => result.created_items[&key].clone(),
    }
}

impl MediaLibrary<'_> {
    /// Install the shared Catalog and media declarations on this replica.
    pub async fn initialize(&self) -> Result<(), ConnectError> {
        self.0.catalog().initialize().await?;
        let mut schema = SchemaSet::new("trove:media:schema:v1");
        schema
            .item_type(PROGRESS)
            .property(
                CURRENT,
                ItemSchemaValueType::Bool,
                ItemSchemaCardinality::One,
                true,
            )
            .property(
                CLIP_KEY,
                ItemSchemaValueType::String,
                ItemSchemaCardinality::One,
                true,
            )
            .property(
                CHECKPOINT,
                ItemSchemaValueType::Object,
                ItemSchemaCardinality::One,
                false,
            );
        self.0
            .client
            .item_apply(schema.command(self.0.space())?)
            .await?;
        self.initialize_preferences().await?;
        self.initialize_browse().await?;
        self.initialize_files().await
    }

    async fn write(
        &self,
        state: ItemSpaceState,
        mutations: Vec<ItemMutation>,
    ) -> Result<ItemMutationResult, ConnectError> {
        self.0
            .apply(
                Uuid::now_v7().to_string(),
                Some(state.applied_version),
                mutations,
            )
            .await
    }

    async fn entries(
        &self,
        scope: ItemQueryScope,
        predicate: ItemPredicate,
    ) -> Result<Vec<ItemEntry>, ConnectError> {
        let query = ItemQuery {
            scope,
            predicate,
            order: vec![],
        };
        let mut entries = Vec::new();
        let mut after = String::new();
        loop {
            let page = self.0.query(query.clone(), after, 128).await?;
            entries.extend(page.entries);
            if !page.has_more {
                return Ok(entries);
            }
            after = page.through;
        }
    }

    async fn edges(
        &self,
        parent: &str,
        relation: &str,
        child: &str,
    ) -> Result<Vec<ItemEntry>, ConnectError> {
        self.entries(
            ItemQueryScope::Children {
                parent: parent.into(),
                relation: relation.into(),
            },
            ItemPredicate::Ids {
                ids: vec![child.into()],
            },
        )
        .await
    }

    async fn ensure(
        &self,
        batch: &mut Vec<ItemMutation>,
        name: &str,
        kind: &str,
        title: &str,
        id: ExternalId,
    ) -> Result<ItemRef, ConnectError> {
        let page = self
            .0
            .catalog()
            .lookup(Some(kind.into()), id.clone(), String::new(), 2)
            .await?;
        // Two offline registrations can mint different UUIDs for one exact
        // provider key. Catalog lookup orders by public Item ID on all peers.
        // Route new writes to the first match without deleting either history.
        // Person aliases still require explicit disambiguation.
        if !matches!(
            kind,
            COLLECTION_TYPE | WORK_TYPE | ARTIFACT_TYPE | SOURCE_LOCATION_TYPE
        ) && (page.entries.len() > 1 || page.has_more)
        {
            return Err(ConnectError::failed_precondition(
                "ambiguous media identity",
            ));
        }
        if let Some(entry) = page.entries.first() {
            return Ok(ItemRef::Id(entry.item.id.clone()));
        }
        batch.push(record_mutation(
            name.into(),
            Record {
                type_id: kind.into(),
                title: title.into(),
                external_id: Some(id),
                properties: Default::default(),
            },
        )?);
        Ok(ItemRef::Temp(name.into()))
    }

    async fn connect(
        &self,
        batch: &mut Vec<ItemMutation>,
        relation: &str,
        parent: &ItemRef,
        child: &ItemRef,
    ) -> Result<(), ConnectError> {
        if let (ItemRef::Id(a), ItemRef::Id(b)) = (parent, child)
            && !self.edges(a, relation, b).await?.is_empty()
        {
            return Ok(());
        }
        batch.push(link(relation, relation, parent.clone(), child.clone())?);
        Ok(())
    }

    /// The work can already exist. Re-registering a changed title never
    /// overrides edits. A new source revision shares the same cut's timeline.
    pub async fn register(
        &self,
        source: &MediaSource,
        title: &str,
    ) -> Result<MediaBinding, ConnectError> {
        let MediaSource {
            instance,
            work,
            season,
            episode,
            cut,
            source: key,
            revision,
        } = source;
        for value in [instance, work, season, episode, cut, key, revision] {
            identifier(value)?;
        }
        let state = self.0.state().await?;
        let mut batch = vec![];
        let work_ref = self
            .ensure(
                &mut batch,
                "work",
                WORK_TYPE,
                title,
                external(instance, work.clone()),
            )
            .await?;
        let clip = self
            .ensure(
                &mut batch,
                "clip",
                ARTIFACT_TYPE,
                &format!("{season} / {episode} / {cut}"),
                external(
                    CLIP,
                    serde_json::json!([instance, work, season, episode, cut]).to_string(),
                ),
            )
            .await?;
        if matches!(clip, ItemRef::Temp(_)) {
            batch.push(ItemMutation::SetProperty {
                item: clip.clone(),
                key: browse::SEASON.into(),
                value: Some(season.clone().into()),
            });
        }
        let location = self
            .ensure(
                &mut batch,
                "location",
                SOURCE_LOCATION_TYPE,
                key,
                external(
                    LOCATION,
                    serde_json::to_string(source)
                        .map_err(|_| ConnectError::invalid_argument("invalid media source"))?,
                ),
            )
            .await?;
        self.connect(&mut batch, WORK_ARTIFACT_RELATION, &work_ref, &clip)
            .await?;
        self.connect(&mut batch, LOCATED_AT_RELATION, &clip, &location)
            .await?;
        if batch.is_empty()
            && let (ItemRef::Id(work_id), ItemRef::Id(clip_id), ItemRef::Id(source_id)) =
                (&work_ref, &clip, &location)
        {
            return Ok(MediaBinding {
                work_id: work_id.clone(),
                clip_id: clip_id.clone(),
                source_id: source_id.clone(),
            });
        }
        let result = self.write(state, batch).await?;
        Ok(MediaBinding {
            work_id: resolve(work_ref, &result),
            clip_id: resolve(clip, &result),
            source_id: resolve(location, &result),
        })
    }

    /// Return all online revisions for the work, independent of local availability.
    pub async fn sources(
        &self,
        work_id: &str,
    ) -> Result<Vec<(MediaBinding, MediaSource)>, ConnectError> {
        let mut result = vec![];
        for clip in self
            .entries(
                ItemQueryScope::Children {
                    parent: work_id.into(),
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                ItemFilter {
                    types: vec![ARTIFACT_TYPE.into()],
                    properties: vec![],
                }
                .into(),
            )
            .await?
        {
            let clip_id = clip.item.id;
            let locations = self
                .entries(
                    ItemQueryScope::Children {
                        parent: clip_id.clone(),
                        relation: LOCATED_AT_RELATION.into(),
                    },
                    ItemFilter {
                        types: vec![SOURCE_LOCATION_TYPE.into()],
                        properties: vec![],
                    }
                    .into(),
                )
                .await?;
            for entry in locations {
                let source_id = entry.item.id;
                let item = self.0.get(source_id.clone()).await?;
                if let Some(raw) = item
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(|v| v.as_str())
                {
                    let id = ExternalId::from_key(raw)?;
                    if id.namespace == LOCATION {
                        let source = serde_json::from_str(&id.value).map_err(|_| {
                            ConnectError::failed_precondition("invalid media source")
                        })?;
                        result.push((
                            MediaBinding {
                                work_id: work_id.into(),
                                clip_id: clip_id.clone(),
                                source_id,
                            },
                            source,
                        ));
                    }
                }
            }
        }
        Ok(result)
    }

    async fn favorite_edges(&self, work_id: &str) -> Result<Vec<ItemEntry>, ConnectError> {
        let mut result = vec![];
        let mut after = String::new();
        loop {
            let page = self
                .0
                .catalog()
                .lookup(Some(COLLECTION_TYPE.into()), favorites(), after, 128)
                .await?;
            for entry in page.entries {
                result.extend(
                    self.edges(&entry.item.id, IN_COLLECTION_RELATION, work_id)
                        .await?,
                );
            }
            if !page.has_more {
                return Ok(result);
            }
            after = page.through;
        }
    }

    pub async fn is_favorite(&self, work_id: &str) -> Result<bool, ConnectError> {
        Ok(!self.favorite_edges(work_id).await?.is_empty())
    }

    pub async fn set_favorite(&self, work_id: &str, favorite: bool) -> Result<(), ConnectError> {
        let state = self.0.state().await?;
        let edges = self.favorite_edges(work_id).await?;
        if favorite != edges.is_empty() {
            return Ok(());
        }
        let mut batch = vec![];
        if favorite {
            let collection = self
                .ensure(
                    &mut batch,
                    "favorites",
                    COLLECTION_TYPE,
                    "Favorites",
                    favorites(),
                )
                .await?;
            batch.push(link(
                "favorite",
                IN_COLLECTION_RELATION,
                collection,
                ItemRef::Id(work_id.into()),
            )?);
        } else {
            for edge in edges.into_iter().filter_map(|e| e.edge) {
                batch.push(ItemMutation::Unlink { edge_id: edge.id });
            }
        }
        self.write(state, batch).await?;
        Ok(())
    }
}
