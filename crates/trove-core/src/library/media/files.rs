//! Replicate clip-to-file links. Derive availability from the current node only.
use super::*;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaFileRole {
    Primary,
    Subtitle,
    Timeline,
}

impl MediaFileRole {
    fn relation(self) -> &'static str {
        match self {
            Self::Primary => ARTIFACT_FILE_RELATION,
            Self::Subtitle => "trove:media_subtitle",
            Self::Timeline => "trove:media_timeline",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaFile {
    pub item_id: String,
    pub title: String,
    pub file: ItemFile,
    pub role: MediaFileRole,
    /// A point-in-time local observation, never a read lease or remote claim.
    pub local_ready: bool,
}

fn primary(edge: &ItemEdge) -> bool {
    edge.properties
        .get(facts::MEDIA_ROLE)
        .is_none_or(|v| v.as_str() == Some("primary"))
}

fn offline_selection(peer: u64) -> String {
    format!("offline:{peer}")
}

impl MediaLibrary<'_> {
    pub(super) async fn initialize_files(&self) -> Result<(), ConnectError> {
        let mut schema = SchemaSet::new("trove:media:sidecars:v1");
        for role in [MediaFileRole::Subtitle, MediaFileRole::Timeline] {
            schema.relation(
                role.relation(),
                &[ARTIFACT_TYPE],
                &[FILE_TYPE],
                ItemSchemaCardinality::Many,
            );
        }
        self.0
            .client
            .item_apply(schema.command(self.0.space())?)
            .await?;
        Ok(())
    }

    /// Attach the imported main file through the Catalog representation relation.
    pub async fn bind_file(&self, clip_id: &str, file_id: &str) -> Result<(), ConnectError> {
        self.bind_clip_file(clip_id, file_id, MediaFileRole::Primary)
            .await
    }

    /// Bind a selected file to one cut. Names alone never imply a match.
    /// Sidecars are not playable representations of the work.
    pub async fn bind_clip_file(
        &self,
        clip_id: &str,
        file_id: &str,
        role: MediaFileRole,
    ) -> Result<(), ConnectError> {
        let state = self.0.state().await?;
        self.clip_key(clip_id).await?;
        self.validate_file(file_id).await?;
        let relation = role.relation();
        if self
            .edges(clip_id, relation, file_id)
            .await?
            .iter()
            .filter_map(|e| e.edge.as_ref())
            .any(|edge| role != MediaFileRole::Primary || primary(edge))
        {
            return Ok(());
        }
        let parent = ItemRef::Id(clip_id.into());
        let child = ItemRef::Id(file_id.into());
        let mutation = if role == MediaFileRole::Primary {
            link("primary", relation, parent, child)?
        } else {
            ItemMutation::Link {
                temp_id: "sidecar".into(),
                parent,
                child,
                relation: relation.into(),
                types: vec![],
                name: String::new(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            }
        };
        self.write(state, vec![mutation]).await?;
        Ok(())
    }

    async fn validate_file(&self, file_id: &str) -> Result<(), ConnectError> {
        let file = self.0.get(file_id.into()).await?;
        if !file.summary.alive
            || file.summary.kind != ItemContentKind::File
            || file.summary.file.is_none()
            || !file.summary.types.iter().any(|t| t == FILE_TYPE)
        {
            return Err(ConnectError::invalid_argument(
                "expected a live catalog file",
            ));
        }
        Ok(())
    }

    async fn file_entries(
        &self,
        clip_id: &str,
        role: MediaFileRole,
    ) -> Result<Vec<ItemEntry>, ConnectError> {
        self.entries(
            ItemQueryScope::Children {
                parent: clip_id.into(),
                relation: role.relation().into(),
            },
            ItemFilter {
                types: vec![FILE_TYPE.into()],
                properties: vec![],
            }
            .into(),
        )
        .await
    }

    /// Publish a verified download in one version-checked graph mutation. Each
    /// peer owns its selection, never another peer's edges or the old files.
    pub async fn bind_offline_files(
        &self,
        clip_id: &str,
        video: &str,
        subtitle: Option<&str>,
        timeline: Option<&str>,
    ) -> Result<(), ConnectError> {
        let state = self.0.state().await?;
        self.clip_key(clip_id).await?;
        self.validate_file(video).await?;
        let selection = offline_selection(state.peer_id);
        let mut batch = Vec::new();
        for (role, id, temp_id) in [
            (MediaFileRole::Subtitle, subtitle, "subtitle"),
            (MediaFileRole::Timeline, timeline, "timeline"),
        ] {
            let Some(id) = id else { continue };
            self.validate_file(id).await?;
            let mut linked = false;
            for edge in self
                .file_entries(clip_id, role)
                .await?
                .into_iter()
                .filter_map(|e| e.edge)
            {
                if edge.name != selection {
                    continue;
                }
                if edge.child == id && !linked {
                    linked = true;
                } else {
                    batch.push(ItemMutation::Unlink { edge_id: edge.id });
                }
            }
            if !linked {
                batch.push(ItemMutation::Link {
                    temp_id: temp_id.into(),
                    parent: ItemRef::Id(clip_id.into()),
                    child: ItemRef::Id(id.into()),
                    relation: role.relation().into(),
                    types: vec![],
                    name: selection.clone(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                });
            }
        }
        if !self
            .edges(clip_id, ARTIFACT_FILE_RELATION, video)
            .await?
            .iter()
            .filter_map(|e| e.edge.as_ref())
            .any(primary)
        {
            batch.push(link(
                "primary",
                ARTIFACT_FILE_RELATION,
                ItemRef::Id(clip_id.into()),
                ItemRef::Id(video.into()),
            )?);
        }
        if !batch.is_empty() {
            self.write(state, batch).await?;
        }
        Ok(())
    }

    /// Prefer the serving peer's explicit selection over ordinary clip attachments.
    /// Never substitute another peer's download if this peer's bytes are unavailable.
    pub async fn offline_tracks(&self, clip_id: &str) -> Result<Vec<MediaFile>, ConnectError> {
        let selection = offline_selection(self.0.state().await?.peer_id);
        self.files_for_clip(clip_id, Some(&selection)).await
    }

    /// Return every live main and sidecar Item, including remote-only revisions.
    pub async fn clip_files(&self, clip_id: &str) -> Result<Vec<MediaFile>, ConnectError> {
        self.files_for_clip(clip_id, None).await
    }

    async fn files_for_clip(
        &self,
        clip_id: &str,
        selection: Option<&str>,
    ) -> Result<Vec<MediaFile>, ConnectError> {
        self.clip_key(clip_id).await?;
        let mut result = vec![];
        for role in [
            MediaFileRole::Primary,
            MediaFileRole::Subtitle,
            MediaFileRole::Timeline,
        ] {
            if selection.is_some() && role == MediaFileRole::Primary {
                continue;
            }
            let mut entries = self.file_entries(clip_id, role).await?;
            if let Some(name) = selection {
                let selected = entries
                    .iter()
                    .filter_map(|entry| entry.edge.as_ref())
                    .any(|edge| edge.name == name);
                let wanted = if selected { name } else { "" };
                entries.retain(|entry| entry.edge.as_ref().is_some_and(|edge| edge.name == wanted));
            }
            let mut seen = BTreeSet::new();
            for entry in entries {
                if role == MediaFileRole::Primary && !entry.edge.as_ref().is_some_and(primary) {
                    continue;
                }
                let item = entry.item;
                let Some(file) = item.file else { continue };
                if !seen.insert(item.id.clone()) {
                    continue;
                }
                #[cfg(not(target_arch = "wasm32"))]
                let local_ready = self.local_file_ready(&item.id, &file).await?;
                #[cfg(target_arch = "wasm32")]
                let local_ready = false;
                result.push(MediaFile {
                    item_id: item.id,
                    title: item.title,
                    file,
                    role,
                    local_ready,
                });
            }
        }
        Ok(result)
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn local_file_ready(&self, item_id: &str, file: &ItemFile) -> Result<bool, ConnectError> {
        let Some(owner) = self.0.local_owner() else {
            return Ok(false);
        };
        let state = owner
            .item_file_state(self.0.space(), item_id.into())
            .await?;
        if state.status != weft_core::items::LocalFileStatus::Ready
            || state.hash != file.hash
            || state.verified_bytes != file.size
        {
            return Ok(false);
        }
        let Ok(files) = owner.files() else {
            return Ok(false);
        };
        // Opening pins immutable descriptors and checks the manifest without
        // rehashing an entire movie. Actual reads still verify each chunk.
        Ok(files.open_reader(&file.hash).await.is_ok_and(|reader| {
            let manifest = reader.manifest();
            manifest.hash == file.hash && manifest.size == file.size
        }))
    }

    /// A shared file can represent more than one cut. Never choose by title.
    pub async fn clips_for_file(&self, file_id: &str) -> Result<Vec<String>, ConnectError> {
        let entries = self
            .entries(
                ItemQueryScope::Parents {
                    child: file_id.into(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                ItemFilter {
                    types: vec![ARTIFACT_TYPE.into()],
                    properties: vec![],
                }
                .into(),
            )
            .await?;
        let mut clips = BTreeSet::new();
        for entry in entries {
            if !entry.edge.as_ref().is_some_and(primary) || clips.contains(&entry.item.id) {
                continue;
            }
            let item = self.0.get(entry.item.id).await?;
            if let Some(raw) = item
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(|v| v.as_str())
                && ExternalId::from_key(raw)?.namespace == CLIP
            {
                clips.insert(item.summary.id);
            }
        }
        Ok(clips.into_iter().collect())
    }
}
