use super::*;
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaybackStart {
    Resume,
    Rewatch,
    /// Select one current session and supersede all observed alternatives.
    Choose(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaybackSession {
    pub session_id: String,
    pub round_id: String,
    pub clip_id: String,
    pub device: String,
    pub predecessors: Vec<String>,
    pub sequence: u64,
    pub position_ms: u64,
    pub completed: bool,
    peer: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    item_id: String,
}

fn checkpoint(item: &Item) -> Result<PlaybackSession, ConnectError> {
    decode(
        item.summary.id.clone(),
        item.properties.get(CHECKPOINT).cloned(),
    )
}

pub(super) fn decode(
    item_id: String,
    value: Option<serde_json::Value>,
) -> Result<PlaybackSession, ConnectError> {
    let invalid = || ConnectError::failed_precondition("invalid playback checkpoint");
    let mut session: PlaybackSession =
        serde_json::from_value(value.ok_or_else(invalid)?).map_err(|_| invalid())?;
    session.item_id = item_id;
    Ok(session)
}

pub(super) fn current_filter(clip: Option<String>) -> ItemPredicate {
    let mut properties = vec![ItemPropertyFilter {
        path: vec![CURRENT.into()],
        operator: ItemPropertyOperator::Eq,
        value: ItemScalar::Bool(true),
    }];
    if let Some(key) = clip {
        properties.push(ItemPropertyFilter {
            path: vec![CLIP_KEY.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(key),
        });
    }
    ItemFilter {
        types: vec![PROGRESS.into()],
        properties,
    }
    .into()
}

fn touch(clip: &str) -> ItemMutation {
    let ms = web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    ItemMutation::SetProperty {
        item: ItemRef::Id(clip.into()),
        key: browse::PLAYED.into(),
        value: Some(ms.into()),
    }
}

impl MediaLibrary<'_> {
    pub(super) async fn clip_key(&self, id: &str) -> Result<String, ConnectError> {
        let item = self.0.catalog().get(id.into()).await?;
        if item.summary.types.iter().any(|v| v == ARTIFACT_TYPE)
            && let Some(key) = item
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(|v| v.as_str())
            && ExternalId::from_key(key)?.namespace == CLIP
        {
            return Ok(key.into());
        }
        Err(ConnectError::invalid_argument("expected a media clip"))
    }

    async fn heads(&self, key: Option<String>) -> Result<Vec<PlaybackSession>, ConnectError> {
        let entries = self
            .entries(ItemQueryScope::All, current_filter(key))
            .await?;
        let mut heads = vec![];
        for entry in entries {
            let item = self.0.get(entry.item.id).await?;
            if item.properties.get(CURRENT) == Some(&serde_json::Value::Bool(true)) {
                heads.push(checkpoint(&item)?);
            }
        }
        heads.sort_by(|a, b| a.session_id.cmp(&b.session_id));
        Ok(heads)
    }

    pub async fn resume(&self, clip_id: &str) -> Result<Vec<PlaybackSession>, ConnectError> {
        self.heads(Some(self.clip_key(clip_id).await?)).await
    }

    pub async fn continue_watching(&self) -> Result<Vec<PlaybackSession>, ConnectError> {
        let mut heads = self.heads(None).await?;
        heads.retain(|s| !s.completed);
        Ok(heads)
    }

    /// Each device owns its own register. Retiring a head writes a different
    /// property, so an old offline save cannot resurrect it during replication.
    pub async fn start(
        &self,
        clip_id: &str,
        device: &str,
        mode: PlaybackStart,
    ) -> Result<PlaybackSession, ConnectError> {
        identifier(device)?;
        let state = self.0.state().await?;
        let key = self.clip_key(clip_id).await?;
        let previous = self.heads(Some(key.clone())).await?;
        let base = match mode {
            PlaybackStart::Rewatch => None,
            PlaybackStart::Resume if previous.len() > 1 => {
                return Err(ConnectError::failed_precondition(
                    "choose a playback checkpoint",
                ));
            }
            PlaybackStart::Resume => previous.first(),
            PlaybackStart::Choose(id) => Some(
                previous
                    .iter()
                    .find(|p| p.session_id == id)
                    .ok_or_else(|| ConnectError::aborted("checkpoint is no longer current"))?,
            ),
        };
        let session_id = Uuid::now_v7().to_string();
        let mut session = PlaybackSession {
            round_id: base.map_or_else(|| session_id.clone(), |s| s.round_id.clone()),
            session_id,
            device: device.into(),
            peer: state.peer_id,
            clip_id: clip_id.into(),
            predecessors: previous.iter().map(|s| s.session_id.clone()).collect(),
            sequence: 0,
            position_ms: base.map_or(0, |s| s.position_ms),
            completed: base.is_some_and(|s| s.completed),
            item_id: String::new(),
        };
        let mut batch = vec![ItemMutation::InitialAtomicProperties {
            keys: [CHECKPOINT.into()].into(),
        }];
        for old in previous {
            batch.push(ItemMutation::SetProperty {
                item: ItemRef::Id(old.item_id),
                key: CURRENT.into(),
                value: Some(false.into()),
            });
        }
        batch.push(ItemMutation::Create {
            temp_id: "session".into(),
            kind: ItemContentKind::Metadata,
            types: vec![PROGRESS.into()],
            title: "Playback".into(),
            file: None,
            properties: [
                (CLIP_KEY.into(), key.into()),
                (CURRENT.into(), true.into()),
                (browse::FINISHED.into(), session.completed.into()),
                (CHECKPOINT.into(), serde_json::json!(session)),
            ]
            .into(),
        });
        batch.push(touch(clip_id));
        batch.push(ItemMutation::Link {
            temp_id: "session-edge".into(),
            parent: ItemRef::Id(clip_id.into()),
            child: ItemRef::Temp("session".into()),
            relation: browse::SESSIONS.into(),
            types: vec![],
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
        session.item_id = self.write(state, batch).await?.created_items["session"].clone();
        Ok(session)
    }

    /// Returns false for a replay, a stale sequence or a superseded session.
    /// Sequence starts at one. Seeking backwards is valid.
    pub async fn save(
        &self,
        session: &PlaybackSession,
        sequence: u64,
        position_ms: u64,
        completed: bool,
    ) -> Result<bool, ConnectError> {
        let state = self.0.state().await?;
        let item = self.0.get(session.item_id.clone()).await?;
        let mut stored = checkpoint(&item)?;
        if stored.peer != state.peer_id
            || stored.session_id != session.session_id
            || stored.clip_id != session.clip_id
        {
            return Err(ConnectError::failed_precondition(
                "start a local playback session",
            ));
        }
        if item.properties.get(CURRENT) != Some(&serde_json::Value::Bool(true))
            || sequence <= stored.sequence
        {
            return Ok(false);
        }
        stored.item_id.clear();
        stored.sequence = sequence;
        stored.position_ms = position_ms;
        stored.completed = completed;
        self.write(
            state,
            vec![
                touch(&stored.clip_id),
                ItemMutation::SetProperty {
                    item: ItemRef::Id(session.item_id.clone()),
                    key: browse::FINISHED.into(),
                    value: Some(completed.into()),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(session.item_id.clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: CHECKPOINT.into(),
                        value: ItemPropertyValue::Atomic(serde_json::json!(stored)),
                    }],
                },
            ],
        )
        .await?;
        Ok(true)
    }
}
