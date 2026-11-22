use super::*;
use crate::{Error, Result, store};
use trove_core::library::remux::{MAX_SELECTED_STREAMS, MAX_SOURCE_BYTES, MAX_STREAM_INDEX};

impl PlacementKey {
    pub fn validate(&self) -> Result<()> {
        store::node_id(&self.execution_node_id)?;
        if self.job != store::job_key(&self.job.command_id)? {
            return Err(Error::Invalid(
                "placement requires the original trove file job",
            ));
        }
        Ok(())
    }
}

impl PlacementIntent {
    /// Sort only the save set. Duplicate nodes and unsorted stream selections
    /// are rejected rather than silently changing the user's request.
    pub fn canonical(mut self) -> Result<Self> {
        self.key.validate()?;
        store::uuid(&self.source_id)?;
        if let Some(id) = &self.association_id {
            store::uuid(id)?;
        }
        store::text(&self.artifact, 256)?;
        self.expected_root.validate()?;
        if self.expected_source_revision == 0
            || self.expected_source_revision > i64::MAX as u64
            || self.max_file_bytes == 0
            || self.max_file_bytes > i64::MAX as u64
            || self.expected_root.directory
            || self.expected_root.version.is_empty()
            || self.expected_root.version.contains('\0')
            || self.expected_root.size.is_none()
            || self
                .expected_root
                .size
                .is_some_and(|size| size > self.max_file_bytes)
        {
            return Err(Error::Invalid(
                "placement requires an exact revision and bounded file pin",
            ));
        }
        if !(1..=MAX_SAVE_NODES).contains(&self.save_node_ids.len()) {
            return Err(Error::Invalid("select one to eight save nodes"));
        }
        for node in &self.save_node_ids {
            store::node_id(node)?;
        }
        self.save_node_ids.sort();
        if self.save_node_ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::Invalid("duplicate save node"));
        }
        if let Processing::Mp4StreamCopy { streams } = &self.processing {
            if streams.is_empty()
                || streams.len() > MAX_SELECTED_STREAMS
                || streams.iter().any(|index| *index > MAX_STREAM_INDEX)
                || streams.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(Error::Invalid(
                    "select one to eight increasing actual streams",
                ));
            }
            if !self
                .expected_root
                .size
                .is_some_and(|size| (1..=MAX_SOURCE_BYTES).contains(&size))
            {
                return Err(Error::Invalid(
                    "remux source exceeds the existing single-input budget",
                ));
            }
        }
        Ok(self)
    }

    pub fn digest(&self) -> Result<String> {
        let intent = self.clone().canonical()?;
        Ok(
            blake3::hash(&store::encode(&("trove.placement.v1", intent))?)
                .to_hex()
                .to_string(),
        )
    }

    pub(crate) fn submit(&self) -> crate::api::Submit {
        crate::api::Submit {
            command_id: self.key.job.command_id.clone(),
            source_id: self.source_id.clone(),
            association_id: self.association_id.clone(),
            artifact: self.artifact.clone(),
            max_file_bytes: self.max_file_bytes,
            start: Some(false),
            ..Default::default()
        }
    }
}

impl PlacementSnapshot {
    pub(crate) fn pending(
        intent: PlacementIntent,
        request: &weft_storage::jobs::SubmitJob,
    ) -> Result<Self> {
        Ok(Self {
            placement_digest: intent.digest()?,
            p12_digest: request.digest()?,
            processing: ProcessingState::Pending,
            saves: intent
                .save_node_ids
                .iter()
                .map(|node| SaveTargetState::pending(node.clone()))
                .collect(),
            release: ReleaseState::Pending,
            intent,
        })
    }

    pub(crate) fn validate_binding(&self, binding: &store::Binding) -> Result<()> {
        let request = &binding.request;
        if self.intent.clone().canonical()? != self.intent
            || self.placement_digest != self.intent.digest()?
            || self.p12_digest != request.digest()?
            || binding.source_id != self.intent.source_id
            || binding.source_revision != self.intent.expected_source_revision
            || binding.association_id != self.intent.association_id
            || request.key != self.intent.key.job
            || request.target_node != self.intent.key.execution_node_id
            || request.artifact != self.intent.artifact
            || request.max_file_bytes != self.intent.max_file_bytes
            || request.expected_root.as_ref() != Some(&self.intent.expected_root)
            || self
                .saves
                .iter()
                .map(|value| &value.node_id)
                .collect::<Vec<_>>()
                != self.intent.save_node_ids.iter().collect::<Vec<_>>()
        {
            return Err(Error::Schema);
        }
        retention::validate_saves(self)?;
        release::validate(self)?;
        self.processing.validate(self, request)
    }
}

impl ProcessingState {
    fn validate(
        &self,
        placement: &PlacementSnapshot,
        request: &weft_storage::jobs::SubmitJob,
    ) -> Result<()> {
        let original = match self {
            Self::Pending => return Ok(()),
            Self::OriginalReady { original } => original.as_ref(),
            Self::RemuxPrepared { prepared } => &prepared.original,
            Self::Fixed { artifact } => &artifact.original,
        };
        if &original.publication != request
            || !same_pin(&original.target, &placement.intent.expected_root)
            || original.target_key != placement.intent.expected_root.key()
        {
            return Err(Error::Schema);
        }
        original.validate()?;
        match self {
            Self::RemuxPrepared { prepared } => {
                let Processing::Mp4StreamCopy { streams } = &placement.intent.processing else {
                    return Err(Error::Schema);
                };
                prepared.request.validate().map_err(|_| Error::Schema)?;
                prepared.publication.validate()?;
                if prepared.request.source.source_item_id != original.item_id
                    || prepared.request.source.expected != original.file
                    || prepared.request.source.workspace_id != original.space().workspace_id
                    || &prepared.request.streams != streams
                    || prepared.publication.target_node != request.target_node
                    || prepared.publication.space != request.space
                    || prepared.publication.plugin_id != "weft.media-derive"
                    || prepared.publication.artifact != prepared.request.expected_producer.artifact
                {
                    return Err(Error::Schema);
                }
                hash(&prepared.recipe_key)?;
            }
            Self::Fixed { artifact } => {
                artifact.validate()?;
                if artifact.key != placement.intent.key
                    || artifact.output.publication.target_node != request.target_node
                    || artifact.output.space() != original.space()
                {
                    return Err(Error::Schema);
                }
                match (&placement.intent.processing, &artifact.remux) {
                    (Processing::Original, None) if artifact.original == artifact.output => {}
                    (Processing::Mp4StreamCopy { streams }, Some(ready)) => {
                        ready.validate().map_err(|_| Error::Schema)?;
                        if &ready.streams != streams
                            || ready.output_item_id != artifact.output.item_id
                            || ready.published_file != artifact.output.file
                            || ready.publication_command_id
                                != artifact.output.publication.key.command_id
                            || artifact.output.publication.key.namespace != "weft.media-derive"
                            || ready.producer.artifact != artifact.output.publication.artifact
                            || artifact.output.item_id == original.item_id
                        {
                            return Err(Error::Schema);
                        }
                    }
                    _ => return Err(Error::Schema),
                }
            }
            _ => {}
        }
        Ok(())
    }
}

impl FixedArtifact {
    /// Structural identity checks for consumers. This does not replace an
    /// authenticated owner, weft-ingest proof, local full-byte verification or retention.
    pub fn validate(&self) -> Result<()> {
        self.key.validate()?;
        self.original.validate()?;
        self.output.validate()?;
        if self.original.publication.key != self.key.job
            || self.original.publication.target_node != self.key.execution_node_id
            || self.output.publication.target_node != self.key.execution_node_id
            || self.original.space() != self.output.space()
            || self
                .original
                .publication
                .expected_root
                .as_ref()
                .is_none_or(|pin| pin.directory || !same_pin(pin, &self.original.target))
        {
            return Err(Error::Schema);
        }
        match &self.remux {
            None if self.original == self.output => {}
            Some(ready) => {
                ready.validate().map_err(|_| Error::Schema)?;
                if ready.output_item_id != self.output.item_id
                    || ready.published_file != self.output.file
                    || ready.publication_command_id != self.output.publication.key.command_id
                    || ready.producer.artifact != self.output.publication.artifact
                    || self.output.publication.plugin_id != "weft.media-derive"
                    || self.output.publication.key.namespace != "weft.media-derive"
                    || self.output.item_id == self.original.item_id
                {
                    return Err(Error::Schema);
                }
            }
            _ => return Err(Error::Schema),
        }
        Ok(())
    }
}

impl PublishedFile {
    pub fn validate(&self) -> Result<()> {
        self.publication.validate()?;
        self.target.validate()?;
        store::uuid(&self.item_id)?;
        hash(&self.file.hash)?;
        store::text(&self.file.media_type, 255)?;
        if self.publication.space.app_id != "trove"
            || self.target.directory
            || self.target.version.is_empty()
            || self.target.size != Some(self.file.size)
            || self.target_key != self.target.key()
            || self.file.size > self.publication.max_file_bytes
            || self.required_applied.is_empty()
            || self.required_applied.len() > weft_storage::items::MAX_SPACE_PEERS
            || self
                .required_applied
                .iter()
                .any(|v| v.counter == 0 || v.counter > i32::MAX as u32)
            || self
                .required_applied
                .windows(2)
                .any(|pair| pair[0].peer_id >= pair[1].peer_id)
        {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

pub(super) fn same_pin(
    a: &weft_storage::jobs::SourceTarget,
    b: &weft_storage::jobs::SourceTarget,
) -> bool {
    a.id == b.id && a.directory == b.directory && a.version == b.version && a.size == b.size
}

fn hash(value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(Error::Schema);
    }
    Ok(())
}
