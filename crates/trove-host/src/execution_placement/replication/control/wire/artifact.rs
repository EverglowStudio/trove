use super::*;

impl TryFrom<pb::PlacementKey> for PlacementKey {
    type Error = ConnectError;
    fn try_from(v: pb::PlacementKey) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            execution_node_id: v.execution_node_id,
            job: job(v.job.into_option().ok_or_else(missing)?)?,
        };
        value.validate().map_err(failure::connect)?;
        Ok(value)
    }
}
impl TryFrom<PlacementKey> for pb::PlacementKey {
    type Error = ConnectError;
    fn try_from(v: PlacementKey) -> Result<Self, Self::Error> {
        v.validate().map_err(failure::connect)?;
        Ok(Self {
            execution_node_id: v.execution_node_id,
            job: Some(v.job.into()).into(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::PublishedFile> for PublishedFile {
    type Error = ConnectError;
    fn try_from(v: pb::PublishedFile) -> Result<Self, Self::Error> {
        checked(&v)?;
        Ok(Self {
            publication: publication(v.publication.into_option().ok_or_else(missing)?)?,
            target_key: v.target_key,
            target: source(v.target.into_option().ok_or_else(missing)?)?,
            item_id: v.item_id,
            file: file(v.file.into_option().ok_or_else(missing)?)?,
            required_applied: version(v.required_applied)?,
        })
    }
}
impl TryFrom<PublishedFile> for pb::PublishedFile {
    type Error = ConnectError;
    fn try_from(v: PublishedFile) -> Result<Self, Self::Error> {
        let value = Self {
            publication: Some(v.publication.into()).into(),
            target_key: v.target_key,
            target: Some(v.target.into()).into(),
            item_id: v.item_id,
            file: Some(v.file.into()).into(),
            required_applied: version_wire(v.required_applied),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::FixedArtifact> for FixedArtifact {
    type Error = ConnectError;
    fn try_from(v: pb::FixedArtifact) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            key: v.key.into_option().ok_or_else(missing)?.try_into()?,
            original: v.original.into_option().ok_or_else(missing)?.try_into()?,
            output: v.output.into_option().ok_or_else(missing)?.try_into()?,
            remux: v.remux.into_option().map(TryInto::try_into).transpose()?,
        };
        value.validate().map_err(failure::connect)?;
        Ok(value)
    }
}
impl TryFrom<FixedArtifact> for pb::FixedArtifact {
    type Error = ConnectError;
    fn try_from(v: FixedArtifact) -> Result<Self, Self::Error> {
        v.validate().map_err(failure::connect)?;
        let value = Self {
            key: Some(v.key.try_into()?).into(),
            original: Some(v.original.try_into()?).into(),
            output: Some(v.output.try_into()?).into(),
            remux: v.remux.map(TryInto::try_into).transpose()?.into(),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::RetentionKey> for RetentionKey {
    type Error = ConnectError;
    fn try_from(v: pb::RetentionKey) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            placement: v.placement.into_option().ok_or_else(missing)?.try_into()?,
            target_node_id: v.target_node_id,
        };
        value.validate().map_err(failure::connect)?;
        Ok(value)
    }
}
impl TryFrom<RetentionKey> for pb::RetentionKey {
    type Error = ConnectError;
    fn try_from(v: RetentionKey) -> Result<Self, Self::Error> {
        v.validate().map_err(failure::connect)?;
        Ok(Self {
            placement: Some(v.placement.try_into()?).into(),
            target_node_id: v.target_node_id,
            ..Default::default()
        })
    }
}
impl TryFrom<pb::RetentionRequest> for RetentionRequest {
    type Error = ConnectError;
    fn try_from(v: pb::RetentionRequest) -> Result<Self, Self::Error> {
        checked(&v)?;
        if !(1..=trove_management::placement::MAX_SAVE_NODES).contains(&v.save_node_ids.len()) {
            return Err(missing());
        }
        let value = Self {
            artifact: v.artifact.into_option().ok_or_else(missing)?.try_into()?,
            save_node_ids: v.save_node_ids,
            target_node_id: v.target_node_id,
            space_epoch: v.space_epoch,
        };
        value.validate().map_err(failure::connect)?;
        // Enforce the original C envelope as well as the protobuf message bound.
        value.digest().map_err(failure::connect)?;
        Ok(value)
    }
}
impl TryFrom<RetentionRequest> for pb::RetentionRequest {
    type Error = ConnectError;
    fn try_from(v: RetentionRequest) -> Result<Self, Self::Error> {
        v.digest().map_err(failure::connect)?;
        let value = Self {
            artifact: Some(v.artifact.try_into()?).into(),
            save_node_ids: v.save_node_ids,
            target_node_id: v.target_node_id,
            space_epoch: v.space_epoch,
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
