use super::*;

impl TryFrom<pb::Intent> for PlacementIntent {
    type Error = ConnectError;
    fn try_from(v: pb::Intent) -> Result<Self, Self::Error> {
        checked(&v)?;
        let processing = match v.processing.ok_or_else(missing)? {
            pb::intent::Processing::Original(v) => {
                checked(v.as_ref())?;
                Processing::Original
            }
            pb::intent::Processing::Mp4StreamCopy(v) => {
                checked(v.as_ref())?;
                Processing::Mp4StreamCopy { streams: v.streams }
            }
        };
        Self {
            key: v.key.into_option().ok_or_else(missing)?.try_into()?,
            source_id: v.source_id,
            expected_source_revision: v.expected_source_revision,
            association_id: v.association_id,
            artifact: v.artifact,
            max_file_bytes: v.max_file_bytes,
            expected_root: shared::source(v.expected_root.into_option().ok_or_else(missing)?)?,
            save_node_ids: v.save_node_ids,
            processing,
        }
        .canonical()
        .map_err(rejected)
    }
}
impl TryFrom<PlacementIntent> for pb::Intent {
    type Error = ConnectError;
    fn try_from(v: PlacementIntent) -> Result<Self, Self::Error> {
        let v = v.canonical().map_err(rejected)?;
        let processing = match v.processing {
            Processing::Original => pb::intent::Processing::Original(pb::Empty::default().into()),
            Processing::Mp4StreamCopy { streams } => pb::intent::Processing::Mp4StreamCopy(
                pb::StreamCopy {
                    streams,
                    ..Default::default()
                }
                .into(),
            ),
        };
        let value = Self {
            key: Some(v.key.try_into()?).into(),
            source_id: v.source_id,
            expected_source_revision: v.expected_source_revision,
            association_id: v.association_id,
            artifact: v.artifact,
            max_file_bytes: v.max_file_bytes,
            expected_root: Some(v.expected_root.into()).into(),
            save_node_ids: v.save_node_ids,
            processing: Some(processing),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
