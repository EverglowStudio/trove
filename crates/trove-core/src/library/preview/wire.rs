use super::{api as pb, *};
use buffa::Message;
use weft_core::{ConnectError, items::ItemFile};

fn checked<M: Message + buffa::ExtensionSet>(
    value: &M,
    max_bytes: usize,
) -> Result<(), ConnectError> {
    if !value.unknown_fields().is_empty() {
        return Err(ConnectError::invalid_argument("unknown preview fields"));
    }
    if value.compute_size(&mut Default::default()) as usize > max_bytes {
        return Err(ConnectError::resource_exhausted("preview message budget"));
    }
    Ok(())
}

fn missing() -> ConnectError {
    ConnectError::invalid_argument("missing preview field")
}

macro_rules! scalar_record {
    ($name:ident { $($field:ident),+ $(,)? }) => {
        impl TryFrom<pb::$name> for $name {
            type Error = ConnectError;
            fn try_from(value: pb::$name) -> Result<Self, Self::Error> {
                checked(&value, MAX_CONTROL_BYTES)?;
                let result = Self { $($field: value.$field),+ };
                result.validate()?;
                Ok(result)
            }
        }
        impl TryFrom<$name> for pb::$name {
            type Error = ConnectError;
            fn try_from(value: $name) -> Result<Self, Self::Error> {
                value.validate()?;
                let result = Self { $($field: value.$field),+, ..Default::default() };
                checked(&result, MAX_CONTROL_BYTES)?;
                Ok(result)
            }
        }
    };
}

scalar_record!(ImageSourceMetadata {
    stored_width,
    stored_height,
    exif_orientation,
    oriented_width,
    oriented_height
});
scalar_record!(ImagePixelSize { width, height });
scalar_record!(ImageRegion {
    x,
    y,
    width,
    height
});

impl TryFrom<pb::FileVersion> for ItemFile {
    type Error = ConnectError;
    fn try_from(value: pb::FileVersion) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let file = Self {
            hash: value.hash,
            size: value.size,
            media_type: value.media_type,
        };
        validate::file(&file)?;
        Ok(file)
    }
}

impl TryFrom<ItemFile> for pb::FileVersion {
    type Error = ConnectError;
    fn try_from(value: ItemFile) -> Result<Self, Self::Error> {
        validate::file(&value)?;
        Ok(Self {
            hash: value.hash,
            size: value.size,
            media_type: value.media_type,
            ..Default::default()
        })
    }
}

impl TryFrom<pb::ThumbnailRequest> for ThumbnailRequest {
    type Error = ConnectError;
    fn try_from(value: pb::ThumbnailRequest) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            workspace_id: value.workspace_id,
            source_item_id: value.source_item_id,
            expected: value
                .expected
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<ThumbnailRequest> for pb::ThumbnailRequest {
    type Error = ConnectError;
    fn try_from(value: ThumbnailRequest) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            workspace_id: value.workspace_id,
            source_item_id: value.source_item_id,
            expected: Some(value.expected.try_into()?).into(),
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::TileRequest> for TileRequest {
    type Error = ConnectError;
    fn try_from(value: pb::TileRequest) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            workspace_id: value.workspace_id,
            source_item_id: value.source_item_id,
            expected: value
                .expected
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            region: value.region.into_option().ok_or_else(missing)?.try_into()?,
            max_edge: value.max_edge,
            view_epoch: value.view_epoch,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<TileRequest> for pb::TileRequest {
    type Error = ConnectError;
    fn try_from(value: TileRequest) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            workspace_id: value.workspace_id,
            source_item_id: value.source_item_id,
            expected: Some(value.expected.try_into()?).into(),
            region: Some(value.region.try_into()?).into(),
            max_edge: value.max_edge,
            view_epoch: value.view_epoch,
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::PreviewOperation> for PreviewOperation {
    type Error = ConnectError;
    fn try_from(value: pb::PreviewOperation) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            producer_node_id: value.producer_node_id,
            operation_id: value.operation_id,
            request: match value.request.ok_or_else(missing)? {
                pb::preview_operation::Request::Thumbnail(value) => {
                    PreviewRequest::Thumbnail((*value).try_into()?)
                }
                pb::preview_operation::Request::Tile(value) => {
                    PreviewRequest::Tile((*value).try_into()?)
                }
            },
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<PreviewOperation> for pb::PreviewOperation {
    type Error = ConnectError;
    fn try_from(value: PreviewOperation) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            producer_node_id: value.producer_node_id,
            operation_id: value.operation_id,
            request: Some(match value.request {
                PreviewRequest::Thumbnail(value) => {
                    pb::preview_operation::Request::Thumbnail(Box::new(value.try_into()?))
                }
                PreviewRequest::Tile(value) => {
                    pb::preview_operation::Request::Tile(Box::new(value.try_into()?))
                }
            }),
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::ReadyPreview> for ReadyPreview {
    type Error = ConnectError;
    fn try_from(value: pb::ReadyPreview) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        let result = Self {
            output_item_id: value.output_item_id,
            published_file: value
                .published_file
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            recipe_key: value.recipe_key,
            recipe_version: value.recipe_version,
            max_edge: value.max_edge,
            producer_artifact: value.producer_artifact,
            publication_command_id: value.publication_command_id,
            reused: value.reused,
            original_metadata: value
                .original_metadata
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            output_pixels: value
                .output_pixels
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<ReadyPreview> for pb::ReadyPreview {
    type Error = ConnectError;
    fn try_from(value: ReadyPreview) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            output_item_id: value.output_item_id,
            published_file: Some(value.published_file.try_into()?).into(),
            recipe_key: value.recipe_key,
            recipe_version: value.recipe_version,
            max_edge: value.max_edge,
            producer_artifact: value.producer_artifact,
            publication_command_id: value.publication_command_id,
            reused: value.reused,
            original_metadata: Some(value.original_metadata.try_into()?).into(),
            output_pixels: Some(value.output_pixels.try_into()?).into(),
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::ReadyTile> for ReadyTile {
    type Error = ConnectError;
    fn try_from(value: pb::ReadyTile) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        let result = Self {
            output_item_id: value.output_item_id,
            published_file: value
                .published_file
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            recipe_key: value.recipe_key,
            recipe_version: value.recipe_version,
            max_edge: value.max_edge,
            producer_artifact: value.producer_artifact,
            publication_command_id: value.publication_command_id,
            reused: value.reused,
            region: value.region.into_option().ok_or_else(missing)?.try_into()?,
            view_epoch: value.view_epoch,
            original_metadata: value
                .original_metadata
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            output_pixels: value
                .output_pixels
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<ReadyTile> for pb::ReadyTile {
    type Error = ConnectError;
    fn try_from(value: ReadyTile) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            output_item_id: value.output_item_id,
            published_file: Some(value.published_file.try_into()?).into(),
            recipe_key: value.recipe_key,
            recipe_version: value.recipe_version,
            max_edge: value.max_edge,
            producer_artifact: value.producer_artifact,
            publication_command_id: value.publication_command_id,
            reused: value.reused,
            region: Some(value.region.try_into()?).into(),
            view_epoch: value.view_epoch,
            original_metadata: Some(value.original_metadata.try_into()?).into(),
            output_pixels: Some(value.output_pixels.try_into()?).into(),
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<buffa::EnumValue<pb::PreviewFailureCode>> for PreviewFailureCode {
    type Error = ConnectError;
    fn try_from(value: buffa::EnumValue<pb::PreviewFailureCode>) -> Result<Self, Self::Error> {
        Ok(match value.to_i32() {
            1 => Self::InvalidInput,
            2 => Self::VersionChanged,
            3 => Self::NotReady,
            4 => Self::Busy,
            5 => Self::Cancelled,
            6 => Self::Closed,
            7 => Self::Unsupported,
            8 => Self::Storage,
            9 => Self::Derivation,
            10 => Self::Worker,
            11 => Self::Timeout,
            12 => Self::Io,
            13 => Self::Cas,
            14 => Self::Ingest,
            15 => Self::Host,
            16 => Self::Job,
            17 => Self::Media,
            18 => Self::Tool,
            19 => Self::Unavailable,
            _ => {
                return Err(ConnectError::invalid_argument(
                    "unknown preview failure code",
                ));
            }
        })
    }
}

impl From<PreviewFailureCode> for buffa::EnumValue<pb::PreviewFailureCode> {
    fn from(value: PreviewFailureCode) -> Self {
        (match value {
            PreviewFailureCode::InvalidInput => 1,
            PreviewFailureCode::VersionChanged => 2,
            PreviewFailureCode::NotReady => 3,
            PreviewFailureCode::Busy => 4,
            PreviewFailureCode::Cancelled => 5,
            PreviewFailureCode::Closed => 6,
            PreviewFailureCode::Unsupported => 7,
            PreviewFailureCode::Storage => 8,
            PreviewFailureCode::Derivation => 9,
            PreviewFailureCode::Worker => 10,
            PreviewFailureCode::Timeout => 11,
            PreviewFailureCode::Io => 12,
            PreviewFailureCode::Cas => 13,
            PreviewFailureCode::Ingest => 14,
            PreviewFailureCode::Host => 15,
            PreviewFailureCode::Job => 16,
            PreviewFailureCode::Media => 17,
            PreviewFailureCode::Tool => 18,
            PreviewFailureCode::Unavailable => 19,
        })
        .into()
    }
}

impl TryFrom<pb::PreviewFailure> for PreviewFailure {
    type Error = ConnectError;
    fn try_from(value: pb::PreviewFailure) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        if value.cleanup.len() >= MAX_FAILURE_CAUSES {
            return Err(ConnectError::resource_exhausted(
                "preview failure cause budget",
            ));
        }
        Ok(Self {
            primary: value.primary.try_into()?,
            cleanup: value
                .cleanup
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl TryFrom<PreviewFailure> for pb::PreviewFailure {
    type Error = ConnectError;
    fn try_from(value: PreviewFailure) -> Result<Self, Self::Error> {
        value.validate()?;
        Ok(Self {
            primary: value.primary.into(),
            cleanup: value.cleanup.into_iter().map(Into::into).collect(),
            ..Default::default()
        })
    }
}

impl TryFrom<pb::PreviewFinished> for PreviewFinished {
    type Error = ConnectError;
    fn try_from(value: pb::PreviewFinished) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        let result = Self {
            operation: value
                .operation
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            outcome: match value.outcome.ok_or_else(missing)? {
                pb::preview_finished::Outcome::Ready(ready) => {
                    Ok(PreviewReady::Thumbnail((*ready).try_into()?))
                }
                pb::preview_finished::Outcome::TileReady(ready) => {
                    Ok(PreviewReady::Tile((*ready).try_into()?))
                }
                pb::preview_finished::Outcome::Failed(failed) => Err((*failed).try_into()?),
            },
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<PreviewFinished> for pb::PreviewFinished {
    type Error = ConnectError;
    fn try_from(value: PreviewFinished) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            operation: Some(value.operation.try_into()?).into(),
            outcome: Some(match value.outcome {
                Ok(PreviewReady::Thumbnail(ready)) => {
                    pb::preview_finished::Outcome::Ready(Box::new(ready.try_into()?))
                }
                Ok(PreviewReady::Tile(ready)) => {
                    pb::preview_finished::Outcome::TileReady(Box::new(ready.try_into()?))
                }
                Err(failed) => pb::preview_finished::Outcome::Failed(Box::new(failed.try_into()?)),
            }),
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::PreviewEvent> for PreviewEvent {
    type Error = ConnectError;
    fn try_from(value: pb::PreviewEvent) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        Ok(match value.event.ok_or_else(missing)? {
            pb::preview_event::Event::Accepted(accepted) => Self::Accepted((*accepted).try_into()?),
            pb::preview_event::Event::Finished(finished) => {
                Self::Finished(Box::new((*finished).try_into()?))
            }
        })
    }
}

impl TryFrom<PreviewEvent> for pb::PreviewEvent {
    type Error = ConnectError;
    fn try_from(value: PreviewEvent) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            event: Some(match value {
                PreviewEvent::Accepted(accepted) => {
                    pb::preview_event::Event::Accepted(Box::new(accepted.try_into()?))
                }
                PreviewEvent::Finished(finished) => {
                    pb::preview_event::Event::Finished(Box::new((*finished).try_into()?))
                }
            }),
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}
