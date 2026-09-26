use super::*;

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

scalar_record!(ToolFingerprint {
    version,
    executable_blake3,
    version_output_blake3
});

impl TryFrom<pb::FileVersion> for ItemFile {
    type Error = ConnectError;
    fn try_from(value: pb::FileVersion) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            hash: value.hash,
            size: value.size,
            media_type: value.media_type,
        };
        validate::file(&result)?;
        Ok(result)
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

impl TryFrom<pb::VideoSourceRequest> for VideoSourceRequest {
    type Error = ConnectError;
    fn try_from(value: pb::VideoSourceRequest) -> Result<Self, Self::Error> {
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

impl TryFrom<VideoSourceRequest> for pb::VideoSourceRequest {
    type Error = ConnectError;
    fn try_from(value: VideoSourceRequest) -> Result<Self, Self::Error> {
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

impl TryFrom<pb::VideoToolIdentity> for VideoToolIdentity {
    type Error = ConnectError;
    fn try_from(value: pb::VideoToolIdentity) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            ffmpeg: value.ffmpeg.into_option().ok_or_else(missing)?.try_into()?,
            ffprobe: value
                .ffprobe
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<VideoToolIdentity> for pb::VideoToolIdentity {
    type Error = ConnectError;
    fn try_from(value: VideoToolIdentity) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            ffmpeg: Some(value.ffmpeg.try_into()?).into(),
            ffprobe: Some(value.ffprobe.try_into()?).into(),
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::VideoProducer> for VideoProducer {
    type Error = ConnectError;
    fn try_from(value: pb::VideoProducer) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            artifact: value.artifact,
            tools: value.tools.into_option().ok_or_else(missing)?.try_into()?,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<VideoProducer> for pb::VideoProducer {
    type Error = ConnectError;
    fn try_from(value: VideoProducer) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            artifact: value.artifact,
            tools: Some(value.tools.try_into()?).into(),
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<buffa::EnumValue<pb::VideoStreamKind>> for VideoStreamKind {
    type Error = ConnectError;
    fn try_from(value: buffa::EnumValue<pb::VideoStreamKind>) -> Result<Self, Self::Error> {
        match value.to_i32() {
            1 => Ok(Self::Video),
            2 => Ok(Self::Audio),
            3 => Ok(Self::Subtitle),
            4 => Ok(Self::Other),
            _ => Err(ConnectError::invalid_argument("unknown video stream kind")),
        }
    }
}

impl From<VideoStreamKind> for buffa::EnumValue<pb::VideoStreamKind> {
    fn from(value: VideoStreamKind) -> Self {
        (match value {
            VideoStreamKind::Video => 1,
            VideoStreamKind::Audio => 2,
            VideoStreamKind::Subtitle => 3,
            VideoStreamKind::Other => 4,
        })
        .into()
    }
}

impl TryFrom<pb::VideoStreamInfo> for VideoStreamInfo {
    type Error = ConnectError;
    fn try_from(value: pb::VideoStreamInfo) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            index: value.index,
            kind: value.kind.try_into()?,
            codec: value.codec,
            time_base: value.time_base,
            width: value.width,
            height: value.height,
            sample_rate: value.sample_rate,
            channels: value.channels,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<VideoStreamInfo> for pb::VideoStreamInfo {
    type Error = ConnectError;
    fn try_from(value: VideoStreamInfo) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            index: value.index,
            kind: value.kind.into(),
            codec: value.codec,
            time_base: value.time_base,
            width: value.width,
            height: value.height,
            sample_rate: value.sample_rate,
            channels: value.channels,
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::VideoProbeReceipt> for VideoProbeReceipt {
    type Error = ConnectError;
    fn try_from(value: pb::VideoProbeReceipt) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        if value.streams.len() > MAX_STREAMS {
            return Err(ConnectError::resource_exhausted(
                "video probe stream budget",
            ));
        }
        let result = Self {
            source: value.source.into_option().ok_or_else(missing)?.try_into()?,
            producer: value
                .producer
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            streams: value
                .streams
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<VideoProbeReceipt> for pb::VideoProbeReceipt {
    type Error = ConnectError;
    fn try_from(value: VideoProbeReceipt) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            source: Some(value.source.try_into()?).into(),
            producer: Some(value.producer.try_into()?).into(),
            streams: value
                .streams
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::RemuxRequest> for RemuxRequest {
    type Error = ConnectError;
    fn try_from(value: pb::RemuxRequest) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            source: value.source.into_option().ok_or_else(missing)?.try_into()?,
            expected_producer: value
                .expected_producer
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            streams: value.streams,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<RemuxRequest> for pb::RemuxRequest {
    type Error = ConnectError;
    fn try_from(value: RemuxRequest) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            source: Some(value.source.try_into()?).into(),
            expected_producer: Some(value.expected_producer.try_into()?).into(),
            streams: value.streams,
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::ReadyRemux> for ReadyRemux {
    type Error = ConnectError;
    fn try_from(value: pb::ReadyRemux) -> Result<Self, Self::Error> {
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
            producer: value
                .producer
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            publication_command_id: value.publication_command_id,
            streams: value.streams,
            reused: value.reused,
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<ReadyRemux> for pb::ReadyRemux {
    type Error = ConnectError;
    fn try_from(value: ReadyRemux) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            output_item_id: value.output_item_id,
            published_file: Some(value.published_file.try_into()?).into(),
            recipe_key: value.recipe_key,
            recipe_version: value.recipe_version,
            producer: Some(value.producer.try_into()?).into(),
            publication_command_id: value.publication_command_id,
            streams: value.streams,
            reused: value.reused,
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}
