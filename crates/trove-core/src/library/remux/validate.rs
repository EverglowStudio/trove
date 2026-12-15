use super::*;
use std::collections::BTreeSet;
use weft_core::{ConnectError, items::ItemFile};

fn invalid() -> ConnectError {
    ConnectError::invalid_argument("invalid remote remux identity, facts or fixed recipe")
}

fn scope(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn text(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit && !value.contains('\0')
}

pub(super) fn file(value: &ItemFile) -> Result<(), ConnectError> {
    if !hash(&value.hash)
        || value.size == 0
        || value.size > i64::MAX as u64
        || !text(&value.media_type, 255)
    {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn selection(streams: &[u32]) -> Result<(), ConnectError> {
    if streams.is_empty()
        || streams.len() > MAX_SELECTED_STREAMS
        || streams.iter().any(|index| *index > MAX_STREAM_INDEX)
        || streams.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(invalid());
    }
    Ok(())
}

impl VideoSourceRequest {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !scope(&self.workspace_id)
            || !uuid(&self.source_item_id)
            || self.expected.size > MAX_SOURCE_BYTES
        {
            return Err(invalid());
        }
        file(&self.expected)
    }
}

impl ToolFingerprint {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !text(&self.version, MAX_TOOL_VERSION_BYTES)
            || !hash(&self.executable_blake3)
            || !hash(&self.version_output_blake3)
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl VideoToolIdentity {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.ffmpeg.validate()?;
        self.ffprobe.validate()
    }
}

impl VideoProducer {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !hash(&self.artifact) {
            return Err(invalid());
        }
        self.tools.validate()
    }
}

impl VideoStreamInfo {
    /// A valid probe may also describe tracks outside the fixed MP4 recipe.
    pub fn selectable(&self) -> bool {
        self.index <= MAX_STREAM_INDEX && self.kind != VideoStreamKind::Other
    }

    pub fn validate(&self) -> Result<(), ConnectError> {
        if !text(&self.codec, MAX_CODEC_BYTES)
            || !text(&self.time_base, MAX_TIME_BASE_BYTES)
            || [self.width, self.height, self.sample_rate, self.channels].contains(&Some(0))
        {
            return Err(invalid());
        }
        let (numerator, denominator) = self.time_base.split_once('/').ok_or_else(invalid)?;
        for part in [numerator, denominator] {
            if !part
                .parse::<i128>()
                .is_ok_and(|value| (1..=1_000_000_000).contains(&value))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

impl VideoProbeReceipt {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.source.validate()?;
        self.producer.validate()?;
        if self.streams.is_empty() || self.streams.len() > MAX_STREAMS {
            return Err(invalid());
        }
        let mut indices = BTreeSet::new();
        for stream in &self.streams {
            stream.validate()?;
            if !indices.insert(stream.index) {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

impl RemuxRequest {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.source.validate()?;
        self.expected_producer.validate()?;
        selection(&self.streams)
    }

    /// Check a retained probe before admission; the host must still verify fresh source facts.
    pub fn validate_for(&self, probe: &VideoProbeReceipt) -> Result<(), ConnectError> {
        self.validate()?;
        probe.validate()?;
        if self.source != probe.source
            || self.expected_producer != probe.producer
            || self.streams.iter().any(|index| {
                !probe
                    .streams
                    .iter()
                    .any(|stream| stream.index == *index && stream.selectable())
            })
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl RemoteRemuxRequest {
    pub fn validate(&self) -> Result<(), ConnectError> {
        match self {
            Self::Probe(value) => value.validate(),
            Self::Remux(value) => value.validate(),
        }
    }
}

impl RemoteRemuxOperation {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !scope(&self.producer_node_id) || !uuid(&self.operation_id) {
            return Err(invalid());
        }
        self.request.validate()
    }
}

impl ReadyRemux {
    /// Structural validation only. Host and Library must verify weft-ingest, CAS and both Items.
    pub fn validate(&self) -> Result<(), ConnectError> {
        file(&self.published_file)?;
        if !uuid(&self.output_item_id)
            || !hash(&self.recipe_key)
            || !hash(&self.publication_command_id)
            || self.recipe_version != RECIPE_VERSION
            || self.published_file.size > MAX_OUTPUT_BYTES
        {
            return Err(invalid());
        }
        self.producer.validate()?;
        selection(&self.streams)
    }
}

impl RemoteRemuxResult {
    pub fn validate(&self) -> Result<(), ConnectError> {
        match self {
            Self::Probed(value) => value.validate(),
            Self::Ready(value) => value.validate(),
        }
    }
}

impl RemoteRemuxFinished {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.operation.validate()?;
        match &self.outcome {
            Ok(result) => {
                result.validate()?;
                match (&self.operation.request, result) {
                    (RemoteRemuxRequest::Probe(request), RemoteRemuxResult::Probed(value))
                        if &value.source == request => {}
                    (RemoteRemuxRequest::Remux(request), RemoteRemuxResult::Ready(value))
                        if value.producer == request.expected_producer
                            && value.streams == request.streams
                            && value.output_item_id != request.source.source_item_id
                            && (value.published_file.hash != request.source.expected.hash
                                || value.published_file.size == request.source.expected.size) => {}
                    _ => return Err(invalid()),
                }
            }
            Err(failure) => failure.validate()?,
        }
        Ok(())
    }
}

impl RemoteRemuxEvent {
    pub fn validate(&self) -> Result<(), ConnectError> {
        match self {
            Self::Accepted(value) => value.validate(),
            Self::Finished(value) => value.validate(),
        }
    }
}
