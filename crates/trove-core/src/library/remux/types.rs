use futures::stream::BoxStream;
use std::time::Duration;
use weft_core::{ConnectError, items::ItemFile};

pub use crate::library::preview::{PreviewFailure, PreviewFailureCode};

pub const MAX_CONTROL_BYTES: usize = 16 * 1024;
pub const MAX_FRAME_BYTES: usize = 32 * 1024;
pub const MAX_EVENTS: usize = 2;
pub const CONTROL_TIMEOUT: Duration = Duration::from_secs(240);
pub const MAX_FAILURE_CAUSES: usize = 32;
pub const MAX_SOURCE_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_OUTPUT_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_STREAMS: usize = 128;
pub const MAX_SELECTED_STREAMS: usize = 8;
pub const MAX_STREAM_INDEX: u32 = 127;
pub const MAX_TOOL_VERSION_BYTES: usize = 256;
pub const MAX_CODEC_BYTES: usize = 256;
pub const MAX_TIME_BASE_BYTES: usize = 32;
pub const RECIPE_VERSION: u32 = 1;
pub const PROBE_PATH: &str = "/trove.library.remux.v1.RemoteRemux/Probe";
pub const REMUX_PATH: &str = "/trove.library.remux.v1.RemoteRemux/Remux";
pub const CANCEL_AND_WAIT_PATH: &str = "/trove.library.remux.v1.RemoteRemux/CancelAndWait";

/// Exact persisted original identity, including its unchanged MIME.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoSourceRequest {
    pub workspace_id: String,
    pub source_item_id: String,
    pub expected: ItemFile,
}

/// Portable media derivation fingerprint fields. No executable path or tool output crosses the wire.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolFingerprint {
    pub version: String,
    pub executable_blake3: String,
    pub version_output_blake3: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoToolIdentity {
    pub ffmpeg: ToolFingerprint,
    pub ffprobe: ToolFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoProducer {
    pub artifact: String,
    pub tools: VideoToolIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VideoStreamKind {
    Video,
    Audio,
    Subtitle,
    Other,
}

/// Actual probe facts. Index is the source stream index, never the UI row number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VideoStreamInfo {
    pub index: u32,
    pub kind: VideoStreamKind,
    pub codec: String,
    pub time_base: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VideoProbeReceipt {
    pub source: VideoSourceRequest,
    pub producer: VideoProducer,
    pub streams: Vec<VideoStreamInfo>,
}

/// Explicit MP4 stream copy only. The host verifies these selections against a fresh probe.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemuxRequest {
    pub source: VideoSourceRequest,
    pub expected_producer: VideoProducer,
    pub streams: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteRemuxRequest {
    Probe(VideoSourceRequest),
    Remux(RemuxRequest),
}

impl RemoteRemuxRequest {
    pub fn source(&self) -> &VideoSourceRequest {
        match self {
            Self::Probe(value) => value,
            Self::Remux(value) => &value.source,
        }
    }
}

/// Host-issued transient cancellation identity, never a weft-ingest job key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteRemuxOperation {
    pub producer_node_id: String,
    pub operation_id: String,
    pub request: RemoteRemuxRequest,
}

/// Authenticated publication receipt, not a local ReadyDerivation proof.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadyRemux {
    pub output_item_id: String,
    pub published_file: ItemFile,
    pub recipe_key: String,
    pub recipe_version: u32,
    pub producer: VideoProducer,
    pub publication_command_id: String,
    pub streams: Vec<u32>,
    pub reused: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteRemuxResult {
    Probed(VideoProbeReceipt),
    Ready(ReadyRemux),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteRemuxFinished {
    pub operation: RemoteRemuxOperation,
    pub outcome: Result<RemoteRemuxResult, PreviewFailure>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
// The public two-event contract keeps Accepted(Operation) inline; wire frames remain bounded.
#[allow(clippy::large_enum_variant)]
pub enum RemoteRemuxEvent {
    Accepted(RemoteRemuxOperation),
    Finished(Box<RemoteRemuxFinished>),
}

/// Retain through Finished and normal EOF, also while cancelling. Drop is not remote drain.
/// The client withholds Finished until normal EOF has been verified.
pub type RemoteRemuxEvents = BoxStream<'static, Result<RemoteRemuxEvent, ConnectError>>;
