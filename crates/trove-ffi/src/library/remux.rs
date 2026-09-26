//! Owned remote video control. Foreign callers cannot construct probe/publication receipts.

mod output;
mod remote;

use super::{LibraryError, TroveLibrary, TroveLibraryMedia, runtime::Shared};
use std::sync::{Arc, Weak};
use trove_core::library::remux::{
    RemuxRequest, VideoProbeReceipt, VideoStreamInfo, VideoStreamKind,
};

type Result<T> = std::result::Result<T, LibraryError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryVideoStreamKind {
    Video,
    Audio,
    Subtitle,
    Other,
}

/// Actual source stream index and bounded facts; array position is not a stream index.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryVideoStream {
    pub index: u32,
    pub kind: LibraryVideoStreamKind,
    pub codec: String,
    pub time_base: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u32>,
}

impl From<VideoStreamInfo> for LibraryVideoStream {
    fn from(value: VideoStreamInfo) -> Self {
        Self {
            index: value.index,
            kind: match value.kind {
                VideoStreamKind::Video => LibraryVideoStreamKind::Video,
                VideoStreamKind::Audio => LibraryVideoStreamKind::Audio,
                VideoStreamKind::Subtitle => LibraryVideoStreamKind::Subtitle,
                VideoStreamKind::Other => LibraryVideoStreamKind::Other,
            },
            codec: value.codec,
            time_base: value.time_base,
            width: value.width,
            height: value.height,
            sample_rate: value.sample_rate,
            channels: value.channels,
        }
    }
}

/// Immutable, opaque probe bound to one Library, live Original and admitted page revision.
/// Dropping this handle does not cancel a command that already retained it.
#[derive(uniffi::Object)]
pub struct TroveLibraryVideoProbe {
    original: Arc<TroveLibraryMedia>,
    owner: Weak<Shared>,
    revision: u64,
    receipt: VideoProbeReceipt,
}

#[uniffi::export]
impl TroveLibraryVideoProbe {
    pub fn streams(&self) -> Vec<LibraryVideoStream> {
        self.receipt
            .streams
            .iter()
            .cloned()
            .map(Into::into)
            .collect()
    }
}

#[uniffi::export]
impl TroveLibrary {
    /// Probe a source-only Original; no renderer/parser or derived media is opened here.
    pub async fn probe_video(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryVideoProbe>> {
        self.inner.probe_video(original).await
    }

    /// Explicit MP4 stream copy using actual indices from this Library's retained probe.
    /// Keep the Original's backend pump alive while its existing resources are drained.
    pub async fn remote_remux(
        &self,
        probe: Arc<TroveLibraryVideoProbe>,
        streams: Vec<u32>,
    ) -> Result<Arc<TroveLibraryMedia>> {
        self.inner.remote_remux(probe, streams).await
    }
}

pub(super) struct RemuxWork {
    probe: Arc<TroveLibraryVideoProbe>,
    request: RemuxRequest,
}

impl RemuxWork {
    pub(super) fn new(probe: Arc<TroveLibraryVideoProbe>, streams: Vec<u32>) -> Result<Self> {
        let request = RemuxRequest {
            source: probe.receipt.source.clone(),
            expected_producer: probe.receipt.producer.clone(),
            streams,
        };
        request.validate_for(&probe.receipt)?;
        Ok(Self { probe, request })
    }
}

pub(super) use output::{deliver_probe, prepare_probe, prepare_remux};
