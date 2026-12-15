//! Owned remote video control. Foreign callers cannot construct probe/publication receipts.

mod output;
mod remote;

use super::{LibraryError, TroveLibrary, TroveLibraryMedia, runtime::Shared};
use std::sync::{Arc, Weak};
use trove_core::library::remux::{
    MAX_SELECTED_STREAMS, RemuxRequest, VideoProbeReceipt, VideoStreamInfo, VideoStreamKind,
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

/// Checkboxes are a draft. Opening the output still requires a live source proof.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryRemuxDraft {
    pub selected: Vec<u32>,
    pub selectable: Vec<u32>,
    pub can_submit: bool,
    pub max_streams: u32,
}

impl TroveLibraryVideoProbe {
    fn request(&self, streams: Vec<u32>) -> Result<RemuxRequest> {
        let request = RemuxRequest {
            source: self.receipt.source.clone(),
            expected_producer: self.receipt.producer.clone(),
            streams,
        };
        request.validate_for(&self.receipt)?;
        Ok(request)
    }
}

#[uniffi::export]
impl TroveLibraryVideoProbe {
    /// Checkbox input is unordered. A submitted command must already be canonical.
    pub fn remux_draft(&self, mut streams: Vec<u32>) -> LibraryRemuxDraft {
        let max_streams = MAX_SELECTED_STREAMS as u32;
        if streams.len() > MAX_SELECTED_STREAMS {
            return LibraryRemuxDraft {
                selected: Vec::new(),
                selectable: Vec::new(),
                can_submit: false,
                max_streams,
            };
        }
        streams.sort_unstable();
        let can_submit = self.request(streams.clone()).is_ok();
        let selectable = self
            .receipt
            .streams
            .iter()
            .filter(|stream| {
                // Selected tracks remain removable when the draft is full.
                stream.selectable()
                    && (streams.len() < MAX_SELECTED_STREAMS || streams.contains(&stream.index))
            })
            .map(|stream| stream.index)
            .collect();
        LibraryRemuxDraft {
            selected: streams,
            selectable,
            can_submit,
            max_streams,
        }
    }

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
        let request = probe.request(streams)?;
        Ok(Self { probe, request })
    }
}

pub(super) use output::{deliver_probe, prepare_probe, prepare_remux};
