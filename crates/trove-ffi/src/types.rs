//! Typed product boundary for weft-media. No host-side business state is stored here.

macro_rules! unit_enum {
    ($name:ident { $($variant:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
        pub enum $name { $($variant),+ }
        impl From<weft_media::$name> for $name {
            fn from(value: weft_media::$name) -> Self {
                match value { $(weft_media::$name::$variant => Self::$variant),+ }
            }
        }
        impl From<$name> for weft_media::$name {
            fn from(value: $name) -> Self {
                match value { $($name::$variant => Self::$variant),+ }
            }
        }
    };
}

unit_enum!(WorkPriority {
    Visible,
    AdjacentPrefetch
});
unit_enum!(ResourceKind {
    Compressed,
    Decoded
});
unit_enum!(MediaPhase {
    Opening,
    Ready,
    Playing,
    Paused,
    Seeking,
    Buffering,
    Ended,
    Unsupported,
    Failed,
    Closing,
    Closed,
});
unit_enum!(PlaybackIntent {
    Paused,
    Playing,
    Closed
});
unit_enum!(TrackKind { Audio, Subtitle });
unit_enum!(Evidence {
    Pending,
    Supported,
    Unsupported
});
unit_enum!(MediaKind {
    Image,
    Video,
    Comic
});

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SourceIdentity {
    Cas { hash: String },
    Versioned { source_id: String, version: String },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum Representation {
    Original,
    Remux { original: SourceIdentity },
    Proxy { original: SourceIdentity },
    Preview { original: SourceIdentity },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ReadChannel {
    Pinned,
    Renewable { channel_id: String },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct SourceDescriptor {
    pub identity: SourceIdentity,
    pub size: u64,
    pub representation: Representation,
    pub channel: ReadChannel,
}

/// One physical read. Only explicit expiry can trigger a bounded renewal.
#[derive(Clone, Debug, uniffi::Enum)]
pub enum SourceRead {
    Data {
        source: SourceDescriptor,
        bytes: Vec<u8>,
    },
    Expired,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct BudgetUsage {
    pub compressed_bytes: u64,
    pub decoded_bytes: u64,
    pub in_flight: u32,
    pub prefetch_in_flight: u32,
    pub resources: u32,
    pub decoder_scratch_bytes: Option<u64>,
    pub gpu_bytes: Option<u64>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct PlaybackTarget {
    pub intent: PlaybackIntent,
    pub seek_us: Option<u64>,
    pub rate: f64,
    pub audio_track: Option<String>,
    pub subtitle_track: Option<String>,
}

#[derive(Clone, Debug, uniffi::Enum)]
pub enum MediaCommand {
    Play,
    Pause,
    Seek { position_us: u64 },
    SetRate { rate: f64 },
    SelectTrack { kind: TrackKind, id: Option<String> },
    Close,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct BackendRequest {
    pub sequence: u64,
    pub generation: u64,
    pub source: SourceDescriptor,
    pub target: PlaybackTarget,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct TrackInfo {
    pub id: String,
    pub kind: TrackKind,
    pub label: String,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct BackendCapabilities {
    pub backend: String,
    pub platform: String,
    pub kind: MediaKind,
    pub container: String,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub profile: Option<String>,
    pub output: String,
    pub hardware_decode: Evidence,
    pub seamless_renewal: Evidence,
    pub duration_us: Option<u64>,
    pub tracks: Vec<TrackInfo>,
}

#[derive(Clone, Debug, uniffi::Enum)]
pub enum BackendEvent {
    Opened {
        capabilities: BackendCapabilities,
    },
    Playback {
        phase: MediaPhase,
        position_us: u64,
        rate: f64,
    },
    Seeked {
        position_us: u64,
    },
    Presented {
        position_us: u64,
    },
    TracksSelected {
        audio: Option<String>,
        subtitle: Option<String>,
    },
    Resources {
        decoder_scratch_bytes: Option<u64>,
        gpu_bytes: Option<u64>,
    },
    Unsupported,
    Failed {
        error: MediaError,
    },
    /// Only errors not already accepted by Rust belong in this final report.
    Closed {
        result: MediaCloseResult,
    },
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct BackendReport {
    pub sequence: u64,
    pub generation: u64,
    pub event: BackendEvent,
}

/// Retained media outcome. An absent MediaState.close_result is still pending.
#[derive(Clone, Debug, Default, PartialEq, Eq, uniffi::Record)]
pub struct MediaCloseResult {
    pub first_error: Option<MediaError>,
    /// Ordered subsequent errors, at most 16. Equal error classes stay distinct.
    pub cleanup_errors: Vec<MediaError>,
    /// Saturating count of further errors; nonzero means incomplete detail, not success.
    pub omitted_cleanup_errors: u32,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct MediaState {
    pub sequence: u64,
    pub generation: u64,
    pub source: SourceDescriptor,
    pub phase: MediaPhase,
    pub can_play_as_video: bool,
    pub can_control_video: bool,
    pub desired: PlaybackTarget,
    pub observed_position_us: Option<u64>,
    pub observed_rate: Option<f64>,
    pub observed_audio_track: Option<String>,
    pub observed_subtitle_track: Option<String>,
    pub presented_reports: u64,
    pub capabilities: Option<BackendCapabilities>,
    pub source_renewals: u64,
    pub budget: BudgetUsage,
    pub error: Option<MediaError>,
    pub close_result: Option<MediaCloseResult>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum MediaError {
    #[error("media session is closing or closed")]
    Closed,
    #[error("media request is cancelled")]
    Cancelled,
    #[error("media generation or backend request is stale")]
    Stale,
    #[error("media source identity, version or size changed")]
    SourceChanged,
    #[error("media capacity is exhausted")]
    Busy,
    #[error("media input or backend report is invalid")]
    InvalidInput,
    #[error("media operation is unsupported")]
    Unsupported,
    #[error("media source integrity verification failed")]
    Integrity,
    #[error("media source I/O failed")]
    Io,
    #[error("media worker failed")]
    Worker,
    #[error("media backend failed")]
    Backend,
}

impl From<uniffi::UnexpectedUniFFICallbackError> for MediaError {
    fn from(_: uniffi::UnexpectedUniFFICallbackError) -> Self {
        // Do not expose arbitrary host exception payloads through shared state.
        Self::Worker
    }
}
