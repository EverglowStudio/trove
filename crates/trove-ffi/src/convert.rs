use crate::types::*;
use weft_media as media;

// Both directions are required for source callbacks and observed capabilities.
macro_rules! bidirectional {
    ($name:ident, |$v:ident| $body:expr) => {
        impl From<media::$name> for $name {
            fn from($v: media::$name) -> Self {
                $body
            }
        }
        impl From<$name> for media::$name {
            fn from($v: $name) -> Self {
                $body
            }
        }
    };
}

bidirectional!(MediaCloseResult, |v| Self {
    first_error: v.first_error.map(Into::into),
    cleanup_errors: v.cleanup_errors.into_iter().map(Into::into).collect(),
    omitted_cleanup_errors: v.omitted_cleanup_errors,
});
bidirectional!(SourceDescriptor, |v| Self {
    identity: v.identity.into(),
    size: v.size,
    representation: v.representation.into(),
    channel: v.channel.into(),
});
bidirectional!(TrackInfo, |v| Self {
    id: v.id,
    kind: v.kind.into(),
    label: v.label
});
bidirectional!(BackendCapabilities, |v| Self {
    backend: v.backend,
    platform: v.platform,
    kind: v.kind.into(),
    container: v.container,
    video_codec: v.video_codec,
    audio_codec: v.audio_codec,
    profile: v.profile,
    output: v.output,
    hardware_decode: v.hardware_decode.into(),
    seamless_renewal: v.seamless_renewal.into(),
    duration_us: v.duration_us,
    tracks: v.tracks.into_iter().map(Into::into).collect(),
});

macro_rules! payload_conversions {
    ($name:ident { $($variant:ident $( { $($field:ident),* } )?),* $(,)? }) => {
        impl From<media::$name> for $name {
            fn from(value: media::$name) -> Self {
                match value { $(media::$name::$variant $( { $($field),* } )? =>
                    Self::$variant $( { $($field: $field.into()),* } )?),* }
            }
        }
        impl From<$name> for media::$name {
            fn from(value: $name) -> Self {
                match value { $($name::$variant $( { $($field),* } )? =>
                    Self::$variant $( { $($field: $field.into()),* } )?),* }
            }
        }
    };
}

payload_conversions!(SourceIdentity { Cas { hash }, Versioned { source_id, version } });
payload_conversions!(Representation { Original, Remux { original }, Proxy { original }, Preview { original } });
payload_conversions!(ReadChannel { Pinned, Renewable { channel_id } });
payload_conversions!(MediaError {
    Closed,
    Cancelled,
    Stale,
    SourceChanged,
    Busy,
    InvalidInput,
    Unsupported,
    Integrity,
    Io,
    Worker,
    Backend,
});

impl From<media::BudgetUsage> for BudgetUsage {
    fn from(v: media::BudgetUsage) -> Self {
        Self {
            compressed_bytes: v.compressed_bytes,
            decoded_bytes: v.decoded_bytes,
            in_flight: v.in_flight,
            prefetch_in_flight: v.prefetch_in_flight,
            resources: v.resources,
            decoder_scratch_bytes: v.decoder_scratch_bytes,
            gpu_bytes: v.gpu_bytes,
        }
    }
}

impl From<media::PlaybackTarget> for PlaybackTarget {
    fn from(v: media::PlaybackTarget) -> Self {
        Self {
            intent: v.intent.into(),
            seek_us: v.seek_us,
            rate: v.rate,
            audio_track: v.audio_track,
            subtitle_track: v.subtitle_track,
        }
    }
}

impl From<MediaCommand> for media::MediaCommand {
    fn from(v: MediaCommand) -> Self {
        match v {
            MediaCommand::Play => Self::Play,
            MediaCommand::Pause => Self::Pause,
            MediaCommand::Seek { position_us } => Self::Seek { position_us },
            MediaCommand::SetRate { rate } => Self::SetRate { rate },
            MediaCommand::SelectTrack { kind, id } => Self::SelectTrack {
                kind: kind.into(),
                id,
            },
            MediaCommand::Close => Self::Close,
        }
    }
}

impl From<media::BackendRequest> for BackendRequest {
    fn from(v: media::BackendRequest) -> Self {
        Self {
            sequence: v.sequence,
            generation: v.generation,
            source: v.source.into(),
            target: v.target.into(),
        }
    }
}

impl From<BackendReport> for media::BackendReport {
    fn from(v: BackendReport) -> Self {
        Self {
            sequence: v.sequence,
            generation: v.generation,
            event: v.event.into(),
        }
    }
}

impl From<BackendEvent> for media::BackendEvent {
    fn from(v: BackendEvent) -> Self {
        match v {
            BackendEvent::Opened { capabilities } => Self::Opened {
                capabilities: capabilities.into(),
            },
            BackendEvent::Playback {
                phase,
                position_us,
                rate,
            } => Self::Playback {
                phase: phase.into(),
                position_us,
                rate,
            },
            BackendEvent::Seeked { position_us } => Self::Seeked { position_us },
            BackendEvent::Presented { position_us } => Self::Presented { position_us },
            BackendEvent::TracksSelected { audio, subtitle } => {
                Self::TracksSelected { audio, subtitle }
            }
            BackendEvent::Resources {
                decoder_scratch_bytes,
                gpu_bytes,
            } => Self::Resources {
                decoder_scratch_bytes,
                gpu_bytes,
            },
            BackendEvent::Unsupported => Self::Unsupported,
            BackendEvent::Failed { error } => Self::Failed {
                error: error.into(),
            },
            BackendEvent::Closed { result } => Self::Closed {
                result: result.into(),
            },
        }
    }
}

impl From<media::MediaState> for MediaState {
    fn from(v: media::MediaState) -> Self {
        use media::MediaPhase::*;
        let live = v.error.is_none() && !matches!(v.phase, Closing | Closed | Failed | Unsupported);
        Self {
            can_play_as_video: crate::reader::admit_reader(&v).unwrap_or(false),
            can_control_video: live
                && v.capabilities
                    .as_ref()
                    .is_some_and(|caps| caps.kind == media::MediaKind::Video),
            sequence: v.sequence,
            generation: v.generation,
            source: v.source.into(),
            phase: v.phase.into(),
            desired: v.desired.into(),
            observed_position_us: v.observed_position_us,
            observed_rate: v.observed_rate,
            observed_audio_track: v.observed_audio_track,
            observed_subtitle_track: v.observed_subtitle_track,
            presented_reports: v.presented_reports,
            capabilities: v.capabilities.map(Into::into),
            source_renewals: v.source_renewals,
            budget: v.budget.into(),
            error: v.error.map(Into::into),
            close_result: v.close_result.map(Into::into),
        }
    }
}
