//! Common serializable errors and lightweight identifier types shared across Trove UI modules.

use serde::{Deserialize, Serialize};
use weft_core::{ConnectError, ErrorCode};

/// Stable pane identifier preserved across drag-split, merge, maximize, and restore
/// so platform hosts can re-attach native rendering surfaces without reopening media.
pub type PaneId = String;

/// Stable sidebar tab identifier.
pub type TabId = String;

/// Stable split node identifier inside a workspace pane tree.
pub type SplitId = String;

/// Stable independent view session identifier.
pub type ViewSessionId = String;

/// Serializable logical-clock debounce deadline bridging R4 `rust_state::DebounceDeadline`
/// cleanly across JSON work boundaries without requiring `rust-state/serde`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UiDebounceDeadline {
    pub scheduled_at_ms: u64,
    pub delay_ms: u64,
    pub deadline_ms: u64,
}

impl From<rust_state::DebounceDeadline> for UiDebounceDeadline {
    fn from(value: rust_state::DebounceDeadline) -> Self {
        Self {
            scheduled_at_ms: value.scheduled_at_ms,
            delay_ms: value.delay_ms,
            deadline_ms: value.deadline_ms,
        }
    }
}

impl UiDebounceDeadline {
    pub const fn into_debounce_deadline(self) -> rust_state::DebounceDeadline {
        rust_state::DebounceDeadline {
            scheduled_at_ms: self.scheduled_at_ms,
            delay_ms: self.delay_ms,
            deadline_ms: self.deadline_ms,
        }
    }
}

/// Canonical media category used for playback controls, audio routing, and badges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaItemKind {
    Image,
    Video,
    Audio,
    Comic,
    #[default]
    Other,
}

impl MediaItemKind {
    /// Whether this media kind can own an active audio playback track.
    pub const fn supports_audio(self) -> bool {
        matches!(self, Self::Video | Self::Audio)
    }

    /// Video suffixes shared by directory projection and native reader selection.
    pub fn is_video_extension(extension: &str) -> bool {
        [
            "mp4", "m4v", "mov", "webm", "mkv", "avi", "mpeg", "mpg", "ts", "m2ts", "ogv",
        ]
        .iter()
        .any(|candidate| extension.eq_ignore_ascii_case(candidate))
    }

    pub(crate) fn from_directory_file(name: &str, mime: &str) -> Self {
        let mime = mime.split(';').next().unwrap_or_default().trim();
        if (mime.is_empty() || mime.eq_ignore_ascii_case("application/octet-stream"))
            && name
                .rsplit_once('.')
                .is_some_and(|(_, ext)| Self::is_video_extension(ext))
        {
            return Self::Video;
        }
        Self::from_hint(None, Some(&mime.to_ascii_lowercase()))
    }

    /// Infer media kind from a catalog `media_kind` string or MIME type.
    pub fn from_hint(media_kind: Option<&str>, mime: Option<&str>) -> Self {
        if let Some(kind) = media_kind {
            match kind {
                "video" => return Self::Video,
                "image" | "image_set" => return Self::Image,
                "audio" => return Self::Audio,
                "comic" | "manga" => return Self::Comic,
                _ => {}
            }
        }
        if let Some(mime) = mime {
            if mime.starts_with("video/") {
                return Self::Video;
            }
            if mime.starts_with("image/") {
                return Self::Image;
            }
            if mime.starts_with("audio/") {
                return Self::Audio;
            }
            if matches!(
                mime,
                "application/vnd.comicbook+zip"
                    | "application/vnd.comicbook-rar"
                    | "application/epub+zip"
                    | "application/pdf"
            ) {
                return Self::Comic;
            }
        }
        Self::Other
    }
}

/// Typed application-visible error category for UI rendering and recovery decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UiErrorCode {
    InvalidArgument,
    NotFound,
    Conflict,
    PermissionDenied,
    Unauthenticated,
    FailedPrecondition,
    ResourceExhausted,
    Unavailable,
    DeadlineExceeded,
    Cancelled,
    OutcomeUnknown,
    VersionChanged,
    Unsupported,
    Closed,
    Internal,
}

/// Serializable, sanitized error surfaced to platform UIs.
/// Retains an optional opaque `error_id` for diagnostics without exposing secrets or raw paths.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{code:?}: {message}")]
#[serde(deny_unknown_fields)]
pub struct UiError {
    pub code: UiErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_id: Option<String>,
    #[serde(default)]
    pub retryable: bool,
}

impl UiError {
    pub fn new(code: UiErrorCode, message: impl Into<String>) -> Self {
        let retryable = matches!(
            code,
            UiErrorCode::Unavailable
                | UiErrorCode::DeadlineExceeded
                | UiErrorCode::VersionChanged
                | UiErrorCode::Conflict
        );
        Self {
            code,
            message: message.into(),
            error_id: None,
            retryable,
        }
    }

    pub fn with_error_id(mut self, error_id: impl Into<String>) -> Self {
        self.error_id = Some(error_id.into());
        self
    }

    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::InvalidArgument, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::NotFound, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::Conflict, message)
    }

    pub fn permission_denied(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::PermissionDenied, message)
    }

    pub fn unauthenticated(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::Unauthenticated, message)
    }

    pub fn failed_precondition(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::FailedPrecondition, message)
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::Unavailable, message)
    }

    pub fn version_changed(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::VersionChanged, message)
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::Unsupported, message)
    }

    pub fn closed() -> Self {
        Self::new(UiErrorCode::Closed, "UI session is closed")
    }

    pub fn cancelled() -> Self {
        Self::new(UiErrorCode::Cancelled, "operation cancelled")
    }

    pub fn outcome_unknown(message: impl Into<String>) -> Self {
        Self::new(UiErrorCode::OutcomeUnknown, message).with_retryable(false)
    }

    /// Map a write-path `ConnectError` without fabricating certainty on transport ambiguity.
    pub fn from_write_error(error: ConnectError) -> Self {
        if matches!(
            error.code,
            ErrorCode::Unavailable | ErrorCode::DeadlineExceeded | ErrorCode::Canceled
        ) {
            Self::outcome_unknown(error.to_string())
        } else {
            Self::from(error)
        }
    }
}

impl From<ConnectError> for UiError {
    fn from(error: ConnectError) -> Self {
        let code = match error.code {
            ErrorCode::InvalidArgument | ErrorCode::OutOfRange => UiErrorCode::InvalidArgument,
            ErrorCode::AlreadyExists | ErrorCode::Aborted => UiErrorCode::Conflict,
            ErrorCode::ResourceExhausted => UiErrorCode::ResourceExhausted,
            ErrorCode::DeadlineExceeded => UiErrorCode::DeadlineExceeded,
            ErrorCode::Canceled => UiErrorCode::Cancelled,
            ErrorCode::FailedPrecondition => UiErrorCode::FailedPrecondition,
            ErrorCode::NotFound => UiErrorCode::NotFound,
            ErrorCode::PermissionDenied => UiErrorCode::PermissionDenied,
            ErrorCode::Unauthenticated => UiErrorCode::Unauthenticated,
            ErrorCode::Unavailable => UiErrorCode::Unavailable,
            ErrorCode::Unimplemented => UiErrorCode::Unsupported,
            _ => UiErrorCode::Internal,
        };
        Self::new(code, error.to_string())
    }
}

impl From<weft_ui::UiError> for UiError {
    fn from(error: weft_ui::UiError) -> Self {
        let code = match error.code.as_str() {
            "InvalidArgument" => UiErrorCode::InvalidArgument,
            "NotFound" => UiErrorCode::NotFound,
            "Conflict" => UiErrorCode::Conflict,
            "PermissionDenied" => UiErrorCode::PermissionDenied,
            "Unauthenticated" => UiErrorCode::Unauthenticated,
            "FailedPrecondition" => UiErrorCode::FailedPrecondition,
            "ResourceExhausted" => UiErrorCode::ResourceExhausted,
            "Unavailable" => UiErrorCode::Unavailable,
            "DeadlineExceeded" => UiErrorCode::DeadlineExceeded,
            "Cancelled" => UiErrorCode::Cancelled,
            "OutcomeUnknown" => UiErrorCode::OutcomeUnknown,
            "Closed" => UiErrorCode::Closed,
            _ => UiErrorCode::Internal,
        };
        Self::new(code, error.message)
    }
}
