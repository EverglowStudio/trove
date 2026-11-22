/// The workspace and connection come from the owning Library.
#[derive(Clone, uniffi::Record)]
pub struct CaptureConfig {
    pub parent_item_id: Option<String>,
    pub route: CaptureRoute,
    pub max_file_bytes: u64,
    pub extension_origin: String,
    /// Numeric IPv4 loopback only; use 19281 for the browser helper, zero in isolated tests.
    pub listen_port: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CaptureRoute {
    Direct,
    Node { node_id: String },
    Pool { pool_id: String },
}

/// Ephemeral extension authorization. Deliberately has no Debug or serialization.
#[derive(Clone, uniffi::Record)]
pub struct CaptureConnection {
    pub endpoint: String,
    pub capture_token: String,
    pub expires_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CaptureErrorKind {
    Closed,
    Busy,
    Unsupported,
    InvalidInput,
    Conflict,
    Schema,
    Storage,
    Receiver,
    Io,
    Worker,
    Host,
    Canceled,
    Unknown,
    InvalidArgument,
    DeadlineExceeded,
    NotFound,
    AlreadyExists,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Aborted,
    OutOfRange,
    Unimplemented,
    Internal,
    Unavailable,
    DataLoss,
    Unauthenticated,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureFailure {
    pub kind: CaptureErrorKind,
    /// Only a validated Management error ID; never an arbitrary RPC message.
    pub error_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum CaptureError {
    #[error("capture operation failed")]
    Failed {
        first_error: CaptureFailure,
        cleanup_errors: Vec<CaptureFailure>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureCloseReport {
    /// Local receiver/observation completion only; never NAS cancellation or transport ACK.
    pub local_drained: bool,
    pub first_error: Option<CaptureFailure>,
    pub cleanup_errors: Vec<CaptureFailure>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CaptureReceiptState {
    Accepted,
    Claimed,
    Revoked,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureReceipt {
    pub version: u32,
    pub capture_id: String,
    pub page_id: String,
    pub media_ids: Vec<String>,
    pub expires_at_ms: u64,
    pub state: CaptureReceiptState,
}

/// Public Job identity, status and compacted receipts; raw failure diagnostics stay in Management.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureJob {
    pub command_id: String,
    pub source_id: String,
    pub state: String,
    pub attempt: Option<u64>,
    pub revision: Option<u64>,
    pub targets: u64,
    pub published_files: u64,
    pub published_bytes: u64,
    pub failure_kind: Option<String>,
    pub error_id: Option<String>,
    pub compacted_result: Option<CaptureCompactedResult>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CaptureCompactedResult {
    Compacting {
        receipt: CapturePublicationCompleted,
    },
    Compacted {
        receipt: CapturePublicationCompleted,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CapturePublicationJobKey {
    pub namespace: String,
    pub command_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CapturePublicationReference {
    pub namespace: String,
    pub publication_scope: String,
    pub target_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CapturePublicationCompleted {
    pub key: Option<CapturePublicationJobKey>,
    pub request_digest: String,
    pub root: Option<CapturePublicationReference>,
    pub root_item_id: String,
    pub root_object_revision: u64,
    pub targets: u64,
    pub placements: u64,
    pub published_files: u64,
    pub published_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureMapping {
    pub provider: String,
    pub remote_id: String,
    pub version: String,
    pub item_id: String,
    pub entry_id: Option<String>,
    pub parent_item_id: Option<String>,
    pub directory: bool,
    pub source_id: String,
    pub target_key: String,
}

/// The Wasm bridge passes record fields by value; native snapshots keep boxed Jobs.
#[cfg(target_arch = "wasm32")]
pub type CaptureOutcomeJob = CaptureJob;
#[cfg(not(target_arch = "wasm32"))]
pub type CaptureOutcomeJob = Box<CaptureJob>;

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
#[cfg_attr(
    target_arch = "wasm32",
    expect(
        clippy::large_enum_variant,
        reason = "the UniFFI Wasm bridge requires enum record payloads by value"
    )
)]
pub enum CaptureOutcome {
    Job { job: CaptureOutcomeJob },
    Failed { error: CaptureError },
    CancelledBeforeDispatch,
    Unconfirmed { error: CaptureError },
    Detached,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum CaptureRemoteStage {
    Preparing,
    Submitting,
    Starting,
    Observing,
    Unconfirmed,
    Settled,
    Detached,
}

/// Current NAS availability under the original mapping, not historical version-to-hash proof.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureReadyFile {
    pub mapping: CaptureMapping,
    pub hash: String,
    pub size: u64,
    pub verified_bytes: u64,
    pub media_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureRemoteObservation {
    pub stage: CaptureRemoteStage,
    pub node_id: String,
    pub service_generation: String,
    pub remote_id: Option<String>,
    pub mapping: Option<CaptureMapping>,
    pub ready: Option<CaptureReadyFile>,
    pub progress: Option<crate::library::LibraryJobProgress>,
    pub failure: Option<CaptureError>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureTransfer {
    pub receipt: CaptureReceipt,
    pub command_id: String,
    pub source_id: Option<String>,
    pub job: Option<CaptureJob>,
    pub outcome: Option<CaptureOutcome>,
    pub remote: Option<CaptureRemoteObservation>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct CaptureSnapshot {
    pub accepting: bool,
    pub closed: bool,
    pub transfers: Vec<CaptureTransfer>,
    pub evicted: u64,
    pub cancelled_before_dispatch: u64,
    pub failure: Option<CaptureError>,
}

impl CaptureError {
    pub(in crate::library) fn kind(kind: CaptureErrorKind) -> Self {
        Self::Failed {
            first_error: CaptureFailure {
                kind,
                error_id: None,
            },
            cleanup_errors: Vec::new(),
        }
    }
}

impl CaptureCloseReport {
    pub(in crate::library) fn settled(error: Option<CaptureError>, local_drained: bool) -> Self {
        match error {
            Some(CaptureError::Failed {
                first_error,
                cleanup_errors,
            }) => Self {
                local_drained,
                first_error: Some(first_error),
                cleanup_errors,
            },
            None => Self {
                local_drained,
                first_error: None,
                cleanup_errors: Vec::new(),
            },
        }
    }
}
