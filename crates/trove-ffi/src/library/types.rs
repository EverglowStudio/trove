use super::LibraryError;

pub const LIBRARY_PAGE_SIZE: u32 = 64;
pub const LIBRARY_MAX_MEDIA: usize = 5;
pub const LIBRARY_COMMAND_CAPACITY: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryLocation {
    Local,
    Pair { pairing_id: String },
}

/// Directory UI projection of content kind and business types. Only Metadata carrying
/// DIRECTORY_TYPE is a Folder; other Metadata cannot be navigated as a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryItemKind {
    Metadata,
    Folder,
    Document,
    Message,
    File,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryFile {
    pub hash: String,
    pub size: u64,
    pub media_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryEntry {
    pub item_id: String,
    pub entry_id: Option<String>,
    pub display_name: String,
    pub kind: LibraryItemKind,
    pub file: Option<LibraryFile>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryView {
    pub revision: u64,
    pub thumbnails: super::LibraryThumbnailsView,
    pub parent_item_id: Option<String>,
    pub entries: Vec<LibraryEntry>,
    pub through: String,
    pub has_more: bool,
    pub loading: bool,
    pub closing: bool,
    pub closed: bool,
    pub error: Option<LibraryError>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryMediaInfo {
    pub item_id: String,
    pub entry_id: Option<String>,
    pub display_name: String,
    pub file: LibraryFile,
    pub representation: crate::Representation,
}

/// Arbitrary fixed-version media target opened directly from Search, Works, Similar,
/// or Batch Results without requiring presence on the legacy current directory page.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryMediaOpenTarget {
    pub item_id: String,
    pub entry_id: String,
    pub display_name: String,
    pub expected_hash: String,
    pub expected_size: u64,
    pub media_type: String,
}

/// Completion facts, including cleanup errors, retained for every close observer.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryCloseReport {
    /// Independent Capture completion; None when no Capture start was admitted.
    pub capture: Option<super::CaptureCloseReport>,
    pub first_error: Option<LibraryError>,
    pub cleanup_errors: Vec<LibraryError>,
    pub media_drained: bool,
    /// Only background cover reads failed during a local daemon disconnect.
    /// The retained errors and media_drained still describe the original close.
    pub interrupted_cover_reads_only: bool,
    pub cache_closed: bool,
    pub client_local_drained: bool,
    pub client_cleanup_acknowledged: bool,
    /// None for an embedded Library whose outer Rust owner closes the shared Host.
    pub host_closed: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryJobTotalKind {
    Unknown,
    Estimated,
    Exact,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryJobPhase {
    Queued,
    Discover,
    Resolve,
    Probe,
    SourceDownload,
    Remux,
    Transcode,
    Transfer,
    Verify,
    Seal,
    Publish,
    Cleanup,
    Done,
    Paused,
    Cancelled,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryJobProgress {
    pub command_id: String,
    pub sequence: u64,
    pub bytes_done_total: u64,
    pub bytes_retried: u64,
    pub bytes_total: Option<u64>,
    pub total_kind: LibraryJobTotalKind,
    pub targets_done: u64,
    pub targets_known: u64,
    pub targets_final: bool,
    pub restored: bool,
    pub percent: Option<u8>,
    pub phase: LibraryJobPhase,
}
