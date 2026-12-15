use crate::SourceDescriptor;
use weft_archive as archive;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ComicFormat {
    Zip,
    Rar,
    SevenZip,
}
impl From<archive::ArchiveFormat> for ComicFormat {
    fn from(value: archive::ArchiveFormat) -> Self {
        match value {
            archive::ArchiveFormat::Zip => Self::Zip,
            archive::ArchiveFormat::Rar => Self::Rar,
            archive::ArchiveFormat::SevenZip => Self::SevenZip,
        }
    }
}
impl From<ComicFormat> for archive::ArchiveFormat {
    fn from(value: ComicFormat) -> Self {
        match value {
            ComicFormat::Zip => Self::Zip,
            ComicFormat::Rar => Self::Rar,
            ComicFormat::SevenZip => Self::SevenZip,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ComicAccess {
    IndexedEntry,
    SequentialReplay,
}
impl From<archive::ArchiveAccess> for ComicAccess {
    fn from(value: archive::ArchiveAccess) -> Self {
        match value {
            archive::ArchiveAccess::IndexedEntry => Self::IndexedEntry,
            archive::ArchiveAccess::SequentialReplay => Self::SequentialReplay,
        }
    }
}
impl From<ComicAccess> for archive::ArchiveAccess {
    fn from(value: ComicAccess) -> Self {
        match value {
            ComicAccess::IndexedEntry => Self::IndexedEntry,
            ComicAccess::SequentialReplay => Self::SequentialReplay,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ComicAvailability {
    Readable,
    Encrypted,
    UnsupportedCompression,
    TooLarge,
}
impl From<archive::PageAvailability> for ComicAvailability {
    fn from(value: archive::PageAvailability) -> Self {
        match value {
            archive::PageAvailability::Readable => Self::Readable,
            archive::PageAvailability::Encrypted => Self::Encrypted,
            archive::PageAvailability::UnsupportedCompression => Self::UnsupportedCompression,
            archive::PageAvailability::TooLarge => Self::TooLarge,
        }
    }
}
impl From<ComicAvailability> for archive::PageAvailability {
    fn from(value: ComicAvailability) -> Self {
        match value {
            ComicAvailability::Readable => Self::Readable,
            ComicAvailability::Encrypted => Self::Encrypted,
            ComicAvailability::UnsupportedCompression => Self::UnsupportedCompression,
            ComicAvailability::TooLarge => Self::TooLarge,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ComicMode {
    Paged,
    DoublePage,
    VerticalStrip,
}
impl From<archive::ReadingMode> for ComicMode {
    fn from(value: archive::ReadingMode) -> Self {
        match value {
            archive::ReadingMode::Paged => Self::Paged,
            archive::ReadingMode::DoublePage => Self::DoublePage,
            archive::ReadingMode::VerticalStrip => Self::VerticalStrip,
        }
    }
}
impl From<ComicMode> for archive::ReadingMode {
    fn from(value: ComicMode) -> Self {
        match value {
            ComicMode::Paged => Self::Paged,
            ComicMode::DoublePage => Self::DoublePage,
            ComicMode::VerticalStrip => Self::VerticalStrip,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ComicDirection {
    LeftToRight,
    RightToLeft,
}
impl From<archive::ReadingDirection> for ComicDirection {
    fn from(value: archive::ReadingDirection) -> Self {
        match value {
            archive::ReadingDirection::LeftToRight => Self::LeftToRight,
            archive::ReadingDirection::RightToLeft => Self::RightToLeft,
        }
    }
}
impl From<ComicDirection> for archive::ReadingDirection {
    fn from(value: ComicDirection) -> Self {
        match value {
            ComicDirection::LeftToRight => Self::LeftToRight,
            ComicDirection::RightToLeft => Self::RightToLeft,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ComicTurn {
    Forward,
    Backward,
}
impl From<archive::Turn> for ComicTurn {
    fn from(value: archive::Turn) -> Self {
        match value {
            archive::Turn::Forward => Self::Forward,
            archive::Turn::Backward => Self::Backward,
        }
    }
}
impl From<ComicTurn> for archive::Turn {
    fn from(value: ComicTurn) -> Self {
        match value {
            ComicTurn::Forward => Self::Forward,
            ComicTurn::Backward => Self::Backward,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ComicInfo {
    pub source: SourceDescriptor,
    pub archive_key: String,
    pub format: ComicFormat,
    pub access: ComicAccess,
    pub backend: String,
    pub page_count: u32,
    pub skipped_entries: u32,
    pub decoder_scratch_bytes: Option<u64>,
}
impl From<archive::ArchiveInfo> for ComicInfo {
    fn from(value: archive::ArchiveInfo) -> Self {
        Self {
            source: value.source.into(),
            archive_key: value.archive_key,
            format: value.format.into(),
            access: value.access.into(),
            backend: value.backend,
            page_count: value.page_count,
            skipped_entries: value.skipped_entries,
            decoder_scratch_bytes: value.decoder_scratch_bytes,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ComicPageInfo {
    pub archive_key: String,
    pub entry: u32,
    pub name: String,
    pub encoded_size: u64,
    pub availability: ComicAvailability,
}
impl From<archive::PageInfo> for ComicPageInfo {
    fn from(value: archive::PageInfo) -> Self {
        Self {
            archive_key: value.id.archive_key,
            entry: value.id.entry,
            name: value.name,
            encoded_size: value.encoded_size,
            availability: value.availability.into(),
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ComicCursor {
    pub archive_key: String,
    pub next: u32,
}
impl From<ComicCursor> for archive::PageCursor {
    fn from(value: ComicCursor) -> Self {
        Self {
            archive_key: value.archive_key,
            next: value.next,
        }
    }
}
impl From<archive::PageCursor> for ComicCursor {
    fn from(value: archive::PageCursor) -> Self {
        Self {
            archive_key: value.archive_key,
            next: value.next,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ComicIndexPage {
    pub first: u32,
    pub pages: Vec<ComicPageInfo>,
    pub previous: Option<ComicCursor>,
    pub next: Option<ComicCursor>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ComicReadCost {
    pub access: ComicAccess,
    pub cache_hit: bool,
    pub source_bytes: u64,
    pub discarded_bytes: u64,
    pub entries_visited: u32,
}
impl From<archive::ReadCost> for ComicReadCost {
    fn from(value: archive::ReadCost) -> Self {
        Self {
            access: value.access.into(),
            cache_hit: value.cache_hit,
            source_bytes: value.source_bytes,
            discarded_bytes: value.discarded_bytes,
            entries_visited: value.entries_visited,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ComicReaderState {
    pub generation: u64,
    pub mode: ComicMode,
    pub direction: ComicDirection,
    pub page_count: u32,
    pub first: u32,
    pub can_turn_forward: bool,
    pub can_turn_backward: bool,
    pub left_turn: ComicTurn,
    pub right_turn: ComicTurn,
    pub visible: Vec<u32>,
    pub prefetch: Vec<u32>,
    pub closed: bool,
}
impl From<archive::ReaderState> for ComicReaderState {
    fn from(value: archive::ReaderState) -> Self {
        use ComicTurn::{Backward, Forward};
        let (left_turn, right_turn) = match value.direction {
            archive::ReadingDirection::LeftToRight => (Backward, Forward),
            archive::ReadingDirection::RightToLeft => (Forward, Backward),
        };
        Self {
            can_turn_forward: !value.closed && value.first < value.page_count.saturating_sub(1),
            can_turn_backward: !value.closed && value.first > 0,
            left_turn,
            right_turn,
            generation: value.generation,
            mode: value.mode.into(),
            direction: value.direction.into(),
            page_count: value.page_count,
            first: value.first,
            visible: value.visible,
            prefetch: value.prefetch,
            closed: value.closed,
        }
    }
}

/// Flat, typed failures preserve archive reader limits and underlying shared media runtime error categories.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum ComicError {
    #[error("archive structure is invalid")]
    Format,
    #[error("archive bytes failed validation")]
    Integrity,
    #[error("encrypted pages are unsupported")]
    Encrypted,
    #[error("archive format or compression is unsupported")]
    Unsupported,
    #[error("invalid page or reading command")]
    InvalidInput,
    #[error("archive has no readable image entries")]
    NoPages,
    #[error("archive worker failed")]
    Worker,
    #[error("archive index read limit")]
    IndexBytes,
    #[error("archive entry count limit")]
    Entries,
    #[error("archive name bytes limit")]
    Names,
    #[error("encoded page byte limit")]
    PageBytes,
    #[error("sequential replay byte limit")]
    SequentialBytes,
    #[error("native input byte limit")]
    NativeInputBytes,
    #[error("source changed")]
    SourceChanged,
    #[error("source read failed")]
    Io,
    #[error("source is closed")]
    Closed,
    #[error("request cancelled")]
    Cancelled,
    #[error("stale reading generation")]
    Stale,
    #[error("resource budget exhausted")]
    Busy,
    #[error("media backend failed")]
    Backend,
}
impl From<archive::ArchiveError> for ComicError {
    fn from(value: archive::ArchiveError) -> Self {
        use archive::{ArchiveError as E, Limit as L};
        use weft_media::MediaError as M;
        match value {
            E::Format => Self::Format,
            E::Integrity => Self::Integrity,
            E::Encrypted => Self::Encrypted,
            E::Unsupported => Self::Unsupported,
            E::InvalidInput => Self::InvalidInput,
            E::NoPages => Self::NoPages,
            E::Worker => Self::Worker,
            E::Limit(limit) => match limit {
                L::IndexBytes => Self::IndexBytes,
                L::Entries => Self::Entries,
                L::Names => Self::Names,
                L::PageBytes => Self::PageBytes,
                L::SequentialBytes => Self::SequentialBytes,
                L::NativeInputBytes => Self::NativeInputBytes,
            },
            E::Media(error) => match error {
                M::InvalidInput => Self::InvalidInput,
                M::SourceChanged => Self::SourceChanged,
                M::Integrity => Self::Integrity,
                M::Unsupported => Self::Unsupported,
                M::Io => Self::Io,
                M::Closed => Self::Closed,
                M::Cancelled => Self::Cancelled,
                M::Stale => Self::Stale,
                M::Busy => Self::Busy,
                M::Worker => Self::Worker,
                M::Backend => Self::Backend,
            },
        }
    }
}
