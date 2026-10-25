use futures::stream::BoxStream;
use std::time::Duration;
use weft_core::{ConnectError, items::ItemFile};

pub const MAX_CONTROL_BYTES: usize = 16 * 1024;
pub const MAX_FRAME_BYTES: usize = 32 * 1024;
pub const MAX_EVENTS: usize = 2;
pub const CONTROL_TIMEOUT: Duration = Duration::from_secs(240);
pub const MAX_FAILURE_CAUSES: usize = 32;
pub const RECIPE_VERSION: u32 = 1;
pub const THUMBNAIL_MAX_EDGE: u32 = 1024;
pub const TILE_MAX_EDGE: u32 = 2048;
pub const MAX_SOURCE_PIXELS: u64 = 67_108_864;
pub const THUMBNAIL_PATH: &str = "/trove.library.preview.v1.ImagePreview/Thumbnail";
pub const TILE_PATH: &str = "/trove.library.preview.v1.ImagePreview/Tile";
pub const CANCEL_AND_WAIT_PATH: &str = "/trove.library.preview.v1.ImagePreview/CancelAndWait";

/// Actual original header facts, including EXIF orientation. No decoder admission is implied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImageSourceMetadata {
    pub stored_width: u32,
    pub stored_height: u32,
    pub exif_orientation: u32,
    pub oriented_width: u32,
    pub oriented_height: u32,
}

/// Dimensions inspected from the actual published PNG, including durable reuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImagePixelSize {
    pub width: u32,
    pub height: u32,
}

/// Nonempty half-open coordinates in the EXIF-oriented, full-resolution original.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImageRegion {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

/// Whole-image thumbnail, frame zero, recipe one. The host supplies trusted tools.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThumbnailRequest {
    pub workspace_id: String,
    pub source_item_id: String,
    pub expected: ItemFile,
}

/// One frame-zero crop using recipe one. Epoch controls delivery, never the durable recipe key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TileRequest {
    pub workspace_id: String,
    pub source_item_id: String,
    pub expected: ItemFile,
    pub region: ImageRegion,
    pub max_edge: u32,
    pub view_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreviewRequest {
    Thumbnail(ThumbnailRequest),
    Tile(TileRequest),
}

impl PreviewRequest {
    pub fn workspace_id(&self) -> &str {
        match self {
            Self::Thumbnail(value) => &value.workspace_id,
            Self::Tile(value) => &value.workspace_id,
        }
    }

    pub fn source_item_id(&self) -> &str {
        match self {
            Self::Thumbnail(value) => &value.source_item_id,
            Self::Tile(value) => &value.source_item_id,
        }
    }

    pub fn expected(&self) -> &ItemFile {
        match self {
            Self::Thumbnail(value) => &value.expected,
            Self::Tile(value) => &value.expected,
        }
    }
}

/// A host-issued, transient cancellation identity, not a durable job key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviewOperation {
    pub producer_node_id: String,
    pub operation_id: String,
    pub request: PreviewRequest,
}

/// An authenticated host's publication receipt, never a local ReadyDerivation proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyPreview {
    pub output_item_id: String,
    pub published_file: ItemFile,
    pub recipe_key: String,
    pub recipe_version: u32,
    pub max_edge: u32,
    pub producer_artifact: String,
    pub publication_command_id: String,
    pub reused: bool,
    pub original_metadata: ImageSourceMetadata,
    pub output_pixels: ImagePixelSize,
}

/// A verified Tile publication from the authenticated source host, not a local media derivation proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyTile {
    pub output_item_id: String,
    pub published_file: ItemFile,
    pub recipe_key: String,
    pub recipe_version: u32,
    pub max_edge: u32,
    pub producer_artifact: String,
    pub publication_command_id: String,
    pub reused: bool,
    pub region: ImageRegion,
    pub view_epoch: u64,
    pub original_metadata: ImageSourceMetadata,
    pub output_pixels: ImagePixelSize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreviewReady {
    Thumbnail(ReadyPreview),
    Tile(ReadyTile),
}

/// Finite public categories. No private paths, tool output or free-form diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreviewFailureCode {
    InvalidInput,
    VersionChanged,
    NotReady,
    Busy,
    Cancelled,
    Closed,
    Unsupported,
    Storage,
    Derivation,
    Worker,
    Timeout,
    Io,
    Cas,
    Ingest,
    Host,
    Job,
    Media,
    Tool,
    Unavailable,
}

/// Retains the first cause and every subsequent cleanup cause in encounter order.
/// Nested host cleanup errors are flattened without discarding or stringifying leaves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviewFailure {
    pub primary: PreviewFailureCode,
    pub cleanup: Vec<PreviewFailureCode>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviewFinished {
    pub operation: PreviewOperation,
    pub outcome: Result<PreviewReady, PreviewFailure>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreviewEvent {
    Accepted(PreviewOperation),
    Finished(Box<PreviewFinished>),
}

/// Consumers must retain this stream through Finished and normal EOF, including cancellation.
/// Finished is withheld until EOF has been verified; transport failure is never a Ready result.
pub type PreviewEvents = BoxStream<'static, Result<PreviewEvent, ConnectError>>;
