use super::super::{LibraryError, LibraryFile};
use crate::{ImageRegion, ImageViewport};
use trove_core::library::preview;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ImageSourceMetadata {
    pub stored_width: u32,
    pub stored_height: u32,
    pub exif_orientation: u32,
    pub oriented_width: u32,
    pub oriented_height: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct ImagePixelSize {
    pub width: u32,
    pub height: u32,
}

impl From<preview::ImageSourceMetadata> for ImageSourceMetadata {
    fn from(value: preview::ImageSourceMetadata) -> Self {
        Self {
            stored_width: value.stored_width,
            stored_height: value.stored_height,
            exif_orientation: value.exif_orientation,
            oriented_width: value.oriented_width,
            oriented_height: value.oriented_height,
        }
    }
}

impl From<preview::ImagePixelSize> for ImagePixelSize {
    fn from(value: preview::ImagePixelSize) -> Self {
        Self {
            width: value.width,
            height: value.height,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryImagePhase {
    Selected,
    PreparingPreview,
    PreviewReady,
    LoadingDetail,
    Closing,
    Closed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum LibraryImageOutputKind {
    Preview,
    Detail,
}

#[derive(Clone, Debug, PartialEq, uniffi::Record)]
pub struct LibraryImageView {
    pub selection_id: u64,
    pub selected_page_revision: u64,
    pub view_epoch: u64,
    pub viewport: Option<ImageViewport>,
    pub original_metadata: Option<ImageSourceMetadata>,
    pub phase: LibraryImagePhase,
    pub pending_epoch: Option<u64>,
    pub source_validation_pending: bool,
    pub error: Option<LibraryError>,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct LibraryImageOutputInfo {
    pub kind: LibraryImageOutputKind,
    pub selection_id: u64,
    pub selected_page_revision: u64,
    pub original: LibraryFile,
    pub output: LibraryFile,
    pub source_region: ImageRegion,
    pub output_pixels: ImagePixelSize,
    pub detail_epoch: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, uniffi::Record)]
pub struct LibraryImagePlacement {
    pub view_epoch: u64,
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
    pub clip_width: u32,
    pub clip_height: u32,
    pub resolution_limited: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct LibraryImageCloseReport {
    pub first_error: Option<LibraryError>,
    pub cleanup_errors: Vec<LibraryError>,
    pub operation_settled: bool,
    pub media_drained: bool,
}

impl LibraryImageCloseReport {
    pub(super) fn record(&mut self, error: LibraryError) {
        if self.first_error.is_none() {
            self.first_error = Some(error);
        } else {
            self.cleanup_errors.push(error);
        }
    }
}
