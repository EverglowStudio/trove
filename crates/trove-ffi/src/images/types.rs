use crate::{MediaError, SourceDescriptor, SourceIdentity};
use weft_media::images as image;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ImageFormat {
    Png,
    Jpeg,
    Gif,
    Tiff,
    Webp,
    Avif,
    Bmp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ImagePass {
    Fit,
    Detail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ImageDerivativeReason {
    EncodedInputLimit,
    WholeDecodeLimit,
    MetadataOutsideProbe,
    TileReaderRequired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum ImagePhase {
    Probing,
    AwaitingMetadata,
    Ready,
    Decoding,
    Submitted,
    DerivativeRequired,
    Unsupported,
    Failed,
    Closing,
    Closed,
}

macro_rules! unit_enum_conversions {
    ($name:ident { $($variant:ident),+ $(,)? }) => {
        impl From<image::$name> for $name {
            fn from(v: image::$name) -> Self { match v { $(image::$name::$variant => Self::$variant),+ } }
        }
        impl From<$name> for image::$name {
            fn from(v: $name) -> Self { match v { $($name::$variant => Self::$variant),+ } }
        }
    };
}
unit_enum_conversions!(ImageFormat {
    Png,
    Jpeg,
    Gif,
    Tiff,
    Webp,
    Avif,
    Bmp
});
unit_enum_conversions!(ImagePass { Fit, Detail });
unit_enum_conversions!(ImageDerivativeReason {
    EncodedInputLimit,
    WholeDecodeLimit,
    MetadataOutsideProbe,
    TileReaderRequired
});
unit_enum_conversions!(ImagePhase {
    Probing,
    AwaitingMetadata,
    Ready,
    Decoding,
    Submitted,
    DerivativeRequired,
    Unsupported,
    Failed,
    Closing,
    Closed
});

#[derive(Clone, Debug, uniffi::Enum)]
pub enum ImageLayout {
    WholeImage,
    Strips { rows_per_strip: u32 },
    Tiles { width: u32, height: u32 },
    Unknown,
}
impl From<image::ImageLayout> for ImageLayout {
    fn from(v: image::ImageLayout) -> Self {
        match v {
            image::ImageLayout::WholeImage => Self::WholeImage,
            image::ImageLayout::Strips { rows_per_strip } => Self::Strips { rows_per_strip },
            image::ImageLayout::Tiles { width, height } => Self::Tiles { width, height },
            image::ImageLayout::Unknown => Self::Unknown,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageHeader {
    pub format: ImageFormat,
    pub stored_width: u32,
    pub stored_height: u32,
    pub layout: ImageLayout,
}
impl From<image::ImageHeader> for ImageHeader {
    fn from(v: image::ImageHeader) -> Self {
        Self {
            format: v.format.into(),
            stored_width: v.stored_width,
            stored_height: v.stored_height,
            layout: v.layout.into(),
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageMetadata {
    pub width: u32,
    pub height: u32,
    pub frame_count: u32,
    pub loop_count: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, uniffi::Record)]
pub struct ImageViewport {
    pub width: u32,
    pub height: u32,
    pub zoom: f64,
    pub center_x: f64,
    pub center_y: f64,
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageRegion {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

macro_rules! record_conversions {
    ($name:ident { $($field:ident),* $(,)? }) => {
        impl From<image::$name> for $name {
            fn from(v: image::$name) -> Self { Self { $($field: v.$field),* } }
        }
        impl From<$name> for image::$name {
            fn from(v: $name) -> Self { Self { $($field: v.$field),* } }
        }
    };
}
record_conversions!(ImageMetadata {
    width,
    height,
    frame_count,
    loop_count
});
record_conversions!(ImageViewport {
    width,
    height,
    zoom,
    center_x,
    center_y
});
record_conversions!(ImageRegion {
    x,
    y,
    width,
    height
});

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageDecodeRequest {
    pub generation: u64,
    pub source_generation: u64,
    pub frame_index: u32,
    pub pass: ImagePass,
    pub decode_max_edge: u32,
    pub region: ImageRegion,
    pub output_width: u32,
    pub output_height: u32,
}
impl From<image::ImageDecodeRequest> for ImageDecodeRequest {
    fn from(v: image::ImageDecodeRequest) -> Self {
        Self {
            generation: v.generation,
            source_generation: v.source_generation,
            frame_index: v.frame_index,
            pass: v.pass.into(),
            decode_max_edge: v.decode_max_edge,
            region: v.region.into(),
            output_width: v.output_width,
            output_height: v.output_height,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageDerivativeRequest {
    pub original: SourceIdentity,
    pub reason: ImageDerivativeReason,
    pub frame_index: u32,
    pub region: Option<ImageRegion>,
    pub max_edge: u32,
    pub recipe_version: u32,
}
impl From<image::ImageDerivativeRequest> for ImageDerivativeRequest {
    fn from(v: image::ImageDerivativeRequest) -> Self {
        Self {
            original: v.original.into(),
            reason: v.reason.into(),
            frame_index: v.frame_index,
            region: v.region.map(Into::into),
            max_edge: v.max_edge,
            recipe_version: v.recipe_version,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageReceipt {
    pub generation: u64,
    pub frame_index: u32,
    pub pass: ImagePass,
    pub width: u32,
    pub height: u32,
}
impl From<image::ImageReceipt> for ImageReceipt {
    fn from(v: image::ImageReceipt) -> Self {
        Self {
            generation: v.generation,
            frame_index: v.frame_index,
            pass: v.pass.into(),
            width: v.width,
            height: v.height,
        }
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct ImageState {
    pub sequence: u64,
    pub generation: u64,
    pub source_generation: u64,
    pub source: SourceDescriptor,
    pub header: Option<ImageHeader>,
    pub metadata: Option<ImageMetadata>,
    pub viewport: Option<ImageViewport>,
    pub phase: ImagePhase,
    pub frame_index: u32,
    pub animating: bool,
    pub can_adjust_view: bool,
    pub can_animate: bool,
    pub submitted: Option<ImageReceipt>,
    pub derivative: Option<ImageDerivativeRequest>,
    pub error: Option<MediaError>,
    pub close_complete: bool,
    pub close_error: Option<MediaError>,
}
fn can_adjust_view(state: &image::ImageState) -> bool {
    (state.derivative.is_none() || super::preview_limits(state).is_ok())
        && state.error.is_none()
        && !matches!(
            state.phase,
            image::ImagePhase::Closing | image::ImagePhase::Closed
        )
}

pub(super) fn can_animate(state: &image::ImageState) -> bool {
    can_adjust_view(state)
        && state
            .metadata
            .as_ref()
            .is_some_and(|metadata| metadata.frame_count > 1)
}

impl From<image::ImageState> for ImageState {
    fn from(v: image::ImageState) -> Self {
        Self {
            can_adjust_view: can_adjust_view(&v),
            can_animate: can_animate(&v),
            sequence: v.sequence,
            generation: v.generation,
            source_generation: v.source_generation,
            source: v.source.into(),
            header: v.header.map(Into::into),
            metadata: v.metadata.map(Into::into),
            viewport: v.viewport.map(Into::into),
            phase: v.phase.into(),
            frame_index: v.frame_index,
            animating: v.animating,
            submitted: v.submitted.map(Into::into),
            derivative: v.derivative.map(Into::into),
            error: v.error.map(Into::into),
            close_complete: v.close_complete,
            close_error: v.close_error.map(Into::into),
        }
    }
}
