//! Reader selection happens before a source-only image or archive owns the session.
use crate::{ComicFormat, MediaError, MediaKind, SourceDescriptor, TroveMediaSession};

/// Platform hints never establish decoder support or playback readiness.
#[derive(Clone, Debug, uniffi::Record)]
pub struct MediaFileHint {
    pub name: String,
    pub media_type: Option<String>,
    pub platform_kind: Option<MediaKind>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum MediaSelectionKind {
    Source,
    Image,
    Comic { format: ComicFormat },
    Video,
}

/// Also used to filter thumbnail candidates before opening any bytes.
#[uniffi::export]
pub fn media_selection_hint(hint: MediaFileHint) -> MediaSelectionKind {
    use ComicFormat::*;
    use MediaSelectionKind::*;
    let mime = hint.media_type.as_deref().unwrap_or_default();
    let mime = mime
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match mime.as_str() {
        "application/zip" | "application/x-cbz" | "application/vnd.comicbook+zip" => {
            return Comic { format: Zip };
        }
        "application/vnd.rar"
        | "application/x-rar"
        | "application/x-rar-compressed"
        | "application/x-cbr"
        | "application/vnd.comicbook-rar" => return Comic { format: Rar },
        "application/x-7z-compressed" => return Comic { format: SevenZip },
        _ if mime.starts_with("image/") => return Image,
        _ if mime.starts_with("video/") => return Video,
        _ => {}
    }
    let extension = hint
        .name
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase());
    match extension.as_deref().unwrap_or_default() {
        "zip" | "cbz" => Comic { format: Zip },
        "rar" | "cbr" => Comic { format: Rar },
        "7z" | "cb7" => Comic { format: SevenZip },
        "png" | "jpg" | "jpeg" | "gif" | "tif" | "tiff" | "webp" | "avif" | "bmp" => Image,
        ext if trove_ui::MediaItemKind::is_video_extension(ext) => Video,
        _ => match hint.platform_kind {
            Some(MediaKind::Image) => Image,
            Some(MediaKind::Video) => Video,
            _ => Source,
        },
    }
}

/// Check reader admission and report whether explicit video is available.
pub(super) fn admit_reader(state: &weft_media::MediaState) -> Result<bool, MediaError> {
    use weft_media::MediaPhase::*;
    if let Some(error) = &state.error {
        return Err(error.clone().into());
    }
    match state.phase {
        Opening if state.capabilities.is_none() => {
            Ok(state.source.representation == weft_media::Representation::Original)
        }
        Closing | Closed => Err(MediaError::Closed),
        Unsupported => Err(MediaError::Unsupported),
        _ => Err(MediaError::InvalidInput),
    }
}

/// Only route by signature here. The archive reader validates the index and entries.
pub(super) async fn comic_signature(
    media: &weft_media::MediaSession,
) -> weft_media::MediaResult<Option<ComicFormat>> {
    let state = media.snapshot();
    admit_reader(&state).map_err(weft_media::MediaError::from)?;
    if state.source.size < 8 {
        return Ok(None);
    }
    let prefix = media
        .read_at(state.generation, 0, 8, weft_media::WorkPriority::Visible)?
        .wait()
        .await?;
    let bytes = prefix.bytes()?;
    if bytes.starts_with(b"PK\x03\x04") {
        return Ok(Some(ComicFormat::Zip));
    }
    #[cfg(all(feature = "native-file-bindings", unix))]
    {
        if bytes.starts_with(b"Rar!\x1a\x07\x00") || bytes == b"Rar!\x1a\x07\x01\x00" {
            return Ok(Some(ComicFormat::Rar));
        }
        if bytes.starts_with(b"7z\xbc\xaf\x27\x1c") {
            return Ok(Some(ComicFormat::SevenZip));
        }
    }
    Ok(None)
}

#[uniffi::export]
impl TroveMediaSession {
    /// An explicit video choice is valid only for the exact reopened Original.
    /// A failed byte probe never falls through to an unrelated backend.
    pub async fn select_reader(
        &self,
        hint: MediaFileHint,
        explicit_video: Option<SourceDescriptor>,
    ) -> Result<MediaSelectionKind, MediaError> {
        let current = self.inner.snapshot();
        let can_play_as_video = admit_reader(&current)?;
        if let Some(expected) = explicit_video {
            if current.source != weft_media::SourceDescriptor::from(expected) {
                return Err(MediaError::SourceChanged);
            }
            if !can_play_as_video {
                return Err(MediaError::InvalidInput);
            }
            return Ok(MediaSelectionKind::Video);
        }
        let hint = media_selection_hint(hint);
        if !matches!(hint, MediaSelectionKind::Comic { .. })
            && weft_media::images::is_image_source(&self.inner).await?
        {
            return Ok(MediaSelectionKind::Image);
        }
        if matches!(hint, MediaSelectionKind::Source | MediaSelectionKind::Image)
            && let Some(format) = comic_signature(&self.inner).await?
        {
            return Ok(MediaSelectionKind::Comic { format });
        }
        Ok(hint)
    }
}
