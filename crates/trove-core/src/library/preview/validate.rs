use super::*;
use weft_core::{ConnectError, items::ItemFile};

fn invalid() -> ConnectError {
    ConnectError::invalid_argument("invalid image preview identity or fixed recipe")
}

fn scope(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(super) fn file(value: &ItemFile) -> Result<(), ConnectError> {
    if !hash(&value.hash)
        || value.size == 0
        || value.size > i64::MAX as u64
        || value.media_type.is_empty()
        || value.media_type.len() > 255
        || value.media_type.contains('\0')
    {
        return Err(invalid());
    }
    Ok(())
}

impl ThumbnailRequest {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !scope(&self.workspace_id) || !uuid(&self.source_item_id) {
            return Err(invalid());
        }
        file(&self.expected)
    }
}

impl ImageSourceMetadata {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.stored_width == 0
            || self.stored_height == 0
            || u64::from(self.stored_width) * u64::from(self.stored_height) > MAX_SOURCE_PIXELS
            || !(1..=8).contains(&self.exif_orientation)
        {
            return Err(invalid());
        }
        let oriented = if self.exif_orientation >= 5 {
            (self.stored_height, self.stored_width)
        } else {
            (self.stored_width, self.stored_height)
        };
        if oriented != (self.oriented_width, self.oriented_height) {
            return Err(invalid());
        }
        Ok(())
    }
}

impl ImagePixelSize {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.width == 0 || self.height == 0 || self.width.max(self.height) > TILE_MAX_EDGE {
            return Err(invalid());
        }
        Ok(())
    }

    fn fits(&self, width: u32, height: u32, edge: u32) -> Result<(), ConnectError> {
        self.validate()?;
        if self.width > width || self.height > height || self.width.max(self.height) > edge {
            return Err(invalid());
        }
        Ok(())
    }
}

impl ImageRegion {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.width == 0
            || self.height == 0
            || self.x.checked_add(self.width).is_none()
            || self.y.checked_add(self.height).is_none()
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn validate_for(&self, original: &ImageSourceMetadata) -> Result<(), ConnectError> {
        self.validate()?;
        original.validate()?;
        if self.x + self.width > original.oriented_width
            || self.y + self.height > original.oriented_height
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl TileRequest {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !scope(&self.workspace_id)
            || !uuid(&self.source_item_id)
            || !(1..=TILE_MAX_EDGE).contains(&self.max_edge)
            || self.view_epoch == 0
        {
            return Err(invalid());
        }
        file(&self.expected)?;
        self.region.validate()
    }
}

impl PreviewRequest {
    pub fn validate(&self) -> Result<(), ConnectError> {
        match self {
            Self::Thumbnail(value) => value.validate(),
            Self::Tile(value) => value.validate(),
        }
    }
}

impl PreviewOperation {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if !scope(&self.producer_node_id) || !uuid(&self.operation_id) {
            return Err(invalid());
        }
        self.request.validate()
    }
}

fn publication(
    output_item_id: &str,
    published_file: &ItemFile,
    recipe_key: &str,
    recipe_version: u32,
    producer_artifact: &str,
    publication_command_id: &str,
) -> Result<(), ConnectError> {
    file(published_file)?;
    if !uuid(output_item_id)
        || !hash(recipe_key)
        || !hash(producer_artifact)
        || !hash(publication_command_id)
        || recipe_version != RECIPE_VERSION
        || published_file.size > 8 * 1024 * 1024
        || !matches!(
            published_file.media_type.as_str(),
            "application/octet-stream" | "image/png"
        )
    {
        return Err(invalid());
    }
    Ok(())
}

impl ReadyPreview {
    /// Structural validation only; the Host verifies weft-ingest and the Library re-reads both Items.
    pub fn validate(&self) -> Result<(), ConnectError> {
        publication(
            &self.output_item_id,
            &self.published_file,
            &self.recipe_key,
            self.recipe_version,
            &self.producer_artifact,
            &self.publication_command_id,
        )?;
        if self.max_edge != THUMBNAIL_MAX_EDGE {
            return Err(invalid());
        }
        self.original_metadata.validate()?;
        self.output_pixels.fits(
            self.original_metadata.oriented_width,
            self.original_metadata.oriented_height,
            self.max_edge,
        )
    }
}

impl ReadyTile {
    pub fn validate(&self) -> Result<(), ConnectError> {
        publication(
            &self.output_item_id,
            &self.published_file,
            &self.recipe_key,
            self.recipe_version,
            &self.producer_artifact,
            &self.publication_command_id,
        )?;
        if !(1..=TILE_MAX_EDGE).contains(&self.max_edge) || self.view_epoch == 0 {
            return Err(invalid());
        }
        self.region.validate_for(&self.original_metadata)?;
        self.output_pixels
            .fits(self.region.width, self.region.height, self.max_edge)
    }
}

impl PreviewReady {
    pub fn validate(&self) -> Result<(), ConnectError> {
        match self {
            Self::Thumbnail(value) => value.validate(),
            Self::Tile(value) => value.validate(),
        }
    }
}

impl PreviewFailure {
    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.cleanup.len() >= MAX_FAILURE_CAUSES {
            return Err(ConnectError::resource_exhausted(
                "preview failure cause budget",
            ));
        }
        Ok(())
    }
}

impl PreviewFinished {
    pub fn validate(&self) -> Result<(), ConnectError> {
        self.operation.validate()?;
        match &self.outcome {
            Ok(ready) => {
                ready.validate()?;
                match (&self.operation.request, ready) {
                    (PreviewRequest::Thumbnail(request), PreviewReady::Thumbnail(value))
                        if value.output_item_id != request.source_item_id
                            || value.published_file == request.expected => {}
                    (PreviewRequest::Tile(request), PreviewReady::Tile(value))
                        if request.region == value.region
                            && request.max_edge == value.max_edge
                            && request.view_epoch == value.view_epoch
                            && value.output_item_id != request.source_item_id => {}
                    _ => return Err(invalid()),
                }
            }
            Err(failure) => failure.validate()?,
        }
        Ok(())
    }
}

impl PreviewEvent {
    pub fn validate(&self) -> Result<(), ConnectError> {
        match self {
            Self::Accepted(value) => value.validate(),
            Self::Finished(value) => value.validate(),
        }
    }
}
