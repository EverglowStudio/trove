use super::super::{LibraryEntry, LibraryFile, LibraryItemKind};
use super::*;
use crate::{ImageRegion, TroveMediaSession};
use trove_core::library::preview::{self as wire, PreviewReady, PreviewRequest};
#[cfg(unix)]
use weft_core::items::GetItem;
use weft_media::{MediaPhase, Representation, SourceIdentity};

#[derive(uniffi::Object)]
pub struct TroveLibraryImageOutput {
    pub(super) inner: Arc<Output>,
}

pub(super) struct Output {
    pub(super) media: Arc<Media>,
    pub(super) info: LibraryImageOutputInfo,
    selection: Weak<Selection>,
}

#[uniffi::export]
impl TroveLibraryImageOutput {
    pub fn info(&self) -> LibraryImageOutputInfo {
        self.inner.info.clone()
    }
    pub fn media(&self) -> Arc<TroveMediaSession> {
        self.inner.media.session.clone()
    }
    pub fn ensure_current(&self, view_epoch: u64) -> Result<LibraryImagePlacement> {
        self.inner.ensure_current(view_epoch)
    }
    pub fn begin_close(&self) {
        self.inner.media.begin_close();
    }
    /// First-error projection; media().close() retains the complete media report.
    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        let result = self.inner.media.close().await;
        if let Some(selection) = self.inner.selection.upgrade() {
            selection.prune();
        }
        super::super::error::project_media_close(result)
    }
}

impl Drop for TroveLibraryImageOutput {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Output {
    fn ensure_current(&self, epoch: u64) -> Result<LibraryImagePlacement> {
        let selection = self.selection.upgrade().ok_or(LibraryError::Closed)?;
        selection.current_parent()?;
        let state = selection.lock();
        state.preview().current_epoch(epoch)?;
        if state.preview().view.source_validation_pending {
            return Err(LibraryError::NotReady);
        }
        if self.info.detail_epoch.is_some_and(|value| value != epoch) {
            return Err(LibraryError::Cancelled);
        }
        if matches!(
            self.media.session.inner.snapshot().phase,
            MediaPhase::Closing | MediaPhase::Closed
        ) {
            return Err(LibraryError::Closed);
        }
        placement(
            &self.info,
            state
                .preview()
                .view
                .original_metadata
                .ok_or(LibraryError::NotReady)?,
            state
                .preview()
                .view
                .viewport
                .clone()
                .ok_or(LibraryError::NotReady)?,
            epoch,
        )
    }
}

pub(super) fn geometry(
    metadata: ImageSourceMetadata,
    view: ImageViewport,
) -> Result<weft_media::images::ImageDetailGeometry> {
    weft_media::images::detail_geometry(
        metadata.oriented_width,
        metadata.oriented_height,
        view.into(),
    )
    .map_err(Into::into)
}

pub(super) fn requested_edge(geometry: &weft_media::images::ImageDetailGeometry) -> u32 {
    (f64::from(geometry.region.width.max(geometry.region.height)) * geometry.source_scale.min(1.0))
        .ceil()
        .clamp(1.0, f64::from(wire::TILE_MAX_EDGE)) as u32
}

pub(super) fn placement(
    info: &LibraryImageOutputInfo,
    metadata: ImageSourceMetadata,
    view: ImageViewport,
    epoch: u64,
) -> Result<LibraryImagePlacement> {
    let detail = geometry(metadata, view.clone())?;
    let region = &info.source_region;
    let scale = detail.source_scale;
    Ok(LibraryImagePlacement {
        view_epoch: epoch,
        x: detail.source_origin_x + f64::from(region.x) * scale,
        y: detail.source_origin_y + f64::from(region.y) * scale,
        width: f64::from(region.width) * scale,
        height: f64::from(region.height) * scale,
        clip_width: view.width,
        clip_height: view.height,
        resolution_limited: f64::from(info.output_pixels.width)
            < (f64::from(region.width) * scale).ceil()
            || f64::from(info.output_pixels.height) < (f64::from(region.height) * scale).ceil(),
    })
}

/// Only actual Host Ready or the typed, EOF-verified peer receipt can create this.
pub(in crate::library) struct Publication {
    pub(in crate::library) item_id: String,
    pub(in crate::library) file: ItemFile,
    pub(in crate::library) metadata: ImageSourceMetadata,
    pixels: ImagePixelSize,
    region: ImageRegion,
    epoch: Option<u64>,
    #[cfg(unix)]
    derivation: Option<weft_media_derive::ReadyDerivation>,
}

impl Publication {
    pub(in crate::library) fn remote(
        ready: PreviewReady,
        request: &PreviewRequest,
    ) -> Result<Self> {
        let result = match (ready, request) {
            (PreviewReady::Thumbnail(ready), PreviewRequest::Thumbnail(_)) => Self {
                region: ImageRegion {
                    x: 0,
                    y: 0,
                    width: ready.original_metadata.oriented_width,
                    height: ready.original_metadata.oriented_height,
                },
                item_id: ready.output_item_id,
                file: ready.published_file,
                metadata: ready.original_metadata.into(),
                pixels: ready.output_pixels.into(),
                epoch: None,
                #[cfg(unix)]
                derivation: None,
            },
            (PreviewReady::Tile(ready), PreviewRequest::Tile(request))
                if ready.region == request.region
                    && ready.view_epoch == request.view_epoch
                    && ready.max_edge == request.max_edge =>
            {
                Self {
                    item_id: ready.output_item_id,
                    file: ready.published_file,
                    metadata: ready.original_metadata.into(),
                    pixels: ready.output_pixels.into(),
                    region: ImageRegion {
                        x: ready.region.x,
                        y: ready.region.y,
                        width: ready.region.width,
                        height: ready.region.height,
                    },
                    epoch: Some(ready.view_epoch),
                    #[cfg(unix)]
                    derivation: None,
                }
            }
            _ => return Err(LibraryError::Integrity),
        };
        result.validate(request)?;
        Ok(result)
    }

    #[cfg(unix)]
    pub(in crate::library) fn local(
        ready: weft_media_derive::ReadyDerivation,
        request: &PreviewRequest,
        native: &super::super::native::Native,
        space: &ItemSpaceKey,
    ) -> Result<Self> {
        use weft_media_derive::{Operation, Region};
        let expected = request.expected();
        let (operation, region, epoch) = match request {
            PreviewRequest::Thumbnail(_) => (
                Operation::Thumbnail {
                    max_edge: wire::THUMBNAIL_MAX_EDGE,
                },
                None,
                None,
            ),
            PreviewRequest::Tile(request) => (
                Operation::Tile {
                    region: Region {
                        x: request.region.x,
                        y: request.region.y,
                        width: request.region.width,
                        height: request.region.height,
                    },
                    max_edge: request.max_edge,
                },
                Some(request.region),
                Some(request.view_epoch),
            ),
        };
        if ready.request.source.hash != expected.hash
            || ready.request.source.size != expected.size
            || ready.request.source.version != expected.hash
            || ready.request.operation != operation
            || ready.request.recipe_version != wire::RECIPE_VERSION
        {
            return Err(LibraryError::VersionChanged);
        }
        let submitted = ready
            .request
            .submit(
                native.host.get().files().owner().identity().to_owned(),
                space.clone(),
                ready.job.request.parent_item_id.clone(),
            )
            .map_err(|_| LibraryError::Derivation)?;
        if ready.job.request != submitted
            || ready.job.state != weft_ingest::JobState::Completed
            || ready.job.published_files != 1
        {
            return Err(LibraryError::NotReady);
        }
        let facts = ready.image_facts.as_ref().ok_or(LibraryError::NotReady)?;
        if facts.original.source != ready.request.source {
            return Err(LibraryError::VersionChanged);
        }
        let metadata = ImageSourceMetadata {
            stored_width: facts.original.stored_width,
            stored_height: facts.original.stored_height,
            exif_orientation: facts.original.exif_orientation,
            oriented_width: facts.original.oriented_width,
            oriented_height: facts.original.oriented_height,
        };
        let region = match region {
            Some(region) => ImageRegion {
                x: region.x,
                y: region.y,
                width: region.width,
                height: region.height,
            },
            None => ImageRegion {
                x: 0,
                y: 0,
                width: metadata.oriented_width,
                height: metadata.oriented_height,
            },
        };
        let result = Self {
            item_id: ready.item_id.clone(),
            file: ready.file.clone(),
            metadata,
            pixels: ImagePixelSize {
                width: facts.output.width,
                height: facts.output.height,
            },
            region,
            epoch,
            derivation: Some(ready),
        };
        result.validate(request)?;
        Ok(result)
    }

    fn validate(&self, request: &PreviewRequest) -> Result<()> {
        let m = self.metadata;
        let expected_size = if m.exif_orientation >= 5 {
            (m.stored_height, m.stored_width)
        } else {
            (m.stored_width, m.stored_height)
        };
        let edge = match request {
            PreviewRequest::Thumbnail(_) => wire::THUMBNAIL_MAX_EDGE,
            PreviewRequest::Tile(value) => value.max_edge,
        };
        if m.stored_width == 0
            || m.stored_height == 0
            || !(1..=8).contains(&m.exif_orientation)
            || u64::from(m.stored_width) * u64::from(m.stored_height) > wire::MAX_SOURCE_PIXELS
            || expected_size != (m.oriented_width, m.oriented_height)
            || self.file.size == 0
            || self.file.size > 8 * 1024 * 1024
            || self.region.width == 0
            || self.region.height == 0
            || self
                .region
                .x
                .checked_add(self.region.width)
                .is_none_or(|end| end > m.oriented_width)
            || self
                .region
                .y
                .checked_add(self.region.height)
                .is_none_or(|end| end > m.oriented_height)
            || self.pixels.width == 0
            || self.pixels.height == 0
            || self.pixels.width > self.region.width
            || self.pixels.height > self.region.height
            || self.pixels.width.max(self.pixels.height) > edge
        {
            return Err(LibraryError::Integrity);
        }
        Ok(())
    }

    /// Open the actual fixed publication using the Library's existing backing.
    /// This does not reserve capacity or manufacture an ROI selection owner.
    pub(in crate::library) async fn open_media(
        &self,
        client: &Client,
        backing: &Backing,
        space: &ItemSpaceKey,
        mut source: LibraryEntry,
    ) -> Result<Media> {
        let original_file = source.file.as_ref().ok_or(LibraryError::InvalidInput)?.clone();
        let original = original_file.hash.clone();
        let mut file = self.file.clone();
        // Compare the raw published ItemFile before this recipe-only MIME override.
        file.media_type = "image/png".into();
        source.file = Some(library_file(&file));
        let representation = Representation::Preview {
            original: SourceIdentity::Cas { hash: original },
        };
        let media = match backing {
            #[cfg(unix)]
            Backing::Native(native) => {
                native
                    .open_fixed(
                        client,
                        GetItem {
                            space: space.clone(),
                            item_id: self.item_id.clone(),
                        },
                        file,
                        source,
                        representation,
                    )
                    .await?
            }
            #[cfg(unix)]
            Backing::Daemon(daemon) => {
                let bindings = crate::library::daemon::DaemonFileBindings {
                    source: crate::library::daemon::BoundItemFile {
                        item: GetItem {
                            space: space.clone(),
                            item_id: source.item_id.clone(),
                        },
                        expected_hash: original_file.hash,
                        expected_size: original_file.size,
                    },
                    derived_output: Some(crate::library::daemon::BoundItemFile {
                        item: GetItem {
                            space: space.clone(),
                            item_id: self.item_id.clone(),
                        },
                        expected_hash: self.file.hash.clone(),
                        expected_size: self.file.size,
                    }),
                };
                daemon
                    .open_fixed(client, file, source, representation, bindings)
                    .await?
            }
            Backing::Web(web) => web.open_fixed(client, file, source, representation).await?,
        };
        #[cfg(not(unix))]
        let _ = space;
        #[cfg(unix)]
        let media = {
            let mut media = media;
            media.derivation = self.derivation.clone();
            media
        };
        Ok(media)
    }

    pub(super) async fn open(
        self,
        selection: &Arc<Selection>,
        client: &Client,
        backing: &Backing,
    ) -> Result<Arc<Output>> {
        let parent = selection.current_parent()?;
        let reservation = parent.reserve_foreground().await?;
        let source = LibraryEntry {
            item_id: selection.key.item_id.clone(),
            entry_id: selection.key.entry_id.clone(),
            display_name: selection.key.display_name.clone(),
            kind: LibraryItemKind::File,
            file: Some(library_file(&selection.key.expected)),
        };
        let media = self
            .open_media(client, backing, &selection.key.space, source)
            .await?;
        let file = media.info.file.clone();
        let media = reservation.register(
            media,
            selection.key.selected_page_revision,
            Some(selection.key.selection_id),
        );
        let output = Arc::new(Output {
            media,
            selection: Arc::downgrade(selection),
            info: LibraryImageOutputInfo {
                kind: if self.epoch.is_some() {
                    LibraryImageOutputKind::Detail
                } else {
                    LibraryImageOutputKind::Preview
                },
                selection_id: selection.key.selection_id,
                selected_page_revision: selection.key.selected_page_revision,
                original: library_file(&selection.key.expected),
                output: file,
                source_region: self.region,
                output_pixels: self.pixels,
                detail_epoch: self.epoch,
            },
        });
        // Register even a now-stale candidate: the owner must retain its real close.
        let mut state = selection.lock();
        state.outputs.push(output.clone());
        if state.preview().closing() {
            output.media.begin_close();
        }
        Ok(output)
    }
}

fn library_file(file: &ItemFile) -> LibraryFile {
    LibraryFile {
        hash: file.hash.clone(),
        size: file.size,
        media_type: file.media_type.clone(),
    }
}
