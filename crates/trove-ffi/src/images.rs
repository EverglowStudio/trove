//! Image sessions own admission and work. Pixels stay with the platform decoder.
pub mod types;
pub use types::*;

use crate::{MediaError, MediaReadCancellation, TroveMediaLease, TroveMediaSession};
use futures::StreamExt;
use rust_runtime::BoxStream;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use weft_media::images as image;

#[derive(uniffi::Object)]
pub struct TroveImageSession {
    pub(crate) media: Arc<TroveMediaSession>,
    inner: Arc<image::ImageSession>,
    // Only the host owns the reservation after input assembly.
    adjacent_input: Mutex<Weak<TroveMediaLease>>,
}

impl TroveImageSession {
    /// Never admit concurrent copies against one decoder's input budget.
    pub(crate) fn claim_adjacent_input(&self) -> Result<Arc<TroveMediaLease>, MediaError> {
        let mut slot = self.adjacent_input.lock().map_err(|_| MediaError::Worker)?;
        std::mem::take(&mut *slot)
            .upgrade()
            .ok_or(MediaError::InvalidInput)
    }
}

#[uniffi::export]
impl TroveImageSession {
    #[uniffi::constructor]
    pub fn open(media: Arc<TroveMediaSession>) -> Result<Arc<Self>, MediaError> {
        Ok(Arc::new(Self {
            inner: image::ImageSession::open(media.inner.clone())?,
            adjacent_input: Mutex::new(Weak::new()),
            media,
        }))
    }
    pub fn snapshot(&self) -> ImageState {
        self.inner.snapshot().into()
    }
    pub fn states(&self) -> BoxStream<'static, Result<ImageState, MediaError>> {
        Box::pin(self.inner.states().map(|state| Ok(state.into())))
    }
    pub async fn probe(&self) -> Result<ImageState, MediaError> {
        Ok(self.inner.probe().await?.into())
    }
    /// A derivative-only probe has no whole-image decoder work.
    pub fn reserve_input(&self) -> Result<Option<Arc<TroveMediaLease>>, MediaError> {
        if self.inner.snapshot().phase == image::ImagePhase::DerivativeRequired {
            return Ok(None);
        }
        let lease = Arc::new(TroveMediaLease {
            inner: Mutex::new(self.inner.reserve_input()?),
        });
        *self.adjacent_input.lock().map_err(|_| MediaError::Worker)? = Arc::downgrade(&lease);
        Ok(Some(lease))
    }
    /// A transient display thumbnail has no original-image receipt or durable
    /// derivative. Only the platform thumbnail decoder may use this reservation.
    pub fn reserve_preview_input(&self) -> Result<Arc<TroveMediaLease>, MediaError> {
        let state = self.inner.snapshot();
        preview_limits(&state)?;
        if state.source.size > image::MAX_IMAGE_INPUT_BYTES {
            return Err(MediaError::Unsupported);
        }
        let bytes = state
            .source
            .size
            .checked_mul(3)
            .and_then(|size| size.checked_add(2 * weft_media::MAX_READ_BYTES as u64))
            .ok_or(MediaError::Busy)?;
        let lease = self.media.reserve_resource(
            state.source_generation,
            crate::ResourceKind::Compressed,
            bytes,
            crate::WorkPriority::Visible,
        )?;
        *self.adjacent_input.lock().map_err(|_| MediaError::Worker)? = Arc::downgrade(&lease);
        Ok(lease)
    }

    /// Apply zoom to an oriented, bounded thumbnail. No tile or source ROI is decoded.
    pub fn preview_request(
        &self,
        metadata: ImageMetadata,
    ) -> Result<ImageDecodeRequest, MediaError> {
        let state = self.inner.snapshot();
        let (header, edge) = preview_limits(&state)?;
        let stored = (header.stored_width, header.stored_height);
        // A thumbnail always represents frame zero. Large animated GIFs can
        // report their actual count without starting an animation decoder.
        if !(1..=image::MAX_IMAGE_FRAMES).contains(&metadata.frame_count)
            || (header.format != image::ImageFormat::Gif && metadata.frame_count != 1)
            || (stored != (metadata.width, metadata.height)
                && stored != (metadata.height, metadata.width))
        {
            return Err(MediaError::Integrity);
        }
        let view = state.viewport.ok_or(MediaError::InvalidInput)?;
        let geometry = image::detail_geometry(metadata.width, metadata.height, view)?;
        let scale = geometry
            .source_scale
            .min(f64::from(edge) / f64::from(metadata.width.max(metadata.height)))
            .min(1.0);
        let extent =
            |n: u32, limit: u32| ((f64::from(n) * scale).ceil() as u32).clamp(1, limit.min(edge));
        Ok(ImageDecodeRequest {
            generation: state.generation,
            source_generation: state.source_generation,
            pass: ImagePass::Fit,
            frame_index: 0,
            decode_max_edge: edge,
            output_width: extent(geometry.region.width, view.width),
            output_height: extent(geometry.region.height, view.height),
            region: geometry.region.into(),
        })
    }

    pub fn reserve_probe_surface(&self) -> Result<Arc<TroveMediaLease>, MediaError> {
        Ok(Arc::new(TroveMediaLease {
            inner: Mutex::new(self.inner.reserve_probe_surface()?),
        }))
    }
    pub fn configure(&self, metadata: ImageMetadata) -> Result<(), MediaError> {
        self.inner.configure(metadata.into()).map_err(Into::into)
    }
    pub fn set_view(&self, view: ImageViewport) -> Result<ImageState, MediaError> {
        Ok(self.inner.set_view(view.into())?.into())
    }
    /// Only the pass chosen by the current Rust plan can reach a decoder.
    pub fn next_frame(&self) -> Result<Option<Arc<TroveImageWork>>, MediaError> {
        if self.inner.snapshot().phase == image::ImagePhase::DerivativeRequired {
            return Ok(None);
        }
        let Some(pass) = self.inner.next_pass()? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(TroveImageWork {
            inner: Mutex::new(self.inner.begin_frame(pass)?),
        })))
    }
    pub fn set_animating(&self, animating: bool) -> Result<(), MediaError> {
        self.inner.set_animating(animating).map_err(Into::into)
    }
    pub fn advance(&self, now_us: u64) -> Result<bool, MediaError> {
        let state = self.inner.snapshot();
        if !state.animating || !can_animate(&state) {
            return Ok(false);
        }
        self.inner.advance(now_us).map_err(Into::into)
    }
    /// Input assembly and decoder setup belong to this source across resizes.
    /// Frame errors instead go through the generation captured by TroveImageWork.
    pub fn report_input_failure(&self, error: MediaError) {
        self.inner
            .report_failure(self.inner.snapshot().generation, error.into());
    }
    pub fn begin_close(&self) {
        self.inner.begin_close();
    }
    pub async fn close(&self) -> Result<(), MediaError> {
        self.inner.close().await.map_err(Into::into)
    }
}

#[cfg(feature = "apple-bindings")]
#[derive(uniffi::Object)]
pub struct TroveImageRangeInput {
    media: Arc<TroveMediaSession>,
    generation: u64,
    size: u64,
    capacity: usize,
    window: futures::lock::Mutex<()>,
    scratch: Arc<TroveMediaLease>,
}

#[cfg(feature = "apple-bindings")]
#[uniffi::export]
impl TroveImageSession {
    pub fn input_reader(&self) -> Result<Arc<TroveImageRangeInput>, MediaError> {
        let state = self.inner.snapshot();
        if state.phase != image::ImagePhase::AwaitingMetadata {
            preview_limits(&state)?;
        }
        // Leave room for a whole-input lease on small images. A direct
        // provider has no assembled input and can read one more block.
        let size = state.source.size;
        let blocks = if size > image::MAX_IMAGE_INPUT_BYTES {
            3
        } else {
            2
        };
        let capacity = blocks * weft_media::READ_BLOCK_BYTES;
        let scratch = self.media.reserve_resource(
            state.source_generation,
            crate::ResourceKind::Compressed,
            2 * size.min(capacity as u64),
            crate::WorkPriority::Visible,
        )?;
        scratch.finish()?;
        Ok(Arc::new(TroveImageRangeInput {
            media: self.media.clone(),
            generation: state.source_generation,
            size,
            capacity,
            window: futures::lock::Mutex::new(()),
            scratch,
        }))
    }
}

#[cfg(feature = "apple-bindings")]
#[uniffi::export]
impl TroveImageRangeInput {
    pub fn requires_direct_provider(&self) -> bool {
        self.size > image::MAX_IMAGE_INPUT_BYTES
    }

    /// ImageIO makes synchronous callbacks on its decoder thread.
    pub fn read(&self, offset: u64, length: u64) -> Result<Vec<u8>, MediaError> {
        futures::executor::block_on(self.read_window(offset, length))
    }

    /// Fill the caller's range in order. Finish every admitted read, even if
    /// another block fails or the viewport is retired during the callback.
    pub async fn read_window(&self, offset: u64, length: u64) -> Result<Vec<u8>, MediaError> {
        let _window = self.window.lock().await;
        self.scratch.ensure_current()?;
        if offset > self.size {
            return Err(MediaError::InvalidInput);
        }
        if offset == self.size || length == 0 {
            return Ok(Vec::new());
        }
        let block = weft_media::READ_BLOCK_BYTES;
        let skip = (offset % block as u64) as usize;
        let limit = if skip == 0 {
            self.capacity
        } else {
            block - skip
        };
        let count = length.min(self.size - offset).min(limit as u64) as usize;
        let mut bytes = vec![0; count];
        let reads = bytes
            .chunks_mut(block)
            .enumerate()
            .map(|(i, dst)| async move {
                let task = self.media.inner.read_at(
                    self.generation,
                    offset + (i * block) as u64,
                    dst.len(),
                    weft_media::WorkPriority::Visible,
                )?;
                let data = task.wait().await?;
                let chunk = data.bytes()?;
                if chunk.len() != dst.len() {
                    return Err(MediaError::Integrity);
                }
                dst.copy_from_slice(chunk);
                Ok(())
            });
        // A later failure can invalidate earlier reads, including when
        // authorization is revoked. Drain all reads and prefer the first
        // concrete failure in byte order over a sibling's withdrawal.
        let results = futures::future::join_all(reads).await;
        if let Some(error) = results
            .into_iter()
            .filter_map(Result::err)
            .min_by_key(|error| {
                matches!(
                    error,
                    MediaError::Cancelled | MediaError::Stale | MediaError::Closed
                )
            })
        {
            return Err(error);
        }
        self.scratch.ensure_current()?;
        Ok(bytes)
    }
}

fn preview_limits(state: &image::ImageState) -> Result<(&image::ImageHeader, u32), MediaError> {
    let header = state.header.as_ref().ok_or(MediaError::Unsupported)?;
    let demand = state.derivative.as_ref().ok_or(MediaError::Unsupported)?;
    if state.phase != image::ImagePhase::DerivativeRequired
        || demand.original != state.source.identity
        || demand.recipe_version != 1
        || demand.frame_index != 0
        || !(1..=1024).contains(&demand.max_edge)
        || !matches!(
            demand.reason,
            image::ImageDerivativeReason::WholeDecodeLimit
                | image::ImageDerivativeReason::EncodedInputLimit
        )
        || !matches!(
            header.format,
            image::ImageFormat::Jpeg
                | image::ImageFormat::Png
                | image::ImageFormat::Gif
                | image::ImageFormat::Webp
                | image::ImageFormat::Avif
                | image::ImageFormat::Bmp
        )
        || demand.region
            != Some(image::ImageRegion {
                x: 0,
                y: 0,
                width: header.stored_width,
                height: header.stored_height,
            })
    {
        return Err(MediaError::Unsupported);
    }
    Ok((header, demand.max_edge))
}

/// The host must destroy its pixels before disposing this accounting handle.
#[derive(uniffi::Object)]
pub struct TroveImageWork {
    inner: Mutex<image::ImageWork>,
}

impl TroveImageWork {
    fn lock(&self) -> Result<MutexGuard<'_, image::ImageWork>, MediaError> {
        self.inner.lock().map_err(|_| MediaError::Worker)
    }
}

#[uniffi::export]
impl TroveImageWork {
    pub fn request(&self) -> Result<ImageDecodeRequest, MediaError> {
        Ok(self.lock()?.request().into())
    }
    pub fn reserved_bytes(&self) -> Result<u64, MediaError> {
        Ok(self.lock()?.reserved_bytes())
    }
    pub fn cancellation(&self) -> Result<Arc<MediaReadCancellation>, MediaError> {
        Ok(Arc::new(MediaReadCancellation {
            inner: self.lock()?.cancellation(),
        }))
    }
    pub fn ensure_current(&self) -> Result<(), MediaError> {
        self.lock()?.ensure_current().map_err(Into::into)
    }
    pub fn decoded(
        &self,
        width: u32,
        height: u32,
        duration_us: Option<u64>,
        retained_bytes: u64,
    ) -> Result<(), MediaError> {
        self.lock()?
            .decoded(width, height, duration_us, retained_bytes)
            .map_err(Into::into)
    }
    pub fn submitted(&self, now_us: u64) -> Result<ImageReceipt, MediaError> {
        Ok(self.lock()?.submitted(now_us)?.into())
    }
    /// A superseded decode must not interrupt rendering its replacement.
    /// Always record the result in Weft so a real drain failure survives close.
    pub fn failed(&self, error: MediaError) -> Result<bool, MediaError> {
        let mut work = self.lock()?;
        let present = work.ensure_current().is_ok()
            && !matches!(
                error,
                MediaError::Cancelled | MediaError::Stale | MediaError::Closed
            );
        work.failed(error.into());
        Ok(present)
    }
}
