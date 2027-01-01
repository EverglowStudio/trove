//! One-shot, cancellable poster extraction for Apple gallery cells.
use crate::{MediaError, TroveMediaSession};
use std::sync::{Arc, Mutex};
use weft_liberika::poster;
use weft_media::{CancellationToken, Generation, MediaSession};

#[derive(uniffi::Enum)]
pub enum VideoPoster {
    Mp4 { remaining: u32 },
    QuickTime { remaining: u32 },
    Image { raster: Arc<TrovePosterRaster> },
}

#[derive(uniffi::Object)]
pub struct TrovePosterRaster(poster::Raster);

#[uniffi::export]
impl TrovePosterRaster {
    pub fn width(&self) -> u32 {
        self.0.width
    }

    pub fn height(&self) -> u32 {
        self.0.height
    }

    pub fn copy_into(&self, destination: &mut [u8]) -> Result<(), MediaError> {
        self.0.copy_into(destination).map_err(Into::into)
    }
}

#[derive(uniffi::Object)]
pub struct TrovePosterRequest {
    session: Mutex<Option<Arc<MediaSession>>>,
    generation: Generation,
    max_edge: u32,
    cancel: CancellationToken,
}

#[uniffi::export]
impl TrovePosterRequest {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub async fn wait(&self) -> Result<VideoPoster, MediaError> {
        let session = self
            .session
            .lock()
            .map_err(|_| MediaError::Worker)?
            .take()
            .ok_or(MediaError::InvalidInput)?;
        let result = poster::prepare(session, self.generation, self.max_edge, &self.cancel).await?;
        Ok(match result {
            poster::Poster::Mp4 => VideoPoster::Mp4 {
                remaining: poster::APPLE_READ_BUDGET,
            },
            poster::Poster::QuickTime => VideoPoster::QuickTime {
                remaining: poster::APPLE_READ_BUDGET,
            },
            poster::Poster::Image(raster) => VideoPoster::Image {
                raster: Arc::new(TrovePosterRaster(raster)),
            },
        })
    }
}

#[uniffi::export]
impl TroveMediaSession {
    pub fn video_poster(&self, generation: u64, max_edge: u32) -> Arc<TrovePosterRequest> {
        Arc::new(TrovePosterRequest {
            session: Mutex::new(Some(self.inner.clone())),
            generation,
            max_edge,
            cancel: CancellationToken::new(),
        })
    }
}
