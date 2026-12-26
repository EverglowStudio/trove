//! Compiled in the locally linked Apple candidate with the approved liberika package.
use super::TroveOnlinePlayback;
use crate::{LibraryError, MediaCloseResult, MediaError, TroveMediaSession};
use std::sync::Arc;
use weft_liberika::live::{Player, Sidecars};
use weft_media::MediaCommand;

#[derive(uniffi::Object)]
pub struct TroveMetalPresenter {
    player: Player,
    tracks: Option<Arc<super::Tracks>>,
}

impl TroveMetalPresenter {
    pub fn observations(&self) -> weft_liberika::live::Observations {
        self.player.observations()
    }
}

#[uniffi::export]
impl TroveMetalPresenter {
    /// The caller consumes exactly one native +1 reference using takeRetainedValue.
    pub fn retained_layer(&self) -> u64 {
        self.player.retained_layer()
    }

    /// Transfers one +1 AVSampleBufferDisplayLayer. No pixel data crosses UniFFI.
    pub fn retained_pip_layer(&self) -> Result<u64, MediaError> {
        self.player.retained_pip_layer().map_err(Into::into)
    }

    pub fn set_pip_enabled(&self, enabled: bool) -> Result<(), MediaError> {
        self.player.set_pip_enabled(enabled).map_err(Into::into)
    }

    pub async fn set_audio(&self, muted: bool, volume: f64) -> Result<(), MediaError> {
        self.player
            .set_audio(muted, volume)
            .await
            .map_err(Into::into)
    }

    pub async fn refresh_comments(&self) -> Result<(), LibraryError> {
        let tracks = self.tracks.as_ref().ok_or(LibraryError::Unsupported)?;
        Ok(self.player.set_comments(tracks.xml().await?)?)
    }

    pub fn draw(&self, width: u32, height: u32, scale: f64, delay: f64) -> Result<(), MediaError> {
        self.player
            .draw(width, height, scale, delay)
            .map_err(Into::into)
    }

    pub async fn close(&self) -> Result<MediaCloseResult, MediaError> {
        self.player
            .close()
            .await
            .map(Into::into)
            .map_err(Into::into)
    }
}

#[uniffi::export]
impl TroveOnlinePlayback {
    pub async fn present(
        &self,
        width: u32,
        height: u32,
        scale: f64,
    ) -> Result<Arc<TroveMetalPresenter>, LibraryError> {
        let sidecars = Sidecars {
            subtitle: self.tracks.subtitle.clone(),
            comments_xml: self.tracks.xml().await?,
        };
        let player = Player::attach(self.media.inner.clone(), width, height, scale, sidecars)?;
        if self.progress.position_ms > 0 {
            self.media.inner.command(MediaCommand::Seek {
                position_us: self.progress.position_ms.saturating_mul(1000),
            })?;
        }
        self.media.inner.command(MediaCommand::Play)?;
        Ok(Arc::new(TroveMetalPresenter {
            player,
            tracks: Some(self.tracks.clone()),
        }))
    }
}

#[uniffi::export]
impl TroveMediaSession {
    /// A local file or CAS source uses the same backend as an online selection.
    pub async fn present_native(
        &self,
        width: u32,
        height: u32,
        scale: f64,
    ) -> Result<Arc<TroveMetalPresenter>, MediaError> {
        let player = Player::attach(
            self.inner.clone(),
            width,
            height,
            scale,
            Sidecars::default(),
        )?;
        Ok(Arc::new(TroveMetalPresenter {
            player,
            tracks: None,
        }))
    }
}
