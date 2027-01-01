//! Apple presentation for versioned, Rust-owned media sessions.
// The renderer owns Apple objects. Keep it out of browser metadata and Node bindings.
#[cfg(feature = "apple-bindings")]
mod poster;
#[cfg(feature = "apple-bindings")]
pub use poster::*;

use super::TroveOnlinePlayback;
use crate::{LibraryError, MediaCloseResult, MediaError, TroveMediaSession};
use std::sync::Arc;
use weft_liberika::live::{Player, Sidecars};
use weft_media::MediaCommand;

/// This reflects the renderer and requested PCM layout. The external
/// receiver's actual HDMI mode can only be observed on the receiver.
#[cfg_attr(feature = "apple-bindings", derive(uniffi::Record))]
pub struct MediaRenderReport {
    pub dolby_vision_profile: Option<u8>,
    pub hdr_input_frames: u64,
    pub sdr_tonemap_frames: u64,
    pub hardware_frames: u64,
    pub software_frames: u64,
    pub extended_linear_frames: u64,
    pub output_channels: u32,
    pub danmaku_frames: u64,
    pub subtitle_frames: u64,
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveDisplayCriteria(weft_liberika::display_criteria::DisplayCriteria);

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveDisplayCriteria {
    pub fn refresh_rate(&self) -> f32 {
        self.0.refresh_rate()
    }
    /// Transfer a single +1 reference to the caller if the probe is still current.
    pub fn retained_format_description(&self) -> Option<u64> {
        self.0.retained_format_description()
    }
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveMetalPresenter {
    player: Player,
    tracks: Option<Arc<super::Tracks>>,
}

impl TroveMetalPresenter {
    pub(super) fn update_comments(&self, xml: Option<String>) {
        if self.player.set_comments(xml).is_err() {
            let _ = self.player.set_comments(None);
        }
    }

    pub fn observations(&self) -> weft_liberika::live::Observations {
        self.player.observations()
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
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
        let overlay = tracks.overlay.lock().await;
        Ok(self.player.set_comments(overlay.xml()?)?)
    }

    pub fn draw(
        &self,
        width: u32,
        height: u32,
        scale: f64,
        delay: f64,
        headroom: f32,
    ) -> Result<(), MediaError> {
        self.player
            .draw_on_display(width, height, scale, delay, headroom)
            .map_err(Into::into)
    }

    pub fn render_report(&self) -> MediaRenderReport {
        let tick = self.player.observations();
        MediaRenderReport {
            dolby_vision_profile: tick.dolby_vision_profile,
            hdr_input_frames: tick.hdr_input_frames,
            sdr_tonemap_frames: tick.sdr_tonemap_frames,
            hardware_frames: tick.hardware_frames,
            software_frames: tick.software_frames,
            extended_linear_frames: tick.extended_linear_frames,
            output_channels: tick.output_channels,
            danmaku_frames: tick.danmaku_frames,
            subtitle_frames: tick.subtitle_frames,
        }
    }

    pub async fn close(&self) -> Result<MediaCloseResult, MediaError> {
        self.player
            .close()
            .await
            .map(Into::into)
            .map_err(Into::into)
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    pub async fn present(
        &self,
        width: u32,
        height: u32,
        scale: f64,
        output_channels: u32,
    ) -> Result<Arc<TroveMetalPresenter>, LibraryError> {
        let mut overlay = self.tracks.overlay.lock().await;
        let presenter = self.media.attach(
            width,
            height,
            scale,
            output_channels,
            Some(self.tracks.clone()),
            overlay.xml()?,
        )?;
        overlay.presenter = Arc::downgrade(&presenter);
        drop(overlay);
        if self.progress.position_ms > 0 {
            self.media.inner.command(MediaCommand::Seek {
                position_us: self.progress.position_ms.saturating_mul(1000),
            })?;
        }
        self.media.inner.command(MediaCommand::Play)?;
        Ok(presenter)
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaSession {
    pub async fn display_criteria(&self) -> Result<Arc<TroveDisplayCriteria>, MediaError> {
        let generation = self.inner.snapshot().generation;
        let stop = weft_media::CancellationToken::new();
        let criteria =
            weft_liberika::display_criteria::probe(&self.inner, generation, &stop).await?;
        Ok(Arc::new(TroveDisplayCriteria(criteria)))
    }

    /// A local file or CAS source uses the same backend as an online selection.
    pub async fn present_native(
        &self,
        width: u32,
        height: u32,
        scale: f64,
        output_channels: u32,
    ) -> Result<Arc<TroveMetalPresenter>, MediaError> {
        self.attach(width, height, scale, output_channels, None, None)
            .map_err(Into::into)
    }
}

impl TroveMediaSession {
    fn attach(
        &self,
        width: u32,
        height: u32,
        scale: f64,
        output_channels: u32,
        tracks: Option<Arc<super::Tracks>>,
        comments_xml: Option<String>,
    ) -> Result<Arc<TroveMetalPresenter>, weft_media::MediaError> {
        let sidecars = Sidecars {
            subtitle: tracks.as_ref().and_then(|tracks| tracks.subtitle.clone()),
            comments_xml,
        };
        let player = Player::attach_with_output_channels(
            self.inner.clone(),
            width,
            height,
            scale,
            sidecars,
            output_channels,
        )?;
        Ok(Arc::new(TroveMetalPresenter { player, tracks }))
    }
}
