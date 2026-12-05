//! Optional operator-only startup input, separate from the stable NAS Config.
use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use trove_host::remote_remux::TrustedVideoTools;

const DEFAULT_DRI_RENDER_DEVICE: &str = "/dev/dri/renderD128";

/// Hardware acceleration selection mirroring `weft_media_derive::VideoHwAccel`'s JSON schema.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawVideoHwAccel")]
pub enum VideoHwAccelConfig {
    #[default]
    None,
    VideoToolbox,
    Vaapi {
        device: PathBuf,
    },
    Qsv {
        device: PathBuf,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawVideoHwAccel {
    backend: String,
    device: Option<PathBuf>,
}

impl TryFrom<RawVideoHwAccel> for VideoHwAccelConfig {
    type Error = &'static str;

    fn try_from(raw: RawVideoHwAccel) -> std::result::Result<Self, Self::Error> {
        match raw.backend.as_str() {
            "none" => {
                if raw.device.is_some() {
                    return Err("device is not valid for software video_hwaccel backend");
                }
                Ok(Self::None)
            }
            "videotoolbox" => {
                if raw.device.is_some() {
                    return Err("device is not valid for videotoolbox video_hwaccel backend");
                }
                Ok(Self::VideoToolbox)
            }
            "vaapi" => Ok(Self::Vaapi {
                device: raw
                    .device
                    .unwrap_or_else(|| PathBuf::from(DEFAULT_DRI_RENDER_DEVICE)),
            }),
            "qsv" => Ok(Self::Qsv {
                device: raw
                    .device
                    .unwrap_or_else(|| PathBuf::from(DEFAULT_DRI_RENDER_DEVICE)),
            }),
            _ => Err("unsupported video_hwaccel backend"),
        }
    }
}

impl VideoHwAccelConfig {
    fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    fn validate(&self) -> Result<()> {
        match self {
            Self::None | Self::VideoToolbox => Ok(()),
            Self::Vaapi { device } | Self::Qsv { device } => {
                if !device.is_absolute() {
                    return Err(Error::Invalid(
                        "video_hwaccel device requires an absolute path",
                    ));
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct VideoTools {
    worker_executable: PathBuf,
    ffmpeg: PathBuf,
    ffprobe: PathBuf,
    #[serde(default)]
    video_hwaccel: VideoHwAccelConfig,
}

impl VideoTools {
    fn validate(&self) -> Result<()> {
        if [&self.worker_executable, &self.ffmpeg, &self.ffprobe]
            .iter()
            .any(|path| !path.is_absolute())
        {
            return Err(Error::Invalid(
                "video tools require absolute executable paths",
            ));
        }
        self.video_hwaccel.validate()
    }

    fn into_trusted(self) -> Result<TrustedVideoTools> {
        self.validate()?;
        if !self.video_hwaccel.is_none() {
            // Fail closed rather than silently falling back to software until the pinned
            // `weft-media-derive` dependency exposes `ToolPaths::video_hwaccel` forwarding.
            return Err(Error::Invalid(
                "non-software video_hwaccel requires a weft-media-derive build with ToolPaths::video_hwaccel forwarding",
            ));
        }
        Ok(TrustedVideoTools {
            worker_executable: self.worker_executable,
            ffmpeg: self.ffmpeg,
            ffprobe: self.ffprobe,
        })
    }
}

pub fn read(path: &Path) -> Result<TrustedVideoTools> {
    let tools: VideoTools = private_file::json(path)?;
    tools.into_trusted()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_media_example_and_fails_closed_until_weft_hwaccel_pin_forwards() {
        let example = include_str!("../../../deploy/nas/video_tools.media.example.json");
        let parsed: VideoTools = serde_json::from_str(example).expect("media example parses");
        assert_eq!(
            parsed.worker_executable,
            PathBuf::from("/usr/local/bin/weft-media-derive")
        );
        assert_eq!(parsed.ffmpeg, PathBuf::from("/usr/bin/ffmpeg"));
        assert_eq!(parsed.ffprobe, PathBuf::from("/usr/bin/ffprobe"));
        assert_eq!(
            parsed.video_hwaccel,
            VideoHwAccelConfig::Vaapi {
                device: PathBuf::from("/dev/dri/renderD128"),
            }
        );
        parsed.validate().expect("media example schema validates");
        // Must fail closed instead of silently ignoring `"vaapi"` and falling back to software.
        assert!(parsed.into_trusted().is_err());
    }

    #[test]
    fn software_default_and_explicit_none_succeed() {
        let omitted: VideoTools = serde_json::from_str(
            r#"{
                "worker_executable": "/usr/local/bin/weft-media-derive",
                "ffmpeg": "/usr/bin/ffmpeg",
                "ffprobe": "/usr/bin/ffprobe"
            }"#,
        )
        .unwrap();
        assert_eq!(omitted.video_hwaccel, VideoHwAccelConfig::None);
        assert!(omitted.into_trusted().is_ok());

        let explicit_none: VideoTools = serde_json::from_str(
            r#"{
                "worker_executable": "/usr/local/bin/weft-media-derive",
                "ffmpeg": "/usr/bin/ffmpeg",
                "ffprobe": "/usr/bin/ffprobe",
                "video_hwaccel": { "backend": "none" }
            }"#,
        )
        .unwrap();
        assert_eq!(explicit_none.video_hwaccel, VideoHwAccelConfig::None);
        assert!(explicit_none.into_trusted().is_ok());
    }

    #[test]
    fn qsv_defaults_render_device_and_rejects_invalid_inputs() {
        let qsv_default: VideoTools = serde_json::from_str(
            r#"{
                "worker_executable": "/usr/local/bin/weft-media-derive",
                "ffmpeg": "/usr/bin/ffmpeg",
                "ffprobe": "/usr/bin/ffprobe",
                "video_hwaccel": { "backend": "qsv" }
            }"#,
        )
        .unwrap();
        assert_eq!(
            qsv_default.video_hwaccel,
            VideoHwAccelConfig::Qsv {
                device: PathBuf::from("/dev/dri/renderD128"),
            }
        );
        assert!(qsv_default.validate().is_ok());

        // Relative DRI device rejected.
        let rel_device: VideoTools = serde_json::from_str(
            r#"{
                "worker_executable": "/usr/local/bin/weft-media-derive",
                "ffmpeg": "/usr/bin/ffmpeg",
                "ffprobe": "/usr/bin/ffprobe",
                "video_hwaccel": { "backend": "vaapi", "device": "dev/dri/renderD128" }
            }"#,
        )
        .unwrap();
        assert!(rel_device.validate().is_err());

        // Unknown fields, invalid backends, and device on none/videotoolbox rejected.
        for bad in [
            r#"{"worker_executable":"/a","ffmpeg":"/b","ffprobe":"/c","extra":true}"#,
            r#"{"worker_executable":"/a","ffmpeg":"/b","ffprobe":"/c","video_hwaccel":{"backend":"cuda"}}"#,
            r#"{"worker_executable":"/a","ffmpeg":"/b","ffprobe":"/c","video_hwaccel":{"backend":"none","device":"/dev/dri/renderD128"}}"#,
            r#"{"worker_executable":"/a","ffmpeg":"/b","ffprobe":"/c","video_hwaccel":{"backend":"videotoolbox","device":"/dev/dri/renderD128"}}"#,
            r#"{"worker_executable":"/a","ffmpeg":"/b","ffprobe":"/c","video_hwaccel":{"backend":"vaapi","unknown":1}}"#,
        ] {
            assert!(
                serde_json::from_str::<VideoTools>(bad).is_err(),
                "expected invalid JSON to be rejected: {bad}"
            );
        }
    }
}
