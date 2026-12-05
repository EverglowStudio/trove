//! Optional operator-only startup input, separate from the stable NAS Config.
use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use trove_host::remote_remux::TrustedVideoTools;
use weft_media_derive::VideoHwAccel;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct VideoTools {
    worker_executable: PathBuf,
    ffmpeg: PathBuf,
    ffprobe: PathBuf,
    #[serde(default)]
    video_hwaccel: VideoHwAccel,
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
        self.video_hwaccel
            .validate_config()
            .map_err(|_| Error::Invalid("video_hwaccel device requires an absolute UTF-8 path"))
    }

    fn into_trusted(self) -> Result<TrustedVideoTools> {
        self.validate()?;
        Ok(TrustedVideoTools {
            worker_executable: self.worker_executable,
            ffmpeg: self.ffmpeg,
            ffprobe: self.ffprobe,
            video_hwaccel: self.video_hwaccel,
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
    fn parses_media_example_and_forwards_video_hwaccel() {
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
            VideoHwAccel::Vaapi {
                device: PathBuf::from("/dev/dri/renderD128"),
            }
        );
        parsed.validate().expect("media example schema validates");
        let trusted = parsed
            .into_trusted()
            .expect("media example forwards video_hwaccel to TrustedVideoTools");
        assert_eq!(
            trusted.video_hwaccel,
            VideoHwAccel::Vaapi {
                device: PathBuf::from("/dev/dri/renderD128"),
            }
        );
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
        assert_eq!(omitted.video_hwaccel, VideoHwAccel::None);
        assert_eq!(
            omitted.into_trusted().unwrap().video_hwaccel,
            VideoHwAccel::None
        );

        let explicit_none: VideoTools = serde_json::from_str(
            r#"{
                "worker_executable": "/usr/local/bin/weft-media-derive",
                "ffmpeg": "/usr/bin/ffmpeg",
                "ffprobe": "/usr/bin/ffprobe",
                "video_hwaccel": { "backend": "none" }
            }"#,
        )
        .unwrap();
        assert_eq!(explicit_none.video_hwaccel, VideoHwAccel::None);
        assert_eq!(
            explicit_none.into_trusted().unwrap().video_hwaccel,
            VideoHwAccel::None
        );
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
            VideoHwAccel::Qsv {
                device: PathBuf::from("/dev/dri/renderD128"),
            }
        );
        assert_eq!(
            qsv_default.into_trusted().unwrap().video_hwaccel,
            VideoHwAccel::Qsv {
                device: PathBuf::from("/dev/dri/renderD128"),
            }
        );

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
