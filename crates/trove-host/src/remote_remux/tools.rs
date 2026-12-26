use super::{Result, failure::failure};
use std::path::PathBuf;
use trove_core::library::remux::{PreviewFailureCode as Code, VideoProducer};
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
use trove_core::library::remux::{ToolFingerprint, VideoToolIdentity};
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
use weft_media_derive::ToolPaths;
use weft_media_derive::{ToolIdentity, VideoHwAccel};

/// Trusted operator startup input, never accepted from a remote request.
#[derive(Clone)]
pub struct TrustedVideoTools {
    pub worker_executable: PathBuf,
    pub ffmpeg: PathBuf,
    pub ffprobe: PathBuf,
    pub video_hwaccel: VideoHwAccel,
}

#[derive(Clone)]
pub(super) struct CheckedTools {
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub executable: PathBuf,
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub paths: ToolPaths,
    pub identity: ToolIdentity,
    pub producer: VideoProducer,
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    worker_digest: blake3::Hash,
}

impl TrustedVideoTools {
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub(super) fn validate(&self) -> Result<()> {
        if [&self.worker_executable, &self.ffmpeg, &self.ffprobe]
            .iter()
            .any(|path| !path.is_absolute())
        {
            return Err(failure(Code::InvalidInput));
        }
        self.video_hwaccel
            .validate_config()
            .map_err(|_| failure(Code::InvalidInput))?;
        Ok(())
    }

    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub(super) fn inspect(self) -> Result<CheckedTools> {
        self.validate()?;
        let before = worker_hash(&self.worker_executable)?;
        let paths = ToolPaths {
            ffmpeg: Some(self.ffmpeg),
            ffprobe: Some(self.ffprobe),
            vips: None,
            vipsheader: None,
            video_hwaccel: self.video_hwaccel,
        };
        let identity = weft_media_derive::inspect_tools(&paths)
            .map_err(super::failure::derivation)?
            .video
            .ok_or_else(|| failure(Code::Unsupported))?;
        if !paths.video_hwaccel.is_none() {
            weft_media_derive::validate_video_hwaccel(&paths, weft_media_derive::VideoCodec::H264)
                .map_err(super::failure::derivation)?;
        }
        if before != worker_hash(&self.worker_executable)? {
            return Err(failure(Code::VersionChanged));
        }
        let producer = producer(&identity)?;
        Ok(CheckedTools {
            executable: self.worker_executable,
            paths,
            identity,
            producer,
            worker_digest: before,
        })
    }
}

impl CheckedTools {
    /// Blocking inspection remains owned by the accepted operation until joined.
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub(super) async fn revalidate(&self) -> Result<()> {
        let expected = self.clone();
        tokio::task::spawn_blocking(move || {
            if worker_hash(&expected.executable)? != expected.worker_digest {
                return Err(failure(Code::VersionChanged));
            }
            let actual = weft_media_derive::inspect_tools(&expected.paths)
                .map_err(super::failure::derivation)?
                .video;
            if actual.as_ref() != Some(&expected.identity)
                || worker_hash(&expected.executable)? != expected.worker_digest
            {
                return Err(failure(Code::VersionChanged));
            }
            Ok(())
        })
        .await
        .map_err(|_| failure(Code::Worker))?
    }

    #[cfg(any(target_os = "ios", target_os = "tvos"))]
    pub(super) async fn revalidate(&self) -> Result<()> {
        Err(failure(Code::Unsupported))
    }
}

#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
pub(crate) fn producer(identity: &ToolIdentity) -> Result<VideoProducer> {
    let ToolIdentity::Ffmpeg { ffmpeg, ffprobe } = identity else {
        return Err(failure(Code::Unsupported));
    };
    let fingerprint = |value: &weft_media_derive::ToolFingerprint| ToolFingerprint {
        version: value.version.clone(),
        executable_blake3: value.executable_blake3.clone(),
        version_output_blake3: value.version_output_blake3.clone(),
    };
    let producer = VideoProducer {
        artifact: weft_media_derive::ARTIFACT.into(),
        tools: VideoToolIdentity {
            ffmpeg: fingerprint(ffmpeg),
            ffprobe: fingerprint(ffprobe),
        },
    };
    producer
        .validate()
        .map_err(|_| failure(Code::InvalidInput))?;
    Ok(producer)
}

#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
fn worker_hash(path: &std::path::Path) -> Result<blake3::Hash> {
    use std::{io::Read, os::unix::fs::MetadataExt};
    let mut file = std::fs::File::open(path).map_err(|_| failure(Code::Io))?;
    let before = file.metadata().map_err(|_| failure(Code::Io))?;
    if !before.is_file() || before.mode() & 0o111 == 0 {
        return Err(failure(Code::InvalidInput));
    }
    // Reuse media derivation's executable inspection cap; no media budget is introduced.
    if before.len() > weft_media_derive::MAX_SOURCE_BYTES {
        return Err(failure(Code::Busy));
    }
    let mut digest = blake3::Hasher::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut bytes = 0_u64;
    loop {
        let count = file.read(&mut buffer).map_err(|_| failure(Code::Io))?;
        if count == 0 {
            break;
        }
        bytes += count as u64;
        if bytes > before.len() {
            return Err(failure(Code::VersionChanged));
        }
        digest.update(&buffer[..count]);
    }
    let after = std::fs::metadata(path).map_err(|_| failure(Code::Io))?;
    if bytes != before.len()
        || before.dev() != after.dev()
        || before.ino() != after.ino()
        || before.len() != after.len()
        || before.mtime() != after.mtime()
        || before.mtime_nsec() != after.mtime_nsec()
        || before.ctime() != after.ctime()
        || before.ctime_nsec() != after.ctime_nsec()
    {
        return Err(failure(Code::VersionChanged));
    }
    Ok(digest.finalize())
}
