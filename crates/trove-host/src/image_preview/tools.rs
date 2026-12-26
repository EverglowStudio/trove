#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
use super::failure::failure;
use std::path::PathBuf;
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
use trove_core::library::preview::{PreviewFailure, PreviewFailureCode as Code};
use weft_media_derive::{ToolIdentity, ToolPaths};

/// Trusted Rust startup input. Never accepted from a Library or wire request.
#[derive(Clone)]
pub struct TrustedImageTools {
    pub worker_executable: PathBuf,
    pub vips: PathBuf,
    pub vipsheader: PathBuf,
}

#[derive(Clone)]
pub(super) struct CheckedTools {
    pub executable: PathBuf,
    pub paths: ToolPaths,
    pub identity: ToolIdentity,
}

impl TrustedImageTools {
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub(super) fn validate(&self) -> Result<(), PreviewFailure> {
        if [&self.worker_executable, &self.vips, &self.vipsheader]
            .iter()
            .any(|path| !path.is_absolute())
        {
            return Err(failure(Code::InvalidInput));
        }
        Ok(())
    }

    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub(super) fn inspect(self) -> Result<CheckedTools, PreviewFailure> {
        use super::failure::derivation;
        use std::os::unix::fs::PermissionsExt;
        self.validate()?;
        let worker =
            std::fs::metadata(&self.worker_executable).map_err(|_| failure(Code::Derivation))?;
        if !worker.is_file() || worker.permissions().mode() & 0o111 == 0 {
            return Err(failure(Code::InvalidInput));
        }
        let paths = ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: Some(self.vips),
            vipsheader: Some(self.vipsheader),
            ..Default::default()
        };
        let identity = weft_media_derive::inspect_tools(&paths)
            .map_err(derivation)?
            .image
            .ok_or_else(|| failure(Code::Unsupported))?;
        Ok(CheckedTools {
            executable: self.worker_executable,
            paths,
            identity,
        })
    }
}
