//! Optional operator-only startup input, separate from the stable NAS Config.
use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use trove_host::remote_remux::TrustedVideoTools;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VideoTools {
    worker_executable: PathBuf,
    ffmpeg: PathBuf,
    ffprobe: PathBuf,
}

pub fn read(path: &Path) -> Result<TrustedVideoTools> {
    let tools: VideoTools = private_file::json(path)?;
    if [&tools.worker_executable, &tools.ffmpeg, &tools.ffprobe]
        .iter()
        .any(|path| !path.is_absolute())
    {
        return Err(Error::Invalid(
            "video tools require absolute executable paths",
        ));
    }
    Ok(TrustedVideoTools {
        worker_executable: tools.worker_executable,
        ffmpeg: tools.ffmpeg,
        ffprobe: tools.ffprobe,
    })
}
