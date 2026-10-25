//! Optional operator-only startup input, separate from the stable NAS Config.
use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use trove_host::image_preview::TrustedImageTools;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImageTools {
    worker_executable: PathBuf,
    vips: PathBuf,
    vipsheader: PathBuf,
}

pub fn read(path: &Path) -> Result<TrustedImageTools> {
    let tools: ImageTools = private_file::json(path)?;
    if [&tools.worker_executable, &tools.vips, &tools.vipsheader]
        .iter()
        .any(|path| !path.is_absolute())
    {
        return Err(Error::Invalid(
            "image tools require absolute executable paths",
        ));
    }
    Ok(TrustedImageTools {
        worker_executable: tools.worker_executable,
        vips: tools.vips,
        vipsheader: tools.vipsheader,
    })
}
