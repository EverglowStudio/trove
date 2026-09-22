use super::{Error, Result};
use std::{fs, io::Read, os::unix::fs::PermissionsExt, path::Path};

/// Open read-only, including mode 0400 token files. Never chmod, rewrite or echo.
pub fn read(path: &Path, limit: u64, private: bool) -> Result<Vec<u8>> {
    if !path.is_absolute() {
        return Err(Error::Invalid("configuration paths must be absolute"));
    }
    let before = fs::symlink_metadata(path).map_err(|e| Error::io("inspect input file", e))?;
    if !before.is_file() || private && before.permissions().mode() & 0o077 != 0 {
        return Err(Error::Invalid(
            "a regular owner-only input file is required",
        ));
    }
    let file = fs::File::open(path).map_err(|e| Error::io("read input file", e))?;
    let opened = file
        .metadata()
        .map_err(|e| Error::io("inspect opened input", e))?;
    use std::os::unix::fs::MetadataExt;
    if before.dev() != opened.dev()
        || before.ino() != opened.ino()
        || !opened.is_file()
        || private && opened.permissions().mode() & 0o077 != 0
        || opened.len() > limit
    {
        return Err(Error::Invalid(
            "input changed, is not private or exceeds its size limit",
        ));
    }
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| Error::io("read input file", e))?;
    if bytes.len() as u64 > limit {
        return Err(Error::Invalid("input exceeds its size limit"));
    }
    Ok(bytes)
}

pub fn text(path: &Path, limit: u64, private: bool) -> Result<String> {
    String::from_utf8(read(path, limit, private)?)
        .map_err(|_| Error::Invalid("input must be UTF-8"))
}

pub fn json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_slice(&read(path, 32 * 1024, true)?)
        .map_err(|_| Error::Invalid("invalid role configuration JSON"))
}
