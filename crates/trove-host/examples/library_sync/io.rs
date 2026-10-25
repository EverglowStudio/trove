//! Small control/evidence files and read-only fixed-width identity maps.
use super::{Result, check};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn file_hash(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut block = [0_u8; 256 * 1024];
    let mut hash = Sha256::new();
    loop {
        let n = file.read(&mut block)?;
        if n == 0 {
            break;
        }
        hash.update(&block[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

pub fn read<T: DeserializeOwned>(path: &Path, limit: u64) -> Result<T> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    check(bytes.len() as u64 <= limit, "JSON exceeds its read bound")?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn fresh(path: &Path) -> Result<File> {
    Ok(OpenOptions::new().create_new(true).write(true).open(path)?)
}

pub fn write(path: &Path, value: &impl Serialize) -> Result<()> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("JSON filename")?;
    let partial = path.with_file_name(format!("{name}.partial"));
    let mut file = fresh(&partial)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    // Publish only a complete report. hard_link is create-new, unlike rename's
    // overwrite semantics; a failed write preserves its partial for diagnosis.
    std::fs::hard_link(&partial, path)?;
    std::fs::remove_file(partial)?;
    Ok(())
}

pub fn line(file: &mut File, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

pub fn slot(path: &Path) -> Result<PathBuf> {
    check(path.is_absolute(), "absolute paths required")?;
    let slot = path
        .parent()
        .ok_or("path has no parent")?
        .canonicalize()?
        .join(path.file_name().ok_or("path has no filename")?);
    check(slot == path, "canonical parent required")?;
    Ok(slot)
}

pub fn absent(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => Err("new path exists; no overwrite or initialize fallback".into()),
    }
}

pub fn disjoint(a: &Path, b: &Path) -> Result<()> {
    check(
        !a.starts_with(b) && !b.starts_with(a),
        "roots must be disjoint",
    )
}

pub struct IdMap {
    file: File,
    slots: u64,
}

impl IdMap {
    pub fn open(path: &Path, slots: u64) -> Result<Self> {
        let file = File::open(path)?;
        check(file.metadata()?.len() == slots * 36, "UUID map length")?;
        Ok(Self { file, slots })
    }

    pub fn get(&mut self, ordinal: u64) -> Result<String> {
        check(ordinal < self.slots, "UUID map ordinal")?;
        let mut bytes = [0; 36];
        self.file.seek(SeekFrom::Start(ordinal * 36))?;
        self.file.read_exact(&mut bytes)?;
        let id = String::from_utf8(bytes.to_vec())?;
        check(
            uuid::Uuid::parse_str(&id)?.hyphenated().to_string() == id,
            "UUID map canonical identity",
        )?;
        Ok(id)
    }
}
