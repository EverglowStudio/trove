//! The Item graph byte recipe and fixed corpus prefix, consumed without retaining the graph.
use super::{Result, check};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};
use weft_core::items::{ItemContentKind, ItemFile, ItemMutation, ItemProperties};

pub const MANIFEST_SHA: &str = "0a409f6481e8f4fc4a4f067adb0f1cbf9a58fbdf51ac5dc5e504c2e9bd18ca91";
pub const ITEM_SHA: &str = "cdec89b4174c19ec7e8e6d3b59234b4fa5ded634817ae29ea3ede86e5ebe48e3";
pub const EDGE_SHA: &str = "6b6cfc4831c6c6ed73bd34b0c046bba7d74a3a0fa834918bcef9d6e58a6ddd1d";
pub const ITEM_BYTES: u64 = 185_767_303;
pub const EDGE_BYTES: u64 = 99_136_242;
pub const ITEMS: u64 = 1_000_000;
pub const EDGES: u64 = 1_042_143;
pub const FOLDERS: u64 = 10_000;
pub const SMOKE_ITEMS: u64 = 10_100;
const MAX_LINE: u64 = 64 * 1024;

#[derive(Deserialize)]
pub struct InputItem {
    pub input_id: String,
    pub kind: String,
    pub title: String,
    pub properties: ItemProperties,
    pub content_group: Option<String>,
    pub content_bytes: Option<u64>,
    pub text_seed: Option<String>,
    pub text_bytes: Option<u64>,
}

#[derive(Deserialize)]
pub struct InputEdge {
    pub parent: String,
    pub child: String,
    pub name: String,
    pub order: String,
}

pub fn ordinal(id: &str) -> Result<u64> {
    let digits = id.strip_prefix("input-").ok_or("input ID prefix")?;
    check(
        digits.len() == 9 && digits.bytes().all(|b| b.is_ascii_digit()),
        "input ID width/digits",
    )?;
    let ordinal = digits.parse()?;
    check(ordinal < ITEMS, "input ID outside frozen corpus")?;
    Ok(ordinal)
}

impl InputItem {
    pub fn mutation(&self) -> Result<ItemMutation> {
        let kind = match self.kind.as_str() {
            "folder" => ItemContentKind::Metadata,
            "document" => ItemContentKind::Text,
            "file" => ItemContentKind::File,
            _ => return Err("unknown fixture Item kind".into()),
        };
        let file = if kind == ItemContentKind::File {
            Some(self.descriptor()?)
        } else {
            None
        };
        if kind == ItemContentKind::Text {
            check(
                self.text_seed.as_ref().is_some_and(|s| !s.is_empty())
                    && self.text_bytes == Some(4096),
                "document recipe",
            )?;
        }
        Ok(ItemMutation::Create {
            temp_id: self.input_id.clone(),
            kind,
            types: match kind {
                ItemContentKind::Metadata => vec![weft_core::items::DIRECTORY_TYPE.into()],
                ItemContentKind::Text => vec!["trove:document".into()],
                ItemContentKind::Structured => vec!["trove:message".into()],
                ItemContentKind::File => Vec::new(),
            },
            title: self.title.clone(),
            properties: self.properties.clone(),
            file,
        })
    }

    fn descriptor(&self) -> Result<ItemFile> {
        let group = self
            .content_group
            .as_ref()
            .ok_or("file content_group")?
            .as_bytes();
        let size = self.content_bytes.ok_or("file content_bytes")?;
        check(
            !group.is_empty() && (4096..=266240).contains(&size),
            "frozen file recipe bounds",
        )?;
        // Exactly the Item graph recipe: each 8192-byte block starts again at group[0].
        // Only its hash/size descriptor is published. No bytes enter CAS here.
        let mut block = [0u8; 8192];
        for (i, byte) in block.iter_mut().enumerate() {
            *byte = group[i % group.len()];
        }
        let mut hash = blake3::Hasher::new();
        let mut remaining = size;
        while remaining > 0 {
            let n = remaining.min(block.len() as u64) as usize;
            hash.update(&block[..n]);
            remaining -= n as u64;
        }
        Ok(ItemFile {
            hash: hash.finalize().to_hex().to_string(),
            size,
            media_type: "application/octet-stream".into(),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InputProof {
    pub sha256: String,
    pub bytes: u64,
    pub rows: u64,
}

/// Hash the exact bytes, including the original newline, even beyond the selected prefix.
/// A malformed long line is bounded before allocation can grow past MAX_LINE + 1.
pub struct Rows {
    input: BufReader<File>,
    hash: Sha256,
    bytes: u64,
    rows: u64,
}
impl Rows {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self {
            input: BufReader::new(File::open(path)?),
            hash: Sha256::new(),
            bytes: 0,
            rows: 0,
        })
    }
    pub fn next(&mut self) -> Result<Option<Vec<u8>>> {
        let mut line = Vec::new();
        let n = (&mut self.input)
            .take(MAX_LINE + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 {
            return Ok(None);
        }
        check(
            n as u64 <= MAX_LINE && line.last() == Some(&b'\n'),
            "NDJSON line bound or missing final newline",
        )?;
        self.hash.update(&line);
        self.bytes += n as u64;
        self.rows += 1;
        Ok(Some(line))
    }
    pub fn finish(self, sha: &str, bytes: u64, rows: u64) -> Result<InputProof> {
        let proof = InputProof {
            sha256: format!("{:x}", self.hash.finalize()),
            bytes: self.bytes,
            rows: self.rows,
        };
        check(
            proof.sha256 == sha && proof.bytes == bytes && proof.rows == rows,
            "complete NDJSON SHA/bytes/rows mismatch",
        )?;
        Ok(proof)
    }
}

pub fn manifest(path: &Path) -> Result<()> {
    let bytes = super::disk::read_bounded(&path.join("manifest.json"), 16 * 1024)?;
    check(
        format!("{:x}", Sha256::digest(&bytes)) == MANIFEST_SHA,
        "rooted-million manifest SHA mismatch",
    )?;
    let manifest: serde_json::Value = serde_json::from_slice(&bytes)?;
    let files = manifest["files"].as_array().ok_or("manifest files")?;
    for (name, sha, bytes) in [
        ("items.ndjson", ITEM_SHA, ITEM_BYTES),
        ("edges.ndjson", EDGE_SHA, EDGE_BYTES),
    ] {
        let row = files
            .iter()
            .find(|r| r["path"] == name)
            .ok_or("manifest file entry")?;
        check(
            row["sha256"] == sha && row["bytes"] == bytes,
            "manifest file identity mismatch",
        )?;
    }
    Ok(())
}
