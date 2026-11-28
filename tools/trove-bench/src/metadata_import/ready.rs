//! Record local availability only for revisions named by successful cas_adopt receipts.
use super::{Failure, Result, engine::Engine, regular, source_records::Record};
use serde::{Deserialize, Serialize};
use std::{
    io,
    os::{fd::AsFd, unix::fs::FileTypeExt},
    path::{Path, PathBuf},
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use trove_core::library::{ItemContentKind, ItemSpaceKey};
use weft_core::{
    files::{FileError, FileStore, FileUse, Manifest},
    service::Owner,
};
use weft_storage::items::{LocalFileFact, LocalFileState, LocalFileStatus};

#[derive(clap::Args)]
pub struct Options {
    #[arg(long, value_name = "DIR", help = "cas_adopt 使用的现有本地 CAS 根目录")]
    cas_root: PathBuf,
    #[arg(
        long,
        value_name = "JSONL",
        conflicts_with = "limit",
        help = "cas_adopt 的 JSONL 成功回执文件，或 - 从管道读取"
    )]
    receipts: PathBuf,
}

#[derive(Default, Serialize)]
pub struct Summary {
    line: u64,
    changed: u64,
    already_ready: u64,
    last: Option<LocalFileState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Outcome {
    Linked,
    Reused,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Adoption {
    #[serde(rename = "outcome")]
    _outcome: Outcome,
    hash: String,
    size: u64,
}

// cas_adopt emits a single compact object with a fixed-width BLAKE3 and a u64 size.
const MAX_LINE_BYTES: usize = 512;

async fn input(path: &Path) -> io::Result<Box<dyn AsyncRead + Unpin>> {
    if path == Path::new("-") {
        let file = std::fs::File::from(io::stdin().as_fd().try_clone_to_owned()?);
        let kind = file.metadata()?.file_type();
        if kind.is_fifo() {
            return Ok(Box::new(tokio::net::unix::pipe::Receiver::from_file(file)?));
        }
        if kind.is_file() {
            return Ok(Box::new(tokio::fs::File::from_std(file)));
        }
        return Err(io::Error::other("expected a receipt file or pipe"));
    }
    regular(path).map_err(|_| io::Error::other("expected a receipt file"))?;
    Ok(Box::new(tokio::fs::File::open(path).await?))
}

fn open_cas(path: &Path) -> Result<FileStore> {
    if !path.is_absolute()
        || !["", "objects", "manifests", "progress", "staging"]
            .iter()
            .all(|name| path.join(name).symlink_metadata().is_ok_and(|m| m.is_dir()))
    {
        return Err(Failure("ready_cas_root"));
    }
    FileStore::open(path).map_err(|_| Failure("ready_cas_root"))
}

fn cas_failure(error: FileError) -> Failure {
    match error {
        FileError::Io(error) if error.kind() == io::ErrorKind::NotFound => {
            Failure("ready_cas_missing")
        }
        FileError::Integrity(_) | FileError::Invalid(_) => Failure("ready_cas_integrity"),
        _ => Failure("ready_cas_io"),
    }
}

async fn mapped_item(engine: &Engine<'_>, receipt: &Adoption) -> Result<String> {
    let key = serde_json::to_string(&[&receipt.hash]).map_err(|_| Failure("encoding"))?;
    let row = engine
        .source
        .by_key("blobs", &key)
        .await?
        .ok_or(Failure("ready_source_blob"))?;
    if row.key != key
        || row.text("hash") != Some(&receipt.hash)
        || row
            .integer("size_bytes")
            .and_then(|size| u64::try_from(size).ok())
            != Some(receipt.size)
    {
        return Err(Failure("ready_source_blob"));
    }
    let saved = engine
        .journal
        .get("entity", "blobs", &key)
        .await?
        .ok_or(Failure("ready_mapping_missing"))?;
    if saved.fingerprint != row.fingerprint
        || engine
            .candidate
            .and_then(|pg| pg.binding("blobs", &key))
            .is_some_and(|binding| binding.item_id != saved.id)
    {
        return Err(Failure("ready_mapping_mismatch"));
    }
    let item = engine
        .library
        .get(saved.id.clone())
        .await
        .map_err(|_| Failure("ready_mapping_mismatch"))?;
    if item.summary.id != saved.id
        || !item.summary.alive
        || item.summary.kind != ItemContentKind::File
        || item
            .summary
            .file
            .as_ref()
            .is_none_or(|file| file.hash != receipt.hash || file.size != receipt.size)
    {
        return Err(Failure("ready_revision_conflict"));
    }
    Record::read(&item.properties)
        .and_then(|record| record.check(&engine.source.source_id, &row))
        .map_err(|_| Failure("ready_mapping_mismatch"))?;
    Ok(saved.id)
}

pub(super) fn verify(store: FileStore, manifest: Manifest) -> Result<FileUse> {
    let lease = store.acquire_use().map_err(cas_failure)?;
    let path = store.ready_path(&manifest.hash).map_err(cas_failure)?;
    let file = path
        .symlink_metadata()
        .map_err(|_| Failure("ready_cas_missing"))?;
    if !file.is_file() || file.len() != manifest.size {
        return Err(Failure("ready_cas_integrity"));
    }
    Ok(lease)
}

pub(super) async fn record(
    owner: &Owner,
    space: ItemSpaceKey,
    id: String,
    fact: LocalFileFact,
    lease: FileUse,
) -> Result<(LocalFileState, bool)> {
    let (state, changed) = owner
        .storage_changed(move |store| {
            Box::pin(async move {
                // Keep the CAS release fence inside the actor through the revision-checked commit.
                let _lease = lease;
                let (state, changed) = store
                    .item_record_file_fact(&space, &id, &fact, false)
                    .await
                    .map_err(|_| weft_core::ConnectError::internal("local file fact"))?;
                Ok(((state, changed), changed))
            })
        })
        .await
        .map_err(|_| Failure("ready_record"))?;
    Ok((state.ok_or(Failure("ready_revision_conflict"))?, changed))
}

pub async fn run(
    options: &Options,
    engine: &Engine<'_>,
    owner: &Owner,
    summary: &mut Summary,
) -> Result<()> {
    let mut input = BufReader::new(
        input(&options.receipts)
            .await
            .map_err(|_| Failure("ready_receipts_open"))?,
    );
    let path = options.cas_root.clone();
    let store = tokio::task::spawn_blocking(move || open_cas(&path))
        .await
        .map_err(|_| Failure("ready_cas_root"))??;
    let mut line = Vec::new();
    loop {
        if engine.cancel.is_cancelled() {
            return Err(Failure("cancelled"));
        }
        line.clear();
        let mut bounded = (&mut input).take(MAX_LINE_BYTES as u64 + 1);
        let read = tokio::select! {
            biased;
            _ = engine.cancel.cancelled() => return Err(Failure("cancelled")),
            result = bounded.read_until(b'\n', &mut line) => result.map_err(|_| Failure("ready_receipts_read"))?,
        };
        if read == 0 {
            break;
        }
        summary.line += 1;
        if read > MAX_LINE_BYTES || line.last() != Some(&b'\n') {
            return Err(Failure("ready_receipt_line"));
        }
        let receipt: Adoption =
            serde_json::from_slice(&line).map_err(|_| Failure("ready_receipt_line"))?;
        let manifest = Manifest {
            hash: receipt.hash.clone(),
            size: receipt.size,
        };
        manifest
            .validate()
            .map_err(|_| Failure("ready_receipt_manifest"))?;
        let id = mapped_item(engine, &receipt).await?;
        let cas = store.clone();
        let lease = tokio::task::spawn_blocking(move || verify(cas, manifest))
            .await
            .map_err(|_| Failure("ready_cas_io"))??;
        engine.source.evidence()?;
        if engine.cancel.is_cancelled() {
            return Err(Failure("cancelled"));
        }
        let fact = LocalFileFact {
            hash: receipt.hash,
            size: receipt.size,
            status: LocalFileStatus::Ready,
            verified_bytes: receipt.size,
        };
        let (state, changed) = record(owner, engine.library.space(), id, fact, lease).await?;
        summary.last = Some(state);
        if changed {
            summary.changed += 1;
        } else {
            summary.already_ready += 1;
        }
    }
    if summary.line == 0 {
        return Err(Failure("ready_receipts_empty"));
    }
    engine.source.evidence()?;
    Ok(())
}
