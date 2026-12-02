//! Audit both referenced bodies and physical names without mutating the CAS.
use super::{BATCH_BYTES, BATCH_TIME, Finding, PAGE, Progress, ReportEntry, hex};
use crate::{Error, ManagementStore, Result};
use std::{collections::BTreeMap, fs, io, os::unix::fs::MetadataExt, path::Path, time::Instant};
use trove_core::library::{ItemFilter, ItemQuery, ItemQueryScope, Library};
use weft_core::{
    CancellationToken,
    files::{FileError, FileStore, Manifest},
};

pub(super) struct Object {
    pub hash: String,
    pub expected_size: Option<u64>,
    pub referenced: bool,
}

pub(super) async fn references(
    library: &Library,
    after: String,
) -> Result<(Vec<Object>, String, bool)> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter::default().into(),
                order: Vec::new(),
            },
            after,
            PAGE,
        )
        .await
        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
    let mut files = BTreeMap::new();
    for entry in page.entries {
        if let Some(file) = entry.item.file {
            if files
                .insert(file.hash, file.size)
                .is_some_and(|size| size != file.size)
            {
                return Err(Error::Evidence("conflicting sizes for one content hash"));
            }
        }
    }
    Ok((
        files
            .into_iter()
            .map(|(hash, size)| Object {
                hash,
                expected_size: Some(size),
                referenced: true,
            })
            .collect(),
        page.through,
        !page.has_more,
    ))
}

impl ManagementStore {
    pub(super) async fn is_referenced(&self, hash: &str) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            weft_storage::lock_file_lifecycle(&tx).await?;
            let items =
                match weft_storage::Store::item_file_obligations_in_transaction(&tx, hash, PAGE)
                    .await
                {
                    Ok(items) => items,
                    Err(weft_storage::items::ItemError::Capacity) => return Ok(true),
                    Err(error) => return Err(weft_ingest::jobs::JobError::from(error).into()),
                };
            if !items.items.is_empty()
                || !items.local.is_empty()
                || weft_mount_catalog::CatalogStore::derived_file_in_use(&tx, hash).await?
                || self.capture_retains_file_in_transaction(&tx, hash).await?
                || self
                    .first_retention_in_transaction(&tx, hash)
                    .await?
                    .is_some()
            {
                return Ok(true);
            }
            match weft_ingest::jobs::JobStore::file_obligations_in_transaction(&tx, hash, PAGE)
                .await
            {
                Ok(jobs) => Ok(!jobs.targets.is_empty()
                    || !jobs.publications.is_empty()
                    || !jobs.unresolved_jobs.is_empty()),
                Err(weft_ingest::jobs::JobError::Capacity) => Ok(true),
                Err(error) => Err(error.into()),
            }
        }
        .await;
        crate::store::finish(tx, result).await
    }
}

/// Page canonical CAS names in shard order. Read only existing directories and
/// keep at most one result page in memory even when a shard is large.
pub(super) fn physical(
    root: &Path,
    after: &str,
    cancel: &CancellationToken,
) -> Result<(Vec<Object>, String, bool)> {
    use std::collections::BTreeSet;
    let start = if after.is_empty() {
        ""
    } else {
        after.get(..4).ok_or(Error::Schema)?
    };
    let objects = root.join("objects");
    let manifests = root.join("manifests");
    let first: BTreeSet<_> = directories(&objects)?
        .into_iter()
        .chain(directories(&manifests)?)
        .collect();
    let mut results = BTreeMap::new();
    let mut seen_shards = 0;
    for prefix in first
        .into_iter()
        .filter(|prefix| start.starts_with(prefix.as_str()) || prefix.as_str() > start)
    {
        let left = objects.join(&prefix);
        let right = manifests.join(&prefix);
        let second: BTreeSet<_> = directories(&left)?
            .into_iter()
            .chain(directories(&right)?)
            .collect();
        for suffix in second {
            if cancel.is_cancelled() {
                return Err(Error::Closed);
            }
            let shard = format!("{prefix}{suffix}");
            if shard.as_str() < start {
                continue;
            }
            if seen_shards >= 32 {
                return Ok((into_objects(results), shard, false));
            }
            seen_shards += 1;
            for (path, is_object) in [(left.join(&suffix), true), (right.join(&suffix), false)] {
                let Some(entries) = open_directory(&path)? else {
                    continue;
                };
                for entry in entries {
                    if cancel.is_cancelled() {
                        return Err(Error::Closed);
                    }
                    let entry = entry?;
                    let name = entry.file_name();
                    let Some(name) = name
                        .to_str()
                        .filter(|name| hex(name) && name.starts_with(&shard) && *name > after)
                    else {
                        continue;
                    };
                    let size = is_object
                        .then(|| entry.metadata().map(|meta| meta.size()))
                        .transpose()?;
                    let value = results.entry(name.to_owned()).or_insert(size);
                    if value.is_none() {
                        *value = size;
                    }
                    if results.len() > PAGE as usize + 1 {
                        results.pop_last();
                    }
                }
            }
            if results.len() > PAGE as usize {
                results.pop_last();
                let cursor = results.last_key_value().ok_or(Error::Schema)?.0.clone();
                return Ok((into_objects(results), cursor, false));
            }
        }
    }
    Ok((into_objects(results), String::new(), true))
}

fn open_directory(path: &Path) -> Result<Option<fs::ReadDir>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(Some(fs::read_dir(path)?)),
        Ok(_) => Err(Error::Evidence("CAS inventory directory is an alias")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn directories(path: &Path) -> Result<Vec<String>> {
    let Some(entries) = open_directory(path)? else {
        return Ok(Vec::new());
    };
    let mut names = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(name) = name.to_str().filter(|name| {
            name.len() == 2
                && name
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }) {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

fn into_objects(objects: BTreeMap<String, Option<u64>>) -> Vec<Object> {
    objects
        .into_iter()
        .map(|(hash, size)| Object {
            hash,
            expected_size: size,
            referenced: false,
        })
        .collect()
}

pub(super) struct Verified {
    pub entries: Vec<ReportEntry>,
    pub checked: u32,
    pub last_hash: Option<String>,
}

pub(super) fn verify(
    store: &FileStore,
    objects: Vec<Object>,
    progress: &mut Progress,
    input: &str,
    cancel: &CancellationToken,
) -> Result<Option<Verified>> {
    let start = Instant::now();
    let total = objects.len();
    let mut entries = Vec::new();
    let mut last_hash = None;
    let mut checked = 0;
    let mut attempted = 0u64;
    for object in objects {
        if checked > 0
            && (start.elapsed() >= BATCH_TIME
                || attempted.saturating_add(object.expected_size.unwrap_or_default()) > BATCH_BYTES)
        {
            break;
        }
        let outcome = store.inspect_object(&object.hash, object.expected_size, cancel);
        let (size, finding) = match outcome {
            Ok(Manifest { size, .. }) => {
                progress.bytes = progress.bytes.saturating_add(size);
                (
                    Some(size),
                    (!object.referenced).then_some((Finding::PossibleOrphan, "no_known_reference")),
                )
            }
            Err(FileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => (
                object.expected_size,
                Some((
                    if object.referenced {
                        Finding::Missing
                    } else {
                        Finding::Corrupt
                    },
                    "body_or_manifest_missing",
                )),
            ),
            Err(FileError::Cancelled | FileError::Busy) => break,
            Err(FileError::Integrity(_) | FileError::Invalid(_)) => (
                object.expected_size,
                Some((Finding::Corrupt, "invalid_body_or_manifest")),
            ),
            Err(_) => return Err(Error::Evidence("CAS verification I/O failed")),
        };
        progress.processed += 1;
        attempted = attempted.saturating_add(size.unwrap_or_default());
        checked += 1;
        last_hash = Some(object.hash.clone());
        if let Some((finding, reason)) = finding {
            match finding {
                Finding::Missing => progress.missing += 1,
                Finding::Corrupt => progress.corrupt += 1,
                Finding::PossibleOrphan => progress.orphan_candidates += 1,
                _ => {}
            }
            entries.push(ReportEntry {
                key: format!("{}/cas/{}", progress.id, object.hash),
                step: progress.id.clone(),
                hash: object.hash,
                size,
                finding,
                input: input.into(),
                reason: Some(reason.into()),
            });
        }
    }
    Ok((checked != 0 || total == 0).then_some(Verified {
        entries,
        checked,
        last_hash,
    }))
}
