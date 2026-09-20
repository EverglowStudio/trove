//! A bounded breadth-first scan retains one open directory and never follows directory entries
//! through symlinks. Every method runs on a blocking worker, including directory metadata checks.

use super::{Cancellation, IMPORT_BATCH_NODES, ImportError, MAX_DIRECTORY_IMPORT_ITEMS};
use std::{
    collections::{HashSet, VecDeque},
    fs::{self, Metadata, ReadDir},
    path::{Path, PathBuf},
    sync::Arc,
};
use weft_core::items::{ItemKind, MAX_ITEM_FILE_BYTES, MAX_ITEM_TITLE_BYTES};

pub(super) struct Node {
    pub path: PathBuf,
    pub parent: Option<PathBuf>,
    pub name: String,
    pub kind: ItemKind,
}

struct Directory {
    path: PathBuf,
    metadata: Metadata,
}

pub(super) struct Scanner {
    current: Option<(Directory, ReadDir)>,
    pending: VecDeque<Directory>,
    seen: HashSet<DirectoryId>,
    nodes: usize,
}

#[cfg(unix)]
type DirectoryId = (u64, u64);
#[cfg(not(unix))]
type DirectoryId = PathBuf;

impl Scanner {
    pub fn open(source: PathBuf, cancel: &Cancellation) -> Result<(Self, Node), ImportError> {
        cancel.check()?;
        let path = std::path::absolute(&source).map_err(|error| io(&source, error))?;
        // Remove trailing separators before symlink_metadata so a root symlink cannot be hidden
        // by a trailing slash. Components preserve parent traversal; no source data is rewritten.
        let path = path.components().collect::<PathBuf>();
        let metadata = fs::symlink_metadata(&path).map_err(|error| io(&path, error))?;
        if !metadata.is_dir() {
            return Err(ImportError::UnsupportedEntry { path });
        }
        let name = title(&path)?;
        let entries = fs::read_dir(&path).map_err(|error| io(&path, error))?;
        let identity = identity(&path, &metadata)?;
        let node = Node {
            path: path.clone(),
            parent: None,
            name,
            kind: ItemKind::Folder,
        };
        Ok((
            Self {
                current: Some((Directory { path, metadata }, entries)),
                pending: VecDeque::new(),
                seen: HashSet::from([identity]),
                nodes: 1,
            },
            node,
        ))
    }

    pub fn batch(mut self, cancel: &Cancellation) -> Result<(Self, Vec<Node>), ImportError> {
        cancel.check()?;
        let mut nodes = Vec::with_capacity(IMPORT_BATCH_NODES);
        if let Some((directory, _)) = &self.current {
            directory.check()?;
        }
        while nodes.len() < IMPORT_BATCH_NODES {
            cancel.check()?;
            if self.current.is_none() {
                let Some(directory) = self.pending.pop_front() else {
                    break;
                };
                directory.check()?;
                let entries =
                    fs::read_dir(&directory.path).map_err(|error| io(&directory.path, error))?;
                self.current = Some((directory, entries));
            }
            let (directory, entries) = self
                .current
                .as_mut()
                .ok_or(ImportError::Protocol("directory iterator missing"))?;
            let Some(entry) = entries.next() else {
                directory.check()?;
                self.current = None;
                continue;
            };
            let entry = entry.map_err(|error| io(&directory.path, error))?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| io(&path, error))?;
            let name = title(&path)?;
            let kind = if metadata.is_dir() {
                if !self.seen.insert(identity(&path, &metadata)?) {
                    return Err(ImportError::RepeatedDirectory { path });
                }
                self.pending.push_back(Directory {
                    path: path.clone(),
                    metadata,
                });
                ItemKind::Folder
            } else if metadata.is_file() {
                if metadata.len() > MAX_ITEM_FILE_BYTES {
                    return Err(ImportError::FileTooLarge {
                        path,
                        size: metadata.len(),
                    });
                }
                ItemKind::File
            } else {
                return Err(ImportError::UnsupportedEntry { path });
            };
            self.nodes += 1;
            if self.nodes > MAX_DIRECTORY_IMPORT_ITEMS {
                return Err(ImportError::Capacity);
            }
            nodes.push(Node {
                path,
                parent: Some(directory.path.clone()),
                name,
                kind,
            });
        }
        Ok((self, nodes))
    }
}

impl Directory {
    fn check(&self) -> Result<(), ImportError> {
        let current = fs::symlink_metadata(&self.path).map_err(|error| io(&self.path, error))?;
        if !current.is_dir()
            || identity(&self.path, &current)? != identity(&self.path, &self.metadata)?
            || current.modified().map_err(|error| io(&self.path, error))?
                != self
                    .metadata
                    .modified()
                    .map_err(|error| io(&self.path, error))?
        {
            return Err(ImportError::DirectoryChanged {
                path: self.path.clone(),
            });
        }
        Ok(())
    }
}

fn title(path: &Path) -> Result<String, ImportError> {
    let name = path
        .file_name()
        .ok_or_else(|| ImportError::InvalidName {
            path: path.to_owned(),
        })?
        .to_str()
        .ok_or_else(|| ImportError::NonUtf8Name {
            path: path.to_owned(),
        })?;
    if name.is_empty() || name.len() > MAX_ITEM_TITLE_BYTES || name.contains('\0') {
        return Err(ImportError::InvalidName {
            path: path.to_owned(),
        });
    }
    Ok(name.to_owned())
}

fn identity(path: &Path, metadata: &Metadata) -> Result<DirectoryId, ImportError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = path;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        fs::canonicalize(path).map_err(|error| io(path, error))
    }
}

fn io(path: &Path, error: std::io::Error) -> ImportError {
    ImportError::Io {
        path: path.to_owned(),
        error: Arc::new(error),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::{ImportError, title};
    use std::{ffi::OsString, os::unix::ffi::OsStringExt, path::PathBuf};

    #[test]
    fn title_rejects_non_utf8_name_and_preserves_original_path() {
        let path = PathBuf::from("source").join(OsString::from_vec(vec![b'n', 0xff]));

        match title(&path) {
            Err(ImportError::NonUtf8Name { path: rejected }) => assert_eq!(rejected, path),
            result => panic!("expected NonUtf8Name with the original path, got {result:?}"),
        }
    }

    #[test]
    fn title_preserves_valid_unicode_name() {
        let name = "资料 🦀.txt";
        let path = PathBuf::from("source").join(name);

        assert_eq!(title(&path).unwrap(), name);
    }
}
