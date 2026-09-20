//! Native directory imports commit bounded metadata batches after CAS verification.

mod scan;

use super::{ItemBatchReceipt, ItemFile, ItemKind, Library};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::BoxStream};
use std::{
    collections::HashMap,
    io,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use weft_core::{
    CancellationToken, ConnectError,
    files::FileError,
    items::{
        ApplyItems, ItemMutation, ItemRef, ItemSpaceKey, LocalFileStatus, MAX_ITEM_COMMAND_BYTES,
        MAX_ITEM_MUTATIONS,
    },
    managed_files::{ManagedFileError, ManagedFiles},
    service::Owner,
};

pub const IMPORT_BATCH_NODES: usize = 64;
/// Maximum source Items per legacy directory import, including its root; not a library limit.
pub const MAX_DIRECTORY_IMPORT_ITEMS: usize = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImportPhase {
    Running,
    Complete,
    Cancelled,
    Failed,
}

/// Coalescing progress counts committed metadata separately from verified local availability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportProgress {
    pub phase: ImportPhase,
    pub root_id: Option<String>,
    pub committed_batches: usize,
    pub committed_items: usize,
    pub ready_files: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportedItem {
    /// Relative to the selected source directory; the root has an empty relative path.
    pub relative_path: PathBuf,
    pub item_id: String,
    pub kind: ItemKind,
    pub file: Option<ItemFile>,
    pub local_ready: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportBatch {
    pub command_id: String,
    pub receipt: ItemBatchReceipt,
    pub items: Vec<ImportedItem>,
}

/// Always returned by wait, including cancellation and failures after committed batches.
/// Source files and unreferenced CAS blobs are never removed or rolled back.
#[derive(Clone, Debug)]
pub struct ImportReport {
    pub source: PathBuf,
    pub phase: ImportPhase,
    pub root_id: Option<String>,
    pub committed_items: usize,
    pub ready_files: usize,
    pub batches: Vec<ImportBatch>,
    pub error: Option<ImportError>,
}

impl ImportReport {
    pub fn progress(&self) -> ImportProgress {
        ImportProgress {
            phase: self.phase,
            root_id: self.root_id.clone(),
            committed_batches: self.batches.len(),
            committed_items: self.committed_items,
            ready_files: self.ready_files,
        }
    }
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum ImportError {
    #[error("directory import cancelled")]
    Cancelled,
    #[error("unsupported directory entry: {path:?}")]
    UnsupportedEntry { path: PathBuf },
    #[error("directory entry name is not UTF-8: {path:?}")]
    NonUtf8Name { path: PathBuf },
    #[error("directory entry has no usable Item title: {path:?}")]
    InvalidName { path: PathBuf },
    #[error("file size cannot be represented in storage ({size} bytes): {path:?}")]
    FileTooLarge { path: PathBuf, size: u64 },
    #[error("directory changed during import: {path:?}")]
    DirectoryChanged { path: PathBuf },
    #[error("directory was encountered more than once: {path:?}")]
    RepeatedDirectory { path: PathBuf },
    #[error("directory import exceeds its item or command capacity")]
    Capacity,
    #[error("filesystem operation failed for {path:?}: {error}")]
    Io {
        path: PathBuf,
        #[source]
        error: Arc<io::Error>,
    },
    #[error("CAS import failed for {path:?}: {error}")]
    File {
        path: PathBuf,
        #[source]
        error: Arc<ManagedFileError>,
    },
    #[error("Item metadata operation failed: {0}")]
    Metadata(#[source] ConnectError),
    #[error("local file verification failed for {item_id}: {error}")]
    LocalReady {
        item_id: String,
        #[source]
        error: ConnectError,
    },
    #[error("invalid Item operation result: {0}")]
    Protocol(&'static str),
    #[error("directory import worker stopped")]
    WorkerStopped,
}

/// Owns observation and explicit cancellation. Dropping the handle, wait future or stream only
/// detaches that observer; accepted work continues until completion or a cancellation boundary.
pub struct DirectoryImport {
    stop: CancellationToken,
    progress: watch::Receiver<ImportProgress>,
    done: BoxFuture<'static, ImportReport>,
}

impl DirectoryImport {
    pub fn cancel(&self) {
        self.stop.cancel();
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Independent typed snapshots, terminating after the final phase. Progress is not a receipt;
    /// wait returns the exact committed batch receipts and item/path mapping.
    pub fn states(&self) -> BoxStream<'static, ImportProgress> {
        futures::stream::unfold(
            (Some(self.progress.clone()), true),
            |(receiver, first)| async move {
                let mut receiver = receiver?;
                if !first && receiver.changed().await.is_err() {
                    return None;
                }
                let value = receiver.borrow_and_update().clone();
                let next = (value.phase == ImportPhase::Running).then_some(receiver);
                Some((value, (next, false)))
            },
        )
        .boxed()
    }

    /// Cancellation never abandons started filesystem work or a submitted metadata transaction.
    pub async fn wait(self) -> ImportReport {
        self.done.await
    }
}

impl Library {
    /// Import a new root folder under parent (or as a graph root), preserving every empty folder
    /// and relative parent/child edge. This requires local() and an attached native CAS.
    pub fn import_directory(
        &self,
        source: impl AsRef<Path>,
        parent: Option<String>,
    ) -> Result<DirectoryImport, ConnectError> {
        let owner = self.owner.clone().ok_or_else(|| {
            ConnectError::failed_precondition("directory import requires a local Library")
        })?;
        let files = owner.files()?;
        let stop = CancellationToken::new();
        let cancel = Cancellation {
            requested: stop.clone(),
            owner: owner.lifetime(),
            client: self.client.lifetime(),
        };
        let source = source.as_ref().to_owned();
        let report = Arc::new(Mutex::new(ImportReport {
            source: source.clone(),
            phase: ImportPhase::Running,
            root_id: None,
            committed_items: 0,
            ready_files: 0,
            batches: Vec::new(),
            error: None,
        }));
        let (updates, progress) = watch::channel(report.lock().unwrap().progress());
        let mut importer = Importer {
            owner,
            files,
            space: self.space(),
            parent,
            cancel,
            operation: uuid::Uuid::new_v4().to_string(),
            directories: HashMap::new(),
            root_path: source.clone(),
            report: report.clone(),
            updates: updates.clone(),
        };
        let completed = report.clone();
        let terminal = updates.clone();
        let task = weft_core::spawn(async move {
            let result = AssertUnwindSafe(importer.run(source))
                .catch_unwind()
                .await
                .unwrap_or(Err(ImportError::WorkerStopped));
            finish(&completed, &terminal, result);
        });
        let done = async move {
            if task.wait().await.is_err() {
                finish(&report, &updates, Err(ImportError::WorkerStopped));
            }
            report.lock().unwrap().clone()
        }
        .boxed();
        Ok(DirectoryImport {
            stop,
            progress,
            done,
        })
    }
}

fn finish(
    report: &Mutex<ImportReport>,
    updates: &watch::Sender<ImportProgress>,
    result: Result<(), ImportError>,
) {
    let progress = {
        let mut report = report.lock().unwrap();
        report.phase = match &result {
            Ok(()) => ImportPhase::Complete,
            Err(ImportError::Cancelled) => ImportPhase::Cancelled,
            Err(_) => ImportPhase::Failed,
        };
        report.error = result.err();
        report.progress()
    };
    updates.send_replace(progress);
}

#[derive(Clone)]
struct Cancellation {
    requested: CancellationToken,
    owner: CancellationToken,
    client: CancellationToken,
}

impl Cancellation {
    fn check(&self) -> Result<(), ImportError> {
        if self.requested.is_cancelled() || self.owner.is_cancelled() || self.client.is_cancelled()
        {
            Err(ImportError::Cancelled)
        } else {
            Ok(())
        }
    }
}

struct Importer {
    owner: Arc<Owner>,
    files: Arc<ManagedFiles>,
    space: ItemSpaceKey,
    parent: Option<String>,
    cancel: Cancellation,
    operation: String,
    directories: HashMap<PathBuf, String>,
    root_path: PathBuf,
    report: Arc<Mutex<ImportReport>>,
    updates: watch::Sender<ImportProgress>,
}

struct PreparedNode {
    node: scan::Node,
    file: Option<ItemFile>,
}

impl Importer {
    async fn run(&mut self, source: PathBuf) -> Result<(), ImportError> {
        self.cancel.check()?;
        let cancel = self.cancel.clone();
        let (mut scanner, root) =
            tokio::task::spawn_blocking(move || scan::Scanner::open(source, &cancel))
                .await
                .map_err(|_| ImportError::WorkerStopped)??;
        self.root_path = root.path.clone();
        self.report.lock().unwrap().source = root.path.clone();
        self.cancel.check()?;
        self.commit(vec![PreparedNode {
            node: root,
            file: None,
        }])
        .await?;
        loop {
            self.cancel.check()?;
            let cancel = self.cancel.clone();
            let (next, nodes) = tokio::task::spawn_blocking(move || scanner.batch(&cancel))
                .await
                .map_err(|_| ImportError::WorkerStopped)??;
            scanner = next;
            if nodes.is_empty() {
                break;
            }
            let mut prepared = Vec::with_capacity(nodes.len());
            for node in nodes {
                self.cancel.check()?;
                let file = if node.kind == ItemKind::File {
                    // The runtime owns the scan; signal cancellation and still await its cleanup.
                    let operation_stop = CancellationToken::new();
                    let importing = self
                        .files
                        .import_file_cancellable(&node.path, operation_stop.clone());
                    tokio::pin!(importing);
                    let result = tokio::select! {
                        biased;
                        _ = self.cancel.requested.cancelled() => {
                            operation_stop.cancel();
                            importing.await
                        },
                        _ = self.cancel.owner.cancelled() => {
                            operation_stop.cancel();
                            importing.await
                        },
                        _ = self.cancel.client.cancelled() => {
                            operation_stop.cancel();
                            importing.await
                        },
                        result = &mut importing => result,
                    };
                    let manifest = result.map_err(|error| match error {
                        ManagedFileError::Closed | ManagedFileError::File(FileError::Cancelled) => {
                            ImportError::Cancelled
                        }
                        error => ImportError::File {
                            path: node.path.clone(),
                            error: Arc::new(error),
                        },
                    })?;
                    Some(ItemFile {
                        hash: manifest.hash,
                        size: manifest.size,
                        media_type: "application/octet-stream".into(),
                    })
                } else {
                    None
                };
                prepared.push(PreparedNode { node, file });
            }
            self.cancel.check()?;
            self.commit(prepared).await?;
        }
        self.cancel.check()
    }

    async fn commit(&mut self, nodes: Vec<PreparedNode>) -> Result<(), ImportError> {
        let mut mutations = Vec::with_capacity(nodes.len() * 2);
        let mut local: HashMap<PathBuf, String> = HashMap::new();
        for (index, node) in nodes.iter().enumerate() {
            let temp_id = format!("item-{index}");
            mutations.push(ItemMutation::Create {
                temp_id: temp_id.clone(),
                kind: node.node.kind,
                title: node.node.name.clone(),
                properties: Default::default(),
                file: node.file.clone(),
            });
            let parent = match &node.node.parent {
                Some(path) => Some(if let Some(id) = local.get(path) {
                    ItemRef::Temp(id.clone())
                } else {
                    ItemRef::Id(self.directories.get(path).cloned().ok_or(
                        ImportError::Protocol("parent has no committed or earlier temporary ID"),
                    )?)
                }),
                None => self.parent.clone().map(ItemRef::Id),
            };
            if let Some(parent) = parent {
                mutations.push(ItemMutation::Link {
                    order: weft_core::items::ItemOrderTarget::End,
                    temp_id: format!("edge-{index}"),
                    parent,
                    child: ItemRef::Temp(temp_id.clone()),
                    name: node.node.name.clone(),
                    properties: Default::default(),
                });
            }
            local.insert(node.node.path.clone(), temp_id);
        }
        let batch_index = self.report.lock().unwrap().batches.len();
        let command_id = format!("import-{}-{batch_index}", self.operation);
        let request = ApplyItems {
            space: self.space.clone(),
            command_id: command_id.clone(),
            expected_version: None,
            mutations,
        };
        let payload = serde_json::to_vec(&(
            &request.space,
            &request.command_id,
            &request.expected_version,
            &request.mutations,
        ))
        .map_err(|_| ImportError::Protocol("mutation serialization failed"))?;
        if request.mutations.len() > MAX_ITEM_MUTATIONS || payload.len() > MAX_ITEM_COMMAND_BYTES {
            return Err(ImportError::Capacity);
        }
        self.cancel.check()?;
        // Do not select cancellation against an accepted transaction: its durable receipt must
        // enter the report even if cancellation happens during commit.
        let result = self
            .owner
            .item_apply(request)
            .await
            .map_err(ImportError::Metadata)?;
        if !result.receipt.durable || !result.receipt.applied {
            return Err(ImportError::Protocol(
                "local mutation was not durably applied",
            ));
        }
        let mut items = Vec::with_capacity(nodes.len());
        for (index, node) in nodes.iter().enumerate() {
            let id = result
                .created_items
                .get(&format!("item-{index}"))
                .cloned()
                .ok_or(ImportError::Protocol("created Item ID missing"))?;
            if node.node.kind == ItemKind::Folder {
                self.directories.insert(node.node.path.clone(), id.clone());
            }
            items.push(ImportedItem {
                relative_path: node
                    .node
                    .path
                    .strip_prefix(&self.root_path)
                    .map_err(|_| ImportError::Protocol("entry outside source root"))?
                    .to_owned(),
                item_id: id,
                kind: node.node.kind,
                file: node.file.clone(),
                local_ready: false,
            });
        }
        let files = items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                item.file
                    .clone()
                    .map(|file| (index, item.item_id.clone(), file))
            })
            .collect::<Vec<_>>();
        let progress = {
            let mut report = self.report.lock().unwrap();
            if report.root_id.is_none() {
                report.root_id = items.first().map(|item| item.item_id.clone());
            }
            report.committed_items += items.len();
            report.batches.push(ImportBatch {
                command_id,
                receipt: result.receipt,
                items,
            });
            report.progress()
        };
        self.updates.send_replace(progress);
        // Drain the committed batch's local verification even on explicit cancellation. A failure
        // leaves all committed metadata in the report and prevents a Complete result.
        for (index, item_id, file) in files {
            let state = self
                .owner
                .item_mark_local_ready(self.space.clone(), item_id.clone())
                .await
                .map_err(|error| ImportError::LocalReady {
                    item_id: item_id.clone(),
                    error,
                })?;
            if state.item_id != item_id
                || state.hash != file.hash
                || state.status != LocalFileStatus::Ready
                || state.verified_bytes != file.size
            {
                return Err(ImportError::Protocol(
                    "local Ready does not match the imported blob",
                ));
            }
            let progress = {
                let mut report = self.report.lock().unwrap();
                report.batches[batch_index].items[index].local_ready = true;
                report.ready_files += 1;
                report.progress()
            };
            self.updates.send_replace(progress);
        }
        Ok(())
    }
}
