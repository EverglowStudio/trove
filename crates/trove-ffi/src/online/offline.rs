//! Save the selected revision through its existing media session. No second
//! resolver, transport or credential path is involved.

use super::TroveOnlinePlayback;
use super::tracks::Tracks;
use crate::{LibraryError, LibraryMediaOpenTarget, TroveLibrary};
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};
use trove_core::library::media::MediaFileRole;
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, catalog::FILE_TYPE};
use trove_management::scratch::{DEFAULT_SAFETY_MARGIN_BYTES, probe_verified_volume};
use weft_core::{
    files::{FileError, MAX_FILE_SIZE, Manifest, OwnedFileWriter},
    items::LocalFileStatus,
    managed_files::{ManagedFileError, ManagedFiles},
    task::Owned,
};
use weft_media::{
    CancellationToken, DOWNLOAD_WINDOW_BYTES, MediaSession, ResourceKind, ResourceLease,
    WorkPriority,
};

type Outcome = Result<LibraryMediaOpenTarget, LibraryError>;

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveOfflineDownload {
    job: Owned<Outcome>,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveOfflineDownload {
    /// Cooperative until Item publication begins. Always await wait() for the
    /// actual outcome, including when cancellation races the commit.
    pub fn cancel(&self) {
        self.job.shutdown();
    }

    /// Multiple observers see the same immutable target after cleanup.
    pub async fn wait(&self) -> Result<LibraryMediaOpenTarget, LibraryError> {
        self.job.wait().await
    }
}

impl Drop for TroveOfflineDownload {
    fn drop(&mut self) {
        self.job.shutdown();
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    /// Pass the returned target from wait() to TroveLibrary::open_media_target.
    pub fn download_offline(
        &self,
        title: String,
    ) -> Result<Arc<TroveOfflineDownload>, LibraryError> {
        // All Apple slices share the same generated Swift API. Deny device
        // storage here, before allocating an operation slot or opening a file.
        if cfg!(target_os = "tvos") {
            return Err(LibraryError::Unsupported);
        }
        let permit = self
            .authority
            .0
            .try_read()
            .map_err(|_| LibraryError::Closed)?;
        if *permit || self.library.is_closed() {
            return Err(LibraryError::Closed);
        }
        if self.is_local() || self.library.is_remote_media() || self.library.native_host().is_none()
        {
            return Err(LibraryError::Unsupported);
        }
        if title.trim().is_empty() || title.len() > 1024 || title.chars().any(char::is_control) {
            return Err(LibraryError::InvalidInput);
        }
        let session = self.media.inner.clone();
        let state = session.snapshot();
        if state.source.size == 0 || state.source.size > MAX_FILE_SIZE {
            return Err(LibraryError::InvalidInput);
        }
        // Hold an operation slot across disk writes and publication, even in
        // the gaps between reads. Closing the session must drain this worker.
        let lease = session.reserve_resource(
            state.generation,
            ResourceKind::Compressed,
            1,
            WorkPriority::AdjacentPrefetch,
        )?;
        let withdrawn = lease.cancellation();
        let closing = self.library.media_stop();
        let stop = CancellationToken::new();
        let save = Save {
            library: self.library.clone(),
            session,
            clip: self.progress.clip_id.clone(),
            size: state.source.size,
            title,
            tracks: self.tracks.clone(),
            stop: stop.clone(),
            lease,
        };
        let job = Owned::spawn(
            stop.clone(),
            async move {
                let work = save.run();
                tokio::pin!(work);
                tokio::select! {
                    biased;
                    _ = closing.cancelled() => {
                        stop.cancel();
                        work.await
                    }
                    _ = withdrawn.cancelled() => {
                        stop.cancel();
                        work.await
                    }
                    result = &mut work => result,
                }
            },
            || Err(LibraryError::Worker),
        );
        Ok(Arc::new(TroveOfflineDownload { job }))
    }
}

struct Save {
    library: Arc<TroveLibrary>,
    session: Arc<MediaSession>,
    clip: String,
    size: u64,
    title: String,
    tracks: Arc<Tracks>,
    stop: CancellationToken,
    lease: ResourceLease,
}

impl Save {
    async fn run(self) -> Outcome {
        check_stop(&self.stop)?;
        let host = self
            .library
            .native_host()
            .ok_or(LibraryError::Unsupported)?
            .files();
        let root = host.root().to_owned();
        let cas = host.cas_root().to_owned();
        let bytes = self.size;
        let files = host.files();
        let writer = files.clone();
        let staged = blocking(move || Staged::create(&root, &cas, bytes, &writer)).await?;
        let staged = copy(
            staged,
            &self.session,
            self.lease.generation(),
            self.size,
            &self.stop,
        )
        .await?;
        self.lease.ensure_current()?;
        check_stop(&self.stop)?;

        let media_type = staged.media_type;
        // Keep reclamation excluded through both the handoff and durable ownership.
        let _file_use = files.acquire_use().await.map_err(storage)?;
        let manifest = staged.seal(&files, &self.stop).await?;
        if manifest.size != self.size {
            return Err(LibraryError::Integrity);
        }
        self.lease.ensure_current()?;
        check_stop(&self.stop)?;

        let mut companions = Vec::new();
        if let Some(subtitle) = &self.tracks.subtitle {
            companions.push((
                MediaFileRole::Subtitle,
                "srt",
                "application/x-subrip",
                subtitle.clone(),
            ));
        }
        {
            let timeline = self.tracks.timeline.lock().await;
            if !timeline
                .range(&self.clip, 0, u64::MAX)
                .map_err(|_| LibraryError::Integrity)?
                .is_empty()
            {
                let saved = timeline.to_json().map_err(|_| LibraryError::Integrity)?;
                companions.push((
                    MediaFileRole::Timeline,
                    "json",
                    "application/vnd.trove.timeline+json",
                    Arc::new(saved),
                ));
            }
        }
        let mut ready = Vec::new();
        for (role, suffix, mime, body) in companions {
            let root = host.root().to_owned();
            let cas = host.cas_root().to_owned();
            let expected = body.len() as u64;
            let writer = files.clone();
            let stop = self.stop.clone();
            let stage = blocking(move || {
                let mut temp = Staged::create(&root, &cas, expected, &writer)?;
                temp.write(&body, &stop)?;
                Ok(temp)
            })
            .await?;
            let part = stage.seal(&files, &self.stop).await?;
            if part.size != expected {
                return Err(LibraryError::Integrity);
            }
            ready.push((role, suffix, mime, part));
        }
        self.lease.ensure_current()?;
        check_stop(&self.stop)?;
        // No cancellation after the first durable mutation. Keep the old
        // selection intact until every new file has a verified local owner.
        let mut subtitle = None;
        let mut timeline = None;
        for (role, suffix, mime, part) in ready {
            let target = self
                .publish(
                    role,
                    part,
                    format!("{}.{}", self.title, suffix),
                    mime.into(),
                )
                .await?;
            match role {
                MediaFileRole::Subtitle => subtitle = Some(target.item_id),
                MediaFileRole::Timeline => timeline = Some(target.item_id),
                MediaFileRole::Primary => return Err(LibraryError::Integrity),
            }
        }
        let video = self
            .publish(
                MediaFileRole::Primary,
                manifest,
                self.title.clone(),
                media_type.into(),
            )
            .await?;
        self.library
            .core_library()
            .0
            .media()
            .bind_offline_files(
                &self.clip,
                &video.item_id,
                subtitle.as_deref(),
                timeline.as_deref(),
            )
            .await?;
        Ok(video)
    }

    async fn publish(
        &self,
        role: MediaFileRole,
        manifest: weft_core::files::Manifest,
        title: String,
        media_type: String,
    ) -> Outcome {
        let host = self
            .library
            .native_host()
            .ok_or(LibraryError::Unsupported)?
            .files();
        let library = self.library.core_library().0;
        let file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: media_type.clone(),
        };
        let created = library
            .apply(
                format!("offline-{role:?}-{}-{}", self.clip, manifest.hash),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: title.clone(),
                    properties: Default::default(),
                    file: Some(file),
                }],
            )
            .await?;
        if !created.receipt.applied || !created.receipt.durable {
            return Err(LibraryError::Storage);
        }
        let item_id = created
            .created_items
            .get("file")
            .cloned()
            .ok_or(LibraryError::Integrity)?;
        let ready = host
            .owner()
            .item_mark_local_ready(library.space(), item_id.clone())
            .await?;
        if ready.item_id != item_id
            || ready.status != LocalFileStatus::Ready
            || ready.hash != manifest.hash
            || ready.verified_bytes != manifest.size
        {
            return Err(LibraryError::Integrity);
        }
        Ok(LibraryMediaOpenTarget {
            item_id,
            entry_id: String::new(),
            display_name: title,
            expected_hash: manifest.hash,
            expected_size: manifest.size,
            media_type,
        })
    }
}

async fn copy(
    staged: Staged,
    session: &MediaSession,
    generation: u64,
    size: u64,
    stop: &CancellationToken,
) -> Result<Staged, LibraryError> {
    let fetch = |offset: u64| {
        let count = (size - offset).min(DOWNLOAD_WINDOW_BYTES as u64) as usize;
        session.read_for_download(generation, offset, count)
    };
    check_stop(stop)?;
    let mut buffer = fetch(0)?.wait_drained(stop).await?;
    // Keep the recovery name alive through both halves of join!, even
    // when the disk writer returns an error before the source drains.
    let Staged {
        mut writer,
        scratch,
        ..
    } = staged;
    let media_type = container(buffer.bytes()?);
    let mut offset = 0;
    loop {
        check_stop(stop)?;
        offset += buffer.len() as u64;
        let writing = stop.clone();
        let write = blocking(move || {
            writer
                .write(buffer.bytes()?, &writing)
                .map_err(|e| storage(e.into()))?;
            Ok(writer)
        });
        if offset == size {
            return Ok(Staged {
                writer: write.await?,
                media_type,
                scratch,
            });
        }
        // One outstanding request. The previous window stays charged until
        // its writer finishes, including on a failed or withdrawn next read.
        let next = fetch(offset)?;
        let persist = async {
            let result = write.await;
            if result.is_err() {
                stop.cancel();
            }
            result
        };
        let (written, fetched) = tokio::join!(persist, next.wait_drained(stop));
        writer = written?;
        buffer = fetched?;
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, LibraryError> + Send + 'static,
) -> Result<T, LibraryError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| LibraryError::Worker)?
}

fn container(bytes: &[u8]) -> &'static str {
    if bytes.get(4..8) == Some(b"ftyp") {
        "video/mp4"
    } else if bytes.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        if bytes.windows(4).take(256).any(|w| w == b"webm") {
            "video/webm"
        } else {
            "video/x-matroska"
        }
    } else if [0, 188, 376].iter().all(|i| bytes.get(*i) == Some(&0x47)) {
        "video/mp2t"
    } else {
        "application/octet-stream"
    }
}

struct Staged {
    media_type: &'static str,
    writer: OwnedFileWriter,
    scratch: Scratch,
}

impl Staged {
    fn create(
        root: &Path,
        cas: &Path,
        size: u64,
        files: &ManagedFiles,
    ) -> Result<Self, LibraryError> {
        require_capacity(root, cas, size)?;
        let dir = root.join(format!(".offline-{}", uuid::Uuid::now_v7()));
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(io_error)?;
        let scratch = Scratch(dir.join("video.part"));
        let writer = files.create_owned_file(&scratch.0, size).map_err(storage)?;
        // The recovery name may become a hard link to the published blob.
        // Only the already-open private writer has write access from here.
        fs::set_permissions(&scratch.0, fs::Permissions::from_mode(0o400)).map_err(io_error)?;
        Ok(Self {
            media_type: "application/octet-stream",
            writer,
            scratch,
        })
    }

    fn write(&mut self, body: &[u8], stop: &CancellationToken) -> Result<(), LibraryError> {
        self.writer.write(body, stop).map_err(|e| storage(e.into()))
    }

    async fn seal(
        self,
        files: &ManagedFiles,
        stop: &CancellationToken,
    ) -> Result<Manifest, LibraryError> {
        let Self {
            writer, scratch, ..
        } = self;
        let cas = files.store().root().to_owned();
        let finish_stop = stop.clone();
        let owned = blocking(move || {
            require_space(&cas, 0)?;
            writer.finish(&finish_stop).map_err(|e| storage(e.into()))
        })
        .await?;
        let result = files
            .seal_owned_stream_cancellable(owned, stop.clone())
            .await;
        let removed = blocking(move || scratch.remove()).await;
        let manifest = result.map_err(storage)?;
        removed?;
        Ok(manifest)
    }
}

// Only a fresh private recovery name is removed, after the owned writer or
// sealed candidate drops. Never reopen a possible CAS hard link for writing.
struct Scratch(PathBuf);
impl Scratch {
    fn remove(mut self) -> Result<(), LibraryError> {
        fs::remove_file(&self.0).map_err(io_error)?;
        fs::remove_dir(self.0.parent().unwrap()).map_err(io_error)?;
        self.0.clear();
        Ok(())
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        if let Some(parent) = self.0.parent() {
            let _ = fs::remove_file(&self.0);
            let _ = fs::remove_dir(parent);
        }
    }
}

fn require_capacity(root: &Path, cas: &Path, size: u64) -> Result<(), LibraryError> {
    let same = root.metadata().map_err(io_error)?.dev() == cas.metadata().map_err(io_error)?.dev();
    require_space(
        root,
        if same {
            size.checked_mul(2).ok_or(LibraryError::Busy)?
        } else {
            size
        },
    )?;
    if !same {
        require_space(cas, size)?;
    }
    Ok(())
}

fn require_space(path: &Path, bytes: u64) -> Result<(), LibraryError> {
    let (available, _) = probe_verified_volume(path).ok_or(LibraryError::Storage)?;
    if available.saturating_sub(DEFAULT_SAFETY_MARGIN_BYTES) < bytes {
        return Err(LibraryError::Busy);
    }
    Ok(())
}

fn check_stop(stop: &CancellationToken) -> Result<(), LibraryError> {
    if stop.is_cancelled() {
        Err(LibraryError::Cancelled)
    } else {
        Ok(())
    }
}

fn storage(error: ManagedFileError) -> LibraryError {
    match error {
        ManagedFileError::Closed => LibraryError::Closed,
        ManagedFileError::Capacity | ManagedFileError::File(FileError::Busy) => LibraryError::Busy,
        ManagedFileError::File(FileError::Cancelled) => LibraryError::Cancelled,
        ManagedFileError::File(FileError::Integrity(_)) => LibraryError::Integrity,
        ManagedFileError::File(FileError::Io(e)) => io_error(e),
        ManagedFileError::Worker(_) => LibraryError::Worker,
        _ => LibraryError::Storage,
    }
}

fn io_error(error: io::Error) -> LibraryError {
    match error.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => LibraryError::Busy,
        _ => LibraryError::Storage,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_media::{
        BoxFuture, LocalFileSource, MediaError, MediaResult, MediaSource, ReadChannel,
        Representation, SourceDescriptor, SourceIdentity, SourceRead,
    };

    #[test]
    fn space_failure_never_creates_a_candidate() {
        let root = tempfile::tempdir().unwrap();
        assert!(matches!(
            require_capacity(root.path(), root.path(), u64::MAX),
            Err(LibraryError::Busy)
        ));
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
        assert_eq!(
            io_error(io::ErrorKind::StorageFull.into()),
            LibraryError::Busy
        );
    }

    #[tokio::test]
    async fn full_blocks_and_short_tail_are_written_in_order() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("input");
        let bytes: Vec<_> = (0..DOWNLOAD_WINDOW_BYTES * 2 + 17)
            .map(|n| (n % 251) as u8)
            .collect();
        fs::write(&source, &bytes).unwrap();
        let session = MediaSession::open(Arc::new(LocalFileSource::open(source).unwrap())).unwrap();
        let snapshot = session.snapshot();
        let size = snapshot.source.size;
        let cas = root.path().join("cas");
        let files = ManagedFiles::new(weft_core::files::FileStore::open(&cas).unwrap());
        let staged = Staged::create(root.path(), &cas, size, &files).unwrap();
        let path = staged.scratch.0.clone();
        assert!(fs::metadata(&path).unwrap().permissions().readonly());
        let done = copy(
            staged,
            &session,
            snapshot.generation,
            size,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let manifest = done.seal(&files, &CancellationToken::new()).await.unwrap();
        assert_eq!(manifest.size, size);
        assert_eq!(
            fs::read(files.store().ready_path(&manifest.hash).unwrap()).unwrap(),
            bytes
        );
        assert!(!path.exists());
        assert!(!path.parent().unwrap().exists());
        files.close().await.unwrap();
        assert_eq!(session.snapshot().budget.resources, 0);
        assert!(session.close().await.unwrap().first_error.is_none());
    }

    struct Pending {
        ready_bytes: u64,
        entered: CancellationToken,
        stopping: CancellationToken,
        release: CancellationToken,
    }

    impl MediaSource for Pending {
        fn descriptor(&self) -> SourceDescriptor {
            SourceDescriptor {
                identity: SourceIdentity::Versioned {
                    source_id: "example".into(),
                    version: "one".into(),
                },
                size: self.ready_bytes + 16,
                representation: Representation::Original,
                channel: ReadChannel::Pinned,
            }
        }

        fn read_at(
            &self,
            offset: u64,
            count: usize,
            stop: CancellationToken,
        ) -> BoxFuture<'_, MediaResult<SourceRead>> {
            Box::pin(async move {
                if offset < self.ready_bytes {
                    return Ok(SourceRead {
                        source: self.descriptor(),
                        bytes: vec![0; count].into(),
                    });
                }
                self.entered.cancel();
                stop.cancelled().await;
                self.stopping.cancel();
                self.release.cancelled().await;
                Err(MediaError::Cancelled)
            })
        }

        fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn cancelled_copy_waits_for_actual_source_drain_before_cleanup() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        for ready_bytes in [0, DOWNLOAD_WINDOW_BYTES as u64] {
            runtime.block_on(cancel_during_read(ready_bytes));
        }
    }

    async fn cancel_during_read(ready_bytes: u64) {
        let root = tempfile::tempdir().unwrap();
        let pending = Arc::new(Pending {
            ready_bytes,
            entered: CancellationToken::new(),
            stopping: CancellationToken::new(),
            release: CancellationToken::new(),
        });
        let session = MediaSession::open(pending.clone()).unwrap();
        let cas = root.path().join("cas");
        let files = ManagedFiles::new(weft_core::files::FileStore::open(&cas).unwrap());
        let size = pending.descriptor().size;
        let staged = Staged::create(root.path(), &cas, size, &files).unwrap();
        let path = staged.scratch.0.clone();
        let stop = CancellationToken::new();
        // Keep the previous window's write queued until cancellation, then
        // let the writer finish while the next read is still draining.
        let (release, wait) = std::sync::mpsc::channel();
        let held = tokio::task::spawn_blocking(move || wait.recv());
        let work = copy(staged, &session, session.snapshot().generation, size, &stop);
        let observer = async {
            pending.entered.cancelled().await;
            stop.cancel();
            pending.stopping.cancelled().await;
            release.send(()).unwrap();
            held.await.unwrap().unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(path.exists());
            assert_eq!(session.snapshot().budget.in_flight, 1);
            pending.release.cancel();
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(work, observer)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(LibraryError::Cancelled)));
        assert!(!path.exists());
        assert!(!path.parent().unwrap().exists());
        files.close().await.unwrap();
        assert_eq!(session.snapshot().budget.resources, 0);
        assert!(session.close().await.unwrap().first_error.is_none());
    }
}
