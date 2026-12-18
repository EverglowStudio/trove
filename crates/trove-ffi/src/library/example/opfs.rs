//! Web Workers have SQLite/OPFS but no native file host. Keep the sample file
//! separate from Item metadata and pin an immutable browser File for each reader.
use super::{Client, ItemFile, Library, LibraryError, Result, TroveLibrary, WORKSPACE, png, seed};
use crate::library::{valid_scope, web};
use js_sys::Uint8Array;
use rust_runtime::{BoxFuture, CancellationToken};
use std::{cell::RefCell, sync::Arc};
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    File, FileSystemDirectoryHandle, FileSystemFileHandle, FileSystemGetFileOptions,
    FileSystemSyncAccessHandle, WorkerGlobalScope,
};
use weft_core::service::Owner;
use weft_media::{
    MediaError, MediaResult, MediaSource, READ_BLOCK_BYTES, ReadChannel, Representation,
    SourceDescriptor, SourceIdentity, SourceRead,
};

async fn file_handle(key: &str, create: bool) -> Result<FileSystemFileHandle> {
    let worker = js_sys::global()
        .dyn_into::<WorkerGlobalScope>()
        .map_err(|_| LibraryError::Unsupported)?;
    let directory = JsFuture::from(worker.navigator().storage().get_directory())
        .await
        .and_then(|v| v.dyn_into::<FileSystemDirectoryHandle>())
        .map_err(|_| LibraryError::Storage)?;
    let options = FileSystemGetFileOptions::new();
    options.set_create(create);
    JsFuture::from(
        directory.get_file_handle_with_options(&format!("trove-example-{key}.png"), &options),
    )
    .await
    .and_then(|v| v.dyn_into::<FileSystemFileHandle>())
    .map_err(|_| LibraryError::Storage)
}

async fn write(handle: &FileSystemFileHandle) -> Result<ItemFile> {
    let bytes = png()?;
    let writer = JsFuture::from(handle.create_sync_access_handle())
        .await
        .and_then(|v| v.dyn_into::<FileSystemSyncAccessHandle>())
        .map_err(|_| LibraryError::Storage)?;
    let result = (|| {
        if writer.get_size().map_err(|_| LibraryError::Storage)? != 0.0 {
            return Err(LibraryError::Busy);
        }
        if writer
            .write_with_u8_array(&bytes)
            .map_err(|_| LibraryError::Storage)?
            != bytes.len() as f64
        {
            return Err(LibraryError::Storage);
        }
        writer.flush().map_err(|_| LibraryError::Storage)
    })();
    writer.close();
    result?;
    Ok(ItemFile {
        hash: blake3::hash(&bytes).to_hex().to_string(),
        size: bytes.len() as u64,
        media_type: "image/png".into(),
    })
}

pub(in crate::library) async fn open(root: String, create: bool) -> Result<Arc<TroveLibrary>> {
    if !valid_scope(&root) {
        return Err(LibraryError::InvalidInput);
    }
    let handle = file_handle(&root, create).await?;
    let owner = Owner::open(&format!("sqlite:trove-example-{root}.db")).await?;
    let client = Client::direct(owner.clone());
    let prepared = async {
        let library = Library::new(client.clone(), WORKSPACE);
        let state = library.state().await?;
        if create {
            if state.head != 0 {
                return Err(LibraryError::Busy);
            }
            seed(&library, write(&handle).await?).await?;
        } else if state.item_count == 0 {
            return Err(LibraryError::NotFound);
        }
        Ok(())
    }
    .await;
    if let Err(error) = prepared {
        let closed = client.close().await;
        owner.close().await?;
        return Err(if closed { error } else { LibraryError::Worker });
    }
    web::assemble(
        client,
        WORKSPACE.into(),
        web::Web::Opfs {
            owner,
            example_handle: Some(handle),
        },
    )
    .await
}

struct Snapshot {
    file: RefCell<Option<File>>,
    descriptor: SourceDescriptor,
}

pub(in crate::library) async fn source(
    handle: &FileSystemFileHandle,
    expected: &ItemFile,
    representation: Representation,
) -> Result<Arc<dyn MediaSource>> {
    let file = JsFuture::from(handle.get_file())
        .await
        .and_then(|v| v.dyn_into::<File>())
        .map_err(|_| LibraryError::Storage)?;
    // The sample is a single small object. Never buffer an arbitrary OPFS file.
    if expected.size > READ_BLOCK_BYTES as u64 || file.size() != expected.size as f64 {
        return Err(LibraryError::VersionChanged);
    }
    let data = JsFuture::from(file.array_buffer())
        .await
        .map_err(|_| LibraryError::Storage)?;
    if blake3::hash(&Uint8Array::new(&data).to_vec())
        .to_hex()
        .as_str()
        != expected.hash
    {
        return Err(LibraryError::Integrity);
    }
    Ok(Arc::new(Snapshot {
        file: RefCell::new(Some(file)),
        descriptor: SourceDescriptor {
            identity: SourceIdentity::Cas {
                hash: expected.hash.clone(),
            },
            size: expected.size,
            representation,
            channel: ReadChannel::Pinned,
        },
    }))
}

impl MediaSource for Snapshot {
    fn descriptor(&self) -> SourceDescriptor {
        self.descriptor.clone()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            let end = offset
                .checked_add(length as u64)
                .filter(|end| *end <= self.descriptor.size)
                .ok_or(MediaError::InvalidInput)?;
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let range = self
                .file
                .borrow()
                .as_ref()
                .ok_or(MediaError::Closed)?
                .slice_with_f64_and_f64(offset as f64, end as f64)
                .map_err(|_| MediaError::Io)?;
            let data = JsFuture::from(range.array_buffer())
                .await
                .map_err(|_| MediaError::SourceChanged)?;
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let bytes = Uint8Array::new(&data);
            if bytes.length() as usize != length {
                return Err(MediaError::Integrity);
            }
            Ok(SourceRead {
                source: self.descriptor(),
                bytes: bytes.to_vec().into(),
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.file.borrow_mut().take();
            Ok(())
        })
    }
}
