mod control;
mod http;
mod range_io;

pub use control::{Control, ControlService, Fault, Step, producer, ready, streams};
pub use http::{Gate, Server};
pub use range_io::RangeIo;

use futures::StreamExt;
use std::{sync::Arc, time::Duration};
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, ItemRef, Library};
use trove_ffi::{LibraryLocation, TroveLibrary, TroveLibraryMedia, WorkPriority};
use trove_host::{Config, TroveHost};
use weft_core::{CancellationToken, client::Client};

pub const WAIT: Duration = Duration::from_secs(30);
pub const WORKSPACE: &str = "m13-library-remux";
pub const TOKEN: &str = "m13-remux-contract-token-00000000000000000000";

pub struct Harness {
    pub temporary: tempfile::TempDir,
    pub host: Arc<TroveHost>,
    pub client: Client,
    pub library: Library,
}

impl Harness {
    pub async fn open() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let host = TroveHost::initialize(Config {
            files: weft_file_host::Config {
                data_root: temporary.path().join("host"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: WAIT,
                    max_staging_bytes: 256 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        let client = Client::direct(host.files().owner());
        let library = Library::new(client.clone(), WORKSPACE);
        Self {
            temporary,
            host,
            client,
            library,
        }
    }

    pub async fn import_path(&self, path: &std::path::Path, mime: &str) -> (String, ItemFile) {
        let manifest = self.host.files().files().import_file(path).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: mime.into(),
        };
        let receipt = self
            .library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "source".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "Original video".into(),
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap();
        let item = receipt.created_items["source"].clone();
        self.host
            .files()
            .owner()
            .item_mark_local_ready(self.library.space(), item.clone())
            .await
            .unwrap();
        (item, file)
    }

    pub async fn original(&self) -> (String, ItemFile) {
        let path = self.temporary.path().join("original.bin");
        std::fs::write(&path, b"M13 fixed original CAS bytes").unwrap();
        self.import_path(&path, "application/octet-stream").await
    }

    pub async fn output(&self) -> (String, ItemFile, Vec<u8>) {
        // Deliberately not playable media: tests prove control/identity/Range, not media derivation output.
        let bytes: Vec<_> = (0..3 * weft_media::READ_BLOCK_BYTES + 17)
            .map(|i| (i % 251) as u8)
            .collect();
        let path = self.temporary.path().join("output.bin");
        std::fs::write(&path, &bytes).unwrap();
        let (item, file) = self.import_path(&path, "application/octet-stream").await;
        (item, file, bytes)
    }

    pub async fn replace(&self, item: &str, file: ItemFile) {
        self.library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::SetFile {
                    item: ItemRef::Id(item.into()),
                    file,
                }],
            )
            .await
            .unwrap();
    }

    pub async fn local(&self) -> Arc<TroveLibrary> {
        TroveLibrary::from_host(self.host.clone(), WORKSPACE.into(), LibraryLocation::Local)
            .await
            .unwrap()
    }

    pub async fn web(&self, server: &Server, io: Arc<RangeIo>) -> Arc<TroveLibrary> {
        TroveLibrary::open_loopback(WORKSPACE.into(), server.origin.clone(), TOKEN.into(), io)
            .await
            .unwrap()
    }

    pub fn router(&self) -> connectrpc::Router {
        weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            self.host.files().owner(),
            false,
            "trove",
            WORKSPACE,
        ))
    }

    pub async fn close(self) {
        assert!(self.client.close().await);
        self.host.close().await.unwrap();
    }
}

pub async fn selected(
    product: &TroveLibrary,
    item: &str,
    file: &ItemFile,
) -> Arc<TroveLibraryMedia> {
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        loop {
            let view = states.next().await.unwrap().unwrap();
            assert!(!view.closed);
            if !view.loading
                && view.entries.iter().any(|entry| {
                    entry.item_id == item
                        && entry.file.as_ref().is_some_and(|actual| {
                            actual.hash == file.hash && actual.size == file.size
                        })
                })
            {
                return product
                    .open_item(item.into(), file.hash.clone(), file.size)
                    .await
                    .unwrap();
            }
        }
    })
    .await
    .unwrap()
}

pub async fn reached(token: &CancellationToken) {
    tokio::time::timeout(WAIT, token.cancelled()).await.unwrap();
}

pub async fn bytes(media: &TroveLibraryMedia) -> Vec<u8> {
    let session = media.media();
    let size = media.info().file.size;
    let mut bytes = vec![0; size as usize];
    for offset in (0..size).step_by(weft_media::READ_BLOCK_BYTES) {
        let length = (size - offset).min(weft_media::READ_BLOCK_BYTES as u64) as u32;
        let task = session
            .read_at(
                session.snapshot().generation,
                offset,
                length,
                WorkPriority::Visible,
            )
            .unwrap();
        let start = offset as usize;
        task.wait()
            .await
            .unwrap()
            .copy_into(&mut bytes[start..start + length as usize])
            .unwrap();
    }
    bytes
}

#[path = "../library_preview_support/control.rs"]
mod preview_control;
pub use preview_control::{Control as PreviewControl, ControlService as PreviewControlService};

#[cfg(not(target_os = "ios"))]
pub mod actual;
