mod http;
mod range_io;

pub use http::{Fault, Gate, Server};
pub use range_io::{BodyFault, RangeIo};

use futures::StreamExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, ItemRef, Library};
use trove_ffi::{LibraryCloseReport, LibraryView, TroveLibrary, TroveLibraryMedia, WorkPriority};
use weft_core::{client::Client, files::FileStore, service::Owner};

pub const WAIT: Duration = Duration::from_secs(30);
pub const WORKSPACE: &str = "m12-web-contract";
pub const TOKEN: &str = "m12-web-local-contract-token-000000000000000000";

pub struct Harness {
    pub temporary: tempfile::TempDir,
    pub owner: Arc<Owner>,
    pub local: Client,
    pub library: Library,
    pub server: Server,
    pub client: Client,
    pub io: Arc<RangeIo>,
    sequence: AtomicU64,
}

impl Harness {
    pub async fn open() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("cas");
        let store = tokio::task::spawn_blocking(move || FileStore::open(path))
            .await
            .unwrap()
            .unwrap();
        let owner = Owner::open(&format!(
            "sqlite://{}?mode=rwc",
            temporary.path().join("items.db").display()
        ))
        .await
        .unwrap();
        owner.attach_files(store.clone()).unwrap();
        let local = Client::direct(owner.clone());
        let library = Library::new(local.clone(), WORKSPACE);
        let server = Server::start(owner.clone(), store).await;
        let client = Client::authenticated_loopback(&server.origin, TOKEN).unwrap();
        let io = Arc::new(RangeIo::new());
        Self {
            temporary,
            owner,
            local,
            library,
            server,
            client,
            io,
            sequence: AtomicU64::new(0),
        }
    }

    pub fn command(&self) -> String {
        format!("web-{}", self.sequence.fetch_add(1, Ordering::Relaxed))
    }

    pub async fn product(&self) -> Arc<TroveLibrary> {
        TroveLibrary::from_client(&self.client, WORKSPACE.into(), self.io.clone())
            .await
            .unwrap()
    }

    pub async fn import(&self, size: usize, salt: u8) -> ItemFile {
        let path = self.temporary.path().join(self.command());
        let input = path.clone();
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            let mut file = std::fs::File::create(input).unwrap();
            for start in (0..size).step_by(weft_media::READ_BLOCK_BYTES) {
                file.write_all(&pattern(
                    start,
                    (size - start).min(weft_media::READ_BLOCK_BYTES),
                    salt,
                ))
                .unwrap();
            }
        })
        .await
        .unwrap();
        let manifest = self.owner.files().unwrap().import_file(path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        }
    }

    pub async fn add(&self, file: ItemFile) -> String {
        let receipt = self
            .library
            .apply(
                self.command(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "Original".into(),
                    properties: Default::default(),
                    file: Some(file),
                }],
            )
            .await
            .unwrap();
        receipt.created_items["file"].clone()
    }

    pub async fn replace(&self, item: &str, file: ItemFile) {
        self.library
            .apply(
                self.command(),
                None,
                vec![ItemMutation::SetFile {
                    item: ItemRef::Id(item.into()),
                    file,
                }],
            )
            .await
            .unwrap();
    }

    pub async fn close(self) {
        self.client.close().await;
        self.server.close().await;
        self.local.close().await;
        self.owner.close().await.unwrap();
    }
}

pub fn pattern(start: usize, length: usize, salt: u8) -> Vec<u8> {
    (start..start + length)
        .map(|n| ((n % 251 + usize::from(salt)) % 251) as u8)
        .collect()
}

pub async fn view_matching(
    product: &TroveLibrary,
    predicate: impl Fn(&LibraryView) -> bool,
) -> LibraryView {
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        loop {
            let view = states.next().await.unwrap().unwrap();
            assert!(view.entries.len() <= trove_ffi::LIBRARY_PAGE_SIZE as usize);
            assert!(!view.closed, "unexpected close: {:?}", view.error);
            if !view.loading && predicate(&view) {
                return view;
            }
        }
    })
    .await
    .expect("Library page did not settle")
}

pub async fn selected(
    product: &TroveLibrary,
    item: &str,
    file: &ItemFile,
) -> Arc<TroveLibraryMedia> {
    view_matching(product, |view| {
        view.entries.iter().any(|entry| {
            entry.item_id == item
                && entry
                    .file
                    .as_ref()
                    .is_some_and(|actual| actual.hash == file.hash && actual.size == file.size)
        })
    })
    .await;
    product
        .open_item(item.into(), file.hash.clone(), file.size)
        .await
        .unwrap()
}

pub async fn read(
    media: &TroveLibraryMedia,
    offset: u64,
    length: u32,
) -> Result<Vec<u8>, trove_ffi::MediaError> {
    let session = media.media();
    let task = session.read_at(
        session.snapshot().generation,
        offset,
        length,
        WorkPriority::Visible,
    )?;
    let buffer = tokio::time::timeout(WAIT, task.wait()).await.unwrap()?;
    let mut bytes = vec![0; length as usize];
    buffer.copy_into(&mut bytes)?;
    Ok(bytes)
}

pub fn drained(report: &LibraryCloseReport) {
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.client_local_drained);
    assert!(!report.cache_closed);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(report.host_closed, None);
}
