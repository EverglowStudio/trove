use futures::StreamExt;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, ItemRef, Library};
use trove_ffi::{
    LibraryCloseReport, LibraryLocation, LibraryView, TroveLibrary, TroveLibraryMedia, WorkPriority,
};
use trove_host::{Config, TroveHost};
use weft_core::client::Client;

pub const WAIT: Duration = Duration::from_secs(30);
pub const WORKSPACE: &str = "m12-library-contract";

pub fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 256 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub struct Harness {
    pub temporary: tempfile::TempDir,
    pub host: Arc<TroveHost>,
    pub client: Client,
    pub library: Library,
    sequence: AtomicU64,
}

impl Harness {
    pub async fn open() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let host = TroveHost::initialize(config(&temporary.path().join("product")))
            .await
            .unwrap();
        let client = Client::direct(host.files().owner());
        let library = Library::new(client.clone(), WORKSPACE);
        Self {
            temporary,
            host,
            client,
            library,
            sequence: AtomicU64::new(0),
        }
    }

    pub fn command(&self) -> String {
        format!("m12-{}", self.sequence.fetch_add(1, Ordering::Relaxed))
    }

    pub async fn open_external() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let cas = temporary.path().join("external-cas");
        drop(weft_core::files::FileStore::open(&cas).unwrap());
        let host =
            TroveHost::initialize_with_cas(config(&temporary.path().join("product")), cas.clone())
                .await
                .unwrap();
        assert_eq!(host.files().cas_root(), cas);
        assert!(!host.files().root().join("cas").exists());
        let client = Client::direct(host.files().owner());
        let library = Library::new(client.clone(), WORKSPACE);
        Self {
            temporary,
            host,
            client,
            library,
            sequence: AtomicU64::new(0),
        }
    }

    pub async fn product(&self) -> Arc<TroveLibrary> {
        TroveLibrary::from_host(self.host.clone(), WORKSPACE.into(), LibraryLocation::Local)
            .await
            .unwrap()
    }

    pub async fn import_path(&self, path: &Path, mime: &str) -> ItemFile {
        let manifest = self.host.files().files().import_file(path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: mime.into(),
        }
    }

    pub async fn import(&self, bytes: &[u8]) -> ItemFile {
        let path = self.temporary.path().join(self.command());
        std::fs::write(&path, bytes).unwrap();
        self.import_path(&path, "application/octet-stream").await
    }

    pub async fn add_file(&self, title: &str, file: ItemFile, ready: bool) -> String {
        let result = self
            .library
            .apply(
                self.command(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: title.into(),
                    properties: Default::default(),
                    file: Some(file),
                }],
            )
            .await
            .unwrap();
        let item = result.created_items["file"].clone();
        if ready {
            self.mark_ready(&item).await;
        }
        item
    }

    pub async fn mark_ready(&self, item: &str) {
        self.host
            .files()
            .owner()
            .item_mark_local_ready(self.library.space(), item.into())
            .await
            .unwrap();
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
        self.mark_ready(item).await;
    }

    pub async fn close(self) {
        assert!(self.client.close().await);
        self.host.close().await.unwrap();
    }
}

pub fn create(temp: &str, kind: ItemContentKind, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types: match kind {
            ItemContentKind::Metadata => vec![weft_core::items::DIRECTORY_TYPE.into()],
            ItemContentKind::Text => vec!["trove:document".into()],
            ItemContentKind::Structured => vec!["trove:message".into()],
            ItemContentKind::File => Vec::new(),
        },
        title: title.into(),
        properties: Default::default(),
        file: None,
    }
}

pub async fn view_matching(
    product: &TroveLibrary,
    predicate: impl Fn(&LibraryView) -> bool,
) -> LibraryView {
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        loop {
            let view = states.next().await.expect("Library stream ended").unwrap();
            assert!(view.entries.len() <= trove_ffi::LIBRARY_PAGE_SIZE as usize);
            assert!(
                !view.closed,
                "unexpected Library shutdown: {:?}",
                view.error
            );
            if !view.loading && predicate(&view) {
                return view;
            }
        }
    })
    .await
    .expect("Library did not publish the expected bounded page")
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
                    .is_some_and(|value| value.hash == file.hash && value.size == file.size)
        })
    })
    .await;
    product
        .open_item(item.into(), file.hash.clone(), file.size)
        .await
        .unwrap()
}

pub async fn read(media: &TroveLibraryMedia, offset: u64, len: u32) -> Vec<u8> {
    let session = media.media();
    let task = session
        .read_at(
            session.snapshot().generation,
            offset,
            len,
            WorkPriority::Visible,
        )
        .unwrap();
    let buffer = task.wait().await.unwrap();
    let mut bytes = vec![0; len as usize];
    buffer.copy_into(&mut bytes).unwrap();
    bytes
}

pub fn drained(report: &LibraryCloseReport, owned: bool) {
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    assert!(
        report.client_cleanup_acknowledged,
        "these contracts use a direct Client"
    );
    assert_eq!(report.host_closed, owned.then_some(true));
}

pub fn env_path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central contract requires {name}; no install or implicit skip"))
}
