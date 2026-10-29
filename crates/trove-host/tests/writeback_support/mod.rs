//! Real persistence fixtures. No alternate publisher, SQL, transport or CAS.
use crate::{pair, support, writeback};
use bytes::Bytes;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use trove_host::TroveHost;
use weft_core::{files::FileStore, items::*};
use weft_file_host::mount::{MountOptions, WritebackPage};
use weft_writeback::{CancellationToken, FileReceipt, OpenWrite, Source, Writeback};

pub struct Fixture {
    pub root: PathBuf,
    pub options: MountOptions,
    pub item: String,
    pub sessions: [String; 2],
    pub receipts: [FileReceipt; 2],
    pub bytes: [Vec<u8>; 2],
}

impl Fixture {
    pub async fn new(root: &Path) -> (Self, Arc<TroveHost>) {
        let host = TroveHost::initialize(support::mac(root)).await.unwrap();
        let input = root.join("base.input");
        support::write(&input, b"original version");
        let manifest = host.files().files().import_file(&input).await.unwrap();
        let initial = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        let created = host
            .files()
            .owner()
            .item_apply(ApplyItems {
                space: support::space(),
                command_id: support::id(),
                expected_version: None,
                mutations: vec![
                    ItemMutation::Create {
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                        title: "root".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "file".into(),
                        kind: ItemContentKind::File,
                        types: Vec::new(),
                        title: "offline versions".into(),
                        properties: Default::default(),
                        file: Some(initial.clone()),
                    },
                    ItemMutation::Link {
                        relation: weft_core::items::DIRECTORY_RELATION.into(),
                        types: Vec::new(),
                        temp_id: "link".into(),
                        parent: ItemRef::Temp("root".into()),
                        child: ItemRef::Temp("file".into()),
                        name: "file.bin".into(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                ],
            })
            .await
            .unwrap();
        let item = created.created_items["file"].clone();
        let options = MountOptions {
            filesystem_type: weft_mount_bridge::FileSystemType::parse("weftfs".into())
                .expect("fixed filesystem type"),
            catalog: weft_mount_catalog::MountConfig {
                mount_id: support::id(),
                space: support::space(),
                root_item_id: created.created_items["root"].clone(),
                max_realized_entries: 128,
            },
            cache: weft_file_cache::CacheLimits {
                disk_bytes: 8 * 1024 * 1024,
                resident_bytes: 4 * 1024 * 1024,
                blocks: 32,
            },
            writeback: weft_writeback::Limits {
                max_dirty_bytes: 32 * 1024 * 1024,
                max_sessions: 16,
                max_operations_per_session: 128,
            },
            uid: nix::unistd::geteuid().as_raw(),
            gid: nix::unistd::getegid().as_raw(),
            volume_name: "P19 writeback contract".into(),
            remote: None,
            derived_namespace: None,
        };
        // Real FileHost layout/catalog/writeback startup, without claiming an OS mount.
        host.files()
            .initialize_mount(options.clone())
            .await
            .unwrap();
        host.close().await.unwrap();
        drop(host);

        // Exclusively reopen this CLOSED host's own SQLite/CAS. This is a direct
        // The writeback fixture, not an FSKit syscall simulation or copying between nodes.
        let store = Arc::new(
            weft_storage::Store::open_existing(&format!(
                "sqlite:{}",
                root.join("library.sqlite").display()
            ))
            .await
            .unwrap(),
        );
        let files = FileStore::open(root.join("cas")).unwrap();
        let writeback = Writeback::open(
            store.clone(),
            files.clone(),
            root.join("mount-dirty"),
            options.writeback.clone(),
            acquire_use(&files).await,
        )
        .await
        .unwrap();
        // More than one CAS chunk per version. Distinct size and hash catch a
        // latest-version or HEAD-only substitution for the older receipt.
        let bytes = [
            (0..800_117)
                .map(|i| ((i * 13 + i / 251) % 256) as u8)
                .collect::<Vec<_>>(),
            (0..900_131)
                .map(|i| ((i * 19 + i / 239) % 256) as u8)
                .collect::<Vec<_>>(),
        ];
        let mut sessions = [support::id(), support::id()];
        // Stable page order keeps V2 the final coordinator status in this fixture.
        sessions.sort();
        let first = publish(&writeback, &files, &item, &sessions[0], initial, &bytes[0]).await;
        let second = publish(
            &writeback,
            &files,
            &item,
            &sessions[1],
            first.file.clone(),
            &bytes[1],
        )
        .await;
        let rows = writeback
            .list(String::new(), 128, acquire_use(&files).await)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert!(!row.pending.unwrap().remote_acknowledged);
        }
        writeback.close().await.unwrap();
        drop(writeback);
        drop(files);
        // The actor has actually drained before the shared pool is closed.
        store.connection().close_by_ref().await.unwrap();
        drop(store);
        let fixture = Self {
            root: root.into(),
            options,
            item,
            sessions,
            receipts: [first, second],
            bytes,
        };
        let host = fixture.reopen().await;
        (fixture, host)
    }

    pub async fn reopen(&self) -> Arc<TroveHost> {
        let host = TroveHost::open(support::mac(&self.root)).await.unwrap();
        host.files().open_mount(self.options.clone()).await.unwrap();
        host
    }

    pub async fn page(&self, host: &TroveHost) -> WritebackPage {
        let page = host
            .files()
            .writeback_page(String::new(), 128)
            .await
            .unwrap();
        assert_eq!(page.mount_id, self.options.catalog.mount_id);
        assert_eq!(page.space, support::space());
        assert_eq!(page.source_node_id, host.files().owner().identity());
        assert!(page.exhausted);
        page
    }

    pub async fn pending(&self, host: &TroveHost, index: usize) {
        let page = self.page(host).await;
        let row = page
            .entries
            .iter()
            .find(|s| s.request.session_id == self.sessions[index])
            .unwrap();
        assert_eq!(row.phase, weft_writeback::Phase::Published);
        assert_eq!(
            row.published_receipt().unwrap().as_ref(),
            Some(&self.receipts[index])
        );
        assert!(!row.pending.as_ref().unwrap().remote_acknowledged);
    }

    pub async fn request(
        &self,
        host: &TroveHost,
        index: usize,
        source: writeback::types::PeerInstance,
        target: writeback::types::PeerInstance,
    ) -> writeback::types::Request {
        let page = self.page(host).await;
        let row = page
            .entries
            .iter()
            .find(|s| s.request.session_id == self.sessions[index])
            .unwrap();
        let receipt = row.published_receipt().unwrap().unwrap();
        writeback::types::Request {
            source,
            target,
            space: page.space,
            mount_id: page.mount_id,
            session_id: row.request.session_id.clone(),
            source_epoch: page.source_epoch,
            required_applied: page.required_applied,
            receipt: writeback::types::Receipt {
                operation_id: receipt.operation_id,
                canonical_item_id: receipt.canonical_item_id,
                file: receipt.file,
                catalog_revision: receipt.catalog_revision,
            },
        }
    }
}

pub async fn publish(
    writeback: &Writeback,
    files: &FileStore,
    item: &str,
    session: &str,
    initial_file: ItemFile,
    bytes: &[u8],
) -> FileReceipt {
    let source = Source::local(files.open_reader(&initial_file.hash).unwrap());
    let handle = writeback
        .open_write(
            OpenWrite {
                session_id: session.into(),
                space: support::space(),
                canonical_item_id: item.into(),
                initial_file,
            },
            source,
            CancellationToken::new(),
            acquire_use(files).await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    for (i, chunk) in bytes.chunks(weft_writeback::MAX_WRITE_BYTES).enumerate() {
        handle
            .write_at(
                support::id(),
                (i * weft_writeback::MAX_WRITE_BYTES) as u64,
                Bytes::copy_from_slice(chunk),
                CancellationToken::new(),
                acquire_use(files).await,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    handle
        .truncate(
            support::id(),
            bytes.len() as u64,
            CancellationToken::new(),
            acquire_use(files).await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let receipt = handle
        .close(
            support::id(),
            CancellationToken::new(),
            acquire_use(files).await,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(receipt.file.hash, blake3::hash(bytes).to_hex().to_string());
    assert_eq!(receipt.file.size, bytes.len() as u64);
    receipt
}

pub fn reverse_pair(
    root: &Path,
    address: std::net::SocketAddr,
    config: &writeback::config::MacConfig,
) -> PathBuf {
    let path = root.join("mac-pair.json");
    support::write(
        &path,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": support::space().workspace_id, "pairing_id": "mac",
            "base_url": format!("https://{address}"), "trusted_cert_file": config.tls_cert_file,
            "token_file": config.token_file,
        }))
        .unwrap(),
    );
    path
}

pub async fn connect_mac(
    host: &TroveHost,
    root: &Path,
    address: std::net::SocketAddr,
) -> pair::Pair {
    let file = support::pair_file(root, &format!("https://{address}"));
    let pair = pair::Pair::read(&file, &support::space().workspace_id).unwrap();
    pair.save(&host.files().owner()).await.unwrap();
    pair
}

pub async fn ready(
    rpc: &writeback::rpc::ReceiverClient,
    request: &writeback::types::Request,
) -> crate::host_support::Result<Box<writeback::types::Ready>> {
    tokio::time::timeout(support::WAIT, async {
        loop {
            match rpc.receive(request).await? {
                writeback::types::Reply::Ready(ready) => {
                    ready.verify(request)?;
                    return Ok(ready);
                }
                writeback::types::Reply::Pending(_) => tokio::time::sleep(writeback::POLL).await,
            }
        }
    })
    .await
    .expect("receiver must finish or report a typed error")
}

pub async fn contents(nas: &crate::runtime::NasHost, receipt: &FileReceipt, bytes: &[u8]) {
    let files = nas.owner().files().unwrap();
    let path = files.ready_path(&receipt.file.hash).await.unwrap();
    let actual = std::fs::read(path).unwrap();
    assert_eq!(actual, bytes);
    assert_eq!(
        blake3::hash(&actual).to_hex().to_string(),
        receipt.file.hash
    );
    assert_eq!(actual.len() as u64, receipt.file.size);
    assert_eq!(
        files
            .open_reader(&receipt.file.hash)
            .await
            .unwrap()
            .manifest()
            .size,
        receipt.file.size
    );
}

// The closed-host fixture uses its existing CAS on a native blocking worker.
pub async fn acquire_use(files: &FileStore) -> Arc<weft_core::files::FileUse> {
    let files = files.clone();
    Arc::new(
        tokio::task::spawn_blocking(move || files.acquire_use())
            .await
            .unwrap()
            .unwrap(),
    )
}
