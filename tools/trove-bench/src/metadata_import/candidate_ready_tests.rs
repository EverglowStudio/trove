//! Isolated journal-addressed Ready and ordinary Item/OpenRead consumers.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::{
    CancellationToken,
    client::Client,
    files::{FileStore, Manifest},
    items::GetItem,
    lan::{AccessConfig, serve_ssh_loopback},
};
use weft_storage::items::{LocalFileFact, LocalFileState, LocalFileStatus};

const LEGACY: &[u8] = b"another revision";

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn revision(bytes: &[u8]) -> ItemFile {
    ItemFile {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
        media_type: "application/octet-stream".into(),
    }
}

async fn context(dir: &Path) -> (Arc<Owner>, Library) {
    let config = read_json(&dir.join("candidate.json"));
    let url =
        candidate::database_url(&fixture_path("TROVE_METADATA_TEST_POSTGRES_URL_FILE")).unwrap();
    let owner = Owner::open_existing(&url)
        .await
        .unwrap_or_else(|_| panic!("isolated candidate database"));
    assert_eq!(owner.identity(), config["owner_id"].as_str().unwrap());
    let library = Library::local(owner.clone(), config["workspace_id"].as_str().unwrap());
    (owner, library)
}

async fn mapped_id(dir: &Path, hash: &str) -> String {
    let db = source::connect(&dir.join("journal/import.sqlite"), true)
        .await
        .unwrap();
    let journal = Journal::new(db);
    let key = serde_json::to_string(&[hash]).unwrap();
    let saved = journal.get("entity", "blobs", &key).await.unwrap().unwrap();
    journal.connection.close().await.unwrap();
    saved.id
}

async fn set_revision(library: &Library, id: &str, command: &str, file: ItemFile) {
    library
        .apply(
            command.into(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(id.into()),
                file,
            }],
        )
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "provisions an isolated PG fixture with two File UUIDs for one legacy revision"]
async fn candidate_ready_fixture_prepare() {
    prepare_fixture().await;
    let dir = fixture_path("TROVE_METADATA_FIXTURE_DIR");
    let (owner, library) = context(&dir).await;
    // Include the sibling in the import's original count baseline. Its revision
    // becomes shared after the importer has durably mapped the unbound blob.
    let sibling = library
        .apply(
            "fixture-other-file".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "other".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "Independent File".into(),
                properties: Default::default(),
                file: Some(revision(b"previous sibling revision")),
            }],
        )
        .await
        .unwrap()
        .created_items["other"]
        .clone();
    passed(&cli_from(
        &dir.join("source.sqlite"),
        "import",
        Some(&dir.join("journal")),
        Some(&dir.join("candidate.json")),
    ));
    let file = revision(LEGACY);
    let target = mapped_id(&dir, &file.hash).await;
    assert_ne!(target, sibling);
    set_revision(&library, &sibling, "fixture-share-revision", file.clone()).await;
    let space = library.space();
    let ids = [target, sibling];
    let [target, sibling] = owner
        .storage_write(move |store| {
            Box::pin(async move {
                let choice = uuid::Uuid::now_v7().to_string();
                let first = store
                    .item_set_file_choice(&space, &ids[0], Some(&choice), true)
                    .await
                    .unwrap();
                let second = store
                    .item_set_file_choice(&space, &ids[1], Some(&choice), true)
                    .await
                    .unwrap();
                Ok([first, second])
            })
        })
        .await
        .unwrap();
    assert_eq!(target.status, LocalFileStatus::Missing);
    assert_eq!(sibling.status, LocalFileStatus::Missing);
    let seed = json!({
        "target": target, "sibling": sibling, "hash": file.hash, "size": file.size,
        "space": library.space(), "graph": library.state().await.unwrap(),
    });
    private(
        &dir.join("ready-seed.json"),
        &serde_json::to_vec(&seed).unwrap(),
    );
    private(&dir.join("legacy.bytes"), LEGACY);
    drop(library);
    owner.close().await.unwrap();
}

async fn open_read(
    owner: &Arc<Owner>,
    library: &Library,
    cas: FileStore,
    target: &LocalFileState,
) -> u64 {
    use tokio::net::{TcpListener, TcpStream};
    let token = uuid::Uuid::now_v7().simple().to_string();
    let access = AccessConfig::new(&token).unwrap().with_files(cas);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_ssh_loopback(
        listener,
        owner.clone(),
        stop.clone(),
        access,
    ));
    let client = Client::authenticated_loopback(&format!("http://{addr}"), &token).unwrap();
    let ticket = client
        .item_open_read(
            GetItem {
                space: library.space(),
                item_id: target.item_id.clone(),
            },
            60,
        )
        .await
        .unwrap();
    assert_eq!(ticket.hash, target.hash);
    assert_eq!(ticket.size, LEGACY.len() as u64);
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n",
                ticket.path
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut bytes = Vec::new();
    stream
        .take(16 * 1024)
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    let header = bytes.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    assert!(bytes.starts_with(b"HTTP/1.1 200 "));
    let body = &bytes[header + 4..];
    assert_eq!(body, LEGACY);
    assert_eq!(blake3::hash(body).to_hex().as_str(), target.hash);
    client.close().await;
    stop.cancel();
    server.await.unwrap().unwrap();
    body.len() as u64
}

#[tokio::test]
#[ignore = "verifies original journal mapping, sibling choice and ordinary Item/OpenRead"]
async fn candidate_ready_fixture_verify() {
    let dir = fixture_path("TROVE_METADATA_FIXTURE_DIR");
    let phase = std::env::var("TROVE_METADATA_FIXTURE_PHASE").unwrap();
    assert!(matches!(phase.as_str(), "before" | "after"));
    let seed = read_json(&dir.join("ready-seed.json"));
    let (owner, library) = context(&dir).await;
    let mut target: LocalFileState = serde_json::from_value(seed["target"].clone()).unwrap();
    let sibling: LocalFileState = serde_json::from_value(seed["sibling"].clone()).unwrap();
    assert_eq!(
        serde_json::to_value(library.space()).unwrap(),
        seed["space"]
    );
    assert_eq!(mapped_id(&dir, &target.hash).await, target.item_id);
    assert_ne!(target.item_id, sibling.item_id);
    for id in [&target.item_id, &sibling.item_id] {
        assert_eq!(
            library.get(id.clone()).await.unwrap().summary.file,
            Some(revision(LEGACY))
        );
    }
    let mut bytes = 0;
    if phase == "after" {
        target.status = LocalFileStatus::Ready;
        target.verified_bytes = LEGACY.len() as u64;
        let cas = FileStore::open(fixture_path("TROVE_METADATA_FIXTURE_CAS")).unwrap();
        bytes = open_read(&owner, &library, cas, &target).await;
    }
    let actual = owner
        .item_file_state(library.space(), target.item_id.clone())
        .await
        .unwrap();
    let other = owner
        .item_file_state(library.space(), sibling.item_id.clone())
        .await
        .unwrap();
    assert_eq!(target, actual);
    assert_eq!(sibling, other);
    assert_eq!(
        serde_json::to_value(library.state().await.unwrap()).unwrap(),
        seed["graph"]
    );
    let report = json!({"status":"passed","phase":phase,"target":actual,"sibling":other,"open_read_bytes":bytes});
    private(
        &dir.join(format!("ready-verify-{phase}.json")),
        &serde_json::to_vec(&report).unwrap(),
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
#[ignore = "checks rejected receipt lines against the isolated candidate and adopted CAS"]
async fn candidate_ready_rejects_truncated_and_mismatched_receipts() {
    let dir = fixture_path("TROVE_METADATA_FIXTURE_DIR");
    let cas = fixture_path("TROVE_METADATA_FIXTURE_CAS");
    let (owner, library) = context(&dir).await;
    let file = revision(LEGACY);
    let id = mapped_id(&dir, &file.hash).await;
    let before = owner
        .item_file_state(library.space(), id.clone())
        .await
        .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let receipt = temp.path().join("adoption.jsonl");
    for (size, newline, error) in [
        (file.size, "", "ready_receipt_line"),
        (file.size + 1, "\n", "ready_source_blob"),
    ] {
        let body = json!({"outcome":"linked","hash":file.hash,"size":size});
        private(&receipt, format!("{body}{newline}").as_bytes());
        let result =
            std::process::Command::new(std::env::var_os("TROVE_METADATA_TEST_BIN").unwrap())
                .arg("mark-ready")
                .arg("--source")
                .arg(dir.join("source.sqlite"))
                .arg("--data-root")
                .arg(dir.join("journal"))
                .arg("--candidate-postgres")
                .arg(dir.join("candidate.json"))
                .arg("--cas-root")
                .arg(&cas)
                .arg("--receipts")
                .arg(&receipt)
                .output()
                .unwrap();
        assert!(!result.status.success());
        let result: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(result["operation"]["error"], error);
        assert_eq!(result["result"]["ready"]["changed"], 0);
        assert_eq!(
            owner
                .item_file_state(library.space(), id.clone())
                .await
                .unwrap(),
            before
        );
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
#[ignore = "changes the local fixture's revision between full CAS verification and conditional PG write"]
async fn candidate_ready_rejects_replaced_verified_revision() {
    let dir = fixture_path("TROVE_METADATA_FIXTURE_DIR");
    let (owner, library) = context(&dir).await;
    let file = revision(LEGACY);
    let id = mapped_id(&dir, &file.hash).await;
    let cas = FileStore::open(fixture_path("TROVE_METADATA_FIXTURE_CAS")).unwrap();
    let lease = crate::ready::verify(
        cas,
        Manifest {
            hash: file.hash.clone(),
            size: file.size,
        },
    )
    .unwrap();
    let next = revision(b"replacement after CAS verification");
    set_revision(&library, &id, "fixture-change-after-verify", next.clone()).await;
    let fact = LocalFileFact {
        hash: file.hash,
        size: file.size,
        status: LocalFileStatus::Ready,
        verified_bytes: file.size,
    };
    assert_eq!(
        crate::ready::record(&owner, library.space(), id.clone(), fact, lease)
            .await
            .unwrap_err()
            .0,
        "ready_revision_conflict"
    );
    let state = owner.item_file_state(library.space(), id).await.unwrap();
    assert_eq!(state.hash, next.hash);
    assert_eq!(state.status, LocalFileStatus::Missing);
    drop(library);
    owner.close().await.unwrap();
}
