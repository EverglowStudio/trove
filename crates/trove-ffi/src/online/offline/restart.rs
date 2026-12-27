//! A fresh download must not strand the previous process's private staging
//! links or touch a live writer, existing CAS names, or unrelated data.
use super::*;
use std::process::Command;
use weft_core::files::FileStore;

const CHILD: [&str; 3] = [
    "--exact",
    "online::offline::restart::interrupted_manual_download",
    "--skip=__offline_restart_child",
];
const BODY: &[u8] = b"sealed before process loss";

#[tokio::test]
async fn interrupted_manual_download() {
    if std::env::args().skip(1).eq(CHILD) {
        let root = std::env::current_dir().unwrap();
        assert_eq!(
            fs::read(root.join("test-root")).unwrap(),
            b"offline-restart"
        );
        let cas = root.join("cas");
        let files = ManagedFiles::new(FileStore::open(&cas).unwrap());
        let stop = CancellationToken::new();
        let mut partial = Staged::create(&root, &cas, 4096, &files).unwrap();
        partial.write(b"partial", &stop).unwrap();
        let mut complete = Staged::create(&root, &cas, BODY.len() as u64, &files).unwrap();
        complete.write(BODY, &stop).unwrap();
        let Staged {
            writer, scratch, ..
        } = complete;
        let manifest = files
            .seal_owned_stream_cancellable(writer.finish(&stop).unwrap(), stop)
            .await
            .unwrap();
        fs::write(root.join("hash"), manifest.hash).unwrap();
        assert!(partial.scratch.path.is_file() && scratch.path.is_file());
        std::process::exit(85);
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    fs::write(root.join("test-root"), b"offline-restart").unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args(CHILD)
        .current_dir(&root)
        .status()
        .unwrap();
    assert_eq!(child.code(), Some(85));
    let interrupted: Vec<_> = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.join("video.part").is_file())
        .collect();
    assert_eq!(interrupted.len(), 2);
    let cas = root.join("cas");
    let files = ManagedFiles::new(FileStore::open(&cas).unwrap());
    let hash = fs::read_to_string(root.join("hash")).unwrap();
    let blob = files.store().ready_path(&hash).unwrap();

    // A different store, an unexpected extra entry or a replaced inode
    // cannot authorize deleting an old job's files.
    let other = root.join("other");
    let foreign = ManagedFiles::new(FileStore::open(&other).unwrap());
    drop(Staged::create(&root, &other, 1, &foreign).unwrap());
    foreign.close().await.unwrap();
    assert!(interrupted.iter().all(|p| p.join("video.part").is_file()));
    let unexpected = interrupted[0].join("unrelated");
    let replaced = interrupted[1].join("video.part");
    let original = root.join("retained");
    fs::write(&unexpected, b"keep").unwrap();
    fs::rename(&replaced, &original).unwrap();
    fs::write(&replaced, b"replacement").unwrap();
    fs::set_permissions(&replaced, fs::Permissions::from_mode(0o400)).unwrap();
    drop(Staged::create(&root, &cas, 1, &files).unwrap());
    assert_eq!(fs::read(&unexpected).unwrap(), b"keep");
    assert_eq!(fs::read(&replaced).unwrap(), b"replacement");
    fs::remove_file(unexpected).unwrap();
    fs::rename(original, replaced).unwrap();

    let unrelated = root.join(format!(".offline-{}", uuid::Uuid::now_v7()));
    fs::create_dir(&unrelated).unwrap();
    fs::write(unrelated.join("video.part"), b"original").unwrap();
    let mut active = Staged::create(&root, &cas, 7, &files).unwrap();
    active.write(b"current", &CancellationToken::new()).unwrap();
    let concurrent = Staged::create(&root, &cas, 42, &files).unwrap();
    assert_eq!(fs::read(&active.scratch.path).unwrap(), b"current");
    assert_eq!(fs::read(unrelated.join("video.part")).unwrap(), b"original");
    assert_eq!(fs::read(&blob).unwrap(), BODY);
    assert!(
        interrupted.iter().all(|p| !p.exists()),
        "private download links stranded after process loss"
    );
    drop((concurrent, active));
    assert_eq!(fs::metadata(&blob).unwrap().nlink(), 1);
    assert!(!fs::read_dir(cas.join("staging")).unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("owned-")
    }));
    files.close().await.unwrap();
}
