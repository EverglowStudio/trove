use super::*;

struct Fixture {
    _root: tempfile::TempDir,
    inventory: Arc<Frozen>,
    store: FileStore,
    objects: Vec<(Manifest, PathBuf)>,
}

impl Fixture {
    fn new(rows: u8) -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("objects");
        let ops = root.path().join("ops");
        fs::create_dir_all(&source).unwrap();
        fs::create_dir_all(&ops).unwrap();
        let source = source.canonicalize().unwrap();
        let manifest = ops.join("remaining.tsv");
        let mut inventory = String::new();
        let mut objects = Vec::new();
        for value in 1..=rows {
            let bytes = vec![value; 96 * 1024];
            let hash = blake3::hash(&bytes).to_hex().to_string();
            let shard = source.join(&hash[..2]).join(&hash[2..4]);
            fs::create_dir_all(&shard).unwrap();
            let path = shard.join(&hash);
            fs::write(&path, &bytes).unwrap();
            inventory.push_str(&format!("{hash}\t{}\n", bytes.len()));
            objects.push((
                Manifest {
                    hash,
                    size: bytes.len() as u64,
                },
                path,
            ));
        }
        let sha256 = format!("{:x}", Sha256::digest(inventory.as_bytes()));
        fs::write(&manifest, inventory).unwrap();
        fs::write(
            ops.join("inventory.sha256"),
            format!("{sha256}  remaining.tsv\n"),
        )
        .unwrap();
        fs::write(ops.join(CURSOR), b"0\n").unwrap();
        let meta = fs::metadata(&source).unwrap();
        let action = Operation::AdoptHistory {
            manifest,
            sha256,
            source_root: source,
            source_device: meta.dev(),
            source_inode: meta.ino(),
        };
        let inventory = Arc::new(Frozen::verify(&action, &CancellationToken::new()).unwrap());
        let store = FileStore::open(root.path().join("library/cas")).unwrap();
        Self {
            _root: root,
            inventory,
            store,
            objects,
        }
    }

    fn batch(&self, progress: Progress) -> Result<HistoryBatch, FileError> {
        self.inventory.clone().advance(
            &self.store,
            &self.inventory.hash,
            progress,
            &CancellationToken::new(),
        )
    }

    fn adopt(&self, row: usize) {
        let (object, input) = &self.objects[row - 1];
        assert_eq!(
            self.store
                .adopt_immutable_object(input, object, &CancellationToken::new())
                .unwrap(),
            Adoption::Linked
        );
    }

    fn set_external_cursor(&self, row: usize) {
        let next = self.inventory.directory.join("cursor.next");
        fs::write(&next, format!("{row}\n")).unwrap();
        fs::rename(next, self.inventory.directory.join(CURSOR)).unwrap();
    }
}

#[test]
fn legacy_cli_and_a_committed_batch_rejoin_without_duplicate_rows() {
    let fixture = Fixture::new(4);
    let lease = fixture.inventory.lock().unwrap();
    fixture.adopt(1);
    fixture.set_external_cursor(1);
    assert!(matches!(
        fixture.batch(Progress::default()),
        Err(FileError::Busy)
    ));
    drop(lease);
    fixture.adopt(2);
    let batch = fixture.batch(Progress::default()).unwrap();
    assert_eq!(
        (
            batch.progress.processed,
            batch.progress.adopted,
            batch.progress.reused
        ),
        (4, 2, 2)
    );
    assert!(!batch.progress.completed);
    assert_eq!(batch.progress.cursor, "4");
    assert_eq!(fixture.inventory.read_cursor().unwrap(), 1);
    assert!(matches!(fixture.inventory.lock(), Err(FileError::Busy)));
    let keys: HashSet<_> = batch.entries.iter().map(|entry| &entry.key).collect();
    assert_eq!(keys.len(), 4);
    // Persisted SQL progress survives a lost cursor publication. Reconciliation
    // may verify those rows again, but must never add a second report.
    let mut resumed = batch.progress;
    drop(batch.checkpoint.unwrap());
    while fixture.inventory.read_cursor().unwrap() < 4 {
        let replay = fixture.batch(resumed.clone()).unwrap();
        assert!(replay.entries.is_empty() && replay.checkpoint.is_none());
        assert_eq!(replay.progress, resumed);
        resumed = replay.progress;
    }
    let finished = fixture.batch(resumed).unwrap();
    assert!(finished.progress.completed && finished.entries.is_empty());
    assert_eq!(fixture.inventory.read_cursor().unwrap(), 4);
    assert_eq!(finished.progress.remaining_bytes, 0);
}

#[test]
fn a_claimed_or_failed_row_never_becomes_verified_progress() {
    let fixture = Fixture::new(2);
    fixture.set_external_cursor(1);
    let batch = fixture.batch(Progress::default()).unwrap();
    assert_eq!(batch.progress.processed, 0);
    assert_eq!(batch.progress.failed, 1);
    assert!(batch.progress.cursor.is_empty());
    assert!(batch.checkpoint.is_none());
    assert_eq!(
        batch.entries[0].reason.as_deref(),
        Some("shared_cursor_body_unverified")
    );
    assert_eq!(fixture.inventory.read_cursor().unwrap(), 1);
    for (object, _) in &fixture.objects {
        assert!(
            fixture
                .store
                .inspect_object(&object.hash, Some(object.size), &CancellationToken::new())
                .is_err()
        );
    }
    assert!(record(format!("{}\t96\tpath\n", "a".repeat(64)).as_bytes()).is_err());
}

#[test]
fn verified_rows_retire_only_the_managed_links_across_a_lost_checkpoint() {
    let mut fixture = Fixture::new(3);
    let staged = fixture
        .inventory
        .source
        .parent()
        .unwrap()
        .join(format!(".history-source-{}", fixture.inventory.hash));
    let mut staged_names = Vec::new();
    for (object, original) in &fixture.objects {
        let shard = staged.join(&object.hash[..2]).join(&object.hash[2..4]);
        fs::create_dir_all(&shard).unwrap();
        let link = shard.join(&object.hash);
        fs::hard_link(original, &link).unwrap();
        staged_names.push(link);
    }
    // The native operator adopted row one. An interrupted or corrupt second
    // row must retain its input and keep the later row out of the checkpoint.
    fixture.adopt(1);
    fixture.set_external_cursor(1);
    fs::write(&fixture.objects[1].1, b"invalid length").unwrap();
    let input = Arc::get_mut(&mut fixture.inventory).unwrap();
    input.source = staged;
    input.source_id = identity(&fs::metadata(&input.source).unwrap());
    let partial = fixture.batch(Progress::default()).unwrap();
    assert_eq!(
        (partial.progress.processed, partial.progress.failed),
        (1, 1)
    );
    assert!(!staged_names[0].exists());
    assert!(staged_names[1].is_file() && staged_names[2].is_file());
    assert_eq!(fs::metadata(&fixture.objects[0].1).unwrap().nlink(), 2);

    fs::write(&fixture.objects[1].1, vec![2; 96 * 1024]).unwrap();
    let accepted = fixture.batch(Progress::default()).unwrap();
    assert_eq!(
        (accepted.progress.reused, accepted.progress.adopted),
        (1, 2)
    );
    let progress = accepted.progress;
    drop(accepted.checkpoint.unwrap());
    assert_eq!(fixture.inventory.read_cursor().unwrap(), 1);
    let retry = fixture.batch(progress.clone()).unwrap();
    assert!(retry.entries.is_empty());
    assert_eq!(fixture.inventory.read_cursor().unwrap(), 3);
    assert!(fixture.batch(progress).unwrap().progress.completed);
    for (i, (object, original)) in fixture.objects.iter().enumerate() {
        assert!(!staged_names[i].exists());
        assert_eq!(fs::metadata(original).unwrap().nlink(), 2);
        assert_eq!(
            fs::read(original).unwrap(),
            fixture.store.chunk(&object.hash, 0).unwrap()
        );
    }
}
