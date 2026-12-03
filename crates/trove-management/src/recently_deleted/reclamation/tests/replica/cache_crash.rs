use super::*;

const CRASH_FIXTURE: &str = "TROVE_TEST_REPLICA_CACHE_ROOT";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replica_cache_credits_survive_sigkill_on_both_sides_of_commit() {
    use std::os::unix::process::ExitStatusExt;

    for phase in ["before_commit", "after_commit"] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "recently_deleted::reclamation::tests::replica::cache_crash::replica_cache_fixture_child",
                "--nocapture",
            ])
            .env(CRASH_FIXTURE, root.path())
            .env("TROVE_TEST_REPLICA_CACHE_INTERRUPT", phase)
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(WAIT, child).await.unwrap().unwrap();
        assert_eq!(
            output.status.signal(),
            Some(rustix::process::Signal::KILL.as_raw()),
            "{phase}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let replica_root = root.path().join("replica");
        let cache_path = replica_root.join("read-cache");
        assert_eq!(cache_path.join("blocks").read_dir().unwrap().count(), 0);
        let journal = cache_path.join("evictions");
        let scopes = journal
            .read_dir()
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        let [scope] = scopes.as_slice() else {
            panic!("one interrupted operation");
        };
        let batches = scope
            .path()
            .read_dir()
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        let [batch] = batches.as_slice() else {
            panic!("one interrupted batch");
        };
        let records = batch
            .path()
            .read_dir()
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(records.len(), 3);
        assert!(
            records
                .iter()
                .all(|record| record.metadata().unwrap().len() == 0)
        );
        let linked = fs::metadata(root.path().join("cache-linked")).unwrap();
        assert_eq!(linked.nlink(), 1);

        fs::remove_file(replica_root.join("reopen.sock")).unwrap();
        let local_url = format!("sqlite:{}", root.path().join("replica.sqlite").display());
        let server_url = format!("sqlite:{}", root.path().join("primary.sqlite").display());
        let server = Node::open(&root.path().join("authority"), &server_url, false).await;
        let replica = Node::open(&replica_root, &local_url, false).await;
        let cache = Arc::new(FileCache::open(&cache_path, CacheLimits::default()).unwrap());
        let (authority, listener) = Authority::bind().await;
        let listener = authority.serve(&server, listener);
        let node_id = server.owner.identity().to_owned();
        let client = authority.client();
        assert_eq!(
            client.peer_identity(peer_scope()).await.unwrap().node_id,
            node_id
        );
        let received = RemoteAuthorization::new(&authority.manager)
            .unwrap()
            .connect(&client)
            .unwrap()
            .replica_reclamation(ReplicaReclamationRequest {
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        let page: Page = serde_json::from_slice(&received.json).unwrap();
        let [grant] = page.grants.as_slice() else {
            panic!("one authenticated grant");
        };
        let manifest = Manifest {
            hash: grant.file.hash.clone(),
            size: grant.file.size,
        };
        let before = replica
            .management
            .store
            .replica_reclamation_receipt(&node_id, &grant.trash_id)
            .await
            .unwrap();
        let apply = || {
            replica.management.apply_replica_reclamation(
                &node_id,
                WORKSPACE,
                grant.clone(),
                cache.clone(),
                CancellationToken::new(),
            )
        };
        let record_bytes = manifest.size + 3 * 120;
        let (final_blocks, final_bytes) = if phase == "before_commit" {
            assert_eq!(before.cas.state, ReclamationState::Prepared);
            assert_eq!(before.removed_cache_blocks, 0);
            assert_eq!(before.removed_cache_bytes, 0);
            let scope = TrashScope::library_owner(WORKSPACE).unwrap().space();
            let file_id = &grant.files.first().unwrap().id;
            replica
                .platform
                .item_set_file_choice(&scope, file_id, Some("fixture-source"), true)
                .await
                .unwrap();

            // A second authenticated peer can serve the selected local copy.
            let (mirror, mirror_socket) = Authority::bind().await;
            let mirror_listener = mirror.serve(&replica, mirror_socket);
            let peer = ReadPeer::scoped(
                mirror.client(),
                peer_scope(),
                replica.owner.identity().to_owned(),
            )
            .unwrap();
            let reader = cache.open_remote(manifest.clone(), peer, 60).unwrap();
            let read = reader
                .read_at(0, 64, Priority::Foreground, CancellationToken::new())
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(read.as_slice(), &[113; 64]);
            drop(read);
            reader.close().await.unwrap();
            mirror_listener.close().await;
            let recached = cache.snapshot().disk_bytes;
            assert_eq!(recached, weft_core::files::CHUNK_SIZE as u64 + 120);
            let recached_path = cache_path
                .join("blocks")
                .join(format!("{}-0000000000000000.block", manifest.hash));
            let recached_inode = fs::metadata(&recached_path).unwrap().ino();

            for attempt in 1..=2 {
                let replayed = Box::pin(apply()).await.unwrap();
                let queried = replica
                    .management
                    .store
                    .replica_reclamation_receipt(&node_id, &grant.trash_id)
                    .await
                    .unwrap();
                assert_eq!(replayed, queried);
                assert_eq!(replayed.cas.state, ReclamationState::Prepared);
                assert_eq!(replayed.cas.reason, Some(RetainedBecause::Selected));
                assert_eq!(replayed.removed_cache_blocks, 3);
                assert_eq!(replayed.removed_cache_bytes, record_bytes);
                assert_eq!(replayed.externally_linked_cache_blocks, 1);
                assert_eq!(
                    replayed.externally_linked_cache_bytes,
                    linked.blocks() * 512
                );
                assert!(replayed.cache_allocated_bytes > 0);
                assert!(!journal.exists());
                assert_eq!(cache.snapshot().disk_bytes, recached);
                assert_eq!(fs::metadata(&recached_path).unwrap().ino(), recached_inode);
                assert_body(&replica, &manifest).await;
                println!(
                    "REPLICA_CACHE_SELECTED retry={attempt} recached_bytes={recached} recorded_blocks={} recorded_bytes={} linked_blocks={} linked_bytes={} evidence_records=0 cas_bytes={}",
                    queried.removed_cache_blocks,
                    queried.removed_cache_bytes,
                    queried.externally_linked_cache_blocks,
                    queried.externally_linked_cache_bytes,
                    manifest.size
                );
            }

            replica
                .platform
                .item_set_file_choice(&scope, file_id, None, false)
                .await
                .unwrap();
            let pin = cache.pin(&manifest).unwrap();
            let pinned = Box::pin(apply()).await.unwrap();
            assert_eq!(pinned.cas.state, ReclamationState::Prepared);
            assert_eq!(pinned.cas.reason, Some(RetainedBecause::Busy));
            assert_eq!(pinned.removed_cache_bytes, record_bytes);
            assert_body(&replica, &manifest).await;
            drop(pin);
            (4, record_bytes + recached)
        } else {
            assert_eq!(before.cas.state, ReclamationState::Released);
            assert_eq!(before.removed_cache_bytes, record_bytes);
            (3, record_bytes)
        };
        let settled = Box::pin(apply()).await.unwrap();
        assert_eq!(settled.cas.state, ReclamationState::Released);
        assert_eq!(settled.removed_cache_blocks, final_blocks);
        assert_eq!(settled.removed_cache_bytes, final_bytes);
        assert_eq!(settled.externally_linked_cache_blocks, 1);
        assert_eq!(settled.externally_linked_cache_bytes, linked.blocks() * 512);
        assert!(settled.cache_allocated_bytes > 0);
        assert_eq!(Box::pin(apply()).await.unwrap(), settled);
        assert!(!journal.exists());
        assert_eq!(cache.snapshot().disk_bytes, 0);
        assert!(!named(replica.cas.root(), "objects", &manifest.hash).exists());
        println!(
            "REPLICA_CACHE_SIGKILL phase={phase} blocks={} logical_bytes={} allocated_bytes={} externally_linked_bytes={} receipts_remaining=0",
            settled.removed_cache_blocks,
            settled.removed_cache_bytes,
            settled.cache_allocated_bytes,
            settled.externally_linked_cache_bytes
        );
        cache.close().await.unwrap();
        listener.close().await;
        replica.close().await;
        server.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "worker subprocess with throwaway local files only"]
async fn replica_cache_fixture_child() {
    let Some(root) = std::env::var_os(CRASH_FIXTURE).map(PathBuf::from) else {
        return;
    };
    let url = format!("sqlite:{}", root.join("primary.sqlite").display());
    Box::pin(reconnect(&root, &url)).await;
    panic!("fixture did not reach the selected interruption");
}
