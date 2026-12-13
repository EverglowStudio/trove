#![cfg(all(target_os = "macos", feature = "nas"))]
//! Direct real writeback/FileHost and PostgreSQL/metadata synchronization/TLS/CAS contracts, not FSKit evidence.
#[allow(dead_code)]
mod browser_capture_support;
#[path = "writeback_support/capture.rs"]
mod capture;
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "writeback_support/mod.rs"]
mod fixture;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "../src/bin/trove-nas/runtime.rs"]
pub mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "host_support/mod.rs"]
pub mod support;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

use fixture::Fixture;
use futures::future::BoxFuture;
use runtime::NasHost;
use std::{os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};
use support::{WAIT, id, space};
use weft_core::{
    ErrorCode,
    files::{FileError, FileRemote, FileResult, Manifest, ManifestPage},
    items::*,
    managed_files::ManagedFileError,
};
use writeback::{
    config::{MacConfig, ReceiverConfig},
    mac::MacRole,
    rpc::ReceiverClient,
    types::{Reply, Stage},
};

// Hold the real destination writer for the same hash without publishing any bytes.
struct PendingManifest(tokio::sync::Notify);

impl FileRemote for PendingManifest {
    fn manifest<'a>(&'a self, _: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            self.0.notify_one();
            futures::future::pending().await
        })
    }

    fn manifest_page<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<ManifestPage>> {
        panic!("manifest still pending")
    }

    fn chunk<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        panic!("manifest still pending")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_continuous_versions_reopen_as_exact_unacknowledged_writeback_receipts() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let (fixture, mac) = Fixture::new(&temporary.path().join("mac")).await;
    assert_ne!(fixture.receipts[0].file, fixture.receipts[1].file);
    let page = fixture.page(&mac).await;
    assert_eq!(page.entries.len(), 2);
    assert!(!page.required_applied.is_empty());
    for index in 0..2 {
        fixture.pending(&mac, index).await;
        assert!(
            mac.files()
                .retire_writeback(fixture.sessions[index].clone())
                .await
                .is_err()
        );
    }
    // Metadata/current Ready is V2. It cannot stand in for the V1 receipt.
    let latest = mac
        .files()
        .owner()
        .item_get(GetItem {
            space: space(),
            item_id: fixture.item.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        latest.summary.file.as_ref(),
        Some(&fixture.receipts[1].file)
    );
    assert!(
        mac.files()
            .acknowledge_writeback(fixture.sessions[0].clone(), fixture.receipts[1].clone())
            .await
            .is_err()
    );
    // Every field belongs to the saved receipt, not only its content hash.
    for field in 0..5 {
        let mut wrong = fixture.receipts[0].clone();
        match field {
            0 => wrong.operation_id = id(),
            1 => wrong.canonical_item_id = id(),
            2 => wrong.file.size += 1,
            3 => wrong.file.media_type = "text/plain".into(),
            _ => wrong.catalog_revision += 1,
        }
        assert!(
            mac.files()
                .acknowledge_writeback(fixture.sessions[0].clone(), wrong)
                .await
                .is_err()
        );
        fixture.pending(&mac, 0).await;
    }
    mac.close().await.unwrap();
    drop(mac);
    let mac = fixture.reopen().await;
    fixture.pending(&mac, 0).await;
    fixture.pending(&mac, 1).await;
    mac.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a fresh isolated TROVE_TEST_DATABASE_URL_FILE; central PG queue only"]
async fn exact_offline_versions_cross_real_pair_tls_cas_before_each_ack_and_survive_lost_observers()
{
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let input = support::input(temporary.path());
    let (fixture, mac) = Fixture::new(&temporary.path().join("mac")).await;
    let nas = NasHost::initialize(input.config.clone()).await.unwrap();
    let nas_id = nas.owner().identity().to_owned();
    nas.close().await.unwrap();
    drop(nas);

    let mut mac_config = mac_config(temporary.path(), mac.files().owner().identity(), &nas_id);
    let role = MacRole::listen(
        mac.clone(),
        mac_config.clone(),
        space(),
        fixture.options.catalog.mount_id.clone(),
        "nas".into(),
    )
    .await
    .unwrap();
    mac_config.listen = role.listen;
    let mut nas_config = input.config.clone();
    nas_config.writeback = Some(ReceiverConfig {
        workspace_id: space().workspace_id,
        mount_id: fixture.options.catalog.mount_id.clone(),
        expected_nas_node_id: nas_id.clone(),
        expected_mac_node_id: mac.files().owner().identity().into(),
        mac_pair_file: fixture::reverse_pair(temporary.path(), role.listen, &mac_config),
    });
    let nas = NasHost::open(nas_config.clone()).await.unwrap();
    nas_config.listen = nas.endpoints().unwrap().listen;
    let pair = fixture::connect_mac(&mac, temporary.path(), nas_config.listen).await;
    let rpc = ReceiverClient::new(pair.client()).unwrap();
    // The real Pair starts metadata synchronization before expected-node probes. This contract does
    // not promise a metadata zero-traffic gate or use metadata arrival as ACK.
    wait_latest(&nas, &fixture).await;
    let local = nas
        .owner()
        .item_file_state(space(), fixture.item.clone())
        .await
        .unwrap();
    assert_eq!(local.status, LocalFileStatus::Missing);
    assert!(!local.selected);
    let target = writeback::peer::identify(&pair.client(), &space(), &nas_id)
        .await
        .unwrap();
    let request = fixture
        .request(&mac, 0, role.identity(), target.clone())
        .await;
    let second = fixture.request(&mac, 1, role.identity(), target).await;

    for field in 0..3 {
        let mut wrong = request.clone();
        match field {
            0 => wrong.target.node_id = id(),
            1 => wrong.target.service_generation = id(),
            _ => wrong.source.node_id = id(),
        }
        let error = rpc.receive(&wrong).await.unwrap_err();
        assert!(
            matches!(error, host_support::Error::Connect(e) if e.code == ErrorCode::FailedPrecondition)
        );
    }
    let mut wrong = request.clone();
    wrong.source.service_generation = id();
    assert!(fixture::ready(&rpc, &wrong).await.is_err());
    fixture.pending(&mac, 0).await;
    let mut wrong = request.clone();
    wrong.source_epoch = id();
    assert!(fixture::ready(&rpc, &wrong).await.is_err());
    let mut wrong = request.clone();
    // Metadata sync can already cover the next counter after the page was
    // sampled. Use a valid frontier beyond every edit in this fixture.
    wrong.required_applied[0].counter = i32::MAX as u32;
    wrong.validate().unwrap();
    assert!(matches!(
        fixture::ready(&rpc, &wrong).await,
        Err(host_support::Error::Connect(e)) if e.code == ErrorCode::FailedPrecondition
    ));
    fixture.pending(&mac, 0).await;

    // A real missing historical source object yields no evidence. This is an
    // explicit temporary filesystem fault, not a mocked transfer result.
    let source = mac
        .files()
        .files()
        .ready_path(&request.receipt.file.hash)
        .await
        .unwrap();
    let quarantine = temporary.path().join("temporarily-unavailable-v1");
    std::fs::rename(&source, &quarantine).unwrap();
    assert!(fixture::ready(&rpc, &request).await.is_err());
    fixture.pending(&mac, 0).await;
    std::fs::rename(&quarantine, &source).unwrap();

    let pending = Arc::new(PendingManifest(tokio::sync::Notify::new()));
    let blocker = nas
        .owner()
        .files()
        .unwrap()
        .download(pending.clone(), &request.receipt.file.hash)
        .await
        .unwrap();
    let cancel_blocker = blocker.cancellation_token().drop_guard();
    tokio::time::timeout(WAIT, pending.0.notified())
        .await
        .unwrap();

    // Admission is synchronous, so these calls prove capacity independently
    // of network timing: no second request can queue behind the active one.
    let receiver = nas.receiver().unwrap();
    assert!(matches!(
        receiver.receive(request.clone()).unwrap(),
        Reply::Pending(_)
    ));
    assert!(
        matches!(receiver.receive(second.clone()), Err(host_support::Error::Connect(e)) if e.code == ErrorCode::ResourceExhausted)
    );
    // Drop a polled RPC observer after admission. The receiver's owned task
    // continues, but even its complete CAS result cannot mutate Mac's journal.
    let mut observer = Box::pin(rpc.receive(&request));
    let _ = futures::poll!(observer.as_mut());
    drop(observer);
    // The current-thread worker has not polled the queue yet. Drain must already
    // see the admission, even with no ingest attempt or response observer.
    let management = nas.management();
    let drain = management.begin_drain(90_000).await.unwrap();
    assert!(drain.active > 0 && !drain.ready);
    tokio::time::timeout(WAIT, async {
        loop {
            match rpc.receive(&request).await.unwrap() {
                Reply::Pending(Stage::Receiving) => break,
                Reply::Pending(_) => continue,
                Reply::Ready(_) => panic!("receipt completed with its CAS writer blocked"),
            }
        }
    })
    .await
    .unwrap();
    assert!(management.seal_drain(drain.token.clone()).await.is_err());
    drop(cancel_blocker);
    assert!(matches!(
        tokio::time::timeout(WAIT, blocker.wait()).await.unwrap(),
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    let v1 = fixture::ready(&rpc, &request).await.unwrap();
    assert!(
        management
            .drain_status(drain.token.clone())
            .await
            .unwrap()
            .ready
    );
    assert!(
        matches!(rpc.receive(&second).await, Err(host_support::Error::Connect(e)) if e.code == ErrorCode::Unavailable)
    );
    // A rejected new transfer cannot evict the last exact receipt.
    assert_eq!(fixture::ready(&rpc, &request).await.unwrap(), v1);
    management.resume_drain(drain.token).await.unwrap();
    drop(management);
    fixture::contents(&nas, &fixture.receipts[0], &fixture.bytes[0]).await;
    fixture.pending(&mac, 0).await;
    fixture.pending(&mac, 1).await;
    assert!(v1.verify(&second).is_err());
    wait_latest(&nas, &fixture).await;

    // Local CAS hit still checks exact size and FULL Ready integrity.
    let mut wrong = request.clone();
    wrong.receipt.file.size += 1;
    assert!(fixture::ready(&rpc, &wrong).await.is_err());
    fixture.pending(&mac, 0).await;
    // Corrupt only this fixture's NAS blob while retaining its manifest. A
    // cache hit or size/HEAD record must not hide full-content corruption.
    let blob = nas
        .owner()
        .files()
        .unwrap()
        .ready_path(&request.receipt.file.hash)
        .await
        .unwrap();
    let mut corrupt = fixture.bytes[0].clone();
    corrupt[weft_core::files::CHUNK_SIZE + 17] ^= 1;
    std::fs::write(&blob, corrupt).unwrap();
    assert!(fixture::ready(&rpc, &request).await.is_err());
    fixture.pending(&mac, 0).await;
    std::fs::write(&blob, &fixture.bytes[0]).unwrap();
    // The newer version gets its own complete transfer and proof.
    let v2 = fixture::ready(&rpc, &second).await.unwrap();
    fixture::contents(&nas, &fixture.receipts[1], &fixture.bytes[1]).await;
    let state = nas
        .owner()
        .item_file_state(space(), fixture.item.clone())
        .await
        .unwrap();
    assert_eq!(state.status, LocalFileStatus::Ready);
    assert_eq!(state.verified_bytes, fixture.receipts[1].file.size);
    assert!(
        !state.selected,
        "receipt receive must not persist an unguarded automatic download choice"
    );
    assert!(v2.verify(&request).is_err());
    assert!(
        mac.files()
            .acknowledge_writeback(fixture.sessions[0].clone(), fixture.receipts[1].clone())
            .await
            .is_err()
    );
    fixture.pending(&mac, 0).await;
    fixture.pending(&mac, 1).await;

    // Receiver results are intentionally not durable receipts. Lose the old
    // incarnation before ACK, close both hosts and recover only real facts.
    nas.close().await.unwrap();
    let mut offline = role.start_coordinator().unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let value = offline.borrow_and_update().clone();
            if value.phase == "local_published_pending_nas" && value.failure.is_some() {
                break;
            }
            offline.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let old_mac_address = role.listen;
    let mut close = Box::pin(role.close());
    let _ = futures::poll!(close.as_mut());
    drop(close);
    tokio::time::timeout(WAIT, role.close())
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::net::TcpStream::connect(old_mac_address)
            .await
            .is_err()
    );
    fixture.pending(&mac, 0).await;
    fixture.pending(&mac, 1).await;
    mac.close().await.unwrap();
    pair.close().await;
    drop((receiver, rpc, pair, role, nas, mac));

    let mac = fixture.reopen().await;
    fixture.pending(&mac, 0).await;
    fixture.pending(&mac, 1).await;
    let role = MacRole::listen(
        mac.clone(),
        mac_config,
        space(),
        fixture.options.catalog.mount_id.clone(),
        "nas".into(),
    )
    .await
    .unwrap();
    let nas = NasHost::open(nas_config.clone()).await.unwrap();
    // Persisted Pair addresses are reused; no database copy or Item replay.
    let pair =
        pair::Pair::read(&temporary.path().join("pair.json"), &space().workspace_id).unwrap();
    let rpc = ReceiverClient::new(pair.client()).unwrap();
    let target = writeback::peer::identify(&pair.client(), &space(), &nas_id)
        .await
        .unwrap();
    assert_ne!(target.service_generation, request.target.service_generation);
    assert_ne!(
        role.identity().service_generation,
        request.source.service_generation
    );
    assert!(rpc.receive(&request).await.is_err());
    let request = fixture.request(&mac, 0, role.identity(), target).await;
    assert!(v1.verify(&request).is_err());
    let rechecked = fixture::ready(&rpc, &request).await.unwrap();
    rechecked.verify(&request).unwrap();
    fixture::contents(&nas, &fixture.receipts[0], &fixture.bytes[0]).await;
    writeback::peer::require(&pair.client(), &space(), &request.target)
        .await
        .unwrap();
    mac.files()
        .acknowledge_writeback(fixture.sessions[0].clone(), fixture.receipts[0].clone())
        .await
        .unwrap();
    assert!(
        fixture
            .page(&mac)
            .await
            .entries
            .iter()
            .find(|s| s.request.session_id == fixture.sessions[0])
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .remote_acknowledged
    );
    fixture.pending(&mac, 1).await;

    // The product coordinator must independently receive V2 and pass the
    // original writeback gate. A status message alone is not the test assertion.
    let mut status = role.start_coordinator().unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let value = status.borrow_and_update().clone();
            if value.phase == "nas_confirmed"
                && value.session_id.as_ref() == Some(&fixture.sessions[1])
            {
                break;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    role.close().await.unwrap();
    let page = fixture.page(&mac).await;
    let acknowledged = page
        .entries
        .iter()
        .find(|s| s.request.session_id == fixture.sessions[1])
        .unwrap();
    assert!(acknowledged.pending.as_ref().unwrap().remote_acknowledged);
    assert_eq!(
        acknowledged.published_receipt().unwrap().as_ref(),
        Some(&fixture.receipts[1])
    );
    fixture::contents(&nas, &fixture.receipts[1], &fixture.bytes[1]).await;
    mac.files()
        .retire_writeback(fixture.sessions[1].clone())
        .await
        .unwrap();
    assert!(
        !fixture
            .page(&mac)
            .await
            .entries
            .iter()
            .any(|s| s.request.session_id == fixture.sessions[1])
    );
    nas.close().await.unwrap();
    mac.close().await.unwrap();
    pair.close().await;
    assert_eq!(
        std::fs::read(input.config.token_file).unwrap(),
        format!("{}\n", support::TOKEN).as_bytes()
    );
}

fn mac_config(root: &Path, mac: &str, nas: &str) -> MacConfig {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let tls_cert_file = root.join("mac-cert.pem");
    let tls_key_file = root.join("mac-key.pem");
    let token_file = root.join("mac-token");
    support::write(&tls_cert_file, cert.pem().as_bytes());
    support::write(&tls_key_file, signing_key.serialize_pem().as_bytes());
    support::write(&token_file, b"p19-mac-token-0123456789abcdef0123456789\n");
    std::fs::set_permissions(&token_file, std::fs::Permissions::from_mode(0o400)).unwrap();
    MacConfig {
        expected_mac_node_id: mac.into(),
        expected_nas_node_id: nas.into(),
        listen: "127.0.0.1:0".parse().unwrap(),
        tls_cert_file,
        tls_key_file,
        token_file,
    }
}

async fn wait_latest(nas: &NasHost, fixture: &Fixture) {
    tokio::time::timeout(WAIT, async {
        loop {
            match nas
                .owner()
                .item_get(GetItem {
                    space: space(),
                    item_id: fixture.item.clone(),
                })
                .await
            {
                Ok(item) if item.summary.file.as_ref() == Some(&fixture.receipts[1].file) => break,
                Ok(_) => {}
                Err(error) if error.code == ErrorCode::NotFound => {}
                Err(_) => panic!("NAS Item query failed"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
