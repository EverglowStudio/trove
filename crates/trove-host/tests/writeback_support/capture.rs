use super::*;
use crate::browser_capture_support as browser;
use trove_host::{TroveHost, browser_capture::Outcome};
use weft_ingest::{JobKey, JobRecord};
use weft_writeback::FileReceipt;
use writeback::{observation::api, types::Request};

async fn pending(mac: &TroveHost) -> Vec<(String, FileReceipt)> {
    mac.management()
        .store
        .pending_capture_writebacks(&space(), "", 128)
        .await
        .unwrap()
        .entries
}

async fn retains(mac: &TroveHost, hash: &str) -> bool {
    let platform = mac.files().platform();
    let tx = weft_storage::ledger::begin(platform.connection())
        .await
        .unwrap();
    weft_storage::lock_file_lifecycle(&tx).await.unwrap();
    let retained = mac
        .management()
        .store
        .capture_retains_file_in_transaction(&tx, hash)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    retained
}

async fn submit(mac: &TroveHost, parent: &str, origin: &str) -> String {
    let mut config = browser::capture_config();
    config.destination.workspace_id = space().workspace_id;
    config.destination.parent_item_id = Some(parent.into());
    let service = mac.enable_browser_capture(config).await.unwrap();
    let mut changes = service.states();

    let scanner = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/writeback_support/capture.mjs");
    let scan = tokio::process::Command::new("node")
        .arg(scanner)
        .arg(origin)
        .output()
        .await
        .unwrap();
    assert!(
        scan.status.success(),
        "isolated Chrome scanner failed: {}",
        String::from_utf8_lossy(&scan.stderr)
    );
    let capture = serde_json::from_slice(&scan.stdout).unwrap();
    let (status, body) = browser::post(&service.connection().await.unwrap(), &capture).await;
    assert_eq!(status, 202);
    let receipt: trove_browser_contract::CaptureReceipt = serde_json::from_slice(&body).unwrap();
    assert_eq!(receipt.capture_id, capture.capture_id);
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(transfer) = changes.borrow_and_update().transfers.first()
                && let Some(outcome) = &transfer.outcome
            {
                assert!(matches!(outcome, Outcome::Job(job) if job.state == "completed" && job.published_files == 1));
                return transfer.command_id.clone();
            }
            changes.changed().await.unwrap();
        }
    }).await.unwrap()
}

async fn original_receipt(mac: &TroveHost, command: &str) -> FileReceipt {
    let jobs = mac.files().ingest().jobs().clone();
    let key = JobKey {
        namespace: "trove".into(),
        command_id: command.into(),
    };
    let JobRecord::Full(job) = jobs.query(&key).await.unwrap() else {
        panic!("missing original job")
    };
    let target = jobs.target(&key, &job.root_target.unwrap()).await.unwrap();
    let published = target.publication.unwrap();
    FileReceipt {
        operation_id: published.item_receipt.unwrap().batch_id,
        canonical_item_id: published.object.item_id,
        file: published.object.file.unwrap(),
        catalog_revision: published.object.revision,
    }
}

async fn phase(
    status: &mut tokio::sync::watch::Receiver<writeback::coordinator::Status>,
    command: &str,
    expected: &str,
    failed: bool,
) {
    tokio::time::timeout(WAIT, async {
        loop {
            let value = status.borrow_and_update().clone();
            if value.session_id.as_deref() == Some(command)
                && value.phase == expected
                && value.failure.is_some() == failed
            {
                return;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL, production browser plugin and Chrome with TROVE_BROWSER_TEST_PACKAGE"]
async fn captured_publication_replays_through_writeback_after_a_lost_nas_reply() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let root = temp.path();
    let data = root.join("mac");
    let mac = browser::open(&data).await;
    let created = mac
        .files()
        .owner()
        .item_apply(ApplyItems {
            space: space(),
            command_id: id(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Capture destination".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    let folder = &created.created_items["root"];
    let mount = fixture::mount_options(folder.clone());
    mac.files().initialize_mount(mount.clone()).await.unwrap();
    let media = browser::Peer::open(false).await;
    let command = submit(&mac, folder, &media.origin).await;
    media.close().await;
    let original = original_receipt(&mac, &command).await;
    let key = JobKey {
        namespace: "trove".into(),
        command_id: command.clone(),
    };
    let compacted = mac.files().ingest().compact_completed(&key).await.unwrap();
    assert_eq!(compacted.root_item_id, original.canonical_item_id);
    assert_eq!(compacted.root_object_revision, original.catalog_revision);
    assert!(retains(&mac, &original.file.hash).await);
    assert_eq!(
        original.file.hash,
        blake3::hash(browser::CONTENT).to_hex().as_str()
    );
    assert_eq!(original.file.size, browser::CONTENT.len() as u64);
    assert_eq!(
        mac.read_file(
            space().workspace_id,
            original.canonical_item_id.clone(),
            0,
            browser::CONTENT.len() as u32
        )
        .await
        .unwrap()
        .bytes,
        browser::CONTENT
    );
    let expected = vec![(command.clone(), original.clone())];
    assert_eq!(pending(&mac).await, expected);

    // A later edit supersedes the live Item before the remote peer is available.
    let replacement = root.join("replacement");
    support::write(&replacement, b"a later version");
    let manifest = mac.files().files().import_file(&replacement).await.unwrap();
    let newer = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: original.file.media_type.clone(),
    };
    mac.files()
        .owner()
        .item_apply(ApplyItems {
            space: space(),
            command_id: id(),
            expected_version: None,
            mutations: vec![ItemMutation::SetFile {
                item: ItemRef::Id(original.canonical_item_id.clone()),
                file: newer.clone(),
            }],
        })
        .await
        .unwrap();
    mac.close().await.unwrap();
    drop(mac);
    let mac = TroveHost::open(browser::config(&data)).await.unwrap();
    mac.files().open_mount(mount.clone()).await.unwrap();
    assert_eq!(pending(&mac).await, expected);
    for field in 0..5 {
        let mut wrong = original.clone();
        match field {
            0 => wrong.operation_id = id(),
            1 => wrong.canonical_item_id = id(),
            2 => wrong.file.hash = newer.hash.clone(),
            3 => wrong.file.size += 1,
            _ => wrong.catalog_revision += 1,
        }
        assert!(matches!(
            mac.management()
                .store
                .acknowledge_capture_writeback(&space(), &command, &wrong)
                .await,
            Err(trove_management::Error::Conflict)
        ));
    }
    assert_eq!(pending(&mac).await, expected);

    let mut nas_config = support::input(root).config;
    let nas = NasHost::initialize(nas_config.clone()).await.unwrap();
    let nas_id = nas.owner().identity().to_owned();
    nas.close().await.unwrap();
    drop(nas);
    let mac_id = mac.files().owner().identity().to_owned();
    let config = mac_config(root, &mac_id, &nas_id);
    let mount_id = mount.catalog.mount_id;
    let role = MacRole::listen(
        mac.clone(),
        config.clone(),
        space(),
        mount_id.clone(),
        "nas".into(),
    )
    .await
    .unwrap();
    nas_config.writeback = Some(ReceiverConfig {
        workspace_id: space().workspace_id,
        mount_id: mount_id.clone(),
        expected_nas_node_id: nas_id.clone(),
        expected_mac_node_id: mac_id,
        mac_pair_file: fixture::reverse_pair(root, role.listen, &config),
    });
    let nas = NasHost::open(nas_config.clone()).await.unwrap();
    nas_config.listen = nas.endpoints().unwrap().listen;
    let pair = fixture::connect_mac(&mac, root, nas_config.listen).await;
    let client = pair.client();
    let state = mac.files().owner().item_state(space()).await.unwrap();
    let request = Request {
        source: role.identity(),
        target: writeback::peer::identify(&client, &space(), &nas_id)
            .await
            .unwrap(),
        space: space(),
        mount_id,
        session_id: command.clone(),
        source_epoch: state.epoch,
        required_applied: state.applied_version,
        receipt: (&original).into(),
    };
    // The receiver completed real TLS/CAS verification. Discard its reply before local ACK.
    let rpc = ReceiverClient::new(client).unwrap();
    fixture::ready(&rpc, &request).await.unwrap();
    fixture::contents(&nas, &original, browser::CONTENT).await;
    assert_eq!(pending(&mac).await, expected);
    nas.close().await.unwrap();
    drop(nas);
    let mut status = role.start_coordinator().unwrap();
    phase(&mut status, &command, "local_published_pending_nas", true).await;
    assert_eq!(pending(&mac).await, expected);
    let local = mac
        .files()
        .files()
        .ready_path(&original.file.hash)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&local).unwrap(), browser::CONTENT);

    let nas = NasHost::open(nas_config).await.unwrap();
    phase(&mut status, &command, "nas_confirmed", false).await;
    assert!(pending(&mac).await.is_empty());
    assert!(!retains(&mac, &original.file.hash).await);
    let identity = role.identity();
    let reply = role
        .observations()
        .read_acknowledgements(api::ReadAcknowledgementsRequest {
            expected_mac: Some(api::PeerInstance {
                node_id: identity.node_id,
                service_generation: identity.service_generation,
                ..Default::default()
            })
            .into(),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    let Some(api::read_acknowledgements_reply::Result::Page(page)) = reply.result else {
        panic!("missing acknowledgement")
    };
    assert_eq!(page.entries.len(), 1);
    let proof = &page.entries[0].received;
    assert_eq!(proof.request.session_id, command);
    assert_ne!(
        proof.request.target.service_generation,
        request.target.service_generation
    );
    assert_eq!(proof.verified_hash, original.file.hash);
    assert_eq!(proof.verified_bytes, original.file.size);
    assert_eq!(
        proof.request.receipt.catalog_revision,
        original.catalog_revision
    );
    assert_eq!(
        proof.request.receipt.canonical_item_id,
        original.canonical_item_id
    );
    fixture::contents(&nas, &original, browser::CONTENT).await;
    assert_eq!(
        support::wait_item(&nas.owner(), &original.canonical_item_id)
            .await
            .summary
            .file,
        Some(newer)
    );
    assert_eq!(std::fs::read(local).unwrap(), browser::CONTENT);
    role.close().await.unwrap();
    nas.close().await.unwrap();
    pair.close().await;
    mac.close().await.unwrap();
    drop(mac);
    let mac = TroveHost::open(browser::config(&data)).await.unwrap();
    assert!(pending(&mac).await.is_empty());
    mac.management()
        .store
        .acknowledge_capture_writeback(&space(), &command, &original)
        .await
        .unwrap();
    mac.close().await.unwrap();
}
