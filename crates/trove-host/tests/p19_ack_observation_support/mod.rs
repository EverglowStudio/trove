//! Helpers use only the original real writeback/FileHost and authenticated TLS path.
use crate::{
    fixture::{self, Fixture},
    p19_writeback::{config::MacConfig, mac::MacRole, observation::api, types::PeerInstance},
    pair, support,
};
use buffa::Message;
use std::{path::Path, sync::Arc};
use trove_host::TroveHost;
use weft_writeback::FileReceipt;

pub const SMALL: &[u8] = b"same actual CAS version";

pub fn mac_config(root: &Path, mac: &str, nas: &str) -> MacConfig {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let config = MacConfig {
        expected_mac_node_id: mac.into(),
        expected_nas_node_id: nas.into(),
        listen: "127.0.0.1:0".parse().unwrap(),
        tls_cert_file: root.join("observation-mac-cert.pem"),
        tls_key_file: root.join("observation-mac-key.pem"),
        token_file: root.join("observation-mac-token"),
    };
    support::write(&config.tls_cert_file, cert.pem().as_bytes());
    support::write(&config.tls_key_file, signing_key.serialize_pem().as_bytes());
    support::write(
        &config.token_file,
        b"p19-observation-contract-0123456789abcdef\n",
    );
    config
}

pub fn observation_pair(root: &Path, role: &MacRole, config: &MacConfig) -> pair::Pair {
    let path = fixture::reverse_pair(root, role.listen, config);
    pair::Pair::read(&path, &support::space().workspace_id).unwrap()
}

pub fn rpc(pair: &pair::Pair) -> api::WritebackObservationClient<weft_core::transport::Transport> {
    let (transport, config) = pair.client().connection().unwrap();
    api::WritebackObservationClient::new(
        transport,
        config
            .proto()
            .with_default_max_message_size(crate::p19_writeback::CONTROL_BYTES)
            .with_default_element_memory_limit(crate::p19_writeback::CONTROL_BYTES * 2),
    )
}

fn peer(value: &PeerInstance) -> api::PeerInstance {
    api::PeerInstance {
        node_id: value.node_id.clone(),
        service_generation: value.service_generation.clone(),
        ..Default::default()
    }
}

pub fn current_request(source: &PeerInstance, after: &str, limit: u32) -> api::ReadCurrentRequest {
    api::ReadCurrentRequest {
        expected_mac: Some(peer(source)).into(),
        after: after.into(),
        limit,
        ..Default::default()
    }
}

pub fn ack_request(
    source: &PeerInstance,
    after_sequence: u64,
    limit: u32,
) -> api::ReadAcknowledgementsRequest {
    api::ReadAcknowledgementsRequest {
        expected_mac: Some(peer(source)).into(),
        after_sequence,
        limit,
        ..Default::default()
    }
}

pub fn ack_page(reply: api::ReadAcknowledgementsReply) -> api::AcknowledgementsPage {
    match reply.result.unwrap() {
        api::read_acknowledgements_reply::Result::Page(page) => *page,
        _ => panic!("same-generation read must return a page"),
    }
}

pub fn assert_frame<T: Message + serde::Serialize>(value: &T) {
    assert!(value.try_encoded_len().unwrap() as usize <= crate::p19_writeback::CONTROL_BYTES);
    assert!(serde_json::to_vec(value).unwrap().len() <= crate::p19_writeback::CONTROL_BYTES);
}

pub fn assert_current(page: &api::CurrentPage, fixture: &Fixture, index: usize) {
    assert_eq!(page.mount_id, fixture.options.catalog.mount_id);
    assert_eq!(
        page.space.as_option().unwrap().workspace_id,
        support::space().workspace_id
    );
    assert!(!page.required_applied.is_empty());
    let row = &page.entries[0];
    assert_eq!(row.session_id, fixture.sessions[index]);
    assert_eq!(row.phase, api::WritebackPhase::Published);
    let published = row.published.as_option().unwrap();
    assert!(!published.remote_acknowledged);
    receipt_eq(
        published.receipt.as_option().unwrap(),
        &fixture.receipts[index],
    );
    assert_frame(page);
}

fn receipt_eq(actual: &api::FileReceipt, expected: &FileReceipt) {
    assert_eq!(actual.operation_id, expected.operation_id);
    assert_eq!(actual.canonical_item_id, expected.canonical_item_id);
    assert_eq!(actual.catalog_revision, expected.catalog_revision);
    let file = actual.file.as_option().unwrap();
    assert_eq!(file.hash, expected.file.hash);
    assert_eq!(file.size, expected.file.size);
    assert_eq!(file.media_type, expected.file.media_type);
}

pub fn verify_observation(
    entry: &api::AcknowledgedObservation,
    source: &PeerInstance,
    target: &PeerInstance,
    fixture: &Fixture,
    expected: &[(String, FileReceipt)],
) {
    let ready = entry.received.as_option().unwrap();
    let request = ready.request.as_option().unwrap();
    assert_eq!(request.source.as_option().unwrap(), &peer(source));
    assert_eq!(request.target.as_option().unwrap(), &peer(target));
    assert_eq!(request.mount_id, fixture.options.catalog.mount_id);
    assert_eq!(
        request.space.as_option().unwrap().workspace_id,
        support::space().workspace_id
    );
    assert!(!request.source_epoch.is_empty());
    assert!(!request.required_applied.is_empty());
    let receipt = &expected
        .iter()
        .find(|(session, _)| session == &request.session_id)
        .unwrap()
        .1;
    receipt_eq(request.receipt.as_option().unwrap(), receipt);
    assert_eq!(ready.verified_hash, receipt.file.hash);
    assert_eq!(ready.verified_size, receipt.file.size);
    assert_eq!(ready.verified_bytes, receipt.file.size);
    for required in &request.required_applied {
        assert!(
            ready
                .nas_applied
                .iter()
                .any(|actual| actual.peer_id == required.peer_id
                    && actual.counter >= required.counter)
        );
    }
}

pub async fn prepare(
    root: &Path,
    count: usize,
) -> (Fixture, Arc<TroveHost>, Vec<(String, FileReceipt)>) {
    let (mut fixture, mac) = Fixture::new(&root.join("mac")).await;
    let mut expected: Vec<_> = fixture
        .sessions
        .iter()
        .cloned()
        .zip(fixture.receipts.iter().cloned())
        .collect();
    if count == 2 {
        return (fixture, mac, expected);
    }
    assert_eq!(count, 130);
    mac.close().await.unwrap();
    drop(mac);
    fixture.options.writeback.max_sessions = 144;
    // Exclusively use this CLOSED fixture's existing Store/CAS, just as the
    // original writeback fixture does. Never query a live host database or copy it.
    let store = Arc::new(
        weft_storage::Store::open_existing(&format!(
            "sqlite:{}",
            fixture.root.join("library.sqlite").display()
        ))
        .await
        .unwrap(),
    );
    let files = weft_core::files::FileStore::open(fixture.root.join("cas")).unwrap();
    let writeback = weft_writeback::Writeback::open(
        store.clone(),
        files.clone(),
        fixture.root.join("mount-dirty"),
        fixture.options.writeback.clone(),
        fixture::acquire_use(&files).await,
    )
    .await
    .unwrap();
    let mut previous = fixture.receipts[1].file.clone();
    for _ in 2..count {
        let session = support::id();
        let receipt =
            fixture::publish(&writeback, &files, &fixture.item, &session, previous, SMALL).await;
        previous = receipt.file.clone();
        expected.push((session, receipt));
    }
    writeback.close().await.unwrap();
    drop(writeback);
    drop(files);
    let store = Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("closed writeback must release the fixture Store"));
    store.close().await.unwrap();
    let mac = fixture.reopen().await;
    (fixture, mac, expected)
}

pub async fn source_request(
    mac: &TroveHost,
    fixture: &Fixture,
    source: PeerInstance,
    target: PeerInstance,
) -> crate::p19_writeback::types::Request {
    let mut after = String::new();
    loop {
        let page = mac.files().writeback_page(after, 128).await.unwrap();
        if let Some(row) = page
            .entries
            .iter()
            .find(|row| row.request.session_id == fixture.sessions[0])
        {
            let receipt = row.published_receipt().unwrap().unwrap();
            assert_eq!(receipt, fixture.receipts[0]);
            assert!(!row.pending.as_ref().unwrap().remote_acknowledged);
            return crate::p19_writeback::types::Request {
                source,
                target,
                space: page.space,
                mount_id: page.mount_id,
                session_id: row.request.session_id.clone(),
                receipt: crate::p19_writeback::types::Receipt {
                    operation_id: receipt.operation_id,
                    canonical_item_id: receipt.canonical_item_id,
                    file: receipt.file,
                    catalog_revision: receipt.catalog_revision,
                },
                source_epoch: page.source_epoch,
                required_applied: page.required_applied,
            };
        }
        assert!(
            !page.exhausted,
            "the original published receipt must still be pending"
        );
        after = page.through;
    }
}
