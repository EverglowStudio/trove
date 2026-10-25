#![cfg(all(target_os = "macos", feature = "nas"))]
//! Real FileHost/writeback and Pair/TLS/CAS observation contracts. No synthetic ACKs.
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "p19_writeback_support/mod.rs"]
mod fixture;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "p19_ack_observation_support/mod.rs"]
mod observation_support;
#[path = "../src/bin/p19_support/mod.rs"]
mod p19_support;
#[path = "../src/bin/p19_writeback/mod.rs"]
pub mod p19_writeback;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "../src/bin/trove-nas/runtime.rs"]
pub mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "p19_support/mod.rs"]
pub mod support;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;

use fixture::Fixture;
use observation_support::*;
use p19_writeback::{config::ReceiverConfig, mac::MacRole, observation::api};
use runtime::NasHost;
use std::time::Duration;
use support::{WAIT, id, space};
use weft_core::ErrorCode;

#[tokio::test(flavor = "current_thread")]
async fn current_page_uses_real_receipts_and_dropped_reads_drain_before_close() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let (fixture, mac) = Fixture::new(&temporary.path().join("mac")).await;
    let config = mac_config(temporary.path(), mac.files().owner().identity(), &id());
    let role = MacRole::listen(
        mac.clone(),
        config.clone(),
        space(),
        fixture.options.catalog.mount_id.clone(),
        "nas".into(),
    )
    .await
    .unwrap();
    let identity = role.identity();
    let observations = role.observations();
    let pair = observation_pair(temporary.path(), &role, &config);
    let rpc = rpc(&pair);
    let first = rpc
        .read_current(current_request(&identity, "", 1))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(first.entries.len(), 1);
    assert!(!first.exhausted);
    assert_eq!(first.through, fixture.sessions[0]);
    assert_current(&first, &fixture, 0);
    let second = rpc
        .read_current(current_request(&identity, &first.through, 1))
        .await
        .unwrap()
        .into_owned();
    assert_current(&second, &fixture, 1);
    assert!(
        !second.exhausted,
        "raw full page retains original exhaustion semantics"
    );
    let end = rpc
        .read_current(current_request(&identity, &second.through, 1))
        .await
        .unwrap()
        .into_owned();
    assert!(end.entries.is_empty());
    assert_eq!(end.through, second.through);
    assert!(end.exhausted);
    assert_eq!(
        ack_page(
            rpc.read_acknowledgements(ack_request(&identity, 0, 128))
                .await
                .unwrap()
                .into_owned()
        )
        .head,
        0
    );

    let mut wrong = identity.clone();
    wrong.node_id = id();
    assert_eq!(
        rpc.read_current(current_request(&wrong, "", 1))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    wrong = identity.clone();
    wrong.service_generation = id();
    assert_eq!(
        rpc.read_current(current_request(&wrong, "", 1))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(matches!(
        rpc.read_acknowledgements(ack_request(&wrong, 0, 1))
            .await
            .unwrap()
            .into_owned()
            .result,
        Some(api::read_acknowledgements_reply::Result::GenerationChanged(
            _
        ))
    ));
    assert_eq!(
        rpc.read_acknowledgements(ack_request(&identity, 1, 1))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        rpc.read_current(current_request(&identity, "", 129))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    // A rejected writeback mutation must not create an observation or acknowledge V1.
    assert!(
        mac.files()
            .acknowledge_writeback(fixture.sessions[0].clone(), fixture.receipts[1].clone())
            .await
            .is_err()
    );
    fixture.pending(&mac, 0).await;

    // Current-thread scheduling makes the bounded admission deterministic:
    // the first poll owns a real read task before that task can execute.
    let mut first = Box::pin(observations.read_current(current_request(&identity, "", 128)));
    assert!(futures::poll!(first.as_mut()).is_pending());
    let completion = observations.current_completion_for_contract();
    assert!(
        matches!(observations.read_current(current_request(&identity, "", 128)).await,
        Err(p19_support::Error::Connect(error)) if error.code == ErrorCode::ResourceExhausted)
    );
    drop(first);
    let address = role.listen;
    let mut close = Box::pin(role.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    tokio::time::timeout(WAIT, role.close())
        .await
        .unwrap()
        .unwrap();
    // This retained result is from the exact abandoned read, not a second query.
    let completed = completion.await.unwrap();
    assert_eq!(completed.entries.len(), 2);
    assert_eq!(
        completed.entries[0]
            .published
            .as_option()
            .unwrap()
            .receipt
            .as_option()
            .unwrap()
            .operation_id,
        fixture.receipts[0].operation_id
    );
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
    assert!(
        matches!(observations.read_current(current_request(&identity, "", 128)).await,
        Err(p19_support::Error::Connect(error)) if error.code == ErrorCode::Canceled)
    );
    fixture.pending(&mac, 0).await;
    fixture.pending(&mac, 1).await;
    mac.close().await.unwrap();
    pair.close().await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires its own fresh P19_TEST_DATABASE_URL_FILE; central PG queue only"]
async fn real_receipt_observations_survive_retirement_and_report_restart_generation() {
    real_receipts(2, false).await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires its own fresh P19_TEST_DATABASE_URL_FILE; central PG queue only"]
async fn real_ack_codec_fault_reports_gap_without_failing_ack_or_retirement() {
    real_receipts(2, true).await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires its own fresh P19_TEST_DATABASE_URL_FILE; central PG queue only"]
async fn real_130_sessions_evict_old_observations_without_pausing_retirement() {
    real_receipts(130, false).await;
}

async fn real_receipts(count: usize, codec_fault: bool) {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let input = support::input(temporary.path());
    let (fixture, mac, expected) = prepare(temporary.path(), count).await;
    let nas = NasHost::initialize(input.config.clone()).await.unwrap();
    let nas_id = nas.owner().identity().to_owned();
    nas.close().await.unwrap();
    drop(nas);
    let mut config = mac_config(temporary.path(), mac.files().owner().identity(), &nas_id);
    let role = MacRole::listen(
        mac.clone(),
        config.clone(),
        space(),
        fixture.options.catalog.mount_id.clone(),
        "nas".into(),
    )
    .await
    .unwrap();
    config.listen = role.listen;
    let source = role.identity();
    let observer_pair = observation_pair(temporary.path(), &role, &config);
    let rpc = rpc(&observer_pair);
    let mut nas_config = input.config;
    nas_config.writeback = Some(ReceiverConfig {
        workspace_id: space().workspace_id,
        mount_id: fixture.options.catalog.mount_id.clone(),
        expected_nas_node_id: nas_id.clone(),
        expected_mac_node_id: source.node_id.clone(),
        mac_pair_file: temporary.path().join("mac-pair.json"),
    });
    let nas = NasHost::open(nas_config).await.unwrap();
    let pair = fixture::connect_mac(&mac, temporary.path(), nas.endpoints().unwrap().listen).await;
    let target = p19_writeback::peer::identify(&pair.client(), &space(), &nas_id)
        .await
        .unwrap();

    // Real receiver rejection cannot create a local successful observation.
    let mut wrong = if count == 2 {
        fixture
            .request(&mac, 0, source.clone(), target.clone())
            .await
    } else {
        source_request(&mac, &fixture, source.clone(), target.clone()).await
    };
    wrong.target.service_generation = id();
    let receiver = p19_writeback::rpc::ReceiverClient::new(pair.client()).unwrap();
    assert!(fixture::ready(&receiver, &wrong).await.is_err());
    assert_eq!(
        ack_page(
            rpc.read_acknowledgements(ack_request(&source, 0, 128))
                .await
                .unwrap()
                .into_owned()
        )
        .head,
        0
    );
    source_request(&mac, &fixture, source.clone(), target.clone()).await;
    if codec_fault {
        role.observations().fail_next_encoding_for_contract();
    }
    // Drop the coarse watch entirely. All records must come from the actual ACK
    // success site while the product coordinator still retires normally.
    drop(role.start_coordinator().unwrap());
    let page = tokio::time::timeout(Duration::from_secs(180), async {
        loop {
            let page = ack_page(
                rpc.read_acknowledgements(ack_request(&source, 0, 128))
                    .await
                    .unwrap()
                    .into_owned(),
            );
            if page.head == count as u64 {
                break page;
            }
            assert!(page.head < count as u64);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let floor = if codec_fault {
        1
    } else {
        count.saturating_sub(128) as u64
    };
    assert_eq!(page.floor, floor);
    assert_eq!(
        page.gap
            .as_option()
            .map(|gap| (gap.requested_after, gap.unavailable_through)),
        (floor > 0).then_some((0, floor))
    );
    let mut after = floor;
    let mut records = Vec::new();
    loop {
        let response = rpc
            .read_acknowledgements(ack_request(&source, after, 16))
            .await
            .unwrap()
            .into_owned();
        assert_frame(&response);
        let page = ack_page(response);
        assert!(page.gap.as_option().is_none());
        for entry in page.entries {
            assert_eq!(entry.sequence, after + 1);
            verify_observation(&entry, &source, &target, &fixture, &expected);
            after = entry.sequence;
            records.push(entry);
        }
        assert_eq!(page.through, after);
        if page.exhausted {
            break;
        }
    }
    assert_eq!(after, count as u64);
    assert_eq!(records.len(), count - floor as usize);
    if count == 2 && !codec_fault {
        assert_ne!(
            records[0]
                .received
                .as_option()
                .unwrap()
                .request
                .as_option()
                .unwrap()
                .receipt,
            records[1]
                .received
                .as_option()
                .unwrap()
                .request
                .as_option()
                .unwrap()
                .receipt
        );
    }
    if count > 2 {
        let repeated: Vec<_> = records
            .iter()
            .filter(|entry| {
                entry
                    .received
                    .as_option()
                    .unwrap()
                    .request
                    .as_option()
                    .unwrap()
                    .receipt
                    .as_option()
                    .unwrap()
                    .file
                    .as_option()
                    .unwrap()
                    .size
                    == SMALL.len() as u64
            })
            .collect();
        assert!(repeated.len() > 1);
        let a = repeated[0]
            .received
            .as_option()
            .unwrap()
            .request
            .as_option()
            .unwrap();
        let b = repeated[1]
            .received
            .as_option()
            .unwrap()
            .request
            .as_option()
            .unwrap();
        assert_eq!(
            a.receipt.as_option().unwrap().file,
            b.receipt.as_option().unwrap().file
        );
        assert_ne!(
            a.receipt.as_option().unwrap().operation_id,
            b.receipt.as_option().unwrap().operation_id
        );
        assert_ne!(a.session_id, b.session_id);
    }
    // No manual ACK or retire: actual product retirement proves that an encoding
    // fault did not return a business failure or stop the coordinator.
    tokio::time::timeout(WAIT, async {
        loop {
            let current = rpc
                .read_current(current_request(&source, "", 128))
                .await
                .unwrap()
                .into_owned();
            if current.entries.is_empty() && current.exhausted {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    fixture::contents(&nas, &fixture.receipts[0], &fixture.bytes[0]).await;
    fixture::contents(&nas, &fixture.receipts[1], &fixture.bytes[1]).await;
    if count > 2 {
        fixture::contents(&nas, &expected.last().unwrap().1, SMALL).await;
    }
    assert!(
        !nas.owner()
            .item_file_state(space(), fixture.item.clone())
            .await
            .unwrap()
            .selected
    );
    let saved = ack_page(
        rpc.read_acknowledgements(ack_request(&source, floor, 128))
            .await
            .unwrap()
            .into_owned(),
    );
    assert_eq!(saved.entries.len(), count - floor as usize);
    role.close().await.unwrap();
    nas.close().await.unwrap();
    mac.close().await.unwrap();
    pair.close().await;
    observer_pair.close().await;
    drop((receiver, pair, observer_pair, rpc, role, nas, mac));

    // Reopen has an empty observation window. It cannot re-label retired old
    // receipts as a fresh Ready or attach the new generation to old ACK bits.
    let mac = fixture.reopen().await;
    let role = MacRole::listen(
        mac.clone(),
        config.clone(),
        space(),
        fixture.options.catalog.mount_id.clone(),
        "nas".into(),
    )
    .await
    .unwrap();
    assert_eq!(role.identity().node_id, source.node_id);
    assert_ne!(
        role.identity().service_generation,
        source.service_generation
    );
    let observer_pair = pair::Pair::read(
        &temporary.path().join("mac-pair.json"),
        &space().workspace_id,
    )
    .unwrap();
    let rpc = observation_support::rpc(&observer_pair);
    let changed = rpc
        .read_acknowledgements(ack_request(&source, after, 128))
        .await
        .unwrap()
        .into_owned();
    match changed.result.unwrap() {
        api::read_acknowledgements_reply::Result::GenerationChanged(value) => {
            assert_eq!(
                value.actual_source.as_option().unwrap().service_generation,
                role.identity().service_generation
            );
        }
        _ => panic!("old observation generation must not be resumed"),
    }
    let empty = ack_page(
        rpc.read_acknowledgements(ack_request(&role.identity(), 0, 128))
            .await
            .unwrap()
            .into_owned(),
    );
    assert_eq!((empty.head, empty.floor, empty.through), (0, 0, 0));
    assert!(empty.entries.is_empty());
    assert!(empty.gap.as_option().is_none());
    assert!(
        rpc.read_current(current_request(&role.identity(), "", 128))
            .await
            .unwrap()
            .into_owned()
            .entries
            .is_empty()
    );
    role.close().await.unwrap();
    mac.close().await.unwrap();
    observer_pair.close().await;
}
