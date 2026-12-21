mod allowance;
mod single;
use super::*;
use crate::store::quality::{Outcome, Pending};
use sha2::{Digest, Sha256};
use trove_core::library::{ItemContentKind, ItemFile, catalog::FILE_TYPE};

fn configure(host: &TestHost, account: &str, mode: &str) {
    let config = json!({"mode":mode, "workspace":SPACE,
        "execution_node_id":host.management.store.node_id, "provider":PROVIDER,
        "account_ref":account, "route":"direct"});
    std::fs::write(
        host._root.path().join("quality-backfill.json"),
        config.to_string(),
    )
    .unwrap();
}

async fn status(host: &TestHost) -> Value {
    let path = host._root.path().join("quality-status.json");
    if path.exists() {
        std::fs::remove_file(&path).unwrap();
    }
    let _ticks = host.management.start_history_scheduler_for_test(SPACE);
    await_report(host, "quality tick").await
}

// Once a scheduler is already running, it can finish its only tick while
// the test is releasing the provider. Never remove that tick's report.
async fn await_report(host: &TestHost, scenario: &str) -> Value {
    let path = host._root.path().join("quality-status.json");
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if let Ok(bytes) = tokio::fs::read(&path).await {
                return serde_json::from_slice(&bytes).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no quality report for {scenario}"))
}

#[test]
fn quality_preview_and_pending_recovery_recheck_authorization_without_provider() {
    run_import_contract(recovery);
}

#[tokio::main(flavor = "current_thread")]
async fn recovery() {
    let mut host = TestHost::open().await;
    let calls = Arc::new(AtomicUsize::new(0));
    host.attach_plugin(Fixture(calls.clone(), None)).await;
    let store = &host.management.store;
    let account = create_account(store, PROVIDER, "reader")
        .await
        .account
        .id
        .to_string();
    import(&host, PROVIDER, "v1", &account, "book:page:1", json!({})).await;
    configure(&host, "", "preview");
    let preview = status(&host).await;
    assert_eq!(preview["inventory"]["candidates"], 1, "{preview}");
    assert_eq!(preview["queue"]["ready"], 1);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let claim = store
        .quality_claim(SPACE, PROVIDER, "source", 60_000, None)
        .await
        .unwrap()
        .unwrap();
    let pending = Pending {
        command_id: id(),
        account_ref: account.clone(),
        quota_account_ref: None,
        file: ItemFile {
            size: ORIGINAL.len() as u64,
            hash: blake3::hash(ORIGINAL).to_hex().to_string(),
            media_type: "image/jpeg".into(),
        },
        sha256: format!("{:x}", Sha256::digest(ORIGINAL)),
        metadata: public_metadata(true, ORIGINAL),
    };
    store.quality_mark_dispatched(&claim).await.unwrap();
    let scratch = host
        ._root
        .path()
        .join(format!("quality-{}.part", pending.command_id));
    std::fs::write(&scratch, ORIGINAL).unwrap();
    store.quality_stage(&claim, pending.clone()).await.unwrap();

    // Simulate the process exiting after its File command, before attaching it.
    host._ingest
        .seal_staged_file(&scratch, pending.file.size, &pending.sha256)
        .await
        .unwrap();
    let library = Library::local(host.owner.clone(), SPACE);
    let created = library
        .apply(
            pending.command_id.clone(),
            None,
            vec![ItemMutation::Create {
                temp_id: "source".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "page.jpg".into(),
                properties: Default::default(),
                file: Some(pending.file.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = created.created_items["source"].clone();
    drop(library);
    store
        .quality_settle(&claim, Outcome::Cancelled)
        .await
        .unwrap();
    store.delete_credential(&account, 1, &id()).await.unwrap();
    configure(&host, &account, "continuous");
    let now = store.now_ms();
    let host = TestHost::open_with_time(host.close().await, Some(now + 1000)).await;
    let deferred = status(&host).await;
    assert_eq!(deferred["queue"]["pending"], 1, "{deferred}");
    assert_eq!(deferred["queue"]["deferred"], 1, "{deferred}");
    assert!(scratch.exists());
    host.management
        .store
        .restore_credential(
            &account,
            2,
            br#"{"version":1,"cookie":"session=fixture"}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();

    let host = TestHost::open_with_time(host.close().await, Some(now + 70_000)).await;
    let resumed = status(&host).await;
    assert_eq!(resumed["queue"]["succeeded"], 1, "{resumed}");
    assert_eq!(resumed["queue"]["pending"], 0);
    assert!(!scratch.exists());
    let library = Library::local(host.owner.clone(), SPACE);
    let page = scan(
        &library,
        &host.management.store,
        PROVIDER,
        "",
        128,
        &Evidence::default(),
    )
    .await
    .unwrap();
    assert_eq!(page.verified, 1);
    let item = library.get(file_id).await.unwrap();
    assert_eq!(item.summary.file.as_ref(), Some(&pending.file));
    assert!(
        item.properties
            .contains_key(trove_core::library::catalog::EXTERNAL_ID_PROPERTY)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(library);
    host.close().await;
}

#[test]
fn quality_only_real_limits_cool_down_ordinary_calls_and_unknown_never_replays() {
    run_import_contract(deferred);
}

#[tokio::main(flavor = "current_thread")]
async fn deferred() {
    for (message, paused, shared, unknown) in [
        ("quality_rate_limited", true, true, false),
        ("quality_account_deferred", true, false, false),
        ("quality_page_deferred", false, false, false),
        ("quality_charge_uncertain", false, false, true),
    ] {
        let now = 1_800_000_000_000;
        let mut host =
            TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
        let calls = Arc::new(AtomicUsize::new(0));
        host.attach_plugin(Fixture(calls.clone(), Some(message)))
            .await;
        let store = &host.management.store;
        let account = create_account(store, PROVIDER, "reader")
            .await
            .account
            .id
            .to_string();
        import(&host, PROVIDER, "v1", &account, "book:page:1", json!({})).await;
        configure(&host, &account, "continuous");
        let report = status(&host).await;
        assert_eq!(
            report["queue"]["deferred"],
            u64::from(!unknown),
            "{message} {report}"
        );
        assert_eq!(
            report["queue"]["unknown"],
            u64::from(unknown),
            "{message} {report}"
        );
        assert_eq!(
            report["paused_until_ms"].as_i64(),
            paused.then_some(now + 71_000),
            "{message} {report}"
        );
        assert_eq!(
            store
                .check_account_hold(SPACE, PROVIDER, &account)
                .await
                .unwrap(),
            shared.then_some(71_000),
            "{message}"
        );
        if unknown {
            let mut reopened =
                TestHost::open_with_time(host.close().await, Some(now + 86_400_000)).await;
            reopened
                .attach_plugin(Fixture(calls.clone(), Some(message)))
                .await;
            let after = status(&reopened).await;
            assert_eq!(after["queue"]["unknown"], 1);
            reopened.close().await;
        } else {
            host.close().await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
