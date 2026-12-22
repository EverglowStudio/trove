use super::*;
use tokio::sync::mpsc;

const NOW: i64 = 1_800_000_000_000;
const MEMBERS: [&str; 2] = ["book:page:1", "book:page:2"];

#[derive(Clone)]
struct Pages {
    manifest: Manifest,
    describes: mpsc::UnboundedSender<String>,
    reply: Reply,
}

#[derive(Clone, Copy)]
enum Reply {
    Source,
    Uncertain,
    MissingFirst,
    WaitForCancellation,
}

fn pages(reply: Reply) -> (Pages, mpsc::UnboundedReceiver<String>) {
    let (describes, calls) = mpsc::unbounded_channel();
    let manifest = Fixture(Arc::default(), None).manifest();
    (
        Pages {
            manifest,
            describes,
            reply,
        },
        calls,
    )
}

fn bytes(member: &str, source: bool) -> Vec<u8> {
    let variant = if source { ORIGINAL } else { READING };
    [variant, member.as_bytes()].concat()
}

impl Plugin for Pages {
    fn manifest(&self) -> Manifest {
        self.manifest.clone()
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let input: Value = serde_json::from_slice(&request.context).unwrap();
        let source = !input["quality_upgrade"].is_null();
        let member = request.target;
        if source {
            self.describes.send(member.clone()).unwrap();
            assert!(request.describe_only && request.page_size == 1);
            assert_eq!(input["quality_upgrade"]["member_key"], member);
            assert_eq!(
                input["quality_upgrade"]["expected_hash"],
                blake3::hash(&bytes(&member, false)).to_hex().as_str()
            );
            match self.reply {
                Reply::MissingFirst if member == MEMBERS[0] => {
                    return Err(ConnectError::failed_precondition(
                        "quality_source_unavailable",
                    ));
                }
                Reply::Source | Reply::MissingFirst => {}
                Reply::Uncertain => {
                    return Err(ConnectError::failed_precondition(
                        "quality_charge_uncertain",
                    ));
                }
                Reply::WaitForCancellation => {
                    call.cancelled.cancelled().await;
                    return Err(ConnectError::canceled("stopped"));
                }
            }
        }
        let ordinal = MEMBERS.iter().position(|key| *key == member).unwrap() + 1;
        let body = bytes(&member, source);
        let mut metadata = public_metadata(source, &body);
        metadata["media"]["external_id"]["value"] = json!(member);
        metadata["media"]["page_ordinal"] = json!(ordinal);
        let entry = Target {
            id: member,
            display_name: "page.jpg".into(),
            size: Some(body.len() as u64),
            version: if source { "v2".into() } else { "v1".into() },
            public_metadata: serde_json::to_vec(&metadata).unwrap(),
            ..Default::default()
        };
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(entry).into(),
            ..Default::default()
        })])))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        let body = bytes(&request.target.id, request.target.version == "v2");
        let len = body.len() as u64;
        Ok(Box::pin(futures::stream::iter([
            Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                data: body,
                ..Default::default()
            }),
            Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: len,
                complete: true,
                ..Default::default()
            }),
        ])))
    }
}

async fn prepare(plugin: &Pages, expires_at_ms: i64) -> (TestHost, String) {
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(NOW)).await;
    host.attach_plugin(plugin.clone()).await;
    let store = &host.management.store;
    let account = create_account(store, PROVIDER, "reader")
        .await
        .account
        .id
        .to_string();
    for member in MEMBERS {
        import(&host, PROVIDER, "v1", &account, member, json!({})).await;
    }
    assert_eq!(
        store
            .quality_stats(SPACE, PROVIDER, "source")
            .await
            .unwrap()
            .ready,
        2
    );
    let policy = json!({
        "mode":"single", "workspace":SPACE, "execution_node_id":store.node_id,
        "provider":PROVIDER, "account_ref":account, "route":"direct",
        "single_request":{"request_id":id(), "expires_at_ms":expires_at_ms}
    });
    std::fs::write(
        host._root.path().join("quality-backfill.json"),
        policy.to_string(),
    )
    .unwrap();
    (host, account)
}

async fn restart(host: TestHost, plugin: &Pages, now: i64) -> TestHost {
    let mut host = TestHost::open_with_time(host.close().await, Some(now)).await;
    host.attach_plugin(plugin.clone()).await;
    host
}

async fn wait_for_describe(host: &TestHost, calls: &mut mpsc::UnboundedReceiver<String>) {
    let _ticks = host.management.start_history_scheduler_for_test(SPACE);
    tokio::time::timeout(Duration::from_secs(12), calls.recv())
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn single_request_waits_for_both_capabilities_across_provider_upgrades() {
    run_import_contract(mixed_versions);
}

#[tokio::main(flavor = "current_thread")]
async fn mixed_versions() {
    let (mut plugin, mut calls) = pages(Reply::Source);
    let supported = plugin.manifest.metadata.clone();
    let legacy = ProviderManifestMetadata {
        quality_upgrade: true,
        ..Default::default()
    };
    plugin.manifest.metadata = serde_json::to_vec(&legacy).unwrap();
    assert_eq!(
        plugin.manifest.metadata.as_slice(),
        br#"{"quality_upgrade":true}"#
    );
    // Ordinary import still creates both candidates on the legacy generation.
    let (host, _) = prepare(&plugin, NOW + 900_000).await;
    let check_deferred = |report: Value, count: u64| {
        assert_eq!(report["single_consumed"], false, "{report}");
        assert_eq!(report["queue"]["deferred"], count, "{report}");
        assert_eq!(report["queue"]["unknown"], 0, "{report}");
    };
    check_deferred(status(&host).await, 1);
    assert!(calls.try_recv().is_err());

    plugin.manifest.artifact = "v2".into();
    plugin.manifest.metadata = br#"{"quality_views_only_v2":true}"#.to_vec();
    let host = restart(host, &plugin, NOW + 300_001).await;
    check_deferred(status(&host).await, 2);
    assert!(calls.try_recv().is_err());

    plugin.manifest.artifact = "v3".into();
    plugin.manifest.metadata = supported;
    let host = restart(host, &plugin, NOW + 600_002).await;
    let report = status(&host).await;
    assert_eq!(report["single_consumed"], true, "{report}");
    assert_eq!(report["queue"]["succeeded"], 1, "{report}");
    assert_eq!(report["queue"]["unknown"], 0);
    host.close().await;
    assert!(MEMBERS.contains(&calls.try_recv().unwrap().as_str()));
    assert!(calls.try_recv().is_err());
}

#[test]
fn single_request_survives_restart_and_continuous_finishes_the_other_page() {
    run_import_contract(success);
}

#[tokio::main(flavor = "current_thread")]
async fn success() {
    let (plugin, mut calls) = pages(Reply::Source);
    let (host, account) = prepare(&plugin, NOW + 600_000).await;
    let first = status(&host).await;
    assert_eq!(first["mode"], "single");
    assert_eq!(first["single_consumed"], true, "{first}");
    assert_eq!(first["queue"]["succeeded"], 1, "{first}");
    assert_eq!(first["queue"]["ready"], 1);
    let member = calls.try_recv().unwrap();

    // The provider generation window has elapsed but the same permit is still valid.
    let host = restart(host, &plugin, NOW + 300_001).await;
    let replay = status(&host).await;
    assert_eq!(replay["mode"], "single");
    assert_eq!(replay["single_consumed"], true, "{replay}");
    assert_eq!(replay["queue"]["succeeded"], 1);
    assert_eq!(replay["queue"]["ready"], 1);
    let mut host = TestHost::open_with_time(host.close().await, Some(NOW + 300_002)).await;
    assert!(calls.try_recv().is_err());

    configure(&host, &account, "continuous");
    host.attach_plugin(plugin).await;
    let resumed = status(&host).await;
    assert_eq!(resumed["queue"]["succeeded"], 2, "{resumed}");
    let page = scan(
        &Library::local(host.owner.clone(), SPACE),
        &host.management.store,
        PROVIDER,
        "",
        128,
        &Evidence::default(),
    )
    .await
    .unwrap();
    assert_eq!(page.verified, 2, "{page:?}");
    host.close().await;
    assert_ne!(calls.try_recv().unwrap(), member);
    assert!(calls.try_recv().is_err());
}

#[test]
fn single_request_never_replays_after_an_uncertain_charge_or_cancellation() {
    for reply in [Reply::Uncertain, Reply::WaitForCancellation] {
        run_import_contract(move || interrupted(reply));
    }
}

#[tokio::main(flavor = "current_thread")]
async fn interrupted(reply: Reply) {
    let (mut plugin, mut calls) = pages(reply);
    let (host, _) = prepare(&plugin, NOW + 600_000).await;
    if matches!(reply, Reply::WaitForCancellation) {
        wait_for_describe(&host, &mut calls).await;
        tokio::time::timeout(Duration::from_secs(8), host.management.close())
            .await
            .unwrap()
            .unwrap();
    } else {
        let uncertain = status(&host).await;
        calls.try_recv().unwrap();
        assert_eq!(uncertain["single_consumed"], true, "{uncertain}");
        assert_eq!(uncertain["queue"]["unknown"], 1);
    }

    plugin.reply = Reply::Source;
    let host = restart(host, &plugin, NOW + 300_001).await;
    assert_no_replay(host).await;
    assert!(calls.try_recv().is_err());
}

async fn assert_no_replay(host: TestHost) {
    let replay = status(&host).await;
    assert_eq!(replay["mode"], "single");
    assert_eq!(replay["single_consumed"], true, "{replay}");
    assert_eq!(replay["queue"]["unknown"], 1);
    assert_eq!(replay["queue"]["ready"], 1);
    assert_eq!(replay["queue"]["succeeded"], 0);
    host.close().await;
}

#[test]
fn single_request_is_durable_before_describe_can_return() {
    run_import_contract(|| {
        let (mut plugin, mut calls) = pages(Reply::WaitForCancellation);
        let root = lose_owner(&plugin, &mut calls);
        plugin.reply = Reply::Source;
        recover_owner(root, plugin);
        assert!(calls.try_recv().is_err());
    });
}

#[tokio::main(flavor = "current_thread")]
async fn lose_owner(
    plugin: &Pages,
    calls: &mut mpsc::UnboundedReceiver<String>,
) -> tempfile::TempDir {
    let (host, _) = prepare(plugin, NOW + 1_800_000).await;
    wait_for_describe(&host, calls).await;
    // Drop this runtime with Describe in flight. No graceful close, settlement or status write.
    host._root
}

#[tokio::main(flavor = "current_thread")]
async fn recover_owner(root: tempfile::TempDir, plugin: Pages) {
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(NOW + 1));
    let now = clock.clone();
    let mut host = TestHost::open_with_clock(
        root,
        Some(Arc::new(move || now.load(Ordering::SeqCst))),
        None,
    )
    .await;
    let store = &host.management.store;
    let stats = store
        .quality_stats(SPACE, PROVIDER, "source")
        .await
        .unwrap();
    assert_eq!((stats.leased, stats.ready), (1, 1), "{stats:?}");
    store.recover_dispatches_on_owner_start().await.unwrap();
    // Both the abandoned provider window and the page lease expire before the permit.
    clock.store(NOW + 900_001, Ordering::SeqCst);
    host.attach_plugin(plugin).await;
    assert_no_replay(host).await;
}

#[test]
fn expired_single_request_leaves_both_candidates_ready() {
    run_import_contract(expired);
}

#[tokio::main(flavor = "current_thread")]
async fn expired() {
    let (plugin, mut calls) = pages(Reply::Source);
    let (host, _) = prepare(&plugin, NOW + 300_001).await;
    let host = restart(host, &plugin, NOW + 300_001).await;
    let report = status(&host).await;
    assert_eq!(report["mode"], "single");
    assert_eq!(report["single_consumed"], false, "{report}");
    assert_eq!(report["queue"]["ready"], 2);
    assert_eq!(report["queue"]["succeeded"], 0);
    host.close().await;
    assert!(calls.try_recv().is_err());
}

#[test]
fn a_durable_single_claim_rechecks_both_accounts_and_the_policy() {
    run_import_contract(revoke);
}

#[tokio::main(flavor = "current_thread")]
async fn revoke() {
    for operation in 0..3 {
        let (plugin, mut calls) = pages(Reply::Source);
        let (host, content) = prepare(&plugin, NOW + 600_000).await;
        let quota = create_account(&host.management.store, PROVIDER, "budget")
            .await
            .account
            .id
            .to_string();
        let path = host._root.path().join("quality-backfill.json");
        let mut policy: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        policy["quota_account_ref"] = json!(quota);
        std::fs::write(&path, policy.to_string()).unwrap();
        let manager = Arc::downgrade(&host.management);
        let key = if operation == 0 { content } else { quota };
        *host.management.allowance_claim_hook.lock().unwrap() = Some(Arc::new(move || {
            let host = manager.upgrade().unwrap();
            let key = key.clone();
            let path = path.clone();
            Box::pin(async move {
                if operation == 2 {
                    std::fs::remove_file(path).unwrap();
                } else {
                    host.store.delete_credential(&key, 1, &id()).await.unwrap();
                }
            })
        }));
        let report = status(&host).await;
        assert_eq!(report["single_consumed"], true, "{report}");
        assert_eq!(report["queue"]["ready"], 2, "{report}");
        assert!(calls.try_recv().is_err());
        host.close().await;
    }
}

async fn selected_id(host: &TestHost, member: &str) -> String {
    let page = scan(
        &Library::local(host.owner.clone(), SPACE),
        &host.management.store,
        PROVIDER,
        "",
        128,
        &Evidence::default(),
    )
    .await
    .unwrap();
    let c = page
        .candidates
        .iter()
        .find(|c| c.member_key == member)
        .unwrap();
    let key =
        serde_json::to_vec(&("source", &c.work_key, member, &c.revision, &c.file.hash)).unwrap();
    crate::store::records::row_id(
        "quality-task",
        SPACE,
        PROVIDER,
        &blake3::hash(&key).to_hex(),
    )
}

fn select_page(host: &TestHost, task: &str) {
    let path = host._root.path().join("quality-backfill.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["single_task_id"] = json!(task);
    config["single_request"]["request_id"] = json!(id());
    std::fs::write(path, config.to_string()).unwrap();
}

#[test]
fn single_target_only_dispatches_the_selected_page_across_restart() {
    run_import_contract(selected_page);
}

#[tokio::main(flavor = "current_thread")]
async fn selected_page() {
    let (plugin, mut calls) = pages(Reply::Source);
    let (host, _) = prepare(&plugin, NOW + 600_000).await;
    select_page(&host, &selected_id(&host, MEMBERS[1]).await);
    let report = status(&host).await;
    assert_eq!(report["single_consumed"], true, "{report}");
    assert_eq!(report["queue"]["ready"], 1);
    assert_eq!(report["queue"]["succeeded"], 1);
    assert_eq!(calls.try_recv().unwrap(), MEMBERS[1]);
    let host = restart(host, &plugin, NOW + 300_001).await;
    let report = status(&host).await;
    assert_eq!(report["single_consumed"], true);
    assert_eq!(report["queue"]["ready"], 1);
    assert_eq!(report["queue"]["succeeded"], 1);
    host.close().await;
    assert!(calls.try_recv().is_err());
}

#[test]
fn single_target_replacement_waits_for_a_distinct_explicit_permit_after_no_source() {
    run_import_contract(|| {
        for reply in [Reply::MissingFirst, Reply::Uncertain, Reply::Source] {
            replace_spent(reply);
        }
    });
}

#[tokio::main(flavor = "current_thread")]
async fn replace_spent(reply: Reply) {
    let (plugin, mut calls) = pages(reply);
    let (host, _) = prepare(&plugin, NOW + 900_000).await;
    let second = selected_id(&host, MEMBERS[1]).await;
    select_page(&host, &selected_id(&host, MEMBERS[0]).await);
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(NOW));
    let now = clock.clone();
    let mut host = TestHost::open_with_clock(
        host.close().await,
        Some(Arc::new(move || now.load(Ordering::SeqCst))),
        None,
    )
    .await;
    host.attach_plugin(plugin).await;
    let initial = status(&host).await;
    assert_eq!(initial["single_consumed"], true, "{initial}");
    assert_eq!(calls.try_recv().unwrap(), MEMBERS[0]);
    select_page(&host, &second);
    // Advance the injected clock through runner collection and the next poll.
    let path = host._root.path().join("quality-status.json");
    std::fs::remove_file(&path).unwrap();
    let updated = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            clock
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |t| {
                    (t < NOW + 750_000).then_some(t + 75_000)
                })
                .ok();
            host.management.store.schedule_changed.notify_one();
            if let Ok(bytes) = tokio::fs::read(&path).await {
                let r: Value = serde_json::from_slice(&bytes).unwrap();
                if r["observed_ms"].as_i64().unwrap() > NOW {
                    break r;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(updated["single_consumed"], true, "{updated}");
    host.close().await;
    if matches!(reply, Reply::MissingFirst) {
        assert_eq!(updated["queue"]["succeeded"], 1, "{updated}");
        assert_eq!(updated["queue"]["blocked"], 1);
        assert_eq!(calls.try_recv().unwrap(), MEMBERS[1]);
    } else {
        assert_eq!(updated["queue"]["ready"], 1);
    }
    assert!(calls.try_recv().is_err());
}

#[test]
fn single_target_missing_never_falls_through_to_a_ready_page() {
    run_import_contract(missing);
}
#[tokio::main(flavor = "current_thread")]
async fn missing() {
    let (plugin, mut calls) = pages(Reply::Source);
    let (host, _) = prepare(&plugin, NOW + 600_000).await;
    select_page(&host, &format!("ext:quality-task:{}", "0".repeat(64)));
    let report = status(&host).await;
    assert_eq!(report["single_consumed"], false);
    assert_eq!(report["queue"]["ready"], 2);
    assert_eq!(report["queue"]["succeeded"], 0);
    host.close().await;
    assert!(calls.try_recv().is_err());
}
