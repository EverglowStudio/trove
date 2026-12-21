use super::*;
use tokio::sync::mpsc;

const NOW: i64 = 1_800_000_000_000;
const MEMBERS: [&str; 2] = ["book:page:1", "book:page:2"];

#[derive(Clone)]
struct Pages {
    describes: mpsc::UnboundedSender<String>,
}

fn bytes(member: &str, source: bool) -> Vec<u8> {
    let variant = if source { ORIGINAL } else { READING };
    [variant, member.as_bytes()].concat()
}

impl Plugin for Pages {
    fn manifest(&self) -> Manifest {
        Fixture(Arc::default(), None).manifest()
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

#[test]
fn single_request_survives_restart_and_continuous_finishes_the_other_page() {
    run_import_contract(success);
}

#[tokio::main(flavor = "current_thread")]
async fn success() {
    let (describes, mut calls) = mpsc::unbounded_channel();
    let plugin = Pages { describes };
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
