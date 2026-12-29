//! Exercise the actual host, route, private account, CAS, scheduler and Catalog together.
use super::*;
use crate::quality_index::{Evidence, EvidenceRow, Origin, scan};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use weft_plugin_sdk::{DiscoveryFrame, ReadFrame, Target};

mod recovery;

const PROVIDER: &str = "trove.fixture";
const READING: &[u8] = b"reading copy";
const ORIGINAL: &[u8] = b"verified full size";

fn public_metadata(source: bool, body: &[u8]) -> Value {
    json!({
        "work": {"external_id":{"namespace":PROVIDER,"value":"book"},
            "title":"Gallery","source_url":"https://example.test/books/1"},
        "media": {"external_id":{"namespace":PROVIDER,"value":"book:page:1"},
            "name":"page.jpg","kind":"image","mime":"image/jpeg","page_ordinal":1,
            "variant_key": if source { "source" } else { "resized" }, "is_preferred":true,
            "ext":{"quality_revision":"r1","quality":if source { "verified" } else { "direct" },
                "quality_hash":blake3::hash(body).to_hex().as_str()}}
    })
}

struct Fixture(Arc<AtomicUsize>, Option<&'static str>);
impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        StubPlugin {
            plugin_id: PROVIDER.into(),
            artifact: "v1".into(),
            metadata: serde_json::to_vec(&ProviderManifestMetadata {
                quality_upgrade: true,
                quality_views_only_v2: true,
                ..Default::default()
            })
            .unwrap(),
        }
        .manifest()
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let input: Value = serde_json::from_slice(&request.context).unwrap();
        let source = !input["quality_upgrade"].is_null();
        let body = if source { ORIGINAL } else { READING };
        if source {
            assert_eq!(input["quality_upgrade"]["policy"], "views_only_v2");
            assert!(request.describe_only && request.page_size == 1);
            assert_eq!(
                input["quality_upgrade"]["expected_hash"],
                blake3::hash(READING).to_hex().as_str()
            );
            assert_eq!(input["quality_upgrade"]["revision"], "r1");
            assert!(call.invocation.account_ref.is_some());
            self.0.fetch_add(1, Ordering::SeqCst);
            if let Some(message) = self.1 {
                if message == "quality_charge_uncertain" {
                    return Err(ConnectError::failed_precondition(message));
                }
                let mut error = ConnectError::resource_exhausted(message);
                error
                    .trailers_mut()
                    .insert("retry-after", "71".parse().unwrap());
                return Err(error);
            }
            assert_eq!(input["quality_account"]["cookie"], "session=fixture");
        }
        let metadata = public_metadata(source, body);
        let entry = Target {
            id: request.target,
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
        let input: Value = serde_json::from_slice(&request.context).unwrap();
        let body = if input["quality_upgrade"].is_null() {
            READING
        } else {
            assert_eq!(input["quality_upgrade"]["policy"], "views_only_v2");
            ORIGINAL
        };
        assert_eq!(request.offset, 0);
        Ok(Box::pin(futures::stream::iter([
            Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                data: body.to_vec(),
                ..Default::default()
            }),
            Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: body.len() as u64,
                complete: true,
                ..Default::default()
            }),
        ])))
    }
}

async fn import(
    host: &TestHost,
    provider: &str,
    artifact: &str,
    account: &str,
    member: &str,
    selectors: Value,
) {
    let management = &host.management;
    let store = &management.store;
    store
        .ensure_catalog_initialized(&store.library(SPACE).unwrap(), "quality_import_fixture")
        .await
        .unwrap();
    let source_id = id();
    management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: SPACE.into(),
                        provider: provider.into(),
                        execution_node_id: management.store.node_id.clone(),
                        remote_id: member.into(),
                        label: "Gallery".into(),
                        entry_name: "page.jpg".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let command_id = id();
    management
        .submit(Submit {
            command_id: command_id.clone(),
            source_id,
            artifact: artifact.into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let request = Start {
        command_id,
        account_id: Some(account.into()),
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        context_json: serde_json::to_vec(&selectors).unwrap(),
        ..Default::default()
    };
    for key in ["quality_account", "quality_upgrade"] {
        let mut injection = request.clone();
        injection.context_json = serde_json::to_vec(&json!({key:{}})).unwrap();
        assert!(matches!(
            management.start(injection).await,
            Err(Error::Invalid(_))
        ));
    }
    management
        .start(request)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
}

async fn upgrade(
    host: &TestHost,
    provider: &str,
    account: &str,
    quota: Option<String>,
    expected: &[u8],
    historical: Option<EvidenceRow>,
) {
    let store = &host.management.store;
    let library = Library::local(host.owner.clone(), SPACE);
    let evidence_path = historical.as_ref().map(|row| {
        let path = host._root.path().join("evidence.jsonl");
        std::fs::write(&path, serde_json::to_vec(row).unwrap()).unwrap();
        path
    });
    let evidence = historical.into_iter().collect::<Evidence>();
    let scan_now = || scan(&library, store, provider, "", 128, &evidence);
    let page = scan_now().await.unwrap();
    let [initial] = page.candidates.as_slice() else {
        panic!("inventory: {page:?}")
    };
    assert_eq!(
        store
            .quality_stats(SPACE, provider, "source")
            .await
            .unwrap()
            .ready,
        u64::from(evidence_path.is_none())
    );
    assert_eq!(initial.revision.is_none(), evidence_path.is_some());
    let mut config = json!({"mode":"continuous","evidence":evidence_path, "workspace":SPACE,"execution_node_id":store.node_id,
        "provider":provider,"account_ref":account, "quota_account_ref":quota,"route":"direct"});
    // The external historical sample exercises the exact-evidence single path.
    if evidence_path.is_some() {
        config["mode"] = json!("single");
        config["single_request"] =
            json!({"request_id":id(),"expires_at_ms":store.now_ms()+120_000});
    }
    let root = host._root.path();
    std::fs::write(
        root.join("quality-backfill.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let mut ticks = host.management.start_history_scheduler_for_test(SPACE);
    tokio::time::timeout(Duration::from_secs(35), async {
        loop {
            let stats = store
                .quality_stats(SPACE, provider, "source")
                .await
                .unwrap();
            assert_eq!(
                stats.blocked + stats.deferred + stats.unknown,
                0,
                "{stats:?}"
            );
            if stats.succeeded == 1 {
                break;
            }
            tokio::select! {
                tick = ticks.recv() => {tick.unwrap();},
                _ = tokio::time::sleep(Duration::from_millis(75)) => {}
            }
        }
    })
    .await
    .unwrap();
    let page = scan_now().await.unwrap();
    assert_eq!(page.verified, 1);
    assert!(page.candidates.is_empty());
    let works = library
        .catalog()
        .works(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::All,
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(works.entries.len(), 1);
    let files = library
        .catalog()
        .files_for_work(&works.entries[0].item.id)
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    let file = files[0].summary.file.as_ref().unwrap();
    assert_eq!(file.hash, blake3::hash(expected).to_hex().as_str());
    let path = host._files.ready_path(&file.hash).await.unwrap();
    assert_eq!(tokio::fs::read(path).await.unwrap(), expected);
    assert!(
        library
            .get(initial.file_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert_ne!(initial.file.hash, file.hash);
}

// The full debug IngestRuntime::start_inner path exceeds libtest's current-thread
// stack. Keep that requirement local to these complete import fixtures.
fn run_import_contract(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(test)
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn quality_direct_import_and_idle_upgrade_use_different_bindings() {
    run_import_contract(direct_import);
}

#[tokio::main(flavor = "current_thread")]
async fn direct_import() {
    let mut host = TestHost::open().await;
    let calls = Arc::new(AtomicUsize::new(0));
    host.attach_plugin(Fixture(calls.clone(), None)).await;
    let store = &host.management.store;
    let account = create_account(store, PROVIDER, "reader")
        .await
        .account
        .id
        .to_string();
    let quota = create_account(store, PROVIDER, "quota")
        .await
        .account
        .id
        .to_string();
    import(&host, PROVIDER, "v1", &account, "book:page:1", json!({})).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    upgrade(&host, PROVIDER, &account, Some(quota), ORIGINAL, None).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    host.close().await;
}

/// Optional cross-repository contract. Fixture data and the loopback HTTP server
/// belong to the provider. The public test only knows the generic manifest.
#[test]
#[ignore = "requires a provider executable and loopback fixture"]
fn quality_external_provider_roundtrip() {
    run_import_contract(external_provider);
}

#[tokio::main(flavor = "current_thread")]
async fn external_provider() {
    #[derive(Deserialize)]
    struct Sample {
        provider: String,
        artifact: String,
        executable: std::path::PathBuf,
        account: Value,
        member: String,
        selectors: Value,
        original: Vec<u8>,
        historical: Option<Historical>,
    }
    let sample: Sample = serde_json::from_slice(
        &std::fs::read(std::env::var_os("TROVE_TEST_QUALITY_SAMPLE").unwrap()).unwrap(),
    )
    .unwrap();
    let host = TestHost::open().await;
    let mut registration =
        Registration::executable(&sample.provider, &sample.artifact, sample.executable);
    let Endpoint::Executable(exec) = &mut registration.endpoint else {
        unreachable!()
    };
    exec.env.insert(
        "TROVE_QUALITY_DIR".into(),
        host._root.path().as_os_str().into(),
    );
    let handle = host.host.register(registration).await.unwrap();
    host.management.attach_plugin(handle, None).await.unwrap();
    let store = &host.management.store;
    let account = create_account(store, &sample.provider, "reader")
        .await
        .account
        .id
        .to_string();
    store
        .put_credential(
            &account,
            1,
            serde_json::to_vec(&sample.account).unwrap(),
            &id(),
        )
        .await
        .unwrap();
    let evidence = if let Some(history) = sample.historical {
        Some(import_history(&host, &sample.provider, &sample.member, history).await)
    } else {
        import(
            &host,
            &sample.provider,
            &sample.artifact,
            &account,
            &sample.member,
            sample.selectors,
        )
        .await;
        None
    };
    upgrade(
        &host,
        &sample.provider,
        &account,
        None,
        &sample.original,
        evidence,
    )
    .await;
    host.close().await;
}

#[derive(Deserialize)]
struct Historical {
    reading: Vec<u8>,
    work_key: String,
    source_url: String,
}

/// A detached import has no job, subscription, or revision. Only its exact
/// page and BLAKE3 on the private evidence list may authorize a request.
async fn import_history(
    host: &TestHost,
    provider: &str,
    member: &str,
    sample: Historical,
) -> EvidenceRow {
    use sha2::{Digest, Sha256};
    use trove_core::library::{ItemContentKind, ItemFile};

    let library = Library::local(host.owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();
    let staged = host._root.path().join("offline.jpg");
    std::fs::write(&staged, &sample.reading).unwrap();
    let sha = format!("{:x}", Sha256::digest(&sample.reading));
    let sealed = host
        ._ingest
        .seal_staged_file(&staged, sample.reading.len() as u64, &sha)
        .await
        .unwrap();
    let created = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "legacy".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "reading.jpg".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: sealed.hash.clone(),
                    size: sealed.size,
                    media_type: "image/jpeg".into(),
                }),
            }],
        )
        .await
        .unwrap();
    let metadata = json!({
        "work":{"external_id":{"namespace":provider,"value":sample.work_key}, "title":"Gallery"},
        "media":{"external_id":{"namespace":provider,"value":member},
            "kind":"image","name":"reading.jpg","page_ordinal":1}
    });
    library
        .catalog()
        .project_publication(
            provider,
            &created.created_items["legacy"],
            &serde_json::to_vec(&metadata).unwrap(),
        )
        .await
        .unwrap();
    let initial = scan(
        &library,
        &host.management.store,
        provider,
        "",
        128,
        &Evidence::default(),
    )
    .await
    .unwrap();
    assert_eq!(initial.unknown, 1);
    assert!(initial.candidates.is_empty());
    EvidenceRow {
        provider: provider.into(),
        work_key: sample.work_key,
        member_key: member.into(),
        origin: Origin::Direct,
        blake3: sealed.hash,
        source_url: Some(sample.source_url),
        revision: None,
    }
}
