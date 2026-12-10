#![cfg(unix)]

use connectrpc::ConnectError;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    future::Future,
    path::PathBuf,
    pin::Pin,
    process::{Output, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, net::UnixListener, process::Command, sync::Notify};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemProperties, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, ExternalId, FILE_TYPE,
        LOCATED_AT_RELATION, PERSON_TYPE, PUBLIC_IDENTITY_TYPE, Record, SOURCE_LOCATION_TYPE,
        TAG_ALIAS_RELATION, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE, assertion_mutation,
        facts::{
            self, IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, SOURCE_PROVIDER,
            SOURCE_REL_PATH, VARIANT_KEY,
        },
        projection::PromotionSourcePolicy,
        record_mutation,
    },
};
use trove_integration_protocol::{
    MetadataCandidate, MetadataEntityKind, MetadataLookupAuthMode, MetadataLookupKey,
    MetadataLookupKeyKind, MetadataLookupStatus, MetadataProvenance, MetadataSourceTier,
    NormalizedMetadataAuthor, NormalizedMetadataPatch, NormalizedMetadataTag,
};
use trove_management::{
    Management, ManagementStore,
    api::*,
    enrichment::{
        EnrichmentStore, FixtureLookupEntry, FixtureMetadataLookup, MetadataLookupBackend,
        MetadataLookupInvocation, MetadataLookupProviderInfo, MetadataLookupResult,
    },
    rpc::{self, Authorizer, MAX_CONTROL_BYTES, Rpc, UnixClient},
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config as IngestConfig, IngestRuntime};
use weft_plugin_host::Host;
use weft_storage::Store;

const WORKSPACE: &str = "synthetic.rpc-cli-contract";
const PROVIDER_A: &str = "trove.provider-a";
const PROVIDER_B: &str = "trove.provider-b";
const LEGACY_IMPORTER: &str = "trove.legacy-importer";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct RpcHarness {
    _dir: tempfile::TempDir,
    root: PathBuf,
    owner: Arc<Owner>,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    logging: Arc<Logging>,
    management: Arc<Management>,
    socket: PathBuf,
    server_stop: CancellationToken,
    server_task: tokio::task::JoinHandle<()>,
}

impl RpcHarness {
    async fn open_with_authorizer(
        authorize: Option<Authorizer>,
        policy: PromotionSourcePolicy,
        backend: Option<Arc<dyn MetadataLookupBackend>>,
    ) -> Self {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let root = dir.path().to_path_buf();
        let db_url = format!("sqlite:{}", root.join("library.sqlite").display());
        let owner = Owner::open(&db_url).await.unwrap();
        let platform = Arc::new(Store::open(&db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let cas_dir = root.join("cas");
        let file_store = FileStore::open(&cas_dir).unwrap();
        let files = Arc::new(ManagedFiles::new(file_store.clone()));
        let host = Arc::new(Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.join("staging"),
                IngestConfig {
                    provider_capacity: host.capacity(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
        let mut management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        )
        .with_promotion_policy(policy)
        .with_enrichment_data_root(root.clone())
        .with_enrichment_file_store(file_store);
        if let Some(lookup) = backend {
            management = management.with_metadata_lookup_backend(lookup);
        }

        let library = Library::local(owner.clone(), WORKSPACE);
        library.catalog().initialize().await.unwrap();

        let socket = root.join("management.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let server_stop = CancellationToken::new();
        let stop_clone = server_stop.clone();
        let mgmt_clone = management.clone();
        let server_task = if let Some(auth) = authorize {
            tokio::spawn(async move {
                let rpc = Rpc::new(mgmt_clone, auth);
                let service = connectrpc::ConnectRpcService::new(
                    Arc::new(rpc).register(connectrpc::Router::new()),
                )
                .with_limits(
                    connectrpc::Limits::default()
                        .with_max_request_body_size(MAX_CONTROL_BYTES)
                        .with_max_message_size(MAX_CONTROL_BYTES * 2)
                        .with_element_memory_limit(MAX_CONTROL_BYTES * 4),
                );
                let mut conns = tokio::task::JoinSet::new();
                loop {
                    tokio::select! {
                        biased;
                        _ = stop_clone.cancelled() => break,
                        Some(_) = conns.join_next() => {},
                        accepted = listener.accept() => {
                            let Ok((stream, _)) = accepted else { break };
                            let svc = service.clone();
                            let stop = stop_clone.clone();
                            conns.spawn(async move {
                                let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                                builder.max_concurrent_streams(16);
                                let conn = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(svc));
                                tokio::pin!(conn);
                                tokio::select! { _ = &mut conn => {}, _ = stop.cancelled() => {} }
                            });
                        }
                    }
                }
                conns.abort_all();
                while conns.join_next().await.is_some() {}
            })
        } else {
            tokio::spawn(async move {
                let _ = rpc::serve_local(mgmt_clone, listener, stop_clone).await;
            })
        };

        Self {
            _dir: dir,
            root,
            owner,
            platform,
            files,
            ingest,
            host,
            logging,
            management,
            socket,
            server_stop,
            server_task,
        }
    }

    async fn open_local(
        policy: PromotionSourcePolicy,
        backend: Option<Arc<dyn MetadataLookupBackend>>,
    ) -> Self {
        Self::open_with_authorizer(None, policy, backend).await
    }

    fn library(&self) -> Library {
        Library::local(self.owner.clone(), WORKSPACE)
    }

    async fn client(&self) -> UnixClient {
        rpc::connect(&self.socket).await.unwrap()
    }

    async fn import_bytes(&self, name: &str, media_type: &str, bytes: &[u8]) -> ItemFile {
        let path = self.root.join(format!("{}-{name}", id()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = self.files.import_file(&path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: media_type.into(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_work_with_file(
        &self,
        source_provider: &str,
        ext_ns: &str,
        ext_val: &str,
        title: &str,
        file_name: &str,
        bytes: &[u8],
        extra_props: Option<ItemProperties>,
    ) -> (String, String, String) {
        let file = self.import_bytes(file_name, "video/mp4", bytes).await;
        let mut work_props = extra_props.unwrap_or_default();
        work_props.insert(SOURCE_PROVIDER.into(), Value::String(source_provider.into()));

        let art_props = ItemProperties::from([
            (SOURCE_PROVIDER.into(), Value::String(source_provider.into())),
            (MEDIA_KIND.into(), Value::String("video".into())),
            (MEDIA_MIME.into(), Value::String("video/mp4".into())),
            (MEDIA_ROLE.into(), Value::String("primary".into())),
        ]);
        let loc_props = ItemProperties::from([
            (SOURCE_PROVIDER.into(), Value::String(source_provider.into())),
            (SOURCE_REL_PATH.into(), Value::String(file_name.into())),
        ]);
        let rep_props = ItemProperties::from([
            (VARIANT_KEY.into(), Value::String("original".into())),
            (IS_PREFERRED.into(), Value::Bool(true)),
        ]);

        let mutations = vec![
            record_mutation(
                "w".into(),
                Record {
                    type_id: WORK_TYPE.into(),
                    title: title.into(),
                    external_id: Some(ExternalId {
                        namespace: ext_ns.into(),
                        value: ext_val.into(),
                    }),
                    properties: work_props,
                },
            )
            .unwrap(),
            record_mutation(
                "a".into(),
                Record {
                    type_id: ARTIFACT_TYPE.into(),
                    title: file_name.into(),
                    external_id: Some(ExternalId {
                        namespace: ext_ns.into(),
                        value: format!("{ext_val}:art"),
                    }),
                    properties: art_props,
                },
            )
            .unwrap(),
            ItemMutation::Create {
                temp_id: "f".into(),
                kind: ItemContentKind::File,
                title: file_name.into(),
                types: vec![FILE_TYPE.into()],
                properties: ItemProperties::new(),
                file: Some(file),
            },
            record_mutation(
                "loc".into(),
                Record {
                    type_id: SOURCE_LOCATION_TYPE.into(),
                    title: file_name.into(),
                    external_id: None,
                    properties: loc_props,
                },
            )
            .unwrap(),
            assertion_mutation(
                "wa".into(),
                WORK_ARTIFACT_RELATION.into(),
                ItemRef::Temp("w".into()),
                ItemRef::Temp("a".into()),
                Assertion {
                    source: source_provider.into(),
                    confirmed: true,
                    role: None,
                    properties: ItemProperties::new(),
                },
            )
            .unwrap(),
            assertion_mutation(
                "af".into(),
                ARTIFACT_FILE_RELATION.into(),
                ItemRef::Temp("a".into()),
                ItemRef::Temp("f".into()),
                Assertion {
                    source: source_provider.into(),
                    confirmed: true,
                    role: None,
                    properties: rep_props,
                },
            )
            .unwrap(),
            assertion_mutation(
                "aloc".into(),
                LOCATED_AT_RELATION.into(),
                ItemRef::Temp("a".into()),
                ItemRef::Temp("loc".into()),
                Assertion {
                    source: source_provider.into(),
                    confirmed: true,
                    role: None,
                    properties: ItemProperties::new(),
                },
            )
            .unwrap(),
        ];
        let applied = self.library().apply(id(), None, mutations).await.unwrap();
        (
            applied.created_items["w"].clone(),
            applied.created_items["a"].clone(),
            applied.created_items["f"].clone(),
        )
    }

    async fn create_catalog_record(&self, type_id: &str, title: &str, ns: &str, val: &str) -> String {
        let applied = self
            .library()
            .catalog()
            .create(
                id(),
                Record {
                    type_id: type_id.into(),
                    title: title.into(),
                    external_id: Some(ExternalId {
                        namespace: ns.into(),
                        value: val.into(),
                    }),
                    properties: ItemProperties::new(),
                },
            )
            .await
            .unwrap();
        applied.created_items["record"].clone()
    }

    async fn run_cli(&self, args: &[&str], stdin_data: Option<&[u8]>) -> Output {
        let mut child = Command::new(env!("CARGO_BIN_EXE_trove"))
            .args(["--socket", self.socket.to_str().unwrap()])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        if let Some(bytes) = stdin_data {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(bytes).await.unwrap();
        } else {
            drop(child.stdin.take());
        }
        tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
            .await
            .unwrap()
            .unwrap()
    }

    async fn run_cli_json(&self, args: &[&str], stdin_data: Option<&[u8]>) -> Value {
        let output = self.run_cli(args, stdin_data).await;
        assert!(
            output.status.success(),
            "CLI failed for args {args:?}: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
            panic!(
                "CLI stdout was not JSON ({e}): {}",
                String::from_utf8_lossy(&output.stdout)
            )
        })
    }

    async fn close(self) {
        self.server_stop.cancel();
        let _ = self.server_task.await;
        self.management.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

fn fixture_backend_for_url(url: &str, canonical_ext: &str, title: &str) -> Arc<FixtureMetadataLookup> {
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(MetadataLookupProviderInfo {
        provider_id: PROVIDER_A.into(),
        capability_version: 1,
        rule_version: "v1".into(),
        auth_mode: MetadataLookupAuthMode::Anonymous,
        key_kinds: vec![
            MetadataLookupKeyKind::Url,
            MetadataLookupKeyKind::CanonicalExternalId,
        ],
        max_batch_size: 16,
        url_patterns: vec!["https://catalog-a.example/*".into()],
    });
    let mut ext = serde_json::Map::new();
    ext.insert("code".into(), json!("CODE-001"));
    let long_body = "Detailed public catalog description. ".repeat(80);
    fixture
        .insert_response(
            PROVIDER_A,
            None,
            &MetadataLookupKey::Url {
                url: url.to_owned(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![MetadataCandidate {
                    canonical_external_id: canonical_ext.into(),
                    entity_kind: MetadataEntityKind::Work,
                    confidence_bps: 9_600,
                    matched_key: MetadataLookupKeyKind::Url,
                    source_tier: MetadataSourceTier::Official,
                    provenance: MetadataProvenance {
                        provider_id: PROVIDER_A.into(),
                        endpoint_kind: "api".into(),
                        canonical_url: Some(url.into()),
                        raw_ref: None,
                        fetched_at_ms: 1_700_000_000_000,
                    },
                    metadata: NormalizedMetadataPatch {
                        title: Some(title.into()),
                        aliases: vec!["Alternate Title".into()],
                        summary: Some("Short public summary".into()),
                        body_text: Some(long_body),
                        body_format: Some("plain".into()),
                        published_ms: Some(1_700_000_000_000),
                        source_url: Some(url.into()),
                        authors: vec![NormalizedMetadataAuthor {
                            external_id: Some("creator:7".into()),
                            display_name: "Synthetic Artist".into(),
                            username: Some("synth_artist".into()),
                            role: "creator".into(),
                            aliases: vec![],
                            source_url: None,
                            ext: None,
                        }],
                        tags: vec![NormalizedMetadataTag {
                            namespace: Some("genre".into()),
                            key: "illustration".into(),
                            display_name: Some("Illustration".into()),
                            translated_name: None,
                            aliases: vec![],
                        }],
                        ext: Some(Value::Object(ext)),
                        ..Default::default()
                    },
                    field_confidence_bps: BTreeMap::new(),
                }],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    fixture
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enrichment_pipeline_rpc_end_to_end_scan_fetch_preview_resolve_apply_status_cancel() {
    let url = "https://catalog-a.example/works/42";
    let fixture = fixture_backend_for_url(url, "work:42", "Canonical Enriched Title");
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), Some(fixture)).await;

    let mut extra = ItemProperties::new();
    extra.insert(facts::SOURCE_URL.into(), Value::String(url.into()));
    let (work_id, _art_id, _file_id) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "local-work-42",
            "Canonical Enriched Title",
            "sample-42.mp4",
            b"synthetic video payload 42",
            Some(extra),
        )
        .await;

    let client = harness.client().await;

    // 1. EnrichScan
    let scan = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(scan.scanned_works, 1);
    assert!(scan.derived_keys_total >= 1);
    assert!(!scan.cancelled);
    let run_id = scan.run_id.clone();

    // Verify independent enrichment.sqlite was created in data_root (ManagementStore stays v19!).
    assert!(harness.root.join("enrichment.sqlite").exists());

    // 2. EnrichFetch
    let fetch = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(fetch.verified_entries, 1);
    assert_eq!(fetch.candidates_stored, 1);
    assert_eq!(fetch.backend_calls, 1);
    assert!(!fetch.cancelled);

    // 3. EnrichPreview
    let preview = client
        .enrich_preview(EnrichPreviewRequest {
            run_id: run_id.clone(),
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!preview.decisions.is_empty());
    assert!(
        preview
            .lane_b_promotions
            .iter()
            .any(|p| p.work_item_id == work_id && p.target_work_external_id == "work:42"),
        "expected promotion proposal in preview: {:?}",
        preview.lane_b_promotions
    );

    // 4. EnrichResolveDecision: explicitly reject `promote` so we test manual override + pure metadata apply!
    let resolved = client
        .enrich_resolve_decision(EnrichResolveDecisionRequest {
            run_id: run_id.clone(),
            work_item_id: work_id.clone(),
            field_path: "promote".into(),
            resolution: EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_REJECT.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resolved.decision.action, "manual_reject");
    assert_eq!(resolved.decision.decided_by, "user");

    // Re-preview reflects manual rejection (promotion dropped, Lane A pure meta kept).
    let preview2 = client
        .enrich_preview(EnrichPreviewRequest {
            run_id: run_id.clone(),
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(preview2.lane_b_promotions.is_empty());
    assert!(preview2.manual_rejected_count >= 1);
    assert!(
        preview2
            .lane_a_pure_meta
            .iter()
            .any(|item| item.work_item_id == work_id)
    );

    // 5a. EnrichApply dry_run leaves Catalog untouched.
    let dry = client
        .enrich_apply(EnrichApplyRequest {
            run_id: run_id.clone(),
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(dry.dry_run);
    assert_eq!(dry.applied_works, 0);
    assert!(dry.dry_run_preview.as_option().is_some());
    let before_work = harness.library().catalog().get(work_id.clone()).await.unwrap();
    assert!(!before_work.properties.contains_key(facts::SUMMARY_PROPERTY));

    // 5b. EnrichApply live commits metadata into Catalog.
    let applied = client
        .enrich_apply(EnrichApplyRequest {
            run_id: run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!applied.dry_run);
    assert_eq!(applied.lane_a_batches_committed, 1);
    assert_eq!(applied.lane_b_batches_committed, 1);
    assert_eq!(applied.applied_works, 2);
    assert!(!applied.cancelled);

    let live_work = harness.library().catalog().get(work_id.clone()).await.unwrap();
    assert_eq!(
        live_work
            .properties
            .get(facts::EXT_PROPERTY)
            .and_then(|v| v.get("code"))
            .and_then(Value::as_str),
        Some("CODE-001")
    );
    let body = harness
        .library()
        .catalog()
        .read_work_body_text(&work_id)
        .await
        .unwrap()
        .unwrap();
    assert!(body.contains("Detailed public catalog description."));

    // 6. EnrichStatus reflects completed run.
    let status = client
        .enrich_status(EnrichStatusRequest {
            run_id: run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status.state, "completed");
    assert_eq!(status.library_id, WORKSPACE);
    assert_eq!(status.scanned_count, 1);
    assert_eq!(status.applied_count, applied.applied_works as i64);

    // 7. EnrichCancel on a new pending run persists `cancelled`.
    let scan2 = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let cancelled = client
        .enrich_cancel(EnrichCancelRequest {
            run_id: scan2.run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(cancelled.status.state, "cancelled");

    let status2 = client
        .enrich_status(EnrichStatusRequest {
            run_id: scan2.run_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status2.state, "cancelled");

    harness.close().await;
}

/// Blocking backend used to verify live cooperative cancellation of an in-flight `EnrichFetch`
/// when `EnrichCancel` arrives concurrently over Connect RPC.
struct BlockingLookupBackend {
    started: Arc<Notify>,
}

impl MetadataLookupBackend for BlockingLookupBackend {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = trove_management::Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>>
    {
        Box::pin(async {
            Ok(vec![MetadataLookupProviderInfo {
                provider_id: PROVIDER_A.into(),
                capability_version: 1,
                rule_version: "v1".into(),
                auth_mode: MetadataLookupAuthMode::Anonymous,
                key_kinds: vec![MetadataLookupKeyKind::Url],
                max_batch_size: 8,
                url_patterns: vec!["https://catalog-a.example/*".into()],
            }])
        })
    }

    fn lookup_metadata(
        &self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = trove_management::Result<MetadataLookupResult>> + Send + '_>> {
        let started = self.started.clone();
        Box::pin(async move {
            started.notify_one();
            invocation.cancel.cancelled().await;
            Err(trove_management::Error::Ingest(
                weft_ingest::Error::Cancelled,
            ))
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enrich_cancel_aborts_in_flight_fetch_cooperatively_and_persists_cancelled() {
    let started = Arc::new(Notify::new());
    let backend: Arc<dyn MetadataLookupBackend> = Arc::new(BlockingLookupBackend {
        started: started.clone(),
    });
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), Some(backend)).await;

    let mut extra = ItemProperties::new();
    extra.insert(
        facts::SOURCE_URL.into(),
        Value::String("https://catalog-a.example/works/slow-1".into()),
    );
    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "slow-work-1",
            "Slow Work",
            "slow.mp4",
            b"slow payload",
            Some(extra),
        )
        .await;

    let client = harness.client().await;
    let scan = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let run_id = scan.run_id;

    let fetch_client = harness.client().await;
    let fetch_run_id = run_id.clone();
    let fetch_task = tokio::spawn(async move {
        fetch_client
            .enrich_fetch(EnrichFetchRequest {
                run_id: fetch_run_id,
                providers: vec![PROVIDER_A.into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
    });

    // Wait until the in-flight EnrichFetch reaches lookup_metadata, then cancel via RPC.
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();
    let cancel_resp = client
        .enrich_cancel(EnrichCancelRequest {
            run_id: run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(cancel_resp.status.state, "cancelled");

    let fetch_resp = tokio::time::timeout(Duration::from_secs(5), fetch_task)
        .await
        .unwrap()
        .unwrap();
    assert!(fetch_resp.cancelled);

    let status = client
        .enrich_status(EnrichStatusRequest {
            run_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status.state, "cancelled");

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_rpcs_enforce_host_owned_policy_and_reject_canonical_to_canonical() {
    // Host authorizes Local + GenericWebPage ("browser") + explicit legacy shell `legacy-importer`.
    let policy = PromotionSourcePolicy::standard()
        .with_legacy_import_shell(LEGACY_IMPORTER)
        .unwrap();
    let harness = RpcHarness::open_local(policy, None).await;
    let client = harness.client().await;

    // 1. PromoteLocalMember: local -> PROVIDER_A succeeds.
    let (_local_work, local_art, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "local-member-1",
            "Local Sample",
            "clip.mp4",
            b"clip-bytes-1",
            None,
        )
        .await;
    let promo_meta = serde_json::to_vec(&json!({
        "work": {
            "external_id": { "namespace": PROVIDER_A, "value": "work:101" },
            "title": "Promoted Canonical Work 101"
        },
        "media": {
            "external_id": { "namespace": PROVIDER_A, "value": "media:101" },
            "name": "clip.mp4",
            "kind": "video",
            "mime": "video/mp4"
        }
    }))
    .unwrap();
    let member_resp = client
        .promote_local_member(PromoteLocalMemberRequest {
            workspace_id: WORKSPACE.into(),
            source_artifact_id: local_art,
            provider: PROVIDER_A.into(),
            metadata_json: promo_meta,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        member_resp.outcome.as_known(),
        Some(PromotionOutcomeKind::PROMOTION_OUTCOME_KIND_CREATED_CANONICAL)
    );
    let canonical_work_101 = member_resp.work_id.clone().unwrap();

    // 2. Policy enforcement: canonical-to-canonical promotion (PROVIDER_A -> PROVIDER_B) MUST FAIL!
    let canon_art_101 = member_resp.artifact_id.clone().unwrap();
    let hijack_meta = serde_json::to_vec(&json!({
        "work": {
            "external_id": { "namespace": PROVIDER_B, "value": "work:hijack" },
            "title": "Hijack Attempt"
        },
        "media": {
            "external_id": { "namespace": PROVIDER_B, "value": "media:hijack" },
            "name": "clip.mp4",
            "kind": "video",
            "mime": "video/mp4"
        }
    }))
    .unwrap();
    let hijack_member_err = client
        .promote_local_member(PromoteLocalMemberRequest {
            workspace_id: WORKSPACE.into(),
            source_artifact_id: canon_art_101,
            provider: PROVIDER_B.into(),
            metadata_json: hijack_meta,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(hijack_member_err.code, connectrpc::ErrorCode::FailedPrecondition);

    let hijack_work_err = client
        .promote_work(PromoteWorkRequest {
            workspace_id: WORKSPACE.into(),
            source_work_id: canonical_work_101,
            provider: PROVIDER_B.into(),
            target_work_external_id: "work:hijack-2".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(hijack_work_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // 3. PromoteWork: host-authorized legacy import shell -> PROVIDER_A succeeds with dry_run + post_promotion_patch!
    let (legacy_work, legacy_art, _) = harness
        .create_work_with_file(
            "legacy-importer",
            LEGACY_IMPORTER,
            "legacy:202",
            "Legacy Shell Work",
            "legacy-202.mp4",
            b"legacy-bytes-202",
            None,
        )
        .await;
    let dry = client
        .promote_work(PromoteWorkRequest {
            workspace_id: WORKSPACE.into(),
            source_work_id: legacy_work.clone(),
            provider: PROVIDER_A.into(),
            target_work_external_id: "work:202".into(),
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        dry.outcome.as_known(),
        Some(WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_DRY_RUN)
    );
    assert_eq!(dry.source_class.as_deref(), Some("legacy_import_shell:legacy-importer"));
    assert_eq!(dry.planned_members.len(), 1);
    assert_eq!(dry.planned_members[0].source_artifact_id, legacy_art);

    let post_patch = serde_json::to_vec(&json!({
        "summary": "Landed after legacy shell promotion",
        "ext_set": { "origin_kind": "legacy_shell" }
    }))
    .unwrap();
    let promoted = client
        .promote_work(PromoteWorkRequest {
            workspace_id: WORKSPACE.into(),
            source_work_id: legacy_work,
            provider: PROVIDER_A.into(),
            target_work_external_id: "work:202".into(),
            post_promotion_patch_json: Some(post_patch),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        promoted.outcome.as_known(),
        Some(WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_PROMOTED)
    );
    assert!(promoted.retired_source_work);
    assert!(promoted.metadata_applied_fields.iter().any(|f| f == "summary"));
    assert!(promoted.metadata_applied_fields.iter().any(|f| f == "ext.origin_kind"));

    let canon_202 = harness
        .library()
        .catalog()
        .get(promoted.canonical_work_id.unwrap())
        .await
        .unwrap();
    assert_eq!(
        canon_202
            .properties
            .get(facts::SUMMARY_PROPERTY)
            .and_then(Value::as_str),
        Some("Landed after legacy shell promotion")
    );

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn patch_catalog_metadata_rpc_covers_ext_locks_body_cas_dry_run_and_privacy_gate() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let client = harness.client().await;

    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "patch-target-1",
            "Initial Title",
            "target.mp4",
            b"patch payload",
            None,
        )
        .await;

    let initial_state = harness.library().state().await.unwrap();
    let initial_version_json = serde_json::to_vec(&initial_state.applied_version).unwrap();

    // 1. Dry-run reports planned changes without mutating Catalog.
    let dry = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            title: Some("Dry Run Title".into()),
            ext_set_json: Some(serde_json::to_vec(&json!({"k1": "v1"})).unwrap()),
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(dry.dry_run);
    assert!(dry.changed);
    assert!(dry.applied_fields.iter().any(|f| f == "title"));
    assert!(dry.applied_fields.iter().any(|f| f == "ext.k1"));
    assert_eq!(
        harness.library().catalog().get(work_id.clone()).await.unwrap().summary.title,
        "Initial Title"
    );

    // 2. Apply ext_set, scalar fields, long body_text, lock_fields with expected_graph_version CAS.
    let long_body = "Long catalog body text paragraph. ".repeat(80);
    let patched = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            title: Some("Locked Title".into()),
            summary: Some("Short Summary".into()),
            body_text: Some(long_body.clone()),
            body_format: Some("markdown".into()),
            published_ms: Some(1_700_000_000_000),
            source_url: Some("https://catalog-a.example/item/1".into()),
            user_note: Some("Curator note".into()),
            ext_set_json: Some(serde_json::to_vec(&json!({"alpha": 1, "beta": "two"})).unwrap()),
            lock_fields: vec!["title".into(), "ext.alpha".into()],
            expected_graph_version_json: Some(initial_version_json.clone()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!patched.dry_run);
    assert!(patched.changed);
    assert!(patched.work_body_id.is_some());
    assert!(patched.applied_fields.iter().any(|f| f == "locked_fields"));

    // 3. Stale expected_graph_version MUST abort with Aborted.
    let stale_err = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            user_note: Some("Should fail".into()),
            expected_graph_version_json: Some(initial_version_json),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stale_err.code, connectrpc::ErrorCode::Aborted);

    // 4. Locked fields (`title`, `ext.alpha`) are skipped; unlocked `ext.beta` can be unset!
    let locked_try = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            title: Some("Overwritten Title Attempt".into()),
            ext_set_json: Some(serde_json::to_vec(&json!({"alpha": 999, "gamma": true})).unwrap()),
            ext_unset: vec!["beta".into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(locked_try.skipped_locked_fields.iter().any(|f| f == "title"));
    assert!(locked_try.skipped_locked_fields.iter().any(|f| f == "ext.alpha"));
    assert!(locked_try.applied_fields.iter().any(|f| f == "ext.gamma"));
    assert!(locked_try.applied_fields.iter().any(|f| f == "ext.beta"));

    let live = harness.library().catalog().get(work_id.clone()).await.unwrap();
    assert_eq!(live.summary.title, "Locked Title");
    let ext = live.properties.get(facts::EXT_PROPERTY).unwrap();
    assert_eq!(ext["alpha"], json!(1));
    assert!(ext.get("beta").is_none());
    assert_eq!(ext["gamma"], json!(true));

    // 5. Positive WorkBodyVersion CAS: wrong digest rejected, current version retires body cleanly.
    let body_ver = harness
        .library()
        .catalog()
        .work_body_version(&work_id)
        .await
        .unwrap();
    let mut wrong_ver = body_ver.clone();
    wrong_ver.content_blake3 = "0".repeat(64);
    let body_cas_err = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            retire_body: true,
            expected_body_version_json: Some(serde_json::to_vec(&wrong_ver).unwrap()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(body_cas_err.code, connectrpc::ErrorCode::Aborted);

    let retired = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            retire_body: true,
            expected_body_version_json: Some(serde_json::to_vec(&body_ver).unwrap()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(retired.changed);
    assert!(retired.work_body_id.is_none());
    assert!(
        harness
            .library()
            .catalog()
            .read_work_body_text(&work_id)
            .await
            .unwrap()
            .is_none()
    );

    // 6. Privacy validation gate rejects URLs with credential query tokens.
    let secret_err = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id,
            source_url: Some("https://catalog-a.example/item/1?token=secret-value".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(secret_err.code, connectrpc::ErrorCode::InvalidArgument);

    // 7. Non-work catalog item (trove:tag) supports ext set/unset, rejects work-only fields.
    let tag_id = harness
        .create_catalog_record(TAG_TYPE, "patchable_tag", PROVIDER_A, "tag:patchable")
        .await;
    let tag_ext = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: tag_id.clone(),
            ext_set_json: Some(serde_json::to_vec(&json!({"group": "style"})).unwrap()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(tag_ext.changed);
    assert_eq!(tag_ext.applied_fields, vec!["ext.group"]);
    let tag_bad = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: tag_id,
            body_text: Some("not allowed on tag".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(tag_bad.code, connectrpc::ErrorCode::InvalidArgument);

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn person_and_tag_taxonomy_rpcs_round_trip_including_conflicts() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let client = harness.client().await;

    // --- Person graph ---
    let person_a = harness
        .create_catalog_record(PERSON_TYPE, "Creator Alpha", "local", "person:a")
        .await;
    let person_b = harness
        .create_catalog_record(PERSON_TYPE, "Creator Beta", "local", "person:b")
        .await;
    let ident_1 = harness
        .create_catalog_record(PUBLIC_IDENTITY_TYPE, "alpha_site1", PROVIDER_A, "user:1")
        .await;
    let ident_2 = harness
        .create_catalog_record(PUBLIC_IDENTITY_TYPE, "beta_site2", PROVIDER_B, "user:2")
        .await;

    let linked = client
        .link_person_identity(LinkPersonIdentityRequest {
            workspace_id: WORKSPACE.into(),
            person_id: person_a.clone(),
            identity_id: ident_1.clone(),
            source: "operator:manual".into(),
            confirmed: true,
            confidence: Some(0.95),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(linked.edge_id.is_some());

    let linked_b = client
        .link_person_identity(LinkPersonIdentityRequest {
            workspace_id: WORKSPACE.into(),
            person_id: person_b.clone(),
            identity_id: ident_2.clone(),
            source: "operator:manual".into(),
            confirmed: true,
            confidence: Some(0.9),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(linked_b.edge_id.is_some());

    // Merge person_b -> person_a.
    let merged = client
        .merge_persons(MergePersonsRequest {
            workspace_id: WORKSPACE.into(),
            source_person_id: person_b.clone(),
            target_person_id: person_a.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(merged.target_person_id.as_deref(), Some(person_a.as_str()));
    assert_eq!(merged.retired_person_id.as_deref(), Some(person_b.as_str()));
    assert_eq!(merged.migrated_identity_ids, vec![ident_2.clone()]);

    // Unlink ident_1 from person_a.
    let unlinked = client
        .unlink_person_identity(UnlinkPersonIdentityRequest {
            workspace_id: WORKSPACE.into(),
            person_id: person_a.clone(),
            identity_id: ident_1,
            source: Some("operator:manual".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(unlinked.removed_edge_ids.len(), 1);

    // Self-merge is rejected cleanly.
    let self_merge_err = client
        .merge_persons(MergePersonsRequest {
            workspace_id: WORKSPACE.into(),
            source_person_id: person_a.clone(),
            target_person_id: person_a,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(self_merge_err.code, connectrpc::ErrorCode::InvalidArgument);

    // --- Tag taxonomy graph ---
    let tag_canon = harness
        .create_catalog_record(TAG_TYPE, "landscape", PROVIDER_A, "tag:landscape")
        .await;
    let tag_alias = harness
        .create_catalog_record(TAG_TYPE, "scenery", PROVIDER_B, "tag:scenery")
        .await;
    let tag_parent = harness
        .create_catalog_record(TAG_TYPE, "nature", PROVIDER_A, "tag:nature")
        .await;
    let tag_alt_canon = harness
        .create_catalog_record(TAG_TYPE, "vista", PROVIDER_B, "tag:vista")
        .await;

    let alias_resp = client
        .set_tag_alias(SetTagAliasRequest {
            workspace_id: WORKSPACE.into(),
            alias_tag_id: tag_alias.clone(),
            canonical_tag_id: tag_canon.clone(),
            source: "operator:manual".into(),
            confirmed: true,
            confidence: Some(1.0),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(alias_resp.edge_id.is_some());

    let parent_resp = client
        .set_tag_parent(SetTagParentRequest {
            workspace_id: WORKSPACE.into(),
            child_tag_id: tag_canon.clone(),
            parent_tag_id: tag_parent.clone(),
            source: "operator:manual".into(),
            confirmed: true,
            confidence: None,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(parent_resp.edge_id.is_some());

    // Write-time cycle rejection (`tag_parent -> tag_canon`).
    let cycle_err = client
        .set_tag_parent(SetTagParentRequest {
            workspace_id: WORKSPACE.into(),
            child_tag_id: tag_parent.clone(),
            parent_tag_id: tag_canon.clone(),
            source: "operator:manual".into(),
            confirmed: true,
            confidence: None,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(cycle_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // Simulate multi-replica concurrent dual-alias edge via raw graph link and verify
    // `ListTagTaxonomyConflicts` deterministically reports it!
    harness
        .library()
        .apply(
            id(),
            None,
            vec![
                assertion_mutation(
                    "dup-alias".into(),
                    TAG_ALIAS_RELATION.into(),
                    ItemRef::Id(tag_alias.clone()),
                    ItemRef::Id(tag_alt_canon.clone()),
                    Assertion {
                        source: "replica-b".into(),
                        confirmed: false,
                        role: None,
                        properties: ItemProperties::new(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();

    let conflicts = client
        .list_tag_taxonomy_conflicts(ListTagTaxonomyConflictsRequest {
            workspace_id: WORKSPACE.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(conflicts.conflicts.len(), 1);
    assert_eq!(
        conflicts.conflicts[0].kind.as_known(),
        Some(TagTaxonomyConflictKind::TAG_TAXONOMY_CONFLICT_KIND_MULTIPLE_ALIAS_TARGETS)
    );
    assert_eq!(
        conflicts.conflicts[0].winning_target_tag_id.as_deref(),
        Some(tag_canon.as_str())
    );
    assert_eq!(
        conflicts.conflicts[0].dropped_target_tag_id.as_deref(),
        Some(tag_alt_canon.as_str())
    );

    // Clean up conflicting alias and remove parent edge via RPC.
    let removed_alias = client
        .remove_tag_alias(RemoveTagAliasRequest {
            workspace_id: WORKSPACE.into(),
            alias_tag_id: tag_alias,
            canonical_tag_id: Some(tag_alt_canon),
            source: None,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(removed_alias.removed_edge_ids.len(), 1);

    let after_clean = client
        .list_tag_taxonomy_conflicts(ListTagTaxonomyConflictsRequest {
            workspace_id: WORKSPACE.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(after_clean.conflicts.is_empty());

    let removed_parent = client
        .remove_tag_parent(RemoveTagParentRequest {
            workspace_id: WORKSPACE.into(),
            child_tag_id: tag_canon,
            parent_tag_id: tag_parent,
            source: None,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(removed_parent.removed_edge_ids.len(), 1);

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthorized_caller_is_rejected_on_all_18_new_rpcs() {
    let deny_all: Authorizer = Arc::new(|_ctx| {
        Err(ConnectError::permission_denied(
            "management authorization required",
        ))
    });
    let harness =
        RpcHarness::open_with_authorizer(Some(deny_all), PromotionSourcePolicy::standard(), None)
            .await;
    let client = harness.client().await;
    let dummy = id();

    macro_rules! assert_denied {
        ($call:expr) => {
            let err = $call.await.unwrap_err();
            assert_eq!(
                err.code,
                connectrpc::ErrorCode::PermissionDenied,
                "expected PermissionDenied, got {err:?}"
            );
        };
    }

    // 1-3: Promotion & Catalog Patching
    assert_denied!(client.promote_local_member(PromoteLocalMemberRequest {
        workspace_id: WORKSPACE.into(),
        source_artifact_id: dummy.clone(),
        provider: PROVIDER_A.into(),
        metadata_json: b"{}".to_vec(),
        ..Default::default()
    }));
    assert_denied!(client.promote_work(PromoteWorkRequest {
        workspace_id: WORKSPACE.into(),
        source_work_id: dummy.clone(),
        provider: PROVIDER_A.into(),
        target_work_external_id: "work:1".into(),
        ..Default::default()
    }));
    assert_denied!(client.patch_catalog_metadata(PatchCatalogMetadataRequest {
        workspace_id: WORKSPACE.into(),
        item_id: dummy.clone(),
        title: Some("x".into()),
        ..Default::default()
    }));

    // 4-10: Enrichment Pipeline
    assert_denied!(client.enrich_scan(EnrichScanRequest {
        workspace_id: WORKSPACE.into(),
        ..Default::default()
    }));
    assert_denied!(client.enrich_fetch(EnrichFetchRequest {
        run_id: dummy.clone(),
        ..Default::default()
    }));
    assert_denied!(client.enrich_preview(EnrichPreviewRequest {
        run_id: dummy.clone(),
        ..Default::default()
    }));
    assert_denied!(client.enrich_resolve_decision(EnrichResolveDecisionRequest {
        run_id: dummy.clone(),
        work_item_id: dummy.clone(),
        field_path: "title".into(),
        resolution: EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_APPLY.into(),
        ..Default::default()
    }));
    assert_denied!(client.enrich_apply(EnrichApplyRequest {
        run_id: dummy.clone(),
        ..Default::default()
    }));
    assert_denied!(client.enrich_status(EnrichStatusRequest {
        run_id: dummy.clone(),
        ..Default::default()
    }));
    assert_denied!(client.enrich_cancel(EnrichCancelRequest {
        run_id: dummy.clone(),
        ..Default::default()
    }));

    // 11-18: Person & Tag Taxonomy
    assert_denied!(client.link_person_identity(LinkPersonIdentityRequest {
        workspace_id: WORKSPACE.into(),
        person_id: dummy.clone(),
        identity_id: id(),
        source: "manual".into(),
        confirmed: true,
        ..Default::default()
    }));
    assert_denied!(client.unlink_person_identity(UnlinkPersonIdentityRequest {
        workspace_id: WORKSPACE.into(),
        person_id: dummy.clone(),
        identity_id: id(),
        ..Default::default()
    }));
    assert_denied!(client.merge_persons(MergePersonsRequest {
        workspace_id: WORKSPACE.into(),
        source_person_id: dummy.clone(),
        target_person_id: id(),
        ..Default::default()
    }));
    assert_denied!(client.set_tag_alias(SetTagAliasRequest {
        workspace_id: WORKSPACE.into(),
        alias_tag_id: dummy.clone(),
        canonical_tag_id: id(),
        source: "manual".into(),
        confirmed: true,
        ..Default::default()
    }));
    assert_denied!(client.remove_tag_alias(RemoveTagAliasRequest {
        workspace_id: WORKSPACE.into(),
        alias_tag_id: dummy.clone(),
        ..Default::default()
    }));
    assert_denied!(client.set_tag_parent(SetTagParentRequest {
        workspace_id: WORKSPACE.into(),
        child_tag_id: dummy.clone(),
        parent_tag_id: id(),
        source: "manual".into(),
        confirmed: true,
        ..Default::default()
    }));
    assert_denied!(client.remove_tag_parent(RemoveTagParentRequest {
        workspace_id: WORKSPACE.into(),
        child_tag_id: dummy.clone(),
        parent_tag_id: id(),
        ..Default::default()
    }));
    assert_denied!(client.list_tag_taxonomy_conflicts(ListTagTaxonomyConflictsRequest {
        workspace_id: WORKSPACE.into(),
        ..Default::default()
    }));

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trove_cli_executes_catalog_and_enrich_subcommands_against_live_server() {
    let url = "https://catalog-a.example/works/cli-99";
    let fixture = fixture_backend_for_url(url, "work:cli-99", "CLI Enriched Title");
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), Some(fixture)).await;

    // Seed two local works (one for `trove enrich`, one for `trove catalog` commands).
    let mut extra = ItemProperties::new();
    extra.insert(facts::SOURCE_URL.into(), Value::String(url.into()));
    let (enrich_work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "cli-enrich-99",
            "CLI Enriched Title",
            "cli-99.mp4",
            b"cli enrich payload",
            Some(extra),
        )
        .await;
    let (manual_work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "cli-manual-1",
            "Manual Patch Work",
            "manual-1.mp4",
            b"manual patch payload",
            None,
        )
        .await;
    let (batch_work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "cli-batch-2",
            "Batch Patch Work",
            "batch-2.mp4",
            b"batch patch payload",
            None,
        )
        .await;

    // 1. `trove catalog patch-ext` single + lock-fields.
    let patched_ext = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "patch-ext",
                &manual_work_id,
                "--set",
                "grade=A",
                "--set",
                "score=95",
                "--lock-fields",
            ],
            None,
        )
        .await;
    assert_eq!(patched_ext["changed"], true);

    // 2. `trove catalog patch-ext` batch JSONL over stdin (`--json -`).
    let batch_jsonl = format!(
        "{}\n{}\n",
        json!({"item_id": manual_work_id, "set": {"extra": "one"}}),
        json!({"item_id": batch_work_id, "set": {"extra": "two"}})
    );
    let batch_res = harness
        .run_cli_json(
            &["catalog", "--workspace", WORKSPACE, "patch-ext", "--json", "-"],
            Some(batch_jsonl.as_bytes()),
        )
        .await;
    assert_eq!(batch_res["batch"], true);
    assert_eq!(batch_res["total"], 2);
    assert_eq!(batch_res["changed"], 2);

    // 3. `trove catalog apply-enrichment` single work with `--from-json` + `--body-file` + `--lock-fields`.
    let patch_file = harness.root.join("patch.json");
    let body_file = harness.root.join("body.md");
    let body_text = "CLI body markdown content. ".repeat(90);
    std::fs::write(
        &patch_file,
        serde_json::to_vec(&json!({
            "summary": "CLI applied summary",
            "user_note": "Verified via CLI",
            "ext": { "source_tag": "cli-ok" },
            "tags": [{ "namespace": "topic", "key": "cli_test" }]
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(&body_file, body_text.as_bytes()).unwrap();

    let applied_single = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "apply-enrichment",
                &manual_work_id,
                "--from-json",
                patch_file.to_str().unwrap(),
                "--body-file",
                body_file.to_str().unwrap(),
                "--lock-fields",
            ],
            None,
        )
        .await;
    assert_eq!(applied_single["changed"], true);
    assert!(applied_single["workBodyId"].as_str().is_some());

    // 4. `trove catalog apply-enrichment` batch JSONL over stdin (`--from-json -`).
    let apply_jsonl = format!(
        "{}\n",
        json!({"work_id": batch_work_id, "summary": "Batch summary via stdin", "ext": {"batch": true}})
    );
    let applied_batch = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "apply-enrichment",
                "--from-json",
                "-",
            ],
            Some(apply_jsonl.as_bytes()),
        )
        .await;
    assert_eq!(applied_batch["batch"], true);
    assert_eq!(applied_batch["total"], 1);
    assert_eq!(applied_batch["changed"], 1);

    // 5. `trove catalog promote` dry-run + live.
    let promo_dry = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "promote",
                &batch_work_id,
                "--provider",
                PROVIDER_A,
                "--external-id",
                "work:cli-promoted-2",
                "--dry-run",
            ],
            None,
        )
        .await;
    assert_eq!(promo_dry["outcome"], "WORK_PROMOTION_OUTCOME_KIND_DRY_RUN");

    let promo_live = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "promote",
                &batch_work_id,
                "--provider",
                PROVIDER_A,
                "--external-id",
                "work:cli-promoted-2",
            ],
            None,
        )
        .await;
    assert_eq!(promo_live["outcome"], "WORK_PROMOTION_OUTCOME_KIND_PROMOTED");

    // 6. `trove catalog person link|unlink|merge` and `trove catalog tag alias|unalias|parent|unparent|conflicts`.
    let p1 = harness
        .create_catalog_record(PERSON_TYPE, "CLI Person 1", "local", "cli-p1")
        .await;
    let p2 = harness
        .create_catalog_record(PERSON_TYPE, "CLI Person 2", "local", "cli-p2")
        .await;
    let id1 = harness
        .create_catalog_record(PUBLIC_IDENTITY_TYPE, "cli_ident_1", PROVIDER_A, "cli-id-1")
        .await;

    let link_res = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "person",
                "link",
                &p1,
                &id1,
                "--confirmed",
            ],
            None,
        )
        .await;
    assert!(link_res["edgeId"].as_str().is_some());

    let merge_res = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "person",
                "merge",
                &p1,
                &p2,
            ],
            None,
        )
        .await;
    assert_eq!(merge_res["targetPersonId"], p2);

    let unlink_res = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "person",
                "unlink",
                &p2,
                &id1,
            ],
            None,
        )
        .await;
    assert_eq!(unlink_res["removedEdgeIds"].as_array().unwrap().len(), 1);

    let t1 = harness
        .create_catalog_record(TAG_TYPE, "cli_alias_tag", PROVIDER_A, "cli-t1")
        .await;
    let t2 = harness
        .create_catalog_record(TAG_TYPE, "cli_canon_tag", PROVIDER_A, "cli-t2")
        .await;
    let t3 = harness
        .create_catalog_record(TAG_TYPE, "cli_parent_tag", PROVIDER_A, "cli-t3")
        .await;

    let ta = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "tag",
                "alias",
                &t1,
                &t2,
                "--confirmed",
            ],
            None,
        )
        .await;
    assert!(ta["edgeId"].as_str().is_some());

    let tp = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "tag",
                "parent",
                &t2,
                &t3,
                "--confirmed",
            ],
            None,
        )
        .await;
    assert!(tp["edgeId"].as_str().is_some());

    let tc = harness
        .run_cli_json(
            &["catalog", "--workspace", WORKSPACE, "tag", "conflicts"],
            None,
        )
        .await;
    assert_eq!(tc["resolvedAliasCount"], "1");

    let tu = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "tag",
                "unalias",
                &t1,
                "--canonical",
                &t2,
            ],
            None,
        )
        .await;
    assert_eq!(tu["removedEdgeIds"].as_array().unwrap().len(), 1);

    let tup = harness
        .run_cli_json(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "tag",
                "unparent",
                &t2,
                &t3,
            ],
            None,
        )
        .await;
    assert_eq!(tup["removedEdgeIds"].as_array().unwrap().len(), 1);

    // 7. `trove enrich scan -> fetch -> preview --resolve -> apply --dry-run -> apply -> status -> cancel`.
    let scan = harness
        .run_cli_json(
            &[
                "enrich",
                "scan",
                "--workspace",
                WORKSPACE,
                "--work-id",
                &enrich_work_id,
            ],
            None,
        )
        .await;
    let run_id = scan["runId"].as_str().unwrap().to_owned();
    assert_eq!(scan["scannedWorks"], "1");

    let fetch = harness
        .run_cli_json(
            &[
                "enrich",
                "fetch",
                &run_id,
                "--provider",
                PROVIDER_A,
                "--max-queries",
                "10",
            ],
            None,
        )
        .await;
    assert_eq!(fetch["verifiedEntries"], "1");

    // First preview populates decisions; second preview applies `--resolve <work_id>:promote=reject`.
    let prev1 = harness
        .run_cli_json(&["enrich", "preview", &run_id, "--accept", "strong"], None)
        .await;
    assert_eq!(prev1["laneBPromotions"].as_array().unwrap().len(), 1);

    let resolve_arg = format!("{enrich_work_id}:promote=reject");
    let prev2 = harness
        .run_cli_json(
            &[
                "enrich",
                "preview",
                &run_id,
                "--accept",
                "strong",
                "--resolve",
                &resolve_arg,
            ],
            None,
        )
        .await;
    assert!(
        prev2.get("laneBPromotions").is_none()
            || prev2["laneBPromotions"].as_array().unwrap().is_empty()
    );

    let apply_dry = harness
        .run_cli_json(
            &["enrich", "apply", &run_id, "--dry-run", "--pure-meta-only"],
            None,
        )
        .await;
    assert_eq!(apply_dry["dryRun"], true);

    let apply_live = harness
        .run_cli_json(&["enrich", "apply", &run_id, "--pure-meta-only"], None)
        .await;
    assert_eq!(apply_live["appliedWorks"], "1");

    let status = harness
        .run_cli_json(&["enrich", "status", &run_id], None)
        .await;
    assert_eq!(status["state"], "completed");

    // Create a second scan and cancel it via `trove enrich cancel`.
    let scan2 = harness
        .run_cli_json(
            &[
                "enrich",
                "scan",
                "--workspace",
                WORKSPACE,
                "--work-id",
                &enrich_work_id,
            ],
            None,
        )
        .await;
    let run_id_2 = scan2["runId"].as_str().unwrap().to_owned();
    let cancel_out = harness
        .run_cli_json(&["enrich", "cancel", &run_id_2], None)
        .await;
    assert_eq!(cancel_out["status"]["state"], "cancelled");

    // Sanity check EnrichmentStore opens directly on data_root and persists state.
    let direct_store = EnrichmentStore::open_in_data_root(&harness.root)
        .await
        .unwrap();
    let run_row = direct_store.require_run(&run_id_2).await.unwrap();
    assert_eq!(run_row.state, "cancelled");
    direct_store.close().await.unwrap();

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enrich_fetch_max_queries_resume_and_preview_only_conflicts_over_rpc() {
    let url_1 = "https://catalog-a.example/works/dup-1";
    let url_2 = "https://catalog-a.example/works/dup-2";
    let fixture = fixture_backend_for_url(url_1, "work:shared-collision", "Collision Work");
    // Second URL intentionally resolves to the SAME canonical_external_id to trigger reverse-index collision!
    fixture
        .insert_response(
            PROVIDER_A,
            None,
            &MetadataLookupKey::Url {
                url: url_2.to_owned(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![MetadataCandidate {
                    canonical_external_id: "work:shared-collision".into(),
                    entity_kind: MetadataEntityKind::Work,
                    confidence_bps: 9_600,
                    matched_key: MetadataLookupKeyKind::Url,
                    source_tier: MetadataSourceTier::Official,
                    provenance: MetadataProvenance {
                        provider_id: PROVIDER_A.into(),
                        endpoint_kind: "api".into(),
                        canonical_url: Some(url_2.into()),
                        raw_ref: None,
                        fetched_at_ms: 1_700_000_000_000,
                    },
                    metadata: NormalizedMetadataPatch {
                        title: Some("Collision Work".into()),
                        summary: Some("Colliding summary".into()),
                        source_url: Some(url_2.into()),
                        ..Default::default()
                    },
                    field_confidence_bps: BTreeMap::new(),
                }],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), Some(fixture)).await;
    let client = harness.client().await;

    let mut props1 = ItemProperties::new();
    props1.insert(facts::SOURCE_URL.into(), Value::String(url_1.into()));
    let (w1, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "dup-local-1",
            "Collision Work",
            "dup1.mp4",
            b"dup payload 1",
            Some(props1),
        )
        .await;

    let mut props2 = ItemProperties::new();
    props2.insert(facts::SOURCE_URL.into(), Value::String(url_2.into()));
    let (w2, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "dup-local-2",
            "Collision Work",
            "dup2.mp4",
            b"dup payload 2",
            Some(props2),
        )
        .await;

    let scan = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![w1.clone(), w2.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(scan.scanned_works, 2);

    // Fetch capped to max_queries=1 processes only 1 query and persists cursor.
    let fetch1 = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            max_queries: Some(1),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(fetch1.verified_entries, 1);

    // Resume fetches the remaining 2nd query without repeating the 1st.
    let fetch2 = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            resume: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(fetch2.verified_entries, 1);

    // Preview with only_conflicts=true surfaces the reverse-index collision and suppresses non-conflict lanes.
    let preview = client
        .enrich_preview(EnrichPreviewRequest {
            run_id: scan.run_id,
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG.into(),
            only_conflicts: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(preview.conflicts.len(), 1);
    assert_eq!(
        preview.conflicts[0].kind.as_known(),
        Some(EnrichConflictKind::ENRICH_CONFLICT_KIND_REVERSE_INDEX_COLLISION)
    );
    assert_eq!(
        preview.conflicts[0].canonical_external_id.as_deref(),
        Some("trove.provider-a::work:shared-collision")
    );
    assert!(preview.lane_a_pure_meta.is_empty());
    assert!(preview.lane_b_view_fields.is_empty());
    assert!(preview.lane_b_promotions.is_empty());

    harness.close().await;
}
