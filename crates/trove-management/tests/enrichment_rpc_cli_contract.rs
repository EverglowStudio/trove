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
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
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
        ApplyRequest, EnrichmentEngine, EnrichmentStore, FixtureLookupEntry, FixtureMetadataLookup,
        MetadataLookupBackend, MetadataLookupInvocation, MetadataLookupProviderInfo,
        MetadataLookupResult,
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
        Self::open_with_options(authorize, false, policy, backend).await
    }

    async fn open_remote_with_lock_override(
        authorize: Authorizer,
        allow_lock_override: bool,
        policy: PromotionSourcePolicy,
        backend: Option<Arc<dyn MetadataLookupBackend>>,
    ) -> Self {
        Self::open_with_options(Some(authorize), allow_lock_override, policy, backend).await
    }

    async fn open_with_options(
        authorize: Option<Authorizer>,
        allow_lock_override: bool,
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
                let rpc =
                    Rpc::new(mgmt_clone, auth).with_lock_override_allowed(allow_lock_override);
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
        work_props.insert(
            SOURCE_PROVIDER.into(),
            Value::String(source_provider.into()),
        );

        let art_props = ItemProperties::from([
            (
                SOURCE_PROVIDER.into(),
                Value::String(source_provider.into()),
            ),
            (MEDIA_KIND.into(), Value::String("video".into())),
            (MEDIA_MIME.into(), Value::String("video/mp4".into())),
            (MEDIA_ROLE.into(), Value::String("primary".into())),
        ]);
        let loc_props = ItemProperties::from([
            (
                SOURCE_PROVIDER.into(),
                Value::String(source_provider.into()),
            ),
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

    async fn create_catalog_record(
        &self,
        type_id: &str,
        title: &str,
        ns: &str,
        val: &str,
    ) -> String {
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

fn fixture_backend_for_url(
    url: &str,
    canonical_ext: &str,
    title: &str,
) -> Arc<FixtureMetadataLookup> {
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
    let before_work = harness
        .library()
        .catalog()
        .get(work_id.clone())
        .await
        .unwrap();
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

    let live_work = harness
        .library()
        .catalog()
        .get(work_id.clone())
        .await
        .unwrap();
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
    ) -> Pin<
        Box<
            dyn Future<Output = trove_management::Result<Vec<MetadataLookupProviderInfo>>>
                + Send
                + '_,
        >,
    > {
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
    ) -> Pin<Box<dyn Future<Output = trove_management::Result<MetadataLookupResult>> + Send + '_>>
    {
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
    assert_eq!(
        hijack_member_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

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
    assert_eq!(
        hijack_work_err.code,
        connectrpc::ErrorCode::FailedPrecondition
    );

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
    assert_eq!(
        dry.source_class.as_deref(),
        Some("legacy_import_shell:legacy-importer")
    );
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
    assert!(
        promoted
            .metadata_applied_fields
            .iter()
            .any(|f| f == "summary")
    );
    assert!(
        promoted
            .metadata_applied_fields
            .iter()
            .any(|f| f == "ext.origin_kind")
    );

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
        harness
            .library()
            .catalog()
            .get(work_id.clone())
            .await
            .unwrap()
            .summary
            .title,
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
    assert!(
        locked_try
            .skipped_locked_fields
            .iter()
            .any(|f| f == "title")
    );
    assert!(
        locked_try
            .skipped_locked_fields
            .iter()
            .any(|f| f == "ext.alpha")
    );
    assert!(locked_try.applied_fields.iter().any(|f| f == "ext.gamma"));
    assert!(locked_try.applied_fields.iter().any(|f| f == "ext.beta"));

    let live = harness
        .library()
        .catalog()
        .get(work_id.clone())
        .await
        .unwrap();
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
    assert_denied!(
        client.enrich_resolve_decision(EnrichResolveDecisionRequest {
            run_id: dummy.clone(),
            work_item_id: dummy.clone(),
            field_path: "title".into(),
            resolution: EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_APPLY.into(),
            ..Default::default()
        })
    );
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
    assert_denied!(
        client.list_tag_taxonomy_conflicts(ListTagTaxonomyConflictsRequest {
            workspace_id: WORKSPACE.into(),
            ..Default::default()
        })
    );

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
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "patch-ext",
                "--json",
                "-",
            ],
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
    assert_eq!(
        promo_live["outcome"],
        "WORK_PROMOTION_OUTCOME_KIND_PROMOTED"
    );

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

// ============================================================================
// Targeted Regression Tests for Codex P1-1 through P1-8
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_1_lock_override_rejected_on_promote_work_and_unauthorized_remote_patch() {
    let allow_all: Authorizer = Arc::new(|_| Ok(()));
    let remote = RpcHarness::open_remote_with_lock_override(
        allow_all.clone(),
        false,
        PromotionSourcePolicy::standard(),
        None,
    )
    .await;
    let remote_client = remote.client().await;

    let (work_id, _, _) = remote
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-1-lock-target",
            "User Locked Title",
            "p1-1.mp4",
            b"p1-1 payload",
            None,
        )
        .await;

    // Locking fields is allowed over remote RPC.
    remote_client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            lock_fields: vec!["title".into()],
            ..Default::default()
        })
        .await
        .unwrap();

    // Remote caller WITHOUT host lock-override grant MUST NOT bypass via `force_locked: true`.
    let force_err = remote_client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            title: Some("Remote Forced Title".into()),
            force_locked: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(force_err.code, connectrpc::ErrorCode::PermissionDenied);

    // Remote caller MUST NOT bypass via two-step `unlock_fields`.
    let unlock_err = remote_client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            unlock_fields: vec!["title".into()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(unlock_err.code, connectrpc::ErrorCode::PermissionDenied);

    // Verify title and lock remain intact.
    let live = remote
        .library()
        .catalog()
        .get(work_id.clone())
        .await
        .unwrap();
    assert_eq!(live.summary.title, "User Locked Title");
    assert!(facts::is_field_locked(
        &facts::read_locked_fields(&live),
        "title"
    ));
    remote.close().await;

    // Host-granted remote override (`with_lock_override_allowed(true)`) succeeds.
    let granted = RpcHarness::open_remote_with_lock_override(
        allow_all,
        true,
        PromotionSourcePolicy::standard(),
        None,
    )
    .await;
    let granted_client = granted.client().await;
    let (granted_work, _, _) = granted
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-1-granted",
            "Original",
            "p1-1-g.mp4",
            b"granted payload",
            None,
        )
        .await;
    granted_client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: granted_work.clone(),
            lock_fields: vec!["title".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let unlocked = granted_client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: granted_work.clone(),
            title: Some("Authorized Override".into()),
            unlock_fields: vec!["title".into()],
            force_locked: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(unlocked.changed);
    let live_granted = granted
        .library()
        .catalog()
        .get(granted_work.clone())
        .await
        .unwrap();
    assert_eq!(live_granted.summary.title, "Authorized Override");
    assert!(!facts::is_field_locked(
        &facts::read_locked_fields(&live_granted),
        "title"
    ));

    // PromoteWork MUST ALWAYS reject `force_locked: true` AND non-empty `unlock_fields`
    // in `post_promotion_patch_json` — even on a trusted local admin endpoint!
    let local = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let local_client = local.client().await;
    let (promo_work, promo_art, _) = local
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-1-promo",
            "Promo Local",
            "p1-1-p.mp4",
            b"promo payload",
            None,
        )
        .await;
    for bad_patch in [
        json!({"summary": "Forced", "force_locked": true}),
        json!({"summary": "Unlocked", "unlock_fields": ["title"]}),
    ] {
        let err = local_client
            .promote_work(PromoteWorkRequest {
                workspace_id: WORKSPACE.into(),
                source_work_id: promo_work.clone(),
                provider: PROVIDER_A.into(),
                target_work_external_id: "work:p1-1-blocked".into(),
                post_promotion_patch_json: Some(serde_json::to_vec(&bad_patch).unwrap()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::InvalidArgument);
    }
    // Zero members moved: source work and artifact remain alive.
    assert!(
        local
            .library()
            .catalog()
            .get(promo_work)
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(
        local
            .library()
            .catalog()
            .get(promo_art)
            .await
            .unwrap()
            .summary
            .alive
    );
    granted.close().await;
    local.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_2_patch_catalog_metadata_commits_scalars_authors_and_tags_atomically_with_cas() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let client = harness.client().await;

    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-2-atomic",
            "Before Atomic",
            "p1-2.mp4",
            b"p1-2 payload",
            None,
        )
        .await;

    let v0 = harness.library().state().await.unwrap().applied_version;
    let patched = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            title: Some("After Atomic".into()),
            summary: Some("Atomic Summary".into()),
            ext_set_json: Some(serde_json::to_vec(&json!({"atomic_key": "ok"})).unwrap()),
            expected_graph_version_json: Some(serde_json::to_vec(&v0).unwrap()),
            assertion_provider: Some(PROVIDER_A.into()),
            authors: vec![CatalogAuthorPatch {
                display_name: "Atomic Author".into(),
                role: "author".into(),
                ..Default::default()
            }],
            tags: vec![CatalogTagPatch {
                namespace: Some("genre".into()),
                key: "atomic-tag".into(),
                display_name: Some("Atomic Tag".into()),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(patched.changed);
    assert!(patched.applied_fields.iter().any(|f| f == "title"));
    assert!(patched.applied_fields.iter().any(|f| f == "authors"));
    assert!(patched.applied_fields.iter().any(|f| f == "tags"));

    let v1 = harness.library().state().await.unwrap().applied_version;
    // Advance graph version independently so `v1` becomes stale.
    client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            user_note: Some("Concurrent edit".into()),
            ..Default::default()
        })
        .await
        .unwrap();

    // Attempt a combined scalar + ext + author + tag patch pinned to stale `v1`:
    // MUST abort cleanly with ZERO partial commit of scalars, authors, or tags.
    let conflict_err = client
        .patch_catalog_metadata(PatchCatalogMetadataRequest {
            workspace_id: WORKSPACE.into(),
            item_id: work_id.clone(),
            title: Some("Should Never Commit".into()),
            ext_set_json: Some(serde_json::to_vec(&json!({"stale_key": true})).unwrap()),
            expected_graph_version_json: Some(serde_json::to_vec(&v1).unwrap()),
            assertion_provider: Some(PROVIDER_A.into()),
            authors: vec![CatalogAuthorPatch {
                display_name: "Should Never Land Author".into(),
                role: "author".into(),
                ..Default::default()
            }],
            tags: vec![CatalogTagPatch {
                namespace: Some("genre".into()),
                key: "never-land-tag".into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(conflict_err.code, connectrpc::ErrorCode::Aborted);

    let live = harness
        .library()
        .catalog()
        .get(work_id.clone())
        .await
        .unwrap();
    assert_eq!(live.summary.title, "After Atomic");
    assert!(
        live.properties
            .get(facts::EXT_PROPERTY)
            .and_then(|v| v.get("stale_key"))
            .is_none()
    );
    let tag_page = harness
        .library()
        .query(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: trove_core::library::catalog::WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            32,
        )
        .await
        .unwrap();
    assert!(
        tag_page
            .entries
            .iter()
            .all(|e| e.item.title != "never-land-tag")
    );

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_3_patch_catalog_metadata_rejects_empty_cas_version_strings() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let client = harness.client().await;

    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-3-empty-cas",
            "Unchanged Title",
            "p1-3.mp4",
            b"p1-3 payload",
            None,
        )
        .await;

    for empty_bytes in [Vec::new(), b"   \n\t ".to_vec()] {
        let err_graph = client
            .patch_catalog_metadata(PatchCatalogMetadataRequest {
                workspace_id: WORKSPACE.into(),
                item_id: work_id.clone(),
                title: Some("Bypassed CAS".into()),
                expected_graph_version_json: Some(empty_bytes.clone()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err_graph.code, connectrpc::ErrorCode::InvalidArgument);

        let err_body = client
            .patch_catalog_metadata(PatchCatalogMetadataRequest {
                workspace_id: WORKSPACE.into(),
                item_id: work_id.clone(),
                title: Some("Bypassed Body CAS".into()),
                expected_body_version_json: Some(empty_bytes.clone()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err_body.code, connectrpc::ErrorCode::InvalidArgument);

        let err_ext = client
            .patch_catalog_metadata(PatchCatalogMetadataRequest {
                workspace_id: WORKSPACE.into(),
                item_id: work_id.clone(),
                ext_set_json: Some(empty_bytes),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err_ext.code, connectrpc::ErrorCode::InvalidArgument);
    }

    assert_eq!(
        harness
            .library()
            .catalog()
            .get(work_id)
            .await
            .unwrap()
            .summary
            .title,
        "Unchanged Title"
    );
    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_4_promote_work_rejects_invalid_post_promotion_patch_upfront_with_zero_members_moved() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let client = harness.client().await;

    let (work_id, art_id, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-4-invalid-patch",
            "Local Work",
            "p1-4.mp4",
            b"p1-4 payload",
            None,
        )
        .await;

    let invalid_rating = serde_json::to_vec(&json!({"rating100": 101})).unwrap();
    let invalid_secret_url =
        serde_json::to_vec(&json!({"source_url": "https://catalog-a.example/item?token=secret"}))
            .unwrap();

    for (dry_run, payload) in [
        (true, invalid_rating.clone()),
        (false, invalid_rating),
        (false, invalid_secret_url),
    ] {
        let err = client
            .promote_work(PromoteWorkRequest {
                workspace_id: WORKSPACE.into(),
                source_work_id: work_id.clone(),
                provider: PROVIDER_A.into(),
                target_work_external_id: "work:p1-4-should-not-exist".into(),
                post_promotion_patch_json: Some(payload),
                dry_run,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::InvalidArgument);
    }

    // Source work and artifact MUST remain untouched and alive; canonical work was NEVER created.
    assert!(
        harness
            .library()
            .catalog()
            .get(work_id)
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(
        harness
            .library()
            .catalog()
            .get(art_id)
            .await
            .unwrap()
            .summary
            .alive
    );
    let maybe_canon = harness
        .library()
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: PROVIDER_A.into(),
                value: "work:p1-4-should-not-exist".into(),
            },
            String::new(),
            10,
        )
        .await
        .unwrap();
    assert!(maybe_canon.entries.is_empty());

    harness.close().await;
}

struct LateCancelRacingBackend {
    inner: Arc<FixtureMetadataLookup>,
    enrichment_root: PathBuf,
    run_id: std::sync::Mutex<Option<String>>,
}

impl MetadataLookupBackend for LateCancelRacingBackend {
    fn list_providers<'a>(
        &'a self,
    ) -> Pin<
        Box<
            dyn Future<Output = trove_management::Result<Vec<MetadataLookupProviderInfo>>>
                + Send
                + 'a,
        >,
    > {
        self.inner.list_providers()
    }

    fn lookup_metadata<'a>(
        &'a self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = trove_management::Result<MetadataLookupResult>> + Send + 'a>>
    {
        Box::pin(async move {
            let result = self.inner.lookup_metadata(invocation).await?;
            // Simulate a late `EnrichCancel` landing right before fetch finalizes state!
            let run_id = self.run_id.lock().unwrap().clone();
            if let Some(run_id) = run_id {
                let store = EnrichmentStore::open_in_data_root(&self.enrichment_root)
                    .await
                    .unwrap();
                let _ = store.cancel_run_if_not_terminal(&run_id).await.unwrap();
                store.close().await.unwrap();
            }
            Ok(result)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_5_enrich_cancel_refuses_cancelled_runs_preserves_state_and_stops_apply_resume() {
    let url = "https://catalog-a.example/works/p1-5";
    let fixture = fixture_backend_for_url(url, "work:p1-5", "P1-5 Work");
    let harness =
        RpcHarness::open_local(PromotionSourcePolicy::standard(), Some(fixture.clone())).await;
    let client = harness.client().await;

    let mut props = ItemProperties::new();
    props.insert(facts::SOURCE_URL.into(), Value::String(url.into()));
    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-5-work",
            "P1-5 Work",
            "p1-5.mp4",
            b"p1-5 payload",
            Some(props),
        )
        .await;

    // Part A: Cancelled run MUST refuse starting Fetch, Preview, ResolveDecision, and Apply.
    let scan = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    client
        .enrich_cancel(EnrichCancelRequest {
            run_id: scan.run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();

    let fetch_err = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(fetch_err.code, connectrpc::ErrorCode::FailedPrecondition);

    let preview_err = client
        .enrich_preview(EnrichPreviewRequest {
            run_id: scan.run_id.clone(),
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(preview_err.code, connectrpc::ErrorCode::FailedPrecondition);

    let resolve_err = client
        .enrich_resolve_decision(EnrichResolveDecisionRequest {
            run_id: scan.run_id.clone(),
            work_item_id: work_id.clone(),
            field_path: "summary".into(),
            resolution: EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_SKIP.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(resolve_err.code, connectrpc::ErrorCode::FailedPrecondition);

    let apply_err = client
        .enrich_apply(EnrichApplyRequest {
            run_id: scan.run_id.clone(),
            dry_run: false,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(apply_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // Part B: Late cancel during fetch MUST NOT be overwritten to `fetched`.
    let racing_backend = Arc::new(LateCancelRacingBackend {
        inner: fixture,
        enrichment_root: harness.root.clone(),
        run_id: std::sync::Mutex::new(None),
    });
    harness
        .management
        .set_metadata_lookup_backend(racing_backend.clone());
    let scan_race = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    *racing_backend.run_id.lock().unwrap() = Some(scan_race.run_id.clone());
    let fetch_race = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan_race.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(fetch_race.cancelled);
    let status_after_race = client
        .enrich_status(EnrichStatusRequest {
            run_id: scan_race.run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status_after_race.state, "cancelled");

    // Part C: `Apply(resume: true)` respects `cancel.is_cancelled()` checkpoints inside
    // BOTH `pending` and `graph_committed` resume loops without mutating intents!
    let store = harness.management.enrichment_store().await.unwrap();
    let resume_run = store
        .create_run(WORKSPACE, "full", "{}", "{}")
        .await
        .unwrap();
    let v_json =
        serde_json::to_string(&harness.library().state().await.unwrap().applied_version).unwrap();
    let body_ver_json = serde_json::to_string(
        &harness
            .library()
            .catalog()
            .work_body_version(&work_id)
            .await
            .unwrap(),
    )
    .unwrap();
    let pending_intent = store
        .create_apply_intent(
            &resume_run.run_id,
            &work_id,
            "lane_a",
            &format!("cmd-pending-{}", id()),
            &v_json,
            &body_ver_json,
            "[]",
            Some("{}"),
            None,
            None,
        )
        .await
        .unwrap();
    let committed_intent = store
        .create_apply_intent(
            &resume_run.run_id,
            &work_id,
            "lane_a",
            &format!("cmd-committed-{}", id()),
            &v_json,
            &body_ver_json,
            "[]",
            None,
            None,
            Some("Body text waiting for resume"),
        )
        .await
        .unwrap();
    store
        .update_apply_intent_phase(&committed_intent.intent_id, "graph_committed", None, None)
        .await
        .unwrap();

    let cancelled_token = CancellationToken::new();
    cancelled_token.cancel();
    let engine = EnrichmentEngine::new(store.clone()).with_cancellation(cancelled_token);
    let apply_resumed = engine
        .apply(
            &harness.library(),
            Some(harness.management.as_ref()),
            ApplyRequest {
                run_id: resume_run.run_id.clone(),
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(apply_resumed.cancelled);
    assert_eq!(apply_resumed.applied_works, 0);
    // Both intents remain untouched at their safe pre-cancel phases.
    let still_pending = store
        .list_apply_intents_by_phase(&resume_run.run_id, "pending")
        .await
        .unwrap();
    let still_committed = store
        .list_apply_intents_by_phase(&resume_run.run_id, "graph_committed")
        .await
        .unwrap();
    assert_eq!(still_pending.len(), 1);
    assert_eq!(still_pending[0].intent_id, pending_intent.intent_id);
    assert_eq!(still_committed.len(), 1);
    assert_eq!(still_committed[0].intent_id, committed_intent.intent_id);
    assert_eq!(
        store.require_run(&resume_run.run_id).await.unwrap().state,
        "cancelled"
    );

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_6_enrich_apply_dry_run_is_read_only_and_run_mutations_are_mutually_exclusive() {
    let url = "https://catalog-a.example/works/p1-6-medium";
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(MetadataLookupProviderInfo {
        provider_id: PROVIDER_A.into(),
        capability_version: 1,
        rule_version: "2026.12".into(),
        auth_mode: MetadataLookupAuthMode::Anonymous,
        key_kinds: vec![MetadataLookupKeyKind::Url],
        max_batch_size: 8,
        url_patterns: vec!["https://catalog-a.example/*".into()],
    });
    // Confidence 8_200 -> Recommendation::Medium (passes Medium, rejected by Strong!).
    fixture
        .insert_response(
            PROVIDER_A,
            None,
            &MetadataLookupKey::Url { url: url.into() },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![MetadataCandidate {
                    canonical_external_id: "work:p1-6-med".into(),
                    entity_kind: MetadataEntityKind::Work,
                    confidence_bps: 8_200,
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
                        title: Some("P1-6 Medium Work".into()),
                        summary: Some("Medium confidence summary".into()),
                        source_url: Some(url.into()),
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

    let mut props = ItemProperties::new();
    props.insert(facts::SOURCE_URL.into(), Value::String(url.into()));
    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-6-local",
            "P1-6 Medium Work",
            "p1-6.mp4",
            b"p1-6 payload",
            Some(props),
        )
        .await;

    let scan = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();

    // Step 1: Prepare a Medium preview plan (generation 1).
    let med_preview = client
        .enrich_preview(EnrichPreviewRequest {
            run_id: scan.run_id.clone(),
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_MEDIUM.into(),
            pure_meta_only: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(med_preview.lane_a_pure_meta.len(), 1);
    let store = harness.management.enrichment_store().await.unwrap();
    assert_eq!(
        store
            .require_run(&scan.run_id)
            .await
            .unwrap()
            .preview_generation,
        1
    );
    let gen1_decisions = store
        .list_decisions_for_generation(&scan.run_id, 1)
        .await
        .unwrap();
    assert!(gen1_decisions.iter().any(|d| d.field_path == "summary"));

    // Step 2: Run `EnrichApply(dry_run: true, accept_threshold: STRONG)`:
    // MUST evaluate Strong dry-run WITHOUT advancing `preview_generation` or clobbering Medium decisions!
    let strong_dry = client
        .enrich_apply(EnrichApplyRequest {
            run_id: scan.run_id.clone(),
            dry_run: true,
            pure_meta_only: true,
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(strong_dry.dry_run);
    assert!(strong_dry.dry_run_preview.lane_a_pure_meta.is_empty());
    assert_eq!(
        store
            .require_run(&scan.run_id)
            .await
            .unwrap()
            .preview_generation,
        1
    );
    let gen1_after_dry = store
        .list_decisions_for_generation(&scan.run_id, 1)
        .await
        .unwrap();
    assert_eq!(gen1_after_dry.len(), gen1_decisions.len());

    // Step 3: `EnrichApply(dry_run: true)` without explicit threshold inspects persisted Medium plan!
    let snapshot_dry = client
        .enrich_apply(EnrichApplyRequest {
            run_id: scan.run_id.clone(),
            dry_run: true,
            pure_meta_only: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(snapshot_dry.dry_run_preview.lane_a_pure_meta.len(), 1);
    assert_eq!(
        store
            .require_run(&scan.run_id)
            .await
            .unwrap()
            .preview_generation,
        1
    );

    // Step 4: Real `EnrichApply(dry_run: false)` commits the untouched Medium plan cleanly!
    let applied = client
        .enrich_apply(EnrichApplyRequest {
            run_id: scan.run_id.clone(),
            dry_run: false,
            pure_meta_only: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(applied.applied_works, 1);
    let live = harness
        .library()
        .catalog()
        .get(work_id.clone())
        .await
        .unwrap();
    assert_eq!(
        live.properties
            .get(facts::SUMMARY_PROPERTY)
            .and_then(Value::as_str),
        Some("Medium confidence summary")
    );

    // Part B: Concurrent mutating calls on the same `run_id` MUST be serialized/rejected (`Aborted`).
    let started = Arc::new(Notify::new());
    let blocking = Arc::new(BlockingLookupBackend {
        started: started.clone(),
    });
    harness.management.set_metadata_lookup_backend(blocking);
    let scan2 = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();

    let fetch_client = client.clone();
    let run_id_2 = scan2.run_id.clone();
    let fetch_task = tokio::spawn(async move {
        fetch_client
            .enrich_fetch(EnrichFetchRequest {
                run_id: run_id_2,
                providers: vec![PROVIDER_A.into()],
                ..Default::default()
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .unwrap();

    // While `Fetch` holds the run lock, concurrent Preview / ResolveDecision / Apply MUST reject!
    let preview_conflict = client
        .enrich_preview(EnrichPreviewRequest {
            run_id: scan2.run_id.clone(),
            accept_threshold: EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(preview_conflict.code, connectrpc::ErrorCode::Aborted);

    let resolve_conflict = client
        .enrich_resolve_decision(EnrichResolveDecisionRequest {
            run_id: scan2.run_id.clone(),
            work_item_id: work_id,
            field_path: "summary".into(),
            resolution: EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_SKIP.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(resolve_conflict.code, connectrpc::ErrorCode::Aborted);

    let apply_conflict = client
        .enrich_apply(EnrichApplyRequest {
            run_id: scan2.run_id.clone(),
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(apply_conflict.code, connectrpc::ErrorCode::Aborted);

    // Cleanly cancel the blocked fetch to wind down.
    client
        .enrich_cancel(EnrichCancelRequest {
            run_id: scan2.run_id,
            ..Default::default()
        })
        .await
        .unwrap();
    let fetch_res = fetch_task.await.unwrap().unwrap().into_owned();
    assert!(fetch_res.cancelled);

    harness.close().await;
}

struct CountingLookupBackend {
    calls: Arc<AtomicUsize>,
}

impl MetadataLookupBackend for CountingLookupBackend {
    fn list_providers<'a>(
        &'a self,
    ) -> Pin<
        Box<
            dyn Future<Output = trove_management::Result<Vec<MetadataLookupProviderInfo>>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async {
            Ok(vec![MetadataLookupProviderInfo {
                provider_id: PROVIDER_A.into(),
                capability_version: 1,
                rule_version: "2026.12".into(),
                auth_mode: MetadataLookupAuthMode::Anonymous,
                key_kinds: vec![MetadataLookupKeyKind::Url],
                max_batch_size: 8,
                url_patterns: vec!["https://catalog-a.example/*".into()],
            }])
        })
    }

    fn lookup_metadata<'a>(
        &'a self,
        _invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = trove_management::Result<MetadataLookupResult>> + Send + 'a>>
    {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(trove_management::Error::Invalid("should never be called")) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_7_enrich_fetch_rejects_unknown_json_route_fields_and_empty_route_choice() {
    // Part A: Unknown/misspelled JSON key inside nested `route` MUST fail deserialization!
    let bad_json = r#"{"runId":"01950000-0000-7000-8000-000000000001","route":{"direc":true}}"#;
    let parsed_err = serde_json::from_str::<EnrichFetchRequest>(bad_json);
    assert!(
        parsed_err.is_err(),
        "misspelled route field must be rejected by strict_message_field"
    );

    let good_json = r#"{"runId":"01950000-0000-7000-8000-000000000001","route":{"direct":true}}"#;
    let parsed_ok = serde_json::from_str::<EnrichFetchRequest>(good_json).unwrap();
    assert!(matches!(
        parsed_ok
            .route
            .as_option()
            .and_then(|r| r.selection.as_ref()),
        Some(route_choice::Selection::Direct(true))
    ));

    // Part B: Present but empty `RouteChoice` (or `direct: false`) MUST fail closed with
    // `InvalidArgument` without ever invoking the backend or falling back to Direct!
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(CountingLookupBackend {
        calls: calls.clone(),
    });
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), Some(backend)).await;
    let client = harness.client().await;

    let mut props = ItemProperties::new();
    props.insert(
        facts::SOURCE_URL.into(),
        Value::String("https://catalog-a.example/works/p1-7".into()),
    );
    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-7-work",
            "P1-7 Work",
            "p1-7.mp4",
            b"p1-7 payload",
            Some(props),
        )
        .await;
    let scan = client
        .enrich_scan(EnrichScanRequest {
            workspace_id: WORKSPACE.into(),
            work_ids: vec![work_id],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();

    let empty_route_err = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            route: Some(RouteChoice::default()).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(empty_route_err.code, connectrpc::ErrorCode::InvalidArgument);

    let false_direct_err = client
        .enrich_fetch(EnrichFetchRequest {
            run_id: scan.run_id,
            providers: vec![PROVIDER_A.into()],
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(false)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        false_direct_err.code,
        connectrpc::ErrorCode::InvalidArgument
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    harness.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_8_cli_catalog_promote_exits_nonzero_and_outputs_valid_json_on_conflict() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;

    // Create a local work with TWO alive artifacts so omitting `--artifact-map` yields `Conflict`.
    let (work_id, _, _) = harness
        .create_work_with_file(
            "local",
            "trove.local",
            "p1-8-multi-art",
            "Multi Artifact Work",
            "part1.mp4",
            b"part 1 payload",
            None,
        )
        .await;
    let file2 = harness
        .import_bytes("part2.mp4", "video/mp4", b"part 2 payload")
        .await;
    let art2_props = ItemProperties::from([
        (SOURCE_PROVIDER.into(), Value::String("local".into())),
        (MEDIA_KIND.into(), Value::String("video".into())),
        (MEDIA_ROLE.into(), Value::String("primary".into())),
        (MEDIA_MIME.into(), Value::String("video/mp4".into())),
    ]);
    let loc2_props = ItemProperties::from([
        (SOURCE_PROVIDER.into(), Value::String("local".into())),
        (SOURCE_REL_PATH.into(), Value::String("part2.mp4".into())),
    ]);
    let rep2_props = ItemProperties::from([
        (VARIANT_KEY.into(), Value::String("original".into())),
        (IS_PREFERRED.into(), Value::Bool(true)),
    ]);
    harness
        .library()
        .apply(
            id(),
            None,
            vec![
                record_mutation(
                    "a2".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "part2.mp4".into(),
                        external_id: Some(ExternalId {
                            namespace: "trove.local".into(),
                            value: "p1-8-multi-art:art2".into(),
                        }),
                        properties: art2_props,
                    },
                )
                .unwrap(),
                ItemMutation::Create {
                    temp_id: "f2".into(),
                    kind: ItemContentKind::File,
                    title: "part2.mp4".into(),
                    types: vec![FILE_TYPE.into()],
                    properties: ItemProperties::new(),
                    file: Some(file2),
                },
                record_mutation(
                    "loc2".into(),
                    Record {
                        type_id: SOURCE_LOCATION_TYPE.into(),
                        title: "part2.mp4".into(),
                        external_id: None,
                        properties: loc2_props,
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "wa2".into(),
                    WORK_ARTIFACT_RELATION.into(),
                    ItemRef::Id(work_id.clone()),
                    ItemRef::Temp("a2".into()),
                    Assertion {
                        source: "local".into(),
                        confirmed: true,
                        role: None,
                        properties: ItemProperties::new(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "af2".into(),
                    ARTIFACT_FILE_RELATION.into(),
                    ItemRef::Temp("a2".into()),
                    ItemRef::Temp("f2".into()),
                    Assertion {
                        source: "local".into(),
                        confirmed: true,
                        role: None,
                        properties: rep2_props,
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "aloc2".into(),
                    LOCATED_AT_RELATION.into(),
                    ItemRef::Temp("a2".into()),
                    ItemRef::Temp("loc2".into()),
                    Assertion {
                        source: "local".into(),
                        confirmed: true,
                        role: None,
                        properties: ItemProperties::new(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();

    let output = harness
        .run_cli(
            &[
                "catalog",
                "--workspace",
                WORKSPACE,
                "promote",
                &work_id,
                "--provider",
                PROVIDER_A,
                "--external-id",
                "work:p1-8-conflict",
            ],
            None,
        )
        .await;

    // MUST exit nonzero AND still emit clean, parseable JSON report on stdout!
    assert!(
        !output.status.success(),
        "expected nonzero exit on promotion conflict, stdout={}",
        String::from_utf8_lossy(&output.stdout)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout must remain valid JSON on conflict ({e}): {}",
            String::from_utf8_lossy(&output.stdout)
        )
    });
    assert_eq!(report["outcome"], "WORK_PROMOTION_OUTCOME_KIND_CONFLICT");
    assert!(
        report["conflictReason"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );

    harness.close().await;
}

#[tokio::test]
async fn explicit_references_preview_before_landing_and_preserve_unresolved_targets() {
    let harness = RpcHarness::open_local(PromotionSourcePolicy::standard(), None).await;
    let client = harness.client().await;
    let (work_id, _, _) = harness
        .create_work_with_file(
            "provider-a",
            PROVIDER_A,
            "provider-a:post:42",
            "Original",
            "42.mp4",
            b"original clip",
            None,
        )
        .await;
    let refs = json!({"conversation_id":"provider-a:post:1","reply_to":"provider-a:post:41","quotes":"provider-a:post:3","is_quote":true,"is_reply":true});
    let request = |dry_run| PatchCatalogMetadataRequest {
        workspace_id: WORKSPACE.into(),
        item_id: work_id.clone(),
        assertion_provider: Some(PROVIDER_A.into()),
        ext_set_json: Some(serde_json::to_vec(&json!({"references":refs})).unwrap()),
        dry_run,
        ..Default::default()
    };
    let before = harness.library().state().await.unwrap().applied_version;
    assert!(
        client
            .patch_catalog_metadata(request(true))
            .await
            .unwrap()
            .into_owned()
            .changed
    );
    assert_eq!(
        harness.library().state().await.unwrap().applied_version,
        before
    );
    assert!(
        client
            .patch_catalog_metadata(request(false))
            .await
            .unwrap()
            .into_owned()
            .changed
    );
    let work = harness.library().get(work_id.clone()).await.unwrap();
    assert_eq!(work.properties["trove:work_references"], refs);
    assert!(work.properties.contains_key("trove:pending_reply"));
    assert!(work.properties.contains_key("trove:pending_quote"));
    assert!(
        !client
            .patch_catalog_metadata(request(false))
            .await
            .unwrap()
            .into_owned()
            .changed
    );
    harness.close().await;
}
