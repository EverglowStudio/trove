//! Source contracts for actual NAS assembly; SQLite is not a PG/NAS acceptance.
use super::*;
use crate::config::{self, execution};
use buffa::{HasMessageView, Message};
use connectrpc::{RequestContext, ServiceRequest};
use futures::{FutureExt, future::BoxFuture};
use std::{io::Write, os::unix::fs::OpenOptionsExt, path::Path, time::Duration};
use trove_host::execution_placement::control::{self, PlacementScope, api};
use trove_management::{
    api as common,
    placement::{PlacementIntent, PlacementKey, Processing},
};
use weft_core::{ConnectError, ErrorCode};
use weft_ingest::jobs::{JobKey, SourceTarget};

const TOKEN: &str = "p25-nas-execution-synthetic-token-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(30);

pub(super) fn input(root: &Path) -> config::Config {
    serde_json::from_value(serde_json::json!({
        "workspace_id": "p25", "health_listen": "127.0.0.1:0", "volume": {"id": uuid::Uuid::now_v7()},
        "data_root": root.join("nas"),
        "database_url_file": root.join("database-url"), "listen": "127.0.0.1:0",
        "tls_cert_file": root.join("certificate.pem"), "tls_key_file": root.join("key.pem"),
        "token_file": root.join("token"), "staging_bytes": 16 * 1024 * 1024,
        "log_filter": "warn"
    }))
    .unwrap()
}

fn grant(node: &str) -> execution::Config {
    execution::Config {
        execution_node_id: node.into(),
        workspace_id: "p25".into(),
        save_targets: vec![execution::SaveTarget::Local {}],
        processing_pair_file: None,
    }
}

fn routes(controls: Option<execution::Controls>, present: bool) {
    let (local, lan) = execution::register(
        controls,
        connectrpc::Router::new(),
        connectrpc::Router::new(),
    );
    for router in [local, lan] {
        for path in [
            control::SUBMIT_PATH,
            control::RUN_PATH,
            control::GET_PATH,
            control::CANCEL_PATH,
        ] {
            assert_eq!(router.has_method(path), present, "{path}");
        }
    }
}

#[test]
fn execution_is_explicitly_off_even_with_a_retention_grant() {
    let mut config = input(Path::new("/synthetic-p25"));
    assert!(config.execution.is_none());
    config.validate().unwrap();
    config.retention = Some(crate::retention::Config {
        execution_node_id: "other-source".into(),
        source_pair_file: "/synthetic-p25/source-pair.json".into(),
    });
    config.validate().unwrap();
    assert!(config.execution.is_none());
    routes(None, false);
    assert!(
        serde_json::from_value::<Option<execution::Config>>(serde_json::Value::Null)
            .unwrap()
            .is_none()
    );
}

#[test]
fn configuration_fixes_scope_and_a_nonempty_distinct_save_set() {
    let mut config = input(Path::new("/synthetic-p25"));
    config.execution = Some(grant("nas-node"));
    config.validate().unwrap();
    config.execution.as_mut().unwrap().workspace_id = "different-workspace".into();
    assert!(config.validate().is_err());
    let mut good = grant("nas-node");
    good.save_targets.push(execution::SaveTarget::Remote {
        node_id: "local-host".into(),
        pair_file: "/synthetic-p25/local-pair.json".into(),
    });
    good.validate("p25").unwrap();
    for nodes in [
        vec![],
        vec![execution::SaveTarget::Local {}; 2],
        vec![execution::SaveTarget::Local {}; 9],
    ] {
        let mut invalid = good.clone();
        invalid.save_targets = nodes;
        assert!(invalid.validate("p25").is_err());
    }
    for (node, path) in [
        ("nas-node", "/p.json"),
        ("bad/node", "/p.json"),
        ("host", "relative.json"),
    ] {
        let mut invalid = good.clone();
        invalid.save_targets[1] = execution::SaveTarget::Remote {
            node_id: node.into(),
            pair_file: path.into(),
        };
        assert!(invalid.validate("p25").is_err());
    }
    for duplicate in [
        execution::SaveTarget::Remote {
            node_id: "local-host".into(),
            pair_file: "/other.json".into(),
        },
        execution::SaveTarget::Remote {
            node_id: "another-host".into(),
            pair_file: "/synthetic-p25/local-pair.json".into(),
        },
    ] {
        let mut invalid = good.clone();
        invalid.save_targets.push(duplicate);
        assert!(invalid.validate("p25").is_err());
    }
    for field in ["endpoint", "token", "plugin_path", "allow_source_release"] {
        let mut value = serde_json::json!({
            "execution_node_id": "nas-node", "workspace_id": "p25",
            "save_targets": [{"kind":"local"}]
        });
        value[field] = "not-a-field".into();
        assert!(serde_json::from_value::<execution::Config>(value).is_err());
        let mut target = serde_json::json!({"kind":"local"});
        target[field] = "not-a-field".into();
        assert!(serde_json::from_value::<execution::SaveTarget>(target).is_err());
    }
}

fn write_private(path: &Path, value: &[u8]) {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(value)
        .unwrap();
}

fn private_tls(config: &config::Config) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    write_private(&config.tls_cert_file, cert.pem().as_bytes());
    write_private(&config.tls_key_file, signing_key.serialize_pem().as_bytes());
    write_private(&config.token_file, format!("{TOKEN}\r\n").as_bytes());
}

fn context(token: Option<&str>) -> RequestContext {
    let mut headers = http::HeaderMap::new();
    if let Some(token) = token {
        let mut value = http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap();
        value.set_sensitive(true);
        headers.insert(http::header::AUTHORIZATION, value);
    }
    RequestContext::new(headers)
}

async fn get_error(
    service: &control::PlacementControl,
    context: RequestContext,
    request: api::KeyRequest,
) -> ConnectError {
    use api::PlacementControl;
    let body = bytes::Bytes::from(request.encode_to_vec());
    let view = api::KeyRequest::decode_view(&body).unwrap();
    service
        .get(context, ServiceRequest::from_parts(&view, &body))
        .await
        .err()
        .expect("rejected request")
}

/// Real SQLite/CAS/weft-ingest/Management resources placed in the original Services.
/// This does not call NasHost::open, whose production storage remains PG-only.
pub(super) async fn sqlite_services(root: &Path) -> Services {
    let url = format!("sqlite:{}", root.join("nas-unit.db").display());
    Owner::migrate(&url).await.unwrap();
    let platform = Arc::new(Store::open_existing(&url).await.unwrap());
    let cas = root.join("cas");
    let file_store = tokio::task::spawn_blocking(move || FileStore::open(cas))
        .await
        .unwrap()
        .unwrap();
    trove_host::startup::check(platform.clone(), file_store.clone(), true)
        .await
        .unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    assert_eq!(owner.identity(), platform.identity().await.unwrap());
    owner.attach_files(file_store).unwrap();
    let files = owner.files().unwrap();
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.join("staging"),
            input(root).ingest(),
        )
        .await
        .unwrap(),
    );
    let plugins = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(root.join("logs"), "warn").unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let management = Management::new(
        store,
        platform.clone(),
        ingest.clone(),
        plugins.clone(),
        None,
        logging.clone(),
    );
    Services {
        platform: Some(platform),
        owner: Some(owner),
        files: Some(files),
        ingest: Some(ingest),
        plugins: Some(plugins),
        logging: Some(logging),
        management: Some(management),
        ..Services::default()
    }
}

fn assemble(services: &mut Services, config: &execution::Config) {
    services.execution = Some(
        config
            .assemble(
                "p25",
                services.management.as_ref().unwrap().clone(),
                services.owner.as_ref().unwrap().clone(),
                services.ingest.as_ref().unwrap().clone(),
                services.remux.clone(),
                &services.execution_pairs,
            )
            .unwrap(),
    );
}

async fn intent(services: &Services) -> PlacementIntent {
    let node = services.owner.as_ref().unwrap().identity().to_owned();
    let source = uuid::Uuid::now_v7().to_string();
    services
        .management
        .as_ref()
        .unwrap()
        .store
        .mutate(common::Mutation {
            command_id: uuid::Uuid::now_v7().to_string(),
            record: Some(common::Record {
                value: Some(common::record::Value::Source(
                    common::Source {
                        id: source.clone(),
                        workspace_id: "p25".into(),
                        provider: "fixture".into(),
                        execution_node_id: node.clone(),
                        remote_id: "file".into(),
                        label: "fixture".into(),
                        entry_name: "file.bin".into(),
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
    PlacementIntent {
        key: PlacementKey {
            execution_node_id: node.clone(),
            job: JobKey {
                namespace: "trove".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
        },
        source_id: source,
        expected_source_revision: 1,
        artifact: "fixture-v1".into(),
        max_file_bytes: 1024,
        expected_root: SourceTarget {
            public_metadata: Vec::new(),
            id: "file".into(),
            name: "file.bin".into(),
            version: "v1".into(),
            size: Some(32),
            directory: false,
        },
        save_node_ids: vec![node],
        processing: Processing::Original,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_assembly_uses_original_store_ingest_and_nas_release_refusal() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let mut services = sqlite_services(root.path()).await;
    let owner = services.owner.as_ref().unwrap().clone();
    let config = grant(owner.identity());
    assert!(grant("wrong-node").validate_owner("p25", &owner).is_err());
    assert!(config.validate_owner("wrong-workspace", &owner).is_err());
    assemble(&mut services, &config);
    let placement = services.execution.as_ref().unwrap();
    let intent = intent(&services).await;
    let saved = placement.submit(intent.clone()).await.unwrap();
    assert_eq!(
        services
            .management
            .as_ref()
            .unwrap()
            .store
            .placement(&intent.key)
            .await
            .unwrap(),
        saved
    );
    assert_eq!(
        services
            .ingest
            .as_ref()
            .unwrap()
            .jobs()
            .query(&intent.key.job)
            .await
            .unwrap()
            .key(),
        &intent.key.job
    );
    assert!(matches!(
        placement.release(&intent.key).await,
        Err(trove_management::Error::Evidence(
            "release coverage is unproven"
        ))
    ));
    routes(
        Some(
            config
                .controls(placement.clone(), crate::retention::authorizer(TOKEN))
                .unwrap(),
        ),
        true,
    );
    tokio::time::timeout(WAIT, services.close())
        .await
        .unwrap()
        .unwrap();
    assert!(owner.lifetime().is_cancelled());
    assert!(services.ingest.as_ref().unwrap().close().await.is_ok());
    services.management.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_uds_needs_no_token_while_lan_uses_the_single_loaded_bearer() {
    use api::PlacementControl;

    let root = tempfile::tempdir_in("/tmp").unwrap();
    let mut services = sqlite_services(root.path()).await;
    let mut config = input(root.path());
    private_tls(&config);
    let (_, private_authorize) = config.lan().unwrap();
    assert_eq!(
        private_authorize(&context(None)).unwrap_err().code,
        ErrorCode::Unauthenticated
    );
    private_authorize(&context(Some(TOKEN))).unwrap();
    config.execution = Some(grant(services.owner.as_ref().unwrap().identity()));
    let (_, authorize) = config.lan().unwrap();
    let grant = config.execution.as_ref().unwrap();
    assemble(&mut services, grant);
    let controls = grant
        .controls(services.execution.as_ref().unwrap().clone(), authorize)
        .unwrap();
    let intent = intent(&services).await;
    services
        .execution
        .as_ref()
        .unwrap()
        .submit(intent.clone())
        .await
        .unwrap();
    let request = api::KeyRequest {
        expected: Some(controls.local.scope().clone().try_into().unwrap()).into(),
        key: Some(intent.key.try_into().unwrap()).into(),
        ..Default::default()
    };
    let body = bytes::Bytes::from(request.encode_to_vec());
    let view = api::KeyRequest::decode_view(&body).unwrap();
    for (service, token) in [(&controls.local, None), (&controls.lan, Some(TOKEN))] {
        assert!(
            service
                .get(context(token), ServiceRequest::from_parts(&view, &body))
                .await
                .is_ok()
        );
    }
    std::fs::write(
        &config.token_file,
        "p25-rotated-synthetic-token-0123456789abcdef",
    )
    .unwrap();
    let empty = api::KeyRequest::default();
    assert_eq!(
        get_error(&controls.local, context(None), empty.clone())
            .await
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        get_error(&controls.lan, context(None), empty.clone())
            .await
            .code,
        ErrorCode::Unauthenticated
    );
    assert_eq!(
        get_error(&controls.lan, context(Some(TOKEN)), empty.clone())
            .await
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        get_error(
            &controls.lan,
            context(Some("p25-rotated-synthetic-token-0123456789abcdef")),
            empty.clone()
        )
        .await
        .code,
        ErrorCode::Unauthenticated
    );
    for service in [&controls.local, &controls.lan] {
        for name in ["x-weft-remote", "x-weft-pair"] {
            let mut headers = context(Some(TOKEN)).headers().clone();
            headers.insert(name, http::HeaderValue::from_static("forwarded"));
            assert_eq!(
                get_error(service, RequestContext::new(headers), empty.clone())
                    .await
                    .code,
                ErrorCode::PermissionDenied
            );
        }
        for (node, workspace) in [
            ("wrong-node", "p25"),
            (grant.execution_node_id.as_str(), "wrong-workspace"),
        ] {
            let request = api::KeyRequest {
                expected: Some(
                    PlacementScope {
                        execution_node_id: node.into(),
                        space: weft_storage::items::ItemSpaceKey {
                            app_id: "trove".into(),
                            workspace_id: workspace.into(),
                        },
                    }
                    .try_into()
                    .unwrap(),
                )
                .into(),
                key: Some(
                    PlacementKey {
                        execution_node_id: grant.execution_node_id.clone(),
                        job: JobKey {
                            namespace: "trove".into(),
                            command_id: uuid::Uuid::now_v7().to_string(),
                        },
                    }
                    .try_into()
                    .unwrap(),
                )
                .into(),
                ..Default::default()
            };
            assert_eq!(
                get_error(service, context(Some(TOKEN)), request).await.code,
                ErrorCode::PermissionDenied
            );
        }
    }
    tokio::time::timeout(WAIT, services.close())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_rejection_retains_partial_pair_and_typed_cleanup() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let mut services = sqlite_services(root.path()).await;
    let config = input(root.path());
    private_tls(&config);
    let pair_path = root.path().join("pair.json");
    write_private(
        &pair_path,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": "p25", "pairing_id": "already-authorized",
            "base_url": "https://127.0.0.1:9", "trusted_cert_file": config.tls_cert_file,
            "token_file": config.token_file
        }))
        .unwrap(),
    );
    services.retention_pair = Some(crate::pair::Pair::read(&pair_path, "p25").unwrap());
    let owner = services.owner.as_ref().unwrap().clone();
    let mut grant = grant(owner.identity());
    grant.save_targets.push(execution::SaveTarget::Remote {
        node_id: "other-node".into(),
        pair_file: pair_path,
    });
    let startup = grant
        .open_pairs(
            &owner,
            &mut services.execution_pairs,
            [None, services.retention_pair.as_ref()],
        )
        .await
        .unwrap_err();
    assert!(matches!(
        startup,
        Error::Invalid("execution Pair IDs must be distinct")
    ));
    assert_eq!(services.execution_pairs.len(), 1);
    let partial = services.execution_pairs[0].client();
    let previous = services.retention_pair.as_ref().unwrap().client();
    assert!(!partial.lifetime().is_cancelled());
    assert!(!previous.lifetime().is_cancelled());
    // Only a transport failure is injected; no business success is fabricated.
    services.transport = Some(Transport {
        endpoints: Endpoints {
            health: "127.0.0.1:0".parse().unwrap(),
            management_socket: root.path().join("management.sock"),
            platform_socket: root.path().join("platform.sock"),
            analyzer_platform_socket: None,
            listen: "127.0.0.1:0".parse().unwrap(),
            backend_http_socket: None,
            slot: None,
        },
        done: weft_core::task::Owned::observe(
            async {
                Err(Error::from(ConnectError::unavailable(
                    "synthetic transport failure",
                )))
            },
            Error::task_lost,
        ),
    });
    let result: Result<()> = Error::combine(
        Err(startup),
        tokio::time::timeout(WAIT, services.close()).await.unwrap(),
    );
    let Error::Cleanup { cause, cleanup } = result.unwrap_err() else {
        panic!("typed startup and cleanup required");
    };
    assert!(matches!(
        cause.as_ref(),
        Error::Invalid("execution Pair IDs must be distinct")
    ));
    assert!(
        matches!(cleanup.as_ref(), Error::Connect(error) if error.code == ErrorCode::Unavailable)
    );
    assert!(partial.lifetime().is_cancelled());
    assert!(previous.lifetime().is_cancelled());
    assert!(owner.lifetime().is_cancelled());
    services.management.as_ref().unwrap().close().await.unwrap();
}

struct OwnedFailure {
    entered: CancellationToken,
    draining: CancellationToken,
    release: CancellationToken,
}

impl trove_management::placement::retention::RetentionWorker for OwnedFailure {
    fn retain(
        &self,
        _: ManagementStore,
        _: trove_management::placement::retention::RetentionRecord,
        _: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<
        'static,
        trove_management::Result<trove_management::placement::retention::RetentionRecord>,
    > {
        let entered = self.entered.clone();
        let draining = self.draining.clone();
        let release = self.release.clone();
        async move {
            entered.cancel();
            shutdown.cancelled().await;
            draining.cancel();
            release.cancelled().await;
            // Failure-only seam in the original owned admission, never a receipt.
            Err(trove_management::Error::Cleanup {
                cause: Arc::new(trove_management::Error::Evidence("synthetic owned failure")),
                cleanup: Arc::new(trove_management::Error::Ingest(weft_ingest::Error::Closed)),
            })
        }
        .boxed()
    }
}

/// A structurally valid failure input; neither published bytes nor Retained are
/// asserted. The original admission persists Intent/Receiving and then Failed.
fn failure_request(node: &str) -> trove_management::placement::retention::RetentionRequest {
    use trove_management::placement::{FixedArtifact, PublishedFile, retention::RetentionRequest};
    use weft_ingest::jobs::SubmitJob;
    use weft_storage::items::{ItemFile, ItemPeerVersion, ItemSpaceKey};
    let key = PlacementKey {
        execution_node_id: node.into(),
        job: JobKey {
            namespace: "trove".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
    };
    let target = SourceTarget {
        public_metadata: Vec::new(),
        id: "failure-only".into(),
        name: "file.bin".into(),
        version: "v1".into(),
        size: Some(32),
        directory: false,
    };
    let file = PublishedFile {
        publication: SubmitJob {
            incremental: None,
            key: key.job.clone(),
            publication_scope: "failure-only".into(),
            target_node: node.into(),
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
            parent_item_id: None,
            source: target.id.clone(),
            expected_root: Some(target.clone()),
            name: target.name.clone(),
            max_file_bytes: 1024,
        },
        target_key: target.key(),
        target,
        item_id: uuid::Uuid::now_v7().to_string(),
        file: ItemFile {
            hash: blake3::hash(&[7; 32]).to_hex().to_string(),
            size: 32,
            media_type: "application/octet-stream".into(),
        },
        required_applied: vec![ItemPeerVersion {
            peer_id: 1,
            counter: 1,
        }],
    };
    RetentionRequest {
        artifact: FixedArtifact {
            key,
            original: file.clone(),
            output: file,
            remux: None,
        },
        save_node_ids: vec![node.into()],
        target_node_id: node.into(),
        space_epoch: uuid::Uuid::now_v7().to_string(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_management_join_keeps_execution_pairs_live_and_retains_typed_failure() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let mut services = sqlite_services(root.path()).await;
    let config = input(root.path());
    private_tls(&config);
    let pair_path = root.path().join("execution-pair.json");
    write_private(
        &pair_path,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": "p25", "pairing_id": "execution-target",
            "base_url": "https://127.0.0.1:9", "trusted_cert_file": config.tls_cert_file,
            "token_file": config.token_file
        }))
        .unwrap(),
    );
    // Reading creates the original lazy Client, without saving or contacting it.
    services
        .execution_pairs
        .push(crate::pair::Pair::read(&pair_path, "p25").unwrap());
    let pair = services.execution_pairs[0].client();
    let owner = services.owner.as_ref().unwrap().clone();
    let management = services.management.as_ref().unwrap().clone();
    let mut grant = grant(owner.identity());
    grant.save_targets.push(execution::SaveTarget::Remote {
        node_id: "local-host".into(),
        pair_file: pair_path,
    });
    assemble(&mut services, &grant);
    let request = failure_request(owner.identity());
    let worker = Arc::new(OwnedFailure {
        entered: CancellationToken::new(),
        draining: CancellationToken::new(),
        release: CancellationToken::new(),
    });
    let run = management
        .start_retention(
            request.clone(),
            worker.clone(),
            services
                .files
                .as_ref()
                .unwrap()
                .acquire_use()
                .await
                .unwrap(),
        )
        .unwrap();
    tokio::time::timeout(WAIT, worker.entered.cancelled())
        .await
        .unwrap();
    let services = Arc::new(services);
    let owned = services.clone();
    let close = tokio::spawn(async move { owned.close().await });
    tokio::time::timeout(WAIT, worker.draining.cancelled())
        .await
        .unwrap();
    assert!(!close.is_finished());
    assert!(!pair.lifetime().is_cancelled());
    assert!(!owner.lifetime().is_cancelled());
    worker.release.cancel();
    let failure = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let Error::ManagementClose(closed) = tokio::time::timeout(WAIT, close)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err()
    else {
        panic!("original Management close failure required");
    };
    assert_eq!(closed.id, failure.id);
    let trove_management::Error::Cleanup { cause, cleanup } = &closed.cause else {
        panic!("both typed causes required");
    };
    assert!(matches!(
        cause.as_ref(),
        trove_management::Error::Evidence("synthetic owned failure")
    ));
    assert!(matches!(
        cleanup.as_ref(),
        trove_management::Error::Ingest(weft_ingest::Error::Closed)
    ));
    assert_eq!(management.close().await.unwrap_err().id, closed.id);
    assert!(pair.lifetime().is_cancelled());
    assert!(owner.lifetime().is_cancelled());
}

#[test]
fn shutdown_diagnostic_keeps_correlation_and_redacts_both_failure_branches() {
    let id = uuid::Uuid::now_v7().to_string();
    let error = Error::from(trove_management::Failure {
        id: id.clone(),
        cause: trove_management::Error::Ingest(weft_ingest::Error::Cleanup {
            cause: Arc::new(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
                Arc::new(weft_core::ConnectError::unauthenticated(
                    "private provider detail",
                )),
            ))),
            cleanup: Arc::new(weft_ingest::Error::Completion(Arc::new(
                weft_core::ConnectError::internal("private notification detail"),
            ))),
        }),
    });
    let text = super::failure_summary(&error);
    assert!(text.contains(&id));
    assert!(text.contains("plugin.rpc/unauthenticated"));
    assert!(text.contains("ingest.completion"));
    assert!(!text.contains("private"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn media_requires_trusted_tools_and_drains_before_the_owner() {
    use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};
    use trove_management::media_schedule::{LocalRss, MediaSchedule, RssScope};

    let root = tempfile::tempdir_in("/tmp").unwrap();
    let mut services = sqlite_services(root.path()).await;
    let mut config = input(root.path());
    config.data_root = root.path().to_owned();
    let manager = services.current_management();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = LocalRss::approve(
        &manager.store,
        &config.workspace_id,
        "Series".into(),
        format!("http://{}/feed", server.local_addr().unwrap()),
        RssScope::All,
    )
    .await
    .unwrap();
    MediaSchedule::open(&manager.store, &config.workspace_id, &id)
        .await
        .unwrap()
        .set_rss_automatic(true)
        .await
        .unwrap();

    let admission: weft_ingest::DownloadAdmission = Arc::new(|| Ok(()));
    let stop = CancellationToken::new();
    let consumer = std::sync::OnceLock::new();
    services
        .start_media(&config, None, admission.clone(), &stop, &consumer)
        .unwrap();
    assert!(services.media.is_none());
    assert!(consumer.get().is_none());
    let verifier = Some(root.path().join("unused"));
    services
        .start_media(
            &config,
            verifier.clone(),
            admission.clone(),
            &stop,
            &consumer,
        )
        .unwrap();
    assert!(
        services
            .start_media(&config, verifier, admission, &stop, &consumer)
            .is_err()
    );
    let host = NasHost::finish_spawn(services, stop);
    timeout(WAIT, async {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
            assert!(request.len() < 16384);
        }
        assert!(request.starts_with(b"GET /feed "));
        let status = manager.begin_drain(30_000).await.unwrap();
        assert!(!status.ready && status.active > 0);
        let owner = host.owner();
        // Dropping the first close observer must leave the real join running.
        assert!(host.close().now_or_never().is_none());
        host.wait_stopped().await.unwrap();
        let platform = host.services.platform.as_ref().unwrap();
        assert!(!std::ptr::eq(
            platform.connection(),
            platform.read_connection()
        ));
        for connection in [platform.read_connection(), platform.connection()] {
            let pool = connection.get_sqlite_connection_pool();
            assert!(pool.is_closed());
            assert_eq!(pool.size(), 0);
        }
        assert!(owner.lifetime().is_cancelled());
        assert!(consumer.get().unwrap().is_cancelled());
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        assert!(
            host.services
                .media
                .as_ref()
                .unwrap()
                .first_failure()
                .is_none()
        );
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn media_imports_require_both_direct_proofs_and_a_live_exclusive_consumer() {
    use crate::transport::{MANAGEMENT_HEADER, management_authorizer};
    use common::{ListMediaImportsRequest, ManagementService, RequestMediaImportRequest};
    use trove_management::rpc::Rpc;

    const ADMIN: &str = "nas-media-test-management-0123456789abcdef";
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let mut services = sqlite_services(root.path()).await;
    let config = input(root.path());
    let manager = services.current_management();
    let consumer = Arc::new(std::sync::OnceLock::new());
    let stop = CancellationToken::new();
    let scoped = || {
        Rpc::new(
            manager.clone(),
            management_authorizer(ADMIN, TOKEN).unwrap(),
        )
        .with_workspace_scope(&config.workspace_id)
    };
    let rpc =
        scoped().with_nas_media_imports(crate::retention::authorizer(TOKEN), consumer.clone());
    let mut headers = http::HeaderMap::new();
    headers.insert(MANAGEMENT_HEADER, ADMIN.parse().unwrap());
    headers.insert(
        http::header::AUTHORIZATION,
        format!("Bearer {TOKEN}").parse().unwrap(),
    );

    async fn list(
        rpc: &Rpc,
        headers: http::HeaderMap,
        workspace: &str,
    ) -> std::result::Result<(), ErrorCode> {
        let body = bytes::Bytes::from(
            ListMediaImportsRequest {
                workspace_id: workspace.into(),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let view = ListMediaImportsRequest::decode_view(&body).unwrap();
        rpc.list_media_imports(
            RequestContext::new(headers),
            ServiceRequest::from_parts(&view, &body),
        )
        .await
        .map(|_| ())
        .map_err(|error| error.code)
    }
    let workspace = &config.workspace_id;
    let denied = Err(ErrorCode::PermissionDenied);
    assert_eq!(list(&rpc, headers.clone(), workspace).await, denied);
    services
        .start_media(
            &config,
            Some(root.path().join("unused")),
            Arc::new(|| Ok(())),
            &stop,
            &consumer,
        )
        .unwrap();
    assert_eq!(list(&scoped(), headers.clone(), workspace).await, denied);
    list(&rpc, headers.clone(), workspace).await.unwrap();
    assert_eq!(list(&rpc, headers.clone(), "other").await, denied);
    for name in ["x-weft-pair", "x-weft-remote"] {
        let mut forwarded = headers.clone();
        forwarded.insert(name, "target".parse().unwrap());
        assert_eq!(list(&rpc, forwarded, workspace).await, denied);
    }
    let mut library_only = headers.clone();
    library_only.remove(MANAGEMENT_HEADER);
    assert_eq!(list(&rpc, library_only, workspace).await, denied);
    let mut admin_only = headers.clone();
    admin_only.remove(http::header::AUTHORIZATION);
    assert_eq!(
        list(&rpc, admin_only, workspace).await,
        Err(ErrorCode::Unauthenticated)
    );

    let drain = manager.begin_drain(30_000).await.unwrap();
    assert_eq!(
        list(&rpc, headers.clone(), workspace).await,
        Err(ErrorCode::Aborted)
    );
    let body = bytes::Bytes::from(
        RequestMediaImportRequest {
            workspace_id: workspace.clone(),
            subscription: uuid::Uuid::now_v7().to_string(),
            ticket: uuid::Uuid::now_v7().to_string(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let view = RequestMediaImportRequest::decode_view(&body).unwrap();
    let rejected = rpc
        .request_media_import(
            RequestContext::new(headers.clone()),
            ServiceRequest::from_parts(&view, &body),
        )
        .await
        .err()
        .expect("an active drain must fence imports");
    assert_eq!(rejected.code, ErrorCode::Aborted);
    manager.resume_drain(drain.token).await.unwrap();
    list(&rpc, headers.clone(), workspace).await.unwrap();
    services.media.as_ref().unwrap().close().await.unwrap();
    assert!(!stop.is_cancelled());
    assert_eq!(list(&rpc, headers, workspace).await, denied);
    services.close().await.unwrap();
}
