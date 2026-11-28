#![cfg(all(unix, feature = "nas"))]
//! The actual NAS modules, original Management joins and an explicit fresh PG fixture.
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "host_support/mod.rs"]
#[allow(dead_code)]
mod nas_fixture;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[allow(dead_code)]
mod placement_support;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[allow(dead_code)]
mod retention_support;
#[path = "../src/bin/trove-nas/runtime.rs"]
mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

use connectrpc::{RequestContext, client::CallOptions};
use placement_support::{Harness, WAIT};
pub use runtime::NasHost;
use std::{path::Path, sync::Arc};
use trove_host::execution_placement::replication::{
    RetentionTarget,
    control::{self, Accepted, Finished, RemoteRetentionTarget, RetentionScope, api},
};
use trove_management::placement::{Processing, ReleaseState, retention::*};
use weft_core::{ErrorCode, client::Client, proto::weft::items::v1 as items};

const TOKEN: &str = nas_fixture::TOKEN;

#[test]
#[ignore = "SDK fixture child process, invoked only by the real Host"]
fn placement_fixture() {
    placement_support::serve();
}

fn input(root: &Path) -> config::Config {
    serde_json::from_value(serde_json::json!({
        "workspace_id": "p25", "health_listen": "127.0.0.1:0", "volume": {"id": uuid::Uuid::now_v7()},
        "data_root": root.join("nas"),
        "database_url_file": root.join("database-url"), "listen": "127.0.0.1:0",
        "tls_cert_file": root.join("certificate.pem"), "tls_key_file": root.join("key.pem"),
        "token_file": root.join("token"), "staging_bytes": 16 * 1024 * 1024,
        "log_filter": "warn", "routes": null, "writeback": null
    }))
    .unwrap()
}

fn context(value: &str) -> RequestContext {
    let mut headers = http::HeaderMap::new();
    let mut value = http::HeaderValue::from_str(value).unwrap();
    value.set_sensitive(true);
    headers.insert(http::header::AUTHORIZATION, value);
    RequestContext::new(headers)
}

#[test]
fn retention_configuration_is_opt_in_and_scope_components_are_exact() {
    let mut config = input(Path::new("/synthetic-p25"));
    assert!(config.retention.is_none());
    config.validate().unwrap();
    config.retention = Some(retention::Config {
        execution_node_id: "source-01".into(),
        source_pair_file: "/synthetic-p25/source-pair.json".into(),
    });
    config.validate().unwrap();
    let grant = config.retention.as_mut().unwrap();
    for invalid in ["".into(), "other/source".into(), "x".repeat(129)] {
        grant.execution_node_id = invalid;
        assert!(grant.validate("p25").is_err());
    }
    grant.execution_node_id = "source-01".into();
    assert!(grant.validate("other/scope").is_err());
    assert!(grant.validate_target("p25", "source-01").is_err());
    assert!(grant.validate_target("p25", "invalid/target").is_err());
    grant.source_pair_file = "relative.json".into();
    assert!(grant.validate("p25").is_err());
    for extra in ["workspace_id", "app_id", "token_file", "target_node_id"] {
        let mut value = serde_json::json!({
            "execution_node_id": "source-01", "source_pair_file": "/synthetic-p25/pair.json"
        });
        value[extra] = "not-a-configuration-field".into();
        assert!(serde_json::from_value::<retention::Config>(value).is_err());
    }
}

#[test]
fn lan_and_control_use_one_private_token_load_with_exact_bearer_checks() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let mut config = input(root.path());
    nas_fixture::write(&config.tls_cert_file, cert.pem().as_bytes());
    nas_fixture::write(&config.tls_key_file, signing_key.serialize_pem().as_bytes());
    nas_fixture::write(&config.token_file, format!("{TOKEN}\r\n").as_bytes());
    let (_, private_authorize) = config.lan().unwrap();
    assert_eq!(
        private_authorize(&RequestContext::default())
            .unwrap_err()
            .code,
        ErrorCode::Unauthenticated
    );
    private_authorize(&context(&format!("Bearer {TOKEN}"))).unwrap();
    config.retention = Some(retention::Config {
        execution_node_id: "source-01".into(),
        source_pair_file: root.path().join("source.json"),
    });
    let (_, authorize) = config.lan().unwrap();
    // Change only this synthetic private file after the single shared load.
    let rotated = "p25-rotated-synthetic-token-0123456789abcdef";
    std::fs::write(&config.token_file, rotated).unwrap();
    authorize(&context(&format!("Bearer {TOKEN}"))).unwrap();
    authorize(&context(&format!("bearer {TOKEN}"))).unwrap();
    assert_eq!(
        authorize(&RequestContext::default()).unwrap_err().code,
        ErrorCode::Unauthenticated
    );
    for wrong in [
        format!("Bearer {rotated}"),
        format!("Basic {TOKEN}"),
        format!("Bearer  {TOKEN}"),
        format!("Bearer {TOKEN}x"),
    ] {
        let error = authorize(&context(&wrong)).unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthenticated);
        assert!(!error.to_string().contains(TOKEN));
    }
    let valid = context(&format!("Bearer {TOKEN}"));
    let mut duplicate = valid.headers().clone();
    duplicate.append(
        http::header::AUTHORIZATION,
        valid.header("authorization").unwrap().clone(),
    );
    assert!(authorize(&RequestContext::new(duplicate)).is_err());
    for name in ["x-weft-remote", "x-weft-pair"] {
        let mut forwarded = valid.headers().clone();
        forwarded.insert(name, http::HeaderValue::from_static("synthetic"));
        assert_eq!(
            authorize(&RequestContext::new(forwarded)).unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
    let (_, refreshed) = config.lan().unwrap();
    assert!(refreshed(&valid).is_err());
    refreshed(&context(&format!("Bearer {rotated}"))).unwrap();
}

fn options() -> CallOptions {
    CallOptions::default()
        .with_timeout(WAIT)
        .with_max_message_size(control::MAX_CONTROL_BYTES)
        .with_element_memory_limit(control::MAX_CONTROL_BYTES * 4)
}

fn raw(client: &Client) -> api::RetentionControlClient<weft_core::transport::Transport> {
    let (transport, config) = client.connection().unwrap();
    api::RetentionControlClient::new(transport, config)
}

fn get(request: &RetentionRequest) -> api::GetRequest {
    api::GetRequest {
        key: Some(request.key().try_into().unwrap()).into(),
        space: Some(trove_management::api::PublicationItemSpace {
            app_id: "trove".into(),
            workspace_id: "p25".into(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

struct Fixture {
    root: tempfile::TempDir,
    config: config::Config,
    cert: String,
    e: Harness,
    source: retention_support::Lan,
    request: RetentionRequest,
}

impl Fixture {
    async fn initialize(gated: bool) -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let input = nas_fixture::input(root.path());
        let e = Harness::open(&retention_support::content()).await;
        let mut config = input.config;
        config.workspace_id = "p25".into();
        config.retention = Some(retention::Config {
            execution_node_id: e.host.files().owner().identity().into(),
            source_pair_file: root.path().join("source.json"),
        });
        // The Pair does not exist yet: init must not read it or start a listener.
        let nas = NasHost::initialize(config.clone()).await.unwrap();
        assert!(nas.endpoints().is_none());
        let target_node_id = nas.owner().identity().to_owned();
        nas.close().await.unwrap();
        let mut intent = e.intent("nas-fixed", Processing::Original).await;
        intent.save_node_ids = vec![target_node_id.clone()];
        let placement = e.host.execution_placement().unwrap();
        placement.submit(intent.clone()).await.unwrap();
        placement
            .run(&intent.key, placement_support::start(&intent.key))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        let snapshot = placement.snapshot(&intent.key).await.unwrap();
        assert_eq!(snapshot.release, ReleaseState::Pending);
        let artifact = snapshot.artifact().unwrap().clone();
        let request = RetentionRequest {
            space_epoch: e
                .host
                .files()
                .owner()
                .item_state(artifact.output.space().clone())
                .await
                .unwrap()
                .epoch,
            artifact,
            save_node_ids: intent.save_node_ids,
            target_node_id,
        };
        let source = retention_support::Lan::start(&e.host, gated).await;
        nas_fixture::write(&root.path().join("source-cert.pem"), source.cert.as_bytes());
        nas_fixture::write(
            &root.path().join("source-token"),
            retention_support::TOKEN.as_bytes(),
        );
        nas_fixture::write(
            &root.path().join("source.json"),
            &serde_json::to_vec(&serde_json::json!({
                "workspace_id": "p25", "pairing_id": "execution", "base_url": source.url,
                "trusted_cert_file": root.path().join("source-cert.pem"),
                "token_file": root.path().join("source-token")
            }))
            .unwrap(),
        );
        Self {
            root,
            config,
            cert: input.cert,
            e,
            source,
            request,
        }
    }

    async fn open(&self) -> Arc<NasHost> {
        let nas = NasHost::open(self.config.clone()).await.unwrap();
        retention_support::wait_metadata(&nas.owner(), &self.request).await;
        nas
    }

    async fn client(&self, nas: &NasHost) -> Client {
        self.e
            .host
            .files()
            .owner()
            .item_pair(items::PairRequest {
                scope: Some(items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "p25".into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: "nas-retention".into(),
                base_url: format!("https://{}", nas.endpoints().unwrap().listen),
                trusted_cert_pem: self.cert.clone(),
                bearer_token: TOKEN.into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let client = Client::direct(self.e.host.files().owner())
            .via_pair("trove", "p25", "nas-retention")
            .await
            .unwrap();
        assert!(
            client
                .connection()
                .unwrap()
                .1
                .default_headers()
                .get("authorization")
                .unwrap()
                .is_sensitive()
        );
        client
    }

    fn target(&self, client: &Client) -> RemoteRetentionTarget {
        RemoteRetentionTarget::new(
            client.clone(),
            RetentionScope {
                execution_node_id: self.request.artifact.key.execution_node_id.clone(),
                target_node_id: self.request.target_node_id.clone(),
                space: self.request.artifact.output.space().clone(),
            },
        )
        .unwrap()
    }

    async fn bytes(&self, nas: &NasHost) {
        let output = &self.request.artifact.output;
        let files = nas.owner().files().unwrap();
        assert_eq!(
            std::fs::read(files.ready_path(&output.file.hash).await.unwrap()).unwrap(),
            retention_support::content()
        );
        let state = nas
            .owner()
            .item_file_state(output.space().clone(), output.item_id.clone())
            .await
            .unwrap();
        assert_eq!(state.status, weft_core::items::LocalFileStatus::Ready);
        assert!(!state.selected);
        assert_eq!(state.verified_bytes, output.file.size);
    }

    async fn close(self) {
        self.source.close().await;
        self.e.host.close().await.unwrap();
    }
}

async fn ensure(target: &RemoteRetentionTarget, request: &RetentionRequest) -> RetentionRecord {
    target
        .ensure(
            request.clone(),
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only; fresh isolated TROVE_TEST_DATABASE_URL_FILE required"]
async fn nas_pg_retention_is_opt_in_scoped_durable_and_reopens() {
    let f = Fixture::initialize(false).await;
    let mut absent = f.config.clone();
    absent.retention = None;
    let nas = NasHost::open(absent).await.unwrap();
    let client = f.client(&nas).await;
    assert_eq!(
        raw(&client)
            .get_with_options(get(&f.request), options())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unimplemented
    );
    client.close().await;
    nas.close().await.unwrap();

    let mut same = f.config.clone();
    same.retention.as_mut().unwrap().execution_node_id = f.request.target_node_id.clone();
    assert!(matches!(
        NasHost::open(same).await,
        Err(host_support::Error::Invalid(
            "NAS retention requires a distinct source node"
        ))
    ));
    let mut wrong_pair = f.config.clone();
    let path = f.root.path().join("wrong-workspace.json");
    nas_fixture::write(
        &path,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": "another", "pairing_id": "execution", "base_url": f.source.url,
            "trusted_cert_file": f.root.path().join("source-cert.pem"),
            "token_file": f.root.path().join("source-token")
        }))
        .unwrap(),
    );
    wrong_pair.retention.as_mut().unwrap().source_pair_file = path;
    assert!(matches!(
        NasHost::open(wrong_pair).await,
        Err(host_support::Error::Invalid(_))
    ));

    // Fail after Pair.save, then reopen the same root to prove startup drains it.
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut failed_bind = f.config.clone();
    failed_bind.listen = occupied.local_addr().unwrap();
    assert!(matches!(
        NasHost::open(failed_bind).await,
        Err(host_support::Error::Io {
            operation: "bind TLS listener",
            ..
        })
    ));
    drop(occupied);
    let nas = f.open().await;
    let client = f.client(&nas).await;
    let rpc = raw(&client);
    for value in [
        "".to_owned(),
        "Bearer p25-wrong-synthetic-token-0123456789abcdef".into(),
    ] {
        let mut value = http::HeaderValue::from_str(&value).unwrap();
        value.set_sensitive(true);
        assert_eq!(
            rpc.get_with_options(
                get(&f.request),
                options().with_header(http::header::AUTHORIZATION, value)
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::Unauthenticated
        );
    }
    for name in ["x-weft-remote", "x-weft-pair"] {
        assert_eq!(
            rpc.get_with_options(get(&f.request), options().with_header(name, "synthetic"))
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
    }
    for field in ["workspace", "execution", "target"] {
        let mut wrong = get(&f.request);
        match field {
            "workspace" => wrong.space.as_option_mut().unwrap().workspace_id = "another".into(),
            "execution" => {
                wrong
                    .key
                    .as_option_mut()
                    .unwrap()
                    .placement
                    .as_option_mut()
                    .unwrap()
                    .execution_node_id = "another".into()
            }
            _ => wrong.key.as_option_mut().unwrap().target_node_id = "another".into(),
        }
        assert_eq!(
            rpc.get_with_options(wrong, options())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
    }
    assert!(matches!(
        nas.management().store.retention(&f.request.key()).await,
        Err(trove_management::Error::NotFound)
    ));
    let calls = (f.e.count("resolve"), f.e.count("read"));
    let target = f.target(&client);
    let retained = ensure(&target, &f.request).await;
    retained.current_receipt().unwrap();
    assert_eq!(retained.request, f.request);
    assert_eq!(retained.request.target_node_id, nas.owner().identity());
    assert_eq!(
        nas.management()
            .store
            .retention(&f.request.key())
            .await
            .unwrap(),
        retained
    );
    f.bytes(&nas).await;
    assert_eq!(calls, (f.e.count("resolve"), f.e.count("read")));
    client.close().await;
    nas.close().await.unwrap();
    nas.wait_stopped().await.unwrap();
    let reopened = f.open().await;
    let client = f.client(&reopened).await;
    let target = f.target(&client);
    assert_eq!(target.get(f.request.key()).await.unwrap(), retained);
    let fresh = ensure(&target, &f.request).await;
    assert!(fresh.revision > retained.revision);
    f.bytes(&reopened).await;
    assert_eq!(calls, (f.e.count("resolve"), f.e.count("read")));
    assert_eq!(
        f.e.host
            .execution_placement()
            .unwrap()
            .snapshot(&f.request.artifact.key)
            .await
            .unwrap()
            .release,
        ReleaseState::Pending
    );
    client.close().await;
    reopened.close().await.unwrap();

    // Correct Pair/TLS and even cached bytes cannot impersonate another source.
    let mut wrong_config = f.config.clone();
    let mut wrong = f.request.clone();
    wrong.artifact.key.execution_node_id = "different-source-node".into();
    wrong.artifact.output.publication.target_node = wrong.artifact.key.execution_node_id.clone();
    wrong.artifact.original = wrong.artifact.output.clone();
    wrong.validate().unwrap();
    wrong_config.retention.as_mut().unwrap().execution_node_id =
        wrong.artifact.key.execution_node_id.clone();
    let nas = NasHost::open(wrong_config).await.unwrap();
    let client = f.client(&nas).await;
    let target = RemoteRetentionTarget::new(
        client.clone(),
        RetentionScope {
            execution_node_id: wrong.artifact.key.execution_node_id.clone(),
            target_node_id: wrong.target_node_id.clone(),
            space: wrong.artifact.output.space().clone(),
        },
    )
    .unwrap();
    let error = target
        .ensure(
            wrong.clone(),
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        RetentionFailure::from_error(&error),
        RetentionFailure::Conflict
    );
    let denied = target.get(wrong.key()).await.unwrap();
    assert_eq!(denied.phase, RetentionPhase::Failed);
    assert!(denied.retained.is_none());
    assert_eq!(
        nas.management()
            .store
            .retention(&f.request.key())
            .await
            .unwrap(),
        fresh
    );
    f.bytes(&nas).await;
    client.close().await;
    let error = nas.close().await.unwrap_err();
    assert_eq!(
        RetentionFailure::from_error(&management_failure(&error).cause),
        RetentionFailure::Conflict
    );
    f.close().await;
}

fn management_failure(error: &host_support::Error) -> &trove_management::Failure {
    match error {
        host_support::Error::ManagementClose(failure) => failure,
        host_support::Error::Cleanup { cause, .. } => management_failure(cause),
        _ => panic!("expected retained typed Management close failure"),
    }
}

async fn cancel_or_close(explicit_cancel: bool) {
    let f = Fixture::initialize(true).await;
    let nas = f.open().await;
    let client = f.client(&nas).await;
    let mut events = raw(&client)
        .ensure_with_options(f.request.clone().try_into().unwrap(), options())
        .await
        .unwrap();
    let accepted: Accepted = match events
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message()
        .event
        .unwrap()
    {
        api::event::Event::Accepted(value) => (*value).try_into().unwrap(),
        _ => panic!("expected original Accepted"),
    };
    let management = nas.management();
    let run = management
        .retention_run(&f.request, &accepted.run_id)
        .unwrap();
    let gate = f.source.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    if explicit_cancel {
        let finished = f.target(&client).cancel_and_wait(&accepted).await.unwrap();
        assert_eq!(finished.accepted, accepted);
        let failure = finished.outcome.as_ref().unwrap_err();
        assert_eq!(failure.primary, RetentionFailure::Cancelled);
        assert_eq!(failure.error_id, run.wait().await.unwrap_err().id);
        let streamed: Finished = match events
            .message()
            .await
            .unwrap()
            .unwrap()
            .to_owned_message()
            .event
            .unwrap()
        {
            api::event::Event::Finished(value) => (*value).try_into().unwrap(),
            _ => panic!("expected original Finished"),
        };
        assert_eq!(streamed, finished);
        assert!(events.message().await.unwrap().is_none());
    }
    // The first close observer only signals. Losing it must not lose cleanup.
    let mut closing = Box::pin(nas.close());
    let observed = futures::poll!(closing.as_mut());
    drop(closing);
    let error = match observed {
        std::task::Poll::Ready(result) => result.unwrap_err(),
        std::task::Poll::Pending => tokio::time::timeout(WAIT, nas.wait_stopped())
            .await
            .unwrap()
            .unwrap_err(),
    };
    let failure = run.wait().await.unwrap_err();
    assert_eq!(management_failure(&error).id, failure.id);
    assert_eq!(management.close().await.unwrap_err().id, failure.id);
    assert_eq!(
        management_failure(&nas.close().await.unwrap_err()).id,
        failure.id
    );
    gate.release.cancel();
    drop(events);
    client.close().await;
    let reopened = f.open().await;
    let history = reopened
        .management()
        .store
        .retention(&f.request.key())
        .await
        .unwrap();
    assert!(matches!(
        history.phase,
        RetentionPhase::Cancelled | RetentionPhase::Failed
    ));
    assert!(history.retained.is_none());
    reopened.close().await.unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only; fresh isolated TROVE_TEST_DATABASE_URL_FILE required"]
async fn nas_pg_explicit_cancel_preserves_typed_failure_and_drains() {
    cancel_or_close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only; fresh isolated TROVE_TEST_DATABASE_URL_FILE required"]
async fn nas_pg_close_joins_original_retention_after_close_observer_drop() {
    cancel_or_close(false).await;
}
