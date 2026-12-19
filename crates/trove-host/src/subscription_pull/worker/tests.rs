use super::*;
use std::{os::unix::fs::FileExt, sync::Mutex};
use tokio::net::UnixListener;
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, DiscoveryFrame, DiscoveryStream, MAX_CHUNK_BYTES, PROTOCOL_VERSION, Plugin, PluginStream,
    ReadFrame, Server,
};

const WAIT: Duration = Duration::from_secs(30);

struct Retained {
    target: Target,
    context: Vec<u8>,
}

#[derive(Clone, Default)]
struct Provider {
    pending: Arc<Mutex<Option<Retained>>>,
    blocked: CancellationToken,
    drained: CancellationToken,
}

impl Plugin for Provider {
    fn manifest(&self) -> weft_plugin_sdk::Manifest {
        weft_plugin_sdk::Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        assert!(request.describe_only);
        let mut target = Target {
            id: request.target,
            version: "pinned".into(),
            size: Some(3),
            metadata: vec![0xff, 1],
            ..Default::default()
        };
        if target.id != "plain" {
            target.release_lease_id = call.invocation.lease_id;
            let mut pending = self.pending.lock().unwrap();
            assert!(pending.is_none(), "previous description still retained");
            *pending = Some(Retained {
                target: target.clone(),
                context: request.context,
            });
        }
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            entry: Some(target).into(),
            sequence: 1,
            r#final: true,
            ..Default::default()
        })])))
    }

    async fn release(&self, call: Call, request: ReleaseRequest) -> Result<(), ConnectError> {
        let Retained { target, context } = self.pending.lock().unwrap().take().expect("live lease");
        assert_eq!(request.target.as_option(), Some(&target));
        assert_eq!(request.context, context);
        assert_eq!(call.invocation.request_id, "pull");
        assert_eq!(call.invocation.attempt, 1);
        assert_ne!(call.invocation.lease_id, target.release_lease_id);
        if target.id == "refuse" {
            return Err(ConnectError::unavailable("release failed"));
        }
        Ok(())
    }

    async fn read(&self, call: Call, r: ReadRequest) -> Result<PluginStream, ConnectError> {
        if r.target.release_lease_id != 0 {
            let Retained { target, context } =
                self.pending.lock().unwrap().take().expect("live lease");
            assert_eq!(r.target.as_option(), Some(&target));
            assert_eq!(r.context, context);
        } else {
            assert!(!self.drained.is_cancelled());
        }
        if r.offset != 0
            || r.length != r.target.size
            || r.target.version != "pinned"
            || r.context != b"context"
        {
            return Err(ConnectError::failed_precondition(
                "expected a full pinned read",
            ));
        }
        let blocked = self.blocked.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let mut offset = 0;
            let mut sequence = 1;
            let size = if r.target.id == "truncated" { 2 } else { r.length.unwrap_or(3) };
            while offset < size {
                let len = (size - offset).min(MAX_CHUNK_BYTES as u64);
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence,
                    offset,
                    data: vec![(sequence % 251) as u8; len as usize],
                    ..Default::default()
                };
                offset += len;
                sequence += 1;
            }
            if r.target.id == "cancel" {
                blocked.cancel();
                std::future::pending::<()>().await;
            }
            if r.target.id != "missing-completion" {
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence,
                    offset,
                    complete: true,
                    ..Default::default()
                };
            }
            if r.target.id == "late-error" {
                Err(ConnectError::deadline_exceeded("provider deadline"))?;
            }
        }))
    }

    async fn finish_call(&self, _: Call) -> Result<(), ConnectError> {
        self.drained.cancel();
        Ok(())
    }
}

async fn start(
    root: &Path,
    provider: Provider,
) -> (
    Host,
    PluginHandle,
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let socket = root.join("provider.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let server = Server::new(provider).unwrap();
    let task = tokio::spawn(server.serve(listener, stop.clone()));
    let host = Host::new();
    let plugin = host
        .register(Registration {
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            endpoint: Endpoint::DevelopmentSocket(socket),
            startup_timeout: WAIT,
            shutdown_timeout: WAIT,
        })
        .await
        .unwrap();
    (host, plugin, stop, task)
}

async fn stage(id: &str, size: Option<u64>, limit: u64) -> Result<u64, FileError> {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let provider = Provider::default();
    let (host, plugin, stop, task) = start(root.path(), provider.clone()).await;
    let attempt = Attempt::new("pull", 1).unwrap();
    let target = Target {
        id: id.into(),
        version: "pinned".into(),
        size,
        ..Default::default()
    };
    let expected = source(&target);
    let read = Description {
        plugin: &plugin,
        attempt: &attempt,
        context: b"context",
        target,
    }
    .stage(&expected, limit, scratch.path(), async |_| Ok(false));
    let cancel = async {
        if id == "cancel" {
            provider.blocked.cancelled().await;
            attempt.cancel();
        }
    };
    let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(read, cancel) })
        .await
        .unwrap();
    assert!(provider.drained.is_cancelled());
    let result = result.map(|staged| {
        let (_, file) = staged.expect("file staged");
        let len = file.as_file().metadata().unwrap().len();
        for offset in [0, 64 << 20, 256 << 20, len.saturating_sub(1)] {
            if offset < len {
                let mut byte = [0];
                file.as_file().read_exact_at(&mut byte, offset).unwrap();
                assert_eq!(byte[0], ((offset / MAX_CHUNK_BYTES as u64 + 1) % 251) as u8);
            }
        }
        len
    });
    assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
    let closed = host.close().await;
    if matches!(id, "missing-completion" | "truncated") {
        assert!(closed.unwrap_err().is_protocol());
    } else {
        closed.unwrap();
    }
    stop.cancel();
    task.await.unwrap().unwrap();
    result
}

#[tokio::test]
async fn single_pinned_read_crosses_64_and_256_mib() {
    let len = 256 * 1024 * 1024 + 17;
    assert_eq!(stage("large", Some(len), len).await.unwrap(), len);
}

#[tokio::test]
async fn empty_and_unknown_length_reads_require_completion_and_enforce_limit() {
    assert_eq!(stage("empty", Some(0), 0).await.unwrap(), 0);
    assert_eq!(stage("unknown", None, 3).await.unwrap(), 3);
    assert!(matches!(
        stage("unknown", None, 2).await,
        Err(FileError::Target(ErrorCode::OutOfRange))
    ));
}

#[tokio::test]
async fn cancellation_and_invalid_eof_abort_the_job_but_provider_deadline_is_target_scoped() {
    for (id, expected) in [
        ("cancel", ErrorCode::Canceled),
        ("missing-completion", ErrorCode::DataLoss),
        ("truncated", ErrorCode::DataLoss),
    ] {
        let Err(FileError::Job(error)) = stage(id, Some(3), 3).await else {
            panic!("expected job failure for {id}");
        };
        assert_eq!(error.code, expected);
    }
    assert!(matches!(
        stage("late-error", Some(3), 3).await,
        Err(FileError::Target(ErrorCode::DeadlineExceeded))
    ));
}

#[tokio::test]
async fn skipped_descriptions_release_the_exact_lease_before_advancing() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let provider = Provider::default();
    let (host, plugin, stop, task) = start(root.path(), provider.clone()).await;
    let attempt = Attempt::new("pull", 1).unwrap();
    let describe = async |id: &str| {
        Description::fetch(&plugin, &attempt, b"context", id)
            .await
            .unwrap()
    };
    let released = || assert!(provider.pending.lock().unwrap().is_none());
    let expected = describe("file").await.into_root().await.unwrap();
    released();
    for _ in 0..33 {
        let result = describe("file")
            .await
            .stage(&expected, 2, root.path(), async |_| unreachable!())
            .await;
        assert!(matches!(
            result,
            Err(FileError::Target(ErrorCode::OutOfRange))
        ));
        released();
    }
    let mut changed = expected.clone();
    changed.version = "stale".into();
    let result = describe("file")
        .await
        .stage(&changed, 3, root.path(), async |_| unreachable!())
        .await;
    assert!(matches!(result, Err(FileError::Target(ErrorCode::Aborted))));
    released();

    for id in ["file", "plain", "refuse"] {
        let description = describe(id).await;
        let target = source(&description.target);
        let result = description
            .stage(&target, 3, root.path(), async |update| {
                assert!(matches!(update, PullUpdate::Resolved(ref pinned) if pinned.id == id));
                Ok(true)
            })
            .await;
        if id == "refuse" {
            assert!(matches!(result, Err(FileError::Job(e)) if e.code == ErrorCode::Internal));
        } else {
            assert!(matches!(result, Ok(None)));
        }
        released();
    }
    let result = describe("file")
        .await
        .stage(&expected, 3, root.path(), async |_| {
            Err(ConnectError::aborted("record rejected"))
        })
        .await;
    assert!(matches!(result, Err(FileError::Job(e)) if e.code == ErrorCode::Aborted));
    released();
    let refused = describe("refuse").await;
    let target = source(&refused.target);
    let result = refused
        .stage(&target, 2, root.path(), async |_| unreachable!())
        .await;
    assert!(matches!(result, Err(FileError::Job(e)) if e.code == ErrorCode::Internal));
    released();
    assert!(describe("refuse").await.into_root().await.is_err());
    released();
    let missing = root.path().join("missing");
    let result = describe("file")
        .await
        .stage(&expected, 3, &missing, async |_| Ok(false))
        .await;
    assert!(matches!(result, Err(FileError::Job(e)) if e.code == ErrorCode::Internal));
    released();
    let (_, staged) = describe("file")
        .await
        .stage(&expected, 3, root.path(), async |_| Ok(false))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(std::fs::read(staged.path()).unwrap(), [1, 1, 1]);
    released();
    host.close().await.unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[test]
fn pull_retry_after_is_job_scoped_bounded_and_redacted() {
    for mut rpc in [
        ConnectError::unavailable("private provider message"),
        ConnectError::deadline_exceeded("private provider message"),
    ] {
        let retry = PullRetry::default();
        assert!(retry.failure(rpc.code, Some(9)).is_none());
        rpc.response_headers_mut()
            .append("retry-after", "60".parse().unwrap());
        rpc.trailers_mut()
            .append("retry-after", "999999".parse().unwrap());
        rpc.trailers_mut()
            .append("x-private", "private".parse().unwrap());
        retry.failed(&rpc);
        let code = rpc.code;
        let FileError::Job(redacted) = FileError::provider(rpc.into()) else {
            panic!("provider wait cannot consume a file retry");
        };
        assert!(retry.admit().is_err());
        assert_eq!(redacted.code, code);
        let update = retry.failure(redacted.code, Some(9)).unwrap();
        let wire = encode(&update).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&wire).unwrap(),
            serde_json::json!({"RetryAfter":{
                "wait_ms":86_400_000, "code":code.grpc_code(), "credential_revision":null
            }})
        );
        assert!(matches!(
            decode::<PullUpdate>(&wire).unwrap(),
            PullUpdate::RetryAfter {
                wait_ms: 86_400_000,
                ..
            }
        ));
    }
    let mut ordinary = ConnectError::unavailable("retry-after: 3600");
    ordinary
        .trailers_mut()
        .insert("retry-after", "0".parse().unwrap());
    let retry = PullRetry::default();
    retry.failed(&ordinary);
    assert!(retry.failure(ordinary.code, None).is_none());
    let mut transport = ConnectError::unavailable_from_transport(
        "unconfirmed transfer",
        std::io::Error::from(std::io::ErrorKind::ConnectionReset),
    );
    transport
        .trailers_mut()
        .insert("retry-after", "90".parse().unwrap());
    retry.failed(&transport);
    assert!(retry.failure(transport.code, None).is_none());
    assert!(matches!(
        FileError::provider(ordinary.into()),
        FileError::Target(ErrorCode::Unavailable)
    ));
}

#[tokio::test]
async fn active_staged_hashes_enforce_live_staging_scope_and_ticket_non_revival() {
    use connectrpc::client::ClientTransport;
    use http::{Method, Request, StatusCode, Uri};
    use http_body_util::{BodyExt, Empty};
    use weft_core::{
        client::Client,
        files::{FileClient, FileError as CasFileError, FileRemote, FileStore},
        lan::{self, LanConfig, serve_lan_service},
    };

    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let stage = FileStore::open(dir.path().join("stage-cas")).unwrap();
    let staged_path = dir.path().join("staged.bin");
    let other_path = dir.path().join("unadmitted.bin");
    let staged_bytes = b"delegated-staged-payload-bytes".to_vec();
    std::fs::write(&staged_path, &staged_bytes).unwrap();
    std::fs::write(&other_path, b"unadmitted-scratch-blob").unwrap();
    let staged_manifest = stage.import_file(&staged_path).unwrap();
    let other_manifest = stage.import_file(&other_path).unwrap();

    let registry = Arc::new(ActiveStagedHashes::default());
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert_pem = cert.pem();
    let token = "staged-pull-authorizer-token-0123456789abcdef";
    let lan = LanConfig::from_pem(
        cert_pem.as_bytes(),
        signing_key.serialize_pem().as_bytes(),
        token,
    )
    .unwrap()
    .with_files(registry.lan_file_access(stage.clone()));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("https://{}", listener.local_addr().unwrap());
    let stop = weft_core::CancellationToken::new();
    let server = tokio::spawn(serve_lan_service(
        listener,
        weft_core::rpc::configured_service(connectrpc::Router::new()),
        stop.clone(),
        lan,
    ));

    let client = Client::peer(&base_url, &cert_pem, token).unwrap();
    let (transport, cfg) = client.connection().unwrap();
    let files = FileClient::new(transport, cfg);
    let http = lan::http_client(&cert_pem).unwrap();

    let fetch = |method: Method, path: String| {
        let http = http.clone();
        let base_url = base_url.clone();
        async move {
            let uri: Uri = format!("{base_url}{path}").parse().unwrap();
            let req = Request::builder()
                .method(method)
                .uri(uri)
                .body(
                    Empty::<bytes::Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .unwrap();
            let resp = http.send(req).await.unwrap();
            let status = resp.status();
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            (status, body)
        }
    };

    // 1. Before admission: BOTH staged_manifest and other_manifest fail closed.
    assert!(matches!(
        files.manifest(&staged_manifest.hash).await,
        Err(CasFileError::Remote(e)) if e.code == ErrorCode::PermissionDenied
    ));
    assert!(matches!(
        files.open_read(&staged_manifest.hash, 60).await,
        Err(CasFileError::Remote(e)) if e.code == ErrorCode::PermissionDenied
    ));
    assert!(matches!(
        files.manifest(&other_manifest.hash).await,
        Err(CasFileError::Remote(e)) if e.code == ErrorCode::PermissionDenied
    ));

    // 2. While guard1 admits staged_manifest: staged_manifest succeeds; other_manifest remains denied.
    let guard1 = registry.admit(staged_manifest.hash.clone());
    assert_eq!(
        files.manifest(&staged_manifest.hash).await.unwrap(),
        staged_manifest
    );
    let ticket_used = files.open_read(&staged_manifest.hash, 60).await.unwrap();
    let ticket_unused = files.open_read(&staged_manifest.hash, 60).await.unwrap();
    let (status, body) = fetch(Method::GET, ticket_used.path.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), staged_bytes.as_slice());
    let (status, _) = fetch(Method::HEAD, ticket_used.path.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(matches!(
        files.manifest(&other_manifest.hash).await,
        Err(CasFileError::Remote(e)) if e.code == ErrorCode::PermissionDenied
    ));

    // 3. Dropping guard1 immediately revokes FileService AND old FileHttp tickets.
    drop(guard1);
    assert!(matches!(
        files.manifest(&staged_manifest.hash).await,
        Err(CasFileError::Remote(e)) if e.code == ErrorCode::PermissionDenied
    ));
    assert!(matches!(
        files.open_read(&staged_manifest.hash, 60).await,
        Err(CasFileError::Remote(e)) if e.code == ErrorCode::PermissionDenied
    ));
    assert_eq!(
        fetch(Method::GET, ticket_used.path.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fetch(Method::HEAD, ticket_used.path.clone()).await.0,
        StatusCode::FORBIDDEN
    );

    // 4. Re-admitting the same hash in a later attempt must NOT revive the unused old ticket.
    let guard2 = registry.admit(staged_manifest.hash.clone());
    assert_eq!(
        fetch(Method::GET, ticket_unused.path.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fetch(Method::HEAD, ticket_unused.path.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    let fresh_ticket = files.open_read(&staged_manifest.hash, 60).await.unwrap();
    let (status, body) = fetch(Method::GET, fresh_ticket.path.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), staged_bytes.as_slice());
    drop(guard2);

    client.close().await;
    stop.cancel();
    server.await.unwrap().unwrap();
}
