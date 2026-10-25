#![cfg(unix)]

#[allow(dead_code)]
mod support;

use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
use futures::FutureExt;
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::Harness;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixStream},
};
use trove_browser_contract::{
    MAX_URL_BYTES,
    metadata::{
        ACTION, MAX_METADATA_BYTES, MAX_TITLE_CHARS, PageMetadata, PageMetadataRequest, TitleSource,
    },
};
use trove_management::{
    Error, Failure, api,
    query::{PageMetadataQuery, PageMetadataReceipt},
    rpc,
};
use uuid::Uuid;
use weft_core::routes::{RouteClient, RouteEndpoint, RouteError, RouteLease};
use weft_plugin_host::{Endpoint, Executable, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, CancellationToken, DiscoverRequest, DiscoverResponse,
    Invocation, Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, ResolveRequest,
    ResolveResponse, Server, Target,
};

const PROVIDER: &str = "management-fixture";
const ARTIFACT: &str = "v1";
const DEADLINE: Duration = Duration::from_secs(10);
const UNUSED_URL: &str = "http://127.0.0.1:1/page";

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(DEADLINE, future)
        .await
        .expect("page metadata contract deadline")
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Observation {
    invocation: Invocation,
    route: RouteLease,
    action: String,
    request: PageMetadataRequest,
    context: serde_json::Value,
}

struct HeldCall {
    invocation: Invocation,
    socket: Arc<tokio::sync::Mutex<UnixStream>>,
}

#[derive(Default)]
struct MetadataFixture {
    calls: Mutex<BTreeMap<u64, HeldCall>>,
    without_action: bool,
}

impl Plugin for MetadataFixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: if self.without_action {
                "metadata-no-action"
            } else {
                PROVIDER
            }
            .into(),
            artifact: ARTIFACT.into(),
            capabilities: vec![
                if self.without_action {
                    "resolve"
                } else {
                    "action"
                }
                .into(),
            ],
            ..Default::default()
        }
    }

    async fn discover(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        panic!("page metadata must not Discover")
    }

    async fn resolve(&self, _: Call, _: ResolveRequest) -> Result<ResolveResponse, ConnectError> {
        panic!("page metadata must not Resolve")
    }

    async fn read(&self, _: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        panic!("page metadata must not Read or ingest a file")
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        assert!(!self.without_action);
        assert_eq!(request.action, ACTION);
        assert_eq!(request.invocation.as_option(), Some(&call.invocation));
        let payload = PageMetadataRequest::parse(&request.payload).unwrap();
        let context: serde_json::Value = serde_json::from_slice(&request.context).unwrap();
        let route: RouteLease = serde_json::from_value(context["route"].clone()).unwrap();
        route.validate().unwrap();
        assert_eq!(route.plugin_id, PROVIDER);
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        assert_eq!(context, serde_json::json!({"route": route}));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.payload).unwrap(),
            serde_json::json!({"url": payload.url})
        );
        let observation = serde_json::to_vec(&Observation {
            invocation: call.invocation.clone(),
            route: route.clone(),
            action: request.action,
            request: payload.clone(),
            context,
        })
        .unwrap();
        let socket = Arc::new(tokio::sync::Mutex::new(
            UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
                .await
                .unwrap(),
        ));
        assert!(
            self.calls
                .lock()
                .unwrap()
                .insert(
                    call.invocation.lease_id,
                    HeldCall {
                        invocation: call.invocation.clone(),
                        socket: socket.clone(),
                    },
                )
                .is_none()
        );
        let response = {
            let mut socket = socket.lock().await;
            socket.write_u32(observation.len() as u32).await.unwrap();
            socket.write_all(&observation).await.unwrap();
            match socket.read_u8().await.unwrap() {
                b'h' => None,
                b'p' => {
                    let length = socket.read_u32().await.unwrap() as usize;
                    assert!(length <= MAX_METADATA_BYTES + 1);
                    let mut bytes = vec![0; length];
                    socket.read_exact(&mut bytes).await.unwrap();
                    Some(bytes)
                }
                _ => panic!("unexpected metadata fixture command"),
            }
        };
        let bytes = match response {
            Some(bytes) => bytes,
            None => fetch_fixture_page(&call, route, &payload.url).await?,
        };
        Ok(ActionResponse {
            invocation: Some(call.invocation).into(),
            payload: bytes,
            ..Default::default()
        })
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let held = self.calls.lock().unwrap().remove(&call.invocation.lease_id);
        let held = held.expect("finish_call belongs to the original Action");
        assert_eq!(held.invocation, call.invocation);
        assert!(call.cancelled.is_cancelled());
        // Only the SDK's owned cleanup writes this marker, after Action drops.
        let mut socket = held.socket.lock().await;
        socket.write_all(b"c").await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), b'd');
        socket.shutdown().await.unwrap();
        Ok(())
    }
}

fn serve(fixture: MetadataFixture) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

#[test]
#[ignore = "SDK fixture subprocess entrypoint, not a standalone acceptance test"]
fn fixture_plugin() {
    serve(MetadataFixture::default());
}

#[test]
#[ignore = "SDK fixture subprocess entrypoint, not a standalone acceptance test"]
fn fixture_without_action() {
    serve(MetadataFixture {
        without_action: true,
        ..Default::default()
    });
}

fn forbidden() -> ConnectError {
    ConnectError::permission_denied("metadata HTTP request returned 403")
        .with_detail(ErrorDetail {
            type_url: "trove.metadata.fixture.HttpStatus".into(),
            value: Some("CJMD".into()), // Protobuf field 1: HTTP status 403.
            debug: Some(serde_json::json!({
                "status": 403, "kind": "upstream_denied", "retryable": false,
                "diagnostic": {"message": "完整的合成诊断", "padding": "d".repeat(2048)}
            })),
        })
        .with_detail(ErrorDetail::from_message(
            "weft.plugin.v1.Target",
            &Target {
                id: "http-403".into(),
                display_name: "Synthetic upstream refusal".into(),
                metadata: br#"{"status":403,"preserve":"all fields"}"#.to_vec(),
                ..Default::default()
            },
        ))
}

async fn fetch_fixture_page(
    call: &Call,
    route: RouteLease,
    url: &str,
) -> Result<Vec<u8>, ConnectError> {
    let client = RouteClient::new(route, call.cancelled.clone()).unwrap();
    let response = client
        .request(reqwest::Method::GET, url.parse().unwrap())
        .unwrap()
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let actual_url = response.url().to_string();
    let body = response.bytes(MAX_METADATA_BYTES).await.unwrap();
    if status == 403 {
        return Err(forbidden());
    }
    assert_eq!(status, 200);
    let html = String::from_utf8(body).unwrap();
    // A deliberately tiny fixture decoder, not the production HTML parser.
    // Its title is taken from the actual loopback body, never from the query.
    let (title, title_source) = match html.split_once("<meta property=\"og:title\" content=\"") {
        Some((_, rest)) => (rest.split_once('"').unwrap().0, TitleSource::OpenGraph),
        None => (
            html.split_once("<title>")
                .unwrap()
                .1
                .split_once("</title>")
                .unwrap()
                .0,
            TitleSource::Document,
        ),
    };
    PageMetadata {
        url: actual_url,
        title: title.into(),
        title_source,
        source_key: (title_source == TitleSource::OpenGraph).then(|| "fixture:article".into()),
    }
    .encode()
    .map_err(|_| ConnectError::invalid_argument("invalid fixture metadata"))
}

struct Http {
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Http {
    async fn open(status: u16, body: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/page", listener.local_addr().unwrap());
        let body = body.as_bytes().to_vec();
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let (mut socket, _) = bounded(listener.accept()).await.unwrap();
            let mut head = Vec::new();
            bounded(async {
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(socket.read_u8().await.unwrap());
                    assert!(head.len() <= 8192);
                }
            })
            .await;
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            assert!(head.starts_with("get /page http/1.1\r\n"));
            for forbidden in ["authorization:", "cookie:", "transfer-encoding:"] {
                assert!(!head.contains(forbidden), "metadata is account-free");
            }
            let header = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(&body).await.unwrap();
            socket.shutdown().await.unwrap();
            drop(socket);
            tokio::select! {
                _ = stopped.cancelled() => {},
                extra = listener.accept() => panic!("unexpected HTTP retry: {extra:?}"),
            }
        });
        Self { url, stop, task }
    }

    async fn close(self) {
        self.stop.cancel();
        bounded(self.task).await.unwrap();
    }
}

fn input(url: &str) -> PageMetadataQuery {
    PageMetadataQuery {
        command_id: Uuid::new_v4(),
        provider_id: PROVIDER.into(),
        expected_artifact: ARTIFACT.into(),
        url: url.into(),
        route: api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        },
    }
}

fn wire(input: &PageMetadataQuery) -> api::PageMetadataQuery {
    api::PageMetadataQuery {
        command_id: input.command_id.to_string(),
        provider_id: input.provider_id.clone(),
        expected_artifact: input.expected_artifact.clone(),
        url: input.url.clone(),
        route: Some(input.route.clone()).into(),
        ..Default::default()
    }
}

fn query(
    h: &Harness,
    input: PageMetadataQuery,
) -> tokio::task::JoinHandle<Result<PageMetadataReceipt, Failure>> {
    let management = h.management.clone();
    tokio::spawn(async move { management.query_page_metadata(input).await })
}

struct Gate {
    socket: UnixStream,
    route: RouteLease,
    revoked: CancellationToken,
}

impl Gate {
    async fn accept(h: &Harness, input: &PageMetadataQuery, node: &str) -> Self {
        bounded(async {
            let (mut socket, _) = h.events.accept().await.unwrap();
            let length = socket.read_u32().await.unwrap() as usize;
            assert!((1..=32 * 1024).contains(&length));
            let mut bytes = vec![0; length];
            socket.read_exact(&mut bytes).await.unwrap();
            let observed: Observation = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(observed.action, ACTION);
            assert_eq!(observed.request.url, input.url);
            assert_eq!(observed.invocation.request_id, input.command_id.to_string());
            assert_eq!(observed.invocation.attempt, 1);
            assert_ne!(observed.invocation.lease_id, 0);
            assert_eq!(
                observed.invocation.instance_id,
                h.management.plugins().await.plugins[0].instance_id
            );
            observed.route.validate().unwrap();
            assert_eq!(observed.route.plugin_id, input.provider_id);
            assert_eq!(observed.route.request_id, observed.invocation.request_id);
            assert_eq!(observed.route.attempt, observed.invocation.attempt);
            assert_eq!(observed.route.node_id, node);
            assert_eq!(
                observed.route.engine_generation,
                h.routes.status().borrow().generation
            );
            assert_eq!(
                observed.context,
                serde_json::json!({"route": observed.route})
            );
            assert_eq!(observed.route.endpoint, RouteEndpoint::Direct);
            assert_eq!(observed.route.node_revision, "direct-v1");
            let revoked = h
                .routes
                .watch_lease(observed.route.lease_id.clone())
                .await
                .unwrap();
            assert!(!revoked.is_cancelled());
            Self {
                socket,
                route: observed.route,
                revoked,
            }
        })
        .await
    }

    async fn http(&mut self) {
        bounded(self.socket.write_all(b"h")).await.unwrap();
    }

    async fn reply(&mut self, bytes: &[u8]) {
        bounded(async {
            self.socket.write_all(b"p").await.unwrap();
            self.socket.write_u32(bytes.len() as u32).await.unwrap();
            self.socket.write_all(bytes).await.unwrap();
        })
        .await;
    }

    async fn cleanup_started(&mut self) {
        assert_eq!(bounded(self.socket.read_u8()).await.unwrap(), b'c');
    }

    async fn retained(&self, h: &Harness) {
        // Two actor commands cross a cancellation sweep; a stale status alone
        // cannot prove that the caller kept the original permit alive.
        for _ in 0..2 {
            let token = bounded(h.routes.watch_lease(self.route.lease_id.clone()))
                .await
                .unwrap();
            assert!(!token.is_cancelled());
        }
        support::route_counts(h, 1, 0).await;
        assert!(!self.revoked.is_cancelled());
    }

    async fn drain(&mut self) {
        bounded(async {
            self.socket.write_all(b"d").await.unwrap();
            let mut end = [0];
            assert_eq!(self.socket.read(&mut end).await.unwrap(), 0);
        })
        .await;
    }

    async fn released(&self, h: &Harness) {
        support::route_counts(h, 0, 0).await;
        assert!(self.revoked.is_cancelled());
        assert!(matches!(
            bounded(h.routes.watch_lease(self.route.lease_id.clone())).await,
            Err(RouteError::Unavailable)
        ));
        assert!(
            h.events.accept().now_or_never().is_none(),
            "no second SDK call"
        );
    }
}

async fn pending<T>(task: &mut tokio::task::JoinHandle<T>) {
    // The socket supplies ordering; this window detects premature completion.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), task)
            .await
            .is_err()
    );
}

async fn changes(h: &Harness) -> serde_json::Value {
    serde_json::to_value(
        h.management
            .store
            .changes(api::ChangesRequest {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap(),
    )
    .unwrap()
}

async fn unchanged(h: &Harness, before: &serde_json::Value) {
    assert_eq!(&changes(h).await, before);
    for kind in ["account", "source", "subscription", "association"] {
        let page = h
            .management
            .store
            .list(api::Page {
                kind: kind.into(),
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(page.records.is_empty(), "metadata wrote {kind}");
    }
    assert!(
        h.ingest
            .jobs()
            .list("trove", "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        h.management
            .jobs(api::JobPage {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
}

async fn receipt(
    h: &Harness,
    input: &PageMetadataQuery,
    route: &RouteLease,
    actual: &PageMetadataReceipt,
    metadata: &PageMetadata,
) {
    assert_eq!(actual.command_id, input.command_id);
    assert_eq!(actual.provider_id, input.provider_id);
    assert_eq!(actual.artifact, input.expected_artifact);
    assert_eq!(actual.node_id, h.platform.identity().await.unwrap());
    assert_eq!(actual.route_node_id, route.node_id);
    assert_ne!(actual.node_id, actual.route_node_id);
    assert_eq!(&actual.metadata, metadata);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_titles_and_connect_receipts_need_no_account_ready_or_job() {
    for (html, title, title_source, source_key) in [
        (
            "<title>Fallback</title><meta property=\"og:title\" content=\"实际 HTTP 标题\">",
            "实际 HTTP 标题",
            TitleSource::OpenGraph,
            Some("fixture:article".into()),
        ),
        (
            "<title>Document over loopback</title>",
            "Document over loopback",
            TitleSource::Document,
            None,
        ),
    ] {
        let h = Harness::open().await;
        let before = changes(&h).await;
        unchanged(&h, &before).await;
        // The read-only Action must still work after weft-ingest closes admission.
        h.ingest.close().await.unwrap();
        let http = Http::open(200, html).await;
        let input = input(&http.url);
        let mut task = query(&h, input.clone());
        let mut gate = Gate::accept(&h, &input, "direct").await;
        gate.http().await;
        gate.cleanup_started().await;
        gate.retained(&h).await;
        pending(&mut task).await;
        gate.drain().await;
        let actual = bounded(task).await.unwrap().unwrap();
        let expected = PageMetadata {
            url: http.url.clone(),
            title: title.into(),
            title_source,
            source_key,
        };
        receipt(&h, &input, &gate.route, &actual, &expected).await;
        let client = rpc::connect(&h.socket).await.unwrap();
        let projected = bounded(client.query_page_metadata(wire(&input)))
            .await
            .unwrap()
            .into_owned();
        assert_eq!(projected.command_id, input.command_id.to_string());
        assert_eq!(projected.provider_id, input.provider_id);
        assert_eq!(projected.artifact, input.expected_artifact);
        assert_eq!(projected.node_id, actual.node_id);
        assert_eq!(projected.route_node_id, gate.route.node_id);
        let metadata = projected.metadata.as_option().unwrap();
        assert_eq!(metadata.url, expected.url);
        assert_eq!(metadata.title, expected.title);
        assert_eq!(
            metadata.title_source,
            if title_source == TitleSource::OpenGraph {
                "open_graph"
            } else {
                "document"
            }
        );
        assert_eq!(metadata.source_key, expected.source_key);
        gate.released(&h).await;
        unchanged(&h, &before).await;
        http.close().await;
        assert_eq!(h.finish().await, None);
    }
}

fn assert_forbidden(error: &ConnectError) {
    assert_eq!(error.code, ErrorCode::PermissionDenied);
    assert_eq!(
        serde_json::to_value(error).unwrap(),
        serde_json::to_value(forbidden()).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_403_keeps_original_typed_message_and_complete_details_on_both_rpcs() {
    let h = Harness::open().await;
    let before = changes(&h).await;
    let http = Http::open(403, "<title>Access denied</title>").await;
    let input = input(&http.url);
    let mut task = query(&h, input.clone());
    let mut gate = Gate::accept(&h, &input, "direct").await;
    gate.http().await;
    gate.cleanup_started().await;
    gate.retained(&h).await;
    pending(&mut task).await;
    gate.drain().await;
    let failure = bounded(task).await.unwrap().unwrap_err();
    match &failure.cause {
        Error::Plugin(weft_plugin_host::Error::Rpc(error)) => assert_forbidden(error),
        other => panic!("original typed provider failure was replaced: {other:?}"),
    }
    let client = rpc::connect(&h.socket).await.unwrap();
    assert_forbidden(
        &bounded(client.query_page_metadata(wire(&input)))
            .await
            .unwrap_err(),
    );
    assert_forbidden(
        &bounded(client.cancel_page_metadata_query(api::PageMetadataQueryId {
            command_id: input.command_id.to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err(),
    );
    assert_eq!(
        bounded(h.management.cancel_page_metadata_query(input.command_id))
            .await
            .unwrap_err()
            .id,
        failure.id
    );
    gate.released(&h).await;
    unchanged(&h, &before).await;
    http.close().await;
    assert_eq!(h.finish().await, Some(failure.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_observer_reattaches_one_owned_http_action_and_rejects_changed_input() {
    let h = Harness::open().await;
    let before = changes(&h).await;
    let http = Http::open(200, "<title>Original owned Action</title>").await;
    let input = input(&http.url);
    let mut observer = Box::pin(h.management.query_page_metadata(input.clone()));
    let mut gate = bounded(async {
        tokio::select! {
            result = &mut observer => panic!("query completed before SDK gate: {result:?}"),
            gate = Gate::accept(&h, &input, "direct") => gate,
        }
    })
    .await;
    drop(observer);
    let mut changed = input.clone();
    changed.url.push_str("?different");
    assert!(matches!(
        bounded(h.management.query_page_metadata(changed))
            .await
            .unwrap_err()
            .cause,
        Error::Conflict
    ));
    let mut reattached = query(&h, input.clone());
    gate.retained(&h).await;
    gate.http().await;
    gate.cleanup_started().await;
    pending(&mut reattached).await;
    gate.retained(&h).await;
    gate.drain().await;
    let actual = bounded(reattached).await.unwrap().unwrap();
    receipt(
        &h,
        &input,
        &gate.route,
        &actual,
        &PageMetadata {
            url: http.url.clone(),
            title: "Original owned Action".into(),
            title_source: TitleSource::Document,
            source_key: None,
        },
    )
    .await;
    assert_eq!(
        bounded(h.management.query_page_metadata(input))
            .await
            .unwrap(),
        actual
    );
    gate.released(&h).await;
    unchanged(&h, &before).await;
    http.close().await;
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_rpc_and_close_hold_original_route_until_sdk_finish_call_drains() {
    let h = Harness::open().await;
    let before = changes(&h).await;
    let input = input(UNUSED_URL);
    let mut task = query(&h, input.clone());
    let mut gate = Gate::accept(&h, &input, "direct").await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let command_id = input.command_id;
    let mut cancel = tokio::spawn(async move {
        client
            .cancel_page_metadata_query(api::PageMetadataQueryId {
                command_id: command_id.to_string(),
                ..Default::default()
            })
            .await
            .map(|r| r.into_owned())
    });
    // Action is never released: only real SDK cancellation can enter cleanup.
    gate.cleanup_started().await;
    let management = h.management.clone();
    let mut close = tokio::spawn(async move { management.close().await });
    pending(&mut cancel).await;
    pending(&mut close).await;
    pending(&mut task).await;
    gate.retained(&h).await;
    gate.drain().await;
    let failure = bounded(task).await.unwrap().unwrap_err();
    assert_eq!(failure.connect_error().code, ErrorCode::Canceled);
    assert_eq!(
        bounded(cancel).await.unwrap().unwrap_err().code,
        ErrorCode::Canceled
    );
    assert_eq!(bounded(close).await.unwrap().unwrap_err().id, failure.id);
    assert_eq!(
        bounded(h.management.cancel_page_metadata_query(command_id))
            .await
            .unwrap_err()
            .id,
        failure.id
    );
    gate.released(&h).await;
    unchanged(&h, &before).await;
    assert_eq!(h.finish().await, Some(failure.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_and_route_revocation_each_cancel_action_and_wait_for_original_sdk_drain() {
    for revoke in [false, true] {
        let h = Harness::open().await;
        let before = changes(&h).await;
        let input = input(UNUSED_URL);
        let mut task = query(&h, input.clone());
        let mut gate = Gate::accept(&h, &input, "direct").await;
        let management = h.management.clone();
        let routes = h.routes.clone();
        let mut stopping = tokio::spawn(async move {
            if revoke {
                routes.set_enabled("direct".into(), false).await.unwrap();
                None
            } else {
                Some(management.close().await.unwrap_err().id)
            }
        });
        gate.cleanup_started().await;
        pending(&mut task).await;
        if revoke {
            assert!(gate.revoked.is_cancelled());
            // RouteRuntime explicitly reaps revoked leases itself. Management
            // must still drain the original SDK call before its completion.
        } else {
            pending(&mut stopping).await;
            gate.retained(&h).await;
        }
        gate.drain().await;
        let failure = bounded(task).await.unwrap().unwrap_err();
        assert_eq!(failure.connect_error().code, ErrorCode::Canceled);
        assert_eq!(
            bounded(stopping).await.unwrap(),
            (!revoke).then(|| failure.id.clone())
        );
        assert_eq!(
            bounded(h.management.cancel_page_metadata_query(input.command_id))
                .await
                .unwrap_err()
                .id,
            failure.id
        );
        gate.released(&h).await;
        unchanged(&h, &before).await;
        assert_eq!(h.finish().await, Some(failure.id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_artifact_and_action_capability_reject_before_route_or_sdk_action() {
    for missing_action in [false, true] {
        let h = Harness::open().await;
        let before = changes(&h).await;
        let mut input = input(UNUSED_URL);
        if missing_action {
            let mut executable = Executable::new(std::env::current_exe().unwrap());
            executable.args = vec![
                "--exact".into(),
                "fixture_without_action".into(),
                "--ignored".into(),
                "--nocapture".into(),
            ];
            executable.env.insert(
                "TROVE_FIXTURE_EVENTS".into(),
                h.root.path().join("events.sock").into_os_string(),
            );
            let handle = h
                .host
                .register(Registration {
                    plugin_id: "metadata-no-action".into(),
                    artifact: ARTIFACT.into(),
                    endpoint: Endpoint::Executable(executable),
                    startup_timeout: DEADLINE,
                    shutdown_timeout: Duration::from_secs(3),
                })
                .await
                .unwrap();
            h.management.attach_plugin(handle, None).await.unwrap();
            input.provider_id = "metadata-no-action".into();
        } else {
            input.expected_artifact = "different-fixed-artifact".into();
        }
        let failure = bounded(h.management.query_page_metadata(input.clone()))
            .await
            .unwrap_err();
        let expected_code = if missing_action {
            ErrorCode::Unimplemented
        } else {
            ErrorCode::Aborted
        };
        if missing_action {
            assert!(
                matches!(&failure.cause, Error::Plugin(weft_plugin_host::Error::Rpc(error)) if error.code == expected_code)
            );
        } else {
            assert!(matches!(failure.cause, Error::Conflict));
        }
        let client = rpc::connect(&h.socket).await.unwrap();
        let error = bounded(client.query_page_metadata(wire(&input)))
            .await
            .unwrap_err();
        assert_eq!(error.code, expected_code);
        if missing_action {
            assert_eq!(
                error.message.as_deref(),
                Some("provider Action capability required")
            );
        }
        assert!(h.events.accept().now_or_never().is_none());
        support::route_counts(&h, 0, 0).await;
        unchanged(&h, &before).await;
        assert_eq!(h.finish().await, Some(failure.id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_node_and_pool_choices_do_not_fall_back_to_direct() {
    for selection in [
        api::route_choice::Selection::Node("direct".into()),
        api::route_choice::Selection::Pool("metadata-pool".into()),
    ] {
        let h = Harness::open().await;
        let before = changes(&h).await;
        // The actual catalog forbids a synthetic node named `direct`, and
        // every pool member must be a catalog node. Do not fake such a lease.
        assert_eq!(
            bounded(h.routes.put_pool(weft_core::routes::RoutePool {
                id: "metadata-pool".into(),
                node_ids: vec!["direct".into()],
                selected_node: "direct".into(),
            }))
            .await,
            Err(RouteError::Invalid)
        );
        let mut input = input(UNUSED_URL);
        input.route.selection = Some(selection);
        let failure = bounded(h.management.query_page_metadata(input.clone()))
            .await
            .unwrap_err();
        assert!(matches!(
            failure.cause,
            Error::Route(RouteError::Unavailable)
        ));
        let client = rpc::connect(&h.socket).await.unwrap();
        let error = bounded(client.query_page_metadata(wire(&input)))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert!(h.events.accept().now_or_never().is_none());
        support::route_counts(&h, 0, 0).await;
        unchanged(&h, &before).await;
        assert_eq!(h.finish().await, Some(failure.id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_route_queue_obeys_thirty_second_query_deadline_without_sdk_action() {
    use weft_core::routes::{AcquireRoute, MAX_PLUGIN_LEASES, RouteSelection};

    assert_eq!(MAX_PLUGIN_LEASES, 2);
    let h = Harness::open().await;
    let before = changes(&h).await;
    let mut held = Vec::new();
    for slot in 0..MAX_PLUGIN_LEASES {
        held.push(
            bounded(h.routes.acquire(
                AcquireRoute {
                    plugin_id: PROVIDER.into(),
                    request_id: format!("metadata-deadline-held-{slot}"),
                    attempt: 1,
                    selection: RouteSelection::Direct,
                },
                CancellationToken::new(),
            ))
            .await
            .unwrap(),
        );
    }
    let leases: Vec<_> = held
        .iter()
        .map(|permit| (permit.lease().clone(), permit.cancellation()))
        .collect();
    assert_ne!(leases[0].0.lease_id, leases[1].0.lease_id);
    support::route_counts(&h, 2, 0).await;

    let input = input(UNUSED_URL);
    // Keep both permits until the query completes. Only the production
    // deadline may remove the queued acquisition; no simulated clock is used.
    let started = std::time::Instant::now();
    let outer_deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    let mut task = query(&h, input.clone());
    bounded(async {
        tokio::select! {
            event = h.events.accept() => panic!("Action ran while routes were saturated: {event:?}"),
            result = &mut task => panic!("query ended before entering the route queue: {result:?}"),
            _ = support::route_counts(&h, 2, 1) => {},
        }
    })
    .await;
    let failure = tokio::time::timeout_at(outer_deadline, async {
        tokio::select! {
            biased;
            event = h.events.accept() => panic!("queued query invoked SDK Action: {event:?}"),
            result = &mut task => result,
        }
    })
    .await
    .expect("queued metadata query must finish within the 45-second outer bound")
    .unwrap()
    .unwrap_err();
    assert!(
        started.elapsed() >= Duration::from_secs(30),
        "an immediate refusal must not stand in for the real 30-second deadline"
    );
    assert!(matches!(
        &failure.cause,
        Error::Plugin(weft_plugin_host::Error::Timeout)
    ));
    assert_eq!(failure.connect_error().code, ErrorCode::DeadlineExceeded);
    support::route_counts(&h, 2, 0).await;

    let cancelled = bounded(h.management.cancel_page_metadata_query(input.command_id))
        .await
        .unwrap_err();
    assert_eq!(cancelled.id, failure.id);
    assert!(matches!(
        cancelled.cause,
        Error::Plugin(weft_plugin_host::Error::Timeout)
    ));
    assert_eq!(cancelled.connect_error().code, ErrorCode::DeadlineExceeded);
    for (lease, cancellation) in &leases {
        assert!(!cancellation.is_cancelled());
        // Cross the actor's cancellation sweep before asserting retention.
        for _ in 0..2 {
            assert!(
                !bounded(h.routes.watch_lease(lease.lease_id.clone()))
                    .await
                    .unwrap()
                    .is_cancelled()
            );
        }
    }
    assert!(h.events.accept().now_or_never().is_none());
    for permit in held {
        bounded(permit.release()).await.unwrap();
    }
    support::route_counts(&h, 0, 0).await;
    for (lease, cancellation) in &leases {
        assert!(cancellation.is_cancelled());
        assert!(matches!(
            bounded(h.routes.watch_lease(lease.lease_id.clone())).await,
            Err(RouteError::Unavailable)
        ));
    }

    // The cancelled queue entry must not consume an attempt or leak capacity.
    let recovered = bounded(h.routes.acquire(
        AcquireRoute {
            plugin_id: PROVIDER.into(),
            request_id: input.command_id.to_string(),
            attempt: 1,
            selection: RouteSelection::Direct,
        },
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    assert_eq!(recovered.lease().node_id, "direct");
    let recovered_id = recovered.lease().lease_id.clone();
    let recovered_cancel = recovered.cancellation();
    support::route_counts(&h, 1, 0).await;
    bounded(recovered.release()).await.unwrap();
    support::route_counts(&h, 0, 0).await;
    assert!(recovered_cancel.is_cancelled());
    assert!(matches!(
        bounded(h.routes.watch_lease(recovered_id)).await,
        Err(RouteError::Unavailable)
    ));
    assert!(h.events.accept().now_or_never().is_none());
    unchanged(&h, &before).await;
    assert_eq!(h.finish().await, Some(failure.id));
}

fn sample() -> PageMetadata {
    PageMetadata {
        url: UNUSED_URL.into(),
        title: "Metadata boundary".into(),
        title_source: TitleSource::OpenGraph,
        source_key: Some("fixture:boundary".into()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_title_character_and_64k_payload_boundaries_are_accepted_after_sdk_drain() {
    assert_eq!(MAX_TITLE_CHARS, 240);
    assert_eq!(MAX_METADATA_BYTES, 65_536);
    let h = Harness::open().await;
    let before = changes(&h).await;
    for title_source in [TitleSource::OpenGraph, TitleSource::Document] {
        let expected = PageMetadata {
            title: "题".repeat(MAX_TITLE_CHARS),
            title_source,
            ..sample()
        };
        let mut bytes = expected.encode().unwrap();
        bytes.resize(MAX_METADATA_BYTES, b' ');
        let input = input(UNUSED_URL);
        let mut task = query(&h, input.clone());
        let mut gate = Gate::accept(&h, &input, "direct").await;
        gate.reply(&bytes).await;
        gate.cleanup_started().await;
        gate.retained(&h).await;
        pending(&mut task).await;
        gate.drain().await;
        let actual = bounded(task).await.unwrap().unwrap();
        receipt(&h, &input, &gate.route, &actual, &expected).await;
        gate.released(&h).await;
    }
    unchanged(&h, &before).await;
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_unknown_and_over_limit_sdk_metadata_is_rejected_after_cleanup() {
    let base = serde_json::to_value(sample()).unwrap();
    let mut cases = vec![
        ("invalid JSON", b"{".to_vec(), ErrorCode::InvalidArgument),
        (
            "64 KiB plus one",
            {
                let mut bytes = sample().encode().unwrap();
                bytes.resize(MAX_METADATA_BYTES + 1, b' ');
                bytes
            },
            ErrorCode::ResourceExhausted,
        ),
    ];
    for (field, value, code) in [
        (
            "headers",
            serde_json::json!({"cookie":"synthetic-unwanted"}),
            ErrorCode::InvalidArgument,
        ),
        ("title", serde_json::json!(""), ErrorCode::InvalidArgument),
        (
            "title",
            serde_json::json!("title\n"),
            ErrorCode::InvalidArgument,
        ),
        (
            "title",
            serde_json::json!("题".repeat(MAX_TITLE_CHARS + 1)),
            ErrorCode::ResourceExhausted,
        ),
        (
            "title_source",
            serde_json::json!("capture"),
            ErrorCode::InvalidArgument,
        ),
        (
            "url",
            serde_json::json!("https://user:secret@example.test/"),
            ErrorCode::InvalidArgument,
        ),
        (
            "url",
            serde_json::json!(format!(
                "https://example.test/{}",
                "x".repeat(MAX_URL_BYTES)
            )),
            ErrorCode::InvalidArgument,
        ),
        (
            "source_key",
            serde_json::json!("s".repeat(513)),
            ErrorCode::InvalidArgument,
        ),
    ] {
        let mut value_json = base.clone();
        value_json[field] = value;
        cases.push((field, serde_json::to_vec(&value_json).unwrap(), code));
    }
    let document = PageMetadata {
        title: "题".repeat(MAX_TITLE_CHARS + 1),
        title_source: TitleSource::Document,
        ..sample()
    };
    cases.push((
        "document title",
        serde_json::to_vec(&document).unwrap(),
        ErrorCode::ResourceExhausted,
    ));
    for (case, bytes, code) in cases {
        let h = Harness::open().await;
        let before = changes(&h).await;
        let input = input(UNUSED_URL);
        let mut task = query(&h, input.clone());
        let mut gate = Gate::accept(&h, &input, "direct").await;
        gate.reply(&bytes).await;
        gate.cleanup_started().await;
        gate.retained(&h).await;
        pending(&mut task).await;
        gate.drain().await;
        let failure = bounded(task).await.unwrap().unwrap_err();
        assert_eq!(failure.connect_error().code, code, "{case}");
        assert!(matches!(failure.cause, Error::Invalid(_) | Error::Capacity));
        gate.released(&h).await;
        unchanged(&h, &before).await;
        assert_eq!(h.finish().await, Some(failure.id));
    }
}
