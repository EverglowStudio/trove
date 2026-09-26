use super::*;
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream};
use futures::{FutureExt, StreamExt, stream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use weft_core::{CancellationToken, ConnectError, ErrorCode, client::Client, port::Endpoint};

struct Script {
    frames: Vec<Result<api::PreviewEvent, ConnectError>>,
    completion: PreviewFinished,
    operation: PreviewOperation,
    headers_gate: Option<CancellationToken>,
    finish_gate: Option<CancellationToken>,
    eof_gate: Option<CancellationToken>,
    entered: CancellationToken,
    calls: AtomicUsize,
    cancels: AtomicUsize,
    requests: Mutex<Vec<PreviewRequest>>,
}

impl Script {
    fn success() -> Self {
        Self {
            frames: vec![
                event(PreviewEvent::Accepted(operation())),
                event(PreviewEvent::Finished(Box::new(finished()))),
            ],
            completion: finished(),
            operation: operation(),
            headers_gate: None,
            finish_gate: None,
            eof_gate: None,
            entered: CancellationToken::new(),
            calls: AtomicUsize::new(0),
            cancels: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        }
    }
}

fn event(value: PreviewEvent) -> Result<api::PreviewEvent, ConnectError> {
    value.try_into()
}

impl Script {
    fn tile_success() -> Self {
        let mut script = Self::success();
        script.operation = tile_operation();
        script.completion = tile_finished();
        script.frames = vec![
            event(PreviewEvent::Accepted(tile_operation())),
            event(PreviewEvent::Finished(Box::new(tile_finished()))),
        ];
        script
    }

    async fn response(
        &self,
        ctx: RequestContext,
        request: PreviewRequest,
    ) -> ServiceResult<ServiceStream<impl connectrpc::Encodable<api::PreviewEvent> + Send + use<>>>
    {
        assert!(
            ctx.deadline().is_some(),
            "the client must set a control deadline"
        );
        self.requests.lock().unwrap().push(request);
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.cancel();
        if let Some(gate) = &self.headers_gate {
            gate.cancelled().await;
        }
        Response::stream_ok(stream::unfold(
            (
                self.frames.clone().into_iter(),
                0usize,
                self.finish_gate.clone(),
                self.eof_gate.clone(),
            ),
            |(mut frames, index, mut finish_gate, mut eof_gate)| async move {
                if index == 1
                    && let Some(gate) = finish_gate.take()
                {
                    gate.cancelled().await;
                }
                match frames.next() {
                    Some(frame) => Some((frame, (frames, index + 1, finish_gate, eof_gate))),
                    None => {
                        if let Some(gate) = eof_gate.take() {
                            gate.cancelled().await;
                        }
                        None
                    }
                }
            },
        ))
    }
}

impl api::ImagePreview for Script {
    async fn thumbnail(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, api::ThumbnailRequest>,
    ) -> ServiceResult<ServiceStream<impl connectrpc::Encodable<api::PreviewEvent> + Send + use<>>>
    {
        self.response(
            ctx,
            PreviewRequest::Thumbnail(request.to_owned_message().try_into()?),
        )
        .await
    }

    async fn tile(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, api::TileRequest>,
    ) -> ServiceResult<ServiceStream<impl connectrpc::Encodable<api::PreviewEvent> + Send + use<>>>
    {
        self.response(
            ctx,
            PreviewRequest::Tile(request.to_owned_message().try_into()?),
        )
        .await
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, api::PreviewOperation>,
    ) -> ServiceResult<impl connectrpc::Encodable<api::PreviewFinished> + Send + use<'a>> {
        assert!(ctx.deadline().is_some());
        let request: PreviewOperation = request.to_owned_message().try_into()?;
        if request != self.operation {
            return Err(ConnectError::not_found("operation not retained"));
        }
        self.cancels.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.finish_gate {
            gate.cancel();
        }
        Ok(Response::new(api::PreviewFinished::try_from(
            self.completion.clone(),
        )?))
    }
}

struct Connected {
    script: Arc<Script>,
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    client: Client,
    preview: ImagePreviewClient,
    pumps: Vec<tokio::task::JoinHandle<()>>,
}

impl Connected {
    fn new(script: Script) -> Self {
        let script = Arc::new(script);
        let router = register(connectrpc::Router::new(), script.clone());
        let (caller, mut requests) =
            Endpoint::with_service(None, 1301, &[THUMBNAIL_PATH, TILE_PATH]).unwrap();
        let (server, mut responses) = Endpoint::with_service(
            Some(weft_core::rpc::configured_service(router)),
            1301,
            &[THUMBNAIL_PATH, TILE_PATH],
        )
        .unwrap();
        let server_weak = Arc::downgrade(&server);
        let caller_weak = Arc::downgrade(&caller);
        let pumps = vec![
            tokio::spawn(async move {
                while let Some(bytes) = requests.recv().await {
                    let Some(server) = server_weak.upgrade() else {
                        break;
                    };
                    server.receive(bytes).unwrap();
                }
            }),
            tokio::spawn(async move {
                while let Some(bytes) = responses.recv().await {
                    let Some(caller) = caller_weak.upgrade() else {
                        break;
                    };
                    caller.receive(bytes).unwrap();
                }
            }),
        ];
        let client = Client::port(caller.clone());
        let preview = ImagePreviewClient::new(client.clone()).unwrap();
        Self {
            script,
            caller,
            server,
            client,
            preview,
            pumps,
        }
    }

    async fn close(self) {
        // These are byte-bridge ACKs, never a claim about an external worker's cleanup.
        assert!(self.client.close().await);
        assert_eq!(self.caller.active_calls(), 0);
        assert_eq!(self.server.active_calls(), 0);
        assert!(self.caller.close().await);
        drop(self.caller);
        drop(self.server);
        drop(self.preview);
        drop(self.client);
        for pump in self.pumps {
            pump.await.unwrap();
        }
    }
}

#[tokio::test]
async fn typed_connect_stream_and_cancel_reuse_the_existing_client() {
    let pair = Connected::new(Script::success());
    let mut events = pair.preview.thumbnail(request()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        PreviewEvent::Accepted(operation())
    );
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        PreviewEvent::Finished(Box::new(finished()))
    );
    assert!(events.next().await.is_none());
    assert_eq!(
        pair.preview.cancel_and_wait(operation()).await.unwrap(),
        finished()
    );
    assert_eq!(
        *pair.script.requests.lock().unwrap(),
        vec![PreviewRequest::Thumbnail(request())]
    );
    assert_eq!(pair.script.cancels.load(Ordering::SeqCst), 1);
    assert!(!pair.client.lifetime().is_cancelled());
    let mut again = pair.preview.thumbnail(request()).await.unwrap();
    while let Some(value) = again.next().await {
        value.unwrap();
    }
    assert_eq!(pair.script.calls.load(Ordering::SeqCst), 2);
    drop(events);
    drop(again);
    pair.close().await;
}

#[tokio::test]
async fn tile_stream_retains_epoch_identity_and_waits_for_eof_after_control() {
    let mut script = Script::tile_success();
    let eof = CancellationToken::new();
    script.eof_gate = Some(eof.clone());
    script.finish_gate = Some(CancellationToken::new());
    let pair = Connected::new(script);
    let mut events = pair.preview.tile(tile_request()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        PreviewEvent::Accepted(tile_operation())
    );
    let mut wrong = tile_operation();
    let PreviewRequest::Tile(value) = &mut wrong.request else {
        panic!("tile fixture")
    };
    value.view_epoch += 1;
    assert_eq!(
        pair.preview.cancel_and_wait(wrong).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    let control = pair
        .preview
        .cancel_and_wait(tile_operation())
        .await
        .unwrap();
    assert_eq!(control, tile_finished());
    let mut terminal = Box::pin(events.next());
    assert!(
        terminal.as_mut().now_or_never().is_none(),
        "control completion does not bypass stream EOF"
    );
    eof.cancel();
    assert_eq!(
        terminal.await.unwrap().unwrap(),
        PreviewEvent::Finished(Box::new(tile_finished()))
    );
    assert!(events.next().await.is_none());
    assert_eq!(
        *pair.script.requests.lock().unwrap(),
        vec![PreviewRequest::Tile(tile_request())]
    );
    assert_eq!(pair.script.cancels.load(Ordering::SeqCst), 1);
    assert!(!pair.client.lifetime().is_cancelled());
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn tile_rejects_another_epoch_and_has_the_same_request_budget() {
    let mut script = Script::tile_success();
    let mut wrong = tile_operation();
    let PreviewRequest::Tile(value) = &mut wrong.request else {
        panic!("tile fixture")
    };
    value.view_epoch += 1;
    script.frames[0] = event(PreviewEvent::Accepted(wrong));
    let pair = Connected::new(script);
    let mut events = pair.preview.tile(tile_request()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap_err().code,
        ErrorCode::DataLoss
    );
    drop(events);
    pair.close().await;

    let pair = Connected::new(Script::tile_success());
    let (transport, config) = pair.client.connection().unwrap();
    let raw = api::ImagePreviewClient::new(transport, config);
    let mut oversized = api::TileRequest::try_from(tile_request()).unwrap();
    oversized.workspace_id = "x".repeat(MAX_CONTROL_BYTES);
    let result = raw
        .tile_with_options(
            oversized,
            connectrpc::client::CallOptions::default()
                .with_timeout(std::time::Duration::from_secs(5)),
        )
        .await;
    let error = match result {
        Err(error) => error,
        Ok(mut stream) => stream.message().await.unwrap_err(),
    };
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    assert_eq!(pair.script.calls.load(Ordering::SeqCst), 0);
    pair.close().await;
}

#[tokio::test]
async fn finished_is_not_deliverable_until_normal_eof() {
    let mut script = Script::success();
    let eof = CancellationToken::new();
    script.eof_gate = Some(eof.clone());
    let pair = Connected::new(script);
    let mut events = pair.preview.thumbnail(request()).await.unwrap();
    assert!(matches!(
        events.next().await.unwrap().unwrap(),
        PreviewEvent::Accepted(_)
    ));
    let mut terminal = Box::pin(events.next());
    assert!(terminal.as_mut().now_or_never().is_none());
    eof.cancel();
    assert_eq!(
        terminal.await.unwrap().unwrap(),
        PreviewEvent::Finished(Box::new(finished()))
    );
    assert!(events.next().await.is_none());
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn metadata_preflight_failures_remain_typed_terminal_results() {
    for primary in [
        PreviewFailureCode::VersionChanged,
        PreviewFailureCode::NotReady,
    ] {
        let mut script = Script::success();
        script.completion.outcome = Err(PreviewFailure {
            primary,
            cleanup: Vec::new(),
        });
        script.frames[1] = event(PreviewEvent::Finished(Box::new(script.completion.clone())));
        let pair = Connected::new(script);
        let mut events = pair.preview.thumbnail(request()).await.unwrap();
        assert!(matches!(
            events.next().await.unwrap().unwrap(),
            PreviewEvent::Accepted(_)
        ));
        let PreviewEvent::Finished(terminal) = events.next().await.unwrap().unwrap() else {
            panic!("missing typed preflight terminal")
        };
        assert_eq!(terminal.outcome.unwrap_err().primary, primary);
        assert!(events.next().await.is_none());
        drop(events);
        pair.close().await;
    }
}

#[tokio::test]
async fn owned_start_can_finish_after_detachment_and_cancel_drains_both_controls() {
    let mut script = Script::success();
    let headers = CancellationToken::new();
    let cancel = CancellationToken::new();
    script.headers_gate = Some(headers.clone());
    script.finish_gate = Some(cancel);
    script.completion.outcome = Err(PreviewFailure {
        primary: PreviewFailureCode::Cancelled,
        cleanup: vec![PreviewFailureCode::Worker, PreviewFailureCode::Io],
    });
    script.frames[1] = event(PreviewEvent::Finished(Box::new(script.completion.clone())));
    let pair = Connected::new(script);
    let client = pair.preview.clone();
    let start = tokio::spawn(async move { client.thumbnail(request()).await });
    pair.script.entered.cancelled().await;
    // The UI may detach now. Its owned task must retain this in-flight start.
    headers.cancel();
    let mut events = start.await.unwrap().unwrap();
    let PreviewEvent::Accepted(operation) = events.next().await.unwrap().unwrap() else {
        panic!("missing Accepted")
    };
    let (control, terminal) =
        futures::join!(pair.preview.cancel_and_wait(operation), events.next());
    let PreviewEvent::Finished(terminal) = terminal.unwrap().unwrap() else {
        panic!("missing Finished")
    };
    assert_eq!(control.unwrap(), *terminal);
    assert_eq!(
        terminal.outcome.unwrap_err().cleanup,
        vec![PreviewFailureCode::Worker, PreviewFailureCode::Io]
    );
    assert!(events.next().await.is_none());
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn malformed_streams_never_deliver_a_ready_completion() {
    let accepted = event(PreviewEvent::Accepted(operation()));
    let terminal = event(PreviewEvent::Finished(Box::new(finished())));
    let mut bad_identity = finished();
    bad_identity.operation.operation_id = "752d63f7-612f-4e3c-a97c-414aa7eb9d38".into();
    let mut bad_request = operation();
    thumbnail_mut(&mut bad_request).expected.size += 1;
    let mut bad_mime = operation();
    thumbnail_mut(&mut bad_mime).expected.media_type = "image/png".into();
    let mut bad_hash = operation();
    thumbnail_mut(&mut bad_hash).expected.hash = "f".repeat(64);
    let scripts = vec![
        vec![],
        vec![accepted.clone()],
        vec![terminal.clone()],
        vec![accepted.clone(), accepted.clone()],
        vec![accepted.clone(), terminal.clone(), accepted.clone()],
        vec![
            accepted.clone(),
            terminal.clone(),
            Err(ConnectError::unavailable("failed trailer")),
        ],
        vec![
            accepted.clone(),
            event(PreviewEvent::Finished(Box::new(bad_identity))),
        ],
        vec![event(PreviewEvent::Accepted(bad_request)), terminal.clone()],
        vec![event(PreviewEvent::Accepted(bad_mime)), terminal.clone()],
        vec![event(PreviewEvent::Accepted(bad_hash)), terminal.clone()],
        vec![accepted, Ok(api::PreviewEvent::default())],
    ];
    for frames in scripts {
        let mut script = Script::success();
        script.frames = frames;
        let pair = Connected::new(script);
        let mut events = pair.preview.thumbnail(request()).await.unwrap();
        let mut failed = false;
        while let Some(event) = events.next().await {
            match event {
                Ok(PreviewEvent::Accepted(_)) => {}
                Ok(PreviewEvent::Finished(_)) => panic!("invalid stream delivered Finished"),
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        assert!(failed);
        drop(events);
        pair.close().await;
    }
}

#[tokio::test]
async fn cancellation_identity_and_unknown_operation_never_acknowledge_cleanup() {
    let mut script = Script::success();
    script.completion.operation.producer_node_id = "different-owner".into();
    let pair = Connected::new(script);
    let error = pair.preview.cancel_and_wait(operation()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::DataLoss);
    let mut unknown = operation();
    unknown.operation_id = "752d63f7-612f-4e3c-a97c-414aa7eb9d38".into();
    assert_eq!(
        pair.preview
            .cancel_and_wait(unknown)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    pair.close().await;
}

#[tokio::test]
async fn route_and_client_frame_limits_are_enforced_by_real_connect() {
    let pair = Connected::new(Script::success());
    let (transport, config) = pair.client.connection().unwrap();
    let raw = api::ImagePreviewClient::new(transport, config);
    let mut oversized = api::ThumbnailRequest::try_from(request()).unwrap();
    oversized.workspace_id = "x".repeat(MAX_CONTROL_BYTES);
    let result = raw
        .thumbnail_with_options(
            oversized,
            connectrpc::client::CallOptions::default()
                .with_timeout(std::time::Duration::from_secs(5)),
        )
        .await;
    let error = match result {
        Err(error) => error,
        Ok(mut stream) => stream.message().await.unwrap_err(),
    };
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    assert_eq!(pair.script.calls.load(Ordering::SeqCst), 0);
    pair.close().await;

    let mut script = Script::success();
    let mut oversized = api::PreviewEvent::try_from(PreviewEvent::Accepted(operation())).unwrap();
    if let Some(api::preview_event::Event::Accepted(value)) = &mut oversized.event {
        value.producer_node_id = "x".repeat(MAX_FRAME_BYTES);
    }
    script.frames = vec![Ok(oversized)];
    let pair = Connected::new(script);
    let mut events = pair.preview.thumbnail(request()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn proxy_headers_are_rejected_and_wrapper_does_not_retire_parent_client() {
    let pair = Connected::new(Script::success());
    let remote = pair.client.via_remote("http://127.0.0.1:9999").unwrap();
    assert!(ImagePreviewClient::new(remote).is_err());
    let paired = pair
        .client
        .via_pair("trove", "library", "pairing")
        .await
        .unwrap();
    assert!(ImagePreviewClient::new(paired).is_err());
    assert!(!pair.client.lifetime().is_cancelled());
    drop(pair.preview.clone());
    assert!(!pair.client.lifetime().is_cancelled());
    pair.close().await;
}
