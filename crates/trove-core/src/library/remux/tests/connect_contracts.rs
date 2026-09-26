use super::*;
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream};
use futures::{FutureExt, StreamExt, stream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use weft_core::{CancellationToken, ConnectError, ErrorCode, client::Client, port::Endpoint};

mod faults;

struct Script {
    frames: Vec<Result<api::RemoteRemuxEvent, ConnectError>>,
    completion: RemoteRemuxFinished,
    operation: RemoteRemuxOperation,
    headers_gate: Option<CancellationToken>,
    finish_gate: Option<CancellationToken>,
    eof_gate: Option<CancellationToken>,
    entered: CancellationToken,
    calls: AtomicUsize,
    cancels: AtomicUsize,
    requests: Mutex<Vec<RemoteRemuxRequest>>,
}

impl Script {
    fn success() -> Self {
        Self {
            frames: vec![
                event(RemoteRemuxEvent::Accepted(probe_operation())),
                event(RemoteRemuxEvent::Finished(Box::new(probe_finished()))),
            ],
            completion: probe_finished(),
            operation: probe_operation(),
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

fn event(value: RemoteRemuxEvent) -> Result<api::RemoteRemuxEvent, ConnectError> {
    value.try_into()
}

impl Script {
    fn remux_success() -> Self {
        let mut script = Self::success();
        script.operation = remux_operation();
        script.completion = remux_finished();
        script.frames = vec![
            event(RemoteRemuxEvent::Accepted(remux_operation())),
            event(RemoteRemuxEvent::Finished(Box::new(remux_finished()))),
        ];
        script
    }

    async fn response(
        &self,
        ctx: RequestContext,
        request: RemoteRemuxRequest,
    ) -> ServiceResult<
        ServiceStream<impl connectrpc::Encodable<api::RemoteRemuxEvent> + Send + use<>>,
    > {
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

impl api::RemoteRemux for Script {
    async fn probe(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, api::VideoSourceRequest>,
    ) -> ServiceResult<
        ServiceStream<impl connectrpc::Encodable<api::RemoteRemuxEvent> + Send + use<>>,
    > {
        self.response(
            ctx,
            RemoteRemuxRequest::Probe(request.to_owned_message().try_into()?),
        )
        .await
    }

    async fn remux(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, api::RemuxRequest>,
    ) -> ServiceResult<
        ServiceStream<impl connectrpc::Encodable<api::RemoteRemuxEvent> + Send + use<>>,
    > {
        self.response(
            ctx,
            RemoteRemuxRequest::Remux(request.to_owned_message().try_into()?),
        )
        .await
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, api::RemoteRemuxOperation>,
    ) -> ServiceResult<impl connectrpc::Encodable<api::RemoteRemuxFinished> + Send + use<'a>> {
        assert!(ctx.deadline().is_some());
        let request: RemoteRemuxOperation = request.to_owned_message().try_into()?;
        if request != self.operation {
            return Err(ConnectError::not_found("operation not retained"));
        }
        self.cancels.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.finish_gate {
            gate.cancel();
        }
        Ok(Response::new(api::RemoteRemuxFinished::try_from(
            self.completion.clone(),
        )?))
    }
}

struct Connected {
    script: Arc<Script>,
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    client: Client,
    remote: RemoteRemuxClient,
    pumps: Vec<tokio::task::JoinHandle<()>>,
}

impl Connected {
    fn new(script: Script) -> Self {
        let script = Arc::new(script);
        let router = register(connectrpc::Router::new(), script.clone());
        let (caller, mut requests) =
            Endpoint::with_service(None, 1302, &[PROBE_PATH, REMUX_PATH]).unwrap();
        let (server, mut responses) = Endpoint::with_service(
            Some(weft_core::rpc::configured_service(router)),
            1302,
            &[PROBE_PATH, REMUX_PATH],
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
        let remote = RemoteRemuxClient::new(client.clone()).unwrap();
        Self {
            script,
            caller,
            server,
            client,
            remote,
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
        drop(self.remote);
        drop(self.client);
        for pump in self.pumps {
            pump.await.unwrap();
        }
    }
}

#[tokio::test]
async fn typed_probe_and_remux_reuse_the_existing_client_and_exact_requests() {
    for (script, request, finished) in [
        (
            Script::success(),
            RemoteRemuxRequest::Probe(source()),
            probe_finished(),
        ),
        (
            Script::remux_success(),
            RemoteRemuxRequest::Remux(request()),
            remux_finished(),
        ),
    ] {
        let pair = Connected::new(script);
        let clone = pair.remote.clone();
        let mut events = match request.clone() {
            RemoteRemuxRequest::Probe(value) => clone.probe(value).await.unwrap(),
            RemoteRemuxRequest::Remux(value) => clone.remux(value).await.unwrap(),
        };
        assert_eq!(
            events.next().await.unwrap().unwrap(),
            RemoteRemuxEvent::Accepted(finished.operation.clone())
        );
        assert_eq!(
            events.next().await.unwrap().unwrap(),
            RemoteRemuxEvent::Finished(Box::new(finished.clone()))
        );
        assert!(events.next().await.is_none());
        assert_eq!(
            clone
                .cancel_and_wait(finished.operation.clone())
                .await
                .unwrap(),
            finished
        );
        assert_eq!(*pair.script.requests.lock().unwrap(), vec![request]);
        assert_eq!(pair.script.cancels.load(Ordering::SeqCst), 1);
        drop(events);
        drop(clone);
        assert!(!pair.client.lifetime().is_cancelled());
        pair.close().await;
    }
}

#[tokio::test]
async fn cancel_completion_still_requires_original_stream_and_normal_eof() {
    let mut script = Script::remux_success();
    let eof = CancellationToken::new();
    script.eof_gate = Some(eof.clone());
    script.finish_gate = Some(CancellationToken::new());
    let pair = Connected::new(script);
    let mut events = pair.remote.remux(request()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        RemoteRemuxEvent::Accepted(remux_operation())
    );
    let mut wrong = remux_operation();
    let RemoteRemuxRequest::Remux(request) = &mut wrong.request else {
        unreachable!()
    };
    request.streams = vec![7];
    assert_eq!(
        pair.remote.cancel_and_wait(wrong).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    let control = pair
        .remote
        .cancel_and_wait(remux_operation())
        .await
        .unwrap();
    assert_eq!(control, remux_finished()); // Completion won the race; it remains a real Ready receipt.
    let mut terminal = Box::pin(events.next());
    assert!(
        terminal.as_mut().now_or_never().is_none(),
        "control does not bypass stream EOF"
    );
    eof.cancel();
    assert_eq!(
        terminal.await.unwrap().unwrap(),
        RemoteRemuxEvent::Finished(Box::new(control))
    );
    assert!(events.next().await.is_none());
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn owned_start_after_detachment_preserves_primary_and_cleanup_order_on_both_paths() {
    let mut script = Script::success();
    let headers = CancellationToken::new();
    script.headers_gate = Some(headers.clone());
    script.finish_gate = Some(CancellationToken::new());
    let failure = PreviewFailure {
        primary: PreviewFailureCode::Cancelled,
        cleanup: vec![
            PreviewFailureCode::Worker,
            PreviewFailureCode::Io,
            PreviewFailureCode::Host,
        ],
    };
    script.completion.outcome = Err(failure.clone());
    script.frames[1] = event(RemoteRemuxEvent::Finished(Box::new(
        script.completion.clone(),
    )));
    let pair = Connected::new(script);
    let client = pair.remote.clone();
    let start = tokio::spawn(async move { client.probe(source()).await });
    pair.script.entered.cancelled().await;
    // The owned start remains retained even when its observer detaches before Accepted.
    headers.cancel();
    let mut events = start.await.unwrap().unwrap();
    let RemoteRemuxEvent::Accepted(operation) = events.next().await.unwrap().unwrap() else {
        panic!("missing Accepted")
    };
    let (control, terminal) = futures::join!(pair.remote.cancel_and_wait(operation), events.next());
    let RemoteRemuxEvent::Finished(terminal) = terminal.unwrap().unwrap() else {
        panic!("missing Finished")
    };
    assert_eq!(control.unwrap(), *terminal);
    assert_eq!(terminal.outcome, Err(failure));
    assert!(events.next().await.is_none());
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn probe_also_withholds_finished_until_normal_eof() {
    let mut script = Script::success();
    let eof = CancellationToken::new();
    script.eof_gate = Some(eof.clone());
    let pair = Connected::new(script);
    let mut events = pair.remote.probe(source()).await.unwrap();
    assert!(matches!(
        events.next().await.unwrap().unwrap(),
        RemoteRemuxEvent::Accepted(_)
    ));
    let mut terminal = Box::pin(events.next());
    assert!(terminal.as_mut().now_or_never().is_none());
    eof.cancel();
    assert_eq!(
        terminal.await.unwrap().unwrap(),
        RemoteRemuxEvent::Finished(Box::new(probe_finished()))
    );
    assert!(events.next().await.is_none());
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn typed_preflight_failures_are_retained_and_do_not_deliver_ready() {
    for primary in [
        PreviewFailureCode::VersionChanged,
        PreviewFailureCode::NotReady,
        PreviewFailureCode::Busy,
        PreviewFailureCode::Unsupported,
    ] {
        let mut script = Script::remux_success();
        script.completion.outcome = Err(PreviewFailure {
            primary,
            cleanup: vec![],
        });
        script.frames[1] = event(RemoteRemuxEvent::Finished(Box::new(
            script.completion.clone(),
        )));
        let pair = Connected::new(script);
        let mut events = pair.remote.remux(request()).await.unwrap();
        assert!(matches!(
            events.next().await.unwrap().unwrap(),
            RemoteRemuxEvent::Accepted(_)
        ));
        let RemoteRemuxEvent::Finished(terminal) = events.next().await.unwrap().unwrap() else {
            panic!("missing typed failure")
        };
        assert_eq!(
            terminal.outcome,
            Err(PreviewFailure {
                primary,
                cleanup: vec![]
            })
        );
        assert!(events.next().await.is_none());
        drop(events);
        pair.close().await;
    }
}

#[tokio::test]
async fn proxy_headers_are_rejected_without_retiring_the_shared_parent() {
    let pair = Connected::new(Script::success());
    let remote = pair.client.via_remote("http://127.0.0.1:9999").unwrap();
    assert!(RemoteRemuxClient::new(remote).is_err());
    let paired = pair
        .client
        .via_pair("trove", "library", "pairing")
        .await
        .unwrap();
    assert!(RemoteRemuxClient::new(paired).is_err());
    drop(pair.remote.clone());
    assert!(!pair.client.lifetime().is_cancelled());
    pair.close().await;
}
