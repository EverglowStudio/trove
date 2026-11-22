//! Private HTTP Body fault; the registered production RPC still owns decoding,
//! authorization and the successful B Reclaim. No endpoint or wire DTO is added.
use super::*;
use futures::future::BoxFuture;
use hyper::{
    body::{Body, Bytes, Frame, Incoming},
    service::{Service, service_fn},
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    pin::Pin,
    sync::atomic::AtomicBool,
    task::{Context, Poll},
};
use subtle::ConstantTimeEq;
use tokio::task::JoinSet;

// The locked Connect unary dispatcher awaits the handler on this same future.
// A task-local marker binds the typed Reclaim to its exact HTTP response even
// when other requests return concurrently. A missing scope cannot inject.
tokio::task_local! {
    static REQUEST: Arc<RequestMark>;
}

struct RequestMark {
    connection: usize,
    reclaim: AtomicBool,
}

pub(super) fn select_reclaim_response() {
    let _ = REQUEST.try_with(|request| request.reclaim.store(true, Ordering::SeqCst));
}

pub(super) fn connection() -> Option<usize> {
    REQUEST.try_with(|request| request.connection).ok()
}

pub(super) struct Fault {
    pub(super) guard: OnceLock<FaultGuard>,
    pub(super) checked: watch::Sender<Option<Result<()>>>,
    pub(super) injected: AtomicUsize,
    pub(super) disabled: AtomicBool,
    connection: OnceLock<usize>,
}

impl Fault {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            guard: OnceLock::new(),
            checked: watch::channel(None).0,
            injected: AtomicUsize::new(0),
            disabled: AtomicBool::new(false),
            connection: OnceLock::new(),
        })
    }
}

struct ResponseBody {
    original: Option<Pin<Box<connectrpc::ConnectRpcBody>>>,
    decision: Option<BoxFuture<'static, Result<()>>>,
    fault: Arc<Fault>,
    connection: usize,
}

#[derive(Debug, thiserror::Error)]
#[error("mount lifecycle selected Reclaim response Body failure")]
struct ResponseLost;

fn injected_connection_error(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if error.is::<ResponseLost>() {
            return true;
        }
        match error.source() {
            Some(source) => error = source,
            None => return false,
        }
    }
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = ResponseLost;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, ResponseLost>>> {
        let this = self.get_mut();
        if let Some(decision) = &mut this.decision {
            let mut result = match decision.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result,
            };
            this.decision = None;
            if this.fault.disabled.load(Ordering::SeqCst) {
                result = Err(Error::Invalid("retain fault disabled for ordinary cleanup"));
            }
            let inject = result.is_ok();
            if inject {
                let _ = this.fault.connection.set(this.connection);
                this.fault.injected.fetch_add(1, Ordering::SeqCst);
                this.original = None;
            }
            this.fault.checked.send_replace(Some(result));
            if inject {
                // Hyper 1.11.1 h1 dispatch converts this to new_user_body and
                // closes this response connection; h2 PipeToSendStream resets
                // only this stream. No success bytes were ever polled below.
                return Poll::Ready(Some(Err(ResponseLost)));
            }
            // A rejected live guard is a failed test, not a transport fault.
            // Continue the original successful response without rewriting it.
        }
        let Some(original) = &mut this.original else {
            return Poll::Ready(None);
        };
        match original.as_mut().poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
            Poll::Ready(Some(Err(never))) => match never {},
            Poll::Ready(None) => {
                this.original = None;
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.decision.is_none() && self.original.is_none()
    }
    // Keep the default unknown size. Even an empty protobuf UnitReply must
    // reach poll_frame; advertising a zero-sized body could bypass the fault.
}

pub(super) struct Listener {
    pub(super) resource: Arc<transport::Resource>,
    pub(super) fault: Arc<Fault>,
    stop: CancellationToken,
    done: crate::Completion,
}

impl Listener {
    pub(super) async fn start(probe: Arc<Probe>, mount_id: &str) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let expected = format!("Bearer {token}");
        let authorize: wire::rpc::Authorizer = Arc::new(move |context| {
            let supplied = context
                .header("authorization")
                .map(|value| value.as_bytes())
                .unwrap_or_default();
            if bool::from(supplied.ct_eq(expected.as_bytes())) {
                Ok(())
            } else {
                Err(connectrpc::ConnectError::unauthenticated(
                    "mount credential required",
                ))
            }
        });
        let router = wire::rpc::register(probe, authorize, connectrpc::Router::new());
        let service = TowerToHyperService::new(weft_core::rpc::configured_service(router));
        let resource = Arc::new(transport::Resource {
            url: format!("weftfs://{address}/?mount={mount_id}&token={token}"),
            address,
            token,
        });
        let fault = Fault::new();
        let faults = fault.clone();
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let mut next_id = 0;
            let mut result = Ok(());
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.cancelled() => break,
                    Some(joined) = connections.join_next() => {
                        result = Error::combine(result, joined.map_err(Error::from).and_then(|value| value));
                    },
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(value) => value,
                            Err(error) => { result = Error::combine(result, Err(error.into())); break; }
                        };
                        next_id += 1;
                        let id = next_id;
                        let service = service.clone();
                        let fault = faults.clone();
                        let cancelled = stopped.clone();
                        connections.spawn(async move {
                            let scoped_fault = fault.clone();
                            let service = service_fn(move |request: http::Request<Incoming>| {
                                let service = service.clone();
                                let fault = scoped_fault.clone();
                                async move {
                                    let is_reclaim = request.uri().path() == "/weft.mount.v1.MountService/Reclaim";
                                    let version = request.version();
                                    let mark = Arc::new(RequestMark { connection: id, reclaim: AtomicBool::new(false) });
                                    let response = REQUEST.scope(mark.clone(), service.call(request)).await;
                                    let mut response = match response { Ok(value) => value, Err(never) => match never {} };
                                    let selected = mark.reclaim.load(Ordering::SeqCst);
                                    let status = response.status();
                                    let decision = if selected {
                                        // Force actual Body polling on HTTP/1 too: an encoded
                                        // successful UnitReply can contain zero protobuf bytes.
                                        response.headers_mut().remove(http::header::CONTENT_LENGTH);
                                        let fault = fault.clone();
                                        Some(async move {
                                            require(is_reclaim && status.is_success(), "selected Reclaim response is not the successful registered RPC")?;
                                            require(!fault.disabled.load(Ordering::SeqCst), "retain fault already disabled")?;
                                            let guard = fault.guard.get().ok_or(Error::Invalid("selected Reclaim lacks a live guard"))?;
                                            require(guard.probe.reclaim.borrow().as_ref().is_some_and(|value| value.connection == Some(id)), "Reclaim response connection differs from actual consumption")?;
                                            guard.check().await?;
                                            eprintln!("P18_RETAIN_CLEANUP {}", serde_json::json!({
                                                "stage": "fresh_guard_at_selected_body_poll", "http_version": format!("{version:?}"),
                                                "reclaim_consumed_ok": true, "exact_mount_pid_start_session": true,
                                                "success_body_forwarded": false, "listener_stop_requested": false,
                                            }));
                                            Ok(())
                                        }.boxed())
                                    } else { None };
                                    Ok::<_, Infallible>(response.map(|body| ResponseBody {
                                        original: Some(Box::pin(body)), decision, fault, connection: id,
                                    }))
                                }
                            });
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let connection = builder.serve_connection(TokioIo::new(stream), service);
                            tokio::pin!(connection);
                            let result = tokio::select! {
                                result = &mut connection => result,
                                _ = cancelled.cancelled() => {
                                    connection.as_mut().graceful_shutdown();
                                    connection.await
                                },
                            };
                            match result {
                                Ok(()) => Ok(()),
                                Err(error) if fault.connection.get() == Some(&id) && injected_connection_error(error.as_ref()) => {
                                    // HTTP/1 cannot retain a broken response connection.
                                    // The listener stays alive and C must actually make
                                    // its subsequent Complete through the original URL.
                                    eprintln!("P18_RETAIN_CLEANUP {}", serde_json::json!({
                                        "stage": "selected_response_connection_error", "listener_still_owned": true,
                                    }));
                                    Ok(())
                                },
                                Err(_) => Err(Error::Invalid("unselected private HTTP connection failed")),
                            }
                        });
                    },
                }
            }
            drop(listener);
            stopped.cancel();
            // Every accepted HTTP worker is joined. No timeout-to-success,
            // abort_all, process fault, or listener close is the injected fault.
            while let Some(joined) = connections.join_next().await {
                result =
                    Error::combine(result, joined.map_err(Error::from).and_then(|value| value));
            }
            result
        });
        Ok(Self {
            resource,
            fault,
            stop,
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }

    pub(super) async fn close(self) -> Result<()> {
        self.stop.cancel();
        self.done.await
    }
}
