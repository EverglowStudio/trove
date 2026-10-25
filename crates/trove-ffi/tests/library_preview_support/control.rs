//! Fault-only typed control peer. It never emits Ready or pretends to execute media derivation.
use connectrpc::{
    Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use trove_core::library::preview::{
    PreviewEvent, PreviewFailure, PreviewFailureCode as Code, PreviewFinished, PreviewOperation,
    PreviewRequest, ThumbnailRequest, TileRequest, api,
};
use weft_core::{CancellationToken, ConnectError};

#[derive(Default)]
pub struct Control {
    pub started: CancellationToken,
    pub accept: CancellationToken,
    pub accepted: CancellationToken,
    pub cancelled: CancellationToken,
    pub drain: CancellationToken,
    pub settled: CancellationToken,
    pub hold_eof: bool,
    pub fail_eof: bool,
    pub eof_waiting: CancellationToken,
    pub eof: CancellationToken,
    pub cancel_not_found: bool,
    pub cancel_calls: AtomicUsize,
    pub operation: Mutex<Option<PreviewOperation>>,
    pub failure: Mutex<Option<PreviewFailure>>,
}

pub struct ControlService(pub Arc<Control>);

impl Control {
    fn terminal(&self, operation: PreviewOperation) -> PreviewFinished {
        PreviewFinished {
            operation,
            outcome: Err(self
                .failure
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(PreviewFailure {
                    primary: Code::Cancelled,
                    cleanup: Vec::new(),
                })),
        }
    }
}

impl api::ImagePreview for ControlService {
    async fn thumbnail(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, api::ThumbnailRequest>,
    ) -> ServiceResult<ServiceStream<impl connectrpc::Encodable<api::PreviewEvent> + Send + use<>>>
    {
        let request: ThumbnailRequest = request.to_owned_message().try_into()?;
        stream(self.0.clone(), PreviewRequest::Thumbnail(request)).await
    }

    async fn tile(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, api::TileRequest>,
    ) -> ServiceResult<ServiceStream<impl connectrpc::Encodable<api::PreviewEvent> + Send + use<>>>
    {
        let request: TileRequest = request.to_owned_message().try_into()?;
        stream(self.0.clone(), PreviewRequest::Tile(request)).await
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, api::PreviewOperation>,
    ) -> ServiceResult<impl Encodable<api::PreviewFinished> + Send + use<'a>> {
        let control = &self.0;
        let operation: PreviewOperation = request.to_owned_message().try_into()?;
        if control.operation.lock().unwrap().as_ref() != Some(&operation) {
            return Err(ConnectError::not_found("unknown contract operation"));
        }
        control.cancel_calls.fetch_add(1, Ordering::AcqRel);
        control.cancelled.cancel();
        control.drain.cancelled().await;
        if control.cancel_not_found {
            return Err(ConnectError::not_found("released contract operation"));
        }
        Ok(Response::new(api::PreviewFinished::try_from(
            control.terminal(operation),
        )?))
    }
}

async fn stream(
    control: Arc<Control>,
    request: PreviewRequest,
) -> ServiceResult<ServiceStream<impl connectrpc::Encodable<api::PreviewEvent> + Send + use<>>> {
    let operation = PreviewOperation {
        producer_node_id: "m13-control-peer".into(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        request,
    };
    *control.operation.lock().unwrap() = Some(operation.clone());
    control.started.cancel();
    control.accept.cancelled().await;
    let control = control.clone();
    Response::stream_ok(futures::stream::unfold(
        (0_u8, control, operation),
        |(phase, control, operation)| async move {
            let event = match phase {
                0 => {
                    control.accepted.cancel();
                    PreviewEvent::Accepted(operation.clone())
                }
                1 => {
                    control.drain.cancelled().await;
                    control.settled.cancel();
                    PreviewEvent::Finished(Box::new(control.terminal(operation.clone())))
                }
                2 => {
                    if control.hold_eof {
                        control.eof_waiting.cancel();
                        control.eof.cancelled().await;
                    }
                    if control.fail_eof {
                        return Some((
                            Err(ConnectError::unavailable("contract EOF failure")),
                            (phase + 1, control, operation),
                        ));
                    }
                    return None;
                }
                _ => return None,
            };
            Some((
                api::PreviewEvent::try_from(event),
                (phase + 1, control, operation),
            ))
        },
    ))
}
