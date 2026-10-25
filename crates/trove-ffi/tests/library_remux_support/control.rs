//! Controlled protocol peer with real Connect framing. Receipts reference real test CAS Items;
//! this peer does not run media derivation, publish weft-ingest jobs or prove packet/media validity.
use connectrpc::{
    Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use trove_core::library::remux::{
    PreviewFailure, PreviewFailureCode as Code, ReadyRemux, RemoteRemuxEvent, RemoteRemuxFinished,
    RemoteRemuxOperation, RemoteRemuxRequest, RemoteRemuxResult, RemuxRequest, ToolFingerprint,
    VideoProbeReceipt, VideoProducer, VideoSourceRequest, VideoStreamInfo, VideoStreamKind,
    VideoToolIdentity, api,
};
use weft_core::{CancellationToken, ConnectError, items::ItemFile};

#[derive(Clone, Copy)]
pub enum Fault {
    ProbeSource,
    ReadyProducer,
    ReadyStreams,
}

#[derive(Default)]
pub struct Step {
    pub started: CancellationToken,
    pub accept: CancellationToken,
    pub accepted: CancellationToken,
    pub drain: CancellationToken,
    pub settled: CancellationToken,
    pub cancelled: CancellationToken,
    pub eof_waiting: CancellationToken,
    pub eof: CancellationToken,
    pub hold_eof: bool,
    pub fail_eof: bool,
    pub cancel_not_found: bool,
    pub cancel_mismatch: bool,
    pub fault: Option<Fault>,
    pub cancel_calls: AtomicUsize,
    pub operation: Mutex<Option<RemoteRemuxOperation>>,
    pub outcome: Mutex<Option<Result<RemoteRemuxResult, PreviewFailure>>>,
    finished: Mutex<Option<RemoteRemuxFinished>>,
}

impl Step {
    pub fn open() -> Self {
        let step = Self::default();
        step.accept.cancel();
        step.drain.cancel();
        step
    }

    fn terminal(&self, operation: RemoteRemuxOperation) -> RemoteRemuxFinished {
        self.finished
            .lock()
            .unwrap()
            .get_or_insert_with(|| {
                let outcome = self.outcome.lock().unwrap().clone().unwrap_or_else(|| {
                    if !self.cancelled.is_cancelled()
                        && let RemoteRemuxRequest::Probe(source) = &operation.request
                    {
                        return Ok(RemoteRemuxResult::Probed(VideoProbeReceipt {
                            source: source.clone(),
                            producer: producer(),
                            streams: streams(),
                        }));
                    }
                    Err(PreviewFailure {
                        primary: Code::Cancelled,
                        cleanup: Vec::new(),
                    })
                });
                RemoteRemuxFinished { operation, outcome }
            })
            .clone()
    }
}

pub struct Control {
    pub probe: Arc<Step>,
    pub remux: Arc<Step>,
}

impl Control {
    pub fn new(probe: Step, remux: Step) -> Arc<Self> {
        Arc::new(Self {
            probe: Arc::new(probe),
            remux: Arc::new(remux),
        })
    }
}

pub struct ControlService(pub Arc<Control>);

impl api::RemoteRemux for ControlService {
    async fn probe(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, api::VideoSourceRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::RemoteRemuxEvent> + Send + use<>>> {
        let request: VideoSourceRequest = request.to_owned_message().try_into()?;
        stream(self.0.probe.clone(), RemoteRemuxRequest::Probe(request)).await
    }

    async fn remux(
        &self,
        _context: RequestContext,
        request: ServiceRequest<'_, api::RemuxRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::RemoteRemuxEvent> + Send + use<>>> {
        let request: RemuxRequest = request.to_owned_message().try_into()?;
        stream(self.0.remux.clone(), RemoteRemuxRequest::Remux(request)).await
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, api::RemoteRemuxOperation>,
    ) -> ServiceResult<impl Encodable<api::RemoteRemuxFinished> + Send + use<'a>> {
        let operation: RemoteRemuxOperation = request.to_owned_message().try_into()?;
        let step = match &operation.request {
            RemoteRemuxRequest::Probe(_) => &self.0.probe,
            RemoteRemuxRequest::Remux(_) => &self.0.remux,
        };
        if step.operation.lock().unwrap().as_ref() != Some(&operation) {
            return Err(ConnectError::not_found("unknown contract operation"));
        }
        step.cancel_calls.fetch_add(1, Ordering::AcqRel);
        step.cancelled.cancel();
        step.drain.cancelled().await;
        if step.cancel_not_found {
            return Err(ConnectError::not_found("released contract operation"));
        }
        let mut terminal = step.terminal(operation);
        if step.cancel_mismatch {
            terminal.outcome = Err(PreviewFailure {
                primary: Code::Worker,
                cleanup: vec![Code::Host, Code::Storage],
            });
        }
        Ok(Response::new(api::RemoteRemuxFinished::try_from(terminal)?))
    }
}

async fn stream(
    step: Arc<Step>,
    request: RemoteRemuxRequest,
) -> ServiceResult<ServiceStream<impl Encodable<api::RemoteRemuxEvent> + Send + use<>>> {
    let operation = RemoteRemuxOperation {
        producer_node_id: "m13-library-control-peer".into(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        request,
    };
    *step.operation.lock().unwrap() = Some(operation.clone());
    step.started.cancel();
    step.accept.cancelled().await;
    Response::stream_ok(futures::stream::unfold(
        (0_u8, step, operation),
        |(phase, step, operation)| async move {
            let event = match phase {
                0 => {
                    step.accepted.cancel();
                    RemoteRemuxEvent::Accepted(operation.clone())
                }
                1 => {
                    step.drain.cancelled().await;
                    step.settled.cancel();
                    RemoteRemuxEvent::Finished(Box::new(step.terminal(operation.clone())))
                }
                2 => {
                    if step.hold_eof {
                        step.eof_waiting.cancel();
                        step.eof.cancelled().await;
                    }
                    if step.fail_eof {
                        return Some((
                            Err(ConnectError::unavailable("contract EOF failure")),
                            (phase + 1, step, operation),
                        ));
                    }
                    return None;
                }
                _ => return None,
            };
            let wire = api::RemoteRemuxEvent::try_from(event).map(|mut wire| {
                // Corrupt only after the valid typed conversion so the real client must reject it.
                if let Some(api::remote_remux_event::Event::Finished(finished)) = &mut wire.event {
                    match (&step.fault, &mut finished.outcome) {
                        (
                            Some(Fault::ProbeSource),
                            Some(api::remote_remux_finished::Outcome::Probed(value)),
                        ) => {
                            value
                                .source
                                .as_option_mut()
                                .unwrap()
                                .expected
                                .as_option_mut()
                                .unwrap()
                                .size += 1;
                        }
                        (
                            Some(Fault::ReadyProducer),
                            Some(api::remote_remux_finished::Outcome::Ready(value)),
                        ) => {
                            value.producer.as_option_mut().unwrap().artifact = "e".repeat(64);
                        }
                        (
                            Some(Fault::ReadyStreams),
                            Some(api::remote_remux_finished::Outcome::Ready(value)),
                        ) => {
                            value.streams = vec![2];
                        }
                        _ => {}
                    }
                }
                wire
            });
            Some((wire, (phase + 1, step, operation)))
        },
    ))
}

pub fn producer() -> VideoProducer {
    let fingerprint = |tag: &str| ToolFingerprint {
        version: format!("{tag} contract"),
        executable_blake3: "1".repeat(64),
        version_output_blake3: "2".repeat(64),
    };
    VideoProducer {
        artifact: "d".repeat(64),
        tools: VideoToolIdentity {
            ffmpeg: fingerprint("ffmpeg"),
            ffprobe: fingerprint("ffprobe"),
        },
    }
}

pub fn streams() -> Vec<VideoStreamInfo> {
    vec![
        VideoStreamInfo {
            index: 2,
            kind: VideoStreamKind::Video,
            codec: "h264".into(),
            time_base: "1/90000".into(),
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
        },
        VideoStreamInfo {
            index: 7,
            kind: VideoStreamKind::Audio,
            codec: "aac".into(),
            time_base: "1/48000".into(),
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
        },
        VideoStreamInfo {
            index: 11,
            kind: VideoStreamKind::Subtitle,
            codec: "subrip".into(),
            time_base: "1/1000".into(),
            width: None,
            height: None,
            sample_rate: None,
            channels: None,
        },
        VideoStreamInfo {
            index: 19,
            kind: VideoStreamKind::Other,
            codec: "bin_data".into(),
            time_base: "1/1000".into(),
            width: None,
            height: None,
            sample_rate: None,
            channels: None,
        },
        VideoStreamInfo {
            index: 129,
            kind: VideoStreamKind::Audio,
            codec: "aac".into(),
            time_base: "1/48000".into(),
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
        },
    ]
}

pub fn ready(item: String, file: ItemFile) -> RemoteRemuxResult {
    RemoteRemuxResult::Ready(ReadyRemux {
        output_item_id: item,
        published_file: file,
        recipe_key: "c".repeat(64),
        recipe_version: 1,
        producer: producer(),
        publication_command_id: "b".repeat(64),
        streams: vec![2, 7],
        reused: true,
    })
}
