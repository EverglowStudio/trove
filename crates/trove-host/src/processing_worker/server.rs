use super::*;
use connectrpc::{
    Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use tokio::sync::{Semaphore, mpsc};
use weft_file_cache::{CacheLimits, FileCache, Manifest, Priority};

pub struct ProcessingWorker {
    workspace: String,
    nas: Client,
    scratch: PathBuf,
    tools: ToolPaths,
    cache: FileCache,
    idle: Arc<Semaphore>,
    stop: CancellationToken,
}
impl ProcessingWorker {
    pub fn open(
        workspace: String,
        nas: Client,
        scratch: PathBuf,
        tools: ToolPaths,
    ) -> Result<Arc<Self>, ConnectError> {
        weft_core::peer::PeerScope {
            app_id: "trove".into(),
            workspace_id: workspace.clone(),
        }
        .validate()
        .map_err(|_| ConnectError::invalid_argument("processing workspace"))?;
        if !scratch.is_absolute() || nas.connection().is_none() {
            return Err(ConnectError::invalid_argument(
                "processing worker needs a private root and NAS Pair",
            ));
        }
        tools
            .video_hwaccel
            .validate_config()
            .map_err(|_| ConnectError::invalid_argument("invalid video hardware acceleration"))?;
        if !tools.video_hwaccel.is_none() {
            weft_media_derive::validate_video_hwaccel(&tools, weft_media_derive::VideoCodec::H264)
                .map_err(|error| match error {
                    weft_media_derive::Error::Invalid(_) => {
                        ConnectError::invalid_argument("invalid video hardware acceleration")
                    }
                    _ => ConnectError::failed_precondition(
                        "video hardware acceleration backend unavailable",
                    ),
                })?;
        }
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&scratch)
            .map_err(rpc_io)?;
        let metadata = scratch.symlink_metadata().map_err(rpc_io)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(ConnectError::invalid_argument(
                "processing scratch must be owner-only",
            ));
        }
        let cache = FileCache::open(scratch.join("range-cache"), CacheLimits::default())
            .map_err(|_| ConnectError::internal("processing file cache"))?;
        Ok(Arc::new(Self {
            workspace,
            nas,
            scratch,
            tools,
            cache,
            idle: Arc::new(Semaphore::new(1)),
            stop: CancellationToken::new(),
        }))
    }
    pub fn register(self: &Arc<Self>, router: connectrpc::Router) -> connectrpc::Router {
        use api::ProcessingWorkerExt;
        Arc::new(Rpc(self.clone())).register(router)
    }
    pub async fn close(&self) -> Result<(), ConnectError> {
        self.stop.cancel();
        let _idle = self
            .idle
            .acquire()
            .await
            .map_err(|_| ConnectError::internal("processing worker stopped"))?;
        self.cache
            .close()
            .await
            .map_err(|_| ConnectError::internal("processing cache close"))
    }
    async fn run(
        &self,
        source: VideoSourceRequest,
        streams: Vec<u32>,
        stop: CancellationToken,
        send: mpsc::Sender<api::RenderFrame>,
    ) -> Result<(), ConnectError> {
        let temp = tempfile::Builder::new()
            .prefix("render-")
            .tempdir_in(&self.scratch)
            .map_err(rpc_io)?;
        let key = GetItem {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: self.workspace.clone(),
            },
            item_id: source.source_item_id.clone(),
        };
        let metadata = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(ConnectError::canceled("processing cancelled")),
            meta = self.nas.item_get_file_meta(key) => meta?,
        };
        if metadata != source.expected {
            return Err(ConnectError::failed_precondition(
                "NAS source version changed",
            ));
        }
        let manifest = Manifest {
            hash: source.expected.hash.clone(),
            size: source.expected.size,
        };
        let reader = self
            .cache
            .open_remote(manifest, self.nas.clone(), 120)
            .map_err(|_| ConnectError::unavailable("NAS Range reader"))?;
        let read = async {
            let mut output = tokio::fs::File::create_new(temp.path().join("input")).await.map_err(rpc_io)?;
            let mut offset = 0;
            while offset < source.expected.size {
                let task = reader.read_at(offset, source.expected.size, Priority::Background,
                    weft_core::CancellationToken::new())
                    .map_err(|_| ConnectError::unavailable("NAS Range admission"))?;
                let bytes = tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Err(ConnectError::canceled("processing cancelled")),
                    result = task.wait() => result.map_err(|_| ConnectError::unavailable("NAS Range read"))?,
                };
                output.write_all(bytes.as_slice()).await.map_err(rpc_io)?;
                offset += bytes.len() as u64;
            }
            output.flush().await.map_err(rpc_io)
        }.await;
        let closed = reader.close().await;
        read?;
        closed.map_err(|_| ConnectError::unavailable("NAS Range close"))?;
        let pin = CasSource {
            hash: source.expected.hash.clone(),
            version: source.expected.hash.clone(),
            size: source.expected.size,
        };
        let tools = self.tools.clone();
        let render_stop = stop.clone();
        let (temp, report) = tokio::task::spawn_blocking(move || {
            let result =
                weft_media_derive::render_remux(temp.path(), pin, streams, &tools, render_stop);
            (temp, result)
        })
        .await
        .map_err(|_| ConnectError::internal("processing task stopped"))?;
        let report = report.map_err(|error| match error {
            weft_media_derive::Error::Cancelled => ConnectError::canceled("processing cancelled"),
            _ => ConnectError::failed_precondition("paired media generation failed"),
        })?;
        let encoded =
            serde_json::to_vec(&report).map_err(|_| ConnectError::internal("render report"))?;
        let transmit = |value| async {
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(ConnectError::canceled("processing cancelled")),
                sent = send.send(frame(value)) => sent.map_err(|_| ConnectError::canceled("processing receiver closed")),
            }
        };
        transmit(api::render_frame::Value::Report(encoded)).await?;
        let mut file = tokio::fs::File::open(temp.path().join("output.mp4"))
            .await
            .map_err(rpc_io)?;
        let mut bytes = vec![0; CHUNK];
        loop {
            let count = file.read(&mut bytes).await.map_err(rpc_io)?;
            if count == 0 {
                return Ok(());
            }
            transmit(api::render_frame::Value::Data(bytes[..count].to_vec())).await?;
        }
    }
}
fn frame(value: api::render_frame::Value) -> api::RenderFrame {
    api::RenderFrame {
        value: Some(value),
        ..Default::default()
    }
}
struct Rpc(Arc<ProcessingWorker>);
impl api::ProcessingWorker for Rpc {
    async fn render(
        &self,
        cx: RequestContext,
        request: ServiceRequest<'_, api::RenderRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::RenderFrame> + Send + use<>>> {
        if cx.header("x-weft-pair").is_some() || cx.header("x-weft-remote").is_some() {
            return Err(ConnectError::permission_denied(
                "processing requests cannot be forwarded",
            ));
        }
        let req = request.to_owned_message();
        if req.workspace_id != self.0.workspace {
            return Err(ConnectError::permission_denied(
                "processing workspace mismatch",
            ));
        }
        if req.artifact != weft_media_derive::ARTIFACT {
            return Err(ConnectError::unimplemented(
                "processing recipe artifact mismatch",
            ));
        }
        let source = VideoSourceRequest {
            workspace_id: req.workspace_id,
            source_item_id: req.source_item_id,
            expected: ItemFile {
                hash: req.hash,
                size: req.size,
                media_type: req.media_type,
            },
        };
        source.validate()?;
        if req.streams.is_empty()
            || req.streams.len() > 8
            || req.streams.iter().any(|i| *i > 127)
            || req.streams.windows(2).any(|w| w[0] >= w[1])
        {
            return Err(ConnectError::invalid_argument("invalid remux streams"));
        }
        if self.0.stop.is_cancelled() {
            return Err(ConnectError::unavailable("processing worker closing"));
        }
        let permit = self
            .0
            .idle
            .clone()
            .try_acquire_owned()
            .map_err(|_| ConnectError::resource_exhausted("processing worker is occupied"))?;
        let worker = self.0.clone();
        let (tx, mut rx) = mpsc::channel(1);
        let stop = worker.stop.child_token();
        let disconnect = stop.clone().drop_guard();
        let terminal = tokio::spawn(async move {
            let _permit = permit;
            worker.run(source, req.streams, stop, tx).await
        });
        Response::stream_ok(async_stream::try_stream! {
            let _disconnect = disconnect;
            let mut tick = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    biased;
                    message = rx.recv() => match message {
                        Some(message) => yield message,
                        None => break,
                    },
                    _ = tick.tick() => yield frame(api::render_frame::Value::Heartbeat(true)),
                }
            }
            // EOF is a success only after the renderer finished successfully.
            // A graceful worker shutdown must reach the NAS as cancellation.
            terminal.await.map_err(|_| ConnectError::internal("processing worker task failed"))??;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::ErrorCode;
    use weft_media_derive::VideoHwAccel;

    #[test]
    fn open_rejects_invalid_video_hwaccel_before_creating_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let scratch = dir.path().join("must-not-be-created");
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let nas =
            Client::peer("https://127.0.0.1:19447", &cert.cert.pem(), &"a".repeat(64)).unwrap();
        let err = ProcessingWorker::open(
            "trove-test".into(),
            nas.clone(),
            scratch.clone(),
            ToolPaths {
                ffmpeg: Some(PathBuf::from("/usr/bin/ffmpeg")),
                ffprobe: Some(PathBuf::from("/usr/bin/ffprobe")),
                vips: None,
                vipsheader: None,
                video_hwaccel: VideoHwAccel::Vaapi {
                    device: PathBuf::from("relative-dri"),
                },
            },
        )
        .err()
        .expect("relative DRI device must fail closed");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(!scratch.exists());

        let unavailable = ProcessingWorker::open(
            "trove-test".into(),
            nas,
            scratch.clone(),
            ToolPaths {
                ffmpeg: Some(PathBuf::from("/nonexistent/ffmpeg")),
                ffprobe: Some(PathBuf::from("/nonexistent/ffprobe")),
                vips: None,
                vipsheader: None,
                video_hwaccel: VideoHwAccel::Vaapi {
                    device: PathBuf::from("/nonexistent/renderD128"),
                },
            },
        )
        .err()
        .expect("unavailable hardware backend must fail closed");
        assert_eq!(unavailable.code, ErrorCode::FailedPrecondition);
        assert!(!scratch.exists());
    }
}
