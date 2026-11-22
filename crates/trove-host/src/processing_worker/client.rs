use super::*;
use std::sync::Mutex;
use tokio::{sync::Semaphore, time::Instant};
use weft_core::ErrorCode;

/// A NAS offers one render at a time to its paired Mac. After a transport
/// failure, other placements can immediately use the local queue while the
/// next probe is deferred for one heartbeat deadline.
pub(crate) struct ProcessingPeer {
    client: Client,
    idle: Semaphore,
    retry_after: Mutex<Option<Instant>>,
}
impl ProcessingPeer {
    pub(crate) fn new(client: Client) -> Self {
        Self {
            client,
            idle: Semaphore::new(1),
            retry_after: Mutex::default(),
        }
    }
}

pub(crate) struct Candidate {
    pub report: DerivationReport,
    pub directory: PathBuf,
}
impl Candidate {
    pub async fn load(
        directory: &Path,
        source: &VideoSourceRequest,
        streams: &[u32],
    ) -> Result<Option<Self>, ConnectError> {
        let report_path = directory.join("report.json");
        let mut file = match tokio::fs::File::open(report_path).await {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(rpc_io(e)),
        };
        let mut data = Vec::new();
        (&mut file)
            .take(16385)
            .read_to_end(&mut data)
            .await
            .map_err(rpc_io)?;
        if data.len() > 16384 {
            return Err(ConnectError::data_loss("render report is too large"));
        }
        let report: DerivationReport =
            serde_json::from_slice(&data).map_err(|_| ConnectError::data_loss("render report"))?;
        check_report(&report, source, streams)?;
        if tokio::fs::metadata(directory.join("output.mp4"))
            .await
            .map_err(rpc_io)?
            .len()
            != report.output_size
        {
            return Err(ConnectError::data_loss("rendered file size"));
        }
        Ok(Some(Self {
            report,
            directory: directory.to_owned(),
        }))
    }

    /// A paired machine must be idle to accept the render. No NAS CAS object
    /// exists until a complete response passes both size and checksum checks.
    pub async fn receive(
        peer: &ProcessingPeer,
        directory: &Path,
        source: &VideoSourceRequest,
        streams: &[u32],
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<Option<Self>, ConnectError> {
        let Ok(_slot) = peer.idle.try_acquire() else {
            return Ok(None);
        };
        if peer
            .retry_after
            .lock()
            .expect("processing peer state")
            .is_some_and(|at| Instant::now() < at)
        {
            return Ok(None);
        }
        let (transport, config) = peer
            .client
            .connection()
            .ok_or_else(|| ConnectError::invalid_argument("processing Pair is not remote"))?;
        let rpc = api::ProcessingWorkerClient::new(transport, config);
        let req = api::RenderRequest {
            workspace_id: source.workspace_id.clone(),
            source_item_id: source.source_item_id.clone(),
            hash: source.expected.hash.clone(),
            size: source.expected.size,
            media_type: source.expected.media_type.clone(),
            streams: streams.to_vec(),
            artifact: weft_media_derive::ARTIFACT.into(),
            ..Default::default()
        };
        let transfer = async {
            let mut frames = tokio::time::timeout(Duration::from_secs(3), rpc.render(req))
                .await
                .map_err(|_| ConnectError::deadline_exceeded("processing admission deadline"))?
                .map_err(peer_error)?;
            let root = directory
                .parent()
                .ok_or_else(|| ConnectError::invalid_argument("processing scratch root"))?;
            tokio::fs::create_dir_all(root).await.map_err(rpc_io)?;
            let temp = tempfile::Builder::new()
                .prefix(".receiving-")
                .tempdir_in(root)
                .map_err(rpc_io)?;
            let mut file = tokio::fs::File::create_new(temp.path().join("output.mp4"))
                .await
                .map_err(rpc_io)?;
            let mut report: Option<DerivationReport> = None;
            let mut total = 0u64;
            let mut hash = blake3::Hasher::new();
            while let Some(frame) = tokio::time::timeout(PEER_DEADLINE, frames.message())
                .await
                .map_err(|_| ConnectError::deadline_exceeded("processing peer stopped responding"))?
                .map_err(peer_error)?
            {
                match frame.to_owned_message().value {
                    Some(api::render_frame::Value::Heartbeat(true)) => {}
                    Some(api::render_frame::Value::Report(bytes))
                        if report.is_none() && bytes.len() <= 16384 =>
                    {
                        let value = serde_json::from_slice(&bytes)
                            .map_err(|_| ConnectError::data_loss("render report"))?;
                        check_report(&value, source, streams)?;
                        report = Some(value);
                        let mut meta = tokio::fs::File::create_new(temp.path().join("report.json"))
                            .await
                            .map_err(rpc_io)?;
                        meta.write_all(&bytes).await.map_err(rpc_io)?;
                        meta.sync_all().await.map_err(rpc_io)?;
                    }
                    Some(api::render_frame::Value::Data(bytes))
                        if !bytes.is_empty()
                            && bytes.len() <= CHUNK
                            && report
                                .as_ref()
                                .is_some_and(|r| total + bytes.len() as u64 <= r.output_size) =>
                    {
                        file.write_all(&bytes).await.map_err(rpc_io)?;
                        hash.update(&bytes);
                        total += bytes.len() as u64;
                    }
                    _ => return Err(ConnectError::data_loss("processing stream order or bounds")),
                }
            }
            let report =
                report.ok_or_else(|| ConnectError::data_loss("missing processing report"))?;
            if total != report.output_size
                || hash.finalize().to_hex().as_str() != report.output_hash
            {
                return Err(ConnectError::data_loss("processing output digest"));
            }
            file.sync_all().await.map_err(rpc_io)?;
            tokio::fs::File::open(temp.path())
                .await
                .map_err(rpc_io)?
                .sync_all()
                .await
                .map_err(rpc_io)?;
            tokio::fs::rename(temp.path(), directory)
                .await
                .map_err(rpc_io)?;
            tokio::fs::File::open(root)
                .await
                .map_err(rpc_io)?
                .sync_all()
                .await
                .map_err(rpc_io)?;
            Ok(Self {
                report,
                directory: directory.to_owned(),
            })
        };
        let result = tokio::select! {biased;
            _=cancel.cancelled()=>return Err(ConnectError::canceled("processing cancelled")),
            _=shutdown.cancelled()=>return Err(ConnectError::canceled("processing host closing")),
            result=transfer=>result,
        };
        match result {
            Ok(candidate) => Ok(Some(candidate)),
            Err(e) if matches!(e.code, ErrorCode::Unavailable | ErrorCode::DeadlineExceeded) => {
                *peer.retry_after.lock().expect("processing peer state") =
                    Some(Instant::now() + PEER_DEADLINE);
                Ok(None)
            }
            Err(e)
                if matches!(
                    e.code,
                    ErrorCode::ResourceExhausted | ErrorCode::Unimplemented | ErrorCode::Canceled
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
}

/// Connect reports a body read failure on a reset HTTP/2 stream as Internal.
/// A remote execution failure can also be retried on the original NAS. Only
/// wire errors pass through here. Local storage and integrity errors retain
/// their original classification.
fn peer_error(error: ConnectError) -> ConnectError {
    match error.code {
        ErrorCode::Internal | ErrorCode::Unknown => {
            ConnectError::unavailable("paired processing interrupted")
        }
        _ => error,
    }
}
