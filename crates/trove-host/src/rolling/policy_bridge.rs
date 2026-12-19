//! Fenced Unix-socket policy bridge between detached `TransferWorker` processes
//! and the active NAS host's `Management` `DataCallPolicy` / `ProviderHold` state.
//!
//! Before invoking `provider.read(...)`, every detached worker calls `AdmitRead`
//! so active account holds and open provider windows are enforced and dispatch
//! accounting is recorded. On provider read failure, the worker immediately calls
//! `ObserveReadFailure` so 429 / Retry-After cooldowns propagate without delay.

use super::common::{ensure_private_dir, read_frame, write_frame};
use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::UnixStream, task::JoinSet};
use tokio_util::sync::CancellationToken;
use weft_host::BoundSocket;

const MAX_RETRY_AFTER_VALUES: usize = 64;
const CUTOVER_RETRY_INTERVAL: Duration = Duration::from_millis(50);
const ADMIT_CUTOVER_TIMEOUT: Duration = Duration::from_secs(5);
const OBSERVE_CUTOVER_TIMEOUT: Duration = Duration::from_secs(2);

/// Lossless wire representation of a provider `ConnectError`, preserving EVERY
/// `Retry-After` header and trailer value and every detail type URL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SerializedConnectError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retry_after: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<String>,
}

impl SerializedConnectError {
    /// Capture code, message, ALL `Retry-After` response headers + trailers, and
    /// all error detail type URLs from `rpc`.
    pub fn from_connect_error(rpc: &ConnectError) -> Self {
        Self {
            code: rpc.code.as_str().to_owned(),
            message: rpc.message.clone().unwrap_or_else(|| rpc.to_string()),
            retry_after: extract_all_retry_after(rpc),
            details: rpc.details.iter().map(|d| d.type_url.clone()).collect(),
        }
    }

    /// Reconstruct a `ConnectError` replaying EVERY `Retry-After` value as
    /// trailers so `trove-management` computes the true clock-aware maximum.
    pub fn to_connect_error(&self) -> ConnectError {
        let mut rpc = ConnectError::new(parse_error_code(&self.code), self.message.clone());
        for value in &self.retry_after {
            if let Ok(header_val) = value.parse() {
                rpc.trailers_mut().append("retry-after", header_val);
            }
        }
        for type_url in &self.details {
            rpc = rpc.with_detail(ErrorDetail {
                type_url: type_url.clone(),
                value: None,
                debug: None,
            });
        }
        rpc
    }
}

/// Extract ALL non-empty `Retry-After` values across both response headers and
/// trailers (never dropping secondary values that may carry longer waits).
pub fn extract_all_retry_after(rpc: &ConnectError) -> Vec<String> {
    [rpc.response_headers(), rpc.trailers()]
        .into_iter()
        .flat_map(|headers| headers.get_all("retry-after"))
        .filter_map(|value| value.to_str().ok().map(str::trim))
        .filter(|value| !value.is_empty())
        .take(MAX_RETRY_AFTER_VALUES)
        .map(str::to_owned)
        .collect()
}

pub fn parse_error_code(code: &str) -> ErrorCode {
    match code {
        "canceled" => ErrorCode::Canceled,
        "unknown" => ErrorCode::Unknown,
        "invalid_argument" => ErrorCode::InvalidArgument,
        "deadline_exceeded" => ErrorCode::DeadlineExceeded,
        "not_found" => ErrorCode::NotFound,
        "already_exists" => ErrorCode::AlreadyExists,
        "permission_denied" => ErrorCode::PermissionDenied,
        "resource_exhausted" => ErrorCode::ResourceExhausted,
        "failed_precondition" => ErrorCode::FailedPrecondition,
        "aborted" => ErrorCode::Aborted,
        "out_of_range" => ErrorCode::OutOfRange,
        "unimplemented" => ErrorCode::Unimplemented,
        "internal" => ErrorCode::Internal,
        "unavailable" => ErrorCode::Unavailable,
        "data_loss" => ErrorCode::DataLoss,
        "unauthenticated" => ErrorCode::Unauthenticated,
        _ => ErrorCode::Unavailable,
    }
}

/// Length-prefixed JSON RPC request handled by the active NAS host's `PolicyBridge`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PolicyBridgeRequest {
    AdmitRead {
        epoch: u64,
        #[serde(default)]
        account_id: Option<String>,
        provider_id: String,
        branch_id: String,
        transfer_id: String,
    },
    ObserveReadFailure {
        epoch: u64,
        #[serde(default)]
        account_id: Option<String>,
        provider_id: String,
        branch_id: String,
        transfer_id: String,
        error: SerializedConnectError,
    },
}

/// Length-prefixed JSON RPC response returned by `PolicyBridge`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PolicyBridgeResponse {
    Admitted,
    Observed,
    Denied { error: SerializedConnectError },
    Fenced { message: String },
}

/// Host-side policy bridge handler invoked by [`PolicyBridgeServer`].
pub trait PolicyBridgeHandler: Send + Sync + 'static {
    fn handle(&self, request: PolicyBridgeRequest) -> BoxFuture<'_, PolicyBridgeResponse>;
}

/// Unix domain socket server exposing the fenced `PolicyBridge` on the active NAS host.
pub struct PolicyBridgeServer;

impl PolicyBridgeServer {
    /// Bind `socket_path` (`0600`) and return a serving future driven until `stop` is cancelled.
    pub fn bind(
        socket_path: impl AsRef<Path>,
        handler: Arc<dyn PolicyBridgeHandler>,
        stop: CancellationToken,
    ) -> io::Result<tokio::task::JoinHandle<io::Result<()>>> {
        let socket_path = socket_path.as_ref();
        if let Some(parent) = socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            ensure_private_dir(parent)?;
        }
        let (bound, listener) = BoundSocket::bind(socket_path)?;
        Ok(tokio::spawn(async move {
            let _bound = bound;
            serve_listener(listener, handler, stop).await
        }))
    }
}

async fn serve_listener(
    listener: tokio::net::UnixListener,
    handler: Arc<dyn PolicyBridgeHandler>,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let handler = handler.clone();
                let conn_stop = stop.clone();
                connections.spawn(async move {
                    handle_connection(stream, handler, conn_stop).await;
                });
            }
        }
    }
    drop(listener);
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    Ok(())
}

async fn handle_connection(
    mut stream: UnixStream,
    handler: Arc<dyn PolicyBridgeHandler>,
    stop: CancellationToken,
) {
    loop {
        let request = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = read_frame::<PolicyBridgeRequest>(&mut stream) => {
                match frame {
                    Ok(Some(req)) => req,
                    Ok(None) | Err(_) => break,
                }
            }
        };
        let response = handler.handle(request).await;
        if write_frame(&mut stream, &response).await.is_err() {
            break;
        }
    }
}

/// Client used by detached transfer workers to query the active NAS host's
/// `PolicyBridge`, dynamically resolving the active slot socket across cutovers.
#[derive(Clone, Debug)]
pub struct PolicyBridgeClient {
    direct_socket: Option<PathBuf>,
    slots_dir: Option<PathBuf>,
}

#[derive(Deserialize)]
struct CommittedSlotFile {
    active_slot: String,
}

impl PolicyBridgeClient {
    pub fn new(direct_socket: Option<PathBuf>, slots_dir: Option<PathBuf>) -> Option<Self> {
        if direct_socket.is_none() && slots_dir.is_none() {
            return None;
        }
        Some(Self {
            direct_socket,
            slots_dir,
        })
    }

    fn candidate_sockets(&self) -> Vec<PathBuf> {
        let mut out = Vec::new();
        if let Some(sock) = &self.direct_socket {
            out.push(sock.clone());
        }
        if let Some(slots_dir) = &self.slots_dir {
            let committed_path = slots_dir.join("committed-slot.json");
            if let Ok(meta) = fs::symlink_metadata(&committed_path)
                && meta.is_file()
                && !meta.file_type().is_symlink()
                && let Ok(bytes) = fs::read(&committed_path)
                && let Ok(committed) = serde_json::from_slice::<CommittedSlotFile>(&bytes)
                && matches!(committed.active_slot.as_str(), "blue" | "green" | "primary")
            {
                let slot_sock = slots_dir
                    .join(committed.active_slot)
                    .join("policy-bridge.sock");
                if !out.contains(&slot_sock) {
                    out.push(slot_sock);
                }
            }
            let shared_sock = slots_dir.join("policy-bridge.sock");
            if !out.contains(&shared_sock) {
                out.push(shared_sock);
            }
        }
        out
    }

    async fn call_once(&self, request: &PolicyBridgeRequest) -> io::Result<PolicyBridgeResponse> {
        let candidates = self.candidate_sockets();
        let mut last_err = None;
        for sock in candidates {
            match UnixStream::connect(&sock).await {
                Ok(mut stream) => {
                    write_frame(&mut stream, request).await?;
                    let response: PolicyBridgeResponse =
                        read_frame(&mut stream).await?.ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "policy bridge closed before reply",
                            )
                        })?;
                    return Ok(response);
                }
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "no policy bridge socket configured")
        }))
    }

    /// Request provider read admission from the active host, retrying briefly
    /// across transient host cutover reconnects and failing closed on denial,
    /// persistent fencing, or unavailability.
    pub async fn admit_read<F>(
        &self,
        mut current_epoch: F,
        account_id: Option<&str>,
        provider_id: &str,
        branch_id: &str,
        transfer_id: &str,
        cancel: &CancellationToken,
    ) -> Result<(), PolicyBridgeCallError>
    where
        F: FnMut() -> u64,
    {
        let deadline = Instant::now() + ADMIT_CUTOVER_TIMEOUT;
        loop {
            if cancel.is_cancelled() {
                return Err(PolicyBridgeCallError::Cancelled);
            }
            let epoch = current_epoch();
            let req = PolicyBridgeRequest::AdmitRead {
                epoch,
                account_id: account_id.map(str::to_owned),
                provider_id: provider_id.to_owned(),
                branch_id: branch_id.to_owned(),
                transfer_id: transfer_id.to_owned(),
            };
            match self.call_once(&req).await {
                Ok(PolicyBridgeResponse::Admitted) => return Ok(()),
                Ok(PolicyBridgeResponse::Observed) => {
                    return Err(PolicyBridgeCallError::Unavailable(
                        "unexpected policy bridge response to AdmitRead".into(),
                    ));
                }
                Ok(PolicyBridgeResponse::Denied { error }) => {
                    return Err(PolicyBridgeCallError::Denied(error));
                }
                Ok(PolicyBridgeResponse::Fenced { message }) => {
                    if Instant::now() >= deadline {
                        return Err(PolicyBridgeCallError::Fenced {
                            epoch,
                            message,
                        });
                    }
                }
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(PolicyBridgeCallError::Unavailable(format!(
                            "policy bridge unreachable: {err}"
                        )));
                    }
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(PolicyBridgeCallError::Cancelled),
                _ = tokio::time::sleep(CUTOVER_RETRY_INTERVAL) => {}
            }
        }
    }

    /// Report a provider read failure immediately to the active host's `DataCallPolicy`.
    #[allow(clippy::too_many_arguments)]
    pub async fn observe_read_failure<F>(
        &self,
        mut current_epoch: F,
        account_id: Option<&str>,
        provider_id: &str,
        branch_id: &str,
        transfer_id: &str,
        error: SerializedConnectError,
        cancel: &CancellationToken,
    ) -> Result<(), PolicyBridgeCallError>
    where
        F: FnMut() -> u64,
    {
        let deadline = Instant::now() + OBSERVE_CUTOVER_TIMEOUT;
        loop {
            if cancel.is_cancelled() {
                return Err(PolicyBridgeCallError::Cancelled);
            }
            let epoch = current_epoch();
            let req = PolicyBridgeRequest::ObserveReadFailure {
                epoch,
                account_id: account_id.map(str::to_owned),
                provider_id: provider_id.to_owned(),
                branch_id: branch_id.to_owned(),
                transfer_id: transfer_id.to_owned(),
                error: error.clone(),
            };
            match self.call_once(&req).await {
                Ok(PolicyBridgeResponse::Observed) => return Ok(()),
                Ok(PolicyBridgeResponse::Admitted) => return Ok(()),
                Ok(PolicyBridgeResponse::Denied { error }) => {
                    return Err(PolicyBridgeCallError::Denied(error));
                }
                Ok(PolicyBridgeResponse::Fenced { message }) => {
                    if Instant::now() >= deadline {
                        return Err(PolicyBridgeCallError::Fenced { epoch, message });
                    }
                }
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(PolicyBridgeCallError::Unavailable(format!(
                            "policy bridge unreachable: {err}"
                        )));
                    }
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(PolicyBridgeCallError::Cancelled),
                _ = tokio::time::sleep(CUTOVER_RETRY_INTERVAL) => {}
            }
        }
    }
}

#[derive(Debug)]
pub enum PolicyBridgeCallError {
    Denied(SerializedConnectError),
    Fenced { epoch: u64, message: String },
    Unavailable(String),
    Cancelled,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct RecordingHandler {
        admit_resp: Mutex<PolicyBridgeResponse>,
        observed: Mutex<Vec<PolicyBridgeRequest>>,
    }

    impl PolicyBridgeHandler for RecordingHandler {
        fn handle(&self, request: PolicyBridgeRequest) -> BoxFuture<'_, PolicyBridgeResponse> {
            self.observed.lock().unwrap().push(request.clone());
            let resp = match request {
                PolicyBridgeRequest::AdmitRead { .. } => self.admit_resp.lock().unwrap().clone(),
                PolicyBridgeRequest::ObserveReadFailure { .. } => PolicyBridgeResponse::Observed,
            };
            Box::pin(async move { resp })
        }
    }

    #[test]
    fn serialized_connect_error_preserves_all_retry_after_headers_and_trailers() {
        let mut rpc = ConnectError::resource_exhausted("rate limited");
        rpc.response_headers_mut()
            .append("retry-after", "5".parse().unwrap());
        rpc.response_headers_mut()
            .append("retry-after", "120".parse().unwrap());
        rpc.trailers_mut()
            .append("retry-after", "3600".parse().unwrap());
        rpc.trailers_mut().append(
            "retry-after",
            "Sun, 20 Dec 2026 03:00:00 GMT".parse().unwrap(),
        );

        let serialized = SerializedConnectError::from_connect_error(&rpc);
        assert_eq!(
            serialized.retry_after,
            vec![
                "5".to_owned(),
                "120".to_owned(),
                "3600".to_owned(),
                "Sun, 20 Dec 2026 03:00:00 GMT".to_owned(),
            ]
        );

        let restored = serialized.to_connect_error();
        let all: Vec<String> = restored
            .trailers()
            .get_all("retry-after")
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(all, serialized.retry_after);
    }

    #[tokio::test]
    async fn policy_bridge_enforces_denial_and_observes_failures_over_uds() {
        let dir = tempfile::tempdir().unwrap();
        let sock_dir = dir.path().join("bridge");
        ensure_private_dir(&sock_dir).unwrap();
        let sock = sock_dir.join("policy-bridge.sock");
        let stop = CancellationToken::new();

        let mut hold_err = ConnectError::resource_exhausted("provider wait in effect");
        hold_err
            .response_headers_mut()
            .append("retry-after", "600".parse().unwrap());

        let handler = Arc::new(RecordingHandler {
            admit_resp: Mutex::new(PolicyBridgeResponse::Admitted),
            observed: Mutex::new(Vec::new()),
        });
        let server = PolicyBridgeServer::bind(&sock, handler.clone(), stop.clone()).unwrap();

        let client = PolicyBridgeClient::new(Some(sock.clone()), None).unwrap();
        let cancel = CancellationToken::new();

        client
            .admit_read(|| 3, Some("acc-1"), "prov-a", "ws-1", "xfer-1", &cancel)
            .await
            .unwrap();

        *handler.admit_resp.lock().unwrap() = PolicyBridgeResponse::Denied {
            error: SerializedConnectError::from_connect_error(&hold_err),
        };
        let denied = client
            .admit_read(|| 3, Some("acc-1"), "prov-a", "ws-1", "xfer-2", &cancel)
            .await
            .unwrap_err();
        match denied {
            PolicyBridgeCallError::Denied(err) => {
                assert_eq!(err.code, "resource_exhausted");
                assert_eq!(err.retry_after, vec!["600".to_owned()]);
            }
            other => panic!("expected Denied, got {other:?}"),
        }

        let fail_err = SerializedConnectError {
            code: "resource_exhausted".into(),
            message: "429".into(),
            retry_after: vec!["15".into(), "900".into()],
            details: Vec::new(),
        };
        client
            .observe_read_failure(
                || 3,
                Some("acc-1"),
                "prov-a",
                "ws-1",
                "xfer-1",
                fail_err.clone(),
                &cancel,
            )
            .await
            .unwrap();

        assert_eq!(handler.observed.lock().unwrap().len(), 3);
        stop.cancel();
        server.await.unwrap().unwrap();
    }
}
