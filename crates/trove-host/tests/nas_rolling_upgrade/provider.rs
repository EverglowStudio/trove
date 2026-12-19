//! Real `weft-plugin-sdk` self-exec provider streaming bytes from a local HTTP/1.1 source URL.
//!
//! Supports:
//! - Streaming arbitrarily large payloads (including 2 GiB) over 1 TCP connection in
//!   `<= MAX_CHUNK_BYTES` (256 KiB) `ReadFrame`s with constant O(256 KiB) memory.
//! - Subscription discovery (`PublicIdentity`, `creator/...`) with valid Catalog v4 metadata.
//! - Explicit 429 / `Retry-After` rate-limit mode (`ROLLING_PROVIDER_MODE=rate_limit_429`)
//!   for testing `ProviderHold` + `ProviderWindow` persistence across host cutovers.

use serde_json::json;
use std::{
    fs,
    io::Write as _,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixListener},
};
use trove_core::library::{
    catalog::{
        SubscriptionInitialWindowKind, SubscriptionKind, SubscriptionVideoQuality,
    },
    views::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
    },
};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, CancellationToken, ConnectError, DiscoverRequest,
    DiscoveryFrame, DiscoveryStream, MAX_CHUNK_BYTES, Manifest, PROTOCOL_VERSION, Plugin,
    PluginStream, ReadFrame, ReadRequest, Server, Target,
};

pub const PROVIDER_ID: &str = "rolling.fixture";
pub const PROVIDER_ARTIFACT_V1: &str = "rolling-v1";
pub const S1_SUB_TARGET: &str = "creator/s1-history";
pub const S1_FILE_ID: &str = "s1-large";
pub const S2_SUB_TARGET: &str = "creator/s2-ordinary";
pub const S2_FILE_ID: &str = "s2-ordinary-file";
pub const T2_SUB_TARGET: &str = "creator/t2-reupgrade";
pub const T2_FILE_ID: &str = "t2-reupgrade";
pub const RATE_LIMIT_SUB_TARGET: &str = "creator/rate-limited";
pub const EXTERNAL_FORMAT_NAME: &str = "rolling.external.v1";

pub fn external_format() -> trove_integration_protocol::Format {
    trove_integration_protocol::Format {
        name: EXTERNAL_FORMAT_NAME.into(),
        version: 1,
    }
}

struct RollingProvider {
    plugin_id: String,
    artifact: String,
    source_url: String,
    s1_bytes: u64,
    s2_bytes: u64,
    t2_bytes: u64,
    mode: String,
    dispatch_log: Option<PathBuf>,
}

impl RollingProvider {
    fn metadata_bytes(&self) -> Vec<u8> {
        let meta = ProviderManifestMetadata {
            view: None,
            discovery_stats: false,
            diagnostics: Vec::new(),
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/".into()),
                    initial_windows: vec![
                        SubscriptionInitialWindowKind::CurrentMonth,
                        SubscriptionInitialWindowKind::CurrentYear,
                        SubscriptionInitialWindowKind::Since,
                        SubscriptionInitialWindowKind::All,
                        SubscriptionInitialWindowKind::HeadOnly,
                    ],
                    default_initial_window: None,
                    video_qualities: vec![
                        SubscriptionVideoQuality::Best,
                        SubscriptionVideoQuality::All,
                    ],
                    filter_rebind: true,
                    author_username: true,
                    retry_scan: false,
                    continuous_history: true,
                    history_target: true,
                }],
            }),
        };
        serde_json::to_vec(&meta).expect("serialize provider manifest metadata")
    }

    fn s1_file_target(&self) -> Target {
        let metadata = json!({
            "author": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": S1_SUB_TARGET
                }
            },
            "work": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": "s1-large-work"
                },
                "title": "S1 Large Rolling Transfer"
            },
            "media": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": S1_FILE_ID
                },
                "name": "s1-large.bin",
                "kind": "file"
            }
        });
        Target {
            id: S1_FILE_ID.into(),
            display_name: "s1-large.bin".into(),
            size: Some(self.s1_bytes),
            version: "v1".into(),
            directory: false,
            public_metadata: serde_json::to_vec(&metadata).expect("serialize s1 metadata"),
            ..Default::default()
        }
    }

    fn t2_file_target(&self) -> Target {
        let metadata = json!({
            "author": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": T2_SUB_TARGET
                }
            },
            "work": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": "t2-reupgrade-work"
                },
                "title": "T2 Re-Upgrade Subscription Work"
            },
            "media": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": T2_FILE_ID
                },
                "name": "t2-reupgrade.bin",
                "kind": "file"
            }
        });
        Target {
            id: T2_FILE_ID.into(),
            display_name: "t2-reupgrade.bin".into(),
            size: Some(self.t2_bytes),
            version: "v1".into(),
            directory: false,
            public_metadata: serde_json::to_vec(&metadata).expect("serialize t2 metadata"),
            ..Default::default()
        }
    }

    fn s2_file_target(&self) -> Target {
        let metadata = json!({
            "author": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": S2_SUB_TARGET
                }
            },
            "work": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": "s2-ordinary-work"
                },
                "title": "S2 Ordinary Incremental Work"
            },
            "media": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": S2_FILE_ID
                },
                "name": "s2-ordinary.bin",
                "kind": "file"
            }
        });
        Target {
            id: S2_FILE_ID.into(),
            display_name: "s2-ordinary.bin".into(),
            size: Some(self.s2_bytes),
            version: "v1".into(),
            directory: false,
            public_metadata: serde_json::to_vec(&metadata).expect("serialize s2 metadata"),
            ..Default::default()
        }
    }
}

impl Plugin for RollingProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: self.artifact.clone(),
            capabilities: vec!["discover".into(), "read".into(), "action".into()],
            metadata: self.metadata_bytes(),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        if self.mode == "rate_limit_429"
            || (!request.describe_only && request.target == RATE_LIMIT_SUB_TARGET)
        {
            if request.describe_only {
                let entry = Target {
                    id: request.target.clone(),
                    display_name: "Rate Limited Creator".into(),
                    directory: true,
                    version: "v1".into(),
                    ..Default::default()
                };
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    ..Default::default()
                };
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            let mut err = ConnectError::resource_exhausted("upstream 429 rate limited");
            err.trailers_mut()
                .append("retry-after", "180".parse().expect("retry-after header"));
            return Err(err);
        }

        if request.target == S1_FILE_ID {
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(self.s1_file_target()).into(),
                ..Default::default()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }

        if request.describe_only && request.target == S2_FILE_ID {
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(self.s2_file_target()).into(),
                ..Default::default()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }

        if request.describe_only && request.target == T2_FILE_ID {
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(self.t2_file_target()).into(),
                ..Default::default()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }

        let entry = Target {
            id: request.target.clone(),
            display_name: format!("Creator {}", request.target.replace('/', "-")),
            directory: true,
            version: "v1".into(),
            ..Default::default()
        };
        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(entry).into(),
            ..Default::default()
        };
        if !request.describe_only {
            if request.target == S2_SUB_TARGET {
                frame.targets.push(self.s2_file_target());
                frame.candidate_checkpoint = b"cp-s2-v1".to_vec();
            } else if request.target == T2_SUB_TARGET {
                frame.targets.push(self.t2_file_target());
                frame.candidate_checkpoint = b"cp-t2-v1".to_vec();
            } else {
                frame.candidate_checkpoint = b"cp-generic-v1".to_vec();
            }
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let url_str = if !request.context.is_empty()
            && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&request.context)
            && let Some(u) = val.get("url").and_then(|v| v.as_str())
        {
            u.to_owned()
        } else {
            format!(
                "{}/file/{}",
                self.source_url.trim_end_matches('/'),
                request.target.id
            )
        };

        let parsed = url::Url::parse(&url_str)
            .map_err(|e| ConnectError::invalid_argument(format!("invalid source URL: {e}")))?;
        let host = parsed
            .host_str()
            .ok_or_else(|| ConnectError::invalid_argument("source URL missing host"))?
            .to_owned();
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| ConnectError::invalid_argument("source URL missing port"))?;
        let mut path_and_query = parsed.path().to_owned();
        if let Some(q) = parsed.query() {
            path_and_query.push('?');
            path_and_query.push_str(q);
        }

        let offset_req = request.offset;
        let length_req = request.length;
        let invocation = call.invocation.clone();
        let cancelled = call.cancelled.clone();

        let stream = async_stream::try_stream! {
            let mut tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|e| ConnectError::unavailable(format!("connect HTTP source failed: {e}")))?;
            let _ = tcp.set_nodelay(true);

            let range_line = match (offset_req, length_req) {
                (0, None) => String::new(),
                (off, None) => format!("Range: bytes={off}-\r\n"),
                (off, Some(len)) if len > 0 => format!("Range: bytes={off}-{}\r\n", off + len - 1),
                _ => String::new(),
            };
            let req_text = format!(
                "GET {path_and_query} HTTP/1.1\r\nHost: {host}:{port}\r\n{range_line}Connection: close\r\n\r\n"
            );
            tcp.write_all(req_text.as_bytes())
                .await
                .map_err(|e| ConnectError::unavailable(format!("write HTTP GET failed: {e}")))?;

            let mut reader = BufReader::with_capacity(MAX_CHUNK_BYTES, tcp);
            let mut status_line = String::new();
            reader
                .read_line(&mut status_line)
                .await
                .map_err(|e| ConnectError::unavailable(format!("read HTTP status failed: {e}")))?;
            let status_code: u16 = status_line
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| ConnectError::unavailable(format!("malformed HTTP status: {status_line}")))?;
            if status_code != 200 && status_code != 206 {
                Err(ConnectError::unavailable(format!("unexpected HTTP status {status_code}")))?;
            }

            let mut content_length: Option<u64> = None;
            loop {
                let mut line = String::new();
                let n = reader
                    .read_line(&mut line)
                    .await
                    .map_err(|e| ConnectError::unavailable(format!("read HTTP header failed: {e}")))?;
                if n == 0 || line == "\r\n" || line == "\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_length = v.trim().parse().ok();
                }
            }

            let mut buf = vec![0u8; MAX_CHUNK_BYTES];
            let mut seq = 0u64;
            let mut offset = offset_req;
            let mut remaining = content_length;

            loop {
                let want = match remaining {
                    Some(0) => break,
                    Some(r) => (r as usize).min(MAX_CHUNK_BYTES),
                    None => MAX_CHUNK_BYTES,
                };
                let read_res = tokio::select! {
                    biased;
                    _ = cancelled.cancelled() => {
                        Err(ConnectError::canceled("provider read cancelled"))
                    }
                    res = reader.read(&mut buf[..want]) => {
                        res.map_err(|e| ConnectError::unavailable(format!("read HTTP body failed: {e}")))
                    }
                };
                let n = read_res?;
                if n == 0 {
                    break;
                }
                seq += 1;
                let frame_offset = offset;
                offset += n as u64;
                if let Some(r) = remaining.as_mut() {
                    *r = r.saturating_sub(n as u64);
                }
                yield ReadFrame {
                    invocation: Some(invocation.clone()).into(),
                    sequence: seq,
                    offset: frame_offset,
                    data: buf[..n].to_vec(),
                    ..Default::default()
                };
            }

            seq += 1;
            yield ReadFrame {
                invocation: Some(invocation).into(),
                sequence: seq,
                offset,
                complete: true,
                ..Default::default()
            };
        };

        Ok(Box::pin(stream))
    }
}

impl trove_integration_sdk::Integration for RollingProvider {
    fn descriptor(&self) -> trove_integration_protocol::Descriptor {
        let fmt = external_format();
        trove_integration_protocol::Descriptor {
            version: trove_integration_protocol::VERSION,
            provider: trove_integration_protocol::ProviderIdentity {
                provider_id: self.plugin_id.clone(),
                artifact: self.artifact.clone(),
            },
            identity_format: fmt.clone(),
            account_format: fmt.clone(),
            capabilities: vec![trove_integration_protocol::CapabilitySpec::ExternalOperation {
                version: 1,
                formats: vec![fmt.clone()],
                reference_formats: vec![fmt],
            }],
        }
    }

    async fn quote(
        &self,
        _call: Call,
        request: trove_integration_protocol::QuoteRequest,
        _context: Vec<u8>,
    ) -> Result<trove_integration_protocol::QuoteResponse, ConnectError> {
        use trove_integration_protocol as p;
        let fmt = external_format();
        let scope = p::binding_digest(&request.execution.binding)
            .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        let req_material = p::Material::new(fmt.clone(), scope, b"paid-op-request".to_vec())
            .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        let conf_material = p::Material::new(fmt, scope, b"paid-op-terms".to_vec())
            .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        let proposal = p::QuoteProposal {
            binding_digest: scope,
            operation: request.operation,
            operation_revision: request.operation_revision,
            quote_id: uuid::Uuid::now_v7(),
            selection_digest: p::digest(&request.selection)
                .map_err(|e| ConnectError::internal(e.to_string()))?,
            request_digest: p::digest(&req_material)
                .map_err(|e| ConnectError::internal(e.to_string()))?,
            request: req_material,
            confirmation: conf_material,
            previous_confirmation: request
                .previous_confirmation
                .as_ref()
                .map(p::digest)
                .transpose()
                .map_err(|e| ConnectError::internal(e.to_string()))?,
        };
        Ok(p::QuoteResponse { proposal })
    }

    async fn dispatch(
        &self,
        call: Call,
        request: trove_integration_protocol::DispatchRequest,
        _context: Vec<u8>,
    ) -> Result<trove_integration_protocol::DispatchResponse, ConnectError> {
        if let Some(log_path) = &self.dispatch_log
            && let Ok(mut f) = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(log_path)
        {
            let _ = writeln!(f, "{}", request.dispatch.fence_id);
            let _ = f.flush();
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(60), call.cancelled.cancelled())
            .await;
        Err(ConnectError::canceled("paid dispatch interrupted by cutover"))
    }
}

/// Entrypoint for the self-exec `rolling_provider` subprocess.
pub async fn run_provider_process() {
    let plugin_id =
        std::env::var("ROLLING_PROVIDER_ID").unwrap_or_else(|_| PROVIDER_ID.to_owned());
    let artifact = std::env::var("ROLLING_PROVIDER_ARTIFACT")
        .unwrap_or_else(|_| PROVIDER_ARTIFACT_V1.to_owned());
    let source_url =
        std::env::var("ROLLING_SOURCE_URL").expect("ROLLING_SOURCE_URL required for provider");
    let s1_bytes: u64 = std::env::var("ROLLING_S1_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32 * 1024 * 1024);
    let s2_bytes: u64 = std::env::var("ROLLING_S2_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2 * 1024 * 1024);
    let t2_bytes: u64 = std::env::var("ROLLING_T2_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8 * 1024 * 1024);
    let mode = std::env::var("ROLLING_PROVIDER_MODE").unwrap_or_else(|_| "normal".to_owned());
    let dispatch_log = std::env::var_os("ROLLING_PROVIDER_DISPATCH_LOG").map(PathBuf::from);

    let socket_path =
        std::env::var_os("WEFT_PLUGIN_SOCKET").expect("WEFT_PLUGIN_SOCKET required for provider");
    let listener = UnixListener::bind(socket_path).expect("bind WEFT_PLUGIN_SOCKET");
    let provider = RollingProvider {
        plugin_id,
        artifact,
        source_url,
        s1_bytes,
        s2_bytes,
        t2_bytes,
        mode,
        dispatch_log,
    };
    Server::new(provider)
        .expect("build rolling provider server")
        .serve(listener, CancellationToken::new())
        .await
        .expect("serve rolling provider");
}

/// Create an owner-only executable wrapper script launching `rolling_provider` from the current test binary.
pub fn write_provider_wrapper(dir: &Path, filename: &str) -> PathBuf {
    let exe = std::env::current_exe().expect("current test executable");
    let escaped = exe.to_str().expect("utf8 exe").replace('\'', "'\\''");
    let script = format!(
        "#!/bin/sh\nexec '{escaped}' --exact rolling_provider --ignored --nocapture\n"
    );
    let path = dir.join(filename);
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o700)
        .open(&path)
        .expect("create provider wrapper");
    file.write_all(script.as_bytes())
        .expect("write provider wrapper");
    drop(file);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o500)).expect("chmod provider wrapper");
    path
}

/// Write a sealed `plugins.json` manifest with an optional `ROLLING_PROVIDER_DISPATCH_LOG`
/// path for verifying paid external `dispatch_fenced` calls are never replayed.
pub fn write_plugins_manifest_with_dispatch_log(
    root: &Path,
    source_url: &str,
    s2_bytes: u64,
    mode: &str,
    dispatch_log: Option<&Path>,
) -> (PathBuf, PathBuf) {
    write_plugins_manifest_with_sizes(
        root,
        source_url,
        32 * 1024 * 1024,
        s2_bytes,
        8 * 1024 * 1024,
        mode,
        dispatch_log,
    )
}

/// Write a sealed `plugins.json` manifest with explicit S1/S2/T2 byte sizes.
pub fn write_plugins_manifest_with_sizes(
    root: &Path,
    source_url: &str,
    s1_bytes: u64,
    s2_bytes: u64,
    t2_bytes: u64,
    mode: &str,
    dispatch_log: Option<&Path>,
) -> (PathBuf, PathBuf) {
    let dir = root.join("plugins");
    fs::create_dir_all(dir.join("versions")).expect("create plugins dir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod plugins dir");
    fs::set_permissions(dir.join("versions"), fs::Permissions::from_mode(0o700))
        .expect("chmod versions dir");
    let wrapper = write_provider_wrapper(&dir, "rolling-provider.sh");
    let manifest_path = dir.join("plugins.json");
    let mut env_map = serde_json::Map::new();
    env_map.insert("ROLLING_PROVIDER_ID".into(), json!(PROVIDER_ID));
    env_map.insert("ROLLING_PROVIDER_ARTIFACT".into(), json!(PROVIDER_ARTIFACT_V1));
    env_map.insert("ROLLING_SOURCE_URL".into(), json!(source_url));
    env_map.insert("ROLLING_S1_BYTES".into(), json!(s1_bytes.to_string()));
    env_map.insert("ROLLING_S2_BYTES".into(), json!(s2_bytes.to_string()));
    env_map.insert("ROLLING_T2_BYTES".into(), json!(t2_bytes.to_string()));
    env_map.insert("ROLLING_PROVIDER_MODE".into(), json!(mode));
    if let Some(log) = dispatch_log {
        env_map.insert("ROLLING_PROVIDER_DISPATCH_LOG".into(), json!(log));
    }
    let body = json!({
        "plugins": [
            {
                "plugin_id": PROVIDER_ID,
                "artifact": PROVIDER_ARTIFACT_V1,
                "executable": wrapper,
                "env": env_map,
            }
        ]
    });
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&manifest_path)
        .expect("create plugins.json");
    file.write_all(body.to_string().as_bytes())
        .expect("write plugins.json");
    drop(file);
    fs::set_permissions(&manifest_path, fs::Permissions::from_mode(0o400))
        .expect("chmod plugins.json");
    (manifest_path, wrapper)
}
