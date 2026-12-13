//! Local NAS control shares the serving Management instance and platform socket.
use crate::startup_plugins::release;
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    client::{ClientConfig, Http2Connection},
};
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;
use trove_management::{
    DrainStatus, Management, PluginVersion, PluginVersions, rpc::MAX_CONTROL_BYTES,
};

#[allow(clippy::all)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/nas_rollout_modules.rs"));
}
use wire::trove::nas::v1::{
    self as api, RolloutExt, drain_request::Operation as Drain, plugin_request::Operation,
};

struct Control {
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
    stop: CancellationToken,
}

pub fn register_local(
    router: Router,
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
    stop: CancellationToken,
) -> Router {
    let limits = connectrpc::Limits::default()
        .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
        .with_max_message_size(MAX_CONTROL_BYTES)
        .with_element_memory_limit(MAX_CONTROL_BYTES * 4);
    Arc::new(Control {
        management,
        plugins_file,
        stop,
    })
    .register(router)
    .with_route_limits("/trove.nas.v1.Rollout/Plugins", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Drain", limits)
}

fn require_local(context: &RequestContext) -> Result<(), ConnectError> {
    if context.headers().contains_key("x-weft-remote")
        || context.headers().contains_key("x-weft-pair")
    {
        return Err(ConnectError::permission_denied(
            "local NAS rollout required",
        ));
    }
    Ok(())
}

impl api::Rollout for Control {
    async fn plugins<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::PluginRequest>,
    ) -> ServiceResult<impl Encodable<api::PluginVersions> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing plugin operation"))?;
        let versions = match operation {
            Operation::Status(_) => self.management.plugin_versions().await,
            Operation::Activate(name) => {
                let plugins_file = self.plugins_file.clone().ok_or_else(|| {
                    ConnectError::failed_precondition("NAS plugins not configured")
                })?;
                let release = name.clone();
                let input =
                    tokio::task::spawn_blocking(move || release::load(&plugins_file, &release))
                        .await
                        .map_err(|_| ConnectError::internal("plugin validation worker failed"))?
                        .map_err(rejected)?;
                self.management.activate_plugin_version(name, input).await
            }
            Operation::Select(key) => {
                self.management
                    .select_plugin_version(key.plugin_id, key.artifact)
                    .await
            }
            Operation::Retire(key) => {
                self.management
                    .retire_plugin_version(key.plugin_id, key.artifact)
                    .await
            }
        }
        .map_err(rejected)?;
        Ok(Response::new(api::PluginVersions::from(versions)))
    }

    async fn drain<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::DrainRequest>,
    ) -> ServiceResult<impl Encodable<api::DrainStatus> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing drain operation"))?;
        let status = match operation {
            Drain::BeginTimeoutMs(timeout_ms) => self.management.begin_drain(timeout_ms).await,
            Drain::Status(token) => self.management.drain_status(token).await,
            Drain::Resume(token) => self.management.resume_drain(token).await,
            // Signal the owning supervisor in the same poll as a successful seal.
            // Waiting for shutdown here would wait on this very request.
            Drain::Seal(token) => self
                .management
                .seal_drain(token)
                .await
                .inspect(|_| self.stop.cancel()),
        }
        .map_err(|error| ConnectError::new(error.code(), "NAS drain rejected"))?;
        Ok(Response::new(api::DrainStatus::from(status)))
    }
}

fn rejected(error: trove_management::Error) -> ConnectError {
    ConnectError::new(error.code(), "NAS plugin rollout rejected")
}

#[derive(clap::Subcommand)]
pub enum Command {
    #[command(name = "plugin-activate")]
    Activate { release: String },
    #[command(name = "plugin-status")]
    Status,
    #[command(name = "plugin-select")]
    Select { plugin_id: String, artifact: String },
    #[command(name = "plugin-retire")]
    Retire { plugin_id: String, artifact: String },
    /// Pause new jobs for up to 900000 milliseconds.
    DrainBegin {
        #[arg(value_parser = clap::value_parser!(u64).range(1..=900_000))]
        timeout_ms: u64,
    },
    /// Report remaining time and work for the current drain.
    DrainStatus { token: String },
    /// Resume admission before the drain expires.
    DrainResume { token: String },
    /// Seal an idle drain and request graceful shutdown. Verify host exit separately.
    DrainSeal { token: String },
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub enum Output {
    Plugins(PluginVersions),
    Drain(DrainStatus),
}

impl Command {
    pub async fn execute(self, socket: PathBuf) -> Result<Output, ConnectError> {
        let uri: http::Uri = "http://weft.local".parse().expect("constant authority");
        let connection = Http2Connection::connect_unix(socket, uri.clone()).await?;
        let client = api::RolloutClient::new(
            connection.shared(1),
            ClientConfig::new(uri)
                .with_default_max_message_size(MAX_CONTROL_BYTES)
                .with_default_element_memory_limit(MAX_CONTROL_BYTES * 4),
        );
        let plugins = async |operation| {
            let response = client
                .plugins(api::PluginRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            Ok(Output::Plugins(response.into_owned().into()))
        };
        let drain = async |operation| {
            let response = client
                .drain(api::DrainRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            Ok(Output::Drain(response.into_owned().into()))
        };
        let key = |plugin_id, artifact| api::PluginKey {
            plugin_id,
            artifact,
            ..Default::default()
        };
        match self {
            Self::Activate { release } => plugins(Operation::Activate(release)).await,
            Self::Status => plugins(Operation::Status(Default::default())).await,
            Self::Select {
                plugin_id,
                artifact,
            } => plugins(Operation::Select(key(plugin_id, artifact).into())).await,
            Self::Retire {
                plugin_id,
                artifact,
            } => plugins(Operation::Retire(key(plugin_id, artifact).into())).await,
            Self::DrainBegin { timeout_ms } => drain(Drain::BeginTimeoutMs(timeout_ms)).await,
            Self::DrainStatus { token } => drain(Drain::Status(token)).await,
            Self::DrainResume { token } => drain(Drain::Resume(token)).await,
            Self::DrainSeal { token } => drain(Drain::Seal(token)).await,
        }
    }
}

impl From<DrainStatus> for api::DrainStatus {
    fn from(value: DrainStatus) -> Self {
        Self {
            token: value.token,
            remaining_ms: value.remaining_ms,
            active: value.active,
            queued: value.queued,
            routes: value.routes,
            ready: value.ready,
            ..Default::default()
        }
    }
}

impl From<api::DrainStatus> for DrainStatus {
    fn from(value: api::DrainStatus) -> Self {
        Self {
            token: value.token,
            remaining_ms: value.remaining_ms,
            active: value.active,
            queued: value.queued,
            routes: value.routes,
            ready: value.ready,
        }
    }
}

impl From<PluginVersions> for api::PluginVersions {
    fn from(value: PluginVersions) -> Self {
        Self {
            retired: value.retired,
            versions: value
                .versions
                .into_iter()
                .map(|v| api::PluginVersion {
                    plugin_id: v.plugin_id,
                    artifact: v.artifact,
                    release: v.release,
                    current: v.current,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    healthy: v.healthy,
                    blockers: v.blockers,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
}

// Use the domain serializer for CLI JSON. Proto JSON would turn 64-bit numbers
// into strings and omit default values, including empty releases and counts.
impl From<api::PluginVersions> for PluginVersions {
    fn from(value: api::PluginVersions) -> Self {
        Self {
            retired: value.retired,
            versions: value
                .versions
                .into_iter()
                .map(|v| PluginVersion {
                    plugin_id: v.plugin_id,
                    artifact: v.artifact,
                    release: v.release,
                    current: v.current,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    healthy: v.healthy,
                    blockers: v.blockers,
                })
                .collect(),
        }
    }
}

#[test]
fn status_json_keeps_numeric_counts_empty_values_and_optional_lease_time() {
    use buffa::Message;
    use serde_json::json;
    let expected = json!({
        "versions": [
            {
                "plugin_id": "trove.fixture", "artifact": "build-1", "release": "",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "healthy": false, "blockers": []
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-2", "release": "v2",
                "current": true, "active": u64::MAX, "pending": 1, "oldest_ms": 0,
                "healthy": true, "blockers": ["active"]
            }
        ],
        "retired": ""
    });
    let domain: PluginVersions = serde_json::from_value(expected.clone()).unwrap();
    let encoded = api::PluginVersions::from(domain).encode_to_vec();
    let response = api::PluginVersions::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Plugins(response.into())).unwrap(),
        expected
    );
}

#[test]
fn drain_json_preserves_numeric_counts_and_false_after_wire_round_trip() {
    use buffa::Message;
    use serde_json::json;
    let status = DrainStatus {
        token: "current".into(),
        remaining_ms: 900_000,
        active: u64::MAX,
        queued: 0,
        routes: 2,
        ready: false,
    };
    let encoded = api::DrainStatus::from(status).encode_to_vec();
    let response = api::DrainStatus::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Drain(response.into())).unwrap(),
        json!({
            "token": "current", "remaining_ms": 900000, "active": u64::MAX,
            "queued": 0, "routes": 2, "ready": false
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_successful_local_seal_signals_host_shutdown() {
    use std::time::Duration;
    let wait = Duration::from_secs(30);
    tokio::time::timeout(wait, async {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let root = temp.path().canonicalize().unwrap();
        let host = crate::TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: root.join("library"),
                log_filter: "info".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: wait,
                    max_staging_bytes: 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        let socket = root.join("platform.sock");
        let stop = CancellationToken::new();
        let platform_stop = weft_core::CancellationToken::new();
        let router = register_local(Router::new(), host.management(), None, stop.clone());
        let server = tokio::spawn(weft_core::server::serve_unix_service(
            tokio::net::UnixListener::bind(&socket).unwrap(),
            weft_core::rpc::configured_service(router),
            platform_stop.clone(),
        ));
        let call = async |command: Command| {
            let Output::Drain(status) = command.execute(socket.clone()).await? else {
                panic!("unexpected plugin response");
            };
            Ok::<_, ConnectError>(status)
        };
        let begin = || Command::DrainBegin {
            timeout_ms: 900_000,
        };
        for timeout_ms in [0, 900_001] {
            assert!(call(Command::DrainBegin { timeout_ms }).await.is_err());
        }
        let first = call(begin()).await.unwrap();
        assert!(!first.token.is_empty());
        call(Command::DrainResume {
            token: first.token.clone(),
        })
        .await
        .unwrap();
        let next = call(begin()).await.unwrap();
        assert_ne!(first.token, next.token);
        assert!(
            call(Command::DrainSeal { token: first.token })
                .await
                .is_err()
        );

        for header in ["x-weft-remote", "x-weft-pair"] {
            let uri: http::Uri = "http://weft.local".parse().unwrap();
            let connection = Http2Connection::connect_unix(socket.clone(), uri.clone())
                .await
                .unwrap();
            let client = api::RolloutClient::new(
                connection.shared(1),
                ClientConfig::new(uri).with_default_header(header, "forwarded"),
            );
            let result = client
                .drain(api::DrainRequest {
                    operation: Some(Drain::Seal(next.token.clone())),
                    ..Default::default()
                })
                .await;
            let Err(error) = result else {
                panic!("forwarded seal succeeded");
            };
            assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
        }

        let status = call(Command::DrainStatus {
            token: next.token.clone(),
        })
        .await
        .unwrap();
        assert_eq!(status.token, next.token);
        assert!((1..=900_000).contains(&status.remaining_ms));
        assert_eq!((status.active, status.queued, status.routes), (0, 0, 0));
        assert!(status.ready);
        assert!(!stop.is_cancelled());
        call(Command::DrainSeal { token: next.token })
            .await
            .unwrap();
        assert!(stop.is_cancelled());
        platform_stop.cancel();
        server.await.unwrap().unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}
