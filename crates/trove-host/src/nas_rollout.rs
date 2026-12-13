//! Local NAS control shares the serving Management instance and platform socket.
use crate::startup_plugins::release;
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    client::{ClientConfig, Http2Connection},
};
use std::{path::PathBuf, sync::Arc};
use trove_management::{Management, PluginVersion, PluginVersions, rpc::MAX_CONTROL_BYTES};

#[allow(clippy::all)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/nas_rollout_modules.rs"));
}
use wire::trove::nas::v1::{self as api, RolloutExt, plugin_request::Operation};

struct Control {
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
}

pub fn register_local(
    router: Router,
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
) -> Router {
    Arc::new(Control {
        management,
        plugins_file,
    })
    .register(router)
    .with_route_limits(
        "/trove.nas.v1.Rollout/Plugins",
        connectrpc::Limits::default()
            .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
            .with_max_message_size(MAX_CONTROL_BYTES)
            .with_element_memory_limit(MAX_CONTROL_BYTES * 4),
    )
}

impl api::Rollout for Control {
    async fn plugins<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::PluginRequest>,
    ) -> ServiceResult<impl Encodable<api::PluginVersions> + Send + use<'a>> {
        if context.headers().contains_key("x-weft-remote")
            || context.headers().contains_key("x-weft-pair")
        {
            return Err(ConnectError::permission_denied(
                "local NAS rollout required",
            ));
        }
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
}

impl Command {
    pub async fn execute(self, socket: PathBuf) -> Result<PluginVersions, ConnectError> {
        let key = |plugin_id, artifact| api::PluginKey {
            plugin_id,
            artifact,
            ..Default::default()
        };
        let operation = match self {
            Self::Activate { release } => Operation::Activate(release),
            Self::Status => Operation::Status(Default::default()),
            Self::Select {
                plugin_id,
                artifact,
            } => Operation::Select(key(plugin_id, artifact).into()),
            Self::Retire {
                plugin_id,
                artifact,
            } => Operation::Retire(key(plugin_id, artifact).into()),
        };
        let uri: http::Uri = "http://weft.local".parse().expect("constant authority");
        let connection = Http2Connection::connect_unix(socket, uri.clone()).await?;
        let client = api::RolloutClient::new(
            connection.shared(1),
            ClientConfig::new(uri)
                .with_default_max_message_size(MAX_CONTROL_BYTES)
                .with_default_element_memory_limit(MAX_CONTROL_BYTES * 4),
        );
        let response = client
            .plugins(api::PluginRequest {
                operation: Some(operation),
                ..Default::default()
            })
            .await?;
        Ok(response.into_owned().into())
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
        serde_json::to_value(PluginVersions::from(response)).unwrap(),
        expected
    );
}
