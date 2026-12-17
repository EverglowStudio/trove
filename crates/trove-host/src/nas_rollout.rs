//! Local NAS control shares the serving Management instance and platform socket.
use crate::startup_plugins::{is_sha256_hex, release};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    client::{ClientConfig, Http2Connection},
};
use std::{path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;
use trove_management::{
    DiscoveryStats, DiscoveryStatsRow, DrainStatus, ExecutorVersion, ExecutorVersions, Management,
    PluginCapacity, PluginVersion, PluginVersions, rpc::MAX_CONTROL_BYTES,
};

#[allow(clippy::all)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/nas_rollout_modules.rs"));
}
use wire::trove::nas::v1::{
    self as api, RolloutExt, drain_request::Operation as Drain,
    executor_request::Operation as Executor, plugin_request::Operation,
};

struct Control {
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
    release_checks: Arc<tokio::sync::Mutex<release::StatusChecks>>,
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
        release_checks: Default::default(),
        stop,
    })
    .register(router)
    .with_route_limits("/trove.nas.v1.Rollout/Plugins", limits)
    .with_route_limits("/trove.nas.v1.Rollout/DiscoveryStats", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Drain", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Executors", limits)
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
            Operation::Status(_) => {
                // Queue status readers before taking their snapshots. Management
                // holds no registry lock during the subsequent file checks.
                let mut checks = self.release_checks.clone().lock_owned().await;
                let mut versions = self.management.plugin_versions().await.map_err(rejected)?;
                if let Some(plugins_file) = self.plugins_file.clone() {
                    versions = tokio::task::spawn_blocking(move || {
                        checks.inspect(&plugins_file, &mut versions);
                        versions
                    })
                    .await
                    .map_err(|_| ConnectError::internal("plugin validation worker failed"))?;
                }
                Ok(versions)
            }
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

    async fn discovery_stats<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::PluginKey>,
    ) -> ServiceResult<impl Encodable<api::DiscoveryStatsReport> + Send + use<'a>> {
        require_local(&context)?;
        let key = request.to_owned_message();
        for part in [&key.plugin_id, &key.artifact] {
            plugin_key_part(part).map_err(ConnectError::invalid_argument)?;
        }
        let rows = self
            .management
            .discovery_stats(&key.plugin_id, &key.artifact)
            .await
            .map_err(rejected)?;
        Ok(Response::new(encode_discovery_stats(&key, rows)?))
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

    async fn executors<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::ExecutorRequest>,
    ) -> ServiceResult<impl Encodable<api::ExecutorVersions> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing executor operation"))?;
        let versions = match operation {
            Executor::Status(_) => self.management.executor_versions().await,
            Executor::Activate(version) => self.management.activate_executor_version(version).await,
            Executor::Select(version) => self.management.select_executor_version(version).await,
            Executor::Retire(version) => self.management.retire_executor_version(version).await,
        }
        .map_err(|error| ConnectError::new(error.code(), "NAS executor rollout rejected"))?;
        Ok(Response::new(api::ExecutorVersions::from(versions)))
    }
}

fn rejected(error: trove_management::Error) -> ConnectError {
    ConnectError::new(error.code(), "NAS plugin rollout rejected")
}

fn plugin_key_part(value: &str) -> Result<String, &'static str> {
    if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        return Err("expected a plugin identity");
    }
    Ok(value.into())
}

fn executor_digest(value: &str) -> Result<String, &'static str> {
    if !is_sha256_hex(value) {
        return Err("expected a lowercase SHA-256 digest");
    }
    Ok(value.into())
}

fn executor_selection(value: &str) -> Result<String, &'static str> {
    if value == "builtin" {
        return Ok(value.into());
    }
    executor_digest(value)
}

#[derive(clap::Subcommand)]
pub enum Command {
    #[command(name = "plugin-activate")]
    Activate { release: String },
    #[command(name = "plugin-status")]
    Status,
    /// Read discovery counters for one exact plugin version without loading it.
    DiscoveryStats {
        #[arg(long, value_parser = plugin_key_part)]
        plugin_id: String,
        #[arg(long, value_parser = plugin_key_part)]
        artifact: String,
    },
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
    /// Verify and activate a staged executor for new jobs.
    ExecutorActivate {
        #[arg(value_name = "SHA256", value_parser = executor_digest)]
        version: String,
    },
    /// Route new jobs to a retained executor or the built-in executor.
    ExecutorSelect {
        #[arg(value_name = "SHA256|builtin", value_parser = executor_selection)]
        version: String,
    },
    /// Retire an unused external executor.
    ExecutorRetire {
        #[arg(value_name = "SHA256", value_parser = executor_digest)]
        version: String,
    },
    /// Report executor versions, work and retirement blockers.
    ExecutorStatus,
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub enum Output {
    Plugins(PluginVersions),
    DiscoveryStats(Vec<DiscoveryStatsRow>),
    Drain(DrainStatus),
    Executors(ExecutorVersions),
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
            Ok(Output::Plugins(response.into_owned().try_into()?))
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
        let executors = async |operation| {
            let response = client
                .executors(api::ExecutorRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            Ok(Output::Executors(response.into_owned().into()))
        };
        let key = |plugin_id, artifact| api::PluginKey {
            plugin_id,
            artifact,
            ..Default::default()
        };
        match self {
            Self::Activate { release } => plugins(Operation::Activate(release)).await,
            Self::Status => plugins(Operation::Status(Default::default())).await,
            Self::DiscoveryStats {
                plugin_id,
                artifact,
            } => {
                let key = key(plugin_id, artifact);
                let response = client.discovery_stats(key.clone()).await?;
                Ok(Output::DiscoveryStats(decode_discovery_stats(
                    &key,
                    response.into_owned(),
                )?))
            }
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
            Self::ExecutorActivate { version } => executors(Executor::Activate(version)).await,
            Self::ExecutorSelect { version } => executors(Executor::Select(version)).await,
            Self::ExecutorRetire { version } => executors(Executor::Retire(version)).await,
            Self::ExecutorStatus => executors(Executor::Status(Default::default())).await,
        }
    }
}

fn invalid_discovery_stats() -> ConnectError {
    ConnectError::data_loss("invalid discovery statistics")
}

fn check_discovery_row(key: &api::PluginKey, row: &DiscoveryStatsRow) -> Result<(), ConnectError> {
    if row.plugin_id != key.plugin_id
        || row.artifact != key.artifact
        || !matches!(
            (row.status.as_str(), row.stats.is_some()),
            ("ok", true) | ("stored" | "unsupported" | "busy" | "failed", false)
        )
    {
        return Err(invalid_discovery_stats());
    }
    Ok(())
}

fn encode_discovery_stats(
    key: &api::PluginKey,
    rows: Vec<DiscoveryStatsRow>,
) -> Result<api::DiscoveryStatsReport, ConnectError> {
    let mut report = api::DiscoveryStatsReport::default();
    for row in rows {
        check_discovery_row(key, &row)?;
        report.rows.push(api::DiscoveryStatsRow {
            plugin_id: row.plugin_id,
            artifact: row.artifact,
            executor: row.executor,
            instance_id: row.instance_id,
            status: row.status,
            stats_json: row
                .stats
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()
                .map_err(|_| invalid_discovery_stats())?,
            ..Default::default()
        });
    }
    Ok(report)
}

fn decode_discovery_stats(
    key: &api::PluginKey,
    report: api::DiscoveryStatsReport,
) -> Result<Vec<DiscoveryStatsRow>, ConnectError> {
    report
        .rows
        .into_iter()
        .map(|wire| {
            let row = DiscoveryStatsRow {
                plugin_id: wire.plugin_id,
                artifact: wire.artifact,
                executor: wire.executor,
                instance_id: wire.instance_id,
                status: wire.status,
                stats: wire
                    .stats_json
                    .as_deref()
                    .map(|bytes| DiscoveryStats::parse(bytes).ok_or_else(invalid_discovery_stats))
                    .transpose()?,
            };
            check_discovery_row(key, &row)?;
            Ok(row)
        })
        .collect()
}

impl From<ExecutorVersions> for api::ExecutorVersions {
    fn from(value: ExecutorVersions) -> Self {
        Self {
            versions: value
                .versions
                .into_iter()
                .map(|v| api::ExecutorVersion {
                    version: v.version,
                    current: v.current,
                    healthy: v.healthy,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    blockers: v.blockers,
                    ..Default::default()
                })
                .collect(),
            retired: value.retired,
            ..Default::default()
        }
    }
}

impl From<api::ExecutorVersions> for ExecutorVersions {
    fn from(value: api::ExecutorVersions) -> Self {
        Self {
            versions: value
                .versions
                .into_iter()
                .map(|v| ExecutorVersion {
                    version: v.version,
                    current: v.current,
                    healthy: v.healthy,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    blockers: v.blockers,
                })
                .collect(),
            retired: value.retired,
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
        let capacity = value.capacity;
        Self {
            retired: value.retired,
            capacity: Some(api::PluginCapacity {
                limit: capacity.limit,
                resident: capacity.resident,
                starting: capacity.starting,
                exiting: capacity.exiting,
                reserved: capacity.reserved,
                executor_replicas: capacity.executor_replicas,
                stored_only: capacity.stored_only,
                reclaimable: capacity.reclaimable,
                processes_per_update: capacity.processes_per_update,
                ..Default::default()
            })
            .into(),
            versions: value
                .versions
                .into_iter()
                .map(|v| api::PluginVersion {
                    plugin_id: v.plugin_id,
                    artifact: v.artifact,
                    release: v.release,
                    current: v.current,
                    state: v.state,
                    replicas: v.replicas,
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
impl TryFrom<api::PluginVersions> for PluginVersions {
    type Error = ConnectError;

    fn try_from(value: api::PluginVersions) -> Result<Self, Self::Error> {
        let capacity = value
            .capacity
            .into_option()
            .ok_or_else(|| ConnectError::data_loss("missing plugin capacity"))?;
        if value.versions.iter().any(|v| {
            !matches!(
                v.state.as_str(),
                "resident" | "stored" | "exiting" | "failed" | "missing"
            )
        }) {
            return Err(ConnectError::data_loss("invalid plugin state"));
        }
        Ok(Self {
            retired: value.retired,
            capacity: PluginCapacity {
                limit: capacity.limit,
                resident: capacity.resident,
                starting: capacity.starting,
                exiting: capacity.exiting,
                reserved: capacity.reserved,
                executor_replicas: capacity.executor_replicas,
                stored_only: capacity.stored_only,
                reclaimable: capacity.reclaimable,
                processes_per_update: capacity.processes_per_update,
            },
            versions: value
                .versions
                .into_iter()
                .map(|v| PluginVersion {
                    plugin_id: v.plugin_id,
                    artifact: v.artifact,
                    release: v.release,
                    current: v.current,
                    state: v.state,
                    replicas: v.replicas,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    healthy: v.healthy,
                    blockers: v.blockers,
                })
                .collect(),
        })
    }
}

#[test]
fn discovery_stats_preserves_numeric_samples_and_unobserved_instances() {
    use buffa::Message;
    use serde_json::json;
    let key = api::PluginKey {
        plugin_id: "trove.fixture".into(),
        artifact: "ab".repeat(32),
        ..Default::default()
    };
    let counters = json!({
        "requests": u64::MAX, "parsed": 1, "parse_errors": 0, "limited": 0,
        "network_errors": 0, "other_errors": 0, "instructions": 0, "entries": 0,
        "empty_lists": 0, "modules": 0, "empty_modules": 0, "cursors": 0,
        "promoted": 0, "pinned": 0, "retweets": 0, "unsupported": 0, "unavailable": 0,
        "posts": 0, "author_mismatch": 0, "out_of_range": 0, "no_assets": 0,
        "assets": 0, "filtered": 0, "excluded": 0, "duplicates": 0, "emitted": 0,
        "confirmed_empty": 0, "partial": 0, "continued": 0, "stopped": 0, "delayed": 0,
        "repeated_pages": 1
    });
    let mut second = counters.clone();
    second["requests"] = json!(2);
    let expected = json!([
        {
            "plugin_id": key.plugin_id, "artifact": key.artifact, "executor": "builtin",
            "instance_id": "", "status": "stored", "stats": null
        },
        {
            "plugin_id": key.plugin_id, "artifact": key.artifact, "executor": "cd".repeat(32),
            "instance_id": "instance-1", "status": "ok",
            "stats": {"revision": 1, "sources": [counters, second]}
        }
    ]);
    let rows = serde_json::from_value(expected.clone()).unwrap();
    let encoded = encode_discovery_stats(&key, rows).unwrap().encode_to_vec();
    let mut report = api::DiscoveryStatsReport::decode_from_slice(&encoded).unwrap();
    let output = Output::DiscoveryStats(decode_discovery_stats(&key, report.clone()).unwrap());
    assert_eq!(serde_json::to_value(output).unwrap(), expected);

    let invalid = |report| {
        let Err(error) = decode_discovery_stats(&key, report) else {
            panic!("invalid discovery report accepted");
        };
        assert_eq!(error.code, connectrpc::ErrorCode::DataLoss);
    };
    let mut wrong = report.clone();
    wrong.rows[0].artifact = "de".repeat(32);
    invalid(wrong);
    for status in ["ok", "unknown"] {
        let mut wrong = report.clone();
        wrong.rows[0].status = status.into();
        invalid(wrong);
    }
    report.rows[1].status = "busy".into();
    invalid(report.clone());
    report.rows[1].status = "ok".into();
    report.rows[1]
        .stats_json
        .as_mut()
        .unwrap()
        .resize(4097, b' ');
    invalid(report.clone());
    report.rows[1].stats_json = Some(br#"{"private":"untrusted"}"#.to_vec());
    invalid(report);
}

#[test]
fn status_json_keeps_numeric_counts_empty_values_and_optional_lease_time() {
    use buffa::Message;
    use serde_json::json;
    let expected = json!({
        "capacity": {
            "limit": u64::MAX, "resident": 5, "starting": 2, "exiting": 1,
            "reserved": 5, "executor_replicas": 3, "stored_only": 1,
            "reclaimable": 1, "processes_per_update": 2
        },
        "versions": [
            {
                "plugin_id": "trove.fixture", "artifact": "build-1", "release": "",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "state": "stored", "replicas": 0, "healthy": false, "blockers": []
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-2", "release": "v2",
                "current": true, "active": u64::MAX, "pending": 1, "oldest_ms": 0,
                "state": "resident", "replicas": 3, "healthy": true, "blockers": ["active"]
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-3", "release": "v3",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "state": "resident", "replicas": 0, "healthy": true, "blockers": []
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-4", "release": "v4",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "state": "exiting", "replicas": 0, "healthy": false, "blockers": ["exiting"]
            }
        ],
        "retired": ""
    });
    let domain: PluginVersions = serde_json::from_value(expected.clone()).unwrap();
    let encoded = api::PluginVersions::from(domain).encode_to_vec();
    let response = api::PluginVersions::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Plugins(response.try_into().unwrap())).unwrap(),
        expected
    );
}

#[test]
fn plugin_report_requires_capacity_and_a_known_state() {
    let mut report = api::PluginVersions::default();
    assert!(PluginVersions::try_from(report.clone()).is_err());
    report.capacity = Some(api::PluginCapacity {
        limit: 8,
        processes_per_update: 1,
        ..Default::default()
    })
    .into();
    report.versions.push(api::PluginVersion::default());
    assert!(PluginVersions::try_from(report.clone()).is_err());
    for state in ["failed", "missing"] {
        report.versions[0].state = state.into();
        let decoded = PluginVersions::try_from(report.clone()).unwrap();
        assert_eq!(decoded.versions[0].state, state);
    }
}

#[test]
fn executor_json_preserves_versions_retirement_and_lease_counters() {
    use buffa::Message;
    use serde_json::json;
    let digest = "ab01".repeat(16);
    let versions = ExecutorVersions {
        versions: vec![
            ExecutorVersion {
                version: "builtin".into(),
                current: true,
                healthy: true,
                active: 0,
                pending: 0,
                oldest_ms: None,
                blockers: vec![],
            },
            ExecutorVersion {
                version: digest.clone(),
                current: false,
                healthy: false,
                active: 1,
                pending: u64::MAX,
                oldest_ms: Some(0),
                blockers: vec!["pending".into()],
            },
        ],
        retired: "c".repeat(64),
    };
    let encoded = api::ExecutorVersions::from(versions).encode_to_vec();
    let response = api::ExecutorVersions::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Executors(response.into())).unwrap(),
        json!({
            "versions": [
                {
                    "version": "builtin", "current": true, "healthy": true,
                    "active": 0, "pending": 0, "oldest_ms": null, "blockers": []
                },
                {
                    "version": digest, "current": false, "healthy": false,
                    "active": 1, "pending": u64::MAX, "oldest_ms": 0, "blockers": ["pending"]
                }
            ],
            "retired": "c".repeat(64)
        })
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

#[cfg(test)]
async fn with_local_control(test: impl AsyncFnOnce(PathBuf, CancellationToken)) {
    with_test_control(None, test).await;
}

#[cfg(test)]
async fn with_test_control(
    fixture: Option<weft_plugin_host::Registration>,
    test: impl AsyncFnOnce(PathBuf, CancellationToken),
) {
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
        let plugins_file = root.join("plugins.json");
        if let Some(registration) = fixture {
            host.management()
                .register(registration, None)
                .await
                .unwrap();
        } else {
            crate::startup_plugins::Manifest::from_nas_bytes_at(
                &plugins_file,
                br#"{"plugins":[]}"#,
            )
            .unwrap()
            .restore_nas_versions(
                &host.management(),
                root.join("plugin-versions.json"),
                plugins_file.clone(),
            )
            .await
            .unwrap();
        }
        let socket = root.join("platform.sock");
        let stop = CancellationToken::new();
        let platform_stop = weft_core::CancellationToken::new();
        let router = register_local(
            Router::new(),
            host.management(),
            Some(plugins_file),
            stop.clone(),
        );
        let server = tokio::spawn(weft_core::server::serve_unix_service(
            tokio::net::UnixListener::bind(&socket).unwrap(),
            weft_core::rpc::configured_service(router),
            platform_stop.clone(),
        ));
        test(socket, stop).await;
        platform_stop.cancel();
        server.await.unwrap().unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a synthetic provider socket and a numeric snapshot from its process harness"]
async fn discovery_stats_round_trip_with_resident_provider() {
    use std::{env, time::Duration};
    let plugin_id = env::var("TROVE_TEST_DISCOVERY_PLUGIN").unwrap();
    let artifact = env::var("TROVE_TEST_DISCOVERY_ARTIFACT").unwrap();
    let expected =
        DiscoveryStats::parse(env::var("TROVE_TEST_DISCOVERY_SAMPLE").unwrap().as_bytes()).unwrap();
    assert!(expected.revision > 0 && expected.sources.iter().all(|s| s.requests > 0));
    let registration = weft_plugin_host::Registration {
        plugin_id: plugin_id.clone(),
        artifact: artifact.clone(),
        endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(
            env::var_os("TROVE_TEST_DISCOVERY_SOCKET").unwrap().into(),
        ),
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_secs(3),
    };
    with_test_control(Some(registration), async |socket, stop| {
        let command = Command::DiscoveryStats {
            plugin_id: plugin_id.clone(),
            artifact: artifact.clone(),
        };
        let output = command.execute(socket).await.unwrap();
        let rows: Vec<DiscoveryStatsRow> =
            serde_json::from_slice(&serde_json::to_vec(&output).unwrap()).unwrap();
        let [row] = rows.as_slice() else {
            panic!("expected only the registered process")
        };
        assert!(row.plugin_id == plugin_id && row.artifact == artifact);
        assert_eq!(row.status, "ok");
        assert!(!row.instance_id.is_empty());
        assert_eq!(row.stats.as_ref(), Some(&expected));
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_stats_rejects_forwarding_and_incomplete_keys_over_local_connect() {
    with_local_control(async |socket, stop| {
        let incomplete = Command::DiscoveryStats {
            plugin_id: "trove.fixture".into(),
            artifact: String::new(),
        };
        let Err(error) = incomplete.execute(socket.clone()).await else {
            panic!("discovery without an artifact succeeded");
        };
        assert_eq!(error.code, connectrpc::ErrorCode::InvalidArgument);

        for header in ["x-weft-remote", "x-weft-pair"] {
            let uri: http::Uri = "http://weft.local".parse().unwrap();
            let connection = Http2Connection::connect_unix(socket.clone(), uri.clone())
                .await
                .unwrap();
            let client = api::RolloutClient::new(
                connection.shared(1),
                ClientConfig::new(uri).with_default_header(header, "forwarded"),
            );
            let key = api::PluginKey {
                plugin_id: "trove.fixture".into(),
                artifact: "ab".repeat(32),
                ..Default::default()
            };
            let Err(error) = client.discovery_stats(key).await else {
                panic!("forwarded discovery succeeded");
            };
            assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
        }
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_plugin_release_preserves_the_report_over_local_connect() {
    with_local_control(async |socket, stop| {
        let status = async || {
            let output = Command::Status.execute(socket.clone()).await.unwrap();
            serde_json::to_value(output).unwrap()
        };
        let before = status().await;
        assert_eq!(before["versions"], serde_json::json!([]));
        assert_eq!(before["retired"], "");
        assert_eq!(before["capacity"]["stored_only"], 0);
        assert_eq!(before["capacity"]["executor_replicas"], 0);
        let missing = Command::Activate {
            release: "absent".into(),
        };
        let Err(error) = missing.execute(socket.clone()).await else {
            panic!("missing release activated");
        };
        assert_eq!(error.code, connectrpc::ErrorCode::NotFound);
        assert_eq!(status().await, before);
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_executor_release_leaves_builtin_serving() {
    with_local_control(async |socket, stop| {
        let missing = Command::ExecutorActivate {
            version: "a".repeat(64),
        };
        assert!(missing.execute(socket.clone()).await.is_err());
        let Output::Executors(report) = Command::ExecutorStatus.execute(socket).await.unwrap()
        else {
            panic!("unexpected rollout response");
        };
        assert!(report.retired.is_empty());
        let current: Vec<_> = report.versions.iter().filter(|v| v.current).collect();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].version, "builtin");
        assert!(current[0].healthy);
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_successful_local_seal_signals_host_shutdown() {
    with_local_control(async |socket, stop| {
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
    })
    .await;
}
