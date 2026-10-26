use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_host::{Config, TroveHost};
use trove_management::{api::*, placement::*};
use weft_plugin_host::{Endpoint, Executable, PluginHandle, Registration};
use weft_plugin_sdk::*;

pub const CONTENT: &[u8] = b"P25 real SDK/Host/P12/SQLite/CAS bytes";
pub const WAIT: Duration = Duration::from_secs(30);
pub fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn event(value: &str) {
    let path = std::env::var_os("P25_FIXTURE_EVENTS").unwrap();
    writeln!(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap(),
        "{value}"
    )
    .unwrap();
}

const DIAGNOSTIC_LINES: usize = 32;
const DIAGNOSTIC_LINE_BYTES: usize = 96;

// Reconstruct accepted fields instead of echoing arbitrary event-file bytes.
// The byte budget includes the newline written to the parent's stderr.
fn diagnostic_line(line: &str) -> Option<String> {
    if line.len() >= DIAGNOSTIC_LINE_BYTES {
        return None;
    }
    let mut fields = line.split(' ');
    let kind = fields.next()?;
    let lease_text = fields.next()?.strip_prefix("lease=")?;
    let lease = lease_text.parse::<u64>().ok()?;
    if lease.to_string() != lease_text {
        return None;
    }
    let detail = fields.next();
    if fields.next().is_some() {
        return None;
    }
    match (kind, detail) {
        ("diag_read", Some("target=blocked")) => {
            Some(format!("diag_read lease={lease} target=blocked"))
        }
        ("diag_read", Some("target=other")) => {
            Some(format!("diag_read lease={lease} target=other"))
        }
        ("diag_armed", None) => Some(format!("diag_armed lease={lease}")),
        ("diag_drop", Some("cancelled=true")) => {
            Some(format!("diag_drop lease={lease} cancelled=true"))
        }
        ("diag_drop", Some("cancelled=false")) => {
            Some(format!("diag_drop lease={lease} cancelled=false"))
        }
        ("diag_finish", Some("cancelled=true")) => {
            Some(format!("diag_finish lease={lease} cancelled=true"))
        }
        ("diag_finish", Some("cancelled=false")) => {
            Some(format!("diag_finish lease={lease} cancelled=false"))
        }
        _ => None,
    }
}

fn read_diagnostics(events: &str) {
    let mut output = Vec::with_capacity(DIAGNOSTIC_LINES);
    for name in ["resolve", "read", "read_cancelled", "finish"] {
        let count = events.lines().filter(|line| *line == name).count();
        output.push(format!("diag_count {name}={count}"));
    }
    let mut invalid = false;
    let mut truncated = false;
    for line in events.lines() {
        if matches!(line, "resolve" | "read" | "read_cancelled" | "finish") {
            continue;
        }
        match diagnostic_line(line) {
            Some(line) if output.len() < DIAGNOSTIC_LINES - 2 => output.push(line),
            Some(_) => truncated = true,
            None => invalid = true,
        }
    }
    // Reserve both marker slots even when only one is ultimately needed.
    if invalid {
        output.push("diag_invalid".into());
    }
    if truncated {
        output.push("diag_truncated".into());
    }
    for line in output {
        eprintln!("{line}");
    }
}

// The SDK cancels its outer select before polling the provider again.
// Observe the actual cancelled future drop, not code after that await.
struct CancelledRead(CancellationToken, u64);
impl Drop for CancelledRead {
    fn drop(&mut self) {
        event(&format!(
            "diag_drop lease={} cancelled={}",
            self.1,
            self.0.is_cancelled()
        ));
        assert!(self.0.is_cancelled());
        event("read_cancelled");
    }
}

pub fn route_context(attempt: &weft_plugin_host::Attempt) -> Vec<u8> {
    let invocation = attempt.invocation();
    let route = weft_core::routes::RouteLease {
        plugin_id: "p25-fixture".into(),
        request_id: invocation.request_id,
        attempt: invocation.attempt,
        lease_id: "placement-fixture".into(),
        node_id: "direct".into(),
        node_revision: "direct-v1".into(),
        engine_generation: 1,
        endpoint: weft_core::routes::RouteEndpoint::Direct,
    };
    serde_json::to_vec(&serde_json::json!({"route":route})).unwrap()
}

pub struct Fixture;
impl weft_plugin_sdk::Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "p25-fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["resolve".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        let context: serde_json::Value = serde_json::from_slice(&request.context).unwrap();
        let route: weft_core::routes::RouteLease =
            serde_json::from_value(context["route"].clone()).unwrap();
        route.validate().unwrap();
        assert_eq!(route.plugin_id, "p25-fixture");
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        assert_eq!(route.endpoint, weft_core::routes::RouteEndpoint::Direct);
        event("resolve");
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(Target {
                id: request.target,
                display_name: "fixture.bin".into(),
                version: "v1".into(),
                size: Some(
                    std::fs::metadata(std::env::var_os("P25_FIXTURE_INPUT").unwrap())
                        .unwrap()
                        .len(),
                ),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
    }
    async fn discover(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        Err(ConnectError::unimplemented("single file fixture"))
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        event("read");
        event(&format!(
            "diag_read lease={} target={}",
            call.invocation.lease_id,
            if request.target.id == "blocked" {
                "blocked"
            } else {
                "other"
            }
        ));
        if request.target.id == "blocked" {
            let _read = CancelledRead(call.cancelled.clone(), call.invocation.lease_id);
            event(&format!("diag_armed lease={}", call.invocation.lease_id));
            call.cancelled.cancelled().await;
            return Err(ConnectError::canceled("fixture cancelled"));
        }
        let bytes = std::fs::read(std::env::var_os("P25_FIXTURE_INPUT").unwrap()).unwrap();
        let stream = async_stream::try_stream! {
            let mut offset = 0_u64;
            let mut sequence = 1;
            for block in bytes.chunks(32 * 1024) {
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset, data: block.to_vec(), ..Default::default() };
                offset += block.len() as u64; sequence += 1;
            }
            yield ReadFrame { invocation: Some(call.invocation).into(), sequence, offset, complete: true, ..Default::default() };
        };
        Ok(Box::pin(stream))
    }
    async fn finish_call(&self, _call: Call) -> Result<(), ConnectError> {
        event("finish");
        event(&format!(
            "diag_finish lease={} cancelled={}",
            _call.invocation.lease_id,
            _call.cancelled.is_cancelled()
        ));
        Ok(())
    }
}

pub fn serve() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

pub fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3000,
                call_timeout: WAIT,
                max_staging_bytes: 512 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub struct Harness {
    pub root: tempfile::TempDir,
    pub host: Arc<TroveHost>,
    pub plugin: PluginHandle,
    pub events: PathBuf,
}

impl Harness {
    pub async fn open(content: &[u8]) -> Self {
        let root = tempfile::Builder::new()
            .prefix("p25-")
            .tempdir_in("/tmp")
            .unwrap();
        let input = root.path().join("input");
        std::fs::write(&input, content).unwrap();
        let events = root.path().join("events");
        std::fs::write(&events, b"").unwrap();
        let host = TroveHost::initialize(config(&root.path().join("host")))
            .await
            .unwrap();
        let mut executable = Executable::new(std::env::current_exe().unwrap());
        executable.args = vec![
            "--exact".into(),
            "placement_fixture".into(),
            "--ignored".into(),
            "--nocapture".into(),
        ];
        executable
            .env
            .insert("P25_FIXTURE_INPUT".into(), input.clone().into_os_string());
        executable
            .env
            .insert("P25_FIXTURE_EVENTS".into(), events.clone().into_os_string());
        let plugin = host
            .files()
            .plugins()
            .register(Registration {
                plugin_id: "p25-fixture".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::Executable(executable),
                startup_timeout: WAIT,
                shutdown_timeout: Duration::from_secs(5),
            })
            .await
            .unwrap();
        host.management()
            .attach_plugin(plugin.clone(), None)
            .await
            .unwrap();
        Self {
            root,
            host,
            plugin,
            events,
        }
    }

    pub async fn intent(&self, remote: &str, processing: Processing) -> PlacementIntent {
        let attempt = weft_plugin_host::Attempt::new(id(), 1).unwrap();
        let resolved = self
            .plugin
            .resolve(
                &attempt,
                ResolveRequest {
                    target: remote.into(),
                    context: route_context(&attempt),
                    ..Default::default()
                },
                WAIT,
            )
            .await
            .unwrap()
            .target
            .into_option()
            .unwrap();
        let source_id = id();
        let node = self.host.files().owner().identity().to_owned();
        self.host
            .management()
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: "p25".into(),
                            provider: "p25-fixture".into(),
                            execution_node_id: node.clone(),
                            remote_id: resolved.id.clone(),
                            label: "fixture".into(),
                            entry_name: resolved.display_name.clone(),
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        PlacementIntent {
            key: PlacementKey {
                execution_node_id: node.clone(),
                job: weft_storage::jobs::JobKey {
                    namespace: "trove".into(),
                    command_id: id(),
                },
            },
            source_id,
            expected_source_revision: 1,
            association_id: None,
            artifact: "v1".into(),
            max_file_bytes: 512 * 1024 * 1024,
            expected_root: weft_storage::jobs::SourceTarget {
                id: resolved.id,
                name: resolved.display_name,
                version: resolved.version,
                size: resolved.size,
                directory: resolved.directory,
            },
            save_node_ids: vec![node],
            processing,
        }
    }

    pub fn count(&self, event: &str) -> usize {
        let events = std::fs::read_to_string(&self.events).unwrap();
        let count = events.lines().filter(|line| *line == event).count();
        if event == "read_cancelled" {
            read_diagnostics(&events);
        }
        count
    }
    pub async fn wait_event(&self, event: &str) {
        tokio::time::timeout(WAIT, async {
            while self.count(event) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
}

pub fn start(key: &PlacementKey) -> Start {
    Start {
        command_id: key.job.command_id.clone(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}
