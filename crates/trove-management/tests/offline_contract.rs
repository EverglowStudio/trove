#![cfg(unix)]
#![forbid(unsafe_code)]

#[allow(dead_code)] // Reuse the frozen generic process fixture without its other contracts.
mod scan_support;
#[allow(dead_code)] // Shared process harness also serves the broader Management contracts.
mod support;

use scan_support::{Harness, Provider, options};
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database,
    sea_query::{Alias, Expr, Query},
};
use std::{collections::BTreeMap, fs, path::Path, time::Duration};
use support::Fixture;
use tokio::io::AsyncWriteExt;
use trove_integration_protocol as protocol;
use trove_integration_sdk::Integration;
use trove_management::{ManagementStore, scan::ScanState};
use weft_plugin_host::{Endpoint, Executable, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, CancellationToken, ConnectError, DiscoverRequest,
    DiscoverResponse, Manifest, Plugin, PluginStream, ReadRequest, ResolveRequest, ResolveResponse,
    Server,
};
use weft_storage::jobs::JobRecord;

#[test]
#[ignore = "existing SDK fixture subprocess entrypoint"]
fn fixture_plugin() {
    serve(Fixture);
}

#[test]
#[ignore = "generic scan fixture subprocess entrypoint"]
fn scan_fixture_plugin() {
    serve(OfflineScanFixture::default());
}

/// The same real generic provider, with a cancellable observation held in its
/// child process. Publication and all other calls use the frozen fixture.
#[derive(Default)]
struct OfflineScanFixture {
    provider: Provider,
}
impl Integration for OfflineScanFixture {
    fn descriptor(&self) -> protocol::Descriptor {
        self.provider.descriptor()
    }
    async fn scan_step(
        &self,
        call: Call,
        input: protocol::ScanStepRequest,
        context: Vec<u8>,
    ) -> Result<protocol::ScanStepResponse, ConnectError> {
        let value: serde_json::Value = serde_json::from_slice(&context).unwrap();
        if value["mode"] == "blocked_observe" {
            let route: weft_core::routes::RouteLease =
                serde_json::from_value(value["route"].clone()).unwrap();
            route.validate().unwrap();
            assert_eq!(route.plugin_id, "scan-contract");
            assert_eq!(route.request_id, call.invocation.request_id);
            assert_eq!(route.attempt, call.invocation.attempt);
            assert_eq!(route.endpoint, weft_core::routes::RouteEndpoint::Direct);
            let mut event =
                tokio::net::UnixStream::connect(std::env::var_os("TROVE_SCAN_EVENTS").unwrap())
                    .await
                    .unwrap();
            event.write_all(b"o").await.unwrap();
            call.cancelled.cancelled().await;
            return Err(ConnectError::canceled("owned observation cancelled"));
        }
        self.provider.scan_step(call, input, context).await
    }
}
impl Plugin for OfflineScanFixture {
    fn manifest(&self) -> Manifest {
        self.provider.manifest()
    }
    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }
    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        self.provider.resolve(call, request).await
    }
    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        self.provider.discover(call, request).await
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.provider.read(call, request).await
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        self.provider.finish_call(call).await
    }
}

fn serve(plugin: impl weft_plugin_sdk::Plugin) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(plugin)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

async fn scan(state: &str) -> tempfile::TempDir {
    // Keep the database after the existing harness has closed all its owners.
    let temporary = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temporary.path().join("data.db").display());
    let h = Harness::database(Some(url)).await;
    // Retain both original child-process roles on this same Host. The generic
    // harness has already registered scan_fixture_plugin; no second owner opens.
    let mut executable = Executable::new(std::env::current_exe().unwrap());
    executable.args = vec![
        "--exact".into(),
        "fixture_plugin".into(),
        "--ignored".into(),
        "--nocapture".into(),
    ];
    executable.env.insert(
        "TROVE_FIXTURE_EVENTS".into(),
        h.events
            .local_addr()
            .unwrap()
            .as_pathname()
            .unwrap()
            .as_os_str()
            .to_owned(),
    );
    let plugin = h
        .host
        .register(Registration {
            plugin_id: "management-fixture".into(),
            artifact: "v1".into(),
            endpoint: Endpoint::Executable(executable),
            startup_timeout: Duration::from_secs(15),
            shutdown_timeout: Duration::from_secs(3),
        })
        .await
        .unwrap();
    h.management.attach_plugin(plugin, None).await.unwrap();
    let request = h.request().await;
    let id = request.command_id;
    let blocked = matches!(state, "interrupted" | "cancelled_owned");
    let execution = h
        .management
        .prepare_scan(
            request,
            options(if blocked {
                "blocked_observe"
            } else {
                "publish"
            }),
        )
        .await
        .unwrap();
    if blocked {
        // The frozen event helper bounds accept AND receipt of this real child
        // notification to the original 15 seconds; it does not poll or sleep.
        let _event = h.event(b'o').await;
        assert_eq!(
            h.management.store.scan(id).await.unwrap().state,
            ScanState::Observing
        );
        // Generic scans distinguish host interruption from explicit withdrawal.
        // Both operations join accepted work and retain its first Failure id.
        let failure = if state == "interrupted" {
            h.management.close().await.unwrap_err()
        } else {
            h.management.cancel_scan(id).await.unwrap_err()
        };
        assert_eq!(execution.wait().await.unwrap_err().id, failure.id);
        assert_eq!(h.management.wait_scan(id).await.unwrap_err().id, failure.id);
        assert_eq!(
            h.management.store.scan(id).await.unwrap().state,
            if state == "interrupted" {
                ScanState::Interrupted
            } else {
                ScanState::Cancelled
            }
        );
        assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
    } else {
        let prepared = execution.wait().await.unwrap();
        assert_eq!(prepared.state, ScanState::Prepared);
        assert_eq!(prepared.pages, 1);
        assert_eq!(prepared.records, 1);
        // Prepare persists the original publication intent without submitting
        // weft-ingest. The read-only checker must accept this real no-job reference.
        assert!(
            h.ingest
                .jobs()
                .list("trove", "", 128)
                .await
                .unwrap()
                .is_empty()
        );
        if state == "committed" {
            let committed = h
                .management
                .commit_scan(id, options("publish"))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(committed.state, ScanState::Committed);
            let jobs = h.ingest.jobs().list("trove", "", 128).await.unwrap();
            assert_eq!(jobs.len(), 1);
            let JobRecord::Compacted(proof) = &jobs[0] else {
                panic!("real recursive publication must save its proof before compacting");
            };
            assert_eq!(proof.targets, 3);
            assert_eq!(proof.published_files, 2);
            assert_eq!(
                proof.published_bytes,
                2 * scan_support::CONTENT.len() as u64
            );
        } else if state == "cancelled" {
            assert_eq!(
                h.management.cancel_scan(id).await.unwrap().state,
                ScanState::Cancelled
            );
        }
        assert!(h.finish().await.is_none());
    }
    temporary
}

fn snapshot(root: &Path) -> BTreeMap<String, (String, std::time::SystemTime)> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_str().unwrap().to_owned(),
                (
                    blake3::hash(&fs::read(entry.path()).unwrap())
                        .to_hex()
                        .to_string(),
                    entry.metadata().unwrap().modified().unwrap(),
                ),
            )
        })
        .collect()
}

async fn unchanged_check(root: &Path, state: Option<&str>) -> trove_management::Result<()> {
    let before = snapshot(root);
    let mut options =
        ConnectOptions::new(format!("sqlite:{}?mode=ro", root.join("data.db").display()));
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .map_sqlx_sqlite_opts(|options| {
            options
                .read_only(true)
                .create_if_missing(false)
                .immutable(true)
                .pragma("query_only", "ON")
        });
    let connection = Database::connect(options).await.unwrap();
    if let Some(state) = state {
        let query = Query::select()
            .column(Alias::new("state"))
            .from(Alias::new("trove_management_scan"))
            .to_owned();
        let rows = connection.query_all(&query).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].try_get::<String>("", "state").unwrap(), state);
    }
    let result = ManagementStore::check_offline(&connection).await;
    // A valid schema must still reject writes on the borrowed connection.
    let update = Query::update()
        .table(Alias::new("trove_management_metadata"))
        .value(Alias::new("sequence"), Expr::val(0))
        .to_owned();
    assert!(connection.execute(&update).await.is_err());
    connection.close().await.unwrap();
    assert_eq!(snapshot(root), before, "borrowed check changed DB/WAL/SHM");
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_durable_scan_states_and_unsubmitted_publication_intents_remain_valid() {
    for (case, state) in [
        ("interrupted", "interrupted"),
        ("prepared", "prepared"),
        ("committed", "committed"),
        ("cancelled", "cancelled"),
        ("cancelled_owned", "cancelled"),
    ] {
        let temporary = scan(case).await;
        unchanged_check(temporary.path(), Some(state))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_scan_payload_decode_and_sql_references_are_required() {
    for corrupt_payload in [true, false] {
        let temporary = scan("prepared").await;
        unchanged_check(temporary.path(), Some("prepared"))
            .await
            .unwrap();
        let connection = Database::connect(format!(
            "sqlite:{}?mode=rw",
            temporary.path().join("data.db").display()
        ))
        .await
        .unwrap();
        let mut query = Query::update();
        if corrupt_payload {
            query
                .table(Alias::new("trove_management_scan"))
                .value(Alias::new("request"), Expr::val(b"{}".to_vec()));
        } else {
            query.table(Alias::new("trove_management_scan_page")).value(
                Alias::new("scan_id"),
                Expr::val(uuid::Uuid::now_v7().to_string()),
            );
        }
        assert_eq!(
            connection
                .execute(&query.to_owned())
                .await
                .unwrap()
                .rows_affected(),
            1,
            "corruption must change one real stored row"
        );
        connection.close().await.unwrap();
        assert!(
            unchanged_check(temporary.path(), Some("prepared"))
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn shared_only_schema_is_rejected_without_initializing_product_tables() {
    let temporary = tempfile::tempdir().unwrap();
    let platform = weft_storage::Store::open(&format!(
        "sqlite:{}",
        temporary.path().join("data.db").display()
    ))
    .await
    .unwrap();
    platform.close().await.unwrap();
    assert!(unchanged_check(temporary.path(), None).await.is_err());
}
