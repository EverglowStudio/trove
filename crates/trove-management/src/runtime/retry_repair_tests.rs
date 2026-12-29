use super::*;
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::UnixListener, sync::Notify};
use trove_browser_contract::{
    Capture, CapturedMedia, CapturedPage, ScopedHeaders, media_id, unix_ms,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Server, Target,
};

const BODY: &[u8] = b"retry-repair-contract-bytes";

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

struct MiniHarness {
    root: tempfile::TempDir,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    host: Arc<Host>,
    route_owner: Arc<Owner>,
    routes: Arc<RouteRuntime>,
    logging: Arc<Logging>,
    ingest: Arc<IngestRuntime>,
    management: Arc<Management>,
}

impl MiniHarness {
    async fn open_with_db(db_url: String, cas_dir: PathBuf) -> Self {
        let root = tempfile::Builder::new()
            .prefix("rr-test-")
            .tempdir_in("/tmp")
            .unwrap();
        let platform = Arc::new(Store::open(&db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        let route_owner = Owner::open_existing(&db_url).await.unwrap();
        store.attach_owner(&route_owner);
        let logs = root.path().join("logs");
        store.attach_host_operations(logs.clone(), cas_dir.clone());
        let host = Arc::new(Host::new());
        let routes = weft_route::attach_routes(&route_owner, None, host.capacity())
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(FileStore::open(&cas_dir).unwrap()));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 30_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 4 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(logs, "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
        );
        Self {
            root,
            platform,
            files,
            host,
            route_owner,
            routes,
            logging,
            ingest,
            management,
        }
    }

    async fn finish(self) {
        let _ = self.management.close().await;
        self.host.close().await.unwrap();
        self.routes.close().await.unwrap();
        self.route_owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        self.root.close().unwrap();
    }
}

struct TogglePlugin {
    artifact: String,
    fail_reads: Arc<AtomicBool>,
    read_attempts: Arc<AtomicUsize>,
}

impl Plugin for TogglePlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            plugin_id: "trove.browser".into(),
            artifact: self.artifact.clone(),
            protocol_version: PROTOCOL_VERSION,
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(Target {
                id: request.target,
                display_name: "sample.bin".into(),
                version: "v1".into(),
                directory: false,
                size: Some(BODY.len() as u64),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })])))
    }

    async fn read(
        &self,
        call: Call,
        _request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        self.read_attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_reads.load(Ordering::SeqCst) {
            return Err(ConnectError::unavailable("synthetic transient error"));
        }
        Ok(Box::pin(async_stream::try_stream! {
            yield ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                offset: 0,
                data: BODY.to_vec(),
                ..Default::default()
            };
            yield ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: BODY.len() as u64,
                complete: true,
                ..Default::default()
            };
        }))
    }
}

struct RegisteredPluginServer {
    sock: PathBuf,
    stop: CancellationToken,
    join: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl RegisteredPluginServer {
    async fn start<P: Plugin + 'static>(
        h: &MiniHarness,
        plugin_id: &str,
        artifact: &str,
        plugin: P,
    ) -> Self {
        let sock = h.root.path().join(format!("{}.sock", new_id()));
        let listener = UnixListener::bind(&sock).unwrap();
        let stop = CancellationToken::new();
        let join = tokio::spawn(Server::new(plugin).unwrap().serve(listener, stop.clone()));
        h.management
            .register(
                Registration {
                    plugin_id: plugin_id.into(),
                    artifact: artifact.into(),
                    endpoint: Endpoint::DevelopmentSocket(sock.clone()),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                None,
            )
            .await
            .unwrap();
        Self { sock, stop, join }
    }

    async fn stop(self, h: &MiniHarness, plugin_id: &str) {
        let _ = h.management.remove_plugin(plugin_id).await;
        self.stop.cancel();
        self.join.await.unwrap().unwrap();
        let _ = std::fs::remove_file(self.sock);
    }
}

fn public_capture(suffix: &str) -> Capture {
    let now = unix_ms().unwrap();
    Capture {
        version: 1,
        capture_id: new_id(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: format!("https://origin-a.invalid/works/{suffix}"),
            title: format!("Work {suffix}"),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: format!("https://origin-a.invalid/media/{suffix}.bin"),
            display_name: format!("{suffix}.bin"),
            source_key: None,
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: Vec::new(),
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    }
}

// Install the real schema before the ingest and projection workers compete for
// the same SQLite writer. The retry windows start with a ready workspace.
async fn prepare_catalog(management: &Management, workspace: &str) {
    let store = &management.store;
    let library = store.library(workspace).unwrap();
    store
        .ensure_catalog_initialized(&library, "retry_repair_fixture")
        .await
        .unwrap();
}

async fn submit_and_fail_capture(
    h: &MiniHarness,
    ws: &str,
    cap: &Capture,
    artifact: &str,
) -> (Source, String) {
    let source = Source {
        id: new_id(),
        workspace_id: ws.into(),
        provider: "trove.browser".into(),
        remote_id: media_id(cap, &cap.media[0]).unwrap(),
        label: "Capture".into(),
        entry_name: cap.media[0].display_name.clone(),
        execution_node_id: h.platform.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(source.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd = new_id();
    h.management
        .submit(Submit {
            command_id: cmd.clone(),
            source_id: source.id.clone(),
            artifact: artifact.into(),
            max_file_bytes: 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let start = Start {
        command_id: cmd.clone(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        captured_file: Some(CapturedFileInput {
            capture_v1_json: cap.encode(unix_ms().unwrap()).unwrap(),
            media_id: media_id(cap, &cap.media[0]).unwrap(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    let _ = h
        .management
        .start(start)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    (source, cmd)
}

async fn assert_no_unstarted_pending_orphans(h: &MiniHarness) {
    let jobs = h
        .management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .jobs;
    for job in jobs {
        assert!(
            !(job.state == "pending" && job.attempt.unwrap_or(0) == 0),
            "unexpected orphaned pending(attempt=0) job {}",
            job.command_id
        );
    }
}

async fn run_disconnect_window_case(window: &str) {
    let dir = tempfile::Builder::new()
        .prefix("p1-1-win-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");
    let h = MiniHarness::open_with_db(db_url, cas_dir).await;

    let srv_v1 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v1",
        TogglePlugin {
            artifact: "v1".into(),
            fail_reads: Arc::new(AtomicBool::new(true)),
            read_attempts: Arc::new(AtomicUsize::new(0)),
        },
    )
    .await;
    prepare_catalog(&h.management, "ws-p1-1").await;
    let cap = public_capture(window);
    let (_, cmd_a) = submit_and_fail_capture(&h, "ws-p1-1", &cap, "v1").await;
    assert!(h.management.job(&cmd_a).await.unwrap().can_retry);

    srv_v1.stop(&h, "trove.browser").await;

    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let srv_v2 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v2",
        TogglePlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2.clone(),
        },
    )
    .await;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hook: AsyncTestHook = {
        let entered = entered.clone();
        let release = release.clone();
        Arc::new(move || {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
            })
        })
    };
    match window {
        "window1" => {
            *h.management
                .retry_after_bind_hook
                .lock()
                .expect("retry_after_bind_hook") = Some(hook);
        }
        "window2" => {
            *h.management
                .start_before_remember_hook
                .lock()
                .expect("start_before_remember_hook") = Some(hook);
        }
        _ => unreachable!(),
    }

    // Drive retry_job until the exact disconnect window, then drop the caller Future!
    let mut caller_future = Box::pin(h.management.retry_job(RetryJobRequest {
        command_id: cmd_a.clone(),
        ..Default::default()
    }));
    tokio::select! {
        biased;
        _ = entered.notified() => {}
        res = &mut caller_future => panic!("retry_job completed before hitting {window}: {}", res.is_ok()),
    }
    drop(caller_future);

    let cmd_b = h
        .management
        .job(&cmd_a)
        .await
        .unwrap()
        .replaced_by_command_id
        .expect("replacement link must be persisted before disconnect window");
    let mut admitted = h.management.admitted.subscribe();

    // Release the host-owned handoff so it finishes binding -> start -> remember -> execution.
    release.notify_one();

    // Deterministically await execution admission + completion without wall-clock sleeps.
    let done_b = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let execution = h
                .management
                .admission
                .lock()
                .expect("management admission")
                .executions
                .get(&cmd_b)
                .cloned();
            if let Some(execution) = execution {
                return execution.wait().await.unwrap();
            }
            let job_b = h.management.job(&cmd_b).await.unwrap();
            if job_b.state == "completed" {
                return job_b;
            }
            admitted.changed().await.unwrap();
        }
    })
    .await
    .expect("replacement B must complete after caller drop");

    assert_eq!(done_b.published_files, 1);
    assert_eq!(done_b.replaces_command_id.as_deref(), Some(cmd_a.as_str()));
    assert_eq!(attempts_v2.load(Ordering::SeqCst), 1);

    let job_a = h.management.job(&cmd_a).await.unwrap();
    assert!(!job_a.can_retry);
    assert_eq!(
        job_a.replaced_by_command_id.as_deref(),
        Some(cmd_b.as_str())
    );
    assert_no_unstarted_pending_orphans(&h).await;

    srv_v2.stop(&h, "trove.browser").await;
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_1_window_1_caller_drop_after_bind_still_runs_replacement_without_orphan() {
    run_disconnect_window_case("window1").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_1_window_2_caller_drop_before_remember_still_runs_replacement_without_orphan() {
    run_disconnect_window_case("window2").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_1_restart_recovers_unstarted_replacement_and_adopt_does_not_create_third_command() {
    let dir = tempfile::Builder::new()
        .prefix("p1-1-rec-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");

    // Part A: simulate crash immediately after bind_replacement_retry_job (B is Pending, attempt == 0).
    let (cmd_a, cmd_b) = {
        let h = MiniHarness::open_with_db(db_url.clone(), cas_dir.clone()).await;
        let srv_v1 = RegisteredPluginServer::start(
            &h,
            "trove.browser",
            "v1",
            TogglePlugin {
                artifact: "v1".into(),
                fail_reads: Arc::new(AtomicBool::new(true)),
                read_attempts: Arc::new(AtomicUsize::new(0)),
            },
        )
        .await;
        let cap = public_capture("crash-recovery");
        prepare_catalog(&h.management, "ws-rec").await;
        let (src, cmd_a) = submit_and_fail_capture(&h, "ws-rec", &cap, "v1").await;
        let binding_a = h.management.store.binding(&cmd_a).await.unwrap();
        let replay = binding_a.capture_replay.clone().expect("replay persisted");
        let cmd_b = new_id();
        let outcome = h
            .management
            .store
            .bind_replacement_retry_job(
                &cmd_a,
                Submit {
                    command_id: cmd_b.clone(),
                    source_id: src.id,
                    artifact: "v2".into(),
                    max_file_bytes: 1024,
                    start: Some(false),
                    ..Default::default()
                },
                Some(replay),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            store::jobs::BindReplacementOutcome::Created { .. }
        ));
        srv_v1.stop(&h, "trove.browser").await;
        h.finish().await;
        (cmd_a, cmd_b)
    };

    // Reopen and register v2 -> dispatch recovery automatically runs unstarted B once!
    let h2 = MiniHarness::open_with_db(db_url.clone(), cas_dir.clone()).await;
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let mut admitted_h2 = h2.management.admitted.subscribe();
    let srv_v2 = RegisteredPluginServer::start(
        &h2,
        "trove.browser",
        "v2",
        TogglePlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2.clone(),
        },
    )
    .await;

    let done_b = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let execution = h2
                .management
                .admission
                .lock()
                .expect("management admission")
                .executions
                .get(&cmd_b)
                .cloned();
            if let Some(execution) = execution {
                return execution.wait().await.unwrap();
            }
            let job_b = h2.management.job(&cmd_b).await.unwrap();
            if job_b.state == "completed" {
                return job_b;
            }
            admitted_h2.changed().await.unwrap();
        }
    })
    .await
    .expect("dispatch recovery must start and complete unstarted replacement B");
    assert_eq!(done_b.published_files, 1);
    assert_eq!(attempts_v2.load(Ordering::SeqCst), 1);
    assert!(matches!(
        h2.management
            .retry_job(RetryJobRequest {
                command_id: cmd_a.clone(),
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // Part B: when an unstarted replacement B2 already exists (before any dispatch trigger),
    // calling retry_job(A2) adopts B2 directly instead of creating a third command C2.
    let srv_v1_tmp = {
        srv_v2.stop(&h2, "trove.browser").await;
        RegisteredPluginServer::start(
            &h2,
            "trove.browser",
            "v1",
            TogglePlugin {
                artifact: "v1".into(),
                fail_reads: Arc::new(AtomicBool::new(true)),
                read_attempts: Arc::new(AtomicUsize::new(0)),
            },
        )
        .await
    };
    let cap2 = public_capture("adopt-existing");
    let (src2, cmd_a2) = submit_and_fail_capture(&h2, "ws-rec", &cap2, "v1").await;
    let replay2 = h2
        .management
        .store
        .binding(&cmd_a2)
        .await
        .unwrap()
        .capture_replay
        .expect("replay persisted");
    srv_v1_tmp.stop(&h2, "trove.browser").await;

    let attempts_v2_adopt = Arc::new(AtomicUsize::new(0));
    let srv_v2_adopt = RegisteredPluginServer::start(
        &h2,
        "trove.browser",
        "v2",
        TogglePlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2_adopt.clone(),
        },
    )
    .await;

    // Bind unstarted B2 AFTER v2 is already registered so no dispatch recovery runs yet.
    let cmd_b2 = new_id();
    let _ = h2
        .management
        .store
        .bind_replacement_retry_job(
            &cmd_a2,
            Submit {
                command_id: cmd_b2.clone(),
                source_id: src2.id,
                artifact: "v2".into(),
                max_file_bytes: 1024,
                start: Some(false),
                ..Default::default()
            },
            Some(replay2),
            None,
            None,
        )
        .await
        .unwrap();
    let jobs_before_adopt = h2
        .management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .jobs
        .len();

    let (adopted_id, exec) = h2
        .management
        .retry_job(RetryJobRequest {
            command_id: cmd_a2.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(adopted_id, cmd_b2, "retry_job(A2) must adopt unstarted B2");
    let done_b2 = exec.wait().await.unwrap();
    assert_eq!(done_b2.state, "completed");
    assert_eq!(done_b2.published_files, 1);
    assert_eq!(attempts_v2_adopt.load(Ordering::SeqCst), 1);
    let jobs_after_adopt = h2
        .management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .jobs
        .len();
    assert_eq!(
        jobs_after_adopt, jobs_before_adopt,
        "adopting B2 must never create a third command C2"
    );
    assert_no_unstarted_pending_orphans(&h2).await;

    srv_v2_adopt.stop(&h2, "trove.browser").await;
    h2.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_4_concurrent_global_and_single_repair_over_16_targets_never_double_projects_or_double_counts()
 {
    const TOTAL_PAGES: usize = 20;

    struct Gallery20Plugin;
    impl Plugin for Gallery20Plugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.gallery20".into(),
                artifact: "v1".into(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> std::result::Result<DiscoveryStream, ConnectError> {
            if request.target == "gallery-root" {
                let mut frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(Target {
                        id: "gallery-root".into(),
                        display_name: "Gallery 20".into(),
                        version: "v1".into(),
                        directory: true,
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                if !request.describe_only {
                    for idx in 1..=TOTAL_PAGES {
                        let name = format!("page-{idx:02}.png");
                        let payload = format!("page-bytes-{idx:02}");
                        let public_meta = serde_json::json!({
                            "author": { "external_id": { "namespace": "trove.gallery20", "value": "creator-20" } },
                            "work": { "external_id": { "namespace": "trove.gallery20", "value": "work-20" }, "title": "Gallery 20" },
                            "media": { "external_id": { "namespace": "trove.gallery20", "value": format!("p-{idx:02}") }, "name": name, "kind": "image" }
                        });
                        frame.targets.push(Target {
                            id: format!("child:{idx:02}"),
                            display_name: name,
                            version: "v1".into(),
                            directory: false,
                            size: Some(payload.len() as u64),
                            public_metadata: serde_json::to_vec(&public_meta).unwrap(),
                            ..Default::default()
                        });
                    }
                }
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            let idx = request
                .target
                .strip_prefix("child:")
                .ok_or_else(|| ConnectError::not_found("unknown child"))?
                .to_owned();
            let payload = format!("page-bytes-{idx}");
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: format!("page-{idx}.png"),
                    version: "v1".into(),
                    directory: false,
                    size: Some(payload.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            request: ReadRequest,
        ) -> std::result::Result<PluginStream, ConnectError> {
            let idx = request
                .target
                .id
                .strip_prefix("child:")
                .ok_or_else(|| ConnectError::not_found("unknown child"))?
                .to_owned();
            let payload = format!("page-bytes-{idx}").into_bytes();
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: payload.clone(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: payload.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let dir = tempfile::Builder::new()
        .prefix("p1-4-db-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");
    let h = MiniHarness::open_with_db(db_url, cas_dir).await;
    prepare_catalog(&h.management, "ws-p1-4").await;
    let srv = RegisteredPluginServer::start(&h, "trove.gallery20", "v1", Gallery20Plugin).await;

    let source = Source {
        id: new_id(),
        workspace_id: "ws-p1-4".into(),
        provider: "trove.gallery20".into(),
        remote_id: "gallery-root".into(),
        label: "Gallery 20".into(),
        entry_name: "Gallery 20".into(),
        execution_node_id: h.platform.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(source.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd_20 = new_id();
    h.management
        .submit(Submit {
            command_id: cmd_20.clone(),
            source_id: source.id,
            artifact: "v1".into(),
            max_file_bytes: 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let done = h
        .management
        .start(Start {
            command_id: cmd_20.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(done.state, "completed");
    assert_eq!(done.published_files, TOTAL_PAGES as u64);

    // Flip all 20 targets (crossing the 16-target chunk boundary!) back to unprojected and remove plugin.
    assert_eq!(
        h.platform
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_ingest_target"))
                    .value(Alias::new("projected"), false)
                    .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_20))
                    .and_where(Expr::col(Alias::new("projected")).eq(true)),
            )
            .await
            .unwrap()
            .rows_affected(),
        TOTAL_PAGES as u64
    );
    srv.stop(&h, "trove.gallery20").await;

    // Hold the workspace projection_lock while spawning concurrent global + single-command repairs.
    let held_lock = h.management.projection_lock("ws-p1-4").lock_owned().await;
    let repair_lock = h.management.projection_repair_lock(&cmd_20);
    let m1 = h.management.clone();
    let m2 = h.management.clone();
    let cmd_clone = cmd_20.clone();
    let t_global = tokio::spawn(async move { m1.repair_pending_projections(None).await.unwrap() });
    let t_single = tokio::spawn(async move {
        m2.repair_pending_projections(Some(&cmd_clone))
            .await
            .unwrap()
    });
    // Deterministically wait until the first repair acquires `projection_repair_lock`
    // and blocks on `held_lock` (`projection_lock`) without wall-clock sleeps.
    tokio::time::timeout(Duration::from_secs(5), async {
        while repair_lock.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("repair task must acquire per-command repair lock while projection_lock is held");
    drop(held_lock);

    let (r_global, r_single) = tokio::join!(t_global, t_single);
    let r_global = r_global.unwrap();
    let r_single = r_single.unwrap();

    assert_eq!(
        r_global.targets_projected + r_single.targets_projected,
        TOTAL_PAGES as u64,
        "sum of confirmed projected targets across concurrent repairs must equal exact count (got global={}, single={})",
        r_global.targets_projected,
        r_single.targets_projected
    );
    assert!(
        (r_global.targets_projected == TOTAL_PAGES as u64 && r_single.targets_projected == 0)
            || (r_global.targets_projected == 0
                && r_single.targets_projected == TOTAL_PAGES as u64),
        "per-command repair serialization must assign all 20 targets to one caller and 0 to the other (global={}, single={})",
        r_global.targets_projected,
        r_single.targets_projected
    );
    assert_eq!(r_global.targets_remaining, 0);
    assert_eq!(r_single.targets_remaining, 0);
    assert_eq!(r_global.jobs_repaired + r_single.jobs_repaired, 1);

    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_11_12_pre_claim_scratch_failure_withdraws_replacement_and_clears_both_link_directions()
{
    let dir = tempfile::Builder::new()
        .prefix("p1-11-scratch-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");

    // Open a harness with a tiny scratch budget (16 bytes) so any plugin with `uses_scratch = true`
    // and `max_file_bytes = 1024` deterministically fails scratch admission BEFORE its first claim!
    let root = tempfile::Builder::new()
        .prefix("rr-scratch-")
        .tempdir_in("/tmp")
        .unwrap();
    let platform = Arc::new(Store::open(&db_url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    let route_owner = Owner::open_existing(&db_url).await.unwrap();
    store.attach_owner(&route_owner);
    let logs = root.path().join("logs");
    store.attach_host_operations(logs.clone(), cas_dir.clone());
    let host = Arc::new(Host::new());
    let routes = weft_route::attach_routes(&route_owner, None, host.capacity())
        .await
        .unwrap();
    let files = Arc::new(ManagedFiles::new(FileStore::open(&cas_dir).unwrap()));
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.path().join("staging"),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(logs, "info").unwrap());
    let scratch = crate::scratch::ScratchAdmission::new(
        crate::scratch::ScratchLocation::explicit(root.path().join("missing-scratch-dir")),
        crate::scratch::ScratchPolicy {
            min_headroom_bytes: 0,
            max_shared_usage_bytes: 16,
            safety_margin_bytes: 0,
            default_reservation_bytes: 1024,
            recheck_interval: Duration::from_millis(50),
        },
    );
    let management = Management::new_with_admissions(
        store,
        platform.clone(),
        ingest.clone(),
        host.clone(),
        Some(routes.clone()),
        logging.clone(),
        None,
        Some(scratch),
    );
    let h = MiniHarness {
        root,
        platform,
        files,
        host,
        route_owner,
        routes,
        logging,
        ingest,
        management,
    };

    // Register v1 via DevelopmentSocket (`uses_scratch = false`) so initial attempt fails on read.
    let srv_v1 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v1",
        TogglePlugin {
            artifact: "v1".into(),
            fail_reads: Arc::new(AtomicBool::new(true)),
            read_attempts: Arc::new(AtomicUsize::new(0)),
        },
    )
    .await;
    let cap = public_capture("scratch-fail");
    let (_, cmd_a) = submit_and_fail_capture(&h, "ws-scratch", &cap, "v1").await;
    assert!(h.management.job(&cmd_a).await.unwrap().can_retry);
    srv_v1.stop(&h, "trove.browser").await;

    // Register v2 via `host.register` + `attach_plugin` (`uses_scratch = true`) so replacement B
    // passes `remember_start` and then fails scratch admission BEFORE its first ingest claim!
    let sock_v2 = h.root.path().join(format!("{}.sock", new_id()));
    let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
    let stop_v2 = CancellationToken::new();
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let join_v2 = tokio::spawn(
        Server::new(TogglePlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2.clone(),
        })
        .unwrap()
        .serve(listener_v2, stop_v2.clone()),
    );
    let handle_v2 = h
        .host
        .register(Registration {
            plugin_id: "trove.browser".into(),
            artifact: "v2".into(),
            endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        })
        .await
        .unwrap();
    h.management.attach_plugin(handle_v2, None).await.unwrap();

    let (cmd_b, exec_b) = h
        .management
        .retry_job(RetryJobRequest {
            command_id: cmd_a.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(cmd_b, cmd_a);
    let err_b = exec_b.wait().await.unwrap_err();
    assert_eq!(attempts_v2.load(Ordering::SeqCst), 0);
    let _ = err_b;

    // B must be withdrawn to Cancelled (attempt == 0), ZERO Pending(attempt == 0) orphans,
    // and BOTH directions of the replacement link cleared so A is retryable again!
    let job_b = h.management.job(&cmd_b).await.unwrap();
    assert_eq!(job_b.state, "cancelled");
    assert_eq!(job_b.attempt, Some(0));
    assert_eq!(job_b.replaces_command_id, None);

    let job_a = h.management.job(&cmd_a).await.unwrap();
    assert_eq!(job_a.replaced_by_command_id, None);
    assert!(job_a.can_retry);
    assert_no_unstarted_pending_orphans(&h).await;

    let _ = h.management.remove_plugin("trove.browser").await;
    stop_v2.cancel();
    join_v2.await.unwrap().unwrap();
    let _ = std::fs::remove_file(sock_v2);
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_8_body_conflict_does_not_suppress_retryable_repair_of_unrelated_transient_target() {
    use crate::store::records::TargetProjectionBodyState;
    use trove_core::library::{
        ItemMutation, ItemRef,
        catalog::{
            ExternalId, WORK_TYPE,
            projection::{PublicationMetadata, WorkBodyPatch, WorkMetadataPatch},
        },
    };

    let dir = tempfile::Builder::new()
        .prefix("p1-8-bg-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");
    let h = MiniHarness::open_with_db(db_url, cas_dir).await;
    let workspace = "ws-p1-8";
    let library = h.management.store.library(workspace).unwrap();
    library.catalog().initialize().await.unwrap();

    let provider_body = format!(
        "PROVIDER_BODY\n{}",
        "Long provider body for background retry masking check. ".repeat(64)
    );
    let user_body = format!(
        "USER_BODY\n{}",
        "User unlocked body that must stay fenced during retry. ".repeat(64)
    );

    // 2-target gallery plugin: target 1 is a healthy file on Work 1 (which we will temporarily
    // tombstone to trigger a retryable failure), target 2 is a file on Work 2 (which has a body conflict).
    struct TwoTargetPlugin {
        provider_body: String,
    }
    impl Plugin for TwoTargetPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.p18".into(),
                artifact: "v1".into(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> std::result::Result<DiscoveryStream, ConnectError> {
            if request.target == "root" {
                let mut frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(Target {
                        id: "root".into(),
                        display_name: "Root".into(),
                        version: "v1".into(),
                        directory: true,
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                };
                if !request.describe_only {
                    let meta1 = serde_json::json!({
                        "work": { "external_id": { "namespace": "trove.p18", "value": "w1" }, "title": "Work 1" },
                        "media": { "external_id": { "namespace": "trove.p18", "value": "m1" }, "name": "a.bin", "kind": "image" }
                    });
                    let meta2 = serde_json::json!({
                        "work": {
                            "external_id": { "namespace": "trove.p18", "value": "w2" },
                            "title": "Work 2",
                            "body": self.provider_body,
                            "body_format": "markdown"
                        },
                        "media": { "external_id": { "namespace": "trove.p18", "value": "m2" }, "name": "b.bin", "kind": "image" }
                    });
                    frame.targets.push(Target {
                        id: "child:a".into(),
                        display_name: "a.bin".into(),
                        version: "v1".into(),
                        directory: false,
                        size: Some(4),
                        public_metadata: serde_json::to_vec(&meta1).unwrap(),
                        ..Default::default()
                    });
                    frame.targets.push(Target {
                        id: "child:b".into(),
                        display_name: "b.bin".into(),
                        version: "v1".into(),
                        size: Some(4),
                        directory: false,
                        public_metadata: serde_json::to_vec(&meta2).unwrap(),
                        ..Default::default()
                    });
                }
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "x.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(4),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> std::result::Result<PluginStream, ConnectError> {
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: b"abcd".to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: 4,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let srv = RegisteredPluginServer::start(
        &h,
        "trove.p18",
        "v1",
        TwoTargetPlugin {
            provider_body: provider_body.clone(),
        },
    )
    .await;
    let source = Source {
        id: new_id(),
        workspace_id: workspace.into(),
        provider: "trove.p18".into(),
        remote_id: "root".into(),
        label: "P18".into(),
        entry_name: "P18".into(),
        execution_node_id: h.platform.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(source.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd = new_id();
    h.management
        .submit(Submit {
            command_id: cmd.clone(),
            source_id: source.id,
            artifact: "v1".into(),
            max_file_bytes: 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let done = h
        .management
        .start(Start {
            command_id: cmd.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(done.state, "completed");
    srv.stop(&h, "trove.p18").await;

    // Look up targets, mark BOTH unprojected; tombstone target A's File item (retryable transient)
    // and seed durable body conflict on target B!
    let key = weft_ingest::jobs::JobKey {
        namespace: "trove".into(),
        command_id: cmd.clone(),
    };
    let targets = h.ingest.jobs().targets(&key, "", 10).await.unwrap();
    let target_a = targets.iter().find(|t| t.source.id == "child:a").unwrap();
    let target_b = targets.iter().find(|t| t.source.id == "child:b").unwrap();
    let file_a_id = target_a.item_id.clone().unwrap();
    let work2_id = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: "trove.p18".into(),
                value: "w2".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let meta2 = PublicationMetadata::parse(&target_b.source.public_metadata).unwrap();
    let baseline_b = h
        .management
        .store
        .capture_target_body_baseline(&library, "trove.p18", None, &meta2, false)
        .await
        .unwrap();
    library
        .catalog()
        .patch_work_metadata(
            &work2_id,
            &WorkMetadataPatch {
                body: WorkBodyPatch::Set {
                    text: user_body.clone(),
                },
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let work2_key = meta2
        .work_external_id_scoped(
            "trove.p18",
            &trove_core::library::catalog::identity::AccountScope::Shared,
        )
        .unwrap()
        .key()
        .unwrap();
    h.management
        .store
        .save_target_projection_body_state(&TargetProjectionBodyState {
            version: 1,
            workspace_id: workspace.into(),
            command_id: cmd.clone(),
            target_key: target_b.key.clone(),
            work_key: work2_key,
            baseline: baseline_b,
            conflicted: false,
        })
        .await
        .unwrap();
    // Temporarily delete target A's File item -> retryable failure on target A!
    library
        .apply(
            format!("tombstone-a-{}", new_id()),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(file_a_id.clone()),
            }],
        )
        .await
        .unwrap();
    h.platform
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_target"))
                .value(Alias::new("projected"), false)
                .and_where(Expr::col(Alias::new("command_id")).eq(&cmd))
                .and_where(
                    Expr::col(Alias::new("target_key"))
                        .is_in([target_a.key.clone(), target_b.key.clone()]),
                ),
        )
        .await
        .unwrap();

    // Pass 1: target A has a retryable transient failure AND target B has a body conflict ->
    // `has_retryable_failure` MUST be `true` so the background worker retries target A!
    let (resp1, retryable1) = h
        .management
        .repair_pending_projections_detailed(Some(&cmd), None)
        .await
        .unwrap();
    assert_eq!(resp1.targets_remaining, 2);
    assert!(
        retryable1,
        "body conflict on target B must NOT suppress background retry of transient target A"
    );

    // Restore target A's File item -> Pass 2 projects target A and returns `retryable == false`
    // because only permanently fenced target B remains!
    library
        .apply(
            format!("restore-a-{}", new_id()),
            None,
            vec![ItemMutation::Restore {
                item: ItemRef::Id(file_a_id),
            }],
        )
        .await
        .unwrap();
    let (resp2, retryable2) = h
        .management
        .repair_pending_projections_detailed(Some(&cmd), None)
        .await
        .unwrap();
    assert_eq!(resp2.targets_projected, 1);
    assert_eq!(resp2.targets_remaining, 1);
    assert!(
        !retryable2,
        "once only body-conflicted target B remains, background loop must stop retrying"
    );
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&work2_id)
            .await
            .unwrap()
            .as_deref(),
        Some(user_body.as_str())
    );

    h.finish().await;
}

#[test]
fn job_proto_fields_24_to_29_binary_and_json_roundtrip_never_alias() {
    use buffa::Message;

    let cases = [
        Job {
            command_id: "cmd-pause-only".into(),
            source_id: "src-1".into(),
            state: "running".into(),
            workspace_id: "ws-alpha".into(),
            can_pause: true,
            can_resume: false,
            can_retry: false,
            replaced_by_command_id: None,
            replaces_command_id: None,
            ..Default::default()
        },
        Job {
            command_id: "cmd-resume-only".into(),
            source_id: "src-2".into(),
            state: "paused".into(),
            workspace_id: "ws-beta".into(),
            can_pause: false,
            can_resume: true,
            can_retry: false,
            replaced_by_command_id: Some("cmd-successor".into()),
            replaces_command_id: Some("cmd-predecessor".into()),
            ..Default::default()
        },
        Job {
            command_id: "cmd-retry-only".into(),
            source_id: "src-3".into(),
            state: "failed".into(),
            workspace_id: "ws-gamma".into(),
            can_pause: false,
            can_resume: false,
            can_retry: true,
            replaced_by_command_id: None,
            replaces_command_id: Some("cmd-prev-failed".into()),
            ..Default::default()
        },
        Job {
            command_id: "cmd-all-set".into(),
            source_id: "src-4".into(),
            state: "failed".into(),
            workspace_id: "ws-all".into(),
            can_pause: true,
            can_resume: true,
            can_retry: true,
            replaced_by_command_id: Some("cmd-next-28".into()),
            replaces_command_id: Some("cmd-prev-29".into()),
            ..Default::default()
        },
    ];

    for original in &cases {
        // Binary wire round-trip
        let wire = original.encode_to_vec();
        let decoded = Job::decode_from_slice(&wire).expect("binary decode Job");
        assert_eq!(decoded.workspace_id, original.workspace_id);
        assert_eq!(decoded.can_pause, original.can_pause);
        assert_eq!(decoded.can_resume, original.can_resume);
        assert_eq!(decoded.can_retry, original.can_retry);
        assert_eq!(
            decoded.replaced_by_command_id,
            original.replaced_by_command_id
        );
        assert_eq!(decoded.replaces_command_id, original.replaces_command_id);

        // JSON wire round-trip
        let json = serde_json::to_string(original).expect("json encode Job");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("json value");
        assert_eq!(parsed["workspaceId"], original.workspace_id);
        assert_eq!(
            parsed
                .get("canPause")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            original.can_pause
        );
        assert_eq!(
            parsed
                .get("canResume")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            original.can_resume
        );
        assert_eq!(
            parsed
                .get("canRetry")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            original.can_retry
        );
        match &original.replaced_by_command_id {
            Some(v) => assert_eq!(parsed["replacedByCommandId"], *v),
            None => assert!(parsed.get("replacedByCommandId").is_none()),
        }
        match &original.replaces_command_id {
            Some(v) => assert_eq!(parsed["replacesCommandId"], *v),
            None => assert!(parsed.get("replacesCommandId").is_none()),
        }
        let from_json: Job = serde_json::from_str(&json).expect("json decode Job");
        assert_eq!(from_json.workspace_id, original.workspace_id);
        assert_eq!(from_json.can_pause, original.can_pause);
        assert_eq!(from_json.can_resume, original.can_resume);
        assert_eq!(from_json.can_retry, original.can_retry);
        assert_eq!(
            from_json.replaced_by_command_id,
            original.replaced_by_command_id
        );
        assert_eq!(from_json.replaces_command_id, original.replaces_command_id);
    }

    // Verify exact protobuf field tags 24..=29 on the all-set binary payload so
    // `can_pause` (25), `can_resume` (26), `can_retry` (27), `replaced_by_command_id` (28),
    // and `replaces_command_id` (29) can never silently shift or alias.
    let all_wire = cases[3].encode_to_vec();
    let expected_tags: &[(&str, [u8; 2])] = &[
        ("workspace_id=24 (len-delim)", [0xC2, 0x01]),
        ("can_pause=25 (varint)", [0xC8, 0x01]),
        ("can_resume=26 (varint)", [0xD0, 0x01]),
        ("can_retry=27 (varint)", [0xD8, 0x01]),
        ("replaced_by_command_id=28 (len-delim)", [0xE2, 0x01]),
        ("replaces_command_id=29 (len-delim)", [0xEA, 0x01]),
    ];
    for (label, tag) in expected_tags {
        assert!(
            all_wire.windows(2).any(|w| w == tag),
            "missing expected protobuf tag for {label}"
        );
    }

    // Verify `deny_unknown_fields` on RetryJobRequest and RepairProjectionsRequest.
    let valid_retry: RetryJobRequest = serde_json::from_str(
        r#"{"commandId":"01950000-0000-7000-8000-000000000001","returnOnAdmission":true,"workspaceId":"ws-a"}"#,
    )
    .expect("valid RetryJobRequest JSON");
    assert_eq!(valid_retry.workspace_id.as_deref(), Some("ws-a"));
    assert!(
        serde_json::from_str::<RetryJobRequest>(
            r#"{"commandId":"01950000-0000-7000-8000-000000000001","unexpectedField":true}"#
        )
        .is_err(),
        "RetryJobRequest must reject unknown JSON fields"
    );

    let valid_repair: RepairProjectionsRequest =
        serde_json::from_str(r#"{"workspaceId":"ws-a"}"#).expect("valid RepairProjectionsRequest");
    assert_eq!(valid_repair.workspace_id.as_deref(), Some("ws-a"));
    assert!(
        serde_json::from_str::<RepairProjectionsRequest>(
            r#"{"workspaceId":"ws-a","unknownExtra":123}"#
        )
        .is_err(),
        "RepairProjectionsRequest must reject unknown JSON fields"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_workspace_rpc_pause_resume_cancel_retry_repair_have_zero_side_effects() {
    use crate::api::ManagementService;
    use buffa::Message;
    use connectrpc::{ErrorCode, HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;

    let dir = tempfile::Builder::new()
        .prefix("xws-rpc-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");
    let h = MiniHarness::open_with_db(db_url, cas_dir).await;

    let attempts_v1 = Arc::new(AtomicUsize::new(0));
    let srv_v1 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v1",
        TogglePlugin {
            artifact: "v1".into(),
            fail_reads: Arc::new(AtomicBool::new(true)),
            read_attempts: attempts_v1.clone(),
        },
    )
    .await;

    // 1. Failed retryable capture job in workspace `ws-a`.
    let cap = public_capture("xws-cap");
    let (_src_fail, cmd_failed_a) = submit_and_fail_capture(&h, "ws-a", &cap, "v1").await;

    // 2. Paused restartable job in workspace `ws-a` (can_resume == true).
    let src_paused_id = new_id();
    let node_id = h.platform.identity().await.unwrap();
    h.management
        .store
        .mutate(Mutation {
            command_id: new_id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: src_paused_id.clone(),
                        workspace_id: "ws-a".into(),
                        provider: "trove.browser".into(),
                        remote_id: "xws-paused-src".into(),
                        label: "Paused Source".into(),
                        entry_name: "paused.bin".into(),
                        execution_node_id: node_id,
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
    let cmd_paused_a = new_id();
    h.management
        .submit(Submit {
            command_id: cmd_paused_a.clone(),
            source_id: src_paused_id,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let start_paused = Start {
        command_id: cmd_paused_a.clone(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Local(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    h.management
        .store
        .remember_start(&start_paused, false, false, None, None)
        .await
        .unwrap();
    let paused_binding = h.management.store.binding(&cmd_paused_a).await.unwrap();
    let _ = h
        .ingest
        .pause_by_user(&paused_binding.request.key)
        .await
        .unwrap();

    // Upgrade plugin to `v2` so an unauthorized RetryJob would otherwise create replacement B.
    srv_v1.stop(&h, "trove.browser").await;
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let srv_v2 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v2",
        TogglePlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2.clone(),
        },
    )
    .await;

    let before_failed = h.management.job(&cmd_failed_a).await.unwrap();
    assert_eq!(before_failed.workspace_id, "ws-a");
    assert!(before_failed.can_retry);
    assert!(before_failed.replaced_by_command_id.is_none());
    let before_paused = h.management.job(&cmd_paused_a).await.unwrap();
    assert_eq!(before_paused.workspace_id, "ws-a");
    assert_eq!(before_paused.state, "paused");
    assert!(before_paused.can_resume);
    let initial_binding_count = h.management.store.binding_ids("", 100).await.unwrap().len();

    let allow: crate::rpc::Authorizer = Arc::new(|_| Ok(()));
    let routers = [
        crate::rpc::Rpc::new(h.management.clone(), allow.clone()).with_workspace_scope("ws-b"),
        crate::rpc::Rpc::new(h.management.clone(), allow.clone())
            .with_trash_scope(crate::recently_deleted::TrashScope::library_owner("ws-b").unwrap()),
    ];

    for rpc in &routers {
        for (requested_ws, expected_code) in [
            (Some("ws-a".to_owned()), ErrorCode::PermissionDenied),
            (None, ErrorCode::NotFound),
            (Some("ws-b".to_owned()), ErrorCode::NotFound),
        ] {
            let key_paused = JobKey {
                command_id: cmd_paused_a.clone(),
                workspace_id: requested_ws.clone(),
                ..Default::default()
            };
            let key_paused_bytes = Bytes::from(key_paused.encode_to_vec());
            let key_paused_view = JobKey::decode_view(&key_paused_bytes).unwrap();

            let err = rpc
                .pause_job(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&key_paused_view, &key_paused_bytes),
                )
                .await
                .err()
                .expect("cross-workspace pause_job must fail closed");
            assert_eq!(err.code, expected_code);

            let err = rpc
                .resume_job(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&key_paused_view, &key_paused_bytes),
                )
                .await
                .err()
                .expect("cross-workspace resume_job must fail closed");
            assert_eq!(err.code, expected_code);

            let err = rpc
                .cancel_job(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&key_paused_view, &key_paused_bytes),
                )
                .await
                .err()
                .expect("cross-workspace cancel_job must fail closed");
            assert_eq!(err.code, expected_code);

            let retry_req = RetryJobRequest {
                command_id: cmd_failed_a.clone(),
                return_on_admission: true,
                workspace_id: requested_ws.clone(),
                ..Default::default()
            };
            let retry_bytes = Bytes::from(retry_req.encode_to_vec());
            let retry_view = RetryJobRequest::decode_view(&retry_bytes).unwrap();
            let err = rpc
                .retry_job(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&retry_view, &retry_bytes),
                )
                .await
                .err()
                .expect("cross-workspace retry_job must fail closed");
            assert_eq!(err.code, expected_code);

            let repair_req = RepairProjectionsRequest {
                command_id: Some(cmd_failed_a.clone()),
                workspace_id: requested_ws.clone(),
                ..Default::default()
            };
            let repair_bytes = Bytes::from(repair_req.encode_to_vec());
            let repair_view = RepairProjectionsRequest::decode_view(&repair_bytes).unwrap();
            let err = rpc
                .repair_projections(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&repair_view, &repair_bytes),
                )
                .await
                .err()
                .expect("cross-workspace repair_projections must fail closed");
            assert_eq!(err.code, expected_code);

            let key_failed = JobKey {
                command_id: cmd_failed_a.clone(),
                workspace_id: requested_ws,
                ..Default::default()
            };
            let key_failed_bytes = Bytes::from(key_failed.encode_to_vec());
            let key_failed_view = JobKey::decode_view(&key_failed_bytes).unwrap();
            let err = rpc
                .get_job(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&key_failed_view, &key_failed_bytes),
                )
                .await
                .err()
                .expect("cross-workspace get_job must fail closed");
            assert_eq!(err.code, expected_code);

            let err = rpc
                .get_job_progress(
                    RequestContext::new(Default::default()),
                    ServiceRequest::from_parts(&key_failed_view, &key_failed_bytes),
                )
                .await
                .err()
                .expect("cross-workspace get_job_progress must fail closed");
            assert_eq!(err.code, expected_code);
        }
    }

    // Verify ZERO side effects on workspace `ws-a`!
    let after_failed = h.management.job(&cmd_failed_a).await.unwrap();
    assert_eq!(after_failed.state, "failed");
    assert!(after_failed.can_retry);
    assert!(after_failed.replaced_by_command_id.is_none());
    let after_paused = h.management.job(&cmd_paused_a).await.unwrap();
    assert_eq!(after_paused.state, "paused");
    assert!(after_paused.paused_by_user);
    assert!(after_paused.can_resume);
    assert_eq!(
        h.management.store.binding_ids("", 100).await.unwrap().len(),
        initial_binding_count,
        "cross-workspace requests must never bind replacement jobs"
    );
    assert_eq!(
        attempts_v2.load(Ordering::SeqCst),
        0,
        "cross-workspace requests must never wake or invoke plugins"
    );

    drop(routers);
    srv_v2.stop(&h, "trove.browser").await;
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rolling_fencing_retry_standby_handoff_no_third_command_and_secret_free() {
    use trove_browser_contract::CapturedHeader;
    use weft_storage::WriterFence;

    async fn set_owner_fence(owner: &Owner, fence: WriterFence) {
        owner
            .storage(move |store| {
                Box::pin(async move {
                    store.set_writer_fence(fence);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    let dir = tempfile::Builder::new()
        .prefix("rolling-retry-fence-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");
    let logs_a = dir.path().join("logs-a");
    let logs_b = dir.path().join("logs-b");

    // 1. Open Host A at epoch 2.
    let platform_a = Arc::new(Store::open(&db_url).await.unwrap());
    let epoch_a = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    let owner_a = Owner::open_existing(&db_url).await.unwrap();
    set_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_a,
            holder_id: "host-a".into(),
        },
    )
    .await;
    let mut store_a = ManagementStore::open(&platform_a).await.unwrap();
    store_a.attach_owner(&owner_a);
    store_a.attach_host_operations(logs_a.clone(), cas_dir.clone());
    let host_a = Arc::new(Host::new());
    let routes_a = weft_route::attach_routes(&owner_a, None, host_a.capacity())
        .await
        .unwrap();
    let files_a = Arc::new(ManagedFiles::new(FileStore::open(&cas_dir).unwrap()));
    let ingest_a = Arc::new(
        IngestRuntime::open(
            platform_a.clone(),
            files_a.clone(),
            dir.path().join("staging-a"),
            Config {
                provider_capacity: host_a.capacity(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging_a = Arc::new(Logging::open(logs_a.clone(), "info").unwrap());
    let mgmt_a = Management::new(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        Some(routes_a.clone()),
        logging_a.clone(),
    );
    let ws = "ws-rolling-retry";

    // Register v1 plugin on Host A.
    let sock_v1 = dir.path().join("v1.sock");
    let listener_v1 = UnixListener::bind(&sock_v1).unwrap();
    let stop_v1 = CancellationToken::new();
    let stop_v1_bg = stop_v1.clone();
    let attempts_v1 = Arc::new(AtomicUsize::new(0));
    let server_v1 = Server::new(TogglePlugin {
        artifact: "v1".into(),
        fail_reads: Arc::new(AtomicBool::new(true)),
        read_attempts: attempts_v1.clone(),
    })
    .unwrap();
    let task_v1 = tokio::spawn(async move { server_v1.serve(listener_v1, stop_v1_bg).await });
    mgmt_a
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v1),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();

    prepare_catalog(&mgmt_a, ws).await;
    // Part 1a: a capture carrying secret auth/cookie/tokenized URL fails without
    // persisting ANY replay spec or secret material into SQL or logs.
    let secret_token = "SECRET_RETRY_BEARER_TOKEN_XYZ987";
    let secret_cookie = "SECRET_RETRY_COOKIE_ABC654";
    let private_media_url =
        "https://origin-a.invalid/media/private.bin?access_token=PRIVATE_TOK_111";
    let mut secret_cap = public_capture("rolling-secret-item");
    secret_cap.media[0].url = private_media_url.into();
    secret_cap.media[0].headers = ScopedHeaders {
        origin: "https://origin-a.invalid".into(),
        values: vec![
            CapturedHeader {
                name: "authorization".into(),
                value: format!("Bearer {secret_token}"),
            },
            CapturedHeader {
                name: "cookie".into(),
                value: format!("sid={secret_cookie}"),
            },
        ],
    };
    let secret_src = Source {
        id: new_id(),
        workspace_id: ws.into(),
        provider: "trove.browser".into(),
        remote_id: media_id(&secret_cap, &secret_cap.media[0]).unwrap(),
        label: "Private Capture".into(),
        entry_name: secret_cap.media[0].display_name.clone(),
        execution_node_id: platform_a.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    mgmt_a
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(secret_src.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd_secret = new_id();
    mgmt_a
        .submit(Submit {
            command_id: cmd_secret.clone(),
            source_id: secret_src.id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let exec_secret = mgmt_a
        .start(Start {
            command_id: cmd_secret.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            captured_file: Some(CapturedFileInput {
                capture_v1_json: serde_json::to_vec(&secret_cap).unwrap(),
                media_id: media_id(&secret_cap, &secret_cap.media[0]).unwrap(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(exec_secret.wait().await.is_err());
    let secret_job = mgmt_a.job(&cmd_secret).await.unwrap();
    assert_eq!(secret_job.state, "failed");
    assert!(
        !secret_job.can_retry,
        "capture carrying secret token/headers must NOT be marked retryable"
    );
    assert!(
        mgmt_a
            .store
            .binding(&cmd_secret)
            .await
            .unwrap()
            .capture_replay
            .is_none()
    );

    // Part 1b: a public retryable capture fails on v1 and retains secret-free replay spec.
    let cap = public_capture("rolling-retry-item");
    let src = Source {
        id: new_id(),
        workspace_id: ws.into(),
        provider: "trove.browser".into(),
        remote_id: media_id(&cap, &cap.media[0]).unwrap(),
        label: "Rolling Retry Source".into(),
        entry_name: cap.media[0].display_name.clone(),
        execution_node_id: platform_a.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    mgmt_a
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(src.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd_a = new_id();
    mgmt_a
        .submit(Submit {
            command_id: cmd_a.clone(),
            source_id: src.id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let capture_bytes = serde_json::to_vec(&cap).unwrap();
    let exec_a = mgmt_a
        .start(Start {
            command_id: cmd_a.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            captured_file: Some(CapturedFileInput {
                capture_v1_json: capture_bytes,
                media_id: media_id(&cap, &cap.media[0]).unwrap(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(exec_a.wait().await.is_err());
    assert_eq!(mgmt_a.job(&cmd_a).await.unwrap().state, "failed");
    assert!(mgmt_a.job(&cmd_a).await.unwrap().can_retry);

    // 2. Open Host B in Standby: must spawn 0 projection repair loops and reject
    //    `retry_job` + `repair_pending_projections` with `Error::Fenced`.
    let platform_b = Arc::new(Store::open(&db_url).await.unwrap());
    platform_b.set_writer_fence(WriterFence::ReadOnly);
    let owner_b = Owner::open_existing(&db_url).await.unwrap();
    set_owner_fence(&owner_b, WriterFence::ReadOnly).await;
    let mut store_b = ManagementStore::open_standby(platform_b.clone(), 64)
        .await
        .unwrap();
    store_b.attach_owner(&owner_b);
    store_b.attach_host_operations(logs_b.clone(), cas_dir.clone());
    let host_b = Arc::new(Host::new());
    let files_b = Arc::new(ManagedFiles::new(FileStore::open(&cas_dir).unwrap()));
    let ingest_b = Arc::new(
        IngestRuntime::open_standby(
            platform_b.clone(),
            files_b.clone(),
            dir.path().join("staging-b"),
            Config {
                provider_capacity: host_b.capacity(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let logging_b = Arc::new(Logging::open(logs_b.clone(), "info").unwrap());
    let mgmt_b = Management::new_standby(
        store_b.clone(),
        platform_b.clone(),
        ingest_b.clone(),
        host_b.clone(),
        None,
        logging_b.clone(),
        None,
        None,
    );
    assert_eq!(
        mgmt_b.active_projection_repair_loops.load(Ordering::SeqCst),
        0,
        "standby must spawn zero run_projection_repairs loops"
    );
    assert!(
        matches!(
            mgmt_b
                .retry_job(RetryJobRequest {
                    command_id: cmd_a.clone(),
                    return_on_admission: true,
                    ..Default::default()
                })
                .await,
            Err(Error::Fenced)
        ),
        "standby must reject retry_job with Error::Fenced"
    );
    assert!(
        matches!(
            mgmt_b.repair_pending_projections(Some(&cmd_a)).await,
            Err(Error::Fenced)
        ),
        "standby must reject repair_pending_projections with Error::Fenced"
    );

    // 3. Upgrade Host A to v2, install `retry_after_bind_hook`, start `retry_job(cmd_a)`
    //    so `bind_replacement_retry_job` atomically binds B, THEN trigger `prepare_handoff`
    //    and promote Host B to epoch 3 BEFORE Host A reaches `start_prepared_retry`!
    let _ = mgmt_a.remove_plugin("trove.browser").await;
    stop_v1.cancel();
    let _ = task_v1.await;

    let sock_v2 = dir.path().join("v2.sock");
    let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
    let stop_v2 = CancellationToken::new();
    let stop_v2_bg = stop_v2.clone();
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let server_v2 = Server::new(TogglePlugin {
        artifact: "v2".into(),
        fail_reads: Arc::new(AtomicBool::new(false)),
        read_attempts: attempts_v2.clone(),
    })
    .unwrap();
    let task_v2 = tokio::spawn(async move { server_v2.serve(listener_v2, stop_v2_bg).await });
    mgmt_a
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *mgmt_a
        .retry_after_bind_hook
        .lock()
        .expect("retry_after_bind_hook") = Some({
        let entered = entered.clone();
        let release = release.clone();
        Arc::new(move || {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
            })
        })
    });

    let mgmt_a_retry = mgmt_a.clone();
    let cmd_a_retry = cmd_a.clone();
    let retry_task = tokio::spawn(async move {
        mgmt_a_retry
            .retry_job(RetryJobRequest {
                command_id: cmd_a_retry,
                return_on_admission: true,
                ..Default::default()
            })
            .await
    });
    entered.notified().await;

    // Confirm replacement B is bound in SQL (`Pending, attempt == 0`) while Host A is paused.
    let cmd_b = mgmt_a
        .store
        .binding(&cmd_a)
        .await
        .unwrap()
        .replaced_by_command_id
        .expect("replacement B must be atomically bound");

    // Start `prepare_handoff` on Host A — it MUST wait in `generation.drain()` until
    // the in-flight `retry_job_owned` finishes!
    let mgmt_a_handoff = mgmt_a.clone();
    let mut handoff_task = tokio::spawn(async move { mgmt_a_handoff.prepare_handoff(5_000).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut handoff_task)
            .await
            .is_err(),
        "prepare_handoff must drain in-flight retry_job_owned via OwnerGenerationGuard"
    );

    // Release the hook: Host A is now PreparingHandoff -> MUST abort with Error::Fenced
    // WITHOUT compensating B (leaving B cleanly Pending attempt == 0 for Host B)!
    release.notify_one();
    let retry_res = retry_task.await.unwrap();
    assert!(
        matches!(retry_res, Err(Error::Fenced)),
        "in-flight retry_job_owned interrupted by prepare_handoff must return Error::Fenced, got {:?}",
        retry_res.err()
    );
    let summary = handoff_task.await.unwrap().unwrap();
    assert!(summary.drained_cleanly);

    // Verify B was NOT compensated and remains single Pending (attempt == 0)!
    let binding_a_after_handoff = mgmt_a.store.binding(&cmd_a).await.unwrap();
    assert_eq!(
        binding_a_after_handoff.replaced_by_command_id.as_deref(),
        Some(cmd_b.as_str()),
        "fenced/handed-off Host A must preserve single replacement link A -> B"
    );
    let binding_b_after_handoff = mgmt_a.store.binding(&cmd_b).await.unwrap();
    assert_eq!(
        binding_b_after_handoff.replaces_command_id.as_deref(),
        Some(cmd_a.as_str())
    );
    let (rec_b, _) = ingest_a
        .jobs()
        .query_with_transfer(&binding_b_after_handoff.request.key)
        .await
        .unwrap();
    let JobRecord::Full(snap_b) = rec_b else {
        panic!("expected Full snapshot for replacement B");
    };
    assert_eq!(snap_b.state, JobState::Pending);
    assert_eq!(snap_b.attempt, 0);

    // 4. Promote Host B to epoch 3, fencing Host A cleanly.
    let epoch_b = platform_b
        .promote_writer_epoch(Some(epoch_a), "host-b")
        .await
        .unwrap();
    set_owner_fence(
        &owner_b,
        WriterFence::Active {
            epoch: epoch_b,
            holder_id: "host-b".into(),
        },
    )
    .await;
    let routes_b = weft_route::attach_routes(&owner_b, None, host_b.capacity())
        .await
        .unwrap();
    mgmt_b.attach_routes(routes_b.clone()).unwrap();
    ingest_b
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_b
        .activate_owner(ws, u64::try_from(epoch_b).unwrap(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_b
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();

    // Fenced Host A late `retry_job` MUST fail with Error::Fenced and NEVER create a 3rd command C!
    assert!(matches!(
        mgmt_a
            .retry_job(RetryJobRequest {
                command_id: cmd_a.clone(),
                return_on_admission: true,
                ..Default::default()
            })
            .await,
        Err(Error::Fenced)
    ));

    // Wait for Host B's promoted recovery (or explicit adopt) to complete replacement B!
    let done_b = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = mgmt_b.job(&cmd_b).await.unwrap();
            if job.state == "completed" {
                return job;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Host B must adopt and complete replacement B");
    assert_eq!(done_b.published_files, 1);
    assert_eq!(done_b.replaces_command_id.as_deref(), Some(cmd_a.as_str()));

    // Total bindings across the DB MUST be exactly 3 (`cmd_secret`, `cmd_a`, `cmd_b`) — NEVER a 3rd command C!
    let all_ids = mgmt_b.store.binding_ids("", 100).await.unwrap();
    assert_eq!(
        all_ids.len(),
        3,
        "rolling failover must NEVER create a 3rd command C; got {all_ids:?}"
    );
    assert!(all_ids.contains(&cmd_secret) && all_ids.contains(&cmd_a) && all_ids.contains(&cmd_b));

    // Re-calling `retry_job(cmd_a)` on Host B after B completed must reject with Conflict (no C).
    assert!(matches!(
        mgmt_b
            .retry_job(RetryJobRequest {
                command_id: cmd_a.clone(),
                return_on_admission: true,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));

    // 5. Verify ZERO secret tokens or private URLs were persisted in SQLite OR written to logs!
    let forbidden = [
        secret_token,
        secret_cookie,
        private_media_url,
        "PRIVATE_TOK_111",
    ];
    let db_bytes = std::fs::read(dir.path().join("data.db")).unwrap();
    for secret in forbidden {
        assert!(
            !db_bytes
                .windows(secret.len())
                .any(|w| w == secret.as_bytes()),
            "SQLite database must never persist secret `{secret}` during retry/replacement"
        );
    }
    for log_dir in [&logs_a, &logs_b] {
        if let Ok(entries) = std::fs::read_dir(log_dir) {
            for entry in entries.flatten() {
                if let Ok(bytes) = std::fs::read(entry.path()) {
                    for secret in forbidden {
                        assert!(
                            !bytes.windows(secret.len()).any(|w| w == secret.as_bytes()),
                            "log file {} must never contain secret `{secret}`",
                            entry.path().display()
                        );
                    }
                }
            }
        }
    }

    let _ = mgmt_a.demote_owner().await;
    let _ = mgmt_a.close().await;
    let _ = mgmt_b.close().await;
    stop_v2.cancel();
    let _ = task_v2.await;
    let _ = host_a.close().await;
    let _ = host_b.close().await;
    let _ = routes_a.close().await;
    let _ = routes_b.close().await;
    let _ = owner_a.close().await;
    let _ = owner_b.close().await;
    let _ = files_a.close().await;
    let _ = files_b.close().await;
    let _ = logging_a.close().await;
    let _ = logging_b.close().await;
    drop((mgmt_a, mgmt_b, ingest_a, ingest_b, store_a, store_b));
    let _ = Arc::try_unwrap(platform_a).ok().unwrap().close().await;
    let _ = Arc::try_unwrap(platform_b).ok().unwrap().close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_1_workspace_scope_only_rejects_cross_workspace_patch_catalog_metadata_and_scoped_unary_rpcs()
 {
    use crate::api::ManagementService as _;
    use buffa::Message as _;
    use connectrpc::{ErrorCode, HasMessageView as _, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;
    use trove_core::library::catalog::projection::PublicationMetadata;

    let root = tempfile::Builder::new()
        .prefix("p0-1-ws-scope-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", root.path().join("data.db").display());
    let cas_dir = root.path().join("cas");
    let h = MiniHarness::open_with_db(db_url, cas_dir).await;

    let lib_a = h.management.store.library("ws-a").unwrap();
    let lib_b = h.management.store.library("ws-b").unwrap();
    lib_a.catalog().initialize().await.unwrap();
    lib_b.catalog().initialize().await.unwrap();

    let seed_meta = serde_json::to_vec(&serde_json::json!({
        "work": {
            "external_id": { "namespace": "trove.alpha", "value": "work-b-1" },
            "title": "Original B Title",
            "summary": "Original B Summary",
            "body": "Original B Body",
            "body_format": "markdown"
        }
    }))
    .unwrap();
    let parsed_meta = PublicationMetadata::parse(&seed_meta).unwrap();
    let work_b_id = Box::pin(lib_b.catalog().project_work_metadata(
        "trove.alpha",
        None,
        None,
        &parsed_meta,
    ))
    .await
    .unwrap();
    let before_version = lib_b.state().await.unwrap().applied_version;
    let before_item = lib_b.catalog().get(work_b_id.clone()).await.unwrap();

    // Create an enrichment run owned by ws-b so run_id-bearing RPCs are also tested.
    let ws_b_scan = h
        .management
        .rpc_enrich_scan(
            None,
            EnrichScanRequest {
                workspace_id: "ws-b".into(),
                work_ids: vec![work_b_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let run_b_id = ws_b_scan.run_id;

    // Configure Rpc ONLY with `.with_workspace_scope("ws-a")` (NO `with_trash_scope`,
    // NOT `local_admin`, and even with lock override allowed to prove it cannot bypass scope).
    let allow: crate::rpc::Authorizer = Arc::new(|_| Ok(()));
    let rpc = crate::rpc::Rpc::new(h.management.clone(), allow)
        .with_workspace_scope("ws-a")
        .with_lock_override_allowed(true);

    // 1. PatchCatalogMetadata targeting ws-b MUST fail with PermissionDenied.
    let patch_req = PatchCatalogMetadataRequest {
        workspace_id: "ws-b".into(),
        item_id: work_b_id.clone(),
        title: Some("Hijacked Title".into()),
        summary: Some("Hijacked Summary".into()),
        body_text: Some("Hijacked Body".into()),
        lock_fields: vec!["body".into()],
        ..Default::default()
    };
    let patch_bytes = Bytes::from(patch_req.encode_to_vec());
    let patch_view = PatchCatalogMetadataRequest::decode_view(&patch_bytes).unwrap();
    let err = rpc
        .patch_catalog_metadata(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&patch_view, &patch_bytes),
        )
        .await
        .err()
        .expect("cross-workspace PatchCatalogMetadata must fail closed");
    assert_eq!(err.code, ErrorCode::PermissionDenied);

    // 2. Every workspace-bearing `scoped_unary!` RPC targeting ws-b MUST fail with PermissionDenied.
    let promote_local_req = PromoteLocalMemberRequest {
        workspace_id: "ws-b".into(),
        source_artifact_id: new_id(),
        provider: "trove.alpha".into(),
        metadata_json: b"{}".to_vec(),
        ..Default::default()
    };
    let bytes = Bytes::from(promote_local_req.encode_to_vec());
    let view = PromoteLocalMemberRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.promote_local_member(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let promote_work_req = PromoteWorkRequest {
        workspace_id: "ws-b".into(),
        source_work_id: work_b_id.clone(),
        provider: "trove.alpha".into(),
        target_work_external_id: "target-1".into(),
        ..Default::default()
    };
    let bytes = Bytes::from(promote_work_req.encode_to_vec());
    let view = PromoteWorkRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.promote_work(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let scan_req = EnrichScanRequest {
        workspace_id: "ws-b".into(),
        ..Default::default()
    };
    let bytes = Bytes::from(scan_req.encode_to_vec());
    let view = EnrichScanRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.enrich_scan(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let link_person_req = LinkPersonIdentityRequest {
        workspace_id: "ws-b".into(),
        person_id: new_id(),
        identity_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(link_person_req.encode_to_vec());
    let view = LinkPersonIdentityRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.link_person_identity(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let unlink_person_req = UnlinkPersonIdentityRequest {
        workspace_id: "ws-b".into(),
        person_id: new_id(),
        identity_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(unlink_person_req.encode_to_vec());
    let view = UnlinkPersonIdentityRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.unlink_person_identity(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let merge_persons_req = MergePersonsRequest {
        workspace_id: "ws-b".into(),
        source_person_id: new_id(),
        target_person_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(merge_persons_req.encode_to_vec());
    let view = MergePersonsRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.merge_persons(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let set_alias_req = SetTagAliasRequest {
        workspace_id: "ws-b".into(),
        alias_tag_id: new_id(),
        canonical_tag_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(set_alias_req.encode_to_vec());
    let view = SetTagAliasRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.set_tag_alias(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let remove_alias_req = RemoveTagAliasRequest {
        workspace_id: "ws-b".into(),
        alias_tag_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(remove_alias_req.encode_to_vec());
    let view = RemoveTagAliasRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.remove_tag_alias(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let set_parent_req = SetTagParentRequest {
        workspace_id: "ws-b".into(),
        child_tag_id: new_id(),
        parent_tag_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(set_parent_req.encode_to_vec());
    let view = SetTagParentRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.set_tag_parent(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let remove_parent_req = RemoveTagParentRequest {
        workspace_id: "ws-b".into(),
        child_tag_id: new_id(),
        parent_tag_id: new_id(),
        ..Default::default()
    };
    let bytes = Bytes::from(remove_parent_req.encode_to_vec());
    let view = RemoveTagParentRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.remove_tag_parent(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    let list_conflicts_req = ListTagTaxonomyConflictsRequest {
        workspace_id: "ws-b".into(),
        ..Default::default()
    };
    let bytes = Bytes::from(list_conflicts_req.encode_to_vec());
    let view = ListTagTaxonomyConflictsRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.list_tag_taxonomy_conflicts(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::PermissionDenied
    );

    // 3. Run-id-bearing `scoped_unary!` RPCs must also enforce workspace_scope (hidden NotFound).
    let status_req = EnrichStatusRequest {
        run_id: run_b_id.clone(),
        ..Default::default()
    };
    let bytes = Bytes::from(status_req.encode_to_vec());
    let view = EnrichStatusRequest::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.enrich_status(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::NotFound
    );

    // 4. Verify ZERO catalog mutations occurred in ws-b.
    let after_version = lib_b.state().await.unwrap().applied_version;
    let after_item = lib_b.catalog().get(work_b_id).await.unwrap();
    assert_eq!(
        after_version, before_version,
        "ws-b catalog graph version must not change on rejected cross-workspace RPCs"
    );
    assert_eq!(after_item.properties, before_item.properties);

    drop((rpc, lib_a, lib_b));
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_3_retry_execution_rejected_when_handoff_pauses_admission_before_worker_insert() {
    let root = tempfile::Builder::new()
        .prefix("p1-3-retry-pause-insert-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", root.path().join("data.db").display());
    let cas_dir = root.path().join("cas");
    let h = MiniHarness::open_with_db(db_url, cas_dir).await;

    let attempts_v1 = Arc::new(AtomicUsize::new(0));
    let srv_v1 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v1",
        TogglePlugin {
            artifact: "v1".into(),
            fail_reads: Arc::new(AtomicBool::new(true)),
            read_attempts: attempts_v1.clone(),
        },
    )
    .await;

    let cap_a = public_capture("p1-3-handoff");
    prepare_catalog(&h.management, "ws-p1-3").await;
    let (_, cmd_a) = submit_and_fail_capture(&h, "ws-p1-3", &cap_a, "v1").await;
    let cap_a2 = public_capture("p1-3-paused-only");
    let (_, cmd_a2) = submit_and_fail_capture(&h, "ws-p1-3", &cap_a2, "v1").await;

    srv_v1.stop(&h, "trove.browser").await;
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let srv_v2 = RegisteredPluginServer::start(
        &h,
        "trove.browser",
        "v2",
        TogglePlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2.clone(),
        },
    )
    .await;

    // Case A: `prepare_handoff` pauses admission AND transitions `owner_gate` AFTER
    // retry preparation passed `retry_job`'s pre-start check, RIGHT BEFORE worker insertion.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *h.management
        .start_before_insert_hook
        .lock()
        .expect("start_before_insert_hook") = Some({
        let entered = entered.clone();
        let release = release.clone();
        Arc::new(move || {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                entered.notify_one();
                release.notified().await;
            })
        })
    });

    let mgmt_retry = h.management.clone();
    let cmd_a_retry = cmd_a.clone();
    let retry_task = tokio::spawn(async move {
        mgmt_retry
            .retry_job(RetryJobRequest {
                command_id: cmd_a_retry,
                return_on_admission: true,
                ..Default::default()
            })
            .await
    });
    entered.notified().await;

    let cmd_b = h
        .management
        .store
        .binding(&cmd_a)
        .await
        .unwrap()
        .replaced_by_command_id
        .expect("replacement B must already be bound before start_before_insert_hook");

    let mgmt_handoff = h.management.clone();
    let mut handoff_task = tokio::spawn(async move { mgmt_handoff.prepare_handoff(5_000).await });
    // Wait until prepare_handoff has paused admission and taken its execution snapshot.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if h.management
                .admission
                .lock()
                .expect("management admission")
                .paused
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("prepare_handoff must pause admission");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut handoff_task)
            .await
            .is_err(),
        "prepare_handoff must wait for in-flight retry_job's OwnerGenerationGuard"
    );

    // Release retry execution right before `admission.lock()`: MUST reject cleanly!
    release.notify_one();
    let retry_err = retry_task
        .await
        .unwrap()
        .err()
        .expect("retry execution must be rejected once handoff paused admission");
    assert!(
        matches!(retry_err, Error::Fenced),
        "expected Error::Fenced on handoff during worker insert, got {retry_err:?}"
    );
    let summary = handoff_task.await.unwrap().unwrap();
    assert!(summary.drained_cleanly);
    assert!(
        !h.management
            .admission
            .lock()
            .expect("management admission")
            .executions
            .contains_key(&cmd_b),
        "rejected retry must NEVER insert an execution into admission.executions"
    );
    assert_eq!(attempts_v2.load(Ordering::SeqCst), 0);

    // Replacement B MUST remain preserved as `Pending (attempt == 0)` (NOT compensated!).
    let binding_a = h.management.store.binding(&cmd_a).await.unwrap();
    assert_eq!(
        binding_a.replaced_by_command_id.as_deref(),
        Some(cmd_b.as_str())
    );
    let binding_b = h.management.store.binding(&cmd_b).await.unwrap();
    let JobRecord::Full(snap_b) = h.ingest.jobs().query(&binding_b.request.key).await.unwrap()
    else {
        panic!("expected Full snapshot for replacement B");
    };
    assert_eq!(snap_b.state, JobState::Pending);
    assert_eq!(snap_b.attempt, 0);

    // Resume from handoff cleanly before Case B.
    *h.management
        .start_before_insert_hook
        .lock()
        .expect("start_before_insert_hook") = None;
    h.management.resume_from_handoff("ws-p1-3").await.unwrap();
    // Wait for resumed recovery to complete B so B doesn't interfere with Case B assertions.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if h.management.job(&cmd_b).await.unwrap().state == "completed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("resumed owner recovers preserved B");
    let attempts_before_case_b = attempts_v2.load(Ordering::SeqCst);

    // Case B: Pure `admission.paused = true` right before worker insertion (while generation
    // is still active) MUST ALSO reject via `admission.require_open()?` and preserve B2!
    *h.management
        .start_before_insert_hook
        .lock()
        .expect("start_before_insert_hook") = Some({
        let mgmt = h.management.clone();
        Arc::new(move || {
            let mgmt = mgmt.clone();
            Box::pin(async move {
                mgmt.admission.lock().expect("management admission").paused = true;
            })
        })
    });
    let err_b = h
        .management
        .retry_job(RetryJobRequest {
            command_id: cmd_a2.clone(),
            return_on_admission: true,
            ..Default::default()
        })
        .await
        .err()
        .expect("paused admission right before insert must reject execution start");
    assert!(
        matches!(err_b, Error::Conflict),
        "expected Error::Conflict from admission.require_open(), got {err_b:?}"
    );
    let cmd_b2 = h
        .management
        .store
        .binding(&cmd_a2)
        .await
        .unwrap()
        .replaced_by_command_id
        .expect("replacement B2 must remain preserved when admission is paused");
    assert!(
        !h.management
            .admission
            .lock()
            .expect("management admission")
            .executions
            .contains_key(&cmd_b2),
        "paused admission must never insert execution for B2"
    );
    assert_eq!(attempts_v2.load(Ordering::SeqCst), attempts_before_case_b);
    let binding_b2 = h.management.store.binding(&cmd_b2).await.unwrap();
    let JobRecord::Full(snap_b2) = h
        .ingest
        .jobs()
        .query(&binding_b2.request.key)
        .await
        .unwrap()
    else {
        panic!("expected Full snapshot for replacement B2");
    };
    assert_eq!(snap_b2.state, JobState::Pending);
    assert_eq!(snap_b2.attempt, 0);

    *h.management
        .start_before_insert_hook
        .lock()
        .expect("start_before_insert_hook") = None;
    srv_v2.stop(&h, "trove.browser").await;
    h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn p1_4_claimed_capture_replacement_paused_by_handoff_recovers_without_third_command() {
    use std::collections::BTreeSet;
    use weft_storage::WriterFence;

    async fn set_owner_fence(owner: &Owner, fence: WriterFence) {
        owner
            .storage(move |store| {
                Box::pin(async move {
                    store.set_writer_fence(fence);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    struct GatedCapturePlugin {
        artifact: String,
        gate_first_read: Arc<AtomicBool>,
        read_entered: Arc<Notify>,
        read_release: Arc<Notify>,
        read_attempts: Arc<AtomicUsize>,
    }

    impl Plugin for GatedCapturePlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.browser".into(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> std::result::Result<DiscoveryStream, ConnectError> {
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "sample.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }

        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> std::result::Result<PluginStream, ConnectError> {
            let n = self.read_attempts.fetch_add(1, Ordering::SeqCst) + 1;
            let gate = self.gate_first_read.load(Ordering::SeqCst) && n == 1;
            let entered = self.read_entered.clone();
            let release = self.read_release.clone();
            Ok(Box::pin(async_stream::try_stream! {
                if gate {
                    entered.notify_one();
                    release.notified().await;
                }
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let dir = tempfile::Builder::new()
        .prefix("p1-4-claimed-capture-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", dir.path().join("data.db").display());
    let cas_dir = dir.path().join("cas");
    let logs_a = dir.path().join("logs-a");
    let logs_b = dir.path().join("logs-b");
    let ws = "ws-p1-4-capture";

    // 1. Open Host A at epoch 2.
    let platform_a = Arc::new(Store::open(&db_url).await.unwrap());
    let epoch_a = platform_a
        .promote_writer_epoch(None, "host-a")
        .await
        .unwrap();
    let owner_a = Owner::open_existing(&db_url).await.unwrap();
    set_owner_fence(
        &owner_a,
        WriterFence::Active {
            epoch: epoch_a,
            holder_id: "host-a".into(),
        },
    )
    .await;
    let mut store_a = ManagementStore::open(&platform_a).await.unwrap();
    store_a.attach_owner(&owner_a);
    store_a.attach_host_operations(logs_a.clone(), cas_dir.clone());
    let host_a = Arc::new(Host::new());
    let routes_a = weft_route::attach_routes(&owner_a, None, host_a.capacity())
        .await
        .unwrap();
    let files_a = Arc::new(ManagedFiles::new(FileStore::open(&cas_dir).unwrap()));
    let ingest_a = Arc::new(
        IngestRuntime::open(
            platform_a.clone(),
            files_a.clone(),
            dir.path().join("staging-a"),
            Config {
                provider_capacity: host_a.capacity(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging_a = Arc::new(Logging::open(logs_a.clone(), "info").unwrap());
    let mgmt_a = Management::new(
        store_a.clone(),
        platform_a.clone(),
        ingest_a.clone(),
        host_a.clone(),
        Some(routes_a.clone()),
        logging_a.clone(),
    );

    prepare_catalog(&mgmt_a, ws).await;
    // Fail capture A on v1 so it retains a validated durable `capture_replay`.
    let sock_v1 = dir.path().join("v1.sock");
    let listener_v1 = UnixListener::bind(&sock_v1).unwrap();
    let stop_v1 = CancellationToken::new();
    let server_v1 = Server::new(TogglePlugin {
        artifact: "v1".into(),
        fail_reads: Arc::new(AtomicBool::new(true)),
        read_attempts: Arc::new(AtomicUsize::new(0)),
    })
    .unwrap();
    let task_v1 = tokio::spawn({
        let stop = stop_v1.clone();
        async move { server_v1.serve(listener_v1, stop).await }
    });
    mgmt_a
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v1),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();

    let cap = public_capture("p1-4-claimed-item");
    let src = Source {
        id: new_id(),
        workspace_id: ws.into(),
        provider: "trove.browser".into(),
        remote_id: media_id(&cap, &cap.media[0]).unwrap(),
        label: "Claimed Capture Source".into(),
        entry_name: cap.media[0].display_name.clone(),
        execution_node_id: platform_a.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    mgmt_a
        .store
        .mutate(Mutation {
            command_id: new_id(),
            record: Some(Record {
                value: Some(record::Value::Source(src.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cmd_a = new_id();
    mgmt_a
        .submit(Submit {
            command_id: cmd_a.clone(),
            source_id: src.id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let exec_a = mgmt_a
        .start(Start {
            command_id: cmd_a.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            captured_file: Some(CapturedFileInput {
                capture_v1_json: serde_json::to_vec(&cap).unwrap(),
                media_id: media_id(&cap, &cap.media[0]).unwrap(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(exec_a.wait().await.is_err());
    assert_eq!(mgmt_a.job(&cmd_a).await.unwrap().state, "failed");

    // 2. Upgrade Host A to v2 (with gated first read), start `retry_job(cmd_a)` so
    //    replacement B is bound AND claimed (`attempt == 1`) mid-read.
    let _ = mgmt_a.remove_plugin("trove.browser").await;
    stop_v1.cancel();
    let _ = task_v1.await;

    let read_entered = Arc::new(Notify::new());
    let read_release = Arc::new(Notify::new());
    let gate_first_read = Arc::new(AtomicBool::new(true));
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let sock_v2 = dir.path().join("v2.sock");
    let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
    let stop_v2 = CancellationToken::new();
    let server_v2 = Server::new(GatedCapturePlugin {
        artifact: "v2".into(),
        gate_first_read: gate_first_read.clone(),
        read_entered: read_entered.clone(),
        read_release: read_release.clone(),
        read_attempts: attempts_v2.clone(),
    })
    .unwrap();
    let task_v2 = tokio::spawn({
        let stop = stop_v2.clone();
        async move { server_v2.serve(listener_v2, stop).await }
    });
    mgmt_a
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();

    let (cmd_b, _exec_b) = mgmt_a
        .retry_job(RetryJobRequest {
            command_id: cmd_a.clone(),
            return_on_admission: true,
            ..Default::default()
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), read_entered.notified())
        .await
        .expect("replacement B must be claimed and enter read()");

    // 3. Rolling handoff on Host A pauses claimed replacement B (`Paused`, `!paused_by_user`, `attempt == 1`).
    let handoff = mgmt_a.prepare_handoff(5_000).await.unwrap();
    assert!(handoff.drained_cleanly);
    read_release.notify_waiters();
    gate_first_read.store(false, Ordering::SeqCst);

    let binding_b = mgmt_a.store.binding(&cmd_b).await.unwrap();
    let JobRecord::Full(snap_b) = ingest_a.jobs().query(&binding_b.request.key).await.unwrap()
    else {
        panic!("expected Full snapshot for claimed replacement B");
    };
    assert_eq!(
        snap_b.state,
        JobState::Paused,
        "rolling handoff must pause claimed capture replacement B"
    );
    assert!(!snap_b.paused_by_user);
    assert!(
        snap_b.attempt >= 1,
        "replacement B must already have been claimed (attempt >= 1), got {}",
        snap_b.attempt
    );

    // 4. Open Host B in standby, promote to epoch 3, register v2, and verify Host B
    //    recovers and completes replacement B by reusing B (NEVER creating a 3rd command C).
    let platform_b = Arc::new(Store::open(&db_url).await.unwrap());
    platform_b.set_writer_fence(WriterFence::ReadOnly);
    let owner_b = Owner::open_existing(&db_url).await.unwrap();
    set_owner_fence(&owner_b, WriterFence::ReadOnly).await;
    let mut store_b = ManagementStore::open_standby(platform_b.clone(), 64)
        .await
        .unwrap();
    store_b.attach_owner(&owner_b);
    store_b.attach_host_operations(logs_b.clone(), cas_dir.clone());
    let host_b = Arc::new(Host::new());
    let files_b = Arc::new(ManagedFiles::new(FileStore::open(&cas_dir).unwrap()));
    let ingest_b = Arc::new(
        IngestRuntime::open_standby(
            platform_b.clone(),
            files_b.clone(),
            dir.path().join("staging-b"),
            Config {
                provider_capacity: host_b.capacity(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
            None,
            None,
        )
        .await
        .unwrap(),
    );
    let logging_b = Arc::new(Logging::open(logs_b.clone(), "info").unwrap());
    let mgmt_b = Management::new_standby(
        store_b.clone(),
        platform_b.clone(),
        ingest_b.clone(),
        host_b.clone(),
        None,
        logging_b.clone(),
        None,
        None,
    );

    let epoch_b = platform_b
        .promote_writer_epoch(Some(epoch_a), "host-b")
        .await
        .unwrap();
    set_owner_fence(
        &owner_b,
        WriterFence::Active {
            epoch: epoch_b,
            holder_id: "host-b".into(),
        },
    )
    .await;
    let routes_b = weft_route::attach_routes(&owner_b, None, host_b.capacity())
        .await
        .unwrap();
    mgmt_b.attach_routes(routes_b.clone()).unwrap();
    ingest_b
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_b
        .activate_owner(ws, u64::try_from(epoch_b).unwrap(), &BTreeSet::new())
        .await
        .unwrap();
    mgmt_b
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            },
            None,
        )
        .await
        .unwrap();

    let done_b = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = mgmt_b.job(&cmd_b).await.unwrap();
            if job.state == "completed" {
                return job;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Host B must recover and complete handoff-paused capture replacement B");
    assert_eq!(done_b.published_files, 1);
    assert_eq!(done_b.replaces_command_id.as_deref(), Some(cmd_a.as_str()));
    assert!(
        done_b.attempt.unwrap_or(0) >= 2,
        "recovered replacement B must advance to attempt >= 2, got {:?}",
        done_b.attempt
    );

    let all_ids = mgmt_b.store.binding_ids("", 100).await.unwrap();
    assert_eq!(
        all_ids.len(),
        2,
        "recovery must reuse replacement B without creating a 3rd command C; got {all_ids:?}"
    );
    assert!(all_ids.contains(&cmd_a) && all_ids.contains(&cmd_b));

    let _ = mgmt_a.demote_owner().await;
    let _ = mgmt_a.close().await;
    let _ = mgmt_b.close().await;
    stop_v2.cancel();
    let _ = task_v2.await;
    let _ = host_a.close().await;
    let _ = host_b.close().await;
    let _ = routes_a.close().await;
    let _ = routes_b.close().await;
    let _ = owner_a.close().await;
    let _ = owner_b.close().await;
    let _ = files_a.close().await;
    let _ = files_b.close().await;
    let _ = logging_a.close().await;
    let _ = logging_b.close().await;
    drop((mgmt_a, mgmt_b, ingest_a, ingest_b, store_a, store_b));
    let _ = Arc::try_unwrap(platform_a).ok().unwrap().close().await;
    let _ = Arc::try_unwrap(platform_b).ok().unwrap().close().await;
}
