#![cfg(unix)]

#[path = "library_job_progress/catalog_snapshot.rs"]
mod catalog_snapshot;

#[path = "library_job_progress/paired_media.rs"]
mod paired_media;

#[path = "library_job_progress/paired_imports.rs"]
mod paired_imports;

#[allow(dead_code)]
#[path = "library_media_support/mod.rs"]
mod support;

use futures::StreamExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_ffi::{
    LibraryError, LibraryJobPhase, LibraryJobTotalKind, LibraryLocation, TroveLibrary,
};
use trove_management::api::{
    Mutation, Record, RouteChoice, RouteEnable, Source, Start, Submit, record, route_choice,
};
use weft_plugin_host::{Endpoint, Executable, Registration};

const CHUNK: u64 = 4096;
const WAIT: Duration = Duration::from_secs(20);
const WORKSPACE: &str = "ffi-progress";
const LIBRARY: &str = "paired-library-test-0123456789abcdef";
const MANAGEMENT: &str = "paired-progress-test-0123456789abcdef";

struct Transfer {
    root: tempfile::TempDir,
    host: Arc<trove_host::TroveHost>,
    command: String,
    run: trove_management::Execution,
    producer: tokio::net::UnixStream,
}

async fn start_transfer(frame_count: u64) -> Transfer {
    let root = tempfile::Builder::new()
        .prefix("s1-ffi-")
        .tempdir_in("/tmp")
        .unwrap();
    let host = trove_host::TroveHost::initialize(trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.path().join("node"),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: WAIT,
                max_staging_bytes: 2 * frame_count * CHUNK,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let management = host.management();
    let path = root.path().join("frame.sock");
    let frames = tokio::net::UnixListener::bind(&path).unwrap();
    let mut exe = Executable::new(
        std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").expect("WEFT_PROTOCOL_FIXTURE_BIN"),
    );
    exe.env
        .insert("WEFT_FIXTURE_FRAME_GATE".into(), path.into_os_string());
    exe.env.insert(
        "WEFT_FIXTURE_FILE_BYTES".into(),
        (CHUNK * frame_count).to_string().into(),
    );
    exe.env
        .insert("WEFT_FIXTURE_CHUNK_BYTES".into(), CHUNK.to_string().into());
    management
        .register(
            Registration {
                plugin_id: "fixture".into(),
                artifact: "fixture-v1".into(),
                endpoint: Endpoint::Executable(exe),
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            },
            None,
        )
        .await
        .unwrap();
    management
        .enable_route(RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let id = || uuid::Uuid::now_v7().to_string();
    let source_id = id();
    let source = Source {
        id: source_id.clone(),
        workspace_id: WORKSPACE.into(),
        provider: "fixture".into(),
        execution_node_id: host.files().platform().identity().await.unwrap(),
        remote_id: "file-0".into(),
        label: "synthetic".into(),
        entry_name: "synthetic.bin".into(),
        enabled: true,
        ..Default::default()
    };
    management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(source.into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let command = id();
    management
        .submit(Submit {
            start: Some(false),
            command_id: command.clone(),
            source_id,
            artifact: "fixture-v1".into(),
            max_file_bytes: CHUNK * frame_count,
            ..Default::default()
        })
        .await
        .unwrap();
    let run = management
        .start(Start {
            command_id: command.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let (producer, _) = tokio::time::timeout(WAIT, frames.accept())
        .await
        .unwrap()
        .unwrap();
    Transfer {
        root,
        host,
        command,
        run,
        producer,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "uses the separately built synthetic protocol fixture"]
async fn write_to_native_progress_stream_latency() {
    const FRAMES: u64 = 100;
    let Transfer {
        root,
        host,
        command,
        run,
        mut producer,
    } = start_transfer(FRAMES).await;
    let management = host.management();
    let workspace = WORKSPACE;
    let other = TroveLibrary::from_host(
        host.clone(),
        "other-workspace".into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    assert!(matches!(
        other.watch_job_progress(command.clone()).next().await,
        Some(Err(trove_ffi::LibraryError::NotFound))
    ));
    let _ = other.close().await;
    drop(other);
    let library = TroveLibrary::from_host(host.clone(), workspace.into(), LibraryLocation::Local)
        .await
        .unwrap();
    // The producer is waiting at its first real write. Two observers share
    // that execution, and closing the library must release even an idle one.
    let mut idle = library.watch_job_progress(command.clone());
    let mut sibling = library.watch_job_progress(command.clone());
    for observer in [&mut idle, &mut sibling] {
        let progress = tokio::time::timeout(WAIT, observer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(progress.command_id, command);
        assert_ne!(progress.phase, LibraryJobPhase::Done);
    }
    drop(sibling);
    let report = tokio::time::timeout(WAIT, library.close()).await.unwrap();
    assert_eq!(report.first_error, None);
    assert!(report.client_local_drained && report.cache_closed);
    assert!(idle.next().await.is_none());
    assert_eq!(
        library
            .watch_job_progress(command.clone())
            .next()
            .await
            .unwrap()
            .unwrap_err(),
        trove_ffi::LibraryError::Closed
    );
    drop((idle, library));
    let library = TroveLibrary::from_host(host.clone(), workspace.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let mut observed = library.watch_job_progress(command.clone());
    let mut slow = library.watch_job_progress(command.clone());
    assert_eq!(slow.next().await.unwrap().unwrap().command_id, command);
    let mut samples = Vec::new();
    let mut terminal = None;
    for n in 1..=FRAMES {
        let expected = n * CHUNK;
        assert_eq!(
            tokio::time::timeout(WAIT, producer.read_u64())
                .await
                .unwrap()
                .unwrap(),
            expected
        );
        // Start upstream of the real wire transfer and managed staging write.
        // The producer cannot deliver another frame until this observer acknowledges it.
        let started = Instant::now();
        producer.write_u8(1).await.unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                let delivery = observed.next().await.unwrap().unwrap();
                assert_eq!(delivery.command_id, command);
                assert!(
                    delivery
                        .percent
                        .is_none_or(|p| p <= 99 || delivery.phase == LibraryJobPhase::Done)
                );
                if delivery.bytes_done_total == expected {
                    if delivery.phase == LibraryJobPhase::Done {
                        terminal = Some(delivery);
                    }
                    break;
                }
                assert!(delivery.bytes_done_total < expected);
            }
        })
        .await
        .unwrap();
        samples.push(started.elapsed());
    }
    assert_eq!(run.wait().await.unwrap().state, "completed");
    let done = tokio::time::timeout(WAIT, async {
        if let Some(done) = terminal {
            return done;
        }
        loop {
            let p = observed.next().await.unwrap().unwrap();
            if p.phase == LibraryJobPhase::Done {
                break p;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        (done.targets_done, done.targets_known, done.targets_final),
        (1, 1, true)
    );
    assert_eq!(
        (
            done.bytes_done_total,
            done.bytes_retried,
            done.bytes_total,
            done.total_kind,
            done.percent
        ),
        (
            FRAMES * CHUNK,
            0,
            Some(FRAMES * CHUNK),
            LibraryJobTotalKind::Exact,
            Some(100)
        )
    );
    assert!(observed.next().await.is_none());
    let mut last = None;
    while let Some(update) = tokio::time::timeout(WAIT, slow.next()).await.unwrap() {
        last = Some(update.unwrap());
    }
    assert_eq!(last, Some(done.clone()));
    drop(slow);
    assert_paired_observation(&host, root.path(), workspace, &command, &done).await;
    let wire = management.progress(&command).await.unwrap();
    let key = weft_ingest::JobKey {
        namespace: wire.namespace,
        command_id: wire.command_id,
    };
    let ingest = host.files().ingest();
    let (record, counters) = ingest.jobs().query_with_transfer(&key).await.unwrap();
    assert!(matches!(record, weft_ingest::JobRecord::Full(_)));
    let receipt = ingest.compact_completed(&key).await.unwrap();
    assert_eq!(
        ingest.jobs().query_with_transfer(&key).await.unwrap(),
        (weft_ingest::JobRecord::Compacted(receipt), counters)
    );
    drop(ingest);
    samples.sort_unstable();
    let p95 = samples[94];
    println!(
        "NATIVE_FFI samples={} p95_ms={:.4} max_ms={:.4}",
        samples.len(),
        p95.as_secs_f64() * 1000.,
        samples[99].as_secs_f64() * 1000.
    );
    assert!(p95 <= Duration::from_millis(500));
    drop(observed);
    let _ = library.close().await;
    host.close().await.unwrap();
    drop((library, management, run, host));
    let reopened = TroveLibrary::open_existing(
        root.path().join("node").to_str().unwrap().into(),
        workspace.into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let restored = reopened
        .watch_job_progress(command.clone())
        .next()
        .await
        .unwrap()
        .unwrap();
    assert!(restored.restored);
    assert_eq!(
        (restored.bytes_done_total, restored.percent),
        (FRAMES * CHUNK, Some(100))
    );
    let _ = reopened.close().await;
    drop(reopened);
    if let Some(consumer) = std::env::var_os("TROVE_SWIFT_PROGRESS_CLIENT") {
        let status = tokio::process::Command::new(consumer)
            .arg(root.path().join("node"))
            .arg(workspace)
            .arg(command)
            .status()
            .await
            .unwrap();
        assert!(status.success());
    }
}

struct Pair {
    origin: String,
    cert: String,
    rejected_watches: Arc<AtomicUsize>,
    mac: Arc<trove_host::TroveHost>,
    revoke: weft_core::CancellationToken,
    stop: weft_core::CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Pair {
    async fn library(&self, space: &str) -> Arc<TroveLibrary> {
        TroveLibrary::from_host(
            self.mac.clone(),
            space.into(),
            LibraryLocation::Pair {
                pairing_id: "authority".into(),
            },
        )
        .await
        .unwrap()
    }
    async fn close(self) {
        self.mac.close().await.unwrap();
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
    }
}

async fn open_pair(authority: &Arc<trove_host::TroveHost>, root: &std::path::Path) -> Pair {
    pair_with_consumer(authority, root, false).await
}

async fn pair_with_consumer(
    authority: &Arc<trove_host::TroveHost>,
    root: &std::path::Path,
    media_enabled: bool,
) -> Pair {
    serve_peer(authority, root, media_enabled, true).await
}

async fn serve_peer(
    authority: &Arc<trove_host::TroveHost>,
    root: &std::path::Path,
    media_enabled: bool,
    preconfigured: bool,
) -> Pair {
    use trove_management::api::ManagementServiceExt;
    use weft_core::{
        lan,
        proto::weft::items::v1::{ItemSpaceKey, PairRequest},
        rpc,
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let certificate = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert = certificate.cert.pem();
    let tls = lan::LanConfig::from_pem(
        cert.as_bytes(),
        certificate.signing_key.serialize_pem().as_bytes(),
        LIBRARY,
    )
    .unwrap();
    let tls = authority
        .files()
        .with_lan_files(tls, "trove", WORKSPACE)
        .unwrap();
    let router = rpc::router(rpc::Handler::scoped_owner(
        authority.files().owner(),
        false,
        Arc::new(|_ctx, space| {
            if space.app_id == "trove"
                && matches!(space.workspace_id.as_str(), WORKSPACE | "other-workspace")
            {
                Ok(())
            } else {
                Err(weft_core::ConnectError::permission_denied(
                    "unauthorized workspace",
                ))
            }
        }),
    ));
    let revoke = weft_core::CancellationToken::new();
    let revoked = revoke.clone();
    let rejected_watches = Arc::new(AtomicUsize::new(0));
    let rejected = rejected_watches.clone();
    let rpc = trove_management::rpc::Rpc::new(
        authority.management(),
        Arc::new(move |cx| {
            if !revoked.is_cancelled()
                && cx
                    .header("x-trove-management")
                    .and_then(|h| h.to_str().ok())
                    == Some(MANAGEMENT)
            {
                Ok(())
            } else {
                if cx
                    .path()
                    .is_some_and(|path| path.ends_with("/WatchJobProgress"))
                {
                    rejected.fetch_add(1, Ordering::SeqCst);
                }
                Err(weft_core::ConnectError::permission_denied(
                    "Management proof required",
                ))
            }
        }),
    );
    let rpc = if media_enabled {
        let lifetime = std::sync::OnceLock::new();
        lifetime
            .set(authority.management().owner_epoch_token().child_token())
            .unwrap();
        rpc.with_workspace_scope(WORKSPACE)
            .with_trash_scope(
                trove_management::recently_deleted::TrashScope::library_owner(WORKSPACE).unwrap(),
            )
            .with_nas_media_imports(
                Arc::new(|cx| {
                    if cx.header("authorization").and_then(|h| h.to_str().ok())
                        == Some(format!("Bearer {LIBRARY}").as_str())
                    {
                        Ok(())
                    } else {
                        Err(weft_core::ConnectError::permission_denied(
                            "Library proof required",
                        ))
                    }
                }),
                Arc::new(lifetime),
            )
    } else {
        rpc
    };
    let stop = weft_core::CancellationToken::new();
    let task = tokio::spawn(lan::serve_lan_service(
        listener,
        rpc::configured_service(Arc::new(rpc).register(router)),
        stop.clone(),
        tls,
    ));
    let mac = trove_host::TroveHost::initialize(trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.join("paired-client"),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(20),
                max_staging_bytes: 2 << 20,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    for space in ["other-workspace", WORKSPACE]
        .into_iter()
        .filter(|_| preconfigured)
    {
        mac.files()
            .owner()
            .item_pair(PairRequest {
                pairing_id: "authority".into(),
                scope: Some(ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: space.into(),
                    ..Default::default()
                })
                .into(),
                base_url: origin.clone(),
                trusted_cert_pem: cert.clone(),
                bearer_token: LIBRARY.into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    Pair {
        origin,
        cert,
        rejected_watches,
        mac,
        revoke,
        stop,
        task,
    }
}

async fn assert_paired_observation(
    authority: &Arc<trove_host::TroveHost>,
    root: &std::path::Path,
    workspace: &str,
    command: &str,
    expected: &trove_ffi::LibraryJobProgress,
) {
    let pair = open_pair(authority, root).await;
    for space in ["other-workspace", workspace] {
        let lib = pair.library(space).await;
        // Library authority cannot be reused as the independent Management credential.
        let mut reused = lib.watch_paired_job_progress(command.into(), LIBRARY.into());
        assert_eq!(
            reused.next().await.unwrap().unwrap_err(),
            LibraryError::InvalidInput
        );
        let mut denied = lib.watch_paired_job_progress(
            command.into(),
            "denied-progress-test-0123456789abcdef".into(),
        );
        assert_eq!(
            denied.next().await.unwrap().unwrap_err(),
            LibraryError::PermissionDenied
        );
        let mut watch = lib.watch_paired_job_progress(command.into(), MANAGEMENT.into());
        if space == workspace {
            assert_eq!(watch.next().await.unwrap().unwrap(), *expected);
            assert!(watch.next().await.is_none());
            // A previous successful stream cannot grant access to a new one.
            lib.set_metrics_enabled(true);
            pair.revoke.cancel();
            let mut refused = lib.watch_paired_job_progress(command.into(), MANAGEMENT.into());
            assert_eq!(
                refused.next().await.unwrap(),
                Err(LibraryError::PermissionDenied)
            );
            assert!(refused.next().await.is_none());
            assert_eq!(
                lib.drain_metrics().events,
                [trove_ffi::LibraryMetric::JobObservationFailed]
            );
            lib.set_metrics_enabled(false);
            lib.refresh().await.unwrap();
            let actual = authority.management().progress(command).await.unwrap();
            assert_eq!(trove_ffi::LibraryJobProgress::from(actual), *expected);
        } else {
            assert_eq!(
                watch.next().await.unwrap().unwrap_err(),
                LibraryError::NotFound
            );
        }
        drop((denied, watch));
        lib.close().await;
    }
    pair.close().await;
    println!(
        "PAIRED_FFI authorized_fields_match=true wrong_token=PermissionDenied revoked=PermissionDenied cross_workspace=NotFound"
    );
}

#[tokio::test]
#[ignore = "uses the separately built synthetic protocol fixture"]
async fn revocation_ends_live_paired_progress_and_discards_unread_frames() {
    use std::task::{Context, Wake, Waker};

    struct Unread(tokio::sync::Notify);
    impl Wake for Unread {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    let Transfer {
        root,
        host,
        command,
        run,
        mut producer,
    } = start_transfer(3).await;
    let pair = open_pair(&host, root.path()).await;
    let lib = pair.library(WORKSPACE).await;
    let watch = || lib.watch_paired_job_progress(command.clone(), MANAGEMENT.into());
    let mut live = watch();
    let mut slow = watch();
    let node = host
        .management()
        .progress(&command)
        .await
        .unwrap()
        .execution_node_id;
    assert!(!node.is_empty());
    let app = trove_ffi::TroveUiApp::from_library(lib.clone(), node.clone(), None).unwrap();
    let management = app
        .open_portable_management_paired(MANAGEMENT.into(), WORKSPACE.into())
        .unwrap();
    let key = trove_ui::JobObservationKey {
        node_id: node,
        workspace_id: WORKSPACE.into(),
        namespace: trove_ui::CANONICAL_OBSERVATION_NAMESPACE.into(),
        run_command_id: command.clone(),
    };
    tokio::time::timeout(WAIT, async {
        for observer in [&mut live, &mut slow] {
            let initial = observer.next().await.unwrap().unwrap();
            assert_eq!(initial.command_id, command);
            assert_eq!(initial.bytes_done_total, 0);
            assert_ne!(initial.phase, LibraryJobPhase::Done);
        }
        // Activity joins a live Library observer after the producer has stopped
        // at its gate. The current snapshot must be replayed without a new write.
        let acquire = trove_ui::ActivityIntent::AcquireObservation {
            key,
            observer_id: "job-panel".into(),
        };
        management
            .dispatch_activity_json(serde_json::to_string(&acquire).unwrap())
            .await
            .unwrap();
        let mut states = management.states_json();
        let progress = |json: String| {
            let payload = match serde_json::from_str::<trove_ffi::UiSnapshotEnvelope>(&json) {
                Ok(envelope) => envelope.json,
                Err(_) => json,
            };
            let state: serde_json::Value = serde_json::from_str(&payload).unwrap();
            let activity: trove_ui::ActivitySnapshot =
                serde_json::from_value(state["activity"].clone()).unwrap();
            activity
                .jobs
                .into_iter()
                .find(|job| job.run_command_id == command)
                .map(|job| job.progress)
        };
        loop {
            if let Some(initial) = progress(states.next().await.unwrap().unwrap()) {
                assert_eq!(initial.completed, 0);
                break;
            }
        }
        // Register for the slow reader's next update without taking the value.
        let unread = Arc::new(Unread(tokio::sync::Notify::new()));
        let waker = Waker::from(unread.clone());
        let mut pending = std::pin::pin!(slow.next());
        assert!(
            pending
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        lib.set_metrics_enabled(true);
        assert_eq!(producer.read_u64().await.unwrap(), CHUNK);
        producer.write_u8(1).await.unwrap();
        unread.0.notified().await;
        loop {
            let progress = live.next().await.unwrap().unwrap();
            if progress.bytes_done_total == CHUNK {
                break;
            }
        }
        loop {
            if progress(states.next().await.unwrap().unwrap())
                .is_some_and(|frame| frame.completed == CHUNK)
            {
                break;
            }
        }
        assert_eq!(producer.read_u64().await.unwrap(), 2 * CHUNK);
        pair.revoke.cancel();
        producer.write_u8(1).await.unwrap();
        assert_eq!(
            live.next().await.unwrap(),
            Err(LibraryError::PermissionDenied)
        );
        assert!(live.next().await.is_none());
        // One server-side rejection and one failed source despite two Library
        // readers and an Activity panel. Activity treats failure as disconnect.
        loop {
            if progress(states.next().await.unwrap().unwrap())
                .is_some_and(|frame| frame.observation_stale)
            {
                break;
            }
        }
        assert_eq!(pair.rejected_watches.load(Ordering::SeqCst), 1);
        assert_eq!(
            lib.drain_metrics().events,
            [trove_ffi::LibraryMetric::JobObservationFailed]
        );
        assert_eq!(pending.await.unwrap(), Err(LibraryError::PermissionDenied));
        assert!(slow.next().await.is_none());

        let mut refused = watch();
        assert_eq!(
            refused.next().await.unwrap(),
            Err(LibraryError::PermissionDenied)
        );
        assert!(refused.next().await.is_none());
        lib.set_metrics_enabled(false);
        let batch = lib.drain_metrics();
        assert!(batch.events.is_empty());
        assert_eq!(batch.dropped, 0);

        // The separate Library grant and the original execution are still live.
        lib.refresh().await.unwrap();
        assert_eq!(producer.read_u64().await.unwrap(), 3 * CHUNK);
        producer.write_u8(1).await.unwrap();
        assert_eq!(run.wait().await.unwrap().state, "completed");
        let actual = host.management().progress(&command).await.unwrap();
        assert_eq!(actual.bytes_done_total, 3 * CHUNK);
        assert_eq!(actual.percent, Some(100));
    })
    .await
    .unwrap();
    assert!(management.close().await.clean);
    assert!(app.close().await.clean);
    drop((management, app));
    let report = lib.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.client_local_drained && report.cache_closed);
    drop(lib);
    pair.close().await;
    host.close().await.unwrap();
}
