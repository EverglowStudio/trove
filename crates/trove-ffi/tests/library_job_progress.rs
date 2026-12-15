#![cfg(unix)]
use futures::StreamExt;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_ffi::{LibraryJobPhase, LibraryJobTotalKind, LibraryLocation, TroveLibrary};
use trove_management::api::{
    Mutation, Record, RouteChoice, RouteEnable, Source, Start, Submit, record, route_choice,
};
use weft_plugin_host::{Endpoint, Executable, Registration};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "uses the separately built synthetic protocol fixture"]
async fn write_to_native_progress_stream_latency() {
    const FRAMES: u64 = 100;
    const CHUNK: u64 = 4096;
    const WAIT: Duration = Duration::from_secs(20);
    let root = tempfile::Builder::new()
        .prefix("s1-ffi-")
        .tempdir_in("/tmp")
        .unwrap();
    let workspace = "ffi-progress";
    let host = trove_host::TroveHost::initialize(trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.path().join("node"),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: WAIT,
                max_staging_bytes: 2 * FRAMES * CHUNK,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let other = TroveLibrary::from_host(
        host.clone(),
        "other-workspace".into(),
        LibraryLocation::Local,
    )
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
        (CHUNK * FRAMES).to_string().into(),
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
        workspace_id: workspace.into(),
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
            max_file_bytes: CHUNK * FRAMES,
            ..Default::default()
        })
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
    let (mut producer, _) = tokio::time::timeout(WAIT, frames.accept())
        .await
        .unwrap()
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

async fn assert_paired_observation(
    authority: &std::sync::Arc<trove_host::TroveHost>,
    root: &std::path::Path,
    workspace: &str,
    command: &str,
    expected: &trove_ffi::LibraryJobProgress,
) {
    use std::sync::Arc;
    use trove_ffi::LibraryError;
    use trove_management::api::ManagementServiceExt;
    use weft_core::{
        lan,
        proto::weft::items::v1::{ItemSpaceKey, PairRequest},
        rpc,
    };

    const LIBRARY: &str = "paired-library-test-0123456789abcdef";
    const MANAGEMENT: &str = "paired-progress-test-0123456789abcdef";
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
    let router = rpc::router(rpc::Handler::Owner {
        owner: authority.files().owner(),
        allow_proxy: false,
    });
    let revoke = weft_core::CancellationToken::new();
    let revoked = revoke.clone();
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
                Err(weft_core::ConnectError::permission_denied(
                    "Management proof required",
                ))
            }
        }),
    );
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
    for space in ["other-workspace", workspace] {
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
        let lib = TroveLibrary::from_host(
            mac.clone(),
            space.into(),
            LibraryLocation::Pair {
                pairing_id: "authority".into(),
            },
        )
        .await
        .unwrap();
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
            // The fixture's Management authorizer runs at each RPC admission.
            // A previous successful stream cannot grant access to a new one.
            lib.set_metrics_enabled(true);
            revoke.cancel();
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
    mac.close().await.unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
    println!(
        "PAIRED_FFI authorized_fields_match=true wrong_token=PermissionDenied revoked=PermissionDenied cross_workspace=NotFound"
    );
}
