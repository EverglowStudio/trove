#![cfg(all(unix, not(target_os = "ios")))]
//! Requires the same actual media corpus/media derivation tools and corpus as remux_contract.
#[path = "placement_support/media.rs"]
mod media;
#[allow(dead_code)]
mod placement_support;
use futures::{FutureExt, future::BoxFuture};
use placement_support::*;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use trove_core::library::remux::*;
use trove_management::{ManagementStore, placement::*};

#[test]
#[ignore = "actual SDK fixture subprocess entrypoint"]
fn placement_fixture() {
    serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M10_CORPUS, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn actual_single_input_remux_publishes_one_output_preserves_original_and_reopens_without_tools()
 {
    let _media_guard = media::TEST_LOCK.lock().await;
    let content = media::sample();
    let h = Harness::open(&content).await;
    let service = media::tools(&h.host).await;
    let intent = h
        .intent(
            "file",
            Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        )
        .await;
    let placement = h.host.execution_placement().unwrap();
    placement.submit(intent.clone()).await.unwrap();
    let run = placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap();
    drop(run); // The original Management join still owns probe, worker and ingest.
    let job = tokio::time::timeout(
        CONTROL_TIMEOUT * 2,
        h.host.management().wait(&intent.key.job.command_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(job.state, "completed");
    let fixed = placement.snapshot(&intent.key).await.unwrap();
    let artifact = fixed.artifact().unwrap();
    let ready = artifact.remux.as_ref().unwrap();
    assert_ne!(artifact.output.item_id, artifact.original.item_id);
    assert_eq!(
        artifact.original.file.hash,
        blake3::hash(&content).to_hex().to_string()
    );
    assert_eq!(ready.output_item_id, artifact.output.item_id);
    assert_eq!(ready.published_file, artifact.output.file);
    assert_eq!(
        ready.publication_command_id,
        artifact.output.publication.key.command_id
    );
    assert_eq!(
        artifact.output.publication.key.namespace,
        weft_media_derive::PLUGIN_ID
    );
    let outputs = h
        .host
        .files()
        .ingest()
        .jobs()
        .targets(&artifact.output.publication.key, "", 2)
        .await
        .unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].source.version, artifact.output.target.version);
    assert_eq!(h.count("read"), 1);
    assert!(fixed.saves.iter().all(|v| v.state == SaveState::Pending));
    assert_eq!(fixed.release, ReleaseState::Pending);
    let stats = std::fs::read(&h.events).unwrap();
    service.close().await.unwrap();
    h.host.close().await.unwrap();
    let reopened = trove_host::TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    let placement = reopened.execution_placement().unwrap();
    placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(placement.snapshot(&intent.key).await.unwrap(), fixed);
    assert_eq!(std::fs::read(&h.events).unwrap(), stats);
    reopened
        .files()
        .files()
        .ready_path(&artifact.original.file.hash)
        .await
        .unwrap();
    reopened
        .files()
        .files()
        .ready_path(&artifact.output.file.hash)
        .await
        .unwrap();
    reopened.close().await.unwrap();
}

/// The test stops after real remux publication and before the placement final
/// checkpoint, leaving only genuine OriginalReady/Prepared/weft-ingest evidence. This
/// injects response loss without a production switch or synthetic success row.
struct InterruptRemux {
    publish_before_interrupt: bool,
    host: Arc<trove_host::TroveHost>,
    service: Arc<trove_host::remote_remux::RemoteRemux>,
}

impl PlacementProcessor for InterruptRemux {
    fn process(
        &self,
        store: ManagementStore,
        placement: PlacementSnapshot,
        _cancel: CancellationToken,
        _shutdown: CancellationToken,
    ) -> BoxFuture<'static, trove_management::Result<()>> {
        let host = self.host.clone();
        let service = self.service.clone();
        let publish = self.publish_before_interrupt;
        async move {
            let key = placement.intent.key.clone();
            let original = media::original(&host, &key).await;
            let placement = store
                .record_processing(
                    &key,
                    &ProcessingState::Pending,
                    ProcessingState::OriginalReady {
                        original: Box::new(original.clone()),
                    },
                )
                .await?;
            let run = service
                .probe(VideoSourceRequest {
                    workspace_id: original.space().workspace_id.clone(),
                    source_item_id: original.item_id.clone(),
                    expected: original.file.clone(),
                })
                .await
                .unwrap();
            let RemoteRemuxResult::Probed(probe) = run.wait().await.unwrap() else {
                panic!("real probe required");
            };
            let Processing::Mp4StreamCopy { streams } = &placement.intent.processing else {
                panic!("remux intent required");
            };
            let request = RemuxRequest {
                source: probe.source.clone(),
                expected_producer: probe.producer.clone(),
                streams: streams.clone(),
            };
            request.validate_for(&probe).unwrap();
            let recipe = media::recipe(&request);
            let publication = recipe
                .submit(
                    key.execution_node_id.clone(),
                    original.space().clone(),
                    None,
                )
                .unwrap();
            let prepared = PreparedRemux {
                original,
                request: request.clone(),
                publication: publication.clone(),
                recipe_key: recipe.key().unwrap(),
            };
            store
                .record_processing(
                    &key,
                    &placement.processing,
                    ProcessingState::RemuxPrepared {
                        prepared: Box::new(prepared),
                    },
                )
                .await?;
            if !publish {
                return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
            }
            let RemoteRemuxResult::Ready(ready) =
                service.remux(request).await.unwrap().wait().await.unwrap()
            else {
                panic!("real published remux required");
            };
            assert_eq!(ready.publication_command_id, publication.key.command_id);
            assert_eq!(
                host.files()
                    .ingest()
                    .jobs()
                    .query(&publication.key)
                    .await
                    .unwrap()
                    .state(),
                weft_ingest::JobState::Completed
            );
            Err(trove_management::Error::Io(Arc::new(std::io::Error::from(
                std::io::ErrorKind::ConnectionAborted,
            ))))
        }
        .boxed()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M10_CORPUS, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn lost_remux_response_recovers_original_derived_job_without_provider_probe_or_worker() {
    let _media_guard = media::TEST_LOCK.lock().await;
    let h = Harness::open(&media::sample()).await;
    let service = media::tools(&h.host).await;
    let intent = h
        .intent(
            "file",
            Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        )
        .await;
    h.host
        .management()
        .submit_placement(intent.clone())
        .await
        .unwrap();
    let file_use = h
        .host
        .files()
        .owner()
        .files()
        .unwrap()
        .acquire_use()
        .await
        .unwrap();
    let run = h
        .host
        .management()
        .start_placement(
            &intent.key,
            start(&intent.key),
            (
                Arc::new(InterruptRemux {
                    publish_before_interrupt: true,
                    host: h.host.clone(),
                    service: service.clone(),
                }),
                file_use,
            ),
        )
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(CONTROL_TIMEOUT * 2, run.wait())
            .await
            .unwrap()
            .is_err()
    );
    let checkpoint = h
        .host
        .management()
        .store
        .placement(&intent.key)
        .await
        .unwrap();
    let ProcessingState::RemuxPrepared { prepared } = &checkpoint.processing else {
        panic!("real prepared checkpoint required");
    };
    let output_job = h
        .host
        .files()
        .ingest()
        .jobs()
        .query(&prepared.publication.key)
        .await
        .unwrap();
    assert_eq!(output_job.state(), weft_ingest::JobState::Completed);
    let before = std::fs::read(&h.events).unwrap();
    service.close().await.unwrap();
    assert!(h.host.close().await.is_err());
    let reopened = trove_host::TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    let placement = reopened.execution_placement().unwrap();
    placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let fixed = placement.snapshot(&intent.key).await.unwrap();
    let artifact = fixed.artifact().unwrap();
    assert_eq!(artifact.output.publication, prepared.publication);
    assert!(artifact.remux.as_ref().unwrap().reused);
    assert_eq!(
        artifact.remux.as_ref().unwrap().recipe_key,
        prepared.recipe_key
    );
    assert_eq!(
        reopened
            .files()
            .ingest()
            .jobs()
            .query(&prepared.publication.key)
            .await
            .unwrap(),
        output_job
    );
    assert_eq!(std::fs::read(&h.events).unwrap(), before);
    assert_eq!(fixed.release, ReleaseState::Pending);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the pinned media corpus and real local tools"]
async fn prepared_without_peer_joins_local_recovery_and_closes_cleanly() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::AsyncWriteExt;

    let _media_guard = media::TEST_LOCK.lock().await;
    let h = Harness::open(&media::sample()).await;
    let service = media::tools(&h.host).await;
    let intent = h
        .intent(
            "file",
            Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        )
        .await;
    let key = &intent.key;
    let manager = h.host.management();
    manager.submit_placement(intent.clone()).await.unwrap();
    let guard = h.host.files().files().acquire_use().await.unwrap();
    let interrupted = manager
        .start_placement(
            key,
            start(key),
            (
                Arc::new(InterruptRemux {
                    publish_before_interrupt: false,
                    host: h.host.clone(),
                    service,
                }),
                guard,
            ),
        )
        .await
        .unwrap();
    assert!(interrupted.wait().await.is_err());
    let ProcessingState::RemuxPrepared { prepared } =
        manager.store.placement(key).await.unwrap().processing
    else {
        panic!("expected the committed prepared recipe");
    };
    assert!(matches!(
        h.host
            .files()
            .ingest()
            .jobs()
            .query(&prepared.publication.key)
            .await,
        Err(weft_ingest::jobs::JobError::NotFound)
    ));
    assert!(h.host.close().await.is_err());

    let root = h.root.path();
    let gate = tokio::net::UnixListener::bind(root.join("worker-gate")).unwrap();
    let wrapper = root.join("local-derive");
    let python = media::path("WEFT_M10_PYTHON");
    std::os::unix::fs::symlink(
        media::path("WEFT_M12_DERIVE_EXECUTABLE"),
        root.join("derive-bin"),
    )
    .unwrap();
    std::fs::write(
        &wrapper,
        format!(
            r#"#!{}
import os, pathlib, socket, sys
root = pathlib.Path(__file__).parent
with (root / "worker-pids").open("a") as log:
    print(os.getpid(), file=log)
try:
    (root / "first-worker").touch(exist_ok=False)
except FileExistsError:
    pass
else:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as gate:
        gate.connect(str(root / "worker-gate"))
        assert gate.recv(1) == b"!"
os.execv(root / "derive-bin", [str(root / "derive-bin"), *sys.argv[1:]])
"#,
            python.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    let reopened = trove_host::TroveHost::open(config(&root.join("host")))
        .await
        .unwrap();
    let remux = reopened
        .enable_remote_remux(trove_host::remote_remux::TrustedVideoTools {
            worker_executable: wrapper,
            ffmpeg: media::path("WEFT_M10_FFMPEG"),
            ffprobe: media::path("WEFT_M10_FFPROBE"),
            video_hwaccel: weft_media_derive::VideoHwAccel::None,
        })
        .await
        .unwrap();
    let (mut first_worker, _) = tokio::time::timeout(CONTROL_TIMEOUT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    let placement = reopened.execution_placement().unwrap();
    let observer = placement.run(key, start(key)).await.unwrap();
    first_worker.write_all(b"!").await.unwrap();
    observer.wait().await.unwrap();
    let done = placement.snapshot(key).await.unwrap();
    let output = done.artifact().unwrap();
    assert_eq!(output.output.publication, prepared.publication);
    assert!(!output.remux.as_ref().unwrap().reused);
    assert!(
        std::fs::read_to_string(root.join("worker-pids"))
            .unwrap()
            .lines()
            .count()
            >= 2
    );
    remux.close().await.unwrap();
    reopened.close().await.unwrap();
}

struct InterruptedTail;

impl PlacementProcessor for InterruptedTail {
    fn process(
        &self,
        _: ManagementStore,
        _: PlacementSnapshot,
        _: CancellationToken,
        _: CancellationToken,
    ) -> BoxFuture<'static, trove_management::Result<()>> {
        async { Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into()) }.boxed()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the pinned synthetic media corpus and real media tools"]
async fn interrupted_derivation_resumes_when_processor_is_ready_after_reopen() {
    let _media_guard = media::TEST_LOCK.lock().await;
    let h = Harness::open(&media::sample()).await;
    let intent = h
        .intent(
            "file",
            Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        )
        .await;
    let key = &intent.key;
    let m = h.host.management();
    m.submit_placement(intent.clone()).await.unwrap();
    let guard = h.host.files().files().acquire_use().await.unwrap();
    assert!(
        m.start_placement(key, start(key), (Arc::new(InterruptedTail), guard))
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert_eq!(m.job(&key.job.command_id).await.unwrap().state, "completed");
    assert_eq!(
        m.store.placement(key).await.unwrap().processing,
        ProcessingState::Pending
    );
    let original_events = std::fs::read(&h.events).unwrap();
    assert!(h.host.close().await.is_err());
    let reopened = trove_host::TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    assert!(
        reopened
            .execution_placement()
            .unwrap()
            .snapshot(key)
            .await
            .unwrap()
            .artifact()
            .is_none()
    );
    let tools = media::tools(&reopened).await;
    tokio::time::timeout(
        CONTROL_TIMEOUT * 2,
        reopened.management().wait(&key.job.command_id),
    )
    .await
    .unwrap()
    .unwrap();
    let fixed = reopened
        .execution_placement()
        .unwrap()
        .snapshot(key)
        .await
        .unwrap();
    let artifact = fixed.artifact().unwrap();
    assert_ne!(artifact.original.file.hash, artifact.output.file.hash);
    assert_eq!(artifact.remux.as_ref().unwrap().streams, vec![0, 1]);
    assert_eq!(std::fs::read(&h.events).unwrap(), original_events);
    reopened
        .files()
        .files()
        .ready_path(&artifact.output.file.hash)
        .await
        .unwrap();
    tools.close().await.unwrap();
    reopened.close().await.unwrap();
}
