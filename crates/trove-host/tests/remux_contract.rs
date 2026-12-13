#![cfg(all(unix, not(target_os = "ios")))]
//! Source-only delivery. Real central tools/weft-ingest/TLS are mandatory when selected.
mod remux_support;
use futures::{FutureExt, StreamExt};
use remux_support::*;
use std::{
    io::{Seek, SeekFrom, Write},
    sync::{Arc, atomic::Ordering},
};
use trove_core::library::remux::*;
use weft_core::{
    ErrorCode,
    items::{GetItem, ItemSpaceKey, LocalFileStatus},
    transport::Transport,
};

fn space(source: &VideoSourceRequest) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: source.workspace_id.clone(),
    }
}

fn request(probe: &VideoProbeReceipt) -> RemuxRequest {
    // The test explicitly chooses the first actual video and audio streams,
    // never the positions in the returned Vec or assumed FFmpeg indices.
    let mut streams = [VideoStreamKind::Video, VideoStreamKind::Audio]
        .into_iter()
        .map(|kind| {
            probe
                .streams
                .iter()
                .find(|stream| stream.kind == kind)
                .unwrap()
                .index
        })
        .collect::<Vec<_>>();
    streams.sort_unstable();
    RemuxRequest {
        source: probe.source.clone(),
        expected_producer: probe.producer.clone(),
        streams,
    }
}

fn recipe(request: &RemuxRequest) -> weft_media_derive::DerivationRequest {
    let tool = |value: &ToolFingerprint| weft_media_derive::ToolFingerprint {
        version: value.version.clone(),
        executable_blake3: value.executable_blake3.clone(),
        version_output_blake3: value.version_output_blake3.clone(),
    };
    weft_media_derive::DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: weft_media_derive::CasSource {
            hash: request.source.expected.hash.clone(),
            version: request.source.expected.hash.clone(),
            size: request.source.expected.size,
        },
        tools: weft_media_derive::ToolIdentity::Ffmpeg {
            ffmpeg: tool(&request.expected_producer.tools.ffmpeg),
            ffprobe: tool(&request.expected_producer.tools.ffprobe),
        },
        operation: weft_media_derive::Operation::Remux {
            container: weft_media_derive::Container::Mp4,
            streams: request.streams.clone(),
        },
    }
}

async fn auth(server: &Server, probe: &VideoProbeReceipt) {
    for (token, header, code) in [
        (
            "incorrect-remux-contract-token-000000000001",
            None,
            ErrorCode::Unauthenticated,
        ),
        (TOKEN, Some("x-weft-remote"), ErrorCode::PermissionDenied),
        (TOKEN, Some("x-weft-pair"), ErrorCode::PermissionDenied),
    ] {
        let (http, mut config) =
            weft_core::lan::client_config(&server.url, server.cert.as_bytes(), token).unwrap();
        if let Some(header) = header {
            config = config.with_default_header(header, "forbidden");
        }
        let rpc = api::RemoteRemuxClient::new(Transport::Http(Arc::new(http)), config);
        let error = match rpc.probe(probe.source.clone().try_into().unwrap()).await {
            Err(error) => error,
            Ok(mut stream) => stream
                .message()
                .await
                .expect_err("unauthorized Probe succeeded"),
        };
        assert_eq!(error.code, code);
        let error = match rpc.remux(request(probe).try_into().unwrap()).await {
            Err(error) => error,
            Ok(mut stream) => stream
                .message()
                .await
                .expect_err("unauthorized Remux succeeded"),
        };
        assert_eq!(error.code, code);
        let operation = RemoteRemuxOperation {
            producer_node_id: "unauthorized-node".into(),
            operation_id: uuid::Uuid::now_v7().to_string(),
            request: RemoteRemuxRequest::Probe(probe.source.clone()),
        };
        let error = rpc
            .cancel_and_wait(operation.try_into().unwrap())
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, code);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: fixed media fixture corpus, rebuilt media derivation worker, real tools, TLS and SQLite/ingest"]
async fn authenticated_probe_explicit_mp4_whole_ready_reuse_and_compaction() {
    let h = Harness::open().await;
    let before = cas_paths(h.host.files().cas_root());
    let probe = h.probe().await;
    assert_eq!(
        before,
        cas_paths(h.host.files().cas_root()),
        "Probe wrote new CAS objects"
    );
    assert_eq!(probe.source, h.source);
    assert_eq!(probe.producer.artifact, weft_media_derive::ARTIFACT);
    let video = probe
        .streams
        .iter()
        .find(|stream| stream.kind == VideoStreamKind::Video)
        .unwrap();
    assert!(video.width.unwrap() > 0 && video.height.unwrap() > 0);
    let audio = probe
        .streams
        .iter()
        .find(|stream| stream.kind == VideoStreamKind::Audio)
        .unwrap();
    assert!(audio.sample_rate.unwrap() > 0 && audio.channels.unwrap() > 0);
    assert!(
        probe
            .streams
            .iter()
            .all(|stream| !stream.codec.is_empty() && stream.time_base.contains('/'))
    );
    let wanted = request(&probe);
    let submitted = recipe(&wanted)
        .submit(
            h.host.files().owner().identity().to_owned(),
            space(&h.source),
            None,
        )
        .unwrap();
    // Probe has no weft-ingest submit and no output publication.
    assert!(
        h.host
            .files()
            .ingest()
            .jobs()
            .query(&submitted.key)
            .await
            .is_err()
    );
    let server = Server::open(&h.host).await;
    auth(&server, &probe).await;
    let client = server.client(TOKEN);
    let remote = RemoteRemuxClient::new(client.clone()).unwrap();
    let probed = finish(remote.probe(h.source.clone()).await.unwrap()).await;
    assert_eq!(
        probed.outcome.unwrap(),
        RemoteRemuxResult::Probed(probe.clone())
    );
    let mut changed = wanted.clone();
    changed.expected_producer.artifact = "0".repeat(64);
    let failed = finish(remote.remux(changed).await.unwrap()).await;
    assert_eq!(
        failed.outcome.unwrap_err().primary,
        PreviewFailureCode::VersionChanged
    );
    let mut changed = h.source.clone();
    changed.expected.media_type = "video/matroska".into();
    let failed = finish(remote.probe(changed).await.unwrap()).await;
    assert_eq!(
        failed.outcome.unwrap_err().primary,
        PreviewFailureCode::VersionChanged
    );
    let absent = (0..=MAX_STREAM_INDEX)
        .find(|index| !probe.streams.iter().any(|stream| stream.index == *index))
        .unwrap();
    let mut changed = wanted.clone();
    changed.streams = vec![absent];
    let failed = finish(remote.remux(changed).await.unwrap()).await;
    assert_eq!(
        failed.outcome.unwrap_err().primary,
        PreviewFailureCode::InvalidInput
    );
    for streams in [
        vec![],
        vec![video.index, video.index],
        vec![128],
        vec![2, 1],
    ] {
        let mut invalid = wanted.clone();
        invalid.streams = streams;
        assert_eq!(
            h.service.remux(invalid).await.err().unwrap().primary,
            PreviewFailureCode::InvalidInput
        );
    }
    assert!(
        h.host
            .files()
            .ingest()
            .jobs()
            .query(&submitted.key)
            .await
            .is_err()
    );
    let finished = finish(remote.remux(wanted.clone()).await.unwrap()).await;
    let RemoteRemuxResult::Ready(ready) = finished.outcome.clone().unwrap() else {
        panic!("actual Ready required")
    };
    assert!(!ready.reused);
    assert_eq!(ready.producer, probe.producer);
    assert_eq!(ready.streams, wanted.streams);
    assert_ne!(ready.output_item_id, h.source.source_item_id);
    assert_ne!(ready.published_file.hash, h.source.expected.hash);
    assert_eq!(ready.published_file.media_type, "application/octet-stream");
    let job = h
        .host
        .files()
        .ingest()
        .jobs()
        .query(&submitted.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(job.state, weft_ingest::JobState::Completed);
    assert_eq!(job.published_files, 1);
    assert_eq!(job.request, submitted);
    let targets = h
        .host
        .files()
        .ingest()
        .jobs()
        .targets(&submitted.key, "", 2)
        .await
        .unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].item_id.as_ref(), Some(&ready.output_item_id));
    let owner = h.host.files().owner();
    let local = owner
        .item_file_state(space(&h.source), ready.output_item_id.clone())
        .await
        .unwrap();
    assert_eq!(local.status, LocalFileStatus::Ready);
    assert_eq!(local.verified_bytes, ready.published_file.size);
    h.host
        .files()
        .files()
        .ready_path(&ready.published_file.hash)
        .await
        .unwrap();
    let bytes = h
        .host
        .read_file(
            h.source.workspace_id.clone(),
            ready.output_item_id.clone(),
            0,
            12,
        )
        .await
        .unwrap();
    assert_eq!(&bytes.bytes[4..8], b"ftyp");
    h.reaped();
    assert_eq!(
        remote
            .cancel_and_wait(finished.operation.clone())
            .await
            .unwrap(),
        finished
    );
    let RemoteRemuxResult::Ready(reused) = finish(remote.remux(wanted.clone()).await.unwrap())
        .await
        .outcome
        .unwrap()
    else {
        panic!("actual reuse required")
    };
    assert!(reused.reused);
    assert_eq!(reused.output_item_id, ready.output_item_id);
    assert_eq!(reused.published_file, ready.published_file);
    // Corrupt a real, test-owned output while preserving its stored metadata.
    // Reuse must perform a whole CAS check, not trust the Ready cache or header.
    let output = h
        .host
        .files()
        .files()
        .ready_path(&ready.published_file.hash)
        .await
        .unwrap();
    let original = std::fs::read(&output).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(&output)
        .unwrap();
    file.seek(SeekFrom::End(-1)).unwrap();
    file.write_all(&[original.last().unwrap() ^ 1]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let failed = finish(remote.remux(wanted.clone()).await.unwrap()).await;
    assert_eq!(
        failed.outcome.unwrap_err().primary,
        PreviewFailureCode::NotReady
    );
    std::fs::write(output, original).unwrap();
    h.host
        .files()
        .ingest()
        .compact_completed(&submitted.key)
        .await
        .unwrap();
    let failed = finish(remote.remux(wanted).await.unwrap()).await;
    assert_eq!(
        failed.outcome.unwrap_err().primary,
        PreviewFailureCode::NotReady
    );
    assert_eq!(
        owner
            .item_get_file_meta(GetItem {
                space: space(&h.source),
                item_id: h.source.source_item_id.clone()
            })
            .await
            .unwrap(),
        h.source.expected
    );
    // HTTP has no remote cleanup ACK. Snapshot local closure independently,
    // then run the owned server/Host barriers before asserting this observation.
    let remote_ack = client.close().await;
    let local_close = (
        client.stats.closed.load(Ordering::Relaxed),
        client.stats.calls.load(Ordering::Relaxed),
        client.stats.watches.load(Ordering::Relaxed),
    );
    eprintln!("HTTP local close (closed, calls, watches): {local_close:?}");
    eprintln!("HTTP remote cleanup ACK (unsupported): {remote_ack}");
    server.close().await;
    let first = h.service.close().await.unwrap_err();
    assert_eq!(first.primary, PreviewFailureCode::VersionChanged);
    assert_eq!(h.service.close().await.unwrap_err(), first);
    assert!(h.host.close().await.is_err());
    h.reaped();
    assert_eq!(local_close, (true, 0, 0), "HTTP local client must drain");
    assert!(!remote_ack, "HTTP does not acknowledge remote cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run with tools/nas/rollout_check.py --ephemeral, blocked probe and TLS"]
async fn nas_drain_fences_lan_media_without_interrupting_a_probe_or_blocking_cancel() {
    use trove_host::remote_remux::{RemoteRemux, TrustedVideoTools};

    let h = Harness::open_with_media(path("TROVE_NAS_PROBE_MEDIA")).await;
    let wanted = request(&h.probe().await);
    let management = h.host.management();
    let service = RemoteRemux::start_with_admission(
        h.host.files().owner(),
        h.host.files().ingest(),
        h.host.files().cas_root().to_owned(),
        h.root.path().join("nas-media-scratch"),
        TrustedVideoTools {
            worker_executable: h.worker.clone(),
            ffmpeg: path("WEFT_M10_FFMPEG"),
            ffprobe: h.ffprobe.clone(),
            video_hwaccel: weft_media_derive::VideoHwAccel::None,
        },
        Some(&management),
    )
    .unwrap();
    service.initialized().await.unwrap();
    let server = Server::listen(service.register(connectrpc::Router::new())).await;
    let client = server.client(TOKEN);
    let remote = RemoteRemuxClient::new(client.clone()).unwrap();
    h.gate();
    let mut probe = remote.probe(h.source.clone()).await.unwrap();
    assert!(matches!(
        probe.next().await,
        Some(Ok(RemoteRemuxEvent::Accepted(_)))
    ));
    h.entered().await;
    let mut queued = remote.remux(wanted.clone()).await.unwrap();
    let Some(Ok(RemoteRemuxEvent::Accepted(operation))) = queued.next().await else {
        panic!("queued remux was not accepted")
    };
    let drain = management.begin_drain(240_000).await.unwrap();
    assert!(drain.active >= 2 && !drain.ready);
    assert_eq!(drain.routes, 0);
    assert_eq!(h.host.files().ingest().active_attempts(), 0);
    drop(queued);
    let cancelled = remote.cancel_and_wait(operation).await.unwrap();
    assert_eq!(
        cancelled.outcome.unwrap_err().primary,
        PreviewFailureCode::Cancelled
    );
    assert!(management.seal_drain(drain.token.clone()).await.is_err());
    for rejected in [
        remote.probe(h.source.clone()).await,
        remote.remux(wanted).await,
    ] {
        let error = match rejected {
            Err(error) => error,
            Ok(mut events) => events.next().await.unwrap().unwrap_err(),
        };
        assert_eq!(error.code, ErrorCode::ResourceExhausted);
    }
    h.release();
    let Some(Ok(RemoteRemuxEvent::Finished(finished))) = probe.next().await else {
        panic!("admitted probe did not finish")
    };
    assert!(matches!(finished.outcome, Ok(RemoteRemuxResult::Probed(_))));
    assert!(probe.next().await.is_none());
    h.reaped();
    assert!(management.seal_drain(drain.token).await.unwrap().ready);
    client.close().await;
    server.close().await;
    service.close().await.unwrap();
    h.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: real worker/process gates and fixed media fixture source"]
async fn real_observer_drop_cancel_disconnect_and_host_close_join_children() {
    let h = Harness::open().await;
    let probe = h.probe().await;
    let wanted = request(&probe);
    h.gate();
    let run = h.service.probe(h.source.clone()).await.unwrap();
    let operation = run.operation().clone();
    h.entered().await;
    let mut queued = Vec::new();
    for _ in 0..5 {
        queued.push(h.service.remux(wanted.clone()).await.unwrap());
    }
    assert!(run.wait().now_or_never().is_none());
    // Dropping the observing handle cannot start another media worker.
    drop(run);
    for pending in queued {
        assert_eq!(
            pending.cancel_and_wait().await.unwrap_err().primary,
            PreviewFailureCode::Cancelled
        );
    }
    println!("REMOTE_REMUX requests=5 busy=0 queued_cancelled=5");
    let config = weft_media_derive::WorkerConfig {
        cas_root: h.host.files().cas_root().to_path_buf(),
        scratch_root: h.root.path().join("must-not-start"),
        tools: weft_media_derive::ToolPaths {
            ffmpeg: Some(path("WEFT_M10_FFMPEG")),
            ffprobe: Some(h.ffprobe.clone()),
            vips: None,
            vipsheader: None,
            ..Default::default()
        },
    };
    let recipe = recipe(&wanted);
    assert!(matches!(
        weft_media_derive::start_video_probe(
            recipe.source,
            recipe.tools,
            config,
            h.worker.clone(),
            h.host.files().files().acquire_use().await.unwrap(),
        ),
        Err(weft_media_derive::Error::Capacity)
    ));
    let finished = tokio::time::timeout(WAIT, h.service.cancel_and_wait(operation.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        finished.outcome.as_ref().unwrap_err().primary,
        PreviewFailureCode::Cancelled
    );
    assert_eq!(
        h.service.cancel_and_wait(operation).await.unwrap(),
        finished
    );
    h.reaped();
    h.release();
    let server = Server::open(&h.host).await;
    let client = server.client(TOKEN);
    let remote = RemoteRemuxClient::new(client.clone()).unwrap();
    h.gate();
    let mut events = remote.probe(h.source.clone()).await.unwrap();
    let Some(Ok(RemoteRemuxEvent::Accepted(operation))) = events.next().await else {
        panic!("Accepted required")
    };
    h.entered().await;
    drop(events);
    h.wait_reaped().await;
    // Disconnect alone is only a signal. The separately retained completion is
    // the acknowledgement, and all actual child/socket resources must be gone.
    let finished = remote.cancel_and_wait(operation).await.unwrap();
    assert_eq!(
        finished.outcome.unwrap_err().primary,
        PreviewFailureCode::Cancelled
    );
    h.reaped();
    h.release();
    h.gate();
    let run = h.service.probe(h.source.clone()).await.unwrap();
    h.entered().await;
    // HTTP has no remote cleanup ACK. Snapshot local closure independently,
    // then run the owned server/Host barriers before asserting this observation.
    let remote_ack = client.close().await;
    let local_close = (
        client.stats.closed.load(Ordering::Relaxed),
        client.stats.calls.load(Ordering::Relaxed),
        client.stats.watches.load(Ordering::Relaxed),
    );
    eprintln!("HTTP local close (closed, calls, watches): {local_close:?}");
    eprintln!("HTTP remote cleanup ACK (unsupported): {remote_ack}");
    server.close().await;
    assert!(h.host.close().now_or_never().is_none());
    drop(run);
    tokio::time::timeout(WAIT, h.host.close())
        .await
        .unwrap()
        .unwrap();
    h.reaped();
    h.host.close().await.unwrap();
    assert_eq!(
        h.service
            .probe(h.source.clone())
            .await
            .err()
            .unwrap()
            .primary,
        PreviewFailureCode::Closed
    );
    assert_eq!(local_close, (true, 0, 0), "HTTP local client must drain");
    assert!(!remote_ack, "HTTP does not acknowledge remote cleanup");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: trusted worker replacement and real original CAS guard"]
async fn changed_worker_and_corrupt_original_cannot_start_publication() {
    for changed in ["worker", "ffprobe", "version output", "source"] {
        let h = Harness::open().await;
        let probe = h.probe().await;
        let wanted = request(&probe);
        let submitted = recipe(&wanted)
            .submit(
                h.host.files().owner().identity().to_owned(),
                space(&h.source),
                None,
            )
            .unwrap();
        if changed == "version output" {
            // Change a build-detail line while keeping the wrapper and first version line intact.
            std::fs::write(h.control.join("alternate-build"), b"").unwrap();
        } else if changed != "source" {
            let path = if changed == "worker" {
                &h.worker
            } else {
                &h.ffprobe
            };
            let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
            file.write_all(b"\n# changed private worker\n").unwrap();
        } else {
            let source = h
                .host
                .files()
                .files()
                .ready_path(&h.source.expected.hash)
                .await
                .unwrap();
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(source)
                .unwrap();
            file.write_all(b"broken-source").unwrap();
        }
        let run = h.service.remux(wanted).await.unwrap();
        let error = run.wait().await.unwrap_err();
        assert_eq!(
            error.primary,
            if changed != "source" {
                PreviewFailureCode::VersionChanged
            } else {
                PreviewFailureCode::NotReady
            }
        );
        assert!(matches!(
            h.host.files().ingest().jobs().query(&submitted.key).await,
            Err(weft_ingest::jobs::JobError::NotFound)
        ));
        h.reaped();
        assert_eq!(h.service.close().await.unwrap_err(), error);
        assert!(h.host.close().await.is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: real probe gated after the verified input copy"]
async fn source_changed_during_probe_preserves_primary_and_postcheck_cleanup() {
    let h = Harness::open().await;
    let probe = h.probe().await;
    let wanted = request(&probe);
    let submitted = recipe(&wanted)
        .submit(
            h.host.files().owner().identity().to_owned(),
            space(&h.source),
            None,
        )
        .unwrap();
    let source = h
        .host
        .files()
        .files()
        .ready_path(&h.source.expected.hash)
        .await
        .unwrap();
    h.gate();
    let run = h.service.remux(wanted).await.unwrap();
    h.entered().await;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(source)
        .unwrap();
    file.write_all(b"changed-after-input-copy").unwrap();
    file.sync_all().unwrap();
    drop(file);
    h.release();
    let error = run.wait().await.unwrap_err();
    assert_eq!(error.primary, PreviewFailureCode::VersionChanged);
    assert!(error.cleanup.contains(&PreviewFailureCode::NotReady));
    assert!(
        h.host
            .files()
            .ingest()
            .jobs()
            .query(&submitted.key)
            .await
            .is_err()
    );
    h.reaped();
    assert_eq!(h.service.close().await.unwrap_err(), error);
    assert!(h.host.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: fixed media fixture source, real worker/ingest/TLS, two original remux publications"]
async fn authenticated_equal_content_remux_publishes_distinct_item_and_job() {
    use std::panic::AssertUnwindSafe;

    async fn full_read(h: &Harness, source: &VideoSourceRequest) -> Vec<u8> {
        h.host
            .files()
            .files()
            .ready_path(&source.expected.hash)
            .await
            .unwrap();
        let mut bytes = Vec::with_capacity(usize::try_from(source.expected.size).unwrap());
        while (bytes.len() as u64) < source.expected.size {
            let offset = bytes.len() as u64;
            let length = (source.expected.size - offset).min(64 * 1024) as u32;
            let chunk = h
                .host
                .read_file(
                    source.workspace_id.clone(),
                    source.source_item_id.clone(),
                    offset,
                    length,
                )
                .await
                .unwrap();
            assert_eq!(chunk.item_id, source.source_item_id);
            assert_eq!(chunk.hash, source.expected.hash);
            assert_eq!(chunk.offset, offset);
            assert_eq!(chunk.bytes.len(), length as usize);
            assert_eq!(
                chunk.eof,
                offset + u64::from(length) == source.expected.size
            );
            bytes.extend_from_slice(&chunk.bytes);
        }
        assert_eq!(bytes.len() as u64, source.expected.size);
        assert_eq!(
            blake3::hash(&bytes).to_hex().to_string(),
            source.expected.hash
        );
        bytes
    }

    let h = Harness::open().await;
    let server = Server::open(&h.host).await;
    let client = server.client(TOKEN);
    let remote = RemoteRemuxClient::new(client.clone()).unwrap();
    let body = AssertUnwindSafe(async {
        let owner = h.host.files().owner();
        let ingest = h.host.files().ingest();
        let jobs = ingest.jobs();
        let mut source = h.source.clone();
        let mut previous_key = None;
        let mut previous_bytes: Option<Vec<u8>> = None;
        for equal_content in [false, true] {
            let probed = finish(remote.probe(source.clone()).await.unwrap()).await;
            let RemoteRemuxResult::Probed(probe) = probed.outcome.unwrap() else {
                panic!("actual Probe required")
            };
            assert_eq!(probe.source, source);
            assert_eq!(probe.producer.artifact, weft_media_derive::ARTIFACT);
            let wanted = request(&probe);
            wanted.validate_for(&probe).unwrap();
            let derivation = recipe(&wanted);
            let submitted = derivation
                .submit(owner.identity().to_owned(), space(&source), None)
                .unwrap();
            if let Some(previous) = &previous_key {
                assert_ne!(&submitted.key, previous);
            }
            assert!(matches!(
                jobs.query(&submitted.key).await,
                Err(weft_ingest::jobs::JobError::NotFound)
            ));
            let finished = finish(remote.remux(wanted.clone()).await.unwrap()).await;
            assert_eq!(
                finished.operation.request,
                RemoteRemuxRequest::Remux(wanted.clone())
            );
            let RemoteRemuxResult::Ready(ready) = finished.outcome.as_ref().unwrap() else {
                panic!("actual Ready required")
            };
            assert!(!ready.reused);
            assert_eq!(ready.producer, probe.producer);
            assert_eq!(ready.streams, wanted.streams);
            assert_eq!(ready.recipe_key, derivation.key().unwrap());
            assert_eq!(ready.recipe_version, RECIPE_VERSION);
            assert_eq!(ready.publication_command_id, submitted.key.command_id);
            assert_ne!(ready.output_item_id, source.source_item_id);
            assert_ne!(ready.output_item_id, h.source.source_item_id);
            assert_eq!(ready.published_file.media_type, "application/octet-stream");
            let job = jobs
                .query(&submitted.key)
                .await
                .unwrap()
                .into_full()
                .unwrap();
            assert_eq!(job.state, weft_ingest::JobState::Completed);
            assert_eq!(job.request, submitted);
            assert_eq!(job.request_digest, submitted.digest().unwrap());
            assert_eq!(job.published_files, 1);
            assert_eq!(job.published_bytes, ready.published_file.size);
            let targets = jobs.targets(&submitted.key, "", 2).await.unwrap();
            assert_eq!(targets.len(), 1);
            let target = &targets[0];
            assert_eq!(target.item_id.as_ref(), Some(&ready.output_item_id));
            assert_eq!(
                target
                    .intent
                    .as_ref()
                    .and_then(|intent| intent.file.as_ref()),
                Some(&ready.published_file)
            );
            let receipt = target.publication.as_ref().unwrap();
            assert_eq!(
                receipt.effect,
                weft_ingest::jobs::PublicationEffect::Created
            );
            let durable = receipt.item_receipt.as_ref().unwrap();
            assert!(durable.durable && durable.applied);
            assert_eq!(receipt.object.item_id, ready.output_item_id);
            assert_eq!(receipt.object.file.as_ref(), Some(&ready.published_file));
            let published = VideoSourceRequest {
                workspace_id: source.workspace_id.clone(),
                source_item_id: ready.output_item_id.clone(),
                expected: ready.published_file.clone(),
            };
            assert_eq!(
                owner
                    .item_get_file_meta(GetItem {
                        space: space(&published),
                        item_id: published.source_item_id.clone(),
                    })
                    .await
                    .unwrap(),
                published.expected
            );
            let local = owner
                .item_file_state(space(&published), published.source_item_id.clone())
                .await
                .unwrap();
            assert_eq!(local.hash, published.expected.hash);
            assert_eq!(local.status, LocalFileStatus::Ready);
            assert_eq!(local.verified_bytes, published.expected.size);
            let bytes = full_read(&h, &published).await;
            if equal_content {
                assert_eq!(published.expected.hash, source.expected.hash);
                assert_eq!(published.expected.size, source.expected.size);
                assert!(
                    bytes == *previous_bytes.as_ref().unwrap(),
                    "remux changed actual bytes"
                );
            } else {
                // Preserve the fixed media corpus distinct-content premise for the first publication.
                assert_ne!(published.expected.hash, source.expected.hash);
            }
            for original in [&source, &h.source] {
                assert_eq!(
                    owner
                        .item_get_file_meta(GetItem {
                            space: space(original),
                            item_id: original.source_item_id.clone(),
                        })
                        .await
                        .unwrap(),
                    original.expected
                );
            }
            assert_eq!(
                remote
                    .cancel_and_wait(finished.operation.clone())
                    .await
                    .unwrap(),
                finished
            );
            h.reaped();
            previous_key = Some(submitted.key.clone());
            previous_bytes = Some(bytes);
            // The next source is exactly the first actual weft-ingest publication; never re-import it.
            source = published;
        }
    })
    .catch_unwind()
    .await;

    // Complete every existing owner barrier even if a contract assertion failed.
    let client_close = AssertUnwindSafe(client.close()).catch_unwind().await;
    let local_close = (
        client.stats.closed.load(Ordering::Relaxed),
        client.stats.calls.load(Ordering::Relaxed),
        client.stats.watches.load(Ordering::Relaxed),
    );
    let server_close = AssertUnwindSafe(server.close()).catch_unwind().await;
    let host_close = AssertUnwindSafe(h.host.close()).catch_unwind().await;
    let reaped = std::panic::catch_unwind(AssertUnwindSafe(|| h.reaped()));
    eprintln!(
        "equal-content close: body_ok={}, local={local_close:?}, http_no_ack={}, server_joined={}, host_close_ok={}, children_reaped={}",
        body.is_ok(),
        matches!(client_close, Ok(false)),
        server_close.is_ok(),
        matches!(host_close, Ok(Ok(()))),
        reaped.is_ok(),
    );
    if let Err(error) = body {
        std::panic::resume_unwind(error);
    }
    assert!(
        matches!(client_close, Ok(false)),
        "HTTP has no remote cleanup ACK"
    );
    assert_eq!(local_close, (true, 0, 0));
    assert!(server_close.is_ok(), "TLS server must join");
    assert!(
        matches!(host_close, Ok(Ok(()))),
        "Host close must return success"
    );
    assert!(reaped.is_ok(), "actual children and sockets must be reaped");
}
