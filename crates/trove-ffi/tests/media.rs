#![cfg(unix)]

use futures::StreamExt;
use rust_runtime::BoxFuture;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use trove_ffi::*;

#[tokio::test]
async fn real_file_buffers_and_host_copies_keep_close_pending_until_disposed() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("source.bin");
    let input: Vec<u8> = (0..300 * 1024).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &input).unwrap();
    let session = TroveMediaSession::open_file(path.to_str().unwrap().to_owned())
        .await
        .unwrap();
    let source = session.snapshot().source;
    assert!(matches!(source.identity, SourceIdentity::Versioned { .. }));
    assert_eq!(source.size, input.len() as u64);
    assert_eq!(session.snapshot().phase, MediaPhase::Opening);
    let mut states = session.states();
    let mut independent = session.states();
    assert_eq!(states.next().await.unwrap().unwrap().source, source);
    assert_eq!(independent.next().await.unwrap().unwrap().source, source);
    let task = session
        .read_at(
            session.snapshot().generation,
            0,
            input.len() as u32,
            WorkPriority::Visible,
        )
        .unwrap();
    let buffer = task.wait().await.unwrap();
    assert!(matches!(task.wait().await, Err(MediaError::InvalidInput)));
    let lease = session
        .reserve_resource(
            buffer.generation(),
            ResourceKind::Compressed,
            input.len() as u64,
            WorkPriority::Visible,
        )
        .unwrap();
    let mut copy = vec![0xaa; input.len() + 2];
    for size in [0, input.len() - 1, input.len() + 1] {
        assert_eq!(
            buffer.copy_into(&mut copy[..size]),
            Err(MediaError::InvalidInput)
        );
        assert!(copy.iter().all(|byte| *byte == 0xaa));
    }
    buffer.copy_into(&mut copy[1..=input.len()]).unwrap();
    assert_eq!(copy[1..=input.len()], input);
    assert_eq!((copy[0], copy[input.len() + 1]), (0xaa, 0xaa));
    lease.finish().unwrap();
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        2 * input.len() as u64
    );
    assert_eq!(session.snapshot().budget.in_flight, 0);

    session.command(MediaCommand::Close).unwrap();
    copy.fill(0xaa);
    assert_eq!(
        buffer.copy_into(&mut copy[..input.len()]),
        Err(MediaError::Closed)
    );
    assert!(copy.iter().all(|byte| *byte == 0xaa));
    let close = session.close();
    futures::pin_mut!(close);
    assert!(futures::poll!(&mut close).is_pending());
    drop(copy);
    drop(lease);
    assert_eq!(
        session.snapshot().budget.compressed_bytes,
        input.len() as u64
    );
    assert!(futures::poll!(&mut close).is_pending());
    drop(buffer);
    let closed = close.await.unwrap();
    assert_eq!(closed, MediaCloseResult::default());
    assert_eq!(session.close().await.unwrap(), closed);
    assert_eq!(session.snapshot().phase, MediaPhase::Closed);
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(session.snapshot().budget.resources, 0);
    assert_eq!(session.snapshot().close_result, Some(closed));
    assert_eq!(
        states.next().await.unwrap().unwrap().phase,
        MediaPhase::Closed
    );
    assert!(states.next().await.is_none());
    assert_eq!(
        independent.next().await.unwrap().unwrap().phase,
        MediaPhase::Closed
    );
    let reopened = TroveMediaSession::open_file(path.to_str().unwrap().to_owned())
        .await
        .unwrap();
    assert_eq!(reopened.snapshot().source, source);
    assert_eq!(reopened.close().await.unwrap(), MediaCloseResult::default());
}

struct GatedSource {
    started: Notify,
    cancelled: Notify,
    gate: Semaphore,
    drained: AtomicBool,
    closed: AtomicBool,
}

impl MediaByteSource for GatedSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "ffi-fixture".into(),
                version: "1".into(),
            },
            size: 512 * 1024,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        _offset: u64,
        length: u32,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceRead, MediaError>> {
        Box::pin(async move {
            assert!(length <= 256 * 1024);
            self.started.notify_one();
            cancellation.cancelled().await;
            assert!(cancellation.is_cancelled());
            self.cancelled.notify_one();
            // Cancellation does not mean the foreign I/O has finished.
            self.gate.acquire().await.unwrap().forget();
            self.drained.store(true, Ordering::SeqCst);
            Err(MediaError::Cancelled)
        })
    }

    fn renew(
        &self,
        _: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceDescriptor, MediaError>> {
        Box::pin(async { Err(MediaError::Unsupported) })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), MediaError>> {
        Box::pin(async move {
            assert!(self.drained.load(Ordering::SeqCst));
            self.closed.store(true, Ordering::SeqCst);
            // Exercise preservation of a real callback cleanup failure.
            Err(MediaError::Io)
        })
    }
}

#[tokio::test]
async fn cancelled_ffi_waiter_detaches_but_foreign_io_and_close_errors_are_preserved() {
    let source = Arc::new(GatedSource {
        started: Notify::new(),
        cancelled: Notify::new(),
        gate: Semaphore::new(0),
        drained: AtomicBool::new(false),
        closed: AtomicBool::new(false),
    });
    let session = TroveMediaSession::open_source(source.clone()).unwrap();
    let task = session
        .read_at(
            session.snapshot().generation,
            0,
            512 * 1024,
            WorkPriority::Visible,
        )
        .unwrap();
    source.started.notified().await;
    let reservation = session.snapshot().budget.compressed_bytes;
    assert!(reservation >= 512 * 1024);
    let waiting = {
        let task = task.clone();
        tokio::spawn(async move { task.wait().await })
    };
    task.cancel();
    assert!(matches!(waiting.await.unwrap(), Err(MediaError::Cancelled)));
    source.cancelled.notified().await;
    assert_eq!(session.snapshot().budget.compressed_bytes, reservation);
    session.command(MediaCommand::Close).unwrap();
    assert!(futures::poll!(Box::pin(session.close())).is_pending());
    assert!(!source.closed.load(Ordering::SeqCst));
    source.gate.add_permits(1);
    let closed = session.close().await.unwrap();
    assert_eq!(closed.first_error, Some(MediaError::Io));
    assert!(closed.cleanup_errors.is_empty());
    assert_eq!(closed.omitted_cleanup_errors, 0);
    assert_eq!(session.close().await.unwrap(), closed);
    assert!(source.closed.load(Ordering::SeqCst));
    assert_eq!(session.snapshot().budget.compressed_bytes, 0);
    assert_eq!(session.snapshot().close_result, Some(closed));
}

// Exercise the generated Record/Enum serialization, not a hand-written DTO copy.
fn ffi_roundtrip<T: uniffi::FfiConverter<trove_ffi::UniFfiTag>>(value: T) -> T {
    T::try_lift(T::lower(value)).unwrap()
}

struct FailingCloseSource {
    closes: AtomicUsize,
}

impl MediaByteSource for FailingCloseSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "ffi-close-report".into(),
                version: "1".into(),
            },
            size: 8,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        _: u64,
        length: u32,
        _: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceRead, MediaError>> {
        Box::pin(async move {
            Ok(SourceRead::Data {
                source: self.descriptor(),
                bytes: vec![0; length as usize],
            })
        })
    }

    fn renew(
        &self,
        _: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<SourceDescriptor, MediaError>> {
        Box::pin(async { Err(MediaError::Unsupported) })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), MediaError>> {
        Box::pin(async move {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Err(MediaError::Io)
        })
    }
}

#[tokio::test]
async fn ffi_backend_and_source_errors_survive_report_roundtrip_and_repeated_close() {
    let source = Arc::new(FailingCloseSource {
        closes: AtomicUsize::new(0),
    });
    let session = TroveMediaSession::open_source(source.clone()).unwrap();
    let mut backend = session.attach_backend().unwrap();
    backend.next().await.unwrap().unwrap();
    let lease = session
        .reserve_resource(
            session.snapshot().generation,
            ResourceKind::Compressed,
            8,
            WorkPriority::Visible,
        )
        .unwrap();
    let request = session.command(MediaCommand::Close).unwrap();
    let backend_result = MediaCloseResult {
        first_error: Some(MediaError::Backend),
        cleanup_errors: vec![MediaError::Integrity, MediaError::Io],
        omitted_cleanup_errors: 0,
    };
    let ack = BackendReport {
        sequence: request.sequence,
        generation: request.generation,
        event: BackendEvent::Closed {
            result: ffi_roundtrip(backend_result.clone()),
        },
    };
    session.report_backend(ffi_roundtrip(ack.clone())).unwrap();
    // Keep a real resource alive so the duplicate ACK is observed before Closed.
    session.report_backend(ffi_roundtrip(ack)).unwrap();
    assert!(futures::poll!(Box::pin(session.close())).is_pending());
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    drop(lease);
    let report = tokio::time::timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    let expected = MediaCloseResult {
        first_error: Some(MediaError::Backend),
        cleanup_errors: vec![MediaError::Integrity, MediaError::Io, MediaError::Io],
        omitted_cleanup_errors: 0,
    };
    assert_eq!(
        report, expected,
        "equal backend/source Io errors are distinct"
    );
    assert_eq!(ffi_roundtrip(report.clone()), expected);
    assert_eq!(
        ffi_roundtrip(session.snapshot()).close_result,
        Some(expected.clone())
    );
    assert_eq!(session.close().await.unwrap(), expected);
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ffi_closed_validates_shape_before_ack_and_preserves_bounded_omitted_detail() {
    let source = Arc::new(FailingCloseSource {
        closes: AtomicUsize::new(0),
    });
    let session = TroveMediaSession::open_source(source.clone()).unwrap();
    let mut backend = session.attach_backend().unwrap();
    backend.next().await.unwrap().unwrap();
    let request = session.command(MediaCommand::Close).unwrap();
    let ack = |result| {
        ffi_roundtrip(BackendReport {
            sequence: request.sequence,
            generation: request.generation,
            event: BackendEvent::Closed { result },
        })
    };
    for invalid in [
        MediaCloseResult {
            first_error: None,
            cleanup_errors: vec![MediaError::Io],
            omitted_cleanup_errors: 0,
        },
        MediaCloseResult {
            first_error: None,
            cleanup_errors: vec![],
            omitted_cleanup_errors: 1,
        },
        MediaCloseResult {
            first_error: Some(MediaError::Io),
            cleanup_errors: vec![MediaError::Io; 17],
            omitted_cleanup_errors: 0,
        },
    ] {
        assert_eq!(
            session.report_backend(ack(invalid)),
            Err(MediaError::InvalidInput)
        );
    }
    assert!(futures::poll!(Box::pin(session.close())).is_pending());
    assert!(session.snapshot().close_result.is_none());
    assert_eq!(source.closes.load(Ordering::SeqCst), 0);
    let report = MediaCloseResult {
        first_error: Some(MediaError::Backend),
        cleanup_errors: vec![MediaError::Io; 16],
        omitted_cleanup_errors: 7,
    };
    assert_eq!(ffi_roundtrip(report.clone()), report);
    let rust: weft_media::MediaCloseResult = report.clone().into();
    assert_eq!(MediaCloseResult::from(rust), report);
    session.report_backend(ack(report)).unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(closed.first_error, Some(MediaError::Backend));
    assert_eq!(closed.cleanup_errors, vec![MediaError::Io; 16]);
    assert_eq!(
        closed.omitted_cleanup_errors, 8,
        "source cleanup continues after capacity"
    );
    assert_eq!(
        ffi_roundtrip(session.snapshot()).close_result,
        Some(closed.clone())
    );
    assert_eq!(ffi_roundtrip(closed.clone()), closed);
    assert_eq!(session.close().await.unwrap(), closed);
    assert_eq!(source.closes.load(Ordering::SeqCst), 1);
}

#[test]
fn reader_hints_cover_local_and_library_media_without_implying_playability() {
    use MediaSelectionKind::*;
    let select = |name: &str, mime: &str, platform_kind| {
        ffi_roundtrip(media_selection_hint(MediaFileHint {
            name: name.to_owned(),
            media_type: Some(mime.into()),
            platform_kind,
        }))
    };
    for ext in [
        "PNG", "JPG", "JpEg", "GIF", "TIF", "TiFf", "WebP", "AVIF", "BmP",
    ] {
        assert_eq!(
            select(&format!("local.{ext}"), "application/octet-stream", None),
            Image
        );
    }
    for name in [
        "unknown",
        "png",
        "source.bin",
        "source.webp.tmp",
        "source.png.txt",
    ] {
        assert_eq!(select(name, "application/octet-stream", None), Source);
    }
    for ext in [
        "mp4", "m4v", "mov", "webm", "MKV", "avi", "mpeg", "mpg", "ts", "m2ts", "ogv",
    ] {
        assert_eq!(select(&format!("local.{ext}"), "", None), Video);
    }
    assert_eq!(select("data", "image/tiff", None), Image);
    assert_eq!(select("title", "VIDEO/MP4; codecs=h264", None), Video);
    assert_eq!(select("item.cbz", "image/png", None), Image);
    assert_eq!(select("item.cbz", "video/mp4", None), Video);
    assert_eq!(select("file", "", Some(MediaKind::Image)), Image);
    assert_eq!(select("channel", "", Some(MediaKind::Video)), Video);
    for (ext, mime, format) in [
        ("CBZ", "application/vnd.comicbook+zip", ComicFormat::Zip),
        ("cbr", "application/x-rar-compressed", ComicFormat::Rar),
        ("cb7", "application/x-7z-compressed", ComicFormat::SevenZip),
    ] {
        assert_eq!(
            select(&format!("archive.{ext}"), "", None),
            Comic { format }
        );
        assert_eq!(select("archive", mime, None), Comic { format });
    }
}

#[tokio::test]
async fn explicit_video_binds_the_original_and_only_the_current_backend_can_acknowledge() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("generic");
    std::fs::write(&path, [0; 32]).unwrap();
    let path = path.to_str().unwrap().to_owned();
    let initial = TroveMediaSession::open_file(path.clone()).await.unwrap();
    let hint = MediaFileHint {
        name: "generic".into(),
        media_type: None,
        platform_kind: None,
    };
    assert_eq!(
        initial.select_reader(hint.clone(), None).await.unwrap(),
        MediaSelectionKind::Source
    );
    let identity = initial.snapshot().source;
    assert_eq!(initial.close().await.unwrap(), MediaCloseResult::default());
    let session = TroveMediaSession::open_file(path).await.unwrap();
    let mut changed = identity.clone();
    changed.size += 1;
    assert_eq!(
        session.select_reader(hint.clone(), Some(changed)).await,
        Err(MediaError::SourceChanged)
    );
    assert_eq!(
        session
            .select_reader(hint.clone(), Some(identity))
            .await
            .unwrap(),
        MediaSelectionKind::Video
    );
    assert!(!session.snapshot().can_control_video);

    let mut backend = session.attach_backend().unwrap();
    let open = backend.next().await.unwrap().unwrap();
    let report = |request: &BackendRequest, event| {
        session.report_backend(ffi_roundtrip(BackendReport {
            sequence: request.sequence,
            generation: request.generation,
            event,
        }))
    };
    let play = session.command(MediaCommand::Play).unwrap();
    assert_eq!(session.snapshot().desired.intent, PlaybackIntent::Playing);
    assert_eq!(session.snapshot().phase, MediaPhase::Opening);
    assert_eq!(
        report(&open, BackendEvent::Unsupported),
        Err(MediaError::Stale)
    );
    report(
        &play,
        BackendEvent::Opened {
            capabilities: BackendCapabilities {
                backend: "synthetic".into(),
                platform: "contract".into(),
                kind: MediaKind::Video,
                container: "fixture".into(),
                video_codec: None,
                audio_codec: None,
                profile: None,
                output: "test".into(),
                hardware_decode: Evidence::Pending,
                seamless_renewal: Evidence::Pending,
                duration_us: Some(5_000_000),
                tracks: vec![],
            },
        },
    )
    .unwrap();
    let ready = ffi_roundtrip(session.snapshot());
    assert_eq!(ready.phase, MediaPhase::Ready);
    assert!(ready.can_control_video && !ready.can_play_as_video);
    assert_eq!(
        session.select_reader(hint.clone(), None).await,
        Err(MediaError::InvalidInput)
    );
    let seek = session
        .command(MediaCommand::Seek {
            position_us: 2_000_000,
        })
        .unwrap();
    assert_eq!(
        report(
            &play,
            BackendEvent::Presented {
                position_us: 1_000_000
            }
        ),
        Err(MediaError::Stale)
    );
    report(
        &seek,
        BackendEvent::Playback {
            phase: MediaPhase::Playing,
            position_us: 1_500_000,
            rate: 1.0,
        },
    )
    .unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Seeking);
    report(
        &seek,
        BackendEvent::Seeked {
            position_us: 2_000_000,
        },
    )
    .unwrap();
    assert_eq!(session.snapshot().phase, MediaPhase::Ready);
    let close = session.command(MediaCommand::Close).unwrap();
    assert!(!session.snapshot().can_control_video);
    assert!(futures::poll!(Box::pin(session.close())).is_pending());
    assert_eq!(
        report(
            &seek,
            BackendEvent::Closed {
                result: MediaCloseResult::default()
            }
        ),
        Err(MediaError::Stale)
    );
    assert!(futures::poll!(Box::pin(session.close())).is_pending());
    assert_eq!(
        backend.next().await.unwrap().unwrap().target.intent,
        PlaybackIntent::Closed
    );
    report(
        &close,
        BackendEvent::Closed {
            result: MediaCloseResult::default(),
        },
    )
    .unwrap();
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    assert!(backend.next().await.is_none());
    assert_eq!(
        session.select_reader(hint, None).await,
        Err(MediaError::Closed)
    );
}

#[path = "media/channel.rs"]
mod channel;
