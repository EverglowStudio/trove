//! Rust admission and byte-range contracts. The Catalyst tests decode real pixels.
#![cfg(unix)]

use std::io::Write;
use trove_ffi::*;

async fn open_preview(
    header: &[u8],
) -> (tempfile::NamedTempFile, std::sync::Arc<TroveImageSession>) {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(header).unwrap();
    file.as_file().set_len(9 * 1024 * 1024).unwrap();
    let media = TroveMediaSession::open_file(file.path().to_str().unwrap().into())
        .await
        .unwrap();
    let image = TroveImageSession::open(media).unwrap();
    let state = image.probe().await.unwrap();
    assert_eq!(state.phase, ImagePhase::DerivativeRequired);
    image
        .set_view(ImageViewport {
            width: 320,
            height: 320,
            zoom: 1.,
            center_x: 0.5,
            center_y: 0.5,
        })
        .unwrap();
    (file, image)
}

fn metadata(frame_count: u32) -> ImageMetadata {
    ImageMetadata {
        width: 800,
        height: 600,
        frame_count,
        loop_count: None,
    }
}

const GIF: &[u8] = b"GIF89a\x20\x03\x58\x02\0\0\0";
const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\x03\x20\0\0\x02\x58\x08\x06\0\0\0";

#[tokio::test]
async fn animated_preview_accepts_only_gif_and_only_within_the_frame_limit() {
    let mut bmp = [0; 54];
    bmp[..2].copy_from_slice(b"BM");
    bmp[10] = 54;
    bmp[14] = 40;
    bmp[18..22].copy_from_slice(&800i32.to_le_bytes());
    bmp[22..26].copy_from_slice(&(-600i32).to_le_bytes());
    bmp[26] = 1;
    bmp[28] = 24;
    for header in [GIF, PNG, &bmp] {
        let (_file, image) = open_preview(header).await;
        for count in [0, 1, 61, 10_000, 10_001, u32::MAX] {
            let request = image.preview_request(metadata(count));
            if count == 1 || (header == GIF && (2..=10_000).contains(&count)) {
                let request = request.unwrap();
                assert_eq!(request.frame_index, 0);
                assert_eq!((request.output_width, request.output_height), (320, 240));
            } else {
                assert!(matches!(request, Err(MediaError::Integrity)));
            }
        }
        let mut changed = metadata(1);
        changed.width += 1;
        assert!(matches!(
            image.preview_request(changed),
            Err(MediaError::Integrity)
        ));
        image.close().await.unwrap();
    }
}

#[cfg(feature = "apple-bindings")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_input_refuses_access_after_retirement_even_at_eof() {
    let (_file, image) = open_preview(GIF).await;
    let ranges = image.input_reader().unwrap();
    assert!(ranges.requires_direct_provider());
    let data = ranges.read(0, u64::MAX).unwrap();
    assert_eq!(&data[..GIF.len()], GIF);
    assert_eq!(data.len(), 3 * weft_media::READ_BLOCK_BYTES);
    assert_eq!(
        ranges
            .read(weft_media::READ_BLOCK_BYTES as u64 - 1, 40)
            .unwrap(),
        [0]
    );
    image.begin_close();
    for offset in [0, 9 * 1024 * 1024] {
        assert!(matches!(
            ranges.read(offset, 1),
            Err(MediaError::Stale | MediaError::Cancelled | MediaError::Closed)
        ));
    }
    drop(ranges);
    image.close().await.unwrap();
}

#[cfg(feature = "apple-bindings")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn whole_input_reader_returns_ordered_windows_and_releases_every_read() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    let block = weft_media::READ_BLOCK_BYTES;
    let mut bytes = vec![0; 3 * block + 119];
    for (i, chunk) in bytes.chunks_mut(block).enumerate() {
        chunk.fill(10 + i as u8);
    }
    bytes[..PNG.len()].copy_from_slice(PNG);
    file.write_all(&bytes).unwrap();
    let media = TroveMediaSession::open_file(file.path().to_str().unwrap().into())
        .await
        .unwrap();
    let image = TroveImageSession::open(media.clone()).unwrap();
    assert!(image.input_reader().is_err());
    let state = image.probe().await.unwrap();
    assert_eq!(state.phase, ImagePhase::AwaitingMetadata);
    let reader = image.input_reader().unwrap();
    assert!(!reader.requires_direct_provider());
    let lease = image.reserve_input().unwrap().unwrap();
    let first = reader.read_window(0, u64::MAX).await.unwrap();
    let tail = reader
        .read_window(first.len() as u64, u64::MAX)
        .await
        .unwrap();
    assert_eq!(first.len(), 2 * block);
    assert_eq!(first, bytes[..2 * block]);
    assert_eq!(tail, bytes[2 * block..]);
    lease.finish().unwrap();
    assert_eq!(media.snapshot().budget.in_flight, 0);
    drop((first, tail, reader, lease));
    image.close().await.unwrap();
    let budget = media.snapshot().budget;
    assert_eq!(
        (budget.compressed_bytes, budget.resources, budget.in_flight),
        (0, 0, 0)
    );
}

#[cfg(feature = "apple-bindings")]
mod parallel_failure {
    use super::*;
    use rust_runtime::BoxFuture;
    use std::{sync::Arc, time::Duration};
    use tokio::sync::Notify;

    const BLOCK: u64 = weft_media::READ_BLOCK_BYTES as u64;

    struct FailingSource {
        sibling: MediaError,
        later: MediaError,
        started: Notify,
        ready: Notify,
        release: Notify,
        cancelled: Notify,
        drain: Notify,
    }

    impl MediaByteSource for FailingSource {
        fn descriptor(&self) -> SourceDescriptor {
            SourceDescriptor {
                identity: SourceIdentity::Versioned {
                    source_id: "parallel-image".into(),
                    version: "1".into(),
                },
                size: 3 * BLOCK,
                representation: Representation::Original,
                channel: ReadChannel::Pinned,
            }
        }

        fn read_at(
            &self,
            offset: u64,
            length: u32,
            cancellation: Arc<MediaReadCancellation>,
        ) -> BoxFuture<'_, Result<SourceRead, MediaError>> {
            Box::pin(async move {
                if offset < BLOCK {
                    let mut bytes = vec![0; length as usize];
                    for (dst, src) in bytes.iter_mut().zip(PNG.iter().skip(offset as usize)) {
                        *dst = *src;
                    }
                    return Ok(SourceRead::Data {
                        source: self.descriptor(),
                        bytes,
                    });
                }
                if offset == BLOCK {
                    self.started.notify_one();
                    cancellation.cancelled().await;
                    self.cancelled.notify_one();
                    self.drain.notified().await;
                    return Err(self.sibling.clone());
                }
                assert_eq!(offset, 2 * BLOCK);
                self.started.notified().await;
                self.ready.notify_one();
                self.release.notified().await;
                Err(self.later.clone())
            })
        }

        fn renew(
            &self,
            _: Arc<MediaReadCancellation>,
        ) -> BoxFuture<'_, Result<SourceDescriptor, MediaError>> {
            Box::pin(async { Err(MediaError::Unsupported) })
        }

        fn close(&self) -> BoxFuture<'_, Result<(), MediaError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn later_block_io_survives_sibling_cancellation_and_drain() {
        check_window(MediaError::Cancelled, MediaError::Io, false).await;
        check_window(MediaError::Stale, MediaError::SourceChanged, false).await;
    }

    #[tokio::test]
    async fn revocation_close_preserves_io_but_active_cancellation_stays_cancelled() {
        check_window(MediaError::Closed, MediaError::Io, true).await;
        check_window(MediaError::Cancelled, MediaError::Cancelled, true).await;
    }

    async fn check_window(sibling: MediaError, later: MediaError, close_first: bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            let source = Arc::new(FailingSource {
                sibling,
                later: later.clone(),
                started: Notify::new(),
                ready: Notify::new(),
                release: Notify::new(),
                cancelled: Notify::new(),
                drain: Notify::new(),
            });
            let media = TroveMediaSession::open_source(source.clone()).unwrap();
            let image = TroveImageSession::open(media.clone()).unwrap();
            image.probe().await.unwrap();
            let reader = image.input_reader().unwrap();
            let result = {
                let window = reader.read_window(BLOCK, 2 * BLOCK);
                tokio::pin!(window);
                tokio::select! {
                    _ = source.ready.notified() => {}
                    _ = &mut window => panic!("window returned before both reads started"),
                }
                if close_first {
                    media.command(MediaCommand::Close).unwrap();
                }
                source.release.notify_one();
                tokio::select! {
                    _ = source.cancelled.notified() => {}
                    _ = &mut window => panic!("window returned before sibling drained"),
                }
                assert!(futures::poll!(&mut window).is_pending());
                source.drain.notify_one();
                window.await
            };
            assert_eq!(media.snapshot().budget.in_flight, 0);
            drop(reader);
            let close = image.close().await;
            if later == MediaError::Cancelled {
                assert_eq!(close, Ok(()));
            } else {
                assert_eq!(close, Err(later.clone()));
            }
            let budget = media.snapshot().budget;
            assert_eq!(
                (budget.compressed_bytes, budget.resources, budget.in_flight),
                (0, 0, 0)
            );
            assert_eq!(result, Err(later));
        })
        .await
        .expect("parallel reads and close must drain");
    }
}
