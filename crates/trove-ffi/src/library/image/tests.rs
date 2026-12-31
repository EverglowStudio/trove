#![cfg(all(unix, not(target_os = "ios")))]

use super::*;
use crate::library::runtime::Prefetch;
use crate::{
    LibraryCloseReport, LibraryLocation, TroveImageSession, TroveLibrary, TroveLibraryMedia,
};
use futures::{StreamExt, poll};
use std::{path::PathBuf, time::Duration};
use trove_core::library::preview::{PreviewOperation, PreviewRequest, ThumbnailRequest};
use trove_core::library::{ItemContentKind, ItemMutation, ItemRef, Library};
use trove_host::{Config, TroveHost};
use weft_media::{ResourceKind, WorkPriority};

const WAIT: Duration = Duration::from_secs(30);

struct Fixture {
    _temporary: tempfile::TempDir,
    host: Arc<TroveHost>,
    client: Client,
    library: Library,
    product: Arc<TroveLibrary>,
    item: String,
    file: ItemFile,
}

impl Fixture {
    async fn open(input: Option<PathBuf>) -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let host = TroveHost::initialize(Config {
            files: weft_file_host::Config {
                data_root: temporary.path().join("host"),
                log_filter: "warn".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: WAIT,
                    max_staging_bytes: 256 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        let client = Client::direct(host.files().owner());
        let library = Library::new(client.clone(), "m13-library-roi");
        let input = input.unwrap_or_else(|| {
            let path = temporary.path().join("original.bin");
            std::fs::write(&path, b"M13 captured Original and owned selection").unwrap();
            path
        });
        let manifest = host.files().files().import_file(input).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "image/tiff".into(),
        };
        let result = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "original".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "Original".into(),
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap();
        let item = result.created_items["original"].clone();
        host.files()
            .owner()
            .item_mark_local_ready(library.space(), item.clone())
            .await
            .unwrap();
        let product = TroveLibrary::from_host(
            host.clone(),
            "m13-library-roi".into(),
            LibraryLocation::Local,
        )
        .await
        .unwrap();
        Self {
            _temporary: temporary,
            host,
            client,
            library,
            product,
            item,
            file,
        }
    }

    fn target(&self) -> crate::LibraryMediaOpenTarget {
        crate::LibraryMediaOpenTarget {
            item_id: self.item.clone(),
            entry_id: String::new(),
            display_name: "cover".into(),
            expected_hash: self.file.hash.clone(),
            expected_size: self.file.size,
            media_type: self.file.media_type.clone(),
        }
    }

    async fn original(&self) -> Arc<TroveLibraryMedia> {
        tokio::time::timeout(WAIT, async {
            let mut states = self.product.states();
            while let Some(view) = states.next().await {
                let view = view.unwrap();
                assert!(!view.closed);
                if !view.loading && view.entries.iter().any(|entry| entry.item_id == self.item) {
                    return self
                        .product
                        .open_item(self.item.clone(), self.file.hash.clone(), self.file.size)
                        .await
                        .unwrap();
                }
            }
            panic!("Library ended before the source row");
        })
        .await
        .unwrap()
    }

    async fn close(self) -> LibraryCloseReport {
        let report = tokio::time::timeout(WAIT, self.product.close())
            .await
            .unwrap();
        assert!(report.media_drained && report.cache_closed && report.client_local_drained);
        assert!(self.client.close().await);
        self.host.close().await.unwrap();
        report
    }
}

fn view(center_x: f64) -> ImageViewport {
    ImageViewport {
        width: 1000,
        height: 1000,
        zoom: 4.0,
        center_x,
        center_y: 0.5,
    }
}

fn metadata() -> ImageSourceMetadata {
    ImageSourceMetadata {
        stored_width: 6000,
        stored_height: 4000,
        exif_orientation: 6,
        oriented_width: 4000,
        oriented_height: 6000,
    }
}

#[tokio::test]
async fn cover_yields_one_completed_neighbor_after_second_pane_opens() {
    let fixture = Fixture::open(None).await;
    tokio::time::timeout(
        WAIT,
        crate::ui::adjacent::tests::cover_pressure(&fixture.product, fixture.target()),
    )
    .await
    .unwrap();
    assert_eq!(fixture.close().await.first_error, None);
}

#[tokio::test]
async fn cover_admission_waits_for_release_preserves_foreground_and_stops_on_close() {
    let fixture = Fixture::open(None).await;
    let library = fixture.product.clone();
    let target = fixture.target();

    let mut covers = Vec::new();
    for _ in 1..crate::library::LIBRARY_MAX_MEDIA {
        covers.push(library.open_thumbnail_target(target.clone()).await.unwrap());
    }
    let mut waiting = Box::pin(library.open_thumbnail_target(target.clone()));
    assert!(poll!(&mut waiting).is_pending());
    let main = tokio::time::timeout(WAIT, library.open_media_target(target.clone()))
        .await
        .unwrap()
        .unwrap();
    covers.pop().unwrap().close().await.unwrap();
    assert!(poll!(&mut waiting).is_pending());
    main.close().await.unwrap();
    covers.push(tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap());

    let mut abandoned = Box::pin(library.open_thumbnail_target(target.clone()));
    assert!(poll!(&mut abandoned).is_pending());
    drop(abandoned);
    let mut waiting = Box::pin(library.open_thumbnail_target(target));
    assert!(poll!(&mut waiting).is_pending());
    let (report, stopped) =
        tokio::time::timeout(WAIT, async { tokio::join!(fixture.close(), waiting) })
            .await
            .unwrap();
    assert!(matches!(stopped, Err(LibraryError::Closed)));
    assert!(report.media_drained);
}

#[tokio::test]
async fn capture_requires_live_same_original_but_survives_its_close() {
    let fixture = Fixture::open(None).await;
    let foreign = Fixture::open(None).await; // An independent cache writer, not a second Library on one Host.
    let original = fixture.original().await;
    assert_eq!(
        foreign.product.select_image(original.clone()).err(),
        Some(LibraryError::InvalidInput)
    );
    let image = fixture.product.select_image(original.clone()).unwrap();
    assert_eq!(
        fixture.product.select_image(original.clone()).err(),
        Some(LibraryError::Busy)
    );
    let state = image.set_view(view(0.5)).unwrap();
    assert_eq!(state.view_epoch, 1);
    assert!(state.original_metadata.is_none());
    original.close().await.unwrap();
    assert_eq!(
        fixture.product.select_image(original).err(),
        Some(LibraryError::Closed)
    );
    assert_eq!(
        control::source(
            &image.inner,
            &fixture.client,
            fixture.product.inner.backing()
        )
        .await,
        Ok(())
    );
    assert_eq!(image.detail(1).await.err(), Some(LibraryError::NotReady));
    assert_eq!(
        image.prepare_preview().await.err(),
        Some(LibraryError::Unsupported)
    );
    let report = image.owned_cancel_and_wait().await;
    assert_eq!(report.first_error, Some(LibraryError::Unsupported));
    assert!(report.operation_settled && report.media_drained && report.cleanup_errors.is_empty());
    assert_eq!(image.owned_cancel_and_wait().await, report);
    assert_eq!(image.set_view(view(0.4)).err(), Some(LibraryError::Closed));
    assert_eq!(
        fixture.close().await.first_error,
        Some(LibraryError::Unsupported)
    );
    assert_eq!(foreign.close().await.first_error, None);
}

#[tokio::test]
async fn viewport_is_synchronous_and_close_releases_the_queued_preview() {
    let fixture = Fixture::open(None).await;
    let original = fixture.original().await;
    let image = fixture.product.select_image(original).unwrap();
    let first = image.set_view(view(0.25)).unwrap();
    let pending = image.inner.request(DemandKind::Preview).unwrap();
    assert_eq!(
        image.inner.request(DemandKind::Preview).err(),
        Some(LibraryError::Busy)
    );
    let latest = image.set_view(view(0.75)).unwrap();
    assert_eq!(latest.view_epoch, first.view_epoch + 1);
    assert_eq!(
        image.set_view(view(0.75)).unwrap().view_epoch,
        latest.view_epoch
    );
    let mut invalid = view(0.5);
    invalid.width = 4097;
    assert_eq!(
        image.set_view(invalid).err(),
        Some(LibraryError::InvalidInput)
    );
    // Whole-image work survives viewport changes. Close before the owner
    // gets its first poll so this exercises the queued receiver.
    image.begin_close();
    assert_eq!(pending.await.unwrap().err(), Some(LibraryError::Closed));
    let report = image.owned_cancel_and_wait().await;
    assert!(report.operation_settled && report.media_drained);
    assert_eq!(fixture.close().await.first_error, None);
}

#[tokio::test]
async fn only_latest_watch_validation_clears_pending_and_navigation_is_separate() {
    let fixture = Fixture::open(None).await;
    let image = fixture
        .product
        .select_image(fixture.original().await)
        .unwrap();
    let captured = image.snapshot().selected_page_revision;
    image.inner.source_changed();
    let old = image.inner.lock().preview().validation_generation;
    image.inner.source_changed();
    let latest = image.inner.lock().preview().validation_generation;
    control::validated(&image.inner, old, Ok(()));
    assert!(image.snapshot().source_validation_pending);
    assert_eq!(
        image.inner.request(DemandKind::Preview).err(),
        Some(LibraryError::NotReady)
    );
    control::validated(&image.inner, latest, Ok(()));
    assert!(!image.snapshot().source_validation_pending);
    // An unrelated publication shares the item-space watch; it is not navigation.
    fixture
        .library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::Create {
                temp_id: "output".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "Published output".into(),
                properties: Default::default(),
                file: Some(fixture.file.clone()),
            }],
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        let mut states = fixture.product.states();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            if state.revision > captured && !state.loading {
                break;
            }
        }
        let mut states = image.states();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert!(!matches!(
                state.phase,
                LibraryImagePhase::Closed | LibraryImagePhase::Closing | LibraryImagePhase::Failed
            ));
            if !state.source_validation_pending {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(image.snapshot().selected_page_revision, captured);
    assert_eq!(
        control::source(
            &image.inner,
            &fixture.client,
            fixture.product.inner.backing()
        )
        .await,
        Ok(())
    );
    fixture.product.refresh().await.unwrap();
    assert_eq!(
        image.set_view(view(0.5)).err(),
        Some(LibraryError::Cancelled)
    );
    let report = image.owned_cancel_and_wait().await;
    assert_eq!(report.first_error, None);
    assert_eq!(fixture.close().await.first_error, None);
}

#[tokio::test]
async fn mime_only_source_change_invalidates_the_captured_selection() {
    let fixture = Fixture::open(None).await;
    let image = fixture
        .product
        .select_image(fixture.original().await)
        .unwrap();
    let mut changed = fixture.file.clone();
    changed.media_type = "image/png".into();
    fixture
        .library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(fixture.item.clone()),
                file: changed,
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        control::source(
            &image.inner,
            &fixture.client,
            fixture.product.inner.backing()
        )
        .await,
        Err(LibraryError::VersionChanged)
    );
    tokio::time::timeout(WAIT, async {
        let mut states = image.states();
        while let Some(state) = states.next().await {
            if state.unwrap().phase == LibraryImagePhase::Closed {
                break;
            }
        }
    })
    .await
    .unwrap();
    let report = image.owned_cancel_and_wait().await;
    assert_eq!(report.first_error, Some(LibraryError::VersionChanged));
    assert!(report.operation_settled && report.media_drained);
    assert_eq!(
        fixture.close().await.first_error,
        Some(LibraryError::VersionChanged)
    );
}

#[tokio::test]
async fn pending_reservations_and_actual_draining_share_five_media_slots() {
    let fixture = Fixture::open(None).await;
    let original = fixture.original().await;
    let mut reservations = Vec::new();
    for _ in 0..4 {
        reservations.push(fixture.product.inner.shared.reserve().unwrap());
    }
    assert_eq!(
        fixture.product.inner.shared.reserve().err(),
        Some(LibraryError::Busy)
    );
    let session = &original.inner.session.inner;
    let lease = session
        .reserve_resource(
            session.snapshot().generation,
            ResourceKind::Decoded,
            4,
            WorkPriority::Visible,
        )
        .unwrap();
    original.begin_close();
    assert!(session.snapshot().close_result.is_none());
    assert_eq!(
        fixture.product.inner.shared.reserve().err(),
        Some(LibraryError::Busy)
    );
    drop(lease);
    tokio::time::timeout(WAIT, original.close())
        .await
        .unwrap()
        .unwrap();
    let fifth = fixture.product.inner.shared.reserve().unwrap();
    assert_eq!(
        fixture.product.inner.shared.reserve().err(),
        Some(LibraryError::Busy)
    );
    drop(fifth);
    drop(reservations);
    assert_eq!(fixture.close().await.first_error, None);
}

#[test]
fn oriented_region_placement_and_output_pixels_have_distinct_units() {
    for orientation in 5..=8 {
        let metadata = ImageSourceMetadata {
            exif_orientation: orientation,
            ..metadata()
        };
        let geometry = output::geometry(metadata, view(0.5)).unwrap();
        assert_eq!(
            (
                geometry.region.x,
                geometry.region.y,
                geometry.region.width,
                geometry.region.height
            ),
            (1250, 2250, 1500, 1500)
        );
        assert_eq!(output::requested_edge(&geometry), 1000);
        let file = super::super::LibraryFile {
            hash: "a".repeat(64),
            size: 1,
            media_type: "image/png".into(),
        };
        let mut info = LibraryImageOutputInfo {
            kind: LibraryImageOutputKind::Detail,
            selection_id: 1,
            selected_page_revision: 1,
            original: file.clone(),
            output: file,
            source_region: geometry.region.into(),
            output_pixels: ImagePixelSize {
                width: 1000,
                height: 1000,
            },
            detail_epoch: Some(42),
        };
        let tile = output::placement(&info, metadata, view(0.5), 42).unwrap();
        assert_eq!(
            (tile.x, tile.y, tile.width, tile.height),
            (0.0, 0.0, 1000.0, 1000.0)
        );
        assert!(!tile.resolution_limited);
        info.output_pixels.width = 999;
        assert!(
            output::placement(&info, metadata, view(0.5), 42)
                .unwrap()
                .resolution_limited
        );
        info.kind = LibraryImageOutputKind::Preview;
        info.detail_epoch = None;
        info.source_region = crate::ImageRegion {
            x: 0,
            y: 0,
            width: 4000,
            height: 6000,
        };
        let preview = output::placement(&info, metadata, view(0.5), 43).unwrap();
        assert!(preview.x < 0.0 && preview.y < 0.0);
        assert_eq!((preview.clip_width, preview.clip_height), (1000, 1000));
        assert!(preview.resolution_limited);
    }
}

#[tokio::test]
async fn stale_business_error_does_not_replace_view_error_and_cleanup_group_is_sticky() {
    use super::super::preview::remote::Failure;
    let fixture = Fixture::open(None).await;
    let image = fixture
        .product
        .select_image(fixture.original().await)
        .unwrap();
    image.set_view(view(0.25)).unwrap();
    let latest = image.set_view(view(0.75)).unwrap().view_epoch;
    let stale = (
        0,
        Decode {
            selection_id: image.snapshot().selection_id,
            selected_page_revision: image.snapshot().selected_page_revision,
            kind: DemandKind::Detail(latest - 1),
        },
    );
    control::remember(&image.inner, stale, Failure::new(LibraryError::Derivation));
    assert_eq!(image.snapshot().view_epoch, latest);
    assert_eq!(image.snapshot().error, None);
    let operation = PreviewOperation {
        producer_node_id: "owned-peer".into(),
        operation_id: uuid::Uuid::now_v7().to_string(),
        request: PreviewRequest::Thumbnail(ThumbnailRequest {
            workspace_id: "m13-library-roi".into(),
            source_item_id: fixture.item.clone(),
            expected: fixture.file.clone(),
        }),
    };
    for _ in 0..2 {
        control::remember(
            &image.inner,
            stale,
            Failure {
                primary: LibraryError::Cancelled,
                cleanup: vec![LibraryError::Storage, LibraryError::Unavailable],
                operation: Some(Box::new(operation.clone())),
                settled: false,
                remember: true,
            },
        );
    }
    let report = image.owned_cancel_and_wait().await;
    assert_eq!(report.first_error, Some(LibraryError::Derivation));
    assert_eq!(
        report.cleanup_errors,
        [
            LibraryError::Cancelled,
            LibraryError::Storage,
            LibraryError::Unavailable
        ]
    );
    assert!(!report.operation_settled);
    assert!(report.media_drained);
    assert_eq!(image.owned_cancel_and_wait().await, report);
    let next_original = fixture.original().await;
    assert_eq!(
        fixture.product.select_image(next_original).err(),
        Some(LibraryError::Busy)
    );
    let parent = fixture.close().await;
    assert_eq!(parent.first_error, report.first_error);
    assert_eq!(parent.cleanup_errors, report.cleanup_errors);
}

async fn idle(image: &TroveLibraryImage) {
    tokio::time::timeout(WAIT, async {
        let mut states = image.states();
        while let Some(state) = states.next().await {
            let state = state.unwrap();
            assert_ne!(state.phase, LibraryImagePhase::Failed);
            if state.phase == LibraryImagePhase::PreviewReady && !state.source_validation_pending {
                return;
            }
        }
        panic!("selection closed before idle");
    })
    .await
    .unwrap();
}

async fn current_placement(
    image: &TroveLibraryImage,
    output: &TroveLibraryImageOutput,
    epoch: u64,
) {
    tokio::time::timeout(WAIT, async {
        let mut states = image.states();
        loop {
            match output.ensure_current(epoch) {
                Ok(_) => return,
                Err(LibraryError::NotReady) => {
                    states.next().await.unwrap().unwrap();
                }
                Err(error) => panic!("unexpected placement rejection: {error:?}"),
            }
        }
    })
    .await
    .unwrap();
}

async fn verify_png(
    fixture: &Fixture,
    output: &TroveLibraryImageOutput,
) -> weft_media_derive::ReadyDerivation {
    use sha2::{Digest, Sha256};
    let info = output.info();
    let media = output.media();
    let mut bytes = vec![0; info.output.size as usize];
    for offset in (0..info.output.size).step_by(weft_media::READ_BLOCK_BYTES) {
        let length = (info.output.size - offset).min(weft_media::READ_BLOCK_BYTES as u64) as u32;
        let read = media
            .read_at(
                media.snapshot().generation,
                offset,
                length,
                crate::WorkPriority::Visible,
            )
            .unwrap();
        let start = offset as usize;
        read.wait()
            .await
            .unwrap()
            .copy_into(&mut bytes[start..start + length as usize])
            .unwrap();
    }
    let ready = output.inner.media.derivation.clone().unwrap();
    let path = fixture
        .host
        .files()
        .files()
        .ready_path(&ready.file.hash)
        .await
        .unwrap();
    assert_eq!(
        Sha256::digest(&bytes),
        Sha256::digest(std::fs::read(path).unwrap())
    );
    assert_eq!(&bytes[..8], b"\x89PNG\r\n\x1a\n");
    assert_eq!(
        ready.image_facts.as_ref().unwrap().output.width,
        info.output_pixels.width
    );
    assert_eq!(
        ready.image_facts.as_ref().unwrap().output.height,
        info.output_pixels.height
    );
    let probe = TroveImageSession::open(media).unwrap();
    let state = probe.probe().await.unwrap();
    let header = state.header.unwrap();
    assert_eq!(header.format, crate::ImageFormat::Png);
    assert_eq!(
        (header.stored_width, header.stored_height),
        (info.output_pixels.width, info.output_pixels.height)
    );
    probe.close().await.unwrap(); // All byte/hash/header checks precede the shared media close.
    output.close().await.unwrap();
    ready
}

#[tokio::test]
#[ignore = "central queue only: actual Library derivation input and trusted media derivation executable/vips/vipsheader"]
async fn actual_thumbnail_two_regions_reuse_source_watch_and_owned_close() {
    fn path(name: &str) -> PathBuf {
        std::env::var_os(name)
            .map(PathBuf::from)
            .unwrap_or_else(|| panic!("required {name}"))
    }
    let fixture = Fixture::open(Some(path("WEFT_M13_IMAGE"))).await;
    fixture
        .host
        .enable_image_preview(trove_host::image_preview::TrustedImageTools {
            worker_executable: path("WEFT_M13_DERIVE_EXECUTABLE"),
            vips: path("WEFT_M13_VIPS"),
            vipsheader: path("WEFT_M13_VIPSHEADER"),
        })
        .await
        .unwrap();
    let original = fixture.original().await;
    let image = fixture.product.select_image(original.clone()).unwrap();
    let selected_revision = image.snapshot().selected_page_revision;
    let epoch = image.set_view(view(0.25)).unwrap().view_epoch;
    let lease = original
        .inner
        .session
        .inner
        .reserve_resource(
            original.inner.session.inner.snapshot().generation,
            ResourceKind::Decoded,
            4,
            WorkPriority::Visible,
        )
        .unwrap();
    let task_image = image.clone();
    let mut pending = Box::pin(tokio::spawn(
        async move { task_image.prepare_preview().await },
    ));
    tokio::time::timeout(Duration::from_secs(240), async {
        let mut states = original.media().states();
        while let Some(state) = states.next().await {
            if state.unwrap().phase == crate::MediaPhase::Closing {
                return;
            }
        }
        panic!("Original did not request decoder drain");
    })
    .await
    .unwrap();
    assert!(poll!(&mut pending).is_pending());
    drop(lease);
    let preview = tokio::time::timeout(WAIT, pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(original.media().snapshot().phase, crate::MediaPhase::Closed);
    assert_eq!(preview.info().original.hash, fixture.file.hash);
    current_placement(&image, &preview, epoch).await;
    let whole = verify_png(&fixture, &preview).await;
    assert!(whole.image_facts.is_some());
    idle(&image).await;
    let mut first = None;
    for center in [0.25, 0.75, 0.25] {
        let epoch = image.set_view(view(center)).unwrap().view_epoch;
        let tile = tokio::time::timeout(Duration::from_secs(240), image.detail(epoch))
            .await
            .unwrap()
            .unwrap();
        let info = tile.info();
        assert_eq!(info.detail_epoch, Some(epoch));
        assert_eq!(info.selected_page_revision, selected_revision);
        assert_eq!(info.original.hash, fixture.file.hash);
        current_placement(&image, &tile, epoch).await;
        assert_eq!(
            tile.ensure_current(epoch.saturating_sub(1)).err(),
            Some(LibraryError::Cancelled)
        );
        let ready = verify_png(&fixture, &tile).await;
        assert!(matches!(
            ready.request.operation,
            weft_media_derive::Operation::Tile { .. }
        ));
        if let Some((key, x)) = &first {
            if center == 0.25 {
                assert_eq!(&ready.job.request.key, key);
                assert!(ready.reused && ready.report.is_none() && ready.image_facts.is_some());
            } else {
                assert_ne!(info.source_region.x, *x);
            }
        } else {
            first = Some((ready.job.request.key.clone(), info.source_region.x));
        }
        idle(&image).await;
    }
    assert_eq!(
        control::source(
            &image.inner,
            &fixture.client,
            fixture.product.inner.backing()
        )
        .await,
        Ok(())
    );
    assert_eq!(image.snapshot().selected_page_revision, selected_revision);
    let report = tokio::time::timeout(WAIT, image.owned_cancel_and_wait())
        .await
        .unwrap();
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty() && report.operation_settled && report.media_drained);
    assert_eq!(fixture.close().await.first_error, None);
}

#[tokio::test]
async fn selection_prune_consumes_the_original_report_once_and_parent_slot_skips_it() {
    use crate::library::runtime::close_tests::{Fixture as CloseFixture, cleanup, report};
    let fixture = CloseFixture::open(Some(1)).await;
    let info = &fixture.media.info;
    let (selection, _complete) = Selection::new(
        ImageSelectionKey {
            selection_id: 1,
            selected_page_revision: 1,
            navigation_epoch: 0,
            target_validated: false,
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "close".into(),
            },
            item_id: info.item_id.clone(),
            entry_id: None,
            display_name: info.display_name.clone(),
            expected: ItemFile {
                hash: info.file.hash.clone(),
                size: info.file.size,
                media_type: info.file.media_type.clone(),
            },
        },
        Arc::downgrade(&fixture.shared),
        fixture.media.clone(),
    );
    let closed = fixture.close(report()).await;
    selection.prune();
    selection.prune();
    selection.drain().await;
    let report = selection.lock().report.clone();
    assert_eq!(report.first_error, Some(LibraryError::Integrity));
    assert_eq!(report.cleanup_errors, cleanup());
    assert!(report.media_drained && report.operation_settled);
    // Only Selection's owned completion delivers this report to the parent.
    fixture.shared.image_finished(&report);
    fixture
        .shared
        .media_failure(&fixture.media, Ok(closed.clone()));
    fixture.shared.lock().prune();
    selection.prune();
    assert_eq!(selection.lock().report, report);
    // Image media_drained is a completion fact, independent of its error group.
    fixture.assert_parent_errors(LibraryError::Integrity, &cleanup(), false);
    let parent = fixture.shared.lock();
    assert!(parent.media.is_empty());
    drop(parent);
    assert_eq!(
        fixture.media.session.inner.snapshot().close_result,
        Some(closed)
    );
}

#[tokio::test]
async fn abandoned_adjacent_authorization_releases_foreground_and_failed_fill_drains_cleanly() {
    gated_authorization(Gate::DropAdjacent).await;
}

#[tokio::test]
async fn abandoned_cover_authorization_releases_foreground() {
    gated_authorization(Gate::DropCover).await;
}

#[tokio::test]
async fn closing_library_interrupts_pending_cover_authorization() {
    gated_authorization(Gate::CloseLibrary).await;
}

enum Gate {
    DropAdjacent,
    DropCover,
    CloseLibrary,
}

async fn gated_authorization(gate: Gate) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use weft_core::{CancellationToken, ConnectError, file_http::FileHttp, rpc, server};

    let fixture = Fixture::open(None).await;
    let owner = fixture.host.files().owner().clone();
    let sock = fixture._temporary.path().join("adj.sock");
    let cache = fixture._temporary.path().join("adj-cache");
    std::fs::create_dir_all(&cache).unwrap();
    let listener = tokio::net::UnixListener::bind(&sock).unwrap();
    let stop = CancellationToken::new();
    let entered = CancellationToken::new();
    let release = CancellationToken::new();
    let fail_read = Arc::new(AtomicBool::new(false));
    let access = server::UnixFileAccess::scoped(
        FileHttp::new(owner.files().unwrap().store()),
        Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            let fail_read = fail_read.clone();
            let first = AtomicBool::new(true);
            move |_, _| {
                let hold = first.swap(false, Ordering::SeqCst);
                let entered = entered.clone();
                let release = release.clone();
                let fail_read = fail_read.clone();
                Box::pin(async move {
                    if hold {
                        entered.cancel();
                        release.cancelled().await;
                    }
                    if fail_read.load(Ordering::SeqCst) {
                        return Err(ConnectError::unavailable("test source offline"));
                    }
                    Ok(None)
                })
            }
        }),
    );
    let service = rpc::configured_service(rpc::router(rpc::Handler::local_owner(owner)));
    let server = tokio::spawn(server::serve_unix_service_with_files(
        listener,
        service,
        Some(access),
        stop.clone(),
    ));
    let library = TroveLibrary::connect_daemon(
        sock.to_str().unwrap().into(),
        None,
        fixture.library.space().workspace_id,
        Some("d".repeat(64)),
        cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let target = fixture.target();

    // UniFFI cancels the CallContext while the manifest check is still gated.
    let context = rust_runtime::CallContext::default();
    let mut abandoned = Box::pin(context.run(async {
        match gate {
            Gate::DropAdjacent => {
                library
                    .open_adjacent(target.clone(), watch::channel(Prefetch::Pending).0)
                    .await
            }
            Gate::DropCover | Gate::CloseLibrary => {
                library.open_thumbnail_target(target.clone()).await
            }
        }
    }));
    tokio::select! {
        _ = &mut abandoned => panic!("speculative open settled before the gate"),
        _ = tokio::time::timeout(WAIT, entered.cancelled()) => assert!(entered.is_cancelled()),
    }
    if matches!(gate, Gate::CloseLibrary) {
        let (report, opened) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(library.close(), abandoned)
        })
        .await
        .expect("close blocked on cover authorization");
        assert!(matches!(
            opened,
            Ok(Err(LibraryError::Closed | LibraryError::Cancelled))
        ));
        assert!(report.media_drained && report.cache_closed && report.client_local_drained);
        assert_eq!(report.first_error, None);
        release.cancel();
        stop.cancel();
        server.await.unwrap().unwrap();
        fixture.close().await;
        return;
    }
    if matches!(gate, Gate::DropCover) {
        context.cancel();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), abandoned)
                .await
                .unwrap()
                .is_err()
        );
    } else {
        drop(abandoned);
    }
    let visible = tokio::time::timeout(
        Duration::from_secs(5),
        library.open_media_target(target.clone()),
    )
    .await
    .expect("foreground blocked on abandoned authorization")
    .unwrap();
    release.cancel();

    let adjacent = library
        .open_adjacent(target, watch::channel(Prefetch::Pending).0)
        .await
        .unwrap();
    fail_read.store(true, Ordering::SeqCst);
    let media = adjacent.media();
    let read = media
        .read_at(
            media.snapshot().generation,
            0,
            1,
            crate::WorkPriority::AdjacentPrefetch,
        )
        .unwrap();
    assert!(matches!(
        read.wait().await,
        Err(crate::MediaError::Cancelled)
    ));
    adjacent.close().await.unwrap();
    fail_read.store(false, Ordering::SeqCst);
    let media = visible.media();
    let data = media
        .read_at(
            media.snapshot().generation,
            0,
            1,
            crate::WorkPriority::Visible,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(data.length(), 1);
    drop(data);
    visible.close().await.unwrap();
    let report = tokio::time::timeout(WAIT, library.close()).await.unwrap();
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    stop.cancel();
    server.await.unwrap().unwrap();
    fixture.close().await;
}
