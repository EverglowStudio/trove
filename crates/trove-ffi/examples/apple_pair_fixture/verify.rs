//! Exercise the same existing-root native Pair path as the Swift contracts.
use super::{
    ORIGIN, PAIR, Result, WORKSPACE,
    seed::{COLORS, Items},
};
use futures::StreamExt;
use serde_json::json;
use std::{collections::HashSet, fs, path::Path, sync::Arc, time::Duration};
use trove_ffi::*;

async fn page(library: &TroveLibrary, parent: Option<String>) -> Result<LibraryView> {
    let mut states = library.states();
    while let Some(view) = states.next().await {
        let view = view?;
        if let Some(error) = view.error {
            return Err(error.into());
        }
        if !view.loading
            && view.parent_item_id == parent
            && !view.thumbnails.validation_pending
            && !view.thumbnails.closing
        {
            return Ok(view);
        }
    }
    Err("directory stream ended".into())
}

async fn read(media: Arc<TroveMediaSession>) -> Result<()> {
    let task = media.read_at(media.snapshot().generation, 0, 64, WorkPriority::Visible)?;
    let bytes = task.wait().await?;
    if bytes.length() != 64 {
        return Err("short range read".into());
    }
    Ok(())
}

// Sample the actual derived PNG at the same points as AppleImageEvidence.
// The synthetic source is fully opaque, so premultiplication leaves RGB unchanged.
async fn quadrants(media: Arc<TroveMediaSession>) -> Result<[[u8; 4]; 4]> {
    let state = media.snapshot();
    let size = state.source.size.try_into()?;
    let task = media.read_at(state.generation, 0, size, WorkPriority::Visible)?;
    let buffer = task.wait().await?;
    let mut bytes = vec![0; size as usize];
    buffer.copy_into(&mut bytes)?;
    let mut decoder = png::Decoder::new(std::io::Cursor::new(bytes)).read_info()?;
    let mut pixels = vec![
        0;
        decoder
            .output_buffer_size()
            .ok_or("invalid PNG dimensions")?
    ];
    let frame = decoder.next_frame(&mut pixels)?;
    if frame.bit_depth != png::BitDepth::Eight
        || !matches!(frame.color_type, png::ColorType::Rgba | png::ColorType::Rgb)
    {
        return Err("expected 8-bit RGB(A) preview".into());
    }
    let stride = frame.color_type.samples();
    let mut samples = [[255; 4]; 4];
    for (sample, (x, y)) in samples.iter_mut().zip([(1, 1), (3, 1), (1, 3), (3, 3)]) {
        let start = (frame.height * y / 4) as usize * frame.line_size
            + (frame.width * x / 4) as usize * stride;
        sample[..stride].copy_from_slice(&pixels[start..start + stride]);
    }
    if samples != COLORS {
        return Err("unexpected quadrant colors".into());
    }
    Ok(samples)
}

async fn roi(
    lib: &TroveLibrary,
    original: Arc<TroveLibraryMedia>,
) -> Result<(ImageSourceMetadata, [[u8; 4]; 4])> {
    let image = lib.select_image(original)?;
    let epoch = image
        .set_view(ImageViewport {
            width: 320,
            height: 240,
            zoom: 1.0,
            center_x: 0.5,
            center_y: 0.5,
        })?
        .view_epoch;
    let preview = image.prepare_preview().await?;
    let samples = quadrants(preview.media()).await?;
    let mut states = image.states();
    let metadata = loop {
        let state = states.next().await.ok_or("image stream ended")??;
        if let Some(error) = state.error {
            return Err(error.into());
        }
        if state.phase == LibraryImagePhase::PreviewReady && !state.source_validation_pending {
            break state.original_metadata.ok_or("missing original metadata")?;
        }
    };
    let detail = image.detail(epoch).await?;
    read(detail.media()).await?;
    detail.close().await?;
    preview.close().await?;
    let close = image.owned_cancel_and_wait().await;
    if !close.media_drained || close.first_error.is_some() || !close.cleanup_errors.is_empty() {
        return Err("ROI close failed".into());
    }
    Ok((metadata, samples))
}

async fn images(lib: &TroveLibrary, items: &Items, client: &Path, root: &Path) -> Result<()> {
    let folder = Some(items.folder.clone());
    lib.show_directory(folder.clone()).await?;
    let page = page(lib, folder).await?;
    let [entry] = page.entries.as_slice() else {
        return Err("expected a unique ROI source".into());
    };
    let file = entry.file.as_ref().ok_or("missing image")?;
    let original = lib
        .open_item(items.image.clone(), file.hash.clone(), file.size)
        .await?;
    let (metadata, samples) = roi(lib, original).await?;
    println!("ROI preview and detail read");
    fs::write(
        root.join("image.json"),
        serde_json::to_vec(&json!({
            "root":client,"workspaceId":WORKSPACE,"pairingId":PAIR,
            "mediaFolderId":items.folder,"imageItemId":items.image,
            "storedWidth":metadata.stored_width,"storedHeight":metadata.stored_height,
            "imageWidth":metadata.oriented_width,"imageHeight":metadata.oriented_height,
            "exifOrientation":metadata.exif_orientation,"previewQuadrantRgba":samples
        }))?,
    )?;
    Ok(())
}

async fn thumbnails(lib: &TroveLibrary, items: &Items, client: &Path, root: &Path) -> Result<()> {
    let folder = Some(items.aliases.clone());
    lib.show_directory(folder.clone()).await?;
    let page = page(lib, folder).await?;
    let ids = page
        .entries
        .iter()
        .filter(|e| e.item_id == items.image)
        .filter_map(|e| e.entry_id.as_ref())
        .collect::<Vec<_>>();
    if page.entries.len() != 4 || ids.iter().collect::<HashSet<_>>().len() != 4 {
        return Err("expected four image aliases".into());
    }
    let visible = lib.set_visible_thumbnails(page.revision, page.entries.clone())?;
    let mut views = lib.states();
    loop {
        let view = views.next().await.ok_or("thumbnail stream ended")??;
        let rows = &view.thumbnails.rows;
        if let Some(error) = rows.iter().find_map(|row| row.error) {
            return Err(error.into());
        }
        if rows.len() == 4
            && rows
                .iter()
                .all(|row| row.phase == LibraryThumbnailPhase::Ready)
        {
            break;
        }
    }
    let samples = quadrants(lib.thumbnail(visible, 0)?.media()).await?;
    for index in 1..4 {
        read(lib.thumbnail(visible, index)?.media()).await?;
    }
    // The Swift combined ROI contract currently calls openItem without an edge ID.
    let file = page.entries[0]
        .file
        .as_ref()
        .ok_or("missing thumbnail source")?;
    match lib
        .open_item(items.image.clone(), file.hash.clone(), file.size)
        .await
    {
        Ok(original) => original.close().await?,
        Err(LibraryError::InvalidInput) => println!(
            "combined thumbnail ROI: item-only open rejected for four aliases (InvalidInput)"
        ),
        Err(error) => return Err(error.into()),
    }
    // Verify the unambiguous row path separately while all four slots are occupied.
    let original = lib.open_entry(page.entries[0].clone()).await?;
    roi(lib, original).await?;
    println!("exact entry opened with four thumbnails; ROI preview and detail read");
    let close = lib.close_thumbnails().await;
    if !close.media_drained || close.first_error.is_some() || !close.cleanup_errors.is_empty() {
        return Err("thumbnail close failed".into());
    }
    println!("four thumbnail aliases read");
    fs::write(
        root.join("thumbnail.json"),
        serde_json::to_vec(&json!({
            "root":client,"workspaceId":WORKSPACE,"pairingId":PAIR,
            "mediaFolderId":items.aliases,"imageItemId":items.image,"thumbnailEntryIds":ids,
            "previewQuadrantRgba":samples
        }))?,
    )?;
    Ok(())
}

async fn remux(lib: &TroveLibrary, items: &Items, client: &Path, root: &Path) -> Result<()> {
    let page = page(lib, None).await?;
    let file = page
        .entries
        .iter()
        .find(|e| e.item_id == items.video)
        .and_then(|e| e.file.as_ref())
        .ok_or("missing root video")?;
    let original = lib
        .open_item(items.video.clone(), file.hash.clone(), file.size)
        .await?;
    read(original.media()).await?;
    let probe = lib.probe_video(original.clone()).await?;
    let streams = probe.streams();

    if streams.len() != 14
        || streams[0].kind != LibraryVideoStreamKind::Video
        || streams[1..]
            .iter()
            .any(|s| s.kind != LibraryVideoStreamKind::Audio)
    {
        return Err("unexpected tracks".into());
    }
    let output = lib
        .remote_remux(probe, vec![streams[0].index, streams[1].index])
        .await?;
    if output.info().file.hash == file.hash || output.info().file.media_type != "video/mp4" {
        return Err("expected new MP4".into());
    }
    read(output.media()).await?;
    output.close().await?;
    original.close().await?;
    println!("14 streams probed and two-track MP4 read");
    let streams = streams
        .iter()
        .map(|s| json!({"index":s.index,"kind":format!("{:?}",s.kind),"codec":s.codec}))
        .collect::<Vec<_>>();
    fs::write(
        root.join("remux.json"),
        serde_json::to_vec(&json!({
            "root":client,"workspaceId":WORKSPACE,"pairingId":PAIR,"itemId":items.video,
            "original":{"hash":file.hash,"size":file.size.to_string()},"streams":streams,"seekUs":"20000000"
        }))?,
    )?;
    Ok(())
}

async fn capture(lib: &TroveLibrary, secret: &str, receiver: bool) -> Result<()> {
    let config = CaptureConfig {
        parent_item_id: None,
        route: CaptureRoute::Direct,
        max_file_bytes: 512 * 1024 * 1024,
        extension_origin: ORIGIN.into(),
        listen_port: 0,
    };
    let denied = lib.enable_capture(config.clone(), None).await;
    if !matches!(denied, Err(CaptureError::Failed { first_error, .. }) if first_error.kind == CaptureErrorKind::Unauthenticated)
    {
        return Err("Pair without management authorization should be rejected".into());
    }
    if !receiver {
        println!("capture authorization rejected as expected; live receiver not requested");
        lib.begin_close();
        let closed = lib.enable_capture(config, Some(secret.into())).await;
        if !matches!(closed, Err(CaptureError::Failed { first_error, .. }) if first_error.kind == CaptureErrorKind::Closed)
        {
            return Err("capture after Library close should be rejected".into());
        }
        println!("capture rejected after Library close");
        return Ok(());
    }
    let capture = lib.enable_capture(config, Some(secret.into())).await?;
    let _ = capture.connection().await?;
    let close = capture.close().await;
    if !close.local_drained || close.first_error.is_some() || !close.cleanup_errors.is_empty() {
        return Err("capture close failed".into());
    }
    println!("capture authorization, receiver and local drain checked");
    Ok(())
}

pub async fn inputs(
    client: &Path,
    items: &Items,
    secret: &str,
    root: &Path,
    receiver: bool,
) -> Result<()> {
    for group in ["image", "thumbnails", "remux", "capture"] {
        println!("checking {group}");
        let lib = TroveLibrary::open_existing(
            client.to_str().ok_or("non-UTF8 path")?.into(),
            WORKSPACE.into(),
            LibraryLocation::Pair {
                pairing_id: PAIR.into(),
            },
        )
        .await?;
        let result = tokio::time::timeout(Duration::from_secs(180), async {
            match group {
                "image" => images(&lib, items, client, root).await,
                "thumbnails" => thumbnails(&lib, items, client, root).await,
                "remux" => remux(&lib, items, client, root).await,
                _ => {
                    page(&lib, None).await?;
                    capture(&lib, secret, receiver).await
                }
            }
        })
        .await;
        let close = lib.close().await;
        result??;
        if !close.media_drained
            || !close.cache_closed
            || !close.client_local_drained
            || close.host_closed != Some(true)
            || close.first_error.is_some()
            || !close.cleanup_errors.is_empty()
        {
            return Err("Library close failed".into());
        }
    }
    Ok(())
}
