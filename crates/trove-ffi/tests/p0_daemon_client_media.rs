//! Real P0 end-to-end daemon client + UniFFI `trove-ui` session + fixed-version media test.
//!
//! Launches a real `TroveHost::listen()` daemon with `platform.sock` + `management.sock`,
//! connects via `TroveLibrary::connect_daemon` (zero second `TroveHost` / SQLite open,
//! app-private `media_cache_root` strictly disjoint from daemon `media-cache`), and verifies:
//! - Cross-workspace isolation & version-mismatch rejection on `open_media_target`
//! - `TroveUiApp` + all session handles (`View`, `Inspector`, `ActionCenter`, `ViewEditor`,
//!   `Workspace`, `MediaStage`, `Thumbnails`, `Connection`, `Management`) over live UDS RPC
//! - Cross-directory `recent_imports`, inline search + `search_readiness_json()`
//! - Arbitrary non-current-directory fixed-version image (PNG) and multi-chunk video (MP4)
//!   opening, seeking, and byte-exact reads via `TroveMediaSession::read_at`
//! - Work rating 4 stars -> Clear -> Undo persisted in Catalog
//! - Workspace layout solver (`1000 -> 350/650`, `840 -> 300/540`) & ordered dual-playback audio
//! - Live item deletion (WITHOUT `revoke_file_hash`) and workspace file grant revocation
//!   immediately rejecting uncached reads and re-opens
//! - Clean idempotent close of `TroveUiApp`, `TroveLibrary`, and `TroveHost` with zero leaked readers.

#![cfg(unix)]

use futures::{FutureExt, StreamExt};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    process::Command as ProcessCommand,
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PAGE_ORDINAL, PRESENTATION_FACTS,
            PresentationFacts, RATING100, SOURCE_PROVIDER, TimeField, VARIANT_KEY,
        },
        search::warm_search_until_ready,
    },
};
use trove_ffi::*;
use trove_host::{Config, TroveHost};
use trove_ui::{
    ActionCategory, ActionCenterSnapshot, ActionIntent, CommandStatus, ComputedLayout,
    ConnectionIntent, ConnectionPhase, ConnectionSnapshot, FrozenActionTarget, InspectorIntent,
    InspectorPhase, InspectorSnapshot, InspectorTarget, MediaItemKind, MediaOpenTarget,
    MediaPaneBinding, MediaSequence, MediaStageIntent, MediaStageReply, OutputLease,
    PageRequestDirection, Pane, PaneKind, PaneNode, PersistedPendingCommand,
    ThumbnailDerivationKind, ThumbnailIntent, ThumbnailKey, ThumbnailPixelTier, ThumbnailReply,
    ThumbnailRequest, ViewEditorIntent, ViewEditorPhase, ViewEditorSnapshot, ViewIntent,
    ViewPhase, ViewSnapshot, WorkMediaGroup, WorkRatingInput, WorkspaceIntent, WorkspaceSnapshot,
};
use weft_core::{
    file_http::MAX_HTTP_READERS,
    files::{CHUNK_SIZE, Manifest},
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE},
};

const DEADLINE: Duration = Duration::from_secs(15);
const WS_P0: &str = "ws-p0";
const WS_OTHER: &str = "ws-other";
/// 2026-12-17T08:00:00Z in epoch milliseconds.
const IMPORT_TS_MS: i64 = 1_797_494_400_000;

fn host_config(data_root: PathBuf) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root,
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(60),
                max_staging_bytes: 64 * 1024 * 1024,
            },
            log_filter: "error".into(),
        },
        routes: None,
    }
}

fn generate_real_png(width: u32, height: u32) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut buf, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().expect("png header");
        let mut pixels = vec![0u8; (width * height * 4) as usize];
        for (idx, chunk) in pixels.as_chunks_mut::<4>().0.iter_mut().enumerate() {
            chunk[0] = (idx % 251) as u8;
            chunk[1] = ((idx * 3) % 251) as u8;
            chunk[2] = ((idx * 7) % 251) as u8;
            chunk[3] = 255;
        }
        writer.write_image_data(&pixels).expect("png pixels");
    }
    buf
}

#[derive(Debug)]
struct Mp4ContainerSummary {
    duration_us: u64,
    sample_count: u32,
    first_sample_offset: u64,
    first_sample_size: u32,
    mdat_start: u64,
    mdat_end: u64,
}

/// Generate a REAL playable multi-chunk H.264 MP4 (> 2 CAS chunks) using `ffmpeg` with
/// `-movflags +faststart` so `moov` (`mvhd`/`trak`/`mdia`/`stbl`/`avc1`) precedes `mdat`.
fn generate_playable_multichunk_mp4(staging_dir: &Path, name: &str, seed: u8) -> Vec<u8> {
    let out_path = staging_dir.join(format!("gen-{seed}-{name}"));
    let noise_strength = 30 + (seed % 9);
    let filter = format!(
        "testsrc2=size=160x120:rate=30:duration=2,noise=alls={noise_strength}:allf=t"
    );
    let status = ProcessCommand::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            &filter,
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-crf",
            "21",
            "-pix_fmt",
            "yuv420p",
            "-movflags",
            "+faststart",
            "-metadata",
            &format!("comment=trove-p0-fixture-{seed}"),
        ])
        .arg(&out_path)
        .status()
        .expect("ffmpeg must be installed to generate real playable MP4 fixture");
    assert!(
        status.success(),
        "ffmpeg failed to encode playable MP4 fixture: {status}"
    );
    let bytes = std::fs::read(&out_path).expect("read generated playable MP4");
    let _ = std::fs::remove_file(&out_path);
    assert!(
        bytes.len() > CHUNK_SIZE * 2 + 256,
        "playable MP4 must span > 2 CAS chunks, got {} bytes",
        bytes.len()
    );
    verify_playable_mp4_container(&bytes);
    bytes
}

fn iter_mp4_boxes(buf: &[u8]) -> Vec<([u8; 4], usize, usize)> {
    let mut boxes = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= buf.len() {
        let size32 = u32::from_be_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let box_type: [u8; 4] = buf[pos + 4..pos + 8].try_into().unwrap();
        let (header_len, total_len) = if size32 == 1 {
            assert!(pos + 16 <= buf.len(), "truncated extended MP4 box");
            let size64 = u64::from_be_bytes(buf[pos + 8..pos + 16].try_into().unwrap()) as usize;
            (16, size64)
        } else if size32 == 0 {
            (8, buf.len() - pos)
        } else {
            (8, size32)
        };
        assert!(
            total_len >= header_len && pos + total_len <= buf.len(),
            "corrupt MP4 box {:?} at offset {pos}",
            std::str::from_utf8(&box_type)
        );
        boxes.push((box_type, pos + header_len, pos + total_len));
        pos += total_len;
    }
    boxes
}

/// Parse real ISO BMFF structure (`ftyp` + `moov` -> `mvhd`, `trak`/`mdia`/`hdlr(vide)`/`minf`/`stbl`
/// -> `stsd(avc1)`, `stsz`, `stco|co64` + `mdat`) and assert playable H.264 samples exist inside `mdat`.
fn verify_playable_mp4_container(bytes: &[u8]) -> Mp4ContainerSummary {
    let top = iter_mp4_boxes(bytes);
    assert!(
        top.iter().any(|(t, _, _)| t == b"ftyp"),
        "MP4 missing ftyp box"
    );
    let (_, moov_start, moov_end) = top
        .iter()
        .find(|(t, _, _)| t == b"moov")
        .copied()
        .expect("MP4 missing moov box");
    let (_, mdat_start, mdat_end) = top
        .iter()
        .find(|(t, _, _)| t == b"mdat")
        .copied()
        .expect("MP4 missing mdat box");
    assert!(mdat_end > mdat_start, "MP4 mdat box must be non-empty");

    let moov_children = iter_mp4_boxes(&bytes[moov_start..moov_end]);
    let (_, mvhd_rel_start, mvhd_rel_end) = moov_children
        .iter()
        .find(|(t, _, _)| t == b"mvhd")
        .copied()
        .expect("MP4 moov missing mvhd box");
    let mvhd = &bytes[moov_start + mvhd_rel_start..moov_start + mvhd_rel_end];
    let (timescale, duration) = if mvhd[0] == 1 {
        let ts = u32::from_be_bytes(mvhd[20..24].try_into().unwrap()) as u64;
        let dur = u64::from_be_bytes(mvhd[24..32].try_into().unwrap());
        (ts, dur)
    } else {
        let ts = u32::from_be_bytes(mvhd[12..16].try_into().unwrap()) as u64;
        let dur = u32::from_be_bytes(mvhd[16..20].try_into().unwrap()) as u64;
        (ts, dur)
    };
    assert!(timescale > 0 && duration > 0, "mvhd must have positive duration");
    let duration_us = duration.saturating_mul(1_000_000) / timescale;

    let mut found_video_track = None;
    for (t, rel_s, rel_e) in moov_children {
        if &t != b"trak" {
            continue;
        }
        let trak = &bytes[moov_start + rel_s..moov_start + rel_e];
        let trak_boxes = iter_mp4_boxes(trak);
        let Some((_, mdia_s, mdia_e)) = trak_boxes.iter().find(|(t, _, _)| t == b"mdia").copied()
        else {
            continue;
        };
        let mdia = &trak[mdia_s..mdia_e];
        let mdia_boxes = iter_mp4_boxes(mdia);
        let Some((_, hdlr_s, hdlr_e)) = mdia_boxes.iter().find(|(t, _, _)| t == b"hdlr").copied()
        else {
            continue;
        };
        let hdlr = &mdia[hdlr_s..hdlr_e];
        if hdlr.len() < 12 || &hdlr[8..12] != b"vide" {
            continue;
        }
        let (_, minf_s, minf_e) = mdia_boxes
            .iter()
            .find(|(t, _, _)| t == b"minf")
            .copied()
            .expect("video track missing minf");
        let minf = &mdia[minf_s..minf_e];
        let (_, stbl_s, stbl_e) = iter_mp4_boxes(minf)
            .into_iter()
            .find(|(t, _, _)| t == b"stbl")
            .expect("video track missing stbl");
        let stbl = &minf[stbl_s..stbl_e];
        let stbl_boxes = iter_mp4_boxes(stbl);

        let (_, stsd_s, stsd_e) = stbl_boxes
            .iter()
            .find(|(t, _, _)| t == b"stsd")
            .copied()
            .expect("video track missing stsd");
        let stsd = &stbl[stsd_s..stsd_e];
        assert!(
            stsd.windows(4).any(|w| w == b"avc1"),
            "video track stsd must declare avc1 (H.264) sample entry"
        );

        let (_, stsz_s, stsz_e) = stbl_boxes
            .iter()
            .find(|(t, _, _)| t == b"stsz")
            .copied()
            .expect("video track missing stsz");
        let stsz = &stbl[stsz_s..stsz_e];
        let uniform_size = u32::from_be_bytes(stsz[4..8].try_into().unwrap());
        let sample_count = u32::from_be_bytes(stsz[8..12].try_into().unwrap());
        assert!(sample_count >= 30, "expected >= 30 video samples, got {sample_count}");
        let first_sample_size = if uniform_size > 0 {
            uniform_size
        } else {
            u32::from_be_bytes(stsz[12..16].try_into().unwrap())
        };
        assert!(first_sample_size > 0, "first H.264 sample must be non-empty");

        let first_sample_offset = if let Some((_, s, e)) =
            stbl_boxes.iter().find(|(t, _, _)| t == b"stco").copied()
        {
            let stco = &stbl[s..e];
            assert!(u32::from_be_bytes(stco[4..8].try_into().unwrap()) > 0);
            u32::from_be_bytes(stco[8..12].try_into().unwrap()) as u64
        } else if let Some((_, s, e)) =
            stbl_boxes.iter().find(|(t, _, _)| t == b"co64").copied()
        {
            let co64 = &stbl[s..e];
            assert!(u32::from_be_bytes(co64[4..8].try_into().unwrap()) > 0);
            u64::from_be_bytes(co64[8..16].try_into().unwrap())
        } else {
            panic!("video track missing stco/co64 chunk offset table");
        };
        assert!(
            first_sample_offset >= mdat_start as u64
                && first_sample_offset + first_sample_size as u64 <= mdat_end as u64,
            "first sample [{first_sample_offset}..+{first_sample_size}] must lie inside mdat [{mdat_start}..{mdat_end}]"
        );
        found_video_track = Some((sample_count, first_sample_offset, first_sample_size));
        break;
    }

    let (sample_count, first_sample_offset, first_sample_size) =
        found_video_track.expect("MP4 must contain a playable H.264 video track");
    Mp4ContainerSummary {
        duration_us,
        sample_count,
        first_sample_offset,
        first_sample_size,
        mdat_start: mdat_start as u64,
        mdat_end: mdat_end as u64,
    }
}

async fn read_full_media_bytes(media: &TroveLibraryMedia, total_size: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(total_size as usize);
    let mut offset = 0u64;
    while offset < total_size {
        let len = (total_size - offset).min(CHUNK_SIZE as u64) as u32;
        let chunk = read_media_slice(media, offset, len)
            .await
            .expect("read full media chunk");
        assert!(!chunk.is_empty());
        offset += chunk.len() as u64;
        out.extend_from_slice(&chunk);
    }
    out
}

async fn drive_media_stage_close_with_host_acks(stage: &Arc<TroveUiMediaStage>) -> UiCloseReport {
    let mut states = stage.states();
    stage
        .dispatch_json(serde_json::to_string(&MediaStageIntent::Close).unwrap())
        .await
        .expect("dispatch MediaStageIntent::Close");

    // 1. StoppingAudio -> MUST wait for host `AudioStopped`!
    let (_, stop_snap): (_, serde_json::Value) = wait_envelope(&mut states, |v: &serde_json::Value| {
        v["close_phase"]["phase"] == "stopping_audio"
            && v["pending_work"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|w| w["work"]["kind"] == "stop_audio"))
    })
    .await;
    let stop_task_id = stop_snap["pending_work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "stop_audio")
        .unwrap()["task_id"]
        .as_u64()
        .unwrap();
    stage
        .complete_work_json(
            stop_task_id,
            serde_json::to_string(&MediaStageReply::AudioStopped { error: None }).unwrap(),
        )
        .await
        .expect("complete StopAudio");

    // 2. ReleasingSurfaces -> MUST wait for host `SurfacesReleased`!
    let (_, release_snap): (_, serde_json::Value) =
        wait_envelope(&mut states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "releasing_surfaces"
                && v["pending_work"].as_array().is_some_and(|arr| {
                    arr.iter().any(|w| w["work"]["kind"] == "release_surfaces")
                })
        })
        .await;
    let release_task_id = release_snap["pending_work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "release_surfaces")
        .unwrap()["task_id"]
        .as_u64()
        .unwrap();
    stage
        .complete_work_json(
            release_task_id,
            serde_json::to_string(&MediaStageReply::SurfacesReleased { error: None }).unwrap(),
        )
        .await
        .expect("complete ReleaseSurfaces");

    // 3. AwaitingBackendAck -> MUST wait for host `BackendClosed`!
    let (_, backend_snap): (_, serde_json::Value) =
        wait_envelope(&mut states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "awaiting_backend_ack"
                && v["pending_work"].as_array().is_some_and(|arr| {
                    arr.iter()
                        .any(|w| w["work"]["kind"] == "await_backend_close")
                })
        })
        .await;
    let backend_task_id = backend_snap["pending_work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "await_backend_close")
        .unwrap()["task_id"]
        .as_u64()
        .unwrap();
    stage
        .complete_work_json(
            backend_task_id,
            serde_json::to_string(&MediaStageReply::BackendClosed {
                acknowledged: true,
                error: None,
            })
            .unwrap(),
        )
        .await
        .expect("complete AwaitBackendClose");

    // 4. Rust automatically executes `CloseRustReader`, closes `active_media`, and transitions to `Closed`!
    let _ = wait_envelope(&mut states, |v: &serde_json::Value| {
        v["close_phase"]["phase"] == "closed"
    })
    .await;
    assert!(
        stage.active_media().is_none(),
        "CloseRustReader must close and release active_media handle"
    );
    stage.close().await
}

async fn import_blob(host: &TroveHost, staging: &Path, name: &str, bytes: &[u8]) -> Manifest {
    let path = staging.join(name);
    std::fs::write(&path, bytes).expect("write fixture");
    host.files()
        .owner()
        .files()
        .expect("file store")
        .import_file(path)
        .await
        .expect("import CAS blob")
}

async fn read_media_slice(
    media: &TroveLibraryMedia,
    offset: u64,
    length: u32,
) -> Result<Vec<u8>, MediaError> {
    let session = media.media();
    let generation = session.snapshot().generation;
    let task = session.read_at(generation, offset, length, WorkPriority::Visible)?;
    let buffer = tokio::time::timeout(DEADLINE, task.wait())
        .await
        .expect("media read timeout")?;
    let mut bytes = vec![0u8; buffer.length() as usize];
    buffer.copy_into(&mut bytes)?;
    Ok(bytes)
}

async fn wait_envelope<T: serde::de::DeserializeOwned>(
    stream: &mut rust_runtime::BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>,
    mut predicate: impl FnMut(&T) -> bool,
) -> (UiSnapshotEnvelope, T) {
    tokio::time::timeout(DEADLINE, async {
        while let Some(item) = stream.next().await {
            let env = item.expect("ui state stream error");
            let parsed: T = serde_json::from_str(&env.json).expect("valid snapshot JSON");
            if predicate(&parsed) {
                return (env, parsed);
            }
        }
        panic!("ui state stream ended before predicate matched");
    })
    .await
    .expect("timed out waiting for expected UI snapshot")
}

struct SeedWorkSpec<'a> {
    dir_id: &'a str,
    work_title: &'a str,
    media_kind: &'a str,
    media_mime: &'a str,
    file_name: &'a str,
    manifest: &'a Manifest,
    import_ms: i64,
}

async fn seed_work_in_dir(library: &Library, spec: SeedWorkSpec<'_>) -> (String, String) {
    let SeedWorkSpec {
        dir_id,
        work_title,
        media_kind,
        media_mime,
        file_name,
        manifest,
        import_ms,
    } = spec;
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some(file_name.into()),
        ..Default::default()
    })
    .unwrap();
    let mut art_props: ItemProperties = [
        (MEDIA_KIND.into(), media_kind.into()),
        (MEDIA_MIME.into(), media_mime.into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (PAGE_ORDINAL.into(), 1i64.into()),
        (TimeField::LatestImport.property().into(), import_ms.into()),
        (TimeField::FirstImport.property().into(), import_ms.into()),
    ]
    .into();
    art_props.insert(SOURCE_PROVIDER.into(), "p0-fixture".into());

    let res = library
        .apply(
            format!("p0:seed:{file_name}"),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: work_title.into(),
                    properties: [(SOURCE_PROVIDER.into(), "p0-fixture".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: format!("{work_title} artifact"),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: file_name.into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: media_mime.into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "dir_link".into(),
                    parent: ItemRef::Id(dir_id.to_owned()),
                    child: ItemRef::Temp("w".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: work_title.into(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "dir_file_link".into(),
                    parent: ItemRef::Id(dir_id.to_owned()),
                    child: ItemRef::Temp("f".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: file_name.into(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "p0-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("a".into()),
                    child: ItemRef::Temp("f".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "p0-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "orig".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (PRESENTATION_FACTS.into(), pres),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("seed work");
    (res.created_items["w"].clone(), res.created_items["f"].clone())
}

#[tokio::test]
async fn p0_daemon_client_connect_ui_sessions_and_fixed_media() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon_root = dir.path().join("daemon");
    let staging_dir = dir.path().join("staging");
    let app_cache_root = dir.path().join("app-private-cache");
    let cmd_store_path = dir.path().join("pending-commands.json");
    std::fs::create_dir_all(&staging_dir).expect("staging dir");

    // 1. Launch real TroveHost daemon with platform.sock + management.sock.
    let host = TroveHost::initialize(host_config(daemon_root.clone()))
        .await
        .expect("TroveHost::initialize");
    let endpoints = host.listen().expect("TroveHost::listen");
    let platform_sock = endpoints.platform.to_str().expect("utf8 platform_sock").to_owned();
    let management_sock = endpoints
        .management
        .to_str()
        .expect("utf8 management_sock")
        .to_owned();

    // 2. Import 1 real PNG image, 1 REAL playable multi-chunk H.264 MP4 video (P1 #16),
    //    a second playable MP4 for grant-revocation verification, plus a file in `"ws-other"`.
    let png_bytes = generate_real_png(96, 64);
    assert!(png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
    let mp4_bytes = generate_playable_multichunk_mp4(&staging_dir, "aurora-clip.mp4", 1);
    let mp4_summary = verify_playable_mp4_container(&mp4_bytes);
    let revocable_mp4_bytes = generate_playable_multichunk_mp4(&staging_dir, "grant-check.mp4", 2);
    let other_ws_bytes = generate_real_png(32, 32);

    let png_manifest = import_blob(&host, &staging_dir, "aurora.png", &png_bytes).await;
    let mp4_manifest = import_blob(&host, &staging_dir, "aurora-clip.mp4", &mp4_bytes).await;
    let revocable_manifest =
        import_blob(&host, &staging_dir, "grant-check.mp4", &revocable_mp4_bytes).await;
    let other_manifest = import_blob(&host, &staging_dir, "other-secret.png", &other_ws_bytes).await;

    let owner = host.files().owner();
    let ws_p0_lib = Library::local(owner.clone(), WS_P0);
    ws_p0_lib.catalog().initialize().await.expect("catalog init");
    ws_p0_lib
        .view_store()
        .initialize()
        .await
        .expect("view_store init");

    // Create two separate directories under root: `photos` and `videos`.
    let dirs = ws_p0_lib
        .apply(
            "p0:dirs".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "photos".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "photos".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "videos".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "videos".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
            ],
        )
        .await
        .expect("create dirs")
        .created_items;
    let photos_dir = dirs["photos"].clone();
    let videos_dir = dirs["videos"].clone();

    let (png_work_id, png_file_id) = seed_work_in_dir(
        &ws_p0_lib,
        SeedWorkSpec {
            dir_id: &photos_dir,
            work_title: "Aurora Skyline Photo",
            media_kind: "image",
            media_mime: "image/png",
            file_name: "aurora.png",
            manifest: &png_manifest,
            import_ms: IMPORT_TS_MS - 10_000,
        },
    )
    .await;
    let (mp4_work_id, mp4_file_id) = seed_work_in_dir(
        &ws_p0_lib,
        SeedWorkSpec {
            dir_id: &videos_dir,
            work_title: "Aurora Ocean Video",
            media_kind: "video",
            media_mime: "video/mp4",
            file_name: "aurora-clip.mp4",
            manifest: &mp4_manifest,
            import_ms: IMPORT_TS_MS,
        },
    )
    .await;
    let (_rev_work_id, revocable_file_id) = seed_work_in_dir(
        &ws_p0_lib,
        SeedWorkSpec {
            dir_id: &videos_dir,
            work_title: "Grant Lifecycle Clip",
            media_kind: "video",
            media_mime: "video/mp4",
            file_name: "grant-check.mp4",
            manifest: &revocable_manifest,
            import_ms: IMPORT_TS_MS - 20_000,
        },
    )
    .await;

    let p0_space = ws_p0_lib.space();
    owner
        .item_mark_local_ready(p0_space.clone(), png_file_id.clone())
        .await
        .expect("mark png ready");
    owner
        .item_mark_local_ready(p0_space.clone(), mp4_file_id.clone())
        .await
        .expect("mark mp4 ready");
    owner
        .item_mark_local_ready(p0_space.clone(), revocable_file_id.clone())
        .await
        .expect("mark revocable mp4 ready");

    // Seed an isolated file in workspace `"ws-other"`.
    let other_lib = Library::local(owner.clone(), WS_OTHER);
    other_lib
        .catalog()
        .initialize()
        .await
        .expect("other catalog init");
    let other_file_id = other_lib
        .apply(
            "p0:other-file".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "f".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "other-secret.png".into(),
                properties: ItemProperties::new(),
                file: Some(ItemFile {
                    hash: other_manifest.hash.clone(),
                    size: other_manifest.size,
                    media_type: "image/png".into(),
                }),
            }],
        )
        .await
        .expect("seed ws-other file")
        .created_items["f"]
        .clone();
    owner
        .item_mark_local_ready(other_lib.space(), other_file_id.clone())
        .await
        .expect("mark ws-other file ready");

    // Deterministically warm search index for `"ws-p0"`.
    warm_search_until_ready(&owner, p0_space.clone(), None)
        .await
        .expect("warm search index");

    // 3. Issue explicit workspace file grant for revocation test later; primary separate-app
    //    client connects with `file_grant_token: None` and acquires its grant purely via
    //    `management.sock` (P1 #3)!
    let grant = host
        .grant_file_workspace(WS_P0)
        .expect("grant_file_workspace");

    // 4. Verify input validation & app-private cache isolation, then connect via `connect_daemon`.
    assert_eq!(
        TroveLibrary::connect_daemon(
            platform_sock.clone(),
            Some(management_sock.clone()),
            WS_P0.into(),
            Some(grant.clone()),
            daemon_root.join("media-cache").to_str().unwrap().into(),
            LibraryLocation::Local,
        )
        .await
        .err(),
        Some(LibraryError::InvalidInput),
        "must reject overlapping daemon media-cache"
    );
    assert_eq!(
        TroveLibrary::connect_daemon(
            String::new(),
            None,
            WS_P0.into(),
            Some(grant.clone()),
            app_cache_root.to_str().unwrap().into(),
            LibraryLocation::Local,
        )
        .await
        .err(),
        Some(LibraryError::InvalidInput)
    );
    assert_eq!(
        TroveLibrary::connect_daemon(
            platform_sock.clone(),
            None,
            WS_P0.into(),
            Some(String::new()),
            app_cache_root.to_str().unwrap().into(),
            LibraryLocation::Local,
        )
        .await
        .err(),
        Some(LibraryError::InvalidInput)
    );
    assert_eq!(
        TroveLibrary::connect_daemon(
            platform_sock.clone(),
            None,
            WS_P0.into(),
            None,
            app_cache_root.to_str().unwrap().into(),
            LibraryLocation::Local,
        )
        .await
        .err(),
        Some(LibraryError::InvalidInput),
        "missing both file_grant_token and management_sock must be rejected"
    );

    let daemon_lib = TroveLibrary::connect_daemon(
        platform_sock.clone(),
        Some(management_sock.clone()),
        WS_P0.into(),
        None,
        app_cache_root.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("TroveLibrary::connect_daemon acquiring file grant purely via management.sock");

    assert!(
        app_cache_root.exists(),
        "app-private media cache directory must be created"
    );
    assert!(
        !daemon_root.join("media-cache").exists(),
        "daemon client must never open or touch the daemon's own media-cache"
    );
    // Legacy directory view is at root (only `photos` and `videos` folders, zero direct files).
    let root_view = daemon_lib.snapshot();
    assert!(
        root_view.entries.iter().all(|e| e.kind == LibraryItemKind::Folder),
        "root directory should only contain folders, not nested media files"
    );

    // 5. Verify cross-workspace isolation and version mismatch rejection via `open_media_target`.
    let cross_ws_err = daemon_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: other_file_id.clone(),
            entry_id: String::new(),
            display_name: "other-secret.png".into(),
            expected_hash: other_manifest.hash.clone(),
            expected_size: other_manifest.size,
            media_type: "image/png".into(),
        })
        .await
        .err()
        .expect("cross-workspace file open must fail");
    assert!(
        matches!(
            cross_ws_err,
            LibraryError::NotFound | LibraryError::PermissionDenied
        ),
        "expected NotFound or PermissionDenied for cross-workspace file, got: {cross_ws_err:?}"
    );

    let mismatch_err = daemon_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: png_file_id.clone(),
            entry_id: String::new(),
            display_name: "aurora.png".into(),
            expected_hash: "0".repeat(64),
            expected_size: png_manifest.size,
            media_type: "image/png".into(),
        })
        .await
        .err()
        .expect("hash mismatch must fail");
    assert_eq!(mismatch_err, LibraryError::VersionChanged);

    // 6. Open TroveUiApp + all UI sessions wired to the daemon connection.
    let ui_app = TroveUiApp::from_library(
        daemon_lib.clone(),
        "mac-p0-node".into(),
        Some(cmd_store_path.to_str().unwrap().into()),
    )
    .expect("TroveUiApp::from_library");

    // 6a. `list_views_json()` + `search_readiness_json()`.
    let views_json: serde_json::Value =
        serde_json::from_str(&ui_app.list_views_json().await.expect("list_views_json")).unwrap();
    let builtin_ids: BTreeSet<&str> = views_json["builtin"]
        .as_array()
        .expect("builtin array")
        .iter()
        .filter_map(|v| v["id"].as_str())
        .collect();
    assert!(builtin_ids.contains("recent_imports"));
    assert!(builtin_ids.contains("rated"));
    assert!(builtin_ids.contains("similar"));

    let readiness_json: serde_json::Value = serde_json::from_str(
        &ui_app
            .search_readiness_json()
            .await
            .expect("search_readiness_json"),
    )
    .unwrap();
    assert_eq!(readiness_json["space"]["workspace_id"], WS_P0);
    assert_eq!(readiness_json["index_caught_up"], true);

    // 6b. `TroveUiView` (`recent_imports`): lists works across BOTH `photos/` and `videos/`,
    //     and inline search returns hits across both directories.
    let recent_view = ui_app
        .open_view("sess-recent".into(), "recent_imports".into(), None)
        .await
        .expect("open_view recent_imports");
    let mut view_states = recent_view.states();
    recent_view
        .dispatch_json(
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("request initial page");
    let (_, recent_snap): (_, ViewSnapshot) =
        wait_envelope(&mut view_states, |v: &ViewSnapshot| v.phase == ViewPhase::Ready).await;
    let listed_work_ids: BTreeSet<&str> = recent_snap
        .rows
        .iter()
        .filter_map(|r| r.work_id.as_deref())
        .collect();
    assert!(
        listed_work_ids.contains(png_work_id.as_str())
            && listed_work_ids.contains(mp4_work_id.as_str()),
        "recent_imports must list both works across photos/ and videos/, got: {listed_work_ids:?}"
    );

    // Inline search across directories via ViewSession.
    recent_view
        .dispatch_json(serde_json::to_string(&ViewIntent::EnterSearch).unwrap())
        .await
        .expect("EnterSearch");
    let after_query_env = recent_view
        .dispatch_json(
            serde_json::to_string(&ViewIntent::UpdateSearchText {
                text: "Aurora".into(),
            })
            .unwrap(),
        )
        .await
        .expect("UpdateSearchText");
    let search_gen = after_query_env.generation;
    let (_, search_snap): (_, ViewSnapshot) = wait_envelope(&mut view_states, |v: &ViewSnapshot| {
        v.search.is_active && v.generation >= search_gen && v.phase == ViewPhase::Ready
    })
    .await;
    let search_hit_ids: BTreeSet<&str> = search_snap
        .rows
        .iter()
        .filter_map(|r| r.work_id.as_deref().or(r.item_id.as_deref()))
        .collect();
    assert!(
        search_hit_ids.contains(png_work_id.as_str())
            && search_hit_ids.contains(mp4_work_id.as_str()),
        "inline search must find both Aurora works across directories, got: {search_hit_ids:?}"
    );

    // 6c. `TroveUiInspector`: inspect `mp4_work_id` across directories.
    let inspector = ui_app.open_inspector().expect("open_inspector");
    let mut insp_states = inspector.states();
    inspector
        .dispatch_json(
            serde_json::to_string(&InspectorIntent::Select {
                target: InspectorTarget {
                    row_id: mp4_work_id.clone(),
                    item_id: Some(mp4_work_id.clone()),
                    work_id: Some(mp4_work_id.clone()),
                    artifact_id: None,
                    binding_id: None,
                    file_id: None,
                    expected_hash: None,
                    expected_size: None,
                },
            })
            .unwrap(),
        )
        .await
        .expect("inspector select");
    let (_, insp_snap) = wait_envelope(&mut insp_states, |s: &InspectorSnapshot| {
        s.phase == InspectorPhase::Ready
    })
    .await;
    let detail = insp_snap.detail.as_ref().expect("inspector detail");
    assert_eq!(detail.title, "Aurora Ocean Video");
    assert_eq!(detail.members.len(), 1);
    assert_eq!(detail.members[0].file_id, mp4_file_id);
    assert!(insp_snap.can_rate);

    // 6d. `TroveUiViewEditor`: isolated preview without writing + SaveAs new persisted view.
    let editor = ui_app
        .open_view_editor(Some("recent_imports".into()), false)
        .await
        .expect("open_view_editor");
    let mut editor_states = editor.states();
    editor
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SetName {
                name: "P0 Saved Copy".into(),
            })
            .unwrap(),
        )
        .await
        .expect("SetName");
    editor
        .dispatch_json(serde_json::to_string(&ViewEditorIntent::RequestPreview).unwrap())
        .await
        .expect("RequestPreview");
    let (_, preview_snap) = wait_envelope(&mut editor_states, |s: &ViewEditorSnapshot| {
        s.phase == ViewEditorPhase::Editing && s.preview.is_some()
    })
    .await;
    assert!(
        preview_snap.preview.as_ref().unwrap().total_rows >= 2,
        "isolated preview should return seeded works"
    );

    // 6e. `TroveUiConnection`: verify live route & capabilities over daemon UDS.
    let connection = ui_app.open_connection().expect("open_connection");
    let mut conn_states = connection.states();
    connection
        .dispatch_json(serde_json::to_string(&ConnectionIntent::Connect).unwrap())
        .await
        .expect("ConnectionIntent::Connect");
    let (_, conn_snap) = wait_envelope(&mut conn_states, |s: &ConnectionSnapshot| {
        s.phase == ConnectionPhase::Connected
    })
    .await;
    assert!(conn_snap.capabilities.local_library);
    assert!(conn_snap.capabilities.local_management);
    assert!(conn_snap.capabilities.search_ready);

    // 6f. `TroveUiManagement`: attach over real `management.sock` Connect RPC and load routes & jobs.
    let management = ui_app
        .attach_management_unix(management_sock.clone(), WS_P0.into())
        .expect("attach_management_unix");
    let mut mgmt_states = management.states();
    management
        .dispatch_route_json(serde_json::to_string(&trove_ui::RouteOpsIntent::LoadRoutes).unwrap())
        .await
        .expect("RouteOpsIntent::LoadRoutes");
    management
        .dispatch_activity_json(
            serde_json::to_string(&trove_ui::ActivityIntent::LoadJobs {
                status_filter: None,
                provider_filter: None,
                reset: true,
            })
            .unwrap(),
        )
        .await
        .expect("ActivityIntent::LoadJobs");
    let (_, mgmt_val) = wait_envelope(&mut mgmt_states, |v: &serde_json::Value| {
        v["routes"]["loading"] == false && v["activity"]["loading"] == false
    })
    .await;
    assert_eq!(mgmt_val["workspace_id"], WS_P0);
    assert!(mgmt_val["routes"]["last_error"].is_null());
    assert!(mgmt_val["activity"]["last_error"].is_null());

    // 6g. Open BOTH the PNG image and the playable multi-chunk H.264 MP4 via `open_media_target`
    //     (non-current directory!), verify cross-directory `select_image` (P1 #5), verify real
    //     ISO BMFF container/tracks over UDS bytes AND `TroveMediaSession` backend Open/Seek/Close (P1 #16)!
    let png_media = ui_app
        .open_media_target(LibraryMediaOpenTarget {
            item_id: png_file_id.clone(),
            entry_id: String::new(),
            display_name: "aurora.png".into(),
            expected_hash: png_manifest.hash.clone(),
            expected_size: png_manifest.size,
            media_type: "image/png".into(),
        })
        .await
        .expect("open_media_target PNG");
    let png_head = read_media_slice(&png_media, 0, png_bytes.len() as u32)
        .await
        .expect("read full PNG");
    assert_eq!(png_head, png_bytes);
    let png_mid = read_media_slice(&png_media, 17, 64)
        .await
        .expect("seek read PNG middle");
    assert_eq!(png_mid, &png_bytes[17..81]);

    // P1 #5: Cross-directory target-opened PNG MUST enter `select_image` cleanly even while
    // `daemon_lib` is on the root directory page (which only lists `photos` and `videos` folders).
    let selected_image = daemon_lib
        .select_image(png_media.clone())
        .expect("cross-directory target-opened PNG must enter select_image");
    let img_view = selected_image.snapshot();
    assert_eq!(img_view.phase, LibraryImagePhase::Selected);
    assert_eq!(img_view.error, None);
    let img_close = selected_image.owned_cancel_and_wait().await;
    assert_eq!(img_close.first_error, None);
    assert!(img_close.operation_settled && img_close.media_drained);

    let mp4_media = ui_app
        .open_media_target(LibraryMediaOpenTarget {
            item_id: mp4_file_id.clone(),
            entry_id: String::new(),
            display_name: "aurora-clip.mp4".into(),
            expected_hash: mp4_manifest.hash.clone(),
            expected_size: mp4_manifest.size,
            media_type: "video/mp4".into(),
        })
        .await
        .expect("open_media_target MP4");
    // Exercise full `TroveMediaSession` backend contract: attach -> Open -> Play -> Seek -> read real H.264 sample -> Close!
    let mp4_session = mp4_media.media();
    let mut backend_requests = mp4_session.attach_backend().expect("attach_backend");
    let open_req = tokio::time::timeout(DEADLINE, backend_requests.next())
        .await
        .expect("initial BackendRequest timeout")
        .expect("initial BackendRequest item")
        .expect("initial BackendRequest ok");
    assert_eq!(open_req.source.size, mp4_manifest.size);
    mp4_session
        .report_backend(BackendReport {
            sequence: open_req.sequence,
            generation: open_req.generation,
            event: BackendEvent::Opened {
                capabilities: BackendCapabilities {
                    backend: "avfoundation-test".into(),
                    platform: "macos".into(),
                    kind: MediaKind::Video,
                    container: "mp4".into(),
                    video_codec: Some("h264".into()),
                    audio_codec: None,
                    profile: Some("high".into()),
                    output: "sample-buffer".into(),
                    hardware_decode: Evidence::Supported,
                    seamless_renewal: Evidence::Unsupported,
                    duration_us: Some(mp4_summary.duration_us),
                    tracks: Vec::new(),
                },
            },
        })
        .expect("report Opened");

    // Read full playable MP4 over daemon UDS and verify real ISO BMFF boxes + H.264 sample bytes!
    let uds_mp4_bytes = read_full_media_bytes(&mp4_media, mp4_manifest.size).await;
    assert_eq!(uds_mp4_bytes, mp4_bytes);
    let uds_summary = verify_playable_mp4_container(&uds_mp4_bytes);
    assert_eq!(uds_summary.sample_count, mp4_summary.sample_count);
    assert_eq!(uds_summary.mdat_start, mp4_summary.mdat_start);
    assert_eq!(uds_summary.mdat_end, mp4_summary.mdat_end);

    let cross_offset = (CHUNK_SIZE - 32) as u64;
    let mp4_cross = read_media_slice(&mp4_media, cross_offset, 96)
        .await
        .expect("read MP4 across chunk boundary");
    assert_eq!(
        mp4_cross,
        &mp4_bytes[cross_offset as usize..(cross_offset as usize + 96)]
    );

    // Issue Play + Seek on TroveMediaSession and read the real H.264 first sample at its `stco` offset!
    let play_req = mp4_session
        .command(MediaCommand::Play)
        .expect("MediaCommand::Play");
    assert_eq!(play_req.target.intent, PlaybackIntent::Playing);
    let seek_req = mp4_session
        .command(MediaCommand::Seek {
            position_us: 1_000_000,
        })
        .expect("MediaCommand::Seek");
    assert!(seek_req.generation > open_req.generation);
    assert_eq!(seek_req.target.seek_us, Some(1_000_000));
    let first_sample_read = read_media_slice(
        &mp4_media,
        uds_summary.first_sample_offset,
        uds_summary.first_sample_size,
    )
    .await
    .expect("read real H.264 sample after Seek");
    assert_eq!(
        first_sample_read,
        &mp4_bytes[uds_summary.first_sample_offset as usize
            ..(uds_summary.first_sample_offset as usize + uds_summary.first_sample_size as usize)]
    );
    mp4_session
        .report_backend(BackendReport {
            sequence: seek_req.sequence,
            generation: seek_req.generation,
            event: BackendEvent::Seeked {
                position_us: 1_000_000,
            },
        })
        .expect("report Seeked");

    // 6h. `TroveUiMediaStage` (P1 #6):
    //     - Nonexistent file target MUST fail with real `MediaOpenFailed` (NEVER fabricated `Opened`!)
    //     - Real sequence opens genuine `active_media()`, supports real `Seek`, rejects stale frames,
    //       and strictly gates close phases on host `complete_work_json` acknowledgements!
    let bad_stage = ui_app
        .open_media_stage("pane-media-bad".into())
        .expect("open bad media stage");
    let mut bad_states = bad_stage.states();
    bad_stage
        .dispatch_json(
            serde_json::to_string(&MediaStageIntent::OpenTarget {
                target: MediaOpenTarget {
                    session_id: "sess-recent".into(),
                    query_generation: 1,
                    row_id: "missing-row".into(),
                    title: "Missing File".into(),
                    work_id: None,
                    artifact_id: None,
                    binding_id: None,
                    file_id: uuid::Uuid::now_v7().to_string(),
                    expected_hash: "0".repeat(64),
                    expected_size: 123,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Image,
                },
            })
            .unwrap(),
        )
        .await
        .expect("dispatch OpenTarget nonexistent");
    let (_, bad_snap): (_, serde_json::Value) =
        wait_envelope(&mut bad_states, |v: &serde_json::Value| {
            v["playback_state"]["state"] == "error"
        })
        .await;
    assert_eq!(bad_snap["playback_state"]["error"]["kind"], "not_found");
    assert!(
        bad_stage.active_media().is_none(),
        "failed OpenMedia must NOT hold an active_media handle"
    );
    let bad_close = drive_media_stage_close_with_host_acks(&bad_stage).await;
    assert!(bad_close.clean, "bad stage close failed: {bad_close:?}");

    let media_stage = ui_app
        .open_media_stage("pane-media-1".into())
        .expect("open_media_stage");
    let mut stage_states = media_stage.states();
    let mut stage_facts = media_stage.facts();
    let png_open_target = MediaOpenTarget {
        session_id: "sess-recent".into(),
        query_generation: 1,
        row_id: png_work_id.clone(),
        title: "Aurora Skyline Photo".into(),
        work_id: Some(png_work_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id: png_file_id.clone(),
        expected_hash: png_manifest.hash.clone(),
        expected_size: png_manifest.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Image,
    };
    let mp4_open_target = MediaOpenTarget {
        session_id: "sess-recent".into(),
        query_generation: 1,
        row_id: mp4_work_id.clone(),
        title: "Aurora Ocean Video".into(),
        work_id: Some(mp4_work_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id: mp4_file_id.clone(),
        expected_hash: mp4_manifest.hash.clone(),
        expected_size: mp4_manifest.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    let seq = MediaSequence::Works {
        groups: vec![
            WorkMediaGroup {
                work_id: png_work_id.clone(),
                title: "Aurora Skyline Photo".into(),
                rating100: None,
                members: vec![png_open_target.clone()],
            },
            WorkMediaGroup {
                work_id: mp4_work_id.clone(),
                title: "Aurora Ocean Video".into(),
                rating100: None,
                members: vec![mp4_open_target.clone()],
            },
        ],
    };
    let opened_env = media_stage
        .dispatch_json(
            serde_json::to_string(&MediaStageIntent::OpenSequence {
                sequence: seq,
                group_index: 0,
                member_index: 0,
            })
            .unwrap(),
        )
        .await
        .expect("OpenSequence");
    let gen1 = opened_env.generation;
    let next_env = media_stage
        .dispatch_json(serde_json::to_string(&MediaStageIntent::NavigateNextWork).unwrap())
        .await
        .expect("NavigateNextWork");
    assert!(next_env.generation > gen1);
    let stage_snap: serde_json::Value = serde_json::from_str(&next_env.json).unwrap();
    assert_eq!(stage_snap["current_target"]["file_id"], mp4_file_id);
    // Apple P0 #3: replacing active gen1 MUST emit `RetireNativeMedia { generation: gen1 }` FIRST
    // before opening gen2 (`mp4_file_id`)!
    let retire_task_id = stage_snap["pending_work"]
        .as_array()
        .and_then(|arr| {
            arr.iter().find(|w| {
                w["work"]["kind"] == "retire_native_media"
                    && w["work"]["generation"].as_u64() == Some(gen1)
            })
        })
        .expect("switching active media MUST emit RetireNativeMedia for previous generation")["task_id"]
        .as_u64()
        .unwrap();
    media_stage
        .complete_work_json(
            retire_task_id,
            serde_json::to_string(&MediaStageReply::NativeMediaRetired {
                generation: gen1,
                error: None,
            })
            .unwrap(),
        )
        .await
        .expect("complete RetireNativeMedia");
    // Wait until Rust actually opens `mp4_file_id` and publishes `active_media_generation`!
    let _ = wait_envelope(&mut stage_states, |v: &serde_json::Value| {
        v["media_generation"].as_u64() == Some(next_env.generation)
            && v["active_media_generation"].as_u64() == Some(next_env.generation)
    })
    .await;
    let stage_media = media_stage
        .active_media()
        .expect("TroveUiMediaStage must expose real opened TroveLibraryMedia");
    assert_eq!(stage_media.info().file.hash, mp4_manifest.hash);
    // Real Seek through `TroveUiMediaStage` drives `TroveMediaSession::command(Seek)`!
    media_stage
        .dispatch_json(serde_json::to_string(&MediaStageIntent::Seek { target_ms: 1_000 }).unwrap())
        .await
        .expect("MediaStageIntent::Seek");
    let (_, seeked_snap): (_, serde_json::Value) =
        wait_envelope(&mut stage_states, |v: &serde_json::Value| {
            v["position_ms"].as_u64() == Some(1_000)
        })
        .await;
    assert_eq!(seeked_snap["position_ms"].as_u64(), Some(1_000));
    assert_eq!(
        stage_media.media().snapshot().desired.seek_us,
        Some(1_000_000),
        "MediaStage Seek must drive real TroveMediaSession Seek"
    );

    // Stale frame observation from gen1 must be rejected!
    media_stage
        .dispatch_json(
            serde_json::to_string(&MediaStageIntent::ObserveFrame {
                media_generation: gen1,
                position_ms: 500,
            })
            .unwrap(),
        )
        .await
        .expect("ObserveFrame stale");
    let rejected_fact = tokio::time::timeout(DEADLINE, async {
        while let Some(ev) = stage_facts.next().await {
            let ev = ev.unwrap();
            if ev.kind == "stale_observation_rejected" {
                return ev;
            }
        }
        panic!("expected stale_observation_rejected fact");
    })
    .await
    .expect("stale fact timeout");
    assert_eq!(rejected_fact.kind, "stale_observation_rejected");

    // Drive strict host-gated close phases on `media_stage` before `ui_app.close()`!
    drop(stage_media);
    drop(stage_states);
    drop(stage_facts);
    let stage_close = drive_media_stage_close_with_host_acks(&media_stage).await;
    assert!(
        stage_close.clean,
        "host-acknowledged media stage close must be clean: {stage_close:?}"
    );

    // 6i. `TroveUiThumbnails`: schedule visible + prefetch, complete visible, apply pressure.
    let thumbs = ui_app.open_thumbnails().expect("open_thumbnails");
    let mut thumb_facts = thumbs.facts();
    let thumb_key = ThumbnailKey {
        file_hash: png_manifest.hash.clone(),
        derivation_kind: ThumbnailDerivationKind::ImagePreview,
        pixel_tier: ThumbnailPixelTier::Medium,
    };
    let prefetch_key = ThumbnailKey {
        file_hash: mp4_manifest.hash.clone(),
        derivation_kind: ThumbnailDerivationKind::VideoPoster,
        pixel_tier: ThumbnailPixelTier::Medium,
    };
    thumbs
        .dispatch_json(
            serde_json::to_string(&ThumbnailIntent::SetActivePlayers { active_players: 2 })
                .unwrap(),
        )
        .await
        .expect("SetActivePlayers");
    thumbs
        .dispatch_json(
            serde_json::to_string(&ThumbnailIntent::SetViewport {
                viewport_id: "grid-1".into(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: thumb_key.clone(),
                    file_id: png_file_id.clone(),
                    expected_size: png_manifest.size,
                }],
                prefetch: vec![ThumbnailRequest {
                    key: prefetch_key.clone(),
                    file_id: mp4_file_id.clone(),
                    expected_size: mp4_manifest.size,
                }],
            })
            .unwrap(),
        )
        .await
        .expect("SetViewport");
    let visible_task_id = tokio::time::timeout(DEADLINE, async {
        while let Some(ev) = thumb_facts.next().await {
            let ev = ev.unwrap();
            if ev.kind == "work.decode_thumbnail" {
                let val: serde_json::Value = serde_json::from_str(&ev.json).unwrap();
                if val["work"]["priority"] == "visible" {
                    return val["task_id"].as_u64().unwrap();
                }
            }
        }
        panic!("expected visible work.decode_thumbnail");
    })
    .await
    .expect("decode_thumbnail fact timeout");
    let completed_env = thumbs
        .complete_work_json(
            visible_task_id,
            serde_json::to_string(&ThumbnailReply::Decoded {
                key: thumb_key.clone(),
                generation: 1,
                lease_id: "lease-png-1".into(),
                decoded_bytes: 32 * 1024,
                cache_bytes: 8 * 1024,
            })
            .unwrap(),
        )
        .await
        .expect("complete_work_json");
    let thumb_snap: serde_json::Value = serde_json::from_str(&completed_env.json).unwrap();
    let ready_leases: Vec<OutputLease> =
        serde_json::from_value(thumb_snap["ready_leases"].clone()).unwrap();
    assert!(
        ready_leases
            .iter()
            .any(|lease| lease.key == thumb_key && lease.lease_id == "lease-png-1"),
        "ready_leases must contain lease-png-1 for thumb_key: {ready_leases:?}"
    );
    assert_eq!(thumb_snap["active_players"].as_u64(), Some(2));
    // Applying budget pressure cancels in-flight prefetch while protecting 2 active players!
    let pressure_env = thumbs
        .dispatch_json(serde_json::to_string(&ThumbnailIntent::ApplyBudgetPressure).unwrap())
        .await
        .expect("ApplyBudgetPressure");
    let pressure_snap: serde_json::Value = serde_json::from_str(&pressure_env.json).unwrap();
    assert_eq!(pressure_snap["in_flight_prefetch"].as_u64(), Some(0));
    assert_eq!(pressure_snap["active_players"].as_u64(), Some(2));

    // 6j. `TroveUiActionCenter`: Rate Work 4 stars (80) -> Clear (delete property) -> Undo (restores 80)!
    let actions = ui_app.open_action_center().expect("open_action_center");
    let mut act_states = actions.states();
    let initial_version = ws_p0_lib.state().await.unwrap().applied_version;
    let cmd_rate = uuid::Uuid::now_v7().to_string();
    actions
        .dispatch_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_rate.clone(),
                work_id: mp4_work_id.clone(),
                binding_id: None,
                expected_version: Some(initial_version),
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 4 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .expect("RateWork 4 stars");
    let (_, after_rate) = wait_envelope(&mut act_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_rate)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let rated_item = ws_p0_lib.get(mp4_work_id.clone()).await.unwrap();
    assert_eq!(
        rated_item.properties.get(RATING100).and_then(|v| v.as_i64()),
        Some(80)
    );
    let version_after_rate = match &after_rate.commands[&cmd_rate].status {
        CommandStatus::Succeeded { receipt } => receipt.confirmed_version.clone(),
        other => panic!("unexpected status: {other:?}"),
    };

    // Clear rating -> deletes `trove:rating100` property cleanly!
    let cmd_clear = uuid::Uuid::now_v7().to_string();
    actions
        .dispatch_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_clear.clone(),
                work_id: mp4_work_id.clone(),
                binding_id: None,
                expected_version: version_after_rate,
                previous_rating100: Some(80),
                input: WorkRatingInput::Clear,
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .expect("RateWork Clear");
    let (_, after_clear) = wait_envelope(&mut act_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_clear)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let cleared_item = ws_p0_lib.get(mp4_work_id.clone()).await.unwrap();
    assert!(
        !cleared_item.properties.contains_key(RATING100),
        "Clear must remove trove:rating100 property"
    );

    // Undo the Clear -> restores `trove:rating100 == 80` in Catalog!
    let undo_token = after_clear
        .latest_undo
        .clone()
        .expect("UndoToken after Clear");
    let cmd_undo = uuid::Uuid::now_v7().to_string();
    actions
        .dispatch_json(
            serde_json::to_string(&ActionIntent::DispatchUndo {
                new_command_id: cmd_undo.clone(),
                undo_token,
            })
            .unwrap(),
        )
        .await
        .expect("DispatchUndo");
    let _ = wait_envelope(&mut act_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_undo)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let restored_item = ws_p0_lib.get(mp4_work_id.clone()).await.unwrap();
    assert_eq!(
        restored_item
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(80),
        "Undo of Clear must restore rating100 == 80"
    );

    // 6k. `TroveUiWorkspace`: verify layout math (`1000 -> 350/650`, `840 -> 300/540`)
    //     and dual-playback audio ownership (`work.mute_audio_pane` BEFORE `work.apply_audio_state`).
    let workspace = ui_app.open_workspace(None).expect("open_workspace");
    let mut ws_facts = workspace.facts();
    let initial_ws: WorkspaceSnapshot =
        serde_json::from_str(&workspace.snapshot().unwrap().json).unwrap();
    let recent_tab = &initial_ws.tabs[&initial_ws.active_tab_id];
    let PaneNode::Leaf(Pane {
        pane_id: initial_view_pane,
        ..
    }) = &recent_tab.root
    else {
        panic!("expected initial single-pane independent tab");
    };

    // Double-click video -> spawns View + Media split tab (35% / 65%).
    let split_env = workspace
        .dispatch_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: initial_ws.active_tab_id.clone(),
                pane_id: initial_view_pane.clone(),
                media: MediaPaneBinding {
                    title: "Aurora Ocean Video".into(),
                    row_id: mp4_work_id.clone(),
                    work_id: Some(mp4_work_id.clone()),
                    artifact_id: None,
                    binding_id: None,
                    file_id: mp4_file_id.clone(),
                    expected_hash: mp4_manifest.hash.clone(),
                    expected_size: mp4_manifest.size,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Video,
                },
            })
            .unwrap(),
        )
        .await
        .expect("DoubleClickMedia");
    let split_ws: WorkspaceSnapshot = serde_json::from_str(&split_env.json).unwrap();
    let split_tab = &split_ws.tabs[&split_ws.active_tab_id];
    let mut view_pane_id = String::new();
    let mut media_pane_1 = String::new();
    split_tab.root.for_each_pane(&mut |pane| match &pane.kind {
        PaneKind::View(_) => view_pane_id = pane.pane_id.clone(),
        PaneKind::Media(_) => media_pane_1 = pane.pane_id.clone(),
    });

    // Layout math: 1000 -> 350/650, 840 -> 300/540!
    let layout_1000: ComputedLayout = serde_json::from_str(
        &workspace
            .compute_layout_json(1000.0, 600.0, None)
            .expect("compute_layout_json 1000"),
    )
    .unwrap();
    assert!((layout_1000.panes[&view_pane_id].frame.width - 350.0).abs() < 0.01);
    assert!((layout_1000.panes[&media_pane_1].frame.width - 650.0).abs() < 0.01);

    let layout_840: ComputedLayout = serde_json::from_str(
        &workspace
            .compute_layout_json(840.0, 600.0, None)
            .expect("compute_layout_json 840"),
    )
    .unwrap();
    assert!((layout_840.panes[&view_pane_id].frame.width - 300.0).abs() < 0.01);
    assert!((layout_840.panes[&media_pane_1].frame.width - 540.0).abs() < 0.01);

    // Dual-playback audio ownership: pin player 1, spawn second player, merge into same tab,
    // activate audio on pane 1 then pane 2 -> MUST emit `work.mute_audio_pane(pane1)` strictly
    // BEFORE `work.apply_audio_state(pane2)`!
    let split_tab_1 = split_ws.active_tab_id.clone();
    workspace
        .dispatch_json(
            serde_json::to_string(&WorkspaceIntent::SetPlayerPinned {
                tab_id: split_tab_1.clone(),
                pane_id: media_pane_1.clone(),
                pinned: true,
            })
            .unwrap(),
        )
        .await
        .expect("pin player 1");
    let split2_env = workspace
        .dispatch_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: split_tab_1.clone(),
                pane_id: view_pane_id.clone(),
                media: MediaPaneBinding {
                    title: "Grant Lifecycle Clip".into(),
                    row_id: revocable_file_id.clone(),
                    work_id: None,
                    artifact_id: None,
                    binding_id: None,
                    file_id: revocable_file_id.clone(),
                    expected_hash: revocable_manifest.hash.clone(),
                    expected_size: revocable_manifest.size,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Video,
                },
            })
            .unwrap(),
        )
        .await
        .expect("spawn second player");
    let split2_ws: WorkspaceSnapshot = serde_json::from_str(&split2_env.json).unwrap();
    let split_tab_2 = split2_ws.active_tab_id.clone();
    let mut media_pane_2 = String::new();
    split2_ws.tabs[&split_tab_2]
        .root
        .for_each_pane(&mut |pane| {
            if matches!(pane.kind, PaneKind::Media(_)) {
                media_pane_2 = pane.pane_id.clone();
            }
        });

    workspace
        .dispatch_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: split_tab_1.clone(),
                pane_id: media_pane_1.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("ActivateAudioPane 1");
    let switch_env = workspace
        .dispatch_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: split_tab_2.clone(),
                pane_id: media_pane_2.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("ActivateAudioPane 2");
    let switch_ws: WorkspaceSnapshot = serde_json::from_str(&switch_env.json).unwrap();
    assert_eq!(switch_ws.active_audio_pane_id.as_deref(), Some(media_pane_2.as_str()));

    // Verify ordered audio events on `ws_facts`: MuteAudioPane(pane1) BEFORE ApplyAudioState(pane2)!
    let mut saw_mute_1 = false;
    let mut saw_apply_2_after_mute_1 = false;
    tokio::time::timeout(DEADLINE, async {
        while let Some(ev) = ws_facts.next().await {
            let ev = ev.unwrap();
            if ev.kind == "work.mute_audio_pane" {
                let v: serde_json::Value = serde_json::from_str(&ev.json).unwrap();
                if v["pane_id"] == media_pane_1 {
                    saw_mute_1 = true;
                }
            } else if ev.kind == "work.apply_audio_state" {
                let v: serde_json::Value = serde_json::from_str(&ev.json).unwrap();
                if v["pane_id"] == media_pane_2 && v["effective_muted"] == false {
                    assert!(
                        saw_mute_1,
                        "MuteAudioPane(old) MUST be emitted strictly BEFORE ApplyAudioState(new)!"
                    );
                    saw_apply_2_after_mute_1 = true;
                    break;
                }
            }
        }
    })
    .await
    .expect("audio switch facts timeout");
    assert!(saw_apply_2_after_mute_1);

    // Verify workspace persistence & restart recovery (forces all players paused).
    let persisted_ws_json = workspace.persist_json().expect("persist_json");
    let recovered_ws = ui_app
        .open_workspace(Some(persisted_ws_json))
        .expect("open_workspace persisted");
    let recovered_snap: WorkspaceSnapshot =
        serde_json::from_str(&recovered_ws.snapshot().unwrap().json).unwrap();
    assert_eq!(recovered_snap.active_audio_pane_id, None);
    recovered_ws.close().await;

    // 7. Live PNG deletion on daemon rejects re-open immediately, followed by clean idempotent
    //    close of the primary TroveUiApp and TroveLibrary (cache_closed == true, zero errors).
    ws_p0_lib
        .apply(
            "p0:delete-png".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(png_file_id.clone()),
            }],
        )
        .await
        .expect("delete png file item");
    let deleted_reopen_err = ui_app
        .open_media_target(LibraryMediaOpenTarget {
            item_id: png_file_id.clone(),
            entry_id: String::new(),
            display_name: "aurora.png".into(),
            expected_hash: png_manifest.hash.clone(),
            expected_size: png_manifest.size,
            media_type: "image/png".into(),
        })
        .await
        .err()
        .expect("re-opening deleted PNG must fail immediately");
    assert!(
        matches!(
            deleted_reopen_err,
            LibraryError::NotFound | LibraryError::PermissionDenied
        ),
        "expected NotFound/PermissionDenied after delete, got: {deleted_reopen_err:?}"
    );

    png_media.close().await.expect("close png_media");
    // Acknowledge backend close before closing `mp4_media` so clean close drain completes cleanly!
    mp4_media.begin_close();
    let close_req = tokio::time::timeout(DEADLINE, async {
        while let Some(item) = backend_requests.next().await {
            let req = item.expect("backend request during close");
            if req.target.intent == PlaybackIntent::Closed {
                return req;
            }
        }
        panic!("expected backend close request");
    })
    .await
    .expect("backend close request timeout");
    mp4_session
        .report_backend(BackendReport {
            sequence: close_req.sequence,
            generation: close_req.generation,
            event: BackendEvent::Closed {
                result: MediaCloseResult::default(),
            },
        })
        .expect("report backend Closed");
    drop(backend_requests);
    mp4_media.close().await.expect("close mp4_media");

    let ui_close_1 = ui_app.close().await;
    assert!(
        ui_close_1.clean,
        "TroveUiApp close should be clean: {:?}",
        ui_close_1.errors
    );
    let ui_close_2 = ui_app.close().await;
    assert_eq!(ui_close_1, ui_close_2, "TroveUiApp::close must be idempotent");

    let lib_close = daemon_lib.close().await;
    assert_eq!(
        lib_close.first_error, None,
        "clean daemon client close must have no first_error: {lib_close:?}"
    );
    assert!(lib_close.media_drained, "all media sessions must drain cleanly");
    assert!(lib_close.cache_closed, "app-private cache must close cleanly");
    assert!(
        lib_close.client_local_drained,
        "UDS client calls and watches must drain cleanly"
    );
    assert_eq!(
        lib_close.host_closed, None,
        "daemon client must NEVER close external TroveHost"
    );

    // 8. P0 #1 (F01): Live authorization MUST be enforced even for 100%-WARM-CACHED blocks!
    //    Verify BOTH:
    //    (a) Reading an ALREADY-WARM-CACHED block (chunk 0) on an already-open reader fails
    //        immediately after Item deletion AND after workspace grant revocation;
    //    (b) Reopening the same warm-cached file via `open_media_target` after grant revocation
    //        fails immediately with `LibraryError::PermissionDenied`!
    let revoke_cache_root = app_cache_root.with_file_name("app-private-cache-revoke");
    let revoke_lib = TroveLibrary::connect_daemon(
        platform_sock.clone(),
        None,
        WS_P0.into(),
        Some(grant.clone()),
        revoke_cache_root.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect second daemon client for live deletion & revocation");

    let live_mp4 = revoke_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: mp4_file_id.clone(),
            entry_id: String::new(),
            display_name: "aurora-ocean.mp4".into(),
            expected_hash: mp4_manifest.hash.clone(),
            expected_size: mp4_manifest.size,
            media_type: "video/mp4".into(),
        })
        .await
        .expect("open MP4 on revoke_lib");
    // Warm chunk 0 in `revoke_cache_root` and prove repeat warm reads succeed while authorized.
    assert_eq!(
        read_media_slice(&live_mp4, 0, 64)
            .await
            .expect("warm MP4 chunk 0 before delete"),
        &mp4_bytes[..64]
    );
    assert_eq!(
        read_media_slice(&live_mp4, 0, 64)
            .await
            .expect("repeat warm MP4 chunk 0 read before delete"),
        &mp4_bytes[..64]
    );

    let revocable_media = revoke_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: revocable_file_id.clone(),
            entry_id: String::new(),
            display_name: "grant-check.mp4".into(),
            expected_hash: revocable_manifest.hash.clone(),
            expected_size: revocable_manifest.size,
            media_type: "video/mp4".into(),
        })
        .await
        .expect("open revocable MP4");
    // Warm chunk 0 of revocable_media as well!
    assert_eq!(
        read_media_slice(&revocable_media, 0, 64)
            .await
            .expect("warm revocable chunk 0 before revocation"),
        &revocable_mp4_bytes[..64]
    );

    // (a1) Delete MP4 item on daemon WITHOUT calling `host.revoke_file_hash()` ->
    //      reading ALREADY-WARM-CACHED chunk 0 MUST fail immediately!
    ws_p0_lib
        .apply(
            "p0:delete-mp4".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(mp4_file_id.clone()),
            }],
        )
        .await
        .expect("delete mp4 file item");
    let warm_deleted_err = read_media_slice(&live_mp4, 0, 64)
        .await
        .expect_err("reading ALREADY-WARM-CACHED chunk 0 after Item deletion MUST fail immediately");
    assert_eq!(
        warm_deleted_err,
        MediaError::Io,
        "expected MediaError::Io on warm cached read after item deletion, got: {warm_deleted_err:?}"
    );

    // (a2) Revoke workspace file grant -> reading ALREADY-WARM-CACHED chunk 0 on the already-open
    //      `revocable_media` reader MUST fail immediately!
    assert!(
        host.revoke_file_grant(&grant),
        "revoke_file_grant must succeed"
    );
    let warm_revoked_err = read_media_slice(&revocable_media, 0, 64)
        .await
        .expect_err(
            "reading ALREADY-WARM-CACHED chunk 0 after workspace grant revocation MUST fail immediately",
        );
    assert_eq!(
        warm_revoked_err,
        MediaError::Io,
        "expected MediaError::Io on warm cached read after grant revocation, got: {warm_revoked_err:?}"
    );

    // (b) Reopening the SAME warm-cached file via `open_media_target` after grant revocation
    //     MUST fail immediately with `LibraryError::PermissionDenied`!
    let reopen_revoked_err = revoke_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: revocable_file_id.clone(),
            entry_id: String::new(),
            display_name: "grant-check.mp4".into(),
            expected_hash: revocable_manifest.hash.clone(),
            expected_size: revocable_manifest.size,
            media_type: "video/mp4".into(),
        })
        .await
        .err()
        .expect("reopening warm-cached file after grant revocation MUST fail immediately");
    assert_eq!(
        reopen_revoked_err,
        LibraryError::PermissionDenied,
        "expected PermissionDenied when reopening warm-cached file with revoked grant"
    );

    let _ = live_mp4.close().await;
    let _ = revocable_media.close().await;

    let revoke_close = revoke_lib.close().await;
    assert!(
        revoke_close.cache_closed,
        "revoked client cache must close cleanly: {revoke_close:?}"
    );
    assert!(
        revoke_close.client_local_drained,
        "revoked UDS client must still drain all local calls/watches cleanly"
    );
    assert_eq!(
        revoke_close.host_closed, None,
        "revoked daemon client must NEVER close external TroveHost"
    );

    // 9. Clean close of external TroveHost with zero leaked CAS pins or FileHttp reader permits!
    let cas_store = host.files().files().store();
    let file_http = host.file_http().expect("listening FileHttp");
    drop(ws_p0_lib);
    drop(other_lib);
    drop(owner);

    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("TroveHost::close timeout")
        .expect("TroveHost::close must succeed cleanly");

    for (label, hash) in [
        ("png", &png_manifest.hash),
        ("mp4", &mp4_manifest.hash),
        ("revocable", &revocable_manifest.hash),
        ("other", &other_manifest.hash),
    ] {
        assert_eq!(
            cas_store.pin_count(hash).unwrap(),
            0,
            "{label} CAS blob leaked a pin"
        );
    }
    assert_eq!(
        file_http.available_readers(),
        MAX_HTTP_READERS,
        "FileHttp leaked reader semaphore permits on shutdown"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_daemon_pair_connects_to_real_https_peer_and_enforces_live_auth() {
    let dir = tempfile::tempdir().expect("tempdir");
    let remote_root = dir.path().join("remote-peer");
    let local_root = dir.path().join("local-daemon");
    let staging = dir.path().join("staging");
    let pair_cache = dir.path().join("pair-private-cache");
    std::fs::create_dir_all(&staging).expect("staging");

    // 1. Launch REAL remote TroveHost serving authenticated TLS 1.3 HTTPS via `weft_core::lan::serve_lan`.
    let remote_host = TroveHost::initialize(host_config(remote_root))
        .await
        .expect("init remote host");
    let png_bytes = generate_real_png(64, 48);
    let mp4_bytes = generate_playable_multichunk_mp4(&staging, "paired-clip.mp4", 7);
    let png_manifest = import_blob(&remote_host, &staging, "paired.png", &png_bytes).await;
    let mp4_manifest = import_blob(&remote_host, &staging, "paired-clip.mp4", &mp4_bytes).await;

    let remote_owner = remote_host.files().owner();
    let remote_lib = Library::local(remote_owner.clone(), WS_P0);
    remote_lib.catalog().initialize().await.expect("remote catalog init");
    let created = remote_lib
        .apply(
            "pair:seed".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "png".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "paired.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: png_manifest.hash.clone(),
                        size: png_manifest.size,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "mp4".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "paired-clip.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: mp4_manifest.hash.clone(),
                        size: mp4_manifest.size,
                        media_type: "video/mp4".into(),
                    }),
                },
            ],
        )
        .await
        .expect("seed remote files")
        .created_items;
    let remote_png_id = created["png"].clone();
    let remote_mp4_id = created["mp4"].clone();
    remote_owner
        .item_mark_local_ready(remote_lib.space(), remote_png_id.clone())
        .await
        .expect("mark remote png ready");
    remote_owner
        .item_mark_local_ready(remote_lib.space(), remote_mp4_id.clone())
        .await
        .expect("mark remote mp4 ready");

    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let bearer_token = "c".repeat(64);
    let lan = weft_core::lan::LanConfig::from_pem(
        cert_pem.as_bytes(),
        key_pem.as_bytes(),
        &bearer_token,
    )
    .expect("LanConfig");
    let lan = remote_host
        .files()
        .with_lan_files(lan)
        .expect("attach LAN file store");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS listener");
    let remote_addr = listener.local_addr().expect("remote local_addr");
    let remote_url = format!("https://127.0.0.1:{}", remote_addr.port());
    let lan_stop = weft_core::CancellationToken::new();
    let lan_stop_task = lan_stop.clone();
    let lan_owner = remote_owner.clone();
    let lan_task = tokio::spawn(async move {
        let _ = weft_core::lan::serve_lan(listener, lan_owner, lan_stop_task, lan).await;
    });

    // 2. Launch local daemon (`local_host`) and persist the HTTPS pairing on its Owner.
    let local_host = TroveHost::initialize(host_config(local_root))
        .await
        .expect("init local host");
    let local_endpoints = local_host.listen().expect("local listen");
    local_host
        .files()
        .owner()
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WS_P0.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "lan-peer".into(),
            base_url: remote_url,
            trusted_cert_pem: cert_pem,
            bearer_token,
            enabled: true,
            ssh_loopback: false,
            ..Default::default()
        })
        .await
        .expect("register HTTPS pairing on local daemon");

    // 3. Connect separate daemon client via `LibraryLocation::Pair` (P1 #4 — NEVER returns Unsupported!).
    let paired_lib = TroveLibrary::connect_daemon(
        local_endpoints.platform.to_str().unwrap().into(),
        Some(local_endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        None,
        pair_cache.to_str().unwrap().into(),
        LibraryLocation::Pair {
            pairing_id: "lan-peer".into(),
        },
    )
    .await
    .expect("connect_daemon with LibraryLocation::Pair over real HTTPS");

    let paired_png = paired_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: remote_png_id.clone(),
            entry_id: String::new(),
            display_name: "paired.png".into(),
            expected_hash: png_manifest.hash.clone(),
            expected_size: png_manifest.size,
            media_type: "image/png".into(),
        })
        .await
        .expect("open paired PNG over HTTPS");
    assert_eq!(
        read_media_slice(&paired_png, 0, png_bytes.len() as u32)
            .await
            .expect("read paired PNG over HTTPS"),
        png_bytes
    );

    let paired_mp4 = paired_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: remote_mp4_id.clone(),
            entry_id: String::new(),
            display_name: "paired-clip.mp4".into(),
            expected_hash: mp4_manifest.hash.clone(),
            expected_size: mp4_manifest.size,
            media_type: "video/mp4".into(),
        })
        .await
        .expect("open paired MP4 over HTTPS");
    let full_remote_mp4 = read_full_media_bytes(&paired_mp4, mp4_manifest.size).await;
    assert_eq!(full_remote_mp4, mp4_bytes);
    verify_playable_mp4_container(&full_remote_mp4);

    // P0 #1 on Pair: deleting the remote File Item immediately fails warm-cached reads AND re-opens!
    remote_lib
        .apply(
            "pair:delete-mp4".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(remote_mp4_id.clone()),
            }],
        )
        .await
        .expect("delete remote mp4");
    let warm_pair_err = read_media_slice(&paired_mp4, 0, 64)
        .await
        .expect_err("warm-cached Pair read MUST fail after remote Item deletion");
    assert_eq!(warm_pair_err, MediaError::Io);
    let reopen_pair_err = paired_lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: remote_mp4_id.clone(),
            entry_id: String::new(),
            display_name: "paired-clip.mp4".into(),
            expected_hash: mp4_manifest.hash.clone(),
            expected_size: mp4_manifest.size,
            media_type: "video/mp4".into(),
        })
        .await
        .err()
        .expect("reopen Pair MP4 after remote Item deletion MUST fail");
    assert!(
        matches!(
            reopen_pair_err,
            LibraryError::NotFound | LibraryError::PermissionDenied
        ),
        "unexpected reopen error on Pair: {reopen_pair_err:?}"
    );

    paired_png.close().await.expect("close paired png");
    let _ = paired_mp4.close().await;
    let pair_close = paired_lib.close().await;
    assert!(pair_close.cache_closed);
    assert!(pair_close.client_local_drained);
    assert_eq!(pair_close.host_closed, None);

    lan_stop.cancel();
    let _ = tokio::time::timeout(DEADLINE, lan_task).await;
    drop(remote_lib);
    drop(remote_owner);
    local_host.close().await.expect("close local host");
    remote_host.close().await.expect("close remote host");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ui_sessions_hardening_contracts_p1_7_through_15() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon_root = dir.path().join("daemon");
    let app_cache = dir.path().join("app-cache");
    let cmd_store_path = dir.path().join("commands.json");
    let ws_store_path = dir.path().join("workspace.json");

    let host = TroveHost::initialize(host_config(daemon_root))
        .await
        .expect("init host");
    let endpoints = host.listen().expect("listen");
    let platform_sock = endpoints.platform.to_str().unwrap().to_owned();
    let management_sock = endpoints.management.to_str().unwrap().to_owned();

    let owner = host.files().owner();
    let direct_lib = Library::local(owner.clone(), WS_P0);
    direct_lib.catalog().initialize().await.expect("catalog init");
    direct_lib
        .view_store()
        .initialize()
        .await
        .expect("view_store init");

    let daemon_lib = TroveLibrary::connect_daemon(
        platform_sock.clone(),
        Some(management_sock.clone()),
        WS_P0.into(),
        None,
        app_cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect_daemon via management.sock");

    let ui_app = TroveUiApp::from_library(
        daemon_lib.clone(),
        "mac-node-hardening".into(),
        Some(cmd_store_path.to_str().unwrap().into()),
    )
    .expect("TroveUiApp::from_library");

    // 1. P1 #15 (G02): Built-in `similar` random seed MUST remain identical across repeated
    //    `list_views_json()`, `open_view("similar")`, and `open_view_editor(Some("similar"))`.
    let extract_similar_seed_from_list = |json: &str| -> String {
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        let presets: Vec<trove_core::library::views::presets::AppBuiltinViewPreset> =
            serde_json::from_value(v["builtin"].clone()).unwrap();
        let similar = presets
            .into_iter()
            .find(|p| p.id == "similar")
            .expect("similar builtin preset");
        similar
            .spec
            .query
            .orders
            .into_iter()
            .find_map(|o| match o.kind {
                trove_core::library::views::OrderKind::Random { seed } => Some(seed),
                _ => None,
            })
            .expect("similar preset must have Random seed")
    };
    let seed_list_1 = extract_similar_seed_from_list(
        &ui_app.list_views_json().await.expect("list_views_json #1"),
    );
    let seed_list_2 = extract_similar_seed_from_list(
        &ui_app.list_views_json().await.expect("list_views_json #2"),
    );
    assert_eq!(seed_list_1, seed_list_2, "similar seed must not churn across list_views_json");

    let sim_view = ui_app
        .open_view("sess-sim".into(), "similar".into(), None)
        .await
        .expect("open_view similar");
    let mut sim_view_states = sim_view.states();
    sim_view
        .dispatch_json(
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("request similar page");
    let (_, sim_view_snap): (_, ViewSnapshot) =
        wait_envelope(&mut sim_view_states, |v: &ViewSnapshot| {
            matches!(v.phase, ViewPhase::Ready | ViewPhase::Empty)
        })
        .await;
    assert_eq!(sim_view_snap.view_id, "similar");
    assert_eq!(
        sim_view_snap.source_kind,
        trove_core::library::views::ViewSourceKind::Similar
    );
    drop(sim_view_states);

    let sim_editor = ui_app
        .open_view_editor(Some("similar".into()), false)
        .await
        .expect("open_view_editor similar");
    let sim_editor_snap: ViewEditorSnapshot =
        serde_json::from_str(&sim_editor.snapshot().unwrap().json).unwrap();
    let seed_editor = sim_editor_snap
        .draft
        .query
        .orders
        .iter()
        .find_map(|o| match &o.kind {
            trove_core::library::views::OrderKind::Random { seed } => Some(seed.clone()),
            _ => None,
        })
        .expect("similar ViewEditor must have Random seed");
    assert_eq!(
        seed_editor, seed_list_1,
        "open_view_editor('similar') must match list_views_json() seed"
    );
    sim_view.close().await;
    sim_editor.close().await;

    // 2. P1 #10: Workspace switching MUST verify the actual connected library and reject mismatch;
    //    `attach_management_unix` MUST reject mismatched workspace_id!
    let conn = ui_app.open_connection().expect("open_connection");
    let mut conn_states = conn.states();
    conn.dispatch_json(
        serde_json::to_string(&ConnectionIntent::SwitchWorkspace {
            node_id: "mac-node-hardening".into(),
            workspace_id: WS_OTHER.into(),
        })
        .unwrap(),
    )
    .await
    .expect("SwitchWorkspace mismatch");
    let (_, rejected_conn): (_, ConnectionSnapshot) =
        wait_envelope(&mut conn_states, |s: &ConnectionSnapshot| {
            s.phase == ConnectionPhase::Unauthorized && s.last_error.is_some()
        })
        .await;
    assert_eq!(rejected_conn.phase, ConnectionPhase::Unauthorized);
    assert!(rejected_conn.last_error.is_some());
    conn.close().await;

    let mgmt_mismatch = ui_app.attach_management_unix(management_sock.clone(), WS_OTHER.into());
    assert!(
        matches!(mgmt_mismatch, Err(UiFfiError::PermissionDenied { .. })),
        "attach_management_unix with mismatched workspace_id must return PermissionDenied"
    );

    // 3. P1 #11: `TroveUiThumbnails` retains unacknowledged decode AND release directives in
    //    `pending_work_json()` and snapshot JSON so late subscribers recover 100% of work!
    let thumbs = ui_app.open_thumbnails().expect("open_thumbnails");
    let key1 = ThumbnailKey {
        file_hash: "1".repeat(64),
        derivation_kind: ThumbnailDerivationKind::ImagePreview,
        pixel_tier: ThumbnailPixelTier::Medium,
    };
    // Dispatch BEFORE subscribing to `facts()`!
    let vp_env = thumbs
        .dispatch_json(
            serde_json::to_string(&ThumbnailIntent::SetViewport {
                viewport_id: "late-grid".into(),
                generation: 1,
                visible: vec![ThumbnailRequest {
                    key: key1.clone(),
                    file_id: "f-late-1".into(),
                    expected_size: 4096,
                }],
                prefetch: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .expect("SetViewport before facts subscription");
    let pending_decode: serde_json::Value =
        serde_json::from_str(&thumbs.pending_work_json().expect("pending_work_json")).unwrap();
    let vp_snap_val: serde_json::Value = serde_json::from_str(&vp_env.json).unwrap();
    assert_eq!(pending_decode, vp_snap_val["pending_work"]);
    let decode_task_id = pending_decode
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "decode_thumbnail")
        .expect("DecodeThumbnail must be recoverable from pending_work without facts()")["task_id"]
        .as_u64()
        .unwrap();

    thumbs
        .complete_work_json(
            decode_task_id,
            serde_json::to_string(&ThumbnailReply::Decoded {
                key: key1.clone(),
                generation: 1,
                lease_id: "lease-late-1".into(),
                decoded_bytes: 16 * 1024,
                cache_bytes: 4 * 1024,
            })
            .unwrap(),
        )
        .await
        .expect("complete recovered DecodeThumbnail");
    let after_decode_pending: serde_json::Value =
        serde_json::from_str(&thumbs.pending_work_json().unwrap()).unwrap();
    assert!(
        after_decode_pending.as_array().unwrap().is_empty(),
        "settled DecodeThumbnail must be cleared from pending_work"
    );

    // Trigger lease release by switching viewport to empty -> ReleaseLease MUST remain pending
    // until host explicitly settles it via `complete_work_json`!
    let _ = thumbs
        .dispatch_json(
            serde_json::to_string(&ThumbnailIntent::SetViewport {
                viewport_id: "late-grid".into(),
                generation: 2,
                visible: Vec::new(),
                prefetch: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .expect("clear viewport");
    let _ = thumbs
        .dispatch_json(serde_json::to_string(&ThumbnailIntent::ApplyBudgetPressure).unwrap())
        .await
        .expect("ApplyBudgetPressure to trigger ReleaseLease");
    let pending_release: serde_json::Value =
        serde_json::from_str(&thumbs.pending_work_json().unwrap()).unwrap();
    let release_task_id = pending_release
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "release_lease")
        .expect("ReleaseLease MUST NOT be auto-acknowledged; must stay in pending_work")["task_id"]
        .as_u64()
        .unwrap();
    thumbs
        .complete_work_json(
            release_task_id,
            serde_json::to_string(&ThumbnailReply::LeaseReleased {
                lease_id: "lease-late-1".into(),
            })
            .unwrap(),
        )
        .await
        .expect("complete ReleaseLease");
    let final_pending: serde_json::Value =
        serde_json::from_str(&thumbs.pending_work_json().unwrap()).unwrap();
    assert!(
        !final_pending
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["task_id"].as_u64() == Some(release_task_id)),
        "settled ReleaseLease must be cleared from pending_work"
    );
    thumbs.close().await;

    // 4. P1 #13: `open_action_center()` returns the ONE shared Arc<TroveUiActionCenter>!
    let ac1 = ui_app.open_action_center().expect("open_action_center #1");
    let ac2 = ui_app.open_action_center().expect("open_action_center #2");
    assert!(
        Arc::ptr_eq(&ac1, &ac2),
        "TroveUiApp::open_action_center MUST return the single shared ActionCenter instance"
    );
    drop(ac2);

    // 5. P1 #7: `TroveUiWorkspace` durable on-disk persistence + real child session drain
    //    on tab close & workspace close + error surfacing on unwritable path!
    let ws = ui_app
        .open_workspace_with_store(None, Some(ws_store_path.to_str().unwrap().into()))
        .expect("open_workspace_with_store");
    let ws_init: WorkspaceSnapshot = serde_json::from_str(&ws.snapshot().unwrap().json).unwrap();
    let first_tab_id = ws_init.active_tab_id.clone();
    let PaneNode::Leaf(Pane {
        pane_id: first_pane_id,
        ..
    }) = &ws_init.tabs[&first_tab_id].root
    else {
        panic!("expected leaf pane");
    };
    let split_env = ws
        .dispatch_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: first_tab_id.clone(),
                pane_id: first_pane_id.clone(),
                media: MediaPaneBinding {
                    title: "Tab Drain Item".into(),
                    row_id: "row-1".into(),
                    work_id: None,
                    artifact_id: None,
                    binding_id: None,
                    file_id: "file-1".into(),
                    expected_hash: "2".repeat(64),
                    expected_size: 100,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Image,
                },
            })
            .unwrap(),
        )
        .await
        .expect("DoubleClickMedia");
    let split_ws: WorkspaceSnapshot = serde_json::from_str(&split_env.json).unwrap();
    let split_tab_id = split_ws.active_tab_id.clone();
    let mut split_view_session_id = String::new();
    split_ws.tabs[&split_tab_id]
        .root
        .for_each_pane(&mut |pane| {
            if let PaneKind::View(ctx) = &pane.kind {
                split_view_session_id = ctx.session_id.clone();
            }
        });
    assert!(!split_view_session_id.is_empty());

    // Bind a real `TroveUiView` with that exact `session_id`, then close the tab ->
    // `DrainTabResources` MUST actually close that `TroveUiView`!
    let bound_view = ui_app
        .open_view(split_view_session_id.clone(), "recent_imports".into(), None)
        .await
        .expect("open bound view");
    assert!(bound_view.snapshot().is_ok());

    let ws_facts = ws.facts();
    ws.dispatch_json(
        serde_json::to_string(&WorkspaceIntent::CloseTab {
            tab_id: split_tab_id.clone(),
        })
        .unwrap(),
    )
    .await
    .expect("CloseTab");
    // Wait for `tab_closed` / `DrainTabResources` completion via state stream & close!
    let ws_close = ws.close().await;
    assert!(ws_close.clean, "workspace close must be clean: {ws_close:?}");
    assert_eq!(
        bound_view.snapshot().err(),
        Some(UiFfiError::Closed),
        "closing tab/workspace MUST actually drain and close bound TroveUiView"
    );
    drop(ws_facts);
    assert!(
        ws_store_path.exists(),
        "workspace store file MUST be durably persisted to disk"
    );
    // Reopen from disk with `persisted_json: None` and confirm valid reload!
    let ws_reloaded = ui_app
        .open_workspace_with_store(None, Some(ws_store_path.to_str().unwrap().into()))
        .expect("reload workspace from durable store_path");
    assert!(ws_reloaded.snapshot().is_ok());
    assert!(ws_reloaded.close().await.clean);

    // Unwritable workspace store path (replaced with a directory before close!) MUST surface error on close!
    let bad_ws_path = dir.path().join("workspace-persist-fail.json");
    let bad_ws_app = TroveUiApp::from_library(daemon_lib.clone(), "mac-node-ws-fail".into(), None)
        .expect("TroveUiApp for ws persist fail test");
    let bad_ws = bad_ws_app
        .open_workspace_with_store(None, Some(bad_ws_path.to_str().unwrap().into()))
        .expect("open workspace before path becomes unwritable");
    std::fs::create_dir(&bad_ws_path).expect("replace target path with directory");
    let bad_ws_close = bad_ws.close().await;
    assert!(
        !bad_ws_close.clean && !bad_ws_close.errors.is_empty(),
        "unwritable workspace store MUST report non-clean close: {bad_ws_close:?}"
    );
    assert!(
        bad_ws.last_persist_error().is_some(),
        "last_persist_error must record disk failure"
    );
    let bad_ws_app_close = bad_ws_app.close().await;
    assert!(
        !bad_ws_app_close.clean,
        "parent TroveUiApp::close must also propagate retained child persist errors"
    );

    // 6. P1 #12: Unresolved ActionCenter command persistence failure MUST produce
    //    `UiCloseReport { clean: false, errors }` (NEVER clean: true!).
    let ac_fail_dir = dir.path().join("ac-persist-fail");
    std::fs::create_dir_all(&ac_fail_dir).expect("ac_fail_dir");
    let ac_fail_store = ac_fail_dir.join("commands.json");
    let seeded_unresolved = vec![PersistedPendingCommand {
        command_id: "cmd-unresolved-fail".into(),
        category: ActionCategory::WorkWrite,
        action_key: "rate_work".into(),
        target_entity_id: "work-test-1".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "work-test-1".into(),
            binding_id: None,
            expected_version: None,
            params: serde_json::json!({ "rating100": 100 }),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: true,
        created_at_ms: 1,
    }];
    std::fs::write(
        &ac_fail_store,
        serde_json::to_vec(&seeded_unresolved).unwrap(),
    )
    .expect("seed unresolved commands file");

    let fail_ac_app = TroveUiApp::from_library(
        daemon_lib.clone(),
        "mac-node-ac-fail".into(),
        Some(ac_fail_store.to_str().unwrap().into()),
    )
    .expect("TroveUiApp for persist fail test");
    let fail_ac = fail_ac_app
        .open_action_center()
        .expect("open action center with seeded unresolved command");
    // Replace the commands file with a directory so `JsonFileCommandStore::save_unresolved` fails!
    std::fs::remove_file(&ac_fail_store).expect("remove seeded file");
    std::fs::create_dir(&ac_fail_store).expect("replace file with directory to trigger I/O failure");

    let fail_ac_close = fail_ac.close().await;
    assert!(
        !fail_ac_close.clean && !fail_ac_close.errors.is_empty(),
        "ActionCenter persist failure MUST return clean=false with error: {fail_ac_close:?}"
    );
    let _ = fail_ac_app.close().await;

    // 7. P1 #8 & #9: Concurrent child creation racing `TroveUiApp::close()`, AND dropping the
    //    first `close()` future immediately after starting while a second `close()` awaits the
    //    complete drain!
    let race_app = TroveUiApp::from_library(
        daemon_lib.clone(),
        "mac-node-race".into(),
        None,
    )
    .expect("TroveUiApp for close race");
    let pre_view = race_app
        .open_view("pre-close-view".into(), "recent_imports".into(), None)
        .await
        .expect("pre-close view");
    let pre_insp = race_app.open_inspector().expect("pre-close inspector");

    // Start first `close()` future, poll it once (which seals admission & spawns owned drain task),
    // then IMMEDIATELY DROP that first future (P1 #9)!
    {
        let mut first_close = Box::pin(race_app.close());
        let _ = first_close.as_mut().now_or_never();
        // Dropped here! Owned drain task MUST continue uninterrupted!
    }
    // Concurrent factories after close started MUST be rejected cleanly with `Closed` (P1 #8)!
    assert_eq!(
        race_app
            .open_view("late-view".into(), "recent_imports".into(), None)
            .await
            .err(),
        Some(UiFfiError::Closed)
    );
    assert_eq!(race_app.open_inspector().err(), Some(UiFfiError::Closed));

    // Second `close()` observer MUST receive the retained clean report after all children drain!
    let second_report = race_app.close().await;
    assert!(
        second_report.clean,
        "owned close drain must complete cleanly even after first observer dropped: {second_report:?}"
    );
    assert_eq!(pre_view.snapshot().err(), Some(UiFfiError::Closed));
    assert_eq!(pre_insp.snapshot().err(), Some(UiFfiError::Closed));

    // Also race `open_view` truly concurrently against `close()` on a fresh app!
    let concurrent_app = TroveUiApp::from_library(
        daemon_lib.clone(),
        "mac-node-concurrent".into(),
        None,
    )
    .expect("TroveUiApp for concurrent race");
    let (v1, v2, close_report) = tokio::join!(
        concurrent_app.open_view("race-v1".into(), "recent_imports".into(), None),
        concurrent_app.open_view("race-v2".into(), "rated".into(), None),
        concurrent_app.close(),
    );
    assert!(close_report.clean, "concurrent close report: {close_report:?}");
    for res in [v1, v2] {
        match res {
            Err(UiFfiError::Closed) => {}
            Ok(view) => assert_eq!(
                view.snapshot().err(),
                Some(UiFfiError::Closed),
                "any child created just before close MUST be drained before close() returns"
            ),
            Err(other) => panic!("unexpected error during concurrent close race: {other:?}"),
        }
    }

    drop(ac1);
    let main_ui_close = ui_app.close().await;
    assert!(main_ui_close.clean, "main ui_app close: {main_ui_close:?}");
    let lib_close = daemon_lib.close().await;
    assert_eq!(lib_close.first_error, None);
    drop(direct_lib);
    drop(owner);
    host.close().await.expect("close host");
}

#[tokio::test]
async fn ffi_final_review_contracts_retire_unack_close_restore_context_batch_view_and_readonly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon_root = dir.path().join("daemon-data");
    let staging_dir = dir.path().join("staging");
    let app_cache_root = dir.path().join("app-private-cache");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::create_dir_all(&app_cache_root).unwrap();

    let host = TroveHost::initialize(host_config(daemon_root.clone()))
        .await
        .expect("TroveHost::initialize");
    let endpoints = host.listen().expect("TroveHost::listen");
    let platform_sock = endpoints.platform.to_str().unwrap().to_owned();
    let management_sock = endpoints.management.to_str().unwrap().to_owned();

    let owner = host.files().owner();
    let direct_lib = Library::local(owner.clone(), WS_P0);
    direct_lib.catalog().initialize().await.unwrap();
    direct_lib.view_store().initialize().await.unwrap();

    let png_bytes = generate_real_png(16, 16);
    let png_manifest = import_blob(&host, &staging_dir, "one.png", &png_bytes).await;
    let png2_bytes = generate_real_png(24, 24);
    let png2_manifest = import_blob(&host, &staging_dir, "two.png", &png2_bytes).await;

    let dirs = direct_lib
        .apply(
            "final:dirs".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "photos".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "photos".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items;
    let photos_dir = dirs["photos"].clone();

    let (w1_id, f1_id) = seed_work_in_dir(
        &direct_lib,
        SeedWorkSpec {
            dir_id: &photos_dir,
            work_title: "Work One",
            media_kind: "image",
            media_mime: "image/png",
            file_name: "one.png",
            manifest: &png_manifest,
            import_ms: IMPORT_TS_MS,
        },
    )
    .await;
    let (w2_id, f2_id) = seed_work_in_dir(
        &direct_lib,
        SeedWorkSpec {
            dir_id: &photos_dir,
            work_title: "Work Two",
            media_kind: "image",
            media_mime: "image/png",
            file_name: "two.png",
            manifest: &png2_manifest,
            import_ms: IMPORT_TS_MS + 1_000,
        },
    )
    .await;
    let p0_space = direct_lib.space();
    owner
        .item_mark_local_ready(p0_space.clone(), f1_id.clone())
        .await
        .expect("mark f1 ready");
    owner
        .item_mark_local_ready(p0_space, f2_id.clone())
        .await
        .expect("mark f2 ready");

    let daemon_lib = TroveLibrary::connect_daemon(
        platform_sock,
        Some(management_sock),
        WS_P0.into(),
        None,
        app_cache_root.to_string_lossy().to_string(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect_daemon");
    let ui_app =
        TroveUiApp::from_library(daemon_lib.clone(), "mac-node-final".into(), None).unwrap();

    // 1. Apple P0 #3: Generation-bound RetireNativeMedia emitted BEFORE prev_media.close()!
    let stage = ui_app
        .open_media_stage("pane-retire-ffi".into())
        .expect("open_media_stage");
    let mut stage_states = stage.states();
    let target1 = MediaOpenTarget {
        session_id: "s1".into(),
        query_generation: 1,
        row_id: w1_id.clone(),
        title: "Work One".into(),
        work_id: Some(w1_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id: f1_id.clone(),
        expected_hash: png_manifest.hash.clone(),
        expected_size: png_manifest.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Image,
    };
    let target2 = MediaOpenTarget {
        session_id: "s1".into(),
        query_generation: 1,
        row_id: w2_id.clone(),
        title: "Work Two".into(),
        work_id: Some(w2_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id: f2_id.clone(),
        expected_hash: png2_manifest.hash.clone(),
        expected_size: png2_manifest.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Image,
    };
    let open1 = stage
        .dispatch_json(
            serde_json::to_string(&MediaStageIntent::OpenTarget { target: target1 }).unwrap(),
        )
        .await
        .unwrap();
    let gen1 = open1.generation;
    let _ = wait_envelope(&mut stage_states, |v: &serde_json::Value| {
        v["active_media_generation"].as_u64() == Some(gen1)
    })
    .await;
    assert_eq!(
        stage.active_media().unwrap().info().file.hash,
        png_manifest.hash
    );

    // Replace active gen 1 with target 2 -> MUST emit RetireNativeMedia { generation: gen1 }
    // and MUST STILL keep gen 1 open (not yet closed) until NativeMediaRetired arrives!
    let open2 = stage
        .dispatch_json(
            serde_json::to_string(&MediaStageIntent::OpenTarget { target: target2 }).unwrap(),
        )
        .await
        .unwrap();
    let gen2 = open2.generation;
    assert!(gen2 > gen1);
    let pending: serde_json::Value =
        serde_json::from_str(&stage.pending_work_json().unwrap()).unwrap();
    let retire_task = pending
        .as_array()
        .unwrap()
        .iter()
        .find(|w| {
            w["work"]["kind"] == "retire_native_media"
                && w["work"]["generation"].as_u64() == Some(gen1)
        })
        .expect("RetireNativeMedia must be in pending_work before OpenMedia runs")["task_id"]
        .as_u64()
        .unwrap();
    assert_eq!(
        stage.active_media().unwrap().info().file.hash,
        png_manifest.hash,
        "prev_media MUST NOT be closed before NativeMediaRetired acknowledgement"
    );

    // Acknowledge NativeMediaRetired -> OpenMedia runs prev_media.close() and opens target 2!
    stage
        .complete_work_json(
            retire_task,
            serde_json::to_string(&MediaStageReply::NativeMediaRetired {
                generation: gen1,
                error: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = wait_envelope(&mut stage_states, |v: &serde_json::Value| {
        v["active_media_generation"].as_u64() == Some(gen2)
    })
    .await;
    assert_eq!(
        stage.active_media().unwrap().info().file.hash,
        png2_manifest.hash
    );

    // 2. Apple P0 #5: BackendClosed { acknowledged: false } finishes IMMEDIATELY in terminal
    //    Closed with clean=false WITHOUT blocking even while a backend is attached & unacknowledged!
    let held_media = stage.active_media().unwrap();
    let mut attached_backend = held_media
        .media()
        .attach_backend()
        .expect("attach backend that intentionally never acknowledges release");

    stage
        .dispatch_json(serde_json::to_string(&MediaStageIntent::Close).unwrap())
        .await
        .unwrap();
    let (_, stop_snap): (_, serde_json::Value) =
        wait_envelope(&mut stage_states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "stopping_audio"
        })
        .await;
    let stop_id = stop_snap["pending_work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "stop_audio")
        .unwrap()["task_id"]
        .as_u64()
        .unwrap();
    stage
        .complete_work_json(
            stop_id,
            serde_json::to_string(&MediaStageReply::AudioStopped { error: None }).unwrap(),
        )
        .await
        .unwrap();
    let (_, surf_snap): (_, serde_json::Value) =
        wait_envelope(&mut stage_states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "releasing_surfaces"
        })
        .await;
    let surf_id = surf_snap["pending_work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "release_surfaces")
        .unwrap()["task_id"]
        .as_u64()
        .unwrap();
    stage
        .complete_work_json(
            surf_id,
            serde_json::to_string(&MediaStageReply::SurfacesReleased { error: None }).unwrap(),
        )
        .await
        .unwrap();
    let (_, ack_snap): (_, serde_json::Value) =
        wait_envelope(&mut stage_states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "awaiting_backend_ack"
        })
        .await;
    let ack_id = ack_snap["pending_work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "await_backend_close")
        .unwrap()["task_id"]
        .as_u64()
        .unwrap();

    // Send BackendClosed with `acknowledged: false`!
    stage
        .complete_work_json(
            ack_id,
            r#"{"kind":"backend_closed","acknowledged":false,"error":"mpv unack"}"#.into(),
        )
        .await
        .unwrap();
    let _ = wait_envelope(&mut stage_states, |v: &serde_json::Value| {
        v["close_phase"]["phase"] == "closed"
    })
    .await;
    drop(stage_states);
    let unack_report = tokio::time::timeout(Duration::from_secs(2), stage.close())
        .await
        .expect("unacknowledged BackendClosed MUST NOT block in close()");
    assert!(!unack_report.clean);
    assert!(
        unack_report.errors.iter().any(|e| e.contains("mpv unack")),
        "unexpected unack report: {unack_report:?}"
    );
    assert!(
        unack_report
            .errors
            .iter()
            .any(|e| e.contains("backend close unacknowledged; skipped blocking reader close")),
        "unexpected unack report: {unack_report:?}"
    );
    // Confirm the underlying MediaSession is STILL awaiting backend release right after
    // `stage.close()` returned, proving `stage.close()` skipped blocking `media.close().await`!
    assert!(
        held_media.media().snapshot().close_result.is_none(),
        "stage.close() must return while unacknowledged backend has still not reported Closed"
    );
    // Now release the test backend purely so `daemon_lib.close()` at end-of-test can tear down cleanly.
    let close_req = tokio::time::timeout(DEADLINE, async {
        while let Some(item) = attached_backend.next().await {
            let req = item.expect("backend request during teardown");
            if req.target.intent == PlaybackIntent::Closed {
                return req;
            }
        }
        panic!("expected backend close request");
    })
    .await
    .expect("backend close request timeout");
    held_media
        .media()
        .report_backend(BackendReport {
            sequence: close_req.sequence,
            generation: close_req.generation,
            event: BackendEvent::Closed {
                result: MediaCloseResult::default(),
            },
        })
        .expect("report backend Closed for test teardown");
    drop(attached_backend);
    let _ = held_media.close().await;
    drop(held_media);
    drop(stage);

    // 3. Apple P1 #8: TroveUiApp::open_view_with_context restores layout, path, selection,
    //    anchor, and custom ListColumnPreferences atomically!
    let mut custom_cols = trove_ui::ListColumnPreferences::default_works_list();
    custom_cols.columns.swap(0, 1);
    custom_cols.columns[1].width = 333.0;
    let ctx_json = serde_json::json!({
        "layout": "column",
        "path": ["Archive", "2026"],
        "selection": w1_id,
        "anchor": w1_id,
        "list_column_prefs": custom_cols,
    })
    .to_string();
    let restored_view = ui_app
        .open_view_with_context(
            "sess-ctx".into(),
            "recent_imports".into(),
            None,
            Some(ctx_json),
        )
        .await
        .expect("open_view_with_context");
    let mut restored_states = restored_view.states();
    let (_, restored_snap) = wait_envelope(&mut restored_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
    })
    .await;
    assert_eq!(restored_snap.layout, trove_core::library::views::ViewLayout::Column);
    assert_eq!(restored_snap.path, vec!["Archive".to_owned(), "2026".to_owned()]);
    assert_eq!(restored_snap.selection.as_deref(), Some(w1_id.as_str()));
    assert_eq!(
        restored_snap.list_columns.visible_columns[0].field_key,
        "work.rating100"
    );
    assert_eq!(restored_snap.list_columns.visible_columns[1].width, 333.0);
    drop(restored_states);
    let _ = restored_view.close().await;

    // 4. Web P1 #14: ActionCenter rejects disguised category AND enforces read_only_ceiling!
    let ac = ui_app.open_action_center().expect("open_action_center");
    let mut ac_facts = ac.facts();
    ac.dispatch_json(
        serde_json::to_string(&ActionIntent::Dispatch {
            command_id: "cmd-bad-cat".into(),
            category: ActionCategory::ReadNav,
            action_key: "work.rate".into(),
            frozen: FrozenActionTarget {
                target_entity_id: w1_id.clone(),
                binding_id: None,
                expected_version: None,
                params: serde_json::json!({ "stars": 5 }),
                previous_rating100: None,
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
        })
        .unwrap(),
    )
    .await
    .unwrap();
    let rej_fact = tokio::time::timeout(DEADLINE, ac_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rej_fact.kind, "command_rejected");
    assert!(rej_fact.json.contains("invalid_argument"));

    ac.dispatch_json(
        serde_json::to_string(&ActionIntent::SetReadOnlyCeiling { read_only: true }).unwrap(),
    )
    .await
    .unwrap();
    ac.dispatch_json(
        serde_json::to_string(&ActionIntent::RateWork {
            command_id: "cmd-ro-blocked".into(),
            work_id: w1_id.clone(),
            binding_id: None,
            expected_version: None,
            previous_rating100: None,
            input: WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: false,
        })
        .unwrap(),
    )
    .await
    .unwrap();
    let ro_fact = tokio::time::timeout(DEADLINE, ac_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ro_fact.kind, "command_rejected");
    assert!(ro_fact.json.contains("permission_denied"));
    drop(ac_facts);

    // 5. Wave 3B P1 #18: TroveUiApp::open_batch_view opens ONLY the requested authorized Work ID!
    let batch_view = ui_app
        .open_batch_view(
            "sess-batch".into(),
            "run-imported-77".into(),
            vec![w2_id.clone()],
        )
        .await
        .expect("open_batch_view");
    let mut batch_states = batch_view.states();
    let (_, batch_snap) = wait_envelope(&mut batch_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
    })
    .await;
    assert_eq!(batch_snap.rows.len(), 1);
    assert_eq!(batch_snap.rows[0].work_id.as_deref(), Some(w2_id.as_str()));
    drop(batch_states);
    let _ = batch_view.close().await;

    let app_close = ui_app.close().await;
    assert!(app_close.clean, "ui_app close: {app_close:?}");
    let lib_close = daemon_lib.close().await;
    assert_eq!(lib_close.first_error, None);
    drop(direct_lib);
    drop(owner);
    host.close().await.expect("close host");
}
